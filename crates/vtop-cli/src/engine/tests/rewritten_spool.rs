//! Which spools a start reads from below their position, because the ledger shows
//! that they were written over since ([`rewritten_spools`]).

use super::*;

const PATH: &str = "/var/spool/app.log";

fn marker(path: &str, inode: Option<u64>, start_byte: u64, end_byte: u64) -> ProgressMarker {
    ProgressMarker::SyslogSpool {
        spool_id: path.into(),
        path: path.into(),
        inode,
        start_byte,
        end_byte,
        received_time_start: None,
        received_time_end: None,
        file_size: Some(end_byte),
        content_fingerprint: None,
        born: None,
    }
}

/// A row of the spool at `path`, made in the `at`th second.
fn row(path: &str, inode: Option<u64>, range: std::ops::Range<u64>, at: usize) -> BatchRecord {
    let made = format!("2026-01-01T00:00:{at:02}.000000000+00:00");
    BatchRecord {
        batch_id: format!("batch-{at}-{}", range.start),
        source_type: SourceType::SyslogSpool,
        source_name: path.into(),
        progress_start: marker(path, inode, range.start, range.start),
        progress_end: marker(path, inode, range.start, range.end),
        created_at: made.clone(),
        updated_at: made,
        ..vtop_state::test_battery::sample_record("any")
    }
}

/// A ledger with these rows, each committed, or failed.
async fn ledger_of(rows: &[(BatchRecord, bool)]) -> Box<dyn vtop_state::StateStore> {
    use BatchState::*;
    let store = vtop_state::connect_state_store("sqlite::memory:")
        .await
        .unwrap();
    for (row, committed) in rows {
        store.save_batch_state(row).await.unwrap();
        let states: &[_] = if *committed {
            &[
                Sealed,
                Compressed,
                Checksummed,
                ObjectUploaded,
                ManifestUploaded,
                Verified,
                SourceCommitted,
            ]
        } else {
            &[Sealed, Failed]
        };
        for to in states {
            store
                .update_batch_state(&row.batch_id, *to, &BatchPatch::default())
                .await
                .unwrap();
        }
    }
    store
}

/// What a start does with these rows: which spools it sets back, from where and to
/// where.
async fn read_from(rows: &[(BatchRecord, bool)]) -> Vec<(String, u64, u64)> {
    let store = ledger_of(rows).await;
    let positions = store
        .committed_cursors(SourceType::SyslogSpool)
        .await
        .unwrap();
    let back = rewritten_spools(&*store, &positions).await.unwrap();
    let back = back.into_iter();
    back.map(|at| (at.path, at.committed, at.to)).collect()
}

#[tokio::test]
async fn a_spool_is_read_from_the_first_batch_that_was_begun_below_its_position() {
    let archived = || (row(PATH, Some(1), 100..200, 5), true);
    let from = |to: u64| vec![(PATH.to_owned(), 200, to)];
    let newer = |range, at| (row(PATH, Some(1), range, at), false);
    assert_eq!(read_from(&[archived(), newer(0..50, 6)]).await, from(0));
    // By its time it is older, and it was written after the other: SQLite asks both. That
    // is not known to be older.
    let set_back = [archived(), newer(0..50, 4)];
    assert_eq!(
        read_from(&set_back).await,
        from(0),
        "the clock was set back"
    );
    let two = [archived(), newer(50..90, 6), newer(10..50, 7)];
    assert_eq!(read_from(&two).await, from(10), "the lowest of them");
    let two = [archived(), newer(10..50, 6), newer(50..90, 7)];
    assert_eq!(read_from(&two).await, from(10), "in either order");
    assert_eq!(
        read_from(&[archived(), newer(0..50, 5)]).await,
        from(0),
        "of two rows of one time neither is known to be older"
    );
}

#[tokio::test]
async fn a_spool_is_read_on_from_its_position_for_any_other_batch() {
    let archived = || (row(PATH, Some(1), 100..200, 5), true);
    let is_at_its_position = |why: &'static str, row: BatchRecord, first: bool| async move {
        let mut rows = vec![archived(), (row, false)];
        if first {
            rows.reverse();
        }
        let found = read_from(&rows).await;
        assert!(found.is_empty(), "{why}: {found:?}");
    };
    let made_before = row(PATH, Some(1), 0..50, 4);
    is_at_its_position("it is of what is committed", made_before, true).await;
    let at_the_end = row(PATH, Some(1), 200..250, 6);
    is_at_its_position("it begins at the position", at_the_end, false).await;
    let another = row(PATH, Some(2), 0..50, 6);
    is_at_its_position("it is of another spool", another, false).await;
    let unknown = row(PATH, None, 0..50, 6);
    is_at_its_position("it does not name its spool", unknown, false).await;
    let elsewhere = row("/var/spool/other.log", Some(1), 0..50, 6);
    is_at_its_position("nothing of its path is committed", elsewhere, false).await;
    let mut read_again = row(PATH, Some(1), 0..50, 6);
    read_again.resume = Some(marker(PATH, Some(1), 100, 200));
    is_at_its_position("it was read below on purpose", read_again, false).await;
}

/// Which of two batches was made first is asked of the one the position is from.
#[tokio::test]
async fn a_batch_is_older_than_the_one_the_position_is_from_or_not() {
    let archived = |range, at| (row(PATH, Some(1), range, at), true);
    let mut below = row(PATH, Some(1), 20..30, 8);
    below.resume = Some(marker(PATH, Some(1), 100, 200));
    let of = |at| row(PATH, Some(1), 200..250, at);
    for (what, committed, at, want) in [
        ("nothing is committed", vec![], 6, Some(false)),
        ("before", vec![archived(100..200, 7)], 6, Some(true)),
        ("after", vec![archived(100..200, 5)], 6, Some(false)),
        ("one time", vec![archived(100..200, 6)], 6, None),
        (
            "after it, and before a range read again below it",
            vec![archived(100..200, 5), (below.clone(), true)],
            6,
            Some(false),
        ),
        (
            "the row the position is from is gone",
            vec![(below.clone(), true)],
            6,
            None,
        ),
    ] {
        let asked = of(at);
        // SQLite also asks in which order they were written.
        let first = usize::from(want != Some(true)) * committed.len();
        let mut rows = committed;
        rows.insert(first, (asked.clone(), false));
        let store = ledger_of(&rows).await;
        let is_older = is_older_than_committed(&*store, &asked, PATH).await;
        assert_eq!(is_older.unwrap(), want, "{what}");
    }
}

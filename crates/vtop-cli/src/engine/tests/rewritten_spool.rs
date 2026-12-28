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
    let state = |committed| match committed {
        true => BatchState::SourceCommitted,
        false => BatchState::Failed,
    };
    let rows = rows.iter().map(|(row, of)| (row.clone(), state(*of)));
    ledger_in(&rows.collect::<Vec<_>>()).await
}

/// A ledger with these rows in these states.
async fn ledger_in(rows: &[(BatchRecord, BatchState)]) -> Box<dyn vtop_state::StateStore> {
    use BatchState::*;
    let store = vtop_state::connect_state_store("sqlite::memory:")
        .await
        .unwrap();
    for (row, state) in rows {
        store.save_batch_state(row).await.unwrap();
        let archived = [
            Sealed,
            Compressed,
            Checksummed,
            ObjectUploaded,
            ManifestUploaded,
            Verified,
            SourceCommitted,
        ];
        let states: &[_] = match state {
            SourceCommitted => &archived,
            Verified => &archived[..6],
            Superseded => &[Sealed, Failed, Superseded],
            _ => &[Sealed, Failed],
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
    read_from_if(rows, SpoolNow::Same).await
}

/// The same, with `now` at the path.
async fn read_from_if(rows: &[(BatchRecord, bool)], now: SpoolNow) -> Vec<(String, u64, u64)> {
    let store = ledger_of(rows).await;
    let positions = store
        .committed_cursors(SourceType::SyslogSpool)
        .await
        .unwrap();
    let is_over = |_: &ProgressMarker, _: &_| now == SpoolNow::Other;
    let back = rewritten_spools(&*store, &positions, is_over)
        .await
        .unwrap();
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

/// The rows say how long the spool was after its last commit. One that is older than that
/// commit does not: the spool may have been written over between the two, and would be
/// archived a second time. Nor does one that is older than the last batch that begins the
/// spool, or no longer than the commit or than what is there.
#[tokio::test]
async fn a_batch_made_after_the_last_commit_tells_how_long_the_spool_was() {
    let archived = || (row(PATH, Some(1), 100..200, 5), true);
    let failed = |inode, range, at| (row(PATH, Some(inode), range, at), false);
    let longest = |rows: Vec<(BatchRecord, bool)>, now: u64| async move {
        let store = ledger_of(&rows).await;
        let of = SourceType::SyslogSpool;
        let positions = store.committed_cursors(of).await.unwrap();
        let found = longest_since(&*store, &positions, |_, len| now >= len);
        let ends = found.await.unwrap();
        ends.iter().map(end_position).max()
    };
    let newer = || failed(1, 200..300, 6);
    assert_eq!(longest(vec![archived(), newer()], 0).await, Some(300));
    assert_eq!(longest(vec![archived(), newer()], 299).await, Some(300));
    assert_eq!(longest(vec![archived(), newer()], 300).await, None, "it is");
    let two = vec![archived(), newer(), failed(1, 300..400, 7)];
    assert_eq!(longest(two, 0).await, Some(400), "the longest");
    let older = vec![failed(1, 200..300, 4), archived()];
    assert_eq!(longest(older, 0).await, None, "older than the commit");
    let unclear = vec![archived(), failed(1, 200..300, 4)];
    assert_eq!(
        longest(unclear, 0).await,
        Some(300),
        "not known to be older"
    );
    let other = vec![archived(), failed(2, 100..150, 6)];
    assert_eq!(
        longest(other, 0).await,
        Some(150),
        "another file, by its own"
    );
    // This start can commit the one that begins the spool.
    let none_committed = vec![failed(1, 0..100, 5), newer()];
    assert_eq!(longest(none_committed, 0).await, Some(300));
    let begun_again = vec![archived(), newer(), failed(1, 0..250, 7)];
    assert_eq!(longest(begun_again, 0).await, Some(250), "older than that");
    let below = vec![archived(), failed(1, 0..50, 6)];
    assert_eq!(longest(below, 0).await, None, "no longer than the commit");

    let born = |(row, committed): (BatchRecord, bool), second: u32| {
        let at = Some(format!("2026-01-01T00:00:{second:02}+00:00"));
        let progress_end = row.progress_end.clone().with_born(at);
        let row = BatchRecord {
            progress_end,
            ..row
        };
        (row, committed)
    };
    let again = vec![born(archived(), 1), born(failed(1, 100..150, 6), 2)];
    assert_eq!(longest(again, 0).await, Some(150), "made at another time");
    let one = vec![born(archived(), 1), born(newer(), 1)];
    assert_eq!(longest(one, 0).await, Some(300));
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

/// Which other batches show that a spool was written over after a VERIFIED one.
#[tokio::test]
async fn a_later_batch_that_begins_below_the_end_shows_that_the_spool_was_begun_again() {
    use BatchState::*;
    let of = |range, at| row(PATH, Some(1), range, at);
    let asked = of(0..100, 5);
    let is_shown = async |before: Vec<(BatchRecord, BatchState)>, after: Vec<_>| {
        let mut rows = before;
        rows.push((asked.clone(), Verified));
        rows.extend(after);
        let store = ledger_in(&rows).await;
        let rows = rows_of_spools(&*store, &[&asked]).await;
        is_begun_again(&asked, rows.unwrap().get(PATH))
    };
    assert!(!is_shown(vec![], vec![]).await, "no other one");
    for state in [Failed, Superseded, Verified] {
        let below = (of(0..50, 6), state);
        assert!(is_shown(vec![], vec![below]).await, "{state}");
        let within = (of(50..150, 6), state);
        assert!(is_shown(vec![], vec![within]).await, "{state}, within");
        for end in [100, 120] {
            let all = (of(0..end, 6), state);
            assert!(!is_shown(vec![], vec![all]).await, "{state}, 0 to {end}");
        }
        let above = (of(100..150, 6), state);
        assert!(!is_shown(vec![], vec![above]).await, "{state}, above");
        let older = (of(0..50, 4), state);
        assert!(!is_shown(vec![older], vec![]).await, "{state}, older");
        let another = (row(PATH, Some(2), 0..50, 6), state);
        assert!(!is_shown(vec![], vec![another]).await, "{state}, another");
        let mut read_again = of(0..50, 6);
        read_again.resume = Some(marker(PATH, Some(1), 100, 200));
        let read_again = (read_again, state);
        assert!(!is_shown(vec![], vec![read_again]).await, "{state}, resume");
    }
    let one_time = (of(1..50, 5), Failed);
    assert!(is_shown(vec![], vec![one_time]).await, "of one time");
    let set_back = (of(0..50, 4), Failed);
    assert!(
        is_shown(vec![], vec![set_back]).await,
        "the clock was set back"
    );
    // Both are older by their times, but the ledger was given the later one first.
    let older = vec![(of(0..100, 4), Failed), (of(0..50, 3), Failed)];
    assert!(is_shown(older, vec![]).await, "not in one order");
    // More closed rows than a page of the ledger, all but the first of the same range.
    let mut closed = vec![(of(0..50, 6), Superseded)];
    for nth in 0..230 {
        let mut again = of(0..100, 7);
        again.batch_id = format!("again-{nth:03}");
        again.created_at = format!("2026-01-01T00:00:07.{nth:09}+00:00");
        closed.push((again, Superseded));
    }
    assert!(is_shown(vec![], closed).await, "on a later page");
    // The ledger does not have the row that is asked about.
    assert!(is_begun_again(&asked, None));
}

/// A batch above the position that the spool does not hold any more: the position is of
/// what it held then.
#[tokio::test]
async fn a_spool_that_does_not_hold_a_failed_batch_any_more_is_read_from_its_start() {
    let archived = || (row(PATH, Some(1), 100..200, 5), true);
    let none = Vec::<(String, u64, u64)>::new();
    let above = |inode, at| [archived(), (row(PATH, Some(inode), 200..300, at), false)];
    for now in [SpoolNow::Same, SpoolNow::Closed, SpoolNow::Gone] {
        assert_eq!(read_from_if(&above(1, 6), now).await, none, "{now:?}");
    }
    let from_the_start = vec![(PATH.to_owned(), 200, 0)];
    assert_eq!(
        read_from_if(&above(1, 6), SpoolNow::Other).await,
        from_the_start
    );
    // The position is of another file, which was there before.
    let since = read_from_if(&above(2, 6), SpoolNow::Other).await;
    assert_eq!(since, from_the_start);
    // It was there after the one that the batch is of, or the ledger does not show which.
    assert_eq!(read_from_if(&above(2, 4), SpoolNow::Other).await, none);
    let after = [above(2, 4)[1].clone(), archived()];
    assert_eq!(read_from_if(&after, SpoolNow::Other).await, none);
    // The position is of a later batch.
    let older = [(row(PATH, Some(1), 200..300, 4), false), archived()];
    assert_eq!(read_from_if(&older, SpoolNow::Other).await, none);
}

/// A failed batch of a file that was at the path for a while says nothing of the one that
/// an archived batch is of, if that one is known to be there still.
#[test]
fn a_batch_of_another_file_does_not_show_that_this_one_was_written_over() {
    let shown = |is_there, other_is_there| {
        let of = |inode, at| row(PATH, Some(inode), 0..100, at);
        let (asked, other) = (of(1, 5), of(2, 6));
        let rows = [(&asked, false, is_there), (&other, true, other_is_there)];
        let rows = rows.map(|(row, is_over, is_there)| RowOfSpool {
            batch_id: row.batch_id.clone(),
            created_at: row.created_at.clone(),
            unit: unit_key(&row.progress_end),
            start: start_position(&row.progress_start),
            end: end_position(&row.progress_end),
            is_over,
            is_there,
            run: 0,
        });
        is_over_since(&asked, Some(&rows.into()))
    };
    assert!(!shown(Some(true), Some(false)), "another file");
    assert!(shown(Some(true), Some(true)), "the same file");
    assert!(shown(Some(true), None), "it can be the same file");
    assert!(shown(None, Some(false)), "it can be a third file");
    assert!(shown(Some(false), Some(false)), "neither is there");
}

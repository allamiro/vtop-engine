//! A file is written over in place, and what it holds then begins with the same first
//! page. Batches of what it held before are still in the ledger, not committed, when the
//! engine starts. They say nothing about the new content: none of them may take the
//! position past lines that no batch has archived.
//!
//! The markers of a spool have no hash of anything behind the first page, so for a spool
//! only the order of the rows tells the two contents apart. Files and whole files are
//! asked the same.

use super::*;

const LINE: usize = 100;

/// An engine on an empty file, two lines to a batch.
async fn two_to_a_batch(source: Source, tag: &str) -> Rig {
    Rig::new(source, tag, &[APP], |cfg| {
        // A whole file's read is one record.
        cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
    })
    .await
}

/// The first line is longer than the page that a fingerprint covers: what the file holds
/// after it was written over begins with it too.
async fn write_the_page(rig: &mut Rig) -> Vec<u8> {
    rig.write_lines(APP, "page", 1, 4_100).await;
    let page = std::fs::read(rig.path(APP)).unwrap();
    assert!(page.len() > ContentFingerprint::MAX_LEN);
    page
}

/// The rows in `state`, by the byte they begin at.
async fn starts_of(rig: &Rig, state: BatchState) -> Vec<i128> {
    let rows = rig.rows().await;
    let rows = rows.iter().filter(|row| row.state == state);
    let mut starts: Vec<i128> = rows
        .map(|row| start_position(&row.progress_start))
        .collect();
    starts.sort_unstable();
    starts
}

const NOT_COMMITTED: [LedgerWrite; 1_000] = [LedgerWrite::To(BatchState::SourceCommitted); 1_000];

/// The ledger refused to record a batch as committed, and takes every write from now on.
/// No pass comes back to that batch: its row is left as an engine leaves it that stops.
async fn only_a_start_records_it(rig: &mut Rig, ledger: &FaultyLedger) {
    rig.pass_until_none_is_under_way().await;
    let left = std::mem::take(&mut rig.engine().unsettled);
    assert_eq!(left.len(), 1, "the control");
    ledger.armed.lock().unwrap().clear();
}

/// The lines that no object has, but for those of `gone`.
async fn lost_but_for(rig: &Rig, gone: &str) -> Vec<String> {
    let mut lost = rig.lines_lost().await;
    lost.retain(|group| !group.starts_with(gone));
    lost
}

/// The last batch of the old content failed. A start commits what was archived of the
/// new content, and hands the failed range back, which begins higher.
#[tokio::test]
async fn a_failed_range_of_the_old_content_does_not_take_the_position_on() {
    for source in [Source::SyslogSpool, Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = two_to_a_batch(source, "raised").await;
        let page = write_the_page(&mut rig).await;
        rig.write_lines(APP, "old", 5, LINE).await;
        FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        for _ in 0..1_000 {
            rig.store.refuse_once("-b4400-");
        }
        let is_whole = source == Source::WholeFile;
        rig.passes_until("the old content is read", |rows| {
            let are = |state| rows.iter().filter(|row| row.state == state).count();
            if is_whole {
                are(BatchState::Verified) > 0
            } else {
                are(BatchState::Verified) == 2 && are(BatchState::ReplayRequired) > 0
            }
        })
        .await;
        let begins_it = |row: &&BatchRecord| {
            row.state == BatchState::Verified && start_position(&row.progress_start) == 0
        };
        let before = rig.rows().await.iter().filter(begins_it).count();

        std::fs::write(rig.path(APP), &page).unwrap();
        rig.write_lines(APP, "new", 1, LINE).await;
        rig.passes_until("a batch of the new content is archived", |rows| {
            rows.iter().filter(begins_it).count() > before
        })
        .await;
        if !is_whole {
            let failed = starts_of(&rig, BatchState::ReplayRequired).await;
            assert!(failed.contains(&4_400), "{at}: {failed:?}");
        }
        rig.stop();
        rig.store.refused.lock().unwrap().clear();
        // Up to where the failed range begins, and no further.
        rig.write_lines(APP, "later", 2, LINE).await;
        rig.start().await;
        rig.settle().await;
        rig.write_lines(APP, "last", 4, LINE).await;
        for start in ["the first start", "another start"] {
            rig.settle().await;
            // The end of the old content is gone with it.
            let lost = lost_but_for(&rig, "old").await;
            assert_eq!(lost, Vec::<String>::new(), "{at}, after {start}");
            rig.stop();
            rig.start().await;
        }
    }
}

/// Batches of the old content are VERIFIED and were not recorded as committed. The first
/// start holds them back, as the first batch of the new content failed and is read again
/// below them. The second start finds the new content committed, and commits them.
/// If the ledger does not say which is older they are not committed past the position
/// either. If the spool is still shorter at another start, they can be of nothing that
/// it holds: they are recorded, and none is left for every start to look at.
#[tokio::test]
async fn a_verified_batch_of_the_old_content_does_not_take_the_position_on() {
    for (source, answers, again) in [
        (Source::SyslogSpool, true, false),
        (Source::SyslogSpool, true, true),
        (Source::SyslogSpool, false, false),
        (Source::File, true, false),
        (Source::WholeFile, true, false),
    ] {
        let at = format!("{source:?}, the ledger answers: {answers}, one more start: {again}");
        let mut rig = two_to_a_batch(source, &format!("held-{answers}-{again}")).await;
        let page = write_the_page(&mut rig).await;
        rig.write_lines(APP, "old", 5, LINE).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");

        FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        rig.write_lines(APP, "grown", 6, LINE).await;
        rig.passes_until("what was added is archived", |rows| {
            let verified = rows.iter().filter(|row| row.state == BatchState::Verified);
            verified.map(|row| end_position(&row.progress_end)).max() == Some(5_200)
        })
        .await;
        rig.pass_until_none_is_under_way().await;

        std::fs::write(rig.path(APP), &page).unwrap();
        for _ in 0..1_000 {
            rig.store.refuse_once("");
        }
        rig.write_lines(APP, "new", 2, LINE).await;
        rig.passes_until("the first batch of the new content failed", |rows| {
            rows.iter()
                .any(|row| row.state == BatchState::ReplayRequired)
        })
        .await;
        rig.stop();
        rig.store.refused.lock().unwrap().clear();
        rig.start().await;
        rig.settle().await;
        if source == Source::SyslogSpool {
            let waits = starts_of(&rig, BatchState::Verified).await;
            assert_eq!(waits, [4_600, 4_800, 5_000], "{at}: held back");
        }
        if again {
            rig.stop();
            rig.start().await;
            let waits = starts_of(&rig, BatchState::Verified).await;
            assert_eq!(waits, Vec::<i128>::new(), "{at}: the spool is shorter");
        }
        rig.stop();

        rig.write_lines(APP, "later", 12, LINE).await;
        let mut engine = rig.new_engine().await;
        if !answers {
            FaultyLedger::install(&mut engine, &[LedgerWrite::Order; 100]).await;
        }
        rig.recover(engine).await;
        // "grown" is archived, and in no committed batch while those wait.
        rig.settle().await;
        let lost = lost_but_for(&rig, "grown").await;
        assert_eq!(lost, Vec::<String>::new(), "{at}");
        rig.stop();
        rig.start().await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}, later");
    }
}

/// A batch of the old content that begins with the file is VERIFIED and was not recorded
/// as committed, and one of the new content begins there too and ends lower: it failed,
/// or its object cannot be read at the start. The old one does not take the position
/// past what follows the new one, whether or not a batch before both is committed: of
/// the same file, or of a longer one that was renamed since.
#[tokio::test]
async fn a_batch_of_the_old_content_that_begins_with_the_file_waits_for_the_new_one() {
    for (source, is_unread, before) in [
        (Source::SyslogSpool, false, "nothing"),
        (Source::SyslogSpool, false, "the same file"),
        (Source::SyslogSpool, false, "a renamed one"),
        (Source::SyslogSpool, true, "nothing"),
        (Source::SyslogSpool, true, "the same file"),
        (Source::SyslogSpool, true, "a renamed one"),
        (Source::File, false, "nothing"),
        (Source::File, false, "the same file"),
        (Source::File, false, "a renamed one"),
    ] {
        let at = format!("{source:?}, unread: {is_unread}, committed before: {before}");
        let tag = format!("from-the-first-{is_unread}-{}", before.replace(' ', "-"));
        let mut rig = two_to_a_batch(source, &tag).await;
        if before == "a renamed one" {
            // Longer than what each of the two contents is when it is archived.
            rig.write_lines(APP, "renamed", 60, LINE).await;
            rig.passes_until("all of the first file is archived", |rows| {
                let done = rows
                    .iter()
                    .filter(|row| row.state == BatchState::SourceCommitted);
                done.map(|row| end_position(&row.progress_end)).max() == Some(6_000)
            })
            .await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
            // Kept, so that no other file gets its inode number.
            let away = rig.dir.path().join("elsewhere");
            std::fs::rename(rig.path(APP), away).unwrap();
        }
        let page = write_the_page(&mut rig).await;
        if before == "the same file" {
            rig.write_lines(APP, "first", 3, LINE).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
            std::fs::write(rig.path(APP), &page).unwrap();
        }
        FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        let is_verified = |end: i128| {
            move |rows: &[BatchRecord]| {
                rows.iter().any(|row| {
                    row.state == BatchState::Verified
                        && (
                            start_position(&row.progress_start),
                            end_position(&row.progress_end),
                        ) == (0, end)
                })
            }
        };
        rig.write_lines(APP, "old", 1, LINE).await;
        rig.passes_until("the old content is archived", is_verified(4_200))
            .await;
        rig.pass_until_none_is_under_way().await;

        std::fs::write(rig.path(APP), &page).unwrap();
        if !is_unread {
            for _ in 0..1_000 {
                rig.store.refuse_once("");
            }
        }
        rig.write_lines(APP, "new", 1, LINE / 2).await;
        if is_unread {
            rig.passes_until("the new content is archived", is_verified(4_150))
                .await;
        } else {
            rig.passes_until("the new content failed", |rows| {
                rows.iter()
                    .any(|row| row.state == BatchState::ReplayRequired)
            })
            .await;
        }
        let rows = rig.rows().await;
        rig.stop();
        rig.store.refused.lock().unwrap().clear();
        // One line of it is across the end of the old batch.
        rig.write_lines(APP, "later", 4, LINE).await;
        if is_unread {
            let row = rows
                .iter()
                .find(|row| end_position(&row.progress_end) == 4_150)
                .unwrap();
            let object = row.object_uri.clone().unwrap();
            rig.store.silence(Silence::Forbidden, &object);
        }
        rig.start().await;
        rig.settle().await;
        rig.store.speak();
        rig.settle().await;
        rig.write_lines(APP, "last", 4, LINE).await;
        for start in ["the first start", "another start"] {
            rig.settle().await;
            let lost = lost_but_for(&rig, "old").await;
            assert_eq!(lost, Vec::<String>::new(), "{at}, after {start}");
            rig.stop();
            rig.start().await;
        }
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}, later");
    }
}

/// Three batches of the old content are archived and not recorded as committed. The first
/// two of the new content end within the first page, so the old ones hold their bytes,
/// and a start closes their rows, or the engine did while the store was away. What
/// follows them has no row. They still show that the spool was written over: the third
/// old batch does not take the position past the new lines.
#[tokio::test]
async fn a_closed_batch_of_the_new_content_holds_the_old_ones_back() {
    for (source, is_store_away, is_spool_away) in [
        (Source::SyslogSpool, false, false),
        (Source::SyslogSpool, true, false),
        (Source::SyslogSpool, false, true),
        (Source::File, false, false),
    ] {
        let at = format!("{source:?}, away: the store {is_store_away}, the spool {is_spool_away}");
        let tag = format!("closed-rows-{is_store_away}-{is_spool_away}");
        let mut rig = Rig::new(source, &tag, &[APP], |cfg| cfg.batching.max_records = 20).await;
        rig.write_lines(APP, "page", 41, LINE).await;
        let page = std::fs::read(rig.path(APP)).unwrap();
        assert!(page.len() > ContentFingerprint::MAX_LEN);
        FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        rig.write_lines(APP, "old", 19, LINE).await;
        rig.passes_until("the old content is archived", |rows| {
            let verified = rows.iter().filter(|row| row.state == BatchState::Verified);
            verified.count() == 3
        })
        .await;
        rig.pass_until_none_is_under_way().await;

        if is_store_away {
            rig.stop();
            rig.store.shut(Silence::Forbidden);
        } else {
            // Not found to be stored already, and refused.
            for _ in 0..1_000 {
                rig.store.refuse_head_once("");
                rig.store.refuse_once("");
            }
        }
        std::fs::write(rig.path(APP), &page).unwrap();
        if is_store_away {
            rig.start().await;
        }
        let failed = [
            BatchState::Failed,
            BatchState::ReplayRequired,
            BatchState::Superseded,
        ];
        rig.passes_until("two batches of the new content failed", |rows| {
            [0, 2_000].iter().all(|start| {
                let of = |row: &&BatchRecord| start_position(&row.progress_start) == *start;
                let mut rows = rows.iter().filter(of);
                rows.any(|row| failed.contains(&row.state))
            })
        })
        .await;
        rig.stop();
        rig.store.refused.lock().unwrap().clear();
        rig.store.refused_heads.lock().unwrap().clear();
        rig.store.speak();
        rig.write_lines(APP, "new", 24, LINE).await;
        rig.start().await;
        let closed = starts_of(&rig, BatchState::Superseded).await;
        if source == Source::SyslogSpool {
            assert!(
                closed.contains(&0) && closed.contains(&2_000),
                "{at}: {closed:?}"
            );
        }
        if is_spool_away {
            // One start finds nothing at the path, as if the disk were not mounted.
            rig.stop();
            let away = rig.dir.path().join("away");
            std::fs::rename(rig.path(APP), &away).unwrap();
            rig.start().await;
            let committed = starts_of(&rig, BatchState::SourceCommitted).await;
            // The start before has committed that one: the batch at byte 0 of the new
            // content has all of it.
            assert_eq!(committed, [0], "{at}");
            rig.stop();
            std::fs::rename(&away, rig.path(APP)).unwrap();
            rig.start().await;
        }
        for start in ["the first start", "another start"] {
            rig.settle().await;
            let lost = rig.lines_lost().await;
            assert_eq!(lost, Vec::<String>::new(), "{at}, after {start}");
            rig.stop();
            rig.start().await;
        }
    }
}

/// The batch of the new content is another engine's: its lease has not run out, and that
/// of the old batch has. It shows that the spool was written over all the same.
#[tokio::test]
async fn a_batch_of_another_engine_holds_the_old_one_back() {
    for source in [Source::SyslogSpool, Source::File] {
        let at = format!("{source:?}");
        let mut rig = two_to_a_batch(source, "of-another-engine").await;
        let page = write_the_page(&mut rig).await;
        FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        rig.write_lines(APP, "old", 1, LINE).await;
        rig.passes_until("the old content is archived", |rows| {
            rows.iter().any(|row| row.state == BatchState::Verified)
        })
        .await;
        rig.pass_until_none_is_under_way().await;
        std::fs::write(rig.path(APP), &page).unwrap();
        for _ in 0..1_000 {
            rig.store.refuse_once("");
        }
        rig.write_lines(APP, "new", 1, LINE / 2).await;
        rig.passes_until("the new content failed", |rows| {
            let mut failed = rows.iter();
            failed.any(|row| row.state == BatchState::ReplayRequired)
        })
        .await;
        rig.stop();
        rig.store.refused.lock().unwrap().clear();
        change_ledger(
            &rig.cfg,
            "UPDATE batches SET owner = 'another', \
             lease_expires_at = '2999-01-01T00:00:00.000000000+00:00' \
             WHERE state = 'replay_required';"
                .to_owned(),
        )
        .await;
        rig.write_lines(APP, "later", 4, LINE).await;
        rig.start().await;
        let left = starts_of(&rig, BatchState::ReplayRequired).await;
        assert!(!left.is_empty(), "{at}: the control");
        rig.settle().await;
        let lost = lost_but_for(&rig, "old").await;
        assert_eq!(lost, Vec::<String>::new(), "{at}");
    }
}

/// The object of a VERIFIED batch cannot be read, and one above it is committed. No start
/// reads the source again for that: it would at each one, for as long as that goes on.
#[tokio::test]
async fn a_batch_that_cannot_be_read_does_not_have_its_source_read_at_every_start() {
    for source in [Source::SyslogSpool, Source::File] {
        let at = format!("{source:?}");
        let mut rig = two_to_a_batch(source, "unread-below").await;
        write_the_page(&mut rig).await;
        rig.write_lines(APP, "first", 1, LINE).await;
        rig.settle().await;
        let ledger = FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        rig.write_lines(APP, "lower", 2, LINE).await;
        let is_lower = |row: &&BatchRecord| start_position(&row.progress_start) == 4_200;
        rig.passes_until("the lower one is archived", |rows| {
            let lower = rows.iter().find(is_lower);
            lower.is_some_and(|row| row.state == BatchState::Verified)
        })
        .await;
        let rows = rig.rows().await;
        let lower = rows.iter().find(is_lower).unwrap().clone();
        only_a_start_records_it(&mut rig, &ledger).await;
        rig.write_lines(APP, "upper", 2, LINE).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["lower"], "{at}: the control");
        let object = lower.object_uri.clone().unwrap();
        rig.store.silence(Silence::Forbidden, &object);
        let made = rig.rows().await.len();
        for start in 1..=3 {
            rig.stop();
            rig.start().await;
            rig.settle().await;
            assert_eq!(rig.rows().await.len(), made, "{at}: start {start} read");
        }
        rig.store.speak();
        rig.stop();
        rig.start().await;
        rig.settle().await;
        rig.assert_once(&at).await;
    }
}

/// A batch of the old content is VERIFIED, and one of the new content is committed. The
/// spool is shorter than the old one was when the start looks at it, and longer once the
/// start has asked the ledger about copies. The ledger does not answer that either, so
/// the row is settled by a pass. Neither takes the position on.
#[tokio::test]
async fn a_spool_that_grows_while_it_is_judged_keeps_its_position() {
    for source in [Source::SyslogSpool, Source::File] {
        let at = format!("{source:?}");
        let mut rig = two_to_a_batch(source, "grows-meanwhile").await;
        let page = write_the_page(&mut rig).await;
        rig.write_lines(APP, "first", 1, LINE).await;
        rig.settle().await;
        let ledger = FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        rig.write_lines(APP, "old", 2, LINE).await;
        let is_old = |row: &&BatchRecord| start_position(&row.progress_start) == 4_200;
        rig.passes_until("the old content is archived", |rows| {
            let old = rows.iter().find(is_old);
            old.is_some_and(|row| row.state == BatchState::Verified)
        })
        .await;
        only_a_start_records_it(&mut rig, &ledger).await;

        std::fs::write(rig.path(APP), &page).unwrap();
        rig.write_lines(APP, "new", 1, LINE / 2).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["old"], "{at}: the control");
        rig.stop();

        // Appended when the ledger refuses to answer.
        let from = rig.written.len();
        let path = rig.path(APP);
        let before = std::fs::read(&path).unwrap();
        rig.write_lines(APP, "later", 4, LINE).await;
        assert!(rig.written.len() > from);
        let grown = std::fs::read(&path).unwrap();
        // The same file, cut to what it was.
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(before.len() as u64).unwrap();
        let mut engine = rig.new_engine().await;
        let rest = grown[before.len()..].to_vec();
        let grow = move || {
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            file.write_all(&rest).unwrap();
        };
        FaultyLedger::install_and(&mut engine, &[LedgerWrite::Copies], grow).await;
        rig.recover(engine).await;
        let len = std::fs::metadata(rig.path(APP)).unwrap().len();
        assert_eq!(len, grown.len() as u64, "{at}: the control");
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
        rig.stop();
        rig.start().await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}, later");
    }
}

/// The source of a batch is committed, and the ledger refuses the row. The file is
/// written over, a pass reads what it holds then, and it grows past the end of the batch
/// before the row is written. The position stays in the new content.
#[tokio::test]
async fn a_row_that_is_written_later_does_not_take_the_position_on() {
    for source in [Source::SyslogSpool, Source::File] {
        let at = format!("{source:?}");
        let mut rig = two_to_a_batch(source, "row-later").await;
        let page = write_the_page(&mut rig).await;
        rig.write_lines(APP, "first", 1, LINE).await;
        rig.settle().await;
        let ledger = FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        rig.write_lines(APP, "old", 2, LINE).await;
        rig.passes_until("the old content is archived", |rows| {
            let old = rows
                .iter()
                .find(|row| start_position(&row.progress_start) == 4_200);
            old.is_some_and(|row| row.state == BatchState::Verified)
        })
        .await;
        rig.pass_until_none_is_under_way().await;
        // The ledger goes on refusing that row alone.
        let left = std::mem::take(&mut rig.engine().unsettled);
        assert_eq!(left.len(), 1, "{at}: the control");
        ledger.armed.lock().unwrap().clear();
        std::fs::write(rig.path(APP), &page).unwrap();
        rig.write_lines(APP, "new", 1, LINE / 2).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["old"], "{at}: the control");
        // Past the end of the old batch, and no pass has read that yet.
        rig.write_lines(APP, "later", 4, LINE).await;
        let source_type = source.source_type();
        let engine = rig.engine();
        engine.unsettled = left;
        let mut adapter = engine.adapters.remove(&source_type).unwrap();
        let settling = engine.settle_verified(adapter.as_mut(), &source_type, 1);
        Box::pin(settling).await;
        engine.adapters.insert(source_type, adapter);
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
    }
}

/// The file is written over and is shorter, and its last batches had failed or are
/// archived. The new content ends within the range of one of them, and grows no more: its
/// last line does not wait for the end of that range.
#[tokio::test]
async fn the_last_line_does_not_wait_for_a_range_that_the_file_does_not_hold() {
    for source in [Source::SyslogSpool, Source::File] {
        let at = format!("{source:?}");
        let mut rig = two_to_a_batch(source, "last-line").await;
        let page = write_the_page(&mut rig).await;
        rig.write_lines(APP, "first", 1, LINE).await;
        rig.settle().await;
        FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        for _ in 0..1_000 {
            rig.store.refuse_once("-b4200-");
        }
        rig.write_lines(APP, "old", 6, LINE).await;
        rig.passes_until("a batch failed, and one above it is archived", |rows| {
            let has = |start, states: &[BatchState]| {
                let of = |row: &BatchRecord| start_position(&row.progress_start) == start;
                rows.iter()
                    .any(|row| of(row) && states.contains(&row.state))
            };
            has(4_200, &[BatchState::Failed, BatchState::ReplayRequired])
                && has(4_400, &[BatchState::Verified])
        })
        .await;
        rig.stop();
        rig.store.refused.lock().unwrap().clear();

        std::fs::write(rig.path(APP), &page).unwrap();
        rig.write_lines(APP, "new", 2, LINE).await;
        for start in ["the first start", "another start"] {
            rig.start().await;
            rig.settle().await;
            // Nothing has the lines of the batch that failed.
            let lost = lost_but_for(&rig, "old").await;
            assert_eq!(lost, Vec::<String>::new(), "{at}, after {start}");
            rig.stop();
        }
    }
}

/// When the engine finds that the file was written over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seen {
    /// The file cannot be opened at the start, and can be opened after it.
    OnceItCanBeOpened,
    /// It was moved away before the start, and is moved back after it.
    OnceItIsThere,
    /// The engine runs.
    WhileItRuns,
}

/// The same, but no start can tell that the file does not hold the range: only the first
/// read of the new content can.
///
/// The new content ends within the range of the first batch that failed, or within that of
/// the second.
async fn the_last_line_does_not_wait_when(seen: Seen) {
    use std::os::unix::fs::PermissionsExt;
    let sources = [Source::SyslogSpool, Source::File];
    for (source, lines) in sources.into_iter().flat_map(|s| [(s, 2), (s, 4)]) {
        let at = format!("{source:?}, {seen:?}, {lines} lines");
        let tag = format!("last-line-{seen:?}-{lines}");
        let mut rig = two_to_a_batch(source, &tag).await;
        let page = write_the_page(&mut rig).await;
        rig.write_lines(APP, "first", 1, LINE).await;
        rig.settle().await;
        let ledger = FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        for _ in 0..1_000 {
            rig.store.refuse_once("-b4200-");
            rig.store.refuse_once("-b4400-");
        }
        rig.write_lines(APP, "old", 6, LINE).await;
        rig.passes_until("two batches failed", |rows| {
            [4_200, 4_400].iter().all(|start| {
                rows.iter().any(|row| {
                    start_position(&row.progress_start) == *start
                        && [BatchState::Failed, BatchState::ReplayRequired].contains(&row.state)
                })
            })
        })
        .await;
        let mode = |rig: &Rig, mode| {
            let mode = std::fs::Permissions::from_mode(mode);
            std::fs::set_permissions(rig.path(APP), mode).unwrap();
        };
        if seen != Seen::WhileItRuns {
            rig.stop();
        }
        if seen == Seen::OnceItIsThere {
            let away = tempfile::tempdir().unwrap();
            let aside = away.path().join("aside");
            std::fs::rename(rig.path(APP), &aside).unwrap();
            rig.start().await;
            rig.settle().await;
            std::fs::rename(&aside, rig.path(APP)).unwrap();
        }
        std::fs::write(rig.path(APP), &page).unwrap();
        rig.write_lines(APP, "new", lines, LINE).await;
        if seen == Seen::OnceItCanBeOpened {
            mode(&rig, 0o000);
            rig.start().await;
            rig.settle().await;
            mode(&rig, 0o644);
        }
        rig.store.refused.lock().unwrap().clear();
        ledger.armed.lock().unwrap().clear();
        rig.settle().await;
        // Nothing has the lines of the batches that failed.
        let lost = lost_but_for(&rig, "old").await;
        assert_eq!(lost, Vec::<String>::new(), "{at}");
        rig.stop();
    }
}

#[tokio::test]
async fn the_last_line_does_not_wait_when_the_file_cannot_be_opened_at_the_start() {
    the_last_line_does_not_wait_when(Seen::OnceItCanBeOpened).await;
}

#[tokio::test]
async fn the_last_line_does_not_wait_when_there_is_no_file_at_the_start() {
    the_last_line_does_not_wait_when(Seen::OnceItIsThere).await;
}

#[tokio::test]
async fn the_last_line_does_not_wait_when_the_file_is_written_over_while_the_engine_runs() {
    the_last_line_does_not_wait_when(Seen::WhileItRuns).await;
}

/// A batch of the old content is on its way to the store when the file is written over, and
/// one of the new content follows it, which begins at the same byte or below. Both fail.
/// The new one is not read again with the old one, so it is handed back by itself.
///
/// `paged`: both contents begin with the same first page. Otherwise both are shorter than
/// that, and what a marker says of the first bytes cannot be compared. `committed`: the
/// batch of the old content has a commit below it, or is the first of the file.
/// `together`: the engine hears of both in one pass, or of the old one first.
#[tokio::test]
async fn the_first_batch_of_the_new_content_is_read_again_beside_a_failed_old_one() {
    let none = Vec::<String>::new();
    for source in [Source::SyslogSpool, Source::File, Source::WholeFile] {
        for (paged, committed, together) in cases_of_eight() {
            // Each read of a whole file is one record. The first is from its first byte.
            if source == Source::WholeFile && committed {
                continue;
            }
            let at = format!(
                "{source:?}, the same page: {paged}, a commit below: {committed}, \
                 together: {together}"
            );
            let tag = format!("beside-{paged}-{committed}-{together}");
            let mut rig = two_to_a_batch(source, &tag).await;
            let page = if paged {
                write_the_page(&mut rig).await
            } else {
                Vec::new()
            };
            // The page is a record too.
            let two = 2 - usize::from(paged);
            if committed {
                rig.write_lines(APP, "first", two, LINE).await;
                rig.settle().await;
                assert_eq!(rig.lines_lost().await, none, "{at}");
            }
            let from = if committed {
                std::fs::metadata(rig.path(APP)).unwrap().len()
            } else {
                0
            };
            let part = format!("-b{from}-");
            let old = rig.store.gate(&part);
            // One line more than a batch if it is the first: the new content is shorter.
            let lines = if committed { 2 } else { two + 1 };
            rig.write_lines(APP, "old", lines, LINE).await;
            let is_on_its_way = |row: &BatchRecord| {
                start_position(&row.progress_start) == i128::from(from)
                    && row.state == BatchState::Checksummed
            };
            rig.passes_until("the old batch is on its way", |rows| {
                rows.iter().any(is_on_its_way)
            })
            .await;
            until_held(&old).await;
            rig.store.gates.lock().unwrap().clear();
            let new = rig.store.gate("-b0-");

            std::fs::write(rig.path(APP), &page).unwrap();
            rig.write_lines(APP, "new", two, LINE).await;
            // Not all rows: the last line of the old content can get one now.
            let known = begin_at_zero(&rig.rows().await);
            rig.passes_until("the new batch is on its way", |rows| {
                begin_at_zero(rows) > known
            })
            .await;
            until_held(&new).await;

            rig.store.refuse_once(&part);
            old.add_permits(1_000);
            until_failed(&rig, 1, &at).await;
            if !together {
                for _ in 0..3 {
                    rig.pass_unforced().await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
            rig.store.refuse_once("-b0-");
            new.add_permits(1_000);
            until_failed(&rig, 2, &at).await;
            until_all_ended(rig.engine()).await;
            rig.settle().await;
            let lost = lost_but_for(&rig, "old").await;
            assert_eq!(lost, none, "{at}: {:?}", rig.rows().await);
            let twice = rig.groups(|copies| copies > 1).await;
            let is_new = |group: &String| group.starts_with("new");
            assert!(!twice.iter().any(is_new), "{at}, twice: {twice:?}");
            rig.stop();
        }
    }
}

/// Both contents begin with the same lines, and the source reads the range of the failed old
/// batch again. The batch of the new content that begins at the same byte is read again
/// with it then. If it fails as well, the source must not go back a second time: while the
/// store refuses each upload, nothing above that range would be read.
#[tokio::test]
async fn a_second_batch_from_the_same_byte_does_not_send_the_source_back_again() {
    let none = Vec::<String>::new();
    for source in [Source::File, Source::SyslogSpool] {
        let at = format!("{source:?}");
        let mut rig = two_to_a_batch(source, "the-same-byte").await;
        // The page is a record too.
        write_the_page(&mut rig).await;
        rig.write_lines(APP, "both", 1, LINE).await;
        let both = std::fs::read(rig.path(APP)).unwrap();
        let old = rig.store.gate("-b0-");
        rig.write_lines(APP, "old", 1, LINE).await;
        rig.passes_until("the old batch", |rows| begin_at_zero(rows) == 1)
            .await;
        until_held(&old).await;

        rig.store.gates.lock().unwrap().clear();
        let new = rig.store.gate("-b0-");
        std::fs::write(rig.path(APP), &both).unwrap();
        rig.passes_until("the new batch", |rows| begin_at_zero(rows) == 2)
            .await;
        until_held(&new).await;
        // As long as the old content was: a file refuses the old range before that.
        rig.write_lines(APP, "new", 1, LINE).await;

        rig.store.gates.lock().unwrap().clear();
        let again = rig.store.gate("-b0-");
        fail_and_pass(&mut rig, "-b0-", &old, 1).await;
        rig.passes_until("it is read again", |rows| begin_at_zero(rows) == 3)
            .await;
        until_held(&again).await;
        let queue = rig.engine().inflight.values().flatten();
        let from_zero = queue.filter(|batch| start_position(&batch.window.start) == 0);
        let marks: Vec<_> = from_zero.map(|batch| batch.superseded).collect();
        assert_eq!(marks, [true, false], "{at}: {:?}", rig.rows().await);

        let read = begin_at_zero(&rig.rows().await);
        fail_and_pass(&mut rig, "-b0-", &new, 2).await;
        // What is above is read while that range is still on its way.
        let rows = rig.rows().await.len();
        rig.write_lines(APP, "new", 2, LINE).await;
        rig.passes_until("the next batch", |now| now.len() > rows)
            .await;
        let rows = rig.rows().await;
        assert_eq!(begin_at_zero(&rows), read, "{at}: {rows:?}");

        again.add_permits(1_000);
        rig.settle().await;
        let rows = rig.rows().await;
        assert_eq!(lost_but_for(&rig, "old").await, none, "{at}: {rows:?}");
        let twice = rig.groups(|copies| copies > 1).await;
        assert!(twice.is_empty(), "{at}, twice: {twice:?}");
        rig.stop();
    }
}

/// The failed old batch and those of the new content have the same range, and nothing follows
/// them. The source must take the one that is read again for what the file holds now: else
/// its position stays below that range, and the batch above the rewind is held for ever.
#[tokio::test]
async fn a_batch_with_the_range_of_a_failed_one_moves_the_position() {
    for (source, delete) in [
        (Source::File, false),
        (Source::File, true),
        (Source::WholeFile, false),
        (Source::WholeFile, true),
    ] {
        let at = format!("{source:?}, delete_after_commit: {delete}");
        let tag = format!("the-same-range-{delete}");
        let mut rig = Rig::new(source, &tag, &[APP], |cfg| {
            cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
            let file = cfg.sources.file.as_mut().unwrap();
            file.delete_after_commit = delete;
            file.delete_quiet_seconds = 0;
            file.delete_without_open_check = true;
        })
        .await;
        write_the_page(&mut rig).await;
        rig.write_lines(APP, "both", 1, LINE).await;
        let both = std::fs::read(rig.path(APP)).unwrap();
        let old = rig.store.gate("-b0-");
        rig.passes_until("the old batch", |rows| begin_at_zero(rows) == 1)
            .await;
        until_held(&old).await;
        // Read too, so that the file is seen to be shorter after it.
        rig.write_lines(APP, "old", 1, LINE).await;
        for _ in 0..5 {
            rig.pass_unforced().await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        rig.store.gates.lock().unwrap().clear();
        let new = rig.store.gate("-b0-");
        std::fs::write(rig.path(APP), &both).unwrap();
        rig.passes_until("the new batch", |rows| begin_at_zero(rows) == 2)
            .await;
        until_held(&new).await;

        rig.store.gates.lock().unwrap().clear();
        let again = rig.store.gate("-b0-");
        fail_and_pass(&mut rig, "-b0-", &old, 1).await;
        rig.passes_until("it is read again", |rows| begin_at_zero(rows) == 3)
            .await;
        new.add_permits(1_000);
        again.add_permits(1_000);
        rig.settle().await;
        assert_eq!(
            lost_but_for(&rig, "old").await,
            Vec::<String>::new(),
            "{at}"
        );
        let rows = rig.rows().await;
        let from_zero = rows
            .iter()
            .filter(|r| start_position(&r.progress_start) == 0);
        let states: Vec<_> = from_zero.map(|row| row.state).collect();
        assert!(
            states.contains(&BatchState::SourceCommitted),
            "{at}: {rows:?}"
        );
        assert_eq!(rig.path(APP).exists(), !delete, "{at}: {rows:?}");
        // With the file gone nothing shows that the held one is of it, until a start.
        let is_held = states.contains(&BatchState::Verified);
        assert!(delete || !is_held, "{at}: {rows:?}");
        rig.stop();
    }
}

fn begin_at_zero(rows: &[BatchRecord]) -> usize {
    let starts = rows.iter().map(|row| start_position(&row.progress_start));
    starts.filter(|start| *start == 0).count()
}

/// All answers to three questions.
fn cases_of_eight() -> impl Iterator<Item = (bool, bool, bool)> {
    (0..8).map(|n| (n & 1 == 1, n & 2 == 2, n & 4 == 4))
}

/// Wait, without a pass, until so many batches have failed.
async fn until_failed(rig: &Rig, batches: usize, at: &str) {
    for _ in 0..500 {
        let rows = rig.rows().await;
        let failed = [BatchState::Failed, BatchState::ReplayRequired];
        if rows
            .iter()
            .filter(|row| failed.contains(&row.state))
            .count()
            >= batches
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("{at}: no {batches} failed batches: {:?}", rig.rows().await);
}

/// The source refuses to read the old batch again. A batch of the new content begins above
/// it, and was taken for one that is not read again either. It is, if it fails: by itself,
/// or with the one below it if that fails first (`both`).
#[tokio::test]
async fn a_batch_above_a_refused_range_is_read_again_when_it_fails() {
    let none = Vec::<String>::new();
    for both in [true, false] {
        let mut rig = two_to_a_batch(Source::File, &format!("above-a-refused-range-{both}")).await;
        rig.write(APP, "first", 2).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, none);
        let hold = |rig: &Rig, part| {
            rig.store.gates.lock().unwrap().clear();
            rig.store.gate(part)
        };
        let old = hold(&rig, "-b40-");
        rig.write(APP, "old", 2).await;
        rig.passes_until("the old batch is on its way", |rows| {
            let is_old = |row: &BatchRecord| start_position(&row.progress_start) == 40;
            rows.iter()
                .any(|row| is_old(row) && row.state == BatchState::Checksummed)
        })
        .await;
        until_held(&old).await;

        let new = hold(&rig, "-b40-");
        let last = rig.store.gate("-b80-");
        std::fs::write(rig.path(APP), "").unwrap();
        rig.write(APP, "new", 2).await;
        let rows = rig.rows().await.len();
        rig.passes_until("the first new batch", |now| now.len() > rows)
            .await;
        // Only now is the file as long as the old batch says.
        rig.write(APP, "new", 4).await;
        rig.passes_until("two more", |now| now.len() >= rows + 3)
            .await;
        until_held(&new).await;
        until_held(&last).await;

        let marks = |rig: &Rig| {
            let queue = rig.engine.as_ref().unwrap().inflight.values().flatten();
            let mut marks: Vec<_> = queue
                .map(|e| {
                    (
                        start_position(&e.window.start),
                        e.superseded,
                        e.not_read_again,
                    )
                })
                .collect();
            marks.dedup();
            marks
        };
        fail_and_pass(&mut rig, "-b40-", &old, 1).await;
        assert_eq!(marks(&rig), [(40, false, false), (80, false, false)]);
        if both {
            fail_and_pass(&mut rig, "-b40-", &new, 2).await;
            let left = marks(&rig);
            assert_eq!(left.first(), Some(&(80, true, false)), "{left:?}");
        } else {
            new.add_permits(1_000);
        }
        fail_and_pass(&mut rig, "-b80-", &last, 2 + usize::from(both)).await;
        rig.settle().await;
        assert_eq!(
            lost_but_for(&rig, "old").await,
            none,
            "both: {both}: {:?}",
            rig.rows().await
        );
        let twice = rig.groups(|copies| copies > 1).await;
        let is_new = |group: &String| group.starts_with("new");
        assert!(!twice.iter().any(is_new), "both: {both}, twice: {twice:?}");
    }
}

/// Two batches of the old content are on their way when a spool is written over with the
/// same first page. The lower one is archived. Another batch fails, and the position goes
/// back. The archived batch must not count for the new content then: the position would go
/// to its end, past lines that nobody has read.
#[tokio::test]
async fn an_archived_batch_of_the_old_content_does_not_count_after_the_position_went_back() {
    // The one that fails: the upper one or the first of the new content. Whether the engine
    // hears of both in one pass.
    for (is_upper, together) in [(true, true), (true, false), (false, false)] {
        let at = format!("the upper one fails: {is_upper}, in one pass: {together}");
        let tag = format!("went-back-{is_upper}-{together}");
        let mut rig = two_to_a_batch(Source::SyslogSpool, &tag).await;
        let page = write_the_page(&mut rig).await;
        rig.write_lines(APP, "first", 1, LINE).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
        let from = std::fs::metadata(rig.path(APP)).unwrap().len();
        let above = from + 2 * LINE as u64;
        let lower = rig.store.gate(&format!("-b{from}-"));
        let upper = rig.store.gate(&format!("-b{above}-"));
        let before = rig.rows().await.len();
        rig.write_lines(APP, "old", 4, LINE).await;
        rig.passes_until("both are on their way", |rows| rows.len() == before + 2)
            .await;
        until_held(&lower).await;
        until_held(&upper).await;

        let first = rig.store.gate("-b0-");
        std::fs::write(rig.path(APP), &page).unwrap();
        rig.write_lines(APP, "new", 1, LINE).await;
        rig.passes_until("the first new batch", |rows| rows.len() == before + 3)
            .await;
        until_held(&first).await;

        let (part, fails) = if is_upper {
            (format!("-b{above}-"), &upper)
        } else {
            ("-b0-".to_owned(), &first)
        };
        if together {
            rig.store.refuse_once(&part);
            fails.add_permits(1_000);
        } else {
            fail_and_pass(&mut rig, &part, fails, 1).await;
        }
        // Longer than the old content was. No pass reads it before the lower batch ends.
        rig.write_lines(APP, "new", 6, LINE).await;
        for gate in [&lower, &first, &upper] {
            gate.add_permits(1_000);
        }
        until_all_ended(rig.engine()).await;
        until_failed(&rig, 1, &at).await;
        rig.settle().await;
        let lost = lost_but_for(&rig, "old").await;
        assert_eq!(lost, Vec::<String>::new(), "{at}: {:?}", rig.rows().await);
        rig.stop();
    }
}

/// Until an upload waits for `gate`: it holds the gate then, beside the test and the store.
async fn until_held(gate: &Arc<tokio::sync::Semaphore>) {
    for _ in 0..5_000 {
        if Arc::strong_count(gate) > 2 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("no upload waits for the gate");
}

/// Until all batches under way have ended, before the engine looks at any.
async fn until_all_ended(engine: &Engine) {
    let has_ended = |batch: &InFlight| batch.task.as_ref().is_none_or(|task| task.is_finished());
    for _ in 0..5_000 {
        if engine.inflight.values().flatten().all(has_ended) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("a batch did not end");
}

/// Let the batch at `gate` fail, `failed` with it, and give the engine three passes.
async fn fail_and_pass(rig: &mut Rig, part: &str, gate: &tokio::sync::Semaphore, failed: usize) {
    rig.store.refuse_once(part);
    gate.add_permits(1_000);
    until_failed(rig, failed, part).await;
    for _ in 0..3 {
        rig.pass_unforced().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The first batch of the file is archived and not recorded as committed, and the one after
/// it failed. The file is written over and still holds the ranges of both. It is shorter
/// than it was when the second was read, and only that shows it. The start commits the
/// first, and does not go on from its end. With no commit before, or one of what the file
/// held before both.
#[tokio::test]
async fn a_file_shorter_than_at_its_last_batch_is_read_from_its_start() {
    for (source, committed) in [
        (Source::SyslogSpool, false),
        (Source::SyslogSpool, true),
        (Source::File, false),
        (Source::File, true),
    ] {
        let at = format!("{source:?}, a commit before: {committed}");
        let mut rig = two_to_a_batch(source, &format!("shorter-{committed}")).await;
        let page = write_the_page(&mut rig).await;
        if committed {
            rig.write_lines(APP, "before", 5, LINE).await;
            rig.settle().await;
            std::fs::write(rig.path(APP), &page).unwrap();
        }
        FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
        for _ in 0..1_000 {
            rig.store.refuse_once("-b4200-");
        }
        rig.write_lines(APP, "first", 1, LINE).await;
        let has = |rows: &[BatchRecord], start, states: &[BatchState]| {
            let is = |row: &BatchRecord| start_position(&row.progress_start) == start;
            rows.iter()
                .any(|row| is(row) && states.contains(&row.state))
        };
        rig.passes_until("the first batch is archived", |rows| {
            has(rows, 0, &[BatchState::Verified])
        })
        .await;
        // The third of them is in no batch.
        rig.write_lines(APP, "old", 3, LINE).await;
        rig.passes_until("the next one failed", |rows| {
            has(
                rows,
                4_200,
                &[BatchState::Failed, BatchState::ReplayRequired],
            )
        })
        .await;
        rig.stop();
        rig.store.refused.lock().unwrap().clear();

        std::fs::write(rig.path(APP), &page).unwrap();
        rig.write_lines(APP, "new", 3, LINE).await;
        rig.start().await;
        rig.settle().await;
        let lost = lost_but_for(&rig, "old").await;
        assert_eq!(lost, Vec::<String>::new(), "{at}");
        rig.stop();
    }
}

/// What became of the last batch of the old content.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Last {
    /// It is archived and not recorded as committed.
    Verified,
    /// The same, and the file is written over during a start: after that has looked at
    /// the rows, and before it looks at this batch.
    VerifiedAtTheClaim,
    /// The same, after the start has looked at the batch, and before it commits it.
    VerifiedAtTheCommit,
    /// The same as the first, and the start cannot read the object.
    VerifiedAndNotRead,
    Failed,
    /// The same, and those before it are archived and not recorded as committed.
    FailedAboveVerified,
}

/// The file is written over, and is longer than what was committed before, and shorter
/// than its last batch ends. No batch of the new content was begun.
#[tokio::test]
async fn a_file_that_does_not_hold_its_last_batch_any_more_is_read_from_its_start() {
    use Last::*;
    for source in [Source::SyslogSpool, Source::File] {
        for last in [
            Verified,
            VerifiedAtTheClaim,
            VerifiedAtTheCommit,
            VerifiedAndNotRead,
            Failed,
            FailedAboveVerified,
        ] {
            let failed = matches!(last, Failed | FailedAboveVerified);
            let at = format!("{source:?}, {last:?}");
            let tag = format!("over-{last:?}");
            let mut rig = two_to_a_batch(source, &tag).await;
            if last == FailedAboveVerified {
                FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
            }
            let page = write_the_page(&mut rig).await;
            rig.write_lines(APP, "first", 1, LINE).await;
            rig.settle().await;
            let ledger = FaultyLedger::install(rig.engine(), &NOT_COMMITTED).await;
            if failed {
                for _ in 0..1_000 {
                    rig.store.refuse_head_once("");
                    rig.store.refuse_once("");
                }
            }
            let states: &[BatchState] = match failed {
                true => &[BatchState::Failed, BatchState::ReplayRequired],
                false => &[BatchState::Verified],
            };
            rig.write_lines(APP, "old", 2, LINE).await;
            rig.passes_until("the old content was sent", |rows| {
                let is_old = |row: &&BatchRecord| start_position(&row.progress_start) == 4_200;
                let old = rows.iter().find(is_old);
                old.is_some_and(|row| states.contains(&row.state))
            })
            .await;
            if failed {
                rig.pass_until_none_is_under_way().await;
            } else {
                only_a_start_records_it(&mut rig, &ledger).await;
            }
            rig.stop();
            rig.store.refused.lock().unwrap().clear();
            rig.store.refused_heads.lock().unwrap().clear();

            let path = rig.path(APP);
            let old = std::fs::read(&path).unwrap();
            std::fs::write(&path, &page).unwrap();
            rig.write_lines(APP, "new", 2, LINE).await;
            let new = std::fs::read(&path).unwrap();
            assert_eq!([new.len(), old.len()], [4_300, 4_400], "{at}: the control");
            let (over, with) = (path.clone(), new.clone());
            let write_over = move || std::fs::write(&over, &with).unwrap();
            if last == VerifiedAtTheClaim {
                std::fs::write(&path, &old).unwrap();
                rig.start_and(write_over).await;
            } else if last == VerifiedAtTheCommit {
                std::fs::write(&path, &old).unwrap();
                let mut engine = rig.new_engine().await;
                FaultyLedger::install_and(&mut engine, &[LedgerWrite::Copies], write_over).await;
                rig.recover(engine).await;
            } else {
                if last == VerifiedAndNotRead {
                    rig.store.shut(Silence::Forbidden);
                }
                rig.start().await;
                rig.store.speak();
            }
            assert_eq!(std::fs::read(&path).unwrap(), new, "{at}: the control");
            // Past the end of that batch, before the engine reads the file.
            rig.write_lines(APP, "later", 3, LINE).await;
            for start in ["the first start", "another start"] {
                rig.settle().await;
                // Nothing has the lines of a batch that failed. One whose object was not
                // read is asked for again after a pause, and by the next start.
                let waits = last == VerifiedAndNotRead && start == "the first start";
                let gone = if failed || waits { "old" } else { "none" };
                let lost = lost_but_for(&rig, gone).await;
                assert_eq!(lost, Vec::<String>::new(), "{at}, after {start}");
                rig.stop();
                rig.start().await;
            }
        }
    }
}

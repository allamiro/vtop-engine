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

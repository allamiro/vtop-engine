//! `delete_after_commit` and a failed range below the end of the archive. File
//! source only: nothing deletes a spool or a topic.

use super::*;

const NAMED: &str = "no committed batch that was made after it holds that part";

fn deleting(cfg: &mut VtopConfig) {
    let file = cfg.sources.file.as_mut().unwrap();
    file.delete_after_commit = true;
    file.delete_quiet_seconds = 0;
    file.delete_without_open_check = true;
}

/// Engine `a` fails on the first lines of a file it then cannot open, archives
/// the line after them, and dies. Engine `b`, under another name, starts while
/// the claim of `a` still runs: it goes on behind the line `a` archived. A file
/// whose lines are all archived is deleted, and this one is not. Later `a` is
/// started again and takes its row over.
///
/// A file whose mode was changed meanwhile is never deleted. It holds the bytes
/// that were read, but as long as the range is open no line may say that they
/// are archived: the operator would remove the only copy.
#[tokio::test]
async fn a_file_with_a_range_that_another_engine_name_holds_is_not_deleted() {
    if no_mode_stops_us() {
        return;
    }
    let sources = [Source::File, Source::WholeFile];
    for (source, touched) in sources.into_iter().flat_map(|s| [(s, false), (s, true)]) {
        let mut rig = Rig::new(source, "deleted-held", &[APP, "app-*.log"], |cfg| {
            cfg.batching.max_records = 2;
        })
        .await;
        rig.write(&nth(0), "archived", 2).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new());
        // The directory is closed, not the file: a file whose ctime changed
        // since its last batch is not deleted at all.
        let src = rig.path(APP).parent().unwrap().to_owned();
        rig.hold_no_file();
        let gate = rig.fail_next();
        for _ in 0..2 {
            rig.write(APP, "failed", 1).await;
            rig.pass_unforced().await;
        }
        rig.commit_past(APP, "above", 0, gate, Some(src.clone()))
            .await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
        rig.stop();
        let_in(&src);
        if touched {
            use std::os::unix::fs::PermissionsExt;
            std::thread::sleep(Duration::from_millis(30));
            let mode = std::fs::Permissions::from_mode(0o600);
            std::fs::set_permissions(rig.path(APP), mode).unwrap();
        }

        deleting(&mut rig.cfg);
        let name = std::mem::replace(&mut rig.cfg.engine.name, "b".to_owned());
        for start in 1..=2 {
            let at = format!("{source:?}, touched {touched}, start {start} as b");
            rig.start().await;
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let _ = Box::pin(rig.engine().run_source(SourceType::File, true)).await;
                assert!(rig.path(APP).exists(), "{at}: the only copy was deleted");
                let lines = rig.logs.lines();
                let said = lines.iter().filter(|line| line.contains(NAMED));
                if said.count() >= start && !rig.path(&nth(0)).exists() {
                    break;
                }
                assert!(Instant::now() < deadline, "{at}: {}", lines.join("\n"));
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            rig.settle().await;
            assert!(rig.path(APP).exists(), "{at}: the only copy was deleted");
            rig.stop();
        }
        let lines = rig.logs.lines();
        let said = lines.iter().find(|line| line.contains(NAMED)).unwrap();
        assert!(said.contains(&format!("of engine {name}")), "{said}");
        let app = format!("not deleting {}:", rig.path(APP).display());
        let claimed = |lines: &[String]| lines.iter().any(|line| line.contains(&app));
        assert!(!claimed(&lines), "{source:?}: {}", lines.join("\n"));

        rig.cfg.engine.name = name;
        rig.start().await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while rig.path(APP).exists() {
            let lines = rig.logs.lines();
            let same = "was compared just now with what was archived and is the same";
            let said = |line: &String| line.contains(&app) && line.contains(same);
            if touched && lines.iter().any(said) {
                break;
            }
            let lines = lines.join("\n");
            assert!(Instant::now() < deadline, "{source:?}: it stays: {lines}");
            let _ = Box::pin(rig.engine().run_source(SourceType::File, true)).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let lost = rig.lines_lost().await;
        assert_eq!(lost, Vec::<String>::new(), "{source:?}: deleted");
        assert_eq!(rig.path(APP).exists(), touched, "{source:?}");
    }
}

/// Two batches are archived. The ledger refuses the write that the lower one is
/// committed, takes that of the upper one, and engine `a` dies. The newest committed
/// batch ends where the file does, so the file waits for its delete from the next start
/// on.
///
/// Engine `b`, under another name, starts while the claim of `a` still runs. For it
/// the lower batch is VERIFIED only, and the file is kept. Then `a` starts again and
/// records that batch as committed. Nothing is read again for it, and the file is
/// deleted.
#[tokio::test]
async fn a_file_with_a_verified_batch_below_the_last_one_waits_until_that_is_committed() {
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "deleted-verified", &[APP], |cfg| {
            // A whole file's read is one record.
            cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
        })
        .await;
        let [lower, upper] = ["-b0-", "-b40-"].map(|start| rig.store.gate(start));
        for (window, group) in ["first", "second"].into_iter().enumerate() {
            rig.write(APP, group, 2).await;
            rig.passes_until("a window is sealed", |rows| rows.len() == window + 1)
                .await;
        }
        let refused = [LedgerWrite::To(BatchState::SourceCommitted)];
        FaultyLedger::install(rig.engine(), &refused).await;
        let states = |rows: &[BatchRecord]| {
            let mut rows: Vec<_> = rows.iter().collect();
            rows.sort_by_key(|row| start_position(&row.progress_start));
            rows.iter().map(|row| row.state).collect::<Vec<_>>()
        };
        // The upper one is ready when the lower one is, so one pass has both.
        upper.add_permits(1_000_000);
        rig.passes_until("the upper window is verified", |rows| {
            states(rows).contains(&BatchState::Verified)
        })
        .await;
        lower.add_permits(1_000_000);
        rig.passes_until("a window is committed", |rows| {
            states(rows).contains(&BatchState::SourceCommitted)
        })
        .await;
        let left = [BatchState::Verified, BatchState::SourceCommitted];
        assert_eq!(states(&rig.rows().await), left, "{source:?}");
        rig.stop();

        deleting(&mut rig.cfg);
        let name = std::mem::replace(&mut rig.cfg.engine.name, "b".to_owned());
        rig.start().await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while !rig.logs.lines().iter().any(|line| line.contains(NAMED)) {
            assert!(rig.path(APP).exists(), "{source:?}: deleted by b");
            assert!(Instant::now() < deadline, "{source:?}: it was not named");
            let _ = Box::pin(rig.engine().run_source(SourceType::File, true)).await;
        }
        rig.settle().await;
        assert!(rig.path(APP).exists(), "{source:?}: deleted by b");
        assert_eq!(states(&rig.rows().await), left, "{source:?}: under b");
        rig.stop();

        rig.cfg.engine.name = name;
        rig.start().await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while rig.path(APP).exists() {
            let lines = rig.logs.lines().join("\n");
            assert!(Instant::now() < deadline, "{source:?}: it stays: {lines}");
            let _ = Box::pin(rig.engine().run_source(SourceType::File, true)).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Two rows: nothing was read again.
        let committed = [BatchState::SourceCommitted; 2];
        assert_eq!(states(&rig.rows().await), committed, "{source:?}");
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{source:?}");
    }
}

/// The first lines of a file failed, and a start retired their batch, as releases before
/// v0.13.0 did once a later line was archived. The file is kept for that batch. Then the
/// batch is pruned: the ledger has no row of the lines any more, as if it had never had
/// one, and they are in no object still.
#[tokio::test]
async fn a_file_with_a_range_that_has_no_row_is_not_deleted() {
    const NO_ROW: &str = "the ledger has no committed batch of a part of each";
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "deleted-no-row", &[APP], |cfg| {
            cfg.batching.max_records = 2;
        })
        .await;
        let src = rig.path(APP).parent().unwrap().to_owned();
        rig.hold_no_file();
        let gate = rig.fail_next();
        for _ in 0..2 {
            rig.write(APP, "failed", 1).await;
            rig.pass_unforced().await;
        }
        rig.commit_past(APP, "above", 0, gate, Some(src.clone()))
            .await;
        let rows = rig.rows().await;
        let failed = rows
            .iter()
            .find(|row| row.state != BatchState::SourceCommitted);
        let failed = failed.expect("a failed row").batch_id.clone();
        let (to, patch) = (BatchState::Superseded, BatchPatch::default());
        let (store, name) = (rig.engine().store.clone(), rig.cfg.engine.name.clone());
        // The engine let go of the row when the batch failed.
        let now = Utc::now().to_rfc3339();
        let claimed = store.claim_incomplete_batches(&name, &now, &now).await;
        assert_eq!(claimed.unwrap().len(), 1, "{source:?}: the control");
        let retired = store.update_batch_state(&failed, to, &patch).await;
        retired.unwrap();
        rig.stop();
        let_in(&src);

        deleting(&mut rig.cfg);
        for said in [NAMED, NO_ROW] {
            rig.start().await;
            rig.passes_until_logged(said).await;
            rig.settle().await;
            assert!(rig.path(APP).exists(), "{source:?}: {said}: deleted");
            assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}: {said}");
            if said == NAMED {
                let later = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
                let store = &rig.engine().store;
                let gone = store.prune_committed_history(&later, 100).await;
                assert_eq!(gone.unwrap(), 1, "{source:?}: the retired batch");
            }
            rig.stop();
        }
        let first = format!("(the first: bytes 0 to 40 of {}", rig.path(APP).display());
        let lines = rig.logs.lines();
        let line = lines.iter().find(|line| line.contains(NO_ROW)).unwrap();
        assert!(line.contains(&first), "{source:?}: {line}");
    }
}

/// The same in one run. What a running engine archived itself is deleted
/// without a question to the store, so it has to know of the range by itself.
#[tokio::test]
async fn a_running_engine_does_not_delete_a_file_with_a_range_it_left_behind() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "deleted-running", &[APP], |cfg| {
            cfg.batching.max_records = 2;
            deleting(cfg);
        })
        .await;
        let src = rig.path(APP).parent().unwrap().to_owned();
        rig.hold_no_file();
        let gate = rig.fail_next();
        for _ in 0..2 {
            rig.write(APP, "failed", 1).await;
            rig.pass_unforced().await;
        }
        lock_out(&src);
        gate.add_permits(1_000_000);
        rig.passes_until("the batch failed", |rows| {
            let states = [BatchState::Failed, BatchState::ReplayRequired];
            rows.iter().any(|row| states.contains(&row.state))
        })
        .await;
        rig.pass_unforced().await;
        let_in(&src);
        rig.engine().owed.put_off();
        for _ in 0..2 {
            rig.write(APP, "above", 1).await;
            rig.pass_unforced().await;
        }
        rig.passes_until("the rest is archived", |rows| {
            rows.iter()
                .any(|row| row.state == BatchState::SourceCommitted)
        })
        .await;
        for _ in 0..5 {
            rig.pass_unforced().await;
            assert!(
                rig.path(APP).exists(),
                "{source:?}: the only copy was deleted"
            );
        }
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{source:?}");
        assert!(!rig.path(APP).exists(), "{source:?}: archived, and deleted");
    }
}

/// How a range that failed comes to be read other than by the cursor of its file.
#[derive(Debug, Clone, Copy, PartialEq)]
enum ReadBy {
    /// Its file was renamed to a name no pattern matches, and is renamed back
    /// later: through the descriptor that is kept.
    Descriptor,
    /// The same, and a line above the range was read before its file was renamed.
    DescriptorBelow,
    /// Through the descriptor too, and its file is renamed back before that is
    /// committed.
    DescriptorBackEarly,
    /// Its file could not be opened, and a line above it is archived: from the file,
    /// below the position.
    Owed,
    /// The same, and the engine is started again after that.
    OwedThenStarted,
}

impl ReadBy {
    fn is_owed(self) -> bool {
        matches!(self, ReadBy::Owed | ReadBy::OwedThenStarted)
    }
}

/// A range fails, and its bytes are others by the time they are read again, between
/// two pages that are the same. Then the first bytes are put back, and the file
/// grows. The digest of what is read next is of the first bytes, which are in no
/// object: they are in the file only.
#[tokio::test]
async fn a_file_whose_failed_bytes_were_put_back_is_not_deleted() {
    if no_mode_stops_us() {
        return;
    }
    let mut wrong = Vec::new();
    for source in [Source::File, Source::WholeFile] {
        for by in [
            ReadBy::Descriptor,
            ReadBy::DescriptorBelow,
            ReadBy::DescriptorBackEarly,
            ReadBy::Owed,
            ReadBy::OwedThenStarted,
        ] {
            for changed in [true, false] {
                let (is_there, lost) = Box::pin(put_back(source, by, changed)).await;
                let case = format!("{source:?}, {by:?}, changed: {changed}");
                println!("{case}: there: {is_there}, lost: {lost:?}");
                if !is_there && !lost.is_empty() {
                    wrong.push(case);
                }
            }
        }
    }
    assert!(wrong.is_empty(), "the only copy was deleted: {wrong:#?}");
}

/// Whether the file is there at the end, and what is not archived.
async fn put_back(source: Source, by: ReadBy, changed: bool) -> (bool, Vec<String>) {
    let at = format!("{source:?}, {by:?}, changed: {changed}");
    let mut rig = Rig::new(source, "deleted-put-back", &[APP], |cfg| {
        // A whole file gives one record for each read.
        cfg.batching.max_records = if source == Source::WholeFile { 2 } else { 3 };
        deleting(cfg);
    })
    .await;
    let (path, away) = (rig.path(APP), rig.path("app.log.1"));
    if by.is_owed() {
        rig.hold_no_file();
    }
    let gate = rig.fail_next();
    for group in ["head", "failed", "tail"] {
        rig.write_lines(APP, group, 1, 5_000).await;
        if group != "failed" {
            rig.pass_unforced().await;
        }
    }
    assert_eq!(rig.rows().await.len(), 1, "{at}: one batch");
    let write_again = |path: &Path, content: &[u8]| {
        std::thread::sleep(Duration::from_millis(20));
        std::fs::write(path, content).unwrap();
    };
    let other = |first: &[u8]| {
        let mut second = first.to_vec();
        if changed {
            second[5_000..9_999].fill(b'y');
        }
        second
    };
    if changed {
        rig.written.push(("fresh", "y".repeat(4_999)));
    }
    let first;
    if !by.is_owed() {
        if by == ReadBy::DescriptorBelow {
            rig.write(APP, "above", 1).await;
            rig.pass_unforced().await;
            assert_eq!(rig.rows().await.len(), 1, "{at}: above is buffered");
        }
        // The put of the first batch waits at its gate: here, in the list, and there.
        let deadline = Instant::now() + Duration::from_secs(60);
        while Arc::strong_count(&gate) < 3 {
            assert!(Instant::now() < deadline, "{at}: no put waits");
            rig.pass_unforced().await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        rig.store.gates.lock().unwrap().clear();
        let again = rig.store.gate("");
        if by != ReadBy::DescriptorBackEarly {
            again.add_permits(1_000_000);
        }
        first = std::fs::read(&path).unwrap();
        std::fs::rename(&path, &away).unwrap();
        write_again(&away, &other(&first));
        gate.add_permits(1_000_000);
        rig.passes_until("the batch failed", |rows| {
            let states = [BatchState::Failed, BatchState::ReplayRequired];
            rows.iter().any(|row| states.contains(&row.state))
        })
        .await;
        if by == ReadBy::DescriptorBackEarly {
            // Read again, and not archived yet.
            for _ in 0..50 {
                rig.pass_unforced().await;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let rows = rig.rows().await;
            let done = |row: &&BatchRecord| row.state == BatchState::SourceCommitted;
            let buffered = rig.engine().pending.values().any(|b| !b.is_empty());
            println!("{at}: {} rows, buffered: {buffered}", rows.len());
            assert!(rows.len() > 1 || buffered, "{at}: read again");
            assert_eq!(rows.iter().filter(done).count(), 0, "{at}: too late");
            write_again(&away, &first);
            std::fs::rename(&away, &path).unwrap();
            for _ in 0..5 {
                rig.pass_unforced().await;
            }
            again.add_permits(1_000_000);
        }
        rig.settle().await;
    } else {
        rig.commit_past(APP, "above", 0, gate, Some(path.clone()))
            .await;
        let_in(&path);
        first = std::fs::read(&path).unwrap();
        write_again(&path, &other(&first));
        rig.settle().await;
    }
    let rows = rig.rows().await;
    let again = rows.iter().find(|row| {
        row.state == BatchState::SourceCommitted && start_position(&row.progress_start) == 0
    });
    let digest = again
        .expect("the range is archived")
        .progress_end
        .prefix_digest();
    println!("{at}: the digest of the re-read: {digest:?}");
    let lost = rig.lines_lost().await;
    let wanted: &[&str] = if changed { &["failed"] } else { &[] };
    println!("{at}: after the re-read, lost: {lost:?}");
    if by != ReadBy::DescriptorBackEarly {
        assert_eq!(lost, wanted, "{at}: the control");
    }
    if by == ReadBy::OwedThenStarted {
        rig.stop();
    }
    if matches!(by, ReadBy::Descriptor | ReadBy::DescriptorBelow) {
        write_again(&away, &first);
        std::fs::rename(&away, &path).unwrap();
    } else if by.is_owed() {
        assert!(
            path.exists(),
            "{at}: deleted before the bytes were put back"
        );
        write_again(&path, &first);
    }
    if by == ReadBy::OwedThenStarted {
        rig.start().await;
    }
    for round in 0..3 {
        if !path.exists() {
            break;
        }
        if round < 2 {
            rig.write(APP, "more", 1).await;
        }
        for _ in 0..10 {
            let _ = Box::pin(rig.engine().run_source(SourceType::File, true)).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    for line in rig.logs.lines() {
        if line.contains("not deleting") || line.contains("deleted") {
            println!("{at}: {line}");
        }
    }
    (path.exists(), rig.lines_lost().await)
}

/// How ranges fail that are read again below the position.
#[derive(Debug, Clone, Copy, PartialEq)]
enum LeftBehind {
    /// One, and what a batch may hold is lowered: it is archived in five parts.
    InParts,
    /// Two, one after the other.
    Two,
}

/// When the engine is started again, and how much it reads in one pass.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Passes {
    /// It is not, and a part is read in each pass.
    SameProcess,
    /// Before the first part. All parts are read in one pass.
    AllAtOnce,
    /// Before the first part, and a part is read in each pass.
    Started,
    /// Before the first part and after it, and a part is read in each pass.
    StartedBetween,
}

/// A file whose failed ranges are archived below the position is deleted as any
/// other, in however many parts they are read, and with a start in between. If it
/// was written again before the first part was read, and has its first content back
/// after that, the first bytes are in the file only. It is kept then, and named.
///
/// The lines are short, so that one block of the digest goes over several parts, or
/// so long that a part has several.
#[tokio::test]
async fn a_file_is_deleted_when_its_failed_ranges_were_read_again_as_they_were() {
    if no_mode_stops_us() {
        return;
    }
    let cases = [
        (LeftBehind::InParts, false),
        (LeftBehind::InParts, true),
        (LeftBehind::Two, false),
    ];
    for source in [Source::File, Source::WholeFile] {
        for (ranges, changed) in cases {
            for passes in [
                Passes::SameProcess,
                Passes::AllAtOnce,
                Passes::Started,
                Passes::StartedBetween,
            ] {
                if changed && passes == Passes::AllAtOnce {
                    continue; // nobody can put it back in between
                }
                for len in [5_000, 70_000] {
                    let at = format!(
                        "{source:?}, {ranges:?}, {len} bytes a line, changed: {changed}, {passes:?}"
                    );
                    Box::pin(left_behind(source, ranges, len, changed, passes, &at)).await;
                }
            }
        }
    }
}

async fn left_behind(
    source: Source,
    ranges: LeftBehind,
    len: usize,
    changed: bool,
    passes: Passes,
    at: &str,
) {
    let batches = if ranges == LeftBehind::Two { 2 } else { 1 };
    let lines = if ranges == LeftBehind::Two { 3 } else { 9 };
    let mut rig = Rig::new(source, "deleted-left", &[APP], |cfg| {
        cfg.batching.max_records = lines;
        cfg.batching.max_bytes = 64 << 20;
        deleting(cfg);
    })
    .await;
    let (path, src) = (rig.path(APP), rig.path(APP).parent().unwrap().to_owned());
    rig.hold_no_file();
    let gate = rig.fail_next();
    for _ in 1..batches {
        rig.store.refuse_once("");
    }
    for n in 0..lines * batches {
        let group = if n == 1 { "failed" } else { "beside" };
        rig.write_lines(APP, group, 1, len).await;
        rig.pass_unforced().await;
    }
    assert_eq!(rig.rows().await.len(), batches, "{at}");
    rig.commit_past(APP, "above", batches - 1, gate, Some(src.clone()))
        .await;
    if passes != Passes::SameProcess {
        rig.stop();
    }
    let_in(&src);
    if ranges == LeftBehind::InParts {
        // A part is two lines.
        let lower = |cfg: &mut VtopConfig| match source {
            Source::WholeFile => cfg.batching.max_bytes = 2 * len,
            _ => cfg.batching.max_records = 2,
        };
        lower(&mut rig.cfg);
        if passes == Passes::SameProcess {
            lower(&mut rig.engine().config);
        }
    }
    let write_again = |content: &[u8]| {
        std::thread::sleep(Duration::from_millis(20));
        std::fs::write(&path, content).unwrap();
    };
    let first = std::fs::read(&path).unwrap();
    if changed {
        // In the second line, before the page that ends with it.
        let mut second = first.clone();
        second[len + 100..len + 800].fill(b'y');
        write_again(&second);
        let line = String::from_utf8(second[len..2 * len - 1].to_vec()).unwrap();
        rig.written.push(("fresh", line));
    }
    if passes != Passes::SameProcess {
        rig.start().await;
        rig.hold_no_file();
    }
    if passes != Passes::AllAtOnce {
        rig.engine().owed.patience = Duration::ZERO;
    }
    // The directory was closed when the engine tried them last.
    rig.engine().owed.try_now();
    rig.passes_until("the first part is archived", |rows| {
        rows.iter().any(|row| {
            row.state == BatchState::SourceCommitted && start_position(&row.progress_start) == 0
        })
    })
    .await;
    let committed = |rows: Vec<BatchRecord>| {
        let done = |row: &&BatchRecord| row.state == BatchState::SourceCommitted;
        rows.iter().filter(done).count()
    };
    if passes != Passes::AllAtOnce {
        assert_eq!(committed(rig.rows().await), 2, "{at}: above, and a part");
    }
    if changed {
        write_again(&first);
    }
    if passes == Passes::StartedBetween {
        rig.stop();
        rig.start().await;
        rig.hold_no_file();
        rig.engine().owed.patience = Duration::ZERO;
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    let named = ["its file was written again", "can be the only copy"];
    let mut grown = false;
    loop {
        rig.pass_unforced().await;
        let lines = rig.logs.lines();
        let is_named = lines
            .iter()
            .any(|line| named.iter().any(|said| line.contains(said)));
        let owed = rig.engine().ranges_owed(&SourceType::File);
        if owed == 0 && !grown && (changed || passes == Passes::SameProcess) {
            // Its times are of the last read again. And the commit of the line above did
            // not make the file due, because it could not be looked up then: this one does.
            rig.write(APP, "more", 1).await;
            rig.settle().await; // a line that does not fill a batch
            grown = true;
        }
        if is_named || !path.exists() {
            break;
        }
        assert!(Instant::now() < deadline, "{at}: {}", lines.join("\n"));
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    rig.settle().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    rig.settle().await;
    let lines = rig.logs.lines().join("\n");
    let lost = rig.lines_lost().await;
    if changed {
        assert!(path.exists(), "{at}: the only copy was deleted: {lines}");
        assert_eq!(lost, ["failed"], "{at}");
        assert_eq!(std::fs::read(&path).unwrap()[..first.len()], first, "{at}");
    } else {
        assert!(!path.exists(), "{at}: {lines}");
        assert_eq!(lost, Vec::<String>::new(), "{at}");
        let kept = lines.lines().any(|line| line.contains("not deleting"));
        assert!(!kept, "{at}: {lines}");
    }
}

/// The failed range begins where a batch ends that was committed before it. Its
/// re-read goes on from the digest of that batch. Without one, nobody could tell
/// that the archive has the bytes of the file, which would be kept.
#[tokio::test]
async fn a_file_is_deleted_when_a_range_above_a_committed_one_was_read_again() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "deleted-above", &[APP], |cfg| {
            cfg.batching.max_records = 3;
            cfg.batching.max_bytes = 64 << 20;
            deleting(cfg);
            // Not before the range was read again.
            cfg.sources.file.as_mut().unwrap().delete_quiet_seconds = 3_600;
        })
        .await;
        let (path, src) = (rig.path(APP), rig.path(APP).parent().unwrap().to_owned());
        rig.write_lines(APP, "head", 3, 5_000).await;
        rig.settle().await;
        rig.row_of(0, BatchState::SourceCommitted).await;
        rig.hold_no_file();
        let gate = rig.fail_next();
        for _ in 0..3 {
            rig.write_lines(APP, "failed", 1, 5_000).await;
            rig.pass_unforced().await;
        }
        rig.commit_past(APP, "above", 0, gate, Some(src.clone()))
            .await;
        rig.stop();
        let_in(&src);
        rig.cfg.sources.file.as_mut().unwrap().delete_quiet_seconds = 0;
        rig.start().await;
        rig.engine().owed.try_now();
        let deadline = Instant::now() + Duration::from_secs(60);
        while path.exists() {
            let lines = rig.logs.lines().join("\n");
            let is_kept = lines.lines().any(|line| line.contains("not deleting"));
            let is_over = is_kept || Instant::now() >= deadline;
            assert!(!is_over, "{source:?}: the file is kept: {lines}");
            rig.pass_unforced().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{source:?}");
        let failed = rig.row_of(15_000, BatchState::SourceCommitted).await;
        assert!(failed.progress_end.prefix_digest().is_some(), "{source:?}");
    }
}

/// A rotation by rename: the file goes on under a name that a pattern matches,
/// and there is a new one at its path. Both are deleted once they are archived,
/// also when a batch of the first one fails meanwhile and is read again through
/// the descriptor.
#[tokio::test]
async fn a_rotated_file_is_deleted_whether_or_not_a_range_of_it_failed() {
    for source in [Source::File, Source::WholeFile] {
        for fails in [false, true] {
            let at = format!("{source:?}, a batch fails: {fails}");
            let patterns = [APP, "app.log.1"];
            let mut rig = Rig::new(source, "deleted-rotated", &patterns, |cfg| {
                cfg.batching.max_records = 3;
                deleting(cfg);
            })
            .await;
            let gate = if fails {
                rig.fail_next()
            } else {
                rig.store.gate("")
            };
            for _ in 0..3 {
                rig.write_lines(APP, "old", 1, 5_000).await;
                rig.pass_unforced().await;
            }
            let deadline = Instant::now() + Duration::from_secs(60);
            while Arc::strong_count(&gate) < 3 {
                assert!(Instant::now() < deadline, "{at}: no put waits");
                rig.pass_unforced().await;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let path = rig.path(APP);
            rotate(&path);
            rig.write(APP, "new", 2).await;
            gate.add_permits(1_000_000);
            while path.exists() || rig.path("app.log.1").exists() {
                let lines = rig.logs.lines().join("\n");
                assert!(Instant::now() < deadline, "{at}: {lines}");
                rig.settle().await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
        }
    }
}

/// Three files of three reads each, archived and deleted in one run of
/// `process-once`, although a pass has the time to compare one read of one of
/// them only.
#[tokio::test]
async fn process_once_goes_on_until_long_files_are_compared_and_deleted() {
    for whole_file in [false, true] {
        let (mut engine, dir) = comparing_little(whole_file).await;
        let paths = ["a", "b", "c"].map(|name| dir.path().join(format!("{name}.log")));
        for path in &paths {
            std::fs::write(path, long_text()).unwrap();
        }
        let run = Box::pin(engine.process_once(SourceType::File));
        let outcomes = tokio::time::timeout(Duration::from_secs(120), run).await;
        assert!(outcomes.unwrap().unwrap().iter().all(|o| o.committed));
        let there: Vec<_> = paths.iter().filter(|path| path.exists()).collect();
        assert!(there.is_empty(), "whole files {whole_file}: {there:?}");
        assert_eq!(engine.sources_not_read(), 0);
    }
}

/// Changes `path` while `process-once` runs.
struct ChangesIt {
    inner: Box<dyn SourceAdapter>,
    path: PathBuf,
    how: Change,
    /// How often it did.
    times: Arc<std::sync::atomic::AtomicUsize>,
}

#[derive(Clone, Copy, PartialEq)]
enum Change {
    /// Adds a line after each commit, and leaves the file alone until the next
    /// one: at each commit the delete is due, and the file is compared a bit.
    LineAfterCommits,
    /// Sets its mtime before each pass.
    TimesBeforePasses,
}

impl ChangesIt {
    fn count(&self) -> u64 {
        let before = self
            .times
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        before as u64
    }
}

#[async_trait::async_trait]
impl SourceAdapter for ChangesIt {
    async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
        self.inner.discover_sources().await
    }
    async fn read_batch_candidates(
        &mut self,
        source: &DiscoveredSource,
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<Vec<ReadResult>, VtopError> {
        self.inner
            .read_batch_candidates(source, max_records, max_bytes, max_wait)
            .await
    }
    async fn read_all_batch_candidates(
        &mut self,
        sources: &[DiscoveredSource],
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<vtop_adapters::base::AdapterReadReport, VtopError> {
        if self.how == Change::TimesBeforePasses {
            let at = Duration::from_secs(1_000 + self.count());
            let file = std::fs::File::options().write(true).open(&self.path);
            let at = std::time::SystemTime::UNIX_EPOCH + at;
            file.unwrap().set_modified(at).unwrap();
        }
        self.inner
            .read_all_batch_candidates(sources, max_records, max_bytes, max_wait)
            .await
    }
    async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        self.inner.commit_progress(marker).await?;
        if self.how != Change::LineAfterCommits {
            return Ok(());
        }
        self.count();
        let mut file = std::fs::File::options()
            .append(true)
            .open(&self.path)
            .unwrap();
        std::io::Write::write_all(&mut file, b"more\n").unwrap();
        Ok(())
    }
    async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        self.inner.replay_from_marker(marker).await
    }
    fn read_position(&self, marker: &ProgressMarker) -> Option<i128> {
        self.inner.read_position(marker)
    }
    fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
        self.inner.committed_through(marker)
    }
    fn source_type(&self) -> SourceType {
        self.inner.source_type()
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self.inner.as_any_mut()
    }
}

/// A file that is written to all the time does not keep `process-once` going:
/// each time more of it is archived it would have to be compared anew. Nor does
/// one whose times move before each pass: what was compared of it is not
/// compared anew in this run.
#[tokio::test]
async fn process_once_ends_while_a_long_file_is_written_to_or_touched() {
    for how in [Change::LineAfterCommits, Change::TimesBeforePasses] {
        let (mut engine, dir) = comparing_little(false).await;
        let path = dir.path().join("a.log");
        std::fs::write(&path, long_text()).unwrap();
        let times = Arc::<std::sync::atomic::AtomicUsize>::default();
        let inner = engine.adapters.remove(&SourceType::File).unwrap();
        let changes = ChangesIt {
            inner,
            path: path.clone(),
            how,
            times: times.clone(),
        };
        engine.adapters.insert(SourceType::File, Box::new(changes));
        let run = Box::pin(engine.process_once(SourceType::File));
        let ended = tokio::time::timeout(Duration::from_secs(60), run).await;
        ended
            .expect("it goes on for as long as the file changes")
            .unwrap();
        // The control: a second pass went on with the comparison.
        let times = times.load(std::sync::atomic::Ordering::Relaxed);
        assert!(times >= 2, "{times}");
        assert!(path.exists());
    }
}

/// More than a commit and a pass compare.
fn long_text() -> String {
    "a line of some length, to be archived and compared\n".repeat((3 << 20) / 51 + 1)
}

/// An engine that deletes the files `*.log` of a directory, and has no time to
/// compare them.
async fn comparing_little(whole_file: bool) -> (Engine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = file_config(
        dir.path().join("work").to_str().unwrap(),
        "sqlite::memory:",
        vec![dir.path().join("*.log").to_string_lossy().into_owned()],
        "mock",
    );
    deleting(&mut cfg);
    cfg.sources.file.as_mut().unwrap().whole_file = whole_file;
    cfg.batching.max_records = 1_000_000;
    cfg.batching.max_bytes = 64 << 20;
    let streams = StreamsConfig { streams: vec![] };
    let mut engine = Engine::new(cfg, streams).await.unwrap();
    let adapter = engine.adapters.get_mut(&SourceType::File).unwrap();
    let files = adapter.as_any_mut().downcast_mut::<FileSource>().unwrap();
    files.compare_for(Duration::ZERO);
    (engine, dir)
}

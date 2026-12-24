//! A failed range whose source cannot be asked whether it still holds it.
//!
//! The file, or a directory above it, does not open: its mode, too many open
//! files, a mount that is away. That says nothing about the bytes, so the
//! engine keeps the range, commits nothing above it and asks again. The table
//! asks what is left of the lines in the end; these cases look at the engine
//! while it waits, and start it again there.
//!
//! Safety: no line is missing once the source opens again, and until then no
//! row says that the range is archived or superseded. Liveness: every other
//! file is read on. The system model is the table's.

use super::*;

const STORED: [Source; 3] = [Source::File, Source::WholeFile, Source::SyslogSpool];

/// The file with the failed range, in a directory of its own.
const KEPT: &str = "a/app.log";
/// Another file of the same source.
const OTHER: &str = "b/app.log";

impl Rig {
    /// An engine on [`KEPT`] and [`OTHER`]. While it runs, the file source has
    /// a descriptor on a file with a failed range, so most cases stop it: a
    /// file is then handed back by its path, as a spool always is.
    async fn on_two(source: Source, tag: &str, adjust: impl FnOnce(&mut VtopConfig)) -> Self {
        let mut rig = Rig::new(source, tag, &[KEPT, OTHER], adjust).await;
        for name in ["a", "b"] {
            std::fs::create_dir(rig.path(name)).unwrap();
        }
        // Another case of this tenant may have counted before.
        rig.seen = (0, rig.refused());
        rig
    }

    async fn passes(&mut self, passes: usize) {
        let source_type = self.source.source_type();
        for _ in 0..passes {
            let _ = Box::pin(self.engine().run_source(source_type.clone(), true)).await;
        }
    }

    async fn restart(&mut self) {
        self.stop();
        self.start().await;
    }

    /// Passes until every line is archived, or for as long as the longest
    /// pause between two tries of these cases: what is missing then.
    async fn missing_in_the_end(&mut self) -> Vec<String> {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !self.lines_lost().await.is_empty() && Instant::now() < deadline {
            self.passes(1).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.passes(2).await;
        self.lines_lost().await
    }

    /// Nothing says that the range is gone.
    fn is_not_given_up(&mut self, what: &str) {
        let heard = self.heard();
        assert_eq!(heard.refused, 0, "{what}: counted as given up");
        assert!(!heard.names_a_loss(), "{what}: {heard:?}");
    }

    /// Nor that it is archived, and the operator is told that it waits.
    async fn is_kept(&mut self, what: &str) {
        let heard = self.heard();
        assert_eq!(heard.refused, 0, "{what}: counted as given up");
        assert_eq!(heard.told, [Told::Kept].into(), "{what}: {heard:?}");
        let superseded = |row: &BatchRecord| row.state == BatchState::Superseded;
        assert!(!self.rows().await.iter().any(superseded), "{what}");
    }

    /// Wait for the batches' own tasks, without a pass, until the ledger's
    /// rows are in `states`, lowest range first.
    async fn rows_get_to(&mut self, states: &[BatchState]) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let mut rows = self.rows().await;
            rows.sort_by_key(|row| start_position(&row.progress_start));
            // A failed batch's row is moved on to REPLAY_REQUIRED at once.
            let state = |row: &BatchRecord| match row.state {
                BatchState::ReplayRequired => BatchState::Failed,
                state => state,
            };
            let now: Vec<_> = rows.iter().map(state).collect();
            if now == states {
                return;
            }
            assert!(Instant::now() < deadline, "{now:?}, not {states:?}");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }
}

/// Whether `case` closes a path to a user whom no mode stops; it is said.
fn not_run(case: &str) -> bool {
    let not_run = no_mode_stops_us();
    if not_run {
        println!("source_matrix | {case} | NOT RUN: this user opens a file whatever its mode");
    }
    not_run
}

/// The path does not open at two starts in a row. Another file of the source
/// is archived meanwhile, and the range once the path opens.
#[tokio::test]
async fn a_range_waits_while_its_file_or_directory_is_closed() {
    if not_run("a_range_waits_while_its_file_or_directory_is_closed") {
        return;
    }
    for source in STORED {
        for closed in [KEPT, "a"] {
            let what = format!("{source:?}, {closed} closed");
            let tag = format!("closed-{}", closed.len());
            let mut rig = Rig::on_two(source, &tag, |_| {}).await;
            rig.write(KEPT, "failed", 2).await;
            rig.fail_batches(1, None).await;
            rig.stop();
            let closed = rig.path(closed);
            lock_out(&closed);
            rig.start().await;
            rig.write(OTHER, "other", 2).await;
            rig.passes(4).await;
            let lost = rig.lines_lost().await;
            rig.restart().await;
            rig.passes(4).await;
            let after_a_restart = rig.lines_lost().await;
            let_in(&closed);
            assert_eq!(lost, ["failed"], "{what}: the other file is read on");
            assert_eq!(after_a_restart, ["failed"], "{what}");
            rig.is_kept(&what).await;

            rig.write(KEPT, "later", 2).await;
            assert_eq!(rig.missing_in_the_end().await, [""; 0], "{what}");
            rig.is_not_given_up(&what);
            rig.restart().await;
            rig.passes(2).await;
            rig.is_not_given_up(&what);
            let twice = rig.groups(|copies| copies > 1).await;
            assert_eq!(twice, [""; 0], "{what}");
        }
    }
}

/// Two windows of one file: the lower one failed, the one above it is
/// VERIFIED. Its commit would move the position past the lower one, and the
/// next start would call that archived.
async fn nothing_is_committed_above(source: Source, stopped: bool) {
    let what = format!("{source:?}, stopped: {stopped}");
    let mut rig = Rig::on_two(source, &format!("above-{stopped}"), |cfg| {
        cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
    })
    .await;
    rig.store.refuse_once("-b0-");
    let gates = ["-b0-", "-b40-"].map(|start| rig.store.gate(start));
    for (window, group) in ["first", "second"].into_iter().enumerate() {
        rig.write(KEPT, group, 2).await;
        rig.passes_until("a window is sealed", |rows| rows.len() == window + 1)
            .await;
    }
    for gate in gates {
        gate.add_permits(1_000_000);
    }
    rig.rows_get_to(&[BatchState::Failed, BatchState::Verified])
        .await;
    let path = rig.path(KEPT);
    lock_out(&path);
    let committed = |rows: Vec<BatchRecord>| {
        rows.iter()
            .filter(|row| row.state == BatchState::SourceCommitted)
            .count()
    };
    for start in 0..2 {
        if stopped || start > 0 {
            rig.restart().await;
        }
        rig.passes(4).await;
        let committed = committed(rig.rows().await);
        if committed > 0 {
            let_in(&path);
        }
        assert_eq!(committed, 0, "{what}, start {start}");
    }
    let_in(&path);
    assert_eq!(rig.missing_in_the_end().await, [""; 0], "{what}");
    let heard = rig.heard();
    assert!(heard.told.contains(&Told::Kept), "{what}: {heard:?}");
    assert_eq!(heard.refused, 0, "{what}: counted as given up");
    rig.restart().await;
    rig.passes(2).await;
    rig.is_not_given_up(&what);
}

#[tokio::test]
async fn nothing_is_committed_above_a_range_that_waits_from_a_start() {
    if not_run("nothing_is_committed_above_a_range_that_waits_from_a_start") {
        return;
    }
    for source in STORED {
        nothing_is_committed_above(source, true).await;
    }
}

/// A file is held open while it runs, so only a spool can be closed to it.
#[tokio::test]
async fn nothing_is_committed_above_a_range_that_waits_in_a_running_engine() {
    if not_run("nothing_is_committed_above_a_range_that_waits_in_a_running_engine") {
        return;
    }
    nothing_is_committed_above(Source::SyslogSpool, false).await;
}

/// What was read above the range and not sealed yet when it failed is sealed
/// while the range waits, and held too: also when that takes until the range
/// is kept.
#[tokio::test]
async fn a_window_sealed_above_a_range_that_waits_is_held() {
    if not_run("a_window_sealed_above_a_range_that_waits_is_held") {
        return;
    }
    let source = Source::SyslogSpool;
    let mut rig = Rig::on_two(source, "buffered", |cfg| cfg.batching.max_records = 2).await;
    rig.store.refuse_once("-b0-");
    let gate = rig.store.gate("-b0-");
    rig.write(KEPT, "first", 2).await;
    rig.passes_until("the first window is sealed", |rows| rows.len() == 1)
        .await;
    rig.write(KEPT, "second", 1).await;
    for _ in 0..3 {
        let pass = rig.engine().run_source(source.source_type(), false);
        let _ = Box::pin(pass).await;
    }
    assert!(
        rig.engine().pending.values().any(|buf| !buf.is_empty()),
        "the second window is not read yet"
    );
    let path = rig.path(KEPT);
    lock_out(&path);
    gate.add_permits(1_000_000);
    let deadline = Instant::now() + Duration::from_secs(20);
    // Kept, or given up, which fails below.
    while rig.engine().ranges_kept(&source.source_type()) == 0 && rig.refused() == rig.seen.1 {
        assert!(Instant::now() < deadline, "the first batch has not failed");
        // Not forced: such a pass seals the second window before it sees that
        // the first one failed.
        let pass = rig.engine().run_source(source.source_type(), false);
        let _ = Box::pin(pass).await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let sealed = rig.rows().await.len();
    assert_eq!(sealed, 1, "the second window is sealed already");
    rig.passes(4).await;
    let states: Vec<_> = rig.rows().await.iter().map(|row| row.state).collect();
    let_in(&path);
    assert_eq!(
        states.len(),
        2,
        "the second window is not sealed: {states:?}"
    );
    assert!(!states.contains(&BatchState::SourceCommitted), "{states:?}");
    assert_eq!(rig.missing_in_the_end().await, [""; 0]);
    rig.restart().await;
    rig.passes(2).await;
    rig.is_not_given_up("buffered");
}

/// The file opens again before it is time to ask for the range. Its position
/// is above the range, so it is not read until the range is handed back.
#[tokio::test]
async fn a_file_that_opens_is_not_read_on_before_its_range_is_asked_for() {
    if not_run("a_file_that_opens_is_not_read_on_before_its_range_is_asked_for") {
        return;
    }
    let source = Source::SyslogSpool;
    let long_pause = |cfg: &mut VtopConfig| cfg.batching.idle_poll_interval_ms = 60_000;
    let mut rig = Rig::on_two(source, "early", long_pause).await;
    let path = rig.path(KEPT);
    rig.write(KEPT, "failed", 2).await;
    rig.fail_batches(1, Some(Box::new(|| lock_out(&path))))
        .await;
    let_in(&path);
    rig.write(KEPT, "later", 2).await;
    rig.passes(4).await;
    let lost = rig.lines_lost().await;
    let rows = rig.rows().await.len();
    rig.restart().await;
    assert_eq!(rig.missing_in_the_end().await, [""; 0]);
    assert_eq!(lost, ["failed", "later"], "committed above the range");
    assert_eq!(rows, 1, "read above the range");
}

/// While the range waits its file is removed, and another one takes the path:
/// the range is given up, counted once and named, and the new file is read.
#[tokio::test]
async fn a_range_whose_file_is_removed_while_it_waits_is_given_up() {
    if not_run("a_range_whose_file_is_removed_while_it_waits_is_given_up") {
        return;
    }
    for source in STORED {
        let mut rig = Rig::on_two(source, "removed", |_| {}).await;
        rig.write(KEPT, "failed", 2).await;
        rig.fail_batches(1, None).await;
        rig.stop();
        let closed = rig.path("a");
        lock_out(&closed);
        rig.start().await;
        rig.passes(2).await;
        let_in(&closed);
        rig.is_kept(&format!("{source:?}")).await;
        // Kept open: the new file cannot get its inode.
        let _old = std::fs::File::open(rig.path(KEPT)).unwrap();
        rig.delete(KEPT).await;
        rig.write(KEPT, "new", 2).await;
        let deadline = Instant::now() + Duration::from_secs(20);
        while rig.refused() == rig.seen.1 && Instant::now() < deadline {
            rig.passes(1).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        rig.passes(4).await;
        let heard = rig.heard();
        assert_eq!(heard.refused, 1, "{source:?}");
        assert!(heard.told.contains(&Told::GivenUp), "{source:?}: {heard:?}");
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
    }
}

/// A spool renamed to a name no pattern matches is given up. The window above
/// is VERIFIED and not committed: committed, it would tell the next start that
/// the position is past the range, and with the spool back under its name the
/// range would be called archived.
#[tokio::test]
async fn a_spool_given_up_is_archived_once_it_is_back() {
    let source = Source::SyslogSpool;
    let mut rig = Rig::on_two(source, "back", |cfg| cfg.batching.max_records = 2).await;
    rig.store.refuse_once("-b0-");
    let gates = ["-b0-", "-b40-"].map(|start| rig.store.gate(start));
    for (window, group) in ["first", "second"].into_iter().enumerate() {
        rig.write(KEPT, group, 2).await;
        rig.passes_until("a window is sealed", |rows| rows.len() == window + 1)
            .await;
    }
    rotate(&rig.path(KEPT));
    for gate in gates {
        gate.add_permits(1_000_000);
    }
    rig.rows_get_to(&[BatchState::Failed, BatchState::Verified])
        .await;
    rig.passes(4).await;
    assert_eq!(rig.heard().refused, 1, "given up, and counted");
    rig.stop();
    let path = rig.path(KEPT);
    std::fs::rename(format!("{}.1", path.display()), &path).unwrap();
    rig.start().await;
    assert_eq!(rig.missing_in_the_end().await, [""; 0]);
}

/// The files are out of reach for a moment when their batches fail, as with a
/// mount that is away, and come back to an engine that runs on. The ranges were
/// given up, but the engine must not read on above them: its commit would tell
/// the next start that they are archived. Of the file source this concerns what
/// is past the descriptors it keeps.
#[tokio::test]
async fn a_range_given_up_is_archived_when_its_file_comes_back_to_a_running_engine() {
    let mut lost = Vec::new();
    for (source, files) in [
        (Source::SyslogSpool, 1),
        (Source::File, CROWD),
        (Source::WholeFile, CROWD),
    ] {
        let mut rig = Rig::new(source, "away", &["a/app-*.log"], |_| {}).await;
        std::fs::create_dir_all(rig.path("a")).unwrap();
        let name = |n: usize| format!("a/app-{n:03}.log");
        for n in 0..files {
            rig.write(&name(n), "failed", 1).await;
        }
        let (here, away) = (rig.path("a"), rig.path("away"));
        let leave = Box::new(|| std::fs::rename(&here, &away).unwrap());
        rig.fail_batches(files, Some(leave)).await;
        std::fs::rename(&away, &here).unwrap();
        let given_up = rig.heard().refused;
        assert!(given_up > 0, "{source:?}: no range was given up");
        for n in 0..files {
            rig.write(&name(n), "later", 1).await;
        }
        rig.passes(6).await;
        rig.restart().await;
        for lines in rig.missing_in_the_end().await {
            lost.push(format!("{source:?}: {lines}"));
        }
    }
    assert_eq!(lost, [""; 0]);
}

/// The same with two batches of a spool on the wire: it is away when the lower
/// one fails and back when the upper one ends, VERIFIED or failed as well. The
/// upper one's own hand-back must not move the engine past the lower one.
#[tokio::test]
async fn a_range_given_up_is_not_passed_over_for_the_one_above_it() {
    let source = Source::SyslogSpool;
    let mut lost = Vec::new();
    for upper_fails in [false, true] {
        let tag = format!("over-{upper_fails}");
        let mut rig = Rig::on_two(source, &tag, |cfg| cfg.batching.max_records = 2).await;
        rig.store.refuse_once("-b0-");
        if upper_fails {
            rig.store.refuse_once("-b40-");
        }
        let [lower, upper] = ["-b0-", "-b40-"].map(|start| rig.store.gate(start));
        for (window, group) in ["first", "second"].into_iter().enumerate() {
            rig.write(KEPT, group, 2).await;
            rig.passes_until("a window is sealed", |rows| rows.len() == window + 1)
                .await;
        }
        let (here, away) = (rig.path("a"), rig.path("away"));
        std::fs::rename(&here, &away).unwrap();
        lower.add_permits(1_000_000);
        let deadline = Instant::now() + Duration::from_secs(20);
        while rig.refused() == rig.seen.1 {
            assert!(Instant::now() < deadline, "the lower range is not given up");
            // Not forced: such a pass waits for the window held back.
            let pass = rig.engine().run_source(source.source_type(), false);
            let _ = Box::pin(pass).await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        std::fs::rename(&away, &here).unwrap();
        upper.add_permits(1_000_000);
        rig.passes(6).await;
        rig.write(KEPT, "later", 2).await;
        rig.passes(6).await;
        rig.restart().await;
        for lines in rig.missing_in_the_end().await {
            lost.push(format!("{lines}, the upper one fails: {upper_fails}"));
        }
    }
    assert_eq!(lost, [""; 0]);
}

/// A range handed back is given up while `process-once` reads it again, because
/// its renamed file was cut short since: that run fails for it.
#[tokio::test]
async fn process_once_fails_when_a_renamed_file_no_longer_has_the_range() {
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::on_two(source, "cut", |_| {}).await;
        rig.write(KEPT, "failed", 2).await;
        rig.fail_batches(1, None).await;
        let path = rig.path(KEPT);
        rotate(&path);
        let renamed = std::fs::OpenOptions::new()
            .write(true)
            .open(format!("{}.1", path.display()))
            .unwrap();
        renamed.set_len(3).unwrap();
        rig.write(KEPT, "new", 2).await;
        let run = Box::pin(rig.engine().process_once(source.source_type())).await;
        let heard = rig.heard();
        assert_eq!(heard.refused, 1, "{source:?}: {heard:?}");
        assert!(
            matches!(run, Err(VtopError::RangeGone(_))),
            "{source:?}: {run:?}"
        );
        // The path itself is read by the next run.
        let next = Box::pin(rig.engine().process_once(source.source_type())).await;
        assert!(next.is_ok(), "{source:?}: {next:?}");
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
    }
}

/// An operator who does what the line about a renamed spool says archives the
/// range: the name it gives is added to the source's paths, and the engine is
/// started again.
#[tokio::test]
async fn a_renamed_spool_is_archived_when_its_named_file_is_added() {
    let source = Source::SyslogSpool;
    let mut rig = Rig::on_two(source, "added", |_| {}).await;
    rig.write(KEPT, "failed", 2).await;
    rig.fail_batches(1, None).await;
    rotate(&rig.path(KEPT));
    rig.write(KEPT, "new", 2).await;
    rig.passes(4).await;
    assert_eq!(rig.lines_lost().await, ["failed"]);
    assert_eq!(rig.heard().refused, 1, "given up, and counted");
    let renamed = format!("{}.1", rig.path(KEPT).display());
    let said = format!(
        "it is {renamed} now, which no source pattern matches: to archive it, add that name to \
         the source's paths and restart"
    );
    let lines = rig.logs.lines();
    assert!(lines.iter().any(|line| line.contains(&said)), "{lines:#?}");

    rig.stop();
    let spools = rig.cfg.sources.syslog_spool.as_mut().unwrap();
    spools.paths.push(renamed);
    rig.start().await;
    assert_eq!(rig.missing_in_the_end().await, [""; 0]);
}

/// `process-once` asks in every run for a range that a start found, archives
/// everything else, and reports the range without failing for it: the file is
/// one that cannot be read, which does not fail a run either.
#[tokio::test]
async fn process_once_reports_a_range_that_waits_since_the_start() {
    if not_run("process_once_reports_a_range_that_waits_since_the_start") {
        return;
    }
    for source in STORED {
        // The first pass of a run asks, whatever the pause is.
        let long_pause = |cfg: &mut VtopConfig| cfg.batching.idle_poll_interval_ms = 60_000;
        let mut rig = Rig::on_two(source, "once", long_pause).await;
        rig.write(KEPT, "failed", 2).await;
        rig.fail_batches(1, None).await;
        rig.stop();
        let closed = rig.path("a");
        lock_out(&closed);
        rig.write(OTHER, "other", 2).await;
        rig.start().await;
        let source_type = source.source_type();
        let run = Box::pin(rig.engine().process_once(source_type.clone())).await;
        let kept = rig.engine().ranges_kept(&source_type);
        let lost = rig.lines_lost().await;
        let_in(&closed);
        assert_eq!(lost, ["failed"], "{source:?}: the other file is read");
        assert!(run.is_ok(), "{source:?}: {run:?}");
        assert_eq!(kept, 1, "{source:?}: what the command reports");
        rig.is_kept(&format!("{source:?}")).await;
        let archived = Box::pin(rig.engine().process_once(source_type.clone())).await;
        assert!(archived.unwrap().iter().all(|o| o.committed), "{source:?}");
        assert_eq!(rig.engine().ranges_kept(&source_type), 0, "{source:?}");
        assert_eq!(rig.lines_lost().await, [""; 0], "{source:?}");
    }
}

/// It fails when a batch of its own failed and the spool does not open for the
/// re-read, as it did when it gave such a range up.
#[tokio::test]
async fn process_once_fails_when_a_range_of_its_own_has_to_wait() {
    if not_run("process_once_fails_when_a_range_of_its_own_has_to_wait") {
        return;
    }
    let source = Source::SyslogSpool;
    let mut rig = Rig::on_two(source, "own", |_| {}).await;
    rig.store.refuse_once("");
    let gate = rig.store.gate("");
    rig.write(KEPT, "failed", 2).await;
    let path = rig.path(KEPT);
    let ledger = rig.engine().store.clone();
    let close = async {
        while ledger.list_batches().await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        lock_out(&path);
        gate.add_permits(1_000_000);
    };
    let run = Box::pin(rig.engine().process_once(source.source_type()));
    let (run, ()) = tokio::join!(run, close);
    let_in(&path);
    let error = run.unwrap_err().to_string();
    assert!(
        error.contains("1 range(s) of batches that failed in this run"),
        "{error}"
    );
    rig.is_kept("a run of its own").await;
    let archived = Box::pin(rig.engine().process_once(source.source_type())).await;
    assert!(archived.unwrap().iter().all(|o| o.committed));
    assert_eq!(rig.lines_lost().await, [""; 0]);
}

/// A stopping engine reads no failed range again: the flush is not made longer
/// by it, and the next start finds the range in the ledger.
#[tokio::test]
async fn a_stopping_engine_leaves_a_kept_range_to_the_next_start() {
    if not_run("a_stopping_engine_leaves_a_kept_range_to_the_next_start") {
        return;
    }
    for source in STORED {
        let mut rig = Rig::on_two(source, "stopping", |_| {}).await;
        rig.write(KEPT, "failed", 2).await;
        rig.fail_batches(1, None).await;
        rig.stop();
        let closed = rig.path("a");
        lock_out(&closed);
        rig.start().await;
        rig.passes(1).await;
        let_in(&closed);
        // An engine that runs on would ask for it now, and read it.
        let source_type = source.source_type();
        let deadline = Instant::now() + Duration::from_secs(20);
        while !rig
            .engine()
            .kept
            .of_type(&source_type)
            .any(KeptRange::is_due)
        {
            assert!(Instant::now() < deadline, "{source:?}: it is never due");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        rig.engine().shutting_down = true;
        rig.passes(2).await;
        let kept = rig.engine().ranges_kept(&source_type);
        assert_eq!(kept, 1, "{source:?}: asked for by a stopping engine");
        rig.is_kept(&format!("{source:?}")).await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
        rig.restart().await;
        assert_eq!(rig.missing_in_the_end().await, [""; 0], "{source:?}");
        rig.is_not_given_up(&format!("{source:?}"));
    }
}

/// A range is given up while the window above it is on the wire. If that one
/// fails as well, nothing reads it again either: it is counted and named too.
#[tokio::test]
async fn a_window_that_fails_above_a_range_given_up_is_given_up_as_well() {
    let source = Source::SyslogSpool;
    let mut rig = Rig::on_two(source, "both", |cfg| cfg.batching.max_records = 2).await;
    let [lower, upper] = ["-b0-", "-b40-"].map(|start| {
        rig.store.refuse_once(start);
        rig.store.gate(start)
    });
    for (window, group) in ["first", "second"].into_iter().enumerate() {
        rig.write(KEPT, group, 2).await;
        rig.passes_until("a window is sealed", |rows| rows.len() == window + 1)
            .await;
    }
    rotate(&rig.path(KEPT));
    let mut counted = Vec::new();
    for gate in [lower, upper] {
        gate.add_permits(1_000_000);
        let deadline = Instant::now() + Duration::from_secs(20);
        while rig.refused() == rig.seen.1 && Instant::now() < deadline {
            // Not forced: such a pass waits for the window held back.
            let pass = rig.engine().run_source(source.source_type(), false);
            let _ = Box::pin(pass).await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        counted.push(rig.heard().refused);
    }
    assert_eq!(rig.lines_lost().await, ["first", "second"]);
    assert_eq!(counted, [1, 1], "each is counted when it fails");
    let lines = rig.logs.lines();
    for range in ["range b0-", "range b40-80"] {
        let named = |line: &String| line.contains("ERROR") && line.contains(range);
        assert!(lines.iter().any(named), "{range}: {lines:#?}");
    }
}

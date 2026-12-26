//! A start whose newest committed row of a path is of the file that was there
//! before. The file now at the path has none yet: its first range was under way
//! or had failed when the engine was killed, and the range above it is VERIFIED.
//! What is committed of the old file says nothing about the first range of the
//! new one, which is read again.
//!
//! For Kafka the table asks it ([`Scenario::FirstRangeOpenAtStart`]): a
//! partition's rows carry the id of their topic, and those of a topic that was
//! made again do not position it.

use super::*;

/// What was at the path before the file whose ranges are open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Before {
    /// Nothing: what a start makes of the open ranges by themselves.
    Nothing,
    /// The same file, whose first lines are committed.
    ItsFirstLines,
    /// A file that was renamed, or deleted once it was archived. The one now
    /// there is shorter than that was.
    Renamed,
    /// The same, and it has grown past the old end when the engine starts.
    RenamedAndShorter,
    /// Longer content of the same file. It was truncated in place, which keeps
    /// the inode, and is shorter than that was when the engine starts.
    Longer,
    /// The same, and it has grown past the old end by then.
    Shorter,
}

/// What became of the first range of the file that is there now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lower {
    UnderWay,
    Failed,
    Verified,
}

/// An engine that was killed with the lines of `lower` as [`Lower`] says, and
/// those of `upper` VERIFIED. The store works again.
async fn killed(source: Source, tag: &str, before: Before, lower: Lower, delete: bool) -> Rig {
    let mut rig = Rig::new(source, tag, &[APP], |cfg| {
        cfg.batching.max_records = 2;
        if let Some(file) = cfg.sources.file.as_mut().filter(|_| delete) {
            file.delete_after_commit = true;
            file.delete_quiet_seconds = 0;
            file.delete_without_open_check = true;
        }
    })
    .await;
    let path = rig.path(APP);
    if before != Before::Nothing {
        rig.write(APP, "archived", 5).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new());
    }
    match before {
        Before::Nothing | Before::ItsFirstLines => {}
        Before::Renamed if delete => assert!(!path.exists(), "it is archived"),
        Before::Renamed | Before::RenamedAndShorter => rotate(&path),
        Before::Longer | Before::Shorter => std::fs::write(&path, "").unwrap(),
    }
    let start = match before {
        Before::ItsFirstLines => 100,
        _ => 0,
    };
    let is_lower = move |row: &BatchRecord| {
        start_position(&row.progress_start) == start && row.state != BatchState::SourceCommitted
    };
    let gate = rig.store.gate(&format!("-b{start}-"));
    for group in ["lower", "upper"] {
        for _ in 0..2 {
            rig.write(APP, group, 1).await;
            rig.pass_unforced().await;
        }
    }
    let is_verified = |row: &BatchRecord| {
        start_position(&row.progress_start) == start + 40 && row.state == BatchState::Verified
    };
    rig.passes_until("the upper range is verified", |rows| {
        rows.iter().any(is_verified) && rows.iter().any(is_lower)
    })
    .await;
    if lower == Lower::Verified {
        gate.add_permits(1_000_000);
        // No pass after that: it would commit them.
        let deadline = Instant::now() + Duration::from_secs(60);
        let is_done = |row: &BatchRecord| is_lower(row) && row.state == BatchState::Verified;
        while !rig.rows().await.iter().any(is_done) {
            assert!(Instant::now() < deadline, "the lower range is not verified");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    } else if lower == Lower::Failed {
        for _ in 0..200 {
            rig.store.refuse_once(&format!("-b{start}-"));
        }
        gate.add_permits(1_000_000);
        rig.passes_until("the lower range failed", |rows| {
            let failed = [BatchState::Failed, BatchState::ReplayRequired];
            rows.iter()
                .any(|row| is_lower(row) && failed.contains(&row.state))
        })
        .await;
    }
    let rows = rig.rows().await;
    assert!(rows.iter().any(is_verified), "still: {rows:#?}");
    rig.stop();
    rig.store.gates.lock().unwrap().clear();
    rig.store.refused.lock().unwrap().clear();
    if matches!(before, Before::Shorter | Before::RenamedAndShorter) {
        rig.write(APP, "later", 2).await;
    }
    rig
}

/// What two starts leave beside an archive with every line.
#[derive(Debug, Default, PartialEq)]
struct Left {
    /// The groups that are in more than one object.
    twice: Vec<String>,
    /// How many ranges were counted as not to be read again.
    refused: u64,
    /// How many lines of the log name a loss.
    named: usize,
    /// How many rows are open. The start after the one that archived a range
    /// closes its failed row.
    open: usize,
}

/// Start the engine twice. No line is missing after either start, and the audit
/// finds no hole.
async fn two_starts(rig: &mut Rig, case: &str) -> Left {
    let mut left = Left::default();
    for start in 1..=2 {
        let heard = rig.logs.lines().len();
        rig.start().await;
        rig.settle().await;
        let at_path = rig.path(APP).exists();
        let lost = rig.lines_lost().await;
        let rows = rig.rows().await;
        let holes = holes(&rows);
        left.open = rows.iter().filter(|row| !row.state.is_terminal()).count();
        let rows: Vec<_> = rows
            .iter()
            .map(|row| {
                let start = start_position(&row.progress_start);
                (start, end_position(&row.progress_end), row.state)
            })
            .collect();
        let of = format!(
            "{case}, start {start}, the file is there: {at_path}, holes: {holes:?}, rows: {rows:?}"
        );
        assert_eq!(lost, Vec::<String>::new(), "lost: {of}");
        assert!(holes.is_empty(), "{of}");
        let mut lines = rig.logs.lines().split_off(heard);
        let losses = Told::ALL.iter().filter(|told| told.names_a_loss());
        let losses: Vec<&str> = losses.flat_map(|told| told.phrases()).copied().collect();
        lines.retain(|line| losses.iter().any(|loss| line.contains(loss)));
        left.named += lines.len();
        eprintln!("{of}, named: {lines:?}");
        left.refused = rig.refused();
        left.twice = rig.groups(|copies| copies > 1).await;
        rig.stop();
    }
    left
}

/// The stretches that `vtopctl audit-coverage` reports for these rows.
fn holes(rows: &[BatchRecord]) -> Vec<(u64, u64)> {
    let units = crate::coverage::audit(rows.iter().cloned()).into_iter();
    let holes = units.flat_map(|unit| [unit.failed_holes, unit.unexplained_holes]);
    holes.flatten().map(|hole| (hole.start, hole.end)).collect()
}

/// What was at the path before changes nothing: neither what is archived, nor
/// what is said of it.
async fn is_read_as_if_nothing_was_there(source: Source, before: Before, delete: bool) {
    let mut wrong = Vec::new();
    for lower in [Lower::UnderWay, Lower::Failed] {
        let mut left = Vec::new();
        for was in [Before::Nothing, before] {
            let case = format!("{source:?}, before it {was:?}, {lower:?}, delete {delete}");
            let tag = format!("old-seed-{before:?}-{was:?}-{lower:?}-{delete}");
            let mut rig = killed(source, &tag, was, lower, delete).await;
            assert!(rig.path(APP).exists(), "{case}: it has open ranges");
            left.push(two_starts(&mut rig, &case).await);
            assert_eq!(rig.path(APP).exists(), !delete, "{case}: it is archived");
        }
        eprintln!("LEFT {source:?}, {before:?}, {lower:?}, delete {delete}: {left:?}");
        let is_quiet = left
            .iter()
            .all(|l| (l.refused, l.named, l.open) == (0, 0, 0));
        if left[0] != left[1] || !(is_quiet || delete) {
            wrong.push((lower, left));
        }
    }
    assert!(wrong.is_empty(), "{source:?}, {before:?}: {wrong:?}");
}

macro_rules! starts {
    ($($name:ident: $before:ident,)*) => {
        $(mod $name {
            use super::*;

            #[tokio::test]
            async fn file() {
                is_read_as_if_nothing_was_there(Source::File, Before::$before, false).await;
            }

            #[tokio::test]
            async fn whole_file() {
                is_read_as_if_nothing_was_there(Source::WholeFile, Before::$before, false).await;
            }

            #[tokio::test]
            async fn spool() {
                is_read_as_if_nothing_was_there(Source::SyslogSpool, Before::$before, false).await;
            }
        })*
    };
}

starts! {
    its_own_first_lines_are_committed: ItsFirstLines,
    the_file_before_it_was_renamed: Renamed,
    the_file_before_it_was_renamed_and_shorter: RenamedAndShorter,
    truncated_and_shorter_than_before: Longer,
    truncated_and_longer_than_before: Shorter,
}

/// With `delete_after_commit` each new file follows one that is gone, and it is
/// deleted itself once all of it is archived, not before.
#[tokio::test]
async fn a_file_is_not_deleted_before_its_first_range_is_archived() {
    for source in [Source::File, Source::WholeFile] {
        is_read_as_if_nothing_was_there(source, Before::Renamed, true).await;
    }
}

/// The same, and the object store cannot be read at the start: the VERIFIED
/// batches wait for it, and what is below them is handed back meanwhile. Nothing
/// is lost or called lost for what was at the path before, also when the file is
/// gone by then.
///
/// Whole files are cut anew when they are read again, so the range that was handed
/// back is archived together with the VERIFIED ones above it, and those once more
/// from their own objects. The position stays above them, and nothing that follows
/// is read again.
async fn is_read_while_the_store_is_silent(source: Source) {
    let cases = [
        (Lower::UnderWay, false),
        (Lower::Failed, false),
        (Lower::Verified, false),
        (Lower::Verified, true),
    ];
    let befores = [
        Before::Nothing,
        Before::Renamed,
        Before::RenamedAndShorter,
        Before::Longer,
        Before::Shorter,
    ];
    let mut wrong = Vec::new();
    for (lower, is_gone) in cases {
        for was in befores {
            if is_gone && matches!(was, Before::RenamedAndShorter | Before::Shorter) {
                // Its last lines would be gone before they were read.
                continue;
            }
            let case = format!("{source:?}, before it {was:?}, {lower:?}, gone {is_gone}");
            let tag = format!("old-seed-silent-{was:?}-{lower:?}-{is_gone}");
            let mut rig = Box::pin(killed(source, &tag, was, lower, false)).await;
            let waiting = |rows: &[BatchRecord]| {
                let is_waiting = |row: &&BatchRecord| row.state == BatchState::Verified;
                rows.iter().filter(is_waiting).count()
            };
            let before = waiting_rows(&mut rig, is_gone).await;
            let rows = rig.rows().await;
            assert_eq!(waiting(&rows), before, "{case}: {rows:#?}");
            assert_eq!(before, if lower == Lower::Verified { 2 } else { 1 });
            rig.store.speak();
            // One read of a whole file is one record, and only a forced pass
            // seals it.
            rig.settle().await;
            Box::pin(rig.ask_until_archived()).await;
            rig.settle().await;
            let heard = rig.heard();
            assert!(!heard.names_a_loss(), "{case}: {heard:?}");
            assert_eq!(rig.refused(), 0, "{case}");
            rig.stop();
            let after = Box::pin(two_starts(&mut rig, &case)).await;
            eprintln!("LEFT {case}: {after:?}");
            let twice = [("lower", lower == Lower::Verified), ("upper", true)];
            let is_cut_anew = source == Source::WholeFile && !is_gone;
            let twice = twice
                .iter()
                .filter(|(_, is_twice)| is_cut_anew && *is_twice);
            let expected = Left {
                twice: twice.map(|(group, _)| group.to_string()).collect(),
                ..Left::default()
            };
            if after != expected {
                wrong.push((lower, is_gone, was, after));
            }
        }
    }
    assert!(wrong.is_empty(), "{source:?}: {wrong:#?}");
}

/// Start an engine that cannot read the store, let it try for some passes, and
/// say how many VERIFIED batches there were before.
async fn waiting_rows(rig: &mut Rig, is_gone: bool) -> usize {
    rig.store.silence(Silence::Forbidden, "");
    if is_gone {
        std::fs::remove_file(rig.path(APP)).unwrap();
    }
    let engine = rig.new_engine().await;
    let rows = engine.store.list_batches().await.unwrap();
    let verified = rows.iter().filter(|row| row.state == BatchState::Verified);
    let count = verified.count();
    rig.recover(engine).await;
    for _ in 0..3 {
        let _ = rig.pass(true).await;
    }
    count
}

mod the_store_cannot_be_read {
    use super::*;

    #[tokio::test]
    async fn file() {
        is_read_while_the_store_is_silent(Source::File).await;
    }

    #[tokio::test]
    async fn whole_file() {
        is_read_while_the_store_is_silent(Source::WholeFile).await;
    }

    #[tokio::test]
    async fn spool() {
        is_read_while_the_store_is_silent(Source::SyslogSpool).await;
    }
}

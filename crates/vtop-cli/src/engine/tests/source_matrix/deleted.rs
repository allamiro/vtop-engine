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
#[tokio::test]
async fn a_file_with_a_range_that_another_engine_name_holds_is_not_deleted() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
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

        deleting(&mut rig.cfg);
        let name = std::mem::replace(&mut rig.cfg.engine.name, "b".to_owned());
        for start in 1..=2 {
            let at = format!("{source:?}, start {start} as b");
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

        rig.cfg.engine.name = name;
        rig.start().await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while rig.path(APP).exists() {
            let lines = rig.logs.lines().join("\n");
            assert!(Instant::now() < deadline, "{source:?}: it stays: {lines}");
            let _ = Box::pin(rig.engine().run_source(SourceType::File, true)).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let lost = rig.lines_lost().await;
        assert_eq!(lost, Vec::<String>::new(), "{source:?}: deleted");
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

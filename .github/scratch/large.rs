
/// Not for main: how long a backup of a large state takes, and with what memory.
#[test]
#[ignore = "a measurement"]
fn measure_a_large_backup() {
    fn memory(field: &str) -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find(|line| line.starts_with(field)).unwrap();
        line.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() / 1024
    }
    let topics: u64 = std::env::var("TOPICS").unwrap().parse().unwrap();
    let mut state = state();
    for nth in 1..=topics {
        let name = format!("topic-{nth:018}");
        state.apply(
            10 + nth,
            &MetadataCommand::CreateTopic {
                env: CommandEnvelope {
                    request_id: Uuid::from_u128(u128::from(1_000 + nth)),
                    issued_at_ms: 0,
                },
                name,
                topic_uuid: Uuid::from_u128((3 << 64) | u128::from(nth)),
                root_range_uuid: Uuid::from_u128((4 << 64) | u128::from(nth)),
            },
        );
    }
    let (dir, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let env = Env::real();
    for _ in 0..3 {
        std::fs::write("/proc/self/clear_refs", "5").unwrap();
        let before = memory("VmRSS");
        let started = std::time::Instant::now();
        let mut locked = std::time::Duration::ZERO;
        let written = BackupDir {
            path: dir.path().to_owned(),
            max_files: 16,
        }
        .write(&env, 2, || {
            let snapshots = MetaSnapshots::open_in(&env, store.path(), CLUSTER)?;
            let begun = std::time::Instant::now();
            let payload = state.encode_unchecked().unwrap();
            locked = begun.elapsed();
            Ok(snapshots.encoded(6, 3, voters(), Uuid::new_v4().to_string(), payload, None))
        })
        .unwrap();
        println!(
            "LARGE topics={topics} file_mib={} state_locked_ms={} whole_ms={} rss_before_mib={before} \
             peak_mib={} description_mib={}",
            written.contents.bytes >> 20,
            locked.as_millis(),
            started.elapsed().as_millis(),
            memory("VmHWM"),
            std::fs::metadata(dir.path().join(written.file_name.replace(SNAPSHOT, DESCRIPTION)))
                .unwrap()
                .len()
                >> 20,
        );
    }
}

use super::*;
use crate::command::{CommandEnvelope, MetadataCommand};
use crate::keys::MetaNodeId;
use crate::state::MetaStateMachine;
use crate::storage::snapshot::MetaSnapshots;
use crate::MembershipLogId;
use std::collections::BTreeMap;
use std::io;
use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};

const SEED: u64 = 0x5eed_bacc;
const STORE: &str = "/meta";
const BACKUPS: &str = "/backup";
const CLUSTER: Uuid = Uuid::from_u128(0xc1);
const TOPIC: Uuid = Uuid::from_u128(0x20);
const RANGE: Uuid = Uuid::from_u128(0x21);
const NODE_A: Uuid = Uuid::from_u128(0xa);
const NODE_B: Uuid = Uuid::from_u128(0xb);

/// Two nodes, and one topic whose range was led once and has a replica set.
fn state() -> MetaStateMachine {
    let commands = |env: CommandEnvelope, nth: u64| match nth {
        1 => MetadataCommand::SetFeatureLevel {
            env,
            feature_level: SUPPORTED_FEATURE_LEVEL,
        },
        2 | 3 => MetadataCommand::RegisterNode {
            env,
            node_uuid: if nth == 2 { NODE_A } else { NODE_B },
            addr: format!("192.0.2.{nth}:9200"),
            expected_generation: None,
        },
        4 => MetadataCommand::CreateTopic {
            env,
            name: "audit.v1".to_owned(),
            topic_uuid: TOPIC,
            root_range_uuid: RANGE,
        },
        5 => MetadataCommand::GrantRangeLease {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: NODE_A,
            expected_range_generation: 0,
        },
        _ => MetadataCommand::SetRangeReplicaSet {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            members: vec![NODE_A, NODE_B],
            expected_generation: 0,
        },
    };
    let mut state = MetaStateMachine::new();
    for nth in 1..=6 {
        let env = CommandEnvelope {
            request_id: Uuid::from_u128(u128::from(nth)),
            issued_at_ms: 1_750_000_000_000,
        };
        state.apply(nth, &commands(env, nth));
    }
    state
}

fn voters() -> MetaMembership {
    MetaMembership {
        voters: [1, 2, 3].map(MetaNodeId).to_vec(),
        ..MetaMembership::default()
    }
}

/// As `MetaStorage::encode_snapshot` makes one.
fn encoded(env: &Env, state: &MetaStateMachine) -> MetaStoreResult<EncodedSnapshot> {
    encoded_in(env, Path::new(STORE), state)
}

fn encoded_in(
    env: &Env,
    store: &Path,
    state: &MetaStateMachine,
) -> MetaStoreResult<EncodedSnapshot> {
    Ok(MetaSnapshots::open_in(env, store, CLUSTER)?.encoded(
        6,
        3,
        voters(),
        Uuid::from_u128(env.rng.next_u128()).to_string(),
        state.encode_snapshot().unwrap(),
        Some(MembershipLogId { term: 1, index: 1 }),
    ))
}

fn disk() -> (SimStorage, Env) {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(STORE));
    sim.create_dir_all(Path::new(BACKUPS));
    let env = sim.env(SEED);
    (sim, env)
}

fn backup_dir(max_files: u32) -> BackupDir {
    BackupDir {
        path: BACKUPS.into(),
        max_files,
    }
}

fn backup(env: &Env) -> Result<WrittenBackup, BackupError> {
    backup_dir(DEFAULT_MAX_BACKUP_FILES).write(env, 2, || encoded(env, &state()))
}

/// What is in the backup directory, by name.
fn files(env: &Env) -> BTreeMap<String, Vec<u8>> {
    let entries = env.storage.read_dir(Path::new(BACKUPS)).unwrap();
    entries
        .into_iter()
        .map(|entry| {
            let name = entry.path.file_name().unwrap().to_str().unwrap().to_owned();
            (name, env.storage.read(&entry.path).unwrap())
        })
        .collect()
}

/// Every file with the name of a backup is whole, and its description is there
/// and is of this file. Returns how many there are.
fn all_are_whole(env: &Env, context: &str) -> usize {
    let files = files(env);
    let backups: Vec<_> = files
        .keys()
        .filter(|name| name.starts_with(PREFIX) && name.ends_with(SNAPSHOT))
        .collect();
    for name in &backups {
        let path = Path::new(BACKUPS).join(name);
        let contents = read_backup(env, &path).unwrap_or_else(|error| panic!("{context}: {error}"));
        assert_eq!(
            (contents.last_index, contents.last_term),
            (6, 3),
            "{context}"
        );
        let description = name.replace(SNAPSHOT, DESCRIPTION);
        let description = files
            .get(&description)
            .unwrap_or_else(|| panic!("{context}: {name} has no description"));
        let description: serde_json::Value = serde_json::from_slice(description).unwrap();
        assert_eq!(description["blake3"], hex(&contents.blake3), "{context}");
        assert_eq!(description["file"], name.as_str(), "{context}");
    }
    backups.len()
}

#[test]
fn a_backup_holds_the_state_and_says_what_it_is() {
    let (_sim, env) = disk();
    let written = backup(&env).unwrap();
    assert!(
        written
            .file_name
            .starts_with("meta-backup-19700101T000000Z-00000000000000000006-"),
        "{}",
        written.file_name
    );
    assert_eq!(all_are_whole(&env, "after one"), 1);
    assert_eq!(files(&env).len(), 2);

    let contents = read_backup(&env, &Path::new(BACKUPS).join(&written.file_name)).unwrap();
    assert_eq!(contents, written.contents);
    assert_eq!(contents.cluster_id, CLUSTER);
    assert_eq!(contents.membership, voters());
    assert_eq!(contents.summary.feature_level, SUPPORTED_FEATURE_LEVEL);
    assert_eq!(
        contents.summary.records,
        state().record_count() as u64,
        "every record is counted"
    );
    assert_eq!(contents.summary.ranges, 1);

    // The same state again is another file.
    let again = backup(&env).unwrap();
    assert_ne!(again.file_name, written.file_name);
    assert_eq!(again.held.finished, 2);
    assert_eq!(all_are_whole(&env, "after two"), 2);
}

/// The operations of one backup on an empty disk.
fn operations() -> Vec<vtop_log::sim::TraceEntry> {
    let (sim, env) = disk();
    backup(&env).unwrap();
    sim.trace()
}

/// Of each of these crashes, the next start can find a part of a file under a
/// temporary name. Under the name of a backup it finds a whole one or none.
#[test]
fn a_crash_anywhere_leaves_no_backup_that_is_not_whole() {
    let trace = operations();
    let mut faults: Vec<_> = (0..trace.len() as u64)
        .map(FaultPlan::CrashBefore)
        .collect();
    for write in trace
        .iter()
        .filter(|entry| entry.kind == TraceKind::HandleWrite)
    {
        let cuts = 0..=write.len as usize;
        faults.extend(cuts.map(|byte_cut| FaultPlan::CrashDuringWrite {
            op: write.index,
            byte_cut,
        }));
    }
    let (mut unfinished, mut most) = (0, 0);
    for fault in faults {
        let (sim, env) = disk();
        sim.set_fault(fault);
        assert!(backup(&env).is_err(), "{fault:?}");
        assert!(sim.has_crashed(), "{fault:?}");
        sim.reboot();
        sim.set_fault(FaultPlan::None);
        most = most.max(all_are_whole(&env, &format!("{fault:?}")));
        let held = backup_dir(1).held(&env).unwrap();
        unfinished += held.unfinished;
        // What was left is in nobody's way.
        let next = backup(&env).unwrap();
        assert_eq!(next.held.unfinished, held.unfinished, "{fault:?}");
        all_are_whole(&env, &format!("one after {fault:?}"));
    }
    assert!(unfinished > 0, "no crash left an unfinished file");
    assert_eq!(most, 0, "a crash before the end acknowledges nothing");

    // An acknowledged one is there after a power loss.
    let (sim, env) = disk();
    backup(&env).unwrap();
    sim.crash();
    sim.reboot();
    assert_eq!(all_are_whole(&env, "acknowledged"), 1);
}

/// The same with a file system that writes back what nobody synced in any order,
/// so that a later name can be there without an earlier one.
#[test]
fn whatever_part_of_it_reached_the_disk_no_backup_is_without_its_description() {
    let (mut judged, mut named) = (0, 0);
    for op in 0..operations().len() as u64 {
        // Each part of what was not synced there, in base 3.
        let mut parts = 1;
        let mut kept = 0;
        while kept < parts {
            let (sim, env) = disk();
            let fault = FaultPlan::CrashKeeping { op, kept };
            sim.set_fault(fault);
            assert!(backup(&env).is_err(), "{fault:?}");
            parts = 3_u64.pow(sim.unsynced_at_crash());
            sim.reboot();
            named += all_are_whole(&env, &format!("{fault:?}"));
            judged += 1;
            kept += 1;
        }
    }
    assert!(judged > 50, "only {judged} disks");
    assert!(named > 0, "the name of a backup never came before its sync");
}

/// A full disk, at each operation in turn.
#[test]
fn a_full_disk_leaves_nothing_behind() {
    let trace = operations();
    for entry in &trace {
        let (sim, env) = disk();
        sim.set_fault(FaultPlan::FailOp {
            op: entry.index,
            kind: io::ErrorKind::StorageFull,
        });
        let context = format!("{entry:?}");
        let error = backup(&env).expect_err(&context);
        let whole = all_are_whole(&env, &context);
        // Only when the last step failed has the backup its name already. Then
        // the error says so, and names it.
        let last = entry.index + 1 == trace.len() as u64;
        assert_eq!(whole, usize::from(last), "{context}");
        match &error {
            BackupError::MayBeThere { path, .. } if last => {
                assert!(env.storage.exists(path).unwrap(), "{context}");
                let said = error.to_string();
                assert!(said.contains(path.to_str().unwrap()), "{said}");
                assert!(said.contains("may be there all the same"), "{said}");
            }
            BackupError::Store(_) if !last => {}
            other => panic!("{context}: {other:?}"),
        }
        assert_eq!(
            files(&env).len(),
            2 * whole,
            "{context}: {:?}",
            files(&env).keys()
        );
        backup(&env).unwrap();
    }
}

/// A disk that stays full can keep the temporary files too. None of them has the
/// name of a backup.
#[test]
fn a_disk_that_stays_bad_leaves_no_backup_that_is_not_whole() {
    for entry in operations() {
        let (sim, env) = disk();
        sim.set_fault(FaultPlan::FailOpsFrom {
            op: entry.index,
            kind: io::ErrorKind::StorageFull,
        });
        assert!(backup(&env).is_err(), "{entry:?}");
        sim.set_fault(FaultPlan::None);
        all_are_whole(&env, &format!("{entry:?}"));
    }
}

#[test]
fn a_full_directory_is_refused_and_nothing_is_deleted() {
    let (_sim, env) = disk();
    let two = backup_dir(2);
    let take = || two.write(&env, 2, || encoded(&env, &state()));
    let left = Path::new(BACKUPS).join(".meta-backup-left.vmsnap.tmp");
    write_new(&env, &left, b"half", OpenMode::CreateNew).unwrap();
    let other = Path::new(BACKUPS).join("notes.txt");
    write_new(&env, &other, b"not a backup", OpenMode::CreateNew).unwrap();

    let first = take().unwrap();
    assert_eq!(
        first.held,
        HeldBackups {
            finished: 1,
            unfinished: 1
        }
    );
    let before = files(&env);
    let mut encodes = 0;
    let refused = two
        .write(&env, 2, || {
            encodes += 1;
            encoded(&env, &state())
        })
        .unwrap_err();
    assert!(matches!(refused, BackupError::Refused(_)), "{refused}");
    assert!(refused.to_string().contains("backup_max_files is 2"));
    assert_eq!(
        encodes, 0,
        "a refused request costs the state machine nothing"
    );
    assert_eq!(files(&env), before);

    env.storage.remove_file(&left).unwrap();
    assert_eq!(take().unwrap().held.finished, 2);
}

#[test]
fn a_directory_that_is_not_there_is_not_made() {
    let (_sim, env) = disk();
    let absent = BackupDir {
        path: "/absent".into(),
        max_files: 1,
    };
    let error = absent
        .write(&env, 2, || encoded(&env, &state()))
        .unwrap_err();
    assert!(error.to_string().contains("/absent"), "{error}");
    assert!(!env.storage.exists(Path::new("/absent")).unwrap());
}

#[cfg(unix)]
#[test]
fn only_the_owner_reads_a_backup() {
    use std::os::unix::fs::PermissionsExt;
    let (dir, store) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let env = Env::real();
    let written = BackupDir {
        path: dir.path().to_owned(),
        max_files: 1,
    }
    .write(&env, 2, || encoded_in(&env, store.path(), &state()))
    .unwrap();
    let names: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap())
        .collect();
    assert_eq!(names.len(), 2);
    for entry in names {
        let mode = entry.metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{:?}", entry.file_name());
    }
    read_backup(&env, &dir.path().join(written.file_name)).unwrap();
}

/// The real storage, but a write to the file whose name ends in `slow` stops
/// half-way, says so, and never goes on.
#[cfg(unix)]
struct StopsHalfWay {
    real: Env,
    slow: String,
}

#[cfg(unix)]
struct HalfWay(Box<dyn vtop_log::env::StorageFile>);

#[cfg(unix)]
mod half_way {
    use super::{HalfWay, StopsHalfWay};
    use std::io::{self, Read, Seek, SeekFrom, Write};
    use std::path::Path;
    use vtop_log::env::{DirEntryInfo, OpenMode, Storage, StorageFile};

    pub(super) const SAID: &str = "stopped half-way";

    impl Storage for StopsHalfWay {
        fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
            let file = self.real.storage.open(path, mode)?;
            let is_slow = path.to_str().is_some_and(|path| path.ends_with(&self.slow));
            Ok(if is_slow {
                Box::new(HalfWay(file))
            } else {
                file
            })
        }
        fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
            self.real.storage.read(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.real.storage.rename(from, to)
        }
        fn remove_file(&self, path: &Path) -> io::Result<()> {
            self.real.storage.remove_file(path)
        }
        fn exists(&self, path: &Path) -> io::Result<bool> {
            self.real.storage.exists(path)
        }
        fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
            self.real.storage.read_dir(path)
        }
        fn sync_dir(&self, path: &Path) -> io::Result<()> {
            self.real.storage.sync_dir(path)
        }
    }

    impl Read for HalfWay {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.0.read(buf)
        }
    }

    impl Write for HalfWay {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.write_all(&buf[..buf.len() / 2])?;
            self.0.flush()?;
            println!("{SAID}");
            loop {
                std::thread::park();
            }
        }
        fn flush(&mut self) -> io::Result<()> {
            self.0.flush()
        }
    }

    impl Seek for HalfWay {
        fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
            self.0.seek(to)
        }
    }

    impl StorageFile for HalfWay {
        fn sync_data(&mut self) -> io::Result<()> {
            self.0.sync_data()
        }
        fn set_len(&mut self, len: u64) -> io::Result<()> {
            self.0.set_len(len)
        }
        fn len(&self) -> io::Result<u64> {
            self.0.len()
        }
    }
}

/// A process that is killed in the middle of a write, by the system and not by a
/// simulation. The test runs itself once more for that process.
#[cfg(unix)]
#[test]
fn a_process_killed_in_the_middle_of_a_write_leaves_no_backup() {
    use std::io::BufRead;
    use std::process::{Command, Stdio};
    const DIR: &str = "VTOP_TEST_KILLED_BACKUP_DIR";
    const SLOW: &str = "VTOP_TEST_KILLED_BACKUP_FILE";
    let real = Env::real();
    let take = |env: &Env, dir: &Path| {
        let store = tempfile::tempdir().unwrap();
        let dir = BackupDir {
            path: dir.to_owned(),
            max_files: 2,
        };
        dir.write(env, 2, || encoded_in(env, store.path(), &state()))
    };
    if let (Some(dir), Ok(slow)) = (std::env::var_os(DIR), std::env::var(SLOW)) {
        let storage = std::sync::Arc::new(StopsHalfWay {
            real: real.clone(),
            slow,
        });
        let env = Env { storage, ..real };
        let ended = take(&env, Path::new(&dir));
        panic!("nothing stopped it: {ended:?}");
    }
    for (slow, files) in [(".vmsnap.tmp", 1), (".json.tmp", 2)] {
        let dir = tempfile::tempdir().unwrap();
        let (_, module) = module_path!().split_once("::").unwrap();
        let name = "a_process_killed_in_the_middle_of_a_write_leaves_no_backup";
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--nocapture", "--exact"])
            .arg(format!("{module}::{name}"))
            .env(DIR, dir.path())
            .env(SLOW, slow)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let said = io::BufReader::new(child.stdout.take().unwrap());
        let stopped = said
            .lines()
            .any(|line| line.unwrap().contains(half_way::SAID));
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(stopped, "{slow}: it ended by itself");

        let left: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap())
            .collect();
        assert_eq!(left.len(), files, "{left:?}");
        for entry in &left {
            let name = entry.file_name().into_string().unwrap();
            assert!(
                name.starts_with('.') && name.ends_with(UNFINISHED),
                "{name}"
            );
            if name.ends_with(slow) {
                assert!(entry.metadata().unwrap().len() > 0, "{name}");
                let refused = read_backup(&real, &entry.path());
                assert!(refused.is_err(), "{name}: {refused:?}");
            }
        }
        // It counts, and the next one is whole. Then the directory is full.
        let next = take(&real, dir.path()).unwrap();
        assert_eq!((next.held.finished, next.held.unfinished), (1, 1));
        read_backup(&real, &dir.path().join(next.file_name)).unwrap();
        let refused = take(&real, dir.path()).unwrap_err().to_string();
        assert!(refused.contains("1 unfinished"), "{refused}");
    }
}

/// Every byte of the file is checked.
#[test]
fn a_damaged_or_cut_backup_is_refused() {
    let (_sim, env) = disk();
    let name = backup(&env).unwrap().file_name;
    let whole = env.storage.read(&Path::new(BACKUPS).join(name)).unwrap();
    let copy = Path::new("/backup/copy");
    let judge = |bytes: &[u8]| {
        write_new(&env, copy, bytes, OpenMode::CreateNew).unwrap();
        let read = read_backup(&env, copy);
        env.storage.remove_file(copy).unwrap();
        read
    };
    assert!(judge(&whole).is_ok());
    for at in 0..whole.len() {
        let mut damaged = whole.clone();
        damaged[at] ^= 1;
        let error = judge(&damaged).unwrap_err();
        assert!(
            matches!(error, MetaStoreError::Corrupt { .. }),
            "{at}: {error}"
        );
        assert!(judge(&whole[..at]).is_err(), "cut at {at}");
    }
}

/// A file of a newer release is not called damaged.
#[test]
fn a_backup_above_this_builds_level_is_of_a_newer_release() {
    let (_sim, env) = disk();
    let newer = MetaStateMachine::at_feature_level_for_test(SUPPORTED_FEATURE_LEVEL + 1);
    let path = Path::new("/meta/newer.vmsnap");
    encoded(&env, &newer)
        .unwrap()
        .write_as("/meta/.newer.tmp".into(), path.into(), OpenMode::CreateNew)
        .unwrap()
        .publish()
        .unwrap();
    let error = read_backup(&env, path).unwrap_err();
    assert!(
        matches!(error, MetaStoreError::NewerFormat { .. }),
        "{error}"
    );
}

#[test]
fn the_description_of_a_backup() {
    let contents = BackupContents {
        cluster_id: CLUSTER,
        last_index: 1_234,
        last_term: 7,
        membership: MetaMembership {
            voters: [1, 2].map(MetaNodeId).to_vec(),
            learners: vec![(MetaNodeId(4), String::new())],
            joint_outgoing: Some([1, 2, 3].map(MetaNodeId).to_vec()),
        },
        summary: SnapshotSummary {
            feature_level: 11,
            records: 9,
            ranges: 3,
        },
        bytes: 321,
        blake3: [0xab; 32],
    };
    let text = describe("meta-backup-x.vmsnap", 2, 1_798_837_265_432, &contents);
    let release = env!("CARGO_PKG_VERSION");
    let digest = "ab".repeat(32);
    let expected = format!(
        r#"{{
  "kind": "vtop-metadata-backup",
  "format": 1,
  "file": "meta-backup-x.vmsnap",
  "bytes": 321,
  "blake3": "{digest}",
  "cluster_id": "00000000-0000-0000-0000-0000000000c1",
  "node_id": 2,
  "release": "{release}",
  "taken_at": "2027-01-01T21:01:05Z",
  "taken_at_ms": 1798837265432,
  "last_index": 1234,
  "last_term": 7,
  "feature_level": 11,
  "records": 9,
  "ranges": 3,
  "voters": [1, 2],
  "outgoing_voters": [1, 2, 3],
  "learners": [4]
}}
"#
    );
    assert_eq!(text, expected);
    let parsed: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(parsed["outgoing_voters"], serde_json::json!([1, 2, 3]));
}

#[test]
fn dates_in_utc() {
    for (ms, date) in [
        (0, "1970-01-01T00:00:00Z"),
        (-1, "1969-12-31T23:59:59Z"),
        (951_782_399_999, "2000-02-28T23:59:59Z"),
        (951_782_400_000, "2000-02-29T00:00:00Z"),
        (951_868_800_000, "2000-03-01T00:00:00Z"),
        (1_798_837_265_432, "2027-01-01T21:01:05Z"),
        (4_107_542_400_000, "2100-03-01T00:00:00Z"),
    ] {
        assert_eq!(utc(ms, ["-", "-", "T", ":", ":", "Z"]), date, "{ms}");
    }
    // The clock of the host is not checked, and never ends a request.
    utc(i64::MIN, [""; 6]);
    utc(i64::MAX, [""; 6]);
}

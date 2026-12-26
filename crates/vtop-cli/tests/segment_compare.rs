//! `vtopctl segment compare`, the program itself, on directories of which one
//! may be the only copy of a record.
//!
//! Safety: it changes nothing in either directory, whatever is broken there;
//! its exit code and its last lines never call a result "the same" that is
//! not; and no key or value of a record is in its output.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::SystemTime;
use tempfile::TempDir;
use uuid::Uuid;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::fencing_epochs::FencingEpochJournal;
use vtop_broker::kept_dispute::KeptDisputeRecord;
use vtop_log::env::Env;
use vtop_log::{
    segment_stem, Durability, LogRecord, RangeLineage, SegmentConfigV2, SegmentDescriptorV2,
    SegmentSet,
};

const SHARED: Uuid = Uuid::from_u128(0xB1);
const KEY: &str = "secret-key";
const VALUE: &str = "secret-value";

fn record(producer: Uuid, sequence: u64) -> LogRecord {
    LogRecord {
        producer_id: producer,
        producer_epoch: 1,
        sequence,
        timestamp_millis: 1_700_000_000_000,
        attributes: 0,
        key: KEY.as_bytes().to_vec(),
        value: format!("{VALUE}-{producer}-{sequence}").into_bytes(),
    }
}

/// A replica with `shared` records of [`SHARED`], then `own` of `producer`, a
/// stored mark and an epoch history.
fn replica(shared: u64, producer: u128, own: u64, mark: u64) -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = SegmentDescriptorV2 {
        segment_id: Uuid::new_v4(),
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        lineage: RangeLineage::root(Uuid::from_u128(0xC1)),
        base_offset: 0,
        segment_generation: 0,
        creation_node_id: Uuid::from_u128(0xA1),
        creation_fencing_epoch: 1,
    };
    let config = SegmentConfigV2 {
        max_segment_records: 4,
        ..SegmentConfigV2::default()
    };
    let mut log = SegmentSet::create_v2_in(&Env::real(), dir.path(), descriptor, config).unwrap();
    let own = (0..own).map(|sequence| record(Uuid::from_u128(producer), sequence));
    for record in (0..shared).map(|n| record(SHARED, n)).chain(own) {
        log.append_group_minting(&[record], Durability::Fsync)
            .unwrap();
    }
    let mut floor = CommittedFloorFile::open(dir.path().join("committed-floor")).unwrap();
    floor.save(mark).unwrap();
    history(dir.path()).record(18, 0).unwrap();
    dir
}

fn history(dir: &Path) -> FencingEpochJournal {
    FencingEpochJournal::open_in(&Env::real(), dir.join("fencing-epochs")).unwrap()
}

fn append(path: PathBuf, bytes: &[u8]) {
    let mut content = fs::read(&path).unwrap();
    content.extend_from_slice(bytes);
    fs::write(path, content).unwrap();
}

/// Name, bytes, length, time of the last change and mode of every file, and
/// the time and mode of the directory.
#[derive(Debug, PartialEq, Eq)]
struct Before(Vec<(PathBuf, Vec<u8>, SystemTime, u32)>);

impl Before {
    fn of(dir: &Path) -> Self {
        let about = |path: PathBuf| {
            let about = fs::metadata(&path).unwrap();
            let bytes = if about.is_dir() {
                Vec::new()
            } else {
                fs::read(&path).unwrap()
            };
            (path, bytes, about.modified().unwrap(), mode(&about))
        };
        let mut files: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| about(entry.unwrap().path()))
            .collect();
        files.push(about(dir.to_path_buf()));
        files.sort();
        Self(files)
    }
}

fn mode(about: &fs::Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    about.permissions().mode()
}

/// Take the write permission from a directory and its files, or give it back.
fn writable(dir: &Path, writable: bool) {
    use std::os::unix::fs::PermissionsExt;
    let (files, itself) = if writable {
        (0o644, 0o755)
    } else {
        (0o444, 0o555)
    };
    fs::set_permissions(dir, fs::Permissions::from_mode(0o755)).unwrap();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        fs::set_permissions(path, fs::Permissions::from_mode(files)).unwrap();
    }
    fs::set_permissions(dir, fs::Permissions::from_mode(itself)).unwrap();
}

fn vtopctl(one: &Path, two: &Path, more: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_vtopctl"))
        .args(["segment", "compare"])
        .args([one, two])
        .args(more)
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

struct Said {
    code: i32,
    text: String,
    json: serde_json::Value,
}

impl Said {
    /// From the result on.
    fn end(&self) -> &str {
        let at = self.text.find("Result: ").expect("a result");
        &self.text[at..]
    }
}

/// Compare in both forms, each with and without the permission to write.
/// Nothing may differ, and nothing may be changed.
fn compare(one: &Path, two: &Path) -> Said {
    let run = || {
        let before = [Before::of(one), Before::of(two)];
        let text = vtopctl(one, two, &[]);
        let json = vtopctl(one, two, &["--json"]);
        assert_eq!([Before::of(one), Before::of(two)], before, "it wrote");
        assert_eq!(text.status.code(), json.status.code());
        assert_eq!(String::from_utf8_lossy(&text.stderr), "");
        assert_eq!(String::from_utf8_lossy(&json.stderr), "");
        let said = Said {
            code: text.status.code().unwrap(),
            text: String::from_utf8(text.stdout).unwrap(),
            json: serde_json::from_slice(&json.stdout).unwrap(),
        };
        for output in [&said.text, &said.json.to_string()] {
            assert!(!output.contains("secret"), "{output}");
        }
        assert_eq!(said.json["exit_code"], said.code);
        assert_eq!(said.json["report_version"], 1);
        said
    };
    let said = run();
    writable(one, false);
    writable(two, false);
    let read_only = run();
    writable(one, true);
    writable(two, true);
    assert_eq!(said.code, read_only.code);
    assert_eq!(said.text, read_only.text);
    said
}

#[track_caller]
fn has(text: &str, wanted: &[&str]) {
    for wanted in wanted {
        assert!(text.contains(wanted), "no {wanted:?} in:\n{text}");
    }
}

#[test]
fn two_replicas_with_the_same_records() {
    let (one, two) = (replica(6, 0, 0, 6), replica(6, 0, 0, 5));
    let said = compare(one.path(), two.path());
    assert_eq!(said.code, 0, "{}", said.text);
    assert_eq!(said.json["outcome"], "same");
    has(
        said.end(),
        &[
            "Result: the same.",
            "Now: neither directory is needed for a record that the other lacks.",
            "Compare every other replica",
            "Nothing was changed",
        ],
    );
}

#[test]
fn one_side_has_everything_and_more() {
    let (rich, poor) = (replica(6, 0xB2, 2, 7), replica(6, 0, 0, 6));
    let said = compare(rich.path(), poor.path());
    assert_eq!(said.code, 7, "{}", said.text);
    assert_eq!(said.json["outcome"], "a_has_more");
    has(
        said.end(),
        &[
            "Result: A has every client's record of B, and 2 records that B does not have.",
            "Now: keep A, and do not rebuild it from B. B is not needed for a record that A lacks.",
            "If the node of B leads, the range has to go on with A",
        ],
    );
    has(
        &said.text,
        &[
            "below the mark of A: a client may have been told",
            "above the stored marks: not known whether a client was told",
        ],
    );
    let turned = compare(poor.path(), rich.path());
    assert_eq!(turned.json["outcome"], "b_has_more");
    has(
        turned.end(),
        &["Now: keep B, and do not rebuild it from A."],
    );
}

#[test]
fn each_side_has_records_that_the_other_lacks() {
    let (one, two) = (replica(6, 0xB2, 2, 6), replica(6, 0xB3, 3, 9));
    let said = compare(one.path(), two.path());
    assert_eq!(said.code, 7, "{}", said.text);
    assert_eq!(said.json["outcome"], "both_have_more");
    has(
        said.end(),
        &[
            "Result: each side has records that the other lacks: 2 in A, 3 in B.",
            "Now: keep both directories, and rebuild neither from the other",
            "No command brings the two together.",
        ],
    );
    let first = &said.json["differences"][0];
    assert_eq!(first["offset"], 6);
    assert_eq!(first["producer_id"], Uuid::from_u128(0xB2).to_string());
    assert_eq!(first["sequence"], 0);
    assert_eq!(first["key_bytes"], KEY.len());
    assert_eq!(first["below_mark_of"], serde_json::json!(["b"]));
    // Neither word is this command's to say of a record.
    for word in ["lost", "were acknowledged and"] {
        assert!(!said.text.contains(word), "{}", said.text);
    }
}

/// What a crash and a fault leave: a torn tail, whole records that were not
/// committed, a history marked as broken with a torn entry, and a kept
/// dispute. All of it is read and shown, none of it is mended.
#[test]
fn what_a_start_would_mend_is_shown_and_left() {
    let (one, two) = (replica(6, 0, 0, 6), replica(6, 0, 0, 6));
    let newest = |extension| one.path().join(format!("{}.{extension}", segment_stem(4)));
    let boundary = fs::read(newest("commit")).unwrap();
    let mut log = SegmentSet::open_in(&Env::real(), one.path())
        .unwrap()
        .unwrap();
    log.append_group_minting(&[record(SHARED, 6)], Durability::Fsync)
        .unwrap();
    drop(log);
    fs::write(newest("commit"), boundary).unwrap();
    append(newest("active"), b"VTOPREC2 torn");
    history(one.path())
        .record_kept_dispute(KeptDisputeRecord {
            fence_epoch: 19,
            from: 5,
            suffix_epoch: 18,
            caller_tail: 0,
        })
        .unwrap();
    append(one.path().join("fencing-epochs"), &[0, 0, 0]);
    fs::write(one.path().join("fencing-epochs.broken"), "a failed write").unwrap();

    let said = compare(one.path(), two.path());
    assert_eq!(said.code, 0, "{}", said.text);
    has(
        &said.text,
        &[
            "from offset 6 on, 1 record written and not committed",
            "13 bytes at the end of its newest file are no whole record",
            "marked as broken",
            "a failed write",
            "from offset 5 on it keeps records that the leader of epoch 19 did not have",
        ],
    );
    assert_eq!(said.json["a"]["not_committed"]["records"], 1);
}

/// Safety: a result that is not certain does not read like "the same", also if
/// all that was read is the same.
#[test]
fn what_could_not_be_read_is_not_the_same() {
    let whole = replica(10, 0, 0, 10);
    type Damage = fn(&Path);
    let damages: [(&str, Damage); 4] = [
        ("NOT READ: offsets 4 to 7", |dir| {
            fs::remove_file(dir.join(format!("{}.segment", segment_stem(4)))).unwrap();
        }),
        ("NOT READ: offset 3", |dir| {
            let path = dir.join(format!("{}.segment", segment_stem(0)));
            let mut bytes = fs::read(&path).unwrap();
            *bytes.last_mut().unwrap() ^= 0xFF;
            fs::write(path, bytes).unwrap();
        }),
        ("NOT READ: offset 10 and all after it", |dir| {
            fs::remove_file(dir.join(format!("{}.commit", segment_stem(8)))).unwrap();
        }),
        ("mark: COULD NOT BE READ", |dir| {
            fs::write(dir.join("committed-floor"), "damaged").unwrap();
        }),
    ];
    for (shown, damage) in damages {
        let damaged = replica(10, 0, 0, 10);
        damage(damaged.path());
        for (one, two) in [(&whole, &damaged), (&damaged, &whole)] {
            let said = compare(one.path(), two.path());
            assert_eq!(said.code, 3, "{}", said.text);
            assert_eq!(said.json["outcome"], "not_all_read");
            has(&said.text, &[shown]);
            has(
                said.end(),
                &[
                    "Result: NOT KNOWN.",
                    "does not show that the two are the same",
                    "Now: keep both directories as they are.",
                ],
            );
            assert!(!said.text.contains("Result: the same"));
            assert!(!said.text.contains("neither directory is needed"));
        }
    }
}

/// Records that both marks name and neither log has are not passed over.
#[test]
fn a_mark_above_both_logs_is_said() {
    let (one, two) = (replica(6, 0, 0, 9), replica(6, 0, 0, 6));
    let said = compare(one.path(), two.path());
    has(&said.text, &["ITS LOG ENDS BELOW ITS MARK: 3 records"]);
    has(
        said.end(),
        &["BOTH LOGS END BEFORE A STORED MARK", "6 to 8"],
    );
}

#[test]
fn a_log_that_starts_later_is_not_called_incomplete() {
    let (long, short) = (replica(10, 0, 0, 10), replica(10, 0, 0, 10));
    for entry in fs::read_dir(short.path()).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if name.starts_with(&segment_stem(0)) {
            fs::remove_file(path).unwrap();
        }
    }
    let said = compare(long.path(), short.path());
    assert_eq!(said.code, 0, "{}", said.text);
    has(&said.text, &["The log of B starts at offset 4"]);
    has(
        said.end(),
        &["A also has 4 records from before the start of the other log."],
    );
    assert!(!said.text.contains("missing on"), "{}", said.text);
}

/// The process that has the directory open is this test.
#[cfg(target_os = "linux")]
#[test]
fn a_directory_that_is_in_use_is_said() {
    let (one, two) = (replica(6, 0, 0, 6), replica(6, 0, 0, 6));
    let log = SegmentSet::open_in(&Env::real(), one.path()).unwrap();
    let out = vtopctl(one.path(), two.path(), &[]);
    drop(log);
    let text = String::from_utf8(out.stdout).unwrap();
    assert_eq!(out.status.code(), Some(3), "{text}");
    let process = format!(
        "IN USE: process {} has a file of it open",
        std::process::id()
    );
    has(&text, &[&process, "A is in use: stop its node"]);
}

#[test]
fn wrong_arguments_are_refused() {
    let one = replica(3, 0, 0, 3);
    let empty = tempfile::tempdir().unwrap();
    let link = empty.path().join("link");
    std::os::unix::fs::symlink(one.path(), &link).unwrap();
    for (two, why) in [
        (one.path(), "both arguments name"),
        (&link, "both arguments name"),
        (empty.path(), "no segment of a range could be read"),
        (&empty.path().join("nowhere"), "cannot be read"),
    ] {
        let out = vtopctl(one.path(), two, &[]);
        let said = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{said}");
        has(&said, &[why]);
        assert!(out.stdout.is_empty());
    }
}

#[test]
fn a_long_list_is_cut_and_goes_on() {
    let (one, two) = (replica(6, 0xB2, 3, 6), replica(6, 0xB3, 3, 6));
    let out = vtopctl(one.path(), two.path(), &["--limit", "3"]);
    let text = String::from_utf8(out.stdout).unwrap();
    has(&text, &["The list goes on with --from-offset 8."]);
    has(&text, &["3 in A, 3 in B"]);
    let more = ["--limit", "3", "--from-offset", "8"];
    let out = vtopctl(one.path(), two.path(), &more);
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(!text.contains("--from-offset"), "{text}");
    has(&text, &["A offset 8:", "B offset 8:"]);
}

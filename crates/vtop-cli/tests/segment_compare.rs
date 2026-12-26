//! `vtopctl segment compare`, the program itself, on directories of which one
//! may be the only copy of a record.
//!
//! Safety: it changes nothing in either directory, whatever is broken there;
//! its exit code and its last lines never call a result "the same" that is
//! not; and no key or value of a record is in its output.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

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
    let own = (0..own).map(|sequence| record(Uuid::from_u128(producer), sequence));
    let records: Vec<_> = (0..shared).map(|n| record(SHARED, n)).chain(own).collect();
    holding(0, &records, mark)
}

/// A replica with these records from offset `base` on.
fn holding(base: u64, records: &[LogRecord], mark: u64) -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = SegmentDescriptorV2 {
        segment_id: Uuid::new_v4(),
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        lineage: RangeLineage::root(Uuid::from_u128(0xC1)),
        base_offset: base,
        segment_generation: 0,
        creation_node_id: Uuid::from_u128(0xA1),
        creation_fencing_epoch: 1,
    };
    let config = SegmentConfigV2 {
        max_segment_records: 4,
        ..SegmentConfigV2::default()
    };
    let mut log = SegmentSet::create_v2_in(&Env::real(), dir.path(), descriptor, config).unwrap();
    for record in records {
        log.append_group_minting(std::slice::from_ref(record), Durability::Fsync)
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
    Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")))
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
    /// Safety: people delete a directory on the line with "Now:", and scripts on
    /// the exit code or on `keep`. The three never contradict each other.
    fn is_consistent(&self) {
        let now: Vec<_> = self.end().lines().skip(1).take(1).collect();
        assert!(now[0].starts_with("Now: "), "{}", self.text);
        let keep = self.keep();
        assert_eq!(self.code == 0, self.json["outcome"] == "same");
        assert!(self.code != 0 || keep.is_empty(), "{}", self.text);
        assert!(self.code != 3 || keep == ["A", "B"], "{}", self.text);
        for side in &keep {
            let kept = [
                format!("Keep {side}, unless"),
                format!("keep {side}, and"),
                "keep both directories".to_owned(),
            ];
            assert!(
                kept.iter().any(|kept| now[0].contains(kept)),
                "{}",
                self.text
            );
            let unneeded = [
                format!("{side} is not needed"),
                "neither directory is needed".to_owned(),
            ];
            for unneeded in &unneeded {
                assert!(!self.text.contains(unneeded), "{}", self.text);
            }
        }
    }

    fn keep(&self) -> Vec<String> {
        let keep = self.json["keep"].as_array().unwrap().iter();
        keep.map(|side| side.as_str().unwrap().to_uppercase())
            .collect()
    }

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
        said.is_consistent();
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
            "Result: from offset 0 on, A has every client's record of B, and 2 records that B does \
             not have.",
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
    append(newest("active"), b"VTOPREC2");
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
    // The record behind the commit may be in no other place.
    assert_eq!(said.code, 7, "{}", said.text);
    assert_eq!(said.json["outcome"], "same_where_compared");
    assert_eq!(said.keep(), ["A"]);
    has(
        said.end(),
        &[
            "Now: Keep A, unless nobody needs its 1 record from after its last commit, not \
             compared. Apart from that, A has nothing that B lacks.",
        ],
    );
    has(
        &said.text,
        &[
            "from offset 6 on, 1 record written and not committed",
            "8 bytes at the end of its newest file are no whole record",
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
    let damages: [(&str, Damage); 5] = [
        // The end of the log: nobody knows what the newest file held.
        ("NOT READ: offset 8 and all after it", |dir| {
            fs::remove_file(dir.join(format!("{}.active", segment_stem(8)))).unwrap();
        }),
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
            assert_eq!(said.keep(), ["A", "B"]);
        }
    }
}

/// Safety: a directory can have two files for the same offsets, for example a
/// copy that was made while the node ran. The one that is not read can have the
/// only copy of a record.
#[test]
fn two_files_for_the_same_offsets_are_not_the_same() {
    let whole = replica(3, 0, 0, 3);
    // Records of another producer in a sealed file, and beside it the unsealed
    // file of `whole`.
    let twice = replica(0, 0xB2, 5, 3);
    for extension in ["active", "commit", "producers"] {
        let path = twice
            .path()
            .join(format!("{}.{extension}", segment_stem(4)));
        fs::remove_file(path).unwrap();
    }
    for extension in ["active", "commit"] {
        let name = format!("{}.{extension}", segment_stem(0));
        fs::copy(whole.path().join(&name), twice.path().join(&name)).unwrap();
    }
    let sealed = format!("{}.segment holds up to 3", segment_stem(0));
    let is_named = |shown: &str| {
        for (one, two) in [(&whole, &twice), (&twice, &whole)] {
            let said = compare(one.path(), two.path());
            assert_eq!(said.code, 3, "{}", said.text);
            assert_eq!(said.json["outcome"], "not_all_read");
            assert_eq!(said.keep(), ["A", "B"]);
            has(&said.text, &["holds offsets from 0 on again", shown]);
            has(said.end(), &["Now: keep both directories as they are."]);
        }
    };
    is_named(&sealed);

    // A damaged manifest says that the sealed file has no record.
    let path = format!("{}.manifest.json", segment_stem(0));
    let path = twice.path().join(path);
    let text = fs::read_to_string(&path).unwrap();
    let damaged = text.replace("\"next_offset\":4,", "\"next_offset\":0,");
    assert_ne!(damaged, text);
    fs::write(&path, damaged).unwrap();
    is_named("its manifest could not be used");
}

/// The side that goes on is the one to keep, in either order. The other one has
/// nothing of its own.
#[test]
fn a_log_that_ends_earlier_is_not_the_same() {
    let (long, short) = (replica(8, 0, 0, 6), replica(6, 0, 0, 6));
    for (one, two, more, less) in [(&long, &short, "A", "B"), (&short, &long, "B", "A")] {
        let said = compare(one.path(), two.path());
        assert_eq!(said.code, 7, "{}", said.text);
        assert_eq!(said.keep(), [more]);
        let now = format!(
            "Now: keep {more}, and do not rebuild it from {less}. {less} is not needed for a \
             record that {more} lacks."
        );
        let ends = format!("{less} is the same up to offset 6 and ends there");
        has(said.end(), &[&now, &ends]);
    }
}

/// Safety: retention can have left nothing that both have. That is no result
/// about their records.
#[test]
fn logs_without_a_common_offset_keep_both() {
    let of = |offsets: std::ops::Range<u64>| {
        let records: Vec<_> = offsets.clone().map(of_its_own_producer).collect();
        holding(offsets.start, &records, offsets.end)
    };
    let early = of(0..6);
    for (late, shown) in [
        (of(9..12), "offsets 9 to 11. Neither has offsets 6 to 8."),
        (of(6..6), "no record and starts at offset 6."),
    ] {
        let said = compare(early.path(), late.path());
        assert_eq!(said.code, 7, "{}", said.text);
        assert_eq!(said.json["outcome"], "no_offset_in_common");
        assert_eq!(said.keep(), ["A", "B"]);
        let result = format!(
            "Result: NOTHING WAS COMPARED, because the logs have no offset in common. A holds \
             offsets 0 to 5, and B holds {shown}"
        );
        has(said.end(), &[&result]);
        let turned = compare(late.path(), early.path());
        assert_eq!(turned.json["outcome"], "no_offset_in_common");
        assert_eq!(turned.keep(), ["A", "B"]);
    }
}

/// Safety: acknowledged records that neither log has are not passed over, and
/// nothing is to be deleted before somebody has looked for them.
#[test]
fn a_mark_above_both_logs_keeps_both() {
    let marked = replica(6, 0, 0, 9);
    // The same, and one that ends earlier still.
    for other in [replica(6, 0, 0, 6), replica(5, 0, 0, 5)] {
        for (one, two) in [(&marked, &other), (&other, &marked)] {
            let said = compare(one.path(), two.path());
            assert_eq!(said.code, 7, "{}", said.text);
            assert_eq!(said.keep(), ["A", "B"]);
            has(&said.text, &["ITS LOG ENDS BELOW ITS MARK: 3 records"]);
            has(
                said.end(),
                &[
                    "Now: keep both directories. BOTH LOGS END BEFORE A STORED MARK",
                    "acknowledged up to offset 9, and neither log has offsets 6 to 8.",
                ],
            );
            let neither = serde_json::json!({"from": 6, "to": 9});
            assert_eq!(said.json["acknowledged_in_neither"], neither);
        }
    }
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
    for (one, two, older, later) in [(&long, &short, "A", "B"), (&short, &long, "B", "A")] {
        let said = compare(one.path(), two.path());
        assert_eq!(said.code, 7, "{}", said.text);
        assert_eq!(said.json["outcome"], "same_where_compared");
        assert_eq!(said.keep(), [older]);
        has(
            &said.text,
            &[&format!("The log of {later} starts at offset 4")],
        );
        let now = format!(
            "Now: Keep {older}, unless nobody needs its 4 records from before offset 4, where the \
             log of {later} starts. From offset 4 on, {older} has nothing that {later} lacks. \
             {later} is not needed for a record that {older} lacks."
        );
        has(said.end(), &[&now]);
    }
}

/// Safety: the other side has the record, but only where its retention deletes
/// next. Neither directory is called unneeded.
#[test]
fn a_record_that_the_other_side_will_lose_first_keeps_both() {
    let of = |offsets: std::ops::Range<u64>| offsets.map(of_its_own_producer);
    let short: Vec<_> = of(4..8).chain(of(2..3)).collect();
    let long: Vec<_> = of(0..8).collect();
    let (short, long) = (holding(4, &short, 9), holding(0, &long, 8));
    for (one, two, later, older) in [(&short, &long, "A", "B"), (&long, &short, "B", "A")] {
        let said = compare(one.path(), two.path());
        assert_eq!(said.code, 7, "{}", said.text);
        assert_eq!(said.json["outcome"], "same_records_at_other_offsets");
        assert_eq!(said.keep(), ["A", "B"]);
        let keep = [
            format!(
                "Keep {later}, unless nobody needs its 1 record that {older} has only from before \
                 offset 4, where retention deletes first. Apart from that, {later} has nothing \
                 that {older} lacks."
            ),
            format!("Keep {older}, unless nobody needs its 4 records from before offset 4"),
        ];
        has(said.end(), &[&keep[0], &keep[1]]);
    }
}

/// Safety: every result names acknowledged records that neither log has, and no
/// line of it says to rebuild or to delete.
#[test]
fn a_mark_above_both_logs_is_in_every_result() {
    let marked = replica(6, 0xB2, 2, 11);
    let of =
        |numbers: &[u64]| -> Vec<_> { numbers.iter().map(|n| of_its_own_producer(*n)).collect() };
    let in_order = |mark| holding(0, &of(&[0, 1, 2, 3, 4, 5, 6, 7]), mark);
    let unreadable = replica(6, 0xB2, 2, 8);
    fs::write(unreadable.path().join("fencing-epochs"), "something else").unwrap();
    for (one, two, outcome) in [
        (&marked, &replica(6, 0xB2, 2, 8), "same_where_compared"),
        (&marked, &replica(6, 0xB3, 2, 8), "both_have_more"),
        (&marked, &replica(6, 0, 0, 6), "a_has_more"),
        (&marked, &unreadable, "not_all_read"),
        (
            &in_order(11),
            &holding(0, &of(&[0, 1, 2, 3, 4, 5, 7, 6]), 8),
            "same_records_at_other_offsets",
        ),
        (
            &holding(0, &of(&[0, 1]), 2),
            &holding(5, &of(&[5, 6, 7]), 11),
            "no_offset_in_common",
        ),
    ] {
        let said = compare(one.path(), two.path());
        assert_eq!(said.json["outcome"], outcome, "{}", said.text);
        assert_eq!(said.keep(), ["A", "B"], "{outcome}");
        assert_eq!(said.end().matches("BOTH LOGS END BEFORE").count(), 1);
        has(
            said.end(),
            &["neither log has offsets 8 to 10. Look for them in"],
        );
        for wrong in [
            "rebuild it from the leader",
            "and rebuild A from it",
            "and rebuild B from it",
        ] {
            assert!(!said.end().contains(wrong), "{}", said.text);
        }
    }
}

/// Safety: a part that could not be read can hold them, so nobody is sent to
/// look only elsewhere.
#[test]
fn what_an_unread_end_can_hold_is_not_called_missing() {
    let marked = replica(6, 0xB2, 2, 11);
    let unread = replica(10, 0, 0, 10);
    fs::remove_file(unread.path().join(format!("{}.active", segment_stem(8)))).unwrap();
    for (one, two, side) in [(&marked, &unread, "B"), (&unread, &marked, "A")] {
        let said = compare(one.path(), two.path());
        assert_eq!(said.code, 3, "{}", said.text);
        let may_be = format!(
            "The records at offsets 8 to 10 may be in the part of {side} that could not be read."
        );
        has(said.end(), &[&may_be]);
        assert!(!said.text.contains("neither log has"), "{}", said.text);
        assert!(said.json["acknowledged_in_neither"].is_null());
    }
}

/// Of a producer that sent only this one, so that a log can start at any.
fn of_its_own_producer(n: u64) -> LogRecord {
    record(Uuid::from_u128(0xD000 + u128::from(n)), 0)
}

/// The known limit: a log that holds one record twice, the first where the other
/// log has it too. No append does that, so the log is put together from the
/// files of two.
///
/// Safety: the second is listed as missing although the other side has the
/// record. That may only ever keep a directory: the side that has it is not
/// called unneeded, and a record that is really missing is listed as ever.
#[test]
fn a_record_that_a_log_holds_twice_keeps_its_directory() {
    let records: Vec<_> = (0..9).map(of_its_own_producer).collect();
    let twice = holding(0, &records, 9);
    let end = holding(8, &records[2..3], 9);
    let newest = segment_stem(8);
    for (dir, delete) in [(&twice, true), (&end, false)] {
        for entry in fs::read_dir(dir.path()).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap();
            if !name.starts_with(&newest) {
                continue;
            }
            if delete {
                fs::remove_file(&path).unwrap();
            } else {
                fs::copy(&path, twice.path().join(name)).unwrap();
            }
        }
    }
    let missing = |said: &Said| -> Vec<serde_json::Value> {
        let listed = said.json["differences"].as_array().unwrap().iter();
        listed
            .map(|record| {
                assert_eq!(record["found"], "only_here");
                serde_json::json!([record["side"], record["offset"], record["producer_id"]])
            })
            .collect()
    };
    let listed = |side: &str, record: &LogRecord| {
        serde_json::json!([side.to_lowercase(), 8, record.producer_id.to_string()])
    };

    let once = holding(0, &records[..8], 8);
    for (one, two, more, less) in [(&twice, &once, "A", "B"), (&once, &twice, "B", "A")] {
        let said = compare(one.path(), two.path());
        assert_eq!(said.code, 7, "{}", said.text);
        assert_eq!(missing(&said), [listed(more, &records[2])]);
        assert_eq!(said.keep(), [more]);
        has(said.end(), &[&format!("{less} is not needed for a record")]);
    }

    // The other log has one of its own as well.
    let own = holding(0, &records, 9);
    for (one, two, sides) in [(&twice, &own, ["A", "B"]), (&own, &twice, ["B", "A"])] {
        let said = compare(one.path(), two.path());
        assert_eq!(said.code, 7, "{}", said.text);
        let mut wanted = [listed(sides[0], &records[2]), listed(sides[1], &records[8])];
        wanted.sort_by_key(ToString::to_string);
        assert_eq!(missing(&said), wanted);
        assert_eq!(said.keep(), ["A", "B"]);
    }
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

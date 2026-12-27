//! Two files with one path, one inode number and the same first page: the rows
//! of one do not archive a range of the other.
//!
//! The rows are made from the bytes of the files, so that each records what the
//! engine would have: the first page, the page below the end and the digest.

use super::ledger_scan::audit_with;
use super::scan_tests::{self, Numbers};
use super::*;
use vtop_core::checksum::PrefixChain;
use vtop_core::types::TelemetryFormat;
use BatchState::{ReplayRequired, SourceCommitted as Committed, Superseded, Verified};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    File,
    Spool,
}

const KINDS: [Kind; 2] = [Kind::File, Kind::Spool];

/// More than a page that is the same in both files.
const HEAD: usize = 5_000;

/// A file with that beginning, and `len` bytes of `fill` after it.
fn content(fill: u8, len: usize) -> Vec<u8> {
    let mut bytes = vec![b'h'; HEAD];
    bytes.resize(HEAD + len, fill);
    bytes
}

/// The rows of one ledger, each created after the one before, and when the file
/// that is read now was made, if its filesystem says so.
#[derive(Default)]
struct Ledger(Vec<BatchRecord>, Option<u32>);

impl Ledger {
    /// What comes next is read from a file that was made at `at`.
    fn made(&mut self, at: Option<u32>) -> &mut Self {
        self.1 = at;
        self
    }

    /// No row has a digest of all bytes below its end.
    fn without_digests(&mut self) {
        for row in &mut self.0 {
            row.progress_end = row.progress_end.clone().with_prefix_digest(None);
        }
    }

    /// A batch of `from..to` of a file that held `bytes` at the read. A read
    /// `again` has no digest, if it does not begin at byte 0.
    fn read(
        &mut self,
        kind: Kind,
        bytes: &[u8],
        (from, to): (usize, usize),
        state: BatchState,
        again: bool,
    ) -> &mut Self {
        let page = ContentFingerprint::of(bytes);
        let marker = |end: usize| match kind {
            Kind::File => ProgressMarker::File {
                path: "/a.log".into(),
                inode: Some(7),
                start_byte: from as u64,
                end_byte: end as u64,
                file_size: bytes.len() as u64,
                mtime: String::new(),
                content_fingerprint: page.clone(),
                tail_fingerprint: ContentFingerprint::of_tail(&bytes[..end]),
                ctime: None,
                prefix_digest: (end == to && !(again && from > 0)).then(|| {
                    let mut chain = PrefixChain::new();
                    chain.update(&bytes[..end]);
                    chain.digest()
                }),
                born: None,
            },
            Kind::Spool => ProgressMarker::SyslogSpool {
                spool_id: "a".into(),
                path: "/a.log".into(),
                inode: Some(7),
                start_byte: from as u64,
                end_byte: end as u64,
                received_time_start: None,
                received_time_end: None,
                file_size: Some(bytes.len() as u64),
                content_fingerprint: page.clone(),
                born: None,
            },
        };
        // As the engine records it: in the marker of the end.
        let born = self.1.map(|at| format!("2026-01-01T00:00:{at:02}+00:00"));
        let (start, end) = (marker(from), marker(to).with_born(born));
        let nth = self.0.len();
        let created = chrono::DateTime::from_timestamp(1_700_000_000 + nth as i64, 0);
        let created = created.unwrap().to_rfc3339();
        self.0.push(BatchRecord {
            batch_id: format!("b{nth}"),
            tenant: "t".into(),
            source_type: start.source_type(),
            source_name: "/a.log".into(),
            format: TelemetryFormat::Raw,
            state,
            progress_start: start,
            progress_end: end,
            resume: None,
            object_uri: None,
            manifest_uri: None,
            object_sha256: None,
            manifest_sha256: None,
            manifest_version_id: None,
            object_size_bytes: None,
            verification_class: None,
            sealed_at: None,
            record_count: None,
            error_message: None,
            owner: None,
            lease_expires_at: None,
            created_at: created.clone(),
            updated_at: created,
        });
        self
    }

    fn report(&self) -> AuditReport {
        AuditReport {
            ledger_rows: self.0.len(),
            digest_rows: 0,
            digest_files: 0,
            units: audit(self.0.clone()),
            storage: None,
            storage_incomplete: None,
            orphans: OrphanReport::default(),
            allow_undecided: false,
        }
    }
}

/// The range of the old file failed, and that file is gone. The new one is
/// longer and is archived from its start, over the same bytes.
#[test]
fn a_new_file_with_the_same_first_page_does_not_cover_a_lost_range() {
    for kind in KINDS {
        for lost in [ReplayRequired, Superseded] {
            let (old, new) = (content(b'o', 4_000), content(b'n', 5_000));
            let mut ledger = Ledger::default();
            ledger
                .read(kind, &old, (0, HEAD), Committed, false)
                .read(kind, &old, (HEAD, old.len()), lost, false)
                .read(kind, &new, (0, new.len()), Committed, false);
            let report = ledger.report();
            assert!(!report.passed(), "{kind:?}, {lost:?}: {:#?}", report.units);
        }
    }
}

/// The two agree in the page below the same end too, and the digests say that
/// they are two files.
#[test]
fn a_new_file_with_both_pages_does_not_cover_a_lost_range() {
    let old = content(b'o', 9_000);
    let mut new = old.clone();
    new[HEAD..HEAD + 4_000].fill(b'n');
    let end = old.len();
    let mut ledger = Ledger::default();
    ledger
        .read(Kind::File, &old, (0, HEAD), Committed, false)
        .read(Kind::File, &old, (HEAD, end), ReplayRequired, false)
        .read(Kind::File, &new, (0, HEAD), Committed, false)
        .read(Kind::File, &new, (HEAD, end), Committed, false);
    let rows = &ledger.0;
    let tails = [1, 3].map(|n| rows[n].progress_end.tail_fingerprint());
    assert_eq!(tails[0], tails[1], "the control");
    let digests = [1, 3].map(|n| rows[n].progress_end.prefix_digest());
    assert_ne!(digests[0], digests[1], "the control");
    let report = ledger.report();
    assert!(!report.passed(), "{:#?}", report.units);
}

/// The other way round: what is lost is a range of the new file, and the rows
/// of the old one lie over it.
#[test]
fn an_old_file_does_not_cover_a_lost_range_of_the_new_one() {
    for kind in KINDS {
        let (old, new) = (content(b'o', 5_000), content(b'n', 6_000));
        let mut ledger = Ledger::default();
        ledger
            .read(kind, &old, (0, old.len()), Committed, false)
            .read(kind, &new, (0, HEAD + 4_000), Superseded, false);
        let report = ledger.report();
        assert!(!report.passed(), "{kind:?}: {:#?}", report.units);
    }
}

/// The first pages differ, so the audit knows that there are two files. Nothing
/// can read the end of the first one again: it is not pending.
#[test]
fn a_failed_range_at_the_end_of_an_earlier_file_is_lost() {
    for kind in KINDS {
        let old = content(b'o', 4_000);
        let new = vec![b'n'; 12_000];
        let mut ledger = Ledger::default();
        ledger
            .read(kind, &old, (0, HEAD), Committed, false)
            .read(kind, &old, (HEAD, old.len()), ReplayRequired, false)
            .read(kind, &new, (0, new.len()), Committed, false);
        let report = ledger.report();
        assert_eq!(report.units.len(), 2, "{kind:?}: the control");
        assert!(!report.passed(), "{kind:?}: {:#?}", report.units);
    }
}

/// What an ordinary outage leaves: the ranges failed, and the same file was read
/// on from the lowest of them. Cut as at first or in other parts, with and
/// without a digest in the later rows, this passes.
#[test]
fn a_range_that_was_read_again_from_the_same_file_is_covered() {
    for kind in KINDS {
        for again in [false, true] {
            for cut_as_at_first in [true, false] {
                let bytes = content(b'o', 9_000);
                let (middle, end) = (HEAD + 4_000, bytes.len());
                let mut ledger = Ledger::default();
                ledger
                    .read(kind, &bytes, (0, HEAD), Committed, false)
                    .read(kind, &bytes, (HEAD, middle), Superseded, false)
                    .read(kind, &bytes, (middle, end - 9), Superseded, false);
                if cut_as_at_first {
                    ledger.read(kind, &bytes, (HEAD, middle), Committed, again);
                    ledger.read(kind, &bytes, (middle, end - 9), Committed, again);
                } else {
                    ledger.read(kind, &bytes, (HEAD, end), Committed, again);
                }
                let report = ledger.report();
                let case = format!("{kind:?}, again {again}, as at first {cut_as_at_first}");
                assert!(report.passed(), "{case}: {:#?}", report.units);
            }
        }
    }
}

/// Only [`Ledger::report`]'s undecided ranges, with the batches they name.
fn undecided(report: &AuditReport) -> Vec<(u64, u64, Vec<String>)> {
    let ranges = report.units.iter().flat_map(|unit| unit.undecided.clone());
    ranges
        .map(|range| (range.start, range.end, range.failed_batches))
        .collect()
}

/// A lost range under a new file, as in the first test, in every output.
fn one_undecided(kind: Kind) -> AuditReport {
    let (old, new) = (content(b'o', 4_000), content(b'n', 5_000));
    let mut ledger = Ledger::default();
    ledger
        .read(kind, &old, (0, HEAD), Committed, false)
        .read(kind, &old, (HEAD, old.len()), ReplayRequired, false)
        .read(kind, &new, (0, new.len()), Committed, false);
    ledger.report()
}

#[test]
fn an_undecided_range_is_listed_and_fails_the_audit_unless_it_is_allowed() {
    for (kind, name) in [(Kind::File, "file"), (Kind::Spool, "syslog_spool")] {
        let mut report = one_undecided(kind);
        let lost = (HEAD as u64, HEAD as u64 + 4_000, vec!["b1".to_owned()]);
        assert_eq!(undecided(&report), [lost], "{kind:?}");
        assert!(
            !report.units[0].has_findings(),
            "it is not known to be lost"
        );
        let listed = "     undecided [5000, 9000): failed (b1); later rows cover it, but the \
                      ledger cannot show that they are of the same file";
        let gauge = format!("vtop_coverage_audit_undecided_ranges{{source_type=\"{name}\"}} 1\n");
        for (allowed, verdict) in [
            (false, "coverage audit UNDECIDED"),
            (true, "coverage audit PASSED, 1 range undecided"),
        ] {
            report.allow_undecided = allowed;
            assert_eq!(report.passed(), allowed);
            assert!(report.settles_the_metrics());
            let lines = report.lines();
            assert!(lines.iter().any(|line| line == listed), "{lines:#?}");
            assert!(lines[1].starts_with("part "), "{lines:#?}");
            assert_eq!(lines.last().unwrap(), verdict);
            let metrics = report.prometheus_text(1);
            assert!(metrics.contains(&gauge), "{metrics}");
            let passed = format!("vtop_coverage_audit_passed {}\n", u8::from(allowed));
            assert!(metrics.contains(&passed), "{metrics}");
        }
        report.units.push(report.units[0].clone());
        assert_eq!(
            report.verdict(),
            "coverage audit PASSED, 2 ranges undecided"
        );
        let json = serde_json::to_value(&report).unwrap();
        assert_eq!(json["units"][0]["undecided"][0]["start"], 5_000, "{json}");
        assert!(json.get("allow_undecided").is_none(), "{json}");

        // A loss beside it is what the last line says, and no flag allows it.
        report.units[0].failed_holes = report.units[0].undecided.clone();
        assert!(!report.passed());
        assert_eq!(report.verdict(), "coverage audit FAILED");
    }
    let mut decided = Ledger::default();
    decided.read(Kind::File, &content(b'o', 9), (0, 9), Committed, false);
    let report = decided.report();
    assert_eq!(report.verdict(), "coverage audit PASSED");
    let json = serde_json::to_value(&report).unwrap();
    assert!(json["units"][0].get("undecided").is_none(), "{json}");
}

/// Read again from byte 0, in the parts in which it was read at first or in
/// others. Each proof alone is enough.
#[test]
fn a_range_from_byte_0_is_covered_by_what_proves_the_same_bytes() {
    let bytes = content(b'o', 200_000);
    let small = content(b'o', 0)[..3_000].to_vec();
    // The digest of all bytes below the same end.
    let mut same_end = Ledger::default();
    same_end
        .read(Kind::File, &bytes, (0, 90_000), Superseded, false)
        .read(Kind::File, &bytes, (90_000, 95_000), Superseded, false)
        .read(Kind::File, &bytes, (0, 95_000), Committed, false);
    // The digest of the whole blocks: the ends differ, in one block.
    let mut same_block = Ledger::default();
    same_block
        .read(Kind::File, &bytes, (0, 65_536), Superseded, false)
        .read(Kind::File, &bytes, (65_536, 90_000), Committed, false)
        .read(Kind::File, &bytes, (0, 91_000), Committed, false);
    // Two rows that have nothing to compare, and a third that has with each.
    let mut through_a_third = Ledger::default();
    through_a_third
        .read(Kind::File, &bytes, (0, 20_000), Superseded, false)
        .read(Kind::File, &bytes, (0, 20_000), Superseded, false)
        .read(Kind::File, &bytes, (20_000, 40_000), Superseded, false)
        .read(Kind::File, &bytes, (0, 40_000), Committed, false);
    let mut cases = vec![
        ("the same end", same_end),
        ("the same blocks", same_block),
        ("through a third", through_a_third),
    ];
    // The first page, and the same object, are all that a spool has.
    for kind in KINDS {
        let mut page = Ledger::default();
        page.read(kind, &small, (0, 2_000), Superseded, false).read(
            kind,
            &small,
            (0, 3_000),
            Committed,
            false,
        );
        cases.push(("the first page", page));
        let mut object = Ledger::default();
        object
            .read(kind, &bytes, (0, 20_000), Superseded, false)
            .read(kind, &bytes, (0, 20_000), Committed, false);
        for row in &mut object.0 {
            row.progress_end = row.progress_end.clone().with_prefix_digest(None);
            row.object_sha256 = Some("ab".repeat(32));
        }
        cases.push(("the same object", object));
    }
    for (case, ledger) in cases {
        let report = ledger.report();
        assert!(report.passed(), "{case}: {:#?}", report.units);
    }
}

/// A byte below a failed range was changed before the range was read again. The
/// bytes of the range are archived, in the object of the same digest. What failed
/// below it is not.
#[test]
fn a_range_in_the_same_object_is_archived_though_the_file_changed_below_it() {
    let old = content(b'o', 10_000);
    let mut new = old.clone();
    new[HEAD] = b'n';
    let middle = HEAD + 5_000;
    for same_object in [true, false] {
        let mut ledger = Ledger::default();
        ledger
            .made(Some(1))
            .read(Kind::File, &old, (0, middle), Superseded, false)
            .read(Kind::File, &old, (middle, old.len()), Superseded, false)
            .read(Kind::File, &new, (0, middle), Committed, false)
            .read(Kind::File, &new, (middle, new.len()), Committed, false);
        for (row, digest) in ledger.0.iter_mut().zip(["aa", "bb", "cc", "bb"]) {
            row.object_sha256 = same_object.then(|| digest.repeat(32));
        }
        let report = ledger.report();
        let lost = report.units.iter().flat_map(|unit| &unit.failed_holes);
        let lost: Vec<_> = lost.map(|hole| (hole.start, hole.end)).collect();
        let to = if same_object { middle } else { old.len() };
        assert_eq!(lost, [(0, to as u64)], "{same_object}: {:#?}", report.units);
        assert!(undecided(&report).is_empty(), "{same_object}");
    }
}

/// The holes of `report`, each with what is said of it.
fn holes(report: &AuditReport) -> Vec<(u64, u64, Option<HoleReason>)> {
    let holes = report.units.iter().flat_map(|unit| &unit.failed_holes);
    holes.map(|h| (h.start, h.end, h.reason)).collect()
}

/// A failed range over which later rows have other bytes is a hole, and the audit
/// says that the file was written again: in the text, and in the JSON report, so
/// that a script can tell it from a range that nothing covers. Whether bytes below
/// the range were changed too is said if an archived batch ends at its start.
/// `--allow-undecided` does not cover it.
#[test]
fn a_range_of_a_file_that_was_written_again_is_a_hole_with_a_reason_of_its_own() {
    use HoleReason::{WrittenAgain, WrittenAgainBelow};
    let old = content(b'o', 10_000);
    let (middle, end) = (HEAD + 5_000, old.len());
    // The first byte that is another one now.
    for (changed, reason, sentence) in [
        (
            HEAD,
            WrittenAgainBelow,
            "Bytes below the range were changed, and bytes of the range may be missing as well",
        ),
        (
            middle,
            WrittenAgain,
            "Bytes of the range may be missing, or only bytes below it were changed",
        ),
    ] {
        let mut new = old.clone();
        new[changed] = b'n';
        for lost in [ReplayRequired, Superseded] {
            for cut_as_at_first in [true, false] {
                let at = format!("{reason:?}, {lost:?}, as at first: {cut_as_at_first}");
                let mut ledger = Ledger::default();
                ledger
                    .made(Some(1))
                    .read(Kind::File, &old, (0, middle), Committed, false)
                    .read(Kind::File, &old, (middle, end), lost, false)
                    .read(Kind::File, &new, (0, middle), Committed, false);
                if cut_as_at_first {
                    ledger.read(Kind::File, &new, (middle, end), Committed, false);
                } else {
                    ledger
                        .read(Kind::File, &new, (middle, middle + 9), Committed, false)
                        .read(Kind::File, &new, (middle + 9, end), Committed, false);
                }
                let mut report = ledger.report();
                let range = (middle as u64, end as u64);
                let units = &report.units;
                let hole = (range.0, range.1, Some(reason));
                assert_eq!(holes(&report), [hole], "{at}: {units:#?}");
                assert!(undecided(&report).is_empty(), "{at}: {units:#?}");
                report.allow_undecided = true;
                assert_eq!(report.verdict(), "coverage audit FAILED", "{at}");
                let line = format!(
                    "     hole [{}, {}): failed (b1), and what later rows have there is not \
                     shown to be the same: the file was written again after the range was first \
                     read, or replaced by one with the same inode number. {sentence} (runbook \
                     VtopSourceReplayRefused)",
                    range.0, range.1
                );
                let lines = report.lines();
                assert!(lines.contains(&line), "{at}: {lines:#?}");
                let json = serde_json::to_value(&report).unwrap();
                let listed = json["units"].as_array().unwrap().iter();
                let mut listed = listed.flat_map(|unit| unit["failed_holes"].as_array().unwrap());
                let name = serde_json::to_value(reason).unwrap();
                assert!(["written_again", "written_again_below"].contains(&name.as_str().unwrap()));
                assert_eq!(listed.next().unwrap()["reason"], name, "{at}: {json}");
            }
        }
    }
}

/// Two attempts at a range failed, and the file had other bytes at the second. Then
/// it was put back and archived: a row with the digest that the first attempt
/// recorded of all bytes below the end has its range, though it is read as another
/// content. Not with another digest, and not if it begins above the range.
#[test]
fn a_range_of_a_file_that_was_put_back_is_archived_by_its_digest() {
    let first = content(b'o', 10_000);
    let (mut second, mut third) = (first.clone(), first.clone());
    second[HEAD] = b'n';
    third[HEAD] = b'm';
    let end = first.len();
    for born in [None, Some(1)] {
        for (then, from, is_archived) in [(&first, 0, true), (&third, 0, false), (&first, 9, false)]
        {
            let at = format!("made: {born:?}, from {from}, the first bytes: {is_archived}");
            let mut ledger = Ledger::default();
            ledger
                .made(born)
                .read(Kind::File, &first, (0, end), ReplayRequired, false)
                .read(Kind::File, &second, (0, end), ReplayRequired, false)
                .read(Kind::File, then, (from, end), Committed, false);
            let report = ledger.report();
            let units = &report.units;
            let ids = units.iter().flat_map(|unit| &unit.failed_holes);
            let ids = ids.flat_map(|hole| hole.failed_batches.clone());
            let wanted: &[&str] = if is_archived { &["b1"] } else { &["b0", "b1"] };
            assert_eq!(ids.collect::<Vec<_>>(), wanted, "{at}: {units:#?}");
            assert!(undecided(&report).is_empty(), "{at}: {units:#?}");
        }
    }
}

/// Such a row is archived itself, and shows nothing of another failed row that has
/// its range: that one read more, and can have read other bytes.
#[test]
fn what_archives_one_failed_row_does_not_stand_for_a_longer_one() {
    let first = content(b'o', 10_000);
    let (mut second, end) = (first.clone(), first.len());
    second[HEAD] = b'n';
    let mut other = first.clone();
    // Above the first page, so that no row says that the two are of two files.
    other[HEAD + 1] = b'x';
    for same_object in [false, true] {
        let mut ledger = Ledger::default();
        ledger
            .made(Some(1))
            .read(Kind::File, &other, (0, end), ReplayRequired, false)
            .read(Kind::File, &first, (0, HEAD + 5_000), ReplayRequired, false)
            .read(Kind::File, &second, (0, HEAD + 5_000), Committed, false)
            .read(Kind::File, &first, (0, HEAD + 5_000), Committed, false);
        if same_object {
            for row in [1, 3] {
                ledger.0[row].object_sha256 = Some("aa".repeat(32));
            }
        }
        let report = ledger.report();
        let units = &report.units;
        let named = units.iter().flat_map(|unit| {
            let of_unit = unit.failed_holes.iter().chain(&unit.undecided);
            of_unit.map(|hole| (hole.start, hole.end, hole.failed_batches.clone()))
        });
        let wanted = (0, end as u64, vec!["b0".to_owned()]);
        assert_eq!(named.collect::<Vec<_>>(), [wanted], "{units:#?}");
    }
}

/// Lines above a range that was left behind are committed. It is no stretch that no
/// row explains, though the row that archived it is of another content, and neither
/// is the part of a longer one's place that it takes.
#[test]
fn what_another_content_archived_is_not_unexplained() {
    let old = content(b'o', 10_000);
    let (mut new, end, middle) = (old.clone(), old.len(), HEAD + 5_000);
    new[HEAD - 1] = b'n';
    for put_back in [false, true] {
        let mut ledger = Ledger::default();
        ledger
            .made(Some(1))
            .read(Kind::File, &old, (0, HEAD), Committed, false)
            .read(Kind::File, &old, (HEAD, middle), Superseded, false)
            .read(Kind::File, &old, (middle, end), Committed, false)
            .read(Kind::File, &new, (0, HEAD), Committed, false)
            .read(Kind::File, &new, (HEAD, middle), Committed, false)
            .read(Kind::File, &new, (middle, end), Committed, false);
        if put_back {
            ledger.read(Kind::File, &old, (0, middle), Committed, false);
        } else {
            for row in [1, 4] {
                ledger.0[row].object_sha256 = Some("aa".repeat(32));
            }
        }
        let report = ledger.report();
        assert!(report.passed(), "{put_back}: {:#?}", report.units);
        assert!(undecided(&report).is_empty(), "{put_back}");
        // A row that nothing archived is named there.
        ledger.0[1].object_sha256 = None;
        ledger.0.truncate(6);
        let report = ledger.report();
        assert!(!report.passed(), "{put_back}: the control");
    }
}

/// The first row of a content says where its reads begin, also if another content
/// archived its range. What is archived is not unproven either.
#[test]
fn a_content_begins_with_its_first_row_wherever_that_is_archived() {
    let old = content(b'o', 10_000);
    let (mut new, end, middle) = (old.clone(), old.len(), HEAD + 5_000);
    new[HEAD - 1] = b'n';
    let below = vec![(0, HEAD as u64)];
    // Where the failed row begins, whether it is the first, and what is unproven.
    for (from, is_first, wanted) in [
        (0, true, vec![]),
        (HEAD, true, below.clone()),
        (HEAD, false, below),
    ] {
        let mut ledger = Ledger::default();
        ledger
            .made(Some(1))
            .read(Kind::File, &old, (0, middle), Committed, false)
            .read(Kind::File, &old, (middle, end), Committed, false);
        let mut of_new = [((from, middle), Superseded), ((middle, end), Committed)];
        if !is_first {
            of_new.reverse();
        }
        for (range, state) in of_new {
            ledger.read(Kind::File, &new, range, state, false);
        }
        // Below the position, so it is a row of the old content and begins none.
        ledger.read(Kind::File, &old, (from, middle), Committed, false);
        ledger.0[4].resume = Some(ledger.0[1].progress_end.clone());
        for row in [if is_first { 2 } else { 3 }, 4] {
            ledger.0[row].object_sha256 = Some("aa".repeat(32));
        }
        let report = ledger.report();
        let unproven = report.units.iter().flat_map(|unit| &unit.unproven);
        let unproven: Vec<_> = unproven.map(|hole| (hole.start, hole.end)).collect();
        assert_eq!(unproven, wanted, "{from}, {is_first}: {:#?}", report.units);
        assert!(report.passed(), "{from}, {is_first}: {:#?}", report.units);
    }
}

/// None of these is a range of a file that was written again and whose place later
/// rows have: they are listed as before, and without the field in the JSON report.
#[test]
fn a_range_that_later_rows_do_not_hold_is_a_plain_hole() {
    let old = content(b'o', 10_000);
    let mut new = old.clone();
    new[HEAD] = b'n';
    let (middle, end) = (HEAD + 5_000, old.len());
    // The first read, the lost range, and what was read later: when its file was
    // made, and from where to where.
    let first = |born| {
        let mut ledger = Ledger::default();
        ledger
            .made(born)
            .read(Kind::File, &old, (0, middle), Committed, false)
            .read(Kind::File, &old, (middle, end), Superseded, false);
        ledger
    };
    let mut nothing_later = first(Some(1));
    nothing_later.read(Kind::File, &new, (0, middle), Committed, false);
    let mut a_part = first(Some(1));
    a_part
        .read(Kind::File, &new, (0, middle), Committed, false)
        .read(Kind::File, &new, (middle, end - 1), Committed, false);
    let mut failed_too = first(Some(1));
    failed_too
        .read(Kind::File, &new, (0, middle), Committed, false)
        .read(Kind::File, &new, (middle, end), ReplayRequired, false);
    let mut another_file = first(Some(1));
    another_file
        .made(Some(2))
        .read(Kind::File, &new, (0, middle), Committed, false)
        .read(Kind::File, &new, (middle, end), Committed, false);
    // The rows over it are those of the file before.
    let mut only_before = Ledger::default();
    only_before
        .made(Some(1))
        .read(Kind::File, &old, (0, end), Committed, false)
        .read(Kind::File, &new, (0, middle), Committed, false)
        .read(Kind::File, &new, (middle, end), Superseded, false);
    for (case, ledger) in [
        ("nothing later", nothing_later),
        ("a part of it", a_part),
        ("it failed too", failed_too),
        ("a file made later", another_file),
        ("only rows before it", only_before),
    ] {
        let report = ledger.report();
        let lost = holes(&report);
        assert!(!lost.is_empty(), "{case}: {:#?}", report.units);
        assert!(lost.iter().all(|hole| hole.2.is_none()), "{case}: {lost:?}");
        let lines = report.lines().join("\n");
        assert!(lines.contains("failed and never re-archived"), "{case}");
        let json = serde_json::to_string(&report).unwrap();
        assert!(!json.contains("\"reason\""), "{case}: {json}");
    }
}

/// A hole over two failed ranges has a reason if both have one, and says that bytes
/// below it were changed only if that is known of both.
#[test]
fn a_hole_over_two_ranges_says_what_is_known_of_both() {
    use HoleReason::{WrittenAgain, WrittenAgainBelow};
    let row = |reason| Row {
        batch_id: String::new(),
        state: Superseded,
        start: 0,
        end: 1,
        reason,
    };
    for (one, other, both) in [
        (None, Some(WrittenAgain), None),
        (Some(WrittenAgainBelow), None, None),
        (
            Some(WrittenAgainBelow),
            Some(WrittenAgain),
            Some(WrittenAgain),
        ),
        (
            Some(WrittenAgainBelow),
            Some(WrittenAgainBelow),
            Some(WrittenAgainBelow),
        ),
    ] {
        let (one, other) = (row(one), row(other));
        assert_eq!(HoleReason::of(&[&one, &other]), both);
        assert_eq!(HoleReason::of(&[&other, &one]), both);
    }
}

/// The same last page proves a range that lies in it, and no longer one.
#[test]
fn the_last_page_proves_only_the_range_that_it_holds() {
    let bytes = content(b'o', 20_000);
    let end = bytes.len();
    for (start, covered) in [(end - 4_096, true), (end - 4_097, false)] {
        let mut ledger = Ledger::default();
        ledger
            .read(Kind::File, &bytes, (0, start), Committed, false)
            .read(Kind::File, &bytes, (start, end), Superseded, false)
            .read(Kind::File, &bytes, (0, 6_000), Committed, false)
            .read(Kind::File, &bytes, (6_000, end), Committed, false);
        // Without a digest nothing else says that this is one file.
        ledger.without_digests();
        let report = ledger.report();
        assert_eq!(report.passed(), covered, "{start}: {:#?}", report.units);
        assert!(!report.units[0].has_findings(), "{start}");
    }
}

/// The first file was renamed to the path and was archived up to there under its
/// old name, so its rows do not begin at byte 0. Those of the next one do. If the
/// two were made at the same time, that is the first one, written over in place:
/// the engine goes back to byte 0 only if it finds other bytes.
#[test]
fn a_new_file_does_not_cover_a_lost_range_of_one_that_was_renamed_to_the_path() {
    for kind in KINDS {
        for (before, after) in [
            (None, None),
            (None, Some(2)),
            (Some(1), Some(2)),
            (Some(1), Some(1)),
        ] {
            let (old, new) = (content(b'o', 4_000), content(b'n', 7_000));
            let mut ledger = Ledger::default();
            ledger
                .made(before)
                .read(kind, &old, (HEAD, 9_000), Superseded, false)
                .made(after)
                .read(kind, &new, (0, 12_000), Committed, false);
            let report = ledger.report();
            let case = format!("{kind:?}, {before:?}, {after:?}: {:#?}", report.units);
            let lost = (HEAD as u64, 9_000, vec!["b0".to_owned()]);
            assert_eq!(undecided(&report), [lost], "{case}");
            assert!(!report.passed(), "{case}");
        }
    }
}

/// On overlayfs a file has another birth time after its first write. Its rows
/// then go on above byte 0 as those of another file, but nothing was archived
/// below, and the read from byte 0 is no sign of other bytes.
#[test]
fn a_file_whose_birth_time_changed_covers_what_failed_above_a_failed_range() {
    for kind in KINDS {
        for (first, listed) in [(Superseded, 0), (Committed, 1)] {
            let bytes = content(b'o', 7_000);
            let mut ledger = Ledger::default();
            ledger
                .made(Some(1))
                .read(kind, &bytes[..HEAD], (0, HEAD), first, false)
                .made(Some(2))
                .read(kind, &bytes[..9_000], (HEAD, 9_000), Superseded, false)
                .read(kind, &bytes, (0, 12_000), Committed, false)
                .without_digests();
            let report = ledger.report();
            let mut named = undecided(&report);
            // With the first range, if that is undecided as well.
            named.retain(|(.., rows)| rows.iter().any(|row| row == "b1"));
            assert_eq!(named.len(), listed, "{kind:?}, {first:?}: {report:#?}");
        }
    }
}

/// Such a file is found whichever of its rows are in a digest. One whose first
/// row begins at byte 0, or of which no range failed, is not looked at closely.
#[test]
fn a_file_is_told_apart_if_a_later_row_begins_at_byte_0() {
    let bytes = content(b'o', 7_000);
    let (above, from_0) = ((HEAD, 9_000), (0, HEAD));
    for (first, state, second, wanted) in [
        (above, Superseded, from_0, 1),
        (above, Committed, from_0, 0),
        (from_0, Superseded, above, 0),
        (above, Superseded, above, 0),
    ] {
        let mut ledger = Ledger::default();
        ledger.read(Kind::File, &bytes, first, state, false).read(
            Kind::File,
            &bytes,
            second,
            Committed,
            false,
        );
        for in_the_ledger in 0..4_usize {
            let mut scan = LedgerScan::of_files(HashSet::new());
            let mut digested = Vec::new();
            for (nth, row) in ledger.0.iter().enumerate() {
                if in_the_ledger & (1 << nth) != 0 {
                    scan.ledger_row(row);
                } else {
                    digested.push(row.clone());
                }
            }
            let found = scan.files_to_tell_apart(&digested).len();
            let case = format!("{first:?} {state:?}, {second:?}, {in_the_ledger:02b}");
            assert_eq!(found, wanted, "{case}");
        }
    }
}

/// The limit: a file that is written over in place keeps the time it was made.
/// With nothing committed before that, its rows are those of a file that grew.
#[test]
fn a_file_written_over_before_anything_was_archived_looks_like_one_that_grew() {
    for kind in KINDS {
        for (made, covered) in [(Some(1), true), (None, false)] {
            let (old, new) = (content(b'o', 2_000), content(b'n', 5_000));
            let mut ledger = Ledger::default();
            ledger
                .made(made)
                .read(kind, &old, (0, old.len()), Superseded, false)
                .read(kind, &new, (0, new.len()), Committed, false);
            let report = ledger.report();
            assert_eq!(report.passed(), covered, "{kind:?}: {:#?}", report.units);
        }
    }
}

/// The ranges end at different places in one block of 64 KiB, and the blocks
/// before it differ: two files.
#[test]
fn other_blocks_are_of_another_file() {
    let old = content(b'o', 100_000);
    let new = content(b'n', 110_000);
    let mut ledger = Ledger::default();
    ledger
        .read(Kind::File, &old, (0, 80_000), Committed, false)
        .read(Kind::File, &old, (80_000, 100_000), Superseded, false)
        .read(Kind::File, &new, (0, 101_000), Committed, false);
    let report = ledger.report();
    assert_eq!(report.units.len(), 2, "{:#?}", report.units);
    assert_eq!(report.units[0].failed_holes.len(), 1);
    assert_eq!(report.verdict(), "coverage audit FAILED");
}

/// Nothing of the first file was archived before it was replaced. There is no
/// committed row to judge its range by, and it is lost all the same.
#[test]
fn a_failed_range_of_a_replaced_file_with_nothing_archived_is_lost() {
    for kind in KINDS {
        for state in [BatchState::Failed, ReplayRequired, Superseded] {
            let (old, new) = (vec![b'o'; 9_000], vec![b'n'; 12_000]);
            let mut ledger = Ledger::default();
            ledger.read(kind, &old, (0, 9_000), state, false).read(
                kind,
                &new,
                (0, new.len()),
                Committed,
                false,
            );
            let report = ledger.report();
            let holes: Vec<_> = report.units.iter().map(|u| u.failed_holes.len()).collect();
            assert_eq!(holes, [1, 0], "{kind:?}: {:#?}", report.units);
        }
    }
}

/// A range below the position is read again by itself, from byte 0 here. What
/// comes after it goes on where the file was, and is of one reading with it.
#[test]
fn a_range_read_again_below_the_position_does_not_begin_a_new_file() {
    for kind in KINDS {
        for in_a_digest in [false, true] {
            let bytes = content(b'o', 40_000);
            let mut ledger = Ledger::default();
            ledger
                .read(kind, &bytes, (0, 3_000), ReplayRequired, false)
                .read(kind, &bytes, (3_000, 20_000), Committed, false)
                .read(kind, &bytes, (0, 3_000), Committed, true)
                .read(kind, &bytes, (20_000, 30_000), Superseded, false)
                .read(kind, &bytes, (20_000, 40_000), Committed, true);
            if !in_a_digest {
                ledger.0[2].resume = Some(ledger.0[1].progress_end.clone());
            }
            let report = ledger.report();
            let case = format!("{kind:?}, {in_a_digest}: {:#?}", report.units);
            assert!(report.passed(), "{case}");
            assert_eq!(report.units.len(), 1, "{case}");
        }
    }
}

/// The ends differ and the rows have no digest: when the file was made is all
/// that tells whether what was read from byte 0 again was the same one.
#[test]
fn a_file_made_at_the_same_time_covers_its_range() {
    for kind in KINDS {
        for (before, after, covered) in [
            (None, None, false),
            (Some(1), None, false),
            (None, Some(1), false),
            (Some(1), Some(1), true),
            (Some(1), Some(2), false),
        ] {
            let bytes = content(b'o', 7_000);
            let mut ledger = Ledger::default();
            ledger
                .made(before)
                .read(kind, &bytes[..9_000], (0, 9_000), Superseded, false)
                .made(after)
                .read(kind, &bytes, (0, 10_000), Committed, false)
                .without_digests();
            let report = ledger.report();
            let case = format!("{kind:?}, {before:?}, {after:?}: {:#?}", report.units);
            assert_eq!(report.passed(), covered, "{case}");
            let lost = (0, 9_000, vec!["b0".to_owned()]);
            let listed = if covered { vec![] } else { vec![lost] };
            assert_eq!(undecided(&report), listed, "{case}");
        }
    }
}

/// The engine reads committed bytes of a file again only if it finds others in
/// their place. Then the range was perhaps written over before it was archived,
/// though the file is the same one.
#[test]
fn a_file_that_was_written_over_does_not_cover_its_range_by_its_age() {
    for kind in KINDS {
        let bytes = content(b'o', 7_000);
        let mut ledger = Ledger::default();
        ledger
            .made(Some(1))
            .read(kind, &bytes, (0, HEAD), Committed, false)
            .read(kind, &bytes, (HEAD, 9_000), Superseded, false)
            .read(kind, &bytes, (0, 10_000), Committed, false);
        let lost = (HEAD as u64, 9_000, vec!["b1".to_owned()]);
        assert_eq!(undecided(&ledger.report()), [lost], "{kind:?}");
    }
}

/// Every byte of the new file below the committed point is the same, so the
/// engine reads it on from there: one reading, and the failed range of the old
/// file lies under rows of the new one. When the two were made says so, and so
/// do two digests of the same end, also of one file that was written over.
#[test]
fn a_new_file_that_is_read_on_does_not_cover_a_lost_range() {
    for kind in KINDS {
        for made in [None, Some(1), Some(2)] {
            for end in [9_000, 10_000] {
                let (old, new) = (content(b'o', 7_000), content(b'n', 7_000));
                let mut ledger = Ledger::default();
                ledger
                    .made(made.and(Some(1)))
                    .read(kind, &old, (0, HEAD), Committed, false)
                    .read(kind, &old, (HEAD, 9_000), Superseded, false)
                    .made(made)
                    .read(kind, &new, (HEAD, end), Committed, false);
                let report = ledger.report();
                let case = format!("{kind:?}, {made:?}, {end}: {:#?}", report.units);
                let by_digest = kind == Kind::File && end == 9_000;
                let holes = report.units.iter().map(|unit| unit.failed_holes.len());
                assert_eq!(holes.sum::<usize>(), usize::from(by_digest), "{case}");
                let by_age = !by_digest && made == Some(2);
                assert_eq!(undecided(&report).len(), usize::from(by_age), "{case}");
                assert_eq!(report.passed(), !by_digest && !by_age, "{case}");
            }
        }
    }
}

/// The engine closed the row without proof and said so in it. The rows look like
/// one reading of one file, which is no proof then. A digest is.
#[test]
fn a_range_closed_without_proof_is_undecided_until_something_proves_it() {
    for kind in KINDS {
        for end in [9_000, 10_000] {
            let bytes = content(b'o', 7_000);
            let mut ledger = Ledger::default();
            ledger
                .read(kind, &bytes, (0, HEAD), Committed, false)
                .read(kind, &bytes, (HEAD, 9_000), Superseded, false)
                .read(kind, &bytes, (HEAD, end), Committed, false);
            assert!(ledger.report().passed(), "the control");
            let error = crate::same_bytes::closed_without_proof("no space left", "b2");
            ledger.0[1].error_message = Some(error);
            let report = ledger.report();
            let proven = kind == Kind::File && end == 9_000;
            let case = format!("{kind:?}, {end}: {:#?}", report.units);
            assert_eq!(undecided(&report).is_empty(), proven, "{case}");
            assert_eq!(report.passed(), proven, "{case}");
        }
    }
}

/// The hashes are kept for the files that the first read of the ledger named. One
/// that has to be told apart only since then has none, and what is covered of its
/// failed ranges is undecided: the next audit tells. Also where the rows look like
/// one reading of one file, as nothing says then that its files were made at two
/// times.
#[test]
fn a_file_whose_hashes_were_not_kept_is_not_taken_for_covered() {
    let bytes = content(b'o', 7_000);
    let mut from_the_start = Ledger::default();
    from_the_start
        .made(Some(1))
        .read(Kind::File, &bytes, (0, 9_000), Superseded, false)
        .read(Kind::File, &bytes, (0, 9_000), Committed, false);
    let mut read_on = Ledger::default();
    read_on
        .made(Some(1))
        .read(Kind::File, &bytes, (0, HEAD), Committed, false)
        .read(Kind::File, &bytes, (HEAD, 9_000), Superseded, false)
        .made(Some(2))
        .read(Kind::File, &bytes, (HEAD, 9_000), Committed, false);
    for ledger in [from_the_start, read_on] {
        let scan = |files: HashSet<Unit>| {
            let mut scan = LedgerScan::of_files(files);
            for row in &ledger.0 {
                scan.ledger_row(row);
            }
            scan
        };
        let first = scan(HashSet::new());
        let files = first.files_to_tell_apart(&[]);
        assert_eq!(files.len(), 1);
        // In the digests alone, and in both.
        let empty = LedgerScan::of_files(HashSet::new());
        assert_eq!(empty.files_to_tell_apart(&ledger.0), files);
        assert_eq!(first.files_to_tell_apart(&ledger.0), files);
        let options = OrphanOptions::default();
        for (kept, listed) in [(HashSet::new(), 1), (files, 0)] {
            let (units, ..) = scan(kept).finish(&[], &options);
            assert_eq!(units.len(), 1);
            assert_eq!(units[0].undecided.len(), listed, "{units:#?}");
        }
    }
}

/// Which files have to be told apart, each fact in a row of the ledger, in one of
/// a digest, or one half in each.
#[test]
fn a_file_is_told_apart_if_its_rows_can_be_of_two() {
    let (old, new) = (content(b'o', 7_000), content(b'n', 7_000));
    type Change = fn(&mut Ledger);
    let cases: [(&str, bool, Change); 6] = [
        ("one file", false, |_| {}),
        ("two ages", true, |ledger| {
            let end = ledger.0[2].progress_end.clone();
            ledger.0[2].progress_end = end.with_born(Some("2027-01-01T00:00:00+00:00".into()));
        }),
        ("no failed range", false, |ledger| {
            let end = ledger.0[2].progress_end.clone();
            ledger.0[2].progress_end = end.with_born(Some("2027-01-01T00:00:00+00:00".into()));
            ledger.0[1].state = Committed;
        }),
        ("closed without proof", true, |ledger| {
            let error = crate::same_bytes::closed_without_proof("no", "b2");
            ledger.0[1].error_message = Some(error);
        }),
        ("another digest", true, |ledger| {
            let digest = ledger.0[3].progress_end.prefix_digest().cloned();
            let end = ledger.0[2].progress_end.clone();
            ledger.0[2].progress_end = end.with_prefix_digest(digest);
        }),
        ("no digest", false, |ledger| ledger.without_digests()),
    ];
    for (case, wanted, change) in cases {
        let mut ledger = Ledger::default();
        ledger
            .made(Some(1))
            .read(Kind::File, &old, (0, HEAD), Committed, false)
            .read(Kind::File, &old, (HEAD, 9_000), Superseded, false)
            .read(Kind::File, &old, (HEAD, 9_000), Committed, false)
            // Only for its digest.
            .read(Kind::File, &new, (HEAD, 9_000), Committed, false);
        change(&mut ledger);
        ledger.0.truncate(3);
        for in_the_ledger in 0..8_usize {
            let is_there = |nth: usize| in_the_ledger & (1 << nth) != 0;
            let mut scan = LedgerScan::of_files(HashSet::new());
            let mut digested = Vec::new();
            for (nth, row) in ledger.0.iter().enumerate() {
                if is_there(nth) {
                    scan.ledger_row(row);
                } else {
                    digested.push(row.clone());
                }
            }
            let found = scan.files_to_tell_apart(&digested).len();
            assert_eq!(found, usize::from(wanted), "{case}, {in_the_ledger:03b}");
        }
    }
}

/// Files that replace each other at one path and inode, each read from its start,
/// or read on where the last one was if it has the same bytes below, with batches
/// that fail and are read again or are not. Whatever is lost is named: as a hole
/// or as undecided, or as pending while no row covers it. An open range of a file
/// of which nothing is archived is not listed at all, as before. The first file
/// can have been renamed to the path, and archived in part under another name.
///
/// If the rows say when their files were made, nothing that is archived is named.
///
/// The exception is a file that is written over in place, which keeps the time it
/// was made. A byte that was lost with the old content counts as archived if a new
/// one archived it, and if nothing was archived of the ones before that, or each
/// was read on. And a range that was archived of the new ones can be undecided.
#[test]
fn no_lost_byte_is_left_unnamed() {
    // Without the times nothing shows that a spool is read on, so none is.
    for (says_when, reads_on, in_place) in [
        (false, false, false),
        (true, false, false),
        (true, true, false),
        (true, true, true),
    ] {
        generated_files(says_when, reads_on, in_place);
    }
}

/// One file of a generated ledger.
struct Generated {
    bytes: Vec<u8>,
    /// The rows of it that failed, each with its range.
    failed: Vec<(usize, usize, usize)>,
    archived: Vec<(usize, usize)>,
    /// It is the file before it, written over in place.
    in_place: bool,
    /// It is read on from where the one before it was archived up to.
    reads_on: bool,
    /// It was archived up to its first row under another name.
    is_renamed: bool,
}

impl Generated {
    fn is_archived(&self, byte: usize) -> bool {
        self.archived.iter().any(|(a, b)| (*a..*b).contains(&byte))
    }

    /// Whether `byte` of it, which is not archived, can be left unnamed for one
    /// of `in_place`, the files that were written over it in place. The rows show
    /// that one is not the file before it if something was archived of that, and
    /// it is read from byte 0 again.
    fn may_be_unnamed(&self, in_place: &[&Generated], byte: usize) -> bool {
        let mut any_archived = self.is_renamed || !self.archived.is_empty();
        for over in in_place {
            if any_archived && !over.reads_on {
                return false;
            }
            if over.is_archived(byte) {
                return true;
            }
            any_archived |= !over.archived.is_empty();
        }
        false
    }

    /// Whether `hole` names one of its rows for `byte`, and that is lost.
    fn lost_in(&self, hole: &Hole, byte: usize) -> bool {
        let mut failed = self.failed.iter();
        failed.any(|(row, from, to)| {
            (*from..*to).contains(&byte)
                && hole.failed_batches.contains(&format!("b{row}"))
                && !self.is_archived(byte)
        })
    }
}

fn generated_files(says_when: bool, reads_on: bool, in_place: bool) {
    let (mut lost_ranges, mut named_undecided, mut read_on) = (0, 0, 0);
    let (mut renamed, mut not_named) = (0, 0);
    for seed in 0..3_000_u64 {
        let mut numbers = Numbers(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let kind = numbers.pick(&KINDS);
        let head = numbers.pick(&[0, 10, 4_096, 5_000, 70_000]);
        let mut ledger = Ledger::default();
        let mut files: Vec<Generated> = Vec::new();
        let mut made = 0;
        for file in 0..1 + numbers.below(3) {
            let is_in_place = in_place && file > 0 && numbers.one_in(2);
            if !is_in_place {
                made = file as u32;
            }
            ledger.made(says_when.then_some(made));
            let len = 20 + numbers.below(12) as usize * 8_000;
            let mut bytes = vec![b'h'; head];
            bytes.resize(head + len, b'a' + file as u8);
            // Two files can end in the same page too.
            let end = bytes.len();
            if numbers.one_in(2) {
                bytes[end - 20..].fill(b'z');
            }
            let (mut failed, mut archived) = (Vec::new(), Vec::new());
            let (mut at, mut again) = (0, false);
            let mut is_read_on = false;
            let is_renamed = file == 0 && numbers.one_in(3);
            if is_renamed {
                at = end / 3;
                renamed += 1;
            }
            if let Some(last) = files.last().filter(|_| reads_on) {
                let through = last.archived.iter().map(|(_, to)| *to).max().unwrap_or(0);
                if through > 0 && bytes.get(..through) == last.bytes.get(..through) {
                    at = through;
                    is_read_on = true;
                    read_on += 1;
                }
            }
            for _ in 0..1 + numbers.below(8) {
                let rest = end - at;
                if rest == 0 {
                    break;
                }
                let to = match numbers.below(3) {
                    0 => end,
                    // Up to where the files begin to differ.
                    _ if reads_on && at < head && numbers.one_in(2) => head,
                    _ => at + (rest / 3).max(1),
                };
                if numbers.one_in(3) {
                    let state = numbers.pick(&[ReplayRequired, Superseded]);
                    ledger.read(kind, &bytes, (at, to), state, again);
                    failed.push((ledger.0.len() - 1, at, to));
                    again |= numbers.one_in(2);
                } else {
                    ledger.read(kind, &bytes, (at, to), Committed, again);
                    archived.push((at, to));
                    at = to;
                    again &= at > 0;
                }
            }
            files.push(Generated {
                bytes,
                failed,
                archived,
                in_place: is_in_place,
                reads_on: is_read_on,
                is_renamed,
            });
        }
        let report = ledger.report();
        let any_in_place = files.iter().any(|file| file.in_place);
        for (nth, file) in files.iter().enumerate() {
            let over = files[nth + 1..].iter().take_while(|file| file.in_place);
            let over: Vec<_> = over.collect();
            for (row, from, to) in &file.failed {
                let id = format!("b{row}");
                let is_open = ledger.0[*row].state == ReplayRequired;
                let (mut named, mut waits) = (Vec::new(), Vec::new());
                for unit in &report.units {
                    let holes = unit.failed_holes.iter().chain(&unit.undecided);
                    named.extend(holes.filter(|hole| hole.failed_batches.contains(&id)));
                    let pending = unit.pending.iter().filter(|range| range.batch_id == id);
                    waits.extend(pending.map(|range| (range.start, range.end)));
                    let mine = |hole: &&Hole| hole.failed_batches.contains(&id);
                    named_undecided += unit.undecided.iter().filter(mine).count();
                }
                let names =
                    |hole: &Hole, byte: usize| (hole.start..hole.end).contains(&(byte as u64));
                let ends = [*from, to - 1];
                for byte in ends.into_iter().filter(|byte| file.is_archived(*byte)) {
                    // Ranges that touch are one hole, with the rows of all of them:
                    // the byte is then lost of another one.
                    let is_right = |hole: &&Hole| files.iter().any(|of| of.lost_in(hole, byte));
                    let is_wrong = |hole: &&Hole| names(hole, byte) && !is_right(hole);
                    assert!(
                        !says_when || any_in_place || !named.iter().any(is_wrong),
                        "ledger {seed}: byte {byte} of file {nth}, row {id}, is archived: \
                         {report:#?}"
                    );
                }
                // The ends of a stretch are enough: every range is a part of
                // the file's own cuts.
                for byte in ends.into_iter().filter(|byte| !file.is_archived(*byte)) {
                    lost_ranges += 1;
                    // Under a later file's rows it is a finding. Before that
                    // the range may be waiting, for all that the rows say.
                    let is_covered = files[nth + 1..].iter().any(|file| file.is_archived(byte));
                    let holds = |(a, b): &(u64, u64)| (*a..*b).contains(&(byte as u64));
                    let is_named = named.iter().any(|hole| names(hole, byte))
                        || !is_covered
                            && is_open
                            && (waits.iter().any(holds) || file.archived.is_empty());
                    // Another file has the same bytes there.
                    let has_them = |(at, other): (usize, &Generated)| {
                        at != nth && other.bytes.get(*from..*to) == Some(&file.bytes[*from..*to])
                    };
                    let is_shared = files.iter().enumerate().any(has_them);
                    // Nothing was archived at the path at all.
                    let is_judged = !report.units.is_empty();
                    let is_told = is_named || is_shared || !is_judged;
                    let may_be_unnamed = file.may_be_unnamed(&over, byte);
                    not_named += usize::from(!is_told && may_be_unnamed);
                    assert!(
                        is_told || may_be_unnamed,
                        "ledger {seed}: byte {byte} of file {nth}, row {id}: {report:#?}"
                    );
                }
            }
        }
    }
    assert!(lost_ranges > 500, "{lost_ranges}");
    assert!(named_undecided > 100, "{named_undecided}");
    assert_eq!(read_on > 100, reads_on, "{read_on}");
    assert!(renamed > 500, "{renamed}");
    assert_eq!(not_named > 0, in_place, "{not_named}");
}

/// One content of [`Written`]'s path: what a file held from one write to the next.
struct Epoch {
    bytes: Vec<u8>,
    made: u32,
}

/// A row of a ledger as it was read, in the order of the rows.
struct ReadRow {
    epoch: usize,
    /// When its file was made, if the row says so.
    made: Option<u32>,
    from: usize,
    to: usize,
    state: BatchState,
    has_digest: bool,
}

/// A generated ledger, and what the audit is compared with: of each row, which
/// bytes of which content it read.
#[derive(Default)]
struct Written {
    ledger: Ledger,
    epochs: Vec<Epoch>,
    rows: Vec<ReadRow>,
    /// A committed row that is not in the ledger any more.
    removed: Option<ReadRow>,
    /// Of each row, whether it can be one of an earlier content, as far as the rows
    /// show: one that begins at byte 0 by what it records itself, and any other by
    /// what all rows of its content do.
    may_be_earlier: Vec<bool>,
}

/// How often each thing was generated.
#[derive(Default, Debug)]
struct Met {
    left_behind: usize,
    archived_later: usize,
    same_length: usize,
    other_length: usize,
    put_back: usize,
    new_file: usize,
    overlaps: usize,
    removed: usize,
    /// Of those, the ones with bytes that no other row read.
    gone: usize,
    /// Failed rows that a row of another content archived below a commit of
    /// their own, and those that a longer one was read over as well.
    elsewhere: usize,
    longer: usize,
    /// Ledgers with rows that say when their file was made, and others that do not.
    both: usize,
}

impl Written {
    fn read(&mut self, kind: Kind, range: (usize, usize), state: BatchState, digest: bool) {
        let epoch = self.epochs.last().expect("a content");
        self.ledger.made(Some(epoch.made));
        self.ledger.read(kind, &epoch.bytes, range, state, !digest);
        self.rows.push(ReadRow {
            epoch: self.epochs.len() - 1,
            made: Some(epoch.made),
            from: range.0,
            to: range.1,
            state,
            has_digest: kind == Kind::File && (digest || range.0 == 0),
        });
    }

    /// The first `rows` are of a release that did not record when a file was made.
    fn written_before_an_upgrade(&mut self, rows: usize) {
        for (row, read) in self.ledger.0.iter_mut().zip(&mut self.rows).take(rows) {
            row.progress_end = row.progress_end.clone().with_born(None);
            read.made = None;
        }
    }

    /// The last row names an object with its bytes.
    fn has_object(&mut self) {
        let row = self.rows.last().expect("a row");
        let bytes = &self.epochs[row.epoch].bytes[row.from..row.to];
        let digest = vtop_core::checksum::sha256_bytes(bytes);
        self.ledger.0.last_mut().expect("a row").object_sha256 = Some(digest);
    }

    fn bytes(&self, row: &ReadRow, from: usize, to: usize) -> &[u8] {
        &self.epochs[row.epoch].bytes[from..to]
    }

    /// Whether `by` holds what `row` read at `byte`: the bytes of both are the same
    /// wherever both read.
    fn holds(&self, by: &ReadRow, row: &ReadRow, byte: usize) -> bool {
        let (from, to) = (by.from.max(row.from), by.to.min(row.to));
        by.state == Committed
            && (from..to).contains(&byte)
            && self.bytes(by, from, to) == self.bytes(row, from, to)
    }

    fn is_archived(&self, row: &ReadRow, byte: usize) -> bool {
        self.rows.iter().any(|by| self.holds(by, row, byte))
    }

    /// Whether two rows show that they are of two contents: their files were made at
    /// two times, the later one is shorter than what was read before it, or they end
    /// at one byte and have another digest or another last page. A spool has only
    /// the first two. The first page is the same in all contents.
    fn differ(&self, one: usize, other: usize) -> bool {
        let (one, other) = (one.min(other), one.max(other));
        let kind = self.ledger.0[one].source_type.clone();
        let (one, other) = (&self.rows[one], &self.rows[other]);
        let of = |row: &ReadRow| &self.epochs[row.epoch];
        let page = one.to.saturating_sub(ContentFingerprint::MAX_LEN);
        let is_other_at_end = || {
            let digests = one.has_digest && other.has_digest;
            let from = if digests { 0 } else { page };
            self.bytes(one, from, one.to) != self.bytes(other, from, one.to)
        };
        one.made
            .zip(other.made)
            .is_some_and(|(one, other)| one != other)
            || of(other).bytes.len() < one.to
            || kind == SourceType::File && one.to == other.to && is_other_at_end()
    }

    /// Note what the rows show of its contents, once it has all of them.
    fn compare(&mut self) {
        let (rows, epochs) = (self.rows.len(), self.epochs.len());
        // Of each row, the contents that one of their rows shows it not to be of.
        let mut is_not_of = vec![vec![false; epochs]; rows];
        for (one, is_not_of) in is_not_of.iter_mut().enumerate() {
            for other in 0..rows {
                is_not_of[self.rows[other].epoch] |= self.differ(one, other);
            }
        }
        let alike = |one: usize, other: usize| {
            let mut of_one = (0..rows).filter(|row| self.rows[*row].epoch == one);
            of_one.all(|row| !is_not_of[row][other])
        };
        let may_be_earlier = |nth: usize| {
            let row = &self.rows[nth];
            (0..row.epoch).any(|epoch| match row.from {
                0 => !is_not_of[nth][epoch],
                _ => alike(row.epoch, epoch),
            })
        };
        self.may_be_earlier = (0..rows).map(may_be_earlier).collect();
    }

    /// Whether the rows say so without a doubt: it was archived of the same content,
    /// or as the same object, or up to the same end with the same digest.
    fn is_shown(&self, nth: usize, byte: usize) -> bool {
        let row = &self.rows[nth];
        let object = |nth: usize| self.ledger.0[nth].object_sha256.as_ref();
        self.rows.iter().enumerate().any(|(other, by)| {
            let same_object = (by.from, by.to) == (row.from, row.to)
                && object(nth).is_some()
                && object(other) == object(nth);
            let same_digest = by.to == row.to
                && by.from <= row.from
                && by.has_digest
                && row.has_digest
                && self.bytes(by, 0, by.to) == self.bytes(row, 0, row.to);
            let same_content = by.epoch == row.epoch && !self.may_be_earlier[nth];
            let is_told = same_content || same_object || same_digest;
            is_told && self.holds(by, row, byte)
        })
    }
}

fn written(numbers: &mut Numbers, met: &mut Met) -> Written {
    let mut written = Written::default();
    let kind = numbers.pick(&KINDS);
    // Below the first cut, so that the first reads differ too, or above it.
    let differs_at = numbers.pick(&[HEAD - 1, HEAD]);
    let mut made = 0;
    for epoch in 0..1 + numbers.below(4) as usize {
        let mut bytes = vec![b'h'; HEAD + 1_000 * (3 + numbers.below(5) as usize)];
        bytes[differs_at..].fill(b'a' + epoch as u8);
        if epoch > 0 {
            let last = written.epochs[epoch - 1].bytes.len();
            match numbers.below(4) {
                0 => {
                    made = epoch as u32;
                    met.new_file += 1;
                }
                1 if epoch > 1 => {
                    let before = numbers.below(epoch as u64 - 1) as usize;
                    bytes.clone_from(&written.epochs[before].bytes);
                    met.put_back += 1;
                }
                2 => {
                    bytes.resize(last, b'a' + epoch as u8);
                    met.same_length += 1;
                }
                _ => met.other_length += usize::from(bytes.len() != last),
            }
        }
        let end = bytes.len();
        written.epochs.push(Epoch { bytes, made });
        let mut at = 0;
        // What failed and was not read again: lines above it are archived.
        let mut behind: Vec<(usize, usize)> = Vec::new();
        while at < end {
            let ends = (at.max(HEAD - 1_000) + 1_000..=end).step_by(1_000);
            let ends: Vec<usize> = ends.take(4).collect();
            let failures = [0, 0, 1, 1, 2, 3][numbers.below(6) as usize];
            let mut failed: Vec<usize> = Vec::new();
            for _ in 0..failures {
                let to = numbers.pick(&ends);
                let state = numbers.pick(&[ReplayRequired, Superseded]);
                let digest = !numbers.one_in(3);
                written.read(kind, (at, to), state, digest);
                if numbers.one_in(2) {
                    written.has_object();
                }
                failed.push(to);
            }
            met.overlaps += usize::from(failed.iter().any(|to| *to != failed[0]));
            // The first bytes are always archived: without that the rows do not
            // show that a file was written over.
            if at > 0 && !failed.is_empty() && numbers.one_in(2) {
                let to = failed.into_iter().max().expect("one failed");
                behind.push((at, to));
                met.left_behind += 1;
                at = to;
                continue;
            }
            let to = numbers.pick(&ends);
            let digest = !numbers.one_in(4);
            written.read(kind, (at, to), Committed, digest);
            written.has_object();
            at = to;
            if numbers.one_in(8) {
                break;
            }
        }
        for range in behind {
            if numbers.one_in(3) {
                // Below the position, which stays where it is.
                let above = written.ledger.0.last().expect("a row").progress_end.clone();
                written.read(kind, range, Committed, false);
                written.has_object();
                written.ledger.0.last_mut().expect("a row").resume = Some(above);
                met.archived_later += 1;
            }
        }
    }
    // One that lies between two others of its content.
    if numbers.one_in(4) {
        let rows = &written.rows;
        let committed = |row: &&ReadRow| row.state == Committed;
        let is_between = |nth: &usize| {
            let row = &rows[*nth];
            let mut others = rows.iter().filter(committed);
            row.state == Committed
                && row.from > 0
                && others.any(|other| other.epoch == row.epoch && other.from >= row.to)
        };
        let between: Vec<usize> = (0..rows.len()).filter(is_between).collect();
        if !between.is_empty() {
            let nth = numbers.pick(&between);
            // The batch ids stay as they were.
            written.ledger.0.remove(nth);
            written.removed = Some(written.rows.remove(nth));
            met.removed += 1;
        }
    }
    written
}

/// Which rows of a generated ledger do not say when their file was made.
#[derive(Clone, Copy, Debug)]
enum Upgraded {
    /// None of them: a release that records it wrote them all.
    Before,
    /// Those of the first contents, or of all.
    BetweenContents,
    /// Those up to a row, which can be in the middle of a content.
    BetweenRows,
}

/// The ledgers that are generated, by their seed.
fn histories() -> impl Iterator<Item = (Upgraded, u64)> {
    let upgraded = [
        Upgraded::Before,
        Upgraded::BetweenContents,
        Upgraded::BetweenRows,
    ];
    upgraded
        .into_iter()
        .flat_map(|of| (0..10_000).map(move |seed| (of, seed)))
}

/// One of them, and how many of its rows were written before the upgrade.
fn history(upgraded: Upgraded, seed: u64, met: &mut Met) -> (Written, usize) {
    let mut numbers = Numbers(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    let mut written = written(&mut numbers, met);
    let old = match upgraded {
        Upgraded::Before => 0,
        Upgraded::BetweenContents => {
            let first = numbers.below(written.epochs.len() as u64 + 1) as usize;
            written.rows.iter().filter(|row| row.epoch < first).count()
        }
        Upgraded::BetweenRows => numbers.below(written.rows.len() as u64 + 1) as usize,
    };
    written.written_before_an_upgrade(old);
    (written, old)
}

/// A new file with the used inode is read and archived, and written over in place after
/// that, at the same length. Its last content shows that the one before it is not that of
/// the file it replaced, and is held against that one too. So nothing is unproven: each
/// content was read from byte 0.
#[test]
fn a_new_file_that_was_written_over_is_read_from_its_start() {
    let first = content(b'a', 4_000);
    let (second, third) = (content(b'b', 5_000), content(b'c', 5_000));
    let mut ledger = Ledger::default();
    ledger.made(Some(1));
    ledger.read(Kind::File, &first, (0, 8_000), Superseded, false);
    ledger.read(Kind::File, &first, (0, 5_000), Committed, false);
    ledger.made(Some(2));
    for (bytes, to) in [(&second, 7_000), (&third, 8_000)] {
        ledger.read(Kind::File, bytes, (0, to), Committed, false);
        ledger.read(Kind::File, bytes, (to, 10_000), Committed, false);
    }
    let report = ledger.report();
    let units = report.units.iter();
    let found: Vec<_> = units
        .map(|unit| {
            (
                unit.audited_from,
                unit.committed_through,
                unit.unproven.len(),
            )
        })
        .collect();
    assert_eq!(found, [(0, 5_000, 0), (0, 10_000, 0), (0, 10_000, 0)]);
}

/// A file is read before and after an upgrade to the release that records when a file was
/// made, and is written over in place after that. The mark of the row from before the
/// upgrade does not say that it is of another file.
#[test]
fn a_file_read_over_an_upgrade_and_written_over_then_is_no_new_file() {
    let (first, second) = (content(b'o', 3_000), content(b'n', 3_000));
    let mut ledger = Ledger::default();
    ledger.read(Kind::File, &first, (0, 8_000), Superseded, false);
    ledger.read(Kind::File, &first, (0, 7_000), Committed, false);
    ledger.made(Some(1));
    ledger.read(Kind::File, &first, (7_000, 8_000), Committed, false);
    ledger.read(Kind::File, &second, (0, 8_000), Committed, false);
    let report = ledger.report();
    assert!(report.passed(), "{:#?}", report.units);
    let units = report.units.iter();
    let found: Vec<_> = units
        .map(|unit| (unit.audited_from, unit.unproven.len()))
        .collect();
    assert_eq!(found, [(0, 0), (0, 0)], "{:#?}", report.units);
}

/// The rows of a new file are not left with the old one, though the row that shows that
/// there are two is of a release that did not record when a file was made. It was read
/// before a row that says that the old file was made at another time.
#[test]
fn a_new_file_is_told_from_one_that_was_read_before_an_upgrade() {
    let [first, second, third] = b"onp".map(|fill| content(fill, 3_000));
    let mut ledger = Ledger::default();
    ledger.read(Kind::File, &first, (0, 6_000), Superseded, false);
    ledger.made(Some(1));
    ledger.read(Kind::File, &first, (0, HEAD), Committed, false);
    ledger.made(Some(2));
    ledger.read(Kind::File, &second, (0, 7_000), Superseded, false);
    ledger.read(Kind::File, &second, (0, 6_000), Committed, false);
    ledger.read(Kind::File, &second, (6_000, 8_000), Committed, false);
    ledger.read(Kind::File, &third, (0, HEAD), Committed, false);
    ledger.read(Kind::File, &third, (HEAD, 8_000), Committed, false);
    let report = ledger.report();
    let lost = report.units.iter().flat_map(|unit| &unit.failed_holes);
    let lost: Vec<_> = lost
        .map(|hole| (hole.start, hole.end, &hole.failed_batches[..]))
        .collect();
    // The bytes of b2 are archived.
    let b0 = ["b0".to_owned()];
    assert_eq!(lost, [(5_000, 6_000, &b0[..])], "{:#?}", report.units);
}

/// The file was archived before the upgrade, and its last line after it. Then it is
/// written over, and a range fails that is archived only in part. What was committed
/// before the upgrade counts as committed of that file.
#[test]
fn what_was_committed_before_an_upgrade_shows_that_a_file_was_written_over() {
    for kind in KINDS {
        let (first, second) = (content(b'o', 5_000), content(b'n', 5_000));
        let mut ledger = Ledger::default();
        ledger.read(kind, &first, (0, 6_000), Superseded, false);
        ledger.read(kind, &first, (0, HEAD), Committed, false);
        ledger.read(kind, &first, (HEAD, 9_000), Committed, false);
        ledger.made(Some(1));
        ledger.read(kind, &first, (9_000, 10_000), Superseded, false);
        ledger.read(kind, &first, (9_000, 10_000), Committed, false);
        ledger.read(kind, &second, (0, 8_000), Superseded, false);
        ledger.read(kind, &second, (0, HEAD), Committed, false);
        ledger.read(kind, &second, (HEAD, 7_000), Committed, false);
        let report = ledger.report();
        let found = undecided(&report);
        let is_named = |(start, end, failed): &(u64, u64, Vec<String>)| {
            (*start..*end).contains(&7_000) && failed.contains(&"b5".to_owned())
        };
        assert!(found.iter().any(is_named), "{kind:?}: {:#?}", report.units);
    }
}

/// Whether a line of `report` is over a range without a row.
fn is_without_a_row(report: &AuditReport) -> bool {
    let mut ranges = report.units.iter().flat_map(|unit| &unit.undecided);
    ranges.any(|range| range.reason == Some(HoleReason::NoRow))
}

/// A range of the later content has no row, and rows of the earlier one lie over it. No
/// batch failed that the ledger knows of. It is undecided, whatever the file is, and
/// also while what lies above it is not committed yet.
#[test]
fn a_range_without_a_row_is_undecided_if_older_rows_cover_it() {
    for (kind, name) in [(Kind::File, "file"), (Kind::Spool, "syslog_spool")] {
        for made in [None, Some(1)] {
            for (end, state) in [
                (8_000, Committed),
                (9_000, Committed),
                (8_000, ReplayRequired),
                (10_000, ReplayRequired),
            ] {
                let (first, second) = (content(b'o', 4_000), content(b'n', 6_000));
                let mut ledger = Ledger::default();
                ledger.made(made);
                ledger.read(kind, &first, (0, 9_000), Committed, false);
                ledger.read(kind, &second, (0, HEAD), Committed, false);
                let whole = ledger.0.clone();
                ledger.read(kind, &second, (7_000, end), state, true);
                let mut report = ledger.report();
                let case = format!("{kind:?}, {made:?}, {end}, {state:?}: {:#?}", report.units);
                assert_eq!(undecided(&report), [(5_000, 7_000, vec![])], "{case}");
                assert_eq!(report.verdict(), "coverage audit UNDECIDED", "{case}");
                let listed = "     undecided [5000, 7000): the file was read on above this \
                              range, and the ledger has no row of that read for it; a row that \
                              covers it is of another read";
                let lines = report.lines();
                assert!(lines.iter().any(|line| line == listed), "{lines:#?}");
                let gauge =
                    format!("vtop_coverage_audit_undecided_ranges{{source_type=\"{name}\"}} 1\n");
                assert!(report.prometheus_text(1).contains(&gauge), "{case}");
                let json = serde_json::to_value(&report).unwrap();
                let range = &json["units"][0]["undecided"][0];
                assert_eq!(range["reason"], "no_row", "{json}");
                assert_eq!(range["failed_batches"], serde_json::json!([]), "{json}");
                report.allow_undecided = true;
                assert!(report.passed(), "{case}");

                // With the row that is not said, wherever it is in the ledger.
                let mut whole = Ledger(whole, made);
                whole.read(kind, &second, (HEAD, 7_000), Committed, true);
                whole.read(kind, &second, (7_000, end), state, true);
                assert!(!is_without_a_row(&whole.report()), "{case}");
                let row = ledger.0.len();
                ledger.read(kind, &second, (HEAD, 7_000), Committed, true);
                ledger.0[row].resume = Some(ledger.0[row - 1].progress_end.clone());
                assert!(!is_without_a_row(&ledger.report()), "{case}");
            }
        }
    }
}

/// The same where the earlier rows do not begin at byte 0: the file was read from there
/// under another name, or its first rows were pruned and their digest is gone.
#[test]
fn a_range_without_a_row_is_undecided_under_rows_of_a_renamed_file() {
    for kind in KINDS {
        let (first, second) = (content(b'o', 4_000), content(b'n', 4_000));
        let mut ledger = Ledger::default();
        ledger.read(kind, &first, (4_000, 9_000), Committed, true);
        ledger.read(kind, &second, (0, HEAD), Committed, false);
        ledger.read(kind, &second, (7_000, 8_000), Committed, true);
        let report = ledger.report();
        let found = undecided(&report);
        assert_eq!(found, [(5_000, 7_000, vec![])], "{:#?}", report.units);
        assert!(is_without_a_row(&report), "{kind:?}");
    }
}

/// The first row of `ledger` that begins above byte 0 of its file, from the `nth` on, is
/// one of a batch that began in another file. Releases before v0.7.0 made such batches.
fn begins_in_another_file(ledger: &mut [BatchRecord], nth: usize) -> bool {
    let mut starts = ledger.iter_mut().skip(nth).filter_map(|row| {
        let (inode, from) = match &mut row.progress_start {
            ProgressMarker::File {
                inode, start_byte, ..
            }
            | ProgressMarker::SyslogSpool {
                inode, start_byte, ..
            } => (inode, *start_byte),
            ProgressMarker::Kafka { .. } => return None,
        };
        (row.state == Committed && from > 0).then_some(inode)
    });
    let Some(inode) = starts.next() else {
        return false;
    };
    *inode = Some(6);
    true
}

/// The batch above the range began in another file, and may have read the range: its row
/// does not say. The audit does not pass, whether that batch is of the content that the
/// range is missing from or of the one before it, which cannot have read it.
#[test]
fn a_range_that_a_window_over_two_files_may_have_read_is_undecided() {
    for kind in KINDS {
        for nth in [3, 5] {
            let [first, second, third] = b"onp".map(|fill| content(fill, 4_000));
            let mut ledger = Ledger::default();
            ledger.read(kind, &first, (0, 9_000), Committed, false);
            ledger.read(kind, &second, (0, HEAD), Committed, false);
            ledger.read(kind, &second, (HEAD, 7_000), Committed, false);
            ledger.read(kind, &second, (7_000, 8_000), Committed, false);
            ledger.read(kind, &third, (0, HEAD), Committed, false);
            ledger.read(kind, &third, (7_000, 8_000), Committed, true);
            assert!(begins_in_another_file(&mut ledger.0, nth), "{kind:?}");
            let report = ledger.report();
            let case = format!("{kind:?}, {nth}: {:#?}", report.units);
            assert!(is_without_a_row(&report), "{case}");
            assert_eq!(undecided(&report), [(5_000, 7_000, vec![])], "{case}");
            assert!(!report.passed(), "{case}");
        }
    }
}

/// Whether a line of `unit` fails the audit.
fn fails(unit: &UnitReport) -> bool {
    unit.has_findings() || !unit.undecided.is_empty()
}

/// The rule for a range without a row lets no audit pass, whatever the ledger is:
///
/// - where the audit fails without the rule, it fails with it;
/// - where the rule finds a range, the audit fails, and each byte of the range is on a
///   line that fails it;
/// - the rule takes no line out and changes none, but for "not judged [0, N)": if a range
///   it finds begins below N, that line ends where the range begins, or goes.
///
/// The second is not said of a range in a content that has no report, because nothing of
/// it is committed (`a_range_without_a_row_waits_for_a_commit_above_it`). These are counted.
///
/// The ledgers are each fifth one of `the_audit_agrees_with_what_was_archived`, with a row
/// gone or not, and those of `scan_tests`; and each of them once more with a batch that
/// began in another file.
#[test]
fn a_range_without_a_row_lets_no_audit_pass() {
    let scanned = (0..4_000).map(|seed| {
        let scan_tests::Generated { ledger, digested } = scan_tests::generate(seed);
        let rows: Vec<BatchRecord> = ledger.into_iter().chain(digested).collect();
        (format!("scan {seed}"), rows)
    });
    let mut met = Met::default();
    let archived = histories().step_by(5).map(|(upgraded, seed)| {
        let (written, _) = history(upgraded, seed, &mut met);
        (format!("{upgraded:?} {seed}"), written.ledger.0)
    });
    // Ledgers with such a range, and those that fail for nothing else; the same of the
    // ones with a batch that began in another file.
    let mut often = [[0; 2]; 2];
    let mut without_a_report = 0;
    let mut wrong: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for (name, rows) in scanned.chain(archived) {
        for spans in [false, true] {
            let mut rows = rows.clone();
            if spans && !begins_in_another_file(&mut rows, 1) {
                continue;
            }
            let mut say = |what, is_wrong: bool| {
                if is_wrong {
                    let of = format!("{name}, {spans}");
                    wrong.entry(what).or_default().push(of);
                }
            };
            let mut found: Vec<(Unit, Vec<(u64, u64)>)> = Vec::new();
            let without = audit_with(rows.clone(), |report, ranges| match report {
                Some(report) => found.push((report.unit.clone(), ranges.to_vec())),
                None => without_a_report += 1,
            });
            let with = audit(rows);
            for (unit, ranges) in &found {
                let report = with.iter().find(|report| report.unit == *unit);
                let report = report.expect("a report of the unit");
                say("passes with such a range", !fails(report));
                let lines = report.failed_holes.iter();
                let lines = lines.chain(&report.unexplained_holes);
                let lines: Vec<_> = lines.chain(&report.undecided).collect();
                let is_on_one = |byte: u64| lines.iter().any(|l| (l.start..l.end).contains(&byte));
                // A line begins or ends at each byte where that can change.
                let ends = lines.iter().flat_map(|line| [line.start, line.end]);
                let ends: Vec<u64> = ends.collect();
                let is_missing = |(start, end): &(u64, u64)| {
                    let inside = ends.iter().filter(|at| (*start..*end).contains(*at));
                    !inside.chain([start]).all(|at| is_on_one(*at))
                };
                say("not on a line", ranges.iter().any(is_missing));
            }
            let is_failed = |units: &[UnitReport]| units.iter().any(fails);
            let is_new = is_failed(&with) && !is_failed(&without);
            say(
                "passes with the rule only",
                is_failed(&without) && !is_failed(&with),
            );
            let mut rest = with;
            for report in &mut rest {
                let is_of_the_rule = |hole: &Hole| hole.reason == Some(HoleReason::NoRow);
                let mut lines = report.undecided.iter().filter(|line| is_of_the_rule(line));
                let first = lines.next().map(|line| line.start);
                let other = without.iter().find(|other| other.unit == report.unit);
                let below = other.and_then(|other| other.not_judged_below);
                if let Some((first, _)) = first.zip(below).filter(|(at, below)| at < below) {
                    let left = (first > 0).then_some(first);
                    say(
                        "another part is not judged",
                        report.not_judged_below != left,
                    );
                    report.not_judged_below = below;
                }
                report.undecided.retain(|hole| !is_of_the_rule(hole));
            }
            let print = |units: &[UnitReport]| serde_json::to_string(units).unwrap();
            say("another line is changed", print(&rest) != print(&without));
            let often = &mut often[usize::from(spans)];
            often[0] += usize::from(!found.is_empty());
            often[1] += usize::from(is_new);
        }
    }
    println!(
        "ledgers with such a range, and failing for nothing else: {often:?}; contents with one \
         and without a report: {without_a_report}"
    );
    for (what, of) in &wrong {
        println!("{what}: {} times: {}", of.len(), of.join("; "));
    }
    let wrong: Vec<_> = wrong.iter().map(|(what, of)| (what, of.len())).collect();
    assert!(wrong.is_empty(), "{wrong:?}");
    assert!(often.iter().flatten().all(|n| *n > 0), "{often:?}");
}

/// The rows of a file begin above byte 0, as those of a renamed file do, or because its
/// first batch failed and never had a row. The audit passes, and says of which bytes it
/// knows nothing, once: in the text and with `--json`.
#[test]
fn the_bytes_below_the_first_row_are_said_not_to_be_judged() {
    for kind in KINDS {
        let (old, new) = (content(b'o', 4_000), content(b'n', 3_000));
        let said = |ledger: &Ledger| {
            let report = ledger.report();
            let lines = report.lines();
            let about = lines.iter().filter(|line| line.contains("not judged"));
            let about: Vec<String> = about.cloned().collect();
            let json = serde_json::to_value(&report).unwrap();
            let units = json["units"].as_array().unwrap();
            let below = units.iter().map(|unit| unit["not_judged_below"].as_u64());
            (report, about, below.collect::<Vec<_>>())
        };
        let line = "     not judged [0, 5000): the ledger has no row of these bytes for this \
                    file. They can be archived under a name the file had before, or by rows that \
                    were pruned and whose digest was not found, or not at all";
        let mut above = Ledger::default();
        above.read(kind, &old, (HEAD, 7_000), Committed, false);
        let (report, lines, below) = said(&above);
        assert!(report.passed(), "{kind:?}: {:#?}", report.units);
        assert!(report.lines().iter().any(|line| line.starts_with("ok   ")));
        assert_eq!((lines, below), (vec![line.into()], vec![Some(5_000)]));

        // Every byte has a row: committed, in flight, or handed back.
        for state in [Committed, Verified, ReplayRequired] {
            let mut whole = Ledger::default();
            whole.read(kind, &old, (0, HEAD), state, false);
            whole.read(kind, &old, (HEAD, 7_000), Committed, false);
            let (report, lines, below) = said(&whole);
            let case = format!("{kind:?}, {state:?}: {:#?}", report.units);
            assert_eq!((lines, below), (vec![], vec![None]), "{case}");
            let pending = &report.units[0].pending;
            let pending: Vec<_> = pending.iter().map(|p| (p.start, p.end)).collect();
            let expected: &[_] = if state == Verified {
                &[(0, 5_000)]
            } else {
                &[]
            };
            assert_eq!(pending, expected, "{case}");
            assert_eq!(report.passed(), state != ReplayRequired, "{case}");
        }

        // Of a content of which nothing is archived.
        let mut replaced = Ledger::default();
        replaced.read(kind, &old, (HEAD, 9_000), Superseded, false);
        replaced.read(kind, &new, (0, HEAD), Committed, false);
        replaced.read(kind, &new, (HEAD, 8_000), Committed, false);
        let (report, lines, below) = said(&replaced);
        let case = format!("{kind:?}: {:#?}", report.units);
        let expected = (vec![line.to_owned()], vec![Some(5_000), None]);
        assert_eq!((lines, below), expected, "{case}");
    }
    // The first row of a content has the same bytes as one of the content before, which
    // archived them. No line names that range.
    let (old, new) = (content(b'o', 4_000), content(b'n', 3_000));
    let mut elsewhere = Ledger::default();
    elsewhere.read(Kind::File, &old, (0, HEAD), Committed, false);
    elsewhere.read(Kind::File, &old, (HEAD, 9_000), Committed, false);
    elsewhere.read(Kind::File, &new, (0, HEAD), ReplayRequired, false);
    elsewhere.read(Kind::File, &new, (HEAD, 8_000), Committed, false);
    let report = elsewhere.report();
    let case = format!("{:#?}", report.units);
    assert_eq!(report.units.len(), 2, "{case}");
    assert_eq!(report.units[1].audited_from, 5_000, "{case}");
    assert!(report.passed(), "{case}");
    let lines = report.lines();
    assert!(!lines.iter().any(|l| l.contains("not judged")), "{case}");
}

/// Two files had one inode number, one after the other, and each was renamed to the same
/// name before all of it was read. What is between the two reads there was read under the
/// first name, and is archived. The rows of this name do not show it, and the audit does
/// not pass. It says so on purpose: a file that was written over in place can leave the
/// same rows when the range is lost.
#[test]
fn a_range_that_was_archived_under_an_earlier_name_is_not_passed_over() {
    for (kind, same_page) in KINDS.into_iter().flat_map(|k| [(k, true), (k, false)]) {
        let (first, mut second) = (content(b'o', 4_500), content(b'n', 4_800));
        if !same_page {
            second[0] = b'n';
        }
        let mut ledger = Ledger::default();
        ledger.made(Some(1));
        ledger.read(kind, &first, (0, 9_000), Committed, false);
        ledger.read(kind, &first, (9_000, 9_500), Committed, false);
        ledger.made(Some(2));
        ledger.read(kind, &second, (0, 9_600), Committed, false);
        ledger.read(kind, &second, (9_600, 9_800), Committed, false);
        for row in [0, 2] {
            let row = &mut ledger.0[row];
            for marker in [&mut row.progress_start, &mut row.progress_end] {
                match marker {
                    ProgressMarker::File { path, .. }
                    | ProgressMarker::SyslogSpool { path, .. } => *path = "/now.log".into(),
                    ProgressMarker::Kafka { .. } => unreachable!(),
                }
            }
        }
        let report = ledger.report();
        let case = format!("{kind:?}, {same_page}: {:#?}", report.units);
        assert!(!report.passed(), "{case}");
        let of_unit = |unit: &&UnitReport| unit.unit.to_string().contains("/a.log");
        let gaps = report.units.iter().filter(of_unit);
        let gaps = gaps.flat_map(|unit| &unit.unexplained_holes);
        let gaps: Vec<_> = gaps.map(|gap| (gap.start, gap.end)).collect();
        if same_page {
            assert_eq!(gaps, [(9_500, 9_600)], "{case}");
        } else {
            assert_eq!(undecided(&report), [(9_500, 9_600, vec![])], "{case}");
            assert_eq!(report.verdict(), "coverage audit UNDECIDED", "{case}");
        }
    }
}

/// Of a content of which nothing is committed yet, a range without a row is not named,
/// though it can be lost. It is once something above it is committed.
#[test]
fn a_range_without_a_row_waits_for_a_commit_above_it() {
    let (first, second) = (content(b'o', 4_000), content(b'n', 3_000));
    let mut ledger = Ledger::default();
    ledger.read(Kind::File, &first, (0, 9_000), Committed, false);
    ledger.read(Kind::File, &second, (0, HEAD), Verified, false);
    ledger.read(Kind::File, &second, (7_000, 8_000), Verified, true);
    assert!(ledger.report().passed(), "{:#?}", ledger.report().units);
    let mut told = Vec::new();
    audit_with(ledger.0.clone(), |report, ranges| {
        told.push((report.is_some(), ranges.to_vec()));
    });
    assert_eq!(told, [(false, vec![(5_000, 7_000)])]);
    ledger.0[2].state = Committed;
    let report = ledger.report();
    assert!(!report.passed(), "{:#?}", report.units);
}

/// Of a file that was read from byte 0 once, a range without a row is a gap, and that
/// is all that is said of it. So it is where the rows tell the contents apart.
#[test]
fn a_range_without_a_row_is_listed_once() {
    let (first, second) = (content(b'o', 4_000), content(b'n', 4_000));
    let mut once = Ledger::default();
    once.read(Kind::File, &first, (0, HEAD), Committed, false);
    once.read(Kind::File, &first, (7_000, 9_000), Committed, false);
    let mut told = Ledger::default();
    told.made(Some(1));
    told.read(Kind::File, &first, (0, 9_000), Superseded, false);
    told.read(Kind::File, &first, (0, 9_000), Committed, false);
    told.made(Some(2));
    told.read(Kind::File, &second, (0, HEAD), Committed, false);
    told.read(Kind::File, &second, (7_000, 9_000), Committed, false);
    for (ledger, contents) in [(once, 1), (told, 2)] {
        let report = ledger.report();
        assert_eq!(report.units.len(), contents, "{:#?}", report.units);
        assert!(undecided(&report).is_empty(), "{:#?}", report.units);
        let gaps = &report.units[contents - 1].unexplained_holes;
        let gaps: Vec<_> = gaps.iter().map(|gap| (gap.start, gap.end)).collect();
        assert_eq!(gaps, [(5_000, 7_000)], "{:#?}", report.units);
    }
}

/// The audit against what was archived of each byte of each content. A file is
/// written over in place, put back, or replaced by one that gets its inode number;
/// ranges fail in several lengths, and are left behind, with later lines archived
/// above them. The rows are of this release, or the first ones, or all, are of one that
/// did not record when a file was made. Each kind of line that the audit prints is
/// compared:
///
/// - a byte that is in no object is named, for each failed batch that read it;
/// - a hole names no batch whose bytes there are archived beyond a doubt, and
///   neither does a pending range;
/// - nothing is unexplained, nothing unproven, and nothing without a row: no row is
///   missing, and every content is read from byte 0.
///
/// From some ledgers a committed row was removed that lies between others: a range that
/// failed before its row was written, and that a start then skipped, leaves such a
/// ledger. If no other row read its bytes, a line is over them, and the audit does not
/// pass. The rows after it can be placed with another content, so where the audit fails,
/// the other lines are not compared.
#[test]
fn the_audit_agrees_with_what_was_archived() {
    let mut met = Met::default();
    // How often, and the first two.
    let mut wrong: BTreeMap<&str, (usize, Vec<String>)> = BTreeMap::new();
    for (upgraded, seed) in histories() {
        let (mut written, old) = history(upgraded, seed, &mut met);
        written.compare();
        met.both += usize::from((1..written.rows.len()).contains(&old));
        let report = written.ledger.report();
        let id = |nth: usize| written.ledger.0[nth].batch_id.clone();
        let mut cuts: Vec<usize> = written.rows.iter().flat_map(|r| [r.from, r.to]).collect();
        let removed = written.removed.as_ref();
        cuts.extend(removed.into_iter().flat_map(|row| [row.from, row.to]));
        cuts.sort_unstable();
        cuts.dedup();
        let mut say = |what: &'static str, byte: usize, row: &str| {
            let (times, first) = wrong.entry(what).or_default();
            *times += 1;
            if first.len() == 2 {
                return;
            }
            let rows = written.rows.iter().enumerate().map(|(nth, row)| {
                let ReadRow {
                    epoch, from, to, ..
                } = row;
                let (state, digest) = (row.state, row.has_digest);
                let object = written.ledger.0[nth].object_sha256.is_some();
                let id = id(nth);
                format!("  {id} content {epoch} {from}..{to} {state:?} {digest} {object}\n")
            });
            let rows: String = rows.collect();
            let units = &report.units;
            first.push(format!(
                "ledger {seed}, {upgraded:?} {old}: {what}: byte {byte} {row}\n{rows}{units:#?}"
            ));
        };
        let has = |hole: &Hole, byte: usize| (hole.start..hole.end).contains(&(byte as u64));
        // Without that row the ones after it cannot all be placed. The audit fails.
        let is_misplaced = removed.is_some() && !report.passed();
        // Of the bytes of that row that no other one read: whether a line is over any.
        let (mut gone, mut is_gap_seen) = (None, false);
        for byte in cuts {
            let units = || report.units.iter();
            for (nth, row) in written.rows.iter().enumerate() {
                if row.state == Committed || !(row.from..row.to).contains(&byte) {
                    continue;
                }
                let (id, is_in) = (id(nth), |hole: &&Hole| has(hole, byte));
                let names = |hole: &Hole| hole.failed_batches.contains(&id);
                let is_hole = units()
                    .flat_map(|unit| &unit.failed_holes)
                    .filter(is_in)
                    .any(names);
                let is_undecided = units()
                    .flat_map(|unit| &unit.undecided)
                    .filter(is_in)
                    .any(names);
                let is_pending = units().flat_map(|unit| &unit.pending).any(|range| {
                    range.batch_id == id && (range.start..range.end).contains(&(byte as u64))
                });
                let is_named = is_hole || is_undecided || is_pending;
                if !written.is_archived(row, byte) && !is_named && !is_misplaced {
                    say("not named", byte, &id);
                }
                // Ranges that touch are one hole, with the batches of all of them.
                let lost_too = (0..written.rows.len()).any(|nth| {
                    let other = &written.rows[nth];
                    other.state != Committed
                        && (other.from..other.to).contains(&byte)
                        && !written.is_shown(nth, byte)
                });
                if written.is_shown(nth, byte) && is_hole && !lost_too && !is_misplaced {
                    say("named, and archived", byte, &id);
                }
                if written.is_shown(nth, byte) && is_pending {
                    say("pending, and archived", byte, &id);
                }
            }
            let mut unexplained = units().flat_map(|unit| &unit.unexplained_holes);
            let is_unexplained = unexplained.any(|hole| has(hole, byte));
            if is_unexplained && removed.is_none() {
                say("unexplained, and there is a row", byte, "");
            }
            let mut unproven = units().flat_map(|unit| &unit.unproven);
            let is_unproven = unproven.any(|hole| has(hole, byte));
            if is_unproven && removed.is_none() {
                say("unproven, and read from byte 0", byte, "");
            }
            let without_a_row = |hole: &&Hole| hole.reason == Some(HoleReason::NoRow);
            let mut without_a_row = units()
                .flat_map(|unit| &unit.undecided)
                .filter(without_a_row);
            if without_a_row.any(|hole| has(hole, byte)) && removed.is_none() {
                say("without a row, and there is one", byte, "");
            }
            let Some(row) = removed.filter(|row| (row.from..row.to).contains(&byte)) else {
                continue;
            };
            let is_read_again = written.rows.iter().any(|by| {
                let (from, to) = (by.from.max(row.from), by.to.min(row.to));
                (from..to).contains(&byte)
                    && written.bytes(by, from, to) == written.bytes(row, from, to)
            });
            if is_read_again {
                continue;
            }
            gone = gone.or(Some(byte));
            let mut holes =
                units().flat_map(|unit| unit.failed_holes.iter().chain(&unit.undecided));
            let is_in_a_hole = holes.any(|hole| has(hole, byte));
            let mut pending = units().flat_map(|unit| &unit.pending);
            let is_pending = pending.any(|of| (of.start..of.end).contains(&(byte as u64)));
            is_gap_seen |= is_unexplained || is_unproven || is_in_a_hole || is_pending;
        }
        if let Some(byte) = gone {
            if !is_gap_seen {
                say("a row is gone, and nothing says so", byte, "");
            }
            if report.passed() {
                say("a row is gone, and the audit passes", byte, "");
            }
        }
        met.gone += usize::from(gone.is_some());
        for (nth, row) in written.rows.iter().enumerate() {
            let is_failed = row.state != Committed;
            let mut others = written.rows.iter();
            let in_own = |by: &ReadRow| by.epoch == row.epoch && written.holds(by, row, row.from);
            let above =
                |by: &ReadRow| by.epoch == row.epoch && by.state == Committed && by.from >= row.to;
            let is_elsewhere = is_failed
                && written.is_shown(nth, row.from)
                && !others.clone().any(in_own)
                && others.clone().any(above);
            met.elsewhere += usize::from(is_elsewhere);
            let is_longer = others.any(|by| {
                by.epoch == row.epoch
                    && by.state != Committed
                    && by.from == row.from
                    && by.to > row.to
            });
            met.longer += usize::from(is_elsewhere && is_longer);
        }
    }
    println!("{met:#?}");
    for (times, first) in wrong.values() {
        println!("{times} times, the first:\n{}", first.join("\n"));
    }
    let wrong: Vec<_> = wrong.iter().map(|(what, of)| (what, of.0)).collect();
    assert!(wrong.is_empty(), "{wrong:?}");
    let Met {
        left_behind,
        archived_later,
        same_length,
        other_length,
        put_back,
        new_file,
        overlaps,
        removed,
        gone,
        elsewhere,
        longer,
        both,
    } = met;
    let often = [
        left_behind,
        archived_later,
        same_length,
        other_length,
        put_back,
    ];
    assert!(often.iter().all(|n| *n > 900), "{often:?}");
    let often = [new_file, overlaps, removed];
    assert!(often.iter().all(|n| *n > 900), "{often:?}");
    assert!(elsewhere > 150 && longer > 45, "{elsewhere}, {longer}");
    assert!(gone > 1_500 && both > 9_000, "{gone}, {both}");
}

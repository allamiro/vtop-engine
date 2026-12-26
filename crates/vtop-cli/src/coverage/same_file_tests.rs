//! Two files with one path, one inode number and the same first page: the rows
//! of one do not archive a range of the other.
//!
//! The rows are made from the bytes of the files, so that each records what the
//! engine would have: the first page, the page below the end and the digest.

use super::scan_tests::Numbers;
use super::*;
use vtop_core::checksum::PrefixChain;
use vtop_core::types::TelemetryFormat;
use BatchState::{ReplayRequired, SourceCommitted as Committed, Superseded};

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
/// failed ranges is undecided: the next audit tells.
#[test]
fn a_file_whose_hashes_were_not_kept_is_not_taken_for_covered() {
    let bytes = content(b'o', 7_000);
    let mut ledger = Ledger::default();
    ledger
        .made(Some(1))
        .read(Kind::File, &bytes, (0, 9_000), Superseded, false)
        .read(Kind::File, &bytes, (0, 9_000), Committed, false);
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
/// of which nothing is archived is not listed at all, as before.
///
/// If the rows say when their files were made, nothing that is archived is named.
#[test]
fn no_lost_byte_is_left_unnamed() {
    // Without the times nothing shows that a spool is read on, so none is.
    for (says_when, reads_on) in [(false, false), (true, false), (true, true)] {
        generated_files(says_when, reads_on);
    }
}

fn generated_files(says_when: bool, reads_on: bool) {
    let (mut lost_ranges, mut named_undecided, mut read_on) = (0, 0, 0);
    for seed in 0..3_000_u64 {
        let mut numbers = Numbers(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let kind = numbers.pick(&KINDS);
        let head = numbers.pick(&[0, 10, 4_096, 5_000, 70_000]);
        let mut ledger = Ledger::default();
        // For each file: the rows it failed, and what was archived of it.
        let mut files: Vec<(Vec<u8>, Vec<_>, Vec<(usize, usize)>)> = Vec::new();
        for file in 0..1 + numbers.below(3) {
            ledger.made(says_when.then_some(file as u32));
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
            if let Some((last, _, archived)) = files.last().filter(|_| reads_on) {
                let through = archived.iter().map(|(_, to)| *to).max().unwrap_or(0);
                if through > 0 && bytes.get(..through) == last.get(..through) {
                    at = through;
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
            files.push((bytes, failed, archived));
        }
        let report = ledger.report();
        for (nth, (bytes, failed, archived)) in files.iter().enumerate() {
            for (row, from, to) in failed {
                let id = format!("b{row}");
                let is_open = ledger.0[*row].state == ReplayRequired;
                let (mut named, mut waits) = (Vec::new(), Vec::new());
                for unit in &report.units {
                    let holes = unit.failed_holes.iter().chain(&unit.undecided);
                    let holes = holes.filter(|hole| hole.failed_batches.contains(&id));
                    named.extend(holes.map(|hole| (hole.start, hole.end)));
                    let pending = unit.pending.iter().filter(|range| range.batch_id == id);
                    waits.extend(pending.map(|range| (range.start, range.end)));
                    let mine = |hole: &&Hole| hole.failed_batches.contains(&id);
                    named_undecided += unit.undecided.iter().filter(mine).count();
                }
                let lost = |byte: &usize| !archived.iter().any(|(a, b)| (*a..*b).contains(byte));
                for byte in [*from, to - 1].iter().filter(|byte| !lost(byte)) {
                    let byte = *byte as u64;
                    let is_named = named.iter().any(|(a, b)| (*a..*b).contains(&byte));
                    assert!(
                        !is_named || !says_when,
                        "ledger {seed}: byte {byte} of file {nth}, row {id}, is archived: \
                         {report:#?}"
                    );
                }
                // The ends of a stretch are enough: every range is a part of
                // the file's own cuts.
                for byte in [*from, to - 1].iter().filter(|byte| lost(byte)) {
                    lost_ranges += 1;
                    // Under a later file's rows it is a finding. Before that
                    // the range may be waiting, for all that the rows say.
                    let is_covered = files[nth + 1..].iter().any(|(_, _, archived)| {
                        archived.iter().any(|(a, b)| (*a..*b).contains(byte))
                    });
                    let byte = *byte as u64;
                    let holds = |(a, b): &(u64, u64)| (*a..*b).contains(&byte);
                    let is_named = named.iter().any(holds)
                        || !is_covered
                            && is_open
                            && (waits.iter().any(holds) || archived.is_empty());
                    // Another file has the same bytes there.
                    let has_them = |(at, other): (usize, &Vec<u8>)| {
                        at != nth && other.get(*from..*to) == Some(&bytes[*from..*to])
                    };
                    let is_shared = files.iter().map(|file| &file.0).enumerate().any(has_them);
                    // Nothing was archived at the path at all.
                    let is_judged = !report.units.is_empty();
                    assert!(
                        is_named || is_shared || !is_judged,
                        "ledger {seed}: byte {byte} of file {nth}, row {id}: {report:#?}"
                    );
                }
            }
        }
    }
    assert!(lost_ranges > 500, "{lost_ranges}");
    assert!(named_undecided > 100, "{named_undecided}");
    assert_eq!(read_on > 100, reads_on, "{read_on}");
}

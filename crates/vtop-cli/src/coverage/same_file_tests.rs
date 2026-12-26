//! Two files with one path, one inode number and the same first page: the rows
//! of one do not archive a range of the other.
//!
//! The rows are made from the bytes of the files, so that each records what the
//! engine would have: the first page, the page below the end and the digest.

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

/// The rows of one ledger, each created after the one before.
#[derive(Default)]
struct Ledger(Vec<BatchRecord>);

impl Ledger {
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
            },
        };
        let (start, end) = (marker(from), marker(to));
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

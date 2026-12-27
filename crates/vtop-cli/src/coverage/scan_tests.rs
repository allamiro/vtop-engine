//! The audit that reads a row at a time (#736), against the one that held
//! every row (`reference.rs`), and against a ledger that changes under it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use vtop_core::types::TelemetryFormat;
use vtop_state::{BatchPatch, SqliteStateStore};
use vtop_upload::{
    ObjectChecksum, ObjectHead, StoredManifest, StoredObject, UploadBackend, VerificationResult,
};

use super::reference::Printed;
use super::*;

/// A fixed sequence of numbers: the same ledgers in every run.
pub(super) struct Numbers(pub(super) u64);

impl Numbers {
    pub(super) fn below(&mut self, limit: u64) -> u64 {
        // The generator of Knuth's MMIX; the high bits are the good ones.
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % limit
    }

    pub(super) fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    pub(super) fn pick<T: Clone>(&mut self, from: &[T]) -> T {
        from[self.below(from.len() as u64) as usize].clone()
    }
}

const STATES: [BatchState; 12] = [
    BatchState::Discovered,
    BatchState::Batching,
    BatchState::Sealed,
    BatchState::Compressed,
    BatchState::Checksummed,
    BatchState::ObjectUploaded,
    BatchState::ManifestUploaded,
    BatchState::Verified,
    BatchState::SourceCommitted,
    BatchState::Failed,
    BatchState::ReplayRequired,
    BatchState::Superseded,
];

/// The first bytes of a file, one of two contents, over one of a few lengths.
fn fingerprint(numbers: &mut Numbers) -> Option<ContentFingerprint> {
    (!numbers.one_in(3)).then(|| ContentFingerprint {
        len: numbers.pick(&[10, 20, 4096]),
        sha256: numbers.pick(&["ab", "ab", "ab", "cd"]).repeat(32),
    })
}

/// A file or spool marker. Few paths, few inodes and short ranges, so that
/// rows meet: in one file, across a rotation, and in a reused inode.
fn file_marker(
    numbers: &mut Numbers,
    spool: bool,
    start_byte: u64,
    end_byte: u64,
) -> ProgressMarker {
    let path = numbers
        .pick(&["/a.log", "/a.log", "/a.log", "/b.log"])
        .to_owned();
    let inode = numbers.pick(&[Some(7), Some(7), Some(7), Some(8), None]);
    // Most reads see a file that holds what they read; some see it shorter
    // than an earlier read already was, which starts a generation (#573).
    let size = numbers.pick(&[1 << 20, 1 << 20, 1 << 20, end_byte, 5, 0]);
    let content_fingerprint = fingerprint(numbers);
    // #620: what the bytes under the read position were. The audit does not
    // judge by it, so a difference in it alone must change nothing.
    let tail_fingerprint = fingerprint(numbers);
    if spool {
        ProgressMarker::SyslogSpool {
            spool_id: "spool".into(),
            path,
            inode,
            start_byte,
            end_byte,
            received_time_start: None,
            received_time_end: None,
            file_size: (!numbers.one_in(4)).then_some(size),
            content_fingerprint,
            born: None,
        }
    } else {
        ProgressMarker::File {
            path,
            inode,
            start_byte,
            end_byte,
            file_size: size,
            mtime: String::new(),
            content_fingerprint,
            tail_fingerprint,
            ctime: None,
            prefix_digest: None,
            born: None,
        }
    }
}

fn kafka_marker(numbers: &mut Numbers, start_offset: i64, end_offset: i64) -> ProgressMarker {
    ProgressMarker::Kafka {
        topic: numbers.pick(&["t", "t", "u"]).into(),
        partition: numbers.pick(&[0, 0, 1]),
        start_offset,
        end_offset,
        consumer_group: numbers.pick(&["g", "g", "h"]).into(),
        topic_id: None,
    }
}

/// A window's first and last read. Now and then the two name different files
/// (a rotation), different kinds of source, an empty range, or an offset no
/// partition has.
fn markers(numbers: &mut Numbers) -> (ProgressMarker, ProgressMarker) {
    let start = numbers.below(12) * 10;
    let middle = start + numbers.below(2) * 10;
    let end = middle + numbers.below(4) * 10;
    let kind = numbers.below(5);
    let marker = |numbers: &mut Numbers, kind: u64, from: u64, to: u64| {
        if kind == 0 {
            let from = i64::try_from(from).unwrap() - i64::from(numbers.one_in(30)) * 200;
            kafka_marker(numbers, from, i64::try_from(to).unwrap() - 1)
        } else {
            file_marker(numbers, kind == 1, from, to)
        }
    };
    let last = marker(numbers, kind, middle, end);
    if numbers.one_in(3) {
        // Another file, or another read of the same one, at the start.
        let kind = if numbers.one_in(20) { 4 - kind } else { kind };
        return (marker(numbers, kind, start, middle), last);
    }
    // One read, or several of one file: the first marker names the last's.
    let mut first = last.clone();
    match &mut first {
        ProgressMarker::Kafka { start_offset, .. } => {
            *start_offset -= i64::try_from(middle - start).unwrap();
        }
        ProgressMarker::File {
            start_byte,
            end_byte,
            ..
        }
        | ProgressMarker::SyslogSpool {
            start_byte,
            end_byte,
            ..
        } => {
            *end_byte = *start_byte;
            *start_byte = start;
        }
    }
    (first, last)
}

/// A ledger in the order the store lists it, and the rows of its digests.
pub(super) struct Generated {
    pub(super) ledger: Vec<BatchRecord>,
    pub(super) digested: Vec<BatchRecord>,
}

pub(super) fn generate(seed: u64) -> Generated {
    let mut numbers = Numbers(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    // Some ledgers have rows created together, some a time nobody can read.
    let instants = numbers.pick(&[4, 1_000_000]);
    let unreadable = numbers.one_in(4);
    let count = numbers.below(40);
    let rows: Vec<BatchRecord> = (0..count)
        .map(|i| {
            let (progress_start, progress_end) = markers(&mut numbers);
            let at = numbers.below(instants);
            let created_at = match numbers.below(20) {
                0 if unreadable => "yesterday".to_owned(),
                // The same instants, written as another release might have.
                1 => format!("2026-01-01T02:{:02}:{:02}+02:00", (at / 60) % 60, at % 60),
                _ => format!(
                    "2026-01-01T00:{:02}:{:02}.{at:09}Z",
                    (at / 60) % 60,
                    at % 60
                ),
            };
            let state = if numbers.one_in(2) {
                BatchState::SourceCommitted
            } else {
                numbers.pick(&STATES)
            };
            BatchRecord {
                batch_id: format!("batch-{i}"),
                tenant: "t".into(),
                source_type: progress_end.source_type(),
                source_name: numbers.pick(&["one", "two"]).into(),
                format: TelemetryFormat::Raw,
                state,
                progress_start,
                progress_end,
                object_uri: numbers.pick(&[
                    None,
                    Some(String::new()),
                    Some(format!("s3://b/shared-{}", i % 5)),
                    Some(format!("s3://b/{i}")),
                ]),
                manifest_uri: (!numbers.one_in(8)).then(|| format!("s3://b/{i}.manifest")),
                object_sha256: None,
                manifest_sha256: None,
                manifest_version_id: None,
                object_size_bytes: numbers.pick(&[None, Some(10), Some(11), Some(-1)]),
                verification_class: None,
                sealed_at: None,
                record_count: Some(1),
                error_message: None,
                owner: None,
                lease_expires_at: None,
                updated_at: created_at.clone(),
                created_at,
                resume: None,
            }
        })
        .collect();
    // Some rows are in a digest only, some in the ledger too (a crash between
    // the two steps of a prune), some in two digests, and a digest's copy may
    // be of another state than the ledger's.
    let mut ledger = Vec::new();
    let mut digested = Vec::new();
    let prunes = numbers.one_in(2);
    for row in rows {
        if prunes && numbers.one_in(3) {
            let mut copy = row.clone();
            if numbers.one_in(4) {
                copy.state = numbers.pick(&STATES);
            }
            digested.push(copy.clone());
            if numbers.one_in(4) {
                digested.push(copy);
            }
            if numbers.one_in(2) {
                continue;
            }
        }
        ledger.push(row);
    }
    ledger.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    Generated { ledger, digested }
}

fn json<T: Serialize + ?Sized>(value: &T) -> String {
    serde_json::to_string(value).unwrap()
}

/// The files of a ledger that the audit judges otherwise than v0.12.5 did, by
/// their unit at generation 0. A range of them was handed back, and
///
/// - more than one row begins at byte 0, or one does that is not the first, so
///   the rows can be of two files (`same_file_tests` has these), or
/// - there is more than one generation: a failed range of an earlier one is a
///   hole now where it was pending, and one that nothing reads again is a hole
///   where nothing of its generation was archived and it was not listed.
fn judged_otherwise(rows: &[BatchRecord]) -> HashSet<Unit> {
    type Created = Option<chrono::DateTime<chrono::FixedOffset>>;
    let created = |row: &BatchRecord| chrono::DateTime::parse_from_rfc3339(&row.created_at).ok();
    #[derive(Default)]
    struct File<'a> {
        handed_back: bool,
        from_the_start: usize,
        /// The first row above byte 0, and the last one at byte 0.
        above: Option<Created>,
        at_0: Option<Created>,
        read_to: u64,
        pages: HashMap<u64, &'a str>,
        has_another: bool,
    }
    let mut seen = HashSet::new();
    let mut rows: Vec<&BatchRecord> = rows.iter().collect();
    rows.retain(|row| seen.insert(&row.batch_id));
    // As the audit orders them.
    rows.sort_by_cached_key(|row| created(row));
    let mut files: HashMap<Unit, File> = HashMap::new();
    for row in rows {
        for (unit, start, end) in unit_ranges(row) {
            if !unit.contiguous() || start >= end {
                continue;
            }
            let (size, page) = observed(row, &unit);
            let file = files.entry(unit).or_default();
            file.handed_back |= handed_back(row.state);
            file.from_the_start += usize::from(start == 0);
            if start == 0 {
                file.at_0 = Some(created(row));
            } else {
                file.above.get_or_insert(created(row));
            }
            file.has_another |= size.is_some_and(|size| size > 0 && size < file.read_to);
            file.read_to = file.read_to.max(end);
            if let Some(page) = page {
                let known = file.pages.insert(page.len, &page.sha256);
                file.has_another |= known.is_some_and(|known| known != page.sha256);
            }
        }
    }
    files.retain(|_, file| {
        let after_others = file.above.is_some() && file.at_0 >= file.above;
        file.handed_back && (file.from_the_start > 1 || after_others || file.has_another)
    });
    files.into_keys().collect()
}

/// `units` without those of `files`, and without what v0.12.5 did not look for: the
/// ranges that no row is of, and the bytes below the first row (`same_file_tests` has
/// these). What is said besides is compared.
fn but(files: &HashSet<Unit>, mut units: Vec<UnitReport>) -> Vec<UnitReport> {
    units.retain(|report| !files.contains(&report.unit.clone().at_generation(0)));
    for report in &mut units {
        report.undecided.retain(|hole| !is_without_a_row(hole));
        report.not_judged_below = None;
    }
    units
}

fn is_without_a_row(hole: &Hole) -> bool {
    hole.reason == Some(HoleReason::NoRow)
}

/// The verdict and the unreferenced objects of 4,000 generated ledgers, from
/// the rows one at a time and from the functions that held them all. The files
/// of [`judged_otherwise`] are left out on both sides, and what [`but`] says.
#[test]
fn the_audit_is_the_same_function_as_before() {
    // How often each shape was in a ledger: a generator that stopped making
    // one would leave this test passing without it.
    let mut shapes: BTreeMap<&str, usize> = BTreeMap::new();
    let mut without_a_row = 0;
    for seed in 0..4_000 {
        let Generated { ledger, digested } = generate(seed);
        let all: Vec<BatchRecord> = ledger.iter().chain(&digested).cloned().collect();
        let expected = reference::audit(all.clone());
        let otherwise = judged_otherwise(&all);
        let expected = but(&otherwise, expected);

        let mut numbers = Numbers(seed);
        let options = OrphanOptions {
            limit: numbers.pick(&[0, 1, 2, 200]),
            after: numbers.pick(&[None, None, Some("s3://b/3".into()), Some("s3://c".into())]),
        };
        let mut scan = LedgerScan::default();
        for row in &ledger {
            scan.ledger_row(row);
        }
        assert_eq!(scan.ledger_rows(), ledger.len());
        let (units, unreferenced, committed) = scan.finish(&digested, &options);
        let mut holes = units.iter().flat_map(|report| &report.undecided);
        without_a_row += usize::from(holes.any(is_without_a_row));
        let units = but(&otherwise, units);
        assert_eq!(json(&units), json(&expected), "ledger {seed}, by row");
        assert_eq!(
            committed.len(),
            ledger
                .iter()
                .filter(|row| row.state == BatchState::SourceCommitted)
                .count()
        );
        assert_eq!(
            json(&but(&otherwise, audit(all.clone()))),
            json(&expected),
            "ledger {seed}, from a list"
        );
        let objects = json(&reference::orphans(&all, &options));
        assert_eq!(json(&unreferenced), objects, "ledger {seed}, by row");
        assert_eq!(
            json(&orphans(&all, &options)),
            objects,
            "ledger {seed}, from a list"
        );

        let mut saw = |shape, seen: bool| *shapes.entry(shape).or_default() += usize::from(seen);
        let some = |of: fn(&UnitReport) -> bool| expected.iter().any(of);
        saw(
            "a failed range never archived (#552)",
            some(|u| !u.failed_holes.is_empty()),
        );
        saw(
            "a gap nothing names (#558)",
            some(|u| !u.unexplained_holes.is_empty()),
        );
        saw(
            "an unproven stretch (#573)",
            some(|u| !u.unproven.is_empty()),
        );
        saw("a pending range", some(|u| !u.pending.is_empty()));
        saw("a duplicate", some(|u| u.duplicated > 0));
        saw("a unit without an inode", some(|u| u.not_judged.is_some()));
        saw(
            "a second generation (#573, #578)",
            some(|u| u.unit.generation() > 0),
        );
        saw(
            "a digest row still in the ledger",
            digested
                .iter()
                .any(|row| ledger.iter().any(|kept| kept.batch_id == row.batch_id)),
        );
        saw(
            "rows created together",
            ledger
                .windows(2)
                .any(|w| w[0].created_at == w[1].created_at),
        );
        saw(
            "an unreferenced object",
            objects != json(&OrphanReport::default()),
        );
    }
    println!("{without_a_row} ledgers with a range that no row is of");
    assert!(without_a_row > 0);
    for (shape, ledgers) in shapes {
        assert!(ledgers >= 100, "{shape}: in {ledgers} of 4,000 ledgers");
    }
}

/// Text and JSON, byte for byte, of the same ledgers.
#[test]
fn the_report_is_printed_as_before() {
    let mut longest = 0;
    for seed in 0..500 {
        let Generated { ledger, digested } = generate(seed);
        let all: Vec<BatchRecord> = ledger.iter().chain(&digested).cloned().collect();
        let finding =
            StorageFinding::of("b".into(), "s3://b/\n  \"units\": []".into(), "gone".into());
        let mut numbers = Numbers(seed);
        let report = AuditReport {
            ledger_rows: ledger.len(),
            digest_rows: digested.len(),
            digest_files: 1,
            units: but(&judged_otherwise(&all), audit(all.clone())),
            storage: numbers.pick(&[None, Some(Vec::new()), Some(vec![finding.clone(), finding])]),
            storage_incomplete: None,
            orphans: orphans(&all, &OrphanOptions::default()),
            allow_undecided: false,
        };
        longest = longest.max(report.units.len());
        assert_eq!(report.lines(), Printed(&report).lines(), "ledger {seed}");
        let expected = crate::report::pretty(&report).unwrap();
        let mut printed = String::new();
        report
            .write_json(&mut |text| {
                printed.push_str(text);
                Ok(())
            })
            .unwrap();
        assert_eq!(printed, expected, "ledger {seed}");
    }
    assert!(longest > 5, "no report has more than {longest} units");
}

// ---- A ledger that changes while it is audited ------------------------------

/// A ledger file, and a digest directory beside it.
struct Files {
    dir: tempfile::TempDir,
}

/// One 10-byte window of `/a.log` as [`Files::save`] writes it.
fn window(id: &str, start: u64, minute: u32) -> BatchRecord {
    let marker = |end_byte| ProgressMarker::File {
        path: "/a.log".into(),
        inode: Some(7),
        start_byte: start,
        end_byte,
        file_size: 1 << 20,
        mtime: String::new(),
        content_fingerprint: None,
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: None,
        born: None,
    };
    let created_at = format!("2026-01-01T00:{minute:02}:00.000000000+00:00");
    BatchRecord {
        batch_id: id.into(),
        tenant: "t".into(),
        source_type: SourceType::File,
        source_name: "s".into(),
        format: TelemetryFormat::Raw,
        state: BatchState::Batching,
        progress_start: marker(start),
        progress_end: marker(start + 10),
        object_uri: Some(format!("s3://b/{id}")),
        manifest_uri: Some(format!("s3://b/{id}.manifest")),
        object_sha256: None,
        manifest_sha256: None,
        manifest_version_id: None,
        object_size_bytes: Some(10),
        verification_class: None,
        sealed_at: None,
        record_count: Some(1),
        error_message: None,
        owner: None,
        lease_expires_at: None,
        updated_at: created_at.clone(),
        created_at,
        resume: None,
    }
}

impl Files {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn digests(&self) -> PathBuf {
        self.dir.path().join("digests")
    }

    async fn open(&self) -> SqliteStateStore {
        let url = format!("sqlite://{}", self.dir.path().join("state.db").display());
        SqliteStateStore::connect(&url).await.unwrap()
    }

    /// `[0, 30)` archived, and its middle read once more, which failed. A prune
    /// deletes `a` and `retry`; `c` is the file's newest commit and `once-more`
    /// is not committed, so both stay. (An older failed row would keep `retry`,
    /// as the proof that its range was archived since.) Without `retry`, from
    /// the ledger or from a digest, `once-more` is a range that failed and was
    /// never archived.
    async fn with_a_retried_range() -> (Self, SqliteStateStore) {
        let files = Self::new();
        let store = files.open().await;
        for (row, committed) in [
            (window("a", 0, 1), true),
            (window("once-more", 10, 4), false),
            (window("retry", 10, 3), true),
            (window("c", 20, 4), true),
        ] {
            store.save_batch_state(&row).await.unwrap();
            if !committed {
                store.mark_failed(&row.batch_id, "test").await.unwrap();
                continue;
            }
            for state in [
                BatchState::Sealed,
                BatchState::Compressed,
                BatchState::Checksummed,
                BatchState::ObjectUploaded,
                BatchState::ManifestUploaded,
                BatchState::Verified,
                BatchState::SourceCommitted,
            ] {
                store
                    .update_batch_state(&row.batch_id, state, &BatchPatch::default())
                    .await
                    .unwrap();
            }
        }
        (files, store)
    }

    async fn commit(&self, store: &SqliteStateStore, id: &str) {
        store.save_batch_state(&window(id, 30, 5)).await.unwrap();
        store
            .execute_raw("UPDATE batches SET state = 'source_committed' WHERE state = 'batching'")
            .await
            .unwrap();
    }

    async fn prune(&self, store: &dyn StateStore) {
        let future = "2100-01-01T00:00:00+00:00";
        let (deleted, digest) = prune_with_digest(store, future, 100, &self.digests())
            .await
            .unwrap();
        assert_eq!((deleted, digest.is_some()), (2, true), "a and retry");
    }

    /// [`Self::prune`] by another process, to the end, from inside a read.
    fn prune_beside(&self) {
        std::thread::scope(|scope| {
            scope.spawn(|| {
                tokio::runtime::Runtime::new()
                    .unwrap()
                    .block_on(async { self.prune(&self.open().await).await });
            });
        });
    }
}

/// `retry`'s row leaves the ledger while the audit runs. Whenever that is,
/// the row is in what the audit read of the ledger or in a digest it reads
/// after, and the verdict is the one from before the prune.
#[tokio::test]
async fn a_prune_during_the_audit_does_not_change_the_verdict() {
    let options = OrphanOptions::default();
    let clean = |report: &AuditReport| {
        assert!(report.passed(), "{:?}", report.lines());
        assert_eq!(report.units.len(), 1);
        let unit = &report.units[0];
        assert_eq!((unit.audited_from, unit.committed_through), (0, 30));
        (unit.committed, report.ledger_rows, report.digest_rows)
    };

    // The verdict to keep, and the one a lost row would give.
    let (files, store) = Files::with_a_retried_range().await;
    let (before, _) = audit_ledger(&store, &files.digests(), &options)
        .await
        .unwrap();
    assert_eq!(clean(&before), (3, 4, 0));
    files.prune(&store).await;
    let nowhere = files.dir.path().join("no-digests");
    let (blind, _) = audit_ledger(&store, &nowhere, &options).await.unwrap();
    assert!(!blind.passed(), "the prune took nothing the audit needs");
    // After the prune: `c` and `once-more` in the ledger, the rest digested.
    let (after, _) = audit_ledger(&store, &files.digests(), &options)
        .await
        .unwrap();
    assert_eq!(clean(&after), (3, 2, 2));

    // In the middle of the read of the ledger.
    let (files, store) = Files::with_a_retried_range().await;
    let mut scan = LedgerScan::default();
    store
        .for_each_batch(&mut |row| {
            if scan.ledger_rows() == 0 {
                files.prune_beside();
            }
            scan.ledger_row(&row);
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(store.list_batches().await.unwrap().len(), 2, "pruned");
    let (during, _) = judge(scan, Digests::read(&files.digests()).unwrap(), &options);
    assert_eq!(clean(&during), (3, 4, 2), "each row counted once");
    assert_eq!(json(&during.units), json(&before.units));

    // Between the end of that read and the digests.
    let (files, store) = Files::with_a_retried_range().await;
    let mut scan = LedgerScan::default();
    store
        .for_each_batch(&mut |row| {
            scan.ledger_row(&row);
            Ok(())
        })
        .await
        .unwrap();
    files.prune(&store).await;
    let (between, _) = judge(scan, Digests::read(&files.digests()).unwrap(), &options);
    assert_eq!(clean(&between), (3, 4, 2), "each row counted once");
    assert_eq!(json(&between.units), json(&before.units));
}

/// "Could not read the ledger" is never a verdict on it.
#[tokio::test]
async fn a_ledger_that_cannot_be_read_to_its_end_gives_no_report() {
    let (files, store) = Files::with_a_retried_range().await;
    // The oldest row, so the last one read.
    store
        .execute_raw("UPDATE batches SET state = 'archived_twice' WHERE batch_id = 'a'")
        .await
        .unwrap();
    let error = audit_ledger(&store, &files.digests(), &OrphanOptions::default())
        .await
        .map(|(report, _)| report.lines())
        .unwrap_err()
        .to_string();
    assert!(error.contains("archived_twice"), "{error}");
}

/// What happens to the ledger during a storage check.
#[derive(Clone, Copy, PartialEq)]
enum Meanwhile {
    Prune,
    /// Every later read of the ledger fails.
    LoseLedger,
    /// A digest appears that cannot be read.
    BadDigest,
    /// At every request engines commit three more batches. Ids begin with the
    /// time: one sorts after all there are, and two, of hosts whose clocks
    /// were set back, before and between the audited ones.
    KeepCommitting,
}

/// A store that holds every object at 10 bytes but the `missing` ones, and
/// has something happen at one of its requests.
struct Heads<'a> {
    missing: &'a [&'a str],
    asked: Mutex<Vec<String>>,
    meanwhile: Option<(&'a Files, &'a SqliteStateStore, usize, Meanwhile)>,
    requests: AtomicUsize,
}

impl<'a> Heads<'a> {
    fn new(missing: &'a [&'a str]) -> Self {
        Self {
            missing,
            asked: Mutex::default(),
            meanwhile: None,
            requests: AtomicUsize::new(0),
        }
    }
}

#[async_trait::async_trait]
impl UploadBackend for Heads<'_> {
    async fn head_object(&self, uri: &str) -> Result<ObjectHead, VtopError> {
        let request = self.requests.fetch_add(1, Ordering::SeqCst);
        match self.meanwhile {
            Some((files, store, at, what))
                if at == request || what == Meanwhile::KeepCommitting =>
            {
                match what {
                    Meanwhile::Prune => files.prune(store).await,
                    Meanwhile::LoseLedger => store
                        .execute_raw("ALTER TABLE batches RENAME TO batches_gone")
                        .await
                        .unwrap(),
                    Meanwhile::BadDigest => {
                        std::fs::create_dir_all(files.digests()).unwrap();
                        let bad = files.digests().join("ledger-digest-bad.jsonl");
                        std::fs::write(bad, "{}\n").unwrap();
                    }
                    Meanwhile::KeepCommitting => {
                        for clock in ["later", "0", "b"] {
                            let id = format!("{clock}-{request:06}");
                            files.commit(store, &id).await;
                        }
                    }
                }
            }
            _ => {}
        }
        self.asked.lock().unwrap().push(uri.to_owned());
        if self.missing.contains(&uri) {
            return Err(VtopError::NotFound(uri.to_owned()));
        }
        Ok(ObjectHead {
            uri: uri.to_owned(),
            size_bytes: Some(10),
            etag: None,
            checksum_sha256: None,
            encryption: None,
        })
    }

    async fn put_object(
        &self,
        _: &Path,
        _: &str,
        _: Option<ObjectChecksum<'_>>,
    ) -> Result<StoredObject, VtopError> {
        unreachable!("the audit only asks")
    }
    async fn put_manifest(
        &self,
        _: &Path,
        _: &str,
        _: Option<ObjectChecksum<'_>>,
    ) -> Result<StoredManifest, VtopError> {
        unreachable!("the audit only asks")
    }
    async fn get_object(&self, _: &str) -> Result<Vec<u8>, VtopError> {
        unreachable!("the audit only asks")
    }
    async fn get_object_bounded(&self, _: &str, _: usize) -> Result<Vec<u8>, VtopError> {
        unreachable!("the audit only asks")
    }
    async fn verify_object(
        &self,
        _: &str,
        _: u64,
        _: Option<ObjectChecksum<'_>>,
    ) -> Result<VerificationResult, VtopError> {
        unreachable!("the audit only asks")
    }
    async fn delete_object(&self, _: &str) -> Result<(), VtopError> {
        unreachable!("the audit only asks")
    }
    fn backend_name(&self) -> &'static str {
        "heads"
    }
    fn supports_checksum_verification(&self) -> bool {
        false
    }
    fn supports_multipart(&self) -> bool {
        false
    }
}

async fn storage_check(files: &Files, store: &SqliteStateStore) -> StorageCheck {
    let options = OrphanOptions::default();
    let (_, check) = audit_ledger(store, &files.digests(), &options)
        .await
        .unwrap();
    check
}

/// A prune between two pages deletes a row whose page is still to come, and
/// that row's object is missing. The row is in no page and in no digest read
/// before; the look at the digests after the last page finds it.
#[tokio::test]
async fn a_row_pruned_before_its_page_is_still_asked_about() {
    let run = |digests_elsewhere: bool| async move {
        let (files, store) = Files::with_a_retried_range().await;
        let check = storage_check(&files, &store).await;
        let mut backend = Heads::new(&["s3://b/a", "s3://b/retry"]);
        // The first request: page one is `a`, and `retry` has the last page.
        backend.meanwhile = Some((&files, &store, 0, Meanwhile::Prune));
        let dir = if digests_elsewhere {
            files.dir.path().join("elsewhere")
        } else {
            files.digests()
        };
        let checked = check.run(&backend, &store, &dir, 1).await;
        assert_eq!(store.list_batches().await.unwrap().len(), 2, "pruned");
        assert!(checked.incomplete.is_none(), "{checked:?}");
        checked.findings
    };
    // `a` was found from its page and again from the digest: reported once.
    let found: Vec<(String, String)> = run(false)
        .await
        .into_iter()
        .map(|finding| (finding.batch_id, finding.uri))
        .collect();
    let pair = |id: &str| (id.to_owned(), format!("s3://b/{id}"));
    assert_eq!(found, [pair("a"), pair("retry")]);

    // The digest is not where the audit looks: `retry` was not asked about,
    // and the check says so instead of passing over it.
    let found = run(true).await;
    assert_eq!(found.len(), 2, "{found:?}");
    assert!(found[0].problem.contains("not checked"), "{found:?}");
    assert_eq!(found[1].batch_id, "a");
    // It names no batch, so no script can take a batch id from it.
    let fields = serde_json::to_value(&found).unwrap();
    assert_eq!(fields[0]["kind"], "not_checked");
    assert_eq!(fields[0]["count"], 1);
    assert_eq!(
        (&fields[0]["batch_id"], &fields[0]["uri"]),
        (&"".into(), &"".into())
    );
    let one_row: Vec<&String> = fields[1].as_object().unwrap().keys().collect();
    assert_eq!(one_row, ["batch_id", "problem", "uri"], "as it always was");
}

/// Beside an engine that commits faster than the store answers, the check
/// ends, with the batches the verdict covers and no others.
#[tokio::test]
async fn a_storage_check_beside_a_busy_engine_ends_with_the_audited_batches() {
    let (files, store) = Files::with_a_retried_range().await;
    let check = storage_check(&files, &store).await;
    // Two that were committed after the verdict, the second pruned already.
    files.commit(&store, "later-than-the-audit").await;
    let mut pruned = window("later-and-pruned", 40, 6);
    pruned.state = BatchState::SourceCommitted;
    write_digest(&files.digests(), "2026-01-01T00:00:00+00:00", &[pruned]).unwrap();
    let mut backend = Heads::new(&["s3://b/c"]);
    backend.meanwhile = Some((&files, &store, 0, Meanwhile::KeepCommitting));
    let dir = files.digests();
    let checked = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        check.run(&backend, &store, &dir, 1),
    )
    .await
    .expect("the check follows the engine and does not end");
    assert!(checked.incomplete.is_none(), "{checked:?}");
    let found: Vec<&str> = checked.findings.iter().map(|f| f.uri.as_str()).collect();
    assert_eq!(found, ["s3://b/c"]);
    let mut asked = backend.asked.lock().unwrap().clone();
    asked.sort();
    let audited =
        ["a", "c", "retry"].map(|id| [format!("s3://b/{id}"), format!("s3://b/{id}.manifest")]);
    assert_eq!(asked, audited.concat());
    assert!(
        store.list_batches().await.unwrap().len() > 4,
        "none was committed"
    );
}

/// The ledger, or the digests, cannot be read any further: the check stops,
/// keeps what it found, and says how far it came. It never passes, whether
/// or not it had found anything.
#[tokio::test]
async fn a_storage_check_that_stops_keeps_its_findings_and_does_not_pass() {
    for (what, missing, checked, of, error) in [
        (Meanwhile::LoseLedger, &["s3://b/a"][..], 1, 3, "batches"),
        (Meanwhile::LoseLedger, &[], 1, 3, "batches"),
        (
            Meanwhile::BadDigest,
            &["s3://b/a"],
            3,
            3,
            "ledger-digest-bad",
        ),
        (Meanwhile::BadDigest, &[], 3, 3, "ledger-digest-bad"),
    ] {
        let (files, store) = Files::with_a_retried_range().await;
        let options = OrphanOptions::default();
        let (mut report, check) = audit_ledger(&store, &files.digests(), &options)
            .await
            .unwrap();
        let mut backend = Heads::new(missing);
        backend.meanwhile = Some((&files, &store, 0, what));
        let run = check.run(&backend, &store, &files.digests(), 1).await;
        let stop = run.incomplete.as_ref().expect("the check did not stop");
        assert_eq!((stop.checked, stop.of), (checked, of));
        assert!(stop.error.contains(error), "{}", stop.error);
        assert_eq!(run.findings.len(), missing.len(), "{:?}", run.findings);

        assert!(report.passed() && report.complete());
        report.storage = Some(run.findings);
        report.storage_incomplete = run.incomplete;
        assert!(!report.passed() && !report.complete());
        let lines = report.lines();
        let said = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
        assert_eq!(
            said("FAIL storage s3://b/a (a): not readable"),
            missing.len()
        );
        let count = format!("storage: INCOMPLETE: {checked} of {of} committed batch(es) checked");
        assert_eq!(said(&count), 1, "{lines:?}");
        assert_eq!(said("every committed object"), 0, "{lines:?}");
        let rest = usize::from(checked < of);
        assert_eq!(said("Nothing is known about the rest"), rest, "{lines:?}");
        let verdict = if missing.is_empty() {
            "coverage audit INCOMPLETE"
        } else {
            "coverage audit FAILED"
        };
        assert_eq!(lines.last().unwrap(), verdict);
        let mut printed = String::new();
        let expected = crate::report::pretty(&report).unwrap();
        report
            .write_json(&mut |text| {
                printed.push_str(text);
                Ok(())
            })
            .unwrap();
        assert_eq!(printed, expected);
        let json: serde_json::Value = serde_json::from_str(&printed).unwrap();
        assert_eq!(json["storage_incomplete"]["checked"], checked);
        assert_eq!(json["storage_incomplete"]["of"], of);
    }
}

/// On a ledger that does not change, the pages find what the whole list did,
/// in its order, whatever the page size; and a row that is in the ledger and
/// in a digest is still reported for each.
#[tokio::test]
async fn storage_checked_in_pages_finds_what_the_whole_list_did() {
    let files = Files::new();
    let store = files.open().await;
    // Ids in another order than the rows were created in.
    let ids = ["f", "b", "e", "a", "d", "c"];
    for (i, id) in (0u32..).zip(ids) {
        let mut row = window(id, u64::from(i) * 10, i);
        if ["b", "c"].contains(&id) {
            row.manifest_uri = None;
        }
        store.save_batch_state(&row).await.unwrap();
    }
    store
        .execute_raw("UPDATE batches SET state = 'source_committed' WHERE batch_id <> 'e'")
        .await
        .unwrap();
    let ledger = store.list_batches().await.unwrap();
    // A prune that wrote its digest and did not get to delete.
    write_digest(&files.digests(), "2026-01-01T00:00:00+00:00", &ledger[2..]).unwrap();
    let digests = Digests::read(&files.digests()).unwrap().rows;
    let missing = ["s3://b/a", "s3://b/c", "s3://b/e", "s3://b/f.manifest"];

    let all: Vec<BatchRecord> = ledger.iter().chain(&digests).cloned().collect();
    let whole = Heads::new(&missing);
    let expected = reference::check_storage(&whole, &all).await;
    assert_eq!(expected.len(), 8, "{expected:?}");
    for page in [1, 2, 5, 6, 7, STORAGE_PAGE] {
        let paged = Heads::new(&missing);
        let checked = storage_check(&files, &store)
            .await
            .run(&paged, &store, &files.digests(), page)
            .await;
        assert!(checked.incomplete.is_none(), "{checked:?}");
        assert_eq!(json(&checked.findings), json(&expected), "pages of {page}");
        // Asked once for each row, and for each copy in a digest.
        assert_eq!(
            paged.requests.load(Ordering::SeqCst),
            whole.requests.load(Ordering::SeqCst),
            "pages of {page}"
        );
    }
}

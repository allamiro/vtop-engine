//! The audit as it was before it read the ledger a row at a time (#736): the
//! functions of the v0.12.5 release, unchanged. What replaced them is compared
//! with them on generated ledgers (`the_audit_is_the_same_function_as_before`
//! and the tests beside it), so an edit here is an edit of the expected
//! result: leave it as it was.
//!
//! What this file does not hold (`unit_ranges`, `rotation_unproven`,
//! `observed`, `audit_unit`) is shared. It did not change, but for the rows in
//! flight below the first committed one: `audit_unit` lists them on both sides.

use std::collections::HashMap;

use super::*;

impl Unit {
    pub(super) fn generation(&self) -> u32 {
        match self {
            Unit::File { generation, .. } | Unit::SyslogSpool { generation, .. } => *generation,
            Unit::Kafka { .. } => 0,
        }
    }
}

/// What is known of one content generation of a file or spool.
#[derive(Default)]
struct Generation {
    number: u32,
    /// The highest end read in it.
    read_to: u64,
    /// Every fingerprint its rows took, by the length it covers (#578). A
    /// file under one page fingerprints all of itself, so one file shows
    /// several lengths as it grows; only fingerprints of the SAME length can
    /// be compared, so each length is kept. At most one per length up to
    /// `ContentFingerprint::MAX_LEN`, whatever the number of rows.
    content: BTreeMap<u64, String>,
}

/// The content generation of each file and spool (see [`Unit::File`]),
/// assigned walking rows in creation order.
#[derive(Default)]
struct Generations {
    /// The unit at generation 0 -> its current generation.
    files: HashMap<Unit, Generation>,
}

impl Generations {
    /// `unit` with its generation, for a read ending at `end` that saw the
    /// file at `observed` bytes with `content` at its start: a file seen
    /// smaller than this generation has already been read, or starting with
    /// other bytes than an earlier read of the same length saw, is new
    /// content. A row without a fingerprint (written before #578) cannot
    /// show the second, nor a spool row of then the first: it stays in the
    /// generation it is in.
    fn place(
        &mut self,
        unit: Unit,
        observed: Option<u64>,
        content: Option<&ContentFingerprint>,
        end: u64,
    ) -> Unit {
        if matches!(unit, Unit::Kafka { .. }) {
            return unit;
        }
        let known = self.files.entry(unit.clone().at_generation(0)).or_default();
        let shrank = observed.is_some_and(|size| size > 0 && size < known.read_to);
        let replaced = content.is_some_and(|content| {
            known
                .content
                .get(&content.len)
                .is_some_and(|sha256| *sha256 != content.sha256)
        });
        if shrank || replaced {
            known.number += 1;
            known.read_to = 0;
            known.content.clear();
        }
        known.read_to = known.read_to.max(end);
        if let Some(content) = content {
            known.content.insert(content.len, content.sha256.clone());
        }
        unit.at_generation(known.number)
    }

    /// `unit` in the generation its file is in now.
    fn current(&self, unit: Unit) -> Unit {
        let generation = self
            .files
            .get(&unit.clone().at_generation(0))
            .map_or(0, |known| known.number);
        unit.at_generation(generation)
    }
}

/// Audit a set of ledger rows. A `batch_id` that appears twice (a digested row
/// whose deletion did not happen) is counted once, first occurrence wins.
pub fn audit(records: impl IntoIterator<Item = BatchRecord>) -> Vec<UnitReport> {
    let mut seen = std::collections::HashSet::new();
    let mut records: Vec<BatchRecord> = records
        .into_iter()
        .filter(|record| seen.insert(record.batch_id.clone()))
        .collect();
    // Creation order: a file's generations are found by walking its rows in
    // the order they were read. Stable, so rows created together keep the
    // order they were listed in.
    records
        .sort_by_cached_key(|record| chrono::DateTime::parse_from_rfc3339(&record.created_at).ok());
    let mut generations = Generations::default();
    let mut units: BTreeMap<Unit, Vec<Row>> = BTreeMap::new();
    let mut unproven: BTreeMap<Unit, Vec<(u64, u64)>> = BTreeMap::new();
    for record in &records {
        for (unit, start, end) in unit_ranges(record) {
            if end <= start {
                continue; // an empty read covers nothing
            }
            let (size, content) = observed(record, &unit);
            let unit = generations.place(unit, size, content, end);
            // A later generation is new content from byte 0, so its start
            // below its first read is not old history: unproven, as at a
            // rotation (a copytruncated file resumed at the old offset by a
            // release before #564, or a same-inode replacement resumed there
            // by one before #578, looks like this).
            if unit.generation() > 0 && start > 0 && !units.contains_key(&unit) {
                unproven.entry(unit.clone()).or_default().push((0, start));
            }
            units.entry(unit).or_default().push(Row {
                batch_id: record.batch_id.clone(),
                state: record.state,
                start,
                end,
                reason: None,
            });
        }
        if record.state == BatchState::SourceCommitted {
            for (unit, start, end) in rotation_unproven(record) {
                if end > start {
                    unproven
                        .entry(generations.current(unit))
                        .or_default()
                        .push((start, end));
                }
            }
        }
    }
    let all: std::collections::BTreeSet<Unit> =
        units.keys().chain(unproven.keys()).cloned().collect();
    all.into_iter()
        .filter_map(|unit| {
            let rows = units.remove(&unit).unwrap_or_default();
            let stretches = unproven.remove(&unit).unwrap_or_default();
            audit_unit(unit, rows, &stretches)
        })
        .collect()
}

/// Find the objects a FAILED, REPLAY_REQUIRED or SUPERSEDED row recorded that
/// no row of a live state names. The rows that name an object are
/// OBJECT_UPLOADED, MANIFEST_UPLOADED, VERIFIED and SOURCE_COMMITTED: a replay
/// that reused the object is one of them, and so is a batch still on its way
/// to a commit, so neither is reported (an operator may act on a report). From
/// the ledger and the digests alone: no store request.
pub fn orphans(records: &[BatchRecord], options: &OrphanOptions) -> OrphanReport {
    let named: std::collections::HashSet<&str> = records
        .iter()
        .filter(|r| {
            matches!(
                r.state,
                BatchState::ObjectUploaded
                    | BatchState::ManifestUploaded
                    | BatchState::Verified
                    | BatchState::SourceCommitted
            )
        })
        .filter_map(|r| r.object_uri.as_deref())
        .collect();
    // By key, so a key two attempts recorded is one object and the page is
    // stable between runs.
    let mut found: BTreeMap<&str, (&BatchRecord, OrphanObject)> = BTreeMap::new();
    for record in records {
        let (Some(kind), Some(uri)) = (OrphanKind::of(record.state), record.object_uri.as_deref())
        else {
            continue;
        };
        if uri.is_empty() || named.contains(uri) {
            continue;
        }
        let (_, object) = found.entry(uri).or_insert_with(|| {
            (
                record,
                OrphanObject {
                    uri: uri.to_owned(),
                    kind,
                    size_bytes: None,
                    batch_ids: Vec::new(),
                },
            )
        });
        object.kind = object.kind.min(kind);
        object.size_bytes = object.size_bytes.or_else(|| {
            record
                .object_size_bytes
                .and_then(|size| u64::try_from(size).ok())
        });
        if !object.batch_ids.contains(&record.batch_id) {
            object.batch_ids.push(record.batch_id.clone());
        }
    }
    let mut sources: BTreeMap<(&'static str, &str), OrphanSource> = BTreeMap::new();
    let mut report = OrphanReport::default();
    let mut last_listed: Option<String> = None;
    for (uri, (record, mut object)) in found {
        object.batch_ids.sort();
        let source = sources
            .entry((record.source_type.as_str(), record.source_name.as_str()))
            .or_insert_with(|| OrphanSource {
                source_type: record.source_type.clone(),
                source_name: record.source_name.clone(),
                count: 0,
                size_bytes: 0,
                by_kind: BTreeMap::new(),
                objects: Vec::new(),
            });
        let size = object.size_bytes.unwrap_or(0);
        source.count += 1;
        source.size_bytes += size;
        *source.by_kind.entry(object.kind.as_str()).or_default() += 1;
        report.count += 1;
        report.size_bytes += size;
        if options.after.as_deref().is_some_and(|after| uri <= after) {
            continue;
        }
        if report.listed >= options.limit {
            // Keys remain after the page: the cursor is the last one listed,
            // or the one this run was given when it listed none.
            if report.next_after.is_none() {
                report.next_after = last_listed.clone().or_else(|| options.after.clone());
            }
            continue;
        }
        report.listed += 1;
        last_listed = Some(object.uri.clone());
        source.objects.push(object);
    }
    report.sources = sources.into_values().collect();
    report
}

/// Ask the object store about every committed row's object and manifest:
/// present, and of the recorded size. A HEAD cannot prove content; for that,
/// `verify-manifest` downloads and recomputes. Bounded concurrency.
pub async fn check_storage(
    backend: &dyn vtop_upload::UploadBackend,
    records: &[BatchRecord],
) -> Vec<StorageFinding> {
    use futures::StreamExt;
    // A committed row that names no object or no manifest is a finding in
    // itself, not a probe to skip: skipped, it let the check pass without
    // having checked that batch at all (review of #573).
    let mut findings: Vec<StorageFinding> = Vec::new();
    let mut probes = Vec::new();
    for record in records
        .iter()
        .filter(|record| record.state == BatchState::SourceCommitted)
    {
        for (what, uri, size) in [
            ("object", &record.object_uri, record.object_size_bytes),
            ("manifest", &record.manifest_uri, None),
        ] {
            match uri {
                Some(uri) => probes.push((record.batch_id.clone(), uri.clone(), size)),
                None => findings.push(StorageFinding {
                    batch_id: record.batch_id.clone(),
                    uri: String::new(),
                    problem: format!("the committed row names no {what}"),
                    ..StorageFinding::default()
                }),
            }
        }
    }
    let probed: Vec<StorageFinding> = futures::stream::iter(probes)
        .map(|(batch_id, uri, size)| async move {
            match backend.head_object(&uri).await {
                Err(error) => Some(StorageFinding {
                    batch_id,
                    uri,
                    problem: format!("not readable: {error}"),
                    ..StorageFinding::default()
                }),
                Ok(head) => match (size, head.size_bytes) {
                    (Some(want), Some(got)) if u64::try_from(want).ok() != Some(got) => {
                        Some(StorageFinding {
                            batch_id,
                            uri,
                            problem: format!("{got} bytes stored, the ledger recorded {want}"),
                            ..StorageFinding::default()
                        })
                    }
                    // The ledger knows the size and the store did not say:
                    // nothing was compared, so it is not a pass (review of
                    // #573; a command backend whose output did not parse).
                    (Some(want), None) => Some(StorageFinding {
                        batch_id,
                        uri,
                        problem: format!("the store reported no size; the ledger recorded {want}"),
                        ..StorageFinding::default()
                    }),
                    _ => None,
                },
            }
        })
        .buffer_unordered(16)
        .filter_map(|finding| async move { finding })
        .collect()
        .await;
    findings.extend(probed);
    findings
}

/// `AuditReport` as it was printed.
pub(super) struct Printed<'a>(pub(super) &'a AuditReport);

impl std::ops::Deref for Printed<'_> {
    type Target = AuditReport;
    fn deref(&self) -> &AuditReport {
        self.0
    }
}

impl Printed<'_> {
    pub(super) fn lines(&self) -> Vec<String> {
        let mut out = vec![format!(
            "audited {} ledger row(s) and {} digested row(s) from {} digest file(s); {} source unit(s)",
            self.ledger_rows,
            self.digest_rows,
            self.digest_files,
            self.units.len()
        )];
        let bound = |at: u64| {
            if at == END_OF_FILE {
                "end of file".to_owned()
            } else {
                at.to_string()
            }
        };
        for unit in &self.units {
            let verdict = match (unit.not_judged, unit.has_findings()) {
                (Some(_), _) => "skip",
                (None, true) => "FAIL",
                (None, false) => "ok",
            };
            out.push(format!(
                "{verdict:4} {}: {} committed range(s) over [{}, {}), {} duplicated",
                unit.unit,
                unit.committed,
                unit.audited_from,
                bound(unit.committed_through),
                unit.duplicated
            ));
            if let Some(why) = unit.not_judged {
                out.push(format!("     not judged: {why}"));
            }
            for hole in &unit.failed_holes {
                out.push(format!(
                    "     hole [{}, {}): failed and never re-archived ({})",
                    hole.start,
                    hole.end,
                    hole.failed_batches.join(", ")
                ));
            }
            for hole in &unit.unexplained_holes {
                let why = if unit.unit.contiguous() {
                    "nothing in the ledger archived it"
                } else {
                    "no records archived (compaction or transaction markers can leave such gaps)"
                };
                out.push(format!("     gap [{}, {}): {why}", hole.start, hole.end));
            }
            for hole in &unit.unproven {
                out.push(format!(
                    "     unproven [{}, {}): a stretch a window spanning a rotation may have \
                     read; the ledger does not record whether it did (a skip by a release \
                     before #564 looks the same)",
                    hole.start,
                    bound(hole.end)
                ));
            }
            for pending in &unit.pending {
                out.push(format!(
                    "     pending [{}, {}): {} is {}",
                    pending.start,
                    pending.end,
                    pending.batch_id,
                    pending.state.as_str()
                ));
            }
        }
        self.orphan_lines(&mut out);
        match &self.storage {
            None => out.push("storage: not checked (pass --check-storage)".into()),
            Some(findings) if findings.is_empty() => {
                out.push("storage: every committed object and manifest is present".into())
            }
            Some(findings) => {
                for finding in findings {
                    out.push(format!(
                        "FAIL storage {} ({}): {}",
                        finding.uri, finding.batch_id, finding.problem
                    ));
                }
            }
        }
        out.push(if self.passed() {
            "coverage audit PASSED".into()
        } else {
            "coverage audit FAILED".into()
        });
        out
    }

    fn orphan_lines(&self, out: &mut Vec<String>) {
        let orphans = &self.orphans;
        if orphans.count == 0 {
            out.push("unreferenced objects: none".into());
            return;
        }
        out.push(format!(
            "unreferenced objects: {} object(s), {} recorded byte(s), uploaded by a failed, \
             replay-required or superseded attempt and named by no committed row. This is \
             storage cost, never loss, and does not change the verdict. Nothing was deleted \
             (under Object Lock an object stays until its retention date). An object whose \
             ledger row a power loss rolled back is in no row and is not listed",
            orphans.count, orphans.size_bytes
        ));
        for source in &orphans.sources {
            let kinds: Vec<String> = source
                .by_kind
                .iter()
                .map(|(kind, count)| format!("{kind} {count}"))
                .collect();
            out.push(format!(
                "     {} {}: {} object(s), {} byte(s) ({})",
                source.source_type.as_str(),
                source.source_name,
                source.count,
                source.size_bytes,
                kinds.join(", ")
            ));
            for object in &source.objects {
                out.push(format!(
                    "          {} {} ({}){}",
                    object.kind.as_str(),
                    object.uri,
                    object.batch_ids.join(", "),
                    object
                        .size_bytes
                        .map_or(String::new(), |size| format!(", {size} byte(s)"))
                ));
            }
        }
        out.push(match &orphans.next_after {
            Some(after) => format!(
                "     listed {} of {}; for the next page pass --orphans-after {after}",
                orphans.listed, orphans.count
            ),
            None => format!("     listed {} of {}", orphans.listed, orphans.count),
        });
    }
}

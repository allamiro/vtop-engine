//! A range as a SEQUENCE of segments: sealed prefixes plus one active tail.
//!
//! # Why a range stopped being one file
//!
//! It was one `range.active` growing for the life of the process, which meant
//! there was never an immutable prefix. Everything that needs one was blocked
//! behind that: transferring a segment to repair a replica that fell too far
//! behind to catch up, retention (nothing can be deleted from a file still
//! being appended to), and naming the segments either side of a leadership
//! transition.
//!
//! # What this type is responsible for
//!
//! Routing. A read names an offset, and exactly one segment holds it; a write
//! always lands on the tail, which rolls when it reaches its bound. Callers see
//! a range, not a filesystem layout.
//!
//! # Reads cross boundaries; writes never do
//!
//! A fetch that begins in a sealed segment continues into the next one until it
//! reaches the caller's limits or the high-water mark. Stopping at a boundary
//! would be correct but would make every reader responsible for knowing the
//! layout, and a consumer asking for 500 records from offset 0 would silently
//! get however many happened to fit in the first segment.
//!
//! A write never spans a roll: the batch either fits in the tail or the tail
//! rolls first and the whole batch lands in the successor. A group split across
//! two segments would have part of a producer's commit group on either side of
//! a boundary, and the two halves could then be transferred, truncated, or
//! retained independently.

use crate::catalog::{unfinished_first_segment, DiscoveredRange};
use crate::env::{Env, OpenMode};
use crate::marker_sync::SharedMarkerSync;
use crate::producer_snapshot::ProducerSnapshot;
use crate::retention_intent::{RetainedSegment, RetentionIntent, RETENTION_INTENT_FILE};
use crate::roll_intent::{RollIntent, ROLL_INTENT_FILE};
use crate::segment::{
    finish_first_segment, io_error, remove_roll_intent, rewrite_empty_header_in_place,
    roll_in_with, segment_stem, write_atomic, ActiveSegment, FirstSegmentHeader, SegmentReader,
    SuccessorConfig, UnfinishedCreation, UnmendedReader,
};
use crate::truncate_intent::{DoomedSegment, TruncateIntent, TRUNCATE_INTENT_FILE};
use crate::{
    CatalogEntry, CatalogSegmentState, Durability, FetchBatch, FetchedRecord, LogError, LogRecord,
    RollThresholds, SegmentDescriptor, StartupCatalog, VtopLogResult,
};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use uuid::Uuid;

/// Finish a truncation that died between its marker and its final rename.
///
/// Shared by [`SegmentSet::open_in`] and [`SegmentSet::adopt_in`] because both
/// read a layout, and reading one with an unfinished truncation in it sees the
/// half-made range rather than the completed one. Adoption skipping this was a
/// way to LOSE WRITES, not merely to read something stale: it would mint a tail
/// over a prefix the marker still condemns, serve appends into it, and the next
/// `open_in` would finish the intent and delete exactly that tail.
///
/// A marker that does not decode is deliberately left alone. It names an intent
/// that cannot be honoured, so it falls through to discovery, which quarantines
/// it by name and makes the caller refuse — which is the right outcome for a
/// range nobody can prove the shape of.
///
/// One that cannot be READ is an error. The next read may succeed, so going on
/// would open the range with its cut unfinished, and the open after that would
/// finish it over records written and acknowledged since.
fn finish_pending_truncation(env: &Env, directory: &Path) -> VtopLogResult<()> {
    let marker = directory.join(TRUNCATE_INTENT_FILE);
    if !env
        .storage
        .exists(&marker)
        .map_err(|source| io_error(&marker, source))?
    {
        return Ok(());
    }
    let bytes = env
        .storage
        .read(&marker)
        .map_err(|source| io_error(&marker, source))?;
    if let Ok(intent) = TruncateIntent::decode(&bytes) {
        // The write of the marker can have failed at this very sync. Without
        // it a power loss could keep the deletions and not the marker.
        env.storage
            .sync_dir(directory)
            .map_err(|source| io_error(directory, source))?;
        finish_truncation(env, directory, &intent)?;
    }
    Ok(())
}

/// Finish a sealed-prefix retention that a crash interrupted (#290).
///
/// Same contract as [`finish_pending_truncation`]: a decodable marker is
/// completed, one that cannot be read is an error, and an undecodable one is
/// deliberately left for discovery to quarantine by name — deleting segments
/// on the strength of bytes that were not written whole by this code is
/// exactly what the checksum exists to prevent.
fn finish_pending_retention(env: &Env, directory: &Path) -> VtopLogResult<()> {
    let marker = directory.join(RETENTION_INTENT_FILE);
    if !env
        .storage
        .exists(&marker)
        .map_err(|source| io_error(&marker, source))?
    {
        return Ok(());
    }
    let bytes = env
        .storage
        .read(&marker)
        .map_err(|source| io_error(&marker, source))?;
    if let Ok(intent) = RetentionIntent::decode(&bytes) {
        // As for a truncation. The deletion starts at the oldest segment, but
        // the names it takes can reach the disk in any order. With a hole in
        // them and no marker the range would not open again.
        env.storage
            .sync_dir(directory)
            .map_err(|source| io_error(directory, source))?;
        finish_retention(env, directory, &intent)?;
    }
    Ok(())
}

/// What discovery finds in a range that is about to be opened, its markers
/// finished.
///
/// One that discovery can decode was finished and removed before, unless the
/// disk gave other bytes for it then. The range does not open beside it;
/// another open reads it again.
fn discover_to_open(env: &Env, directory: &Path) -> VtopLogResult<DiscoveredRange> {
    let found = StartupCatalog::discover_range_in(env, directory)?;
    let unfinished = found.catalog.truncate_intent.as_ref();
    match unfinished.or(found.catalog.retention_intent.as_ref()) {
        None => Ok(found),
        Some(marker) => Err(io_error(
            marker,
            std::io::Error::other("two reads of this file gave different bytes"),
        )),
    }
}

/// The deletion half of a retention: idempotent, so it serves both the live
/// path and crash recovery.
///
/// Deletes every doomed stem's files (present or not), makes the unlinks
/// durable, then removes the marker — in that order, so a crash at any point
/// leaves either a marker whose work can be re-run or a directory with no
/// trace of the retention. The doomed segments' `.producers` sidecars go
/// with them: a sealed segment's frontier is inherited by its successor's
/// sidecar at roll time, so the oldest SURVIVING segment already carries
/// everything the deleted prefix contributed.
///
/// A retention begins at the range's first segment, and only that one can have
/// the old name. So the old name goes with every retention: where the doomed
/// segments begin above offset 0, what has it was left behind by a release that
/// did not know better, and the range would not open beside it.
fn finish_retention(env: &Env, directory: &Path, intent: &RetentionIntent) -> VtopLogResult<()> {
    for doomed in &intent.doomed {
        remove_segment_files(env, directory, doomed.base_offset)?;
    }
    remove_files_named(env, directory, FIRST_SEGMENT_OLD_STEM)?;
    env.storage
        .sync_dir(directory)
        .map_err(|source| io_error(directory, source))?;
    let marker = directory.join(RETENTION_INTENT_FILE);
    if env
        .storage
        .exists(&marker)
        .map_err(|source| io_error(&marker, source))?
    {
        env.storage
            .remove_file(&marker)
            .map_err(|source| io_error(&marker, source))?;
        env.storage
            .sync_dir(directory)
            .map_err(|source| io_error(directory, source))?;
    }
    Ok(())
}

/// Zero if the segment has none.
fn sidecar_size(env: &Env, sidecar: &Path) -> std::io::Result<u64> {
    if !env.storage.exists(sidecar)? {
        return Ok(0);
    }
    env.storage.open(sidecar, OpenMode::Read)?.len()
}

/// What a range keeps, expressed as a disk bound (#290).
///
/// Both what a range stores and the producer state beside it count (#727):
/// every segment after the first carries a `.producers` sidecar, and on small
/// segments the sidecars can outweigh the records. They can also outweigh the
/// whole bound, in a range with many producers, so counting them stops where
/// it would cost history: it never takes the records below half the bound. A
/// range held there reports [`RetentionBlocked::ProducerState`].
///
/// Size only, deliberately: an age bound needs a durable per-segment seal
/// time, which no manifest version records yet — adding one is a format
/// change that belongs to its own slice, not a side effect of this one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetentionPolicy {
    /// Total bytes the range may hold before the oldest sealed segments
    /// become eligible for reclamation: encoded record frames (sealed content
    /// plus the active tail's current frames) and producer sidecars.
    pub max_total_bytes: u64,
}

/// What one retention pass reclaimed, and what it left (#561).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetentionOutcome {
    pub segments_removed: usize,
    pub bytes_removed: u64,
    /// Content bytes the range holds after the pass.
    pub retained_bytes: u64,
    /// Bytes of the producer sidecars of the segments that hold them.
    pub producer_state_bytes: u64,
    /// Why the pass left the range above its bound, if it did. A pass that
    /// reclaims nothing returns quietly either way; this is what tells a
    /// healthy range from one that has stopped being reclaimed.
    pub blocked: Option<RetentionBlocked>,
}

/// Why retention could not bring a range under its bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionBlocked {
    /// The oldest sealed segment holds records above the committed floor (a
    /// follower has not acknowledged them, or the quorum mark has not moved):
    /// reclaiming it could drop data a replica still needs.
    CommittedFloor,
    /// No sealed segment is left; the bytes are in the active segment, which
    /// retention never removes. The bound is smaller than one segment.
    ActiveSegment,
    /// The records are within the bound and their producer sidecars take the
    /// range over it. Reclaiming more would leave less than half the bound in
    /// records, or there is no sealed segment left. A larger bound, or larger
    /// segments, ends it.
    ProducerState,
}

impl RetentionBlocked {
    pub const ALL: [RetentionBlocked; 3] = [
        RetentionBlocked::CommittedFloor,
        RetentionBlocked::ActiveSegment,
        RetentionBlocked::ProducerState,
    ];

    /// A stable label for metrics and logs.
    pub fn as_str(self) -> &'static str {
        match self {
            RetentionBlocked::CommittedFloor => "committed_floor",
            RetentionBlocked::ActiveSegment => "active_segment",
            RetentionBlocked::ProducerState => "producer_state",
        }
    }
}

/// Every segment in a range directory must belong to the SAME range.
///
/// Discovery does not cover this. `mark_conflicting_lineage` groups candidates
/// BY range and flags disagreement within a group, so segments from two
/// different ranges are two clean groups and nothing is quarantined. Offsets
/// alone then look fine — two ranges can trivially hold contiguous offsets —
/// and a set stitched from both would serve one range's records under the
/// other's identity, with the tail inheriting whichever descriptor happened to
/// be last.
///
/// The v1-shaped catalog descriptor is the right thing to compare: a v2
/// descriptor projects onto its common prefix, so this is format-independent.
fn validate_single_lineage(entries: &[CatalogEntry], directory: &Path) -> VtopLogResult<()> {
    let mut first: Option<&SegmentDescriptor> = None;
    for entry in entries {
        let descriptor = &entry.descriptor;
        match first {
            None => first = Some(descriptor),
            Some(first)
                if first.topic == descriptor.topic
                    && first.topic_epoch == descriptor.topic_epoch
                    && first.lineage.range_id == descriptor.lineage.range_id
                    && first.lineage.generation == descriptor.lineage.generation
                    && first.lineage.key_range == descriptor.lineage.key_range => {}
            Some(first) => {
                return Err(LogError::InvalidDescriptor(format!(
                    "range at {} mixes lineages: {} belongs to topic {:?} epoch {} range {}/{} \
                     while {} belongs to topic {:?} epoch {} range {}/{}. These are different \
                     ranges and must not be served as one.",
                    directory.display(),
                    entry.path.display(),
                    descriptor.topic,
                    descriptor.topic_epoch,
                    descriptor.lineage.range_id,
                    descriptor.lineage.generation,
                    "the first segment",
                    first.topic,
                    first.topic_epoch,
                    first.lineage.range_id,
                    first.lineage.generation,
                )))
            }
        }
    }
    Ok(())
}

/// What [`SegmentSet::reconfigure`] did (#314). Three distinct outcomes,
/// because the operator's next question differs for each: an unchanged
/// range needs no verification, a rolled one has a new sealed segment to
/// account for, and a rewritten tail has the same file count it started
/// with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReconfigureOutcome {
    /// Every requested threshold already matched the tail's header.
    Unchanged,
    /// The tail was sealed and a successor opened under the new limits,
    /// beginning at `successor_base`.
    Rolled { successor_base: u64 },
    /// The tail held no records, so its header was rewritten in place —
    /// rolling would have sealed an empty segment.
    RewrittenInPlace,
}

/// One range's segments, ordered and contiguous.
pub struct SegmentSet {
    env: Env,
    directory: PathBuf,
    /// Sealed segments in ascending offset order, contiguous with each other
    /// and with `active`.
    sealed: Vec<SegmentReader>,
    /// `Option` only so the tail can be moved out by value during a
    /// cross-segment truncation, which deletes the file the tail has open,
    /// and during the empty-tail header rewrite of a reconfigure. It is
    /// `None` for the duration of those calls, and after one that failed
    /// when reopening the range failed too. The offsets then answer with
    /// `resumes_at`, and the next write reopens the range. An earlier version parked a
    /// throwaway segment in the range directory instead, and its orphaned
    /// sidecars made discovery quarantine the whole range on the next open.
    ///
    /// A ROLL never takes it (#881). A roll that fails leaves the tail in
    /// place — unchanged, poisoned, or sealed underneath and still readable —
    /// and the next write rebuilds it from disk ([`Self::heal_tail`]). A
    /// full disk at a roll used to leave this `None`, and every later call
    /// panicked, `/metrics` included, until the process restarted.
    active: Option<ActiveSegment>,
    /// Where a set without a tail ends: the offset of the cut that failed.
    /// Reopening it finishes that cut. Read only while `active` is `None`.
    resumes_at: u64,
    /// Where the tail began that a set without one gave up. The records from
    /// there up to `resumes_at` are on disk, and cannot be read until the
    /// range is reopened. Read only while `active` is `None`.
    closed_base: u64,
    /// The size of each segment's producer sidecar, by segment id, as far as
    /// a retention pass has read it. A sidecar is written before its segment
    /// and never changed, and a pass follows every append, so each is read
    /// once. `None` after a read that failed: the next pass tries again.
    sidecar_bytes: HashMap<Uuid, Option<u64>>,
    /// Kept here because tails come and go: a roll, a cut and a tail rebuilt
    /// after an error all go on with the same one.
    marker_sync: SharedMarkerSync,
}

/// The file a repair writes when it finds a destination diverged from its
/// source, and the reason any opener must refuse the range.
///
/// WRITTEN BY `vtopctl node repair`, ENFORCED HERE. Divergence is detected only
/// after the transferred prefix has been adopted, so a condemned directory is
/// structurally indistinguishable from a healthy one — contiguous sealed
/// segments and a live tail. Nothing in the layout records that its history was
/// disowned by the source, and discovery ignores names it does not recognise,
/// so the range opens and serves.
///
/// Leaving the check in the CLI would mean the verdict only binds an operator
/// who happens to run repair again. A supervisor restarting the node, a
/// Kubernetes pod rescheduling, or an operator following the ordinary "repair,
/// then start it" workflow would all serve records the range no longer has.
/// The condemnation belongs to the DIRECTORY, so it is enforced wherever a
/// directory is opened.
pub const CONDEMNED_MARKER: &str = ".vtop-repair-diverged";

/// Names the directories that `vtopctl node repair` fills. It is written, and
/// synced, before the first byte is copied, and stays.
///
/// Here because a data node reads it too: beside no segment files it says that
/// a repair stopped before it copied anything (#727).
pub const REPAIR_OWNER_MARKER: &str = ".vtop-repair-owned";

/// What a running `vtopctl node repair` locks. Created just before
/// [`REPAIR_OWNER_MARKER`], and it stays too.
pub const REPAIR_LOCK_FILE: &str = ".vtop-repair-lock";

/// Refuse a range an earlier repair condemned.
fn refuse_if_condemned(env: &Env, directory: &Path) -> VtopLogResult<()> {
    let marker = directory.join(CONDEMNED_MARKER);
    if !env
        .storage
        .exists(&marker)
        .map_err(|source| io_error(&marker, source))?
    {
        return Ok(());
    }
    let detail = env
        .storage
        .read(&marker)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap_or_default();
    Err(LogError::InvalidDescriptor(format!(
        "range at {} was CONDEMNED by an earlier repair: it holds records its source no longer \
         has, so serving it would hand out a history the range has disowned. This is not a \
         layout problem and the range will open cleanly once the verdict is removed — do not \
         remove it without understanding why it is there. Rebuild the directory from a replica \
         that is current.\n\nThe finding was:\n{}",
        directory.display(),
        detail.trim()
    )))
}

/// Delete the losing halves of interrupted atomic writes.
///
/// Discovery only reports them (see `StartupCatalog::temporary`); this is the
/// path that owns the directory, so this is where they go. A `.tmp` whose
/// rename never happened carries nothing committed — the real file is either
/// the previous version or absent — so removing it cannot lose anything, and
/// leaving it made a range refuse to open after a crash landed inside a write
/// (#310).
///
/// A failure to remove one is NOT fatal. The range is openable either way, and
/// refusing to start over an undeletable stray file would reintroduce the
/// outage this removes.
fn sweep_interrupted_writes(env: &Env, directory: &Path, catalog: &StartupCatalog) {
    let mut removed_any = false;
    for path in &catalog.temporary {
        // Printed rather than traced: this crate carries no logging
        // dependency, and a line on stderr is enough for a condition an
        // operator will otherwise never see.
        match env.storage.remove_file(path) {
            Ok(()) => removed_any = true,
            Err(error) => crate::stderr_line!(
                "could not remove interrupted atomic write {}: {error}",
                path.display()
            ),
        }
    }
    // Make the unlinks durable, as every other directory-entry removal in
    // this crate does. Without it a crash right after the sweep can resurrect
    // the debris — self-healing on the next open, but a cleanup that reported
    // success should stay done. Failure is as non-fatal as a failed removal.
    if removed_any {
        if let Err(error) = env.storage.sync_dir(directory) {
            crate::stderr_line!(
                "could not sync {} after sweeping interrupted writes: {error}",
                directory.display()
            );
        }
    }
}

/// Consume the ONE unambiguous quarantine: the successor sidecar `roll_in`
/// writes between sealing a tail and creating the successor's own file.
///
/// That ordering is deliberate — a successor must never exist without the
/// frontier that makes it readable — but it opens a window where a crash
/// leaves a sealed prefix, no tail, and a lone `.producers` file for a
/// segment that never came to be. Discovery rightly reports the file as an
/// orphan sidecar; refusing the whole range over it is what turns a routine
/// interruption into a stranded directory (#314 review), because both
/// `open_in` and `adopt_in` refuse quarantined layouts and the recovery
/// (adoption) can then never run.
///
/// The conditions are DELIBERATELY NARROW, and every one of them is what
/// distinguishes this window from real ambiguity:
///
/// * the directory's ONLY quarantine is a single orphan-sidecar bundle of
///   exactly one `.producers` file — anything more is not this window;
/// * the catalog holds no active tail — with a tail present, an orphan
///   sidecar belongs to some other history and is not ours to explain;
/// * the file sits at exactly the last sealed segment's end offset — the
///   one place `roll_in` writes it.
///
/// Deleting it loses nothing: the snapshot is derived from the sealed
/// predecessor, and `open_successor_in` re-derives and rewrites it when
/// adoption mints the successor this one never became.
fn sweep_roll_window_sidecar(
    env: &Env,
    directory: &Path,
    catalog: &StartupCatalog,
) -> VtopLogResult<bool> {
    let [bundle] = catalog.quarantined.as_slice() else {
        return Ok(false);
    };
    if bundle.reasons != [crate::QuarantineReason::OrphanSidecars] {
        return Ok(false);
    }
    let [path] = bundle.paths.as_slice() else {
        return Ok(false);
    };
    let has_active = catalog
        .entries
        .iter()
        .any(|entry| entry.state == CatalogSegmentState::Active);
    if has_active {
        return Ok(false);
    }
    let Some(sealed_end) = catalog
        .entries
        .iter()
        .filter(|entry| entry.state == CatalogSegmentState::Sealed)
        .map(|entry| entry.next_offset)
        .max()
    else {
        return Ok(false);
    };
    if *path != directory.join(format!("{}.producers", segment_stem(sealed_end))) {
        return Ok(false);
    }
    // write_atomic never leaves a partial file, so an undecodable snapshot
    // is not the roll's debris — it is separate evidence, kept quarantined.
    let bytes = env
        .storage
        .read(path)
        .map_err(|source| io_error(path, source))?;
    if ProducerSnapshot::decode(&bytes).is_err() {
        return Ok(false);
    }
    env.storage
        .remove_file(path)
        .map_err(|source| io_error(path, source))?;
    env.storage
        .sync_dir(directory)
        .map_err(|source| io_error(directory, source))?;
    Ok(true)
}

/// Repair the roll's LAST window: a successor whose primary file was fully
/// written but whose commit boundary never was (#314 review).
///
/// Discovery quarantines the bundle because recovery refuses an active with
/// no boundary — rightly, in general, since a tail with records cannot prove
/// what was durable. This window's tail provably has NO records: the repair
/// only fires when the quarantined primary is exactly a valid header sitting
/// at the last sealed segment's end, accompanied by nothing but the roll's
/// own producers sidecar, with no commit file present and no other tail in
/// the directory. Its boundary is then its base by definition, and after
/// rebuilding it the bundle is a healthy empty tail — the same state an
/// uninterrupted roll would have reached.
fn repair_roll_window_successor(env: &Env, catalog: &StartupCatalog) -> VtopLogResult<bool> {
    let [bundle] = catalog.quarantined.as_slice() else {
        return Ok(false);
    };
    let extension_of = |path: &PathBuf| {
        path.extension()
            .and_then(|extension| extension.to_str())
            .map(str::to_owned)
            .unwrap_or_default()
    };
    // Only the files the interrupted roll itself writes; a commit file in
    // the bundle means the boundary EXISTS and failed for another reason —
    // rebuilding over it would mask corruption, not repair an interruption.
    if !bundle
        .paths
        .iter()
        .all(|path| matches!(extension_of(path).as_str(), "active" | "producers"))
    {
        return Ok(false);
    }
    let Some(active_path) = bundle
        .paths
        .iter()
        .find(|path| extension_of(path) == "active")
    else {
        return Ok(false);
    };
    // The roll's own sidecar is always a COMPLETE write (write_atomic), so
    // one that does not decode is a SEPARATE corruption — not this window —
    // and it must gate BOTH outcomes: a repair must not promote past it,
    // and the torn-discard must not delete the evidence next to it (review
    // round eight).
    let sidecar_path = bundle
        .paths
        .iter()
        .find(|path| extension_of(path) == "producers");
    if let Some(path) = sidecar_path {
        let bytes = env
            .storage
            .read(path)
            .map_err(|source| io_error(path, source))?;
        if ProducerSnapshot::decode(&bytes).is_err() {
            return Ok(false);
        }
    }
    let sidecar_present = sidecar_path.is_some();
    if catalog
        .entries
        .iter()
        .any(|entry| entry.state == CatalogSegmentState::Active)
    {
        return Ok(false);
    }
    let Some(last_sealed) = catalog
        .entries
        .iter()
        .filter(|entry| entry.state == CatalogSegmentState::Sealed)
        .max_by_key(|entry| entry.next_offset)
    else {
        return Ok(false);
    };
    // Everything else — the name anchor, the identity, the format, the
    // frontier the sidecar must carry — is judged inside against the sealed
    // predecessor itself, the same source of truth adoption derives from.
    crate::segment::rebuild_empty_successor_commit(
        env,
        active_path,
        &last_sealed.path,
        sidecar_present,
    )
}

/// Why a range without a tail was not taken for one whose roll a crash
/// interrupted (#727). Its newest segment may have been deleted instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnprovenRoll {
    /// No roll left its marker here.
    NoMarker,
    /// The marker is damaged, or was written by a newer release.
    UnreadableMarker,
    /// The marker is of another roll: it names another segment than the one
    /// the log ends with, or another end for it.
    MarkerOfAnotherRoll,
}

/// The marker of a roll that did not finish. One that cannot be read proves
/// nothing, exactly like none.
fn pending_roll(env: &Env, directory: &Path) -> VtopLogResult<Result<RollIntent, UnprovenRoll>> {
    let marker = directory.join(ROLL_INTENT_FILE);
    if !env
        .storage
        .exists(&marker)
        .map_err(|source| io_error(&marker, source))?
    {
        return Ok(Err(UnprovenRoll::NoMarker));
    }
    let bytes = env
        .storage
        .read(&marker)
        .map_err(|source| io_error(&marker, source))?;
    Ok(RollIntent::decode(&bytes).map_err(|_| UnprovenRoll::UnreadableMarker))
}

/// The segment `roll` was sealing, if the range ends in exactly that one, with
/// no tail after it. The successor then never took a record, as long as no
/// older release wrote here since: see [`crate::roll_intent`].
fn segment_the_roll_sealed<'a>(
    roll: &RollIntent,
    catalog: &'a StartupCatalog,
) -> Option<&'a crate::CatalogEntry> {
    let has_tail = catalog
        .entries
        .iter()
        .any(|entry| entry.state == CatalogSegmentState::Active);
    if has_tail {
        return None;
    }
    catalog
        .entries
        .iter()
        .max_by_key(|entry| entry.next_offset)
        .filter(|last| {
            last.descriptor.segment_id == roll.sealing && last.next_offset == roll.successor_base
        })
}

/// Remove a successor that an interrupted roll left without a commit boundary
/// and that [`repair_roll_window_successor`] could not explain: a header cut
/// so near its end that its own bytes do not prove it was never whole (#410).
/// The marker says that no record was ever stored in it.
///
/// An older release ignores the marker and may have stored records there since
/// it was written, so a file that is more than a broken header stays. So does
/// one beside a producer snapshot that does not decode: the range is refused
/// for that anyway, and both files are evidence.
fn discard_unfinished_successor(
    env: &Env,
    directory: &Path,
    catalog: &StartupCatalog,
    roll: Option<&RollIntent>,
) -> VtopLogResult<bool> {
    let (Some(roll), [bundle]) = (roll, catalog.quarantined.as_slice()) else {
        return Ok(false);
    };
    let stem = segment_stem(roll.successor_base);
    let active_path = directory.join(format!("{stem}.active"));
    let sidecar = directory.join(format!("{stem}.producers"));
    let Some(sealed) = segment_the_roll_sealed(roll, catalog) else {
        return Ok(false);
    };
    if !bundle.paths.contains(&active_path)
        || !bundle
            .paths
            .iter()
            .all(|path| *path == active_path || *path == sidecar)
    {
        return Ok(false);
    }
    if bundle.paths.contains(&sidecar) {
        let bytes = env
            .storage
            .read(&sidecar)
            .map_err(|source| io_error(&sidecar, source))?;
        if ProducerSnapshot::decode(&bytes).is_err() {
            return Ok(false);
        }
    }
    if !crate::segment::is_only_a_broken_successor_header(
        env,
        &active_path,
        &sealed.path,
        roll.successor_base,
    )? {
        return Ok(false);
    }
    env.storage
        .remove_file(&active_path)
        .map_err(|source| io_error(&active_path, source))?;
    env.storage
        .sync_dir(directory)
        .map_err(|source| io_error(directory, source))?;
    Ok(true)
}

/// The header is built only for a directory that needs it, so an existing
/// range still opens when the configured limits for a NEW one are invalid.
fn finish_creation(
    env: &Env,
    directory: &Path,
    base_offset: u64,
    header: impl FnOnce() -> VtopLogResult<FirstSegmentHeader>,
) -> VtopLogResult<UnfinishedCreation> {
    refuse_if_condemned(env, directory)?;
    let active_path = first_segment_path(directory, base_offset);
    match unfinished_first_segment(env, directory, &active_path)? {
        Some(layout) => finish_first_segment(env, &active_path, &header()?, layout),
        None => Ok(UnfinishedCreation::NotFound),
    }
}

/// The first two segments, the open one last, of which the second does not
/// begin where the first ends. Discovery refuses an overlap and not a gap.
fn first_gap(entries: &[CatalogEntry]) -> Option<(&CatalogEntry, &CatalogEntry)> {
    let mut ordered: Vec<_> = entries.iter().collect();
    ordered.sort_by_key(|entry| {
        let open = entry.state == CatalogSegmentState::Active;
        (open, entry.descriptor.base_offset)
    });
    let mut pairs = ordered.windows(2).map(|pair| (pair[0], pair[1]));
    pairs.find(|(before, after)| before.next_offset != after.descriptor.base_offset)
}

fn gap_error(state: CatalogSegmentState, begins: u64, ended: u64) -> LogError {
    LogError::InvalidDescriptor(gap_text(state, begins, ended))
}

fn gap_text(state: CatalogSegmentState, begins: u64, ended: u64) -> String {
    match state {
        CatalogSegmentState::Sealed => {
            format!("segment begins at offset {begins} but the previous one ended at {ended}")
        }
        CatalogSegmentState::Active => format!(
            "active segment begins at offset {begins} but the last sealed one ended at {ended}"
        ),
    }
}

/// Up to v0.13.1 a retention left the files of a first segment with the old
/// name, so the range has a gap after them that is no loss. Nothing on the disk
/// says that a retention was there, and a range that lost its segments looks the
/// same. So this is refused like any gap, and the text says what it can be.
fn gap_between(before: &CatalogEntry, after: &CatalogEntry) -> LogError {
    let mut text = gap_text(
        after.state,
        after.descriptor.base_offset,
        before.next_offset,
    );
    if before.path.file_stem() == Some(FIRST_SEGMENT_OLD_STEM.as_ref()) {
        text.push_str(&format!(
            ". {} has the file name of a release before v0.2.1. A retention by v0.13.1 or \
             earlier leaves such a file behind, and then no record is missing. This cannot be \
             told from a loss: see \"A range whose first file is range.segment\" in \
             docs/PRODUCTION_HA.md",
            before.path.display()
        ));
    }
    LogError::InvalidDescriptor(text)
}

/// The sealed segments of a range that is known to be whole, by offset, with
/// the sidecars rewritten that were missing or wrong.
fn in_order(env: &Env, mut sealed: Vec<UnmendedReader>) -> VtopLogResult<Vec<SegmentReader>> {
    sealed.sort_by_key(UnmendedReader::base_offset);
    sealed
        .into_iter()
        .map(|reader| reader.into_reader(env))
        .collect()
}

fn first_segment_path(directory: &Path, base_offset: u64) -> PathBuf {
    directory.join(format!("{}.active", segment_stem(base_offset)))
}

impl SegmentSet {
    /// Open every segment of the range in `directory`.
    ///
    /// Refuses to open a directory discovery quarantined anything in. A
    /// quarantined artifact means the layout is ambiguous — two active
    /// segments, overlapping intervals, a half-written atomic file — and
    /// opening the subset that happens to look fine would serve a range with a
    /// hole in it while reporting success.
    pub fn open_in(env: &Env, directory: impl AsRef<Path>) -> VtopLogResult<Option<Self>> {
        let directory = directory.as_ref().to_path_buf();
        // BEFORE anything else, including the truncation replay: a condemned
        // range must not be repaired into shape and then opened.
        refuse_if_condemned(env, &directory)?;
        // A truncation that died between its marker and its final rename is
        // not an ambiguous layout: the marker says exactly which segments
        // were doomed and what replaces them. Finish it BEFORE reading the
        // layout, so the discovery below sees the completed range instead of
        // quarantining the half-made one. A marker that does not decode is
        // different — it names an intent that cannot be honoured — so it
        // falls through to discovery, which quarantines it by name, and the
        // open refuses like any other ambiguity.
        finish_pending_truncation(env, &directory)?;
        // AFTER the truncation replay, same reasoning: a retention that died
        // between its marker and its final unlink is not an ambiguous layout —
        // the marker says exactly which prefix is doomed. Finish it before
        // discovery so the catalog sees the completed range (#290).
        finish_pending_retention(env, &directory)?;
        // The segments are read here, once, and handed to the range below.
        let mut found = discover_to_open(env, &directory)?;
        sweep_interrupted_writes(env, &directory, &found.catalog);
        // The roll-window repairs, to a fixed point: discarding a torn
        // successor can expose the orphan sidecar its roll wrote first, so
        // one pass is not always enough. Two suffice — the windows are
        // sequential — and the bound is a backstop, not a loop condition.
        let roll = pending_roll(env, &directory)?.ok();
        for _ in 0..3 {
            if sweep_roll_window_sidecar(env, &directory, &found.catalog)?
                || repair_roll_window_successor(env, &found.catalog)?
                || discard_unfinished_successor(env, &directory, &found.catalog, roll.as_ref())?
            {
                // The layout changed — a consumed sidecar, a rebuilt
                // boundary, or a discarded torn create — so re-read it: the
                // refusal below must describe what is on disk NOW, and a
                // healed tail must open normally. What was read before goes
                // first, or every segment would be held open twice.
                drop(found);
                found = discover_to_open(env, &directory)?;
            } else {
                break;
            }
        }
        let DiscoveredRange {
            catalog,
            sealed,
            mut tails,
        } = found;
        if !catalog.quarantined.is_empty() {
            // Name every quarantined bundle and its reasons in the refusal.
            // This error is what an operator sees at startup, and "N
            // bundles are quarantined" gives them nothing to act on — the
            // reason is the difference between deleting a stray .tmp file
            // and restoring from a replica.
            let details = catalog
                .quarantined
                .iter()
                .map(|bundle| {
                    let paths = bundle
                        .paths
                        .iter()
                        .map(|path| path.display().to_string())
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("[{paths}: {:?}]", bundle.reasons)
                })
                .collect::<Vec<_>>()
                .join("; ");
            return Err(LogError::InvalidDescriptor(format!(
                "range at {} has {} quarantined artifact bundle(s); refusing to open a subset \
                 of an ambiguous range: {details}",
                directory.display(),
                catalog.quarantined.len()
            )));
        }
        if catalog.entries.is_empty() {
            return Ok(None);
        }
        // The same check adoption needs, for the same reason: `validate_contiguous`
        // below compares OFFSETS, and two different ranges can abut perfectly.
        validate_single_lineage(&catalog.entries, &directory)?;

        let tail = tails.pop();
        if !tails.is_empty() {
            // Discovery already quarantines this, so reaching here means the
            // two disagree — refuse rather than pick.
            return Err(LogError::InvalidDescriptor(
                "range has more than one active segment".to_owned(),
            ));
        }
        let Some(tail) = tail else {
            // A crash between sealing a segment and creating its successor
            // leaves a range whose tail is closed. That is recoverable — open a
            // new active at its end — but it is a decision for a writer, not
            // something a reader should do silently. Typed, so the one caller
            // with the standing to be that writer can recognise it (#314).
            return Err(LogError::TailSealedWithoutSuccessor { directory });
        };

        // Before anything is written: a range that is refused stays as it was.
        if let Some((before, after)) = first_gap(&catalog.entries) {
            return Err(gap_between(before, after));
        }
        let sealed = in_order(env, sealed)?;
        let active = ActiveSegment::recover_checked(env, tail)?;
        // There is a tail, so whatever roll the marker spoke of is over. Left
        // behind, it could later vouch for a tail that somebody deleted.
        remove_roll_intent(env, &directory.join(ROLL_INTENT_FILE))?;

        let set = Self {
            env: env.clone(),
            directory,
            sealed,
            active: Some(active),
            resumes_at: 0,
            closed_base: 0,
            sidecar_bytes: HashMap::new(),
            marker_sync: None,
        };
        set.validate_contiguous()?;
        Ok(Some(set))
    }

    /// Open a received sealed prefix and mint the tail it needs to serve.
    ///
    /// The last unmet piece of #270. Segment transfer lands sealed segments and
    /// nothing else, and [`Self::open_in`] refuses a range whose tail is
    /// sealed:
    ///
    /// > range at {} has no active segment; its tail was sealed without a
    /// > successor
    ///
    /// That refusal is right and stays: a reader must not decide to extend a
    /// range it was only asked to read. Adoption is the writer that gets to
    /// decide, and this is the one place that decision is made.
    ///
    /// REFUSES A DIRECTORY THAT ALREADY HAS A TAIL, rather than adopting around
    /// it. A tail means the range is already live, and minting a second one
    /// would produce two writers for the same offsets — a split range that
    /// discovery would then quarantine, if it were lucky enough to notice.
    /// `open_in` is the call for that directory.
    pub fn adopt_in(
        env: &Env,
        directory: impl AsRef<Path>,
        successor_id: Uuid,
    ) -> VtopLogResult<Self> {
        let directory = directory.as_ref().to_path_buf();
        refuse_if_condemned(env, &directory)?;
        // BEFORE discovery, exactly as `open_in` does. An unfinished truncation
        // makes the layout below the half-made one, and minting a tail over a
        // prefix the marker still condemns would lose writes: the next
        // `open_in` finishes the intent and deletes that very tail, with
        // whatever was appended to it.
        finish_pending_truncation(env, &directory)?;
        // AFTER the truncation replay, same reasoning: a retention that died
        // between its marker and its final unlink is not an ambiguous layout —
        // the marker says exactly which prefix is doomed. Finish it before
        // discovery so the catalog sees the completed range (#290).
        finish_pending_retention(env, &directory)?;
        let mut found = discover_to_open(env, &directory)?;
        sweep_interrupted_writes(env, &directory, &found.catalog);
        // Adoption is exactly the writer the roll-window sidecar is waiting
        // for, and `open_successor_in` rewrites that sidecar from the sealed
        // predecessor — so consuming the orphan here loses nothing.
        if sweep_roll_window_sidecar(env, &directory, &found.catalog)? {
            drop(found);
            found = discover_to_open(env, &directory)?;
        }
        let DiscoveredRange {
            catalog, sealed, ..
        } = found;
        if !catalog.quarantined.is_empty() {
            return Err(LogError::InvalidDescriptor(format!(
                "range at {} has {} quarantined artifact bundle(s); refusing to adopt an \
                 ambiguous range, because a tail minted onto a prefix with a hole in it would \
                 make the hole permanent",
                directory.display(),
                catalog.quarantined.len()
            )));
        }
        // One range, not several that happen to abut. Offsets alone cannot tell
        // the difference and discovery does not look across ranges at all.
        validate_single_lineage(&catalog.entries, &directory)?;

        if let Some(tail) = catalog
            .entries
            .iter()
            .find(|entry| entry.state == CatalogSegmentState::Active)
        {
            return Err(LogError::InvalidDescriptor(format!(
                "range at {} already has an active segment at {}; adoption mints a tail and this \
                 range has one, so a second would give the same offsets two writers. Use \
                 `open_in` for a range that is already live.",
                directory.display(),
                tail.path.display()
            )));
        }
        if sealed.is_empty() {
            return Err(LogError::InvalidDescriptor(format!(
                "range at {} holds no sealed segments; there is nothing to adopt and no offset \
                 to begin a tail at. Use `create_in` for a new range.",
                directory.display()
            )));
        }
        // Contiguity BEFORE the tail is minted. The wire decoder refuses a
        // gapped listing (#292) and discovery refuses an ambiguous directory,
        // but neither covers bytes that arrived by other means — a restored
        // backup, a hand-copied directory. Minting a tail onto a prefix with a
        // hole would bless the hole: the range opens from then on, and the
        // missing offsets are simply never served.
        if let Some((before, after)) = first_gap(&catalog.entries) {
            return Err(LogError::InvalidDescriptor(format!(
                "cannot adopt {}: sealed segments are not contiguous — {} ends at offset {} but \
                 {} begins at {}. Adopting would make the gap permanent.",
                directory.display(),
                before.path.display(),
                before.next_offset,
                after.path.display(),
                after.descriptor.base_offset
            )));
        }
        let sealed = in_order(env, sealed)?;

        let last = sealed.last().expect("checked non-empty above");
        let active = crate::segment::open_successor_in(env, last.path(), successor_id)?;

        let set = Self {
            env: env.clone(),
            directory,
            sealed,
            active: Some(active),
            resumes_at: 0,
            closed_base: 0,
            sidecar_bytes: HashMap::new(),
            marker_sync: None,
        };
        // The same invariant `open_in` ends on, so an adopted range and a
        // reopened one are the same thing by the time either is returned.
        set.validate_contiguous()?;
        Ok(set)
    }

    /// Finish a roll that a crash interrupted: give the range the tail it was
    /// about to get, and return it open. Unless the roll's own marker proves
    /// that this is what happened, nothing is changed and the reason is
    /// returned (#727).
    ///
    /// For the writer that owns the range, after [`Self::open_in`] answered
    /// [`LogError::TailSealedWithoutSuccessor`]. The same directory is left
    /// when somebody deletes the newest segment's files, which may have held
    /// acknowledged records, so the layout alone must not be acted on.
    pub fn finish_interrupted_roll_in(
        env: &Env,
        directory: impl AsRef<Path>,
    ) -> VtopLogResult<Result<Self, UnprovenRoll>> {
        let directory = directory.as_ref();
        let roll = match pending_roll(env, directory)? {
            Ok(roll) => roll,
            Err(unproven) => return Ok(Err(unproven)),
        };
        if segment_the_roll_sealed(&roll, &StartupCatalog::discover_in(env, directory)?).is_none() {
            return Ok(Err(UnprovenRoll::MarkerOfAnotherRoll));
        }
        let successor_id = Uuid::from_u128(env.rng.next_u128());
        Self::adopt_in(env, directory, successor_id).map(Ok)
    }

    /// The range's first segment, if all the directory holds is that segment
    /// without its commit boundary: what an interrupted creation leaves, or
    /// what is left after losing the rest. Changes nothing.
    pub fn unfinished_first_segment_in(
        env: &Env,
        directory: impl AsRef<Path>,
        base_offset: u64,
    ) -> VtopLogResult<Option<PathBuf>> {
        let directory = directory.as_ref();
        let active_path = first_segment_path(directory, base_offset);
        Ok(unfinished_first_segment(env, directory, &active_path)?.map(|_| active_path))
    }

    /// Finish creating a range's first segment where an earlier attempt was
    /// interrupted, by a crash or a full disk. Call it before
    /// [`Self::open_in`], with what [`Self::create_in`] would be given.
    ///
    /// `open_in` refuses what such an attempt leaves, a header cut short or
    /// one with no commit boundary, and cannot tell it from damage: with no
    /// sealed predecessor nothing on disk says what the header should have
    /// been. The creator knows, so it is the one to ask (#727).
    ///
    /// Acts only on a file that is provably empty and provably this creation's
    /// own (see [`UnfinishedCreation`]); any other directory is left exactly
    /// as found, for `open_in` to open or refuse.
    pub fn finish_creation_in(
        env: &Env,
        directory: impl AsRef<Path>,
        descriptor: &SegmentDescriptor,
        config: crate::SegmentConfig,
    ) -> VtopLogResult<UnfinishedCreation> {
        finish_creation(env, directory.as_ref(), descriptor.base_offset, || {
            FirstSegmentHeader::v1(descriptor, config)
        })
    }

    /// [`Self::finish_creation_in`] for a range created by
    /// [`Self::create_v2_in`].
    pub fn finish_creation_v2_in(
        env: &Env,
        directory: impl AsRef<Path>,
        descriptor: &crate::SegmentDescriptorV2,
        config: crate::SegmentConfigV2,
    ) -> VtopLogResult<UnfinishedCreation> {
        finish_creation(env, directory.as_ref(), descriptor.base_offset, || {
            FirstSegmentHeader::v2(descriptor, config)
        })
    }

    /// Create a range's first segment.
    pub fn create_in(
        env: &Env,
        directory: impl AsRef<Path>,
        descriptor: SegmentDescriptor,
        config: crate::SegmentConfig,
    ) -> VtopLogResult<Self> {
        let directory = directory.as_ref().to_path_buf();
        let path = directory.join(format!("{}.active", segment_stem(descriptor.base_offset)));
        let active = ActiveSegment::create_in(env, &path, descriptor, config)?;
        Ok(Self {
            env: env.clone(),
            directory,
            sealed: Vec::new(),
            active: Some(active),
            resumes_at: 0,
            closed_base: 0,
            sidecar_bytes: HashMap::new(),
            marker_sync: None,
        })
    }

    /// Create a range's first segment in the proof-carrying v2 format.
    pub fn create_v2_in(
        env: &Env,
        directory: impl AsRef<Path>,
        descriptor: crate::SegmentDescriptorV2,
        config: crate::SegmentConfigV2,
    ) -> VtopLogResult<Self> {
        let directory = directory.as_ref().to_path_buf();
        let path = directory.join(format!("{}.active", segment_stem(descriptor.base_offset)));
        let active = ActiveSegment::create_v2_in(env, &path, descriptor, config)?;
        Ok(Self {
            env: env.clone(),
            directory,
            sealed: Vec::new(),
            active: Some(active),
            resumes_at: 0,
            closed_base: 0,
            sidecar_bytes: HashMap::new(),
            marker_sync: None,
        })
    }

    /// Append a group, minting the successor's identity from this set's own
    /// environment if the append forces a roll.
    ///
    /// [`Self::append_group`] takes the successor id as a parameter because
    /// crash sweeps need it deterministic per step. A broker's produce path
    /// has no meaningful id to choose, and threading a UUID through every
    /// produce call just to discard it when no roll happens would put the
    /// minting far from the one place that already owns an rng — the same
    /// place cross-segment truncation mints its replacement id.
    pub fn append_group_minting(
        &mut self,
        records: &[LogRecord],
        durability: Durability,
    ) -> VtopLogResult<Vec<crate::AppendOutcome>> {
        let successor_id = Uuid::from_u128(self.env.rng.next_u128());
        self.append_group(records, durability, successor_id)
    }

    /// Advance the tail's durable commit boundary.
    ///
    /// Sealed segments are durable by construction — sealing commits first —
    /// so committing a range is exactly committing its tail. This exists so a
    /// follower batching appends under one durability barrier does not have
    /// to know which segment the barrier lands on.
    pub fn commit(&mut self) -> VtopLogResult<u64> {
        self.heal_tail()?;
        self.tail_mut().commit()
    }

    /// Rebuild a tail that can no longer write from what is on disk, so a
    /// range recovers from a transient storage failure — a full disk, above
    /// all — without a process restart (#881).
    ///
    /// Two states reach here. A tail POISONED by a failed write, which refuses
    /// every later append for good, by design: after a failed write or fsync
    /// its in-memory state cannot be trusted to match the file. And a tail
    /// SEALED underneath a roll that failed after its rename, which refuses
    /// appends because its file is no longer active. Either way the durable
    /// state is a crash state the open path already recovers, so this does
    /// what a restart would do for this range: reopen it — and, for the
    /// stranded seal only, adopt a successor onto the sealed tail, the step
    /// the failed roll was about to take.
    ///
    /// It is a no-op for a healthy tail, so every write path calls it first.
    ///
    /// The rebuilt range must hold EXACTLY what this one does: the same
    /// first offset, or the one of a retention that failed half-way and that
    /// reopening finished, the same next offset, all of it committed. Records the
    /// failed write itself left past that offset are cut, since its caller
    /// was told it failed. Any other difference is refused and the range
    /// stays as it is, failing closed, because the broker above has served
    /// and replicated from this view and a silent rewind would put two
    /// histories under one epoch.
    ///
    /// That is also why a tail holding records it has not committed is not
    /// rebuilt here: recovery would cut them, and the append that called this
    /// would land below the offset its caller checked. A follower gets there
    /// when the one commit of a whole group fails. It gives those records up
    /// with [`Self::truncate_to`], which rebuilds such a tail.
    fn heal_tail(&mut self) -> VtopLogResult<()> {
        let Some(tail) = self.active.as_ref() else {
            // A cut across segments or a header rewrite failed, and so did
            // the reopening after it. The directory is a crash state all the
            // same: finish it as a restart would, now that this may succeed.
            let Some(mut rebuilt) = Self::open_in(&self.env, &self.directory)? else {
                return Err(LogError::WriterPoisoned);
            };
            // It has answered as if the cut were done, so it has to be.
            if rebuilt.next_offset() > self.resumes_at {
                rebuilt.truncate_to(self.resumes_at)?;
            }
            if !self.may_begin_at(rebuilt.base_offset()) || rebuilt.next_offset() != self.resumes_at
            {
                return Err(LogError::InvalidDescriptor(format!(
                    "range at {} reopened as offsets {}..{} after a failed cut, but this process \
                     was serving {}..{}; refusing to replace the range it served with a \
                     different one. Restart the node so the range is recovered as a whole.",
                    self.directory.display(),
                    rebuilt.base_offset(),
                    rebuilt.next_offset(),
                    self.base_offset(),
                    self.resumes_at,
                )));
            }
            self.replace_with(rebuilt);
            return Ok(());
        };
        if !tail.is_poisoned() && !tail.is_sealed() {
            return Ok(());
        }
        let next = tail.next_offset();
        if tail.committed_offset() != next {
            return Err(LogError::WriterPoisoned);
        }
        self.rebuild_tail(next)
    }

    /// Reopen the range from disk so that it ends at `next`, the offset its
    /// tail is committed through. On an error the range stays as it is.
    fn rebuild_tail(&mut self, next: u64) -> VtopLogResult<()> {
        let stranded = self.tail().is_sealed();
        let base = self.base_offset();
        let mut rebuilt = match Self::open_in(&self.env, &self.directory) {
            Ok(Some(rebuilt)) => rebuilt,
            Ok(None) => {
                return Err(LogError::InvalidDescriptor(format!(
                    "range at {} holds no segments on disk, but this process was serving \
                     offsets {base}..{next} from it; refusing to rebuild an empty range in \
                     its place",
                    self.directory.display()
                )))
            }
            Err(LogError::TailSealedWithoutSuccessor { .. }) if stranded => {
                let successor_id = Uuid::from_u128(self.env.rng.next_u128());
                Self::adopt_in(&self.env, &self.directory, successor_id)?
            }
            Err(error) => return Err(error),
        };
        // Records past `next` are the failed write itself: it reached the
        // disk — a commit boundary published before the directory fsync that
        // failed, say — but its append reported the failure, so nothing
        // acknowledged them and no fetch saw them (fetches stop at the
        // committed offset this view never advanced). A restart would serve
        // them; this rebuild cuts them, so the range is exactly the one the
        // broker above has been answering from.
        let same_start = self.may_begin_at(rebuilt.base_offset());
        if same_start && rebuilt.next_offset() > next {
            rebuilt.truncate_to(next)?;
        }
        if !same_start || rebuilt.next_offset() != next || rebuilt.committed_offset() != next {
            return Err(LogError::InvalidDescriptor(format!(
                "range at {} reopened as offsets {}..{} (committed through {}), but this \
                 process was serving {base}..{next}; refusing to replace the range it served \
                 with a different one. Restart the node so the range is recovered as a whole.",
                self.directory.display(),
                rebuilt.base_offset(),
                rebuilt.next_offset(),
                rebuilt.committed_offset(),
            )));
        }
        self.replace_with(rebuilt);
        Ok(())
    }

    /// Sync the commit marker beside the records from now on, not after them
    /// (#596): one sync less in a row for every commit, and nothing else
    /// changes. It takes one thread, from the first commit of new records until
    /// this range is dropped. So this is for a log that somebody waits for, not
    /// for a tool that opens one.
    pub fn sync_marker_beside_records(&mut self) {
        self.marker_sync = Some(Arc::default());
        if let Some(tail) = self.active.as_mut() {
            tail.set_marker_sync(self.marker_sync.clone());
        }
    }

    /// Whether [`Self::sync_marker_beside_records`] was called.
    pub fn syncs_marker_beside_records(&self) -> bool {
        self.marker_sync.is_some()
    }

    fn put_tail(&mut self, mut tail: ActiveSegment) {
        tail.set_marker_sync(self.marker_sync.clone());
        self.active = Some(tail);
    }

    /// Go on as `rebuilt`, the same range opened again.
    fn replace_with(&mut self, rebuilt: Self) {
        let marker_sync = self.marker_sync.take();
        *self = rebuilt;
        self.marker_sync = marker_sync;
        if let Some(tail) = self.active.take() {
            self.put_tail(tail);
        }
    }

    /// Whether the range reopened from disk may begin at `base`: where this
    /// one begins, or where one of its later segments does. The second is a
    /// [`Self::retain`] whose marker reached the disk and which then failed:
    /// opening the range finishes it.
    fn may_begin_at(&self, base: u64) -> bool {
        self.sealed
            .iter()
            .any(|sealed| sealed.base_offset() == base)
            || self.tail_base() == base
    }

    /// Every segment must begin where the previous one ended.
    ///
    /// A gap is unreadable and an overlap means two segments claim the same
    /// offset. Discovery rejects overlaps on its own; this also catches a gap,
    /// which it does not, because a gap looks like two individually valid
    /// segments.
    fn validate_contiguous(&self) -> VtopLogResult<()> {
        let mut expected: Option<u64> = None;
        for reader in &self.sealed {
            if let Some(expected) = expected {
                if reader.base_offset() != expected {
                    let state = CatalogSegmentState::Sealed;
                    return Err(gap_error(state, reader.base_offset(), expected));
                }
            }
            expected = Some(reader.next_offset());
        }
        if let Some(expected) = expected {
            if self.tail().base_offset() != expected {
                let state = CatalogSegmentState::Active;
                return Err(gap_error(state, self.tail().base_offset(), expected));
            }
        }
        Ok(())
    }

    /// Where this range's segments live.
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// First offset the range holds.
    pub fn base_offset(&self) -> u64 {
        self.sealed
            .first()
            .map(SegmentReader::base_offset)
            .unwrap_or_else(|| self.tail_base())
    }

    /// Whether the range has no tail: a cut or a header rewrite failed, and
    /// so did the reopening after it. The next write tries that again.
    pub fn is_closed(&self) -> bool {
        self.active.is_none()
    }

    /// Whether what this value says about the range's records is what a restart
    /// would find. Not after a write failed: records the caller was told are
    /// not written can be on disk, and [`Self::knows_producer`] does not know
    /// of them. And not without a tail. The next write that succeeds settles it.
    pub fn is_settled(&self) -> bool {
        self.active
            .as_ref()
            .is_some_and(|tail| !tail.is_poisoned() && !tail.is_sealed())
    }

    fn tail_base(&self) -> u64 {
        self.active
            .as_ref()
            .map_or(self.closed_base, ActiveSegment::base_offset)
    }

    /// First offset it does not hold.
    pub fn next_offset(&self) -> u64 {
        self.active
            .as_ref()
            .map_or(self.resumes_at, ActiveSegment::next_offset)
    }

    /// Durably committed frontier of the range.
    pub fn committed_offset(&self) -> u64 {
        self.active
            .as_ref()
            .map_or(self.resumes_at, ActiveSegment::committed_offset)
    }

    /// Sealed segments, oldest first. This is what a transfer ships and what
    /// retention would delete from.
    pub fn sealed(&self) -> &[SegmentReader] {
        &self.sealed
    }

    pub fn active(&self) -> &ActiveSegment {
        self.tail()
    }

    /// [`ActiveSegment::held_offset`] of the tail, whose producer state is
    /// the range's (a roll carries it to the successor) and is what an append
    /// is deduplicated against.
    pub fn held_offset(&self, record: &LogRecord) -> Option<u64> {
        self.tail().held_offset(record)
    }

    /// [`ActiveSegment::below_retry_window`] of the tail.
    pub fn below_retry_window(&self, record: &LogRecord) -> bool {
        self.tail().below_retry_window(record)
    }

    /// [`ActiveSegment::knows_producer`] of the tail.
    pub fn knows_producer(&self, producer_id: Uuid, producer_epoch: u64) -> bool {
        self.tail().knows_producer(producer_id, producer_epoch)
    }

    /// [`ActiveSegment::next_sequence`] of the tail. Zero without a tail, until
    /// a write path has reopened it.
    pub fn next_sequence(&self, producer_id: Uuid, producer_epoch: u64) -> u64 {
        self.active
            .as_ref()
            .map_or(0, |tail| tail.next_sequence(producer_id, producer_epoch))
    }

    /// [`ActiveSegment::remembered_offsets`] of the tail.
    pub fn remembered_offsets(&self, producer_id: Uuid, producer_epoch: u64) -> Option<(u64, u64)> {
        self.tail().remembered_offsets(producer_id, producer_epoch)
    }

    /// [`ActiveSegment::first_sequence_from`] of the tail. Zero without a tail,
    /// as [`Self::next_sequence`].
    pub fn first_sequence_from(&self, producer_id: Uuid, producer_epoch: u64, offset: u64) -> u64 {
        self.active.as_ref().map_or(0, |tail| {
            tail.first_sequence_from(producer_id, producer_epoch, offset)
        })
    }

    pub fn active_mut(&mut self) -> &mut ActiveSegment {
        self.tail_mut()
    }

    /// The tail. Present except transiently inside [`Self::truncate_to`]'s
    /// cross-segment path and [`Self::reconfigure`]'s empty-tail rewrite — or
    /// after either failed and the reopening that follows failed too, until a
    /// write path reopens it. A failed roll keeps it (#881).
    fn tail(&self) -> &ActiveSegment {
        self.active
            .as_ref()
            .expect("the tail is absent only mid-truncation or mid-rewrite, or after one failed")
    }

    fn tail_mut(&mut self) -> &mut ActiveSegment {
        self.active
            .as_mut()
            .expect("the tail is absent only mid-truncation or mid-rewrite, or after one failed")
    }

    /// Append a group, rolling if it does not fit in the tail.
    ///
    /// The bound is not re-derived here. `append_group` already refuses a batch
    /// that would exceed `max_segment_bytes`, and it refuses BEFORE writing any
    /// bytes — so the refusal is the signal to roll, and a second size estimate
    /// living here could only disagree with the one that matters.
    ///
    /// That refusal is what a range hitting its limit does today: it errors.
    /// Rolling turns it into a boundary.
    ///
    /// The retry lands the WHOLE group in the successor. A group split across a
    /// roll would leave half of a producer's commit group either side of a
    /// boundary, and the two halves could then be transferred, truncated, or
    /// retained independently of each other.
    /// Append to the tail WITHOUT rolling at the bound; the limit errors
    /// surface exactly as a single-segment range reported them.
    ///
    /// For callers whose durability is being deliberately withheld — the
    /// fault harness's fsync hold. A roll seals the tail, and sealing makes
    /// bytes durable, which would silently commit records the injection
    /// promised were still at risk of dying with a crash. Refusing at the
    /// bound keeps that promise exact; nothing in production appends through
    /// this.
    pub fn append_group_tail_only(
        &mut self,
        records: &[LogRecord],
        durability: Durability,
    ) -> VtopLogResult<Vec<crate::AppendOutcome>> {
        self.heal_tail()?;
        self.tail_mut().append_group(records, durability)
    }

    pub fn append_group(
        &mut self,
        records: &[LogRecord],
        durability: Durability,
        successor_id: Uuid,
    ) -> VtopLogResult<Vec<crate::AppendOutcome>> {
        self.heal_tail()?;
        match self.tail_mut().append_group(records, durability) {
            Err(LogError::SegmentByteLimit { .. }) | Err(LogError::SegmentRecordLimit { .. }) => {}
            other => return other,
        }
        // An empty tail that still cannot hold the group means the group is
        // larger than a whole segment. Rolling would produce another empty
        // segment and fail identically, so report the original limit rather
        // than looping.
        if self.tail().next_offset() == self.tail().base_offset() {
            return self.tail_mut().append_group(records, durability);
        }
        self.roll(successor_id)?;
        self.tail_mut().append_group(records, durability)
    }

    /// Seal the tail and open a successor at its end.
    ///
    /// The successor inherits its predecessor's configuration, including its
    /// roll thresholds: a segment's limits live in its header, and a range
    /// carries them forward from the moment it was created.
    pub fn roll(&mut self, successor_id: Uuid) -> VtopLogResult<()> {
        self.heal_tail()?;
        // A segment holding nothing would seal into an empty sealed segment and
        // an identically-based successor, so rolling it is a no-op that costs a
        // file.
        if self.tail().next_offset() == self.tail().base_offset() {
            return Ok(());
        }
        // The tail is borrowed, not taken (#881). If the roll fails it stays
        // here — unchanged, poisoned, or sealed underneath and still readable
        // — so the range keeps answering, and the next write rebuilds it from
        // disk. It used to be taken and left `None` on failure, and a full
        // disk at a roll then made every later call panic.
        let tail = self
            .active
            .as_mut()
            .expect("the tail is absent only mid-truncation or mid-rewrite, or after one failed");
        let (sealed, successor) = roll_in_with(&self.env, tail, successor_id, None)?;
        self.put_tail(successor);
        self.sealed.push(sealed);
        Ok(())
    }

    /// [`Self::roll`], minting the successor's identity from this set's own
    /// environment — for a caller with no meaningful id to choose, like a
    /// leader sealing its tail on demand (#306). Same minting as
    /// `append_group_minting` and cross-segment truncation.
    pub fn roll_minting(&mut self) -> VtopLogResult<()> {
        let successor_id = Uuid::from_u128(self.env.rng.next_u128());
        self.roll(successor_id)
    }

    /// Change the range's roll thresholds, from the tail forward (#314).
    ///
    /// A segment's limits live in its header and nowhere else, and that
    /// stays true here: the new thresholds take effect by putting a NEW
    /// header in front of the log — sealing the tail and opening a successor
    /// under the new limits — never by mutating a header that existing bytes
    /// were already validated against. Every sealed segment, and the sealed
    /// former tail, keeps describing exactly the records it holds, which is
    /// why narrowing and raising are the same operation: no live segment's
    /// contract changes, a new segment simply starts under a new one. It is
    /// also why nothing here needs remembering — reopen, adoption, and
    /// cross-segment truncation all rebuild the tail from a header that now
    /// carries the reconfigured limits.
    ///
    /// Validation happens FIRST, under the rules of the tail's ACTUAL
    /// format: the v1 and v2 frame overheads differ, so a group bound that
    /// fits one framed v1 record can be one byte too small for the same
    /// record framed as v2 — and it must be refused before the seal, not
    /// discovered after it has left the range tail-less.
    ///
    /// An override that changes nothing is a no-op: rolling for it would
    /// seal a segment purely to re-state its own limits. A tail holding no
    /// records has its header rewritten in place instead of rolling, because
    /// sealing it would leave an empty sealed segment.
    pub fn reconfigure(
        &mut self,
        thresholds: RollThresholds,
        successor_id: Uuid,
    ) -> VtopLogResult<ReconfigureOutcome> {
        self.heal_tail()?;
        let candidate = match self.tail().config_v2() {
            Some(current) => {
                let applied = thresholds.applied_to_v2(current);
                if applied == current {
                    return Ok(ReconfigureOutcome::Unchanged);
                }
                SuccessorConfig::V2(applied.validate()?)
            }
            None => {
                let current = self.tail().config();
                let applied = thresholds.applied_to(current);
                if applied == current {
                    return Ok(ReconfigureOutcome::Unchanged);
                }
                SuccessorConfig::V1(applied.validate()?)
            }
        };
        if self.tail().next_offset() == self.tail().base_offset() {
            self.resumes_at = self.tail().next_offset();
            self.closed_base = self.tail().base_offset();
            let active = self.active.take().expect(
                "the tail is absent only mid-truncation or mid-rewrite, or after one failed",
            );
            return match rewrite_empty_header_in_place(&self.env, active, candidate) {
                Ok(replacement) => {
                    self.put_tail(replacement);
                    Ok(ReconfigureOutcome::RewrittenInPlace)
                }
                Err(error) => {
                    // Not left without a tail if the disk answers again.
                    let _ = self.heal_tail();
                    Err(error)
                }
            };
        }
        // Borrowed, as in `roll` (#881): a failed roll keeps the tail.
        let tail = self
            .active
            .as_mut()
            .expect("the tail is absent only mid-truncation or mid-rewrite, or after one failed");
        let (sealed, successor) = roll_in_with(&self.env, tail, successor_id, Some(candidate))?;
        let successor_base = successor.base_offset();
        self.put_tail(successor);
        self.sealed.push(sealed);
        Ok(ReconfigureOutcome::Rolled { successor_base })
    }

    /// [`Self::reconfigure`], minting the successor's identity from this
    /// set's own environment — the same minting `append_group_minting` and
    /// cross-segment truncation use.
    pub fn reconfigure_minting(
        &mut self,
        thresholds: RollThresholds,
    ) -> VtopLogResult<ReconfigureOutcome> {
        let successor_id = Uuid::from_u128(self.env.rng.next_u128());
        self.reconfigure(thresholds, successor_id)
    }

    /// Adopt a stranded range — tail sealed, successor never created — so a
    /// reconfigure can proceed, VALIDATING FIRST (#314).
    ///
    /// Adoption mutates the directory: it mints a tail. A resume that
    /// adopted and then discovered the thresholds invalid would leave the
    /// range changed by a command that reported failure — startable, under
    /// limits the operator never confirmed. So the thresholds are checked
    /// against the LAST SEALED segment's header before anything is written:
    /// that header is exactly what the adopted tail will inherit, so the
    /// validation answers for the config `reconfigure` will really see. On
    /// any refusal the directory is byte-for-byte what this call found.
    ///
    /// Returns the adopted set with its tail still at the sealed header's
    /// limits; the caller runs [`Self::reconfigure_minting`] on it, which
    /// takes the empty-tail rewrite path.
    pub fn adopt_for_reconfigure(
        env: &Env,
        directory: impl AsRef<Path>,
        thresholds: RollThresholds,
        successor_id: Uuid,
    ) -> VtopLogResult<Self> {
        let directory = directory.as_ref().to_path_buf();
        // A read-only pass: discovery reports, it never writes.
        let catalog = StartupCatalog::discover_in(env, &directory)?;
        let last_sealed = catalog
            .entries
            .iter()
            .filter(|entry| entry.state == CatalogSegmentState::Sealed)
            .max_by_key(|entry| entry.descriptor.base_offset)
            .ok_or_else(|| {
                LogError::InvalidDescriptor(format!(
                    "range at {} has no sealed segment to adopt a tail onto",
                    directory.display()
                ))
            })?;
        let reader = SegmentReader::open_in(env, &last_sealed.path)?;
        match reader.config_v2() {
            Some(current) => {
                let applied = thresholds.applied_to_v2(current);
                if applied != current {
                    applied.validate()?;
                }
            }
            None => {
                let current = reader.config();
                let applied = thresholds.applied_to(current);
                if applied != current {
                    applied.validate()?;
                }
            }
        }
        drop(reader);
        Self::adopt_in(env, &directory, successor_id)
    }

    /// Reclaim sealed segments from the FRONT of the range until the policy
    /// is satisfied (#290).
    ///
    /// Deletion is only ever a strict prefix drop of whole sealed segments —
    /// the tail is never touched, and the surviving front stays contiguous
    /// with everything above it. Eligibility is doubly bounded:
    ///
    /// * by the POLICY: segments are dropped oldest-first only while the
    ///   range's records (sealed content plus the tail's current frames)
    ///   exceed `max_total_bytes`, or its records and producer sidecars
    ///   together do and the drop leaves at least half of it in records
    ///   (#727);
    /// * by the FLOOR: a segment whose `next_offset` exceeds `floor` is never
    ///   dropped, whatever the policy says. The caller passes the offset
    ///   below which records are acknowledged (cluster-committed); data that
    ///   only this replica may hold is not reclaimable disk, it is the
    ///   durability the quorum was promised.
    ///
    /// Crash-safe under a durable intent marker, exactly as cross-segment
    /// truncation is: the marker is written before the first unlink, and an
    /// interrupted retention is finished by the next open rather than leaving
    /// a partially-deleted front bundle that discovery would quarantine.
    ///
    /// A dropped segment's producer frontier survives by construction — it
    /// was inherited into its successor's `.producers` sidecar at roll time —
    /// and a consumer whose cursor points into the reclaimed prefix gets
    /// [`LogError::OffsetBelowRange`] from [`Self::fetch_through`], not a
    /// silent skip.
    pub fn retain(
        &mut self,
        policy: &RetentionPolicy,
        floor: u64,
    ) -> VtopLogResult<RetentionOutcome> {
        // FINISH BEFORE STARTING. A previous pass may have failed between its
        // marker and its last unlink; the caller keeps serving and calls
        // retain again on a later append. Writing a fresh marker over the
        // unfinished one would forget its doomed list — files half-deleted
        // under the old intent would be orphans no recovery ever revisits,
        // and discovery would quarantine the range for them. Completing the
        // old intent first makes the live path self-healing, exactly as the
        // next open would be; if the finish fails again, the error propagates
        // and the OLD marker stays authoritative for the next attempt.
        finish_pending_retention(&self.env, &self.directory)?;
        let bound = policy.max_total_bytes;
        let sidecars = self.producer_sidecar_sizes();
        let mut producer_state_bytes: u64 = sidecars.iter().sum();
        let sealed_bytes: u64 = self
            .sealed
            .iter()
            .map(|reader| reader.content_bytes())
            .sum();
        let mut retained_bytes = sealed_bytes + self.tail().content_bytes();
        let mut bytes_removed = 0_u64;
        let mut cut = 0_usize;
        let blocked = loop {
            if retained_bytes.saturating_add(producer_state_bytes) <= bound {
                break None;
            }
            let Some(oldest) = self.sealed.get(cut) else {
                break Some(if retained_bytes <= bound {
                    RetentionBlocked::ProducerState
                } else {
                    RetentionBlocked::ActiveSegment
                });
            };
            let left = retained_bytes - oldest.content_bytes();
            if retained_bytes <= bound && left < bound.div_ceil(2) {
                break Some(RetentionBlocked::ProducerState);
            }
            if oldest.next_offset() > floor {
                break Some(RetentionBlocked::CommittedFloor);
            }
            bytes_removed += oldest.content_bytes();
            retained_bytes = left;
            producer_state_bytes -= sidecars[cut];
            cut += 1;
        };
        if cut == 0 {
            return Ok(RetentionOutcome {
                retained_bytes,
                producer_state_bytes,
                blocked,
                ..RetentionOutcome::default()
            });
        }
        let doomed: Vec<RetainedSegment> = self.sealed[..cut]
            .iter()
            .map(|reader| RetainedSegment {
                segment_id: reader.segment_id(),
                base_offset: reader.base_offset(),
            })
            .collect();
        let new_base = self
            .sealed
            .get(cut)
            .map(|reader| reader.base_offset())
            .unwrap_or_else(|| self.tail().base_offset());
        let intent = RetentionIntent { new_base, doomed };
        // POINT OF NO RETURN. Once the marker is durable the retention is
        // promised: a crash after this line is finished by the next open.
        write_atomic(
            &self.env,
            &self.directory.join(RETENTION_INTENT_FILE),
            &intent.encode()?,
        )?;
        // In-memory state first, so a failure while unlinking leaves this set
        // agreeing with what recovery will produce rather than serving
        // readers over deleted files.
        self.sealed.drain(..cut);
        finish_retention(&self.env, &self.directory, &intent)?;
        Ok(RetentionOutcome {
            segments_removed: cut,
            bytes_removed,
            retained_bytes,
            producer_state_bytes,
            blocked,
        })
    }

    /// The size of each segment's producer sidecar, oldest first and the
    /// tail's last. Zero for a range's first segment, which has none, and for
    /// one whose size cannot be read: that must not stop records over the
    /// bound from being reclaimed. It is said once and tried again by the next
    /// pass.
    fn producer_sidecar_sizes(&mut self) -> Vec<u64> {
        let tail = self.tail();
        let tail_id = tail
            .descriptor_v2()
            .map(|descriptor| descriptor.segment_id)
            .unwrap_or_else(|| tail.v1_descriptor_view().segment_id);
        let segments: Vec<(Uuid, &Path)> = self
            .sealed
            .iter()
            .map(|reader| (reader.segment_id(), reader.path()))
            .chain([(tail_id, tail.path())])
            .collect();
        let mut known = HashMap::with_capacity(segments.len());
        let mut sizes = Vec::with_capacity(segments.len());
        for (segment_id, path) in segments {
            let tried = self.sidecar_bytes.get(&segment_id).copied();
            let size = tried.flatten().or_else(|| {
                let sidecar = path.with_extension("producers");
                match sidecar_size(&self.env, &sidecar) {
                    Ok(size) => Some(size),
                    Err(error) => {
                        if tried.is_none() {
                            crate::stderr_line!(
                                "the size of {} could not be read, so retention counts it as \
                                 zero until it can be: {error}",
                                sidecar.display()
                            );
                        }
                        None
                    }
                }
            });
            known.insert(segment_id, size);
            sizes.push(size.unwrap_or(0));
        }
        self.sidecar_bytes = known;
        sizes
    }

    /// Discard every record at or above `offset`.
    ///
    /// The repair for a replica that diverged from its range's current
    /// leadership (#240).
    ///
    /// A cut inside the tail is the single-segment case, unchanged. A cut
    /// below the tail deletes whole segments and replaces the tail, which is
    /// only crash-safe under a durable intent marker; see
    /// [`Self::truncate_across_segments`] for the protocol.
    ///
    /// A tail whose commit failed holds records it never committed, and no
    /// write rebuilds it (see [`Self::heal_tail`]). A cut at or below the
    /// committed offset takes those records in any case, so it does.
    pub fn truncate_to(&mut self, offset: u64) -> VtopLogResult<crate::TruncateOutcome> {
        match self.active.as_ref() {
            Some(tail) if tail.is_poisoned() && offset <= tail.committed_offset() => {
                self.rebuild_tail(tail.committed_offset())?;
            }
            _ => self.heal_tail()?,
        }
        if offset > self.next_offset() {
            return Err(LogError::TruncateBeyondTail {
                requested: offset,
                next_offset: self.next_offset(),
            });
        }
        if offset < self.tail().base_offset() {
            return self.truncate_across_segments(offset);
        }
        self.truncate_tail(offset)
    }

    /// A cut inside the tail. Once it has begun, the tail's own view is the
    /// one from before the cut while the file may already be shorter. Such a
    /// tail must not go on answering: it claims records that are gone, and a
    /// follower acknowledged them to its leader. So it is given up, as in
    /// [`Self::truncate_across_segments`], and the range reopened. The commit
    /// boundary shrinks before the file does, so an open finds the cut done or
    /// the whole tail.
    fn truncate_tail(&mut self, offset: u64) -> VtopLogResult<crate::TruncateOutcome> {
        let (base, next) = (self.tail().base_offset(), self.next_offset());
        let bytes = self.tail().content_bytes();
        let error = match self.tail_mut().truncate_to(offset) {
            Ok(outcome) => return Ok(outcome),
            Err(error) => error,
        };
        if !self.tail().is_poisoned() {
            // Refused before anything was changed.
            return Err(error);
        }
        drop(self.active.take());
        self.resumes_at = offset;
        self.closed_base = base;
        if let Ok(Some(rebuilt)) = Self::open_in(&self.env, &self.directory) {
            let reached = rebuilt.next_offset();
            if reached == offset || reached == next {
                self.replace_with(rebuilt);
            }
            if reached == offset {
                return Ok(crate::TruncateOutcome {
                    records_removed: next - offset,
                    bytes_removed: bytes.saturating_sub(self.tail().content_bytes()),
                    next_offset: offset,
                });
            }
        }
        Err(error)
    }

    /// Honour a cut below the tail: delete every segment at or above the cut
    /// and open a replacement tail there.
    ///
    /// # The marker is what makes this survivable
    ///
    /// Deleting the tail and creating its replacement cannot be ordered
    /// crash-safely on their own. Replacement-first leaves two active
    /// segments, which discovery quarantines; delete-first leaves none, which
    /// nothing can distinguish from a range whose tail was lost. So the
    /// intent is made durable FIRST — `range.truncate-intent`, at the range
    /// directory level, because a marker inside a segment being deleted would
    /// not survive the thing it protects. From that point an interruption at
    /// any step is finishable: [`finish_truncation`] is idempotent and
    /// [`Self::open_in`] runs it before reading the layout.
    ///
    /// # Cuts land on sealed-segment boundaries, deliberately
    ///
    /// A cut strictly inside a sealed segment would need the retained part of
    /// an immutable file rewritten into the replacement tail — a different
    /// repair, with its own recovery story, that deleting whole segments does
    /// not need. Refusing it loudly beats a half-implemented version of it.
    ///
    /// # The replacement inherits the retained prefix's producer frontier
    ///
    /// The first doomed segment begins at the cut, so the frontier IT
    /// inherited — its `.producers` sidecar — is exactly the producer state
    /// of everything retained. Those bytes are embedded in the marker (the
    /// sidecar itself shares a filename stem with the doomed segment and dies
    /// with it) and become the replacement's own sidecar. Without this, the
    /// next append from a producer already in the retained prefix would be
    /// rejected as `FirstSequence` — the exact failure `.producers` exists to
    /// prevent.
    ///
    /// # On failure the range is reopened
    ///
    /// Once the marker is on disk, the directory changes underneath this
    /// value, and an error part-way would leave it describing segments that
    /// no longer exist. The tail is therefore given up before any file is
    /// touched, and after an error the range is reopened from disk, as a
    /// restart would: that finishes the cut if the marker is there, and finds
    /// the whole range if it is not. Only if that fails too is the set left
    /// without a tail: it then reads as if the cut were done, and the next
    /// write reopens it. That is safe BECAUSE of the marker: an open finishes
    /// the cut before anything is appended.
    fn truncate_across_segments(&mut self, offset: u64) -> VtopLogResult<crate::TruncateOutcome> {
        let Some(cut_index) = self
            .sealed
            .iter()
            .position(|reader| reader.base_offset() == offset)
        else {
            return Err(LogError::InvalidConfig(format!(
                "cannot truncate to offset {offset}: it is below the active segment's start \
                 {} and does not land on a sealed segment boundary; a cut inside a sealed \
                 segment would need the retained part of an immutable file rewritten, which \
                 is a different repair than deleting whole segments",
                self.tail().base_offset()
            )));
        };

        // Read the inherited frontier back from the sidecar rather than
        // trusting memory: these are the bytes that survive, and recovery
        // will have nothing else. Absent reads as empty, exactly as it does
        // for a range's first segment.
        let producers_path = self
            .directory
            .join(format!("{}.producers", segment_stem(offset)));
        let inherited = if self
            .env
            .storage
            .exists(&producers_path)
            .map_err(|source| io_error(&producers_path, source))?
        {
            let bytes = self
                .env
                .storage
                .read(&producers_path)
                .map_err(|source| io_error(&producers_path, source))?;
            ProducerSnapshot::decode(&bytes)?
        } else {
            ProducerSnapshot::default()
        };

        // The replacement takes the TAIL's format (#429): it is the segment
        // appends continue into, and a v2 tail must come back as a v2
        // segment with its generation, creation node and creation epoch
        // carried unchanged — the same fields a rolled successor inherits —
        // or the rebuilt tail would carry a different identity than the one
        // it replaced. Only the segment id and base offset are new, exactly
        // as on a roll.
        let replacement_id = Uuid::from_u128(self.env.rng.next_u128());
        let replacement = if let Some(descriptor) = self.tail().descriptor_v2() {
            let mut descriptor = descriptor.clone();
            descriptor.segment_id = replacement_id;
            descriptor.base_offset = offset;
            crate::truncate_intent::ReplacementTail::V2 {
                descriptor,
                config: self
                    .tail()
                    .config_v2()
                    .expect("a v2 tail carries a v2 config"),
            }
        } else {
            let mut descriptor = self.tail().v1_descriptor_view();
            descriptor.segment_id = replacement_id;
            descriptor.base_offset = offset;
            crate::truncate_intent::ReplacementTail::V1 {
                descriptor,
                config: self.tail().config(),
            }
        };
        let mut doomed: Vec<DoomedSegment> = self.sealed[cut_index..]
            .iter()
            .map(|reader| DoomedSegment {
                // The format-agnostic accessor (#429): `manifest()` is
                // v1-only and panics on a v2 reader, and the doomed list
                // only needs identity and stem.
                segment_id: reader.segment_id(),
                base_offset: reader.base_offset(),
            })
            .collect();
        doomed.push(DoomedSegment {
            segment_id: self
                .tail()
                .descriptor_v2()
                .map(|descriptor| descriptor.segment_id)
                .unwrap_or_else(|| self.tail().v1_descriptor_view().segment_id),
            base_offset: self.tail().base_offset(),
        });
        let intent = TruncateIntent {
            target_offset: offset,
            replacement,
            doomed,
            inherited,
        };
        let records_removed = self.next_offset() - offset;
        let bytes_removed = self.sealed[cut_index..]
            .iter()
            .map(|reader| reader.content_bytes())
            .sum::<u64>()
            + self.tail().content_bytes();

        let outcome = crate::TruncateOutcome {
            records_removed,
            bytes_removed,
            next_offset: offset,
        };
        let marker = self.directory.join(TRUNCATE_INTENT_FILE);
        let Err(error) = self.cut_with(&marker, &intent, cut_index) else {
            return Ok(outcome);
        };
        // The write of the marker can fail after its rename. It then stays,
        // and an open that comes much later would finish this cut, over
        // records written since.
        let undone = self.active.is_some() && matches!(self.env.storage.exists(&marker), Ok(false));
        if undone {
            return Err(error);
        }
        drop(self.active.take());
        self.resumes_at = offset;
        self.closed_base = offset;
        self.sealed.truncate(cut_index);
        if let Ok(Some(rebuilt)) = Self::open_in(&self.env, &self.directory) {
            self.replace_with(rebuilt);
            if self.next_offset() == offset {
                return Ok(outcome);
            }
        }
        Err(error)
    }

    /// Write the marker of a cut and carry it out. An error leaves the
    /// directory in a state that an open recovers.
    fn cut_with(
        &mut self,
        marker: &Path,
        intent: &TruncateIntent,
        cut_index: usize,
    ) -> VtopLogResult<()> {
        // Nothing before this changed any state, so every refusal so far left
        // the range untouched. This write is the point of no return: once the
        // marker is durable the truncation WILL complete — in this call, or
        // in the next open if this process dies first.
        write_atomic(&self.env, marker, &intent.encode()?)?;

        // Close every handle onto doomed files before deleting them, and
        // give up the tail so a failure below leaves the set refusing to
        // serve rather than serving a range that is no longer on disk.
        drop(
            self.active.take().expect(
                "the tail is absent only mid-truncation or mid-rewrite, or after one failed",
            ),
        );
        self.sealed.truncate(cut_index);
        finish_truncation(&self.env, &self.directory, intent)?;
        // Reopen through recovery rather than keeping a create-time handle:
        // recovery is the path that seeds producer state from the sidecar,
        // so the in-memory tail and the on-disk one cannot disagree about
        // what was inherited.
        let replacement_path = self
            .directory
            .join(format!("{}.active", segment_stem(intent.target_offset)));
        self.put_tail(ActiveSegment::recover_in(&self.env, &replacement_path)?);
        Ok(())
    }

    /// Read from `start_offset`, crossing segment boundaries as needed.
    ///
    /// Visibility is clamped at `high_watermark` exactly as a single segment
    /// clamps it, so a set never exposes more than the same records would have
    /// been in one file.
    ///
    /// A `start_offset` below the range's first offset is an ERROR, not a
    /// clamp. This used to silently skip forward, which was survivable when a
    /// range could only begin where it was created — but retention (#290)
    /// moves the front, and a consumer whose cursor points into a reclaimed
    /// prefix must be told records are gone, not handed the new front as if
    /// nothing were missing.
    pub fn fetch_through(
        &mut self,
        start_offset: u64,
        max_bytes: usize,
        max_records: usize,
        high_watermark: u64,
    ) -> VtopLogResult<FetchBatch> {
        let earliest = self.base_offset();
        if start_offset < earliest {
            return Err(LogError::OffsetBelowRange {
                requested: start_offset,
                earliest,
            });
        }
        let high_watermark = high_watermark.min(self.committed_offset());
        let mut records: Vec<FetchedRecord> = Vec::new();
        let mut encoded_bytes = 0_usize;
        let mut cursor = start_offset;

        while cursor < high_watermark && records.len() < max_records && encoded_bytes < max_bytes {
            if self.is_closed() && cursor >= self.closed_base && !records.is_empty() {
                // What was read so far is good; the next read says why it
                // stops here.
                break;
            }
            let remaining_bytes = max_bytes - encoded_bytes;
            let remaining_records = max_records - records.len();
            let batch =
                self.fetch_one(cursor, remaining_bytes, remaining_records, high_watermark)?;
            if batch.records.is_empty() {
                // No progress: either the caller's byte budget cannot fit the
                // next record, or the cursor has reached the readable end.
                // Returning what we have beats looping.
                break;
            }
            encoded_bytes += batch.encoded_bytes;
            cursor = batch.next_offset;
            records.extend(batch.records);
        }

        Ok(FetchBatch {
            records,
            encoded_bytes,
            next_offset: cursor,
            high_watermark,
        })
    }

    /// Read from whichever single segment holds `offset`.
    fn fetch_one(
        &mut self,
        offset: u64,
        max_bytes: usize,
        max_records: usize,
        high_watermark: u64,
    ) -> VtopLogResult<FetchBatch> {
        if offset >= self.tail_base() {
            // Between a cut inside the tail that failed and the reopening,
            // nothing here can say what these records are.
            let tail = self.active.as_mut().ok_or(LogError::WriterPoisoned)?;
            return tail.fetch_through(offset, max_bytes, max_records, high_watermark);
        }
        let index = self
            .sealed
            .iter()
            .position(|reader| offset < reader.next_offset())
            .ok_or_else(|| {
                LogError::InvalidCursor(format!("offset {offset} is not in this range"))
            })?;
        // The caller's watermark is passed through, not just the segment's own
        // frontier. A watermark falling INSIDE a sealed segment would otherwise
        // be ignored and the read would return records above it — the one thing
        // a fetch path must never do. The segment still caps at its own
        // manifest, so the read stops at the boundary and the loop above moves
        // on to the next segment.
        self.sealed[index].fetch_through(offset, max_bytes, max_records, high_watermark)
    }
}

/// An already-open tail is a set of one.
///
/// The broker grew up over a single `ActiveSegment`, and every constructor
/// and harness that hands one over is describing exactly the range this
/// conversion produces: no sealed prefix, one tail. Making it a `From` lets
/// those callers keep their shape while the node hands over a catalog-opened
/// set instead — the conversion is lossless, whereas the reverse (a set down
/// to its tail) would silently discard sealed segments and is deliberately
/// not provided.
///
/// The environment and directory come from the segment itself, not from the
/// caller: a tail opened against the simulator must roll its successor onto
/// the simulator, and its parent directory is by definition where its range
/// lives.
impl From<ActiveSegment> for SegmentSet {
    fn from(active: ActiveSegment) -> Self {
        let env = active.env().clone();
        let directory = active
            .path()
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
        Self {
            env,
            directory,
            sealed: Vec::new(),
            active: Some(active),
            resumes_at: 0,
            closed_base: 0,
            sidecar_bytes: HashMap::new(),
            marker_sync: None,
        }
    }
}

/// Carry a durably recorded truncation to completion.
///
/// Idempotent by construction: every step either deletes something that may
/// already be gone or recreates the replacement from what the marker says, so
/// it can run after a crash at ANY point — including inside a previous run of
/// itself. That is why the replacement is deleted and rebuilt even when a
/// prior attempt already created it: the marker is the one source of truth,
/// and rebuilding from it is what makes "how far did the last attempt get"
/// a question nobody has to answer. Nothing is lost by the rebuild — the
/// replacement cannot have accepted an append until the marker is gone.
///
/// Removing the marker is the commit point, and its removal is made durable
/// before returning: a resurrected marker would re-run this function and
/// delete a replacement that HAS accepted appends by then.
fn finish_truncation(env: &Env, directory: &Path, intent: &TruncateIntent) -> VtopLogResult<()> {
    // Sweep debris of an interrupted attempt first. A crash inside one of
    // this function's own atomic writes can leave a `.{name}.{uuid}.tmp`
    // behind, and the discovery that follows would quarantine it as an
    // incomplete write — leaving the range unopenable even though the
    // truncation itself completed. Only debris this truncation could have
    // produced is touched.
    remove_truncation_debris(env, directory, intent)?;
    for doomed in &intent.doomed {
        remove_segment_files(env, directory, doomed.base_offset)?;
    }
    // Deletions must be durable before anything is built on top of them: a
    // crash after the marker clears but before a deletion lands would leave
    // a doomed segment beside the replacement with no marker left to explain
    // it.
    env.storage
        .sync_dir(directory)
        .map_err(|source| io_error(directory, source))?;

    let stem = segment_stem(intent.target_offset);
    if !intent.inherited.is_empty() {
        // Sidecar before the segment file, matching `roll_in`: a tail must
        // never exist without the frontier that makes it readable.
        write_atomic(
            env,
            &directory.join(format!("{stem}.producers")),
            &intent.inherited.encode()?,
        )?;
    }
    let replacement_path = directory.join(format!("{stem}.active"));
    match &intent.replacement {
        crate::truncate_intent::ReplacementTail::V1 { descriptor, config } => {
            drop(ActiveSegment::create_in(
                env,
                &replacement_path,
                descriptor.clone(),
                *config,
            )?);
        }
        // The marker carried the v2 identity whole (#429), so the rebuild is
        // as byte-deterministic as v1's: same descriptor, same config, same
        // chunk size, on every run of recovery.
        crate::truncate_intent::ReplacementTail::V2 { descriptor, config } => {
            drop(ActiveSegment::create_v2_in(
                env,
                &replacement_path,
                descriptor.clone(),
                *config,
            )?);
        }
    }

    let marker = directory.join(TRUNCATE_INTENT_FILE);
    env.storage
        .remove_file(&marker)
        .map_err(|source| io_error(&marker, source))?;
    env.storage
        .sync_dir(directory)
        .map_err(|source| io_error(directory, source))
}

/// Delete every file a segment beginning at `base_offset` could own, present
/// or not. Whether it was active or sealed at the crash is unknowable and
/// does not matter; a leftover sidecar is an orphan, which discovery
/// quarantines, so a partial delete would turn the repair into a range that
/// refuses to open.
///
/// The segment at offset 0 can have the old name.
fn remove_segment_files(env: &Env, directory: &Path, base_offset: u64) -> VtopLogResult<()> {
    if base_offset == 0 {
        remove_files_named(env, directory, FIRST_SEGMENT_OLD_STEM)?;
    }
    remove_files_named(env, directory, &segment_stem(base_offset))
}

/// The stem of the files of a range's first segment before v0.2.1, always at
/// offset 0. Segments are not renamed, so a range made then still has it.
const FIRST_SEGMENT_OLD_STEM: &str = "range";

fn remove_files_named(env: &Env, directory: &Path, stem: &str) -> VtopLogResult<()> {
    for name in [
        format!("{stem}.active"),
        format!("{stem}.segment"),
        format!("{stem}.commit"),
        format!("{stem}.index"),
        format!("{stem}.manifest.json"),
        format!("{stem}.chunks"),
        format!("{stem}.producers"),
    ] {
        let path = directory.join(name);
        if env
            .storage
            .exists(&path)
            .map_err(|source| io_error(&path, source))?
        {
            env.storage
                .remove_file(&path)
                .map_err(|source| io_error(&path, source))?;
        }
    }
    Ok(())
}

/// Delete leftover `.{name}.{uuid}.tmp` files from an interrupted attempt at
/// THIS truncation: the marker's own, or a sidecar of a doomed stem (the
/// replacement shares the first doomed stem, so its debris is covered too).
/// Anything else's temporary files are not this repair's to judge.
fn remove_truncation_debris(
    env: &Env,
    directory: &Path,
    intent: &TruncateIntent,
) -> VtopLogResult<()> {
    let stems: Vec<String> = intent
        .doomed
        .iter()
        .map(|doomed| format!(".{}.", segment_stem(doomed.base_offset)))
        .collect();
    let marker_prefix = format!(".{TRUNCATE_INTENT_FILE}.");
    let entries = env
        .storage
        .read_dir(directory)
        .map_err(|source| io_error(directory, source))?;
    for entry in entries {
        let Some(name) = entry.path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if !(name.starts_with('.') && name.ends_with(".tmp")) {
            continue;
        }
        if name.starts_with(&marker_prefix) || stems.iter().any(|stem| name.starts_with(stem)) {
            env.storage
                .remove_file(&entry.path)
                .map_err(|source| io_error(&entry.path, source))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{KeyRange, RangeLineage, SegmentConfig};
    use tempfile::tempdir;

    fn descriptor() -> SegmentDescriptor {
        SegmentDescriptor {
            segment_id: Uuid::from_u128(1),
            topic: "events.v1".to_owned(),
            topic_epoch: 7,
            lineage: RangeLineage {
                range_id: Uuid::from_u128(2),
                generation: 0,
                key_range: KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 0,
        }
    }

    fn config() -> SegmentConfig {
        SegmentConfig {
            max_record_bytes: 256,
            max_group_bytes: 512,
            // Small enough that a handful of records fills a segment, so the
            // roll path is exercised rather than described.
            max_segment_bytes: 512,
            max_segment_records: 100,
            index_stride: 2,
        }
    }

    fn record(producer: Uuid, sequence: u64) -> LogRecord {
        LogRecord {
            producer_id: producer,
            producer_epoch: 0,
            sequence,
            timestamp_millis: 1_700_000_000_000 + sequence as i64,
            attributes: 0,
            key: b"key".to_vec(),
            value: format!("value-{sequence:04}").into_bytes(),
        }
    }

    /// Write enough to force several rolls, then read the whole range back in
    /// one call. The read must cross every boundary without the caller knowing
    /// there were any.
    #[test]
    fn a_read_crosses_every_segment_boundary() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(9);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();

        for sequence in 0..40 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(1000 + sequence as u128),
            )
            .unwrap();
        }

        assert!(
            !set.sealed().is_empty(),
            "40 records into 512-byte segments must have rolled at least once"
        );
        assert_eq!(set.next_offset(), 40);

        let batch = set.fetch_through(0, 1 << 20, 100, 40).unwrap();
        assert_eq!(
            batch.records.len(),
            40,
            "one read must return the whole range, not the first segment's worth"
        );
        for (index, fetched) in batch.records.iter().enumerate() {
            assert_eq!(fetched.offset, index as u64);
            assert_eq!(
                fetched.record.value,
                format!("value-{index:04}").into_bytes(),
                "records must come back in order across boundaries"
            );
        }
    }

    /// A read starting inside a sealed segment still crosses into the active
    /// one — the boundary is invisible from either side.
    #[test]
    fn a_read_starting_mid_range_crosses_into_the_active_segment() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(11);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..30 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(2000 + sequence as u128),
            )
            .unwrap();
        }

        let batch = set.fetch_through(5, 1 << 20, 100, 30).unwrap();
        assert_eq!(batch.records.first().unwrap().offset, 5);
        assert_eq!(batch.records.last().unwrap().offset, 29);
        assert_eq!(batch.records.len(), 25);
    }

    /// The caller's record limit is honoured across boundaries rather than
    /// being reset per segment.
    #[test]
    fn caller_limits_are_honoured_across_boundaries() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(13);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..30 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(3000 + sequence as u128),
            )
            .unwrap();
        }

        let batch = set.fetch_through(0, 1 << 20, 7, 30).unwrap();
        assert_eq!(batch.records.len(), 7);
        assert_eq!(batch.next_offset, 7);
    }

    /// Visibility is clamped at the high-water mark exactly as one segment
    /// clamps it: a set must never expose more than the same records would have
    /// in a single file.
    #[test]
    fn a_set_never_reads_past_the_high_water_mark() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(17);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..30 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(4000 + sequence as u128),
            )
            .unwrap();
        }

        let batch = set.fetch_through(0, 1 << 20, 100, 12).unwrap();
        assert_eq!(batch.records.len(), 12);
        assert_eq!(batch.high_watermark, 12);
    }

    /// A rolled range reopens from disk as one range, with its segments in
    /// order and its producer sequences intact.
    #[test]
    fn a_rolled_range_reopens_as_one_range() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(19);
        {
            let mut set =
                SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config())
                    .unwrap();
            for sequence in 0..30 {
                set.append_group(
                    &[record(producer, sequence)],
                    Durability::Fsync,
                    Uuid::from_u128(5000 + sequence as u128),
                )
                .unwrap();
            }
        }

        let mut reopened = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("the range exists");
        assert_eq!(reopened.next_offset(), 30);
        assert_eq!(reopened.base_offset(), 0);

        let batch = reopened.fetch_through(0, 1 << 20, 100, 30).unwrap();
        assert_eq!(batch.records.len(), 30);

        // And it still accepts the next sequence: the producer frontier
        // survived both the rolls and the reopen.
        reopened
            .append_group(
                &[record(producer, 30)],
                Durability::Fsync,
                Uuid::from_u128(6000),
            )
            .unwrap();
        assert_eq!(reopened.next_offset(), 31);
    }

    /// An empty directory is not an error — it is a range that does not exist
    /// yet, which the caller creates.
    #[test]
    fn an_empty_directory_reports_no_range() {
        let directory = tempdir().unwrap();
        assert!(SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .is_none());
    }

    /// REGRESSION. A high-water mark falling INSIDE a sealed segment must still
    /// bound the read.
    ///
    /// `SegmentReader::fetch` caps at the segment's own manifest frontier, and
    /// routing to it without passing the caller's watermark returned records
    /// above that watermark — exposing data no quorum had acknowledged.
    ///
    /// The earlier watermark test passed only because the boundary happened to
    /// fall favourably for the value it chose. This one finds the first sealed
    /// segment's real end and puts the watermark strictly inside it, so it
    /// cannot pass by luck.
    #[test]
    fn a_watermark_inside_a_sealed_segment_still_bounds_the_read() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(23);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..40 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(7000 + sequence as u128),
            )
            .unwrap();
        }

        let first_sealed_end = set
            .sealed()
            .first()
            .expect("40 records must have rolled")
            .next_offset();
        assert!(
            first_sealed_end > 1,
            "need a sealed segment holding at least two records"
        );
        // Strictly inside the first sealed segment.
        let watermark = first_sealed_end - 1;

        let batch = set.fetch_through(0, 1 << 20, 1000, watermark).unwrap();
        assert_eq!(
            batch.records.len() as u64,
            watermark,
            "a read must stop at the caller's watermark even when it falls inside \
             a sealed segment"
        );
        assert!(
            batch.records.iter().all(|r| r.offset < watermark),
            "no record at or above the watermark may be returned"
        );
        assert_eq!(batch.next_offset, watermark);
    }

    /// A cut inside the tail is the single-segment case, unchanged.
    #[test]
    fn a_cut_inside_the_tail_truncates_only_the_tail() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(29);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..40 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(8000 + sequence as u128),
            )
            .unwrap();
        }
        let sealed_before = set.sealed().len();
        let cut = set.active().base_offset() + 1;

        let outcome = set.truncate_to(cut).unwrap();
        assert_eq!(outcome.next_offset, cut);
        assert_eq!(set.next_offset(), cut);
        assert_eq!(
            set.sealed().len(),
            sealed_before,
            "a cut inside the tail must not disturb sealed segments"
        );

        // And the range reopens, which is what proves nothing was left
        // inconsistent on disk.
        drop(set);
        let reopened = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("the truncated range must still open");
        assert_eq!(reopened.next_offset(), cut);
    }

    /// A cut below the tail that does not land on a sealed segment boundary
    /// is refused rather than half-done.
    ///
    /// Honouring it would mean rewriting the retained part of an immutable
    /// sealed segment into the replacement tail — a different repair from
    /// deleting whole segments, with its own recovery story the intent
    /// marker does not carry.
    #[test]
    fn a_cut_inside_a_sealed_segment_is_refused() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(37);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..40 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(10_000 + sequence as u128),
            )
            .unwrap();
        }
        assert!(!set.sealed().is_empty(), "need at least one sealed segment");
        let inside = set.sealed()[0].base_offset() + 1;
        assert!(
            inside < set.sealed()[0].next_offset(),
            "the cut must fall strictly inside the first sealed segment"
        );

        assert!(matches!(
            set.truncate_to(inside),
            Err(LogError::InvalidConfig(_))
        ));
        assert_eq!(
            set.next_offset(),
            40,
            "a refused truncation must leave the range untouched"
        );
        assert!(
            !directory.path().join(TRUNCATE_INTENT_FILE).exists(),
            "a refusal must not leave an intent marker behind"
        );
        // Still fully usable: the refusal happened before anything changed.
        set.append_group(
            &[record(producer, 40)],
            Durability::Fsync,
            Uuid::from_u128(10_999),
        )
        .unwrap();
        assert_eq!(set.next_offset(), 41);
    }

    /// Truncation removes records; it can never invent them.
    #[test]
    fn truncating_a_range_beyond_its_tail_is_refused() {
        let directory = tempdir().unwrap();
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        set.append_group(
            &[record(Uuid::from_u128(41), 0)],
            Durability::Fsync,
            Uuid::from_u128(11_000),
        )
        .unwrap();

        assert!(matches!(
            set.truncate_to(99),
            Err(LogError::TruncateBeyondTail { requested: 99, .. })
        ));
    }

    /// Write a rolled range to `directory` and return the second sealed
    /// segment's base offset — a cut there leaves a non-empty retained prefix,
    /// so the frontier the replacement must inherit is non-trivial.
    fn build_rolled_range(directory: &Path, producer: Uuid) -> u64 {
        let mut set = SegmentSet::create_in(&Env::real(), directory, descriptor(), config())
            .expect("the range must be creatable");
        for sequence in 0..40 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(30_000 + sequence as u128),
            )
            .unwrap();
        }
        assert!(
            set.sealed().len() >= 2,
            "the workload must roll at least twice"
        );
        set.sealed()[1].base_offset()
    }

    /// The intent the live path would write for a cut at `target`: doomed
    /// segments from the catalog, frontier from the sidecar of the segment at
    /// the cut. Staging it by hand lets a test park the on-disk state at any
    /// point of the protocol.
    fn staged_intent(directory: &Path, target: u64) -> TruncateIntent {
        let catalog = StartupCatalog::discover_in(&Env::real(), directory).unwrap();
        assert!(catalog.quarantined.is_empty(), "{:?}", catalog.quarantined);
        let doomed = catalog
            .entries
            .iter()
            .filter(|entry| entry.descriptor.base_offset >= target)
            .map(|entry| DoomedSegment {
                segment_id: entry.descriptor.segment_id,
                base_offset: entry.descriptor.base_offset,
            })
            .collect::<Vec<_>>();
        let producers = directory.join(format!("{}.producers", segment_stem(target)));
        let inherited = if producers.exists() {
            ProducerSnapshot::decode(&std::fs::read(&producers).unwrap()).unwrap()
        } else {
            ProducerSnapshot::default()
        };
        let mut replacement = descriptor();
        replacement.segment_id = Uuid::from_u128(777);
        replacement.base_offset = target;
        TruncateIntent {
            target_offset: target,
            replacement: crate::truncate_intent::ReplacementTail::V1 {
                descriptor: replacement,
                config: config(),
            },
            doomed,
            inherited,
        }
    }

    /// A v2 range truncates across segments with its identity intact (#429):
    /// the replacement carries the tail's segment generation, creation node
    /// and creation epoch unchanged — the same fields a rolled successor
    /// inherits — under a fresh segment id at the cut. Before the intent
    /// marker could carry these fields, this exact call was refused; the
    /// refusal's job is now done by carrying them.
    #[test]
    fn a_v2_range_truncates_across_segments_with_its_identity_intact() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(43);
        let mut set = SegmentSet::create_v2_in(
            &Env::real(),
            directory.path(),
            crate::SegmentDescriptorV2 {
                segment_id: Uuid::from_u128(7),
                topic: "events.v1".to_owned(),
                topic_epoch: 7,
                lineage: RangeLineage::root(Uuid::from_u128(100)),
                base_offset: 0,
                segment_generation: 4,
                creation_node_id: Uuid::from_u128(0xA1),
                creation_fencing_epoch: 9,
            },
            crate::SegmentConfigV2 {
                max_record_bytes: 256,
                max_group_bytes: 1024,
                max_segment_bytes: 4096,
                max_segment_records: 8,
                index_stride: 2,
                chunk_size: 64 * 1024,
            },
        )
        .unwrap();
        for sequence in 0..40 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(12_000 + sequence as u128),
            )
            .unwrap();
        }
        assert!(set.sealed().len() >= 2, "need at least two sealed segments");
        let cut = set.sealed()[1].base_offset();
        let old_tail_id = set.active().descriptor_v2().unwrap().segment_id;

        let outcome = set.truncate_to(cut).unwrap();
        assert_eq!(outcome.next_offset, cut);
        assert!(
            !directory.path().join(TRUNCATE_INTENT_FILE).exists(),
            "the marker must be cleared once the truncation completes"
        );
        let rebuilt = set
            .active()
            .descriptor_v2()
            .expect("a v2 range must come back as a v2 segment, not fall to v1")
            .clone();
        assert_eq!(rebuilt.base_offset, cut);
        assert_ne!(
            rebuilt.segment_id, old_tail_id,
            "the replacement is a new segment, exactly as on a roll"
        );
        assert_eq!(
            (
                rebuilt.segment_generation,
                rebuilt.creation_node_id,
                rebuilt.creation_fencing_epoch,
            ),
            (4, Uuid::from_u128(0xA1), 9),
            "the identity fields ride the marker unchanged — a rebuilt tail with a \
             different identity than the one it replaced is the failure the old \
             refusal existed to prevent"
        );
        // The producer continues over the retained prefix: the inherited
        // frontier rode the marker, v2 exactly as v1.
        set.append_group(
            &[record(producer, cut)],
            Durability::Fsync,
            Uuid::from_u128(90_000),
        )
        .unwrap();
        assert_eq!(set.next_offset(), cut + 1);

        // And the completed layout reopens clean.
        drop(set);
        let reopened = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("the truncated v2 range must reopen");
        assert_eq!(reopened.next_offset(), cut + 1);
    }

    /// A cut at a sealed segment boundary removes whole segments and replaces
    /// the tail — and, the regression this feature exists to prevent: the
    /// replacement inherits the retained prefix's producer frontier, so a
    /// producer already in the range continues without `FirstSequence`.
    #[test]
    fn a_cut_at_a_sealed_boundary_removes_whole_segments() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(43);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..40 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(12_000 + sequence as u128),
            )
            .unwrap();
        }
        assert!(set.sealed().len() >= 2, "need at least two sealed segments");
        let cut = set.sealed()[1].base_offset();

        let outcome = set.truncate_to(cut).unwrap();
        assert_eq!(outcome.next_offset, cut);
        assert_eq!(outcome.records_removed, 40 - cut);
        assert!(outcome.bytes_removed > 0);
        assert_eq!(set.next_offset(), cut);
        assert_eq!(set.base_offset(), 0);
        assert_eq!(
            set.sealed().len(),
            1,
            "only segments at or above the cut may be removed"
        );
        assert!(
            !directory.path().join(TRUNCATE_INTENT_FILE).exists(),
            "the marker must be cleared once the truncation completes"
        );

        // The producer's frontier survived the cut: its next sequence is
        // accepted, not rejected as a first-sequence violation.
        set.append_group(
            &[record(producer, cut)],
            Durability::Fsync,
            Uuid::from_u128(13_000),
        )
        .unwrap();
        assert_eq!(set.next_offset(), cut + 1);

        // Contiguity across the surviving boundary.
        let batch = set.fetch_through(0, 1 << 20, 1000, cut + 1).unwrap();
        assert_eq!(batch.records.len() as u64, cut + 1);
        for (index, fetched) in batch.records.iter().enumerate() {
            assert_eq!(fetched.offset, index as u64);
        }

        // And it reopens, which is what proves nothing was left inconsistent
        // on disk.
        drop(set);
        let mut reopened = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("the truncated range must still open");
        assert_eq!(reopened.next_offset(), cut + 1);
        reopened
            .append_group(
                &[record(producer, cut + 1)],
                Durability::Fsync,
                Uuid::from_u128(13_001),
            )
            .unwrap();
    }

    /// Recovery completes a truncation that died right after its marker
    /// became durable, before any file was touched.
    #[test]
    fn recovery_completes_a_truncation_that_wrote_only_the_marker() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(47);
        let cut = build_rolled_range(directory.path(), producer);
        let intent = staged_intent(directory.path(), cut);
        std::fs::write(
            directory.path().join(TRUNCATE_INTENT_FILE),
            intent.encode().unwrap(),
        )
        .unwrap();

        let mut set = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("the range must open with the truncation completed");
        assert_eq!(set.next_offset(), cut);
        assert!(!directory.path().join(TRUNCATE_INTENT_FILE).exists());
        // The frontier travelled through the marker: the producer continues.
        set.append_group(
            &[record(producer, cut)],
            Durability::Fsync,
            Uuid::from_u128(14_000),
        )
        .unwrap();
        assert_eq!(set.next_offset(), cut + 1);
    }

    /// Recovery completes a truncation that died after creating the
    /// replacement but before deleting anything — the replacement-first crash
    /// whose two active segments discovery quarantines when no marker
    /// explains them.
    #[test]
    fn recovery_completes_a_truncation_interrupted_after_creating_the_replacement() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(53);
        let cut = build_rolled_range(directory.path(), producer);
        let intent = staged_intent(directory.path(), cut);
        let stem = segment_stem(cut);
        if !intent.inherited.is_empty() {
            std::fs::write(
                directory.path().join(format!("{stem}.producers")),
                intent.inherited.encode().unwrap(),
            )
            .unwrap();
        }
        let crate::truncate_intent::ReplacementTail::V1 { descriptor, config } =
            intent.replacement.clone()
        else {
            unreachable!("the staged fixture is v1");
        };
        drop(
            ActiveSegment::create_in(
                &Env::real(),
                directory.path().join(format!("{stem}.active")),
                descriptor,
                config,
            )
            .unwrap(),
        );
        // Without the marker this layout is exactly the ambiguity the whole
        // protocol exists to remove: two active segments, and a stem holding
        // both a sealed segment and an active file.
        assert!(
            SegmentSet::open_in(&Env::real(), directory.path()).is_err(),
            "the staged state must be unopenable without the marker"
        );

        std::fs::write(
            directory.path().join(TRUNCATE_INTENT_FILE),
            intent.encode().unwrap(),
        )
        .unwrap();
        let mut set = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("with the marker the same state must open, completed");
        assert_eq!(set.next_offset(), cut);
        assert!(!directory.path().join(TRUNCATE_INTENT_FILE).exists());
        set.append_group(
            &[record(producer, cut)],
            Durability::Fsync,
            Uuid::from_u128(15_000),
        )
        .unwrap();
        assert_eq!(set.next_offset(), cut + 1);
    }

    /// Recovery clears a marker whose work was already done: deletions and
    /// replacement both landed, only the final unlink was lost.
    #[test]
    fn recovery_clears_a_marker_whose_work_is_already_done() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(59);
        let cut = build_rolled_range(directory.path(), producer);
        let intent = staged_intent(directory.path(), cut);
        for doomed in &intent.doomed {
            let stem = segment_stem(doomed.base_offset);
            for suffix in [
                "active",
                "segment",
                "commit",
                "index",
                "manifest.json",
                "chunks",
                "producers",
            ] {
                let _ = std::fs::remove_file(directory.path().join(format!("{stem}.{suffix}")));
            }
        }
        let stem = segment_stem(cut);
        if !intent.inherited.is_empty() {
            std::fs::write(
                directory.path().join(format!("{stem}.producers")),
                intent.inherited.encode().unwrap(),
            )
            .unwrap();
        }
        let crate::truncate_intent::ReplacementTail::V1 { descriptor, config } =
            intent.replacement.clone()
        else {
            unreachable!("the staged fixture is v1");
        };
        drop(
            ActiveSegment::create_in(
                &Env::real(),
                directory.path().join(format!("{stem}.active")),
                descriptor,
                config,
            )
            .unwrap(),
        );
        std::fs::write(
            directory.path().join(TRUNCATE_INTENT_FILE),
            intent.encode().unwrap(),
        )
        .unwrap();

        let mut set = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("the range must open with the marker cleared");
        assert_eq!(set.next_offset(), cut);
        assert!(!directory.path().join(TRUNCATE_INTENT_FILE).exists());
        // The replacement was rebuilt from the marker, so it carries the
        // marker's identity — proof that completion is deterministic rather
        // than minting a new segment per attempt.
        assert_eq!(
            set.active().descriptor().segment_id,
            intent.replacement.segment_id()
        );
        set.append_group(
            &[record(producer, cut)],
            Durability::Fsync,
            Uuid::from_u128(16_000),
        )
        .unwrap();
        assert_eq!(set.next_offset(), cut + 1);
    }

    /// Completion sweeps debris of its own interrupted atomic writes.
    /// Otherwise discovery would quarantine the finished range for an
    /// incomplete write that no longer matters.
    #[test]
    fn recovery_sweeps_debris_of_its_own_interrupted_writes() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(61);
        let cut = build_rolled_range(directory.path(), producer);
        let intent = staged_intent(directory.path(), cut);
        let marker_debris = directory
            .path()
            .join(".range.truncate-intent.00000000-0000-0000-0000-000000000001.tmp");
        let sidecar_debris = directory.path().join(format!(
            ".{}.producers.00000000-0000-0000-0000-000000000002.tmp",
            segment_stem(cut)
        ));
        std::fs::write(&marker_debris, b"debris").unwrap();
        std::fs::write(&sidecar_debris, b"debris").unwrap();
        std::fs::write(
            directory.path().join(TRUNCATE_INTENT_FILE),
            intent.encode().unwrap(),
        )
        .unwrap();

        let set = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("the range must open with the truncation completed");
        assert_eq!(set.next_offset(), cut);
        assert!(!marker_debris.exists(), "marker debris must be swept");
        assert!(!sidecar_debris.exists(), "sidecar debris must be swept");
    }

    /// The fault harness's fsync hold appends through the non-rolling path:
    /// a roll seals the tail and sealing makes bytes durable, which would
    /// silently commit records the injection promised were still at risk.
    /// At the bound that path must refuse — never roll.
    #[test]
    fn the_tail_only_append_refuses_at_the_bound_instead_of_rolling() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(72);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        let mut refused = false;
        for sequence in 0..200 {
            match set.append_group_tail_only(&[record(producer, sequence)], Durability::Fsync) {
                Ok(_) => {}
                Err(LogError::SegmentByteLimit { .. })
                | Err(LogError::SegmentRecordLimit { .. }) => {
                    refused = true;
                    break;
                }
                Err(other) => panic!("unexpected refusal: {other:?}"),
            }
        }
        assert!(refused, "the bound must eventually refuse");
        assert!(
            set.sealed().is_empty(),
            "a tail-only append must never seal: sealing would commit bytes a \
             fault injection is deliberately holding out of durability"
        );
    }

    /// A data directory holding only the legacy single `range.active` — every
    /// deployment before the broker opened through the catalog — opens as a
    /// set of one, keeps its records, and ROLLS: the sealed prefix keeps the
    /// legacy stem, the successor takes an offset-based one, and the two read
    /// as one range. No migration step, because none is needed: discovery is
    /// stem-agnostic and rolling derives the successor's name from its base
    /// offset, never from its predecessor's.
    #[test]
    fn a_legacy_single_file_range_opens_as_a_set_of_one_and_rolls() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(71);
        let legacy = directory.path().join("range.active");
        {
            let mut segment =
                ActiveSegment::create_in(&Env::real(), &legacy, descriptor(), config()).unwrap();
            for sequence in 0..3 {
                segment
                    .append_group(&[record(producer, sequence)], Durability::Fsync)
                    .unwrap();
            }
        }

        let mut set = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("the legacy layout is a valid range of one segment");
        assert_eq!(set.next_offset(), 3);
        assert!(set.sealed().is_empty());

        // Write past the bound: the legacy file seals under its own name and
        // the successor opens under the offset-based stem.
        for sequence in 3..40 {
            set.append_group_minting(&[record(producer, sequence)], Durability::Fsync)
                .unwrap();
        }
        assert!(!set.sealed().is_empty(), "the range must have rolled");
        assert!(
            directory.path().join("range.segment").exists(),
            "the legacy tail seals under its legacy stem"
        );

        // And the mixed-stem range reopens and reads as one.
        drop(set);
        let mut reopened = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .expect("a mixed legacy/offset-stem range must reopen");
        assert_eq!(reopened.next_offset(), 40);
        let batch = reopened.fetch_through(0, 1 << 20, 100, 40).unwrap();
        assert_eq!(batch.records.len(), 40);
        reopened
            .append_group_minting(&[record(producer, 40)], Durability::Fsync)
            .unwrap();
    }

    /// A quarantined bundle refuses the open WITH its reason in the error.
    /// "N bundles are quarantined" gives an operator nothing to act on; the
    /// reason is the difference between deleting a stray temp file and
    /// restoring from a replica.
    #[test]
    fn a_quarantine_refusal_names_the_reason_and_the_path() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(73);
        build_rolled_range(directory.path(), producer);
        let stray = directory.path().join("stray.active");
        std::fs::write(&stray, b"not a segment").unwrap();

        let Err(problem) = SegmentSet::open_in(&Env::real(), directory.path()) else {
            panic!("a quarantined bundle must refuse the open");
        };
        let message = problem.to_string();
        assert!(
            message.contains("InvalidArtifact"),
            "the refusal must carry the quarantine reason: {message}"
        );
        assert!(
            message.contains("stray.active"),
            "the refusal must name the offending path: {message}"
        );
    }

    /// A marker that does not decode names an intent that cannot be honoured.
    /// It is quarantined by name and the open refuses — recovery never
    /// guesses at which segments to delete.
    #[test]
    fn a_corrupt_marker_quarantines_instead_of_guessing() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(67);
        build_rolled_range(directory.path(), producer);
        std::fs::write(
            directory.path().join(TRUNCATE_INTENT_FILE),
            b"not an intent",
        )
        .unwrap();

        let catalog = StartupCatalog::discover_in(&Env::real(), directory.path()).unwrap();
        assert!(catalog.truncate_intent.is_none());
        assert!(
            catalog.quarantined.iter().any(|item| item
                .reasons
                .iter()
                .any(|reason| matches!(reason, crate::QuarantineReason::InvalidTruncateIntent(_)))),
            "{:?}",
            catalog.quarantined
        );
        assert!(
            !catalog.entries.is_empty(),
            "the segments themselves are intact and stay cataloged"
        );
        assert!(
            SegmentSet::open_in(&Env::real(), directory.path()).is_err(),
            "an undecodable intent must refuse the open, not be acted on"
        );
    }

    /// A range that is only a sealed prefix — what segment transfer produces —
    /// is adopted, served, and reopens as an ordinary range.
    ///
    /// The last unmet piece of #270. `open_in` refuses this directory by
    /// design, so before adoption existed a transferred prefix was bytes on
    /// disk that nothing could turn back into a replica.
    ///
    /// The producer sequence is the assertion that matters. A sealed segment's
    /// `.producers` holds what it INHERITED, not what it ends with, so a tail
    /// seeded from that sidecar would rewind every producer to where the last
    /// segment began and the next append would be rejected as a sequence gap.
    /// This continues the same producer across the adoption boundary, which is
    /// only possible if the frontier came from the scan.
    #[test]
    fn a_sealed_prefix_is_adopted_into_a_range_that_serves_and_reopens() {
        let source = tempdir().unwrap();
        let env = Env::real();
        let producer = Uuid::from_u128(0x9001);

        // A leader-shaped range: rolled several times, one producer throughout.
        let mut leader =
            SegmentSet::create_in(&env, source.path(), descriptor(), config()).unwrap();
        for sequence in 0..24 {
            leader
                .append_group_minting(&[record(producer, sequence)], Durability::Fsync)
                .unwrap();
        }
        assert!(leader.sealed().len() >= 2, "the fixture must roll");
        let sealed_count = leader.sealed().len();
        let prefix_end = leader.sealed()[sealed_count - 1].next_offset();

        // The receiver's directory: the SEALED PREFIX ONLY, which is exactly
        // what a transfer lands — the tail is never shipped.
        let received = tempdir().unwrap();
        for reader in leader.sealed() {
            for artifact in reader.paths().unwrap() {
                if artifact.exists() {
                    let name = artifact.file_name().unwrap();
                    std::fs::copy(&artifact, received.path().join(name)).unwrap();
                }
            }
        }

        // Precondition: this is the refusal adoption exists to answer.
        let refused = SegmentSet::open_in(&env, received.path())
            .map(|_| ())
            .expect_err("a prefix without a tail must not open as a range");
        assert!(
            refused.to_string().contains("no active segment"),
            "{refused}"
        );

        let mut adopted =
            SegmentSet::adopt_in(&env, received.path(), Uuid::from_u128(0xADD1)).unwrap();
        assert_eq!(adopted.sealed().len(), sealed_count);
        assert_eq!(
            adopted.next_offset(),
            prefix_end,
            "the tail must begin where the prefix ended, not at zero"
        );

        // THE POINT: the producer continues from where the PREFIX left it —
        // which is not where the leader left it, because the leader's unsealed
        // tail never ships. One record per group here, so the next sequence is
        // the offset the prefix ended at; deriving it rather than hardcoding is
        // what makes this an assertion about the frontier instead of about the
        // fixture.
        //
        // A tail seeded from the last sealed segment's inherited sidecar would
        // rewind to where that segment BEGAN and reject the very first append
        // as a gap. Asked for 24 while the frontier sat at 19, this reported
        // `SequenceGap { expected: 20, actual: 24 }` — the mechanism working,
        // and the reason the expected value is computed here.
        let appended = 6;
        for sequence in prefix_end..prefix_end + appended {
            adopted
                .append_group_minting(&[record(producer, sequence)], Durability::Fsync)
                .expect("the adopted tail must continue the producer's sequence");
        }

        // And it is an ordinary range afterwards: reopens without adoption, and
        // every record from both sides reads back in one call.
        drop(adopted);
        let reopened = SegmentSet::open_in(&env, received.path())
            .unwrap()
            .expect("an adopted range reopens like any other");
        assert_eq!(reopened.next_offset(), prefix_end + appended);
        let mut reopened = reopened;
        let through = reopened.next_offset();
        let batch = reopened.fetch_through(0, 1 << 20, 100, through).unwrap();
        assert_eq!(
            batch.records.len() as u64,
            prefix_end + appended,
            "every record, across the adoption boundary"
        );
        for (index, fetched) in batch.records.iter().enumerate() {
            assert_eq!(fetched.offset, index as u64);
        }
    }

    /// Adoption refuses a range that already has a tail.
    ///
    /// Minting a second tail would give the same offsets two writers, which is
    /// a split range that discovery quarantines only if it happens to notice.
    /// Refusing names the alternative rather than leaving the caller to guess.
    #[test]
    fn adoption_refuses_a_range_that_is_already_live() {
        let directory = tempdir().unwrap();
        let env = Env::real();
        drop(SegmentSet::create_in(&env, directory.path(), descriptor(), config()).unwrap());

        let refused = SegmentSet::adopt_in(&env, directory.path(), Uuid::from_u128(0xADD2))
            .map(|_| ())
            .expect_err("a live range must not be adopted");
        assert!(
            refused
                .to_string()
                .contains("already has an active segment"),
            "{refused}"
        );
        assert!(
            refused.to_string().contains("open_in"),
            "and name the alternative: {refused}"
        );
    }

    /// A gapped prefix is refused rather than blessed.
    ///
    /// The wire decoder refuses a gapped listing (#292) and discovery refuses
    /// an ambiguous directory, but neither covers bytes that arrived some other
    /// way — a restored backup, a hand-copied directory. Minting a tail onto a
    /// hole makes the hole permanent: the range opens from then on and the
    /// missing offsets are simply never served.
    #[test]
    fn adoption_refuses_a_prefix_with_a_hole_in_it() {
        let source = tempdir().unwrap();
        let env = Env::real();
        let producer = Uuid::from_u128(0x9002);
        let mut leader =
            SegmentSet::create_in(&env, source.path(), descriptor(), config()).unwrap();
        for sequence in 0..36 {
            leader
                .append_group_minting(&[record(producer, sequence)], Durability::Fsync)
                .unwrap();
        }
        assert!(
            leader.sealed().len() >= 3,
            "need three to drop a middle one"
        );

        // Copy the prefix, SKIPPING one segment in the middle.
        let received = tempdir().unwrap();
        let skip = leader.sealed()[1].base_offset();
        for reader in leader.sealed() {
            if reader.base_offset() == skip {
                continue;
            }
            for artifact in reader.paths().unwrap() {
                if artifact.exists() {
                    let name = artifact.file_name().unwrap();
                    std::fs::copy(&artifact, received.path().join(name)).unwrap();
                }
            }
        }

        let refused = SegmentSet::adopt_in(&env, received.path(), Uuid::from_u128(0xADD3))
            .map(|_| ())
            .expect_err("a gapped prefix must not be adopted");
        let text = refused.to_string();
        assert!(
            text.contains("not contiguous") || text.contains("quarantined"),
            "the refusal must name the gap: {text}"
        );
    }

    /// Two different ranges that happen to abut must not be adopted as one.
    ///
    /// Offsets cannot tell them apart, and discovery does not look: it groups
    /// candidates BY range and flags disagreement within a group, so segments
    /// from two ranges are two clean groups and nothing is quarantined. Stitched
    /// together, the set would serve one range's records under the other's
    /// identity and the tail would inherit whichever descriptor came last.
    #[test]
    fn adoption_refuses_segments_from_two_different_ranges() {
        let env = Env::real();
        let producer = Uuid::from_u128(0x9003);

        // Range A: sealed prefix starting at 0.
        let a = tempdir().unwrap();
        let mut set_a = SegmentSet::create_in(&env, a.path(), descriptor(), config()).unwrap();
        for sequence in 0..24 {
            set_a
                .append_group_minting(&[record(producer, sequence)], Durability::Fsync)
                .unwrap();
        }
        assert!(!set_a.sealed().is_empty());

        // Range B: a DIFFERENT range id, whose first segment begins exactly
        // where A's prefix ends — the case offset checks cannot see.
        let b = tempdir().unwrap();
        let mut foreign = descriptor();
        foreign.lineage.range_id = Uuid::from_u128(0xBEEF);
        // A distinct segment id as well as a distinct range: sharing one would
        // be caught by discovery as `DuplicateSegmentId`, and the test would
        // pass on a refusal that has nothing to do with lineage. My first
        // version did exactly that.
        foreign.segment_id = Uuid::from_u128(0xB001);
        foreign.base_offset = set_a.sealed().last().unwrap().next_offset();
        let mut set_b = SegmentSet::create_in(&env, b.path(), foreign, config()).unwrap();
        for sequence in 0..24 {
            set_b
                .append_group_minting(&[record(producer, sequence)], Durability::Fsync)
                .unwrap();
        }
        assert!(!set_b.sealed().is_empty());

        let mixed = tempdir().unwrap();
        for reader in set_a.sealed().iter().chain(set_b.sealed().iter()) {
            for artifact in reader.paths().unwrap() {
                if artifact.exists() {
                    let name = artifact.file_name().unwrap();
                    std::fs::copy(&artifact, mixed.path().join(name)).unwrap();
                }
            }
        }

        // The premise: discovery is HAPPY with this directory. If it
        // quarantined, the refusal below would prove nothing about lineage.
        let catalog = StartupCatalog::discover(mixed.path()).unwrap();
        assert!(
            catalog.quarantined.is_empty(),
            "discovery must not object, or this tests the wrong thing: {:?}",
            catalog.quarantined
        );

        let refused = SegmentSet::adopt_in(&env, mixed.path(), Uuid::from_u128(0xADD4))
            .map(|_| ())
            .expect_err("segments from two ranges must not be adopted as one");
        assert!(
            refused.to_string().contains("mixes lineages"),
            "the refusal must name the cause: {refused}"
        );
    }

    /// Adoption must finish an in-flight truncation before reading the layout.
    ///
    /// This is a way to LOSE WRITES, not merely to read something stale.
    /// Adopting over a live marker mints a tail on a prefix the marker still
    /// condemns; the tail then accepts appends, and the next `open_in` finishes
    /// the intent and deletes exactly that tail, with everything written to it.
    #[test]
    fn adoption_finishes_a_pending_truncation_instead_of_building_on_it() {
        let env = Env::real();
        let producer = Uuid::from_u128(0x9004);
        let source = tempdir().unwrap();
        let mut set = SegmentSet::create_in(&env, source.path(), descriptor(), config()).unwrap();
        for sequence in 0..24 {
            set.append_group_minting(&[record(producer, sequence)], Durability::Fsync)
                .unwrap();
        }
        assert!(set.sealed().len() >= 2);

        // A received prefix, plus a marker condemning its last sealed segment —
        // the shape a transfer interrupted by a truncation leaves behind.
        let received = tempdir().unwrap();
        for reader in set.sealed() {
            for artifact in reader.paths().unwrap() {
                if artifact.exists() {
                    let name = artifact.file_name().unwrap();
                    std::fs::copy(&artifact, received.path().join(name)).unwrap();
                }
            }
        }
        let doomed = set.sealed().last().unwrap();
        let cut = doomed.base_offset();
        let mut replacement = descriptor();
        replacement.segment_id = Uuid::from_u128(0xDEAD);
        replacement.base_offset = cut;
        let intent = TruncateIntent {
            target_offset: cut,
            replacement: crate::truncate_intent::ReplacementTail::V1 {
                descriptor: replacement,
                config: config(),
            },
            doomed: vec![DoomedSegment {
                segment_id: doomed.segment_id(),
                base_offset: doomed.base_offset(),
            }],
            inherited: Default::default(),
        };
        std::fs::write(
            received.path().join(TRUNCATE_INTENT_FILE),
            intent.encode().unwrap(),
        )
        .unwrap();

        // Whatever adoption decides, it must not leave the marker live with a
        // tail built on top of it. Either it finishes the truncation and adopts
        // the surviving prefix, or it refuses — both are safe; carrying on is
        // not.
        match SegmentSet::adopt_in(&env, received.path(), Uuid::from_u128(0xADD5)) {
            Ok(adopted) => {
                assert!(
                    !received.path().join(TRUNCATE_INTENT_FILE).exists(),
                    "a tail was minted while the marker is still live; the next open would \
                     finish the truncation and delete it"
                );
                assert!(
                    adopted.next_offset() <= doomed.next_offset(),
                    "the adopted tail must not begin past what the truncation condemned"
                );
            }
            Err(error) => {
                assert!(
                    !error.to_string().is_empty(),
                    "a refusal must say why: {error}"
                );
            }
        }
    }

    /// A range whose commit write was interrupted still opens, and the debris
    /// is gone afterwards.
    ///
    /// This is #310, and the reason it is written by hand rather than by
    /// killing a process: the real failure needs a `kill -9` to land inside
    /// `write_atomic`, between the temp file and the rename. A test that waits
    /// for that window reproduces the bug perhaps one run in ten, which is how
    /// it reached a release — it looked like a flaky scenario.
    ///
    /// Creating the temp directly is exactly the state the crash leaves, and
    /// asserts on it every run.
    #[test]
    fn an_interrupted_commit_write_does_not_stop_a_range_opening() {
        let dir = tempfile::tempdir().unwrap();
        let env = Env::real();
        let mut set = SegmentSet::create_in(
            &env,
            dir.path(),
            descriptor(),
            crate::SegmentConfig::default(),
        )
        .unwrap();
        let producer = Uuid::from_u128(1);
        set.append_group(&[record(producer, 0)], Durability::Fsync, Uuid::new_v4())
            .unwrap();
        drop(set);

        // The losing half of an atomic commit write: fsynced, never renamed.
        let debris = dir
            .path()
            .join(".range-00000000000000000000.commit.052480a2-9d38-4915-b5c1-773eb42625a7.tmp");
        std::fs::write(&debris, b"half a commit record").unwrap();

        let reopened = SegmentSet::open_in(&env, dir.path())
            .expect("an interrupted commit write must not make a range unopenable")
            .expect("the range exists");
        assert_eq!(
            reopened.next_offset(),
            1,
            "the record written before the interruption is still there"
        );
        assert!(
            !debris.exists(),
            "the opener owns the directory, so it should have swept the debris rather than \
             leaving an operator to delete a file whose name cannot tell them that is safe"
        );
    }

    /// The counterpart boundary: the sweep must take ONLY the exact
    /// `write_atomic` shape `.{target}.{uuid}.tmp`. A dotted `.tmp` that
    /// merely mentions `.commit.` is not this crate's file, and deleting it
    /// would break discovery's promise to ignore what it does not recognize.
    #[test]
    fn the_sweep_does_not_delete_an_unrelated_dotted_tmp() {
        let dir = tempfile::tempdir().unwrap();
        let env = Env::real();
        let mut set = SegmentSet::create_in(
            &env,
            dir.path(),
            descriptor(),
            crate::SegmentConfig::default(),
        )
        .unwrap();
        let producer = Uuid::from_u128(1);
        set.append_group(&[record(producer, 0)], Durability::Fsync, Uuid::new_v4())
            .unwrap();
        drop(set);

        // Mentions `.commit.` but its trailing component is not a UUID, so it
        // cannot be a write_atomic scratch file.
        let unrelated = dir.path().join(".notes.commit.backup.tmp");
        std::fs::write(&unrelated, b"operator notes, not ours").unwrap();
        // A parseable UUID in a spelling write_atomic never emits (braced) —
        // the classifier demands the writer's exact lowercase hyphenated
        // form, so this is somebody else's file too (#407).
        let braced = dir
            .path()
            .join(".notes.commit.{052480a2-9d38-4915-b5c1-773eb42625a7}.tmp");
        std::fs::write(&braced, b"also not ours").unwrap();

        let reopened = SegmentSet::open_in(&env, dir.path())
            .expect("an unrelated dotted .tmp must not affect opening")
            .expect("the range exists");
        assert_eq!(reopened.next_offset(), 1);
        assert!(
            unrelated.exists(),
            "a file that is not an interrupted atomic write must survive the sweep untouched"
        );
        assert!(
            braced.exists(),
            "a UUID spelling the writer never emits is not the writer's scratch: \
             parseability alone must not make a file sweepable"
        );
    }

    /// The claim of #290: a bounded range reclaims its oldest sealed
    /// segments, stays contiguous, still serves everything it kept, and
    /// leaves no marker or orphan behind.
    #[test]
    fn retention_reclaims_the_oldest_sealed_segments_until_the_bound_holds() {
        let dir = tempdir().unwrap();
        let producer = Uuid::from_u128(0xAA);
        build_rolled_range(dir.path(), producer);
        let mut set = SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("the range exists");
        let before = set.sealed().len();
        assert!(before >= 2);
        let front_stem = segment_stem(set.sealed()[0].base_offset());
        let next_offset = set.next_offset();

        // A bound below the current total, with everything acknowledged.
        let outcome = set
            .retain(
                &RetentionPolicy {
                    max_total_bytes: 600,
                },
                next_offset,
            )
            .expect("retention must succeed");

        assert!(outcome.segments_removed >= 1, "{outcome:?}");
        assert_eq!(set.sealed().len(), before - outcome.segments_removed);
        let new_base = set.base_offset();
        assert!(new_base > 0, "the front moved");
        // Everything kept is still readable across the surviving boundaries.
        let batch = set
            .fetch_through(new_base, 1 << 20, 10_000, next_offset)
            .unwrap();
        assert_eq!(batch.records.len() as u64, next_offset - new_base);
        // The reclaimed files are gone, marker included; discovery accepts
        // the directory with zero quarantines.
        assert!(!dir.path().join(format!("{front_stem}.segment")).exists());
        assert!(!dir.path().join(RETENTION_INTENT_FILE).exists());
        drop(set);
        let catalog = StartupCatalog::discover_in(&Env::real(), dir.path()).unwrap();
        assert!(catalog.quarantined.is_empty(), "{:?}", catalog.quarantined);
        // And the range reopens.
        SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("a retained range must still open");
    }

    /// Retention over a rolled v2 range (#727): the pass reads each sealed
    /// segment's size through the format-independent accessor. It used the
    /// v1 manifest's, which panics on a v2 segment, so a v2 range with
    /// retention on panicked on its first pass once it had a sealed segment.
    #[test]
    fn retention_reclaims_a_rolled_v2_range() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(44);
        let mut set = SegmentSet::create_v2_in(
            &Env::real(),
            directory.path(),
            crate::SegmentDescriptorV2 {
                segment_id: Uuid::from_u128(8),
                topic: "events.v1".to_owned(),
                topic_epoch: 1,
                lineage: RangeLineage::root(Uuid::from_u128(101)),
                base_offset: 0,
                segment_generation: 0,
                creation_node_id: Uuid::from_u128(0xA1),
                creation_fencing_epoch: 1,
            },
            crate::SegmentConfigV2 {
                max_record_bytes: 256,
                max_group_bytes: 1024,
                max_segment_bytes: 4096,
                max_segment_records: 8,
                index_stride: 2,
                chunk_size: 64 * 1024,
            },
        )
        .unwrap();
        for sequence in 0..40 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(13_000 + sequence as u128),
            )
            .unwrap();
        }
        let before = set.sealed().len();
        assert!(before >= 2, "the range rolled: {before} sealed segments");
        let next_offset = set.next_offset();

        let outcome = set
            .retain(
                &RetentionPolicy {
                    max_total_bytes: 600,
                },
                next_offset,
            )
            .expect("retention over a v2 range must succeed");

        assert!(outcome.segments_removed >= 1, "{outcome:?}");
        assert_eq!(set.sealed().len(), before - outcome.segments_removed);
        let new_base = set.base_offset();
        assert!(new_base > 0, "the front moved");
        let batch = set
            .fetch_through(new_base, 1 << 20, 10_000, next_offset)
            .unwrap();
        assert_eq!(batch.records.len() as u64, next_offset - new_base);
    }

    /// Data the quorum has not acknowledged is not reclaimable disk. A floor
    /// inside the first sealed segment must keep everything.
    #[test]
    fn retention_never_reclaims_past_the_acknowledged_floor() {
        let dir = tempdir().unwrap();
        let producer = Uuid::from_u128(0xAB);
        build_rolled_range(dir.path(), producer);
        let mut set = SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("the range exists");
        let before = set.sealed().len();
        let floor_inside_first = set.sealed()[0].next_offset() - 1;

        let outcome = set
            .retain(&RetentionPolicy { max_total_bytes: 0 }, floor_inside_first)
            .expect("a fully-bounded retention is still a success");

        assert_eq!(
            outcome.segments_removed, 0,
            "nothing below the policy bound is eligible above the floor"
        );
        assert_eq!(set.sealed().len(), before);
        // And the pass SAYS so, instead of returning the same empty outcome
        // as a range comfortably under its bound (#561).
        assert_eq!(outcome.blocked, Some(RetentionBlocked::CommittedFloor));
        assert!(outcome.retained_bytes > 0);

        // With the floor out of the way, the sealed prefix goes and what is
        // left over the bound is the active segment, which is never removed.
        let outcome = set
            .retain(&RetentionPolicy { max_total_bytes: 0 }, u64::MAX)
            .unwrap();
        assert_eq!(outcome.segments_removed, before);
        assert_eq!(outcome.blocked, Some(RetentionBlocked::ActiveSegment));

        // Under the bound: not blocked, and the retained size is reported.
        let outcome = set
            .retain(
                &RetentionPolicy {
                    max_total_bytes: u64::MAX,
                },
                u64::MAX,
            )
            .unwrap();
        assert_eq!(outcome.blocked, None);
        assert_eq!(outcome.segments_removed, 0);
        assert!(outcome.retained_bytes > 0);
    }

    /// A crash between the marker and the unlinks must finish on the next
    /// open, not quarantine the range.
    #[test]
    fn recovery_completes_a_retention_that_wrote_only_the_marker() {
        let dir = tempdir().unwrap();
        let producer = Uuid::from_u128(0xAC);
        build_rolled_range(dir.path(), producer);
        let set = SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("the range exists");
        let doomed_front = crate::retention_intent::RetainedSegment {
            segment_id: set.sealed()[0].segment_id(),
            base_offset: set.sealed()[0].base_offset(),
        };
        let new_base = set.sealed()[1].base_offset();
        let expected_sealed = set.sealed().len() - 1;
        let next_offset = set.next_offset();
        drop(set);
        // The exact on-disk state of a crash straight after the point of no
        // return: marker durable, nothing deleted yet.
        let intent = RetentionIntent {
            new_base,
            doomed: vec![doomed_front],
        };
        write_atomic(
            &Env::real(),
            &dir.path().join(RETENTION_INTENT_FILE),
            &intent.encode().unwrap(),
        )
        .unwrap();

        let mut reopened = SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("recovery must finish the retention and open the range");
        assert_eq!(reopened.sealed().len(), expected_sealed);
        assert_eq!(reopened.base_offset(), new_base);
        assert!(!dir.path().join(RETENTION_INTENT_FILE).exists());
        assert!(!dir
            .path()
            .join(format!(
                "{}.segment",
                segment_stem(doomed_front.base_offset)
            ))
            .exists());
        let batch = reopened
            .fetch_through(new_base, 1 << 20, 10_000, next_offset)
            .unwrap();
        assert_eq!(batch.records.len() as u64, next_offset - new_base);
    }

    /// A marker that does not decode names an intent that cannot be honoured;
    /// the range must refuse to open on a guess.
    #[test]
    fn a_corrupt_retention_marker_quarantines_instead_of_guessing() {
        let dir = tempdir().unwrap();
        let producer = Uuid::from_u128(0xAD);
        build_rolled_range(dir.path(), producer);
        std::fs::write(dir.path().join(RETENTION_INTENT_FILE), b"not a marker").unwrap();

        let refused = SegmentSet::open_in(&Env::real(), dir.path());
        assert!(
            refused.is_err(),
            "an unhonourable retention intent must refuse the open"
        );
        let catalog = StartupCatalog::discover_in(&Env::real(), dir.path()).unwrap();
        assert!(
            catalog
                .quarantined
                .iter()
                .any(|item| item.reasons.iter().any(|reason| matches!(
                    reason,
                    crate::QuarantineReason::InvalidRetentionIntent(_)
                ))),
            "{:?}",
            catalog.quarantined
        );
    }

    /// The nameable error #290 requires: a cursor pointing into the reclaimed
    /// prefix is told the records are gone, not silently skipped to the new
    /// front.
    #[test]
    fn a_fetch_below_the_retained_base_names_the_missing_prefix() {
        let dir = tempdir().unwrap();
        let producer = Uuid::from_u128(0xAE);
        build_rolled_range(dir.path(), producer);
        let mut set = SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("the range exists");
        let next_offset = set.next_offset();
        set.retain(
            &RetentionPolicy {
                max_total_bytes: 600,
            },
            next_offset,
        )
        .unwrap();
        let earliest = set.base_offset();
        assert!(earliest > 0);

        let refused = set.fetch_through(0, 1 << 20, 10_000, next_offset);
        match refused {
            Err(LogError::OffsetBelowRange {
                requested,
                earliest: named,
            }) => {
                assert_eq!(requested, 0);
                assert_eq!(named, earliest);
            }
            other => panic!("a retained offset must be a nameable error, got {other:?}"),
        }
    }

    /// The exact state a FAILED pass leaves behind: marker durable, the
    /// in-memory front already drained, deletions incomplete, and the error
    /// swallowed by a caller that keeps serving. A later pass must finish
    /// that intent before writing its own — replacing it would forget the
    /// old doomed list and leave its half-deleted files as orphans no
    /// recovery ever revisits.
    #[test]
    fn a_new_retention_pass_finishes_an_unfinished_marker_first() {
        let dir = tempdir().unwrap();
        let producer = Uuid::from_u128(0xB0);
        build_rolled_range(dir.path(), producer);
        let mut set = SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("the range exists");
        let front = crate::retention_intent::RetainedSegment {
            segment_id: set.sealed()[0].segment_id(),
            base_offset: set.sealed()[0].base_offset(),
        };
        let front_stem = segment_stem(front.base_offset);
        let new_base = set.sealed()[1].base_offset();
        let intent = RetentionIntent {
            new_base,
            doomed: vec![front],
        };
        write_atomic(
            &Env::real(),
            &dir.path().join(RETENTION_INTENT_FILE),
            &intent.encode().unwrap(),
        )
        .unwrap();
        // What drain(..cut) had already done before the failure.
        set.sealed.remove(0);

        // A later pass whose own policy is satisfied must STILL finish the
        // unfinished intent rather than ignoring or replacing it.
        let outcome = set
            .retain(
                &RetentionPolicy {
                    max_total_bytes: u64::MAX,
                },
                u64::MAX,
            )
            .expect("the pass must complete the pending intent");
        assert_eq!(outcome.segments_removed, 0, "its own policy dooms nothing");
        assert!(
            !dir.path().join(format!("{front_stem}.segment")).exists(),
            "the OLD intent's deletions must have been finished"
        );
        assert!(!dir.path().join(RETENTION_INTENT_FILE).exists());
        drop(set);
        let reopened = SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("no orphans, no quarantine");
        assert_eq!(reopened.base_offset(), new_base);
    }

    /// The frontier of a reclaimed segment survives in its successor's
    /// sidecar, so the same producer continues its sequence across a
    /// retention — worth a test, not an assumption (#290).
    #[test]
    fn the_producer_frontier_survives_a_retention() {
        let dir = tempdir().unwrap();
        let producer = Uuid::from_u128(0xAF);
        build_rolled_range(dir.path(), producer);
        let mut set = SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("the range exists");
        let next_offset = set.next_offset();
        set.retain(
            &RetentionPolicy {
                max_total_bytes: 600,
            },
            next_offset,
        )
        .unwrap();
        drop(set);

        // Reopen (as a restart would) and continue the same producer at its
        // next sequence: the inherited frontier must admit it, and a replay
        // of an already-accepted sequence must still be recognized as such.
        let mut reopened = SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("a retained range must reopen");
        reopened
            .append_group(
                &[record(producer, 40)],
                Durability::Fsync,
                Uuid::from_u128(40_000),
            )
            .expect("the producer's sequence must continue across the retention");
        assert_eq!(reopened.next_offset(), next_offset + 1);
    }

    // ----- reconfigure (#314) -----------------------------------------------
    //
    // Each test below pins one of the six cases review found on #313 before
    // the feature was pulled out, and every range is built through the real
    // create/open path — a hand-assembled config hides invalid combinations,
    // which is how an earlier test came to assert nothing.

    /// Case 1: the change happens NOW, durably — a roll at the reconfigure,
    /// not a stored setting waiting for an unpredictable moment.
    #[test]
    fn reconfigure_rolls_once_and_the_new_tail_carries_the_new_limits() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(31);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..5 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(3100 + sequence as u128),
            )
            .unwrap();
        }
        let sealed_before = set.sealed().len();

        let outcome = set
            .reconfigure(
                RollThresholds {
                    max_segment_bytes: Some(4096),
                    max_group_bytes: Some(1024),
                    ..RollThresholds::default()
                },
                Uuid::from_u128(3999),
            )
            .unwrap();

        assert!(
            matches!(outcome, ReconfigureOutcome::Rolled { .. }),
            "a tail holding records must roll, so its sealed bytes keep the header they were \
             written under"
        );
        assert_eq!(
            set.sealed().len(),
            sealed_before + 1,
            "reconfigure rolls exactly once"
        );
        let tail = set.active().config();
        assert_eq!(tail.max_segment_bytes, 4096);
        assert_eq!(tail.max_group_bytes, 1024);
        assert_eq!(
            tail.max_record_bytes,
            config().max_record_bytes,
            "an absent threshold keeps the tail's current value; the operator restates nothing"
        );
        // The sealed former tail still describes its own records.
        assert_eq!(
            set.sealed().last().unwrap().config().max_segment_bytes,
            config().max_segment_bytes,
            "no existing header changes; the read path decodes sealed bytes against the limits \
             they were written under"
        );
    }

    /// Case 4: a RAISED limit has a roll path — the record the old tail
    /// refused is admitted by the new one.
    #[test]
    fn a_raised_record_limit_admits_the_record_the_old_limits_refused() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(37);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        set.append_group(
            &[record(producer, 0)],
            Durability::Fsync,
            Uuid::from_u128(1),
        )
        .unwrap();
        let big = LogRecord {
            value: vec![0xAB; 600],
            sequence: 1,
            ..record(producer, 1)
        };
        assert!(
            set.append_group(
                std::slice::from_ref(&big),
                Durability::Fsync,
                Uuid::from_u128(2)
            )
            .is_err(),
            "a 600-byte value must be refused under a 256-byte record limit, or this test \
             proves nothing about raising it"
        );

        set.reconfigure(
            RollThresholds {
                max_record_bytes: Some(2048),
                max_group_bytes: Some(4096),
                max_segment_bytes: Some(8192),
                ..RollThresholds::default()
            },
            Uuid::from_u128(3),
        )
        .unwrap();

        set.append_group(&[big], Durability::Fsync, Uuid::from_u128(4))
            .expect("after raising the limits, a workload of larger records must not stay wedged");
        assert_eq!(set.next_offset(), 2);
    }

    /// Case 3: narrowing never touches an existing header — the sealed prefix
    /// written under the wider limits stays readable, and only the new tail
    /// rolls at the narrower bound.
    #[test]
    fn a_narrowed_limit_governs_the_new_tail_while_the_sealed_prefix_still_reads() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(41);
        let wide = SegmentConfig {
            max_segment_bytes: 8192,
            max_group_bytes: 1024,
            ..config()
        };
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), wide).unwrap();
        for sequence in 0..10 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(4100 + sequence as u128),
            )
            .unwrap();
        }
        assert!(
            set.sealed().is_empty(),
            "10 small records must fit one 8 KiB segment, or the narrow assertion below is \
             measuring the old limits"
        );

        set.reconfigure(
            RollThresholds {
                max_segment_bytes: Some(512),
                max_group_bytes: Some(512),
                ..RollThresholds::default()
            },
            Uuid::from_u128(4998),
        )
        .unwrap();
        for sequence in 10..20 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(4200 + sequence as u128),
            )
            .unwrap();
        }
        assert!(
            set.sealed().len() >= 2,
            "the narrowed tail must roll under load the wide config absorbed"
        );
        let batch = set.fetch_through(0, 1 << 20, 100, 20).unwrap();
        assert_eq!(
            batch.records.len(),
            20,
            "every record on both sides of the narrowing must read back"
        );
    }

    /// Case 5: validation follows the tail's ACTUAL format. The v1 and v2
    /// frame overheads differ by ten bytes, so the identical numbers are a
    /// working v1 configuration and an impossible v2 one.
    #[test]
    fn validation_follows_the_tails_actual_format() {
        let v1_dir = tempdir().unwrap();
        let mut v1_set =
            SegmentSet::create_in(&Env::real(), v1_dir.path(), descriptor(), config()).unwrap();
        let exactly_one_v1_record = RollThresholds {
            max_record_bytes: Some(256),
            max_group_bytes: Some(256 + crate::types::RECORD_FRAME_OVERHEAD_BYTES),
            max_segment_bytes: Some(512),
            ..RollThresholds::default()
        };
        v1_set
            .reconfigure(exactly_one_v1_record, Uuid::from_u128(51))
            .expect("a group bound of one framed v1 record is a working v1 configuration");

        let v2_dir = tempdir().unwrap();
        let env = Env::real();
        let base = 42;
        let path = v2_dir.path().join(format!("{}.active", segment_stem(base)));
        drop(
            crate::segment::ActiveSegment::create_v2_in(
                &env,
                &path,
                crate::SegmentDescriptorV2 {
                    segment_id: Uuid::from_u128(52),
                    topic: "audit.v1".to_owned(),
                    topic_epoch: 3,
                    lineage: RangeLineage::root(Uuid::from_u128(53)),
                    base_offset: base,
                    segment_generation: 1,
                    creation_node_id: Uuid::from_u128(54),
                    creation_fencing_epoch: 1,
                },
                crate::SegmentConfigV2 {
                    max_record_bytes: 256,
                    max_group_bytes: 1024,
                    max_segment_bytes: 4096,
                    max_segment_records: 100,
                    index_stride: 2,
                    chunk_size: 64 * 1024,
                },
            )
            .unwrap(),
        );
        let mut v2_set = SegmentSet::open_in(&env, v2_dir.path()).unwrap().unwrap();
        let refused = v2_set.reconfigure(exactly_one_v1_record, Uuid::from_u128(55));
        assert!(
            refused.is_err(),
            "the same numbers must be refused on a v2 range: its frame overhead is ten bytes \
             larger, so this group bound cannot fit one framed record"
        );
        assert!(
            v2_set.active().config_v2().is_some(),
            "a refused reconfigure must leave the v2 tail untouched"
        );
    }

    /// The empty-tail path: rewritten in place, because sealing a segment
    /// holding nothing would cost a file to say nothing.
    #[test]
    fn an_empty_tail_is_rewritten_in_place_not_sealed_empty() {
        let directory = tempdir().unwrap();
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        let identity_before = set.active().descriptor().segment_id;

        let outcome = set
            .reconfigure(
                RollThresholds {
                    max_segment_bytes: Some(2048),
                    ..RollThresholds::default()
                },
                Uuid::from_u128(61),
            )
            .unwrap();

        assert_eq!(outcome, ReconfigureOutcome::RewrittenInPlace);
        assert!(
            set.sealed().is_empty(),
            "reconfiguring an empty range must not manufacture an empty sealed segment"
        );
        assert_eq!(
            set.active().descriptor().segment_id,
            identity_before,
            "an in-place rewrite changes the limits, not the segment's identity"
        );
        assert_eq!(set.active().config().max_segment_bytes, 2048);

        // And the rewrite is durable: the reopened range runs the new limits.
        drop(set);
        let reopened = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .unwrap();
        assert_eq!(reopened.active().config().max_segment_bytes, 2048);
    }

    /// Case 1's durability half: the reconfigured limits ARE the header, so
    /// a reopen cannot lose them — there is no second channel to forget.
    #[test]
    fn reconfigured_limits_survive_reopen() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(67);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..5 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(6100 + sequence as u128),
            )
            .unwrap();
        }
        set.reconfigure(
            RollThresholds {
                max_segment_bytes: Some(4096),
                max_group_bytes: Some(1024),
                ..RollThresholds::default()
            },
            Uuid::from_u128(6999),
        )
        .unwrap();
        drop(set);

        let reopened = SegmentSet::open_in(&Env::real(), directory.path())
            .unwrap()
            .unwrap();
        assert_eq!(
            reopened.active().config().max_segment_bytes,
            4096,
            "the reconfigured limit must come back from the header on reopen"
        );
    }

    /// Case 6: cross-segment truncation replaces the tail — and the
    /// replacement must carry the reconfigured limits, because the intent
    /// captures the live tail's header, which is where they now live.
    #[test]
    fn reconfigured_limits_survive_cross_segment_truncation() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(71);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..5 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(7100 + sequence as u128),
            )
            .unwrap();
        }
        set.reconfigure(
            RollThresholds {
                max_segment_bytes: Some(4096),
                max_group_bytes: Some(1024),
                ..RollThresholds::default()
            },
            Uuid::from_u128(7998),
        )
        .unwrap();
        for sequence in 5..10 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(7200 + sequence as u128),
            )
            .unwrap();
        }
        // A cross-segment cut must land on a sealed boundary; the last
        // sealed segment's base is one, and it is strictly below the tail.
        let below_tail = set.sealed().last().unwrap().base_offset();

        set.truncate_to(below_tail).unwrap();

        assert_eq!(
            set.active().config().max_segment_bytes,
            4096,
            "a fenced follower whose truncation crossed segments must keep the reconfigured \
             limits, not silently revert to the ones in an older header"
        );
    }

    /// Stage the layout a crash between roll_in's seal and its
    /// successor-create leaves: a sealed prefix, no tail — and, when the
    /// sealed segment carried producer state, a lone `.producers` sidecar
    /// for the successor that never came to be.
    fn strand_after_seal(directory: &Path, with_orphan_sidecar: bool) {
        let producer = Uuid::from_u128(77);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory, descriptor(), config()).unwrap();
        for sequence in 0..3 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(7700 + sequence as u128),
            )
            .unwrap();
        }
        let end = set.next_offset();
        drop(set);
        let active_path = directory.join(format!("{}.active", segment_stem(0)));
        let tail = ActiveSegment::recover_in(&Env::real(), &active_path).unwrap();
        drop(tail.seal().expect("sealing stages the crash layout"));
        if with_orphan_sidecar {
            // The exact file roll_in writes in its window, at the exact
            // place: the successor's stem, before the successor exists —
            // and VALID, because write_atomic never leaves a partial file;
            // an undecodable snapshot is a different corruption the sweep
            // rightly refuses to touch.
            std::fs::write(
                directory.join(format!("{}.producers", segment_stem(end))),
                ProducerSnapshot::default().encode().unwrap(),
            )
            .unwrap();
        }
    }

    /// The review's P1: the sidecar roll_in writes before the successor's
    /// own file quarantined discovery, so neither open nor adoption could
    /// ever run — the one interruption window the typed refusal missed.
    #[test]
    fn an_orphan_successor_sidecar_from_an_interrupted_roll_is_consumed() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), true);

        let refused = SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("a prefix without a tail must still refuse to open as a range");
        assert!(
            matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "the roll-window sidecar must be consumed so the refusal is the typed,              recoverable one — a quarantine here strands the range: {refused}"
        );

        let adopted = SegmentSet::adopt_in(&Env::real(), directory.path(), Uuid::from_u128(0xABCD))
            .expect("adoption must proceed once the re-derivable sidecar is consumed");
        assert_eq!(adopted.next_offset(), 3);
        assert_eq!(adopted.sealed().len(), 1);
    }

    /// The sweep's conditions are narrow: a sidecar anywhere but the sealed
    /// end is NOT the roll window, and stays quarantined.
    #[test]
    fn a_sidecar_away_from_the_sealed_end_stays_quarantined() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), false);
        std::fs::write(
            directory
                .path()
                .join(format!("{}.producers", segment_stem(999))),
            b"not the roll window",
        )
        .unwrap();

        let refused = SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("an unexplained sidecar must keep the range quarantined");
        assert!(
            !matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "a sidecar at an offset roll_in never wrote must not be consumed as if it were              the roll window"
        );
    }

    /// Every file of `directory` with its content.
    fn files(directory: &Path) -> Vec<(PathBuf, Vec<u8>)> {
        let mut files: Vec<_> = std::fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .map(|path| (path.clone(), std::fs::read(path).unwrap()))
            .collect();
        files.sort();
        files
    }

    /// A rolled range with a tail that holds records, and the marker of the
    /// roll that created that tail.
    fn rolled_range_and_its_marker(directory: &Path) -> RollIntent {
        build_rolled_range(directory, Uuid::from_u128(77));
        let set = SegmentSet::open_in(&Env::real(), directory)
            .unwrap()
            .unwrap();
        assert!(set.next_offset() > set.active().base_offset());
        RollIntent {
            sealing: set.sealed().last().unwrap().segment_id(),
            successor_base: set.active().base_offset(),
        }
    }

    /// The marker proves a roll only when it names the segment the log ends
    /// with AND where that one ends. The newest segment was deleted here, so
    /// taking any other for proof would lose records silently (#727).
    #[test]
    fn a_marker_speaks_only_for_the_segment_and_the_offset_it_names() {
        let base = tempdir().unwrap();
        let marker_of = |case: &str, change: fn(&mut RollIntent, &SegmentSet)| {
            let directory = base.path().join(case);
            std::fs::create_dir(&directory).unwrap();
            let mut marker = rolled_range_and_its_marker(&directory);
            let stem = segment_stem(marker.successor_base);
            let set = SegmentSet::open_in(&Env::real(), &directory)
                .unwrap()
                .unwrap();
            change(&mut marker, &set);
            drop(set);
            for extension in ["active", "commit", "producers"] {
                std::fs::remove_file(directory.join(format!("{stem}.{extension}"))).unwrap();
            }
            (directory, marker.encode())
        };
        let earlier = |marker: &mut RollIntent, set: &SegmentSet| {
            marker.sealing = set.sealed()[0].segment_id();
        };
        let cases = [
            ("own", marker_of("own", |_, _| {}), None),
            (
                "another segment",
                marker_of("another segment", earlier),
                Some(UnprovenRoll::MarkerOfAnotherRoll),
            ),
            (
                "another offset",
                marker_of("another offset", |marker, _| marker.successor_base += 1),
                Some(UnprovenRoll::MarkerOfAnotherRoll),
            ),
            (
                "an earlier roll",
                marker_of("an earlier roll", |marker, set| {
                    marker.sealing = set.sealed()[0].segment_id();
                    marker.successor_base = set.sealed()[1].base_offset();
                }),
                Some(UnprovenRoll::MarkerOfAnotherRoll),
            ),
            (
                "damaged",
                {
                    let (directory, mut bytes) = marker_of("damaged", |_, _| {});
                    bytes[20] ^= 1;
                    (directory, bytes)
                },
                Some(UnprovenRoll::UnreadableMarker),
            ),
        ];
        for (case, (directory, marker), expected) in cases {
            std::fs::write(directory.join(ROLL_INTENT_FILE), marker).unwrap();
            let before = files(&directory);
            let refused = SegmentSet::open_in(&Env::real(), &directory)
                .map(drop)
                .expect_err("a range without a tail does not open by itself");
            assert!(
                matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
                "{case}: {refused}"
            );
            let finished = SegmentSet::finish_interrupted_roll_in(&Env::real(), &directory)
                .unwrap()
                .map(drop);
            assert_eq!(finished.err(), expected, "{case}");
            if expected.is_some() {
                assert_eq!(files(&directory), before, "{case}: files changed");
            }
        }
    }

    /// An older release ignores the marker and can store records in the
    /// successor beside it. If that one then loses its commit boundary, the
    /// marker must not get the records deleted, whatever else is damaged. A
    /// header that was cut short is still removed, but not beside a producer
    /// snapshot that does not decode: the range stays refused for that one,
    /// and both files are evidence (#727).
    #[test]
    fn a_marker_removes_a_broken_header_and_never_records() {
        let base = tempdir().unwrap();
        let header_len = |tail: &[u8]| {
            let (_, header_len) =
                crate::codec::read_header(&mut std::io::Cursor::new(tail)).unwrap();
            header_len as usize
        };
        type Damage<'a> = &'a dyn Fn(&mut Vec<u8>, &mut Vec<u8>);
        let cases: [(&str, bool, Damage); 5] = [
            ("records", false, &|_, _| {}),
            ("records after a damaged header", false, &|tail, _| {
                tail[20] ^= 0xFF
            }),
            ("another format", false, &|tail, _| {
                let len = header_len(tail);
                tail.truncate(len);
                tail[7] = b'9';
            }),
            ("a cut header", true, &|tail, _| {
                let len = header_len(tail);
                tail.truncate(len - 1);
            }),
            ("a cut header and snapshot", false, &|tail, snapshot| {
                let len = header_len(tail);
                tail.truncate(len - 1);
                snapshot.truncate(snapshot.len() - 1);
            }),
        ];
        for (case, removed, damage) in cases {
            let directory = base.path().join(case);
            std::fs::create_dir(&directory).unwrap();
            let marker = rolled_range_and_its_marker(&directory);
            let stem = segment_stem(marker.successor_base);
            let tail = directory.join(format!("{stem}.active"));
            let snapshot = directory.join(format!("{stem}.producers"));
            let mut tail_bytes = std::fs::read(&tail).unwrap();
            let mut snapshot_bytes = std::fs::read(&snapshot).unwrap();
            damage(&mut tail_bytes, &mut snapshot_bytes);
            std::fs::write(&tail, tail_bytes).unwrap();
            std::fs::write(&snapshot, snapshot_bytes).unwrap();
            std::fs::remove_file(directory.join(format!("{stem}.commit"))).unwrap();
            std::fs::write(directory.join(ROLL_INTENT_FILE), marker.encode()).unwrap();
            let before = files(&directory);

            let refused = SegmentSet::open_in(&Env::real(), &directory)
                .map(drop)
                .expect_err("the range has no usable tail");
            assert_eq!(
                matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
                removed,
                "{case}: {refused}"
            );
            assert_eq!(tail.exists(), !removed, "{case}");
            if !removed {
                assert_eq!(files(&directory), before, "{case}: files changed");
            }
        }
    }

    /// The roll's LAST window: the successor's file exists — synced, valid,
    /// empty — but its commit boundary was never written. Recovery refuses
    /// it, rightly in general; for THIS provable shape the boundary is
    /// rebuilt at the base and the open proceeds as if the roll finished.
    #[test]
    fn an_empty_successor_missing_its_commit_boundary_is_repaired_on_open() {
        let directory = tempdir().unwrap();
        // Stage through the REAL roll — sidecar, descriptor, format all
        // exactly what roll_in writes — then delete only the boundary, the
        // one file the crash window never reached.
        let producer = Uuid::from_u128(77);
        let mut staged =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..3 {
            staged
                .append_group(
                    &[record(producer, sequence)],
                    Durability::Fsync,
                    Uuid::from_u128(7900 + sequence as u128),
                )
                .unwrap();
        }
        staged.roll(Uuid::from_u128(0xC0FFEE)).unwrap();
        drop(staged);
        std::fs::remove_file(directory.path().join(format!("{}.commit", segment_stem(3)))).unwrap();

        let set = SegmentSet::open_in(&Env::real(), directory.path())
            .expect("the provably-empty successor must be repaired, not quarantined")
            .expect("the range must open");
        assert_eq!(set.sealed().len(), 1);
        assert_eq!(set.active().base_offset(), 3);
        assert_eq!(
            set.next_offset(),
            3,
            "the repaired successor is empty; its boundary is its base by definition"
        );
    }

    /// TORN means provably short, not merely undecodable (#410): a
    /// FULL-LENGTH successor header whose checksum fails is damage to a
    /// file that once existed complete, and the decoder hands back the
    /// same `Corrupt` it uses for a mid-write cut. Deleting damage
    /// destroys the evidence quarantine exists to preserve, so the flip
    /// must refuse the open and leave the file where it lies.
    #[test]
    fn a_damaged_full_length_successor_header_is_quarantined_not_deleted() {
        let directory = tempdir().unwrap();
        // Stage through the REAL roll so the successor is byte-exact, then
        // delete only the boundary and flip ONE byte inside the header
        // JSON — the file keeps its full length, only its checksum lies.
        let producer = Uuid::from_u128(77);
        let mut staged =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        for sequence in 0..3 {
            staged
                .append_group(
                    &[record(producer, sequence)],
                    Durability::Fsync,
                    Uuid::from_u128(8000 + sequence as u128),
                )
                .unwrap();
        }
        staged.roll(Uuid::from_u128(0xBADF00D)).unwrap();
        drop(staged);
        std::fs::remove_file(directory.path().join(format!("{}.commit", segment_stem(3)))).unwrap();
        let flipped_path = directory.path().join(format!("{}.active", segment_stem(3)));
        let mut bytes = std::fs::read(&flipped_path).unwrap();
        bytes[20] ^= 0xFF;
        std::fs::write(&flipped_path, &bytes).unwrap();

        let refused = SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("a damaged successor header must keep the directory refused");
        assert!(
            !matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "a full-length file must not have been classified as torn and deleted: {refused}"
        );
        assert!(
            flipped_path.exists(),
            "the damaged header is evidence; quarantine preserves it, deletion would not"
        );
    }

    /// Shortness alone is not provenance (#410, review round three): a
    /// complete header from ANOTHER range — a shorter topic makes it
    /// measure below this range's torn floor — damaged and restored under
    /// the roll-window name must quarantine, not sweep. What a torn write
    /// has and a foreign header lacks is prefix-consistency with the
    /// expected successor, checked in layers: an honestly-encoded short
    /// foreign header claims a JSON length no real successor of this range
    /// could have (this test's case), and one whose length field is also
    /// damaged into range diverges byte-wise at its topic inside the
    /// deterministic descriptor region. Either way the classification
    /// refuses to call it torn.
    #[test]
    fn a_short_damaged_foreign_header_is_quarantined_not_deleted() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), false);
        let foreign_path = directory.path().join(format!("{}.active", segment_stem(3)));
        let mut foreign = descriptor();
        foreign.topic = "x".to_owned();
        foreign.segment_id = Uuid::from_u128(0xF5);
        foreign.base_offset = 3;
        // The foreign header must land STRICTLY BELOW the torn floor to
        // exercise the prefix-consistency path this test pins (review: the
        // default config's wider digits exactly cancelled the topic's
        // savings, so the floor check quarantined it before the prefix
        // logic ever ran). The narrowest config makes the shortened topic
        // the only length difference — decisively below the floor.
        let narrowest = SegmentConfig {
            max_record_bytes: 1,
            max_group_bytes: 1,
            max_segment_bytes: 1,
            max_segment_records: 1,
            index_stride: 1,
        };
        let mut bytes =
            crate::codec::encode_header(&crate::codec::SegmentHeader::new(foreign, narrowest))
                .unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&foreign_path, bytes).unwrap();

        let refused = SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("a foreign artifact must keep the directory refused");
        assert!(
            !matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "short is not torn: the foreign header must not have been swept: {refused}"
        );
        assert!(
            foreign_path.exists(),
            "the foreign artifact is an operator's evidence; quarantine preserves it"
        );
    }

    /// A cut inside the length field is still boundable (#410, review
    /// round eight): the byte present is the high-order byte of a
    /// big-endian length, and `0xff` names a length above the codec
    /// ceiling whatever the three missing bytes were. A file of magic
    /// plus that byte is not a prefix of any real header, so it quarantines
    /// as a foreign artifact — where the earlier classification, skipping
    /// the length check until all four bytes were present, deleted it.
    #[test]
    fn a_length_prefix_no_header_could_carry_is_quarantined_not_deleted() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), false);
        let artifact_path = directory.path().join(format!("{}.active", segment_stem(3)));
        std::fs::write(&artifact_path, b"VTOPSEG1\xff").unwrap();

        let refused = SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("an impossible length prefix must keep the directory refused");
        assert!(
            !matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "a length no header could carry is not torn, and must not be swept: {refused}"
        );
        assert!(
            artifact_path.exists(),
            "the artifact is evidence; quarantine preserves it, deletion would not"
        );
    }

    /// An open digit run bounds the value it was cut from (#410, review
    /// round eight): a record limit whose observed digits already exceed
    /// the 64 MiB ceiling cannot be completed into any config the codec
    /// writes, so the cut is quarantined — while the identical cut at a
    /// value that IS a valid limit is still recognised as torn and swept.
    /// The pair is what makes the pin discriminating rather than merely
    /// stricter.
    #[test]
    fn an_open_config_run_past_its_ceiling_is_quarantined_not_deleted() {
        let cut_after_record_limit = |max_record_bytes: u32| {
            let mut successor = descriptor();
            successor.segment_id = Uuid::from_u128(0xF6);
            successor.base_offset = 3;
            // The group and segment limits ride the record limit (review,
            // round ten): a fixture keeping config()'s 512-byte group
            // beside a seven-digit record limit encodes a config no
            // validator accepts, and its length claim then holds no valid
            // completion — the claim check would rightly quarantine it for
            // a reason this test is not about.
            let bytes = crate::codec::encode_header(&crate::codec::SegmentHeader::new(
                successor,
                SegmentConfig {
                    max_record_bytes,
                    max_group_bytes: u64::from(max_record_bytes)
                        + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
                    max_segment_bytes: u64::from(max_record_bytes)
                        + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
                    ..config()
                },
            ))
            .unwrap();
            let needle = format!("\"max_record_bytes\":{max_record_bytes}");
            let at = bytes
                .windows(needle.len())
                .position(|window| window == needle.as_bytes())
                .expect("the record limit is encoded in the header JSON");
            bytes[..at + needle.len()].to_vec()
        };

        let quarantined = tempdir().unwrap();
        strand_after_seal(quarantined.path(), false);
        let artifact_path = quarantined
            .path()
            .join(format!("{}.active", segment_stem(3)));
        std::fs::write(&artifact_path, cut_after_record_limit(70_000_000)).unwrap();
        let refused = SegmentSet::open_in(&Env::real(), quarantined.path())
            .map(|_| ())
            .expect_err("a limit past its ceiling must keep the directory refused");
        assert!(
            !matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "no continuation of 70000000 is a valid record limit; the cut is not torn: {refused}"
        );
        assert!(artifact_path.exists(), "the artifact is evidence and stays");

        let swept = tempdir().unwrap();
        strand_after_seal(swept.path(), false);
        let torn_path = swept.path().join(format!("{}.active", segment_stem(3)));
        std::fs::write(&torn_path, cut_after_record_limit(7_000_000)).unwrap();
        let refused = SegmentSet::open_in(&Env::real(), swept.path())
            .map(|_| ())
            .expect_err("a prefix without a usable tail must still refuse to open");
        assert!(
            matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "the same cut at a valid limit is a torn write and must be swept: {refused}"
        );
        assert!(
            !torn_path.exists(),
            "a torn write of this range's own header is discarded"
        );
    }

    /// The claim and the config must agree (#410, review rounds eight and
    /// nine): a real minimal successor header, re-labelled with the
    /// narrowest template's length (two bytes short of its own config) and
    /// cut after its JSON, matched every earlier check byte for byte and
    /// was deleted as torn. Under the true length the identical bytes ARE a
    /// torn write and are swept; under the false one they are a header no
    /// encoder produced, and quarantine.
    #[test]
    fn a_length_claim_that_cannot_describe_the_config_is_quarantined_not_deleted() {
        let minimal_cut = |relabel: bool| {
            let mut successor = descriptor();
            successor.segment_id = Uuid::from_u128(0xF7);
            successor.base_offset = 3;
            let bytes = crate::codec::encode_header(&crate::codec::SegmentHeader::new(
                successor,
                SegmentConfig {
                    max_record_bytes: 1,
                    max_group_bytes: 1 + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
                    max_segment_bytes: 1 + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
                    max_segment_records: 1,
                    index_stride: 1,
                },
            ))
            .unwrap();
            let json_len = u32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize;
            let mut cut = bytes[..12 + json_len].to_vec();
            if relabel {
                cut[8..12].copy_from_slice(&((json_len - 2) as u32).to_be_bytes());
            }
            cut
        };

        let quarantined = tempdir().unwrap();
        strand_after_seal(quarantined.path(), false);
        let artifact_path = quarantined
            .path()
            .join(format!("{}.active", segment_stem(3)));
        std::fs::write(&artifact_path, minimal_cut(true)).unwrap();
        let refused = SegmentSet::open_in(&Env::real(), quarantined.path())
            .map(|_| ())
            .expect_err("a claim that cannot describe its config must keep the directory refused");
        assert!(
            !matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "the re-labelled header is not torn and must not be swept: {refused}"
        );
        assert!(artifact_path.exists(), "the artifact is evidence and stays");

        let swept = tempdir().unwrap();
        strand_after_seal(swept.path(), false);
        let torn_path = swept.path().join(format!("{}.active", segment_stem(3)));
        std::fs::write(&torn_path, minimal_cut(false)).unwrap();
        let refused = SegmentSet::open_in(&Env::real(), swept.path())
            .map(|_| ())
            .expect_err("a prefix without a usable tail must still refuse to open");
        assert!(
            matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "the same bytes under their true length are a torn write and are swept: {refused}"
        );
        assert!(!torn_path.exists());
    }

    /// A cut inside the checksum leaves bytes the completed header makes
    /// checkable (#410, review round nine): the true prefix of the hash is
    /// a torn write and is swept; one damaged byte among them is a header
    /// that once existed whole, and quarantines.
    #[test]
    fn a_damaged_partial_checksum_is_quarantined_not_deleted() {
        let cut_in_checksum = |damage: bool| {
            let mut successor = descriptor();
            successor.segment_id = Uuid::from_u128(0xF8);
            successor.base_offset = 3;
            let bytes = crate::codec::encode_header(&crate::codec::SegmentHeader::new(
                successor,
                SegmentConfig {
                    max_record_bytes: 1,
                    max_group_bytes: 1 + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
                    max_segment_bytes: 1 + crate::types::RECORD_FRAME_OVERHEAD_BYTES,
                    max_segment_records: 1,
                    index_stride: 1,
                },
            ))
            .unwrap();
            let json_len = u32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize;
            let mut cut = bytes[..12 + json_len + 4].to_vec();
            if damage {
                cut[12 + json_len + 3] ^= 0xFF;
            }
            cut
        };

        let quarantined = tempdir().unwrap();
        strand_after_seal(quarantined.path(), false);
        let artifact_path = quarantined
            .path()
            .join(format!("{}.active", segment_stem(3)));
        std::fs::write(&artifact_path, cut_in_checksum(true)).unwrap();
        let refused = SegmentSet::open_in(&Env::real(), quarantined.path())
            .map(|_| ())
            .expect_err("a damaged checksum must keep the directory refused");
        assert!(
            !matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "a checksum byte the header cannot have produced is damage, and must not be swept: {refused}"
        );
        assert!(artifact_path.exists(), "the artifact is evidence and stays");

        let swept = tempdir().unwrap();
        strand_after_seal(swept.path(), false);
        let torn_path = swept.path().join(format!("{}.active", segment_stem(3)));
        std::fs::write(&torn_path, cut_in_checksum(false)).unwrap();
        let refused = SegmentSet::open_in(&Env::real(), swept.path())
            .map(|_| ())
            .expect_err("a prefix without a usable tail must still refuse to open");
        assert!(
            matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "a true prefix of the checksum is a torn write and is swept: {refused}"
        );
        assert!(!torn_path.exists());
    }

    /// The roll's FIRST window: a crash mid-write of the successor's own
    /// header. The commit sidecar's absence proves creation never finished,
    /// so the torn file has never held a record and is discarded — the
    /// layout becomes sealed-only, whose recovery is adoption.
    ///
    /// The fixture is a genuine PREFIX of the real header bytes (#410): a
    /// torn write can only ever leave a prefix, so the file carries its
    /// true length claim and provably falls short of it. Garbage after the
    /// magic — the fixture this replaced — is not something a torn write
    /// of this binary's header can produce, and the classification now
    /// quarantines it instead.
    #[test]
    fn a_torn_successor_header_is_discarded_and_the_range_recovers() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), true);
        let torn = {
            let mut successor = descriptor();
            successor.segment_id = Uuid::from_u128(0xF3);
            successor.base_offset = 3;
            crate::codec::encode_header(&crate::codec::SegmentHeader::new(successor, config()))
                .unwrap()[..40]
                .to_vec()
        };
        std::fs::write(
            directory.path().join(format!("{}.active", segment_stem(3))),
            torn,
        )
        .unwrap();

        let refused = SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("a prefix without a usable tail must still refuse to open");
        assert!(
            matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "the torn create and its sidecar must both be consumed, leaving the typed              recoverable refusal: {refused}"
        );
        let adopted = SegmentSet::adopt_in(&Env::real(), directory.path(), Uuid::from_u128(0xDEAD))
            .expect("adoption recovers the discarded roll");
        assert_eq!(adopted.next_offset(), 3);
    }

    /// A header-only active from ANOTHER RANGE at a coincidentally matching
    /// offset must not be promoted — and must not receive a boundary marker
    /// moments before the directory is refused anyway. The foreign header
    /// differs ONLY in its key range: every other identity field matches,
    /// deliberately, because the key range is part of the lineage
    /// `validate_single_lineage` compares and so must be part of what the
    /// repair compares. (Generation 1 with a split parent, because a
    /// generation-zero lineage must be the full keyspace and could not
    /// differ in key range at all.)
    #[test]
    fn a_foreign_empty_active_is_not_given_a_commit_boundary() {
        let directory = tempdir().unwrap();
        let split = |prefix: u64| RangeLineage {
            range_id: Uuid::from_u128(2),
            generation: 1,
            key_range: KeyRange {
                prefix,
                prefix_bits: 1,
            },
            parents: vec![crate::ParentRange {
                range_id: Uuid::from_u128(0xAA),
                generation: 0,
                key_range: KeyRange::full(),
            }],
        };
        let mut base = descriptor();
        base.lineage = split(0);
        let producer = Uuid::from_u128(0xF7);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), base.clone(), config()).unwrap();
        for sequence in 0..3 {
            set.append_group(
                &[record(producer, sequence)],
                Durability::Fsync,
                Uuid::from_u128(0xF700 + sequence as u128),
            )
            .unwrap();
        }
        // A REAL roll, so the sidecar, the name, and the format are exactly
        // right and the lineage is the ONLY thing the overwrite changes.
        set.roll(Uuid::from_u128(0xF0F)).unwrap();
        drop(set);
        let commit_path = directory.path().join(format!("{}.commit", segment_stem(3)));
        std::fs::remove_file(&commit_path).unwrap();

        let mut foreign = base;
        foreign.segment_id = Uuid::from_u128(0xF0);
        foreign.base_offset = 3;
        foreign.lineage = split(1 << 63);
        let foreign_path = directory.path().join(format!("{}.active", segment_stem(3)));
        std::fs::write(
            &foreign_path,
            crate::codec::encode_header(&crate::codec::SegmentHeader::new(foreign, config()))
                .unwrap(),
        )
        .unwrap();

        SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("a mixed-lineage directory must refuse to open");
        assert!(
            !commit_path.exists(),
            "the refusal must not have written a durable boundary into the foreign artifact;              a command that fails must not mutate what it failed on"
        );
    }

    /// The filename is an anchor: a header-only active under any other name
    /// is not a successor a roll could have created, whatever its offsets
    /// say.
    #[test]
    fn an_empty_active_under_a_foreign_name_is_not_promoted() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), false);
        let mut stray = descriptor();
        stray.segment_id = Uuid::from_u128(0xF2);
        stray.base_offset = 3;
        let stray_path = directory.path().join("zzz.active");
        drop(ActiveSegment::create_in(&Env::real(), &stray_path, stray, config()).unwrap());
        std::fs::remove_file(directory.path().join("zzz.commit")).unwrap();

        let refused = SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("a stray active must keep the directory refused");
        assert!(
            !matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "a stray active is not the roll window and must not be consumed as if it were"
        );
        assert!(
            !directory.path().join("zzz.commit").exists(),
            "no boundary may be invented for a file the roll never wrote"
        );
    }

    /// A complete header at a version this binary does not speak is a file
    /// from a NEWER build, not a torn write — deleting it would destroy the
    /// successor's work during a downgrade. The compatibility refusal must
    /// survive the repair path.
    #[test]
    fn a_newer_format_successor_is_refused_not_deleted() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), false);
        let successor_path = directory.path().join(format!("{}.active", segment_stem(3)));
        let mut future = crate::codec::SegmentHeader::new(descriptor(), config());
        future.version += 1;
        future.descriptor.base_offset = 3;
        std::fs::write(
            &successor_path,
            crate::codec::encode_header(&future).unwrap(),
        )
        .unwrap();

        let refused = SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("a newer-format successor must refuse this binary");
        assert!(
            matches!(refused, LogError::UnsupportedVersion(_)),
            "the refusal must be the compatibility error, not a quarantine and never a              deletion: {refused}"
        );
        assert!(
            successor_path.exists(),
            "an older binary must not delete a newer build's successor"
        );
    }

    /// A real roll over producer state writes the frontier BEFORE the
    /// successor's file, so a boundary-less successor with no sidecar over
    /// a predecessor whose records carry producer state cannot be the roll
    /// window — and repairing it would open the tail with an empty
    /// inherited frontier, rejecting a continuing producer or letting a
    /// stale epoch past fencing.
    #[test]
    fn a_successor_without_the_frontier_its_predecessor_requires_stays_quarantined() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), false);
        let successor_path = directory.path().join(format!("{}.active", segment_stem(3)));
        let mut successor_descriptor = descriptor();
        successor_descriptor.segment_id = Uuid::from_u128(0xC0FFED);
        successor_descriptor.base_offset = 3;
        drop(
            ActiveSegment::create_in(
                &Env::real(),
                &successor_path,
                successor_descriptor,
                config(),
            )
            .unwrap(),
        );
        let commit_path = directory.path().join(format!("{}.commit", segment_stem(3)));
        std::fs::remove_file(&commit_path).unwrap();

        SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("a successor missing the frontier its predecessor requires must refuse");
        assert!(
            !commit_path.exists(),
            "no boundary may be written for a tail whose inherited frontier would be wrong"
        );
    }

    /// A COMPLETE file under an unknown magic is a future format, not a
    /// torn write — v2 itself arrived as a new magic older binaries read as
    /// Corrupt. A downgrade must quarantine it, never delete it.
    #[test]
    fn a_future_magic_successor_is_preserved_not_deleted() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), false);
        let future_path = directory.path().join(format!("{}.active", segment_stem(3)));
        std::fs::write(&future_path, b"VTOPSEG9 a complete file from a newer build").unwrap();

        let refused = SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("an unknown-magic successor must refuse this binary");
        assert!(
            !matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "the future file must not have been classified as torn and deleted"
        );
        assert!(
            future_path.exists(),
            "a downgrade must quarantine a newer build's format, never delete it"
        );
    }

    /// A torn successor next to an UNDECODABLE sidecar is two corruptions,
    /// not one window: the discard must not destroy the evidence beside it.
    #[test]
    fn a_torn_successor_beside_a_corrupt_sidecar_stays_quarantined() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), false);
        let torn_path = directory.path().join(format!("{}.active", segment_stem(3)));
        // The same genuine-prefix fixture as the discard test (#410): what
        // keeps this pair quarantined must be the sidecar beside it, not an
        // artifact of the torn file failing classification on its own.
        let torn = {
            let mut successor = descriptor();
            successor.segment_id = Uuid::from_u128(0xF4);
            successor.base_offset = 3;
            crate::codec::encode_header(&crate::codec::SegmentHeader::new(successor, config()))
                .unwrap()[..40]
                .to_vec()
        };
        std::fs::write(&torn_path, torn).unwrap();
        let sidecar_path = directory
            .path()
            .join(format!("{}.producers", segment_stem(3)));
        std::fs::write(&sidecar_path, b"not a snapshot").unwrap();

        let refused = SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err("two corruptions must keep the range quarantined");
        assert!(
            !matches!(refused, LogError::TailSealedWithoutSuccessor { .. }),
            "the pair must not have been consumed as if it were the roll window"
        );
        assert!(
            torn_path.exists() && sidecar_path.exists(),
            "neither file may be deleted while the layout is unexplained"
        );
    }

    /// The repair's guard: a successor holding RECORDS with no boundary
    /// cannot prove what was durable, and must stay refused.
    #[test]
    fn a_successor_with_records_and_no_commit_boundary_stays_quarantined() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), false);
        let successor_path = directory.path().join(format!("{}.active", segment_stem(3)));
        let mut successor_descriptor = descriptor();
        successor_descriptor.segment_id = Uuid::from_u128(0xC0FFEF);
        successor_descriptor.base_offset = 3;
        let mut successor = ActiveSegment::create_in(
            &Env::real(),
            &successor_path,
            successor_descriptor,
            config(),
        )
        .unwrap();
        successor
            .append_group(
                &[LogRecord {
                    sequence: 0,
                    ..record(Uuid::from_u128(78), 0)
                }],
                Durability::Fsync,
            )
            .unwrap();
        drop(successor);
        std::fs::remove_file(directory.path().join(format!("{}.commit", segment_stem(3)))).unwrap();

        SegmentSet::open_in(&Env::real(), directory.path())
            .map(|_| ())
            .expect_err(
                "a tail with records and no commit boundary cannot prove what was durable;                  repairing it would invent a boundary",
            );
    }

    /// The review's P2: a resume must validate BEFORE it adopts, so a failed
    /// command leaves the directory byte-for-byte as it found it.
    #[test]
    fn an_invalid_stranded_reconfigure_mutates_nothing() {
        let directory = tempdir().unwrap();
        strand_after_seal(directory.path(), false);

        let invalid = RollThresholds {
            // A group bound one framed record cannot fit — refused by
            // validation under every format.
            max_record_bytes: Some(256),
            max_group_bytes: Some(10),
            ..RollThresholds::default()
        };
        SegmentSet::adopt_for_reconfigure(
            &Env::real(),
            directory.path(),
            invalid,
            Uuid::from_u128(0xBEEF),
        )
        .map(|_| ())
        .expect_err("invalid thresholds must be refused before anything is written");
        assert!(
            !directory
                .path()
                .join(format!("{}.active", segment_stem(3)))
                .exists(),
            "a refused resume must not have minted a tail; the failed command changed the              directory it reported failing on"
        );

        let set = SegmentSet::adopt_for_reconfigure(
            &Env::real(),
            directory.path(),
            RollThresholds {
                max_segment_bytes: Some(4096),
                max_group_bytes: Some(1024),
                ..RollThresholds::default()
            },
            Uuid::from_u128(0xBEF0),
        )
        .expect("valid thresholds adopt the stranded range");
        assert_eq!(set.next_offset(), 3);
    }

    /// An override that changes nothing is a no-op — rolling for it would
    /// seal a segment purely to restate its own limits — and an EMPTY
    /// override is the same case, not an error.
    #[test]
    fn an_unchanged_reconfigure_is_a_no_op() {
        let directory = tempdir().unwrap();
        let producer = Uuid::from_u128(73);
        let mut set =
            SegmentSet::create_in(&Env::real(), directory.path(), descriptor(), config()).unwrap();
        set.append_group(
            &[record(producer, 0)],
            Durability::Fsync,
            Uuid::from_u128(1),
        )
        .unwrap();
        let sealed_before = set.sealed().len();

        let restated = set
            .reconfigure(
                RollThresholds {
                    max_segment_bytes: Some(config().max_segment_bytes),
                    ..RollThresholds::default()
                },
                Uuid::from_u128(2),
            )
            .unwrap();
        let empty = set
            .reconfigure(RollThresholds::default(), Uuid::from_u128(3))
            .unwrap();

        assert_eq!(restated, ReconfigureOutcome::Unchanged);
        assert_eq!(empty, ReconfigureOutcome::Unchanged);
        assert_eq!(
            set.sealed().len(),
            sealed_before,
            "restating the current limits must not cost a sealed segment"
        );
    }
}

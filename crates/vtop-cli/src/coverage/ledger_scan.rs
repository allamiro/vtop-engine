//! Reading the ledger for the audit without keeping it (#736).
//!
//! A ledger row is about 5 KB in memory, and the audit used to hold every one
//! of them, twice, while it judged them. What it judges is small: which source
//! unit a row belongs to, the range, the state, when the row was created, and
//! what tells one content generation of a file from the next. [`LedgerScan`]
//! takes the rows one at a time and keeps that, about 110 bytes a row, plus
//! each source unit's name once.
//!
//! The verdict does not change with it. A unit's generations, its holes and
//! its unproven stretches depend on that unit's own rows and on their order.
//! One fact is shared across Kafka partitions: which topic id their topic and
//! group read last ([`topics_read_last`]). The rows are sorted by unit first
//! and by creation second, and [`audit_unit`] judges one unit after the other.
//!
//! A path and inode from which a range failed can be two files that had one
//! inode number: it was read from byte 0 more than once, its rows name two times
//! at which the file was made, or a failed and a committed row that end at one
//! byte have different digests. To tell them apart takes the hashes the rows
//! record, about 150 bytes a row, so they are kept for the rows of such files
//! only ([`LedgerScan::files_to_tell_apart`]).

use std::collections::{HashMap, HashSet};

use super::*;
use crate::same_bytes::{is_closed_without_proof, Evidence};

mod readings;

/// 128 bits of the BLAKE3 hash of `text`: stands for a batch id, an object
/// key or a fingerprint where only equality is asked. Two different texts
/// with one hash would hide a row from the audit; at 128 bits that takes in
/// the order of 2^64 texts, and 64 bits would not be enough for a rule that
/// drops evidence.
pub(crate) fn hash128(text: &str) -> u128 {
    let hash = blake3::hash(text.as_bytes());
    let mut half = [0; 16];
    half.copy_from_slice(&hash.as_bytes()[..16]);
    u128::from_le_bytes(half)
}

/// When a row was created, as seconds and nanoseconds. A text that does not
/// parse sorts before every instant, as `Option::None` does.
fn created_at(record: &BatchRecord) -> (i64, u32) {
    chrono::DateTime::parse_from_rfc3339(&record.created_at).map_or((i64::MIN, 0), |at| {
        (at.timestamp(), at.timestamp_subsec_nanos())
    })
}

/// A row's place in creation order: rows created together keep the order they
/// were read in.
type Order = ((i64, u32), u64);

/// The range one row read, in the unit it read it from.
struct RowRange {
    /// The first 128 bits of its content fingerprint's hash, and the length
    /// that fingerprint covers; 0 and 0 when it has none (`has_content`).
    /// For Kafka the hash of the topic id, and 0.
    content: u128,
    /// 32 bits of the hash of the digest of every byte below the end; 0 when it
    /// has none. Two that differ are of two contents.
    digest: u32,
    content_len: u32,
    seconds: i64,
    read_order: u64,
    start: u64,
    end: u64,
    /// The size the read saw the file at. 0 when it recorded none: neither
    /// says anything about a generation ([`Generation::is_not_of`]).
    observed: u64,
    nanos: u32,
    unit: u32,
    /// Where the row's batch id is in [`RowRanges::names`]. Unused for a
    /// committed row: no report names one.
    name: u32,
    state: BatchState,
    has_content: bool,
    /// The range lay below the file's committed position when it was read
    /// ([`BatchRecord::resume`]). Not known of a row from a prune digest.
    below_position: bool,
    /// The engine closed the row without proof that the range is archived.
    not_proven: bool,
}

impl RowRange {
    fn order(&self) -> Order {
        ((self.seconds, self.nanos), self.read_order)
    }
}

/// A stretch of a unit that a rotation window cannot place
/// ([`rotation_unproven`]).
struct Stretch {
    unit: u32,
    order: Order,
    start: u64,
    end: u64,
}

/// The rows of one generation, and the stretches of it that are unproven.
type GenerationRows = (Vec<Row>, Vec<(u64, u64)>);

/// What is known of one content generation of a file or spool.
#[derive(Default)]
struct Generation {
    number: u32,
    /// The highest end read in it.
    read_to: u64,
    /// Every fingerprint its rows took (its [`hash128`]), by the length it
    /// covers (#578). A file under one page fingerprints all of itself, so
    /// one file shows several lengths as it grows; only fingerprints of the
    /// SAME length can be compared, so each length is kept. At most one per
    /// length up to `ContentFingerprint::MAX_LEN`, whatever the number of
    /// rows.
    content: BTreeMap<u32, u128>,
}

impl Generation {
    /// Whether `row` read other content than this generation (see
    /// [`Unit::File`]), given the reads of the same path and inode before it: a
    /// file seen smaller than this generation has already been read, or starting
    /// with other bytes than an earlier read of the same length saw, is new
    /// content. A row without a fingerprint (written before #578) cannot
    /// show the second, nor a spool row of then the first: it stays in the
    /// generation it is in.
    fn is_not_of(&self, row: &RowRange) -> bool {
        let shrank = row.observed > 0 && row.observed < self.read_to;
        let replaced = row.has_content
            && self
                .content
                .get(&row.content_len)
                .is_some_and(|content| *content != row.content);
        shrank || replaced
    }

    fn take(&mut self, row: &RowRange) {
        self.read_to = self.read_to.max(row.end);
        if row.has_content {
            self.content.insert(row.content_len, row.content);
        }
    }

    /// The generation of a read: this one, or the next.
    fn place(&mut self, row: &RowRange) -> u32 {
        if self.is_not_of(row) {
            *self = Self {
                number: self.number + 1,
                ..Self::default()
            };
        }
        self.take(row);
        self.number
    }
}

/// The incarnations of a Kafka topic a partition's rows were read from, in the
/// order of their first rows.
#[derive(Default)]
struct Incarnations {
    /// The [`hash128`] of each one's topic id.
    ids: Vec<u128>,
    current: usize,
}

impl Incarnations {
    /// The incarnation of a row, given the rows created before it. A row
    /// without an id (written before ids were recorded, or while the broker
    /// did not give one) counts to the one read then.
    fn place(&mut self, row: &RowRange) -> u32 {
        if row.has_content {
            self.current = match self.ids.iter().position(|id| *id == row.content) {
                Some(known) => known,
                None => {
                    self.ids.push(row.content);
                    self.ids.len() - 1
                }
            };
        }
        index(self.current)
    }
}

/// The id of the topic a row was read from, if it records one.
fn topic_id(record: &BatchRecord) -> Option<&str> {
    match &record.progress_end {
        ProgressMarker::Kafka { topic_id, .. } => topic_id.as_deref(),
        _ => None,
    }
}

/// For each topic and consumer group, the [`hash128`] of the id the topic has
/// now, as far as the rows tell: the one the engine began to read last. A topic
/// id belongs to every partition of the topic, and the new topic can have fewer
/// of them, or some that are still empty, so the rows of all partitions are
/// looked at together. `ranges` are sorted by unit and then by creation.
///
/// It is not the id of the row created last. A row is created when its batch is
/// sealed, and one of the old topic can be sealed after the first of the new.
///
/// An id begins with its first row. It begins again when brokers that lag have
/// named another id meanwhile: the engine then reads the topic from its
/// beginning, so a row starts below what its partition has committed under that
/// id. A batch sealed late does not, for it goes on from there. A row without
/// an id does not say which topic exists, and is left out.
///
/// What the rows cannot tell, and the wrong topic is taken for the last one:
///
/// - A batch sealed late is the first row of its id in any partition. Its topic
///   is taken for the newer one.
/// - A batch sealed late holds a failed range that was read again, below one of
///   the same topic that was archived and has been committed since. It looks
///   like a new beginning of its topic.
/// - An id came back after another one, and no partition has a row under it that
///   starts below what is committed under it: nothing was, or the log now begins
///   above that. The other topic stays the last one.
///
/// A failed range of the topic that exists is then a hole although it will be
/// read again, and one of the topic that is gone is pending.
fn topics_read_last<'u>(
    units: &'u [(Unit, u32)],
    ranges: &[RowRange],
) -> HashMap<(&'u str, &'u str), u128> {
    // Per id: its first row, and the last one it began again with.
    type Began = (Order, Option<Order>);
    let mut topics: HashMap<(&str, &str), HashMap<u128, Began>> = HashMap::new();
    // How far the partition at hand is committed under each id.
    let mut committed: HashMap<u128, u64> = HashMap::new();
    let mut partition = None;
    for row in ranges.iter().filter(|row| row.has_content) {
        let Unit::Kafka {
            topic,
            consumer_group,
            ..
        } = &units[row.unit as usize].0
        else {
            continue;
        };
        if partition.replace(row.unit) != Some(row.unit) {
            committed.clear();
        }
        let through = committed.entry(row.content).or_default();
        let again = (row.start < *through).then(|| row.order());
        if row.state == BatchState::SourceCommitted {
            *through = (*through).max(row.end);
        }
        let ids = topics
            .entry((topic.as_str(), consumer_group.as_str()))
            .or_default();
        let (first, last) = ids.entry(row.content).or_insert((row.order(), None));
        *first = (*first).min(row.order());
        *last = (*last).max(again);
    }
    let read_last = |ids: HashMap<u128, Began>| {
        let ids = ids.into_iter();
        ids.max_by_key(|(_, (first, again))| again.unwrap_or(*first))
            .map(|(id, _)| id)
    };
    topics
        .into_iter()
        .filter_map(|(topic, ids)| Some((topic, read_last(ids)?)))
        .collect()
}

/// Judge each incarnation of a recreated topic's partition by itself, and
/// where it begins: the offsets of a new topic begin at 0, and a release that
/// did not start it there went on where it stood in the old one.
///
/// Only the topic read last (`current`) can still be read. It can have no
/// rows for this partition, in which case `current` is None. A failed range of
/// any other waits for nothing: it is judged as the engine's next start
/// retires it, also where nothing of that topic was archived.
fn audit_incarnations(
    unit: &Unit,
    found: BTreeMap<u32, GenerationRows>,
    current: Option<u32>,
    topic_id: impl Fn(u32) -> Option<String>,
) -> Vec<UnitReport> {
    let mut reports: Vec<UnitReport> = Vec::new();
    for (number, (mut rows, _)) in found {
        let begins = rows.iter().map(|row| row.start).min().unwrap_or(0);
        let unit = unit.clone().of_topic_id(topic_id(number));
        if Some(number) != current {
            for row in rows.iter_mut().filter(|row| handed_back(row.state)) {
                row.state = BatchState::Superseded;
            }
        }
        let Some(mut report) = audit_unit(unit, rows, &[]) else {
            continue;
        };
        if number > 0 && begins > 0 {
            let start = Hole {
                start: 0,
                end: begins,
                failed_batches: Vec::new(),
                reason: None,
            };
            if reports.iter().any(|old| old.committed_through == begins) {
                report.recreated_hole = Some(start);
            } else {
                report.unproven.push(start);
            }
        }
        reports.push(report);
    }
    reports
}

/// What a unit's rows are, as flags: a range of it was handed back.
const HANDED_BACK: u8 = 1;
/// One of its rows begins at byte 0.
const FROM_THE_START: u8 = 2;
/// More than one does.
const FROM_THE_START_AGAIN: u8 = 4;
/// A range of it was closed without proof that it is archived.
const NOT_PROVEN: u8 = 8;
/// Its files were made at more than one time.
const MADE_AGAIN: u8 = 16;

/// What the rows of a unit say of it together.
#[derive(Clone, Copy, Default)]
struct About {
    flags: u8,
    /// When its file was made, as a hash; 0 when no row says so.
    born: u64,
}

impl About {
    fn of(record: &BatchRecord, start: u64) -> Self {
        let marker = &record.progress_end;
        let mut flags = if start == 0 { FROM_THE_START } else { 0 };
        if handed_back(record.state) {
            flags |= HANDED_BACK;
            if is_closed_without_proof(record) {
                flags |= NOT_PROVEN;
            }
        }
        // Half of the hash is enough: with a wrong one the rows are compared as
        // if they did not say when their files were made.
        let half = |at: &str| (hash128(at) as u64).max(1);
        let born = marker.born().map_or(0, half);
        Self { flags, born }
    }

    /// Of a unit with the rows of both.
    fn and(self, other: Self) -> Self {
        let mut flags = self.flags | other.flags;
        if self.flags & other.flags & FROM_THE_START != 0 {
            flags |= FROM_THE_START_AGAIN;
        }
        if self.born != 0 && other.born != 0 && self.born != other.born {
            flags |= MADE_AGAIN;
        }
        let born = if self.born == 0 {
            other.born
        } else {
            self.born
        };
        Self { flags, born }
    }

    /// Whether rows of another file may lie over a failed range of `unit`.
    fn is_to_tell_apart(self, unit: &Unit) -> bool {
        const OF_OTHERS: u8 = FROM_THE_START_AGAIN | MADE_AGAIN | NOT_PROVEN;
        let may_be_others = self.flags & HANDED_BACK != 0 && self.flags & OF_OTHERS != 0;
        unit.contiguous() && unit.judgeable() && may_be_others
    }

    /// Whether rows of what `unit` held before may lie over a range that it was read
    /// on above, also if none failed. `rows` are all of it.
    fn is_to_look_for_gaps(self, unit: &Unit, rows: &[RowRange]) -> bool {
        let is_read_on = rows.first().is_some_and(|row| row.start > 0);
        let is_read_again = self.flags & (FROM_THE_START_AGAIN | MADE_AGAIN) != 0
            || is_read_on && self.flags & FROM_THE_START != 0;
        unit.contiguous() && unit.judgeable() && is_read_again
    }

    /// Whether that is so if the first row of `unit` begins above byte 0. The
    /// one that begins at byte 0 can then be of another file. A file has such
    /// rows if it was renamed to the path, and is read on from where it was
    /// archived under its old name, or if its first rows were pruned and their
    /// digest is gone.
    fn is_to_tell_apart_after_others(self, unit: &Unit) -> bool {
        const BOTH: u8 = HANDED_BACK | FROM_THE_START;
        unit.contiguous() && unit.judgeable() && self.flags & BOTH == BOTH
    }
}

/// Those of `files` that have a row of `scans` that begins above byte 0 and is
/// no newer than one that begins at byte 0.
fn read_from_the_start_later<'u>(
    scans: &[&RowRanges],
    files: HashSet<&'u Unit>,
) -> impl Iterator<Item = &'u Unit> {
    type At = Option<(i64, u32)>;
    // The first row above byte 0, and the last one at byte 0.
    let mut rows_of: HashMap<&Unit, (At, At)> =
        files.into_iter().map(|file| (file, (None, None))).collect();
    for scan in scans {
        let mut units: Vec<_> = scan.units.iter().collect();
        units.sort_unstable_by_key(|(_, number)| **number);
        for row in &scan.ranges {
            let Some((above, at_0)) = rows_of.get_mut(units[row.unit as usize].0) else {
                continue;
            };
            let created = (row.seconds, row.nanos);
            if row.start == 0 {
                *at_0 = (*at_0).max(Some(created));
            } else {
                *above = Some(above.map_or(created, |first| first.min(created)));
            }
        }
    }
    let is_later = |(above, at_0): (At, At)| above.is_some_and(|first| at_0 >= Some(first));
    let found = rows_of.into_iter().filter(move |(_, rows)| is_later(*rows));
    found.map(|(file, _)| file)
}

/// The files of `scans` from which a range failed that ends where a row with
/// another digest does: every byte below the end is in it, so one of the two read
/// other bytes.
fn read_otherwise<'u>(scans: &[&'u RowRanges]) -> HashSet<&'u Unit> {
    let mut failed: HashMap<(&Unit, u64), u32> = HashMap::new();
    let mut found = HashSet::new();
    for is_failed in [true, false] {
        for scan in scans {
            let mut units: Vec<_> = scan.units.iter().collect();
            units.sort_unstable_by_key(|(_, number)| **number);
            let rows = scan.ranges.iter().filter(|row| row.digest != 0);
            for row in rows.filter(|row| handed_back(row.state) == is_failed) {
                let (unit, _) = units[row.unit as usize];
                if !unit.judgeable() {
                    continue;
                }
                let end = (unit, row.end);
                let known = if is_failed {
                    Some(*failed.entry(end).or_insert(row.digest))
                } else {
                    failed.get(&end).copied()
                };
                if known.is_some_and(|digest| digest != row.digest) {
                    found.insert(unit);
                }
            }
        }
    }
    found
}

/// The rows as the verdict needs them.
#[derive(Default)]
struct RowRanges {
    /// Every unit a row names, at generation 0, with its number.
    units: HashMap<Unit, u32>,
    /// What is known of each unit, by its number.
    about: Vec<About>,
    /// The files whose rows keep their evidence; `None` for all of them.
    keep: Option<HashSet<Unit>>,
    /// What the rows record of the bytes they read, by [`RowRange::read_order`].
    evidence: HashMap<u64, Evidence>,
    ranges: Vec<RowRange>,
    stretches: Vec<Stretch>,
    /// The batch ids of the rows a report may name: all but the committed.
    names: Vec<String>,
    /// The Kafka topic ids the rows name, by their [`hash128`].
    topic_ids: HashMap<u128, String>,
    read: u64,
}

fn index(len: usize) -> u32 {
    u32::try_from(len).expect("2^32 source units or uncommitted rows do not fit in memory")
}

impl RowRanges {
    fn unit(&mut self, unit: Unit) -> u32 {
        let next = index(self.units.len());
        let number = *self.units.entry(unit).or_insert(next);
        if number == next {
            self.about.push(About::default());
        }
        number
    }

    fn push(&mut self, record: &BatchRecord) {
        let created = created_at(record);
        let read_order = self.read;
        self.read += 1;
        let committed = record.state == BatchState::SourceCommitted;
        for (unit, start, end) in unit_ranges(record) {
            if end <= start {
                continue; // an empty read covers nothing
            }
            let (observed, content) = observed(record, &unit);
            let keep = self.keep.as_ref();
            if keep.is_none_or(|files| files.contains(&unit)) {
                let evidence = Evidence::of(record, start, end);
                self.evidence.extend(evidence.map(|of| (read_order, of)));
            }
            let topic_id = topic_id(record).map(|id| {
                let hash = hash128(id);
                self.topic_ids.entry(hash).or_insert_with(|| id.to_owned());
                hash
            });
            let name = if committed {
                0
            } else {
                self.names.push(record.batch_id.clone());
                index(self.names.len() - 1)
            };
            let unit = self.unit(unit);
            let digest = record.progress_end.prefix_digest();
            let about = About::of(record, start);
            let unit_so_far = &mut self.about[unit as usize];
            *unit_so_far = unit_so_far.and(about);
            let row = RowRange {
                content: content
                    .map(|content| hash128(&content.sha256))
                    .or(topic_id)
                    .unwrap_or(0),
                digest: digest.map_or(0, |of| (hash128(&of.sha256) as u32).max(1)),
                content_len: content
                    .map_or(0, |content| u32::try_from(content.len).unwrap_or(u32::MAX)),
                seconds: created.0,
                read_order,
                start,
                end,
                observed: observed.unwrap_or(0),
                nanos: created.1,
                unit,
                name,
                state: record.state,
                has_content: content.is_some() || topic_id.is_some(),
                below_position: record.resume.is_some(),
                not_proven: about.flags & NOT_PROVEN != 0,
            };
            self.ranges.push(row);
        }
        if committed {
            for (unit, start, end) in rotation_unproven(record) {
                if end > start {
                    let unit = self.unit(unit);
                    self.stretches.push(Stretch {
                        unit,
                        order: (created, read_order),
                        start,
                        end,
                    });
                }
            }
        }
    }

    /// The verdict on every unit, in [`Unit`]'s order.
    fn judge(self) -> Vec<UnitReport> {
        self.judge_with(leave_undecided)
    }

    /// The same, with `no_row` told of the ranges that no row is of, and of the report
    /// of the content they are in, if it has one.
    fn judge_with(
        self,
        mut no_row: impl FnMut(Option<&mut UnitReport>, &[(u64, u64)]),
    ) -> Vec<UnitReport> {
        let otherwise: HashSet<Unit> = read_otherwise(&[&self]).into_iter().cloned().collect();
        let Self {
            units,
            about,
            keep,
            evidence,
            mut ranges,
            mut stretches,
            mut names,
            topic_ids,
            ..
        } = self;
        let mut units: Vec<(Unit, u32)> = units.into_iter().collect();
        units.sort_unstable();
        // Number the units in their order, so that sorting by the number
        // sorts by the unit.
        let mut place = vec![0; units.len()];
        for (at, (_, number)) in units.iter().enumerate() {
            place[*number as usize] = index(at);
        }
        for range in &mut ranges {
            range.unit = place[range.unit as usize];
        }
        for stretch in &mut stretches {
            stretch.unit = place[stretch.unit as usize];
        }
        // A file's generations are found by walking its rows in the order
        // they were read. One row has one range, so no two compare equal; it
        // can have two stretches, in two units.
        ranges.sort_unstable_by_key(|range| (range.unit, range.order()));
        stretches.sort_unstable_by_key(|stretch| (stretch.unit, stretch.order));

        let read_last = topics_read_last(&units, &ranges);
        let mut rest = &ranges[..];
        let mut stretches = stretches.into_iter().peekable();
        let mut reports = Vec::new();
        for (at, (unit, number)) in units.iter().enumerate() {
            let at = index(at);
            let (rows, others) = rest.split_at(rest.partition_point(|row| row.unit == at));
            rest = others;
            let about = about[*number as usize];
            let maybe_others = about.is_to_tell_apart(unit)
                || rows.first().is_some_and(|row| row.start > 0)
                    && about.is_to_tell_apart_after_others(unit);
            let apart = (maybe_others || otherwise.contains(unit)).then(|| {
                // Not kept of a file that became one of these between two scans.
                let is_kept = keep.as_ref().is_none_or(|files| files.contains(unit));
                readings::tell_apart(rows, is_kept.then_some(&evidence))
            });
            // By generation: what is undecided of it.
            let mut undecided: BTreeMap<u32, Vec<Row>> = BTreeMap::new();
            for range in apart.iter().flat_map(|apart| &apart.undecided) {
                let row = &rows[range.row];
                undecided.entry(range.generation).or_default().push(Row {
                    batch_id: names[row.name as usize].clone(),
                    state: row.state,
                    start: range.start,
                    end: range.end,
                    reason: None,
                });
            }
            // By row, and then by generation: what the file was read on above.
            let mut passed_over: HashMap<usize, Vec<(u64, u64)>> = HashMap::new();
            if about.is_to_look_for_gaps(unit, rows) {
                for (row, start, end) in readings::passed_over(rows) {
                    passed_over.entry(row).or_default().push((start, end));
                }
            }
            let mut without_a_row: BTreeMap<u32, Vec<(u64, u64)>> = BTreeMap::new();
            let archived = apart.iter().flat_map(|apart| &apart.in_another_content);
            let archived: HashSet<usize> = archived.copied().collect();
            let written_again = apart.iter().flat_map(|apart| &apart.written_again);
            let written_again: HashMap<usize, HoleReason> = written_again.copied().collect();
            let mut rows = rows.iter().enumerate().peekable();
            let mut generation = Generation::default();
            let mut incarnations = Incarnations::default();
            let mut found: BTreeMap<u32, GenerationRows> = BTreeMap::new();
            // By generation: the failed ranges that rows of another content archived.
            let mut elsewhere: BTreeMap<u32, Vec<Row>> = BTreeMap::new();
            let mut begun = HashSet::new();
            loop {
                // A stretch belongs to the generation its file is in once the
                // window's own range has been placed.
                let stretch = stretches.next_if(|stretch| stretch.unit == at);
                while let Some((nth, row)) = rows.next_if(|(_, row)| {
                    stretch
                        .as_ref()
                        .is_none_or(|stretch| row.order() <= stretch.order)
                }) {
                    let number = if let Some(apart) = &apart {
                        generation.number = apart.generations[nth];
                        generation.number
                    } else if unit.contiguous() {
                        generation.place(row)
                    } else {
                        incarnations.place(row)
                    };
                    if let Some(ranges) = passed_over.remove(&nth) {
                        without_a_row.entry(number).or_default().extend(ranges);
                    }
                    let (rows, unproven) = found.entry(number).or_default();
                    // A later generation is new content from byte 0, so its
                    // start below its first read is not old history:
                    // unproven, as at a rotation (a copytruncated file
                    // resumed at the old offset by a release before #564, or
                    // a same-inode replacement resumed there by one before
                    // #578, looks like this).
                    let is_first = begun.insert(number);
                    if unit.contiguous() && number > 0 && row.start > 0 && is_first {
                        unproven.push((0, row.start));
                    }
                    // Archived, though by a row of another content. So it is no hole,
                    // and it does not hold what other rows of its own content read
                    // there: a longer one that failed as well is still named.
                    if archived.contains(&nth) {
                        elsewhere.entry(number).or_default().push(Row {
                            batch_id: String::new(),
                            state: BatchState::SourceCommitted,
                            start: row.start,
                            end: row.end,
                            reason: None,
                        });
                        continue;
                    }
                    rows.push(Row {
                        batch_id: if row.state == BatchState::SourceCommitted {
                            String::new()
                        } else {
                            std::mem::take(&mut names[row.name as usize])
                        },
                        state: row.state,
                        start: row.start,
                        end: row.end,
                        reason: written_again.get(&nth).copied(),
                    });
                }
                let Some(stretch) = stretch else { break };
                let (_, unproven) = found.entry(generation.number).or_default();
                unproven.push((stretch.start, stretch.end));
            }
            if let Unit::Kafka {
                topic,
                consumer_group,
                ..
            } = unit
            {
                let ids = &incarnations.ids;
                if !ids.is_empty() {
                    let last = read_last[&(topic.as_str(), consumer_group.as_str())];
                    let current = ids.iter().position(|id| *id == last).map(index);
                    if ids.len() > 1 || current.is_none() {
                        reports.extend(audit_incarnations(unit, found, current, |number| {
                            topic_ids.get(&ids[number as usize]).cloned()
                        }));
                        continue;
                    }
                }
            }
            let newest = found.keys().next_back().copied();
            let several = unit.contiguous() && found.len() > 1;
            for (number, (rows, unproven)) in found {
                let unit = unit.clone().at_generation(number);
                let mut report = if several {
                    audit_content(unit, rows, &unproven, Some(number) != newest)
                } else {
                    audit_unit(unit, rows, &unproven)
                };
                if let Some((report, rows)) = report.as_mut().zip(undecided.get(&number)) {
                    let ranges = spans(rows.iter());
                    report.undecided = ranges.iter().map(|span| span.hole(0, u64::MAX)).collect();
                }
                if let Some((report, rows)) = report.as_mut().zip(elsewhere.get(&number)) {
                    let elsewhere = spans(rows.iter());
                    leave_out(&mut report.unexplained_holes, &elsewhere);
                    leave_out(&mut report.unproven, &elsewhere);
                }
                if let Some(ranges) = without_a_row.get(&number) {
                    no_row(report.as_mut(), ranges);
                }
                if let Some(report) = report.as_mut() {
                    let elsewhere = elsewhere.get(&number).into_iter().flatten();
                    let elsewhere = elsewhere.map(|row| row.start).min();
                    report.not_judged_below = report.first_byte_known(elsewhere);
                }
                // Of a topic with one id, named where a range of it failed.
                if let Some(report) = report.as_mut().filter(|r| !r.failed_holes.is_empty()) {
                    if let Some(id) = incarnations.ids.first() {
                        let id = topic_ids.get(id).cloned();
                        report.unit = report.unit.clone().of_topic_id(id);
                    }
                }
                reports.extend(report);
            }
        }
        reports
    }
}

/// Add `ranges`, of which the ledger has no row, to what is undecided in `report`, but
/// for the parts that a line of it names already which fails the audit as well. Nothing
/// is taken out of `report`, so this rule makes no audit pass. A window that spans two
/// files may have read such a range, in the ledger of a release that let one: that is
/// not told apart.
///
/// Without a report nothing is said. Nothing of that content is committed then, and none
/// of its rows is lost: they wait to be read again, or are archived with another
/// content. That says nothing of a range between them. It can be lost, and it is named
/// once something above it is committed.
fn leave_undecided(report: Option<&mut UnitReport>, ranges: &[(u64, u64)]) {
    let Some(report) = report else { return };
    let said = report.failed_holes.iter().chain(&report.unexplained_holes);
    let said = said.chain(&report.undecided);
    let said: Vec<(u64, u64)> = said.map(|hole| (hole.start, hole.end)).collect();
    for range in ranges {
        let left = readings::without(*range, said.clone()).into_iter();
        report.undecided.extend(left.map(|(start, end)| Hole {
            start,
            end,
            failed_batches: Vec::new(),
            reason: Some(HoleReason::NoRow),
        }));
    }
    report.undecided.sort_by_key(|hole| hole.start);
}

/// Take what `archived` holds out of `holes`.
fn leave_out(holes: &mut Vec<Hole>, archived: &[Span]) {
    let left = |hole: Hole| {
        let pieces = uncovered(hole.start, hole.end, archived).into_iter();
        pieces.map(move |(start, end)| Hole {
            start,
            end,
            ..hole.clone()
        })
    };
    *holes = std::mem::take(holes).into_iter().flat_map(left).collect();
}

/// Audit a set of ledger rows. A `batch_id` that appears twice (a digested row
/// whose deletion did not happen) is counted once, first occurrence wins.
pub fn audit(records: impl IntoIterator<Item = BatchRecord>) -> Vec<UnitReport> {
    audit_with(records, leave_undecided)
}

/// The same, by [`RowRanges::judge_with`].
pub(super) fn audit_with(
    records: impl IntoIterator<Item = BatchRecord>,
    no_row: impl FnMut(Option<&mut UnitReport>, &[(u64, u64)]),
) -> Vec<UnitReport> {
    let mut seen = HashSet::new();
    let mut rows = RowRanges::default();
    for record in records {
        if seen.insert(hash128(&record.batch_id)) {
            rows.push(&record);
        }
    }
    rows.judge_with(no_row)
}

/// A handed-back row that recorded an object.
struct Recorded {
    kind: OrphanKind,
    uri: String,
    size_bytes: Option<u64>,
    batch_id: String,
    source_type: SourceType,
    source_name: String,
}

/// The rows as the search for unreferenced objects needs them.
#[derive(Default)]
struct RecordedObjects {
    /// [`hash128`] of each object a live row names.
    named: Vec<u128>,
    handed_back: Vec<Recorded>,
}

impl RecordedObjects {
    fn push(&mut self, record: &BatchRecord) {
        let Some(uri) = record.object_uri.as_deref().filter(|uri| !uri.is_empty()) else {
            return;
        };
        if matches!(
            record.state,
            BatchState::ObjectUploaded
                | BatchState::ManifestUploaded
                | BatchState::Verified
                | BatchState::SourceCommitted
        ) {
            self.named.push(hash128(uri));
        } else if let Some(kind) = OrphanKind::of(record.state) {
            self.handed_back.push(Recorded {
                kind,
                uri: uri.to_owned(),
                size_bytes: record
                    .object_size_bytes
                    .and_then(|size| u64::try_from(size).ok()),
                batch_id: record.batch_id.clone(),
                source_type: record.source_type.clone(),
                source_name: record.source_name.clone(),
            });
        }
    }

    fn unreferenced(self, options: &OrphanOptions) -> OrphanReport {
        // The live rows are most of the ledger and the handed-back ones few,
        // so the lookup is built from the few.
        let recorded: HashSet<u128> = self
            .handed_back
            .iter()
            .map(|row| hash128(&row.uri))
            .collect();
        let named: HashSet<u128> = self
            .named
            .into_iter()
            .filter(|uri| recorded.contains(uri))
            .collect();
        // By key, so a key two attempts recorded is one object and the page
        // is stable between runs.
        let mut found: BTreeMap<&str, (&Recorded, OrphanObject)> = BTreeMap::new();
        for row in &self.handed_back {
            if named.contains(&hash128(&row.uri)) {
                continue;
            }
            let (_, object) = found.entry(&row.uri).or_insert_with(|| {
                (
                    row,
                    OrphanObject {
                        uri: row.uri.clone(),
                        kind: row.kind,
                        size_bytes: None,
                        batch_ids: Vec::new(),
                    },
                )
            });
            object.kind = object.kind.min(row.kind);
            object.size_bytes = object.size_bytes.or(row.size_bytes);
            if !object.batch_ids.contains(&row.batch_id) {
                object.batch_ids.push(row.batch_id.clone());
            }
        }
        let mut sources: BTreeMap<(&'static str, &str), OrphanSource> = BTreeMap::new();
        let mut report = OrphanReport::default();
        let mut last_listed: Option<String> = None;
        for (uri, (row, mut object)) in found {
            object.batch_ids.sort();
            let source = sources
                .entry((row.source_type.as_str(), row.source_name.as_str()))
                .or_insert_with(|| OrphanSource {
                    source_type: row.source_type.clone(),
                    source_name: row.source_name.clone(),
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
                // Keys remain after the page: the cursor is the last one
                // listed, or the one this run was given when it listed none.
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
}

/// Find the objects a FAILED, REPLAY_REQUIRED or SUPERSEDED row recorded that
/// no row of a live state names. The rows that name an object are
/// OBJECT_UPLOADED, MANIFEST_UPLOADED, VERIFIED and SOURCE_COMMITTED: a replay
/// that reused the object is one of them, and so is a batch still on its way
/// to a commit, so neither is reported (an operator may act on a report). From
/// the ledger and the digests alone: no store request.
pub fn orphans(records: &[BatchRecord], options: &OrphanOptions) -> OrphanReport {
    let mut objects = RecordedObjects::default();
    for record in records {
        objects.push(record);
    }
    objects.unreferenced(options)
}

/// The ledger and the prune digests as the audit needs them, read a row at a
/// time: every ledger row first, then the digests.
#[derive(Default)]
pub(super) struct LedgerScan {
    /// [`hash128`] of each ledger row's batch id: of the committed rows, and
    /// of the others.
    committed: Vec<u128>,
    uncommitted: Vec<u128>,
    rows: RowRanges,
    objects: RecordedObjects,
}

impl LedgerScan {
    /// A scan that keeps the hashes of the rows of `files` only.
    pub(super) fn of_files(files: HashSet<Unit>) -> Self {
        Self {
            rows: RowRanges {
                keep: Some(files),
                ..RowRanges::default()
            },
            ..Self::default()
        }
    }

    /// The files whose rows the verdict has to compare by their hashes, over the
    /// ledger rows given so far and `digested`. A row that is in both counts
    /// twice here, which can name a file too many and none too few.
    pub(super) fn files_to_tell_apart(&self, digested: &[BatchRecord]) -> HashSet<Unit> {
        let mut pruned = Self::of_files(HashSet::new()).rows;
        for row in digested {
            pruned.push(row);
        }
        let about = |rows: &RowRanges, unit: &Unit| {
            let number = rows.units.get(unit);
            number.map_or_else(About::default, |number| rows.about[*number as usize])
        };
        let units = || self.rows.units.keys().chain(pruned.units.keys());
        let both = |unit: &Unit| about(&self.rows, unit).and(about(&pruned, unit));
        let of_others = units().filter(|unit| both(unit).is_to_tell_apart(unit));
        let scans = [&self.rows, &pruned];
        let after_others = units().filter(|unit| both(unit).is_to_tell_apart_after_others(unit));
        let after_others = read_from_the_start_later(&scans, after_others.collect());
        let otherwise = read_otherwise(&scans);
        let files = of_others.chain(after_others).chain(otherwise);
        files.cloned().collect()
    }

    pub(super) fn ledger_row(&mut self, record: &BatchRecord) {
        let ids = if record.state == BatchState::SourceCommitted {
            &mut self.committed
        } else {
            &mut self.uncommitted
        };
        ids.push(hash128(&record.batch_id));
        self.rows.push(record);
        self.objects.push(record);
    }

    pub(super) fn ledger_rows(&self) -> usize {
        self.committed.len() + self.uncommitted.len()
    }

    /// The verdict on every unit, the unreferenced objects, and the
    /// [`hash128`] of each committed ledger row's batch id, over the ledger
    /// rows given so far and `digested`. A batch is judged once: by
    /// its ledger row when there is one, else by the first digest row with
    /// its id.
    pub(super) fn finish(
        mut self,
        digested: &[BatchRecord],
        options: &OrphanOptions,
    ) -> (Vec<UnitReport>, OrphanReport, Vec<u128>) {
        // Which digest rows are still in the ledger, asked from the digests'
        // side: without a digest nothing is looked up, and with some the
        // lookup is of their size, not the ledger's.
        let mut judged: HashSet<u128> = HashSet::new();
        if !digested.is_empty() {
            let pruned: HashSet<u128> = digested.iter().map(|row| hash128(&row.batch_id)).collect();
            let ids = self.committed.iter().chain(&self.uncommitted);
            judged.extend(ids.filter(|id| pruned.contains(*id)));
        }
        self.uncommitted = Vec::new();
        for row in digested {
            if judged.insert(hash128(&row.batch_id)) {
                self.rows.push(row);
            }
            self.objects.push(row);
        }
        let orphans = self.objects.unreferenced(options);
        (self.rows.judge(), orphans, self.committed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The point of the module: what is kept of each row. A field added here
    /// is paid for once per file ever archived.
    #[test]
    fn a_row_is_kept_in_112_bytes() {
        let row = std::mem::size_of::<RowRange>();
        let ids_and_uris = 2 * std::mem::size_of::<u128>();
        assert!(row + ids_and_uris <= 112, "{row} + {ids_and_uris} bytes");
    }
}

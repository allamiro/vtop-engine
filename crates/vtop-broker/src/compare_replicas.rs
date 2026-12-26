//! Compare the logs of two replicas of a range, from their directories.
//!
//! Which records does one replica have and the other lack? Neither the
//! offsets nor the epoch histories of two replicas say so: both can agree
//! while the records differ (#1234, #1244). [`compare`] reads both logs record
//! by record and changes nothing in either directory.
//!
//! # What counts as the same record
//!
//! After a fault a producer sends a record again, and it lands at another
//! offset. By offset alone it would look as if one side lacked it. So a record
//! that differs is looked for in all of the other log from the first
//! difference on, and in what it has from before the start of the first one: by
//! producer, epoch and sequence, then by content ([`Found`]). What lies between
//! is the same in both. If a log holds a record twice, and the other has the
//! first of the two, the second still counts as missing there.
//!
//! A v1 log stores a hash of the producer and its epoch, a v2 log stores both.
//! They are compared by that hash.
//!
//! # What it does not claim
//!
//! A record that only one side has is neither lost nor acknowledged for that
//! reason. If a stored mark lies above it, a client may have been told that it
//! is safe. If none does, nothing is known: a stored mark can lag behind what
//! was acknowledged. Offsets that could not be read are never taken for
//! records that are not there.
//!
//! # Memory
//!
//! One record of each log, and [`Options::held_records`] descriptions of
//! records that differ. If there are more, the other log is read again for
//! each further lot. And the producers that the epoch journals name, which are
//! bounded by the size of a journal.

use crate::committed_floor::{has_damaged_frame, read_floor};
use crate::fencing_epochs::{compare_lineages, read_journal, BreakMarker, EpochStart, Lineage};
use crate::kept_dispute::{read_record, sidecar_path, KeptDisputeRecord};
use crate::{
    storage_producer_id, BrokerError, BrokerResult, ProducerEpochJournal, PROMOTION_MARKER_PRODUCER,
};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use uuid::Uuid;
use vtop_log::env::{Env, OpenMode};
use vtop_log::read_only::{BehindTheCommit, LogItem, LogOnDisk, LogReader, Problem, RangeName};
use vtop_log::LogRecord;

/// Problems and unread stretches kept of each side. The rest is counted.
const KEPT: usize = 1_000;

#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Records that differ to list. All are counted.
    pub limit: usize,
    /// List from this offset on.
    pub from_offset: u64,
    /// Records that differ held in memory at a time, some 300 bytes each.
    pub held_records: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            limit: 1_000,
            from_offset: 0,
            held_records: 100_000,
        }
    }
}

/// What a replica has stored of the offset up to which records are
/// acknowledged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mark {
    /// This replica had learned that the range is acknowledged up to there.
    Stored(u64),
    /// It never stored one.
    None,
    /// There is one and it could not be read.
    Unreadable,
}

/// Where the other side has a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Found {
    /// Nowhere in what was read of the other log.
    OnlyHere,
    /// The same record, at this offset.
    AtAnotherOffset(u64),
    /// At this offset there is a record with the same producer, epoch and
    /// sequence, and other content.
    WithOtherContent(u64),
}

impl Found {
    /// The other side does not have this record.
    pub fn is_missing(self) -> bool {
        !matches!(self, Self::AtAnotherOffset(_))
    }
}

/// A record of one side that the other does not have at the same offset. Its
/// key and value are not here, only their lengths.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Difference {
    /// 0 or 1: the directory that has the record.
    pub side: usize,
    pub offset: u64,
    /// The producer and its epoch. For a v1 record they are known only if an
    /// epoch journal of either replica still names them.
    pub producer: Option<(Uuid, u64)>,
    /// The hash of the two that a v1 log stores.
    pub producer_hash: Uuid,
    pub sequence: u64,
    pub timestamp_millis: i64,
    pub key_bytes: usize,
    pub value_bytes: usize,
    /// Written by a leader at the start of its epoch, not by a client.
    pub epoch_marker: bool,
    pub found: Found,
    /// For each side: its stored mark lies above this offset.
    pub below_mark: [bool; 2],
    /// The epoch that the history of this side files the offset under.
    pub filed_epoch: Option<u64>,
}

/// Records of one side that differ, markers apart.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub only_here: u64,
    pub at_another_offset: u64,
    /// Of `at_another_offset`: the other side has it only from before the start
    /// of this log.
    pub only_among_older: u64,
    pub with_other_content: u64,
    /// Of `only_here` and `with_other_content`: below the mark of either side.
    pub missing_below_a_mark: u64,
    /// Markers that leaders wrote at the start of an epoch.
    pub epoch_markers: u64,
}

impl Counts {
    /// Records the other side does not have.
    pub fn missing_there(&self) -> u64 {
        self.only_here + self.with_other_content
    }
}

/// What was found in one directory.
#[derive(Clone, Debug)]
pub struct Side {
    pub directory: PathBuf,
    pub name: RangeName,
    pub segments: usize,
    pub start: u64,
    /// The offset after the last record. Without `end_known` the log may go
    /// on from there.
    pub end: u64,
    pub end_known: bool,
    pub mark: Mark,
    pub history: Vec<EpochStart>,
    /// The mark of a broken history, if it is there.
    pub broken_history: Option<String>,
    pub kept_dispute: Option<KeptDisputeRecord>,
    pub behind_the_commit: Option<BehindTheCommit>,
    pub unfinished_cut: Option<u64>,
    pub unfinished_retention: Option<u64>,
    /// Records of this side at offsets that the other could not be compared
    /// at.
    pub not_compared: u64,
    pub counts: Counts,
    pub not_read: Vec<(u64, Option<u64>)>,
    /// Stretches beyond those in `not_read`.
    pub more_not_read: u64,
    pub problems: Vec<Problem>,
    /// Problems beyond those in `problems`.
    pub more_problems: u64,
    /// Set by a caller that sees that something uses the directory.
    pub in_use: Option<String>,
    /// Set by a caller that could look at the open files of every process.
    pub open_files_seen: bool,
}

impl Side {
    /// Everything was read, and the log is the one a node would open.
    pub fn is_whole(&self) -> bool {
        self.problems.is_empty()
            && self.not_read.is_empty()
            && self.unfinished_cut.is_none()
            && self.in_use.is_none()
            && self.mark != Mark::Unreadable
    }
}

/// What the comparison means for the records from [`Comparison::compared_from`]
/// on. What a side has besides is in [`Comparison::uncompared`], and
/// [`Comparison::keep`] looks at both.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Something could not be read, or was changed while it was read.
    NotAllRead,
    /// One log ends before the other starts: nothing was compared.
    NoOffsetInCommon,
    /// Either directory can go without losing a record.
    Same,
    /// The same where both were compared, and that is not all: one side has
    /// [`Uncompared`] records, or both logs end before a stored mark.
    SameWhereCompared,
    /// Each side has every record of the other, not all at the same offsets.
    SameRecordsOtherOffsets,
    /// This side has every record of the other, and more.
    OneHasMore(usize),
    BothHaveMore,
}

/// What one side has besides the records that both are sure to go on having.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Uncompared {
    /// Records from before the start of the other log.
    pub older: u64,
    /// Records that the other side has too, but only from before the start of
    /// this log, where its retention deletes first.
    pub only_among_older_there: u64,
    /// Whole records behind the last commit.
    pub behind_the_commit: u64,
    /// Retention was deleting the records below this offset. Some can be left.
    pub being_deleted_below: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct Comparison {
    pub sides: [Side; 2],
    /// Where the later of the two logs starts. Below it nothing is compared.
    pub compared_from: u64,
    /// Records that both have at the same offset.
    pub same: u64,
    pub first_difference: Option<u64>,
    /// What the epoch histories say of each other.
    pub histories: Lineage,
    /// By offset, and at the same offset the first side's first.
    pub differences: Vec<Difference>,
    /// Where the list ends, if it does not name all.
    pub list_goes_on_from: Option<u64>,
}

impl Comparison {
    pub fn outcome(&self) -> Outcome {
        if !self.sides.iter().all(Side::is_whole) {
            return Outcome::NotAllRead;
        }
        if self.is_apart() {
            return Outcome::NoOffsetInCommon;
        }
        let missing = |side: usize| self.sides[side].counts.missing_there() > 0;
        match (missing(0), missing(1)) {
            (true, true) => Outcome::BothHaveMore,
            (true, false) => Outcome::OneHasMore(0),
            (false, true) => Outcome::OneHasMore(1),
            (false, false) if self.first_difference.is_some() => Outcome::SameRecordsOtherOffsets,
            (false, false) if self.is_all_there_is() => Outcome::Same,
            (false, false) => Outcome::SameWhereCompared,
        }
    }

    /// The directories to keep: those that can hold something that the other
    /// lacks, and both if nothing certain can be said. None is to be kept if
    /// the outcome is [`Outcome::Same`].
    pub fn keep(&self) -> [bool; 2] {
        let has_more = match self.outcome() {
            Outcome::NotAllRead | Outcome::NoOffsetInCommon | Outcome::BothHaveMore => {
                return [true; 2];
            }
            Outcome::OneHasMore(side) => Some(side),
            Outcome::Same | Outcome::SameWhereCompared | Outcome::SameRecordsOtherOffsets => None,
        };
        if self.acknowledged_in_neither().is_some() {
            return [true; 2];
        }
        [0, 1].map(|side| has_more == Some(side) || self.uncompared(side) != Uncompared::default())
    }

    fn is_all_there_is(&self) -> bool {
        let nothing = Uncompared::default();
        self.uncompared(0) == nothing
            && self.uncompared(1) == nothing
            && self.acknowledged_in_neither().is_none()
    }

    /// The log that starts earlier ends before the other one starts.
    fn is_apart(&self) -> bool {
        let from = self.compared_from;
        self.sides
            .iter()
            .any(|side| side.start < from && side.end <= from)
    }

    /// Offsets `from..to` that lie between two logs that are apart.
    pub fn between(&self) -> Option<(u64, u64)> {
        let [one, two] = &self.sides;
        let end = one.end.min(two.end);
        (self.is_apart() && end < self.compared_from).then_some((end, self.compared_from))
    }

    pub fn uncompared(&self, side: usize) -> Uncompared {
        let this = &self.sides[side];
        let starts_earlier = this.start < self.compared_from;
        Uncompared {
            older: if starts_earlier { this.not_compared } else { 0 },
            only_among_older_there: this.counts.only_among_older,
            behind_the_commit: this.behind_the_commit.map_or(0, |behind| behind.records),
            being_deleted_below: this.unfinished_retention,
        }
    }

    /// The offsets `from..to` that a stored mark says are acknowledged and that
    /// both logs end before.
    pub fn acknowledged_in_neither(&self) -> Option<(u64, u64)> {
        let [one, two] = &self.sides;
        let end = one.end.max(two.end);
        let marks = [&one.mark, &two.mark].into_iter();
        let highest = marks.filter_map(|mark| match mark {
            Mark::Stored(mark) => Some(*mark),
            Mark::None | Mark::Unreadable => None,
        });
        highest
            .max()
            .filter(|mark| *mark > end)
            .map(|mark| (end, mark))
    }
}

/// Why two directories were not compared at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// No segment of a range could be read in this one.
    NoLog {
        directory: PathBuf,
        problems: Vec<Problem>,
    },
    CannotList {
        directory: PathBuf,
        why: String,
    },
    OtherRange(Box<[RangeName; 2]>),
}

/// Compare the logs in two directories. `env` is only read from.
pub fn compare(
    env: &Env,
    directories: [&Path; 2],
    options: Options,
) -> Result<Comparison, Refusal> {
    let env = &env.read_only();
    let [one, two] = directories;
    let logs = [find(env, one)?, find(env, two)?];
    let names = [&logs[0].1, &logs[1].1].map(Clone::clone);
    if !names[0].is_range_of(&names[1]) {
        return Err(Refusal::OtherRange(Box::new(names)));
    }
    let mut producers = HashSet::new();
    let mut sides = [
        side(env, one, &logs[0], &mut producers),
        side(env, two, &logs[1], &mut producers),
    ];
    let logs = logs.map(|(log, _)| log);
    let mut run = Run {
        logs: &logs,
        options,
        pending: [Vec::new(), Vec::new()],
        first_difference: None,
        differences: Vec::new(),
        list_goes_on_from: None,
    };
    let (compared_from, same) = run.walk(&mut sides);
    let Run {
        first_difference,
        mut differences,
        list_goes_on_from,
        ..
    } = run;
    name_producers(&mut differences, &producers);
    let histories = compare_lineages(&sides[0].history, &sides[1].history);
    Ok(Comparison {
        sides,
        compared_from,
        same,
        first_difference,
        histories,
        differences,
        list_goes_on_from,
    })
}

fn find(env: &Env, directory: &Path) -> Result<(LogOnDisk, RangeName), Refusal> {
    let log = LogOnDisk::find(env, directory).map_err(|error| Refusal::CannotList {
        directory: directory.to_path_buf(),
        why: error.to_string(),
    })?;
    match log.name().cloned() {
        Some(name) => Ok((log, name)),
        None => Err(Refusal::NoLog {
            directory: directory.to_path_buf(),
            problems: log.problems().to_vec(),
        }),
    }
}

/// What the files beside the log say.
fn side(
    env: &Env,
    directory: &Path,
    (log, name): &(LogOnDisk, RangeName),
    producers: &mut HashSet<(Uuid, u64)>,
) -> Side {
    let mut side = Side {
        directory: directory.to_path_buf(),
        name: name.clone(),
        segments: log.segments(),
        start: log.start(),
        end: log.start(),
        end_known: true,
        mark: Mark::None,
        history: Vec::new(),
        broken_history: None,
        kept_dispute: None,
        behind_the_commit: None,
        unfinished_cut: log.unfinished_cut(),
        unfinished_retention: log.unfinished_retention(),
        not_compared: 0,
        counts: Counts::default(),
        not_read: Vec::new(),
        more_not_read: 0,
        problems: Vec::new(),
        more_problems: 0,
        in_use: None,
        open_files_seen: false,
    };
    for problem in log.problems() {
        side.add_problem(problem.clone());
    }
    let path = directory.join("committed-floor");
    side.mark = match read_floor(env, &path) {
        Ok(Ok(Some((mark, _)))) => {
            match has_damaged_frame(env, &path) {
                Ok(false) => {}
                Ok(true) => side.problem(
                    &path,
                    format!("one of its two entries is damaged: the mark can be above {mark}"),
                ),
                Err(error) => side.problem(&path, format!("could not be read: {error}")),
            }
            Mark::Stored(mark)
        }
        Ok(Ok(None)) => Mark::None,
        Ok(Err(reason)) => {
            side.problem(&path, reason);
            Mark::Unreadable
        }
        Err(error) => {
            side.problem(&path, format!("could not be read: {error}"));
            Mark::Unreadable
        }
    };
    let history = directory.join("fencing-epochs");
    let read = read_file(env, &history, |file| read_journal(file, &history));
    side.history = side
        .noted(&history, read)
        .map_or_else(Vec::new, |journal| journal.entries);
    let marker = BreakMarker::beside(env, &history);
    side.broken_history = side.noted(marker.path(), marker.read());
    let path = sidecar_path(&history);
    let read = read_file(env, &path, |file| read_record(file, &path));
    side.kept_dispute = side.noted(&path, read).and_then(|record| record.current);
    let path = directory.join("epochs");
    let read = read_file(env, &path, |file| {
        ProducerEpochJournal::known_producers(file, &path)
    });
    if let Some(known) = side.noted(&path, read) {
        producers.extend(known);
    }
    side
}

/// `Ok(None)` if there is no such file.
fn read_file<T>(
    env: &Env,
    path: &Path,
    read: impl FnOnce(&mut dyn vtop_log::env::StorageFile) -> BrokerResult<T>,
) -> BrokerResult<Option<T>> {
    let failed = |source| BrokerError::Io {
        path: path.to_path_buf(),
        source,
    };
    if !env.storage.exists(path).map_err(failed)? {
        return Ok(None);
    }
    let mut file = env.storage.open(path, OpenMode::Read).map_err(failed)?;
    read(file.as_mut()).map(Some)
}

impl Side {
    fn problem(&mut self, path: &Path, what: impl Into<String>) {
        self.add_problem(Problem {
            path: path.to_path_buf(),
            what: what.into(),
        });
    }

    fn add_problem(&mut self, problem: Problem) {
        if self.problems.len() < KEPT {
            self.problems.push(problem);
        } else {
            self.more_problems += 1;
        }
    }

    fn noted<T>(&mut self, path: &Path, read: BrokerResult<Option<T>>) -> Option<T> {
        read.unwrap_or_else(|error| {
            self.problem(path, format!("could not be read: {error}"));
            None
        })
    }

    fn add_not_read(&mut self, from: u64, to: Option<u64>) {
        self.end_known &= to.is_some();
        if self.not_read.len() < KEPT {
            self.not_read.push((from, to));
        } else {
            self.more_not_read += 1;
        }
    }

    fn filed_epoch(&self, offset: u64) -> Option<u64> {
        let after = self
            .history
            .partition_point(|entry| entry.start_offset <= offset);
        after.checked_sub(1).map(|at| self.history[at].epoch)
    }
}

/// A record that differs, until the other log was searched for it.
struct Pending {
    difference: Difference,
    content: blake3::Hash,
}

/// What identifies a record in either format.
type Identity = (Uuid, u64);

fn producer_hash(format_version: u16, record: &LogRecord) -> Uuid {
    if format_version == 1 {
        record.producer_id
    } else {
        storage_producer_id(record.producer_id, record.producer_epoch)
    }
}

fn is_same(one: (u16, &LogRecord), two: (u16, &LogRecord)) -> bool {
    if one.0 == two.0 {
        return one.1 == two.1;
    }
    producer_hash(one.0, one.1) == producer_hash(two.0, two.1)
        && one.1.sequence == two.1.sequence
        && one.1.timestamp_millis == two.1.timestamp_millis
        && one.1.attributes == two.1.attributes
        && one.1.key == two.1.key
        && one.1.value == two.1.value
}

fn content_hash(record: &LogRecord) -> blake3::Hash {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&record.timestamp_millis.to_be_bytes());
    hasher.update(&record.attributes.to_be_bytes());
    hasher.update(&(record.key.len() as u64).to_be_bytes());
    hasher.update(&record.key);
    hasher.update(&record.value);
    hasher.finalize()
}

struct Run<'a> {
    logs: &'a [LogOnDisk; 2],
    options: Options,
    pending: [Vec<Pending>; 2],
    first_difference: Option<u64>,
    differences: Vec<Difference>,
    list_goes_on_from: Option<u64>,
}

/// One log being read, and what it has next.
struct Head<'a> {
    reader: LogReader<'a>,
    next: Option<LogItem>,
}

impl Head<'_> {
    /// The offset of what is next. Nothing sorts behind everything.
    fn at(&self) -> Option<u64> {
        self.next.as_ref().map(|item| match item {
            LogItem::Record { offset, .. } => *offset,
            LogItem::NotRead { from, .. } => *from,
        })
    }

    /// Go to the next item, and tell the side what was found on the way.
    fn step(&mut self, side: &mut Side) {
        self.next = self.reader.next();
        for problem in self.reader.take_problems() {
            side.add_problem(problem);
        }
        match self.next {
            Some(LogItem::NotRead { from, to }) => side.add_not_read(from, to),
            Some(LogItem::Record { .. }) => {}
            None => {
                side.end = self.reader.at();
                side.behind_the_commit = self.reader.behind_the_commit();
            }
        }
    }
}

impl Run<'_> {
    /// Read both logs side by side. Returns where the comparison starts and
    /// how many records are the same.
    fn walk(&mut self, sides: &mut [Side; 2]) -> (u64, u64) {
        let logs = self.logs;
        let compared_from = logs[0].start().max(logs[1].start());
        let mut same = 0;
        let mut heads = [&logs[0], &logs[1]].map(|log| Head {
            reader: log.read(0),
            next: None,
        });
        for (head, side) in heads.iter_mut().zip(sides.iter_mut()) {
            head.step(side);
        }
        loop {
            // The side whose next item comes first. Both, if it is the same
            // offset.
            let (first, both) = match (heads[0].at(), heads[1].at()) {
                (None, None) => break,
                (Some(_), None) => (0, false),
                (None, Some(_)) => (1, false),
                (Some(one), Some(two)) => match one.cmp(&two) {
                    Ordering::Less => (0, false),
                    Ordering::Greater => (1, false),
                    Ordering::Equal => (0, true),
                },
            };
            let other = 1 - first;
            // A stretch that one side could not read: what the other has there
            // cannot be compared.
            let unread = |head: &Head<'_>| match head.next {
                Some(LogItem::NotRead { to, .. }) => Some(to.unwrap_or(u64::MAX)),
                _ => None,
            };
            match (unread(&heads[first]), unread(&heads[other])) {
                (Some(to), Some(until)) => {
                    let ends_first = if to <= until { first } else { other };
                    heads[ends_first].step(&mut sides[ends_first]);
                    continue;
                }
                (Some(to), None) => {
                    if heads[other].at().is_some_and(|at| at < to) {
                        sides[other].not_compared += 1;
                        heads[other].step(&mut sides[other]);
                    } else {
                        heads[first].step(&mut sides[first]);
                    }
                    continue;
                }
                (None, Some(_)) if both => {
                    sides[first].not_compared += 1;
                    heads[first].step(&mut sides[first]);
                    continue;
                }
                (None, _) => {}
            }
            let offset = heads[first].at().expect("it has an item");
            if offset < compared_from {
                sides[first].not_compared += 1;
                heads[first].step(&mut sides[first]);
                continue;
            }
            let is_equal = both
                && match (&heads[0].next, &heads[1].next) {
                    (
                        Some(LogItem::Record {
                            format_version: one_format,
                            record: one,
                            ..
                        }),
                        Some(LogItem::Record {
                            format_version: two_format,
                            record: two,
                            ..
                        }),
                    ) => is_same((*one_format, one), (*two_format, two)),
                    _ => false,
                };
            if is_equal {
                same += 1;
            } else {
                self.first_difference.get_or_insert(offset);
            }
            for side in [0, 1] {
                if side != first && !both {
                    continue;
                }
                if !is_equal {
                    let pending = describe(side, heads[side].next.as_ref(), sides);
                    self.pending[side].extend(pending);
                }
                heads[side].step(&mut sides[side]);
            }
            if self.pending[0].len() + self.pending[1].len() >= self.options.held_records.max(1) {
                self.settle(sides);
            }
        }
        self.settle(sides);
        (compared_from, same)
    }

    /// Look for the pending records in the other log, then count and list
    /// them.
    fn settle(&mut self, sides: &mut [Side; 2]) {
        let Some(from) = self.first_difference else {
            return;
        };
        let logs = self.logs;
        let compared_from = logs[0].start().max(logs[1].start());
        for side in [0, 1] {
            let other = &logs[1 - side];
            let older = (other.start() < compared_from).then(|| other.read(0));
            let older = older.into_iter().flatten().take_while(|item| match item {
                LogItem::Record { offset, .. } => *offset < compared_from,
                LogItem::NotRead { from, .. } => *from < compared_from,
            });
            // The first place found counts, and the older ones are the first
            // that retention deletes.
            search(&mut self.pending[side], other.read(from).chain(older));
        }
        // Each is in the order of the offsets. They are merged in place, and
        // their memory is used again for the next lot.
        let mut pending = std::mem::take(&mut self.pending);
        let [one, two] = &mut pending;
        let (mut one, mut two) = (one.drain(..).peekable(), two.drain(..).peekable());
        let at = |next: Option<&Pending>| next.map_or(u64::MAX, |next| next.difference.offset);
        loop {
            let first_is_next = at(one.peek()) <= at(two.peek());
            let next = if first_is_next {
                one.next().or_else(|| two.next())
            } else {
                two.next()
            };
            let Some(Pending { difference, .. }) = next else {
                break;
            };
            sides[difference.side]
                .counts
                .add(&difference, compared_from);
            self.list(difference);
        }
        drop((one, two));
        self.pending = pending;
    }

    fn list(&mut self, difference: Difference) {
        let offset = difference.offset;
        if offset < self.options.from_offset || self.list_goes_on_from.is_some() {
            return;
        }
        // Both records of one offset are on the same list.
        let same_offset = self
            .differences
            .last()
            .is_some_and(|last| last.offset == offset);
        if self.differences.len() < self.options.limit || same_offset {
            self.differences.push(difference);
        } else {
            self.list_goes_on_from = Some(offset);
        }
    }
}

impl Counts {
    fn add(&mut self, difference: &Difference, compared_from: u64) {
        if difference.epoch_marker {
            self.epoch_markers += 1;
            return;
        }
        match difference.found {
            Found::OnlyHere => self.only_here += 1,
            Found::AtAnotherOffset(at) => {
                self.at_another_offset += 1;
                self.only_among_older += u64::from(at < compared_from);
            }
            Found::WithOtherContent(_) => self.with_other_content += 1,
        }
        if difference.found.is_missing() && difference.below_mark.contains(&true) {
            self.missing_below_a_mark += 1;
        }
    }
}

fn describe(side: usize, item: Option<&LogItem>, sides: &[Side; 2]) -> Option<Pending> {
    let Some(LogItem::Record {
        offset,
        format_version,
        record,
    }) = item
    else {
        return None;
    };
    let below = |side: &Side| matches!(side.mark, Mark::Stored(mark) if *offset < mark);
    let named = *format_version != 1;
    Some(Pending {
        difference: Difference {
            side,
            offset: *offset,
            producer: named.then_some((record.producer_id, record.producer_epoch)),
            producer_hash: producer_hash(*format_version, record),
            sequence: record.sequence,
            timestamp_millis: record.timestamp_millis,
            key_bytes: record.key.len(),
            value_bytes: record.value.len(),
            epoch_marker: named && record.producer_id == PROMOTION_MARKER_PRODUCER,
            found: Found::OnlyHere,
            below_mark: [below(&sides[0]), below(&sides[1])],
            filed_epoch: sides[side].filed_epoch(*offset),
        },
        content: content_hash(record),
    })
}

/// Look for `pending` in the records of `other`.
fn search(pending: &mut [Pending], other: impl Iterator<Item = LogItem>) {
    if pending.is_empty() {
        return;
    }
    let identity = |pending: &Pending| -> Identity {
        (
            pending.difference.producer_hash,
            pending.difference.sequence,
        )
    };
    let mut wanted: Vec<(Identity, usize)> = pending
        .iter()
        .enumerate()
        .map(|(index, record)| (identity(record), index))
        .collect();
    wanted.sort_unstable();
    for item in other {
        let LogItem::Record {
            offset,
            format_version,
            record,
        } = item
        else {
            continue;
        };
        let identity = (producer_hash(format_version, &record), record.sequence);
        let first = wanted.partition_point(|(other, _)| *other < identity);
        let mut matching = wanted[first..]
            .iter()
            .take_while(|(other, _)| *other == identity)
            .peekable();
        if matching.peek().is_none() {
            continue;
        }
        let content = content_hash(&record);
        for (_, index) in matching {
            let pending = &mut pending[*index];
            pending.difference.found = match pending.difference.found {
                Found::AtAnotherOffset(at) => Found::AtAnotherOffset(at),
                _ if pending.content == content => Found::AtAnotherOffset(offset),
                Found::OnlyHere => Found::WithOtherContent(offset),
                Found::WithOtherContent(at) => Found::WithOtherContent(at),
            };
        }
    }
}

/// Name the producers of the listed v1 records, as far as an epoch journal
/// does. The hash cannot be inverted, only tried.
fn name_producers(differences: &mut [Difference], producers: &HashSet<(Uuid, u64)>) {
    let unnamed: HashSet<Uuid> = differences
        .iter()
        .filter(|difference| difference.producer.is_none())
        .map(|difference| difference.producer_hash)
        .collect();
    if unnamed.is_empty() {
        return;
    }
    let named: HashMap<Uuid, (Uuid, u64)> = producers
        .iter()
        .map(|(producer, epoch)| (storage_producer_id(*producer, *epoch), (*producer, *epoch)))
        .filter(|(hash, _)| unnamed.contains(hash))
        .collect();
    for difference in differences {
        if difference.producer.is_none() {
            difference.producer = named.get(&difference.producer_hash).copied();
        }
    }
}

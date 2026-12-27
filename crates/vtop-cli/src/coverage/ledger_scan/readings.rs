//! Which rows of one path and inode are of one file, where the size and the
//! first page do not say it.
//!
//! The rows are taken as *readings*: a file is read from byte 0 upwards, so a
//! row that begins at byte 0 begins a reading, and the rows that go on from
//! there belong to it. So does a row whose file was made at another time than
//! that of the rows it goes on from: every byte of a new file below there can be
//! the same, and the engine reads it on. One reading is of one file. Two readings
//! are
//!
//! - of two files, if any two of their rows differ in the bytes below one
//!   position. The second is then a content generation of its own.
//! - of the same bytes up to a position, if two of their rows agree in all the
//!   bytes below it.
//! - of the same bytes, if their files were made at the same time and nothing
//!   that was committed before the second is read again in it. The engine reads
//!   committed bytes of a file again only when it finds others in their place.
//! - of the same bytes in one range, if both rows of it name an object with the
//!   same digest. The bytes below it can differ.
//! - of the same bytes below the end of two rows, if both have the digest of all
//!   of them. That is so for a file that was put back to what it held before.
//! - neither, and then the rows of one do not show that a failed range of the
//!   other is archived. The range is *undecided*.
//!
//! A release before v0.13.0 went on in a new file at the old one's position if
//! the pages were the same, and its rows do not say when the file was made. That
//! is one reading, and only two digests of the same end can show it.
//!
//! What the rows cannot show: a file that is written over in place (logrotate's
//! `copytruncate`) keeps the time it was made. If nothing of it was committed
//! before that, or if the new bytes are the old ones up to the committed point,
//! its rows are those of a file that only grew. A range that was lost with the
//! old bytes then counts as archived. To call it undecided would do so for every
//! range of a file that grew during an outage. If something was committed before
//! that, a range that was archived of the new bytes can be undecided.

use std::cmp::Reverse;

use super::*;
use crate::same_bytes::{Evidence, Mark, Of};

/// A range that failed, of which `start..end` is covered by rows that may be of
/// another file only.
pub(super) struct Undecided {
    /// The generation it was read in.
    pub(super) generation: u32,
    /// Which of the unit's rows failed.
    pub(super) row: usize,
    pub(super) start: u64,
    pub(super) end: u64,
}

/// What [`tell_apart`] finds of one unit.
#[derive(Default)]
pub(super) struct Apart {
    /// The generation of each row.
    pub(super) generations: Vec<u32>,
    pub(super) undecided: Vec<Undecided>,
    /// The failed rows whose range is archived by a committed row that can be of
    /// another content, by number: in the same object, or with the same digest of
    /// all the bytes below the end.
    pub(super) in_another_content: Vec<usize>,
    /// The failed rows whose range later rows of other contents hold instead.
    pub(super) written_again: Vec<(usize, HoleReason)>,
}

/// One content at the path, as far as its rows were placed.
#[derive(Default)]
struct Content {
    seen: Generation,
    /// Each with the birth time of the file it was taken of.
    marks: HashMap<(Of, u64), (u128, Option<u128>)>,
}

/// A mark of a content that is not that of a row.
struct Differs {
    /// When the file of the content's mark was made.
    born: Option<u128>,
}

impl Content {
    fn differs(&self, evidence: Option<&Evidence>) -> Option<Differs> {
        evidence?.marks().find_map(|mark| {
            let (hash, born) = self.marks.get(&(mark.of, mark.at))?;
            (*hash != mark.hash).then_some(Differs { born: *born })
        })
    }

    fn is_not_of(&self, row: &RowRange, evidence: Option<&Evidence>) -> bool {
        self.seen.is_not_of(row) || self.differs(evidence).is_some()
    }

    fn take(&mut self, row: &RowRange, evidence: Option<&Evidence>) {
        self.seen.take(row);
        let Some(evidence) = evidence else { return };
        for mark in evidence.marks() {
            let known = self.marks.entry((mark.of, mark.at));
            known.or_insert((mark.hash, evidence.born()));
        }
    }
}

/// The reading of each row, by number, for the rows of a unit in the order they
/// were created. A range that is read again after what lies above it begins at
/// byte 0 at most by chance, and what comes next goes on elsewhere: a row
/// belongs to the last reading that had come as far as the row begins, of those
/// that can be of a file made when the row's was.
fn readings<'a>(
    rows: &[RowRange],
    evidence_of: impl Fn(usize) -> Option<&'a Evidence>,
) -> Vec<usize> {
    struct Reading {
        read_to: u64,
        born: Option<u128>,
    }
    let mut readings: Vec<Reading> = Vec::new();
    let of_row = |(at, row): (usize, &RowRange)| {
        let born = evidence_of(at).and_then(Evidence::born);
        let mut last = None;
        if row.start > 0 || row.below_position {
            let fits = |one: &Reading| one.born.zip(born).is_none_or(|(one, row)| one == row);
            let reached = |one: &Reading| fits(one) && one.read_to >= row.start;
            last = readings.iter().rposition(reached);
            last = last.or_else(|| readings.iter().rposition(fits));
        }
        let reading = last.unwrap_or_else(|| {
            readings.push(Reading { read_to: 0, born });
            readings.len() - 1
        });
        let known = &mut readings[reading];
        known.read_to = known.read_to.max(row.end);
        known.born = known.born.or(born);
        reading
    };
    rows.iter().enumerate().map(of_row).collect()
}

/// Sets that are joined and never split.
struct Joined(Vec<usize>);

impl Joined {
    fn of(&mut self, mut one: usize) -> usize {
        while self.0[one] != one {
            self.0[one] = self.0[self.0[one]];
            one = self.0[one];
        }
        one
    }

    fn join(&mut self, one: usize, other: usize) {
        let (one, other) = (self.of(one), self.of(other));
        self.0[one] = other;
    }
}

/// The parts of `start..end` that none of `covered` holds.
pub(super) fn without((start, end): (u64, u64), mut covered: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    covered.sort_unstable();
    let mut left = Vec::new();
    let mut at = start;
    for (from, to) in covered {
        if from >= end {
            break;
        }
        if from > at {
            left.push((at, from));
        }
        at = at.max(to);
    }
    if at < end {
        left.push((at, end));
    }
    left
}

/// The ranges that a file was read on above without a row of them, by number of the
/// row that begins there. The engine reads a file without a gap, so such a range was
/// skipped, or its row is gone. Rows of what the file held before can cover it, and
/// then nothing else shows it.
///
/// Read again from byte 0 are bytes that were committed before only if the file holds
/// others. What was read until then is over, and does not go on. Only starts and ends
/// say so here, for a file with no failed row keeps no evidence.
pub(super) fn passed_over(rows: &[RowRange]) -> Vec<(usize, u64, u64)> {
    #[derive(Default)]
    struct Reading {
        read_to: u64,
        /// What is committed of it, as one stretch.
        committed: Option<(u64, u64)>,
        ranges: Vec<(u64, u64)>,
        passed: Vec<(usize, u64, u64)>,
    }
    let mut readings: Vec<Reading> = Vec::new();
    // Those before this one are over. Of the others, the ones with a commit.
    let mut over = 0;
    let mut committed: Vec<usize> = Vec::new();
    for (at, row) in rows.iter().enumerate() {
        let mut last = None;
        if row.start > 0 || row.below_position {
            let from = if row.below_position { 0 } else { over };
            let open = &readings[from..];
            let reached = open.iter().rposition(|one| one.read_to >= row.start);
            last = reached.or(open.len().checked_sub(1)).map(|nth| from + nth);
            if let Some(last) = last.filter(|_| reached.is_none() && !row.below_position) {
                let passed = (at, readings[last].read_to, row.start);
                readings[last].passed.push(passed);
            }
        }
        let reading = last.unwrap_or_else(|| {
            readings.push(Reading::default());
            readings.len() - 1
        });
        let is_read_again = |of: &usize| {
            let stretch = readings[*of].committed.filter(|_| *of < reading);
            stretch.is_some_and(|(start, end)| start < row.end && row.start < end)
        };
        if !row.below_position && committed.iter().any(is_read_again) {
            over = reading;
            committed.retain(|of| *of >= over);
        }
        let known = &mut readings[reading];
        known.read_to = known.read_to.max(row.end);
        known.ranges.push((row.start, row.end));
        if row.state == BatchState::SourceCommitted {
            if known.committed.is_none() && reading >= over {
                committed.push(reading);
            }
            let (start, end) = known.committed.unwrap_or((row.start, row.end));
            known.committed = Some((start.min(row.start), end.max(row.end)));
        }
    }
    let mut left = Vec::new();
    for Reading { ranges, passed, .. } in readings {
        let Some(((_, start, _), (_, _, end))) = passed.first().zip(passed.last()) else {
            continue;
        };
        for (start, end) in without((*start, *end), ranges) {
            // They are in the order of the file, with a row between any two.
            let above = passed.partition_point(|(_, from, _)| *from <= start);
            left.push((passed[above - 1].0, start, end));
        }
    }
    left
}

/// Join the parts of a content whose files were made at the same time. `placed`
/// has the content and the part of each row. A row of a release that did not record
/// the time has that of the rows it was read with. A part that reads bytes again which
/// were committed of that file before is of what it held after that, and so are
/// the later ones. A part that begins above byte 0 goes on where something was
/// committed, under another name or of a file with the same bytes, if no range
/// below there had failed.
fn join_by_birth(
    joined: &mut Joined,
    rows: &[RowRange],
    placed: &[(usize, usize)],
    evidence: &[Option<&Evidence>],
) {
    /// What is known of one part of a file.
    struct Part {
        /// What is committed of it, as one stretch.
        committed: Option<(u64, u64)>,
        reads_again: bool,
    }
    let mut born_of: HashMap<usize, u128> = HashMap::new();
    for ((_, part), evidence) in placed.iter().zip(evidence) {
        if let Some(born) = evidence.and_then(Evidence::born) {
            born_of.entry(*part).or_insert(born);
        }
    }
    let mut files: HashMap<(usize, u128), BTreeMap<usize, Part>> = HashMap::new();
    let mut lowest_failed = u64::MAX;
    for (row, (content, part)) in rows.iter().zip(placed) {
        let is_read_on = row.start > 0 && lowest_failed >= row.start;
        if handed_back(row.state) {
            lowest_failed = lowest_failed.min(row.start);
        }
        let Some(born) = born_of.get(part).copied() else {
            continue;
        };
        let parts = files.entry((*content, born)).or_default();
        let again = parts.iter().any(|(other, known)| {
            let stretch = known.committed.filter(|_| other != part);
            stretch.is_some_and(|(start, end)| start < row.end && row.start < end)
        });
        let known = parts.entry(*part).or_insert_with(|| Part {
            committed: is_read_on.then_some((0, row.start)),
            reads_again: false,
        });
        known.reads_again |= again;
        if row.state == BatchState::SourceCommitted {
            let (start, end) = known.committed.unwrap_or((row.start, row.end));
            known.committed = Some((start.min(row.start), end.max(row.end)));
        }
    }
    for parts in files.values() {
        // They are numbered in the order of their first rows.
        let mut same = None;
        for (part, known) in parts {
            match same {
                Some(first) if !known.reads_again => joined.join(first, *part),
                _ => same = Some(*part),
            }
        }
    }
}

/// The contents but `own` whose rows hold all of `missing` together, of those rows
/// that `is_later` says yes to; `None` if they do not. `committed` has the rows of
/// each content by their start, each with the highest end up to there. The contents
/// after `own` are asked first, and no more of them than it takes.
fn written_again_over(
    rows: &[RowRange],
    missing: &[(u64, u64)],
    own: usize,
    committed: &[Vec<(usize, u64)>],
    is_later: impl Fn(usize) -> bool,
) -> Option<Vec<usize>> {
    let (start, end) = (missing.first()?.0, missing.last()?.1);
    let (mut held, mut others) = (Vec::new(), Vec::new());
    for other in (own + 1..committed.len()).chain(0..own) {
        let of_content = &committed[other];
        let below = of_content.partition_point(|(over, _)| rows[*over].start < end);
        let over = of_content[..below].iter().rev();
        let over = over.take_while(|(_, highest)| *highest > start);
        let known = held.len();
        let later = over.filter(|(over, _)| is_later(*over));
        held.extend(later.map(|(over, _)| (rows[*over].start, rows[*over].end)));
        if held.len() == known {
            continue;
        }
        others.push(other);
        let is_held = |piece: &(u64, u64)| without(*piece, held.clone()).is_empty();
        if missing.iter().all(is_held) {
            return Some(others);
        }
    }
    None
}

/// Tell the files of one unit apart. `rows` are in the order they were created,
/// `evidence` is by [`RowRange::read_order`]. Without it every failed range that
/// is covered is undecided.
pub(super) fn tell_apart(rows: &[RowRange], evidence: Option<&HashMap<u64, Evidence>>) -> Apart {
    let evidence_of = |row: usize| evidence?.get(&rows[row].read_order);
    let reading_of = readings(rows, evidence_of);
    let mut rows_of: Vec<Vec<usize>> = Vec::new();
    for (row, reading) in reading_of.iter().enumerate() {
        if *reading == rows_of.len() {
            rows_of.push(Vec::new());
        }
        rows_of[*reading].push(row);
    }

    // The contents, the one each reading is of at the row at hand, and for each
    // row its content and its part: the rows of one reading in one content.
    let mut contents = vec![Content::default()];
    let mut content_of: Vec<Option<usize>> = vec![None; rows_of.len()];
    let mut parts: HashMap<(usize, usize), usize> = HashMap::new();
    let mut placed: Vec<(usize, usize)> = Vec::with_capacity(rows.len());
    for (at, row) in rows.iter().enumerate() {
        let reading = reading_of[at];
        let newest = contents.len() - 1;
        let mut content = content_of[reading].unwrap_or(newest);
        while content_of[reading].is_none() {
            // All of the reading, not only its first row, says what it is of.
            let mut read = rows_of[reading].iter().map(|row| evidence_of(*row));
            let other = read.find_map(|row| Some((contents[content].differs(row)?, row?.born())));
            let Some((differs, born)) = other else { break };
            let before_it = content;
            contents.push(Content::default());
            content += 1;
            // An earlier reading of this file, too short to show that it is not of
            // the content before, was taken for it. The file can have been written
            // over since that one, so the reading is held against it too.
            //
            // The mark can be of a release that did not record when the file was made.
            // Its row is older than all that say so. If the first of these is of
            // another file, the mark is not of this one either. If none says so, there
            // is no row to move.
            let first_born = || {
                let of_content = placed.iter().enumerate();
                let mut of_content = of_content.filter(|(_, (of, _))| *of == before_it);
                of_content.find_map(|(row, _)| evidence_of(row)?.born())
            };
            let known = differs.born.or_else(first_born);
            if born.is_some() && known != born {
                for (before, earlier) in rows[..at].iter().enumerate() {
                    let evidence = evidence_of(before);
                    if placed[before].0 == before_it && evidence.and_then(Evidence::born) == born {
                        contents[content].take(earlier, evidence);
                        let next = parts.len();
                        let part = parts.entry((reading_of[before], content));
                        placed[before] = (content, *part.or_insert(next));
                        content_of[reading_of[before]] = Some(content);
                    }
                }
            }
        }
        if contents[content].is_not_of(row, evidence_of(at)) {
            // A range below the position was found in its own file, which need
            // not be the one that is read now.
            let older = contents
                .iter()
                .rposition(|content| !content.is_not_of(row, evidence_of(at)))
                .filter(|_| row.below_position);
            content = older.unwrap_or_else(|| {
                contents.push(Content::default());
                contents.len() - 1
            });
        }
        if !row.below_position || content_of[reading].is_none() {
            content_of[reading] = Some(content);
        }
        contents[content].take(row, evidence_of(at));
        let next = parts.len();
        placed.push((content, *parts.entry((reading, content)).or_insert(next)));
    }

    // Which parts have the same bytes, up to a position that falls from mark to
    // mark. A failed range is judged once the position is at its end.
    let mut same: Vec<(Mark, usize, usize)> = Vec::new();
    for (row, (content, part)) in placed.iter().enumerate() {
        let marks = evidence_of(row).into_iter().flat_map(Evidence::marks);
        let from_the_start = marks.filter(|mark| mark.is_from_the_start());
        same.extend(from_the_start.map(|mark| (*mark, *content, *part)));
    }
    same.sort_unstable_by_key(|(mark, content, _)| (Reverse(mark.at), *mark, *content));
    let mut same = same
        .windows(2)
        .filter(|pair| (pair[0].0, pair[0].1) == (pair[1].0, pair[1].1))
        .map(|pair| (pair[0].0.at, pair[0].2, pair[1].2))
        .peekable();
    let mut joined = Joined((0..parts.len()).collect());
    let evidence_of_rows = (0..rows.len()).map(evidence_of).collect::<Vec<_>>();
    join_by_birth(&mut joined, rows, &placed, &evidence_of_rows);

    // The committed rows of each content by their start, each with the highest
    // end up to there, so that a search can stop.
    let mut committed: Vec<Vec<(usize, u64)>> = vec![Vec::new(); contents.len()];
    // And all of them by their range.
    let mut committed_as: HashMap<(u64, u64), Vec<usize>> = HashMap::new();
    // And the lowest start of those with one digest of all bytes below their end.
    let all_bytes = |row: usize| {
        let mut marks = evidence_of(row)?.marks();
        marks.find(|mark| mark.of == Of::All).copied()
    };
    let mut committed_from: HashMap<Mark, u64> = HashMap::new();
    let mut by_start: Vec<usize> = (0..rows.len()).collect();
    by_start.sort_unstable_by_key(|row| rows[*row].start);
    for row in by_start {
        if rows[row].state == BatchState::SourceCommitted {
            let of_content = &mut committed[placed[row].0];
            let highest = of_content.last().map_or(0, |(_, to)| *to);
            of_content.push((row, highest.max(rows[row].end)));
            let range = (rows[row].start, rows[row].end);
            committed_as.entry(range).or_default().push(row);
            if let Some(mark) = all_bytes(row) {
                committed_from.entry(mark).or_insert(rows[row].start);
            }
        }
    }

    let mut failed: Vec<usize> = (0..rows.len())
        .filter(|row| handed_back(rows[*row].state))
        .collect();
    failed.sort_unstable_by_key(|row| Reverse(rows[*row].end));
    let mut undecided = Vec::new();
    let mut in_another_content = Vec::new();
    let mut written_again = Vec::new();
    for at in failed {
        let (row, (content, own)) = (&rows[at], placed[at]);
        let over = committed_as
            .get(&(row.start, row.end))
            .into_iter()
            .flatten();
        let mut over = over.filter_map(|over| evidence_of(*over));
        if evidence_of(at).is_some_and(|own| over.any(|over| own.same_object(over))) {
            in_another_content.push(at);
            continue;
        }
        // The file was put back to what the row read: the engine closes it for this.
        let from = all_bytes(at).and_then(|mark| committed_from.get(&mark));
        if from.is_some_and(|from| *from <= row.start) {
            in_another_content.push(at);
            continue;
        }
        while let Some((_, one, other)) = same.next_if(|(to, _, _)| *to >= row.end) {
            joined.join(one, other);
        }
        let part = joined.of(own);
        let of_content = &committed[content];
        let below = of_content.partition_point(|(over, _)| rows[*over].start < row.end);
        let (mut shown, mut covered) = (Vec::new(), Vec::new());
        for (over, highest) in of_content[..below].iter().rev() {
            if *highest <= row.start {
                break;
            }
            let range = (rows[*over].start, rows[*over].end);
            covered.push(range);
            // Where a file has no birth time and no digest, the engine reads a
            // range from whatever has the two pages, and says that it did. The
            // rows look like one reading then, and that is no proof.
            let other = placed[*over].1;
            let is_told = evidence.is_some() && !(row.not_proven && other == own);
            let is_joined = is_told && joined.of(other) == part;
            let is_same = is_joined || {
                let both = evidence_of(at).zip(evidence_of(*over));
                both.and_then(|(failed, over)| failed.same_bytes(over)) == Some(true)
            };
            if is_same {
                shown.push(range);
            }
        }
        let missing = without((row.start, row.end), covered.clone());
        let reason = (!missing.is_empty()).then(|| {
            // Not a file that was made at another time: what is of the first one is
            // not in it, and is missing for certain.
            let is_later = |over: usize| {
                let births = evidence_of(at).zip(evidence_of(over));
                over > at && births.is_some_and(|(one, over)| one.same_birth(over) != Some(false))
            };
            written_again_over(rows, &missing, content, &committed, is_later)
        });
        if let Some(others) = reason.flatten() {
            let changed_below = |other: &usize| {
                let from = [(Of::All, row.start), (Of::Blocks, row.start)];
                let mut marks = from.iter().filter_map(|at| {
                    let own = contents[content].marks.get(at)?;
                    Some((own.0, contents[*other].marks.get(at)?.0))
                });
                marks.any(|(own, other)| own != other)
            };
            let reason = if others.iter().all(changed_below) {
                HoleReason::WrittenAgainBelow
            } else {
                HoleReason::WrittenAgain
            };
            written_again.push((at, reason));
        }
        // What nothing covers is a hole or pending, and is listed as that.
        for (start, end) in without((row.start, row.end), shown) {
            let holes = without((start, end), covered.clone());
            for (start, end) in without((start, end), holes) {
                undecided.push(Undecided {
                    generation: index(content),
                    row: at,
                    start,
                    end,
                });
            }
        }
    }
    Apart {
        generations: placed.iter().map(|(content, _)| index(*content)).collect(),
        undecided,
        in_another_content,
        written_again,
    }
}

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
//! - neither, and then the rows of one do not show that a failed range of the
//!   other is archived. The range is *undecided*.
//!
//! A release before v0.13.0 went on in a new file at the old one's position if
//! the pages were the same, and its rows do not say when the file was made. That
//! is one reading, and only two digests of the same end can show it.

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
fn without((start, end): (u64, u64), mut covered: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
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

/// Join the parts of a content whose files were made at the same time. `placed`
/// has the content and the part of each row. A part that reads bytes again which
/// were committed of that file before is of what it held after that, and so are
/// the later ones.
fn join_by_birth(
    joined: &mut Joined,
    rows: &[RowRange],
    placed: &[(usize, usize)],
    evidence: &[Option<&Evidence>],
) {
    /// What is known of one part of a file.
    #[derive(Default)]
    struct Part {
        /// What is committed of it, as one stretch.
        committed: Option<(u64, u64)>,
        reads_again: bool,
    }
    let mut files: HashMap<(usize, u128), BTreeMap<usize, Part>> = HashMap::new();
    for ((row, (content, part)), evidence) in rows.iter().zip(placed).zip(evidence) {
        let Some(born) = evidence.and_then(Evidence::born) else {
            continue;
        };
        let parts = files.entry((*content, born)).or_default();
        let again = parts.iter().any(|(other, known)| {
            let stretch = known.committed.filter(|_| other != part);
            stretch.is_some_and(|(start, end)| start < row.end && row.start < end)
        });
        let known = parts.entry(*part).or_default();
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
        if content_of[reading].is_none() {
            // All of the reading, not only its first row, says what it is of.
            let mut read = rows_of[reading].iter().map(|row| evidence_of(*row));
            let other = read.find_map(|row| Some((contents[newest].differs(row)?, row?.born())));
            if let Some((differs, born)) = other {
                contents.push(Content::default());
                content += 1;
                // An earlier reading of this file, too short to show that it is
                // not of the content before, was taken for it.
                if born.is_some() && differs.born != born {
                    for (before, earlier) in rows[..at].iter().enumerate() {
                        let evidence = evidence_of(before);
                        if placed[before].0 == newest && evidence.and_then(Evidence::born) == born {
                            contents[content].take(earlier, evidence);
                            let next = parts.len();
                            let part = parts.entry((reading_of[before], content));
                            placed[before] = (content, *part.or_insert(next));
                            content_of[reading_of[before]] = Some(content);
                        }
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
    let mut by_start: Vec<usize> = (0..rows.len()).collect();
    by_start.sort_unstable_by_key(|row| rows[*row].start);
    for row in by_start {
        if rows[row].state == BatchState::SourceCommitted {
            let of_content = &mut committed[placed[row].0];
            let highest = of_content.last().map_or(0, |(_, to)| *to);
            of_content.push((row, highest.max(rows[row].end)));
        }
    }

    let mut failed: Vec<usize> = (0..rows.len())
        .filter(|row| handed_back(rows[*row].state))
        .collect();
    failed.sort_unstable_by_key(|row| Reverse(rows[*row].end));
    let mut undecided = Vec::new();
    for at in failed {
        let (row, (content, own)) = (&rows[at], placed[at]);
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
    }
}

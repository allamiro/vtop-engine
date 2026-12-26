//! Which rows of one path and inode are of one file, where the size and the
//! first page do not say it.
//!
//! The rows are taken as *readings*: a file is read from byte 0 upwards, so a
//! row that begins at byte 0 begins a reading, and the rows that go on from
//! there belong to it. One reading is of one file. Two readings are
//!
//! - of two files, if any two of their rows differ in the bytes below one
//!   position. The second is then a content generation of its own.
//! - of the same bytes up to a position, if two of their rows agree in all the
//!   bytes below it.
//! - neither, and then the rows of one do not show that a failed range of the
//!   other is archived. The range is *undecided*.
//!
//! A release before v0.13.0 went on in a new file at the old one's position if
//! the pages were the same. That is one reading, and nothing shows it.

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
    marks: HashMap<(Of, u64), u128>,
}

impl Content {
    fn differs(&self, evidence: Option<&Evidence>) -> bool {
        evidence.is_some_and(|evidence| {
            evidence.marks().any(|mark| {
                let known = self.marks.get(&(mark.of, mark.at));
                known.is_some_and(|hash| *hash != mark.hash)
            })
        })
    }

    fn is_not_of(&self, row: &RowRange, evidence: Option<&Evidence>) -> bool {
        self.seen.is_not_of(row) || self.differs(evidence)
    }

    fn take(&mut self, row: &RowRange, evidence: Option<&Evidence>) {
        self.seen.take(row);
        for mark in evidence.into_iter().flat_map(Evidence::marks) {
            self.marks.entry((mark.of, mark.at)).or_insert(mark.hash);
        }
    }
}

/// The reading of each row, by number, for the rows of a unit in the order they
/// were created. A range that is read again after what lies above it begins at
/// byte 0 at most by chance, and what comes next goes on elsewhere: a row
/// belongs to the last reading that had come as far as the row begins.
fn readings(rows: &[RowRange]) -> Vec<usize> {
    let mut read_to: Vec<u64> = Vec::new();
    let of_row = |row: &RowRange| {
        let begins = row.start == 0 && !row.below_position;
        let reading = match read_to.len().checked_sub(1) {
            Some(last) if !begins => {
                let reached = read_to.iter().rposition(|to| *to >= row.start);
                reached.unwrap_or(last)
            }
            _ => {
                read_to.push(0);
                read_to.len() - 1
            }
        };
        read_to[reading] = read_to[reading].max(row.end);
        reading
    };
    rows.iter().map(of_row).collect()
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

/// Tell the files of one unit apart. `rows` are in the order they were created,
/// `evidence` is by [`RowRange::read_order`].
pub(super) fn tell_apart(rows: &[RowRange], evidence: &HashMap<u64, Evidence>) -> Apart {
    let evidence_of = |row: usize| evidence.get(&rows[row].read_order);
    let reading_of = readings(rows);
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
        let mut content = content_of[reading].unwrap_or_else(|| {
            // All of the reading, not only its first row, says what it is of.
            let mut read = rows_of[reading].iter();
            if read.any(|row| contents[newest].differs(evidence_of(*row))) {
                contents.push(Content::default());
            }
            contents.len() - 1
        });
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
            let is_joined = joined.of(other) == part && !(row.not_proven && other == own);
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

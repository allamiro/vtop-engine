//! Whether a file is a new one that was given the inode number of the file read
//! before, whose pages it has as well.
//!
//! The times say so: it was made after that read ([`continuity::birth_after`]).
//! They say the same of the file that was read, though, once its clock was set
//! back and has passed the time the file was made again, and on overlayfs when
//! a file of a lower layer is written to for the first time. To take that one for
//! a new one gives up a range that is still in it, or archives it twice. So where
//! the times say "new" and it is known what every byte that was read was
//! ([`PrefixDigest`]), the bytes decide. Where that is not known, the times do.
//!
//! COST. The file is read up to where that digest ends, in blocks. The pass or
//! the hand-back that asks waits for it, and so do the reads and the commits of
//! every other source. It is only read when both its pages are those of the file
//! that was read, and the times say all the same that it is another one. What it
//! came to is remembered, so it is not read again for the same question. Another
//! one reads on from the highest end that was asked about before and is not above
//! its own; from byte 0 if there is none.

use std::collections::VecDeque;
use std::fs::File;
use std::io;
use std::sync::{Mutex, PoisonError};

use chrono::{DateTime, Utc};
use vtop_core::checksum::PrefixChain;
use vtop_core::types::PrefixDigest;

use crate::continuity;
use crate::file_source::dev_ino;

/// How many answers are remembered. The oldest one goes first, and costs that
/// its file is read once more if it is asked about again.
const MAX_ANSWERS: usize = 1024;

const BLOCK: u64 = 1 << 20;

/// A read of a file, of which another one may have the inode by now.
#[derive(Debug)]
pub(crate) struct ReadOf<'a> {
    pub path: &'a str,
    /// The ctime it saw.
    pub seen: Option<DateTime<Utc>>,
    /// The ctime that the first read of the range saw, and where that began.
    pub begins: (Option<DateTime<Utc>>, u64),
    /// The digest of every byte of the file below the end of the range, and
    /// that end.
    pub below: Option<(u64, PrefixDigest)>,
}

/// The device, the inode and the time a file was made: no other file has them.
type FileId = ((u64, u64), DateTime<Utc>);

#[derive(Clone, Debug)]
struct Answer {
    of: FileId,
    begins: (Option<DateTime<Utc>>, u64),
    below: (u64, PrefixDigest),
    /// The file up to there, or all of it if it is shorter.
    chain: PrefixChain,
    is_same: bool,
}

#[derive(Debug, Default)]
struct Known {
    answers: VecDeque<Answer>,
    /// How far a file was hashed when a read of it failed.
    stopped: Option<(FileId, PrefixChain)>,
}

/// What is known of the files whose times say that they are new.
#[derive(Debug, Default)]
pub(crate) struct NewFiles(Mutex<Known>);

impl NewFiles {
    /// When `file` was made, if it is not the one that `read` is of. That it has
    /// the inode and the pages of that one is known. An error is "could not find
    /// out".
    pub(crate) fn born_after(
        &self,
        file: &File,
        read: &ReadOf<'_>,
    ) -> io::Result<Option<DateTime<Utc>>> {
        let Some(born) = continuity::birth_after(file, read.seen) else {
            return Ok(None);
        };
        let Some(id) = dev_ino(&file.metadata()?) else {
            return Ok(Some(born));
        };
        let is_same = beside_the_runtime(|| {
            let mut known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            known.is_same(file, (id, born), read)
        })?;
        Ok((!is_same).then_some(born))
    }

    /// How many answers are remembered.
    #[cfg(test)]
    pub(crate) fn answers(&self) -> usize {
        self.0.lock().unwrap().answers.len()
    }
}

impl Known {
    fn is_same(&mut self, file: &File, of: FileId, read: &ReadOf<'_>) -> io::Result<bool> {
        let begins = read.begins;
        let Some(below) = &read.below else {
            // The marker a range is handed back by has no digest, and is known by
            // where it begins. The answer that reaches furthest says most of it.
            let of_it = |answer: &&Answer| answer.of == of && answer.begins == begins;
            let known = self.answers.iter().filter(of_it);
            let furthest = known.max_by_key(|answer| answer.below.0);
            return Ok(furthest.is_some_and(|answer| answer.is_same));
        };
        let of_it = |answer: &&Answer| answer.of == of && answer.below == *below;
        // Another range, or a pass, can have asked the same: this one is handed
        // back by where it begins itself.
        let answer = match self.answers.iter().find(of_it).cloned() {
            Some(answer) => Answer { begins, ..answer },
            None => self.compare(file, of, read.path, begins, below)?,
        };
        let is_same = answer.is_same;
        let is_known =
            |known: &Answer| (known.of, known.begins, &known.below) == (of, begins, &answer.below);
        if !self.answers.iter().any(is_known) {
            if self.answers.len() >= MAX_ANSWERS {
                self.answers.pop_front();
            }
            self.answers.push_back(answer);
        }
        Ok(is_same)
    }

    fn compare(
        &mut self,
        file: &File,
        of: FileId,
        path: &str,
        begins: (Option<DateTime<Utc>>, u64),
        below: &(u64, PrefixDigest),
    ) -> io::Result<Answer> {
        let (to, digest) = below;
        tracing::info!(
            path,
            bytes = to,
            "the times of {path} say that it was made after it was read. Its first {to} bytes are \
             compared with what was read, and its source reads on after that"
        );
        let chain = self.hash(file, of, *to)?;
        let is_same = chain.digest() == *digest;
        if is_same {
            tracing::info!(
                path,
                "{path} holds the bytes that were read, so it is read on as that file. Its clock \
                 was set back, or its filesystem gave it another time (overlayfs does at the \
                 first write), or a new file begins with the same bytes"
            );
        }
        Ok(Answer {
            of,
            begins,
            below: below.clone(),
            chain,
            is_same,
        })
    }

    /// The first `to` bytes of `file`, or all of them if there are fewer, read
    /// on from the most of them that is hashed. What it has below that can have
    /// been rewritten since; its pages are looked at each time, as they are of
    /// any file.
    fn hash(&mut self, file: &File, of: FileId, to: u64) -> io::Result<PrefixChain> {
        let answers = self.answers.iter().map(|answer| (answer.of, &answer.chain));
        let stopped = self.stopped.iter().map(|(of, chain)| (*of, chain));
        let mut chain = answers
            .chain(stopped)
            .filter(|(known, chain)| *known == of && chain.pos() <= to)
            .map(|(_, chain)| chain)
            .max_by_key(|chain| chain.pos())
            .cloned()
            .unwrap_or_default();
        if let Err(error) = hash_on(file, &mut chain, to) {
            self.stopped = Some((of, chain));
            return Err(error);
        }
        Ok(chain)
    }
}

/// Carry `chain` on to the byte `to` of `file`, or to its end if that is lower.
fn hash_on(file: &File, chain: &mut PrefixChain, to: u64) -> io::Result<()> {
    while chain.pos() < to {
        let block = continuity::read_at_most(file, chain.pos(), BLOCK.min(to - chain.pos()))?;
        if block.is_empty() {
            break;
        }
        chain.update(&block);
    }
    Ok(())
}

/// Whether the first `to` bytes of `file` have `digest`. They are read each time,
/// from byte 0: a file that was written again in place keeps its birth time, so
/// what was hashed of it before says nothing.
pub(crate) fn has_bytes(
    file: &File,
    path: &str,
    to: u64,
    digest: &PrefixDigest,
) -> io::Result<bool> {
    tracing::info!(
        path,
        bytes = to,
        "{path} held other bytes at one place at two times, with the same ones at its begin and \
         before the end of the range. Its first {to} bytes are compared with a failed range, and \
         its source reads on after that"
    );
    let mut chain = PrefixChain::default();
    beside_the_runtime(|| hash_on(file, &mut chain, to))?;
    Ok(chain.digest() == *digest)
}

/// Run `work`, which reads a file that can be long, so that the runtime's other
/// tasks go on meanwhile.
fn beside_the_runtime<T>(work: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current().map(|runtime| runtime.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        _ => work(),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn digest(bytes: &[u8]) -> PrefixDigest {
        let mut chain = PrefixChain::new();
        chain.update(bytes);
        chain.digest()
    }

    /// A file of `bytes`, and a time before it was made.
    fn file_of(dir: &tempfile::TempDir, bytes: &[u8]) -> (File, Option<DateTime<Utc>>) {
        let path = dir.path().join("a");
        std::fs::write(&path, bytes).unwrap();
        let file = File::open(path).unwrap();
        let born = continuity::born(&file).expect("a birth time");
        (file, Some(born - chrono::Duration::seconds(60)))
    }

    fn read_of(
        seen: Option<DateTime<Utc>>,
        from: u64,
        below: Option<(u64, PrefixDigest)>,
    ) -> ReadOf<'static> {
        ReadOf {
            path: "a",
            seen,
            begins: (seen, from),
            below,
        }
    }

    #[test]
    fn a_file_whose_times_say_new_is_told_by_the_bytes_that_were_read() {
        let dir = tempfile::tempdir().unwrap();
        // More than a block, and not a whole number of them.
        let bytes = vec![b'x'; usize::try_from(2 * BLOCK).unwrap() + 7];
        let len = bytes.len() as u64;
        let (file, seen) = file_of(&dir, &bytes);
        let files = NewFiles::default();
        let is_new = |read: ReadOf<'_>| files.born_after(&file, &read).unwrap().is_some();

        assert!(!is_new(read_of(None, 0, None)), "no ctime is known");
        assert!(!is_new(read_of(Some(Utc::now()), 0, None)), "read after");
        assert!(is_new(read_of(seen, 5, None)), "no digest is known");
        assert_eq!(files.answers(), 0, "not read");

        let half = usize::try_from(BLOCK).unwrap() + 3;
        let below = |end: usize| Some((end as u64, digest(&bytes[..end])));
        assert!(!is_new(read_of(seen, 5, below(half))));
        assert_eq!(files.answers(), 1);
        assert!(!is_new(read_of(seen, 5, None)), "by where it begins");
        assert!(is_new(read_of(seen, 6, None)), "another range");
        let earlier = seen.map(|seen| seen - chrono::Duration::seconds(1));
        assert!(is_new(read_of(earlier, 5, None)), "or another read");

        // Read on from there: with the wrong chain the digest would not fit.
        assert!(!is_new(read_of(seen, 6, below(bytes.len()))));
        // From the start again for less.
        assert!(!is_new(read_of(seen, 0, below(9))));
        assert_eq!(files.answers(), 3);
        assert!(!is_new(read_of(seen, 6, below(bytes.len()))));
        assert_eq!(files.answers(), 3, "the same question");

        let other = Some((9, digest(b"xxxx-xxxx")));
        assert!(is_new(read_of(seen, 7, other)), "other bytes");
        assert!(is_new(read_of(seen, 7, None)), "which is known too");
        let longer = Some((len + 1, digest(&[&bytes[..], b"x"].concat())));
        assert!(is_new(read_of(seen, 8, longer)), "it is shorter");
    }

    /// A range is handed back by where it begins. That is known of each range
    /// that asked, also when the answer was there for another one or for a pass.
    /// Of two that begin at the same byte the longer one says more.
    #[test]
    fn an_answer_is_known_by_the_beginning_of_each_range_that_asked() {
        let dir = tempfile::tempdir().unwrap();
        let bytes = b"one\ntwo\nthree\n";
        let (file, seen) = file_of(&dir, bytes);
        let files = NewFiles::default();
        let is_new = |from: u64, below: Option<(u64, PrefixDigest)>| {
            let read = read_of(seen, from, below);
            files.born_after(&file, &read).unwrap().is_some()
        };
        let to = |end: usize| Some((end as u64, digest(&bytes[..end])));
        let other = |end: usize| Some((end as u64, digest(&vec![b'x'; end])));

        assert!(!is_new(8, to(8)), "a pass asks from where it reads");
        assert!(is_new(4, None), "the range has not asked");
        assert!(!is_new(4, to(8)));
        assert!(!is_new(4, None), "it has now");
        assert!(!is_new(4, to(8)));
        assert_eq!(files.answers(), 2, "each one once");

        // It is not the file of the longer range, whichever asked last.
        assert!(is_new(4, other(14)));
        assert!(is_new(4, None));
        assert!(!is_new(4, to(5)));
        assert!(is_new(4, None));
        // And the other way round.
        assert!(is_new(0, other(4)));
        assert!(!is_new(0, to(14)));
        assert!(!is_new(0, None));
    }

    /// What was hashed for one question is not read again for another one that
    /// reaches further, whatever was asked in between.
    #[test]
    fn a_file_is_read_on_from_the_nearest_end_that_was_asked_about() {
        use std::os::unix::fs::FileExt;
        let dir = tempfile::tempdir().unwrap();
        let bytes = b"one\ntwo\nthree\n";
        let (file, seen) = file_of(&dir, bytes);
        let files = NewFiles::default();
        let is_new = |end: usize| {
            let read = read_of(seen, 0, Some((end as u64, digest(&bytes[..end]))));
            files.born_after(&file, &read).unwrap().is_some()
        };
        for end in [8, 14, 4] {
            assert!(!is_new(end), "{end}");
        }
        // The test sees by these bytes what is read again.
        let writer = File::options().write(true).open(dir.path().join("a"));
        writer.unwrap().write_all_at(b"ONE\nTWO\n", 0).unwrap();
        assert!(!is_new(9), "read from byte 8, not from byte 4");
        assert!(is_new(3), "nothing is hashed below it");
    }

    /// Another file is not what the last one was hashed to.
    #[test]
    fn each_file_is_hashed_from_its_own_start() {
        let files = NewFiles::default();
        for bytes in [b"one\ntwo\n", b"ONE\nTWO\n"] {
            let dir = tempfile::tempdir().unwrap();
            let (file, seen) = file_of(&dir, bytes);
            for end in [4, 8] {
                let below = Some((end as u64, digest(&bytes[..end])));
                let born = files.born_after(&file, &read_of(seen, 0, below)).unwrap();
                assert_eq!(born, None, "{end}");
            }
        }
        assert_eq!(files.answers(), 4);
    }

    /// An error is not an answer, and what was hashed before it is kept.
    #[test]
    fn a_file_that_cannot_be_read_is_not_taken_for_a_new_one() {
        let dir = tempfile::tempdir().unwrap();
        let (_, seen) = file_of(&dir, b"one\n");
        // A directory opens, and does not read.
        let file = File::open(dir.path()).unwrap();
        let files = NewFiles::default();
        let read = read_of(seen, 0, Some((4, digest(b"one\n"))));
        assert!(continuity::made_after(&file, seen), "the control");
        files.born_after(&file, &read).unwrap_err();
        assert_eq!(files.answers(), 0);
        let known = files.0.lock().unwrap();
        let stopped = known.stopped.as_ref().map(|(_, chain)| chain.pos());
        assert_eq!(stopped, Some(0));
    }

    #[test]
    fn the_oldest_answer_goes_first() {
        let dir = tempfile::tempdir().unwrap();
        let (file, seen) = file_of(&dir, b"one\n");
        let files = NewFiles::default();
        let ask = |from: u64| {
            // Different digests, or each would be the same question.
            let below = Some((4, digest(&from.to_be_bytes()[4..])));
            files
                .born_after(&file, &read_of(seen, from, below))
                .unwrap();
        };
        for from in 0..=MAX_ANSWERS as u64 {
            ask(from);
        }
        assert_eq!(files.answers(), MAX_ANSWERS);
        let known = files.0.lock().unwrap();
        let begin = |answer: Option<&Answer>| answer.map(|answer| answer.begins.1);
        assert_eq!(begin(known.answers.front()), Some(1));
        assert_eq!(begin(known.answers.back()), Some(MAX_ANSWERS as u64));
    }
}

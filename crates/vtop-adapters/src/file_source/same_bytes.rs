//! Which committed rows of other paths and files archived the bytes of a file.
//!
//! A file that was renamed or copied (`copytruncate`) is read on where its
//! original was archived to, so its own path has no row of the bytes below.
//! Before it is deleted, the store is asked for the objects of the rows that
//! do ([`super::FileSource::archives_to_ask`]).

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, ErrorKind};
use std::iter::Peekable;
use std::vec::IntoIter;

use vtop_core::checksum::{sha256_from_hex, PrefixChain};
use vtop_core::types::{ContentFingerprint, PrefixDigest, ProgressMarker};

use super::inode_of;
use crate::continuity;

/// How much of a file is read at once to hash it.
const READ: u64 = 1 << 20;

/// An open file whose bytes are held against what rows recorded. Blocking.
pub struct SameBytes {
    file: File,
    head: Vec<u8>,
    /// The digest of the bytes below an offset, for each one asked for.
    digests: HashMap<u64, PrefixDigest>,
}

impl SameBytes {
    /// The regular file at `path`, if it is the one with `inode`.
    pub fn open(path: &str, inode: u64) -> io::Result<Self> {
        let file = continuity::open_regular(path.as_ref())?;
        if inode_of(&file.metadata()?) != Some(inode) {
            return Err(io::Error::other("another file is at the path now"));
        }
        let head = continuity::read_at_most(&file, 0, ContentFingerprint::MAX_LEN as u64)?;
        Ok(Self {
            file,
            head,
            digests: HashMap::new(),
        })
    }

    /// Whether the file has the first page that the row ending at `end`
    /// recorded, and the page that ends where the row does. With the inode this
    /// is what a renamed file is recognised by. An inode number alone is not:
    /// a file on another filesystem can have the same one. `None` if the row
    /// has no such page to compare.
    pub fn has_pages_of(&self, end: &ProgressMarker) -> io::Result<Option<bool>> {
        let ProgressMarker::File {
            end_byte,
            content_fingerprint: Some(content),
            tail_fingerprint,
            ..
        } = end
        else {
            return Ok(None);
        };
        if !content.matches_head(&self.head) {
            return Ok(Some(false));
        }
        let Some(tail) = tail_fingerprint else {
            return Ok(None);
        };
        let from = end_byte.saturating_sub(tail.len);
        let page = continuity::read_at_most(&self.file, from, end_byte - from)?;
        Ok(Some(tail.matches_bytes(&page)))
    }

    /// Whether every byte of the file below the row's end is what the row
    /// recorded. That is how a copy is recognised, which has another inode.
    /// Reads the file up to there, once for each end.
    pub fn has_digest_of(&mut self, end: &ProgressMarker) -> io::Result<bool> {
        let ProgressMarker::File {
            end_byte,
            prefix_digest: Some(recorded),
            ..
        } = end
        else {
            return Ok(false);
        };
        if self.has_pages_of(end)? == Some(false) {
            return Ok(false);
        }
        if !self.digests.contains_key(end_byte) {
            let mut chain = PrefixChain::new();
            while chain.pos() < *end_byte {
                let want = READ.min(end_byte - chain.pos());
                let bytes = continuity::read_at_most(&self.file, chain.pos(), want)?;
                if bytes.is_empty() {
                    return Err(ErrorKind::UnexpectedEof.into());
                }
                chain.update(&bytes);
            }
            self.digests.insert(*end_byte, chain.digest());
        }
        Ok(self.digests.get(end_byte) == Some(recorded))
    }
}

/// A file that is held against what several rows recorded of all bytes below their
/// ends, in one read of it from its start.
pub struct EveryEnd {
    file: File,
    chain: PrefixChain,
    /// Where the rows end, and the SHA-256 that each recorded
    /// ([`PrefixDigest::sha256`]).
    ends: Peekable<IntoIter<(u64, [u8; 32])>>,
}

/// How far [`EveryEnd::go_on`] came.
#[derive(Debug, PartialEq, Eq)]
pub enum EndsHeld {
    /// All ends that were read up to hold, and there are more.
    NotYet,
    /// The file has what every row recorded.
    All,
    /// It has other bytes below this end, and what is recorded below the ends
    /// before it.
    OtherBelow(u64),
}

impl EveryEnd {
    /// Of the regular file at `path`, if it is the one with `inode`. The `ends` go up,
    /// each with its SHA-256. Blocking.
    pub fn open(path: &str, inode: u64, ends: Vec<(u64, [u8; 32])>) -> io::Result<Self> {
        Ok(Self {
            file: SameBytes::open(path, inode)?.file,
            chain: PrefixChain::new(),
            ends: ends.into_iter().peekable(),
        })
    }

    /// Read on, `most` bytes and one read more at the most. Blocking.
    pub fn go_on(&mut self, most: u64) -> io::Result<EndsHeld> {
        let until = self.chain.pos().saturating_add(most);
        while let Some((end, recorded)) = self.ends.peek() {
            let at = self.chain.pos();
            if at == *end {
                if sha256_from_hex(&self.chain.digest().sha256) != Some(*recorded) {
                    return Ok(EndsHeld::OtherBelow(at));
                }
                self.ends.next();
                continue;
            }
            if at >= until {
                return Ok(EndsHeld::NotYet);
            }
            let bytes = continuity::read_at_most(&self.file, at, READ.min(end - at))?;
            if bytes.is_empty() {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            self.chain.update(&bytes);
        }
        Ok(EndsHeld::All)
    }
}

/// The first page of a file, to tell the rows of others by, without a read for
/// each row.
pub struct FirstPage {
    head: Vec<u8>,
    /// Its fingerprint, for each length a row recorded one of.
    known: HashMap<u64, Option<ContentFingerprint>>,
}

impl FirstPage {
    /// Of the regular file at `path`, if it is the one with `inode`. Blocking.
    pub fn of(path: &str, inode: u64) -> io::Result<Self> {
        Ok(Self {
            head: SameBytes::open(path, inode)?.head,
            known: HashMap::new(),
        })
    }

    /// What a row records of it now. `None` for an empty file.
    pub fn fingerprint(&self) -> Option<ContentFingerprint> {
        ContentFingerprint::of(&self.head)
    }

    /// Whether the row that ends with `end` recorded this first page. `None`
    /// if it recorded none.
    pub fn matches(&mut self, end: &ProgressMarker) -> Option<bool> {
        let ProgressMarker::File {
            content_fingerprint: Some(recorded),
            ..
        } = end
        else {
            return None;
        };
        let head = &self.head;
        let ours = self.known.entry(recorded.len).or_insert_with(|| {
            let len = usize::try_from(recorded.len).ok()?;
            ContentFingerprint::of(head.get(..len)?)
        });
        Some(ours.as_ref() == Some(recorded))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    /// The marker of a row that archived `text` up to `end`.
    fn row(text: &[u8], end: usize) -> ProgressMarker {
        let mut chain = PrefixChain::new();
        chain.update(&text[..end]);
        ProgressMarker::File {
            path: "/old".into(),
            inode: Some(1),
            start_byte: 0,
            end_byte: end as u64,
            file_size: text.len() as u64,
            mtime: String::new(),
            content_fingerprint: ContentFingerprint::of(text),
            tail_fingerprint: ContentFingerprint::of_tail(&text[..end]),
            ctime: None,
            prefix_digest: Some(chain.digest()),
            born: None,
        }
    }

    #[test]
    fn a_file_is_held_to_the_digests_of_many_rows_in_one_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a").display().to_string();
        let len = 3 * READ as usize + 9_000;
        let text: Vec<u8> = (0..len).map(|n| (n % 251) as u8).collect();
        std::fs::write(&path, &text).unwrap();
        let inode = inode_of(&std::fs::metadata(&path).unwrap()).unwrap();
        let ends = |of: &[u8]| -> Vec<(u64, [u8; 32])> {
            let ends = [100, READ as usize, 2 * READ as usize + 7, len - 1];
            let digest = |end| sha256_from_hex(&row(of, end).prefix_digest().unwrap().sha256);
            ends.map(|end| (end as u64, digest(end).unwrap())).into()
        };
        let mut other = text.clone();
        other[READ as usize + 5] ^= 1;
        let open = |of: &[u8]| EveryEnd::open(&path, inode, ends(of)).unwrap();

        assert!(EveryEnd::open(&path, inode + 1, ends(&text)).is_err());
        assert_eq!(open(&text).go_on(u64::MAX).unwrap(), EndsHeld::All);
        let below = EndsHeld::OtherBelow(2 * READ + 7);
        assert_eq!(open(&other).go_on(u64::MAX).unwrap(), below);
        // A little at a time comes to the same, and reads nothing twice.
        for (of, last) in [(&text, EndsHeld::All), (&other, below)] {
            let mut file = open(of);
            let mut reads = Vec::new();
            loop {
                let held = file.go_on(1).unwrap();
                reads.push(file.chain.pos());
                if held != EndsHeld::NotYet {
                    assert_eq!(held, last);
                    break;
                }
            }
            assert!(reads.len() > 2, "{reads:?}");
            assert!(reads.is_sorted(), "{reads:?}");
        }
        // It is shorter by now.
        let mut file = open(&text);
        std::fs::write(&path, &text[..5_000]).unwrap();
        let short = file.go_on(u64::MAX).unwrap_err();
        assert_eq!(short.kind(), ErrorKind::UnexpectedEof);
    }

    #[test]
    fn a_row_is_held_to_the_pages_and_to_every_byte() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a").display().to_string();
        let text: Vec<u8> = (0..20_000u32).map(|n| (n % 251) as u8).collect();
        std::fs::write(&path, &text).unwrap();
        let inode = inode_of(&std::fs::metadata(&path).unwrap()).unwrap();
        assert!(SameBytes::open(&path, inode + 1).is_err());
        let mut file = SameBytes::open(&path, inode).unwrap();
        let mut first = FirstPage::of(&path, inode).unwrap();

        let changed = |at: usize| {
            let mut other = text.clone();
            other[at] ^= 1;
            other
        };
        for (case, archived, pages, digest) in [
            ("the same bytes", text.clone(), true, true),
            ("other bytes above the end", changed(15_000), true, true),
            ("another first page", changed(0), false, false),
            ("another page at the end", changed(14_999), false, false),
            ("other bytes between the pages", changed(7_000), true, false),
        ] {
            let row = row(&archived, 15_000);
            assert_eq!(file.has_pages_of(&row).unwrap(), Some(pages), "{case}");
            assert_eq!(file.has_digest_of(&row).unwrap(), digest, "{case}");
            let same_first = case != "another first page";
            assert_eq!(first.matches(&row), Some(same_first), "{case}");
        }

        // A row above the file's end, and rows of old releases.
        let longer = [text.clone(), vec![7; 9_000]].concat();
        let above = row(&longer, 29_000);
        assert_eq!(file.has_pages_of(&above).unwrap(), Some(false));
        let mut bare = row(&text, 15_000).with_prefix_digest(None);
        assert!(!file.has_digest_of(&bare).unwrap());
        if let ProgressMarker::File {
            tail_fingerprint, ..
        } = &mut bare
        {
            *tail_fingerprint = None;
        }
        assert_eq!(file.has_pages_of(&bare).unwrap(), None);
    }
}

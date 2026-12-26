//! Before `delete_after_commit` deletes a file, its bytes are held against
//! those that were archived.
//!
//! A file can be written out of order: a download in several streams, a copy
//! that sets the length first, a client whose writes arrive late over a
//! network. A read passes over the part that is not written yet and gets NUL
//! bytes, and those are archived. The part is filled later, and nothing sees
//! it: the file has the same inode and length, the same first page and the same
//! page where the reads stopped, and its times are compared with those of the
//! LAST read. The file is then the only copy of that part.
//!
//! Every batch records a digest of all bytes below its end as they were read
//! ([`PrefixChain`]). So the file is read once more, from its start to there,
//! and hashed in the same way.

use std::fs::File;
use std::time::Instant;

use vtop_core::checksum::PrefixChain;

use super::SeededDigest;
use crate::continuity;

/// How much is read at once. A process that opens the file meanwhile waits for
/// one such read: the delete holds a lease on the file, which is looked at after
/// each.
pub(super) const READ: u64 = 1 << 20;

/// What a file is held against, and how far that has come.
#[derive(Debug, Clone)]
pub(super) struct Bytes {
    /// The digest of the file's bytes as they were read. `None` if the batch
    /// that ends where the file does has none.
    pub(super) archived: Option<SeededDigest>,
    /// The bytes of the file that earlier attempts hashed. None of them has
    /// changed since if the file's times have not, which each attempt compares
    /// first, on a filesystem that [`shows_every_write`].
    pub(super) hashed: Option<Box<PrefixChain>>,
}

impl Bytes {
    pub(super) fn new(archived: Option<SeededDigest>) -> Self {
        Self {
            archived,
            hashed: None,
        }
    }

    /// How many bytes earlier attempts have hashed.
    pub(super) fn done(&self) -> u64 {
        self.hashed.as_ref().map_or(0, |hashed| hashed.pos())
    }
}

/// For how long one attempt hashes.
#[derive(Debug, Clone, Copy)]
pub(super) enum Time {
    /// One [`READ`].
    OneRead,
    /// One [`READ`] at least, and no more once it is that late.
    Until(Instant),
    /// To the end.
    All,
}

/// Whether every write to `file` moves its ctime, so that what an attempt hashed
/// holds for the next one if that has not moved.
///
/// A write through a mapping (`mmap`) moves it when the kernel sees the page
/// written to, and on a filesystem in memory it need not see that: a page that
/// was read through the mapping first is written to unseen. A process can open,
/// write and close the file like that between two attempts. During one it cannot,
/// on Linux: the lease is only there while no process has the file mapped. An
/// overlay is the exception ([`crate::write_lease`]): a write through a mapping
/// whose descriptor is closed is seen there by the ctime alone, and not at all
/// if the upper directory is in memory.
pub(super) fn shows_every_write(file: &File) -> bool {
    #[cfg(target_os = "linux")]
    {
        // Not known: hashed in one attempt, which is safe everywhere.
        rustix::fs::fstatfs(file)
            .is_ok_and(|found| kind_shows_every_write(found.f_type as u64 as u32))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
        true
    }
}

/// [`shows_every_write`] for a filesystem of this type (`linux/magic.h`). An
/// overlay has a type of its own, whatever its upper directory is on. That can
/// be memory, so none is trusted.
#[cfg(any(target_os = "linux", test))]
pub(super) fn kind_shows_every_write(kind: u32) -> bool {
    const TMPFS: u32 = 0x0102_1994;
    const RAMFS: u32 = 0x8584_58f6;
    const OVERLAY: u32 = 0x794c_7630;
    ![TMPFS, RAMFS, OVERLAY].contains(&kind)
}

/// The inode of a file and the byte at which a test has it fail to be read.
#[cfg(test)]
pub(super) static UNREADABLE: std::sync::Mutex<Vec<(u64, u64)>> = std::sync::Mutex::new(Vec::new());

fn read(file: &File, at: u64, len: u64) -> std::io::Result<Vec<u8>> {
    #[cfg(test)]
    if let Some(inode) = super::inode_of(&file.metadata()?) {
        if UNREADABLE.lock().unwrap().contains(&(inode, at)) {
            return Err(std::io::Error::other("a bad block"));
        }
    }
    continuity::read_at_most(file, at, len)
}

/// What an attempt came to.
#[derive(Debug)]
pub(super) enum Compared {
    /// The file holds what was archived.
    Same,
    /// It holds other bytes.
    Other,
    /// It ends at this byte, before the archived end.
    EndsAt(u64),
    /// It cannot be read at this byte.
    Unreadable(u64, std::io::Error),
    /// A process opened it.
    Opened,
    /// The time was over before its end was reached.
    NotYet,
}

/// Hash `file` up to `end`, from where `hashed` stands, and compare it with
/// `archived`, for as long as there is `time`. `hashed` then stands where the
/// next attempt can go on, whatever came of this one. `opened` says whether a
/// process has opened the file since the lease on it was taken: it can write to
/// the file only when the lease is given back, so what was read before counts.
/// Blocking.
pub(super) fn compare(
    file: &File,
    end: u64,
    archived: SeededDigest,
    hashed: &mut PrefixChain,
    time: Time,
    opened: impl Fn() -> bool,
) -> Compared {
    while hashed.pos() < end {
        let at = hashed.pos();
        match read(file, at, READ.min(end - at)) {
            Ok(bytes) if bytes.is_empty() => return Compared::EndsAt(at),
            Ok(bytes) => hashed.update(&bytes),
            Err(error) => return Compared::Unreadable(at, error),
        }
        if opened() {
            return Compared::Opened;
        }
        let over = match time {
            Time::OneRead => true,
            Time::Until(until) => Instant::now() >= until,
            Time::All => false,
        };
        if over && hashed.pos() < end {
            return Compared::NotYet;
        }
    }
    if SeededDigest::of(&hashed.digest()) == Some(archived) {
        Compared::Same
    } else {
        Compared::Other
    }
}

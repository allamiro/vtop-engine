//! Has the file under a cursor changed since the cursor last read it?
//!
//! The byte-offset adapters (file, syslog spool) keep one read position per
//! PATH. That position only means something for the file it was taken from.
//! Log rotation breaks the assumption in two ways:
//!
//! - **Rotation by rename or replace.** A different file (a different inode)
//!   now lives at the path. The old position points into a file that is no
//!   longer there, and applying it to the new one skips its first bytes — or,
//!   when the new file is shorter, reads nothing at all until it grows past
//!   the old position, then starts in the middle of a line.
//! - **Truncation** (an in-place truncate, or `copytruncate`). The inode is
//!   the same, but the file is now shorter than the read position.
//!
//! - **Replacement at the same inode** (#578). A filesystem can hand a freed
//!   inode number to the next file created, and a file can be rewritten in
//!   place (a `copytruncate` that regrows before the next read). When the new
//!   content is already at least as long as the old read position, inode and
//!   length both agree with the old file. Its first bytes do not: a read
//!   fingerprints the file's first page ([`ContentFingerprint`]) and the next
//!   read checks it.
//! - **A new file with the inode and both pages of the old one.** It was made
//!   after the last read ([`made_after`]), which only the file source looks at,
//!   and has other bytes between the pages ([`crate::new_file`]).
//! - **A rewrite that keeps the first page** (#620). A fixed header longer
//!   than a page, a file restored from a copy, or a reused inode whose new
//!   file starts like the old one agrees with the first-page fingerprint
//!   too. The bytes just below the read position do not: a read also
//!   fingerprints the page that ENDS where it stopped ([`Tail`]), and the
//!   next read checks the file still holds it there.
//!
//! In every case the right move for the NEW content is to read it from byte
//! zero. What this module decides is only whether a discontinuity happened;
//! the adapters decide what to do about their cursors.

use std::io::Read;
use std::num::NonZeroU16;
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use vtop_core::types::ContentFingerprint;

/// A change of identity or length under a read position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Discontinuity {
    /// A different file now lives at the path.
    Rotated { from: u64, to: u64 },
    /// The same file, now shorter than the read position (`read_byte`) or than
    /// the length the cursor last observed (`observed`, 0 when it knows none).
    Truncated {
        read_byte: u64,
        observed: u64,
        size: u64,
    },
    /// The same inode, no shorter, but its first `len` bytes are not the ones
    /// the cursor last read (#578).
    Replaced { len: u64 },
    /// The same inode, no shorter, the same first bytes, but the `len` bytes
    /// that end at byte `end` are not the ones the cursor last read there
    /// (#620): rewritten in place, or a reused inode with the same first page.
    Rewritten { end: u64, len: u64 },
    /// A new file at the same inode, `born` after the cursor's last read of the
    /// old one, with the same bytes in both places ([`crate::new_file`]).
    Remade { born: DateTime<Utc> },
    /// The same inode, no shorter, the same first bytes, but made at another
    /// time than the file the cursor last read. Of a spool: its rows have no
    /// hash of what lies behind the first page.
    MadeAgain {
        from: DateTime<Utc>,
        to: DateTime<Utc>,
        /// It has not the line that was read last where that was: it is another
        /// file, whatever the times are worth.
        has_other_bytes: bool,
    },
}

impl std::fmt::Display for Discontinuity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Discontinuity::Rotated { from, to } => write!(
                f,
                "file replaced (inode {from} -> {to}); the new file is read from byte 0"
            ),
            Discontinuity::Truncated {
                read_byte,
                observed,
                size,
            } => write!(
                f,
                "file truncated (length {size} is below the read position {read_byte} \
                 or the length last observed, {observed}); it is read from byte 0"
            ),
            Discontinuity::Replaced { len } => write!(
                f,
                "file content replaced at the same inode (its first {len} bytes changed); \
                 the new file is read from byte 0"
            ),
            Discontinuity::Rewritten { end, len } => write!(
                f,
                "file content rewritten at the same inode (the {len} bytes before byte {end} \
                 changed, though its first page did not); the new file is read from byte 0"
            ),
            Discontinuity::Remade { born } => write!(
                f,
                "file replaced at the same inode (made at {born}, after the last read of the old \
                 one, whose first and last bytes it has); the new file is read from byte 0"
            ),
            Discontinuity::MadeAgain { from, to, .. } => write!(
                f,
                "file replaced at the same inode (this one was made at {to}, the one that was read \
                 at {from}, and their first bytes are the same); the new file is read from byte 0"
            ),
        }
    }
}

/// What a cursor last observed of its file: the identity and the length the
/// last read saw. An append-only file never gets shorter, so the length is
/// evidence in its own right, independent of how far the cursor has read.
/// Nor does it change its first bytes, so `content` - the fingerprint the
/// last read took, `None` when it knows none - is evidence too (#578).
///
/// `tail` is the same evidence for the bytes BELOW the read position (#620):
/// an append never changes them either.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observed {
    pub inode: Option<u64>,
    pub size: u64,
    pub content: Option<ContentFingerprint>,
    pub tail: Option<Tail>,
    /// Its ctime at that read, for [`made_after`]. The spool source keeps none.
    pub ctime: Option<DateTime<Utc>>,
    /// When it was made, for [`made_again`]. The file source keeps none.
    pub born: Option<DateTime<Utc>>,
}

/// The fingerprint of the bytes that end at `end` (#620): what a read saw
/// just below the position it stopped at. The bytes it covers are
/// `end - fingerprint.len .. end`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tail {
    pub end: u64,
    pub fingerprint: ContentFingerprint,
}

impl Tail {
    /// The tail a marker ending at `end` records, if it records one.
    pub fn at(end: u64, fingerprint: Option<ContentFingerprint>) -> Option<Self> {
        fingerprint.map(|fingerprint| Self { end, fingerprint })
    }
}

/// A [`ContentFingerprint`] as a cursor keeps it. The engine has a cursor for
/// every file, and the digest as text is an allocation of its own (#736).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Page {
    len: NonZeroU16,
    sha256: [u8; 32],
}

impl Page {
    /// `None` for a fingerprint no writer produces
    /// ([`ContentFingerprint::is_plausible`]). Callers rely on the readers of
    /// the ledger and of the markers, which drop those before they get here:
    /// unknown is not the safe answer everywhere. If one did get here,
    /// `DeleteCandidate::proves` would judge a file whose tail was dropped by
    /// its inode and first page alone, and a file whose seed page was dropped
    /// would be read on from its offset, where a mismatch has it read from
    /// byte 0.
    pub fn of(fingerprint: &ContentFingerprint) -> Option<Self> {
        if !fingerprint.is_plausible() {
            return None;
        }
        Some(Self {
            len: NonZeroU16::new(u16::try_from(fingerprint.len).ok()?)?,
            sha256: digest_of(&fingerprint.sha256)?,
        })
    }

    /// The fingerprint as a marker records it.
    pub fn fingerprint(&self) -> ContentFingerprint {
        ContentFingerprint {
            len: u64::from(self.len.get()),
            sha256: hex::encode(self.sha256),
        }
    }
}

/// The 32 bytes of a SHA-256 written as hex.
pub(crate) fn digest_of(text: &str) -> Option<[u8; 32]> {
    let mut digest = [0u8; 32];
    hex::decode_to_slice(text, &mut digest).ok()?;
    Some(digest)
}

/// The two pages a cursor knows a file by: its first (#578), and the one that
/// ends at a position in it (#620). Side by side because each `Option<Tail>`
/// of its own would pad 34 bytes to 48.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Pages {
    content: Option<Page>,
    tail: Option<Page>,
    /// Where `tail` ends; 0 without one.
    tail_end: u64,
}

impl Pages {
    pub fn new(content: Option<&ContentFingerprint>, tail: Option<&Tail>) -> Self {
        let mut pages = Self::default();
        pages.set_content(content);
        pages.set_tail(tail);
        pages
    }

    pub fn set_content(&mut self, content: Option<&ContentFingerprint>) {
        self.content = content.and_then(Page::of);
    }

    pub fn set_tail(&mut self, tail: Option<&Tail>) {
        self.tail = tail.and_then(|tail| Page::of(&tail.fingerprint));
        self.tail_end = self.tail.and(tail).map_or(0, |tail| tail.end);
    }

    pub fn content(&self) -> Option<ContentFingerprint> {
        self.content.as_ref().map(Page::fingerprint)
    }

    pub fn tail(&self) -> Option<Tail> {
        Tail::at(self.tail_end, self.tail.as_ref().map(Page::fingerprint))
    }
}

/// Decide whether `read_byte` can still be applied to the file now at the
/// path.
///
/// `last_seen` is what the cursor last observed (`None` for a cursor that has
/// not read yet); `current_*` come from the OPEN descriptor the next read will
/// use (`fstat`), never from a second path lookup that could describe a
/// replacement. An unknown inode on either side (`None`: a platform without
/// inodes, a cursor that has not read yet, a legacy marker) can never prove a
/// rotation — it falls through to the length tests, which need no identity.
///
/// Truncation is judged two ways. A file shorter than `read_byte` plainly
/// cannot hold the position. But a cursor that is BEHIND the end of the file
/// (a bounded read of a backlog, or a partial last line) has a `read_byte`
/// much smaller than the length it last saw, and a truncation that leaves the
/// file longer than `read_byte` but shorter than before would pass the first
/// test and resume in the middle of new content. So a file now shorter than
/// the length the cursor last saw is a truncation too.
///
/// Neither test sees a replacement that keeps the inode and is already as
/// long as the old file (#578), so `current_head` - the file's first bytes,
/// read through the same descriptor ([`read_head`]) - is checked against the
/// fingerprint the cursor last took. A cursor with none (a legacy seed, a
/// file that was empty) cannot prove a replacement this way, exactly as an
/// unknown inode cannot prove a rotation.
///
/// Nor does the first page see a rewrite that keeps it (#620): that is
/// [`check_tail`], made only when this finds nothing.
pub fn check(
    last_seen: Option<&Observed>,
    current_inode: Option<u64>,
    current_size: u64,
    current_head: &[u8],
    read_byte: u64,
) -> Option<Discontinuity> {
    if let Some(Observed {
        inode: Some(from), ..
    }) = last_seen
    {
        if let Some(to) = current_inode {
            if *from != to {
                return Some(Discontinuity::Rotated { from: *from, to });
            }
        }
    }
    let shrunk_below = last_seen.map_or(0, |seen| seen.size);
    if current_size < read_byte.max(shrunk_below) {
        return Some(Discontinuity::Truncated {
            read_byte,
            observed: shrunk_below,
            size: current_size,
        });
    }
    if let Some(content) = last_seen.and_then(|seen| seen.content.as_ref()) {
        if !content.matches_head(current_head) {
            return Some(Discontinuity::Replaced { len: content.len });
        }
    }
    None
}

/// Whether two files with one inode number were made at different times. False
/// when one of the times is not known.
pub(crate) fn is_other_birth(one: Option<DateTime<Utc>>, other: Option<DateTime<Utc>>) -> bool {
    one.zip(other).is_some_and(|(one, other)| one != other)
}

/// The test of a spool that [`check`] cannot make: a new file with the inode
/// number and the first page of the old one, and no shorter. `born` is when the
/// file that is open now was made. The bytes are for the caller to compare
/// ([`check_tail`]).
pub(crate) fn made_again(
    last_seen: Option<&Observed>,
    born: Option<DateTime<Utc>>,
) -> Option<Discontinuity> {
    let (from, to) = (last_seen?.born?, born?);
    (from != to).then_some(Discontinuity::MadeAgain {
        from,
        to,
        has_other_bytes: false,
    })
}

/// The test [`check`] cannot make (#620): a rewrite that kept the first page.
/// `current_tail` is what the file now holds where the cursor's [`Tail`] was
/// taken, read through the descriptor the next read uses
/// ([`read_ending_at`]); a file too short to hold it yields fewer bytes,
/// which never match. A cursor with no tail (a legacy seed, a read that
/// ended at byte 0) proves nothing this way.
///
/// Separate from [`check`] so the tail is read only once the other tests have
/// passed: reading it can fail, and a failure must not take a rotation,
/// truncation or replacement those tests had already found with it (review
/// of #632).
pub fn check_tail(last_seen: Option<&Observed>, current_tail: &[u8]) -> Option<Discontinuity> {
    if let Some(tail) = last_seen.and_then(|seen| seen.tail.as_ref()) {
        if !tail.fingerprint.matches_bytes(current_tail) {
            return Some(Discontinuity::Rewritten {
                end: tail.end,
                len: tail.fingerprint.len,
            });
        }
    }
    None
}

/// Whether a commit's range still ends in the bytes it read (#620): the file
/// now at the path holds, below the range's `end_byte`, the bytes its
/// marker fingerprinted there. `current_tail` is what the file holds there
/// now ([`probe_with_tail`]); a marker with no tail (a legacy row, a range
/// ending at byte 0) is judged by the other tests alone.
pub fn tail_is_current(marker_tail: Option<&ContentFingerprint>, current_tail: &[u8]) -> bool {
    marker_tail.is_none_or(|tail| tail.matches_bytes(current_tail))
}

/// Up to `len` bytes of an open file that end at byte `end` - fewer when the
/// file is shorter than `end`, so a fingerprint of `len` bytes cannot match
/// them. Leaves the descriptor at an arbitrary position; the caller seeks
/// before reading on.
pub async fn read_ending_at(
    file: &mut tokio::fs::File,
    end: u64,
    len: u64,
) -> std::io::Result<Vec<u8>> {
    let from = end.saturating_sub(len);
    file.seek(std::io::SeekFrom::Start(from)).await?;
    let mut bytes = Vec::with_capacity(
        usize::try_from(end - from)
            .unwrap_or(0)
            .min(ContentFingerprint::MAX_LEN),
    );
    (&mut *file)
        .take(end - from)
        .read_to_end(&mut bytes)
        .await?;
    Ok(bytes)
}

/// The first bytes of an open file, up to [`ContentFingerprint::MAX_LEN`]:
/// what [`check`] compares and a marker fingerprints. Leaves the descriptor
/// at an arbitrary position; the caller seeks before reading on.
pub async fn read_head(file: &mut tokio::fs::File) -> std::io::Result<Vec<u8>> {
    file.seek(std::io::SeekFrom::Start(0)).await?;
    let mut head = Vec::with_capacity(ContentFingerprint::MAX_LEN);
    (&mut *file)
        .take(ContentFingerprint::MAX_LEN as u64)
        .read_to_end(&mut head)
        .await?;
    Ok(head)
}

/// Open `path` for reading, only if it is a regular file.
///
/// A source's file can be swapped, between the engine's looks at it, for a
/// FIFO or a device by anyone who can write in its directory. An ordinary
/// open of a FIFO with no writer blocks until one appears, and the engine
/// opens files on its commit path and its read pipeline, so one swap would
/// stop archiving for the source. The open here does not wait (`O_NONBLOCK`,
/// which a regular file ignores), and the descriptor is judged before it is
/// handed back: anything but a regular file is an error.
pub(crate) fn open_regular(path: &std::path::Path) -> std::io::Result<std::fs::File> {
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32)
            .open(path)?
    };
    #[cfg(not(unix))]
    let file = std::fs::File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{} is not a regular file", path.display()),
        ));
    }
    Ok(file)
}

/// [`open_regular`] on tokio's blocking pool, where `tokio::fs::File::open`
/// ran the open it replaces. `O_NONBLOCK` stops a FIFO from holding the open;
/// it does not make a regular file's open or `fstat` asynchronous, and a slow
/// or stalled filesystem would otherwise hold the executor thread that polls
/// the read pipeline's other files (`buffer_unordered`).
pub(crate) async fn open_regular_async(path: &std::path::Path) -> std::io::Result<tokio::fs::File> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || open_regular(&path))
        .await
        .map_err(|e| std::io::Error::other(vtop_core::task_ended(e.is_panic(), &e)))?
        .map(tokio::fs::File::from_std)
}

/// A file's mtime; `None` when the filesystem reports none, or one that
/// chrono cannot hold (past the year 262142, as microseconds passed for
/// seconds give). `DateTime::from` panics on such a time, which would stop
/// the engine at every pass and every start until the file is found.
pub(crate) fn modified(md: &std::fs::Metadata) -> Option<DateTime<Utc>> {
    in_utc(md.modified().ok()?)
}

/// When `file` was made. `None` where the platform or the filesystem does not
/// say: NFS, some FUSE mounts, ext4 with 128-byte inodes.
pub(crate) fn born(file: &std::fs::File) -> Option<DateTime<Utc>> {
    #[cfg(test)]
    if NO_BIRTH_TIME.get() {
        return None;
    }
    birth_time(file)
}

/// When the open `file` was made, for the marker of a read: `md` is its
/// metadata, asked for just before. That was the request that can wait for a
/// server, so this one answers from what the kernel has and does not block.
pub(crate) fn born_beside(file: &tokio::fs::File, md: &std::fs::Metadata) -> Option<DateTime<Utc>> {
    #[cfg(test)]
    if NO_BIRTH_TIME.get() {
        return None;
    }
    #[cfg(target_os = "linux")]
    let born = {
        use rustix::fs::AtFlags;
        let _ = md;
        // `union`, as `|` would be no different from `^` here.
        let how = AtFlags::EMPTY_PATH.union(AtFlags::STATX_DONT_SYNC);
        statx_birth_time(file, c"", how)
    };
    #[cfg(not(target_os = "linux"))]
    let born = {
        let _ = file;
        md.created().ok().and_then(in_utc)
    };
    born.filter(is_a_birth)
}

/// Some filesystems give the time 0 in place of saying that they have none.
fn is_a_birth(at: &DateTime<Utc>) -> bool {
    at.timestamp() > 0
}

/// When the file at `path` was made, without opening it: `md` is its metadata,
/// asked for just before. If another file has come to the path since then, this
/// is the time of that one, and the caller sees two files that differ.
pub(crate) fn born_at(path: &std::path::Path, md: &std::fs::Metadata) -> Option<DateTime<Utc>> {
    #[cfg(test)]
    if NO_BIRTH_TIME.get() {
        return None;
    }
    #[cfg(target_os = "linux")]
    let born = {
        let _ = md;
        let how = rustix::fs::AtFlags::STATX_DONT_SYNC;
        statx_birth_time(rustix::fs::CWD, path, how)
    };
    #[cfg(not(target_os = "linux"))]
    let born = {
        let _ = path;
        md.created().ok().and_then(in_utc)
    };
    born.filter(is_a_birth)
}

/// Not `Metadata::created`: the standard library asks the kernel only when it
/// is built for glibc, and there are releases built for musl.
fn birth_time(file: &std::fs::File) -> Option<DateTime<Utc>> {
    #[cfg(target_os = "linux")]
    {
        statx_birth_time(file, c"", rustix::fs::AtFlags::EMPTY_PATH)
    }
    #[cfg(not(target_os = "linux"))]
    {
        in_utc(file.metadata().ok()?.created().ok()?)
    }
}

#[cfg(target_os = "linux")]
fn statx_birth_time(
    file: impl std::os::fd::AsFd,
    path: impl rustix::path::Arg,
    how: rustix::fs::AtFlags,
) -> Option<DateTime<Utc>> {
    use rustix::fs::StatxFlags;
    let stat = rustix::fs::statx(file, path, how, StatxFlags::BTIME).ok()?;
    if !StatxFlags::from_bits_retain(stat.stx_mask).contains(StatxFlags::BTIME) {
        return None;
    }
    DateTime::from_timestamp(stat.stx_btime.tv_sec, stat.stx_btime.tv_nsec)
}

#[cfg(test)]
thread_local! {
    /// Set by a test that wants no file to have a birth time on its thread.
    pub(crate) static NO_BIRTH_TIME: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether a file with the inode and the pages of one read before can be that
/// file, and not a new one: a filesystem gives the inode number of a deleted
/// file to the next one, and that can start with the same bytes, such as a
/// header. Those are then its own bytes all the same, to be archived under its
/// own name.
///
/// `seen` is the ctime that the read saw. A rename keeps the birth time, and no
/// change of a file moves its ctime back. So the file that was read was
/// `born` no later than `seen`, and is `changed` last no earlier. A new one was
/// made after the old one was deleted, and that after it was read. All three
/// times are of the clock that the filesystem has, so that no clock is compared
/// with another. If that one is set back, a file can fail this that is the
/// same. A new one can pass it only if it was made while the clock showed a
/// time no later than `seen` once more, and was changed again after that.
///
/// With one of the times unknown, only a full first page (`content`) counts: a
/// file that had less is read again, at most those 4 KiB. A birth at the time 0
/// is unknown too: some filesystems give it in place of saying so.
pub(crate) fn can_be_the_one_seen(
    born: Option<DateTime<Utc>>,
    changed: Option<DateTime<Utc>>,
    seen: Option<DateTime<Utc>>,
    content: &ContentFingerprint,
) -> bool {
    match (born, changed, seen) {
        (Some(born), Some(changed), Some(seen)) if is_a_birth(&born) => {
            born <= seen && seen <= changed
        }
        _ => content.len >= ContentFingerprint::MAX_LEN as u64,
    }
}

/// Whether `file` was made after the ctime of the file read before was `seen`:
/// going by its times it is a new one with that one's inode. False when one of
/// the times is not known, and for a file that was changed before it was made: a
/// clock was set back then, and `seen` can be of this file too.
///
/// The file that was read can answer yes as well: one that was made while its
/// clock was ahead, read after that was set back, and changed once it had passed
/// that time again. Where a range is given up or a position is left for this
/// answer, its bytes are compared first ([`crate::new_file`]).
///
/// This is for what is said of the old file, for a range of it that is still to
/// be archived, and for a file that is at its path as before. Whether a file is
/// read on where one at another path ended takes more
/// ([`can_be_the_one_seen`]): a doubt there has it read again, and here a doubt
/// would have it said of a file that it was lost, or read again in every pass.
pub(crate) fn made_after(file: &std::fs::File, seen: Option<DateTime<Utc>>) -> bool {
    birth_after(file, seen).is_some()
}

/// When `file` was made, if that was [`made_after`] `seen`.
pub(crate) fn birth_after(
    file: &std::fs::File,
    seen: Option<DateTime<Utc>>,
) -> Option<DateTime<Utc>> {
    let born = born(file)?;
    let changed = crate::file_source::ctime_at(&file.metadata().ok()?)?;
    is_born_after(born, changed, seen?).then_some(born)
}

/// The rule of [`made_after`]. A birth at the time 0 is unknown.
pub(crate) fn is_born_after(
    born: DateTime<Utc>,
    changed: DateTime<Utc>,
    seen: DateTime<Utc>,
) -> bool {
    is_a_birth(&born) && seen < born && born <= changed
}

fn in_utc(at: SystemTime) -> Option<DateTime<Utc>> {
    match at.duration_since(UNIX_EPOCH) {
        Ok(after) => {
            DateTime::from_timestamp(i64::try_from(after.as_secs()).ok()?, after.subsec_nanos())
        }
        Err(e) => {
            let before = e.duration();
            let secs = i64::try_from(before.as_secs()).ok()?.checked_neg()?;
            match before.subsec_nanos() {
                0 => DateTime::from_timestamp(secs, 0),
                nanos => DateTime::from_timestamp(secs.checked_sub(1)?, 1_000_000_000 - nanos),
            }
        }
    }
}

/// Paths whose lines a test makes unreadable from an offset on.
#[cfg(test)]
pub(crate) static UNREADABLE_FROM: std::sync::Mutex<Vec<(String, u64)>> =
    std::sync::Mutex::new(Vec::new());

/// What reading a line at `pos` of `path` gives in a test: `read`, or an I/O
/// error at and past the offset set in [`UNREADABLE_FROM`].
#[cfg(test)]
pub(crate) fn or_unreadable(
    path: &str,
    pos: u64,
    read: std::io::Result<usize>,
) -> std::io::Result<usize> {
    let unreadable = UNREADABLE_FROM.lock().unwrap();
    match unreadable.iter().find(|(p, _)| p == path) {
        Some((_, from)) if pos >= *from => Err(std::io::Error::other("Input/output error")),
        _ => read,
    }
}

/// The file now at `path` - its metadata and first bytes, through ONE open
/// descriptor - for judging a commit or a rewind against it. `None` when it
/// cannot be opened or read.
pub fn probe(path: &std::path::Path) -> Option<(std::fs::Metadata, Vec<u8>)> {
    probe_with_tail(path, None).map(|(metadata, head, _)| (metadata, head))
}

/// [`probe`], and - through the same descriptor - up to `len` bytes ending at
/// `end` when `tail` is `Some((end, len))`: what a marker's tail fingerprint
/// is checked against (#620). Empty when `tail` is `None`.
pub fn probe_with_tail(
    path: &std::path::Path,
    tail: Option<(u64, u64)>,
) -> Option<(std::fs::Metadata, Vec<u8>, Vec<u8>)> {
    look(path, tail).ok()
}

/// [`probe`], with when the file was made.
#[allow(clippy::type_complexity)]
pub(crate) fn probe_with_birth(
    path: &std::path::Path,
) -> Option<(std::fs::Metadata, Vec<u8>, Option<DateTime<Utc>>)> {
    let file = open_regular(path).ok()?;
    let md = file.metadata().ok()?;
    let head = read_at_most(&file, 0, ContentFingerprint::MAX_LEN as u64).ok()?;
    Some((md, head, born(&file).filter(is_a_birth)))
}

/// [`probe_with_tail`], with the error that kept it from finding out.
#[allow(clippy::type_complexity)]
pub(crate) fn look(
    path: &std::path::Path,
    tail: Option<(u64, u64)>,
) -> std::io::Result<(std::fs::Metadata, Vec<u8>, Vec<u8>)> {
    look_at(&mut open_regular(path)?, tail)
}

/// [`look`], through a descriptor that was just opened.
#[allow(clippy::type_complexity)]
pub(crate) fn look_at(
    file: &mut std::fs::File,
    tail: Option<(u64, u64)>,
) -> std::io::Result<(std::fs::Metadata, Vec<u8>, Vec<u8>)> {
    use std::io::{Seek, SeekFrom};
    let metadata = file.metadata()?;
    #[cfg(test)]
    faults::check(inode_of(&metadata).unwrap_or_default())?;
    let mut head = Vec::with_capacity(ContentFingerprint::MAX_LEN);
    (&mut *file)
        .take(ContentFingerprint::MAX_LEN as u64)
        .read_to_end(&mut head)?;
    let mut bytes = Vec::new();
    if let Some((end, len)) = tail {
        let from = end.saturating_sub(len);
        file.seek(SeekFrom::Start(from))?;
        file.take(end - from).read_to_end(&mut bytes)?;
    }
    Ok((metadata, head, bytes))
}

/// Whether a failure to open the file at a path says what is there: nothing,
/// or no regular file. Any other failure leaves it open (a closed directory,
/// no descriptor left, a mount that is away), and can pass.
pub(crate) fn settles(error: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::InvalidInput)
}

/// Makes the looks at a file fail as a mount that is away does.
#[cfg(test)]
pub(crate) mod faults {
    use std::collections::HashSet;
    use std::sync::Mutex;

    static INODES: Mutex<Option<HashSet<u64>>> = Mutex::new(None);

    /// While it lives, no look at the file `inode` finds out anything, through
    /// a path or a descriptor.
    pub(crate) struct Away(u64);

    impl Away {
        pub(crate) fn new(inode: u64) -> Self {
            let mut inodes = INODES.lock().unwrap();
            inodes.get_or_insert_with(HashSet::new).insert(inode);
            Self(inode)
        }
    }

    impl Drop for Away {
        fn drop(&mut self) {
            let mut inodes = INODES.lock().unwrap();
            inodes.get_or_insert_with(HashSet::new).remove(&self.0);
        }
    }

    pub(super) fn check(inode: u64) -> std::io::Result<()> {
        let inodes = INODES.lock().unwrap();
        if inodes.as_ref().is_some_and(|away| away.contains(&inode)) {
            // EIO: 5 on every Unix.
            return Err(std::io::Error::from_raw_os_error(5));
        }
        Ok(())
    }
}

/// What a file must be shown to be, for [`proves`]: the evidence a range's
/// marker, or a cursor, recorded of the file it read.
#[derive(Debug, Clone, Copy)]
pub struct Identity<'a> {
    pub inode: u64,
    /// First-page fingerprints (#578) the file must start with - every one
    /// of them. At least one: without a first page nothing is proven.
    pub contents: &'a [&'a ContentFingerprint],
    /// Pages the file must still hold, each ending at its offset (#620) -
    /// every one recorded.
    pub tails: &'a [&'a Tail],
    /// The length the file must have at least. An append-only file never
    /// gets shorter, so one shorter than a length it was seen at, a position
    /// read up to, or a range's end has been truncated or rewritten since.
    pub min_len: u64,
}

/// POSITIVE identity (#567, #621): whether `file` is proven to be the file
/// `identity` describes - the same inode, no shorter than `min_len`, starting
/// with every first page, and holding every tail where it ends. Not "not
/// proven another file": a decision that cannot be undone, or that skips
/// bytes when it is wrong, rests on this, so anything unknown answers no.
///
/// The one test of its kind, used by every caller that must know which file
/// a recorded position belongs to: the committed point a range is retired
/// against (`committed_through`, #567), the file a failed range is re-read
/// from after a rotation (`rotated::proves`, #621), the file a commit counts
/// towards, and the row a restart is seeded from (`seed_choice`, #621).
/// Reads at offsets, so a descriptor's position is left alone.
pub fn proves(file: &std::fs::File, identity: &Identity<'_>) -> bool {
    judge(file, identity).unwrap_or(false)
}

/// [`proves`], with the two noes told apart: `Ok(false)` is "it is another
/// file, or its content is not what it was", which stays so; an error is
/// "could not find out" (a mount that is away, a bad sector), which passes. A
/// caller that gives a range up for good on the answer asks this one.
pub(crate) fn judge(file: &std::fs::File, identity: &Identity<'_>) -> std::io::Result<bool> {
    #[cfg(test)]
    faults::check(identity.inode)?;
    let metadata = file.metadata()?;
    if inode_of(&metadata) != Some(identity.inode) || metadata.len() < identity.min_len {
        return Ok(false);
    }
    if identity.contents.is_empty() {
        return Ok(false);
    }
    let head = read_at_most(file, 0, ContentFingerprint::MAX_LEN as u64)?;
    if !identity
        .contents
        .iter()
        .all(|content| content.matches_head(&head))
    {
        return Ok(false);
    }
    for tail in identity.tails {
        let from = tail.end.saturating_sub(tail.fingerprint.len);
        let bytes = read_at_most(file, from, tail.end - from)?;
        if !tail.fingerprint.matches_bytes(&bytes) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// [`proves`] for the file now at `path`. A path that cannot be opened is
/// not proven to be anything.
pub fn proves_at_path(path: &std::path::Path, identity: &Identity<'_>) -> bool {
    open_regular(path).is_ok_and(|file| proves(&file, identity))
}

/// Up to `len` bytes of `file` from `from`, read at an offset so the
/// descriptor's position is left alone; fewer at the end of the file.
pub(crate) fn read_at_most(file: &std::fs::File, from: u64, len: u64) -> std::io::Result<Vec<u8>> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        fill_at(|buf, at| file.read_at(buf, at), from, len)
    }
    #[cfg(not(unix))]
    {
        // Without inodes nothing can be proven (`inode_of` is `None`), so no
        // caller gets this far.
        let _ = (file, from, len);
        Ok(Vec::new())
    }
}

/// The loop under [`read_at_most`], over any positional read. A read a
/// signal interrupts is retried, a short one is carried on from where it
/// stopped, and the loop stops at the end of the data or once `len` bytes
/// are in. It takes the read as a function because a regular file's
/// `pread` cannot be made to return `Interrupted` on demand, and the nightly
/// mutation run found that no test failed when that retry was removed.
#[cfg(unix)]
fn fill_at(
    mut read: impl FnMut(&mut [u8], u64) -> std::io::Result<usize>,
    from: u64,
    len: u64,
) -> std::io::Result<Vec<u8>> {
    let mut bytes = vec![0u8; usize::try_from(len).unwrap_or(usize::MAX)];
    let mut filled = 0;
    while filled < bytes.len() {
        match read(&mut bytes[filled..], from + filled as u64) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    bytes.truncate(filled);
    Ok(bytes)
}

fn inode_of(md: &std::fs::Metadata) -> Option<u64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some(md.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = md;
        None
    }
}

/// Whether a commit for a range ending at `end_byte` still describes the file
/// now at the path, so that moving the cursor to it is meaningful.
///
/// A batch that was read before a rotation or truncation commits AFTER the
/// cursor has already restarted on the new content. Applying that commit would
/// carry the cursor to an offset in a file that no longer exists, past data
/// that was never read. A range that ends beyond the current length, or that
/// was read from a different inode, is stale: the batch is archived and its
/// ledger row is committed, but the cursor must not move. So is one whose
/// marker fingerprinted content the file at the path no longer starts with
/// (#578): `current_head` is that file's first bytes, empty when it could not
/// be read - which fails any fingerprint, the conservative answer.
pub fn commit_is_current(
    marker_inode: Option<u64>,
    marker_content: Option<&ContentFingerprint>,
    current_inode: Option<u64>,
    current_size: u64,
    current_head: &[u8],
    end_byte: u64,
) -> bool {
    if let (Some(marker), Some(current)) = (marker_inode, current_inode) {
        if marker != current {
            return false;
        }
    }
    if marker_content.is_some_and(|content| !content.matches_head(current_head)) {
        return false;
    }
    end_byte <= current_size
}

/// Which read each handed-out byte range came from, by cursor generation.
///
/// `commit_is_current` judges a commit by the inode and the length of the file
/// NOW, and cannot tell a pre-truncation range from a post-truncation one: a
/// `copytruncate`d file that has regrown past an old range's end looks the same
/// as it did before. A batch read before the truncation that finishes
/// uploading after the regrowth would then carry the restarted cursor to its
/// old offset, silently skipping the bytes in between (review of #564).
///
/// Every discontinuity the adapter acts on starts a new generation, and every
/// range handed out is remembered with the generation it was read in. A commit
/// is settled against that record: a range from an older generation is stale
/// however the file looks now. The record is in-process: after a restart there
/// is none, and `commit_is_current` with `tail_is_current` is the fallback.
/// That fallback judges content, not order: since #620 a range whose bytes
/// below its end are no longer in the file is stale there too, so what the
/// record alone still catches is a regrowth that repeats the old content in
/// both the first page and the page below the range's end.
#[derive(Debug, Clone, Default)]
pub struct Generations {
    current: u64,
    issued: std::collections::VecDeque<Issued>,
}

#[derive(Debug, Clone, Copy)]
struct Issued {
    start: u64,
    end: u64,
    /// What the read saw of the file, for telling two reads of one range apart.
    seen: u64,
    generation: u64,
}

/// More than this many uncommitted ranges per file means the engine is not
/// committing at all; the oldest records are dropped and their commits fall
/// back to the identity, length and content tests (see [`Generations`]).
const MAX_ISSUED: usize = 256;

/// What a commit's range turned out to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settled {
    /// Read in the current generation.
    Current,
    /// Read before the latest discontinuity: never move the cursor for it.
    Stale,
    /// Not on record (read before a restart, or evicted).
    Unknown,
}

impl Generations {
    /// The file under the cursor was replaced or truncated and the cursor
    /// restarted on the new content.
    pub fn discontinuity(&mut self) {
        self.current += 1;
    }

    /// A range was handed to the engine, read in the current generation. `seen`
    /// stands for what the range's marker says of the file: its length and, if
    /// the source records them, its times.
    pub fn issue(&mut self, start: u64, end: u64, seen: u64) {
        if end <= start {
            return;
        }
        if self.issued.len() >= MAX_ISSUED {
            self.issued.pop_front();
        }
        self.issued.push_back(Issued {
            start,
            end,
            seen,
            generation: self.current,
        });
    }

    /// A rewind will hand these bytes out again: forget the earlier issue.
    /// Not one of an older generation: its bytes are not handed out again. Its
    /// batch can still be on the way, and would no longer be known as stale
    /// when it commits. If its batch is the one that failed, the record is
    /// left over. A range of now with the same start and end is told from it by
    /// what the read saw. If that is the same too, it is settled as stale, once:
    /// the position stays where it is, and nothing is skipped.
    pub fn reissue_from(&mut self, start: u64) {
        let current = self.current;
        self.issued
            .retain(|issued| issued.start < start || issued.generation != current);
        self.free_if_empty();
    }

    /// Most files have nothing on its way, and there can be very many of them.
    fn free_if_empty(&mut self) {
        if self.issued.is_empty() {
            self.issued = std::collections::VecDeque::new();
        }
    }

    /// Settle a commit for `start..end`, by the record with the same `seen`. If
    /// there is none, or more than one: commits arrive in the order the
    /// windows were read, so the OLDEST matching record is the one being
    /// committed; if the same range exists in two generations, the older one
    /// is taken first, which errs towards a duplicate rather than a skip.
    ///
    /// Every record of the SAME generation issued before the matched one is
    /// retired with it. The engine buffers several reads into one window and
    /// commits only the last read's range, so the window's earlier ranges are
    /// never settled by name; left queued, one of them could later match a
    /// range the new content repeats after a truncation, and that valid
    /// commit would be judged stale (review of #564). Within a generation a
    /// record ahead of a committed one belongs to its window or to an earlier
    /// one, and nothing will settle it by name. An OLDER generation's records
    /// stay: a window read before the truncation can still commit after one
    /// read since, and must find its record to be judged stale.
    pub fn settle(&mut self, start: u64, end: u64, seen: u64) -> Settled {
        let is_of = |issued: &Issued| issued.start == start && issued.end == end;
        let mut records = self.issued.iter();
        let same = records.position(|issued| is_of(issued) && issued.seen == seen);
        let Some(at) = same.or_else(|| self.issued.iter().position(is_of)) else {
            return Settled::Unknown;
        };
        let issued = self.issued.remove(at).expect("position found above");
        let mut before = 0;
        self.issued.retain(|other| {
            before += 1;
            before > at || other.generation != issued.generation
        });
        self.free_if_empty();
        if issued.generation == self.current {
            Settled::Current
        } else {
            Settled::Stale
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::time::Duration;

    /// The same instant as chrono's own conversion wherever that has one, and
    /// `None`, not a panic, where it has none.
    #[test]
    fn a_time_chrono_cannot_hold_is_no_time() {
        for at in [
            UNIX_EPOCH,
            UNIX_EPOCH + Duration::new(1_798_000_000, 123_456_789),
            UNIX_EPOCH - Duration::new(1, 0),
            UNIX_EPOCH - Duration::new(3, 250_000_000),
        ] {
            assert_eq!(in_utc(at), Some(DateTime::<Utc>::from(at)));
        }
        let absurd = Duration::from_secs(1_770_000_000_000_000);
        for at in [
            UNIX_EPOCH.checked_add(absurd),
            UNIX_EPOCH.checked_sub(absurd),
        ] {
            assert_eq!(in_utc(at.expect("the platform holds it")), None);
        }
    }

    /// The marker of a read says when the file was made, and nothing where that is
    /// the time 0: every file of such a filesystem would be as old as any other.
    #[tokio::test]
    async fn a_read_says_when_the_file_was_made_unless_it_is_the_time_0() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let opened = tokio::fs::File::open(file.path()).await.unwrap();
        let md = opened.metadata().await.unwrap();
        let made = born(file.as_file());
        assert!(made.is_some(), "the control");
        // The standard library does not say it in a build for musl.
        #[cfg(not(target_env = "musl"))]
        assert_eq!(md.created().ok().and_then(in_utc), made);
        assert_eq!(born_beside(&opened, &md), made);
        assert_eq!(born_at(file.path(), &md), made);
        let probed = probe_with_birth(file.path()).unwrap();
        assert_eq!(probed.2, made);
        for (second, is_one) in [(-1, false), (0, false), (1, true)] {
            let at = DateTime::from_timestamp(second, 5).unwrap();
            assert_eq!(is_a_birth(&at), is_one, "{second}");
        }
    }

    /// A FIFO swapped in at a source's path is refused, not waited for: an
    /// ordinary open of one with no writer never returns.
    #[cfg(unix)]
    #[test]
    fn a_fifo_at_the_path_is_refused_not_waited_for() {
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("app.log");
        crate::make_fifo(&fifo);
        let (sent, received) = std::sync::mpsc::channel();
        let path = fifo.clone();
        std::thread::spawn(move || {
            let _ = sent.send((
                probe(&path).is_none(),
                proves_at_path(
                    &path,
                    &Identity {
                        inode: 0,
                        contents: &[],
                        tails: &[],
                        min_len: 0,
                    },
                ),
            ));
        });
        assert_eq!(
            received.recv_timeout(std::time::Duration::from_secs(10)),
            Ok((true, false)),
            "opening a FIFO must neither block nor be taken for a file"
        );
        // A regular file still opens.
        let file = dir.path().join("regular.log");
        std::fs::write(&file, b"line\n").unwrap();
        assert!(open_regular(&file).is_ok());
    }

    /// The read and replay paths' open, on the blocking pool: a FIFO is still
    /// refused without waiting, and a regular file opens and reads.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_async_open_refuses_a_fifo_and_opens_a_file() {
        use tokio::io::AsyncReadExt;
        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("app.log");
        crate::make_fifo(&fifo);
        let refused = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            open_regular_async(&fifo),
        )
        .await
        .expect("opening a FIFO must not wait for a writer");
        assert_eq!(
            refused.map(|_| ()).map_err(|e| e.kind()),
            Err(std::io::ErrorKind::InvalidInput),
            "a FIFO is not taken for a file"
        );
        let file = dir.path().join("regular.log");
        std::fs::write(&file, b"line\n").unwrap();
        let mut opened = open_regular_async(&file)
            .await
            .expect("a regular file opens");
        let mut read = String::new();
        opened.read_to_string(&mut read).await.unwrap();
        assert_eq!(read, "line\n");
    }

    /// #736: what a cursor keeps of a fingerprint gives back the very one a
    /// marker recorded, and one no writer produces is unknown.
    #[test]
    fn a_page_gives_back_the_fingerprint_it_was_made_of() {
        let mut bytes = Vec::new();
        for n in 0..10_000u32 {
            bytes.extend_from_slice(&n.wrapping_mul(2_654_435_761).to_le_bytes());
            let recorded = ContentFingerprint::of_tail(&bytes).unwrap();
            let page = Page::of(&recorded).expect("a writer's fingerprint");
            assert_eq!(page.fingerprint(), recorded);
        }
        let good = ContentFingerprint::of(b"one\n").unwrap();
        for len in [1, ContentFingerprint::MAX_LEN as u64] {
            let edge = ContentFingerprint {
                len,
                ..good.clone()
            };
            assert_eq!(Page::of(&edge).unwrap().fingerprint(), edge);
        }
        let with = |len, sha256: &str| ContentFingerprint {
            len,
            sha256: sha256.to_string(),
        };
        for bad in [
            with(0, &good.sha256),
            with(ContentFingerprint::MAX_LEN as u64 + 1, &good.sha256),
            with(65_536 + 4, &good.sha256),
            with(4, &good.sha256.to_uppercase()),
            with(4, &good.sha256[..62]),
            with(4, &"g".repeat(64)),
        ] {
            assert!(!bad.is_plausible());
            assert_eq!(Page::of(&bad), None, "{bad:?}");
        }
    }

    /// Each page is kept, or not, whatever the other is; a tail with its end.
    #[test]
    fn the_two_pages_are_kept_apart() {
        let first = ContentFingerprint::of(b"first");
        let tail = Tail::at(90, ContentFingerprint::of(b"tail"));
        for content in [None, first] {
            for tail in [None, tail.clone()] {
                let mut pages = Pages::new(content.as_ref(), tail.as_ref());
                assert_eq!((pages.content(), pages.tail()), (content.clone(), tail));
                pages.set_tail(None);
                assert_eq!(pages, Pages::new(content.as_ref(), None));
            }
        }
    }

    fn seen(inode: Option<u64>, size: u64) -> Option<Observed> {
        Some(Observed {
            inode,
            size,
            content: None,
            tail: None,
            ctime: None,
            born: None,
        })
    }

    /// The inode and length tests, with no content on either side: what every
    /// judgement before #578 had, and what a legacy marker still has.
    fn check(
        last_seen: Option<Observed>,
        current_inode: Option<u64>,
        current_size: u64,
        read_byte: u64,
    ) -> Option<Discontinuity> {
        super::check(
            last_seen.as_ref(),
            current_inode,
            current_size,
            b"",
            read_byte,
        )
    }

    fn commit_is_current(
        marker_inode: Option<u64>,
        current_inode: Option<u64>,
        current_size: u64,
        end_byte: u64,
    ) -> bool {
        super::commit_is_current(
            marker_inode,
            None,
            current_inode,
            current_size,
            b"",
            end_byte,
        )
    }

    fn seen_with(head: &[u8]) -> Observed {
        Observed {
            inode: Some(7),
            size: head.len() as u64,
            content: ContentFingerprint::of(head),
            tail: None,
            ctime: None,
            born: None,
        }
    }

    /// #578: a file rewritten at the same inode, already longer than the old
    /// read position when next opened. Inode and length agree with the old
    /// file; only its first bytes tell it apart.
    #[test]
    fn a_same_inode_replacement_that_is_no_shorter_is_a_replacement() {
        let old = b"old line one\nold line two\n";
        let new = b"NEW line one\nNEW line two\nNEW line three\n";
        assert_eq!(
            super::check(
                Some(&seen_with(old)),
                Some(7),
                new.len() as u64,
                new,
                old.len() as u64
            ),
            Some(Discontinuity::Replaced {
                len: old.len() as u64
            })
        );
        // Without a fingerprint the same file is, as before, a continuation.
        assert_eq!(
            check(
                seen(Some(7), old.len() as u64),
                Some(7),
                new.len() as u64,
                old.len() as u64
            ),
            None
        );
        // The same file, appended to, is not a replacement - including a
        // file under one page whose fingerprint covered all of it then.
        let grown = [&old[..], b"old line three\n"].concat();
        assert_eq!(
            super::check(
                Some(&seen_with(old)),
                Some(7),
                grown.len() as u64,
                &grown,
                old.len() as u64
            ),
            None
        );
        // A cursor that saw the file empty took no fingerprint, and proves
        // nothing about what was written since.
        assert_eq!(
            super::check(Some(&seen_with(b"")), Some(7), 5, b"abcd\n", 0),
            None
        );
    }

    /// #620: a file rewritten at the same inode with the same first page -
    /// a fixed header over a page long - or a reused inode whose new file
    /// starts like the old one. Inode, length and first page all agree with
    /// the old file; the bytes below the read position do not.
    #[test]
    fn a_rewrite_that_keeps_the_first_page_is_told_by_the_bytes_below_the_cursor() {
        let header = vec![b'#'; ContentFingerprint::MAX_LEN + 500];
        let old = [&header[..], b"old line one\nold line two\n"].concat();
        let new = [&header[..], b"NEW line one\nNEW line two\nNEW line three\n"].concat();
        let end = old.len() as u64;
        let tail = ContentFingerprint::of_tail(&old).unwrap();
        let seen = Observed {
            inode: Some(7),
            size: end,
            content: ContentFingerprint::of(&old),
            tail: Tail::at(end, Some(tail.clone())),
            ctime: None,
            born: None,
        };
        let below = |file: &[u8]| -> Vec<u8> {
            let end = (end as usize).min(file.len());
            file[end.saturating_sub(tail.len as usize)..end].to_vec()
        };
        let judge = |file: &[u8]| {
            super::check(
                Some(&seen),
                Some(7),
                file.len() as u64,
                &file[..ContentFingerprint::MAX_LEN],
                end,
            )
            .or_else(|| check_tail(Some(&seen), &below(file)))
        };
        assert_eq!(
            judge(&new),
            Some(Discontinuity::Rewritten {
                end,
                len: ContentFingerprint::MAX_LEN as u64
            })
        );
        // Appended to, the same file is a continuation.
        let grown = [&old[..], b"old line three\n"].concat();
        assert_eq!(judge(&grown), None);
        // Without a tail it is judged as before #620: a continuation.
        let legacy = Observed {
            tail: None,
            ..seen.clone()
        };
        assert_eq!(check_tail(Some(&legacy), b""), None);
        // And a commit whose range ends at `end` is current for the same
        // file only.
        assert!(tail_is_current(Some(&tail), &below(&grown)));
        assert!(!tail_is_current(Some(&tail), &below(&new)));
        assert!(!tail_is_current(Some(&tail), b""), "unreadable");
        assert!(tail_is_current(None, b""), "a legacy marker");
    }

    #[test]
    fn a_commit_is_not_current_once_the_file_starts_with_other_bytes() {
        let read = ContentFingerprint::of(b"old line one\n").unwrap();
        let commit =
            |head: &[u8]| super::commit_is_current(Some(7), Some(&read), Some(7), 5_000, head, 13);
        assert!(commit(b"old line one\nand more"));
        assert!(!commit(b"NEW line one\nand more"), "replaced in place");
        assert!(!commit(b""), "unreadable: the conservative answer");
        assert!(
            super::commit_is_current(Some(7), None, Some(7), 5_000, b"", 13),
            "a legacy marker is judged by inode and length alone"
        );
    }

    #[test]
    fn an_unchanged_file_is_continuous() {
        assert_eq!(check(seen(Some(7), 100), Some(7), 100, 100), None);
        assert_eq!(
            check(seen(Some(7), 100), Some(7), 150, 100),
            None,
            "appended to"
        );
        assert_eq!(check(None, None, 0, 0), None, "a fresh cursor");
        // A cursor behind the end of a file that has only grown is fine.
        assert_eq!(check(seen(Some(7), 100), Some(7), 400, 30), None);
    }

    #[test]
    fn a_different_inode_is_a_rotation_whatever_the_length() {
        for current_size in [5_000, 10, 100] {
            assert_eq!(
                check(seen(Some(7), 100), Some(9), current_size, 100),
                Some(Discontinuity::Rotated { from: 7, to: 9 })
            );
        }
    }

    #[test]
    fn a_shorter_file_with_the_same_inode_is_a_truncation() {
        assert_eq!(
            check(seen(Some(7), 100), Some(7), 40, 100),
            Some(Discontinuity::Truncated {
                read_byte: 100,
                observed: 100,
                size: 40
            })
        );
        // Shorter than the read head is the test; equal is still continuous.
        assert_eq!(check(seen(Some(7), 100), Some(7), 100, 100), None);
    }

    /// The case a read-position-only test misses: the cursor is far behind the
    /// end of the file (a bounded read of a backlog), and a truncation leaves
    /// the file longer than the read position but shorter than it was.
    #[test]
    fn a_truncation_that_stays_above_the_read_position_is_still_a_truncation() {
        // Last read saw a 40 000-byte file; the cursor is at 8. The file is now
        // 20 bytes: above the read position, far below what it was.
        assert_eq!(
            check(seen(Some(7), 40_000), Some(7), 20, 8),
            Some(Discontinuity::Truncated {
                read_byte: 8,
                observed: 40_000,
                size: 20
            })
        );
        // A file merely a little behind where it was is not flagged by luck of
        // the read position: it is shorter than it was, which is the evidence.
        assert!(check(seen(Some(7), 1_000), Some(7), 999, 8).is_some());
        assert_eq!(check(seen(Some(7), 1_000), Some(7), 1_000, 8), None);
    }

    #[test]
    fn a_truncation_reports_both_bounds_and_names_the_one_that_fired() {
        let message = check(seen(Some(7), 1_000), Some(7), 999, 8)
            .unwrap()
            .to_string();
        assert!(
            message.contains("read position 8") && message.contains("last observed, 1000"),
            "{message}"
        );
    }

    #[test]
    fn unknown_identity_cannot_prove_a_rotation_but_length_still_counts() {
        assert_eq!(check(seen(None, 100), Some(9), 500, 100), None);
        assert_eq!(check(seen(Some(7), 100), None, 500, 100), None);
        assert_eq!(
            check(None, None, 10, 100),
            Some(Discontinuity::Truncated {
                read_byte: 100,
                observed: 0,
                size: 10
            }),
            "a file shorter than the read head is a truncation with or without inodes"
        );
        // A cursor seeded without a length (a spool, or a marker that records
        // none) knows an inode but no length (0): the length test cannot fire
        // on it, only the read position can.
        assert_eq!(check(seen(Some(7), 0), Some(7), 5, 3), None);
    }

    #[test]
    fn a_commit_is_current_only_for_a_range_that_still_exists_in_this_file() {
        assert!(commit_is_current(Some(7), Some(7), 100, 100));
        assert!(commit_is_current(Some(7), Some(7), 100, 40));
        assert!(commit_is_current(None, Some(7), 100, 40), "legacy marker");
        assert!(
            !commit_is_current(Some(7), Some(9), 5_000, 40),
            "read from another inode"
        );
        assert!(
            !commit_is_current(Some(7), Some(7), 50, 900),
            "ends beyond the file as it is now: truncated since it was read"
        );
        assert!(!commit_is_current(Some(7), None, 0, 1), "the file is gone");
    }

    #[test]
    fn a_range_from_before_a_truncation_is_stale_however_the_file_looks_now() {
        let mut generations = Generations::default();
        generations.issue(0, 100, 0);
        // copytruncate: the cursor restarts on the new content.
        generations.discontinuity();
        generations.issue(0, 40, 0);
        // The old range finishes uploading after the file has regrown past it.
        // It is commit_is_current by inode and length; the record says stale.
        assert!(commit_is_current(Some(7), Some(7), 5_000, 100));
        assert_eq!(generations.settle(0, 100, 0), Settled::Stale);
        // The new content's range is current.
        assert_eq!(generations.settle(0, 40, 0), Settled::Current);
        // Settled once: a repeat is unknown, not current.
        assert_eq!(generations.settle(0, 40, 0), Settled::Unknown);
    }

    /// Review of #564: a window of several reads commits only its last range.
    /// Its earlier ranges must go with it, or after a truncation the new
    /// content's identical first range matches the leftover and a valid
    /// commit is judged stale.
    #[test]
    fn a_window_of_several_reads_retires_all_of_them() {
        let mut generations = Generations::default();
        // One window: three reads, committed by the last one's range.
        generations.issue(0, 50, 0);
        generations.issue(50, 80, 0);
        generations.issue(80, 100, 0);
        assert_eq!(generations.settle(80, 100, 0), Settled::Current);
        // copytruncate, and the new content's first read is byte for byte the
        // same range as the old window's first read.
        generations.discontinuity();
        generations.issue(0, 50, 0);
        assert_eq!(
            generations.settle(0, 50, 0),
            Settled::Current,
            "matched the old window's leftover first range"
        );
    }

    /// A window read before a truncation can commit after a window read since
    /// it: settling the newer one must not retire the older record, or the
    /// late commit falls back to the length test and moves the cursor.
    #[test]
    fn a_newer_commit_does_not_retire_an_older_generations_record() {
        let mut generations = Generations::default();
        generations.issue(0, 100, 0);
        generations.discontinuity();
        generations.issue(0, 40, 0);
        assert_eq!(generations.settle(0, 40, 0), Settled::Current);
        assert_eq!(generations.settle(0, 100, 0), Settled::Stale);
    }

    #[test]
    fn the_same_range_in_two_generations_settles_oldest_first() {
        let mut generations = Generations::default();
        generations.issue(0, 50, 0);
        generations.discontinuity();
        generations.issue(0, 50, 0);
        assert_eq!(generations.settle(0, 50, 0), Settled::Stale);
        assert_eq!(generations.settle(0, 50, 0), Settled::Current);
    }

    /// A failed batch leaves its record when the source goes back in a file that was
    /// written over. The next read can have the same range.
    #[test]
    fn two_reads_of_one_range_are_told_apart_by_what_they_saw() {
        let mut generations = Generations::default();
        generations.issue(0, 50, 1);
        generations.discontinuity();
        generations.issue(0, 50, 2);
        generations.reissue_from(0);
        generations.issue(0, 50, 2);
        assert_eq!(generations.settle(0, 50, 2), Settled::Current);
        assert_eq!(generations.settle(0, 50, 1), Settled::Stale);
    }

    /// A rewind in what the file holds now says nothing about a batch that was read
    /// before the file was written over.
    #[test]
    fn a_rewind_does_not_forget_what_was_read_before_the_file_was_written_over() {
        let mut generations = Generations::default();
        generations.issue(20, 30, 0);
        generations.discontinuity();
        generations.issue(0, 10, 0);
        generations.issue(10, 20, 0);
        generations.reissue_from(10);
        assert_eq!(generations.settle(20, 30, 0), Settled::Stale);
        assert_eq!(generations.settle(10, 20, 0), Settled::Unknown);
        assert_eq!(generations.settle(0, 10, 0), Settled::Current);
    }

    #[test]
    fn a_replayed_range_is_forgotten_and_the_record_is_bounded() {
        let mut generations = Generations::default();
        generations.issue(0, 10, 0);
        generations.issue(10, 20, 0);
        generations.reissue_from(10);
        assert_eq!(generations.settle(10, 20, 0), Settled::Unknown);
        assert_eq!(generations.settle(0, 10, 0), Settled::Current);
        for i in 0..(MAX_ISSUED as u64 + 10) {
            generations.issue(i * 10, i * 10 + 5, 0);
        }
        assert_eq!(generations.settle(0, 5, 0), Settled::Unknown, "evicted");
        assert_eq!(
            generations.settle(
                (MAX_ISSUED as u64 + 9) * 10,
                (MAX_ISSUED as u64 + 9) * 10 + 5,
                0
            ),
            Settled::Current
        );
    }

    /// Settling a range retires the ranges of its own generation read BEFORE
    /// it - and only those: a range read after it is still to be settled by
    /// name, and one read just before it goes with it.
    #[test]
    fn settling_a_range_retires_those_before_it_and_keeps_those_after_it() {
        let mut generations = Generations::default();
        generations.issue(0, 50, 0);
        generations.issue(50, 80, 0);
        generations.issue(80, 100, 0);
        generations.issue(100, 120, 0);
        // The third range is committed: the window it closed is retired with
        // it, the range read after it is not.
        assert_eq!(generations.settle(80, 100, 0), Settled::Current);
        assert_eq!(generations.settle(0, 50, 0), Settled::Unknown, "retired");
        assert_eq!(
            generations.settle(50, 80, 0),
            Settled::Unknown,
            "the range read just before it is retired as well"
        );
        assert_eq!(generations.settle(100, 120, 0), Settled::Current);

        // The first range of a window: everything after it is kept.
        let mut generations = Generations::default();
        generations.issue(0, 10, 0);
        generations.issue(10, 20, 0);
        generations.issue(20, 30, 0);
        assert_eq!(generations.settle(0, 10, 0), Settled::Current);
        assert_eq!(generations.settle(10, 20, 0), Settled::Current);
        assert_eq!(generations.settle(20, 30, 0), Settled::Current);
    }

    /// Run `work` on its own thread and fail the test, instead of hanging it,
    /// when it does not finish: the loops under test can spin for ever on
    /// the failure they are meant to report.
    fn finishes<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
        let (done, result) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = done.send(work());
        });
        result
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the read did not finish")
    }

    #[cfg(unix)]
    #[test]
    fn a_read_at_an_offset_returns_what_is_there_and_fails_on_a_failed_read() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(b"0123456789").unwrap();
        file.flush().unwrap();
        let path = file.path().to_path_buf();
        let (middle, whole, short, past, nothing, unreadable) = finishes(move || {
            let open = || std::fs::File::open(&path).unwrap();
            // A descriptor that cannot be read is an error, not a read to retry.
            let write_only = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            (
                read_at_most(&open(), 2, 4).unwrap(),
                read_at_most(&open(), 0, 10).unwrap(),
                read_at_most(&open(), 7, 100).unwrap(),
                read_at_most(&open(), 50, 4).unwrap(),
                read_at_most(&open(), 3, 0).unwrap(),
                read_at_most(&write_only, 0, 4),
            )
        });
        assert_eq!(middle, b"2345");
        assert_eq!(whole, b"0123456789");
        assert_eq!(short, b"789", "fewer at the end of the file");
        assert_eq!(past, b"", "past the end");
        assert_eq!(nothing, b"", "nothing asked");
        assert!(unreadable.is_err(), "{unreadable:?}");
    }

    /// A positional read over `data` that returns at most `chunk` bytes a
    /// call, fails with `Interrupted` on the calls numbered in `interrupted`
    /// (from 0), and counts its calls in `calls`. It panics on its 17th call,
    /// so a loop that stops advancing fails here instead of spinning until
    /// the test run times out.
    #[cfg(unix)]
    fn scripted_read<'a>(
        data: &'a [u8],
        chunk: usize,
        interrupted: &'a [usize],
        calls: &'a std::cell::Cell<usize>,
    ) -> impl FnMut(&mut [u8], u64) -> std::io::Result<usize> + 'a {
        move |buf: &mut [u8], at: u64| -> std::io::Result<usize> {
            let call = calls.get();
            calls.set(call + 1);
            assert!(
                call < 16,
                "the read was called {} times for {} bytes of data: the loop is not advancing",
                call + 1,
                data.len()
            );
            if interrupted.contains(&call) {
                return Err(std::io::Error::from(std::io::ErrorKind::Interrupted));
            }
            let rest = data.get(usize::try_from(at).unwrap()..).unwrap_or(&[]);
            let n = rest.len().min(chunk).min(buf.len());
            buf[..n].copy_from_slice(&rest[..n]);
            Ok(n)
        }
    }

    /// A read a signal interrupts (`EINTR`, which `read_at` reports as
    /// `Interrupted`) is retried at the same offset: it is neither the end
    /// of the file nor a failed read. Treating it as a failure would make a
    /// tail that matches look unproven, and the file would be judged
    /// replaced.
    #[cfg(unix)]
    #[test]
    fn an_interrupted_read_is_retried_not_taken_for_an_error_or_the_end() {
        let calls = std::cell::Cell::new(0);
        // Interrupted before any byte is read, and again between two reads.
        let read = scripted_read(b"0123456789", 3, &[0, 2], &calls);
        let bytes = fill_at(read, 2, 6);
        assert_eq!(
            bytes.as_deref().ok(),
            Some(&b"234567"[..]),
            "two interrupted reads must be retried, got {bytes:?}"
        );
        assert_eq!(
            calls.get(),
            4,
            "two interrupted calls and two reads of 3 bytes"
        );
        // Any other error is returned at once, not retried (and a loop that
        // retried it would fail here, not spin).
        let calls = std::cell::Cell::new(0);
        let failing = |_: &mut [u8], _: u64| -> std::io::Result<usize> {
            calls.set(calls.get() + 1);
            assert!(
                calls.get() < 16,
                "a failed read was retried {} times",
                calls.get()
            );
            Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
        };
        let failed = fill_at(failing, 0, 4);
        assert_eq!(
            failed.map_err(|e| e.kind()),
            Err(std::io::ErrorKind::PermissionDenied)
        );
        assert_eq!(calls.get(), 1, "a failed read is not retried");
    }

    /// Short reads are carried on from where they stopped, the loop stops
    /// once the buffer is full (no zero-length read after it), and it stops
    /// at the end of the data with what it has.
    #[cfg(unix)]
    #[test]
    fn short_reads_are_carried_on_and_the_loop_stops_when_full_or_at_the_end() {
        let calls = std::cell::Cell::new(0);
        let full = fill_at(scripted_read(b"0123456789", 4, &[], &calls), 0, 8).unwrap();
        assert_eq!(full, b"01234567");
        assert_eq!(
            calls.get(),
            2,
            "two reads of 4 bytes fill 8; a third, empty read means the loop did not stop when full"
        );
        let calls = std::cell::Cell::new(0);
        let short = fill_at(scripted_read(b"0123456789", 4, &[], &calls), 5, 8).unwrap();
        assert_eq!(short, b"56789", "fewer at the end of the data");
        assert_eq!(calls.get(), 3, "4 bytes, 1 byte, then the end");
    }

    #[test]
    fn the_bytes_ending_at_an_offset_are_the_ones_just_below_it() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(b"0123456789").unwrap();
        file.flush().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let below = |end: u64, len: u64| {
            runtime.block_on(async {
                let mut open = tokio::fs::File::open(file.path()).await.unwrap();
                read_ending_at(&mut open, end, len).await.unwrap()
            })
        };
        assert_eq!(below(7, 3), b"456");
        assert_eq!(below(10, 4), b"6789");
        assert_eq!(
            below(4, 10),
            b"0123",
            "a file shorter than the page asked for"
        );
        assert_eq!(below(0, 5), b"");
        assert_eq!(
            below(25, 5),
            b"",
            "past the end of the file: fewer bytes than a fingerprint covers"
        );
    }

    /// A tail that ends well inside a longer file: the bytes proven are the
    /// `len` ones below `end`, not what follows them.
    #[cfg(unix)]
    #[test]
    fn a_tail_below_a_longer_files_end_is_proven_by_its_own_bytes() {
        use std::os::unix::fs::MetadataExt;
        let bytes: Vec<u8> = (0..100u8).map(|i| b'a' + i % 26).collect();
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(&bytes).unwrap();
        file.flush().unwrap();
        let inode = std::fs::metadata(file.path()).unwrap().ino();
        let content = ContentFingerprint::of(&bytes[..40]).unwrap();
        let tail = Tail::at(60, ContentFingerprint::of(&bytes[50..60])).unwrap();
        let identity = |tail: &Tail| {
            proves_at_path(
                file.path(),
                &Identity {
                    inode,
                    contents: &[&content],
                    tails: &[tail],
                    min_len: 60,
                },
            )
        };
        assert!(identity(&tail));
        let other = Tail::at(60, ContentFingerprint::of(&bytes[51..61])).unwrap();
        assert!(!identity(&other), "other bytes below the same end");
    }
}

/// The file a committed point was confirmed for (#624): the inode, first
/// page and tail of the marker whose commit, checked against the file at the
/// path, set it. A legacy marker without an inode confirms nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfirmedFile {
    pub inode: u64,
    /// The first page, and the one ending at the committed point (#620),
    /// where the marker recorded them.
    pub pages: Pages,
}

impl ConfirmedFile {
    pub fn of(
        inode: Option<u64>,
        content: Option<&ContentFingerprint>,
        tail: Option<Tail>,
    ) -> Option<Self> {
        inode.map(|inode| Self {
            inode,
            pages: Pages::new(content, tail.as_ref()),
        })
    }

    /// Whether the file now at `path` is PROVEN to be this confirmed file AND
    /// the file a later, lower commit's marker was read from - so that commit
    /// can be skipped as superseded (#624) without losing a byte.
    ///
    /// Proof, by [`proves_at_path`] (#647), not the absence of disproof
    /// (review of #659, Codex P1). An older generation's commit with no
    /// fingerprint confirmed a point, a newer generation's lower commit was
    /// then skipped because "unknown" could not be shown to differ, and the
    /// read head stayed above bytes the new generation had not archived. So
    /// both first pages must be KNOWN and match the file now, both tails
    /// (where recorded) must hold, the inode must be the marker's, and the
    /// file must be no shorter than the committed point or anything the
    /// marker recorded. Anything unknown answers no, and the commit moves the
    /// cursor as it did before #624.
    pub fn proves(
        &self,
        path: &std::path::Path,
        committed_byte: u64,
        inode: Option<u64>,
        content: Option<&ContentFingerprint>,
        tail: Option<&Tail>,
        min_len: u64,
    ) -> bool {
        let (Some(mine), Some(theirs)) = (self.pages.content(), content) else {
            return false;
        };
        if inode != Some(self.inode) {
            return false;
        }
        let my_tail = self.pages.tail();
        let tails: Vec<&Tail> = my_tail.iter().chain(tail).collect();
        proves_at_path(
            path,
            &Identity {
                inode: self.inode,
                contents: &[&mine, theirs],
                tails: &tails,
                min_len: min_len.max(committed_byte),
            },
        )
    }
}

#[cfg(all(test, unix))]
mod confirmed_file_tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::fs::MetadataExt;

    /// Review of #659 (Codex P1): a lower commit is skipped only on PROOF
    /// that it and the confirmed committed point are of the file now at the
    /// path. Unknown content, on either side, never proves.
    #[test]
    fn only_known_matching_content_proves_a_skip() {
        let bytes: Vec<u8> = (0..84u8).map(|i| b'a' + i % 26).collect();
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(&bytes).unwrap();
        f.flush().unwrap();
        let path = f.path();
        let inode = std::fs::metadata(path).unwrap().ino();
        let fp = |b: &[u8]| ContentFingerprint::of(b);
        let confirmed = |content: Option<ContentFingerprint>, tail: Option<Tail>| {
            ConfirmedFile::of(Some(inode), content.as_ref(), tail).unwrap()
        };
        let newer = fp(&bytes[..21]);
        let good = confirmed(fp(&bytes[..60]), Tail::at(60, fp(&bytes[..60])));
        assert!(good.proves(path, 60, Some(inode), newer.as_ref(), None, 21));
        // Unknown content, on either side, proves nothing.
        assert!(!confirmed(None, None).proves(path, 60, Some(inode), newer.as_ref(), None, 21));
        assert!(!good.proves(path, 60, Some(inode), None, None, 21));
        // Known content that is not the file's now.
        assert!(!good.proves(path, 60, Some(inode), fp(&[b'z'; 21]).as_ref(), None, 21));
        // Another inode for the marker.
        assert!(!good.proves(path, 60, Some(inode + 1), newer.as_ref(), None, 21));
        // A file shorter than the committed point or the marker's length.
        assert!(!good.proves(path, 90, Some(inode), newer.as_ref(), None, 21));
        assert!(!good.proves(path, 60, Some(inode), newer.as_ref(), None, 90));
        // A confirmed tail the bytes below the committed point no longer hold.
        let rewritten = confirmed(fp(&bytes[..60]), Tail::at(60, fp(&[b'z'; 60])));
        assert!(!rewritten.proves(path, 60, Some(inode), newer.as_ref(), None, 21));
    }
}

//! Read the log of a range from its directory and change nothing.
//!
//! Opening a range finishes what a crash left: it cuts a torn tail, deletes
//! the segments of an unfinished cut and writes sidecars. It also refuses a
//! range with one damaged segment. Neither will do for a directory that may
//! hold the only copy of a record. [`LogOnDisk`] takes the files as they are,
//! reads every record it can prove, and says where it could not: offsets that
//! could not be read are reported as [`LogItem::NotRead`], never left out.
//!
//! A record is proved by the checksum of its frame and by the offset in it. An
//! unsealed segment counts up to its commit boundary, as at a start. Whole
//! records behind the boundary are counted in [`LogReader::behind_the_commit`].
//!
//! One frame is in memory at a time.

use super::{
    canonical_manifest_bytes, canonical_manifest_v2_bytes, io_error, read_commit_boundary,
    read_frame_any, read_header_with_path, read_index, with_path, AnyHeader, ContentAccumulator,
    SegmentPaths,
};
use crate::codec::FrameRead;
use crate::env::{Env, OpenMode, Storage, StorageFile};
use crate::retention_intent::{RetentionIntent, RETENTION_INTENT_FILE};
use crate::truncate_intent::{TruncateIntent, TRUNCATE_INTENT_FILE};
use crate::{LogError, LogRecord, SegmentManifest, SegmentManifestV2, VtopLogResult};
use std::ffi::OsStr;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use uuid::Uuid;

const READ_AHEAD: usize = 256 * 1024;

/// The range that the files of a directory name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeName {
    pub topic: String,
    pub topic_epoch: u64,
    pub range_id: Uuid,
    pub range_generation: u64,
}

impl RangeName {
    /// The same range. Its generation may differ.
    pub fn is_range_of(&self, other: &Self) -> bool {
        self.topic == other.topic
            && self.topic_epoch == other.topic_epoch
            && self.range_id == other.range_id
    }
}

/// A file that could not be read as the format says, or that contradicts
/// another. What it means for the records is in the [`LogItem`]s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Problem {
    pub path: PathBuf,
    pub what: String,
}

/// What the log has next, in the order of the offsets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogItem {
    Record {
        offset: u64,
        /// 1 or 2. In 1 the producer id is a hash of the producer and its
        /// epoch, and the epoch is 0.
        format_version: u16,
        record: LogRecord,
    },
    /// Offsets `from..to` could not be read. Without a `to` the log may go on
    /// from there, and nothing says how far.
    NotRead { from: u64, to: Option<u64> },
}

/// Whole records of an unsealed segment behind its commit boundary. The next
/// start of a node cuts them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BehindTheCommit {
    pub from: u64,
    pub records: u64,
    /// Bytes at the end of the file that are no whole record.
    pub torn_bytes: u64,
}

struct File {
    path: PathBuf,
    sealed: bool,
    header: AnyHeader,
    header_len: u64,
}

/// The files of a range's log, found and put in order.
pub struct LogOnDisk {
    env: Env,
    /// By base offset. For the same one the sealed file comes first.
    files: Vec<File>,
    name: Option<RangeName>,
    start: u64,
    /// The log may go on in a file that could not be read or is not there.
    open_end: bool,
    unfinished_cut: Option<u64>,
    unfinished_retention: Option<u64>,
    problems: Vec<Problem>,
}

impl LogOnDisk {
    /// Find the log in `directory`. An error only if the directory itself
    /// cannot be listed; anything wrong in it is a [`Problem`].
    pub fn find(env: &Env, directory: &Path) -> VtopLogResult<Self> {
        let mut listed = env
            .storage
            .read_dir(directory)
            .map_err(|source| io_error(directory, source))?;
        listed.sort_by(|left, right| left.path.cmp(&right.path));
        let mut log = Self {
            env: env.clone(),
            files: Vec::new(),
            name: None,
            start: 0,
            open_end: false,
            unfinished_cut: None,
            unfinished_retention: None,
            problems: Vec::new(),
        };
        let mut unread = Vec::new();
        for entry in listed {
            let path = entry.path;
            if path.file_name() == Some(OsStr::new(TRUNCATE_INTENT_FILE)) {
                let intent = log.intent(&path, TruncateIntent::decode);
                log.unfinished_cut = intent.map(|intent| intent.target_offset);
                continue;
            }
            if path.file_name() == Some(OsStr::new(RETENTION_INTENT_FILE)) {
                let intent = log.intent(&path, RetentionIntent::decode);
                log.unfinished_retention = intent.map(|intent| intent.new_base);
                continue;
            }
            let sealed = match path.extension().and_then(OsStr::to_str) {
                Some("segment") => true,
                Some("active") => false,
                _ => continue,
            };
            if !entry.is_regular_file {
                log.problem(&path, "is not a regular file and was not read");
                unread.push(path);
                continue;
            }
            match log.header_of(&path) {
                Ok((header, header_len)) => log.files.push(File {
                    path,
                    sealed,
                    header,
                    header_len,
                }),
                Err(error) => {
                    log.problem(&path, format!("its header could not be read: {error}"));
                    unread.push(path);
                }
            }
        }
        log.drop_other_ranges(&mut unread);
        log.files
            .sort_by_key(|file| (file.header.base_offset(), !file.sealed));
        if let Some(new_base) = log.unfinished_retention {
            // Retention had decided on these, and some of their files may be
            // gone already.
            log.files
                .retain(|file| file.header.base_offset() >= new_base);
        }
        log.start = log
            .files
            .first()
            .map_or(0, |file| file.header.base_offset());
        let last = log.files.last().map(|file| file.header.base_offset());
        log.open_end = unread
            .iter()
            .any(|path| last.is_none_or(|last| base_in_name(path).is_none_or(|base| base >= last)));
        match log.files.iter().filter(|file| !file.sealed).count() {
            // A replica always has one, also when it is stopped.
            0 => {
                log.open_end = true;
                log.problem(
                    directory,
                    "holds no unsealed segment (.active) that could be read, and every replica \
                     has one: the newest records may be missing",
                );
            }
            1 => {}
            many => log.problem(
                directory,
                format!("holds {many} unsealed segments (.active), and a replica has one"),
            ),
        }
        Ok(log)
    }

    fn header_of(&self, path: &Path) -> VtopLogResult<(AnyHeader, u64)> {
        let mut file = self
            .env
            .storage
            .open(path, OpenMode::Read)
            .map_err(|source| io_error(path, source))?;
        read_header_with_path(file.as_mut(), path)
    }

    fn intent<T>(&mut self, path: &Path, decode: fn(&[u8]) -> VtopLogResult<T>) -> Option<T> {
        let read = self
            .env
            .storage
            .read(path)
            .map_err(|source| io_error(path, source))
            .and_then(|bytes| decode(&bytes));
        match read {
            Ok(intent) => Some(intent),
            Err(error) => {
                self.problem(path, format!("could not be read: {error}"));
                None
            }
        }
    }

    /// The newest file names the range. One of another range does not belong
    /// here.
    fn drop_other_ranges(&mut self, unread: &mut Vec<PathBuf>) {
        let newest = self
            .files
            .iter()
            .max_by_key(|file| file.header.base_offset());
        self.name = newest.map(|file| range_name(&file.header));
        let Some(name) = self.name.clone() else {
            return;
        };
        let (kept, others): (Vec<_>, Vec<_>) = std::mem::take(&mut self.files)
            .into_iter()
            .partition(|file| range_name(&file.header).is_range_of(&name));
        self.files = kept;
        for file in others {
            let other = range_name(&file.header);
            self.problem(
                &file.path,
                format!(
                    "belongs to another range ({} of topic {}, epoch {}) and was not read",
                    other.range_id, other.topic, other.topic_epoch
                ),
            );
            unread.push(file.path);
        }
    }

    fn problem(&mut self, path: &Path, what: impl Into<String>) {
        self.problems.push(Problem {
            path: path.to_path_buf(),
            what: what.into(),
        });
    }

    /// `None` if no segment could be read.
    pub fn name(&self) -> Option<&RangeName> {
        self.name.as_ref()
    }

    /// Where the log starts.
    pub fn start(&self) -> u64 {
        self.start
    }

    pub fn segments(&self) -> usize {
        self.files.len()
    }

    /// What was wrong before a record was read.
    pub fn problems(&self) -> &[Problem] {
        &self.problems
    }

    /// The offset an unfinished truncation cuts at. The next start of a node
    /// deletes every record from there on.
    pub fn unfinished_cut(&self) -> Option<u64> {
        self.unfinished_cut
    }

    /// The offset an unfinished retention deletes up to. What is below it is
    /// not read.
    pub fn unfinished_retention(&self) -> Option<u64> {
        self.unfinished_retention
    }

    /// Read from `from`, or from the start of the log if that is later.
    pub fn read(&self, from: u64) -> LogReader<'_> {
        let from = from.max(self.start);
        let first = self
            .files
            .iter()
            .rposition(|file| file.header.base_offset() <= from)
            .unwrap_or(0);
        LogReader {
            log: self,
            following: first,
            at: self
                .files
                .get(first)
                .map_or(from, |file| file.header.base_offset()),
            from,
            given: 0,
            open: None,
            ended: false,
            problems: Vec::new(),
            behind_the_commit: None,
        }
    }
}

fn range_name(header: &AnyHeader) -> RangeName {
    RangeName {
        topic: header.topic().to_owned(),
        topic_epoch: header.topic_epoch(),
        range_id: header.range_id(),
        range_generation: header.range_generation(),
    }
}

/// The base offset in the name of a segment file ([`super::segment_stem`]).
fn base_in_name(path: &Path) -> Option<u64> {
    path.file_stem()?
        .to_str()?
        .strip_prefix("range-")?
        .parse()
        .ok()
}

/// What the sidecar of a segment says it holds.
struct Claim {
    next_offset: u64,
    content_bytes: u64,
    /// The content root. Only a sealed segment has one.
    root: Option<String>,
}

struct OpenFile<'a> {
    file: &'a File,
    reader: BufReader<Box<dyn StorageFile>>,
    position: u64,
    /// Where the records that count end.
    end: u64,
    len: u64,
    claim: Option<Claim>,
    /// `None` once a frame was passed over: the root cannot be checked.
    content: Option<ContentAccumulator>,
}

impl OpenFile<'_> {
    fn claimed_end(&self) -> Option<u64> {
        self.claim.as_ref().map(|claim| claim.next_offset)
    }

    /// The frame at `position`, which has to be the one of `offset`.
    fn frame(&mut self, position: u64, offset: u64) -> VtopLogResult<Option<(LogRecord, Vec<u8>)>> {
        let header = &self.file.header;
        self.reader
            .seek(SeekFrom::Start(position))
            .map_err(|source| io_error(&self.file.path, source))?;
        self.frame_here(position, offset - header.base_offset())
    }

    fn frame_here(
        &mut self,
        position: u64,
        relative: u64,
    ) -> VtopLogResult<Option<(LogRecord, Vec<u8>)>> {
        let header = &self.file.header;
        let read = read_frame_any(
            header.format_version(),
            &mut self.reader,
            position,
            header.max_record_bytes(),
        )
        .map_err(|error| with_path(error, &self.file.path))?;
        Ok(match read {
            FrameRead::Complete(frame) if frame.relative_offset == relative => {
                Some((frame.record, frame.encoded))
            }
            _ => None,
        })
    }

    /// Where the frame after the bad one at `position` is, and its offset.
    ///
    /// The bad frame's own length leads to it if the damage is elsewhere in
    /// the frame. Otherwise the index of a sealed segment names some of the
    /// later ones. The bytes between are not searched for a frame: the value
    /// of a record can hold bytes that look like one.
    fn after_damage(&mut self, storage: &dyn Storage, bad: u64) -> Option<(u64, u64)> {
        let mut prefix = [0_u8; 12];
        let read = self
            .reader
            .seek(SeekFrom::Start(self.position))
            .and_then(|_| self.reader.read_exact(&mut prefix));
        if read.is_ok() {
            let body = u32::from_be_bytes(prefix[8..].try_into().expect("four bytes"));
            let next = self.position + prefix.len() as u64 + u64::from(body);
            if next < self.end && matches!(self.frame(next, bad + 1), Ok(Some(_))) {
                return Some((next, bad + 1));
            }
            if next == self.end && self.claimed_end() == Some(bad + 1) {
                return Some((next, bad + 1));
            }
        }
        if !self.file.sealed {
            return None;
        }
        let paths = SegmentPaths::from_segment(&self.file.path).ok()?;
        for entry in read_index(storage, &paths.index).ok()? {
            let ahead = entry.offset > bad && (self.position..self.end).contains(&entry.position);
            if ahead && matches!(self.frame(entry.position, entry.offset), Ok(Some(_))) {
                return Some((entry.position, entry.offset));
            }
        }
        None
    }
}

/// The records of a [`LogOnDisk`], one by one.
pub struct LogReader<'a> {
    log: &'a LogOnDisk,
    /// The file to open after the one that is open.
    following: usize,
    /// The next offset to find.
    at: u64,
    /// Nothing below this is given out: it was not asked for.
    from: u64,
    /// Nor below this: another file had it.
    given: u64,
    open: Option<OpenFile<'a>>,
    ended: bool,
    problems: Vec<Problem>,
    behind_the_commit: Option<BehindTheCommit>,
}

impl<'a> LogReader<'a> {
    /// What was wrong so far, since the last call.
    pub fn take_problems(&mut self) -> Vec<Problem> {
        std::mem::take(&mut self.problems)
    }

    /// Known once the unsealed segment was read to its end.
    pub fn behind_the_commit(&self) -> Option<BehindTheCommit> {
        self.behind_the_commit
    }

    /// The offset after the last one that was read or passed over. Where the
    /// log ends, once there are no more items.
    pub fn at(&self) -> u64 {
        self.at.max(self.given)
    }

    fn problem(&mut self, path: &Path, what: impl Into<String>) {
        self.problems.push(Problem {
            path: path.to_path_buf(),
            what: what.into(),
        });
    }

    fn not_read(&mut self, to: Option<u64>) -> Option<LogItem> {
        let from = self.at().max(self.from);
        match to {
            Some(to) => self.at = self.at.max(to),
            None => self.ended = true,
        }
        to.is_none_or(|to| to > from)
            .then_some(LogItem::NotRead { from, to })
    }

    /// Open the next file. Returns offsets that no file has.
    fn open_next(&mut self) -> Option<LogItem> {
        let log = self.log;
        let Some(file) = log.files.get(self.following) else {
            self.ended = true;
            return if log.open_end {
                self.not_read(None)
            } else {
                None
            };
        };
        let base = file.header.base_offset();
        let at = self.at();
        if base > at {
            let (from, to) = (at, base - 1);
            self.problem(
                &file.path,
                format!("no file holds the offsets {from} to {to} before it"),
            );
            return self.not_read(Some(base));
        }
        self.following += 1;
        if base < at {
            self.problem(
                &file.path,
                format!(
                    "holds offsets from {base} on again, which another file holds up to {}: only \
                     the other file's records were read there",
                    at - 1
                ),
            );
            self.given = at;
        }
        self.at = base;
        match self.open_file(file) {
            Ok(open) => {
                self.open = Some(open);
                None
            }
            Err(error) => {
                self.problem(&file.path, format!("could not be read: {error}"));
                self.give_up(None)
            }
        }
    }

    /// Nothing more of the file that starts at or before `at` can be read, and
    /// it holds records up to `claimed`, if that is known.
    fn give_up(&mut self, claimed: Option<u64>) -> Option<LogItem> {
        self.open = None;
        let next_file = self.log.files.get(self.following);
        let to = claimed.or(next_file.map(|file| file.header.base_offset()));
        self.not_read(to)
    }

    fn open_file(&mut self, file: &'a File) -> VtopLogResult<OpenFile<'a>> {
        let storage = self.log.env.storage.as_ref();
        let io = |source| io_error(&file.path, source);
        let mut opened = storage.open(&file.path, OpenMode::Read).map_err(io)?;
        let len = opened.len().map_err(io)?;
        opened.seek(SeekFrom::Start(file.header_len)).map_err(io)?;
        let claim = match self.claim_of(file) {
            Ok(claim) => Some(claim),
            Err(error) => {
                let what = if file.sealed {
                    format!("its manifest could not be used: {error}")
                } else {
                    format!(
                        "its commit boundary could not be read, so it is not known which of its \
                         last records were committed: {error}"
                    )
                };
                self.problem(&file.path, what);
                None
            }
        };
        let committed = claim
            .as_ref()
            .filter(|_| !file.sealed)
            .map(|claim| file.header_len.saturating_add(claim.content_bytes));
        Ok(OpenFile {
            file,
            reader: BufReader::with_capacity(READ_AHEAD, opened),
            position: file.header_len,
            end: committed.unwrap_or(len).min(len),
            len,
            claim,
            content: file
                .sealed
                .then(|| ContentAccumulator::for_header(&file.header)),
        })
    }

    fn claim_of(&self, file: &File) -> VtopLogResult<Claim> {
        let storage = self.log.env.storage.as_ref();
        let mismatch = |what: &str| LogError::ManifestMismatch(what.to_owned());
        if !file.sealed {
            let paths = SegmentPaths::from_active(&file.path)?;
            let boundary = read_commit_boundary(storage, &paths.commit)?;
            if boundary.segment_id != file.header.segment_id() {
                return Err(mismatch("it is the boundary of another segment"));
            }
            return Ok(Claim {
                next_offset: boundary.committed_offset,
                content_bytes: boundary.content_bytes,
                root: None,
            });
        }
        let paths = SegmentPaths::from_segment(&file.path)?;
        let bytes = storage
            .read(&paths.manifest)
            .map_err(|source| io_error(&paths.manifest, source))?;
        let decode = |error: serde_json::Error| mismatch(&format!("cannot decode it: {error}"));
        let (claim, canonical, same) = match &file.header {
            AnyHeader::V1(header) => {
                let manifest: SegmentManifest = serde_json::from_slice(&bytes).map_err(decode)?;
                let canonical = canonical_manifest_bytes(&manifest)?;
                let same = manifest.descriptor == header.descriptor;
                let claim = Claim {
                    next_offset: manifest.next_offset,
                    content_bytes: manifest.content_bytes,
                    root: Some(manifest.blake3_root),
                };
                (claim, canonical, same)
            }
            AnyHeader::V2(header) => {
                let manifest: SegmentManifestV2 = serde_json::from_slice(&bytes).map_err(decode)?;
                let canonical = canonical_manifest_v2_bytes(&manifest)?;
                let same = manifest.descriptor == header.descriptor;
                let claim = Claim {
                    next_offset: manifest.next_offset,
                    content_bytes: manifest.content_bytes,
                    root: Some(manifest.chunk_tree_root),
                };
                (claim, canonical, same)
            }
        };
        if canonical != bytes {
            return Err(mismatch("it is not as the engine writes it"));
        }
        if !same || claim.next_offset < file.header.base_offset() {
            return Err(mismatch("it is the manifest of another segment"));
        }
        Ok(claim)
    }

    /// The file was read to its end. Returns offsets it should have had.
    fn close(&mut self, open: OpenFile<'a>) -> Option<LogItem> {
        let path = &open.file.path;
        let held = open.position - open.file.header_len;
        if !open.file.sealed {
            let Some(claim) = &open.claim else {
                // What it held at its last commit is not known.
                let last = self.following == self.log.files.len();
                return if last { self.not_read(None) } else { None };
            };
            let (next, bytes) = (claim.next_offset, claim.content_bytes);
            if next == self.at && bytes == held {
                self.look_behind(open);
                return None;
            }
            let at = self.at;
            self.problem(
                path,
                format!(
                    "its commit boundary says that the log goes up to offset {next} and {bytes} \
                     bytes, and the file holds records up to {at} and {held} bytes"
                ),
            );
            return self.not_read(Some(next));
        }
        let claim = open.claim?;
        let same_root = match open.content {
            Some(content) => {
                let (_, root) = content.finalize();
                claim.root.as_deref() == Some(root.to_hex().as_str())
            }
            None => true,
        };
        if claim.next_offset != self.at || claim.content_bytes != held || !same_root {
            self.problem(
                path,
                "its records are not the ones its manifest describes, though each is whole in \
                 itself",
            );
        }
        self.not_read(Some(claim.next_offset))
    }

    /// Count what is behind the commit boundary.
    fn look_behind(&mut self, mut open: OpenFile<'_>) {
        if open.position >= open.len {
            return;
        }
        let (from, mut position, mut records) = (self.at, open.position, 0);
        let base = open.file.header.base_offset();
        // The reader stands at the boundary.
        while let Ok(Some((_, encoded))) = open.frame_here(position, from + records - base) {
            position += encoded.len() as u64;
            records += 1;
        }
        self.behind_the_commit = Some(BehindTheCommit {
            from,
            records,
            torn_bytes: open.len - position,
        });
    }
}

impl Iterator for LogReader<'_> {
    type Item = LogItem;

    fn next(&mut self) -> Option<LogItem> {
        while !self.ended {
            let Some(mut open) = self.open.take() else {
                if let Some(item) = self.open_next() {
                    return Some(item);
                }
                continue;
            };
            if open.position >= open.end {
                if let Some(item) = self.close(open) {
                    return Some(item);
                }
                continue;
            }
            let offset = self.at;
            let read = open.frame_here(open.position, offset - open.file.header.base_offset());
            let why = match read {
                Ok(Some((record, encoded))) if open.position + encoded.len() as u64 <= open.end => {
                    if let Some(content) = &mut open.content {
                        content.update(&encoded);
                    }
                    open.position += encoded.len() as u64;
                    let format_version = open.file.header.format_version();
                    self.at += 1;
                    self.open = Some(open);
                    if offset < self.from || offset < self.given {
                        continue;
                    }
                    return Some(LogItem::Record {
                        offset,
                        format_version,
                        record,
                    });
                }
                Ok(Some(_)) => "the commit boundary lies inside it".to_owned(),
                Ok(None) => "no whole record with this offset is there".to_owned(),
                Err(error) => error.to_string(),
            };
            let (path, position) = (&open.file.path, open.position);
            self.problem(
                path,
                format!("the record at offset {offset} (byte {position}) could not be read: {why}"),
            );
            let item = match open.after_damage(self.log.env.storage.as_ref(), offset) {
                Some((position, next)) => {
                    open.content = None;
                    open.position = position;
                    match open.reader.seek(SeekFrom::Start(position)) {
                        Ok(_) => {
                            self.open = Some(open);
                            self.not_read(Some(next))
                        }
                        Err(_) => self.give_up(open.claimed_end()),
                    }
                }
                None => self.give_up(open.claimed_end()),
            };
            if item.is_some() {
                return item;
            }
        }
        None
    }
}

impl std::iter::FusedIterator for LogReader<'_> {}

#[cfg(test)]
mod tests;

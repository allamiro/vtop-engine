//! A range of a file or a spool that failed and was not handed back, reached
//! again without the read position of its source.
//!
//! The adapters' cursors only ever move forward past what is committed. A
//! range whose file could not be opened when its batch failed is left behind
//! by the ranges above it, so it is read here on its own: the file is found
//! and proven to be the one the range was read from, and exactly the bytes
//! asked for are read through the descriptor that was proven.
//!
//! "Could not find out" is not "it is another file": the first passes, and
//! the range is asked about again ([`Reached::Unopenable`]).

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use vtop_core::errors::VtopError;
use vtop_core::types::{
    ContentFingerprint, PrefixDigest, ProgressMarker, SourceType, TelemetryFormat,
};

use crate::base::{DiscoveredSource, ReadResult};
use crate::continuity::{self, Identity, Tail};
use crate::file_source::{recorded_ctime, FileSource};
use crate::new_file::{EveryByte, NewFiles, ReadOf};
use crate::rotated::held_at;
use crate::syslog_spool_source::SyslogSpoolSource;

/// What became of the file a range was read from.
#[derive(Debug)]
pub enum Reached {
    /// Here it is, with the content the range was read from.
    Same(RangeFile),
    /// It cannot be told now: something that may be the file cannot be opened
    /// or read.
    Unopenable(io::Error),
    /// Nothing is at its path, and it is under no other name that is looked
    /// at.
    Gone,
    /// Another file, or other content, is at its path, and it is under no
    /// other name that is looked at.
    Other {
        /// The file at the path has the inode and the first page of the
        /// range's all the same: it was cut or rewritten above that, and some
        /// of the range may still be in it.
        same_start: bool,
    },
}

/// The file of a range, proven and open. It stays on that file whatever
/// happens to its name. A clone is of the same descriptor.
#[derive(Debug, Clone)]
pub struct RangeFile {
    file: Arc<File>,
    /// Since when the source held it, if it was reached by a descriptor of the
    /// source ([`crate::rotated::HeldFile::since`]). That one may be closed since.
    since: Option<DateTime<Utc>>,
    /// The source path the range is archived under.
    path: String,
    kind: Kind,
    format: TelemetryFormat,
    resumed: Option<Box<ProgressMarker>>,
    new_files: Arc<NewFiles>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Kind {
    Lines,
    WholeFile,
    Spool,
}

/// What the markers of a range recorded of the file they were taken from.
#[derive(Debug)]
pub(crate) struct Evidence {
    pub(crate) path: String,
    inode: u64,
    contents: Vec<ContentFingerprint>,
    tails: Vec<Tail>,
    min_len: u64,
    /// The ctime it had when the range was read. A spool marker has none.
    seen: Option<DateTime<Utc>>,
    /// When a spool was made. Not of a file: its times say less than its bytes
    /// ([`crate::new_file`]), and a spool's markers have no hash of those.
    born: Option<DateTime<Utc>>,
    /// The ctime at the read the range begins with, and where that is: how a
    /// range is known when it is handed back.
    begins: (Option<DateTime<Utc>>, u64),
    /// What every byte below the end of the range was, and where that ends.
    below: Option<(u64, EveryByte)>,
}

impl Evidence {
    /// `None` where they prove nothing: no inode or no first page (rows of old
    /// releases), or markers of two files.
    pub(crate) fn of(start: &ProgressMarker, end: &ProgressMarker) -> Option<Self> {
        let mut found: Option<Self> = None;
        for marker in [start, end] {
            let (path, inode, from, end_byte, len) = match marker {
                ProgressMarker::File {
                    path,
                    inode,
                    start_byte,
                    end_byte,
                    file_size,
                    ..
                } => (path, (*inode)?, *start_byte, *end_byte, *file_size),
                ProgressMarker::SyslogSpool {
                    path,
                    inode,
                    start_byte,
                    end_byte,
                    file_size,
                    ..
                } => {
                    let len = file_size.unwrap_or(0);
                    (path, (*inode)?, *start_byte, *end_byte, len)
                }
                ProgressMarker::Kafka { .. } => return None,
            };
            let content = marker.content_fingerprint()?.clone();
            let seen = marker.ctime().and_then(recorded_ctime);
            let evidence = found.get_or_insert_with(|| Self {
                path: path.clone(),
                inode,
                contents: Vec::new(),
                tails: Vec::new(),
                min_len: 0,
                seen: None,
                born: None,
                begins: (seen, from),
                below: None,
            });
            if evidence.path != *path || evidence.inode != inode {
                return None;
            }
            // Of the last marker only: that of the first says nothing of the
            // range.
            let digest = marker
                .prefix_digest()
                .map(|below| (end_byte, below.clone()));
            let tail = Tail::at(end_byte, marker.tail_fingerprint().cloned());
            evidence.below = EveryByte::below(end_byte, digest, tail.as_ref(), Some(&content));
            evidence.contents.push(content);
            evidence.tails.extend(tail);
            evidence.min_len = evidence.min_len.max(len).max(end_byte);
            evidence.seen = evidence.seen.max(seen);
            if matches!(marker, ProgressMarker::SyslogSpool { .. }) {
                evidence.born = marker.born().and_then(recorded_ctime).or(evidence.born);
            }
        }
        found
    }

    /// The file system makes up when a file was made.
    pub(crate) fn forget_birth(&mut self) {
        self.born = None;
    }

    /// Not a file that was made after the range was read, wherever it is: that is
    /// a new one, which was given the inode ([`crate::new_file`]). Its bytes are
    /// archived as its own. A descriptor that is held `since` that read, or since
    /// before it, is on the range's file.
    fn proves(
        &self,
        file: &File,
        since: Option<DateTime<Utc>>,
        new_files: &NewFiles,
    ) -> io::Result<bool> {
        if !self.judge(file, &self.tails.iter().collect::<Vec<_>>(), self.min_len)? {
            return Ok(false);
        }
        let read = ReadOf {
            path: &self.path,
            seen: self.seen,
            begins: self.begins,
            below: self.below.clone(),
        };
        Ok(held_at(since, self.seen) || new_files.born_after(file, &read)?.is_none())
    }

    fn judge(&self, file: &File, tails: &[&Tail], min_len: u64) -> io::Result<bool> {
        if self.born.is_some() && continuity::is_other_birth(self.born, continuity::born(file)) {
            return Ok(false);
        }
        let contents: Vec<_> = self.contents.iter().collect();
        continuity::judge(
            file,
            &Identity {
                inode: self.inode,
                contents: &contents,
                tails,
                min_len,
            },
        )
    }

    /// Look for the file: among the descriptors `held`, each with since when it
    /// is ([`crate::rotated::HeldFile::since`]), at its path, and where a rotation
    /// leaves it, if the source looks there: `named` lists the names an inode has
    /// now, and says if it could not look everywhere.
    pub(crate) fn reach<'a>(
        self,
        held: impl Iterator<Item = (&'a File, Option<DateTime<Utc>>)>,
        named: Option<impl FnOnce(&str, u64) -> (Vec<PathBuf>, Option<io::Error>)>,
        kind: Kind,
        format: &TelemetryFormat,
        new_files: &Arc<NewFiles>,
    ) -> Reached {
        let mut unknown = None;
        let mut other = None;
        let mut same = |file: File, since| match self.proves(&file, since, new_files) {
            Ok(true) => Some((file, since)),
            Ok(false) => None,
            Err(error) => {
                unknown = Some(error);
                None
            }
        };
        let here = |(file, since)| {
            Reached::Same(RangeFile {
                file: Arc::new(file),
                since,
                path: self.path.clone(),
                kind,
                format: format.clone(),
                resumed: None,
                new_files: Arc::clone(new_files),
            })
        };
        let mut errors = Vec::new();
        for (file, since) in held {
            match file.try_clone() {
                Ok(file) => {
                    if let Some(file) = same(file, since) {
                        return here(file);
                    }
                }
                Err(error) => errors.push(error),
            }
        }
        match continuity::open_regular(Path::new(&self.path)) {
            Ok(file) => {
                let same_start = !continuity::made_after(&file, self.seen)
                    && self.judge(&file, &[], 0).unwrap_or(false);
                other = Some(same_start);
                if let Some(file) = same(file, None) {
                    return here(file);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) if continuity::settles(&error) => other = Some(false),
            Err(error) => errors.push(error),
        }
        if let Some(named) = named {
            let (names, unlisted) = named(&self.path, self.inode);
            for name in names {
                match continuity::open_regular(&name) {
                    Ok(file) => {
                        if let Some(file) = same(file, None) {
                            return here(file);
                        }
                    }
                    Err(error) if continuity::settles(&error) => {}
                    Err(error) => errors.push(error),
                }
            }
            errors.extend(unlisted.filter(|error| !continuity::settles(error)));
        }
        match (unknown.or_else(|| errors.into_iter().next()), other) {
            (Some(error), _) => Reached::Unopenable(error),
            (None, Some(same_start)) => Reached::Other { same_start },
            (None, None) => Reached::Gone,
        }
    }
}

impl RangeFile {
    /// The source a batch of the range is of.
    pub fn source(&self) -> DiscoveredSource {
        DiscoveredSource {
            source_type: match self.kind {
                Kind::Lines | Kind::WholeFile => SourceType::File,
                Kind::Spool => SourceType::SyslogSpool,
            },
            source_name: self.path.clone(),
            format: self.format.clone(),
        }
    }

    pub(crate) fn resumed_at(mut self, marker: Option<&ProgressMarker>) -> Self {
        self.resumed = marker.cloned().map(Box::new);
        self
    }

    /// Where a start resumed this file, which it recognised as one archived
    /// under another path: every byte below is archived there, though no row
    /// of this path says so. `None` for any other file, and for one that no
    /// longer holds what was recognised.
    pub fn resumed(&self) -> io::Result<Option<&ProgressMarker>> {
        match &self.resumed {
            Some(at) if self.holds(at, at)? => Ok(Some(at)),
            _ => Ok(None),
        }
    }

    /// For tests in other crates: read from `file` from now on.
    #[doc(hidden)]
    pub fn read_through(&mut self, file: File) {
        self.file = Arc::new(file);
        self.since = None;
    }

    /// Whether the range between two markers, a committed row's, was read from
    /// what this file holds now, and not from what was at its inode before a
    /// truncation or a rewrite. An error is "could not find out".
    pub fn holds(&self, start: &ProgressMarker, end: &ProgressMarker) -> io::Result<bool> {
        match Evidence::of(start, end) {
            Some(evidence) if evidence.path == self.path => {
                evidence.proves(&self.file, self.since, &self.new_files)
            }
            _ => Ok(false),
        }
    }

    /// Read from `from`, at most up to `to` and the budgets, as the source
    /// reads: whole lines, or bytes as they are for a whole file. `None` when
    /// the bytes do not end at `to` as they did, so this is not the content.
    ///
    /// `below` is the digest of the bytes below `from`, as they were read for the
    /// row that ends there. If the file still has those just below `from`, the read
    /// records the digest up to its own end. A spool has none.
    pub async fn read(
        &self,
        from: u64,
        to: u64,
        max_records: usize,
        max_bytes: usize,
        below: Option<&PrefixDigest>,
    ) -> Result<Option<ReadResult>, VtopError> {
        let file = tokio::fs::File::from_std(self.file.try_clone()?);
        let path = &self.path;
        match self.kind {
            Kind::Lines => {
                FileSource::read_lines_of(file, path, from, to, max_records, max_bytes, below).await
            }
            Kind::WholeFile => {
                FileSource::read_bytes_of(file, path, from, to, max_bytes, below).await
            }
            Kind::Spool => {
                SyslogSpoolSource::read_lines_of(file, path, from, to, max_records, max_bytes).await
            }
        }
    }
}

//! A copy of the state at one applied index, for an operator to keep away from
//! the voters.
//!
//! A backup is an ordinary snapshot file (see [`super::snapshot`]) in a
//! directory of its own, with a JSON file beside it that says what it is:
//!
//! ```text
//! meta-backup-{time}-{last index:020}-{snapshot id}.vmsnap
//! meta-backup-{time}-{last index:020}-{snapshot id}.json
//! ```
//!
//! The snapshot is the last thing to get its name, after both files are
//! complete, synced and, for the snapshot, read back. So whatever bears the
//! name of a backup is whole and has its description, also after a crash.
//!
//! Nothing here deletes a backup, or what a killed process left: see
//! [`BackupDir::max_files`].

use super::snapshot::{decode_snapshot_file, EncodedSnapshot, MAX_SNAPSHOT_FILE_BYTES};
use super::{
    codec_corrupt, corrupt, io_error, sync_parent, write_new, MetaStoreError, MetaStoreResult,
};
use crate::command::SUPPORTED_FEATURE_LEVEL;
use crate::state::{summarize_snapshot, SnapshotSummary};
use crate::storage::log::MetaMembership;
use std::io::Read;
use std::path::{Path, PathBuf};
use thiserror::Error;
use uuid::Uuid;
use vtop_log::env::{Env, OpenMode};

/// How many backups a directory holds before the next one is refused, when the
/// operator names no other number.
pub const DEFAULT_MAX_BACKUP_FILES: u32 = 16;

/// The `kind` and the `format` in the description of a backup.
pub const BACKUP_DESCRIPTION_KIND: &str = "vtop-metadata-backup";
pub const BACKUP_DESCRIPTION_VERSION: u32 = 1;

const PREFIX: &str = "meta-backup-";
const SNAPSHOT: &str = ".vmsnap";
const DESCRIPTION: &str = ".json";
const UNFINISHED: &str = ".tmp";

/// Where a node writes its backups.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupDir {
    pub path: PathBuf,
    /// With this many in the directory, unfinished ones counted, the next one
    /// is refused. Nothing is deleted to make room: only the operator knows
    /// which copies are safe elsewhere. The limit is there because a full disk
    /// stops a voter, and a request can come from a script that runs wild.
    pub max_files: u32,
}

/// What [`BackupDir::held`] counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HeldBackups {
    pub finished: u32,
    /// Snapshots that a killed process did not finish.
    pub unfinished: u32,
}

#[derive(Debug, Error)]
pub enum BackupError {
    /// Nothing was written. The message says why, and what to do.
    #[error("{0}")]
    Refused(String),
    #[error(transparent)]
    Store(#[from] MetaStoreError),
    /// The last step failed. The snapshot has its name, or it is not known
    /// whether it has. If it is there it is whole, and a power failure can take
    /// it away again.
    #[error(
        "{} may be there all the same: {source}. Check it with `vtopctl meta backup verify` \
         before you use it, or delete it and its .json",
        path.display()
    )]
    MayBeThere {
        path: PathBuf,
        source: MetaStoreError,
    },
}

/// A backup that was written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrittenBackup {
    pub file_name: String,
    pub taken_at_ms: i64,
    pub contents: BackupContents,
    /// What the directory holds now, this one included.
    pub held: HeldBackups,
}

/// What a backup file holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupContents {
    pub cluster_id: Uuid,
    /// The last log entry in the state, and its term.
    pub last_index: u64,
    pub last_term: u64,
    pub membership: MetaMembership,
    pub summary: SnapshotSummary,
    /// Of the whole file.
    pub bytes: u64,
    pub blake3: [u8; 32],
}

impl BackupDir {
    /// Count what is in the directory.
    pub fn held(&self, env: &Env) -> MetaStoreResult<HeldBackups> {
        let mut held = HeldBackups::default();
        for entry in env
            .storage
            .read_dir(&self.path)
            .map_err(|source| io_error(&self.path, source))?
        {
            let name = entry.path.file_name().and_then(|name| name.to_str());
            let Some(name) = name.filter(|_| entry.is_regular_file) else {
                continue;
            };
            let is_backup = |name: &str| name.starts_with(PREFIX) && name.ends_with(SNAPSHOT);
            let unfinished = name
                .strip_prefix('.')
                .and_then(|name| name.strip_suffix(UNFINISHED));
            if is_backup(name) {
                held.finished = held.finished.saturating_add(1);
            } else if unfinished.is_some_and(is_backup) {
                held.unfinished = held.unfinished.saturating_add(1);
            }
        }
        Ok(held)
    }

    /// Write the state that `encode` takes as a backup.
    ///
    /// The caller makes sure that one call runs at a time, or the limit can be
    /// passed.
    pub(crate) fn write(
        &self,
        env: &Env,
        node_id: u64,
        encode: impl FnOnce() -> MetaStoreResult<EncodedSnapshot>,
    ) -> Result<WrittenBackup, BackupError> {
        let mut held = self.held(env)?;
        if held.finished.saturating_add(held.unfinished) >= self.max_files {
            return Err(BackupError::Refused(format!(
                "{} holds {} backups and {} unfinished ones, and backup_max_files is {}. Nothing \
                 was written, and nothing is deleted here. Copy the backups off the host, check \
                 the copies with `vtopctl meta backup verify`, and delete what you no longer need",
                self.path.display(),
                held.finished,
                held.unfinished,
                self.max_files
            )));
        }
        let taken_at_ms = env.clock.now_millis();
        let encoded = encode()?;
        let stem = format!(
            "{PREFIX}{}-{:020}-{}",
            utc(taken_at_ms, ["", "", "T", "", "", "Z"]),
            encoded.last_index(),
            encoded.snapshot_id()
        );
        let unfinished = |name: &str| self.path.join(format!(".{name}{UNFINISHED}"));
        let file_name = format!("{stem}{SNAPSHOT}");
        let path = self.path.join(&file_name);
        let mut written = encoded.write_as(
            unfinished(&file_name),
            path.clone(),
            OpenMode::CreateNewPrivate,
        )?;
        let contents = contents_of(&path, written.bytes())?;

        let described = self.path.join(format!("{stem}{DESCRIPTION}"));
        let temporary = unfinished(&format!("{stem}{DESCRIPTION}"));
        let description = describe(&file_name, node_id, taken_at_ms, &contents);
        write_new(
            env,
            &temporary,
            description.as_bytes(),
            OpenMode::CreateNewPrivate,
        )?;
        if let Err(source) = env.storage.rename(&temporary, &described) {
            let _ = env.storage.remove_file(&temporary);
            return Err(io_error(&described, source).into());
        }
        // Synced before the snapshot has its name, so that none is ever without
        // its description.
        let named = sync_parent(env.storage.as_ref(), &described).and_then(|()| written.publish());
        if let Err(source) = named {
            // The snapshot can have its name already. Then it is whole, and
            // needs the description.
            if matches!(env.storage.exists(&path), Ok(false)) {
                let _ = env.storage.remove_file(&described);
                return Err(source.into());
            }
            return Err(BackupError::MayBeThere { path, source });
        }
        held.finished = held.finished.saturating_add(1);
        Ok(WrittenBackup {
            file_name,
            taken_at_ms,
            contents,
            held,
        })
    }
}

/// Read a backup, or any snapshot file, and check all of it, without the
/// cluster it is from.
pub fn read_backup(env: &Env, path: &Path) -> MetaStoreResult<BackupContents> {
    const MOST: u64 = MAX_SNAPSHOT_FILE_BYTES as u64;
    let mut bytes = Vec::new();
    // One open file, and no more of it than a snapshot can have: another one can
    // get this name, or this one can grow, in the meantime.
    let size = env
        .storage
        .open(path, OpenMode::Read)
        .and_then(|file| {
            let size = file.len()?;
            if size <= MOST {
                bytes.reserve_exact(size as usize);
                file.take(MOST + 1).read_to_end(&mut bytes)?;
            }
            Ok(size.max(bytes.len() as u64))
        })
        .map_err(|source| io_error(path, source))?;
    if size > MOST {
        return Err(corrupt(
            path,
            format!("the file has {size} bytes, and no snapshot has more than {MAX_SNAPSHOT_FILE_BYTES}"),
        ));
    }
    contents_of(path, &bytes)
}

/// Where the description of the backup `path` is.
pub fn description_of(path: &Path) -> PathBuf {
    path.with_extension(&DESCRIPTION[1..])
}

fn contents_of(path: &Path, bytes: &[u8]) -> MetaStoreResult<BackupContents> {
    // The id follows the magic and the version. What is taken here is believed
    // only after the checksum over it was compared.
    let cluster_id = bytes
        .get(10..26)
        .and_then(|id| Uuid::from_slice(id).ok())
        .unwrap_or_default();
    let (meta, payload) = decode_snapshot_file(path, cluster_id, bytes)?;
    let summary = summarize_snapshot(&payload).map_err(|error| codec_corrupt(path, &error))?;
    if summary.feature_level > SUPPORTED_FEATURE_LEVEL {
        return Err(MetaStoreError::NewerFormat {
            path: path.to_path_buf(),
            reason: format!(
                "it is at feature level {}, and this build knows {SUPPORTED_FEATURE_LEVEL}",
                summary.feature_level
            ),
        });
    }
    Ok(BackupContents {
        cluster_id,
        last_index: meta.last_index,
        last_term: meta.last_term,
        membership: meta.membership,
        summary,
        bytes: bytes.len() as u64,
        blake3: *blake3::hash(bytes).as_bytes(),
    })
}

/// The JSON beside a backup: what a person, or a script without `vtopctl`, needs
/// to know of it. The snapshot is the copy; nothing is restored from this.
///
/// It counts the ranges and does not list them: with very many of them the list
/// was larger than the snapshot.
fn describe(file_name: &str, node_id: u64, taken_at_ms: i64, contents: &BackupContents) -> String {
    // Of letters, digits and punctuation that JSON does not escape.
    let quoted = |text: &str| format!("\"{text}\"");
    let ids = |ids: &mut dyn Iterator<Item = u64>| {
        let ids: Vec<_> = ids.map(|id| id.to_string()).collect();
        format!("[{}]", ids.join(", "))
    };
    let membership = &contents.membership;
    let lines = [
        ("kind", quoted(BACKUP_DESCRIPTION_KIND)),
        ("format", BACKUP_DESCRIPTION_VERSION.to_string()),
        ("file", quoted(file_name)),
        ("bytes", contents.bytes.to_string()),
        ("blake3", quoted(&hex(&contents.blake3))),
        ("cluster_id", quoted(&contents.cluster_id.to_string())),
        ("node_id", node_id.to_string()),
        ("release", quoted(env!("CARGO_PKG_VERSION"))),
        (
            "taken_at",
            quoted(&utc(taken_at_ms, ["-", "-", "T", ":", ":", "Z"])),
        ),
        ("taken_at_ms", taken_at_ms.to_string()),
        ("last_index", contents.last_index.to_string()),
        ("last_term", contents.last_term.to_string()),
        ("feature_level", contents.summary.feature_level.to_string()),
        ("records", contents.summary.records.to_string()),
        ("ranges", contents.summary.ranges.to_string()),
        ("voters", ids(&mut membership.voters.iter().map(|id| id.0))),
        (
            "outgoing_voters",
            ids(&mut membership.joint_outgoing.iter().flatten().map(|id| id.0)),
        ),
        (
            "learners",
            ids(&mut membership.learners.iter().map(|(id, _)| id.0)),
        ),
    ]
    .map(|(name, value)| format!("  \"{name}\": {value}"));
    format!("{{\n{}\n}}\n", lines.join(",\n"))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `ms` after 1970 as a date and a time of day in UTC, to the second, with
/// `after` behind the year, the month and so on.
fn utc(ms: i64, after: [&str; 6]) -> String {
    let seconds = ms.div_euclid(1_000);
    let (days, second) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    // Years that begin on March 1, so that a leap day is the last day of one.
    // 719,468 days lie between March 1 of the year 0 and 1970.
    let days = days + 719_468;
    let (era, day) = (days.div_euclid(146_097), days.rem_euclid(146_097));
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let day = day - (365 * year + year / 4 - year / 100);
    let month = (5 * day + 2) / 153;
    let day = day - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year + era * 400 + i64::from(month <= 2);
    let [a, b, c, d, e, f] = after;
    format!(
        "{year:04}{a}{month:02}{b}{day:02}{c}{:02}{d}{:02}{e}{:02}{f}",
        second / 3_600,
        second / 60 % 60,
        second % 60
    )
}

#[cfg(test)]
mod tests;

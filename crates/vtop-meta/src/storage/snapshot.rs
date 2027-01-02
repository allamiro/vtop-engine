//! Durable state-machine snapshots with atomic publication.
//!
//! A snapshot file is `snapshot-{last_index:020}-{last_term:020}.vmsnap`:
//! a checksummed header (cluster, shard, coverage, membership, snapshot id),
//! the state-machine payload from [`crate::state`], and a BLAKE3 trailer over
//! everything. Publication is tmp + sync + rename + dir sync, and the
//! install path verifies the trailer *before* the rename, so a published
//! snapshot is always completely valid — recovery treats anything else as
//! corruption, never as a state to limp along with.

use super::{
    cannot_encode, codec_corrupt, corrupt, io_error, is_atomic_temp_name, refuse_newer_level,
    sync_parent, write_atomic, write_new, MetaStoreError, MetaStoreResult,
};
use crate::storage::log::MetaMembership;
use crate::storage::membership_log_id::MembershipLogId;
use crate::wire::{put_u16, put_u32, put_u64, put_u8, Reader};
use std::path::{Path, PathBuf};
use uuid::Uuid;
use vtop_log::env::{Env, OpenMode};

pub(crate) const SNAPSHOT_MAGIC: &[u8; 8] = b"VTOPMSN1";
const SNAPSHOT_VERSION_V1: u16 = 1;
/// Adds an optional membership LogId published atomically with the snapshot.
const SNAPSHOT_VERSION_V2: u16 = 2;
const CHECKSUM_LEN: usize = 32;
const MAX_SNAPSHOT_ID_BYTES: usize = 64;
const MAX_MEMBERSHIP_BLOCK_BYTES: usize = 64 * 1024;
/// Explicit ceiling so a corrupt length field can never allocate the moon.
///
/// Releases before v0.12.17 write and read 256 MiB at most. A state above that
/// stopped every one of their voters for good, because the next snapshot could
/// not be written; the higher ceiling is what lets them start again. A snapshot
/// above 256 MiB is refused by those releases, so there is no way back to one
/// while the state is that large.
const MAX_SNAPSHOT_PAYLOAD_BYTES: u64 = 512 * 1024 * 1024;
/// The most a whole snapshot file can have: the payload, the membership, and the
/// small fields around them.
pub(crate) const MAX_SNAPSHOT_FILE_BYTES: usize =
    MAX_SNAPSHOT_PAYLOAD_BYTES as usize + MAX_MEMBERSHIP_BLOCK_BYTES + 1024;

/// The last entry that a snapshot from another node may end at, at `clock`
/// milliseconds since 1970. Half of all numbers are left for the entries after
/// it, and no group gets here by itself.
///
/// It goes up by a million entries a second, faster than a group writes. So a
/// group whose snapshot ended here goes on: its next one is accepted as well.
pub(crate) fn last_snapshot_index(clock: u64) -> u64 {
    (1_u64 << 63).saturating_add(clock.saturating_mul(1_000))
}

#[cfg(not(test))]
fn max_payload_bytes() -> u64 {
    MAX_SNAPSHOT_PAYLOAD_BYTES
}

/// The ceiling, or the lower one a test put in its place on its own thread.
#[cfg(test)]
fn max_payload_bytes() -> u64 {
    CEILING_FOR_TEST.get().unwrap_or(MAX_SNAPSHOT_PAYLOAD_BYTES)
}

#[cfg(test)]
thread_local! {
    pub(crate) static CEILING_FOR_TEST: std::cell::Cell<Option<u64>> =
        const { std::cell::Cell::new(None) };
}
/// How many published snapshots survive a successful publication.
const KEEP_NEWEST: usize = 2;

/// Identity and coverage of one published snapshot file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotMeta {
    pub last_index: u64,
    pub last_term: u64,
    pub membership: MetaMembership,
    /// Exact applied membership LogId (meta coordinates), when known.
    /// Present on v2 snapshots so reopen does not need the sidecar.
    pub membership_log_id: Option<MembershipLogId>,
    pub snapshot_id: String,
    pub path: PathBuf,
    /// Size of the published file.
    pub bytes: u64,
}

fn snapshot_file_name(last_index: u64, last_term: u64) -> String {
    format!("snapshot-{last_index:020}-{last_term:020}.vmsnap")
}

fn parse_snapshot_file_name(name: &str) -> Option<(u64, u64)> {
    let stem = name.strip_prefix("snapshot-")?.strip_suffix(".vmsnap")?;
    let (index_digits, term_digits) = stem.split_once('-')?;
    for digits in [index_digits, term_digits] {
        if digits.len() != 20 || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
    }
    Some((index_digits.parse().ok()?, term_digits.parse().ok()?))
}

pub(crate) fn encode_snapshot_file(
    cluster_id: Uuid,
    last_index: u64,
    last_term: u64,
    membership: &MetaMembership,
    snapshot_id: &str,
    payload: &[u8],
    membership_log_id: Option<MembershipLogId>,
) -> MetaStoreResult<Vec<u8>> {
    let invalid = |reason: String| MetaStoreError::InvalidConfig(reason);
    if snapshot_id.is_empty() || snapshot_id.len() > MAX_SNAPSHOT_ID_BYTES {
        return Err(invalid(format!(
            "snapshot id must be 1..={MAX_SNAPSHOT_ID_BYTES} bytes, got {}",
            snapshot_id.len()
        )));
    }
    if let Some(id) = membership_log_id {
        if id.index == 0 {
            return Err(invalid("membership log index must be non-zero".to_owned()));
        }
    }
    let membership_bytes = membership
        .encode()
        .map_err(|error| invalid(format!("cannot encode membership: {error}")))?;
    if membership_bytes.len() > MAX_MEMBERSHIP_BLOCK_BYTES {
        return Err(invalid("membership block exceeds its bound".to_owned()));
    }
    if payload.len() as u64 > max_payload_bytes() {
        return Err(invalid("snapshot payload exceeds its bound".to_owned()));
    }
    // v1 when no membership LogId (legacy golden + callers); v2 embeds it so
    // snapshot publish and membership version are one atomic artifact.
    let version = if membership_log_id.is_some() {
        SNAPSHOT_VERSION_V2
    } else {
        SNAPSHOT_VERSION_V1
    };
    let mut out = Vec::with_capacity(128 + membership_bytes.len() + payload.len());
    out.extend_from_slice(SNAPSHOT_MAGIC);
    put_u16(&mut out, version);
    out.extend_from_slice(cluster_id.as_bytes());
    put_u16(&mut out, crate::keys::META_SHARD_ID);
    put_u64(&mut out, last_index);
    put_u64(&mut out, last_term);
    if let Some(id) = membership_log_id {
        put_u8(&mut out, 1);
        put_u64(&mut out, id.term);
        put_u64(&mut out, id.index);
    }
    put_u32(&mut out, membership_bytes.len() as u32);
    out.extend_from_slice(&membership_bytes);
    put_u16(&mut out, snapshot_id.len() as u16);
    out.extend_from_slice(snapshot_id.as_bytes());
    put_u64(&mut out, payload.len() as u64);
    out.extend_from_slice(payload);
    let checksum = blake3::hash(&out);
    out.extend_from_slice(checksum.as_bytes());
    Ok(out)
}

/// Fully validate snapshot bytes: trailer checksum first, then structure,
/// bounds, and trailing-byte rejection.
pub(crate) fn decode_snapshot_file(
    path: &Path,
    cluster_id: Uuid,
    bytes: &[u8],
) -> MetaStoreResult<(SnapshotMeta, Vec<u8>)> {
    if bytes.len() < CHECKSUM_LEN {
        return Err(corrupt(path, "snapshot is shorter than its checksum"));
    }
    let (body, stored_checksum) = bytes.split_at(bytes.len() - CHECKSUM_LEN);
    if blake3::hash(body).as_bytes() != stored_checksum {
        return Err(corrupt(path, "snapshot trailer checksum mismatch"));
    }
    let mut reader = Reader::new(body);
    let magic = reader
        .take(8, "snapshot magic")
        .map_err(|error| codec_corrupt(path, &error))?;
    if magic != SNAPSHOT_MAGIC {
        return Err(corrupt(path, "snapshot magic mismatch"));
    }
    let version = reader
        .u16("snapshot version")
        .map_err(|error| codec_corrupt(path, &error))?;
    if version != SNAPSHOT_VERSION_V1 && version != SNAPSHOT_VERSION_V2 {
        return Err(MetaStoreError::UnsupportedVersion {
            path: path.to_path_buf(),
            version,
        });
    }
    let stored_cluster = reader
        .uuid("snapshot cluster id")
        .map_err(|error| codec_corrupt(path, &error))?;
    if stored_cluster != cluster_id {
        return Err(corrupt(
            path,
            format!("snapshot belongs to cluster {stored_cluster}, not {cluster_id}"),
        ));
    }
    let shard = reader
        .u16("snapshot shard id")
        .map_err(|error| codec_corrupt(path, &error))?;
    if shard != crate::keys::META_SHARD_ID {
        return Err(corrupt(
            path,
            format!("snapshot belongs to foreign shard {shard}"),
        ));
    }
    let last_index = reader
        .u64("snapshot last index")
        .map_err(|error| codec_corrupt(path, &error))?;
    let last_term = reader
        .u64("snapshot last term")
        .map_err(|error| codec_corrupt(path, &error))?;
    let membership_log_id = if version == SNAPSHOT_VERSION_V2 {
        let present = reader
            .u8("membership log id presence")
            .map_err(|error| codec_corrupt(path, &error))?;
        let term = reader
            .u64("membership log id term")
            .map_err(|error| codec_corrupt(path, &error))?;
        let index = reader
            .u64("membership log id index")
            .map_err(|error| codec_corrupt(path, &error))?;
        match present {
            0 => {
                if term != 0 || index != 0 {
                    return Err(corrupt(path, "absent membership log id must encode zeros"));
                }
                None
            }
            1 => {
                if index == 0 {
                    return Err(corrupt(
                        path,
                        "present membership log id must have non-zero index",
                    ));
                }
                Some(MembershipLogId { term, index })
            }
            _ => {
                return Err(corrupt(
                    path,
                    format!("membership log id presence flag must be 0 or 1, got {present}"),
                ));
            }
        }
    } else {
        None
    };
    let membership_len = reader
        .u32("membership block length")
        .map_err(|error| codec_corrupt(path, &error))? as usize;
    if membership_len > MAX_MEMBERSHIP_BLOCK_BYTES {
        return Err(corrupt(path, "membership block exceeds its bound"));
    }
    let membership_bytes = reader
        .take(membership_len, "membership block")
        .map_err(|error| codec_corrupt(path, &error))?;
    let membership =
        MetaMembership::decode(membership_bytes).map_err(|error| codec_corrupt(path, &error))?;
    let snapshot_id = reader
        .bounded_str(MAX_SNAPSHOT_ID_BYTES, "snapshot id")
        .map_err(|error| codec_corrupt(path, &error))?;
    if snapshot_id.is_empty() {
        return Err(corrupt(path, "snapshot id must not be empty"));
    }
    let payload_len = reader
        .u64("snapshot payload length")
        .map_err(|error| codec_corrupt(path, &error))?;
    if payload_len > max_payload_bytes() {
        return Err(corrupt(path, "snapshot payload exceeds its bound"));
    }
    let payload = reader
        .take(payload_len as usize, "snapshot payload")
        .map_err(|error| codec_corrupt(path, &error))?
        .to_vec();
    reader
        .finish()
        .map_err(|error| codec_corrupt(path, &error))?;
    Ok((
        SnapshotMeta {
            last_index,
            last_term,
            membership,
            membership_log_id,
            snapshot_id,
            path: path.to_path_buf(),
            bytes: bytes.len() as u64,
        },
        payload,
    ))
}

/// What the temporary file of a build is named after. The one of an install
/// is named after the file it becomes (`write_atomic`), so the two cannot
/// meet, also when both are for the same index and term.
const BUILD_TEMP: &str = "snapshot-build";

/// Whether `name` is a temporary file of a snapshot that was never
/// published: `.{snapshot file or BUILD_TEMP}.{uuid}.tmp`.
fn is_unfinished_snapshot(name: &str) -> bool {
    let of = || {
        let (of, id) = name
            .strip_prefix('.')?
            .strip_suffix(".tmp")?
            .rsplit_once('.')?;
        let ours = Uuid::try_parse(id).is_ok_and(|uuid| uuid.to_string() == id);
        ours.then_some(of)
    };
    of().is_some_and(|of| of == BUILD_TEMP || parse_snapshot_file_name(of).is_some())
}

/// Delete what killed builds and installs left behind. Each can be as large
/// as the state, and nothing reads them.
///
/// Only for the one process that has the directory to itself, and before it
/// opens the store: the file of a running build looks the same. Returns what
/// could not be deleted, and why.
pub(crate) fn remove_unfinished(env: &Env, dir: &Path) -> Vec<MetaStoreError> {
    let entries = match env.storage.read_dir(dir) {
        Ok(entries) => entries,
        Err(source) => return vec![io_error(dir, source)],
    };
    let unfinished = entries.into_iter().filter(|entry| {
        let name = entry.path.file_name().and_then(|name| name.to_str());
        entry.is_regular_file && name.is_some_and(is_unfinished_snapshot)
    });
    unfinished
        .filter_map(|entry| {
            let removed = env.storage.remove_file(&entry.path);
            removed.err().map(|source| io_error(&entry.path, source))
        })
        .collect()
}

/// The state at one index, encoded and not yet checked.
pub(crate) struct EncodedSnapshot {
    env: Env,
    dir: PathBuf,
    cluster_id: Uuid,
    last_index: u64,
    last_term: u64,
    membership: MetaMembership,
    membership_log_id: Option<MembershipLogId>,
    snapshot_id: String,
    payload: Vec<u8>,
}

impl EncodedSnapshot {
    pub(super) fn last_index(&self) -> u64 {
        self.last_index
    }

    pub(super) fn snapshot_id(&self) -> &str {
        &self.snapshot_id
    }

    /// [`Self::write_as`], for the directory of the store.
    pub(crate) fn write(self) -> MetaStoreResult<WrittenSnapshot> {
        let temporary = self
            .dir
            .join(format!(".{BUILD_TEMP}.{}.tmp", self.snapshot_id));
        let path = self
            .dir
            .join(snapshot_file_name(self.last_index, self.last_term));
        self.write_as(temporary, path, OpenMode::CreateNew)
    }

    /// Check every record as a reader will, write the snapshot to `temporary`,
    /// and check the file. Needs nothing of the store it is from. `path` is the
    /// name it gets when it is published, and `create` makes the file.
    pub(super) fn write_as(
        self,
        temporary: PathBuf,
        path: PathBuf,
        create: OpenMode,
    ) -> MetaStoreResult<WrittenSnapshot> {
        crate::state::MetaStateMachine::check_snapshot(&self.payload).map_err(cannot_encode)?;
        let bytes = encode_snapshot_file(
            self.cluster_id,
            self.last_index,
            self.last_term,
            &self.membership,
            &self.snapshot_id,
            &self.payload,
            self.membership_log_id,
        )?;
        drop(self.payload);
        write_new(&self.env, &temporary, &bytes, create)?;
        drop(bytes);
        let mut written = WrittenSnapshot {
            env: self.env,
            temporary: Some(temporary.clone()),
            meta: SnapshotMeta {
                last_index: self.last_index,
                last_term: self.last_term,
                membership: self.membership,
                membership_log_id: self.membership_log_id,
                snapshot_id: self.snapshot_id,
                path,
                bytes: 0,
            },
            bytes: Vec::new(),
        };
        written.bytes = written
            .env
            .storage
            .read(&temporary)
            .map_err(|source| io_error(&temporary, source))?;
        written.meta.bytes = written.bytes.len() as u64;
        decode_snapshot_file(&temporary, self.cluster_id, &written.bytes)?;
        Ok(written)
    }
}

/// A complete, synced and checked snapshot under a temporary name. Dropped
/// unpublished, it takes its file with it.
pub(crate) struct WrittenSnapshot {
    env: Env,
    temporary: Option<PathBuf>,
    meta: SnapshotMeta,
    bytes: Vec<u8>,
}

impl WrittenSnapshot {
    pub(super) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Give the file its name, and make that last.
    pub(super) fn publish(&mut self) -> MetaStoreResult<()> {
        if let Some(temporary) = &self.temporary {
            self.env
                .storage
                .rename(temporary, &self.meta.path)
                .map_err(|source| io_error(&self.meta.path, source))?;
        }
        self.temporary = None;
        sync_parent(self.env.storage.as_ref(), &self.meta.path)
    }
}

impl Drop for WrittenSnapshot {
    fn drop(&mut self) {
        if let Some(temporary) = &self.temporary {
            let _ = self.env.storage.remove_file(temporary);
        }
    }
}

/// Manager of the published snapshot set for one directory.
pub struct MetaSnapshots {
    env: Env,
    dir: PathBuf,
    cluster_id: Uuid,
    /// Published snapshots, ascending by (last_index, last_term).
    published: Vec<SnapshotMeta>,
}

impl MetaSnapshots {
    /// Scan the directory and fully validate every published snapshot.
    /// In-flight atomic temporaries are ignored; a published file that fails
    /// validation is an error, because the write and install paths both make
    /// full validity a precondition of publication.
    pub fn open_in(env: &Env, dir: impl AsRef<Path>, cluster_id: Uuid) -> MetaStoreResult<Self> {
        let dir = dir.as_ref().to_path_buf();
        let mut published = Vec::new();
        for entry in env
            .storage
            .read_dir(&dir)
            .map_err(|source| io_error(&dir, source))?
        {
            if !entry.is_regular_file {
                continue;
            }
            let Some(name) = entry.path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if is_atomic_temp_name(name) {
                continue;
            }
            let Some((name_index, name_term)) = parse_snapshot_file_name(name) else {
                continue;
            };
            let bytes = env
                .storage
                .read(&entry.path)
                .map_err(|source| io_error(&entry.path, source))?;
            let (meta, _payload) = decode_snapshot_file(&entry.path, cluster_id, &bytes)?;
            if (meta.last_index, meta.last_term) != (name_index, name_term) {
                return Err(corrupt(
                    &entry.path,
                    format!(
                        "snapshot header covers ({}, {}) but the file name says \
                         ({name_index}, {name_term})",
                        meta.last_index, meta.last_term
                    ),
                ));
            }
            published.push(meta);
        }
        published.sort_by_key(|meta| (meta.last_index, meta.last_term));
        Ok(Self {
            env: env.clone(),
            dir,
            cluster_id,
            published,
        })
    }

    pub fn newest(&self) -> Option<SnapshotMeta> {
        self.published.last().cloned()
    }

    /// Every snapshot in the directory, the newest one last.
    pub(crate) fn published(&self) -> &[SnapshotMeta] {
        &self.published
    }

    pub fn published_count(&self) -> usize {
        self.published.len()
    }

    /// Write and atomically publish a new snapshot, then retire everything
    /// but the newest [`KEEP_NEWEST`] published files.
    pub fn write(
        &mut self,
        last_index: u64,
        last_term: u64,
        membership: MetaMembership,
        snapshot_id: &str,
        payload: &[u8],
        membership_log_id: Option<MembershipLogId>,
    ) -> MetaStoreResult<SnapshotMeta> {
        let encoded = self.encoded(
            last_index,
            last_term,
            membership,
            snapshot_id.to_owned(),
            payload.to_vec(),
            membership_log_id,
        );
        Ok(self.publish_written(encoded.write()?)?.0)
    }

    /// A payload with all that its file needs, to write it without this.
    pub(super) fn encoded(
        &self,
        last_index: u64,
        last_term: u64,
        membership: MetaMembership,
        snapshot_id: String,
        payload: Vec<u8>,
        membership_log_id: Option<MembershipLogId>,
    ) -> EncodedSnapshot {
        EncodedSnapshot {
            env: self.env.clone(),
            dir: self.dir.clone(),
            cluster_id: self.cluster_id,
            last_index,
            last_term,
            membership,
            membership_log_id,
            snapshot_id,
            payload,
        }
    }

    /// Atomically publish a snapshot that was written before, then retire
    /// everything but the newest [`KEEP_NEWEST`] published files.
    ///
    /// One that was installed meanwhile and covers more stays the newest.
    pub(super) fn publish_written(
        &mut self,
        mut written: WrittenSnapshot,
    ) -> MetaStoreResult<(SnapshotMeta, Vec<u8>)> {
        let meta = written.meta.clone();
        written.publish()?;
        self.list(meta.clone())?;
        Ok((meta, std::mem::take(&mut written.bytes)))
    }

    /// Install snapshot bytes received from elsewhere (a leader, in PR 3).
    /// The trailer checksum and full structure are verified *before* the
    /// bytes are renamed into place; nothing invalid can ever be published.
    pub fn install(&mut self, bytes: &[u8]) -> MetaStoreResult<SnapshotMeta> {
        let probe = self.dir.join("snapshot-install.vmsnap");
        let (meta, payload) = decode_snapshot_file(&probe, self.cluster_id, bytes)?;
        // A snapshot at a feature level above this build's is refused BEFORE
        // it is published (#743): a follower that installed it as it is
        // would report a level it does not implement and take writes, and
        // the directory would keep opening. Nothing is written and nothing
        // in the directory changes.
        let state = crate::state::MetaStateMachine::decode_snapshot(&payload)
            .map_err(|error| codec_corrupt(&probe, &error))?;
        refuse_newer_level(
            &self.dir,
            state.feature_level(),
            crate::command::SUPPORTED_FEATURE_LEVEL,
            || {
                format!(
                    "recorded in the snapshot being installed, covering log index {}",
                    meta.last_index
                )
            },
        )?;
        self.publish(
            meta.last_index,
            meta.last_term,
            meta.membership,
            &meta.snapshot_id,
            bytes,
        )
    }

    fn publish(
        &mut self,
        last_index: u64,
        last_term: u64,
        membership: MetaMembership,
        snapshot_id: &str,
        bytes: &[u8],
    ) -> MetaStoreResult<SnapshotMeta> {
        let path = self.dir.join(snapshot_file_name(last_index, last_term));
        write_atomic(&self.env, &path, bytes)?;
        let (decoded, _) = decode_snapshot_file(&path, self.cluster_id, bytes)?;
        let meta = SnapshotMeta {
            last_index,
            last_term,
            membership,
            membership_log_id: decoded.membership_log_id,
            snapshot_id: snapshot_id.to_owned(),
            path,
            bytes: bytes.len() as u64,
        };
        self.list(meta.clone())?;
        Ok(meta)
    }

    /// Add a published snapshot to the list, and retire what is too old.
    fn list(&mut self, meta: SnapshotMeta) -> MetaStoreResult<()> {
        self.published.retain(|existing| existing.path != meta.path);
        self.published.push(meta);
        self.published
            .sort_by_key(|meta| (meta.last_index, meta.last_term));
        self.retire_old()
    }

    fn retire_old(&mut self) -> MetaStoreResult<()> {
        let mut removed_any = false;
        while self.published.len() > KEEP_NEWEST {
            let old = self.published.remove(0);
            self.env
                .storage
                .remove_file(&old.path)
                .map_err(|source| io_error(&old.path, source))?;
            removed_any = true;
        }
        if removed_any {
            self.env
                .storage
                .sync_dir(&self.dir)
                .map_err(|source| io_error(&self.dir, source))?;
        }
        Ok(())
    }

    /// Re-read and re-validate a published snapshot, returning its payload.
    pub fn read(&self, meta: &SnapshotMeta) -> MetaStoreResult<Vec<u8>> {
        let bytes = self
            .env
            .storage
            .read(&meta.path)
            .map_err(|source| io_error(&meta.path, source))?;
        let (stored, payload) = decode_snapshot_file(&meta.path, self.cluster_id, &bytes)?;
        if (stored.last_index, stored.last_term) != (meta.last_index, meta.last_term) {
            return Err(corrupt(
                &meta.path,
                "snapshot coverage changed between scan and read",
            ));
        }
        Ok(payload)
    }
}

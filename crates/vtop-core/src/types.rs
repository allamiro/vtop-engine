//! Common protocol-independent type aliases and enums for the VTOP Engine.

use serde::{Deserialize, Serialize};

/// Unique identifier for a telemetry batch.
pub type BatchId = String;
/// Logical tenant that owns a batch / stream.
pub type TenantId = String;
/// Human-readable source name (topic, file path, spool id, ...).
pub type SourceName = String;
/// Fully-qualified object storage URI (e.g. `s3://bucket/key`).
pub type ObjectUri = String;
/// Fully-qualified manifest storage URI.
pub type ManifestUri = String;

/// The category of telemetry source a batch was produced from.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum SourceType {
    Kafka,
    File,
    SyslogSpool,
}

impl SourceType {
    /// Stable string used in the state store and CLI.
    pub fn as_str(&self) -> &'static str {
        match self {
            SourceType::Kafka => "kafka",
            SourceType::File => "file",
            SourceType::SyslogSpool => "syslog_spool",
        }
    }
}

impl std::str::FromStr for SourceType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "kafka" => Ok(SourceType::Kafka),
            "file" => Ok(SourceType::File),
            "syslog_spool" | "syslog-spool" | "syslog" => Ok(SourceType::SyslogSpool),
            other => Err(format!("unknown source type: {other}")),
        }
    }
}

impl std::fmt::Display for SourceType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The on-the-wire telemetry record format inside a batch.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TelemetryFormat {
    Cef,
    Leef,
    Json,
    Jsonl,
    Syslog,
    Raw,
}

impl TelemetryFormat {
    /// Object file extension fragment for this format (no leading dot).
    pub fn extension(&self) -> &'static str {
        match self {
            TelemetryFormat::Cef => "cef",
            TelemetryFormat::Leef => "leef",
            TelemetryFormat::Json => "json",
            TelemetryFormat::Jsonl => "jsonl",
            TelemetryFormat::Syslog => "syslog",
            TelemetryFormat::Raw => "raw",
        }
    }

    pub fn as_str(&self) -> &'static str {
        self.extension()
    }
}

impl std::str::FromStr for TelemetryFormat {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "cef" => Ok(TelemetryFormat::Cef),
            "leef" => Ok(TelemetryFormat::Leef),
            "json" => Ok(TelemetryFormat::Json),
            "jsonl" | "ndjson" => Ok(TelemetryFormat::Jsonl),
            "syslog" => Ok(TelemetryFormat::Syslog),
            "raw" => Ok(TelemetryFormat::Raw),
            other => Err(format!("unknown telemetry format: {other}")),
        }
    }
}

impl std::fmt::Display for TelemetryFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Compression algorithm applied to a sealed batch.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CompressionType {
    Gzip,
    Zstd,
    None,
}

impl CompressionType {
    /// File extension fragment for the compressed object (no leading dot),
    /// or `None` when compression is disabled.
    pub fn extension(&self) -> Option<&'static str> {
        match self {
            CompressionType::Gzip => Some("gz"),
            CompressionType::Zstd => Some("zst"),
            CompressionType::None => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            CompressionType::Gzip => "gzip",
            CompressionType::Zstd => "zstd",
            CompressionType::None => "none",
        }
    }
}

impl std::str::FromStr for CompressionType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "gzip" | "gz" => Ok(CompressionType::Gzip),
            "zstd" | "zst" => Ok(CompressionType::Zstd),
            "none" => Ok(CompressionType::None),
            other => Err(format!("unknown compression type: {other}")),
        }
    }
}

/// Checksum algorithm used for object integrity. `None` disables checksums
/// (verification falls back to size + existence only — a comparison mode).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChecksumAlgorithm {
    Sha256,
    Blake3,
    None,
}

impl ChecksumAlgorithm {
    pub fn as_str(&self) -> &'static str {
        match self {
            ChecksumAlgorithm::Sha256 => "sha256",
            ChecksumAlgorithm::Blake3 => "blake3",
            ChecksumAlgorithm::None => "none",
        }
    }

    /// Whether this algorithm produces a digest (false when disabled).
    pub fn is_enabled(&self) -> bool {
        !matches!(self, ChecksumAlgorithm::None)
    }
}

impl std::str::FromStr for ChecksumAlgorithm {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "sha256" | "sha-256" => Ok(ChecksumAlgorithm::Sha256),
            "blake3" | "blake-3" => Ok(ChecksumAlgorithm::Blake3),
            "none" | "disabled" | "off" => Ok(ChecksumAlgorithm::None),
            other => Err(format!("unknown checksum algorithm: {other}")),
        }
    }
}

impl std::fmt::Display for ChecksumAlgorithm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Source-agnostic progress marker. This is the central object that binds a
/// physical source position to a batch, and ultimately to a verified object.
///
/// A marker MUST NOT be committed back to the source until the batch reaches
/// [`crate::state_machine::BatchState::Verified`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "source_type", rename_all = "snake_case")]
pub enum ProgressMarker {
    Kafka {
        topic: String,
        partition: i32,
        start_offset: i64,
        end_offset: i64,
        consumer_group: String,
        /// The topic's id (the broker's UUID for it, base64url without
        /// padding) when this range was read. A topic that is deleted and
        /// created again under the same name numbers its offsets from zero
        /// again and gets a new id, so the name and an offset cannot tell
        /// the two logs apart and the id can: the ledger resumes a partition
        /// from the highest committed end among the rows of ONE id.
        ///
        /// LEDGER ONLY: [`ProgressMarker::for_manifest`] clears it, so a
        /// manifest is byte for byte what released readers verify. `None` on
        /// a row written before the field existed, on a broker that has no
        /// topic ids (before Kafka 2.8) or did not answer, and for a stored
        /// value that is empty. Omitted when `None`, so such a marker
        /// serializes as the code before it wrote it.
        #[serde(
            default,
            deserialize_with = "plausible_topic_id",
            skip_serializing_if = "Option::is_none"
        )]
        topic_id: Option<String>,
    },
    File {
        path: String,
        inode: Option<u64>,
        start_byte: u64,
        end_byte: u64,
        file_size: u64,
        mtime: String,
        /// What the file's first bytes were when this read opened it (#578).
        /// Path, inode and length cannot tell a file from a replacement that
        /// reuses the inode and is already longer than the old read position;
        /// its content can. `None` on a row written before the field existed
        /// (judged by inode and length alone, as it always was) and for a
        /// file that was empty at the read. Omitted when `None`, so such a
        /// marker serializes byte for byte as it did before.
        #[serde(
            default,
            deserialize_with = "plausible_fingerprint",
            skip_serializing_if = "Option::is_none"
        )]
        content_fingerprint: Option<ContentFingerprint>,
        /// What the bytes just below `end_byte` were when this read ended
        /// (#620): the SHA-256 of the `len` bytes that END at `end_byte`
        /// (`len` is `end_byte` capped at [`ContentFingerprint::MAX_LEN`]).
        /// A file rewritten in place with the same first page, or a reused
        /// inode whose first page is the old file's, agrees with
        /// `content_fingerprint`; the bytes under the read position do not.
        /// `None` on a row written before the field existed (judged exactly
        /// as before, by the fields it carries) and for a marker at byte 0.
        /// Omitted when `None`, so such a marker serializes byte for byte as
        /// the code before #620 wrote it.
        #[serde(
            default,
            deserialize_with = "plausible_fingerprint",
            skip_serializing_if = "Option::is_none"
        )]
        tail_fingerprint: Option<ContentFingerprint>,
        /// The file's ctime as this read saw it (#619): from the same fstat,
        /// after the read, as `mtime`, and written the same way (RFC 3339
        /// in UTC, up to nanosecond precision). A rewrite of the file moves
        /// it, and so does setting the mtime back, and no process can set
        /// it; so a same-length rewrite confined between the first page and
        /// the page below `end_byte`, with the mtime put back, still differs
        /// here.
        /// `delete_after_commit` requires the file to still have it, at the
        /// covering commit and when a restart re-arms the delete.
        ///
        /// LEDGER ONLY: [`ProgressMarker::for_manifest`] clears it, so a
        /// manifest is byte for byte what released readers verify. `None` on
        /// a row written before the field (judged exactly as before), on a
        /// platform without ctimes, and for a stored value that does not
        /// parse as RFC 3339 ([`plausible_timestamp`]). Omitted when `None`,
        /// so such a marker serializes as the code before it wrote it.
        #[serde(
            default,
            deserialize_with = "plausible_ctime",
            skip_serializing_if = "Option::is_none"
        )]
        ctime: Option<String>,
        /// A digest of EVERY byte below `end_byte`, as this read and the
        /// reads of the same file before it saw them from byte 0 (#748,
        /// [`PrefixDigest`]). The two fingerprints above say nothing about the
        /// bytes between the first page and the page below the end; this does,
        /// and it is what proves that a copy of the file - a `copytruncate`
        /// copy, with a new inode - holds exactly the bytes that were
        /// archived, so it is resumed here instead of archived again.
        ///
        /// LEDGER ONLY: [`ProgressMarker::for_manifest`] clears it. `None` on a
        /// row written before the field (such a copy is read from byte 0, as
        /// before), for a read whose cursor does not know every byte below it
        /// (a seed from a row without one, a re-read from a rotated file), and
        /// for a stored value this build could not have written. Omitted when
        /// `None`, so such a marker serializes as the code before it wrote it.
        #[serde(
            default,
            deserialize_with = "plausible_prefix_digest",
            skip_serializing_if = "Option::is_none"
        )]
        prefix_digest: Option<PrefixDigest>,
        /// When the file was made (its birth time), as the filesystem said it of
        /// the open file that was read, written as `ctime` is. A filesystem gives
        /// the inode number of a deleted file to the next one, and many files
        /// begin with the same bytes: this tells the two apart where the hashes
        /// of a row cannot. The same time is the same file, unless the old one was
        /// read and deleted and the new one made within one tick of the clock
        /// (some milliseconds). Another time alone is no proof of another file: on
        /// overlayfs a file has a new one after its first write.
        ///
        /// LEDGER ONLY: [`ProgressMarker::for_manifest`] clears it. Of a file only
        /// the marker of a read's end has it. `None` on a row written before the
        /// field, on a filesystem that does not say (NFS, some FUSE mounts, ext4
        /// with 128-byte inodes), and for a stored value that does not parse:
        /// unknown, never a difference. Omitted when `None`, so such a marker
        /// serializes as the code before it wrote it.
        #[serde(
            default,
            deserialize_with = "plausible_ctime",
            skip_serializing_if = "Option::is_none"
        )]
        born: Option<String>,
    },
    SyslogSpool {
        spool_id: String,
        path: String,
        /// Identity of the spool file the bytes were read from (fstat on the
        /// open descriptor, #127). `serde(default)` keeps pre-fingerprint
        /// markers deserializable; `None` means "unknown", never "checked".
        #[serde(default)]
        inode: Option<u64>,
        start_byte: u64,
        end_byte: u64,
        received_time_start: Option<String>,
        received_time_end: Option<String>,
        /// The spool's length as the read saw it (#578): an append-only file
        /// never gets shorter, so a later read that saw it shorter read new
        /// content. `None` on a row written before the field existed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        file_size: Option<u64>,
        /// See [`ProgressMarker::File`]'s field of the same name.
        #[serde(
            default,
            deserialize_with = "plausible_fingerprint",
            skip_serializing_if = "Option::is_none"
        )]
        content_fingerprint: Option<ContentFingerprint>,
        /// See [`ProgressMarker::File`]'s field of the same name.
        #[serde(
            default,
            deserialize_with = "plausible_ctime",
            skip_serializing_if = "Option::is_none"
        )]
        born: Option<String>,
    },
}

/// The identity of a file's content (#578): the SHA-256 of its first `len`
/// bytes, where `len` is the file's length when the read opened it, capped
/// at [`ContentFingerprint::MAX_LEN`].
///
/// A file shorter than the cap fingerprints all of itself, so the same file
/// fingerprints differently as it grows: two fingerprints of DIFFERENT
/// lengths say nothing about each other ([`ContentFingerprint::same_content`]
/// answers `None`). The adapter, which has the file, checks a shorter one
/// against the file's own first bytes ([`ContentFingerprint::matches_head`]).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ContentFingerprint {
    /// How many leading bytes the hash covers.
    pub len: u64,
    /// Lowercase hex SHA-256 of those bytes.
    pub sha256: String,
}

impl ContentFingerprint {
    /// How much of a file's start is hashed: one page, read once per open.
    pub const MAX_LEN: usize = 4096;

    /// The fingerprint of a file whose first bytes are `head` (at most
    /// [`Self::MAX_LEN`] of them are used). `None` for an empty file: there
    /// is no content to identify, and a fingerprint of nothing would match
    /// every file.
    pub fn of(head: &[u8]) -> Option<Self> {
        let head = &head[..head.len().min(Self::MAX_LEN)];
        if head.is_empty() {
            return None;
        }
        Some(Self {
            len: head.len() as u64,
            sha256: crate::checksum::sha256_bytes(head),
        })
    }

    /// Whether a file whose first bytes are `head` is the file this
    /// fingerprint was taken from. A file now shorter than the fingerprint
    /// does not match: an append-only file never loses its start.
    pub fn matches_head(&self, head: &[u8]) -> bool {
        usize::try_from(self.len)
            .ok()
            .and_then(|len| head.get(..len))
            .is_some_and(|prefix| crate::checksum::sha256_bytes(prefix) == self.sha256)
    }

    /// The fingerprint of the last [`Self::MAX_LEN`] (at most) of `bytes`:
    /// what a marker records of the bytes that end at its `end_byte` (#620).
    /// `None` for no bytes, as for [`Self::of`].
    pub fn of_tail(bytes: &[u8]) -> Option<Self> {
        Self::of(&bytes[bytes.len().saturating_sub(Self::MAX_LEN)..])
    }

    /// Whether `bytes` are exactly the bytes this fingerprint was taken of:
    /// the same length and the same digest. For a tail fingerprint, the
    /// caller reads the `len` bytes that end at the marker's `end_byte`; a
    /// file too short to hold them yields fewer, which never matches.
    pub fn matches_bytes(&self, bytes: &[u8]) -> bool {
        bytes.len() as u64 == self.len && crate::checksum::sha256_bytes(bytes) == self.sha256
    }

    /// Whether a writer could have produced this fingerprint: a length of
    /// 1..=[`Self::MAX_LEN`] and a digest of 64 LOWERCASE hex digits, which
    /// is what every writer emits. Anything else was corrupted or forged in
    /// storage: a zero length hashes nothing and would match every file, an
    /// uppercase digest matches none (the comparisons are of hex text), and
    /// a length over a page would have a check read that much of the file.
    pub fn is_plausible(&self) -> bool {
        (1..=Self::MAX_LEN as u64).contains(&self.len)
            && self.sha256.len() == 64
            && self
                .sha256
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    }

    /// Whether two fingerprints show the same content: `Some` when they
    /// cover the same number of bytes, `None` when they do not and so cannot
    /// be compared.
    pub fn same_content(&self, other: &Self) -> Option<bool> {
        (self.len == other.len).then(|| self.sha256 == other.sha256)
    }
}

/// A digest of EVERY byte of a file below a file marker's `end_byte`, as the
/// file adapter read them from byte 0 (#748). A first page and the page below
/// the end prove nothing about the bytes between them; this does. It is what
/// lets a copy of the file - logrotate's `copytruncate` makes one, with a new
/// inode - be resumed at the end of what was archived of the original instead
/// of archived again from byte 0.
///
/// [`crate::checksum::PrefixChain`] computes it: the bytes are hashed in
/// blocks of `block` bytes, each chained to the one before. `chain` is the
/// value after the last whole block below `end_byte`, and `sha256` covers
/// that value, the bytes after it up to `end_byte`, and `end_byte` itself. A
/// restart carries the chain on from `chain` by reading at most one block
/// again, not the whole file.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrefixDigest {
    /// The block the chain is taken over, [`crate::checksum::PREFIX_BLOCK`].
    pub block: u64,
    /// Lowercase hex SHA-256: the chain value after the last whole block.
    pub chain: String,
    /// Lowercase hex SHA-256: the digest of every byte below `end_byte`.
    pub sha256: String,
}

impl PrefixDigest {
    /// Whether this build could have written it: the block it chains over,
    /// and two digests of 64 LOWERCASE hex digits. Anything else (a corrupted
    /// row, or a block size a later release chose) proves nothing and reads
    /// as unknown.
    pub fn is_plausible(&self) -> bool {
        let hex64 = |text: &str| {
            text.len() == 64
                && text
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        };
        self.block == crate::checksum::PREFIX_BLOCK && hex64(&self.chain) && hex64(&self.sha256)
    }
}

/// A marker's stored prefix digest, or `None` - "unknown" - when it is not one
/// this build could have written ([`PrefixDigest::is_plausible`]) or is not a
/// prefix digest at all (#748). Unknown forgoes the copy proof: the copy is
/// read from byte 0.
fn plausible_prefix_digest<'de, D>(deserializer: D) -> Result<Option<PrefixDigest>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Stored {
        Digest(PrefixDigest),
        Other(serde::de::IgnoredAny),
    }
    Ok(match Option::<Stored>::deserialize(deserializer)? {
        Some(Stored::Digest(digest)) => Some(digest).filter(PrefixDigest::is_plausible),
        Some(Stored::Other(_)) | None => None,
    })
}

/// A marker's stored fingerprint, or `None` - "unknown" - when it is not one
/// a writer could have produced ([`ContentFingerprint::is_plausible`]) or is
/// not a fingerprint at all (review of #632). Unknown only forgoes a check;
/// a wrong value would invent a replacement (a forced re-read) or, for a
/// length over a page, a large read. The restart seed's parser in the state
/// store already answered this way; markers decoded whole (recovery's
/// commits and rewinds) did not.
fn plausible_fingerprint<'de, D>(deserializer: D) -> Result<Option<ContentFingerprint>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Stored {
        Fingerprint(ContentFingerprint),
        Other(serde::de::IgnoredAny),
    }
    Ok(match Option::<Stored>::deserialize(deserializer)? {
        Some(Stored::Fingerprint(fingerprint)) => Some(fingerprint).filter(|f| f.is_plausible()),
        Some(Stored::Other(_)) | None => None,
    })
}

/// Whether `text` is a timestamp a writer of a marker's `ctime` produces: an
/// RFC 3339 date-time (#619). Anything else was corrupted in storage, and a
/// ctime is then unknown, which the delete treats as a row from before the
/// field - never as a value to compare a file against.
pub fn plausible_timestamp(text: &str) -> bool {
    chrono::DateTime::parse_from_rfc3339(text).is_ok()
}

/// A marker's stored ctime or birth time, or `None` when it is absent, not a
/// string, or not a [`plausible_timestamp`] (#619), as for the fingerprints
/// above.
fn plausible_ctime<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Stored {
        Text(String),
        Other(serde::de::IgnoredAny),
    }
    Ok(match Option::<Stored>::deserialize(deserializer)? {
        Some(Stored::Text(text)) => Some(text).filter(|t| plausible_timestamp(t)),
        Some(Stored::Other(_)) | None => None,
    })
}

/// A marker's stored topic id, or `None` when it is absent, not a string, or
/// empty: an id no writer produces reads as "unknown", never as an id that
/// could match another row's.
fn plausible_topic_id<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Stored {
        Text(String),
        Other(serde::de::IgnoredAny),
    }
    Ok(match Option::<Stored>::deserialize(deserializer)? {
        Some(Stored::Text(text)) => Some(text).filter(|t| !t.is_empty()),
        Some(Stored::Other(_)) | None => None,
    })
}

impl ProgressMarker {
    /// The [`SourceType`] this marker belongs to.
    pub fn source_type(&self) -> SourceType {
        match self {
            ProgressMarker::Kafka { .. } => SourceType::Kafka,
            ProgressMarker::File { .. } => SourceType::File,
            ProgressMarker::SyslogSpool { .. } => SourceType::SyslogSpool,
        }
    }

    /// A short, stable, filesystem-safe token describing the position range.
    /// Used to build deterministic batch ids.
    pub fn range_token(&self) -> String {
        match self {
            ProgressMarker::Kafka {
                partition,
                start_offset,
                end_offset,
                ..
            } => format!("p{partition}-{start_offset}-{end_offset}"),
            ProgressMarker::File {
                start_byte,
                end_byte,
                ..
            } => format!("b{start_byte}-{end_byte}"),
            ProgressMarker::SyslogSpool {
                start_byte,
                end_byte,
                ..
            } => format!("b{start_byte}-{end_byte}"),
        }
    }

    /// The range a batch built from several reads holds (#622): the last
    /// read's marker `last` with the first read's start (`first`).
    ///
    /// The engine buffers reads of one unit into one window, and each read's
    /// end marker carries THAT read's start. A manifest or batch id built
    /// from the last read's end marker alone named only its range and hid the
    /// window's earlier bytes or offsets. This is for naming and describing
    /// the batch only: the commit marker stays `last`, because the file
    /// adapter settles a commit by the exact range of the read it issued.
    ///
    /// `last` is returned unchanged when `first` does not name the same unit
    /// (another variant, topic, partition, group, path, spool, or a known
    /// different inode) or starts above it: a window never spans either, and
    /// a range the markers do not prove must not be claimed.
    pub fn spanning(first: &Self, last: &Self) -> Self {
        // An unknown inode on either side proves no change of file, as in
        // the engine's window continuity check.
        let same_inode = |a: &Option<u64>, b: &Option<u64>| match (a, b) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        };
        // Two known ids that differ are two incarnations of the topic, whose
        // offsets are not one range; an unknown id proves no change.
        let same_topic_id = |a: &Option<String>, b: &Option<String>| match (a, b) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        };
        let mut span = last.clone();
        match (first, &mut span) {
            (
                ProgressMarker::Kafka {
                    topic: first_topic,
                    partition: first_partition,
                    consumer_group: first_group,
                    start_offset: first_start,
                    topic_id: first_topic_id,
                    ..
                },
                ProgressMarker::Kafka {
                    topic,
                    partition,
                    consumer_group,
                    start_offset,
                    topic_id,
                    ..
                },
            ) if first_topic == topic
                && first_partition == partition
                && first_group == consumer_group
                && same_topic_id(first_topic_id, topic_id)
                && first_start <= start_offset =>
            {
                *start_offset = *first_start;
            }
            (
                ProgressMarker::File {
                    path: first_path,
                    inode: first_inode,
                    start_byte: first_start,
                    ..
                },
                ProgressMarker::File {
                    path,
                    inode,
                    start_byte,
                    ..
                },
            ) if first_path == path
                && same_inode(first_inode, inode)
                && first_start <= start_byte =>
            {
                *start_byte = *first_start;
            }
            (
                ProgressMarker::SyslogSpool {
                    spool_id: first_spool,
                    path: first_path,
                    inode: first_inode,
                    start_byte: first_start,
                    ..
                },
                ProgressMarker::SyslogSpool {
                    spool_id,
                    path,
                    inode,
                    start_byte,
                    ..
                },
            ) if first_spool == spool_id
                && first_path == path
                && same_inode(first_inode, inode)
                && first_start <= start_byte =>
            {
                *start_byte = *first_start;
                span.widen_received_times(first);
            }
            _ => {}
        }
        span
    }

    /// Widen a spool marker's received-time range to cover `other`'s: the
    /// earlier `received_time_start` and the later `received_time_end`
    /// ([`crate::event_time::earliest`] and [`crate::event_time::latest`]).
    /// A window's range is the minimum and maximum of its reads' ranges,
    /// not its first read's start and last read's end, as for a batch's
    /// event time (#559): a collector can write lines out of time order.
    /// Does nothing unless both are spool markers of the same spool file.
    pub fn widen_received_times(&mut self, other: &Self) {
        if let (
            ProgressMarker::SyslogSpool {
                spool_id,
                path,
                received_time_start,
                received_time_end,
                ..
            },
            ProgressMarker::SyslogSpool {
                spool_id: other_spool,
                path: other_path,
                received_time_start: other_start,
                received_time_end: other_end,
                ..
            },
        ) = (self, other)
        {
            if spool_id == other_spool && path == other_path {
                *received_time_start =
                    crate::event_time::earliest(other_start.clone(), received_time_start.take());
                *received_time_end =
                    crate::event_time::latest(other_end.clone(), received_time_end.take());
            }
        }
    }

    /// This marker as a manifest carries it: without the fields #578, #620
    /// and #619 (`ctime`) added, and without `born`.
    ///
    /// A manifest is verified by decoding it and hashing the re-encoded
    /// struct, and serde drops fields a reader does not know. An older
    /// `verify-manifest` would re-encode a manifest carrying them without
    /// them, and report a good manifest as a checksum mismatch. The ledger
    /// row keeps the full marker; the manifest stays the format every
    /// released reader can verify.
    pub fn for_manifest(&self) -> Self {
        let mut marker = self.clone();
        match &mut marker {
            ProgressMarker::Kafka { topic_id, .. } => *topic_id = None,
            ProgressMarker::File {
                content_fingerprint,
                tail_fingerprint,
                ctime,
                prefix_digest,
                born,
                ..
            } => {
                *content_fingerprint = None;
                *tail_fingerprint = None;
                *ctime = None;
                *prefix_digest = None;
                *born = None;
            }
            ProgressMarker::SyslogSpool {
                file_size,
                content_fingerprint,
                born,
                ..
            } => {
                *file_size = None;
                *content_fingerprint = None;
                *born = None;
            }
        }
        marker
    }

    /// The content fingerprint a file or spool marker carries, if any.
    pub fn content_fingerprint(&self) -> Option<&ContentFingerprint> {
        match self {
            ProgressMarker::Kafka { .. } => None,
            ProgressMarker::File {
                content_fingerprint,
                ..
            }
            | ProgressMarker::SyslogSpool {
                content_fingerprint,
                ..
            } => content_fingerprint.as_ref(),
        }
    }

    /// The fingerprint of the bytes ending at `end_byte` a file marker
    /// carries, if any (#620).
    pub fn tail_fingerprint(&self) -> Option<&ContentFingerprint> {
        match self {
            ProgressMarker::File {
                tail_fingerprint, ..
            } => tail_fingerprint.as_ref(),
            ProgressMarker::Kafka { .. } | ProgressMarker::SyslogSpool { .. } => None,
        }
    }

    /// The digest of every byte below `end_byte` a file marker carries, if
    /// any (#748).
    pub fn prefix_digest(&self) -> Option<&PrefixDigest> {
        match self {
            ProgressMarker::File { prefix_digest, .. } => prefix_digest.as_ref(),
            ProgressMarker::Kafka { .. } | ProgressMarker::SyslogSpool { .. } => None,
        }
    }

    /// This marker with `digest` as a file marker's prefix digest (#748); any
    /// other marker unchanged.
    pub fn with_prefix_digest(mut self, digest: Option<PrefixDigest>) -> Self {
        if let ProgressMarker::File { prefix_digest, .. } = &mut self {
            *prefix_digest = digest;
        }
        self
    }

    /// When the file or spool of the marker was made, if its read recorded it.
    pub fn born(&self) -> Option<&str> {
        match self {
            ProgressMarker::File { born, .. } | ProgressMarker::SyslogSpool { born, .. } => {
                born.as_deref()
            }
            ProgressMarker::Kafka { .. } => None,
        }
    }

    /// This marker of a file or spool that was made at `at`; a Kafka marker
    /// unchanged.
    pub fn with_born(mut self, at: Option<String>) -> Self {
        if let ProgressMarker::File { born, .. } | ProgressMarker::SyslogSpool { born, .. } =
            &mut self
        {
            *born = at;
        }
        self
    }

    /// The ctime a file marker's read saw, if it recorded one (#619).
    pub fn ctime(&self) -> Option<&str> {
        match self {
            ProgressMarker::File { ctime, .. } => ctime.as_deref(),
            ProgressMarker::Kafka { .. } | ProgressMarker::SyslogSpool { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Markers exactly as the release before #578 wrote them into the ledger:
    /// serialized by that code (origin/main at 5408a45), not by this one.
    const OLD_FILE_ROW: &str = r#"{"source_type":"file","path":"/var/log/app.log","inode":877,"start_byte":0,"end_byte":100,"file_size":8192,"mtime":"2026-01-01T00:00:30Z"}"#;
    const OLD_SPOOL_ROW: &str = r#"{"source_type":"syslog_spool","spool_id":"spool.log","path":"/var/spool/rsyslog/spool.log","inode":4242,"start_byte":0,"end_byte":100,"received_time_start":null,"received_time_end":null}"#;

    /// #748: a file marker's prefix digest is kept in the ledger, read back
    /// as written, left out of the manifest, and read as unknown when it is
    /// not one this build writes. A row without it (every row before #748)
    /// reads as `None`, and is still written byte for byte as before (the
    /// test above).
    #[test]
    fn a_prefix_digest_is_ledger_only_and_unknown_unless_plausible() {
        let mut chain = crate::checksum::PrefixChain::new();
        chain.update(b"one\ntwo\n");
        let digest = chain.digest();
        assert!(digest.is_plausible(), "{digest:?}");
        let old: ProgressMarker = serde_json::from_str(OLD_FILE_ROW).unwrap();
        assert_eq!(old.prefix_digest(), None);
        let marker = old.clone().with_prefix_digest(Some(digest.clone()));
        let stored = serde_json::to_string(&marker).unwrap();
        assert!(stored.contains("\"prefix_digest\""), "{stored}");
        let back: ProgressMarker = serde_json::from_str(&stored).unwrap();
        assert_eq!(back.prefix_digest(), Some(&digest));
        assert_eq!(marker.for_manifest().prefix_digest(), None);
        assert_eq!(marker.for_manifest(), old.for_manifest());

        let with = |value: serde_json::Value| {
            let mut json: serde_json::Value = serde_json::from_str(&stored).unwrap();
            json["prefix_digest"] = value;
            serde_json::from_value::<ProgressMarker>(json)
                .unwrap()
                .prefix_digest()
                .cloned()
        };
        let mut other_block = digest.clone();
        other_block.block = 4096;
        let mut upper = digest.clone();
        upper.sha256 = upper.sha256.to_uppercase();
        let mut short = digest.clone();
        short.chain.truncate(63);
        for (what, value) in [
            ("another block", serde_json::to_value(&other_block).unwrap()),
            ("an uppercase digest", serde_json::to_value(&upper).unwrap()),
            ("a short chain value", serde_json::to_value(&short).unwrap()),
            ("not an object", serde_json::json!("abc")),
            ("null", serde_json::Value::Null),
        ] {
            assert_eq!(with(value), None, "{what}");
        }
    }

    /// #578: rows written before the fingerprint decode, with no fingerprint
    /// and (spool) no size - "unknown", which every reader judges as before.
    #[test]
    fn markers_written_before_the_fingerprint_still_decode_as_unknown() {
        let file: ProgressMarker = serde_json::from_str(OLD_FILE_ROW).unwrap();
        assert_eq!(
            file,
            ProgressMarker::File {
                path: "/var/log/app.log".into(),
                inode: Some(877),
                start_byte: 0,
                end_byte: 100,
                file_size: 8192,
                mtime: "2026-01-01T00:00:30Z".into(),
                content_fingerprint: None,
                tail_fingerprint: None,
                ctime: None,
                prefix_digest: None,
                born: None,
            }
        );
        let spool: ProgressMarker = serde_json::from_str(OLD_SPOOL_ROW).unwrap();
        assert_eq!(
            spool,
            ProgressMarker::SyslogSpool {
                spool_id: "spool.log".into(),
                path: "/var/spool/rsyslog/spool.log".into(),
                inode: Some(4242),
                start_byte: 0,
                end_byte: 100,
                received_time_start: None,
                received_time_end: None,
                file_size: None,
                content_fingerprint: None,
                born: None,
            }
        );
        // And a marker with nothing new to say is written exactly as before:
        // a manifest built from it hashes the same, and a ledger row is
        // indistinguishable from an old one.
        assert_eq!(serde_json::to_string(&file).unwrap(), OLD_FILE_ROW);
        assert_eq!(serde_json::to_string(&spool).unwrap(), OLD_SPOOL_ROW);
    }

    #[test]
    fn a_fingerprinted_marker_round_trips_and_a_manifest_does_not_carry_it() {
        let marker = ProgressMarker::SyslogSpool {
            spool_id: "s".into(),
            path: "/s".into(),
            inode: Some(1),
            start_byte: 0,
            end_byte: 4,
            received_time_start: None,
            received_time_end: None,
            file_size: Some(4),
            content_fingerprint: ContentFingerprint::of(b"abc\n"),
            born: None,
        };
        let json = serde_json::to_string(&marker).unwrap();
        assert!(json.contains("content_fingerprint") && json.contains("file_size"));
        assert_eq!(
            serde_json::from_str::<ProgressMarker>(&json).unwrap(),
            marker
        );
        let manifest = serde_json::to_string(&marker.for_manifest()).unwrap();
        assert!(
            !manifest.contains("content_fingerprint") && !manifest.contains("file_size"),
            "an older verify-manifest drops what it does not know and would fail the \
             self-hash: {manifest}"
        );
    }

    /// A file marker in the shape the code before #620 writes it: #578's
    /// first-page fingerprint and no tail. Captured from origin/main at
    /// 3564edc (`serde_json::to_string` of this marker there).
    const PRE_TAIL_FILE_ROW: &str = r#"{"source_type":"file","path":"/var/log/app.log","inode":877,"start_byte":0,"end_byte":100,"file_size":8192,"mtime":"2026-01-01T00:00:30Z","content_fingerprint":{"len":4,"sha256":"edeaaff3f1774ad2888673770c6d64097e391bc362d7d6fb34982ddf0efd18cb"}}"#;

    /// #620: a row from before the tail fingerprint decodes with none - which
    /// every reader judges as before - and re-encodes byte for byte; a marker
    /// with one round-trips, and a manifest never carries it.
    #[test]
    fn markers_written_before_the_tail_fingerprint_still_decode_as_unknown() {
        let old: ProgressMarker = serde_json::from_str(PRE_TAIL_FILE_ROW).unwrap();
        assert_eq!(old.tail_fingerprint(), None);
        assert_eq!(
            old.content_fingerprint(),
            ContentFingerprint::of(b"abc\n").as_ref()
        );
        assert_eq!(serde_json::to_string(&old).unwrap(), PRE_TAIL_FILE_ROW);

        let mut marker = old.clone();
        if let ProgressMarker::File {
            tail_fingerprint, ..
        } = &mut marker
        {
            *tail_fingerprint = ContentFingerprint::of_tail(b"the bytes before end_byte\n");
        }
        let json = serde_json::to_string(&marker).unwrap();
        assert!(json.contains("tail_fingerprint"), "{json}");
        assert_eq!(
            serde_json::from_str::<ProgressMarker>(&json).unwrap(),
            marker
        );
        let manifest = serde_json::to_string(&marker.for_manifest()).unwrap();
        assert!(
            !manifest.contains("tail_fingerprint") && !manifest.contains("content_fingerprint"),
            "an older verify-manifest drops what it does not know and would fail the \
             self-hash: {manifest}"
        );
    }

    /// Review of #632: a stored fingerprint no writer could produce is
    /// unknown, never a fingerprint. An uppercase digest matches no file (the
    /// comparison is of hex text), so it made unchanged content look
    /// rewritten and forced a re-read; a length over a page drove a read of
    /// up to `end_byte` bytes; a zero length hashes nothing. The ledger
    /// rows go through this decode in recovery, the seed's own parser
    /// already refused them.
    #[test]
    fn an_implausible_stored_fingerprint_decodes_as_unknown() {
        let good = ContentFingerprint::of(b"abc\n").unwrap();
        let empty_digest = crate::checksum::sha256_bytes(b"");
        for bad in [
            format!(r#"{{"len":0,"sha256":"{empty_digest}"}}"#),
            format!(r#"{{"len":4097,"sha256":"{}"}}"#, good.sha256),
            format!(
                r#"{{"len":18446744073709551615,"sha256":"{}"}}"#,
                good.sha256
            ),
            format!(
                r#"{{"len":4,"sha256":"{}"}}"#,
                good.sha256.to_ascii_uppercase()
            ),
            format!(r#"{{"len":4,"sha256":"{}"}}"#, &good.sha256[..63]),
            r#"{"len":4,"sha256":"not-a-digest"}"#.to_owned(),
            r#""a string""#.to_owned(),
        ] {
            let row = format!(
                r#"{{"source_type":"file","path":"/a","inode":1,"start_byte":0,"end_byte":4,"file_size":4,"mtime":"","content_fingerprint":{bad},"tail_fingerprint":{bad}}}"#
            );
            let marker: ProgressMarker = serde_json::from_str(&row)
                .unwrap_or_else(|e| panic!("a bad fingerprint failed the whole row: {e}: {row}"));
            assert_eq!(marker.content_fingerprint(), None, "{bad}");
            assert_eq!(marker.tail_fingerprint(), None, "{bad}");
            let spool = format!(
                r#"{{"source_type":"syslog_spool","spool_id":"s","path":"/s","inode":1,"start_byte":0,"end_byte":4,"received_time_start":null,"received_time_end":null,"content_fingerprint":{bad}}}"#
            );
            let spool: ProgressMarker = serde_json::from_str(&spool).unwrap();
            assert_eq!(spool.content_fingerprint(), None, "{bad}");
        }
        let json = serde_json::to_string(&good).unwrap();
        let row = format!(
            r#"{{"source_type":"file","path":"/a","inode":1,"start_byte":0,"end_byte":4,"file_size":4,"mtime":"","content_fingerprint":{json},"tail_fingerprint":{json}}}"#
        );
        let marker: ProgressMarker = serde_json::from_str(&row).unwrap();
        assert_eq!(marker.content_fingerprint(), Some(&good));
        assert_eq!(marker.tail_fingerprint(), Some(&good));
    }

    /// A file marker as the code before #619's ctime writes it: a first page
    /// and a tail, no ctime. Captured from origin/main at 9f55a41
    /// (`serde_json::to_string` of this marker there).
    const PRE_CTIME_FILE_ROW: &str = r#"{"source_type":"file","path":"/var/log/app.log","inode":877,"start_byte":0,"end_byte":100,"file_size":100,"mtime":"2026-01-01T00:00:30.000000123+00:00","content_fingerprint":{"len":4,"sha256":"edeaaff3f1774ad2888673770c6d64097e391bc362d7d6fb34982ddf0efd18cb"},"tail_fingerprint":{"len":4,"sha256":"edeaaff3f1774ad2888673770c6d64097e391bc362d7d6fb34982ddf0efd18cb"}}"#;

    /// #619 (C5): the ctime a file marker records is a ledger-only field,
    /// like #578's and #620's fingerprints. A row from before it decodes
    /// with none and re-encodes byte for byte; a marker with one round-trips;
    /// a manifest never carries it (an older verify-manifest would drop it
    /// and fail the self-hash); and a stored value no writer produces reads
    /// as absent, never as a ctime to compare.
    #[test]
    fn the_ctime_is_ledger_only_optional_and_read_as_absent_when_implausible() {
        let old: ProgressMarker = serde_json::from_str(PRE_CTIME_FILE_ROW).unwrap();
        assert_eq!(old.ctime(), None);
        assert_eq!(serde_json::to_string(&old).unwrap(), PRE_CTIME_FILE_ROW);

        let mut marker = old.clone();
        if let ProgressMarker::File { ctime, .. } = &mut marker {
            *ctime = Some("2026-01-01T00:00:31.000000456+00:00".into());
        }
        let json = serde_json::to_string(&marker).unwrap();
        assert!(
            json.ends_with(r#","ctime":"2026-01-01T00:00:31.000000456+00:00"}"#),
            "{json}"
        );
        assert_eq!(
            serde_json::from_str::<ProgressMarker>(&json).unwrap(),
            marker
        );
        let manifest = marker.for_manifest();
        assert_eq!(manifest.ctime(), None);
        assert!(
            !serde_json::to_string(&manifest).unwrap().contains("ctime"),
            "an older verify-manifest drops what it does not know and would fail the \
             self-hash"
        );

        for bad in [
            r#""""#,
            r#""yesterday""#,
            r#""2026-01-01 00:00:31""#,
            r#"1700000000"#,
            r#"{"secs":1}"#,
            r#"null"#,
        ] {
            let open = &PRE_CTIME_FILE_ROW[..PRE_CTIME_FILE_ROW.len() - 1];
            let row = format!(r#"{open},"ctime":{bad}}}"#);
            let marker: ProgressMarker = serde_json::from_str(&row)
                .unwrap_or_else(|e| panic!("a bad ctime failed the whole row: {e}: {row}"));
            assert_eq!(marker.ctime(), None, "{bad}");
        }
    }

    /// The birth time of the file, as the ctime above, and of a spool too: a row
    /// without it is read and written as before, byte for byte.
    #[test]
    fn the_birth_time_is_ledger_only_optional_and_read_as_absent_when_implausible() {
        const BORN: &str = "2026-01-01T00:00:29.000000456+00:00";
        let spool = serde_json::to_string(&spool(Some(877), 0, 100, Some("start"))).unwrap();
        for before in [PRE_CTIME_FILE_ROW, spool.as_str()] {
            let old: ProgressMarker = serde_json::from_str(before).unwrap();
            assert_eq!(old.born(), None);
            assert_eq!(serde_json::to_string(&old).unwrap(), before);

            let marker = old.clone().with_born(Some(BORN.into()));
            assert_eq!(marker.born(), Some(BORN));
            let json = serde_json::to_string(&marker).unwrap();
            let open = &before[..before.len() - 1];
            assert_eq!(json, format!(r#"{open},"born":"{BORN}"}}"#));
            let read: ProgressMarker = serde_json::from_str(&json).unwrap();
            assert_eq!(read, marker);
            assert_eq!(marker.for_manifest(), old.for_manifest());
            assert_eq!(marker.with_born(None), old);

            for bad in [
                r#""""#,
                r#""yesterday""#,
                r#"1700000000"#,
                r#"{"secs":1}"#,
                r#"null"#,
            ] {
                let row = format!(r#"{open},"born":{bad}}}"#);
                let marker: ProgressMarker = serde_json::from_str(&row)
                    .unwrap_or_else(|e| panic!("a bad birth time failed the row: {e}: {row}"));
                assert_eq!(marker, old, "{bad}");
            }
        }
        // A partition has none, and gets none.
        let partition = kafka("t", 2, 100, 249).with_born(Some(BORN.into()));
        assert_eq!(partition, kafka("t", 2, 100, 249));
        assert_eq!(partition.born(), None);
    }

    /// A tail fingerprint covers the LAST page of what it is given, and
    /// matches only those exact bytes: a shorter or a longer read does not.
    #[test]
    fn a_tail_fingerprint_covers_the_last_page_and_matches_only_those_bytes() {
        assert_eq!(ContentFingerprint::of_tail(b""), None);
        let mut bytes = vec![b'a'; 3000];
        bytes.extend(vec![b'b'; 3000]);
        let tail = ContentFingerprint::of_tail(&bytes).unwrap();
        let last_page = &bytes[bytes.len() - ContentFingerprint::MAX_LEN..];
        assert_eq!(Some(&tail), ContentFingerprint::of(last_page).as_ref());
        assert!(tail.matches_bytes(last_page));
        assert!(!tail.matches_bytes(&last_page[1..]), "one byte short");
        assert!(!tail.matches_bytes(&bytes), "more than it covers");
        let mut rewritten = last_page.to_vec();
        rewritten[0] = b'X';
        assert!(!tail.matches_bytes(&rewritten), "same length, other bytes");
        let small = ContentFingerprint::of_tail(b"one line\n").unwrap();
        assert_eq!(small.len, 9);
        assert!(small.matches_bytes(b"one line\n"));
    }

    fn file(path: &str, inode: Option<u64>, start: u64, end: u64) -> ProgressMarker {
        ProgressMarker::File {
            path: path.into(),
            inode,
            start_byte: start,
            end_byte: end,
            file_size: end,
            mtime: "m".into(),
            content_fingerprint: ContentFingerprint::of(b"head"),
            // The page below `end` (#620), distinct per end, so a span that
            // kept any read's tail but the last one's would not compare equal.
            tail_fingerprint: (end > 0)
                .then(|| ContentFingerprint::of_tail(format!("below {end}").as_bytes()))
                .flatten(),
            ctime: None,
            prefix_digest: None,
            born: None,
        }
    }

    fn kafka(topic: &str, partition: i32, start: i64, end: i64) -> ProgressMarker {
        ProgressMarker::Kafka {
            topic: topic.into(),
            partition,
            start_offset: start,
            end_offset: end,
            consumer_group: "g".into(),
            topic_id: None,
        }
    }

    fn spool(inode: Option<u64>, start: u64, end: u64, received: Option<&str>) -> ProgressMarker {
        ProgressMarker::SyslogSpool {
            spool_id: "s".into(),
            path: "/s".into(),
            inode,
            start_byte: start,
            end_byte: end,
            received_time_start: received.map(str::to_owned),
            received_time_end: Some("end".into()),
            file_size: Some(end),
            content_fingerprint: None,
            born: None,
        }
    }

    /// #622: a window's range is its first read's start to its last read's
    /// end, everything else (identity, size, end) taken from the last read.
    #[test]
    fn a_span_takes_the_first_reads_start_and_the_last_reads_everything_else() {
        let span =
            ProgressMarker::spanning(&file("/a", Some(7), 0, 0), &file("/a", Some(7), 12, 30));
        assert_eq!(span, file("/a", Some(7), 0, 30));
        assert_eq!(span.range_token(), "b0-30");

        let span = ProgressMarker::spanning(&kafka("t", 2, 100, 100), &kafka("t", 2, 200, 249));
        assert_eq!(span, kafka("t", 2, 100, 249));
        assert_eq!(span.range_token(), "p2-100-249");

        let span = ProgressMarker::spanning(
            &spool(Some(4), 10, 10, Some("first")),
            &spool(Some(4), 40, 90, Some("last")),
        );
        assert_eq!(span, spool(Some(4), 10, 90, Some("first")));

        // An unknown inode on one side proves no change of file.
        let span = ProgressMarker::spanning(&file("/a", None, 0, 0), &file("/a", Some(7), 12, 30));
        assert_eq!(span, file("/a", Some(7), 0, 30));

        // A single read: the span is the read itself.
        let one = file("/a", Some(7), 12, 30);
        assert_eq!(
            ProgressMarker::spanning(&file("/a", Some(7), 12, 12), &one),
            one
        );
    }

    /// A spool window's received-time range is the earliest and latest of its
    /// reads' ranges, compared as instants: a collector can write a line
    /// whose time is earlier than one before it. A read that found no time
    /// takes nothing away from one that did, and another spool lends none.
    #[test]
    fn a_spool_span_received_range_is_the_earliest_and_latest_of_its_reads() {
        let timed = |start: u64, end: u64, lo: Option<&str>, hi: Option<&str>| {
            let mut m = spool(Some(4), start, end, lo);
            if let ProgressMarker::SyslogSpool {
                received_time_end, ..
            } = &mut m
            {
                *received_time_end = hi.map(str::to_owned);
            }
            m
        };
        let received = |m: &ProgressMarker| match m {
            ProgressMarker::SyslogSpool {
                received_time_start,
                received_time_end,
                ..
            } => (received_time_start.clone(), received_time_end.clone()),
            _ => unreachable!(),
        };
        let first = timed(
            0,
            40,
            Some("2026-11-14T11:00:00+01:00"),
            Some("2026-11-14T10:30:00Z"),
        );
        let last = timed(
            40,
            90,
            Some("2026-11-14T10:05:00Z"),
            Some("2026-11-14T10:20:00Z"),
        );
        let span = ProgressMarker::spanning(&first, &last);
        assert_eq!(span.range_token(), "b0-90");
        assert_eq!(
            received(&span),
            (
                // 11:00+01:00 is 10:00Z, earlier than the last read's 10:05Z.
                Some("2026-11-14T11:00:00+01:00".into()),
                Some("2026-11-14T10:30:00Z".into())
            )
        );

        let untimed = timed(40, 90, None, None);
        assert_eq!(
            received(&ProgressMarker::spanning(&first, &untimed)),
            received(&first)
        );

        let mut other = last.clone();
        if let ProgressMarker::SyslogSpool { path, .. } = &mut other {
            *path = "/other".into();
        }
        let mut widened = other.clone();
        widened.widen_received_times(&first);
        assert_eq!(widened, other, "another spool's times were lent");
    }

    /// A Kafka row as every release before the topic id writes it: the v0.3
    /// fixture, captured from that release.
    const PRE_TOPIC_ID_KAFKA_ROW: &str = include_str!("../tests/fixtures/markers/kafka-0.3.json");

    /// A Kafka row from before the topic id decodes with none and re-encodes
    /// byte for byte; a marker with one round-trips, an older reader (which
    /// ignores the key) sees the same marker, and a manifest never carries it.
    #[test]
    fn markers_written_before_the_topic_id_decode_as_unknown_and_a_manifest_carries_none() {
        let old: ProgressMarker = serde_json::from_str(PRE_TOPIC_ID_KAFKA_ROW).unwrap();
        assert!(matches!(
            &old,
            ProgressMarker::Kafka {
                topic_id: None,
                partition: 3,
                ..
            }
        ));
        assert_eq!(
            serde_json::to_string(&old).unwrap(),
            PRE_TOPIC_ID_KAFKA_ROW.trim()
        );

        let mut marker = old.clone();
        if let ProgressMarker::Kafka { topic_id, .. } = &mut marker {
            *topic_id = Some("Zk3pXK7bTfyqY0v9mQw1ZA".into());
        }
        let json = serde_json::to_string(&marker).unwrap();
        assert!(
            json.contains(r#""topic_id":"Zk3pXK7bTfyqY0v9mQw1ZA""#),
            "{json}"
        );
        assert_eq!(
            serde_json::from_str::<ProgressMarker>(&json).unwrap(),
            marker
        );
        // What the code before the field does with it: serde ignores the
        // unknown key, so the marker it reads is the old one.
        let mut as_older: serde_json::Value = serde_json::from_str(&json).unwrap();
        as_older.as_object_mut().unwrap().remove("topic_id");
        assert_eq!(
            as_older,
            serde_json::from_str::<serde_json::Value>(PRE_TOPIC_ID_KAFKA_ROW).unwrap()
        );

        let manifest = serde_json::to_string(&marker.for_manifest()).unwrap();
        assert_eq!(
            manifest,
            PRE_TOPIC_ID_KAFKA_ROW.trim(),
            "an older verify-manifest drops what it does not know and would fail the \
             self-hash: {manifest}"
        );
    }

    /// A stored topic id that no writer produces (empty, not a string) reads
    /// as unknown, never as an id another row could match.
    #[test]
    fn an_empty_or_malformed_stored_topic_id_reads_as_unknown() {
        for stored in [r#""""#, "null", "7", r#"["x"]"#] {
            let json = PRE_TOPIC_ID_KAFKA_ROW.replace(
                r#""consumer_group":"vtop-archive""#,
                &format!(r#""consumer_group":"vtop-archive","topic_id":{stored}"#),
            );
            let marker: ProgressMarker = serde_json::from_str(&json).unwrap();
            assert!(
                matches!(marker, ProgressMarker::Kafka { topic_id: None, .. }),
                "{stored}"
            );
        }
    }

    /// Two ranges of one topic name read under different ids are two logs
    /// whose offsets are unrelated: no span is claimed across them. An unknown
    /// id on either side proves no change.
    #[test]
    fn a_span_never_joins_two_incarnations_of_a_topic() {
        let with_id = |start: i64, end: i64, id: Option<&str>| {
            let mut m = kafka("t", 0, start, end);
            if let ProgressMarker::Kafka { topic_id, .. } = &mut m {
                *topic_id = id.map(str::to_owned);
            }
            m
        };
        let first = with_id(0, 0, Some("old"));
        let last = with_id(5, 9, Some("new"));
        assert_eq!(ProgressMarker::spanning(&first, &last), last);
        assert_eq!(
            ProgressMarker::spanning(&with_id(0, 0, Some("a")), &with_id(5, 9, Some("a"))),
            with_id(0, 9, Some("a"))
        );
        assert_eq!(
            ProgressMarker::spanning(&with_id(0, 0, None), &with_id(5, 9, Some("a"))),
            with_id(0, 9, Some("a"))
        );
    }

    /// #620 with #622: a span ends where the LAST read ended, so its tail
    /// fingerprint - the page below `end_byte` - must be the last read's, never
    /// the first's (that would name bytes below the first read's end, at the
    /// span's end). A last read with no tail gives a span with none. And the
    /// manifest's copy of a span carries no tail, as for any marker.
    #[test]
    fn a_span_carries_the_last_reads_tail_and_a_manifest_carries_none() {
        let first = file("/a", Some(7), 0, 12);
        let last = file("/a", Some(7), 12, 30);
        let span = ProgressMarker::spanning(&first, &last);
        assert_eq!(span.range_token(), "b0-30");
        assert_eq!(span.tail_fingerprint(), last.tail_fingerprint());
        assert_ne!(span.tail_fingerprint(), first.tail_fingerprint());
        assert!(span.tail_fingerprint().is_some());

        let mut untailed = last.clone();
        if let ProgressMarker::File {
            tail_fingerprint, ..
        } = &mut untailed
        {
            *tail_fingerprint = None;
        }
        assert_eq!(
            ProgressMarker::spanning(&first, &untailed).tail_fingerprint(),
            None,
            "the first read's tail must not stand in for a last read that has none"
        );

        let manifest = span.for_manifest();
        assert_eq!(manifest.tail_fingerprint(), None);
        assert_eq!(manifest.content_fingerprint(), None);
        assert_eq!(manifest.range_token(), "b0-30");
        let json = serde_json::to_string(&manifest).unwrap();
        assert!(!json.contains("tail_fingerprint"), "{json}");
    }

    /// A span is never claimed across two units, or backwards: the last
    /// read's own range is all the markers prove.
    #[test]
    fn a_span_across_units_or_backwards_is_only_the_last_read() {
        let last = file("/a", Some(7), 12, 30);
        for first in [
            file("/b", Some(7), 0, 0),
            file("/a", Some(8), 0, 0),
            file("/a", Some(7), 20, 20),
            kafka("t", 0, 0, 0),
        ] {
            assert_eq!(ProgressMarker::spanning(&first, &last), last, "{first:?}");
        }
        let last = kafka("t", 2, 200, 249);
        for first in [
            kafka("u", 2, 0, 0),
            kafka("t", 3, 0, 0),
            kafka("t", 2, 201, 201),
        ] {
            assert_eq!(ProgressMarker::spanning(&first, &last), last, "{first:?}");
        }
        let last = spool(Some(4), 40, 90, Some("last"));
        assert_eq!(
            ProgressMarker::spanning(&spool(Some(5), 0, 0, None), &last),
            last
        );
    }

    #[test]
    fn a_fingerprint_covers_at_most_one_page_and_an_empty_file_has_none() {
        assert_eq!(ContentFingerprint::of(b""), None);
        let big = vec![7u8; 10_000];
        let fp = ContentFingerprint::of(&big).unwrap();
        assert_eq!(fp.len, ContentFingerprint::MAX_LEN as u64);
        assert_eq!(
            Some(fp),
            ContentFingerprint::of(&big[..ContentFingerprint::MAX_LEN])
        );
    }

    /// A file under one page fingerprints all of itself, so the fingerprint
    /// changes as it grows. A shorter fingerprint is still checked against
    /// the grown file's first bytes; two of different lengths cannot be
    /// compared with each other, and say so rather than guessing.
    #[test]
    fn a_growing_small_file_still_matches_its_earlier_fingerprint() {
        let early = ContentFingerprint::of(b"line one\n").unwrap();
        let grown = b"line one\nline two\n";
        assert!(early.matches_head(grown));
        assert!(!early.matches_head(b"line ONE\nline two\n"), "rewritten");
        assert!(!early.matches_head(b"line"), "now shorter than it was");
        let later = ContentFingerprint::of(grown).unwrap();
        assert_eq!(early.same_content(&later), None);
        assert_eq!(later.same_content(&later.clone()), Some(true));
        let other = ContentFingerprint::of(b"other on\nline two\n").unwrap();
        assert_eq!(later.same_content(&other), Some(false));
    }
}

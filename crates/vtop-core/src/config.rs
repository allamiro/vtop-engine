//! Configuration model, parsed from `config.yaml` / `streams.yaml`.
//!
//! Secrets (access keys, passwords) are NOT part of this model; they come from
//! environment variables or mounted secrets and are never serialized.

use crate::errors::VtopError;
use crate::manifest::{
    KeySourceKind, KeyringKey, ManifestKeyring, ManifestMacKey, ManifestWriteVersion,
};
use crate::partitioning::sanitize_bucket;
use crate::secret_file::{SecretFile, SecretFileKind, SecretPolicy};
use crate::types::{ChecksumAlgorithm, CompressionType, SourceType, TelemetryFormat};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VtopConfig {
    /// Dotted paths of the keys the YAML document set (#670), filled in by
    /// [`VtopConfig::from_path`] / [`VtopConfig::from_yaml_str`]; empty for a
    /// config built any other way, which then explains every setting as a
    /// built-in default. Only `vtopctl validate --print-effective` reads it,
    /// to say where a value came from. Never serialized, and holds key names
    /// only, never values.
    #[serde(skip)]
    pub configured_fields: std::collections::BTreeSet<String>,
    /// The version of this file's layout (#743): absent means
    /// [`crate::config_strict::CONFIG_VERSION`], the version this build
    /// reads. A newer one is refused at load, naming both, before any other
    /// key is read; an engine that predates the key ignores it, which is
    /// harmless while the version is 1. See [`crate::config_strict`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_version: Option<u32>,
    pub engine: EngineConfig,
    pub batching: BatchingConfig,
    pub compression: CompressionConfig,
    #[serde(default)]
    pub checksum: ChecksumConfig,
    /// Name of the environment variable holding a 32-byte hex manifest MAC
    /// key. The secret itself is never part of this serializable config.
    /// Shorthand for a keyring of one key that writes no key id (#685);
    /// refused together with `manifest.mac`.
    #[serde(default)]
    pub manifest_mac_key_env: Option<String>,
    /// How manifests are written (#671 release B). Absent means every
    /// default. An engine before release B ignores the whole section (this
    /// struct has no `deny_unknown_fields`) and keeps writing `0.3`, which
    /// is the safe direction.
    #[serde(default)]
    pub manifest: ManifestConfig,
    pub sources: SourcesConfig,
    pub upload: UploadConfig,
    #[serde(default)]
    pub partitioning: PartitioningConfig,
    /// How the engine treats files other local users can reach (#733).
    /// Absent means every default.
    #[serde(default)]
    pub security: SecurityConfig,
}

/// The `security:` section (#733). Unknown keys are refused: a misspelt
/// override must fail loudly, not leave the check on while the operator
/// believes it off, or the reverse. The cost is that a later release's new
/// key in this section is refused by this one, which its release note says.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecurityConfig {
    /// Start even when a manifest key file, the state-store secret file, the
    /// SQLite ledger or the audit file can be read by other local users. Each
    /// such file is announced (a WARN, a count on
    /// `vtop_secret_file_permission_overrides_total` and an audit record).
    /// Never accepts a file other users can write. Default false.
    #[serde(default)]
    pub allow_loose_secret_permissions: bool,
}

/// The `manifest:` section (#671 release B).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ManifestConfig {
    /// The manifest version new batches get: `"0.4"` (default from v0.12.0,
    /// #743), which adds `verification_plan`, or `"0.3"`. Anything else is
    /// refused at load, naming the accepted values. `0.4` is read by v0.8.0
    /// and later; v0.7.0 and earlier report it as tampered, so an archive one
    /// of those still reads sets `"0.3"`, which is deprecated: it is accepted
    /// through 1.x with a warning at startup and from `vtopctl validate`.
    #[serde(default)]
    pub write_version: ManifestWriteVersion,
    /// The manifest MAC keyring (#685): several keys by id, one of them
    /// signing. Needs `write_version` at `"0.4"` (the default), the only
    /// version that can record a key id. Absent means `manifest_mac_key_env`
    /// (one key, no id) or no key at all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mac: Option<ManifestMacConfig>,
    /// Write a verification receipt, `<batch_id>.receipt.json`, beside each
    /// manifest once its batch is VERIFIED (#671 release B): the class the
    /// ledger recorded and the method the backend ran, signed like a 0.4
    /// manifest. Off by default, because a consumer that lists the prefix
    /// sees the extra objects. A receipt that cannot be written never holds
    /// a batch back. Engines before this release ignore the key.
    #[serde(default)]
    pub verification_receipts: bool,
}

/// `manifest.mac` (#685). Unknown keys are refused, unlike the rest of the
/// engine config: a misspelt `retired` would otherwise leave a withdrawn key
/// authenticating, with no error. The cost is that a later release's new key
/// in this section is refused by this one, which the release note must say.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestMacConfig {
    /// The id of the key that signs new manifests. Every other key verifies
    /// only.
    pub active: String,
    /// Every key that verifies, the active one included.
    pub keys: Vec<ManifestKeyConfig>,
    /// Tombstoned ids: manifests naming one fail authentication, reported as
    /// a retired key. For a key that was withdrawn or compromised; a key
    /// rotated out in the normal way stays in `keys`, verify-only. No key
    /// material is configured for a tombstone.
    #[serde(default)]
    pub retired: Vec<String>,
}

/// One entry of `manifest.mac.keys`: an id and where the 64-hex-character
/// key is read from, `env` or `file` (exactly one).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestKeyConfig {
    /// 1 to 64 characters from `[A-Za-z0-9._-]`; `none` and `other` are
    /// reserved metric labels.
    pub id: String,
    /// Name of the environment variable holding the key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env: Option<String>,
    /// Path of a file holding the key, such as a mounted secret. Refused when
    /// other local users can write it, or read it (see
    /// [`crate::secret_file`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// This key verifies manifests that name no key id: every manifest
    /// written before key ids, and any written with `manifest_mac_key_env`.
    /// At most one key.
    #[serde(default)]
    pub legacy: bool,
}

impl ManifestMacConfig {
    /// The keyring with placeholder key material: its shape without reading
    /// a variable or a file. The cross-entry rules (unique ids, one legacy
    /// key, an active key that exists) live in one place, the keyring, and
    /// are checked through this at load; `validate --print-effective`
    /// describes the keyring through it.
    fn unresolved_keyring(&self) -> Result<ManifestKeyring, VtopError> {
        let placeholder = ManifestMacKey::from_hex(&"00".repeat(32))?;
        let keys = self
            .keys
            .iter()
            .map(|k| {
                Ok(KeyringKey {
                    id: k.id.clone(),
                    key: placeholder.clone(),
                    source: k.source()?.0,
                    legacy: k.legacy,
                })
            })
            .collect::<Result<Vec<_>, VtopError>>()?;
        ManifestKeyring::new(&self.active, keys, self.retired.clone())
    }

    /// The keyring by id and source kind (`env` or `file`), as
    /// `validate --print-effective` prints it: never a value, and not the
    /// variable's name or the file's path either.
    pub fn describe(&self) -> String {
        match self.unresolved_keyring() {
            Ok(keyring) => keyring.describe_config(),
            Err(e) => format!("invalid ({e})"),
        }
    }
}

/// The longest key file read: a key is 64 hex characters, so anything near
/// this is not a key, and a path such as `/dev/zero` must not hang startup.
const MAX_KEY_FILE_BYTES: u64 = 4096;

impl ManifestKeyConfig {
    fn secret_file(&self, path: &str) -> SecretFile {
        SecretFile::new(
            SecretFileKind::ManifestKey,
            format!("manifest key {:?}", self.id),
            path,
        )
    }

    fn source(&self) -> Result<(KeySourceKind, &str), VtopError> {
        let id = &self.id;
        match (self.env.as_deref(), self.file.as_deref()) {
            (Some(env), None) if !env.trim().is_empty() => Ok((KeySourceKind::Env, env.trim())),
            (None, Some(file)) if !file.trim().is_empty() => Ok((KeySourceKind::File, file.trim())),
            (Some(_), Some(_)) => Err(VtopError::Config(format!(
                "manifest.mac.keys: key {id:?} sets both env and file; set exactly one"
            ))),
            (None, None) => Err(VtopError::Config(format!(
                "manifest.mac.keys: key {id:?} needs env (a variable name) or file (a path)"
            ))),
            _ => Err(VtopError::Config(format!(
                "manifest.mac.keys: key {id:?} names an empty env or file"
            ))),
        }
    }

    /// Read and decode the key. Errors name the id and the variable or file,
    /// never the value. A key file other users can reach is refused before
    /// it is opened (#733).
    fn resolve(&self, policy: &SecretPolicy) -> Result<ManifestMacKey, VtopError> {
        use std::io::Read;
        let id = &self.id;
        let value = match self.source()? {
            (KeySourceKind::Env, name) => std::env::var(name).map_err(|_| {
                VtopError::Config(format!(
                    "manifest key {id:?}: environment variable {name} is missing or not valid \
                     Unicode"
                ))
            })?,
            (KeySourceKind::File, path) => {
                crate::secret_file::enforce(&self.secret_file(path), policy)
                    .map_err(|refused| VtopError::Config(refused.to_string()))?;
                let mut text = String::new();
                std::fs::File::open(path)
                    .and_then(|f| f.take(MAX_KEY_FILE_BYTES).read_to_string(&mut text))
                    .map_err(|e| {
                        VtopError::Config(format!("manifest key {id:?}: reading {path}: {e}"))
                    })?;
                text
            }
        };
        ManifestMacKey::from_hex(value.trim()).map_err(|_| {
            VtopError::Config(format!(
                "manifest key {id:?}: the value must be exactly 32 bytes (64 hex characters)"
            ))
        })
    }
}

/// Object integrity checksum configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChecksumConfig {
    #[serde(default = "default_checksum")]
    pub algorithm: ChecksumAlgorithm,
}

impl Default for ChecksumConfig {
    fn default() -> Self {
        Self {
            algorithm: default_checksum(),
        }
    }
}

fn default_checksum() -> ChecksumAlgorithm {
    ChecksumAlgorithm::Sha256
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineConfig {
    pub name: String,
    #[serde(default = "default_tenant")]
    pub tenant: String,
    /// SQLite may be configured inline. PostgreSQL connection URLs may contain
    /// credentials and therefore must be resolved from an environment variable
    /// or mounted secret file instead of living in serializable config.
    pub state_store: StateStoreConfig,
    pub work_dir: String,
    /// Remove crash-left staging objects older than this many seconds.
    /// Successfully processed batches remove their staging files immediately.
    #[serde(default = "default_work_retention_seconds")]
    pub work_retention_seconds: u64,
    /// Hard ceiling for recognized VTOP staging artifacts left in `work_dir`.
    /// Startup removes the oldest artifacts until the directory is below it.
    #[serde(default = "default_work_max_bytes")]
    pub work_max_bytes: u64,
    #[serde(default = "default_log_level")]
    pub log_level: String,
    /// Prune SOURCE_COMMITTED ledger rows older than this many days (#128).
    /// `None` (default) disables pruning. The row carrying the highest
    /// committed end_byte per source path is always retained, so recovery
    /// cursor seeding is byte-for-byte unchanged by pruning.
    #[serde(default)]
    pub ledger_retention_days: Option<u32>,
    /// Maximum rows deleted per prune pass. Pruning runs only on idle
    /// cycles and in bounded batches so it never blocks the hot path.
    #[serde(default = "default_ledger_prune_batch")]
    pub ledger_prune_batch: u32,
    /// Wall-clock limit for one state-store request (#556). A store that
    /// accepts a connection and never answers (a Postgres primary that was
    /// blackholed during a failover, say) otherwise blocks the whole engine
    /// with the process alive and no error until the kernel gives up on the
    /// socket, many minutes later. Single-row operations get this limit;
    /// whole-ledger scans (startup recovery, pruning) get ten times it.
    #[serde(default = "default_state_store_timeout_seconds")]
    pub state_store_timeout_seconds: u64,
    /// Where prune digests are written and read (#560). Unset, they go
    /// beside a SQLite database file - on the database's own volume, so
    /// wherever the ledger survives its digests do too - and otherwise under
    /// `work_dir`, which is scratch: name a durable directory here (or pass
    /// `--digest-dir`) for PostgreSQL.
    #[serde(default)]
    pub ledger_digest_dir: Option<String>,
}

fn default_state_store_timeout_seconds() -> u64 {
    30
}

fn default_ledger_prune_batch() -> u32 {
    500
}

/// Serializable reference to the engine's state-store connection.
///
/// Supported YAML forms:
///
/// ```yaml
/// state_store: "sqlite:///data/state/vtop-state.db"
/// state_store: { env: VTOP_STATE_STORE }
/// state_store: { file: /run/secrets/vtop-state-store }
/// ```
///
/// An inline PostgreSQL URL is rejected by [`VtopConfig::validate`]. Custom
/// `Debug` and `Serialize` implementations additionally redact one if an
/// unvalidated value is constructed programmatically.
#[derive(Clone, Deserialize)]
#[serde(untagged)]
pub enum StateStoreConfig {
    Inline(String),
    Env(StateStoreEnvRef),
    File(StateStoreFileRef),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateStoreEnvRef {
    pub env: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateStoreFileRef {
    pub file: String,
}

/// A resolved state-store connection string. It is deliberately neither
/// serializable nor printable: callers must opt in to borrowing the secret for
/// the narrow connection/lock operations that need it.
#[derive(Clone)]
pub struct ResolvedStateStore(String);

impl ResolvedStateStore {
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    pub fn is_postgres(&self) -> bool {
        is_postgres_url(&self.0)
    }
}

impl fmt::Debug for ResolvedStateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ResolvedStateStore([REDACTED])")
    }
}

impl StateStoreConfig {
    /// The connection string. A `file:` reference other users can reach is
    /// refused before it is read (#733); [`VtopConfig::resolve_state_store`]
    /// passes the config's policy.
    pub fn resolve(&self, policy: &SecretPolicy) -> Result<ResolvedStateStore, VtopError> {
        let value = match self {
            Self::Inline(value) => value.clone(),
            Self::Env(reference) => std::env::var(reference.env.trim()).map_err(|_| {
                VtopError::Config(format!(
                    "state-store environment variable {} is missing or not valid Unicode",
                    reference.env.trim()
                ))
            })?,
            Self::File(reference) => {
                crate::secret_file::enforce(
                    &SecretFile::new(
                        SecretFileKind::StateStoreSecret,
                        "the state-store secret file",
                        reference.file.trim(),
                    ),
                    policy,
                )
                .map_err(|refused| VtopError::Config(refused.to_string()))?;
                std::fs::read_to_string(reference.file.trim()).map_err(|e| {
                    VtopError::Config(format!(
                        "reading state-store secret file {}: {e}",
                        reference.file.trim()
                    ))
                })?
            }
        };
        let value = value.trim();
        if value.is_empty() {
            return Err(VtopError::Config(
                "resolved state-store connection must not be empty".into(),
            ));
        }
        Ok(ResolvedStateStore(value.to_owned()))
    }

    fn validate(&self) -> Result<(), VtopError> {
        match self {
            Self::Inline(value) if value.trim().is_empty() => Err(VtopError::Config(
                "engine.state_store must not be empty".into(),
            )),
            Self::Inline(value) if is_postgres_url(value) => Err(VtopError::Config(
                "PostgreSQL engine.state_store URLs must be loaded from a secret reference: use state_store: { env: VTOP_STATE_STORE } or state_store: { file: /run/secrets/vtop-state-store }"
                    .into(),
            )),
            Self::Env(reference) if reference.env.trim().is_empty() => Err(VtopError::Config(
                "engine.state_store.env must name a non-empty environment variable".into(),
            )),
            Self::File(reference) if reference.file.trim().is_empty() => Err(VtopError::Config(
                "engine.state_store.file must name a non-empty secret file path".into(),
            )),
            _ => Ok(()),
        }
    }
}

impl From<String> for StateStoreConfig {
    fn from(value: String) -> Self {
        Self::Inline(value)
    }
}

impl From<&str> for StateStoreConfig {
    fn from(value: &str) -> Self {
        Self::Inline(value.to_owned())
    }
}

impl fmt::Debug for StateStoreConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inline(value) if is_postgres_url(value) => {
                f.write_str("Inline(\"postgres://[REDACTED]\")")
            }
            Self::Inline(value) => f.debug_tuple("Inline").field(value).finish(),
            Self::Env(reference) => f.debug_tuple("Env").field(reference).finish(),
            Self::File(reference) => f.debug_tuple("File").field(reference).finish(),
        }
    }
}

impl Serialize for StateStoreConfig {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Inline(value) if is_postgres_url(value) => {
                serializer.serialize_str("postgres://[REDACTED]")
            }
            Self::Inline(value) => serializer.serialize_str(value),
            Self::Env(reference) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("env", &reference.env)?;
                map.end()
            }
            Self::File(reference) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("file", &reference.file)?;
                map.end()
            }
        }
    }
}

/// The file SQLite opens for a state-store connection string, or `None` for
/// PostgreSQL and an in-memory database: the name the SQLite store hands
/// SQLite, read as SQLite reads it (#733). The store strips `sqlite://` or
/// `sqlite:` and passes the rest as the filename with URI handling on, so a
/// name starting `file:` is a URI (its path, percent-decoded; `mode=memory`
/// is in memory), and any other name is a literal path, a `?` included. The
/// permission checks and the store's owner-only creation both use this, so
/// they always name the file SQLite opens.
pub fn sqlite_ledger_file(conn: &str) -> Option<std::path::PathBuf> {
    if is_postgres_url(conn) || conn == "sqlite::memory:" || conn == ":memory:" {
        return None;
    }
    let name = conn
        .strip_prefix("sqlite://")
        .or_else(|| conn.strip_prefix("sqlite:"))
        .unwrap_or(conn);
    let Some(uri) = name.strip_prefix("file:") else {
        return (!name.is_empty() && name != ":memory:").then(|| std::path::PathBuf::from(name));
    };
    let uri = uri.split('#').next().unwrap_or_default();
    let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
    // In memory only when every `mode` parameter says `memory` (review):
    // SQLite takes the last one, after percent-decoding each key and value
    // and ending it at a NUL. Requiring all of them, rather than finding the
    // last, means a misread here can only check a file that is not there,
    // never skip one that is.
    let modes: Vec<Vec<u8>> = query
        .split('&')
        .filter_map(|parameter| parameter.split_once('='))
        .filter(|(key, _)| c_decode(key) == b"mode")
        .map(|(_, value)| c_decode(value))
        .collect();
    if !modes.is_empty() && modes.iter().all(|mode| mode == b"memory") {
        return None;
    }
    // `file:///abs` and `file://localhost/abs` name `/abs`; `file:rel` is
    // relative. SQLite refuses any other authority.
    let path = match path.strip_prefix("//") {
        Some(rest) => {
            let slash = rest.find('/').unwrap_or(rest.len());
            &rest[slash..]
        }
        None => path,
    };
    let path = c_decode(path);
    if path.is_empty() || path == b":memory:" {
        return None;
    }
    // The decoded bytes are the file name, UTF-8 or not (review): on Unix a
    // name with byte 0xFF is a real file SQLite opens.
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        Some(std::path::PathBuf::from(std::ffi::OsString::from_vec(path)))
    }
    #[cfg(not(unix))]
    {
        String::from_utf8(path).ok().map(std::path::PathBuf::from)
    }
}

/// The name the SQLite store hands SQLite for a connection string, for a
/// connection that must not create the file: a `file:` URI's `mode=rwc`
/// becomes `mode=rw`. SQLite refuses `rwc` on a connection opened without
/// the right to create. Each parameter is read as [`sqlite_ledger_file`]
/// reads it, and any other is left as it is written. A plain name has no
/// parameters, a `?` in it included.
pub fn sqlite_name_without_create(conn: &str) -> String {
    let name = conn
        .strip_prefix("sqlite://")
        .or_else(|| conn.strip_prefix("sqlite:"))
        .unwrap_or(conn);
    let uri = name.split('#').next().unwrap_or_default();
    let Some((path, query)) = uri
        .split_once('?')
        .filter(|(path, _)| path.starts_with("file:"))
    else {
        return name.to_owned();
    };
    let creates = |parameter: &str| {
        parameter
            .split_once('=')
            .is_some_and(|(key, value)| c_decode(key) == b"mode" && c_decode(value) == b"rwc")
    };
    let query: Vec<&str> = query
        .split('&')
        .map(|parameter| {
            if creates(parameter) {
                "mode=rw"
            } else {
                parameter
            }
        })
        .collect();
    format!("{path}?{}", query.join("&"))
}

/// A URI component as SQLite reads it: percent-decoded, then ended at the
/// first NUL, since SQLite keeps it as a C string (review: `%00`).
fn c_decode(text: &str) -> Vec<u8> {
    let mut bytes = percent_decode(text);
    if let Some(nul) = bytes.iter().position(|&b| b == 0) {
        bytes.truncate(nul);
    }
    bytes
}

/// `%XX` escapes as SQLite decodes them in a URI: the bytes, whatever their
/// encoding.
fn percent_decode(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        match (bytes[i], bytes.get(i + 1), bytes.get(i + 2)) {
            (b'%', Some(&h), Some(&l)) => match (hex(h), hex(l)) {
                (Some(h), Some(l)) => {
                    out.push((h * 16 + l) as u8);
                    i += 3;
                }
                _ => {
                    out.push(b'%');
                    i += 1;
                }
            },
            (b, _, _) => {
                out.push(b);
                i += 1;
            }
        }
    }
    out
}

/// The database file a SQLite connection string names, or `None` for
/// PostgreSQL and an in-memory database. Accepts `sqlite://path`,
/// `sqlite:path` and a bare path, as the state store does. Used to place
/// prune digests; the permission checks use [`sqlite_ledger_file`].
pub fn sqlite_database_file(conn: &str) -> Option<std::path::PathBuf> {
    let conn = conn.trim();
    if is_postgres_url(conn) {
        return None;
    }
    let rest = conn
        .strip_prefix("sqlite://")
        .or_else(|| conn.strip_prefix("sqlite:"))
        .unwrap_or(conn);
    let (path, query) = rest.split_once('?').unwrap_or((rest, ""));
    // The `mode=memory` QUERY PARAMETER, exactly - not those characters
    // anywhere in the string, which a real path can contain (review).
    let in_memory = query
        .split('&')
        .any(|parameter| parameter.eq_ignore_ascii_case("mode=memory"));
    if path.is_empty() || path == ":memory:" || in_memory {
        return None;
    }
    Some(std::path::PathBuf::from(path))
}

fn is_postgres_url(value: &str) -> bool {
    let lower = value.trim().to_ascii_lowercase();
    lower.starts_with("postgres://") || lower.starts_with("postgresql://")
}

fn default_tenant() -> String {
    "default".to_string()
}
fn default_log_level() -> String {
    "INFO".to_string()
}
fn default_work_retention_seconds() -> u64 {
    86_400
}
fn default_work_max_bytes() -> u64 {
    10 * 1024 * 1024 * 1024
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchingConfig {
    #[serde(default = "default_max_records")]
    pub max_records: usize,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: usize,
    #[serde(default = "default_max_age")]
    pub max_batch_age_seconds: u64,
    /// How long a single source read may block waiting for data.
    ///
    /// Paid ONCE PER PASS on the Kafka plane, not once per topic.
    ///
    /// This doc used to say the opposite — paid per source, serially, so N
    /// idle topics cost `N * source_poll_wait_ms` — and it was true of the
    /// loop that existed when it was written. #96 replaced that loop: every
    /// topic-partition is assigned to one consumer and polled together, so a
    /// hundred idle topics now cost one window. The claim outlived the code it
    /// described, which is the worst kind of stale comment, because an
    /// operator would tune this value down to buy back a cost that is already
    /// gone (review).
    ///
    /// File and syslog-spool reads do not wait on it at all.
    ///
    /// Kafka prefetches into a local queue, so a backlogged assignment returns
    /// immediately regardless of this value — it bounds the idle pass.
    #[serde(default = "default_source_poll_wait_ms")]
    pub source_poll_wait_ms: u64,
    /// Pause between cycles when the previous cycle read nothing at all.
    ///
    /// A cycle that DID read data skips this entirely and loops straight into
    /// the next one, so a backlog is drained at full speed instead of being
    /// throttled by a fixed timer.
    #[serde(default = "default_idle_poll_interval_ms")]
    pub idle_poll_interval_ms: u64,
    /// How many batches may be in the verify phase (compress, checksum,
    /// upload, manifest, verify) at once, whichever cycle sealed them: the
    /// engine reads on while they are on the wire, and stops reading while
    /// sealed batches hold this many times `max_bytes`.
    ///
    /// That phase is ~64% blocking network I/O by measurement, so running one
    /// batch at a time leaves the CPU idle waiting on the object store — under
    /// a 1M rec/s load the engine sustained 9,140 rec/s at 1.44% CPU. Source
    /// commits stay serial regardless (they need exclusive adapter access),
    /// and the verify-before-commit invariant is per batch, so raising this
    /// cannot weaken it.
    #[serde(default = "default_max_concurrent_batches")]
    pub max_concurrent_batches: usize,
    /// Let the upload width follow the object store's throttles (#102).
    #[serde(default)]
    pub adaptive_width: AdaptiveWidthConfig,
}

/// The adaptive upload width (#102): `max_concurrent_batches` becomes the
/// CEILING, and each cycle the store answered with a throttle halves the
/// width in flight while each clean cycle grows it by one, never below
/// `min_width`. Off by default — the ceiling is then the width, as before —
/// because a controller tuned against a store nobody is loading converges to
/// its initial guess and looks like it works.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdaptiveWidthConfig {
    #[serde(default)]
    pub enabled: bool,
    /// The floor the width never goes below, however hard the store
    /// throttles: forward progress must stay possible, which is the piece
    /// the reverted poll-window heuristic (#99) was missing.
    #[serde(default = "default_min_width")]
    pub min_width: usize,
}

impl Default for AdaptiveWidthConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            min_width: default_min_width(),
        }
    }
}

fn default_min_width() -> usize {
    1
}

fn default_max_records() -> usize {
    10_000
}
fn default_max_bytes() -> usize {
    104_857_600
}
fn default_max_age() -> u64 {
    60
}
fn default_source_poll_wait_ms() -> u64 {
    250
}
fn default_idle_poll_interval_ms() -> u64 {
    2_000
}
fn default_max_concurrent_batches() -> usize {
    8
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompressionConfig {
    #[serde(rename = "type", default = "default_compression")]
    pub kind: CompressionType,
    #[serde(default = "default_level")]
    pub level: i32,
}

fn default_compression() -> CompressionType {
    CompressionType::Gzip
}
fn default_level() -> i32 {
    6
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SourcesConfig {
    #[serde(default)]
    pub kafka: Option<KafkaSourceConfig>,
    #[serde(default)]
    pub file: Option<FileSourceConfig>,
    #[serde(default)]
    pub syslog_spool: Option<SyslogSpoolConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaSourceConfig {
    #[serde(default)]
    pub enabled: bool,
    pub bootstrap_servers: Vec<String>,
    #[serde(default = "default_group")]
    pub consumer_group: String,
    #[serde(default = "default_include")]
    pub topic_include_regex: String,
    #[serde(default = "default_exclude")]
    pub topic_exclude_regex: String,
    #[serde(default = "default_offset_reset")]
    pub auto_offset_reset: String,
    /// MUST be false. The engine never uses Kafka auto-commit.
    #[serde(default)]
    pub enable_auto_commit: bool,
    #[serde(default)]
    pub security_protocol: Option<String>,
    #[serde(default)]
    pub sasl_mechanism: Option<String>,
    #[serde(default)]
    pub sasl_username: Option<String>,
    /// Env var *name* holding the SASL password (never the secret itself).
    #[serde(default)]
    pub sasl_password_env: Option<String>,
    #[serde(default)]
    pub ssl_ca_location: Option<String>,
    /// Mutual TLS (#721): the PEM client certificate the engine presents to
    /// the broker (librdkafka `ssl.certificate.location`). Set together with
    /// `ssl_key_location`, and only over `SSL` or `SASL_SSL`.
    #[serde(default)]
    pub ssl_certificate_location: Option<String>,
    /// The PEM private key of `ssl_certificate_location`
    /// (`ssl.key.location`).
    #[serde(default)]
    pub ssl_key_location: Option<String>,
    /// Env var *name* holding the passphrase of an encrypted
    /// `ssl_key_location` (`ssl.key.password`; never the secret itself).
    #[serde(default)]
    pub ssl_key_password_env: Option<String>,
}

impl KafkaSourceConfig {
    /// The mutual-TLS settings make sense together or not at all (#721): a
    /// certificate without its key (or the reverse) would connect without a
    /// client certificate, which a broker requiring one refuses with a TLS
    /// error that does not name the setting; over a protocol without TLS the
    /// certificate would never be sent; and a key passphrase with no key is
    /// a typo. Each is refused at config load, naming the keys.
    pub fn validate_mutual_tls(&self) -> Result<(), VtopError> {
        let blank = |v: &Option<String>| v.as_deref().is_some_and(|s| s.trim().is_empty());
        for (key, value) in [
            ("ssl_certificate_location", &self.ssl_certificate_location),
            ("ssl_key_location", &self.ssl_key_location),
            ("ssl_key_password_env", &self.ssl_key_password_env),
        ] {
            if blank(value) {
                return Err(VtopError::Config(format!(
                    "sources.kafka.{key} is set but empty; give a value or remove the key"
                )));
            }
        }
        match (&self.ssl_certificate_location, &self.ssl_key_location) {
            (None, None) => {
                if self.ssl_key_password_env.is_some() {
                    return Err(VtopError::Config(
                        "sources.kafka.ssl_key_password_env is set without ssl_key_location; \
                         the passphrase belongs to the client key mutual TLS presents"
                            .into(),
                    ));
                }
                return Ok(());
            }
            (Some(_), None) | (None, Some(_)) => {
                return Err(VtopError::Config(
                    "sources.kafka.ssl_certificate_location and ssl_key_location are set \
                     together or not at all: mutual TLS presents the certificate with its key"
                        .into(),
                ));
            }
            (Some(_), Some(_)) => {}
        }
        let tls = self
            .security_protocol
            .as_deref()
            .is_some_and(|p| p.eq_ignore_ascii_case("ssl") || p.eq_ignore_ascii_case("sasl_ssl"));
        if !tls {
            return Err(VtopError::Config(format!(
                "sources.kafka.ssl_certificate_location is set, but security_protocol is {}; \
                 a client certificate is sent only over TLS: set security_protocol to SSL or \
                 SASL_SSL",
                self.security_protocol
                    .as_deref()
                    .map_or("not set (PLAINTEXT)".to_owned(), |p| format!("{p:?}"))
            )));
        }
        Ok(())
    }
}

fn default_group() -> String {
    "vtop-engine".to_string()
}
fn default_include() -> String {
    ".*".to_string()
}
fn default_exclude() -> String {
    "^__.*".to_string()
}
fn default_offset_reset() -> String {
    "earliest".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileSourceConfig {
    #[serde(default)]
    pub enabled: bool,
    pub paths: Vec<String>,
    /// If true, a source file is deleted once a committed batch covers it to
    /// its end, it has then stayed unwritten - same inode, first page, page
    /// below the archived end, length, the mtime the batch read and the
    /// ctime - for `delete_quiet_seconds`, AND no process has it open (#619).
    ///
    /// Safe for files nothing writes to any more: whole-file drops, and
    /// rotated logs once the writer has reopened its new file. A deleted file
    /// a writer still holds open keeps taking that writer's lines into an
    /// inode no path names, so the quiet period alone is not enough: a writer
    /// can be silent for longer than it and then write again. The engine
    /// proves that no process has the file open with a Linux write lease,
    /// held from before the file is moved aside until after the unlink, so a
    /// writer that holds the file open - or opens it while it is being
    /// deleted - keeps it, however long it has been silent.
    ///
    /// The lease needs Linux, a local filesystem (ext2/3/4, xfs, btrfs,
    /// tmpfs, overlay, f2fs, zfs or bcachefs: on NFS, CIFS, FUSE, 9p,
    /// virtiofs or CephFS it could not see a writer on another machine, so it
    /// is not asked for), and the engine running as the files' owner or with
    /// `CAP_LEASE` in its effective set. Without it there is no check, and a
    /// fully archived file is KEPT, with a warning naming the reason, unless
    /// `delete_without_open_check` is set. On a platform without inode
    /// numbers no file is ever deleted.
    ///
    /// Also KEPT, each with a message saying why and what to do: a file whose
    /// mtime or ctime changed after the commit (a touch cannot be told from a
    /// same-length rewrite between its first and last pages); a file whose
    /// link count changed (another name of it deleted, or a hard link made:
    /// `links_changed`); a configured path that is a symbolic link; and a
    /// file that cannot be renamed aside within its own directory (`EXDEV`
    /// for a bind-mounted single file, `EACCES` for a directory the engine
    /// cannot write).
    #[serde(default)]
    pub delete_after_commit: bool,
    /// How long, in seconds, a fully archived file must stay unwritten before
    /// `delete_after_commit` deletes it (#619). Timed on the engine's own
    /// clock from the commit that covered the file, so a restart starts the
    /// wait again; the file's mtime is compared, never trusted as a clock. 0
    /// deletes as soon as a commit covers the file, still only if no process
    /// has it open (see `delete_after_commit`). Default 3600.
    #[serde(default = "default_delete_quiet_seconds")]
    pub delete_quiet_seconds: u64,
    /// Where the engine can't check that no process holds a file open
    /// (macOS and other non-Linux platforms, NFS and other non-local
    /// filesystems, another user's file when the engine lacks `CAP_LEASE`),
    /// delete the file on `delete_quiet_seconds` alone (#619). Default
    /// false: such a file is kept. A file a writer still holds open is
    /// deleted with it: the writer's later lines go into a file no path
    /// names and nothing archives them. That happens in two cases: the
    /// writer is silent for longer than the quiet period and then writes, or
    /// it writes between the engine's final check and the unlink. Where a
    /// check is possible it is always made, and a file some process has open
    /// is kept whatever this says. Each unchecked delete is logged and
    /// counted as `deleted_unchecked`. The engine warns at startup and in
    /// `vtopctl validate`. Prefer fixing the cause: run the engine as the
    /// files' owner, on Linux, on a local filesystem.
    #[serde(default)]
    pub delete_without_open_check: bool,
    /// Read each file as a single whole-file record instead of line by line.
    /// Required for binary / already-compressed source files (which have no
    /// line structure). Default false (line-oriented).
    ///
    /// There is no "file is finished" check: each read archives the file as
    /// far as it has been written, and bytes added later go into further
    /// objects for the later byte ranges; readers put a file back together
    /// from its manifests by path, inode and range. Files should be dropped
    /// atomically: written under a name the `paths` patterns do not match,
    /// on the same filesystem, then renamed into place. A file changed in
    /// place is archived again in full only when its first 4 KiB or the
    /// 4 KiB below the archived end changes; other changes are not seen. A
    /// file larger than `batching.max_bytes` is refused.
    #[serde(default)]
    pub whole_file: bool,
}

/// Default for [`FileSourceConfig::delete_quiet_seconds`]: an hour. A
/// fully archived file costs only its disk space while it waits, and a live
/// log is far less often silent for an hour than for a few minutes.
pub const DEFAULT_DELETE_QUIET_SECONDS: u64 = 3600;

fn default_delete_quiet_seconds() -> u64 {
    DEFAULT_DELETE_QUIET_SECONDS
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyslogSpoolConfig {
    #[serde(default)]
    pub enabled: bool,
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadConfig {
    #[serde(default = "default_backend")]
    pub backend: String,
    pub bucket: String,
    #[serde(default)]
    pub prefix: String,
    #[serde(default)]
    pub endpoint_url: Option<String>,
    #[serde(default = "default_region")]
    pub region: String,
    #[serde(default)]
    pub force_path_style: bool,
    #[serde(default = "default_true")]
    pub verify_tls: bool,
    /// The egress TRANSPORT that carries objects to the store — a choice made
    /// here, not a branch in the upload path (#479). The default `tcp_tls` is
    /// the shipping path (kernel TCP inside TLS through the AWS SDK); its
    /// installer is a strict no-op over the S3 client config, so the default
    /// stays byte-identical while the seam exists. Validated at config LOAD (see
    /// [`VtopConfig::validate`]) against [`BUILTIN_TRANSPORTS`]; an unknown name
    /// is refused there, not at first upload. `VTOP_S3_TRANSPORT` overrides it.
    #[serde(default = "default_transport")]
    pub transport: String,
    /// Wall-clock limit for ONE attempt of ONE request to the object store
    /// (native S3 backend), connection through the end of the response head
    /// (#556). Without it a store that accepts the connection and never
    /// answers blocks the engine forever with the process alive and no error:
    /// the AWS SDK's defaults bound connecting but not waiting for a response.
    /// The SDK's own retries still apply, so one request is bounded by three
    /// of these. A request that carries an object or part body is allowed
    /// this PLUS the time its body takes at
    /// [`request_min_bytes_per_second`](Self::request_min_bytes_per_second)
    /// (#663), so a slow link stretches the deadline instead of failing every
    /// body that cannot cross it in a fixed time. Compatibility backends use
    /// `command_timeout_seconds` instead.
    #[serde(default = "default_request_timeout_seconds")]
    pub request_timeout_seconds: u64,
    /// The slowest rate, in bytes per second, at which ONE request's body may
    /// cross the link and still be waited for (native S3 backend, #663). A
    /// request that carries a body (an object, a multipart part, a manifest)
    /// gets `request_timeout_seconds` plus its size at this rate for each
    /// attempt: an 8 MiB part at the default 4 KiB/s is allowed 300 + 2048 s.
    ///
    /// The fixed per-attempt deadline it replaces for bodies failed every
    /// object on a policed 10 Mbit/s uplink: the engine's default width puts
    /// two dozen part uploads on the link at once, each got about 11 KB/s, and
    /// an 8 MiB part needs about 760 s at that share — so every attempt was
    /// cut at 300 s, re-sent from its first byte, and cut again. The width
    /// times the parts in flight divides the link, so this is a per-REQUEST
    /// rate: at the default 32 requests, 4 KiB/s each is about 1 Mbit/s for
    /// the whole uplink. Lower it for a slower uplink or a wider
    /// configuration; a value at or above the link's rate restores the fixed
    /// deadline. A store that stops reading a body is still caught within
    /// seconds by the SDK's stalled-upload protection; what this lengthens is
    /// only how long a store that has read a body may take to answer before
    /// the attempt is abandoned. Must be > 0.
    #[serde(default = "default_request_min_bytes_per_second")]
    pub request_min_bytes_per_second: u64,
    /// Optional named profile / alias for command-based backends.
    #[serde(default)]
    pub profile: Option<String>,
    /// Absolute executable path for compatibility backends (`awscli`,
    /// `s3cmd`, `minio`). PATH lookup is deliberately forbidden.
    #[serde(default)]
    pub command_binary: Option<String>,
    /// Wall-clock limit for each external command invocation.
    #[serde(default = "default_command_timeout_seconds")]
    pub command_timeout_seconds: u64,
    /// Maximum captured stdout or stderr for command metadata/version calls.
    #[serde(default = "default_command_max_output_bytes")]
    pub command_max_output_bytes: usize,
    /// Exact environment-variable names copied into an otherwise empty child
    /// environment. Values remain runtime-only and are never serialized.
    #[serde(default)]
    pub command_env_allowlist: Vec<String>,
    /// Create the target bucket if it does not exist (native S3 backend only).
    /// Useful with a templated `bucket` like `telemetry-{format}` so per-format
    /// buckets are provisioned automatically. Defaults to false (least
    /// privilege — do not grant CreateBucket in production unless intended).
    #[serde(default)]
    pub create_bucket: bool,
    /// Root directory for the `localfs` backend (objects are written under
    /// `<local_path>/<bucket>/<key>`).
    #[serde(default)]
    pub local_path: Option<String>,
    /// If true, a batch is only committed when verification is derived from
    /// stored content (or a storage-service-computed digest). Backend-limited
    /// size/existence results fail the batch. Defaults to true; setting false
    /// is an explicit compatibility/lab opt-out.
    #[serde(default = "default_true")]
    pub require_strong_verification: bool,
    /// Hardened manifest profile (#135): require the backend to expose
    /// immutable object versions, confirm bucket versioning is enabled (at
    /// startup for a literal bucket, #722; before the first upload to each
    /// bucket a template names), and refuse to advance a batch whose
    /// manifest upload returned no version to pin. Recovery then reads the
    /// exact stored version, so overwriting or deleting the current manifest
    /// key cannot roll a batch back to an older validly-authenticated
    /// manifest. Defaults to false because it needs a versioned bucket
    /// (`mc version enable` / S3 bucket versioning). The S3 Object Lock
    /// profile ([`object_lock`](Self::object_lock)) requires it.
    #[serde(default)]
    pub require_object_versioning: bool,
    /// The S3 Object Lock profile (#684): write every object and manifest
    /// under this retention, refuse a bucket without Object Lock enabled, and
    /// fail a batch whose stored object does not carry the retention the
    /// engine asked for. Unset by default, and unset is exactly the pipeline
    /// without it: no lock header is sent and no bucket or object is checked.
    /// `s3_native` only; it requires `require_object_versioning` and refuses
    /// `create_bucket`. An engine older than v0.10.0 ignores this key and
    /// writes UNLOCKED objects, so keep a bucket default retention as the
    /// floor and drain older engines first (docs/OBJECT_LOCK_DEPLOYMENT.md).
    #[serde(default)]
    pub object_lock: Option<ObjectLockConfig>,
    /// Server-side encryption at rest for every object, manifest and receipt
    /// write (`s3_native` only; any other backend is refused at load when a
    /// mode other than `none` is set). `none`, the default, sends no
    /// encryption header and checks nothing, exactly as before the key
    /// existed. See [`ServerSideEncryptionConfig`].
    #[serde(default)]
    pub server_side_encryption: ServerSideEncryptionConfig,
    /// Byte size of each multipart part (except possibly the last). Used by
    /// resumable uploads for large sealed segments (#191). Default 8 MiB.
    /// Real S3 requires at least 5 MiB for non-final parts; mock/local tests
    /// may use smaller values.
    #[serde(default = "default_multipart_part_size_bytes")]
    pub multipart_part_size_bytes: u64,
    /// Use resumable multipart when the local object is at least this large
    /// and the backend advertises `supports_multipart()`. Default equals the
    /// part size (two or more parts).
    #[serde(default = "default_multipart_threshold_bytes")]
    pub multipart_threshold_bytes: u64,
    /// Max concurrent part uploads for one resumable object. Default 4.
    #[serde(default = "default_multipart_max_parallelism")]
    pub multipart_max_parallelism: usize,
    /// Age after which an incomplete multipart session is treated as
    /// abandoned and safe to abort + delete from the state directory.
    #[serde(default = "default_multipart_abandon_after_secs")]
    pub multipart_abandon_after_secs: u64,
    /// Requests per multipart part before the part, and the upload, fail
    /// (#668): the first plus the retries, with exponential backoff and full
    /// jitter between them (1 s doubling to at most 30 s). Only the failed
    /// part is sent again; the parts that completed are kept. Each request
    /// also has the backend's own retries and the per-request deadline of
    /// `request_timeout_seconds` and `request_min_bytes_per_second`, so the
    /// longest a part can take is this many times that. Default 3; at least 1.
    #[serde(default = "default_multipart_part_attempts")]
    pub multipart_part_attempts: u32,
    /// Per-transport egress tuning (#480): ONE shape, keyed by transport name,
    /// so the two paths are tuned with the identical struct rather than each
    /// growing its own knobs. Defaults to an empty map — all-`None` tuning,
    /// today's behaviour. Only the active [`transport`](Self::transport) may
    /// carry a non-empty block; keys must be registered transports; a knob the
    /// active transport cannot honour is refused at CONSTRUCTION, never ignored.
    #[serde(default)]
    pub transports: BTreeMap<String, EgressTuning>,
    /// An OPERATOR ceiling on this process's total upload egress, in bytes per
    /// second, across every object and part in flight at once — not per object
    /// (#481). Unset by default, and unset means exactly today's pipeline: no
    /// shaper is constructed and no request body is wrapped.
    ///
    /// Setting it is an aggressiveness decision, not a performance tweak: it is
    /// how an operator stops a backfill from an edge site taking a whole uplink
    /// from whatever else shares it. It is application-layer rate policy over
    /// kernel TCP — a token bucket in front of each request body the native S3
    /// backend sends — and it infers nothing about the network. Only the
    /// `s3_native` backend can honour it; any other backend refuses it at
    /// construction, naming the cap and the backend. Must be at least
    /// [`MIN_EGRESS_BYTES_PER_SECOND`].
    #[serde(default)]
    pub max_egress_bytes_per_second: Option<u64>,
    /// An OPERATOR maximum on upload concurrency that configuration cannot
    /// exceed (#481). `batching.max_concurrent_batches`,
    /// `batching.adaptive_width.min_width` and every
    /// `upload.transports.*.max_concurrency` must be at or below it, or the
    /// configuration is refused naming both numbers; the width controller is
    /// also clamped to it at construction. Unset by default, which is today's
    /// behaviour: `max_concurrent_batches` is then its own ceiling.
    ///
    /// The point is a number ABOVE the knob: a deployment template can pin
    /// this while leaving the knob to whoever tunes the site, and no tuning
    /// can raise the width past it.
    #[serde(default)]
    pub max_concurrency_ceiling: Option<usize>,
}

/// The smallest `upload.max_egress_bytes_per_second` accepted (#481).
///
/// The shaper's burst allowance is 1/32 of a second of the cap and it admits a
/// body in pieces of half that; below 1 KiB/s a piece is a handful of bytes, a
/// single object takes hours per megabyte, and every request's own deadline
/// would expire long before its body finished. A cap that low is a mistake,
/// refused here rather than discovered as a stalled engine.
pub const MIN_EGRESS_BYTES_PER_SECOND: u64 = 1024;

/// An S3 Object Lock retention mode (#684).
///
/// `governance`: the retention can be shortened or removed by a principal
/// holding `s3:BypassGovernanceRetention`. `compliance`: it cannot be
/// shortened or removed by anyone, the account root included, until the
/// date passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectLockMode {
    Governance,
    Compliance,
}

impl ObjectLockMode {
    /// The config spelling, and the `mode` label of `vtop_object_lock_mode`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Governance => "governance",
            Self::Compliance => "compliance",
        }
    }

    /// The spelling S3 uses on the wire (`x-amz-object-lock-mode`).
    pub fn as_s3(self) -> &'static str {
        match self {
            Self::Governance => "GOVERNANCE",
            Self::Compliance => "COMPLIANCE",
        }
    }
}

impl fmt::Display for ObjectLockMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The most days `upload.object_lock.retain_days` accepts (#684): ten years.
///
/// Not a limit of S3, which documents no maximum for a per-object
/// retain-until date (the Object Lock guide mentions 100 years only for a
/// bucket policy that bounds retention). It is a guard on a value that, in
/// `compliance` mode, nobody can take back: a typo of an extra digit would
/// otherwise lock every object for a century.
pub const MAX_OBJECT_LOCK_RETAIN_DAYS: u32 = 3650;

/// `upload.object_lock` (#684). Unknown keys are refused: a misspelled key in
/// a retention policy must not fall back to a default silently.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectLockConfig {
    /// `governance` or `compliance`.
    pub mode: ObjectLockMode,
    /// Days each object and manifest is retained, counted from its write
    /// (from CreateMultipartUpload for a multipart object). 1 to
    /// [`MAX_OBJECT_LOCK_RETAIN_DAYS`].
    pub retain_days: u32,
    /// Also place a legal hold on every object and manifest. A legal hold has
    /// no end date: it stays until a principal holding
    /// `s3:PutObjectLegalHold` removes it. Default false.
    #[serde(default)]
    pub legal_hold: bool,
}

/// How `upload.server_side_encryption` asks the store to encrypt what it
/// writes. SSE-C (a key the client supplies on every request) is not a mode:
/// VTOP never holds an object key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub enum ServerSideEncryptionMode {
    /// No encryption header; nothing is checked. The default.
    #[default]
    #[serde(rename = "none")]
    None,
    /// `x-amz-server-side-encryption: AES256`, with keys the store manages.
    #[serde(rename = "sse-s3")]
    SseS3,
    /// `x-amz-server-side-encryption: aws:kms`, optionally with a key id.
    #[serde(rename = "sse-kms")]
    SseKms,
}

impl ServerSideEncryptionMode {
    /// The config spelling, and the `mode` label of
    /// `vtop_server_side_encryption_mode`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::SseS3 => "sse-s3",
            Self::SseKms => "sse-kms",
        }
    }

    /// The value S3 uses on the wire (`x-amz-server-side-encryption`), and
    /// reports back on a HEAD; `None` for `none`.
    pub fn as_s3(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::SseS3 => Some("AES256"),
            Self::SseKms => Some("aws:kms"),
        }
    }
}

impl fmt::Display for ServerSideEncryptionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The most characters `upload.server_side_encryption.kms_key_id` accepts.
/// A key ARN is well under this; the bound only refuses a pasted blob.
pub const MAX_KMS_KEY_ID_LEN: usize = 2048;

/// `upload.server_side_encryption`. Unknown keys are refused: a misspelled
/// key in an encryption policy must not fall back to "not encrypted".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct ServerSideEncryptionConfig {
    /// `none` (default), `sse-s3` or `sse-kms`.
    #[serde(default)]
    pub mode: ServerSideEncryptionMode,
    /// `sse-kms` only, optional: the KMS key (id, key ARN, alias or alias
    /// ARN). Absent, the request names no key and the store uses its default
    /// KMS key (on AWS, the account's AWS-managed `aws/s3` key).
    #[serde(default)]
    pub kms_key_id: Option<String>,
    /// `sse-kms` only: ask S3 to use an S3 Bucket Key, which cuts the KMS
    /// request cost of a busy bucket. Default false.
    #[serde(default)]
    pub bucket_key: bool,
}

impl ServerSideEncryptionConfig {
    /// Whether any encryption is asked for.
    pub fn is_requested(&self) -> bool {
        self.mode != ServerSideEncryptionMode::None
    }

    /// The block's own rules, independent of the backend. Each refusal names
    /// the keys involved.
    pub fn validate(&self) -> Result<(), VtopError> {
        match self.mode {
            ServerSideEncryptionMode::None | ServerSideEncryptionMode::SseS3 => {
                if self.kms_key_id.is_some() || self.bucket_key {
                    let key = if self.kms_key_id.is_some() {
                        "upload.server_side_encryption.kms_key_id"
                    } else {
                        "upload.server_side_encryption.bucket_key"
                    };
                    return Err(VtopError::Config(format!(
                        "{key} is set, but upload.server_side_encryption.mode is \"{}\": \
                         a KMS key and a bucket key apply to \"sse-kms\" only. Set \
                         mode: sse-kms or remove the key",
                        self.mode
                    )));
                }
            }
            ServerSideEncryptionMode::SseKms => {
                if let Some(id) = &self.kms_key_id {
                    if id.is_empty()
                        || id.len() > MAX_KMS_KEY_ID_LEN
                        || id.chars().any(|c| c.is_whitespace() || c.is_control())
                    {
                        return Err(VtopError::Config(format!(
                            "upload.server_side_encryption.kms_key_id is empty, longer than \
                             {MAX_KMS_KEY_ID_LEN} characters, or contains whitespace: give a \
                             KMS key id, key ARN or alias, or remove the key to use the \
                             store's default KMS key"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Redundancy / forward-error-correction policy for an egress path (#480).
///
/// Only `none` is accepted this milestone; `reed_solomon` names the future
/// value so the shape is complete and a config that asks for it gets a clear
/// "not implemented on either path" refusal at validation rather than a serde
/// error on an unknown variant. Redundancy is implemented on neither path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RedundancyPolicy {
    #[default]
    None,
    ReedSolomon,
}

/// The ONE egress-tuning shape, applied to both transports (#480).
///
/// Symmetry is the point: both paths read this identical struct, so a
/// comparison between them is not a tuned-vs-untuned strawman. A field a
/// transport cannot honour is a construction error naming the field and the
/// transport (see `EgressTransport::tuning_support`), never a silent ignore.
/// This issue defines the shape and refuses the unhonourable. The ceiling
/// issue (#481) did NOT make `target_rate_bytes_per_second` enforceable: an
/// intended rate a sender aims at is a different promise from a maximum an
/// operator imposes, and the enforced maximum is the process-wide
/// [`UploadConfig::max_egress_bytes_per_second`]. tcp_tls still refuses this
/// field.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EgressTuning {
    /// The sender's intended egress rate for this path, in bytes per second.
    #[serde(default)]
    pub target_rate_bytes_per_second: Option<u64>,
    /// Objects in flight on this path. Composes with
    /// `batching.max_concurrent_batches` by taking the MINIMUM of the two (see
    /// [`UploadConfig::resolved_max_concurrency`]): the tuning narrows the
    /// batch ceiling for this path, it never widens it.
    #[serde(default)]
    pub max_concurrency: Option<usize>,
    /// Byte size of each part. Maps onto `multipart_part_size_bytes` for the
    /// tcp_tls path (the older key stays working, deprecated in docs only).
    #[serde(default)]
    pub part_size_bytes: Option<u64>,
    /// Parts in flight per object. Maps onto `multipart_max_parallelism` for
    /// the tcp_tls path.
    #[serde(default)]
    pub parts_in_flight: Option<usize>,
    /// Forward-error-correction policy. `none` on both paths today.
    #[serde(default)]
    pub redundancy: RedundancyPolicy,
}

impl EgressTuning {
    /// Whether every field is unset — an empty block that changes nothing.
    /// A non-empty block for a transport that is not the active one, or that
    /// the active transport cannot honour, is refused (see validation).
    pub fn is_empty(&self) -> bool {
        self.target_rate_bytes_per_second.is_none()
            && self.max_concurrency.is_none()
            && self.part_size_bytes.is_none()
            && self.parts_in_flight.is_none()
            && self.redundancy == RedundancyPolicy::None
    }
}

/// The built-in egress transport names (#479). This is the ONE list the config
/// validator and the upload-side transport registry
/// (`vtop_upload::s3_native::transport`) both read, so the set of valid names
/// cannot drift the way `build_backend`'s literal at `lib.rs` can. Core keeps
/// only the names; the registry maps each to the S3-client installer that
/// realizes it, because that installer touches the AWS SDK client builder and
/// core sits below that dependency.
pub const BUILTIN_TRANSPORTS: &[&str] = &["tcp_tls"];

/// The most parts one object may have in flight at once (#480, review).
///
/// S3 allows at most 10,000 parts in a single multipart upload, so more than
/// that can never be in flight and the number is the protocol's own, not an
/// arbitrary cap. The bound exists because the value becomes a semaphore's
/// permit count: an oversized one does not degrade, it PANICS inside
/// `Semaphore::new` at the first eligible upload, killing the process on an
/// operator's typo rather than refusing the config at load.
pub const MAX_PARTS_IN_FLIGHT: usize = 10_000;

/// The most parts ANY backend may have in flight, whatever its protocol says.
///
/// Two different limits, because they defend against two different things
/// (review). [`MAX_PARTS_IN_FLIGHT`] is S3's 10,000 parts per upload — a
/// protocol limit, and so an `s3_native` limit. THIS one is a property of the
/// mechanism every backend shares: the value becomes a tokio semaphore's
/// permit count, and tokio panics above `usize::MAX >> 3`. `MockBackend`
/// advertises multipart too, so gating only the S3 limit would leave the panic
/// reachable on a mock backend — the fix for one review finding re-opening the
/// hole another had just closed.
pub const MAX_SEMAPHORE_PERMITS: usize = usize::MAX >> 3;

fn default_backend() -> String {
    "s3_native".to_string()
}
fn default_transport() -> String {
    "tcp_tls".to_string()
}

/// The effective egress transport name: a non-empty override (from
/// `VTOP_S3_TRANSPORT`) wins over the config-file value, matching the
/// precedence `vtop_upload::s3_native::config_from_upload` applies at
/// construction (#479). Pure — the override is passed in, not read from the
/// environment here — so the precedence is unit-tested without touching
/// process-global env and `VtopConfig::validate` checks the value the engine
/// will actually resolve, not one the override will replace.
pub fn resolve_effective_transport(config_value: &str, override_value: Option<&str>) -> String {
    override_value
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| config_value.to_string())
}

impl UploadConfig {
    /// The name the engine writes to in place of `bucket` as it is written;
    /// `None` when they are the same. Of a template, its literal parts are
    /// compared: a placeholder stands for a name that needs no change.
    pub fn rewritten_bucket(&self) -> Option<String> {
        const NAME: &str = "x";
        let (mut plain, mut shown) = (String::new(), Vec::new());
        let mut rest = self.bucket.as_str();
        while let Some((literal, tail)) = rest.split_once('{') {
            let (key, after) = tail.split_once('}').unwrap_or((tail, ""));
            plain.push_str(literal);
            plain.push_str(NAME);
            shown.push((literal, format!("{{{key}}}")));
            rest = after;
        }
        plain.push_str(rest);
        if sanitize_bucket(&plain) == plain {
            return None;
        }
        if shown.is_empty() {
            return Some(sanitize_bucket(&self.bucket));
        }
        // The same rewrite, with the placeholders kept: each is swapped for
        // a name of its own that the rewrite leaves alone, and put back.
        let token = |i: usize| format!("vtopplaceholder{i}x");
        let mut marked = String::new();
        for (i, (literal, _)) in shown.iter().enumerate() {
            marked.push_str(literal);
            marked.push_str(&token(i));
        }
        marked.push_str(rest);
        let mut used = sanitize_bucket(&marked);
        for (i, (_, placeholder)) in shown.iter().enumerate() {
            used = used.replace(&token(i), placeholder);
        }
        Some(used)
    }

    /// Refuse a bucket name that can be another bucket than the one the
    /// engine would write to. The engine writes to names of `[a-z0-9-]`
    /// only, and used to rewrite any other silently: `logs.example.com`, a
    /// valid name, was archived to `logs-example-com`, a different bucket
    /// with its own policy and retention. A new bucket cannot
    /// have a name with upper case or `_`, and a local directory has no such
    /// rule: both are a warning ([`VtopConfig::warnings`]).
    pub fn validate_bucket_name(&self) -> Result<(), VtopError> {
        let store = !(self.backend == "localfs" || self.backend.starts_with("mock"));
        let names_another = self.bucket.contains(['.', ':', '/']) || self.bucket.contains("--");
        match self.rewritten_bucket() {
            Some(used) if store && names_another => Err(VtopError::Config(format!(
                "upload.bucket {:?} cannot be used: the engine writes only to bucket names of \
                 lower case letters, digits and single dashes. Releases before v0.13.0 wrote to \
                 {used:?} instead, without saying so. If your archive is in {used:?}, set \
                 upload.bucket to that; otherwise name another bucket of that form (for an \
                 access point, its alias)",
                self.bucket
            ))),
            _ => Ok(()),
        }
    }

    /// The EFFECTIVE active transport: a non-empty `VTOP_S3_TRANSPORT` override
    /// wins over the config value, matching the precedence `config_from_upload`
    /// and `validate` apply (#479). Tuning must be selected by THIS name, not
    /// the raw config value, or an overridden run reads the wrong transport's
    /// block and silently falls back to defaults (review).
    pub fn effective_transport(&self) -> String {
        resolve_effective_transport(
            &self.transport,
            std::env::var("VTOP_S3_TRANSPORT").ok().as_deref(),
        )
    }

    /// The egress tuning for a given transport name, or an all-`None` default
    /// when no block is configured for it (#480). Both paths read the same
    /// [`EgressTuning`] type; callers pass the resolved transport name.
    pub fn tuning_for(&self, transport_name: &str) -> EgressTuning {
        self.transports
            .get(transport_name)
            .cloned()
            .unwrap_or_default()
    }

    /// The objects-in-flight ceiling for a path: the MINIMUM of that transport's
    /// `max_concurrency` and `batching.max_concurrent_batches` (#480). The tuning
    /// narrows the batch ceiling for this path, never widens it, so an operator
    /// cannot use it to exceed the batch limit — composition by minimum,
    /// documented here so it is not discovered by surprise. Pass the EFFECTIVE
    /// transport (see [`effective_transport`](Self::effective_transport)).
    pub fn resolved_max_concurrency(
        &self,
        transport_name: &str,
        batching_max_concurrent_batches: usize,
    ) -> usize {
        match self.tuning_for(transport_name).max_concurrency {
            Some(width) => width.min(batching_max_concurrent_batches),
            None => batching_max_concurrent_batches,
        }
    }

    /// The egress tuning that actually applies to a run, gated on backend
    /// (#480). Only `s3_native` routes through the EgressTransport seam, so
    /// only it reads a tuning block; every other backend (mock, localfs, the
    /// command backends) gets all-`None`. That gate has to live in ONE place,
    /// because it is the same claim validation and the benchmark summary make:
    /// validation skips the whole `transports` map for a non-`s3_native`
    /// backend (so `parts_in_flight: 0` is never even rejected there) and the
    /// summary records blank tuning for such a run. A second consumer reading
    /// the raw block would apply tuning nobody validated and nobody recorded —
    /// a benchmark matrix that varies the backend while carrying one tuning
    /// block would silently run mock at a different part size or parallelism
    /// (review). Both consumers — the upload width and the multipart knobs —
    /// go through here.
    pub fn active_egress_tuning(&self) -> EgressTuning {
        if self.backend == "s3_native" {
            self.tuning_for(&self.effective_transport())
        } else {
            EgressTuning::default()
        }
    }

    /// `upload.server_side_encryption`'s rules, on `UploadConfig` and called
    /// from `build_backend` as well as [`VtopConfig::validate`], for the
    /// reason [`Self::validate_object_lock`] is. A mode other than `none` is
    /// refused on every backend but `s3_native`, which is the only one that
    /// puts the encryption headers on each write and reads the store's answer
    /// back; the others would write plaintext while the config says
    /// otherwise. An unknown backend name is left to `build_backend`.
    pub fn validate_server_side_encryption(&self) -> Result<(), VtopError> {
        let sse = &self.server_side_encryption;
        sse.validate()?;
        if !sse.is_requested() {
            return Ok(());
        }
        let why = match self.backend.as_str() {
            "s3cmd" | "awscli" | "minio" => Some(
                "it shells out to an external CLI, which sends the request itself; VTOP cannot \
                 add the encryption headers to it or read back how the object was stored",
            ),
            "localfs" => Some("it writes plain files to a local directory"),
            "mock" | "mock_fail" | "mock_limited" => Some("it keeps objects in memory"),
            _ => None,
        };
        if let Some(why) = why {
            return Err(VtopError::Config(format!(
                "upload.server_side_encryption.mode is \"{}\", but the {} backend cannot \
                 write an encrypted object: {why}. Nothing was built. Only s3_native supports \
                 it; use s3_native or set mode: none",
                sse.mode, self.backend
            )));
        }
        Ok(())
    }

    /// The S3 Object Lock profile's own rules (#684), on `UploadConfig` and
    /// called from `build_backend` as well as [`VtopConfig::validate`], for the
    /// reason `validate_transports` is: not every consumer builds a
    /// VtopConfig. Each refusal names the keys involved. Which BACKEND can
    /// honour the block is decided in `vtop-upload`, which knows the backends.
    pub fn validate_object_lock(&self) -> Result<(), VtopError> {
        let Some(lock) = &self.object_lock else {
            return Ok(());
        };
        // Only s3_native sends the lock headers on every write and reads the
        // retention of the exact version back. Refused at config load, so
        // `vtopctl validate` says so too (review of #708). An unknown name is
        // left to `build_backend`, which lists the registered ones.
        let why = match self.backend.as_str() {
            "s3cmd" | "awscli" | "minio" => Some(
                "it shells out to an external CLI, which sends the request itself; VTOP cannot \
                 add the lock headers to it or read the retention of the version it wrote",
            ),
            "localfs" => Some("it writes to a local directory, which has no retention lock"),
            "mock" | "mock_fail" | "mock_limited" => Some("it keeps objects in memory"),
            _ => None,
        };
        if let Some(why) = why {
            return Err(VtopError::Config(format!(
                "upload.object_lock is set, but the {} backend cannot write an object under an \
                 S3 Object Lock: {why}. Nothing was built. Only s3_native supports the profile; \
                 use s3_native or remove upload.object_lock",
                self.backend
            )));
        }
        if lock.retain_days == 0 || lock.retain_days > MAX_OBJECT_LOCK_RETAIN_DAYS {
            return Err(VtopError::Config(format!(
                "upload.object_lock.retain_days = {} is outside 1..={MAX_OBJECT_LOCK_RETAIN_DAYS}: \
                 zero would lock nothing, and more than {MAX_OBJECT_LOCK_RETAIN_DAYS} days (ten \
                 years) is refused as a likely typo because a compliance retention cannot be \
                 shortened by anyone. Set a value in that range",
                lock.retain_days
            )));
        }
        if !self.require_object_versioning {
            return Err(VtopError::Config(
                "upload.object_lock is set but upload.require_object_versioning is false: \
                 Object Lock works only on a versioned bucket, and the engine checks the \
                 retention of the exact version it wrote. Set \
                 upload.require_object_versioning: true"
                    .into(),
            ));
        }
        if self.create_bucket {
            return Err(VtopError::Config(
                "upload.object_lock is set together with upload.create_bucket: true: Object \
                 Lock can only be enabled when a bucket is created, and the engine never \
                 creates a locked bucket (CreateBucket stays out of its permissions). Create \
                 the bucket with Object Lock enabled yourself and set upload.create_bucket: \
                 false"
                    .into(),
            ));
        }
        Ok(())
    }

    /// Bounds that belong to the MECHANISM, not to any one backend (#480).
    ///
    /// On `UploadConfig` and called from `build_backend`, for the same reason
    /// `validate_transports` is (review): `vtopctl tier copy` deserializes a
    /// bare UploadConfig, derives its MultipartUploadConfig and goes straight
    /// to the backend, never constructing a VtopConfig — so a bound that lives
    /// only in `VtopConfig::validate` is a bound that path does not have. This
    /// one is not S3's 10,000 parts (see [`MAX_PARTS_IN_FLIGHT`], which is
    /// backend-gated in `validate`); it is tokio's permit ceiling, above which
    /// `Semaphore::new` panics rather than degrading, on every backend that
    /// does multipart at all.
    pub fn validate_multipart_limits(&self) -> Result<(), VtopError> {
        if self.multipart_max_parallelism > MAX_SEMAPHORE_PERMITS {
            return Err(VtopError::Config(format!(
                "upload.multipart_max_parallelism = {} exceeds the maximum permits a \
                 semaphore can hold ({MAX_SEMAPHORE_PERMITS}); the value becomes a permit \
                 count and an oversized one panics at the first multipart upload",
                self.multipart_max_parallelism
            )));
        }
        Ok(())
    }

    /// Validate the per-transport tuning map (#480).
    ///
    /// On `UploadConfig` rather than inside `VtopConfig::validate`, because the
    /// engine's config file is not the only way an UploadConfig reaches
    /// `build_backend`: `vtopctl tier` reads one directly from its
    /// `--upload-config` file and never constructs a VtopConfig at all
    /// (review). While these checks lived only in the outer validate, a tier
    /// copy accepted an unknown transport name and silently ran on the legacy
    /// multipart defaults — the tuning recorded and applied by nothing.
    ///
    /// This validates the SHAPE. A knob the active transport cannot HONOUR is
    /// still refused at construction, because that needs the transport's
    /// `TuningSupport`, which lives in vtop-upload.
    ///
    /// Gated on the backend, like every other transport decision: only
    /// `s3_native` routes through the EgressTransport seam, so a benchmark
    /// matrix that varies the backend while carrying a transport knob must not
    /// be rejected here.
    pub fn validate_transports(&self) -> Result<(), VtopError> {
        // The operator ceilings first, and BEFORE the backend gate below (#481):
        // this method is the door both `VtopConfig::validate` and
        // `build_backend` cross, so a `vtopctl tier` copy's bare UploadConfig
        // is held to the same ceiling the engine's is. They are not gated on
        // the backend because a ceiling is not a transport knob — a zero cap or
        // a tuning block that contradicts the ceiling is a contradiction in the
        // file whichever backend reads it.
        self.validate_operator_ceilings()?;
        if self.backend != "s3_native" {
            return Ok(());
        }
        // The EFFECTIVE transport is validated, not the raw config value: a
        // non-empty VTOP_S3_TRANSPORT overrides the config file (the same
        // precedence config_from_upload applies), so an older binary run
        // against a newer config while forcing a transport it does have must
        // not be rejected for the config value it will never use — and
        // conversely a bad override is caught at load rather than at first
        // upload (review).
        let effective_transport = self.effective_transport();
        if !BUILTIN_TRANSPORTS.contains(&effective_transport.as_str()) {
            return Err(VtopError::Config(format!(
                "upload.transport {:?} is not a known transport; valid transports are: {}",
                effective_transport,
                BUILTIN_TRANSPORTS.join(", ")
            )));
        }
        for (name, tuning) in &self.transports {
            // The key must be a registered transport, named from the same
            // list — not at first upload (#480).
            if !BUILTIN_TRANSPORTS.contains(&name.as_str()) {
                return Err(VtopError::Config(format!(
                    "upload.transports has an unknown transport {name:?}; valid transports are: {}",
                    BUILTIN_TRANSPORTS.join(", ")
                )));
            }
            // Redundancy exists as a slot but is implemented nowhere yet.
            if tuning.redundancy != RedundancyPolicy::None {
                return Err(VtopError::Config(format!(
                    "upload.transports.{name}.redundancy is not implemented on either \
                     transport path; only 'none' is accepted"
                )));
            }
            // A configured numeric knob must be positive — zero is a mistake a
            // silent acceptance would hide.
            if tuning.target_rate_bytes_per_second == Some(0) {
                return Err(VtopError::Config(format!(
                    "upload.transports.{name}.target_rate_bytes_per_second must be > 0"
                )));
            }
            if tuning.max_concurrency == Some(0) {
                return Err(VtopError::Config(format!(
                    "upload.transports.{name}.max_concurrency must be > 0"
                )));
            }
            if tuning.part_size_bytes == Some(0) {
                return Err(VtopError::Config(format!(
                    "upload.transports.{name}.part_size_bytes must be > 0"
                )));
            }
            if tuning.parts_in_flight == Some(0) {
                return Err(VtopError::Config(format!(
                    "upload.transports.{name}.parts_in_flight must be > 0"
                )));
            }
            if let Some(parts) = tuning.parts_in_flight {
                if parts > MAX_PARTS_IN_FLIGHT {
                    return Err(VtopError::Config(format!(
                        "upload.transports.{name}.parts_in_flight = {parts} exceeds the \
                         {MAX_PARTS_IN_FLIGHT} parts S3 allows in one multipart upload; the \
                         value becomes a semaphore's permit count, and an oversized one \
                         panics at the first upload instead of failing here"
                    )));
                }
            }
            // A knob on a transport that is not the active one cannot appear to
            // be in effect while doing nothing (#480).
            if name != &effective_transport && !tuning.is_empty() {
                return Err(VtopError::Config(format!(
                    "upload.transports.{name} is tuned, but the active transport is \
                     {effective_transport:?}; tuning a transport that is not selected \
                     would appear to be in effect while doing nothing"
                )));
            }
        }
        Ok(())
    }

    /// The upload-side half of the operator ceilings (#481): the values
    /// themselves, and every `upload.transports.*.max_concurrency` against
    /// `max_concurrency_ceiling`. The batching half (`max_concurrent_batches`,
    /// `adaptive_width.min_width`) lives in [`VtopConfig::validate`], because
    /// batching is not part of an UploadConfig and a tier copy has no batches.
    ///
    /// Zeros are refused rather than reinterpreted. A zero rate cap would pace
    /// every body forever — an engine that silently uploads nothing — and a
    /// zero concurrency ceiling would refuse every `max_concurrent_batches`,
    /// which must itself be positive. Neither can mean "disabled": unset is
    /// how a ceiling is disabled.
    pub fn validate_operator_ceilings(&self) -> Result<(), VtopError> {
        if let Some(rate) = self.max_egress_bytes_per_second {
            if rate < MIN_EGRESS_BYTES_PER_SECOND {
                return Err(VtopError::Config(format!(
                    "upload.max_egress_bytes_per_second = {rate} is below the \
                     {MIN_EGRESS_BYTES_PER_SECOND} bytes/second minimum: a zero cap would pace \
                     every upload forever, and one this low cannot finish a request within its \
                     own deadline. Omit the field to leave egress uncapped"
                )));
            }
        }
        let Some(ceiling) = self.max_concurrency_ceiling else {
            return Ok(());
        };
        if ceiling == 0 {
            return Err(VtopError::Config(
                "upload.max_concurrency_ceiling must be > 0: a ceiling of zero admits no upload \
                 at all, and batching.max_concurrent_batches must itself be at least 1. Omit the \
                 field to leave concurrency to batching.max_concurrent_batches"
                    .into(),
            ));
        }
        for (name, tuning) in &self.transports {
            if let Some(width) = tuning.max_concurrency {
                if width > ceiling {
                    return Err(VtopError::Config(format!(
                        "upload.transports.{name}.max_concurrency = {width} exceeds \
                         upload.max_concurrency_ceiling = {ceiling}; the ceiling is an operator \
                         maximum that tuning cannot raise"
                    )));
                }
            }
        }
        Ok(())
    }

    /// The upload concurrency ceiling the ENGINE should use: the active tuning's
    /// `max_concurrency` narrowing `batching.max_concurrent_batches` by minimum
    /// (#480). Backend-gated through [`active_egress_tuning`](Self::active_egress_tuning),
    /// so a stray tuning block on a non-`s3_native` backend leaves the batch
    /// ceiling unchanged rather than silently altering the global pipeline.
    pub fn resolved_upload_ceiling(&self, batching_max_concurrent_batches: usize) -> usize {
        match self.active_egress_tuning().max_concurrency {
            Some(width) => width.min(batching_max_concurrent_batches),
            None => batching_max_concurrent_batches,
        }
    }
}
fn default_region() -> String {
    "us-east-1".to_string()
}
fn default_command_timeout_seconds() -> u64 {
    300
}
fn default_request_timeout_seconds() -> u64 {
    300
}
fn default_request_min_bytes_per_second() -> u64 {
    4 * 1024
}
fn default_command_max_output_bytes() -> usize {
    1024 * 1024
}
fn default_true() -> bool {
    true
}
fn default_multipart_part_size_bytes() -> u64 {
    8 * 1024 * 1024
}
fn default_multipart_threshold_bytes() -> u64 {
    8 * 1024 * 1024
}
fn default_multipart_max_parallelism() -> usize {
    4
}
fn default_multipart_abandon_after_secs() -> u64 {
    24 * 60 * 60
}
fn default_multipart_part_attempts() -> u32 {
    3
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitioningConfig {
    #[serde(default = "default_template")]
    pub template: String,
    /// Which clock picks an object's time partition (`{yyyy}`..`{hh}`) (#559).
    #[serde(default)]
    pub time_source: PartitionTime,
}

impl Default for PartitioningConfig {
    fn default() -> Self {
        Self {
            template: default_template(),
            time_source: PartitionTime::default(),
        }
    }
}

/// Which clock picks an object's time partition (#559).
///
/// Partitions used to come from the wall clock at upload, after compression
/// and checksumming: a batch sealed at 12:59 and uploaded at 13:00 was filed
/// under hour 13, and a backlog drain or a replay filed old events under the
/// hour it happened to be uploaded in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionTime {
    /// When the batch was sealed: fixed before any upload work, so retries
    /// within a batch and slow uploads do not move it. Late data and replays
    /// land in the hour they were SEALED in.
    #[default]
    Seal,
    /// The earliest record time the source reported (Kafka message
    /// timestamps). A batch whose source reports no record time falls back to
    /// its seal time. Late data lands in the hour it HAPPENED in, which can be
    /// a partition a downstream reader has already processed.
    Event,
}

fn default_template() -> String {
    crate::partitioning::DEFAULT_TEMPLATE.to_string()
}

/// What `upload.require_strong_verification: false` costs, in the words the
/// startup log and `vtopctl validate` both print (#629). Before this, the only
/// sign of the opt-out was a WARN per batch, so an engine left in lab mode in
/// production said nothing until traffic flowed, and then said it among the
/// INFO lines.
pub const SIZE_ONLY_VERIFICATION_WARNING: &str =
    "upload.require_strong_verification is false: a batch the object store can only \
     confirm by size and existence is committed as verified, so this engine accepts \
     same-size corruption (a corrupted or replaced object of the recorded size is \
     archived and its source progress committed). Set \
     upload.require_strong_verification: true unless this is a lab or a backend \
     with no content digest";

/// Said on every start and by `vtopctl validate` while `manifest.write_version`
/// is `"0.3"` (#743): the deprecation notice the compatibility policy asks
/// for where a deprecated config value is used. What the engine does, why
/// the value is deprecated, what to do, and until when it keeps working.
pub const MANIFEST_03_DEPRECATION_WARNING: &str =
    "manifest.write_version is \"0.3\", which is deprecated since v0.12.0 (the default is now \
     \"0.4\"): new manifests are still written as version 0.3, without verification_plan, and \
     every release reads them. Once every engine, vtopctl scrub and auditor that reads this \
     archive runs v0.8.0 or later, remove the key or set \"0.4\"; keep \"0.3\" only while a \
     reader on v0.7.0 or earlier remains, since those report a 0.4 manifest as tampered. \
     \"0.3\" stays accepted through 1.x and is removed no earlier than 2.0";

/// Said on every start and by `vtopctl validate` when a file source deletes
/// on the quiet period alone where it cannot check for open writers (#619).
pub const DELETE_WITHOUT_OPEN_CHECK_WARNING: &str =
    "sources.file.delete_without_open_check is true: where the engine cannot check that \
     no process holds a file open (a platform other than Linux, an NFS or FUSE mount, a \
     file another user owns while the engine lacks CAP_LEASE), delete_after_commit deletes \
     a fully archived file on delete_quiet_seconds alone, and a writer that still holds it \
     open loses every line it writes after. Set it to false to keep such files instead";

/// Whether a `bootstrap.servers` entry names a loopback host: `localhost`,
/// or a loopback IP literal, with an optional `scheme://` and `:port`. A
/// hostname that merely resolves to loopback is not recognised, so a link to
/// it is warned about: the warning errs towards being said.
fn is_loopback_bootstrap(server: &str) -> bool {
    let server = server.trim();
    let server = server.split_once("://").map_or(server, |(_, rest)| rest);
    let host = if let Some(rest) = server.strip_prefix('[') {
        rest.split_once(']').map_or(rest, |(host, _)| host)
    } else if server.matches(':').count() > 1 {
        // A bare IPv6 literal: its colons are not a port separator.
        server
    } else {
        server.split_once(':').map_or(server, |(host, _)| host)
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// The warning for a Kafka source link that crosses the network unencrypted
/// (#732, A2): `security_protocol` unset (librdkafka's default is plaintext),
/// `plaintext` or `sasl_plaintext`, with a bootstrap server off loopback. A
/// link on loopback alone stays quiet: nothing crosses a network.
pub fn kafka_plaintext_warning(kafka: &KafkaSourceConfig) -> Option<String> {
    if !kafka.enabled {
        return None;
    }
    let protocol = kafka
        .security_protocol
        .as_deref()
        .map(|protocol| protocol.trim().to_ascii_lowercase());
    let (named, sasl) = match protocol.as_deref() {
        None => ("unset, so librdkafka's default `plaintext`", false),
        Some("plaintext") => ("`plaintext`", false),
        Some("sasl_plaintext") => ("`sasl_plaintext`", true),
        // `ssl`, `sasl_ssl`, and anything librdkafka will refuse itself.
        Some(_) => return None,
    };
    let remote: Vec<&str> = kafka
        .bootstrap_servers
        .iter()
        .map(String::as_str)
        .filter(|server| !is_loopback_bootstrap(server))
        .collect();
    if remote.is_empty() {
        return None;
    }
    Some(format!(
        "sources.kafka.security_protocol is {named}, and bootstrap server(s) {servers} are not \
         on loopback: the records the engine reads{sasl} cross the network unencrypted, and \
         the broker is not authenticated. The engine connects anyway. Set \
         sources.kafka.security_protocol to {fix} and ssl_ca_location to the CA that signed \
         the brokers' certificates",
        servers = remote.join(", "),
        sasl = if sasl { ", and the SASL exchange," } else { "" },
        fix = if sasl {
            "`sasl_ssl`"
        } else {
            "`ssl` (`sasl_ssl` with SASL)"
        },
    ))
}

impl VtopConfig {
    /// Settings that are valid but unsafe enough to say so on every start
    /// and in `vtopctl validate` (#629). Never a reason to refuse: each one
    /// is an explicit, documented opt-out.
    pub fn warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();
        if !self.upload.require_strong_verification {
            let mut w = SIZE_ONLY_VERIFICATION_WARNING.to_string();
            if !self.checksum.algorithm.is_enabled() {
                // With no digest at all, the weak path is not a fallback
                // for an awkward backend: it is every batch.
                w.push_str(
                    "; checksum.algorithm is none, so EVERY batch is verified by size alone",
                );
            }
            warnings.push(w);
        }
        if self.sources.file.as_ref().is_some_and(|file| {
            file.enabled && file.delete_after_commit && file.delete_without_open_check
        }) {
            warnings.push(DELETE_WITHOUT_OPEN_CHECK_WARNING.to_string());
        }
        if let Some(warning) = self
            .sources
            .kafka
            .as_ref()
            .and_then(kafka_plaintext_warning)
        {
            warnings.push(warning);
        }
        // The default is 0.4 (#743), so 0.3 here is the operator's setting.
        if self.manifest.write_version == ManifestWriteVersion::V0_3 {
            warnings.push(MANIFEST_03_DEPRECATION_WARNING.to_string());
        }
        for unknown in crate::partitioning::unknown_placeholders(&self.upload.bucket) {
            warnings.push(format!(
                "upload.bucket {:?} has the unknown placeholder {{{unknown}}}, which stands for \
                 nothing: what it should keep apart goes into one bucket",
                self.upload.bucket
            ));
        }
        if let Some(used) = self.upload.rewritten_bucket() {
            warnings.push(format!(
                "upload.bucket {:?} is not a name the engine can write to; it writes to {used:?}. \
                 Set upload.bucket to {used:?}: nothing else changes",
                self.upload.bucket
            ));
        }
        warnings
    }

    /// How secret and ledger files are checked (#733): the override and the
    /// engine's name for the audit record of an override.
    pub fn secret_policy(&self) -> SecretPolicy {
        SecretPolicy {
            allow_loose: self.security.allow_loose_secret_permissions,
            engine: Some(self.engine.name.clone()),
        }
    }

    /// The state-store connection string, a `file:` reference checked under
    /// [`VtopConfig::secret_policy`].
    pub fn resolve_state_store(&self) -> Result<ResolvedStateStore, VtopError> {
        self.engine.state_store.resolve(&self.secret_policy())
    }

    /// Every file the config names that [`crate::secret_file`] checks,
    /// without reading any of them: the key files, the state-store secret
    /// file, and an inline SQLite ledger with its `-wal` and `-shm` files. A
    /// SQLite ledger named through `env:` or `file:` is checked when the
    /// engine opens it, since naming it here would mean reading the secret.
    pub fn secret_files(&self) -> Vec<SecretFile> {
        let mut files = Vec::new();
        if let Some(mac) = &self.manifest.mac {
            for key in &mac.keys {
                if let Ok((KeySourceKind::File, path)) = key.source() {
                    files.push(key.secret_file(path));
                }
            }
        }
        match &self.engine.state_store {
            StateStoreConfig::File(reference) if !reference.file.trim().is_empty() => {
                files.push(SecretFile::new(
                    SecretFileKind::StateStoreSecret,
                    "the state-store secret file",
                    reference.file.trim(),
                ));
            }
            StateStoreConfig::Inline(value) => {
                if let Some(database) = sqlite_ledger_file(value) {
                    files.extend(crate::secret_file::sqlite_files(&database));
                }
            }
            _ => {}
        }
        files
    }

    /// Load and validate config from a YAML file.
    pub fn from_path(path: &Path) -> Result<Self, VtopError> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| VtopError::Config(format!("reading {}: {e}", path.display())))?;
        let cfg = Self::from_yaml_str(&text)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Parse a YAML document without validating it, recording which keys it
    /// set in [`VtopConfig::configured_fields`] (#670).
    ///
    /// The typed parse runs first and alone decides acceptance and every
    /// error's text; presence is recorded only after it succeeded, so a refused
    /// file reads exactly as it did before presence was recorded.
    pub fn from_yaml_str(text: &str) -> Result<Self, VtopError> {
        // A newer `config_version` is refused first (#743): its other keys
        // may be ones this build cannot parse, and the version is the cause.
        crate::config_strict::check_declared_version(text)?;
        let mut cfg: VtopConfig = serde_yaml::from_str(text)?;
        cfg.configured_fields = crate::effective_config::present_keys(text);
        Ok(cfg)
    }

    /// Enforce invariants that cannot be expressed by the type system.
    pub fn validate(&self) -> Result<(), VtopError> {
        // Only the native S3 backend consumes it; the compatibility backends
        // are bounded by `command_timeout_seconds`.
        if self.upload.backend == "s3_native" && self.upload.request_timeout_seconds == 0 {
            return Err(VtopError::Config(
                "upload.request_timeout_seconds must be > 0".into(),
            ));
        }
        // Zero would divide a body by nothing: an attempt with no deadline.
        if self.upload.backend == "s3_native" && self.upload.request_min_bytes_per_second == 0 {
            return Err(VtopError::Config(
                "upload.request_min_bytes_per_second must be > 0: it is the slowest rate a \
                 request body may cross the link at, and zero would leave a body upload \
                 with no deadline at all"
                    .into(),
            ));
        }
        if self.engine.state_store_timeout_seconds == 0 {
            return Err(VtopError::Config(
                "engine.state_store_timeout_seconds must be > 0".into(),
            ));
        }
        if self.engine.ledger_prune_batch == 0 {
            return Err(VtopError::Config(
                "engine.ledger_prune_batch must be at least 1; unset \
                 engine.ledger_retention_days to disable pruning"
                    .into(),
            ));
        }

        self.engine.state_store.validate()?;
        self.validate_manifest_mac()?;
        if self
            .manifest_mac_key_env
            .as_deref()
            .is_some_and(|name| name.trim().is_empty())
        {
            return Err(VtopError::Config(
                "manifest_mac_key_env must name a non-empty environment variable".into(),
            ));
        }
        if let Some(k) = &self.sources.kafka {
            if k.enabled && k.enable_auto_commit {
                return Err(VtopError::Config(
                    "kafka.enable_auto_commit MUST be false: the engine commits offsets only after VERIFIED".into(),
                ));
            }
            if k.enabled && k.bootstrap_servers.is_empty() {
                return Err(VtopError::Config(
                    "kafka.bootstrap_servers must not be empty when kafka is enabled".into(),
                ));
            }
            k.validate_mutual_tls()?;
        }
        if self.upload.bucket.trim().is_empty() {
            return Err(VtopError::Config("upload.bucket must not be empty".into()));
        }
        self.upload.validate_bucket_name()?;
        // An unknown transport is refused HERE, at config load, not at first
        // upload (#479): the operator learns of a typo before a byte moves. The
        // valid set is named from BUILTIN_TRANSPORTS — the same list the
        // registry seeds from — so this message cannot drift from the arms.
        //
        // Only the s3_native backend routes through the EgressTransport seam
        // (review): mock, localfs and the command backends never consult the
        // transport in build_backend, so an irrelevant `upload.transport` or a
        // stale `VTOP_S3_TRANSPORT` must not reject their configuration — and a
        // benchmark matrix that varies the backend while carrying a transport
        // knob (recorded blank for non-s3_native runs) must not fail here.
        //
        // The EFFECTIVE transport is validated, not the raw config value: a
        // non-empty VTOP_S3_TRANSPORT overrides the config file (the same
        // precedence config_from_upload applies), so an older binary run against
        // a newer config while forcing a transport it does have must not be
        // rejected for the config value it will never use — and conversely a bad
        // override is caught here at load rather than at first upload (review).
        // Extracted, because `VtopConfig::validate` is NOT the only door
        // (review): `vtopctl tier` deserializes a bare UploadConfig from its
        // --upload-config file and goes straight to build_backend, so a typo
        // like `transports.tcp_tsl.part_size_bytes` was accepted there and the
        // copy ran on the legacy multipart defaults. The checks now live on
        // UploadConfig itself and every consumer runs them.
        self.upload.validate_transports()?;
        self.upload.validate_object_lock()?;
        self.upload.validate_server_side_encryption()?;
        if self.upload.multipart_part_size_bytes == 0 {
            return Err(VtopError::Config(
                "upload.multipart_part_size_bytes must be > 0".into(),
            ));
        }
        if self.upload.multipart_threshold_bytes == 0 {
            return Err(VtopError::Config(
                "upload.multipart_threshold_bytes must be > 0".into(),
            ));
        }
        if self.upload.multipart_max_parallelism == 0 {
            return Err(VtopError::Config(
                "upload.multipart_max_parallelism must be > 0".into(),
            ));
        }
        self.upload.validate_multipart_limits()?;
        // The legacy spelling reaches the SAME semaphore as the tuning knob
        // (MultipartUploadConfig::max_parallelism), so it carries the same
        // bound — but only where the bound MEANS something (review). The limit
        // is S3's 10,000 parts per upload, which is a property of S3 and not of
        // the semaphore: a mock or localfs backend has no such part limit, and
        // rejecting its config against an S3 number would break configurations
        // that were valid before this check existed. Every other transport
        // decision in this file is backend-gated for the same reason; this one
        // was not, and that was an over-reach.
        if self.upload.backend == "s3_native"
            && self.upload.multipart_max_parallelism > MAX_PARTS_IN_FLIGHT
        {
            return Err(VtopError::Config(format!(
                "upload.multipart_max_parallelism = {} exceeds the {MAX_PARTS_IN_FLIGHT} parts                  S3 allows in one multipart upload; the value becomes a semaphore's permit                  count, and an oversized one panics at the first upload instead of failing here",
                self.upload.multipart_max_parallelism
            )));
        }
        if self.upload.multipart_abandon_after_secs == 0 {
            return Err(VtopError::Config(
                "upload.multipart_abandon_after_secs must be > 0".into(),
            ));
        }
        if self.upload.multipart_part_attempts == 0 {
            return Err(VtopError::Config(
                "upload.multipart_part_attempts must be at least 1: it counts the first \
                 request for a part as well as its retries"
                    .into(),
            ));
        }
        if matches!(self.upload.backend.as_str(), "awscli" | "s3cmd" | "minio") {
            let binary = self
                .upload
                .command_binary
                .as_deref()
                .filter(|path| !path.trim().is_empty())
                .ok_or_else(|| {
                    VtopError::Config(format!(
                        "upload.command_binary must be an explicit absolute path for the {} backend",
                        self.upload.backend
                    ))
                })?;
            if !Path::new(binary).is_absolute() {
                return Err(VtopError::Config(
                    "upload.command_binary must be an absolute path; PATH lookup is forbidden"
                        .into(),
                ));
            }
            if self.upload.command_timeout_seconds == 0 {
                return Err(VtopError::Config(
                    "upload.command_timeout_seconds must be > 0".into(),
                ));
            }
            if self.upload.command_max_output_bytes == 0 {
                return Err(VtopError::Config(
                    "upload.command_max_output_bytes must be > 0".into(),
                ));
            }
            for name in &self.upload.command_env_allowlist {
                if name.trim().is_empty() || name.contains('=') {
                    return Err(VtopError::Config(
                        "upload.command_env_allowlist entries must be non-empty environment-variable names"
                            .into(),
                    ));
                }
            }
        }

        // Batching limits must be positive, or the engine would seal degenerate
        // (empty/one-record) batches or never bound memory sensibly.
        // A zero idle interval is a busy-wait, not a fast engine. With no data
        // available, `cycle_had_data` stays false and the loop takes a
        // Duration::ZERO backoff every iteration — re-running source discovery
        // and reads as fast as the CPU allows, pinning a core for no throughput.
        // File and syslog adapters return immediately at EOF, so they hit this
        // even without a broker involved.
        if self.batching.idle_poll_interval_ms == 0 {
            return Err(VtopError::Config(
                "batching.idle_poll_interval_ms must be > 0: zero busy-waits on an idle source \
                 instead of backing off"
                    .into(),
            ));
        }
        // The operator ceiling is ABOVE the knob (#481): today
        // max_concurrent_batches is its own ceiling, so there was nothing for
        // an operator to lock. Checked BEFORE the floor's own range check
        // below, so a contradiction with the ceiling is reported as one —
        // naming the ceiling — rather than as some other bound it also breaks.
        if let Some(ceiling) = self.upload.max_concurrency_ceiling {
            // The floor cannot defeat the ceiling. A minimum width is a value
            // below which the flow refuses to yield, so a floor above the
            // ceiling would be a way to run wider than the operator allowed.
            // First, and by name: it is the defeat mechanism the ceiling
            // exists to close.
            if self.batching.adaptive_width.min_width > ceiling {
                return Err(VtopError::Config(format!(
                    "batching.adaptive_width.min_width = {} exceeds \
                     upload.max_concurrency_ceiling = {ceiling}; a floor above the ceiling would \
                     hold the width above the operator's maximum",
                    self.batching.adaptive_width.min_width
                )));
            }
            // Both numbers are named, because the fix is a choice between them
            // and the operator must see which is which.
            if self.batching.max_concurrent_batches > ceiling {
                return Err(VtopError::Config(format!(
                    "batching.max_concurrent_batches = {} exceeds \
                     upload.max_concurrency_ceiling = {ceiling}; the ceiling is an operator \
                     maximum that configuration cannot raise",
                    self.batching.max_concurrent_batches
                )));
            }
        }
        if self.batching.adaptive_width.min_width == 0
            || self.batching.adaptive_width.min_width > self.batching.max_concurrent_batches
        {
            return Err(VtopError::Config(format!(
                "batching.adaptive_width.min_width must be between 1 and \
                 batching.max_concurrent_batches ({}): it is the floor the width controller \
                 backs off to, checked whether or not the controller is enabled — a config is \
                 valid whole, not knob by knob",
                self.batching.max_concurrent_batches
            )));
        }
        // The adaptive floor cannot exceed the RESOLVED upload ceiling (#480):
        // if the active transport's max_concurrency narrows the ceiling below
        // min_width, the width controller would silently clamp the floor and the
        // operator's "never below N" promise would be broken. Refuse the
        // contradiction, naming both. (resolved_upload_ceiling is backend-gated,
        // so for a non-s3_native backend or no tuning it equals
        // max_concurrent_batches, already checked above — no double rejection.)
        let resolved_ceiling = self
            .upload
            .resolved_upload_ceiling(self.batching.max_concurrent_batches);
        if self.batching.adaptive_width.min_width > resolved_ceiling {
            return Err(VtopError::Config(format!(
                "batching.adaptive_width.min_width ({}) exceeds the resolved upload concurrency \
                 ceiling ({}): the active transport's max_concurrency narrows the ceiling below \
                 the floor, so adaptive width could never honour the floor",
                self.batching.adaptive_width.min_width, resolved_ceiling
            )));
        }
        if self.batching.max_concurrent_batches == 0 {
            return Err(VtopError::Config(
                "batching.max_concurrent_batches must be > 0: zero would flush nothing".into(),
            ));
        }
        if self.batching.max_records == 0 {
            return Err(VtopError::Config("batching.max_records must be > 0".into()));
        }
        if self.batching.max_bytes == 0 {
            return Err(VtopError::Config("batching.max_bytes must be > 0".into()));
        }
        if self.engine.work_retention_seconds == 0 {
            return Err(VtopError::Config(
                "engine.work_retention_seconds must be > 0".into(),
            ));
        }
        if self.engine.work_max_bytes == 0 {
            return Err(VtopError::Config(
                "engine.work_max_bytes must be > 0".into(),
            ));
        }

        // An enabled file/syslog source with no paths silently does nothing.
        if let Some(f) = &self.sources.file {
            if f.enabled && f.paths.iter().all(|p| p.trim().is_empty()) {
                return Err(VtopError::Config(
                    "sources.file is enabled but has no (non-empty) paths".into(),
                ));
            }
        }
        if let Some(s) = &self.sources.syslog_spool {
            if s.enabled && s.paths.iter().all(|p| p.trim().is_empty()) {
                return Err(VtopError::Config(
                    "sources.syslog_spool is enabled but has no (non-empty) paths".into(),
                ));
            }
        }
        Ok(())
    }

    /// The `manifest.mac` rules that need no key material (#685), checked
    /// at load. [`VtopConfig::resolve_manifest_keyring`] checks them again,
    /// so a config built in code cannot skip them.
    fn validate_manifest_mac(&self) -> Result<(), VtopError> {
        let Some(mac) = &self.manifest.mac else {
            return Ok(());
        };
        if self.manifest_mac_key_env.is_some() {
            return Err(VtopError::Config(
                "manifest.mac and manifest_mac_key_env are both set; use one. To keep the \
                 manifest_mac_key_env key, list it in manifest.mac.keys with legacy: true"
                    .into(),
            ));
        }
        if self.manifest.write_version != ManifestWriteVersion::V0_4 {
            return Err(VtopError::Config(format!(
                "manifest.mac needs manifest.write_version: \"0.4\" (it is \"{}\"): a key id \
                 can only be recorded in a version 0.4 manifest; a 0.3 reader drops unknown \
                 fields and would report the manifest as tampered",
                self.manifest.write_version
            )));
        }
        for key in &mac.keys {
            crate::manifest::keyring::validate_key_id(&key.id)
                .map_err(|why| VtopError::Config(format!("manifest.mac.keys: {why}")))?;
            key.source()?;
        }
        for id in &mac.retired {
            crate::manifest::keyring::validate_key_id(id)
                .map_err(|why| VtopError::Config(format!("manifest.mac.retired: {why}")))?;
        }
        mac.unresolved_keyring().map(drop)
    }

    /// The startup line naming the manifest keys by id and source kind
    /// (#685), from the config alone: no variable or file is read, and no
    /// value or variable name is printed.
    pub fn manifest_key_summary(&self) -> String {
        let shape = match (&self.manifest.mac, &self.manifest_mac_key_env) {
            (Some(mac), _) => mac.unresolved_keyring(),
            (None, Some(_)) => {
                ManifestMacKey::from_hex(&"00".repeat(32)).map(ManifestKeyring::single)
            }
            (None, None) => Ok(ManifestKeyring::default()),
        };
        match shape {
            Ok(keyring) => keyring.summary(),
            Err(e) => format!("manifest MAC: invalid configuration ({e})"),
        }
    }

    /// Resolve the manifest keys (#685): `manifest.mac`, the
    /// `manifest_mac_key_env` shorthand (one key, writing no id), or none. A
    /// configured key that is missing or malformed is a hard startup error,
    /// never a silent downgrade to unsigned manifests; the error names the
    /// variable or file, never its value.
    pub fn resolve_manifest_keyring(&self) -> Result<ManifestKeyring, VtopError> {
        self.validate_manifest_mac()?;
        let policy = self.secret_policy();
        if let Some(mac) = &self.manifest.mac {
            let keys = mac
                .keys
                .iter()
                .map(|k| {
                    Ok(KeyringKey {
                        id: k.id.clone(),
                        key: k.resolve(&policy)?,
                        source: k.source()?.0,
                        legacy: k.legacy,
                    })
                })
                .collect::<Result<Vec<_>, VtopError>>()?;
            return ManifestKeyring::new(&mac.active, keys, mac.retired.clone());
        }
        let Some(name) = self.manifest_mac_key_env.as_deref() else {
            return Ok(ManifestKeyring::default());
        };
        let name = name.trim();
        if name.is_empty() {
            return Err(VtopError::Config(
                "manifest_mac_key_env must name a non-empty environment variable".into(),
            ));
        }
        let value = std::env::var(name).map_err(|_| {
            VtopError::Config(format!(
                "manifest MAC key environment variable {name} is missing or not valid Unicode"
            ))
        })?;
        ManifestMacKey::from_hex(value.trim()).map(ManifestKeyring::single)
    }
}

/// A single configured stream mapping from `streams.yaml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamConfig {
    /// Override the global checksum for this stream. The strong-verification
    /// floor stays global and cannot be lowered by a stream.
    #[serde(default)]
    pub checksum: Option<StreamChecksumConfig>,
    /// Keys this entry set in `streams.yaml` (#670), filled in by
    /// [`StreamsConfig::from_path`] / [`StreamsConfig::from_yaml_str`]. Key
    /// names only; never serialized.
    #[serde(skip)]
    pub configured_fields: std::collections::BTreeSet<String>,
    pub source_name: String,
    pub source_type: SourceType,
    pub format: TelemetryFormat,
    #[serde(default = "default_tenant")]
    pub tenant: String,
    /// Optional rename used in the object storage path (e.g. app_events -> app).
    #[serde(default)]
    pub s3_source_name: Option<String>,
    #[serde(default)]
    pub retention_class: Option<String>,
}

/// A stream's own `checksum` block (#669). The shape mirrors the global
/// [`ChecksumConfig`], but `algorithm` is required and no other key is
/// accepted: an empty block or a misspelled key would otherwise read as an
/// explicit sha256 override of the global algorithm (#480: a misspelled
/// knob fails loudly). Omit the block, or set it to null, to inherit.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct StreamChecksumConfig {
    pub algorithm: ChecksumAlgorithm,
}

/// Resolve the algorithm at the point a new batch is written. Recovery and
/// scrub instead use the algorithm persisted in that batch's manifest.
pub fn effective_algorithm(
    config: &VtopConfig,
    stream: Option<&StreamConfig>,
) -> ChecksumAlgorithm {
    stream
        .and_then(|stream| stream.checksum.as_ref())
        .map_or(config.checksum.algorithm, |checksum| checksum.algorithm)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamsConfig {
    pub streams: Vec<StreamConfig>,
}

impl StreamsConfig {
    /// Validate cross-file invariants before any source or store is opened.
    ///
    /// A stream cannot lower the global strong-verification floor (#669): an
    /// explicit per-stream `checksum.algorithm: none` while
    /// `upload.require_strong_verification` is on is refused here, naming the
    /// stream. A stream that merely inherits the global algorithm is judged
    /// exactly as before this setting existed. Only applied entries are
    /// judged ([`StreamsConfig::applied`]): a shadowed one never runs.
    pub fn validate(&self, config: &VtopConfig) -> Result<(), VtopError> {
        for stream in self.applied() {
            let lowers_floor = stream
                .checksum
                .as_ref()
                .is_some_and(|checksum| !checksum.algorithm.is_enabled());
            if lowers_floor && config.upload.require_strong_verification {
                return Err(VtopError::Config(format!(
                    "stream {:?}: checksum.algorithm is none but upload.require_strong_verification is true",
                    stream.source_name
                )));
            }
        }
        Ok(())
    }

    /// Global warnings with stream overrides accounted for, followed by each
    /// applied stream's explicit opt-out. Existing configurations keep their
    /// old text.
    pub fn warnings(&self, config: &VtopConfig) -> Vec<String> {
        let mut warnings = config.warnings();
        if !config.checksum.algorithm.is_enabled()
            && self
                .applied()
                .any(|stream| effective_algorithm(config, Some(stream)).is_enabled())
        {
            for warning in &mut warnings {
                *warning = warning.replace(
                    "EVERY batch is verified by size alone",
                    "every batch inheriting the global algorithm is verified by size alone",
                );
            }
        }
        warnings.extend(
            self.applied()
                .filter(|stream| {
                    stream.checksum.is_some()
                        && !effective_algorithm(config, Some(stream)).is_enabled()
                })
                .map(|stream| {
                    format!(
                        "stream {:?}: checksum.algorithm is none, so EVERY batch of this \
                         stream is verified by size alone; same-size corruption is not detected",
                        stream.source_name
                    )
                }),
        );
        warnings.extend(self.tenants_in_one_bucket(config));
        warnings
    }

    /// Configured tenants whose names differ and whose bucket is the same,
    /// where `{tenant}` in `upload.bucket` is there to keep them apart.
    fn tenants_in_one_bucket(&self, config: &VtopConfig) -> Vec<String> {
        if !config.upload.bucket.contains("{tenant}") {
            return Vec::new();
        }
        let mut by_bucket: BTreeMap<String, BTreeSet<&str>> = BTreeMap::new();
        let streams = self.applied().map(|stream| stream.tenant.as_str());
        for tenant in streams.chain([config.engine.tenant.as_str()]) {
            let bucket = sanitize_bucket(&config.upload.bucket.replace("{tenant}", tenant));
            by_bucket.entry(bucket).or_default().insert(tenant);
        }
        by_bucket
            .into_values()
            .filter(|tenants| tenants.len() > 1)
            .map(|tenants| {
                format!(
                    "tenants {tenants:?} can be archived into the same bucket: a bucket name has only \
                     lower case letters, digits and single dashes, and these names differ in \
                     nothing else. Rename a tenant if upload.bucket is to keep them apart"
                )
            })
            .collect()
    }

    pub fn from_path(path: &Path) -> Result<Self, VtopError> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| VtopError::Config(format!("reading {}: {e}", path.display())))?;
        Self::from_yaml_str(&text)
    }

    /// Parse a `streams.yaml` document, recording which keys each stream set
    /// in its [`StreamConfig::configured_fields`] (#670). As for
    /// [`VtopConfig::from_yaml_str`], the typed parse alone decides acceptance
    /// and error text.
    pub fn from_yaml_str(text: &str) -> Result<Self, VtopError> {
        let mut streams: StreamsConfig = serde_yaml::from_str(text)?;
        let present = crate::effective_config::present_keys(text);
        for (index, stream) in streams.streams.iter_mut().enumerate() {
            stream.configured_fields = crate::effective_config::stream_keys(&present, index);
        }
        Ok(streams)
    }

    /// Find the stream definition that matches a discovered source name.
    /// The entries the engine applies: the first per `source_name`, as
    /// [`StreamsConfig::lookup`] resolves them. A later entry with the same
    /// name is shadowed and never used (#670 lists it as shadowed).
    pub fn applied(&self) -> impl Iterator<Item = &StreamConfig> {
        let mut seen = std::collections::HashSet::new();
        self.streams
            .iter()
            .filter(move |s| seen.insert(s.source_name.as_str()))
    }

    pub fn lookup(&self, source_name: &str) -> Option<&StreamConfig> {
        self.streams.iter().find(|s| s.source_name == source_name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #629: the size-only opt-out is a warning, never an error, and the
    /// warning names its consequence and the key that turns it off.
    #[test]
    fn size_only_verification_is_warned_about_not_refused() {
        let yaml = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources: {}
upload:
  bucket: telemetry-data
"#;
        let strong: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(
            strong.warnings().is_empty(),
            "the default is strong verification and warns about nothing: {:?}",
            strong.warnings()
        );

        let mut weak = strong.clone();
        weak.upload.require_strong_verification = false;
        weak.validate().expect("the opt-out stays valid config");
        let warnings = weak.warnings();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains("accepts same-size corruption")
                && warnings[0].contains("upload.require_strong_verification"),
            "{}",
            warnings[0]
        );
        assert!(!warnings[0].contains("EVERY batch"), "{}", warnings[0]);

        weak.checksum.algorithm = ChecksumAlgorithm::None;
        assert!(
            weak.warnings()[0].contains("EVERY batch"),
            "with checksums off every batch is size-only: {:?}",
            weak.warnings()
        );
    }

    /// A bucket name the engine does not write to as it is written is
    /// refused where it can name another bucket, and warned about otherwise.
    #[test]
    fn a_bucket_name_is_not_rewritten_in_silence() {
        let with = |backend: &str, bucket: &str| {
            let mut config: VtopConfig = serde_yaml::from_str(
                "engine: {name: e, state_store: \"sqlite::memory:\", work_dir: /tmp/w}\n\
                 batching: {}\ncompression: {}\nsources: {}\nupload: {bucket: b}\n",
            )
            .unwrap();
            config.upload.backend = backend.into();
            config.upload.bucket = bucket.into();
            config
        };
        for (written, used) in [
            ("logs.example.com", "logs-example-com"),
            ("acme--logs", "acme-logs"),
            ("logs.{format}", "logs-{format}"),
            ("a--{tenant}.{format}", "a-{tenant}-{format}"),
            (
                "arn:aws:s3:eu-west-1:111122223333:accesspoint/logs",
                "arn-aws-s3-eu-west-1-111122223333-accesspoint-logs",
            ),
        ] {
            let refused = with("s3_native", written).validate().unwrap_err();
            let refused = refused.to_string();
            assert!(
                refused.contains(&format!("{written:?}")) && refused.contains(&format!("{used:?}")),
                "names both: {refused}"
            );
            // A directory of a local archive: said, not refused.
            let local = with("localfs", written);
            local.validate().unwrap();
            assert!(local.warnings()[0].contains(&format!("{used:?}")));
        }
        // A new bucket cannot have such a name.
        for (written, used) in [
            ("Telemetry_CEF", "telemetry-cef"),
            ("T_{format}", "t-{format}"),
        ] {
            let config = with("s3_native", written);
            config.validate().unwrap();
            let warnings = config.warnings();
            assert_eq!(warnings.len(), 1, "{warnings:?}");
            assert!(warnings[0].contains(&format!("{used:?}")), "{warnings:?}");
        }
        // A misspelled placeholder puts every tenant into one bucket.
        let warnings = with("s3_native", "logs-{Tenant}").warnings();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("{Tenant}"), "{warnings:?}");
        for name in [
            "{source}-{yyyy}{mm}{dd}{hh}-{retention_class}",
            "telemetry-data",
            "telemetry-{format}",
            "{tenant}",
            "{tenant}-{format}-1",
        ] {
            let config = with("s3_native", name);
            config.validate().unwrap();
            assert!(config.warnings().is_empty(), "{:?}", config.warnings());
        }
    }

    /// Tenants that `{tenant}` in the bucket's name cannot keep apart.
    #[test]
    fn tenants_that_share_a_bucket_are_named() {
        let mut config: VtopConfig = serde_yaml::from_str(
            "engine: {name: e, tenant: acme_eu, state_store: \"sqlite::memory:\", work_dir: /tmp/w}\n\
             batching: {}\ncompression: {}\nsources: {}\nupload: {bucket: \"logs-{tenant}\"}\n",
        )
        .unwrap();
        let streams: StreamsConfig = serde_yaml::from_str(
            "streams:\n\
             - {source_name: a, source_type: file, tenant: acme.eu, format: jsonl}\n\
             - {source_name: b, source_type: file, tenant: other, format: jsonl}\n\
             - {source_name: c, source_type: file, tenant: other, format: jsonl}\n",
        )
        .unwrap();
        let warnings = streams.warnings(&config);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains("acme.eu") && warnings[0].contains("acme_eu"),
            "{warnings:?}"
        );
        assert!(!warnings[0].contains("other"), "{warnings:?}");
        config.upload.bucket = "logs".into();
        assert!(streams.warnings(&config).is_empty());
    }

    /// #619: deleting on the quiet period alone, where no open-file check is
    /// possible, is an opt-out from a data-loss guard, so it is said on every
    /// start - and only when it can delete anything.
    #[test]
    fn deleting_without_an_open_check_is_warned_about() {
        let yaml = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources:
  file:
    enabled: true
    paths: ["/var/log/app/*.log"]
    delete_after_commit: true
upload:
  bucket: telemetry-data
"#;
        let mut cfg: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        let file = cfg.sources.file.as_ref().unwrap();
        assert!(
            !file.delete_without_open_check,
            "the default keeps a file no open-file check can clear"
        );
        assert!(cfg.warnings().is_empty(), "{:?}", cfg.warnings());
        cfg.sources.file.as_mut().unwrap().delete_without_open_check = true;
        cfg.validate().expect("the opt-out stays valid config");
        assert_eq!(
            cfg.warnings(),
            vec![DELETE_WITHOUT_OPEN_CHECK_WARNING.to_string()]
        );
        cfg.sources.file.as_mut().unwrap().delete_after_commit = false;
        assert!(
            cfg.warnings().is_empty(),
            "nothing is deleted, so nothing to warn about: {:?}",
            cfg.warnings()
        );
    }

    /// #669: a stream's own algorithm wins, else the global one; only an
    /// explicit per-stream `none` is refused under the strong floor, and with
    /// the floor off it is a warning naming the stream.
    #[test]
    fn stream_checksum_resolves_and_cannot_lower_the_floor() {
        let yaml = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources: {}
upload:
  bucket: telemetry-data
checksum:
  algorithm: blake3
"#;
        let mut cfg: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        let streams: StreamsConfig = serde_yaml::from_str(
            r#"
streams:
  - {source_name: inherits, source_type: file, format: raw}
  - {source_name: strong, source_type: file, format: raw, checksum: {algorithm: sha256}}
  - {source_name: lowers, source_type: file, format: raw, checksum: {algorithm: none}}
"#,
        )
        .unwrap();
        let algo = |i: usize, cfg: &VtopConfig| effective_algorithm(cfg, Some(&streams.streams[i]));
        assert_eq!(algo(0, &cfg), ChecksumAlgorithm::Blake3);
        assert_eq!(algo(1, &cfg), ChecksumAlgorithm::Sha256);
        assert_eq!(algo(2, &cfg), ChecksumAlgorithm::None);
        assert_eq!(effective_algorithm(&cfg, None), ChecksumAlgorithm::Blake3);

        let err = streams.validate(&cfg).unwrap_err().to_string();
        assert!(err.contains("\"lowers\"") && err.contains("none"), "{err}");

        // Inheriting a global `none` is not a stream lowering the floor: that
        // case is judged as it was before #669 (refused per batch at run time).
        let inheriting = StreamsConfig {
            streams: streams.streams[..2].to_vec(),
        };
        cfg.checksum.algorithm = ChecksumAlgorithm::None;
        inheriting.validate(&cfg).unwrap();

        cfg.checksum.algorithm = ChecksumAlgorithm::Blake3;
        cfg.upload.require_strong_verification = false;
        streams.validate(&cfg).unwrap();
        let warnings = streams.warnings(&cfg);
        assert!(
            warnings
                .iter()
                .any(|w| w.contains("\"lowers\"") && w.contains("size alone")),
            "{warnings:?}"
        );
        assert!(
            !warnings.iter().any(|w| w.contains("\"inherits\"")),
            "{warnings:?}"
        );
    }

    /// #669 review: a stream's `checksum` must name its algorithm. An empty
    /// block or a misspelled key used to deserialize to sha256 and override
    /// the global algorithm as if the operator had chosen it (#480: a
    /// misspelled knob fails loudly).
    #[test]
    fn a_stream_checksum_block_must_name_a_known_algorithm() {
        for block in [
            "{}",
            "{algoritm: blake3}",
            "{algorithm: blake3, read_back: true}",
        ] {
            let yaml = format!(
                "streams:\n  - {{source_name: a, source_type: file, format: raw, checksum: {block}}}\n"
            );
            assert!(
                StreamsConfig::from_yaml_str(&yaml).is_err(),
                "checksum: {block} must be refused, not read as an override"
            );
        }
        let ok = StreamsConfig::from_yaml_str(
            "streams:\n  - {source_name: a, source_type: file, format: raw, checksum: {algorithm: blake3}}\n  - {source_name: b, source_type: file, format: raw, checksum: null}\n",
        )
        .unwrap();
        assert_eq!(
            ok.streams[0].checksum.as_ref().map(|c| c.algorithm),
            Some(ChecksumAlgorithm::Blake3)
        );
        assert!(ok.streams[1].checksum.is_none(), "null inherits");
    }

    /// #669 review: the engine applies only the first entry per
    /// `source_name` ([`StreamsConfig::lookup`]), so a shadowed later entry
    /// must neither refuse the config nor produce a warning about a stream
    /// that in fact runs with the first entry's algorithm.
    #[test]
    fn a_shadowed_stream_entry_neither_warns_nor_refuses() {
        let mut cfg: VtopConfig = serde_yaml::from_str(
            r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources: {}
upload:
  bucket: telemetry-data
"#,
        )
        .unwrap();
        let streams = StreamsConfig::from_yaml_str(
            "streams:\n  - {source_name: a, source_type: file, format: raw}\n  - {source_name: a, source_type: kafka, format: raw, checksum: {algorithm: none}}\n",
        )
        .unwrap();
        assert_eq!(streams.applied().count(), 1);
        assert!(streams.applied().next().unwrap().checksum.is_none());
        streams.validate(&cfg).unwrap();
        cfg.upload.require_strong_verification = false;
        let warnings = streams.warnings(&cfg);
        assert!(
            !warnings.iter().any(|w| w.contains("stream \"a\"")),
            "{warnings:?}"
        );
    }

    /// The shipped examples load and pass the cross-file check together, so
    /// the per-stream keys they document stay valid (#669 review).
    #[test]
    fn the_example_streams_file_validates_against_the_example_config() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples");
        let cfg = VtopConfig::from_path(Path::new(&format!("{dir}/config.yaml"))).unwrap();
        let streams = StreamsConfig::from_path(Path::new(&format!("{dir}/streams.yaml"))).unwrap();
        streams.validate(&cfg).unwrap();
        assert!(streams.streams.iter().any(|s| s.checksum.is_some()));
    }

    #[test]
    fn rejects_kafka_auto_commit() {
        let yaml = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources:
  kafka:
    enabled: true
    bootstrap_servers: ["kafka:9092"]
    enable_auto_commit: true
upload:
  bucket: telemetry-data
"#;
        let cfg: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, VtopError::Config(_)));
    }

    /// #721: mutual TLS to the broker is a certificate and its key, over
    /// TLS; anything else is refused at load, naming the keys.
    #[test]
    fn kafka_mutual_tls_is_a_certificate_and_its_key_over_tls() {
        let load = |extra: &str| {
            let yaml = format!(
                "engine:\n  name: e\n  state_store: \"sqlite::memory:\"\n  work_dir: /tmp/w\n\
                 batching: {{}}\ncompression: {{}}\nsources:\n  kafka:\n    enabled: true\n\
                 \x20   bootstrap_servers: [\"kafka:9093\"]\n{extra}upload:\n  bucket: b\n"
            );
            let cfg: VtopConfig = serde_yaml::from_str(&yaml).unwrap();
            cfg.validate().map_err(|e| e.to_string())
        };
        // Config lines, named by what they set (the case label is what a
        // failure prints).
        let crt_line = "    ssl_certificate_location: /etc/vtop/kafka/client.pem\n";
        let key_line = "    ssl_key_location: /etc/vtop/kafka/client.key\n";
        let ssl = "    security_protocol: SSL\n";
        load(&format!("{ssl}{crt_line}{key_line}")).expect("a certificate and key over SSL");
        load(&format!(
            "    security_protocol: SASL_SSL\n{crt_line}{key_line}    ssl_key_password_env: KAFKA_KEY_PW\n"
        ))
        .expect("over SASL_SSL, with a key passphrase");
        load("").expect("no mutual TLS at all");
        for (case, extra, says) in [
            (
                "certificate only",
                format!("{ssl}{crt_line}"),
                "together or not at all",
            ),
            (
                "key only",
                format!("{ssl}{key_line}"),
                "together or not at all",
            ),
            (
                "no protocol",
                format!("{crt_line}{key_line}"),
                "not set (PLAINTEXT)",
            ),
            (
                "SASL_PLAINTEXT",
                format!("    security_protocol: SASL_PLAINTEXT\n{crt_line}{key_line}"),
                "set security_protocol to SSL or SASL_SSL",
            ),
            (
                "passphrase without a key",
                format!("{ssl}    ssl_key_password_env: KAFKA_KEY_PW\n"),
                "without ssl_key_location",
            ),
            (
                "empty key path",
                format!("{ssl}{crt_line}    ssl_key_location: \"\"\n"),
                "ssl_key_location is set but empty",
            ),
        ] {
            let err = load(&extra).expect_err(case);
            assert!(err.contains(says), "{case}: {says:?} not in the refusal");
        }
    }

    #[test]
    fn accepts_minimal_valid_config() {
        let yaml = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources:
  file:
    enabled: true
    paths: ["/data/*.log"]
upload:
  bucket: telemetry-data
  backend: s3_native
"#;
        let cfg: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.batching.max_records, 10_000);
        assert_eq!(cfg.compression.kind, CompressionType::Gzip);
        assert_eq!(cfg.engine.work_retention_seconds, 86_400);
        assert_eq!(cfg.engine.work_max_bytes, 10 * 1024 * 1024 * 1024);
        assert!(cfg.upload.require_strong_verification);
        assert!(!cfg.resolve_manifest_keyring().unwrap().is_configured());

        let mut bad_retention = cfg.clone();
        bad_retention.engine.work_retention_seconds = 0;
        assert!(bad_retention
            .validate()
            .unwrap_err()
            .to_string()
            .contains("work_retention_seconds"));
        let mut bad_ceiling = cfg;
        bad_ceiling.engine.work_max_bytes = 0;
        assert!(bad_ceiling
            .validate()
            .unwrap_err()
            .to_string()
            .contains("work_max_bytes"));
    }

    #[test]
    fn transport_defaults_to_tcp_tls_and_an_unknown_name_is_refused_at_load() {
        // Absent, the transport is the shipping default (#479).
        let base = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources:
  file:
    enabled: true
    paths: ["/data/*.log"]
upload:
  bucket: telemetry-data
"#;
        let cfg: VtopConfig = serde_yaml::from_str(base).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.upload.transport, "tcp_tls");

        // Explicit tcp_tls validates too — the shipping path named on purpose.
        let explicit = format!("{base}  transport: tcp_tls\n");
        let cfg: VtopConfig = serde_yaml::from_str(&explicit).unwrap();
        cfg.validate().unwrap();

        // An unknown transport is refused AT LOAD (validate), before any upload,
        // with a message that names the registered set from BUILTIN_TRANSPORTS.
        let unknown = format!("{base}  transport: nope\n");
        let cfg: VtopConfig = serde_yaml::from_str(&unknown).unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, VtopError::Config(_)));
        let msg = err.to_string();
        assert!(msg.contains("nope"), "names the bad value: {msg}");
        assert!(msg.contains("tcp_tls"), "names the valid set: {msg}");

        // Only s3_native routes through the seam: a non-s3_native backend never
        // consults the transport, so an irrelevant unknown transport must NOT
        // reject its configuration (review). localfs needs a local_path.
        let non_s3 =
            format!("{base}  backend: localfs\n  local_path: /tmp/objects\n  transport: nope\n");
        let cfg: VtopConfig = serde_yaml::from_str(&non_s3).unwrap();
        cfg.validate()
            .expect("a non-s3_native backend must not be rejected for an unused transport");
    }

    #[test]
    fn a_nonempty_transport_override_wins_over_the_config_value() {
        // The override precedence validate() applies, tested purely (#479):
        // a non-empty override selects the effective transport, so an unavailable
        // config value paired with a valid override validates, and a bad override
        // is what gets rejected. Empty / whitespace / absent override falls back
        // to the config value.
        assert_eq!(
            resolve_effective_transport("quic", Some("tcp_tls")),
            "tcp_tls"
        );
        assert_eq!(resolve_effective_transport("tcp_tls", Some("quic")), "quic");
        assert_eq!(resolve_effective_transport("tcp_tls", Some("")), "tcp_tls");
        assert_eq!(
            resolve_effective_transport("tcp_tls", Some("  ")),
            "tcp_tls"
        );
        assert_eq!(resolve_effective_transport("tcp_tls", None), "tcp_tls");
        // The override is trimmed, matching config_from_upload.
        assert_eq!(
            resolve_effective_transport("quic", Some(" tcp_tls ")),
            "tcp_tls"
        );
    }

    // ----------------------------------------------------------------------
    // Per-transport egress tuning shape (#480)
    // ----------------------------------------------------------------------

    /// `validate` without `--print-effective` must stay byte-identical (#670),
    /// and that includes a refused file: recording which keys were present must
    /// not change a single parse error's text, its path or its line/column.
    /// The expected strings are what `main` printed before presence existed.
    #[test]
    fn recording_present_keys_leaves_every_parse_error_unchanged() {
        let base = tuning_base();
        let cases = [
            (
                base.replace("  work_dir: /tmp/work\n", ""),
                "engine: missing field `work_dir` at line 3 column 3",
            ),
            (
                base.replace("batching: {}", "batching: {max_records: lots}"),
                "batching.max_records: invalid type: string \"lots\", expected usize at line 6 column 25",
            ),
            (
                format!("{base}  transports:\n    tcp_tls:\n      max_concurrancy: 4\n"),
                "upload.transports.tcp_tls: unknown field `max_concurrancy`, expected one of \
                 `target_rate_bytes_per_second`, `max_concurrency`, `part_size_bytes`, \
                 `parts_in_flight`, `redundancy` at line 16 column 7",
            ),
            (
                base.replace("  name: vtop-engine", "  name: vtop-engine\n  name: twice"),
                "engine: duplicate field `name` at line 3 column 3",
            ),
            (
                base.replace("batching: {}", "batching: [1, 2]"),
                "batching: invalid type: sequence, expected struct BatchingConfig at line 6 column 11",
            ),
            (String::new(), "missing field `engine`"),
        ];
        for (doc, expected) in &cases {
            let err = VtopConfig::from_yaml_str(doc).expect_err("each document is invalid");
            assert_eq!(err.to_string(), format!("serde_yaml error: {expected}"));
        }
        let stream_cases = [
            (
                "streams:\n- source_name: a\n  source_type: file\n",
                "streams[0]: missing field `format` at line 2 column 3",
            ),
            (
                "streams:\n- source_name: a\n  source_type: nope\n  format: raw\n",
                "streams[0].source_type: unknown variant `nope`, expected one of `kafka`, `file`, \
                 `syslog_spool` at line 3 column 16",
            ),
            (
                "streams:\n- source_name: a\n  source_type: file\n  format: raw\n  tenant: [x]\n",
                "streams[0].tenant: invalid type: sequence, expected a string at line 5 column 11",
            ),
        ];
        for (doc, expected) in stream_cases {
            let err = StreamsConfig::from_yaml_str(doc).expect_err("each document is invalid");
            assert_eq!(err.to_string(), format!("serde_yaml error: {expected}"));
        }
    }

    /// A document the engine accepts is never refused because its keys were
    /// being recorded: a duplicate key inside a map-typed field is let through
    /// by the typed parse (last one wins), and a `serde_yaml::Value` walk would
    /// have refused it.
    #[test]
    fn recording_present_keys_never_refuses_an_accepted_document() {
        let doc = format!(
            "{}  transports:\n    tcp_tls:\n      max_concurrency: 2\n    tcp_tls:\n      max_concurrency: 3\n",
            tuning_base()
        );
        let typed: VtopConfig = serde_yaml::from_str(&doc).expect("accepted today");
        let recorded = VtopConfig::from_yaml_str(&doc).expect("still accepted");
        assert_eq!(
            format!("{:?}", typed.upload.transports),
            format!("{:?}", recorded.upload.transports)
        );
        assert!(recorded
            .configured_fields
            .contains("upload.transports.tcp_tls.max_concurrency"));
    }

    /// `manifest.write_version` is "0.4" when absent (#743; "0.3" before
    /// v0.12.0), "0.3" only when set, and anything else is refused at load,
    /// naming the key and the accepted values. An unquoted YAML number is
    /// refused too, so `0.40` can never pass for a version.
    #[test]
    fn manifest_write_version_defaults_to_04_and_refuses_other_values() {
        let base = tuning_base();
        let parsed = VtopConfig::from_yaml_str(base).unwrap();
        assert_eq!(parsed.manifest.write_version, ManifestWriteVersion::V0_4);
        assert!(!parsed.configured_fields.contains("manifest.write_version"));
        for (value, expected) in [
            (r#""0.3""#, ManifestWriteVersion::V0_3),
            (r#""0.4""#, ManifestWriteVersion::V0_4),
            ("'0.4'", ManifestWriteVersion::V0_4),
        ] {
            let cfg =
                VtopConfig::from_yaml_str(&format!("{base}manifest:\n  write_version: {value}\n"))
                    .unwrap();
            cfg.validate().unwrap();
            assert_eq!(cfg.manifest.write_version, expected, "{value}");
            assert!(cfg.configured_fields.contains("manifest.write_version"));
        }
        // An empty section is every default.
        let cfg = VtopConfig::from_yaml_str(&format!("{base}manifest: {{}}\n")).unwrap();
        assert_eq!(cfg.manifest.write_version, ManifestWriteVersion::V0_4);
        // The mechanism that lets a v0.8.0 engine start on this section: an
        // unknown top-level key is ignored, and so is a later release's key
        // inside the section (#685 plans `manifest.mac_key_id`). An engine
        // before v0.10.0 ignores `write_version` itself and writes 0.3.
        let cfg = VtopConfig::from_yaml_str(&format!(
            "{base}future_section:\n  anything: 1\nmanifest:\n  write_version: \"0.4\"\n  mac_key_id: k1\n"
        ))
        .unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.manifest.write_version, ManifestWriteVersion::V0_4);
        for value in [
            r#""0.5""#,
            r#""0.2""#,
            r#""""#,
            r#""0.4.0""#,
            r#"" 0.4""#,
            "latest",
            "0.4",
            "0.40",
            "4",
            "[0.4]",
        ] {
            let err =
                VtopConfig::from_yaml_str(&format!("{base}manifest:\n  write_version: {value}\n"))
                    .expect_err(value)
                    .to_string();
            assert!(err.contains("manifest.write_version"), "{value}: {err}");
            assert!(err.contains(r#""0.3" or "0.4""#), "{value}: {err}");
        }
    }

    /// #743: `manifest.write_version: "0.3"` still loads and is honoured, and
    /// it is the one value of the key that is warned about, on every start
    /// and by `vtopctl validate` (both print [`VtopConfig::warnings`]). The
    /// notice says what is deprecated, what the engine keeps doing, what to
    /// do, and when the value goes. The default and "0.4" say nothing.
    #[test]
    fn manifest_write_version_03_is_accepted_with_a_deprecation_warning() {
        let base = tuning_base();
        let mentions = |cfg: &VtopConfig| -> Vec<String> {
            cfg.warnings()
                .into_iter()
                .filter(|w| w.contains("manifest.write_version"))
                .collect()
        };
        for quiet in ["", "manifest:\n  write_version: \"0.4\"\n"] {
            let cfg = VtopConfig::from_yaml_str(&format!("{base}{quiet}")).unwrap();
            assert_eq!(mentions(&cfg), Vec::<String>::new(), "{quiet:?}");
        }
        let cfg =
            VtopConfig::from_yaml_str(&format!("{base}manifest:\n  write_version: \"0.3\"\n"))
                .unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.manifest.write_version, ManifestWriteVersion::V0_3);
        assert_eq!(
            mentions(&cfg),
            vec![MANIFEST_03_DEPRECATION_WARNING.to_string()]
        );
        for needle in [
            "deprecated since v0.12.0",
            "still written as version 0.3",
            "v0.8.0 or later",
            "remove the key or set \"0.4\"",
            "v0.7.0 or earlier",
            "no earlier than 2.0",
        ] {
            assert!(
                MANIFEST_03_DEPRECATION_WARNING.contains(needle),
                "{needle}: {MANIFEST_03_DEPRECATION_WARNING}"
            );
        }
    }

    /// `manifest.verification_receipts` (#671 release B): off unless set,
    /// a boolean, recorded as configured, and ignored by the v0.9.0 shape of
    /// the section (no `deny_unknown_fields`), so an engine that has not been
    /// upgraded keeps running and writes no receipts.
    #[test]
    fn verification_receipts_default_off_and_take_a_boolean() {
        let base = tuning_base();
        let parsed = VtopConfig::from_yaml_str(base).unwrap();
        assert!(!parsed.manifest.verification_receipts);
        assert!(!parsed
            .configured_fields
            .contains("manifest.verification_receipts"));
        let cfg =
            VtopConfig::from_yaml_str(&format!("{base}manifest:\n  verification_receipts: true\n"))
                .unwrap();
        cfg.validate().unwrap();
        assert!(cfg.manifest.verification_receipts);
        assert!(cfg
            .configured_fields
            .contains("manifest.verification_receipts"));
        for value in ["\"yes\"", "1", "[true]"] {
            let err = VtopConfig::from_yaml_str(&format!(
                "{base}manifest:\n  verification_receipts: {value}\n"
            ))
            .expect_err(value)
            .to_string();
            assert!(
                err.contains("manifest.verification_receipts"),
                "{value}: {err}"
            );
        }

        // A test-local copy of the section as v0.9.0 declares it.
        #[derive(Deserialize)]
        #[allow(dead_code)]
        struct ManifestV090 {
            #[serde(default)]
            write_version: ManifestWriteVersion,
            #[serde(default)]
            mac: Option<ManifestMacConfig>,
        }
        let old: ManifestV090 =
            serde_yaml::from_str("write_version: \"0.4\"\nverification_receipts: true\n").unwrap();
        assert_eq!(old.write_version, ManifestWriteVersion::V0_4);
    }

    fn tuning_base() -> &'static str {
        r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources:
  file:
    enabled: true
    paths: ["/data/*.log"]
upload:
  bucket: telemetry-data
"#
    }

    #[test]
    fn empty_transports_is_todays_behaviour() {
        // The default is an empty map: all-None tuning, no composition change.
        let cfg: VtopConfig = serde_yaml::from_str(tuning_base()).unwrap();
        cfg.validate().unwrap();
        assert!(cfg.upload.transports.is_empty());
        assert!(cfg.upload.tuning_for("tcp_tls").is_empty());
        // With no tuning, the resolved concurrency is exactly the batch ceiling.
        assert_eq!(cfg.upload.resolved_max_concurrency("tcp_tls", 8), 8);
    }

    #[test]
    fn resolved_max_concurrency_takes_the_minimum() {
        // The tuning narrows the batch ceiling for this path, never widens it.
        let narrow = format!(
            "{}  transports:\n    tcp_tls:\n      max_concurrency: 2\n",
            tuning_base()
        );
        let cfg: VtopConfig = serde_yaml::from_str(&narrow).unwrap();
        cfg.validate().unwrap();
        assert_eq!(
            cfg.upload.resolved_max_concurrency("tcp_tls", 8),
            2,
            "min narrows"
        );

        let wide = format!(
            "{}  transports:\n    tcp_tls:\n      max_concurrency: 20\n",
            tuning_base()
        );
        let cfg: VtopConfig = serde_yaml::from_str(&wide).unwrap();
        cfg.validate().unwrap();
        assert_eq!(
            cfg.upload.resolved_max_concurrency("tcp_tls", 8),
            8,
            "tuning cannot widen past the batch ceiling"
        );
    }

    #[test]
    fn resolved_upload_ceiling_is_gated_on_s3_native() {
        // Only s3_native routes through the seam (#480): its tuning narrows the
        // ceiling; every other backend ignores a stray tuning block so its
        // concurrency is never silently altered.
        let tuned = "  transports:\n    tcp_tls:\n      max_concurrency: 2\n";
        let s3: VtopConfig = serde_yaml::from_str(&format!("{}{tuned}", tuning_base())).unwrap();
        assert_eq!(s3.upload.resolved_upload_ceiling(8), 2, "s3_native narrows");

        let mock: VtopConfig =
            serde_yaml::from_str(&format!("{}  backend: mock\n{tuned}", tuning_base())).unwrap();
        assert_eq!(
            mock.upload.resolved_upload_ceiling(8),
            8,
            "a non-s3_native backend is never narrowed by transport tuning"
        );
    }

    #[test]
    fn an_oversized_parts_in_flight_is_refused_on_both_spellings() {
        // The value becomes a semaphore's permit count, and an oversized one
        // does not degrade — it PANICS inside Semaphore::new at the first
        // eligible upload, killing the process on a typo (review). S3 allows
        // 10,000 parts in one upload, so the bound is the protocol's own.
        let tuned = format!(
            "{}  transports:\n    tcp_tls:\n      parts_in_flight: {}\n",
            tuning_base(),
            MAX_PARTS_IN_FLIGHT + 1
        );
        let cfg: VtopConfig = serde_yaml::from_str(&tuned).unwrap();
        let err = cfg
            .validate()
            .expect_err("a parts_in_flight above S3's part limit must be refused at load");
        assert!(
            err.to_string().contains("parts_in_flight") && err.to_string().contains("panics"),
            "the refusal must name the knob and say why the bound exists: {err}"
        );

        // The LEGACY spelling reaches the same semaphore, so bounding only the
        // new key would leave the identical panic one config line away, under
        // the name most deployments still use.
        let legacy = format!(
            "{}  multipart_max_parallelism: {}\n",
            tuning_base(),
            MAX_PARTS_IN_FLIGHT + 1
        );
        let cfg: VtopConfig = serde_yaml::from_str(&legacy).unwrap();
        let err = cfg
            .validate()
            .expect_err("multipart_max_parallelism reaches the same semaphore");
        assert!(
            err.to_string().contains("multipart_max_parallelism"),
            "{err}"
        );

        // ... but ONLY on s3_native (review). The limit is S3's 10,000 parts
        // per upload — a property of S3, not of the semaphore — and a mock or
        // localfs backend has no such limit. Rejecting its configuration
        // against an S3 number would break setups that were valid before this
        // check existed, and every other transport decision here is gated the
        // same way.
        let other_backend = format!(
            "{}  backend: mock\n  multipart_max_parallelism: {}\n",
            tuning_base(),
            MAX_PARTS_IN_FLIGHT + 1
        );
        let cfg: VtopConfig = serde_yaml::from_str(&other_backend).unwrap();
        cfg.validate().expect(
            "a non-s3_native backend must not be refused against S3's part-count limit; that \
             configuration was valid before this check and the limit does not describe it",
        );

        // ... but the MECHANISM's bound still applies to it (review). Gating
        // the S3 limit must not re-open the panic on a backend that also does
        // multipart: MockBackend advertises it, and the permit count is
        // tokio's constraint, not S3's.
        let absurd = format!(
            "{}  backend: mock\n  multipart_max_parallelism: {}\n",
            tuning_base(),
            usize::MAX
        );
        let cfg: VtopConfig = serde_yaml::from_str(&absurd).unwrap();
        let err = cfg.validate().expect_err(
            "a value above tokio's permit ceiling panics at the first multipart upload, on \
             every backend that does multipart — gating the S3 limit must not restore that",
        );
        assert!(err.to_string().contains("semaphore"), "{err}");

        // The limit itself is legal on both.
        for line in [
            format!("  transports:\n    tcp_tls:\n      parts_in_flight: {MAX_PARTS_IN_FLIGHT}\n"),
            format!("  multipart_max_parallelism: {MAX_PARTS_IN_FLIGHT}\n"),
        ] {
            let cfg: VtopConfig =
                serde_yaml::from_str(&format!("{}{line}", tuning_base())).unwrap();
            cfg.validate()
                .expect("the boundary itself is a legal setting, not an off-by-one refusal");
        }
    }

    #[test]
    fn active_egress_tuning_is_the_one_backend_gate() {
        // Every consumer of the tuning — the upload width AND the multipart
        // knobs — reads it through active_egress_tuning, so the s3_native gate
        // is stated once (#480, review). A second consumer reading the raw
        // block would apply tuning that validation skipped for this backend and
        // that the benchmark summary records as blank.
        let tuned =
            "  transports:\n    tcp_tls:\n      max_concurrency: 2\n      part_size_bytes: 999\n";
        let s3: VtopConfig = serde_yaml::from_str(&format!("{}{tuned}", tuning_base())).unwrap();
        let t = s3.upload.active_egress_tuning();
        assert_eq!(t.max_concurrency, Some(2));
        assert_eq!(t.part_size_bytes, Some(999));

        let mock: VtopConfig =
            serde_yaml::from_str(&format!("{}  backend: mock\n{tuned}", tuning_base())).unwrap();
        assert!(
            mock.upload.active_egress_tuning().is_empty(),
            "a non-s3_native backend reads all-None tuning, whatever the block says"
        );
    }

    #[test]
    fn an_adaptive_floor_above_the_narrowed_ceiling_is_refused() {
        // min_width is valid against the batch ceiling (8) but the transport's
        // max_concurrency narrows the resolved ceiling to 2, below the floor of
        // 6 — a contradiction the controller would silently clamp (#480). Refuse.
        let yaml = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching:
  adaptive_width:
    enabled: true
    min_width: 6
compression: {}
sources:
  file:
    enabled: true
    paths: ["/data/*.log"]
upload:
  bucket: telemetry-data
  transports:
    tcp_tls:
      max_concurrency: 2
"#;
        let cfg: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        let err = cfg.validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("min_width"), "names the floor: {msg}");
        assert!(
            msg.contains("ceiling"),
            "explains the narrowed ceiling: {msg}"
        );
    }

    #[test]
    fn an_unknown_transport_in_the_tuning_map_is_refused_at_load() {
        // A tuning block keyed by a name that is not a registered transport is
        // refused at validation, with the registered set — not at first upload.
        let yaml = format!(
            "{}  transports:\n    datagram:\n      target_rate_bytes_per_second: 1000\n",
            tuning_base()
        );
        let cfg: VtopConfig = serde_yaml::from_str(&yaml).unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, VtopError::Config(_)));
        let msg = err.to_string();
        assert!(msg.contains("datagram"), "names the bad key: {msg}");
        assert!(msg.contains("tcp_tls"), "names the valid set: {msg}");
    }

    #[test]
    fn a_typo_in_a_tuning_knob_is_refused_not_ignored() {
        // deny_unknown_fields (#480): a misspelled knob must fail loudly, or the
        // operator silently gets default behaviour instead of the tuning they
        // asked for. serde rejects the unknown field at deserialization.
        let yaml = format!(
            "{}  transports:\n    tcp_tls:\n      max_concurrancy: 4\n",
            tuning_base()
        );
        let err = serde_yaml::from_str::<VtopConfig>(&yaml)
            .expect_err("a misspelled tuning knob must be refused, not ignored");
        assert!(
            err.to_string().contains("max_concurrancy")
                || err.to_string().contains("unknown field"),
            "the error names the unknown field: {err}"
        );
    }

    #[test]
    fn reed_solomon_redundancy_is_refused() {
        // The slot exists; the capability does not, on either path.
        let yaml = format!(
            "{}  transports:\n    tcp_tls:\n      redundancy: reed_solomon\n",
            tuning_base()
        );
        let cfg: VtopConfig = serde_yaml::from_str(&yaml).unwrap();
        let err = cfg.validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("redundancy"), "names the field: {msg}");
        assert!(msg.contains("not implemented"), "states why: {msg}");
    }

    #[test]
    fn a_zero_tuning_knob_is_refused() {
        for (field, line) in [
            (
                "target_rate_bytes_per_second",
                "target_rate_bytes_per_second: 0",
            ),
            ("max_concurrency", "max_concurrency: 0"),
            ("part_size_bytes", "part_size_bytes: 0"),
            ("parts_in_flight", "parts_in_flight: 0"),
        ] {
            let yaml = format!(
                "{}  transports:\n    tcp_tls:\n      {line}\n",
                tuning_base()
            );
            let cfg: VtopConfig = serde_yaml::from_str(&yaml).unwrap();
            let err = cfg.validate().unwrap_err();
            assert!(
                err.to_string().contains(field),
                "a zero {field} must be refused naming the field: {err}"
            );
        }
    }

    #[test]
    fn the_example_config_documents_both_transport_blocks_with_the_same_keys() {
        // The two egress-tuning blocks in examples/config.yaml must list the
        // IDENTICAL key set, so an operator reading the file sees the symmetry
        // the shape is built for (#480). The blocks are illustrative comments
        // (datagram is not a registered transport yet), so the keys are parsed
        // from the commented section.
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../examples/config.yaml");
        let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("reading {path}: {e}"));
        let mut current: Option<bool> = None; // Some(true)=tcp_tls, Some(false)=datagram
        let mut tcp = std::collections::BTreeSet::new();
        let mut dgram = std::collections::BTreeSet::new();
        for line in text.lines() {
            let t = line.trim_start();
            if let Some(inner) = t.strip_prefix('#') {
                let inner = inner.trim();
                if inner.starts_with("tcp_tls:") {
                    current = Some(true);
                    continue;
                }
                if inner.starts_with("datagram:") {
                    current = Some(false);
                    continue;
                }
                if let (Some(is_tcp), Some((key, _))) = (current, inner.split_once(':')) {
                    let key = key.trim();
                    // Only real identifier keys — prose comments are skipped.
                    if !key.is_empty() && key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    {
                        if is_tcp {
                            tcp.insert(key.to_string());
                        } else {
                            dgram.insert(key.to_string());
                        }
                    }
                }
            } else if !t.is_empty() {
                // A real (non-comment) line ends the illustrative block.
                current = None;
            }
        }
        assert!(
            tcp.contains("redundancy") && tcp.len() == 5,
            "expected the five EgressTuning keys under tcp_tls, got {tcp:?}"
        );
        assert_eq!(
            tcp, dgram,
            "the two transport tuning blocks must document the same key set"
        );
    }

    #[test]
    fn command_backends_require_an_absolute_binary_and_bounded_policy() {
        let yaml = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources: {}
upload:
  bucket: telemetry-data
  backend: awscli
"#;
        let missing: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(missing
            .validate()
            .unwrap_err()
            .to_string()
            .contains("command_binary"));

        let relative = yaml.replace(
            "  backend: awscli",
            "  backend: awscli\n  command_binary: aws",
        );
        let relative: VtopConfig = serde_yaml::from_str(&relative).unwrap();
        assert!(relative
            .validate()
            .unwrap_err()
            .to_string()
            .contains("absolute path"));

        let absolute = yaml.replace(
            "  backend: awscli",
            "  backend: awscli\n  command_binary: /usr/bin/aws",
        );
        let mut absolute: VtopConfig = serde_yaml::from_str(&absolute).unwrap();
        absolute.validate().unwrap();
        assert_eq!(absolute.upload.command_timeout_seconds, 300);
        assert_eq!(absolute.upload.command_max_output_bytes, 1024 * 1024);

        absolute.upload.command_timeout_seconds = 0;
        assert!(absolute
            .validate()
            .unwrap_err()
            .to_string()
            .contains("command_timeout_seconds"));
    }

    /// A config with a `manifest:` section `section` (YAML at two spaces).
    fn with_manifest(section: &str) -> String {
        format!("{}manifest:\n{section}", tuning_base())
    }

    const KEYRING: &str = r#"  write_version: "0.4"
  mac:
    active: q4-2026
    keys:
      - {id: q3-2026, env: VTOP_TEST_MAC_Q3, legacy: true}
      - {id: q4-2026, file: /run/secrets/q4}
    retired: [q1-2026]
"#;

    /// #685: a keyring loads with `write_version: "0.4"`, and its shape
    /// (which key signs, which only verify, which is legacy, the tombstones)
    /// is what the config says.
    #[test]
    fn a_keyring_loads_with_write_version_04() {
        let cfg = VtopConfig::from_yaml_str(&with_manifest(KEYRING)).unwrap();
        cfg.validate().unwrap();
        let mac = cfg.manifest.mac.as_ref().unwrap();
        assert_eq!(mac.active, "q4-2026");
        assert_eq!(mac.retired, ["q1-2026"]);
        assert!(mac.keys[0].legacy && !mac.keys[1].legacy);
        assert_eq!(
            cfg.manifest_key_summary(),
            "manifest MAC keyring: active key q4-2026 (file); verify-only: q3-2026 (env, \
             legacy); retired: q1-2026"
        );
    }

    /// #685: a keyring needs `write_version: "0.4"`, because a key id can
    /// only be recorded in a 0.4 manifest. Refused at load when "0.3" is set,
    /// naming both keys and the reason. Since the default became "0.4"
    /// (#743), a keyring with no `write_version` loads.
    #[test]
    fn a_keyring_with_write_version_03_is_refused_naming_the_reason() {
        let section = KEYRING.replace("  write_version: \"0.4\"\n", "");
        let cfg = VtopConfig::from_yaml_str(&with_manifest(&section)).unwrap();
        assert_eq!(cfg.manifest.write_version, ManifestWriteVersion::V0_4);
        cfg.validate().unwrap();

        let section = KEYRING.replace("  write_version: \"0.4\"\n", "  write_version: \"0.3\"\n");
        let cfg = VtopConfig::from_yaml_str(&with_manifest(&section)).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        for needle in [
            "manifest.mac needs manifest.write_version: \"0.4\"",
            "(it is \"0.3\")",
            "a key id can only be recorded in a version 0.4 manifest",
            "would report the manifest as tampered",
        ] {
            assert!(err.contains(needle), "{needle}: {err}");
        }
        // The engine resolves through the same check.
        assert!(cfg.resolve_manifest_keyring().is_err());
    }

    /// #685: every inconsistent keyring is refused at load with a message
    /// naming what is wrong.
    #[test]
    fn inconsistent_keyrings_are_refused_at_load() {
        let mac = |body: &str| format!("  write_version: \"0.4\"\n  mac:\n{body}");
        let cases = [
            (
                "    active: q5\n    keys: [{id: q4, env: K4}]\n",
                "active key id \"q5\" is not one of manifest.mac.keys",
            ),
            (
                "    active: q4\n    keys: [{id: q4, env: K4}, {id: q4, env: K5}]\n",
                "appears more than once",
            ),
            (
                "    active: q4\n    keys: [{id: q3, env: K3, legacy: true}, {id: q4, env: K4, legacy: true}]\n",
                "at most one key may be marked legacy",
            ),
            (
                "    active: q4\n    keys: [{id: q4, env: K4}]\n    retired: [q4]\n",
                "a retired id may not also be a key",
            ),
            (
                "    active: q1\n    keys: [{id: q4, env: K4}]\n    retired: [q1]\n",
                "is retired; a retired key cannot sign",
            ),
            (
                "    active: \"q 4\"\n    keys: [{id: \"q 4\", env: K4}]\n",
                "may only contain letters, digits",
            ),
            (
                "    active: q4\n    keys: [{id: q4, env: K4}]\n    retired: [\"\"]\n",
                "must be 1 to 64 characters",
            ),
            (
                "    active: other\n    keys: [{id: other, env: K4}]\n",
                "is reserved",
            ),
            (
                "    active: q4\n    keys: [{id: q4, env: K4, file: /k}]\n",
                "sets both env and file",
            ),
            ("    active: q4\n    keys: [{id: q4}]\n", "needs env"),
            ("    active: q4\n    keys: [{id: q4, env: \" \"}]\n", "names an empty env"),
        ];
        for (body, needle) in cases {
            let cfg = VtopConfig::from_yaml_str(&with_manifest(&mac(body))).unwrap();
            let err = cfg.validate().unwrap_err().to_string();
            assert!(err.contains(needle), "{body}: {err}");
        }
        // A misspelt key in the section is refused, not ignored: `retire`
        // would otherwise leave a withdrawn key authenticating.
        let err = VtopConfig::from_yaml_str(&with_manifest(&mac(
            "    active: q4\n    keys: [{id: q4, env: K4}]\n    retire: [q1]\n",
        )))
        .unwrap_err()
        .to_string();
        assert!(err.contains("unknown field `retire`"), "{err}");
        // Both forms of key at once are refused, naming both.
        let both = format!("manifest_mac_key_env: K0\n{}", with_manifest(KEYRING));
        let err = VtopConfig::from_yaml_str(&both)
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("manifest.mac and manifest_mac_key_env are both set"),
            "{err}"
        );
    }

    /// #685: keys come from an environment variable or a file. A missing or
    /// malformed key fails resolution naming the key id and the variable or
    /// file, never the value; the resolved keyring signs with the active key.
    #[test]
    fn keyring_keys_resolve_from_env_and_file_without_leaking_values() {
        use std::io::Write;
        let env = format!("VTOP_TEST_KEYRING_{}", uuid::Uuid::new_v4().simple());
        let mut file = tempfile::NamedTempFile::new().unwrap();
        let q4_hex = "4d".repeat(32);
        writeln!(file, "{q4_hex}").unwrap();
        let section = KEYRING
            .replace("VTOP_TEST_MAC_Q3", &env)
            .replace("/run/secrets/q4", &file.path().to_string_lossy());
        let cfg = VtopConfig::from_yaml_str(&with_manifest(&section)).unwrap();
        cfg.validate().unwrap();

        let err = cfg.resolve_manifest_keyring().unwrap_err().to_string();
        assert!(err.contains("\"q3-2026\""), "{err}");
        assert!(err.contains(&env) && err.contains("missing"), "{err}");

        let malformed = "zz-not-a-key-but-a-secret-anyway";
        std::env::set_var(&env, malformed);
        let err = cfg.resolve_manifest_keyring().unwrap_err().to_string();
        std::env::remove_var(&env);
        assert!(err.contains("64 hex characters"), "{err}");
        assert!(!err.contains(malformed), "the value leaked: {err}");

        let q3_hex = "3c".repeat(32);
        std::env::set_var(&env, &q3_hex);
        let keyring = cfg.resolve_manifest_keyring().unwrap();
        std::env::remove_var(&env);
        assert_eq!(keyring.active_id(), Some("q4-2026"));
        assert_eq!(keyring.verify_only_ids(), ["q3-2026"]);
        assert_eq!(keyring.retired_ids(), ["q1-2026"]);
        let shown = format!("{keyring:?} {}", keyring.summary());
        assert!(
            !shown.contains(&q3_hex) && !shown.contains(&q4_hex),
            "{shown}"
        );
        assert!(
            !shown.contains(&env),
            "the variable's name is config, not shown: {shown}"
        );

        drop(file);
        let err = {
            std::env::set_var(&env, &q3_hex);
            let err = cfg.resolve_manifest_keyring().unwrap_err().to_string();
            std::env::remove_var(&env);
            err
        };
        assert!(
            err.contains("\"q4-2026\"") && err.contains("reading"),
            "{err}"
        );

        // The config itself serializes names and paths, never values.
        let yaml = serde_yaml::to_string(&cfg).unwrap();
        assert!(yaml.contains(&env) && !yaml.contains(&q3_hex), "{yaml}");
    }

    #[test]
    fn configured_manifest_key_must_exist_without_silent_downgrade() {
        let name = format!("VTOP_TEST_MISSING_MAC_{}", uuid::Uuid::new_v4());
        let yaml = format!(
            r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {{}}
compression: {{}}
manifest_mac_key_env: {name}
sources:
  file:
    enabled: true
    paths: ["/data/*.log"]
upload:
  bucket: telemetry-data
  backend: s3_native
"#
        );
        let cfg: VtopConfig = serde_yaml::from_str(&yaml).unwrap();
        cfg.validate().unwrap();
        let err = cfg.resolve_manifest_keyring().unwrap_err().to_string();
        assert!(err.contains(&name));
        assert!(err.contains("missing"));
    }

    #[test]
    fn postgres_state_store_requires_a_secret_reference() {
        let secret = "database-password-that-must-not-leak";
        let state_store = StateStoreConfig::Inline(format!(
            "postgres://vtop:{secret}@db.example/vtop?sslmode=verify-full"
        ));
        let err = state_store.validate().unwrap_err().to_string();
        assert!(err.contains("secret reference"));
        assert!(!err.contains(secret));

        let serialized = serde_yaml::to_string(&state_store).unwrap();
        let debug = format!("{state_store:?}");
        assert!(!serialized.contains(secret));
        assert!(!debug.contains(secret));
        assert!(serialized.contains("REDACTED"));
        assert!(debug.contains("REDACTED"));
    }

    #[test]
    fn state_store_secret_references_round_trip_without_secret_material() {
        let env: StateStoreConfig = serde_yaml::from_str("env: VTOP_STATE_STORE\n").unwrap();
        let file: StateStoreConfig =
            serde_yaml::from_str("file: /run/secrets/vtop-state-store\n").unwrap();

        let env_yaml = serde_yaml::to_string(&env).unwrap();
        let file_yaml = serde_yaml::to_string(&file).unwrap();
        assert!(env_yaml.contains("VTOP_STATE_STORE"));
        assert!(file_yaml.contains("/run/secrets/vtop-state-store"));
        env.validate().unwrap();
        file.validate().unwrap();
    }

    #[test]
    fn state_store_secret_file_is_trimmed_and_resolved_once() {
        use std::io::Write;

        let mut secret = tempfile::NamedTempFile::new().unwrap();
        writeln!(
            secret,
            "postgres://vtop:password@localhost/vtop?sslmode=disable"
        )
        .unwrap();
        let reference = StateStoreConfig::File(StateStoreFileRef {
            file: secret.path().to_string_lossy().into_owned(),
        });
        let resolved = reference
            .resolve(&crate::secret_file::SecretPolicy::strict())
            .unwrap();
        assert_eq!(
            resolved.expose_secret(),
            "postgres://vtop:password@localhost/vtop?sslmode=disable"
        );
        assert!(!format!("{resolved:?}").contains("password"));
    }

    /// #733: a directory other users can enter, holding `name` at `mode`.
    #[cfg(unix)]
    fn file_in_open_dir(root: &Path, name: &str, contents: &str, mode: u32) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let dir = root.join("open");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        let path = dir.join(name);
        // A previous call may have left this file 0400, which only root can
        // open for writing again: replace it rather than rewrite it, so the
        // test means the same thing as root and as an ordinary user (CI).
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!("removing {}: {e}", path.display()),
        }
        std::fs::write(&path, contents).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        path
    }

    /// A keyring of one key read from `path`, with the override `loose`.
    #[cfg(unix)]
    fn keyring_from_file(path: &Path, loose: bool) -> VtopConfig {
        let section = format!(
            "  write_version: \"0.4\"\n  mac:\n    active: q4-2026\n    keys:\n      \
             - {{id: q4-2026, file: {}}}\n",
            path.display()
        );
        let mut yaml = with_manifest(&section);
        if loose {
            yaml.push_str("security:\n  allow_loose_secret_permissions: true\n");
        }
        let cfg = VtopConfig::from_yaml_str(&yaml).unwrap();
        cfg.validate().unwrap();
        cfg
    }

    /// #733: a key file other users can read or write is refused before it
    /// is read, naming the key, the path, the mode, what was done and the
    /// fix; an owner-only one is read.
    #[cfg(unix)]
    #[test]
    fn a_key_file_others_can_reach_is_refused_and_an_owner_only_one_is_read() {
        let root = tempfile::tempdir().unwrap();
        let key = "4d".repeat(32);
        for (mode, readable) in [
            (0o644, true),
            (0o640, true),
            (0o666, false),
            (0o620, false),
            (0o602, false),
        ] {
            let path = file_in_open_dir(root.path(), "q4", &key, mode);
            let err = keyring_from_file(&path, false)
                .resolve_manifest_keyring()
                .unwrap_err()
                .to_string();
            for needle in [
                "manifest key \"q4-2026\"".to_owned(),
                path.display().to_string(),
                format!("{mode:04o}"),
                "the file was not read and nothing was started".to_owned(),
            ] {
                assert!(err.contains(&needle), "{mode:o}: {needle}: {err}");
            }
            let fix = if readable { "chmod 0400" } else { "chmod go-w" };
            assert!(err.contains(fix), "{mode:o}: {err}");
            assert!(!err.contains(&key), "the key leaked: {err}");
        }
        for mode in [0o400, 0o600] {
            let path = file_in_open_dir(root.path(), "q4", &key, mode);
            let keyring = keyring_from_file(&path, false)
                .resolve_manifest_keyring()
                .unwrap();
            assert_eq!(keyring.active_id(), Some("q4-2026"), "{mode:o}");
        }
    }

    /// #733: the override accepts a readable key file and never a writable
    /// one.
    #[cfg(unix)]
    #[test]
    fn the_override_accepts_a_readable_key_file_but_never_a_writable_one() {
        let root = tempfile::tempdir().unwrap();
        let key = "4d".repeat(32);
        let path = file_in_open_dir(root.path(), "q4", &key, 0o644);
        let keyring = keyring_from_file(&path, true)
            .resolve_manifest_keyring()
            .unwrap();
        assert_eq!(keyring.active_id(), Some("q4-2026"));
        for mode in [0o664, 0o646, 0o666] {
            let path = file_in_open_dir(root.path(), "q4", &key, mode);
            let err = keyring_from_file(&path, true)
                .resolve_manifest_keyring()
                .unwrap_err()
                .to_string();
            assert!(err.contains("no setting accepts it"), "{mode:o}: {err}");
        }
    }

    /// #733: the state-store secret file follows the same rule.
    #[cfg(unix)]
    #[test]
    fn a_state_store_secret_file_others_can_read_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let url = "postgres://vtop:password@db/vtop";
        let path = file_in_open_dir(root.path(), "store", url, 0o644);
        let mut cfg = VtopConfig::from_yaml_str(tuning_base()).unwrap();
        cfg.engine.state_store = StateStoreConfig::File(StateStoreFileRef {
            file: path.to_string_lossy().into_owned(),
        });
        let err = cfg.resolve_state_store().unwrap_err().to_string();
        assert!(
            err.contains("the state-store secret file") && err.contains("0644"),
            "{err}"
        );
        assert!(!err.contains("password"), "{err}");
        cfg.security.allow_loose_secret_permissions = true;
        assert_eq!(cfg.resolve_state_store().unwrap().expose_secret(), url);
        let path = file_in_open_dir(root.path(), "store", url, 0o400);
        cfg.security.allow_loose_secret_permissions = false;
        cfg.engine.state_store = StateStoreConfig::File(StateStoreFileRef {
            file: path.to_string_lossy().into_owned(),
        });
        assert_eq!(cfg.resolve_state_store().unwrap().expose_secret(), url);
    }

    /// #733 (review): the ledger file is the one SQLite opens. The store
    /// hands SQLite the name after the scheme with URI handling on, so a `?`
    /// in a plain name is part of the file name, and only a `file:` name is
    /// a URI.
    #[test]
    fn sqlite_ledger_file_names_the_file_sqlite_opens() {
        use std::path::PathBuf;
        let some = |p: &str| Some(PathBuf::from(p));
        for (conn, want) in [
            ("sqlite:///data/state.db", some("/data/state.db")),
            ("sqlite:state.db", some("state.db")),
            ("/data/state.db", some("/data/state.db")),
            (
                "sqlite:///data/state.db?mode=memory",
                some("/data/state.db?mode=memory"),
            ),
            (
                "sqlite:file:///data/a%20b.db?cache=shared",
                some("/data/a b.db"),
            ),
            ("sqlite:file://localhost/data/x.db", some("/data/x.db")),
            ("sqlite:file:rel.db#frag", some("rel.db")),
            ("sqlite:file:state.db?cache=shared&mode=memory", None),
            // A file unless every `mode` is `memory` (review): SQLite takes
            // the last, and a mixed list is checked as a file either way.
            (
                "sqlite:file:/data/state.db?mode=memory&mode=rwc",
                some("/data/state.db"),
            ),
            (
                "sqlite:file:/data/state.db?mode=rwc&mode=memory",
                some("/data/state.db"),
            ),
            (
                "sqlite:file:/data/state.db?mode=memory&mode%00ignored=rwc",
                some("/data/state.db"),
            ),
            (
                "sqlite:file:/data/state.db?mode=memory&mode=memory%00x",
                None,
            ),
            (
                "sqlite:file:/data/state.db?mode=Memory",
                some("/data/state.db"),
            ),
            // `%00` ends the name, as it does for SQLite (review).
            (
                "sqlite:file:/data/state.db%00ignored",
                some("/data/state.db"),
            ),
            ("sqlite::memory:", None),
            (":memory:", None),
            ("sqlite://:memory:", None),
            ("postgres://u@h/db", None),
        ] {
            assert_eq!(sqlite_ledger_file(conn), want, "{conn}");
        }
        // A decoded name that is not UTF-8 is still a file (review).
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            let path = sqlite_ledger_file("sqlite:file:/data/state%FF.db").unwrap();
            assert_eq!(path.as_os_str().as_bytes(), b"/data/state\xFF.db");
        }
    }

    /// Only what SQLite reads as `mode=rwc` changes, however it is written.
    #[test]
    fn sqlite_name_without_create_asks_for_no_new_file() {
        for (conn, want) in [
            ("sqlite:///data/state.db", "/data/state.db"),
            ("/data/state.db?mode=rwc", "/data/state.db?mode=rwc"),
            ("sqlite:///data/a#b.db", "/data/a#b.db"),
            ("sqlite:file:/data/state.db", "file:/data/state.db"),
            (
                "sqlite:file:/data/state.db?mode=rwc",
                "file:/data/state.db?mode=rw",
            ),
            (
                "file:///data/a%20b%3Fmode=rwc.db?cache=private&mode=rwc#part?mode=rwc",
                "file:///data/a%20b%3Fmode=rwc.db?cache=private&mode=rw",
            ),
            (
                "file:s.db?mode=rwc&m%6Fde=rw%63&mode%00x=rwc%00y",
                "file:s.db?mode=rw&mode=rw&mode=rw",
            ),
            (
                "file:s.db?mode=ro&x=mode=rwc&mode=memory&MODE=rwc&mode",
                "file:s.db?mode=ro&x=mode=rwc&mode=memory&MODE=rwc&mode",
            ),
        ] {
            assert_eq!(sqlite_name_without_create(conn), want, "{conn}");
        }
    }

    /// #733: `security` defaults off, and a misspelt key in it is refused.
    #[test]
    fn the_security_section_defaults_off_and_refuses_unknown_keys() {
        let cfg = VtopConfig::from_yaml_str(tuning_base()).unwrap();
        assert!(!cfg.security.allow_loose_secret_permissions);
        let err = VtopConfig::from_yaml_str(&format!(
            "{}security:\n  allow_loose_secret_permission: true\n",
            tuning_base()
        ))
        .unwrap_err()
        .to_string();
        assert!(err.contains("allow_loose_secret_permission"), "{err}");
    }

    /// #733: the files `vtopctl validate` checks, by kind, without reading
    /// any of them.
    #[test]
    fn secret_files_lists_the_key_files_the_secret_file_and_an_inline_sqlite_ledger() {
        use crate::secret_file::SecretFileKind::*;
        let section = KEYRING.replace("/run/secrets/q4", "/keys/q4");
        let mut cfg = VtopConfig::from_yaml_str(&with_manifest(&section)).unwrap();
        cfg.engine.state_store = StateStoreConfig::Inline("sqlite:///data/s.db".into());
        let files: Vec<_> = cfg
            .secret_files()
            .into_iter()
            .map(|f| (f.kind, f.path.display().to_string()))
            .collect();
        assert_eq!(
            files,
            [
                (ManifestKey, "/keys/q4".to_owned()),
                (StateStoreDatabase, "/data/s.db".to_owned()),
                (StateStoreDatabase, "/data/s.db-wal".to_owned()),
                (StateStoreDatabase, "/data/s.db-shm".to_owned()),
            ]
        );
        cfg.engine.state_store = StateStoreConfig::File(StateStoreFileRef {
            file: "/run/secrets/store".into(),
        });
        let kinds: Vec<_> = cfg.secret_files().into_iter().map(|f| f.kind).collect();
        assert_eq!(kinds, [ManifestKey, StateStoreSecret]);
        cfg.engine.state_store = StateStoreConfig::Inline("sqlite::memory:".into());
        assert_eq!(cfg.secret_files().len(), 1);
    }

    #[test]
    fn polling_knobs_default_when_absent() {
        // Back-compat: every config written before these fields existed must
        // still parse, and must get the tuned defaults rather than 0 (which
        // would busy-spin) or the old hard-coded 2s-per-source.
        let cfg: BatchingConfig = serde_yaml::from_str("{}").unwrap();
        assert_eq!(cfg.source_poll_wait_ms, 250);
        assert_eq!(cfg.idle_poll_interval_ms, 2_000);
    }

    #[test]
    fn zero_idle_poll_interval_is_rejected() {
        // Zero would busy-wait: an idle cycle takes a Duration::ZERO backoff and
        // re-runs discovery/reads as fast as the CPU allows. A poll wait of zero
        // is fine by contrast (a non-blocking poll), so only the idle interval
        // is constrained.
        let yaml = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching:
  idle_poll_interval_ms: 0
compression: {}
sources:
  file:
    enabled: true
    paths: ["/data/*.log"]
upload:
  bucket: telemetry-data
  backend: s3_native
"#;
        let cfg: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("idle_poll_interval_ms"),
            "unexpected error: {err}"
        );

        // A zero poll wait must still be accepted.
        let ok = yaml.replace("idle_poll_interval_ms: 0", "source_poll_wait_ms: 0");
        let cfg: VtopConfig = serde_yaml::from_str(&ok).unwrap();
        cfg.validate()
            .expect("source_poll_wait_ms: 0 is legitimate");
    }

    /// #556: the two request deadlines default to bounded values, can be set,
    /// and a zero would fail every request before it started so it is refused
    /// at load time rather than at first use.
    #[test]
    fn the_request_deadlines_default_are_settable_and_refuse_zero() {
        let yaml = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources:
  file:
    enabled: true
    paths: ["/data/*.log"]
upload:
  bucket: telemetry-data
  backend: s3_native
"#;
        let cfg: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.upload.request_timeout_seconds, 300);
        assert_eq!(cfg.engine.state_store_timeout_seconds, 30);

        let set = yaml
            .replace(
                "  work_dir: /tmp/work",
                "  work_dir: /tmp/work\n  state_store_timeout_seconds: 7",
            )
            .replace(
                "  backend: s3_native",
                "  backend: s3_native\n  request_timeout_seconds: 45",
            );
        let cfg: VtopConfig = serde_yaml::from_str(&set).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.upload.request_timeout_seconds, 45);
        assert_eq!(cfg.engine.state_store_timeout_seconds, 7);

        for (from, to, name) in [
            (
                "  backend: s3_native",
                "  backend: s3_native\n  request_timeout_seconds: 0",
                "upload.request_timeout_seconds",
            ),
            (
                "  work_dir: /tmp/work",
                "  work_dir: /tmp/work\n  state_store_timeout_seconds: 0",
                "engine.state_store_timeout_seconds",
            ),
        ] {
            let cfg: VtopConfig = serde_yaml::from_str(&yaml.replace(from, to)).unwrap();
            let err = cfg.validate().unwrap_err().to_string();
            assert!(err.contains(name) && err.contains("> 0"), "{err}");
        }

        // A backend that never reads the setting is not refused over it.
        let other = yaml.replace(
            "  backend: s3_native",
            "  backend: mock\n  request_timeout_seconds: 0",
        );
        let cfg: VtopConfig = serde_yaml::from_str(&other).unwrap();
        cfg.validate().unwrap();

        // The body floor (#663): 4 KiB/s unless set, settable, and never zero
        // on the backend that divides by it.
        let cfg: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.upload.request_min_bytes_per_second, 4096);
        let set = yaml.replace(
            "  backend: s3_native",
            "  backend: s3_native\n  request_min_bytes_per_second: 1024",
        );
        let cfg: VtopConfig = serde_yaml::from_str(&set).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.upload.request_min_bytes_per_second, 1024);
        let zero = yaml.replace(
            "  backend: s3_native",
            "  backend: s3_native\n  request_min_bytes_per_second: 0",
        );
        let cfg: VtopConfig = serde_yaml::from_str(&zero).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("upload.request_min_bytes_per_second") && err.contains("> 0"),
            "{err}"
        );
        let other = yaml.replace(
            "  backend: s3_native",
            "  backend: mock\n  request_min_bytes_per_second: 0",
        );
        let cfg: VtopConfig = serde_yaml::from_str(&other).unwrap();
        cfg.validate().unwrap();
    }

    #[test]
    fn concurrency_knob_defaults_and_rejects_zero() {
        // Absent -> tuned default (not 1, which would be the old serial
        // behaviour, and not 0, which would flush nothing).
        let cfg: BatchingConfig = serde_yaml::from_str("{}").unwrap();
        assert_eq!(cfg.max_concurrent_batches, 8);

        let yaml = r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching:
  max_concurrent_batches: 0
compression: {}
sources:
  file:
    enabled: true
    paths: ["/data/*.log"]
upload:
  bucket: telemetry-data
  backend: s3_native
"#;
        let cfg: VtopConfig = serde_yaml::from_str(yaml).unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("max_concurrent_batches"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn polling_knobs_are_overridable() {
        let cfg: BatchingConfig =
            serde_yaml::from_str("source_poll_wait_ms: 50\nidle_poll_interval_ms: 100").unwrap();
        assert_eq!(cfg.source_poll_wait_ms, 50);
        assert_eq!(cfg.idle_poll_interval_ms, 100);
    }

    fn ceiling_config(batching: &str, upload_extra: &str) -> VtopConfig {
        let yaml = format!(
            r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {batching}
compression: {{}}
sources:
  file:
    enabled: true
    paths: ["/data/*.log"]
upload:
  bucket: telemetry-data
{upload_extra}"#
        );
        serde_yaml::from_str(&yaml).expect("the test yaml parses")
    }

    #[test]
    fn a_batch_width_above_the_operator_ceiling_is_refused_naming_both_numbers() {
        let cfg = ceiling_config(
            "{max_concurrent_batches: 16}",
            "  max_concurrency_ceiling: 12\n",
        );
        let msg = cfg
            .validate()
            .expect_err("a knob above the operator's ceiling must not load (#481)")
            .to_string();
        assert!(
            msg.contains("max_concurrent_batches = 16")
                && msg.contains("max_concurrency_ceiling = 12"),
            "the refusal must name BOTH numbers — the fix is a choice between them: {msg}"
        );
        // The boundary is legal: the ceiling is a maximum, not a strict bound.
        ceiling_config(
            "{max_concurrent_batches: 12}",
            "  max_concurrency_ceiling: 12\n",
        )
        .validate()
        .expect("a width equal to the ceiling is within it");
    }

    #[test]
    fn a_config_without_either_ceiling_behaves_exactly_as_today() {
        // The default is unset (#481): a config that sets only the knob loads,
        // carries no ceiling and no cap, and resolves the width it did before —
        // including a width far above anything a ceiling would have allowed.
        let cfg = ceiling_config("{max_concurrent_batches: 64}", "");
        cfg.validate()
            .expect("no ceiling means the knob is its own ceiling, as before");
        assert_eq!(cfg.upload.max_concurrency_ceiling, None);
        assert_eq!(cfg.upload.max_egress_bytes_per_second, None);
        assert_eq!(
            cfg.upload
                .resolved_upload_ceiling(cfg.batching.max_concurrent_batches),
            64,
            "an unset ceiling must not narrow the width"
        );
    }

    #[test]
    fn an_adaptive_floor_above_the_operator_ceiling_is_refused_naming_both() {
        // The floor is the defeat mechanism a minimum-rate setting provides in
        // commercial designs (#481): a width that refuses to fall below N is a
        // width of at least N, whatever the ceiling says. Refused BY NAME, even
        // though the same config also breaks another bound, so the operator is
        // told about the ceiling rather than about something else.
        let cfg = ceiling_config(
            "{max_concurrent_batches: 8, adaptive_width: {enabled: true, min_width: 6}}",
            "  max_concurrency_ceiling: 4\n",
        );
        let msg = cfg
            .validate()
            .expect_err("a floor above the operator ceiling must not load")
            .to_string();
        assert!(
            msg.contains("min_width = 6") && msg.contains("max_concurrency_ceiling = 4"),
            "the refusal names the floor and the ceiling: {msg}"
        );
    }

    #[test]
    fn a_transport_width_above_the_ceiling_is_refused_at_the_door_a_tier_copy_crosses() {
        // `vtopctl tier` builds its backend from a bare UploadConfig and never
        // runs VtopConfig::validate (a previous review found a bound enforced
        // only there was bypassed). validate_transports is the door
        // build_backend crosses, so the check must fire THERE — for every
        // backend, since a ceiling is not a transport knob.
        for backend in ["s3_native", "mock"] {
            let upload: UploadConfig = serde_yaml::from_str(&format!(
                "bucket: b\nbackend: {backend}\nmax_concurrency_ceiling: 4\n\
                 transports:\n  tcp_tls:\n    max_concurrency: 9\n"
            ))
            .unwrap();
            let msg = upload
                .validate_transports()
                .expect_err("a tuned width above the ceiling must be refused on the tier path")
                .to_string();
            assert!(
                msg.contains("tcp_tls.max_concurrency = 9")
                    && msg.contains("max_concurrency_ceiling = 4"),
                "[{backend}] names both numbers: {msg}"
            );
        }
        // And the engine's load refuses it too, via the same door.
        let cfg = ceiling_config(
            "{max_concurrent_batches: 4}",
            "  max_concurrency_ceiling: 4\n  transports:\n    tcp_tls:\n      max_concurrency: 9\n",
        );
        let msg = cfg
            .validate()
            .expect_err("the engine load crosses the same door")
            .to_string();
        assert!(msg.contains("max_concurrency = 9"), "{msg}");
    }

    #[test]
    fn a_zero_or_sub_minimum_cap_and_a_zero_ceiling_are_refused_not_reinterpreted() {
        // Zero must not mean "disabled" — unset is how a ceiling is disabled —
        // and a zero rate would pace every body forever: an engine that looks
        // healthy and uploads nothing.
        for rate in [0, MIN_EGRESS_BYTES_PER_SECOND - 1] {
            let upload: UploadConfig =
                serde_yaml::from_str(&format!("bucket: b\nmax_egress_bytes_per_second: {rate}\n"))
                    .unwrap();
            let msg = upload
                .validate_transports()
                .expect_err("a cap below the minimum must be refused")
                .to_string();
            assert!(
                msg.contains(&format!("max_egress_bytes_per_second = {rate}"))
                    && msg.contains(&MIN_EGRESS_BYTES_PER_SECOND.to_string()),
                "names the cap and the minimum: {msg}"
            );
        }
        let at_floor: UploadConfig = serde_yaml::from_str(&format!(
            "bucket: b\nmax_egress_bytes_per_second: {MIN_EGRESS_BYTES_PER_SECOND}\n"
        ))
        .unwrap();
        at_floor
            .validate_transports()
            .expect("the minimum itself is accepted");

        let zero_ceiling: UploadConfig =
            serde_yaml::from_str("bucket: b\nmax_concurrency_ceiling: 0\n").unwrap();
        let msg = zero_ceiling
            .validate_transports()
            .expect_err("a zero ceiling admits nothing and must be refused")
            .to_string();
        assert!(msg.contains("max_concurrency_ceiling"), "{msg}");
    }

    /// #684: the Object Lock profile's config, through the real door
    /// (`from_yaml_str` then `validate`). Written against YAML only, so the
    /// same test compiles on a tree without the profile, where the block is
    /// an unknown key that is silently ignored and every refusal below is
    /// missing.
    fn object_lock_config(upload_extra: &str) -> Result<VtopConfig, String> {
        let yaml = format!(
            r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {{}}
compression: {{}}
sources: {{}}
upload:
  bucket: telemetry-locked
{upload_extra}"#
        );
        let cfg = VtopConfig::from_yaml_str(&yaml).map_err(|e| e.to_string())?;
        cfg.validate().map_err(|e| e.to_string())?;
        Ok(cfg)
    }

    #[test]
    fn an_object_lock_block_is_checked_and_refused_naming_its_keys() {
        let versioned = "  require_object_versioning: true\n";
        // Accepted at both ends of the range, in either mode.
        for (mode, days) in [("governance", 1), ("compliance", 3650)] {
            object_lock_config(&format!(
                "{versioned}  object_lock:\n    mode: {mode}\n    retain_days: {days}\n"
            ))
            .unwrap_or_else(|e| panic!("{mode} for {days} days is valid: {e}"));
        }
        // A mode that is not one is refused at the parse, naming both.
        let msg = object_lock_config(&format!(
            "{versioned}  object_lock:\n    mode: strict\n    retain_days: 30\n"
        ))
        .expect_err("an unknown mode must be refused");
        assert!(
            msg.contains("strict") && msg.contains("governance") && msg.contains("compliance"),
            "the refusal names the bad mode and the valid ones: {msg}"
        );
        // retain_days outside 1..=3650.
        for days in [0, 3651] {
            let msg = object_lock_config(&format!(
                "{versioned}  object_lock:\n    mode: governance\n    retain_days: {days}\n"
            ))
            .expect_err("a retention outside the range must be refused");
            assert!(
                msg.contains(&format!("upload.object_lock.retain_days = {days}"))
                    && msg.contains("1..=3650"),
                "the refusal names the key, the value and the range: {msg}"
            );
        }
        // Without versioning: names both keys and what to set.
        let msg = object_lock_config("  object_lock:\n    mode: governance\n    retain_days: 30\n")
            .expect_err("Object Lock without versioning must be refused");
        assert!(
            msg.contains("upload.object_lock")
                && msg.contains("upload.require_object_versioning: true"),
            "{msg}"
        );
        // With create_bucket: names both keys and what to do.
        let msg = object_lock_config(&format!(
            "{versioned}  create_bucket: true\n  object_lock:\n    mode: governance\n    retain_days: 30\n"
        ))
        .expect_err("Object Lock with create_bucket must be refused");
        assert!(
            msg.contains("upload.object_lock")
                && msg.contains("upload.create_bucket")
                && msg.contains("Create the bucket with Object Lock enabled"),
            "{msg}"
        );
        // A misspelled key inside the block is refused, not ignored.
        let msg = object_lock_config(&format!(
            "{versioned}  object_lock:\n    mode: governance\n    retain_day: 30\n"
        ))
        .expect_err("a misspelled key in a retention policy must be refused");
        assert!(msg.contains("retain_day"), "{msg}");
        // Another backend is refused at config load, as `vtopctl validate`
        // runs it, not only when the engine builds the backend (review of
        // #708).
        let msg = object_lock_config(&format!(
            "{versioned}  backend: localfs\n  local_path: /tmp/x\n  object_lock:\n    mode: governance\n    retain_days: 30\n"
        ))
        .expect_err("a backend that cannot lock must be refused at load");
        assert!(
            msg.contains("upload.object_lock")
                && msg.contains("localfs")
                && msg.contains("s3_native"),
            "{msg}"
        );
    }

    #[test]
    fn without_an_object_lock_block_nothing_changes() {
        // The default: no block, and none of the rules above applies, even
        // with create_bucket set and versioning off.
        object_lock_config("  create_bucket: true\n").expect("valid as before");
    }

    #[test]
    fn a_server_side_encryption_block_parses_every_mode_and_refuses_the_rest() {
        let default = object_lock_config("  create_bucket: true\n").expect("valid as before");
        assert_eq!(
            default.upload.server_side_encryption.mode,
            ServerSideEncryptionMode::None,
            "no block is no encryption"
        );
        assert!(!default.upload.server_side_encryption.is_requested());

        for (block, mode, key, bucket_key) in [
            ("mode: none", ServerSideEncryptionMode::None, None, false),
            ("mode: sse-s3", ServerSideEncryptionMode::SseS3, None, false),
            // No key id is a mode of its own: the store's default KMS key.
            ("mode: sse-kms", ServerSideEncryptionMode::SseKms, None, false),
            (
                "mode: sse-kms\n    kms_key_id: arn:aws:kms:eu-west-1:111122223333:key/abc\n    bucket_key: true",
                ServerSideEncryptionMode::SseKms,
                Some("arn:aws:kms:eu-west-1:111122223333:key/abc"),
                true,
            ),
        ] {
            let cfg = object_lock_config(&format!("  server_side_encryption:\n    {block}\n"))
                .unwrap_or_else(|e| panic!("{block}: {e}"));
            let sse = &cfg.upload.server_side_encryption;
            assert_eq!(sse.mode, mode, "{block}");
            assert_eq!(sse.kms_key_id.as_deref(), key, "{block}");
            assert_eq!(sse.bucket_key, bucket_key, "{block}");
        }

        for (block, names) in [
            ("mode: sse-c", "sse-c"),
            (
                "mode: sse-s3\n    kms_key_id: k",
                "upload.server_side_encryption.kms_key_id",
            ),
            (
                "mode: sse-s3\n    bucket_key: true",
                "upload.server_side_encryption.bucket_key",
            ),
            ("kms_key_id: k", "upload.server_side_encryption.kms_key_id"),
            (
                "mode: sse-kms\n    kms_key_id: \"\"",
                "upload.server_side_encryption.kms_key_id",
            ),
            (
                "mode: sse-kms\n    kms_key_id: \"a b\"",
                "upload.server_side_encryption.kms_key_id",
            ),
            ("mode: sse-kms\n    kms_key: k", "kms_key"),
        ] {
            let msg = object_lock_config(&format!("  server_side_encryption:\n    {block}\n"))
                .expect_err(block);
            assert!(msg.contains(names), "{block}: {msg}");
        }
    }

    #[test]
    fn server_side_encryption_is_refused_at_load_on_every_backend_but_s3_native() {
        for backend in [
            "localfs",
            "s3cmd",
            "awscli",
            "minio",
            "mock",
            "mock_fail",
            "mock_limited",
        ] {
            for mode in ["sse-s3", "sse-kms"] {
                let msg = object_lock_config(&format!(
                    "  backend: {backend}\n  local_path: /tmp/x\n  server_side_encryption:\n    mode: {mode}\n"
                ))
                .expect_err(backend);
                assert!(
                    msg.contains("upload.server_side_encryption")
                        && msg.contains(backend)
                        && msg.contains("s3_native"),
                    "[{backend} {mode}] {msg}"
                );
            }
            // The default is not a request: `none` is accepted anywhere. (The
            // block's own rule, not a whole config: a command backend also
            // needs a binary path, which is not what is under test.)
            let upload: UploadConfig = serde_yaml::from_str(&format!(
                "bucket: b\nbackend: {backend}\nserver_side_encryption:\n  mode: none\n"
            ))
            .unwrap();
            upload
                .validate_server_side_encryption()
                .unwrap_or_else(|e| panic!("[{backend}] mode none is accepted: {e}"));
        }
        object_lock_config("  backend: s3_native\n  server_side_encryption:\n    mode: sse-s3\n")
            .expect("s3_native honours it");
    }

    #[test]
    fn parses_streams() {
        let yaml = r#"
streams:
  - source_name: app_events
    source_type: kafka
    format: cef
    tenant: default
    s3_source_name: app
    retention_class: standard
"#;
        let s: StreamsConfig = serde_yaml::from_str(yaml).unwrap();
        let m = s.lookup("app_events").unwrap();
        assert_eq!(m.source_type, SourceType::Kafka);
        assert_eq!(m.s3_source_name.as_deref(), Some("app"));
    }

    /// #732 (A2): a Kafka source link that crosses the network unencrypted
    /// is said on every start and in `vtopctl validate`; TLS, a link on
    /// loopback alone, or a disabled source stays quiet.
    #[test]
    fn a_plaintext_kafka_source_off_loopback_is_warned_about() {
        fn kafka(protocol: Option<&str>, servers: &[&str]) -> KafkaSourceConfig {
            KafkaSourceConfig {
                enabled: true,
                bootstrap_servers: servers.iter().map(|s| (*s).to_owned()).collect(),
                consumer_group: default_group(),
                topic_include_regex: default_include(),
                topic_exclude_regex: default_exclude(),
                auto_offset_reset: default_offset_reset(),
                enable_auto_commit: false,
                security_protocol: protocol.map(str::to_owned),
                sasl_mechanism: None,
                sasl_username: None,
                sasl_password_env: None,
                ssl_ca_location: None,
                ssl_certificate_location: None,
                ssl_key_location: None,
                ssl_key_password_env: None,
            }
        }
        let unset = kafka_plaintext_warning(&kafka(None, &["kafka-1:9092", "localhost:9092"]))
            .expect("unset is librdkafka's plaintext");
        assert!(
            unset.contains("unset, so librdkafka's default `plaintext`")
                && unset.contains("kafka-1:9092")
                && !unset.contains("localhost:9092")
                && unset.contains("unencrypted")
                && unset.contains("The engine connects anyway")
                && unset.contains("`ssl`"),
            "{unset}"
        );
        let sasl = kafka_plaintext_warning(&kafka(Some("SASL_PLAINTEXT"), &["10.0.0.5:9092"]))
            .expect("SASL over plaintext");
        assert!(
            sasl.contains("`sasl_plaintext`")
                && sasl.contains("the SASL exchange")
                && sasl.contains("`sasl_ssl`"),
            "{sasl}"
        );
        assert!(kafka_plaintext_warning(&kafka(Some("plaintext"), &["broker:9092"])).is_some());

        for quiet in [
            kafka(Some("ssl"), &["kafka-1:9093"]),
            kafka(Some("SASL_SSL"), &["kafka-1:9093"]),
            kafka(
                None,
                &[
                    "localhost:9092",
                    "127.0.0.1:9092",
                    "[::1]:9092",
                    "::1",
                    "PLAINTEXT://127.0.0.2:9092",
                ],
            ),
            KafkaSourceConfig {
                enabled: false,
                ..kafka(None, &["kafka-1:9092"])
            },
        ] {
            assert_eq!(kafka_plaintext_warning(&quiet), None, "{quiet:?}");
        }

        let mut cfg: VtopConfig = serde_yaml::from_str(
            r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {}
compression: {}
sources:
  kafka:
    enabled: true
    bootstrap_servers: ["kafka:9092"]
upload:
  bucket: telemetry-data
"#,
        )
        .unwrap();
        assert!(
            cfg.warnings()
                .iter()
                .any(|w| w.starts_with("sources.kafka.security_protocol is unset")),
            "{:?}",
            cfg.warnings()
        );
        cfg.sources.kafka.as_mut().unwrap().security_protocol = Some("ssl".to_owned());
        assert!(cfg.warnings().is_empty(), "{:?}", cfg.warnings());
    }
}

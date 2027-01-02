//! The config corpus (#743): every example config the repository commits, and
//! every config snippet its documentation shows, parses under this build.
//!
//! An operator copies these. A change that makes `config.yaml` stricter, drops
//! a key, renames one or changes what a value may be breaks a file in the
//! documentation without any other test noticing, because those tests build
//! their configs from scratch. This test reads the files themselves.
//!
//! - `examples/config.yaml` parses as an engine config and passes `validate`;
//!   `examples/streams.yaml` parses as the per-source overrides. So does every
//!   profile in [`EXAMPLE_PROFILES`].
//! - Every fenced `yaml` block in the Markdown (the docs, the README, the Helm
//!   chart's README) is classified by what it is, and each kind is checked:
//!   an engine config fragment (top-level keys are engine sections) is
//!   overlaid on the example config and must then parse and validate; a
//!   `streams` list parses as the overrides; a `vtopctl` client config parses
//!   as one. A block that is not a VTOP config (a Kubernetes manifest, a
//!   Compose file, an alert rule, Helm values) is recognised by its first key
//!   and skipped. A block that is none of these fails the test: classify it
//!   here when it is added, so a snippet is never silently unchecked.
//! - Node configs (`vtop-node`) are checked by that crate's own corpus test,
//!   which has their types.

use serde_yaml::Value;
use std::path::{Path, PathBuf};
use vtop_core::config::{StreamsConfig, VtopConfig};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// A fenced YAML block of a Markdown file: where it starts and its text with
/// the fence's indentation removed.
struct Block {
    file: String,
    line: usize,
    text: String,
}

fn blocks_of(path: &Path) -> Vec<Block> {
    let name = path
        .strip_prefix(root())
        .unwrap_or(path)
        .to_string_lossy()
        .into_owned();
    let text = std::fs::read_to_string(path).expect("read markdown");
    let mut blocks = Vec::new();
    let mut open: Option<(usize, usize, Vec<String>)> = None; // (line, indent, body)
    for (index, line) in text.lines().enumerate() {
        let trimmed = line.trim_start();
        let indent = line.len() - trimmed.len();
        match &mut open {
            None => {
                if trimmed == "```yaml" || trimmed == "```yml" {
                    open = Some((index + 1, indent, Vec::new()));
                }
            }
            Some((start, fence_indent, body)) => {
                if trimmed == "```" {
                    blocks.push(Block {
                        file: name.clone(),
                        line: *start,
                        text: body.join("\n"),
                    });
                    open = None;
                } else {
                    let cut = line
                        .char_indices()
                        .take_while(|(i, c)| *i < *fence_indent && *c == ' ')
                        .count();
                    body.push(line[cut..].to_owned());
                }
            }
        }
    }
    blocks
}

fn markdown_files() -> Vec<PathBuf> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().and_then(|e| e.to_str()) == Some("md") {
                out.push(path);
            }
        }
    }
    let mut files = vec![root().join("README.md")];
    for dir in ["docs", "helm"] {
        walk(&root().join(dir), &mut files);
    }
    files.sort();
    files
}

/// Overlay `over` on `base`: mappings merge key by key, anything else replaces.
fn overlay(base: &mut Value, over: &Value) {
    match (base, over) {
        (Value::Mapping(base), Value::Mapping(over)) => {
            for (key, value) in over {
                match base.get_mut(key) {
                    Some(existing) => overlay(existing, value),
                    None => {
                        base.insert(key.clone(), value.clone());
                    }
                }
            }
        }
        (base, over) => *base = over.clone(),
    }
}

fn example_config_text() -> String {
    std::fs::read_to_string(root().join("examples/config.yaml")).expect("examples/config.yaml")
}

fn parse_engine(text: &str, what: &str) {
    let config = VtopConfig::from_yaml_str(text)
        .unwrap_or_else(|error| panic!("{what} does not parse as a config.yaml: {error}"));
    config
        .validate()
        .unwrap_or_else(|error| panic!("{what} does not validate: {error}"));
}

#[test]
fn the_example_config_parses_and_validates() {
    parse_engine(&example_config_text(), "examples/config.yaml");
}

/// Complete engine configs a guide offers as a profile to start from, beside
/// `examples/config.yaml`. Each must parse and validate as it stands.
const EXAMPLE_PROFILES: &[&str] = &["examples/industrial-edge/config.yaml"];

#[test]
fn every_example_profile_parses_and_validates() {
    for profile in EXAMPLE_PROFILES {
        let text = std::fs::read_to_string(root().join(profile))
            .unwrap_or_else(|error| panic!("{profile}: {error}"));
        parse_engine(&text, profile);
    }
}

/// The edge profile's claims about itself (docs/deploy/industrial-edge.md):
/// SHA-256, and a multipart threshold above the largest object a batch can
/// make, so every object is one PUT verified by the store's checksum; one or
/// two batches in flight; an egress cap; finished files deleted only after
/// their commit.
#[test]
fn the_edge_profile_keeps_every_object_below_the_multipart_threshold() {
    let text = std::fs::read_to_string(root().join("examples/industrial-edge/config.yaml"))
        .expect("examples/industrial-edge/config.yaml");
    let config = VtopConfig::from_yaml_str(&text).expect("the edge profile parses");
    assert_eq!(
        config.checksum.algorithm,
        vtop_core::ChecksumAlgorithm::Sha256
    );
    // A whole file is one record of at most max_bytes, and compression can
    // add a little to data that does not compress: the threshold sits well
    // above it, not at it.
    let max_bytes = config.batching.max_bytes as u64;
    assert!(
        config.upload.multipart_threshold_bytes >= 2 * max_bytes,
        "multipart_threshold_bytes {} is not well above batching.max_bytes {max_bytes}",
        config.upload.multipart_threshold_bytes
    );
    assert!((1..=2).contains(&config.batching.max_concurrent_batches));
    assert!(config.upload.max_egress_bytes_per_second.is_some());
    assert!(config.upload.require_strong_verification);
    let file = config.sources.file.as_ref().expect("a file source");
    assert!(file.whole_file && file.delete_after_commit);
    assert!(!file.delete_without_open_check);
}

#[test]
fn the_example_streams_file_parses() {
    let text = std::fs::read_to_string(root().join("examples/streams.yaml")).expect("streams");
    let streams = StreamsConfig::from_yaml_str(&text)
        .unwrap_or_else(|error| panic!("examples/streams.yaml does not parse: {error}"));
    assert!(!streams.streams.is_empty());
}

/// The whole-file profiles (docs/operate/verified-migration.md and
/// docs/operate/science-archive.md) parse and validate, and still set what
/// their guides rely on: whole files, stored uncompressed, SHA-256, strong
/// verification, a versioned bucket, a 0.4 manifest under a MAC keyring with
/// receipts, and one PUT per object below `max_bytes`. Lose any of these and
/// the manifest's digest is no longer the `sha256sum` of the source file, or
/// it is no longer proved by the store's own checksum.
#[test]
fn the_whole_file_profiles_parse_validate_and_keep_what_their_guides_rely_on() {
    use vtop_core::config::ObjectLockMode;
    use vtop_core::manifest::ManifestWriteVersion;
    use vtop_core::types::{ChecksumAlgorithm, CompressionType};
    for path in [
        "examples/migration/config.yaml",
        "examples/science-archive/config.yaml",
    ] {
        let text = std::fs::read_to_string(root().join(path)).expect(path);
        parse_engine(&text, path);
        let config = VtopConfig::from_yaml_str(&text).expect(path);
        let file = config
            .sources
            .file
            .as_ref()
            .unwrap_or_else(|| panic!("{path}: no sources.file"));
        assert!(file.enabled && file.whole_file, "{path}: whole_file");
        assert!(!file.delete_after_commit, "{path}: the source is kept");
        assert_eq!(config.compression.kind, CompressionType::None, "{path}");
        assert_eq!(
            config.checksum.algorithm,
            ChecksumAlgorithm::Sha256,
            "{path}"
        );
        assert_eq!(
            config.manifest.write_version,
            ManifestWriteVersion::V0_4,
            "{path}"
        );
        assert!(config.manifest.mac.is_some(), "{path}: the MAC keyring");
        assert!(config.manifest.verification_receipts, "{path}: receipts");
        let upload = &config.upload;
        assert_eq!(upload.backend, "s3_native", "{path}");
        assert!(upload.require_strong_verification, "{path}: strong");
        assert!(upload.require_object_versioning, "{path}: versioning");
        assert!(
            upload.multipart_threshold_bytes > config.batching.max_bytes as u64,
            "{path}: every object one PUT, verified by the store's checksum"
        );
        if path.contains("science") {
            let lock = upload
                .object_lock
                .as_ref()
                .unwrap_or_else(|| panic!("{path}: upload.object_lock is gone"));
            assert_eq!(lock.mode, ObjectLockMode::Governance, "{path}");
            assert!(lock.legal_hold, "{path}: legal hold");
            assert!(
                upload.server_side_encryption.is_requested(),
                "{path}: server-side encryption is off"
            );
        }
    }
}

/// What a block is, by its top-level keys.
#[derive(Debug, PartialEq)]
enum Kind {
    /// Sections of `config.yaml`.
    Engine,
    /// `streams.yaml`.
    Streams,
    /// `vtopctl meta` admin client config.
    AdminClient,
    /// `vtopctl node status` client config.
    NodeClient,
    /// A fragment of a `vtop-node` config (checked in that crate).
    NodeFragment,
    /// Not a VTOP config.
    Foreign(&'static str),
}

const ENGINE_SECTIONS: &[&str] = &[
    "engine",
    "batching",
    "compression",
    "checksum",
    "manifest_mac_key_env",
    "manifest",
    "sources",
    "upload",
    "partitioning",
    "security",
];

fn classify(value: &Value) -> Option<Kind> {
    let keys: Vec<String> = match value {
        Value::Mapping(map) => map
            .keys()
            .filter_map(|key| key.as_str().map(str::to_owned))
            .collect(),
        // A list at the top: an alert-rule list.
        Value::Sequence(_) => return Some(Kind::Foreign("a list (Prometheus alert rules)")),
        _ => return None,
    };
    let has = |name: &str| keys.iter().any(|key| key == name);
    let only = |allowed: &[&str]| keys.iter().all(|key| allowed.contains(&key.as_str()));
    if has("apiVersion") || has("kind") || has("spec") {
        return Some(Kind::Foreign("a Kubernetes manifest or pod spec"));
    }
    if has("services") {
        return Some(Kind::Foreign("a Compose file"));
    }
    if has("extraVolumes") || has("extraVolumeMounts") || has("replicaCount") {
        return Some(Kind::Foreign("Helm values"));
    }
    if has("streams") && only(&["streams"]) {
        return Some(Kind::Streams);
    }
    if has("endpoint")
        && only(&[
            "endpoint",
            "server_name",
            "transport",
            "ca_cert",
            "client_cert",
            "client_key",
            "peers",
        ])
    {
        return Some(Kind::AdminClient);
    }
    if has("range") && has("replicas") {
        return Some(Kind::NodeClient);
    }
    if [
        &["observability"][..],
        &["range"],
        &["lease"],
        &["backup_dir", "backup_max_files"],
    ]
    .into_iter()
    .any(only)
    {
        return Some(Kind::NodeFragment);
    }
    if !keys.is_empty() && only(ENGINE_SECTIONS) {
        return Some(Kind::Engine);
    }
    None
}

/// A placeholder the docs use for an identifier an operator fills in
/// (`8b1f...-...`): replaced by a distinct valid UUID each, so the rest is
/// parsed and two placeholders are never read as the same node.
fn without_placeholders(text: &str) -> String {
    const PLACEHOLDER: &str = "...-...";
    let mut out = String::new();
    for (number, line) in text.lines().enumerate() {
        let mut line = line.to_owned();
        if let Some(at) = line.find(PLACEHOLDER) {
            let start = line[..at]
                .trim_end_matches(|c: char| c.is_ascii_hexdigit())
                .len();
            line.replace_range(
                start..at + PLACEHOLDER.len(),
                &format!("aaaaaaaa-0000-0000-0000-{:012x}", number + 1),
            );
        }
        out.push_str(&line);
        out.push('\n');
    }
    out
}

#[test]
fn a_placeholder_is_replaced_behind_any_character() {
    const FIRST: &str = "aaaaaaaa-0000-0000-0000-000000000001";
    for before in ["", "id: ", "id: \"", "“", "é", "😀"] {
        for digits in ["", "8b1f"] {
            assert_eq!(
                without_placeholders(&format!("{before}{digits}...-... # x")),
                format!("{before}{FIRST} # x\n"),
                "{before:?} {digits:?}"
            );
        }
    }
}

fn temp_file(text: &str) -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().expect("temp file");
    std::fs::write(file.path(), text).expect("write");
    file
}

#[test]
fn every_yaml_snippet_in_the_docs_is_a_config_this_build_accepts() {
    let base: Value = serde_yaml::from_str(&example_config_text()).expect("example config");
    let mut checked = 0;
    let mut skipped = Vec::new();
    for path in markdown_files() {
        for block in blocks_of(&path) {
            let here = format!("{}:{}", block.file, block.line);
            let text = without_placeholders(&block.text);
            let value: Value = serde_yaml::from_str(&text)
                .unwrap_or_else(|error| panic!("{here}: the snippet is not YAML: {error}"));
            let kind = classify(&value).unwrap_or_else(|| {
                panic!(
                    "{here}: a YAML snippet that is not recognised. Add its kind to \
                     config_corpus.rs (and check it parses), so it is not left unchecked:\n{}",
                    block.text
                )
            });
            match kind {
                Kind::Engine => {
                    let mut merged = base.clone();
                    overlay(&mut merged, &value);
                    parse_engine(
                        &serde_yaml::to_string(&merged).expect("yaml"),
                        &format!("{here} (on the example config)"),
                    );
                    checked += 1;
                }
                Kind::Streams => {
                    StreamsConfig::from_yaml_str(&text).unwrap_or_else(|error| {
                        panic!("{here}: does not parse as streams.yaml: {error}")
                    });
                    checked += 1;
                }
                Kind::AdminClient => {
                    let file = temp_file(&text);
                    crate::meta_tools::load_admin_config(file.path())
                        .unwrap_or_else(|error| panic!("{here}: {error}"));
                    checked += 1;
                }
                Kind::NodeClient => {
                    let file = temp_file(&text);
                    crate::node_tools::load_config(file.path())
                        .unwrap_or_else(|error| panic!("{here}: {error}"));
                    checked += 1;
                }
                Kind::NodeFragment => skipped.push(format!("{here}: a vtop-node fragment")),
                Kind::Foreign(what) => skipped.push(format!("{here}: {what}")),
            }
        }
    }
    // The corpus is not empty: a scanner that finds nothing would pass.
    assert!(
        checked >= 10,
        "only {checked} snippets were checked; skipped: {skipped:#?}"
    );
}

//! ML-DSA (FIPS 204) signatures inside a version 0.4 manifest: which bytes
//! one covers, reading it, and checking it with a public key.
//!
//! In this module **signature** means ML-DSA and **MAC** means the keyed
//! BLAKE3 of [`super::keyring`], which older names call "signed". The two are
//! independent. The MAC needs the engine's secret to check. A signature needs
//! only the public key, so someone who holds no secret of the engine's can
//! check who wrote a manifest.
//!
//! The signature is the object `manifest.pq_signature`:
//!
//! ```json
//! {"alg": "ML-DSA-65", "key_id": "archive-2026", "sig": "<base64url, no padding>"}
//! ```
//!
//! It is pure ML-DSA with an empty context over
//!
//! ```text
//! "vtop-engine manifest signature v1\0" || len(alg) || alg || len(key_id) || key_id || C
//! ```
//!
//! where `C` is the document's canonical form (the bytes the self-hash and the
//! MAC are computed over) without `pq_signature`. The self-hash and the MAC are
//! computed WITH it: to a v0.8.0 or later reader that does not know the member,
//! it is one more authenticated field.
//!
//! Nothing here can stop a read of the manifest. A field that is malformed, or
//! from a newer release, is an outcome of [`super::ParsedManifest::verify_pq`],
//! and recovery, which relies on the MAC and the self-hash, never asks.
//!
//! The cryptography needs the `pq-signatures` feature. Without it every type
//! here but the signing key exists, and a present signature is reported as not
//! checked, never as verified.

use super::keyring::{shown_id, validate_key_id, KEY_LABEL_NONE, KEY_LABEL_OTHER, MAX_KEY_ID_LEN};
use crate::errors::VtopError;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use serde_json::Value;
use std::path::Path;

/// The member of the `manifest` block that holds a signature.
pub const PQ_SIGNATURE_MEMBER: &str = "pq_signature";
/// What every signed message starts with, so a signature made for a manifest
/// can never be presented as one made for anything else with the same key.
const DOMAIN: &[u8] = b"vtop-engine manifest signature v1\0";
/// The longest algorithm name this format carries, in bytes.
const MAX_ALG_LEN: usize = 16;
/// The longest `sig` that is decoded, in characters. The largest signature,
/// ML-DSA-87's 4627 bytes, is 6170.
const MAX_SIG_CHARS: usize = 6256;
/// The largest public key file read. An ML-DSA-87 key is 2592 bytes raw and
/// about 3600 as PEM.
const MAX_PUBLIC_KEY_FILE_BYTES: u64 = 8 * 1024;

/// An ML-DSA parameter set (FIPS 204, Table 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PqAlg {
    MlDsa44,
    MlDsa65,
    MlDsa87,
}

impl PqAlg {
    pub const ALL: [PqAlg; 3] = [PqAlg::MlDsa44, PqAlg::MlDsa65, PqAlg::MlDsa87];

    /// The name a manifest carries, and OpenSSL's.
    pub fn name(self) -> &'static str {
        match self {
            PqAlg::MlDsa44 => "ML-DSA-44",
            PqAlg::MlDsa65 => "ML-DSA-65",
            PqAlg::MlDsa87 => "ML-DSA-87",
        }
    }

    /// Exactly the names above: `ml-dsa-65` is not one.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|alg| alg.name() == name)
    }

    /// Bytes of a raw public key (FIPS 204, Table 2).
    pub fn public_key_len(self) -> usize {
        match self {
            PqAlg::MlDsa44 => 1312,
            PqAlg::MlDsa65 => 1952,
            PqAlg::MlDsa87 => 2592,
        }
    }

    /// Bytes of a signature (FIPS 204, Table 2).
    pub fn signature_len(self) -> usize {
        match self {
            PqAlg::MlDsa44 => 2420,
            PqAlg::MlDsa65 => 3309,
            PqAlg::MlDsa87 => 4627,
        }
    }

    /// The DER bytes before the raw key in this parameter set's
    /// SubjectPublicKeyInfo (RFC 9881: the algorithm identifier has no
    /// parameters). Every key of one set has the same ones.
    fn spki_prefix(self) -> [u8; 22] {
        // id-ml-dsa-44, -65 and -87 are 2.16.840.1.101.3.4.3.17, .18, .19.
        let oid_end = match self {
            PqAlg::MlDsa44 => 0x11,
            PqAlg::MlDsa65 => 0x12,
            PqAlg::MlDsa87 => 0x13,
        };
        // The bit string's content: the count of unused bits, then the key.
        // The whole sequence's: the 13-byte algorithm, the bit string's
        // 4-byte header, that content. Both need two length bytes (0x82).
        let bits = (self.public_key_len() + 1) as u16;
        let [bits_hi, bits_lo] = bits.to_be_bytes();
        let [all_hi, all_lo] = (13 + 4 + bits).to_be_bytes();
        [
            0x30, 0x82, all_hi, all_lo, // SEQUENCE
            0x30, 0x0b, // SEQUENCE: the algorithm
            0x06, 0x09, 0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x03, oid_end, // OID
            0x03, 0x82, bits_hi, bits_lo, 0x00, // BIT STRING, no unused bits
        ]
    }

    #[cfg(feature = "pq-signatures")]
    fn verification(self) -> &'static aws_lc_rs::signature::PqdsaVerificationAlgorithm {
        match self {
            PqAlg::MlDsa44 => &aws_lc_rs::signature::ML_DSA_44,
            PqAlg::MlDsa65 => &aws_lc_rs::signature::ML_DSA_65,
            PqAlg::MlDsa87 => &aws_lc_rs::signature::ML_DSA_87,
        }
    }

    #[cfg(feature = "pq-signatures")]
    fn signing(self) -> &'static aws_lc_rs::signature::PqdsaSigningAlgorithm {
        match self {
            PqAlg::MlDsa44 => &aws_lc_rs::signature::ML_DSA_44_SIGNING,
            PqAlg::MlDsa65 => &aws_lc_rs::signature::ML_DSA_65_SIGNING,
            PqAlg::MlDsa87 => &aws_lc_rs::signature::ML_DSA_87_SIGNING,
        }
    }
}

impl std::fmt::Display for PqAlg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// The message a signature covers, for the document `value` (a whole
/// manifest; a `pq_signature` it already carries is left out). The writer
/// signs this and the reader builds the same bytes through the same two
/// functions, so they cannot disagree about what was signed.
pub fn signature_input(value: &Value, alg: &str, key_id: &str) -> Result<Vec<u8>, VtopError> {
    message(alg, key_id, &signed_base(value)?)
}

/// `C`: the canonical form of the document without its signature.
fn signed_base(value: &Value) -> Result<Vec<u8>, VtopError> {
    let mut unsigned = value.clone();
    if let Some(block) = unsigned.get_mut("manifest").and_then(Value::as_object_mut) {
        block.remove(PQ_SIGNATURE_MEMBER);
    }
    super::canonical_auth_bytes_of(unsigned, "manifest")
}

/// The domain, then the algorithm and the key id with their lengths, then
/// `C`. With the names inside, a signature cannot be presented under another
/// key id or parameter set.
fn message(alg: &str, key_id: &str, base: &[u8]) -> Result<Vec<u8>, VtopError> {
    let mut out = Vec::with_capacity(DOMAIN.len() + 2 + alg.len() + key_id.len() + base.len());
    out.extend_from_slice(DOMAIN);
    for (what, text, max) in [
        ("algorithm", alg, MAX_ALG_LEN),
        ("key id", key_id, MAX_KEY_ID_LEN),
    ] {
        // The maximum is under 256, so the length is one byte.
        let len = u8::try_from(text.len())
            .ok()
            .filter(|&len| len > 0 && usize::from(len) <= max)
            .ok_or_else(|| {
                VtopError::Manifest(format!(
                    "a manifest signature's {what} must be 1 to {max} bytes"
                ))
            })?;
        out.push(len);
        out.extend_from_slice(text.as_bytes());
    }
    out.extend_from_slice(base);
    Ok(out)
}

/// Why a signature is certainly not good for this manifest and key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PqInvalid {
    /// `pq_signature`, or a member it needs, has the wrong shape.
    Malformed(&'static str),
    /// `sig` is not base64url without padding.
    BadBase64,
    /// `sig` is not as long as its algorithm's signatures.
    BadLength,
    /// The key is of another parameter set than the manifest names.
    AlgKeyMismatch { manifest: PqAlg, key: PqAlg },
    /// The signature does not verify.
    WrongSignature,
}

impl std::fmt::Display for PqInvalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PqInvalid::Malformed(why) => write!(f, "pq_signature is malformed: {why}"),
            PqInvalid::BadBase64 => {
                f.write_str("pq_signature is malformed: sig is not base64url without padding")
            }
            PqInvalid::BadLength => {
                f.write_str("pq_signature is malformed: sig has the wrong length for its algorithm")
            }
            PqInvalid::AlgKeyMismatch { manifest, key } => write!(
                f,
                "the manifest names {manifest} and the key is {key}, so the signature does not \
                 match this manifest and key"
            ),
            PqInvalid::WrongSignature => {
                f.write_str("the signature does not match this manifest and key")
            }
        }
    }
}

/// What only a newer build could judge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PqUnsupported {
    /// An algorithm this build does not know, cut at 16 characters.
    UnknownAlgorithm(String),
    /// A member of `pq_signature` this build does not know.
    UnknownMember,
}

impl std::fmt::Display for PqUnsupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            // Quoted and escaped: the name comes from storage.
            PqUnsupported::UnknownAlgorithm(name) => {
                write!(f, "algorithm {name:?} is newer than this build")
            }
            PqUnsupported::UnknownMember => {
                f.write_str("signature format is newer than this build")
            }
        }
    }
}

/// Why a well-formed signature was not checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PqNotChecked {
    NoKeyGiven,
    /// Built without the `pq-signatures` feature.
    BuildWithoutPqSupport,
}

impl std::fmt::Display for PqNotChecked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            PqNotChecked::NoKeyGiven => "no public key given",
            PqNotChecked::BuildWithoutPqSupport => "this build has no ML-DSA support",
        })
    }
}

/// What checking a manifest's signature found. Only [`PqOutcome::Verified`]
/// is ever reported as verified. "Could not check" (`NotChecked`,
/// `Unsupported`, `UnknownKey`) and "checked, and it is wrong" (`Invalid`) are
/// never the same value: a newer writer must not look like a forger, nor a
/// forger like a newer writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PqOutcome {
    /// Checked with a key the verifier holds, whose fingerprint is `key_fp`.
    Verified {
        alg: PqAlg,
        key_id: String,
        key_fp: String,
    },
    /// The manifest carries no signature, or is a version 0.1 to 0.3 one,
    /// which cannot: its hash would not cover the field.
    Absent,
    NotChecked(PqNotChecked),
    Unsupported(PqUnsupported),
    /// The manifest names a key id the verifier holds no key for.
    UnknownKey {
        key_id: String,
    },
    Invalid(PqInvalid),
}

impl PqOutcome {
    /// Every value of [`PqOutcome::as_str`].
    pub const RESULTS: [&'static str; 6] = [
        "verified",
        "absent",
        "not_checked",
        "unsupported",
        "unknown_key",
        "invalid",
    ];

    /// The outcome's name in JSON and as a metric label.
    pub fn as_str(&self) -> &'static str {
        match self {
            PqOutcome::Verified { .. } => "verified",
            PqOutcome::Absent => "absent",
            PqOutcome::NotChecked(_) => "not_checked",
            PqOutcome::Unsupported(_) => "unsupported",
            PqOutcome::UnknownKey { .. } => "unknown_key",
            PqOutcome::Invalid(_) => "invalid",
        }
    }

    pub fn is_verified(&self) -> bool {
        matches!(self, PqOutcome::Verified { .. })
    }

    /// Whether a check fails on this outcome: an invalid signature always,
    /// and with `require` everything but a verified one.
    pub fn fails(&self, require: bool) -> bool {
        matches!(self, PqOutcome::Invalid(_)) || (require && !self.is_verified())
    }
}

/// The report's words for an outcome, one line.
impl std::fmt::Display for PqOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PqOutcome::Verified {
                alg,
                key_id,
                key_fp,
            } => write!(
                f,
                "VERIFIED ({alg}, key id {}, key fp {key_fp})",
                printable_id(key_id)
            ),
            PqOutcome::Absent => f.write_str("ABSENT (the manifest carries no signature)"),
            PqOutcome::NotChecked(why) => write!(f, "PRESENT, NOT VERIFIED ({why})"),
            PqOutcome::Unsupported(why) => write!(f, "PRESENT, NOT VERIFIED ({why})"),
            PqOutcome::UnknownKey { key_id } => write!(
                f,
                "PRESENT, NOT VERIFIED (no key with id {}; add it to verify_keys)",
                shown_id(key_id)
            ),
            PqOutcome::Invalid(why) => write!(f, "INVALID ({why})"),
        }
    }
}

/// A verified id bare when it is one a config could hold, else quoted and
/// escaped: with a key given by file the id is still the manifest's own text.
fn printable_id(id: &str) -> String {
    if validate_key_id(id).is_ok() {
        id.to_owned()
    } else {
        shown_id(id)
    }
}

/// The signature member of a stored manifest, as far as it can be read
/// without a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PqField {
    Absent,
    /// Well formed, and not yet decoded or checked.
    Present {
        alg: PqAlg,
        key_id: String,
        sig_b64: String,
    },
    Unsupported {
        why: PqUnsupported,
        key_id: Option<String>,
    },
    Invalid {
        why: PqInvalid,
        key_id: Option<String>,
    },
}

impl PqField {
    /// Read the member from a version 0.4 document, and `C` when there is a
    /// signature to check. Every bound is applied here, before anything is
    /// copied or decoded. Never an error: see the module text.
    pub(super) fn read(value: &Value) -> (Self, Option<Vec<u8>>) {
        let member = value
            .get("manifest")
            .and_then(|block| block.get(PQ_SIGNATURE_MEMBER));
        let field = member.map_or(PqField::Absent, Self::from_member);
        if !matches!(field, PqField::Present { .. }) {
            return (field, None);
        }
        match signed_base(value) {
            Ok(base) => (field, Some(base)),
            // Not reachable: the member was found inside the block the
            // canonical form needs.
            Err(_) => (
                PqField::Invalid {
                    why: PqInvalid::Malformed("the manifest block is not an object"),
                    key_id: None,
                },
                None,
            ),
        }
    }

    fn from_member(member: &Value) -> Self {
        let malformed = |why, key_id: Option<&str>| PqField::Invalid {
            why: PqInvalid::Malformed(why),
            key_id: key_id.map(str::to_owned),
        };
        let Some(members) = member.as_object() else {
            return malformed("it is not an object", None);
        };
        let key_id = members
            .get("key_id")
            .and_then(Value::as_str)
            .filter(|id| (1..=MAX_KEY_ID_LEN).contains(&id.len()));
        // Before the shapes: what a newer format does with its other members
        // is not for this build to call malformed.
        if members
            .keys()
            .any(|name| !matches!(name.as_str(), "alg" | "key_id" | "sig"))
        {
            return PqField::Unsupported {
                why: PqUnsupported::UnknownMember,
                key_id: key_id.map(str::to_owned),
            };
        }
        let Some(name) = members
            .get("alg")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
        else {
            return malformed("alg must be a non-empty string", key_id);
        };
        // An unknown name of any length is a newer algorithm (NIST's
        // SLH-DSA-SHA2-128s is 17 characters), never a malformed one.
        let Some(alg) = PqAlg::from_name(name) else {
            return PqField::Unsupported {
                why: PqUnsupported::UnknownAlgorithm(name.chars().take(MAX_ALG_LEN).collect()),
                key_id: key_id.map(str::to_owned),
            };
        };
        let Some(key_id) = key_id else {
            return malformed("key_id must be a string of 1 to 64 bytes", None);
        };
        let Some(sig) = members.get("sig").and_then(Value::as_str) else {
            return malformed("sig must be a string", Some(key_id));
        };
        if sig.len() > MAX_SIG_CHARS {
            return PqField::Invalid {
                why: PqInvalid::BadLength,
                key_id: Some(key_id.to_owned()),
            };
        }
        PqField::Present {
            alg,
            key_id: key_id.to_owned(),
            sig_b64: sig.to_owned(),
        }
    }

    /// The algorithm the member names, for a report. An unknown one is cut
    /// at 16 characters; a malformed member names none.
    pub fn named_alg(&self) -> Option<&str> {
        match self {
            PqField::Present { alg, .. } => Some(alg.name()),
            PqField::Unsupported {
                why: PqUnsupported::UnknownAlgorithm(name),
                ..
            } => Some(name),
            _ => None,
        }
    }

    /// The key id the member names, when it is a string within the bound.
    /// It comes from storage: quote it in a message, never use it as a label.
    pub fn named_key_id(&self) -> Option<&str> {
        match self {
            PqField::Absent => None,
            PqField::Present { key_id, .. } => Some(key_id),
            PqField::Unsupported { key_id, .. } | PqField::Invalid { key_id, .. } => {
                key_id.as_deref()
            }
        }
    }
}

/// An ML-DSA public key, with the id manifests name it by, or none for a key
/// given on the command line.
#[derive(Clone, PartialEq, Eq)]
pub struct PqPublicKey {
    id: Option<String>,
    alg: PqAlg,
    raw: Vec<u8>,
}

impl std::fmt::Debug for PqPublicKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PqPublicKey")
            .field("id", &self.id)
            .field("alg", &self.alg)
            .field("fingerprint", &self.fingerprint())
            .finish()
    }
}

impl PqPublicKey {
    /// The raw key of FIPS 204. Its length says which parameter set it is.
    pub fn from_raw(raw: &[u8]) -> Result<Self, String> {
        let alg = PqAlg::ALL
            .into_iter()
            .find(|alg| alg.public_key_len() == raw.len())
            .ok_or_else(|| {
                format!(
                    "{} bytes is not an ML-DSA public key: give PEM (BEGIN PUBLIC KEY) or the \
                     raw key of 1312, 1952 or 2592 bytes",
                    raw.len()
                )
            })?;
        Ok(Self {
            id: None,
            alg,
            raw: raw.to_vec(),
        })
    }

    /// A PEM `PUBLIC KEY` (SubjectPublicKeyInfo), as `openssl pkey -pubout`
    /// writes it.
    pub fn from_pem(pem: &str) -> Result<Self, String> {
        let der = pem_block(pem, "PUBLIC KEY")?;
        PqAlg::ALL
            .into_iter()
            .find_map(|alg| {
                let raw = der.strip_prefix(alg.spki_prefix().as_slice())?;
                (raw.len() == alg.public_key_len()).then(|| Self {
                    id: None,
                    alg,
                    raw: raw.to_vec(),
                })
            })
            .ok_or_else(|| "its PEM is not an ML-DSA-44, ML-DSA-65 or ML-DSA-87 public key".into())
    }

    /// A key file's contents, PEM or raw. The error never quotes them: the
    /// file may be a private key given by mistake.
    pub fn from_file_bytes(bytes: &[u8]) -> Result<Self, String> {
        match std::str::from_utf8(bytes) {
            Ok(text) if text.trim_start().starts_with("-----BEGIN ") => Self::from_pem(text),
            _ => Self::from_raw(bytes),
        }
    }

    /// Read a key file: a regular file of at most 8 KiB. The error does not
    /// name the file; the caller does.
    pub fn from_file(path: &Path) -> Result<Self, String> {
        use std::io::Read;
        // Before it is opened: opening a named pipe waits for a writer.
        let metadata = std::fs::metadata(path).map_err(|e| e.to_string())?;
        if !metadata.is_file() {
            return Err("it is not a regular file".into());
        }
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .and_then(|file| {
                file.take(MAX_PUBLIC_KEY_FILE_BYTES + 1)
                    .read_to_end(&mut bytes)
            })
            .map_err(|e| e.to_string())?;
        if bytes.len() as u64 > MAX_PUBLIC_KEY_FILE_BYTES {
            return Err(format!(
                "it is larger than {MAX_PUBLIC_KEY_FILE_BYTES} bytes, so it is not an ML-DSA \
                 public key"
            ));
        }
        Self::from_file_bytes(&bytes)
    }

    /// The key as the one manifests name `id`.
    pub fn with_id(mut self, id: &str) -> Result<Self, String> {
        validate_key_id(id)?;
        self.id = Some(id.to_owned());
        Ok(self)
    }

    pub fn id(&self) -> Option<&str> {
        self.id.as_deref()
    }

    pub fn alg(&self) -> PqAlg {
        self.alg
    }

    pub fn raw(&self) -> &[u8] {
        &self.raw
    }

    /// The first 16 hex digits of the raw key's SHA-256, for telling two
    /// keys apart in a report.
    pub fn fingerprint(&self) -> String {
        let mut digest = crate::checksum::sha256_bytes(&self.raw);
        digest.truncate(16);
        digest
    }

    #[cfg(feature = "pq-signatures")]
    fn verifies(&self, message: &[u8], signature: &[u8]) -> bool {
        aws_lc_rs::signature::UnparsedPublicKey::new(self.alg.verification(), &self.raw)
            .verify(message, signature)
            .is_ok()
    }
}

/// The DER inside a PEM file of one block with this label.
fn pem_block(pem: &str, label: &str) -> Result<Vec<u8>, String> {
    let pem = pem.trim();
    let body = pem
        .strip_prefix(&format!("-----BEGIN {label}-----"))
        .and_then(|rest| rest.strip_suffix(&format!("-----END {label}-----")))
        .ok_or_else(|| {
            if label == "PUBLIC KEY" && pem.contains("PRIVATE KEY-----") {
                "it holds a private key; give the public key instead (openssl pkey -in KEY \
                 -pubout -out KEY.pub) and keep the private one with the signer"
                    .to_owned()
            } else {
                format!("it is not a PEM file of one {label} block")
            }
        })?;
    let text: Vec<u8> = body
        .bytes()
        .filter(|b| !b.is_ascii_whitespace())
        .collect();
    STANDARD
        .decode(text)
        .map_err(|_| format!("its {label} block is not base64"))
}

/// The public keys signatures are checked with, and whether a manifest
/// without a verified one fails.
#[derive(Debug, Clone, Default)]
pub struct PqVerifier {
    keys: Vec<PqPublicKey>,
    require: bool,
}

impl PqVerifier {
    /// Ids must differ, and at most one key may have none: a manifest is
    /// checked with one key, never with each in turn.
    pub fn new(keys: Vec<PqPublicKey>, require: bool) -> Result<Self, VtopError> {
        let mut seen = std::collections::BTreeSet::new();
        for key in &keys {
            if !seen.insert(key.id()) {
                return Err(VtopError::Config(match key.id() {
                    Some(id) => format!("signature verify key id {id:?} appears more than once"),
                    None => "only one signature public key without an id can be given".into(),
                }));
            }
        }
        Ok(Self { keys, require })
    }

    /// This verifier with `key` added, and with `require` turned on if either
    /// asks for it.
    pub fn extended(&self, key: Option<PqPublicKey>, require: bool) -> Result<Self, VtopError> {
        Self::new(
            self.keys.iter().cloned().chain(key).collect(),
            self.require || require,
        )
    }

    /// Whether anything but a verified signature is a failure.
    pub fn require(&self) -> bool {
        self.require
    }

    pub fn keys(&self) -> &[PqPublicKey] {
        &self.keys
    }

    /// The key for a manifest naming `id`: the one given without an id, when
    /// there is one (the operator chose it for this check), else the one with
    /// that id. Never a search.
    fn key_for(&self, id: &str) -> Option<&PqPublicKey> {
        let find = |id| self.keys.iter().find(|key| key.id() == id);
        find(None).or_else(|| find(Some(id)))
    }

    /// Check the signature `field` over `base` (`C`).
    pub(super) fn check(&self, field: &PqField, base: Option<&[u8]>) -> PqOutcome {
        let (alg, key_id, sig_b64) = match field {
            PqField::Absent => return PqOutcome::Absent,
            PqField::Unsupported { why, .. } => return PqOutcome::Unsupported(why.clone()),
            PqField::Invalid { why, .. } => return PqOutcome::Invalid(why.clone()),
            PqField::Present {
                alg,
                key_id,
                sig_b64,
            } => (*alg, key_id, sig_b64),
        };
        // What no key could make right is said without one.
        let signature = match URL_SAFE_NO_PAD.decode(sig_b64) {
            Ok(signature) if signature.len() == alg.signature_len() => signature,
            Ok(_) => return PqOutcome::Invalid(PqInvalid::BadLength),
            Err(_) => return PqOutcome::Invalid(PqInvalid::BadBase64),
        };
        if cfg!(not(feature = "pq-signatures")) {
            return PqOutcome::NotChecked(PqNotChecked::BuildWithoutPqSupport);
        }
        if self.keys.is_empty() {
            return PqOutcome::NotChecked(PqNotChecked::NoKeyGiven);
        }
        let Some(key) = self.key_for(key_id) else {
            return PqOutcome::UnknownKey {
                key_id: key_id.clone(),
            };
        };
        if key.alg != alg {
            return PqOutcome::Invalid(PqInvalid::AlgKeyMismatch {
                manifest: alg,
                key: key.alg,
            });
        }
        if verifies(key, key_id, base.unwrap_or_default(), &signature) {
            PqOutcome::Verified {
                alg,
                key_id: key_id.clone(),
                key_fp: key.fingerprint(),
            }
        } else {
            PqOutcome::Invalid(PqInvalid::WrongSignature)
        }
    }

    /// The `key_id` label for a check of `field`: the id of the key it is
    /// checked with, `none` where that key has no id or the manifest names
    /// none, `other` for an id this verifier does not hold. Never the
    /// manifest's own text, which is unbounded.
    fn key_label(&self, field: &PqField) -> &str {
        let Some(id) = field.named_key_id() else {
            return KEY_LABEL_NONE;
        };
        match self.key_for(id) {
            Some(key) => key.id().unwrap_or(KEY_LABEL_NONE),
            None => KEY_LABEL_OTHER,
        }
    }

    /// Count one check in `vtop_manifest_pq_signatures_total`, where a
    /// metrics registry exists.
    pub fn count(&self, field: &PqField, outcome: &PqOutcome) {
        if let Some(mx) = crate::telemetry::metrics() {
            mx.manifest_pq_signatures_total
                .with_label_values(&[self.key_label(field), outcome.as_str()])
                .inc();
        }
    }
}

#[cfg(feature = "pq-signatures")]
fn verifies(key: &PqPublicKey, key_id: &str, base: &[u8], signature: &[u8]) -> bool {
    message(key.alg.name(), key_id, base).is_ok_and(|m| key.verifies(&m, signature))
}

/// Not reached: [`PqVerifier::check`] returns before it in this build.
#[cfg(not(feature = "pq-signatures"))]
fn verifies(_: &PqPublicKey, _: &str, _: &[u8], _: &[u8]) -> bool {
    false
}

/// An ML-DSA private key. Nothing in this release writes a signature: this is
/// the primitive the tests sign with, and the writer's when there is one.
#[cfg(feature = "pq-signatures")]
pub struct PqSigningKey {
    alg: PqAlg,
    pair: aws_lc_rs::signature::PqdsaKeyPair,
}

#[cfg(feature = "pq-signatures")]
impl std::fmt::Debug for PqSigningKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PqSigningKey({}, [REDACTED])", self.alg)
    }
}

#[cfg(feature = "pq-signatures")]
impl PqSigningKey {
    /// A new random key.
    pub fn generate(alg: PqAlg) -> Result<Self, VtopError> {
        aws_lc_rs::signature::PqdsaKeyPair::generate(alg.signing())
            .map(|pair| Self { alg, pair })
            .map_err(|_| VtopError::Other(format!("generating an {alg} key failed")))
    }

    /// A PKCS#8 PEM `PRIVATE KEY`, as `openssl genpkey -algorithm ML-DSA-65`
    /// writes it. The error never quotes the file.
    pub fn from_pkcs8_pem(alg: PqAlg, pem: &str) -> Result<Self, String> {
        let der = pem_block(pem, "PRIVATE KEY")?;
        aws_lc_rs::signature::PqdsaKeyPair::from_pkcs8(alg.signing(), &der)
            .map(|pair| Self { alg, pair })
            .map_err(|_| format!("it is not an {alg} private key in PKCS#8"))
    }

    pub fn public_key(&self) -> PqPublicKey {
        use aws_lc_rs::signature::KeyPair as _;
        PqPublicKey {
            id: None,
            alg: self.alg,
            raw: self.pair.public_key().as_ref().to_vec(),
        }
    }

    /// The `pq_signature` member for the document `value`. It goes into the
    /// document before the self-hash and the MAC are computed: they cover it.
    pub fn sign(&self, key_id: &str, value: &Value) -> Result<Value, VtopError> {
        validate_key_id(key_id).map_err(VtopError::Manifest)?;
        let message = signature_input(value, self.alg.name(), key_id)?;
        let mut signature = vec![0; self.alg.signature_len()];
        let written = self
            .pair
            .sign(&message, &mut signature)
            .map_err(|_| VtopError::Manifest(format!("{} signing failed", self.alg)))?;
        signature.truncate(written);
        Ok(serde_json::json!({
            "alg": self.alg.name(),
            "key_id": key_id,
            "sig": URL_SAFE_NO_PAD.encode(signature),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The 22 bytes OpenSSL 3.5 writes before each parameter set's raw key
    /// (`openssl pkey -pubout -outform DER | xxd -l 22`).
    #[test]
    fn the_spki_prefixes_are_openssls() {
        for (alg, hex) in [
            (
                PqAlg::MlDsa44,
                "30820532300b060960864801650304031103820521 00",
            ),
            (
                PqAlg::MlDsa65,
                "308207b2300b0609608648016503040312038207a1 00",
            ),
            (
                PqAlg::MlDsa87,
                "30820a32300b060960864801650304031303820a21 00",
            ),
        ] {
            let want = hex::decode(hex.replace(' ', "")).unwrap();
            assert_eq!(alg.spki_prefix().as_slice(), want, "{alg}");
        }
    }

    /// Bounds hold on what is written too, and the lengths are in the
    /// message, so moving a character from one name to the next changes it.
    #[test]
    fn the_message_bounds_and_separates_its_names() {
        for (alg, id) in [
            ("", "k"),
            ("ML-DSA-65", ""),
            ("12345678901234567", "k"),
            ("ML-DSA-65", &"k".repeat(65)),
        ] {
            assert!(message(alg, id, b"{}").is_err(), "{alg:?} {id:?}");
        }
        for id in ["k", &"k".repeat(64)] {
            assert!(message("ML-DSA-65", id, b"{}").is_ok());
        }
        assert_ne!(
            message("ML-DSA-65", "k", b"{}").unwrap(),
            message("ML-DSA-6", "5k", b"{}").unwrap()
        );
    }

    /// The labels are a closed set and match the outcomes.
    #[test]
    fn every_result_label_is_an_outcomes() {
        let outcomes = [
            PqOutcome::Verified {
                alg: PqAlg::MlDsa65,
                key_id: "k".into(),
                key_fp: "f".into(),
            },
            PqOutcome::Absent,
            PqOutcome::NotChecked(PqNotChecked::NoKeyGiven),
            PqOutcome::Unsupported(PqUnsupported::UnknownMember),
            PqOutcome::UnknownKey { key_id: "k".into() },
            PqOutcome::Invalid(PqInvalid::WrongSignature),
        ];
        assert_eq!(outcomes.map(|o| o.as_str()), PqOutcome::RESULTS);
    }
}

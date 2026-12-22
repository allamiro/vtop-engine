//! ML-DSA manifest signatures on the command line: `vtopctl
//! verify-signature`, the two flags of `verify-manifest`, and the words both
//! and the scrub report an outcome in.

use std::io::Read;
use std::path::{Path, PathBuf};

use vtop_core::errors::VtopError;
use vtop_core::manifest::pq::PqInvalid;
use vtop_core::manifest::{
    ManifestKeyring, ParsedManifest, PqField, PqOutcome, PqPublicKey, PqVerifier,
    MAX_MANIFEST_BYTES,
};

/// `vtopctl verify-signature`'s exit status for a signature that is present
/// and wrong, or malformed.
pub const EXIT_INVALID: i32 = 2;
/// Its exit status when nothing was found wrong and nothing was verified: no
/// signature, one from a newer release, or one by another key.
pub const EXIT_NOT_VERIFIED: i32 = 3;

#[derive(Debug, clap::Args)]
pub struct VerifySignatureArgs {
    /// A manifest file, or `-` for standard input.
    #[arg(value_name = "MANIFEST")]
    file: PathBuf,
    /// The signer's ML-DSA public key: PEM (BEGIN PUBLIC KEY) or raw.
    #[arg(long, value_name = "FILE")]
    public_key: PathBuf,
}

/// The signature flags of `verify-manifest`.
#[derive(Debug, clap::Args)]
pub struct PqVerifyArgs {
    /// Check the manifest's ML-DSA signature with this public key (PEM or
    /// raw), whichever key id the manifest names, in place of the keys in
    /// security.manifest_signature.
    #[arg(long, value_name = "FILE")]
    pq_public_key: Option<PathBuf>,
    /// Fail unless the ML-DSA signature is verified: a manifest without one,
    /// or one that could not be checked, fails too.
    #[arg(long)]
    require_pq_signature: bool,
}

impl PqVerifyArgs {
    /// `keyring` with these flags on top of what its config set.
    pub fn apply(&self, keyring: &ManifestKeyring) -> Result<ManifestKeyring, VtopError> {
        if self.pq_public_key.is_none() && !self.require_pq_signature {
            return Ok(keyring.clone());
        }
        let key = self
            .pq_public_key
            .as_deref()
            .map(read_public_key)
            .transpose()?;
        let configured = keyring.pq_verifier().cloned().unwrap_or_default();
        Ok(keyring
            .clone()
            .with_pq_verifier(configured.extended(key, self.require_pq_signature)?))
    }
}

fn read_public_key(path: &Path) -> Result<PqPublicKey, VtopError> {
    PqPublicKey::from_file(path)
        .map_err(|why| VtopError::Config(format!("public key {}: {why}", path.display())))
}

/// Check `manifest`'s signature with `verifier` and count it.
pub(crate) fn check(manifest: &ParsedManifest, verifier: &PqVerifier) -> PqOutcome {
    let outcome = manifest.verify_pq(verifier);
    verifier.count(manifest.pq_field(), &outcome);
    outcome
}

/// `verify-manifest`'s signature line, its JSON, and whether it fails the
/// report.
pub(crate) fn report_line(
    manifest: &ParsedManifest,
    keyring: &ManifestKeyring,
) -> (String, serde_json::Value, bool) {
    let no_keys = PqVerifier::default();
    let verifier = keyring.pq_verifier().unwrap_or(&no_keys);
    let outcome = check(manifest, verifier);
    let failed = outcome.fails(verifier.require());
    let required = if failed && !matches!(outcome, PqOutcome::Invalid(_)) {
        "FAILED: a verified signature is required; "
    } else {
        ""
    };
    (
        format!("pq-signature    : {required}{outcome}"),
        outcome_json(manifest.pq_field(), &outcome),
        failed,
    )
}

/// The outcome for `--json`. `alg` and `key_id` are what the manifest names;
/// `key_fp` is the key that verified it, so it is there only when one did.
fn outcome_json(field: &PqField, outcome: &PqOutcome) -> serde_json::Value {
    let key_fp = match outcome {
        PqOutcome::Verified { key_fp, .. } => Some(key_fp),
        _ => None,
    };
    serde_json::json!({
        "outcome": outcome.as_str(),
        "verified": outcome.is_verified(),
        "alg": field.named_alg(),
        "key_id": field.named_key_id(),
        "key_fp": key_fp,
        "detail": outcome.to_string(),
    })
}

/// `vtopctl verify-signature`. 0 only for a verified signature, 1 when there
/// is no answer (a file that cannot be read, or is not a manifest or a key).
pub fn run_verify_signature(args: &VerifySignatureArgs, json: bool) -> i32 {
    match verify_signature(args) {
        Ok((manifest, outcome)) => {
            print_outcome(&args.file, &manifest, &outcome, json);
            match outcome {
                PqOutcome::Verified { .. } => 0,
                PqOutcome::Invalid(_) => EXIT_INVALID,
                PqOutcome::Absent
                | PqOutcome::NotChecked(_)
                | PqOutcome::Unsupported(_)
                | PqOutcome::UnknownKey { .. } => EXIT_NOT_VERIFIED,
            }
        }
        Err(e) => {
            eprintln!("error: {e}");
            1
        }
    }
}

fn verify_signature(args: &VerifySignatureArgs) -> Result<(ParsedManifest, PqOutcome), VtopError> {
    let verifier = PqVerifier::new(vec![read_public_key(&args.public_key)?], true)?;
    let bytes = read_manifest(&args.file)
        .map_err(|e| VtopError::Other(format!("manifest {}: {e}", args.file.display())))?;
    let manifest = ParsedManifest::from_slice(&bytes).map_err(|e| {
        VtopError::Other(format!(
            "manifest {} does not parse: {e}",
            args.file.display()
        ))
    })?;
    let outcome = manifest.verify_pq(&verifier);
    Ok((manifest, outcome))
}

/// At most one byte over the limit, so the parser refuses a longer file.
fn read_manifest(file: &Path) -> std::io::Result<Vec<u8>> {
    let limit = MAX_MANIFEST_BYTES as u64 + 1;
    let mut bytes = Vec::new();
    if file.as_os_str() == "-" {
        std::io::stdin()
            .lock()
            .take(limit)
            .read_to_end(&mut bytes)?;
    } else {
        std::fs::File::open(file)?
            .take(limit)
            .read_to_end(&mut bytes)?;
    }
    Ok(bytes)
}

const NOT_CHECKED_HERE: &str = "self-hash and MAC are not checked here; use verify-manifest";

fn print_outcome(file: &Path, manifest: &ParsedManifest, outcome: &PqOutcome, json: bool) {
    let mut report = outcome_json(manifest.pq_field(), outcome);
    if json {
        report["manifest"] = file.display().to_string().into();
        report["batch_id"] = manifest.fields().batch_id.as_str().into();
        report["note"] = NOT_CHECKED_HERE.into();
        println!("{report:#}");
        return;
    }
    println!("{}: {outcome}", file.display());
    // Which key to look for, when this was not it.
    if let (
        PqOutcome::Invalid(PqInvalid::WrongSignature | PqInvalid::AlgKeyMismatch { .. }),
        Some(id),
    ) = (outcome, manifest.pq_field().named_key_id())
    {
        // Escaped: it comes from the file.
        println!("the manifest names key id {id:?}");
    }
    println!("{NOT_CHECKED_HERE}");
}

/// End the process on a command line clap refused. clap exits 2, which is
/// `verify-signature`'s "invalid signature": there it is 1, so a script never
/// reads its own typing mistake as a forgery.
pub fn exit_on_usage(error: clap::Error) -> ! {
    if error.use_stderr() && std::env::args_os().any(|arg| arg == "verify-signature") {
        // Nothing is left to do about a closed standard error.
        let _ = error.print();
        std::process::exit(1);
    }
    error.exit()
}

//! Sign a manifest document with an ML-DSA key: vtop-core's half of
//! `scripts/compat/pq_manifest_oracle.py interop`, which has OpenSSL verify
//! the result. A test tool: it writes the signature and leaves the self-hash
//! and the MAC as they were, so its output is not a manifest to store.
//!
//! Usage: `pq_sign_manifest ML-DSA-65 KEY.pem KEY_ID IN.json OUT.json`

use std::error::Error;
use vtop_core::manifest::pq::{PqAlg, PqSigningKey, PQ_SIGNATURE_MEMBER};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [alg, key, key_id, input, output] = args.as_slice() else {
        return Err("usage: pq_sign_manifest ALG KEY.pem KEY_ID IN.json OUT.json".into());
    };
    let alg = PqAlg::from_name(alg).ok_or("ALG is ML-DSA-44, ML-DSA-65 or ML-DSA-87")?;
    let key = PqSigningKey::from_pkcs8_pem(alg, &std::fs::read_to_string(key)?)?;
    let mut doc: serde_json::Value = serde_json::from_slice(&std::fs::read(input)?)?;
    let signature = key.sign(key_id, &doc)?;
    doc["manifest"][PQ_SIGNATURE_MEMBER] = signature;
    std::fs::write(output, serde_json::to_vec_pretty(&doc)?)?;
    Ok(())
}

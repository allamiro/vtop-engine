//! Tells src/tls.rs whether the SDK takes a caller's rustls provider in this
//! build. It does only under `--cfg aws_sdk_unstable`, a flag for every
//! crate, set in `.cargo/config.toml`. The crate asks through a cfg of its
//! own, `vtop_s3_explicit_tls`, which can be declared here for
//! `unexpected_cfgs`.

fn main() {
    println!("cargo::rustc-check-cfg=cfg(vtop_s3_explicit_tls)");
    // The flags cargo gives rustc for this crate, wherever they were set.
    let flags = std::env::var("CARGO_ENCODED_RUSTFLAGS").unwrap_or_default();
    let flags: Vec<&str> = flags.split('\x1f').collect();
    let explicit = flags.contains(&"--cfg=aws_sdk_unstable")
        || flags
            .windows(2)
            .any(|pair| pair == ["--cfg", "aws_sdk_unstable"]);
    if explicit {
        println!("cargo::rustc-cfg=vtop_s3_explicit_tls");
    }
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-env-changed=CARGO_ENCODED_RUSTFLAGS");
}

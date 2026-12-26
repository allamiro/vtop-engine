//! The engine takes a renewed certificate of its metrics endpoint over while it
//! runs (#727). That a handshake shows the new one is tested in `vtop-observe`;
//! here it is the real process, which has to look at its files at all.
#![cfg(unix)]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Engine(Child);

impl Drop for Engine {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for(log: &Path, what: &str, patience: u64) {
    let until = Instant::now() + Duration::from_secs(patience);
    loop {
        let text = std::fs::read_to_string(log).unwrap_or_default();
        if text.contains(what) {
            return;
        }
        assert!(Instant::now() < until, "no {what:?} in\n{text}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn the_engine_takes_the_renewed_certificate_of_its_metrics_endpoint_over() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = params.self_signed(&key).unwrap().pem();
    let issuer = Issuer::new(params, key);
    // The CA behind the certificate proves who signed it.
    let issue = || {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        let certificate = params.signed_by(&key, &issuer).unwrap().pem() + &ca;
        std::fs::write(root.join("cert.pem"), certificate).unwrap();
        std::fs::write(root.join("key.pem"), key.serialize_pem()).unwrap();
    };
    issue();

    // One that cannot have its address goes on without the endpoint. It shows
    // the certificate to nobody.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    let (_without, without) = start(root, "without", &address);
    wait_for(&without, "could not bind metrics endpoint", 60);

    let (_engine, log) = start(root, "with", "127.0.0.1:0");
    wait_for(&log, "observability endpoint listening", 60);
    issue();
    // It looks once a minute.
    wait_for(&log, "is taken over. It ends on ", 150);
    // The other would have looked first: it was started first.
    let without = std::fs::read_to_string(without).unwrap();
    assert!(!without.contains("is taken over"), "{without}");
}

/// An engine with its files in `root/name`, and its log.
fn start(root: &Path, name: &str, address: &str) -> (Engine, PathBuf) {
    let own = root.join(name);
    std::fs::create_dir_all(own.join("logs")).unwrap();
    let at = own.display();
    let config = own.join("config.yaml");
    let text = format!(
        "engine:\n  name: metrics-certificate\n  state_store: 'sqlite://{at}/state.db'\n  \
         work_dir: '{at}/work'\nbatching: {{max_batch_age_seconds: 1}}\n\
         compression: {{type: none}}\nchecksum: {{algorithm: sha256}}\n\
         sources:\n  file:\n    enabled: true\n    paths: ['{at}/logs/*.log']\nupload:\n  \
         backend: localfs\n  bucket: telemetry-data\n  local_path: '{at}/store'\n\
         partitioning: {{}}\n"
    );
    std::fs::write(&config, text).unwrap();

    let log = own.join("engine.log");
    let out = std::fs::File::create(&log).unwrap();
    let mut command = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") || name.starts_with("VTOP_") || name == "RUST_LOG" {
            command.env_remove(name);
        }
    }
    let engine = command
        .args(["run", "--config"])
        .arg(&config)
        .env("VTOP_METRICS_ADDR", address)
        .env("VTOP_METRICS_TLS_CERT", root.join("cert.pem"))
        .env("VTOP_METRICS_TLS_KEY", root.join("key.pem"))
        .stdin(Stdio::null())
        .stdout(out.try_clone().unwrap())
        .stderr(out)
        .spawn();
    (Engine(engine.unwrap()), log)
}

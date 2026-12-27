//! A second process on the directory of a data node that was paused and not ended
//! (#727). The processes are real: the kernel ends the lock with the one that holds
//! it, and keeps it for one that is stopped.
#![cfg(unix)]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use vtop_log::env::Env;
use vtop_log::SegmentSet;

const PATIENCE: Duration = Duration::from_secs(60);
const NODE: &str = "aaaaaaaa-0000-0000-0000-0000000000a1";
const RANGE: &str = "range: { topic: telemetry, topic_epoch: 1, \
                     range_id: aaaaaaaa-0000-0000-0000-0000000000b1, range_generation: 0 }";

/// Two records of the process that was paused, and then one of its successor.
const ALL: [(bool, u64); 3] = [(true, 0), (true, 1), (false, 0)];

/// A loopback address nothing listens on, below the ports the system gives
/// out by itself, so that nothing takes it before the node binds it.
fn free_address() -> SocketAddr {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    loop {
        let next = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = 10_000 + (std::process::id().wrapping_mul(89) + next) % 22_000;
        let address = SocketAddr::from(([127, 0, 0, 1], u16::try_from(port).unwrap()));
        if std::net::TcpListener::bind(address).is_ok() {
            return address;
        }
    }
}

/// A `vtop-node data` process without replicas, on a port of its own. It takes
/// records of one producer, so a record shows which process wrote it.
struct Node {
    producer: String,
    native: SocketAddr,
    log: PathBuf,
    process: Child,
}

impl Drop for Node {
    fn drop(&mut self) {
        self.kill();
    }
}

impl Node {
    fn start(dir: &Path, name: &str, producer: u8) -> Self {
        let producer = format!("aaaaaaaa-0000-0000-0000-0000000000{producer:02x}");
        let native = free_address();
        let config = dir.join(format!("{name}.yaml"));
        let text = format!(
            "role: standalone\nnode_uuid: {NODE}\n\
             cluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\n\
             data_dir: \"{}\"\nfencing_epoch: 1\n{RANGE}\n\
             segment_id: aaaaaaaa-0000-0000-0000-0000000000d1\n\
             native_listen: \"{native}\"\nnative_transport: plaintext\n\
             principal_id: {producer}\n",
            data_dir(dir).display()
        );
        std::fs::write(&config, text).unwrap();
        let log = dir.join(format!("{name}.log"));
        let lines = std::fs::File::create(&log).unwrap();
        let process = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtop-node")))
            .args(["data", "--config"])
            .arg(&config)
            .env_remove("RUST_LOG")
            .env_remove("VTOP_LOG_FORMAT")
            .stdout(lines.try_clone().unwrap())
            .stderr(lines)
            .spawn()
            .unwrap();
        Self {
            producer,
            native,
            log,
            process,
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    /// True once it serves, false if it ended.
    fn serves(&mut self) -> bool {
        let until = Instant::now() + PATIENCE;
        while !self.log().contains("data_node_ready") {
            if let Some(status) = self.process.try_wait().unwrap() {
                assert!(!status.success(), "{}", self.log());
                return false;
            }
            assert!(Instant::now() < until, "neither:\n{}", self.log());
            std::thread::sleep(Duration::from_millis(50));
        }
        true
    }

    fn signal(&self, name: &str) {
        let sent = Command::new("kill")
            .args([name, &self.process.id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success(), "kill {name}");
    }

    fn kill(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }

    /// One record with this `sequence`, which is also its key. All have the same
    /// length. It is acknowledged once this returns.
    fn acknowledges(&self, dir: &Path, sequence: u64) {
        let producer = &self.producer;
        let config = dir.join(format!("client-{producer}.yaml"));
        let text = format!(
            "cluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\nprincipal_id: {producer}\n\
             producer_id: {producer}\n\
             producer_epoch: 1\nfencing_epoch: 1\n{RANGE}\n"
        );
        std::fs::write(&config, text).unwrap();
        let ran = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtop-node")))
            .args(["produce", "--records", "1", "--value-bytes", "16"])
            .args(["--durability", "local-fsync"])
            .args(["--addr", &self.native.to_string()])
            .args(["--first-sequence", &sequence.to_string()])
            .arg("--client-config")
            .arg(&config)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&ran.stderr);
        assert!(ran.status.success(), "not acknowledged: {said}");
    }
}

fn data_dir(dir: &Path) -> PathBuf {
    dir.join("data")
}

/// The records a node reads that starts now: whether the producer of the first one
/// wrote it, and its key.
fn stored(dir: &Path) -> Vec<(bool, u64)> {
    let mut log = SegmentSet::open_in(&Env::real(), data_dir(dir))
        .unwrap()
        .expect("a range");
    let end = log.next_offset();
    let read = log.fetch_through(0, 1 << 20, 100, end).unwrap();
    let first = read.records[0].record.producer_id;
    let records = read.records.iter().map(|stored| {
        let key = stored.record.key.as_slice().try_into().unwrap();
        (stored.record.producer_id == first, u64::from_be_bytes(key))
    });
    records.collect()
}

/// A node is paused, and its successor is started on the same directory. If both run,
/// each writes at the offset where the log ended for it. The first record in the file
/// stays, and the other one is cut at the next start, though it was acknowledged.
#[test]
fn an_acknowledged_record_survives_a_process_that_was_paused() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let mut paused = Node::start(dir, "paused", 1);
    assert!(paused.serves(), "{}", paused.log());
    paused.acknowledges(dir, 0);

    paused.signal("-STOP");
    let mut successor = Node::start(dir, "successor", 2);
    let both_run = successor.serves();
    paused.signal("-CONT");
    paused.acknowledges(dir, 1);
    if both_run {
        successor.acknowledges(dir, 0);
        paused.kill();
        successor.kill();
        assert_eq!(
            stored(dir),
            ALL,
            "both ran, and an acknowledged record is gone"
        );
    }
    let said = successor.log();
    assert!(said.contains("another process holds"), "{said}");
    assert!(
        said.contains(&data_dir(dir).display().to_string()),
        "{said}"
    );

    // The kernel ends the lock with the process.
    paused.kill();
    let mut next = Node::start(dir, "next", 2);
    assert!(next.serves(), "{}", next.log());
    next.acknowledges(dir, 0);
    next.kill();
    assert_eq!(stored(dir), ALL);
}

/// A supervisor starts the next process while the last one is ending. That is no
/// failed start.
#[test]
fn a_start_waits_for_a_process_that_is_still_ending() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let mut ending = Node::start(dir, "ending", 1);
    assert!(ending.serves(), "{}", ending.log());
    let mut next = Node::start(dir, "next", 2);
    let until = Instant::now() + PATIENCE;
    while !next.log().contains("waiting up to 10 s") {
        assert!(Instant::now() < until, "{}", next.log());
        std::thread::sleep(Duration::from_millis(20));
    }
    ending.kill();
    assert!(next.serves(), "{}", next.log());
    assert!(
        next.log().contains("data.lock is free after "),
        "{}",
        next.log()
    );
}

/// The lock file cannot be made. The node says so once and serves, as it did before
/// there was a lock.
#[test]
fn a_node_that_cannot_lock_its_directory_says_so_and_serves() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    std::fs::create_dir(data_dir(dir)).unwrap();
    std::os::unix::fs::symlink(dir.join("none/file"), data_dir(dir).join("data.lock")).unwrap();
    let mut node = Node::start(dir, "node", 1);
    assert!(node.serves(), "{}", node.log());
    let said = node.log();
    assert_eq!(said.matches("warning: cannot lock ").count(), 1, "{said}");
    node.acknowledges(dir, 0);
}

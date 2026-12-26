//! A second process on the directory of a running metadata node (#727). The
//! processes are real: the kernel ends the lock with the one that holds it.
#![cfg(unix)]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use vtop_meta::{AdminCandidate, AdminClient, MetaNodeId};

const PATIENCE: Duration = Duration::from_secs(60);

/// A loopback address nothing listens on, below the ports the system gives
/// out by itself, so that nothing takes it before the node binds it.
fn free_address() -> SocketAddr {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    loop {
        let next = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = 10_000 + (std::process::id().wrapping_mul(97) + next) % 22_000;
        let address = SocketAddr::from(([127, 0, 0, 1], u16::try_from(port).unwrap()));
        if std::net::TcpListener::bind(address).is_ok() {
            return address;
        }
    }
}

/// A `vtop-node meta` process: node 1, on ports of its own.
struct Node {
    admin: SocketAddr,
    log: PathBuf,
    process: Child,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Node {
    fn start(dir: &Path, name: &str, data_dir: &Path) -> Self {
        let (peer, admin) = (free_address(), free_address());
        let config = dir.join(format!("{name}.yaml"));
        let text = format!(
            "node_id: 1\ncluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\n\
             data_dir: \"{}\"\npeer_listen: \"{peer}\"\nadmin_listen: \"{admin}\"\n\
             peer_transport: plaintext\nadmin_transport: plaintext\n",
            data_dir.display()
        );
        std::fs::write(&config, text).unwrap();
        let log = dir.join(format!("{name}.log"));
        let process = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtop-node")))
            .args(["meta", "--config"])
            .arg(&config)
            .env_remove("RUST_LOG")
            .env_remove("VTOP_LOG_FORMAT")
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap();
        Self {
            admin,
            log,
            process,
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    fn client(&self) -> AdminClient {
        AdminClient::plaintext(vec![AdminCandidate {
            node_id: Some(MetaNodeId(1)),
            endpoint: self.admin,
            host: None,
            server_name: String::new(),
            plaintext: true,
        }])
        .unwrap()
    }

    async fn serves(&self) {
        let until = Instant::now() + PATIENCE;
        while self.client().status().await.is_err() {
            assert!(Instant::now() < until, "does not serve:\n{}", self.log());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Until this node leads and has applied the first entry of its term: an
    /// idle leader then writes no more to its log.
    async fn leads(&self) {
        let until = Instant::now() + PATIENCE;
        loop {
            if let Ok(status) = self.client().status().await {
                let applied = status.last_applied.map(|applied| applied.term);
                if status.current_leader.is_some() && applied == Some(status.current_term) {
                    return;
                }
            }
            assert!(Instant::now() < until, "does not lead:\n{}", self.log());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// The second process has ports of its own, so nothing but the lock stops it.
/// The log ends in the first bytes of an entry, as in the middle of an append:
/// an open cuts them, and would cut the append of the running node with them.
#[tokio::test]
async fn a_second_process_is_refused_until_the_first_is_killed() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    let mut first = Node::start(dir.path(), "first", &data_dir);
    first.serves().await;
    first.client().init(vec![1]).await.unwrap();
    first.leads().await;
    let log = data_dir.join(format!("log-{:020}.vmlog", 1));
    std::fs::OpenOptions::new()
        .append(true)
        .open(&log)
        .and_then(|mut log| log.write_all(b"VTOPMLE1"))
        .unwrap();
    let held = std::fs::read(&log).unwrap();

    let mut second = Node::start(dir.path(), "second", &data_dir);
    let until = Instant::now() + PATIENCE;
    let ended = loop {
        if let Some(status) = second.process.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < until, "still runs:\n{}", second.log());
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let said = second.log();
    assert!(!ended.success(), "{said}");
    assert!(said.contains("another process"), "{said}");
    assert!(said.contains(&data_dir.display().to_string()), "{said}");
    assert!(std::fs::read(&log).unwrap() == held, "the log changed");
    first.client().status().await.expect("the first still runs");

    first.process.kill().unwrap();
    first.process.wait().unwrap();
    let next = Node::start(dir.path(), "next", &data_dir);
    next.serves().await;
    assert!(
        std::fs::read(&log).unwrap() != held,
        "precondition: an open cuts what is no whole entry"
    );
}

/// The lock file cannot be created. The node says so once and serves.
#[tokio::test]
async fn a_node_that_cannot_lock_its_directory_says_so_and_serves() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");
    std::fs::create_dir(&data_dir).unwrap();
    std::os::unix::fs::symlink(dir.path().join("none/file"), data_dir.join("meta.lock")).unwrap();
    let node = Node::start(dir.path(), "node", &data_dir);
    node.serves().await;
    let said = node.log();
    assert_eq!(said.matches("warning: cannot lock ").count(), 1, "{said}");
}

//! What a metadata group does when its certificates end, and what brings it
//! back (#727). The processes are real, and so is the time they are given.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use vtop_meta::transport::tls::{build_client_connector, build_server_acceptor, server_name};
use vtop_meta::{AdminCandidate, AdminClient, MetaNodeId, TlsMaterial};

/// How long the certificates of the first start are valid. Three processes
/// must have a leader by then, on a loaded machine.
const VALID: i64 = 90;
const DAY: i64 = 86_400;
const PATIENCE: Duration = Duration::from_secs(20);
/// A process looks at its files every minute.
const A_LOOK: Duration = Duration::from_secs(150);

fn now() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    since.as_secs().try_into().unwrap()
}

fn params(name: &str, not_after: i64) -> CertificateParams {
    let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    params.distinguished_name.push(DnType::CommonName, name);
    params.not_after =
        rcgen::date_time_ymd(1970, 1, 1) + Duration::from_secs(not_after.try_into().unwrap());
    params
}

struct Ca {
    pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl Ca {
    fn new(name: &str, not_after: i64) -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = params(name, not_after);
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        Self {
            pem: params.self_signed(&key).unwrap().pem(),
            issuer: Issuer::new(params, key),
        }
    }

    /// A certificate for `name` and its key, as `<file>.pem` and
    /// `<file>-key.pem` in `dir`.
    fn issue(&self, dir: &Path, file: &str, name: &str, not_after: i64) {
        let key = KeyPair::generate().unwrap();
        let mut params = params(name, not_after);
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let certificate = params.signed_by(&key, &self.issuer).unwrap();
        std::fs::write(dir.join(format!("{file}.pem")), certificate.pem()).unwrap();
        let path = dir.join(format!("{file}-key.pem"));
        std::fs::write(&path, key.serialize_pem()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
    }
}

fn material(dir: &Path, file: &str, ca: &str) -> TlsMaterial {
    TlsMaterial::from_pem_files(
        dir.join(format!("{file}.pem")),
        dir.join(format!("{file}-key.pem")),
        dir.join(ca),
    )
    .unwrap()
}

/// A loopback address nothing listens on, below the ports the system gives
/// out by itself: the nodes name each other in their configuration, so each
/// is chosen before the node that will bind it starts.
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

struct Node {
    id: u64,
    admin: SocketAddr,
    metrics: SocketAddr,
    config: PathBuf,
    log: PathBuf,
    process: Child,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn spawn(config: &Path, log: &Path) -> Child {
    let log = std::fs::File::create(log).unwrap();
    Command::new(tested_binary(env!("CARGO_BIN_EXE_vtop-node")))
        .args(["meta", "--config"])
        .arg(config)
        .env_remove("RUST_LOG")
        .env_remove("VTOP_LOG_FORMAT")
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap()
}

impl Node {
    fn start_all(dir: &Path) -> Vec<Self> {
        let addresses: Vec<_> = (1..=3_u64)
            .map(|id| (id, free_address(), free_address(), free_address()))
            .collect();
        let peers: String = addresses
            .iter()
            .map(|(id, peer, ..)| {
                format!("  - {{ id: {id}, addr: \"{peer}\", server_name: localhost }}\n")
            })
            .collect();
        addresses
            .into_iter()
            .map(|(id, peer, admin, metrics)| {
                let config = dir.join(format!("meta-{id}.yaml"));
                let at = dir.display();
                let text = format!(
                    "node_id: {id}\ncluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\n\
                     data_dir: \"{at}/data-{id}\"\npeer_listen: \"{peer}\"\n\
                     admin_listen: \"{admin}\"\nobservability: {{ listen: \"{metrics}\" }}\n\
                     tls: {{ ca: \"{at}/ca.pem\", cert: \"{at}/node-{id}.pem\", \
                     key: \"{at}/node-{id}-key.pem\" }}\npeers:\n{peers}"
                );
                std::fs::write(&config, text).unwrap();
                let log = dir.join(format!("meta-{id}.log"));
                Self {
                    id,
                    admin,
                    metrics,
                    process: spawn(&config, &log),
                    config,
                    log,
                }
            })
            .collect()
    }

    /// With a new log.
    fn restart(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        self.process = spawn(&self.config, &self.log);
    }

    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap()
    }

    /// What `/metrics` says; empty if the node does not answer.
    fn scrape(&self) -> String {
        let mut answer = String::new();
        let _ = TcpStream::connect(self.metrics).and_then(|mut stream| {
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            stream.write_all(b"GET /metrics HTTP/1.1\r\nHost: test\r\n\r\n")?;
            stream.read_to_string(&mut answer)
        });
        answer
    }

    fn metric(&self, series: &str) -> Option<i64> {
        let scrape = self.scrape();
        let value = scrape
            .lines()
            .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))?;
        Some(value.parse().unwrap())
    }

    /// The end date this process reports for each file of each plane.
    fn ends(&self) -> Vec<Option<i64>> {
        [
            ("cert", "meta_peer"),
            ("cert", "meta_admin"),
            ("ca", "meta_peer"),
            ("ca", "meta_admin"),
        ]
        .into_iter()
        .map(|(part, plane)| {
            self.metric(&format!(
                "vtop_tls_certificate_not_after_timestamp_seconds{{part=\"{part}\",plane=\"{plane}\"}}"
            ))
        })
        .collect()
    }

    /// How many looks at the files of its two planes came to `result`.
    fn reloads(&self, result: &str) -> [Option<i64>; 2] {
        ["meta_peer", "meta_admin"].map(|plane| {
            self.metric(&format!(
                "vtop_tls_certificate_reloads_total{{plane=\"{plane}\",result=\"{result}\"}}"
            ))
        })
    }

    /// Whether this node leads and a majority has answered it lately.
    fn leads(&self) -> bool {
        self.metric("vtop_meta_raft_millis_since_quorum_ack")
            .is_some_and(|age| (0..2_000).contains(&age))
    }
}

fn wait_until(what: &str, nodes: &[Node], patience: Duration, mut done: impl FnMut() -> bool) {
    let until = Instant::now() + patience;
    while !done() {
        let logs: Vec<String> = nodes.iter().map(Node::log).collect();
        assert!(Instant::now() < until, "{what}:\n{}", logs.join("\n---\n"));
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// One new connection to the node's admin listener, as an operator whose own
/// certificate is good.
async fn connect(dir: &Path, node: &Node) -> Result<(), String> {
    let connector = build_client_connector(material(dir, "operator", "ca.pem")).unwrap();
    let tcp = tokio::net::TcpStream::connect(node.admin).await.unwrap();
    let connected = connector
        .connect(server_name("localhost").unwrap(), tcp)
        .await;
    connected.map(drop).map_err(|error| error.to_string())
}

/// Three nodes that serve and have a leader, with certificates of `ca` that
/// end at `end`. The client is one from before the end.
async fn group(dir: &Path, ca: &Ca, end: i64) -> (Vec<Node>, AdminClient) {
    std::fs::write(dir.join("ca.pem"), &ca.pem).unwrap();
    ca.issue(dir, "operator", "operator", end + 90 * DAY);
    for id in 1..=3 {
        ca.issue(dir, &format!("node-{id}"), &id.to_string(), end);
    }
    let nodes = Node::start_all(dir);
    wait_until("not every node serves", &nodes, PATIENCE, || {
        nodes
            .iter()
            .all(|node| TcpStream::connect(node.admin).is_ok())
    });
    let client = AdminClient::with_candidates(
        material(dir, "operator", "ca.pem"),
        vec![AdminCandidate {
            node_id: Some(MetaNodeId(1)),
            endpoint: nodes[0].admin,
            host: None,
            server_name: "localhost".to_owned(),
            plaintext: false,
        }],
    )
    .unwrap();
    client.init(vec![1, 2, 3]).await.unwrap();
    wait_until("no leader", &nodes, PATIENCE, || {
        nodes.iter().any(Node::leads)
    });
    (nodes, client)
}

/// Every certificate of a metadata group ends at one moment. Until then the
/// gauge and the log say so. From then on whoever connects for the first time
/// is refused, and since the nodes do that for every message, the group has no
/// leader that a majority answers. New files from the same CA bring it back
/// without a restart, and two of three are enough. A node that is given a
/// certificate of another CA says so and keeps the one it has. Started again with
/// one that the others accept, it is back too.
///
/// Who was connected before resumes that TLS session, which checks no
/// certificate. A data node asks for its lease through such a client.
///
/// The CA ends at the same moment and is not replaced: a node goes on
/// accepting what an ended CA issued.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_metadata_group_stops_when_its_certificates_end_until_it_has_new_ones() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let end = now() + VALID;
    let ca = Ca::new("the CA", end);
    let (mut nodes, client) = group(dir, &ca, end).await;
    for node in &nodes {
        assert_eq!(node.ends(), [Some(end); 4], "node {}", node.id);
        connect(dir, node).await.unwrap();
        let log = node.log();
        for said in [
            format!(
                "a TLS certificate in {}/node-{}.pem ends on ",
                dir.display(),
                node.id
            ),
            format!("a CA certificate in {}/ca.pem ends on ", dir.display()),
        ] {
            assert_eq!(log.matches(&said).count(), 1, "{said}:\n{log}");
        }
    }
    assert!(now() < end, "it took over {VALID} s to get here");

    while now() <= end {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    for node in &nodes {
        let refused = connect(dir, node).await.unwrap_err();
        assert!(refused.contains("certificate expired"), "{refused}");
    }
    client.status().await.expect("a client from before the end");
    wait_until("a leader still has a majority", &nodes, PATIENCE, || {
        !nodes.iter().any(Node::leads)
    });

    let renewed = end + 90 * DAY;
    for id in 1..=2 {
        ca.issue(dir, &format!("node-{id}"), &id.to_string(), renewed);
    }
    let another = Ca::new("the CA", renewed);
    another.issue(dir, "node-3", "3", renewed);
    wait_until("no leader with new files", &nodes, A_LOOK, || {
        nodes[..2].iter().any(Node::leads)
    });
    for node in &nodes[..2] {
        connect(dir, node).await.unwrap();
        let ends = [renewed, renewed, end, end].map(Some);
        assert_eq!(node.ends(), ends, "node {}", node.id);
        assert_eq!(node.reloads("renewed"), [Some(1); 2]);
        let log = node.log();
        assert!(log.contains("is taken over. It ends on "), "{log}");
    }

    wait_until("node 3 has not looked", &nodes, A_LOOK, || {
        nodes[2].log().contains("waits for a restart")
    });
    let log = nodes[2].log();
    assert!(log.contains("not signed by the CA of the old one"), "{log}");
    assert_eq!(nodes[2].ends(), [Some(end); 4]);
    assert_eq!(nodes[2].reloads("renewed"), [Some(0); 2]);
    let waits = nodes[2].reloads("waits_for_restart");
    assert!(waits.iter().all(|&looks| looks >= Some(1)), "{waits:?}");
    let refused = connect(dir, &nodes[2]).await.unwrap_err();
    assert!(refused.contains("certificate expired"), "{refused}");

    ca.issue(dir, "node-3", "3", renewed);
    nodes[2].restart();
    wait_until("node 3 does not serve", &nodes, PATIENCE, || {
        nodes[2].ends() == [renewed, renewed, end, end].map(Some)
            && TcpStream::connect(nodes[2].admin).is_ok()
    });
    connect(dir, &nodes[2]).await.unwrap();
    assert_eq!(nodes[2].reloads("renewed"), [Some(0); 2], "by the start");
}

/// The order the documentation gives: new files before the old certificates
/// end. Nobody restarts anything, and the end of the old ones stops nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_metadata_group_with_renewed_files_outlives_its_first_certificates() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    // Time to start as above, and for one look after it.
    let end = now() + VALID + 70;
    let ca = Ca::new("the CA", end + 90 * DAY);
    let (nodes, _) = group(dir, &ca, end).await;
    let renewed = end + 60 * DAY;
    for id in 1..=3 {
        ca.issue(dir, &format!("node-{id}"), &id.to_string(), renewed);
    }
    wait_until("not every node has looked", &nodes, A_LOOK, || {
        nodes
            .iter()
            .all(|node| node.ends()[..2] == [Some(renewed); 2])
    });
    assert!(now() < end, "it took over {} s to get here", VALID + 70);
    // Longer than an answer from before the end counts in `leads`.
    while now() <= end + 5 {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    wait_until("no leader after the old end", &nodes, PATIENCE, || {
        nodes.iter().any(Node::leads)
    });
    for node in &nodes {
        connect(dir, node).await.unwrap();
    }
}

/// Changing the CA: a `ca` file with both CAs accepts certificates of either,
/// also when the new CA has the name of the old one.
#[tokio::test]
async fn a_ca_file_with_two_cas_accepts_certificates_of_both() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let end = now() + 90 * DAY;
    let (old, new) = (Ca::new("the CA", end), Ca::new("the CA", end));
    std::fs::write(dir.join("old.pem"), &old.pem).unwrap();
    std::fs::write(dir.join("both.pem"), format!("{}{}", old.pem, new.pem)).unwrap();
    old.issue(dir, "by-old", "1", end);
    new.issue(dir, "by-new", "2", end);

    let handshake = |server: TlsMaterial, client: TlsMaterial| async move {
        let acceptor = build_server_acceptor(server).unwrap();
        let connector = build_client_connector(client).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let accept = async {
            let (tcp, _) = listener.accept().await.unwrap();
            acceptor.accept(tcp).await
        };
        let connect = async {
            let tcp = tokio::net::TcpStream::connect(address).await.unwrap();
            connector
                .connect(server_name("localhost").unwrap(), tcp)
                .await
        };
        let (accepted, connected) = tokio::join!(accept, connect);
        accepted.is_ok() && connected.is_ok()
    };
    for (server, client) in [("by-old", "by-new"), ("by-new", "by-old")] {
        let of = |file, ca| material(dir, file, ca);
        assert!(
            handshake(of(server, "both.pem"), of(client, "both.pem")).await,
            "{server} and {client} trust both CAs"
        );
        // Why the CA file goes first: a node that knows only the old CA and
        // one that shows a certificate of the new one do not talk.
        assert!(
            !handshake(of(server, "old.pem"), of(client, "old.pem")).await,
            "{server} and {client} know only the old CA"
        );
    }
}

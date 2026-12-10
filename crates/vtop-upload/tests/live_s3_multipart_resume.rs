//! #668 against a real S3-compatible store: a failed multipart part does not
//! discard the parts that completed.
//!
//! An in-test forwarder sits between the native S3 backend and the store. It
//! reads each request's head, counts the `UploadPart` requests by part
//! number, and closes the connection on the requests for part 2 it is told to
//! refuse, so the store never receives them. The counts are what the store
//! was asked, independent of anything the code under test reports.
//!
//! The forwarder is the process's HTTP proxy (`HTTP_PROXY`), not the
//! backend's endpoint, so that it can sit in front of a store reached over
//! TLS (AWS, gate row B1). SigV4 signs the `host` header the SDK derives
//! from the request URI (`aws-sigv4`'s canonical request), so a backend
//! pointed at the forwarder's own address would sign for `127.0.0.1:port`,
//! and no forwarder could pass that on to AWS without either breaking the
//! signature or re-signing (which would no longer test the client's). As a
//! proxy client the backend keeps the store's own host in the URI: it signs
//! exactly the `host` it would over TLS, sends the request in absolute form
//! to the forwarder on loopback, and the forwarder sends it on in origin
//! form with every header byte unchanged, over plain TCP to an `http://`
//! store (the lab) or over TLS, verified against the system trust store, to
//! an `https://` one. The backend is handed the store's endpoint with `http`
//! for its scheme, because the forwarder can only read a plaintext request;
//! that hop never leaves the host, and each case first proves the SDK in
//! this process sends through the forwarder at all (a request for a host
//! under `.invalid`, which resolves nowhere if it does not) before it sends
//! a signed request to the store.
//!
//! Run against the compose MinIO lab with:
//! `VTOP_TEST_S3_ENDPOINT=http://localhost:9000 AWS_ACCESS_KEY_ID=minioadmin
//!  AWS_SECRET_ACCESS_KEY=minioadmin cargo test -p vtop-upload
//!  --test live_s3_multipart_resume -- --ignored --test-threads=1`
//! `VTOP_TEST_S3_BUCKET` may select an existing bucket (defaults to
//! `telemetry-raw`, created if missing on a store named by
//! `VTOP_TEST_S3_ENDPOINT`). Each test aborts or deletes what it creates.
//!
//! CI runs it in the `s3-compat` matrix (#722), against every lab server, and
//! `.github/workflows/s3-aws.yml` runs it against AWS once per release.
//! `VTOP_TEST_S3_SERVER` names the server and its capability file (#722).
//! The tests without `#[ignore]` check the forwarder itself, the TLS hop
//! included, against a store on loopback, on every `cargo test`.

use std::collections::HashMap;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::rustls;
use vtop_s3_testkit::{Capability, LiveS3, S3Settings};
use vtop_upload::multipart::{load_session, save_session, session_file_name};
use vtop_upload::s3_native::{S3NativeBackend, S3NativeConfig};
use vtop_upload::{
    cleanup_abandoned, upload_resumable, upload_resumable_with_report, MultipartFence,
    MultipartReport, MultipartUploadConfig, ObjectChecksum, UploadBackend,
};

const MIB: usize = 1024 * 1024;
/// S3's smallest non-final part.
const PART: usize = 5 * MIB;

/// The longest request head the forwarder reads. An S3 request head is a
/// few KiB; anything longer is not one, and the connection is closed.
const MAX_HEAD: usize = 64 * 1024;
/// How long the forwarder waits to reach the store, TLS handshake included.
const CONNECT_DEADLINE: Duration = Duration::from_secs(30);
/// The endpoint of the check that the SDK sends through the forwarder: under
/// `.invalid` (RFC 6761), which no resolver answers, so a client that
/// ignored the proxy would send nothing anywhere.
const CANARY_ENDPOINT: &str = "http://forwarder-canary.invalid";

/// How the forwarder reaches the store: by the store's own scheme.
#[derive(Clone)]
enum Upstream {
    /// Plain TCP, to an `http://` store (every lab server).
    Plain,
    /// TLS to an `https://` store (AWS), the certificate verified against
    /// these roots.
    Tls(Arc<rustls::ClientConfig>),
}

impl Upstream {
    fn default_port(&self) -> u16 {
        match self {
            Upstream::Plain => 80,
            Upstream::Tls(_) => 443,
        }
    }
}

/// A connection to the store, over TCP or TLS.
trait StoreStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> StoreStream for T {}
type Store = Box<dyn StoreStream>;

/// Counts `UploadPart` requests by part number, and refuses the next
/// `refuse` requests for part 2 by closing the connection.
#[derive(Clone)]
struct Forwarder {
    upstream: Upstream,
    parts: Arc<Mutex<HashMap<u32, usize>>>,
    refuse: Arc<AtomicUsize>,
    /// Requests for a host under `.invalid`, answered here and never sent on.
    canaries: Arc<AtomicUsize>,
}

impl Forwarder {
    fn new(upstream: Upstream) -> Self {
        Self {
            upstream,
            parts: Arc::default(),
            refuse: Arc::default(),
            canaries: Arc::default(),
        }
    }

    fn sent(&self, part: u32) -> usize {
        self.parts.lock().unwrap().get(&part).copied().unwrap_or(0)
    }

    /// Spend one refusal if any is left. A compare-exchange loop because
    /// `fetch_update` is deprecated on current stable and its replacement is
    /// newer than the MSRV.
    fn take_refusal(&self) -> bool {
        let mut left = self.refuse.load(Ordering::SeqCst);
        loop {
            if left == 0 {
                return false;
            }
            match self.refuse.compare_exchange_weak(
                left,
                left - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(observed) => left = observed,
            }
        }
    }

    fn reset_counts(&self) {
        self.parts.lock().unwrap().clear();
    }

    /// Serve every connection `listener` accepts, on the current runtime.
    async fn serve_all(self, listener: TcpListener) {
        while let Ok((client, _)) = listener.accept().await {
            let this = self.clone();
            tokio::spawn(async move { this.serve(client).await });
        }
    }

    /// The store `authority` names, over the upstream's transport.
    async fn connect(&self, authority: &str) -> Option<Store> {
        let (host, port) = host_and_port(authority, self.upstream.default_port())?;
        let reach = async {
            let tcp = TcpStream::connect((host, port)).await.ok()?;
            match &self.upstream {
                Upstream::Plain => Some(Box::new(tcp) as Store),
                Upstream::Tls(config) => {
                    let name = rustls::pki_types::ServerName::try_from(host.to_owned()).ok()?;
                    let tls = tokio_rustls::TlsConnector::from(Arc::clone(config))
                        .connect(name, tcp)
                        .await
                        .ok()?;
                    Some(Box::new(tls) as Store)
                }
            }
        };
        tokio::time::timeout(CONNECT_DEADLINE, reach)
            .await
            .ok()
            .flatten()
    }

    async fn serve(&self, client: TcpStream) {
        let (mut client_rd, client_wr) = client.into_split();
        // Moved into the task that copies responses back once the store is
        // reached; until then, the canary's answer is written with it.
        let mut client_wr = Some(client_wr);
        // The store is reached at the first request, the one that names it:
        // a refused request never opens a connection to it.
        let mut to_store: Option<(String, tokio::io::WriteHalf<Store>)> = None;
        let mut back: Option<tokio::task::JoinHandle<()>> = None;
        let mut buf: Vec<u8> = Vec::new();
        'requests: loop {
            // One request head.
            let head_end = loop {
                if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break end + 4;
                }
                if buf.len() > MAX_HEAD {
                    break 'requests;
                }
                let mut chunk = [0u8; 16 * 1024];
                match client_rd.read(&mut chunk).await {
                    Ok(0) | Err(_) => break 'requests,
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                }
            };
            // Only a proxy client's absolute-form request names its store;
            // anything else is not one this forwarder can place.
            let Some(request) = proxied(&buf[..head_end]) else {
                break;
            };
            buf.drain(..head_end);
            if host_and_port(&request.authority, 0)
                .is_some_and(|(host, _)| host.ends_with(".invalid"))
            {
                self.canaries.fetch_add(1, Ordering::SeqCst);
                if let Some(mut answer) = client_wr.take() {
                    let _ = answer
                        .write_all(
                            b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                }
                break;
            }
            if let Some(part) = part_number(&request.path_and_query) {
                *self.parts.lock().unwrap().entry(part).or_default() += 1;
                let refuse = part == 2 && self.take_refusal();
                if refuse {
                    // Close before the store sees a byte of this request:
                    // the client finds its connection reset mid-request.
                    break 'requests;
                }
            }
            // A client keeps one connection per store; one that changed
            // store mid-connection is not one this forwarder relays.
            if to_store
                .as_ref()
                .is_some_and(|(authority, _)| *authority != request.authority)
            {
                break;
            }
            if to_store.is_none() {
                let Some(stream) = self.connect(&request.authority).await else {
                    break;
                };
                let Some(mut client_wr) = client_wr.take() else {
                    break;
                };
                let (mut from_store, into_store) = tokio::io::split(stream);
                // Responses go back untouched.
                back = Some(tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut from_store, &mut client_wr).await;
                }));
                to_store = Some((request.authority.clone(), into_store));
            }
            let Some((_, store)) = to_store.as_mut() else {
                break;
            };
            if store.write_all(&request.head).await.is_err() {
                break;
            }
            let mut left = request.content_length;
            let have = buf.len().min(left);
            if store.write_all(&buf[..have]).await.is_err() {
                break;
            }
            buf.drain(..have);
            left -= have;
            while left > 0 {
                let mut chunk = vec![0u8; left.min(256 * 1024)];
                match client_rd.read(&mut chunk).await {
                    Ok(0) | Err(_) => break 'requests,
                    Ok(n) => {
                        if store.write_all(&chunk[..n]).await.is_err() {
                            break 'requests;
                        }
                        left -= n;
                    }
                }
            }
        }
        if let Some(back) = back {
            back.abort();
        }
    }
}

/// A request head a proxy client sent, as the store is to receive it.
#[derive(Debug, PartialEq, Eq)]
struct Proxied {
    /// `host[:port]` from the request target: the store it is for.
    authority: String,
    /// The path and query, which name the part.
    path_and_query: String,
    /// The head with its request line in origin form and every header byte
    /// as the client sent it: the signed `host` among them.
    head: Vec<u8>,
    content_length: usize,
}

/// Read an absolute-form (`PUT http://host/path HTTP/1.1`) request head.
/// `None` for anything else.
fn proxied(head: &[u8]) -> Option<Proxied> {
    let line_end = head.windows(2).position(|w| w == b"\r\n")?;
    let line = std::str::from_utf8(&head[..line_end]).ok()?;
    let mut words = line.split(' ');
    let (method, target, version) = (words.next()?, words.next()?, words.next()?);
    if words.next().is_some() {
        return None;
    }
    let rest = target.strip_prefix("http://")?;
    let (authority, path_and_query) = match rest.find(|c: char| c == '/' || c == '?') {
        Some(at) => rest.split_at(at),
        None => (rest, ""),
    };
    if authority.is_empty() {
        return None;
    }
    let path_and_query = if path_and_query.starts_with('/') {
        path_and_query.to_owned()
    } else {
        format!("/{path_and_query}")
    };
    let mut rewritten = format!("{method} {path_and_query} {version}").into_bytes();
    rewritten.extend_from_slice(&head[line_end..]);
    Some(Proxied {
        authority: authority.to_owned(),
        path_and_query,
        head: rewritten,
        content_length: content_length(head),
    })
}

/// The `Content-Length` of a request head; 0 when it has none.
fn content_length(head: &[u8]) -> usize {
    String::from_utf8_lossy(head)
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())?
        })
        .unwrap_or(0)
}

/// The host to dial and its port, `default` when the authority names none.
fn host_and_port(authority: &str, default: u16) -> Option<(&str, u16)> {
    let (host, port) = match authority.rsplit_once(':') {
        // An IPv6 literal's own colons are inside its brackets.
        Some((host, port)) if !host.contains(':') || host.ends_with(']') => {
            (host, port.parse().ok()?)
        }
        _ => (authority, default),
    };
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    (!host.is_empty()).then_some((host, port))
}

fn part_number(path_and_query: &str) -> Option<u32> {
    let query = path_and_query.split_once('?')?.1;
    query
        .split('&')
        .find_map(|kv| kv.strip_prefix("partNumber="))
        .and_then(|n| n.parse().ok())
}

/// The endpoint the backend is given for `store`, and whether the forwarder
/// reaches the store over TLS: the store's own host and port with `http` for
/// the scheme, so that what the backend signs is what the store checks.
fn through_the_forwarder(store: &str) -> Result<(String, bool), String> {
    if store.starts_with("http://") {
        return Ok((store.to_owned(), false));
    }
    let Some(rest) = store.strip_prefix("https://") else {
        return Err(format!(
            "{store} is neither an http:// nor an https:// endpoint"
        ));
    };
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    // 443 is https's default port and so absent from the host https signs;
    // left in an http:// endpoint it would be signed into `host`.
    let authority = authority.strip_suffix(":443").unwrap_or(authority);
    Ok((format!("http://{authority}{path}"), true))
}

/// The store's endpoint: `VTOP_TEST_S3_ENDPOINT`, or for a server whose file
/// sets `sdk_default_endpoint` (AWS) the one the SDK finds for the region.
async fn store_endpoint(s: &S3Settings) -> String {
    if let Some(endpoint) = &s.endpoint {
        return endpoint.clone();
    }
    use aws_sdk_s3::config::endpoint::{DefaultResolver, Params, ResolveEndpoint};
    let params = Params::builder()
        .region(s.region.clone())
        .build()
        .expect("S3 endpoint parameters for a region");
    let resolver = DefaultResolver::new();
    let resolved = ResolveEndpoint::resolve_endpoint(&resolver, &params)
        .await
        .unwrap_or_else(|e| panic!("the SDK resolves no S3 endpoint for {}: {e}", s.region));
    resolved.url().to_owned()
}

/// A rustls provider named explicitly: two are compiled into the tree, and
/// nothing may rely on rustls choosing one (workspace Cargo.toml).
fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// TLS to the store, verified against the system trust store: the one the
/// SDK's own client verifies the store against.
fn system_tls() -> Arc<rustls::ClientConfig> {
    use hyper_rustls::ConfigBuilderExt;
    let config = rustls::ClientConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .expect("the provider supports the default TLS versions")
        .with_native_roots()
        .expect("the system trust store, which verifies the store's certificate")
        .with_no_client_auth();
    Arc::new(config)
}

/// The cases in this file, one at a time: they share the process's
/// forwarder, its counts and its refusals.
static CASES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The process's one forwarder, and `HTTP_PROXY` naming it.
static FORWARDER: OnceLock<Forwarder> = OnceLock::new();

/// The forwarder, started on its own thread and runtime the first time: it
/// outlives each test's runtime, because `HTTP_PROXY` names it for the whole
/// process.
///
/// `HTTP_PROXY` and `NO_PROXY` are set here, once, before the listener's
/// thread starts and before any SDK client in the process exists (the SDK
/// reads them when it builds a connector), and never changed after. That is
/// the only process-wide write in this binary, and it is made under
/// [`CASES`]. `NO_PROXY` is emptied so that a host's own setting cannot
/// send the lab's loopback store around the forwarder.
fn forwarder(upstream_tls: bool) -> Forwarder {
    let forwarder = FORWARDER
        .get_or_init(|| {
            let upstream = if upstream_tls {
                Upstream::Tls(system_tls())
            } else {
                Upstream::Plain
            };
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let addr = listener.local_addr().unwrap();
            std::env::set_var("HTTP_PROXY", format!("http://{addr}"));
            std::env::set_var("NO_PROXY", "");
            let forwarder = Forwarder::new(upstream);
            let serving = forwarder.clone();
            std::thread::Builder::new()
                .name("forwarder".into())
                .spawn(move || {
                    let runtime = tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(2)
                        .enable_all()
                        .build()
                        .expect("the forwarder's runtime");
                    runtime.block_on(async move {
                        let listener = TcpListener::from_std(listener).unwrap();
                        serving.serve_all(listener).await;
                    });
                })
                .unwrap();
            forwarder
        })
        .clone();
    assert_eq!(
        matches!(forwarder.upstream, Upstream::Tls(_)),
        upstream_tls,
        "one process, one store"
    );
    forwarder
}

/// What a case reaches the store through.
struct Through {
    forwarder: Forwarder,
    /// The backend's endpoint: the store's host, over http to the forwarder.
    endpoint: String,
}

/// The forwarder in front of the store, with its counts and refusals
/// cleared, and the proof that this process's SDK sends through it.
async fn through(s: &S3Settings) -> Through {
    let store = store_endpoint(s).await;
    let (endpoint, upstream_tls) = through_the_forwarder(&store).unwrap_or_else(|e| panic!("{e}"));
    let forwarder = forwarder(upstream_tls);
    forwarder.reset_counts();
    forwarder.refuse.store(0, Ordering::SeqCst);
    // Before a signed request leaves for the store: one the SDK sends to a
    // host under .invalid. Through the forwarder it is answered there; past
    // it, it resolves nowhere, so a client that ignored the proxy sends
    // nothing anywhere, and the case stops here.
    let before = forwarder.canaries.load(Ordering::SeqCst);
    let canary = s3_client(s, Some(CANARY_ENDPOINT)).await;
    let _ = tokio::time::timeout(
        Duration::from_secs(30),
        canary.head_bucket().bucket(bucket()).send(),
    )
    .await;
    assert!(
        forwarder.canaries.load(Ordering::SeqCst) > before,
        "the SDK did not send through the forwarder (HTTP_PROXY={:?}); no request was sent \
         to the store",
        std::env::var("HTTP_PROXY").ok()
    );
    Through {
        forwarder,
        endpoint,
    }
}

/// The plain bucket, from the kit's settings (#722), read once.
fn bucket() -> String {
    static BUCKET: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    BUCKET
        .get_or_init(|| LiveS3::from_env().settings.bucket.clone())
        .clone()
}

/// The backend under test, sending to `endpoint` through the forwarder.
async fn backend(s: &S3Settings, endpoint: &str) -> S3NativeBackend {
    S3NativeBackend::new(&S3NativeConfig {
        region: s.region.clone(),
        endpoint_url: Some(endpoint.to_owned()),
        force_path_style: s.force_path_style,
        // The backend's hop is plain HTTP to the forwarder on loopback (the
        // forwarder can read no other); the store's TLS, where it has any,
        // is the forwarder's hop, verified there. verify_tls: true refuses
        // an http:// endpoint outright (#75).
        verify_tls: false,
        transport: "tcp_tls".into(),
        tuning: Default::default(),
        max_egress_bytes_per_second: None,
        request_timeout_seconds: 300,
        request_min_bytes_per_second: 4 * 1024,
        object_lock: None,
        server_side_encryption: None,
    })
    .await
    .unwrap()
}

/// Create the bucket where the run may have to: on a store named by
/// `VTOP_TEST_S3_ENDPOINT` (the lab). AWS's buckets are provisioned, and the
/// leg's role deliberately has no `s3:CreateBucket`.
async fn ensure_bucket(s: &S3Settings, backend: &S3NativeBackend) {
    if s.endpoint.is_some() {
        backend.ensure_bucket(&bucket()).await.unwrap();
    }
}

/// A client to `endpoint`, or with `None` to the endpoint the SDK finds
/// itself. With the store's own endpoint it is what the test checks behind
/// the backend's back with: the uploads the store still holds. An `http://`
/// store's requests pass through the forwarder too, which counts and
/// refuses only `UploadPart`.
async fn s3_client(s: &S3Settings, endpoint: Option<&str>) -> aws_sdk_s3::Client {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(s.region.clone()));
    if let Some(endpoint) = endpoint {
        loader = loader.endpoint_url(endpoint);
    }
    let shared = loader.load().await;
    aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::config::Builder::from(&shared)
            .force_path_style(s.force_path_style)
            .build(),
    )
}

async fn pending_uploads(client: &aws_sdk_s3::Client, key: &str) -> usize {
    client
        .list_multipart_uploads()
        .bucket(bucket())
        .prefix(key)
        .send()
        .await
        .unwrap()
        .uploads()
        .len()
}

fn object(dir: &Path, seed: u8) -> (std::path::PathBuf, Vec<u8>, String) {
    let data: Vec<u8> = (0..2 * PART + MIB)
        .map(|i| seed ^ (i % 251) as u8 ^ (i / PART) as u8)
        .collect();
    let path = dir.join(format!("object-{seed}.bin"));
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(&data).unwrap();
    f.flush().unwrap();
    let digest = vtop_core::checksum::sha256_bytes(&data);
    (path, data, digest)
}

fn fence(data: &[u8], digest: &str) -> MultipartFence {
    MultipartFence {
        expected_segment_generation: 0,
        fencing_epoch: 0,
        content_digest_hex: digest.to_owned(),
        content_digest_algorithm: "sha256".into(),
        byte_length: data.len() as u64,
    }
}

fn config(state: &Path, attempts: u32) -> MultipartUploadConfig {
    MultipartUploadConfig {
        part_size_bytes: PART as u64,
        threshold_bytes: PART as u64,
        max_parallelism: 3,
        abandon_after_secs: 86_400,
        state_dir: state.to_path_buf(),
        part_attempts: attempts,
        part_backoff: Default::default(),
    }
}

fn unique_key(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("vtop-live-668/{}-{nanos}-{name}.bin", std::process::id())
}

async fn verifies(backend: &S3NativeBackend, uri: &str, data: &[u8], digest: &str) -> bool {
    let v = backend
        .verify_object(
            uri,
            data.len() as u64,
            Some(ObjectChecksum::new("sha256", digest)),
        )
        .await
        .unwrap();
    v.passed && !v.backend_limited
}

/// The connection is closed on the first three requests for part 2: the SDK's
/// own three attempts at that request all fail, so it is the upload's
/// per-part retry (#668) that sends part 2 a fourth time. Before #668 the
/// upload failed there. Only part 2 is sent again, and the object completes
/// and reads back.
#[tokio::test]
#[ignore = "requires an S3-compatible endpoint and credentials"]
async fn live_a_part_whose_connection_is_reset_is_sent_again_alone() {
    let _one_at_a_time = CASES.lock().await;
    let live = LiveS3::from_env();
    let (name, needs) = (
        "multipart.a_reset_part_is_sent_again_alone",
        &[Capability::Multipart][..],
    );
    live.case(name, needs, || async {
        let s = &live.settings;
        let through = through(s).await;
        let forwarder = &through.forwarder;
        let backend = backend(s, &through.endpoint).await;
        ensure_bucket(s, &backend).await;
        let dir = tempfile::tempdir().unwrap();
        let (path, data, digest) = object(dir.path(), 1);
        let uri = format!("s3://{}/{}", bucket(), unique_key("reset-once"));

        forwarder.refuse.store(3, Ordering::SeqCst);
        let mut report = MultipartReport::default();
        // A part whose request failed every SDK attempt is retried, not
        // the end of the upload.
        upload_resumable_with_report(
            &backend,
            &config(dir.path(), 3),
            &path,
            &uri,
            Some(ObjectChecksum::new("sha256", &digest)),
            fence(&data, &digest),
            &mut report,
        )
        .await
        .expect("a part that failed every SDK attempt is retried");

        assert_eq!(
            [forwarder.sent(1), forwarder.sent(2), forwarder.sent(3)],
            [1, 4, 1],
            "only part 2's request was repeated: {report:?}"
        );
        assert_eq!(
            report.part_retries, 1,
            "the fourth request was the upload's own retry of the part: {report:?}"
        );
        assert!(verifies(&backend, &uri, &data, &digest).await);
        backend.delete_object(&uri).await.unwrap();
    })
    .await;
}

/// Part 2 fails on every request: the upload fails and its session keeps
/// parts 1 and 3. A second backend instance, the way a restarted process
/// builds one, resumes that session, sends part 2 alone, and the completed
/// object reads back.
#[tokio::test]
#[ignore = "requires an S3-compatible endpoint and credentials"]
async fn live_a_second_backend_resumes_the_session_the_first_left() {
    let _one_at_a_time = CASES.lock().await;
    let live = LiveS3::from_env();
    let (name, needs) = (
        "multipart.a_second_backend_resumes_the_session",
        &[
            Capability::Multipart,
            Capability::MultipartResume,
            Capability::MultipartListUploads,
        ][..],
    );
    live.case(name, needs, || async {
        let s = &live.settings;
        let through = through(s).await;
        let forwarder = &through.forwarder;
        let first = backend(s, &through.endpoint).await;
        ensure_bucket(s, &first).await;
        let dir = tempfile::tempdir().unwrap();
        let (path, data, digest) = object(dir.path(), 2);
        let key = unique_key("resume");
        let uri = format!("s3://{}/{key}", bucket());
        let cfg = config(dir.path(), 1);

        forwarder.refuse.store(usize::MAX, Ordering::SeqCst);
        upload_resumable(
            &first,
            &cfg,
            &path,
            &uri,
            Some(ObjectChecksum::new("sha256", &digest)),
            fence(&data, &digest),
        )
        .await
        .expect_err("part 2 is refused on every request");
        let session = load_session(
            &dir.path()
                .join(session_file_name(&uri, &fence(&data, &digest))),
        )
        .expect("the failed upload's session is kept");
        assert_eq!(
            session.parts.keys().copied().collect::<Vec<_>>(),
            vec![1, 3]
        );
        let client = s3_client(s, s.endpoint.as_deref()).await;
        assert_eq!(
            pending_uploads(&client, &key).await,
            1,
            "the store holds the upload"
        );
        drop(first);

        forwarder.refuse.store(0, Ordering::SeqCst);
        forwarder.reset_counts();
        let second = backend(s, &through.endpoint).await;
        upload_resumable(
            &second,
            &cfg,
            &path,
            &uri,
            Some(ObjectChecksum::new("sha256", &digest)),
            fence(&data, &digest),
        )
        .await
        .expect("the second backend resumes the session");
        assert_eq!(
            [forwarder.sent(1), forwarder.sent(2), forwarder.sent(3)],
            [0, 1, 0],
            "the resume sent part 2 and nothing else"
        );
        assert!(verifies(&second, &uri, &data, &digest).await);
        assert_eq!(pending_uploads(&client, &key).await, 0);
        second.delete_object(&uri).await.unwrap();
    })
    .await;
}

/// A session older than the abandon window is swept: its upload is aborted
/// at the store, so its parts are no longer kept there.
#[tokio::test]
#[ignore = "requires an S3-compatible endpoint and credentials"]
async fn live_the_sweep_aborts_an_abandoned_upload_at_the_store() {
    let _one_at_a_time = CASES.lock().await;
    let live = LiveS3::from_env();
    let (name, needs) = (
        "multipart.the_sweep_aborts_an_abandoned_upload",
        &[
            Capability::Multipart,
            Capability::MultipartAbort,
            Capability::MultipartListUploads,
        ][..],
    );
    live.case(name, needs, || async {
        let s = &live.settings;
        let through = through(s).await;
        let forwarder = &through.forwarder;
        let backend = backend(s, &through.endpoint).await;
        ensure_bucket(s, &backend).await;
        let dir = tempfile::tempdir().unwrap();
        let (path, data, digest) = object(dir.path(), 3);
        let key = unique_key("swept");
        let uri = format!("s3://{}/{key}", bucket());
        let mut cfg = config(dir.path(), 1);

        forwarder.refuse.store(usize::MAX, Ordering::SeqCst);
        upload_resumable(
            &backend,
            &cfg,
            &path,
            &uri,
            Some(ObjectChecksum::new("sha256", &digest)),
            fence(&data, &digest),
        )
        .await
        .expect_err("part 2 is refused");
        let client = s3_client(s, s.endpoint.as_deref()).await;
        assert_eq!(pending_uploads(&client, &key).await, 1);

        let session_path = dir
            .path()
            .join(session_file_name(&uri, &fence(&data, &digest)));
        let mut session = load_session(&session_path).unwrap();
        session.updated_at_unix_secs = 1;
        save_session(&session_path, &session).unwrap();
        cfg.abandon_after_secs = 60;
        assert_eq!(cleanup_abandoned(&backend, &cfg).await.unwrap(), 1);
        assert!(!session_path.exists());
        assert_eq!(
            pending_uploads(&client, &key).await,
            0,
            "ListMultipartUploads no longer shows the abandoned upload"
        );
    })
    .await;
}

// The forwarder itself, on every `cargo test`: no store, no credentials.
// The TLS hop is checked against a store on loopback whose certificate the
// test makes, the way the AWS leg's hop is checked against AWS's.

/// A TLS store on loopback for `localhost`. It hands each request it reads
/// (head and `Content-Length` body) to the test and answers each with a
/// `200` whose body is `ok`.
struct TlsStore {
    port: u16,
    /// A client config that trusts the store's certificate.
    trusted: Arc<rustls::ClientConfig>,
    requests: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
    /// TCP connections accepted, and TLS sessions established on them.
    connections: Arc<AtomicUsize>,
    sessions: Arc<AtomicUsize>,
}

/// A self-signed certificate for `localhost`, and a client config that
/// trusts it and nothing else.
fn certificate() -> (
    rustls::pki_types::CertificateDer<'static>,
    rustls::pki_types::PrivateKeyDer<'static>,
    Arc<rustls::ClientConfig>,
) {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = rustls::pki_types::CertificateDer::from(certified.cert.der().to_vec());
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.clone()).unwrap();
    let trusted = rustls::ClientConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (cert, key.into(), Arc::new(trusted))
}

async fn tls_store() -> TlsStore {
    let (cert, key, trusted) = certificate();
    let config = rustls::ServerConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, requests) = tokio::sync::mpsc::unbounded_channel();
    let connections = Arc::new(AtomicUsize::new(0));
    let sessions = Arc::new(AtomicUsize::new(0));
    let (accepted, established) = (Arc::clone(&connections), Arc::clone(&sessions));
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            accepted.fetch_add(1, Ordering::SeqCst);
            let (acceptor, tx, established) =
                (acceptor.clone(), tx.clone(), Arc::clone(&established));
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                established.fetch_add(1, Ordering::SeqCst);
                let mut buf = Vec::new();
                while let Some(request) = read_request(&mut tls, &mut buf).await {
                    let _ = tx.send(request);
                    let answer = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";
                    if tls.write_all(answer).await.is_err() || tls.flush().await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    TlsStore {
        port,
        trusted,
        requests,
        connections,
        sessions,
    }
}

/// One request, head and body, from `stream`; `None` at its end.
async fn read_request<S: AsyncRead + Unpin>(stream: &mut S, buf: &mut Vec<u8>) -> Option<Vec<u8>> {
    let head_end = loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break end + 4;
        }
        let mut chunk = [0u8; 4096];
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    };
    let total = head_end + content_length(&buf[..head_end]);
    while buf.len() < total {
        let mut chunk = [0u8; 4096];
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    }
    Some(buf.drain(..total).collect())
}

/// Start `forwarder` on the test's runtime.
async fn listening(forwarder: &Forwarder) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(forwarder.clone().serve_all(listener));
    addr
}

/// Send `request` to the forwarder on a new connection and read what comes
/// back: a whole `ok` response, or what arrived before the connection closed.
async fn exchange(forwarder: SocketAddr, request: &[u8]) -> Vec<u8> {
    let mut conn = TcpStream::connect(forwarder).await.unwrap();
    conn.write_all(request).await.unwrap();
    let mut got = Vec::new();
    let read = async {
        let mut chunk = [0u8; 4096];
        while !got.ends_with(b"\r\n\r\nok") {
            match conn.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => got.extend_from_slice(&chunk[..n]),
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), read)
        .await
        .expect("the forwarder answered or closed within 20 s");
    got
}

/// A signed-looking `UploadPart` request for part `part`, as a proxy client
/// sends it (absolute form), and as the store must receive it (origin form,
/// every header byte the same).
fn upload_part(port: u16, part: u32) -> (Vec<u8>, Vec<u8>) {
    let target = format!("/bucket/key?partNumber={part}&uploadId=u-1");
    let rest = format!(
        "\r\nhost: localhost:{port}\r\n\
         x-amz-date: 20261210T000000Z\r\n\
         x-amz-security-token: session-token\r\n\
         authorization: AWS4-HMAC-SHA256 Credential=AKID/20261210/us-east-1/s3/aws4_request, \
         SignedHeaders=host;x-amz-date;x-amz-security-token, Signature=0123abcd\r\n\
         content-length: 5\r\n\r\nhello"
    );
    let sent = format!("PUT http://localhost:{port}{target} HTTP/1.1{rest}");
    let received = format!("PUT {target} HTTP/1.1{rest}");
    (sent.into_bytes(), received.into_bytes())
}

#[test]
fn an_absolute_form_head_goes_on_in_origin_form_with_its_headers_unchanged() {
    let head = b"PUT http://bucket.s3.us-east-1.amazonaws.com/k/e%20y?partNumber=2&uploadId=x HTTP/1.1\r\n\
                 host: bucket.s3.us-east-1.amazonaws.com\r\nContent-Length: 12\r\n\r\n";
    assert_eq!(
        proxied(head),
        Some(Proxied {
            authority: "bucket.s3.us-east-1.amazonaws.com".into(),
            path_and_query: "/k/e%20y?partNumber=2&uploadId=x".into(),
            head: b"PUT /k/e%20y?partNumber=2&uploadId=x HTTP/1.1\r\n\
                    host: bucket.s3.us-east-1.amazonaws.com\r\nContent-Length: 12\r\n\r\n"
                .to_vec(),
            content_length: 12,
        })
    );
    assert_eq!(part_number("/k/e%20y?partNumber=2&uploadId=x"), Some(2));
    // A target with a query and no path is `/` with that query.
    let bare = proxied(b"GET http://127.0.0.1:9000?location HTTP/1.1\r\n\r\n").unwrap();
    assert_eq!(
        (bare.authority.as_str(), bare.path_and_query.as_str()),
        ("127.0.0.1:9000", "/?location")
    );
    assert_eq!(bare.head, b"GET /?location HTTP/1.1\r\n\r\n");
}

#[test]
fn a_head_that_names_no_store_is_not_forwarded() {
    // Origin form: what a client sends a store, not a proxy. Its host was
    // signed for wherever it was sent, so it cannot be placed.
    assert_eq!(proxied(b"PUT /b/k?partNumber=2 HTTP/1.1\r\n\r\n"), None);
    assert_eq!(proxied(b"PUT http:///b/k HTTP/1.1\r\n\r\n"), None);
    assert_eq!(proxied(b"PUT https://h/b/k HTTP/1.1\r\n\r\n"), None);
    assert_eq!(proxied(b"PUT http://h/b/k HTTP/1.1 x\r\n\r\n"), None);
}

#[test]
fn a_store_host_and_port_are_read_from_the_authority() {
    assert_eq!(
        host_and_port("127.0.0.1:9000", 80),
        Some(("127.0.0.1", 9000))
    );
    assert_eq!(
        host_and_port("b.s3.us-east-1.amazonaws.com", 443),
        Some(("b.s3.us-east-1.amazonaws.com", 443))
    );
    assert_eq!(host_and_port("[::1]:9000", 80), Some(("::1", 9000)));
    assert_eq!(host_and_port("[::1]", 80), Some(("::1", 80)));
    assert_eq!(host_and_port("h:port", 80), None);
    assert_eq!(host_and_port(":9000", 80), None);
}

#[test]
fn the_backend_signs_for_the_store_host_whatever_its_scheme() {
    // The lab: unchanged, and plain TCP on.
    assert_eq!(
        through_the_forwarder("http://127.0.0.1:9000"),
        Ok(("http://127.0.0.1:9000".to_owned(), false))
    );
    // AWS: the same host, which is what SigV4 signs; TLS on.
    assert_eq!(
        through_the_forwarder("https://s3.us-east-1.amazonaws.com"),
        Ok(("http://s3.us-east-1.amazonaws.com".to_owned(), true))
    );
    // https's default port is not part of the host it signs.
    assert_eq!(
        through_the_forwarder("https://store.example:443/base"),
        Ok(("http://store.example/base".to_owned(), true))
    );
    assert_eq!(
        through_the_forwarder("https://store.example:9443"),
        Ok(("http://store.example:9443".to_owned(), true))
    );
    assert!(through_the_forwarder("ftp://store.example").is_err());
}

#[tokio::test]
async fn the_forwarder_carries_a_request_to_a_tls_store_byte_for_byte() {
    let mut store = tls_store().await;
    let forwarder = Forwarder::new(Upstream::Tls(Arc::clone(&store.trusted)));
    let via = listening(&forwarder).await;
    let (sent, received) = upload_part(store.port, 1);

    let answer = exchange(via, &sent).await;

    assert_eq!(
        String::from_utf8_lossy(&store.requests.recv().await.unwrap()),
        String::from_utf8_lossy(&received),
        "the store got the request in origin form, every header as signed"
    );
    assert_eq!(answer, b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
    assert_eq!(forwarder.sent(1), 1);
    assert_eq!(store.sessions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_refused_part_never_reaches_the_tls_store_and_the_next_request_does() {
    let mut store = tls_store().await;
    let forwarder = Forwarder::new(Upstream::Tls(Arc::clone(&store.trusted)));
    let via = listening(&forwarder).await;
    forwarder.refuse.store(1, Ordering::SeqCst);
    let (sent, received) = upload_part(store.port, 2);

    // The forwarder decides before it dials the store, so once the client
    // sees its connection closed, the store has not been reached.
    assert_eq!(
        exchange(via, &sent).await,
        b"",
        "the refusal sends nothing back"
    );
    assert_eq!(store.connections.load(Ordering::SeqCst), 0);
    assert!(store.requests.try_recv().is_err());

    // The refusal is spent: the client's next attempt goes through.
    assert!(exchange(via, &sent).await.ends_with(b"ok"));
    assert_eq!(store.requests.recv().await.unwrap(), received);
    assert_eq!(forwarder.sent(2), 2, "both attempts were counted");
}

#[tokio::test]
async fn the_forwarder_sends_nothing_to_a_tls_store_it_does_not_trust() {
    let mut store = tls_store().await;
    // Trusts a certificate, just not the store's.
    let (_, _, other) = certificate();
    let forwarder = Forwarder::new(Upstream::Tls(other));
    let via = listening(&forwarder).await;
    let (sent, _) = upload_part(store.port, 1);

    assert_eq!(exchange(via, &sent).await, b"");
    // The forwarder dialled and refused the certificate: no session, and
    // so no request, reached the store.
    assert_eq!(store.connections.load(Ordering::SeqCst), 1);
    assert_eq!(store.sessions.load(Ordering::SeqCst), 0);
    assert!(store.requests.try_recv().is_err());
}

#[tokio::test]
async fn a_request_for_a_host_under_invalid_is_answered_by_the_forwarder() {
    let store = tls_store().await;
    let forwarder = Forwarder::new(Upstream::Tls(Arc::clone(&store.trusted)));
    let via = listening(&forwarder).await;

    let answer = exchange(
        via,
        b"HEAD http://bucket.forwarder-canary.invalid/ HTTP/1.1\r\n\
          host: bucket.forwarder-canary.invalid\r\n\r\n",
    )
    .await;

    assert!(answer.starts_with(b"HTTP/1.1 404 "), "{answer:?}");
    assert_eq!(forwarder.canaries.load(Ordering::SeqCst), 1);
    assert_eq!(store.connections.load(Ordering::SeqCst), 0);
}

//! How the native S3 backend, as built, finds its credentials, its proxy and
//! the certificate authority it trusts: the claims
//! `docs/deploy/store-identity.md` makes, each shown here against a backend
//! from `build_backend`, not against a bare SDK client.
//!
//! - Credentials from a `credential_process` profile: the helper's short-lived
//!   key, and its session token, sign the request. This is the hook a device
//!   uses to turn its own identity (a certificate, a TPM key) into temporary
//!   store credentials without a long-lived key on disk.
//! - `HTTPS_PROXY`: an `https://` store is reached through a `CONNECT` tunnel
//!   on the proxy, and the store's host is never resolved by the engine.
//! - `SSL_CERT_FILE`: a store whose certificate is issued by a private CA
//!   named there is trusted, and one that is not is refused. Verification is
//!   not turned off by trusting a file.
//!
//! The SDK reads all three from the process environment, so each case runs
//! in a child process of its own, with the ambient AWS, proxy and trust-store
//! variables of the host removed, and no test here mutates the environment
//! of a process another test shares.
#![cfg(unix)]

use std::process::Command;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use vtop_core::checksum::digest_bytes;
use vtop_core::config::UploadConfig;
use vtop_core::ChecksumAlgorithm;
use vtop_upload::{ObjectChecksum, UploadBackend, VerificationMethod};

/// Set in a child process: which case it runs.
const CHILD: &str = "VTOP_STORE_IDENTITY_CHILD";

/// Base64 SHA-256 of `payload`, the stored object every case answers for
/// (the same value `verification_method.rs` computed independently).
const PAYLOAD_SHA256_B64: &str = "I59Z7VXnN8dxR89VrQwbAwttfudIp0JpUvm4UtWpNeU=";

/// The store's host in the proxy case: under `.invalid` (RFC 6761), which no
/// resolver answers, so the only way a request reaches it is the proxy.
const STORE_HOST: &str = "edge-store.invalid";

/// What the `credential_process` helper prints: the documented version 1
/// output of a credential process.
const ACCESS_KEY: &str = "AKIAEDGEPROCESSEXAMPLE";
const SESSION_TOKEN: &str = "edge-process-session-token";

/// Variables of the host that would decide the case instead of the test:
/// ambient credentials, profiles, endpoints, proxies and trust stores.
const AMBIENT: &[&str] = &[
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_PROFILE",
    "AWS_DEFAULT_PROFILE",
    "AWS_CONFIG_FILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT_URL_S3",
    "AWS_REQUEST_CHECKSUM_CALCULATION",
    "VTOP_S3_ENDPOINT_URL",
    "VTOP_S3_VERIFY_TLS",
    "VTOP_S3_FORCE_PATH_STYLE",
    "VTOP_S3_TRANSPORT",
    "HTTP_PROXY",
    "http_proxy",
    "HTTPS_PROXY",
    "https_proxy",
    "ALL_PROXY",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
];

/// Run the test named `test` again in a child process, as case `case`, with
/// the ambient variables removed and `env` set.
fn in_child(test: &str, case: &str, env: &[(&str, String)]) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, case);
    for name in AMBIENT {
        command.env_remove(name);
    }
    for (name, value) in env {
        command.env(name, value);
    }
    let out = command.output().unwrap();
    // The child's panic goes to its stderr (it runs with --nocapture); its
    // stdout holds only the harness's summary. Stderr first, so the cause
    // leads the message.
    assert!(
        out.status.success(),
        "case {case} failed ({}).\nchild stderr:\n{}\nchild stdout:\n{}",
        out.status,
        String::from_utf8_lossy(&out.stderr),
        String::from_utf8_lossy(&out.stdout)
    );
}

/// Read one request (or response) head, up to its blank line.
async fn read_head<S: AsyncRead + Unpin>(stream: &mut S) -> Option<String> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        let mut byte = [0u8];
        stream.read_exact(&mut byte).await.ok()?;
        head.push(byte[0]);
        if head.len() > 64 * 1024 {
            return None;
        }
    }
    Some(String::from_utf8_lossy(&head).into_owned())
}

fn first_line(head: &str) -> String {
    head.lines().next().unwrap_or_default().to_owned()
}

/// The answer to a HEAD of the stored object: its size and the
/// store-computed SHA-256, as S3 answers for a single PUT.
fn head_answer() -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: 7\r\nx-amz-checksum-sha256: {PAYLOAD_SHA256_B64}\r\n\
         Connection: close\r\n\r\n"
    )
}

/// The native S3 backend for `endpoint`, with path-style addressing.
async fn backend(endpoint: &str, verify_tls: bool) -> Arc<dyn UploadBackend> {
    let mut config: UploadConfig = serde_json::from_value(serde_json::json!({
        "bucket": "b",
        "endpoint_url": endpoint,
        "force_path_style": true,
        "verify_tls": verify_tls,
    }))
    .unwrap();
    config.backend = "s3_native".into();
    vtop_upload::build_backend(&config).await.unwrap()
}

fn payload_sha256() -> String {
    digest_bytes(ChecksumAlgorithm::Sha256, b"payload").unwrap()
}

#[test]
fn a_credential_process_profile_signs_the_requests() {
    const TEST: &str = "a_credential_process_profile_signs_the_requests";
    if std::env::var_os(CHILD).is_none() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let helper = dir.path().join("issue-credentials");
        std::fs::write(
            &helper,
            format!(
                "#!/bin/sh\ncat <<'EOF'\n{{\"Version\": 1, \"AccessKeyId\": \"{ACCESS_KEY}\", \
                 \"SecretAccessKey\": \"edge-process-secret\", \"SessionToken\": \
                 \"{SESSION_TOKEN}\", \"Expiration\": \"2099-01-01T00:00:00Z\"}}\nEOF\n"
            ),
        )
        .unwrap();
        std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o700)).unwrap();
        let profiles = dir.path().join("config");
        std::fs::write(
            &profiles,
            format!(
                "[profile edge]\ncredential_process = {}\n",
                helper.display()
            ),
        )
        .unwrap();
        in_child(
            TEST,
            "credential_process",
            &[
                ("AWS_CONFIG_FILE", profiles.display().to_string()),
                (
                    "AWS_SHARED_CREDENTIALS_FILE",
                    dir.path().join("absent").display().to_string(),
                ),
                ("AWS_PROFILE", "edge".to_owned()),
                ("AWS_EC2_METADATA_DISABLED", "true".to_owned()),
            ],
        );
        return;
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let heads = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen = heads.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let seen = seen.clone();
                tokio::spawn(async move {
                    let Some(head) = read_head(&mut socket).await else {
                        return;
                    };
                    seen.lock().unwrap().push(head);
                    let _ = socket.write_all(head_answer().as_bytes()).await;
                });
            }
        });
        let backend = backend(&endpoint, false).await;
        let digest = payload_sha256();
        let result = backend
            .verify_object(
                "s3://b/key",
                7,
                Some(ObjectChecksum::new("sha256", &digest)),
            )
            .await
            .unwrap();
        assert!(result.passed, "{}", result.message);
        let heads = heads.lock().unwrap().clone();
        assert_eq!(heads.len(), 1, "one HEAD, nothing else: {heads:#?}");
        let head = heads[0].to_ascii_lowercase();
        assert!(
            head.contains(&format!("credential={}/", ACCESS_KEY.to_ascii_lowercase())),
            "the request is not signed with the helper's key:\n{}",
            heads[0]
        );
        assert!(
            head.contains(&format!("x-amz-security-token: {SESSION_TOKEN}")),
            "the helper's session token is not sent:\n{}",
            heads[0]
        );
        server.abort();
    });
}

#[test]
fn an_https_store_is_reached_through_the_proxy_and_trusted_only_by_the_named_ca() {
    const TEST: &str =
        "an_https_store_is_reached_through_the_proxy_and_trusted_only_by_the_named_ca";
    let case = std::env::var(CHILD).ok();
    let Some(case) = case else {
        for case in ["trusted", "untrusted"] {
            in_child(
                TEST,
                case,
                &[
                    ("AWS_ACCESS_KEY_ID", "test".to_owned()),
                    ("AWS_SECRET_ACCESS_KEY", "test".to_owned()),
                    ("AWS_EC2_METADATA_DISABLED", "true".to_owned()),
                ],
            );
        }
        return;
    };
    let trusted = match case.as_str() {
        "trusted" => true,
        "untrusted" => false,
        other => panic!("unknown case {other}"),
    };
    // The store's certificate, and, for the untrusted case, another one for
    // the same name that is the only one the trust file holds.
    let store = rcgen::generate_simple_self_signed(vec![STORE_HOST.to_owned()]).unwrap();
    let stranger = rcgen::generate_simple_self_signed(vec![STORE_HOST.to_owned()]).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let trust_file = dir.path().join("private-ca.pem");
    let named = if trusted { &store } else { &stranger };
    std::fs::write(&trust_file, named.cert.pem()).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    // Set before the runtime starts, and before anything has read them: only
    // this test runs in this process, and the SDK reads both when the backend
    // is built.
    std::env::set_var(
        "HTTPS_PROXY",
        format!("http://{}", listener.local_addr().unwrap()),
    );
    std::env::set_var("SSL_CERT_FILE", &trust_file);
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(proxy_case(trusted, listener, &store));
}

/// One proxy case: the proxy listens on `listener` and is the store at the
/// far end of its tunnel, serving `store`'s certificate, which the trust file
/// names (`trusted`) or does not.
async fn proxy_case(
    trusted: bool,
    listener: std::net::TcpListener,
    store: &rcgen::CertifiedKey<rcgen::KeyPair>,
) {
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![store.cert.der().clone()],
            PrivateKeyDer::from(PrivatePkcs8KeyDer::from(store.signing_key.serialize_der())),
        )
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));

    // The proxy: it opens the tunnel, and is itself the store at the far
    // end of it, so what crossed the tunnel is seen here.
    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let log = seen.clone();
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let log = log.clone();
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let Some(head) = read_head(&mut socket).await else {
                    return;
                };
                let line = first_line(&head);
                log.lock().unwrap().push(line.clone());
                if !line.starts_with(&format!("CONNECT {STORE_HOST}:443 ")) {
                    let _ = socket
                        .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
                        .await;
                    return;
                }
                if socket
                    .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                    .await
                    .is_err()
                {
                    return;
                }
                let Ok(mut tunnelled) = acceptor.accept(socket).await else {
                    log.lock().unwrap().push("handshake refused".to_owned());
                    return;
                };
                let Some(head) = read_head(&mut tunnelled).await else {
                    return;
                };
                log.lock()
                    .unwrap()
                    .push(format!("tunnelled {}", first_line(&head)));
                let _ = tunnelled.write_all(head_answer().as_bytes()).await;
                let _ = tunnelled.shutdown().await;
            });
        }
    });
    let backend = backend(&format!("https://{STORE_HOST}"), true).await;
    let digest = payload_sha256();
    let result = backend
        .verify_object(
            "s3://b/key",
            7,
            Some(ObjectChecksum::new("sha256", &digest)),
        )
        .await;
    let seen = seen.lock().unwrap().clone();
    assert!(
        seen.first()
            .is_some_and(|line| line.starts_with(&format!("CONNECT {STORE_HOST}:443 "))),
        "the store was not reached through the proxy's tunnel: {seen:#?}"
    );
    if trusted {
        let result = result.unwrap();
        assert!(result.passed, "{}", result.message);
        assert_eq!(result.method, Some(VerificationMethod::StoreChecksum));
        // The SDK's client marks a tunnelled connection as proxied, so hyper
        // writes the target in absolute form inside the tunnel too. The store
        // must accept either form (RFC 9112, 3.2.2); both name this object
        // on this store.
        let origin_form = "tunnelled HEAD /b/key ";
        let absolute_form = format!("tunnelled HEAD https://{STORE_HOST}/b/key ");
        assert!(
            seen.iter()
                .any(|line| line.starts_with(origin_form) || line.starts_with(&absolute_form)),
            "the HEAD of the object did not cross the tunnel: {seen:#?}"
        );
    } else {
        if let Ok(passed) = result.as_ref().map(|r| r.passed) {
            assert!(
                !passed,
                "a store the trust file does not name was trusted: {:?}",
                result.map(|r| r.message)
            );
        }
        assert!(
            !seen.iter().any(|line| line.starts_with("tunnelled")),
            "a request crossed a tunnel to an untrusted store: {seen:#?}"
        );
    }
    server.abort();
}

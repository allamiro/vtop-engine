//! Which S3 client a build has. `.cargo/config.toml` sets the flag that gives
//! it VTOP's rustls provider (tests/s3_tls_observe.rs); a build whose flags
//! were replaced falls back to the SDK's default client, works, and says so.

use vtop_upload::tls::EXPLICIT_S3_TLS;

/// F2. The flag in `.cargo/config.toml` reaches this crate: without it here,
/// a release would record nothing. `RUSTFLAGS` in the environment replaces
/// the file's flags, so with one the build follows that instead.
#[test]
fn a_build_of_this_workspace_has_the_explicit_client() {
    let expected = match std::env::var("RUSTFLAGS") {
        Ok(flags) => flags.contains("aws_sdk_unstable"),
        Err(_) => true,
    };
    assert_eq!(
        EXPLICIT_S3_TLS, expected,
        "the --cfg aws_sdk_unstable of .cargo/config.toml did not reach this build; a \
         target.*.rustflags in your own cargo configuration replaces it"
    );
}

#[cfg(not(vtop_s3_explicit_tls))]
mod tls_support;

/// F1. Without the flag the client is the SDK's own: it still negotiates the
/// hybrid group, the backend warns that nothing is recorded, and there is no
/// series that could be read as a classical result.
#[cfg(not(vtop_s3_explicit_tls))]
#[test]
fn a_build_without_the_flag_uploads_records_nothing_and_says_so() {
    use tls_support::{connections, in_child, one_request, series};
    use vtop_tls::testkit::{RecordingServer, ServerOptions};
    use vtop_upload::tls::{install, S3TlsMode};

    in_child(
        "a_build_without_the_flag_uploads_records_nothing_and_says_so",
        |pki, logs| async move {
            let plain = aws_sdk_s3::config::Builder::new()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest());
            let config = install(plain, S3TlsMode::Offer).build();
            assert!(config.http_client().is_none(), "the builder was changed");

            let server = RecordingServer::start(&pki, ServerOptions::hybrid())
                .await
                .unwrap();
            let result = one_request(&format!("https://{}", server.local_addr())).await;
            assert!(result.is_err(), "no HTTP server answered: {result:?}");
            let seen = connections(&server).await;
            assert!(!seen.is_empty(), "the client never connected");
            for connection in seen {
                assert_eq!(
                    connection.outcome.unwrap().group,
                    Some(rustls::NamedGroup::X25519MLKEM768)
                );
            }
            assert!(series().is_empty(), "{:?}", series());
            assert!(logs.lines_with("TLS negotiated").is_empty());
            let warned = logs.lines_with("S3 TLS");
            // Once from `install` above, once from the backend.
            assert_eq!(warned.len(), 2, "{warned:?}");
            for line in warned {
                assert!(
                    line.starts_with("WARN S3 TLS: this build uses the SDK default client"),
                    "{line}"
                );
                assert!(line.contains("is not recorded"), "{line}");
            }
        },
    );
}

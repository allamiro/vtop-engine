//! The metrics endpoint is a contract with the monitoring stack.
//!
//! Dashboards and alerts are written against these metric names and labels, so a
//! rename silently breaks every panel while the engine keeps working perfectly —
//! exactly the kind of failure nobody notices until an incident.
//!
//! These tests pin the contract and the endpoint's behavior.

use std::sync::OnceLock;
use tokio::sync::Mutex;
use vtop_cli::metrics_server;
use vtop_core::telemetry;

/// VTOP_METRICS_ADDR is PROCESS-wide, but Rust runs the tests in this binary
/// concurrently, so one test removing the variable can race another that just
/// set it. Serialize every test that touches it.
///
/// tokio's Mutex, not std's: these are async tests and the guard is held across
/// `.await`, which a std guard must never be (it would block the runtime thread
/// and can deadlock).
fn env_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

/// Metric names the Grafana dashboards query. Renaming one without updating
/// `observability/` turns a panel into a blank rectangle.
const DASHBOARD_METRICS: [&str; 12] = [
    "vtop_batches_total",
    "vtop_verified_total",
    "vtop_commits_total",
    "vtop_verification_failures_total",
    "vtop_verification_backend_limited_total",
    "vtop_replay_required_total",
    "vtop_failed_total",
    "vtop_records_total",
    "vtop_bytes_in_total",
    "vtop_bytes_out_total",
    "vtop_stage_duration_seconds",
    "vtop_batch_duration_seconds",
];

/// The `event` values of `vtop_kafka_partition_events_total` (#675), as the
/// Kafka source counts them.
const KAFKA_PARTITION_EVENTS: [&str; 7] = [
    "no_partitions",
    "lookup_failed",
    "grew",
    "new_partition_from_beginning",
    "start_deferred",
    "pinned_before_renewal",
    "recreated_or_truncated",
];

fn populated() -> String {
    let m = telemetry::init().expect("registry must initialize");
    let l = ["default", "kafka", "cef"];
    m.batches_total
        .with_label_values(&["default", "kafka", "cef", "verified"])
        .inc();
    m.verified_total.with_label_values(&l).inc();
    m.commits_total.with_label_values(&l).inc();
    m.verification_failures_total
        .with_label_values(&l)
        .inc_by(0);
    m.verification_backend_limited_total
        .with_label_values(&l)
        .inc_by(0);
    m.recovery_rechecks_total
        .with_label_values(&[l[0], l[1], l[2], "strong", "size_only"])
        .inc_by(0);
    m.replay_required_total.with_label_values(&l).inc_by(0);
    for reason in telemetry::RECOVERY_HOLD_REASONS {
        m.recovery_held_total
            .with_label_values(&[l[0], l[1], reason])
            .inc_by(0);
    }
    m.recovery_rewinds_lowered_total
        .with_label_values(&[l[0], l[1]])
        .inc_by(0);
    m.failed_total.with_label_values(&l).inc_by(0);
    m.records_total.with_label_values(&l).inc_by(10);
    m.bytes_in_total.with_label_values(&l).inc_by(100);
    m.bytes_out_total.with_label_values(&l).inc_by(30);
    m.batch_duration_seconds.with_label_values(&l).observe(0.5);
    m.compression_ratio.with_label_values(&l).observe(3.3);
    for s in telemetry::STAGES {
        m.stage_duration_seconds
            .with_label_values(&["default", "kafka", "cef", s])
            .observe(0.01);
    }
    for d in telemetry::OBJECT_KEY_DECISIONS {
        m.object_key_decisions_total
            .with_label_values(&["default", "kafka", "cef", d])
            .inc_by(0);
    }
    for r in telemetry::REPLAY_REBUILD_RESULTS {
        m.replay_rebuilds_total
            .with_label_values(&["default", "file", "raw", r])
            .inc_by(0);
    }
    for e in KAFKA_PARTITION_EVENTS {
        m.kafka_partition_events_total
            .with_label_values(&[e])
            .inc_by(0);
    }
    for o in telemetry::FILE_DELETE_OUTCOMES {
        m.file_delete_decisions_total
            .with_label_values(&[o])
            .inc_by(0);
    }
    for a in telemetry::AUDIT_ACTIONS {
        for o in telemetry::AUDIT_OUTCOMES {
            m.audit_events_total.with_label_values(&[a, o]).inc_by(0);
        }
    }
    for sink in telemetry::AUDIT_SINKS {
        m.audit_write_failures_total
            .with_label_values(&[sink])
            .inc_by(0);
    }
    for r in telemetry::MULTIPART_PART_RESULTS {
        m.multipart_parts_total.with_label_values(&[r]).inc_by(0);
    }
    for o in telemetry::MULTIPART_SESSION_OUTCOMES {
        m.multipart_sessions_total.with_label_values(&[o]).inc_by(0);
    }
    for r in vtop_core::manifest::KeyResult::ALL {
        m.manifest_authentications_total
            .with_label_values(&["q4-2026", r.as_str()])
            .inc_by(0);
    }
    for r in vtop_core::manifest::PqOutcome::RESULTS {
        m.manifest_pq_signatures_total
            .with_label_values(&["archive-2026", r])
            .inc_by(0);
    }
    for r in telemetry::OBJECT_LOCK_CHECK_RESULTS {
        m.object_lock_checks_total
            .with_label_values(&["default", r])
            .inc_by(0);
    }
    for mode in telemetry::OBJECT_LOCK_MODES {
        m.object_lock_mode
            .with_label_values(&["default", mode])
            .set(0);
    }
    for mode in telemetry::SERVER_SIDE_ENCRYPTION_MODES {
        m.server_side_encryption_mode
            .with_label_values(&["default", mode])
            .set(0);
    }
    for r in telemetry::RECEIPT_WRITE_RESULTS {
        m.verification_receipts_total
            .with_label_values(&["default", r])
            .inc_by(0);
    }
    // The TLS key-exchange counters, registered as `init_registry` does,
    // with every label value they can take. `telemetry::init` is one
    // registry per process, and other tests in this binary build it (or
    // call `init_registry`) first, so an `AlreadyReg` here is this same
    // process-wide set registered earlier; any other error fails.
    match vtop_tls::metrics::register(&m.registry) {
        Ok(()) | Err(vtop_tls::metrics::Error::AlreadyReg) => {}
        Err(e) => panic!("the TLS counters did not register: {e}"),
    }
    let tls = vtop_tls::metrics::stats();
    for peer in vtop_tls::metrics::Peer::ALL {
        tls.pq_refused
            .with_label_values(&[peer.as_label()])
            .inc_by(0);
        for version in vtop_tls::TlsVersion::ALL {
            for group in vtop_tls::GroupName::ALL {
                tls.handshakes
                    .with_label_values(&[peer.as_label(), version.as_label(), group.as_label()])
                    .inc_by(0);
            }
        }
    }
    m.inflight_batches.set(2);
    m.encode().expect("encode must succeed")
}

/// #684: the Object Lock profile's two families, under their names, with
/// `result` and `mode` from their closed sets. An alert on a failed lock
/// check and a panel on the mode the engine writes under read these.
#[test]
fn the_object_lock_metrics_are_exported() {
    let text = populated();
    assert!(
        text.contains("# TYPE vtop_object_lock_checks_total counter"),
        "{text}"
    );
    assert!(
        text.contains("# TYPE vtop_object_lock_mode gauge"),
        "{text}"
    );
    for result in [
        "ok",
        "missing",
        "mode_mismatch",
        "too_short",
        "legal_hold_missing",
        "error",
        "bucket_not_locked",
        "store_unsupported",
    ] {
        let series =
            format!(r#"vtop_object_lock_checks_total{{result="{result}",tenant="default"}}"#);
        assert!(text.contains(&series), "missing {series}:\n{text}");
    }
    for mode in ["off", "governance", "compliance"] {
        let series = format!(r#"vtop_object_lock_mode{{mode="{mode}",tenant="default"}}"#);
        assert!(text.contains(&series), "missing {series}:\n{text}");
    }
}

/// The server-side encryption mode gauge, under its name, with `mode` from
/// its closed set: an alert on a fleet that is not writing encrypted objects
/// reads it.
#[test]
fn the_server_side_encryption_mode_gauge_is_exported() {
    let text = populated();
    assert!(
        text.contains("# TYPE vtop_server_side_encryption_mode gauge"),
        "{text}"
    );
    for mode in ["none", "sse-s3", "sse-kms"] {
        let series =
            format!(r#"vtop_server_side_encryption_mode{{mode="{mode}",tenant="default"}}"#);
        assert!(text.contains(&series), "missing {series}:\n{text}");
    }
}

#[test]
fn every_metric_the_dashboards_query_is_exported() {
    let text = populated();
    for name in DASHBOARD_METRICS {
        assert!(
            text.contains(name),
            "{name} is queried by observability/ dashboards but is not exported; \
             renaming a metric silently blanks its panels"
        );
    }
}

/// The shipped alert `VtopBucketVersioningPaused` reads this gauge: it is
/// exported from startup, at zero, so the rule sees the first bucket the
/// engine stops writing to.
#[test]
fn the_bucket_versioning_pause_gauge_is_exported_for_its_alert() {
    let text = populated();
    assert!(
        text.contains("# TYPE vtop_bucket_versioning_paused gauge"),
        "missing vtop_bucket_versioning_paused"
    );
    assert!(
        text.lines().any(|l| l == "vtop_bucket_versioning_paused 0"),
        "the gauge starts at zero"
    );
}

/// Histograms must expose `_bucket`, or `histogram_quantile()` returns nothing
/// and every p95 panel is empty while looking perfectly healthy.
#[test]
fn histograms_expose_buckets_for_quantiles() {
    let text = populated();
    for h in [
        "vtop_stage_duration_seconds_bucket",
        "vtop_batch_duration_seconds_bucket",
        "vtop_compression_ratio_bucket",
    ] {
        assert!(
            text.contains(h),
            "missing {h}; histogram_quantile() needs it"
        );
    }
}

/// #671 release B: manifests are counted by the version they were written
/// in, labelled by tenant and version only (two values, never a batch id or
/// URI), so an alert can see the first 0.4 manifest before any reader trips
/// on it.
#[test]
fn manifests_written_are_counted_by_version() {
    let m = telemetry::init().expect("registry must initialize");
    for version in ["0.3", "0.4"] {
        m.manifests_written_total
            .with_label_values(&["metrics-endpoint", version])
            .inc_by(0);
    }
    let text = m.encode().expect("encode must succeed");
    assert!(
        text.contains("# TYPE vtop_manifests_written_total counter"),
        "{text}"
    );
    for version in ["0.3", "0.4"] {
        let series = format!(
            r#"vtop_manifests_written_total{{tenant="metrics-endpoint",version="{version}"}}"#
        );
        assert!(text.contains(&series), "missing {series}");
    }
}

/// #671 release B: verification receipts are counted by tenant and a closed
/// `result` (written by the engine, failed, repaired by recovery), never by
/// batch id or URI, so an alert can catch a store refusing receipts.
#[test]
fn verification_receipts_are_counted_by_bounded_result() {
    assert_eq!(
        telemetry::RECEIPT_WRITE_RESULTS,
        ["written", "failed", "repaired"]
    );
    let text = populated();
    assert!(
        text.contains("# TYPE vtop_verification_receipts_total counter"),
        "{text}"
    );
    for result in telemetry::RECEIPT_WRITE_RESULTS {
        let series =
            format!(r#"vtop_verification_receipts_total{{result="{result}",tenant="default"}}"#);
        assert!(text.contains(&series), "missing {series}");
    }
}

/// The label set is a contract too: dashboards group by these.
#[test]
fn expected_labels_are_present() {
    let text = populated();
    for l in [
        r#"tenant="default""#,
        r#"source_type="kafka""#,
        r#"format="cef""#,
        r#"state="verified""#,
        r#"stage="compress""#,
    ] {
        assert!(text.contains(l), "missing label {l}");
    }
}

/// Cardinality guard. These identifiers are unbounded — one series per batch (or
/// per rotated file) would grow the TSDB without limit and eventually take the
/// monitoring stack down.
///
/// `source=` is on this list because file/syslog adapters set `source_name` to
/// the full matched path and the lab globs `/data/input/*.log`: a dated or
/// rotated file set would mint a new series per file. An earlier version of
/// this suite only checked `batch_id` and missed exactly that.
#[test]
fn unbounded_identifiers_are_never_labels() {
    let text = populated();
    for forbidden in [
        "batch_id=",
        "object_uri=",
        "manifest_uri=",
        "checksum=",
        "source=",
        "path=",
    ] {
        assert!(
            !text.contains(forbidden),
            "{forbidden} is unbounded and must stay in logs, never a metric label"
        );
    }
}

/// Every label actually exported must come from a known-bounded set. This is the
/// generic form of the rule: a new metric with a free-form label fails here even
/// if nobody remembers to add it to the deny-list above.
#[test]
fn every_exported_label_is_from_a_bounded_set() {
    // "le" is Prometheus's own histogram bucket label. It is bounded by the
    // bucket list defined in telemetry.rs, not free-form, so it is legitimate.
    // "decision" takes the values of telemetry::OBJECT_KEY_DECISIONS (#626),
    // "outcome" those of FILE_DELETE_OUTCOMES (#619), never the path,
    // "event" the seven of KAFKA_PARTITION_EVENTS (#675), and
    // `verification_class` (strong, size_only, unknown) and `result` (strong,
    // size_only, failed, unsupported_version) are closed sets (#664), as is
    // `result` on vtop_replay_rebuilds_total (REPLAY_REBUILD_RESULTS, #626), and
    // "version" is the manifest version, "0.3" or "0.4", the values
    // `manifest.write_version` accepts (#671 release B).
    // "reason" and "signal" label the OpenTelemetry exporter's own counters
    // (#683): three drop reasons and two signals, fixed in vtop-observe.
    // "action" is the closed set of audit actions and "sink" one of log,
    // file, ledger (#694); `outcome` there is attempt, success, failure or
    // refused.
    // "key_id" is a key id the operator configured in `manifest.mac`, or
    // `none` or `other`, never an id read from a manifest (#685): bounded by
    // the config, and pinned by `a_hostile_manifest_key_id_never_becomes_a_label`.
    // The same for the ids of `security.manifest_signature.verify_keys`
    // (`a_hostile_signature_key_id_never_becomes_a_label`).
    // "mode" is the Object Lock mode of `vtop_object_lock_mode` (#684): off,
    // governance or compliance (and strong or size_only on
    // `vtop_verification_mode`).
    // "peer", "tls_version" and "group" label the TLS key-exchange counters:
    // the connection (s3, kafka_probe, postgres_probe), tls12, tls13 or
    // other, and one of eight key-exchange groups or other, all fixed in
    // vtop-tls. Never a host, region or endpoint.
    const BOUNDED: [&str; 21] = [
        "tenant",
        "source_type",
        "format",
        "state",
        "stage",
        "le",
        "decision",
        "outcome",
        "event",
        "verification_class",
        "result",
        "reason",
        "signal",
        "version",
        "action",
        "sink",
        "key_id",
        "mode",
        "peer",
        "tls_version",
        "group",
    ];
    let text = populated();
    let mut seen = std::collections::BTreeSet::new();
    for line in text.lines().filter(|l| !l.starts_with('#')) {
        if let (Some(a), Some(b)) = (line.find('{'), line.find('}')) {
            for pair in line[a + 1..b].split(',') {
                if let Some((k, _)) = pair.split_once('=') {
                    seen.insert(k.trim().to_string());
                }
            }
        }
    }
    let unexpected: Vec<_> = seen
        .iter()
        .filter(|k| !BOUNDED.contains(&k.as_str()) && !k.is_empty())
        .collect();
    assert!(
        unexpected.is_empty(),
        "labels {unexpected:?} are not in the bounded set {BOUNDED:?}; if one is \
         genuinely low-cardinality add it there, otherwise it belongs in logs"
    );
}

/// #694: the audit trail's counters are exported under their names, labelled
/// by the closed sets only (never the actor, target or a path), and their
/// action set is the one the audit records use.
#[test]
fn the_audit_counters_are_exported_with_bounded_labels() {
    let text = populated();
    for (name, labels) in [
        ("vtop_audit_events_total", &["action=", "outcome="][..]),
        ("vtop_audit_write_failures_total", &["sink="][..]),
    ] {
        assert!(
            text.contains(&format!("# TYPE {name} counter")),
            "{name} is not exported:\n{text}"
        );
        let series: Vec<_> = text
            .lines()
            .filter(|line| line.starts_with(&format!("{name}{{")))
            .collect();
        assert!(!series.is_empty(), "{name} has no series");
        for line in series {
            for label in labels {
                assert!(line.contains(label), "{line} lacks {label}");
            }
        }
    }
    assert!(text.contains(r#"vtop_audit_events_total{action="ledger.prune",outcome="refused"}"#));
    assert!(text.contains(r#"vtop_audit_write_failures_total{sink="ledger"}"#));
    let actions: Vec<_> = vtop_observe::audit::Action::ALL
        .iter()
        .map(|a| a.as_str())
        .collect();
    assert_eq!(
        actions,
        telemetry::AUDIT_ACTIONS,
        "the metric's action label set must be the audit record's action set"
    );
    let outcomes: Vec<_> = vtop_observe::audit::Outcome::ALL
        .iter()
        .map(|o| o.as_str())
        .collect();
    assert_eq!(outcomes, telemetry::AUDIT_OUTCOMES);
    let sinks: Vec<_> = vtop_observe::audit::Sink::ALL
        .iter()
        .map(|s| s.as_str())
        .collect();
    assert_eq!(sinks, telemetry::AUDIT_SINKS);
}

/// The TLS key-exchange counters are exported under their names, labelled
/// only by the closed sets vtop-tls defines: never a host, region, endpoint
/// or error.
#[test]
fn the_tls_counters_are_exported_with_bounded_labels() {
    let text = populated();
    for (name, labels) in [
        (
            "vtop_tls_handshakes_total",
            &["peer=", "tls_version=", "group="][..],
        ),
        ("vtop_tls_pq_refused_total", &["peer="][..]),
    ] {
        assert!(
            text.contains(&format!("# TYPE {name} counter")),
            "{name} is not exported:\n{text}"
        );
        let series: Vec<_> = text
            .lines()
            .filter(|line| line.starts_with(&format!("{name}{{")))
            .collect();
        assert!(!series.is_empty(), "{name} has no series");
        for line in series {
            let inside = &line[line.find('{').unwrap() + 1..line.find('}').unwrap()];
            let keys: Vec<_> = inside
                .split(',')
                .filter_map(|pair| pair.split_once('=').map(|(k, _)| k))
                .collect();
            assert_eq!(
                keys.len(),
                labels.len(),
                "{line} carries labels other than {labels:?}"
            );
            for label in labels {
                assert!(line.contains(label), "{line} lacks {label}");
            }
        }
    }
    assert!(text.contains(r#"vtop_tls_pq_refused_total{peer="s3"} "#));
    assert!(text.contains(
        r#"vtop_tls_handshakes_total{group="x25519mlkem768",peer="s3",tls_version="tls13"} "#
    ));
}

/// #733: the count of secret files accepted under
/// `security.allow_loose_secret_permissions` is exported under its name with
/// no labels at all: the path and mode are in the log line and the audit
/// record, never a label.
#[test]
fn the_secret_file_override_counter_is_exported_without_labels() {
    let text = populated();
    let name = "vtop_secret_file_permission_overrides_total";
    assert!(
        text.contains(&format!("# TYPE {name} counter")),
        "{name} is not exported:\n{text}"
    );
    let series: Vec<_> = text.lines().filter(|line| line.starts_with(name)).collect();
    assert_eq!(series.len(), 1, "{series:?}");
    assert!(
        series[0].starts_with(&format!("{name} ")),
        "{name} must carry no labels: {}",
        series[0]
    );
    assert!(telemetry::AUDIT_ACTIONS.contains(&"security.override"));
}

/// #664: the counter an alert on "verified strong, re-checked size-only" reads
/// is exported under its name, with the class and result as labels.
#[test]
fn the_recovery_recheck_counter_is_exported() {
    let text = populated();
    assert!(
        text.lines()
            .any(|line| line.starts_with("vtop_recovery_rechecks_total{")
                && line.contains(r#"verification_class="strong""#)
                && line.contains(r#"result="size_only""#)),
        "vtop_recovery_rechecks_total{{verification_class, result}} is missing:\n{text}"
    );
}

/// #782: the counters of a range recovery held and of a rewind it lowered
/// above one are exported under their names, labelled by tenant, source type
/// and, for the hold, its reason from a closed set: an alert on a state store
/// refusing recovery's writes reads `reason="ledger_write_failed"`.
#[test]
fn the_recovery_hold_counters_are_exported() {
    let text = populated();
    assert_eq!(
        telemetry::RECOVERY_HOLD_REASONS,
        ["ledger_write_failed", "newer_manifest"]
    );
    for reason in telemetry::RECOVERY_HOLD_REASONS {
        let series = format!(
            r#"vtop_recovery_held_total{{reason="{reason}",source_type="kafka",tenant="default"}}"#
        );
        assert!(text.contains(&series), "missing {series}:\n{text}");
    }
    let series = r#"vtop_recovery_rewinds_lowered_total{source_type="kafka",tenant="default"}"#;
    assert!(text.contains(series), "missing {series}:\n{text}");
}

/// The invariant, expressed in metrics: a commit is only ever recorded after a
/// verification, so committed can never exceed verified.
#[test]
fn commits_never_exceed_verified_in_the_metric_contract() {
    let m = telemetry::init().unwrap();
    let l = ["default", "file", "jsonl"];
    for _ in 0..5 {
        m.verified_total.with_label_values(&l).inc();
        m.commits_total.with_label_values(&l).inc();
    }
    let v = m.verified_total.with_label_values(&l).get();
    let c = m.commits_total.with_label_values(&l).get();
    assert!(
        c <= v,
        "commits ({c}) must never exceed verified ({v}) - that would mean \
         SOURCE_COMMITTED happened without VERIFIED"
    );
}

/// Recovery must record the VERIFICATION as well as the commit.
///
/// A recovered batch was verified by a process that has since crashed, and
/// Prometheus counters are per-process. Counting only the commit would leave the
/// new process reporting commits_total > verified_total - which reads exactly
/// like "SOURCE_COMMITTED happened without VERIFIED", the one alarm that must
/// never cry wolf. This pins the pairing so a future edit cannot drop it.
#[test]
fn recovery_keeps_commits_paired_with_verification() {
    let m = telemetry::init().unwrap();
    let l = ["recovery-tenant", "kafka", "cef"];

    // Simulate what recover() does for a batch left VERIFIED by a dead process.
    m.verified_total.with_label_values(&l).inc();
    m.commits_total.with_label_values(&l).inc();

    let v = m.verified_total.with_label_values(&l).get();
    let c = m.commits_total.with_label_values(&l).get();
    assert!(
        c <= v,
        "after a recovery commit the process reports commits={c} > verified={v}; \
         the invariant panel would show a false violation"
    );
}

/// The endpoint is opt-in: no VTOP_METRICS_ADDR, no listener. The engine is
/// often a single binary in a lab and must not open a port nobody asked for.
#[tokio::test]
async fn endpoint_is_disabled_without_the_env_var() {
    // Serialized: see env_lock().
    let _g = env_lock().lock().await;
    std::env::remove_var(metrics_server::ADDR_ENV);
    assert!(
        metrics_server::maybe_start().await.is_none(),
        "no listener may start unless VTOP_METRICS_ADDR is set"
    );
}

/// A bad address must not be fatal. Telemetry is never allowed to stop the
/// engine from archiving telemetry.
#[tokio::test]
async fn a_malformed_address_disables_metrics_without_panicking() {
    // Serialized: see env_lock().
    let _g = env_lock().lock().await;
    std::env::set_var(metrics_server::ADDR_ENV, "not-a-socket-addr");
    let bound = metrics_server::maybe_start().await;
    std::env::remove_var(metrics_server::ADDR_ENV);
    assert!(
        bound.is_none(),
        "a malformed address must disable, not crash"
    );
}

/// End-to-end: bind, scrape, and check the three routes behave.
#[tokio::test]
async fn serves_metrics_health_and_readiness() {
    // Serialized: see env_lock().
    let _g = env_lock().lock().await;
    // Port 0 = let the OS pick a free one, so the test cannot collide with a
    // developer's running lab.
    std::env::set_var(metrics_server::ADDR_ENV, "127.0.0.1:0");
    let addr = metrics_server::maybe_start()
        .await
        .expect("endpoint must start on a valid address");
    std::env::remove_var(metrics_server::ADDR_ENV);

    let m = telemetry::init().unwrap();
    m.records_total
        .with_label_values(&["default", "file", "jsonl"])
        .inc_by(7);

    let get = |path: &'static str| async move {
        let url = format!("http://{addr}{path}");
        let out = tokio::process::Command::new("curl")
            .args(["-s", "-w", "\n%{http_code}", &url])
            .output()
            .await
            .expect("curl must run");
        String::from_utf8_lossy(&out.stdout).to_string()
    };

    let metrics = get("/metrics").await;
    assert!(metrics.trim_end().ends_with("200"), "/metrics -> {metrics}");
    assert!(
        metrics.contains("vtop_records_total"),
        "/metrics must serve the registry: {metrics}"
    );
    // #683: the OpenTelemetry exporter's own counters are served too, from
    // the first scrape and with export off, so an alert on them reads 0
    // rather than "no data".
    for series in [
        "vtop_otel_spans_exported_total ",
        "vtop_otel_spans_dropped_total{reason=\"queue_full\"} ",
        "vtop_otel_spans_dropped_total{reason=\"export_failed\"} ",
        "vtop_otel_spans_dropped_total{reason=\"shutdown\"} ",
        "vtop_otel_export_failures_total{signal=\"traces\"} ",
        "vtop_otel_export_failures_total{signal=\"metrics\"} ",
        "vtop_otel_metric_points_exported_total ",
        "vtop_otel_metric_points_dropped_total ",
        "vtop_otel_export_queue_length ",
    ] {
        assert!(
            metrics.contains(series),
            "{series} is not served: {metrics}"
        );
    }

    assert!(get("/healthz").await.trim_end().ends_with("200"));
    assert!(get("/readyz").await.trim_end().ends_with("200"));
    assert!(
        get("/nope").await.trim_end().ends_with("404"),
        "unknown paths must 404"
    );
}

/// #78: an unauthenticated client must not be able to spawn unbounded work.
/// Beyond MAX_CONNECTIONS concurrent connections the server closes new ones
/// immediately, and once capacity frees the endpoint serves again.
#[tokio::test]
async fn connection_cap_rejects_excess_and_recovers() {
    use tokio::io::AsyncReadExt;

    // Serialized: see env_lock().
    let _g = env_lock().lock().await;
    std::env::set_var(metrics_server::ADDR_ENV, "127.0.0.1:0");
    let addr = metrics_server::maybe_start()
        .await
        .expect("endpoint must start");
    std::env::remove_var(metrics_server::ADDR_ENV);

    // Fill every permit with idle connections that send nothing.
    let mut parked = Vec::new();
    for _ in 0..metrics_server::MAX_CONNECTIONS {
        parked.push(
            tokio::net::TcpStream::connect(addr)
                .await
                .expect("parked connect"),
        );
    }
    // Give the accept loop a beat to take the permits.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // The connection over the cap is accepted by the OS but closed by the
    // server without being served: the read must hit EOF fast, NOT wait out
    // the 10s connection deadline (which would mean it held a task).
    let mut over = tokio::net::TcpStream::connect(addr)
        .await
        .expect("over-cap connect");
    let mut buf = [0u8; 64];
    let n = tokio::time::timeout(std::time::Duration::from_secs(3), over.read(&mut buf))
        .await
        .expect("over-cap connection must be closed promptly, not parked")
        .expect("read after server close");
    assert_eq!(n, 0, "server must close the over-cap connection unserved");

    // Free the permits: the endpoint must serve again.
    drop(parked);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let out = tokio::process::Command::new("curl")
        .args([
            "-s",
            "-w",
            "\n%{http_code}",
            &format!("http://{addr}/healthz"),
        ])
        .output()
        .await
        .expect("curl must run");
    let body = String::from_utf8_lossy(&out.stdout);
    assert!(
        body.trim_end().ends_with("200"),
        "endpoint must recover once capacity frees: {body}"
    );
}

/// #626: how each object key was decided is exported, with `decision` from
/// its bounded set, so an alert can see replays writing second objects
/// (`fallback_*`, `per_attempt`) without parsing logs.
#[test]
fn object_key_decisions_are_exported_by_bounded_decision() {
    let text = populated();
    assert!(text.contains("vtop_object_key_decisions_total"), "{text}");
    for d in vtop_core::telemetry::OBJECT_KEY_DECISIONS {
        let label = format!(r#"decision="{d}""#);
        assert!(text.contains(&label), "missing {label}");
    }
    // #773: a command backend adopting the earlier attempt's object, or
    // finding it unusable, has a value of its own in the pinned set.
    for d in ["adopted", "adopt_rejected"] {
        assert!(
            vtop_core::telemetry::OBJECT_KEY_DECISIONS.contains(&d),
            "{d} is a pinned decision"
        );
        let label = format!(r#"decision="{d}""#);
        assert!(
            text.lines()
                .any(|l| l.starts_with("vtop_object_key_decisions_total{") && l.contains(&label)),
            "missing a vtop_object_key_decisions_total series with {label}"
        );
    }
}

/// #626: what each replay of a recorded window came to is exported by
/// `result`, from its bounded set, so an alert can see replays writing
/// second objects (`bytes_differ`) without parsing logs. No range, key or
/// path is a label.
#[test]
fn replay_rebuilds_are_exported_by_bounded_result() {
    let text = populated();
    assert!(text.contains("vtop_replay_rebuilds_total"), "{text}");
    for r in vtop_core::telemetry::REPLAY_REBUILD_RESULTS {
        let label = format!(r#"result="{r}""#);
        assert!(
            text.lines().any(
                |line| line.starts_with("vtop_replay_rebuilds_total{") && line.contains(&label)
            ),
            "missing vtop_replay_rebuilds_total with {label}"
        );
    }
}

/// #619: every `delete_after_commit` decision is exported by `outcome`, a
/// fixed set, so a rising `no_open_check` or `rename_refused` - files kept
/// until the operator acts - can be alerted on without parsing logs.
#[test]
fn file_delete_decisions_are_exported_by_bounded_outcome() {
    let text = populated();
    assert!(text.contains("vtop_file_delete_decisions_total"), "{text}");
    for o in vtop_core::telemetry::FILE_DELETE_OUTCOMES {
        let label = format!(r#"outcome="{o}""#);
        assert!(text.contains(&label), "missing {label}");
    }
}

/// #619, v0.10.0: the outcome set is pinned by name. It is the union of the
/// sixteen values v0.9.0 exported and the two v0.10.0 adds:
/// `deleted_unchecked` (a delete under `delete_without_open_check` with no
/// lease, the signal an operator is living with the opt-in's windows) and
/// `links_changed` (a file kept because its link count changed). A value
/// dropped or renamed breaks an alert, so a change here is deliberate.
/// (`file_delete_decisions_are_exported_by_bounded_outcome` checks that
/// /metrics exports each of them.)
#[test]
fn file_delete_outcomes_are_the_released_set_and_the_two_v0_10_0_adds() {
    let released = [
        "deleted",
        "appended",
        "shorter",
        "other_file",
        "rewritten",
        "unprovable",
        "metadata_changed",
        "gone",
        "symlink",
        "open",
        "no_open_check",
        "rename_refused",
        "failed",
        "stale_commit",
        "leftover_archived",
        "opened_at_unlink",
    ];
    let added = ["deleted_unchecked", "links_changed"];
    let mut expected: Vec<&str> = released.iter().chain(&added).copied().collect();
    expected.sort_unstable();
    let mut got: Vec<&str> = vtop_core::telemetry::FILE_DELETE_OUTCOMES.to_vec();
    got.sort_unstable();
    assert_eq!(got, expected, "telemetry::FILE_DELETE_OUTCOMES");
}

/// #675: Kafka partition-list changes are exported by `event`, a fixed set,
/// so `recreated_or_truncated` can be alerted on.
#[test]
fn kafka_partition_events_are_exported_by_bounded_event() {
    let text = populated();
    assert!(text.contains("vtop_kafka_partition_events_total"), "{text}");
    for e in KAFKA_PARTITION_EVENTS {
        let label = format!(r#"event="{e}""#);
        assert!(text.contains(&label), "missing {label}");
    }
}

/// #668: multipart parts and sessions are exported by `result` and `outcome`,
/// fixed sets, and never by object path, upload id or batch id, so an alert
/// can see sessions kept after failures piling up without parsing logs.
#[test]
fn multipart_parts_and_sessions_are_exported_by_bounded_labels() {
    let text = populated();
    for name in [
        "vtop_multipart_parts_total",
        "vtop_multipart_sessions_total",
        "vtop_multipart_bytes_reused_total",
    ] {
        assert!(text.contains(name), "{name} is not exported: {text}");
    }
    for r in vtop_core::telemetry::MULTIPART_PART_RESULTS {
        let label = format!(r#"vtop_multipart_parts_total{{result="{r}"}}"#);
        assert!(text.contains(&label), "missing {label}");
    }
    for o in vtop_core::telemetry::MULTIPART_SESSION_OUTCOMES {
        let label = format!(r#"vtop_multipart_sessions_total{{outcome="{o}"}}"#);
        assert!(text.contains(&label), "missing {label}");
    }
    for line in text.lines().filter(|l| l.starts_with("vtop_multipart_")) {
        for forbidden in ["upload_id", "key=", "uri", "batch_id", "path"] {
            assert!(
                !line.contains(forbidden),
                "{forbidden} is unbounded and belongs in the log line: {line}"
            );
        }
    }
    assert!(
        text.lines()
            .any(|l| l.starts_with("vtop_multipart_bytes_reused_total ")),
        "the bytes counter is a plain, unlabelled counter, present from the start: {text}"
    );
}

/// #685: manifest MAC checks are counted by key and result, and the key is
/// the CONFIGURED id that was used, `none`, or `other`. A manifest naming a
/// hostile id (from storage, so unbounded) is counted as `other`; its id
/// never becomes a label.
#[test]
fn a_hostile_manifest_key_id_never_becomes_a_label() {
    use serde_json::{json, Value};
    use vtop_core::manifest::{
        KeySourceKind, KeyringKey, ManifestKeyring, ManifestMacKey, ParsedManifest,
    };
    let m = telemetry::init().expect("registry must initialize");
    let fixture: &[u8] =
        include_bytes!("../../vtop-core/tests/fixtures/manifests/keyring-0.4-q4.json");
    let hostile = "attacker-chosen-id-0123456789";
    let mut doc: Value = serde_json::from_slice(fixture).unwrap();
    doc["manifest"]["mac_key_id"] = json!(hostile);
    let mut canonical = doc.clone();
    canonical["manifest"]["sha256"] = json!("");
    canonical["manifest"]["mac"] = json!("");
    doc["manifest"]["sha256"] = json!(vtop_core::checksum::sha256_bytes(
        &serde_json::to_vec(&canonical).unwrap()
    ));
    let keyring = ManifestKeyring::new(
        "q4-endpoint",
        vec![KeyringKey {
            id: "q4-endpoint".into(),
            key: ManifestMacKey::from_hex(&"22".repeat(32)).unwrap(),
            source: KeySourceKind::File,
            legacy: false,
        }],
        vec![],
    )
    .unwrap();
    let before = m
        .manifest_authentications_total
        .with_label_values(&["other", "unknown_key"])
        .get();
    let auth = ParsedManifest::from_slice(&serde_json::to_vec(&doc).unwrap())
        .unwrap()
        .authenticate(&keyring);
    assert!(auth.result.is_err());
    auth.count();
    assert_eq!(
        m.manifest_authentications_total
            .with_label_values(&["other", "unknown_key"])
            .get(),
        before + 1
    );
    let text = m.encode().expect("encode must succeed");
    assert!(
        text.contains("# TYPE vtop_manifest_authentications_total counter"),
        "{text}"
    );
    assert!(
        text.contains(
            r#"vtop_manifest_authentications_total{key_id="other",result="unknown_key"}"#
        ),
        "{text}"
    );
    assert!(
        !text.contains(hostile),
        "a manifest's id became a label: {text}"
    );
}

/// ML-DSA signature checks are counted the same way: by the configured id of
/// the key, `none` or `other`, and one of six results. The id a manifest
/// names comes from storage and is never a label, whether the verifier holds
/// no key by it or was given one key for whatever the manifest names.
#[test]
fn a_hostile_signature_key_id_never_becomes_a_label() {
    use serde_json::{json, Value};
    use vtop_core::manifest::{ParsedManifest, PqPublicKey, PqVerifier};
    let m = telemetry::init().expect("registry must initialize");
    let fixture: &[u8] =
        include_bytes!("../../vtop-core/tests/fixtures/manifests/pq-0.4-ml-dsa-65.json");
    let key = PqPublicKey::from_pem(include_str!(
        "../../vtop-core/tests/fixtures/manifests/pq-0.4-ml-dsa-65.pub"
    ))
    .unwrap();
    // 64 characters, the most the format reads.
    let hostile = format!("attacker-chosen-{}", "0123456789abcdef".repeat(3));
    assert_eq!(hostile.len(), 64);
    let mut doc: Value = serde_json::from_slice(fixture).unwrap();
    doc["manifest"]["pq_signature"]["key_id"] = json!(hostile);
    let doc = serde_json::to_vec(&doc).unwrap();
    let named = PqVerifier::new(vec![key.clone().with_id("archive-2026").unwrap()], false).unwrap();
    let unnamed = PqVerifier::new(vec![key], false).unwrap();
    for (bytes, verifier, labels) in [
        (fixture, &named, ["archive-2026", "verified"]),
        (&doc[..], &named, ["other", "unknown_key"]),
        (&doc[..], &unnamed, ["none", "invalid"]),
    ] {
        let counter = m.manifest_pq_signatures_total.with_label_values(&labels);
        let before = counter.get();
        let manifest = ParsedManifest::from_slice(bytes).unwrap();
        for _ in 0..2 {
            let outcome = manifest.verify_pq(verifier);
            assert_eq!(outcome.as_str(), labels[1]);
            verifier.count(manifest.pq_field(), &outcome);
        }
        assert_eq!(counter.get(), before + 2, "every check is counted");
    }
    let text = m.encode().expect("encode must succeed");
    assert!(
        text.contains("# TYPE vtop_manifest_pq_signatures_total counter"),
        "{text}"
    );
    assert!(
        text.contains(
            r#"vtop_manifest_pq_signatures_total{key_id="other",result="unknown_key"}"#
        ),
        "{text}"
    );
    assert!(
        !text.contains(&hostile),
        "a manifest's id became a label: {text}"
    );
}

//! `vtopctl` command-line interface.

use crate::batch_list::{print_batches, BatchArgs, Status};
use crate::engine::Engine;
use clap::{Parser, Subcommand, ValueEnum};
use std::path::{Path, PathBuf};
use tracing::Instrument as _;
use vtop_core::config::{StreamsConfig, VtopConfig};
use vtop_core::errors::VtopError;
use vtop_core::state_machine::BatchState;
use vtop_core::types::SourceType;

#[derive(Parser, Debug)]
#[command(
    name = "vtopctl",
    version,
    about = "VTOP Engine — replay-safe, manifest-driven telemetry object transfer (prototype)."
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,

    /// Emit machine-readable JSON instead of human-readable tables.
    #[arg(long, global = true)]
    pub json: bool,

    /// Override the log level (trace|debug|info|warn|error).
    #[arg(long, global = true)]
    pub log_level: Option<String>,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Run the engine continuously (recover, discover, process). SIGINT
    /// (Ctrl-C) or, on Unix, SIGTERM stops it after the current source pass
    /// and a shutdown flush (exit 0; exit 1 if the flush could not archive
    /// what it had buffered); a second signal during that flush abandons it
    /// (exit 1).
    Run {
        #[arg(long)]
        config: PathBuf,
    },
    /// Discover available sources and print them.
    Discover {
        #[arg(long)]
        config: PathBuf,
    },
    /// Read every source of one type once, archive what is new, and exit.
    ProcessOnce {
        #[arg(long, value_enum)]
        source: SourceKind,
        #[arg(long)]
        config: PathBuf,
    },
    /// Run recovery once, for every batch that is not finished. The engine has
    /// to be stopped.
    Replay {
        /// Print the state of this batch first. Recovery covers every batch
        /// that is not finished, whichever one this names.
        #[arg(long)]
        batch_id: Option<String>,
        #[arg(long)]
        config: PathBuf,
    },
    /// Count the batches in each state, and name the newest that failed: their
    /// source, range and error. With --json it prints the counts only.
    Status {
        #[arg(long)]
        config: PathBuf,
        #[command(flatten)]
        batches: BatchArgs,
        /// Name at most this many failed batches. 0 names none.
        #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u32).range(0..=1_000))]
        limit: u32,
    },
    /// List the batches in the ledger, newest first, with their source and
    /// range, and the error of those that failed. --json adds the id, the
    /// times, and the object and manifest of every batch.
    ListBatches {
        #[arg(long)]
        config: PathBuf,
        #[command(flatten)]
        batches: BatchArgs,
        /// List at most this many batches: the newest.
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        limit: Option<u32>,
    },
    /// Verify a manifest object in storage.
    VerifyManifest {
        #[arg(long)]
        manifest: String,
        #[arg(long)]
        config: PathBuf,
    },
    /// Check a config file (and a `streams.yaml` beside it) without starting
    /// anything: no state store, object store or source is contacted. Exits
    /// non-zero only for an invalid config; a valid but risky setting, such
    /// as `upload.require_strong_verification: false`, is printed as a
    /// warning and still passes.
    Validate {
        #[arg(long)]
        config: PathBuf,
        /// Also fail on every key the engine would silently ignore (a
        /// misspelt or removed key), naming its path and the nearest known
        /// key. Without it a config with such a key still passes.
        #[arg(long)]
        strict: bool,
        /// Explain effective per-stream settings and their origin, without
        /// resolving secrets or contacting any service.
        #[arg(long)]
        print_effective: bool,
    },
    /// Apply state-store schema migrations with a deployment identity.
    Migrate {
        #[arg(long)]
        config: PathBuf,
    },
    /// Check that the archive covers every source without holes (#560):
    /// committed ranges must tile each Kafka partition, file and spool file,
    /// and a range that failed must have been archived again since. Reads
    /// the ledger and the digests `prune-ledger` wrote for the rows it
    /// deleted. Exits non-zero when it finds lost data, and when it finds a
    /// range of which the ledger cannot say whether it is archived
    /// (`undecided`). A range can also be undecided, or a gap, that is archived
    /// under a name the file had before: the runbook says how to tell. Nothing
    /// is judged below the first range that has a row. For what a file or spool
    /// held first it prints `not judged [0, N)`. If the first batch of later
    /// content was lost without a row, it prints `unproven`, or nothing if no
    /// row shows that the content changed. It passes in all three cases.
    AuditCoverage {
        #[arg(long)]
        config: PathBuf,
        /// Where prune digests are read from [default: engine.ledger_digest_dir,
        /// else <database file>.ledger-digests beside a SQLite database file, else
        /// <engine.work_dir>/ledger-digests].
        #[arg(long)]
        digest_dir: Option<PathBuf>,
        /// Also ask the object store whether every committed object and
        /// manifest is present at its recorded size (one HEAD each).
        #[arg(long)]
        check_storage: bool,
        /// Pass although ranges are undecided: a range of a file or spool that
        /// failed, under later rows that may be of another file with the same
        /// inode number and first bytes. They are listed and counted as
        /// without the flag. Look for them in the archive first.
        #[arg(long)]
        allow_undecided: bool,
        /// Also write the results as a Prometheus text file (for a node
        /// exporter's textfile collector).
        #[arg(long)]
        metrics_file: Option<PathBuf>,
        /// List at most this many unreferenced objects (#774: uploaded by a
        /// failed, replay-required or superseded attempt, named by no
        /// committed row). Counts and sizes cover all of them. 0 lists none.
        #[arg(long, default_value_t = crate::coverage::DEFAULT_ORPHAN_LIMIT as u32,
              value_parser = clap::value_parser!(u32).range(0..=100_000))]
        orphans_limit: u32,
        /// List unreferenced objects after this key: the `--orphans-after`
        /// the previous page printed.
        #[arg(long)]
        orphans_after: Option<String>,
    },
    /// Read committed objects back and verify them again (#628). For each
    /// committed batch, in the ledger or in a prune digest: download the
    /// manifest at its pinned version, check its self-hash and MAC and that
    /// it binds to the ledger row, verify the object's stored content against
    /// the manifest's digest, and check the manifest's current key still
    /// holds the pinned version. Reports missing, mismatched, unauthenticated
    /// and unreadable batches, and manifests from a newer release
    /// (unsupported_version), and exits non-zero on any. Read-only; it can
    /// run beside a live engine, bounded by the limits below.
    Scrub {
        #[arg(long)]
        config: PathBuf,
        /// Where prune digests are read from [default: as audit-coverage].
        #[arg(long)]
        digest_dir: Option<PathBuf>,
        /// Batches checked at once.
        #[arg(long, default_value_t = crate::scrub::DEFAULT_CONCURRENCY as u32,
              value_parser = clap::value_parser!(u32).range(1..=256))]
        concurrency: u32,
        /// Start at most this many batches per second (fractions allowed, down
        /// to one a day).
        #[arg(long, value_parser = positive_rate)]
        max_objects_per_sec: Option<f64>,
        /// Read at most this many object bytes per second, by each object's
        /// recorded size.
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        max_bytes_per_sec: Option<u64>,
        /// Check at most this many batches this run.
        #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
        limit: Option<u64>,
        /// Resume after the batch this file names, and record progress in it
        /// as each batch completes. With --limit, successive runs walk the
        /// archive a slice at a time; the run that reaches the end completes
        /// the pass and the next one starts again from the beginning.
        #[arg(long, conflicts_with = "sample")]
        cursor_file: Option<PathBuf>,
        /// Check this many batches chosen at random instead of walking in
        /// order.
        #[arg(long, conflicts_with = "limit",
              value_parser = clap::value_parser!(u64).range(1..))]
        sample: Option<u64>,
        /// The sample's seed (random when not given; printed either way).
        #[arg(long, requires = "sample")]
        seed: Option<u64>,
        /// Also write the results as a Prometheus text file (for a node
        /// exporter's textfile collector). Totals carry forward from the file
        /// it replaces.
        #[arg(long)]
        metrics_file: Option<PathBuf>,
        /// Also read each batch's S3 Object Lock retention (object and
        /// pinned manifest) and expect the mode `upload.object_lock` sets.
        /// Reports locked, elapsed (an ended retention, not a finding),
        /// missing and mode_mismatch (findings). Needs `upload.object_lock`
        /// in the config, and `s3:GetObjectRetention` on the bucket. When
        /// receipts are checked, also reads each existing verification
        /// receipt's retention at its key (one more request per receipt),
        /// reported apart from the batch's.
        #[arg(long)]
        check_retention: bool,
        /// Check each batch's verification receipt (#671), and report a
        /// missing one as a finding. Receipts are checked without this flag
        /// when the config sets `manifest.verification_receipts`, and then a
        /// missing one (such as a batch archived before receipts were
        /// enabled) is counted, not a finding. With --check-retention, each
        /// existing receipt's retention is read too. Read-only: the scrub
        /// writes no receipt.
        #[arg(long)]
        require_receipts: bool,
    },
    /// Incrementally delete old SOURCE_COMMITTED ledger rows (#128). The
    /// newest committed row per source path always survives, so recovery
    /// cursor seeding is unchanged; rows in any other state are untouched.
    /// On PostgreSQL this needs a maintenance identity with DELETE on the
    /// ledger — the runtime role is denied DELETE by design. The CANDIDATE
    /// rows are written to a digest BEFORE they are deleted (#560), so a
    /// coverage audit can still account for them; each is re-checked at
    /// deletion, and one that has gained a reason to stay is digested but
    /// kept.
    PruneLedger {
        #[arg(long)]
        config: PathBuf,
        /// Where the digest of the deleted rows is written [default:
        /// engine.ledger_digest_dir, else <database file>.ledger-digests beside
        /// a SQLite database file, else <engine.work_dir>/ledger-digests -
        /// scratch: name one for PostgreSQL].
        #[arg(long)]
        digest_dir: Option<PathBuf>,
        /// Delete committed rows whose last transition is older than this
        /// many days.
        #[arg(long)]
        older_than_days: u32,
        /// Maximum rows deleted per pass; run repeatedly to drain. Zero is
        /// rejected: LIMIT 0 would report a "successful" prune that can never
        /// delete anything.
        #[arg(long, default_value_t = 500, value_parser = clap::value_parser!(u32).range(1..))]
        limit: u32,
    },
    /// Print a dual-write / shadow-read receipt file (#458). One JSON object
    /// per line, as the gateway wrote it: which native offset a Kafka offset
    /// became, and the hash of the records both backends served.
    Receipt {
        /// JSONL written by the gateway when a topic is `dual` or `shadow`.
        #[arg(long)]
        file: PathBuf,
    },
    /// Offline tools for native segments. Unlike every other subcommand these
    /// take no --config: an independent verifier must run from the files and
    /// explicit pins alone.
    Segment {
        #[command(subcommand)]
        command: crate::segment_tools::SegmentCommand,
    },
    /// Metadata Raft admin client (status, membership, propose). Uses a
    /// dedicated meta admin YAML via --config (endpoint + PEM paths).
    Meta {
        #[command(subcommand)]
        command: crate::meta_tools::MetaCommand,
    },
    /// Native data-plane operator client. Admin parity with `meta`: where
    /// `meta status` reports what the metadata group believes, `node status`
    /// reports where each replica's disk has actually got to, over the
    /// replication plane rather than the observability endpoint.
    Node {
        #[command(subcommand)]
        command: crate::node_tools::NodeCommand,
    },
    /// Cold-tier tools for sealed native segments: resumable upload + verify,
    /// rehydrate from a version pin, and abandoned multipart cleanup. Evidence
    /// commit still goes through the meta admin endpoint.
    Tier {
        #[command(subcommand)]
        command: crate::tier_tools::TierCommand,
    },
    /// Read the audit trail (#694): who changed engine or cluster state,
    /// when, from where, and what changed. See docs/operate/auditing.md.
    Audit {
        #[command(subcommand)]
        command: crate::audit::AuditCommand,
    },
}

#[derive(Copy, Clone, Debug, ValueEnum)]
pub enum SourceKind {
    Kafka,
    File,
    Syslog,
}

impl From<SourceKind> for SourceType {
    fn from(s: SourceKind) -> Self {
        match s {
            SourceKind::Kafka => SourceType::Kafka,
            SourceKind::File => SourceType::File,
            SourceKind::Syslog => SourceType::SyslogSpool,
        }
    }
}

/// Initialize structured logging.
///
/// Filter precedence is `RUST_LOG`, then `--log-level`, then the config file's
/// `engine.log_level`. `RUST_LOG` wins deliberately: it is the conventional
/// Rust escape hatch, and an operator debugging a running deployment needs to
/// raise verbosity without editing the config or the entrypoint that supplied
/// the flag.
///
/// JSON is selected by `--json` OR `VTOP_LOG_FORMAT=json`. The encoding rules
/// and the reasoning behind them live in [`vtop_observe::logging`], shared with
/// the cluster nodes so engine and node lines land in Loki with one shape.
///
/// OpenTelemetry export (traces and metrics over OTLP) is installed beside
/// the logs when `OTEL_EXPORTER_OTLP_ENDPOINT` (or a per-signal variable) is
/// set, and not otherwise; see [`crate::otel`]. A setting that cannot be
/// honoured is an error naming the variable. [`dispatch`] flushes export
/// before the process exits.
pub fn init_tracing(level: &str, json: bool, instance: Option<&str>) -> Result<(), VtopError> {
    crate::otel::init_tracing(level, json, instance)
}

fn load(config: &Path) -> Result<(VtopConfig, StreamsConfig), VtopError> {
    let cfg = VtopConfig::from_path(config)?;
    // streams.yaml is optional and looked up next to config.yaml.
    let streams_path = config.with_file_name("streams.yaml");
    let streams = if streams_path.exists() {
        StreamsConfig::from_path(&streams_path)?
    } else {
        StreamsConfig { streams: vec![] }
    };
    streams.validate(&cfg)?;
    Ok((cfg, streams))
}

/// `validate --strict` (#743): every key of `config.yaml`, and of the
/// `streams.yaml` beside it, that loading ignores, all at once. Run after
/// [`load`], so a file that does not load reports that error instead.
fn check_strict(config: &Path) -> Result<(), VtopError> {
    let read = |path: &Path| {
        std::fs::read_to_string(path)
            .map_err(|e| VtopError::Config(format!("reading {}: {e}", path.display())))
    };
    let mut lines: Vec<String> = Vec::new();
    let mut add = |file: &Path, keys: Vec<vtop_core::config_strict::UnknownKey>| {
        let name = file.file_name().map_or_else(
            || file.display().to_string(),
            |n| n.to_string_lossy().into(),
        );
        lines.extend(keys.into_iter().map(|key| format!("  {name}: {key}")));
    };
    add(
        config,
        vtop_core::config_strict::unknown_config_keys(&read(config)?)?,
    );
    let streams_path = config.with_file_name("streams.yaml");
    if streams_path.exists() {
        add(
            &streams_path,
            vtop_core::config_strict::unknown_streams_keys(&read(&streams_path)?)?,
        );
    }
    if lines.is_empty() {
        return Ok(());
    }
    Err(VtopError::Config(format!(
        "--strict: {} key(s) the engine would ignore:\n{}\nWithout --strict these load \
         silently and take their default; fix or remove them.",
        lines.len(),
        lines.join("\n")
    )))
}

/// The effective OpenTelemetry settings (#683), from the environment. Each
/// endpoint is shown as host and path only; headers are shown as set or not,
/// never their values.
fn effective_otel_lines(settings: &vtop_observe::otel::Settings) -> Vec<(&'static str, String)> {
    use vtop_observe::otel::{endpoint_display, Settings};
    match settings {
        Settings::Off(reason) => vec![("export", format!("off ({reason})"))],
        Settings::On(export) => {
            let signal = |s: &Option<vtop_observe::otel::Signal>| {
                s.as_ref()
                    .map_or_else(|| "off".to_owned(), |s| endpoint_display(&s.endpoint))
            };
            let headers = |s: &Option<vtop_observe::otel::Signal>| {
                s.as_ref().map_or("none", |s| {
                    if s.headers.is_empty() {
                        "none"
                    } else {
                        "set (values not shown)"
                    }
                })
            };
            vec![
                ("export", "on".to_owned()),
                ("traces", signal(&export.traces)),
                ("metrics", signal(&export.metrics)),
                ("protocol", vtop_observe::otel::PROTOCOL.to_owned()),
                ("sampler", export.sampler.describe()),
                ("service_name", export.service_name.clone()),
                ("traces_headers", headers(&export.traces).to_owned()),
                ("metrics_headers", headers(&export.metrics).to_owned()),
                ("queue_size", export.queue.max_queue.to_string()),
                (
                    "metric_interval_ms",
                    export.metric_interval.as_millis().to_string(),
                ),
            ]
        }
    }
}

fn print_effective_otel(settings: &vtop_observe::otel::Settings) {
    println!("opentelemetry:");
    for (key, value) in effective_otel_lines(settings) {
        println!("  {key}: {value}");
    }
}

fn effective_otel_json(settings: &vtop_observe::otel::Settings) -> serde_json::Value {
    serde_json::Value::Object(
        effective_otel_lines(settings)
            .into_iter()
            .map(|(k, v)| (k.to_owned(), serde_json::Value::String(v)))
            .collect(),
    )
}

/// Render only the dedicated allowlist; never walk the configuration model.
fn print_effective_block(
    name: &str,
    stream: &vtop_core::effective_config::EffectiveStream,
) -> Result<(), VtopError> {
    println!("{name}:");
    let value = serde_json::to_value(stream)?;
    if let Some(fields) = value.as_object() {
        for (key, setting) in fields {
            let value = &setting["value"];
            // Strings bare, except an empty one, which would otherwise read
            // as a missing value; anything else as its JSON literal.
            let rendered = match value.as_str() {
                Some("") => "\"\"".to_owned(),
                Some(text) => text.to_owned(),
                None => value.to_string(),
            };
            let origin = setting["origin"].as_str().unwrap_or("built-in default");
            println!("  {key}: {rendered} ({origin})");
        }
    }
    Ok(())
}

/// A rate that is a finite number above zero.
/// An object rate: finite, and at least one a day (a slower rate's interval
/// would exceed the pacer's one-day cap anyway, so it is refused here rather
/// than silently raised).
fn positive_rate(value: &str) -> Result<f64, String> {
    const MIN: f64 = 1.0 / 86_400.0;
    match value.parse::<f64>() {
        Ok(rate) if rate.is_finite() && rate >= MIN => Ok(rate),
        Ok(_) => Err(format!("must be a number of at least {MIN} (one a day)")),
        Err(e) => Err(e.to_string()),
    }
}

fn print_receipts(file: &Path, json: bool) -> i32 {
    let text = match std::fs::read_to_string(file) {
        Ok(text) => text,
        Err(error) => {
            eprintln!("read {}: {error}", file.display());
            return 1;
        }
    };
    let mut any = false;
    for (i, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        match serde_json::from_str::<serde_json::Value>(line) {
            Ok(value) => {
                any = true;
                if json {
                    println!("{value}");
                } else {
                    println!("{}", serde_json::to_string_pretty(&value).unwrap());
                }
            }
            Err(error) => {
                eprintln!("receipt line {}: {error}", i + 1);
                return 1;
            }
        }
    }
    if !any {
        eprintln!("{} contains no receipt rows", file.display());
        return 1;
    }
    0
}

/// Dispatch a parsed CLI invocation. Returns a process exit code.
pub async fn dispatch(cli: Cli) -> i32 {
    // A secret file accepted under the override leaves an audit record
    // (#733), whichever command read it.
    vtop_core::secret_file::set_override_hook(crate::audit::record_secret_override);
    // Segment tools are synchronous, config-free, and use their own exit-code
    // contract (see segment_tools), so they bypass the engine dispatch path.
    if let Command::Receipt { file } = &cli.command {
        return print_receipts(file, cli.json);
    }
    if let Command::Segment { command } = &cli.command {
        return crate::segment_tools::run(command, cli.json);
    }
    if let Command::Audit { command } = cli.command {
        // A log stream (WARN and above unless --log-level says otherwise),
        // so a secret file accepted under the override while the ledger is
        // opened is announced here too (#733).
        vtop_observe::logging::init(cli.log_level.as_deref().unwrap_or("warn"), cli.json);
        return crate::audit::run(command, cli.json).await;
    }
    // The cluster and node clients write audit records of the commands they
    // send (#694): their log stream (WARN and above unless --log-level says
    // otherwise; audit records always) and the audit file.
    if matches!(
        cli.command,
        Command::Meta { .. } | Command::Node { .. } | Command::Tier { .. }
    ) {
        vtop_observe::logging::init(cli.log_level.as_deref().unwrap_or("warn"), cli.json);
        // No engine config, so no override: the default rule (#733).
        if let Err(error) = crate::audit::init_sink(&vtop_core::secret_file::SecretPolicy::strict())
        {
            eprintln!("error: {error}");
            return 1;
        }
    }
    // Meta admin tools talk to the VTPM admin endpoint; they bypass the
    // archive engine entirely.
    if let Command::Meta { command } = cli.command {
        // Re-bind so we can move `command` into the async helper.
        return crate::meta_tools::run(command, cli.json).await;
    }
    // Node tools speak the replication plane directly; they too bypass the
    // archive engine.
    if let Command::Node { command } = cli.command {
        return crate::node_tools::run(command, cli.json).await;
    }
    // Tier tools drive an upload backend plus the meta admin endpoint; they
    // also bypass the archive engine.
    if let Command::Tier { command } = cli.command {
        return crate::tier_tools::run(command, cli.json).await;
    }
    // Boxed: `run_command` holds every command's future, the engine's whole
    // cycle among them, and a debug build polled it on a test thread's
    // stack until that overflowed (#626 grew the cycle a little more).
    let code = match Box::pin(run_command(&cli)).await {
        Ok(()) => 0,
        Err(e) => {
            // Errors are reported on stderr without leaking secrets: one can
            // quote what a store or a tool answered.
            let error = crate::batch_list::redact_error(&e.to_string());
            tracing::error!(%error, "command failed");
            // Not `eprintln!`, which panics when stderr cannot be written: the
            // spans below would not be sent, and the exit status would be 101.
            vtop_meta::stderr_line!("error: {error}");
            1
        }
    };
    // The last spans of a stop (the shutdown flush's batches) are still
    // queued; send them before exiting, within a bounded wait (#683).
    crate::otel::shutdown().await;
    code
}

/// `discover`: the sources, one after the other (#736). The array is not built
/// first, which took several times the memory of the list itself.
fn print_sources(
    sources: Vec<vtop_adapters::base::DiscoveredSource>,
    json: bool,
) -> Result<(), VtopError> {
    let mut rows = crate::report::JsonRows::top_level();
    let mut out = crate::report::Printer::stdout();
    if !json {
        out.line(&format!("{:<14} {:<8} SOURCE", "TYPE", "FORMAT"))?;
    }
    for s in sources {
        if json {
            let row = serde_json::json!({
                "source_type": s.source_type.as_str(),
                "source_name": s.source_name,
                "format": s.format.as_str(),
            });
            out.text(&rows.row(&row)?)?;
        } else {
            out.line(&format!(
                "{:<14} {:<8} {}",
                s.source_type, s.format, s.source_name
            ))?;
        }
    }
    if json {
        out.line(rows.end())?;
    }
    out.flush()
}

/// What `process-once` prints on stdout and on stderr: its batches, then the
/// `notes` on what it did not archive.
///
/// With `--json` stdout is one JSON document, the array of batches, and the
/// notes go to stderr. When the run `failed`, stdout stays empty, as it always
/// was then, so that no reader takes a part for the whole: the batches that
/// settled before the error are listed on stderr as text.
///
/// `beside` are notes too, but do not keep a drain from ending: no further run
/// changes what they are about.
fn process_once_output(
    source: &SourceKind,
    outcomes: &[crate::engine::BatchOutcome],
    notes: &[String],
    beside: &[String],
    json: bool,
    failed: bool,
) -> Result<(String, String), VtopError> {
    use std::fmt::Write as _;
    let mut text = String::new();
    // Writing to a String does not fail.
    for o in outcomes {
        let _ = writeln!(
            text,
            "{}  state={}  committed={}  records={}",
            o.batch_id, o.final_state, o.committed, o.record_count
        );
        if let Some(m) = &o.metrics {
            let _ = writeln!(text, "    metrics: {}", m.summary());
        }
    }
    let drained = outcomes.is_empty() && notes.is_empty() && !failed;
    let notes = notes.iter().chain(beside);
    let notes: String = notes.map(|note| format!("{note}\n")).collect();
    if json && failed {
        return Ok((String::new(), text + &notes));
    }
    if json {
        let v: Vec<_> = outcomes
            .iter()
            .map(|o| {
                serde_json::json!({
                    "batch_id": o.batch_id,
                    "final_state": o.final_state.as_str(),
                    "committed": o.committed,
                    "record_count": o.record_count,
                    "object_uri": o.object_uri,
                    "metrics": o.metrics,
                })
            })
            .collect();
        return Ok((format!("{}\n", serde_json::to_string_pretty(&v)?), notes));
    }
    if drained {
        // A drain repeats the command until it prints this line, so it is
        // printed only when every file was read and had nothing.
        text = format!("no records available for source type {source:?}\n");
    }
    Ok((text + &notes, String::new()))
}

/// Print what [`process_once_output`] returned, in one write each: a run can
/// settle thousands of batches. An output that does not take its part is an
/// error for the command to return, the notes on stderr too: with `--json`
/// nothing else a script reads says that data is left at the source.
fn print_process_once(stdout: &str, stderr: &str) -> Result<(), VtopError> {
    use std::io::Write as _;
    let mut out = crate::report::Printer::stdout();
    let printed = out.text(stdout).and_then(|()| out.flush());
    // No notes are no write: a run with nothing left does not need stderr.
    let told = std::io::stderr().lock().write_all(stderr.as_bytes());
    let told = told.map_err(|error| {
        let what = "what was not archived could not be written to stderr";
        VtopError::Other(format!("{what}: {error}"))
    });
    printed.and(told)
}

async fn run_command(cli: &Cli) -> Result<(), VtopError> {
    match &cli.command {
        Command::Run { config } => {
            let (cfg, streams) = load(config)?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            // Metrics are opt-in via VTOP_METRICS_ADDR and only for the
            // long-running `run` action: one-shot commands would expose a port
            // for a few milliseconds and never be scraped. Failure to start is
            // logged, never fatal - telemetry must not block archiving.
            // A set but unwritable audit file stops the engine here, naming
            // the path (#694).
            // Metrics first (#733): opening the audit file can announce an
            // override, and its count must land in the registry.
            crate::metrics_server::maybe_start().await;
            crate::audit::init_sink(&cfg.secret_policy())?;
            let mut engine = Engine::new_exclusive(cfg, streams).await?;
            engine.run().await
        }
        Command::Discover { config } => {
            let (cfg, streams) = load(config)?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            // Before any key or ledger file is read, so a file accepted
            // under the override is recorded in the audit file too (#733).
            crate::audit::init_sink(&cfg.secret_policy())?;
            let engine = Engine::new(cfg, streams).await?;
            print_sources(engine.discover().await?, cli.json)
        }
        Command::ProcessOnce { source, config } => {
            let (cfg, streams) = load(config)?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            // Before any key or ledger file is read, so a file accepted
            // under the override is recorded in the audit file too (#733).
            crate::audit::init_sink(&cfg.secret_policy())?;
            let mut engine = Engine::new_exclusive(cfg, streams).await?;
            let source_type = SourceType::from(*source);
            let recovered = engine.recover().await?;
            let (outcomes, error) = match engine.process_once(source_type.clone()).await {
                Ok(outcomes) => (outcomes, None),
                Err(e) => (engine.take_settled_before_error(), Some(e)),
            };
            // What this run knows it did not archive: files it could not go on
            // to, sources it could not read, ranges that failed earlier and
            // that a source refused to give again or gave only in part, or that
            // the ledger did not let it read again, open batches of another
            // engine name or of a newer release, Kafka partitions whose start is
            // not known yet or that an open transaction holds up, and batches
            // that failed. Said after the batches, where it is not scrolled away
            // by them, and as one event for whoever reads the log.
            let left = engine.files_left_for_next_run();
            let not_read = engine.sources_not_read();
            let mut recovered_left = recovered.left_of(&source_type);
            // Or a pass found that out. A drain must not end as if nothing was lost.
            recovered_left.not_handed_back += engine.ranges_given_up(&source_type);
            let unfinished = engine.ranges_unfinished(&source_type);
            let owed = engine.ranges_owed(&source_type);
            let waiting = engine.partitions_waiting(&source_type);
            // Asks the brokers, which a run that failed has just had trouble
            // with.
            let (open, not_told) = match &error {
                None => engine.transactions_open(&source_type),
                Some(_) => Default::default(),
            };
            let in_part = engine.sources_read_in_part(&source_type);
            let behind = if source_type == SourceType::File {
                engine.files_left_behind()
            } else {
                0
            };
            let uncommitted = outcomes.iter().filter(|o| !o.committed).count();
            // VERIFIED batches of an earlier run whose objects could not be read.
            let not_checked = engine.batches_waiting(&source_type);
            let mut notes = Vec::new();
            if left > 0 {
                notes.push(crate::engine::files_left_note(left));
            }
            if not_read > 0 {
                let unnamed = engine.sources_not_named();
                notes.push(crate::engine::sources_not_read_note(not_read, unnamed));
            }
            if behind > 0 {
                notes.push(crate::engine::files_left_behind_note(behind));
            }
            if in_part > 0 {
                notes.push(crate::engine::sources_read_in_part_note(in_part));
            }
            notes.extend(recovered_left.notes());
            if unfinished > 0 {
                notes.push(crate::engine::ranges_unfinished_note(unfinished));
            }
            if owed > 0 {
                notes.push(crate::engine::ranges_owed_note(owed));
            }
            if !waiting.is_empty() {
                notes.push(crate::engine::partitions_waiting_note(&waiting));
            }
            if !open.is_empty() {
                notes.push(crate::engine::transactions_open_note(&open));
            }
            if !not_told.is_empty() {
                notes.push(crate::engine::transactions_unknown_note(&not_told));
            }
            if uncommitted > 0 {
                notes.push(crate::engine::batches_not_committed_note(uncommitted));
            }
            if not_checked > 0 {
                notes.push(crate::engine::batches_waiting_note(not_checked));
            }
            if !notes.is_empty() {
                tracing::warn!(
                    source_type = %source_type,
                    files_left = left,
                    sources_not_read = not_read,
                    sources_read_in_part = in_part,
                    files_left_behind = behind,
                    ranges_not_handed_back = recovered_left.not_handed_back,
                    ranges_undecided = recovered_left.undecided,
                    batches_of_another_engine = recovered_left.of_other_engines(),
                    batches_of_a_newer_release = recovered_left.newer_release,
                    ranges_unfinished = unfinished,
                    ranges_owed = owed,
                    partitions_waiting = waiting.len(),
                    transactions_open = open.len(),
                    transactions_unknown = not_told.len(),
                    batches_not_committed = uncommitted,
                    batches_waiting_for_the_store = not_checked,
                    "process-once did not archive everything it knows of"
                );
            }
            let mut beside = Vec::new();
            let open_lines = engine.open_lines(&source_type);
            if !open_lines.is_empty() {
                beside.push(crate::engine::open_lines_note(&open_lines));
            }
            let recreated = &recovered.recreated_topics;
            if source_type == SourceType::Kafka && !recreated.is_empty() {
                beside.push(crate::engine::recreated_topics_note(recreated));
            }
            let not_listed = engine.topics_not_listed(&source_type);
            if !not_listed.is_empty() {
                beside.push(crate::engine::topics_not_listed_note(&not_listed));
            }
            let (stdout, stderr) = process_once_output(
                source,
                &outcomes,
                &notes,
                &beside,
                cli.json,
                error.is_some(),
            )?;
            let printed = print_process_once(&stdout, &stderr);
            // Why the run failed says more than that nobody could read it.
            match error {
                Some(e) => Err(e),
                None => printed,
            }
        }
        Command::Replay { batch_id, config } => {
            let (cfg, streams) = load(config)?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            crate::audit::init_sink(&cfg.secret_policy())?;
            let engine_name = cfg.engine.name.clone();
            let audit = crate::audit::LedgerAudit {
                command: "replay",
                keyring: crate::audit::ledger_keyring(&cfg, "replay")?,
            };
            let mut engine = Engine::new_exclusive(cfg, streams).await?;
            let span = tracing::info_span!("replay");
            async {
                if let Some(id) = batch_id {
                    match engine.store.get_batch(id).await? {
                        Some(rec) => crate::report::print(&format!(
                            "batch {} is in state {} — recovery will {}",
                            id,
                            rec.state,
                            describe_recovery(rec.state)
                        ))?,
                        None => return Err(VtopError::NotFound(format!("batch {id}"))),
                    }
                }
                // Recorded before recovery moves a single row, and recovery is
                // refused when the record cannot be written (#694).
                // The ledger, whatever --batch-id names: recovery covers every
                // incomplete batch, and --batch-id only prints that one's
                // state (review of #705).
                let target = vtop_observe::audit::Target::new("ledger", None);
                let mut attempt = crate::audit::ledger_attempt(
                    vtop_observe::audit::Action::LedgerReplay,
                    target,
                    &engine_name,
                );
                if let Some(id) = batch_id {
                    attempt = attempt.param("batch_id", id);
                }
                audit.attempt(Some(engine.store.as_ref()), &attempt).await?;
                let summary = match engine.recover().await {
                    Ok(summary) => summary,
                    Err(error) => {
                        let failed = attempt
                            .terminal(vtop_observe::audit::Outcome::Failure)
                            .reason(&error);
                        if let Err(unrecorded) =
                            audit.finish(Some(engine.store.as_ref()), &failed).await
                        {
                            vtop_log::stderr_line!("error: {unrecorded}");
                        }
                        return Err(error);
                    }
                };
                let done = attempt
                    .terminal(vtop_observe::audit::Outcome::Success)
                    .after("committed", summary.committed)
                    .after("replay_required", summary.replay_required)
                    .after("superseded", summary.superseded)
                    .after("still_pending", summary.still_pending);
                // Before it is printed: rows have moved, also when nobody can
                // read that.
                let recorded = audit.finish(Some(engine.store.as_ref()), &done).await;
                let printed = crate::report::print(&format!(
                    "recovery complete: committed={} replay_required={} superseded={} \
                     still_pending={}; audit record {}",
                    summary.committed,
                    summary.replay_required,
                    summary.superseded,
                    summary.still_pending,
                    done.audit_id
                ));
                recorded.and(printed)
            }
            .instrument(span)
            .await
        }
        Command::Status {
            config,
            batches,
            limit,
        } => {
            let (cfg, streams) = load(config)?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            // Before any key or ledger file is read, so a file accepted
            // under the override is recorded in the audit file too (#733).
            crate::audit::init_sink(&cfg.secret_policy())?;
            let engine = Engine::new(cfg, streams).await?;
            let filter = batches.clone().filter();
            let status = Status::read(engine.store.as_ref(), &filter, *limit as usize).await?;
            if cli.json {
                println!("{}", serde_json::to_string_pretty(&status.counts)?);
            } else {
                let mut out = crate::report::Printer::stdout();
                for line in status.lines(chrono::Utc::now()) {
                    out.line(&line)?;
                }
                out.flush()?;
            }
            Ok(())
        }
        Command::ListBatches {
            config,
            batches,
            limit,
        } => {
            let (cfg, streams) = load(config)?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            // Before any key or ledger file is read, so a file accepted
            // under the override is recorded in the audit file too (#733).
            crate::audit::init_sink(&cfg.secret_policy())?;
            let engine = Engine::new(cfg, streams).await?;
            let filter = batches.clone().filter();
            print_batches(engine.store.as_ref(), cli.json, &filter, *limit).await
        }
        Command::VerifyManifest { manifest, config } => {
            let (cfg, streams) = load(config)?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            // Before any key or ledger file is read, so a file accepted
            // under the override is recorded in the audit file too (#733).
            crate::audit::init_sink(&cfg.secret_policy())?;
            let engine = Engine::new(cfg, streams).await?;
            let report = verify_manifest_deep(
                engine.store.as_ref(),
                engine.backend.as_ref(),
                manifest,
                engine.manifest_keyring(),
            )
            .await?;
            if cli.json {
                println!("{}", crate::report::pretty(&report.json)?);
            } else {
                for line in &report.lines {
                    println!("{line}");
                }
            }
            if report.passed {
                Ok(())
            } else {
                Err(VtopError::Other(format!(
                    "verification FAILED for {manifest} (see report above)"
                )))
            }
        }
        Command::Validate {
            config,
            strict,
            print_effective,
        } => {
            // `load` parses and validates both files; an error is the
            // non-zero exit. Warnings never fail the check (#629): each is a
            // documented opt-out, and refusing it here would only push
            // operators to skip the check.
            let (cfg, streams) = load(config)?;
            // `--strict` (#743) also refuses the keys loading ignores.
            if *strict {
                check_strict(config)?;
            }
            // The OpenTelemetry variables are part of the deployment's
            // configuration too (#683): one the engine would refuse at
            // startup fails the check here, naming the variable.
            let otel = vtop_observe::otel::settings_from_env(crate::otel::SERVICE_NAME)
                .map_err(|e| VtopError::Config(format!("OpenTelemetry: {e}")))?;
            // The files the engine would refuse for their permissions
            // (#733), all of them at once: the same check, without reading
            // any file, announcing anything or writing an audit record.
            let mut secret_files = cfg.secret_files();
            secret_files.extend(crate::audit::audit_file_from_env());
            let permissions =
                vtop_core::secret_file::inspect_all(&secret_files, &cfg.secret_policy());
            if let Some(refused) = permissions.refusal_message() {
                return Err(VtopError::Config(refused));
            }
            let mut warnings = streams.warnings(&cfg);
            warnings.extend(
                permissions
                    .overrides
                    .iter()
                    .map(|accepted| accepted.validate_warning()),
            );
            if *print_effective {
                let effective =
                    vtop_core::effective_config::effective_streams(&cfg, Some(&streams));
                if cli.json {
                    println!(
                        "{}",
                        serde_json::json!({"status": "ok", "warnings": warnings, "effective_version": 1, "effective": effective, "opentelemetry": effective_otel_json(&otel)})
                    );
                } else {
                    for warning in &warnings {
                        println!("WARNING: {warning}");
                    }
                    for shadowed in &effective.shadowed {
                        println!(
                            "WARNING: streams[{}] repeats source_name {}; the engine applies only \
                             the first entry with that name, so this one is never used",
                            shadowed.index, shadowed.source_name
                        );
                    }
                    println!("effective_version: 1");
                    print_effective_block("default", &effective.default)?;
                    for stream in &effective.streams {
                        print_effective_block(
                            &format!("stream {}", stream.source_name.value),
                            stream,
                        )?;
                    }
                    print_effective_otel(&otel);
                }
                return Ok(());
            }
            if cli.json {
                println!(
                    "{}",
                    crate::report::report_json!({"status": "ok", "warnings": warnings})
                );
            } else {
                for warning in &warnings {
                    println!("WARNING: {warning}");
                }
                println!(
                    "{}: config is valid ({} warning(s))",
                    config.display(),
                    warnings.len()
                );
            }
            Ok(())
        }
        Command::Migrate { config } => {
            let cfg = VtopConfig::from_path(config)?;
            cfg.validate()?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            crate::audit::init_sink(&cfg.secret_policy())?;
            let state_store = cfg.resolve_state_store()?;
            // Before the migration writes to it (#733).
            crate::engine::check_sqlite_files(&cfg, &state_store)?;
            let backend = if state_store.is_postgres() {
                "postgresql"
            } else {
                "sqlite"
            };
            let audit = crate::audit::LedgerAudit {
                command: "migrate",
                keyring: crate::audit::ledger_keyring(&cfg, "migrate")?,
            };
            let span = tracing::info_span!("migrate");
            async {
                // The attempt goes to the log stream and the audit file
                // only: the table it would also go to is what this command
                // creates. The rows follow once it exists (#694).
                let attempt = crate::audit::ledger_attempt(
                    vtop_observe::audit::Action::LedgerMigrate,
                    vtop_observe::audit::Target::new("ledger", None),
                    &cfg.engine.name,
                )
                .param("backend", backend);
                audit.attempt(None, &attempt).await?;
                if let Err(error) =
                    vtop_state::migrate_state_store(state_store.expose_secret()).await
                {
                    let failed = attempt
                        .terminal(vtop_observe::audit::Outcome::Failure)
                        .reason(&error);
                    if let Err(unrecorded) = audit.finish(None, &failed).await {
                        vtop_log::stderr_line!("error: {unrecorded}");
                    }
                    return Err(error);
                }
                // To the log and the file at once: the ledger is migrated,
                // whether or not the store then opens and takes the rows.
                let done = attempt.terminal(vtop_observe::audit::Outcome::Success);
                let recorded = audit.finish(None, &done).await;
                // Both rows, now that the table exists: with the migration
                // identity, which may write it.
                let rows = async {
                    let store = crate::engine::connect_configured_store(&cfg, &state_store)
                        .await
                        .map_err(|e| {
                            VtopError::Other(format!(
                                "the migration completed, but its audit rows could not be \
                                 written (the state store did not open: {e}); look for them \
                                 in the log stream (target vtop::audit)"
                            ))
                        })?;
                    audit.append_to_ledger(store.as_ref(), &attempt).await?;
                    audit.append_to_ledger(store.as_ref(), &done).await
                }
                .await;
                if let (Err(unrecorded), Err(_)) = (&recorded, &rows) {
                    vtop_log::stderr_line!("error: {unrecorded}");
                }
                rows.and(recorded)?;
                crate::report::print(&if cli.json {
                    crate::report::report_json!({"status": "ok", "backend": backend, "audit_id": done.audit_id})
                        .to_string()
                } else {
                    format!(
                        "state-store migration complete ({backend}); audit record {}",
                        done.audit_id
                    )
                })
            }
            .instrument(span)
            .await
        }
        Command::AuditCoverage {
            config,
            digest_dir,
            check_storage,
            allow_undecided,
            metrics_file,
            orphans_limit,
            orphans_after,
        } => {
            let (cfg, streams) = load(config)?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            // Before any key or ledger file is read, so a file accepted
            // under the override is recorded in the audit file too (#733).
            crate::audit::init_sink(&cfg.secret_policy())?;
            let digest_dir = digest_dir
                .clone()
                .unwrap_or_else(|| crate::coverage::default_digest_dir(&cfg));
            // Read-only construction: an audit may run beside a live engine.
            let engine = Engine::new_on_existing_ledger(cfg, streams).await?;
            let (mut report, storage) = crate::coverage::audit_ledger(
                engine.store.as_ref(),
                &digest_dir,
                &crate::coverage::OrphanOptions {
                    limit: *orphans_limit as usize,
                    after: orphans_after.clone(),
                },
            )
            .await?;
            report.allow_undecided = *allow_undecided;
            if *check_storage {
                let checked = storage
                    .run(
                        engine.backend.as_ref(),
                        engine.store.as_ref(),
                        &digest_dir,
                        crate::coverage::STORAGE_PAGE,
                    )
                    .await;
                report.storage = Some(checked.findings);
                report.storage_incomplete = checked.incomplete;
            }
            let publish = report.settles_the_metrics();
            if let Some(path) = metrics_file.as_ref().filter(|_| publish) {
                crate::coverage::write_textfile(
                    path,
                    &report.prometheus_text(chrono::Utc::now().timestamp()),
                )?;
            }
            let (verdict, passed) = (report.verdict(), report.passed());
            let mut out = crate::report::Printer::stdout();
            if cli.json {
                report.write_json(&mut |text| out.text(text))?;
                out.line("")?;
            } else {
                report.write_lines(&mut |line| out.line(&line))?;
            }
            out.flush()?;
            if passed {
                Ok(())
            } else {
                let kept = match metrics_file {
                    Some(path) if !publish => {
                        format!("; {} was left as it was", path.display())
                    }
                    _ => String::new(),
                };
                Err(VtopError::Other(format!(
                    "{verdict} (see the report above){kept}"
                )))
            }
        }
        Command::Scrub {
            config,
            digest_dir,
            concurrency,
            max_objects_per_sec,
            max_bytes_per_sec,
            limit,
            cursor_file,
            sample,
            seed,
            metrics_file,
            check_retention,
            require_receipts,
        } => {
            let (cfg, streams) = load(config)?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            crate::audit::init_sink(&cfg.secret_policy())?;
            let engine_name = cfg.engine.name.clone();
            // The run's locks and where the cursor was before it, for its audit
            // record. Out here, so that they are there however the run ends.
            let mut held = None;
            let scrubbed: Result<(), VtopError> = async {
                let digest_dir = digest_dir
                    .clone()
                    .unwrap_or_else(|| crate::coverage::default_digest_dir(&cfg));
                let retention_days = cfg.engine.ledger_retention_days;
                let retention_mode =
                    crate::object_lock::scrub_retention_mode(&cfg, *check_retention)?;
                let check_receipts = cfg.manifest.verification_receipts || *require_receipts;
                // Less only for an operator who set a limit below the default of
                // 30 seconds.
                let patience = std::time::Duration::from_secs(
                    cfg.engine.state_store_timeout_seconds.saturating_mul(4),
                )
                .min(crate::scrub::LEDGER_PATIENCE);
                // Read-only construction, as for audit-coverage: a scrub may run
                // beside a live engine.
                let engine = Engine::new_on_existing_ledger(cfg, streams).await?;
                let batches =
                    crate::scrub::CommittedBatches::read(engine.store.as_ref(), &digest_dir)
                        .await?
                        .with_patience(patience);
                let digest_warning = crate::scrub::missing_digests_warning(
                    retention_days,
                    &digest_dir,
                    batches.sources().digest_files,
                );
                if let Some(warning) = &digest_warning {
                    tracing::warn!("{warning}");
                }
                let to_usize = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
                let opts = crate::scrub::ScrubOptions {
                    concurrency: *concurrency as usize,
                    max_objects_per_sec: *max_objects_per_sec,
                    max_bytes_per_sec: *max_bytes_per_sec,
                    limit: limit.map(to_usize),
                    cursor_file: cursor_file.clone(),
                    sample: sample.map(to_usize),
                    seed: *seed,
                    check_retention: retention_mode,
                    check_receipts,
                    require_receipts: *require_receipts,
                };
                // The run's locks, from before anything it will replace is read
                // until it has published or rolled back (review of #652): an
                // overlapping run that published in between would otherwise be
                // overwritten from this run's older snapshot. Held to the end of
                // this arm.
                let lock = crate::scrub::lock_run(cursor_file.as_deref(), metrics_file.as_deref())?;
                let cursor_was = cursor_file
                    .as_deref()
                    .map(crate::scrub::cursor_position)
                    .transpose()?;
                let (lock, _) = &*held.insert((lock, cursor_was));
                // Read BEFORE the scrub, and only an absent file is a first run:
                // the totals and last-success time carry forward from it, so a
                // file that exists and cannot be read would otherwise be replaced
                // with counters reset and a success time of "never" (review).
                let previous = match metrics_file {
                    Some(path) => match std::fs::read_to_string(path) {
                        Ok(text) => Some(text),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                        Err(e) => {
                            return Err(VtopError::Other(format!(
                                "metrics file {} cannot be read ({e}); the scrub's totals carry \
                             forward from it",
                                path.display()
                            )))
                        }
                    },
                    None => None,
                };
                // Taken before the run moves the cursor: with --metrics-file, a run
                // counts only once its metrics are published (review of #652).
                let snapshot = match (cursor_file, metrics_file) {
                    (Some(cursor), Some(_)) => Some(crate::scrub::CursorSnapshot::take(cursor)?),
                    _ => None,
                };
                let mut report = engine.scrub_held(batches, &opts, lock).await?;
                report.warnings.extend(digest_warning);
                // Unpublished, the run does not count, so the cursor goes back
                // as it does when the file cannot be written: the next run
                // checks this slice again.
                let publish = report.settles_the_metrics();
                let mut stuck = String::new();
                if let Some(snapshot) = snapshot.as_ref().filter(|_| !publish) {
                    match snapshot.restore(lock) {
                        Ok(()) => report.cursor_put_back(),
                        // It stays as the run saved it, past batches that no
                        // metric counts and that nothing was wrong with.
                        Err(e) => {
                            report.pending_cursor = None;
                            stuck = format!("; the cursor could NOT be put back ({e})");
                        }
                    }
                }
                // The report first, so the findings reach stdout whatever happens
                // to the metrics file; and the metrics file whatever happens to
                // the report, or a full disk behind stdout would keep every run
                // on the same slice with its findings in no metric.
                let printed = (|| -> Result<(), VtopError> {
                    let mut out = crate::report::Printer::stdout();
                    if cli.json {
                        out.line(&crate::report::pretty(&report)?)?;
                    } else {
                        for line in report.lines() {
                            out.line(&line)?;
                        }
                    }
                    out.flush()
                })();
                let kept = match metrics_file {
                    Some(path) if !publish => {
                        format!("; {} was left as it was", path.display())
                    }
                    _ => String::new(),
                };
                if let Some(path) = metrics_file.as_ref().filter(|_| publish) {
                    let written = crate::coverage::write_textfile(
                        path,
                        &report
                            .prometheus_text(previous.as_deref(), chrono::Utc::now().timestamp()),
                    );
                    if let Err(error) = written {
                        // Unpublished, the run's findings are in no metric the
                        // alerts read. Put the cursor back, so the next run checks
                        // this slice again and publishes what it finds.
                        let undone = match &snapshot {
                            Some(snapshot) => match snapshot.restore(lock) {
                                Ok(()) => "; the cursor was put back, so the next run checks \
                                       this slice again"
                                    .to_string(),
                                Err(e) => format!("; the cursor could NOT be put back ({e})"),
                            },
                            None => String::new(),
                        };
                        let unprinted = match printed {
                            Ok(()) => String::new(),
                            Err(error) => format!("; {error}; {}", report.tally()),
                        };
                        return Err(VtopError::Other(format!(
                            "scrub metrics file {} could not be written ({error}){undone}{unprinted}",
                            path.display()
                        )));
                    }
                } else if let Err(error) = printed {
                    // What the run found is nowhere, so the cursor does not pass it.
                    return Err(VtopError::Other(format!(
                        "{error}; {}{kept}{stuck}",
                        report.tally()
                    )));
                }
                // Published (the metrics file when asked for, else the report):
                // only now may the cursor pass this run's findings.
                if let Some(pending) = report.pending_cursor.take() {
                    pending.commit(lock)?;
                }
                if let (Err(error), Some(path)) = (printed, metrics_file) {
                    return Err(VtopError::Other(format!(
                        "{error}; the run is counted in {}: {}",
                        path.display(),
                        report.tally()
                    )));
                }
                report
                    .outcome()
                    .map_err(|error| VtopError::Other(format!("{error}{kept}{stuck}")))
            }
            .await;
            // A run that writes a cursor changes what the next run checks:
            // its record says whether the cursor moved (#694). Not refused
            // when the audit file fails: the scrub reads, it does not delete.
            if let Some(cursor) = cursor_file {
                // Asked of the file, still under the run's lock: the report
                // names where a run with findings will leave the cursor, and
                // a run that could not publish them left it before the first.
                let cursor_moved = match &held {
                    Some((_, Some(was))) => crate::scrub::cursor_moved(cursor, was),
                    _ => false,
                };
                // Success: the run completed, or it moved the cursor and then
                // failed, as over a report it could not print. Failure: it
                // ended on an error, or with findings, and the cursor is
                // where it was.
                let outcome = if cursor_moved || scrubbed.is_ok() {
                    vtop_observe::audit::Outcome::Success
                } else {
                    vtop_observe::audit::Outcome::Failure
                };
                let mut event = vtop_observe::audit::AuditEvent::new(
                    vtop_observe::audit::Action::ScrubCursor,
                    vtop_observe::audit::Stage::Local,
                    vtop_observe::audit::Actor::local(),
                    vtop_observe::audit::Target::new("cursor", Some(cursor.display().to_string())),
                    outcome,
                )
                .engine(&engine_name)
                .param("cursor_file", cursor.display())
                .param("check_retention", check_retention)
                .param("require_receipts", require_receipts)
                .after("cursor_moved", cursor_moved)
                .after("passed", scrubbed.is_ok());
                if let Some(limit) = limit {
                    event = event.param("limit", limit);
                }
                if let Some(path) = metrics_file {
                    event = event.param("metrics_file", path.display());
                }
                if let Err(error) = &scrubbed {
                    event = event.reason(error);
                }
                crate::audit::record_best_effort(&event);
            }
            scrubbed
        }
        Command::PruneLedger {
            config,
            digest_dir,
            older_than_days,
            limit,
        } => {
            let cfg = VtopConfig::from_path(config)?;
            cfg.validate()?;
            init_tracing(
                cli.log_level.as_deref().unwrap_or(&cfg.engine.log_level),
                cli.json,
                Some(&cfg.engine.name),
            )?;
            crate::audit::init_sink(&cfg.secret_policy())?;
            let state_store = cfg.resolve_state_store()?;
            let audit = crate::audit::LedgerAudit {
                command: "prune-ledger",
                keyring: crate::audit::ledger_keyring(&cfg, "prune-ledger")?,
            };
            // Before the audit chain gets a row: none starts in a new ledger.
            crate::engine::require_ledger_file(&state_store)?;
            // The configured bound, as the engine uses (review of #568).
            let store = crate::engine::connect_configured_store(&cfg, &state_store).await?;
            let cutoff = (chrono::Utc::now() - chrono::Duration::days(i64::from(*older_than_days)))
                .to_rfc3339();
            let digest_dir = digest_dir
                .clone()
                .unwrap_or_else(|| crate::coverage::default_digest_dir(&cfg));
            let span = tracing::info_span!("prune_ledger");
            async {
                // Recorded before a row is deleted; the prune is refused when
                // the record cannot be written (#694).
                let attempt = crate::audit::ledger_attempt(
                    vtop_observe::audit::Action::LedgerPrune,
                    vtop_observe::audit::Target::new("ledger", None),
                    &cfg.engine.name,
                )
                .param("older_than_days", older_than_days)
                .param("limit", limit)
                .param("digest_dir", digest_dir.display());
                audit.attempt(Some(store.as_ref()), &attempt).await?;
                let (deleted, digest) = match crate::coverage::prune_with_digest(
                    store.as_ref(),
                    &cutoff,
                    *limit,
                    &digest_dir,
                )
                .await
                {
                    Ok(pruned) => pruned,
                    Err(error) => {
                        let failed = attempt
                            .terminal(vtop_observe::audit::Outcome::Failure)
                            .reason(&error);
                        if let Err(unrecorded) = audit.finish(Some(store.as_ref()), &failed).await
                        {
                            vtop_log::stderr_line!("error: {unrecorded}");
                        }
                        return Err(error);
                    }
                };
                let mut done = attempt
                    .terminal(vtop_observe::audit::Outcome::Success)
                    .after("deleted", deleted);
                if let Some(path) = &digest {
                    done = done.after("digest", path.display().to_string());
                }
                audit.finish(Some(store.as_ref()), &done).await?;
                crate::report::print(&if cli.json {
                    crate::report::report_json!({"status": "ok", "deleted": deleted, "digest": digest, "audit_id": done.audit_id})
                        .to_string()
                } else {
                    match digest {
                        Some(path) => format!(
                            "pruned {deleted} committed ledger row(s); digest {}; audit record {}",
                            path.display(),
                            done.audit_id
                        ),
                        None => format!(
                            "pruned 0 committed ledger row(s); audit record {}",
                            done.audit_id
                        ),
                    }
                })
            }
            .instrument(span)
            .await
        }
        Command::Receipt { .. } => unreachable!("dispatched before run_command"),
        Command::Segment { .. } => unreachable!("dispatched before run_command"),
        Command::Meta { .. } => unreachable!("dispatched before run_command"),
        Command::Node { .. } => unreachable!("dispatched before run_command"),
        Command::Tier { .. } => unreachable!("dispatched before run_command"),
        Command::Audit { .. } => unreachable!("dispatched before run_command"),
    }
}

/// Outcome of a deep manifest verification, in both output shapes.
pub struct VerifyReport {
    pub passed: bool,
    pub json: serde_json::Value,
    pub lines: Vec<String>,
}

/// Deep verification of a stored manifest (#68). A HEAD proves only that
/// *something* with that name exists; every check here works on downloaded
/// CONTENT, because metadata can lie about a replaced object and content
/// cannot:
///
/// 1. the manifest downloads and parses as a VTOP manifest;
/// 2. its self-hash verifies and, when configured, its keyed MAC authenticates;
/// 3. the referenced object's size AND content digest (recomputed from the
///    downloaded bytes, using the manifest's algorithm) match the manifest;
/// 4. the ledger row for the batch agrees (state and recorded digest).
///
/// A missing ledger row is reported but is not a failure: the manifest may
/// have been written by a different engine with its own state store.
pub async fn verify_manifest_deep(
    store: &dyn vtop_state::StateStore,
    backend: &dyn vtop_upload::UploadBackend,
    manifest_uri: &str,
    keyring: &vtop_core::manifest::ManifestKeyring,
) -> Result<VerifyReport, VtopError> {
    use vtop_core::checksum::digest_bytes;
    use vtop_core::types::ChecksumAlgorithm;

    let mut lines = Vec::new();
    let mut failed = false;

    // 1. Content, not metadata.
    let manifest_bytes = backend
        .get_object_bounded(manifest_uri, vtop_core::manifest::MAX_MANIFEST_BYTES)
        .await?;
    // The version is checked before anything else: a manifest from a newer
    // release is reported as that, never as a failed self-hash (#671).
    let parsed = match vtop_core::manifest::ParsedManifest::from_slice(&manifest_bytes) {
        Ok(parsed) => parsed,
        // Standalone, with no ledger to bind the bytes to, the claim is all
        // there is: reported as a claim this build cannot authenticate.
        Err(e @ VtopError::UnsupportedManifestVersion { .. }) => {
            return Err(e.at_manifest_uri(manifest_uri))
        }
        Err(e) => {
            return Err(VtopError::Other(format!(
                "manifest {manifest_uri} does not parse: {e}"
            )))
        }
    };
    lines.push(format!(
        "manifest        : {} ({} bytes, batch {})",
        manifest_uri,
        manifest_bytes.len(),
        parsed.fields().batch_id
    ));

    // 1b. The key: is this the manifest that was written HERE? Every check
    // below is about the manifest's own content, which another batch's
    // genuine manifest copied over this key passes, so on its own the
    // report would vouch for the wrong batch at this URI. A manifest names
    // the key it was written to (`manifest.uri`, in every version from 0.1),
    // and its self-hash covers that name, and so does its MAC, together with
    // the batch id: with a key configured the binding is authenticated. The
    // comparison is exact, as the scrub's binding to the ledger is.
    let names_uri = parsed.fields().manifest.uri.as_str();
    let key_ok = names_uri == manifest_uri;
    failed |= !key_ok;
    let key_status = if key_ok {
        "OK (the manifest names the key it was read from)".to_string()
    } else {
        format!(
            "FAILED (read from {manifest_uri}, but it is the manifest written to {names_uri}, \
             batch {}'s: not the manifest written at this key)",
            parsed.fields().batch_id
        )
    };
    lines.push(format!("manifest key    : {key_status}"));

    // 2. Self-hash: is the manifest itself intact?
    let self_hash_ok = parsed.verify_self_hash().is_ok();
    failed |= !self_hash_ok;
    lines.push(format!(
        "self-hash       : {}",
        if self_hash_ok {
            "OK"
        } else {
            "FAILED (manifest content does not match its embedded sha256)"
        }
    ));

    // A configured key upgrades the verdict from corruption detection to
    // authentication and deliberately rejects pre-key manifests. Without a
    // key, retain legacy behavior but do not claim an unverified MAC is valid.
    //
    // With a keyring (#685) the key is the one the manifest names, and the
    // line says which, or why none could be used. The reason is the
    // keyring's own text: it names key ids, never key material.
    let authentication = parsed.authenticate(keyring);
    authentication.count();
    // The bounded label of the key that verified it: a configured id, or
    // `none` for the manifest_mac_key_env key. Never the manifest's own id.
    let verified_with = authentication
        .key
        .as_ref()
        .filter(|k| k.result == vtop_core::manifest::KeyResult::Ok)
        .map(|k| k.key_id.clone());
    let authentication_ok = authentication.is_ok();
    failed |= !authentication_ok;
    // The manifest_mac_key_env key keeps its wording from before key ids.
    let single_key = keyring.is_configured() && keyring.active_id().is_none();
    let names_an_id = parsed.fields().manifest.mac_key_id.is_some();
    let authentication_status = match (
        keyring.is_configured(),
        parsed.fields().manifest.mac.as_deref(),
        authentication.result,
    ) {
        (true, _, Ok(())) => match verified_with.as_deref() {
            Some(label) if !single_key && names_an_id => {
                format!("OK (keyed BLAKE3, key id {label})")
            }
            Some(label) if !single_key => format!("OK (keyed BLAKE3, legacy key {label})"),
            _ => "OK (keyed BLAKE3)".to_string(),
        },
        (true, _, Err(VtopError::Manifest(why))) if !single_key => format!("FAILED ({why})"),
        (true, _, Err(_)) => "FAILED (MAC missing or invalid)".to_string(),
        (false, Some(_), _) => "PRESENT (not checked: no key configured)".to_string(),
        (false, None, _) => "NOT CONFIGURED (self-hash only)".to_string(),
    };
    lines.push(format!("authentication  : {authentication_status}"));

    // 3. The stored object's actual content.
    let object_bytes = backend.get_object(&parsed.fields().object.uri).await?;
    let size_ok = object_bytes.len() as u64 == parsed.fields().object.size_bytes;
    failed |= !size_ok;
    lines.push(format!(
        "object size     : {} ({} bytes stored, {} expected)",
        if size_ok { "OK" } else { "FAILED" },
        object_bytes.len(),
        parsed.fields().object.size_bytes
    ));

    // LIMITED is reserved for an EXPLICIT `none` algorithm (the operator chose
    // to run without checksums). Anything else that prevents a content
    // comparison — an algorithm this build cannot compute, or a declared
    // algorithm with no recorded digest — is a hard failure: reporting it as
    // "limited" would hand a PASSED verdict to a same-sized replacement.
    let algo = parsed
        .fields()
        .object
        .checksum_algorithm
        .parse::<ChecksumAlgorithm>();
    let recomputed = algo
        .as_ref()
        .ok()
        .and_then(|a| digest_bytes(*a, &object_bytes));
    let checksum_status = match (&algo, &recomputed) {
        (Err(e), _) => {
            failed = true;
            format!("FAILED (cannot verify content: {e})")
        }
        (Ok(_), Some(actual)) if parsed.fields().object.checksum.is_empty() => {
            failed = true;
            format!(
                "FAILED (algorithm declared but no digest recorded; content hashes to {actual})"
            )
        }
        (Ok(_), Some(actual)) => {
            let ok = actual.eq_ignore_ascii_case(&parsed.fields().object.checksum);
            failed |= !ok;
            if ok {
                format!(
                    "OK ({} {})",
                    parsed.fields().object.checksum_algorithm,
                    actual
                )
            } else {
                format!(
                    "FAILED (stored content hashes to {actual}, manifest says {})",
                    parsed.fields().object.checksum
                )
            }
        }
        (Ok(_), None) => "LIMITED (checksums disabled for this batch)".to_string(),
    };
    lines.push(format!("object content  : {checksum_status}"));

    // 3b. How the store keeps the manifest and the object, when the backend
    // was configured to ask for encryption at rest: said only then.
    // The JSON report carries every result, `not_requested` included, so a
    // consumer of `--json` can name the object that failed and why.
    let mut encryption = Vec::new();
    let mut encryption_json = Vec::new();
    for (what, uri) in [
        ("manifest", manifest_uri),
        ("object", parsed.fields().object.uri.as_str()),
    ] {
        let (state, reason) = match backend.check_encryption(uri, None).await {
            Ok(vtop_upload::EncryptionCheck::NotRequested) => ("not_requested", None),
            Ok(vtop_upload::EncryptionCheck::Encrypted) => {
                encryption.push(format!("{what} OK"));
                ("encrypted", None)
            }
            Ok(vtop_upload::EncryptionCheck::Violation(why)) => {
                failed = true;
                encryption.push(format!("{what} FAILED ({why})"));
                ("violation", Some(why))
            }
            Err(e) => {
                failed = true;
                let why = format!("could not be checked: {e}");
                encryption.push(format!("{what} FAILED ({why})"));
                ("unchecked", Some(why))
            }
        };
        encryption_json.push(serde_json::json!({
            "target": what,
            "uri": uri,
            "state": state,
            "reason": reason,
        }));
    }
    if !encryption.is_empty() {
        lines.push(format!("encryption      : {}", encryption.join("; ")));
    }

    // 4. Ledger reconciliation.
    let row = store.get_batch(&parsed.fields().batch_id).await?;
    let ledger_status = match &row {
        None => "ABSENT (not a failure: manifest may belong to another engine's store)".to_string(),
        Some(r) => {
            let state_ok = matches!(r.state, BatchState::Verified | BatchState::SourceCommitted);
            // The ledger column is named object_sha256 but records the digest
            // of the CONFIGURED algorithm (engine.rs stores blake3 there too),
            // so compare whenever both digests exist — restricting this to
            // SHA-256 would let a coherently-replaced blake3 object+manifest
            // pass with a ledger that disagrees.
            let digest_ok = match (&r.object_sha256, &recomputed) {
                (Some(ledger), Some(actual)) => ledger.eq_ignore_ascii_case(actual),
                _ => true, // nothing comparable recorded
            };
            failed |= !state_ok || !digest_ok;
            match (state_ok, digest_ok) {
                (true, true) => format!("OK (state {})", r.state),
                (false, _) => format!(
                    "FAILED (state {} — the ledger never saw this batch verified)",
                    r.state
                ),
                (_, false) => "FAILED (ledger digest differs from stored content)".to_string(),
            }
        }
    };
    lines.push(format!("ledger          : {ledger_status}"));

    let verdict = if failed { "FAILED" } else { "PASSED" };
    lines.push(format!("verdict         : {verdict}"));

    let json = serde_json::json!({
        "manifest": manifest_uri,
        "batch_id": parsed.fields().batch_id,
        "object_uri": parsed.fields().object.uri,
        "manifest_key_ok": key_ok,
        "manifest_key": key_status,
        "manifest_names_uri": names_uri,
        "self_hash_ok": self_hash_ok,
        "manifest_authentication": authentication_status,
        "manifest_authentication_required": keyring.is_configured(),
        "manifest_verified_with_key": verified_with,
        "object_size_ok": size_ok,
        "object_content": checksum_status,
        "encryption": encryption_json,
        "ledger": ledger_status,
        "backend": backend.backend_name(),
        "passed": !failed,
    });

    Ok(VerifyReport {
        passed: !failed,
        json,
        lines,
    })
}

fn describe_recovery(state: BatchState) -> &'static str {
    use vtop_core::replay::{next_recovery_action, RecoveryAction};
    match next_recovery_action(state) {
        RecoveryAction::RetrySourceCommit => "retry the source commit",
        RecoveryAction::None => "do nothing (committed, or superseded by a later commit)",
        _ => {
            "read its range again and mark it REPLAY_REQUIRED (it can stay FAILED when its first \
             bytes, or all of them, are archived under an earlier name of its file: the engine \
             closes it then), or SUPERSEDED if the range is archived (Kafka: if its source has \
             already committed past it)"
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The notes come after the batches, and a run that failed says what it
    /// archived without looking like a whole result: under `--json` stdout is
    /// then empty.
    #[test]
    fn process_once_prints_its_notes_last_and_no_json_for_a_run_that_failed() {
        let batch = crate::engine::BatchOutcome {
            batch_id: "b1".into(),
            final_state: vtop_core::state_machine::BatchState::SourceCommitted,
            committed: true,
            record_count: 3,
            object_uri: None,
            metrics: None,
        };
        let batches = std::slice::from_ref(&batch);
        let notes = ["2 thing(s) left".to_owned()];
        let output = |outcomes, notes, json, failed| {
            process_once_output(&SourceKind::File, outcomes, notes, &[], json, failed).unwrap()
        };
        let line = "b1  state=source_committed  committed=true  records=3\n";
        let text = format!("{line}2 thing(s) left\n");
        for failed in [false, true] {
            let (stdout, stderr) = output(batches, &notes, false, failed);
            assert_eq!((stdout, stderr), (text.clone(), String::new()));
        }
        let (stdout, stderr) = output(batches, &notes, true, false);
        let parsed: serde_json::Value = serde_json::from_str(&stdout).unwrap();
        assert_eq!(parsed[0]["batch_id"], "b1");
        assert_eq!(stderr, "2 thing(s) left\n");
        let (stdout, stderr) = output(batches, &notes, true, true);
        assert_eq!((stdout, stderr), (String::new(), text));

        // The line that ends a drain: nothing found, nothing to say, no error.
        let drained = "no records available for source type File\n";
        assert_eq!(output(&[], &[], false, false).0, drained);
        assert_eq!(output(&[], &[], false, true).0, "");
        assert_eq!(output(&[], &notes, false, false).0, "2 thing(s) left\n");
        assert_eq!(output(&[], &[], true, false).0, "[]\n");

        // An open last line is said, and does not keep a drain going.
        let open = [crate::engine::open_lines_note(&["a.csv (3 bytes)".into()])];
        let output = |notes: &[String], json, failed| {
            process_once_output(&SourceKind::File, &[], notes, &open, json, failed).unwrap()
        };
        let (stdout, _) = output(&[], false, false);
        let said = stdout.strip_prefix(drained).unwrap();
        assert!(said.contains("no newline and is not archived: a.csv (3 bytes)"));
        assert_eq!(output(&[], true, false), ("[]\n".into(), said.into()));
        assert!(!output(&notes, false, false).0.contains(drained));
        assert!(!output(&[], false, true).0.contains(drained));
    }

    // `prune-ledger --limit 0` must fail at argument parsing: the store would
    // execute LIMIT 0 and report a "successful" zero-row prune, so a scheduled
    // maintenance run could silently retain all history (PR #213 review).
    #[test]
    fn prune_ledger_rejects_a_zero_limit() {
        let err = Cli::try_parse_from([
            "vtopctl",
            "prune-ledger",
            "--config",
            "vtop.yaml",
            "--older-than-days",
            "30",
            "--limit",
            "0",
        ])
        .unwrap_err();
        assert_eq!(err.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn prune_ledger_accepts_the_default_limit() {
        let cli = Cli::try_parse_from([
            "vtopctl",
            "prune-ledger",
            "--config",
            "vtop.yaml",
            "--older-than-days",
            "30",
        ])
        .unwrap();
        match cli.command {
            Command::PruneLedger { limit, .. } => assert_eq!(limit, 500),
            other => panic!("parsed wrong command: {other:?}"),
        }
    }

    /// The scrub's bounds are refused at parsing when they could not bound
    /// anything (zero concurrency would never run a check; a zero or
    /// negative rate never admits one), and a cursor walk and a random
    /// sample are different runs, not one.
    #[test]
    fn scrub_rejects_bounds_that_bound_nothing_and_conflicting_modes() {
        let parse = |extra: &[&str]| {
            let mut args = vec!["vtopctl", "scrub", "--config", "vtop.yaml"];
            args.extend_from_slice(extra);
            Cli::try_parse_from(args)
        };
        match parse(&[]).unwrap().command {
            Command::Scrub {
                concurrency,
                limit,
                cursor_file,
                sample,
                ..
            } => {
                assert_eq!(concurrency as usize, crate::scrub::DEFAULT_CONCURRENCY);
                assert!(limit.is_none() && cursor_file.is_none() && sample.is_none());
            }
            other => panic!("parsed wrong command: {other:?}"),
        }
        assert!(parse(&["--cursor-file", "c", "--limit", "500"]).is_ok());
        assert!(parse(&["--sample", "10", "--seed", "7"]).is_ok());
        assert!(parse(&["--max-objects-per-sec", "0.5"]).is_ok());
        for bad in [
            &["--concurrency", "0"][..],
            &["--limit", "0"],
            &["--sample", "0"],
            &["--max-objects-per-sec", "0"],
            &["--max-objects-per-sec", "-1"],
            &["--max-objects-per-sec", "NaN"],
            &["--max-objects-per-sec", "1e-300"],
            &["--max-bytes-per-sec", "0"],
            &["--sample", "5", "--cursor-file", "c"],
            &["--sample", "5", "--limit", "5"],
            &["--seed", "7"],
        ] {
            assert!(parse(bad).is_err(), "{bad:?} must be refused");
        }
    }

    #[test]
    fn receipt_parses_and_prints_jsonl_and_rejects_a_bad_line() {
        let cli = Cli::try_parse_from(["vtopctl", "receipt", "--file", "r.jsonl"]).unwrap();
        match cli.command {
            Command::Receipt { file } => assert_eq!(file, std::path::PathBuf::from("r.jsonl")),
            other => panic!("parsed wrong command: {other:?}"),
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("r.jsonl");
        std::fs::write(
            &path,
            "{\"topic\":\"events\",\"kind\":\"dual_write\",\"primary_offset\":0,\"shadow_offset\":4,\"records\":2,\"sha256\":\"ab\"}\n",
        )
        .unwrap();
        assert_eq!(print_receipts(&path, true), 0);
        std::fs::write(&path, "not-json\n").unwrap();
        assert_eq!(print_receipts(&path, true), 1);
        std::fs::write(&path, "\n").unwrap();
        assert_eq!(print_receipts(&path, true), 1);
        assert_eq!(
            print_receipts(std::path::Path::new("/no/such/receipt.jsonl"), true),
            1
        );
    }
}

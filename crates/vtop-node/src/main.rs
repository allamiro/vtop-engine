//! `vtop-node` — live-cluster node runner and load client (#215).
//!
//! This binary exists so the chaos validation scripts have real OS processes
//! to kill, freeze, partition, and starve. It assembles ONLY existing library
//! pieces (`vtop-meta` Raft node, `vtop-broker` replication/serving); every
//! correctness mechanism lives in those crates, none here.

// A line that cannot be written must not end a role: see `vtop_meta::print`.
#![cfg_attr(not(test), deny(clippy::print_stderr, clippy::print_stdout))]

mod audit;
mod backup_dir;
// The load client prints its results, and nothing depends on it going on.
#[allow(clippy::print_stderr, clippy::print_stdout)]
mod client;
mod colocated;
mod config;
mod confirmed;
mod data_node;
mod kafka_candidate;
mod lease_agent;
mod lease_watcher;
#[cfg(test)]
mod meta_full_disk;
mod meta_node;
mod meta_voters;
mod native_auth;
mod observe;
mod promotion;
#[cfg(test)]
mod promotion_crash_sweep;
mod replica_set_watch;
mod rivals;
#[cfg(test)]
#[path = "../../vtop-adapters/src/test_logs.rs"]
mod test_logs;
mod tls;
mod unknown_leader;
mod version_report;
#[cfg(test)]
mod wedged_range;

use clap::{Parser, Subcommand};
use std::path::PathBuf;
use vtop_protocol::Durability;

#[derive(Parser, Debug)]
#[command(
    name = "vtop-node",
    version,
    about = "Live 3-node chaos-validation harness for the native VTOP broker (#215)."
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run a metadata Raft node (peer + admin endpoints, durable real disk).
    Meta {
        #[arg(long)]
        config: PathBuf,
    },
    /// Run a data-plane node (leader, follower, or standalone re-open).
    Data {
        #[arg(long)]
        config: PathBuf,
    },
    /// Run BOTH roles in one process — a metadata voter and a data-plane
    /// replica sharing a runtime, one observability endpoint, and a fate
    /// (#215).
    Node {
        #[arg(long)]
        config: PathBuf,
    },
    /// Recover and seal one quiesced active segment for offline verification.
    SealActive {
        #[arg(long)]
        path: PathBuf,
    },
    /// Produce byte-deterministic records against a leader.
    Produce {
        #[arg(long)]
        client_config: PathBuf,
        #[arg(long)]
        addr: String,
        #[arg(long)]
        records: u64,
        #[arg(long, default_value_t = 128, value_parser = parse_batch)]
        batch: u32,
        #[arg(long, default_value_t = 128)]
        value_bytes: usize,
        /// First producer sequence (continue a stream after recovery).
        #[arg(long, default_value_t = 0)]
        first_sequence: u64,
        /// local-fsync | quorum
        #[arg(long, default_value = "quorum")]
        durability: String,
        /// Persist the acknowledged floor here after every batch.
        #[arg(long)]
        acked_file: Option<PathBuf>,
        /// Offer at most this many records per second, averaged from the
        /// start of this invocation; 0 sends each batch as soon as the last
        /// is acknowledged. A failover benchmark (#597) needs a fixed offered
        /// load below saturation, not a closed loop at it.
        #[arg(long, default_value_t = 0)]
        rate: u64,
        /// Anchor `--rate`'s schedule at this wall-clock instant (unix
        /// micros) instead of this invocation's start: the batch at sequence
        /// `s` is due at `anchor + s / rate`. A producer restarted after a
        /// failover with `--first-sequence` then resumes ONE schedule and
        /// drains the backlog the outage built, as a fixed-rate source
        /// buffering through the outage would, instead of starting a new,
        /// later schedule.
        #[arg(long)]
        rate_anchor_unix_micros: Option<u64>,
        /// Append `<unix_micros> <acked_total> <latency_micros>` here for
        /// every acknowledged batch: the acknowledgement timeline a failover
        /// is read from, which the floor in `--acked-file` cannot give.
        #[arg(long)]
        ack_log: Option<PathBuf>,
        /// A batch with no answer after this many milliseconds ends the run
        /// as interrupted (exit 3), as a refused connection does; 0 waits
        /// forever. Without it a leader cut off by a network partition holds
        /// the producer on a socket that never answers or closes.
        #[arg(long, default_value_t = 0)]
        request_timeout_ms: u64,
        /// Append every batch's invocation and outcome here as JSON lines,
        /// for the history checker (#728).
        #[arg(long)]
        history: Option<PathBuf>,
        /// The target is a leader the caller has fenced: record any answer
        /// short of an acknowledgement as a refusal whose records must never
        /// become visible, whatever the error code (`Fenced` alone cannot say
        /// whether the batch was appended first).
        #[arg(long)]
        fenced_probe: bool,
    },
    /// Fetch from offset 0 (or `--from-offset`) and byte-verify everything
    /// below the committed HWM.
    Verify {
        #[arg(long)]
        client_config: PathBuf,
        #[arg(long)]
        addr: String,
        /// Fail if the committed HWM is below this acknowledged floor.
        #[arg(long, default_value_t = 0)]
        expect_at_least: u64,
        /// Byte-verify CONTENT for this many leading visible records; beyond
        /// that check structure alone (monotonicity, high watermark).
        ///
        /// Content is reconstructed from a record's position among the
        /// visible records — the producer's records keep consecutive
        /// sequences however the log spells their offsets, and the key must
        /// carry the position. Only predictable for a range whose visible
        /// records this producer wrote from sequence 0. Defaults to
        /// unbounded, which is every existing caller.
        #[arg(long, default_value_t = u64::MAX)]
        verify_content_through: u64,
        /// Offsets the consumer's view may legitimately skip before verify
        /// fails. Zero — the default — is the dense contract: any skipped
        /// offset is a lost record. A nonzero budget is for logs that
        /// legitimately carry consumer-invisible records (#240's promotion
        /// marker, once it exists).
        #[arg(long, default_value_t = 0)]
        max_offset_gaps: u64,
        #[arg(long, default_value_t = 512, value_parser = parse_batch)]
        batch: u32,
        #[arg(long, default_value_t = 128)]
        value_bytes: usize,
        /// Append every visible record (as runs) and the high watermark
        /// here as JSON lines, the read half of a history (#728).
        #[arg(long)]
        dump: Option<PathBuf>,
        /// Start reading here instead of at offset 0: a range under
        /// retention (#290) refuses a fetch below its log start, so a
        /// reader of a long-running range starts at the
        /// `vtop_broker_log_start_offset` it scraped (the cluster soak,
        /// #727). The floor and the gap budget count from here; content
        /// verification by position assumes offset 0, so pass
        /// `--verify-content-through 0` with it.
        #[arg(long, default_value_t = 0)]
        from_offset: u64,
    },
    /// Query a follower's local committed offset over the replica plane.
    ReplicaStatus {
        #[arg(long)]
        client_config: PathBuf,
        #[arg(long)]
        addr: String,
        #[arg(long, default_value = "localhost")]
        server_name: String,
    },
}

fn parse_durability(value: &str) -> Result<Durability, String> {
    match value {
        "local-fsync" => Ok(Durability::LocalFsync),
        "quorum" => Ok(Durability::Quorum),
        other => Err(format!(
            "unknown durability {other:?}; expected local-fsync|quorum"
        )),
    }
}

fn parse_batch(value: &str) -> Result<u32, String> {
    let batch = value
        .parse::<u32>()
        .map_err(|_| format!("{value:?} is not a valid batch size"))?;
    if batch == 0 || batch > data_node::MAX_RECORDS {
        return Err(format!(
            "batch must be between 1 and {}",
            data_node::MAX_RECORDS
        ));
    }
    Ok(batch)
}

fn main() {
    // Before the runtime, whose own start can panic.
    vtop_observe::panics::install();
    start();
}

#[tokio::main]
async fn start() {
    // Structured logs use the same `VTOP_LOG_FORMAT` contract as `vtopctl`, so
    // node and engine lines land in Loki with one shape. Stderr only: stdout
    // carries the ready markers the chaos harness parses.
    //
    // OpenTelemetry export (#683) comes up with the logs when an OTLP
    // endpoint is set: the node's registry is sent as OTLP metrics beside
    // `/metrics`. A setting it cannot honour stops the node at startup.
    if let Err(e) = vtop_observe::otel::init(
        "info",
        false,
        vtop_observe::otel::Process {
            service: "vtop-node",
            instance: None,
            traces: false,
        },
    ) {
        vtop_meta::stderr_line!("error: OpenTelemetry: {e}");
        std::process::exit(1);
    }
    let cli = Cli::parse();
    let outcome = run(cli).await;
    // Bounded: see `vtop_observe::otel::SHUTDOWN_FLUSH_DEADLINE`.
    vtop_observe::otel::shutdown().await;
    match outcome {
        Ok(code) => std::process::exit(code),
        Err(message) => {
            vtop_meta::stderr_line!("error: {message}");
            std::process::exit(1);
        }
    }
}

/// SIGTERM/SIGINT flip one process-wide flag every serving loop observes
/// (#280). One flag rather than per-role signal plumbing: the roles differ in
/// what DRAINING means, not in what "stop" means.
fn shutdown_signal() -> tokio::sync::watch::Receiver<bool> {
    let (sender, receiver) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        #[cfg(unix)]
        let terminate = async {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut term) => {
                    term.recv().await;
                }
                Err(error) => {
                    vtop_meta::stderr_line!(
                        "SIGTERM handler unavailable ({error}); only SIGINT is handled"
                    );
                    std::future::pending::<()>().await;
                }
            }
        };
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();
        tokio::select! {
            () = terminate => {}
            result = tokio::signal::ctrl_c() => {
                if result.is_err() {
                    std::future::pending::<()>().await;
                }
            }
        }
        // Before the line: a full stdout makes it wait, and the stop with it.
        let _ = sender.send(true);
        // Stdout, like the ready markers: the chaos harness parses this line
        // to distinguish a drain from a hang.
        vtop_meta::stdout_line!("shutdown_signal received, draining");
        use std::io::Write;
        std::io::stdout().flush().ok();
        // Hold the sender for the rest of the process lifetime so receivers
        // never observe a closed channel as an implicit shutdown.
        std::future::pending::<()>().await;
    });
    receiver
}

async fn run(cli: Cli) -> Result<i32, String> {
    // The audit file (#694), for the server roles: a set but unwritable
    // `VTOP_AUDIT_LOG` stops the node here, naming the path, rather than
    // after it has served a command it could not record there.
    if matches!(
        cli.command,
        Command::Meta { .. } | Command::Data { .. } | Command::Node { .. }
    ) {
        vtop_observe::audit::init_file_sink_from_env().map_err(|e| e.to_string())?;
        // For the life of the process: a certificate that is near its end is
        // said again every day (#727).
        tokio::spawn(vtop_observe::certificates::remind_daily());
        tokio::spawn(vtop_observe::renewal::watch_files());
    }
    match cli.command {
        // The handler is installed only for the SERVER roles. A client
        // command (`produce`, `verify`, `replica-status`) keeps the default
        // signal disposition: swallowing SIGINT into a flag nothing observes
        // would leave a hung client killable only by SIGKILL.
        Command::Meta { config } => {
            meta_node::run(config::load(&config)?, shutdown_signal()).await?;
            Ok(0)
        }
        Command::Data { config } => {
            data_node::run(config::load(&config)?, shutdown_signal()).await?;
            Ok(0)
        }
        Command::Node { config } => {
            colocated::run(config::load(&config)?, shutdown_signal()).await?;
            Ok(0)
        }
        Command::SealActive { path } => {
            data_node::seal_active(&path).await?;
            Ok(0)
        }
        Command::Produce {
            client_config,
            addr,
            records,
            batch,
            value_bytes,
            first_sequence,
            durability,
            acked_file,
            rate,
            rate_anchor_unix_micros,
            ack_log,
            request_timeout_ms,
            history,
            fenced_probe,
        } => {
            let config = client::ClientConfig::load(&client_config)?;
            client::produce(
                &config,
                client::ProduceArgs {
                    addr,
                    records,
                    batch,
                    value_bytes,
                    first_sequence,
                    durability: parse_durability(&durability)?,
                    acked_file,
                    rate,
                    rate_anchor_unix_micros,
                    ack_log,
                    request_timeout_ms,
                    history,
                    fenced_probe,
                },
            )
            .await
        }
        Command::Verify {
            client_config,
            addr,
            expect_at_least,
            verify_content_through,
            max_offset_gaps,
            batch,
            value_bytes,
            dump,
            from_offset,
        } => {
            let config = client::ClientConfig::load(&client_config)?;
            client::verify(
                &config,
                client::VerifyArgs {
                    addr,
                    expect_at_least,
                    verify_content_through,
                    max_offset_gaps,
                    batch,
                    value_bytes,
                    dump,
                    from_offset,
                },
            )
            .await
        }
        Command::ReplicaStatus {
            client_config,
            addr,
            server_name,
        } => {
            let config = client::ClientConfig::load(&client_config)?;
            client::replica_status(config.replica_tls()?, &server_name, &addr, &config.range).await
        }
    }
}

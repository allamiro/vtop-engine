# Logs and auditing

Metrics show trends; logs explain what the engine decided; audit evidence
shows who changed state. This page covers the log format and levels, the
audit trail, and where the other evidence lives.

## Logs

Logs go to stderr. A line that cannot be written is dropped. A pipe or socket that is
full because its reader is stuck is another matter: the engine waits at the next line
until the reader goes on ([VtopEngineNotCycling](runbooks.md#vtopenginenotcycling)).

| Setting | Effect |
|---|---|
| `VTOP_LOG_FORMAT=json`, or `--json` | One JSON object per line, for a log pipeline. Otherwise human-readable text, also one line each: a control character in a value, such as a line break in a file name, is written as `\n` or `\u{1b}`. |
| `RUST_LOG` | The log filter. Wins over `--log-level`, which wins over `engine.log_level` (default `INFO`). |
| `VTOP_PANIC_MESSAGE=1` | A panic's line has the panic's message too, see below. |
| `RUST_BACKTRACE=1` | A panic leaves a second line with its backtrace, see below. |

Each step of a batch logs an event with its `batch_id`: `format_detected`,
`object_uploaded`, `manifest_uploaded`, `verification_passed` and
`source_committed`, then `batch_metrics` with sizes and per-stage timings. A
failure logs with the batch id beside it, for example
`source_commit_failed (will retry on recovery)`.

`batch_metrics` is logged once per committed batch, by `vtopctl run` and
`process-once` alike, with the same numbers `process-once` prints: `total_ms`
and the stage timings `compress_ms`, `checksum_ms`, `object_upload_ms`,
`manifest_upload_ms`, `verify_ms`, `commit_ms` (the source commit) and
`state_write_ms` (all ledger writes of the batch), in whole milliseconds, so a
stage faster than 1 ms reads `0`. The object's check is sent as soon as the
object is uploaded and runs while the manifest is written, so `verify_ms`
(the whole object check plus the manifest's) overlaps `manifest_upload_ms`,
and the stage timings can add up to more than `total_ms`. `object_reused=true`
means the object was already archived and verified, so `object_upload_ms` is
`0` and nothing was uploaded. The same stage timings feed `vtop_stage_duration_seconds{stage}` on
the [metrics endpoint](monitoring.md), which only `run` serves. A batch whose
source commit failed or is held back logs no `batch_metrics`; it stays
`VERIFIED` and logs why.

How to read the levels:

| Level | Means |
|---|---|
| `INFO` | A normal state change: startup settings, a batch committed, recovery's summary. |
| `WARN` | Degraded but safe. The engine refused, held back, retried or fell back, and no data is at risk. |
| `ERROR` | Data is at risk, or you must act: a batch failed verification, or a range cannot be read again. |

A panic is a defect of this program. It leaves one line, at `ERROR` and with the target
`vtop::panic`, whatever `RUST_LOG` says: `a thread panicked`, then the thread, the file and
the line. Before the log is set up the line begins with `error: ` instead. Please report it.
The panic's message is left out, because it can hold text from outside. With
`VTOP_PANIC_MESSAGE=1` in the environment the line has it as `panic_message`: without
secrets, with its line breaks escaped, and cut to 1 KiB.

With `RUST_BACKTRACE=1` a second line follows, `the backtrace of that panic`. Its field
`backtrace` has the functions, separated by ` | ` and cut so that the line stays below
12 KiB, and no message. From v0.13.0 on the released binaries keep the names of their
functions, so `1` names them; earlier ones show `<unknown>` for our own code. File and
line are there only in a build with debug info. `full` has every frame with its address.
All addresses move with each start of the process: within one release only the distances
between those of our own code stay the same. So report the whole line, with the version
and the platform.

A later line about the task that ended says `it panicked` and points here. Only
`RaftCore exited`, a line of the Raft library's own at `INFO`, still quotes the message,
escaped. A stack overflow, and a panic during another panic, end the process with a raw line
of Rust's own.

Batch ids, paths, topics and offsets appear in log fields, never in metric
labels, so the logs are where you find *which* batch a counter counted.

Secrets never appear in logs: credentials, connection strings and keys are
redacted, and for a secret taken from an environment variable only the
variable's name is printed
([security model §11](../SECURITY_MODEL.md#11-secret-redaction)).

The lab's optional stack ships logs with Grafana Alloy into Loki; see
[Metrics and alerts](monitoring.md#the-labs-grafana-stack).

## The audit trail

Every operator command that changes engine or cluster state writes an attributable
audit record (#694): who did it, when, from where, what changed and how it
ended, on the `vtop::audit` log target (which `RUST_LOG` cannot silence), in
the file `VTOP_AUDIT_LOG` names, and, for the ledger commands, in the state
store's hash-chained `audit_events` table. `prune-ledger`, `replay` and
`migrate` are refused when their attempt cannot be recorded. Read it with
`vtopctl audit list` and check the table with `vtopctl audit verify`; see
[Auditing](auditing.md).

The other evidence stays where it was:

| Where | What it records |
|---|---|
| **The state ledger** | Every batch's state, source range, object and manifest URIs and checksums, with `owner` (the engine's `engine.name`) and `created_at` / `updated_at` timestamps. `created_at` gives the order the rows were created in: after the host's clock was set back it runs ahead of the clock until the clock has passed the newest row ([Troubleshooting](troubleshooting.md#the-hosts-clock-was-set-back)). |
| **The metadata Raft log** (cluster plane) | Every cluster command and promotion. The admin endpoint authorizes each command by the caller's verified mTLS identity, and `meta.adminAuthorization` can restrict cluster-scoped commands to named certificate CNs. |
| **Manifests** | What was archived: each object's source range and checksum, pinned by version under `upload.require_object_versioning`, and MAC'd when `manifest_mac_key_env` or `manifest.mac` is set; with a keyring, each `0.4` manifest names its key, and the startup line names the active key id. |

Batch lifecycle events (seal, upload, verify, commit) are ordinary log lines
with their `batch_id`, not audit records: the engine's own work, not an
operator's command.

## OpenTelemetry

Built-in OpenTelemetry export (#683): a span per batch and per stage, metrics
over OTLP beside Prometheus, and trace ids in JSON logs, idle unless an OTLP
endpoint is set. An audit record written inside an exported span carries its
`trace_id` and `span_id`. See
[observability/README.md](https://github.com/allamiro/vtop-engine/blob/main/observability/README.md#opentelemetry).

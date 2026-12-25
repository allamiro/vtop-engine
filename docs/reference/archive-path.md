# The archive path: sources, manifest, verification, recovery, metrics

Reference for the engine's verify-before-commit pipeline. The normative rules
are in [VTOP_PROTOCOL_DRAFT.md](../VTOP_PROTOCOL_DRAFT.md); how the code is
laid out is in [ARCHITECTURE.md](../ARCHITECTURE.md).

## The commit rule and the batch lifecycle

The protocol's **commit rule**
([VTOP_PROTOCOL_DRAFT.md §13](../VTOP_PROTOCOL_DRAFT.md#13-commit-rule)):

```text
SOURCE_COMMITTED is forbidden until VERIFIED is true.
```

A source progress marker is never committed until the batch completes this
lifecycle:

```text
DISCOVERED → BATCHING → SEALED → COMPRESSED → CHECKSUMMED
  → OBJECT_UPLOADED → MANIFEST_UPLOADED → VERIFIED → SOURCE_COMMITTED
```

Failure can happen from any state, and leads back to batching:

```text
ANY_STATE → FAILED → REPLAY_REQUIRED → BATCHING
```

Only `VERIFIED → SOURCE_COMMITTED` reaches the commit. Transitions such as
`SEALED → SOURCE_COMMITTED`, `COMPRESSED → SOURCE_COMMITTED`,
`CHECKSUMMED → SOURCE_COMMITTED`, `OBJECT_UPLOADED → SOURCE_COMMITTED` and
`MANIFEST_UPLOADED → SOURCE_COMMITTED` are rejected by
[`crates/vtop-core/src/state_machine.rs`](../../crates/vtop-core/src/state_machine.rs)
([protocol §12](../VTOP_PROTOCOL_DRAFT.md#12-state-machine)). The diagram is
[`docs/assets/vtop-state-machine.png`](../assets/vtop-state-machine.png).

## Source modes

| Source mode | Progress marker | Behavior |
|---|---|---|
| **Kafka** | topic, partition, offset range | Uses a Kafka consumer with auto-commit disabled. Each batch contains records from one topic and one partition. Offsets are committed only after verification. |
| **File** | path, inode, byte range | Reads append-only files line-oriented, or whole-file for binary/compressed sources (`whole_file`). Partial trailing lines are not committed. Replay resumes from the last safe byte offset. A whole-file read archives the file as far as it has been written, and bytes added later go into further objects for the later ranges, so files should be dropped atomically (written elsewhere on the same filesystem, then renamed into place); a file larger than `batching.max_bytes` is refused. |
| **Syslog spool** | spool ID, byte range | Treats rsyslog or syslog-ng spool files as append-only inputs. External collectors own syslog delivery; VTOP owns batching, upload, verification, replay, and commit safety. |

A file source, and from v0.12.10 a syslog spool source, reads at most 4,096
files with new data in one pass, counting
the files whose batches are still buffered or in flight, and only while their
bytes, with the bytes buffered and in flight, fit in
`batching.max_concurrent_batches` times `batching.max_bytes`; it always reads
at least one. A read that returns no records (a file whose last line has no
newline yet, a whole file over `max_bytes`, a read that fails) gives its slot
back, and files are taken in the order their reads start. A batch that failed
and is read again from its file, renamed since, counts as any other read; in
v0.12 it did not, so after many files were rotated at once such reads could go
over the bound. Every pass still
looks over every matched file (a file found unchanged costs a `stat`, not a
read), and the files over the bound are read by later passes, starting where
the last pass stopped, so a backlog of many small files is archived a slice at
a time instead of being held in memory all at once. While files are left
for later passes, each pass seals the files it took in at once instead of
holding them for `batching.max_batch_age_seconds`; buffers that the pass went
on filling keep to their thresholds. The two sources have a budget each: with
both enabled, the engine can hold twice as much.

The process needs more memory than that budget: allow about 2.5 times
`max_concurrent_batches` times `max_bytes`, plus about 50 MB, and set the two
so that this fits in the memory the engine may use. The defaults multiply to
800 MiB, so with them it can need about 2 GiB. This was measured on the syslog
spool source with lines of 201 bytes; shorter lines cost more memory per byte,
and with both sources enabled the budget is double.

### Memory of a Kafka source

The engine has a buffer for each topic partition, and seals it at
`max_records`, `max_bytes` or `max_batch_age_seconds`. In releases up to v0.12
nothing bounds the buffers together: 500 partitions that each have 10 MB waiting
take 5 GB. From v0.13.0 all buffers and the batches in flight have one budget,
`max_concurrent_batches` times `max_bytes`, 800 MiB by default. A record counts with
its payload and 64 bytes more, so records without a payload count too.

- A read pass ends when the budget is used up. It goes over it by one record at most.
- At the budget the engine reads nothing more until an eighth of it is free. The
  consumer keeps its partitions and its positions for as long as that takes: the
  engine assigns partitions itself and is not a member of the group, so there is no
  rebalance.
- Meanwhile it seals the largest buffers early, until those that stay hold half the
  budget. Smaller buffers wait for their age. So objects are smaller while a backlog
  is drained: roughly the budget divided by the number of partitions with data.
- A WARN, `reading is held for memory`, says so with the bytes and the budget, again every
  10 minutes while it goes on, and an INFO line when it is over. `vtop_source_held_bytes`
  and `vtop_source_read_held` show both at any time.
- After an outage the windows that failed are read again as they were first cut, and not
  sealed before their end. If those alone fill the budget, as many as hold half of it are
  sealed as far as they were read, so a second object may be written for some bytes. One
  WARN, `replay_window_released`, gives their number.

This is not only about a backlog. Ordinary traffic fills the budget too when it brings more
than the budget within `max_batch_age_seconds`: with the defaults, more than 800 MiB in 60
seconds, 13 MiB/s. From there on the number of partitions sets a limit, because an object
holds about the budget divided by the partitions:

    MiB/s that can be archived = width x budget / partitions / seconds for one batch

If more than that arrives, the lag grows for good. Calculated, not measured, with the default
width of 8, the default budget, traffic spread evenly, and 0.5 seconds assumed for one small
batch (compress, upload, manifest, verify):

| Partitions with data | One object | Archived at most |
|---|---|---|
| 500 | 1.6 MiB | 26 MiB/s |
| 5,000 | 0.16 MiB | 2.6 MiB/s |

Take the seconds from `vtop_stage_duration_seconds` of your store. The budget is itself the
width times `max_bytes`, so twice `max_concurrent_batches` allows four times as much, and
twice `max_bytes` twice as much. Both cost that much memory. The other way is fewer
partitions for each engine.

`process-once` is not bounded this way. It makes one read pass, which ends after
`source_poll_wait_ms`.

The process needs more memory than the budget. The 2.5 times above holds here too, and
the Kafka client keeps a queue of its own beside it: up to 64 MiB, plus the answers on
their way from the brokers, at most 50 MiB from each as sent, and more once
decompressed. The client also keeps about 300 bytes for each record it has fetched, which
is in none of these numbers. That matters for very small records only: 50 MiB of
uncompressed 10-byte records are about 3 million, and take about 0.9 GB for each broker, also
while reading is held (calculated from the client's structures, not measured).
@@MEASURED@@

The file source, whole-file mode included, keeps up to 128 of the files it reads
open. One that is renamed to a name no pattern matches, or removed, is read to
its end that way by the engine that was reading it, before the file now at the
path; its disk space is freed a minute after that, or, if a batch of it is not
committed by then, up to an hour later. What is written to a file while no engine
runs, before it is renamed to such a name, is not archived; the next start says how
much that is, or that the file cannot be found, with the exceptions in the known
limitations. The spool source follows no spool: what is
unread at the rename is lost to the archive. **Have a pattern match the names
your files are rotated to.** A file renamed to such a name goes on where the
archive ends. A spool is read again from its start, and what was archived before
is archived again. [Known limitations](limitations.md#known-limitations) has
the details, measured shares for spools, and what v0.12.10 changed.

The spool source keeps no open file on a spool that is renamed away, so a pass
over a backlog gives a turn first to the spools it has read before, and at
least every second pass to one it has not read yet. The active spool goes
ahead of the spools not read yet once it has been read itself; at a first
start on a backlog it waits for its turn like any other.

### What a start archives at once

When `vtopctl run` starts, it seals what was waiting in each file and syslog
spool once it has read that file to its end, instead of holding it for
`batching.max_batch_age_seconds`. The age counts from when this process first
read a record, so without this every restart would delay what it finds by the
whole age, and an engine that is killed more often than that would archive
nothing that does not fill a batch.

A backlog larger than one batch is still cut by `max_records` and `max_bytes`,
and only its last part is sealed early. A batch that failed before the restart
is first [rebuilt as it was
cut](../ARCHITECTURE.md#13-crash-recovery--replay-algorithm), where that is
possible, and what follows it in the file is sealed once that batch has
committed. So while the store is down, the early batches of many restarts do
not add up. A file that could not be read at first is sealed when it can be.

These wait for the thresholds as usual: a file with nothing new at the start,
one that appears later, and everything written once the early batch is cut. So
does a `whole_file` source: a file that is still being written when the engine
starts should stay one object. Kafka sources do too: a poll does not say that a
partition has nothing more to read.

The cost is one object more at most, with its manifest, for each file with new
data at each start. While the store is down, each start tries the batch that
failed again, which adds a ledger row for each file, and one more for each
retry.

### `process-once` and backlogs

`vtopctl process-once` reads every file that is there when it starts once,
each up to `batching.max_records` and `batching.max_bytes`. Over a larger
backlog than one pass takes in it makes several: each later pass reads only
the files the one before left, once the batches of that one have settled, and
says how many at INFO. Files added meanwhile are left to the next run, so it
ends however fast they come. A batch that fails is reported and does not end
the run; its file is read again by the next run. A range that failed earlier
is read on until it is rebuilt whole, also when that takes several reads.
Stopped by a signal, it keeps what it has committed, and the next run goes on
from there. To drain, run it until it prints `no records available`, or use
`vtopctl run`. A loop needs a limit on its runs: that line does not come while something
is known to be left, for example while a transaction is open in a Kafka partition.

Rotate to names that the patterns match: such a file is read under its new name,
by this run or the next. With any other name, what was written to a file between
the last run and the rename is not archived, however small the run is. The next
run says so for a file: how many bytes of which file, if it is still in its
directory. For a syslog spool nothing says it. A large backlog adds to this. Over
several passes the last files are read long after the run listed them, and a file
renamed by then to a name that no pattern matches, before the run first opened
it, is not archived either. So do not run a large `process-once` over files that
are being rotated, unless the patterns match the new names or the writers are
stopped. `vtopctl run` has the same gap for the files of a backlog it has not
opened yet, and for every rename to such a name while it is stopped.

Both check for the files of a backlog. When a file left for a later pass has
been replaced or cut short by its turn, what is at the path now is read. The
file that was there is looked for by its inode among everything the patterns
match. If it is not found, the log names the path at WARN with that inode
(`changed before its turn to be read`), and `process-once` counts it as a source
that could not be read. To find the file, search for the inode (`find DIR -inum
N`), and add a pattern that matches its new name. In one pass 100 such files are
named at WARN and the rest at DEBUG. When nothing is at the path any more,
`process-once` counts it as a source that could not be read, also when the file
has a new name that the patterns match; the next run reads it there.

A file that was cut short is always named, also after a rotation by
`copytruncate` whose copy a pattern matches and which is archived from that
copy: the check cannot tell. Two cases are not detected: a file rewritten in
place that is no shorter than before, and a deleted file whose inode the
filesystem gave to a new file, under any name the patterns match, that is no
shorter.

For files and spools it prints that line only when every one it found was read
and none had anything new. Otherwise it prints what it could not do, and still
exits 0:

- How many sources could not be read. The log names each at WARN (`skipping
  this cycle`) with the reason.
- How many ranges that failed earlier their source would not give again, such
  as a file deleted since. The log names each at ERROR (`will not be
  re-read`). Every later run says so again: no run can archive them.
- How many ranges that failed earlier were read again only in part. No part of
  them is archived, and the next run reads them again from their start. For
  Kafka that can be enough: a partition that delivered nothing within
  `batching.source_poll_wait_ms` ends the read. If the next run stops there
  too, the WARN for that source in the log says why: if a record is longer than
  `batching.max_bytes`, set the limit back to what it was when the range
  failed. If there is no such WARN and the source is Kafka, raise
  `batching.source_poll_wait_ms`: the broker delivered nothing within it.
- How many files were left for the next run.
- From v0.12.10, how many sources hold more than one run reads of each: a file
  or spool larger than `batching.max_bytes`, or with more lines than
  `batching.max_records`, takes several runs.
- How many files were renamed to a name no pattern matches, or removed, while
  they held or may have held data that is not archived. The log names them at
  WARN, and says how to archive the rest.
- How many batches were not committed, each also printed with
  `committed=false`. The next run reads their ranges again if the source still
  has them.

These lines come last, after the batches. With `--json` they go to stderr, and
stdout stays an array of batches. If the run ends in an error, such as a state
store that refuses a write, it exits non-zero after it has tried every file,
and prints the batches that settled and these lines before the error; with
`--json` all of that goes to stderr and stdout is empty.

An empty array does not mean that nothing is left. When something is, the log
has one WARN event with the counts in `sources_not_read`, `files_left_behind`,
`ranges_not_handed_back`, `ranges_unfinished`, `partitions_waiting`,
`transactions_open`, `transactions_unknown`, `files_left`,
`sources_read_in_part` and `batches_not_committed`.

If stdout cannot be written, for example to a full disk, the run ends with `the
output could not be written` and exits 1. So does a run with `--json` that has
such lines for stderr and cannot write them there. The batches it committed stay
committed, and `vtopctl list-batches` has them. Run it again when the output can
be written: it does not archive those a second time, and it says again what it
still finds.

**Do not delete sources on the strength of that next run alone.** A file that was
renamed, before the run read it, to a name that no pattern matches is named only
once, so its line can be lost with the first run. Compare the files with the
ledger first. A script that deletes sources must also read these lines after every
run that exits 0: a run that could write them exits 0 whatever is left, also when
stderr goes to `/dev/null`.

It cannot report what its patterns do not reach, and prints `no records
available` all the same: a directory that the engine may not list or enter, a
link whose target is gone, a path whose metadata cannot be read (an I/O error,
a stale network mount), a share that is not mounted. A last line with no newline
yet is not archived either; it is named beside that line.

For Kafka the line says less: one poll got no record within
`batching.source_poll_wait_ms`. A slow broker looks the same. A partition left
out for now does not: `process-once` names it (`are not read yet`) instead of
printing the line, exits 0, and the log has a WARN with the reason. Nor can a
run that archived records tell whether the topic has more. Whether a topic is
drained is told by the lag of the consumer group
(`sources.kafka.consumer_group`), as
[`VtopSourceLagGrowing`](../operate/runbooks.md#vtopsourcelaggrowing) reads it.

## Format detection

When a stream does not explicitly define a format in
[`examples/streams.yaml`](../../examples/streams.yaml), the engine detects the
format per batch
([`crates/vtop-core/src/detect.rs`](../../crates/vtop-core/src/detect.rs)) and
records it in the manifest. A single engine can process different formats
across different streams (source A → CEF, source B → JSON Lines, source C →
syslog, source D → mixed batches).

| Format | Example output extension |
|---|---|
| CEF | `.cef.gz` |
| LEEF | `.leef.gz` |
| JSON | `.json.gz` |
| JSON Lines | `.jsonl.gz` |
| Syslog | `.syslog.gz` |
| Raw | `.raw.gz` |

## The manifest

The manifest is the transfer evidence record. It links the source type, source
name, source progress marker, object URI, object checksum, compression type,
detected format, batch metadata, and a reproducible manifest self-hash with
optional keyed-BLAKE3 authentication.

```json
{
  "protocol": "VTOP",
  "version": "0.3",
  "batch_id": "vtop-20260618T150000Z-app_events-p0-481000-482499-1a2b3c4d",
  "tenant": "default",
  "source_type": "kafka",
  "source_name": "app_events",
  "format": "cef",
  "compression": "gzip",
  "record_count": 1500,
  "source_progress": {
    "source_type": "kafka",
    "topic": "app_events",
    "partition": 0,
    "start_offset": 481000,
    "end_offset": 482499,
    "consumer_group": "vtop-engine"
  },
  "object": {
    "uri": "s3://telemetry-data/tenant=default/source=app_events/format=cef/year=2026/month=06/day=18/hour=15/vtop-....cef.gz",
    "size_bytes": 924822,
    "checksum_algorithm": "sha256",
    "checksum": "abc123..."
  },
  "manifest": {
    "uri": "s3://telemetry-data/.../vtop-....manifest.json",
    "sha256": "def456...",
    "mac": "0123abcd..."
  },
  "partitioning": {
    "path_template": "tenant={tenant}/source={source}/format={format}/year={yyyy}/month={mm}/day={dd}/hour={hh}",
    "resolved_prefix": "tenant=default/source=app_events/format=cef/year=2026/month=06/day=18/hour=15"
  },
  "upload_backend": "s3_native",
  "state": "manifest_uploaded",
  "verification_status": "not_verified",
  "created_at": "2026-06-18T15:00:02Z"
}
```

> [!NOTE]
> The manifest is written at `MANIFEST_UPLOADED`, before storage-side verification.
>
> The object is named by its source, range and content digest, plus the engine and inode for a file or spool range (`vtop-[<engine>-]<source>-<range>[-i<inode>]-<digest>`), so a replay that produces the same bytes resolves to the object already stored, and is never written over an object that does not verify (#626). The manifest is named by the per-attempt `batch_id`, whose trailing token is a random suffix. A replay in a later seal-time hour is sealed at the instant the failed attempt recorded, so it names the same key (v0.10.0). A replay over a source that grew since is re-read only up to the failed window's recorded end, so it rebuilds the same bytes (v0.10.0). A replay with different batch boundaries (a range that could not be rebuilt as cut), a later seal-time hour for a row from before v0.10.0, no checksum, or a command backend (`awscli`, `minio`, `s3cmd`) whose earlier object was not recorded or does not verify still writes a second object (a command backend adopts the object a failed attempt of the same window uploaded when its stored bytes verify, #773): see [ARCHITECTURE.md §13](../ARCHITECTURE.md) and the deterministic-naming rule of [VTOP_PROTOCOL_DRAFT.md §15.1](../VTOP_PROTOCOL_DRAFT.md#151-object-key).
>
> The authoritative post-verification state lives in the state store and can be queried with `vtopctl status` or `vtopctl list-batches --json`.
>
> This is a version `0.3` manifest, what `manifest.write_version: "0.3"` (deprecated from v0.12.0) writes and the default before v0.12.0. The default from v0.12.0 (#743) is `0.4`: the same document with `"version": "0.4"` and `"verification_plan": {"method": "store_checksum", "require_strong": true}`, the verification method configured for the backend and algorithm (`store_checksum` for `s3_native` with SHA-256, as here; `read_back` for the command backends), and the strong-verification policy. Every engine, `vtopctl scrub` and auditor of the archive must run v0.8.0 or later; v0.7.0 and earlier report `0.4` manifests as tampered. See [VTOP_PROTOCOL_DRAFT.md §11.2](../VTOP_PROTOCOL_DRAFT.md#112-field-reference).
>
> With `manifest.verification_receipts: true` (#671), `<batch_id>.receipt.json` sits beside the manifest once the batch is verified: what the ledger recorded about the verification (`"verification": {"class": "strong", "method": "read_back"}`), bound to the manifest's self-hash and signed like it. See [Verification receipts](../operate/verification-receipts.md).

The manifest self-hash is reproducible and detects accidental changes, but an
attacker able to rewrite the manifest can recompute it. Set
`manifest_mac_key_env` to the name of an environment variable containing a
32-byte hex key to add `manifest.mac`, a keyed BLAKE3 authenticator. Both
embedded values are blanked for canonicalization. The key itself is never
serialized. Enabling a key intentionally rejects older unsigned manifests;
verify the backlog before cutover. To rotate the key, configure a keyring
(`manifest.mac`, version 0.4 manifests only): a `0.4` manifest then names its
key in `manifest.mac_key_id`, and readers verify it with that key. See
[Rotate the manifest MAC key](../operate/manifest-key-rotation.md).

## Upload and verification

| Backend | Purpose | Verification level |
|---|---|---|
| native S3 | primary S3-compatible backend | service-computed SHA-256 or streamed BLAKE3 |
| AWS CLI | command-based backend | downloads and hashes stored content |
| s3cmd | command-based backend | downloads and hashes stored content |
| MinIO client | command-based backend | downloads and hashes stored content |
| LocalFS | local/air-gapped backend | streams stored files through the configured digest |
| mock | tests and local integration flow | hashes stored in-memory content |

> [!IMPORTANT]
> Strong verification is the default. A sidecar, ETag, or uploader-written user
> metadata is never accepted as proof of stored content.

The `awscli`, `s3cmd`, and `minio` compatibility backends are an explicit
opt-in. They require `upload.command_binary` to be an absolute path, verify the
tool's `--version` identity at startup, clear the child environment, and apply
wall-clock and captured-output limits. Add only the exact runtime variable
names the selected tool needs to `upload.command_env_allowlist`; values are
resolved at startup and are never serialized. Native `s3_native` does not
spawn an external process and does not use these settings.

## Replay and recovery

Recovery is designed around one rule: **unverified data must remain
replayable.**

| Crash point | Recovery action |
|---|---|
| before object upload | replay from source |
| after object upload but before verification | replay from source |
| after verification but before source commit | retry source commit |
| after source commit | batch is complete |

If verification fails, the batch goes to `FAILED` and source progress is not
committed. If the commit fails after verification, the batch stays `VERIFIED`
and recovery retries the source commit. The tests that hold this are
[`tests/integration_replay.rs`](../../tests/integration_replay.rs) and
[`tests/integration_state_recovery.rs`](../../tests/integration_state_recovery.rs).

## Metrics

VTOP emits structured per-batch metrics, for example:

```text
3 records, 114 B->80 B (1.43x, 29.8% saved) in 6 ms | 500 rec/s, 0.00 MiB/s up |
stages: compress=0ms checksum=0ms put_obj=0ms put_manifest=0ms verify=0ms commit=0ms
```

| Metric area | Examples |
|---|---|
| **Size and transfer** | uncompressed bytes, compressed bytes, compression ratio, percentage saved |
| **Latency** | compression, checksum, object upload, manifest upload, verification, commit |
| **Throughput** | records/sec, uncompressed MiB/sec, effective upload MiB/sec |

`vtopctl process-once --json` includes the full metrics object per batch.
Prometheus metrics are exported by the engine at `/metrics` when
`VTOP_METRICS_ADDR` is set. OpenTelemetry export is built in and idle until
`OTEL_EXPORTER_OTLP_ENDPOINT` is set: then each batch is a trace (a `batch`
span with a child per step), the same metrics go over OTLP, and the JSON log
lines carry the trace id; the
[OpenTelemetry section](../../observability/README.md#opentelemetry) lists every
variable, message and guarantee. See [observability/](../../observability/) for
the optional Grafana LGTM stack (Alloy + Mimir/Loki/Tempo) and dashboards, and
[`crates/vtop-core/src/metrics.rs`](../../crates/vtop-core/src/metrics.rs) for
the implementation.

# Troubleshooting

Start with the message. Each entry below quotes the text the engine, the
entrypoint or the chart prints. Build and library-loading errors are on
[Build from source](../install/from-source.md#troubleshooting).

## The engine will not start

| Message | Cause and fix |
|---|---|
| ``missing field `batching` `` (or another section) | `engine`, `batching`, `compression`, `sources` and `upload` must all be present; `batching: {}` and `compression: {}` take every default. See the [reference](../configure/reference.md#top-level). |
| `another VTOP engine already holds ... multi-instance operation is UNSUPPORTED` | A second engine on this host uses the same state store or work directory. Run one engine per ledger. Read-only commands (`status`, `audit-coverage`, `scrub`) take no lock. |
| `endpoint_url ... is plaintext http:// while verify_tls is true` | `upload.verify_tls` is on by default and refuses plaintext. Use an `https://` endpoint. Only for a lab, set `verify_tls: false` (or `VTOP_S3_VERIFY_TLS=false`). |
| `postgres:// state store requires a build with --features postgres` | The release binaries, and images before v0.11.0, have no PostgreSQL support. Use the v0.11.0 or later image, or build `vtopctl` with `--features postgres`. |
| `PostgreSQL engine.state_store URLs must be loaded from a secret reference` | Move the URL out of the config: `state_store: { env: VTOP_STATE_STORE }` or `{ file: /run/secrets/vtop-state-store }`. |
| `kafka.enable_auto_commit MUST be false` | Remove the key or set it to `false`. The engine commits offsets itself, after verification. |
| `kafka.bootstrap_servers must not be empty when kafka is enabled` | List at least one broker. |
| `upload.command_binary must be an explicit absolute path for the ... backend` | The `awscli`, `s3cmd` and `minio` backends never search PATH. Give the client's absolute path. |
| `localfs backend requires upload.local_path` | Set `upload.local_path`. |
| `stream "...": checksum.algorithm is none but upload.require_strong_verification is true` | A stream cannot lower the global verification floor. Use `sha256` or `blake3` for that stream. |
| `vtop-engine: /data/work is not writable by uid 10001; fix the volume ownership` | Container image only. The data volume is owned by root; see [Container image](../install/container.md#run-the-engine). |

## The engine starts, but not as configured

- **A setting seems to have no effect.** Most config sections ignore keys they
  do not know, so a misspelled key falls back to its default. Run
  `vtopctl validate --config config.yaml --print-effective` and compare.
- **A warning about size-only verification at startup.** It begins
  `upload.require_strong_verification is false`. The engine is accepting
  same-size corruption. Set `upload.require_strong_verification: true` unless
  this is a lab.
- **A `streams.yaml` entry is ignored.** It must sit in the same directory as
  the `config.yaml` you pass. If two entries share a `source_name`, only the
  first applies, and `validate` warns about the other.

## Data is not moving, or is missing

| Signal | Meaning |
|---|---|
| `vtop_verification_failures_total` rising | Stored copies fail verification, so nothing commits and the data stays in the source. Check the object store and the batch's WARN lines. |
| `vtop_source_read_errors_total` rising, or `process-once` prints `source(s) could not be read` | A source cannot be read. The WARN line `source read failed; skipping this cycle` names it and the reason, and it is tried again on every pass. |
| `process-once` prints `range(s) that failed earlier could not be read again` | A batch failed, and its source no longer has the range: the file was deleted, truncated or replaced since. The ERROR line that ends in `will not be re-read` names it. `vtopctl list-batches` shows the batch, which is not archived. Restore the file if you have it, or accept the loss; every run says so until then. |
| `process-once` prints `range(s) that failed earlier were read again only in part` | A batch failed, and its range cannot be read to its end now, so it is not archived. The next run reads it again from its start, which is enough when a Kafka partition was only slow. If it stops there too, repeating the command does not help: the WARN line `source read failed; skipping this cycle` for that source says why. If a record is longer than `batching.max_bytes`, set the limit back to what it was when the range failed. If there is no such WARN and the source is Kafka, the broker delivered nothing in time: raise `batching.source_poll_wait_ms`. |
| The log says `a file changed before its turn to be read` | A file waiting for its turn in a large backlog was renamed, cut short or removed. If it was not found under a name a source pattern matches, what it held is not archived: look for the inode in the line under a new name (`find DIR -inum N`), and add a pattern that matches the names files are rotated to. If it was cut short (`copytruncate`), what was cut is archived only from a copy that a pattern matches; the line comes in either case. |
| `vtop_retention_lost_records_total` rising | Kafka retention deleted records before the engine read them. They cannot be archived. Raise the topic's retention above the engine's worst-case lag. |
| `vtop_source_replay_refused_total` rising | A failed range could not be re-read from its source, for example a file rotated away and removed. The path is in the ERROR line beside it. |
| `vtop_recovery_held_total{reason="ledger_write_failed"}` above zero | At startup the state store refused recovery's replay decision for a range. The range was held, not lost: it is read again with the ranges above it, which are archived twice. Fix the state store (disk, permissions, connectivity); the next start resolves the old rows. The batch id is in the ERROR line beside it. |
| `vtop_upload_throttled_total` rising | The object store is throttling. Consider `batching.adaptive_width.enabled`. |
| `vtopctl audit-coverage` exits non-zero | A hole in the archive. See [Scrub and coverage audit](scrub-and-audit.md). |

`vtopctl status` and `vtopctl list-batches --json` show where each batch is in
its lifecycle. `vtopctl replay --batch-id <id>` runs recovery for one batch.

`status` counts the ledger at one instant. `list-batches` prints a large ledger
as it reads it, 500 rows at a time, newest first: the batches are those of the
moment it started, each in the state it had when its page was read, and one
that a prune deleted before that is left out. If it fails partway it prints the
error on stderr and exits non-zero, and what it wrote with `--json` is not
valid JSON. Check the exit status before you use the output.

## Stopping

- **`shutdown flush incomplete`, exit 1.** The engine could not archive
  everything it had buffered. Nothing is lost: source progress was not
  committed for those batches, so the next start reads them again.
- **The stop hangs.** The flush is waiting on an unreachable object store. A
  second SIGINT or SIGTERM abandons it and exits 1, safely. Give the service
  manager a longer stop timeout next time. See
  [Stopping `vtopctl run`](../reference/cli.md#stopping-vtopctl-run).

## A range without a leader after its node restarted

A data node was killed or lost power, came back on its own disk, and the range
still has no leader. The node logs one WARN line again and again, with this
message and this error:

```text
refusing to expose the boundary this round: its transition record could not be written first, and a boundary metadata does not hold cannot floor the next promotion (#449)
error=metadata refused the promotion report (Rejected(InvalidTransition("epoch <N> is already recorded as established; an established transition is final"))); the transition stays as it was
```

Read the lease:

```bash
vtopctl meta range-lease --config <meta client yaml> \
  --topic-uuid <topic uuid> --range-uuid <range uuid>
```

**It prints a time after `expires_at_ms=`.** Wait. The lease runs out, after about
two lease durations (15 seconds each by default), and a replica leads at a new
epoch.

**It prints `expires_at_ms=never`.** This is an *administrative lease*: an
operator's program gave the range to this node, with no end. `vtopctl`
has no command for that. The node does not lead again by itself, and no other
replica may take over. This holds up to v0.12.5 and on `main`. It was read in
the code, not run.

- **Cause.** The restarted node reports its promotion a second time, metadata
  keeps the first report and refuses the second, and the epoch never changes
  because this lease never runs out.
- **What to do.** Stop that data node in the normal way (SIGTERM, not a kill) and
  wait until it has ended. On the way out it gives the lease back and logs
  `range lease released for shutdown`. Then start it on the same disk. The
  range now has an ordinary lease that any of its replicas can take. If it must
  stay on this node, grant the administrative lease again with the program that
  granted it.
- **If the log says `lease release refused` or `lease release failed` instead**,
  this lease does not run out, whatever the line says. Metadata was not
  reachable, or it is below feature level 9 and allows only operators to
  release a lease. Release it, or grant it again, with the program that granted
  it. The same is needed when the node does not come back at all.

An orderly stop of a healthy node gives an administrative lease back too. So do
not count on such a lease to keep a range on one node across restarts.

## Cluster plane on Kubernetes

| Symptom | Cause and fix |
|---|---|
| `helm template` fails with `... is required` | An identity or Secret name has no value. The chart never defaults them; the message names the value. |
| Pods restart once or twice on a fresh install | A node exits when a peer's name does not resolve yet. It settles within about a minute. Do not loosen the probes. |
| Every pod stays not ready under `data.topology: replicated` | Expected until `vtopctl meta init` has run and the topic, range and node registrations exist. Bootstrap first. |
| `vtopctl meta` fails during the TLS handshake | Port-forward a specific pod, not the Service, and set `server_name` in `admin.yaml` to that pod's headless FQDN; the default `localhost` never matches. |
| A pod reports `503 not ready: <reason>` on `/readyz` | Read the reason. A fenced lease holder going not ready is correct: it must refuse writes. |

See [Kubernetes with Helm](../deploy/kubernetes.md) and the
[chart README](../../helm/vtop/README.md).

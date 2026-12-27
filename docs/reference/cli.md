# The `vtopctl` CLI

The CLI binary is `vtopctl`. From a source checkout, `cargo run -p vtop-cli --`
runs it.

```bash
# Check a config without contacting anything. Exits non-zero only for an
# invalid config; a risky opt-out is printed as a WARNING and still passes.
cargo run -p vtop-cli -- validate \
  --config examples/config.yaml

# The same, and also fail on a key the engine would silently ignore.
cargo run -p vtop-cli -- validate \
  --config examples/config.yaml --strict

cargo run -p vtop-cli -- run \
  --config examples/config.yaml

cargo run -p vtop-cli -- discover \
  --config examples/config.yaml

cargo run -p vtop-cli -- process-once \
  --source kafka \
  --config examples/config.yaml

cargo run -p vtop-cli -- process-once \
  --source file \
  --config examples/config.yaml

cargo run -p vtop-cli -- replay \
  --config examples/config.yaml

cargo run -p vtop-cli -- status \
  --config examples/config.yaml

cargo run -p vtop-cli -- list-batches \
  --config examples/config.yaml \
  --json

# The batches that failed, with their source, range and error.
cargo run -p vtop-cli -- list-batches \
  --state failed,replay_required \
  --config examples/config.yaml

cargo run -p vtop-cli -- verify-manifest \
  --manifest s3://telemetry-data/.../batch.manifest.json \
  --config examples/config.yaml

# PostgreSQL only: run once with the privileged migration secret before the
# engine starts with its DML-only runtime secret.
cargo run -p vtop-cli --features postgres -- migrate \
  --config examples/config.yaml
```

Common CLI behavior:

| Option | Purpose |
|---|---|
| `--json` | machine-readable output |
| `--log-level` | runtime log level |
| non-zero exit | command failure |
| secret-safe output | commands should not print credentials |

## Stopping `vtopctl run`

On Unix, SIGINT (Ctrl-C) and SIGTERM (`docker stop`, a Kubernetes pod
termination, `systemctl stop`) are both orderly stops; on Windows the orderly
stop is Ctrl-C (SIGTERM is not handled there). The engine finishes the source
pass in progress (it never cuts a batch off mid-way, and skips the rest of
that cycle), force-flushes every buffered batch through upload, verification
and source commit, logs `shutdown flush complete`, and exits 0. If the flush
cannot archive what the engine had buffered (a batch fails verification, or a
source pass fails), it still tries every source type, then logs
`shutdown flush incomplete` and exits 1. A source that cannot be read during
the flush does not count: its unread data was never taken from the source,
and the next start reads it, like data that arrives after the flush.

Send the signal once and wait: a SECOND signal while that flush runs abandons
it and exits 1. That is the way out of a flush stuck on an unreachable object
store, and it is no worse than SIGKILL — source progress is only committed
after a batch verifies, so the next start recovers or re-reads whatever the
flush did not finish. Only a signal sent after the flush begins counts as the
second: any signals already queued when the engine observes the first, of
either kind, count as that one stop. A signal that arrives during startup
recovery is honoured before any processing starts. Give the engine's
termination grace period enough time for one source pass plus one flush.

## Checking the archive for holes

```bash
vtopctl audit-coverage --config /etc/vtop/config.yaml
```

It reads the ledger and the prune digests, takes no lock, and can run beside the
engine. When it finds a hole it names it and exits 1. A `gap` line of a Kafka partition
is no failure. The flags and what the audit can judge are in [Coverage audit](../operate/scrub-and-audit.md#coverage-audit).
What to do about a `hole` of a Kafka partition is in
[Troubleshooting](../operate/troubleshooting.md#kafka-records-that-are-missing-from-the-archive).

## Comparing two replicas of a range

`vtopctl segment compare DIR_A DIR_B` reads the data directories of two replicas and lists
the records that only one of them has. It changes nothing and takes no config. The exit code is 0
only if either directory can go without losing a record, provided that nothing has them open: the
output says `NOT CHECKED` if the command could not see that. It is 7 if the logs differ or one has
records that were not compared, 3 if not everything could be read, 2 for wrong arguments or
directories that are not two replicas of one range, and 1 if the result could not be printed. **Two sound replicas often give 7,** because retention deletes old records on
each of them by itself: one then has older records that the other does not have.
[Compare two replicas](../operate/compare-replicas.md) explains the output.

## PostgreSQL migrations

PostgreSQL schema changes are never run by normal engine startup. Use a
separate migration identity for `vtopctl migrate`, then give the runtime role
only schema `USAGE` and `SELECT, INSERT, UPDATE` on `batches`. See
[PostgreSQL deployment](../POSTGRES_DEPLOYMENT.md).

## SQLite migrations

The engine creates a new SQLite ledger, and brings an existing one up to date
when it opens it, with changes older releases can still read (a nullable
column, a new table). A change an older release could misread is a one-way
step: the release that brings one says so in its notes, and only
`vtopctl migrate --config <path>` takes it. Until then the engine refuses to
start on that ledger, names the command, and changes nothing. After the step,
an older release refuses the file, so back the ledger up first: going back
means restoring that backup. No release has taken a one-way step on the
SQLite ledger yet; its schema version is 1 (`PRAGMA user_version`).

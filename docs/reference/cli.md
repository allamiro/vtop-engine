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
  --batch-id <batch_id> \
  --config examples/config.yaml

cargo run -p vtop-cli -- status \
  --config examples/config.yaml

cargo run -p vtop-cli -- list-batches \
  --config examples/config.yaml \
  --json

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
recovery is honoured before any processing starts. From v0.12.13, one that
arrives while recovery checks changed syslog spools is honoured after the check
in progress, before recovery has decided anything: the engine exits 0, and the
next start begins these checks again. A start that is stopped or killed before
they are all done has got nothing done, so let one run through. Recovery of the
engine's other sources waits for that start too. One that arrives while a pass
checks spools ends the check it finds: the engine reads nothing of the spools
that are left, flushes what it has read of the others and exits, and the next
start checks the rest.

Give the engine's termination grace period enough time for one source pass plus
one flush. A pass takes in up to `batching.max_concurrent_batches` x
`batching.max_bytes`. Up to that much can be left to compress and upload when
the stop comes: a safe value is those bytes divided by what one core compresses
in a second, plus the time their upload takes. At the defaults (8 x 100 MiB)
and about 27 MiB/s, measured with gzip level 6 on a hosted runner, that is 30 s
and the upload. Docker's default of 10 s can be too short. A stop that is cut
off loses nothing, but the next start does that pass again.

## Checking the archive for holes

```bash
vtopctl audit-coverage --config /etc/vtop/config.yaml
```

It reads the ledger and the prune digests, takes no lock, and can run beside the
engine. When it finds a hole it names it and exits 1. A `gap` line of a Kafka partition
is no failure. The flags and what the audit can judge are in [Coverage audit](../operate/scrub-and-audit.md#coverage-audit).
What to do about a `hole` of a Kafka partition is in
[Troubleshooting](../operate/troubleshooting.md#kafka-records-that-are-missing-from-the-archive).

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

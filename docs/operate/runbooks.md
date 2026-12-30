# Alert runbooks

One section per alert in
[`observability/prometheus/vtop-rules.yaml`](../../observability/prometheus/vtop-rules.yaml).
Each alert's `runbook_url` points at its section here, and
`scripts/check-alert-runbooks.py` fails CI when an alert has no section, a
link points at a heading that does not exist, or a section names an alert that
does not. How to load the rules, and what each objective is, is on
[Metrics and alerts](monitoring.md#alerts) and [Service level objectives](slos.md).

Severity `page` means data is missing, at risk, or not being archived.
Severity `ticket` means degraded or misconfigured, for working hours.

Every engine counter is per process and starts at zero when the engine
restarts. Each alert carries the series' own labels: `instance` names the
engine, and `tenant`, `source_type` and `format` the stream, where the metric
has them. The alerts about a range keep `job`, and the `namespace` that the
Prometheus Operator sets. Two clusters that one Prometheus scrapes need to
differ in one of them, or a healthy one can hide the other.

**Before you start or restart a data node, for any alert below, make sure it has
the disk it had.** A replica whose disk was lost, replaced or restored from a
copy starts without records it acknowledged. An election can still count its
answer, and the cluster can lose acknowledged records. Do not start it: follow
[A replica's disk was lost or replaced](lost-replica-disk.md). On Kubernetes the
StatefulSet starts the pod again by itself, so that page has
[steps of its own](lost-replica-disk.md#on-kubernetes-the-helm-chart) for it.

## VtopVerificationFailures

**What it means.** A batch's stored object or manifest did not match what the
engine uploaded (size or checksum), or, under the
[S3 Object Lock profile](../OBJECT_LOCK_DEPLOYMENT.md), the stored copy did
not carry the retention asked for. This is the check behind the
commit rule: a batch is committed only after it passes.

**What the engine already did.** The batch was not committed. It was marked
`FAILED`, its range was handed back to the source and marked
`REPLAY_REQUIRED`, and it will be read and uploaded again. Its data is still in
the source. The ERROR line `batch failed` carries the batch id and which check
failed (`object verification failed`, `manifest verification failed`), and an
Object Lock failure is also an `object_lock_check_failed` event.

**What to check.**

- The engine's log lines for the batch id (the ERROR line `batch failed`
  carries it). `vtopctl list-batches --config <file>` lists every batch's
  state, record count and source but not its id; `vtopctl --json list-batches
  --config <file>` adds each batch's `batch_id` and `object_uri`. On a large
  ledger, filter it (`| jq '.[] | select(.state == "failed")'`).
- The object store: is it healthy, is something else writing to the bucket,
  does it return the bytes it was given?
- Whether the failure repeats for the same stream (the alert's labels) or
  across all of them.

**What to do.** Fix the store or whatever rewrites objects in the bucket. Then
run [`vtopctl scrub`](scrub-and-audit.md#scrub) to confirm what is stored
verifies: a full pass, or `--sample N` for a spot check (`scrub` has no time
range; `--limit` with `--cursor-file` walks the archive a slice at a time). A
replay writes the batch again; nothing has to be re-sent by hand. The steps, and what the drill measured, are in
[Disaster recovery](disaster-recovery.md#verification-fails).

**When it is safe to ignore.** Never on a production archive. One failure
that the replay then verifies still means the store returned something other
than what was written once; find out why.

## VtopNoCommits

**What it means.** The engine has had batches accumulating in memory
(`vtop_inflight_batches` above zero) for the last 30 minutes and has committed
none (`vtop_commits_total` flat, or absent since the engine started). Nothing
is being archived and source progress is not moving.

**What the engine already did.** Nothing specific: this alert reads a symptom.
The cause is usually also counted somewhere else (verification failures,
throttles, failed batches) and logged.

**What to check.**

- `vtopctl status --config <file>` and `vtopctl list-batches --config <file>`:
  where batches stop (sealed, uploaded, verified).
- The engine's WARN and ERROR lines.
- `vtop_failed_total`, `vtop_verification_failures_total`,
  `vtop_upload_throttled_total` and `vtop_stage_duration_seconds{stage}`: which
  stage is failing or slow. A slow `state_write` stage points at the state
  store.
- See [Data is not moving, or is missing](troubleshooting.md#data-is-not-moving-or-is-missing).

**What to do.** Fix the stage that is failing: the object store, its
credentials, the state store, or the network between them. Restarting the
engine does not lose data (recovery re-checks what was in flight) but does
not fix a broken dependency either.

**When it is safe to ignore.** When the engine is deliberately paused against
a store you have taken down for maintenance, and the alert is silenced for
that window. An idle source does not fire this alert: with nothing arriving,
`vtop_inflight_batches` stays at zero.

## VtopReplayRateSpike

**What it means.** Batches of one stream are being marked `REPLAY_REQUIRED`
and re-read from the source faster than about 9 in 15 minutes and more than
three times that stream's rate over the 6 hours before. Replays are how the
engine recovers from a failed batch, so a steady trickle is normal; a jump
means something started failing.

**What the engine already did.** Each failed batch was handed back to its
source and read again. Nothing is lost while the source still holds the data.

**What to check.**

- `vtop_failed_total` and `vtop_verification_failures_total` for the same
  stream, and the engine's WARN lines for why the batches failed (upload
  errors, verification, Object Lock checks, the state store).
- `vtop_upload_throttled_total`: a store asking for less concurrency.
- For a Kafka source, whether the replays keep up with retention
  (`vtop_retention_lost_records_total`).

**What to do.** Fix the cause the log lines name. If the store is throttling,
lower `batching.max_concurrent_batches` or turn on
`batching.adaptive_width.enabled` (see the
[config reference](../configure/reference.md#batching)).

**When it is safe to ignore.** Right after an outage of the object store,
while the backlog it caused is replayed, provided the rate falls back once the
store is healthy.

## VtopSourceLagGrowing

**What it means.** The Kafka consumer-group lag of the engine's group
(`consumergroup="vtop-engine"`, the default `sources.kafka.consumer_group`)
has risen on a topic for 30 minutes: the engine reads more slowly than the
topic is written. Partitions are summed per exporter, so the alert's
`instance` (the kafka-exporter) names the Kafka cluster, and a cluster whose
lag falls does not hide one whose lag rises.

The engine has no lag metric of its own. This alert reads
`kafka_consumergroup_lag` from
[kafka-exporter](https://github.com/danielqsj/kafka_exporter), which the lab
runs in `docker-compose.observability.yml`. Without that exporter (or one that
exports the same series) the alert never fires. If your sources use another
consumer group, change the matcher in the rule.

**What the engine already did.** Nothing: it keeps reading as fast as its
pipeline allows.

**What to check.**

- Upload throughput: `vtop_bytes_out_total`, `vtop_upload_width`,
  `vtop_upload_throttled_total`, and `vtop_stage_duration_seconds{stage}` for
  the slowest stage.
- Whether batches are failing and being replayed (`VtopReplayRateSpike`).
- Whether single partitions stand still while others move on. A partition without an
  offset is not in this alert at all:
  [partitions that wait behind a backlog](troubleshooting.md#kafka-partitions-that-wait-behind-a-backlog).
- The topic's retention against the current lag: when lag reaches retention,
  records are deleted before they are read (`VtopRetentionLoss`).

**What to do.** Remove the bottleneck (store throttling, a slow stage), raise
`batching.max_concurrent_batches`, or run more engines over separate streams.
Raise the topic's retention until the lag is back under control.

**When it is safe to ignore.** During a planned backfill or burst that the
engine is known to catch up on, with retention well above the lag.

## VtopSizeOnlyVerification

**What it means.** The engine started with
`upload.require_strong_verification: false`. Verification then compares sizes
only, so a stored object of the right size but the wrong content is committed.

**What the engine already did.** It warned at startup and `vtopctl validate`
warns about the same setting. Every batch it accepts this way is counted in
`vtop_verification_backend_limited_total`.

**What to check.** The config the engine runs with (`vtopctl validate --config
<file> --print-effective`, see [Effective settings](../configure/print-effective.md)),
and whether the backend and checksum algorithm can verify strongly.

**What to do.** Set `upload.require_strong_verification: true` with a backend
and checksum that can hash the stored bytes (see the
[config reference](../configure/reference.md#upload)), then restart the engine.
Run [`vtopctl scrub`](scrub-and-audit.md#scrub) over what was archived while it
was off.

**When it is safe to ignore.** In a lab, or where the deployment has
recorded why size-only checks are acceptable. Silence it with that reason.

## VtopObjectLockCheckFailed

**What it means.** With `upload.object_lock` set, a written or reused object
or manifest was not under the retention asked for (`result` is `missing`,
`mode_mismatch`, `too_short` or `legal_hold_missing`), its retention could not
be read (`error`), or its bucket has no Object Lock (`bucket_not_locked`).

**What the engine already did.** The batch failed and will be replayed. A
missing, shorter, other-mode or hold-less lock is also counted in
`vtop_verification_failures_total`. The ERROR line is an
`object_lock_check_failed` or `object_lock_bucket_refused` event with the
batch id, the object and the result.

**What to check and what to do.** The table in
[S3 Object Lock: what the engine says](../OBJECT_LOCK_DEPLOYMENT.md#what-the-engine-says)
gives each message and its fix: the bucket's Object Lock configuration, and the
credentials' `s3:PutObjectRetention` and `s3:GetObjectRetention` permissions.
A replay no longer stalls on an object already archived without the lock
asked for (#709): it writes a fresh locked object instead, which
[VtopObjectLockFallback](#vtopobjectlockfallback) reports.

**When it is safe to ignore.** Never under a compliance requirement: until it
is fixed, batches of that tenant are not archived under retention.

## VtopObjectLockFallback

**What it means.** With `upload.object_lock` set, a replay found the object
already archived for its range under its derived key, holding the batch's
bytes, but not locked as configured: it has no lock (`fallback_unlocked`: it
was stored before the profile was enabled, or by a store that dropped the lock
headers), a lock in the other mode (`fallback_lock_mode`), or no legal hold
while `legal_hold: true` (`fallback_hold_missing`). Or (`lock_withheld`) the
fresh object this engine wrote for the same range moments ago is not usable
either, which means the store is not keeping the lock it is asked for.

**What the engine already did.** For a `fallback_*` decision it wrote the
batch as a fresh object under its attempt key, under the configured lock, and
committed it only once that lock was read back on the exact version written.
The old object was left as it is: not written over, deleted or re-locked. For
`lock_withheld` it wrote nothing, failed the batch and will replay it; after
five minutes a replay writes one more fresh object. The WARN line is an
`object_key_fallback` event with the batch id, the old `key`, the new
`fallback_key`, the `reason` and a `suppressed` count (at most one a minute
per source and decision). An ended lock (`fallback_lock_elapsed`) does the
same but does not fire this alert: it is storage cost, not a finding.

**What to check.** Whether objects were archived before the profile was
enabled (expected once per such range), the bucket's default retention and
Object Lock configuration, and that the store keeps the retention and legal
hold it is sent. [`vtopctl scrub --check-retention`](scrub-and-audit.md)
lists every committed object whose lock is missing, short or in the other
mode.

**What to do.** For `fallback_unlocked` on objects from before the profile:
nothing; each range moves to a locked object on its next replay. For
`fallback_lock_mode`, `fallback_hold_missing` or `lock_withheld`: fix the
store or the bucket so that it keeps the lock as configured (see
[S3 Object Lock: what the engine says](../OBJECT_LOCK_DEPLOYMENT.md#what-the-engine-says)).
The old objects can be retired by your own retention process once their
ranges are committed elsewhere.

**When it is safe to ignore.** Right after enabling the profile on a bucket
that already holds archived objects, while the replays of those ranges move
them to locked objects.

## VtopRetentionLoss

**What it means.** A Kafka source found that the broker's retention removed
records the engine had not read yet. Those records were never read, never
manifested and never verified, and will never be archived.

**What the engine already did.** It counted the gap in
`vtop_retention_lost_records_total`, moved to the oldest offset still on the
broker, and logged a WARN naming the topic and partition (*retention removed
records this source had not read*). It cannot recover them. See
[retention loss](../../observability/README.md#retention-loss).

**What to check.** The WARN line for the topic, partition and offsets; the
consumer lag against the topic's `retention.ms` (`VtopSourceLagGrowing`); why
the engine fell behind. If only some partitions of a topic lost records, others
can have lost some without being counted: see
[Kafka partitions that wait behind a backlog](troubleshooting.md#kafka-partitions-that-wait-behind-a-backlog).

**What to do.** Record the loss (topic, partition, offset range, time) for
whoever relies on the archive. Raise the topic's retention above the engine's
worst-case lag, and fix what made the engine fall behind.

**When it is safe to ignore.** Never. The data is gone; the alert is the
notice.

## VtopSourceReplayRefused

**What it means.** A batch failed and its source refused to hand the range
back for re-reading, or refused the re-read. For a file source: the file was
truncated, replaced or rewritten in place, or rotated away and then removed,
compressed or truncated before the re-read. For a Kafka source: the topic was
deleted and created again before the re-read
([VtopKafkaTopicRecreated](#vtopkafkatopicrecreated)). That range is missing from
the archive. The one exception is a Kafka range named at a start: see the check
below.

**What the engine already did.** It counted the range in
`vtop_source_replay_refused_total` and logged an ERROR with the path or topic. It did
not archive anything in place of the missing range.

**What to check.** The ERROR lines: one for each range, with the topic or path and
`range`. For a file, whole-file or syslog spool source they are the sure sign:
[`vtopctl audit-coverage`](scrub-and-audit.md#coverage-audit) does not always
show the range as lost. For Kafka, the audit decides, with one exception: if the
WARN line `the brokers do not agree on the id of the kafka topic` follows the ERROR
line, go by the ERROR line, because the audit can then pass over the range. A line at
a start, `was not archived, and its topic was deleted and recreated since`, can name a range that a
later batch had archived; the audit lists as a `hole` only what is missing. A file
that is removed, replaced or cut short after its range was handed back, and before it is read again, can be
missed while the engine runs. The next start then logs the line and counts the range,
unless it takes the new content for the old ([known limitations](../reference/limitations.md)).

- For a Kafka topic that was deleted and created again it reports a `hole`, once
  the ledger shows that the topic is gone.
- For a file, whole-file or syslog spool source it reports a `hole` only if a later
  range of the same file was archived. A range at the end of what was archived of a
  file is listed as `pending`, and a file of which nothing was archived is not
  listed. The audit then passes, although the file is gone and nothing will read
  the range again. `vtopctl list-batches` still shows the batch as `FAILED` or
  `REPLAY_REQUIRED`, and each start of the engine repeats the ERROR line.

**What to do.** Recover the range from another copy of the source data if one
exists. For a file that was copied and truncated (`copytruncate`), that is the copy.
If a pattern matches it, the engine archives it, range included, unless the line
`it is a copy of the file archived under` says that the copy is resumed above the range.
v0.12.0 to v0.12.13 could do that ([Limitations](../reference/limitations.md)). While the
copy exists, take the range out of it and have it archived as a file of its own. For a
range from byte 40 up to, but not including, byte 80:

```bash
FROM=40 TO=80
tail -c +$((FROM + 1)) /var/log/app/app.log.1 | head -c $((TO - FROM)) > /var/log/app/part.tmp
mv /var/log/app/part.tmp /var/log/app/app.log.recovered-1
```

The first name must not match a pattern of the source. The second must match one, and no
file may have had it before. Decompress a compressed copy first. Later rotations can have
renumbered it, so look at the bytes before you archive them.

Then look at how files are rotated: a rotation that removes or truncates a file before the
engine has archived it loses data on every failed batch.

**When it is safe to ignore.** Only for that Kafka line at a start, and only if
`vtopctl audit-coverage` shows no `hole` for the range under the old topic's id and
the log has no `the brokers do not agree` line for that topic.
Otherwise never: a range is missing from the archive.

## VtopRecoveryLedgerWriteFailed

**What it means.** At startup, recovery decided to re-read a range (a batch
that failed, or one left unfinished by a crash) and the state store refused
the write that records that decision. Recovery held the range instead of
rewinding it. Nothing is lost: a held range holds back every `VERIFIED` range
above it in its source unit, and a rewind above it starts at the held range,
so the range is read again with the ranges above it. Those ranges are archived
twice. The state store refusing writes is the problem to fix.

**What the engine already did.** It counted the range in
`vtop_recovery_held_total{reason="ledger_write_failed"}` and logged an ERROR
with the batch id, the source, the range and the store's error. It left the
row in the ledger as it was; the next start records the decision.

**What to check.** The ERROR line for the batch id and the error. Then the
state store: free space and inodes on the disk that holds the SQLite ledger
and its file and directory permissions, or, for PostgreSQL, connectivity, the
runtime role's grants and whether the server is read-only.

**What to do.** Fix the state store, then restart the engine. Recovery reads
the old rows again and retires them as `SUPERSEDED` or replays them. The
series is not primed, so it exists only on an engine that held a range at its
last start; the alert clears after a restart that holds nothing.

**When it is safe to ignore.** Not while it fires: the next write the state
store refuses may be a commit.

## VtopMultipartSessionsPiling

**What it means.** Uploads failed and kept their multipart sessions so the
replay could resume them, but for over a day none was resumed and none was
swept. Incomplete multipart uploads stay in the bucket, where their parts are
billed, until they complete or are aborted. It looks at sessions kept 30 to
36 hours ago, so a session still inside the abandon window plus one sweep
interval (24 h + 6 h by default) never raises it.

**What the engine already did.** It kept each session after the failed upload
(`vtop_multipart_sessions_total{outcome="kept_after_failure"}`). Sessions
older than `upload.multipart_abandon_after_secs` (default 86400) are aborted at
the store and deleted, at startup and every quarter of that window while the
engine runs. A sweep that fails is a `multipart_sweep_failed` event.

**What to check.** `multipart_sweep_failed` events and their errors; whether
the credentials may abort multipart uploads; the bucket's lifecycle rule for
incomplete multipart uploads ([PRODUCTION_HA.md](../PRODUCTION_HA.md) §7.6).

**What to do.** Fix the sweep's permissions or the store error it reports, and
keep a lifecycle rule that aborts incomplete uploads a little after the
abandon window, as a backstop.

**When it is safe to ignore.** When the bucket's lifecycle rule is known to
clean up incomplete uploads and the cost of a day's parts is acceptable.

## VtopBucketVersioningPaused

**What it means.** With `upload.require_object_versioning` set, a bucket
stopped keeping object versions under a running engine: an object or
manifest PUT returned no version to pin, or the store answered
GetBucketVersioning that versioning is not enabled. Someone suspended (or
never enabled) the bucket's versioning. A manifest the bucket does not keep a
version of cannot be pinned, so nothing in that bucket can commit.

**What the engine already did.** It stopped writing to the bucket. Each batch
for it fails before its first PUT and is replayed
(`vtop_bucket_versioning_paused_batches_total`), so the bucket does not grow
with a new manifest per retry. The batches that were already uploading when
versioning was turned off wrote at most one object or manifest each, and
committed nothing. The engine asks the store for the bucket's versioning 5 s
after it stopped, then on a backoff doubling to 60 s, and resumes writing when
the answer is `Enabled`: an INFO `bucket_versioning_resumed` line, and the
gauge drops. The ERROR `bucket_versioning_paused` line names the bucket, the
cause, and repeats at most once a minute per bucket while it stays off.

**What to check.** Who changed the bucket's versioning, and whether on
purpose: an unexpected change to versioning is a tampering signal (see
[Tamper evidence](../reference/tamper-evidence.md)). `GetBucketVersioning` on
the bucket named in the ERROR line.

**What to do.** Re-enable versioning on the bucket (PutBucketVersioning with
Status=Enabled; on S3, `aws s3api put-bucket-versioning --bucket <bucket>
--versioning-configuration Status=Enabled`). The engine resumes within about two minutes (its next
check comes at most 60 s after the last, and the batch that makes it at most
60 s after that) and replays what failed meanwhile; nothing to restart. If the bucket is meant to run without
versioning, set `upload.require_object_versioning: false` and restart, which
gives up version pinning ([Security model](../SECURITY_MODEL.md) §8.1).

**When it is safe to ignore.** Never: the engine archives nothing into that
bucket until it is fixed, and the sources keep the data only as long as their
retention does.

## VtopStateStoreWritesSlow

**What it means.** For 15 minutes on end, more than 5% of the batches the
engine committed in the last 15 minutes spent more than a second in their
ledger writes (`vtop_stage_duration_seconds{stage="state_write"}`, the time of
every state-store write a batch made, about eight, two of them synced to
disk). Each batch waits for its writes before its next stage, so the engine
archives more slowly than its sources write, and the backlog grows. No data is
at risk: a write that is slow is still a write, and a write that fails fails
the batch, which is replayed.

**What the engine already did.** Nothing different: it waits for each write,
up to `engine.state_store_timeout_seconds` (default 30), and a write that
takes longer fails its batch. The per-batch total is in each committed
batch's `batch_metrics` log line (`state_write_ms`).

**What to check.**

- For a SQLite ledger: the disk that holds it. Its latency, how full it is,
  and whether something else on it is syncing heavily (a backup, another
  database).
- For PostgreSQL: the server's load, lock waits on `batches`, replication
  waits if the server waits for a synchronous standby, and the network
  round trip from the engine.
- The engine dashboard's "Per-stage p95" panel (the `state_write` line),
  against the batch rate: a rise that follows the batch rate is load; one
  that does not is the store.

**What to do.** Fix what slows the store: move the SQLite ledger to a faster
local disk, or relieve the PostgreSQL server. Larger batches (`batching.
max_records`, `batching.max_bytes`) make fewer ledger writes for the same
data. Pruning the ledger (`vtopctl prune-ledger`) keeps its indexes small,
if it runs often enough to keep up: each run deletes at most `--limit` rows
(default 500). A SQLite ledger created by this release also gives freed
pages back to the filesystem, up to 8 MiB (2,048 pages) per prune, so a
large backlog comes back over several runs; an older one stays at its
largest size until it is converted once
([The file's size after a prune](backup-and-recovery.md#the-files-size-after-a-prune)).

**When it is safe to ignore.** On a store known to be slow, when the engine
still keeps up with its sources (no `VtopSourceLagGrowing`, no
`VtopNoCommits`): raise the second, or the 5%, in the rule to what that store
does.

## VtopMetaRaftStopped

**What it means.** A metadata node hit an error its Raft core cannot continue
from, almost always a write to its data directory that failed because the disk
is full. The metadata group runs with one voter fewer. While the other voters
have a quorum, ranges keep their leaders. Without one, no lease can be renewed
and the ranges stop taking writes as their leases run out.

**What the node already did.** It ended its process, so that data nodes and
`vtopctl` get a refused connection and move on to the other voters. A
co-located node (`vtop-node node`) stops its data role as well: it hands its
range back first if it can reach a metadata leader, and otherwise the lease
runs out. The entry it could not write was not acknowledged.

**On a co-located node a full metadata volume now stops the data replica too**,
even when the replica's own volume has room, and the node ends again after each
restart until there is room. A range with a `lease` moves to another replica. A
co-located range without one has nowhere to move, and is down until the node
stays up; v0.12.2 kept serving it.

**A node of v0.12.2 or older does not end by itself.** It stays up, `/healthz`
stays green, and it answers every read with an error. A data node that was
asking it keeps asking it and cannot renew its lease, so a range can stop even
though the other voters are healthy. **Stop that node now.** Its core cannot
vote or serve any more, so stopping it costs nothing, and the data nodes move on
to the other voters at once. Start it again when its disk has room. If the node
is co-located, stopping it stops its data replica as well.

**What to check.** The last line of the node's log names the cause and the
directory:

```text
metadata node 1 stops: its Raft core ended on an error it cannot continue from (...)
```

Then the free space on that directory, and `vtopctl meta status` against
another voter: is there a leader, and how many voters answer?

**What to do.**

- **The disk is full.** Free space, or grow the volume. Delete nothing inside
  the metadata directory: its files are the node's votes and log. On a
  co-located node, delete nothing inside the data directory either. The
  supervisor starts the node again; without one, start it by hand. It needs no
  repair, it catches up from the leader. On a filesystem that copies on write
  (btrfs, ZFS) the node needs room to start at all: it writes the last file of its
  log again first, at most 8 MiB, and ends if that fails.
- **It restarts again and again.** The cause is still there: a node whose disk
  is still full starts, fails at its next write and ends. This alert may not
  see that, since the process can be gone before it is scraped, and
  [VtopMetaVoterMissing](#vtopmetavotermissing) starts its 10 minutes again
  each time a scrape finds the node up. Alert on the
  process as well: `up == 0`, the restart counter of the pod, or the unit's
  failed state. Read the last line of each run, and free space first. A unit
  that systemd has given up on needs `systemctl reset-failed` and a start.
- **stderr has a panic in `redact.rs` that says a byte index is not a char
  boundary.** Search all of a run's stderr for it, not only the last line. It is
  the fault that v0.12.16 fixes, not the disk: do not replace the voter, and
  follow [Metadata nodes that do not start](upgrades.md#metadata-nodes-that-do-not-start).
  Treat that stderr, and the log store it goes to, as if it could hold a secret
  from a request.
- **It ends after 10 seconds, and the line says `another process holds
  .../meta.lock`.** Most likely the node already runs. Start no second one, and
  look for the first: `fuser` or `lsof` on that file names it. The second one has
  changed nothing in the metadata directory. If the old process was only slow to
  end, the next start works. The lock ends with the process that holds it, so do
  not delete `meta.lock`: a node that runs would then no longer be protected by
  it.
- **It ends at once, and the line says `the file changed while the log was
  opened`.** Another process wrote to the directory in that moment, and the lock
  did not stop the two. Either that process is a release that takes no lock
  (one before v0.12.17), or a node could not lock and logged `warning: cannot
  lock`, for example on a filesystem without locks. Look for the other process,
  as above.
- **The disk failed, or the log names damaged data.** Do not start the node
  empty under the same node id. An empty voter has forgotten the votes and
  entries it acknowledged, and can help elect a leader that lacks committed
  ones. Replace the voter: start a node with a new id, add it with
  `vtopctl meta add-learner`, wait until its `last_applied` has caught up in
  `vtopctl meta status`, then name the new set with
  `vtopctl meta change-membership --voters ...`, without the old node.
  Live-chaos scenario 03 does exactly this.
- **The node stopped while it installed a snapshot from the leader.** A full
  disk or a kill, and on releases before v0.12.17 also a snapshot that needs a
  newer release. Remove the cause and start the node. On those releases it could then stop
  again and again, with `breaks contiguity` or `the applied frontier is` in the
  last line: its file `meta.purged` named the end of a snapshot that was never
  installed. A newer release corrects that when it starts, says so in one line,
  and the node catches up from the leader. Delete nothing, above all not
  `meta.purged`: a node that was elected with the wrong mark would then lead at once
  with its short log and write over entries that clients were told of, and no later
  release can see that.
- **The log says that the saved vote has the highest term there is, or that the
  snapshot ends at the highest entry there is.** The node
  does not start with it, and says so again after each restart. It has changed
  nothing. Do not delete the file, and do not start the node empty under the same
  node id. If the other voters have a leader, replace this voter as for a failed
  disk, above. If they have none, there is no command for it: keep every metadata
  directory as it is, and ask for help before you change anything.
- **The node warns at its start that its term is close to the highest one.** It
  goes on. Compare `term` of every voter in `vtopctl meta status`, and ask for
  help while the group still has a leader. Do not delete or restore a metadata
  directory.
- **Every voter runs, and none becomes the leader for minutes, or two say that
  they lead.** See
  [The metadata group has no leader](metadata-without-a-leader.md).
- **A voter warns that a request or an answer of another node is refused.** The
  line contains `metadata node`, names the node it came from, and gives the
  reason. The reason is only in the log of the node that refuses: the other one
  sees a closed connection. The voter saved nothing of the message and goes on.
  - *A term above the limit.* The limit goes by the clock of the voter: the
    number of milliseconds since 1970. Compare the clocks of the voters first. If
    the clock of the voter that warns is behind, set it. It counts at once. If
    a clock was ahead, first stop or block the node that sends such terms, then
    set the clock and restart that voter. If the others refuse its term
    already, they take it once their clocks have reached it. A restart does not
    make that shorter. Replace the voter as for a failed disk, above, if that is
    too long.
  - *The clocks agree, and one voter refuses all the others.* It was away while
    their terms rose, or its directory is an older copy. Replace it as for a
    failed disk, above. Do not raise its term.
  - *The snapshot in it is not used, a part of a snapshot does not follow, or
    another snapshot is being checked.* Compare the node that is named with the
    leader in `vtopctl meta status`. If it is another node, and it does not stop
    or become the leader, see
    [After you remove a metadata node](../deploy/cluster-plane.md#after-you-remove-a-metadata-node).
    If it is the leader, do not stop it for one such line: it sends the snapshot
    again by itself. A restart of the voter that receives it, or a slow
    connection, is enough for one. If the lines go on, read the reason in them.
    When it says that the snapshot belongs to cluster A, not B, then A is the id
    the leader has, and B is the id of the node that warns. Compare both with
    `cluster_id` in the configuration of the other voters. If B is wrong, stop
    the node that warns and correct its configuration. Only if A is wrong, stop
    the node that is named. When it names a feature level that this node does not
    support, or a newer release, upgrade the node that warns. It goes on without
    the snapshot, but it does not catch up before that. With any other reason,
    restart the leader, so that another voter leads and sends its own snapshot.
  - *Any other reason, or one node that all the others refuse.* Stop the node
    that is named, and replace it if it belongs to the group. If it does not, see
    [After you remove a metadata node](../deploy/cluster-plane.md#after-you-remove-a-metadata-node).
- **The failed disk held a co-located node's data replica too.** Do not start
  the node on a new, empty data directory, under the old id or a new one: the
  empty replica counts in the elections of its range, and acknowledged records
  can be lost. Rebuild the replica first, from the range's live leader, with
  `vtopctl node repair --seal-tail`:
  [A replica's disk was lost](lost-replica-disk.md) has the steps. Until then
  the metadata voter can be replaced by a node that runs only that role.
- **Two of three voters are down.** Bring back one that still has its data
  first. The group has no leader until a majority is up.

**When it is safe to ignore.** Never while the node is meant to be a voter.

**When it clears by itself.** Within 10 minutes of the last scrape that saw the
stopped core. It then says nothing about whether the node came back: check that
its `vtop_meta_raft_running` is 1.

## VtopMetaVoterMissing

**What it means.** For 10 minutes fewer metadata voters were running than the
group's membership has. While a majority is up, nothing stops. The next failure
can take the majority: then no lease can be renewed, and every range stops
taking writes as its lease runs out.

**What the node already did.** Most likely it ended its process because its Raft
core stopped, a full disk above all, and nothing started it again or it ends
after each start. [VtopMetaRaftStopped](#vtopmetaraftstopped) says what that is;
it fires as well only if a scrape met the node on its way out.

**What to check.** Which of the group's nodes is not among the scrape targets
that are up, and the last line of its log. `vtopctl meta status` against
another voter shows whether there is a leader. If every voter is up, compare
the scrape configuration with the group: all its voters must be scraped under
one `job`, and two groups under two. A node that was removed from the group
while it was unreachable can still report the old, larger membership: stop it.

**What to do.** Start the node on the same data directory, after you removed the
cause: [VtopMetaRaftStopped](#vtopmetaraftstopped) has the steps for a full disk,
a restart loop and a failed disk. If the node is not to come back, take it out
of the group with `vtopctl meta change-membership --voters ...`, or the group
stays one failure closer to losing its majority.

**When it is safe to ignore.** During planned work that keeps one voter down for
longer than 10 minutes.

**What it does not see.** A node in a restart loop that a scrape now and then
finds up, and a group with no voter left to scrape. Alert on restarts and on
`up` for those.

**A voter that is up and does not catch up** is not missing either. On the leader,
`vtop_meta_raft_peer_matched_index{peer}` stays at -1 for it, or stays where it is
while the leader's `vtop_meta_raft_last_applied_index` rises. A node that was away
for long, or is new, gets a snapshot first, in pieces of 3 MiB. The leader waits 10
seconds for each piece and 60 for the installation at the end. If the link or the
disk needs longer, the transfer starts again, each time. `vtop_meta_snapshot_bytes`
is the size it has to carry. In releases before v0.12.17 both limits are 200 ms: a
link below about 15 MiB/s cannot carry a piece in that, and a node there stays
behind for good. Put the leader on a newer release.

**It gets one snapshot after the other.** The leader takes a new snapshot every
5,000 entries and then drops the log before it, but for the last 1,000 entries. If
it does that before the transfer and the installation are done, the log that follows
the installed snapshot is gone, and the node needs the next one. The index above then
rises in steps and never reaches the leader's. Lower the load on the metadata until
the node has caught up, or give it a faster link or disk.

## VtopEpochHistoryBroken

**What it means.** A data node replica's epoch history may have a hole. The
epoch journal records which fencing epoch wrote each stretch of the replica's
log, and a replica reconciled against a history with a hole could be told to
keep or discard the wrong records. It has one of these causes:

- **The replica was marked broken by v0.12.2 or an earlier release.** Those
  releases marked a replica when any write to its journal failed, usually on a
  full disk. This release only waits for such a write
  ([VtopEpochHistoryWritePending](#vtopepochhistorywritepending)), but it
  cannot tell what a replica marked earlier missed, so the mark stays.
- **The journal refused an entry**: the range has changed leader more often
  than a journal holds (4,096 times), or the entry contradicts the ones before
  it.
- **The log moved while a write was waiting.** Nothing appends then, so
  this means files were changed by hand or by another process.

**What the node already did.** It marked the history broken and logged one
ERROR line naming the replica, the range and the cause. From then on it
answers every fence and promotion probe with no history, so no leader gives it
a replication session and no promotion counts its offset. The range runs with
one replica fewer than configured. Nothing is lost by this, but the next
failure of another replica can leave the range without a quorum.
The mark is kept on disk beside the journal, as `fencing-epochs.broken` in
the replica's data directory, so neither freeing space nor a restart clears
it: a restarted node logs the ERROR again ("marked broken in an earlier run")
and keeps refusing. If the disk was too full to take the mark, the node says
so in that line and then in a warning, takes no record, and writes the mark as
soon as space is back. Do not restart it before it logs that the mark is on disk.

**What to check.** The ERROR line on that node (`its epoch history is broken`,
or `was marked broken in an earlier run`), its free disk space, and
`vtop_broker_follower_connected` on the leader, which shows the replica without
a session.
[VtopRangeShortOfReplicas](#vtoprangeshortofreplicas) fires beside this alert
while the range still has a leader. If
[VtopPromotionsRefused](#vtoppromotionsrefused) is firing as well, the range
has already lost its leader: bring back the replica whose history is intact
first, since a repair copies from the range's leader. Bring it back only on the
disk it had ([a lost disk](lost-replica-disk.md) is another case).

**What to do.** Free space on the replica's data directory, or fix the storage
fault. If that takes a new or replaced disk, or a copy of the old one, go on
with [a replica's disk was lost](lost-replica-disk.md) instead. Otherwise stop
the data node (`repair` refuses a live range) and rebuild its range from the
range's leader, which must have an intact history:

```bash
vtopctl node repair --config node-client.yaml \
  --from <node uuid of the range's leader> \
  --into <a new, empty directory on the replica's host> \
  --fencing-epoch <the range's current epoch> --seal-tail
```

`node-client.yaml` is the node client config of
[`vtopctl node status`](../NODE_OBSERVABILITY.md#vtopctl-node-status). `--from`
is a registered node UUID, not a path, and only the leader serves a repair;
any other replica refuses it. (`vtopctl meta replica-set --config <meta client
yaml> --topic-uuid ... --range-uuid ...` lists the range's replicas, and
`vtopctl node status` shows how far each has got.)
`--fencing-epoch` is the epoch metadata granted the range's current leader:
`vtopctl meta transitions --config <meta client yaml> --topic-uuid ...
--range-uuid ...` lists the range's epochs (the example under "What it can
lose" in [`PRODUCTION_HA.md`](../PRODUCTION_HA.md) reads it from the last
`ATTESTED` line). `--into` must be a new, empty directory: `repair` refuses
one that holds data it did not write, and the stopped replica's own directory
still holds its segments and the mark. Set the data node config's `data_dir`
to the repaired directory and start the node again. It carries the source's
history and no mark; the replica rejoins through an ordinary session and
catches up. Keep the old directory until it has. Then remove it only if you know
that the leader has every acknowledged record: the repair does not compare the
two, and an old directory can hold the only copy of a record. If the range's
`fencing_epoch` was ever raised in the configuration, read
[this](upgrades.md#a-range-whose-epoch-was-raised-in-the-configuration) before
you repair. Do not delete `fencing-epochs.broken` by hand to bring the old
directory back: the history beside it may have the hole the mark is there to
refuse.

**When it is safe to ignore.** Never while the range is meant to run at its
full replication factor. Why the node does not repair itself is in
[the design note](../EPOCH_HISTORY_AFTER_A_FAILED_WRITE.md).

## VtopEpochHistoryWritePending

**What it means.** The disk under a data node replica has refused a write to
its epoch journal for five minutes, usually because the data directory is full.
The history has no hole: the replica takes no record until the write succeeds,
so there is nothing the journal fails to describe.

**What the node already did.** It logged one WARN line naming the replica, the
range, the write and the error (`its epoch history could not be written`), and
repeats it now and then while it lasts. Until the write succeeds the replica
refuses appends and fences with a retryable error, gives no vote and cannot
become leader; if it leads, it refuses produce requests, and it refuses to be
the source of a `vtopctl node repair`. It retries the write about once a
second by itself, also on a leader that nobody writes to. Only a follower
without metadata leases (a static range) waits for the next record or fence, so
on an idle range its gauge can stay at 1 after there is room; nothing is at
risk meanwhile. A restart is harmless and does not help: the node starts on a
full disk and waits the same way.

**What to check.** Free space on the replica's data directory, and the error in
the WARN line. `No space left on device` is the usual one; an I/O error means a
failing disk. [VtopFollowerDisconnected](#vtopfollowerdisconnected) and
[VtopRangeShortOfReplicas](#vtoprangeshortofreplicas) can fire for the same
replica. If it is the leader that waits, it opens no replication stream, and
both can name followers that are healthy.

**What to do.** Free space, then wait. Within seconds the node logs that its
epoch history is written and the gauge returns to 0; the replica then gets a
session and catches up from the leader. Do not run `vtopctl node repair`,
delete files of the range or move its directory: nothing is damaged. If the
error is not about space, fix the disk. If it has to be replaced, do not start
the replica on the new one: follow
[a replica's disk was lost](lost-replica-disk.md).

To repair another replica of the range while its leader waits, free the
leader's disk first. Until then the repair stops with `this leader waits for
its own disk` and copies nothing. Run the same command again once the leader
logs that its epoch history is written.

With two of three replicas waiting at once the range has no leader and takes no
writes until one of them has space. That is deliberate: a waiting replica
cannot say which leader wrote its records, so it must not decide what was
acknowledged. The action is the same, free space, then wait.

**When it is safe to ignore.** When it clears by itself and the disk has room
again. While it is 1, the range has no margin for another failure.

## VtopFollowerDisconnected

**What it means.** The leader has not kept a working replication stream to one
follower for 2 minutes: it has none, or loses each one moments after it opens.
The follower is named by node UUID. The range still
serves, with one replica fewer than configured. When none is left to spare,
[VtopRangeShortOfReplicas](#vtoprangeshortofreplicas) pages as well.

A follower counts as connected only once it has been caught up. One whose
process is up and answers can therefore be reported here. One that is still
being caught up is not reported while its lag falls, however long that takes
(this needs at least two scrapes a minute). Until it finishes, the range is
one copy short all the same: `vtop_broker_follower_lag_records` on the leader,
falling for that follower, shows it. The leader updates that series only when a
scrape finds its log free. If it takes writes without a pause, the lag can stand
still over a minute, and a follower that is gaining is then reported all the
same: compare `vtopctl node status` twice before you act on it.

**What the node already did.** The leader keeps dialing the follower and
retries the catch-up every time.

**What to check.** `vtopctl meta replica-set` maps the UUID to a node. If its
process is down or restarting, find out why from its last log lines before you
start it. If its disk was lost, replaced or restored from a copy, keep it
stopped: follow [a replica's disk was lost](lost-replica-disk.md).
If [VtopEpochHistoryBroken](#vtopepochhistorybroken) names it, go there.

If `vtop_broker_epoch_history_write_pending` is 1 on the follower or on the
leader, that node waits for its disk, a full one usually. Free space there and
wait; rebuild nothing
([VtopEpochHistoryWritePending](#vtopepochhistorywritepending), which pages after
5 minutes). A leader that waits opens no stream to any follower.

Otherwise, if the follower is up, read the leader's log for a WARN line with
this text:

```text
refused a catch-up append from this leader's log (Fenced: ...); the session is retried
```

A follower that logs this again and again under the same leader refuses the
records it is missing, and it stays behind for good. Restarting it does not
help, and neither does waiting.

If `vtop_broker_follower_connected` goes back and forth between 0 and 1
instead, compare `vtop_broker_local_committed_offset` on the two nodes. A
follower whose log stays longer than the leader's may hold records it cannot
cut back. It connects, refuses the next append and is dropped, again and again,
and the leader's log has no line for it. That does not end by itself either.
Before you rebuild such a follower, check that its
`vtop_broker_cluster_committed_offset` is not above the leader's. If it is, it
may hold acknowledged records the leader lacks: rebuild nothing from this
leader, and keep every directory as it is until you know which replica holds
them.

**What to do.** For that follower, stop its data node and rebuild the replica
from the leader into a new, empty directory:

```bash
vtopctl node repair --config node-client.yaml \
  --from <node uuid of the leader> \
  --into <a new, empty directory on the follower's host> \
  --fencing-epoch <the range's current epoch> --seal-tail
```

[VtopEpochHistoryBroken](#vtopepochhistorybroken) says where each value comes
from. Then set the data node's `data_dir` to the new directory and start it.
Keep the old directory until the follower has caught up, and after that until you
know that the leader has every acknowledged record. The repair does not compare
the two ([more](upgrades.md#a-range-whose-epoch-was-raised-in-the-configuration)).

Do not delete `epochs` in the old directory by hand to get past the refusal. It
is the replica's record of which producer epochs are fenced; without it, the
replica may accept writes from a producer that has been replaced.

**When it is safe to ignore.** During planned work on that replica. A cleared
alert does not say that the replica has everything: before you take another one
down, `vtopctl node status` has to show it at the leader's offset.

**When it clears by itself.** Within 90 seconds of the follower being caught up
and staying connected, while the follower gains on the leader, and when the
range has no leader left to report it.

## VtopRangeShortOfReplicas

**What it means.** The range has a leader, but the leader has had no lasting
replication stream to so many followers for 10 minutes that no replica is left
to spare. A follower that connects and is dropped again and again counts as
missing. A write needs a majority of the replica set, the leader included.
With three replicas this fires when one follower is gone; with five, when two
are. The next replica to fail stops writes. If that replica is the leader, the
range may be left without one.

**What it does not report.** A follower that is gaining on the leader does not
count as missing, however slow the catch-up is. The range is one copy short
until it finishes, and no alert says so. So this alert can clear long before the
follower has the range's records. `vtop_broker_follower_connected` is 0
for that follower on the leader, and `vtop_broker_follower_lag_records` falls:
those two show it, and how far it still has to go.

**What the node already did.** The leader keeps serving, and keeps dialing the
missing follower. It catches the follower up from its own log when the
follower answers.

**What to check.** `vtop_broker_follower_connected` on the leader (the node
where `vtop_broker_lease_active` is 1) names the follower by node UUID.
`vtopctl meta replica-set` maps the UUID to a node. Then, on that follower:

| What you find | What it is | What to do |
|---|---|---|
| The process is down, or restarting in a loop | A node that cannot start | If its disk was lost, replaced or restored from a copy, do not start it: follow [a replica's disk was lost](lost-replica-disk.md). Otherwise read its last log lines, fix the cause, start it. On a co-located node a full metadata volume does this too ([VtopMetaRaftStopped](#vtopmetaraftstopped)) |
| `vtop_broker_epoch_history_write_pending` is 1 on it, or on the leader | That node's disk refuses a write, and it waits. A leader that waits opens no stream to any follower | Free space on that node, then wait. It needs no repair ([VtopEpochHistoryWritePending](#vtopepochhistorywritepending)) |
| [VtopEpochHistoryBroken](#vtopepochhistorybroken) names it | It answers without a history, so no leader connects it | Repair it from the range's leader. It never recovers by itself, with or without free space |
| The leader logs that it `refused a catch-up append`, again and again | It refuses the records it is missing, and stays behind | Rebuild it ([VtopFollowerDisconnected](#vtopfollowerdisconnected)) |
| `vtop_broker_follower_below_catch_up_horizon` is 1 for it | Retention reclaimed the records it lacks | Rebuild it from the leader, with the command in [VtopFollowerDisconnected](#vtopfollowerdisconnected) |
| `vtop_broker_follower_connected` goes back and forth between 0 and 1 for it | It is dropped at each append, and stays behind | See [VtopFollowerDisconnected](#vtopfollowerdisconnected) before you rebuild it |
| None of these | The network, or certificates | Read the leader's log for the dial or handshake error |

**When it is safe to ignore.** During planned work on one replica, for as long
as you intend it to be down. A rolling restart leaves the range short from the
first replica to the last, because the next one stops as soon as the last is
back. With three replicas that take 2 minutes each it stays quiet; from about 3
minutes each it pages. Silence it for an upgrade that is slower than
that, for as long as the upgrade runs, and look at `vtopctl node status` when it
ends. [VtopFollowerDisconnected](#vtopfollowerdisconnected) reports a missing
follower after 2 minutes.

**Before you take a second replica of the range down**, `vtopctl node status
--config node-client.yaml` has to show the first one at the leader's committed
offset. That this alert has cleared is not enough: it clears as soon as the
follower gains on the leader. If you stop another replica then, writes stop
until the follower has caught up, and if the leader fails as well, only the
short replica is left.

**When it clears by itself.** When the follower stays connected, or starts to
gain on the leader. It also clears a few minutes after
the range loses its leader, because no leader is left to report it. Check that
[VtopRangeWithoutLeader](#vtoprangewithoutleader) is not firing before you treat
a cleared alert as good news.

## VtopRangeWithoutLeader

**What it means.** No replica of the range has reported that it leads for 2
minutes. The range accepts no writes and serves no reads. An ordinary failover
settles within seconds.

**What the node already did.** Every replica that is up keeps checking whether
it may lead. One that was refused does not take the lease again until something
changes or a wait has run out, because each attempt uses up the replicas' epoch
histories. No acknowledged record is lost by having no leader.

**What to check.** First whether the range really has no leader: if one
replica cannot be scraped (`up` is 0 for it), it may be the leader and still
serve. `vtopctl meta range-lease --config <meta client yaml> --topic-uuid ...
--range-uuid ...` names the holder. Then, on every replica that is up:

| What you find | What it is | What to do |
|---|---|---|
| `vtop_broker_campaign_withheld` is 1 | This replica could ask for the lease and holds back | Its WARN line "this replica is not campaigning" gives the `reason` and `next_campaign_in_seconds`. Remove the reason; it then campaigns by itself |
| That reason is `replica_set_mismatch`, or a WARN line says the "configured replica set is not the one metadata recorded" | The node counts a majority of the wrong set. No refusal is counted for it | Configure the node with the recorded set (`vtopctl meta replica-set` prints it) and restart it on the disk it has, or correct the record ([change a range's replica set](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)) |
| That reason is `metadata_unavailable`, or lines say that metadata does not answer | Without metadata no replica can take or keep the lease | Bring the metadata nodes back, each with the disk it had (a lost metadata voter is replaced through [membership change](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)). One whose disk is full ends its process, again after each start, until there is room ([VtopMetaRaftStopped](#vtopmetaraftstopped)). Then exactly one of them should report `vtop_meta_raft_state{state="leader"}` 1 |
| `vtop_broker_epoch_history_write_pending` is 1 | This replica's disk refuses a write. It gives no vote and cannot lead until there is room | Free space on it, then wait. It needs no repair ([VtopEpochHistoryWritePending](#vtopepochhistorywritepending)) |
| `vtop_broker_promotion_refusals_total` rises | The replicas cannot prove what was acknowledged | Follow [VtopPromotionsRefused](#vtoppromotionsrefused) for that `reason` |
| Replicas of the range are down | Too few are left to lead | Start those that still have the disk they had, the last leader first. One whose disk was lost, replaced or restored from a copy stays stopped: follow [a replica's disk was lost](lost-replica-disk.md) |

Do not delete a replica's data, or start one on an empty directory, to get a
leader: its vote can elect a replica that lacks acknowledged records
([a replica's disk was lost](lost-replica-disk.md)).

**What it does not report.** A range whose replicas are all down: nothing is
left to export the series, so watch `up` for the data nodes. Nor a range whose
nodes have a fixed role (`role: leader` and `role: follower` in the node's
config): a node with `role: follower` does not export the series, so when the
leader goes, nothing is left to report. The chart's replicated topology runs
candidates, which do export it.

**When it is safe to ignore.** A range that is in service always has a leader.
One is without on purpose while its data nodes run and its topic is not created
in metadata yet (`vtopctl meta create-topic`), or during work that stops the
metadata nodes. A new range has a leader within seconds of being created, and a
rolling restart that waits for each takeover stays quiet.

**When it clears by itself.** As soon as a replica leads and may serve. It also
clears when the last replica goes down.

## VtopPromotionsRefused

**What it means.** The replicas that try to lead this range have refused to
be promoted, at every check for 10 minutes. The range has no leader
([VtopRangeWithoutLeader](#vtoprangewithoutleader)): it accepts no writes and
serves no reads. An ordinary failover refuses a few times and settles within
seconds.

**What the node already did.** It refused rather than expose a range that might
be missing acknowledged records. Nothing is lost by the refusal. It keeps
looking and takes the range as soon as it can prove a majority.

**What to check.** First `vtop_broker_epoch_history_write_pending` on every
replica of the range. Where it is 1, the replica's disk is full and it gives no
vote, which shows here as `quorum_unavailable` or `lineage_unproven`. Free space
there and wait: it takes part again by itself
([VtopEpochHistoryWritePending](#vtopepochhistorywritepending)). Then the
`reason` label, and the WARN lines on the refusing nodes, which say what each
replica answered:

| `reason` | What it means | What to do |
|---|---|---|
| `quorum_unavailable` | Too few replicas answered | Bring the missing nodes back, except one whose disk was lost, replaced or restored from a copy: do not start that one, follow [a replica's disk was lost](lost-replica-disk.md) |
| `lineage_unproven` | Enough answered, but too few of the answers count, above all where the others cannot check the epoch history. The WARN line says which replica and why. Unless one of them waits for its disk, this does not clear by itself | Bring back a replica that has its records and an intact history first, on the disk it had. Once the range has a leader again, repair the broken ones from that leader, with `--seal-tail` ([VtopEpochHistoryBroken](#vtopepochhistorybroken)). Only the leader serves a repair, and it need not be the replica you brought back |
| `candidate_behind_voters`, `leader_behind`, `below_published` | This replica is missing records that another one, or the metadata, says were committed | Bring back the replica that holds them, on the disk it had; it will lead. If that disk is lost, stop and read [a replica's disk was lost](lost-replica-disk.md) |

If no replica is left with an intact history, read "Promote a range whose
lineage cannot be proven" in [`PRODUCTION_HA.md`](../PRODUCTION_HA.md) before
doing anything else. That path can lose acknowledged records.

Do not delete a replica's data to make it answer. The refusal protects the
records that data may be the last copy of.

**When it is safe to ignore.** Never, while the range is meant to serve.

## VtopFencingEpochChurn

**What it means.** The range went through more than 30 fencing epochs in an
hour. Each one is a change of leader, or a replica that took the lease and then
refused to be promoted. A healthy range changes epoch only when its leader
does: in the seven-day soak that was about 4 an hour with a fault injected
every hour, and 565 an hour once no replica could lead.

**Why it cannot wait.** Every epoch adds an entry to the epoch history of each
live replica, which holds 4,096. The next one marks the history broken, and that
replica is shut out until it is repaired. At the soak's rate a healthy
replica lasts about 7 hours. Every epoch also adds a record to the metadata
state ([VtopMetaStateGrowing](#vtopmetastategrowing)).

**What the node already did.** A refused epoch serves nothing, and each new
leader fences the one before it. No acknowledged record is at risk from the
churn itself.

**What to check.**

1. Is [VtopPromotionsRefused](#vtoppromotionsrefused) firing? Then that is the
   cause; follow it.
2. Otherwise the lease keeps moving between replicas that can lead. Look at
   `vtop_broker_lease_active` per node, at lease renewal WARN lines, at clock
   skew between the nodes, and at the metadata tier's commit latency
   (`vtop_meta_raft_millis_since_quorum_ack`). A lease shorter than the slowest
   renewal lapses again and again.
3. `vtopctl meta transitions` lists each epoch, its holder and how it ended.

**What to do.** Fix the cause. If it is a missing replica, bring it back on the
disk it had, or repair it. One whose disk was lost is not started: follow
[a replica's disk was lost](lost-replica-disk.md).

Leave the data node whose promotions are refused running. After a refusal it
holds its campaigns back by itself (`vtop_broker_campaign_withheld` is 1), which
is what saves epochs. Stopping it can take away the range's majority, and
without a leader no replica can be repaired.

**When it is safe to ignore.** After a planned exercise that moved leadership
on purpose. It clears within an hour of the last change.

## VtopMetaStateGrowing

**What it means.** One of two things, on the metadata node in `instance`:

- the replicated metadata state gained more than 1,000 records in 6 hours, is
  still gaining more than 100 an hour, and has done so for 2 hours; or
- its newest snapshot is over 64 MiB. A snapshot may hold at most 512 MiB, and
  256 MiB in releases before v0.12.17. A
  node that has to write a larger one cannot go on: its Raft core stops and it
  ends its process ([VtopMetaRaftStopped](#vtopmetaraftstopped)), and free disk
  space does not help. Every voter holds the same state, so they get there at
  about the same time.

Every metadata node keeps the whole state in memory and copies it again for each
snapshot, so a growing state is growing memory on all of them
([how much](#memory-for-a-large-metadata-state)).

**What the node already did.** Nothing: it applies what the cluster commits.
It never drops a record to save space.

**What to check.** `vtop_meta_state_records` and `vtop_meta_snapshot_bytes` over
the last days, for when the growth began.
[VtopFencingEpochChurn](#vtopfencingepochchurn) firing for a range is the usual
cause: each epoch leaves one transition record, and those records are not
removed. If no range is churning, look for a client that creates
topics, consumer groups or cursors under new names. The rule is not scaled to
the size of the cluster: with hundreds of ranges, ordinary failovers alone can
pass 1,000 records in 6 hours, and the number should be raised.

**What to do.** Stop the cause; the growth stops with it. The records already
written stay. Until the cause is fixed, give the metadata nodes
[memory for what they have](#memory-for-a-large-metadata-state).

**When it is safe to ignore.** After you created that many topics or groups on
purpose, over several hours. A bulk creation that has ended does not raise it.

## VtopMetaSnapshotLarge

**What it means.** The newest metadata snapshot on `instance` is over 128 MiB.
Every voter holds the same state, so the others are there too. What happens as it
grows on:

| Snapshot | What happens |
|---|---|
| over 192 MiB | the leader takes no new consumer group ([VtopMetaGroupsRefused](#vtopmetagroupsrefused)) |
| over 224 MiB | nor a new partition of a known group |
| over 256 MiB | a voter of a release before v0.12.17 stops when it writes the next one, and does so again after a start |
| over 512 MiB | every voter stops when it writes the next one, and does so again after a start |

Records of leases, segments and topics are not refused at any size.

**What the node already did.** Nothing yet. It never drops a record to save
space.

**What to check and do.** As for [VtopMetaStateGrowing](#vtopmetastategrowing):
find what adds records, and stop it. Nothing removes a consumer group, because a
consumer that came back would start at the wrong place and could skip records. So
the snapshot does not shrink when the cause is gone. Give every metadata node
[enough memory](#memory-for-a-large-metadata-state), and finish an upgrade that left a
voter on a release before v0.12.17.

### Memory for a large metadata state

| Newest snapshot | Memory limit of a metadata node |
|---|---|
| 64 MiB | 1 GiB |
| 128 MiB | 2 GiB |
| 256 MiB | 4 GiB |
| 512 MiB | 8 GiB |

**This is an estimate from the code.** In one run on one machine the peak was 12 times the snapshot. By the
code a node can hold at one moment two states and five copies of the file, when it checks a snapshot that it is sent while it builds its own.
The table takes the state to need five times the memory of its file, which is not known
either, and gives 16 times the file. A node with the data role in the same process needs
that role's share on top.

**The Helm chart's default limit is 2 GiB,** so it is used up at about 128 MiB. In the
separated mode set `deployment.meta.resources`, otherwise `resources`. Copy the whole block
there, not only the memory: it takes the place of `resources`, and nothing is merged
([an example](../install/helm.md#memory-for-a-large-metadata-state)).

**What too little looks like.** The pod ends with `OOMKilled` and restarts while it
catches up, again and again. Raise the limit. Nothing in its directory needs to be deleted.

### What the limits do not cover

`AssignMemberRanges`, which only an admin command
sends, can lengthen a member that exists, by 512 bytes at most. The room below
256 MiB, which only a voter of a release before v0.12.17 needs, is reckoned for
the default of `max_admin_connections` (1,024). Until every voter runs v0.12.17,
do not set it above 10,000.

**A node answers nothing while it writes or installs its snapshot.** It writes one
every 5,000 entries. If a large snapshot and a slow disk keep the leader silent for
longer than about a second, another node takes over, and that repeats. If the
leader changes that often, raise `election_timeout_min_ms` and
`election_timeout_max_ms` under `timers` on every metadata node. How long it takes at
which size was not measured.

**If the voters have stopped because the snapshot passed 256 MiB,** put v0.12.17
or later on all of them and start them. Each reads its last snapshot and its log,
writes the snapshot it could not write before, and goes on. **There is no way
back to an earlier release while the snapshot is over 256 MiB:** it refuses the
file.

**When it is safe to ignore.** Never. If a cluster needs a state this large, raise
the number in the rule.

## VtopMetaGroupsRefused

**What it means.** The metadata leader refused a new consumer group
(`what="group"`) because its newest snapshot is over 192 MiB, or a new partition
of a known group (`what="position"`) because it is over 224 MiB.

**What the node already did.** It wrote nothing, and answered the gateway, which
answered the client INVALID_GROUP_ID. Clients do not retry that. Groups that exist
go on committing on the partitions they have. A leader that has just been elected and
has not applied the log of the one before it answers that the client is to try again.
So does one that does not reach a majority of the voters.

**Take care with consumers.** A consumer whose commits are refused has no position.
One that ignores the error and is started again begins at its `auto.offset.reset`:
with `earliest` it reads records twice, and with `latest` it skips what came
between. Stop such a consumer until its group can be stored.

On a topic that was moved here from another Kafka cluster (a cutover), the gateway keeps the
refused position in its own file, and tries to store it each time the group asks for its
offsets. Until there is room, that question gets INVALID_GROUP_ID as well, also after a
restart of the gateway, and the consumer does not start. It skips nothing.

**What to check.** The gateway's WARN line `kafka OffsetCommit refused` names a
group. Many names that nobody knows mean a client that makes a new one each time,
as console tools do. The leader's own line begins with
`refused before it was proposed`.

**What to do.** Stop that client. That ends the growth and not the refusals, because
the state does not shrink. Until there is room, a new consumer can take the name of a group that exists and is not used any more: seek to
where it should start, and commit that first. If the records are mostly epochs of leases, they
stay in v0.12.x; v0.13.0 can fold them.

**When it is safe to ignore.** Never while a consumer that you need is refused.

<a id="vtopkafkatopicrecreated"></a>

## A Kafka topic that was deleted and created again

Log lines and `vtopctl audit-coverage` call this section `VtopKafkaTopicRecreated`,
after an alert that this release does not have. To be told, watch
`vtop_kafka_partition_events_total{event="recreated_or_truncated"}`.

**What it means.** A topic the engine reads was deleted and created again, or its
log was cut short by an unclean leader election. The engine saw one of these: the
topic's id changed, it lists fewer partitions, it lists partitions again after
listing none, or a partition ends before the position already read.

**Which sources it covers.** `kafka` only. No other source has topics or
partitions. A file that is replaced or cut short has its own handling
([VtopSourceReplayRefused](#vtopsourcereplayrefused)).

**What the engine already did.** It counted the event, wrote a WARN line that
names the topic, and asked the broker for the topic's id. What it did next is in
the log:

- `the kafka topic ... was deleted and recreated (its id changed)`: it dropped its
  positions in the old topic, waited five seconds for the brokers to agree, and
  reads the new topic from its beginning. It does so with either
  `auto_offset_reset`. Records it had read before it found the change can be in the
  archive twice. **There is nothing to do.** A topic recreated while the engine was
  stopped is found at the start, and the line then says `was deleted and recreated
  since the engine last committed these partitions`; the counter does not rise for
  that.
- `the log of this kafka partition ends below where the ledger has it committed`: the
  same, found at a start by the length of the log, when the consumer group has no
  offset for the partition. This partition is read from its beginning, and nothing has
  to be done for it. **If the topic was recreated, check its other partitions** as
  described below: one whose new log is already longer than the old position is read on
  from there, and with `auto_offset_reset: latest` one that the ledger does not name
  starts at the end of its log.
- `the brokers do not agree on the id of the kafka topic`: some brokers still
  named an older topic, usually because the topic was recreated twice within
  seconds. The engine reads the whole topic from its beginning again, so its
  records can be in the archive twice. Nothing is skipped. If the line comes
  again, look for a broker that has lost contact with its controller. Each
  repetition takes twice as long as the one before, so there are at most 8 in a
  day while the engine runs. After a day without such an answer the count begins
  again. It also begins again when the engine restarts, and a restart can itself
  bring one more full read, which the log then calls an ordinary recreation.
- `a broker names an id of the kafka topic ... that the engine takes for an older
  topic's`: the sign before the line above. The engine goes on with the id it has,
  and nothing is read again yet. It takes the other id only when that is given
  `answers_needed` times in a row, a minute apart. Look for a broker that has lost
  contact with its controller.
- `a failed range of ... was to be read again, and its topic was deleted and
  recreated first` (ERROR): a batch had not been archived when the topic was
  deleted. The range is lost, and counted in `vtop_source_replay_refused_total`. There
  is one line for each range, and `range` has the partition and the offsets that are
  not archived (`p0-20-29`). The next start logs `was not archived, and its topic was
  deleted and recreated since` for the same batch, counts it once more and retires it.
  See the `hole` line below.
- `a failed range of this kafka partition was read again, and the broker then gave the
  topic another id`: what was read is dropped. The engine asks again and then says one
  of the two lines above, or the next one.
- `a kafka partition with a failed range to read again is not read yet`: a batch
  failed, and the broker does not confirm that the topic is still the one it was read
  from. The engine asks every 30 seconds and reads the partition once it knows.
  Nothing is skipped, but the topic's retention goes on. `why` says what the broker
  answered:
    - `it did not describe the topic`: the topic does not exist, or the engine's
      principal may not describe it. Allow it to.
    - `it gave the id of an older topic of this name`, or `it gave the topic another id
      before and gives the range's again now`: the brokers do not agree yet. If it goes
      on, look for a broker that has lost contact with its controller.
    - `it knows the topic and gave no id for it`: the broker has no topic ids, as before
      Kafka 2.8.
    - anything else is the error of a request that failed. Bring back the brokers.

    If the broker will never give the id again, for example because the topic was moved
    to a cluster without topic ids, or was deleted for good, the partition waits for
    ever and a restart does not change that. To go on, stop the engine, set
    `sources.kafka.consumer_group` to a name that was never used and
    `auto_offset_reset: earliest`, and start it with the same ledger. **Everything the
    topics of this source still hold is then archived again**, from the first offset of
    each partition, the failed range too if the log still has it. To read only part of
    it again, set the new group's offsets before the start, as in step 3 of the cluster
    move below, and none above the start of a failed range (not tested). Ranges of the
    old group stay in the ledger as they are, and the engine does not read them again.
- no such line within a minute or two: the topic kept its id, so its log was cut
  short, or the broker did not give the id (brokers before Kafka 2.8, or a principal
  that may not describe the topic; a WARN line `could not ask the broker for topic
  ids` says so when the request fails). The engine keeps its position. If the new log is shorter
  than that, Kafka answers out of range and `auto_offset_reset` applies (with `latest`,
  what the new log holds is skipped, in every release before v0.13.0). If it is
  as long or longer, **the records below the position are skipped without an
  error**.

While they ran, releases up to v0.12.12 never moved the position, whatever the broker
said, and a start did so only if it learned the new id at once. A
ledger can still hold such a gap. This release names it at every start, in a WARN
line: `records of the kafka topic ... are probably missing from the archive`, with
each partition and range.

**What to check.** Only when the engine did not say that the id changed, when it says
that the log of a partition ends below where the ledger has it committed, or when it
says that records are probably missing. For each partition of the topic, look at the
first object or manifest archived after the topic was recreated. Its name has the
partition and the first and last offset (`-p0-20-29-`). If it starts at the first
offset of the new topic, usually 0, nothing was skipped. If it starts higher, the
records before it are not in the archive. Write down each such partition and that
offset (20 here): step 2 needs them. `kafka-get-offsets.sh --bootstrap-server BROKER
--topic TOPIC --time earliest` prints the first offsets.

`vtopctl audit-coverage` judges the old topic and the new one apart, by their ids. It
fails with a `hole` line where the new topic's ranges begin exactly where the old
one's end. Where they begin elsewhere above 0 it says `part` and `not judged`,
because retention can have removed the first records before they were read. It cannot
tell the topics apart in ranges that were recorded without an id.

A `hole` with `failed and never re-archived` under the old topic's id is something else:
a batch that was read, but not archived, before the engine found the change. An ERROR
line names it when the engine finds the change, at the next start if it was stopped. At
a start that line has the whole range of the batch, also where a later batch archived a
part or all of it, and the audit lists only what is missing. The audit lists it once the
ledger shows that the topic is gone: when a batch of the new topic is in it, or after
the next start of the engine that gets the new topic's id, which retires the range.
Until then it is listed as `pending`, or not at all if nothing of its partition was
archived. There are two cases, and the ledger cannot tell them apart:

- it was read from the old topic: its records went with that topic;
- it was read from the new topic in the minute before the change was found, and still
  has the old id: the engine read those records again from the new topic's beginning,
  so they are archived, under the new id.

Either way there is nothing left to read again. The line stays in the audit, which
fails because of it from then on. Keep a note of it.

A restart does not read skipped records again. The engine continues after what it
has committed.

**Another Kafka cluster under the same ledger.** A topic has another id on every
cluster. If the engine is pointed at a mirror, or at a cluster restored from a copy,
with the ledger and the consumer group it had, it takes every topic for a recreated
one. It then reads all of them from their beginning, whatever offsets the group has
there, also offsets that were set by hand. Nothing is lost, but everything the new
cluster holds is archived again. To go on at a chosen offset instead, before the move:

1. Let the engine archive what is left on the old cluster, and stop it.
2. Give `sources.kafka.consumer_group` a name that was never used.
3. Set that group's offsets on the new cluster:
   `kafka-consumer-groups.sh --bootstrap-server NEW_BROKER --group NEW_GROUP --topic TOPIC:PARTITION --reset-offsets --to-offset OFFSET --execute`,
   for each partition. One without an offset follows `auto_offset_reset`. A mirror
   can number its records differently from the original, so look the offsets up on
   the new cluster.
4. Start the engine with the new configuration.

These steps follow from how the engine picks a position. They were not tried with
two clusters.

**What to do.** If records were skipped, read the new topic once more with a second
engine, before the topic's own retention removes them. The first engine can go on
running.

1. Copy the engine's configuration and change what is shown here. Keep the
   connection and security settings of `sources.kafka`. Leave no other source in
   it, above all not a `file` source with `delete_after_commit`, which would delete
   files.

    ```yaml
    engine:
      name: reread-orders
      state_store: 'sqlite:///var/lib/vtop-reread/state.db'  # its own ledger
      work_dir: /var/lib/vtop-reread/work                    # its own directory
    sources:
      kafka:                                  # no other source
        enabled: true
        bootstrap_servers: ['kafka:9092']
        consumer_group: vtop-reread-orders    # a name never used before
        topic_include_regex: '^orders$'       # only this topic
        auto_offset_reset: earliest
    ```

    Leave `upload` as it is. If the brokers use access rules, allow the new
    group. If `VTOP_METRICS_ADDR` is set, give it another address.

2. Start `vtopctl run` with that file and look at the group:
   `kafka-consumer-groups.sh --bootstrap-server BROKER --describe --group vtop-reread-orders`.
   Every partition you wrote down needs a line there with a `CURRENT-OFFSET` equal
   to its offset or higher. Then stop the second engine. Do not go by `LAG`: a
   partition the engine has committed nothing for has no line at all, and on a
   topic that is being written to `LAG` does not reach 0.
3. Run `vtopctl audit-coverage` with the second configuration. It has to list each
   of those partitions, with a range that begins at the partition's first offset.
   Keep the second ledger with its configuration. The first one does not know these
   objects.

Records that were not skipped are then in the archive twice. Do not delete objects
as duplicates: both ledgers can name the same one.

The first ledger does not learn of the second read. Its WARN line at every start and
its failed coverage audit stay, and there is no setting that marks the gap as dealt
with. Note the topic, the partitions and the ranges where whoever reads those checks
will find them, and compare with that note: another range is a new finding.

This was tried with Kafka 4.3.1, SQLite ledgers and the local directory backend, on
topics with [one](https://github.com/allamiro/vtop-engine/actions/runs/51396315247)
and [three](https://github.com/allamiro/vtop-engine/actions/runs/51403861677)
partitions. It was not tried with S3, with a first engine on PostgreSQL or with
Kafka access rules.

If the log was cut short instead, the records that are gone from Kafka may be only
in the archive: keep it as it is. New records at offsets the engine had already
read can be missing there too. The steps above were tried for a recreated topic
only.

**When it is safe to ignore.** When the engine said that the id changed, or when the
first range of the new topic starts at its beginning. A topic that lists no partitions for a moment and then the same ones,
for example while brokers restart, is counted too: if the topic's id did not change
and no partition's end fell, nothing happened.

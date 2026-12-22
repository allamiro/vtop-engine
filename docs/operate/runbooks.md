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
the engine fell behind.

**What to do.** Record the loss (topic, partition, offset range, time) for
whoever relies on the archive. Raise the topic's retention above the engine's
worst-case lag, and fix what made the engine fall behind.

**When it is safe to ignore.** Never. The data is gone; the alert is the
notice.

## VtopSourceReplayRefused

**What it means.** A batch failed and its source refused to hand the range
back for re-reading, or refused the re-read. For a file source: the file was
truncated, replaced or rewritten in place, or rotated away and then removed,
compressed or truncated before the re-read. That range is missing from the
archive.

**What the engine already did.** It counted the range in
`vtop_source_replay_refused_total` and logged an ERROR with the path. It did
not archive anything in place of the missing range.

**What to check.** The ERROR line for the path and range, and
[`vtopctl audit-coverage`](scrub-and-audit.md#coverage-audit), which reports
the hole.

**What to do.** Recover the range from another copy of the source data if one
exists. Then look at how files are rotated: a rotation that removes or
truncates a file before the engine has archived it loses data on every failed
batch.

**When it is safe to ignore.** Never: a range is missing from the archive.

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
another voter: is there a leader, and how many voters answer? Ask each one with a
client configuration without `peers`, or compare the `node_id` in the answer.

**What to do.**

- **The disk is full.** Free space, or grow the volume. Delete nothing inside
  the metadata directory: its files are the node's votes and log. On a
  co-located node, delete nothing inside the data directory either. The
  supervisor starts the node again; without one, start it by hand. It needs no
  repair, it catches up from the leader.
- **It restarts again and again.** The cause is still there: a node whose disk
  is still full starts, fails at its next write and ends. This alert may not
  see that, since the process can be gone before it is scraped, and
  [VtopMetaVoterMissing](#vtopmetavotermissing) starts its 10 minutes again
  each time a scrape finds the node up. Alert on the
  process as well: `up == 0`, the restart counter of the pod, or the unit's
  failed state. Read the last line of each run, and free space first. A unit
  that systemd has given up on needs `systemctl reset-failed` and a start.
- **The disk failed, or the log names damaged data.** Do not start the node
  empty under the same node id. An empty voter has forgotten the votes and
  entries it acknowledged, and can help elect a leader that lacks committed
  ones. Replace the voter: start a node with a new id, add it with
  `vtopctl meta add-learner`, wait until its `last_applied` has caught up in
  `vtopctl meta status`, then name the new set with
  `vtopctl meta change-membership --voters ...`, without the old node.
  Live-chaos scenario 03 does exactly this.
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
so in a warning, takes no record, and writes the mark as soon as space is back.
Do not restart it before that warning stops.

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
  --fencing-epoch <the range's current epoch> --seal-tail \
  --meta-config <meta client yaml> --topic <topic uuid>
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
`ATTESTED` line). With `--meta-config` and `--topic` the repair asks metadata
itself. It refuses, and names the leader and the epoch to give, if either is
not the recorded one. It also refuses a copy whose epoch history does not fit
the recorded epochs and boundaries; if that is the leader's own history, see
[the leader's epoch history is refused](lost-replica-disk.md#the-leaders-epoch-history-is-refused).
Without them it only warns that nothing was
checked, and a leader that was just deposed can still serve a copy at its old
epoch. `--into` must be a new, empty directory: `repair` refuses
one that holds data it did not write, and the stopped replica's own directory
still holds its segments and the mark. Set the data node config's `data_dir`
to the repaired directory and start the node again. It carries the source's
history and no mark; the replica rejoins through an ordinary session and
catches up. Keep the old directory until it has, then remove it. Do not delete
`fencing-epochs.broken` by hand to bring the old directory back: the history
beside it may have the hole the mark is there to refuse.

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
  --fencing-epoch <the range's current epoch> --seal-tail \
  --meta-config <meta client yaml> --topic <topic uuid>
```

[VtopEpochHistoryBroken](#vtopepochhistorybroken) says where each value comes
from. Then set the data node's `data_dir` to the new directory and start it.
Keep the old directory until the follower has caught up.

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
| `vtopctl meta range-lease` prints `expires_at_ms=never` | An administrative lease. It never runs out, so no other replica takes over, and its holder does not lead again after a crash | [Give the lease back](troubleshooting.md#a-range-without-a-leader-after-its-node-restarted) |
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

## VtopReplicaSetMismatch

**What it means.** For an hour the replica set in this node's configuration
(itself plus its `followers`, or `peers` on a candidate) has not been the one
metadata records for the range. `vtop_broker_replica_set_mismatch` is 1 on it.
A node with `role: follower` is not told the others, so it reports only a
recorded set that leaves it out.

**Why it matters.** Such a node cannot lead the range. While another replica
leads nothing is wrong: it follows and holds the records. When that leader
goes, there is one replica fewer to take over, and none if every other node
differs too. Then [VtopRangeWithoutLeader](#vtoprangewithoutleader) pages.

**What the node already did.** It keeps following, and refuses to be promoted,
because a majority of another set proves nothing about the recorded one. No
acknowledged record is at risk.

**What to check.** The node's log: the line "configured replica set is not the
one metadata records" (INFO, when it began) or "has differed from the one
metadata records" (WARN, once an hour) lists the members `only_recorded` and
`only_configured`. Then the record itself, with the node UUIDs and the
generation:

```bash
vtopctl meta replica-set --config meta-admin.yaml --topic-uuid T --range-uuid R
```

**What to do.**

| What you find | What to do |
|---|---|
| A change of the set was begun and not finished | Finish it, in the order of [change a range's replica set](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures). If the set is recorded and the new member has caught up, the old leader is the one left to restart |
| The set is right in metadata and wrong in the node's configuration | Give the node the recorded set and restart it on the disk it has |
| The node was removed from the set | Stop it |
| The configuration is what you want and it was never recorded | Make it a change of the set, one member at a time, as on that page |

Do not record a set only to end the alert. Writes are counted over the recorded
set, and recording one clears the lease, so the range elects a leader again.

**What it does not report.** Which followers are connected: that is
[VtopFollowerDisconnected](#vtopfollowerdisconnected). Nor a range whose set was
never recorded, nor a node without a `lease` block: there is nothing to compare
with. Nor a change of the record that this node could not read. While metadata
does not answer the node, the gauge keeps the last answer, 0 or 1. If metadata is
down for everyone the record cannot change, but if only this node is cut off it
can, and the gauge is then out of date. After 5 minutes the node's log says that
the recorded set "could not be read" (WARN, then once an hour). Let the node
reach metadata again before you act on its gauge, and read the record itself
with the command above.

**When it is safe to ignore.** While the set is being changed. The hour does
not run while the leader is filling a new member, so a long fill alone does not
fire it. A member rebuilt with `vtopctl node repair` during the change is not
seen as being filled, so that can.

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
   From feature level 11 that is the newest 1,024 epochs and every recorded
   promotion; each run of older epochs is one line (`folded=`).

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
- its newest snapshot is over 64 MiB. A snapshot may hold at most 256 MiB. A
  node that has to write a larger one cannot go on: its Raft core stops and it
  ends its process ([VtopMetaRaftStopped](#vtopmetaraftstopped)), and free disk
  space does not help. Every voter holds the same state, so they get there at
  about the same time.

Every metadata node keeps the whole state in memory and copies it again for each
snapshot, so a growing state is growing memory on all of them.

**What the node already did.** Nothing: it applies what the cluster commits.
It never drops a record to save space. From feature level 11 it keeps at most
1,024 of the epochs of a range that have no recorded promotion, and one record
for each run of older ones, so a range without a leader stops adding records
once it has that many.

**What to check.** `vtop_meta_state_records` and `vtop_meta_snapshot_bytes` over
the last days, for when the growth began.
[VtopFencingEpochChurn](#vtopfencingepochchurn) firing for a range is the usual
cause: each epoch leaves one transition record. Below feature level 11 (`vtopctl
meta node-versions` prints the level) those records are never removed. If no
range is churning, look for a client that creates topics, consumer groups or
cursors under new names. The rule is not scaled to the size of the cluster: with
hundreds of ranges, ordinary failovers alone can pass 1,000 records in 6 hours,
and the number should be raised.

**What to do.** Stop the cause; the growth stops with it. The records already
written stay below feature level 11. If they are transition records, upgrade
every node to v0.13.0 or later and raise the level to 11: the raise folds them
([what it gives
up](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)). Then restart
the metadata nodes one at a time, because a process may hold on to the memory it
had. Until the cause is fixed, give the metadata nodes memory for about three
times the snapshot's size on top of what they use.

**When it is safe to ignore.** After you created that many topics or groups on
purpose, over several hours. A bulk creation that has ended does not raise it.

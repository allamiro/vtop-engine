# Alert runbooks

One section per alert in
[`observability/prometheus/vtop-rules.yaml`](../../observability/prometheus/vtop-rules.yaml).
Each alert's `runbook_url` points at its section here, and
`scripts/check-alert-runbooks.py` fails CI when an alert has no section, a
link points at a heading that does not exist, or a section names an alert that
does not. The last section, [Batches stay VERIFIED](#batches-stay-verified), belongs to
a log line and a gauge, and to no alert. How to load the rules, and what each objective is, is on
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
the source. The row stays `REPLAY_REQUIRED` after the range was archived by a later
batch, until the next start sets it to `SUPERSEDED`. The ERROR line `batch failed` carries the batch id and which check
failed (`object verification failed`, `manifest verification failed`), and an
Object Lock failure is also an `object_lock_check_failed` event.

**What to check.**

- `vtopctl status --config <file>` names the newest batches that failed, each with
  its source, range, age, id and error. `vtopctl list-batches --state
  failed,replay_required --config <file>` lists them all. With `--json` it also has
  the object and the manifest. `--since 24h` leaves only the batches begun in the last
  day: one that was begun earlier and still waits is then missing.
- The engine's log lines for the batch id. The ERROR line `batch failed` carries it,
  with the `source`, its `range` and the `error`.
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
- `vtop_failed_total`, `vtop_batch_errors_total`, `vtop_verification_failures_total`,
  `vtop_upload_throttled_total` and `vtop_stage_duration_seconds{stage}`: which
  stage is failing or slow. A slow `state_write` stage points at the state
  store.
- The WARN line *source commits keep failing or do not answer*: the batches are
  archived and verified, and only the source does not take the commit. For Kafka,
  look at the group coordinator and the consumer group's ACLs. Reading and
  archiving go on, and the batches are committed when the source answers again. Do
  not restart the engine meanwhile: it can then archive them a second time.
- See [Data is not moving, or is missing](troubleshooting.md#data-is-not-moving-or-is-missing).

**What to do.** Fix the stage that is failing: the object store, its
credentials, the state store, or the network between them. Restarting the
engine does not fix a broken dependency. From v0.13.0 it does not lose data
either: recovery re-checks what was in flight, and waits when the object store
cannot be read. In earlier releases, do not restart the engine while the object
store is away or cannot be read, if files may be rotated away or Kafka retention
is short: see [Limitations](../reference/limitations.md).

**When it is safe to ignore.** When the engine is deliberately paused against
a store you have taken down for maintenance, and the alert is silenced for
that window. An idle source does not fire this alert: with nothing arriving,
`vtop_inflight_batches` stays at zero.

## VtopEngineDown

**What it means.** Prometheus has not been able to scrape the engine for 10
minutes. It is stopped, it ends at each start, or its metrics address cannot be
reached. Nothing is archived while it is down.

**What the engine already did.** What it had committed is safe. A batch that was
under way is finished or read again at the next start.

**What to check.** Is the process running, and how often has it started
(`systemctl status`, `kubectl describe pod`)? An engine that ends at a start says
why in its last ERROR line. If it runs, can Prometheus reach its metrics address?

**What to do.** Fix the reason and start it. Do it before the rotation or
retention of its sources removes data. If the ERROR line says that a state-store
request `did not complete within` its limit at each start, the ledger is larger
than that limit allows: raise `engine.state_store_timeout_seconds` (a read of the
whole ledger gets ten times the value), and see `engine.ledger_retention_days`. If it
says that a `ledger row ... cannot be read`, follow
[VtopLedgerRowUnreadable](#vtopledgerrowunreadable).

**What it does not see.** An engine whose target has gone from service discovery,
such as a deployment scaled to zero, has no `up` series. The rule names the job
`vtop-engine`: change it if yours has another name.

**When it is safe to ignore.** During a planned stop.

## VtopEngineNotCycling

**What it means.** The engine answers scrapes, at least some of the time, but it
has finished no pass over its sources for over 30 minutes and has committed
nothing. There are three usual reasons:

- one source blocks the pass. Sources are visited one after another, and a read
  from a hard-mounted network file system whose server is gone waits without a
  limit. Every other source then waits too, Kafka included;
- the process ends and starts again before its first pass is finished;
- whatever takes the engine's logs has stopped reading them. They go to stderr.
  If that is a pipe or a socket whose reader is still there but stuck, it fills
  up, and the engine waits at its next log line. Under systemd it is as a rule a
  socket to the journal.

**What the engine already did.** Nothing: it is waiting, or not running long
enough. `/healthz` can still answer.

**What to check.**

- The mounts under the source paths: does `ls` on each of them return?
- How often the process has started, and its last ERROR line.
- A start on a large ledger: recovery is still reading if the log has no ERROR
  line and the process uses CPU or disk.
- A start that compares large files with what is archived under other names
  (renamed or copied ones). From v0.13.0 the log says `comparing up to ... in
  all` before that if it is more than 1 GiB. `/healthz` answers meanwhile. An
  orderly stop waits until it is done; a kill loses nothing, but the next start
  begins again.
- The newest log line. If it is as old as the last pass and the mounts answer,
  look at what takes the logs. `ls -l /proc/PID/fd/2` shows where they go:
  `pipe:`, `socket:` or a file. As root, `grep . /proc/PID/task/*/wchan` names
  what each thread waits for. With the reader stuck, one of them shows
  `anon_pipe_write` for a pipe or `sock_alloc_send_pskb` for a socket. These are
  the names on Linux 7.0; another version can have others.

**What to do.** Bring the mount back, or get the reader of the logs going again;
the engine goes on by itself. If the mount cannot come back, take its path out of
the configuration and restart. If the logs need a new pipe or socket, restart too. A process
that waits for a hard mount does not react to a normal stop, and one that waits for
its logs may not. It then has to be killed, which loses nothing: what was not
committed is read again.

**When it is safe to ignore.** While one start works through a large ledger, or
one pass through a backlog that has not committed its first batch yet.

## VtopStreamNotCommitting

**What it means.** Batches of one stream (tenant, source type and format) have
failed for 30 minutes and none has committed. Other streams of the engine can be
fine, so [VtopNoCommits](#vtopnocommits) stays quiet.

**What the engine already did.** It committed nothing for the failed batches,
handed their ranges back to the source, and goes on trying.

**What to check.** The ERROR lines `batch failed` of the stream, and `batch ended in an
error before it was VERIFIED`. The second kind is a batch that the store took and
did not let the engine verify, for example because `s3:GetObject` is missing, one
whose ledger write failed, one whose manifest could not be written to
`engine.work_dir`, or one whose task crashed. Such batches count in
`vtop_batch_errors_total` and not in `vtop_failed_total`, and `vtopctl list-batches
--state failed` does not list them. With a template in `upload.bucket` or
`upload.prefix`, a bucket, key or permission that only this stream uses is the usual
cause.

**When it stays quiet.** The alert needs a failure in every 10 minutes. A store that
refuses connections or answers with an error gives that. One that takes a request and
then stays silent does not: with the defaults, such a request ends after up to 15
minutes (`upload.request_timeout_seconds: 300`, three attempts), so the alert can stay
away although nothing of the stream is archived. [VtopNoCommits](#vtopnocommits) has
that case only if the whole engine commits nothing and holds records it has read.

**What to do.** Fix the cause. The engine archives what the source still holds, with
no restart. Do it before the source's own rotation or retention removes the data.

**When it is safe to ignore.** Never for long: nothing of the stream is archived.

## VtopBatchesKeepFailing

**What it means.** A batch of the stream has failed in every 10 minutes for 2
hours, also if other batches of it commit. It can be one file or partition that
fails every time. What follows it there is not archived.

**What the engine already did.** As for
[VtopStreamNotCommitting](#vtopstreamnotcommitting).

**What to check.** The ERROR lines `batch failed` and `batch ended in an error before it
was VERIFIED`: do they name one source, or all of them? One source points at that file
or partition, and all of them at the store or the network.

**What to do.** Fix the cause before the source removes the data.

**When it is safe to ignore.** While a store that is known to be throttled or
partly down recovers, if the sources keep their data long enough.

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
[retention loss](../../observability/README.md#retention-loss). A partition whose
leader does not answer cannot be checked: the WARN *it is not known whether
retention has removed unread records* names the broker.

**What to check.** The WARN line for the topic, partition and offsets; the consumer lag
against the topic's `retention.ms` (`VtopSourceLagGrowing`); why the engine fell behind.
**The count is the most it can be:** what the client had fetched before retention
removed it can still be archived. `vtopctl audit-coverage` lists offsets that no batch
has as a `gap`, and passes all the same. It cannot see records that are missing inside a
batch: for that, compare `record_count` with the offsets of each `SOURCE_COMMITTED`
batch in `vtopctl list-batches --json`. Compaction and the markers of transactions make
fewer records than offsets, too. If only some partitions of a topic lost records, others
can have lost some without being counted, in releases before v0.13.0 or before the
engine first looked at the log after a start: see [Kafka partitions that wait behind a
backlog](troubleshooting.md#kafka-partitions-that-wait-behind-a-backlog).

**What to do.** Record the loss (topic, partition, offset range, time) for
whoever relies on the archive. Raise the topic's retention above the engine's
worst-case lag, and fix what made the engine fall behind.

**When it is safe to ignore.** Never, unless the archive turns out to hold every
record of the range. What it does not hold is gone; the alert is the notice.

## VtopSourceReplayRefused

**What it means.** A batch failed and its source refused to hand the range
back for re-reading, or refused the re-read. For a file source: the file was
truncated, replaced or rewritten in place, or rotated away and then removed,
compressed or truncated before the re-read. Or the file is there and could not be
opened or read for five minutes: that range is not lost, and the engine still tries.
For a Kafka source: the topic was
deleted and created again before the re-read
([VtopKafkaTopicRecreated](#vtopkafkatopicrecreated)). That range is missing from
the archive. The exceptions are the file that cannot be opened, and a range named at a
start, which a later batch can have archived: see the checks below.

**What the engine already did.** It counted the range in
`vtop_source_replay_refused_total` and logged an ERROR with the path or topic. It did
not archive anything in place of the missing range.

**What to check.** First, whether the ERROR line says `could not be read again for N s`.
Then the file is there, or may be, and the engine cannot open or read it. The line has
the reason, for example `Permission denied` or `Input/output error`. Let the engine's
user read the file and its directory, bring the mount back, or raise the limit on open
files. Do not remove the file. The engine tries at least once a minute and at every
start, and archives the range when it can, also when later lines of the file are
archived already. An earlier WARN line with `not given up: the engine tries again` names
the range. If it says `The state store has no row of it`, do not restart the engine before
the range is archived: a restart does not try it again. A stop then logs the ERROR line
`failed and is not archived, and the state store has no row of it`: keep the file, and
archive the range from a copy of it. If the reason is an `Input/output error` that stays,
the disk cannot read that part of the file: archive the range from a backup of the
file. Other files are archived meanwhile. It is archived when an INFO line says `a failed range is archived after all`,
or `its range was handed back to the source and will be re-read` and the batches after
that are committed. The counter does not go back, and the row of the failed batch stays
`REPLAY_REQUIRED` until the next start, which sets it to `SUPERSEDED`. If the file is
removed or replaced before that, the ERROR line `was named and counted before, and is
given up now` names the range: it was not archived as this range, and the counter does not rise
again. Judge it as described below for a line at a start.

Otherwise look at the ERROR lines `it will not be re-read`: one for each range, with the topic or path and
`range`. When it was the re-read of a file that failed, the line has only the path,
and the WARN line `its range was handed back` before it has the byte the range
starts at. For a file, whole-file or syslog spool source these lines are the sure sign,
except at a start (next paragraph):
[`vtopctl audit-coverage`](scrub-and-audit.md#coverage-audit) does not always
show the range as lost. For Kafka, the audit decides, with one exception: if the
WARN line `the brokers do not agree on the id of the kafka topic` follows the ERROR
line, go by the ERROR line, because the audit can then pass over the range. A line at
a start, `was not archived, and its topic was deleted and recreated since`, can name a range that a
later batch had archived; the audit lists as a `hole` only what is missing. A spool
that is removed after its range was handed back, and before it is read again, and a
removed file that the engine does not hold open, can be missed while the engine runs.
The next start then logs the line and counts the range.

For a file, whole-file or syslog spool source, the line `recovery could not hand an
incomplete range back to its source` can name a range that a later batch archived
before the file was deleted or replaced. A start looks for that batch in the ledger
and is then silent. It cannot tell for a file that was shorter than 4,096 bytes when
the batch failed and whose range was archived in other parts than it was read in (in
whole-file mode the usual case when the file has grown since), nor
for a syslog spool that was that short and has grown before its range was archived, nor
in releases before v0.13.0, which never look, nor, with a WARN line `is archived is not
known` for the range, among more than 10,000 later batches of its path. Nor can it tell, since v0.13.0, for a file
that seems to be made after the range was read, because its clock was set back or on
overlayfs ([known limitations](../reference/limitations.md)). Every start then repeats the
line. Its `start` field has the path and the inode. Look for the line of `vtopctl
audit-coverage` with the same path and inode. If it is not marked `skip`, its
`committed range(s) over [a, b)` covers the whole range, and no `hole` below it
touches the range, the range is in the archive. If there is no such line, or
several for that inode, treat the range as lost. `vtopctl list-batches` does not
decide it. `vtopctl --json list-batches --source <path>` has the `range` of each
batch, with the inode, but only the audit puts the ranges together.

If the ERROR line says `its file was written again`, the audit does not decide. It lists the
range as a `hole`, because a later read found other bytes up to the same end, and what is
archived there is what that read found. It says `hole` also if nothing is missing, with two exceptions.
One is a file that was put back to what it held at first and was archived then: a later batch with
the same end and the same digest of all bytes below it holds the range, if it does not begin above
it. The other is a failed batch that had stored its object before it failed, if the later batch of
exactly this range has the same one. The line of such a `hole` has the reason:
`the file was written again after the range was first read, or replaced by one with the same inode
number`. If it adds `Bytes below the range were changed`, that much is certain, but the range
itself can have been changed as well. `failed and never re-archived` in its place names a range that no
later batch of this file covers. The question is what the first read had found, and whether that
is missing. With `delete_after_commit`, first
copy the file to a name that no source pattern matches, because the engine can delete it while
you compare (see below):

1. Find the later batch. `vtopctl --json list-batches --source <path>` lists the newest first.
   It is the one whose `state` is `source_committed`, with the same `inode` and the same
   `end_byte` in its `range`, and a later `created_at` than the failed batch. If its
   `start_byte` is above that of the failed batch, the range was read in other parts: take
   the `source_committed` batches before it as well, down to the start of the failed range.
   If there is no such batch, or a part is missing between them, the archive does not have
   the range as it is in the file now: the later read can have failed too, and the engine
   then tries it again. Keep the file, it can be the only copy, and look again later.
2. For each of these batches take the object of its `object_uri`, decompress it, and compare
   its lines with the bytes from its `start_byte` to its `end_byte` in the file (the command
   below cuts them out). If they are the same, the archive has all that the file holds in this
   place now. If they differ, the file was changed once more, and what it holds there now is
   not in the archive. Keep the file, and archive it from a copy, as described below.
3. Ask what writes the file. If it fills a file out of order, as a download in several
   streams or a copy that sets the length first, the first read found NUL bytes where there
   is data now, and nothing is missing. If it changes what it has written before, the first
   content is not in the archive: take it from a copy of the file from before.

The row of the failed batch stays open, and no command closes it. So the ERROR line comes back
at every start and counts the range again, and every audit lists the `hole` and fails. Once the file is removed, the line gives another
reason (`nothing is at its path`); it is the same range if the path, the inode and the bytes
are the same. Once you have judged it, neither needs anything more for this range:
in a script, compare the holes that `vtopctl audit-coverage --json` lists with those you have judged.
Such a hole has the `reason` `written_again` or `written_again_below` there, and one that no
later batch of the file covers has none.

In releases before v0.13.0 the audit takes a file that was deleted and made again with the
same inode number and the same first bytes (it compares up to 4,096) for one file, unless
the new one was seen shorter than what had been read of the old one. The rows of the new file
can cover the range then: treat it as lost, unless you find its lines in the archive. From
v0.13.0 on the audit lists such a range as a `hole` or as `undecided`
([next section](#a-range-the-coverage-audit-lists-as-undecided)).

From v0.13.0, a batch that was `VERIFIED` when the engine stopped is named here only
once the object store has shown that its object is missing or damaged. Before v0.13.0
it was also named when the store could not be read at the start. Then the object can be
there: `vtopctl list-batches --json` has its `object_uri`.

What the audit reports for a range that is lost:

- For a Kafka topic that was deleted and created again it reports a `hole`, once
  the ledger shows that the topic is gone.
- For a file, whole-file or syslog spool source it reports a `hole` only if a later
  range of the same file was archived. A range at the end of what was archived of a
  file is listed as `pending`, and a file of which nothing was archived is not
  listed. The audit then passes, although the file is gone and nothing will read
  the range again. `vtopctl list-batches` still shows the batch as `FAILED` or
  `REPLAY_REQUIRED`, and each start of the engine repeats the ERROR line.

With `delete_after_commit`, a file that is still at its path is not deleted then. It is
counted in `vtop_file_delete_decisions_total{outcome="not_archived"}`, and a WARN line
says `were given up, and no batch is known to hold them`, once for each start. What is
left of the range can be in that file only. The engine does not delete such a file while the
range is marked as missing. One case takes the mark away: the file was written again, the later
content of the same range failed too, and that one is archived after the range was given up. The
file can then be deleted, so copy it before you compare. Nor does the engine compare the rest of
such a file with the archive. So the three steps above are not enough to
remove it: they judge the range, not the rest. To be rid of the file, have a copy of all of it
archived first, while the engine runs:

1. Wait until nothing writes to the file (`fuser <file>` names no process), and note its
   `sha256sum`.
2. Copy it to a name that no source pattern matches, on the same filesystem. Only without
   `whole_file`: if the last line has no newline at its end, add one to the copy, because the
   engine does not archive such a line. Note the size of the copy.
3. Rename the copy with `mv` to a name that a pattern matches and that no file has had before.
4. Wait until the copy is archived. `vtopctl --json list-batches --state source_committed
   --source <new path>` then lists batches whose ranges begin at byte 0, follow each other
   without a gap, and end at the size of the copy. That the copy is gone from its path is not
   enough to go by. If the first batch does not begin at byte 0, or a part is missing, keep
   the old file.
5. Take the `sha256sum` of the old file again. If it is still the same, remove the old file. If
   not, something wrote to it: begin again with another new name.

The lines of the file that were archived before are then in the archive twice, under both names.
In whole-file mode the copy is one more object with all of the file, and the older objects stay.
The engine deletes the copy itself, as it does any archived file. If the first content of the
range is missing, no copy of this file brings it back.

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

**When it is safe to ignore.** Once the range of a file that could not be opened is
archived. And for that Kafka line at a start, only if
`vtopctl audit-coverage` shows no `hole` for the range under the old topic's id and
the log has no `the brokers do not agree` line for that topic. For a file,
whole-file or syslog spool range named at a start, only if the audit shows it as
archived, as described above, and, if the line says `its file was written again`, the
three steps show that nothing is missing.
Otherwise never: a range is missing from the archive.

## A range the coverage audit lists as undecided

**What it means.** The last line of `vtopctl audit-coverage` is `coverage audit UNDECIDED`, and a
file or spool has a line like this one:

```text
part file /var/log/app/app.log (inode 1573012): ...
     undecided [14000, 28000): failed (b-01…); later rows cover it, but the ledger cannot show that they are of the same file
```

A batch of the bytes 14,000 to 28,000 failed. Later batches of the same path and inode number
hold these bytes. But a filesystem gives the inode number of a deleted file to the next one, and
the two can begin alike. If the file was replaced between the two batches, the bytes of the
first one are not in the archive. The rows do not say whether it was. No alert is raised: the audit runs
when you run it. The gauge is `vtop_coverage_audit_undecided_ranges` in its metrics file. While
[batches stay VERIFIED](#batches-stay-verified), the audit can also call their ranges a `hole`:
wait until they are committed, and run it again. That section also says what to do about a batch
that is never committed.

A WARN, `is taken as archived, without proof`, names the same range once: at a start, or in a running
engine when the re-read of another range of that file stopped for good and the file is not found, or
cannot be read at that moment, for example because a mount is away. A running engine also writes it when
it closes the row of a failed re-read for a batch that waits for the object store, or the row of such a
batch whose object turns out to be missing or wrong. No later start looks for the file
again. Only if the line goes on with `but its file cannot be opened now`, the row stays open and the
next start looks again.

Not every close without a proof has this WARN and is listed as undecided for it. In two cases the
engine closes the row of a failed batch without the mark. Both are of rows that record little, as those
of older releases:

- The row has no inode number or no first page, and the source is past the range. The log then has an
  INFO line with `its row does not say of which file`.
- The row has no digest, but its file is found: the file has the pages that the row and the later
  batches over the range record. What is between the pages is not compared.

**When it happens.** After an upgrade from v0.12 or earlier, for ranges that failed before it.
Later on a filesystem that does not say when a file was made (NFS, some FUSE mounts): there it is
normal for each log that was created while the store was away, and nothing is lost. After an outage
in which a file was cut to zero and written again (`copytruncate`), also for a range of the new
content that is archived. And
anywhere for a file that was replaced, or written over from its start, between the two batches:
then the range is probably lost.

**What to check.** Look at the lines that the archive has for the range:

1. Find the batches. The one in the brackets is the one that failed. The later ones have the same
   path, a range that covers it, and the state `source_committed`:

    ```bash
    vtopctl --json list-batches --config /etc/vtop/config.yaml --source /var/log/app/app.log
    ```

2. Download the object of the later one (`object_uri`) and look at the times in its lines. Lines
   that were written well before the row of the failed batch (its `created_at`) were in the file that
   failed: the range is archived. If all of them are later than that, the file is another one, and
   the range is lost.
3. For lines without a time, compare with another copy of the file, or ask what writes it whether
   and when it deleted the file or made it again.

**After an upgrade from v0.12 or earlier.** The audit can fail once for ranges that failed before
the upgrade, also when nothing is lost. Nothing the engine does later settles them, so look at each
of them once. If the file is still there, under its name or the one it was rotated to, this can be
quicker than its lines:

```bash
TZ=UTC stat -c '%i %w' /var/log/app/app.log
```

It prints the inode number and the time the file was made, in UTC as `created_at` is. If the number
is the one in the audit's line, and the file was made well before the `created_at` of the failed
batch, the file was not replaced: the range is archived. Well before means by several minutes more
than `batching.max_batch_age_seconds` (60 by default): a batch collects for that long before its row
is written. That does not hold if the file was written over in place (`copytruncate`), or if the
clock of the host was set back in between. With another number, a later time, a time close to
`created_at`, or a `-` in place of the time, look at the lines as above.

When you have looked at all ranges, go on with `--allow-undecided`, as the next paragraph says: the
audit passes again.

**What to do.** If the lines are there, nothing is wrong, and the audit cannot be told so for one
range: it lists the range until the row of the failed batch is pruned and its digest file is
removed. Run the audit with `--allow-undecided`. It lists such ranges and passes, and still fails for
a loss. The number in its last line does not show whether there is a new one: a range can go with a
prune while another one comes. So keep the list of those you have looked at, and compare with it:

```bash
vtopctl --json audit-coverage --config /etc/vtop/config.yaml --allow-undecided \
  | jq -c '.units[] | .unit as $of | .undecided[]? | [$of.path, $of.inode, .start, .end, .failed_batches]' \
  | sort > undecided-now
comm -13 undecided-looked-at undecided-now
```

`undecided-looked-at` is the `undecided-now` of the last time, after you looked at its ranges; the first
time it is an empty file. `comm` prints the ranges that are new, each with its file, its bytes and the
failed batches.

If the lines are not there, go on as for a lost range:
[VtopSourceReplayRefused](#vtopsourcereplayrefused).

### A range without a row

The line can also have no failed batch:

```text
     undecided [5000, 7000): the file was read on above this range, and the ledger has no row of that read for it; a row that covers it is of another read
```

The path and inode number had other content before: the file was written over in place
(`copytruncate`), or a new file has the inode number of a deleted one. The engine read the new
content from its start and later went on above the range. A file is read without a gap, so a row is
missing.

**If the engine that reads this file is running, let it run, and do not restart it.** It can still
be reading the range again. Without a row a restart does not try that, and the range is lost. Search
the engine's log for `The state store has no row of it`: such a line names the range and says to let the
engine run. Audit again after some minutes. If the file may be removed or rotated away meanwhile, copy
it first. Go on here once the engine has stopped, or if the line stays and the log does not name
the range.

These leave a ledger like that:

- A batch failed before its row could be written, because the state store did not take it. Later lines
  were archived, and the engine was started again. **The bytes are not in the archive.** Before
  the restart the log has a line with `The state store has no row of it`, and at the stop, if it was
  not killed, the ERROR line `failed and is not archived, and the state store has no row of it`.
- A release with a fault that skipped lines, such as the one of v0.7.0 to v0.12.6 after the host's
  clock was set back ([limitations](../reference/limitations.md)). The bytes are not in the
  archive either.
- Rows were pruned and the audit did not find their digest file: another `--digest-dir`, or the file
  was removed. The range is archived.
- Rows were deleted by hand.
- A release before v0.7.0 made a batch that began in the file before and went on in this one. Its row
  does not say from which byte on it read this one, so the range can be in the archive.
- The file was renamed, and the range is archived under its earlier name
  ([next section](#a-range-that-is-archived-under-an-earlier-name)).

Look for the log lines and for the digest files first. If neither explains it, look for the lines of
the range in the archive. If they are missing, take them from the file or from a copy of it. If the
file had no other content before, the same range is a `gap`: nothing covers it then, and the audit
fails also with `--allow-undecided`.

The audit cannot place each row above such a range for certain. So a failed batch above it can go
unnamed while this line is there. Look at the failed batches of the file in
`vtopctl list-batches` too.

### A range that is archived under an earlier name

The audit judges a file by its path and inode number. Two files can have the same inode number, one after
the other, and both can be renamed to the same name before all of them was read:

```text
app.log.1, the first file    [9000, 9500)
app.log,   the second file   [0, 9600)
app.log.1, the second file   [9600, 9800)
```

Everything is archived. But under the name `app.log.1` no row has the bytes 9,500 to 9,600, and the
audit lists them there: as `undecided`, without a failed batch, or as a `gap` if the two files begin
with the same 4,096 bytes. The copies that `copytruncate` makes can leave the same line. Releases
before v0.13.0 list only the `gap`.

**If a step below is not clear, or cannot be done, treat the range as lost.** If the file still
exists, copy it to a new name that a pattern matches: the copy is read from its start. What was archived
of the file before is then archived twice.

It is this case if all of the following is so:

1. The path in the line is one that the file was rotated to.
2. `vtopctl --json list-batches --source` with the name before that (`/var/log/app/app.log`) shows
   batches in the state `source_committed` that hold every byte of the range. They have the inode
   number of the line, or another one if the file was copied and not renamed. This command reads the
   ledger only. If rows were pruned, look in the digest files too (`--digest-dir` of the audit).
3. The last of these ends where the range in the line ends (9,600), and was made before the batch of
   the rotated name that begins there.
4. The object of that last batch ends with the lines that come right before the first line in the object of
   the batch that begins there. Compare with the file, or with a copy of it.
5. The same is so for every other batch that holds a part of the range, from the last one down to the one
   that holds its first byte: each ends with the lines that come right before the first line of the next.
   If one does not, the range is lost, or a part of it.

Look at the lines, not only at the batches, and at every batch. The first three are also so if a file
was written over in place under its earlier name, and then the range is lost. The last batch can be of
the new content and the one below it of the old. For that reason the audit does not pass
over the range by itself. If it is archived, go on as for other undecided ranges: keep it in the list of
those you have looked at, and use `--allow-undecided`. For a `gap` there is no such flag. The audit
fails until the rows are pruned and their digest files are removed.

**When it is safe to ignore.** An undecided range of either kind: only once you have looked at it.

## VtopRecoveryLedgerWriteFailed

**What it means.** At startup, recovery decided to re-read a range (a batch
that failed, or one left unfinished by a crash) and the state store refused
the write that records that decision. The state store refusing writes is the
problem to fix. What happens to the range depends on where it is:

- Nothing above it was committed. Recovery held the range instead of
  rewinding it. Nothing is lost: a held range holds back every `VERIFIED` range
  above it in its source unit, and a rewind above it starts at the held range,
  so the range is read again with the ranges above it. Those ranges are archived
  twice.
- Ranges above it are committed already (file, whole-file and syslog spool
  sources). This process does not read the range again; the next start does,
  if the file is still there. Until then the file can hold the only copy, so
  keep it: do not remove it, and do not let a rotation remove it. With
  `delete_after_commit` the engine does not delete it. The ERROR line says
  `this process leaves it; the next start decides again`. If the file could
  not be opened at this start either, the line is the one of the first case
  (`The engine did not hand it back on its own`). So if in doubt,
  keep the file, or the Kafka topic, until the range is archived.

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
store refuses may be a commit, and a range below what is committed waits for
the restart.

## VtopLedgerRowUnreadable

**What it means.** A value in the state ledger is not what its column is for: text where
a number belongs, nothing where every release writes something, or a position (a byte
or an offset) that is missing. No release writes such a row. It was changed by hand, or
the disk, a copy or a restore damaged it.

**What the engine already did.** It logged one ERROR for the row and the column, once
a day, however often it is read: `event=ledger_row_unreadable`, with `table`,
`column` and `row`. The line does not have the value. The engine takes nothing for
archived because of the row, and never starts a source at its beginning, or a Kafka
partition by `auto_offset_reset`, instead of an answer.

- **A running engine** goes on with the other files, spools and partitions. While an
  open row cannot be read, it does not delete a file that an earlier run archived
  (`delete_after_commit`), and cannot tell of a failed range whether the ledger still has
  a row of it.
- **A start is refused** and the program ends with the same message, whichever file,
  spool or partition the row is of. `process-once` and `replay` end the same way, with
  exit status 1. Under systemd or Kubernetes that is a restart loop. As a rule this alert
  cannot see it, because the program ends before it is scraped, and
  [VtopEngineDown](#vtopenginedown) is what fires. If a scrape gets through now and then,
  it is [VtopEngineNotCycling](#vtopenginenotcycling).
- `/healthz` and `/readyz` do not show it. They answer for the program, not for the rows.

**What to check.** The ERROR line, for the row and the column. In the audit trail
(table `audit_events`) the row is a `seq`, and has nothing to do with a source. Then why:
who wrote to the ledger, and whether the disk has errors. If more than one row is
named, or SQLite's `PRAGMA integrity_check` does not print `ok`, take the ledger for damaged
as a whole and restore it.

**What to do.**

1. Stop every engine on this ledger, and every scheduled `vtopctl`. Keep the source: delete
   and rotate no file, and see that the topic's retention does not run out.
2. With every engine stopped, make a copy of the ledger, before the first correction and
   before a restore. `/backup` is a directory on another disk:

   ```bash
   umask 077
   # SQLite
   sqlite3 /var/lib/vtop/state.db ".backup '/backup/before-repair.db'"
   # PostgreSQL
   pg_dump --format=custom --file=/backup/before-repair.dump "$VTOP_STATE_STORE"
   ```

   If `sqlite3` ends with an error, copy the file as it is, with its `-wal` and `-shm`.
3. Restore the last [backup](backup-and-recovery.md) that does not have the damage. This is
   the safe way: what was archived since is read and archived once more, and nothing is
   lost while the sources still have it.
4. Only without a backup, find the right value of the one row. Look at it first:

   ```bash
   sqlite3 -line /var/lib/vtop/state.db "SELECT * FROM batches WHERE batch_id = '<row>'"
   psql "$VTOP_STATE_STORE" -x -c "SELECT * FROM batches WHERE batch_id = '<row>'"
   ```

   On SQLite, if the message says `it is not JSON`, look for every such row. The engine
   names one at a time, and while one is left it cannot make its indexes again after step 5.
   Correct them all in one transaction, with an `UPDATE` for each:

   ```sql
   -- Rows that are not JSON (SQLite)
   SELECT batch_id FROM batches
    WHERE NOT json_valid(progress_start_json) OR NOT json_valid(progress_end_json);
   ```

   | Damaged | Where the right value is |
   |---|---|
   | `source_type` | In both `progress_..._json` columns, as `source_type`. |
   | `path`, `inode`, `topic`, `partition`, `consumer_group`, `topic_id`, and the start (`start_byte`, `start_offset`) | In the other `progress_..._json` column of the row, under the same name. |
   | The end (`end_byte`, `end_offset`) | Only in the archive: `source_progress` in the manifest that `manifest_uri` names. A row without a `manifest_uri` has it nowhere else. |
   | The whole of a `progress_..._json` column | The manifest's `source_progress`. For Kafka, add the `topic_id` of the other column if it has one. |
   | `created_at` | Nowhere to the letter. `sealed_at` in the row is a little later. The value has to sort between those of the rows of the same source before and after it, and is a time such as `2026-07-01T10:00:00.000000000+00:00`. |

   **If you cannot find it, do not guess.** Leave the ledger and the source as they are, and
   take the way for [a lost ledger](disaster-recovery.md#the-ledger-is-lost-with-no-backup):
   it archives what the source still has, and loses nothing of that.
5. Set that one column, and no other. `<value>` is its whole new content, with each `'` in it
   written twice. The commands are for `progress_end_json`; put another column in its place if
   that is the damaged one.

   With SQLite, `sqlite3 /var/lib/vtop/state.db`. Four indexes have fields of
   `progress_end_json`. If the old value is not JSON, SQLite cannot take the row out of
   them, and ends every `UPDATE` and `DELETE` of it with `malformed JSON`. So they go first,
   and the engine makes them again when it opens the ledger:

   ```sql
   -- SQLite
   BEGIN IMMEDIATE;
   DROP INDEX IF EXISTS idx_batches_commit_cursor;
   DROP INDEX IF EXISTS idx_batches_commit_newest;
   DROP INDEX IF EXISTS idx_batches_kafka_max_end;
   DROP INDEX IF EXISTS idx_batches_kafka_id_newest;
   UPDATE batches SET progress_end_json = '<value>' WHERE batch_id = '<row>';
   COMMIT;
   ```

   With PostgreSQL, `psql -v ON_ERROR_STOP=1` as the owner of the table. A trigger refuses to
   change a committed row. It is off only inside the transaction, so that no other session
   ever writes without it, and an engine does not start while it is off:

   ```sql
   -- PostgreSQL
   BEGIN;
   ALTER TABLE batches DISABLE TRIGGER trg_commit_after_verify;
   UPDATE batches SET progress_end_json = '<value>' WHERE batch_id = '<row>';
   ALTER TABLE batches ENABLE TRIGGER trg_commit_after_verify;
   COMMIT;
   ```

   By itself, PostgreSQL refuses a `progress_end_json` that is not JSON, and an `end_byte` or
   `end_offset` in it that is no whole number, because its indexes have them. Nobody wrote
   such a value there by hand: look for a damaged disk or index.
6. Start the engine, then compare the sources with the archive with
   [`vtopctl audit-coverage`](scrub-and-audit.md).

**What a wrong value costs.** It depends on the `state` of the row:

- **Committed** (`source_committed`). The range is archived. The last such row of a file or a
  partition is where its source goes on.
- **Open** (every other state but `superseded`). The range is **not** archived. If a later
  range of the same file or spool is committed, this row is all that says that something is
  missing below it, and the engine archives what the row says, and no more.

| Wrong | In a committed row | In an open row |
|---|---|---|
| The end, too high | Kafka and spools: **records are lost.** The source goes on above what was archived. A file is read again from its beginning, because its last bytes do not fit the row. | A file with a later range committed: **the range is lost**, its last bytes do not fit the row. Otherwise nothing. |
| The end, too low | Kafka and spools: records are archived twice. A file is read again from its beginning. | With a later range committed: **the records above it are lost**, for a file the whole range. Otherwise nothing. |
| The start, too high | Nothing at a start. | **The records below it are lost**, but for a spool with no later range committed: that one is read on from where it is committed. |
| The start, too low | Nothing at a start, but a range that failed below it can count as archived (1). | Files and spools: the records above it that were archived before are archived twice. Kafka: nothing. |
| `topic`, `partition` or `consumer_group` of another partition or group | The range is archived twice. **The other partition loses records:** it goes on at an offset that is not its own. The same holds for another group (1). | The other partition goes on at an offset that is not its own, and **loses the records below it.** The same holds for another group (1). |
| `path`, to one where no file is | The range is archived twice. | Spools, with a later range committed: **the range is lost.** Files: what follows it is archived twice, under both paths, and so is the range itself if no later one is committed. |
| `path` and `inode` of another file | The range is archived twice, and so is what was archived of the other file. | With a later range committed: **the range is lost.** What was archived of another spool is archived twice if its filesystem does not keep the time a file was made (NFS, ext4 with 128-byte inodes). Otherwise nothing. |
| `inode` | The range is archived twice, for a spool all of it that is still in the file. | With a later range committed: **the range is lost.** Otherwise a spool is read again from its beginning, and what was archived of it is archived twice; a file costs nothing. |
| `topic_id` | The range is archived twice (1). | Nothing (1). |
| `source_type` of another source | The range is archived twice. | Nothing. |
| `state` set to `source_committed` | | **The range is lost.** |
| The row deleted | The range is archived twice. | With a later range committed: **the range is lost.** |
| `created_at` | It decides which row is the last. Too early: an older position, and records are archived twice (1). Too late: every start goes on at this row again, and what was archived since is archived twice (1). | Nothing (1). |

So no direction of a wrong end or start is the safe one for every row. (1) is from reading
the code. The other lines are what the engine did in a test with that value wrong
(`crates/vtop-cli/tests/unreadable_ledger_rows/repairs.rs`). A lost range is
an ERROR and counts in `vtop_source_replay_refused_total` only where the file does not fit the
row. Otherwise nothing but `audit-coverage` reports it, so run that whatever you changed.

**When it is safe to ignore.** Never. The engine cannot start again before the row is put
right.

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
Then the events that name a session file. None of them loses data, and each
says what to do:

| Event | What happened | What you do |
|---|---|---|
| `multipart_session_kept` | The upload failed and its batch is replayed. The session is resumed, unless the message says that its file could not be read or renamed; then the batch fails until it can be | Nothing, unless it repeats. Then check the link to the store or, for the file, what the message names: the limit of open files, memory, the directory's owner and permissions |
| `multipart_session_set_aside` | This release cannot use the file. It is kept under the name in the message, and the object went on with a new upload | Nothing for the object. If the file cannot be read, find out why. A newer release's file is that release's to clean up |
| `multipart_session_unreadable` | The file was damaged and a new upload took its place; or, once per sweep, how many files the sweep could not read and kept | Keep the bucket's lifecycle rule. Once it has ended the uploads, the files can be deleted |
| `multipart_abort_failed` | The store refused to abort an upload. Its session is kept for the next sweep, unless the upload had just begun and holds no parts | If it repeats, allow the role `s3:AbortMultipartUpload`, or leave the parts to the lifecycle rule |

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

## VtopSourceReadErrors

**What it means.** Reads have failed in every 5 minutes for over 15 minutes. It
can be one source all the time, or several in turn, or one that fails and
recovers again and again: the counter does not name the source. What a source
holds is not archived while its reads fail.

**Which sources it covers.** All of them: `file` (whole-file mode too),
`syslog_spool` and `kafka`. The labels name the type and the tenant, not the
source, because a path in a label would make a series for each file.

**What the engine already did.** It skipped the source for that pass, went on with
the others and tries again on every pass. It committed nothing for the failed
reads, so nothing is skipped for good.

**What to check.** The WARN lines `source read failed; skipping this cycle`
(they name the source) and `adapter read pass failed; skipping this cycle` (a
whole pass of one source type failed), and the ERROR lines `process cycle error`
(the sources could not be listed). While a source keeps failing, its WARN line comes
once a minute, and `suppressed` in it says how often it was left out. One pass names
at most 100 sources; one line more gives the number of the others. While they cannot
be read, those are named a minute later, before the first 100 come again. DEBUG names
all of them. Usual reasons:

- a file or its directory that the engine's user may not read. The line then names
  the directory if the engine cannot list it: how many files it holds is not known.
  With a pattern such as `/var/log/*/app.log`, every directory that the user may not
  search is named and counted, also one that holds no `app.log`: the engine cannot
  know. So is a link that points to itself, or to a single file below a closed
  directory: the engine cannot know what is behind it;
- a mount that is gone, or a disk with read errors (the lines before a place
  that cannot be read are archived; not those of a file read whole, or of a
  range that failed before and is read again to its end);
- one record longer than `batching.max_bytes`, or, in whole-file mode, a file
  over it;
- a Kafka cluster that cannot be reached, an access rule that refuses the topic or
  the consumer group, or brokers that list the topics and then do not answer a read.

**What to do.** Fix that reason. The engine picks the source up where it
stopped, with no restart. Do it before the source's rotation or retention
removes the data ([VtopRetentionLoss](#vtopretentionloss)). A file or directory
that is not meant to be archived should not match a pattern: narrow the pattern. A
pattern like `/var/log/**/*.log` also covers directories that only root may open. Of
these, `lost+found` is left out by itself.

**What it does not see.** Two cases are left out without a line:

- a file or directory whose name is not valid UTF-8;
- behind a `**` in a pattern: with `/logs/**/app.log`, a file that the engine may not
  look up in a directory it may still list (`/logs/**/*.log` shows it), and with
  `/logs/**/*/app.log`, a link to a directory below a closed one.

Releases up to v0.12.11 left out every file and directory they could not look up, and
did not count a Kafka cluster that nobody could reach. The one-shot commands
`process-once` and `replay` serve no metrics.

It also misses a source whose passes are more than 5 minutes apart, because the
time between two errors is then longer than the rule's window. Passes are normally
seconds apart, and up to a minute while batches fail. They are further apart with a
large `batching.idle_poll_interval_ms`, or when one pass over a large backlog takes
minutes. Then raise both numbers of the rule: the window to at least twice the
longest time between two passes, and `for` to that window plus 15 minutes.

**When it is safe to ignore.** During planned work on the source, such as a mount
or a Kafka cluster that is away for longer than 15 minutes, while the source keeps its data until it
is back.

## VtopSourcePatternEmpty

**What it means.** A pattern under `paths` has matched no file for 30 minutes, or no
Kafka topic is there to read.
Nothing is archived for it. No read fails, because there is nothing to read, so
no other alert has to fire.

**Which sources it covers.** `file` (whole-file mode too) and `syslog_spool`.
For `kafka` the value is 1 while the brokers list no topic that
`topic_include_regex` and `topic_exclude_regex` allow. The WARN line is then `no kafka
topic to read`: check the two patterns, and that the engine's principal may describe
the topics. One topic of several that goes missing is
[VtopKafkaTopicNotListed](#vtopkafkatopicnotlisted).

**What the engine already did.** It looks again on every pass and reads what
appears. It goes on with the other patterns.

**What to check.** The WARN line names the pattern and the directory it looks in:

- `source pattern matches no file`: it has matched nothing since the engine
  started;
- `source pattern no longer matches any file`: it did match, and has not for a
  minute.

`directory_exists=false` points at a mount that did not come back or a directory
that was renamed. With `true`, the disk can still be missing: an empty mount
point is a directory too. Compare `mount` or `findmnt` with what you expect.
Otherwise the application writes elsewhere or not at all, or the pattern is
misspelled.

**What to do.** Mount the disk or correct the pattern. Files that appear are
read without a restart; a changed pattern needs one. What was rotated and
removed before the engine could read it is lost.

**When it is safe to ignore.** For an application that writes only now and then.
If a pattern is meant to be empty most of the time, silence the alert for that
instance, or leave the pattern out until it is needed.

**What it does not see.** With `delete_after_commit` an empty directory is the
normal state, so only a directory that is gone counts. An empty mount point is
then not noticed. Two patterns that match the same files both count as matched.

## VtopKafkaTopicNotListed

**What it means.** A topic this engine reads has been missing from the brokers'
list for a minute. It was deleted, or the engine's principal may no longer describe
it. For a listing of all topics the brokers do not tell the two apart: they leave
the topic out.

**Which sources it covers.** `kafka` only. For files and spools see
[VtopSourcePatternEmpty](#vtopsourcepatternempty).

**What the engine already did.** It goes on with the other topics. The WARN line `the
brokers no longer list kafka topic(s) this engine reads` names what is missing, ten
at most. It asks again on every pass, and an INFO line says when a topic is back.

**What to check.** Ask with a principal that may see everything:

```bash
kafka-topics.sh --bootstrap-server BROKER --describe --topic TOPIC
kafka-acls.sh --bootstrap-server BROKER --list --topic TOPIC
```

**What to do.**

- **The topic exists.** Give the engine's principal `Describe` and `Read` on it again.
  The engine goes on where it was, without a restart. Do it before the topic's
  retention removes the records that were not read.
- **The topic was deleted on purpose.** Nothing. What the engine had not read by then
  is not in the archive.

**When it is safe to ignore.** Where topics are created and deleted all the time.
Exclude those topics with `topic_exclude_regex`, or silence the alert.

**After a restart** the engine compares the first list with its ledger, and names the
topics that the ledger has and the brokers do not list. That line comes at every
start and does not raise this alert. It ends when the topic is excluded. `process-once`
prints the topics too.

## VtopKafkaPartitionUnreadable

**What it means.** The next batch of a Kafka partition cannot be read: it is damaged,
it cannot be decompressed, or the partition's leader refuses the fetch.

**What the engine already did.** It archived what came before that batch, left the
partition out, and goes on with every other one. It tries the partition again every
minute, and an INFO line says when it can be read. It skips nothing, so nothing behind
the batch is archived, and the topic's retention goes on.

**What to check.** The ERROR line `a kafka partition cannot be read from this offset on`
names the topic, the partition, the offset and the error. It comes every ten minutes.

| The error says | Usual cause |
|---|---|
| `Bad message format`, `corrupt` | the batch is damaged on the leader's disk |
| `Decompression failure`, `unsupported` | the batch is damaged, or compressed with a method this build cannot read |
| `Topic authorization failed` | the engine's principal may no longer read the topic |
| `Auto offset reset` | `auto_offset_reset` is not `earliest` or `latest`, and the log no longer has the offset |
| `Unknown broker error` | the leader cannot read its own log: see the broker's log |

Ask whether another client can read the batch:

```bash
kafka-console-consumer.sh --bootstrap-server BROKER --topic TOPIC \
  --partition PARTITION --offset OFFSET --max-messages 1
```

**What to do.**

- **Another replica has a good copy.** Make its broker the leader of the partition, and
  let the damaged replica copy the log again. The engine goes on within a minute, without a
  restart.
- **Rights are missing.** Give the engine's principal `Read` on the topic.
- **No good copy is left.** The records of the batch cannot be archived. Find the first
  offset behind it with the command above, then remove what is below. **This deletes
  records of the topic for every consumer**, so first check that the others are past it.
  The broker refuses it for a topic whose `cleanup.policy` is `compact` alone.

    ```bash
    echo '{"version":1,"partitions":[{"topic":"TOPIC","partition":PARTITION,"offset":FIRST_BEHIND}]}' > below.json
    kafka-delete-records.sh --bootstrap-server BROKER --offset-json-file below.json
    ```

    The engine goes on there within a minute, and counts the removed records in
    `vtop_retention_lost_records_total`. With `auto_offset_reset: error` it stays left out,
    with the error `Auto offset reset`: set `earliest` and restart the engine.

**When it is safe to ignore.** Never: the partition is not archived.

## VtopKafkaPartitionWaiting

**What it means.** A Kafka partition holds records, and the engine has read none of them for
over half an hour. No read fails: the partition waits.

**What the engine already did.** It reads the other partitions. Nothing is skipped: a
partition that waits is read from where it stands once it has its turn. What retention
removes before that is lost: `vtop_retention_lost_records_total` counts it, and
`VtopRetentionLoss` fires. **What was removed while the engine was stopped, or before its
first look at the log, is not counted for a partition that nothing was archived of yet**,
since the engine keeps no position of it
([retention loss](../../observability/README.md#retention-loss)).

**What to check.** The WARN line `kafka partitions are still waiting` comes once a minute from
ten minutes on. `partitions` is how many wait, `lag` how many offsets they are behind in all,
and `named` lists the ten that have waited longest, each with its lag.
A partition that is not assigned yet, because its start or the topic's id is not known, is not
among them and has lines of its own. The wait counts from the first look after a start of the
engine, so a restart begins it again.

| What you see | Usual cause |
|---|---|
| Many partitions of one topic, while others of it are archived | a backlog that is still read with pauses ([when, and what to do](troubleshooting.md#kafka-partitions-that-wait-behind-a-backlog)) |
| Most partitions, and `vtop_commits_total` rises slowly or not at all | the object store takes less than arrives |
| One partition, and the others are read to their ends | its leader, or a record that cannot be archived: look for lines that name the partition |
| Lines that say `re-assigned after stall` for it | the engine has tried to start it again |

**What to do.**

1. **Raise the topic's retention first**, `retention.ms` and `retention.bytes`. It has to be
   longer than the backlog takes at the pace the engine archives now.
2. Remove the cause: the store's throughput or throttling, or the record or the broker that
   the other lines name.
3. If retention will reach single partitions first, see how to save those under
   [Kafka partitions that wait behind a backlog](troubleshooting.md#kafka-partitions-that-wait-behind-a-backlog).

Do not start a second engine to share the work: each engine reads every partition, and
everything is archived twice.

**When it is safe to ignore.** While a backlog is worked off, if the topic keeps its records
for much longer than that takes.

## VtopKafkaTransactionOpen

**What it means.** A transaction in a Kafka partition has been open for over 20 minutes.
By default a broker lets none be open for longer than 15. Kafka gives a
consumer nothing from its first record on, records of other producers included, and names
that offset as the end of the log. So the consumer group shows no lag.

**What the engine already did.** It archived everything before that offset. It reads the
rest, without a restart, as soon as the transaction ends. `process-once` names such a
partition too, at once.

**What to check.** The WARN line `a kafka partition is not read past a transaction that
stays open` names the topic, the partition, up to where it is read (`read_to`) and the end
of the log. Then ask the broker who holds it (Kafka 3.0 or later; on a cluster that asks
for a login, add `--command-config FILE` before the subcommand):

```bash
kafka-transactions.sh --bootstrap-server BROKER describe-producers --topic TOPIC --partition PARTITION
kafka-transactions.sh --bootstrap-server BROKER list
```

The producer to look for has a number under `CurrentTransactionStartOffset`. With several,
it is the one with the lowest.

**What to do.**

- **The producer runs, and its transactions are long.** Nothing: the records come when it
  commits. Its `transaction.timeout.ms` must be well below the topic's retention. Over 20
  minutes takes a raised `transaction.max.timeout.ms` on the broker. If you did that on
  purpose, silence the alert: it cannot tell your transactions from one that hangs.
- **The producer hangs or is gone.** Start it again with the same `transactional.id`: that
  ends the old transaction. The broker does it too, after `transaction.timeout.ms`.
- **Nobody ends it, and the broker does not either.** End it by hand, once you are sure
  that its producer is gone: `abort` also discards the records of one that still runs. No
  consumer is given the records of an aborted transaction, so they are not archived. All
  other records behind it are. START_OFFSET is its `CurrentTransactionStartOffset`:

    ```bash
    kafka-transactions.sh --bootstrap-server BROKER abort --topic TOPIC --partition PARTITION --start-offset START_OFFSET
    ```

**When it is safe to ignore.** Only while the topic's retention is much longer than the
transaction. What retention removes behind an open transaction was never read.

## VtopKafkaTopicRecreated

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
  offset for the partition, or only the one where it started to read it. This partition is read from its beginning, and nothing has
  to be done for it. **If the topic was recreated, check its other partitions** as
  described below: one whose new log is already longer than the old position is read on
  from there, and in releases before v0.13.0 with `auto_offset_reset: latest` one that
  the ledger does not name starts at the end of its log.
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
  than that, Kafka answers out of range, and the engine reads the log from its start
  (releases before v0.13.0 with `latest`: from its end). If it is
  as long or longer, **the records below the position are skipped without an
  error**.

While they ran, releases up to v0.12.12 never moved the position, whatever the broker
said, and a start did so only if it learned the new id at once. A
ledger can still hold such a gap. This release names it at every start, in a WARN
line: `records of the kafka topic ... are probably missing from the archive`, with
each partition and range. `process-once` prints the topics too, also beside `no records
available`, because another run does not read these records. Do not delete the topic
before they are read.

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
   for each partition, with `--to-latest` for one that is to begin at its end: one
   without an offset is read from its beginning. A mirror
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

## VtopRecordedObjectRejected

**What it means.** A replay looked at the object an earlier attempt had uploaded
for the same range, and could not use it: it is damaged, gone, unreadable,
confirmed by its size only, or outside the configured bucket and prefix.

**Which sources it covers.** All of them, since any source can have a replay. It
is a matter of the upload backend: only `awscli`, `minio` and `s3cmd` make this
check. The other backends name objects by their content and count a damaged one
as `fallback_differs` or `fallback_unreadable`, which has no alert.

**What the engine already did.** It wrote the batch as a second object, verified
that one, and left the first as it is. Nothing is lost.

**What to check.** The WARN event `object_key_adopt_rejected`: `key` is the
object, `reason` says what was wrong with it, `earlier_batch_id` the attempt.

**What to do.** Run [`vtopctl scrub`](scrub-and-audit.md#scrub). It says whether
a committed batch names that key, and whether other objects are damaged too. If
the object is damaged or gone, find out what writes to or deletes from the
bucket. If the reason is the size only, the backend cannot hash what is stored:
see [VtopSizeOnlyVerification](#vtopsizeonlyverification).

**When it is safe to ignore.** Right after the bucket or the prefix in the
configuration was changed: objects of earlier attempts are then outside it.

## VtopFileOpenedAtDelete

**What it means.** `sources.file.delete_after_commit` removed a file, and a
process opened it between the engine's last check and the delete. All the file held
until then is archived. What that process writes to it now is not.

**Which sources it covers.** `file` only, in whole-file mode too. The spool and
Kafka sources never delete what they read. It needs `delete_after_commit`.

**What the engine already did.** It deleted that name of the file, because an open
cannot be undone, and logged the path. The log line says which of three cases it
is:

| Log line | What the process writes | What to do |
|---|---|---|
| ERROR, `it was unlinked anyway` | Is gone when the process closes the file | Save it now, as below |
| ERROR, `the file still has N other name(s)` | Stays in the file under its other name (a hard link), and is not archived | Add a pattern that matches the other name. Lines archived before can then be archived again |
| WARN, `is still named ...` | Is archived from the other name | Nothing |

**What to check.** The log line for the path. For the first case, the process:
`lsof +L1` on Linux lists files that have no name left and are still open.

**What to do.** In the first case act now, because the data is there only while
the process holds the file. Copy the file from `/proc/<pid>/fd/<number>` to a
place that no source pattern matches. The new lines are at its end: put only those
in a file that a pattern matches, or the lines before them are archived twice. In
every case, have the writer keep the file open while it uses it, or stay off it
until `delete_quiet_seconds` has passed.

**When it is safe to ignore.** When the process only read the file (a backup, a
virus scanner, `tail`), or when the line is the WARN described above. The counter
cannot tell these apart.

## VtopFileNotArchived

**What it means.** `sources.file.delete_after_commit` was due to delete a file and kept
it, because a part of it is not in the archive, or not as the file holds it now. Nothing is
lost while the file is there. The archive can have wrong bytes for it.

**Which sources it covers.** `file` only, in whole-file mode too. It needs
`delete_after_commit`: without it no file is compared, and nothing tells of this. A syslog
spool that is written out of order can have the same wrong bytes in the archive, and
nothing says so.

**What the engine already did.** It kept the file and named it in a WARN line, with
`not deleting` or, for a range that was given up, with `was not deleted`. It does not archive
the file again by itself.

**When it comes again.** The line comes once in each run of the engine. After a restart the
file is compared again, named again and counted again, so the alert comes back too.
`process-once` without a quiet period reads the file once more in every run. The alert ends by
itself after an hour. That does not mean that it is done: the file stays, and is still the only
copy, until you have acted.

**What to check.** What the log line says of the file:

| Log line | What happened | What the archive has |
|---|---|---|
| `are not the ones that were archived` | A part was written after the engine had read it: a download in several streams, a copy that sets the length first, late writes over a network, or a rewrite | NUL bytes or the old bytes in that part |
| `A range of it failed and was read again`, after that | The file was changed between the two reads of that range, and changed back since | What the file held in between |
| Any other | A failed range of the file was given up ([VtopSourceReplayRefused](#vtopsourcereplayrefused)) | Nothing of that range |

**What to do.** Wait until nothing writes to the file any more. Copy it to a new name that
a source pattern matches: all of it is archived again, and the copy is deleted after that.
Then remove the old file. The first objects stay in the archive. So that it does not happen
again, have such files written under a name that no pattern matches, and renamed when they are
complete. Look for other files that the same program wrote and that were deleted before v0.13.0:
their records in the archive have long runs of NUL bytes.

**When it is safe to ignore.** Never before the file is archived again: it can be the only
copy.

**What this alert does not cover.** A file can also stay because the engine cannot tell. It is
then counted in `vtop_file_delete_decisions_total` as `unprovable` (there is no digest to compare
it with, as for a file that a release before v0.12.0 archived a part of, or that a release before
v0.13.0 read a failed range of again; or the ledger has no row of a part of it any more), or as
`metadata_changed` (something touched it; from v0.13.0 on the line says whether it was compared
and is the same. Only that line, with the store asked for the file's archive before, says that the
file can go). After a restart a file is compared only once the store has said that it has all that
an earlier run archived of it. Until then the alert stays quiet, also for a file with other bytes.
It is counted as `archive_unknown` while the store does not answer, while a range of it is open in
the ledger, or when a command backend does not find an object, because it cannot say that the object
is missing. It is counted as `archive_missing` if an object is gone. All these files are kept and
take up disk space, most of them for good. Watch the four counts. The
[troubleshooting page](troubleshooting.md) says what to do.

## VtopRecoverySizeOnly

**What it means.** At the last start, recovery looked again at batches that had
been verified by their content but not yet committed. For this many of them the
store could now confirm only the size.

**Which sources it covers.** All of them: recovery re-checks the rows of every
source, on both ledgers. It fires only with
`upload.require_strong_verification: false`, so
[VtopSizeOnlyVerification](#vtopsizeonlyverification) fires beside it. Under the
default, such a batch fails the re-check and is replayed instead.

**What the engine already did.** It let the batches commit, as the setting asks,
and logged a WARN with each batch id.

**What to check.** What changed on the store between the upload and the start:
checksums switched off, another tool or endpoint, or an object that was written
again without a checksum.

**What to do.** Restore checksum support on the backend, then run
[`vtopctl scrub`](scrub-and-audit.md#scrub), which makes the same check over
committed batches. The alert shows the value counted at the start and clears at
the next start that finds none.

**When it is safe to ignore.** When you moved to a backend without checksums on
purpose and a scrub with a tool that has them has passed.

## VtopManifestAuthenticationFailed

**What it means.** A manifest in the store did not authenticate. The `result`
label says how:

- `failed`: the engine holds the key, and the MAC is wrong or missing. Somebody
  changed the manifest, or another process signs with other key material under
  the same id.
- `unknown_key`: a key this engine does not hold signed it, or it names no key
  and no key is marked `legacy`. The manifest may be intact.

**Which sources it covers.** All of them. The check is made when each new
manifest is read back, and by recovery at startup. It needs a manifest key
(`manifest.mac` or `manifest_mac_key_env`). `vtopctl scrub` makes the same check
over the whole archive but reports it in its own output.

**What the engine already did.** It did not commit on that manifest. The batch is
replayed, so its records are archived again and nothing is lost.

**What to check.** The log line for the batch and the key id. For `failed`: who
can write to the bucket, and whether all engines hold the same secret for that
id. A failure at the read-back fires
[VtopVerificationFailures](#vtopverificationfailures) as well.

**What to do.** For `unknown_key`, add the key to `manifest.mac.keys` as
verify-only on every engine, before the next restart; see
[Manifest key rotation](manifest-key-rotation.md). For `failed`, treat it as
tampering until you can explain it: keep the object, run
[`vtopctl scrub`](scrub-and-audit.md#scrub), and check the bucket's access log.

**When it is safe to ignore.** Never for `failed`. A key that was retired on
purpose counts as `retired_key`, which does not fire this alert.

## VtopAuditWriteFailed

**What it means.** A process could not write an audit record to one of its sinks.
`sink` is `file` (`VTOP_AUDIT_LOG`), `ledger` or `log`. The audit trail in that
place is behind or has a hole. Archived data is not affected.

**Which processes it covers.** `vtopctl run` and every metadata and data node. It
does not depend on the source. One-shot `vtopctl` commands serve no metrics: they
print the failure, and a command that deletes from the ledger refuses to run.

**What the process already did.** It went on working and wrote an ERROR line. For
`file`, the record is still in the log stream, unless `log` counted it too. A
metadata node also keeps an applied record and tries again about every 10 seconds,
so there the count rises until the file can be written. For `log`, either stderr
did not take the line, and a metadata node without an audit file tries again like that too; or a node could not
build a record in full and wrote a short one in its place. Once a sink took the
short one, the full one is not tried again.

**What to check.** For `file`, the free space, permissions and mount of the audit
file's directory. For `log`, first where stderr goes: a file on a full disk, or a
pipe whose reader is gone. If it can be written, look on a metadata node for the
error line that says which audit record could not be built. On a data node it is the
record of a refused native session or of a segment transfer, and the short record
says which.

**What to do.** For `log`, make stderr writable again. If a node says that it could
not write a record in full, please report it: it is a fault in VTOP, and a short
record stands in the place of the full one. For `file`, fix the disk. A metadata
node then delivers what it kept by itself, marked `replayed`. For an engine or a
data node, copy the missing records from the log stream. Do not leave a metadata
node like this for long:
[VtopAuditRecordsMissing](#vtopauditrecordsmissing) is what follows.

**When it is safe to ignore.** Never where the audit trail is required. The alert
stays for an hour after the last failure.

## VtopCertificateEndsSoon

**What it means.** A TLS certificate that a process has loaded ends in less than
14 days. `part` says which: `cert` is the certificate the process shows to
others, `ca` is a CA certificate it accepts others by.

**Which processes it covers.** Every metadata and data node, on every plane that
uses TLS, and the engine's metrics endpoint. Not the certificates of clients
(`vtopctl`, producers, consumers, scrapers) or those the engine uses towards its
object store, Kafka and PostgreSQL.

**What the process already did.** It goes on working with the certificate it has.
It logs a WARN at its start and once a day. The line names the file and the date.

**What to check.** Find the file in the WARN line, or by the `plane` label of
`vtop_tls_certificate_not_after_timestamp_seconds`. Look at the file on disk with
`openssl x509 -enddate -noout -in <file>`. If it has a later date, it was renewed
and the process has not taken it over. The WARN in its log says why
(`waits for a restart`, or what is wrong with the file). Look at the other nodes
too: certificates made on one day end on one day.

**What to do.** For `cert`, replace the certificate and its key. The process takes
a certificate from the same CA with the same names over within a minute, without a
restart. If its log says `waits for a restart`, the line has the reason:

- **Another CA:** do not restart before every node and client trusts it.
- **Another name, fewer uses, another kind of key, or an intermediate CA that is
  missing in the file:** the others may refuse the process after a restart. Check
  first that it is the right certificate for it, and complete.
- **This process shows another one:** it was renewed in another file. If this file
  still has the old one, replace it too. Otherwise there is nothing to do.
- **A self-signed certificate, or a metrics endpoint
  [whose files lack its CA](../deploy/cluster-plane.md#the-certificate-of-a-metrics-endpoint):**
  whoever connects has to trust the new certificate. A restart takes it.

Then restart one node at a time. For `ca`, add the next CA to the `ca` file on every
node and client and restart them, before any certificate comes from it. If a CA in
the file is no longer used, remove it.
[Renew the certificates in time](../deploy/cluster-plane.md#renew-the-certificates-in-time)
has the steps in order.

**When it is safe to ignore.** If your certificates are made for less than 14
days and something renews them. Then lower the 14 days in the rule. A CA's own end
does not stop connections between VTOP processes, but other programs may refuse
what it issued.

## VtopCertificateEnding

**What it means.** The certificate that a process shows to others ends within two
days, or has ended. A negative time in the summary is how long ago.

**What the process already did.** It goes on running. Once the certificate has
ended, others refuse it when they connect for the first time, and their message
has `certificate expired`. A process that was connected before can go on, and
connect again, until one of the two is restarted. So a range can look healthy for
a long time.

**What to check.** How many processes the alert names. If a majority of the
metadata nodes has ended, no lease can be renewed and every range stops taking
writes. A process whose metrics endpoint has the ended certificate can no longer
be scraped: this alert then goes silent for it and `up` is 0. Do not take that as
the end of the problem.

**What to do.** Replace the certificate and its key. The process takes them over
within a minute, also after the end, if the same CA signed them and the names are
the same. Its log says so, and then there is nothing to restart. If it says
`waits for a restart`, read the reason in that line first: the others refuse the
process after a restart if its certificate is from a CA they do not trust, or has
another name. Do not restart anything before its new files are in place: the restart
ends the connections that still work.

If you have to restart and certificates have ended already, the order matters. If a
majority of the metadata nodes has ended, restart those first. If only data nodes
have ended, restart them first and leave the metadata nodes alone: a restarted
metadata node refuses the data nodes that still work. In a co-located cluster each
restart renews both roles, so there is no such choice. The data nodes of a range cannot
wait for each other then. The steps are at the end of
[Renew the certificates in time](../deploy/cluster-plane.md#renew-the-certificates-in-time).

If the certificate is good and the alert stays, look at the rest of its file. The
gauge has the earliest end in the file, so an ended certificate that nobody needs
any more, such as an old intermediate, keeps it firing. Remove it from the file
and restart the process.

**When it is safe to ignore.** Never. It clears when the process shows a
certificate from a file in which every certificate lasts longer.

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
  changed nothing. If the old process was only slow to end, the next start works.
  The lock ends with the process that holds it, so do not delete `meta.lock`: a
  node that runs would then no longer be protected by it.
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
  it. Every replica counts the same changes, so the first case breaks all of
  them at once, and no leader is left to repair from: go to
  [VtopJournalNearlyFull](#vtopjournalnearlyfull).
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
catches up. Keep the old directory until it has. Then remove it only if you know
that the leader has every acknowledged record: the repair does not compare the
two, and an old directory can hold the only copy of a record. From v0.13.0 on,
[`vtopctl segment compare`](compare-replicas.md) shows whether it does. If the range's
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

## VtopMetadataBehind

**What it means.** Metadata has the range at a lower fencing epoch than a replica
has. Metadata grants the epochs and only counts up. So this is a sign that metadata
was put back from an older copy. It is no proof: a node that asks other metadata than
before looks the same, and so does a `fencing_epoch` in a replica's configuration that
is above metadata's epoch. The alert names the node that noticed. Which replicas have
the higher epoch is in its log. The gauge is there from v0.14.0.

**What the node already did.** It stopped following metadata for this range. It takes
no record and no fence at a later epoch. If it led, it stopped serving. It does not
renew the lease and takes no new epoch. A node that knows the number only from another
replica asks that one again each time, and goes on once nobody names it any more.
Each such node logs an ERROR line that begins
`metadata is older than the replicas of this range`, at most every 30 seconds, with
`recorded_epoch` (metadata's), `known_epoch` and the replicas in `named_by`. Those are
the ones that answered, so it can name fewer than there are. The node keeps asking
metadata, after a few seconds only about every 8 seconds, so that many stopped ranges
do not overload it. It can take 10 seconds until a node notices what you did.

**What to check.** In this order, and before you restore anything:

| What you find | What to do |
|---|---|
| The node's `metadata` addresses are of another cluster, or changed | Correct them and restart the node |
| Nobody touched metadata, and `fencing_epoch` in the configuration of a replica in `named_by` is above `recorded_epoch` | Nothing is wrong with metadata. Lower it to `recorded_epoch` and restart that replica |
| Nobody touched metadata, no `fencing_epoch` is that high, and with every replica running `named_by` has only one. Its history is from before the range had leases, or its `fencing_epoch` was lowered since | Nothing is wrong with metadata. Rebuild that replica from the leader (`vtopctl node repair`), and do it before you restart or move the leader: that replica pages from its start, the leader goes on, but the next election stops while it is up. If there is no leader, stop that replica: the others can then elect one |
| Somebody put the metadata nodes' directories back from a copy, or started them on other disks | Stop the data nodes, and keep them stopped every time you put a copy in place, also a second one. Keep every disk, the metadata voters' too. Put back the directories that the voters had before, or a newer copy, and follow [the metadata tier](backup-and-recovery.md#the-metadata-tier). With metadata that is as new as the replicas, the nodes go on by themselves |
| The metadata that the replicas followed is lost | The next paragraph |

**The last resort.** An older copy has forgotten more than the number: which
replicas the range has, and what was acknowledged. There is
[no tested way to go on with it](backup-and-recovery.md#the-metadata-tier), and it
can lose acknowledged records. If nothing newer is left, and only then:

1. **Make copies first.** Stop every data node and every metadata node. Copy every
   `data_dir` and the directory of every metadata node, and keep the copies until the
   recovery is finished and you have checked your data. They are the only way back from a
   wrong choice. Delete nothing, neither there nor in the originals.

   Then start the metadata role alone, and no data node. If both roles run in one node
   (`vtop-node node`), [this page](metadata-without-a-leader.md#7-start-these-voters-and-check)
   shows how to start only the metadata role. With the Helm chart this works in the mode
   `separated`: scale up only the StatefulSet whose name ends in `-meta`. In the
   default mode, `colocated`, both roles start together, and there are no tried steps to
   start one alone. Stop here then, and get help.
2. Check that every data node runs v0.14.0 or later. An older one does not stop: it
   counts the metadata past the number, and can lead.
3. Compare the replica set that `vtopctl meta replica-set` prints with the one the
   data nodes are configured with. If they differ, do not go on.
4. Now start the data role too, on every replica that still has its own disk. Do not start
   one whose `data_dir` is empty or was put back from a copy: its answer would count in
   step 8. A StatefulSet cannot leave one out in the middle, so get help if it would start
   such a replica. Wait until each of those you started shows the gauge or the same epoch
   as metadata. A node that shows the gauge does not lead meanwhile.

   If metadata has no promotion of the range, no node shows the gauge. Then a candidate
   climbs above the replicas' epochs by itself and can lead by the usual rules, and there
   is nobody to name. If the replicas are too far ahead for that, the log says `replicas of
   this range hold a much newer epoch than metadata has granted`. Go on then once every
   replica runs, and read `held_epoch` for `known_epoch`.
5. Compare `known_epoch` with `recorded_epoch` in the ERROR line. If they are far apart,
   look for a mistyped `fencing_epoch` in the configuration of the replicas in `named_by`,
   and correct that instead. There is no limit to how far the node climbs in step 8. No
   epoch can be given back, and below metadata feature level 11 each one leaves a record
   in metadata.
6. **Choose the replica. No later step finds a wrong choice, and every record that the
   chosen one does not hold can be lost.** Neither the highest offset nor the highest
   `known_epoch` is enough. An old leader can have a longer log with records that were
   never acknowledged, and a replica can have heard of an epoch without having its records.

   Take the one that led last, if it still has the disk it led with. In your Prometheus
   that is the last one with `vtop_broker_lease_active` 1. Do not go by `vtopctl meta
   transitions`, since the older copy does not have the last leaders. Then check it on the
   copies from step 1, with [`vtopctl segment compare`](compare-replicas.md) for each two
   of them:

    - Find the epoch of each replica's last record. The line `log:` has the offsets of its
      records. `epoch history:` has each epoch and the offset from which on it counts. Take
      the last epoch that begins at or before the last offset of the log. One that begins
      after it has no record.
    - The chosen replica must have the highest of these epochs. No other with the same
      epoch may have a longer log.
    - `mark:` says up to where a replica knew that records were acknowledged. In none of
      them may it be more than one above the last offset of the chosen one's log.

   **Do not go on, and get help,** if one of these is not so, if you cannot tell which
   replica led last, if its disk is gone or was put back from a copy, if the comparison
   says `epoch history: none`, `marked as broken`, `COULD NOT BE READ` or `NOT KNOWN`, or
   if it lists other records at the same offset that are `filed under` the same epoch.
7. Check that the chosen replica can lead. It must run as `role: candidate`, or be the one
   with `role: leader`: a `role: follower` never asks to lead. And it must reach every
   other replica that you started in step 4. Check from its host that their replication
   addresses answer.
8. Name it with `vtopctl node promote-unproven`, while it runs
   ([the command](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)). That node
   takes epochs until one is above all that the replicas name, about 256 on each poll, and
   asks to lead above it.

   **Do not count on a refusal if you named the wrong one.** The usual checks still hold:
   the logs of a majority may not end after the named one's, and that one may not end
   before what metadata has as acknowledged. At metadata feature level 12 it may also not
   have another record at the recorded mark than the leader that reported it wrote. But the
   older copy has an older mark, and says nothing of what was acknowledged after it was made.
   With this command a replica counts also if its
   history does not fit, if it is empty, or if it was put back from a copy.
9. If it is refused all the same, do not repeat the command and do not name another one
   yet. Find out why: the reason is in the node's log and in
   `vtop_broker_promotion_refusals_total`, and
   [VtopPromotionsRefused](#vtoppromotionsrefused) explains each.

It needs metadata feature level 8 in the older copy. An attestation does not count if it
can be one that was used before: metadata had it already when the node stopped, or it
came with a copy that was put in place since. The node logs a warning that says so, with
`attested_at_ms` and `stopped_at_ms`. Give yours again then, without the `--request-id` of
the first time: with it, it is the same one and never counts. You have to give it again
too if the node restarts before it leads.

If `attested_at_ms` is before `stopped_at_ms` although you gave it later, a clock was
wrong, and giving it again is not enough:

- **The clock of the machine you give it on is more than 5 seconds behind.** Correct that
  clock first, or wait until it has passed `stopped_at_ms`, and then give it again. Do not
  restart the node for this, since that makes `stopped_at_ms` later.
- **The node's clock was ahead when it stopped, and has been corrected since.** Restart the
  node, wait until it logs the ERROR line, and give it again.

If the node logs that it was named and waits for the lease of the node in `held_by`, and
that lease has no end, an operator's program granted it before the copy was made. Give it
back as in
[Troubleshooting](troubleshooting.md#a-range-without-a-leader-after-its-node-restarted).

**When it clears by itself.** When metadata is as new as the replicas again. It also
clears when metadata has counted past the number, whoever made it do that. **Then
nothing shows any more that it is older.** So do not take a cleared alert for a
repaired cluster unless you know why it cleared.

**When it is safe to ignore.** Never.

## VtopRangeLogFailing

**What it means.** For a minute the storage under a data node replica has
refused an operation on the range's log. The label `operation` says which:

| `operation` | What is refused | Who is stopped |
|---|---|---|
| `append` | A write to the log. The disk is full, or it fails | On the leader: every producer of the range. On a follower: the range has one copy less |
| `read` | A read of a part of the log. Exported by the leader only | Consumers that ask for that part, and a follower that lacks it. Reads of the rest go on |
| `producer_epoch` | The record of a new producer, or of a new epoch of one | New producers, and producers that start again. Those whose epoch the replica holds go on |
| `leader_history` | Not a request. The file `fencing-epochs.leader` was found damaged when the node opened the range (from v0.13.0) | Nobody yet. With one more replica down, the range can stay without a leader |

A record that is over the size limit, a gap in a producer's sequence, or an
offset that retention has removed does not count.

**What the node already did.** It answered each request with an error, so no
producer was told that a refused record is stored. Records acknowledged before
are not affected. It logged one line with the cause: `cannot write its log` or
`cannot read its log from offset ...` at ERROR, `producer epoch journal ... could
not be written` at WARN. For `leader_history` the line names the file and says that it
`cannot be read`. **A leader keeps its lease.** Its other metrics look
healthy, `vtop_broker_lease_active` is 1, and no other replica takes over by
itself.

It tries again by itself. An `append` is tried with each new write. A leader
tries a failed `read` and a refused `producer_epoch` again by itself, also when
nobody asks: at once, after 20 seconds, then after longer pauses, up to 5
minutes. So the alert can stay for 5 minutes after the disk is well again. The
range answers nobody while a try runs, and a damaged disk can take many seconds
for one.

**What to check.** `vtop_broker_lease_active` says whether the node leads. Read
the cause in its log line, and look at the free space of its data directory.
`No space left on device` is a full disk. An I/O error is a failing one, and the
kernel log has more. `corrupt segment` means that the bytes on the disk changed.
Then look at the free space of the **other** replicas: disks of the same size
fill at about the same time.

**What to do.**

- **The disk is full.** Free space on the data directory, but do not delete files
  of the range. No restart is needed: a leader goes on with the next write, a
  follower with the next records from the leader. A follower older than v0.12.17
  can stay out after a write that failed in the middle of a group. It then refuses
  each append as `ahead of expected_base_offset ... but not durable`. Restart that
  follower. It needs no rebuild.
- **The leader's disk is failing.** Stop that node. Where the replicas elect their
  leader (candidates with a `lease` block), another one takes over. Before you
  stop it, check that the other replicas run, are connected
  (`vtop_broker_follower_connected` on the leader) and have free space: a replica
  with a full disk cannot become leader, and the range would then lose the reads
  that this leader still serves. A range with one replica, or with `role: leader`
  in the node's config, has nobody to take over.
  A disk can also hang: a write neither returns nor fails. From v0.13.0 on the
  node then hands its lease back within about 50 seconds of the stop, although
  the write still hangs, and the process can stay until the kernel ends the
  write. A native producer whose append was under way gets no answer, its
  connection closes. Its record can be there all the same: on the next leader if
  a quorum has it, or on the disk of a range with one replica. Send it again
  with the same producer, epoch and sequence, which answers the old offset.
  Under a new sequence it is stored twice.
- **A follower's disk is failing.** Stop that node. If the disk is replaced, do
  not start the replica on the new one: follow
  [a replica's disk was lost](lost-replica-disk.md).
- **`leader_history`.** While the range has a leader this ends by itself within
  seconds: the leader writes the file anew when it connects. If it stays, look on the
  leader at `vtop_broker_follower_connected` for this replica, and at
  [VtopEpochHistoryBroken](#vtopepochhistorybroken): a leader without a history has none
  to send. If the node with the damaged file leads itself, it empties the file, but not
  while a replica of an earlier release was among those it asked. Then it ends with the
  first change of leader after the upgrade. Without a leader, read
  [the entry in VtopRangeWithoutLeader](#vtoprangewithoutleader).
- **`read` on a leader with damaged bytes.** Another replica may hold a good copy.
  Stop the node, so that another one leads, then rebuild the stopped replica from
  the new leader into a new, empty directory
  ([VtopEpochHistoryBroken](#vtopepochhistorybroken) has the command). Do not
  rebuild another replica from the damaged one. Keep the damaged directory until
  the rebuilt replica has caught up.

**When it is safe to ignore.** Never while it lasts.

**When it clears by itself.** `append` clears with the next record that is written.
A retry of a record the log already holds does not count. If the disk has room
and nobody writes to the range, produce one record to it. `read` clears when the
same read works again, or when retention has removed those records, and
`producer_epoch` when the disk takes the write. On a follower `append` waits for the
next record from the leader. `producer_epoch` is tried again there with each record
it takes, and without one every five minutes. A replica that changes its role, or
restarts, starts at 0 and is back at 1 with the next refusal.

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

If the leader logs `nothing came back for ...`, the follower took the
connection and stopped answering: its process or its disk hangs, or the network
between the two drops packets. The leader closes such a stream after about 10
seconds and opens a new one. Releases before v0.13.0 went on counting that
follower as connected, for up to about 15 minutes if the network was the cause
and without an end if the process hung.

If `vtop_broker_epoch_history_write_pending` is 1 on the follower or on the
leader, that node waits for its disk, a full one usually. Free space there and
wait; rebuild nothing
([VtopEpochHistoryWritePending](#vtopepochhistorywritepending), which pages after
5 minutes). A leader that waits opens no stream to any follower.

Otherwise, if the follower is up, read the leader's log for a WARN line with
this text:

```text
refused a catch-up append from this leader's log (Fenced: ...) for range TOPIC/RANGE; this is tried again
```

(Up to v0.13.0 it does not name the range and ends with `the session is retried`.)

The text in the brackets is the follower's answer:

* `producer ... is fenced`: this does not pass. The follower refuses the records
  it is missing and stays behind. Waiting does not help, and neither does a
  restart. Rebuild it as described below.
* `follower lease is inactive ...`: the follower cannot read the range's lease
  from metadata. The leader sends the records again by itself, and the follower
  takes them once it can read the lease. If the line keeps coming, look at the
  follower's log and at its connection to the metadata nodes. Do not rebuild it.
* `... fencing epoch does not match ...`: the follower has not read the newest
  grant for 10 seconds or more. This can still pass the same way. If the line
  keeps coming, check the same two things.
* `this replica has not read from metadata yet which node holds the range's
  lease ...`: passes with the follower's next read of the lease. If it does not,
  check the same two things.
* `... is superseded: metadata has granted this range's lease to ...`: another
  node leads the range now, and this one has not noticed yet. Look at the new
  leader.
* `... only the lease holder writes to its replicas ...`: this does not pass, and
  a rebuild does not help. The name in this node's replica certificate is
  probably not its node id: see
  [Only the lease holder writes to a replica](upgrades.md#only-the-lease-holder-writes-to-a-replica).
* Any answer that is not `Fenced`: the follower has another problem, such as its
  disk. Look at the follower's log.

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
Keep the old directory until the follower has caught up, and after that until you
know that the leader has every acknowledged record. The repair does not compare
the two; from v0.13.0 on, [`vtopctl segment compare`](compare-replicas.md) does
([more](upgrades.md#a-range-whose-epoch-was-raised-in-the-configuration)).

Do not delete `epochs` in the old directory by hand to get past the refusal. It
is the replica's record of which producer epochs are fenced; without it, the
replica may accept writes from a producer that has been replaced.

**When it is safe to ignore.** During planned work on that replica. A cleared
alert does not say that the replica has everything: before you take another one
down, `vtopctl node status` has to show it at the leader's offset.

**When it clears by itself.** Within 90 seconds of the follower being caught up
and staying connected, while the follower gains on the leader, and when the
range has no leader left to report it.

## VtopFollowerLagGrowing

**What it means.** The lag of one follower behind its leader
(`vtop_broker_follower_lag_records`) has kept growing for about 20 minutes. The
follower is named by node UUID. Its lowest lag of the last 5 minutes was above
its highest of 10 to 15 minutes before, at every check for 15 minutes, so a peak
or one jump does not fire it.

**What the node already did.** The leader goes on sending, and serves as long as a
majority of the replicas has each record. The slow follower does not count for
the records it lacks.

**What to check.** Whether [VtopFollowerDisconnected](#vtopfollowerdisconnected)
fires for the same follower: then the cause is there. If it does not, the
follower is connected and too slow. On that node look at the disk (write
latency, free space), the CPU, and
[VtopRangeLogFailing](#vtoprangelogfailing), then at the network between the two
nodes. If every follower of the range lags, look at the leader, or at a rise of
the write rate.

**What to do.** Remove the cause. The follower then catches up by itself. If it
stays too slow for the range's write rate, move the replica to faster hardware.
Do not take another replica down meanwhile: with three replicas, writes then
wait for this one.

**When it is safe to ignore.** While the write rate is higher than usual for a
known reason, such as a backfill. Compare the lag with what retention keeps: if
retention removes a record the follower lacks, it has to be rebuilt
([VtopFollowerBelowCatchUpHorizon](#vtopfollowerbelowcatchuphorizon)).

**When it clears by itself.** Within about 15 minutes after the lag stops
growing. That does not mean that the follower has caught up.

**What it does not see.** Lag that grows in bursts more than about 10 minutes
apart, and lag on a range whose leader changes more often than about every 20
minutes: each new leader starts its measurement anew.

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
| The leader logs that it `has to compare` records of the follower `with its own` and could not read them, again and again | The leader compares what the follower holds above its last acknowledged record before it counts it, and cannot read its own log there. The follower stays out | Look for a disk error on the leader first. If the leader's disk is sound, rebuild the follower ([VtopFollowerDisconnected](#vtopfollowerdisconnected)) |
| The leader's log says that this leader is `missing acknowledged records`, by itself or in the reason why the follower `refused a comparison` | The follower holds an acknowledged record, and the leader has none or another one at that offset. The follower keeps its own and stays out. From v0.13.4 a leader that has none there, and has written nothing since, stops by itself in most cases, and its line says so. The replica with the records can lead next | If the line says that the leader stopped, and the range has a leader again, nothing. Otherwise do not rebuild the follower from this leader. Keep every directory as it is, because each side can hold acknowledged records that the other lacks. Then follow the steps below this table |
| The leader logs that the follower `refused a comparison` for another reason, again and again | The follower cannot read its own log there, or cannot cut what differs. The reason is in the line | Look for a disk error on the follower. If it goes on, rebuild the follower ([VtopFollowerDisconnected](#vtopfollowerdisconnected)) |
| It was just repaired or copied, or it led on a release before v0.13.0 and was killed, or led on one before v0.12.8, and nothing in the log is wrong | It has no stored mark, or an old one, so the leader compares all it holds above that, once, before it counts it. 100 GB take about 15 to 20 minutes or more (by arithmetic, see [known limitations](../reference/limitations.md)) | Wait. The follower's disk is read and its network traffic is high meanwhile |
| `vtop_broker_follower_below_catch_up_horizon` is 1 for it | Retention reclaimed the records it lacks | Rebuild it from the leader, with the command in [VtopFollowerDisconnected](#vtopfollowerdisconnected) |
| `vtop_broker_follower_connected` goes back and forth between 0 and 1 for it | It is dropped at each append, and stays behind | See [VtopFollowerDisconnected](#vtopfollowerdisconnected) before you rebuild it |
| None of these | The network, or certificates | Read the leader's log for the dial or handshake error |

**When the leader is the one missing records.** First read its log line. From
v0.13.4 it can say that this node `has stopped serving the range`:
then start the replica that holds the records, if it is not up, and [wait for it to
lead](lost-replica-disk.md#the-leader-itself-lost-records). The rest of this section
is for a leader that went on.

Both sides can hold acknowledged
records at the same offsets: the follower those that the leader lost, and the
leader and another follower those that were written there since. Only one side
can go on, and what the other one wrote from the first difference on is not
carried over. So before you change anything:

- Stop the producers, and copy the data directory of every replica of the range,
  or keep it as it is.
- See what each side holds that the other lacks. From v0.13.0 on, `vtopctl
  segment compare <directory> <directory>` lists those records, from the copies
  and for logs that any release wrote
  ([how to read it](compare-replicas.md)). Compare every pair of replicas. An
  earlier release has no command for it: `vtopctl node status --config
  node-client.yaml` shows only how far each replica is.
- Decide which side is to stay. Records written over days on the leader's side
  can be worth more than a few that only the follower has.
- If the leader's side is to stay, leave the leader as it is, and rebuild the
  follower from it ([VtopFollowerDisconnected](#vtopfollowerdisconnected)). The
  records that only the follower had are then in its old directory alone.

If the follower's side is to stay, it has to lead first, because `vtopctl node
repair` copies only from the node that leads:

1. Where the leader is elected (the nodes have a `lease` block), stop the
   leader's node. Another replica takes the lease. `vtopctl meta range-lease` has
   to name the one that holds the records. If it names another one, rebuild
   nothing yet. If nobody takes it, first see that the one you chose runs, is a
   candidate (`role: candidate`) and reaches metadata and the other replicas. Then
   read why its promotion is refused: its log and
   [VtopRangeWithoutLeader](#vtoprangewithoutleader) say what to do. If the
   others hold records that were written since, it cannot prove that its log and
   theirs agree, and more time does not help. The last resort is then [`vtopctl node
   promote-unproven`](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
   for the one you chose. It gives up every record that this replica does not hold,
   so first have a copy of every directory. It is refused all the same if too many of
   the others hold more records than the one you named.
2. Where the roles are fixed (`role: leader` and `role: follower`), stop every
   node of the range. In the config of the replica that holds the records, set
   `role: leader`, the other nodes as `followers`, and the leader's
   `native_listen`, `native_tls` and `principal_id`. The old leader gets `role:
   follower` and a `replica_listen`, without the `kafka` block and without an
   enabled `group_commit`, which a follower refuses. Set the same
   `fencing_epoch` on all of them, higher than before. Then start the new leader
   and the other followers, but not the old leader. Clients need the new address,
   and native ones the new epoch. **On a release before v0.12.16** the higher
   epoch is not written into the epoch history, so the nodes cannot tell the old
   leader's records from the new leader's. There, start the new leader alone, and
   rebuild each other replica from it, as in step 4, before that replica starts.
   A range of three replicas takes no writes until the first rebuilt one is back.
   Keep the old directory of every replica that you rebuild, not only of those
   that step 5 names.
3. Look at the other followers. One that stored the old leader's records cuts
   them where its mark does not cover them. Where it does, it refuses, and the
   new leader's log now says that the new leader is `missing acknowledged
   records`. This is the other side of the same difference, so do not start over:
   that follower has to be rebuilt too. Until it or the old leader is back, a
   range of three replicas has no majority and takes no writes.
4. Rebuild the old leader, and each follower that refuses, from the new leader,
   into a new directory, with the command in
   [VtopFollowerDisconnected](#vtopfollowerdisconnected), and start them. For a
   range without a `lease`, leave out `--meta-config` and `--topic` when there is
   no metadata to ask. The repair then warns that it is not checked against metadata.
5. Keep the old directories of the old leader **and** of those followers until the
   records written on that side have been written again, or you know that nobody
   needs them. They can be the only copy. From v0.13.0 on, end with `vtopctl
   segment compare`, as root on the host, of each old directory with a copy of every replica
   in turn. Remove an old one only if every comparison ended with 0 or 7 **and**
   its line with `Now:` says that this directory is not needed. No such line, an
   error or `NOT CHECKED` means: keep it.

These steps come from the code. They have not been run on a cluster.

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
| `vtop_broker_campaign_withheld` is 1 | This replica could ask for the lease and holds back | Its WARN line "this replica is not campaigning" gives the `reason` and `next_campaign_in_seconds`. Remove the reason; it then campaigns by itself. From v0.13.0 the line can name the replicas in `not_heard` instead: start those that still have their disk |
| That line says that, when this replica led, another one held acknowledged records that it lacks (from v0.13.4) | It gave the range up, so that the replica with the records can lead. It asks again after 5 minutes, or once it has them | Start the replica that the line names, on the disk it had. If that takes longer than 5 minutes, stop this node, and start it again only when the range has a leader: after that time, and after a restart, which forgets the wait, it can lead again without those records. To give them up at once, copy every directory aside, and name the replica that is to lead with `vtopctl node promote-unproven`. It has to run as a candidate (`role: candidate`) ([the leader itself lost records](lost-replica-disk.md#the-leader-itself-lost-records)) |
| That line names a replica in `cannot_tell`, or a node's log says that its file `fencing-epochs.leader` `cannot be read` (from v0.13.0) | The file may name an epoch that was used, so this replica does not count when another asks before it takes the lease. `vtop_broker_log_failing{operation="leader_history"}` is 1 on it | Start the replica that is down, on the disk it had. The range then has a leader, which writes the file anew. Only if that replica is lost for good, use `vtopctl node promote-unproven` ([the last resort](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)). It loses every record that the replica it names does not hold. If the file can be read, the replica's epoch history is broken: [VtopEpochHistoryBroken](#vtopepochhistorybroken) |
| That reason is `replica_set_mismatch`, or a WARN line says the "configured replica set is not the one metadata recorded" | The node counts a majority of the wrong set. No refusal is counted for it | Configure the node with the recorded set (`vtopctl meta replica-set` prints it) and restart it on the disk it has, or correct the record ([change a range's replica set](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)) |
| That reason is `metadata_unavailable`, or lines say that metadata does not answer | Without metadata no replica can take or keep the lease | Bring the metadata nodes back, each with the disk it had (a lost metadata voter is replaced through [membership change](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)). One whose disk is full ends its process, again after each start, until there is room ([VtopMetaRaftStopped](#vtopmetaraftstopped)). Then exactly one of them should report `vtop_meta_raft_state{state="leader"}` 1 |
| `vtopctl meta range-lease` prints `expires_at_ms=never` | An administrative lease. It never runs out, so no other replica takes over, and its holder does not lead again after a crash | [Give the lease back](troubleshooting.md#a-range-without-a-leader-after-its-node-restarted) |
| The last lines say `opening range ...` and no `range ... is open` follows | The node reads the whole range before it serves it, about 3 s (1 KiB records) to 8 s (100-byte records) for each GiB on [the 4-vCPU runner that was measured](../LIVE_CHAOS_VALIDATION.md#the-time-grows-with-the-retained-range). From v0.13.0 a node logs this for a range of 256 MiB or more; an earlier one takes twice as long and logs nothing | Wait: a restart begins again. Later, lower `retention.max_total_bytes` if a takeover must be shorter |
| The last line says `another process holds .../data.lock`, and the node ends after 10 seconds (from v0.13.0) | Another process has this data directory: a node that already runs, one that was paused or hangs in the disk, or a `vtopctl` command. On NFS it can also be a machine that died. This one has changed nothing | `fuser` or `lsof` on that file names it, on the machine where it runs. End it if it should not run. Do not delete the file ([One process on a data directory](../deploy/cluster-plane.md#one-process-on-a-data-directory)) |
| `vtop_broker_metadata_behind` is 1, or an ERROR line begins `metadata is older than the replicas of this range` (from v0.14.0) | Metadata was put back from an older copy, or the node asks other metadata than before. No replica follows it | Stop the data nodes, keep every disk, and put the newer metadata back ([VtopMetadataBehind](#vtopmetadatabehind)) |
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

**A shorter gap.** A leader whose lease was not renewed in time refuses too, goes
on at the same epoch when the renewal comes through, and does not fire this. It
shows as `vtop_broker_lease_active` going to 0 for a scrape, and as an increase
of `vtop_broker_requests_refused_past_lease_deadline_total`. A few in a week need
nothing. If it keeps happening, metadata is slow to answer: look at
`vtop_meta_client_voter_changes_total` on the data node, which counts the voters
it left and why, at the load and the disks of the metadata nodes, and at the
[time a lease leaves for that](../deploy/cluster-plane.md#when-a-lease-is-not-renewed-in-time).

**When it clears by itself.** As soon as a replica leads and may serve. It also
clears when the last replica goes down.

## VtopJournalNearlyFull

**What it means.** Each replica of a range keeps two journals that have a limit.
One is more than three quarters full. `journal` says which:

| `journal` | File in `data_dir` | An entry for | Limit | From empty to full | Left when this fires |
|---|---|---|---|---|---|
| `epoch_history` | `fencing-epochs` | every change of leader, and every refused attempt to lead | 4,096 | 11 years at one a day, 42 days at four an hour | 2.8 years, 10 days |
| `producer_epochs` | `epochs` | see below | 1,198,372 (64 MiB) | 2 years at one a minute, 14 days at one a second, if nothing can be removed | 7 months, 3 days |

Nothing shortens `epoch_history`, not even a restart. `producer_epochs` shortens
itself while the node runs, so this alert means that most of its entries are
still needed, unless the node's log says `could not be shortened`:

- With `segment_format: v1`, the default, every producer that starts gets an
  entry. It stays until the log has no record of that producer any more: only the
  entry says whose the records are. **Without `retention` the log keeps every
  record, and so the journal every entry.**
- With `segment_format: v2` only a producer epoch above 0 gets an entry.
- In both, the newest epoch of a producer stays for ever if it is above 0. It is
  what refuses the producer's older sessions. The producers of a Kafka client are
  at epoch 0.

It opens a ticket and does not page, because it usually leaves months. At the
fast rates it leaves days: find out which it is on the day it fires.

A Kafka client with `enable.idempotence=true`, the default of the Java client, is a
new producer each time it starts. The replicas of a range record the same, so
they reach a limit at about the same time.

**What the node already did.** It looked through `epochs` at 70% at the latest,
and does so again after each quarter of the room that is left, but at least five
minutes after a time that removed little. From 70% on it also applies `retention`
every ten seconds, and not only after a write: a range that nobody writes to can
lose its oldest records then, down to the same bound. When entries have gone, the
log says `producer epoch journal <path> was shortened`. The range works normally
until the limit.

**What happens at the limit.**

- `epoch_history`: the range works on until its next change of leader. That
  change marks the history broken on every replica that is up. The range then has
  no leader and takes no writes and no reads, and it does not recover by itself.
  [VtopEpochHistoryBroken](#vtopepochhistorybroken) and
  [VtopRangeWithoutLeader](#vtoprangewithoutleader) page. The records are still
  on the disks.
- `producer_epochs`: producers that the journal knows go on with the epoch they
  have. A new producer, and a new epoch of a known one, is refused with a storage
  error, and trying again does not help. The text has
  `reached its explicit size ceiling`; a Kafka client sees a timeout. A new
  leader needs an entry too: on a range with `segment_format: v2` it cannot
  publish its first record, so reads stop with the next change of leader
  ([VtopPromotionBoundaryStuck](#vtoppromotionboundarystuck)).

**What to check.** How fast it grows, and so how long you have:
`delta(vtop_broker_journal_fill_ratio[7d])`. For `epoch_history` look at
[VtopFencingEpochChurn](#vtopfencingepochchurn) and at planned restarts: each
restart of a leader costs an entry. For `producer_epochs` look whether the
range's data nodes have `retention` in their config, and for clients that start
again and again, one producer for each message or job above all. Then look in the
node's log for `could not be shortened`: usually the disk refused it, and the line
says why. It needs room for a second copy of the file, 64 MiB at most, and tries
again every 5 minutes.

**What to do about `epoch_history`.**

1. Stop what changes the leader. If nothing does, the remaining quarter is 1,024
   changes.
2. Move to a new topic before the limit: its range starts with an empty history.
   Let the producers write there, let the consumers finish the old topic, then
   retire it. A repair does not help: it copies the history with the records.

If the limit has been reached and the range has no leader, there is one way back,
and it is a last resort. It makes the log of one replica the history of the range,
and **every record that this replica does not hold is lost**. It was tested on
simulated disks in one process, not on a cluster. Ask for help first if you can.

The command in step 5 needs metadata feature level 8. Look at the level before
you stop anything: `vtopctl meta node-versions --level 8`.

1. Find the replica to name. `vtopctl meta transitions` lists the range's epochs.
   Take the last one with `outcome=established`, not one that is `refused` or
   `pending`. Skip a line that also says `ATTESTED`, unless the other replicas were
   rebuilt from that leader afterwards: an operator named it, and it can lack
   records that were acknowledged. The replica after `->` in the `holder` of the
   line you take holds every acknowledged record. Name it if its `data_dir` is the one it led with, not
   replaced, rebuilt or restored since.
2. **A higher offset on another replica is no reason to take that one.** An old
   leader can hold records that were never acknowledged, and lack others that
   were. Only if the disk of the replica from step 1 is gone, take a follower that
   had a replication stream to it until the end. Your Prometheus still has what
   that leader exported last: `vtop_broker_follower_connected` 1 and
   `vtop_broker_follower_lag_records` 0. If that is true of several, take the one
   of them with the highest offset (`vtopctl node status`). The lag is only what the
   last scrape saw: if another follower was connected too and now has a higher
   offset, get help. If you cannot see any of this, do not guess: get help.
3. Stop every data node of the range, and copy every `data_dir`. Keep the copies
   until all is done: they are the only way back from a wrong choice.
4. In the `data_dir` of the chosen replica only, move away every file whose name
   begins with `fencing-epochs`. This is the one case for it. Never do it to a
   history that is broken for another reason. One of the files can be
   `fencing-epochs.kept-dispute`. A candidate that lacked some of this replica's
   records left it, and it says nothing for or against the choice.
5. Start the nodes, and name the replica with `vtopctl node promote-unproven`.
   [Promote a range whose lineage cannot be proven](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
   has the command and what it can lose. Without step 4 the command gives the
   range a leader whose history is still broken, and the next change of leader
   fails again. If the promotion is refused and the message names another replica,
   do not name that one instead. If that replica has a higher offset and the third
   one was down, stop it and start the third: with the one you named that is a
   majority. In any other case stop and get help.
6. Rebuild every other replica from it with `vtopctl node repair`, one at a time,
   as that section says. They have the new, short history then. The range has a
   leader from step 5 on, but it takes no writes that need a quorum until a
   majority is rebuilt and connected.

**What to do about `producer_epochs`.**

1. If the range keeps its records for ever and does not have to, set `retention`
   on its data nodes, one node at a time. Once the oldest records are gone, the
   journal shortens itself the next time it is looked through: after a restart, or
   when a quarter of the room that is left has been used. Leave room in
   `max_total_bytes` for the producers: each sealed segment has a file with 124
   bytes or more for each producer the range has ever seen, and these files count.
2. If it has to keep them, move to a new topic with `segment_format: v2`. There a
   Kafka client adds no entry.
3. Make the clients keep their producers instead of starting new ones. A Kafka
   producer with `enable.idempotence=false` adds no entry, but its retries can
   write a record twice.
4. As the last resort rebuild the replicas one at a time, before the limit.
   `vtopctl node repair` copies the log and not this journal, so a rebuilt replica
   starts with an empty one. Rebuild the followers first: stop one, then go on as in
   [a replica's disk was lost](lost-replica-disk.md#when-a-replicas-disk-is-lost-steps)
   from step 2 on. Go on with the next one when it has caught up and
   `vtop_broker_follower_connected` for it is 1 on the leader and has stayed 1 for
   some minutes: before that it does not count for a majority. Then restart the
   leader's node, so that a rebuilt replica leads, and rebuild the old leader last.

   What this costs: the journal is what refuses a producer session that a newer
   one has replaced. With `segment_format: v2` the log refuses it too, once the
   newer session has written a record. With `segment_format: v1` (the default)
   only a rebuilt follower looks for it in its log. A rebuilt leader does not, so
   stop every producer that has been replaced before a rebuilt replica leads.
   On v1 a rebuilt leader also cannot send records from before its rebuild to a
   follower that lacks them: that follower has to be rebuilt as well.

If the limit has been reached already, the same steps help, also when no producer
can write any more. After the restart with `retention` each replica removes old
records and then entries by itself, whether it is a leader, a follower or the only
replica. It does that only while its lease is valid. Step 1 makes no room if the
whole log fits into `max_total_bytes`, or if the producers are all in the newest
segment, which is never removed. A change of `retention` needs a restart of the
node, and a full journal can keep the next leader of a v2 range from serving, so
begin with the followers. These steps follow from the code and from tests of its
parts. They have not been rehearsed on a cluster.

If a replica's journal is full and stays so with all of this right, look whether
[VtopRangeLogFailing](#vtoprangelogfailing) fired for it, or its log names a write or
a read that the disk refused. After one the replica removes neither records nor
entries until its log takes a write again, and a full journal can keep every write
out. Fix the disk, then restart the node: it opens the log anew. One node at a time,
and only while the other replicas are connected.

**When it is safe to ignore.** If the topic is retired before the limit, at the
rate you measured.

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
| `lineage_unproven` | Enough answered, but too few of the answers count: the others cannot check the epoch history, or (#727) a replica is empty, or, from v0.13.4, holds less than metadata knows it held. The WARN line says which replica and why, and names the last two in `without_records` and `behind`. For those, bring back a replica that holds the records, the last leader if it still has the disk it had, and run it as a candidate (`role: candidate`), because a fixed follower never asks for the lease; once it leads, it fills them (the steps for [an empty replica](lost-replica-disk.md#a-replica-that-comes-back-empty-from-v0123) and for [one with older records](lost-replica-disk.md#a-replica-that-comes-back-with-older-records-from-v0134)). From v0.14.0 the WARN line can also say that this replica has another epoch for the record at the mark; then bring back the replicas in `not_in_agreement`. Unless one of them waits for its disk, this does not clear by itself | Bring back a replica that has its records and an intact history first, on the disk it had. Once the range has a leader again, repair the broken ones from that leader, with `--seal-tail` ([VtopEpochHistoryBroken](#vtopepochhistorybroken)). Only the leader serves a repair, and it need not be the replica you brought back |
| `candidate_behind_voters`, `leader_behind`, `below_published` | This replica is missing records that another one, or the metadata, says were committed | Bring back the replica that holds them, on the disk it had; it will lead. If that disk is lost, stop and read [a replica's disk was lost](lost-replica-disk.md). From v0.14.0 `vtopctl meta replica-positions` shows who confirmed what ([what it means](lost-replica-disk.md#what-the-leaders-reported-from-v0140)). If no disk has the records any more, `vtopctl node accept-lost-records` shows what is lost and, as the last resort, gives it up ([the steps](lost-replica-disk.md#accept-that-acknowledged-records-are-lost-from-v0140)) |

If no replica is left with an intact history, read "Promote a range whose
lineage cannot be proven" in [`PRODUCTION_HA.md`](../PRODUCTION_HA.md) before
doing anything else. That path can lose acknowledged records.

Do not delete a replica's data to make it answer. The refusal protects the
records that data may be the last copy of.

**When it is safe to ignore.** Never, while the range is meant to serve.

## VtopFencingEpochChurn

**What it means.** The range went through more than 30 fencing epochs in an
hour. Each one is a change of leader, or a replica that took the lease and then
refused to be promoted, or, from v0.13.0, an epoch that a node passed over because
the replicas knew it already. A healthy range changes epoch only when its leader
does: in the seven-day soak that was about 4 an hour with a fault injected
every hour, and 565 an hour once no replica could lead.

**Why it cannot wait.** Every epoch adds an entry to the epoch history of each
live replica, which holds 4,096. The next one marks the history broken, on every
live replica at once, and the range has no leader from then on
([VtopJournalNearlyFull](#vtopjournalnearlyfull)). At the soak's rate a new range
gets there in about 7 hours. Every epoch also adds a record to the metadata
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
3. Did `vtop_broker_epochs_not_used_total` rise? Then metadata granted epochs that
   the replicas knew already, up to 256 in a row. The rise ends by itself. Read
   [what an older copy no longer knows](backup-and-recovery.md#what-an-older-copy-no-longer-knows).
4. `vtopctl meta transitions` lists each epoch, its holder and how it ended.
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
- its newest snapshot is over 64 MiB. A snapshot may hold at most 512 MiB, and
  256 MiB in releases before v0.12.17. A
  node that has to write a larger one cannot go on: its Raft core stops and it
  ends its process ([VtopMetaRaftStopped](#vtopmetaraftstopped)), and free disk
  space does not help. Every voter holds the same state, so they get there at
  about the same time.

Every metadata node keeps the whole state in memory and copies it again for each
snapshot, so a growing state is growing memory on all of them. While a node makes
that copy, everything else that needs the state waits: 0.50 to 0.56 s for 255 MiB
of topics with 24-byte names, 0.13 to 0.14 s for 64 MiB (median of 10 rounds, on
two types of hosted runner). Writing and checking the file does not add to it.
Installing a snapshot still stops everything else for as long as it takes. A node
that is sent one while it builds its own needs disk space for four files of that
size, not three, and memory for both ([how much](#memory-for-a-large-metadata-state)).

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
had. Until the cause is fixed, give the metadata nodes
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

**This is an estimate from the code.** By the code a node can hold at one moment
two states and six copies of the file, when it is sent a snapshot while it builds its own.
The table takes the state to need five times the memory of its file, which is not known
either, and gives 16 times the file. In one run of v0.12.17 with three nodes on one machine, the
node that used the most had a peak of 3.1 GiB, 12 times its snapshot. A node with the data role in the same process needs
that role's share on top. While a node writes a [backup of the
metadata](backup-and-recovery.md#take-a-backup-of-the-metadata), it holds about two to
two and a half times the file more. Only the leader begins one, but it goes on with it
after another node took over.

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

**A node answers nothing while it encodes or installs a snapshot.** It writes one
every 5,000 entries. Encoding took about half a second for 255 MiB
([the figures](#vtopmetastategrowing)); the file is written and checked beside it. An
install stops everything else for as long as it takes, and that was not measured. If
the leader is silent for longer than about a second, another node takes over, and that
repeats. If the leader changes that often, raise `election_timeout_min_ms` and
`election_timeout_max_ms` under `timers` on every metadata node.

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
where it should start, and commit that first. If the records are mostly epochs of leases,
[VtopMetaStateGrowing](#vtopmetastategrowing) says how to fold them.

**When it is safe to ignore.** Never while a consumer that you need is refused.

## VtopAuditRecordsMissing

**What it means.** A metadata node's audit sink failed for so long that the
metadata log was purged past records the node had not written. It cannot produce
those records any more.

**What the node already did.** It wrote an `audit.gap` record that names the range
of log indexes, and a warning in its log, and goes on from there.

**What to check.** The `audit.gap` record (`vtopctl audit list` shows it), and
whether [VtopAuditWriteFailed](#vtopauditwritefailed) is still firing.

**What to do.** Copy the other metadata nodes' audit files that cover the range,
before they are rotated away. Every node records the same applied entries, so
remove duplicates by engine and log index. Fix the sink. See
[Auditing](auditing.md).

**When it is safe to ignore.** Never where the audit trail is required. A node
that was added, replaced or far behind gets a snapshot and has a gap for that
(`snapshot_install`, `tail_evicted`). Those are routine and do not fire this alert.

## VtopWriteWithoutLease

**What it means.** A node of the replica set sent this replica a write (records,
a high-water mark or a fence) at an epoch that the metadata granted to another
node. A healthy cluster never does that, and a change of leader does not cause it:
an old leader writes at its own older epoch, which is refused but not counted here.

**What the node already did.** It refused the write. Nothing was stored here, and
the real leader is not affected. `instance` is the replica that refused, not the
sender.

**What to check.** The WARN line on this replica. It names the sender and the
node that holds the lease. Then, on the sender:

- its role: `role: leader` in a range whose leader is elected, or an old copy of a
  configuration;
- its replica certificate: the CN has to be its own node UUID;
- whether it is a node you know at all.

**What to do.** Correct the role or the certificate and restart that node. If you
cannot explain the sender, take it off the network and treat its certificate as
stolen. Do not restart the replicas that refuse: they are what protects the range.

**When it is safe to ignore.** Never. One refused write is enough to look.

## VtopReplicaLeaseUnread

**What it means.** For 15 minutes this replica has refused the leader's writes,
because it cannot confirm that the range's lease is still valid. It acknowledges
nothing, so the range runs with one replica fewer than it seems.

**What the node already did.** It refuses rather than accept a write from a leader
that may have been replaced. It takes writes again as soon as it can read the
lease. Its log says since when, and says so when it ends.

**What to check.** Whether this node reaches every metadata node: addresses,
network, certificates. Whether the metadata group has a leader
([VtopMetaLeaderWithoutQuorum](#vtopmetaleaderwithoutquorum),
[VtopMetaVoterMissing](#vtopmetavotermissing)). If several replicas show this at
once, the fault is on the metadata side.

**What to do.** Restore the connection. Nothing has to be repaired: the leader
catches the replica up. Until then do not stop another replica of the range.

**What it does not see.** Only what a leader sends can be refused. On a range that
nobody has written to since its leader took over, the leader repeats its mark every
10 seconds, and the refusals go on. After the first write it does not, so a range
that is written to and then falls quiet counts nothing more, and the alert clears
while the replica still cannot read the lease. A replica that has also missed a
change of leader refuses without counting, and then
[VtopFollowerDisconnected](#vtopfollowerdisconnected) shows it. So a count that
stops is not proof that the replica is well. The replica's log is: the line `its view
of the range's lease is active again` ends it.

**When it is safe to ignore.** While the metadata group is down for planned work.

## VtopRetentionBlocked

**What it means.** The range has been above its retention bound on this node for
15 minutes, and retention cannot remove its oldest segment. The `reason` label:

| `reason` | What it means | What to do |
|---|---|---|
| `committed_floor` | The oldest segment holds records that a follower whose acknowledgement counts, or the quorum mark, has not passed. The disk fills until replication catches up | Find the follower behind (`vtop_broker_follower_lag_records`) and bring it back |
| `active_segment` | The bound is smaller than one segment | Raise the bound, or use smaller segments |
| `producer_state` | The records fit the bound, and the producer files beside them do not | Raise the bound, or use larger segments |

**What the node already did.** It keeps the records: retention never removes one
that a majority does not hold. It tries again after each append, and every ten
seconds while the range's producer epoch journal is 70% full or more.

**What to check.** The free space on this node's data disk, and how fast it goes
down. A full disk stops the replica
([VtopEpochHistoryWritePending](#vtopepochhistorywritepending)).

**What to do.** As in the table. Do not delete segment files by hand.

The value is that of the last retention pass. On a range without writes no pass
runs, unless its producer epoch journal is 70% full or more
([VtopJournalNearlyFull](#vtopjournalnearlyfull)). Without a pass the alert stays
after the follower has caught up, and clears after the next writes.

**When it is safe to ignore.** With `committed_floor`, when no follower lags any
more and nobody writes to the range. With `active_segment` or `producer_state`, if
the disk has room for the range at this size: the bound is not met, and nothing else
is wrong. More in the
[observability README](../../observability/README.md#retention-blocked).

## VtopRetentionFailing

**What it means.** The last retention pass on this node failed, and none has
succeeded for 10 minutes. Old segments stay, and the disk fills.

**What the node already did.** It logged the error and tries again after the next
append, and every ten seconds while the range's producer epoch journal is 70% full
or more. While it goes on failing, the log repeats the error every five minutes at
most. The records are not affected.

**What to check.** The error in the node's log. Then the disk (read-only, full, or
failing) and the permissions of the range's directory.

**What to do.** Fix the cause. The alert clears at the first pass that succeeds.
With less than 70% in the journal that needs a new record on the range.

**When it is safe to ignore.** On a range nobody writes to, once the cause is
fixed: the last failure then stays shown until the next record.

## VtopFollowerBelowCatchUpHorizon

**What it means.** The leader's retention has removed records that this follower
still lacks. The leader sends from its own log, so it cannot fill that gap, and
the follower never rejoins by itself.

**What the node already did.** The leader keeps serving with the other replicas
and logs a WARN with the follower, its last offset and the leader's log start.

**What to check.** Whether the range has another replica to spare
([VtopRangeShortOfReplicas](#vtoprangeshortofreplicas) pages when it does not).
Whether the follower's disk was replaced: then follow
[a replica's disk was lost](lost-replica-disk.md) instead.

**What to do.** Stop the follower, rebuild its range from the leader into a new,
empty directory with `vtopctl node repair --seal-tail`
([`PRODUCTION_HA.md`](../PRODUCTION_HA.md)), and start it on that. If this
happens again, raise the range's retention bound: it is shorter than the time a
follower can be away.

**When it is safe to ignore.** Never for long: it does not end by itself. A
follower that was removed from the range is no longer reported once the leader
runs with the new replica set.

## VtopPromotionBoundaryStuck

**What it means.** The range has a new leader, and for 2 minutes it has not been
able to prove its newest records. On a v2 range every read is refused. On a v1
range reads work up to a point and are refused from there. The Kafka gateway also
refuses the latest offset meanwhile (from v0.13.1 on), so tools that show the lag
report an error or a timeout. This normally takes one round trip to the followers.

**What the node already did.** It refuses rather than show a record that could
still be replaced. No record is lost.

**What to check.** Is a majority of the replicas connected
([VtopFollowerDisconnected](#vtopfollowerdisconnected),
[VtopRangeShortOfReplicas](#vtoprangeshortofreplicas))? Then the leader's WARN line
that begins "records an older epoch wrote are on a quorum". It has the offset and
the node (`rival_node`) that may hold another record there.

**What to do.** Bring the followers back if they are missing. If they are there,
one new record ends the wait: a topic with traffic needs nothing, on another one
send a record that waits for all replicas. Consumers read that record like any
other, so agree on its content with them. The
[observability README](../../observability/README.md#promotion-boundary-stuck)
says when starting `rival_node` ends the wait instead.

**When it is safe to ignore.** On a v1 range that nobody writes to and whose
consumers have read all below the point. It stays until the next record.

## VtopMetaLeaderWithoutQuorum

**What it means.** A metadata node says it leads, and for more than 10 seconds no
majority of the voters has answered it, or none ever has. It cannot renew a lease.
The other voters can be running and still not be reached, so
[VtopMetaVoterMissing](#vtopmetavotermissing) may be quiet.

**What the node already did.** It commits nothing without a majority, so no
metadata is wrong. If the other voters reach each other, they elect a new leader
and ranges go on. If not, every lease runs out and the ranges stop taking writes.

**What to check.** `vtop_meta_raft_state{state="leader"}` on the other voters: is
there a second leader with a higher `vtop_meta_raft_term`? Then only this node is
cut off. Otherwise the whole group has no majority. Check that the voters are up,
and the network and certificates of the peer port between them.

**What to do.** Restore the connection, or start the voters that are down, each on
the disk it had. Never start one empty under the same node id. Do not change the
membership to get a majority. If all voters run and reach each other, see
[The metadata group has no leader](metadata-without-a-leader.md).

**When it is safe to ignore.** Never, except for a group that was just started and
whose other voters are not up yet.

## VtopGroupCursorBelowLogStart

**What it means.** The next record this consumer group would read is no longer on
the broker: the range's retention removed it. The number in the alert is how many
offsets lie between the group and the oldest record.

**What the node already did.** It answers the group's next fetch with
`OffsetOutOfRange`. It does not move the group.

**What to check.** Whether the group is running, and why it fell behind. Whether
the lost records are needed, and whether another copy has them, such as an archive
of the topic.

**What to do.** Have the group commit a newer position, or let its own
out-of-range setting do it. Write down which offsets it missed. Raise the range's
retention bound above the longest time the group can be behind.

**What it does not see.** A running consumer that is told `OffsetOutOfRange`, jumps
ahead and commits within 5 minutes: it lost records too, and only its own log says
so. Nor a range without a leader. Two clusters need different `namespace` labels if they use the same topic
and range ids.

**When it is safe to ignore.** For a group nobody uses any more. Its cursor stays
where it is, so silence the alert for that group. This is why it is a ticket: the
records are gone when it fires, and waking somebody does not bring them back.

## Batches stay VERIFIED

**What it means.** `vtop_verified_batches_waiting` is above zero, or the log says
`VERIFIED batch ... is still not committed: ...`. An earlier run stored and verified
these batches and stopped before it committed them. At the start of this run the
object store could not be read, or a batch below them in the same source waits.

**What the engine already did.** It looks at each batch again, at least once a
minute, and commits it as soon as it may. After five minutes it says what a batch
waits for, for one batch of a source at a time.

**Nothing is lost by the waiting.** Do not delete the objects, the rows of the ledger
or the source files. A restart is not needed and changes nothing.

**The coverage audit** counts only committed batches. While a batch waits,
`vtopctl audit-coverage` can call its range a `hole` (`failed and never re-archived`)
and fail, although the object is in the store. Run it again once
`vtop_verified_batches_waiting` is 0, before you archive a range by hand. A batch above
a range that was given up stays `VERIFIED` for good, and so does its `hole`. Do not
archive that range again: the `object_uri` of the batch in `vtopctl list-batches --json`
names the object that has it.

**A syslog spool with nothing at its path** can keep a batch waiting too. The start says so with the WARN
`not committing a VERIFIED batch of syslog spool`. The batch is archived, and the same holds for its `hole`.
If the spool comes back, for example with its disk, the engine reads it on from its position. If another
spool is there at a start, the batch is normally committed then.

**What to do** depends on the reason in the line:

| The line says | What to do |
|---|---|
| `could not be read back from the object store` | See that the engine can reach the store and may read from it (`s3:GetObject`, `s3:GetObjectVersion`, the KMS key). With `backend: localfs` and `not mounted` in the line: mount the disk. With `the disk has not answered the last questions yet`: the mount hangs. Bring it back; the engine then goes on by itself. |
| `its file is there and cannot be opened or read` | Make the file readable for the engine. It is read again, and its range is committed by that. |
| `its file is there, and is read again` | Nothing. If it goes on, look for `batch failed` in the log: the re-read fails, and that line says why. |
| `its file was renamed and could not be opened yet to be read again` | Nothing at first: the engine tries again by itself. If it goes on, see that the engine may read the file under its new name, and that the process may open enough files (`LimitNOFILE`, `ulimit -n`). The batch is committed after the re-read, which also reads the lines above it that nothing else reads. |
| `its partition has not committed anything above it` | Nothing, if the topic still gets records: the next commit of the partition takes the batch along. A partition that gets no more records keeps it waiting. Its object is in the store. |
| `range ... below it in the same source failed and is not archived` | Look for that range in the log, or in `vtopctl list-batches --json`. If it was given up, follow [VtopSourceReplayRefused](#vtopsourcereplayrefused). The batches above it stay `VERIFIED` for good. Their objects are in the store. |
| `a batch below it in the same source waits too` | See what the log says of that batch. |

**An ERROR line `the object of committed batch ... does not check out`** can end the
waiting. The range was read again and committed, under the object that was already
stored or under one of its own, and nothing in the archive has the range any more:
these objects have been lost or damaged since. This run keeps the source file,
even with `delete_after_commit`. Copy the file away before the next start, and find
out what changed the object. To archive the range again, give the copy a new name that a
source pattern matches. If the log then says `it is a copy of the file archived under`,
the engine has taken it for archived: keep the copy itself.

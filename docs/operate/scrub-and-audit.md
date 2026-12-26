# Scrub and coverage audit

Verification gates each commit, but nothing reads an object again after it is
committed. Two scheduled commands close that gap. Both are read-only and can
run beside a live engine. They check the guarantees described on
[Security](../concepts/security.md#integrity).

| Command | Question it answers | Reads |
|---|---|---|
| `vtopctl audit-coverage` | Is every source range archived, with no holes? | The ledger and the prune digests. With `--check-storage`, one HEAD per committed object and manifest. |
| `vtopctl scrub` | Is every committed object still intact and authentic? | Each committed batch's manifest and object, from storage. |

Both exit non-zero when they find a problem, so a cron job or a Kubernetes Job
fails visibly. Neither repairs anything: the remedy for a finding is a restore
from a replica or backup, or recording the loss. The steps, and what each
finding costs, are in [Disaster recovery](disaster-recovery.md).

A SQLite ledger that is not at the path `engine.state_store` names is an error
too, for both and for `vtopctl audit verify` and `prune-ledger`: the command
names the path, exits 1 and creates no ledger, and the metrics file and the
cursor stay as they were. So a metrics file can go on saying that the last run
passed: watch the exit status, or the age of the file's timestamps. The engine
creates the ledger at its first start.

A ledger that is there and empty is checked, and passes. `vtopctl status`,
`verify-manifest`, `audit list` and other commands still create one at a path
that has none, and a release before this check may have left one behind. On an
engine that has archived something, these say that the path or the file is
wrong: `total batches: 0` from `status`, `0 ledger row(s)` in the first line of
the scrub and the coverage audit, and `0 row(s)` from `audit verify` once the
ledger has been pruned, migrated or replayed. With `--json` the scrub's report
has `sources.ledger_rows` at 0, and the coverage audit's has `ledger_rows` at 0.

## Coverage audit

```bash
vtopctl audit-coverage --config /etc/vtop/config.yaml
vtopctl audit-coverage --config /etc/vtop/config.yaml --check-storage \
  --metrics-file /var/lib/node_exporter/textfile/vtop_coverage.prom
```

| Flag | Meaning |
|---|---|
| `--config` | The engine's config. Required. |
| `--digest-dir` | Where prune digests are read from. Default: `engine.ledger_digest_dir`, else `<database file>.ledger-digests` beside a SQLite file, else `<engine.work_dir>/ledger-digests`. |
| `--check-storage` | Also check that every committed object and manifest is present, and every object at its recorded size. |
| `--allow-undecided` | Pass although ranges are `undecided`. They are listed and counted as without it. |
| `--metrics-file` | Also write the result as a Prometheus text file. |
| `--orphans-limit` | List at most this many unreferenced objects (default 200; 0 lists none). The counts and the gauge always cover all of them. |
| `--orphans-after` | List unreferenced objects after this key: the value the previous page printed. |

For each source unit (a Kafka topic-partition under one consumer group, or a file or
spool file at one inode), committed ranges must tile. A range that failed and was never
archived again, or a gap in a file's bytes, is lost data. Ranges above the last commit
are pending, not holes, and overlaps are counted as duplicates. A failed range at the
end of a file or spool is pending also when the file is gone, so the audit can pass over
a loss ([VtopSourceReplayRefused](runbooks.md#vtopsourcereplayrefused)). Once a new file has
the path and the inode number, it is a hole.

**`ok` is said only of the range after `over`.** Nothing below the first range that has a row is
judged. If that range of a file or spool begins above byte 0, the audit passes and prints `not judged
[0, N)`. That is normal for a file that was read under another name before: its first bytes are
in the unit of that name. The line is the same if rows were pruned and their digest is not found, and if
the first batch failed and its row was never written. Then the bytes can be in the file only. So
do not delete a file because the audit says `ok`. With `--json` the first byte that has a row is
`not_judged_below`, which is absent if that is byte 0.

The line is about what the file held first. If it was written over since, or replaced by a file with
its inode number, and the first batch of the later content was lost without a row, the audit passes
as well. It then lists the range as `unproven`, or says nothing if no row shows that the content
changed.

A failed range of a file or spool is `undecided` when later rows cover it, but can be of another
file: one that got the inode number of the deleted one and begins with the same bytes. The audit
compares what the rows record: the first page, the page below the end, the digest of all bytes, and
when the file was made. If they show one file, the range is archived; if they show two, it is
judged by the rows of its own file; if they show neither, it is undecided. The unit is `part` then, and the audit
exits non-zero with the last line `coverage audit UNDECIDED`.
[What to do](runbooks.md#a-range-the-coverage-audit-lists-as-undecided). With
`--allow-undecided` it passes, and says `coverage audit PASSED, 1 range undecided`. With `--json` the
ranges are the `undecided` of a unit, which is absent when it has none.

A range is `undecided` as well when no row of the ledger is of it, but the file was read on above
it, and rows of what the file held before lie over it. Then `failed_batches` is empty and the entry
has the `reason` `no_row`. [What leaves such a range](runbooks.md#a-range-without-a-row).

**One false alarm is known.** Two files had the same inode number, one after the other, and both were
renamed to the same name, such as `app.log.1`, before all of them was read. A range of the second one that
was archived under its first name, `app.log`, is then `undecided` under `app.log.1`, or a `gap` if the two
begin with the same 4,096 bytes. The audit does not pass it by itself: a file that was written over
in place can leave the same rows, and then the range is lost.
[How to tell](runbooks.md#a-range-that-is-archived-under-an-earlier-name).

If a file was written again in place after a range was first read, and later rows have the new
bytes there, the range is a `hole` with a reason of its own: `the file was written again after the
range was first read, or replaced by one with the same inode number`. Bytes of the range may be
missing, or only bytes below it were changed: the ledger cannot always tell.
[How to judge it](runbooks.md#vtopsourcereplayrefused). `--allow-undecided` does not cover it. With
`--json` the entry in `failed_holes` has a `reason`, `written_again`, or `written_again_below` if
bytes below the range were changed for certain. A hole that no later row covers, or whose file was
replaced by one made at another time, has no `reason`.

A Kafka topic
that was deleted and recreated is a unit of its own, named with its topic id (as is any
Kafka unit with a failed range in a hole): ranges of the old topic do not cover a gap in
the new one, and a failed range of the old topic is a hole, also above its last commit,
because nothing can read it again.
If the new topic's ranges begin exactly where the old one's end, its first records
were skipped, and the audit fails; that entry stays after the records are read with
a second engine ([VtopKafkaTopicRecreated](runbooks.md#vtopkafkatopicrecreated)). If
they begin elsewhere above offset 0, the unit is `part`: its start is not judged, and
that alone does not fail the audit. What the audit can and cannot judge, including
file rotation and replaced files, is in
[Production HA §6.6](../PRODUCTION_HA.md#66-ledger-retention--pruning-implemented--incremental-delete-128).

What to do about a `hole` line of a Kafka partition is in
[Troubleshooting](troubleshooting.md#kafka-records-that-are-missing-from-the-archive). Do it while
the topic still has the records.

### Beside a running engine

The verdict is about one instant. The audit reads the ledger with one
statement, so what an engine writes while it runs is not in it, and it reads
the prune digests after that, so a row pruned meanwhile is judged from the
ledger it read or from the digest, once.

The audit's memory grows with the ledger. It keeps a short form of each row,
not the row itself, and the report of each file; with `--check-storage` it also
lists the ids of the batches it has to ask about. In the project's test that
took about 600 bytes a batch without `--check-storage` and about 500 with it.
The ids in that test are 12 characters. Real ones are longer, up to 200 bytes,
and with `--check-storage` add that length for each batch; longer file names add
theirs. If some files have to be compared as above, the audit reads the ledger a second time
and keeps about 150 bytes more for each batch of those files.

`--check-storage` comes after the verdict and can take hours. It reads the
ledger again, 500 rows at a time, and holds no statement open while it asks
the object store, so it does not hold back SQLite's WAL or PostgreSQL's
vacuum. It covers the batches the verdict covers, so it ends however fast an
engine commits new ones; the next audit has those. A row pruned before its
turn is checked from the digest the prune wrote: when the ledger is through,
the audit reads the digests that are new since it started. If the prune wrote
its digest to a directory the audit does not read, the audit cannot check those
batches; it reports how many as a storage finding and exits non-zero. Give it
the directory the prune writes to (`--digest-dir`) and run it again. With
`--json` that finding has `"kind": "not_checked"` and a `count`, and its
`batch_id` and `uri` are empty: it is not about one batch. No other finding has
a `kind`.

A ledger that cannot be read to its end gives no verdict: the command prints
the error and exits non-zero, and `--metrics-file` is left as it was.

If the ledger or a digest stops being readable during `--check-storage`, a
database failover for example, the verdict stands and the check ends there. The
report has the verdict, the findings so far and how far the check came:

```text
storage: INCOMPLETE: 1000 of 84211 committed batch(es) checked, then the check stopped: ...
coverage audit INCOMPLETE
```

The last line is `coverage audit FAILED` instead if something had been found.
Either way the command exits non-zero. With `--json` the report has
`storage_incomplete`, with `checked`, `of` and `error`; the field is absent when
the check covered everything, and an empty `storage` beside it says nothing
about the batches that were not checked. Run the audit again: it starts from
the first batch.

`--metrics-file` then depends on what was found:

- **Something was**, in the verdict or in the storage check: the file is
  written, with `vtop_coverage_audit_passed 0`.
  `vtop_coverage_audit_storage_findings` counts what the check found before it
  stopped, so there may be more. If that is nothing it is `-1`, not checked,
  and not `0`.
- **Nothing was**: the file is left as it was, and standard error says so.
  `vtop_coverage_audit_last_run_timestamp_seconds` then keeps the time of the
  audit before. Alert on its age as well as on `vtop_coverage_audit_passed`.

### Objects no committed row names

A failed attempt can leave an object in the store that no committed row names
(#774): the attempt uploaded it and then failed, and the replay wrote another
object (a per-attempt key, different bytes, a fallback key) instead of reusing
it. `vtopctl scrub` reads committed rows only and `--check-storage` probes
committed objects only, so nothing else sees it. The audit reports it from the
ledger and the prune digests, with no listing of the bucket and no store
request, so it needs no `s3:ListBucket`. What the scrub and `--check-storage`
need is in the [read-only policy](../SECURITY_MODEL.md#s3-policies-to-copy).

An object is reported when a FAILED, REPLAY_REQUIRED or SUPERSEDED row
recorded it as uploaded and no row in OBJECT_UPLOADED, MANIFEST_UPLOADED,
VERIFIED or SOURCE_COMMITTED names the same key. A replay that reused the
object (#626) names it, so it is not reported, and neither is a batch still on
its way to a commit. Per source the report gives the count, the sizes the
ledger recorded added up, the count by kind (`failed`, `replay_required`,
`superseded`) and, up to `--orphans-limit` of them in key order, each key with
the batches that recorded it:

```text
unreferenced objects: 2 object(s), 33 recorded byte(s), uploaded by a failed, ...
     file app: 2 object(s), 33 byte(s) (failed 2)
          failed s3://archive/tenant=a/.../app-20261120T0101-b0-120.raw.gz (batch-1), 11 byte(s)
     listed 1 of 2; for the next page pass --orphans-after s3://archive/tenant=a/...
```

What it means, and what to do:

- It is storage cost and never loss, so it does not change the exit status
  that signals lost data and does not fail `audit-coverage`.
- The command deletes nothing. Under S3 Object Lock each such object is
  retained until its date, and under `compliance` nobody can remove it, so it
  is budget; see [S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md#storage-cost).
- Decide on deletion from the objects, not from this report alone. The report
  sees only the ledger and the digests you give it: a committed row pruned
  without a digest (see `--digest-dir`) cannot protect its object here. Check
  a key against the committed manifests (`vtopctl verify-manifest`, `scrub`)
  before removing it.
- An object whose ledger row a power loss rolled back (the in-flight tail,
  ARCHITECTURE §12) is named by no row at all, so this report cannot find it.
  Only a bucket listing can, and the audit does not make one.

The gauges are `vtop_coverage_audit_unreferenced_objects{source_type}` and
`vtop_coverage_audit_unreferenced_object_bytes{source_type}` in the
`--metrics-file`, written whatever the page size. An alert on a rise, for a
deployment whose audit runs daily:

```yaml
- alert: VtopUnreferencedObjectsGrowing
  expr: delta(vtop_coverage_audit_unreferenced_objects[7d]) > 0
```

## Scrub

```bash
vtopctl scrub --config /etc/vtop/config.yaml --json
```

For every committed batch, in the ledger or in a prune digest, the scrub
downloads the manifest at its pinned version, checks its self-hash and MAC and
that it binds to the ledger row, verifies the object's stored content against
the manifest, and checks that the manifest's current key still holds the
pinned version.

| Flag | Default | Meaning |
|---|---|---|
| `--config` | Required | The engine's config. |
| `--digest-dir` | As `audit-coverage` | Where prune digests are read from. |
| `--concurrency` | `4` | Batches checked at once, 1 to 256. |
| `--max-objects-per-sec` | - | Start at most this many batches per second. Fractions allowed, down to one a day. |
| `--max-bytes-per-sec` | - | Read at most this many object bytes per second, by recorded size. |
| `--limit` | - | Check at most this many batches this run. |
| `--cursor-file` | - | Resume after the batch this file names, and record progress in it. With `--limit`, successive runs walk the archive a slice at a time. |
| `--sample` | - | Check this many batches chosen at random. Not with `--limit` or `--cursor-file`. |
| `--seed` | random | The sample's seed; printed either way. Needs `--sample`. |
| `--metrics-file` | - | Write the results as a Prometheus text file. Totals carry forward from the file it replaces. |
| `--check-retention` | off | Also read each batch's S3 Object Lock retention, and each verification receipt's when receipts are checked, and expect the mode `upload.object_lock` sets. Refused when the config has no `upload.object_lock`. See below. |
| `--require-receipts` | off | Check each batch's verification receipt, and report a missing one as a finding. Receipts are checked without it when the config sets `manifest.verification_receipts`; a missing one is then counted, not a finding. See below. |

Each batch gets one result:

| Result | Meaning | Finding |
|---|---|---|
| `ok` | Content matches the authenticated manifest, which matches the ledger. | No |
| `limited` | Present at its size, no digest compared (size-only verification). | No |
| `missing` | The object, the pinned manifest version or the manifest's current key is gone. | Yes |
| `mismatched` | Something is stored, and it is not what was committed. | Yes |
| `unauthenticated` | The manifest does not parse, fails its self-hash or MAC, or does not bind to the ledger row. Also a manifest signed with a key this config does not hold, or a retired one: the detail names the key id ([key rotation](manifest-key-rotation.md#what-the-messages-mean)). | Yes |
| `unreadable` | The store answered with an error other than absence, or, with `backend: localfs`, the disk is probably not mounted, or the batch left the ledger during the run and no digest has it. Nothing was proven. | Yes |
| `unsupported_version` | The manifest is from a newer release than this binary reads. Upgrade the scrub's binary and run it again. | Yes |

The scrub can run for hours beside a running engine. It reads which batches are
committed when it starts, from the ledger and then from the prune digests, and
reads their rows 500 at a time as it comes to them. No read of the ledger is
open while it asks the object store. Its memory grows with the ledger by the id
of each committed batch, up to 200 bytes, and by the whole row of each batch in
a prune digest. The ledger is so read twice; when a SQLite ledger is
larger than the free memory, the second read comes from the disk, and how long
that takes was not measured.

What the paged reads mean for a run:

- **A batch committed after the start** is not in the run. The next pass, or
  the next run over everything, has it.
- **A batch pruned from the ledger before its turn** is checked from the digest
  the prune wrote. If that digest is not in the directory the scrub reads, the
  batch is reported as `unreadable`, with a detail that begins `not checked`:
  nothing says where its object is. This is not a damaged object, and there is
  nothing to restore. Pass the directory the prune writes to as `--digest-dir`,
  on every scheduled run. The next pass then checks the batch; to check it at
  once, run a scrub without `--cursor-file`. The alert on findings clears a
  window after the run that reported it, as for any finding.
- **A ledger that cannot be read when the next rows are due** is waited for: the
  scrub logs one line that begins `scrub waiting` and tries again for two
  minutes, or for four times `engine.state_store_timeout_seconds` if that is
  less. A database fail-over is usually over by then, and the run goes on. That
  is when the last try starts. A database that accepts connections and does not
  answer can hold the first and the last try for ten times the limit each, so
  the scrub may take 12 minutes to give up at the default.
- **A database that refuses** is not asked again: a refused login (which could
  lock the account), a database, table or column it does not have, or a missing
  privilege. The run ends as below, at once. This is told apart on PostgreSQL
  only, by the error code; a pooler in between may answer with another, and the
  scrub then tries again as for a ledger that cannot be read.
- **A PostgreSQL login has to stay valid for the whole run**, which can be
  hours. The scrub replaces a connection after 30 minutes, and logs in again
  with the credentials it started with.
- **A ledger that stays away** ends the run. A row this release cannot read does
  the same, after the same wait. The report has the batches checked until then
  and their findings, a line `scrub: INCOMPLETE: N of M batch(es) checked, ...`
  (with `--json` the field `incomplete`, with `checked`, `of` and `error`, which
  is absent otherwise), and `scrub INCOMPLETE` as its last line, or `scrub
  FAILED` if it had found something. The command exits non-zero. With
  `--metrics-file`:
    - A stopped run with findings writes them to the file and moves the cursor
      to the first batch that was not checked, where the next run goes on.
    - A stopped run without findings leaves the file and the cursor as they
      were and says so on standard error, so the next run checks the same slice
      again.

    One exception: a value that SQLite holds with another type than its
    column's stops the command with exit status 101, and without a report.
- **A finding of a stopped run stays in the metrics** until the pass is complete
  and after it: `vtop_scrub_last_finding_timestamp_seconds` and the counters are
  carried from run to run. `vtop_scrub_last_run_findings` is not; it is about
  the latest run only. Alert on the first, and on the age of
  `vtop_scrub_last_run_timestamp_seconds`, which a stopped run without findings
  does not move.
- **A report that cannot be written**, for example to a full disk, makes the
  command exit 1. With `--metrics-file` the file is written all the same and the
  cursor moves on; which batches had findings is then in the log only, a warning
  for each. Without it the cursor does not pass a finding, so the next run
  reports it again.
- **Without `--metrics-file`** the report is all there is, and `--cursor-file`
  moves to the first batch that was not checked either way. Without a cursor the
  next run starts again. Use `--limit` so that a slice is short.

With a manifest key configured, the report also counts the manifests that
authenticated by the key that verified them (`manifests authenticated by
key: q3-2026=4 q4-2026=2`, and `vtop_scrub_manifest_keys_total{key_id}` in
the metrics file). After a key rotation, that line is how you confirm every
key the archive was signed with still verifies; see
[Rotate the manifest MAC key](manifest-key-rotation.md).

With `--check-retention` (#684), each batch whose content passed also gets a
retention result, from its object at its key and its manifest at the pinned
version (the worse of the two), counted in `vtop_scrub_retention_total{result}`
and printed as a `retention:` line:

| Retention | Meaning | Finding |
|---|---|---|
| `locked` | Under the configured mode until a date still ahead. | No |
| `elapsed` | Under the configured mode until a date that has passed: normal for an object older than `retain_days`. | No |
| `missing` | No retention: written without it, or removed by a principal allowed to bypass governance. It can be deleted or overwritten. | Yes |
| `mode_mismatch` | Under another mode than the configured one. | Yes |

`elapsed` and `missing` objects are not reused by the engine: a replay that
resolves to one writes a fresh locked object under its attempt key instead,
and leaves the old one as it is (#709).

A retention that cannot be read makes the batch `unreadable`. The scrub needs
`s3:GetObjectRetention`; see [S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md).

When the config sets `manifest.verification_receipts`, or with
`--require-receipts` (#671), each batch also gets a receipt result: its
verification receipt read beside the manifest, authenticated with the key it
names, and bound to the ledger row. Counted in
`vtop_scrub_receipts_total{result}` and printed as a `receipts:` line:

| Receipt | Meaning | Finding |
|---|---|---|
| `ok` | It authenticates and names this batch as the ledger recorded it. | No |
| `missing` | No receipt is stored: normal for a batch archived before receipts were enabled. | Only with `--require-receipts` |
| `invalid` | It does not parse, or fails its self-hash or MAC with a key this config holds: edited, or forged without the key. | Yes |
| `unauthenticated` | It names a key this config does not hold, or a retired one. Not proven bad. | Yes |
| `mismatched` | Another batch's receipt, or one naming another manifest digest or version, another object, or another verification class than the ledger's. | Yes |
| `unreadable` | The store answered with an error other than absence. | Yes |

With both `--check-retention` and receipts checked (#710), the scrub also
reads the retention of every receipt it found (including one that is
`invalid`, `unauthenticated` or `mismatched`), at its current key, since
receipts are not pinned in the ledger, and expects the same mode. That is one
more request per receipt. It is counted in its own series,
`vtop_scrub_receipt_retention_total{result}`, and printed as a `receipt
retention:` line, so a receipt without a lock is never counted as an object
without one; a finding prints as `FAIL receipt retention missing <batch>`:

| Receipt retention | Meaning | Finding |
|---|---|---|
| `locked` | Under the configured mode until a date still ahead. | No |
| `elapsed` | Under the configured mode until a date that has passed. | No |
| `missing` | No retention: written before the profile was set, found unlocked by the engine's read-back after the write (it logged `verification_receipt_failed`), or removed by a principal allowed to bypass governance. The receipt can be deleted or overwritten. A scrub without `s3:GetObjectRetention` reads every lock as missing. | Yes |
| `mode_mismatch` | Under another mode than the configured one. | Yes |

A receipt finding is about the evidence, not the data: the batch's object and
manifest are checked on their own, and a tampered receipt that is also
unlocked gets both findings. A missing receipt is not read and is not a
retention finding: it stays `missing` in `vtop_scrub_receipts_total`. A
receipt whose retention cannot be read is an `unreadable` receipt, not an
unreadable batch. Without `--check-retention`, or when receipts are not
checked, no receipt's retention is read, and the metrics file carries the
series' totals forward unchanged.

The scrub writes no receipt. What a receipt proves is in
[Verification receipts](verification-receipts.md).

## Schedule them

There is no periodic mode inside the engine. Run both on a schedule, under an
identity that can read the state store and the bucket and nothing more, and
start the schedule after the engine's first start: with a SQLite ledger, a run
before it exits 1. Size
`--limit` so the hourly runs cover the archive within your pass window: for
example, 1,000,000 committed batches once a week is about 6,000 per hourly run.

crontab ends a command at the newline, so put the options in a script:

```bash
#!/bin/sh
# /usr/local/bin/vtop-scrub: a slice of the archive per run; a full pass about once a week.
exec vtopctl scrub --config /etc/vtop/config.yaml \
  --digest-dir /var/lib/vtop/ledger-digests \
  --cursor-file /var/lib/vtop/scrub.cursor --limit 6000 \
  --concurrency 4 --max-bytes-per-sec 20000000 \
  --metrics-file /var/lib/node_exporter/textfile/vtop_scrub.prom --json \
  > /var/log/vtop/scrub.json
```

```text
0 * * * * /usr/local/bin/vtop-scrub
```

Pass `--digest-dir` wherever the ledger is pruned: without the digests, the
scrub and the audit see only the rows still in the ledger.

From the container image, run `vtopctl` directly (`--entrypoint vtopctl`, or
`command: [vtopctl]` in Kubernetes). The image's entrypoint adds its own
`--config` and requires writable data directories, which a read-only job does
not need. A Kubernetes CronJob needs a persistent volume for the cursor and
the metrics file, and `concurrencyPolicy: Forbid`; the full example is in
[Production HA §7.5](../PRODUCTION_HA.md#75-re-verifying-committed-objects-vtopctl-scrub-implemented-628).

## Alert on the results

The scrub's metrics are not on the engine's `/metrics`; they are in the file
`--metrics-file` writes, for a node exporter's textfile collector or a
Pushgateway. Alert on `vtop_scrub_last_finding_timestamp_seconds` rather than
on the latest run's count: with a rotating cursor, the next slice reads zero
while earlier damage is still there. The metrics and an example rule set are
in the [observability README](../../observability/README.md#archive-scrub).

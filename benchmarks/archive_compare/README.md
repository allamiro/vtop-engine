# A Kafka topic to object storage: VTOP, Vector and Kafka Connect S3 (#746)

Use cases (a), (d) and (e) of [#744](https://github.com/allamiro/vtop-engine/issues/744): a Kafka topic archived
to an S3-compatible bucket by VTOP and by the two tools people use for the job, with the crash safety of each
measured by an independent checker. #595's rules 1 to 10 and #744's rules 11 to 21 apply. The shared code
(registry, schema, plan, resumable runner, checker, S3 tap, kill schedule, cgroup sampler, report) is
[`benchmarks/compare_common/`](../compare_common/); this package adds the producer, the offset sampler, the
bucket checker's key rules, the three tools' configurations and the lab.

| system | profile | what "committed" means, from its docs |
|---|---|---|
| VTOP (commit under test, AGPL-3.0-only) Kafka source, `s3_native` | `strong` (default); `verify-off` (non-default, labelled: isolates the cost of verification, never run in a crash or fault cell); `verify-readback` (non-default, labelled: `strong` with `checksum.algorithm: blake3`, designed to verify by reading the object back, and 4 MiB objects instead of 32 MiB; for the `verify-fault` cell, in no drain or live cell of a shipped plan); `strong-small` (`strong` with an object per 1,000 records and a 100 ms idle poll, for the `store-outage` and `recreated-topic` cells); `age5` (`strong` with `batching.max_batch_age_seconds: 5`, not 60, for `jan-live-age`: [below](#a-shorter-batch-age)) | the consumer offset is committed only after the batch is VERIFIED against the stored object; auto-commit is refused |
| Vector 0.61.0 (MPL-2.0) `kafka` source, `aws_s3` sink | `acks` (sink acknowledgements, memory buffer, `when_full: block`) and `disk-buffer`; `acks-small` (`acks` with an object per 1,000 events, for the same two cells) | with acknowledgements the offset advances after the sink delivered the event; with a disk buffer once the event is in the buffer (synced every 500 ms) |
| Kafka Connect S3 sink, Lenses Stream Reactor 12.1.2 (Apache-2.0), on the Connect runtime of `apache/kafka` 4.3.2 | `exactly-once`; `exactly-once-small` (the same with an object per 1,000 records, and the connector's documented retry policy: `connect.s3.error.policy=RETRY`, `connect.s3.max.retries=20`, `connect.s3.retry.interval=60000`), for the same two cells | `connect.s3.exactly.once.enable` (the documented default): the object is staged under `.temp-upload/`, copied to its final key under an ETag fence, and the offset moves only after the `.indexes/` entry is updated |

The source is one Apache Kafka 4.3.2 node (KRaft, RF=1, 3 partitions), identical for every tool and not under
test; the store is the lab MinIO build (`docker/minio`, upstream archived). Pins (by tag and digest, or zip sha256) are
in [`products.toml`](../compare_common/products.toml) and the compose file; a test fails if they differ.

Configurations: [`tools/`](tools/), one file per system and profile, with a comment per setting naming the
documentation page and the telemetry setting stated. [`tools.json`](tools.json) is the list of tools and
profiles. `run.py` refuses to start when one differs from `HEAD`, and the CSV carries each file's sha256.

## What a run does

Each system run is its own Compose project ([`compose.yml`](compose.yml)) on fresh volumes:

1. The source, the store and the **offset sampler** start. The sampler is a console consumer on `__consumer_offsets`
   that writes every offset commit, as the broker stamps it, to `commits.jsonl`; [`commits.py`](commits.py) turns it
   into the group's lag at any moment and into the time each record was committed, with no polling gap.
2. The **seeded producer** ([`producer.py`](producer.py)) writes records, each one compact JSON object of exactly the
   cell's size (100 B or 1 KiB) with `id` (`vtb-<run tag>-<sequence>`), `p` (partition) and `s` (sequence). A record
   is a pure function of the seed, the run tag, its sequence and its size; its partition is the murmur2 hash of its
   key (the broker's default partitioner), and `run.py` compares the partitions' end offsets with the counts the
   producer computed before a tool starts. A backlog is written before the tool starts, with `acks=all`. The ids,
   not Kafka offsets, are the ground truth: Vector does not preserve offsets.
3. The tool starts in its limit class (2 CPUs and 2 GiB, no swap; 1 CPU on a hosted runner; Connect's JVM at
   `-Xmx1g`). A tool that exits at start is a `refused` row with its own error; a configuration that cannot be
   written is a `refused` row, never a weaker one. Nothing is timed or crashed for a tool whose smoke did not pass.
4. The cell runs (below), then the run waits for **quiescence**: the group's lag is 0 and no new object has appeared
   for 75 s (one 60 s batch age and margin).
5. The **checker** ([`check_bucket.py`](check_bucket.py)) mirrors the whole bucket, gunzips every data object, parses
   its JSON lines and compares the embedded ids with the seeded set: `gaps`, `duplicates` (extra copies),
   `torn_objects` (cannot decompress, or a partial last line), `orphan_objects` (Connect's `.temp-upload/` and
   `.indexes/` keys and incomplete multipart uploads, listed by name) and `unexpected`. VTOP's manifest and receipt
   objects are metadata. It never reads a tool's state.

| cell | class | what |
|---|---|---|
| `smoke` | correctness | records across the 3 partitions, every one read back against the seeded value (byte-exact where a tool stores the value as it came, JSON-equal where Connect rewrites it); anything else and the tool is `failed` and nothing is timed |
| `drain` | performance | 2,000,000 x 100 B and 1,000,000 x 1 KiB pre-loaded; the window runs from the tool's start to the later of its last object and the group's lag reaching 0: records/s and MiB/s of source bytes, CPU-seconds per GiB and sampled peak RSS over that window (the tool's cgroup), store requests per GiB by method (MinIO's own counters, never the tap), object count and size p50 and p99 |
| `live` | performance | a producer at 50% of the slowest tool's median drain rate for the size; 2 min warm-up excluded, 10 min measured; per record the time to store-visible (MinIO's LastModified) and the time to source-committed (the broker's stamp on the group's first commit past it), p50 and p99; `achieved_rate` is the sink's rate, the records a second the tool's group committed past in the measured window (the producer is open-loop, so its own count is only the offer); `sustained` is true only if that rate is within 5% of the offered rate, the group's lag did not grow by more than 5% of the window's offered records, and no record was lost, so a tool that drains its backlog after the window is `sustained = false` and not ranked (a tool that commits before delivering, such as Vector's disk buffer, is judged on its commits) |
| `live-check` | correctness | the `live` cell's path at a rate its plan fixes, on any host: the counts, `offered_rate`, `achieved_rate` and `sustained`, and no latency. The `hosted-live` plan runs it at a rate the producer can write and at one it cannot. Its window there is two minutes, so `sustained` says little about a tool that commits once a minute (Connect), and `assert_live` does not judge it |
| `crash-K1`, `crash-K2` | correctness | through the S3 tap: `kill -9` at the start of the Nth object PUT (K1), or right after the store answered it (K2; a PUT answered with an error does not fire it); a bucket-level PUT such as CreateBucket is not counted (#748); restart at once; three kills per run; after the last, run unfaulted to quiescence, then check. A run whose tool went idle before every trigger fired keeps its observed counts and says so in `note` |
| `crash-K3` | correctness | `kill -9` at a seeded time after each (re)start |
| `verify-fault` | correctness | the tap flips one bit in the body of a read-back for one object in ten (one in five in the `verify-readback` plans; a seeded hash of the key). Per run: objects selected, read back, noticed, and committed past ([`faults.py`](faults.py)). A tool the tap saw issue no object GET in the run is a `refused` row whose note gives its HEAD and PUT counts, not a score: it was shown nothing corrupt (VTOP `strong` verifies with the store's own SHA-256 over HEAD, so it is refused here). VTOP's `verify-readback` profile is designed to read every object back, so that the flip reaches its read-back check (the SDK's check of the checksum the store sent with the body, or, when the store sent none, VTOP's own BLAKE3 over it): the batch is designed to fail, its range to be replayed, and the replay to go under a fresh attempt key while the corrupt-looking key is left as it is. Its row's `note` carries the evidence from VTOP's own log (`read-back evidence: gets=... readback_failures=... object_readback_failures=... readback_verified=... key_fallbacks=... failed_then_committed=... flipped_data_keys=... ranges_short=... flipped_attempts_accepted=...`): each data object the tap flipped must have failed its own verification, so a replay's second copy of the records is not taken for a refusal, and `duplicates` above 0 is expected there: the failed batch's object and its replay hold the same records |
| `store-outage` | correctness | the object store goes away while batches are in flight, and a producer writes on beside the tool: [below](#the-store-goes-away) |
| `recreated-topic` | correctness | the topic is deleted and made again under its name while the tool reads it, with a new log longer or shorter than the old one: [below](#the-topic-is-made-again) |

**A live cell is refused when its producer cannot write the rate.** Before the tool starts, the runner runs the
producer flat out for ten seconds through the same path (the seeded producer, the pipe, the console producer, the
broker, on a topic no tool reads), and measures the last five. A rate above 0.8 of that is a `refused` row that names
both figures; an accepted row carries the capacity and the rate really written in its `note`. A run whose producer still
wrote more than 5% under the rate in the measured window is refused too. A `live` row refused either way ends the run
with an exit code of its own ([Exit codes](#exit-codes)). The rules are in
[`compare_common/capacity.py`](../compare_common/capacity.py).

The kill schedule (the Nth PUT, the seconds) comes from a recorded seed and the run number, never from the tool, so
every tool meets the same schedule. `kills.csv` records each kill, its trigger and the seconds from
its restart to the first object the tool wrote before the next kill, or that there was none. The CSV's
`seconds_to_first_object_after_restart` is the median over a run's restarts, one with no object counted as the longest.

## A shorter batch age

In December's live run ([results](../../docs/benchmarks/aws-v0.12.7.md): 3,851 records/s of 1 KiB, one c6i.4xlarge, the
lab MinIO beside it) Vector showed a record five times sooner than VTOP `strong`, because it finished an object about
every 4.4 s where VTOP took 25 s per partition to fill 32 MiB. `jan-live-age` runs that cell again at the same rate with
VTOP `strong`, VTOP `age5` and Vector `acks`. The live rows now also count `objects` and their sizes: more and smaller
objects are the price of the shorter age, and the report shows both.

`assert_age` fails the run unless `age5` wrote at least twice as many objects as `strong` in each repetition, since a
setting that did not apply would give `strong`'s latency under another name. `hosted-live-age` proves the pieces on a
hosted runner, with no latency: both profiles at 1,000 records/s. The report draws each tool in the first profile its
plan names, so `age5` is a column of the tables, not a bar.

**A short window cannot say whether a tool kept up.** `sustained` compares what the group committed between the two ends
of the window with what was offered, within 5 %, and a tool commits in steps. In the 60 s of `live-check`, `age5` commits a
partition about every 6 s, so one step more or less is up to 10 % of the window: a hosted run called it `false` at 1,000
records/s while no record waited longer than 8 s, and the same window two seconds later would have said `true`. In the 600 s
of `live` and `jan-live-age` December's step of 25 s is 4 %. So no plan judges the verdict of a `live-check` row, and an
impossible rate is proved by `hosted-live`, which refuses it before the tool starts.

**What the other sources have instead.** The batch age is one setting for every VTOP source, but this cell measures
Kafka only. The live cell for files and for the syslog spool is in [`spool_compare`](../spool_compare/), at a batch age
of 60 s; no plan runs those two at a shorter one. The age applies to whole files too, and
[`link_compare`](../link_compare/) has no live cell, so nothing here measures it for them.

## The store goes away

`store-outage` asks one question: after the store went away and came back, is every record of the topic named by a
finished batch? The S3 tap, which every request passes, resets each connection for `outage_seconds`, those open at that
moment included; this happens `stops` times. The first outage waits for `after_puts` object PUTs, so there is a commit
before it; each later one waits until a PUT succeeded again, and `up_seconds` more. The shipped plans take the store away
five times for 20 s, with 1,000 records an object and 1,500 records/s arriving. A client sees a reset connection, not a
refused one or a silent one: those two are not covered.

**What counts as archived.** For VTOP, a record in an object that a manifest in the bucket names; for the other tools,
which write no manifest, a record in an object at its final key. A missing record that does lie in the bucket, in an
object nothing names, is missing all the same, and the row's `note` counts those apart.

**No result is not a pass.** A VTOP row with a record missing, altered, torn or sent by nobody is a result whatever the
outages did. Otherwise a row is `refused` with `NO RESULT: fault not reached` when no connection of the tool was reset
(its note counts what is missing), and with `NO RESULT: not caught up` when the group's lag did not reach 0 or the bucket did not go quiet within 15
minutes. A VTOP
row that lost nothing needs more: at least one outage in which a range was handed back to the source after a higher one
of the same partition, by VTOP's own log. The loss of #1175 needs that order, and one long outage at default batching
often does not produce it. `logs/<key>/outage.json` holds the counts per outage.
`run.py` still exits 0 on such a run, so a job asks `assert_no_loss`, which exits non-zero.

**The control** of this cell and the next. `lossy-control` ([`lossy_control.py`](../compare_common/lossy_control.py)) is no product: a small
consumer that commits its offset before it uploads, tries each upload once, and keeps its position in a topic that is
made again. `hosted-controls` runs it three times through each cell: with the fault, where it has to lose records;
without one (outages of 0 s, a topic that is left as it is), which has to end as `fault not reached`; and with one second
to catch up in, which has to end as `not caught up`. A run that holds a control's rows is never charted.

**The settings of the other tools** are the documented safe ones. Vector: sink acknowledgements, `when_full: block` and
its default request retries. Kafka Connect: exactly-once, with the retry policy in the table above; its default policy
(`THROW`) ends the task at the first error, and a stopped task needs an operator.

**Kafka Connect runs this cell in the plan `full` only.** With exactly-once the connector keeps a lock object per
partition in the bucket. An error while it reads or writes one that outlives the connector's HTTP retries is fatal to the
task under the `RETRY` policy too. Those retries were at their defaults (`connect.s3.http.max.retries` 5,
`connect.s3.http.retry.interval` 50 ms) and were over in under a second of a 20 s outage; longer ones were not tried. In
[a hosted run](https://github.com/allamiro/vtop-engine/actions/runs/51829420926) all three tasks had ended by the
second, second and fourth outage of three rows. The worker ran on, nothing starts a failed task again, and each row
waited 45 minutes, the limit then, and was `NO RESULT: not caught up`. That is no loss: what the connector archives once
an operator has restarted its tasks is not measured here.

**What the other sources have instead.** This cell is Kafka's only. Kafka hands ranges back as several rewinds of one
partition; the file source, its whole-file mode and the syslog spool source go back to the one committed byte, so the
order of the rewinds cannot skip a range there. The crash and rotation cells of files and of the syslog spool are in
[`spool_compare`](../spool_compare/), whole files are in [`link_compare`](../link_compare/). Neither has a cell that takes
the store away: a store outage under those three sources is not measured by this suite.

## The topic is made again

`recreated-topic` deletes the topic once the group has committed all of it and makes it again under its name, while the
tool runs. The new topic numbers its records from 0. A tool that keeps its old position reads on from there as soon as
the new log is longer, and the records below it are skipped with no error from the broker. The two variants (`new_log`):

- `longer`, 1 KiB records: 150 records, then a new topic of about 40,000. The tool's container is frozen (`docker pause`)
  while the topic is made and until each partition is longer than the old one was, some seconds, as for a client that is
  cut off or slow at that moment. It must be shorter than the tool's group session (10 s for Vector, 45 s for Connect, by
  default), or the tool would join again without its old position; `still_seconds` in `recreated.json` says how long it was. Without that the row is a matter of luck: in
  [a hosted run](https://github.com/allamiro/vtop-engine/actions/runs/51885854741) five of six VTOP and Vector rows asked
  the new log while it was still short and were reset to the start, which says nothing about this fault; in the sixth Vector
  kept its position and lost the 150 records below it;
- `shorter`, 512 B records: 60,000 records, then fewer than 30,000. The broker answers "out of range", and the tool's
  reset policy (`earliest` for all) decides.

The record size only keeps the two rows apart. The records of the two topics carry different run tags. **The row counts
the new topic's records**; its `note` says how many of the missing ones lie below the old end, which is the shape of this
fault, and how many records of the old topic are missing. `logs/<key>/recreated.json` holds the facts.

`NO RESULT: fault not reached` here means: the group had not committed the whole old topic, the broker's topic id did not
change, a log was not as long as the variant says (for `longer`, when the tool went on), or the tool was frozen for as
long as its group session lasts. `NO RESULT: not caught up` is as in `store-outage`; the lag counts only commits made
after the deletion and inside the new log, because an offset of the old topic says nothing about the new one.
`assert_no_loss` is as there too, and a VTOP row in which records of the OLD topic are missing fails it as well. When records are missing, the cell waits until 330 s
after the deletion, lets the tool come to rest again and looks once more: Kafka clients ask for a topic's metadata at
least every 5 minutes by default, and a tool that goes back for the records then has lost none.

**A tool may read the new topic and commit nothing.** In `shorter`, Vector and Connect were reset to the start and read
the new log to its end ([hosted run](https://github.com/allamiro/vtop-engine/actions/runs/51885854741)), but neither
committed an offset below its last one. Vector went on writing objects. Connect wrote none: its tasks ran, and its log
repeats `Ignoring invalid task provided offset`, with the old topic's end as the task's offset and the new one's as the
consumer's. A cell that waits for the group then never ends. So from 330 s after the deletion a partition without a commit
inside the new log no longer counts as lag, and once the bucket is quiet the row is counted in the store alone, and its
`note` says so. Records that are not there are `gaps`, as in any row, and `assert_no_loss` calls them `NOT ARCHIVED`: the
tool never claimed them, the topic still holds them, and what a restart does is not measured. Only a tool whose task had
ended has no result.

**VTOP up to v0.12.12 is expected to lose records in `longer`**: its Kafka source keeps the old position. The fix
([#1187](https://github.com/allamiro/vtop-engine/pull/1187) on `main`,
[#1189](https://github.com/allamiro/vtop-engine/pull/1189) on the release line) is in v0.12.13. For an engine
without it `hosted-recreated-topic` is red, and that is the result, not a fault of the cell. The fixed engine reads the
new topic again from its beginning, so its rows can hold duplicates.

**The settings of the other tools** are those of `store-outage`. None of the three has a setting for a topic that is made
again; each runs with `earliest`.

**What the other sources have instead.** Kafka's only, too. The nearest thing for files and for the syslog spool is a
file that is rotated away and a new one under its name, which the rotation cells of
[`spool_compare`](../spool_compare/) measure. VTOP's file source, its whole-file mode and its syslog spool source know a
file by its inode and by the first and the last bytes they read of it, not by its name alone, so a new file does not
inherit an old position. Whole files are
in [`link_compare`](../link_compare/), which has no cell that replaces a file under its name.

## Kafka Connect is killed before its first data object

The Connect sink's first object PUTs are lock files under `.indexes/`, and K1 and K2 fire on those. In `archive-store-kills-v0111`
and `archive-time-kills-fault-v0111` all 27 of its kills, K3 included, came before it had begun to upload any record, and in the
hosted run of the same cells all 18 K1 and K2 kills did. Its zeros under `crash-K1`, `crash-K2` and `crash-K3` therefore say
nothing about a kill during a data upload. `records_archived_before` in `kills.csv` shows this for every kill. A trigger that waits
for the first data object is still to be made (#746).

## A loss with the disk buffer

In the v0.11.1 round Vector with a disk buffer lost 934 of 100,000 records in one of three K2 runs
(`archive-store-kills-v0111`), and that run's files cannot say why. No setting of ours explains it. An open report
upstream, [vector 26564](https://github.com/vectordotdev/vector/issues/26564), describes a fault of the same outline:
after a restart with a history in the buffer, records count as acknowledged before they are delivered, and a later
SIGKILL loses them. A comment there reproduces it on 0.61.0, the version used here, and no fix is released. K2 kills
right after the store's answer, and its second and third kill meet a buffer with a history. **That our loss is this fault
is a guess until a run shows it.**

`hosted-disk-buffer` is made to show it: ten K2 runs with `disk-buffer` and ten with `acks` as the control. Every kill run
with `disk-buffer`, in any plan, logs what the buffer does (`VECTOR_LOG=info,vector_buffers=debug`; the default is
`info`) and copies the buffer's directory after each kill, before the restart, so the tool is down a little longer than it
was in that round. `python3 -m archive_compare.evidence <run dir>` prints, per kill, how many events the buffer's
ledger takes for delivered and how many lines the store holds. A ledger ahead of the store is the fault described
upstream; [`evidence.py`](evidence.py) says what the files are and what they cannot show.

This is Vector's buffer alone. VTOP has none: its sources keep the position, and `strong` is in the same K2 cell. The disk
buffer of [`spool_compare`](../spool_compare/) runs keeps no such evidence.

## Run it

Needs Docker with Compose v2 and Python 3.9+. Plans are in [`plans.json`](plans.json); every flag is checked before any
Docker work. **Durations are plan settings**: a plan lists each cell's size, repetitions and (for `live`)
`warmup_seconds` and `measure_seconds`, and `minutes_per_run` is the estimate the projection adds up.

| plan | what | projected | where |
|---|---|---|---|
| `smoke` | every tool, 2,000 records read back, then one K2 kill at 20,000 | about 0.4 hours | any host; CI's nightly |
| `hosted-store-kills` | smoke, then K1 and K2 (100,000 x 1 KiB, 3 kills x 3 runs per kind) | about 3.4 hours | a hosted runner (correctness only) |
| `hosted-time-kills-fault` | smoke, then K3 and `verify-fault` | about 3 hours | a hosted runner (correctness only) |
| `hosted` | the two above as one plan | about 6.2 hours | one machine; over a hosted job's limit |
| `hosted-verify-readback` | smoke, then one `verify-fault` run (100,000 x 1 KiB, one in five) with VTOP in `verify-readback`; the job fails unless `assert_readback` passes | about 0.5 hours | a hosted runner (correctness only) |
| `hosted-live` | smoke, then `live-check` at 1,000 records/s of 1 KiB and at 200,000 records/s of 100 B; the job fails unless `assert_live` finds the first `ok` and the second refused | about 0.6 hours | a hosted runner (correctness only) |
| `verify-readback` | `hosted-verify-readback` with three `verify-fault` runs | about 1.1 hours | the dedicated Linux host |
| `full` | every cell at the sizes #746 names, Vector in both profiles, VTOP in `strong` and `verify-off` for `drain` and `live` | about 19.3 hours | the dedicated Linux host, in resumable pieces |
| `hosted-store-outage` | smoke, then `store-outage` three times each for VTOP and Vector (30,000 x 1 KiB before the tool starts); the job fails unless `assert_no_loss` passes | about 1.1 hours | a hosted runner (correctness only) |
| `hosted-disk-buffer` | smoke, then K2 ten times with Vector's `disk-buffer` and ten times with `acks`, 22 rows | about 1.5 hours | a hosted runner (correctness only) |
| `hosted-live-age` | smoke, then `live-check` with VTOP `strong` and `age5`, at 1,000 records/s; the job fails unless `assert_age` passes | about 0.3 hours | a hosted runner (correctness only) |
| `hosted-recreated-topic` | smoke, then `recreated-topic` three times per tool and variant; the job fails unless `assert_no_loss` passes, which it does not for VTOP up to v0.12.12 | about 1.9 hours | a hosted runner (correctness only) |
| `hosted-controls` | the lossy control: smoke, then the three rows per cell described above; `assert_no_loss` judges each by what it must come to | about 0.5 hours | a hosted runner (correctness only) |
| `jan-kafka-correct` | the January 2027 round: `full`'s K1, K2 and K3 for the three tools, and `verify-fault` for VTOP's `verify-readback` only (the other profiles issue no object GET, so the cell refuses them); 44 rows | about 7.3 hours | the dedicated Linux host |
| `jan-store-outage` | the January 2027 round: `hosted-store-outage` with 300,000 records before the tool starts; 8 rows | about 1.2 hours | the dedicated Linux host |
| `jan-recreated-topic` | the January 2027 round: `hosted-recreated-topic` as it is; 21 rows | about 2.3 hours | the dedicated Linux host |
| `jan-live-age` | the January 2027 round: December's live cell at December's rate for VTOP `strong`, VTOP `age5` and Vector `acks`; 12 rows | about 2.6 hours | the dedicated Linux host |
| `dec-drain`, `dec-live` | the December 2026 runs `archive-v0127-drain` and `archive-v0127-live`, as they were run; a test compares each with the plan its run recorded | about 3.2 and 3 hours | the dedicated Linux host |

A plan may state its `expected_rows` and `projected_hours`, as the `jan-*` plans do; the runner refuses one whose cells
no longer add up to them. The January plan's hours hold the 60 seconds it sleeps between runs (its `cooldown_seconds`;
`--cooldown-seconds` overrides it). The January round has no Kafka drain plan: that is December's, on v0.12.7. What it
runs for files and a syslog spool is in [`spool_compare`](../spool_compare/README.md#the-january-round-by-source);
whole files are [`link_compare`](../link_compare/)'s.

The projections are estimates from per-run costs, not measurements. `python3 benchmarks/archive_compare/run.py --plan
full --dry-run` prints the cells and the sum; `--max-hours` refuses a plan over it.

```bash
# What a plan owes and how long it is projected to take.
python3 benchmarks/archive_compare/run.py --plan full --dry-run

# The smoke plan: every tool, tiny data, minutes (laptop or CI). Builds vtop-compare:<engine tree> from
# docker/Dockerfile and vtop-connect-lenses:12.1.2 (the connector zip, checked against its sha256) if absent.
python3 benchmarks/archive_compare/run.py --plan smoke --host-class laptop

# The full plan on the dedicated Linux host, in resumable pieces.
python3 benchmarks/archive_compare/run.py --plan full --budget-minutes 180 --cooldown-seconds 60
python3 benchmarks/archive_compare/run.py --resume archive-<stamp> --budget-minutes 180
# The January plan, and December's two as they were run.
python3 benchmarks/archive_compare/run.py --plan jan-kafka-correct
python3 benchmarks/archive_compare/run.py --plan dec-drain
python3 benchmarks/archive_compare/run.py --plan dec-live
# (a resume reads the plan, the --tools selection and the host class the run recorded; repeating one that
# disagrees is refused, and so is a --plans file whose plan of that name is another one)

# What a run directory still lacks: exit 0 when complete, 2 with the missing keys listed.
python3 benchmarks/archive_compare/run.py --check benchmarks/archive_compare/results/archive-<stamp>

# Whether a verify-readback run reached VTOP's read-back check: exit 0 when every VTOP verify-readback fault row read
# a corrupted object back, failed its batch on the read-back check, wrote the replay under a fresh attempt key and
# committed none of the corrupt reads, judged key by key from the row's own logs; the tap's GETs per tool either way.
(cd benchmarks && python3 -m archive_compare.assert_readback archive_compare/results/archive-<stamp>)

# Whether a hosted-live run accepted the possible rate and refused the impossible one.
(cd benchmarks && python3 -m compare_common.assert_live archive_compare/results/archive-<stamp>)

# Whether VTOP's `age5` profile applied (it wrote more objects than `strong`).
(cd benchmarks && python3 -m archive_compare.assert_age archive_compare/results/archive-<stamp>)

# Whether VTOP lost a record in a `store-outage` or `recreated-topic` row, and whether every such row came to a result: exit 0 when all did
# and VTOP lost none, 1 for a loss of VTOP or a control that is not what it must be, 3 for NO RESULT. A loss of another
# tool is printed as measured.
(cd benchmarks && python3 -m archive_compare.assert_no_loss archive_compare/results/archive-<stamp>)

# The checker alone, on a mirror of a bucket.
python3 benchmarks/archive_compare/check_bucket.py --objects <dir> --tag <run tag> --expected <N>

# Charts and docs/benchmarks/archive-comparison.md, with the pinned plotting stack.
python3 -m pip install --require-hashes -r benchmarks/kafka_compare/requirements-report.txt
python3 benchmarks/archive_compare/report.py benchmarks/archive_compare/results/archive-<stamp>
python3 benchmarks/compare_common/regenerate.py      # every committed run, as CI's drift check does
```

On a host whose Docker address pools are used up by other projects' networks ("all predefined address pools have been
fully subnetted"), set `VTOP_LAB_SUBNET` (for example `10.207.146.0/24`, one not in use) and each run's lab network
takes that subnet. `VTOP_SOURCE_CPUS` and `VTOP_SOURCE_MEMORY` set the source's limits (default 2 CPUs, 3g; recorded in
`environment.json`), for a laptop that cannot spare them.

The store's Compose service is not named `minio`: tools dial the alias `minio`, and in tap cells the S3 tap takes
that alias while the store keeps `minio-real`. A service name is a DNS name too, so a service called `minio` would
answer beside the tap and let a request skip it.

The harness's own listings (it polls the bucket to know when a tool is quiet) are requests to the store whose
counters give each tool's request cost. They are measured once at an idle moment and taken out of the counts, at the
price of one listing per poll; that price is an upper bound for the early polls, so a tool's LIST count can be
understated but does not grow with the length of the run.

The correctness plans also run on a GitHub-hosted runner:
[`archive-compare.yml`](../../.github/workflows/archive-compare.yml) (`workflow_dispatch` with `plan` = `smoke`,
`hosted-store-kills`, `hosted-time-kills-fault`, `hosted-live`, `hosted-verify-readback`, `hosted-store-outage`,
`hosted-recreated-topic`, `hosted-controls`, `hosted-live-age` or `hosted-disk-buffer`; `smoke` nightly, never on a pull
request). The run directory is
uploaded as an artifact; a data PR commits it under `results/` by hand.

## Exit codes

| code | what it means | what to do |
|---|---|---|
| 0 | every row the plan owes is there, and every `live` row was offered its rate | read the rows: a `failed` or `refused` row for any other reason is a result, and still 0 |
| 2 | nothing was run (the reason is on stderr), or rows are missing or break the schema (`--check` lists them) | a run its `--budget-minutes` stopped ends like this: `--resume` it |
| 3 | complete, but in at least one `live` row the generator fell short of the rate beside the tool | `--resume` it: those rows, and only those, are taken out (`events` in `environment.json` keeps each with its reason) and run again |
| 4 | complete, but at least one `live` row asks for more than 0.8 of what this host's generator writes flat out | a resume does not help, since it runs the same plan on the same host: start a new run with a lower `rate` in a plans file of your own (`--plans`), or on a faster host |

`--check` gives the same codes. `live-check` rows, which are refused on purpose, never cause 3 or 4. A queue that goes
on to its next stage only after a 0 stops at a live round that measured nothing.

## Adding a tool or a profile

[`tools.json`](tools.json) is the one list. A new profile of an existing tool is an entry under its `profiles`, its
configuration file, and (if the compose service needs a file it does not mount yet) a volume line; `kind.PROFILES`
reads the list, so `run.py`, the plan check and the report pick it up. A new tool is also a Compose service of the
same name, a product in [`products.toml`](../compare_common/products.toml) with its licence evidence, and a slot in
the `archive` family's order (a colour). The Aiven S3 sink 3.4.4, if the maintainer wants it as a second Connect
entry (#746 comment, "optional second Connect profile in `smoke` and the crash cells"), is exactly that, with two
deviations to state: it flushes by `offset.flush.interval.ms` and `file.max.records` (no byte threshold), and its
`format.output.type=jsonl` wraps the value under `format.output.fields`. It is **not** shipped here: the open
question is the maintainer's.

## Adding a cell

A fault cell is one method and these entries:

1. [`kind.py`](kind.py): the name and class in `CELLS`, the columns an `ok` row must carry in `REQUIRED`, a line in the
   docstring. A new CSV column also goes in `ADDED_COLUMNS`, so that the tables of earlier runs, which lack it, are
   still read. What a reader needs to check a row goes in a file under `logs/`.
2. [`run.py`](run.py): a driver method beside `_offer_live` and `_kill_and_restart`, called where `_cell` runs the
   started tool, and the cell in `uses_tap` if the tool must reach the store through the S3 tap (`compare_common/tap.py`'s
   `TAP_CELLS` must allow it). A cell scored for loss is also in `kind.LOSS_CELLS`, which gives it the NO RESULT rule.
3. [`plans.json`](plans.json): a hosted plan that proves it, and the dedicated host's.
4. [`report.py`](report.py): the cell in a chart's cells, or a chart of its own; [`fixture.py`](fixture.py): its columns.
5. The workflow's list of plans, and a step that fails the job when the rows do not show the fault was reached
   (`assert_readback`, `assert_live`, `assert_no_loss`, `assert_age`): `run.py` itself exits 0 on any complete run.

## Output

`results/<run-id>/archive.csv` (one row per system, profile, cell, record size and repetition; the columns are
`compare_common.schema`'s plus [`kind.py`](kind.py)'s), `kills.csv`, `environment.json` (host, Docker VM, limits, image
digests, every configuration verbatim with its sha256 and the Connect worker's, the JVM flags, the telemetry
statement of each tool, the plan, the command that started the run and one more per resume (`commands`, with paths outside the repository shortened to the last part), the
deviations), and `logs/<key>/` (the tool's log, the tap trace in tap cells, the
offset commits, the producer's log, the bucket snapshot the checker read, what is kept of it
([below](#what-is-kept-of-the-bucket)), `missing.json` with the id of every lost record, `outage.json` or `recreated.json` in the cells that are scored for loss, `buffer.json` and `buffer/` in kill runs
with a disk buffer). The hosted workflow uploads separate snapshots only after a failed job.

`archive.csv` also has `kills_planned` (the kills the cell asked for; a row with fewer is not scored), `memory_kills` (how
often the kernel killed the tool for memory), `unnamed_only`, `altered_lines`, `vtop_release` and `evidence_sha256`.
`unnamed_only` is for VTOP: the
records whose only copies lie in objects that no manifest names. VTOP does not hold those for archived, so more
than 0 is a loss even where `gaps` is 0. Outside `store-outage` and `recreated-topic`, `gaps` and `duplicates` take every
object, as for the other tools and as in every table before. `kills.csv` has, per kill, the
`source` (`kafka`), the `record_size`, and how many of the run's records were by then archived
(`records_archived_before`) and committed (`records_committed_before`). 0 is an answer: the tool was killed before it
had finished anything. Blank means that it was not measured.

Every row's `note` ends with the state of the tool's container: running or its exit code, and how often the kernel killed
it for memory. A failed or refused row has it too, when the container was made.

### What is kept of the bucket

The bucket goes when the run is over, and its snapshot when the host does. So every row of the archive, spool and
link kinds writes `logs/<key>/stored.jsonl.gz` first: every object's key, size and SHA-256, whether a manifest names
it, and the sequence numbers in it in the order they are stored. `evidence_sha256` in the row is that file's SHA-256. A
row whose file is missing, altered or gives other counts is `failed`, not `ok`, and `run.py --check` counts every row
again. By hand, from `benchmarks/`:

```bash
python3 -c 'import sys; from compare_common.row_evidence import recount; print(recount(sys.argv[1]))' \
  archive_compare/results/<run-id>/logs/<key>/stored.jsonl.gz
```

The ids say which records are there, not whether their bytes are right. So in the correctness cells each stored line is
also compared with the one that the generator or the producer wrote for its id: `altered` in an object's entry is the
number of lines that differ, `altered_lines` in the row is their sum, and the `note` names the first one. More than 0
fails a smoke cell, and for VTOP `assert_no_loss`. This holds for VTOP on files, a syslog spool and
Kafka, and for Vector on Kafka. The other tools write a record their own way, and the timed cells have too many lines:
there `altered` is null and the column is blank. Whole files are compared by their SHA-256.

`missing-repeated.json.gz` beside it lists the ids that no object holds and those stored more than once, as ranges, at
most 100,000 of each. A list that was cut says so in the file and in the row's note. The format is in
[`row_evidence.py`](../compare_common/row_evidence.py).

## Deviations (rule 15), recorded in every run's `environment.json`

- VTOP and Vector store the Kafka value as it came, newline-framed; Connect (Lenses) parses it with its JSON converter
  and writes it again. The checker reads the id token in either form; MiB/s is of source bytes.
- Each tool's documented threshold nearest to "about 32 MiB or 60 s", and each counts different bytes. VTOP's
  `batching.max_bytes` counts the uncompressed payload. Vector's `batch.max_bytes` counts
  ["the uncompressed size of the batched events"](https://github.com/vectordotdev/vector/blob/v0.61.0/src/sinks/util/batch.rs#L100-L106),
  which is [their size in memory](https://github.com/vectordotdev/vector/blob/v0.61.0/lib/vector-common/src/byte_size_of.rs#L11-L21):
  about 950 bytes an event more than its payload here. Connect's `flush.size` counts the staged file, which is
  compressed. So object counts, object sizes and PUTs per GiB are not on an equal footing; the measured object sizes are
  reported. The runs up to v0.12.7 recorded that Vector counts payload, which was wrong. VTOP's `verify-readback` profile uses 4 MiB instead, so a 100,000-record fault run has
  about 25 objects for the tap's rule to select from; it is a correctness profile, and its configuration's header
  (recorded verbatim with the run) says so.
- Connect's `.indexes/` entries are permanent bookkeeping and are counted as orphans, as the issue specifies; its
  orphan count has a floor.
- Connect's offsets are committed by the worker at `offset.flush.interval.ms` (60 s), Vector's source every 5 s,
  VTOP's after VERIFIED: the time to source-committed carries that, and is a result.
- The producer is `kafka-console-producer.sh` (acks=all, linger.ms=5) fed by the seeded generator, one process, so a
  record's offset is its partition's count; its produce time is the generator's write time.
- Time to store-visible, time to source-committed and the produce time share the Docker VM's clock; the window start
  and the kill times are the harness host's clock, the same clock on a Linux host.
- The `-small` profiles write an object per 1,000 records, which is not a setting for production: many batches are then in
  flight when the store goes away. They are used in `store-outage` and `recreated-topic` only.
- VTOP's `age5` closes an object 5 s after its first record, not 60 s. It is used in `jan-live-age` and its hosted proof.
- Connect runs standalone (one worker, no internal topics).

## The settings, and what the defaults are

Every tool runs away from its defaults, toward one target: about 32 MiB or 60 s an object, from the start of the topic.
None of these changes gives VTOP or Connect a protection against loss that its defaults lack: VTOP commits only after a
strong verification, and the connector is exactly-once, by default. Vector's defaults read a new group from the end of the
topic and do not wait for the sink, so its three marked settings are what makes it a safe archiver here.

| tool | setting | ours | documented default | why |
|---|---|---|---|---|
| VTOP | [`batching.max_records`](../../docs/configure/reference.md) | 100,000,000 | 10,000 | the size closes an object, not the count |
| VTOP | `batching.max_bytes` | 32 MiB | 100 MiB | the common target |
| VTOP | `batching.max_batch_age_seconds` | 60 | 60 | the common target |
| VTOP | `compression` | gzip, level 6 | gzip, level 6 | one codec for all |
| VTOP | `upload.require_strong_verification`, `enable_auto_commit` | true, false | true, false | stated, not changed |
| Vector | [`batch.max_bytes`](https://vector.dev/docs/reference/configuration/sinks/aws_s3/) | 33,554,432 | 10,000,000 | the common target, in Vector's own count |
| Vector | `batch.timeout_secs` | 60 | 300 | the common target |
| Vector | `buffer.max_events` (`acks`) | 10,000 | 500 | room for the batches in flight |
| Vector | `buffer.type` (`disk-buffer`) | disk, 1 GiB | memory | the documented durable buffer |
| Vector | `buffer.when_full` | block | block | **safety**, stated: nothing is dropped |
| Vector | [`acknowledgements.enabled`](https://vector.dev/docs/reference/configuration/sinks/aws_s3/) | true | off | **safety**: the offset waits for the sink |
| Vector | [`auto_offset_reset`](https://vector.dev/docs/reference/configuration/sources/kafka/) | earliest | largest | **safety**: the backlog is read at all |
| Connect | [`tasks.max`](https://kafka.apache.org/documentation/#connectconfigs) | 3 | 1 | one task a partition |
| Connect | [`flush.size`](https://docs.lenses.io/latest/connectors/kafka-connectors/sinks/aws-s3) | 33,554,432 | 500,000,000 | the common target, on the staged file |
| Connect | `flush.interval` | 60 s | 3,600 s | the common target |
| Connect | `flush.count` | 100,000,000 | 50,000 | the size closes an object, not the count |
| Connect | `connect.s3.compression.codec` | GZIP | UNCOMPRESSED | one codec for all |
| Connect | `connect.s3.exactly.once.enable` | true | true | stated, not changed |

These are the main profiles. The others change one thing more, and their files say it: VTOP's `verify-off`,
`verify-readback` (4 MiB) and `age5` (5 s); the three `-small` profiles (1,000 records an object), where Connect also has
`connect.s3.error.policy=RETRY` in place of the default `THROW`, which stops the task at the first failed flush.
`THROW` loses nothing, but the task would not come back when the store does. `RETRY` does not cover every error either
([the store goes away](#the-store-goes-away)).

The defaults were checked on 2026-12-24 against the source of the pinned versions: VTOP at this commit; Vector 0.61.0
([batch](https://github.com/vectordotdev/vector/blob/v0.61.0/src/sinks/util/batch.rs#L58-L67),
[offset reset](https://github.com/vectordotdev/vector/blob/v0.61.0/src/sources/kafka.rs#L279-L281)); the connector 12.1.2
([flush](https://github.com/lensesio/stream-reactor/blob/12.1.2/kafka-connect-cloud-common/src/main/scala/io/lenses/streamreactor/connect/cloud/common/sink/config/FlushSettings.scala));
Kafka 4.3.2 (`tasks.max`). The buffer's 500 events, `UNCOMPRESSED` and `THROW` are from the documentation pages, which
name no version.

## Known limits

- **The nightly smoke's job result.** `run.py` exits 0 when the run directory is schema-valid and complete, and a
  `failed` or `refused` row is complete. A tool that loses records or whose configuration is rejected in the smoke is
  therefore a recorded row (every later cell of that tool is `refused` behind it), not a red job: whoever reads the
  nightly artifact (`archive.csv`, or `--check`'s "problem" lines) sees it, the job itself does not turn red.
- **A kill run that took fewer kills than planned** keeps its observed counts and a `note`; the report does not yet
  leave it out of the crash totals (the shared schema has no hook for that yet).
- **The S3 tap's K2 gate** holds the requests of the other connections while a kill is pending; the response of a
  request already in flight on another connection is not held (the shared tap, not this harness).

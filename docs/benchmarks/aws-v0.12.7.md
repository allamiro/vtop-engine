# AWS results, v0.12.7

The v0.12.7 release was tested on AWS on 2026-12-23, from 02:49 to 18:05 UTC. The round ran two of the cross-product
comparisons:

- files and a syslog spool to object storage (#748): the crash and rotation cells again, which replace the
  [v0.11.1](aws-v0.11.1.md) runs, and the drains, for the first time;
- a Kafka topic to object storage (#746): the drains and the latency cell, for the first time, and a corrupted
  read-back in the profile that reads every object back.

**VTOP lost no record in any run that finished.** It archived nothing twice either, except after a corrupted read-back.
On plain files it drained the backlog fastest of the tools that finished, with a peak memory of 439 MB against 54 MB for
Fluent Bit.

**VTOP is behind Vector on a Kafka topic.** Vector with acknowledgements drained it about 3 % faster at 1 KiB and 9 %
faster at 100 B, and showed a new record in the store after 3.0 s against VTOP's 15.3 s (medians). VTOP also sent the
most PUT requests per GiB at 1 KiB: 77.6, against 61.9 for Vector and 44.0 for Kafka Connect.

**VTOP did not finish the syslog spool drain.** It was killed for memory in all three runs, at the limit of 2 GiB that
every tool has. This is a fault in VTOP ([below](#748-files-and-a-syslog-spool-drain)).

Every figure here is from one host. The figures are indicative, not a production benchmark and not a capacity promise.

## Method

**Host.** One on-demand c6i.4xlarge (16 vCPU, 32 GiB) in `us-east-1`, kernel `7.0.0-1021-aws`, Docker Engine 29.10.2,
an EBS data volume. All runs of the round ran on it, one at a time.

**Versions.**

| what | value |
|---|---|
| VTOP and the harness | `v0.12.7`, a pristine checkout of the tag, commit `3f355e0a40abd16461dad36a0598b81189c9ee97` |
| Vector, Kafka Connect S3 (Lenses), Fluent Bit | 0.61.0, 12.1.2, 5.2.0 (image digests in each run's CSV) |
| Apache Kafka | 4.3.2 |
| object store | the lab MinIO, on the same host, not Amazon S3 |

**Limits.** Every tool container has 2 CPUs and 2 GiB of memory, and no swap.

**Runs.** The source is the one VTOP read in the run. A result for one source says nothing about another.

| run | plan | cells | VTOP's source | page |
|---|---|---|---|---|
| `spool-v0127-rotation` | `hosted-rotation` | a kill after a rotation, and rotation while the tool is stopped | plain files only | [Spool, rotation](spool-comparison-rotation.md) |
| `spool-v0127-crash` | `hosted-crash` | crash-K1, K2 and K3 | plain files only | [Spool, crash](spool-comparison-crash.md) |
| `spool-v0127-drain` | `dec-drain` | drain | plain files, and a syslog spool | [Spool, drain](spool-comparison-drain.md) |
| `archive-v0127-readback` | `verify-readback` | a corrupted read-back | Kafka | [Archive, read-back fault](archive-comparison-readback.md) |
| `archive-v0127-drain` | `dec-drain` | drain, 1 KiB and 100 B records | Kafka | [Archive, drain](archive-comparison-drain.md) |
| `archive-v0127-live` | `dec-live` | latency at a steady rate | Kafka | [Archive, live](archive-comparison-live.md) |

Every cell has three repetitions, except `smoke`, which is a check and not a result.

**Departures from the committed plans:**

- The `dec-*` plans are cells of the committed `full` plan, so that each part of the round is a complete run of its own.
  Each run's `environment.json` holds the plan it ran.
- `hosted-rotation` and `hosted-crash` are the reduced plans for a hosted runner, run here with
  `--host-class dedicated`, as in the v0.11.1 round.
- The spool comparison's `live` cell was not run.

## Results

### #748 files and a syslog spool: crash and rotation

[Rotation](spool-comparison-rotation.md) (run `spool-v0127-rotation`) and [crash](spool-comparison-crash.md) (run
`spool-v0127-crash`). They take the place of the two v0.11.1 runs on these pages and on the
[summary](comparison-summary.md). The v0.11.1 data stays in the repository.

**VTOP read plain files in every one of these cells.** Its syslog spool source was not tested for crashes or rotation in
this round.

**VTOP:** 0 lines lost, 0 archived twice, 0 torn and 0 orphan objects in all 21 runs, with 45 kills.

- **Rotated while stopped.** v0.11.1 archived 2,031 lines a second time in every run of this cell, with both rotation
  styles. v0.12.7 archived none twice: since v0.12.0 the file source recognises a file that was rotated while the engine
  was down (#977, #980, #984).
- **crash-K2.** On v0.11.1 the cell did not measure VTOP, because most kills never fired. All nine fired here.

- **crash-K4, copytruncate: the 0 archived twice shows less than it seems to (added 2026-12-25).** Every kill came before
  v0.12.7 had archived a line: it waited for the batch age of 60 s, and no life before the last kill was that long. Later commits
  archive a waiting backlog at once (#1162, not in any v0.12 release up to v0.12.12). On a hosted runner such an engine
  archived 16,094 of the 130,000 lines twice in each run of two rounds of three, and lost none
  ([run](https://github.com/allamiro/vtop-engine/actions/runs/51507078900),
  [run](https://github.com/allamiro/vtop-engine/actions/runs/51538017392)). The copy is made just before the kill, and the
  next start recognises it. When it holds nothing new, no ledger row is written for it, and a later restart reads it again
  from its start. v0.12.7 has the same limit ([ARCHITECTURE](../ARCHITECTURE.md), section 7.2).

**The other tools,** the sum of three runs per cell, with nine kills in each crash cell.

> **Correction, 2026-12-25.** Some results in this table come from settings of ours, not from the tools:
>
> - **Vector `acks`, both copytruncate rows.** We set its file source to `fingerprint.strategy: device_and_inode`. With
>   its default, `checksum`, it lost no line and archived none twice in three runs of each cell on a hosted runner
>   ([run](https://github.com/allamiro/vtop-engine/actions/runs/51507078900)). With our setting it lost the same number
>   of lines there as here ([run](https://github.com/allamiro/vtop-engine/actions/runs/51538017392)).
> - **Vector `disk-buffer`** had the same setting. Its 6,093 lines in the last row come from it, and part of its 38,451 in
>   crash-K4 with copytruncate (24,214 with the default).
> - **Fluent Bit, crash-K1 to K3,** very likely. With `storage.checksum` at its default, `off`, and a retry limit that no
>   run reaches, it lost no line in nine runs on a hosted runner. It archived more lines twice in crash-K1 and K2, none in K3
>   ([run](https://github.com/allamiro/vtop-engine/actions/runs/51507082475)).
>
> The details are on the [rotation](spool-comparison-rotation.md) and [crash](spool-comparison-crash.md) pages. The
> table keeps what was measured.

| cell | lines per run | Vector `acks` | Vector `disk-buffer` | Fluent Bit |
|---|---|---|---|---|
| crash-K1 | 1,600,000 | 0 lost, 411,752 twice | 0 lost, 1,583,314 twice | 8,965 lost, 153,546 twice |
| crash-K2 | 1,600,000 | 0 lost, 636,344 twice | 0 lost, 1,682,302 twice | 19,234 lost, 204,565 twice |
| crash-K3 | 1,600,000 | 0 lost, 0 twice | 0 lost, 1,316 twice | 13,366 lost, 40,261 twice |
| crash-K4, rename | 130,000 | 0 lost, 0 twice | 25,648 lost, 2,803 twice | 0 lost, 0 twice |
| crash-K4, copytruncate | 130,000 | 30,000 lost, 30,000 twice | 38,451 lost, 25,526 twice | 0 lost, 58,056 twice |
| rotated while stopped, rename | 99,999 | 0 lost, 0 twice | 0 lost, 0 twice | 0 lost, 0 twice |
| rotated while stopped, copytruncate | 99,999 | 6,093 lost, 6,093 twice | 6,093 lost, 6,093 twice | 0 lost, 6,093 twice |

No tool wrote a torn object.

**Time from a restart to the first new object,** from the S3 tap's trace, for the nine restarts of each cell. It counts
from when the call that started the container returned:

| tool | crash-K1 | crash-K2 |
|---|---|---|
| VTOP | 1.8 to 1.9 s (8 restarts) | 0.8 to 2.0 s (8) |
| Vector `acks` | 0.4 to 0.5 s (6) | 0.4 to 0.5 s (9) |
| Vector `disk-buffer` | 1.1 to 2.0 s (6) | 0.6 to 1.8 s (9) |
| Fluent Bit | 0.5 s (6) | 0.0 to 3.4 s (9) |

A restart that is not counted stored no new object before the next kill. There is no trace for K3 and K4. VTOP's log
shows it for those: the first object came 60.2 to 60.6 s after the last restart of each run. What was left then were
files smaller than the batch size of 32 MiB (16 MiB in K3, at most 2 MiB in K4). VTOP batches each file on its own, so
they waited for the batch age of 60 s that is set for the tools. The earlier restarts of those runs were killed before
that.

### #748 files and a syslog spool: drain

[Drain](spool-comparison-drain.md) (run `spool-v0127-drain`): a backlog of 21,474,836 lines, about 4 GiB, in files of
64 MiB. Medians of three runs:

| source | tool | lines/s | CPU-seconds per GiB | peak RSS |
|---|---|---|---|---|
| plain files | VTOP | 190,725 | 25.7 | 439 MB |
| | Vector `disk-buffer` | 118,641 | 60.8 | 1,201 MB |
| | Fluent Bit | 32,985 | 31.1 | 54 MB |
| | Vector `acks` | killed for memory, 3 of 3 | | |
| syslog spool | Vector `disk-buffer` | 118,144 | 61.5 | 1,197 MB |
| | Fluent Bit | 32,495 | 31.6 | 55 MB |
| | VTOP | killed for memory, 3 of 3 | | |
| | Vector `acks` | killed for memory, 3 of 3 | | |

Every run that finished lost no line and archived none twice.

**VTOP was killed for memory in all three syslog spool runs,** at 2 GiB without swap, before it had stored one object.
One read pass of v0.12.7's syslog spool source takes up to `batching.max_bytes` from every spool with new data and holds
it all until the pass ends. A backlog spread over enough files, here about 64 with up to 32 MiB read from each, does not
fit in 2 GiB and never drains. The lines stay in the spool. The file source had the same fault up to v0.12.5 and is
bounded since v0.12.6 (#1046), which is why it finished here. #1169 bounds the spool source in the same way. It was not
in a release when this page was written, and this run has not been repeated with it.

**Added 2026-12-27.** The drain was repeated on v0.12.16, which has #1169: VTOP finished all three runs. Its syslog
spool source was also run under kills and rotation ([AWS results, v0.12.16](aws-v0.12.16.md)).

**Vector with acknowledgements was killed for memory in all six of its drain runs,** at the same limit. This is a result
for that configuration at that limit: Vector 0.61.0 with the settings in
[`acks.yaml`](https://github.com/allamiro/vtop-engine/blob/main/benchmarks/spool_compare/tools/vector/acks.yaml). It
says nothing about Vector with more memory or other settings, which were not run.

The runs that were killed are in the tables as failed, with no figure. The scoreboard ranks only the tools that
finished.

### #746 Kafka topic to object storage: drain

[Drain](archive-comparison-drain.md) (run `archive-v0127-drain`): 1,000,000 records of 1 KiB and 2,000,000 of 100 B.
Medians of three runs:

| tool | 1 KiB, records/s | CPU-s per GiB | peak RSS | 100 B, records/s | CPU-s per GiB | peak RSS |
|---|---|---|---|---|---|---|
| VTOP `strong` | 10,220 | 71.0 | 459 MB | 24,483 | 57.4 | 236 MB |
| VTOP `verify-off` | 10,464 | 70.1 | 439 MB | 24,487 | 57.3 | 237 MB |
| Vector `acks` | 10,495 | 55.0 | 553 MB | 26,569 | 136.8 | 298 MB |
| Vector `disk-buffer` | 10,171 | 80.5 | 497 MB | 20,309 | 410.5 | 294 MB |
| Kafka Connect S3 | 7,702 | 117.0 | 1,180 MB | 15,461 | 313.0 | 1,165 MB |

- Vector with acknowledgements was faster than VTOP: by about 3 % at 1 KiB and 9 % at 100 B. It used less CPU at 1 KiB
  and more than twice as much at 100 B.
- VTOP's verification cost little: about 2 % of the rate at 1 KiB, within the spread of the runs, and nothing at 100 B.
- No tool lost a record or archived one twice. Connect leaves 6 objects per run that hold no records, by its design.

### #746 Kafka topic to object storage: latency at a steady rate

[Live](archive-comparison-live.md) (run `archive-v0127-live`): 3,851 records/s of 1 KiB, measured for 10 minutes, on
three partitions. That is half the drain rate of the slowest tool, Connect. Time from producing a record until its object
is visible in the store, medians of three runs:

| tool | p50 | p99 |
|---|---|---|
| Vector `acks` | 3.0 s | 5.2 s |
| VTOP `strong` | 15.3 s | 56.1 s |
| VTOP `verify-off` | 15.5 s | 56.6 s |
| Kafka Connect S3 | 32.8 s | 112.2 s |

**Vector showed a record five times sooner than VTOP.** The reason is how often each tool finishes an object, not
verification: VTOP with verification off was as slow.

- VTOP fills one object per partition. At this rate each took 25.3 s to reach 32 MiB (median, from its log), so a record
  waits about 13 s on average. Compression then took 2.1 to 2.3 s, and upload with verification less than 0.1 s.
- VTOP's p99 comes from the end of the test: the last object of each partition was only partly full and waited out the
  60 s batch age. Without those objects p99 is about 28 s in every run, worked out from VTOP's log.
- Vector's objects held about 17,000 records, roughly half of VTOP's 32 MiB of source, and each took records from all
  partitions. So one was finished about every 4.4 s, worked out from the object size in the drain.

A lower `batching.max_batch_age_seconds` shows records sooner and writes more objects. That was not measured.
Vector's `disk-buffer` profile was not part of this run.

### #746 Kafka topic to object storage: a corrupted read-back

[Read-back fault](archive-comparison-readback.md) (run `archive-v0127-readback`). A tap between VTOP and the store flips
one bit in the answer when an object is read back, for one object in five. It changes the answer only: the stored
object is intact, and the checker reads the store directly. It changed 89 answers: the first read-back of 54 objects,
and 35 later reads of those same objects. VTOP runs its `verify-readback` profile here, which checks
every object by reading it back. Its shipped profile uses the store's SHA-256 checksum and reads nothing back, so the
fault cannot reach it ([v0.11.1](aws-v0.11.1.md)).

**VTOP committed no batch past a corrupted read-back, and lost no record.**

- In three runs the tap corrupted the read-back of 28 data objects (15, 5 and 8) and 26 manifests (9, 9 and 8). All 54
  batches failed and were archived again.
- All 54 were caught by the S3 client, which compares what it reads with the checksum the store sends along. VTOP's own
  BLAKE3 comparison comes after that, so this run did not test it.
- **The price is duplicates: 104,351 of 300,000 records were archived twice** (51,735, 19,514 and 33,102). After each of
  the 28 failed data objects, and 7 of the 26 failed manifests, VTOP wrote the range again as a second object, because
  its check of the one already stored had failed. That gave 84,229 and 20,122 duplicates. The other 19 failed manifests
  gave none.

Vector and Kafka Connect read no object back, so there was nothing to corrupt. Their rows are marked as refused, not as
passed.

## Limits

- One host and one object store, MinIO, on the same host as the tools. A real S3 region has other request latencies.
- VTOP's crash and rotation cells ran on plain files only. The syslog spool source ran in the drain only, and failed it.
- The crash and rotation cells use the reduced plans. The full-size correctness runs were not made.
- The latency cell ran for a Kafka topic only, not for files or a spool.
- `seconds_to_first_object_after_restart` in the crash runs' data is measured the old way, as in v0.11.1. The pages
  say what that means. The restart times above do not use it.

## What this closes

| issue | result |
|---|---|
| [#748](https://github.com/allamiro/vtop-engine/issues/748) | Open: the crash, rotation and drain cells are measured on files. The syslog spool source has to run again on a release with a bounded read pass. Not run: `live` and the full-size crash and rotation cells |
| [#746](https://github.com/allamiro/vtop-engine/issues/746) | Open: the drains, `live` and the read-back fault are measured. The full-size correctness run is not |

## Reproducing

Each run's `environment.json` holds the plan, the configuration of every tool and the host. The ingest steps are in
the [benchmarks README](https://github.com/allamiro/vtop-engine/blob/main/benchmarks/README.md#ingesting-a-results-directory-the-v0110-aws-round).

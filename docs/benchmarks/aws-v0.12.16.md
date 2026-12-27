# AWS results, v0.12.16

The v0.12.16 release was tested on AWS on 2026-12-27. The committed runs ran from 03:19 to 06:55 UTC. The round was
short. It ran what the [v0.12.7 round](aws-v0.12.7.md) left open on VTOP's syslog spool source, and one fault on a Kafka
topic that no earlier round had:

- a syslog spool to object storage (#748): kills and rotation, and the drain that v0.12.7 did not finish;
- a Kafka topic to object storage (#746): the object store goes away five times while batches are being written.

**VTOP lost nothing in any run, and altered nothing where the content was compared.** That is 74,700,000 lines of a
syslog spool under 45 kills, twelve of the 21 runs with rotations, and 1,906,573 Kafka records over 15 store outages.
The 64,424,508 lines of the drain were counted, and their content was not compared.

**The syslog spool source archives one object twice after a rotation.** In each of the twelve runs with a rotation,
81,027 or 82,655 lines of the run's 1,950,000 or 1,500,000 were archived a second time. This is the documented behaviour
of that source, and nothing is lost by it ([below](#748-a-syslog-spool-kills-and-rotation)).

**VTOP was slow to catch up after the store outages.** It needed 349 to 609 s after the producer stopped to store what
had waited, and Vector about 60 s. The cause is not known
([below](#746-a-kafka-topic-the-store-goes-away), [#1370](https://github.com/allamiro/vtop-engine/issues/1370)).

**VTOP now finishes the syslog spool drain.** v0.12.7 was killed for memory in all three runs. v0.12.16 finished all
three with a sampled peak of 433 MB (the median; the highest was 435 MB), at the same limit of 2 GiB.

Every figure here is from one host. The figures are indicative, not a production benchmark and not a capacity promise.

## Method

**Host.** One on-demand c6i.4xlarge (16 vCPU, 32 GiB) in `us-east-1`, kernel `7.0.0-1021-aws`, Docker Engine 29.10.2,
an EBS data volume. All runs of the round ran on it, one at a time.

**Versions.**

| what | value |
|---|---|
| VTOP | `v0.12.16`, commit `63ff8bf007ea08eebb174e7db3fcd124ba0370eb`, built on the host from a pristine checkout of the tag |
| the harness | `benchmarks/` and `scripts/` of `main` at `9703066b1408aac2428e8e6e4fb026005bb9d8cb`, laid over the tag by the [AWS kit](https://github.com/allamiro/vtop-engine/blob/main/benchmarks/aws/README.md). Each run records the commit the kit made of this on the host (`773a4e68`), which is in no repository |
| Vector | 0.61.0 (image digest in the run's CSV) |
| Apache Kafka | 4.3.2 |
| object store | the lab MinIO, on the same host, not Amazon S3 |

**Limits.** Every tool container has 2 CPUs and 2 GiB of memory, and no swap.

**Runs.** The source is the one VTOP read in the run. A result for one source says nothing about another.

| run | plan | cells | tools | VTOP's source | page |
|---|---|---|---|---|---|
| `spool-v01216-spool-correct` | `jan-spool-correct` | crash-K1, K2, K3, a kill after a rotation, and rotation while the tool is stopped | VTOP | a syslog spool | [Spool source, kills and rotation](spool-comparison-spool-source.md) |
| `archive-v01216-store-outage` | `jan-store-outage` | store-outage | VTOP, Vector with acknowledgements | Kafka | [Archive, store outage](archive-comparison-store-outage.md) |
| `spool-v01216-drain-vtop` | `jan-drain-spool-vtop` | drain | VTOP | a syslog spool | [Spool source, drain](spool-comparison-drain-spool-source.md) |

Every cell has three repetitions, except `smoke`, which is a check and not a result.

**Counted twice.** After the round, every row was counted again from the stored objects by a script that shares no
code with the harness. All 34 rows of the three runs agree.

**What differs from the earlier rounds:**

- The two spool runs ran VTOP alone. They are not comparisons, and the [summary](comparison-summary.md) lists them
  without drawing them. The other tools' last figures for these cells are those of the [v0.12.7 round](aws-v0.12.7.md).
  They are from smaller plans there, so they are not set beside these.
- The store-outage run used the small-batch profiles (`strong-small`, `acks-small`: objects of 1,000 records), so that
  an outage meets many batches in flight.
- Kafka Connect was not in the store-outage run.

## Results

### #748 a syslog spool: kills and rotation

[Kills and rotation](spool-comparison-spool-source.md) (run `spool-v01216-spool-correct`). VTOP's syslog spool source
had not been tested for this before: in the v0.11.1 and v0.12.7 rounds VTOP read plain files in these cells.

**VTOP:** 0 lines lost, 0 altered, 0 torn and 0 orphan objects in all 21 runs, with 45 kills.

| cell | rotation | runs | kills | lines | lost | altered | archived twice |
|---|---|---|---|---|---|---|---|
| crash-K1 | rename | 3 | 9 | 18,000,000 | 0 | 0 | 0 |
| crash-K2 | rename | 3 | 9 | 18,000,000 | 0 | 0 | 0 |
| crash-K3 | rename | 3 | 9 | 18,000,000 | 0 | 0 | 0 |
| a kill after a rotation | rename | 3 | 9 | 5,850,000 | 0 | 0 | 81,027 in each run |
| a kill after a rotation | copytruncate | 3 | 9 | 5,850,000 | 0 | 0 | 81,027 in each run |
| rotated while stopped | rename | 3 | 0 | 4,500,000 | 0 | 0 | 82,655 in each run |
| rotated while stopped | copytruncate | 3 | 0 | 4,500,000 | 0 | 0 | 82,655 in each run |

- **Every kill came after VTOP had archived lines of the run.** `kills.csv` has the count for each of the 45.
- **Archived twice: one whole object in every run with a rotation.** The lines are those of the live file, archived
  once under its own name and once more under the name the rotation gave it. Both objects hold the same lines. The
  syslog spool source keeps one read position for each path, and the
  [configuration reference](../configure/reference.md) says of its `paths` that a spool renamed to a name that a
  pattern matches is archived again from its start. On plain files v0.12.7 archived nothing twice in these cells,
  because the file source recognises a rotated file since v0.12.0. Its page has
  [a caveat for copytruncate](aws-v0.12.7.md#748-files-and-a-syslog-spool-crash-and-rotation).
- **A kill after a rotation.** Each run has three kills. All three came with the same 1,333,062 or 1,416,531 lines
  archived: the two lives between the kills stored no object before they were killed. Whether a kill met a rotated
  spool with lines not yet read was not checked.

### #746 a Kafka topic: the store goes away

[Store outage](archive-comparison-store-outage.md) (run `archive-v01216-store-outage`). A topic of three partitions
holds 300,000 records of 1 KiB, and a producer adds more while the tool runs. The store refuses every request for
20 s, five times in each run.

| tool | runs | outages | records | lost | altered | archived twice |
|---|---|---|---|---|---|---|
| VTOP `strong-small` | 3 | 15 | 1,906,573 | 0 | 0 | 0 |
| Vector `acks-small` | 3 | 15 | 1,773,674 | 0 | 0 | 0 |

**All 15 outages met VTOP while it wrote.** In 12 of them a range of lower offsets was handed back after a
higher range of its partition had been handed back. This is the order in which releases up to v0.12.10 could commit past
records that were not archived (fixed in v0.12.11). Each run's `logs/<row>/outage.json` lists what was handed back in
every outage.

**VTOP needed much longer to catch up.** This is the time from the producer's last record to the last data object
stored, with the store answering normally:

| tool | run 1 | run 2 | run 3 |
|---|---|---|---|
| VTOP | 556 s | 609 s | 349 s |
| Vector | 61 s | 63 s | 60 s |

- Both rows include up to 60 s in which the last batch, not yet full, waits for its age limit.
- While it caught up, VTOP stored about 60 objects of 1,000 records a minute, one partition at a time. In run 1, five
  minutes after the producer's first record, one partition had 3,527 of its 212,829 records stored. After nine
  minutes another had 23,747 of 212,380.
- The cause is not known, and neither is whether larger batches or a backlog without an outage show it. It is
  [#1370](https://github.com/allamiro/vtop-engine/issues/1370).
- A slow catch-up loses nothing by itself. Records that wait longer than the topic's retention are deleted by Kafka
  before they are archived, so the retention must cover it.
- The times come from `logs/<row>/tap.csv.gz` (every request the store saw; a data object is a PUT of more than
  3,000 bytes answered with 200) and `logs/<row>/produce-window.json` (the time of the producer's first and last
  record).

The cell measures correctness. It is not a throughput comparison: three runs on one host, in profiles made for many
small batches.

### #748 a syslog spool: drain

[Drain](spool-comparison-drain-spool-source.md) (run `spool-v01216-drain-vtop`): a backlog of 21,474,836 lines, about 4
GiB, in spools of 64 MiB. VTOP only. The v0.12.7 lines are from [that
round](aws-v0.12.7.md#748-files-and-a-syslog-spool-drain), on the same host type and not in the same run. Medians of
three runs:

| release | tool | lines/s | CPU-seconds per GiB | peak RSS |
|---|---|---|---|---|
| v0.12.16 | VTOP | 189,983 (189,770 to 190,729) | 26.0 | 433 MB |
| v0.12.7 | VTOP | killed for memory, 3 of 3 | | |
| v0.12.7 | Vector `disk-buffer` | 118,144 | 61.5 | 1,197 MB |
| v0.12.7 | Fluent Bit | 32,495 | 31.6 | 55 MB |

All three runs finished, with no line lost and none archived twice. v0.12.7 took up to `batching.max_bytes` from every
spool with new data in one read pass and held it all. Since v0.12.10 a read pass of the spool source is bounded (#1169).
The highest sampled peak of the three runs was 435 MB. A sample can miss a short peak. Lines were counted, and the bytes
of each line were not compared in this cell.

## Limits

- One host and one object store, MinIO, on the same host as the tools. A real S3 region has other request latencies.
- The two spool runs ran VTOP alone, and on the syslog spool source only. Plain files and whole-file mode were not in
  this round.
- A file or spool that is cut short and written again in place was not tested.
- The store-outage cell ran three times, in one profile for each tool, and without Kafka Connect.
- Whether a kill met a rotated spool with lines not yet read was not checked.
- `live`, the latency at a steady rate, was not run for files or a spool. The full-size crash and rotation cells on
  plain files were not run either. Both are left out of version 1.0 (#748).

## What this closes

| issue | result |
|---|---|
| [#748](https://github.com/allamiro/vtop-engine/issues/748) | Closed on 2026-12-27. The syslog spool source is measured: kills, rotation and the drain. Left out of 1.0 by the maintainer's decision: `live`, and the full-size crash and rotation cells on plain files |
| [#746](https://github.com/allamiro/vtop-engine/issues/746) | Open: the store outage is measured. The full-size correctness run is not, and the slow catch-up is open as [#1370](https://github.com/allamiro/vtop-engine/issues/1370) |

## Reproducing

Each run's `environment.json` holds the plan, the configuration of every tool and the host. The round is
`benchmarks/aws/rounds/january-a1.json`, of which the first three of five stages ran, and the [AWS
kit](https://github.com/allamiro/vtop-engine/blob/main/benchmarks/aws/README.md) starts it. The ingest steps are in the
[benchmarks
README](https://github.com/allamiro/vtop-engine/blob/main/benchmarks/README.md#ingesting-a-results-directory-the-v0110-aws-round).
# Cloud tests: evidence and lessons

This page lists every AWS round whose results are in this repository, what each one may be cited for, and what was
learned from it. It covers runs up to 2027-01-01. For a paper or a talk, start here and take the numbers from the page
of the round.

**These are laboratory tests on rented cloud hosts. None of them is production use.** The hosts, disks, networks,
kernels and process kills were real. A power loss was simulated on the host. The records were generated, except in one
comparison of CPU use (BGL) and in the runs of v0.13.0 against Amazon S3 (SSH), which used public log collections. No operator's own data was used, and no deployment outside the lab has reported a result yet
([#738](https://github.com/allamiro/vtop-engine/issues/738)).

## The rounds

All hosts were on-demand EC2 instances. The rounds on c6i.4xlarge ran in `us-east-1`. A round ran on one host at a time, unless its page says otherwise or the table names two.

| Dates | VTOP | Host | What ran | Object store | Repeats | Results |
|---|---|---|---|---|---|---|
| 2026-11-23 to 24 | v0.11.1 | c6i.4xlarge | failover, crash of all replicas, a Kafka topic and files to object storage, a policed link, throughput against Kafka, a stuck-leader check, CPU use against v0.11.0 | MinIO on the host, or none | 3 to 30; the link 1 | [v0.11.1](aws-v0.11.1.md) |
| 2026-11-23 to 26 | v0.11.1 | m6i.xlarge | engine soak, 72 hours, 142 faults: **failed**, 19 of 21 criteria | MinIO on the host | 1 | [verdict](https://github.com/allamiro/vtop-engine/tree/main/benchmarks/soak/results) |
| 2026-12-10 to 11 | v0.12.0-rc.2 and rc.3 | c6i.4xlarge | group commit on and off, two failover scenarios (rc.2); crash of all replicas (rc.3) | none | 3; 30 | [on and off](https://github.com/allamiro/vtop-engine/tree/main/benchmarks/measurements/752-group-commit-ab), [crash](kafka-crash-group-commit-v0.12.0-rc.3.md) |
| 2026-12-11 to 12 | v0.12.0-rc.4 | m6i.xlarge | sizing: many files, much volume | a local directory | 1 for each point | [Sizing](../operate/sizing.md) |
| 2026-12-11 to 14 | v0.12.0-rc.3 | m6i.xlarge | engine soak, 72 hours, 142 faults: passed, 21 of 21 criteria | MinIO on the host | 1 | [verdict](https://github.com/allamiro/vtop-engine/tree/main/benchmarks/soak/results) |
| 2026-12-11 to 18 | v0.12.0-rc.4 | m6i.xlarge | cluster soak, 7 days: **failed**, 7 of 17 criteria. 9 of 167 planned faults ran | none | 1 | [verdict](https://github.com/allamiro/vtop-engine/tree/main/benchmarks/soak/results) |
| 2026-12-23 | v0.12.7 | c6i.4xlarge | files, a syslog spool and a Kafka topic to object storage: crash, rotation, drain, latency, a corrupted read-back | MinIO on the host | 3 | [v0.12.7](aws-v0.12.7.md) |
| 2026-12-27 | v0.12.16 | c6i.4xlarge | a syslog spool: kills, rotation, drain; a Kafka topic: store outages | MinIO on the host | 3 | [v0.12.16](aws-v0.12.16.md) |
| 2026-12-31 | v0.13.0 | t4g.small in `us-east-1`, t4g.medium in `eu-west-1` | one log file to object storage: kills, a cut connection, packet loss, slow links | **Amazon S3** | 1 to 5 | [38 of 38 runs passed](https://github.com/allamiro/vtop-engine/tree/main/benchmarks/measurements/aws-s3-v0.13.0) |
| 2027-01-01 | v0.13.1 | c6i.4xlarge | VTOP alone. The cells of November 2026: files and a Kafka topic under kills, rotation, a policed link; and a corrupted read-back | MinIO on the host | 3; the link 1 | [tables and limits](https://github.com/allamiro/vtop-engine/tree/main/benchmarks/measurements/aws-v0.13.1) |

**Amazon S3 itself** was used by two rounds that are recorded here: the runs of v0.13.0 on 2026-12-31, and the S3
compatibility suite on v0.11.1, 2026-11-23.
Of its 22 cases 17 ran and passed, 4 were not run and 1 does not apply ([S3 compatibility](../reference/s3-compatibility.md)).
It ran from a GitHub-hosted runner.

**Not on our AWS hosts:** results marked `hosted` come from GitHub's shared runners, some of which are EC2 machines. Three
runs of v0.11.1 have `hosted` in their name but ran on the round's c6i.4xlarge: `link-hosted-v0111`, whose host class is
wrong too, `spool-hosted-crash-v0111` and `spool-hosted-rotation-v0111`. The host class of `link-v0131-link` is wrong in the same
way: it ran on the c6i.4xlarge of its round.
The [Kafka comparison](kafka-comparison.md) ran on a laptop. The [plan for v0.11.0](aws-v0.11.0.md) is a plan.

## What can be said

| Subject | What the runs support | What they do not support |
|---|---|---|
| Kills, rotation and store outages | On one host with MinIO, v0.12.16 lost no line of 74,700,000 in a syslog spool under 45 kills, and no record of 1,906,573 from a Kafka topic over 15 store outages | "VTOP never loses data". The [data-safety register](../reference/data-safety-register.md) lists losses in these releases that no cloud run showed ([below](#what-was-learned)) |
| Amazon S3 | On v0.13.0, one engine archived a public log file (73 MB, in one run 32 MiB) to Amazon S3 in 38 runs, ten of them with a kill during the upload and four with the connection cut for 60 s. Every byte was read back and was right, and every range was committed once. In two of the four runs with the cut connection four objects also stayed in the bucket as second copies | "Nothing is stored twice", and anything about the replicated cluster, the Kafka or syslog sources, or a long outage of S3. The ten kills all came at the same stage, before the first commit, and ten without a loss still allow a rate of up to 26 % (95 % bound) |
| Crash of all replicas | In 30 simulated power losses of all three replicas on one host, v0.11.1 lost no acknowledged record, and neither did Kafka with an fsync on every message. Kafka as shipped, which acknowledges before the disk has the record, lost some in 30 of 30 | "Zero loss is proven", or "Kafka loses data" without its settings. 30 crashes without a loss still allow a rate of up to 9.5 % (95 % bound) |
| Failover | On v0.11.1 Kafka was faster after a `kill -9` of the leader (10.2 s against 19.6 s) and after an orderly stop (1.03 s against 7.03 s). After a network partition VTOP took 31.0 s and Kafka 30.0 s. Medians of 5 | Any time for a later release |
| Throughput against Kafka | In a run that did not finish, Kafka produced 59 times as many 100-byte records per second, with one producer on one partition | "Comparable to Kafka" |
| Draining a backlog | v0.12.7, 2 CPUs and 2 GiB for each tool, medians of 3. Plain files: VTOP 190,725 lines/s, Vector with a disk buffer 118,641, Fluent Bit 32,985 (with a checksum setting of ours that may slow it); Vector with acknowledgements ran out of memory. A Kafka topic: Vector with acknowledgements was about 3 % (1 KiB) and 9 % (100 B) faster than VTOP | "Faster than Vector" without the source, Vector's configuration and the memory limit |
| Long runs | v0.12.0-rc.3 passed a 72-hour engine soak, 21 of 21 criteria, with 142 faults | Any other release. **No release has passed the 7-day cluster soak** |
| Sizing | Single measurements of v0.12.0-rc.4 on a small host | A capacity promise |

Two results must not be quoted at all:

- The `verify-fault` cell of v0.11.1. VTOP makes no GET in that profile, so the fault never reached it. The CSV still says
  that 2 corrupt objects were committed past. The [v0.12.7 round](aws-v0.12.7.md#746-kafka-topic-to-object-storage-a-corrupted-read-back) has the cell
  that does reach it. The counts for Vector and Kafka Connect in the v0.11.1 cell must not be quoted either: they read
  nothing back.
- The zeros of Kafka Connect after a kill. All 27 kills came before it had begun to upload any record.

## What was learned

What a run showed against VTOP comes first.

| Seen in | What happened | What followed |
|---|---|---|
| 7-day soak, v0.12.0-rc.4 | A full disk cut a journal short, and the data node could not start again | Fixed in v0.12.1 (#1061) |
| 7-day soak, v0.12.0-rc.4 | The memory of the metadata nodes kept growing, and a range without a leader used up epochs | Two causes fixed in v0.12.2 (#1071, #1072). Whether the growth is gone is **open** until the soak runs again (#727) |
| 72-hour soak, v0.11.1 | It failed. The ledger grew because every scheduled prune after the third stopped at its cap. The memory check was wrong too: it compared engine processes across restarts | Fixed in v0.12.0 (#972, #973). The next soak passed |
| Drain, v0.12.7 | A syslog spool larger than memory had the engine killed in 3 of 3 runs | Fixed in v0.12.10 (#1169). On AWS v0.12.16 then peaked at 433 MB |
| Sizing, v0.12.0-rc.4 | Out of memory with 1,000,000 small files | Bounded in v0.12.6 (#1046, #1129). That size was not run on AWS again |
| Store outages, v0.12.16 | After five outages of 20 s, with batches of 1,000 records, VTOP needed 349 to 609 s to catch up, Vector about 60 s | Partly addressed in v0.13.0 (#1418), **not measured on AWS** (#1370) |
| Rotation, v0.11.1 | 2,031 lines of each run were archived twice after a file was rotated while the engine was stopped | Fixed for files in v0.12.0 (#977, #980, #984). A syslog spool still archives one object twice after a rotation |
| Latency, v0.12.7 | A Kafka topic at 3,851 records/s of 1 KiB: half the records were in the store after 15.3 s, with Vector after 3.0 s (99 %: 56.1 s and 5.2 s) | Open. VTOP waits to fill a batch |
| Corrupted read-back, v0.12.7 | With the read-back of one object in five corrupted, nothing corrupt was committed, but 104,351 of 300,000 records were archived twice | Documented: a batch that cannot be verified is written again |
| Crash of all replicas, v0.11.1 and v0.12.0-rc.3 | After each of 60 crashes in either run, the acknowledged records were on disk but were not served until the next write | Documented on the [page of the run](kafka-crash.md). Not measured on a later release |
| Group commit off, v0.12.0-rc.2 | With 16 producers every saturation run failed: the batches expired after the client's 120 s | With group commit on all six completed. The data node has it on by default since v0.12.0 |
| Memory, v0.12.7 | 439 MB at the peak while draining files, Fluent Bit 54 MB | Open |

**A cloud round does not replace the search for rare orders of events.** No bug in the
[data-safety register](../reference/data-safety-register.md) is recorded as found by an AWS run. Most were found by review,
and some are still in v0.12.17. Two examples:

- After two failed Kafka batches a commit could pass records that were not archived. It was found by review and fixed in
  v0.12.11 (#1174). The later AWS round met that order of events in 12 of 15 outages and lost nothing.
- After a file or spool was rotated or cut short and the engine killed, a failed range could be skipped. This was so in
  v0.7.0 to v0.12.16. It is fixed in v0.12.17 (#1357), but a range that an earlier release skipped is not read again. No
  cloud run lost a line to it. Whether a kill met that order was not checked.

**About the method:**

- **Check that a fault reaches the code it is meant to test.** The `verify-fault` cell reported a result about a path that VTOP
  never took.
- **Check when a kill came.** In the file cell K3 of v0.13.1 all nine kills came after the last line was committed, so its zeros show
  nothing. The same plan on v0.11.1 and v0.12.7 still had lines waiting at each kill of VTOP, and no upload under way either.
- **Judge a trend for each process, not across restarts.** Otherwise a restart looks like a leak, or hides one.
- **Record the release, the harness commit and the host in every run.** Some early rows name the harness commit as the
  engine's.
- **Keep the raw samples of a long run where they are backed up, on the day it ends.** Of the three
  soaks only the verdicts are in this repository, with the SHA-256 of each input. The samples of the v0.11.1 soak are a
  workflow artifact until 2027-02-21.

## What is not measured on AWS

- **v0.12.17, v0.13.2, v0.13.3 and v0.13.4.** v0.13.0 ran only with one log file and one engine, and v0.13.1 only with one engine. Neither ran in a cluster.
- **Amazon S3 with v0.12.0 or later, except for those runs of v0.13.0.** The other rounds since then used MinIO on the same
  host, a local directory or no store.
- A 7-day cluster soak that passes (#727), and a 72-hour engine soak of a release after v0.12.0-rc.3.
- The time to catch up after an outage since #1418 (#1370).
- Two classes of dedicated hardware (#737), the full Kafka throughput matrix (#596), failover on a current release (#597), and
  a lossy link with repeats (#747).
- 30 days in a real deployment with an operator's own data (#738). Only this would support the words "in production".

## Where the raw data is

The CSV and JSON files behind each page are in `benchmarks/*/results` and
[`benchmarks/measurements`](https://github.com/allamiro/vtop-engine/tree/main/benchmarks/measurements), and the page of each round names its
runs. The full container logs are not in the repository because of their size.
[Reproducing the measured charts](reproduce.md) has the commands.

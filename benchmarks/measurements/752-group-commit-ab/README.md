# #752 group commit on AWS: the A/B on v0.12.0-rc.2 and its crash stage on v0.12.0-rc.3

One Amazon EC2 c6i.4xlarge (Intel Xeon Platinum 8375C, 16 logical CPUs, 31 GiB), Ubuntu 24.04, kernel
7.0.0-1021-aws, Docker Engine 29.10.1 for the A/B and 29.10.2 for the crash stage, data on one EBS gp3 volume (180 GiB, 3,000 IOPS, 125 MiB/s, encrypted).
Every node container had 2 CPUs and 2 GiB, the client 4 CPUs and 4 GiB. Each stage verified the release archive and
the published image digest before it ran (`stage-logs/status-*.txt`). The crash stage ran the v0.12.0-rc.3 image, built from engine commit `b45cf53f`; the
tag commit `fc3543d7` differs from it only in `helm/Chart.yaml`.

| path | what it is |
|---|---|
| `ab-p1-v0120rc2/`, `ab-p2-v0120rc2/`, `ab-p4-v0120rc2/`, `ab-p16-v0120rc2/` | `kafka_compare/run.py` throughput and latency runs on v0.12.0-rc.2 (engine commit `eaf792e5`), VTOP with `group_commit.enabled` off and on, Apache Kafka 4.3.2 once per run, at 1, 2, 4 and 16 producers on one partition: `results.csv`, `environment.json`, `configs/`, `logs/` (and `e2e_hist.csv` for the 1-producer run, the only one with an end-to-end stage) |
| `ab-v0120rc2-live-chaos/` | two live-chaos scenario logs from the same host and release, run before the A/B (below) |
| `stage-logs/` | the harness's own output for each stage (`ab-p*-v0120rc2.log`, `crash-ab-v0120rc3-30-r200.log`) and the host's stage record (`status-v0.12.0-rc.2.txt`, `status-v0.12.0-rc.3.txt`) |

The crash stage's run is committed where its generator reads it,
[`../../kafka_compare/results/crash-ab-v0120rc3-30-r200/`](../../kafka_compare/results/crash-ab-v0120rc3-30-r200/), and
its page is [`docs/benchmarks/kafka-crash-group-commit-v0.12.0-rc.3.md`](../../../docs/benchmarks/kafka-crash-group-commit-v0.12.0-rc.3.md).

## Why the A/B runs are here and not under `kafka_compare/results/`

`report.py` accepts each of the four runs. Committed under `kafka_compare/results/`, each would be a current
throughput run beside the laptop run `20261109T232328Z`, and `readme_charts.py` draws the README's Kafka chart from
the one current throughput run and refuses more than one. None of these runs replaces the laptop run (another host,
another release), so none says `supersedes`. No page is generated from them yet; the table below is computed from
their CSVs.

## Throughput and latency at saturation

Median of 3 repetitions of the VTOP saturation rows (`mode` `saturation`, `status` `ok`), read with
`kafka_compare.schema.load_run` and `kafka_compare.stats.median`. The latencies are the perf tool's own at
saturation: closed loop, so they are mostly time a record waited in the client behind the records sent before it,
not service time. With more than one producer a row's latency is the worst of its producers (`lat_basis`). Mean group
size is the leader's `vtop_broker_group_commit_requests_total` over `vtop_broker_group_commits_total` for the `on`
runs, as `report.py` computes it from `environment.json`.

| producers | record size | records/s off | records/s on | on / off | p50 s off / on | p99 s off / on | mean group size (on) |
|---|---|---|---|---|---|---|---|
| 1 | 100 B | 5,954 | 5,928 | 1.00x | 42.8 / 43.0 | 43.0 / 43.2 | 1.00 |
| 1 | 1 KiB | 701 | 696 | 0.99x | 41.2 / 41.4 | 41.5 / 41.7 | 1.00 |
| 2 | 100 B | 8,380 | 8,377 | 1.00x | 58.0 / 58.0 | 58.2 / 58.1 | 1.00 |
| 2 | 1 KiB | 977 | 957 | 0.98x | 55.7 / 56.9 | 55.9 / 57.1 | 1.00 |
| 4 | 100 B | 8,830 | 10,522 | 1.19x | 108.8 / 90.7 | 110.5 / 92.7 | 1.31 |
| 4 | 1 KiB | 923 | 1,120 | 1.21x | 106.4 / 87.9 | 107.5 / 88.2 | 1.33 |
| 16 | 100 B | failed (0 of 3) | 32,289 | - | - / 29.3 | - / 48.1 | 4.71 |
| 16 | 1 KiB | failed (0 of 3) | 3,974 | - | - / 72.2 | - / 99.3 | 5.16 |

- **1 and 2 producers:** no difference; with group commit on, every group held one request (mean group size 1.00).
- **4 producers:** on delivered 1.19x (100 B) and 1.21x (1 KiB) the off rate, with groups of 1.31 and 1.33 requests.
- **16 producers, off:** all 3 saturation repetitions at each size failed: every producer's batches expired after
  the client's 120 s delivery timeout (`TimeoutException: Expiring ... record(s)`), and the leader logged produce
  requests refused with `quorum not reached: 0 follower ack(s)`. All 18 off fixed-rate legs failed too (13 timed out
  after 150 s, 5 could not resolve the cluster after an earlier leg failed).
- **16 producers, on:** all 6 saturation repetitions completed, with groups of 4.71 and 5.16 requests. Of its 18
  fixed-rate legs, 12 completed and 6 failed (100 B, repetitions 2 and 3: one `invalid metadata` failure, then 5
  that could not resolve the cluster).
- **Fixed-rate legs:** run.py offers 25, 50 and 75 % of Kafka's saturation rate to both systems. VTOP sustained none
  of them at any producer count, so its fixed-rate latencies are closed loop as well; they are in `results.csv`.
- **End-to-end (1 producer only):** at the common offered load (2,964 records/s at 100 B, 348 at 1 KiB, all
  sustained), VTOP's end-to-end p50 / p99 was 139 / 175 ms off and 139 / 173 ms on at 100 B, 138 / 172 ms off and
  137 / 172 ms on at 1 KiB.

**The absolute rates are not comparable with the committed laptop run.** The laptop run `20261109T232328Z` (Apple M5
Max, Docker Desktop VM, 1 producer) recorded a VTOP saturation median of 24,419 records/s at 100 B and 2,374 at
1 KiB. Here all three replicas fsync to one EBS gp3 volume limited to 3,000 IOPS, and a VTOP acknowledgement waits
for two fsyncs, so every rate on this host is bound by that volume. The difference is the host, not a regression
between releases; the comparison this run supports is off against on on the same host.

## Logs cut for the repository

In `ab-p16-v0120rc2/logs/`, 21 logs larger than 2 MB were cut to their first and last 100 KB, with a marker line
saying how many bytes were left out (`[... truncated for the repository: ...]`). The full logs are in the results
bucket. No other file here was edited.

## Live-chaos scenarios on v0.12.0-rc.2

`ab-v0120rc2-live-chaos/` holds the logs of two `scripts/live-chaos` scenarios, run on the same host and release
before the A/B. Both PASS:

- `25-group-commit-under-kill.log`: group commit on (2 ms window), four producers streaming, the leader SIGKILLed
  mid-stream and restarted; all 16,000 records read back byte-exact and in each producer's order, both followers
  committed every one, and the sealed segments passed `vtopctl segment verify`.
- `23-acked-suffix-failover.log`: the acknowledged suffix held by one replica across two failovers; all 1,660
  acknowledged records read back byte-exact from each new leader.

The scenarios' working directories (node data and metadata stores) are not committed.

## Not committed

- The crash stage of the v0.12.0-rc.2 round (exit 1 in `status-v0.12.0-rc.2.txt`): it failed for a harness reason,
  fixed in #1034, and was run again on v0.12.0-rc.3 (`crash-ab-v0120rc3-30-r200`).
- The crash run's `.raw/` directory: the harness's per-crash scratch space, left behind for two crashes; what the
  harness keeps of each crash is in the run's `logs/`.

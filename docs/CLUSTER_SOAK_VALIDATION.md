# Cluster soak validation

The live-chaos scenarios each inject one fault and check one outcome, in
minutes. This soak runs the cluster plane, three metadata nodes and three data
nodes, for **seven days under continuous produce with a fault every hour**,
and decides pass or fail from what the run recorded. It is criterion A3 of the
production-readiness bar (#714), and it is required only if the cluster plane
is called production.

A maintainer starts it on a dedicated host, against a published release's
binaries ([Soaking a release](#soaking-a-release)): that run is the gate's
evidence, and a run of binaries built from source is not. No pull request and
no scheduled job runs the seven-day profile. A `smoke` profile runs the same machinery in
about fifteen minutes and proves the harness works. Issue #727 is the record
of the requirement; it closes when a maintainer attaches the evidence of a
passing seven-day run.

The harness is `scripts/live-chaos/soak/`. It is built from the live-chaos
library (`scripts/live-chaos/lib.sh`: the node configs, certificates, the
candidate bring-up of scenario 14, the lease reads), the operation history and
its checker (#728, [Operation histories](LIVE_CHAOS_VALIDATION.md)), and the
engine soak's profile plan, trend fit and criterion record
([Engine soak validation](SOAK_VALIDATION.md), #726), so the two soaks plan
and judge the same way.

The `smoke` profile also runs on its own, nightly on `main` and on dispatch,
in `.github/workflows/cluster-smoke.yml`: one GitHub-hosted runner with every
process on it, release binaries built from the commit, the one-line result in
the run's summary and the run directory (without `work/` except `work/logs/`)
as an artifact. Those runs show whether the harness and the cluster get
through every fault kind once on a small range; they are not the seven-day
evidence, and a night that passes says nothing about how often it passes.

## What a run does

| | |
|---|---|
| Cluster | Three metadata nodes (Raft) and three data nodes in candidate mode, as scenario 14: the range's leader is whichever candidate holds its lease, and it changes without a restart. TLS on every plane. Every node runs in its own network namespace on one bridge, inside an unprivileged user namespace. |
| Data | One range, v2 segments of 4 MiB, retention on at 64 MiB (`retention: max_total_bytes`), each data node's directory on its own 256 MiB tmpfs. |
| Load | 5 records per second of 512 bytes, quorum produce, without a stop. Each producer session is a new producer epoch on whichever node holds the lease; when a fault ends a session, the next one starts on the current holder. Every batch is recorded (`produce --history`). |
| Reads | Every 15 minutes the range is read from the leader's log start to its committed high watermark, and every record it holds is recorded (`verify --dump --from-offset`). |
| Faults | One every hour from hour 1, cycling through six kinds, none in the last hour: 167 in all, 27 or 28 of each kind. |
| Sampled | Every 30 s, per node: whether its process is up, its resident memory and open files, which process lifetime it is, its Raft term and role (metadata) or its lease, epoch, log start and offsets (data), the size of its data directory, and a data node's free disk. At the start, every hour and at the end, the cluster is asked for its feature level (`vtopctl meta node-versions`). |
| At the end | The producer stops, the range is read once more, the followers take the tail, every node is stopped with `SIGTERM`, and every segment of every replica is checked with `vtopctl segment verify` (the active tail is sealed first). |

The rate is low on purpose. The soak is about time and faults, not
throughput, and the history checker holds every acknowledged record in memory:
about 3 million records over seven days is a few gigabytes of RAM for the
check. At this rate retention keeps about six and a half hours of records, so
every record is read several times before retention reclaims it.

## The faults

Each fault proves it landed before it counts; one that cannot show its effect
fails the run.

| Fault | What is done | How it is proven | Live-chaos counterpart |
|---|---|---|---|
| `range_leader_kill` | `SIGKILL` the range's leaseholder; start it again 30 s later from its own directory | the lease names a holder, and it is the process killed | scenario 14 |
| `meta_leader_kill` | `SIGKILL` the metadata Raft leader; start it again 30 s later | the node said it led (`vtop_meta_raft_state`) | scenario 01, 02 |
| `partition` | drop everything on one node's interface for 120 s: the range leader, the metadata leader and a range follower in turn | its metrics endpoint does not answer across the bridge while it is cut | scenario 06 |
| `pause` | `SIGSTOP` the range leader, then the metadata leader in turn, for 60 s, then `SIGCONT` | the process is in the stopped state | scenario 23's freeze |
| `disk_full` | fill a data node's tmpfs to the last byte for 300 s: a follower, then the leader in turn | under 1 MiB is left | scenario 05 |
| `clock_step` | stop the range leader, then the metadata leader in turn, and start it under scenario 07's shim with its wall clock 3,600 s ahead (then behind, alternating) for 300 s, then on the true clock | the shim records the time it gives the node, which must be the host's plus the step | scenario 07 |

The clock shim is compiled from scenario 07's own source, read out of the
scenario by the engine soak's `extract_skew_shim_source`, so there is one copy.

After each fault the run waits for recovery: every node up and the producer
acknowledging again. A node that exits when no fault stopped it is recorded as
an unplanned exit and started again, so one finding does not end the run.

## When a run stops early

One finding does not end the run, but a cluster that has lost a node for good
does: the faults after that no longer test what they are meant to, and the
verdict is already decided. The first seven-day run (v0.12.0-rc.4) lost a data
node about eleven hours in and went on for six and a half days. Every 30
seconds while it waits, and after every recovery, the driver now asks whether
the run can still pass (`cluster_soak.py abort-check`), and stops when any of
these holds:

| Rule | `7d` | `smoke` | Profile key |
|---|---|---|---|
| A node is down, and no running fault is holding it down | 30 min | 5 min | `node_down_abort_s` |
| A node is up but out of the replica set | 30 min | 5 min | `node_down_abort_s` |
| A node exits on its own three times | within 30 min | within 5 min | `node_down_abort_s` |
| Recoveries fail one after another | 3 in a row | 2 in a row | `failed_recoveries_abort` |
| The producer has nothing acknowledged | 1 h | 5 min | `no_ack_abort_s` |
| The sampler has recorded nothing | 10 min | 4 min | twice `criteria.max_sample_gap_s` |
| The cluster says its feature level is below 11 | at any reading | at any reading | none ([Feature level](#feature-level)) |
| The cluster did not say its level before the load started | at the start | at the start | none ([Feature level](#feature-level)) |
| This check itself fails, or an event of the bring-up could not be recorded | at the start | at the start | none |

A node a fault stopped counts from the end of that fault, and only if it did
not come back. A node counts as down only while the samples find it down too,
so a start that went unrecorded cannot end a healthy run. One whose exit went
unrecorded counts from the first sample that found it down. A node is out of
the replica set while it does not answer, or holds less than the cluster had
committed one sample earlier (a metadata node: less than the others had
applied). That catches a replica that runs but gets no replication session. The
sampler's rule is a fault of the harness, not of the cluster, and its reason
says so: without samples nothing more can be judged. A profile whose time limits are
shorter than its longest fault hold and `recovery_timeout_s` together is
refused, because it would abort a run that is still in time.

The driver then prints `=== SOAK ABORTED EARLY: <reason> ===`, writes
`aborted.json` (the rule, the node, since when, and when it stopped), starts no
further fault, and does everything a full run does at its end: the producer
stops, the range is read once more, every segment is verified, the history is
checked and the evaluator judges it all. The verdict's first line is the abort,
and it is never a pass: FAIL (exit 1) when a criterion found a fault, which
each rule about the cluster does, and NO RESULT (exit 2) when none did, as when
the sampler stopped. The nodes are stopped, so nothing is left running; whatever started the harness (a
systemd unit, a rented host) can end with it.

A stop at the start is shorter. The producer has not run, so there is nothing
to read or to verify: the run ends at once, without a final read, a segment
check or a `run_end` event. The verdict is FAIL when the cluster said a level
below 11, and otherwise NO RESULT. Later in the run, a check that fails is
recorded (`abort_check_failed`) and the run goes on without it.

Neither a full disk nor a damaged record keeps a failed run going: the run
stops even when `aborted.json` cannot be written, and a damaged line in
`events.jsonl` or `samples.jsonl` is skipped, counted and reported. An event
that cannot be recorded is tried once more and then reported in the run's log
and in `events-lost.txt`.

Some things rule out a PASS and do not stop the run by themselves: an event that
was lost or damaged, or a node not sampled for more than
`criteria.max_sample_gap_s` (300 s; the smoke 120 s), a node that is down
included. That holds even for a node that comes back within the recovery
timeout. The run goes on because it can still find a fault. The driver prints `=== THIS RUN CAN NO LONGER
PASS: <reason> ... ===` once for each and keeps it in `cannot-pass.txt`. Whoever
pays for the host decides whether to go on.

`SIGTERM`, `SIGINT` and `SIGHUP` to the harness stop the run cleanly, and it is
judged by what it recorded. Under `nohup` a `SIGHUP` is ignored and the run goes
on. A terminal or a pipe that goes away changes neither the verdict nor the exit
status.

The check runs between the driver's own steps, so a stop can come later than
the limit: a fault waits up to `recovery_timeout_s` for a leader, and a node
that hangs while starting holds the driver for up to five minutes.

`scripts/live-chaos/soak/dead-node-drill.sh RUN_DIR` shows it on real
processes: a smoke run in which a data node is killed and never starts again.
It runs nightly, after the smoke.

### What does not stop a run

A node that exits now and then. Three exits spread wider than the limit above
do not stop the run. Each is an unplanned exit, so the verdict fails at the end.

### A replica that needs a repair

A replica whose disk is full waits for space and comes back by itself
([how](EPOCH_HISTORY_AFTER_A_FAILED_WRITE.md)). One whose epoch history is
marked broken gets no session from the leader until an operator repairs it. The
soak makes no exception for that and does not repair the replica: a cluster that
needs an operator after a fault fails the run.

`scripts/live-chaos/soak/repair-drill.sh RUN_DIR` shows that the repair works,
on a cluster of its own: a replica whose history is marked broken gets no
session, is rebuilt from the live leader with the runbook's command
([VtopEpochHistoryBroken](operate/runbooks.md#vtopepochhistorybroken)) while the
range serves, is caught up, and then takes the range over with every
acknowledged record. The copy itself has to reach every record acknowledged
before the command, and to carry the leader's epoch history, because the leader
would send a replica that copied less whatever is missing. It runs nightly,
after the dead-node drill.

## Pass or fail

`cluster_soak_eval.py` decides, and gives one of three answers:

| Verdict | Exit | When |
|---|---|---|
| PASS | 0 | every criterion was judged and holds |
| FAIL | 1 | at least one criterion found a fault, however short the run was |
| NO RESULT | 2 | no fault was found, but at least one criterion could not be judged: too few samples, no sampler, a run that ended early or was stopped, a record that was lost, or an input missing, incomplete or unreadable |

Each criterion carries the same answer in `verdict.json` (`result`). Only PASS
is evidence. NO RESULT means the run has to be repeated, not that the cluster
is sound.

A criterion that goes by samples needs them from the whole run. What was
measured once, or only for a part of the run, is not judged by that part.

| Criterion | Pass when |
|---|---|
| Nothing the run had to record was lost or damaged | no event lost, damaged or recorded twice; `run_start`, `load_start`, `producer_stopped` and `run_end` there once each; every process lifetime the samples show with its start, and the exit of the one before it, among the events; `nodes.json`, `leaders.jsonl`, `finals.json` and `history-check.json` there and readable; and `binaries.json` naming what was soaked by its SHA-256, for a release its tag and its archive's SHA-256 too. The `7d` profile judges a release only (`release_required`) |
| The run completed | `run_end` recorded and samples reach the full duration |
| The driver did not have to stop the run early | no `aborted.json` and no `soak_aborted` event ([When a run stops early](#when-a-run-stops-early)) |
| Every node was sampled throughout | six nodes, each measured and its `/metrics` scraped in at least 90% of its samples, no gap over 300 s in either |
| Every series a limit goes by was measured throughout | the same 90% and 300 s, for each node's open files, and for a data node its directory's size, whether it leads and its lease's epoch, for a metadata node its Raft term and how far it has applied |
| Every planned fault landed and the cluster recovered | all 167, each landed, each recovered |
| Recovery is within the timeout | the slowest at most 600 s |
| No unplanned exit | no node exited unless a fault stopped it |
| The kernel killed nothing for memory | the host's count of such kills (`oom_kill` in `/proc/vmstat`) was sampled throughout and did not move. A node it killed is FAIL, named here and under the unplanned exits; anything else it killed (the producer, a reader, the harness) means the host was too small, NO RESULT |
| Every replica came back into the set | within the recovery timeout (600 s; the smoke 120 s) of the end of each fault, and in it at the end. In a run that was cut short, a node that is out and still has time to come back is NO RESULT |
| **No acknowledged record was lost** | `check_history.py` finds the history valid: every acknowledged record seen at its offset (below the last read's log start, by the reads before it), none twice, none reordered, nothing visible that nobody wrote, nothing an earlier read saw rewritten later, the high watermark never back. The history must also be whole: as many acknowledged records as the producer counted, within one batch, and every read that succeeded. A violation that a history cut short explains is NO RESULT; any other is FAIL. Explained can be a record acknowledged after the last read of a run whose end nobody read, one reclaimed before a read that is still there, and a visible record that could be of a batch the history lacks (`unproven` in `history-check.json`). What the rest of the history proves, such as a wrong value in a read or two acknowledgements that contradict each other, is always FAIL |
| The producer kept acknowledging | at least half the offered records acknowledged. NO RESULT when the end of the load was not recorded, unless the run was stopped because nothing was acknowledged |
| The range was read throughout | reads at least half as often as scheduled, no gap over an hour, and the final read |
| No read found the leader serving what the log forbids | no read stopped on a record served at or above the committed high watermark, offsets going backwards, or the watermark going back mid-read (`verify` gives up before it records such a read, so the driver marks it) |
| **One leader per epoch** | no fencing epoch led by two data nodes (every `role=leader` and every lease granted again that the nodes logged, and every sample in which one said it leads), and no Raft term led by two metadata nodes (sampled). `leaders.jsonl` must have every node and epoch that a sample found leading, no data node lifetime log may be missing, unreadable or cut short ([What the logs can show](#what-the-logs-can-show)), and both kinds of leader must have been seen in at least half the samples, with no gap longer than the longest fault and the recovery timeout together (900 s; the smoke 140 s) |
| **Bounded memory and disk** | no growth trend in any node's memory or open files, or in a data directory, over the last 80% of the run (the engine soak's fit, [How a trend is judged](SOAK_VALIDATION.md#how-a-trend-is-judged): memory and open files by comparing the peaks of a node's processes, or, with fewer comparable processes than the profile's `trend_min_lifetimes` (default 8), within each process and projected over the longest; the data directory, which outlives a process, across that window, restarts included; growth over both 5% and 64 MiB for a data node's memory ([why, and what that cannot see](#the-memory-floor)), 5% and 32 MiB for a metadata node's, 5% and 16 files, 10% and 16 MiB for the data directory), and every node under 2 GiB. The peak memory in the last fifth must also stay within the same growth limits relative to the preceding three fifths |
| **Bounded data directories** | every data directory stayed under the ceiling its settings and version give (below), 83 MiB here, and had levelled off by the end: the median size of the last 21 hours at most one segment and its producer sidecar, 7 MiB, over that of the 21 hours before |
| **Bounded metadata directories** | every metadata directory was measured throughout, shows no growth trend (over both 10% and 8 MiB, fitted as the data directory is), and stayed within separate limits of 10.8 MiB for the log and 7.2 MiB for the rest. The peak in the last quarter grew by at most 3 MiB over the preceding quarter ([Metadata limits](#metadata-limits)) |
| **The epoch moves with the faults only** | the range's fencing epoch grew by at most 4 from each fault to the next and before the first, with at most 0.9 per fault on average over the full plan. The metadata record count grew by at most one per epoch plus eight |
| The run was at the feature level of the fix for the first soak's metadata growth | the cluster itself said it ran at feature level 11 or higher, before the load started and at the end. This does not show the fix at work: a healthy week stays far below the 1,024 epochs folding begins at, and tests cover it ([Feature level](#feature-level)) |
| **`vtopctl segment verify` clean on every replica** | every segment of all three data nodes verifies, and there are as many as the records each held at its last sample need, less two that retention may have removed since |

A data directory holds more than records. Every segment after the first also
carries a producer sidecar, up to 3 MiB for the one producer of this load
([what a range takes on disk](NATIVE_BROKER_ARCHITECTURE.md)). The harness
calculates the ceiling from the profile and from what ran, plus a fifth for the
indexes, manifests, journals and block rounding it leaves out. A release is
known by its tag in `binaries.json`. A build is judged by what its nodes
reported: since the change, retention exports the size of the sidecars
(`vtop_broker_retention_producer_state_bytes`), so an older build, or an
archived run of one, gets the older ceiling.

- **From v0.13.0:** 83 MiB. Retention's bound
  includes the sidecars there, but they never take the records below half of
  it. That leaves at most half the bound and one segment in records with their
  ten sidecars, 66 MiB, and a roll adds one sidecar before the next pass.
- **Up to v0.12:** 138 MiB. The bound counts records only, so a full sidecar
  for each of the 17 segments it can leave comes on top.

An earlier fixed 96 MiB left the sidecars out, and the first soak, on a v0.12
release, went over it (#727).

### The memory floor

This was decided before the seven-day run. Memory growth fails a data node only
when it is over both 5% and 64 MiB. The allocator takes memory in steps: with no
fault running, one data node went from 93.5 MiB at 3.5 hours to 124.6 MiB at 5.
A floor of 32 MiB leaves about 1 MiB between that step and a failed week.

Healthy weeks were modelled from the memory curves of that run: 167 faults, a
fresh curve for every restart, 200 weeks for each row. The run lasted five
hours, so how long a warm-up really takes is not known, and the curves were also
stretched in time.

| Warm-up stretched | Healthy weeks failed at 32 MiB | at 64 MiB |
|---|---|---|
| 1 and 2 times | 0 of 200 | 0 of 200 |
| 4 times | 11 of 200 | 1 of 200 |
| 6 times | 61 of 200 | 25 of 200 |

All the failures left at 64 MiB rest only on the in-process projection.

What the floor cannot see: memory of a data node that grows by less than 64 MiB
over the part of the run the trend covers, about 134 hours, or under half a
MiB an hour. A leak that slow passes. The 2 GiB ceiling and the comparison of
the last fifth with the three before it are no help below the floor, because
that comparison uses the same limits. Metadata nodes keep 32 MiB: nothing
measured asks for more.

How to read a FAIL of this trend. The verdict names what it rests on:

- `[by the peaks of its processes]`: the peaks of eight or more processes of
  the node were compared, so later processes really used more than earlier ones.
- `[only by the in-process projection, the fallback for too few comparable
  processes]`: the node was restarted too rarely to compare. The growth is a
  slope inside its processes, projected over the longest of them. A step late in
  one process can produce it.

Both are FAIL, and a FAIL that rests only on the projection is not explained
away afterwards. It says where to look first: at that node's memory over time in
`samples.jsonl`, for a step or a slope. A different answer needs another run.

### What the logs can show

Between two samples, only the data nodes' own logs show who led. The driver
counts a lifetime once its node is ready, and records the size of its log when
the process has gone (`log_bytes` in `node_exit`). A log that is missing, empty,
without the line that says the node was ready, or shorter than recorded is NO
RESULT. So is a missing `work/nodes`, where the lifetimes are counted.

Two things do not show: a log changed in its middle at the same size, and a
leadership shorter than a sample whose line the node never wrote, for example
because it was killed first.

### Metadata limits

The first soak's epoch grew by 86,934 over 167 faults, because replicas kept
taking the range from each other, and every epoch left a record in metadata that
nothing removed (#727). The limits come from that run and from two three-hour
runs of the fixed code
([run](https://github.com/allamiro/vtop-engine/actions/runs/51463385017), 17
faults each, held as long as in `7d`, every 10 minutes). One used the soak's
lease settings. The other renewed leases every 20 ms, which put 388,000 commands
through metadata, more than the 296,000 of a week.

| Limit | `7d` | Fixed code | First soak |
|---|---|---|---|
| Epochs from one fault to the next | 4 | at most 1, 9 over 17 faults | 520 on average; about 6 in its first six hours, before it lost a node |
| Growth of a metadata directory over the last 80% | 10% and 8 MiB | under 2 MiB, a week made from the fast run | not measured; about 23 MiB, calculated |
| Size of a metadata directory | 18 MiB | 12.6 MiB at most | not measured; over 30 MiB at its end, calculated |

- **Epochs.** A takeover takes one, and one that has to be tried again takes one
  more. It is judged between faults and not as an average, so that an hour of it
  in a quiet week fails.
- **Growth.** The directory rises and falls by one 8 MiB log chunk, about every
  30 hours at this load. The limit is that chunk.
- **Size.** Calculated: one chunk, 1 MiB of log that no snapshot has replaced
  yet, and three snapshots of 2 MiB, plus a fifth. The sampler counts each file once so a log purge between measurements cannot inflate the snapshot size. A failed scan leaves a gap. The `smoke` profile has the
  same limit, and does not run long enough to come near it.

The first soak's directory sizes are calculated from its epochs: a snapshot of
87,021 such records was measured at 13.7 MB, about 157 bytes each.

### Feature level

The fix for the first run's metadata growth, folding a range's old epochs into
one record, is on only from cluster feature level 11. A new cluster starts at
level 3 and stays there until an operator raises it. The soak raises it with
`vtopctl meta enable-features` to the level the binaries support, read from
their source (`binaries.json`), and then asks the cluster what it runs at, at
the start, every hour and at the end. If the startup reading is missing, the
driver stops before starting the producer. A later reading cannot supply it.
A missing start or end reading gives NO RESULT unless another check found a
failure. Missing hourly readings do not: a cluster's level never goes down
(`the_feature_level_rises_monotonically_and_is_snapshotted` in `vtop-meta`), so
the reading before the load holds for the whole run. The hourly ones are there to
stop a run early. A reading below 11 fails the run. Releases through v0.12.12 support
a lower level. An archived run from before the level was
asked for is judged by the level it was raised to: FAIL below 11, otherwise NO
RESULT.

Level 11 is needed for folding, but it does not make folding happen. Metadata
folds only epochs more than 1,024 behind the newest. The three-hour runs took 9
epochs over 17 faults, which is about 90 in a week, and the average limit allows
150. So a week that passes ran at the level of the fix and did not fold. The
verdict gives the newest epoch and says whether it was past the threshold.
Folding itself is covered by `crates/vtop-meta/tests/transition_folding.rs`, for
example `a_range_nobody_can_lead_stops_growing_the_state` and
`the_raise_folds_a_long_chain_at_once_and_alike_on_every_voter`.

The history check is the one #728 built for the live-chaos scenarios, run over
the whole week. Under retention a read starts at the leader's log start
(`verify --from-offset`), and the checker reads a reclaimed prefix from the
reads that saw it before it went: a record retention reclaimed before any read
saw it is unproven, and counts as lost. The profile refuses a retention window
shorter than four read intervals for that reason.

## Running it

On a Linux host (x86_64 or arm64) with unprivileged user, mount and network
namespaces (on Ubuntu 24.04, `sysctl kernel.apparmor_restrict_unprivileged_userns=0`),
`iptables`, `iproute2`, `gcc`, `python3` 3.9 or newer, `curl` and `procps`:

```bash
git fetch --tags origin
scripts/live-chaos/soak/cluster-soak.sh --release v0.13.0-rc.1 smoke /var/lib/vtop-cluster-soak/smoke-1   # first: about 15 minutes
scripts/live-chaos/soak/cluster-soak.sh --release v0.13.0-rc.1 7d /var/lib/vtop-cluster-soak/7d-1
```

The `7d` profile refuses to start without `--release`. To run binaries built from
a checkout, use the `smoke` profile, or a copy of `7d.json` without
`release_required`, build them and leave out `--release`; the harness runs `target/release/` (or `CHAOS_VTOP_NODE` and
`CHAOS_VTOPCTL`):

```bash
cargo build --release -p vtop-node --bin vtop-node
cargo build --release -p vtop-cli --no-default-features --bin vtopctl
scripts/live-chaos/soak/cluster-soak.sh smoke /var/lib/vtop-cluster-soak/smoke-1
```

`vtopctl` may be built with its default features or without them
(`--no-default-features` only skips building librdkafka): the harness uses no
Kafka-source command. Before anything starts, it asks both binaries' own
`--help` for every subcommand and option it passes them, and refuses to start
(exit 2), naming what is missing, when one lacks any. That is what makes a
harness newer than the binaries fail in the first second instead of hours in.

Run it under `nohup`, `tmux` or a systemd unit: the run is the driver's
process. A unit needs `OOMPolicy=continue`. With systemd's default, one node
that the kernel kills for memory ends the whole unit, and the run with it, before
anything is judged. With it, the kill is recorded, the node is started again and
the verdict is FAIL. The host needs about 1 GiB of RAM for the tmpfs data directories and
the nodes, and a few gigabytes for the history check at the end; the run
directory grows to a few gigabytes (the history and the logs). The exit status
is the verdict's: 0 pass, 1 fail, 2 no result (the run could not start, or
recorded too little to judge). Treat 1 and 2 alike: only 0 lets the next step
start.

### Soaking a release

`--release TAG` (or `CHAOS_SOAK_RELEASE=TAG`) runs the release's own
`vtop-node` and `vtopctl`, from the archive for this host
(`vtop-engine-X.Y.Z[-rc.N]-<arch>-unknown-linux-gnu.tar.gz`), never a rebuild.
Before anything runs, `scripts/compat/fetch-release.sh`, the fetcher the
compatibility matrix uses, downloads the archive, its Sigstore bundle and the
release's `SHA256SUMS` into `RUN_DIR/release/`, and fails closed unless:

- the tag is `vX.Y.Z` with a published final release, or `vX.Y.Z-rc.N` with a
  published pre-release (`FETCH_RELEASE_ALLOW_PRERELEASE=1`, which the soak
  sets and the compatibility cells do not);
- the archive is listed once in `SHA256SUMS` and its SHA-256 matches;
- its Sigstore bundle verifies against the release workflow at that tag
  (`.github/workflows/release.yml@refs/tags/TAG`);
- it holds one directory, with no link, absolute or parent path, and an
  executable `vtop-node` and `vtopctl` that both report the tag's version.

It needs the GitHub CLI signed in (or `GH_TOKEN`) and cosign v3 on the host
(`COSIGN` names another binary), and the tag in the clone (`git fetch
--tags`): the cluster is raised to the feature level the release supports,
read from the tag's `crates/vtop-meta/src/command.rs`, not from the checkout.

The harness itself comes from the checkout, which can be newer than the
release. Run the `smoke` profile with `--release` first: the command check
above catches a missing option, and the smoke run proves in about fifteen
minutes that this harness's node configurations start that release's nodes.

What the run used is recorded in `binaries.json` and copied into
`verdict.json` as `soaked`: for a release, the tag, the target, the archive's
name and SHA-256 (checked against `SHA256SUMS` once more as it is recorded),
the SHA-256 of `SHA256SUMS` and of the Sigstore bundle, the repository
verified against (`FETCH_RELEASE_REPO`, default `allamiro/vtop-engine`) and
the signing identity; `cluster_soak.py binaries` refuses to write a release
record unless the fetcher verified the files first. For either kind, each
binary's path, SHA-256 and `--version`, the harness's commit, and the feature
level and where it was read.

To judge an archived run again:

```bash
python3 scripts/live-chaos/history/check_history.py RUN/history/*.jsonl > RUN/history-check.json
python3 scripts/live-chaos/soak/cluster_soak_eval.py --profile RUN/profile.json --run-dir RUN
```

## What a run leaves

| File | What it is |
|---|---|
| `profile.json` | the profile the run used |
| `binaries.json` | what ran: the release's tag and archive SHA-256, or a build's paths; each binary's SHA-256 and version; the harness's commit; the feature level the cluster is raised to |
| `release/` | with `--release`: the archive, its bundle and `SHA256SUMS` as downloaded, and the extracted binaries |
| `events.jsonl` | the run's events: node starts and exits, the feature level the cluster gave at the start, every hour and at the end, each fault's start, end and recovery, producer sessions, reads, the end |
| `aborted.json` | only when the driver stopped the run early: why, which node, since when |
| `events-lost.txt`, `events-damaged.txt`, `samples-damaged.txt` | only when there were any: the events that could not be recorded, and how many damaged lines the early-stop check skipped. A damaged event is NO RESULT. A damaged sample counts as one that is missing, and the verdict says how many there were |
| `cannot-pass.txt` | only when something ruled a PASS out while the run went on ([When a run stops early](#when-a-run-stops-early)) |
| `nodes.json` | the nodes the sampler was given |
| `kernel-oom.txt` | only when there is any and the kernel's log could be read (as root, on most hosts): what it logged since the host booted of processes killed for memory, their size included |
| `samples.jsonl` | the per-node samples, the records acknowledged by then, and how many processes the kernel had killed for memory; a node that is down says since when (`node_down_since`) |
| `history/produce.jsonl`, `history/reads.jsonl` | the operation history |
| `history-check.json` | the history checker's summary |
| `leaders.jsonl` | every leadership a data node logged, with its epoch; `grant` marks a leader whose lease was granted again at a new epoch |
| `finals.json` | `vtopctl segment verify` for every replica |
| `verdict.json`, `verdict.txt` | the evaluator's verdict, with the SHA-256 of each input and, as `soaked`, `binaries.json` |
| `work/logs/` | every node lifetime's log, the producer's and the reader's |

The data directories live on tmpfs inside the run's mount namespace and go
with it; what the soak needs from them, the segment verification, is taken
before the run ends.

## What to attach to #727

The host (CPU, memory, kernel, distribution), the release the run used (the
tag and the archive's SHA-256, from `binaries.json`), and the run directory
without `work/` except `work/logs/` and without `release/`, compressed, with
`verdict.txt` quoted in the comment. Only a run with `--release` of the
release being gated, whose `verdict.json` names that tag under `soaked`, is
the gate's evidence; a run of binaries built from source is not.

The verdicts of the soaks run so far are in
[`benchmarks/soak/results`](https://github.com/allamiro/vtop-engine/tree/main/benchmarks/soak/results).
No release has passed the 7-day soak yet.

## Not covered

- One range and one producer. Nothing here speaks to many ranges, range
  splits, or competing producers.
- The clock is stepped at a restart (the node starts into a skewed clock), not
  under a running process.
- A disk is filled, not failed: `fsync` errors are scenario 05b's.
- The meta-plane check is sampled every 30 s: two leaders of one Raft term
  that both lasted less than a sample would not be seen. Lease grants are not
  checked for linearizability: the soak records no lease or other
  control-plane operations, only the sampled lease state above, so the
  control-plane checks of the history checker (#728) do not run on it.
- Folding of old epochs, which a healthy week does not reach
  ([Feature level](#feature-level)).
- The trend limits of memory, open files and the data directories were chosen
  before any seven-day run existed; the first real run is what tells whether
  they are right.
- A leak that a restart gives back is not seen: comparing a node's processes
  by their peaks bounds the peak one reaches, and each restart starts it
  again. A node the faults rarely restart has fewer comparable processes than
  its profile's `trend_min_lifetimes` (default 8) and is judged within each of
  them, over its longest.

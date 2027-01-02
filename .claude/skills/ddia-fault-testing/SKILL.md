---
name: ddia-fault-testing
description: Design tests that exercise distributed-systems and crash faults in VTOP — deterministic storage-simulator crash sweeps, startup crash matrices, live chaos scenarios (kill -9, partitions, clock skew, disk full), and benchmark fault scenarios. Use when adding or fixing anything about durability, failover, replay, fencing, or recovery, and when deciding what evidence a safety claim needs.
---

# Fault testing

Book lens: chapter 1 (deliberately inducing faults keeps the fault-tolerance path exercised), chapter 8 (partial failure, unreliable networks, clocks, pauses), chapter 9 (consistency models are only meaningful if you can check them). Pick the cheapest layer that can fail for the right reason.

## The layers

| Layer | Use it for | Where |
|---|---|---|
| Deterministic simulation | Byte-level crash consistency: crash before op N, crash mid-write at byte K, op fails without crash | `crates/vtop-log/src/sim.rs` (`FaultPlan`), `crates/vtop-log/tests/sim_crash_sweep.rs`, `crates/vtop-log/tests/startup_crash_matrix.rs`; meta storage runs through the same `Env` seam |
| In-process integration | Cross-component logic, replica fencing, group commit, retention, replay | `crates/vtop-broker/tests/`, `tests/integration_*.rs`, `vtop-state` `test_battery.rs` + `pg_battery.rs` |
| Source matrix | One fault, all sources: what became of every line, against what is declared | `crates/vtop-cli/src/engine/tests/source_matrix.rs` |
| Generated histories | Orders nobody thought of: random or exhaustive sequences against an invariant, and the same sequences against the base | `crates/vtop-cli/src/archive_check/tests/histories.rs`, `crates/vtop-meta/tests/state_machine_matrix.rs`, `crates/vtop-node/src/wedged_range*` (real lease agents on simulated disks) |
| Interleavings | Hand-rolled locks and queues | `loom` model of the group commit, `--cfg vtop_loom` |
| Engine crash sweep | The real engine killed at every failpoint, then the archive compared with the source | `scripts/live-chaos/engine/run-sweep.sh`, `crates/vtop-cli/src/failpoints.rs` |
| Live chaos | Real processes, real sockets and signals: SIGKILL, partition, clock skew via LD_PRELOAD shim, disk full, fsync failure, membership change | `scripts/live-chaos/` (`lib.sh`, `run-all.sh`, `scenarios/NN-*.sh`), validated in `docs/LIVE_CHAOS_VALIDATION.md` |
| Histories of live runs | Every acknowledged record read back and compared; a control that puts an old bug back must be caught | `scripts/live-chaos/history/` (`check_history.py`, `reintroduce`) |
| Mixed versions | Old and new binaries over one directory, wire or cluster | `.github/workflows/compat.yml`, `scripts/compat/` |
| Operator drills | The written recovery steps, executed | `scripts/dr-drill/` |
| Soak | Leaks, retention and lag over hours | `benchmarks/soak/`, `scripts/live-chaos/soak/` |
| Benchmark faults | Cost under network shape more than correctness | `benchmarks/scenarios/`, netem/toxiproxy |

Prefer the simulator for anything about *what is on disk*; prefer live chaos for anything about *who thinks they are leader*. A model must use the comparison that ships, not a copy of it, and state its bounds ("no counterexample to depth 9", never "proved").

## Fault catalogue to draw from

Process: SIGKILL at each step, SIGTERM (not only SIGINT) against the engine binary with an upload in flight, long pause (SIGSTOP) of the *range leader* longer than its lease then resume under load (assert old-epoch writes are refused and nothing acked is lost). Hang is a fault: a peer that accepts the connection and never answers, a database that blackholes after failover; every await needs a deadline and a progress watchdog. Gray failures: a node that receives but cannot send, slow-but-alive replicas, one flaky link that bounces leadership. Source side: logrotate rename, copytruncate, truncation, inode reuse, retention overtaking the cursor. Sink side: store outage for N consecutive cycles *without* restart, then restart (tests failed-range recovery). Storage: torn write, lost un-fsynced directory entry, fsync error, ENOSPC, silent corruption of a byte. Network: partition (symmetric and asymmetric), one-way loss, delay beyond timeout, duplicate and reordered delivery. Time: wall-clock skew and step on a Raft voter **and on a lease-holding data node**, monotonic stall. Skew a lease holder in separate cases: *before* its first acquire/renew (the replicated deadline is shifted by the skew) and *after* a renewal (the replicated deadline is honest but the holder's local view is wrong). The metadata leader refuses a proposer whose clock is off by more than the bound, so assert takeover within the lease plus that bound, and that a node beyond it can neither acquire nor renew. In both cases assert no two holders believe they may write, and no repeated theft. Membership: grow, shrink, replace voter while leader is dead. Operator: wrong config, upgrade mid-flight, restart with the same dir, the wrong node named, a step run twice. Disks: replaced by an empty one, or by an older copy of itself, of a follower, of the leader, of a metadata node, and of most of them; then the next election.

## Writing the test

0. **State the system model in the test header:** crash-recovery processes, partially synchronous network, honest (non-Byzantine) nodes. Tag each invariant **safety** (nothing bad ever happens — check at every sampled instant) or **liveness** (something good eventually happens — bounded wait that reports the last observed state). Timers may affect liveness only: a scenario that makes timers wrong (skewed clock, long pause) must assert safety still holds *and* liveness returns once the fault is removed.
1. **State the invariant first**, in one line (e.g. "no acknowledged record is lost", "at most one broker accepts writes under epoch E", "source marker never ahead of VERIFIED").
2. **Make the fault land where the bug would be**: between two steps of the protocol, not around the whole operation. Sweep every operation index where cheap.
3. **Show it fails on the old code**, and then with each part of the fix taken out on its own. How, and where the evidence goes: `vtop-proving-a-fix`. A test that cannot fail reports green and is worse than none.
3a. **For source-to-archive pipelines run `vtopctl audit-coverage --check-storage` and `vtopctl scrub` after every fault**, repeated store outages with no restart included: per-source ranges tile with no gaps, and the objects behind them are there and intact (the bare audit reads the ledger only). Duplicates are tolerable, holes are not.
4. **Check the invariant by reading back**, not by trusting the system's own success report (end-to-end check: re-read the records, re-verify the checksums, compare epochs).
5. **Failure messages name the cause:** what was observed, how many times, what was expected. Not "timed out".
6. **Never weaken the assertion to pass** — fix the assertion with a stated reason or fix the code.
7. **Control nondeterminism:** seed the RNG, use the injected `Clock`/`Env`, log the seed on failure. For live scenarios, poll for a named condition with a bounded timeout rather than `sleep`; report the last observed state when it expires. Flaky = unproven; investigate, don't retry-until-green.
7a. **Show that the fault happened and the check ran.** Evidence from the victim (a refused call, a restart, a counter), the number of records compared, and a control run that the check must reject. A green scenario whose fault never landed is the commonest false proof.
8. **Sample, don't assume, for safety under concurrency**: simultaneous leaders is a violation; a legitimate win by a skewed node is not (scenario 07 draws this line).

## When adding a live scenario

Source `lib.sh`, validate env knobs with `require_integer_in_range`, keep shellcheck clean with the pinned CI invocation (see `vtop-contributing`), name it with the next `scenarios/NN-*.sh` number (`run-all.sh` discovers every `scenarios/*.sh`, so no registration edit is needed), and document the invariant and result in `docs/LIVE_CHAOS_VALIDATION.md`.

## Claims

A statement like "survives leader loss" needs: the scenario that proves it, the conditions (topology, durability mode, timers), and the known gaps in `docs/reference/limitations.md`. Do not claim more than the sweep covers.

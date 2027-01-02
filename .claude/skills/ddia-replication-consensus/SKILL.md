---
name: ddia-replication-consensus
description: Reason about replication, leases, fencing epochs, quorums, clocks, linearizability, and consensus in the VTOP cluster plane (vtop-meta Raft, vtop-broker replication, vtop-node lease agent/watcher/promotion). Use when changing or reviewing leader election, range leadership, promotion, replica truncation/repair, membership changes, or anything that depends on time or on "who is the leader".
---

# Replication, consensus, and time (cluster plane)

Ideas from DDIA part II (replication, transactions, the trouble with distributed systems, consistency and consensus), applied to the code. Design source: `docs/NATIVE_BROKER_ARCHITECTURE.md`; shipped limits: `docs/reference/limitations.md`; what was lost before and why: `docs/reference/data-safety-register.md`.

## Map

| Concern | Where |
|---|---|
| Replicated metadata (Raft, CAS generations, fencing epochs, exactly-once dedup table) | `crates/vtop-meta` (`state.rs`, `raft/`, `storage/`) |
| Placement over failure domains | `crates/vtop-meta/src/placement.rs` (weighted rendezvous) |
| Range lease acquire/renew/lose | `crates/vtop-node/src/lease_agent.rs`, `lease_watcher.rs`, `promotion.rs`; `lease_agent/used_epochs.rs` and `lease_agent/metadata_behind.rs` for metadata that was restored from an older copy |
| Broker refuses requests under a stale epoch | `crates/vtop-broker/src/fencing_epochs.rs`, `replication/` |
| Commit boundary / quorum ack | `crates/vtop-broker/src/committed_floor.rs`, `group_commit.rs` |
| What a replica keeps when histories differ | `crates/vtop-broker/src/{inherited,kept_dispute,lease_term}.rs` |
| What a mixed cluster may use | feature levels in `crates/vtop-meta/src/command.rs`, reports in `versions.rs` |

## Principles to apply

**Nodes cannot know; only a majority can decide.** A node that believes it is leader may have been paused, partitioned, or deposed. Truth is whatever a quorum agrees on, and a node must act on it, not on its own belief.

**Fencing beats timing.** A lease alone is unsafe: a process can stall (GC, VM pause, IO) past its expiry and then write. The defence is a monotonically increasing token (here the fencing epoch) that the *resource* checks and rejects when stale. `lease_agent.rs` is the model: safety rests on `fencing_epoch + 1` at acquisition, timers are only liveness tuning. Any new write path must check the epoch at the point of the write, not at the point of the decision.

**Offsets are not identities.** Two replicas reporting offset 90 need not hold the same record. Reconcile on `(epoch, start_offset)` history, not on high-water marks — the leader-epoch lesson `fencing_epochs.rs` already encodes. Truncation decisions need the first diverging epoch.

**Clocks lie.** Wall-clock time-of-day can jump or skew; only monotonic clocks measure durations on one machine, and Raft elections here are monotonic. But a deadline that travels *in the replicated log* cannot be monotonic — a reading from one machine means nothing on another. Range-lease deadlines are therefore proposer-stamped wall-clock instants (`issued_at_ms`, see the header of `crates/vtop-meta/src/command.rs`). Consequences to design for:
- Skew on a **proposer** has three failure directions. A fast-clocked candidate judges a live rival's lease expired and steals it repeatedly. A fast-clocked holder stamps its deadline in the future, so after it dies nobody can take over until the skew elapses. A slow-clocked holder stamps a deadline already in the past (or too short), so a correctly clocked contender acquires a higher epoch early while the holder still believes its lease is live. The epoch keeps all three *safe*; none is kept *live* or *prompt* by it.
- `issued_at_ms` is bounded: the metadata leader refuses a lease request whose clock is further off than `lease_skew_bound_ms` (a twentieth of the lease, at least 1 s, at most a tenth). Apply stays deterministic because the stamped value is data in the log. A new command that carries a time needs the same check before it is proposed.
- The replicated wall-clock deadline stays the authority for *when takeover is legal*; a holder must stand down no later than that deadline (minus margin) or it serves past the point a rival may legitimately take over. Use monotonic time only for **local elapsed budgets** (RPC deadlines, time since the last successful renew, how long a call has been blocked), and stand down at the earlier of the two views — never delay demotion because a local monotonic budget has not yet run out.
- `07-clock-skew.sh` skews a Raft voter only. A skewed **lease proposer** (data node) needs its own scenario; see `ddia-fault-testing` for the separate skew-before-renewal and skew-after-renewal cases.

**Quorum intersection.** For `n` replicas, write quorum `w` and read quorum `r` give overlap only if `w + r > n`, and even then sloppy quorums, concurrent writes, and partial failures break the guarantee. Prefer Raft's single linearizable log for metadata; do not reintroduce leaderless semantics on top of it casually.

**Linearizable reads cost a round trip.** `ReadFence` exists for that reason. If a read need not be linearizable, say so; if it must, route it through the fence.

**Offsets that leave the broker must come from the quorum-committed mark.** ListOffsets / high-water marks, committed cursors, receipts and lag metrics derived from the local `next_offset` or local commit can go backwards across failover (a promoted replica may reissue offsets the old leader handed out). Every path that reports a position needs the same gate fetch has while a promotion boundary is pending.

**The replica set must come from replicated state.** If each node derives its quorum size from its own config (leader + configured followers), a mixed-config window gives disjoint majorities and an acknowledged write can be overwritten. The range record holds it (`SetRangeReplicaSet`, one member per change), and a node whose configuration differs refuses to promote. Only a range with a recorded set is protected, so check the recorded set on every new path to leadership. An even replica count adds a larger majority and no extra fault tolerance; RF=2 tolerates zero faults.

**A write that returned "quorum miss" may still commit later.** Retries must be idempotent (producer sequence window). A replica restored from an older copy under the same identity silently forgets acks it gave — treat a restore as a new, empty replica identity. The code enforces this only in part (`docs/operate/lost-replica-disk.md`, `docs/reference/limitations.md`): for each rule that counts an answer, ask what an empty replica, a refilled one and one put back from an older copy answer. Restored *metadata* forgets too: it can grant an epoch a second time, so a candidate asks the replicas which epochs were used, and a node does not follow metadata older than its own epoch history.

**Decide first, destroy later.** A step that makes another replica cut, delete or overwrite comes after the decision that needs it, and the decision rests on what was read before that step. Not every fence cuts, but one that carries the candidate's epoch history can: a follower whose log departs from that history cuts it. Such a fence must not go out before the refusals that depend on the logs as they were. Otherwise a candidate that is refused afterwards has already destroyed the records it lacked, and the followers that were cut now agree with it. The same order holds on the operator's path: naming a replica by hand may waive a proof, never the order. The test is that a refused candidate leaves every other log byte for byte as it was.

**"Predates the question" is not "could not be asked".** In a rolling upgrade a member can answer that it does not know a request, or an upgraded follower can send you back to an old leader that does not. Work out what each pair of releases answers. Treating it as "not known" can leave every range without a leader for the length of the upgrade; treating a member that is down as "predates" skips the check.

**Split-brain safety catches must be asymmetric.** Any "stand down on seeing a rival" path decides by epoch comparison (higher wins). A symmetric rule makes both nodes stop. Test both orderings.

**Failover timing is a load decision.** Too-short leases turn GC/fsync/metadata-commit stalls into spurious failovers, and each failover adds fence + probe + marker traffic. Required margin: `lease - renew` must exceed worst-case metadata commit latency plus stall. `LeaseAgentConfig::validate()` refuses settings in which one lost round does not fit in the lease less twice the skew allowance, and warns when three renew intervals do not fit. Lease renewals share one Raft FIFO with cursor/heartbeat/segment traffic: measure renew-commit p99 under a cursor storm.

When you change that arithmetic, or add a call to a round, count what one lost round actually costs, from the START of the last good renewal round: the pause before the next round, plus the failed round's whole RPC budget, plus the retry pause - and make those true in the code, not just in the check. Four ways they were not (#566 and its review):
- Each call in a round was given the full renew interval: a slow read plus a hung renewal ran two intervals. Give a round one shared budget.
- That budget must cover EVERY network call the round makes, including a promotion's probe and transition report. The report alone retried five times with backoff, about 14 s against a 5 s round.
- The pause was measured from the END of the last round, so a slow successful round pushed the next one later. Start rounds a renew interval apart.
- Clock skew was not counted. A deadline is the proposer's clock plus the lease, and a rival's acquire is judged by the rival's clock, so a holder slow by the tolerated skew and a rival fast by it lose TWICE the allowance from the lease. Subtract that before checking that one lost round fits. Keep the allowance small enough for that to be possible: a quarter of the lease left the 15 s default only 7.5 s. #566 uses a twentieth, with a 1 s floor and a cap at a tenth, so the two-sided loss is at most a fifth of any lease.

A skew allowance bounds the residual error, it does not remove it: within the allowance the proposer's timestamp is kept, and the takeover moves by up to twice the allowance.

**A fence fails closed.** A conditional write that falls back to "unconditional" when the process holds no token re-opens the hole the fence closes: a token can go missing (evicted at a bound, released one step too early, as when FAILED was released before the REPLAY_REQUIRED written over it). Refuse a write you hold no token for. Bound only the tokens that are idle, never the ones for work in flight, and make an eviction queue entry identify the exact token it was queued for.

**A pause looks like a partition from outside and like nothing from inside.** After any blocking call, assume the lease may be gone; check the fence at the point of effect, and again after the call. A timed-out call means *unknown outcome*, not *did not happen* — a cancelled proposal can still commit, so every such path needs an idempotent request id or a read-back.

**Replication lag is user-visible.** Follower reads can return stale data, non-monotonic results, or out-of-order effects. Name which read guarantee (read-your-writes, monotonic, consistent prefix) each API offers.

**Exactly-once is idempotence plus dedup.** The metadata state machine's request-id dedup table (`DEDUP_CAPACITY`, travels in snapshots) and the producer sequence window in `crates/vtop-log` are the pattern: retries must be safe by construction. Check the dedup window is bounded and its overflow behaviour is explicit.

**CAP is narrow.** Do not label a component CP or AP. For each operation write what it does on an isolated minority node (wait, error, serve stale) and what it costs when nothing is wrong — linearizability is slow even without faults. Linearizability is a single-object recency guarantee; an invariant spanning several metadata records must be one command applied atomically in the state machine (generation CAS), not read-then-propose from a client. When a decision travels over a second channel (a metadata grant observed by a CLI, then sent to a data node), the receiver must validate the epoch/generation/applied-index that rides with it.

**Uniqueness, locks, leases, membership and atomic commit are one problem.** If a design builds one outside Raft (a file lock, a DB-row lease, a clock- or counter-minted id used as an arbiter), treat it as a consensus reimplementation and require a fencing token on every write.

**Atomic commit across nodes is expensive and blocking.** If a change needs cross-node atomicity, prefer a single-log decision (Raft proposal) over ad-hoc two-phase protocols; if a coordinator can fail between prepare and commit, in-doubt participants hold locks until it recovers.

## Review checklist

- [ ] For each state change: which node decides, who else can decide concurrently, and what stops the loser?
- [ ] Is every stale-leader write rejected by the **receiver** with an epoch check?
- [ ] What happens on: leader pause longer than the lease, partition isolating the leader, partition isolating a minority, both old and new leader alive, follower disk full or fsync failure (scenarios 05, 05b, 06, 09, 14)?
- [ ] Membership change: is a quorum of the old *and* new configuration required during transition (scenarios 01-03, 12)?
- [ ] Any *local* duration computed from `SystemTime`? Use a monotonic source. (Deadlines carried in the log are the documented exception — see "Clocks lie".)
- [ ] Snapshot / purge / reopen: does recovery invent log ids or state it never persisted (`meta.applied`, `meta.purged`, `meta.membership_log_id`)?
- [ ] For each write target, who rejects a stale token? (replica append: epoch equality; metadata: CAS + holder+epoch; offset commit: holder+epoch; batch-ledger rows: the claim generation in every UPDATE; object store: no conditional writes. A content-derived key is reused only after a strong verification; where that is not possible the batch goes under its attempt key, which no content protects: there the unique attempt name and the ledger row are the guard.)
- [ ] Is an unavailability trade-off acceptable and documented? Consistency vs availability under partition is a choice per operation, not a global label.

- [ ] Is anything cut, deleted or overwritten before the last check that could still refuse? Same question for the operator's override.
- [ ] An operator command that gives up records: does it refuse while a leader holds the range, ask every replica of the recorded set, compare histories and not only offsets, say "at least" about the loss, and bind the acceptance to what was shown?
- [ ] A runbook that puts a backup in place: is the current directory copied aside first, and does each step say what to do when it does not work?

## Evidence to ask for

A new safety claim needs a scenario in `scripts/live-chaos/scenarios/` or a deterministic sim test (see `ddia-fault-testing`), plus a line in `docs/LIVE_CHAOS_VALIDATION.md`. "It worked in the lab" is not a proof of fencing.

# VTOP vs Kafka vs LinkedIn Northguard/Xinfra

An honest positioning document: where VTOP is genuinely ahead, where it is
behind, and which roadmap item closes each gap. Claims about VTOP are grounded
in this repository; claims about Kafka reflect Apache Kafka with KRaft; claims
about Northguard/Xinfra come from LinkedIn's public materials (their system is
closed source, so that comparison is necessarily against what they have
published, not against their code).

VTOP is a **prototype / reference implementation** (0.x releases). This
document compares architectures and guarantees, not production mileage —
Kafka and Northguard both carry years of at-scale operation that no design
argument substitutes for.

## The one-paragraph version

VTOP's bet is **evidence over convention**: every durability, repair, tiering,
and (since #223) leadership-transition claim is backed by something a third
party can re-verify — content roots, sealed segments, byte-exact offline
verification, commit-ordered proofs — enforced by a deterministic metadata
state machine with strictly monotonic fencing epochs. Kafka's bet is ecosystem
and operational maturity; Northguard's bet is decentralized metadata and
range-based scale within LinkedIn. VTOP shares Northguard's range/segment data
model and Kafka's log semantics, and aims to beat both on *provability* while
using a wire-compatibility gateway (#225) to avoid fighting Kafka's ecosystem
head-on.

## VTOP vs Apache Kafka

### Where VTOP is ahead

| Area | VTOP | Kafka |
|---|---|---|
| Leader election safety | Leadership is a metadata **lease**; acquisition mints `fencing_epoch + 1` through a linearizable Raft proposal, so the old leader is fenced **by construction**. There is no unclean-election knob to misconfigure: once every data node judges lineage and metadata is at feature level 8, the only way to promote without proof is an explicit, single-use operator command that is recorded in the transition chain (`vtopctl node promote-unproven`, #636), for a range whose lineage cannot be proven - for example records that predate the epoch journal, or journals lost, on every replica (see PRODUCTION_HA.md). Below the lineage-verdict level (6), and from a data node on an older release, promotion reports carry no verdicts and their answers are counted by offset, as before #577. | ISR-based election; `unclean.leader.election.enable` exists and, when enabled (or mis-set), silently trades durability for availability. |
| End-to-end verifiability | Content roots per segment; sealed artifacts verified **offline and byte-exactly** (`vtopctl segment verify`); repair, retirement, and tiering commit only after **evidence** (`CommitReplacementProof`, `CommitTierEvidence`) with verifier identity and epoch recorded. These are metadata-log commits — distinct from the archive protocol's *source-progress* commit ([VTOP_PROTOCOL_DRAFT.md §3, §13](VTOP_PROTOCOL_DRAFT.md#13-commit-rule)). On the archive path, verification is graded strong / backend-limited / disabled (§17), with strong the default and non-strong commit requiring explicit opt-out. | Checksums protect against corruption in flight/at rest, but there is no end-to-end, third-party-re-verifiable proof chain for replicas, repairs, or tiered copies. |
| Source-commit safety (archive path) | The commit rule ([§13](VTOP_PROTOCOL_DRAFT.md#13-commit-rule)): a Kafka offset / file cursor / spool position is never advanced until the object **and** its bound manifest are durably stored and verified; crash recovery is specified (§14) and replay never loses data. | `enable.auto.commit` and consumer-side offset management leave verify-before-commit discipline to each application. |
| Determinism and test rigor | Pure deterministic metadata state machine (no serde, hand-coded bounded codecs, golden byte vectors); crash sweeps drive the exact production byte paths at every write boundary; mutation testing in CI; deterministic fault harness plus a live-chaos suite of real processes (kill -9, disk-full, fsync-EIO, partitions, clock skew, live failover, co-location, admin authorization, replica replacement, restart-free candidate failover). | Strong integration test culture, but replay determinism and byte-exact snapshot equivalence are not design invariants, and crash-point sweeps of the storage engine are not part of CI. |
| Clock independence | Lease expiry is computed from data **in the replicated log** (`issued_at_ms` + duration), so every replica derives the same deadline. That timestamp comes from the proposing data node's clock, and the metadata leader refuses a lease request whose clock is further from its own than a twentieth of the lease (at least one second, except under a ten-second lease, where the cap of a tenth of the lease is lower and wins), so a node with a bad clock can neither steal a live lease nor push its own deadline out: it cannot acquire or renew at all, and the error names the skew. Within the bound the proposer's value is kept, so the lease agent's own comparisons against it stay in one clock domain, and the residual error either side can make is that bound — two nodes erring in opposite directions shorten a lease by twice it, which the lease agent's pacing validation counts. Skew affects liveness, never safety (fencing epochs). | Broker-side time is load-bearing in more places (log rolling, retention, transaction timeouts); safety does not depend on it, but the boundary is less explicit. |
| Failover that leaves evidence | Verified promotion establishes the committed boundary from a **quorum of replica disks** before a new leader serves, refuses when the candidate's own log is behind, and the arc ends (#240) with a signed leadership-transition statement. | High-water-mark handling on failover is correct post-KIP-101 but leaves no independently checkable record of what a transition decided. |
| Supply chain | Releases ship SBOM, provenance attestations, cosign-signed images and binaries, checksums; `--locked` builds. | Distribution-dependent; upstream Apache releases are signed but SBOM/provenance are not first-class. |

### Where VTOP is behind — and what closes it

| Gap | Honest state | Closing item |
|---|---|---|
| Epoch-qualified truncation (KIP-101/KIP-279) | Largely closed in v0.2.0: per-replica epoch history, bounded divergence truncation, fence-and-read reconciliation. The §5.4.1-style election restriction shipped in v0.4.0 (`promotion.rs`, per-voter form). The §5.4.2 rule — a new leader publishes its high-water mark only through a quorum-acked marker of its own epoch, so a published mark never regresses — is implemented on `main` for v0.5.0 (`publish_boundary_marker`, driven from the lease publisher; scenarios 09 and 14 assert the non-regression). The remaining piece is the signed leadership-transition record. | #240 remainder |
| Transactions / EOS | Kafka has cross-partition transactions and exactly-once streams. VTOP has producer idempotency (epoch + sequence dedup) — enough for exactly-once produce per range, no cross-range transactions. | Not scheduled; deliberate scope cut for now |
| Consumer-group sophistication | Kafka has incremental cooperative rebalancing, static membership, regex subscriptions. VTOP has groups, cursors-in-metadata, heartbeats, and assignment — the minimum honest core. | Not scheduled |
| Ecosystem | Clients in every language, Connect, Streams, MirrorMaker, ksqlDB, decades of operational tooling. VTOP has `vtopctl`, dashboards-as-code, and a Kafka wire-compatibility gateway (#225) that stock librdkafka clients produce to and consume from; it is measured slower than Apache Kafka ([benchmarks/kafka-comparison.md](benchmarks/kafka-comparison.md)), and a Kafka client follows a VTOP failover with no restart and no configuration change when the nodes are candidates (#751). With release binaries and the chart's 15 s lease, on one GitHub-hosted runner with every process on it: producers resumed 12.5 s to 15.9 s after a leader kill, in the split and the co-located `vtop-node node` shape, with every acknowledged record read back once and in order (live-chaos scenarios 27, 28, 30 and 31); a consumer group read on 13.0 s to 14.4 s after it, from its committed offset, so what it consumed after its last commit was delivered again (at least once, scenario 33); and a leader paused past its lease acknowledged nothing and refused by name when resumed (scenario 32) ([details](LIVE_CHAOS_VALIDATION.md#release-binaries-and-the-charts-lease)). Not shown: a second host class (#737), or a group's membership carried across a failover (its members rejoin). | #225 shipped the gateway; the failover is #751 (v0.11.0), and the release-binary measurements are `kafka-failover-release.yml` |
| Scale features | Quotas, throttled reassignment, multi-tenancy, tiered storage at scale, thousands-of-partition operations. | Not scheduled. The benchmark issues once named here (#92, #98, #130) are closed |

### Measured

The rows above compare guarantees. Speed is measured separately, with the
same Kafka client against both systems on the same host:
[`benchmarks/kafka-comparison.md`](benchmarks/kafka-comparison.md) (phase 1 of
#595: produce throughput and latency, consume throughput, profile `defaults`,
single-host laptop numbers). Every measured number there (tables, charts,
ratios) is generated from a committed CSV, and its stated conditions
(machine, limits, images, commit, matrix) from the run's committed
`environment.json`; read it with those conditions, including that under
`defaults` a Kafka acknowledgement does not wait for an fsync and a VTOP
quorum acknowledgement does.

Failover under load is in
[`benchmarks/kafka-failover.md`](benchmarks/kafka-failover.md) (#597). Its
first finding was a gap, not a number: when it was run, a Kafka client could
not follow a VTOP failover, because the gateway was refused on the candidate
nodes that fail over in place, so VTOP's failover there is measured through
its native client and labelled as a different client path. That gap is closed
(#751) and the run has not been repeated through a Kafka client; what a Kafka
client sees is measured separately, in live-chaos scenarios 27, 28 and 30 to 33:
with release binaries and the chart's 15 s lease, on one GitHub-hosted runner
(2 vCPUs, every process on one host), producers resumed 12.5 s to 15.9 s after a
leader kill, in the split and the co-located shape, and a consumer group read on
13.0 s to 14.4 s after it, with nearly empty ranges. From v0.13.0
[each GiB a range holds adds](LIVE_CHAOS_VALIDATION.md#the-time-grows-with-the-retained-range)
about 3 s (1 KiB records) to 8 s (100-byte records) on a 4-vCPU runner, and
twice that before.
The failover times are from one host class and a different client path,
so they are not comparable with that report's numbers.

Moving data to object storage, the engine's own job, is measured against other
tools, and each report states where VTOP is behind, level and ahead:

- [the comparison summary](benchmarks/comparison-summary.md), with the fairness
  rules and the limits, over every report below;
- a Kafka topic to object storage, against Vector and Kafka Connect (#746):
  [drain](benchmarks/archive-comparison-drain.md),
  [live](benchmarks/archive-comparison-live.md),
  [kills on the store's requests](benchmarks/archive-comparison-store-kills.md),
  [kills at a seeded time](benchmarks/archive-comparison-time-kills-fault.md)
  and [a corrupted read-back](benchmarks/archive-comparison-readback.md);
- files and a syslog spool to object storage, against Vector and Fluent Bit
  (#748): the [drain](benchmarks/spool-comparison-drain.md) of both, and, with
  files only, [crashes](benchmarks/spool-comparison-crash.md) and
  [rotation](benchmarks/spool-comparison-rotation.md);
- an upload over a shaped link, against aws-cli, rclone and s5cmd (#747):
  [the link comparison](benchmarks/link-comparison.md), one repetition of each
  cell, host class `hosted`.

None of these runs has been reviewed by the maintainers of the other tools.

## VTOP vs LinkedIn Northguard/Xinfra

Northguard is LinkedIn's closed-source log storage successor to Kafka;
Xinfra is their virtualized pub/sub layer over both. Public materials
describe range-based sharding with dynamic splits, segment-oriented storage,
decentralized/sharded metadata, spread placement, and self-balancing.

### Where the designs agree

VTOP's data model is the same family: **key-range shards** (not fixed
partitions) with lineage across splits (`RangeLineage`, parent links),
segment-based storage with generations, and deterministic weighted-rendezvous
placement over failure domains. This is convergent evolution on the same
Kafka pain points: fixed partitioning, coupled metadata, opaque rebalancing.

### Where VTOP is ahead (of what they have published)

- **Open source.** Northguard is internal to LinkedIn; every claim here can be
  read, audited, and re-verified in this repository.
- **Evidence chain.** Nothing published about Northguard claims third-party
  re-verifiable proofs for repair, tiering, or leadership transitions;
  VTOP treats them as first-class records in the metadata log.
- **No unclean path by configuration.** Northguard's published material
  describes strong consistency; VTOP additionally makes the fencing argument
  mechanical: epochs are minted by a linearizable state machine whose golden
  vectors and crash sweeps are in CI. The one unproven path is an explicit,
  audited, single-use operator command for a range whose lineage cannot be
  proven, such as records that predate the epoch journal, or journals lost,
  on every replica (#636; needs metadata feature level 8, see
  PRODUCTION_HA.md). It is never a setting.
- **Auditable size.** A small, deterministic core that one person can read is
  a feature; it is also, honestly, a consequence of being early.

### Where VTOP is behind — and what closes it

| Gap | Honest state | Closing item |
|---|---|---|
| Metadata scale-out | Northguard shards metadata so no central group is a bottleneck. VTOP runs **one** metadata Raft group; saturation characteristics are researched (`METADATA_SATURATION_RESEARCH.md`) but sharding is not built. | Not scheduled (no open issue); the research doc is the seed |
| Live range splitting / self-balancing | VTOP models lineage and placement but does not yet split ranges under load or self-balance placements live. | Not scheduled (no open issue); the placement plane (#180/#181) is the foundation |
| Virtualization / migration layer | Xinfra gives LinkedIn topic virtualization and transparent migration between backends. VTOP has nothing equivalent; #225's gateway is the nearest analog (protocol-level rather than address-level). | Not scheduled |
| Production mileage | Northguard runs LinkedIn-scale traffic (trillions of records/day, per their materials). VTOP's scale story is a benchmark plan, not a track record. | The 72-hour engine soak passed on v0.12.0-rc.3 (#726). The 7-day cluster soak failed on v0.12.0-rc.4 and is to be run again (#727). A 30-day pilot deployment (#738) has not started |
| Multi-tenancy | Published Northguard material emphasizes tenant isolation. VTOP is single-tenant today (one principal per range in the authorizer). | Identity layer landed with #238 (v0.2.0); per-tenant principals on top of it are the remaining work |

## What "better" means here, concretely

The strategy is not to out-Kafka Kafka or out-scale Northguard this year. It
is to be the system whose **claims are checkable**:

1. **Close the correctness gaps the incumbents already closed** — #239
   (epoch propagation) and admin authorization (#238) landed in v0.2.0; the
   #240 remainder is down to the signed transition record — the election
   restriction itself is implemented and ships in v0.4.0 — so the gap that
   remains is named rather than asserted away.
2. **Keep the evidence advantage** — every new mechanism (repair, tiering,
   failover) lands with proofs and offline verification, which neither Kafka
   nor Northguard's public material offers.
3. **Borrow the ecosystem instead of fighting it** — #225 speaks Kafka's wire
   protocol so existing clients work, the way Northguard hides behind Xinfra
   rather than migrating every producer.
4. **Stay honest in public** — gaps live in the issue tracker and in module
   docs (`promotion.rs` names its own limitations), not in a footnote. This
   document is part of that: when a row above stops being true, change it.

*Related reading: [`VTOP_PROTOCOL_DRAFT.md`](VTOP_PROTOCOL_DRAFT.md) (the
normative archive protocol: commit rule §13, verification semantics §17),
`ARCHITECTURE.md`, `NATIVE_BROKER_ARCHITECTURE.md`, `LIVE_CHAOS_VALIDATION.md`,
`PRODUCTION_HA.md` (§19 Known limitations), and the roadmap issue #243.*

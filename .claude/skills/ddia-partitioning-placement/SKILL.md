---
name: ddia-partitioning-placement
description: Review partitioning, key ranges, range splits, replica placement, rebalancing, and request routing in VTOP (vtop-meta ranges/placement, vtop-log key ranges, the Kafka gateway's partition view, Helm replica counts). Use when touching SplitRange, routing hashes, topic/partition counts exposed to Kafka clients, placement, rebalance intents, or metadata indexes.
---

# Partitioning, placement, and routing

Book lens: chapter 6 (partitioning by key range vs hash, skew and hot spots, secondary indexes, rebalancing, request routing), plus the placement half of chapter 5. Where to look: `crates/vtop-meta/src/{placement,state,keys}.rs` (ranges, split, rebalance intents), `crates/vtop-log/src/types.rs` (`KeyRange`, `RangeLineage`), `crates/vtop-kafka` (partition view shown to Kafka clients), `docs/NATIVE_BROKER_ARCHITECTURE.md`, `helm/vtop/templates/_helpers.tpl` (replica-count validation).

## Principles

1. **Hot spots.** Time-first keys make one hot partition; leading with tenant/source and hashing the prefix spreads load. One hot *key* still lands in one range and splitting cannot spread it. App-level salting needs read fan-in and a record of which keys are salted — decide before it is needed.
2. **Hash mod N is a trap.** Kafka clients map key to partition by hash modulo the partition count. If a range split changes the partition count the gateway exposes, many keys remap (not necessarily all) and per-key order breaks across the change. A VTOP-side `topic_epoch` is **not** advertised in Kafka Metadata, so bumping it does nothing for a keyed client. Either keep the Kafka-visible partition set stable (never present a child range as a new partition index) or make the change client-visible: an explicit, documented repartitioning — for example a new topic name — with a migration path, and a statement that per-key order holds only within one partition count.
3. **Pin the routing hash.** Use a process- and version-stable hash (never a language builtin), with golden test vectors, and record its id on the topic. Changing it is a data migration. As of this writing there is no **record-key** routing hash and `KeyRange::contains` has no caller (the group-coordinator mapping `coordinator_partition_index` in `crates/vtop-kafka/src/gateway.rs` hashes group names to partitions, which is a different use) — define the record-key routing hash, with golden vectors, before the data plane honours a split.
4. **A split is only real when the data plane obeys the seal.** The barrier must equal the quorum-committed high-water mark *at the instant appends are fenced*, and the seal must stop produce atomically (epoch bump or an observed seal flag). Committing `SplitRange` in metadata while `check_range` keeps accepting produce on the parent is a metadata-only split.
5. **Secondary indexes.** Name-to-id indexes (`TopicByName`, `GroupByName`) are atomic and global only because one Raft apply writes both. Sharding the metadata plane turns them into term-partitioned indexes (async or 2PC). Decide that before sharding. A full scan inside `apply` (e.g. a cursor scan during split) signals a missing index keyed the other way (the cursor scan in `split_range` is a known, accepted one).
6. **Rebalancing.** Many small units moved whole (segments) is the right model. Cap concurrent moves cluster-wide, not just per segment. Never couple automatic rebalance to automatic failure detection — an overloaded node judged dead triggers a cascade. Keep operator confirmation. Moves are add-before-retire with a failure-domain check.
7. **Replica placement is a safety input.** Quorum size must come from replicated state (see `ddia-replication-consensus`). Even replica counts add no fault tolerance; RF=2 tolerates zero faults. Helm refuses an even number of replicated data nodes, as it does for metadata voters.
8. **Request routing.** Every router must learn changes (readiness-gated Services + Kafka metadata). A "wrong node / range moved" answer must be retryable, distinct from "bad request", and carry a refresh hint — a non-retryable `Fenced` with no current epoch strands native clients after every failover.
9. **Scatter/gather.** Any cross-range read (topic enumeration, coordinator lookups) is tail-latency amplified. Bound the fan-out and the deadlines.
10. **No source fleet on one topic.** The Kafka source reads with `assign()`, so there is no group rebalance to divide partitions or to fence a second engine: two engines on one topic are unsupported. A change to `subscribe` would bring revocation with batches in flight, and needs its own design.
11. **Cross-range order is not provided.** Per-range order only. Any feature relying on causal order across ranges (offsets vs data, group vs partition) must carry explicit references.

## Checklist

- [ ] Which key does this partition by, and what is the worst skew (one tenant, one source, one hot key)?
- [ ] Does the change alter any count or mapping a Kafka client can observe?
- [ ] Is the hash/ordering function versioned and golden-tested?
- [ ] What does the data plane do between "seal committed in metadata" and "children serve"?
- [ ] Who learns about the change and what does a stale router get back?
- [ ] Is there a cap on concurrent moves, and is automatic movement decoupled from failure detection?

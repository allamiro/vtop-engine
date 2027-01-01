# ADR-0001: VTOP-native distributed telemetry log

- Status: accepted direction; implementation is staged
- Date: 2026-07-19
- Decision owners: VTOP maintainers
- Scope: evolution from verified telemetry archiver to native broker

## 1. Decision

VTOP will own its durable log, broker protocol, cluster metadata, replication,
placement, consumer progress, repair, and retirement rules. Kafka remains an
optional edge adapter. PostgreSQL and object storage remain optional archive
and tier integrations. None of them is a correctness dependency of the native
broker.

The existing verified telemetry pipeline is preserved. Its invariant:

```text
SOURCE_COMMITTED is forbidden until VERIFIED is true
```

becomes the foundation for these broker-level invariants:

1. A producer acknowledgement is returned only after the requested durability
   condition is satisfied.
2. Consumers never observe records above the committed high-water mark.
3. A sealed segment is immutable.
4. A stale leader cannot append, commit, retire, or repair after losing its
   fencing epoch.
5. A replica, local segment, or tier copy cannot be retired until a replacement
   with the expected identity and authenticated content root has been verified
   and that transition has been durably committed.
6. Consumer progress remains monotonic and durable across failover,
   reassignment, range split, and range merge.
7. Corruption is detectable from immutable segment bytes and authenticated
   evidence without trusting mutable broker metadata.
8. A published high-water mark never regresses: a new leader raises it only
   through an entry of its own fencing epoch that a quorum durably holds,
   never by counting what earlier epochs left on other replicas (Raft
   §5.4.2, #240).

This ADR defines the target and the review boundaries. It does not claim that
the first storage slice already implements clustering or proof-carrying
segments.

## 2. Repository audit

### 2.1 Assets to preserve

| Existing component | Exact code reference | Native-broker use |
|---|---|---|
| Verify-before-commit state machine | `crates/vtop-core/src/state_machine.rs:17-149` | Preserve as the archive/tiering lifecycle; reuse its guarded-transition pattern for native metadata commands. |
| Redundant durable invariant | `crates/vtop-state/migrations/postgres/0001_state_store.sql:3-56`, `crates/vtop-state/src/sqlite_store.rs::update_batch_state`, `crates/vtop-state/src/pg_store.rs::update_batch_state` | Preserve defense in depth. Native metadata obtains the same protection through one deterministic replicated state machine rather than SQL triggers. |
| Source commit gate | `crates/vtop-adapters/src/base.rs:62-158`, `crates/vtop-cli/src/engine.rs::commit_verified` | Kafka, file, and spool stay edge sources. Their progress remains gated by archive verification. |
| Stored-byte verification | `crates/vtop-upload/src/base.rs:86-169`, `crates/vtop-upload/src/base.rs:295-367` | Split verification from deletion. Reuse bounded stored-byte verification behind a native `TierStore` adapter. |
| Recovery re-verification | `crates/vtop-cli/src/engine.rs::storage_still_verified`, `crates/vtop-cli/src/engine.rs::recover` | Basis for tier-copy validation and repair, with segment identity, generation, epoch, and root added. |
| Authenticated archive manifests | `crates/vtop-core/src/manifest.rs::ManifestMacKey`, `VtopManifest::verify_authentication` | Compatibility format for archived batches. Native segment proofs require a separate versioned schema and cluster-authorized commit statement. |
| Adaptive batching | `crates/vtop-core/src/batch.rs::BatchLimits`, `AdaptiveBatcher` | Reuse policy ideas, not the in-memory `Vec<Vec<u8>>` storage representation. |
| Backend behavioral tests | `crates/vtop-state/src/test_battery.rs`, `tests/integration_replay.rs`, `tests/integration_state_recovery.rs` | Pattern for conformance suites over consensus, disk, clock, transport, and tier-store traits. |
| Property and fuzz testing | `crates/vtop-core/tests/prop_state_machine.rs`, `prop_framing.rs`, `fuzz/fuzz_targets` | Extend to segment decoding, recovery, lineage, metadata transitions, and protocol frames. |

The archive pipeline already verifies the actual stored object and manifest,
persists `VERIFIED`, and only then advances source progress. On restart it
re-downloads and authenticates the manifest and re-verifies stored content
before retrying the source commit. This behavior must not be weakened or
replaced by broker acknowledgements.

### 2.2 Coupling to remove or contain

| Finding | Exact code reference | Correction |
|---|---|---|
| Core source identity is a closed Kafka/file/spool enum. | `crates/vtop-core/src/types.rs:16-52` | Keep it for archive compatibility. Introduce native topic/range/segment identities in protocol types rather than adding broker state to `SourceType`. |
| Core progress embeds Kafka partition and consumer-group details. | `crates/vtop-core/src/types.rs:189-259` | Keep `ProgressMarker` for edge ingestion. Native consumers use lineage-aware cursors and durable group checkpoints. |
| Source reads materialize record bodies in memory. | `crates/vtop-adapters/src/base.rs:19-35` | Adapters feed bounded append groups into the native broker or legacy archive path. Native storage writes record bodies once. |
| Archive ownership uses owner strings, host-clock leases, and an optional shared SQL store. | `crates/vtop-state/src/store.rs:109-138` | Do not promote this to cluster leadership. Native authority is a committed metadata term/epoch checked at every mutation boundary. |
| Object deletion is exposed directly on the backend trait. | `crates/vtop-upload/src/base.rs:351-352` | Broker code receives no raw delete capability. A verified-retirement coordinator alone may invoke a private delete operation after a committed proof. |
| Existing HA documents treat Kafka groups and PostgreSQL as the coordinator. | `docs/PRODUCTION_HA.md` | That document describes HA for the legacy archiver only. It is not the native-broker architecture. |
| Existing protocol draft is object-transfer oriented. | `docs/VTOP_PROTOCOL_DRAFT.md` | Retain it as the archive profile. Define native produce/fetch/replication as a separate versioned protocol. |

### 2.3 Review of the first `vtop-log` slice

This review describes the first slice (segment format v1) as of this ADR's
date, and is kept as the record of what that slice lacked. Segment format v2
(§6.3; `SegmentManifestV2` in `crates/vtop-log/src/types.rs`) has since added
a chunk-verifiable BLAKE3 tree, a committed high-water mark, the sealing node
and fencing epoch, an optional commit statement, and replica and tier
evidence. v1 is still the default writer (`segment_format`, default `v1`).

The first slice established useful local primitives: bounded frames,
checksums, single-write record bodies, idempotent producer sequences, sparse
indexes, active/sealed files, a committed read boundary, and strict recovery
of torn versus corrupt frames.

It was not yet a proof-carrying or cluster-safe segment implementation:

- `SegmentManifest::blake3_root` is one linear digest, not a chunk-verifiable
  BLAKE3 tree.
- The manifest has no segment generation, leader fencing epoch, producer epoch,
  committed high-water mark, authenticated commit statement, replica evidence,
  or tier evidence.
- `SegmentCursor` binds an offset but not the complete split/merge traversal
  evidence needed to resume after topology evolution.
- `vtop-log` combines protocol types, codec, and concrete filesystem behavior;
  deterministic disk and fault simulation need narrow seams before replication.
- The audit found that recovery originally treated every complete frame as
  committed, which could promote a buffered tail after restart. The first
  slice now persists a checksummed local commit boundary after `sync_data`,
  recovers only through that boundary, and truncates any surviving tail.
- Sealing now durably advances that local boundary before publishing the
  immutable segment. This is local durability only, not a quorum commit proof.
- `StartupCatalog` now performs read-only discovery, validates committed active
  prefixes and sealed bytes, and quarantines ambiguous local artifacts without
  selecting a winner. Directory ownership/locking, concurrent producers,
  injectable disk/clock/RNG seams, bounded queues, backpressure, crash-point
  injection, property tests, fuzzing, and native storage benchmarks remain
  future work. The real-filesystem `startup_crash_matrix` already freezes the
  safe startup decision for observable create, commit, and seal publication
  states without pretending to simulate kernel durability.

These are staging gaps, not reasons to discard the slice. The first merge must
keep the committed-boundary regression tests and accurately label all
unimplemented guarantees.

### 2.4 Native local protocol slice

The next implementation slice adds `vtop-protocol` and `vtop-broker` without
adding Kafka, a database, object storage, or consensus to either dependency
graph. The wire codec uses a fixed header plus bounded length-delimited payload,
negotiated frame/record ceilings, BLAKE3 frame checksums, centralized range
identity, request/stream IDs, explicit fencing epochs, producer epochs, and
byte-window updates. It preflights encoded sizes and rejects oversized lengths
before allocating their declared payload.

The local broker accepts `LocalFsync` or `Quorum` produce requests, persists a
newer producer epoch before appending, derives a v1 storage namespace from
`(producer_id, producer_epoch)`, and acknowledges only after the requested
durability barrier completes. Fetch delegates to the segment's committed
high-water mark (or the quorum high-water mark when replication is configured).
The TLS server is TLS-1.3-only, requires client certificates, requires an
explicit VTOP-owned `SessionAuthorizer`, and bounds sessions and global request
work with semaphores and per-session fetch-response byte credit. A producer
request's producer ID must equal the authenticated session principal ID, so one
trusted producer cannot advance another producer's durable fencing epoch.

`MemoryBudgetConfig` / `MemoryBudgetPool` add explicit byte ceilings for
per-producer connections, per-consumer connections, per-append-shard occupancy,
the broker process, per-replication-follower inflight bytes, catch-up /
retransmission buffers, and fetch-response queues. Oversized records are
rejected against `max_record_bytes` before expensive allocation. When a ceiling
is hit the broker takes exactly one documented overload action — primarily
retryable `Overloaded` (never a silent drop of accepted work); slow consumers
may also enter a read-pause until `WindowUpdate` restores send credit.
Process-local metrics expose reserved/used bytes, queue depth, rejections by
reason, and backpressure time. Weighted fairness across subsystems and soak
numbers remain follow-ups (see issues #187, #98).

When `GroupCommitConfig` is attached to `LocalBroker`, concurrent producer
sessions share one append + local durability / quorum cycle per sealed commit
group. The coordinator seals on the first of `max_delay`, `max_records`,
`max_bytes`, or `max_pending_requests`; admits requests FIFO with remainder
deferred to the next group (no silent drops); and exposes per-commit metrics
for records/bytes/requests, sync duration, queue wait, and flush reason. Each
request is acknowledged only after its records are included in a successful
group barrier. A group's leader flushes one group and hands the lead to the
next waiting request, so every member is answered as soon as its own group's
barrier is done; on a replicated range it hands the lead on as soon as its
group is appended and its turn to replicate has come, so the next group's
local append overlaps its replication, with the replication rounds still one
at a time in offset order and at most two groups in flight; a group never
mixes durabilities; and a group the log
refuses whole for something one member caused (a sequence, fencing or size
refusal, all judged before a byte is written) is re-run request by request,
keeping the producer-epoch admissions the group's first pass made, so only
that member fails (#752). A leader whose flush panics, or returns
fewer answers than its group has members, still answers every member left
without one (a retryable storage error: whether its records were appended is
unknown) and still passes the lead, so one failed group cannot stall the
range. Weighted fair scheduling and soak deltas
remain follow-ups (see issues #185, #92, #98).

This remains a library slice by default. It does not provide an operator
daemon/config surface, replicated metadata ownership of replica sets, consumer
groups beyond the stage-7 checkpoint slice, or sealed-segment repair/retirement.
Its configured range fencing epoch rejects mismatched requests; when wired to a
metadata lease view (`MetaFencingEpoch`), grants and releases fence stale
leaseholders. `Durability::Quorum` is backed by a `ReplicaSet`: the leader fans
appends to followers, advances a cluster committed high-water mark only after
majority local durability, propagates that mark, and caps fetch visibility at
the quorum point. The deterministic in-process `ReplicaSet` remains the test
harness backend; production wiring uses persistent mTLS leader→follower streams
(`NetworkedReplicaSet`) with pipelined batches, per-follower outstanding-batch
and byte windows, durable-offset acks, reconnect, and a bounded retransmission
buffer for basic catch-up. Full sealed-segment transfer and soak numbers remain
follow-ups. Producer epoch identity becomes an explicit record-frame field in
segment v2; v1 remains byte-compatible and uses the deterministic namespace
described above.

## 3. System boundaries

The eventual workspace boundary is:

```text
vtop-protocol  identities, wire envelopes, cursors, manifests, proofs
vtop-storage   segment codec, local store traits, recovery, indexes
vtop-broker    produce/fetch sessions, admission, high-water marks
vtop-metadata  deterministic metadata commands/state machine
vtop-consensus narrow VTOP-owned consensus interface; openraft adapter
vtop-replica   leader/follower replication and repair
vtop-tier      verified upload, restore, retirement orchestration
vtop-adapters  optional Kafka/file/syslog edge ingestion
```

The first PR may keep a smaller `vtop-log` crate while the API settles. It must
not add placeholder crates merely to match this list.

### 3.1 Dependency policy

- Tokio is the asynchronous runtime behind VTOP interfaces.
- `openraft` may implement consensus mechanics and membership changes behind
  `Consensus`, but its public types do not cross VTOP crate or wire boundaries.
- BLAKE3 supplies record, chunk, tree, and segment integrity.
- `foca` is deferred until measured membership scale requires SWIM-style
  dissemination. Raft membership remains authoritative.
- `madsim`, or a runtime-neutral equivalent, is adopted only if disk, network,
  clock, restart, RNG, and corruption behavior can all be controlled.
- Framed TCP with TLS is the initial peer and client transport. QUIC requires a
  benchmark demonstrating an operational or performance benefit.
- Buffered file I/O and `fdatasync`/`sync_data` are the baseline. Direct I/O and
  `io_uring` are optional measured implementations of the same storage trait.
- RocksDB, ZooKeeper, MySQL, Vitess, Couchbase, Kafka, PostgreSQL, and S3 are not
  mandatory native-broker dependencies.

Rejected: using Kafka groups, PostgreSQL leases, or S3 as the native control
plane would deliver a new archive deployment topology, not a VTOP-native
broker. It would also make fencing and availability depend on external
systems with different failure models.

## 4. Deployment architecture

### 4.1 Single-node milestone

```mermaid
flowchart LR
  P[Producer] -->|framed produce| B[Local broker]
  B --> A[Active segment]
  A -->|commit boundary| C[(Commit marker)]
  A -->|seal| S[Immutable segment]
  S --> M[Manifest and chunk tree]
  B -->|committed records only| U[Consumer]
  S -. optional .-> T[Verified archive/tier pipeline]
```

The first executable milestone is one process, one local durable log, one
range per topic, and local produce/fetch. No Raft, replication, membership,
placement, or consumer groups are implied.

### 4.2 Initial three-node cluster

```mermaid
flowchart TB
  subgraph Metadata[One three-node metadata Raft group]
    M1[Metadata 1] --- M2[Metadata 2] --- M3[Metadata 3]
  end
  P[Producer] --> L[Range leader]
  L --> R1[Replica broker 2]
  L --> R2[Replica broker 3]
  L --> C[Consumer]
  Metadata --> L
  Metadata --> R1
  Metadata --> R2
```

Metadata keys include a shard prefix from day one, but only one group exists.
Sharding is introduced only after profiling demonstrates a metadata hotspot.

Rejected: dozens or hundreds of initial Raft groups multiply elections,
snapshots, operational states, and simulation combinations before correctness
of one group is established.

## 5. Data and storage model

```text
topic -> topic epoch -> buddy-aligned key range -> range generation
      -> ordered segment generations -> logical record offsets
```

- Topic names map to stable topic IDs. Re-creation increments `topic_epoch` so
  old cursors cannot attach to a different logical topic with the same name.
- A range covers a buddy-aligned prefix of a 64-bit routing hash. It has a
  stable range ID and a monotonically increasing generation.
- Split creates two children with one parent. Merge creates one child with two
  buddy parents. Lineage changes are committed metadata commands.
- A segment belongs to exactly one topic epoch and range generation. Its
  `segment_generation` is monotonic within that range generation.
- Record offsets are logical and monotonic within the lineage-defined stream;
  physical byte positions are reconstructible indexes, not consumer identity.
- Record bodies are written once to the active segment. Sparse indexes,
  producer tables, chunk trees, and manifests are reconstructible metadata.

Rejected: a second WAL duplicates the largest bytes and complicates proof
identity. If later measurements require a WAL, it must store references or
metadata rather than a second copy of record bodies.

### 5.1 Baseline local durability

The storage baseline separates three positions:

- `accepted`: bytes validated and written to the process/file cache;
- `local_durable`: record data passed `sync_data`, followed by a durable
  checksummed commit-boundary update;
- `cluster_committed`: a current leader epoch has quorum evidence and the
  committed point has been advanced.

Single-node durable acknowledgements use `local_durable`. Cluster quorum
acknowledgements use `cluster_committed`. Consumers use only the relevant
committed position, never `accepted`.

Rejected: inferring commit from “complete frames found after restart.” Page
cache writeback may persist buffered frames in arbitrary subsets, so physical
survival is not proof that the configured durability barrier completed.

## 6. Segment binary and proof format

All integers are unsigned big-endian unless explicitly declared. Every
variable-length item is preceded by a bounded length. Decoders reject unknown
major versions, overflow, over-limit allocation, invalid order, and trailing
bytes. Minor-version additions use length-delimited extension sections.

### 6.1 Active segment

```text
SegmentHeaderV1
  magic, major, minor, header_len, header_checksum
  topic_id, topic_epoch
  range_id, range_generation, key_prefix, key_prefix_bits
  segment_id, segment_generation, base_offset
  creation_leader_id, creation_fencing_epoch
  record_schema_version, chunk_size, configured_limits

RecordFrameV1 repeated
  magic, frame_len, relative_offset
  producer_id, producer_sequence
  timestamp, key_len, value_len
  key, value, frame_checksum
```

This is the frozen v1 layout (golden vectors in `vtop-log`). The producer
epoch fences a restarted or superseded producer identity but is not a v1
record-frame field: v1 derives a deterministic storage namespace from
`(producer_id, producer_epoch)`, and the epoch (with per-record attributes)
becomes an explicit field only in segment v2. Sequence state is scoped by
`(producer_id, producer_epoch)` and retained within a bounded window: a
producer's `PRODUCER_SEQUENCE_WINDOW` (65,536) most recently accepted records.
In a v2 range its epochs share that one window, newest first (#727). In a v1
range each epoch is stored as a producer of its own, so each has its own. The
window keeps retries unambiguous across segment roll while bounding
per-producer memory. A retry older than the window cannot have its idempotency
verified and is rejected fail-closed. For a request that
asks for a quorum, that refusal is final (`SequenceConflict`) only once a quorum
is known to hold every record of the retry. Until then it is one to retry
(`Overloaded`), and the leader asks its followers by sending the last record of
its log again, or the newest record of the producer that asks where a v1 log
cannot name the writer of its last one. The Kafka gateway passes the first
answer on as `DUPLICATE_SEQUENCE_NUMBER`, which a client takes for "delivered",
and the second as `REQUEST_TIMED_OUT`. A Kafka client has only 2^31 sequences and
then counts from 0 again, which the log does not. So a batch that lies more than
2^30 sequences back is not an old one: the gateway answers `REQUEST_TIMED_OUT` for
it too, and the client sends it again under the new epoch that it takes at that
point.

The leader refuses an older epoch before it looks at the window; a follower
takes the leader's records in log order, older epochs included unless its own
log already holds a newer one, and compares a record its window no longer covers
with its own log.

A v1 log stores a hash of the producer and the epoch, so a follower can only ask
it about one epoch at a time. It asks about every newer epoch that its producer
epoch journal names, and about the next 256 epochs after the record's own. It
misses an epoch that is further away and that the journal does not name. That
takes a replica rebuilt by `vtopctl node repair`, which has no journal, or one
that was cut back after it had recorded a still newer epoch.

#### What a range takes on disk

Beside its records, every segment after a range's first carries a `.producers`
sidecar: a copy of the producer state it inherited, window included.

```text
sidecar bytes = 18 + 24 x producers + 52 x (producer, epoch) pairs
                   + 48 x remembered records
```

A producer that has written 65,536 records or more adds 3 MiB to every
retained segment's sidecar. Retention (`retention.max_total_bytes`) counts
these with the records, so on small segments they take room from history: with
4 MiB segments under a 64 MiB bound and one busy producer, about nine segments
of records are kept, not sixteen. Larger segments mean fewer copies.

Counting them never takes the records below half the bound. A range whose
records fit the bound, and whose sidecars do not fit beside them, stays over it,
and `vtop_broker_retention_blocked{reason="producer_state"}` says so. The way
out is a larger bound or larger segments. A pass runs after every append, so in
between the range can be over by one appended group and, at a roll, by the new
segment's sidecar. While the producer epoch journal is 70% full or more, a pass
also runs every ten seconds without an append.

Not bounded: the number of producers. Every one ever seen by the range has its
own window and stays in the state. Two common cases count as new producers, so
a range still grows with them:

- **Every producer epoch in a v1 range.** v1 is the default `segment_format`,
  and a range in it gets nothing from the shared window.
- **Every restart of an idempotent Kafka client, in v1 and v2 ranges.** The
  Kafka gateway gives each start a new producer ID.

In a v2 range an old epoch of a native producer keeps only its 52-byte entry.

This is the log's memory for duplicates. The producer epoch journal, the file
`epochs`, is another one: it refuses the sessions a producer has replaced, and on
a v1 range it says whose the records are. It does shorten itself (#727). An entry
goes when it protects nothing any more: epoch 0 on a v2 range, epoch 0 on a v1
range once the log has no record of the producer, and an epoch that was replaced
once the newer one has a committed record. The newest epoch of a producer stays if
it is above 0.

A sidecar written before v2 epochs shared a window can hold up to 3 MiB per
epoch. It is read as it is and never rewritten, so it goes when its segment
does. A sidecar written since can remember less than v0.12.1 expects. v0.12.1
reads it, with one exception: a node that crashes in the middle of a segment
roll and is started next with v0.12.1 may refuse the range. Start the release
that crashed again. v0.12.2 and the later v0.12.x releases repair the roll only
when the new segment was already created; if they refuse too, with "its tail
was sealed without a successor", the
[operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
has the steps. From v0.13.0 a node that crashed in a roll finishes it at its
next start (#1081), as long as the roll left a `range.roll-intent` file; a roll
cut by an older release left none, and for it the runbook still applies.

A follower that finds its log contradicted by its leader cuts it, but only
inside its active segment or between two segments. When the place to cut is
inside a sealed segment, it answers `Storage`, keeps its log and stays behind
until it is rebuilt with `vtopctl node repair` into a new, empty directory.

### 6.2 Durable commit marker

```text
CommitBoundaryV1
  magic, version, segment_id, segment_generation
  fencing_epoch, committed_next_offset, committed_data_len
  generation_counter, checksum
```

In the single-node milestone this is an atomic, checksummed sidecar that is
published only after segment `sync_data`. Its bytes go to a temporary file first,
which a data node syncs at the same time as the segment; the file gets the
marker's name when both syncs have succeeded (#596). In the clustered design it
is derived from the replicated commit statement and cannot advance under a stale epoch. Recovery
never advances beyond this marker and may truncate a surviving uncommitted
tail.

A follower additionally keeps a `committed-floor` sidecar: a fixed-size,
checksummed, monotonic record of the highest cluster-committed high-water mark
it has observed, read back at open so the refuse-to-truncate-below-acknowledged
guard survives restarts. A follower that writes an append answers it only when the
mark it had when that append began is in this file. It starts the write as soon as
the mark arrives, beside the syncs of the append that follows, so the append seldom
waits for it (#596). An append whose records it holds already writes nothing and does
not wait. And a file that cannot be written holds up no append: the follower logs it
once, keeps the mark in memory, and writes the file no more until it is opened again.
The
asymmetry is deliberate: a floor recovered too low merely weakens the guard to
its pre-persistence behavior, while too high is prevented by construction —
only values already clamped to the replica's own durable committed offset are
ever written, so the recovered floor never exceeds what the replica durably
holds. A sidecar that the disk fails to read stops the start (#727): what it says
is still there.
Saves alternate between two independently checksummed frames, writing
only the one not holding the newest durable floor — so a torn write costs the
frame being written, never the protection already earned, and a frame that
fails its checksum is ignored rather than misread.
A leader writes it when it stops in order, with the mark it had committed
(#727). The next role in that directory starts from it. A leader with a lease
also writes it about once a second, away from the produce path. If it is killed,
it comes back as a follower, and all it holds above the mark is compared.

When a session opens, the leader sends the follower its own records from the
last one under the follower's mark to the follower's tail, to compare only. The
follower keeps what is the same and cuts its log at the first record that
differs; if that one is below its mark, it refuses. Until that is done there is
no session, and the follower counts for no majority. If the leader's log ends
below the follower's tail, the rest is compared as the leader writes there. If it
ends below the mark, the leader has lost acknowledged records, and there is no
session. A replica without a mark, such as one that `vtopctl node repair` just
made, is compared from its first record.

A new leader does not raise its mark over everything it holds (#727). A record
of an older epoch can be on a majority and still be cut, when a leader in
between wrote another record at that offset and leads again (Raft's figure 8).
The leader acknowledges and shows such a record when no other epoch can have
written one there, or when a record of its own epoch is on a majority above
it. On a v2 range the boundary marker is that record. On a v1 range it is the
next record a producer sends, and until then a resend is refused and reads
stop at the mark, both retryably. In a set of up to three replicas whose
members have not changed since, the return of the node that led in between ends
the wait as well, if its history shows no record of its epoch, and if it had
reported whether it led. Without that report metadata may name another node than
the one that led, since after a restore from an older copy it grants an epoch
twice. A leader whose
own history does not name the writer of its last record waits for a new record
after any leader change. The rule is in
`crates/vtop-broker/src/inherited.rs`, what counts as a possible other record
in `crates/vtop-node/src/rivals.rs`.

### 6.3 Sealed proof-carrying segment

The canonical manifest binds:

- format and record schema versions;
- topic ID/name and topic epoch;
- range ID, generation, key interval, and direct lineage parents;
- segment ID, generation, base/next offsets, record count, and byte length;
- producer sequence summary and committed high-water mark;
- chunk size, ordered chunk hashes, and BLAKE3 tree root;
- sealing leader ID and fencing epoch;
- authenticated commit statement;
- replica verification evidence and optional tier verification evidence;
- signature/MAC scheme, key ID, and domain-separated authentication value.

The commit statement covers the manifest digest, content root, identity,
epoch, and committed high-water mark. A verifier receives the manifest,
statement, key material/trust policy, chunk bytes, and Merkle path; mutable
broker metadata is optional context, not an integrity oracle.

Rejected: calling a whole-file hash a proof tree. A linear digest detects
whole-segment corruption only after reading the full segment and cannot verify
an isolated repair or consumer chunk.

Rejected: treating the existing symmetric archive manifest MAC as the final
cluster attestation. It is valuable for the archive profile, but cluster
authorization, key rotation, offline auditing, and quorum evidence need an
explicit versioned trust model.

## 7. Metadata state machine

One deterministic command state machine owns:

```text
/cluster/config
/nodes/{node_id}
/topics/{topic_id}
/ranges/{topic_id}/{range_id}
/segments/{topic_id}/{range_id}/{segment_id}
/groups/{group_id}/members/{member_id}
/groups/{group_id}/cursors/{topic_id}/{range_id}
/keys/{key_id}
```

The leading categories are future shard boundaries. Commands carry a unique
request ID, expected object generation, and expected fencing epoch. Duplicate
request IDs return the original result. A generation or epoch mismatch is a
deterministic rejection.

### 7.1 Segment lifecycle

```text
ALLOCATED -> ACTIVE -> SEALING -> SEALED_UNVERIFIED -> VERIFIED
VERIFIED -> REPAIRING -> VERIFIED
VERIFIED -> TIER_COPYING -> TIER_VERIFIED
VERIFIED or TIER_VERIFIED -> RETIRE_PLANNED -> RETIRED
any non-retired state -> QUARANTINED
```

> These segment states are disjoint from the archive **batch** states of
> [`VTOP_PROTOCOL_DRAFT.md` §12](VTOP_PROTOCOL_DRAFT.md#12-state-machine):
> `VERIFIED` here means a chunk-root-verified *segment* gated by a cluster
> commit statement, not an object+manifest-verified *batch* on the archive
> path.

`RETIRE_PLANNED` requires a committed `ReplacementProof` naming the source,
destination, expected length, authenticated root, segment identity/generation,
verification method, verifier, and verification time/term. Physical deletion
is an idempotent effect after that metadata command commits. A stale worker
cannot create the command because its epoch is rejected.

### 7.2 Range lifecycle

```text
ACTIVE -> SPLIT_PREPARED -> SPLIT_CUTOVER -> RETIRED
ACTIVE + ACTIVE_BUDDY -> MERGE_PREPARED -> MERGE_CUTOVER -> RETIRED
```

Cutover records a barrier offset for each parent and the ordered child mapping.
Parent ranges remain readable until all durable consumer cursors and retention
rules permit retirement.

A Kafka partition is an independent log, which is what a range is, so the
gateway presents one partition per range (#457): a node's `kafka.partition`
says which index its range is, and `kafka.partitions` names every partition of
that Kafka topic with the broker leading it. Metadata then answers with every
broker and every partition, and each gateway serves only its own — a produce
or fetch for another partition is `NOT_LEADER_OR_FOLLOWER`, which a
stock client answers by refreshing its metadata and going to the broker that
leads it, and one for a partition no broker leads is not that topic's at all.
Offset commits are the coordinator's: the broker the topology elects for the
group stores every partition of the topic, including those it does not lead,
and a gateway that is not that broker answers `NOT_COORDINATOR`.
With no topology configured nothing changes: one partition, this gateway's.
A partition's ranges are not key-space shards of one topic — that is the
lineage model of #473 — so each partition keeps its own full-keyspace root
range and its own valid segment descriptors.

A cursor may stand UNPINNED (#457, #468): a nil segment id, bound to the topic
epoch and the range's lineage generation, its record offset the position. This
is how a Kafka consumer group's committed offset lives on the plane — a
gateway commits what its consumers tell it before any segment holding that
offset has sealed, and whichever node serves the range next reads it back
through the same linearizable admin read (`vtopctl meta group-cursor`). Within
its lineage a head cursor moves either way, a rewind being the group's own
decision, and the CAS on its checkpoint generation fences a stale writer; it
does not cross a lineage change on its own. A pinned cursor — the recovery
protocol's, committed with a segment's proof — keeps the forward rule.

A cursor commit is fenced by a lease, and for a group that spans partitions
that lease is the COORDINATOR's, not the target range's (#457). A Kafka
consumer group covers every partition of a topic and one broker coordinates
it; a partition is a range under a topic of its own here, so the coordinator
stores offsets for ranges it does not lead and whose lease it can never hold.
The commit therefore names two ranges: the one the cursor lands on, and the
one the committer leads. The plane takes it only from that range's current
holder at its current epoch.

What this buys is the property the lease was giving us all along: a
coordinator is deposed exactly by losing its own lease, and from that instant
every commit it sends is refused, on every partition, however reachable its
listener still is. What it deliberately does not do is judge which range ought
to coordinate which group — the plane cannot see a Kafka topology, so that
rule lives in the gateway — and the compare-and-set on the checkpoint
generation is what keeps two writers from silently losing each other's update.
A single-partition deployment sends the plain fenced commit and is unaffected.

A Kafka topic name is not always this node's range (#458). `kafka.topics`
maps each name to a backend: native storage, an external cluster spoken with
the same codecs, or a dual-write / shadow-read pair. Metadata is that catalog;
a name in no backend is `UNKNOWN_TOPIC_OR_PARTITION` by name. Dual-write
appends both sides and records a receipt (`vtopctl receipt --file`) of which
native offset a Kafka offset became and a hash of the records; a shadow-read
serves the native copy and a mismatch is `CORRUPT_MESSAGE`, never a silent
divergence. Today's config without `kafka.topics` is one native topic.

## 8. Consensus, fencing, and replication

`openraft` is isolated behind a VTOP-owned interface conceptually equivalent
to:

```rust,ignore
trait Consensus {
    async fn propose(&self, command: MetadataCommand) -> Result<CommitReceipt>;
    async fn read_index(&self) -> Result<ReadFence>;
    async fn change_membership(&self, change: MembershipChange)
        -> Result<CommitReceipt>;
    fn watch_applied(&self) -> AppliedStateStream;
}
```

VTOP serializes `MetadataCommand` and persisted state. It does not persist or
send `openraft` types. The first group has three voters. Metadata snapshots are
checksummed, versioned, atomically installed, and recoverable under simulation.

Every leader grant produces a monotonically increasing fencing epoch for the
range. The epoch is embedded in replication sessions, append batches, commit
statements, seal commands, repair leases, and retirement proofs. Followers and
metadata commands independently reject lower epochs.

Rejected: time-based SQL leases for leadership. Clock skew and delayed workers
can overlap. A lease may be an optimization, but committed epochs are the
safety boundary.

### 8.1 Producer quorum acknowledgement

```mermaid
sequenceDiagram
  participant P as Producer
  participant L as Leader epoch 18
  participant F1 as Follower 1
  participant F2 as Follower 2
  P->>L: Produce(epoch=18, producer seq)
  L->>L: append + local durability
  par replicate
    L->>F1: ReplicaAppend(epoch=18)
    L->>F2: ReplicaAppend(epoch=18)
  end
  F1-->>L: durable ack(root/offset)
  F2-->>L: durable ack(root/offset)
  L->>L: advance quorum commit point
  L-->>F1: committed high-water mark
  L-->>F2: committed high-water mark
  L-->>P: acknowledged offsets
```

An ack policy is explicit (`local_durable`, `quorum`, and later
`all_in_sync`). The default clustered policy is quorum. Networked replication
keeps persistent TLS-1.3 mTLS streams (peer leaf CN = replica node UUID),
pipelines multiple in-flight batches per follower, and applies per-follower
outstanding-batch / byte windows so a slow non-quorum replica cannot stall
producer acknowledgements indefinitely. Those windows are charged against the
shared `MemoryBudgetPool` follower / catch-up ledgers so replication memory
stays bounded under overload. Quorum loss still fails closed with
`Overloaded`. Client session backpressure remains bounded bytes and sessions,
with fetch-response queue budgets layered on top of per-session send credit.

**Group commit (#752).** A leader, candidate or standalone data node can let
concurrent produce requests on one range share a barrier: the node's
`group_commit:` section (`enabled`, `max_delay_ms`, `max_records`,
`max_bytes`, `max_pending_requests`) attaches the broker's coordinator when
the leader is built, in `run_leader` and in a candidate's promotion alike. The
sequence above is unchanged for the group: one local fsync, one
`ReplicaAppend` round for the whole group, one commit advance, and only then
does each member get its acknowledgement, each judged for its own lease
epoch and producer sequence. Nothing is acknowledged earlier, and a failed
fsync or a quorum miss fails the whole group closed. A group the log refuses
for something one member caused (a sequence, fencing or size refusal) is
re-run request by request, so only that member fails.

Consecutive groups overlap in two stages. A group's local stage (the
fencing check, the append and the fsync, under the broker's locks) takes a
ticket in the order the groups are appended, which is offset order. Its
replicate-and-commit stage (the `ReplicaAppend` round, the lease re-check
and the commit advance) waits until every group with a lower ticket has
finished its own; then the lead passes to the next request, whose group
appends and fsyncs during this group's round. So the replication rounds run
one at a time, in offset order, and a follower receives the groups in the
order its base-offset check requires (two rounds from two threads can reach
a follower's command channel in either order; the follower refuses the later
one and the session resynchronises, which costs a quorum miss). A group that
finishes its local stage while another replicates keeps the lead until its
turn, so at most two groups are in flight. What a member's acknowledgement
waits for does not move: its own group's fsync, a quorum covering its
offsets, and the lease re-check at the commit advance. A quorum miss on one
group with the next already appended is the ordinary case of a write that
returned a quorum miss and may still commit later, and a producer's retry is
deduplicated by its sequence; a failed fsync poisons the log's tail before
its offsets advance, so the next group is appended where the failed one would
have been, never past a hole; a lease lost after both local stages fences
both groups at their commits. A group re-run request by request waits until
no earlier group is replicating and does not overlap.
`vtop_broker_group_commit_overlapped_total` counts the groups sealed while the
previous group replicated. At the default of `kafka.max_in_flight_produce: 1`
the Kafka gateway answers a Produce request before reading the next from
that connection, so one producer never has two requests in the broker and a
single producer forms groups of one. Above 1 an idempotent producer's next
request is handed to the broker as soon as the one before is in the
coordinator's queue, which fixes its place in the log, and both can share a
group or overlap ([#596](https://github.com/allamiro/vtop-engine/issues/596)).
Only a request with sequences goes ahead like that, outside a transaction, for
one partition that this node leads, and with an answer wanted (`acks` is not 0); any other
one waits until nothing of its connection is under way, and nothing starts beside it.
Either way each partition is its own range with its own coordinator, and partitions never share a group. `max_delay_ms`
defaults to 0 (natural batching): the leader seals what is queued when it
takes the lead, and requests that arrive during its barrier form the next
group, so a lone request pays nothing; a non-zero window is latency added to
every request that arrives alone, and is refused at a second or more. The
settings are judged at startup, before a port is bound or a lease taken: zero
bounds, an over-long window, and a group the replica plane could not frame in
one append (`max_bytes` and `max_records` with the per-request overhead
against the frame limit) stop the node, and so does the section enabled on a follower. A follower
accepts a disabled section and logs at INFO that it ignores it, so one config
can be shared across roles. It is on by default since the evidence gates in #752 held
(`GROUP_COMMIT_ON_BY_DEFAULT`): a section that leaves `enabled` out follows the default, so on
a follower only `enabled: false` is accepted, and `group_commit: { enabled: false }` returns a
leader to one barrier per request. A node that has it on logs its settings at INFO and exports
`vtop_broker_group_commit_enabled` and the `vtop_broker_group_commit_*`
series (see [node observability](NODE_OBSERVABILITY.md)).

### 8.2 Consumer committed visibility

```mermaid
sequenceDiagram
  participant C as Consumer
  participant B as Broker
  participant S as Segment store
  C->>B: Fetch(cursor, byte_window)
  B->>S: read [cursor, committed_high_watermark)
  S-->>B: verified frames only below HWM
  B-->>C: records + next cursor + HWM
  C->>B: CommitCursor(expected_generation, cursor)
  B->>B: replicated monotonic compare-and-set
  B-->>C: durable checkpoint receipt
```

Followers may serve reads only with a committed point proven current enough
for the requested consistency. They never infer visibility from their local
file length.

## 9. Sealing, verification, repair, and tiering

### 9.1 Seal and verification

```mermaid
flowchart LR
  A[Active records below committed HWM] --> F[Flush data]
  F --> H[Hash fixed chunks]
  H --> M[Canonical manifest]
  M --> Q[Authenticated commit statement]
  Q --> V{Independent verification}
  V -->|match| S[SEALED VERIFIED immutable]
  V -->|mismatch| X[QUARANTINED and repair]
```

Sealing never includes bytes above the committed point. Publication uses
temporary names, data sync, atomic rename, and directory sync. Recovery
classifies incomplete publication without overwriting an existing sealed ID.

### 9.2 Replica repair

```mermaid
sequenceDiagram
  participant M as Metadata leader
  participant W as Repair worker epoch 31
  participant S as Healthy source
  participant D as Destination
  M->>W: RepairLease(segment, root, epoch=31)
  W->>S: Read chunk + proof
  S-->>W: bytes + Merkle path
  W->>W: verify against authenticated root
  W->>D: write chunk/segment
  W->>D: read and verify destination
  W->>M: CompleteRepair(evidence, epoch=31)
  M->>M: commit replacement proof
```

Repair is pull-based and idempotent. The destination verifies identity, epoch,
length, and root; it does not trust a source-side “copy succeeded” response.

Stage-8 metadata foundation (`vtop-meta`):

- `CommitReplacementProof` records authenticated evidence (source,
  destination, expected length, content root, segment generation, fencing
  epoch, verification method, verifier, apply-index, consensus term) only
  when the segment is `Verified`/`Repairing` and the fencing epoch matches
  the live range lease.
- `PlanReplicaRetirement` transitions `Verified -> RetirePlanned` only when
  a matching proof is committed and the retiring node is the proof source
  (never the verified destination).
- `ConfirmReplicaRetired` drops the retiring node from any durable
  `SegmentPlacement` while requiring the verified destination to remain,
  consumes the one-shot replacement proof, and returns the segment to
  `Verified` when replicas survive (`Retired` is reserved for an unplaced
  segment with no durable local placement).

### 9.3 Verified tier retirement

```mermaid
flowchart TD
  L[Local verified segment] --> U[Upload immutable object]
  U --> E[Check destination exists and length matches]
  E --> R[Read back chunks/content and verify authenticated root]
  R --> T[Commit TIER_VERIFIED evidence in metadata]
  T --> P[Commit RETIRE_PLANNED with current epoch]
  P --> D[Delete local replica]
  D --> C[Commit RETIRED effect result]
```

Object-store replication by itself is not VTOP verification. Weak
size/existence-only verification can support a lab/archive compatibility mode,
but it cannot authorize native replica retirement.

Rejected: direct access to `UploadBackend::delete_object` from placement,
repair, or retention code. Capability separation prevents an unchecked copy
result from becoming deletion authority.

Stage-8 metadata foundation (`vtop-meta`):

- `CommitTierEvidence` records a verified cold-tier copy (backend id, object
  URI, immutable manifest version pin, byte length, content root, manifest
  core digest, verifier, apply-index, consensus term) only when the segment
  is `Verified`, the content root matches, the fencing epoch matches the
  live range lease, and the verification method is
  `AuthenticatedContentRoot`. TIER_VERIFIED is the derived condition
  `Verified` + committed `SegmentTierCopy` record, not a new segment state,
  so tiered segments remain eligible for placement and repair. Upload and
  read-back verification happen out-of-band (`vtopctl tier copy`); the state
  machine records only verified facts.
- `SetTopicRetentionPolicy` commits an explicit per-topic opt-out
  (`unarchived_deletion_allowed`); the absent record is the fail-closed
  default.
- `PlanRetention` transitions `Verified -> RetentionPlanned` under the
  current lease epoch only when matching tier evidence is committed (a
  present-but-mismatched record rejects and never falls through to policy)
  or the explicit policy allows unarchived deletion; a live rebalance
  intent or committed replacement proof blocks it, and any durable group
  cursor below the segment's end offset in the same range rejects the plan
  (only committed cursors protect data — membership is ephemeral). Evidence
  is matched by immutable segment UUID + content root, not the mutable
  lifecycle CAS generation, so a cancelled plan or completed replica move
  never forces a byte-identical re-upload. Evidence must also carry the
  immutable object version pin (`object_version_id`); unpinned evidence
  counts as no archive at all, so only the explicit unarchived-deletion
  policy can authorize the plan.
- `ConfirmRetentionExpired` transitions `RetentionPlanned ->
  RetentionExpired` after the external actor deletes every local replica,
  emptying the `SegmentPlacement` replica set in the same apply while
  preserving its declared replication factor; the segment and tier-copy
  records are retained forever as the rehydration pointer and
  corruption-audit anchor. `CancelRetention` is deprecated and always
  rejected (fails closed) since #184: `PlanRetention` is durable deletion
  authority, so `RetentionPlanned` is terminal — recovery completes
  retention or repairs the segment. The command remains on the wire for
  compatibility only.

### 9.4 Quorum ack vs archive-verified

These are different durability stages and must not be conflated in APIs or
operator runbooks:

| Stage | Meaning | Who decides | What it authorizes |
|-------|---------|-------------|--------------------|
| Locally durable | Leader fsynced the native segment | Broker produce path | Local crash recovery only |
| Quorum ack | Replica set has durable copies per RF | Broker produce + replication | Producer success under `WireDurability::Quorum` |
| Archive upload in flight | Multipart/object put started; session may be resumable | `vtopctl tier` / upload backend | Nothing — not metadata evidence |
| Archive-verified | Strong read-back verify + version pins committed as `CommitTierEvidence` (`AuthenticatedContentRoot`) | Metadata state machine after out-of-band verify | Retention planning / local retirement gates (#183) |

A quorum produce ack never implies the segment is cold-tier durable. Local
retirement still requires verified archival evidence (or an explicit
`unarchived_deletion_allowed` policy). Multipart resume (#191) improves upload
operability only; it does not weaken the verify-before-evidence rule.

### 9.5 Rehydration and physical deletion effects (#191)

- **Rehydration:** `vtopctl tier rehydrate` downloads a version-pinned tier
  object (`object_uri` + `object_version_id` from `SegmentTierCopy`), checks
  the expected content digest, and writes a local file. It does not mutate
  metadata. Streaming/serve-path integration and automatic repair wiring remain
  follow-ups.
- **Physical deletion:** still gated by `PlanRetention` → external local delete
  → `ConfirmRetentionExpired`. Upload backends' `delete_object` is not called
  from retention/placement code. Tier object GC and disk-pressure schedulers
  that prioritize the tiering backlog are follow-ups; backlog age is observable
  via multipart session mtimes and meta retention state.

## 10. Lineage-aware cursors and consumer groups

A durable cursor contains:

```text
CursorV1
  group_id, topic_id, topic_epoch
  range_id, range_generation
  segment_id, segment_generation, segment_root
  record_offset, record_index
  lineage_transition_id (optional)
  parent_barriers[] and child choice/progress (during split/merge)
  checkpoint_generation
```

The commit command is a compare-and-set on `checkpoint_generation`. A cursor
may advance within its segment, cross to the next verified segment, or traverse
a committed lineage transition. It may never move backward or change topic
epoch. Replayed requests are idempotent.

### 10.1 Split/merge cursor lineage

```mermaid
flowchart LR
  P[Parent R1 gen 4<br/>barrier 900] --> L[Left R2 gen 5]
  P --> R[Right R3 gen 5]
  L --> M[Merged R4 gen 6<br/>left barrier 1200]
  R --> M
  C1[Cursor R1:875] -. advances to barrier .-> P
  C2[Cursor R2:1100] -. lineage transition .-> M
  C3[Cursor R3:980] -. lineage transition .-> M
```

At split, the parent is consumed through its barrier before routing by child
range. At merge, progress is a two-parent frontier until both barriers are
crossed; only then can it collapse to the merged child cursor. Old segment
roots remain part of the transition evidence until retention is safe.

Rejected: translating cursors to a bare integer offset. The same integer can
identify different records after topic recreation or range evolution.

Consumer membership initially uses the metadata group for durable assignments
and checkpoints. A bounded session layer handles heartbeats and incremental
rebalance: `HeartbeatMember` refreshes apply-index liveness and
`ExpireStaleMember` drops membership without deleting durable cursors.
Ephemeral liveness does not replace committed cursor ownership.

## 11. Placement and membership

Placement is deterministic and auditable:

1. Filter nodes by hard constraints: health eligibility, storage class,
   protocol version, tenant policy, and distinct failure domains.
2. Score eligible nodes using weighted rendezvous hashing over stable IDs.
3. Apply capacity/load weights with bounded change and record the decision
   inputs in metadata.
4. Schedule small, rate-limited repairs or moves. Never retire the old copy
   before verified replacement evidence commits.

Stage-8 metadata foundation (`vtop-meta`):

- `SetNodePlacementAttrs` records per-node `failure_domain` and
  `placement_weight` (CAS on node generation).
- Weighted rendezvous scoring is domain-separated BLAKE3 over
  `(segment_uuid, node_uuid)`, scaled by weight.
- `CommitSegmentPlacement` accepts an ordered replica set only when the
  segment is `Verified`, the proposer's explicit `replication_factor` equals
  the list length, and the set exactly matches the deterministic selection
  over currently `Active` nodes (distinct failure domains when RF > 1). The
  committed `SegmentPlacement` record stores that factor and node list as the
  durable audit trail for later repair/rebalance slices.
- `ProposeRebalance`/`CancelRebalance` move one replica of a verified segment
  at a time: a durable `RebalanceIntent` adds the destination first (the
  segment temporarily runs at declared RF + 1, never fewer), the move
  completes only through the existing replacement-proof/retirement flow —
  `ConfirmReplicaRetired` removes the matching intent atomically — and the
  declared replication factor is preserved verbatim across every placement
  mutation rather than inferred from the replica-list length.

New sealed segments are striped across eligible nodes so new capacity receives
new work naturally. Existing data is moved only for policy, health, or measured
imbalance.

Rejected: making placement correctness depend on a separate Cruise Control
service. A later optimizer may propose plans, but VTOP validates and commits
every move through its own state machine.

Raft configuration is the authoritative node set initially. If large measured
fleets make failure dissemination a bottleneck, `foca` may distribute
suspicions as hints. SWIM suspicion never independently removes a voter,
changes placement, or fences a leader.

## 12. Peer protocol and security

The first protocol uses length-delimited framed TCP over TLS 1.3 with mutual
node authentication. Each connection negotiates protocol versions, cluster
ID, node ID, role, frame/window limits, and a fresh session nonce. Frames carry
request IDs, stream IDs, range identity, fencing epoch, bounded payload length,
and checksum/MAC where applicable.

Separate message families cover metadata, produce, fetch, replication, repair,
and control. Authorization is least-privilege by role and tenant. Repair and
retirement credentials are distinct capabilities. Secrets and TLS material are
resolved at runtime and never serialized into ordinary config or manifests.

Authenticated segment statements use domain separation and key IDs. Key
rotation retains old verification keys until every dependent segment is
retired. The exact symmetric/asymmetric scheme is deferred pending threat-model
and prior-art review.

Rejected: QUIC in the first protocol. It adds implementation and operational
surface before head-of-line blocking, connection migration, or multiplexing
benefits have been measured for VTOP traffic.

## 13. Backward compatibility and migration

- The existing archive CLI, manifest v0.2, state machine, SQLite/PostgreSQL
  ledgers, upload backends, and Kafka/file/spool adapters remain supported.
- Kafka is built as an optional feature and can ingest into either the legacy
  archive pipeline or, later, a VTOP-native topic.
- Native segments use a new format name and major version. They are never
  parsed as legacy telemetry objects.
- A bridge tierer may consume a sealed native segment and create the existing
  archive object/manifest profile, or store the native segment and its proof as
  a new object type. Both paths retain verify-before-retire.
- PostgreSQL-backed archiver HA remains a deployment option, not native cluster
  metadata.
- Migration is additive: deploy native broker, mirror/ingest, verify cursors
  and archives, then cut producers/consumers over. No in-place reinterpretation
  of Kafka offsets as native cursors is allowed.

## 14. Failure behavior

| Failure | Required behavior |
|---|---|
| Torn active tail | Truncate only bytes beyond the durable commit boundary after validating the last committed frame. |
| Complete but uncommitted tail survives restart | Hide and truncate it; never infer commit from survival. Producer retry is safe through epoch/sequence rules. |
| Leader restarts with a log shorter than a follower's (it lost a tail the follower kept) | The follower compares an append that lands below its tail by its bytes. A record it already holds byte for byte, under the same producer, epoch and sequence, is a retry and is acknowledged wherever it sits: a produce that mixes retried and new records is replicated whole, so its records need not be at consecutive offsets. A different record conflicts: the follower discards its tail from that offset and takes the leader's, because a leader holds every record its epoch acknowledged, so nothing above its end was. A conflict below the follower's committed high-water mark is refused and nothing is discarded; the leader is then the replica missing acknowledged records. One that holds them has to lead, and the old leader is rebuilt from it. An elected leader that finds the follower's mark above the end of its own log, and has no record there that the follower lacks, stops by itself, hands the lease back and, for 5 minutes or until it has the records, neither campaigns nor votes for a log that ends before them, but for a replica that an operator named. It goes on if its role is fixed, if an operator granted it the lease without an end or named it with `promote-unproven`, or if it cannot tell whether that replica could lead ([all exceptions](operate/lost-replica-disk.md#the-leader-itself-lost-records)). The leader's committed mark follows its append: a follower is sent the mark only as far as the start of the leader's tenure or the records it has acked from this leader, so a follower that connects late takes the append over its tail before a mark can cover that tail. |
| Checksum failure below committed point | Quarantine the local segment; do not serve it; repair from a verified replica/tier. |
| Crash during seal | Recover either active+commit marker or one complete sealed generation; never expose a partial seal. |
| Leader loses epoch during append | Followers reject old epoch; leader returns no success and cannot advance commit. |
| Ack lost after quorum commit | Producer retry receives the original offsets from idempotency state. A retry older than the retry window is told that it is below it, without offsets, once a quorum is known to hold all of it. |
| Replica copy reports success but bytes differ | Verification fails; source replica remains; repair is retried/quarantined. |
| Metadata unavailable | Existing committed reads may continue under explicit lease/read-fence policy; no leadership, retirement, reassignment, or new proof authorization. |
| Tier unavailable | Local retention pauses; producer admission/backpressure follows configured reserve policy (`MemoryBudgetPool` process/shard ceilings reject retryably rather than dropping accepted records). |
| Topic recreated with same name | New topic epoch rejects old producer sessions and consumer cursors. |
| Split/merge interrupted | Metadata exposes either pre-cutover or committed post-cutover topology, never an inferred hybrid. |

## 15. Deterministic testing and benchmarks

### 15.1 Required tests

- Codec golden vectors and cross-version decoding.
- Property tests for length limits, offset monotonicity, sequence idempotency,
  range coverage, split/merge lineage, and illegal metadata transitions.
- Crash tests at every write, sync, rename, directory-sync, acknowledgement,
  and metadata-commit boundary.
- Corruption tests for headers, frames, chunks, tree paths, manifests, commit
  markers, indexes, snapshots, and tier copies.
- Concurrency tests for multiple producers, duplicate requests, backpressure,
  memory-budget admission (producer flood, fetch-queue / follower ceilings,
  oversized-record rejection), slow consumers, seal races, repair races, and
  leadership loss.
- Three-node deterministic simulations covering partition, delay, drop,
  reorder, duplicate, clock change, disk full, short write, torn write,
  restart, snapshot install, membership change, and corruption.
- Model checks/assertions: no stale-epoch mutation; visible <= committed <=
  quorum durable; retirement implies verified replacement; cursor never
  regresses; sealed identity never changes.
- Legacy regression suites remain green with Kafka both enabled and disabled.

### 15.1.1 Distributed data-plane fault harness (#188)

Local disk and metadata fault injection remain in their existing suites
(`vtop_log::sim` / `sim_crash_sweep`, meta storage crash sweeps, Raft
three-node partition router). The broker data-plane harness builds on those
seams rather than reimplementing them:

| Layer | Mechanism |
|---|---|
| Disk | Per-node `SimStorage` + `FaultPlan` (same as #155/#167) |
| Network | `FaultInjectingReplicaSet` over `InProcessReplicaSet` (loss / dup / reorder / delay) |
| Follower fsync delay | `InProcessFollower::set_hold_fsync` (independent of network) |
| Quorum / fencing | Real produce/fetch paths + `MetaFencingEpoch` |

```text
# CI (small suite; also in workspace test)
cargo test -p vtop-broker --test data_plane_fault_harness --locked

# Extended matrix (the #[ignore]d tests)
cargo test -p vtop-broker --test data_plane_fault_harness --locked -- --ignored
```

The extended matrix runs nightly in `.github/workflows/extended-tests.yml`
(and on dispatch); a scheduled failure files or updates an issue.

Failed runs print `seed=…` and are replayable with the same seed. A full
10k-scenario combinatorial matrix and sealed-segment transfer faults remain
follow-ups.

### 15.2 Benchmarks

Measure before optimization:

- append throughput and p50/p95/p99 latency by record size, group size,
  producer count, topic count, and durability policy;
- fetch throughput under byte windows, cold/warm cache, and consumer count;
- recovery time by segment size/count and producer cardinality;
- sealing and BLAKE3 tree cost by chunk size;
- replication throughput under RTT/loss and follower skew;
- repair/tiering bandwidth and verification CPU;
- metadata command/snapshot behavior and split/merge cost;
- buffered I/O versus optional Direct I/O/io_uring; TCP/TLS versus QUIC only
  after the baseline is stable.

No 1M-record/s or fleet-size claim is made without a reproducible end-to-end
configuration and sustained backpressure/soak results.

#### 15.2.1 Native write amplification and proof overhead (#189)

The first in-process measurement slice for native segments lives in
`crates/vtop-log/tests/write_amp_proof_harness.rs` with methodology in
[`WRITE_AMP_PROOF_OVERHEAD.md`](WRITE_AMP_PROOF_OVERHEAD.md). It uses
`SimStorage` write traces to separate body / commit / index / manifest /
chunks amplification, asserts the single-copy body path (no second local
data WAL), and reports v1 vs v2 proof overhead plus repair localization
ratios. Emit JSON with `VTOP_WRITE_AMP_JSON=…`. This complements archive
matrix work (#92 / #98 / #130) and does not claim Kafka superiority.
Multi-hour soak and same-hardware Kafka comparison remain deferred.

#### 15.2.2 Native fetch I/O research (#190)

Fetch-path research lives in
`crates/vtop-log/tests/fetch_io_research_harness.rs` with methodology in
[`FETCH_IO_RESEARCH.md`](FETCH_IO_RESEARCH.md). It measures the buffered
page-cache baseline (`SegmentReader::fetch`) under hot/cold/catch-up/
concurrent and plain-vs-TLS-proxy workloads, plus Linux-only
`sendfile` / `splice` / experimental `O_DIRECT` probes. `io_uring` is a
deferred probe slot (no production engine). The JSON recommendation gate
keeps buffered I/O as the default and opens `O_DIRECT`/`io_uring` follow-up
work only when buffered cold is disk-bound and Direct I/O clearly wins.
Emit JSON with `VTOP_FETCH_IO_JSON=…`. Complements #92 / #98 / #130; does
not claim Kafka superiority. Production sendfile/io_uring engines and
multi-hour soaks remain deferred.

#### 15.2.3 Metadata group saturation and sharding triggers (#192)

Single three-node metadata Raft saturation research lives in
`crates/vtop-meta/tests/metadata_saturation_harness.rs` with methodology in
[`METADATA_SATURATION_RESEARCH.md`](METADATA_SATURATION_RESEARCH.md). It
measures commands/s, topic/range/segment growth, placement updates,
consumer heartbeats, cursor commits, snapshot size/duration, recovery
duration, and process-CPU / in-process p99 latency proxies. The JSON
recommendation gate keeps `single_three_node_metadata_group` as the
default and opens a multi-group design spike only when ≥2 quantitative
criteria trip on a dedicated lab soak. Emit JSON with
`VTOP_META_SATURATION_JSON=…`. Explicit non-goal: no multi-group
implementation in #192 (epic #93; foundation #167 / #171 / #174).
Multi-hour soaks and sharding code remain deferred.

## 16. Implementation roadmap as small PRs

1. **Local committed-boundary correctness.** Finish the current `vtop-log`
   slice: durable commit marker, `sync_data`, recovery truncation, seal guard,
   golden format tests, corruption tests, and accurate documentation. No
   networking or Raft.
2. **Storage abstractions and startup catalog.** Separate protocol/storage
   types, introduce injectable disk/clock/RNG seams, discover active/sealed
   generations, quarantine ambiguity, and test crash publication.
3. **Native local protocol.** Framed TCP/TLS produce/fetch with negotiation,
   byte windows, bounded queues, producer epochs, and local durable acks.
4. **Proof-carrying segment v2.** Chunk tree, canonical binary/CBOR-like
   manifest contract, authenticated commit statement interface, proofs, and
   independent verifier. Do not label v1 proof-carrying.
5. **One three-node metadata group.** VTOP command/state types, `Consensus`
   abstraction, openraft adapter, snapshots, membership changes, read fences,
   and simulation.
6. **Range replication and fencing.** Leader/follower sessions, quorum commit,
   stale-epoch tests, failover, and idempotent retries.
7. **Consumer groups and lineage cursors.** Durable checkpoints, incremental
   rebalance, split, merge, and retention blockers.
8. **Placement, verification, and repair.** Failure-domain constraints,
   rendezvous placement, verified replacement proofs, rate-limited moves.
9. **Verified tiering and retention.** Adapt existing upload/verifier code,
   capability-separated deletion, restore, key rotation, and archive bridge.
10. **Measured scale work.** Risk-adaptive sealing, optional foca, metadata
    sharding, erasure coding, Direct I/O/io_uring, or QUIC only when benchmarks
    justify each change.

Each PR must state which invariant it strengthens, include failure-path tests,
and avoid bundling a later phase. Future GitHub issues should match these
phases rather than one umbrella “build a cluster” issue.

## 17. Risks and non-goals

Primary risks are incorrect crash semantics, ambiguous producer retry state,
stale-epoch side effects outside Raft, proof/key lifecycle complexity,
split/merge cursor ambiguity, repair storms, and premature optimization. The
mitigations are narrow traits, explicit persisted evidence, bounded work,
deterministic simulation, independent verification, and small staged PRs.

Initial non-goals:

- metadata sharding or hundreds of Raft groups;
- cross-region consensus;
- transactions across topics;
- exactly-once external side effects;
- mandatory erasure coding;
- mandatory SWIM membership;
- Direct I/O, io_uring, or QUIC by default;
- removing the legacy verified archive pipeline;
- novelty or patentability claims before prior-art review.

## 18. Consequences

VTOP takes ownership of substantially more correctness-critical code than the
Kafka-dependent architecture. In return, its value is no longer merely an
archive wrapper around Kafka: it can provide native durability, independently
verifiable segments, verified repair/retirement, and lineage-aware progress.

The cost is justified only if development remains invariant-led and staged.
The existing archive subsystem continues to provide useful value throughout
the transition and becomes a tested foundation for tier verification rather
than discarded work.

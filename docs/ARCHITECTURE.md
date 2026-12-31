# Architecture

> **Status:** living document, kept aligned with the code. **Audience:**
> engineers reading or extending the reference implementation.
>
> Architecture of the **VTOP Engine reference implementation** (a prototype of
> the proposed VTOP protocol). Part of an **invention-disclosure support
> package**. Normative behavior is defined in
> [VTOP_PROTOCOL_DRAFT.md](VTOP_PROTOCOL_DRAFT.md) (cited as "protocol §N");
> deployment/HA design and the achieved-vs-planned ledger live in
> [PRODUCTION_HA.md](PRODUCTION_HA.md).
>
> This document covers the **engine plane** (archive path). The distributed
> cluster plane (`vtop-meta`/`vtop-node`/`vtop-broker`/`vtop-log`) is designed
> in [NATIVE_BROKER_ARCHITECTURE.md](NATIVE_BROKER_ARCHITECTURE.md).

## Table of contents

1. [Overview](#1-overview)
2. [Design goals and non-goals](#2-design-goals-and-non-goals)
3. [Workspace layout](#3-workspace-layout)
4. [Core data types](#4-core-data-types)
5. [The pipeline](#5-the-pipeline) *(see [Engine runtime flow](#engine-runtime-flow))*
6. [Data-flow diagram](#6-data-flow-diagram)
7. [Source adapters](#7-source-adapters)
   - [7.1 What the commit rule does not cover](#71-what-the-commit-rule-does-not-cover)
   - [7.2 Rotation and truncation of file and spool sources](#72-rotation-and-truncation-of-file-and-spool-sources)
8. [Upload backends](#8-upload-backends)
9. [Checksum subsystem](#9-checksum-subsystem)
10. [Compression subsystem](#10-compression-subsystem)
11. [Partitioning and per-format buckets](#11-partitioning-and-per-format-buckets)
12. [State store schema](#12-state-store-schema)
13. [Crash recovery / replay algorithm](#13-crash-recovery--replay-algorithm)
14. [Observability and metrics](#14-observability-and-metrics)
15. [Concurrency and backpressure design](#15-concurrency-and-backpressure-design)
16. [Benchmark harness](#16-benchmark-harness)
17. [Extensibility](#17-extensibility)
18. [Implementation status and direction](#18-implementation-status-and-direction)

---

## 1. Overview

VTOP Engine is a Rust workspace implementing a replay-safe, manifest-driven telemetry object transfer engine. It ingests telemetry from Kafka topics, files, and syslog spool files; forms adaptive batches; compresses them; computes a content checksum (SHA-256 or BLAKE3, or size-only when disabled); generates a bound manifest; uploads the telemetry object and manifest to a pluggable storage backend; verifies the uploaded object and manifest; and commits source progress only after verification succeeds.

The governing rule is the protocol's **commit rule** ([VTOP_PROTOCOL_DRAFT.md §13](VTOP_PROTOCOL_DRAFT.md#13-commit-rule)): **`SOURCE_COMMITTED` is forbidden until `VERIFIED` is true.** It is enforced in three places — the state machine, the durable state store, and the engine pipeline. Throughout this document, "protocol §N" cites [VTOP_PROTOCOL_DRAFT.md](VTOP_PROTOCOL_DRAFT.md).

---

## 2. Design goals and non-goals

### 2.1 Goals

| Goal | How the architecture serves it |
|------|--------------------------------|
| Replay safety | Durable state journal + verification-before-commit; no marker advances for unverified data. |
| Protocol/transport independence | `vtop-core` has no dependency on Kafka, S3, or the CLI; sources and backends sit behind traits. |
| Cross-source uniformity | One `SourceAdapter` trait and one progress-marker abstraction over Kafka/file/spool. |
| Determinism | Deterministic object naming so replay reproduces the same key (protocol §15.1). The object key is derived from the source, the range and the digest of the bytes, so a replay that produces the same bytes resolves to the object already stored (#626); the `batch_id`, and so the ledger row and the manifest key, stays unique per attempt. Limits in §13, item 3. |
| Auditability | A bound, self-hashed manifest per object. |
| Backend independence | One `UploadBackend` trait with a verification contract; many implementations. |

### 2.2 Non-goals

- No fixed telemetry record schema (formats are detected/declared, not modeled).
- No transport-layer security implementation in core (delegated to source/storage clients).
- No resumption of half-written local objects (pre-`VERIFIED` crashes replay from source, not from local payload).

---

## 3. Workspace layout

The project is a Cargo workspace. `vtop-core` is protocol-independent and depends on none of the source-, backend-, or CLI-specific crates.

| Crate | Responsibility | Key dependencies |
|-------|----------------|------------------|
| `vtop-core` | Protocol-independent engine logic (state machine, batching, manifest, checksum, compression, partitioning, detection, config, replay classification, metrics). | none source/backend-specific |
| `vtop-adapters` | Source adapters behind the `SourceAdapter` trait: Kafka, file, syslog spool. | `rdkafka` |
| `vtop-upload` | Upload backends behind the `UploadBackend` trait. | `aws-sdk-s3`, external CLIs |
| `vtop-state` | Durable state journal behind the `StateStore` trait: SQLite by default, PostgreSQL behind `--features postgres`. | `sqlx` |
| `vtop-observe` | Opt-in metrics/readiness HTTP endpoint (`VTOP_METRICS_ADDR`); OpenTelemetry export over OTLP, idle until an endpoint is set (#683). | `opentelemetry-otlp`, `tracing-opentelemetry` |
| `vtop-cli` | The `vtopctl` binary and the engine runtime that wires everything together. | all of the above |

(The workspace also contains the cluster-plane crates `vtop-meta`, `vtop-node`, `vtop-broker`, `vtop-log`, and `vtop-protocol`, documented in [NATIVE_BROKER_ARCHITECTURE.md](NATIVE_BROKER_ARCHITECTURE.md); they are outside this document's scope.)

### 3.1 `vtop-core` modules

| Module | Responsibility |
|--------|----------------|
| `batch` | Adaptive batch formation and sealing (records/bytes/age/partition-change/flush). |
| `detect` | Per-batch content-based format auto-detection (CEF, LEEF, JSON, JSONL, syslog, raw). |
| `compression` | Compression of sealed batches into immutable object bytes (gzip/zstd/none). |
| `checksum` | Content checksum (SHA-256 / BLAKE3 / disabled) over compressed bytes. |
| `manifest` | Manifest construction, serialization, validation, and self-hash. |
| `partitioning` | Object key / partition path and per-format bucket templating. |
| `state_machine` | State definitions and legal-transition enforcement. |
| `replay` | Recovery classification of incomplete batches. |
| `metrics` | Per-batch end-to-end and per-stage metric records. |
| `config` | Engine and pipeline configuration. |
| `errors` | Error types shared across the engine. |
| `types` | Shared domain types (batch id, source markers, manifest, etc.). |

---

## 4. Core data types

| Type | Role |
|------|------|
| `BatchId` | Unique identifier of one attempt at a batch, embedding a UTC stamp, source/partition/offset range, and a random suffix. Names the ledger row and the manifest; the object is named by `build_object_name` (source, range, content digest), not by the batch id (#626). |
| `SourceProgressMarker` | Source-agnostic position: Kafka offset, file byte offset, or syslog spool offset. |
| `Batch` | Sealed, immutable record set + covered marker range + record count + format + sizes. |
| `Manifest` | Bound document: source identity, marker range, object location, integrity metadata, self-hash. |
| `BatchState` | One of the state-machine states (see §5.1 / protocol §12). |
| `UploadResult` / `VerifyResult` | Backend outcomes, including verification strength (strong vs backend-limited vs disabled/size-only — protocol §17). |
| `BatchMetrics` | Per-batch sizes, ratios, per-stage latencies, throughput. |

---

## 5. The pipeline
<a name="engine-runtime-flow"></a>

The engine drives each batch stage-by-stage; each stage advances the batch to a named state, and **each transition is persisted to `vtop-state` before proceeding**.

| # | Stage | Action | State reached |
|---|-------|--------|---------------|
| 1 | **Discover** | A source adapter discovers a source and its last committed marker. | `DISCOVERED` |
| 2 | **Batch** | Records are read forward and accumulated, then sealed adaptively. | `BATCHING` → `SEALED` |
| 3 | **Compress** | The sealed batch is compressed into immutable object bytes (gzip/zstd/none). | `COMPRESSED` |
| 4 | **Checksum** | A content checksum (SHA-256/BLAKE3, or size in disabled mode) is computed over the compressed bytes. | `CHECKSUMMED` |
| 5 | **Upload object** | The object is uploaded via the `UploadBackend`. | `OBJECT_UPLOADED` |
| 6 | **Manifest** | A manifest is generated binding object hash, integrity metadata, and covered markers; a self-hash is computed. | *(in `OBJECT_UPLOADED`)* |
| 7 | **Upload manifest** | The manifest is uploaded. | `MANIFEST_UPLOADED` |
| 8 | **Verify** | Both stored object and manifest are verified against expected checksums/metadata. | `VERIFIED` |
| 9 | **Commit** | Only after verification, the source marker is committed via the adapter. | `SOURCE_COMMITTED` |

If any stage fails, the batch transitions to `FAILED`, then `REPLAY_REQUIRED`, and its range is handed back to the source at the end of the cycle, whether or not those writes land (§13, item 5). If verification fails, `commit_progress(...)` is never called. If the commit itself fails after verification, the batch stays `VERIFIED` (not lost). The running engine retries the commit after each later pass of the same source type, and recovery retries it after a restart (#624, §13 item 1).

### 5.1 State machine

```
DISCOVERED -> BATCHING -> SEALED -> COMPRESSED -> CHECKSUMMED ->
OBJECT_UPLOADED -> MANIFEST_UPLOADED -> VERIFIED -> SOURCE_COMMITTED
```

Recovery states: `FAILED`, `REPLAY_REQUIRED`. Terminal states: `SOURCE_COMMITTED`, and `SUPERSEDED` for a handed-back range that its source has since committed past (#567, §13), and that the archive holds, if the source is a file or a spool.

Legal transitions:

| From | To |
|------|-----|
| DISCOVERED | BATCHING |
| BATCHING | SEALED |
| SEALED | COMPRESSED |
| COMPRESSED | CHECKSUMMED |
| CHECKSUMMED | OBJECT_UPLOADED |
| OBJECT_UPLOADED | MANIFEST_UPLOADED |
| MANIFEST_UPLOADED | VERIFIED |
| VERIFIED | SOURCE_COMMITTED |
| ANY_STATE | FAILED |
| FAILED | REPLAY_REQUIRED |
| REPLAY_REQUIRED | BATCHING |
| FAILED | SUPERSEDED |
| REPLAY_REQUIRED | SUPERSEDED |

The `state_machine` module rejects any transition not in this table (`IllegalStateTransition` / `CommitBeforeVerified`).

### 5.2 Batches in flight across cycles

A cycle reads, seals the windows that are full, and hands each sealed window to a task of its own, which carries it to `VERIFIED` (or `FAILED`) while the engine goes on reading. The cycle does not wait for its batches, so a long round trip to the store is paid once per pipeline depth, not once per cycle. A window is full by `batching.max_records` or `max_bytes`, or due by `max_batch_age_seconds`, which counts from the first read in this process. After a start, `run` also seals the window of each file or spool that had something new, the first time it has read that file to its end (`CatchUp`, #736): otherwise a restart holds what it finds for the whole age. Files that appear later, or had nothing new at the start, wait for the thresholds. The early window also waits until every earlier window of the file that this process knows it has to finish is `SOURCE_COMMITTED`, whether recovery handed it back or this process sealed it: otherwise each start during a store outage would add a window and rebuild all the ones before it, with a ledger row for each. A window being rebuilt (#626) is held until its recorded end, so this never cuts one short. `whole_file` sources are left out (one file, one object), and so are Kafka partitions, whose end a poll does not show.

Three bounds keep the batches in flight safe:

- **Width.** At most `batching.max_concurrent_batches` (the upload width, #102) batches are between seal and `VERIFIED` at once, whichever cycle sealed them.
- **Memory.** While the sealed batches in flight hold `width × batching.max_bytes` uncompressed bytes, or number `2 × width` (batches of empty records weigh nothing in bytes), the engine stops reading and waits for one to finish.
- **Order.** Outcomes are acted on in the order the windows were sealed, per source type. A batch commits only after IT is `VERIFIED` and after every batch sealed before it has settled, so commits land in read order. The Kafka frontier and a file's restart seed (the newest committed row) only move forward.

A batch that does not reach `VERIFIED` hands its range back to its source before the next read, and the later windows of the same unit and content generation are **superseded**: their ranges are read again, so they must not commit. If such a window verifies, it is held, as recovery holds a row above a range being re-read (§13, #624), and it settles once the source has committed through its end. If it fails, it rewinds nothing, because the rewind below it already covers it. A later window that does not begin above the failed one shows that the source went back: the file was written over since, or the topic was made again, also where nothing else shows that. A file or spool is then asked about the failed range by itself. If it refuses, the range is named, and that later window and those after it are not superseded: each is handed back by itself if it fails. A spool that begins with the same 4,096 bytes and is long enough takes the range back, because it cannot tell. So does a file that is also no shorter than it was and has the same bytes just before the range. The later windows that begin where the range does, or above it, are superseded then, and nothing names the range. Kafka is not asked. There only a later window that begins below the failed one counts: that one and those after it keep their own ranges. Only the lowest failed start of a unit is rewound to (#891). `process-once` and the shutdown flush wait for every batch of their source type; dropping the engine aborts its batch tasks, which a restart recovers as after a crash.

Inside one batch, the object's check is sent as soon as `OBJECT_UPLOADED` is recorded, and it runs while the manifest is written; the batch waits for both checks before `VERIFIED` (#892).

---

## 6. Data-flow diagram

```
   +-----------+   +-----------+   +-------------------+
   |  Kafka    |   |   File    |   |  Syslog Spool     |   (vtop-adapters)
   | (offset)  |   | (byte off)|   |  (spool offset)   |
   +-----+-----+   +-----+-----+   +---------+---------+
         |               |                   |
         +---------------+-------------------+
                         |  records + progress markers
                         v
                 +---------------+
                 |    BATCH      |  adaptive seal (records/bytes/age/    (vtop-core: batch)
                 |               |  partition-change/flush) + detect fmt (vtop-core: detect)
                 +-------+-------+
                         v
                 +---------------+
                 |  COMPRESS     |  gzip / zstd / none                  (vtop-core: compression)
                 +-------+-------+
                         v
                 +---------------+
                 |  CHECKSUM     |  SHA-256 / BLAKE3 / disabled         (vtop-core: checksum)
                 +-------+-------+
                         v
                 +---------------+
                 | UPLOAD OBJECT |---------------------------+         (vtop-upload: UploadBackend)
                 +-------+-------+                           |
                         v                                   |
                 +---------------+                           v
                 |   MANIFEST    |                  +-----------------+
                 | (binds hash + |                  | object storage  |
                 |  markers,     |                  | (S3 / LocalFS / |
                 |  self-hash)   |                  |  CLI / mock)    |
                 +-------+-------+                  +--------+--------+
                         v                                   ^
                 +-----------------+                         |
                 | UPLOAD MANIFEST |-------------------------+
                 +-------+---------+
                         v
                 +---------------+
                 |    VERIFY     |  object + manifest verified         (vtop-upload + vtop-core)
                 |               |  (strong or backend-limited)
                 +-------+-------+
                         v
                 +-----------------+
                 | COMMIT SOURCE   |  ONLY AFTER VERIFIED                (vtop-adapters, engine-driven)
                 | PROGRESS        |
                 +-----------------+

   All state transitions persisted durably in SQLite        (vtop-state, sqlx)
```

---

## 7. Source adapters

All adapters implement `SourceAdapter`: expose records with progress markers, support forward reads from a marker, and **never self-commit** (commit is engine-driven after verification).

| Adapter | Marker | Behavior |
|---------|--------|----------|
| `kafka_source` | Kafka offset per topic+partition | `rdkafka` consumer with **auto-commit always disabled**. Retention can overtake a committed cursor silently — see §7.1. One batch = one topic + one partition + one offset range (partitions never mixed). Supports topic include/exclude regex and TLS/SASL config. Offsets committed only after `VERIFIED`. |
| `file_source` | File byte offset | Reads append-only files, tracking `path`, `inode`, byte offsets, size, and mtime. Line-oriented mode (a partial trailing line is never committed) **and** a whole-file mode for binary/compressed-source inputs. Resumes from the last committed byte; replay rewinds to the start of the uncommitted range. Whole-file mode has no "file is finished" decision: each read archives the bytes on disk at that moment, so a file read at length N and later at M becomes separate objects for [0,N) and [N,M), not copies (§7.2 says which in-place changes are seen). Files are meant to be dropped atomically, written elsewhere on the same filesystem and renamed into place. |
| `syslog_spool_source` | Spool byte offset | Treats rsyslog/syslog-ng spool files as append-only with a `spool_id` + byte range. External collectors own delivery; VTOP owns batching, checksum, manifest, upload, verification, replay state, and the commit rule. |

The marker carried by each adapter is a `SourceProgressMarker` — the unit bound into the manifest and gated by the commit rule.

### 7.1 What the commit rule does not cover

The commit rule protects records the engine **read**. It says nothing about
records that stopped existing before the engine got to them, and for Kafka that
is a real and silent condition.

`auto_offset_reset` defaults to `earliest` (`kafka_source.rs`). The engine itself
finds where `latest` starts a partition, and gives `rdkafka` `earliest` in both
cases, so a position that is gone is never read on from the end. Where a restart
resumes a partition is decided first (#614):

- **From the ledger** — when the ledger holds a committed batch for the
  partition (this topic, partition and consumer group), except in the two cases
  below. The partition resumes
  after the highest last offset of the committed batches of the topic's
  current id (the broker's UUID for it, which the progress marker records and
  a recreated topic does not keep), whatever the group's committed offset
  says; for batches recorded with no id, the last offset of the newest one,
  newest by `(created_at, batch_id)`. An engine never creates a row below the
  newest one in its ledger, so a host clock that is set back does not change
  which row is newest (#714); a SQLite ledger an earlier release wrote across
  such a step resumes at the lower of the row created last and the row written
  last. A partition whose committed batches are
  all of another id is a recreated topic: it is read from the beginning of its
  log, not from them and not from the group's offset (see below). So is a
  partition whose committed batches have no id, when a batch of another
  partition of the topic has another id than the current one: nothing tells
  which topic they are of. Where every batch of the topic has the current id or
  none, they are used. An engine that starts while the broker does not give the
  id resumes after the newest batch, and decides this again with the first id
  it gets. The ledger decides, not the group's offset, because the offset
  commit carries no group generation, so Kafka accepts it from an
  engine whose claim on the batch has moved on, and only the ledger's commit
  is fenced. The group's offset is still committed, for lag monitoring, and a
  restart moves it up to the ledger's position when it is behind.
  A topic id names an incarnation of the topic, not the lineage of a partition's
  log. A partition truncated by an unclean leader election
  (`unclean.leader.election.enable`, off by default) keeps the topic id and
  reuses offsets it had already handed out, so taking the highest end would
  resume above the replacement records once the log regrows past it. The
  ledger sees the reuse: two committed rows of the same id whose ranges
  OVERLAP archived offsets a second time (the A, B, C sequence does not,
  because C fills the hole below B). Such an id
  resumes from its newest committed row, as rows with no id do: a re-read of
  the replacement records, never a skip. Retention keeps every row of an id
  while the id is unresolved (its highest end is above its newest row's end),
  so the overlap is still there to be seen; once the newest row has caught up
  with the highest the rows below are history. A truncation to an offset below
  the oldest row retention kept is not seen. The adapter also reports a
  truncation it sees (`recreated_or_truncated`).
- **Under `latest`, from where the group started it** — a partition with no
  committed batch and no offset of a batch in the group. The end of the log is
  another one at each start, so the engine asks for it once, reads from there
  and commits it as the group's offset before anything is archived. The offset's
  metadata says that it is a start and names the topic id. It is no progress:
  a rewind, the loss counters and `audit-coverage` never take what is below it
  for archived. It is committed again every 10 minutes, since a broker forgets
  the offsets of a group without members, and a failed commit is tried again
  after one. It is written only over nothing or over a start that is no lower.
  So of two engines that start the group together the lower start wins. Both can
  find nothing, and the higher start be committed last. The engine therefore
  looks again 10 seconds after its first commit and puts a lower start back; if
  the one that has it stops before that, the higher one stays. An
  offset that a batch or an operator put there also stays. The engine then reads
  on from where it is, and a restart begins at that offset unless the ledger has
  a batch by then. In a topic that was recreated while the engine ran, the start
  is written over any offset, which can be the old topic's. A partition for which the group has nothing begins at the
  beginning of its log if the group has read the topic before (it has an
  offset for another partition, or the ledger a batch), or if the topic id is
  not the one the start names; else at the end. If the group's coordinator or the
  partition's leader does not answer, the partition waits, and the others are
  read. The end its log had when it was first asked for is then found by the
  records' timestamps: a record that is older by its timestamp is skipped, and
  the WARN line says so. It is found that way too when the answers took a second
  or longer. If the leader does not look offsets up by time, the partition starts
  at the lowest end it has told since the first question, and a WARN line says
  what can be missing.
- **From `Offset::Stored`** — every other partition. librdkafka resolves it
  from the group's committed offset, or from `auto.offset.reset` when there is
  none. These are a fresh store, a partition with no committed batch yet, and,
  only where `auto.offset.reset` is not `latest`:
  - a group with no committed offset for the partition. The partition is read
    from the start of its log, and records still in it are archived again.
    Deleting the group is how an operator asks for that; deleting a topic
    deletes its group offsets too;
  - a broker that could not be asked for the group's offset, when no batch of
    the partition has a topic id: nothing then tells whether the topic was
    recreated. The protection against a stale engine's commit does not apply to
    that run.

  Under `latest` both would start at the end of the log and skip what was
  written while the engine was down, so the ledger is used. That holds while the
  log still reaches back to the ledger's position: if retention has removed it,
  the engine goes on at the oldest record that is left, and counts the ones that
  are gone.

  The group's answer is kept, with the topic's id. As long as no record of such a
  partition was read, it is assigned again at that offset by number: the group's
  own can have expired by then, and `rdkafka` would begin at the oldest record.
  Without a topic id, or with another one, the group is asked again instead,
  because the topic can have been created again. Move a group's offsets by hand
  only while the engine is stopped: Kafka's tool does not refuse it for a group
  whose consumer assigns its partitions itself, and the engine does not look.

  Where the ledger is used without an offset of the group to compare it with, or
  the group only has a start, the
  engine first asks where the partition's log ends. If that is below the
  position, the topic was recreated or its log was cut short, and the partition is
  read from its beginning. If the partition's leader does not answer, the
  partition is not read yet and is asked about again. Each leader is asked by
  itself and gets a share of the time, so the partitions of the others are read
  meanwhile. The partition left
  out is named in a WARN line with the reason and how long it has waited, and
  counted as `start_deferred`.

While running, the partition list changes in ways a restart never sees, and
`latest` must not skip what arrived meanwhile (#675):

- **A partition added to a topic being read**, **a topic that listed no
  partitions when first asked for** (created moments later, or not yet known to
  the broker), or **a topic first read after the engine started** (discovery
  lists every topic each cycle, so it was created since) starts from the
  group's committed offset, else, under `latest`, from its **beginning**:
  every record in it is newer than the start `latest` promised when the engine
  began reading. Partition counts are re-checked every cycle from discovery's
  own listing (with no listing, one metadata request every 30s), so a new
  partition is assigned within a cycle. An answer with no partitions is never
  cached. When the start cannot be established, the partition waits, never
  assigned at `Offset::Stored`.
- **A whole re-assign** (the topic set or a partition count changed, a record
  was rejected, a poll failed) first pins every partition that stays assigned
  and is still waiting at `Offset::Stored` under `latest` where it started. A
  partition whose start cannot be established is left out and asked again
  10s later; every other partition is assigned and read. A partition whose
  records in a pass were all rejected or discarded is pinned at the first of
  them.
- **A failed partition lookup**, or a topic answer carrying an error other
  than "unknown topic", serves the topic's last known list.
- **A deleted and recreated topic** is read from its beginning, whatever the
  group's offset and `auto.offset.reset` say. The engine tells it by the topic
  id, which it asks for every minute, and at once when offsets or partitions
  suggest it (fewer partitions than before, a topic that lists partitions again
  after listing none, or an end offset below the position held). Offsets alone
  cannot tell a recreated topic from a truncated log, and a new log that is
  already longer than the old position answers that position without an error.
  When the id changed, the engine forgets every position of the old topic,
  leaves the topic for five seconds so that brokers which have not learned of
  the new one do not serve the old log, takes a new consumer, asks for the id
  again, and starts each partition at the first offset its log holds. What it
  read of the new log before that is recorded under the old id and archived
  again (a duplicate, never a gap). A range of the old topic that is still in
  flight is archived and settles without a source commit; one that failed is
  gone with the topic, and is reported and retired (SUPERSEDED).
  A failed range is never read again on an id that is up to a minute old: the
  offsets of the new log would be archived as that range, and the loss would
  have no name. The engine asks for the id before it reads the range, and once
  more before it keeps what it read, because the topic can be recreated in
  between. Only the id the range was read under lets it go on. If another one is
  given before the read, the range is given up, and reported at the end of that
  pass with every other failed range of the topic, each less what was archived of
  it. If it is given after the read, what was read is dropped and the next pass
  asks again. A broker that lags can then still name the old topic while the
  partition's leader serves the new log, so as long as the range waits, its own id
  counts only when it is given twice, 30 seconds apart. That does not hold for a
  range given up before the read, for it no longer waits: the engine takes the old
  id back when it is given twice while the new topic is not read yet, and once
  more after that, in about 20 seconds
  ([limitations](reference/limitations.md)). With no answer, no id, or the id of an older
  topic, the partition is not read (`start_deferred`) and the engine asks again
  after 30 seconds; other partitions are read. `process-once` names each partition
  that waits and does not print `no records available`. A range recorded without a
  topic id is read again without this check.
  Without a topic id (a broker before Kafka 2.8, or one that refuses to say) the
  engine keeps its position, and the records of the new log below it are skipped:
  see [VtopKafkaTopicRecreated](operate/runbooks.md#vtopkafkatopicrecreated).

Each of these logs what happened, what the engine did and what the operator
should check, with the topic, partition and offsets as fields, and counts in
`vtop_kafka_partition_events_total{event}`.

When retention has already removed records past that position, the client's reset
applies by two different routes, and both end the same way:

- **After a restart** — the partition is assigned at the position above, which
  the broker answers out-of-range (or, at `Offset::Stored`, has no committed
  offset to resolve), and the reset applies.
- **While still running** — the assignment is sticky and ordinary lag does not
  seek at all; the pass seeks only where the desired offset diverges from what
  librdkafka would deliver next. A consumer that simply falls behind therefore
  keeps fetching forward until the broker answers out-of-range, and the reset
  applies there.

Either way a consumer overtaken by retention resumes at the **new** earliest offset.
The gap between them is data that was never batched, never manifested and never
verified. The engine compares its position with the start of the log once a
minute, and again when a record that comes is not the next offset. It counts the
gap in `vtop_retention_lost_records_total` and logs it. What it cannot count is in
[retention loss](../observability/README.md#retention-loss).

This is not a defect in the commit rule; it is the boundary of what a
commit-after-verification design can assert. Every guarantee in this document
about replay safety, manifests and verification applies to a record once the
engine has seen it. **Size retention above worst-case lag, and monitor consumer
lag independently of VTOP**: VTOP says that records were lost, not that they are
about to be.

### 7.2 Rotation and truncation of file and spool sources

The file and syslog-spool adapters keep one read position per **path**, and a
position is only meaningful for the file it was taken from. Two things break
that, and the adapters now check for both on every read, against the open
descriptor (`fstat`) rather than a second path lookup:

- **Rotation** (rename or replace): the inode at the path differs from the one
  the cursor last read.
- **Truncation** (`copytruncate`, an in-place truncate): the same inode, now
  shorter than the read position, or than it was when it was last read. After a
  start that is the length in the last committed row. For a syslog spool it is
  also the length in the rows that are not committed, but not in one that is
  known to be older than that row or than the last batch that begins at byte 0
  (`longest_since` in `engine.rs`).
- **Replacement at the same inode** (#578): a freed inode number handed to the
  next file created, or a file rewritten in place that has already regrown
  past the read position. Inode and length both agree with the old file;
  its first bytes do not. Every read fingerprints the file's first page
  (SHA-256 of its first `min(length, 4096)` bytes, read through the same
  descriptor), records it in its markers (`content_fingerprint`), and checks
  the fingerprint the previous read took against the file's first bytes. A
  file under one page fingerprints all of itself, so the fingerprint grows
  with the file; the check compares the old fingerprint's length of the new
  file, so an append is never taken for a replacement. A file that was empty
  at a read takes no fingerprint and proves nothing at the next one.
- **A spool made at another time** (from v0.13.0): a new syslog spool with the
  inode number and the first page of the old one, and no shorter. Spool rows
  have no hash of the bytes behind the first page, so the birth time tells
  (`born`, below), where both are known. A file is told by its bytes instead.
  If three reads in a row find the spool made at another time and nothing else
  changed, not the line that was read last either, the filesystem makes the
  time up. It is then not looked at any more
  for that spool until the next start, and a WARN says so. Where a time is not
  known or not looked at, a running engine still compares the line that it read
  last, where that was. A start does not know that line.

In either case the new content is read from **byte 0**, and the cursor's
committed point returns to 0 with it. Before this was handled, a read position
from the old file was applied to the new one: a new file shorter than the
position produced nothing until it outgrew it and then started mid-line, and a
longer one silently lost its first bytes (#558).

What follows from that, in the engine:

- **A buffered window is sealed at the discontinuity.** A read that does not
  start where the buffered window ended (a different inode, or a start that is
  not the previous end) is not merged into it; the old window becomes its own
  batch. A merged batch carried a start from one file and an end from the
  other, a range nothing could re-read or reconcile.
- **A late commit cannot move the restarted cursor.** A batch read before the
  rotation commits after the cursor has restarted; its offset names a place in
  a file that is no longer there. Its ledger row commits (the archive has it),
  but the cursor stays on the current file.
- **Replay refuses a range from a file that has changed.** The old bytes are
  not at those offsets any more, and rewinding the new file there would archive
  its middle as though it were the lost range. The adapters return an error
  when the inode differs from the marker's, when the file is shorter than the
  range's start, or (file sources, whose markers record the length at read
  time) when it is shorter than it was when the range was read. A spool marker
  without an inode keeps the older size-only check, and a spool truncated and
  regrown past the range's start cannot be told from the original. A file
  source then looks for the file the range WAS read from, and re-reads the
  range from it when it can prove it is that file (#621, below). How the
  engine reports a refused rewind is described in section 13.
- **Commits are applied in the order the windows were read**, not the order
  their uploads finish. A rotation seals the old file's window and starts a new
  one in the same cycle, so both are in flight at once; committing the new
  window first would leave the old file as the most recent commit and make the
  restart seed name a file that is gone.
- **A late commit is settled against the generation its range was read in.**
  The adapter starts a new generation each time it restarts a cursor on a
  rotated or truncated file, and remembers which generation every range it
  handed out was read in. A range from an older generation never moves the
  cursor, however the file looks by the time its commit lands - a
  `copytruncate`d file that has regrown past the old range's end is otherwise
  indistinguishable, by inode and length, from the file the range was read
  from. The record is in-process: after a restart a commit falls back to the
  inode and length test.
- **A restart seeds the cursor with the inode** the offset came from
  (`StateStore::committed_cursors`: the most recent committed batch per path -
  the one created last, which is the window read last - with its own inode
  and offset, never a maximum: after a `copytruncate` the inode is unchanged
  and the old content's higher offset would skip the new content's first
  bytes). A file replaced while the engine was down is read from its first
  byte instead of from the old file's high-water mark. Ledger pruning keeps
  exactly this row for every path, so the seed is the same before and after
  any prune. The seed also carries the length the
  most recent committed batch saw its file at (`file_size` in the marker), so a
  `copytruncate` while the engine was down is caught even when the file is
  still longer than the committed offset, and the content fingerprint, so a
  replacement at the same inode is caught too. Syslog-spool markers record
  their length and fingerprint since #578, and when the spool was made since
  v0.13.0; a spool seeded from an older row has the inode and the offset only.
  File markers also record, since #620, the fingerprint of the page that ends
  at their `end_byte`, so the seed
  catches a rewrite that kept the first page as well (below).
- **The bytes below the read position are evidence too** (#620). Every file
  read fingerprints the page (at most 4 KiB) that ends where it stopped,
  from the bytes it consumed, and the next read - and a seed after a
  restart - checks that the file still holds those bytes there, through the
  descriptor it reads from (one extra read of at most a page; two after a
  rewind moved the position off the page's end). A file rewritten in place
  with the same first page, or a reused inode whose new file starts like
  the old one, fails it - and is read from byte 0 - when its bytes in that
  page differ from the old file's; one that repeats them too is not caught
  (see the limits below). A late or recovered commit is judged the same way
  against its range's end, so one whose generation record was evicted (more
  than 256 ranges issued since) or lost to a restart cannot carry the
  cursor into rewritten content whose page below that end differs.
- **Late commits, rewinds and `delete_after_commit` judge content too**
  (#578, #620): a range whose marker fingerprinted other first bytes - or
  other bytes below its end - than the file at the path now holds does not
  move the cursor, is not replayed into the new file, and does not delete
  it. Before, a same-length replacement at the
  same inode satisfied every test of `delete_after_commit`
  (`end_byte >= size`) and was deleted unread.
- **`delete_after_commit` deletes only a file that has stopped being
  written** (#619). A commit that covers a file to its end starts a wait
  instead of deleting it. It records what the file looked like (inode, first
  page, page below the end, length, mtime, ctime), and the file is deleted only once it has stayed
  exactly like that for `delete_quiet_seconds` (default 3600), timed on the
  engine's monotonic clock from that commit. With `delete_quiet_seconds: 0`
  there is no wait: the covering commit deletes the file at once, still
  through the lease, rename and check below, so never while a process has it
  open. The check runs again at the next commit or
  read pass. Until then the file is kept and read as usual. Before, the
  engine deleted the path the moment it caught up. Most appenders hold their
  log open with `O_APPEND`, so every later line went into the unlinked
  inode, which no path names, and was lost. That happened every time the
  engine caught up on a live file. The delete itself renames the file to a
  hidden name in the same directory (`.vtop-delete.<nanos>.<n>`, bounded
  and independent of the file's own name, so a name near the 255-byte limit
  still fits). The rename never replaces a file already at that name
  (`renameat2(RENAME_NOREPLACE)` on Linux, `renameatx_np(RENAME_EXCL)` on
  Apple platforms; elsewhere, or on a filesystem without the flag, an
  existence check first), and a taken name is skipped for the next. It then
  checks the renamed file again, and unlinks it only if it is still
  unchanged. A line appended between the decision and the rename is
  caught there, and the file is hard-linked back under its name and kept.
  Before, a check-then-unlink lost that line. A writer that opens the path
  for each write creates a new file once the rename has happened, and that
  file is read as a new source. A delete that fails for a reason that may
  pass (the open, the unlink) keeps the wait's result and is retried on the
  next pass. A rename aside that fails for a reason that will not pass by
  itself (`EXDEV` - a bind-mounted single file - `EACCES`, `EPERM`,
  `EROFS`, `EBUSY`) keeps the file, says so with the errno and what to fix,
  and is retried a quiet period later.
- **...and only when the store still has what an earlier run archived of it.**
  The ledger says that a batch was verified in the store when it was committed.
  A file can wait much longer than that for its delete: it was archived with
  `delete_after_commit` off, or the engine was stopped. By then a lifecycle rule
  can have expired the objects, or the bucket was lost and an empty one has its
  name, and the file is the only copy. So after a restart the engine asks the
  store (a HEAD request each) for the object and the manifest of every batch the
  file consists of, before it deletes a file that an earlier process archived a
  part of (`vtop-cli` `archive_check.rs`). What it committed itself since the
  start it has just verified, and does not ask for.
  - Everything is there: the file is deleted, by the checks below, which run
    after the answer. The answer holds for an hour from when the store was first
    asked about the file.
  - Something is missing, or an object has another size than the ledger says:
    the file is kept (`archive_missing`), and the store is asked again when more
    of the file is committed or at the next start. A WARN names each of the first
    five files in an hour and what is missing; the others are counted in one more
    line.
  - The store does not answer, or refuses, or its backend cannot tell a missing
    object from a refused request: the file is kept (`archive_unknown`) and the
    store is asked again after `delete_quiet_seconds`, at most a minute. That
    pause doubles each time, up to an hour. After eight such files the round ends,
    and the files it left out wait half as long.
  - A range of the file was read and is not archived: the file is kept, and looked
    at again after the same pauses. A start leaves the batches of another engine
    name alone while their claim runs, and reads on behind them, so the committed
    position can be past a range that failed. The question is asked of every batch
    of the file's inode that is not finished, whoever holds it: a committed batch
    that was made after it has to hold its range. One that was made before it does
    not count, because a file that is truncated in place keeps its inode. (If it
    was only committed after it, the file is kept though nothing is missing.) For a
    part of the file without any committed batch, a batch that was retired as
    `SUPERSEDED` keeps the file too: that state can say no more than that the
    source is past the range. A batch whose first page, or the page at its end, is
    not that of the file is of other content and does not count, also when it was
    committed under the same path and inode: a new file can get the inode of the one
    that was deleted. One WARN (`archive_range_open`), at most once a minute, says
    how many files are kept, and of the first one the range, the batch and who holds
    it. At DEBUG every file is named each time it is looked at. These files are
    counted as `archive_unknown`. They do not end the round, and neither does a file
    that was removed or changed since: that says nothing about the store. A file
    with a range that this engine reads again itself is not asked for before that
    range is archived.
  - A range of the file failed, and was read again when the file had other bytes.
    That read is archived, and the first bytes can be back in the file by now. Then
    they are in the file only, and the digest of what is read after that is of them
    too. So such a file is asked for also when this process archived all of it, and
    is held against the digest that the re-read recorded, in one read of the file
    beside the read passes, for however many ranges. If the bytes are others, or the
    re-read recorded no digest, the file is kept (`not_archived` or `unprovable`). A
    re-read below the position is known by its row, also after a restart. One
    through the descriptor of a file that had left its path is known to the process
    that made it; after a restart its row shows it if it has the end of the failed
    batch and another digest, or no digest at all. The digest of the row at the end
    of the file is compared in the same read: the file can have the bytes of the
    re-read then and its first ones a moment later. If two of these batches end at
    one byte and have different digests, the file is kept: it can hold the bytes of
    one of them only. The digests of 131,072 batches are held for a file, which takes
    5 MB. If more have to be compared, the file is kept as `unprovable`. After a re-read
    through a descriptor that is every batch of the file. The files that wait for a read
    of the ledger hold 524,288 together, and one more waits for a later round. An
    answer does not count if a range was read again since the question. To record
    that digest, a re-read goes on from the row that ends where it begins. This
    costs a read of less than 64 KiB, and it needs `delete_after_commit`.

  The requests run beside the read passes, for four files at once with four
  requests each. There are two requests for a batch: 2,000 for a file of 1,000
  batches, 20,000 for 10,000 files of one batch. One round is of at most 1,000
  files. `process-once` waits for the answers for ten minutes a run at most, and
  leaves the rest to the next one.

  A file that was renamed or copied, and read on from where its original was
  archived to, has no row of the bytes below under its own path. The rows of its
  original are asked for then. They are found by what they recorded of the
  file's bytes: with the inode the first page and the page at the row's end for a
  renamed file, the digest of every byte below the row's end for a copy. That
  reads the ledger from end to end, once for all files of a round, once more
  for each time that a copy was made of a copy, and once more for each further 16
  rows that a copy can have been read on from. If a part has no committed batch in
  the end, one more read looks for retired ones, where the file or an original
  has any. Eight times at most. It hashes the
  copies. A scan notes only the names (at most 64 for a file), those rows (at
  most 16 at a time) and retired batches (at most 64). The committed batches are
  then read by those names from an index, at most 500 or so at a time, and asked
  for as they come, so the memory it takes does not grow with the history of a
  file. A file with more names is kept until somebody removes it
  (`archive_unknown`), and so is one that is not found in eight reads. One with
  more retired batches is kept until somebody removes it. The files of a round have no answer if more than 1,000 batches
  were created at one instant, which no engine writes. The rows that a scan saw
  are added up and compared with those that are read afterwards: if one was pruned
  in between, the file has no answer and is asked for again later. The same is done
  with the batches under the file's own path, if they are more than 500: they are
  read once without a question to the store.

  If the ledger has no committed batch of a part of the file in the end, the file is
  kept, and counted as `unprovable`. The batch was pruned
  (`engine.ledger_retention_days`), or it failed and its row was never written: the
  ledger does not tell which. So a batch that keeps a file does not have to stay in
  the ledger for that. One WARN (`archive_no_row`), at most once a minute, says how
  many files these are, and the bytes of the first; at DEBUG each one is named. Such
  a file is looked at again when more of it is archived, and at each start. A file of
  one batch always has its row, because the newest row of a path is never pruned.
- **A configured path that is a symbolic link is never deleted.** A rename
  moves the link, not its target: #631's delete removed the link, left the
  target, and dropped the cursor, so a writer still writing to the target
  was never read again. The file is kept, and the warning says to point the
  pattern at the target.
- **...and only on proof that no process has the file open** (#619, after
  #631). A quiet file is not a closed one. With the quiet period alone, a
  writer that held the file open lost its lines three ways: it was silent
  for longer than the period and then wrote again; its write landed between
  the final check of the renamed file and the unlink; or it opened the file
  while the delete was under way and wrote after it. So the delete takes a
  Linux write lease (`fcntl(F_SETLEASE, F_WRLCK)`, `vtop-adapters`
  `write_lease.rs`) on the file before moving it aside, and holds it until
  after the unlink. The kernel grants it only when the engine's descriptor
  is the file's only open file description: no other process, and no other
  descriptor of this one, has it open, for reading or writing, mapped
  included (but see the limits below for an overlay). While it is held, any open of the file breaks it, and the
  opener waits until it is released. So:
  - a writer that still holds the file - silent however long - makes the
    lease fail, and the file is kept; the wait starts again;
  - a writer that opens the file after the lease is granted breaks it. The
    final check sees that, the file is put back under its name, and only
    then is the lease released, so the opener gets a file that still has
    its name (unless a new file has taken the name since the rename; see
    the limits);
  - an open of the path that starts after the rename finds a new file. One
    that started before it may have resolved the path to this file and not
    yet reached the lease, so the lease is held for a grace of 50 ms after
    the rename before the final check (review of #689). With writers that
    open, append and close in a tight loop and no grace, a harness that
    copies the delete's steps lost lines; with 20 or 50 ms it lost none.

  Leases are per inode in the kernel, so the check also sees a writer in
  another container sharing the volume, which a scan of `/proc/*/fd` cannot.
  The engine's own descriptors count too: the descriptor kept to re-read a
  file's outstanding ranges (#621) is the one the lease is taken through,
  and the descriptor the covering commit checks the file with is closed
  before the delete. The final checks run through the leased descriptor,
  since opening the renamed file again would break the lease. A break sends
  the holder a signal, SIGIO by default, whose default action ends the
  process, so the lease is set to signal SIGURG, ignored by default, and
  then to signal no one.

  This is the only `unsafe` in the engine's `src/` trees: `fcntl` with
  integer arguments on a descriptor a borrowed `File` keeps open for the
  call, behind a safe wrapper (`write_lease::take`, `WriteLease::intact`,
  and the release on drop), with a `SAFETY` note on the one block.
- **Where there is no such proof, the delete is refused.** The lease needs
  Linux, a local filesystem, the engine running as the file's owner or with
  `CAP_LEASE` in its effective set (otherwise `EACCES`), and
  `fs.leases-enable` on. "Local" is checked by `statfs` type against a list
  (ext2/3/4, xfs, btrfs, tmpfs, overlay, f2fs, zfs, bcachefs) before a lease
  is asked for: a lease counts only the openers its own kernel sees, so on
  NFS, CIFS, CephFS, GlusterFS, virtiofs, 9p or sshfs it could not see a
  writer on another machine or on the host of a shared folder, and kernels
  from before leases became opt-in per filesystem grant one on FUSE anyway.
  A lease error that may pass (anything but `EACCES`, `EPERM`, `EINVAL`,
  `ENOSYS`, `EOPNOTSUPP`) is a failed delete, tried again. Without the proof
  the fully archived file is kept, and a warning names the reason and the
  remedies; the candidate is dropped, so the refusal is said once per
  covering commit rather than retried every pass. On a platform other than
  Linux the engine also says so at startup. `delete_without_open_check:
  true` restores deletion on the quiet period alone there, and with it the
  losses above, by the operator's choice. Where the lease can be had, it is
  always taken, and a file some process holds is kept whatever that key
  says.
- **macOS.** The engine's open-file check is a Linux write lease, and it
  has no check on macOS (`write_lease::take` answers that it cannot tell;
  `libproc` and `lsof` see a snapshot, as a `/proc/*/fd` scan does). So a
  fully archived file is kept there unless `delete_without_open_check` is
  set. The file source's lib tests run on macOS in CI (the
  `file source (macOS)` job) with the opt-in, because that is the only way
  a delete happens there. Tests that need a lease run on Linux only, and a
  test pins the default refusal on macOS and the other Unix platforms.
- **"Unchanged" is one identity test**, `continuity::proves` (#647), the
  test every identity decision shares: the same inode, the first page
  (#578) and the page below the committed end (#620's tail fingerprint),
  plus the exact length, and the mtime and ctime the batch READ (the
  marker's, not the file's at commit time - review of #689: a same-length
  rewrite between the pages during the upload, or during the downtime
  before recovery commits, became the baseline and was deleted unread; and
  #619: the same rewrite with the mtime set back agreed with the marker's
  mtime, which is why the marker records the ctime too). The
  covering commit, the delete decision
  and the final check before the unlink all make it. Before #619 was
  finished, the delete had a test of its own, which passed a marker that
  named no first page on the inode and length alone, so a same-inode,
  same-length rewrite that landed before the commit was deleted unread; and
  on a platform without inode numbers it judged the size alone. Now
  anything unknown answers no: a marker with no inode or no first page
  never deletes a file. A file that is gone, or that fails the test in any
  way, is no longer a candidate, and is kept until a new commit covers it.
- **A moved mtime or ctime keeps the file** (#619). #631 restarted the wait
  when only the mtime had moved and the tail proved both pages unchanged,
  and deleted the file a quiet period later. But a same-length rewrite
  confined between the first page and the page below the end looks exactly
  like that - and with its mtime set back, like nothing at all - so it was
  deleted unread. Every write moves the ctime, and so does setting the
  mtime back; no process can set the ctime. So the candidate records it,
  and any change of mtime or ctime ends the candidate and keeps the file,
  with a warning to remove it by hand once it is known to hold nothing new.
  A touched drop now stays: keeping a touched file costs disk, deleting a
  rewritten one cost its lines. The ctime is checked up to and under the
  lease; after the delete's own rename, which moves it, the check is the
  lease, which nothing can write past without breaking. The deletes run on
  the blocking pool, as many at once as the reads.
- **The wait is in memory, so a restart starts it again.** The seed re-arms
  it with a fresh clock, but only from a row that names the inode and the
  first page, and whose batch saw the file end at the committed offset. A
  batch that read part of a longer file never arms a delete from the seed:
  a same-inode rewrite cut back to the committed offset would otherwise be
  deleted before the first read's continuity check could see it. The file
  must also still have the mtime the batch recorded
  (`CommittedCursor::observed_mtime`, the marker's `mtime`), tail
  fingerprint or not: a same-inode, same-length rewrite while the engine was
  down agrees with everything else the seed records. A row with no mtime,
  or a file whose mtime moved, leaves the delete unarmed, and the file is
  kept with a warning. So must the file's ctime equal the one the batch's
  read recorded (`CommittedCursor::observed_ctime`, the marker's `ctime`,
  #619): a rewrite that also sets the mtime back is caught by the ctime the
  read recorded, and the candidate keeps that ctime, not the one read at
  the restart. The covering commit makes the same check, so the same
  rewrite between a batch's read and its commit is caught too, with its
  own warning (`metadata_changed`). Since v0.13.0 such a file is compared with
  what was archived before that is said (below). A row written before v0.10.0 has no
  ctime and arms as before, on the mtime alone, with the file's ctime at
  the restart. It has no digest either, so since v0.13.0 the file is kept
  when the wait ends (below).
- **Hard links.** Deleting one name of a file moves the ctime of the
  others (#378 makes each its own source) and lowers the link count. The
  candidate records the link count (in memory), so another name's delete
  then keeps its file as `links_changed`, with a warning that names the
  change ("its link count changed since it was archived (from 2 to 1) -
  most likely another path this engine archived was deleted, or a hard link
  was made"). A hard link made after the commit keeps the file the same
  way. Nothing is lost: each name's copy is archived. The remaining names
  are removed by hand, or the patterns narrowed to one spelling. A name
  read and committed after the other's delete sees the file as it is then,
  and is deleted. Deletes are not serialised per inode in a pass, by
  choice: that would save disk on a configuration discovery already warns
  about. So names committed in one pass fall due together and their
  deletes run side by side: each holds the file open while it checks it,
  and moves its ctime when it moves it aside and back, so a name can be
  kept as `open` or `metadata_changed` because of another, and tried again
  a quiet period later. Those messages then add that the file had N names
  when it was archived and that another name's delete also causes this.
  In tests, one name was deleted and the rest kept as `links_changed`
  within five quiet periods. Nothing is lost on any path.
- With `delete_without_open_check` and no lease, a delete whose unlink fails
  after the move aside puts the file back, which moves its ctime; the next
  attempt then keeps the file and says so, rather than trusting a ctime it
  cannot vouch for.

- **A file is not deleted while a failed range of it is not archived.** The
  position can be past such a range, and at the end of the file. The delete waits
  until the range is archived, and at a start until its ledger rows are judged. If
  the range was given up, the file stays, is counted as `not_archived`, and a WARN
  names it: what is left of the range can be in that file only. The mark names the
  inode and the bytes, not the content. So if the file was written again in place, and
  the later content of the same range is archived after the earlier one was given up,
  the mark goes, and the file can be deleted.

- **...and only if the file still holds the bytes that were archived.** A file can be
  written out of order: a download in several streams, a copy that sets the length
  first, a client whose writes arrive late over a network. A read that passes over a
  part that is not written yet gets NUL bytes, and archives them. When the part is
  filled later, nothing above shows it: the times are compared with those of the
  *last* read, and the pages with the first one and the one at the end. Before
  v0.13.0 the file was then deleted, with the only copy of that part. Now, before the
  rename, the file is read once more from its start to the archived end, and its
  SHA-256 is compared with the one that the last batch recorded of all bytes below
  its end (`prefix_digest`, `file_source/before_delete.rs`).
  - Other bytes: the file is kept for good, is counted as `not_archived`, and a WARN
    says so once in each process.
  - Other times than those of the last read (a touch, a chmod, or a part that was filled
    without the file growing): the file is kept in any case, and compared to say which it
    was. With other bytes it is counted as `not_archived`, else as `metadata_changed`. This
    needs no lease. It does need the store's answer about what an earlier run archived of
    the file, as a delete does: a file with a range that is still open, or with an object
    that is gone, is kept for that reason and not called archived. If the times move while
    the file is compared, what was compared is dropped and the wait starts again.
  - No digest to compare with: the file is kept, is counted as `unprovable`, and a
    WARN says so for the first one in an hour, an INFO for the others. That is so
    for a file that a release before v0.12.0 archived a part of. It is so
    for a file whose last 64 KiB below the committed end changed before a restart
    read on from there. And it is so for a file that, with the delete still off, was
    renamed while a batch of it was on its way, or had a batch that failed. With the delete
    on, the digest at the end of each read is kept until the read is committed, for the last
    256 reads of a file. So a file that is read again from a failed batch has its digest,
    also if a batch below that one is still on its way.
  - The file cannot be read at some byte: it is kept, is counted as `failed`, and is
    tried again from there after the quiet period. A disk can take many seconds to report
    a bad block, and no source is read meanwhile.

  The cost is one sequential read of each file that is deleted, and one SHA-256 of it.
  A file whose times moved costs the same and is not deleted, so it is read again after each
  start, and in each run of `process-once` without a quiet period. A `chown -R` or a restore
  over the source directories, or a program that sets the times of its files after they were
  read, makes that all of these files. They share the time below with the files that are
  deleted.
  After the default quiet period of an hour the file is as a rule no longer in the page
  cache, so the read comes from the disk.
  It is done under the lease, which is looked at after each 1 MiB, so a process that opens
  the file waits for one such read at most, and the file is then kept as `open`.

  No source is read meanwhile, so the time is limited. A commit compares the first
  1 MiB. A pass compares up to eight files at once and none for longer than a second.
  It starts no further file once they have been read for eight seconds together, so
  this takes about one second, two at most. What is left goes on in the next pass: first
  the file that has waited longest, then the one with the least left to compare, then the
  next of the first kind, and so on. So small files do not wait for a large one, and every
  large one comes to its end. `vtop_file_delete_waiting_bytes` says how much is left.
  `process-once` makes further passes until nothing is left. An engine that stops
  waits for the attempts that run, starts no long one, and leaves the rest for its next start.

  What earlier passes compared still counts in the next one if the file's times have not
  moved: every write moves the ctime, one through a memory mapping too. On a filesystem
  in memory (tmpfs) such a write need not move it. An overlay, as the root of a container
  is, can have its upper directory in memory and does not say so. On both a file is compared
  in one attempt, however long that takes, so a long one is deleted there too. No source is
  read meanwhile. If it takes longer than a second a WARN names the file and its size:
  `comparing this file with what was archived takes longer than a pass has for it`. An engine
  that is stopped just then waits until it is done. If it is killed instead, the file stays and
  is compared from its start later. After the last read the file's times are compared once
  more, for where no lease can be taken.

Limits, stated plainly:

- **Where the engine cannot check that no process holds a file open**, it
  keeps the file (above). With `delete_without_open_check: true` it deletes
  on the quiet period alone instead, and a writer that keeps the file open
  loses lines in two windows:
  - it is silent for longer than `delete_quiet_seconds` and then writes
    again: it writes into a deleted file;
  - after that same silence, its write lands between the delete's final
    check of the renamed file and the unlink.

  Each such delete is counted as `deleted_unchecked`, not `deleted`, and
  logged as "deleted P without proof that no process had it open", with
  the reason no lease could be taken and what a writer still holding it
  loses: a warning the first time in a process, then at info, so a
  directory of thousands of files does not log thousands of warnings. Any
  increase of `vtop_file_delete_decisions_total{outcome="deleted_unchecked"}`
  means an operator is living with these two windows. The opt-in is the
  only way a file is deleted on macOS, on NFS or FUSE, and for another
  user's file when the engine lacks `CAP_LEASE`.

  Scanning `/proc/*/fd` was considered and rejected as the check: it is
  Linux-only like the lease, it needs privileges to see other users'
  descriptors, and it cannot see writers in other containers' PID
  namespaces, which is exactly where a sidecar deployment puts them.
- **With the lease, these windows are left**:
  - an open of the path that resolved it to the file before the rename and
    then stalled in the kernel for longer than the 50 ms grace before
    reaching the lease;
  - a process that opens the file by its hidden name
    (`.vtop-delete.<nanos>.<n>`) between the final check and the unlink,
    which nothing has reason to do.
  - **on an overlay**, a process that mapped the file (`mmap`) for writing and closed its
    descriptor. The lease does not see such a mapping there. The file can be deleted after the
    quiet period, and what the process then writes is lost. If the overlay's upper directory is
    in memory, a write through it while the file is compared is not seen either. On the
    filesystems below an overlay, and on tmpfs, a mapped file is kept as `open`. Keep files that
    are written through a mapping on a volume.

  Either open of the first two gets the unlinked file once the lease is released. If it
  broke the lease by the time the unlink returns (the engine checks the
  lease right after it), the engine logs an error ("deleted P after a
  process opened it between the final check and the unlink ... what that
  process writes to it is not archived") and counts `opened_at_unlink`;
  one that breaks it after that check, before the lease is dropped, is not
  seen. A process that reaches the file through another hard link writes
  into a file that keeps that name, so its lines are not gone; they are
  archived only if that name is a source this engine reads (#378). If such
  an open breaks the lease at the unlink, the engine says which: a warning
  naming the other source ("the file is still named Q, a source this
  engine reads ... nothing to do"), or, when no source this engine reads
  names the file, an error that the lines are NOT archived and that the
  other name needs a pattern. Either is counted `opened_at_unlink`.

  **The 50 ms grace is a bound, not a proof.** An open of the path that
  began before the rename and spends more than 50 ms in the kernel before
  it reaches the file can still land after the unlink; what it writes is
  not archived. The engine counts `opened_at_unlink` and logs the error
  only for an open that has broken the lease when the unlink returns (see
  above). Two tests make the late open deterministic, with an `O_PATH`
  descriptor taken before the rename and opened through `/proc/self/fd`
  later, each waiting for `/proc/locks` to show the lease breaking: one
  that lands in the grace keeps the file, and one that lands between the
  final check and the unlink is logged and counted. With writers that open, append and close
  in a loop, 20 and 50 ms lost nothing in the #689 harness; the ignored
  test `delete_race_stress` repeats that run, nightly in
  `.github/workflows/extended-tests.yml` on tmpfs, ext4 and overlay, for
  120 s on each.
- **A file left under a delete's hidden name is archived as a source of
  its own.** A crash between the rename and the unlink leaves the file
  under its hidden name, never deleted unchecked; a put-back that finds a
  new file at the path (an `O_CREAT` writer recreated it during the grace)
  leaves it there too. Either can hold a late write: the crash releases the
  lease, and an opener that waited on it then writes into that file. So
  discovery, with `delete_after_commit` on, also lists `.vtop-delete.*`
  files in each pattern's directory, warns once per file, and archives them
  - the bytes already archived again, as a duplicate, with any late write -
  and then deletes them like any other file.
- While the lease is held - the grace and the checks around it - an open of
  the file waits (up to `fs.lease-break-time`, 45 s by default, if the
  engine were frozen), and an `O_NONBLOCK` open fails with `EWOULDBLOCK`.
- **Every decision is said** (#619): each delete, and each file kept, logs
  one line naming the path, what happened, what the engine did and what to
  do, with `path`, `inode` and `archived_bytes` as fields - for example
  "not deleting P: 6 bytes were appended after the commit that archived its
  first 8; they will be archived next pass", or "not deleting P: the rename
  aside failed (EXDEV: ...)". A refusal that will not change is a warning,
  said once per covering commit; one that repeats while its cause lasts (a
  process holds the file, the rename fails) is said once, then at debug.

- The **unread tail of a file renamed away** is not in the file at the path any
  more. If no pattern matches the new name, the file source reads it to its end
  through the descriptor it keeps
  ([below](#a-file-renamed-to-a-name-no-pattern-matches)); the syslog spool
  source keeps none, and the tail is not in the archive. If the rotated name
  (`app.log.1`) also matches a configured pattern, it is discovered as a source of
  its own. A spool is then read from byte 0. What a file is read from depends on
  when the rotation happened:
  - **While the engine was stopped, by rename (#748).** At startup, after
    every path's own seed, a matched file whose path's seed does not name its
    inode is resumed at the end of a committed row of *another* path. That
    happens only when the file is proven to be the row's file
    (`FileSource::recognise_rotated`). The row must name the file's inode and
    carry both fingerprints, the first page and the page ending at the row's
    end, and the file must hold both and be at least that long. The row's own
    path must no longer name the file: it is gone or holds another file. The
    row's directory must still exist on the file's filesystem: a rename never
    crosses a filesystem, and inode numbers are per filesystem. A hard link
    or symlink beside the file is an alias, not a rotation, and stays a
    source of its own (#378). A file matched under two or more new paths is
    resumed under none of them: one is an alias, and which one was renamed
    cannot be told, so each is read from byte 0. When several rows prove the
    file, the smallest end wins. Each resumed file is logged at INFO, naming both paths
    and the byte. This covers a logrotate-style shift too: `app.log.1` resumes
    from `app.log`'s row and `app.log.2` from `app.log.1`'s. Such a file's
    archive is split across two units of the coverage audit: (old path,
    inode) holds `[0, E)` and (new path, inode) holds `[E, end)`.
  - **While the engine runs, by rename (#748).** A cursor is per path, but
    the source remembers what its cursors read. When a read finds a path's
    first file, or another file renamed onto a path that has a cursor (a
    logrotate shift onto `app.log.1`), and that file is one another path's
    cursor read, the path resumes at that file's committed point
    (`FileSource::adopt_renamed`). The old cursor either still names the
    file (it has not read since the rename, or its path is gone) or recorded
    it when it moved on to the file that replaced it (at most 1024 such
    records, oldest forgotten first). The proof is the same test as the
    restart's (`continuity::proves`), with the evidence the old cursor holds:
    the file's inode, its first page, and one page below the old cursor's
    position, which is the page ending at the cursor's read position (at or
    above the committed point) or, failing that, the one ending at the
    committed point; and the file at least as long as it was last seen. It
    is made through the descriptor the read kept on the file it found,
    where the read kept one; otherwise (a failed read, or a pass that keeps as
    many as it may, below) the path is opened again and the inode checked
    before the proof. The
    old path must no longer name the file and must be on its filesystem, so
    a hard link or symlink beside it stays a source of its own (#378). The
    smallest committed point wins. The read that found the file, from byte
    0, is set aside, and the path is read again from the committed point in
    the same pass. Each resumed file
    is logged at INFO, naming both paths and the byte. The audit units are
    split as above.

    The resume point is the old cursor's **committed** point, never its read
    position. A window read under the old name but not yet committed when
    the file was renamed (a batch in flight, or a window the engine still
    buffers) is read again under the new name. It is archived twice when its
    batch commits, and still archived when the batch fails or the engine
    stops before the window becomes a ledger row. Resuming at the read
    position would skip it in that last case: a restart seeds the new path
    from its own rows, which would start above the window.
  - **A new file with the inode of a deleted one is not a renamed file.** A
    filesystem gives the inode number of a deleted file to the next new one. If
    that starts with all the old one held, such as a header, it has the same
    inode and the same pages. Up to v0.12.x it was therefore resumed at the end
    of the old one, and no row under its own path covered the bytes before that.
    So both recognitions above also compare three times: when the file was made
    (its birth time), its ctime now, and the ctime it had when the archived bytes
    were read, which the row and the cursor hold. The file that was read was made
    no later than that ctime, and no rename or write moves its ctime back; a new
    one was made after the old one was deleted, which is later. All three are of
    the filesystem's own clock. When they do not fit, the file is read from byte 0
    and an INFO line says so
    (`nothing shows that it is that file renamed and not a new one`).

    A new file can also be at the old path. The position is the path's own there,
    and bytes that are the same are archived under its name already. So it is not
    asked whether the file can be the old one, but whether it is surely another.
    First the times: made after the ctime of the last read, and changed no earlier
    than it was made. The old file itself can look like that. It was made while the
    clock was ahead, read after that was set back, and changed once the clock had
    passed that time again; and on overlayfs a file of a lower layer is given another
    birth time by the first write to it. So where the times say "new", every byte
    below the position is compared with the digest of what was read. If they are the
    same, the file is read on. If not, it is read from byte 0, with the WARN `file
    replaced at the same inode (made at ...)`. The digest is not known after a start
    from a row written before v0.12.0, after a start that also committed a verified
    batch above that row, once a failed range above byte 0 was read a second time
    without `delete_after_commit`, and for a file that was renamed while a batch of
    it was on its way. There the first page can
    stand for it: if it reaches as far as the position, as it does in every file of
    up to 4 KiB, it holds every byte that was read, and is compared instead. In a
    longer file the times alone decide, and the old file is read again from byte 0,
    once, and archived twice.
    While a descriptor is held on the old file its inode is not free, and nothing is
    asked. A file whose size and mtime are those of the last read is not opened, so
    not asked about either.

    The comparison reads the file up to the position, in blocks of 1 MiB. An INFO
    line says so (`are compared with what was read`). Sources are read in turn, so
    no other file and no other source is read or committed meanwhile: about 10
    minutes for 100 GB from a disk that gives 170 MB/s. The answer is remembered, so
    a pass does not ask again. A question about another end, such as that of a failed
    range, reads on from the highest end below it that was asked about before; with
    none, from byte 0. All of it is forgotten at a stop.

    NFS, some FUSE mounts and ext4 with 128-byte inodes give no birth time, and
    rows written before v0.10.0 have no ctime. There only a full first page counts:
    a renamed file that had less than 4 KiB when it was read is read again from
    byte 0. A longer one is resumed as before, so a new file with the
    same inode, the same first 4 KiB and the same 4 KiB below the old end is still
    taken for it. On a filesystem with birth times that takes a clock that was
    set back: the new file must be made while the clock shows a time no later
    than the ctime that the last read of the old one saw, and be changed after
    the clock has passed that ctime. A file that was really renamed after the
    clock was set back is read again from byte 0, however large it is.
  - **While the engine was stopped, by `copytruncate` (#748).** The copy
    (`app.log.1`) is a new inode holding a byte copy of the old content, and
    the original (`app.log`) keeps its inode but is truncated. The inode does
    not follow the bytes, and a matching first page and page at the end do
    not prove the copy holds the same bytes in between: two files can share a
    header and a page and differ in the middle, and resuming such a
    lookalike would skip bytes nobody archived. So a file marker also records
    a digest of every byte below its end (`prefix_digest`, ledger only, never
    in a manifest), which the file source keeps as it reads: the bytes are
    hashed with SHA-256 in 64 KiB blocks, each block's hash chained to the
    one before, and the digest at a position covers the chain value after
    the last whole block, the bytes after it and the position itself. After
    the renamed files, the source resumes a matched file by a row that ends at
    `E`, a committed row of another path (`FileSource::recognise_copies`) only when:
    its path's cursor does not already name its inode; exactly one row
    passes the cheap tests (another path and another inode, the row carries
    both pages and the digest, the file is at least `E` long and at least as
    long as the original was when the row was read, it starts with the
    row's first page, and the row's own path no longer holds those bytes:
    gone, another file, or the same file truncated or rewritten); the file
    holds both pages; every byte of it below `E` hashes to the row's digest;
    and its length, mtime and ctime did not change while it was hashed. The
    hash is one sequential read of the file up to `E`, on the blocking pool,
    once per such file and restart, only for a file that passed the cheap
    tests; a resumed file is not read below `E`, so it costs no more than
    the re-read it saves.

    The digest says which bytes were read below `E`, not that they were
    archived. A batch can fail and its range be cut away with the file before it
    is read again, while a later batch of the same content is committed. The copy
    still holds that range. So a copy is resumed where the archived ranges of the
    original stop reaching from byte 0 without a gap, which is `E` when nothing
    is missing (`file_source/archived.rs`). For that a start reads all rows of the
    original's path (`StateStore::for_each_file_range`), before recovery changes
    any, and only when a file passes the cheap tests above. The rows of its inode
    are gone through from the newest one back:

    - a committed range counts if the digest in its own row is that of the copy
      at the range's end. The digest is of the bytes as they were read, so the
      copy then holds in the range what the batch archived. Of the bytes below
      the range it says nothing; they need a range of their own;
    - the first committed row that does not match ends the walk. It is of other
      bytes, from before an earlier truncation, or has no digest, and so nothing
      older is used;
    - a row that was not committed, in any state, was read where an older
      content may have been read before. Of the rows before it, only those that
      end at or below its start count. A row whose first page the copy does not
      have is of other content and is passed over;
    - a row with `resume`, of a range that was archived later than what is above
      it (§13), has no digest and is passed over. The copy is then read from that
      range on, so it and what is above it are archived twice.

    The last two matter when two contents of a file begin with the same bytes,
    such as a header: what was archived of the older one is not taken for a range
    that the newer one lost. The rows cannot show it when nothing but those bytes
    was archived of the older content and the newer one's batch failed before it
    had a row; that looks like one file that grew. One WARN names the copy and
    the first gap. The rows stay as they are, so a start that is stopped before
    the copy's first batch is committed changes nothing for the next one. In
    v0.12.0 to v0.12.13 the copy was resumed at `E`, and a range below it that was
    not archived was skipped.

    Each resumed copy is logged at INFO, naming both
    paths and the byte, and its archive is split across two audit units as
    for a rename: (old path, old inode) holds `[0, E)` and (new path, new
    inode) holds `[E, end)`. The truncated original is read from byte 0, as
    before, when its own seed sees it shorter than `E` or not starting with
    its first page. One that regrew past `E` before the restart with the same
    first page and the same page below `E` is the same-inode limit stated
    below (`copytruncate` is racy by nature): its seed proves it, so the
    original resumes at `E`, and because its row's path still holds those
    bytes the copy is not resumed and is read from byte 0.

    A copy that is archived to its end has nothing to read, so it gets no row
    of its own, and the next commit of the original puts a row of new content
    in front of the one that proved it. So for the files that are still not
    named the engine then looks at what each file held before
    (`StateStore::for_each_replaced_content`, `FileSource::recognise_replaced`):
    the last committed row of each earlier content of a path and inode, which
    is a row whose successor begins below its end. The proof is the one above,
    every byte below the row's end included, and so is the resume. Two files
    can hold the same bytes without one being a copy of the other, so two more
    rules apply: the file was last written no later than the first row of the
    next content was created, and one row resumes one file. Of several rows
    that prove a file, the one with the highest end is taken, and of those the
    one replaced last. Where the copy is resumed is decided as above, but by the
    rows up to that content only: every row that is newer than the next committed
    row of the file, and that row, are left out. What is left is a separate file
    that starts with the same bytes, written before that time: those bytes are
    in the archive once. The restart position, the recognition of renamed files and
    the report of a rename do not use these rows.

    Keeping the digest costs one SHA-256 pass over every byte the file
    source reads, and per cursor a hash state and a position. A restart
    carries a file's digest on from its committed row: the first read from
    the seed reads the bytes after the last whole block below it again
    (under 64 KiB) and checks that they, after the row's chain value, give
    the row's digest; when they do not, or the row has none, that cursor
    records no digest until it reads the file from byte 0 again. A re-read
    of a rotated file, or of a range below the position, has one with
    `delete_after_commit` only. A file adopted by a running rename
    carries its digest on if all that was read of it was committed by then,
    and else records none. With `delete_after_commit` a rewind to the committed
    end carries that end's digest on. Without it, too: a file keeps the digest
    of each read that is not committed yet (72 bytes each, 256 at most), so
    that a range which is read again has one in its row, and drops them when
    all is committed. A pass holds at most 4,096 files with something
    uncommitted, so that is 72 MiB if each had 256, twice that with the room a
    growing list has, and one or two per file in practice.
  - **When a file was made (`born`).** The marker of a read's end also records
    the birth time that the filesystem gives for the open file, for files and
    spools, in the ledger only, as `ctime` is written. For a spool the marker of
    the read's start has it too, because a failed range is handed back by that
    one. A filesystem gives the inode number of a deleted file to the next one,
    and the two can have the same pages. Rows with the same time are of one file. Another time alone
    proves nothing (on overlayfs a file has a new one after its first write). A
    spool is read again from its start for it all the same, because its rows have
    nothing else to compare: that can archive lines twice, and loses none. A
    missing time is never a difference (a row of a release before v0.13.0, NFS, some
    FUSE mounts, ext4 with 128-byte inodes).
  - **What a start reads for this (#736).** The seeds are taken from the
    ledger a path at a time, so the rows themselves are not held. Only when a
    matched file is there that is not empty and that no seed names is the
    ledger read a second time, and only the rows that can be one of those
    files are kept: a row of its inode, or a row whose first page the file
    starts with. A file whose newest row has no inode (an early release wrote
    it) is not named by its seed either, until its next batch is committed.
    If such a file is still not named after that, the earlier contents are read
    from the ledger, once, and only the rows that start like one of those files
    are kept, never more than 8,192 at a time. When a file starts like one of
    the rows, all rows of that row's path are read as well, by an index. A start
    holds at most 262,144 of them, the newest ones; a copy that needs older ones
    is read from byte 0. The other reads take time with the number of batches in
    the ledger: each took 6 to 35 s with 1.1 million batches on a hosted runner.
    The source patterns are matched once at a start with no such file, and a few
    times more at one with.

    A copy with nothing new gets no row, so all of these reads are made for it
    and it is hashed up to its end at every start, for as long as a pattern
    matches it. With more than 64 such copies, the newest committed row of every
    file ever archived is held in memory while they are compared. A rotation to
    names that no pattern matches costs none of this.

    The file is looked at again when it is decided on. If its inode, for a
    rename, or its first page, for a copy, is not one the rows were picked
    for, nothing is decided on them: the ledger is read once more and every
    committed row of the file source is held until those files are compared.
    That happens when a new file shorter than 4 KiB is written to while the
    engine starts, when a longer one is cut short or its first page rewritten,
    when a file comes to a path, and when a file can be read that could not be
    before. With more than 64 new files every row is held from the second read
    on. The engine says so at INFO (`recognition_reads_every_row`), with the
    reason.
  - **Read again in part**, from the first range that the ledger does not
    prove to be archived: a copy whose original lost a range.
  - **Still a re-read from byte 0** (a duplicate, never a hole): a
    `copytruncate` copy made while the engine runs (recognition is a startup
    step); a copy whose row has no digest (every row written before #748, and
    those of a cursor that does not know every byte below its position, as
    above); a partial copy, shorter than the row's end or than the original
    was seen to be; a copy two or more rows could be of; a copy that changed
    while it was hashed (still being written); a plain copy whose original
    still holds the archived bytes, which is a source of its own, as an alias
    is; a renamed file that had less than 4 KiB when it was read, where its birth
    time or the ctime of that read is not known, and any renamed file whose ctime
    is now earlier than it was at that read, after the clock was set back; a copy
    of an earlier content that was written to after the original's
    next content was first archived, or whose row another file with the same
    bytes was resumed by, or, with more than 64 new files, whose row was read
    when the file was shorter than 4 KiB, or, with more than 8,192 rows that
    start alike, whose row is not among the 4,096 replaced last; a copy of which
    the ledger does not prove that its first bytes are archived, because the
    original was renamed after they were, their rows were pruned or are more than
    are held, or a range above them was read again (such a range is recorded
    without a digest); a row written before the
    fingerprints (#578, #620); a row that history pruning removed; any file
    under `delete_after_commit`, where recognition (of renamed files and of
    copies) and the running handover are all off because a file already
    archived to its end would never be read, so never committed, so never
    deleted; a file renamed while the engine runs that the source has
    forgotten (more than 1024 others left their paths since); and a renamed
    file the old cursor holds no first page or page below its position for (a
    cursor seeded from a row written before the fingerprints, which has not
    read since). The window in flight at a running rename is the duplicate
    described above.

  A failed range re-read from the rotated file, described below, reads on to
  the file's end, as a rewind of a file still at its path does, so in that
  case the tail is archived.
- `copytruncate` is racy by nature: lines written between the copy and the
  truncate are lost by the rotation tool before the engine can see them. If the
  file also regrows beyond the old read position before the next read, the
  truncation is invisible to the adapter.
- A file is identified by its **inode number, its first page, and the page
  below the read position**. An inode number can be reused: on a
  *different* filesystem by a replacement that happens to carry it (markers
  do not record the device), and on the *same* filesystem by the next file
  created after one is **unlinked**. Since #578 such a file is caught by its
  first bytes, and since #620 by the bytes below the read position, whatever
  its length. What is still not caught is a replacement that matches BOTH
  pages byte for byte - the same first 4 KiB and the same 4 KiB below the
  old position, such as a file restored from a copy of the old one, or a
  file under one page whose new content repeats all of the old - and a
  change confined to the bytes BETWEEN the two pages, which only a full
  re-hash of everything below the position would see. Those look like a
  continuation. This is about a file at the path it was read at, so the bytes
  that match are archived under its name. At another path, where they would not
  be, the times of the file are compared as well
  ([above](#72-rotation-and-truncation-of-file-and-spool-sources)).
- Late commits are judged against the file as it is NOW (another inode, an
  end beyond its length, other first bytes, or other bytes below the range's
  end than the batch read). The in-process generation record still orders
  the discontinuities one process saw; a commit it has no record of (evicted,
  or after a restart) falls back to these tests, and passes only for content
  that matches both pages - the case above.
- **Rows written before #578 carry no fingerprint**, and a cursor seeded from
  one, or a range recovered from one, is judged by inode and length alone,
  exactly as before. The first read after an upgrade that finds the file
  non-empty takes a fingerprint, and from there the check applies. Rows
  written before #620 carry no tail fingerprint and are judged exactly as
  before, by the fields they do carry: inode and length, and the first page
  for a row written since #578. The first read after the upgrade takes
  one.
- History pruning keeps one row per path, so a file untouched for longer than
  the retention window can lose the rows that name its inode. The restart then
  reads it from byte 0 again: duplicates, bounded by the file.

Tracked as #361, which also carries the question of whether the adapter should
refuse rather than resume when it detects the jump — a refusal is only useful
if an operator can act on it, and a source that stops archiving because it fell
behind may be worse than one that archives what remains.

#### A failed range from a file rotated away since it was read (#621)

A batch that fails hands its range back to the source, and the file adapter
re-reads it from the path. When the file has been rotated in the meantime -
`app.log` renamed to `app.log.1`, a new `app.log` created - the file at the
path is not the range's, and the rewind used to be refused: an ERROR, the row
left FAILED, refused again at every restart, and the range never archived
unless the rotated name happened to match a source pattern. Worse, a rewind
that was *accepted* while the file was still at its path, followed by a
rotation before the re-read, restarted the cursor on the new file and never
re-read the range at all, with no error.

The adapter (`crates/vtop-adapters/src/rotated.rs`) now reaches the file the
range was read from, in this order:

1. **A held descriptor.** The adapter keeps a descriptor open on a file it
   reads, after its ranges are committed too (see the next section), as far as
   the limit below allows. A rotation by rename moves the
   descriptor to a list of rotated files instead of closing it, and a rename or
   an unlink does not affect what an open descriptor reads, so this works even
   when logrotate has already compressed and removed `app.log.1`. It does not
   survive a restart. A rewind accepted before the rotation is honoured the
   same way: the rewound range is re-read through the descriptor before the
   new file is read.
2. **The rotated-to path.** Across a restart there is no descriptor, so
   recovery's rewind looks for the file among the entries of the path's own
   directory and the files the source's patterns match, on the same
   filesystem, by inode.

Either way nothing is read from a file until it is **proven** to be the one
the range was read from: the inode the marker recorded, the first page its
fingerprint covers (#578), the page that ends where the marker's position is
when it recorded one (its tail fingerprint, #620 - so a rotated file rewritten
in place below an unchanged first page is not taken for the range's), and no
shorter than when the range was read. The file must also not have been made
after the range was read, as far as the filesystem says when it was made and the
marker has the ctime of that read. If it was, every byte below the end of the range
is compared with the digest that its row has, once, as in
[section 7.2](#72-rotation-and-truncation-of-file-and-spool-sources). If they are
the same, it is the range's file, whose clock was set back, and the range is read
from it. A row written before v0.12.0 has no digest, and the row of a range that was
itself read again often has none (with `delete_after_commit` it mostly has one): there a page that begins at byte 0 and reaches to the end
of the range is compared instead. If the bytes are others, or if there is neither, it
is a new file with the inode of a deleted one, and
the range is reported as missing: its ERROR line and its count
are those of a file that is gone. The same holds for the search described in §13.
A descriptor that was held when the range was read, and still is, is on the range's
file whatever the times say; one that was opened later is asked about like any
other file.
Where one of the times is not known, the pages decide, as before: to give the
range up on a doubt would lose it. The
descriptor is proven again before
every re-read, against the same first page, the page below where it was last
read, and the longest the file has been seen to be: a rotated file truncated above
its first page keeps its fingerprint, and reading on would archive a
shortened prefix as the range (or nothing, and call the re-read done). Such a
re-read is refused. For rotated-file recovery, a marker without an inode or a
fingerprint cannot prove the old file and is refused as before (its rewind of
the file at its own path keeps the inode-and-length check described above).

The re-read starts at the range's start and reads on to the end of the rotated
file, as a rewind of a file still at its path reads on to the path's end. Under
a name no pattern matches, the file is looked at after that as one that left its
path under this process is (the next section), so what its writer adds until it
opens the path again is read too. Where the failed windows' ends are on record
it stops at them on the way, so each window is rebuilt as it was cut (#626). A
rewind of it never goes below what is committed from that file, as a rewind of a
file at its path never goes below its committed point. Its markers carry the
source path and the rotated file's inode. Wherever the identity checks tell the
rotated file from the file now at the path - another inode, or other first bytes
- its commit does not move the current file's cursor, and `delete_after_commit`
(which judges the file at the path) deletes neither file. A replacement those
checks cannot tell apart (the blind spots below) is the exception. A re-read in
progress keeps its path a source even if nothing is at the path yet - and so
does a rewind accepted before its file was renamed away with nothing created in
its place, whose range only a read of the path moves onto the rotated list. A
FAILED row stays in the ledger and is rewound again at every restart, so
recovery asks the ledger for the newest committed batch of each file that has
lived at that path (`StateStore::committed_cursors_by_file`) and starts the
re-read above what is already archived of the rotated file - counting only a row
whose first page, and page below its end, the rotated file still holds. A commit
in a running engine raises that floor by the same test: a window of a file's old
content, committed after the file was rewritten in place at the same inode, does
not count as archiving the new content. Without that, a range re-read once was
archived again at every restart while the rotated file existed.

A rewind that cannot be honoured because the file cannot be opened or read at
that moment is tried again (§13, "A failed range that is owed"). One that finds
another file, or a file cut short, is given up at once and stays loud: an ERROR
naming the path, and `vtop_source_replay_refused_total{tenant,source_type}`
counts it, so it can be alerted on. A descriptor that does not answer (an I/O
error) is kept: "could not find out" is not "another file". A re-read refused after the rewind was accepted (the
rotated file truncated, or no longer starting with its first page) is counted
there too, not only as a read error.

Limits:

- **`copytruncate` is not handled.** The copy has a new inode, and a matching
  fingerprint and length are not proof of identity, so a range read before a
  `copytruncate` is refused (and counted) unless the copy also matches a
  configured pattern and is archived as its own source.
- **A rotated file that is gone** - compressed (`app.log.1.gz` holds other
  bytes, so it never matches) or removed - can be re-read only through a held
  descriptor, so only within the process that read it. After a restart its
  ranges are refused and counted.
- **The descriptors are bounded.** At most 128 in all (`MAX_HELD_FILES`); past
  that a file is not held, and a failed range falls back to the search. At the
  limit a descriptor gives way in this order: one on a file with nothing in
  flight, the longest without a new line first; one on a renamed file that is
  read to its end and committed; one on a renamed file with a range not
  committed. One that is being read through is never closed to make room, nor
  one on a file still at its path with a range not committed. A
  read pass keeps the descriptors of the reads it has done until it applies
  them, and only as many as there is room for: of a pass over more new files
  than that, the first to finish reading are held. A file found with nothing
  new is held only while there is room, so the first pass after a restart,
  which opens every archived file, holds up to 128 of them. A file that
  replaced a held one, by a truncation or by a rename within the pass, is held
  in its turn, with no room left too, so up to 256 can be open until the pass
  is applied. The new file at the path of one renamed before the pass is held
  before files seen for the first time. A descriptor on a rotated file with no
  re-read in progress is closed one hour after it was last used (`HOLD_FOR`) -
  it keeps a removed file's disk space allocated until it is closed. The search
  looks at no more than 10,000 entries of the directory. A directory that
  cannot be listed, or with an entry that cannot be looked at, does not say that
  the file is gone: the range is owed (§13).
- **Identity is the inode, the first page and the page below the marker's
  position** (#620), with the same blind spots as every other check in this
  section (above): a replacement matching both sampled pages, or a change
  confined between them. A range starting at byte 0 has no page below its
  start, so its proof is the inode and the first page alone.
- **The restart seed is chosen per file, and needs proof.** A re-read batch
  is created after the current file's batches - a window of it read in the
  cycle whose rotation sealed the failed window, or batches committed before
  a restart whose recovery then re-reads the range - so it becomes the path's
  newest committed row. Seeded from that row, a restart took the current file
  for a rotation and archived it again from byte 0 (review of #621). The seed
  is therefore chosen from the newest committed row of EACH file that has
  lived at the path (`StateStore::committed_cursors_by_file`): the newest, as
  before, unless it names a file no longer at the path; then the row of the
  file that is, when that file is positively identified - the same inode,
  the first page and the page below the row's end (#620). A current file
  whose row lacks either fingerprint (written before #578/#620), or whose
  bytes no longer match them, is not proven, and the newest row stands: the
  current file is read from byte 0 again, a duplicate bounded by the file,
  never a skip. So does a current file whose rows pruning removed (pruning
  keeps the newest row per path, which can be the re-read's). Likewise, if
  pruning removes the re-read's rows while the rotated file still exists,
  the next restart re-reads it. A file seeded this way keeps its seed. A
  rotated file's own new path has no seed of its own, and is resumed from
  its old path's row by the same proof, or, in a running engine, from the
  old path's cursor (#748, the bullet on the unread tail above).
- Without inodes (non-Unix platforms) nothing can be proven, and the rewind is
  refused as before. Syslog-spool sources are unchanged: a spool rotated away
  is still refused.

#### A file renamed to a name no pattern matches

`logrotate` renames `app.log` to `app.log-20260101` and creates a new
`app.log`. If a source pattern matches the new name, the file is read on there
(#748, above). If none does, what the engine had not read by the rename can be
reached only through a descriptor opened before it. The file source, line by
line and with `whole_file`, keeps one, and reads the file on to its end
(`crates/vtop-adapters/src/file_source/follow.rs`):

1. **Before each read pass** every held path is looked up. If nothing is there,
   or another inode, the held file has left its path. The patterns are then
   listed once. A file listed under another name is read there and not through
   the descriptor, which would archive its lines twice. A lookup that fails for
   any other reason than a missing name says nothing about the file, and
   nothing is decided. A file that is given a listed name, or its old one back,
   while it is read through the descriptor is read there from then on. It goes on
   from the last byte below which all is known to be committed, so what was read
   through the descriptor above that byte is archived twice: at most the batches
   in flight, or, if there was never a moment without one, all that was read since
   the rename. With `delete_after_commit` it is read from its start.
2. **The old file is read before the one now at the path**, within the bound of
   the pass, from the byte the cursor stood at. The new file is opened at the
   same moment and the cursor moved to it, so a second rename during a long
   read is seen and that file is read on as well.
3. **At its end the file is looked at for 60 seconds more** (`LINGER`): a
   writer goes on writing to it until it opens the path again. Each growth
   starts the 60 seconds again. From the first end on, the file at the path has
   every other read, so an old file that never stops growing does not hold the
   new one up. Then the descriptor is closed. A last line without a newline is
   named at WARN with its size; it is not archived. The cursor remembers how long
   the file was then, until another file is at the path: that one is not taken for
   a loss of this one, and what was written to this one since is named at WARN.

What is read this way is recorded as a re-read of a rotated file is: the path
it was listed under, its own inode and its own offsets. A file read this way is
never deleted by `delete_after_commit`. A read that fails with an I/O error is
tried again in each pass for up to an hour; a file that is shorter than it was,
or whose pages no longer match, is given up with an ERROR that says how many
bytes are not archived. That holds for a file cut short before its rename too.

What this means for a host:

- Up to 128 files stay open for as long as the engine runs. After a restart over
  files with nothing new it can be as few as 120: a pass keeps places free for the
  eight reads that run at once.
- The disk space of a file that is deleted, or compressed and deleted, is freed
  only when the engine has read it to its end and the 60 seconds are over. With a
  long backlog in the file that can be hours.
- A file that is moved away on purpose, or whose pattern was meant to stop
  matching it, is still read to its end, once.

What it does not reach:

- **More than 128 files.** The ones read longest ago have no descriptor. When
  one of them is replaced at its path and not found under a listed name, it is
  looked for in its directory by inode and both pages. If it has bytes above the
  one it was read to, a WARN says how many; if it is not found, a WARN names its
  inode and that byte. Renamed with nothing unread, it is not mentioned.
- **More than about 64 files rotated at the same moment.** The old files and the
  new ones share the 128 places. Old files that are read to their ends then give
  theirs up before the 60 seconds are over, and what a writer still adds to one of
  them is not archived. One WARN for each pass says how many files that was.
- **A new file with the old one's inode, at the same path.** A deleted file's inode
  number can go to the next file created. If that is the new file at the path, it
  is taken for the same file, truncated, rewritten or replaced: it is read from its
  start, and nothing says that bytes of the old one were not read. At any other path
  the pages, and the time the file was made, tell the two files apart: such a file is
  read from its start, and what is missing of the old one is said. Where one of
  the times is not known, the pages alone decide what is said. If the new file
  then starts with all that was read of the old one, no WARN says what was missing of
  that, and at the old path it is read on from where the old one ended.
- **`copytruncate`.** The unread bytes are only in the copy.
- **A stop, or a crash.** A descriptor does not outlive the process, and an
  orderly stop does not finish a long read first. A range the ledger has a row
  for is found again by its inode. For the rest, a start looks for each file
  last archived at a path that is not there any more, by inode and both pages,
  among the entries of the path's directory. It reads nothing of what it finds.
  A WARN says how many bytes of which file are not archived, or that the file
  cannot be found, and `process-once` prints how many files that is. The exit
  code does not change. A batch that recovery commits at that start counts as
  archived, unless bytes below it are not. A failed range that this start cannot
  hand back to its file is named by an ERROR and counted as a refused replay,
  once: the file is then counted as well only if more of it is known to be
  missing. A VERIFIED batch above such a range is archived but not committed;
  the length its read saw counts for what is known. Recovery can commit batches
  of a file that is not the one of the path's last committed row. Such a file,
  and one whose place in the cursor a recovered batch takes, is judged in the
  same way at this start: once the file at the path has a committed batch, no
  later start knows of it. A path that no pattern covers any more is not a
  source, and nothing is said of it.
- **What a start cannot tell.** Of a file that is gone, only the length it had at
  its last committed read is known, and at the read of a batch that this start
  found and did not commit. With nothing at the path, and no more missing
  than a last line without a newline can be, that is said at INFO: dated files are
  removed like that, and it would else be a WARN at every start. It stays a WARN
  when the last batch was cut by `max_records` or `max_bytes` (by the limits set
  now), or it is not known whether it was; when it ended, or began, where a batch
  that failed ends, since a rebuilt batch stops there and the read after it has
  smaller limits; when more than 64 KiB are missing; and with `whole_file`. When a
  range of the file could not be read again, it is a WARN if more of the file is
  known to be missing, and else an INFO, also with another file at the path. The
  INFO can still be about whole lines: written between the end of that read and
  the look at the file's length; left by a limit that was raised since; or left by a rebuilt batch of which the
  ledger has no failed row, because it failed before it had one or the row is
  gone. What was written after the last of those reads of a file that is gone,
  nothing can tell. If the last committed read ended at the end of the file and nothing is at the
  path, no line says anything of the file.
- **A file created and renamed between two passes.** It was never seen.
- **A record above `max_bytes`**: with `whole_file` the whole remainder, else a
  line. It is refused as at the path. After the rename there is no later pass
  with a higher limit, so the rest of the file from there on is given up, with the
  ERROR above.
- **Platforms without inodes.** Nothing is held there.

**Archiving what was left.** With the engine stopped, have a pattern match the
name the file has now, or rename it, within its filesystem, to a name a pattern
matches and no file has. The next start reads on from where the archive ends
(#748, above). Renamed onto the path itself, it would overwrite the file there. A
copy is another inode: it is resumed only if the digest of the archived bytes is
on record, which it is not for what was read through a descriptor, and else it is
archived again from its start. With `delete_after_commit` nothing is resumed: the
file is archived again from its start under any name, and then deleted.

The syslog spool source has none of this: what is unread of a spool renamed to a
name no pattern matches is not archived, and nothing says so.

#### Ledger format note: content fingerprints (#578)

The change is to the JSON of the `progress_start` / `progress_end` markers the
ledger stores, on both backends; no table changes, so there is no DDL and
`vtopctl migrate` has nothing new to apply (PostgreSQL), and a SQLite ledger
needs nothing either.

- New, all optional and omitted when unknown: `content_fingerprint`
  (`{"len": <bytes covered>, "sha256": "<hex>"}`) on file and syslog-spool
  markers, and `file_size` on syslog-spool markers.
- Rows written before the change decode with the fields absent, and every
  reader judges them exactly as before: the adapters and the restart seed by
  inode and length (spool rows, which recorded no length, by inode and read
  position), the coverage audit by inode and size (files) or inode alone
  (spools). Rows from before and after the change at one path and inode are
  judged together: a fingerprint is compared only with another of the same
  length, so a row without one cannot cause a fingerprint split (the size
  test still applies to it as before).
- A marker with neither new field set (every file marker without a
  fingerprint; spool markers now always carry `file_size`) serializes byte
  for byte as before. The
  manifest's `source_progress` never carries the new fields: an older
  `verify-manifest` decodes a manifest and hashes it re-encoded, and would
  drop them and report a mismatch, so manifests stay in the format every
  released reader verifies.
- An older binary reading a newer ledger ignores the fields (serde skips
  unknown keys) and judges as it always did. Downgrade is still not
  supported (see the roadmap's versioning note); this is what it would do.

#### Ledger format note: tail fingerprints (#620)

The same kind of change, to file markers only, and again no DDL on either
backend: the restart seed reads the new field out of the stored
`progress_end_json` as it reads `content_fingerprint`.

- New, optional and omitted when unknown: `tail_fingerprint` on file markers,
  the same `{"len", "sha256"}` shape, covering the `len` bytes that END at the
  marker's `end_byte`. Absent for a marker at byte 0 and for a read the stat
  proved unchanged (it does not open the file).
- Rows written before it decode with the field absent and are judged exactly
  as before, by the fields they carry (inode and length, and the first page
  for a row written since #578). Leaving the field out changes nothing else
  about a marker: one without it serializes byte for byte as the code before
  #620 wrote the same marker - and as the code before #578 did only when it
  carries no `content_fingerprint` either (see the note above).
- A stored fingerprint no writer could produce - a zero length, a length
  over 4 KiB, a digest that is not 64 lowercase hex digits, or a value that
  is not a fingerprint at all - decodes as absent, for `tail_fingerprint`
  and `content_fingerprint` alike, both in the restart seed and in markers
  decoded whole (recovery's commits and rewinds). Absent only forgoes a
  check; a malformed value used to force a re-read, or a large read.
- The manifest's `source_progress` never carries it, for the reason above.
  The coverage audit does not use it.
- An older binary ignores it, as above.

#### Ledger format note: ctime (#619)

The same kind of change as the two notes above, to file markers only, and no
DDL on either backend: the restart seed reads the new field out of the stored
`progress_end_json` (`CommittedCursor::observed_ctime`), so `vtopctl
migrate` has nothing to apply.

- New, optional and omitted when unknown: `ctime` on file markers, the
  file's ctime from the same fstat as `mtime` - the one after the read, so a
  file that stops growing during a read still matches it - and written the
  same way (RFC 3339 in UTC, up to nanosecond precision; compared as an
  instant). Absent on a platform without ctimes.
- Taken after the read, it also takes in a change the file went through
  DURING the read: a rewrite of bytes the read has already passed, landing
  before that fstat, is in the marker's mtime and ctime, and the covering
  commit agrees with it. The window is the length of one read. The
  fingerprints still catch such a rewrite in the first page or the page
  below the end; between them it is the documented limit, now narrowed to
  the read itself.
- Rows written before it decode with the field absent. The covering commit
  then judges the file by the mtime alone, and the restart seed arms the
  delete as before, with the file's ctime at the restart (see "The wait is
  in memory" above). A marker without it
  serializes byte for byte as the code before it wrote the same marker.
- A stored value that is not an RFC 3339 timestamp - another string, a
  number, an object - decodes as absent, in markers decoded whole and in the
  restart seed alike: absent only forgoes the check, so such a row arms the
  delete on the mtime alone, like a row from before the field. This is
  unlike a missing fingerprint, which keeps the file: the fingerprints are
  the identity test, while the ctime only narrows the window a rewrite with
  the mtime set back can use.
- A restart after one of the engine's own delete attempts moved the file
  aside and put it back (an opener broke the lease, or the unlink failed)
  finds the file's ctime moved by that put-back. In memory the candidate
  took the new ctime; the ledger keeps the read's. So the seed keeps the
  file, and the warning lists that attempt among the causes. It costs disk,
  not data.
- The manifest's `source_progress` never carries it (`for_manifest` clears
  it), for the reason above, so a manifest is byte for byte what released
  readers verify. The coverage audit does not use it.
- An older binary ignores it, as above. Downgrade is still not supported.

#### Ledger format note: verification class (#664)

A table change, unlike the two notes above: one new column on both backends,
`verification_class TEXT`, nullable, no default.

- Written with the transition to VERIFIED, in the same statement:
  `strong` (the stored content matched a digest, by a store-computed
  checksum or a read-back) or `size_only` (the store confirmed only size and
  existence, `backend_limited`, accepted under
  `upload.require_strong_verification: false`). The store refuses a class on
  any other transition, and every other transition leaves it as it is, so a
  committed row keeps the class it was verified with. The method within
  `strong` (store checksum or read-back) is not recorded: the native S3
  backend falls back from one to the other per object without reporting
  which ran.
- Recovery counts a commit of a VERIFIED row, in `commit_recovered` and in
  the settle pass for a row it held back, by this class, not by its own
  storage re-check. The re-check still decides whether the row may commit.
- NULL is unknown: every row verified before #664, and a value this release
  does not know (a later release's). Both are counted as before, by the
  re-check. The column has no CHECK, so a later release can add a value
  without a constraint migration, and an older reader treats it as unknown.
- SQLite adds the column when it opens the file. PostgreSQL adds it in
  `vtopctl migrate` (`ADD COLUMN IF NOT EXISTS`); engine startup names it, so
  an engine of this release refuses a schema without it and asks for the
  migration, naming the missing column. Either way, adding it to a table
  that holds rows logs `state store: added the verification_class column; N
  existing rows left NULL (verification class unknown) ...` once, with
  `backend`, `existing_rows` and `column` as fields. The PostgreSQL schema
  marker stays at 3: see the migration notes in
  [`POSTGRES_DEPLOYMENT.md`](POSTGRES_DEPLOYMENT.md).
- SQLite has a schema version of its own from #664: the file's `PRAGMA
  user_version`, 1 for this schema, set on open (a file from before reads
  0). A file whose version is higher was opened by a newer release, and this
  release refuses it - `SQLite state-store schema version N (the ledger
  file's PRAGMA user_version) is newer than this release supports (newest
  1) ...` - and leaves it as it was. The check, the migration and the
  version write are one `BEGIN IMMEDIATE` transaction, so a newer release
  raising the version at the same moment is seen, never written back down.
  The PostgreSQL schema has the same rule
  for its marker. Releases before #664 do not read the version.
- The serialized record (a prune digest row) carries `verification_class`
  only when it is known, so a legacy row serializes as before; a value the
  reader does not know reads as unknown rather than failing the digest.
- An older binary ignores the column on both backends: it maps rows by
  column name, inserts by an explicit column list, and never writes it. A row
  it verifies has no class, and is counted by the re-check, as it always was.
  One caveat: releases before #664 read `SELECT *` / `RETURNING *` through
  statements cached per connection, and a connection open while the column
  is added fails those reads until it is replaced (PostgreSQL: `cached plan
  must not change result type`; SQLite: the driver panics on the extra
  column). A running engine makes such reads only in startup recovery and
  when it settles a VERIFIED row whose source commit failed; its batch
  writes name their columns. Restart older PostgreSQL engines right after `vtopctl migrate`,
  and stop any other process on a SQLite file before a newer release first
  opens it. This release names every column it reads (`batch_columns!` in
  vtop-state), so a column a later release adds does not affect it.

#### Ledger format note: seal instant (#626)

One new column on both backends, `sealed_at TEXT`, nullable, no default: the
instant the batch's contents were fixed, RFC 3339 in UTC, the instant its
time partition is taken from (section 11).

- Written with the row's first write (the insert at BATCHING), so a row that
  exists records it; no transition writes it again. A replay's own row
  records the instant of the window it rebuilt, so a replay that fails in
  turn keeps the first attempt's hour.
- Read by recovery, from the rows it claims and hands back: a window that
  covers exactly such a row's range is sealed at the recorded instant, so it
  is filed under the same hour and names the same object key (section 13,
  item 3). Nothing else reads it.
- NULL is unknown: every row written before #626. A stored value that is not
  an RFC 3339 instant reads as unknown too, on every read path and in a prune
  digest; it never fails the row. A store read logs it as a WARN naming the
  row (`batch_id`, `column`, `stored_len`; never the value), at most once a
  minute with a `suppressed` count; a digest read drops it without a log. Such a row's replay
  is sealed when it is read again, as before.
- SQLite adds the column when it opens the file and leaves `PRAGMA
  user_version` at 1: a nullable column older releases never name is nothing
  they could misread, and raising the version would make a first open an
  automatic one-way step. PostgreSQL adds it in `vtopctl migrate` (`ADD
  COLUMN IF NOT EXISTS`); engine startup names it, so an engine of this
  release refuses a schema without it and asks for the migration, naming
  the column. Adding it to a table that holds rows logs `state store: added
  the sealed_at column; N existing rows left NULL (seal instant unknown)
  ...` once, with `backend`, `existing_rows` and `column` as fields. The
  PostgreSQL schema marker stays at 3.
- **What v0.9.0 does with a store this release has opened** (only N-1 may
  share a ledger, #743). It ignores the column on both backends and keeps
  working: it names its columns and never writes this one, so rows it
  inserts carry NULL and its replays are filed as they always were. On
  PostgreSQL the marker is unchanged, and v0.9.0's own `vtopctl migrate`
  leaves the column in place. It reads prune digests whose rows carry
  `sealed_at`: the record has no `deny_unknown_fields`. `scripts/ledger-compat.sh`
  runs the released previous `vtopctl` over a ledger, and a digest, this
  build opened and wrote (CI, SQLite); the PostgreSQL half needs a
  `postgres` build of that release, which the release binaries are not.
- The serialized record (a prune digest row) carries `sealed_at` only when it
  is known, so a legacy row serializes as before.

---

## 8. Upload backends

All backends implement `UploadBackend` (`upload`, `verify_object`, `ensure_bucket`). The engine depends only on the trait, so it is backend-independent, and every backend is held to the same verification-before-commit contract.

| Backend | Target | Checksum verification | Resumable multipart (`supports_multipart`) | Bucket create | Use |
|---------|--------|-----------------------|---------------------------------------------|---------------|-----|
| `s3_native` | AWS S3 / MinIO / Ceph RGW (endpoint + path-style) via `aws-sdk-s3` | Strong (service-computed SHA-256; streamed stored-content BLAKE3) | Yes (create/upload_part/complete/abort + persisted session) | Yes (on-demand) | Primary production backend. |
| LocalFS | Local directory tree | Strong (streams the stored file; sidecar is not trusted) | No | Yes (mkdir tree) | Testing / air-gapped. A write fsyncs the staging file, renames it, then fsyncs the directory and every directory it created, before it returns. |
| `awscli` | S3 via AWS CLI | Strong (downloads and hashes stored content) | No (CLI may multipart internally; no resume API) | Yes | Compatibility mode; explicit absolute binary, minimal environment, startup version check, timeout/output caps. |
| `s3cmd` | S3 via s3cmd | Strong (downloads and hashes stored content) | No | Yes | Compatibility mode; same hardened command policy. |
| `minio mc` | S3-compatible via `mc` | Strong (downloads and hashes stored content) | No | Yes | Compatibility mode; same hardened command policy. |
| `mock` | In-memory | Configurable | Yes (test double for resume/fencing) | Yes | Tests/benchmarks. |
| `mock_fail` / `mock_limited` | In-memory fault injection | Forced failure / size-only | Yes | Yes | Fault-injection tests. |

Only `s3_native` supports the S3 Object Lock profile (`upload.object_lock`,
#684): every other backend refuses it at construction, naming the key and
itself. With it, `put` and `create_multipart_upload` send the lock headers on
every write (objects, manifests, multipart creates, so no write path can miss
them), and the trait's `bucket_object_lock` and `verify_retention`
(a HEAD of the version a write returned, or of the current version for a
reused object) give the engine its preflight
and its check. The reuse decision reads a reused object's retention before
anything is written, and does not reuse one that is not locked as configured
(#709, §13 item 3). The engine compares the stored retention with the date the
backend reports it ASKED for, never with its own clock, and the check runs
only in the pipeline before VERIFIED: recovery and the scrub verify content
long after the write, when an ended retention is normal. See
[OBJECT_LOCK_DEPLOYMENT.md](OBJECT_LOCK_DEPLOYMENT.md).

### Resumable multipart (#191)

Large sealed segments (and other objects above `upload.multipart_threshold_bytes`)
upload through a persisted multipart session when the backend advertises
`supports_multipart()`:

- Configurable `multipart_part_size_bytes`, `multipart_max_parallelism`,
  `multipart_part_attempts` and `multipart_abandon_after_secs`.
- Session files under an operator-supplied state directory (the engine's
  `work_dir`) record upload id, completed parts, and per-part BLAKE3 digests
  so a process restart resumes without retransmitting finished parts.
- Sessions are fenced by destination URI + segment generation + fencing epoch
  + content digest; a mismatched fence refuses resume (stale generation). A
  session is identified by that content, not by the local file's name (#668):
  every kept part is re-read from the current file and its digest compared
  before it is skipped. A session with no content digest (checksums off) is
  never resumed.
- A failed part keeps what already completed (#668). Up to
  `multipart_max_parallelism` parts are in flight and each success is written
  to the session as it arrives. A failed part is retried alone, up to
  `multipart_part_attempts` requests, with exponential backoff and full jitter
  (1 s doubling to at most 30 s); after the first part fails for good no new
  part starts, and the requests already on the wire are waited for and kept.
  Every request and every throttle is reported to the caller, so the engine's
  width controller still sees throttles the retries absorbed. An upload the
  store cannot continue (`NoSuchUpload`, or `InvalidPart` / `InvalidPartOrder`
  on complete) is aborted where it still exists and restarted once with a new
  upload; a second failure in the same call keeps nothing.
- **The telemetry path resumes across replays (#668).** When a batch's upload
  fails, the engine keeps the session if the object is under its derived key
  (#626): the replay of the same bytes names the same key and session and
  sends only the missing parts. Under a per-attempt key nothing will name the
  session again, so it is aborted as before. A replay whose bytes differ (the
  source grew) names another key and leaves the old session to the sweep.
- **The session file is the only record of the upload's id,** so it is not
  overwritten or deleted while an upload it names may still have to be aborted.
  Nor does it hold the object up, because the source may lose what is not yet
  archived. A file that cannot be read (its owner, a bad disk), that a newer
  release wrote, that is not this upload's, or whose upload the store refuses
  to abort is renamed to `<id>.<why>.multipart.json`, and the object goes on
  with a new upload in the same attempt. The sweep looks at such a file too:
  it aborts the upload once it can read the file, and keeps the file until
  then. Two cases differ. A read error that passes by itself (no file
  descriptor or memory left, an interrupted call, a timeout) fails the batch,
  and the replay reads the file again. A damaged file is replaced, with a
  warning.
- Abandoned sessions are swept at startup and, while the engine runs, every
  quarter of `multipart_abandon_after_secs` (at most every 15 minutes). A
  bucket lifecycle rule (`AbortIncompleteMultipartUpload`) is the backstop for
  an engine that never comes back; see PRODUCTION_HA §7.6.
- Multipart ETags are **not** integrity evidence. Evidence commit still requires
  strong whole-object `verify_object` and immutable version pins (#183/#184).
  A resumed object is read back and verified exactly like a fresh one.
- `vtopctl tier cleanup-abandoned` aborts aged in-progress uploads.

Protocol §17 grades verification into three classes: **strong**
(stored-content or service-computed digest matches the manifest),
**backend-limited** (the service can confirm only existence and size), and
**disabled** (size-only by explicit configuration). A service unable to return
a required content checksum yields a backend-limited result; checksums
disabled by configuration are the separate disabled class. Strong verification
is the default; accepting a non-strong result requires an explicit opt-out
(`require_strong_verification: false`).

---

## 9. Checksum subsystem

- The `checksum` module computes a content checksum over the **compressed** object bytes — after compression, before upload (pipeline stage 4).
- Supported modes: **SHA-256**, **BLAKE3**, or **disabled** (size-only verification). The mode is configurable per run.
- The chosen algorithm and value (or the disabled indicator) are recorded in the manifest.
- The manifest additionally carries a reproducible **self-hash** (computed with both the embedded self-hash and MAC fields blanked) for corruption detection (`verify_self_hash`) — tamper detection requires the optional keyed BLAKE3 `manifest.mac` (protocol §11.2/§17.3).
- When `manifest_mac_key_env` is configured, stored manifests must carry a valid keyed MAC; a missing MAC never silently downgrades verification (protocol §17.3).
- Verification compares a digest derived from the stored body (or S3's service-computed SHA-256) against the manifest before `VERIFIED` is reached. Uploader metadata and LocalFS sidecars are never strong evidence.

---

## 10. Compression subsystem

- The `compression` module compresses the sealed batch into immutable object bytes at pipeline stage 3.
- Supported algorithms: `gzip`, `zstd`, `none`. The algorithm and its extension are recorded in the manifest and determine the object key suffix (`.gz`, `.zst`, or none).
- Because checksums are computed over compressed bytes, the compressed object is the canonical artifact that is hashed, uploaded, and verified.

---

## 11. Partitioning and per-format buckets

The `partitioning` module derives a telemetry-aware partition path from a consistent time policy (protocol §15.1, §15.2, §16). It is **general-purpose** (log analytics, observability, audit, compliance, SIEM), not tied to one domain.

```
s3://{bucket}/{prefix}/tenant={tenant}/source={source}/format={format}/year={yyyy}/month={mm}/day={dd}/hour={hh}/{batch_id}.{format}.{compression_ext}
```

The bound manifest is stored at the same prefix as `{batch_id}.manifest.json`.

**Which clock picks the time partition** (`partitioning.time_source`, #559):

- `seal` (default): the instant the batch was sealed — taken as it leaves the
  engine's buffer, before it waits for an upload slot, its ledger writes,
  compression, checksumming and upload, and recorded as its `sealed_at`. A
  saturated upload queue, a slow upload or a retry within the batch does not
  move it. Late data and a backlog drain land in the hour they were
  **sealed** in. A replay of a window a failed attempt sealed lands in the
  hour **that attempt** was sealed in (#626): the instant is recorded in the
  window's ledger row (`sealed_at`) with its first write, and a window that
  covers exactly that range is sealed at it again, so it names the same
  object key (section 13, item 3). A replay of a row written before v0.10.0,
  which records no instant, is filed under the hour it is replayed in.
  Partitions used to come from the wall clock at upload, so a batch sealed
  at 12:59 and uploaded at 13:00 was filed under hour 13.
- `event`: the earliest record time the source reported. Only the Kafka source
  reports one (the message timestamp — producer `CreateTime` or broker
  `LogAppendTime`, whichever the topic uses); a batch from a source that reports
  none falls back to its seal time. Late data lands in the hour it **happened**
  in, which can be a partition a downstream reader has already processed:
  readers that need completeness must look back, or use the manifests.

Either way the manifest's `first_timestamp` / `last_timestamp` are the batch's
earliest and latest record times when the source reports them (Kafka), and
absent otherwise. They are a minimum and a maximum, not the first and last
record's times: producer timestamps arrive out of order.

- **Extensible fields:** the path **may** be extended with `environment`, `facility`, `severity`, `retention_class`, `region`, `site`.
- **Per-format buckets:** bucket names may be templated, e.g. `bucket: "telemetry-{format}"`, with optional on-demand bucket creation via `ensure_bucket`. The fully resolved bucket and key are recorded in the manifest.

---

## 12. State store schema

`vtop-state` is a durable journal behind the `StateStore` trait — **SQLite via `sqlx`** by default, **PostgreSQL** behind `--features postgres` (see [POSTGRES_DEPLOYMENT.md](POSTGRES_DEPLOYMENT.md)). It survives restart and is the source of truth for recovery. Conceptually it stores, per batch:

| Field group | Contents |
|-------------|----------|
| Identity | `batch_id`, tenant, source type/name, format. |
| Markers | Covered source progress marker range (start/end). |
| Object | Object/manifest URIs, sizes, checksum algorithm + value. |
| State | Current `BatchState`; transitions routed through the state machine. |
| Verification | Verification status and strength. |
| Timestamps | Discovery/seal/commit timestamps for audit and recovery; `sealed_at`, the instant the batch's contents were fixed, which a replay's time partition is taken from (#626). |

Beside `batches`, both backends keep **`audit_events`** (#694): one row per audit record of a ledger command (`replay`, `prune-ledger`, `migrate`), with the record as written to the log and the audit file, a `seq` order, and a hash chain (`prev_hash`, `hash`, `chain`), keyed with a key derived from the manifest signing key when one is configured. It is append only (triggers on both backends; on PostgreSQL the runtime role has `SELECT, INSERT` only), and pruning never touches it. SQLite creates it on open; PostgreSQL gets it from `vtopctl migrate`, and startup refuses a schema without it. See [operate/auditing.md](operate/auditing.md).

Crucially, every backend's `update_batch_state` routes **every** state change through the state machine's `transition()`, so the commit rule holds even at the persistence layer (not only in the pipeline); the PostgreSQL backend additionally enforces it with database constraints.

**What a power loss keeps (SQLite).** The SQLite ledger runs in WAL mode at `synchronous=NORMAL`, which syncs the WAL only at checkpoints, because the default rollback journal at FULL cost about half of the batch time under backlog (#87). `VERIFIED` and `SOURCE_COMMITTED` are the exception: they are written through a second connection at `synchronous=FULL`, so each one returns only after the WAL is synced, and that sync also covers every earlier write (#626). A power loss can therefore roll back only the writes after the last of them. No committed range is read and archived again, and a `VERIFIED` row, which a Kafka offset commit follows, is never lost. What remains is the batches in flight that had not reached `VERIFIED`, which are replayed as after a process crash (§13). The cost is two WAL syncs per batch instead of none. PostgreSQL commits durably by default and needs no change.

---

## 13. Crash recovery / replay algorithm

On startup, the `replay` module inspects `vtop-state` and maps each incomplete batch to a recovery action (`Engine::recover()`):

1. A batch in **`VERIFIED`** but not yet committed (object and manifest durably stored and verified) has its **source commit retried** (`VERIFIED → SOURCE_COMMITTED`). The verified object is never discarded. The one exception is a row whose exact range another row has already committed with the same bytes in another object (item 3): it is retired `FAILED` then `SUPERSEDED` (`SUPERSEDED` is entered only from `FAILED` or `REPLAY_REQUIRED`), so the range names one committed object, and its own object stays in the store.
2. A batch in any state **before `VERIFIED`** is transitioned `... → FAILED → REPLAY_REQUIRED` and its range is handed back to the source adapter (`replay_from_marker`) so it is read again. The replay decision is persisted first — if the `FAILED` or the `REPLAY_REQUIRED` write fails, no rewind is recorded for the row and it is counted as pending (a failure of the second write leaves the row `FAILED`, not untouched; the next recovery decides again). Recovery then collects the rewinds and applies the **lowest start per source unit** (one file or spool file at one inode, or one Kafka topic-partition) once, after the scan: each rewind overwrites the adapter's read position, so applying them row by row let the last row visited decide where the source resumed and skipped every earlier range. A rewind that fails, or that has no adapter to apply it to, is logged as an error and counted in the summary as still pending.

   A `VERIFIED` row is committed only after that, and not at all while a range of the same source unit that **starts below it** is about to be re-read: a commit moves the unit's committed point to the end of the committed range, the file adapters clamp a rewind to the committed point, and a `VERIFIED` range archives only its own bytes — so pending bytes below its start would be skipped. Such a row stays `VERIFIED` (its object is in the archive) until a later pass commits it.

   **A held range also lowers every rewind above it in its unit to its start (#782).** A range is *held* when recovery could not record its replay decision (#639), or when its manifest is from a newer release (#671). It is not handed back on its own, and it holds back a `VERIFIED` range above it just as a range being re-read does. A rewind of a higher range of the same unit is applied at the held start instead of its own, under the same inode and content rules (only content proven to be another file's does not count). The reason is that a rewind moves the read head *forward* when its start is above the committed point. Applied at its own start, the head passed the held range, the running pipeline's commit of the higher range then moved the committed point past it, and the held range was never archived; with `delete_after_commit`, its file could be deleted. Lowered, the head lands at or below the held range, and the pipeline reads it and everything above it again, in order. Reads are contiguous, so no batch commits past the held range without covering it. The cost is that the ranges above it are archived twice. The rewind is lowered rather than left out because not every head starts at the committed point: a file rotated away while the engine was down is read only through a rewind (#621, section 7.2), and a Kafka partition whose group never committed follows `auto.offset.reset`. Handing the held range back without its decision recorded costs at most a duplicate, for the reason item 5 gives. The higher range's row stays `REPLAY_REQUIRED` and the held row stays as it was until the next start, which retires both as `SUPERSEDED` or replays them; nothing of the hold is kept but the ledger rows, so a restart derives it again. Each held range is logged and counted in `vtop_recovery_held_total{reason}`. So is a range of a file or spool below what is committed whose replay decision was not recorded; it holds nothing back, and the next start decides about it again. Each lowered rewind is counted in `vtop_recovery_rewinds_lowered_total`.

   **A store that cannot be read has given no verdict.** Recovery reads the object of a `VERIFIED` row back before it commits it. A refusal (403), a throttle (503), a timeout or a store that is away says nothing about the object. Only a missing object, a mismatch or a manifest that does not authenticate does. So the row stays `VERIFIED`, nothing is written, and it is counted in `vtop_recovery_held_total{reason="store_unreadable"}`. Its source is rewound all the same, as far as it still has the range, and the re-read is cut as the row was, so it resolves to the same object. If its source is already past the row, the position stays only where a commit of the row would leave it, as described below; otherwise the source is set back to the start of the row. A spool is always set back, because its position can be of what it held before it was written over. The row, and every `VERIFIED` row held above it, waits in the engine (`crates/vtop-cli/src/engine/late.rs`), which asks the store again beside the read passes, so a store that hangs holds up no pass and no stop. Each file, spool or partition is asked about by itself, four of a source type beside each other, and the rows of one in the order of their ranges. At most 64 rows of a source type are asked about at once, 16 of them of one file, spool or partition, and a row again after a pause that doubles up to a minute. The engine asks only about a row that may commit now: its source is committed past it, or, for a file or spool that is gone or replaced, nothing of the same file below it is open. So rows commit in the order of their ranges, and never past a lower range that was given up. A row whose source is gone is committed in the ledger only. A Kafka row waits until its partition is committed past it, so its commit moves no offset. An object that turns out to be missing or wrong fails its batch then, as it would have at the start. If the re-read archived the range in the meantime, the row would be a second copy and is retired as `SUPERSEDED`. A row whose object is good is retired only if what was committed is proven to have its bytes: the same digest of the object for the same range, the same Kafka topic id, or the same digest of every byte below the end. The pages of a file prove nothing here, because it can have been written again behind the first one, and a missing topic id proves nothing either. Without a proof the row is committed too, and the range may be archived twice. If one batch committed the same bytes for the same range in another object, that object is checked first, as for every row that waited: a copy that is missing or damaged does not count (`committed_copy_not_confirmed`, WARN), and the row is committed. A waiting file that was renamed to a name no pattern matches is not committed while its re-read is owed, because that re-read goes on to the end of the file. If a file is gone at the start, what it held above the rows that wait is named there.

   *How long a question may take.* With `native_s3` and `localfs`, a question ends when no byte and no answer has come for 30 seconds; as long as bytes come, there is no limit. The command backends do not show the bytes as they come, so there it is a minute and a second more for each 512 KiB of the object. A start asks about each `VERIFIED` row before it decides on any other. It stops asking when it has waited for a minute without an answer, and it gives one object no more than five minutes, because it holds its claim on the rows for ten. The rest is left to the running engine. A read of a `localfs` mount that hangs cannot be ended and keeps a thread, so after four such questions the disk is not asked again until it has answered one.

   *Later tries.* The re-reads fail as well while the store is away, and each leaves a `FAILED` row for a range that a `VERIFIED` row holds. Such a row is no loss, if both are of the same bytes: it is retired and not reported, and the `VERIFIED` row decides. "The same range" does not show that, because a file can be truncated and written again. A row that was created after the failed one is told by the pages (below: "For a file or a spool, the position is not enough"). Where the pages alone say so, because a row does not record when its file was made, the failed row is closed with the mark that nothing proves it, and `vtopctl audit-coverage` lists its range as undecided. One that is older, as a batch that waits is, counts only while it is `VERIFIED`, and only with a proof: the same Kafka topic id; the same digest of both objects for the same range; the same digest of every byte below the same end; or a first page that covers the whole range. For this the digest of an object is written to the row before the upload when a waiting batch has some of its range. Without a proof the range stays open and is reported, even if the archive may have it. An older batch that is committed shows nothing, even with a proof, because a file can be written anew with the lines it had. So the failed rows that a waiting batch holds are closed before that batch is committed, and it waits for as long as the ledger refuses that.

   With `localfs`, "not there" is an answer only if the archive itself is there. Before a missing object fails a batch, keeps a source file from being deleted, or is reported by `vtopctl scrub`, the bucket's marker file is looked for, and if there is none, the newest objects the ledger has in the bucket. If none is found, the disk is taken to be not mounted, and the object has given no verdict.

   **That later pass is the running engine's, not the next restart's (#624).** The engine keeps the `VERIFIED` rows it left uncommitted: the rows its recovery held back, and the rows whose source commit failed, at recovery or in a pass. After each later pass of the same source type, it reads each row again. A row that is no longer `VERIFIED` is dropped. A held-back row is committed once the adapter's committed point is at or past its **end**. By then the re-read below it has archived and committed its bytes again, so committing it moves no source. A row whose commit failed is retried as the pipeline left it.

   Nothing is claimed. Every one of these rows is this process's own (created by its pipeline or claimed by its recovery), it still holds the fence token, and the pass that produced the row has finished with it. So no in-flight batch, of this engine or another, is ever touched. A row can outlive its lease, though, and an engine that claims it then may be about to re-read a range below it. So before the source is touched, the engine renews its claim in one fenced write (`StateStore::renew_claim`, conditional on the claim generation it holds). After a renewal no other engine can claim the row until the new lease runs out. A refused renewal means another engine owns the row: it is dropped without moving the source, and that engine's recovery commits it. Detecting the lost claim at the ledger write after the source commit would come too late, since a source commit cannot be undone and with `delete_after_commit` it can delete the file.

   Committing a range its source has already passed must not move the source back. The Kafka adapter skips a commit at or below its frontier (#617). The file and spool adapters skip one at or below a committed point that this process confirmed, and only when `continuity::proves` (#647) shows that the file now at the path is both the confirmed file and the one the lower commit's marker was read from: the same inode, no shorter than any recorded length, both first-page fingerprints known and matching, and every recorded tail holding. Unknown content never proves (review of #659). Otherwise the commit moves the cursor as before. Before, they set the cursor to the stale end, and for a range read before a restart they moved the read head back too. The seed alone is not trusted for this: it can be a previous generation's (#564). From v0.13.0 on a start keeps the position of a file when the ledger shows more than the seed: by that same test the row the position is from is of the same file, and it was made after the row to be committed (`StateStore::was_made_before`). Such a lower row is left `VERIFIED` when a ledger write fails, or the engine stops, while the range above it is committed. Before, the range above was archived twice. Nor does a commit move it for a file that cannot be opened. The position is still set back for a row that is newer than the one it is from, and where the ledger does not show which row is older: two rows of one time; on SQLite two whose order by time is not the order they were written in; a file whose newest row is not among the last 10,000 of its path, or is of a range below the position that was archived late; and a ledger that does not answer. That can archive lines twice, and loses none. A spool that was written over with the same first page is not told apart from what it was, as its markers do not hold the last bytes of a range. So from v0.13.0 on the order in which the rows were made decides, by three rules. (1) Before anything is read, a start looks for a row that is not committed, begins below the position, is not known to be older than the row the position is from, and does not say that it was read below on purpose. It is of other content. The engine reads on from the lowest such row's start, whether or not the spool can be opened, and logs that with INFO. (2) A position that is of another file at the path, by the inode number or the time it was made, counts as byte 0 here. The commit of a `VERIFIED` row takes the position on only if the row begins at or below it and was made after the row the position is from, and if no later row of the same inode begins below its end: the spool was written over between the two, and what is between their ends may be in no batch. It does not matter what became of the later row, or which engine it is of. A row that is `VERIFIED` too may not get to set the position back, and one that was closed because the first holds its bytes (`StateStore::superseded_batches_of_path`) still shows that the spool was read from there. Only a later row that begins where the first does and ends no lower does not count: it has all of that range. If the ledger cannot give these rows, the row waits. Any other row above the position waits until the source is committed past it, with a WARN. Two do not wait, and do not take the position on: a row that cannot be of the spool that is there, because that one is another file or is shorter, and a row that is known to be older while the spool cannot be opened. The first of these shows that the position is of what the spool held too, whatever became of its batch, if it is not known to be older than the row the position is from (a row of another inode has to be known to be newer, and a row of another file that is not `VERIFIED` does not count if the file that the position is of is still there, by its inode number and the time it was made): the spool is read from byte 0 then, with an INFO line, and no older `VERIFIED` row takes the position on. A spool that is gone counts as one that cannot be opened: it can be back at the next start, for example with its disk, and what is below a row that was committed by then would be passed over. Its `VERIFIED` rows are committed one after the other as long as each begins where the one before it ended. Any other waits, with a WARN, normally until a start finds another spool at the path or the source is past it. What it covers is read again, as it was cut if the source reads on from where it begins, so where the spool holds the same bytes the new batch names the object that is there. A row below the position leaves it where it is if it is known to be older, and sets it back otherwise; that holds for a row whose object cannot be read at that start too. The source of a spool's row is committed once: if the ledger then refuses the row, a later pass writes only that. (3) A range that is handed back to a spool never moves the position on. Where the ledger does not show the order, lines can be archived twice, and none is lost. PostgreSQL has only the time in the rows for it: rows that an engine before v0.12.7 wrote after its clock was set back can be in the wrong order. A start commits the `VERIFIED` rows of a spool the oldest first, and commits the source also when the ledger does not say whether the range is committed already: then only the row waits for a pass, which must not read on from a position in the old content. New content of which no row was written leaves no trace in the ledger, and neither do closed rows that `engine.ledger_retention_days` has deleted; a closed row that a release before v0.12.7 dated back is not found ([known limitations](reference/limitations.md)). A row whose range its source has already passed is recorded `SOURCE_COMMITTED`: it is `VERIFIED`, and its source has committed through its end. A `VERIFIED` row that starts where the pending range starts — the object that replaced a stale row for the same bytes — commits normally. A marker with no inode (a legacy row) is compared against every inode at its path.

   **A rewind never goes below what the source has already committed.** The file and spool adapters have always clamped to their committed byte; the Kafka adapter clamps to the ledger's committed frontier for the partition (the highest end offset of its committed batches of the topic's current id, or what the process committed since it started) or, for a partition the ledger does not know, to the consumer group's committed offset. It asks the broker for that offset once, at the partition's first rewind, and never for a partition the ledger knows (#614) — a stale engine's commit can move the group's offset past a range recovery is about to re-read, and clamping to it skipped that range for good. Where an earlier rewind landed is not a commit and clamps nothing: two failed batches of one partition can be handed back the higher one first, and the lower one is still read again. A rewind also never moves the read head forward over a range handed back before it and not read since. Either way, a stale `FAILED` row left behind by a failure that has since been repaired no longer rewinds the group to its start and re-archives everything since on each restart.

   **A range the source has committed past is retired, not handed back (#567).** Before the rewind is planned, recovery asks the row's adapter for the committed point of the row's unit (`SourceAdapter::committed_through`). At startup that is the ledger's newest committed row for the unit, newest by `(created_at, batch_id)` as in both stores and in pruning, the same row the restart cursor is seeded from, which retention never prunes. For Kafka it is the ledger frontier the adapter trusts (#614): the highest committed end offset of the partition and group among the rows of the topic's current id, not the end of the newest-created row, because recovery can commit a window created earlier above one created later (a damaged range re-read as a new row while the window above it is held), and retention keeps that highest-ending row. The id is the broker's UUID for the topic, recorded in the progress marker: a topic deleted and created again numbers its offsets from zero under a new id, so its rows are never ranked against the old topic's, and a partition whose rows are all of another id is not resumed from them. A row written before the id was recorded keeps the older rule (the newest row), and is never ranked against a row of a known id. For files and spools it is the cursor's committed byte, answered only when the row's marker is PROVEN to be the cursor's file: the same inode (a legacy marker without one is never retired), and the same content - both fingerprints matching the first bytes of the file now at the path, equal ones too, since equal fingerprints say only that the marker and the cursor read the same content, not that the file still holds it - and, for a marker with a tail fingerprint, the same bytes below its end, and for a cursor with one, the same bytes below its position; and the file no shorter than any length or position either recorded. This is one test (`continuity::proves`), shared with the choice of the restart seed and the re-read of a rotated file (#621, section 7.2). Anything less keeps the replay path, because `SUPERSEDED` is terminal. If that point is at or past the end of the row's range, the rewind would land there and read nothing again. So the row moves to `SUPERSEDED` (from `FAILED` or `REPLAY_REQUIRED`; an in-flight row is written `FAILED` first), it is counted in the summary as superseded, not as a replay, and no rewind is planned for it. `SUPERSEDED` is terminal. Neither the claim nor the incomplete listing returns it, so later restarts never touch it, and retention deletes it with committed history, digesting it first. If a write fails, nothing is rewound: a row that was `FAILED` or `REPLAY_REQUIRED` stays as it was, and an in-flight row whose `FAILED` write landed but whose `SUPERSEDED` write did not is left `FAILED`. Nothing below the committed point would be read anyway, and the next recovery decides again. A row whose range spans two files, or whose adapter cannot say, keeps the replay path. Before this, every such row was claimed at every restart, written `FAILED` and `REPLAY_REQUIRED` again, counted in `replay_required_total`, and given a no-op rewind, and retention never removed it.

   **For a file or a spool, the position is not enough.** A range whose file could not be opened when its batch failed is left behind while ranges above it are committed. So a row the source has committed past is retired only when committed batches, or `VERIFIED` ones that this start commits, hold the whole range. Such a batch counts only if its row was written after the failed one's, and if the file still proves what that row recorded (inode, first page, the page below its end), so that a row from before a truncation does not stand for new content (`StateStore::committed_over`). A path can have millions of rows, so the state store reads all that were written at the path since the range failed only up to 10,000 of them. If there are more, it reads 1,000 of each of four kinds: the first since then, the last, those that end in the range, and those that end next above it. A row that does not say where it ends, or when it was written, is in none of these orders. It is asked for as well, and is an error that names it. If these do not hold the range, it is not known whether it is archived. Such a range is handled as one that is not archived: a `VERIFIED` batch or the file can still show that it is, and if neither does, the log says that it is not known. To archive a missing range the engine also needs the newest committed batch of the file. It looks for it among the last 10,000 rows of the path. A file that was rotated can lie behind more than that. The engine then goes on through the older rows, a page of 10,000 at a time: at a start to the end of the path, once for all its files, and while it runs for as long as the pass has time, and in the next pass from where it came to. The range stays owed until then. A rewind does not go below what is committed, so the engine then looks where the source reads on. Above a missing byte there is a commit that the search did not see. At a start another engine can have committed a batch meanwhile that it had made before: the start asks again, and the range is owed. In the running engine the row of the commit can have been pruned: the range stays owed and is named, and the next committed batch of the file, or the next start, gets it archived. When the source does not say where it reads on, the range stays owed as well. A batch that is recorded as committed in a later pass has an older row, whose place the search may have passed: it begins again. When the file is gone or is another one by then, the rows alone can show it: one of the same inode, written later, with the same range and the same page below its end or the same object digest, but not with another first page, or several that hold the range with the same first page. Where both rows have the digest of every byte below the end of the range, that has to be the same too: a new file with the inode of a deleted one can have both its pages. If a row has no digest, the times at which the files were made decide: with the same one, the pages are enough. With two different ones they are not, and the failed row stays open. If a row does not say when its file was made either, the pages are taken for enough, as in earlier releases, but not silently: one WARN says so when the row is closed, and the row's error gets `; closed without proof that its range is archived` behind it. The coverage audit reads that and lists the range as undecided. Two closes have no such mark: of a row that has no inode number or no first page, and of one without a digest whose file is found and has the pages of that row and of the later ones over the range. The engine and the audit compare rows with the same code (`crates/vtop-cli/src/same_bytes.rs`). Two failed rows are of one range on the same condition. Where the digests differ, the later attempt decides: its read found other bytes, so the range of the earlier one is not read again. It is given up, named and counted, at the latest at the next start, and at each later one while its row is open. A later row then counts for it only with the same digest, or if it has the same range in an object with the same digest, for the engine and for the audit; the pages and the time at which the file was made count no more. A range that is archived below later lines has no digest, so often only the open row of the later attempt can show the next start that the earlier range is another one. That row therefore stays open when its range is archived, for as long as the row of the earlier one is open. So does a `VERIFIED` row that was held back above a failed range while a re-read committed its range in another object: it becomes `FAILED`, and not `SUPERSEDED` as such a row does otherwise. Its range is not read again: retention keeps what was committed over an open row, and each start asks the ledger once for each such row and finds the range archived. Which attempt was the later one is known from the order of their rows, which a clock that was set back does not change (`crates/vtop-cli/src/row_stamps.rs`), and in the running engine from the order of the reads. If the source is not past the range and the file is there, a rewind reads on to its end; if the file cannot be opened, the row stays for the next start, with a WARN. A row whose markers name no first page is retired by the position, as before. A file that a start recognised under a new name, renamed or copied, is archived below the byte it resumes at, under its earlier name. A failed row of the new name counts those bytes as archived. If all of the row is below that byte, this start sets it to `SUPERSEDED`. If the row also has bytes above it, or if the file cannot be opened or the ledger refuses the write just then, this start leaves it `FAILED`, and the engine sets it to `SUPERSEDED` itself, as soon as the ledger shows that those bytes are archived, by whichever commit: that of their re-read, one that is tried again, or one below the committed position. While the file or the ledger cannot be read it looks again about once a minute, for as long as it runs; a file that is gone from its path is waited for for an hour, because a mount that is away can show an empty directory. One read pass gives these looks 5 seconds (a forced one, as of `process-once`, 60 seconds after each range that is done) and stops at the first request that the ledger does not answer; the ranges that wait longest come first in the next pass. The row is also left open if another engine has claimed it. The reason: the next start would find a committed row of the new name, no longer look for the earlier one, and archive the first bytes again. If the engine stops before anything of the file is committed, the next start does all of this again. If it stops when only a part of the rest is committed, or between the last commit and the write of the row, the file has a position of its own under the new name. The next start looks at such a file once more (one with an open row that begins below all that is archived under its own path): it hashes the bytes and compares them with the digests of the rows of the earlier name, once for each file and at most 1 GiB of it, and its position stays. Which files these are the state store says in one word each, from at most 2,000 rows next to that byte (`StateStore::is_committed_from`); if it does not answer, the start goes on without. If the digests prove what is below, the row is closed as before. If not, because those rows were pruned for example, the start archives the first bytes a second time, and the start after that closes the row. Nothing is lost by it. Until it is closed, a `FAILED` row counts as a `REPLAY_REQUIRED` one does for a start, retention and the coverage audit. Kafka keeps the rule above: a partition is handed back by setting a number, which nothing refuses.

   **A failed range that is owed.** What the archive does not hold of such a range is *owed* (`crates/vtop-cli/src/engine/owed.rs`). So is a range whose hand-back is refused while the engine runs, or at a start, because the file cannot be opened or read (its mode or its directory's, no descriptor left, a mount that is away), or because it was renamed and its directory cannot be listed. While the engine runs, so is a range of a file whose times say that it is a new one ([section 7.2](#72-rotation-and-truncation-of-file-and-spool-sources)): the marker it is handed back by has no digest, so if the file was longer than its first page the first hand-back is refused, the search for the file compares its bytes, and one of the next tries archives the range. One WARN names the range and the reason. The engine tries again after a second, then after longer pauses, at least once a minute, and every start does. After five minutes, counted from its last part if it is archived in parts, the range is also counted in `vtop_source_replay_refused_total`, with an ERROR, and the tries go on. Ranges above it are archived meanwhile. A re-read that fails after its hand-back was accepted is owed in the same way. The range keeps the time of its first failed read until a commit covers it, so one that is handed back and fails each time (a bad sector) is counted once, after five minutes, and the file now at the path is read in the pauses between. The same count comes while the source itself tries a renamed file again, which it does for up to an hour. When a re-read fails, `process-once` makes one more pass for the file now at the path, and one more for each other renamed file of the path whose re-read fails. The flush at a stop tries nothing that is owed: the next start does. `process-once` goes on with it until none was archived for a minute, and then says how many are left. Each attempt to archive a range leaves a row of its own. The range is owed, named and counted once, and one start closes all of its rows. Two attempts are taken for one range only if their contents are the same as far as the page below their end tells, or, for a spool, whose rows do not record that page, as far as the first page tells. A spool that was shorter than 4,096 bytes and had another length at each attempt does not show it: it can have grown, or have been truncated and written anew. Each attempt is then a range of its own, named and counted for itself. If a range that was counted is given up after all, because its file was removed or replaced, one more ERROR says so (`is given up now`), and it is not counted again. A range whose batch has no ledger row (the write failed) is owed in memory only, and its WARN says so. When the engine stops, an ERROR names each such range that the next start will not read on from, and it is counted if it was not yet. `delete_after_commit` does not delete the file, under any of its names, until a commit covers the range: that the range was handed back is not enough, because its read can fail once more. When the file can be read again and is proven to be the one:

   - what is missing above the newest committed range is handed back as any failed range is;
   - what is missing below it is read through the proven descriptor and archived as a batch of its own, through every state of the state machine. The position of the source does not move, in the adapter or in the ledger. The new row would be the newest of its file, from which a restart resumes, so it also carries the marker the file really resumes from (`resume` in `progress_end_json`, in the ledger only). A later such row carries the same marker on. If the batch limits were lowered since, this can take many batches. The pass reads nothing else meanwhile. For a file it therefore stops after five seconds, when one of the batches is committed, and a later pass, a second or more after it, goes on with the rest; the engine keeps the file open until then (at most 16 files, a range of one more is archived in one pass), so a file that is renamed or removed in between is still read to the end of the range, as long as the engine runs. A range of a spool is archived in one pass, however many batches it takes, because a restart resumes a spool from the newest row of its path, and that row has to be of the spool that is there. A forced pass, as of `process-once`, goes on to the end as well.

   A crash before the new batch is `VERIFIED` leaves its row for the next start, which judges the range again. A crash after that leaves a `VERIFIED` row that the next start commits, without a move of the position. The failed row stays open until the next start, as that of any range that was read again: that start finds the range archived and retires the row. If the file at the path is another one, or was cut or rewritten, or if its times say that it is new and nothing shows that it is the same one, the range is given up: named at ERROR and counted, at each start. A file that is gone from its path is counted at once and looked for during one more hour, because a mount that is away can leave an empty directory. Retention keeps the committed rows that overlap a failed row of the same file until that row is closed, because they are the proof.

   `SUPERSEDED` of a Kafka range, and of a row an earlier release retired, claims only that the source committed past the range. It does not claim that a committed range covers the range's records. The coverage audit (#560) still judges a `SUPERSEDED` range exactly as a `FAILED` one and names it in any hole.
3. **A replay that produces the same bytes resolves to the object already stored (#626).** The object key, under the partition prefix (`vtop_core::batch::build_object_name`), is `vtop-<engine>-<source>-<range>[-i<inode>]-<digest>.<format>[.<compression>]` for a file or spool range and `vtop-<source>-<range>-<digest>.<format>[.<compression>]` for a Kafka range: the source name, the batch's whole range (`ProgressMarker::spanning`) and the first 32 hex digits of the object's checksum, plus, for a file or spool file, the engine name and the inode. A name is bounded so that every file name derived from it (the object, the manifest and the receipt, and the localfs staging copy) fits the 255 bytes a filesystem allows one path component: a name that fits in 200 bytes is exactly as above, and a longer one has its source token cut to its last 48 bytes (the file's own name) plus the first 16 hex digits of the SHA-256 of the full source path, so the same range of the same source still names the same key and two long paths that share a prefix do not meet. The batch id and the `source=` partition component follow the same rule (a component over 255 bytes becomes its first 200 bytes plus 16 hex digits of the SHA-256 of the component). Nothing reads the source path back out of a name: scrub, coverage and rebuild take it from the ledger row or the manifest. An object is shared only by attempts at one unit's range. A file or spool file is one host's unit, so two engines archiving byte-identical windows of their own files, or a new file at a path holding the old file's bytes, get separate objects. A Kafka topic-partition is one unit wherever it is read, so an engine that replays a range another engine sharing the ledger uploaded finds that object. The name does not carry the topic's ID: a topic deleted and recreated under the same name restarts its offsets at 0, and a new incarnation whose records are byte-identical at the same offsets would reuse the old incarnation's object, so a reader deduping by object URI would drop them. Only byte-identical records can do this, and the Kafka source reports a recreated topic as `recreated_or_truncated` in `vtop_kafka_partition_events_total` (#675); adding the topic ID to the name is left for later. Compression output is a function of the records and the level within one build (gzip writes no timestamp; a compression library upgrade may change the bytes and so the key, which costs one more object, nothing else), so the same range of the same source re-read with the same settings gives the same key. Before the put, the engine looks at that key:
   - **absent** (the backend's HEAD answers `NotFound`): the batch is put there;
   - **holds an object that verifies strongly** against the batch's size and full digest: the put is skipped and the object is reused (`object_key_reused` in the log). The pipeline then verifies it again like any other, so `VERIFIED` still rests on a read of the stored bytes;
   - **under the S3 Object Lock profile, holds an object that verifies strongly but is not locked as configured** (#709): its retention is read first (a lock or hold the HEAD reports missing is confirmed with `UploadBackend::confirm_lock_absent`, S3 `GetObjectRetention` or `GetObjectLegalHold`, since a HEAD without the read permission omits the headers), and an ended lock, no lock, the other mode or a missing configured legal hold sends the batch to its attempt key like the case below, as a fresh object under the configured lock, counted as `fallback_lock_elapsed`, `fallback_unlocked`, `fallback_lock_mode` or `fallback_hold_missing` and logged as a rate-limited `object_key_fallback` WARN. The pipeline's retention check then holds the fresh object to the lock on the version written before `VERIFIED`. The attempt key is remembered per derived key for the process (`LockFallbacks`): a later replay reuses it when it holds the bytes and is locked, and when it is there and not usable either writes nothing for five minutes (`lock_withheld`), so a store that does not keep locks costs one extra object per range per window, not one per replay. A retention the store cannot report fails the batch before anything is written;
   - **anything else** (the object there does not verify, verifies by size only, or the probe failed with anything but a throttle): the key is left alone and the batch is written under its **attempt key**, named by its `batch_id` as before, with the reason logged as `object_key_fallback`. Nothing that is already stored is ever overwritten, so a damaged object stays for the scrub to report, and a key that would need an overwrite under Object Lock is never written. A throttled probe fails the batch like any other stage.
   - **a backend that cannot report an absent key, a window that rebuilds one an earlier attempt sealed, and a ledger row that recorded the object that attempt uploaded** (#773): the command backends (`awscli`, `minio`, `s3cmd`) cannot tell a missing key from a refused request, so they never write to a derived key and never probe one. They can still read a key the ledger recorded. The replay reads back the stored bytes of the recorded object (`verify_object` against this batch's size and full digest) and **adopts it only when that verifies strongly**: no upload, the replay's row and manifest name the earlier object, and the pipeline verifies it again before `VERIFIED` like any reused object (`object_key_adopted`, counted `adopted`). The name, the ledger's digest and a size match are never enough. Anything else (the bytes do not verify, the object is gone or cannot be read, the backend can confirm only a size, or the recorded key is outside the configured bucket and `upload.prefix`, which is then not read at all) writes the batch under its attempt key as before, as a second object (`object_key_adopt_rejected`, counted `adopt_rejected`). **The recorded key is never written to, deleted or overwritten**, so no absent-key answer is needed and a damaged object stays for the scrub to report. A throttled read-back fails the batch before anything is written, as a throttled probe does (`probe_throttled`). The recorded object comes from memory while the engine runs and from the row recovery claims after a restart. A batch with no checksum has no digest to verify against, so `checksum.algorithm: none` stays per attempt; the Object Lock profile is refused on these backends, so it never adopts. The read-back of an adopted object is one more download of the object per replay on a command backend (verification there is read-back), and the pipeline's own verification is another.

   Two writers of one derived key write the same bytes by construction, so the race between the probe and the put changes no content; in a versioned bucket it adds an identical version at worst. The put must still replace the key whole: S3 puts are atomic, and `localfs` copies beside the key, fsyncs the copy, renames it onto the key and fsyncs the directory (and any directory it created), so a crash mid-copy cannot tear an object that a committed row already verified and a power loss cannot take one the ledger counts as archived. The probe is the only guard against writing over an object that does not verify; a store-enforced conditional put (`If-None-Match: *`) would close the probe-to-put window as well, and is not used yet.

   **What the operator is told.** Every outcome is one log event with `batch_id`, `source`, `range` and `key` (and `fallback_key`, `reason` where they apply) as fields, and a message that says what happened, what the engine did and what to do. Every outcome is also counted in `vtop_object_key_decisions_total{decision}`. The two notices a setting repeats on every batch (`object_key_per_attempt`, and `object_key_fallback` when the store refused or failed the check of a key) are logged at most once a minute per kind and source, with a `suppressed` count; the counter is never limited, and a fallback about one object (it differs, verifies by size only, or cannot be read) is always logged:

   | `event` | Level | Condition and action |
   |---|---|---|
   | `object_key_derived` | info | nothing stored at the derived key; the batch is uploaded under it |
   | `object_key_reused` | info | "object for range R of S already archived and verified; reusing key K, no upload" |
   | `object_key_fallback` | warn | the key holds an object that does not verify (`fallback_differs`), verifies by size only (`fallback_size_only`) or cannot be read back (`fallback_unreadable`), or the store refused or failed the check of the key (`fallback_unchecked`), or, under the Object Lock profile, it verifies but is not locked as configured (`fallback_unlocked`, `fallback_lock_elapsed`, `fallback_lock_mode`, `fallback_hold_missing`; at most once a minute per kind and source); the batch goes under its attempt key instead of overwriting. `lock_withheld`: the attempt key written for the range moments ago is not usable either, nothing is written and the batch fails; and the message says what to check (`vtopctl scrub`, a content-verifying backend, list permission when the store answered 403, the store's health) |
   | `object_key_probe_throttled` | warn | the store throttled the probe; nothing was written, the batch fails and its range is handed back |
   | `object_key_per_attempt` | info | no checksum, or a backend that cannot report an absent key (and no recorded object to adopt, below); the batch is written under its attempt key and a replay will write another object |
   | `object_key_adopted` | info | a backend that cannot report an absent key adopted the object an earlier attempt of the same window uploaded, after its stored bytes verified against this batch's digest (`earlier_batch_id` is a field); nothing is uploaded (#773) |
   | `object_key_adopt_rejected` | warn | the recorded object did not verify (bytes differ, size only, gone or unreadable) or lies outside the configured bucket and prefix; the batch is written under its attempt key as a second object, `fallback_key` names it, and the recorded object is never written over or deleted; run `vtopctl scrub` (#773) |

   A window that rebuilds one an earlier attempt sealed is reported once more, after its key is decided, and counted in `vtop_replay_rebuilds_total{result}` (#626), with `earlier_batch_id` beside the fields above:

   | `event` | Level | `result` | Condition and action |
   |---|---|---|---|
   | `replay_rebuilt` | info | `exact` | the window covers exactly the recorded range and was sealed at the recorded instant, so it names the same derived key, and the key decision used it (with `recorded_digest`, or `unknown` when the earlier attempt recorded no upload); its bytes match the object the earlier attempt uploaded, where the ledger recorded one. Without a digest of both attempts the range is all that is compared, and the line says that the bytes were not |
   | `replay_key_fallback` | info | `fallback` | the window covers exactly the recorded range with the same bytes, but the key decision fell back to the attempt key (an `object_key_fallback` or `object_key_per_attempt` event for the same batch says why), so a second object is written; the counter for the reason is `vtop_object_key_decisions_total` |
   | `replay_bound_refused` | warn | `refused` | the re-read could not stop at the recorded end (the reason is a field); it reads to the current end as before, so a second object may be written; rate-limited per source with a `suppressed` count; find what rewrote or truncated the source, and run `vtopctl audit-coverage`; if the file or spool is shorter than the range's end, or the spool was replaced while the engine ran, the line says that the range may be gone. Not written, but counted, if the file of the range was replaced or cut and is not found under another name: the range is lost, and the ERROR line `it will not be re-read` names it in the same pass |
   | `replay_bound_held` | info | `refused` | the source no longer has the range, and a `VERIFIED` batch that waits for the object store holds it; nothing to do |
   | `replay_bound_too_large` | warn | `too_large` | the range is over 4x the current limits and is not bounded; raise the limits back or accept a second object |
   | `replay_window_dropped` | warn | `dropped_at_stop` | the engine stopped inside a rebuild; the partial window was dropped, and the next start reads the range again; nothing to do |
   | `replay_bytes_differ` | warn | `bytes_differ` | the window covers exactly the recorded range, but its digest differs from the object the earlier attempt uploaded (the row's `object_sha256`); the batch is written under its own key and the earlier object is left untouched; nothing to do if compression, format or checksum settings changed since, otherwise run `vtopctl scrub` |

   Each is reported once the batch is VERIFIED, so an attempt that fails again (a store outage) is not counted. A window whose row recorded no seal instant (a row from before v0.10.0) is not reported unless its digest differs: it was sealed when it was read again. The earlier digest is the one the ledger recorded with `OBJECT_UPLOADED`. A failed attempt that put its object and then lost that write (a crash, or a ledger fault) records none, so a rebuild of it is judged on its range alone and counted `exact`, its event saying `recorded_digest: unknown` and that the records were not compared.

   **What stays per attempt, and why.** The `batch_id` keeps its stamp and random suffix: it names the ledger row and the manifest (`{batch_id}.manifest.json`). A ledger row is one attempt: a FAILED or `REPLAY_REQUIRED` row and the row of the replay that succeeded are both kept, and a unique id per attempt keeps their transitions and claims apart (`batch_id` is the primary key of both stores). A manifest is per attempt for the same reason: it carries the `batch_id`, its own `created_at` and the self-hash and version id its row pinned (#135), so one attempt's manifest written over another's would break the pinned row's binding. Several manifests can therefore name one object, and they are always attempts at one unit's range with the same bytes, so a reader can dedupe them by the object URI. Batches of different units never share an object.

   **Where a replay still writes a second object.**
   - The batch boundaries differ, where the replay could not rebuild the window as first cut. Since #626 a file, spool or Kafka range handed back (by the running engine from memory, by recovery from its row) is re-read up to its recorded end and no further: the adapter stops the read there (`SourceAdapter::bound_replays`; for Kafka, the partition's offsets above the window's last are rejected without counting against the topic's budget, and the partition is paused for the rest of the pass), file and spool sources read on from it in the same pass as the next window (Kafka in the next pass), and the engine seals the rebuilt window exactly at its end, not by a threshold, its age or a forced flush (`process-once`, the shutdown flush). So a replay over a file that has grown since rebuilds the bytes the failed attempt uploaded and names its object. What still reads to the current end, as before: a range whose re-read cannot stop at its end (`refused`: a line crosses the recorded end, the file under the range was replaced or is now shorter than that end, a rotated file re-read through its kept descriptor, whole-file mode, a Kafka partition whose log no longer holds the range because retention or compaction moved past it); a Kafka range read under another consumer group; a range over 4x the current `batching.max_records` or `max_bytes` (`too_large`, so the window it would hold stays bounded); and a range whose row a power loss rolled back, which leaves nothing to rebuild from. A power loss still archives again at most what was in flight (§12, `ledger_power_loss.rs`). A stop inside a rebuild drops the partial window (`dropped_at_stop`): flushing it would name another object, and its range, never committed, is read again at the next start. A rebuilt window and the bytes after it can be two windows of one unit in the same cycle; when the rebuilt one fails again and the later one verifies, the later one is held VERIFIED (`commit_held_back`, WARN) rather than committed, since its commit would move the committed point past the failed range and clamp that range's rewind. It settles once the failed range has been read again and committed. A window held `VERIFIED` above a range being read again, by recovery (item 2) or in a pass (`commit_held_back`), is recorded like a window handed back, because the re-read below it runs on through its range: its re-read stops at its recorded end and is sealed at its recorded instant, so it names the object it already has (`replay_rebuilt`, which says it was sealed above a range that was handed back), and the held row commits after the rebuilt window has committed through its end, which moves no source. The held row and its rebuild are two `SOURCE_COMMITTED` rows, with a manifest each, naming one object. That holds when the held row wrote its range under the derived key. When it did not (its check of the derived key failed while it was written, a read-back that failed the store's checksum during a store fault, say, so it went to its attempt key), the rebuild names the derived-key object and the held row its own: committing both put every record of the range in two committed objects, which the `verification-failed` DR drill found. So before a row that waited is committed (a row held back in a pass or by recovery, settled by `settle_one`, and every `VERIFIED` row recovery commits), the engine asks the ledger for a `SOURCE_COMMITTED` row of the same unit over exactly the same range, with the same object digest, in another object (`StateStore::committed_batches_with_digest`). The copy's row says only that its object verified when it committed, so its stored batch is checked first, as `vtopctl scrub` checks a committed row: a copy whose object or manifest is gone or no longer verifies is not trusted with the range (`committed_copy_not_confirmed`, WARN), and the row, verified, commits as before; a store that cannot be read leaves the row `VERIFIED` for a later pass. If there is a copy that checks out, the row is retired `FAILED` then `SUPERSEDED` instead of committed (`verified_range_already_committed`, WARN), after the same source commit as before, which moves nothing: the copy committed the source through the same end. If the `SUPERSEDED` write fails after the `FAILED` one, the next pass finishes the retirement (and a restart retires the row as a range its source has committed past). Nothing is lost, since the copy's object holds the same bytes, verified; the row's own object stays in the store, named by no committed row, and `vtopctl audit-coverage` reports it as unreferenced (storage cost, not loss). Without the same digest nothing proves the copy holds the row's records (the same range with other bytes: a file rewritten in place, a compression library that changed its output), and the row commits as before, a duplicate at worst. A ledger that cannot answer leaves the row `VERIFIED` for a later pass. The pipeline's commit of a window it has just read is not checked, which keeps a ledger query off every batch: a read resumes at or above its unit's committed point, so a fresh window covers a committed range only after that point was lost (a ledger rolled back, a consumer group reset). Before, the re-read cut that range again by the thresholds and in the hour it ran, under new keys, and archived it a second time beside the verified object (118,318 records of one Kafka partition after a SIGKILL under pipelined archiving). A window buffered above a range handed back (the bytes read on after a rebuilt window that then fails again) is dropped at the rewind, since the source reads it again, so it cannot be flushed and committed on its own while that range is rebuilt over several passes.
   - The partition prefix differs, for a row that recorded no seal instant. Under `partitioning.time_source = seal` (the default) the time partition comes from the instant the window was sealed. Since #626 a window that covers exactly a range an earlier attempt sealed and handed back is sealed at that attempt's instant, read from memory while the engine runs and from the row's `sealed_at` after a restart, so a replay in a later hour names the same key. What is left: a row written before v0.10.0 (no `sealed_at`), a range whose row a power loss rolled back (no row at all), and a window that does not cover exactly the recorded range (the item above). `event` keeps the original hour for Kafka in every case.
   - No digest names the object: with `checksum.algorithm = none`, every attempt uses its attempt key, as before. On a backend whose HEAD cannot tell an absent key from a refused request (the command backends: `awscli`, `minio`, `s3cmd`; native S3 answers `NotFound` only for a 404, and a 403 from a caller without list permission falls back), every attempt also uses its attempt key, but a replay that rebuilds exactly the window of a failed attempt whose object the ledger recorded adopts that object when it verifies (#773, above). What still writes a second object there: a replay with no recorded object (the earlier attempt's upload never reached its ledger write, or a power loss rolled the row back), a recorded object that does not verify, and a window that could not be rebuilt as first cut. An object of an attempt that was not replayed is not found by name.
   - An archive written before #626 used attempt keys only; a replay of one of its ranges does not find that object by name and writes a derived one beside it. Recovery, scrub and the coverage audit read object locations from the ledger and the manifests, never from the shape of a key, so archives with either kind of key, or both, are recovered, scrubbed and audited as before.
4. A state/storage mismatch (e.g., an object present but unverified) is resolved by re-verifying or re-uploading **before** any commit.
5. **While the engine is running, a failed range is handed back at once, and the hand-back does not wait on the ledger.** Adapters advance their read position when they *read*, not when a batch commits, so a batch that fails (or errors before `VERIFIED`) is handed back to its source at the end of the cycle that failed it, not at the next restart. Otherwise the next cycle reads on from the end of the failed range and the first later range to verify commits past it, leaving those bytes unarchived (#552).

   The ledger records the decision as recovery does — `FAILED`, then `REPLAY_REQUIRED` — but, **unlike recovery (item 2), the rewind is unconditional**: it happens when the `FAILED` write fails, when the `REPLAY_REQUIRED` write fails (the row stays `FAILED`), and after any other error before `VERIFIED`, such as a ledger write that failed mid-pipeline, when the engine cannot even tell whether the ledger holds a row for the batch (#627). The two paths start from different read positions, and that is why one rule does not fit both:

   - At startup the read head is seeded at the committed point, which is at or below every uncommitted range. A rewind withheld there leaves the range ahead of the head.
   - While running, the head is already past the failed range. A rewind withheld there lets the next cycle read on and a later batch commit past the range; the restart that then marks the stale row for replay clamps its rewind to that commit, and the range is never archived.

   So a rewind on an unrecorded decision costs at most a duplicate, and withholding it costs the data. The duplicate is the object the failed attempt may have left in the store, with no `VERIFIED` row naming it; the range itself is archived once, by the batch that re-reads it. The stale row, if one was written, is visited by the next recovery, which records the replay decision and rewinds — clamped to the committed point, so nothing already archived is read again. The same holds for a write refused by the claim fence (#557): it means another engine claimed the row, and since sources are not divided between engines (two engines on one store are unsupported, [PRODUCTION_HA.md](PRODUCTION_HA.md) §19), this engine cannot know that the claimant will read the same bytes, so it hands its own range back too. A batch that reached `VERIFIED` is never handed back: its object is in the archive, and a failed source commit leaves it `VERIFIED` for recovery to retry (item 1).

   A cycle in which a batch failed waits before reading again, because the failed range is now read again and a tight loop would hammer a store that is down. The wait is the idle interval, doubled for each further failure in a row up to a minute, less up to a quarter as jitter. A commit ends the row: when one lands in the same cycle as a failure, that failure counts as the first, so a stream that keeps failing does not space out the rounds of one that commits beside it. A cycle with neither changes nothing while a range is still being read again, buffered or in flight, since a batch's outcome is seen in a later cycle than the one that sent it; with nothing outstanding the row ends too. The wait is the whole loop's, not one stream's: while another stream keeps failing, a stream that had nothing to commit for several failing rounds can find its next records read up to a minute late. With the default settings that can happen for each batch that such a quiet stream seals on age; the delay stays at about a minute and does not add up.

   Limits, stated rather than implied: a ledger written by a build *before* #552 can already contain a committed range above a failed one. For a file or spool whose failed row is still open, recovery now archives what is missing (above). It does not reopen a row that an earlier release retired as `SUPERSEDED`: finding those holes is the job of the archive coverage audit (#560). And an earlier release may have pruned the committed row that archived a range whose failed row is still open; that range is then archived once more. A spool whose identity changed since the batch was read cannot be rewound; that is reported as an error and the range is not re-read — but only for a marker that recorded an inode: a legacy marker without one keeps the old size-only check and can rewind a replacement. The file adapter checks identity on replay the same way: a range whose file now has another inode (rotation, #558), is shorter than when the range was read, or keeps the inode but has different first bytes (a same-inode replacement, #578) is refused rather than re-read - unless the file it was read from can still be reached and is proven to be that file, in which case the range is re-read from it (section 7.2, #621): through a descriptor the adapter kept on it in the same process, or, after a restart, under whatever name it has by then, found by inode among the entries of the path's directory and the files the source's patterns match. A range read before a `copytruncate` is still refused - the copy has a new inode, so it cannot be proven to be the file - as is one whose rotated file was compressed or removed before a restart. The inode and content checks apply only to a marker that recorded them; a legacy marker keeps the size-only check against the file at its path, and is never re-read from a rotated file. Every refused rewind, in a cycle or in recovery, is counted in `vtop_source_replay_refused_total{tenant,source_type}` as well as logged.

This guarantees: no source progress marker is committed unless its object and manifest are durably stored and verified, and no committed marker is double-committed. Source progress is **never** advanced for unverified data.

---

## 14. Observability and metrics

The `metrics` module records per-batch, end-to-end measurements, emitted as structured `tracing` events (to stderr) and via `vtopctl process-once --json`:

| Category | Measurements |
|----------|--------------|
| Size / transfer | Uncompressed vs compressed bytes, compression ratio, % space saved. |
| Per-stage latency | compress, checksum, object upload, manifest upload, verify, commit (ms). |
| Throughput | records/s, uncompressed MiB/s, effective upload MiB/s of the compressed object. |

The engine also exports aggregate counters and histograms in Prometheus format at `/metrics` when `VTOP_METRICS_ADDR` is set (`crates/vtop-cli/src/metrics_server.rs`; the catalogue is in [NODE_OBSERVABILITY.md](NODE_OBSERVABILITY.md)), and the same series over OTLP when `OTEL_EXPORTER_OTLP_ENDPOINT` is set (#683). All logs go to stderr; `--json` output is machine-readable.

---

## 15. Concurrency and backpressure design

- The pipeline advances each batch through ordered stages; **state is persisted before each transition**, so a crash at any point leaves a recoverable journal. Batches overlap across cycles (§5.2), each in a task of its own, bounded by the upload width.
- Adaptive sealing (records/bytes/age) bounds in-flight batch size, and the in-flight byte budget (`width × max_bytes`, §5.2) provides backpressure: a slow upload stage stops reading once that budget is held, rather than growing memory unboundedly.
- Source adapters **may** signal backpressure to the batching layer (protocol §6).
- The Kafka adapter's manual offset commit (auto-commit disabled) ensures the broker's notion of progress tracks the engine's verified-and-committed progress, not its in-memory read position.
- **Every call the engine makes to its object store and state store has a deadline** (#556). A store that accepts a connection and never answers would otherwise block the awaiting cycle forever, with the process alive and the health endpoint green. The native S3 backend sets the SDK's first-byte (read), per-attempt and whole-operation limits from `upload.request_timeout_seconds` (default 300 s per attempt; the whole operation is allowed the SDK's three attempts); its connect limit is a fixed 10 s, not configurable — the SDK's own defaults bound connecting but not waiting for a response, which the `request_deadline` test shows against a socket that accepts and stays silent. Those SDK limits end when the response headers arrive, so every response BODY the engine reads afterwards (verification, manifest recovery) is bounded separately, by the whole-operation allowance; a store that sends headers and then drips the body fails the read rather than holding it open. The compatibility backends use `upload.command_timeout_seconds`. The state store is wrapped so every request is bounded by `engine.state_store_timeout_seconds` (default 30 s; whole-ledger scans such as startup recovery get ten times it), and opening a Postgres store (connect plus schema check) is bounded by the same value. An expired request is an ordinary failure to the engine — a failed upload fails the batch, and recovery re-reads its range — but it is an **unknown outcome**, not a failed one: the store may have applied it. That is safe here because every ledger transition is checked against the state machine and recovery re-reads rows it finds incomplete; the worst case is a range archived twice, never one lost. A request that carries a body — an object, a multipart part, a manifest — is allowed `request_timeout_seconds` plus its size at `upload.request_min_bytes_per_second` (default 4 KiB/s) for each attempt, and its connector read timeout is disabled so the attempt timeout alone bounds it (#663). A fixed deadline on a body is a deadline on the request's share of the link: on a policed 10 Mbit/s uplink at 100 ms the shipped width put 24 part uploads on the link at once, each moved about 11 KB/s, and an 8 MiB part could not cross in 300 s, so every attempt was cut and re-sent from its first byte and the default configuration committed nothing. The floor is per request because the width times the parts in flight share the uplink. A store that stops reading a body is still caught within seconds by the SDK's stalled-upload protection; what the scaled allowance lengthens is how long a store that has read a body may take to answer. Not covered: `vtopctl migrate`, an operator-run one-shot command whose Postgres connection and schema statements carry no deadline (a schema change on a large ledger can legitimately be slow) — an operator who sees it hang interrupts it, and the migration's statements are idempotent, so running it again is safe.
---

## 16. Benchmark harness

A self-contained framework under `benchmarks/` drives the compiled `vtopctl` binary (it never imports engine code) to measure throughput, latency, compression, and replay across input volumes, file sizes, formats, batch settings, compression algorithms, checksum algorithms, and backends. It produces CSV plus `summary.json`/`summary.md` per run and a side-by-side matrix across runs. See `benchmarks/README.md` for usage.

---

## 17. Extensibility

The engine depends only on the `SourceAdapter` and `UploadBackend` traits, so new capabilities can be added without changing `vtop-core`.

| Add a… | Do this | Contract |
|--------|---------|----------|
| Source | Implement `SourceAdapter` (records + markers, forward reads, no self-commit, replayable). | Protocol §6. |
| Backend | Implement `UploadBackend` (`upload`, `verify_object`, `ensure_bucket`); declare verification strength. | Verification-before-commit, protocol §17. |
| Format | Extend `detect` and/or declare per stream; record format in the manifest. | Protocol §8.2. |
| Checksum | Add to `checksum`, computing over compressed bytes; record algorithm + value. | Protocol §10. |
| Partition field | Resolve deterministically from declared policy in `partitioning`. | Protocol §16. |

No extension may weaken the commit rule (protocol §13) or the replay rule (protocol §14).

---

## 18. Implementation status and direction

A one-screen map of how far this architecture is built and where it is going.
The authoritative, maintained version is
[PRODUCTION_HA.md](PRODUCTION_HA.md) Part I (status) and Part III (roadmap);
this table exists so a reader of the architecture does not mistake design for
reality.

| Architectural element | Status | Notes |
|---|---|---|
| Pipeline, state machine, commit rule (§5, §12–13) | ✅ shipped | Enforced in state machine + state store + pipeline; crash/replay tested in CI. |
| Source adapters: Kafka (`assign`), file (line + `whole_file`), syslog spool (§7) | ✅ shipped | Kafka consumer-group (`subscribe`) fleet mode is future work. |
| Upload backends incl. `localfs`, hardened command backends (§8) | ✅ shipped | Verification strength declared per backend (protocol §17). |
| `StateStore`: SQLite + PostgreSQL, shared battery, DB constraints (§12) | ✅ shipped | Retry-on-`40001`; `vtopctl migrate` privilege split; retention (#128). |
| Manifest self-hash + keyed BLAKE3 MAC, version pinning (§9) | ✅ shipped | MAC key rotation through key ids and a keyring shipped (#685, `0.4` manifests). Public-key signatures are future work. |
| Metrics endpoint + readiness, dashboards-as-code (§14) | ✅ shipped | OpenTelemetry export (traces and metrics over OTLP, idle until configured, #683) shipped too. A Prometheus alert rule set, unit-tested with `promtool`, with a runbook section per alert and documented SLOs, shipped too (#720, `observability/prometheus/vtop-rules.yaml`); wiring it to an Alertmanager is the deployment's. |
| Deterministic object naming (§11, §13) | ✅ objects (#626) | Object keys derived from source, range and content digest; reused only after strong verification. Narrowed, not closed: manifests stay per attempt, and the limits in §13 item 3 still produce a second object. |
| Multi-instance fleet (consumer groups + multi-writer recovery) | ⬜ planned | Phase 5; single-instance lock (#66) until then. |
| Engine Kubernetes chart | ⬜ planned | Phase 7 — `helm/vtop` deploys the cluster plane, not the engine. |
| File/syslog HA (leases) | ⬜ optional | Phase 9, gated on an explicit product decision. |

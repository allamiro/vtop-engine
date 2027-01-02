# VTOP Engine — Production HA: Design, Status & Roadmap

> **Status:** living design + execution document. **Audience:** engineers,
> operators, and decision-makers taking the VTOP *engine* (the telemetry-object
> transfer pipeline: `vtop-core`, `vtop-state`, `vtop-adapters`, `vtop-upload`,
> `vtopctl engine`) from a single-process deployment to a highly-available
> fleet, without weakening the core guarantee.
>
> This is the **single source of truth** for engine HA: Part I says where
> things stand, Part II holds the architecture and operational reference,
> Part III holds the phased roadmap, risks, and readiness gates. It replaces
> the former `PRODUCTION_HA_PLAN.md` / `PRODUCTION_HA_ROADMAP.md` pair.
>
> Normative behavior (states, commit rule, verification classes, naming) is
> defined by [`VTOP_PROTOCOL_DRAFT.md`](VTOP_PROTOCOL_DRAFT.md); this document
> cites it as "protocol §N" and describes how to *deploy* a conformant engine,
> not what conformance means. Claims that depend on unbuilt work are marked
> **[PROPOSED]**; shipped behavior is marked **[IMPLEMENTED]**.
>
> Scope note: this document is about the **engine pipeline**. The distributed
> VTOP *cluster* (`vtop-meta` Raft metadata, `vtop-node`, `vtop-broker`,
> `vtop-log` sealed-segment replication) is a separate plane with its own
> narrative roadmap in [`ROADMAP.md`](ROADMAP.md); §25 explains how the two
> relate.

---

## Table of contents

**Part I — Status**
1. Where things stand

**Part II — Design & reference**
2. Scope, goals, assumptions
3. System model
4. Definition of VERIFIED
5. What production-grade HA needs
6. The `StateStore` abstraction
7. Object storage, idempotency & Object Lock / WORM
8. Kafka HA: choreography, rebalance, autoscaling
9. Deployment topologies
10. Docker Compose vs. real hardware
11. Hardware sizing
12. Database choice matrix
13. Configuration & environment reference
14. Observability
15. Failure modes & recovery
16. Backup, restore & disaster recovery
17. Security hardening
18. Operator runbook & rollback procedures
19. Known limitations

**Part III — Roadmap & governance**
20. Roadmap: phase model and details
21. Roadmap table
22. Risk register
23. Production-readiness checklist
24. Open decisions requiring human approval
25. Relationship to the cluster roadmap
26. TL;DR

---

# Part I — Status

## 1. Where things stand

This section describes `main`. What each release shipped, and the limits
it shipped with, are in [ROADMAP.md](ROADMAP.md).

**Done**
- `StateStore` trait extracted; engine holds `Box<dyn StateStore>`; scheme
  factory on `engine.state_store` (Phase 1).
- Verify-before-commit guard centralized in `vtop-core`; backend-agnostic
  shared test battery (Phase 2).
- PostgreSQL backend behind `--features postgres`: `PgStateStore`, state-aware
  DB constraints, retry-on-SQLSTATE-`40001`, `vtopctl migrate` under a
  separate privileged identity, runtime role denied DDL/`DELETE`/`TRUNCATE`
  (Phase 3). **Tier 1 (single engine + Postgres) is deployable today from the
  container image (v0.11.0 or later) or a source build with
  `--features postgres`** — the release binaries do not enable the feature.
- Ledger retention/pruning: `engine.ledger_retention_days` incremental delete
  on SQLite; `vtopctl prune-ledger` under a maintenance identity on
  PostgreSQL (#128, part of Phase 8).
- Prometheus metrics + readiness endpoint, opt-in via `VTOP_METRICS_ADDR`
  (`vtop-observe`); structured per-stage events; OpenTelemetry export (traces
  of each batch's lifecycle, the metrics over OTLP, trace ids in the JSON
  logs), built in and idle until `OTEL_EXPORTER_OTLP_ENDPOINT` is set (#683);
  Grafana/Loki/Mimir/Tempo/Alloy compose stack and generated dashboards in
  `observability/` (part of Phase 6).
- Single-instance safety: exclusive work-dir lock at startup (#66) so the
  unsupported multi-writer configuration fails loudly instead of corrupting
  progress.
- Release hygiene: SBOM, cosign signatures, `SHA256SUMS`, `cargo-deny` in CI
  (part of Phase 8's security baseline).

**Not started — the critical path to a fleet**
- Phase 5: Kafka consumer-group fleet mode. The consumer still uses per-read
  `assign()`; no `VTOP_KAFKA_GROUP_MODE` toggle; no multi-writer recovery
  (`FOR UPDATE SKIP LOCKED` / leases, #93).
- Phase 7: an engine Helm chart. `helm/vtop` deploys the *cluster* plane, not
  the engine.

**Partially done**
- Phase 4: deterministic / content-addressed object keys + idempotent retry.
  **Objects done (#626, #688):** the object key is derived from the source,
  the range and the content digest, and an existing object is reused only
  after it verifies strongly, and a replay in a later hour is sealed at the
  recorded instant of the window it rebuilds (v0.10.0). Remaining: batch
  boundaries are not reproduced after a power loss, a row from before
  v0.10.0 records no seal instant, and manifests stay per attempt
  ([ARCHITECTURE.md](ARCHITECTURE.md) §13 item 3).
- Phase 6 (observability & ops): metrics, readiness, dashboards, OTLP trace
  export and a unit-tested Prometheus alert rule set with runbooks and
  documented SLOs exist (#720), including a state-store write-latency SLO
  and its alert (`VtopStateStoreWritesSlow`).
- Phase 8 (retention/backup/DR/security): retention shipped, and an
  attributable audit trail for every state-changing command (#694); a
  backup/restore runbook (#734), DR drills (#735), and the divergence checker
  have not been exercised.

**Optional / gated**
- Phase 9 (file/syslog HA via leases) — only if distributed file/syslog
  ingestion is actually required (open decision §24.1).
- Phase 10 (production readiness review) — after the target tier's phases.

---

# Part II — Design & reference

## 2. Scope, goals, assumptions

### 2.1 What we are building toward
Take the VTOP engine from a **single-process deployment** (one engine, its own
ledger) to a **horizontally scalable, highly-available** telemetry-object
transfer engine, **without weakening the core guarantee**:

> **SOURCE_COMMITTED is forbidden until VERIFIED is true.**

### 2.2 Non-negotiable invariants
- **Verify-before-commit** — source progress (Kafka offset / file byte cursor /
  spool position) advances only after the object **and** manifest are uploaded
  and verified.
- **Replay safety** — a crash at any stage is recoverable with **no data loss**.
- **Delivery semantics (accurate):** today the system is **at-least-once**. A
  replay of the same bytes reuses the stored object (content-addressed keys,
  #626), and a replay is rebuilt as first cut (v0.10.0); a replay that could
  not be rebuilt as cut,
  a later seal-time hour for a row from before v0.10.0, no checksum or a
  command backend can still leave a duplicate object (§2.5, §7).
  Protocol §15.1's deterministic naming MUST is narrowed by #626, not closed.

### 2.3 Non-goals
- Not a stream-processing/analytics engine (only framing/format detection).
- Not a datastore for the telemetry itself — object storage is the archive.

### 2.4 Assumptions
This plan is "safe under these assumptions"; where one fails, the relevant
section calls out the consequence.
- **Kafka is the primary production ingress** (file/syslog are secondary; their
  HA is optional and built only if required).
- Source systems **retain data long enough for replay** (Kafka retention; files
  retained + fingerprinted; syslog durably spooled before ingest).
- **Object keys and manifests should be deterministic** for safe retry — **not**
  true today (§2.5); a **[PROPOSED]** change.
- Object storage provides **read-after-write consistency** on the verification
  path (true for S3 and MinIO today).
- **Secrets are injected externally** via a secret manager (never in `config.yaml`).
- Production uses **TLS everywhere** (Kafka, DB, object store, metrics).
- **File/syslog HA requires extra coordination** (leases) and is built only if
  required.

### 2.5 Current vs. target behavior (read this before trusting any HA claim)
| Property | Current code | Target for production HA |
|---|---|---|
| Object key | `vtop-<engine>-<source>-<range>[-i<inode>]-<digest>` for files and spools, `vtop-<source>-<range>-<digest>` for Kafka — **deterministic for the same bytes** (#626); falls back to the per-attempt `vtop-<UTCstamp>-<source>-<range>-<uuid8>` without a checksum, on a command backend (which adopts the recorded object of a failed attempt of the same window when its stored bytes verify, #773), or when the derived key holds bytes that do not verify | **Deterministic or content-addressed** so retries are idempotent |
| Replay outcome | Same bytes → **the stored object is reused** after strong verification; other boundaries, a later seal-time hour for a row from before v0.10.0, or other bytes → **second object, no overwrite, no loss** | Retry resolves to the **same** object/version; duplicates impossible **[PROPOSED]** |
| File/syslog cursor | Lives **only in the state store** (rebuilt from `SOURCE_COMMITTED` rows) | Same. A switch of the backend starts at byte 0 again (§6.4) |
| Kafka offset | Committed to the **broker** after VERIFIED (resumes broker-side) | Same; consumer-group mode for multi-instance **[PROPOSED]** |
| Concurrency | Single process, **single-instance lock enforced at startup** (#66) | N replicas via Kafka consumer groups **[PROPOSED]** |
| State backend | **SQLite and PostgreSQL** (feature-gated) behind the `StateStore` trait **[IMPLEMENTED]** | Same; Postgres-compatible store is the production path |
| Metrics | Prometheus endpoint, opt-in via `VTOP_METRICS_ADDR` **[IMPLEMENTED]**; OTLP traces, opt-in via `OTEL_EXPORTER_OTLP_ENDPOINT` **[IMPLEMENTED]** | Same, plus alerting (§14) |

---

## 3. System model

VTOP has a clean **two-plane** design; understanding it keeps the HA design small.

| Plane | Holds | Component | Scale/HA story |
|---|---|---|---|
| **Data plane** | telemetry bytes | Object storage (S3 / MinIO) | Durable + HA-capable; add Object Lock (WORM) |
| **Control plane** | batch lifecycle ledger | **State store** (SQLite dev / Postgres prod) | The single thing blocking horizontal scale |

```
  sources                        VTOP engine                               archive
 ┌─────────┐  read   ┌─────────────────────────────────────────────┐  put   ┌──────────┐
 │ Kafka   │────────►│ discover → batch → seal → compress →        │───────►│ S3 /     │
 │ files   │         │ checksum → upload object → upload manifest  │        │ MinIO    │
 │ syslog  │         │ → VERIFY → COMMIT source progress           │        │ (WORM)   │
 └─────────┘         └──────────────────────┬──────────────────────┘        └──────────┘
                                            │ ~9 small state writes/batch
                                            ▼
                             ┌──────────────────────────────┐
                             │         STATE STORE          │
                             │ replay ledger; enforces the  │
                             │ verify-before-commit rule    │
                             └──────────────────────────────┘
                               SQLite (dev) · Postgres-compatible (prod)
```

**Codebase facts that shape the plan:**
- ~**9 tiny state writes/batch** (`save → sealed → compressed → checksummed →
  object_uploaded → manifest_uploaded → verified → source_committed`) + a recovery
  scan (`list_incomplete`) at startup.
- The run loop is **single-process**, and the engine takes an exclusive
  instance lock at startup (§19).
- The **bottleneck is S3 upload**, not the state store.
- **Object keys are deterministic only for the same bytes** (§2.5, #626) — central to §7.

---

## 4. Definition of VERIFIED (precise)

The whole invariant hinges on `VERIFIED`, so it must be unambiguous. This
section operationalizes the protocol's commit rule (protocol §13) and
verification semantics (protocol §17); the state names are those of the
protocol state machine (protocol §12).

**A batch is VERIFIED only when all of the following hold:**
1. the **object exists** in object storage;
2. the **manifest exists** in object storage;
3. the **object size matches** the manifest's recorded size;
4. the object **checksum** (SHA-256 or BLAKE3), derived from stored bytes or
   computed by the storage service, **matches the manifest checksum** — this
   is the **strong** class, and it is what item 4 means under the default
   configuration; see the verification-strength note below for the explicit
   opt-outs that weaken it;
5. the **state store has persisted** `object_key`, `manifest_key`, checksum,
   checksum algorithm, compression type, source range, and `batch_id` **before**
   the VERIFIED transition;
6. **[PROPOSED]** the S3 `version_id` (and/or checksum header) is recorded when
   Object Lock / versioning is enabled;
7. **verification failure prevents source commit** — the batch never advances to
   SOURCE_COMMITTED.

**Verification strength (current code):** protocol §17 names three classes —
**strong** (stored-content/service-computed checksum), **backend-limited**
(size/existence only), and **disabled checksum** (size-only by configuration,
the weakest, an explicit opt-in). The engine's verification result carries a
single strength flag, so the code REPORTS the third class through the same
flag as the second: `checksum.algorithm: none` verifies size and existence
only and surfaces as a backend-limited result. Strong verification defaults
on, and `upload.require_strong_verification: false` is the explicit
compatibility/lab opt-out that allows a non-strong result to commit — so
under the default, batches produced with checksums disabled **refuse to
commit**, and running that way requires both opt-outs deliberately: the
algorithm choice and the strength opt-out, each visible in configuration.

**The opt-out is announced, not hidden (#629).** A size-only check
**accepts same-size corruption**: a corrupted or replaced object of the
recorded size is committed as verified. With
`upload.require_strong_verification: false`, an engine started for `run`,
`process-once` or `replay` logs one WARN at startup naming that consequence
and the key. `vtopctl run` with `VTOP_METRICS_ADDR` set, the one process
that serves metrics, also sets `vtop_verification_mode{mode="size_only"}` to
1 (the `strong` series reads 0), so an alert can fire before any batch
moves; the one-shot commands build no registry and export nothing.
`vtopctl validate --config <file>` prints the same warning and still exits 0;
there is no strict or production profile for it to refuse in. Every
size-only verification logs a WARN with its batch id, and
`vtop_verification_backend_limited_total` counts it where
`vtop_verified_total` counts verifications: when the running engine marks the
batch VERIFIED, and when recovery commits a VERIFIED row that was verified
on size alone. The ledger records which class each row was verified with,
`strong` or `size_only`, in the same write as its VERIFIED transition (#664),
and recovery counts a commit by that class - including a row a later pass
settles - not by what its own storage re-check finds after the restart: a
strong row whose re-check confirms only size is not counted, and a size-only
row whose re-check finds a digest is. A row verified by a release before
#664 has no class and is counted as before, by its re-check. A row recovery
re-checks but holds back under a lower incomplete range is logged, not
counted, so a restart does not count it again. Under the strong default, the re-check logs the size-only result it
refuses. The per-batch WARN
is not rate-limited: it replaces that batch's INFO `verification_passed`
line, so it is no more frequent than the batch log itself.

**Per-stream checksum selection (#669).** An entry in `streams.yaml` may set
`checksum: { algorithm: sha256 }`, `blake3`, or `none`. An omitted (or null)
checksum inherits `config.yaml`'s algorithm; a block without `algorithm`, or
with any other key, is refused at load rather than read as an override. Only
the first entry per `source_name` applies, as everywhere in `streams.yaml`. The global
`upload.require_strong_verification` floor applies to every stream: a stream
that sets `none` is rejected at config load when the floor is on, and warns by
stream name when it is off. The runtime floor still refuses any size-only
backend result. `validate --print-effective` shows each stream's resolved
`checksum.algorithm` and `verification_method`, with origin `stream` when the
entry sets its own; at startup the engine logs one INFO
`stream verification settings` line per stream with its algorithm, origin and
method.

On native S3, SHA-256 uses a service-computed checksum from HEAD, falling
back to read-back if no usable whole-object checksum is supplied; BLAKE3
always reads the stored body back and hashes it. Read-back consumes download traffic
and hashing work. Local filesystem and command compatibility backends check
stored content for either enabled algorithm. Choose explicitly for the
backend and workload; there is no automatic cost-based selection and no
per-stream `read_back` setting in this release.

**Upgrade note:** engines predating this setting silently ignore a stream's
`checksum` key and use the global algorithm. Upgrade every engine before
relying on per-stream settings, retain a strong global algorithm during the
upgrade, and run the new `validate` afterward. Existing batches retain their
manifest-recorded algorithm: recovery and scrub use it even after config
changes. Sharing a ledger does not change that rule. Downgrade remains
unsupported.

### Explain effective configuration before starting

`vtopctl validate --config <file> --print-effective` prints a `default` block
for unmatched discovered sources and one block per configured stream. The
`default` block is also present without `streams.yaml`. Every setting identifies
its origin: `stream`, `global`, or `built-in default`. This is a static explanation:
no source, state store or object store is contacted, and secret references are
not resolved. A stream whose tenant is omitted uses the built-in `default`
tenant, matching the engine; unmatched sources use `engine.tenant`.

Add `--json` for the versioned shape
`{"status":"ok","warnings":[],"effective_version":1,"effective":{"default":{},"streams":[]}}`.
Each setting in a block has `value` and `origin` fields. The explicit allowlist
covers identity, evidence, placement and batching; it omits secret values and
references, including the manifest MAC key's environment-variable name. The MAC
setting reports only `enabled` or `disabled`.

The verification method is the backend's preferred path: native S3 with SHA-256
uses `store_checksum` when a service whole-object checksum is available, falling
back to `read_back` otherwise (including multipart objects). Native S3 with
BLAKE3, localfs, and the command backends use `read_back`; disabled checksums use
`size_only`. An `upload.backend` that names no registered backend reports
`unknown`: validate accepts the name, but the engine refuses it at startup.
A batch whose compressed object exceeds `upload.multipart_threshold_bytes` is
uploaded multipart and therefore read back even under `store_checksum`.

The engine applies the first `streams.yaml` entry for each `source_name`. A
later entry with the same name is listed under `shadowed_streams` (and as a
`WARNING` line in text) instead of being printed as if it were in effect. A key
written with no value or `~` counts as set: a string setting then takes that
literal text.

The resolved upload width is the configured ceiling after active transport
tuning, before the adaptive controller reacts to live throttles.
Without `--print-effective`, validate's existing output and exit codes are
unchanged.

**ETag caveat:** S3 multipart ETags are **not** reliable MD5 checksums. The
authoritative integrity value is VTOP's own **SHA-256/BLAKE3 manifest checksum**,
never the ETag.

---

## 5. What production-grade HA actually needs

The honest, minimal set — **one** durable store, not a zoo.

| Need | Component | Required? | Notes |
|---|---|---|---|
| Durable shared ledger | **ONE** Postgres-compatible DB | **Yes** | PostgreSQL, **or** YugabyteDB/CockroachDB for a self-HA store. Pick one (§12). Backend **[IMPLEMENTED]**. |
| Work distribution + failover (Kafka) | **Kafka consumer groups** | **Required for HA** | Single-node Kafka **reading exists today**; **fleet consumer-group mode is [PROPOSED]**. Kafka is the coordinator — no extra coordination DB for the Kafka path. |
| Durable data plane | **S3 / MinIO** | **Yes (have it)** | Distributed MinIO (erasure-coded) or S3; Object Lock for WORM. |
| Orchestration / heal / scale | **Kubernetes (+ KEDA)** | **Yes for HA** | Restarts, rolling upgrades, lag-based autoscale. An engine chart is **[PROPOSED]** — the existing `helm/vtop` chart deploys the *cluster*, not the engine (§9). |
| Observability | **Prometheus + Grafana (+ traces)** | **Yes** | Metrics endpoint **[IMPLEMENTED]**; dashboards in `observability/`; OTLP trace export **[IMPLEMENTED]** (§14). |
| Secrets | **Vault / external-secrets / k8s Secrets** | Recommended | Creds already injected via env. |
| File/syslog HA ownership | **etcd / Consul** (leases) | **Only if** file/syslog must be HA-distributed | The only thing Kafka groups don't solve. |

### 5.1 Deliberately NOT added
- **Redis** — not the durable store (durability is the point); nothing to cache.
- **Two databases at once** — Postgres *and* Yugabyte/Cockroach are alternatives.
- **etcd** — skip unless distributed file/syslog ingestion is required.

> If Kafka is the primary ingress, enterprise HA is essentially **one new database
> + the `StateStore` abstraction + k8s/Prometheus** — and the database and
> abstraction are already built.

---

## 6. The `StateStore` abstraction **[IMPLEMENTED]**

Shipped in `crates/vtop-state`: the trait, a SQLite backend, a PostgreSQL
backend behind `--features postgres`, and a shared backend-agnostic test
battery.

### 6.1 Backend selection = a config or secret reference
The engine reads `engine.state_store`; a factory dispatches on the resolved
scheme. SQLite paths may be inline. PostgreSQL URLs must come from an env/file
secret reference so credentials never enter serializable config.

| Deployment | `engine.state_store` |
|---|---|
| Dev / single appliance | `sqlite:///data/state/vtop-state.db` |
| Production (Postgres) | `{ env: VTOP_STATE_STORE }` → `postgres://…?sslmode=verify-full` |
| Production (Yugabyte/Cockroach) | `{ file: /run/secrets/vtop-state-store }` → `postgres://…?sslmode=verify-full` |

### 6.2 The trait (one source of truth for the invariant)
- Abstracts: `save_batch_state`, `update_batch_state`, `mark_verified`,
  `mark_source_committed`, `mark_failed`, `get_batch`, `list_incomplete_batches`,
  `list_failed_batches`, `list_batches`.
- Engine holds `Box<dyn StateStore>`.
- The **verify-before-commit guard stays as pure logic in `vtop-core`**, called by
  every backend — never re-implemented per backend.
- **Defense in depth:** the database **also** enforces the invariant via
  constraints (§6.5). Do not rely on application logic alone.

### 6.3 Backend differences
| Concern | SQLite | Postgres / Yugabyte / Cockroach |
|---|---|---|
| Driver | `sqlx` `SqlitePool` | `sqlx` `PgPool` (pure-Rust, no libpq) |
| Placeholders | `?` | `$1, $2, …` |
| Insert | plain `INSERT` | plain `INSERT` |
| Migrations | SQLite initializes locally | `vtopctl migrate` with a separate privileged identity; runtime executes no DDL |
| **Conflict retry** | none | **retry on SQLSTATE `40001`** (distributed serialization) **[IMPLEMENTED]** |
| Build | default | behind Cargo `--features postgres` |

### 6.4 Backend-switching policy (NOT "no migration ever")
The state store is a replay ledger, **but the file/syslog byte cursor lives only in
it** (rebuilt from `SOURCE_COMMITTED` rows by `seed_committed_offsets`). The Kafka
resume position is the ledger's too, but only when the store holds a committed
batch for the partition AND the broker reports a committed offset for the
consumer group on it (#614; ARCHITECTURE §7.1). Otherwise - a fresh store, no
committed batch yet, no group offset, or a broker that cannot be asked at
startup - the partition resumes at `Offset::Stored`: the group's committed
offset, or `auto.offset.reset` when there is none. Therefore:

```text
Backend switching policy:
- Dev/test:                a fresh state store is acceptable.
- Production, Kafka-only:   may be safe AFTER engine DRAIN + offset verification
                           (a fresh store resumes from the group's committed
                           offset, so verify it equals the old ledger's
                           position for every partition before switching).
- Production, file/syslog:  every file and spool that a pattern still matches is
                           read again from byte 0. A drain does not change that:
                           the positions are in the old ledger only.
- Any production switch:    drain, check, switch, check again, and keep the old
                           ledger.
```

**No command moves a ledger.** `vtopctl` has no export or import of cursors, and
none of a whole ledger from SQLite to PostgreSQL. A new ledger is an empty one, and
the switch costs this:

| Source | What the engine does on the new ledger |
|---|---|
| File, line by line | Reads each file that a pattern matches from byte 0 and archives it a second time. |
| File, `whole_file` | The same, a whole file at a time. |
| `syslog_spool` | The same as for files. |
| Kafka | Goes on at the consumer group's committed offset. A partition the group has no offset for starts by `sources.kafka.auto_offset_reset`. |

A batch that is cut as before and sealed in the same hour finds its object and reuses
it; any other is a second copy ([a rebuild an hour
later](operate/disaster-recovery.md#what-the-drill-measured)). So for files and
spools, count on storing once more what is still at the source. The history stays
behind for every source: `audit-coverage` and `scrub` on the new ledger do not know the
batches of the old one.

**To switch** (the steps were not drilled as a whole; a start on an empty ledger was,
under [The ledger is lost](operate/disaster-recovery.md#the-ledger-is-lost-with-no-backup)):

1. Let the engine catch up, and stop it with SIGTERM.
2. Run `vtopctl replay` on the old ledger. It ends with `recovery complete: ...`. With
   `replay_required` or `still_pending` above 0, some ranges are not archived: start the
   engine again, and repeat from step 1. A range whose source is gone stays in the
   count, and the log names it. Two zeros are enough only if the log has no WARN
   `recovery left open batches to another engine name`: those batches are open and not
   counted. They are there after a change of `engine.name`. Wait until the
   `lease_until` in the line has passed, and run it again.
3. Run `vtopctl audit-coverage --check-storage` on the old ledger.
4. Keep the old ledger, its prune digests and a config that names both. With that
   config the audit and the scrub go on covering the old batches.
5. Set `engine.state_store` to the new ledger, and `engine.ledger_digest_dir` to an
   empty directory. For PostgreSQL, run `vtopctl migrate`, and if the engine has a
   database role of its own, give it the [grants](POSTGRES_DEPLOYMENT.md#deployment-sequence).
   Start the engine.

**To go back**, stop the engine and set both keys back. It goes on where the old ledger
ends, so what was archived in between is archived again, as after [restoring a
backup](operate/backup-and-recovery.md#recovery-targets).

**Why no row migration for the *Kafka* path:** a store with no committed
batch for a partition resumes it from the broker-side committed offset, so a
fresh store does not lose Kafka progress (it re-discovers). This is the *only*
path where "no migration" holds. Once the store has committed a batch for the
partition and the group has a committed offset for it, the ledger decides where
it resumes, not the group's offset (#614).

### 6.5 Database schema & constraints (defense in depth) **[IMPLEMENTED — with one gap]**

**What ships today**
(`crates/vtop-state/migrations/postgres/0001_state_store.sql`, applied by
`vtopctl migrate` under a deployment identity): the `batches` table with a
CHECK-constrained state enum, an **invariant trigger** that rejects
`source_committed` without verification (the commit rule at the database
layer), state / source / commit-cursor indexes, and the privilege split — the
engine role gets only schema `USAGE` plus `SELECT, INSERT, UPDATE` on
`batches`, and the live battery proves DDL, `DELETE`, and `TRUNCATE` remain
denied. Progress markers are stored as JSON columns
(`progress_start_json` / `progress_end_json`).

**The gap:** the **UNIQUE source-range dedup indexes below are [PROPOSED]**,
not shipped — they require the marker components as real columns rather than
JSON. Until they exist, duplicate ranges are prevented by the single-instance
lock and ledger logic, **not** by the database; they must land with the
Phase 5 multi-writer work.

The schema below is the **reference/target** shape (state-aware constraints):

```sql
CREATE TABLE batches (
  batch_id            TEXT  PRIMARY KEY,            -- UNIQUE
  tenant              TEXT,
  source_type         TEXT,                          -- kafka | file | syslog_spool
  source_name         TEXT,
  -- Kafka identity
  topic               TEXT,
  partition           INT,
  start_offset        BIGINT,
  end_offset          BIGINT,                         -- last record offset (see §8.1)
  -- File identity
  file_path           TEXT,
  byte_start          BIGINT,
  byte_end            BIGINT,
  file_fingerprint    TEXT,                           -- inode/size/mtime hash
  -- Object identity
  object_key          TEXT,
  manifest_key        TEXT,
  checksum            TEXT,
  checksum_algorithm  TEXT,                           -- sha256 | blake3 | none
  compression         TEXT,                           -- gzip | zstd | none
  version_id          TEXT,                           -- [PROPOSED] Object Lock / versioning
  -- Lifecycle
  state               TEXT NOT NULL,
  retry_count         INT  NOT NULL DEFAULT 0,
  last_error          TEXT,
  created_at          TIMESTAMPTZ NOT NULL,
  updated_at          TIMESTAMPTZ NOT NULL,
  verified_at         TIMESTAMPTZ,
  source_committed_at TIMESTAMPTZ,
  -- File/syslog HA (optional phase)
  lease_owner         TEXT,
  lease_until         TIMESTAMPTZ,

  -- Constrained lifecycle set
  CONSTRAINT state_enum CHECK (state IN (
    'DISCOVERED','BATCHING','SEALED','COMPRESSED','CHECKSUMMED',
    'OBJECT_UPLOADED','MANIFEST_UPLOADED','VERIFIED','SOURCE_COMMITTED',
    'FAILED','REPLAY_REQUIRED','SUPERSEDED')),

  -- THE INVARIANT (two equivalent guards, keep both):
  CONSTRAINT commit_needs_verify_state CHECK (
    state <> 'SOURCE_COMMITTED' OR verified_at IS NOT NULL),
  CONSTRAINT commit_needs_verify_ts CHECK (
    source_committed_at IS NULL OR verified_at IS NOT NULL),

  -- Object identity must exist by the time we claim VERIFIED:
  CONSTRAINT verified_needs_object CHECK (
    state NOT IN ('VERIFIED','SOURCE_COMMITTED')
    OR (object_key IS NOT NULL AND manifest_key IS NOT NULL))
);

-- Idempotency / dedup (one batch per source range):
CREATE UNIQUE INDEX uq_kafka_range
  ON batches (source_name, topic, partition, start_offset, end_offset)
  WHERE source_type = 'kafka';
CREATE UNIQUE INDEX uq_file_range
  ON batches (source_name, file_path, byte_start, byte_end, file_fingerprint)
  WHERE source_type = 'file';

-- Recovery / ops:
CREATE INDEX ix_state        ON batches (state);
CREATE INDEX ix_source_time  ON batches (source_type, source_name, updated_at);
CREATE INDEX ix_incomplete   ON batches (state)
  WHERE state NOT IN ('SOURCE_COMMITTED','SUPERSEDED');   -- hot incomplete set (= the recovery work-list)
```

**Multi-writer recovery [PROPOSED]:** claim incomplete rows with
`SELECT … FOR UPDATE SKIP LOCKED`, or via `lease_owner`/`lease_until`, so two
instances never recover the same batch. Required before fleet mode.

### 6.6 Ledger retention / pruning **[IMPLEMENTED — incremental delete, #128]**
```text
- keep ACTIVE, FAILED, REPLAY_REQUIRED, and recent SOURCE_COMMITTED rows hot;
- delete old SUPERSEDED rows (#567: handed-back ranges the source has since
  committed past) on age alone - none is ever a restart cursor;
- keep the SOURCE_COMMITTED rows of a file or spool that overlap a FAILED or
  REPLAY_REQUIRED row of the same path and inode, until that row is closed: they
  show whether the failed range is archived;
- delete old SOURCE_COMMITTED rows incrementally, always retaining the
  per-path NEWEST committed row (by `(created_at, batch_id)`, which an engine
  never lets go backwards when the host's clock does, #714) so recovery cursor seeding
  is unchanged - the newest, not the highest end_byte, which after a
  rotation or copytruncate is the old content's row (#564);
- for Kafka, retain per (topic, partition, consumer group, topic id) the
  committed row with the HIGHEST end offset - what the restart resumes from
  - and for rows recorded with no topic id the newest, never ranked against a
  row of a known id; a topic deleted and recreated numbers its offsets from
  zero again, so each incarnation keeps its own;
- retain enough for audit, replay, and compliance (age window is
  configurable; archival to cold tables / object storage remains a
  possible future extension).
```
Configured with `engine.ledger_retention_days` (disabled by default) plus
`engine.ledger_prune_batch`; the engine prunes only on idle cycles, at most
once a minute, one bounded batch per pass. Engine-side pruning is SQLite
only: the PostgreSQL runtime identity is deliberately denied DELETE, so the
engine refuses the setting there and pruning runs as a scheduled `vtopctl
prune-ledger --older-than-days N` under a maintenance identity (see
[`POSTGRES_DEPLOYMENT.md`](POSTGRES_DEPLOYMENT.md)).
Rows in any other state (in flight, VERIFIED, FAILED, REPLAY_REQUIRED) are
never touched.

**Pruning keeps an anchor (#560).** Every prune pass, the engine's and
`vtopctl prune-ledger`'s alike, lists its CANDIDATE rows, writes them to a
versioned digest, fsyncs it into place, and only then deletes them - each
re-checked against the prune predicate at deletion, so a candidate that has
since gained a reason to stay (it became the newest row for its path) stays
in the ledger, digested but undeleted, and the audit counts it once. A crash
between the two leaves rows that are digested and still in the ledger, which
the audit counts once. The digest carries a SHA-256 trailer that catches a
truncated or edited file. It is not a signature: anyone who can rewrite the
file can rewrite the hash, so keep the directory where the engine's identity
can write and others cannot, and back it up with the ledger. The directory is
`--digest-dir` or `engine.ledger_digest_dir` when given; otherwise
`<database file>.ledger-digests/` beside a SQLite database file, on the
database's own volume, so the digests last as long as the ledger does and two
databases side by side keep apart. Only failing both (PostgreSQL)
is it `<engine.work_dir>/ledger-digests/`, and `work_dir` is scratch: give a
PostgreSQL deployment a durable directory.

**Coverage audit (#560).** `vtopctl audit-coverage --config ...` reads the
ledger and the digests and checks, per source unit (a Kafka topic-partition
under one consumer group, a file or spool file at one inode), that committed
ranges tile:
- a stretch a FAILED, REPLAY_REQUIRED or SUPERSEDED row names, below a later
  commit, is a range that failed and was never re-archived (the #552 shape);
  a SUPERSEDED row above the last commit is such a hole too, never pending
  (#567: nothing reads it again);
- a stretch nothing names is lost data for a file or spool (bytes are
  contiguous, e.g. the #558 rotation shape), and is reported but not failed
  for Kafka (compaction and transaction markers occupy offsets with no
  records);
- a Kafka topic that was deleted and recreated is judged once per topic id; a new
  topic whose ranges begin exactly where the old one's end, above offset 0, was
  not read from its beginning, which is a finding; a failed range of the old topic
  is a hole also above that topic's last commit (nothing can read it again);
- ranges above the last committed point, and VERIFIED ranges held back from
  committing, are pending, not holes;
- overlapping commits are counted as duplicates (expected under
  at-least-once).

`--check-storage` also HEADs every committed object and manifest: both must be
present, and an object must be of the size the ledger recorded (a manifest has
no recorded size). A committed row that names no object or manifest, and an
object whose size the store does not report, are findings. So are batches
pruned while the check ran whose digest is not in the directory the audit
reads: nothing was asked about them. If the ledger stops answering before the
check is through, the audit prints what it found with how many batches it
checked and exits non-zero; it writes the metrics file if it had found
something, and leaves it alone if not. Content is
`vtopctl scrub`'s job (§7.5), or `verify-manifest`'s for one manifest. `--metrics-file`
writes the result as a Prometheus text file, with counts by source type and
never by path, for a node exporter's textfile collector. The command exits
non-zero on lost data, so it can gate a cron job. Below a unit's first
committed range it judges only what a failed row there names; history nothing
recorded (a tail started mid-file, a consumer group that began at a later
offset, history pruned before digests existed) cannot be judged. Neither can a
file or spool known only from rows without an inode: they are reported as not
judged. A window that spans a rotation is credited only over what its markers
prove: the new file over the window's last read. How far it read the old file,
and where its reading of the new one began, are not recorded, so the old
file's tail from the window's start and the new file's start below its last
read are reported as unproven - a window that read them looks the same as a
release before #564 that skipped them - and are not counted as lost. A file
or spool whose content restarted at the same path and inode (a copytruncate,
or a reused inode) is told apart by what each read observed: a read that saw
the file smaller than what was already read there, or whose fingerprint of
the file's first bytes differs from one an earlier read took over the same
length (#578), starts a new generation, judged on its own, with its start
below its first read unproven. The fingerprint is what catches a replacement
that reuses the inode and was already as large as the old read position when
first read - path, inode and size agree - so the old file's commits no longer
cover its unread start. A failed range of an earlier generation is a hole, never
pending: nothing can read it again.

The first page does not tell two files that begin alike. So a file or spool that a
range failed from, and whose rows can be of two files, is looked at more closely
(from v0.13.0): it was read from byte 0 more than once, its rows give two times at
which the file was made, or two rows that end at one byte have different digests.
For these the audit compares all that the rows record: the page below the end, the
digest of all bytes below it, the digest of the whole blocks, the object's checksum
and the birth time. Rows that contradict each other are of two generations. A failed
range is archived if rows that are shown to be of the same bytes cover it, or rows of
a file made at the same time, unless committed bytes of it were read again: the file
was written over then. A failed range that only other rows cover is
**undecided**: it is listed, and fails the audit unless `--allow-undecided` is given
([runbook](operate/runbooks.md#a-range-the-coverage-audit-lists-as-undecided)). So is
a range whose row the engine closed without proof, and a range that no row is of, if the
file was read on above it and only rows of what it held before cover it.

Two limits remain. A new file that has every byte of the old one up to the committed
point is read on from there. If the rows do not say when the files were made (a row of
an earlier release, NFS), and none of them ends where the failed one does, nothing shows
that there were two. And a spool has no digest: there only the first page, the
object's checksum and the birth time tell. Rows written before #578 carry no fingerprint (and,
for spools, no size): they are judged as before - files by size, spools per
inode only - and a fingerprint is compared only with one of the same length,
so they never split a unit. See the ledger format note in
[`ARCHITECTURE.md`](ARCHITECTURE.md) §7.2.

The audit reads ranges from the ledger, never from manifests, and the ledger
has always recorded a batch's first read's start. A reconciliation built from
manifests alone must know their version (#622): from `0.3` a manifest's
`source_progress` runs from the batch's first read's start to its last read's
end, and the `batch_id` carries the same range - when both reads name the same
unit (topic, partition and group; path, spool and inode). A batch whose reads
name two units (one that spans a rotation; the engine seals at the
discontinuity, so this is not expected) keeps the last read's range in its
manifest and id, and its start is only in the ledger's `progress_start`; treat
it as a `0.2` manifest below, and the audit reports the stretch as unproven,
as it does any rotation-spanning window. A manifest of `0.2` or earlier
(and its batch id) carries the LAST read's start, so for a batch built from
several reads it claims less than the object holds and shows a false hole
below it. For those, take the start from the ledger row with the manifest's
`batch_id` (its `progress_start`), or from the prune digest that replaced the
row; the end is right in both. See
[`VTOP_PROTOCOL_DRAFT.md`](VTOP_PROTOCOL_DRAFT.md) §11.2.

**Each pass is audited (#694).** `prune-ledger` writes an `attempt` record
to the state store's `audit_events` table (and the log and `VTOP_AUDIT_LOG`)
before it deletes anything, and is refused when it cannot; its outcome
record names the rows deleted and the digest. Pruning never deletes an audit
row. On PostgreSQL the maintenance identity needs `SELECT, INSERT` on
`audit_events` and `USAGE` on its sequence. See
[operate/auditing.md](operate/auditing.md).

---

## 7. Object storage, idempotency & Object Lock / WORM

This section supersedes any earlier "rewrites the same object" wording.

### 7.1 Current reality
Since #626 the object key is **content-addressed within its range**:
`vtop-[<engine>-]<source>-<range>[-i<inode>]-<digest>` (the engine and inode for
file and spool ranges), under the partition prefix. A replay that
produces the same bytes finds the object an earlier attempt stored, reuses it
only after a strong verification against the batch's digest, and never writes
over an object that does not verify (it falls back to the per-attempt key, the
old scheme, and logs why). The `batch_id` stays per attempt and names the
ledger row and the manifest. A replay still writes a second object when its
batch boundaries, its seal-time partition hour, or its bytes differ, or when no
digest or no reliable absent-key answer is available
([ARCHITECTURE.md](ARCHITECTURE.md) §13 item 3). The **state ledger +
manifests** remain the dedup authority for those.

Protocol §15.1 requires the naming scheme to be **deterministic so that replay
produces the same object key**, and protocol §14 says re-uploads of identical
content SHOULD be idempotent. The reference implementation follows the §15.1
partition layout (`tenant=…/source=…/format=…/year=…/…/{batch_id}…`) but the
random `batch_id` component breaks the determinism MUST — this is the
conformance gap that roadmap Phase 4 closes. #626 closes it for objects and
narrows it for manifests, which stay per attempt.

### 7.2 Object Lock / WORM safe-retry rules
With S3 Object Lock, protected object versions **cannot be overwritten or deleted**.
Retry behavior must therefore be explicit:

```text
Object Lock DISABLED:
  • deterministic keys MAY be overwritten safely on retry. [PROPOSED key scheme]

Object Lock ENABLED:
  • a retry MUST NOT depend on overwriting a protected object. It MUST do one of:
     1. detect an existing VERIFIED object+manifest and treat it as success
        (no re-upload);                                          [PROPOSED]
     2. write a NEW object version and record version_id in the
        manifest + state store;                                  [PROPOSED]
     3. use CONTENT-ADDRESSED keys so duplicates are inherently harmless. [PROPOSED]
```

**Status (#626, #684).** Rules 1 and 3 are implemented. Since #626 an
object's key is derived from its source, range and content digest: a retry of
the same bytes finds the object an earlier attempt stored, reuses it after a
strong verification and writes nothing; anything else at the key is never
written over, and the batch falls back to its per-attempt key. Manifests stay
per attempt, so a retry never needs to overwrite one. Rule 2's version id is
recorded for manifests (the hardened profile); objects' versions are read for
the retention check but not persisted.

With `upload.object_lock` (#684, `s3_native`), the engine itself writes
every object and manifest under the configured retention and fails a batch
whose stored versions do not carry it. A reused object is checked with the
weaker bound (still under the configured mode). Since #709 a replay looks at
that bound before it reuses the object: if the lock has ended, the object was
stored unlocked, is in the other mode, or lacks the configured legal hold, the
batch is written as a fresh object under its per-attempt key, under the
configured lock, verified on the version written, and committed; the old
object is never written over, deleted or re-locked (rule 1 falls back to rule
3, at the cost of one extra object). A retention the store cannot report fails
the batch and writes nothing, so an outage never multiplies objects. Before
#709 such a range failed on every replay until an operator acted. Objects from failed
attempts are locked as well and cannot be removed before their retention ends
(under `compliance`, by anyone). See
[OBJECT_LOCK_DEPLOYMENT.md](OBJECT_LOCK_DEPLOYMENT.md).

### 7.3 Recommendation
Adopt **(1) deterministic keys + "existing verified object = success"** (optionally
with **(2)** version_id recording). Only after this change is replay **idempotent at
the archive layer** and the delivery guarantee may be described that way.

### 7.4 ETag caveat (repeat)
Never treat an S3 ETag as the integrity checksum (multipart ETags aren't MD5). The
manifest SHA-256/BLAKE3 is the source of truth.

### 7.5 Re-verifying committed objects: `vtopctl scrub` **[IMPLEMENTED, #628]**
Verification gates the commit; after the commit nothing used to read the object
again. An object overwritten with same-size bytes, deleted by a lifecycle rule
or a bucket-policy mistake, or corrupted by the store, and a manifest rewritten
in place, went unnoticed until someone fetched the data, by when the source has
usually aged out and the batch cannot be archived again.
`audit-coverage --check-storage` HEADs each object, which sees presence and
size only; recovery's storage re-check reads content, but only for VERIFIED
rows not yet committed, at startup.

`vtopctl scrub --config ...` walks the committed rows of the ledger and of the
prune digests (§6.6; `--digest-dir` as for `audit-coverage`). For each batch it
runs recovery's own check (the same function): download the manifest at its
pinned `manifest_version_id` (the current key only on a row that pinned none;
a deleted pinned version fails closed, never falls back), verify its self-hash
and, when `manifest_mac_key_env` is set, its MAC, bind it to the ledger row
(batch id, URIs, the manifest digest and the object's size and digest the
ledger recorded), then have the backend verify the object's stored content
against the manifest's digest. Then, on a row that pinned a version, it reads
the manifest's current key and requires it to hold the same bytes as the pinned
version, because a reader fetching the archive by key reads that. This is a byte
comparison, not a version-id check: an identical re-upload under a new version
id passes, and any other content at the current key does not. Each batch gets
one result:

| Result | Meaning | Finding |
|---|---|---|
| `ok` | content matches the authenticated manifest, which matches the ledger | no |
| `limited` | size-only: present at its size, but no digest compared (`checksum.algorithm: none`, or a backend that cannot hash); the same result recovery's re-check calls size-only and counts in `vtop_verification_backend_limited_total` (#629) | no |
| `missing` | the object, the pinned manifest version or the manifest's current key is gone | yes |
| `mismatched` | something is stored, and it is not what was committed (object content or size, the manifest's current key, the ledger's record of the object) | yes |
| `unauthenticated` | the manifest does not parse, fails its self-hash or MAC, or does not bind to the ledger row | yes |
| `unreadable` | the store answered with an error other than absence (timeout, throttle, permission), or the batch was pruned during the run and is in no digest the scrub reads (its detail begins `not checked`); nothing was proven | yes |
| `unsupported_version` | the row's pinned manifest version, carrying the self-hash the ledger recorded, is from a newer release than this binary reads (#671): not checked, so a finding; upgrade the scrub's binary and run it again. The same claim at a key no version pins is `unauthenticated`: a tamperer can write any version | yes |

It exits non-zero on any finding; `--json` prints the report (each finding with
its batch id, URIs, version and whether its row came from the ledger or a
digest), and `--metrics-file` writes the counts as a Prometheus text file
([observability README](../observability/README.md#archive-scrub) has the
metrics and an example alert rule set). It repairs nothing: a finding can only
alert, and the remedy is a restore from a replica or backup, or recording the
loss. An S3 backend reports absence as `http 404`; a command backend's words
for it may not be recognised, which turns `missing` into `unreadable` (still a
finding).

**Bounds.** Each batch costs a manifest GET, the object read the backend's
`verify_object` does (native S3 over SHA-256 uses the service-computed checksum
when the store kept one, and otherwise reads the body back), and, on a row that
pinned a manifest version, a second manifest GET for the current key (a row
without a pinned version reads the current key once, as its only manifest
GET). To run it beside a live engine against a large archive without
saturating the store:
- `--concurrency N` (default 4) batches at once;
- `--max-objects-per-sec R` (fractions allowed, down to one a day) and
  `--max-bytes-per-sec B` (by each object's recorded size) space the starts,
  whichever is slower;
- `--cursor-file F` with `--limit N`: each run resumes after the batch the file
  names and checks the next N in batch-id order (which is archive order: a
  batch id starts with its UTC timestamp). Results are taken in that order, and
  the cursor moves past each batch as its result is taken. With
  `--concurrency` above 1, a batch that finishes ahead of an earlier one is
  recorded only once the earlier one is, so a run killed part-way never skips a
  batch but may check again up to concurrency - 1 batches it had already
  finished. The run that reaches the end completes the pass; the next run
  starts again from the first batch.

  A finding holds the saved cursor until it is published. Saving stops
  before the first finding, and the run's final position is saved only
  after the metrics file is written or, without `--metrics-file`, after the
  report is printed. A run killed in between, or one whose metrics file
  cannot be written (that run is undone to where it started), leaves the
  cursor before the damage, so the next run finds it again rather than
  resuming past damage nobody was told about. Once published, the cursor moves on;
  the next pass checks the batch again. That is why the example alert reads
  `vtop_scrub_last_finding_timestamp_seconds` and fires for a pass window
  after it, rather than reading the latest run alone.

  A run holds locks beside the cursor and the metrics file
  (`<path>.lock`) from before it reads either until it has published, so an
  overlapping run (a cron run that outlasts its hour) is refused, not
  interleaved: two runs sharing a metrics file, cursor or not, would each
  replace it from what they read before the other wrote. A missing metrics
  directory is refused at that lock, before any reads;
- or `--sample N [--seed S]`: N batches chosen at random; the seed is printed,
  and the same seed picks the same batches.

Scrub reads are ingress to the scrub's host. The operator ceilings of #481
bound uploads: `upload.max_egress_bytes_per_second` shapes the bodies of
`s3_native` object, manifest and part PUTs, and `upload.max_concurrency_ceiling`
caps the upload concurrency knobs. The scrub uploads nothing, so neither
applies to it, and its own `--max-bytes-per-sec` and `--concurrency` are what
bound its reads. A config that sets the egress ceiling is still accepted with
an `s3_native` backend, as for the engine.

**Schedule.** There is no periodic mode inside the engine: its loop is single
threaded, housekeeping such as the ledger prune runs on idle cycles, and one
slice of full-object reads would stall archiving for as long as it takes.
Listing the committed batches also reads the whole ledger, which a separate
process can afford once per run; it keeps their ids and reads their rows 500 at
a time (what a prune or a ledger failure during the run does is in
[Scrub and audit](operate/scrub-and-audit.md#scrub)). Run the command on a schedule instead, under
an identity that can read the state store and the bucket (and nothing more):
size `--limit` so that hourly runs cover the archive within the pass window,
e.g. 1,000,000 committed batches once a week is about 6,000 per hourly run.
Start the schedule after the engine's first start, which creates a SQLite
ledger: a scrub that finds no file at the path exits 1.

crontab ends a command at the newline (a trailing `\` does not continue it), so
keep the options in a script and schedule the script on one line:

```bash
#!/bin/sh
# /usr/local/bin/vtop-scrub: a slice of the archive per run; a full pass about once a week.
exec vtopctl scrub --config /etc/vtop/config.yaml \
  --digest-dir /var/lib/vtop/ledger-digests \
  --cursor-file /var/lib/vtop/scrub.cursor --limit 6000 \
  --concurrency 4 --max-bytes-per-sec 20000000 \
  --metrics-file /var/lib/node_exporter/textfile/vtop_scrub.prom --json \
  > /var/log/vtop/scrub.json
```

```text
0 * * * * /usr/local/bin/vtop-scrub
```

As a Kubernetes CronJob, give the cursor and the metrics file a persistent
volume (the counters carry forward from the file each run replaces), set
`concurrencyPolicy: Forbid`, and mount the config, the bucket credentials and
the prune-digest directory, passing it as `--digest-dir`: without the digests a
scrub checks only the rows still in the ledger and passes over the pruned ones.
It warns (a WARN log line, and `warnings` in the JSON) when
`engine.ledger_retention_days` is set and the directory holds no digests, but
a deployment that prunes only with `vtopctl prune-ledger` sets no retention,
so there it cannot tell. Run `vtopctl` directly (`command: [vtopctl]`), not through
the image's entrypoint: `docker/entrypoint.sh` prepends `--config` from
`VTOP_CONFIG` itself, so a second `--config` in the arguments is refused, and it
exits unless `/data/work` and `/data/state` are writable, which a read-only
scrub has no use for. With PostgreSQL the job connects like any other client;
with SQLite the database file lives on the engine's volume, so run the scrub
where that volume is mounted (a sidecar running the same schedule, or
`kubectl exec`). The node exporter's textfile collector is node-local; from a
CronJob, push the file to a Pushgateway instead
(`curl --data-binary @vtop_scrub.prom http://pushgateway:9091/metrics/job/vtop_scrub`),
or alert on the Job's own failure (`kube_job_status_failed`), which a finding
causes.

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: vtop-scrub
spec:
  schedule: "0 * * * *"
  concurrencyPolicy: Forbid
  jobTemplate:
    spec:
      backoffLimit: 0
      template:
        spec:
          restartPolicy: Never
          containers:
            - name: scrub
              image: <the engine image>
              # vtopctl itself, not the entrypoint (which adds its own --config
              # and requires writable /data/work and /data/state).
              command: [vtopctl]
              args: [scrub, --config, /etc/vtop/config.yaml,
                     --digest-dir, /var/lib/vtop/ledger-digests,
                     --cursor-file, /var/lib/vtop-scrub/scrub.cursor, --limit, "6000",
                     --concurrency, "4", --max-bytes-per-sec, "20000000",
                     --metrics-file, /var/lib/vtop-scrub/vtop_scrub.prom, --json]
              envFrom:
                - secretRef: {name: vtop-object-store}   # read access to the bucket
              volumeMounts:
                - {name: config, mountPath: /etc/vtop, readOnly: true}
                - {name: ledger-digests, mountPath: /var/lib/vtop/ledger-digests, readOnly: true}
                - {name: scrub-state, mountPath: /var/lib/vtop-scrub}
          volumes:
            - name: config
              configMap: {name: vtop-engine}
            - name: ledger-digests   # where prune-ledger writes them (§6.6)
              persistentVolumeClaim: {claimName: vtop-ledger-digests, readOnly: true}
            - name: scrub-state
              persistentVolumeClaim: {claimName: vtop-scrub}
```

---

### 7.6 Incomplete multipart uploads: a lifecycle rule **[RECOMMENDED, #668]**

An incomplete multipart upload is invisible to `GET` and `LIST`, but its parts
are **stored, and billed, until the upload is completed or aborted**. Since
#668 the engine keeps a failed upload's session and parts so that the replay
of the same bytes resumes it, rather than sending the object again. A session
no replay resumes (the source grew, or the range was never read again) is
aborted by the engine's sweep once it is older than
`upload.multipart_abandon_after_secs` (24 h by default), at startup and every
quarter of that window while the engine runs.

The sweep only knows the uploads listed in its own work directory. An engine
that never comes back, or whose work directory is lost, leaves its incomplete
uploads behind. Add a bucket lifecycle rule as the backstop, with a window
**longer** than the engine's abandon window, so it never aborts an upload a
replay could still resume:

```json
{
  "Rules": [
    {
      "ID": "vtop-abort-incomplete-multipart",
      "Status": "Enabled",
      "Filter": { "Prefix": "" },
      "AbortIncompleteMultipartUpload": { "DaysAfterInitiation": 2 }
    }
  ]
}
```

```bash
aws s3api put-bucket-lifecycle-configuration --bucket <bucket> \
  --lifecycle-configuration file://abort-incomplete.json
```

`DaysAfterInitiation` counts from when the upload was created, not from its
last part, so a long upload on a slow link can be older than a part written a
minute ago: keep the rule's window well above the abandon window plus the
longest a batch's upload and replays can take. If the rule aborts an upload a
replay later resumes, the store answers `NoSuchUpload` and the engine starts
one new upload for that object (`vtop_multipart_sessions_total{outcome="restarted"}`):
the cost is the parts sent again, never data.

---

## 8. Kafka HA: choreography, rebalance, autoscaling **[PROPOSED multi-instance]**

### 8.1 Commit choreography (exact order)
```text
1. Poll records.
2. Build batch with topic/partition/start_offset/end_offset.
3. Persist DISCOVERED/BATCHING in the state store.
4. Upload object.
5. Upload manifest.
6. Verify object + manifest (see §4).
7. Mark VERIFIED in the state store.
8. Commit Kafka offset MANUALLY (enable.auto.commit = false).
9. Mark SOURCE_COMMITTED.
```

**Offset semantics (avoid off-by-one):** Kafka commits the **next offset to
consume**, i.e. `last_verified_record_offset + 1`, **not** the last processed
offset itself. The current code already does this (`commit_at = end_offset + 1`).
Define `end_offset` as the **last record's offset**; the committed offset is
`end_offset + 1`.

**Crash edge case (must be documented as safe):**
```text
If the engine marks VERIFIED but crashes before the Kafka offset commit, the
batch is replayed after rebalance. Since #626 a replay of the same range with
the same bytes finds the existing verified object and reuses it (§7.3); a
replay whose batch boundaries differ still writes a second object (no loss).
```

### 8.2 Single-node vs fleet consumer mode (design decision)
- The current code uses per-read **`assign()`** (fixed the single-node stall:
  re-`subscribe()` per read caused rebalance + reseek-to-earliest).
- **For a fleet, use long-lived `subscribe()` + manual commit-after-verify** so
  Kafka distributes partitions across replicas. Expose as a config toggle
  (`VTOP_KAFKA_GROUP_MODE = assign | subscribe`). Subscribe-once also avoids the
  original stall because committed offsets exist after the first verified batch.

### 8.3 Rebalance requirements (fleet-mode correctness)
```text
- disable auto-commit; manual commit only after VERIFIED;
- handle partition REVOCATION cleanly:
    * stop accepting new batches for revoked partitions,
    * complete or safely abandon in-flight batches (abandon = no commit → replay);
- tune max.poll.interval.ms, session.timeout.ms, heartbeat.interval.ms so long
  uploads don't trigger spurious rebalances;
- prefer cooperative (incremental) rebalancing if the client supports it.
```

### 8.4 Autoscaling caveat (KEDA)
```text
Useful engine replicas for a topic are bounded by its ACTIVE PARTITION COUNT.
More replicas than partitions does NOT add throughput. KEDA should scale on
consumer lag, but min/max replicas must align with partition count AND downstream
upload/store capacity.
```

---

## 9. Deployment topologies

### Tier 0 — Single node, Docker Compose (dev / demo / small)
One engine, **SQLite**, single MinIO, single Kafka (KRaft). The current lab.
**Fully testable on one machine.** No HA.

### Tier 1 — Single engine + external Postgres (small prod, durable store)
One engine, **Postgres** ledger (backable, survives engine host restart), S3/MinIO.
One engine (no horizontal scale) but a proper durable store. **Testable on one
machine** (add a `postgres` Compose service). **Available today** — the
Postgres backend is implemented (§6) but feature-gated: run the container image
(v0.11.0 or later), or build `vtopctl` with `--features postgres`. The release
binaries, and images before v0.11.0, do **not** enable the feature and reject
`postgres://` state stores at runtime. See
[`POSTGRES_DEPLOYMENT.md`](POSTGRES_DEPLOYMENT.md).

### Tier 2 — HA fleet, Kafka-primary (recommended enterprise baseline) **[PROPOSED]**
```
         ┌── engine-1 ─┐
 Kafka ──┼── engine-2 ─┼──► S3 / MinIO (WORM)
 (group) └── engine-3 ─┘
              │
              ▼
   Postgres / Yugabyte / Cockroach (one logical store, HA)

   metrics ─► Prometheus ─► Grafana ; traces ─► OTel ; autoscale ◄─ KEDA (lag)
```
N replicas on Kubernetes; Kafka consumer-group mode (§8.2); one Postgres-compatible
store; distributed MinIO/S3 + Object Lock; KEDA autoscale on lag (§8.4). File/syslog
**not HA** here (disabled or pinned to one replica). Needs real multi-node infra;
rehearsable on single-node k8s, true HA needs ≥3 nodes.

> **Chart caveat:** the repository's `helm/vtop` chart deploys the co-located
> VTOP *cluster* (`vtop-node` metadata + data planes), **not** the engine
> pipeline. An engine chart (Deployment/probes/KEDA) is Phase 7.

### Tier 3 — Full HA incl. file/syslog (only if required) **[PROPOSED]**
Tier 2 **+ etcd/Consul leases** so each file/spool is owned by one replica, with
takeover resuming from the durable state-store cursor.
```text
Replayability differs by source — design accordingly:
  Kafka  is replayable (broker retention).
  Files  are replayable only while retained AND fingerprinted.
  Syslog is replayable only after it is durably SPOOLED.
  UDP syslog is NOT lossless by design.
  => For syslog HA, ingest from a durable spool, never from volatile UDP buffers.
```

### 9.1 Topology selection guide
| If your reality is… | Use |
|---|---|
| Laptop / demo | Tier 0 (Compose, SQLite) |
| Small prod, one engine, want backups | Tier 1 (Postgres) — available today with the container image (v0.11.0 or later) or a `--features postgres` source build |
| Enterprise, Kafka is primary | **Tier 2** (k8s fleet) — pending fleet mode |
| Enterprise + distributed file/syslog | Tier 3 (+ etcd) — pending |

---

## 10. Docker Compose vs. real hardware

| Capability | Compose (1 machine) | Needs multi-node |
|---|---|---|
| Full pipeline correctness (all sources → verified → committed) | ✅ | |
| SQLite ↔ Postgres backend switch (config-string) | ✅ | |
| Postgres backend + retry-on-`40001` | ✅ (single Postgres) | |
| Yugabyte/Cockroach **wire** compatibility | ✅ (single container) | |
| Distributed-store **HA** (survive DB node loss) | ⚠️ partial | ✅ (≥3 DB nodes) |
| Multi-engine Kafka consumer-group distribution | ❌ **not yet** — single instance per state store, enforced at startup (#66/#93) | ✅ (after fleet mode, on k8s) |
| Engine failover / rebalance under node loss | ⚠️ (kill a container) | ✅ (k8s, ≥3 nodes) |
| KEDA lag autoscaling | | ✅ (k8s) |
| etcd file-lease ownership + takeover | ⚠️ (rehearsal) | ✅ (k8s, ≥3 nodes) |
| Object Lock / WORM | ✅ (MinIO) | ✅ (S3 in prod) |

**Correctness and backend portability are fully Compose-testable on one machine;
only true HA behavior needs multi-node Kubernetes.**

---

## 11. Hardware sizing (starting points — validate with `benchmarks/`)

| Tier | Engine | State store | Object store | Kafka |
|---|---|---|---|---|
| 0 | 2 vCPU / 2–4 GB | SQLite (in engine) | MinIO 1 node | 1 broker (KRaft) |
| 1 | 2–4 vCPU / 4 GB | Postgres 2 vCPU / 4 GB / SSD | MinIO 1–4 nodes | 1–3 brokers |
| 2 | 3+ replicas × (2–4 vCPU / 2–4 GB) | Postgres HA (3) **or** Yugabyte/CRDB (3 × 4 vCPU / 8–16 GB / NVMe) | MinIO ≥4 erasure-coded, or S3 | ≥3 brokers, RF=3 |
| 3 | as Tier 2 | as Tier 2 | as Tier 2 | + etcd (3 small nodes) |

**Notes.** Engine is **CPU/mem-light** (~8 MiB idle); scale by **replica count vs
Kafka partitions**, not big boxes. Memory spikes only in **whole-file mode** on
large files. State-store sizing is dominated by **write IOPS + fsync latency**; use
fast SSD/NVMe. Distributed SQL needs **3 nodes minimum** + NVMe.

**The disk of the source files, with `delete_after_commit`.** From v0.13.0 on each file
is read twice: once to archive it, and once more before it is deleted, to compare it with
what was archived. The second read comes after `delete_quiet_seconds`. With the default of
an hour the file has as a rule left the page cache, so plan for twice the read volume from
the disk, and for one SHA-256 of it. The read also takes page cache from other programs.
No more than eight files are read at once, for about a second in each pass. On an overlay
(the root of a container) and on tmpfs each file is read to its end in one go, and no source
is read meanwhile: keep large source files on a volume of their own, on a disk. A file whose
mtime or ctime moved after it was archived (a `chown -R`, a restore, a program that stamps its
files) is compared too, but never deleted. So it is read in full again after each start, and
with `process-once` and no quiet period in each run, for as long as it stays. If
`vtop_file_delete_waiting_bytes` keeps rising, files arrive faster than they are compared,
and the disk fills up: use a faster disk or more CPU, or divide the files among more engines.

**A metadata node** of the cluster plane settles at about 35 MiB of resident
memory when all it does is renew leases. It grows until its table of recent
request ids holds 65,536 entries, then stops: measured on a release build, three
nodes and four ranges, from command 71,224 to 171,756
([run](https://github.com/allamiro/vtop-engine/actions/runs/50972192495/job/157360045550)). It
peaked at 42 MiB on the way. Memory moves in steps of up to 4 MiB, up or down,
when a node takes a snapshot, every 5,000 commands. Allow for more ranges, and
for the transition record each new leader epoch leaves behind, about 510 bytes.
From feature level 11 only the newest 1,024 epochs of a range and the epochs a
promotion was established under keep one each; below it every epoch does, for
good. [Scenario 36](LIVE_CHAOS_VALIDATION.md) repeats the measurement.

These are starting points, not measurements. [Sizing from measurements](operate/sizing.md)
states measured figures only from the runs committed under `benchmarks/scale/results/`,
each with the range it was tested over; until a run is committed it lists what is not
measured yet and gives no figure.

---

## 12. Database choice matrix

No option is universally best — compare against your priorities.

| Option | Strength | Weakness | Best fit |
|---|---|---|---|
| **PostgreSQL + Patroni** | Familiar, mature tooling, **lowest write latency**, excellent PITR/backup | HA requires failover management (Patroni/etcd) | Teams with Postgres experience |
| **YugabyteDB** | PostgreSQL-compatible **distributed SQL**, self-healing HA | More operational complexity; higher write latency; plan for `40001` retries | Self-healing DB HA preferred over latency |
| **CockroachDB** | Strong distributed-SQL story, self-healing HA, k8s-native | Some SQL-compatibility differences; latency trade-offs; plan for `40001` | Cloud-native distributed-DB teams |

**Default recommendation:** start with **PostgreSQL + Patroni** unless the team has a
clear requirement for distributed SQL **and** the operational skill to run it.
Because all three speak the Postgres wire protocol, the `StateStore` Postgres backend
works against any of them — the choice is a connection-string + ops decision, made
once, and **requires validation** under your write rate. The retry-on-`40001`
path needed by the distributed options is already implemented (§6.3).

---

## 13. Configuration & environment reference

### 13.1 Current config (`config.yaml`) — implemented
| Key | Meaning |
|---|---|
| `engine.name` / `engine.tenant` | identity; default tenant |
| `engine.state_store` | backend selector: inline `sqlite://…`, or `{ env: … }` / `{ file: … }` secret reference for PostgreSQL |
| `engine.work_dir` / `log_level` | scratch dir; verbosity |
| `engine.ledger_retention_days` / `ledger_prune_batch` | committed-row retention (§6.6; SQLite engine-side only) |
| `engine.state_store_timeout_seconds` | wall-clock bound on every state-store request (default 30 s; whole-ledger scans get 10x) — a blackholed Postgres fails the request instead of hanging the engine (#556). `vtopctl status`, `audit-coverage` and `scrub` read every row and may take longer than 10x while rows keep arriving: they fail when none has arrived for one such scan deadline, noticed after at most two (10 minutes at the default, 20 s at the smallest setting). Before the first row they wait for up to six while the store answers other requests, as does each read of a long ledger at the start of the engine. The list of batch ids for `audit-coverage --check-storage` is the exception: it must finish within 10x |
| `upload.request_timeout_seconds` | wall-clock bound on one attempt of one object-store request on the native S3 backend (default 300 s; the SDK's retries apply) (#556); a request that carries a body gets this plus its size at `request_min_bytes_per_second` |
| `upload.request_min_bytes_per_second` | the slowest rate one request's body may cross the link at and still be waited for, native S3 backend (default 4096, must be > 0) (#663): each attempt of an object, part or manifest upload is allowed `request_timeout_seconds` plus its size at this rate, so a slow or policed uplink stretches the deadline instead of failing every body. Per request: the width times the parts in flight share the link |
| `engine.ledger_digest_dir` | where prune digests are written and read (default: beside a SQLite database file; else under `work_dir`, which is scratch) |
| `batching.max_records` / `max_bytes` / `max_batch_age_seconds` | seal thresholds |
| `batching.max_concurrent_batches` | uploads kept in flight per cycle (default 8); the ceiling when the adaptive width is on |
| `batching.adaptive_width.enabled` / `min_width` | AIMD upload width (#102): a cycle the store throttled halves the next cycle's width, a clean cycle grows it by one, never below `min_width` (default 1) nor above the ceiling. Off by default; `vtop_upload_width` shows the width in use |
| `compression.type` / `level` | `gzip` \| `zstd` \| `none` |
| `checksum.algorithm` | global `sha256` \| `blake3` \| `none`; inherited by streams without an override |
| `streams.yaml`: `streams[].checksum.algorithm` | per-stream override with the same shape; `none` requires the global strong floor to be off, otherwise config load fails naming the stream |
| `manifest_mac_key_env` | optional env-var name for the 32-byte hex manifest MAC key; the secret is not serialized. One key with no key id; refused together with `manifest.mac` |
| `manifest.mac` | the manifest MAC keyring (#685): `active` (the signing key's id), `keys` (`{id, env\|file, legacy}`, every key that verifies) and `retired` (tombstoned ids). Needs `manifest.write_version: "0.4"`. A `0.4` manifest records the signing key in `manifest.mac_key_id` and is verified with the key it names. Every reader must run the keyring release before the active key changes; see [Rotate the manifest MAC key](operate/manifest-key-rotation.md) |
| `manifest.write_version` | `"0.4"` (default from v0.12.0, #743) or `"0.3"` (deprecated from v0.12.0, removed no earlier than 2.0), quoted; anything else fails config load (#671). `0.4` adds `verification_plan` to new manifests and needs every engine, `vtopctl scrub` and auditor of the archive on v0.8.0 or later: v0.7.0 and earlier report `0.4` manifests as tampered, so an archive one of those still reads sets `"0.3"` before the engine is upgraded. Engines before v0.10.0 ignore the key and write `0.3`; `0.4` manifests already written stay readable |
| `manifest.verification_receipts` | `false` (default) or `true` (#671): write `<batch_id>.receipt.json` beside each manifest once its batch is verified (class, method the store ran, signed like the manifest). Never part of the commit: a receipt that cannot be written is a WARN and `vtop_verification_receipts_total{result="failed"}`; recovery writes a missing one for a VERIFIED batch; `vtopctl scrub` reports missing ones. Older engines ignore the key |
| `sources.kafka.*` | brokers, group, include/exclude, `enable_auto_commit:false` |
| `sources.file.*` | paths, `delete_after_commit`, `delete_quiet_seconds`, `delete_without_open_check`, `whole_file`. `delete_after_commit` is for files nothing writes to any more: whole-file drops, and rotated logs once the writer has reopened its new file. A fully archived file is deleted only after it has stayed unwritten for `delete_quiet_seconds` (default 3600) from the commit that covered it, so the engine catching up on a live log does not delete it out from under a writer that still holds it open (#619). A file whose mtime or ctime moves after the commit (a touch, a chmod, a producer stamping a finished drop) is **kept**, with a warning: a same-length rewrite between its first page and the page below the committed end looks the same, and only the ctime, which no process can set, shows it. A configured path that is a symbolic link is never deleted (point the pattern at the target). The delete renames the file within its directory first, so the directory must be writable by the engine and on the file's own filesystem; a bind-mounted single file fails with `EXDEV`, and the file is kept with that errno in the warning. A file a crash (or a failed put-back) leaves under a hidden `.vtop-delete.*` name is archived as a source of its own and then deleted. The wait is kept in memory: a restart starts it again, from the newest committed row, and only when that row names the file's inode and first page, its batch read the file to its end, and the file still has the mtime that batch recorded; otherwise the file stays until a new commit covers it. A quiet file is not a closed one, so the delete also needs proof that no process has the file open: a Linux write lease, held from before the file is moved aside until after the unlink. A writer that still holds the file - silent however long - or opens it while it is being deleted keeps it, and the wait starts again. `delete_quiet_seconds: 0` deletes at the covering commit, through the same lease, rename and check; from v0.13.0 on a file longer than 1 MiB is deleted by one of the next passes, once all of it has been compared with what was archived. The lease needs Linux, a local filesystem (ext2/3/4, xfs, btrfs, tmpfs, overlay, f2fs, zfs or bcachefs; never NFS, CIFS, FUSE, 9p, virtiofs or CephFS, where it could not see a writer on another machine), and the engine running as the files' owner or with `CAP_LEASE` in its effective set. In Kubernetes, `securityContext.capabilities.add: ["LEASE"]` reaches the effective set only of a container running as root. The chart runs the engine as uid 10001 with every capability dropped and `allowPrivilegeEscalation: false`, under which neither an added capability nor a file capability (`setcap`) takes effect, so there the engine must run as the uid that owns the files. **On upgrade**, an engine that deleted files written by another user, or on a network or FUSE mount, stops deleting them. Without the lease a fully archived file is **kept**, with a warning naming the reason; `delete_without_open_check: true` deletes it on the quiet period alone instead (on macOS, NFS or FUSE, or another user's file without `CAP_LEASE`, the only way a file is deleted), and then **a file a writer still holds open is deleted with it**: the writer's later lines go into a file no path names and nothing archives them, when it is silent for longer than the quiet period and then writes again, or when its write lands between the delete's final check and the unlink. That opt-out is warned about on every start and by `vtopctl validate`, and each such delete is logged as "deleted P without proof that no process had it open" and counted as `deleted_unchecked` (alert on any increase). Every delete, and every file kept, logs one line saying what happened, what the engine did and what to do, with `path`, `inode` and `archived_bytes` fields. Do not point the option at a live log. With `delete_after_commit`, deleting one hard-linked name changes the file's link count, so the other name is **kept** with "its link count changed since it was archived (from 2 to 1) - most likely another path this engine archived was deleted, or a hard link was made", counted as `links_changed`; its own copy is archived, so nothing is lost, and the remaining name is removed by hand. A hard link made after the commit keeps the file the same way. Two directory entries naming one file — a symlink beside its target, two hard links — are **two sources** by ruling (#378): each is archived under its own name, so the file's records are archived twice, and discovery warns once per alias group naming every spelling. Narrow the patterns to one spelling if one source is meant. There is no merge and no knob, because a merge needs a cursor identity that survives an alias being removed and none is safe: keyed by the surviving spelling, `delete_after_commit` removes it and the target is re-read from zero; keyed by inode, a freed inode reused by a new file inherits the old cursor and that file's opening records are skipped. A duplicate costs storage; a merge risks data. |
| `sources.syslog_spool.*` | spool paths |
| `upload.backend` | `s3_native` \| `s3cmd` \| `awscli` \| `minio` \| `localfs` \| `mock` |
| `upload.bucket` | bucket (supports `telemetry-{format}`) |
| `upload.endpoint_url` / `region` / `force_path_style` / `verify_tls` | S3 endpoint |
| `upload.command_binary` / `command_timeout_seconds` / `command_max_output_bytes` | hardened external-tool path and invocation bounds (compatibility backends only) |
| `upload.command_env_allowlist` | exact runtime environment names copied into an otherwise empty command environment |
| `upload.create_bucket` | auto-create per-format buckets |
| `upload.require_strong_verification` | defaults true — false explicitly permits size-only commit, which accepts same-size corruption; warned at startup and by `vtopctl validate` (#629) |
| `upload.max_egress_bytes_per_second` | operator ceiling on the process's total upload body bytes per second (#481), unset by default. One token bucket per process, shared by every backend in it, in front of each `s3_native` object, manifest and multipart-part body — application-layer rate policy over kernel TCP, not a network-aware mechanism; no one-second window admits more than the cap, retries included. Headers and the small XML bodies of `CreateMultipartUpload`, `CompleteMultipartUpload` and `CreateBucket` are neither shaped nor counted. Other backends refuse it at startup. Accounted in `vtop_upload_egress_bytes_total`, exported only when set |
| `upload.multipart_part_attempts` | requests per multipart part before the part and the upload fail (default 3, at least 1) (#668). Only the failed part is sent again, after a wait that doubles from 1 s to at most 30 s with full jitter; the completed parts are kept. If the upload still fails, the session is kept for the replay when the object is under its content-derived key (#626), and aborted under a per-attempt key (checksums off, a command backend, or a derived key that could not be used, such as a HEAD refused for lack of `s3:ListBucket`). Each request also has the SDK's retries and the `request_timeout_seconds` / `request_min_bytes_per_second` deadline, so the longest one part can take is this many times that deadline times the SDK's attempts |
| `upload.multipart_abandon_after_secs` | age after which an incomplete multipart session is abandoned (default 86400): its upload is aborted at the store and its file deleted, at startup and every quarter of the window (at most every 15 minutes) while the engine runs (#668). Keep a bucket lifecycle rule above it (§7.6) |
| `upload.max_concurrency_ceiling` | operator maximum above the concurrency knobs (#481), unset by default: `batching.max_concurrent_batches`, `batching.adaptive_width.min_width` and `upload.transports.*.max_concurrency` above it are refused naming both numbers, and the adaptive width controller's ceiling and floor are clamped to it |
| `partitioning.template` | object key layout |

### 13.2 Current environment variables — implemented
| Variable | Purpose |
|---|---|
| `VTOP_CONFIG` | path to `config.yaml` |
| `RUST_LOG` | log filter |
| `VTOP_STATE_STORE` | PostgreSQL URL when named by `engine.state_store.env`; remote URLs require `sslmode=verify-full` |
| `VTOP_METRICS_ADDR` | opt-in Prometheus metrics + readiness endpoint (e.g. `0.0.0.0:9090`); nothing listens unless set |
| `VTOP_METRICS_TLS_CERT` / `VTOP_METRICS_TLS_KEY` | serve the metrics endpoint over TLS 1.3 (#294): both or neither — half a pair disables the endpoint rather than serving it plaintext. A renewed certificate is taken over without a restart if the file also has [the CA's certificate](deploy/cluster-plane.md#the-certificate-of-a-metrics-endpoint) |
| `VTOP_METRICS_TLS_CLIENT_CA` | with the pair above, make the endpoint mutual: only scrapers presenting a certificate under this CA are served |
| `OTEL_EXPORTER_OTLP_ENDPOINT` (or `..._TRACES_ENDPOINT` / `..._METRICS_ENDPOINT`) | OpenTelemetry export over OTLP/HTTP (#683): traces, and the `/metrics` series. Nothing is exported, and no exporter exists, unless one is set. Every standard `OTEL_*` variable honoured, with its default, is listed in [observability/README.md](../observability/README.md#opentelemetry); one set to something unsupported stops the process at startup |
| `OTEL_SERVICE_NAME` | `service.name` (default `vtop-engine`; `vtop-node` for the nodes) |
| `OTEL_EXPORTER_OTLP_HEADERS` | collector request headers, e.g. an auth token; a secret |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | S3 credentials |
| `AWS_REGION` | S3 region |
| `VTOP_S3_ENDPOINT_URL` | S3/MinIO endpoint |
| `VTOP_S3_FORCE_PATH_STYLE` | path-style addressing (MinIO) |
| `VTOP_S3_VERIFY_TLS` | TLS verification toggle (off = lab only) |
| *(Kafka SASL)* | password read from the **env var named** in `sasl_password_env` |

### 13.3 Proposed environment variables (future HA work) **[PROPOSED]**
| Variable | Purpose |
|---|---|
| `VTOP_PG_MAX_CONNECTIONS` | Postgres pool size per replica |
| `VTOP_PG_STATEMENT_TIMEOUT_MS` | guard stuck statements |
| `VTOP_OBJECT_KEY_MODE` | `legacy` \| `deterministic` \| `content-addressed` |
| `VTOP_KAFKA_GROUP_MODE` | `assign` (single-node) \| `subscribe` (fleet) |
| `VTOP_INSTANCE_ID` | stable replica identity (group member / lease owner) |
| `VTOP_ETCD_ENDPOINTS` | etcd/Consul endpoints for leases |
| `VTOP_LEASE_TTL_SECONDS` | source-ownership lease TTL |

> Secrets (DB password, S3 keys, Kafka SASL) **must** come from a secret manager,
> never `config.yaml`.

---

## 14. Observability

**Implemented today:**
- **Prometheus metrics endpoint** — opt-in via `VTOP_METRICS_ADDR`
  (`crates/vtop-observe`, served by `vtopctl`), including a readiness probe.
- **Structured per-stage events** — one logical span per batch with child
  events per pipeline stage.
- **OpenTelemetry export** (#683) — built into `vtopctl` and `vtop-node`, idle
  until `OTEL_EXPORTER_OTLP_ENDPOINT` is set: a `batch` span with a child per
  step (seal, compress, checksum, upload_object, upload_manifest, verify,
  commit), a span per recovery decision and per scrub check, the `/metrics`
  series over OTLP, trace ids in the JSON log lines, and the exporter's own
  counters on `/metrics`; HTTP/protobuf; a bounded queue, so the data path
  never waits on the collector; flushed within 5 s at shutdown. See the
  [observability README](../observability/README.md#opentelemetry).
- **Dashboard tooling** — the `observability/` directory carries a
  Grafana/Loki/Mimir/Tempo/Alloy compose stack
  (`docker-compose.observability.yml`) and generated dashboards for the
  pipeline, Kafka, and flow views.
- **Multipart metrics** (#668) — `vtop_multipart_parts_total{result}`
  (`uploaded`, `reused`, `retried`, `failed`),
  `vtop_multipart_sessions_total{outcome}` (`completed`, `resumed`,
  `restarted`, `kept_after_failure`, `swept`) and
  `vtop_multipart_bytes_reused_total`. `kept_after_failure` growing while
  neither `resumed` nor `swept` does means incomplete uploads are piling up in
  the bucket (§7.6).
- **Archive scrub metrics** — `vtopctl scrub --metrics-file` (§7.5) writes
  `vtop_scrub_objects_total{result}` and the last-success, last-pass and
  last-finding times
  as a textfile; the [observability README](../observability/README.md#archive-scrub)
  has an example alert rule set.

- **Alerting rules** (#720): `observability/prometheus/vtop-rules.yaml`, also
  shipped as the chart's `PrometheusRule`: verification failures, no commits
  while data waits, replay-rate spike, Kafka lag growth (from kafka-exporter),
  size-only verification, failed Object Lock checks, retention loss, refused
  replays, a state store refusing recovery's replay decisions, piling
  multipart sessions, slow state-store writes, a source that stays unreadable, a
  recreated Kafka topic, a manifest that does not authenticate, audit records that
  cannot be written, and the state of the metadata and data nodes. Each has a promtool unit test and a
  section in [Alert runbooks](operate/runbooks.md); the objectives are on
  [Service level objectives](operate/slos.md).

**Still needed for production [PROPOSED]:**
- **Alerting rules:** a state-store write-latency SLO breach is covered by
  `VtopStateStoreWritesSlow`, which reads
  `vtop_stage_duration_seconds{stage="state_write"}`.
- Metric coverage review: **verification-failure rate**, **replay /
  REPLAY_REQUIRED rate**, Kafka **consumer lag**, state-store write latency,
  **duplicate-object rate** (needed until deterministic keys land).

---

## 15. Failure modes & recovery semantics

```text
Recovery scan at startup, per incomplete row:

  DISCOVERED … MANIFEST_UPLOADED   → replay from last committed source position
  VERIFIED (not yet committed)     → retry the source commit only
  SOURCE_COMMITTED                 → nothing to do

Invariant preserved: source progress is NEVER advanced for unverified data.
```

| Failure | Behavior | Why it's safe |
|---|---|---|
| Engine crash mid-batch | `recover()`: pre-VERIFIED → replay from last committed source position; VERIFIED-but-not-committed → read the object back, then retry the commit; if the store cannot be read, the row stays VERIFIED and is checked again | Progress never advanced for unverified data |
| Replay after crash | **Today (#626):** same bytes → same key, existing verified object = success; replays rebuilt as first cut and sealed at the recorded instant (v0.10.0); a bound refused or too large, or a row from before v0.10.0 → second object (no loss) | At-least-once; idempotent for a replay of the same bytes |
| State store unavailable | Cannot transition → stops committing (fails safe) | No commit-before-verify possible |
| Kafka rebalance (fleet) | Revoked partitions: finish/abandon in-flight, no commit; reassigned replica resumes from committed offset | Offsets commit only post-verify |
| File-owner replica dies (Tier 3) | Lease expires; another replica resumes from stored byte cursor | Cursor in shared durable store |
| Object Lock blocks overwrite | Retry uses deterministic key / new version, never overwrite | §7.2 rule |
| A multipart part fails (#668) | Only that part is sent again, up to `upload.multipart_part_attempts`, with backoff; the completed parts stay in the session. If it still fails, the batch fails and is replayed. Under the object's content-derived key (#626) the session is kept, and the replay of the same bytes resumes it and sends only the missing parts; under a per-attempt key it is aborted and the replay starts over | The whole object is read back and verified before VERIFIED, as for a fresh upload; ETags are never evidence |
| The store cannot continue a multipart upload (`NoSuchUpload`, or `InvalidPart` on complete) (#668) | The upload is abandoned (aborted where it still exists) and restarts once with a new upload id, sending every part; a second failure in the same call fails the batch with nothing kept, and the replay starts afresh | A new upload, verified by read-back like any other |
| A kept session is never resumed (#668) | The sweep aborts its upload once it is older than `upload.multipart_abandon_after_secs`; a failed abort keeps the session for the next sweep | Only incomplete uploads are aborted; a lifecycle rule (§7.6) covers a lost work directory |

---

## 16. Backup, restore & disaster recovery **[IMPLEMENTED for the state store (#734); the rest [PROPOSED]]**

**Implemented and drilled.** The ledger's backup and restore, for SQLite
(`sqlite3 .backup` while the engine runs) and PostgreSQL (`pg_dump`; a base
backup with WAL archiving, restored to the end of the archive or to a time),
with the commands, the recovery targets and the measured numbers in
[Backup and recovery](operate/backup-and-recovery.md). `scripts/restore-drill.sh`
runs each procedure against a live engine: it destroys the ledger, restores
it, starts the engine again, and fails unless `audit-coverage --check-storage`
shows no hole, `scrub --sample` is clean, every source record is in a
committed object, the audit trail's chain verifies, and the measured RPO and
RTO are inside the bounds the page documents. SQLite runs on a pull request
that touches the state store; PostgreSQL runs nightly on every supported
major, from the images pinned in `postgres-matrix.yml`.

```text
- State store: SQLite online backup; PostgreSQL dump, or base backup + WAL
  archiving (PITR).                                              [IMPLEMENTED]
- Targets: RPO and RTO measured, with documented bounds the drill
  enforces.                                                      [IMPLEMENTED]
- DR startup sequence: restore state store -> start engine (recovery scan
  re-reconciles incomplete batches); the engine reads again what the
  restored ledger does not show as committed.                    [IMPLEMENTED, file source]
- Post-restore validation: audit-coverage --check-storage, scrub --sample,
  audit verify.                                                  [IMPLEMENTED]
- Object store: bucket replication or MinIO/S3 backup policy; Object Lock
  retention.                                                     [PROPOSED]
- Distributed-SQL backup policy.                                 [PROPOSED]
- Restore drill against a ledger of production size, a Kafka source (whose
  offsets live in the broker), a source that deletes after commit, and the
  metadata tier (until then: do not restore an older copy of it, see
  "The metadata tier" in Backup and recovery).                   [PROPOSED]
```

---

## 17. Security hardening

**Already in place:**
- Least-privilege database identities: the runtime role cannot run DDL,
  `DELETE`, or `TRUNCATE`; migrations and pruning use separate identities (§6.5–6.6).
- Remote PostgreSQL URLs must use `sslmode=verify-full`.
- Secrets referenced by env/file, never serialized into config (§6.1, §13).
- Hardened external-upload-tool invocation: explicit binary path, timeout,
  output bounds, and an environment allowlist (§13.1).
- Release pipeline publishes **SBOM, cosign signatures, and `SHA256SUMS`**;
  `cargo-deny` runs in CI.

**Production baseline still to apply [PROPOSED]:**
```text
- TLS for Kafka, DB, object store, and the metrics endpoint.
- IAM/bucket policy scoped to required prefixes only (least privilege).
- Separate credentials per environment and per tenant.
- Secrets via Vault / Kubernetes Secrets / external-secrets.
- Server-side encryption / KMS where available; encryption in transit everywhere.
- Audit logs for object-store writes and state-store changes.
- Kubernetes NetworkPolicies isolating engine ↔ DB ↔ Kafka ↔ object store.
- Restricted admin access; least-privilege RBAC.
- Vulnerability scanning (image + dependency) each release cycle.
```

---

## 18. Operator runbook & rollback procedures

Short procedures now; expand into a full ops runbook before go-live.

- **Engine restart:** `docker compose restart vtop-engine` (Tier 0) or
  `kubectl rollout restart deploy/vtop-engine` (Tier 2). On start, the recovery scan
  reconciles incomplete batches; no manual step needed.
- **A failed batch:** nothing to do in the ledger, and never change a row of it by
  hand. The running engine hands the range back to its source by itself, reads it
  again and archives it as a new batch. The old row stays, as `REPLAY_REQUIRED` (or
  `FAILED`, if that second write did not land), until the next start or `vtopctl
  replay`. Recovery then retires it as `SUPERSEDED` if its source has committed past
  the range, or else hands the range back once more. This holds for `FAILED` rows
  too: the state does not take a batch out of the way.
- **A batch whose check got no answer:** if the store refuses or does not answer the
  request that verifies the object or manifest, the batch does not become `FAILED`.
  Its row stays `MANIFEST_UPLOADED`, without an error. The ERROR line is then `batch
  ended in an error before it was VERIFIED`, not `batch failed`. It has the batch id,
  the source, the range and the reason. The range is handed back and read again all the
  same, and the next recovery settles the row.
- **A batch that fails again and again:** its ERROR line says why, `batch failed` or
  `batch ended in an error before it was VERIFIED`. Remove that cause. There is no way
  to skip a batch: nothing above its range is committed for the same file, spool or
  Kafka partition, and the source has to keep the range. If the source cannot give it
  back, the log says `it will not be re-read` and `vtopctl audit-coverage` reports the
  range.
- **Another ledger backend:** a new ledger is empty, and files and spools are read
  again from byte 0. What it costs and the steps are in §6.4.
- **Prune the PostgreSQL ledger:** run `vtopctl prune-ledger --older-than-days N`
  on a schedule under the maintenance identity (§6.6). It writes a digest of
  what it deletes first; keep `--digest-dir` on durable, backed-up storage.
- **Audit archive coverage:** run `vtopctl audit-coverage --config ...
  [--check-storage] [--metrics-file ...]` on a schedule (§6.6); a non-zero
  exit names the source units with lost ranges.
- **Scrub the archive:** run `vtopctl scrub --config ... --cursor-file ...
  --limit N [--metrics-file ...]` on a schedule (§7.5) so every committed
  object is read back once per pass; a non-zero exit lists the batches whose
  object or manifest is missing, mismatched, unauthenticated or unreadable.
  It cannot repair them: restore from a replica or backup, or record the loss.
  A manifest from a newer release (`unsupported_version`) is a finding too;
  its remedy is a scrub binary of that release or later.
- **Upgrade the metadata tier (#554):** roll the voters one at a time, and
  confirm each has CAUGHT UP before the next. The chart's `RollingUpdate`
  replaces one pod at a time, but it waits only for `/readyz`, which on a
  metadata pod says its listeners are bound, not that the voter has caught
  up; and a PodDisruptionBudget limits evictions, not the StatefulSet's own
  rollout. So step it: set `spec.updateStrategy.rollingUpdate.partition` to
  the replica count, upgrade the release, then lower the partition one
  ordinal at a time (`kubectl patch statefulset <meta> -p
  '{"spec":{"updateStrategy":{"rollingUpdate":{"partition":N}}}}'`), and
  before each step check with `vtopctl meta status` against the replaced
  voter that its `last_applied` index has reached the leader's (use a client
  configuration without `peers`, or compare `node_id`: another voter can
  answer for one that does not). If voters
  end at every start with the panic that
  [v0.12.16](operate/upgrades.md#metadata-nodes-that-do-not-start) describes,
  follow the steps there. If they do not start for another reason, replace no
  further voter and find the cause first, except when the metadata snapshot
  passed 256 MiB ([steps](operate/upgrades.md#a-large-metadata-state)).
  Follow the notes of every release in between. Go back only as the notes of
  the release say ([Upgrades](operate/upgrades.md)). Mixed releases are safe
  while they run: the leader refuses any
  command kind above the cluster's metadata feature level, so nothing an
  older voter cannot decode enters the log. Once EVERY voter runs the new
  release, run `vtopctl meta enable-features --level N` for the level the
  release introduced (its notes name it); only then do the new command kinds
  work. Raising the level is permanent, and raising it while an older voter
  remains is the one way to stall the tier - that voter cannot decode the
  raise itself. A node that refuses to start with "written by a newer
  release" is an old binary on a newer log: upgrade it.
  From level 8 on (#706) the leader checks this itself: before it proposes
  the raise it asks every metadata voter and learner over the peer plane
  what release it runs and the highest level it implements, and refuses -
  proposing nothing - unless each answers that it supports the level. The
  refusal names each member and what it answered: a release and level,
  "closed without answering" (v0.9.0 or older has no answer to the question
  and closes the connection; so does a member that refuses the request), or
  why it could not be reached. Levels up to 7 are still raised on the
  operator's word, because v0.8.0 and v0.9.0 implement 7 but cannot answer.

  Level 9 (#706) records who asked: from it, the serving leader commits an
  operator's audited command together with the certificate identity it
  verified, the connection's address and its own node id, as one log entry
  (command kind 40), and the cluster state keeps the last 1024 of them.
  Level 9 also lets a data node release its own range lease under its own
  certificate (command kind 41, #732), which an enforcing
  `admin_authorization` admits; below 9 a node releases with the holder-less
  command, which such a policy refuses, and its lease lapses on its deadline
  instead. It changes nothing on the replica plane, but it is raised like any
  level above 7: every counted data node must report 9 first,
  and every metadata member must answer that it supports 9. Below 9 the actor
  is in the admin endpoint's audit record only. See
  [Auditing](operate/auditing.md).

  Level 10 (#706) records who asked for a membership change: from it, the
  leader commits an attributed membership intent (kind 40 with a new
  subject) before an add-learner or a change of voters, and starts the
  change only once the intent is committed; if it cannot be committed the
  membership is unchanged. A bootstrap records none. A voter on a release
  before 10 reads the intent as a newer format, so the raise waits for
  every metadata member and every counted data node to report 10. Below 10
  the actor of a membership change is in the admin endpoint's audit record
  only.

  Level 11 (#727) bounds what a range without a leader leaves in the metadata
  state. Every new leader epoch writes a transition record, and below 11 none
  is ever removed. From 11 a range keeps the record of each of its newest
  1,024 epochs and of every epoch a promotion was established under. Each run
  of older epochs between those is one record, which names its first and last
  epoch; the difference is how many epochs it stands for. The raise folds what
  is already there, on every voter; a process may hold on to the memory until
  it restarts. **What is lost:** for an epoch in such a run, except the last,
  which node held it and why its promotion was refused, or that it never
  reported. An epoch whose promotion v0.5.0 made but failed to report counts
  as one that never reported. Folding goes on after the raise: each new epoch
  folds the one that is then 1,024 behind. To keep the detail, export each
  range's chain with `vtopctl --json meta transitions` before the raise, and
  again before 1,024 more epochs pass (a range refused at the rate of the
  seven-day soak took 1,024 in under two hours); or do not raise the level to
  11. The data nodes' logs name the epoch of each promotion they refuse, too.
  Upgrade `vtopctl` first:
  one from v0.12.x or earlier reports each folded record as a broken link and
  the epochs in it as never granted.

  The check runs only on a leader on this release or later: raise once
  `vtopctl meta status` shows one leads, because an older leader proposes
  the raise unchecked. It runs when the raise is proposed, not when it is
  applied: what a member answers is not replicated state, so add a voter on
  an older release after a raise and that voter stalls as before (a
  membership change while the members are being asked refuses the raise).
- **Upgrade the data nodes (#634): roll, verify, finalize.** Once metadata
  is at feature level 7, every data node with a `lease` block reports its
  release, the replica protocol it speaks and the feature level it
  implements; it starts at boot and asks again on its lease renewal cadence
  until metadata records it. Metadata keeps the report only for a
  registered node (`vtopctl meta register-node`).
  1. **Roll the binaries**, one node at a time, a range's followers before
     the node that leads it. Until you finalize, the cluster runs at the
     level in force: a new node speaks the old replica protocol to a peer
     that predates the version handshake, and nothing new switches on.
  2. **Verify that every node reports the new release:** `vtopctl meta
     node-versions --config meta-admin.yaml --level N` lists each
     registered node with what it reported, and exits non-zero naming every
     counted node that has not reported N or higher (including one that
     never reported). A counted node is a live range member (a lease holder
     or a member of a recorded replica set) or any node that has reported,
     unless it is marked dead. "never reported" means the node
     runs a release before #634, has no `lease` block, or is not registered.
  3. **Finalize:** `vtopctl meta enable-features --level N`. It is refused,
     naming the nodes, while any counted node has not reported N or higher. The
     metadata state machine applies the same check, so a node that joins
     between the check and the raise is caught too. After the raise, every
     data node that has read the level refuses a replica peer below it on
     both ends of a session, including a peer that predates the handshake,
     and both logs name the cause. A node that will not return stops holding
     a raise back once it is marked dead (`vtopctl meta set-node-state
     --state dead`).

  Level 7, where reporting starts, is the exception: no data node can
  report before it is in force, so its raise is judged on the metadata tier
  alone. It changes nothing on the replica plane, so raising it cannot cut
  a peer off. Every level above 7 waits for the data nodes. A data node with
  no metadata configured (a static range) reports nothing and holds no peer
  to a level.

  The #611 fix is not tied to a level. It lives in the fenced replica, so
  while a range still has a replica on a release before it, a failover can
  lose an acknowledged write through that replica's own truncation. A
  rolling upgrade causes failovers. Until `node-versions` shows every node
  of the range on a release with the fix, stop producers to the range
  before restarting its leader, and wait until every follower's
  `vtop_broker_cluster_committed_offset{topic,range}` equals the leader's:
  the truncation guard then refuses below the mark on any replica.

  The fix for the loss after repeated leader changes (#1142) is not tied to a
  level either. It lives in the leader, so a range is exposed while a node
  without it leads, whatever the followers run, and any upgrade order works.
  On a v1 range that nobody writes to, stop each node in order (SIGTERM) and
  restart the one that leads last. After a kill, or two changes of leader,
  readers may have to wait at an older mark until the node being restarted is
  back. A plain `helm upgrade` cannot follow that order: a StatefulSet replaces
  its pods by number, the highest first, whoever leads.
- **Rolling a data node back past #635:** a replica holding a suffix a fence
  kept in dispute marks its fencing-epoch journal version 2 until the new
  leader settles it, usually within one append. A crash between clearing the
  dispute and lowering the header can leave it at 2 until this release next
  opens the directory, which lowers it. A release before #635 refuses
  to start on it with `fencing-epoch journal: unsupported version 2`. That is
  deliberate: the older release would ack the new leader's records over the
  disputed ones. Start the newer release again and let the range's leader
  settle the dispute (the header returns to 1), or replace the replica from
  scratch. Do not edit the header by hand.
- **Lineage verdicts on promotion records (#577), feature level 6:** a
  promotion counts a fenced replica's answer only when the candidate could
  prove the replica's epoch history agrees with its own (or the replica
  reconciled to it); an answer whose lineage is unknown is recorded and not
  counted, whatever its offset. An Unknown replica does not by itself block
  promotion: the candidate still promotes when a majority of the replica
  set answers with a proven lineage (the candidate plus one Agreed follower
  of three, say). It refuses with "too few replicas answered with a lineage
  this candidate could prove" only when the proven answers fall short of
  that majority - for example when the reachable replicas include ones with
  records but no epoch history (a log that predates its journal, a journal
  restarted empty). Repair those replicas rather than lowering anything:
  `vtopctl node repair --seal-tail` copies the history of the range's leader,
  which must have one. Only a leader serves a repair, so first bring back
  enough replicas with a history for one to lead. Three costs to plan for
  (#612):
  - **A range that holds records but where no replica has epoch history
    cannot promote, and repair cannot fix it.** That means logs whose
    records predate their epoch journal on every replica, or journals lost
    on every replica. A repair whose source has no history installs none,
    and warns when it transferred records (a repair that moved none leaves
    a replica that disputes nothing). Every candidate holding records is Unknown to itself and
    stands aside, and a candidate holding none stands aside for them, so
    the range goes unled. (A fresh, empty range is not affected: a
    candidate at 0 disputes nothing and promotes.) The refusal says so
    (#636): the data node logs `reason="lineage_unproven"` and counts it in
    `vtop_broker_promotion_refusals_total{reason="lineage_unproven"}`, and at
    feature level 8 the transition record shows `Refused{LineageUnproven}`
    (below 8 it shows `Refused{QuorumUnavailable}`, as before). Alert on that
    series: unlike `quorum_unavailable`, waiting does not clear it. The
    remedies, in order: restore the range from backup; failing that, the
    last-resort override below ("Promote a range whose lineage cannot be
    proven").
  - **A replica asks the others which epochs they know before it takes the
    lease (from v0.13.0).** Metadata that was restored from an older copy
    grants epochs a second time, and only the replicas still know them. The
    replica leads only under an epoch above every one that a majority may have
    followed, and takes the next one at once if a grant is too low, up to 256
    of them. From v0.14.0 it does not do that where metadata is older than the
    replicas, but stops
    ([The metadata tier](operate/backup-and-recovery.md#what-an-older-copy-no-longer-knows)).
    Asking has these effects:
    - **It takes no epoch while too few replicas answer.** It needs a majority
      that could vote for it, itself included. Among them must be enough that
      can say which epochs they know: a majority too, or one in a range of two
      replicas. It logs "this replica is not campaigning" with the replicas it
      did not hear (`not_heard`) and those that cannot say it (`cannot_tell`),
      asks again on every `lease.poll_interval_ms`, and campaigns in the round
      that hears enough. So start the missing replica, and nothing else is
      needed.
    - **It lets a replica that holds more go first.** If so many hold more
      records that too few of those that answer are left to vote for it, it
      leaves the free lease alone for three polls. Its own promotion would be
      refused, and the range would wait until its lease has run out. If nobody
      has taken the lease by then, it campaigns as before. Before it decides, it
      hears the others too, for half a round at most.
    - **One that stays in `cannot_tell`** has a damaged file
      `fencing-epochs.leader` in its data directory, or a broken epoch history.
      A leader puts the first right by itself: it writes the file of each replica
      anew when it connects, and empties its own. Without a leader, start the
      replica that is down. Only if that is lost for good, use the override below.
      The second needs `vtopctl node repair`.
    - **A replica of an earlier release does not tell its number**, only its
      history, which can end below the newest epoch it knows. So this protects
      a range fully only once every replica runs v0.13.0.
    - **A follower without a `lease` block cannot follow a leader that has
      one.** It accepts only the `fencing_epoch` of its config, and the leader
      leads above that number. Its log says so when it refuses the leader, at
      most once a minute: "This node has no `lease` block". Give every replica
      of the range one.

    A range with one replica asks nobody: no other replica can hold different
    records under the same epoch. A replica that has records and no epoch history
    does not go by what the others say, since it can lead only under the override
    below. From v0.14.0 it asks them all the same, and stops like any other if one of
    them shows that metadata is older.
  - **A replica that was refused does not take the lease again until
    something changes, or a wait has run out (#727).** Every lease it takes
    and cannot serve adds an epoch to the live replicas' histories, which hold
    4,096 and are marked broken by the next one. Asking adds nothing. So it
    asks the replicas again on every `lease.poll_interval_ms`, at the epoch it
    was refused at, and campaigns on the first poll that finds a majority it
    can prove. If another replica has taken an epoch since, it cannot ask that
    way: it looks instead, and campaigns on the first poll that finds a replica
    whose lineage it can prove and that it had not counted before, an epoch
    history of its own, a recorded replica set that is its own, or an
    attestation naming it. What it cannot see, only a campaign finds out:
    - With nothing changed it campaigns after 5 minutes, then after 10, 20 and
      40, and then once an hour. While it cannot ask, it first tries again at
      once, then after one lease lifetime, doubling to 5 minutes.
    - That is about 24 epochs a day for each replica that is waiting: 4,096
      last 170 days with one of them, and 85 days with two.
    - If the replicas it needs hold a newer epoch than metadata has granted, it
      takes the epochs in between and leads above them, with a WARN line that
      names both. If they are more than 256 epochs ahead it takes none, and logs
      an error: metadata and replicas do not belong together. From v0.14.0 a node
      that was named with `promote-unproven` goes on however far that is, about 256
      epochs on each poll, so correct a mistyped `fencing_epoch` first. Up to
      v0.13.x it does not, and if `named_by` in that line is empty, the node was
      named with `promote-unproven` and heard the number earlier, from a replica that
      does not answer now or was repaired since. Restart the node once that replica is
      repaired. Otherwise, if
      `fencing_epoch` in a replica's configuration is above metadata's epoch for
      the range, lower it to that epoch and restart the replica. If it is not,
      metadata was replaced by an older or a new copy while the replicas ran.
      Stop the data nodes: an older copy grants the same epochs a second time,
      and has forgotten more than the epochs.
      Bring back the metadata the replicas followed, and read
      [The metadata tier](operate/backup-and-recovery.md#the-metadata-tier)
      before you start a data node again. A shorter gap has the same two
      causes. With the second one, stop the data nodes too: the numbers are new
      again, and what else the copy has forgotten stays forgotten.
      **From v0.14.0** it takes no epoch for this where metadata has a promotion of
      the range and a replica has the newer epoch in its history. It stops, as does
      every replica that finds metadata below its own history
      ([VtopMetadataBehind](operate/runbooks.md#vtopmetadatabehind)). It still climbs in
      a range that nobody led since it has leases, above a `fencing_epoch` that it is
      configured with itself, and if an operator names it after that, which is a
      [last resort](operate/runbooks.md#vtopmetadatabehind) with steps before it. A
      `fencing_epoch` above metadata's in the configuration of another replica stops it
      too, while one of the replicas is missing: lower it as above.
    - If the replicas' answers promised a majority and the campaign did not get
      it, as with a replica that keeps crashing at start, the next such answers
      must last for one lease lifetime first, doubling each time. A replica that
      went away and came back as it was is believed on the same terms.
    - If metadata grants the lease and then cannot be read, or does not record
      the promotion, the first three campaigns are followed by no wait. After
      that it waits one lease lifetime, doubling to 5 minutes, which is also the
      longest the range stays without a leader once metadata works again. A
      fault of this kind that lasts takes up to 288 epochs a day for each
      replica that is waiting: 4,096 last 14 days with one of them, and 7 days
      with two.
    - Restarting the waiting node ends any of these waits: it campaigns as soon
      as the lease is free. That costs one epoch, so do it once the cause is
      gone, not in a loop.
    - A refusal that names a better replica (`leader_behind`, for one) first
      stands aside for two lease lifetimes, in which it looks at nothing.
    - It logs "this replica is not campaigning" with the reason and
      `next_campaign_in_seconds`, sets `vtop_broker_campaign_withheld` to 1, and
      keeps counting on `vtop_broker_promotion_refusals_total`, so an alert
      stays up. A replica set that is not the recorded one is refused without
      a count there; the gauge shows it.
  - **A replica whose only dispute with the candidate is below its retained
    base is not counted.** The replica itself finds the retained records in
    agreement (#408), but the candidate cannot see its base, so the answer
    is Unknown. With one replica of three down, that replica is needed for
    the majority, and promotion waits until it is repaired or the other
    replica returns.
  - **A candidate holding no records stands aside** when a replica holding
    records answers Unknown to it (a wiped disk at epoch 0, for example), or
    when the range is known to have acknowledged records. The replica with
    history wins the range instead. In a new range, facing replicas that hold
    nothing either, it promotes as before.
  - **A replica that holds nothing does not count once the range is known to
    have acknowledged records (#727).** It may have lost its disk, and with it
    records the candidate lacks too. The refusal is `lineage_unproven` as well,
    but here a returning replica does clear it: the log names the empty
    replicas in `without_records` and says what to do, and
    [A replica's disk was lost](operate/lost-replica-disk.md#a-replica-that-comes-back-empty-from-v0123)
    has the steps, what it costs and what it does not cover.
  - **A replica that holds fewer records than it confirmed does not count either
    (#727, from v0.13.4).** What it answered in the last election it took part in, and
    the boundary of that election, are in the transition chain (from feature level 6 on,
    and not after every election:
    [the exceptions](operate/lost-replica-disk.md#what-is-not-covered-by-it)). If it holds less than
    the lower of the two, its disk was replaced and is still being filled, or was put
    back from an older copy, or a repair stopped short, and it may have lost records
    the candidate lacks too. It counts again once it holds as much, or while every
    replica answers with a history that can be compared with the candidate's, and none
    has more than the candidate. The refusal is
    `lineage_unproven`, or `below_published` if the candidate itself ends below the
    last published boundary. The log names each such replica in `behind`, with what it
    holds and what it confirmed. From v0.14.0, at feature level 12, what the leaders
    reported with their lease renewals counts as well
    ([how](operate/lost-replica-disk.md#what-the-leaders-reported-from-v0140)).
    Records the replica held above that are not covered:
    [the steps and the open cases](operate/lost-replica-disk.md#a-replica-that-comes-back-with-older-records-from-v0134).

  Recording the verdicts needs
  `vtopctl meta enable-features --level 6` once every metadata voter runs
  this release; until then promotions are recorded without them (and
  without the uncounted answers). Upgrade every data node and the `vtopctl`
  you audit with BEFORE raising the level: an older one cannot decode a
  verdict-carrying transition record, so its published-floor read fails
  closed (the node will not promote) and its `meta transitions` errors.
  Records written without verdicts are judged as they always were, with
  every answer in them counted by offset. That includes records written
  before the raise. It also includes records written after it by a data
  node still on an older release: that node does not judge lineage, so its
  records count answers this release would mark Unknown. Nothing enforces
  the upgrade order at levels 6 and 7 (the data-node gate starts above 7,
  #634), and raising to 7 raises past 6, so raise either only after every
  data node runs this release.
- **Change a range's replica set (#553):** a range's quorum is counted over
  the set metadata records for it (`vtopctl meta replica-set --config
  meta-admin.yaml --topic-uuid T --range-uuid R`; every `vtopctl meta`
  command takes the admin config with `--config`); a node whose configured
  set (itself plus `followers`)
  differs refuses to promote. Recording needs feature level 5 (`vtopctl meta
  enable-features --level 5`, once every metadata voter runs this release),
  and every data node of the range must run this release too - an older one
  does not check the record. Then:
  1. Record the set the range runs with today: `vtopctl meta set-replica-set
     --config meta-admin.yaml --topic-uuid T --range-uuid R --members A,B,C
     --expected-generation 0`. The lease is cleared and re-won under it.
  2. Change ONE member at a time, in this order. Register the new node (D)
     in metadata if it is not yet (`vtopctl meta register-node`): a set
     naming an unregistered node is refused. Start D configured with the new
     set. D starts EMPTY, and from the moment a leader and followers with the
     new set are running it counts in elections at its own offset (see
     [A replica's disk was lost](operate/lost-replica-disk.md)). Restart the
     FOLLOWERS with the new set; the leader keeps the old config
     and keeps leading, because it still matches the record. Then record the
     new set with the generation `replica-set` reported (`--members A,B,C,D
     --expected-generation 1`): the lease is cleared, the old-config leader
     now refuses and stands aside, and a replica configured with the new set
     wins. Restart the old leader with the new set last, and only after D has
     caught up with the new leader (`vtopctl node status`: D's committed
     offset equals the leader's): while the old leader is down, D's short
     answer can count in an election. If D's offset does not move, because
     retention has removed the start of the log, stop D and rebuild it from
     the new leader with `vtopctl node repair ... --seal-tail`, as on that
     page. **If no new leader appears within a few lease lifetimes of the
     record, restart the old leader with the new set at once** and do not wait
     for D. It has every acknowledged record. It leads and fills D if enough of
     the others are up: from two replicas to three, its follower from before
     the change; from three to four, one other replica that answered the last
     promotion before the record (`vtopctl meta transitions` lists them) and
     any third one, which may be D. If they are not up, bring them back. From two
     replicas to three this is likely under load: the old leader then holds
     records the follower has not received, the follower cannot win without
     D's vote, and an empty D has none there. From three to four it can happen
     if a replica did not answer the last promotion before the record, because
     it was down or its disk was full. **To replace a member that is down or lost its disk, remove it
     first and add D after that.** The change starts an election, and an empty
     D may not count in it: never when the new set has an odd size, and in an
     even one only beside enough old members that are up and hold records. If
     too few are, the range has no leader, and the change cannot be undone
     until it has one. If the old member has to stay in the set, repair D from
     the leader before you start D for the first time. Restarting the old
     leader before the record would leave no node matching the record, and the range
     without a leader until it is made. **Between the follower restarts and
     the record, only the old leader matches the record**: if it fails in
     that window, nothing can take over until it returns or the record is
     made. Keep the window short - restart the followers and record the set
     in one sitting. **From one replica to two there is no follower yet**, and
     D, being empty, cannot win: restart the old leader with the new set as
     soon as the record is made. It leads again and fills D.
  3. The next change is refused until the range has been led under the
     current set with its leader's whole log on a majority of it - checked
     from the promotion's recorded quorum. If a promotion happened while its
     leader was ahead of the replicas, wait until they have caught up, then
     restart the leader (an orderly stop releases its lease) so the next
     promotion proves it, and retry.
  Never jump two members at once - the command refuses it - and never
  change node configs without recording the change: a config that differs
  from the record leaves that node unable to lead. The node reports it as
  `vtop_broker_replica_set_mismatch` 1, which is normal while you work through
  these steps ([VtopReplicaSetMismatch](operate/runbooks.md#vtopreplicasetmismatch)).
- **Read what metadata recorded of each replica (from v0.14.0):** `vtopctl meta
  replica-positions --config meta-admin.yaml --topic-uuid T --range-uuid R`
  shows up to where each replica of the range once confirmed records, and up to
  where a majority did. It needs feature level 12 to have anything to show, and
  a leader of v0.14.0 or later with at least one follower. Elections use these
  positions, and a node that lacks records below the mark does not lead
  ([what the leaders reported](operate/lost-replica-disk.md#what-the-leaders-reported-from-v0140)).
- **Restore from DB backup:** restore Postgres PITR → verify object store →
  start the engine (recovery scan re-reconciles) → run the divergence checker.
- **Promote a range whose lineage cannot be proven (#636) - LAST RESORT,
  only after restore from backup is ruled out.** A range that holds records
  while none of its replicas has epoch history refuses every promotion with
  `lineage_unproven` (see the #577 costs above), by design: an answer whose
  history cannot be compared is a count of records whatever wrote them, and
  counting it could expose another leadership's records or drop
  acknowledged ones. A range whose only other replicas are empty is refused
  the same way (#727), and so is one in which too few other replicas hold as much as they
  once confirmed, unless every replica answers and none holds more than the
  candidate; first try to bring back a replica that holds records
  ([the steps](operate/lost-replica-disk.md#a-replica-that-comes-back-empty-from-v0123)).
  For a range of two replicas, where this usually loses nothing, see
  [a pair with one empty replica](operate/lost-replica-disk.md#a-pair-with-one-empty-replica).
  The override is an explicit, audited, single-use
  statement by an operator - the spirit of an unclean leader election, but
  never automatic, never a configuration default, and never more than one
  promotion:

  ```bash
  vtopctl node promote-unproven --meta-config meta-admin.yaml \
    --topic <topic-uuid> --range <range-uuid> --replica <node-uuid> \
    --operator "$USER" --i-accept-data-loss
  ```

  It records an attestation in metadata naming the replica whose log becomes
  the range's history, the operator, and the time. Only that replica, at its
  next promotion, counts the answers whose lineage is Unknown, and those of empty
  replicas and of replicas that are behind; metadata
  accepts that promotion's report only while the attestation is live and
  names its holder, records the attestation in the transition (`vtopctl
  meta transitions` lists it as `ATTESTED` with operator and time, and
  counts it under `attested`), and removes it in the same step, so a second
  promotion needs a new attestation. A newer attestation replaces an unused
  one; a promotion that proves its lineage without one retires it.
  What metadata knows is still checked. The log of the named replica must reach the
  boundary the answers prove and the last one that was published (the newest
  `boundary` in `vtopctl meta transitions`; one that ends below it is refused with
  `below_published`), and a majority must be at
  or below it (otherwise
  the refusal names the replica that holds more). From v0.14.0 at feature level 12 it is
  also refused with `below_published` if it ends below the mark of `vtopctl meta
  replica-positions`, or has another record there than the leader that reported the mark
  wrote. If those records are lost for good,
  [accept that](operate/lost-replica-disk.md#accept-that-acknowledged-records-are-lost-from-v0140).
  **Other losses are not refused.** If the leader that reported the mark had not written
  that record itself, a named replica with another epoch there leads. If the epoch of the
  mark is not known, or the replica has no epoch history, only the offsets are compared. In
  these cases, and for records acknowledged after the last report, the command can lose
  acknowledged records
  ([what is compared](operate/lost-replica-disk.md#what-the-leaders-reported-from-v0140)).
  Other replicas stand aside for the named one.

  **Which replica to name.** The one that led last: the holder of the last
  epoch that `vtopctl meta transitions` lists as `established`, if it still has
  the disk it led with. Skip a line that also says `ATTESTED`, unless the other
  replicas were rebuilt from that leader afterwards: it can lack acknowledged
  records. Any other holder there has them all, so naming it loses nothing, also while the
  others are refused because a replica is empty or behind (#727). Do not name another
  one because it has a higher offset, also when a refusal names it: an old
  leader can hold records that were never acknowledged, and lack others that
  were. If the last leader's disk is gone, see steps 1 and 2 of
  [the way back from a full epoch history](operate/runbooks.md#vtopjournalnearlyfull).
  One exception, from v0.13.4: the last leader's log says that it is
  `missing acknowledged records` and `has stopped serving the range`. Then it is the
  one that lacks them. Start the replica that the line says holds them, on the disk
  it had: it can usually lead without this command ([the leader itself lost
  records](operate/lost-replica-disk.md#the-leader-itself-lost-records)). If its
  promotion is refused for unproven lineage, that is the one to name. Only a node
  with `role: candidate` can lead. One with `role: follower` never asks for the lease,
  so give it the config of a candidate and start it again before you name it.

  **What it can lose.** Every record the named replica does not hold. That
  includes records only other replicas hold above its tail, and records
  other replicas hold at the SAME offsets with different content (an
  offset is a count, not an identity, and without epoch history nothing
  tells them apart). Records a producer was told were acknowledged can be
  among them. Once metadata records the promotion, the promoted replica's
  whole log becomes its epoch history, under the promotion's epoch, so it can
  prove its lineage at the next failover. If metadata recorded it but the
  answer was lost and that epoch ended first, the replica writes the history
  at its next verification instead, once it finds the record as the newest
  established promotion in the transition chain (the log says "answer was
  lost"); it does not serve on it, since the others still cannot prove their
  lineage. Repair every other replica from it
  so none keeps records that history does not contain, one stopped replica
  at a time:

  ```bash
  # stop the replica's data node first; repair refuses a live range
  vtopctl node repair --config node-client.yaml \
    --from <promoted replica> --into <a new, empty directory> \
    --fencing-epoch <the range's current epoch> --seal-tail \
    --meta-config meta-admin.yaml --topic <topic-uuid>
  # repair refuses a directory holding data it did not write, so point the
  # data node's data_dir at the new directory, then start the replica again
  ```

  (`--fencing-epoch` is the epoch metadata granted the promoted replica:
  `vtopctl meta transitions` shows it as the last `ATTESTED` line.) Expect
  `vtop_broker_promotions_attested_total` to have moved by one on the
  promoted replica's data node (it is a per-process counter, so a restart
  before the history was written counts it when it is), and alert on
  any increase.

  Needs metadata feature level 8: upgrade every metadata voter and every
  data node, then `vtopctl meta enable-features --level 8`. Level 8 sits
  above the data-node capability gate (level 7, #634), so the raise is
  refused, naming the nodes, until every live range member reports it
  supports 8 (`vtopctl meta node-versions`). Below level 8 the override is
  refused before anything is recorded, and says so.
- **A data node's disk is full: never delete segment files.** Leave every file
  in `data_dir` alone, above all `range-*`. They are the replica's copy of
  acknowledged records, and a replica that has forgotten records can help elect
  a leader that lacks them. To get space back, in this order:

  1. Grow the volume, or move whatever else lives on it.
  2. Lower `retention.max_total_bytes` in the node's config and restart the
     node. As writes continue it deletes its own oldest sealed segments, never
     one that holds uncommitted records. Consumers can no longer read what it
     removed. It needs some free space to do this, so on a completely full disk
     do step 1 first.
  3. Stop the node and rebuild the replica on a larger disk, as below.
- **A data node refuses to start because records are missing.** The error says
  either that `data_dir` "holds no segment files" beside a file that shows the
  range was opened there before, or that the log "ends at offset N" below what
  `committed-floor` recorded. Files were deleted or lost; no crash leaves a
  directory like that. The node stays down on purpose: started empty or short,
  it would count in elections as if it had never acknowledged those records, and
  the range could lose them on the replicas that still hold them.

  The same applies when files were deleted and the error is about "quarantined"
  files, or about a segment that begins where the one before it did not end.
  The files it names are what is left of the deleted segments. Do not delete
  them as well. If the error names `range.segment`, read the next point first.

  A node that also runs the metadata role stops as a whole when its range is
  refused, so its metadata voter is down until the replica is rebuilt. Take no
  other node down in the meantime.

  Do not delete the remaining files to get past the error, do not start the
  node on an empty directory, and do not put back an older copy of the
  directory: each makes the replica forget records without anyone noticing. See
  [A replica's disk was lost](operate/lost-replica-disk.md) for these cases. The
  node cannot detect them. Nor can it detect that every file of its oldest
  segments was deleted, because retention leaves the same directory. Such a node
  starts, and serves the range without those records if it becomes the leader.

  Rebuild it from the range's leader, with `--seal-tail`:

  ```bash
  # the node is already stopped; --into must be new and empty
  vtopctl node repair --config node-client.yaml \
    --from <the range's leader> --into <a new, empty directory> \
    --fencing-epoch <the range's current epoch> --seal-tail \
    --meta-config meta-admin.yaml --topic <topic-uuid>
  # then point the data node's data_dir at the new directory and start it
  ```

  With `--meta-config` and `--topic` the repair is refused if metadata does not
  record `--from` as the leader at that epoch, or if the epoch history it would
  install does not fit the recorded epochs and boundaries.

  Only the leader serves a repair; any other replica refuses it. The leader
  holds every acknowledged record, unless the range's `fencing_epoch` was ever
  raised in the configuration: then read
  [these steps](operate/upgrades.md#a-range-whose-epoch-was-raised-in-the-configuration)
  before you repair. `--seal-tail` makes the copy reach the
  leader's last record at that moment, so the rebuilt replica holds everything
  it had acknowledged before and that retention has not removed. Without it the
  copy stops at the last sealed segment, which can be short of that.

  If the error named a `committed-floor` offset, compare it with "tail begins at
  offset" in the output of the repair before you start the node. The copy must
  reach at least the offset in the error. If it does not, the leader lacks acknowledged records too: stop,
  and go on with "If records were already hidden" in
  [A replica's disk was lost](operate/lost-replica-disk.md#if-records-were-already-hidden).
  Keep the old directory until you have compared them. From v0.13.0 on,
  [`vtopctl segment compare`](operate/compare-replicas.md) does that, record by
  record.

  With no leader, wait for one before you repair: bring the other replicas back.
  If the range has a single replica, or no replica can lead, keep every
  directory as it is and recover the missing files themselves from the disk.

  If the repair itself is interrupted, or fails before it copies anything, run
  it again with the same `--into`. A node started on such a directory refuses to
  start. If the repair answers "was repaired already" and the node still refuses
  that directory, or if it answers "no repair copied anything", repair into
  another new, empty one.
- **A range whose first file is `range.segment` is refused after a restart.** The
  error names `range.segment` and says that a segment begins at one offset "but
  the previous one ended at" a lower one, or that the active segment does "but
  the last sealed one ended at" a lower one. Ranges that v0.1.0 or v0.2.0 created
  have a first segment with that name. In v0.3.1 to v0.13.1, retention took that
  segment out of the range and left its files on the disk. Later retentions
  removed the segments behind it, and the next start finds a gap. No record is
  missing then. But lost segments look the same on the disk, so the node does not
  decide it. From v0.13.2 on retention removes these files too, and no new range
  gets into this state.

  First start the replicas that are not refused. If the range then has a leader
  that runs, rebuild each refused replica from it as in the point above, one at a
  time. That is right in both cases, and the copy has the new file names. A leader
  that runs an older release still reads the range and can serve the repair, so do
  not restart it before the others are rebuilt.

  If no replica of the range runs, or it has only one, find out first whether
  records are lost. Move nothing before that.

  1. Did the range have `retention.max_total_bytes` while it ran v0.3.1 to v0.13.1?
     Go by the configuration of that time, not by today's. If it never had it, treat
     it as lost records, as in the point above. If you do not know, go on with
     step 3, and treat it as lost records unless that step finds them.
  2. Add up the sizes of `range.segment` and of all `range-*.segment`,
     `range-*.active` and `range-*.producers` files, and compare the sum with the
     bound of that time. If the sum is not above it, treat it as lost records:
     retention may have had no reason to remove anything. A sum above it proves
     nothing by itself.
  3. Look in the directories of all other replicas for segments that begin inside
     the gap. If one has them, its records are not lost. Bring that replica back
     first. Once the range has a leader, check that it holds these records, and
     rebuild the others from the leader, as in the point above.

  Only if none of these speaks for a loss, and only on a replica that is refused
  with this error, move `range.segment`, `range.manifest.json`, `range.index`,
  `range.commit` and `range.chunks`, those that exist, to another directory. Do not
  delete them, and move nothing else. Then the range opens and begins where the
  next segment does. On a replica that is not refused, `range.segment` can still
  hold records that are served: leave it there. If you are not sure, treat it as
  lost records.

  A cut of a replica's whole log could leave the same files, in v0.2.1 to v0.13.1
  and without any retention. The error then speaks of quarantined artifact bundles
  and `ConflictingLogSlot`. Rebuild that replica from the leader. Also rebuild a
  replica that opens, if you know that its log was once cut to offset 0 and it
  still has `range.segment`.
- **A data node refuses to start: "its tail was sealed without a successor".**
  The newest segment's files are gone. A node that stops while it closes one
  segment and opens the next leaves a `range.roll-intent` file and finishes the
  work at its next start, so without that file they were probably deleted. An
  older release leaves no such file, and then the directory looks the same in
  both cases. So it does after `vtop-node seal-active` on the newest segment.
  Rebuild it from the range's leader as above; that is always right.

  The error says so if there is a `range.roll-intent` file that does not help:

  - *damaged or from a newer release*: the file cannot be read. If the node ran
    a newer release before, start that release again; it can read the file.
  - *from another roll*: the file is not about the segment that the log ends
    with now. Segment files were deleted, or an older release ran here after the
    file was written.

  In both cases rebuild too. Do not delete the file to get past the error: the
  node refuses the directory without it as well.

  Only if you are sure that no file was deleted, you can keep the directory
  instead, for example when the range has a single replica. With the node
  stopped, this adds the missing segment and keeps every record:

  ```bash
  # give the value the node's config already has
  vtopctl node reconfigure-range --data-dir <data_dir> \
    --max-segment-records <max_segment_records>
  ```
- **A data node refuses to start: a file in `data_dir` could not be read.** The
  error names the file and what the disk answered, for example `Input/output
  error`. It does not say that the file is damaged, and no acknowledged record
  was changed. A candidate reads these files at each change of role too, so it
  can also stop with this error while it runs. Start the node again. If the same
  file fails again, look at the disk; if the disk is bad, rebuild the replica on
  another one from the range's leader as above. Do not delete the file: it may
  say where acknowledged records end, which records an unfinished cut has still
  to remove, or that the epoch history is broken.
- **Reconcile state store vs object storage:** list `SOURCE_COMMITTED` rows and
  confirm each object+manifest exists; flag orphan objects (no row) and missing
  objects (row but no object) for remediation.
- **Rotate credentials (S3 / Kafka / DB):** update the secret in the secret manager
  → rolling-restart engines → confirm new connections succeed → revoke old creds.
- **Scale engine replicas [after fleet mode]:**
  `kubectl scale deploy/vtop-engine --replicas=N`, with `N ≤ active partition
  count` for the topic (§8.4); KEDA can automate within bounds.
- **Respond to a verification-failure alert:** check the failing backend (object
  store reachability, checksum mismatch), confirm `require_strong_verification`, and
  hold commits (the engine already refuses to commit unverified batches).

---

## 19. Known limitations (current code)
- **SINGLE-INSTANCE ONLY — enforced at startup (#66).** The engine takes an
  exclusive OS lock on its work directory and refuses to start beside another
  engine on the same host. The state store has an ownership claim
  (`claim_incomplete_batches`: an owner and a lease, #93) and, since #557, a
  **claim generation** that fences a stalled engine: every claim bumps it, and
  a writer that holds an older one is refused instead of overwriting the
  engine that took the row over. An engine writes only the rows it created or
  claimed, and keeps the generation while it can still write one (a FAILED
  batch keeps it until it is handed back for replay; a lost claim keeps it so
  the stalled writer stays refused); a write to a row it holds no generation
  for is refused, never made unchecked. The kept tokens of FAILED and
  lost-claim batches are bounded (65,536 per process, oldest dropped first):
  a FAILED batch whose token was dropped is refused its REPLAY_REQUIRED
  write, fail closed, and is handed back by the next recovery's claim
  instead. That makes a
  recovery *handover* safe at the ledger - between engines that all run a
  build with the fence: an older build neither bumps nor checks the
  generation, so drain older engines before relying on it. It does **not** make two engines
  safe to run side by side: sources are not divided between engines (two
  reading the same file, or the same Kafka partitions, archive the same ranges
  twice under distinct ledger rows); engine names must be unique per instance
  (a shared name can still reclaim another engine's live row and bump its
  generation; only the stale writer's later transitions are fenced, so two
  recoveries still contend for the same rows); and the lease is timed against
  the claimant's wall clock, so skew moves when a takeover happens — the fence
  bounds the damage, it does not remove the skew. The work-dir lock CANNOT see
  an engine on a different host pointed at the same Postgres; that
  configuration is unsupported and warned about at startup. Do not scale
  replicas.
- **Object keys are deterministic only for the same bytes** (#626) — a replay
  with the same batch boundaries reuses the stored object, in a later hour
  too (v0.10.0); one whose boundaries or bytes differ still writes a second
  object (no loss), and manifests stay per attempt. This narrows the gap against protocol
  §15.1 without closing it (ARCHITECTURE.md §13 item 3).
- **A replica's lost disk is covered only in part (cluster plane).** The guarantee for
  acknowledged records assumes each replica comes back with the storage it
  had synced. A replica started on a new, empty or restored disk, or a new
  member of a replica set, counts in an election at its own (low) offset and
  can let a shorter replica win, hiding acknowledged records. Found by reading
  the code and reproduced in a simulated-disk test on the unfixed code
  (#1078), not seen on real processes. Every release to v0.12.2
  is affected. From v0.12.3 a replica that holds nothing no longer counts
  once the range is known to have acknowledged records. From v0.13.4 neither does
  one that holds some of its records again (being refilled, repaired short, or
  restored from an older copy), while it holds less than metadata knows it held: what
  it answered with in the last election it took part in, or the boundary of that
  election, if that was less. Records it held above that are not covered.
  The steps that avoid it are in
  [A replica's disk was lost](operate/lost-replica-disk.md). A fix for the rest
  is planned.
- **Engine loop is single-process** — no horizontal scale until Kafka
  consumer-group fleet mode lands (Phase 5).
- **File/syslog HA is not solved without leases** — single-owner only.
- **UDP syslog cannot be made lossless** without durable spooling before VTOP.
- **Whole-file mode can cause memory spikes** — it loads the whole file into memory;
  size accordingly or keep large inputs line-oriented.
- **No engine Helm chart** — `helm/vtop` deploys the cluster plane, not the
  engine pipeline (§9).

---

# Part III — Roadmap & governance

## 20. Roadmap: phase model and details

Phases are dependency-ordered and independently shippable. Deterministic keys
(Phase 4) deliberately precede fleet mode (Phase 5): once several replicas can
replay each other's work, replays must stop producing duplicate objects.

```text
  Critical path:   0 ──► 1 ──► 2 ──► 3 ──► 4 ──► 5 ──► 7 ──► 10
                  base  trait  inv   PG   keys  fleet  k8s  review

  Parallel tracks: 0 ──► 6  observability & alerting (independent; most
                             valuable alongside Phase 5)
                   3 ──► 8  retention / backup / DR / security
                 3,7 ──► 9  file/syslog HA (optional, gated on §24.1)

  Status: 0–3 ✅ done · 6, 8 ◐ partial · 4, 5, 7, 9, 10 ⬜ not started
```

(True dependencies per phase are in the §21 table; the critical path shows
what blocks the Tier 2 fleet, not a claim that every phase blocks the next.)

### Phase 0 — Baseline hardening ✅ DONE
Made the single-node SQLite + Kafka + MinIO Compose deployment measurable and
reproducible: state machine documented, crash/replay tests, benchmark harness
(`benchmarks/`), duplicate-object behavior measured, strong verification
confirmed as the default.

### Phase 1 — Extract the `StateStore` trait ✅ DONE
Trait + SQLite impl in `crates/vtop-state`; engine holds `Box<dyn StateStore>`;
scheme factory. Pure refactor — no behavior change.

### Phase 2 — Centralize invariant + shared test battery ✅ DONE
Verify-before-commit guard moved into `vtop-core`; one implementation of the
invariant; backend-agnostic battery (`vtop-state/src/test_battery.rs`) green on
SQLite.

### Phase 3 — Postgres backend + DB constraints ✅ DONE
`PgStateStore` (PgPool, `$N` placeholders) behind `--features postgres`;
the shipped subset of §6.5 (state-enum CHECK + commit-rule invariant trigger +
state/source indexes — the UNIQUE range indexes remain §6.5's open gap);
bounded retry on SQLSTATE `40001`; battery green on Postgres. DDL is an explicit `vtopctl migrate` step under a
deployment identity; the live battery proves the runtime role cannot run DDL,
`DELETE`, or `TRUNCATE`. See [`POSTGRES_DEPLOYMENT.md`](POSTGRES_DEPLOYMENT.md).

### Phase 4 — Deterministic keys + idempotent retry 🟡 PARTIAL (#626)
- **Objective:** replaying a batch must resolve to the same object, so retry is
  idempotent at the archive layer and Object Lock is safe (§7). This also
  closes the implementation's one known conformance gap against the protocol
  draft, whose naming rule is a MUST
  ([`VTOP_PROTOCOL_DRAFT.md`](VTOP_PROTOCOL_DRAFT.md) §15.1: replay produces
  the same object key; §14: identical re-uploads SHOULD be idempotent).
- **Work:** deterministic / content-addressed object keys behind
  `VTOP_OBJECT_KEY_MODE=legacy|deterministic|content-addressed`; "existing
  verified object = success" on retry; record `version_id` when
  versioning/Object Lock is on.
- **Why before fleet mode:** rebalance-induced replays multiply duplicates
  across replicas otherwise.
- **Test plan:** replay the same batch; assert no duplicate object and no
  overwrite attempt against a locked bucket (MinIO Object Lock in Compose).
- **Exit criteria:** replay produces zero duplicate objects; retries never
  overwrite or delete a protected version.
- **Rollback:** as planned, `VTOP_OBJECT_KEY_MODE=legacy` (duplicates return; no loss). As shipped (#626) there is no toggle: roll back by running the previous release, which names every object per attempt again; archives with both kinds of key read the same.
- **Status (#626):** objects are named by source, range and content digest
  (`build_object_name`); an object already at the key is reused only after a
  strong verification, and anything else there is never overwritten (the
  batch falls back to its per-attempt key). There is no key-mode toggle: the
  attempt key is the fallback, not a mode. Under the Object Lock profile
  (#684) a reused object must still be locked, and a damaged object at the
  derived key is never written over (`crates/vtop-cli/tests/object_lock.rs`,
  against the mock store); the store's own behaviour, an overwrite that makes
  a new version and a locked version that survives a delete, is tested
  against the lab's MinIO in CI (the `s3 compat` job, which also runs it against the other servers nightly). A replay in a later
  hour is sealed at the instant its row recorded (#755), and a replay over a
  source that grew is rebuilt as first cut (#793, #796), so both reuse the
  object (v0.10.0). Not done: reproducing batch boundaries after a power
  loss, a stable partition hour for a row written before v0.10.0, and
  per-range manifests.
  See [ARCHITECTURE.md](ARCHITECTURE.md) §13 item 3.

### Phase 5 — Kafka consumer-group fleet mode ⬜ NOT STARTED
- **Objective:** N replicas split partitions safely (§8).
- **Work:** long-lived `subscribe()` + manual commit-after-verify behind
  `VTOP_KAFKA_GROUP_MODE=assign|subscribe`; revocation handling; poll/session/
  heartbeat tuning; **multi-writer recovery** in the state store
  (`SELECT … FOR UPDATE SKIP LOCKED` or `lease_owner`/`lease_until`, #93);
  the **UNIQUE source-range dedup indexes** (§6.5's open gap — requires
  promoting marker components out of the JSON columns); retire the
  single-instance restriction (#66) for subscribe mode; `VTOP_INSTANCE_ID`
  for stable member identity.
- **Test plan:** two replicas share a topic; kill one; assert rebalance, no
  double-commit, no commit-before-verify, and no double-recovery of the same
  incomplete batch.
- **Exit criteria:** replicas split partitions; killing one rebalances; replay
  is idempotent (needs Phase 4 for zero duplicates).
- **Rollback:** `VTOP_KAFKA_GROUP_MODE=assign` and one replica.

### Phase 6 — Observability & alerting ◐ PARTIAL
- **Done:** Prometheus metrics + readiness endpoint (`VTOP_METRICS_ADDR`,
  `vtop-observe`); structured per-stage events; `observability/` compose stack
  (Grafana, Loki, Mimir, Tempo, Alloy) with generated dashboards; OTLP trace
  export from the engine into that Tempo (#683); Grafana alert rules for the
  lab (retention loss, replication health, consumer-group eviction: #454,
  #561, #571).
- **Done (#720):** Prometheus alert rules (verification failures, replay-rate
  spike, lag growth, no commits in 30 minutes while data waits, and eight
  more),
  each unit-tested with promtool in CI and linked to a runbook section;
  documented SLOs ([operate/slos.md](operate/slos.md)).
- **Remaining:** metric coverage review
  (duplicate-object rate until Phase 4 lands, an engine-side consumer lag);
  wiring the rules to an Alertmanager is the
  deployment's.
- **Test plan:** force a verification failure and confirm the alert; load test
  and watch lag/replay panels.
- **Exit criteria:** operators see throughput, lag, replay, failures; alerts
  fire without manual dashboard-watching.
- **Rollback:** unset `VTOP_METRICS_ADDR` (no data-path impact).

### Phase 7 — Engine Kubernetes deployment ⬜ NOT STARTED
- **Objective:** deploy the engine fleet as an HA service. Note `helm/vtop`
  deploys the co-located *cluster* (vtop-node StatefulSet) — the engine needs
  its own chart (Deployment, not StatefulSet, once Phase 5 removes the
  single-instance restriction).
- **Work:** engine chart with secrets, ConfigMap, liveness/readiness (the
  readiness endpoint exists), resource limits, PDB, NetworkPolicy,
  rolling-upgrade runbook; optional KEDA ScaledObject bounded by partition
  count (§8.4).
- **Dependencies:** Phases 4–6.
- **Test plan:** rolling upgrade under load (no loss); pod-kill (auto-replace +
  rebalance); lag-based scaling within partition bounds.
- **Exit criteria:** rolling upgrade causes no data loss; failed pod
  auto-replaced; autoscale respects partition count.
- **Rollback:** Helm rollback to the previous revision.

### Phase 8 — Retention, backup/restore, DR, security baseline ◐ PARTIAL
- **Done:** ledger retention/pruning (#128; §6.6); least-privilege DB
  identities; hardened external-tool invocation; SBOM + cosign + `SHA256SUMS`
  in the release pipeline; `cargo-deny` in CI.
- **Remaining:** backup/restore runbook exercised end-to-end (Postgres PITR);
  object-store ↔ state-store divergence checker; scheduled DR drills with
  documented RPO/RTO; TLS-everywhere deployment profile; Object Lock/WORM
  retention profile (pairs with Phase 4); Vault/external-secrets integration;
  audit logging.
- **Test plan:** restore from backup into a clean environment; run the
  divergence checker; verify RPO/RTO targets.
- **Exit criteria:** ledger growth bounded by policy; restore tested; RPO/RTO
  documented; security baseline (§17) met.
- **Rollback:** disable pruning; restore from backup.

### Phase 9 — File/syslog HA (optional) ⬜ GATED on open decision §24.1
- **Objective:** distributed file/spool ownership via etcd/Consul leases with
  takeover from the durable state-store cursor (§9 Tier 3).
- **Work:** leases (`VTOP_ETCD_ENDPOINTS`, `VTOP_LEASE_TTL_SECONDS`,
  `VTOP_INSTANCE_ID`); `lease_owner`/`lease_until` takeover logic; fencing
  against split-brain; durable-spool requirement for syslog documented.
- **Test plan:** two replicas; kill the owner; assert ownership transfer with
  no gap and no uncontrolled duplication.
- **Exit criteria:** one owner per file/spool; failure transfers ownership
  safely.
- **Rollback:** pin file/syslog to a single replica (Tier 2 behavior).

### Phase 10 — Production readiness review ⬜ NOT STARTED
- **Objective:** go/no-go for the target tier. Architecture review, threat
  model, chaos + load + DR drill executed together, runbooks validated, §23
  checklist signed off, every open risk owned.
- **Mitigation for late surprises:** run this review incrementally as phases
  land, not only at the end — the cluster plane's v0.3.0 retrospective
  ("exercise the composition, not only the layers", [`ROADMAP.md`](ROADMAP.md))
  applies verbatim to the engine fleet.
- **Rollback:** a no-go keeps the system at its last validated tier.

---

## 21. Roadmap table

| Phase | Objective | Status | Pri | Depends on | Exit criteria | Rollback |
|---|---|---|---|---|---|---|
| 0 | Baseline hardening | ✅ done | P0 | — | reproducible baseline; crash semantics confirmed | stay on current build |
| 1 | `StateStore` trait | ✅ done | P0 | 0 | no behavior change; `sqlite://` works | revert refactor |
| 2 | Shared invariant tests | ✅ done | P0 | 1 | one invariant impl; battery green | keep SQLite path |
| 3 | Postgres backend | ✅ done | P1 | 2 | `postgres://` works; DB enforces invariant | switch to `sqlite://` (drain first) |
| 4 | Deterministic keys | 🟡 partial (#626) | P1 | 3 | no duplicate objects; Object Lock safe | previous release (no toggle shipped) |
| 5 | Kafka fleet mode | ⬜ | P1 | 4 | safe rebalance; no double-commit; no double-recovery | `assign` mode, 1 replica |
| 6 | Observability & alerting | ◐ partial | P1 | 0 | alerts fire; traces exported; SLOs documented | disable metrics endpoint |
| 7 | Engine k8s deployment | ⬜ | P1 | 4,5,6 | rolling upgrade w/o loss; bounded autoscale | Helm rollback |
| 8 | Retention / backup / DR / security | ◐ partial | P1 | 3 | restore tested; RPO/RTO documented; baseline met | disable pruning; restore backup |
| 9 | File/syslog HA | ⬜ optional | P2 | 3,7 | lease takeover, no gaps/duplication | pin source to one replica |
| 10 | Readiness review | ⬜ | P1 | target tier | documented go/no-go; risks owned | stay at last validated tier |

---

## 22. Risk register

| Risk | Impact | Mitigation | Phase | Status |
|---|---|---|---|---|
| Object Lock prevents overwrite-based retry | Retries fail / stuck batches | Deterministic keys + "existing verified = success" (#626); the engine writes and verifies the lock itself with `upload.object_lock` (#684) (§7.2) | 4 | mitigated (a reused object that is not locked as configured is replaced by a fresh locked object under the attempt key, #709) |
| Kafka rebalance during in-flight batch | Duplicate work / spurious revocation | Revocation handler; tune poll/session timeouts; cooperative rebalancing (§8.3) | 5 | open |
| Two engines over one store double-recover | Duplicate ingestion / double-commit | **Same host only:** the startup instance lock (#66) refuses it. **Cross-host over shared Postgres it cannot detect** — unsupported and warned at startup (§19). The ledger now fences a stalled engine (claim generation, #557) so a handover cannot be overwritten, but sources are still not divided between engines; open until Phase 5 | 5 | partially mitigated (same-host lock; ledger fence for handover) |
| State database unavailable | Engine cannot commit | Fails safe (stops committing); HA store; alerts | 3,6 | mitigated |
| Object uploaded but manifest upload failed | Batch stuck pre-VERIFIED | Retry manifest; verify existing object; bounded `retry_count` → FAILED | 0,3 | mitigated |
| Manifest uploaded but source-commit failed | Possible replay | Recovery retries commit; deterministic keys make replay idempotent | 4 | partially mitigated (duplicates until 4) |
| File cursor lost during backend switch | File reprocessing / duplicates | No tool moves the cursors: what is still at the source is archived again (§6.4) | — | open |
| Syslog UDP packet loss | Silent data loss | Ingest only from durable spool; document UDP limits (§9) | 9 | documented |
| KEDA scales beyond useful partition count | Wasted replicas, no throughput gain | Bound max replicas to partition count (§8.4) | 7 | open |
| State-store growth without retention | Ledger bloat, slow scans | Retention/pruning (#128); scheduled `vtopctl prune-ledger` on Postgres | 8 | **closed** |
| Distributed-SQL serialization retries (`40001`) | Latency spikes under contention | Bounded retry implemented; capacity-test under real write rate (§12) | 3 | mitigated (load test pending) |

---

## 23. Production-readiness checklist

Boxes are checked only for behavior that exists **and** is exercised by tests
or CI today. Deployment-time items (TLS profiles, IAM scoping) stay unchecked
until a real production environment applies them.

```text
Correctness & invariant
  [x] verify-before-commit enforced in core AND database (state-aware CHECKs)
  [x] crash before VERIFIED → replay; crash after VERIFIED/before COMMIT → safe
  [x] require_strong_verification defaults true
  [x] content-addressed object keys (#626, #688)
  [ ] batch boundaries reproduced after power loss; per-range manifests (Phase 4)
  [x] Object Lock behavior tested (retry never overwrites; #684)

State store
  [x] StateStore trait + shared test battery green on SQLite AND Postgres
  [x] retry-on-40001 implemented                                       (load test pending)
  [x] state-enum CHECK + commit-rule invariant trigger + state/source indexes
  [ ] UNIQUE source-range dedup indexes (markers are JSON columns today) (Phase 5)
  [x] runtime role denied DDL/DELETE/TRUNCATE; migrate/prune identities split
  [x] retention/pruning policy (engine.ledger_retention_days, #128)
  [ ] multi-writer recovery (FOR UPDATE SKIP LOCKED or leases)         (Phase 5)

Kafka / scaling
  [x] Kafka auto-commit disabled; commit only after VERIFIED
  [ ] consumer-group (subscribe) mode with revocation handling         (Phase 5)
  [ ] KEDA min/max replicas bounded by partition count                 (Phase 7)

Object storage
  [ ] distributed MinIO / S3; Object Lock policy; retention configured (deploy-time)

Operability
  [x] Prometheus metrics endpoint + readiness probe (VTOP_METRICS_ADDR)
  [x] dashboards defined (observability/ stack)
  [x] Prometheus alert rules, unit-tested, with runbooks (#720)       (Phase 6)
  [ ] Alertmanager routing wired (deployment-side)                    (Phase 6)
  [x] OpenTelemetry traces exported (opt-in, OTEL_EXPORTER_OTLP_ENDPOINT)
  [ ] engine k8s chart: probes, limits, PDB, NetworkPolicy, runbook    (Phase 7)

Security
  [x] secrets referenced via env/file, never serialized in config
  [x] remote Postgres requires sslmode=verify-full
  [x] SBOM + cosign signatures + SHA256SUMS in releases; cargo-deny in CI
  [ ] TLS for Kafka, DB, object store, metrics in the deployed profile (deploy-time)
  [ ] least-privilege IAM; per-env/per-tenant credentials              (deploy-time)

Resilience / DR
  [x] crash/replay tests passing in CI
  [ ] backup/restore exercised; reconciliation/divergence checker      (Phase 8)
  [ ] DR runbook approved; RPO/RTO documented                          (Phase 8)
  [ ] risk register reviewed; each open risk has an owner              (Phase 10)
```

---

## 24. Open decisions requiring human approval

1. **Primary ingress:** Kafka-only (stop at Tier 2) **or** file/syslog at scale
   (Tier 3 + etcd, Phase 9)? Gates whether Phase 9 exists at all.
2. **Store choice:** PostgreSQL + Patroni vs Yugabyte/Cockroach (§12) —
   familiar ops + low latency vs self-healing DB HA. The backend works against
   any of them; this is now purely an operational decision.
3. **Object-key scheme:** deterministic vs content-addressed (Phase 4)?
   Required either way for idempotency + Object Lock safety; content-addressed
   changes the object layout downstream consumers see.
4. **Compliance:** is Object Lock / WORM mandatory (audit/regulatory)? If yes it
   becomes baseline, not optional, and Phase 4 + the WORM profile move earlier.
5. **State-write latency target & RPO/RTO:** drives store choice, retry tuning,
   and backup design.
6. **Scope/timeline:** which target tier (1, 2, or 3) is in scope for the first
   production engine release? Tier 1 is available today; Tier 2 needs
   Phases 4–7.

---

## 25. Relationship to the cluster roadmap

The repository carries two HA efforts with different shapes:

- **The engine pipeline (this document):** HA by *fleet + shared ledger* —
  stateless-ish replicas coordinated by Kafka consumer groups over one
  Postgres-compatible store.
- **The VTOP cluster** ([`ROADMAP.md`](ROADMAP.md)): HA by *replication* —
  Raft metadata, lease-based range leadership, verified sealed-segment
  transfer and replica replacement (v0.1.0–v0.3.0, releases and limitations
  documented there).

They share infrastructure conventions (the observability stack, release
signing, live-chaos scenario style) but not phases; progress on one does not
tick boxes on the other. The one lesson that transfers directly is recorded in
the cluster's v0.3.0 retrospective and adopted in Phase 10 here: **exercise
the composition, not only the layers** — every fleet-mode milestone must be
proven by a scenario that drives real processes, not only by unit coverage.

---

## 26. TL;DR

- **One** durable Postgres-compatible store; **no Redis**; etcd only for distributed
  file/syslog.
- The **`StateStore` abstraction is built and shipped**: SQLite ↔ Postgres ↔
  Yugabyte/Cockroach is now a **config-string** choice (§6, §12), with the
  invariant enforced in core logic **and** database constraints, and
  retry-on-`40001` in place. **Tier 1 (single engine + Postgres) is deployable
  today from the container image (v0.11.0 or later) or a `--features postgres`
  source build** (the release binaries don't enable the feature).
- **Two current-behavior caveats the design must still fix for fleet HA:**
  (a) object keys are **deterministic only for the same bytes** (#626) → a replay
  that could not be rebuilt as first cut still makes **duplicates**; replays
  reproduce their boundaries since v0.10.0, and protocol §15.1 is met for
  objects whenever the ledger row survives.
  (b) the engine is **single-instance by design** until Kafka consumer-group
  fleet mode and multi-writer recovery land (Phase 5).
- **VERIFIED is defined precisely (§4); strong content-derived verification is
  the default and production must not opt out.**
- File/syslog cursors live **only in the state store** → **migrate/drain** on
  backend switch (Kafka is broker-side and safe).
- **Correctness and backend portability are fully Docker-Compose-testable on one
  machine;** only true HA behavior needs multi-node Kubernetes.
- Execution state lives in Part III: phases (§20–21), risks (§22), the
  readiness checklist (§23), and the decisions that need a human call (§24).

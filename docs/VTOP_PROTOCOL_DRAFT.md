# VTOP Protocol Draft

**Verified Telemetry Object Protocol (VTOP)**

Status: Draft / proposed protocol
Version: 0.4 (reference implementation specification; 0.2 added the optional
keyed BLAKE3 manifest authenticator, §11.2 and §18; 0.3 makes a manifest's
`source_progress` span the whole batch, §11.2; 0.4 hashes and authenticates
the stored document in a canonical form and adds `verification_plan` and the
MAC key id, §11.2. The reference implementation reads `0.1` to `0.4` and
writes `0.4`, or `0.3` while the deprecated `manifest.write_version: "0.3"` is
set)

> This document describes a **proposed protocol** and accompanies a **reference implementation** ("VTOP Engine"). It is a draft for technical review and is part of an **invention-disclosure support package**. It does not describe a shipped standard.

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHOULD**, **SHOULD NOT**, and **MAY** in this document are to be interpreted as normative requirements describing conformant behavior of a VTOP implementation (in the spirit of RFC 2119 / RFC 8174).

---

## Table of contents

1. [Abstract](#1-abstract)
2. [Scope and goals](#2-scope-and-goals)
3. [Terminology](#3-terminology)
4. [Conformance language](#4-conformance-language)
5. [Reference model and actors](#5-reference-model-and-actors)
6. [Source adapter contract](#6-source-adapter-contract)
7. [Progress markers](#7-progress-markers)
8. [Batch object](#8-batch-object)
9. [Compression](#9-compression)
10. [Checksum](#10-checksum)
11. [Manifest object](#11-manifest-object)
12. [State machine](#12-state-machine)
13. [Commit rule](#13-commit-rule)
14. [Replay and recovery rule](#14-replay-and-recovery-rule)
15. [Object and bucket naming](#15-object-and-bucket-naming)
16. [Partitioning](#16-partitioning)
17. [Verification semantics](#17-verification-semantics)
18. [Security considerations](#18-security-considerations)
19. [Conformance profiles](#19-conformance-profiles)
20. [Extensibility](#20-extensibility)
21. [References](#21-references)

> Anchor compatibility: the canonical commit rule is normatively defined in [§13 Commit rule](#13-commit-rule). The historical anchor [`#7-commit-rule`](#7-commit-rule) is preserved below for external links.

---

## 1. Abstract

VTOP defines a **replay-safe, manifest-driven** method for transferring telemetry data from one or more heterogeneous telemetry sources into S3-compatible object storage. Its central guarantee is a strict commit discipline: a source's read position is never advanced until the data derived from that position has been compressed into an immutable object, described by a cryptographically bound manifest, durably written to object storage, and independently verified there.

The proposed protocol unifies three otherwise unrelated notions of "where am I in this source" — a Kafka offset, a file byte offset, and a syslog spool offset — behind a single **source progress marker** abstraction, and subjects all of them to one commit rule. This yields deterministic replay, object-level chain of custody, and auditable archival across mixed telemetry feeds.

---

## 2. Scope and goals

### 2.1 In scope

The proposed protocol specifies:

- How telemetry is ingested from heterogeneous sources (Kafka topic partitions, files, and syslog spool files).
- How a uniform **source progress marker** abstracts each source's read position.
- How telemetry records are grouped into **adaptive batches** sealed by configurable thresholds.
- How sealed batches are compressed into immutable **telemetry objects**.
- How cryptographic checksums and bound **manifest objects** are generated.
- How objects and manifests are uploaded to, and verified in, object storage.
- The strict ordering rule that source progress **MUST NOT** be committed until uploaded objects and manifests are durably written and verified.
- How an implementation recovers and replays after a crash without data loss or double-commit.

### 2.2 Goals

| Goal | Description |
|------|-------------|
| Replay safety | No source position is advanced for data that is not durably stored and verified. |
| Cross-source uniformity | One commit model spans Kafka offsets, file byte offsets, and syslog spool offsets. |
| Auditability | Every object is described by a bound manifest recording integrity metadata and covered positions. |
| Chain of custody | The manifest binds the object's hash to the source progress markers it covers. |
| Backend independence | The object-storage backend is pluggable behind one verification contract. |
| Determinism | Object naming is deterministic so replay reproduces the same object key. |

### 2.3 Out of scope (non-goals)

VTOP does **not** define:

- The internal record schema of telemetry payloads.
- The choice of compression algorithm beyond requiring that one be declared.
- The object storage backend implementation beyond the verification contract.
- Transport security mechanisms (delegated to the underlying source/storage transports and to [SECURITY_MODEL.md](SECURITY_MODEL.md)).

---

## 3. Terminology

| Term | Definition |
|------|------------|
| **Telemetry source** | An origin of telemetry records: a Kafka topic partition, a file, or a syslog spool file. |
| **Source progress marker** | A durable position into a source: a Kafka offset, a file byte offset, or a syslog spool offset. |
| **Batch** | An ordered, bounded collection of telemetry records selected from a single source for transfer. |
| **Adaptive batch** | A batch whose sealing is governed by size, record-count, and/or time thresholds, partition change, or explicit flush. |
| **Telemetry object** | A compressed, immutable representation of a sealed batch, written to object storage. |
| **Manifest** | A structured document describing a telemetry object, its integrity metadata, and the source progress markers it covers. |
| **Format** | The detected or declared payload encoding of a batch (e.g. CEF, LEEF, JSON, JSONL, syslog, raw). |
| **Verification** | Confirmation that a durably stored object/manifest matches its declared checksum and metadata. |
| **Commit** | Advancing a source progress marker so that covered records will not be re-read in normal operation. |
| **Replay** | Re-reading source records from a previously committed or uncommitted progress marker after a failure. |
| **Backend** | A pluggable implementation of the upload/verification contract for an object-storage target. |

---

## 4. Conformance language

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHOULD**, **SHOULD NOT**, and **MAY** are normative. A **conformant implementation** is one that satisfies every **MUST**/**MUST NOT** requirement of [VTOP-Core](#191-vtop-core-minimum) and of any conformance profile it advertises (§19). An implementation **MUST NOT** advertise a profile it does not fully satisfy.

---

## 5. Reference model and actors

```
   Telemetry sources            VTOP engine                Object storage
  +----------------+      +----------------------+      +-----------------+
  | Kafka / File / | ---> | adapter -> batch ->  | ---> | telemetry obj   |
  | Syslog spool   |      | compress -> checksum |      | + bound manifest|
  +----------------+      | -> upload -> verify  |      +-----------------+
        ^                 | -> COMMIT (gated)    |              ^
        |                 +----------+-----------+              |
        |  commit only after VERIFIED |   verify against stored |
        +-----------------------------+-------------------------+
```

Actors:

| Actor | Role |
|-------|------|
| **Source adapter** | Reads records and emits them with progress markers; never self-commits. |
| **Batching layer** | Accumulates records into a single-source batch and seals adaptively. |
| **Object pipeline** | Compresses, checksums, and uploads the object and manifest. |
| **Verifier** | Confirms the stored object and manifest match expected integrity metadata. |
| **Commit controller** | Advances the source progress marker only after verification. |
| **State store** | Durably journals state transitions for recovery. |
| **Upload backend** | Stores and verifies objects in an object-storage target. |

---

## 6. Source adapter contract

A VTOP source adapter abstracts a telemetry source behind a uniform interface. A conformant source adapter:

- **MUST** expose telemetry records together with an associated source progress marker.
- **MUST** support reading forward from a given source progress marker.
- **MUST NOT** advance (commit) a source progress marker on its own; commit is driven exclusively by the engine after verification (see §13).
- **MUST** support idempotent re-reads from an uncommitted marker (replay safety).
- **SHOULD** expose source identity metadata (tenant, source name, format) for object naming and partitioning.
- **MAY** support backpressure signaling to the batching layer.

Defined source adapter types:

| Adapter | Progress marker | Notes |
|---------|-----------------|-------|
| **Kafka source** | Kafka offset per topic partition | Auto-commit **MUST** be disabled; one batch = one topic + one partition + one offset range. **MAY** support topic include/exclude filtering and TLS/SASL. |
| **File source** | Byte offset into the file | **SHOULD** track path, inode, size, and mtime; **MAY** support line-oriented and whole-file (binary/compressed-source) reads. A partial trailing line **MUST NOT** be committed. |
| **Syslog spool source** | Spool offset (spool_id + byte range) | Treats rsyslog/syslog-ng spool files as append-only; external collectors own delivery, VTOP owns batching through commit. |

---

## 7. Progress markers

A **source progress marker** is the unit bound to objects and gated by the commit rule. It is source-agnostic at the protocol level and concrete at the adapter level:

| Source | Marker components |
|--------|-------------------|
| Kafka | topic, partition, start_offset, end_offset, consumer_group |
| File | path, inode, start byte offset, end byte offset (size/mtime as context) |
| Syslog spool | spool_id, start byte offset, end byte offset |

A conformant implementation:

- **MUST** treat the marker as the authoritative record of which source positions a batch covers.
- **MUST** record both the start and end marker of the range a batch covers.
- **MUST NOT** advance a marker except through the commit rule (§13).
- **MUST** preserve enough marker context to re-read an uncommitted range after a crash.

---

## 8. Batch object

A batch is the unit of transfer. A conformant implementation:

- **MUST** assign each batch a unique `batch_id`.
- **MUST** seal a batch before compression; a sealed batch is immutable.
- **MUST** record the source progress markers covered by the batch (start and end positions).
- **SHOULD** seal batches adaptively based on configurable thresholds.
- **MUST NOT** include records from more than one logical source in a single batch.

### 8.1 Adaptive sealing

A conformant implementation **SHOULD** seal a batch when **any** configured trigger fires:

| Trigger | Description |
|---------|-------------|
| `max_records` | Record count reaches the configured ceiling. |
| `max_bytes` | Accumulated uncompressed bytes reach the configured ceiling. |
| `max_batch_age_seconds` | The oldest buffered record reaches the configured age. |
| Partition change | The source partition/identity changes (forces a one-source-per-batch boundary). |
| Manual / shutdown flush | An operator or shutdown request forces a seal. |

An implementation **MAY** also seal earlier, for example what it found waiting when it started.

A sealed batch carries at minimum: `batch_id`, source identity, covered progress markers, record count, format, and uncompressed byte size.

### 8.2 Format

The batch **format** **MAY** be declared explicitly per stream or **MAY** be auto-detected per batch from content (see §20, "New format"). Different formats **MAY** flow through one engine simultaneously; an explicit declaration **MUST** override detection.

---

## 9. Compression

- A conformant implementation **MUST** declare the compression algorithm applied to each object.
- A conformant implementation **MUST** support at least one of: `gzip`, `zstd`, or `none`.
- The declared algorithm and its file extension **MUST** be recorded in the manifest (§11).
- Compression **MUST** be applied to the sealed batch to produce the immutable object bytes; the object checksum (§10) **MUST** be computed over the compressed bytes.

| Algorithm | Extension | Notes |
|-----------|-----------|-------|
| `gzip` | `.gz` | Broadly compatible. |
| `zstd` | `.zst` | Higher ratio / throughput tradeoffs. |
| `none` | *(none)* | Raw object; declared explicitly. |

---

## 10. Checksum

- A conformant implementation **MUST** compute a content checksum over the **compressed** telemetry object bytes, using one of: **SHA-256**, **BLAKE3**, or a **disabled** mode in which size-only verification is used.
- The selected checksum algorithm and value (or the explicit disabled indication, recorded as `object.checksum_algorithm: none`, §11.2) **MUST** be recorded in the manifest.
- Verification **MUST** compare the checksum (or size, in disabled mode) of the durably stored object against the manifest.
- An implementation **MUST NOT** transition to `VERIFIED` if the stored object fails the configured check.
- An implementation **MAY** additionally record an uncompressed-content checksum.

| Mode | Strength | Verification basis |
|------|----------|--------------------|
| `SHA-256` | Cryptographic | Stored object hash vs. manifest hash. |
| `BLAKE3` | Cryptographic | Stored object hash vs. manifest hash. |
| disabled (`none`) | Size-only | Stored object size vs. declared size (weaker; see §17). |

The manifest additionally carries a reproducible **self-hash** for corruption
detection and MAY carry a keyed authenticator for tamper detection (§11.2).

---

## 11. Manifest object

A manifest is a structured JSON document bound to exactly one telemetry object.

### 11.1 Required and optional fields

A conformant manifest:

- **MUST** include the `batch_id`.
- **MUST** include source identity (tenant, source, format).
- **MUST** include the covered source progress markers (start and end).
- **MUST** include the telemetry object's storage location (bucket, key/URI).
- **MUST** include the telemetry object's integrity metadata: checksum algorithm, checksum value (or disabled indicator), and compressed byte size; **SHOULD** include the uncompressed byte size.
- **MUST** include the compression algorithm (the file extension follows deterministically from it per the §9 table and need not be a separate field).
- **MUST** include a creation timestamp.
- **MUST NOT** include credentials, secrets, or authentication material (§18).
- **SHOULD** include retention/partitioning metadata to support archival policies.
- **MAY** include `manifest.mac`, a keyed BLAKE3 authenticator.
- **MAY** include a future public-key signature when signing is enabled.

### 11.2 Field reference

| Field | Type | Requirement | Description |
|-------|------|-------------|-------------|
| `protocol` | string | MUST | Constant `"VTOP"`. |
| `version` | string | MUST | Protocol version (e.g. `"0.3"`). See the `source_progress` note below for what `0.3` changed, and "Writing `0.4`" for what `0.4` adds. |
| `batch_id` | string | MUST | Unique batch identifier. |
| `tenant` | string | MUST | Tenant/source-owner identity. |
| `source_type` | enum | MUST | `kafka` \| `file` \| `syslog_spool`. |
| `source_name` | string | MUST | Logical source name. |
| `format` | string | MUST | Detected/declared format (cef, leef, json, jsonl, syslog, raw, …). |
| `compression` | enum | MUST | `gzip` \| `zstd` \| `none`. |
| `record_count` | integer | MUST | Records in the batch. |
| `source_progress` | object | MUST | Marker range (start/end) for the source type. |
| `object.uri` | string | MUST | Object storage URI/key. |
| `object.size_bytes` | integer | MUST | Compressed object size. |
| `object.uncompressed_bytes` | integer | SHOULD | Uncompressed size. |
| `object.checksum_algorithm` | enum | MUST | `sha256` \| `blake3` \| `none` (checksum disabled). |
| `object.checksum` | string | MUST* | Hash value; required unless checksum disabled. (Legacy spelling: `object.sha256`.) |
| `created_at` | string (RFC 3339) | MUST | Manifest creation time. |
| `manifest.uri` | string | MUST | Manifest storage URI/key. |
| `manifest.sha256` (self-hash) | string | MUST | Reproducible SHA-256 computed with both embedded hash/MAC values blanked. |
| `manifest.mac` | string | MAY | 32-byte keyed BLAKE3 authenticator (lowercase hex), computed over the same canonical bytes. |
| `manifest.mac_key_id` | string | `0.4` with a keyring: MUST; earlier: MUST NOT | The id of the key that computed `manifest.mac` (#685): 1 to 64 characters from `[A-Za-z0-9._-]`. Not blanked for the hash, so the self-hash and the MAC both cover it. Absent: the manifest is verified with the reader's key marked `legacy`. See "Key ids" below. |
| `state` | enum | SHOULD | Lifecycle state at manifest-write time (`manifest_uploaded`). |
| `verification_status` | enum | SHOULD | Status at manifest-write time, so always `not_verified`. **Deprecated** in favour of `verification_plan` plus the ledger or a verification receipt (§11.3); still written in `0.4` because v0.8.0 readers require it. |
| `verification_plan` | object | `0.4` writer: MUST; earlier: MUST NOT | How the object will be verified, as configured when the manifest was written (`0.4`, #671). `method` and `require_strong` below. A `0.4` reader does not require it (a `0.4` document without it still verifies), and refuses a malformed one as a malformed document. |
| `verification_plan.method` | string | MUST | `store_checksum`, `read_back` or `size_only`: the method for the configured backend and the object's `checksum_algorithm`, the same value `vtopctl validate --print-effective` and the startup log print. A reader accepts any string. |
| `verification_plan.require_strong` | boolean | MUST | `upload.require_strong_verification` when the manifest was written. |
| `partition` / retention metadata | object | SHOULD | Time/retention partitioning context. |
| `signature` | string | MAY | Manifest signature when signing enabled. |

The manifest binds the object's hash to the source progress markers. The
unkeyed **self-hash** is reproducible and detects corruption, but it does not
prove authenticity because anyone who can rewrite the document can recompute
it. When `manifest.mac` is required by local policy, changing any bound field
without the secret key fails authentication. A shared-key MAC does not provide
public verifiability or non-repudiation.

**Reading a manifest: version first (#671).** A reader checks `protocol`
(`"VTOP"`) and `version` before it decodes any other field or computes any
digest, and picks the hash scheme from the version:

| `version` | Self-hash and MAC input |
|---|---|
| `0.1`, `0.2`, `0.3` | Legacy: the manifest decoded into the fields that release knows, both embedded values blanked, re-serialized as compact JSON in struct order. Unchanged, so every archived manifest verifies as before. A field that release does not know is dropped before hashing. |
| `0.4` | Canonical: the **stored** document, with `manifest.sha256` set to `""` and `manifest.mac` set to `""` where that key is present (an absent MAC stays absent), object keys sorted at every depth, serialized as compact JSON. Fields the reader does not know stay in, so they are authenticated too. |
| anything newer | Reported as a manifest that **claims a version this build cannot authenticate**, never as corrupt or tampered, and acted on only when its bytes are proven to be the writer's (below). |

The `0.4` canonical form is sorted-key compact JSON as `serde_json` writes it:
array order and every value are significant, strings are re-escaped minimally,
and an integer is written in decimal. It is not full RFC 8785 (JCS). Some
inputs are refused as malformed, because their canonical bytes would not pin
down what the document says:

- a **duplicate key** in any object, since parsers disagree on which one wins;
- a **number that is not an integer** in the signed or unsigned 64-bit range:
  a fraction, an exponent, or an integer beyond that range. It would be
  re-encoded as a float, so different stored numbers could share one hash;
- **`-0`**. It is not the integer `0`, and two stored forms would share one
  canonical form.

A `0.4` writer stays within these rules. In every version, a second
`protocol` or `version` key at the top level is malformed.

**Writing `0.4` (#671 release B, the default from v0.12.0, #743).** An
engine writes `0.4` unless `manifest.write_version: "0.3"` is set (deprecated
from v0.12.0; any other value is refused when the config loads, naming
`"0.3"` and `"0.4"`). Before v0.12.0 it wrote `0.3` unless `"0.4"` was set. A
`0.4` manifest is the `0.3` document with `"version": "0.4"` and one more
object:

```json
"verification_plan": { "method": "read_back", "require_strong": true }
```

- **It is a plan, not an outcome.** The manifest is uploaded before
  verification and its digest is pinned (`manifest_version_id`), so it cannot
  record a result. The result is in the state-store ledger.
  `verification_status` stays `not_verified` and `state` stays
  `manifest_uploaded`.
- **`method`** is the method for the configured `upload.backend` and the
  object's `checksum_algorithm`. Native S3 may fall back from
  `store_checksum` to `read_back` for a multipart object, which is the same
  (strong) class. A backend with no known method fails the batch, naming the
  backend, rather than writing `unknown`. `checksum_algorithm` is not
  repeated in the plan: `object.checksum_algorithm` already records it.
- **The writer hashes and MACs the canonical form above** and stores the same
  document pretty-printed. Both parse to one document, so they have one
  canonical form, and the stored bytes verify on every reader of `0.4`.
- **A `0.1`-`0.3` manifest never carries `verification_plan`.** The legacy
  scheme drops fields its release does not know, so there the plan would be
  unauthenticated. A reader ignores one found in such a document, whatever
  its value, as an unknown key, exactly as a v0.8.0 reader does.
- **`0.3` output is unchanged** byte for byte when `manifest.write_version: "0.3"`
  is set.

**Key ids (#685).** A writer with several MAC keys signs with one, the
active key, and records its id in `manifest.mac_key_id`; the field sits next
to `manifest.mac` because they are read together.

- **`0.4` only.** A `0.1`-`0.3` reader hashes the decoded struct, so it would
  drop the id and report the manifest as tampered. A writer **MUST NOT**
  record an id in a `0.1`-`0.3` manifest, and a reader ignores one found
  there as an unknown key (as a v0.8.0 reader does) and verifies that
  manifest with its legacy key: no legacy hash covers the id, so it cannot
  choose the key.
- **Verify with the named key.** A reader **MUST** verify the MAC with the
  key whose id the manifest names, and **MUST NOT** try other keys. A
  manifest with no id is verified with the one key the reader marks
  `legacy`.
- **Outcomes.** A named id the reader holds: verified with it, and a
  mismatch is `MAC verification failed for key id "X"`. A named id the
  reader has tombstoned: unauthenticated, `it names key id "X", which is
  retired`. A named id the reader does not hold: unauthenticated, `it names
  key id "X", which is not in this keyring`. No id and no legacy key:
  unauthenticated, `it names no key id and no key ... is marked legacy`. No
  MAC where a key is configured: refused, as before. None of these is
  reported as a corrupt manifest: the bytes may be intact.
- **A reader with one key and no ids** (the `manifest_mac_key_env` setting)
  ignores the id and verifies with that key, as a v0.8.0 reader does. One
  key is not a search, and this keeps such a reader verifying, mid-rotation,
  what its key signed.
- **An id is a label, and storage is untrusted.** A reader quotes an id from
  a manifest escaped and bounded, and never uses it as a metric label.
- **Readers that predate key ids** (v0.8.0 and earlier) authenticate the id
  as an unknown `0.4` field and verify with their one key: they pass a
  manifest their key signed and fail any other. Every reader therefore runs a
  release that reads key ids before the active key changes.

**Version grammar.** A version is dotted digits, `MAJOR.MINOR` or
`MAJOR.MINOR.PATCH`, each part with no leading zero (`0` itself is fine). A
missing PATCH compares as `0`. Versions above the newest the reader knows
(`0.4` here), such as `0.5`, `0.4.1` or `1.0.0`, are **newer**. Anything else
is a **malformed** document: a missing `protocol` or `version`, a version that
is not a string, `00.5`, `0.4a`, an empty string, or a well-formed version
that is not newer and not one this reader knows (`0.0`, `0.4.0`, `0.3.1`).
The error type carries the difference.

**A newer version is a claim, not a fact.** The version is read before
anything is authenticated, so a storage tamperer can write `"version": "0.9"`
over a manifest. A reader acts on the claim only when the bytes are proven to
be what the batch's writer stored. Both of these must hold:

- they are the row's **pinned** immutable manifest version, which an
  overwrite of the key cannot change;
- they carry the batch id and the self-hash the ledger recorded.

Otherwise the manifest is unauthenticated, exactly as before (see
SECURITY_MODEL.md §8.2). The readers:

- **Recovery's re-check of a VERIFIED row** (`storage_still_verified`):
  - **A proven newer manifest** leaves the row VERIFIED, neither committed nor
    marked for replay. It is logged as an error and counted in
    `vtop_recovery_unsupported_manifest_total`, and an upgraded engine
    commits it later.
  - **Holding back:** like any uncommitted range, it holds back a VERIFIED
    range of the same source unit above it.
  - **Retiring:** once the unit has committed past it (proven as for any
    range retired under #567), it is retired as SUPERSEDED. That makes no
    source commit, and stops the row being claimed and downloaded at every
    restart.
  - **An unproven newer manifest** is unauthenticated: FAILED, then
    REPLAY_REQUIRED.
  - **Rows that never reached VERIFIED** are not re-checked. Such a row is
    re-read whatever its manifest says, as before.
  - **Duplicates:** the engine's next read of that source still starts at the
    committed point, below a held newer range, so its bytes are archived again
    (a duplicate, never a gap), as for any range recovery leaves uncommitted.
- **The in-run keyed read-back** of the manifest this engine just stored
  verifies it from the stored bytes by the same rules.
- **`vtopctl scrub`** reports a proven newer manifest as `unsupported_version`,
  and an unproven one as `unauthenticated`. Both are findings, because neither
  was checked. For `unsupported_version`, upgrade the scrub's binary and run
  it again.
- **`vtopctl verify-manifest`** has no ledger to bind the bytes to. It fails
  with "manifest URI claims version X, which this build cannot authenticate".

**Upgrade order.** The reader release (v0.8.0, release A in #671) reads
`0.1`-`0.4` and writes `0.3`, so engines before and after it can share a
ledger and an archive during a rolling upgrade. Release B (v0.10.0) writes
`0.4` when `manifest.write_version: "0.4"` is set, and v0.12.0 and later
write it unless `"0.3"` is set. When `0.4` is written, **every engine,
`vtopctl scrub`, auditor and other manifest consumer must run v0.8.0 or later
first**:
a v0.7.0 or earlier reader re-encodes a `0.4` manifest without the fields it
does not know, gets a different hash and reports it as tampered
(`verify-manifest` fails the self-hash and MAC, the scrub reports it, and
recovery replays the batch: duplicates, not loss). The engine cannot see which
releases read its archive, so setting the key is the operator's
acknowledgement, and the startup log says so (from v0.12.0, as a warning
naming `"0.3"` while the default applies). An engine before release B
ignores the `manifest:` section and keeps writing `0.3`, which is the safe
direction. Setting `"0.3"` again stops new `0.4` manifests; those already
written stay readable. The manifest is not part of the native protocol or the
Raft log, so the cluster upgrade procedure is unchanged. Downgrade remains
unsupported.

**`source_progress` spans the whole batch (version `0.3`, #622).** A batch is
often built from several reads of one source unit. Its `source_progress` names
the unit (and, for a file, the identity the last read saw) with the FIRST
read's start (`start_byte` / `start_offset`) and the LAST read's end, so the
range is exactly what the object holds, and the `batch_id` (and so the object
and manifest keys) carries the same range. One exception: when the first and
last reads do not name the same unit (another topic, partition or consumer
group; another path, spool or known inode - a batch that spans a rotation),
the manifest keeps the last read's own range, because the markers do not prove
what lies between. The engine seals a window at such a discontinuity, so this
is not expected, but where it happens the batch's start is only in the ledger's
`progress_start`, and the coverage audit reports the stretch as unproven.

Manifests of version `0.2` and earlier carry the last read's start instead:
for a batch of several reads the start is too high, and the batch's first
records lie below it. The reference implementation does not rewrite them: a
rewrite changes the self-hash the ledger recorded (`manifest_sha256`) and any
MAC, and an archive under Object Lock / WORM retention forbids it. An unsigned
manifest's self-hash can be recomputed by anyone who can write the object, so
this is a policy and storage constraint, not something the format enforces. An
audit of them **MUST** take a batch's start from the state-store ledger
(`progress_start` of the row with the manifest's `batch_id`) or, where that
row was pruned, from the prune digest that replaced it, not from the manifest;
their end is correct. The field's shape did not change, so every released
verifier verifies manifests of both versions.

> The manifest is written at the `MANIFEST_UPLOADED` step, before storage-side verification, so its embedded `state`/`verification_status` reflect that point in time and its hash stays stable. The authoritative post-verification state (`VERIFIED` → `SOURCE_COMMITTED`) lives in the state store. A `0.4` manifest also states the verification method it was written to expect (`verification_plan`), which is likewise true at write time. What verification found can be recorded in the archive too, in a separate verification receipt (§11.3).

### 11.3 Verification receipt (extension)

A manifest cannot record how its object was verified: it is stored, and its
digest pinned, before verification runs. A **verification receipt** is an
optional second object that records the outcome, written after the batch
reaches `VERIFIED` (#671 release B). The reference implementation writes one
when `manifest.verification_receipts: true` (off by default).

**Location.** `<batch_id>.receipt.json`, in the same bucket and prefix as
`<batch_id>.manifest.json`: the manifest's key with `.manifest.json` replaced
by `.receipt.json`. A reader that does not know about receipts never fetches
one, but a consumer that lists the prefix sees them.

**Fields.** Version `"1"`:

| Field | Type | Requirement | Description |
|---|---|---|---|
| `protocol` | string | MUST | Constant `"VTOP"`. |
| `receipt_version` | string | MUST | `"1"`. A reader reports a larger integer as a receipt **newer** than it reads, and anything else as malformed. |
| `batch_id` | string | MUST | The batch, as in its manifest and the ledger. |
| `manifest.uri` | string | MUST | The manifest's URI. |
| `manifest.sha256` | string | MUST | The manifest's own self-hash (`manifest.sha256`), as the ledger recorded it. The manifest's MAC covers that value, so a receipt cannot be moved to another manifest. |
| `manifest.version_id` | string | MAY | The manifest version the ledger pinned, when the store gave one. |
| `object.uri` | string | MUST | The object's URI. |
| `object.size_bytes` | integer | MUST | As in the manifest. |
| `object.checksum_algorithm` | string | MUST | As in the manifest. |
| `object.checksum` | string | MUST | As in the manifest (empty when checksums are disabled). |
| `object.version_id` | string | MAY | The object version the write returned. Absent for a reused object and for a receipt written by recovery. |
| `verification.class` | string | MUST | `strong` or `size_only`: the class the state store recorded with `VERIFIED`. |
| `verification.method` | string | MUST | The check the backend ran on the object: `store_checksum`, `read_back` or `size_only`, or `unspecified` when the backend did not say. Never guessed from the configuration: native S3 configured for `store_checksum` reads a multipart object back, and the receipt says `read_back`. A reader accepts any string. |
| `verified_at` | string (RFC 3339) | MUST | When verification passed, by the writer's clock. |
| `verified_by` | string | MUST | The writing engine's configured name. |
| `origin` | string | MUST | `engine` (written after the engine's own verification) or `recovery` (written by recovery after its re-check of a `VERIFIED` batch that had none). |
| `receipt.sha256` | string | MUST | The receipt's self-hash. |
| `receipt.mac` | string | MAY | Keyed BLAKE3 over the same input, with the manifest MAC key. |
| `receipt.mac_key_id` | string | MAY | The id of the key that computed `receipt.mac`, as for `manifest.mac_key_id` (§11.2, "Key ids"). |

The receipt **MUST NOT** carry record content, credentials, key material, or
a URI with a query string, fragment or user info.

**Hash and MAC.** Exactly the `0.4` manifest scheme (§11.2, "Reading a
manifest"), with the `receipt` object in place of the `manifest` object: the
**stored** document with `receipt.sha256` set to `""` and `receipt.mac` set
to `""` where present, object keys sorted at every depth, compact JSON; the
same refusals (duplicate keys, numbers that are not 64-bit integers, `-0`);
fields the reader does not know stay in and are authenticated. A reader
verifies the MAC with the key `receipt.mac_key_id` names, or its legacy key
when it names none, and never searches its keys; an unknown or retired key
is **unauthenticated**, not corrupt.

**What it is not.** The receipt is evidence about verification, not part of
the commit rule (§13): an implementation **MUST NOT** wait for it before
`SOURCE_COMMITTED`, and **MUST NOT** treat a missing receipt as a reason to
replay. The state store stays the authority for commit state. A receipt that
cannot be written is logged and counted; recovery writes the receipt of a
`VERIFIED` batch that has none, after looking first, so an existing receipt
is never replaced (under object lock a second write would be a second
version). A batch committed without one keeps none: a later re-read would be
a different statement, so an audit reports it missing rather than writing
one.

**Receipts recovery writes.** Recovery writes the receipt when its re-check
of a `VERIFIED` batch passes, before it decides to commit, as the engine
writes one before its own commit. Two consequences, both intended:

- the receipt's `class` is the one the state store recorded and its `method`
  is what the re-check ran, so a batch verified `strong` whose re-check could
  only confirm size (accepted under the size-only opt-out) reads
  `class: strong, method: size_only`;
- a batch recovery holds back, and that is later replayed instead of
  committed, keeps a receipt for a batch that never committed. Audits check
  committed batches only, so such a receipt is never reported; the state
  store says the batch was not committed.

A writer bounds each receipt write by its own deadline, so a store that
does not answer cannot hold a commit for long.

**Checking a receipt.** Against the state store's row for its batch: the
batch id, the manifest URI, digest and pinned version, the object URI, size
and digest, and the class. Any difference means the receipt is not this
batch's. The reference implementation's `vtopctl scrub` does this (§17.3).

---

## 12. State machine

Each batch progresses through a defined state machine. A conformant implementation **MUST** enforce these states and **MUST** reject illegal transitions.

States:

```
DISCOVERED → BATCHING → SEALED → COMPRESSED → CHECKSUMMED →
OBJECT_UPLOADED → MANIFEST_UPLOADED → VERIFIED → SOURCE_COMMITTED
```

plus the failure/recovery states `FAILED` and `REPLAY_REQUIRED` (`REPLAY_REQUIRED` is not terminal — it re-enters at `BATCHING`), and the terminal state `SUPERSEDED`.

Legal transitions (and **only** these) are permitted:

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

```
                 +--------------------------------------------------+
                 |                                                  |
 DISCOVERED -> BATCHING -> SEALED -> COMPRESSED -> CHECKSUMMED ->    |
 OBJECT_UPLOADED -> MANIFEST_UPLOADED -> VERIFIED -> SOURCE_COMMITTED|
        |  |  |  |  |  |  |  |                                      |
        +--+--+--+--+--+--+--+--> FAILED -> REPLAY_REQUIRED --------+
                                   (from ANY_STATE)  |        |
                                                     +--------+--> SUPERSEDED
```

`SOURCE_COMMITTED` and `SUPERSEDED` are the terminal states: no transition leaves either, not even to `FAILED`. "Any state" in `ANY_STATE → FAILED` means any non-terminal state.

`SUPERSEDED` retires a batch whose range was handed back to its source (`FAILED` or `REPLAY_REQUIRED`) and which the source has since committed past. An implementation:

- **MAY** move a batch to `SUPERSEDED` only when the committed progress of the batch's source unit (one partition under one consumer group; one file, by identity) is at or past the end of the batch's range, and the implementation's state shows that progress belongs to the same file (or partition) the batch was read from. A rewind to such a range re-reads nothing, because a rewind never goes below committed progress (§14).
- **SHOULD NOT** take committed progress for enough where the source can refuse to take a range back, as a file that cannot be opened does: progress then passes a range that nothing archived. It **SHOULD** look for committed batches that hold the range, and read again what they do not hold.
- **MUST NOT** advance any source progress marker in doing so. `SUPERSEDED` is not a commit, and it is not a path to `SOURCE_COMMITTED`: the only predecessor of `SOURCE_COMMITTED` is still `VERIFIED` (§13).
- **MUST NOT** treat a `SUPERSEDED` batch as evidence that its range was archived. Committed progress having passed a range does not prove that a committed range covers its bytes. A coverage audit **MUST** judge a `SUPERSEDED` range as it judges a `FAILED` one.
- **MAY** delete `SUPERSEDED` batches under the same retention rules as `SOURCE_COMMITTED` ones. A `SUPERSEDED` batch is never a restart position, so none has to be kept for that.

A conformant implementation **MUST** persist state transitions durably so that recovery after a crash is possible (§14).

---

<a name="7-commit-rule"></a>

## 13. Commit rule

This is the **core normative rule** of VTOP:

> **A source progress marker MUST NOT be committed until the telemetry object and its manifest have been durably written and verified in object storage.**

Concretely, a source progress marker **MUST NOT** transition to `SOURCE_COMMITTED` until **all** of the following have completed in order:

1. The batch is **sealed**.
2. A **compressed** telemetry object has been created.
3. The object **checksum** has been calculated (or size recorded, in disabled mode).
4. The object has been **uploaded** to object storage.
5. The **manifest** has been generated.
6. The manifest has been **uploaded** to object storage.
7. The uploaded **object** has been **verified**.
8. The uploaded **manifest** has been **verified**.
9. **Only then** is the source progress marker committed.

A conformant implementation **MUST NOT** commit source progress in any other order. `SOURCE_COMMITTED` **MUST NOT** be reachable unless `VERIFIED` is true.

> The historical anchor `#7-commit-rule` resolves to this section for backward compatibility with external links.

---

## 14. Replay and recovery rule

A conformant implementation:

- **MUST** persist batch state durably such that, after a crash, every batch can be classified as committed or not-yet-committed.
- **MUST** treat any batch that did not reach a terminal state (`SOURCE_COMMITTED` or `SUPERSEDED`) as eligible for recovery.
- On recovery, a batch whose range its source has already committed past (§12) **MAY** be moved to `SUPERSEDED` instead of being replayed, via `FAILED` if it is in neither `FAILED` nor `REPLAY_REQUIRED`. A `VERIFIED` batch is not eligible: its commit is retried as below.
- On recovery, a batch already in `VERIFIED` (object and manifest durably written and verified, but progress not yet committed) **MAY** complete by committing source progress (`VERIFIED → SOURCE_COMMITTED`); its object **MUST NOT** be discarded.
- On recovery, a batch in any state *before* `VERIFIED` **MUST** be transitioned to `FAILED` and then `REPLAY_REQUIRED`, and re-entered at `BATCHING`; its uncommitted source range **MUST** remain replayable.
- **MUST NOT** double-commit a source progress marker that was already committed.
- **MUST NOT** rewind a source unit for replay below its committed progress. The source does not replay below that point; a replay of a range that starts below it resumes at the committed progress. This does not mean the bytes below were archived: a range below committed progress that no committed range covers is a coverage hole (§12), which a coverage audit reports and replay does not repair.
- **MUST** be safe to re-run from the last committed source progress marker without data loss; re-uploaded objects with identical content **SHOULD** be idempotent (same `batch_id` and naming yields the same object key).

A mismatch between persisted state and the contents of object storage (e.g., an object exists but is not verified) **MUST** be resolved by re-verifying or re-uploading before any commit.

---

## 15. Object and bucket naming

### 15.1 Object key

Telemetry objects **MUST** be named using the following deterministic scheme:

```
s3://{bucket}/{prefix}/tenant={tenant}/source={source}/format={format}/year={yyyy}/month={mm}/day={dd}/hour={hh}/{batch_id}.{format}.{compression_ext}
```

The corresponding manifest **MUST** be stored at the same prefix:

```
s3://{bucket}/{prefix}/tenant={tenant}/source={source}/format={format}/year={yyyy}/month={mm}/day={dd}/hour={hh}/{batch_id}.manifest.json
```

- Time partition components (`year/month/day/hour`) **SHOULD** be derived from a consistent event-time or batch-seal-time policy declared by the implementation.
- `batch_id` **MUST** be unique within its partition prefix.
- The naming scheme **MUST** be deterministic so that replay produces the same object key for the same batch.

*Implementation note (reference engine, #626).* The object's file name is not
the `batch_id` but `vtop-[{engine}-]{source}-{range}[-i{inode}]-{digest}` (the
engine and inode only for file and spool ranges), where
`digest` is the first 32 hex digits of the object checksum: the same bytes of the same range
give the same key, and an object already at the key is reused only after it
verifies against the batch's full digest. The manifest keeps
`{batch_id}.manifest.json`, with a `batch_id` unique per attempt, so several
manifests can name one object. Since v0.10.0 a replay rebuilds the batch
it replays: its re-read stops at the range's recorded end, and it is sealed
at the instant the ledger recorded for it, so it gets the same key, which
closes this rule's gap for objects whenever the batch's ledger row survives.
What still gets another key: a range the source no longer holds as it was
cut (rewritten, truncated, removed by retention or compaction), a range over
4x the current batching limits, a row written before v0.10.0 (no recorded
instant), and a range whose row a power loss rolled back. Manifests stay per
attempt. Without a checksum, or when the backend cannot report an absent key,
the object is named by the `batch_id` as above. Under the reference engine's
S3 Object Lock profile (#684), an object at the key is reused only if it is
also still locked as configured (the configured mode, a date ahead, the legal
hold when configured); otherwise the batch is written as a new, locked object
named by the `batch_id`, and the object at the key is left untouched (#709). A
retention the store cannot report fails the batch rather than choosing either.

### 15.2 Per-format bucket templating

A conformant implementation **MAY** route objects to **per-format buckets** via a templated bucket name, for example `bucket: "telemetry-{format}"`. When bucket templating is used:

- The `{format}` (and other declared template fields) **MUST** be resolved deterministically.
- The implementation **MAY** create the target bucket on demand (see §18 for the least-privilege implications of `CreateBucket`).
- The manifest **MUST** record the fully resolved bucket and key; a fully-qualified `object.uri` of the form `s3://{bucket}/{key}` (§11.2) satisfies this.

---

## 16. Partitioning

The partition path is **observability/SIEM-aware but general-purpose** — it serves log analytics, observability, audit, and compliance archival, and is not tied to any single domain. The base partition fields are:

| Field | Source |
|-------|--------|
| `tenant` | Source identity. |
| `source` | Logical source name. |
| `format` | Detected/declared format. |
| `year` / `month` / `day` / `hour` | Consistent time policy. |

A conformant implementation **MAY** extend the partition path with additional declared fields such as `environment`, `facility`, `severity`, `retention_class`, `region`, or `site`. Partition components **MUST** be derived deterministically from declared policy so that replay reproduces the same path.

---

## 17. Verification semantics

### 17.1 Strong verification

When the configured checksum mode is cryptographic (`SHA-256` or `BLAKE3`), verification is **strong** only when the digest is computed from the stored body or by the storage service over that body. It **MUST** equal the manifest digest before `VERIFIED`. An uploader-written sidecar, ETag, or user-metadata digest **MUST NOT** be classified as strong.

### 17.2 Backend-limited verification

Some backends can confirm only object **existence and size**, not a content hash. Such verification is **backend-limited**: a conformant implementation **MUST** report it as backend-limited and **MUST NOT** represent it as cryptographic verification. Backend-limited verification still gates the commit rule, but provides only size/existence assurance.

VTOP Engine defaults to refusing backend-limited verification. Accepting it
requires an explicit compatibility/lab opt-out.

| Verification class | Basis | Strength |
|--------------------|-------|----------|
| Strong | Stored content hash == manifest hash (SHA-256/BLAKE3) | Cryptographic integrity. |
| Backend-limited | Stored object exists and size matches | Existence/size only. |
| Disabled checksum | Size-only by configuration | Weakest; explicit opt-in. |

### 17.3 Manifest verification

The stored **manifest** **MUST** also be verified before commit. The self-hash
**MUST** be reproducible. When manifest authentication is configured, the
stored bytes **MUST** contain a valid keyed MAC; a missing MAC **MUST NOT**
silently downgrade verification.

A reader **MUST** check `protocol` and `version` before verifying, select the
hash scheme from the version, and report a version newer than it supports as
such, never as a failed self-hash or MAC (§11.2, "Reading a manifest").
A writer of `0.4` **MUST** compute the self-hash and MAC over the canonical
form of the document it stores, and verifies those stored bytes the way a
reader will before the batch may reach `VERIFIED` (§11.2, "Writing `0.4`").

A reader with several MAC keys **MUST** verify a manifest with the key its
`manifest.mac_key_id` names, or with its legacy key when it names none, and
**MUST NOT** search its keys. A manifest naming a key the reader does not
hold, or a retired one, is unauthenticated, and is reported as that, not as
corrupt (§11.2, "Key ids").

A verification receipt (§11.3), where one is written, is not part of this
check and **MUST NOT** gate the commit. A reader that checks one verifies it
by the `0.4` scheme with the key it names, then binds it to the state
store's row: batch, manifest digest and version, object, and class.

---

## 18. Security considerations

- Credentials and secrets **MUST NOT** be embedded in manifests or telemetry objects.
- Credentials **MUST NOT** be written to logs.
- Transport to Kafka and to S3-compatible endpoints **SHOULD** be protected with TLS; Kafka authentication **SHOULD** support SASL/SCRAM and mTLS.
- Object storage permissions **SHOULD** follow least privilege; on-demand bucket creation (§15.2) has `CreateBucket` implications addressed in the security model.
- Implementations **SHOULD** support object immutability (e.g., object lock / WORM) where the backend allows it.
- Implementations **SHOULD** support manifest authentication. VTOP 0.2 supports
  a shared-key BLAKE3 MAC, and `0.4` names the key that computed it so keys
  can be rotated (§11.2, "Key ids"); public-key signatures remain a possible
  extension.
- Verification (§10, §17) protects against silent corruption but is not a substitute for transport security.

See the accompanying [SECURITY_MODEL.md](SECURITY_MODEL.md) for the full security model.

---

## 19. Conformance profiles

| Profile | Requirement |
|---------|-------------|
| **VTOP-Core** | Mandatory baseline. See §19.1. |
| **VTOP-Kafka** | Implements the Kafka source adapter with offset-based progress markers. |
| **VTOP-File** | Implements the file source adapter with byte-offset progress markers. |
| **VTOP-Syslog-Spool** | Implements the syslog spool source adapter with spool-offset progress markers. |
| **VTOP-S3** | Implements an S3-compatible upload backend with verification. |
| **VTOP-LocalFS** | Implements a local-filesystem upload backend (object tree on local storage) with verification, for testing/air-gapped operation. |

### 19.1 VTOP-Core (minimum)

A minimum **VTOP-Core** implementation **MUST** provide:

1. **Manifest generation** (§11).
2. **Checksum generation** (§10) — at least one of SHA-256, BLAKE3, or an explicit size-only/disabled mode.
3. **State-machine enforcement** (§12) with rejection of illegal transitions.
4. **Verification-before-commit rule** (§13).
5. **Replay-safe state persistence** (§14).

An implementation claiming a source profile (Kafka/File/Syslog-Spool) **MUST** also satisfy VTOP-Core. An implementation claiming VTOP-S3 or VTOP-LocalFS **MUST** verify both object and manifest before any source commit. A conformant implementation **MUST NOT** advertise a profile it does not fully satisfy.

---

## 20. Extensibility

VTOP is designed to be extended without changing its core guarantees:

| Extension point | Contract to satisfy |
|-----------------|---------------------|
| New source adapter | Implement the §6 source adapter contract (records + markers, forward reads, no self-commit, replayable). |
| New upload backend | Implement upload + verification (object and manifest) so the §13 commit rule holds; declare verification strength (§17). |
| New format | Provide declaration and/or per-batch detection; record the format in the manifest. |
| New checksum algorithm | Compute over compressed object bytes; record algorithm + value; preserve §17 strength reporting. |
| New partition field | Resolve deterministically from declared policy (§16). |

Adding any extension **MUST NOT** weaken the commit rule (§13) or the replay rule (§14).

---

## 21. References

- [ARCHITECTURE.md](ARCHITECTURE.md) — reference-implementation architecture and data-flow.
- [SECURITY_MODEL.md](SECURITY_MODEL.md) — security model and normative security rules.
- [INVENTION_DISCLOSURE_DRAFT.md](INVENTION_DISCLOSURE_DRAFT.md) — candidate-invention disclosure draft.
- [PRIOR_ART_SEARCH_PLAN.md](PRIOR_ART_SEARCH_PLAN.md) — prior-art search plan.
- Project [README](../README.md), the [quick start](getting-started/quickstart.md) (Docker lab) and [the CLI](reference/cli.md).

# Component status

Which parts of VTOP are production, preview or experimental, why, and which
criteria are still open. It is the component table criterion H2 of the
production-readiness bar (#714) asks for, and the scope decision of #740.

Decision status: CONFIRMED

> [!IMPORTANT]
> **The maintainer confirmed every label on this page on 2026-11-21**, with
> the proposed answer to each of D1 to D9 below, and re-decided one of them,
> D7 (the local directory backend, now `preview`), on 2026-12-09, from the
> code and CI as they stood that day. The other labels were derived from the
> code, CI and issues as they stood on 2026-11-20. A label is what the
> evidence supports, not a promise of support: VTOP is still a **prototype /
> reference implementation** until 1.0, as the
> [README](https://github.com/allamiro/vtop-engine#status-and-limits) and the
> [support policy](../SUPPORT.md) say. A label changes only in a commit that
> records the evidence for the change.

## What the labels mean

| Label | Meaning |
|---|---|
| **production** | In the 1.0 promise. Every criterion of #714 that applies to it is met, dated and linked from the release notes, so the *Open criteria* line says "none". |
| **preview** | Built, tested and meant to ship, but at least one criterion that applies to it is open, so it may still change in a minor release and is used with the source data retained and a scheduled scrub. |
| **experimental** | May change or be removed in any minor release, or is proven only in the lab or against one store. Outside every guarantee, as the [compatibility policy](compatibility.md#status-words) already says of its experimental formats. |

These labels say how much evidence a component has. They are not the status
words of the [format inventory](compatibility.md#inventory) (stable, evolving,
experimental), which say what a persisted or wire format promises; a format
can be stable while the component that writes it is still a preview.

The ladder in #714 allows no `production` label before 1.0. So the *Today*
column says what the evidence supports now (v0.11.0), and the *At 1.0* column
is the scope the maintainer is asked to commit to. A component is only
labelled `production` at 1.0 if the criteria in its *Open criteria* line are
met by then.

## The status table

<!-- status:begin -->

| Component | Today | At 1.0 | Decision |
|---|---|---|---|
| Archive engine core | preview | production | CONFIRMED |
| Kafka source | preview | production | CONFIRMED |
| File source | preview | production | CONFIRMED |
| Syslog spool source | preview | production | CONFIRMED |
| S3-compatible upload (`s3_native`) | preview | production | CONFIRMED |
| Local directory upload (`localfs`) | preview | preview | CONFIRMED |
| Command-line upload backends (`awscli`, `s3cmd`, `minio`) | experimental | experimental | CONFIRMED |
| SQLite state store | preview | production | CONFIRMED |
| PostgreSQL state store | preview | production | CONFIRMED |
| Manifests 0.1 to 0.3 | preview | production | CONFIRMED |
| Manifest 0.4 and MAC key rotation | preview | production | CONFIRMED |
| Verification, scrub and coverage audit | preview | production | CONFIRMED |
| S3 Object Lock profile | experimental | preview | CONFIRMED |
| Audit trail | preview | production | CONFIRMED |
| Prometheus metrics, alert rules and dashboards | preview | production | CONFIRMED |
| OpenTelemetry export | experimental | preview | CONFIRMED |
| Metadata plane (`vtop-meta`) | preview | preview | CONFIRMED |
| Data node (`vtop-node`) | preview | preview | CONFIRMED |
| Replicated broker (`vtop-broker`) | preview | preview | CONFIRMED |
| Kafka gateway | experimental | preview | CONFIRMED |
| Helm chart | preview | preview | CONFIRMED |

<!-- status:end -->

Not in the table because no code exists for them: the opt-in datagram egress
transport, engine fleet mode and an engine Helm chart. See
[Not built](#not-built).

What the proposal says in one paragraph: **1.0 is the archive engine and the
formats it writes.** The cluster plane (metadata plane, data node, broker) and
the Kafka gateway ship at 1.0 labelled preview, as #714 recommends, because
making them production needs the 7-day soak (A3, #727) and a green 24-hour
history-checker campaign (A4) for them. Today nothing is production, because
the quiet period (A1), the real-S3 evidence (B1) and a pilot (G1, #738) are
still open for the engine too. The engine's 72-hour soak (A3) passed on
v0.12.0-rc.3 (#726).

## What the maintainer decides

Each was a question on #740. The maintainer confirmed the proposed answer to
all nine on 2026-11-21; the other answer is kept for the record. D7 was
re-decided on 2026-12-09, once the conditions its other answer named were
met; its row says what changed.

| # | Decision | Confirmed answer | The other reasonable answer |
|---|---|---|---|
| D1 | What a label states | Two columns: what the evidence supports today, and the scope committed to at 1.0 | One column, the 1.0 target only, with "prototype" as the project-wide word until then |
| D2 | The 1.0 scope | The archive engine, its sources, upload, ledger, formats and operator surface. The cluster plane and the Kafka gateway are preview at 1.0 | Add the cluster plane to 1.0, which needs #727 and #728 and the external review (#730) for it |
| D3 | The Kafka gateway | `experimental` today, `preview` at 1.0. The compatibility policy already marks its advertised APIs `experimental` (inventory row 22) and #714 recommends `preview` | `preview` today, matching #714, once #751 lets a client follow a failover (it now does: live-chaos scenarios 27, 28 and 30 to 33, with release binaries and the chart's lease on one hosted runner; the label stays the maintainer's decision) |
| D4 | The cluster plane today | `preview`. Ten of the 24 data-safety bugs found by 2026-11-20 were in it, five of them on 2026-11-10 and 11, but it has deterministic crash sweeps and a live-chaos scenario suite (`scripts/live-chaos/scenarios/`) | `experimental` until the history checker (#728) exists |
| D5 | The syslog spool source | `preview` today and `production` at 1.0, if the crash sweep is extended to it | Treat it as preview at 1.0, since it has the thinnest evidence of the three sources |
| D6 | The PostgreSQL state store | `production` at 1.0, with a release asset or an image that enables the feature | `preview` at 1.0 if it stays a source build (`--features postgres`) |
| D7 | The local directory backend | `preview` since 2026-12-09, re-decided when its two conditions were met: each write is fsynced, renamed into place and its directory fsynced before it is reported done (PR #827), and a power-loss test checks that against a model of what the disk keeps (PR #869); see [its section](#local-directory-upload-localfs). From 2026-11-21 to 2026-12-09 it was `experimental`, because it copied and renamed with no `fsync` of the file or its directory and nothing tested power loss for it | Keep it `experimental`, or document it as a lab and air-gapped convenience |
| D8 | The S3 Object Lock profile | `experimental` today, `preview` at 1.0. It is proven against MinIO and four other S3 servers (the S3 compatibility matrix, #722) and in one AWS S3 run (v0.11.1), and a compliance-mode retention cannot be undone | `preview` now, with the AWS result (B1, #722) as the exit criterion |
| D9 | The datagram egress transport | Remove it from the 1.0 scope and the criteria. Nothing is built; the measured TCP path was kept (#483) | Keep it as a stated non-goal under #475 |

## Evidence per component

Every claim below was read from the repository, the CI workflows or an issue
on 2026-11-20; the *Open criteria* lines and the manifest rows were re-read
against the [release gate](release-gate.md) on 2026-12-08, and against the
code and the issues on 2026-12-09, and the data-safety counts and dates
against the register for v0.13.4 on 2027-01-02, A3's engine soak against #726 on
2026-12-21, what the lines say of B1 and B4 against the release gate on
2026-12-24, and of A2 on 2026-12-26. "Data-safety bugs" counts the rows of the
[data-safety register](data-safety-register.md): 24 labelled issues and 36 rows
found and fixed in pull requests, the four most recent found on 2027-01-01 (#1430, in
broker replication with the Kafka gateway, #1436, in the Kafka gateway, #1441, in broker replication, and
#1442, in the metadata Raft); before them, two found on 2026-12-31
(#1424, in the Kafka source, and #1426, in broker replication); before them, one
found on 2026-12-30 (#1401, in the metadata Raft); before it, two
found on 2026-12-29 (#1387, in the syslog
spool source, and #1389, in the engine, the file source and the syslog spool source); before them, one
found on 2026-12-28 (#1383, in the syslog spool source) and four on 2026-12-27 (#1356, in the file and
syslog spool sources, #1360, in the syslog spool source, #1364, in the file source, and #1365, in
the data node); before them, two found on 2026-12-26 (#1253, in the segment log
and the metadata log, and #1320, in the file source); before them, nine found on 2026-12-25 (#1197, #1228 and #1233,
in the Kafka source, #1208, in the file source, #1212, in the local directory backend, and #1220, #1234,
#1239 and #1245, in broker replication); before them, three found on 2026-12-23 (#1175, #1187 and #1189, in the
Kafka source) and three on 2026-12-22 (#1091,
in promotion, and #1134, in the engine's restart position, each fixed in part,
and #1142, in broker replication and promotion);
before them, #1030 on 2026-12-08 (in the file
source) and #937 and #957 on 2026-11-23. Every one is fixed, twenty-one in part, and the fixes of
#1228, #1233, #1234, #1320, #1364, #1365 and #1383 are in v0.13.0 and in no v0.12.x release, those of
#1424 and #1426 in v0.13.1, that of #1430 in v0.13.2, that of #1436 in v0.13.3, those of #1441 and #1442 in v0.13.4: with
#1441 a leader that has written anything since it lost the records still goes on
([known limitations](limitations.md)); with
#1426 a replica that filed a record wrongly under an earlier release keeps it so if its own committed
mark was already above that record ([known limitations](limitations.md)); with
#1424 an engine that is stopped while a partition waits can still begin at the end of its log
([known limitations](limitations.md)); with
#1401 the key of a metadata node is still a metadata node, and what an earlier release has stored in a log
is not repaired; with
#1389 lines that an earlier release skipped are not read again; with
#1387 a spool that was written over and is no shorter than any row of the ledger says is still taken
for the old one ([known limitations](limitations.md)); with
#1383 a spool that was made again is still taken for the old one where the filesystem does not say
when it was made ([known limitations](limitations.md)); with
#1365 two processes on one data directory are still possible from two machines, on a file
system without locks, on SMB, and with a process of an earlier release ([known limitations](limitations.md)); with
#1364 a file can still be deleted in three rare orders after it was written over in place, and in
one after a rename and a restart ([known limitations](limitations.md)); with
#1360 a spool can still lose lines if the ledger has nothing that shows that it was written over
([known limitations](limitations.md)); with
#1356 a range that an earlier release skipped is not read again by a later one; with
#1320 the file is no longer deleted, but what was written after the engine had read past it is
still not archived ([known limitations](limitations.md)); with
#1253 entries in an earlier file of the metadata log whose sync failed on an older release are
not covered; with
#1234 wrong records that an older leader's mark already covered are not found, except the last
one (for both, [known limitations](limitations.md)); with
#1245 what an earlier release filed under the wrong epoch stays until the
followers are rebuilt ([known limitations](limitations.md)); with
#1228 a topic that the group has no offset and the ledger no batch of still begins at the end of
its log ([known limitations](limitations.md)); with
#1212 a disk that is missing at an engine's first start is not noticed; with
#1208 a copy of a file that began again with the same bytes can still be resumed too high
([known limitations](limitations.md)); with
#1197 the engine can still take the new topic for the old one where the brokers do
not tell it ([known limitations](limitations.md)); with
#1091 a replica that holds some records again still counts in an election if it
holds as many as metadata knows it held ([known limitations](limitations.md)), and
with #1134 a PostgreSQL ledger that an earlier release wrote across a clock step
is found by a query, not read safely. #1142 is fixed unless a replica's disk was
replaced or restored from an older copy. A
component's are listed on its *Data-safety bugs*
line, and they hold its *Open criteria* open only through A1, the quiet period
counted from the most recent of them. An *Open criteria* line names only open
issues as `#N`, and a merged pull request it cites as `PR #N`. The criterion
IDs (A1, B1 and so on) are those of #714.

### Archive engine core

- **Why:** `preview` today because the commit rule is well covered but not yet shown over time, and shown on AWS S3 only in the compatibility run of v0.11.1 and in [38 short runs of v0.13.0](../benchmarks/cloud-evidence.md); `production` at 1.0 because it is the product.
- **Tests and CI:** `crates/vtop-core/tests/prop_state_machine.rs`; `tests/integration_replay.rs` and `integration_state_recovery.rs`; `crates/vtop-cli/tests/ledger_power_loss.rs`; the `e2e smoke` job over the full Compose lab; the `engine crash sweep` workflow, which kills the engine with `SIGKILL` at every failpoint against real Kafka, MinIO and SQLite (the commit-boundary points on pull requests, every point nightly); the `mutation testing (commit path)` gate over `state_machine.rs` and `replay.rs`; nightly fuzzing of the decoders; the 72-hour engine soak (`soak.yml`, `docs/SOAK_VALIDATION.md`: Kafka to the engine on a SQLite ledger to MinIO, with scheduled faults), which passed all 21 of its criteria on v0.12.0-rc.3 from 2026-12-11 to 2026-12-14 (#726).
- **Open criteria:** A1 (quiet period, counted from the register's most recent data-safety bug, found on 2027-01-01, in the register's last four rows, in the metadata Raft, in broker replication and in the Kafka gateway; the engine's own most recent, PR #1389, was found on 2026-12-29); a PostgreSQL ledger that a release to v0.12.6 wrote while the host's clock was set back can still resume too high (`limitations.md`); deterministic object naming is narrowed, not met (the cases that still write a second object are in `limitations.md`).
- **Data-safety bugs:** eight in the engine: #552, #622, #639 and #782 labelled, #891 and #924 found in pull requests, all fixed; #1134, a clock set back, and #1389, two contents of one file that both fail, found in pull requests, fixed in part. #1134 reaches all three sources, #1389 files and spools.
- **Docs:** README and `limitations.md` say prototype, list the narrowed naming rule and point to the register. They claim no more than this row.

### Kafka source

- **Why:** `preview`: tested nightly on every Apache Kafka line from 3.7 to 4.4 and on Redpanda, with TLS, SASL and mutual TLS listeners and on a three-broker cluster; `production` at 1.0 for the tested configurations the page names.
- **Tests and CI:** `crates/vtop-adapters/src/kafka_source.rs`; the live-broker suite `tests/integration_kafka_to_minio.rs` including the stale-commit and stall-recovery tests; `kafka matrix` nightly on every Apache Kafka line from 3.7 to 4.4, and on pull requests that change the Kafka path; `engine crash sweep` (Kafka is its source).
- **Open criteria:** A1, as for the engine (B2 is met: the nightly matrix has TLS and SASL listeners, mutual TLS on one `mtls` leg (PR #873) and Redpanda, and a three-broker cluster with a leader stopped mid-read); Kafka fleet mode (several engines in one group) is not built.
- **Data-safety bugs:** eleven: #614 and #623 labelled, #891, #1175, #1187, #1189 and #1233 found in pull requests, all fixed; #1134, #1197, #1228 and #1424 found in pull requests, fixed in part.
- **Docs:** `install/kafka.md` states exactly what is and is not tested.

### File source

- **Why:** `preview`: the source with the most data-safety bugs (fourteen register rows, six of them, #558, #578, #891, #1134, #1356 and #1389, shared with the spool source), all fixed but #1134, #1208, #1320, #1356, #1364 and #1389, which are fixed in part; the crash sweep reaches it (A2).
- **Tests and CI:** `crates/vtop-adapters/src/file_source.rs`, `file_source/follow.rs` and `continuity.rs`; `crates/vtop-cli/tests/renamed_unlisted.rs` (a renamed file, with the engine killed at each step, on SQLite and PostgreSQL); `tests/integration_file_to_minio.rs`; the `file source (macOS)` job; the e2e smoke. `delete_after_commit` is off by default and keeps a file whenever it cannot prove nothing else holds it.
- **Open criteria:** A1 (the quiet period, as for the engine; this source's most recent is that a failed batch of what a file held before could hide one of what it holds now, found on 2026-12-29; the source-side residuals are listed in `limitations.md`). The crash sweep's file leg, on SQLite, has no second fault and one batch in flight; two more, one of them for whole files, fail two batches in a store outage at the default width; B4 is partial there too, held by #741 (the platform nightly's three legs, macOS x86_64 included, ran green on 2026-12-23, but on a source build: the release archives are smoked only).
- **Data-safety bugs:** fourteen: #65, #558, #578, #619, #620 and #621 labelled, #891 and #1030 found in pull requests, all fixed; #1134, #1208, #1320, #1356, #1364 and #1389 found in pull requests, fixed in part.
- **Docs:** `limitations.md` and `ROADMAP.md` list the known residuals.

### Syslog spool source

- **Why:** `preview`: shares the file source's continuity code but has the thinnest evidence of the three sources.
- **Tests and CI:** `crates/vtop-adapters/src/syslog_spool_source.rs`; the e2e smoke archives a seeded spool. No live test delivers through rsyslog or syslog-ng. The engine crash sweep's `sqlite-spool` leg kills the engine at every failpoint on a spool source.
- **Open criteria:** a line whose time is RFC 3164 (no year or zone) gives the marker no time; A1, as for the file source. The crash sweep's spool leg, on SQLite, has no second fault and one batch in flight. Four more legs cover a store outage, a full disk, a PostgreSQL ledger, and two batches that fail in a store outage at the default width.
- **Data-safety bugs:** nine, six of them shared with the file source: #558 and #578 labelled, #891 found in a pull request, all fixed; #1134, #1356 and #1389 found in pull requests, fixed in part. The spool source alone: #1360, #1383 and #1387, found in pull requests, fixed in part.
- **Docs:** `README.md` and `when-to-use.md` describe it as reading spool files a collector has written, and say data lost before the spool is out of reach.

### S3-compatible upload (`s3_native`)

- **Why:** `preview`: the live tests run against MinIO and five other open-source servers, and against AWS S3 in one run, on v0.11.1, but multipart resume and a cleared retention are not shown against AWS (B1 is partial); `production` at 1.0 for the providers B1 names.
- **Tests and CI:** `crates/vtop-upload/src/s3_native.rs`; `crates/vtop-upload/tests` (`live_s3_verification`, `live_s3_multipart_resume`, `live_s3_object_lock`, `request_deadline`, `slow_link_deadline`, `transport_conformance`); the `minio integration` job against MinIO built from release 2025-09-07; the README's lossy-link and policed-uplink measurements.
- **Open criteria:** B1 (partial in the [release gate](release-gate.md), held by #741): the live tests run against RustFS, Garage, SeaweedFS, Versity and CloudServer beside MinIO with a generated compatibility table (PR #764, PR #837, PR #841), and against AWS S3 by hand, once per release: the only AWS run of these tests so far, on v0.11.1 (2026-11-23), passed every case it could run, with `store_checksum` verification for a single PUT and Object Lock enforced (`tests/s3-compat/results/aws.json`). Its multipart resume cases were not run there (their fault-injecting forwarder then needed a plain-HTTP endpoint); the forwarder now relays to AWS over verified TLS with the signed host unchanged, so they run at the next AWS leg, and until that run resume is proven on the lab's servers only.
- **Docs:** `limitations.md` says "any S3-compatible store"; ROADMAP says Object Lock behaviour on AWS is taken from its documentation.

### Local directory upload (`localfs`)

- **Why:** `preview` today and at 1.0, re-decided under D7 on 2026-12-09 (it was `experimental` before): each object and manifest is written to a staging name, fsynced and renamed into place, its checksum sidecar is written and fsynced at its final path, and then the directory is fsynced, along with any directory the write created, before the write is reported done (PR #827; the directory syncs are real on Unix, which every release target is, and a no-op elsewhere), so verification reads what a power loss would keep (`crates/vtop-upload/src/localfs_backend.rs`). A power-loss test checks it against a model of what the disk keeps (PR #869), since no CI runner can drop its page cache. Preview here means it is meant for local and air-gapped archives, used as every preview component is, with the source data retained and a scheduled scrub. It does not promise durability beyond what the filesystem and device give an `fsync`, support on a network or FUSE filesystem, immutability or retention (`upload.object_lock` is refused for it at config load), encryption by VTOP (`upload.server_side_encryption` is refused) or a resumable large write (each object is one file).
- **Tests and CI:** unit tests in `localfs_backend.rs`, among them the sync-order and failed-sync tests and the `power_loss` model tests (a new object survives once the put returns; a replaced one is old or new at every crash point; without the directory syncs the model loses the object); the restore drill (`scripts/restore-drill.sh`, the `restore drill (sqlite)` job) and the manifest and ledger compatibility scripts archive to it; the release workflow runs a file-to-local-directory round trip and a scrub on Debian 12, Ubuntu 22.04 and AlmaLinux 8.
- **Open criteria:** the power-loss test is a model, not a power cut on real hardware; no engine crash-sweep leg archives to it (its legs use MinIO); and the write cost of the syncs (PR #827) is not measured. `production` is not the 1.0 scope for it (D7).
- **Data-safety bugs:** one: #1212, an archive disk that is not mounted, found in a pull request, fixed in part.
- **Docs:** README: "for local or air-gapped storage"; `limitations.md`: "available", with the fsync order and the power-loss model test.

### Command-line upload backends (`awscli`, `s3cmd`, `minio`)

- **Why:** `experimental`: explicit opt-in, run an external client, download every object to re-hash it, and have unit tests against fake binaries only.
- **Tests and CI:** `crates/vtop-upload/src/command.rs` and `tests/verification_method.rs`; no live suite.
- **Open criteria:** outside the 1.0 scope unless a live suite is added.
- **Docs:** `configure/reference.md` lists them; `limitations.md` states the verification cost.

### SQLite state store

- **Why:** `preview`, `production` at 1.0: the default single-engine ledger, with the shared battery and power-loss tests and a restore drill in CI (E3).
- **Tests and CI:** `crates/vtop-state/src/test_battery.rs`; `ledger_power_loss.rs`, `ledger_v0_9_0.rs` (a ledger a released binary wrote opens under this build); the crash sweep uses it.
- **Open criteria:** A1, as for the engine; a SQLite one-way schema step is taken only by `vtopctl migrate` (PR #866): an existing ledger below a step refuses to open and names the command, and the step list is empty today, so no step has been needed yet; one engine per ledger.
- **Docs:** `deploy/single-node.md`.

### PostgreSQL state store

- **Why:** `preview`, `production` at 1.0: the best-matrixed backend (four majors nightly) and the container image has it from v0.11.0 (#867), but the release binaries are built without it.
- **Tests and CI:** `crates/vtop-state/tests/pg_battery.rs`; `postgres_migrate_restore.rs`; the `postgres matrix` workflow on PostgreSQL 15 to 18 (15 and 18 on pull requests, all four nightly); the previous release's engine swapped for this build under load on a PostgreSQL ledger, nightly (`scripts/live-chaos/engine/run-upgrade.sh`); an opt-in managed-service smoke job.
- **Open criteria:** the release binaries need a source build with `--features postgres` for it (the image has it from v0.11.0), so D6 is half met; managed services and `pg_upgrade` are outside the matrix; PostgreSQL 14 reached end of life on 2026-11-12 and is not supported from v0.12.0. E3 (a restore drill on every major, nightly) is met. The crash sweep's three PostgreSQL legs run a Kafka or a syslog spool source, one batch in flight, and none runs a file source.
- **Docs:** `POSTGRES_DEPLOYMENT.md` is precise about versions; `when-to-use.md` offers PostgreSQL as an option without saying it is a source build.

### Manifests 0.1 to 0.3

- **Why:** `preview`, `production` at 1.0: read forever. From v0.12.0 the default writer is 0.4 (#985); 0.3 is written only when `manifest.write_version` is `"0.3"`, which warns as deprecated.
- **Tests and CI:** `crates/vtop-core/tests/manifest_evolution.rs`, `manifest_writer.rs` and golden fixtures; the `manifest compat` job (released readers verify an archive); `tests/integration_manifest_rollback.rs`; the `manifest_parse` fuzz target; the format registry check.
- **Open criteria:** C1 (#743): the registry exists, the tested upgrade and downgrade matrix is not complete.
- **Data-safety bugs:** #630, and one in `verify-manifest` (#68), both fixed.
- **Docs:** `compatibility.md` row 1 ("stable reader").

### Manifest 0.4 and MAC key rotation

- **Why:** `preview`, `production` at 1.0: the default writer from v0.12.0 (#985), a one-way step for readers before v0.8.0.
- **Tests and CI:** `manifest_keyring.rs`, `manifest_write_version.rs`; the `manifest compat` job writes 0.4 and verifies it with released readers.
- **Open criteria:** a mixed fleet must run the keyring release everywhere before a key changes; public-key signatures are not built (MAC only, so an auditor needs the secret); #743.
- **Docs:** `operate/manifest-key-rotation.md`; `limitations.md`.

### Verification, scrub and coverage audit

- **Why:** `preview`, `production` at 1.0: the evidence tooling for the promise; tested against MinIO and local stores only.
- **Tests and CI:** `crates/vtop-cli/tests/integration_scrub.rs`, `verification_receipts.rs`, `live_s3_verification_receipts.rs`, `size_only_verification.rs`, `verification_class.rs`.
- **Open criteria:** B1 (partial in the release gate, held by #741); scrub and audit cost is measured up to 300,000 files on a SQLite and on a PostgreSQL ledger with a local store, and up to 100,000 files with an S3 store (MinIO), never over a network (E5, #736; [Sizing](../operate/sizing.md)); at 1,000,000 files the archive ran out of memory before either could run.
- **Data-safety bugs:** #64 (strong verification passing on metadata), fixed.
- **Docs:** `operate/scrub-and-audit.md`; size-only verification is documented as an opt-out that accepts same-size corruption.

### S3 Object Lock profile

- **Why:** `experimental`: proven against MinIO, RustFS, SeaweedFS, Versity and CloudServer (the [S3 compatibility](s3-compatibility.md) table) and, in one run on v0.11.1, AWS S3, and a compliance-mode retention cannot be removed by anyone, so a wrong assumption about a provider is not recoverable.
- **Tests and CI:** `crates/vtop-upload/tests/live_s3_object_lock.rs`, `multipart_object_lock.rs`, `object_lock_wire.rs`; `crates/vtop-cli/tests/live_s3_object_lock_engine.rs`, `object_lock.rs`.
- **Open criteria:** B1 on AWS: the first AWS run (v0.11.1, 2026-11-23) wrote locked objects on every write path, multipart included, and found a locked version undeletable, but the cases that shorten or clear a governance retention cannot run there (the test role has no governance bypass); cold-tier copies are written under the lock and their retention is checked (PR #868).
- **Docs:** `OBJECT_LOCK_DEPLOYMENT.md`, [S3 compatibility](s3-compatibility.md).

### Audit trail

- **Why:** `preview`, `production` at 1.0: one attributable record for every state-changing command, with a hash chain in the ledger's `audit_events` table. On the cluster plane each replica delivers its applied records at least once (#767); from feature level 9 an attributed command's actor is in the replicated log (#850), on each of its applied records as `requested_by` (#940), and `vtopctl meta audit-tail` reads the last 1024 back.
- **Tests and CI:** `crates/vtop-cli/tests/audit_trail.rs`, `audit_cluster_client.rs`; the `audit_events` trigger in `pg_battery`; the `audit_record` fuzz target.
- **Open criteria:** below feature level 9 the actor of a cluster command is in the admin endpoint's record only; who asked for a membership change is in the replicated log from feature level 10 (PR #1014), and below it in the endpoint's record only, though the request carries the client's request id and the endpoint's record names the membership entry; who asked for a bootstrap is in the endpoint's record only at every level; a mixed fleet's trail is only as complete as its least-upgraded node.
- **Docs:** `operate/auditing.md`, `operate/logs-and-auditing.md`.

### Prometheus metrics, alert rules and dashboards

- **Why:** `preview`, `production` at 1.0 for a stable subset of metric names (the compatibility policy plans one).
- **Tests and CI:** `crates/vtop-cli/tests/integration_metrics_endpoint.rs`; the `prometheus rules` job (`promtool` tests, a runbook per alert); the `dashboards` job (generators, no drift).
- **Open criteria:** no store write-latency SLO (C3 is met: a snapshot gate on metric names and labels, `crates/vtop-cli/tests/surface_snapshot.rs`).
- **Docs:** `operate/monitoring.md`, `operate/runbooks.md`, `operate/slos.md`.

### OpenTelemetry export

- **Why:** `experimental`: opt-in, HTTP/protobuf only, and its span names and attributes are under no stability gate.
- **Tests and CI:** `crates/vtop-cli/tests/otel_off.rs`, `otel_messages.rs`, `otel_hung_collector.rs` (a hung collector does not block the batch path). The intermittent failure of `otel_messages` (#798) was a final flush that ran before another thread had dropped a batch span; the flush now waits for it (#830).
- **Open criteria:** gRPC is not built; span names and attributes are under no stability gate.
- **Docs:** `limitations.md`, `observability/README.md`.

### Metadata plane (`vtop-meta`)

- **Why:** `preview` at both stages: Raft metadata with deterministic crash sweeps, live scenarios and a history checker, but its one 7-day soak failed (v0.12.0-rc.4), and its first 24-hour campaign saw metadata-leader elections stall (fixed since; the full campaign of 2026-12-22 saw none of the stalls, and was red for another reason).
- **Tests and CI:** `crates/vtop-meta/tests` (`raft_three_node`, `storage_crash_sweep`, `recovery_e2e`, `state_machine_matrix`, `codec_golden`); live-chaos scenarios 01 to 03, 06, 08, 22 (rolling upgrade); fuzz targets `meta_storage_files`, `vtpm_frame`.
- **Open criteria:** A1, as for the engine (its own most recent, PR #1442, was found on 2027-01-01); A3 7-day soak (#727); A4 (partial: the 24-hour campaign of 2026-12-22, with PR #991's fixes, found 0 history violations in 9,086 runs, but one run failed because its scenario's producer gave up at a retryable refusal, [run](https://github.com/allamiro/vtop-engine/actions/runs/51064947282)); D1 external review (#730); its formats are `evolving` and unfrozen in the inventory, to be classified when 1.0 is frozen (C1, #743).
- **Data-safety bugs:** four: #657 labelled and fixed; #1442, found and fixed in a pull request; #1253, shared with the replicated broker, and #1401, found in pull requests, fixed in part.
- **Docs:** `deploy/cluster-plane.md` carries a prototype warning.

### Data node (`vtop-node`)

- **Why:** `preview` at both stages: leases, fencing epochs and verified promotion are exercised, and promotion has had five data-safety bugs.
- **Tests and CI:** `crates/vtop-node` unit and crash-sweep tests (`promotion_crash_sweep`); live-chaos scenarios 04, 09, 10, 12, 14, 23, 27, 28.
- **Open criteria:** A1, as for the engine (its own most recent, PR #1365, was found on 2026-12-27); a replica that holds some records again still counts in an election if it holds as many as metadata knows it held, which can be less than it acknowledged, so a lost or restored disk is covered only in part, and the fix for repeated leader changes (v0.12.8) does not cover it either (`limitations.md`); A3 (#727), A4 (partial, as for the metadata plane). Group commit's gates are met: its A/B and crash stage passed (PR #1039), and it is on by default for the data node since PR #1020.
- **Data-safety bugs:** six: #449, #611 and #641 labelled and fixed, #1091 and #1365 found in pull requests and fixed in part, and #1142 found and fixed in a pull request, unless a replica's disk was replaced or restored from an older copy.
- **Docs:** `NATIVE_BROKER_ARCHITECTURE.md`, `NODE_OBSERVABILITY.md`.

### Replicated broker (`vtop-broker`)

- **Why:** `preview` at both stages: quorum replication with fenced epochs and the segment log (`vtop-log`), with the most crash-sweep coverage in the repository, and the most bugs.
- **Tests and CI:** `crates/vtop-broker/tests` (`quorum_replication`, `replica_fencing`, `divergence_truncation`, `sealed_segment_transfer`, the committed-floor, kept-dispute, epoch-journal and group-commit crash sweeps); `crates/vtop-log/tests` (`sim_crash_sweep`, `startup_crash_matrix`); the `loom model (group commit)` job; live-chaos scenarios 04, 05, 05b; `live-chaos-group-commit.yml`, the live-chaos scenarios that produce through a data node run with group commit on (nightly, on dispatch, and on a pull request that changes the lane, the harness or the group commit and data node code, #752).
- **Open criteria:** A3, A4, D1; segment format v2 is evolving.
- **Data-safety bugs:** sixteen: #261, #264, #315, #553, #635 and #640 labelled, #937, #957, #1220, #1239 and #1430 found in pull requests, all fixed; #1234, #1245, #1426 and #1441 found in pull requests, fixed in part; #1253, shared with the metadata plane, found in a pull request, fixed for the segment log.
- **Docs:** `LIVE_CHAOS_VALIDATION.md`.

### Kafka gateway

- **Why:** `experimental` today, `preview` at 1.0: its advertised APIs are `experimental` in the compatibility inventory, and a client following a failover is measured on one host class only, one GitHub-hosted runner with every process on it (#751).
- **Tests and CI:** `crates/vtop-kafka` tests; the `kafka_request` fuzz target; live-chaos scenarios 16 to 21 and 24 with `kcat` (librdkafka) as the stock client; scenarios 27 (`kcat`) and 28 (the JVM client of Apache Kafka 4.4.0) kill the range leader under a producer served from candidate nodes, 30 and 31 do it on co-located `vtop-node node` processes, 32 pauses the leader past its lease (it acknowledges nothing and refuses by name), and 33 kills it under a stock consumer group; in 27, 28, 30 and 31 every acknowledged record read back once and in order, and in 33 every record was delivered at least once, from the group's committed offset. With release binaries and the chart's 15 s lease (`kafka-failover-release.yml`, four runs, one GitHub-hosted runner) producers resumed 12.5 s to 15.9 s after the kill and a consumer group read on 13.0 s to 14.4 s after it, from its committed offset; with debug binaries and a 6 s lease, 5.5 s to 6.6 s. The README's comparison against Apache Kafka.
- **Open criteria:** the failover is measured on one host class (a second, dedicated hardware, is #737's); a group's membership is not carried across a failover (members rejoin and read again what they consumed after their last commit); 12.0x to 13.9x lower throughput than Apache Kafka at saturation on one laptop (#596; the repeat on dedicated hardware is #737), and 59.1x at 100 B on one AWS c6i.4xlarge with a gp3 data volume (v0.11.1, one producer on one partition, group commit off and on alike), where each durable append took about 24 ms against about 6 ms on the laptop; that run was stopped before most of its 1 KiB VTOP cells, so it is partial and not drawn (`docs/benchmarks/aws-v0.11.1.md`); transactions are out of scope (a transactional `InitProducerId` is refused by name); A3, A4. Group commit on the produce path is met: on by default for the data node since PR #1020.
- **Data-safety bugs:** two: #1430, shared with broker replication, and #1436, both found and fixed in pull requests.
- **Docs:** README, `when-to-use.md` ("a prototype, measured well below Apache Kafka's throughput") and the benchmark pages.

### Helm chart

- **Why:** `preview` at both stages: it deploys the cluster plane, so it cannot be above it.
- **Tests and CI:** the `helm (lint + render + refusals)` job and `helm (deploy to kind)` job; values schema; ci value sets.
- **Open criteria:** there is no engine chart (Production HA Phase 7, not started), so the supported engine deployment is a process or a container; chart values are "classified at the freeze" (compatibility inventory row 27).
- **Docs:** `helm/vtop/README.md`, `install/helm.md`, `deploy/kubernetes.md`.

## Not built

| What | State | Proposed |
|---|---|---|
| Opt-in datagram egress transport | Nothing in the tree; `SECURITY_MODEL.md` says it is planned, and the measured TCP path was kept (#483). | Take it out of the 1.0 scope, D9 |
| Several engines sharing a ledger (fleet mode) | Not started (Production HA Phase 5); the engine refuses a second writer. | A stated limit, not a labelled component |
| An engine Helm chart | Not started (Production HA Phase 7). | As above |
| Public-key manifest signatures | Not built (#714 section 6). | As above |

## How this page is kept honest

`scripts/check-component-status.py` runs in the docs workflow. It fails when:

- the table is missing a component, lists an unknown one, or uses a word other
  than `production`, `preview` or `experimental`;
- a row is `PROPOSED` and the page's *Decision status* line is not, or the
  reverse;
- a component has no evidence section, or a `production` label sits beside an
  *Open criteria* line that is not "none";
- the README or any page of the site says a component is production-ready, or
  "production grade", "battle-tested" and the like, and the table
  labels it lower, or says it of the project as a whole while any row is not
  `production`. A sentence that denies, conditions or plans the claim ("not
  production-ready", "until ...", "the bar for ...") is allowed;
- the README does not link to this page;
- with `--online`, as the docs workflow runs it: an *Open criteria* line names
  as `#N` an issue that is closed, a pull request, or nothing, or names as
  `PR #N` a pull request that is not merged. A fixed bug or a closed issue
  belongs on another line; offline, this is not checked.

The labels are confirmed: the rows read `CONFIRMED` and the status line
follows. The README and the other pages must keep saying no more than the
table does.

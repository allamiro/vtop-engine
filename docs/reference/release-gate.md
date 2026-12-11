# 1.0 release gate

Where each criterion of the production-readiness bar (#714) stands, with the
date it was last checked, the evidence for it, and the issue that closes the
gap. It is the table #741 asks for: release candidates are judged against it,
and the 1.0.0 release notes link it.

The criteria, their pass/fail tests and the ladder from 0.10 to 1.0 are
defined in #714 and are not repeated here. This page only says where each one
stands. The [component status](component-status.md) page says which
component is production, preview or experimental; the
[data-safety register](data-safety-register.md) holds the bugs that A1 counts.

## The rule

- **1.0.0-rc.1** is cut only when every criterion except A1 is **met**. The
  rc series is the A1 quiet period: a data-safety bug opened during it
  restarts the window and produces the next rc.
- **1.0.0** is cut only when A1 is met as well, with the campaigns of A2 to
  A5 running inside the window.
- A row changes only in a commit that cites the evidence for the change.
  Re-evaluate every row, and update the *Checked* dates and the verdict, at
  each minor release and each release candidate.

## Verdict

<!-- verdict:begin -->

| Item | Value |
|---|---|
| Evaluated | 2026-12-10 |
| Met | 18 |
| Partial | 8 |
| Not met | 4 |
| 1.0.0-rc.1 may be cut | no |
| 1.0.0 may be cut | no |

<!-- verdict:end -->

## The table

*Status* is **met**, **partial** or **not met**, the words #714 uses.
*Evidence* names what shows it: a file or a test (`path` or `path::name`), a
CI job (`.github/workflows/FILE.yml::job`), a merged pull request (`#N`) or a
CI run (its link). *Open* names the issues that close the gap; it is "none"
only for a met row.

<!-- criteria:begin -->

| ID | Criterion | Status | Evidence | Open | Checked |
|---|---|---|---|---|---|
| A1 | Data-safety quiet period | not met | `docs/reference/data-safety-register.md`; `.github/workflows/data-safety-register.yml::check`; #759. The most recent data-safety bugs in the register were found on 2026-11-23 (#937 and #957, in the pull-request table, which the register's quiet period counts as well as labelled issues): 17 days on 2026-12-10, with no data-safety bug found since v0.12.0-rc.1. The double commit the disaster-recovery drill found (#986) is a duplicate, which the register does not count; it is in the register's considered table. The window opens at rc.1, so it is held by this gate. | #741 | 2026-12-10 |
| A2 | Fault and crash testing | met | (a) `.github/workflows/engine-crash-sweep.yml::sweep` kills `vtopctl run` at every failpoint on SQLite and PostgreSQL, Kafka, file and spool sources, a store outage and ENOSPC (`scripts/live-chaos/engine/run-sweep.sh`; #836, #871); [nightly of 2026-12-09](https://github.com/allamiro/vtop-engine/actions/runs/48411470620), every leg green. (b) `crates/vtop-log/tests/sim_crash_sweep.rs`; `.github/workflows/ci.yml::live-chaos`. (c) The ignored data-plane fault matrix (`crates/vtop-broker/tests/data_plane_fault_harness.rs`) and the delete race stress test on tmpfs, ext4 and overlay, nightly (`.github/workflows/extended-tests.yml::extended`; #1012), green on its pull request ([run](https://github.com/allamiro/vtop-engine/actions/runs/48409347793)). | none | 2026-12-10 |
| A3 | Long soak, engine 72 h and cluster 7 days | not met | The engine soak's driver and evaluator are built (`.github/workflows/soak.yml::soak-72h`; `docs/SOAK_VALIDATION.md`). The first 72-hour engine run, on v0.11.1 ([run](https://github.com/allamiro/vtop-engine/actions/runs/45127370404)), re-judged with the evaluator of #973, passes 19 of 21 criteria: the ledger grew (`trend_ledger_bytes`) because every scheduled prune after the third stopped at its cap (`ledger_prune`). The soak now loops the prune until it drains (#973), and a pruned SQLite ledger gives its pages back (#972). A new 72-hour run against a v0.12.0 release candidate is approved and has not run. Both soaks can now run the published release, verified by signature before anything starts, and record what they ran (`benchmarks/soak/soak_driver.py`, `scripts/live-chaos/soak/cluster-soak.sh`; #1007). A soak smoke run found a Kafka source that stalled for about four minutes after a 20-second broker partition, fixed in #1021; the same smoke passed on the fix's final head ([run](https://github.com/allamiro/vtop-engine/actions/runs/48511307107)). No 7-day cluster soak has run; its 12-minute smoke profile runs nightly (`.github/workflows/cluster-smoke.yml::smoke`; #1019), green on its pull request's final head ([run](https://github.com/allamiro/vtop-engine/actions/runs/48514211113)) and not yet run by a nightly. | #726, #727 | 2026-12-10 |
| A4 | Jepsen-style history check of the cluster plane | partial | Recorder and checkers (`scripts/live-chaos/history/check_history.py`, `scripts/live-chaos/history/check_control.py`; #878, #904), fed by scenarios 04 and 09 in `.github/workflows/ci.yml::live-chaos`; the four bugs the criterion names, each re-introduced, are flagged by the check their shape predicts (#954; `docs/LIVE_CHAOS_VALIDATION.md`). The 24-hour campaign on main at be8d3ac1 (`.github/workflows/chaos-campaign.yml::campaign`, [run](https://github.com/allamiro/vtop-engine/actions/runs/48055993244)) recorded 0 history violations in 8,945 runs, the criterion's pass condition, but the run is red: 3 runs failed their scenario's own liveness assertion (metadata-leader elections that stalled, in scenarios 06 and 07). #991 fixes the stalls: each campaign is followed by a freshly drawn hold, and a heartbeat that misses its deadline is a timeout retried on the next heartbeat rather than an unreachable peer backed off. In a before/after campaign of scenarios 06 and 07 the slowest elections did not occur. No full 24-hour campaign has run with the fix; a green one moves this row to met. | #741 | 2026-12-10 |
| A5 | Fuzz and mutation | partial | `.github/workflows/fuzz-nightly.yml::fuzz` over 13 targets, an hour per target each night, with a persisted corpus, and a crash is posted as a comment on this row's issue (or on an open `fuzz: <target> crashed` issue), never as a new issue; `.github/workflows/ci.yml::mutants-gate` (`scripts/mutants-gate.py`) on the state machine; the recovery path (#900), the verify path in `vtop-upload` (#922) and the file-continuity code in `vtop-adapters` (#919) gated per file at their measured scores, nightly (`.github/workflows/fuzz-nightly.yml::mutants`). The [nightly of 2026-12-09](https://github.com/allamiro/vtop-engine/actions/runs/48335616320), the first after #994, passed every mutation leg, `vtop-state` included: #994's tests kill the survivors #972 and #986 left (`crates/vtop-state/src/sqlite_store.rs` 0.928 against 0.890, `crates/vtop-state/src/store.rs` 1.000 against 0.870). The same night the `audit_record` fuzz target found a crash: a line holding serde_json's reserved raw-value key read as a record but did not write back as JSON. #1004 fixes it: the reader keeps such a line as text (`crates/vtop-observe/src/audit.rs`). The row stays partial until a nightly runs every target clean with the fix. | #741 | 2026-12-10 |
| A6 | Every bug lands with a test that failed first | met | The rule in `CONTRIBUTING.md`; the release notes name the tests. | none | 2026-12-10 |
| B1 | AWS S3 and one other S3 provider | partial | The AWS leg runs once per release, not nightly (the maintainer's decision of 2026-11-23); the six open-source servers run in the matrix. AWS: `.github/workflows/s3-aws.yml::aws`, [run on v0.11.1 of 2026-11-23](https://github.com/allamiro/vtop-engine/actions/runs/45127198938), in both SDK checksum modes: 17 cases passed, the verification cases saw `store_checksum` for a single PUT and `read_back` for BLAKE3 and multipart, Object Lock (governance) enforced, none failed (`tests/s3-compat/results/aws.json`; `tests/s3-compat/servers/aws.yaml` settled from it). MinIO, RustFS, Garage, SeaweedFS, Versity and CloudServer pass every case their capability files expect (`.github/workflows/s3-compat-matrix.yml::leg`, [nightly of 2026-12-09](https://github.com/allamiro/vtop-engine/actions/runs/48361479922), with MinIO on every pull request through `.github/workflows/ci.yml::s3-compat`; `crates/vtop-s3-testkit`, #764). The table of verification method and lock behaviour per provider is `docs/reference/s3-compatibility.md`. A store without Object Lock or versioning is refused at startup (#770). Not shown against AWS: the multipart resume suite (its three cases need a plain-HTTP endpoint for their fault-injecting forwarder, so they are not run there) and the scrub of a receipt whose retention was cleared (the role deliberately lacks the governance bypass). The AWS leg has not run since v0.11.1. | #741 | 2026-12-10 |
| B2 | Real Kafka versions | met | `.github/workflows/kafka-matrix.yml::kafka` (Apache Kafka 3.7 to 4.4, TLS and SASL listeners, Redpanda; #834), [nightly of 2026-12-09](https://github.com/allamiro/vtop-engine/actions/runs/48354918815); `.github/workflows/kafka-cluster.yml::cluster` (three brokers, a leader stopped mid-read; #874), [nightly of 2026-12-09](https://github.com/allamiro/vtop-engine/actions/runs/48374650957). | none | 2026-12-10 |
| B3 | State store versions | met | `.github/workflows/postgres-matrix.yml::postgres` on every supported major, PostgreSQL 15 to 18 (#761, #1009; the [nightly of 2026-12-09](https://github.com/allamiro/vtop-engine/actions/runs/48297427447) ran 14 to 18, before 14 was dropped for v0.12.0 after its upstream end of life); `crates/vtop-state/tests/pg_battery.rs`. | none | 2026-12-10 |
| B4 | Platforms | met | Release archives smoked on every Linux, with a glibc 2.17 and a static musl build, and each Linux archive run against a live Kafka broker before publishing; the dry run builds the commit about to be tagged (`.github/workflows/release.yml::binaries`; #842, #901); the workspace's tests on macOS arm64, macOS x86_64 and aarch64 Linux nightly (`.github/workflows/platform-tests.yml::test`; #876). The minimum glibc and macOS versions are stated in `docs/install/binaries.md`. #981 and #995 fixed the tests that failed its macOS legs from 2026-12-02 to 2026-12-08; #995 gives the gateway's request-budget test a 30-second deadline instead of the shared 1.5 seconds, which the slowest macOS x86_64 runner missed while decompressing two 6 MiB batches. The [nightly of 2026-12-09](https://github.com/allamiro/vtop-engine/actions/runs/48383372563) on `main` ran all three legs green. | none | 2026-12-10 |
| C1 | Persisted and wire formats inventoried and frozen | partial | `scripts/compat/formats.yaml` and `scripts/check-format-registry.py` (#783), with a byte lock on golden files and a freeze state per format (#941); `docs/reference/compatibility.md`; `.github/workflows/compat.yml::cell` (#846); the state ledger, its digests and the audit trail against released binaries, both ways (#833); manifest 0.4 is the default writer (#985). The 1.0 freeze is not declared: every format in the registry is `unfrozen`. | #743 | 2026-12-10 |
| C2 | Config keys | met | The engine's config file carries an optional `config_version` (absent reads as 1), and a newer version is refused before any other key is parsed; `vtopctl validate --strict` fails on every key loading ignores, in the config file and the streams file beside it, with its path (`crates/vtop-core/src/config_strict.rs`; `crates/vtop-core/tests/config_strict.rs`; `crates/vtop-cli/tests/validate_strict.rs`; #942), run in `.github/workflows/ci.yml::build-and-test`. Every key has a reference row (`scripts/check-config-reference.py`), and `scripts/config-keys-since.py` lists the keys an older engine ignores (#858). Loading stays lenient by design: an engine starts with an unknown key, and only `validate --strict` refuses it. | none | 2026-12-10 |
| C3 | CLI and metric names | met | `crates/vtop-cli/tests/surface_snapshot.rs` compares the `vtopctl` command and flag tree and every engine metric name with its labels against `docs/surface/`, and `vtop-node` does the same for its tree and metrics; a removal or rename with no entry in `docs/deprecations.md` fails `scripts/check-surface-deprecations.py` in `.github/workflows/ci.yml::claims` (#839). | none | 2026-12-10 |
| C4 | Upgrade and downgrade guarantees | partial | `.github/workflows/ci.yml::upgrade-compat` (`scripts/upgrade-compat.sh`); the compatibility cells run against the two previous minors, N-1 and N-2 (`.github/workflows/compat.yml::cell`; #941); live-chaos scenario 22 rolls a mixed metadata tier forward from the previous release, raises it to this build's highest feature level, and rolls back as the policy describes (`scripts/live-chaos/scenarios/22-meta-rolling-upgrade.sh`; #999); downgrade is replaced by the drilled restore of E3 (#829). Upgrade under load: live-chaos scenario 34 rolls three metadata voters and three data nodes, one at a time, from N-1 to this build and from N-2 through N-1 to it while a producer writes, and requires every acknowledged record to read back byte for byte with both history checkers clean (`.github/workflows/compat.yml::rolling-upgrade`); `scripts/live-chaos/engine/run-upgrade.sh` swaps a released `vtopctl run` for this build on the same SQLite ledger, consumer group and bucket while Kafka is written, N-1 by `SIGKILL` with a batch in flight and N-2 by `SIGTERM`, and requires the commit rule, a clean `audit-coverage --check-storage` and `scrub`, and every record in the store (`.github/workflows/compat.yml::engine-upgrade`). All four legs passed in a [dispatched run](https://github.com/allamiro/vtop-engine/actions/runs/48445826661): v0.10.4 to v0.11.2 to this build over 12 restarts and 5,280 acknowledged records, v0.11.2 to this build over 6 restarts and 3,040, and both engine swaps with all 3,000 records archived and no duplicate. Not yet shown: the PostgreSQL ledger under an engine swap, and a nightly run of the two jobs on main. | #743 | 2026-12-10 |
| C5 | Versioning, deprecation and support window | met | `docs/SUPPORT.md` (#777). | none | 2026-12-10 |
| D1 | External security review | not met | No independent review has been commissioned. The scope and the reviewer's brief are written: [Security review scope and brief](security-review-brief.md) (#987, #988). Test gaps in the threat map are being closed ahead of it (#1006, #1008); that is not a review. | #730 | 2026-12-10 |
| D2 | Threat model coverage | met | Section 17 of `docs/SECURITY_MODEL.md`, checked by `scripts/check-threat-map.py` in `.github/workflows/ci.yml::claims` (#828): 67 threats, 7 gaps listed in its section 17.9. Workflow action pinning and the chart's pod security are tested (`scripts/check-action-pins.py`, `scripts/check-chart-security.py`; #1006), and so are the Kafka gateway's idle timeout and repeated-name Metadata (#1008). | none | 2026-12-10 |
| D3 | Supply chain | met | Archive and image provenance verified before publishing (#825); a second build of each archive target compares the binaries, and its differences are reported (`.github/workflows/release.yml::reproduce`; #823), with the build time a release records pinned to the tagged commit so it no longer differs (#902); advisory review dates (`scripts/check-advisory-review.py`; `.github/workflows/advisory-review.yml::check`). | none | 2026-12-10 |
| D4 | Secret handling | met | `crates/vtop-core/src/secret_file.rs`; `crates/vtop-cli/tests/secret_file_permissions.rs`; `docs/operate/secrets.md` (#775). | none | 2026-12-10 |
| D5 | Disclosure policy | met | `SECURITY.md`, checked by `scripts/check-security-policy.py` (#760). | none | 2026-12-10 |
| E1 | Runbooks completed by someone who did not write them | partial | `docs/operate/runbooks.md`, corrected after a desk run (#944); no runbook has been completed by someone who did not write it. | #735 | 2026-12-10 |
| E2 | Alerts and dashboards | met | `observability/prometheus/vtop-rules.yaml` with a unit test per alert in `.github/workflows/ci.yml::prometheus-rules`; `docs/operate/slos.md` (#772). | none | 2026-12-10 |
| E3 | Backup and restore of the state store | met | `scripts/restore-drill.sh` in `.github/workflows/ci.yml::restore-drill-sqlite` and `.github/workflows/postgres-matrix.yml::restore-drill`, with RPO and RTO in `docs/operate/backup-and-recovery.md` (#829). | none | 2026-12-10 |
| E4 | Disaster-recovery drills | met | A lost ledger with no backup, a lost bucket and a lost region (and a full disk, a verification failure and a key rotation) are each written up with what the engine can and cannot rebuild, and drilled nightly by a script that follows the page's steps against a lab of real parts (`docs/operate/disaster-recovery.md`; `.github/workflows/dr-drills.yml::drill`; #943); a lost ledger restored from a backup is E3's drill (#829). The verification-failed drill found a double commit, fixed in #986. Every drill passed in the [nightly of 2026-12-09](https://github.com/allamiro/vtop-engine/actions/runs/48360757561), and the verification-failed drill passed on #986's final head ([run](https://github.com/allamiro/vtop-engine/actions/runs/48171413794)). | none | 2026-12-10 |
| E5 | Capacity guidance | partial | Starting points in `docs/PRODUCTION_HA.md`; a scale harness for file count and data volume and a sizing page generated from committed runs only (`benchmarks/scale/run.py`; `docs/operate/sizing.md`; #982). The harness's review follow-ups are merged (#997). No run is committed, so the page states no figure yet. | #736 | 2026-12-10 |
| E6 | Supported topology and engine host loss | met | One engine per ledger, enforced at startup; the crash sweep kills the engine process (`.github/workflows/engine-crash-sweep.yml::sweep`), and its `postgres-kafka-host-loss` leg takes the engine's host and recovers on a standby over the same ledger, nightly, with no record missing; the procedure and a single-replica deployment example are in `docs/deploy/engine-host-loss.md` (#875). A documented example is the supported deployment for 1.0; an engine chart is not planned. | none | 2026-12-10 |
| F1 | Published, reproducible benchmarks with limits stated | partial | Charts redrawn from committed data (`.github/workflows/ci.yml::benchmark-charts`; `docs/benchmarks`); the comparisons with Kafka of a crash of the whole replica set and of a failover, charted from their committed runs (#955, #983), and one round on AWS for v0.11.1 (#959). Each generated comparison page states that the other tools' maintainers have not reviewed it, and where to send corrections (`benchmarks/kafka_compare/reply_note.py`; #1013). Not run on dedicated hardware of two classes. | #737, #736 | 2026-12-10 |
| G1 | A real deployment | not met | No deployment outside the lab has reported. A site prepares with the [pilot readiness checklist](../operate/pilot-readiness.md) and reports with the [pilot report template](../operate/pilot-report-template.md) (#987). Its 1 TB is 10^12 source bytes the engine committed, counted before compression (#993). | #738 | 2026-12-10 |
| H1 | Docs agree with the code and with each other | met | Every status claim re-read (#776), and again for the claims the code had moved past (#1010); `scripts/check-release-versions.py` in the docs workflow, and `scripts/check-component-status.py --online`, which fails a component's open criteria that name a closed issue or an unmerged pull request (`.github/workflows/docs.yml::build`; #1010). | none | 2026-12-10 |
| H2 | The 1.0 scope is explicit | met | `docs/reference/component-status.md`, checked by `scripts/check-component-status.py` (#826). Decision D7 was re-decided on 2026-12-09: the local directory upload backend is `preview` today and at 1.0, now that its writes are fsynced and a power-loss test checks them (#1017). | none | 2026-12-10 |

<!-- criteria:end -->

## How this page is kept honest

`scripts/check-release-gate.py` runs in the docs workflow. It fails when:

- the table does not list exactly the 30 criteria of #714, in order;
- a status is not `met`, `partial` or `not met`, a `met` row names an open
  issue or no evidence, or a row that is not met names no issue;
- a file or test it names does not exist (a Rust or Python test must still be
  a function, and a Rust test must not be `#[ignore]`d), a CI job is not a job
  of that workflow, or a pull request is not merged into the branch;
- a *Checked* date is not a date, is later than the *Evaluated* date, or is
  earlier than #714 (2026-11-14), or *Evaluated* is in the future;
- the counts or either verdict line disagree with the rows.

With `--online` (as the docs workflow runs it) it also checks every CI run
link against the GitHub API (a run cited by a met row must have succeeded),
that every *Open* issue exists, and that a row
not met is not held open by issues that are all closed: that row needs
re-evaluating.

It cannot tell whether evidence that exists is enough. That is the
re-evaluation at each release, recorded by the *Checked* dates.

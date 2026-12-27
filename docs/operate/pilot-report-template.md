# Pilot report template

The report a site and the maintainer publish at the end of a pilot of the
archive engine. It is the evidence for criterion G1 of the
production-readiness bar (#714, tracked in #738): one deployment outside the
lab runs 30 days or more, archives at least 1 TB of source bytes (10^12
bytes committed, before compression), and ends with a clean scrub
and a coverage audit with zero holes; the report covers topology, incidents,
operator effort, what broke and what changed, anonymised if the site asks.
Before the pilot starts, work through the
[pilot readiness checklist](pilot-readiness.md).

## How to use it

Copy everything from [the report](#the-report) down into a new file and fill
in each *Value* cell. Keep the *Source* column: it says where the number
comes from, so a reader can check it.

- **Sources.** Every number comes from a `vtopctl` command, a metric, or a
  record the site keeps (named as such: a time log, the service manager, the
  store's own console). A number with no source is left out, not estimated.
- **PromQL.** `<D>` is the pilot's length in whole days and every query is
  evaluated at the pilot's end time, `T_end`. `increase()` copes with the
  counter resets a restart causes. Prometheus must have kept the series for
  the whole pilot. If it did not, export the counters week by week
  without overlap: evaluate each query with a `[7d]` range at `T_start`
  plus 7 days, plus 14 days and so on, and the last one with the remaining
  days as its range at `T_end`; add those results up and say so. Never add
  up results of the `[<D>d]` queries taken on different days: their windows
  overlap and count the same bytes twice.
  Engine counters are per process: sum over every engine of the pilot.
- **Final runs.** The final scrub and audit write their `--metrics-file` to a
  **new** file. The scrub carries its totals forward from the file it
  replaces, so writing to the scheduled run's file would mix the whole
  pilot's counts into the final pass.
- **Anonymising.** Cells marked *(anon)* usually hold something the site may
  want hidden: names, hosts, buckets, topics. Replace them with a stable
  label (`site-A`, `bucket-1`) and say in
  [section 10](#10-publication) what was changed. Numbers may be rounded
  only if the round-off is stated.
- **Raw evidence.** Keep every command's output and every query's result in
  the evidence list of [Appendix A](#appendix-a-evidence-files), even if the
  published report shows only a summary.

## The report

### 0. Verdict

One row per criterion of #738, in its order. *Result* is pass or fail;
the maintainer fills it in from the section named.

| Criterion (#738) | Section | Result |
|---|---|---|
| One deployment outside the lab | [1](#1-deployment-and-topology) | |
| Runs 30 days or more | [2](#2-duration) | |
| Archives at least 1 TB of source bytes | [3](#3-volume) | |
| Ends with a clean scrub | [4](#4-final-scrub) | |
| Ends with a coverage audit with zero holes | [5](#5-final-coverage-audit) | |
| Report covers the topology | [1](#1-deployment-and-topology) | |
| Report covers the incidents | [6](#6-incidents) | |
| Report covers the operator effort | [7](#7-operator-effort) | |
| Report covers what broke | [8](#8-what-broke) | |
| Report covers what changed | [9](#9-what-changed) | |
| Report published, anonymised if the site asks | [10](#10-publication) | |

[Section 11](#11-integrity-while-running) is supporting evidence, not a
criterion of its own: it shows whether the engine's own checks fired while
it ran.

### 1. Deployment and topology

| Field | Value | Source |
|---|---|---|
| Site *(anon)* | | The site. |
| Who operates it, and why it is outside the project's lab | | The site. |
| Engine release | | `vtopctl --version`, on every engine host. |
| Release verified | | The commands of [Verify a release](../RELEASE_VERIFICATION.md) and their result: `cosign verify-blob` (or `cosign verify` for the image), `gh attestation verify`, `sha256sum --check`. |
| Install method | | Release archive, container image, Helm-rendered manifests, or a source build (name the commit). |
| Operating system and architecture | | `uname -srm` on each engine host. |
| Engines, and their ledgers | | The site's deployment. One engine per ledger; a standby, if any, as in [Losing the engine's host](../deploy/engine-host-loss.md). |
| Sources: kind and count *(anon)* | | `vtopctl validate --print-effective --config <config>` (the `sources` it prints). |
| Source units at the end, by `source_type` | | `vtop_coverage_audit_units{source_type}` from the final audit's metrics file. |
| Kafka broker version | | The site's broker. |
| State store, and its version | | `engine.state_store` in the effective config (the kind only, never the URL); for PostgreSQL, `SELECT version();`. |
| Object store: product and region *(anon)* | | The site. Its row in [S3 compatibility](../reference/s3-compatibility.md), if it has one. |
| Verification mode | | `vtop_verification_mode{mode}`: which `mode` reads `1`. |
| Object Lock mode | | `vtop_object_lock_mode{mode}`: which `mode` reads `1`. |
| Server-side encryption mode | | `vtop_server_side_encryption_mode{mode}`: which `mode` reads `1`. |
| Manifest version written | | `vtop_manifests_written_total{version}`: the versions with a non-zero count. |
| Verification receipts on | | `manifest.verification_receipts` in the effective config. |
| Manifest MAC key configured | | `manifest.mac` or `manifest_mac_key_env` in the effective config (whether it is set, never the key). |
| Ledger pruning | | `engine.ledger_retention_days` in the effective config, and any `vtopctl prune-ledger` runs from `vtopctl audit list --config <config> --action ledger.prune`. |
| Monitoring and alerting | | Prometheus retention, the rule files loaded, where pages go. |

Topology: a short description or a diagram of the sources, the engines, the
ledger, the store and the monitoring, with the network boundaries between
them and which links use TLS.

### 2. Duration

| Field | Value | Source |
|---|---|---|
| Start, `T_start` (UTC) | | The time of the first `source_committed` log event of the pilot, in the engine's logs. |
| End, `T_end` (UTC) | | The time the final scrub and audit of sections 4 and 5 were started. |
| Length in days, `<D>` | | `T_end` minus `T_start`. |
| Engine scrape availability | | `avg_over_time(up{job="<engine job>"}[<D>d])`, Prometheus's own `up` series for the job that scrapes the engine. |
| Engine restarts | | The service manager: `systemctl show -p NRestarts <unit>`, or the pod's `restartCount`; plus the planned stops in the operators' time log. |
| Planned downtime | | The operators' time log. |

### 3. Volume

| Field | Value | Source |
|---|---|---|
| Source bytes committed | | `sum(increase(vtop_bytes_in_total[<D>d]))`. Counted when the running engine commits a batch, before compression. A batch that recovery commits at startup counts in `vtop_commits_total` but not here, so this is a lower bound. |
| Bytes written to the store | | `sum(increase(vtop_bytes_out_total[<D>d]))`, after compression. An object a replay reused is not counted again. |
| Stored size reported by the store | | The store's own console, inventory or metrics (name which). Not a VTOP number; it includes manifests, receipts and objects no committed row names. |
| Records committed | | `sum(increase(vtop_records_total[<D>d]))`. Counted where `vtop_bytes_in_total` is, so a lower bound for the same reason. |
| Batches committed | | `sum(increase(vtop_commits_total[<D>d]))`. |
| Busiest day, source bytes | | `max_over_time(sum(increase(vtop_bytes_in_total[1d]))[<D>d:1d])`. |
| Median compression ratio | | `histogram_quantile(0.5, sum by (le) (increase(vtop_compression_ratio_bucket[<D>d])))`. |
| p95 batch duration, seconds | | `histogram_quantile(0.95, sum by (le) (increase(vtop_batch_duration_seconds_bucket[<D>d])))`. |
| p95 ledger write time per batch, seconds | | `histogram_quantile(0.95, sum by (le) (increase(vtop_stage_duration_seconds_bucket{stage="state_write"}[<D>d])))`. |
| Ledger rows by state at the end | | `vtopctl status --config <config>`. Rows pruned during the pilot are not in it. |
| Objects no committed row names, at the end | | `vtop_coverage_audit_unreferenced_objects` and `vtop_coverage_audit_unreferenced_object_bytes` from the final audit's metrics file. Storage cost, not loss. |
| 1 TB of source bytes reached | | Yes when "Source bytes committed" above is at least 10^12. G1 is read against source bytes, not the bytes written to the store (readiness checklist, "Data volume and capacity"). |

### 4. Final scrub

Run once over the whole archive, after `T_end`, with no `--limit`, no
`--sample` and no `--cursor-file`:

```bash
vtopctl scrub --config <config> --json \
  --metrics-file <new file> \
  [--digest-dir <dir>] [--check-retention] [--require-receipts] \
  > final-scrub.json
```

Add `--digest-dir` if the ledger was pruned, `--check-retention` if
`upload.object_lock` is set, and `--require-receipts` if receipts were on
for the whole pilot. What each result means is on
[Scrub and coverage audit](scrub-and-audit.md#scrub).

| Field | Value | Source |
|---|---|---|
| Command, as run | | The command line. |
| Exit status | | The shell (`0` is clean). |
| Batches checked, by result | | `vtop_scrub_objects_total{result}` in the new metrics file (`ok`, `limited`, `missing`, `mismatched`, `unauthenticated`, `unreadable`, `unsupported_version`). |
| Findings in the final run | | `vtop_scrub_last_run_findings`. Clean means `0`. |
| Pass complete | | `vtop_scrub_last_pass_complete_timestamp_seconds` is later than `T_end`. |
| Manifests authenticated, by key id | | `vtop_scrub_manifest_keys_total{key_id}`. |
| Retention results | | `vtop_scrub_retention_total{result}`, with `--check-retention`. |
| Receipt results | | `vtop_scrub_receipts_total{result}`, and `vtop_scrub_receipt_retention_total{result}` with `--check-retention`. |
| Full passes completed during the pilot | | `changes(vtop_scrub_last_pass_complete_timestamp_seconds[<D>d])` on the scheduled scrub's metrics. |
| Last finding of any scrub during the pilot | | `vtop_scrub_last_finding_timestamp_seconds` on the scheduled scrub's metrics. It is carried forward, so it is a finding of the pilot only when it lies between `T_start` and `T_end`; `0`, or a time before `T_start`, means none during the pilot. Each finding is an incident in section 6. |

### 5. Final coverage audit

Run after `T_end`, beside the final scrub:

```bash
vtopctl audit-coverage --config <config> --check-storage \
  --metrics-file <new file> [--digest-dir <dir>]
```

What it judges, and what it cannot, is on
[Scrub and coverage audit](scrub-and-audit.md#coverage-audit).

| Field | Value | Source |
|---|---|---|
| Command, as run | | The command line. |
| Exit status | | The shell (`0`: no lost data found). |
| Audit passed | | `vtop_coverage_audit_passed`. `1` means no hole or gap, no undecided range (unless `--allow-undecided` was given) and, with `--check-storage`, no storage finding either. |
| Ranges that failed and nothing later covers, by `source_type` | | `vtop_coverage_audit_failed_holes{source_type}`. Zero holes means `0` for every `source_type`. |
| Failed ranges that later rows may cover, by `source_type` | | `vtop_coverage_audit_undecided_ranges{source_type}`. Not known to be lost; say for each what was found in the archive. |
| Stretches nothing archived, by `source_type` | | `vtop_coverage_audit_unexplained_gaps{source_type}`. Zero holes means `0` for every `source_type`. |
| Committed objects or manifests missing or of the wrong size | | `vtop_coverage_audit_storage_findings` (`-1`: not checked; run with `--check-storage`). |
| Ranges still pending | | `vtop_coverage_audit_pending_ranges{source_type}`. Not holes: batches on their way, and failed ranges above the last commit, which are read again. |
| Duplicated bytes or offsets | | `vtop_coverage_audit_duplicated{source_type}`. At-least-once behaviour, not a G1 failure. |
| Ranges the ledger cannot place | | `vtop_coverage_audit_unproven_ranges{source_type}`. Not findings; explain any that are non-zero. |
| Run time | | `vtop_coverage_audit_last_run_timestamp_seconds`. |

### 6. Incidents

An incident is any page, any scrub or audit finding, any of the five
data-safety outcomes in the [security policy](../security-policy.md) (a
source position committed without verified data, a lost or silently skipped
range, an acknowledged record lost, corruption that passes verification, the
deletion of source bytes that were not archived), and anything that needed a
person to keep archiving.

| Field | Value | Source |
|---|---|---|
| Alerts that fired, by name and severity | | Prometheus's `ALERTS{alertstate="firing"}` series over the pilot, or Alertmanager's notification log; `severity` (`page` or `ticket`) is the rule's label in [`vtop-rules.yaml`](../../observability/prometheus/vtop-rules.yaml). |
| Pages | | The same, `severity="page"` only. |
| Incidents | | The table below. |
| Data-safety outcomes | | The table below, column *Data-safety*. Each one is also reported on the [data-safety issue form](https://github.com/allamiro/vtop-engine/issues/new?template=data_safety.yml). |

| ID | Start (UTC) | Found by | End (UTC) | Data-safety (yes/no, which) | What the engine did | What the operator did | Cause | Follow-up (issue or PR) |
|---|---|---|---|---|---|---|---|---|
| I-1 | | Alert name, scrub, audit or a person | | | From the log line beside the alert (its `batch_id`) | | | |

### 7. Operator effort

| Field | Value | Source |
|---|---|---|
| Hours to set up, before day 1 | | The operators' time log. |
| Hours of routine work during the pilot | | The time log: checks, reports, backups not automated. |
| Hours on incidents | | The time log, per incident ID of section 6. |
| Hours on upgrades and changes | | The time log, per change of section 9. |
| Pages outside working hours | | Alertmanager's notification log. |
| Ledger commands run by hand, by action | | `vtopctl audit list --config <config>` with `--action ledger.replay`, `ledger.prune` or `ledger.migrate`, over `--since T_start --until T_end`, and a `--limit` above the number of records (the default prints the newest 100). |
| Other audited commands, by action | | `vtopctl audit list --file <VTOP_AUDIT_LOG file> --since T_start --until T_end --limit <N>`, with `<N>` above the number of records. |
| What took longest, and why | | The operators, in their own words. |
| Documentation that was missing or wrong | | The operators: page and what it lacked. |

### 8. What broke

Every failure in the pilot, whoever's it was: VTOP, the store, the source,
the network, the host, the documentation.

| ID | Component | Symptom | Found by | Data-safety (yes/no) | Workaround | Fix (issue or PR, release) |
|---|---|---|---|---|---|---|
| B-1 | | | | | | |

### 9. What changed

| ID | When (UTC) | Change | Why | Evidence |
|---|---|---|---|---|
| C-1 | | An upgrade (from and to, `vtopctl --version`), a config change, an infrastructure change | | For a config change, the difference between two `vtopctl validate --print-effective` outputs; for an upgrade, the [Upgrades](upgrades.md) section followed |

### 10. Publication

| Field | Value | Source |
|---|---|---|
| Anonymised | | What was replaced or rounded, and by whom. |
| Approved by the site | | Name or role *(anon)*, and date. |
| Published | | Date, and where (the link). |

### 11. Integrity while running

Supporting evidence for sections 4 and 5. Each counter comes from the
engine's `/metrics` over the pilot; see [Metrics and alerts](monitoring.md).

| Field | Value | Source |
|---|---|---|
| Verification failures | | `sum(increase(vtop_verification_failures_total[<D>d]))`. Each one is an incident. |
| Batches verified | | `sum(increase(vtop_verified_total[<D>d]))`. |
| Commits never ahead of verifications | | `sum(increase(vtop_commits_total[<D>d]))` is no greater than the batches verified. |
| Size-only verification ever on | | `max_over_time(vtop_verification_mode{mode="size_only"}[<D>d])`. Expected `0`. |
| Batches committed on a size-only check | | `sum(increase(vtop_verification_backend_limited_total[<D>d]))`. Expected `0`. |
| Records lost to source retention | | `sum(increase(vtop_retention_lost_records_total[<D>d]))`. |
| Ranges a source refused to hand back | | `sum(increase(vtop_source_replay_refused_total[<D>d]))`. |
| Batches failed, and replays | | `sum(increase(vtop_failed_total[<D>d]))`, `sum(increase(vtop_batch_errors_total[<D>d]))` and `sum(increase(vtop_replay_required_total[<D>d]))`. |
| Ranges recovery held, by reason | | `sum by (reason) (increase(vtop_recovery_held_total[<D>d]))`. |
| Source read errors | | `sum(increase(vtop_source_read_errors_total[<D>d]))`. |
| Manifest MAC checks not `ok` | | `sum by (result) (increase(vtop_manifest_authentications_total{result!="ok"}[<D>d]))`. |
| Object Lock checks not `ok` | | `sum by (result) (increase(vtop_object_lock_checks_total{result!="ok"}[<D>d]))`, with `upload.object_lock`. |
| Audit records a sink could not take | | `sum by (sink) (increase(vtop_audit_write_failures_total[<D>d]))`. |
| Audit chain | | `vtopctl audit verify --config <config>`: the verdict and the row count, compared with the count kept on day 0. |

### Appendix A: evidence files

List each file kept, its date and what produced it: the day-0 outputs of the
readiness checklist, `final-scrub.json`, both final metrics files, the
query results of sections 2, 3 and 11, the `vtopctl audit list` outputs, the
time log, and the two `vtopctl validate --print-effective` outputs that
bracket the pilot.

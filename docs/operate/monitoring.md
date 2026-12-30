# Metrics and alerts

The metrics follow the batch lifecycle on [How it works](../concepts/how-it-works.md):
per-stage timings for its steps, and counters for the ways they fail.

## Turn on the endpoint

The engine serves Prometheus metrics only when `VTOP_METRICS_ADDR` is set:

```bash
VTOP_METRICS_ADDR=127.0.0.1:9090 vtopctl run --config config.yaml
```

| Path | Answers |
|---|---|
| `GET /metrics` | Prometheus text format, every series prefixed `vtop_`. |
| `GET /healthz` | Liveness: `200` while the process serves requests. |
| `GET /readyz` | Readiness: `200 ready`, or `503 not ready: <reason>`. |

Only `vtopctl run` serves it; one-shot commands such as `process-once` and
`replay` do not. A bad address or a port clash is logged and the engine keeps
archiving: telemetry never stops the data path.

The endpoint is **unauthenticated**. Bind it to loopback or a management
network. It accepts at most 16 connections, each with a 10-second deadline.
For TLS, set `VTOP_METRICS_TLS_CERT` and `VTOP_METRICS_TLS_KEY`, and add
`VTOP_METRICS_TLS_CLIENT_CA` to require client certificates.

Cluster nodes (`vtop-node`) serve the same three paths from the
`observability.listen` address in their config; their metrics and readiness
rules are in [Node endpoints and metrics](../NODE_OBSERVABILITY.md).

## The engine metrics to watch

The full list, with the reason each one exists, is in the
[observability README](../../observability/README.md#the-engines-metrics).
These carry the commit rule:

| Metric | Read it as |
|---|---|
| `vtop_verification_failures_total` | Any increase is an incident. |
| `vtop_commits_total` vs `vtop_verified_total` | Commits must never exceed verifications. |
| `vtop_verification_mode{mode="size_only"}` | `1` means `upload.require_strong_verification` is off: same-size corruption is accepted. |
| `vtop_server_side_encryption_mode{mode}` | `1` on the mode `upload.server_side_encryption` set: `none`, `sse-s3` or `sse-kms`. A fleet that must encrypt can alert on `mode="none"` being `1`. |
| `vtop_verification_backend_limited_total` | Batches committed on a size-only check. |
| `vtop_object_lock_checks_total{result}` | With `upload.object_lock`: any result but `ok` is a batch that failed because the store did not keep the retention asked for (or its bucket has no Object Lock, `bucket_not_locked`, or the store does not implement Object Lock, `store_unsupported`). See [S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md). |
| `vtop_object_key_decisions_total{decision}` | With `upload.object_lock`: `fallback_unlocked`, `fallback_lock_mode`, `fallback_hold_missing` and `lock_withheld` mean an object that should be locked is not, or the store is not keeping locks (#709). `fallback_lock_elapsed` is storage cost only. |
| `vtop_retention_lost_records_total` | Kafka records deleted by broker retention before the engine read them. Never archived; any increase is an incident. |
| `vtop_source_replay_refused_total` | A failed range its source could not hand back, so it is missing from the archive. |
| `vtop_recovery_held_total{reason}` | A range recovery held instead of rewinding (#782). `reason="ledger_write_failed"`: the state store refused the replay decision; check its disk, permissions and connectivity. The range is read again with the ranges above it, so nothing is lost. |
| `vtop_source_read_errors_total` | A source that cannot be read. |
| `vtop_replay_required_total`, `vtop_failed_total` | Work repeated, batches failed. |
| `vtop_stage_duration_seconds{stage}`, `vtop_batch_duration_seconds` | Where time goes, per stage and end to end. |
| `vtop_upload_throttled_total`, `vtop_upload_width` | The object store asking for less concurrency, and the width in flight. |
| `vtop_sealed_batches_in_flight` | Batches sealed and not yet settled: uploading, verifying, or verified and waiting for a batch sealed before them to settle. It stays at or below the upload width plus the windows one pass seals; pinned there while `vtop_commits_total` stops rising is a store that does not answer. |

Counters are per process: a restart starts them again from zero. Labels are
bounded (`tenant`, `source_type`, `format`, `stage`, `state`); batch ids and
object URIs are in the logs, not in labels.

## Alerts

Two alert sets ship with the repository, side by side: a Prometheus rule set
for the engine and the cluster plane, and the Grafana rules the lab provisions, most of them for the
cluster plane.

**The Prometheus rules.**
[`observability/prometheus/vtop-rules.yaml`](../../observability/prometheus/vtop-rules.yaml)
is a plain Prometheus rule file. Load it with `rule_files:` in
`prometheus.yml`, or, on Kubernetes with the Prometheus Operator, through the
chart's `PrometheusRule` (`metrics.prometheusRule.enabled`, see
[Kubernetes with Helm](../deploy/kubernetes.md)). Each alert has a promtool unit
test, a runbook section, and an objective on [Service level objectives](slos.md):

| Alert | Severity | Fires on |
|---|---|---|
| [VtopVerificationFailures](runbooks.md#vtopverificationfailures) | page | Any increase of `vtop_verification_failures_total`, or the series first appearing non-zero |
| [VtopNoCommits](runbooks.md#vtopnocommits) | page | No commit for 30 minutes while `vtop_inflight_batches` shows data waiting |
| [VtopReplayRateSpike](runbooks.md#vtopreplayratespike) | ticket | `vtop_replay_required_total` above 0.01/s and above three times its 6-hour rate |
| [VtopSourceLagGrowing](runbooks.md#vtopsourcelaggrowing) | ticket | `kafka_consumergroup_lag` (kafka-exporter) rising for 30 minutes |
| [VtopSizeOnlyVerification](runbooks.md#vtopsizeonlyverification) | ticket | `vtop_verification_mode{mode="size_only"} == 1` |
| [VtopObjectLockCheckFailed](runbooks.md#vtopobjectlockcheckfailed) | page | Any increase of `vtop_object_lock_checks_total` with a result other than `ok`, or such a series first appearing non-zero |
| [VtopObjectLockFallback](runbooks.md#vtopobjectlockfallback) | ticket | Any increase of `vtop_object_key_decisions_total` with `decision` `fallback_unlocked`, `fallback_lock_mode`, `fallback_hold_missing` or `lock_withheld` over an hour, or such a series first appearing non-zero (#709). `fallback_lock_elapsed` is left out: storage cost, not a finding |
| [VtopRetentionLoss](runbooks.md#vtopretentionloss) | page | Any increase of `vtop_retention_lost_records_total` |
| [VtopSourceReplayRefused](runbooks.md#vtopsourcereplayrefused) | page | Any increase of `vtop_source_replay_refused_total`, or the series first appearing non-zero |
| [VtopRecoveryLedgerWriteFailed](runbooks.md#vtoprecoveryledgerwritefailed) | page | `vtop_recovery_held_total{reason="ledger_write_failed"}` above zero: at startup the state store refused recovery's replay decision (the series appears with the first hold, so the rule fires on the value, until a restart that holds nothing) |
| [VtopBucketVersioningPaused](runbooks.md#vtopbucketversioningpaused) | page | `vtop_bucket_versioning_paused` above zero for 5 minutes: with `upload.require_object_versioning` set, a bucket stopped keeping object versions and the engine stopped writing to it |
| [VtopMultipartSessionsPiling](runbooks.md#vtopmultipartsessionspiling) | ticket | A session kept 30 to 36 hours ago (past the 24 h abandon window and the 6 h sweep interval), and none resumed or swept for 36 hours |
| [VtopStateStoreWritesSlow](runbooks.md#vtopstatestorewritesslow) | ticket | More than 5% of the batches committed in 15 minutes spent over a second in their ledger writes (`vtop_stage_duration_seconds{stage="state_write"}`), held for 15 minutes |
| [VtopMetaRaftStopped](runbooks.md#vtopmetaraftstopped) | page | `vtop_meta_raft_running` was 0 at a scrape in the last 10 minutes: a metadata node hit an error its Raft core cannot continue from, a full disk above all, and ends its process. A node that ends between two scrapes leaves no 0: the next alert has that |
| [VtopMetaVoterMissing](runbooks.md#vtopmetavotermissing) | page | For 10 minutes fewer nodes had `vtop_meta_raft_running` at 1 than `vtop_meta_raft_voters` says the group has, learners left out. It needs all voters of a group scraped under one `job`. It does not see a restart loop that scrapes now and then find up, so alert on restarts too |
| [VtopEpochHistoryBroken](runbooks.md#vtopepochhistorybroken) | page | A data node replica's epoch history is broken (`vtop_broker_epoch_history_broken` is 1) for a minute: it may have a hole, so the replica gets no replication session until it is repaired |
| [VtopEpochHistoryWritePending](runbooks.md#vtopepochhistorywritepending) | page | The disk has refused a write to a data node replica's epoch history (`vtop_broker_epoch_history_write_pending` is 1) for 5 minutes, usually because it is full: free space, then wait; the replica rejoins by itself |
| [VtopFollowerDisconnected](runbooks.md#vtopfollowerdisconnected) | ticket | Any one follower without a lasting replication stream for 2 minutes, whatever the replica count: `vtop_broker_follower_connected` is 0, or is 1 at fewer than half the scrapes of the last 10 minutes. Not while its lag is falling (`vtop_broker_follower_lag_records`) |
| [VtopRangeShortOfReplicas](runbooks.md#vtoprangeshortofreplicas) | page | The range's leader has had no lasting replication stream to so many followers for 10 minutes that one more loss stops writes: one of two for three replicas, two of four for five. A follower counts as missing on the same condition as `VtopFollowerDisconnected`. A change of leader does not start the 10 minutes again |
| [VtopRangeWithoutLeader](runbooks.md#vtoprangewithoutleader) | page | No replica of a range reports `vtop_broker_lease_active` 1 for 2 minutes, whatever the cause. Silent when every replica is down, and when the leader of a range with fixed roles (`role: leader`, `role: follower`) goes: watch `up` |
| [VtopPromotionsRefused](runbooks.md#vtoppromotionsrefused) | page | `vtop_broker_promotion_refusals_total` still rising after 10 minutes: no replica can take the range over, so it has no leader |
| [VtopFencingEpochChurn](runbooks.md#vtopfencingepochchurn) | page | More than 30 new fencing epochs for a range in an hour (`vtop_broker_meta_fencing_epoch`), held for 5 minutes |
| [VtopMetaStateGrowing](runbooks.md#vtopmetastategrowing) | ticket | `vtop_meta_state_records` up by more than 1,000 in 6 hours and still rising, or `vtop_meta_snapshot_bytes` over 64 MiB, for 2 hours |
| [VtopMetaSnapshotLarge](runbooks.md#vtopmetasnapshotlarge) | page | `vtop_meta_snapshot_bytes` over 128 MiB for 10 minutes: above 192 MiB no new consumer group is taken |
| [VtopMetaGroupsRefused](runbooks.md#vtopmetagroupsrefused) | ticket | Any `vtop_meta_group_refusals_total` in an hour: the metadata state is too large for a new consumer group (`what="group"`) or a new partition of one (`what="position"`) |

The thresholds are defaults, listed at the top of the file. The rules route
nowhere by themselves: point Prometheus at your Alertmanager and route on the
`severity` label (`page` or `ticket`).

Three pages show further rules that are examples, not part of the shipped
file, with no unit test or runbook section here: `VtopManifestKeyUnknown` on
[Manifest key rotation](manifest-key-rotation.md#metrics),
`VtopVerificationReceiptsFailing` on
[Verification receipts](verification-receipts.md), and the three
`VtopArchiveScrub*` rules in the
[observability README](../../observability/README.md#archive-scrub), which read
the metrics file `vtopctl scrub` writes rather than the engine's endpoint. Add
them to your own rule files if you use those features.

**Provisioned in the lab.**
[`observability/grafana/provisioning/alerting/vtop-alerts.yaml`](../../observability/grafana/provisioning/alerting/vtop-alerts.yaml)
holds the Grafana rules the optional observability stack loads:

| Rule | Fires on |
|---|---|
| Records lost to retention | Any increase of `vtop_retention_lost_records_total` |
| Range retention blocked | `vtop_broker_retention_blocked` for 15 minutes |
| Range retention failing | `vtop_broker_retention_last_pass_failed` for 10 minutes |
| Follower disconnected | A follower without a lasting replication stream for 2 minutes. The same condition and wait as `VtopFollowerDisconnected` |
| Follower lag growing | Rising `vtop_broker_follower_lag_records` for 15 minutes |
| Follower below the catch-up horizon | `vtop_broker_follower_below_catch_up_horizon` at 1 for 5 minutes |
| Fencing epoch churn | A range's fencing epoch rising by more than 3 within 30 minutes: an earlier, lower-severity sign than `VtopFencingEpochChurn` |
| Promotion boundary stuck | `vtop_broker_boundary_pending` for 2 minutes. [What to do](https://github.com/allamiro/vtop-engine/blob/main/observability/README.md#promotion-boundary-stuck) |
| Metadata leader lost its quorum | `vtop_meta_raft_millis_since_quorum_ack` on the leader past its threshold, for 1 minute |
| Consumer group cursor below log start | A group's committed cursor below the serving replica's log start, for 5 minutes |
| Consumer group near eviction | A group's cursor close to log start, for 15 minutes |

The first rule is about the engine, and overlaps `VtopRetentionLoss`; the rest
are about the cluster plane, and only the two marked above have a counterpart
in the Prometheus rules.

**For the scrub.** `vtopctl scrub` writes its own metrics to a file, and the
[observability README](../../observability/README.md#archive-scrub) has an
example Prometheus rule set for it. See [Scrub and coverage audit](scrub-and-audit.md).

## The lab's Grafana stack

The repository includes an optional Grafana, Alloy, Mimir, Loki and Tempo
stack with provisioned dashboards, for the Docker lab:

```bash
docker compose -f docker-compose.yml -f docker-compose.observability.yml up -d
```

Grafana is then on `http://localhost:3400`. It is a lab: it uses default
credentials and mounts the Docker socket. The dashboards and how to edit them
are in the [observability README](../../observability/README.md).

## Logs

Logs go to stderr. `VTOP_LOG_FORMAT=json` (or `--json`) writes one JSON
object per line, which is what a log pipeline wants. `RUST_LOG` sets the
filter and overrides `--log-level` and `engine.log_level`.

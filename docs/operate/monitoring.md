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
network. It serves 16 connections, at most 8 from one address, each with a
10-second deadline. Everything behind one proxy, NAT or port mapping shares 8
connections, and no key changes that.
For TLS, set `VTOP_METRICS_TLS_CERT` and `VTOP_METRICS_TLS_KEY`, and add
`VTOP_METRICS_TLS_CLIENT_CA` to require client certificates. A renewed certificate
is taken over without a restart if the file also has
[the CA's certificate](../deploy/cluster-plane.md#the-certificate-of-a-metrics-endpoint).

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
| `vtop_source_replay_refused_total` | A failed range its source could not hand back, so it is missing from the archive. For a file that cannot be opened it is counted after five minutes, and the engine still tries. |
| `vtop_recovery_held_total{reason}` | A range recovery held instead of rewinding (#782). `reason="ledger_write_failed"`: the state store refused the replay decision; check its disk, permissions and connectivity. The range is read again with the ranges above it, so nothing is lost. A range of a file or spool below what is already committed is read again only by the next start: keep the file until then. `reason="store_unreadable"`: a batch was stored and verified by an earlier run, and its object could not be read back at this start. It waits and is checked again; see that the engine may read from the store. |
| `vtop_ledger_unreadable_rows_total` | Rows of the state ledger that cannot be read, each counted once a day. Anything above zero has to be put right before the next start, which such a row refuses: see [VtopLedgerRowUnreadable](runbooks.md#vtopledgerrowunreadable). |
| `vtop_verified_batches_waiting{source_type}` | Batches that an earlier run stored and verified, and that still wait to be committed since this start. Nothing is lost. Above zero for long: see [Batches stay VERIFIED](runbooks.md#batches-stay-verified). |
| `vtop_source_read_errors_total` | A source that cannot be read. |
| `vtop_file_delete_waiting_bytes` | With `delete_after_commit`: how much of the files that are due to be deleted is still to be compared with what was archived. If it keeps rising, files arrive faster than they are deleted. |
| `vtop_kafka_longest_wait_seconds` | For how long nothing was read of the Kafka partition that has waited longest although it holds records; 0 when none waits. The WARN line `kafka partitions are still waiting` names it, from ten minutes on. |
| `vtop_last_cycle_timestamp_seconds` | When the engine last finished a pass over its sources. It stands still while one source blocks it. |
| `vtop_replay_required_total`, `vtop_failed_total` | Work repeated, batches failed. |
| `vtop_batch_errors_total` | Batches that ended in an error before they were verified without becoming `failed`: the store did not answer or refused the request that verifies them, the ledger did not take a write, the manifest could not be written to `engine.work_dir`, or the batch's task crashed. Their ranges are read again. A batch is counted here or in `vtop_failed_total`, not in both. |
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
| [VtopEngineDown](runbooks.md#vtopenginedown) | page | `up` of the job `vtop-engine` is 0 for 10 minutes. Set the job's name to yours. It does not see a target that service discovery no longer lists |
| [VtopEngineNotCycling](runbooks.md#vtopenginenotcycling) | page | `vtop_last_cycle_timestamp_seconds` over 30 minutes old, with no commit in 30 minutes, held for 15: a source blocks the engine, or it ends at each start |
| [VtopStreamNotCommitting](runbooks.md#vtopstreamnotcommitting) | page | `vtop_failed_total` or `vtop_batch_errors_total` of a stream rises in every 10 minutes for 30 minutes, and the stream commits nothing |
| [VtopBatchesKeepFailing](runbooks.md#vtopbatcheskeepfailing) | ticket | `vtop_failed_total` or `vtop_batch_errors_total` of a stream rises in every 10 minutes for 2 hours, also when the stream commits |
| [VtopReplayRateSpike](runbooks.md#vtopreplayratespike) | ticket | `vtop_replay_required_total` above 0.01/s and above three times its 6-hour rate |
| [VtopSourceLagGrowing](runbooks.md#vtopsourcelaggrowing) | ticket | `kafka_consumergroup_lag` (kafka-exporter) rising for 30 minutes |
| [VtopSizeOnlyVerification](runbooks.md#vtopsizeonlyverification) | ticket | `vtop_verification_mode{mode="size_only"} == 1` |
| [VtopObjectLockCheckFailed](runbooks.md#vtopobjectlockcheckfailed) | page | Any increase of `vtop_object_lock_checks_total` with a result other than `ok`, or such a series first appearing non-zero |
| [VtopObjectLockFallback](runbooks.md#vtopobjectlockfallback) | ticket | Any increase of `vtop_object_key_decisions_total` with `decision` `fallback_unlocked`, `fallback_lock_mode`, `fallback_hold_missing` or `lock_withheld` over an hour, or such a series first appearing non-zero (#709). `fallback_lock_elapsed` is left out: storage cost, not a finding |
| [VtopRetentionLoss](runbooks.md#vtopretentionloss) | page | Any increase of `vtop_retention_lost_records_total` |
| [VtopSourceReplayRefused](runbooks.md#vtopsourcereplayrefused) | page | Any increase of `vtop_source_replay_refused_total`, or the series first appearing non-zero |
| [VtopRecoveryLedgerWriteFailed](runbooks.md#vtoprecoveryledgerwritefailed) | page | `vtop_recovery_held_total{reason="ledger_write_failed"}` above zero: at startup the state store refused recovery's replay decision (the series appears with the first hold, so the rule fires on the value, until a restart that holds nothing) |
| [VtopLedgerRowUnreadable](runbooks.md#vtopledgerrowunreadable) | page | `vtop_ledger_unreadable_rows_total` above zero: a value in the ledger was changed by hand or is damaged. The counter starts at zero with the engine, so the rule fires on the value, until a restart |
| [VtopBucketVersioningPaused](runbooks.md#vtopbucketversioningpaused) | page | `vtop_bucket_versioning_paused` above zero for 5 minutes: with `upload.require_object_versioning` set, a bucket stopped keeping object versions and the engine stopped writing to it |
| [VtopMultipartSessionsPiling](runbooks.md#vtopmultipartsessionspiling) | ticket | A session kept 30 to 36 hours ago (past the 24 h abandon window and the 6 h sweep interval), and none resumed or swept for 36 hours |
| [VtopStateStoreWritesSlow](runbooks.md#vtopstatestorewritesslow) | ticket | More than 5% of the batches committed in 15 minutes spent over a second in their ledger writes (`vtop_stage_duration_seconds{stage="state_write"}`), held for 15 minutes |
| [VtopSourceReadErrors](runbooks.md#vtopsourcereaderrors) | page | `vtop_source_read_errors_total` rises in every 5 minutes for 20 minutes: reads of one source, or of several in turn, have failed for over 15 minutes. All source types. With passes more than 5 minutes apart, raise the window and the hold |
| [VtopSourcePatternEmpty](runbooks.md#vtopsourcepatternempty) | ticket | `vtop_source_patterns_empty` above zero for 30 minutes: a pattern of the file or syslog spool source matches no file, or no Kafka topic is there to read, so nothing is archived for it. A log disk that is not mounted looks like this |
| [VtopKafkaTopicNotListed](runbooks.md#vtopkafkatopicnotlisted) | ticket | Any `vtop_kafka_partition_events_total{event="not_listed"}`: the brokers no longer list a topic the engine reads. It was deleted, or the engine's principal may no longer describe it |
| [VtopKafkaPartitionUnreadable](runbooks.md#vtopkafkapartitionunreadable) | page | `vtop_kafka_partition_events_total{event="unreadable"}` rises for 5 minutes: the next batch of a Kafka partition is damaged or cannot be decompressed, or its leader refuses the fetch. The partition is left out, and every other one is read |
| [VtopKafkaPartitionWaiting](runbooks.md#vtopkafkapartitionwaiting) | ticket | `vtop_kafka_longest_wait_seconds` above 1,800 for 2 minutes: a Kafka partition holds records, and none was read of it for half an hour. The topic's retention can remove them |
| [VtopKafkaTransactionOpen](runbooks.md#vtopkafkatransactionopen) | ticket | `vtop_kafka_partition_events_total{event="open_transaction"}` rises: a transaction in a Kafka partition has been open for over 20 minutes, and nothing from its first record on can be read |
| [VtopKafkaTopicRecreated](runbooks.md#vtopkafkatopicrecreated) | page | Any `vtop_kafka_partition_events_total{event="recreated_or_truncated"}`: a topic was deleted and recreated, or its log cut short. A recreated topic is read from its beginning if the broker gives topic ids; otherwise records of the new log can be skipped. Kafka only |
| [VtopRecordedObjectRejected](runbooks.md#vtoprecordedobjectrejected) | ticket | Any `vtop_object_key_decisions_total{decision="adopt_rejected"}` over an hour: an object an earlier attempt uploaded is damaged, gone or unconfirmed. Backends `awscli`, `minio` and `s3cmd`, all source types |
| [VtopFileOpenedAtDelete](runbooks.md#vtopfileopenedatdelete) | page | Any `vtop_file_delete_decisions_total{outcome="opened_at_unlink"}`: a process opened a file as `delete_after_commit` removed it, and what it writes is not archived. The file source only |
| [VtopFileNotArchived](runbooks.md#vtopfilenotarchived) | ticket | Any `vtop_file_delete_decisions_total{outcome="not_archived"}` over an hour: `delete_after_commit` kept a file because a part of it is not in the archive, or not as the file holds it. The file source only |
| [VtopRecoverySizeOnly](runbooks.md#vtoprecoverysizeonly) | ticket | `vtop_recovery_rechecks_total{verification_class="strong", result="size_only"}` above zero: at this start the store could confirm only the size of batches verified strongly. Fires on the value, until a restart that finds none. All source types |
| [VtopManifestAuthenticationFailed](runbooks.md#vtopmanifestauthenticationfailed) | page | Any `vtop_manifest_authentications_total` with `result` `failed` or `unknown_key`. `retired_key` is left out: it is expected after a key is withdrawn. All source types |
| [VtopAuditWriteFailed](runbooks.md#vtopauditwritefailed) | ticket | Any `vtop_audit_write_failures_total` over an hour, on an engine or a node |
| [VtopCertificateEndsSoon](runbooks.md#vtopcertificateendssoon) | ticket | A TLS certificate that a process has loaded ends in less than 14 days (`vtop_tls_certificate_not_after_timestamp_seconds`), held for 15 minutes: its own (`part="cert"`) or a CA it trusts (`part="ca"`). Nodes, and the engine's metrics endpoint. A renewed file clears it once the process has taken it over |
| [VtopCertificateEnding](runbooks.md#vtopcertificateending) | page | The same for a process's own certificate with less than 2 days left, or none, held for 5 minutes. An ended CA does not page: it stops no connection between VTOP processes |
| [VtopMetaRaftStopped](runbooks.md#vtopmetaraftstopped) | page | `vtop_meta_raft_running` was 0 at a scrape in the last 10 minutes: a metadata node hit an error its Raft core cannot continue from, a full disk above all, and ends its process. A node that ends between two scrapes leaves no 0: the next alert has that |
| [VtopMetaVoterMissing](runbooks.md#vtopmetavotermissing) | page | For 10 minutes fewer nodes had `vtop_meta_raft_running` at 1 than `vtop_meta_raft_voters` says the group has, learners left out. It needs all voters of a group scraped under one `job`. It does not see a restart loop that scrapes now and then find up, so alert on restarts too |
| [VtopEpochHistoryBroken](runbooks.md#vtopepochhistorybroken) | page | A data node replica's epoch history is broken (`vtop_broker_epoch_history_broken` is 1) for a minute: it may have a hole, so the replica gets no replication session until it is repaired |
| [VtopEpochHistoryWritePending](runbooks.md#vtopepochhistorywritepending) | page | The disk has refused a write to a data node replica's epoch history (`vtop_broker_epoch_history_write_pending` is 1) for 5 minutes, usually because it is full: free space, then wait; the replica rejoins by itself |
| [VtopMetadataBehind](runbooks.md#vtopmetadatabehind) | page | For a minute metadata has had the range at a lower fencing epoch than a replica has (`vtop_broker_metadata_behind` is 1, from v0.14.0): metadata was put back from an older copy, the node asks other metadata, or a replica has a higher `fencing_epoch` in its configuration. The node that reports it does not follow that metadata, until an operator names it with `promote-unproven`: then it can lead while the alert still fires. If the leader finds it too, the range has no leader |
| [VtopRangeLogFailing](runbooks.md#vtoprangelogfailing) | page | For a minute the storage under a replica has refused an operation on the range's log (`vtop_broker_log_failing` is 1): `append`, `read`, `producer_epoch` or `leader_history` (a damaged file that no leader has written anew), in the label `operation`. A leader keeps its lease meanwhile |
| [VtopFollowerDisconnected](runbooks.md#vtopfollowerdisconnected) | ticket | Any one follower without a lasting replication stream for 2 minutes, whatever the replica count: `vtop_broker_follower_connected` is 0, or is 1 at fewer than half the scrapes of the last 10 minutes. Not while its lag is falling (`vtop_broker_follower_lag_records`) |
| [VtopFollowerLagGrowing](runbooks.md#vtopfollowerlaggrowing) | ticket | The lowest `vtop_broker_follower_lag_records` of the last 5 minutes is above the highest of the 5 minutes that ended 10 minutes ago, at every check for 15 minutes |
| [VtopRangeShortOfReplicas](runbooks.md#vtoprangeshortofreplicas) | page | The range's leader has had no lasting replication stream to so many followers for 10 minutes that one more loss stops writes: one of two for three replicas, two of four for five. A follower counts as missing on the same condition as `VtopFollowerDisconnected`. A change of leader does not start the 10 minutes again |
| [VtopRangeWithoutLeader](runbooks.md#vtoprangewithoutleader) | page | No replica of a range reports `vtop_broker_lease_active` 1 for 2 minutes, whatever the cause. Silent when every replica is down, and when the leader of a range with fixed roles (`role: leader`, `role: follower`) goes: watch `up` |
| [VtopJournalNearlyFull](runbooks.md#vtopjournalnearlyfull) | ticket | For 15 minutes a journal of a range has been more than 75% full (`vtop_broker_journal_fill_ratio`): the epoch history, which grows with every change of leader and which nothing shortens, or the producer epoch journal, which shortens itself and still needs most of what it holds |
| [VtopReplicaSetMismatch](runbooks.md#vtopreplicasetmismatch) | ticket | For an hour a data node's configured replica set has not been the one metadata records for its range (`vtop_broker_replica_set_mismatch` is 1), so it cannot take over. The hour does not run while the range's leader fills a new member |
| [VtopPromotionsRefused](runbooks.md#vtoppromotionsrefused) | page | `vtop_broker_promotion_refusals_total` still rising after 10 minutes: no replica can take the range over, so it has no leader |
| [VtopFencingEpochChurn](runbooks.md#vtopfencingepochchurn) | page | More than 30 new fencing epochs for a range in an hour (`vtop_broker_meta_fencing_epoch`), held for 5 minutes |
| [VtopMetaStateGrowing](runbooks.md#vtopmetastategrowing) | ticket | `vtop_meta_state_records` up by more than 1,000 in 6 hours and still rising, or `vtop_meta_snapshot_bytes` over 64 MiB, for 2 hours |
| [VtopMetaSnapshotLarge](runbooks.md#vtopmetasnapshotlarge) | page | `vtop_meta_snapshot_bytes` over 128 MiB for 10 minutes: above 192 MiB no new consumer group is taken |
| [VtopMetaGroupsRefused](runbooks.md#vtopmetagroupsrefused) | ticket | Any `vtop_meta_group_refusals_total` in an hour: the metadata state is too large for a new consumer group (`what="group"`) or a new partition of one (`what="position"`) |
| [VtopMetaLeaderWithoutQuorum](runbooks.md#vtopmetaleaderwithoutquorum) | page | A metadata node leads and no quorum has answered it for 10 seconds (`vtop_meta_raft_millis_since_quorum_ack`), or ever, for a minute |
| [VtopPromotionBoundaryStuck](runbooks.md#vtoppromotionboundarystuck) | page | `vtop_broker_boundary_pending` is 1 for 2 minutes: the range's new leader refuses reads |
| [VtopWriteWithoutLease](runbooks.md#vtopwritewithoutlease) | page | Any `vtop_broker_replica_writes_refused_total{reason="not_lease_holder"}`: a node without the lease tried to write. A healthy cluster never counts one |
| [VtopReplicaLeaseUnread](runbooks.md#vtopreplicaleaseunread) | ticket | `vtop_broker_replica_writes_refused_total{reason="lease_view_inactive"}` rising for 15 minutes: the replica cannot confirm the lease and acknowledges nothing. It clears when the leader sends nothing more |
| [VtopFollowerBelowCatchUpHorizon](runbooks.md#vtopfollowerbelowcatchuphorizon) | ticket | `vtop_broker_follower_below_catch_up_horizon` is 1 for 5 minutes: the follower has to be rebuilt |
| [VtopRetentionBlocked](runbooks.md#vtopretentionblocked) | ticket | `vtop_broker_retention_blocked` is 1 for 15 minutes: the range stays above its retention bound on a node. The value of the last pass: without writes it stays, unless the producer epoch journal is 70% full or more |
| [VtopRetentionFailing](runbooks.md#vtopretentionfailing) | ticket | `vtop_broker_retention_last_pass_failed` is 1 for 10 minutes |
| [VtopGroupCursorBelowLogStart](runbooks.md#vtopgroupcursorbelowlogstart) | ticket | A consumer group's cursor is below the log start of the replica that serves the range, for 5 minutes. The lab's rule for the same thing pages |
| [VtopAuditRecordsMissing](runbooks.md#vtopauditrecordsmissing) | ticket | Any `vtop_audit_gaps_total{reason="log_purged"}` over an hour. `snapshot_install` and `tail_evicted` are left out: every added or replaced node has them |

Left out on purpose, because they would mostly be noise: read errors that end
within 15 minutes (the next pass reads the source again),
`vtop_recovery_held_total{reason="newer_manifest"}` (an engine that is older than
the one that wrote the batch: an upgrade question),
`vtop_recovery_held_total{reason="store_unreadable"}` (the batch waits for the
store, and a store that is away stops commits, which `VtopNoCommits` sees), a re-check that `failed` at
startup (the batch is replayed), and `vtop_audit_delivery_lag_entries` (the write
that fails behind it is counted by `VtopAuditWriteFailed`).

The rules watch `vtopctl run` and the nodes. One-shot `vtopctl` commands,
`process-once` and `replay` among them, serve no metrics, so no rule sees them:
use their exit codes and logs. `/readyz` does not tell either: it stays `200 ready`
while the engine cannot read or list its sources, because a restart would not help.

The thresholds are defaults, listed at the top of the file. The rules route
nowhere by themselves: point Prometheus at your Alertmanager and route on the
`severity` label (`page` or `ticket`).

Two pages show further rules that are examples, not part of the shipped
file, with no unit test or runbook section here:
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
| Range retention blocked | `vtop_broker_retention_blocked` for 15 minutes. As `VtopRetentionBlocked` |
| Range retention failing | `vtop_broker_retention_last_pass_failed` for 10 minutes. As `VtopRetentionFailing` |
| Follower disconnected | A follower without a lasting replication stream for 2 minutes. The same condition and wait as `VtopFollowerDisconnected` |
| Follower lag growing | A slope of `vtop_broker_follower_lag_records` above zero for 15 minutes. `VtopFollowerLagGrowing` asks for more, so that the usual ups and downs do not fire it |
| Follower below the catch-up horizon | `vtop_broker_follower_below_catch_up_horizon` at 1 for 5 minutes. As `VtopFollowerBelowCatchUpHorizon` |
| Fencing epoch churn | A range's fencing epoch rising by more than 3 within 30 minutes: an earlier, lower-severity sign than `VtopFencingEpochChurn` |
| Promotion boundary stuck | `vtop_broker_boundary_pending` for 2 minutes. [What to do](https://github.com/allamiro/vtop-engine/blob/main/observability/README.md#promotion-boundary-stuck). As `VtopPromotionBoundaryStuck` |
| Metadata leader lost its quorum | `vtop_meta_raft_millis_since_quorum_ack` on the leader past its threshold, for 1 minute. As `VtopMetaLeaderWithoutQuorum` |
| Consumer group cursor below log start | A group's committed cursor below the serving replica's log start, for 5 minutes. As `VtopGroupCursorBelowLogStart`, which is a ticket |
| Consumer group near eviction | A group's cursor close to log start, for 15 minutes |

The first rule is about the engine, and overlaps `VtopRetentionLoss`; the rest
are about the cluster plane. Only *Consumer group near eviction* has no
counterpart in the Prometheus rules.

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

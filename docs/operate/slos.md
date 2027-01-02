# Service level objectives

What the shipped alert rules
([`observability/prometheus/vtop-rules.yaml`](../../observability/prometheus/vtop-rules.yaml))
protect, stated as objectives. The targets are **defaults to tune** to your
sources and store, not measured guarantees: each is tied to a metric the engine
or its lab exports, and to the alert that fires when it is missed. Each alert's
section in [Alert runbooks](runbooks.md) says what to do.

| Objective | Target (default) | Window | Metric | Alert |
|---|---|---|---|---|
| Verification failures | Zero tolerated | Any 10 minutes, and a series that first appears non-zero | `vtop_verification_failures_total` | [VtopVerificationFailures](runbooks.md#vtopverificationfailures) (page) |
| Commit freshness | An engine holding data commits a batch at least every 30 minutes | 10 minutes without a commit, held for 20 | `vtop_commits_total`, `vtop_inflight_batches` | [VtopNoCommits](runbooks.md#vtopnocommits) (page) |
| Engine up | Every engine answers its scrapes | Held for 10 minutes | `up` (Prometheus) | [VtopEngineDown](runbooks.md#vtopenginedown) (page) |
| Sources visited | A pass over all sources finishes at least every 30 minutes, or batches commit meanwhile | 30 minutes, held for 15 | `vtop_last_cycle_timestamp_seconds`, `vtop_commits_total` | [VtopEngineNotCycling](runbooks.md#vtopenginenotcycling) (page) |
| Every stream commits | No stream with failed batches and no commit | 10 minutes, held for 30 | `vtop_failed_total`, `vtop_batch_errors_total`, `vtop_commits_total` | [VtopStreamNotCommitting](runbooks.md#vtopstreamnotcommitting) (page) |
| No lasting failure inside a stream | No 2 hours with a failed batch in every 10 minutes | 10 minutes, held for 2 hours | `vtop_failed_total`, `vtop_batch_errors_total` | [VtopBatchesKeepFailing](runbooks.md#vtopbatcheskeepfailing) (ticket) |
| Replay rate | Below 0.01 replays per second per stream, or below three times the stream's own rate over the previous 6 hours | 15 minutes | `vtop_replay_required_total` | [VtopReplayRateSpike](runbooks.md#vtopreplayratespike) (ticket) |
| Source lag | Kafka consumer lag of the engine's group not rising for more than 30 minutes | 15-minute slope, held for 30 | `kafka_consumergroup_lag` (kafka-exporter, not the engine) | [VtopSourceLagGrowing](runbooks.md#vtopsourcelaggrowing) (ticket) |
| Retention loss | Zero records lost to source retention | Any 15 minutes | `vtop_retention_lost_records_total` | [VtopRetentionLoss](runbooks.md#vtopretentionloss) (page) |
| Ranges missing after a failure | Zero ranges a source refuses to hand back | Any 15 minutes, and a series that first appears non-zero | `vtop_source_replay_refused_total` | [VtopSourceReplayRefused](runbooks.md#vtopsourcereplayrefused) (page) |
| Recovery's replay decisions recorded | Zero ranges held because the state store refused the write | From the start that held them until the next start | `vtop_recovery_held_total{reason="ledger_write_failed"}` | [VtopRecoveryLedgerWriteFailed](runbooks.md#vtoprecoveryledgerwritefailed) (page) |
| Every ledger row can be read | Zero rows with a value that is not of its column | From the first read that met it until the next start | `vtop_ledger_unreadable_rows_total` | [VtopLedgerRowUnreadable](runbooks.md#vtopledgerrowunreadable) (page) |
| Retention under Object Lock | Every check `ok` | Any 15 minutes, and a series that first appears non-zero | `vtop_object_lock_checks_total{result}` | [VtopObjectLockCheckFailed](runbooks.md#vtopobjectlockcheckfailed) (page) |
| Locks kept on replay | No replay finds its object without the lock configured, and no fresh object is withheld | Any hour, and a series that first appears non-zero | `vtop_object_key_decisions_total{decision}` (`fallback_unlocked`, `fallback_lock_mode`, `fallback_hold_missing`, `lock_withheld`) | [VtopObjectLockFallback](runbooks.md#vtopobjectlockfallback) (ticket) |
| Strong verification | On for every production engine | At startup | `vtop_verification_mode{mode}` | [VtopSizeOnlyVerification](runbooks.md#vtopsizeonlyverification) (ticket) |
| Versioned buckets written to | No bucket's writes paused because it stopped keeping object versions (`upload.require_object_versioning`) | Held for 5 minutes (the engine rechecks at most every 60 s) | `vtop_bucket_versioning_paused` | [VtopBucketVersioningPaused](runbooks.md#vtopbucketversioningpaused) (page) |
| Incomplete multipart uploads | Kept sessions resumed or swept within the abandon window plus one sweep interval | a session kept 30 to 36 hours ago and nothing resumed or swept for 36 hours, held for 1 | `vtop_multipart_sessions_total{outcome}` | [VtopMultipartSessionsPiling](runbooks.md#vtopmultipartsessionspiling) (ticket) |
| State-store write latency | At least 95% of committed batches spend under 1 s in their ledger writes | 15 minutes, held for 15 | `vtop_stage_duration_seconds{stage="state_write"}` | [VtopStateStoreWritesSlow](runbooks.md#vtopstatestorewritesslow) (ticket) |
| Sources read | No 15 minutes with a failed read in every 5 | An error in every 5 minutes, held for 20 | `vtop_source_read_errors_total` | [VtopSourceReadErrors](runbooks.md#vtopsourcereaderrors) (page) |
| Sources there | Every pattern of the file and syslog spool sources matches a file, and there is a Kafka topic to read | Held for 30 minutes | `vtop_source_patterns_empty` | [VtopSourcePatternEmpty](runbooks.md#vtopsourcepatternempty) (ticket) |
| Kafka topics stay listed | No topic the engine reads goes missing from the brokers' list | Any hour, and a series that first appears non-zero | `vtop_kafka_partition_events_total{event}` (`not_listed`) | [VtopKafkaTopicNotListed](runbooks.md#vtopkafkatopicnotlisted) (ticket) |
| Kafka partitions can be read | No partition is left out because its next batch cannot be read | Held for 5 minutes | `vtop_kafka_partition_events_total{event}` (`unreadable`) | [VtopKafkaPartitionUnreadable](runbooks.md#vtopkafkapartitionunreadable) (page) |
| Every Kafka partition is read | No partition with records waits for more than half an hour before some are read | Seen waiting for longer | `vtop_kafka_longest_wait_seconds` | [VtopKafkaPartitionWaiting](runbooks.md#vtopkafkapartitionwaiting) (ticket) |
| No transaction holds up a Kafka partition | Every transaction in a topic that is read ends within 20 minutes | Seen open for longer | `vtop_kafka_partition_events_total{event}` (`open_transaction`) | [VtopKafkaTransactionOpen](runbooks.md#vtopkafkatransactionopen) (ticket) |
| Kafka topics stay the same topics | No topic recreated or cut short under a running engine | Any 15 minutes, and a series that first appears non-zero | `vtop_kafka_partition_events_total{event}` (`recreated_or_truncated`) | [VtopKafkaTopicRecreated](runbooks.md#vtopkafkatopicrecreated) (page) |
| Uploaded objects still verify on replay | Zero objects an earlier attempt uploaded that do not verify | Any hour, and a series that first appears non-zero | `vtop_object_key_decisions_total{decision}` (`adopt_rejected`) | [VtopRecordedObjectRejected](runbooks.md#vtoprecordedobjectrejected) (ticket) |
| Files unused when they are deleted | No file opened while `delete_after_commit` removes it | Any 15 minutes, and a series that first appears non-zero | `vtop_file_delete_decisions_total{outcome}` (`opened_at_unlink`) | [VtopFileOpenedAtDelete](runbooks.md#vtopfileopenedatdelete) (page) |
| Deleted files are the archived ones | No file whose delete finds that a part of it is not archived as the file holds it | Any hour, and a series that first appears non-zero | `vtop_file_delete_decisions_total{outcome}` (`not_archived`) | [VtopFileNotArchived](runbooks.md#vtopfilenotarchived) (ticket) |
| Strong batches stay confirmed | No strongly verified batch that recovery can confirm by size only | From the start that found them until the next start | `vtop_recovery_rechecks_total{verification_class,result}` | [VtopRecoverySizeOnly](runbooks.md#vtoprecoverysizeonly) (ticket) |
| Manifests authenticate | Zero manifests with a wrong MAC or an unknown key | Any 15 minutes, and a series that first appears non-zero | `vtop_manifest_authentications_total{result}` | [VtopManifestAuthenticationFailed](runbooks.md#vtopmanifestauthenticationfailed) (page) |
| Audit records written | Zero records a sink could not take | Any hour, and a series that first appears non-zero | `vtop_audit_write_failures_total{sink}` | [VtopAuditWriteFailed](runbooks.md#vtopauditwritefailed) (ticket) |
| Certificates renewed in time | Every loaded TLS certificate has 14 days left | Held for 15 minutes | `vtop_tls_certificate_not_after_timestamp_seconds{plane,part}` | [VtopCertificateEndsSoon](runbooks.md#vtopcertificateendssoon) (ticket) |
| No certificate ends in use | Every certificate a process shows has 2 days left | Held for 5 minutes | `vtop_tls_certificate_not_after_timestamp_seconds{part="cert"}` | [VtopCertificateEnding](runbooks.md#vtopcertificateending) (page) |
| Metadata nodes running | No metadata node's Raft core stops on an error | Any scrape at 0 in the last 10 minutes | `vtop_meta_raft_running` | [VtopMetaRaftStopped](runbooks.md#vtopmetaraftstopped) (page) |
| Metadata voter margin | As many metadata voters running as the group's membership has | Held for 10 minutes | `vtop_meta_raft_voters`, `vtop_meta_raft_running`, `vtop_meta_raft_state{state}` | [VtopMetaVoterMissing](runbooks.md#vtopmetavotermissing) (page) |
| Intact epoch histories | Zero replicas whose epoch history is marked broken | Held for 1 minute | `vtop_broker_epoch_history_broken` | [VtopEpochHistoryBroken](runbooks.md#vtopepochhistorybroken) (page) |
| Epoch histories written | No replica waits for its disk to take a write to its epoch history | Held for 5 minutes | `vtop_broker_epoch_history_write_pending` | [VtopEpochHistoryWritePending](runbooks.md#vtopepochhistorywritepending) (page) |
| Metadata is as new as the replicas that are seen | No running node from v0.14.0 on reports a newer fencing epoch of its range than metadata. 0 does not prove that metadata is complete | Held for 1 minute | `vtop_broker_metadata_behind` | [VtopMetadataBehind](runbooks.md#vtopmetadatabehind) (page) |
| Every log works | No replica whose storage refuses to write or read its log | Held for 1 minute | `vtop_broker_log_failing` | [VtopRangeLogFailing](runbooks.md#vtoprangelogfailing) (page) |
| Every replica connected | The leader has a lasting replication stream to each follower, or is catching it up | Held for 2 minutes | `vtop_broker_follower_connected`, `vtop_broker_follower_lag_records` | [VtopFollowerDisconnected](runbooks.md#vtopfollowerdisconnected) (ticket) |
| Every follower keeps up | No follower whose lag keeps growing | 5-minute windows 10 minutes apart, held for 15 | `vtop_broker_follower_lag_records` | [VtopFollowerLagGrowing](runbooks.md#vtopfollowerlaggrowing) (ticket) |
| Replica margin | Every replicated range can lose one more replica and keep accepting writes | Held for 10 minutes | `vtop_broker_follower_connected`, `vtop_broker_follower_lag_records`, `vtop_broker_lease_active` | [VtopRangeShortOfReplicas](runbooks.md#vtoprangeshortofreplicas) (page) |
| Range has a leader | Every range has a replica that leads and may serve | Held for 2 minutes | `vtop_broker_lease_active` | [VtopRangeWithoutLeader](runbooks.md#vtoprangewithoutleader) (page) |
| Every replica can take over | Each data node is configured with the replica set metadata records for its range | Held for 1 hour, which does not run while a new member is filled | `vtop_broker_replica_set_mismatch`, `vtop_broker_lease_active`, `vtop_broker_follower_connected`, `vtop_broker_follower_lag_records` | [VtopReplicaSetMismatch](runbooks.md#vtopreplicasetmismatch) (ticket) |
| Takeover | A range that loses its leader has another within 10 minutes | A refusal every 5 minutes, held for 10 | `vtop_broker_promotion_refusals_total{reason}` | [VtopPromotionsRefused](runbooks.md#vtoppromotionsrefused) (page) |
| Room in the journals | No journal of a range more than 75% full | Held for 15 minutes | `vtop_broker_journal_fill_ratio{journal}` | [VtopJournalNearlyFull](runbooks.md#vtopjournalnearlyfull) (ticket) |
| Stable leadership | At most 30 fencing epochs an hour per range | 1 hour, held for 5 minutes | `vtop_broker_meta_fencing_epoch` | [VtopFencingEpochChurn](runbooks.md#vtopfencingepochchurn) (page) |
| Bounded metadata state | At most 1,000 new records in 6 hours, and a snapshot under 64 MiB | 6 hours, held for 2 | `vtop_meta_state_records`, `vtop_meta_snapshot_bytes` | [VtopMetaStateGrowing](runbooks.md#vtopmetastategrowing) (ticket) |
| Metadata snapshot well below its limits | The newest snapshot under 128 MiB; no new consumer group is taken over 192 MiB | Held for 10 minutes | `vtop_meta_snapshot_bytes` | [VtopMetaSnapshotLarge](runbooks.md#vtopmetasnapshotlarge) (page) |
| Room for consumer groups | No new group, and no new partition of a known one, refused | Any hour, and a series that first appears non-zero | `vtop_meta_group_refusals_total{what}` | [VtopMetaGroupsRefused](runbooks.md#vtopmetagroupsrefused) (ticket) |
| Metadata leader with a quorum | A metadata leader is answered by a quorum at least every 10 seconds | Held for 1 minute | `vtop_meta_raft_millis_since_quorum_ack`, `vtop_meta_raft_state{state}` | [VtopMetaLeaderWithoutQuorum](runbooks.md#vtopmetaleaderwithoutquorum) (page) |
| Reads after a change of leader | A new leader proves its newest records within 2 minutes | Held for 2 minutes | `vtop_broker_boundary_pending` | [VtopPromotionBoundaryStuck](runbooks.md#vtoppromotionboundarystuck) (page) |
| Only the lease holder writes | Zero writes from a node without the lease | Any 15 minutes | `vtop_broker_replica_writes_refused_total{reason}` (`not_lease_holder`) | [VtopWriteWithoutLease](runbooks.md#vtopwritewithoutlease) (page) |
| Replicas can read the lease | No replica refuses writes for want of the lease for 15 minutes | A refusal in every 5 minutes, held for 15 | `vtop_broker_replica_writes_refused_total{reason}` (`lease_view_inactive`) | [VtopReplicaLeaseUnread](runbooks.md#vtopreplicaleaseunread) (ticket) |
| Followers can catch up | No follower further behind than the leader's log reaches | Held for 5 minutes | `vtop_broker_follower_below_catch_up_horizon` | [VtopFollowerBelowCatchUpHorizon](runbooks.md#vtopfollowerbelowcatchuphorizon) (ticket) |
| Ranges within their bound | Retention brings each range under its bound | Held for 15 minutes | `vtop_broker_retention_blocked{reason}` | [VtopRetentionBlocked](runbooks.md#vtopretentionblocked) (ticket) |
| Retention works | The last retention pass of each range succeeded | Held for 10 minutes | `vtop_broker_retention_last_pass_failed` | [VtopRetentionFailing](runbooks.md#vtopretentionfailing) (ticket) |
| Consumers ahead of retention | No consumer group's next record already removed | Held for 5 minutes | `vtop_meta_group_cursor_offset`, `vtop_broker_log_start_offset`, `vtop_broker_lease_active`, `vtop_broker_boundary_pending` | [VtopGroupCursorBelowLogStart](runbooks.md#vtopgroupcursorbelowlogstart) (ticket) |
| Complete audit trail | Zero applied records a metadata node can no longer write | Any hour, and a series that first appears non-zero | `vtop_audit_gaps_total{reason}` (`log_purged`) | [VtopAuditRecordsMissing](runbooks.md#vtopauditrecordsmissing) (ticket) |

## How to read them

- **Zero-tolerance objectives** (verification failures, retention loss,
  refused replays) have no error budget: each event is either data the engine
  refused to commit or data that is missing from the archive. They page on the
  first event.
- **Commit freshness** is about an engine that has data and is not archiving
  it. An idle source is not a miss: the alert only counts an engine with
  batches in memory (`vtop_inflight_batches` above zero).
- **Replay rate** has both a floor and a baseline so that a stream that always
  replays a little does not page, and one that never replays does not need to
  reach a high rate before it is noticed.
- **State-store write latency** is per batch: the time of all the ledger
  writes one committed batch made, about eight, two of them synced. The
  second is a default for a local disk or a nearby PostgreSQL server; a
  store known to be slower needs its own number. An engine with no committed
  batch in the window has no ratio, so an idle engine never raises it.
- **Source lag** depends on kafka-exporter (the lab runs it in
  `docker-compose.observability.yml`); the engine exports no lag of its own.
  Without the exporter there is no data and the alert stays silent.

## Tuning

The thresholds and windows are listed at the top of the rules file, each with
the one alert that uses it. To change one, edit the rule, copy the file to
`helm/vtop/files/vtop-rules.yaml` (CI fails when the two differ), and update
its unit test in `observability/prometheus/tests/vtop-rules.test.yaml`, which
pins the boundary each alert fires at. Run the tests with:

```bash
docker run --rm --network none -v "$PWD/observability/prometheus:/rules:ro" -w /rules \
  --entrypoint promtool prom/prometheus:v3.15.1 test rules tests/vtop-rules.test.yaml
```

Counters are per engine process and restart at zero, so a restart inside a
window can hide an event from an `increase()`. Most of the zero-tolerance
rules also fire on a series that is above zero now and was absent one window ago.
That catches a counter that first appears with its first event. It also catches
an event soon after a restart, but up to one window late, and not at all if the
restart fell between two scrapes and the count came back to what it was. The
durable record of each event is the engine's log line beside the count.

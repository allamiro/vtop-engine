# VTOP observability stack (optional)

Grafana **Alloy** (collect) → **Mimir** (metrics) / **Loki** (logs) / **Tempo**
(traces), with **Grafana** on top. Entirely optional: the lab runs fine without
it.

## Bring it up

```bash
docker compose -f docker-compose.yml -f docker-compose.observability.yml up -d
```

| UI | URL | Login |
|---|---|---|
| **Grafana** | http://localhost:3400 | `admin` / `admin` (anonymous viewing enabled) |
| **Alloy** (which targets are actually UP) | http://localhost:12345 | — |

Datasources are **provisioned as code**; dashboards are **seeded via the API**
(so they stay editable — see [Editing dashboards](#editing-dashboards)). Nothing
to click either way.

> Ports are deliberately off the defaults (3400, not 3000): 3000/8080 collide
> with almost every other local stack.

## Dashboards

Start with **VTOP Engine** — it is the only one about the thing that matters.

| Dashboard | Answers |
|---|---|
| **VTOP Engine** | Is the engine healthy, is the invariant holding, where is time going? Built entirely on the engine's **own** metrics. |
| VTOP — Safety & invariant | Verification failures, backend-limited verifications, replays, recovery. |
| VTOP — Overview | One screen: is data flowing end to end? |
| VTOP — Pipeline performance | Throughput, compression, per-stage latency. |
| VTOP — Pipeline flow (live) | SCADA-style diagram of the whole path with live numbers on the arrows, built with the core **Canvas** panel. |
| VTOP — Pipeline flow (draw.io) | The same path as a draw.io SVG driven by the **Flow** panel (`andrewbmchugh-flow-panel`) — the maintained, React successor to the AngularJS flowcharting plugin (AngularJS is disabled by default in Grafana 11 and removed in Grafana 12+, so the old plugin will not load on the lab's Grafana 13). Auto-installed via `GF_INSTALL_PLUGINS`. |
| VTOP — Kafka source | Consumer lag (the invariant seen from Kafka), topics. |
| VTOP — Object storage | Objects/bytes stored, S3 request and error rates. |
| VTOP — Logs | Raw structured events; where the high-cardinality detail lives. |

## What each component actually exposes

This mattered enough to check rather than assume:

| Component | Metrics | Logs | Traces |
|---|---|---|---|
| **VTOP engine** | ✅ **native Prometheus** (`/metrics`, opt-in via `VTOP_METRICS_ADDR`) | ✅ structured events | ✅ **OTLP spans** per batch, recovery row and scrub check, plus OTLP metrics (opt-in via `OTEL_EXPORTER_OTLP_ENDPOINT`, [below](#opentelemetry)) |
| MinIO | ✅ native Prometheus | ✅ | — |
| Kafka | ⚠️ JMX only → `kafka-exporter` sidecar translates it | ✅ | — |
| rsyslog | ⚠️ `impstats` only | ✅ | — |

The engine used to be the **only** component with no metrics — the one whose
correctness the whole protocol is about. That is what issue #46 fixed.

## The engine's metrics

Exposed at `VTOP_METRICS_ADDR` (the lab sets `0.0.0.0:9090`). Nothing listens
unless it is set.

```
GET /metrics   Prometheus text format
GET /healthz   liveness
GET /readyz    readiness
```

| Metric | Type | Why it exists |
|---|---|---|
| `vtop_batches_total{state}` | counter | The pipeline funnel: where batches stop |
| `vtop_verified_total` | counter | Batches that passed verification |
| `vtop_commits_total` | counter | **Must never exceed `verified_total`** — the invariant, measurable |
| `vtop_verification_failures_total` | counter | **Any non-zero value is an incident** |
| `vtop_verification_backend_limited_total` | counter | Size-only verification acceptances under `upload.require_strong_verification: false`, counted where `vtop_verified_total` counts verifications: when the running engine marks a batch VERIFIED on a size-only result, and when recovery (or a later pass settling a row it held back) commits a row the ledger records as verified `size_only` - even if the opt-out has been turned off since, as long as its re-check still lets it commit (#664; a row from before #664, with no class, is counted by recovery's storage re-check, as before; a row recovery holds back under a lower incomplete range is logged, not counted). Each is also a WARN with its batch id, and each **accepts same-size corruption** (#629) |
| `vtop_verification_mode{tenant,mode}` | gauge | Set once at startup: `mode="size_only"` is 1 when `upload.require_strong_verification` is false, `mode="strong"` is 1 otherwise. Alert on `vtop_verification_mode{mode="size_only"} == 1` to catch a lab setting left in production before any batch moves. Exported by `vtopctl run` only, like every series here; the one-shot `process-once` and `replay` serve no endpoint and log the startup WARN instead (#629) |
| `vtop_object_lock_mode{tenant,mode}` | gauge | The S3 Object Lock profile the engine started with (#684): `mode="governance"` or `mode="compliance"` is 1 with `upload.object_lock` set, `mode="off"` is 1 without it; the others read 0. Set once at startup by `run`, like `vtop_verification_mode` |
| `vtop_server_side_encryption_mode{tenant,mode}` | gauge | The server-side encryption the engine writes under, from `upload.server_side_encryption.mode`: `mode="none"`, `"sse-s3"` or `"sse-kms"` is 1 for the configured one and the others read 0. Set once at startup by `run`, like `vtop_verification_mode`. A write whose stored object is not reported as encrypted the way it was asked for fails verification and counts in `vtop_verification_failures_total` |
| `vtop_object_lock_checks_total{tenant,result}` | counter | Object Lock checks (#684), primed at zero at startup: one per object and per manifest a batch wrote or reused under the profile, by `result` (a replay's look at an object before reusing it, #709, is a key decision in `vtop_object_key_decisions_total` and is counted here only when the read fails, as `error`): `ok`; `missing`, `mode_mismatch`, `too_short`, `legal_hold_missing` (the store did not keep the retention asked for: the batch failed, is replayed, and `vtop_verification_failures_total` counts it too); `error` (the retention could not be read, or the backend asked for none); `bucket_not_locked` (a batch refused at the first upload to a templated bucket without Object Lock); `store_unsupported` (the same, on a store that answered "not implemented" to the Object Lock check, #722). **Alert on any increase of a result other than `ok`.** Each failure is an ERROR `object_lock_check_failed` (or `object_lock_bucket_refused`) event with the batch id, URI and result |
| `vtop_replay_required_total` | counter | Work being repeated |
| `vtop_file_delete_decisions_total{outcome}` | counter | Every `sources.file.delete_after_commit` decision about a fully archived file (#619): `deleted`, `deleted_unchecked` (deleted under `sources.file.delete_without_open_check` with no lease, so nothing proved that no process had it open), or why it was kept - `appended`, `shorter`, `other_file`, `rewritten`, `unprovable`, `metadata_changed`, `links_changed` (its link count changed: another name of it was deleted, or a hard link made), `gone`, `symlink`, `open`, `no_open_check`, `rename_refused`, `failed`, `stale_commit`, `archive_missing` (an earlier run archived a part of it and the store says that an object or manifest of it does not exist: the file can be the only copy), `archive_unknown` (the store gave no answer about them, or the ledger has a batch of the file that failed or is not finished and whose range is not archived; it is asked again), `not_archived` (a failed range of it was given up, and what is left of that range is in this file only; or its bytes are not the ones that were archived, because a part of it was written after it had been read). `unprovable` is also a file that no digest was recorded of, `metadata_changed` one whose times moved after it was read (it was compared too, if there is a digest, and is the same; with other bytes it is `not_archived`), and `failed` also one that could not be read again for the comparison - plus `leftover_archived` (a file found under a delete's hidden name, archived as its own source) and `opened_at_unlink` (an open reached the file between the final check and the unlink; an error is logged, and what that process writes is not archived - or a warning, when the file keeps another hard link that is a source this engine reads). An `opened_at_unlink` delete is also counted as `deleted`, so do not add the two to count deletes. Each count has a log line naming the path, what happened and what to do. A rising `no_open_check`, `rename_refused`, `unprovable` or `metadata_changed` means files that stay until the operator acts, and no alert covers them. `VtopFileOpenedAtDelete` fires on `opened_at_unlink`, and `VtopFileNotArchived` on `not_archived`. Alert on `increase(vtop_file_delete_decisions_total{outcome="deleted_unchecked"}[1h]) > 0` yourself if you use that opt-in: an operator is living with the opt-in's two windows (see `delete_without_open_check`) |
| `vtop_file_delete_waiting_bytes` | gauge | Bytes of the files that `sources.file.delete_after_commit` is due to delete and has still to compare with what was archived, after the last pass. Above zero for a while after many or large files became due. If it rises over hours, files arrive faster than they are compared, and the source disk fills up. No alert, since how fast it may rise depends on the disk; `min_over_time(vtop_file_delete_waiting_bytes[6h]) > 0` is one to start from |
| `vtop_recovery_rechecks_total` | counter | VERIFIED batches recovery re-checked against storage at startup (#664), labelled by `verification_class` - the class the ledger recorded the batch was verified with: `strong`, `size_only`, or `unknown` for a row from before #664 or one carrying a class a newer release wrote - and `result`, what the re-check found: `strong`, `size_only`, `failed`, `unsupported_version`, or `unreadable` (the store gave no answer about the object, so the row stays VERIFIED). A row held back is re-checked, and counted, at every restart; one that waits for the store also each time the running engine asks again. `VtopRecoverySizeOnly` fires on `verification_class="strong", result="size_only"`: content verified strongly that the store can no longer confirm (the commit is still counted as strong, and logged as a WARN with the batch id); restore checksum support on the backend (checksums enabled, a backend that can hash the stored bytes), then run `vtopctl scrub`, which uses the same check |
| `vtop_recovery_unsupported_manifest_total` | counter | VERIFIED batches whose manifest recovery found to be from a newer release than the engine reads (#671), proven to be the writer's pinned version. They are left VERIFIED (or retired SUPERSEDED once their source has committed past them), never replayed. Non-zero means an engine is older than a writer sharing its ledger, which the upgrade order rules out: upgrade that engine |
| `vtop_recovery_held_total{tenant,source_type,reason}` | counter | Ranges recovery held instead of rewinding (#639, #782), by `reason`: `ledger_write_failed` (the state store refused the `FAILED` or `REPLAY_REQUIRED` write of the replay decision), `newer_manifest` (a VERIFIED batch written by a newer release, #671) or `store_unreadable` (the object of a VERIFIED batch could not be read back at the start: the source is read again, and the batch waits until the store can be read). A held range holds back every VERIFIED range above it in its source unit, and a rewind above it starts at it instead, so nothing is skipped. A range of a file or spool below what is already committed holds nothing back: only the next start reads it again, so keep its file until then. `ledger_write_failed` above zero means the state store is refusing writes: check its disk, permissions and connectivity. The batch id and the error are in the ERROR line beside it. |
| `vtop_ledger_unreadable_rows_total` | counter | Rows of the state ledger that could not be read, because a value was changed by hand or is damaged. A row and column count once a day. Without labels: the ERROR line `ledger_row_unreadable` names the row. The engine does not start on such a ledger |
| `vtop_recovery_rewinds_lowered_total{tenant,source_type}` | counter | Rewinds recovery applied at the start of a held range of the same source unit below them, instead of their own (#782). Applied at their own start, they moved the read head past the held range. Each one means the held range is read again with the ranges above it, which are archived twice; it follows a `vtop_recovery_held_total` increase and needs no action of its own. |
| `vtop_failed_total` | counter | Batches that hit FAILED |
| `vtop_batch_errors_total` | counter | Batches that ended in an error before they were VERIFIED without reaching FAILED: the store did not answer or refused the request that verifies them (a missing `s3:GetObject`, for example), the ledger did not take a write, the manifest could not be written to `engine.work_dir`, or the batch's task crashed. The range is read again. The ERROR line `batch ended in an error before it was VERIFIED` names each batch. `VtopStreamNotCommitting` and `VtopBatchesKeepFailing` count these like failed ones |
| `vtop_manifest_authentications_total{key_id,result}` | counter | Manifest MAC checks (#685): the engine's read-back of each stored manifest, and recovery's re-check. Each configured key's `ok`/`failed` series, each tombstone's `retired_key` and `other`/`unknown_key` are created at zero at startup, so `increase()` catches the first one. `key_id` is a configured key id, `none` (a key with no id, or a manifest with no id where no key is `legacy`) or `other` (an id this process does not hold); never an id read from a manifest. `result` is `ok`, `failed`, `unknown_key` or `retired_key`. `unknown_key` means a process lacks a key that signed part of the archive: add it as verify-only. `VtopManifestAuthenticationFailed` fires on `failed` and `unknown_key`. Unauthenticated, not corrupt: the scrub and recovery treat it as `unauthenticated`, and their messages name the key id |
| `vtop_manifests_written_total{tenant,version}` | counter | Manifests stored, by the version written (`manifest.write_version`, #671): `0.3` or `0.4`. A `0.4` sample means every reader of the archive must run v0.8.0 or later; v0.7.0 and earlier report those manifests as tampered. The startup INFO line names the version and why |
| `vtop_verification_receipts_total{tenant,result}` | counter | Verification receipts (#671), with `manifest.verification_receipts` on, primed at zero at startup: `written` (by the engine after a batch is VERIFIED), `failed` (it could not be built, stored or, under the Object Lock profile, read back locked; the batch commits regardless, and the WARN `verification_receipt_failed` says why), `repaired` (written by recovery for a VERIFIED batch that had none). Never a batch failure: alert on `increase(...{result="failed"}[1h]) > 0` as a warning, not a page. |
| `vtop_records_total`, `vtop_bytes_in_total`, `vtop_bytes_out_total` | counters | Volume; rates via `rate()` |
| `vtop_stage_duration_seconds{stage}` | histogram | Per-stage latency, p95-able. One sample per stage per committed batch, from the same measurements the `batch_metrics` log line and `process-once` report (`compress`, `checksum`, `object_upload` - skipped when the object was reused - `manifest_upload`, `verify`, `commit` for the source commit, `state_write`). Measured in whole milliseconds, so a stage under 1 ms is a 0 sample |
| `vtop_batch_duration_seconds` | histogram | End to end |
| `vtop_compression_ratio` | histogram | Compression effectiveness |
| `vtop_inflight_batches` | gauge | Accumulated but not sealed |
| `vtop_last_cycle_timestamp_seconds` | gauge | Unix time of the last finished pass over all sources, 0 until the first. An engine that hangs in a pass still answers scrapes; this stands still |
| `vtop_source_files_matched{source_type}` | gauge | Files the patterns of the `file` or `syslog_spool` source match at the last listing. A file that two patterns match counts for each |
| `vtop_source_patterns_empty{source_type}` | gauge | Patterns that match no file at the last listing, so nothing is archived for them: a log disk that is not mounted, a renamed directory, a misspelled path. With `delete_after_commit` only those whose directory is gone. The WARN line names the pattern. For `kafka` it is 1 while no topic is there to read. `VtopSourcePatternEmpty` fires after 30 minutes |
| `vtop_source_open_lines{source_type}` | gauge | Files whose last line has no newline and has not changed for a minute, so that line is not archived. Normal for a log whose writer pauses in the middle of a line; for an exported file it stays until somebody adds the newline. The WARN line names the files. No alert: a program that never ends its files with a newline would keep it firing |
| `vtop_verified_batches_waiting{source_type}` | gauge | VERIFIED batches of an earlier run that this engine has not committed, because the object store could not be read at its start, or because a batch below them in the same source waits. Not lost: each is looked at again, at least once a minute. After five minutes the WARN line `is still not committed` says what they wait for. No alert: when the store is away, `VtopNoCommits` or `VtopBatchesKeepFailing` fires. See [Batches stay VERIFIED](../docs/operate/runbooks.md#batches-stay-verified) |
| `vtop_source_read_errors_total` | counter | An unhealthy source, which is otherwise invisible. Every source type counts here. `VtopSourceReadErrors` fires when errors last 15 minutes. A source that cannot be listed at all (no Kafka broker answers) does not count: the ERROR line `process cycle error` says so |
| `vtop_retention_lost_records_total{tenant,source_type}` | counter | Records the broker's retention removed before the engine read them — **never archived; any increase is an incident** (#98, #454). Charted on the engine dashboard's retention-loss row; the one provisioned alert fires on it. See [retention loss](#retention-loss). |
| `vtop_source_replay_refused_total{tenant,source_type}` | counter | A failed range its source could not hand back for re-reading, so it is **missing from the archive** (#621). For a file, that is a range whose file cannot be proven reachable: truncated or replaced in place, or rotated away and then removed, compressed, copied by `copytruncate`, or truncated before its re-read. A file that is there and cannot be opened or read is counted after five minutes, and that range is still tried, and archived when the file can be read. Primed at zero like the read-error counter; recovery counts it again at every restart while the row stays incomplete. The path is in the ERROR line beside it. |
| `vtop_kafka_longest_wait_seconds` | gauge | For how long the engine has read nothing of the Kafka partition that has waited longest although it holds records; 0 when none waits. One number for the engine, without a label. It is looked at once a minute while passes are made, so it can be a minute low, and it stands still while reading is stopped. Past ten minutes the WARN line `kafka partitions are still waiting` names the partitions with their lag, at most ten and once a minute. `VtopKafkaPartitionWaiting` fires above 30 minutes. Under `auto_offset_reset: latest` a partition counts once it is known where it begins |
| `vtop_kafka_partition_events_total{event}` | counter | Kafka partition-list changes seen while reading, and what the source did (#675): `no_partitions` (asked again next pass), `lookup_failed` (last known list served), `grew`, `new_partition_from_beginning` (also a partition that a start under `latest` finds without an offset in a topic the group has read before), `start_deferred` (asked again; counted per attempt, at most once per partition every 10s), `pinned_before_renewal`, `unreadable` (a partition whose next batch cannot be read, once for each try; `VtopKafkaPartitionUnreadable` fires on it), `open_transaction` (a partition that a transaction has been seen to hold up for over 20 minutes, counted every 5 minutes; `VtopKafkaTransactionOpen` fires on it), `not_listed` (once per topic that the brokers no longer list for a minute; `VtopKafkaTopicNotListed` fires on it), and `recreated_or_truncated`; and, once per topic, what its records have that the archive does not keep: `not_kept_null`, `not_kept_newline`, `not_kept_key`, `not_kept_headers`. **`VtopKafkaTopicRecreated` fires on `recreated_or_truncated`**: the ledger cannot tell a recreated topic from the old one, so an operator must check what was archived. The topic and partition are in the log line beside it. |
| `vtop_upload_throttled_total{stage}` | counter | The store asking for less concurrency, not more retries (#102) |
| `vtop_upload_width` | gauge | Uploads in flight this cycle: the configured width, or the adaptive controller's (#102) |
| `vtop_bucket_versioning_paused` | gauge | Buckets the engine stopped writing to because they no longer keep object versions while `upload.require_object_versioning` is set: a PUT returned no version to pin, or the store said versioning is not enabled (suspended under a running engine). Nothing in such a bucket commits; the engine checks its versioning 5 s later, then on a backoff doubling to 60 s, and resumes when it is enabled. The bucket is in the ERROR `bucket_versioning_paused` line. The shipped rule `VtopBucketVersioningPaused` pages when it stays above zero for 5 minutes. |
| `vtop_bucket_versioning_paused_batches_total{tenant,source_type,format}` | counter | Batches that failed without writing anything because writes to their bucket were paused (above); each is replayed. |
| `vtop_multipart_parts_total{result}` | counter | Multipart parts (#668), by `result`: `uploaded` (sent in this upload call; a call that restarts on a new upload counts what it sent to each, since both crossed the link), `reused` (kept from an earlier call, matched against the local bytes and not sent again), `retried` (one per extra attempt at a part), `failed` (the part's last attempt in the call failed). Throttled part requests are also in `vtop_upload_throttled_total{stage="object_upload"}`. |
| `vtop_multipart_sessions_total{outcome}` | counter | Multipart sessions (#668), by `outcome`: `completed`, `resumed` (a replay adopted the session a failed attempt kept), `restarted` (the store could not continue the upload, `NoSuchUpload` or `InvalidPart` on complete; it was abandoned and a new one started; `resumed` stays counted if it had been resumed), `kept_after_failure` (an upload failed and its session and parts were kept for the replay), `swept` (an abandoned session's upload was aborted). **Alert when `kept_after_failure` grows while `resumed` and `swept` do not**: incomplete uploads are piling up in the bucket, where their parts are billed (see `docs/PRODUCTION_HA.md` §7.6). `resumed`, `restarted`, `kept_after_failure` and `swept` are also `multipart_*` log events (`multipart_session_resumed`, `multipart_session_restarted`, `multipart_session_kept`, `multipart_sweep`) with the object `key`; a part retry is a `multipart_part_retry` event, at most one a minute per object with a `suppressed` count. |
| `vtop_multipart_bytes_reused_total` | counter | Bytes of kept parts a resumed upload did not send again (#668): what keeping sessions saved. |
| `vtop_object_key_decisions_total{decision}` | counter | How each batch's object key was decided (#626). `derived` and `reused` are the normal path: `reused` is a replay that found its verified object and uploaded nothing. A rising `fallback_differs` (an object at the key does not verify; run `vtopctl scrub`), `fallback_size_only`, `fallback_unreadable` (an object at the key could not be read back), `fallback_unchecked` (the store refused or failed the check of the key; a 403 means a missing list permission) or `per_attempt` (no checksum, or a command backend) means replays write second objects. `probe_throttled` batches failed and were handed back. On a command backend (`awscli`, `minio`, `s3cmd`), which cannot report an absent key, a replay that rebuilds a window an earlier attempt uploaded reads the recorded object back (#773): `adopted` means its stored bytes matched the batch's digest and it was reused with no upload (a rising `adopted` is replays costing nothing in storage), and `adopt_rejected` that it did not verify, was gone or unreadable, could be confirmed by size only, or lay outside the configured bucket and prefix, so a second object was written under the attempt key and the recorded one was left as it is (`VtopRecordedObjectRejected` fires on it: a damaged or missing archived object; run `vtopctl scrub`). The `adopt_rejected` WARN `object_key_adopt_rejected` and the `adopted` INFO `object_key_adopted` name the batch, `earlier_batch_id`, `key` and the range. Under the S3 Object Lock profile (#709), a replay whose verified object at the key is not locked as configured writes a fresh locked object under its attempt key instead: `fallback_lock_elapsed` (its lock ended; if this keeps rising, ranges wait longer than `retain_days` for their replay), `fallback_unlocked` (it has no lock: stored before the profile, or by a store that dropped the headers), `fallback_lock_mode` (the other mode) or `fallback_hold_missing`. The engine remembers the fresh key per range for the process: a replay reuses it when it is usable, and when it is there and not usable either (a store that does not keep the lock) writes nothing for five minutes, counted as `lock_withheld`. These are WARN `object_key_fallback` events naming the batch, the old `key` and the new `fallback_key`, at most once a minute per source and kind. Alert on `increase(...{decision=~"fallback_unlocked|fallback_lock_mode|fallback_hold_missing|lock_withheld"}[1h]) > 0` as a warning; the series is not primed, so the first one in a new series is missed by `increase()`. A retention that cannot be read is not a fallback: the batch fails and `vtop_object_lock_checks_total{result="error"}` counts it. Each decision is also an `object_key_*` log event with `batch_id`, `source`, `range` and `key`; the repeating `per_attempt` and `fallback_unchecked` notices are logged at most once a minute per source with a `suppressed` count. |
| `vtop_replay_rebuilds_total{tenant,source_type,format,result}` | counter | What each replay of a window an earlier attempt sealed came to (#626). `exact`: the window covers exactly the recorded range and was sealed at the recorded instant, so it is filed under the same hour and names the same key as the failed attempt (the `reused` decision above is what then skipped the upload; on a command backend the `adopted` decision, #773). Its bytes are known to be the same only where a digest of both attempts is recorded; the event says when it is not. `bytes_differ`: the window covers exactly the recorded range, but its digest differs from the object the earlier attempt uploaded, so a second object is written and the first is left untouched (compression, format or checksum settings changed, or the source's content did). `fallback`: the same range and bytes, but the key decision fell back to the per-attempt key (the `fallback_*` or `per_attempt` decision says why), so a second object is written. `refused`: the re-read could not stop at the recorded end (a line crosses it, the file under it was replaced, a rotated file's re-read), so it read to the current end as before. If the file of the range was replaced or cut and is not found under another name, the range is lost: it is counted here and in `vtop_source_replay_refused_total`, and the ERROR line `it will not be re-read` names it in place of the `replay_bound_refused` event. `too_large`: the range is over 4x the current batching limits and was not bounded. `dropped_at_stop`: the engine stopped inside a rebuild and dropped the partial window; the next start reads it again. **Alert on any increase of `bytes_differ`, `fallback`, `refused` or `too_large`**: `increase(vtop_replay_rebuilds_total{result=~"bytes_differ|fallback|refused|too_large"}[1h]) > 0` means replays are likely writing second objects; under the Object Lock profile each is retained until its date. Each result is also a log event with `batch_id`, `earlier_batch_id`, `source`, `range` and `key`: `replay_rebuilt` (INFO), `replay_key_fallback` (INFO), `replay_bytes_differ`, `replay_bound_refused` (rate-limited, with `suppressed`), `replay_bound_too_large` and `replay_window_dropped` (WARN). No range, key or path is a label. `vtop_object_key_decisions_total` keeps its decisions unchanged. |
| `vtop_tls_handshakes_total{peer,tls_version,group}` | counter | Completed TLS handshakes, by what they negotiated. `peer` is `s3`, `kafka_probe` or `postgres_probe`. `tls_version` is `tls12`, `tls13` or `other`. `group` is the key-exchange group: `x25519mlkem768`, `secp256r1mlkem768` and `secp384r1mlkem1024` (hybrid post-quantum), `mlkem768` and `mlkem1024`, `x25519`, `secp256r1`, `secp384r1`, or `other`. The host, region and endpoint are never labels. **In this release no connection records into it yet**, so the family has no series. It is registered now so the name and labels are fixed before any client records into it. |
| `vtop_tls_certificate_not_after_timestamp_seconds{plane,part}` | gauge | When the TLS certificate this process has loaded ends, in Unix seconds (#727). The engine reports only its metrics endpoint: `plane="metrics"`, with `part="cert"` (`VTOP_METRICS_TLS_CERT`) and `part="ca"` (`VTOP_METRICS_TLS_CLIENT_CA`). There is no series without TLS there. The certificates it uses towards S3, Kafka and PostgreSQL are not in it. Nodes report every plane ([Node observability](../docs/NODE_OBSERVABILITY.md#every-node)). `VtopCertificateEndsSoon` and `VtopCertificateEnding` fire on it. |
| `vtop_tls_certificate_reloads_total{plane,result}` | counter | What came of looking at the TLS files of the metrics endpoint, once a minute (#727); `plane` is `metrics`. Nothing is counted while they are what the engine has loaded. `result`: `renewed`, the endpoint shows a new certificate from now on; `waits_for_restart`, a change that only a start takes: a certificate of another CA, with other names, for fewer uses, with another kind of key or without its intermediate CA, one whose CA the engine cannot tell ([what the file needs](../docs/deploy/cluster-plane.md#the-certificate-of-a-metrics-endpoint)), or a changed client CA; `failed`, the files cannot be read or used. The last two count every minute that it stays so, and a WARN has the reason and what to do. A read that hangs is not counted: a WARN names the files. [Which certificates are taken over](../docs/deploy/cluster-plane.md#renew-the-certificates-in-time). |
| `vtop_metrics_connections_failed_total` | counter | Connections of the metrics endpoint that ended on a fault of this process and got no answer. The endpoint goes on, and a WARN at powers of two names the peer. Expected to stay 0: report it if it does not. |
| `vtop_tls_pq_refused_total{peer}` | counter | Connections refused because the peer did not negotiate the hybrid post-quantum group a setting required, by `peer` as above. No setting requires it yet, so the family has no series in this release. |

### Multipart sessions

A failed multipart upload keeps its session and completed parts so the replay
resumes it (#668). They are billed storage until the upload completes or is
aborted, so watch that kept sessions are resumed or swept rather than piling
up: the shipped rule `VtopMultipartSessionsPiling` (see
[Alert rules](#alert-rules)) fires when a session was kept 30 to 36 hours ago, past the 24 h abandon window
and the 6 h sweep interval, and none was resumed and none swept for 36 hours.
A session the sweep is not yet due to abort does not raise it.

### Retention loss

`vtop_retention_lost_records_total` counts records a Kafka source lost to the
broker's retention before the engine read them. The engine finds the loss in two
ways: once a minute it compares its position with the oldest offset of each
partition, and when the next record that comes is not the next offset, it asks
for the oldest offset at once. Steps that compaction or a transaction made are not
counted. It counts the gap, reads on from the oldest offset and logs a WARN
naming the rule:
*retention removed records this source had not read: the commit rule covers
records the engine read, and these were never read, never manifested and never
verified.* The #98 soak saw it fire once, for 27,582,996 records, when a 120 s
retention outran an engine reading 6k rec/s against a 200k rec/s inflow.

A partition that nothing was archived of yet has no position to compare. With
`auto_offset_reset: earliest` the engine compares it with the oldest offset it saw at
its first look, so what is removed after that look is counted, once the group's
coordinator has said that the group has no offset there. It does not keep that
offset over a restart: what is removed between the last look before a stop and the
first one after it is not counted for such a partition.

If exactly one offset is gone before the first record of a partition, at a start
or at any time until then, it can be a record or the
marker at the end of a transaction. The WARN says so, and it is not counted. The
same goes for one offset that a read stepped over, when retention has moved past
it before the broker said where the log starts. Of more than one offset, what
compaction or an aborted transaction took is counted with the rest in that case.

What a read stepped over is settled about a second later. An engine that stops
before that, or before the partition's leader has answered, does not count it. The
counted offsets are held in memory: after a restart before the next batch is
committed, the same gap is counted again. At most 256 steps of a partition wait at
a time. The WARN *reads stepped over offsets of this kafka partition more often than
is kept* says when some were not looked at.

Those records will never be archived; the engine cannot prevent that, only
name it. The remedy is operational: size retention above the worst-case lag
(`retention.ms` well past how long the engine may fall behind), and watch the
Kafka dashboard's lag against it. The alert rule **Records lost to retention**
fires on any increase; the engine dashboard's retention-loss row shows the
total and when it happened.

Two things about that counter are deliberate. The engine **primes** it (and
`vtop_source_read_errors_total`) at zero for every `(tenant, source_type)` pair
it can charge — the default tenant and each configured stream's tenant, per
enabled source — when it starts, because a counter whose first sample is
already the loss shows no `increase()`: the first incident would be the one
the alert missed. The rule's query also admits a series at its first
appearance, for an engine older than the primer. And the counter is
**process-local**, like every counter this exporter serves: an engine that
restarts within one scrape interval of a loss takes the loss with it, and the
dashboard's total starts again from zero. The durable record of a loss is the
WARN line the adapter logs, which Loki keeps; the counter and the alert are
how you notice it.

### Retention blocked

The native broker reclaims a range's oldest sealed segments once the range is
over its byte bound - but never past the committed floor: the quorum-committed
high-water mark (and, on a replica, its own durable offset). A follower whose
acknowledgement the quorum needs can hold that floor back, and disk then grows
past the bound; a lagging follower the quorum can do without does not. The
pass used to report that exactly as it reported a range comfortably under its
bound: silently. `vtop_broker_retention_blocked{reason}` now says which:
`committed_floor` (the quorum mark is behind; `vtop_broker_follower_lag_records`
shows which followers are behind), `active_segment` (the bound is smaller than one
segment) or `producer_state` (the records fit the bound and the producer sidecars beside
them do not; raise the bound or use larger segments). The node logs a change once, not
every append, and `producer_state` only once until another reason or a new bound: a range
near that point can cross its bound at every roll. The rule **Range
retention blocked** fires after 15 minutes, and **Range retention failing**
when the latest pass failed and none has succeeded for 10 minutes (a pass runs
after each append, and every 10 seconds while the producer epoch journal is 70% full
or more, so on most idle ranges one failure is enough). The shipped
Prometheus rules have both, as `VtopRetentionBlocked` and `VtopRetentionFailing`.

### Replication health

Rules on metrics the nodes already exported, which nothing watched. The
follower series come from the node that leads the range, a rendered leader or a
candidate that holds the lease:

| Rule | Fires when | For |
|---|---|---|
| Follower disconnected | `vtop_broker_follower_connected` is 0, or is 1 at fewer than half the scrapes of 10 minutes, and the follower's lag is not falling | 2 min |
| Follower lag growing | `deriv(vtop_broker_follower_lag_records[10m])` stays positive. The Prometheus rule `VtopFollowerLagGrowing` compares the lag's lows with earlier highs instead, so ordinary ups and downs do not fire it | 15 min |
| Fencing epoch churn | more than 3 `vtop_broker_meta_fencing_epoch` changes in 30 min | — |
| Promotion boundary stuck | `vtop_broker_boundary_pending` stays 1 (reads are refused meanwhile, on a v1 range only those of the newest records) | 2 min |
| Follower below the catch-up horizon | `vtop_broker_follower_below_catch_up_horizon` is 1 | 5 min |
| Metadata leader lost its quorum | `vtop_meta_raft_millis_since_quorum_ack` above 10 s | 1 min |

A leader catches a follower up from its own log when the follower is behind
what the replication stream still holds (#881): after the session's fence, it
re-sends what the follower lacks, from the offset the follower reports. That
reaches no further back than the leader's log start. A follower durable only
below it - down while retention reclaimed the records it lacks - cannot be
caught up by any append, and **Follower below the catch-up horizon** fires.
The range runs one replica short until the follower is rebuilt:

1. Confirm it: the leader's WARN line names the follower, its durable offset
   and the leader's log start (`vtop_broker_log_start_offset`).
2. Stop the follower and rebuild its range directory from the leader, into a
   new, empty directory, with `vtopctl node repair --seal-tail`
   (docs/PRODUCTION_HA.md), then start it.
   It rejoins through the ordinary session and catches up from the log.
3. If this recurs, retention is shorter than the longest outage a follower is
   expected to ride out: raise the range's retention bound.

A follower that is up can be reported as disconnected: it counts as connected
only once it has been caught up. If it refuses the records it is missing, the
leader's log says so ("refused a catch-up append from this leader's log") and
the follower needs a rebuild. One that connects and is dropped again and again
is reported too, and one that is slowly being caught up is not; see
[VtopFollowerDisconnected](../docs/operate/runbooks.md#vtopfollowerdisconnected).

A node that does not lead exports no follower series, and no data is not an
alert. The thresholds are starting
points for the lab's pacing, not tuned values. The shipped Prometheus rules have
the last three as `VtopPromotionBoundaryStuck`,
`VtopFollowerBelowCatchUpHorizon` and `VtopMetaLeaderWithoutQuorum`.

#### Promotion boundary stuck

A new leader does not yet show all the records it holds. No record is lost.
There are two causes:

1. **No majority of the replicas is connected.** See "Follower disconnected".
   A v2 range refuses every read until its new leader has written its marker
   to a majority.
2. **A leader in between may hold another record at the same offset** (v1
   ranges, after two leader changes in a row; #727). The leader's log has a
   WARN that begins "records an older epoch wrote are on a quorum", every two
   minutes, with `offset`, `mark`, `rival_epoch` and `rival_node`. Consumers
   get everything below `mark`. From there on they are refused and retry, and
   so is a producer that sends an old record again. Either of these ends it:
   - Any new record on the range. A topic with traffic needs nothing. If
     nobody writes to it, send one record with any producer that waits for all
     replicas (`acks=all` through the Kafka gateway). Consumers get that
     record like any other, so agree on its content with them first.
   - Start the node in `rival_node`, if it is down **and the WARN says that its
     return ends the wait**. If it wrote nothing while it led, the wait ends
     once it has a session with the leader. If the wait goes on after that,
     write a record. Where the WARN says that nothing else ends the wait, only a
     new record does: in a set of four or more replicas, for an epoch from
     before the last change of the set's members, with `rival_node` or
     `inherited_epoch` unknown, and, from v0.13.0, for an epoch without a
     verdict. A node reports whether it led under an epoch. If it stopped or
     restarted before that, or passed the epoch over because the replicas knew it
     already, nobody can say who wrote under it.

### Group eviction

A consumer group positioned below a range's log start is told
`OffsetOutOfRange`: retention removed records it had not read, and nothing
warned before it happened (#571). Two series meet in PromQL:

- the metadata LEADER exports `vtop_meta_group_cursor_offset{topic,range,group}`
  from its applied state (the next offset each group will read). Only the
  leader: a cursor can be committed backwards, so a lagging follower's copy may
  stand above where the group really is, and no aggregate across nodes could
  tell. At most 10,000 series; `vtop_meta_group_cursor_series_truncated` is 1
  when some were left out over that bound or an offset too large for a gauge
  (a cursor whose topic was deleted is dropped without setting it - it has
  no log left to lag behind);
- every data node exports `vtop_broker_log_start_offset{topic,range}`, the first
  offset its replica still holds (removed while a candidate has no role).

`topic` is the topic name and `range` the range UUID on both, so lag is
`cursor - on (topic, range) group_left log_start`, and time to eviction is that
gap divided by how fast retention moves the log start (`deriv`, the gauge's
slope). The log start is the SERVING replica's - the one holding the lease
(`vtop_broker_lease_active == 1`) with its boundary published
(`vtop_broker_boundary_pending` not 1), or, while nobody holds it, the one that
held it in the last 3 minutes, so that a renewal that is a few seconds late does
not start the wait again - because replicas reclaim
independently: after a failover the leader can still hold records a follower
has dropped, and the group fetches from the leader. The rate is taken over
samples from while that replica served, and only once it has served the whole
30-minute window, so reclamation it did as a follower never counts; after a
failover the near-eviction estimate starts 30 minutes later (the eviction page
does not wait).

| Rule | Fires when | For |
|---|---|---|
| Consumer group cursor below log start (page) | a group's cursor is below the log start | 5 min |
| Consumer group near eviction | at the last 30 min's rate, retention passes the cursor within an hour | 15 min |

The shipped Prometheus rules have the first one, as
`VtopGroupCursorBelowLogStart`. It is a ticket there: the records are gone
already, and a group nobody uses any more would page for ever.

A range whose log start is not moving has no estimate (no division by zero),
and a group that retention has already passed pages on the first rule, not the
second. Groups that commit through the Kafka gateway (#457) are metadata
cursors and appear here.

### Kafka gateway refusals

A data node's Kafka gateway counts what it refuses in
`vtop_kafka_requests_refused_total{api,reason}` (#596); its log lines for
the same refusals repeat only at powers of two, with the running total.
Both labels are a fixed set, and on a node that runs a gateway every series
is exported from the first scrape at zero:

| `api` | `reason` | What it means, and what to do |
|---|---|---|
| `offset_commit` | `no_offset_store` | A consumer committed offsets to a node with no metadata plane (a static leader or a standalone node). Nothing was stored; the client was answered `INVALID_REQUEST`. A consumer with auto-commit on logs it and keeps reading; an explicit commit fails. Run the node as a leased leader on a metadata plane, or set `enable.auto.commit=false` on consumers that do not need committed offsets. |
| `unserved` | `unserved_api` | A client sent a request the gateway does not serve (CreateTopics, DescribeConfigs, ...), and the connection was closed. The log line names the api key. Topics are created on the metadata plane (`vtopctl meta create-topic`), not through the Kafka API. |
| `produce`, `fetch`, `list_offsets` | `not_leader` | The node does not hold the range and answered `NOT_LEADER_OR_FOLLOWER` (#751). Expected on a candidate that follows, and on a node whose lease moved on: a Kafka client refreshes its metadata, which names the holder, and goes there. The log line (at powers of two, with the suppressed count) names the holder the node last read. Nothing is needed unless the count keeps climbing after a failover has settled; then check the lease with `vtopctl meta`. |
| `offset_fetch` | `not_read` | The committed offsets could not be read, for example because the metadata nodes did not answer. The consumer has joined its group and waits. Most clients ask again until it works; which ones do not is in the [known limitations](../docs/reference/limitations.md). Look at the metadata nodes. |
| `fetch` | `not_read` | The node leads the range and could not read it for a consumer: the read failed, or it was not done after 5 s (`kafka.max_fetch_wait_ms`). The client was answered `KAFKA_STORAGE_ERROR`. It asks again by itself and skips nothing, so nothing shows on its side but a growing lag. Look at the disk that holds the range, and at the node's other log lines: a read that failed is named there. |

`vtop_kafka_sessions_failed_total` (counter, no labels) counts Kafka sessions
that ended on a fault of this node. Only that session is closed, and a WARN
at powers of two names its peer. It is expected to stay 0: report it if it
does not.

`vtop_kafka_produce_waited_total` (counter, no labels) counts produce requests
that had to wait for the one before them on their connection although
`kafka.max_in_flight_produce` is above 1, because the connections of the node
together had 128 requests under way beside others. Nothing was refused. Those
connections go on one request at a time until there is room. If it keeps
climbing, the node has more busy producers than that, and they are slower than
the key promises. It stays 0 at the default of 1.

### Listener connection caps

The metadata node's peer and admin listeners, and a data node's replica
listener, each hold at most a configured number of connections at once (#732).
A connection over the cap is closed at accept, before its TLS handshake;
connections already open are not touched. A connection that has not sent its
first request 10 s after accept (dialect check, TLS handshake, first frame)
is closed too, so silent sockets cannot keep the slots. The two metadata
listeners also close a connection that sent no further request, or did not
take its answer, for 60 s: `vtopctl` and the nodes use a connection for one
request. The replica listener has no idle limit. All three are counted in
`vtop_listener_connections_refused_total{plane,reason}`, with `reason`
`capacity`, `handshake_timeout` or `idle_timeout`. A WARN line says which
listener closed whose connection, why, and which key raises the cap, at most
once per 10 seconds per listener and reason, with the number suppressed since.
Both labels are fixed sets, exported at zero from the first scrape:

| `plane` | Listener | Cap (default) |
|---|---|---|
| `meta_peer` | Raft peer RPCs on a metadata node | `max_peer_connections` (256) |
| `meta_admin` | The admin endpoint on a metadata node | `max_admin_connections` (1024) |
| `replica` | Replication on a data node (follower, candidate, and a leader's status listener) | `max_replica_connections` (256) |

Any increase of `reason="capacity"` means something opened more connections than the cap allows:
legitimate load that needs a larger cap, or a flood from a peer holding a
certificate the cluster's CA signed (or anything that reaches a plaintext
plane). An increase of `reason="handshake_timeout"` means something opens
connections and sends nothing, or a peer too slow to finish a handshake in
10 s. An increase of `reason="idle_timeout"` means a client that is neither
`vtopctl` nor a node keeps connections open. The WARN line names the peer's
address.

`vtop_listener_connections_failed_total{plane}` (counter, the same `plane`
values) counts connections of these listeners that ended on a fault of this
node. Only that connection is closed, and a rate-limited WARN names its peer. It
is expected to stay 0: report it if it does not.

`vtop_kafka_gateway_serving` (gauge, no labels) is 1 while the node's gateway
serves its range and 0 while it only redirects clients (#751) or its lease was
not renewed in time. Across the
members of a candidate range, exactly one should read 1 once a failover has
settled; none for longer than an election means no member holds the range.

### Archive scrub

`vtopctl scrub` (#628) reads committed objects back and verifies them again:
the manifest at its pinned version, its self-hash and MAC and its binding to
the ledger row, then the object's stored content against the manifest's
digest, then that the manifest's current key still holds the pinned version.
It is a scheduled command, not part of the engine (see
[`PRODUCTION_HA.md`](../docs/PRODUCTION_HA.md) §7.5), so its metrics are not on
the engine's `/metrics`: `--metrics-file` writes them as a Prometheus text
file for a node exporter's textfile collector, like `audit-coverage`'s. The
lab has no textfile collector, so nothing here charts or alerts on them.

| Metric | Type | Meaning |
|---|---|---|
| `vtop_scrub_objects_total{result}` | counter | Committed batches checked, by `result`: `ok`; `limited` (size-only: present at its size, no digest compared, the same result recovery counts in `vtop_verification_backend_limited_total`; counted, not a finding); `missing`, `mismatched`, `unauthenticated`, `unreadable`, `unsupported_version` (a manifest from a newer release than the scrub's binary reads, #671) (findings). Every result is written, at zero when nothing had it. Carried forward from the file each run replaces, so it counts across runs. |
| `vtop_scrub_manifest_keys_total{key_id}` | counter | With a manifest key configured: manifests the scrub authenticated, by the configured key id that verified them (`none` for the `manifest_mac_key_env` key), each configured key at zero when it verified nothing (#685). After a key rotation, every key the archive was signed with should be counting. Carried forward like `vtop_scrub_objects_total`, for the keys still configured. |
| `vtop_scrub_retention_total{result}` | counter | With `--check-retention` only (#684): committed batches whose S3 Object Lock retention (object at its key, manifest at its pinned version; never the receipt's, which is `vtop_scrub_receipt_retention_total`) the scrub read, by `result`: `locked`; `elapsed` (the retention has ended: normal for an old object, not a finding); `missing` and `mode_mismatch` (findings). Carried forward like `vtop_scrub_objects_total`. |
| `vtop_scrub_receipt_retention_total{result}` | counter | With `--check-retention` while receipts are checked (the config sets `manifest.verification_receipts`, or `--require-receipts`) (#710): verification receipts whose S3 Object Lock retention the scrub read, each at its current key, by `result`, the same set as `vtop_scrub_retention_total`: `locked`; `elapsed` (not a finding); `missing` and `mode_mismatch` (findings: the receipt can be deleted or overwritten). A missing receipt is not counted here; it is `vtop_scrub_receipts_total{result="missing"}`. Nor is a receipt whose retention could not be read (it is counted `unreadable` in `vtop_scrub_receipts_total` when it was otherwise `ok`), or one deleted between its read and its retention read, so the family can sum to fewer than the receipts found. Carried forward like `vtop_scrub_objects_total`. |
| `vtop_scrub_receipts_total{result}` | counter | When receipts are checked (the config sets `manifest.verification_receipts`, or `--require-receipts`) (#671): committed batches whose verification receipt the scrub read, by `result`: `ok`; `missing` (normal for batches archived before receipts were enabled; a finding only with `--require-receipts`); `invalid` (does not parse, or fails its hash or MAC), `unauthenticated` (signed with a key the scrub does not hold, or a retired one), `mismatched` (not this batch's as the ledger recorded it: batch, manifest digest or version, object, or class) and `unreadable` (findings; with `--check-retention`, also an otherwise `ok` receipt whose retention could not be read). Carried forward like `vtop_scrub_objects_total`. |
| `vtop_scrub_last_run_findings` | gauge | Findings in the latest run. With a rotating cursor this is one slice's: the next slice can read 0 while damage found earlier in the pass is still there, so alert on the timestamp below. |
| `vtop_scrub_last_run_timestamp_seconds` | gauge | When the latest run finished. |
| `vtop_scrub_last_success_timestamp_seconds` | gauge | When a run last finished with no findings; 0 if none has. A run with findings leaves it where it was. (A run that found nothing and stopped because the ledger could not be read writes no metrics at all, so none of these move: alert on the age of the last run too.) |
| `vtop_scrub_last_pass_complete_timestamp_seconds` | gauge | When a scrub last finished checking every committed batch: a run over all of them, or the cursor run that reached the end of a pass. 0 if none has. |
| `vtop_scrub_last_finding_timestamp_seconds` | gauge | When a run last found a missing, mismatched, unauthenticated, unreadable or unsupported-version batch; 0 if none has. A clean run leaves it where it was. This is what the findings alert reads: unlike an `increase()` of the counter, it shows damage the very first run found, since that is already in the counter's first sample. |

`result` is the only label: batch ids and URIs are in the command's report and
its WARN lines. An example rule set, in Prometheus rule format, for a
deployment whose scrub runs hourly and walks the archive once a week (scale
the windows to your schedule):

```yaml
groups:
  - name: vtop-archive-scrub
    rules:
      # Damage to committed data, or data this scrub could not verify. It
      # keeps paging on `unsupported_version` (#671), a manifest from a newer
      # release than the scrub's binary reads, which is proven to be the
      # writer's pinned version (otherwise it is `unauthenticated`). Damage
      # can hide behind a batch nothing has verified, and the remedy (a scrub
      # binary of that release) is quick. For damage, the source has usually
      # aged out, so the engine cannot archive it again: restore the object
      # or manifest from a replica or backup, or record the loss.
      # `vtopctl scrub --json` lists each finding with its batch id, URIs
      # and what was found.
      #
      # Fires for a pass window (8d here) after the last run that found
      # anything. Not `vtop_scrub_last_run_findings`: a rotating scrub checks
      # a damaged batch once per pass, so the next slice reads 0 while the
      # damage is still there. Not `increase()` of the result counter either:
      # the counter is born in the first run's file, so damage that FIRST run
      # finds is already in the series' first sample and shows no increase,
      # and the clean slices after it leave the counter flat. The timestamp
      # is alertable from its first sample. A batch still damaged is found
      # again next pass and restamps it; after a repair the alert clears one
      # window after the last finding.
      - alert: VtopArchiveScrubFindings
        expr: time() - vtop_scrub_last_finding_timestamp_seconds < 8 * 86400
        labels:
          severity: page
          service: vtop-engine
        annotations:
          summary: "The archive scrub found committed batches damaged, unreadable or unverifiable"
          description: >-
            A scrub run in the last eight days found a committed batch missing,
            mismatched, unauthenticated or unreadable - restore it from a
            replica or backup, or record the loss - or with a manifest from a
            newer release than the scrub's binary reads (unsupported_version):
            run a scrub of that release or later. An unreadable batch whose
            detail begins "not checked" is not known to be damaged: it left the
            ledger during the run, most likely pruned with its digest written to
            another directory. Do not restore it; give the scrub that directory
            with --digest-dir, and the next pass checks it. The run logs and
            vtopctl scrub --json list them; vtop_scrub_objects_total{result}
            counts them.
      # The scrub stopped running, or has not passed for two days.
      # `last_success` is 0 until a run passes, so a scrub that never passed fires too.
      - alert: VtopArchiveScrubStale
        expr: time() - vtop_scrub_last_success_timestamp_seconds > 2 * 86400
        for: 1h
        labels:
          severity: ticket
          service: vtop-engine
        annotations:
          summary: "No archive scrub has passed for two days"
      # A rotating scrub (--cursor-file with --limit) that has not finished a
      # pass in eight days: the per-run limit is too small for the archive.
      - alert: VtopArchiveScrubPassOverdue
        expr: time() - vtop_scrub_last_pass_complete_timestamp_seconds > 8 * 86400
        for: 1h
        labels:
          severity: ticket
          service: vtop-engine
        annotations:
          summary: "The archive scrub has not checked every committed batch in eight days"
```

The rules are an example, not provisioned: the lab's rules in
`grafana/provisioning/alerting/vtop-alerts.yaml` are for metrics the lab
produces.

### Coverage audit

`vtopctl audit-coverage --metrics-file` writes its own text file, by
`source_type` and never by path or key. Besides the hole and gap gauges
(`vtop_coverage_audit_failed_holes`, `..._unexplained_gaps`, `..._pending_ranges`,
`..._duplicated`, `..._units`, `..._unproven_ranges`, `..._storage_findings`
and `vtop_coverage_audit_passed`), it has `vtop_coverage_audit_undecided_ranges`: failed
ranges of files and spools that later rows cover, when the ledger cannot show that those
rows are of the same file. Such a range makes `passed` 0, unless the audit runs with
`--allow-undecided`; alert on a rise of the gauge then. What to do is in the
[runbook](../docs/operate/runbooks.md#a-range-the-coverage-audit-lists-as-undecided). It
also carries two for objects a failed attempt
left that no committed row names (#774). They are storage cost, never loss, and
are not part of `passed`. Alert on the age of
`vtop_coverage_audit_last_run_timestamp_seconds` too: an audit that could not
read the ledger to its end, and had found nothing, leaves the whole file as it
was.

| Metric | Type | Meaning |
|---|---|---|
| `vtop_coverage_audit_unreferenced_objects{source_type}` | gauge | Objects a failed, replay-required or superseded row recorded as uploaded that no live row names, from the ledger and the prune digests. All of them, whatever `--orphans-limit` lists. A rise means failed attempts are leaving second objects; under Object Lock each is retained until its date. An object whose ledger row a power loss rolled back is not counted. |
| `vtop_coverage_audit_unreferenced_object_bytes{source_type}` | gauge | Their recorded sizes, added up. |

[Scrub and coverage audit](../docs/operate/scrub-and-audit.md#objects-no-committed-row-names)
says what to do about them. The audit runs as a scheduled command, so these are
not on the engine's `/metrics` and the engine's registry has no series for them.

### Design decisions worth knowing

- **Labels are bounded**: `tenant`, `source_type`, `format`, `stage`, `state` —
  all small closed sets. `batch_id` and object URIs are **never** labels; they
  are unbounded and would grow the TSDB without limit. They live in logs, which
  is what logs are for. A test enforces this.
- **Rates are derived, not exported.** A gauge holding a rate is a snapshot that
  lies between scrapes, so `records_per_sec` is computed in PromQL from a
  counter.
- **Latency is a histogram**, so p95/p99 are answerable. An average hides the
  tail that actually pages someone.
- **Incident panels use `or vector(0)`.** Prometheus only creates a series on the
  first increment, so a healthy system would otherwise render "No data" — visually
  identical to a broken scrape. An incident counter must read `0`, not blank.
- **Telemetry can never break the data path.** A bad `VTOP_METRICS_ADDR`, a port
  clash, or a registry failure logs an error and the engine keeps archiving.

## Alert rules

[`prometheus/vtop-rules.yaml`](prometheus/vtop-rules.yaml) is the engine's
Prometheus rule set (#720): verification failures, no commits while data is
waiting, a replay-rate spike, Kafka lag growth (from kafka-exporter), size-only
verification, failed Object Lock checks, retention loss, refused replays, a
state store refusing recovery's replay decisions, piling multipart
sessions, a source that stays unreadable, a recreated Kafka topic, a manifest
that does not authenticate, audit records that cannot be written, and the data
and metadata nodes. The full table is on
[Metrics and alerts](../docs/operate/monitoring.md#alerts). Each alert has a firing and a quiet promtool unit
test in [`prometheus/tests/`](prometheus/tests/vtop-rules.test.yaml) and a
`runbook_url` to its section of
[`docs/operate/runbooks.md`](../docs/operate/runbooks.md); the objectives they
protect are in [`docs/operate/slos.md`](../docs/operate/slos.md). The Helm
chart ships a copy as a `PrometheusRule` (`metrics.prometheusRule.enabled`),
kept identical by CI.

```bash
docker run --rm --network none -v "$PWD/observability/prometheus:/rules:ro" -w /rules \
  --entrypoint promtool prom/prometheus:v3.15.1 test rules tests/vtop-rules.test.yaml
python3 scripts/check-alert-runbooks.py   # every alert: a runbook section and both tests
```

The lab does not run Prometheus or Alertmanager; Mimir stores the metrics and
Grafana evaluates its own provisioned rules (see the scope list below). The
two sets are described side by side on
[Metrics and alerts](../docs/operate/monitoring.md#alerts).

## The audit trail

Commands that change engine or cluster state write audit records (#694) on
the `vtop::audit` log target, which the operator's `RUST_LOG` cannot
silence, and, with `VTOP_AUDIT_LOG` set, to an append-only JSONL file. Two
counters, on the engine's and every node's `/metrics`:

| Metric | Labels | Meaning |
|---|---|---|
| `vtop_audit_events_total` | `action` (`ledger.prune`, `ledger.replay`, `ledger.migrate`, `scrub.cursor`, `cluster.*`, `meta.raise_term`, `node.repair`, `node.reconfigure_range`, `promotion.attest`, `native.session`, `audit.gap`), `outcome` (`attempt`, `success`, `failure`, `refused`) | Records written. |
| `vtop_audit_write_failures_total` | `sink` (`log`, `file`, `ledger`) | Records a sink could not take. Any increase needs a look: a destructive ledger command was refused, or a record is in fewer places than configured. `VtopAuditWriteFailed` fires on it. |
| `vtop_audit_replayed_total` (metadata nodes) | `reason` (`restart`, `retry`, `snapshot`) | Applied records delivered again, marked `replayed` (#706): after a crash, a refusing sink, or from a snapshot's attributed tail. Readers dedupe on `engine` and `correlation.log_index`. |
| `vtop_audit_gaps_total` (metadata nodes) | `reason` (`snapshot_install`, `log_purged`, `tail_evicted`) | `audit.gap` records: applied records this node could not re-derive. Copy the other replicas' audit files for the range the record names. `VtopAuditRecordsMissing` fires on `log_purged`. |
| `vtop_audit_delivery_lag_entries` (metadata nodes) | none | Applied entries whose audit records are not delivered yet. Above 0 for more than a minute: the audit sink is failing. |

With JSON logs, the records in Loki (the lab's Alloy labels lines by
`service`):

```logql
{service=~"vtop.*"} | json | target="vtop::audit" | fields_record != "" | line_format "{{.fields_record}}"
```

Each line's `fields_record` is the full record; `fields_summary`,
`fields_action`, `fields_outcome`, `fields_actor` and `fields_audit_id` are
beside it for filtering. The message (Alloy's `event` label) is only
`audit: <action> <outcome>`, so the label stays bounded. See [docs/operate/auditing.md](../docs/operate/auditing.md).

## OpenTelemetry

`vtopctl` and `vtop-node` export over OTLP (#683): traces of the batch
lifecycle, recovery and scrub, the same metrics `/metrics` serves, and log
lines that carry the trace they belong to. It is compiled into every binary
and the container image, and **idle until an OTLP endpoint is set**: with none,
there is no exporter, no export thread or task, and the engine's spans are
never created (they sit at DEBUG, below the default log level). Startup says
which it is, in one INFO line:

```text
OpenTelemetry export disabled (OTEL_EXPORTER_OTLP_ENDPOINT unset)
OpenTelemetry export enabled: traces to alloy:4318/v1/traces, metrics to alloy:4318/v1/metrics, protocol http/protobuf, sampler parentbased_always_on, service.name vtop-engine
```

The endpoint is shown as host and path only: never its user-info, query
string, or the headers.

### Traces

| Span | Parent | One per | Attributes |
|---|---|---|---|
| `batch` | — (a trace of its own) | batch | `batch_id`, `source_type`, `source_name`, `tenant`, `format`, `records`, `bytes` (uncompressed), `compressed_bytes`, `checksum_algorithm`, `verification_method` (`store_checksum`, `read_back`, `size_only`), `verification_result` (`strong`, `size_only`), `result`, and `failed_stage` when it failed |
| `seal`, `compress`, `checksum`, `upload_object`, `upload_manifest`, `verify`, `commit` | `batch` | step the batch reached | `upload_object` adds `multipart` |
| `recovery` | — | recovery scan (engine start) | `rows`, `committed`, `replay_required`, `superseded`, `still_pending` |
| `recovery_row` | `recovery` | row recovery claimed | `batch_id`, `source_type`, `source_name`, `tenant`, `state`, `action`, `recheck`, `decision` |
| `recovery_commit` | `recovery` | VERIFIED row whose re-check passed | the row's identity, `recheck`, `decision` (`committed`, `held_back`, `not_committed`) |
| `scrub_check` | — | batch `vtopctl scrub` checks | `batch_id`, `source_type`, `source_name`, `tenant`, `origin`, `bytes`, `result` |

`result` on a batch is `committed`, `failed` (a step failed; the batch's range
is handed back to the source), `commit_failed` (verified, but the source
commit failed and is retried later), or `incomplete` (a ledger write or a store
request errored before the batch reached an outcome, or a second stop signal
abandoned the shutdown flush; a range that had not verified is handed back,
one that had stays VERIFIED and is committed later). A failure sets an error
status on the batch and on the step, with the error message redacted (below).

A `recovery_row`'s `decision` is `replay_required`, `superseded` (its source
already committed past it, or a VERIFIED batch holds its range), `owed` (a range of a file or spool that its source
committed past, and that is not archived: it is read again on its own),
`archived_file_not_opened` (its range is archived, and its file, which may hold
more, cannot be opened: the next start looks again), `recheck_passed` (a VERIFIED row whose stored
object still checks out; its `recovery_commit` span follows),
`held_unsupported_version` or `retired_unsupported_version` (a manifest from a
newer release), `held_store_unreadable` (the store could not be read, so the VERIFIED
row waits for it), `none`, or, with an error status, `held_ledger_write_failed`,
`owed_ledger_write_failed` and `superseded_write_failed` (the decision could not be recorded; the next
recovery decides again).

A step's span covers the step and the ledger write that records it. In
`upload_object`, the bucket provisioning and the versioning preflight are
included: they are that upload's store round trips.

Every span carries the resource attributes `service.name`, `service.version`
(the release), `service.instance.id` (the engine's `engine.name`; the host
name for `vtop-node`), `host.name`, and whatever `OTEL_RESOURCE_ATTRIBUTES`
adds.

### Metrics

When OTLP is on, the process's Prometheus registry is also sent as OTLP every
`OTEL_METRIC_EXPORT_INTERVAL`: the same names, labels and values as
`/metrics` (a counter as a cumulative monotonic sum, a gauge as a gauge, a
histogram as a cumulative histogram with the same bucket bounds). It is a
bridge from the one registry rather than a second set of instruments, so the
two cannot disagree. `/metrics` is unchanged and stays the default;
`OTEL_METRICS_EXPORTER=none` sends traces only.

### Log correlation

With trace export on and JSON logs (`VTOP_LOG_FORMAT=json`), a line written
inside a batch or a scrub check starts with that span's ids:

```json
{"trace_id":"2cba1c10e3e5dfef29fd793316c31b82","span_id":"dd6d32e18d43faad","timestamp":"...","level":"INFO","fields":{"message":"batch_sealed",...}}
```

Lines outside a span, and lines of a trace the sampler did not keep, are
unchanged: an id that was never exported would link to nothing. Recovery's
lines carry no ids (its row spans are never entered); find them by
`batch_id`. In Grafana, Loki's derived field on
`trace_id` and Tempo's trace-to-logs link connect the two.

### What is never exported or logged

Record content, credentials, keys, MAC values, URLs with their path or query
string (a presigned S3 URL carries its signature there), and the values of
`OTEL_EXPORTER_OTLP_HEADERS`. Concretely: no URI is a span attribute; a failed
batch's error message reaches its span status only after every URL in it is
cut to `scheme://host`, every run of 32+ hex digits (a MAC or digest) becomes
`<hex>`, and every AWS access key id becomes `<key-id>`; only spans of the
processes' own `vtop_*` targets are exported, never a library's; and no log
event is exported. The tests assert no exported attribute holds record content
or a `://` URL. Exporting is new network egress;
[SECURITY_MODEL.md](../docs/SECURITY_MODEL.md#opentelemetry-export-683)
covers it.

### Configuration

The standard OpenTelemetry variables. A variable that is set to something this
build cannot honour (an endpoint that is not an `http(s)://` URL with a host,
an unknown sampler, a protocol other than `http/protobuf`, compression, a
malformed header list) **stops the process at startup** with an error naming
the variable and what it accepts; `vtopctl validate` reports the same, and
`vtopctl validate --print-effective` shows the effective settings.

| Variable | Default | Meaning |
|---|---|---|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset: export off | Collector base URL; `/v1/traces` and `/v1/metrics` are appended. With no endpoint set, no other `OTEL_*` variable is read or checked. Put a token in a header, not in the URL: the URL's host and path are printed at startup. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` / `..._METRICS_ENDPOINT` | unset | Full URL for one signal, used as given; wins over the base URL. Either alone turns on that signal only. |
| `OTEL_TRACES_EXPORTER` / `OTEL_METRICS_EXPORTER` | `otlp` | `none` turns that signal off. |
| `OTEL_SDK_DISABLED` | `false` | `true` turns all export off. |
| `OTEL_SERVICE_NAME` | `vtop-engine` / `vtop-node` | `service.name`. |
| `OTEL_RESOURCE_ATTRIBUTES` | none | Extra resource attributes, `key=value,...`. |
| `OTEL_TRACES_SAMPLER` | `parentbased_always_on` | `always_on`, `always_off`, `traceidratio`, `parentbased_always_on`, `parentbased_always_off`, `parentbased_traceidratio`. |
| `OTEL_TRACES_SAMPLER_ARG` | `1.0` | The ratio, 0 to 1, for the ratio samplers. |
| `OTEL_EXPORTER_OTLP_HEADERS` / `..._TRACES_HEADERS` / `..._METRICS_HEADERS` | none | `key=value,...` request headers (values percent-decoded), e.g. a collector token; each must be a valid HTTP header. A secret: supply it like the storage keys; it is never logged or printed. |
| `OTEL_EXPORTER_OTLP_TIMEOUT` / `..._TRACES_TIMEOUT` | `10000` | Per trace export request, ms. `OTEL_EXPORTER_OTLP_TIMEOUT` also sets the metric export timeout when `OTEL_METRIC_EXPORT_TIMEOUT` is unset. |
| `OTEL_METRIC_EXPORT_INTERVAL` | `60000` | Between metric exports, ms. |
| `OTEL_METRIC_EXPORT_TIMEOUT` | `30000` | Per metric export, ms. |
| `OTEL_BSP_MAX_QUEUE_SIZE` | `2048` | Spans the export queue holds, at most 1 000 000. The memory bound: a span that finds it full is dropped and counted. |
| `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` | `512` | Spans per export request; at most the queue size. |
| `OTEL_BSP_SCHEDULE_DELAY` | `5000` | The longest a span waits before its batch is sent, ms. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` (and per signal) | `http/protobuf` | The only value accepted. |

Not supported: the gRPC transport, compression, and HTTP proxies. TLS uses the
system's root certificates (`SSL_CERT_FILE` or `SSL_CERT_DIR` name others) and
cannot be switched off.

### What an operator sees

| Condition | Message (stderr) | What the process does |
|---|---|---|
| No endpoint set | INFO `OpenTelemetry export disabled (OTEL_EXPORTER_OTLP_ENDPOINT unset)` | Nothing is built; no thread, no task. |
| Export on | INFO `OpenTelemetry export enabled: traces to <host/path>, metrics to <host/path>, protocol http/protobuf, sampler <s>, service.name <n>` | Exports. |
| A setting it cannot honour | ERROR naming the variable and the accepted values; exit 1 | Does not start. |
| Collector unreachable, refusing, or slow past the timeout | WARN `OpenTelemetry trace export failed: ... batches are unaffected`, with the error and `dropped_since_last_warning`; at most one a minute (likewise for metrics) | Drops that export's spans or points, counts them, carries on. |
| Collector slower than the engine | WARN `OpenTelemetry export queue full ... batches are unaffected ... raise OTEL_BSP_MAX_QUEUE_SIZE`, at most one a minute | Drops new spans while the queue is full, counts them. |
| Shutdown, collector answering | INFO `OpenTelemetry trace flush: flushed N spans`, `OpenTelemetry metrics flush: exported N data points` | Exits. |
| Shutdown, collector not answering | WARN `OpenTelemetry trace flush gave up after 5s, N spans dropped` | Exits after 5 s more (6 s at the outside). |
| Another SIGINT/SIGTERM during that flush | WARN `stop signal during the OpenTelemetry flush` | Exits at once. |

The exporter's own counters are on `/metrics` (and in the OTLP metrics), 0
until something happens, so a broken collector can be alerted on:

| Metric | Meaning |
|---|---|
| `vtop_otel_spans_exported_total` | Spans the collector accepted. |
| `vtop_otel_spans_dropped_total{reason}` | `queue_full`, `export_failed`, `shutdown`. |
| `vtop_otel_export_failures_total{signal}` | Failed export requests, `traces` or `metrics`. |
| `vtop_otel_metric_points_exported_total` / `..._dropped_total` | Metric data points sent, or lost with a failed export. |
| `vtop_otel_export_queue_length` | Spans waiting: queued plus in flight. At most `OTEL_BSP_MAX_QUEUE_SIZE`. |

**Export never blocks the data path.** A span's end only appends to the
bounded queue, or drops the span when it is full; one thread sends. Against a
collector that accepts the connection and never answers, batches commit at the
rate they commit with export off and memory stays flat
(`crates/vtop-cli/tests/otel_hung_collector.rs` measures both). On a stop, the
process waits **5 s** for the last spans and points after its own shutdown
flush (6 s at the outside: a 1 s backstop over the queue's own bound).

### Tempo in this lab

The stack is wired end to end: the observability overlay points the engine at
Alloy (`OTEL_EXPORTER_OTLP_ENDPOINT=http://alloy:4318`, on the storage network
both share). Alloy's OTLP receiver forwards traces to Tempo; Grafana has Tempo
as a datasource. Bring the lab up as above, let a few batches run, then in
Grafana open **Explore → Tempo** and query with TraceQL:

```text
{ resource.service.name = "vtop-engine" && name = "batch" }
{ name = "batch" && span.result != "committed" }
{ name = "upload_object" && duration > 1s }
{ span.batch_id = "<a batch_id from a log line>" }
```

The overlay sets `OTEL_METRICS_EXPORTER=none`: Alloy already scrapes the
engine's `/metrics` into Mimir, and the same series sent again over OTLP would
be counted twice by every dashboard that sums them. A deployment that does not
scrape sends metrics over OTLP instead (leave `OTEL_METRICS_EXPORTER` unset).
Outside the lab, point the engine at any OTLP/HTTP collector (an OpenTelemetry
Collector, Alloy, or Tempo's own receiver on 4318 for traces):

```bash
OTEL_EXPORTER_OTLP_ENDPOINT=http://collector.example:4318 vtopctl run --config config.yaml
```

To run the lab without exporting, set `OTEL_SDK_DISABLED=true` in `.env`; the
overlay passes it to the engine.

## Editing dashboards

Dashboards are **seeded through the Grafana API**, not file-provisioned, so they
are ordinary dashboards you can edit and **Save** in the UI.

> Grafana 13 makes a *file-provisioned* dashboard read-only: pressing Save is
> refused with *"Cannot save provisioned dashboard"*, and `allowUiUpdates: true`
> no longer changes that (it was honoured by the legacy provisioning path). A lab
> you cannot poke at is not much of a lab, hence API seeding.

The generated JSON under `observability/grafana/dashboards/` remains the source
of truth for what ships, and CI fails if it drifts from the generators.

Seeding is **non-destructive**: a dashboard that already exists is left alone.
That matters because `docker compose up -d` *starts* an exited service, so the
seeder re-runs every time you bring the lab up — if it overwrote, the edit you
just saved would vanish on the next start.

```bash
# Reset the lab's dashboards back to the repo version (DISCARDS UI edits):
docker compose -f docker-compose.yml -f docker-compose.observability.yml \
    run --rm -e FORCE_RESEED=true grafana-seed
```

> Grafana is published on **127.0.0.1** only. Anonymous access is granted
> `Editor`, so anyone who can reach the port can change or delete any dashboard
> without signing in; a loopback bind is what keeps that from being a network
> exposure. Do not widen the bind without also disabling anonymous auth.

To make a UI change permanent: edit in the UI, export the JSON, fold the change
into the generator in `observability/`, then regenerate.


Dashboard JSON is unreviewable by hand, so the **queries** are written in Python
and the JSON is generated:

```bash
python3 observability/build-dashboards.py     # regenerate all dashboards
```

- `observability/dashboards_vtop.py` — the VTOP Engine dashboard
- `observability/build-dashboards.py` — the rest

`crates/vtop-cli/tests/integration_metrics_endpoint.rs` pins the metric names the
dashboards query: renaming one **fails the test** instead of silently blanking a
panel.

## Scope: this is a lab, not production

- single-node Mimir/Loki/Tempo on filesystem storage, no retention tuning;
- the engine exports traces to Alloy over plain HTTP on the lab network; an
  off-host collector should be reached over `https://`;
- lab credentials, anonymous Grafana viewing;
- `MINIO_PROMETHEUS_AUTH_TYPE=public` disables auth on MinIO's metrics endpoint —
  **never do that outside a lab**;
- Alloy holds a (read-only) docker socket to discover containers and read logs;
- ten alert rules, file-provisioned from
  `grafana/provisioning/alerting/vtop-alerts.yaml`: **Records lost to
  retention** fires on any increase of `vtop_retention_lost_records_total`
  (#454), and nine data-plane and metadata rules cover retention and
  replication health and group eviction (#561, #571; see [retention blocked](#retention-blocked),
  [group eviction](#group-eviction) and
  [replication health](#replication-health)). No contact point is provisioned,
  so a firing rule shows in Grafana's alert list and goes nowhere else — wire a
  contact point and a notification policy for a real deployment. Grafana creates the rule's
  `VTOP` folder at boot; the dashboard seeder adopts it, so the rule and the
  dashboards share one folder.

See [`docs/PRODUCTION_HA.md`](../docs/PRODUCTION_HA.md) for what a
production topology requires.

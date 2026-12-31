# Troubleshooting

Start with the message. Each entry below quotes the text the engine, the
entrypoint or the chart prints. Build and library-loading errors are on
[Build from source](../install/from-source.md#troubleshooting).

## The engine will not start

| Message | Cause and fix |
|---|---|
| ``missing field `batching` `` (or another section) | `engine`, `batching`, `compression`, `sources` and `upload` must all be present; `batching: {}` and `compression: {}` take every default. See the [reference](../configure/reference.md#top-level). |
| `another VTOP engine already holds ... multi-instance operation is UNSUPPORTED` | A second engine on this host uses the same state store or work directory. Run one engine per ledger. Read-only commands (`status`, `audit-coverage`, `scrub`) take no lock. |
| `endpoint_url ... is plaintext http:// while verify_tls is true` | `upload.verify_tls` is on by default and refuses plaintext. Use an `https://` endpoint. Only for a lab, set `verify_tls: false` (or `VTOP_S3_VERIFY_TLS=false`). |
| `postgres:// state store requires a build with --features postgres` | The release binaries, and images before v0.11.0, have no PostgreSQL support. Use the v0.11.0 or later image, or build `vtopctl` with `--features postgres`. |
| `PostgreSQL engine.state_store URLs must be loaded from a secret reference` | Move the URL out of the config: `state_store: { env: VTOP_STATE_STORE }` or `{ file: /run/secrets/vtop-state-store }`. |
| `kafka.enable_auto_commit MUST be false` | Remove the key or set it to `false`. The engine commits offsets itself, after verification. |
| `kafka.bootstrap_servers must not be empty when kafka is enabled` | List at least one broker. |
| `upload.command_binary must be an explicit absolute path for the ... backend` | The `awscli`, `s3cmd` and `minio` backends never search PATH. Give the client's absolute path. |
| `state store ... did not complete within ...` | The ledger's database does not answer: check it. Or the ledger is so long that a start cannot read it in time, which in releases before v0.13.0 happens with some millions of Kafka rows and then at every start: raise `engine.state_store_timeout_seconds`, for example to `300`, start the engine, and prune the ledger so that it stays short: `engine.ledger_retention_days` for SQLite, a scheduled `vtopctl prune-ledger` for PostgreSQL, where the engine refuses that key. |
| `localfs backend requires upload.local_path` | Set `upload.local_path`. |
| `... holds none of the last ... objects that the ledger says were archived there, and no marker file .vtop-archive` | The disk or share under `upload.local_path` is probably not mounted: mount it. For a new disk, see [A local archive on its own disk](../configure/reference.md#a-local-archive-on-its-own-disk). |
| `stream "...": checksum.algorithm is none but upload.require_strong_verification is true` | A stream cannot lower the global verification floor. Use `sha256` or `blake3` for that stream. |
| `vtop-engine: /data/work is not writable by uid 10001; fix the volume ownership` | Container image only. The data volume is owned by root; see [Container image](../install/container.md#run-the-engine). |

## The engine starts, but not as configured

- **A setting seems to have no effect.** Most config sections ignore keys they
  do not know, so a misspelled key falls back to its default. Run
  `vtopctl validate --config config.yaml --print-effective` and compare.
- **A warning about size-only verification at startup.** It begins
  `upload.require_strong_verification is false`. The engine is accepting
  same-size corruption. Set `upload.require_strong_verification: true` unless
  this is a lab.
- **A `streams.yaml` entry is ignored.** It must sit in the same directory as
  the `config.yaml` you pass. If two entries share a `source_name`, only the
  first applies, and `validate` warns about the other.

## Data is not moving, or is missing

| Signal | Meaning |
|---|---|
| `vtop_verification_failures_total` rising | Stored copies fail verification, so nothing commits and the data stays in the source. Check the object store and the batch's WARN lines. |
| `batch failed` with `http 403` and either `stored manifest download failed: get_object ... (version ...)` or, with `upload.object_lock`, `the retention of ... (version ...) could not be read`; or `vtopctl scrub` reports every batch as `unreadable` with `manifest version ... could not be read` | The bucket has versioning, and the engine's identity may not read an object by version. Grant `s3:GetObjectVersion`, before the next restart ([why, and policies to copy](../SECURITY_MODEL.md#a-policy-without-s3getobjectversion)). |
| The log says `could not be checked: the store refused the request` (`object_key_fallback`) | If the log also says `batch ended in an error before it was VERIFIED` with `head_object ... (http 403)`, `s3:GetObject` is missing, and the advice in the line does not help. If nothing else fails, the identity has no `s3:ListBucket`, so S3 answers 403 for a key that holds nothing. Batches are archived, and a replay stores a second copy. Grant it on the bucket itself, not on its keys ([policies to copy](../SECURITY_MODEL.md#s3-policies-to-copy)). |
| The log says `source commits keep failing or do not answer` | The batches are archived and verified, but the source does not take the commit. Kafka: the group coordinator is gone, or the principal may not commit for the group. They stay `VERIFIED` and are tried again after each pass. While they fail, a pass waits for one or two of them, about 45 s each, and then reads on. |
| `vtop_source_read_errors_total` rising, or `process-once` prints `source(s) could not be read` | A source cannot be read. The WARN line `source read failed; skipping this cycle` names it and the reason. It is tried again on every pass, and the line repeats once a minute. If the line names a directory, the engine cannot list it: let the engine's user read it, or narrow the pattern. [VtopSourceReadErrors](runbooks.md#vtopsourcereaderrors) fires when it lasts 15 minutes. |
| The log says `source pattern matches no file` or `source pattern no longer matches any file`, or `vtop_source_patterns_empty` is above zero | Nothing is archived for that pattern, and no read fails. The line names the directory: check that it is mounted and spelled right. The engine reads the files when they appear ([runbook](runbooks.md#vtopsourcepatternempty)). |
| `process cycle error` in the log, on every pass, and no line `batch ended in an error before it was VERIFIED` | The engine cannot list a source, for example because no Kafka broker answers. Nothing of that source type is read, and `vtop_source_read_errors_total` counts each try. The line has the reason. |
| The log says `batch ended in an error before it was VERIFIED` | The store refused or did not answer the request that verifies the object or manifest, the ledger did not take a write, the manifest could not be written to `engine.work_dir` (a full disk, for example), or the task of the batch crashed. The line names the batch, its source, its range and the reason; `process cycle error` repeats the first reason of the pass. The range is handed back and read again. Remove the cause if it goes on. If the ledger takes no write at all, its batches have no id yet: a pass then names 100 of them, and the line `more batches ended in an error` has the number of the others. |
| The log says `the brokers no longer list kafka topic(s) this engine reads` | The topics were deleted, or the engine's principal may no longer describe them. Nothing more is read of them, and no read fails. If a topic still exists, give the principal `Describe` and `Read` on it again: the engine goes on where it was ([runbook](runbooks.md#vtopkafkatopicnotlisted)). At a start the line is `the ledger has ranges of kafka topic(s) that the brokers do not list`, and `process-once` prints `the brokers do not list N Kafka topic(s)`, beside `no records available` if it found nothing. |
| `vtop_kafka_partition_events_total{event="recreated_or_truncated"}` above zero | A Kafka topic was deleted and recreated, or its log was cut short, while the engine ran. A recreated topic is read from its beginning, and a WARN line says that its id changed: nothing to do. Without that line, records can be missing from the archive, and a restart does not read them. See [VtopKafkaTopicRecreated](runbooks.md#vtopkafkatopicrecreated). |
| `vtop_kafka_partition_events_total{event="start_deferred"}` keeps rising | Kafka partitions are not read yet, because the consumer group's coordinator or the partition's leader does not say where the reading has to start, or because a batch failed and the broker does not say whether the topic is still the one it was read from. Every partition that has a start is read, and nothing is skipped. **No alert fires on this event, and lag monitoring does not show such a partition**, because the group can have no offset for it. Alert on a rise of the counter that goes on for some minutes, and look for the WARN lines that say a partition is "not read yet" or "not assigned yet". They name the topic, the partition, the reason and, in `waiting_secs`, how long it has waited. Bring the leader or the coordinator back: the engine asks again about every 10 seconds (every 30 for a failed batch), and nothing has to be done on its side. **Not so in v0.13.0** with `auto_offset_reset: latest` and a leader that does not look offsets up by time, as the Kafka gateway of a VTOP data node does not: the partition waits until a restart, which can skip records ([upgrade note](upgrades.md#upgrading-from-v0130-to-v0131)). The engine waits for each question itself and reads no other source meanwhile; uploads go on. It waits at most 10 seconds to learn who the leaders are (5 for the broker it is connected to, and 5 over a new connection to another of the `bootstrap_servers` if that one hangs, which a WARN line says) and 5 for the leaders together (1 for each that does not answer, if that is more). Partitions that are being read already stand still for that time. One pass can ask more than one such question. If no broker answers at all, the first of a pass takes up to 10 seconds instead of the 5 up to v0.12.16, and each further one 5 as before. Until then the topic's retention goes on removing records the engine has not read. |
| WARN `kafka partitions are still waiting`, or the alert `VtopKafkaPartitionWaiting` | The line comes with v0.12.17 and later releases, the alert with v0.13.0. For ten minutes nothing was read of Kafka partitions that hold records; the alert comes after half an hour. Nothing is skipped, but the topic's retention goes on: raise `retention.ms` and `retention.bytes` first. The causes and the steps are under [VtopKafkaPartitionWaiting](runbooks.md#vtopkafkapartitionwaiting). |
| `process-once` prints `range(s) that failed earlier could not be read again` | A batch failed, and its source no longer has the range: the file was deleted, truncated or replaced since, or the Kafka topic was deleted and created again. The ERROR line with `will not be re-read` names it. `vtopctl list-batches` shows the batch, which was not archived. A line at a start can also name a range that later batches hold: [how to tell](runbooks.md#vtopsourcereplayrefused). Otherwise restore the file if you have it, or accept the loss. For a file or spool every run says so until then. For a Kafka topic only one run does: it retires the range, which `vtopctl audit-coverage` reports as a `hole` from then on. |
| `process-once` prints `range(s) that failed are still in their files and are not archived`, or the log says `not given up: the engine tries again` | File, whole-file or syslog spool source. A batch failed, and its file could not be opened or read when its range was to be read again. The WARN line names the range, the file and the reason. Nothing is lost while the file exists: make it readable (its mode, its directory's, the mount, the limit on open files), do not remove it, and run the command again. If the reason is `cannot be listed`, the engine's user also needs read permission on that directory: a renamed file is looked for in it. `vtopctl run` tries again by itself, at least once a minute. If the line says `so one of the next tries archives the range`, the file was found and can be read, and nothing is to be done. If it says `The state store has no row of it`, a restart does not try again: let the engine run until the range is archived. If it was stopped before, the ERROR line `failed and is not archived, and the state store has no row of it` names the range: keep the file, and archive the range from a copy of it. |
| `is archived, but its file cannot be opened now` at a start | File, whole-file or syslog spool source. A failed range was archived, and it is not known whether the engine then read the rest of that file, because it cannot open it. The range is not lost. Make the file readable and start again: the engine then reads the rest. If the line says `is taken as archived, without proof`, do the same, and [check the range](runbooks.md#a-range-the-coverage-audit-lists-as-undecided) as well. |
| `process-once` prints `Kafka partition(s) or recreated topic(s) are not read yet` | The engine does not know yet where to start in the partitions the line names, or whether the topic is still the one a failed batch was read from. They can hold records that are not archived, so do not delete the topic. The log has a WARN line for each with the reason. Run it again. If a failed batch waits and the broker will never give the topic's id, see [VtopKafkaTopicRecreated](runbooks.md#vtopkafkatopicrecreated). |
| `process-once` prints `range(s) that failed earlier were read again only in part` | A batch failed, and its range cannot be read to its end now, so it is not archived. The next run reads it again from its start, which is enough when a Kafka partition was only slow. If it stops there too, repeating the command does not help: the WARN line `source read failed; skipping this cycle` for that source says why. If a record is longer than `batching.max_bytes`, set the limit back to what it was when the range failed. If there is no such WARN and the source is Kafka, the broker delivered nothing in time: raise `batching.source_poll_wait_ms`. |
| `process-once` prints `batch(es) that are not committed belong to another engine name`, or the log says `recovery left open batches to another engine name` | A batch was open when an engine with another `engine.name` stopped, and its lease still runs, for ten minutes at most. Its range may be missing from the archive, so do not delete the source, rotated files included. If that engine is gone, start again after the time in the line. If it still runs, stop one of the two: a ledger is for one engine. |
| `process-once` prints `batch(es) of a newer release are not committed`, or the log says `a newer release wrote it` | A newer release verified the batch and did not commit it, and this one cannot read its manifest. Do not delete the source, rotated files included. Run it again: if the range was read again and archived by then, the line is gone. If it stays, upgrade: the newer release commits the batch. |
| `process-once` prints `source(s) hold more than one run reads of each` | Not a fault. One run archives at most `batching.max_records` lines and `batching.max_bytes` of each file or spool, so a larger one takes several runs. Run it again until it prints `no records available`, or use `vtopctl run`. |
| The log says `a file changed before its turn to be read` or `a spool changed before its turn` | A file or spool waiting for its turn in a large backlog was renamed, cut short or removed. If it was not found under a name a source pattern matches, what it held is not archived: look for the inode in the line under a new name (`find DIR -inum N`), and add a pattern that matches the names files are rotated to. If it was cut short (`copytruncate`), what was cut is archived only from a copy that a pattern matches; the line comes in either case. |
| The log says `N bytes of FILE are not archived`, or that a file last archived at a path `cannot be found`, or `process-once` prints `file(s) were renamed or removed since they were last read` | File source. A file was renamed to a name that no source pattern matches and still holds data that was not read: it was written to while no engine ran, or while the engine kept no descriptor on it. The line names the file where it was found, or its inode (`find DIR -inum N`). Stop the engine. Then add a pattern that matches the name the file has now, or rename the file, in its filesystem, to a name that a pattern matches. Take a name that no file has: a rename onto the log's own path overwrites the log. After the next start the engine reads on from where the archive ends. A copy instead of a rename can be archived again from its start, and with `delete_after_commit` either way archives the whole file again and then deletes it. If the file is gone (compressed, for example), restore it from another copy if you have one; for a file that was compressed after it was archived whole, there is nothing to do. The line comes at each start until the file now at the path has a committed batch. Have a pattern match the names your files are rotated to. |
| The log says `cannot be read, from byte N on; it is not archived`, or `was cut short to N bytes` | File source. The engine was reading a renamed file to its end and had to give up: the file was cut short or rewritten, a line or, with `whole_file`, the rest is longer than `batching.max_bytes`, or its disk failed for an hour. `process-once` counts it as a file with data that is not archived. Find it by the inode in the line. If it was not cut short or rewritten, raise `max_bytes` if that is the reason, and go on as in the row above. |
| The log says `renamed or removed file(s) were let go before they had not grown for 60s` | File source. More files were rotated at the same moment than the engine can keep open (128, the new files included). They were read to their ends. What a writer adds to one of them after that is not archived. Have writers open the path again at once, or have a pattern match the names files are rotated to. |
| The log or `process-once` says `the last line of N file(s) has no newline`, or `vtop_source_open_lines` is above zero | File source without `whole_file`, and syslog spools. That line is not archived, because its writer may not have finished it, and `delete_after_commit` does not delete the file. If the writer is done, add the newline (`echo >> FILE`), or archive such files with [`whole_file`](../configure/reference.md). `process-once` still prints `no records available` beside it: another run changes nothing. |
| The log says `ends in N bytes without a newline` | A renamed file was read to its end, and its last line has no newline. Those bytes are not archived. If they matter, end the line with a newline and go on as two rows above. |
| The log says `file replaced (inode A -> B); the new file is read from byte 0` | Usually log rotation, and nothing to do for the file source: it reads the old file to its end, or another line says what is missing of it. For the **syslog spool source**, if no pattern matches the old spool's new name, what the engine had not read of it by the rename is not archived, and no other line or metric says so. While the old spool exists, find it (`find DIR -inum A`), add a pattern that matches its new name and restart the engine: it is archived again from its start. Keep that pattern, so that the next rotation loses nothing. In v0.12 and earlier the file source has the same gap and says no more than this; there the file goes on where the archive ends. |
| The log says `the ledger has all its N bytes as archived, but the store says that ... does not exist` (`vtop_file_delete_decisions_total{outcome="archive_missing"}`) | File source with `delete_after_commit`. An earlier run archived the file, and an object or manifest of it is gone from the store. The file is kept, because it can be the only copy. Find out why: a lifecycle rule, a new bucket, or a wrong `upload` setting. If the objects may be gone, delete the file by hand once you know that it holds nothing new: it was not compared with what was archived. Else bring them back and restart, or copy the file to a new name that a pattern matches: it is archived again. `vtopctl scrub` names every object that is missing. |
| The log says `are not deleted yet: whether the store still has their objects is not known` | File source with `delete_after_commit`. The store did not answer, or refused. The files are kept, and it is asked again, after twice the pause each time, at most an hour. If it repeats, check the store, and on S3 that the engine has `s3:ListBucket`. A command backend cannot say that an object is missing: look for the object by hand, and if it is gone, treat the file as in the row above. |
| The log says `file(s) are not deleted: a batch that failed or is not finished read a part of each` | File source with `delete_after_commit`. A part of the file can be missing from the archive, although lines after it are archived. The line names the first file, the bytes, the batch and the engine that holds it. If that engine still runs, stop one of the two: a ledger is for one engine. If it is gone, restart this engine after the time in the line: the start takes the batch over. If the line comes back after that, copy the file to a new name that a pattern matches, which archives all of it again. When the engine has archived the copy it deletes it. Then remove the old file by hand. |
| The log says `file(s) are not deleted: the ledger has no committed batch of a part of each` (`vtop_file_delete_decisions_total{outcome="unprovable"}`) | File source with `delete_after_commit`. The rows of that part were pruned from the ledger (`engine.ledger_retention_days`, `vtopctl prune-ledger`), or a batch of it failed and never had a row: then the file is the only copy. The files are kept, no alert covers them, and they take up disk space. The WARN gives their number and the first of them with the bytes, at most once a minute. **To list all of them**, start the engine with `RUST_LOG=info,vtop_cli::archive_check=debug`: a DEBUG line with the event `archive_no_row` names each file and its bytes. It comes when the engine looks at the file: once after each start, and again when more of the file is archived, not every minute. With `process-once` each run is a start. **To be rid of one**, copy it to a new name that a pattern matches, which archives all of it again. When the engine has archived the copy it deletes it. Then remove the old file by hand. Do not remove a file because `vtopctl audit-coverage` says `ok`: it judges nothing below the first range it has a row of, so it says that also if these bytes were never archived. To avoid it, keep the rows for longer than a file is written and waits for its delete. |
| The log says `bytes are not the ones that were archived` (`vtop_file_delete_decisions_total{outcome="not_archived"}`) | File source with `delete_after_commit`; the alert is [VtopFileNotArchived](runbooks.md#vtopfilenotarchived). The file was written after the engine had read that part of it: a download in several streams, a copy that sets the length first, or a rewrite. The archive has NUL bytes or the old bytes there, and the file is kept. Once nothing writes to it any more, copy it to a new name that a pattern matches: all of it is archived again, and the copy is deleted after that. Then remove the old file by hand. The first objects stay in the archive. To avoid it, have such files written under a name that no pattern matches, and renamed when they are complete. If the line goes on with `A range of it failed and was read again`, the file was changed after a batch of it had failed, and changed back since: the archive has the bytes in between, and what to do is the same. Without `delete_after_commit` nothing says that this happened. |
| The log says `their row in the ledger has no digest to compare the file with` (`vtop_file_delete_decisions_total{outcome="unprovable"}`) | File source with `delete_after_commit`. A batch of the file failed and its range was read again, and nothing shows that the file held the same bytes then. A release before v0.13.0 recorded no digest of such a read. Or the row is of what the file held before it was written over, and the new batch of that range failed. The file is kept, and named once in each run of the engine. Copy it to a new name that a pattern matches, which archives it again, or compare it with its objects. Then remove the old one by hand. |
| The log says `which are too many to compare it with` (`vtop_file_delete_decisions_total{outcome="unprovable"}`) | File source with `delete_after_commit`. A range of the file was read again after a failure, so before the delete it is compared with what each of its batches read, and it has more than 131,072. Nothing shows that something is wrong with it. The file is kept until the next start. After that only the re-reads that their rows in the ledger show are compared, so it can be deleted then. To be sure of it, copy it to a new name that a pattern matches, which archives it again, or compare it with its objects. Then remove the old one by hand. |
| The log says `not deleting FILE` and that its `mtime or ctime` changed or `is not the one the archiving batch recorded` (`vtop_file_delete_decisions_total{outcome="metadata_changed"}`) | File source with `delete_after_commit`. Something touched the file after it was read: a `chmod`, a `chown`, a restore, a hard link, a program that sets the times, or a rewrite. The file is kept for good, unless more is written to it and archived. The end of the line says what is known. `was compared just now with what was archived and is the same`: the file held what the engine had read, and the store had every object that the ledger names for it. If nothing has written to the file since then, you can remove it by hand. The same bytes alone do not say that: a range of the file can be open in the ledger, or an object be gone, and the file is then named for that reason, in the rows above. `is not known to hold what was archived`: it was not compared, or its times moved again after that. Copy the file to a new name that a pattern matches, which archives it again, and remove the old one after that. `changed while it was compared`: it is looked at again after the quiet period, nothing to do. The files are read in full again after each start ([sizing](../PRODUCTION_HA.md#11-hardware-sizing-starting-points--validate-with-benchmarks)), and no alert covers them: watch the count, or the source disk fills up. |
| The log says `nothing recorded a digest of the N bytes that were archived` (`vtop_file_delete_decisions_total{outcome="unprovable"}`) | File source with `delete_after_commit`. The file is kept, because it cannot be compared with what was archived. After an upgrade from v0.11 or earlier this is so for every file that the old release archived a part of; later it is rare: a batch of the file was on its way when the file was renamed. The first file in an hour is named at WARN, the others at INFO, each once in each run of the engine. No alert covers them, and they stay until you act: watch the count, or the source disk fills up. Copy the file to a new name that a pattern matches, which archives it again, and remove the old one by hand. |
| The log says `comparing this file with what was archived takes longer than a pass has for it` | File source with `delete_after_commit`, and the source files are on an overlay (the root of a container) or on tmpfs. Before it is deleted the file is read to its end in one go there, and no source is read meanwhile. Nothing is lost: new data waits in its files. For one file there is nothing to do. If it comes often and the archive falls behind, keep the source files on a volume of their own, on a disk: a long file is then compared a part at a time |
| The log says `this consumer group has read the topic before, and has no offset for this partition` | Kafka source with `auto_offset_reset: latest`. The partition was added while the engine was stopped, or it is the first start after an upgrade from v0.12.x or earlier. It is read from the beginning of its log, so that nothing written while the engine was stopped is skipped. To skip the old records instead, see the [upgrade note](upgrades.md#upgrading-from-v012x-to-v0130). |
| The log says `could not commit where kafka partitions start` | Kafka source with `auto_offset_reset: latest`. Records are read. But if the engine stops before the offset is committed or a batch of the partition is archived, the next start can skip what was written in between. Check that the engine may read and commit offsets of its group. |
| `vtop_retention_lost_records_total` rising | Kafka retention deleted records before the engine read them. They cannot be archived. Raise the topic's retention above the engine's worst-case lag. |
| `vtop_source_replay_refused_total` rising | A failed range could not be re-read from its source, for example a file rotated away and removed, or one that cannot be opened for five minutes. The path is in the ERROR line beside it. [VtopSourceReplayRefused](runbooks.md#vtopsourcereplayrefused) tells the two apart. |
| The log says `recovery left open batches to another engine name` | The ledger holds open batches under another `engine.name`, whose lease still runs. If that engine still runs, stop one of the two: a ledger is for one engine. If the name was changed, or the host replaced, restart the engine after the `lease_until` in the line. Until then their source ranges may be missing from the archive, so do not delete rotated files. |
| The start, or a command, ends with `ledger row ... cannot be read` | The message names the table, the column and the row. The row was changed by hand, or the ledger is damaged. No start succeeds until it is put right. Stop the engine and follow [VtopLedgerRowUnreadable](runbooks.md#vtopledgerrowunreadable). Do not delete the row: its range may not be archived. |
| `vtop_recovery_held_total{reason="ledger_write_failed"}` above zero | At startup the state store refused recovery's replay decision for a range. The range was held, not lost: it is read again with the ranges above it, which are archived twice. If ranges above it in its file or spool are committed already, only the next start reads it again: keep the file until then. Fix the state store (disk, permissions, connectivity), then restart the engine; that start resolves the old rows. The batch id is in the ERROR line beside it. |
| The log says `could not be read back from the object store` or `is still not committed`, or `vtop_verified_batches_waiting` is above zero, or `process-once` prints `batch(es) of an earlier run are not committed yet`, or `vtop_recovery_held_total{reason="store_unreadable"}` is above zero | The engine stopped after it had stored and verified a batch and before it committed it, and at this start the object store refused to be read, or did not answer. Nothing is lost by that: the batch stays `VERIFIED`, and the engine checks it again while it runs, and at every start. See that the engine can reach the store and may **read** from it (`s3:GetObject`, `s3:GetObjectVersion`, the KMS key), not only write. The count stays until the next start; `vtop_verified_batches_waiting` and `vtopctl status` show how many batches still wait. Do not delete the objects or the ledger row. If an object turns out to be missing or damaged, an ERROR line with `it will not be re-read` names the range, or the engine reads it again from its source. If batches stay `verified` although the store can be read, go by the reason in the log line: [Batches stay VERIFIED](runbooks.md#batches-stay-verified). |
| `vtop_upload_throttled_total` rising | The object store is throttling. Consider `batching.adaptive_width.enabled`. |
| `vtopctl audit-coverage` exits non-zero | A hole in the archive. See [Scrub and coverage audit](scrub-and-audit.md). For a Kafka partition, [a second engine can bring the records back](#kafka-records-that-are-missing-from-the-archive) while the topic still has them. |

`vtopctl status` and `vtopctl list-batches --json` show where each batch is in
its lifecycle. `vtopctl replay` runs recovery once, for every batch that is not
finished, and needs the engine stopped. With `--batch-id <id>` it first prints the
state of that batch, and then does the same for all of them.

**Why a batch failed** is in the ledger too. `vtopctl status` names the 10 newest that
failed (`--limit` changes that), with the source, the range, the age and the error.
`vtopctl list-batches` lists them all:

```bash
vtopctl list-batches --state failed,replay_required --config /etc/vtop/config.yaml
```

- `--state`, `--source` (a part of the path or topic), `--since` (when the batch was
  begun, not when it failed: a time, or an age such as `90m` or `7d`) and `--limit` go
  together. In `status` the first three also choose what is counted.
- A batch that failed is normally `replay_required`, because the engine hands its range
  back at once. It stays `failed` if that write did not reach the ledger. From v0.13.0 a
  start can also leave a row `failed`, with the WARN
  `recovered: FAILED (its first bytes, or all of them, are archived`: under the name that
  its file had before. The running engine sets that one to `superseded` itself, once the
  whole range is archived. If the engine stops before that, the next start compares the
  file again and closes the row. If the state store cannot prove those bytes any more, it
  archives them a second time, which can be all of the range; nothing is lost. So ask for
  both.
- `RANGE` is `b<first>-<end>` in bytes for a file or spool, with the end not
  included, and `p<partition>-<first>-<last>` in offsets for Kafka.
- A running engine reads the range of a failed batch again, as a new batch. The row of
  the failed one stays. A start or `vtopctl replay` retires it once it finds the range in
  the archive (Kafka: once its source has been committed past it). Until then each start
  hands the range back once more, and the row keeps its error. So a row in this list is
  not by itself a gap in the archive: `vtopctl audit-coverage` finds those.
- A batch that ended because the store did not answer a verification request, because the
  ledger did not take a write, or because its manifest could not be written to
  `engine.work_dir`, is not `failed`. Its row keeps the state it had reached, without an
  error. The reason is only in the log: the ERROR line `batch ended in an error before
  it was VERIFIED` has the batch id, the source and the range.
- User names, passwords and query strings are normally cut out of a URL in an error, and an AWS
  access key id becomes `<key-id>`. An error can quote a tool or a server, so read it
  before you post it.
- With a filter or `--limit`, `list-batches` reads only the rows it lists. A row that
  cannot be read is then found by `vtopctl status`, or by a list without them.

`status` counts the ledger at one instant. `list-batches` prints a large ledger
as it reads it, 500 rows at a time, newest first: the batches are those of the
moment it started, each in the state it had when its page was read, and one
that a prune deleted before that is left out. If it fails partway it prints the
error on stderr and exits non-zero, and what it wrote with `--json` is not
valid JSON. Check the exit status before you use the output.

### Kafka partitions that wait behind a backlog

With a backlog in many partitions of one topic, every release up to v0.12.17 reads some of
them over and over and the others not at all until the backlog is gone
([Known limitations](../reference/limitations.md#known-limitations), *Kafka topic with many
partitions and a backlog*). The topic's retention can remove their records before that.

From v0.13.0 on the partitions of such a topic have their turns, unless one of these holds:

- **There is no room for its partitions.** The engine reckons with a full batch for each: what the
  topic gave in the last pass, plus 64 bytes for each record. Together they have to fit into
  `batching.max_concurrent_batches` times `batching.max_bytes`. With the defaults there is room
  for 77 partitions with records of 1 KiB, and for 8 with records of 10 KiB (calculated).
  `upload.max_concurrency_ceiling` and the `max_concurrency` of the transport make the room
  smaller.
- **`max_bytes` ends the passes** and not `max_records`, because the records are large.
- **Another topic gives records in the same passes, even a few.** The topic with the backlog is then
  still paused in each of them, and the client begins at its first partitions again. So with many
  topics in use this is the usual case. Topics without new records do not count.
- **One broker leads more than about 50 partitions with a backlog.** One answer of a broker has at
  most 50 MiB, and up to 1 MiB of each partition. The client moves on by one partition with each
  request, so the others wait for many answers. They do have their turns, but late.

Several topics that have a backlog at once share the reading. Each of them is then read faster
than before, but not as much as one alone. Beside a topic that gets a few records all the time a
backlog is read a little faster with small batches, or not at all, and a record of the small topic
can now and then wait longer than before: 12 seconds were measured, and it can be more with a slow
store.

**How to see it.** From v0.12.17 on the engine names such partitions after ten minutes, in the WARN
line `kafka partitions are still waiting`. From v0.13.0 on there is the alert
[VtopKafkaPartitionWaiting](runbooks.md#vtopkafkapartitionwaiting) as well. In older releases:

1. **The engine's log**, from v0.8.0 on: a WARN line `kafka partition re-assigned after
   stall` or `kafka consumer rebuilt after stall`, with `topic`, `partition`, `next_offset`
   and `lag`. In our run it named 50 of 60 partitions within 16 seconds. Many partitions of
   one topic at once, beside a backlog, are partitions that wait. A single one can have
   another cause. The engine says it twice for each partition and then only after new
   records were written to it, so no new line does not mean that it is read.
2. **The group's offsets**, twice, a few minutes apart and longer than
   `batching.max_batch_age_seconds`:
   `kafka-consumer-groups.sh --bootstrap-server BROKER --describe --group vtop-engine` (or
   your `consumer_group`). Partitions that wait stand still while others of the topic move
   on. A partition that nothing was archived of yet has no offset and **is not in the list**:
   compare with `kafka-topics.sh --bootstrap-server BROKER --describe --topic TOPIC`.
   An empty partition is not in it either; `kafka-get-offsets.sh` tells the two apart.
   Under `auto_offset_reset: latest` the engine commits where it starts a partition from
   v0.13.0 on, so there it is listed.
3. **kafka-exporter**: look at `kafka_consumergroup_lag` for each partition. One without an
   offset has a lag of -1 and is left out of the topic's sum, so `VtopSourceLagGrowing` does
   not see it.

`vtop_retention_lost_records_total` and `VtopRetentionLoss` tell you what was lost. Before
v0.13.0 they do so only for partitions with an offset: one that nothing was archived of yet can
lose records without either. From v0.13.0 on that is so only for what is removed before the
engine first looks at the log after a start. If the partition's oldest offset
(`kafka-get-offsets.sh --bootstrap-server BROKER --topic TOPIC --time earliest`) rises before
anything of it is archived, records are gone.

**What to do:**

- **Raise the topic's retention**, both `retention.ms` and `retention.bytes`, before the
  backlog is worked off. It has to be longer than the whole backlog takes at the pace the
  engine archives **now**. That pace is low while this lasts: 4 MiB/s in our run. If more is
  written than archived, the backlog does not end and no retention is long enough.
- **With `auto_offset_reset: latest`, do not restart the engine** while partitions wait. In every
  release before v0.13.0, v0.12.17 included, a start goes to the end of a partition that nothing
  was archived of yet and that the consumer group has no offset for, and skips what is in it.
- **From v0.13.0 on, make room for the topic**, if the engine has the memory: raise
  `batching.max_concurrent_batches`, or lower `batching.max_records`, which makes more and
  smaller objects. A backlog can fill one batch in memory for each partition, beside the
  batches that are being stored: with the defaults about 800 MiB each (calculated).
- **Do not start a second engine to share the work.** Engines do not divide the partitions of a
  topic: each reads all of them, and everything is archived twice.
- **To save single partitions** before retention reaches them, a second engine can archive just
  those: with its own `engine.name`, `consumer_group`, ledger and work directory, and with an
  offset set for **every** partition of the topic before its first start. The ones to save get
  their oldest offset, or the first engine's if it has one, and all others the end. Take a few
  at a time, since the second engine has the same fault. Use the steps under
  [Read from the hole to the end](#read-from-the-hole-to-the-end), but **leave the first engine
  running: skip step 1 and the start in step 6** (not tested for this case). What it reads is archived again when the first engine gets there,
  so readers have to drop the duplicates.

## The host's clock was set back

The engine resumes a source from the ledger row created last. Releases v0.7.0
to v0.12.6 stamp a row with the host's clock alone, so after an NTP step, a
reset hardware clock or a restored VM a new row can look older than the rows
before it, and the next restart resumes at the wrong one. For a source that is
only appended to, that archives lines twice. For a file cut short and written
again in place (`copytruncate`), a path or inode number used again, or a Kafka
log whose offsets started again lower down, it can skip lines.

From v0.12.7 on, no row is created below an older one, whatever the clock does.
The rows an earlier release wrote stay as they are: on PostgreSQL, run the query
below before the first start of the new release.

| Message | What it means and what to do |
|---|---|
| `this host's clock is ... s behind the newest row in the ledger` | Said once when the clock falls behind, and at each start while it is; a further step back in the meantime is not said again. Archiving goes on, and restarts resume where they should from rows that v0.12.7 or later wrote: for those there is nothing to repair. **If an earlier release wrote to a PostgreSQL ledger, run the query below**, with the engine stopped, unless it was done before this start: such a ledger can make a start skip lines. This message is not the test for it. A clock that has caught up again gives no message, and the rows are still in the wrong order. Until the clock has passed the newest row, new rows are created at that row's time: only `created_at` in the ledger shows it. Object keys, manifests, `updated_at` and leases follow the clock as it is, so an hour's objects can sit under the wrong hour, and pruning keeps rows stamped ahead of the clock for that much longer. Fix the time synchronisation. A clock that was years ahead leaves the ledger behind it for years, without harm. |
| `the ledger holds two newest rows for ...` | An earlier release archived this source while the clock was set back. The engine resumes where it can only archive lines twice, not skip them: at the lower of the two ends, or, where they are of two files or two contents of one file, at the end of the one archived last, and at the start of any other file. It ends with the source's next batch. SQLite ledgers only. |

**Was I hit?** With the engine stopped, run the query for your ledger before the
first start of the new release, and on PostgreSQL before the next
`vtopctl prune-ledger`. **On PostgreSQL this is a required step**, whether or not
the engine warns. Use `sqlite3 -header state.db < query.sql`, or `psql -f`; it
only reads. No output means that the ledger shows nothing. It cannot show a row that pruning has
deleted. On PostgreSQL it takes the order of the rows from the transaction that
changed each one last (`xmin`): rows restored from a dump have none, and on a
server that has run more than two billion transactions since a row was written
it can be wrong.

- `skipped`: a restart resumed too high. What lies between `from_byte` and
  `to_byte` was not archived.
- `next restart`: releases to v0.12.6 will do so at the next restart. So will
  a later release on PostgreSQL, where the engine has no second order of the
  rows to go by, and a prune can also delete the row that shows it. On SQLite a
  later release skips nothing.
- `next restart if its inode is N`: the same, but only if the file now at the
  path has that inode number (`ls -i`), because the number was used again. Any
  other file is read from its start.

On SQLite, a Kafka partition that such rows show as cut short resumes at the end
of its newest row. Where that row filled a gap below others, a range is archived
twice without a message; none is skipped.

`vtopctl audit-coverage` does not find these stretches: it puts a file's rows in
the order they were created too.

```sql
-- SQLite
WITH done AS (
  SELECT CASE source_type
           WHEN 'kafka' THEN json_extract(progress_end_json, '$.topic') || '/'
             || json_extract(progress_end_json, '$.partition') || ' '
             || json_extract(progress_end_json, '$.consumer_group') || ' '
             || COALESCE(json_extract(progress_end_json, '$.topic_id'), '')
           ELSE json_extract(progress_end_json, '$.path') END AS source,
         COALESCE(json_extract(progress_start_json, '$.start_byte'),
                  json_extract(progress_start_json, '$.start_offset')) AS starts,
         COALESCE(json_extract(progress_end_json, '$.end_byte'),
                  json_extract(progress_end_json, '$.end_offset') + 1) AS ends,
         json_extract(progress_end_json, '$.inode') AS inode,
         json_extract(progress_end_json, '$.content_fingerprint.len') AS page_len,
         json_extract(progress_end_json, '$.content_fingerprint.sha256') AS page,
         created_at, rowid AS written
  FROM batches WHERE state = 'source_committed'
), ranked AS (
  SELECT *, LAG(ends) OVER w AS last_end, LAG(inode) OVER w AS last_inode,
         LAG(page_len) OVER w AS last_page_len, LAG(page) OVER w AS last_page,
         LAG(created_at) OVER w AS last_created, LAG(written) OVER w AS last_written,
         ROW_NUMBER() OVER (PARTITION BY source ORDER BY created_at DESC) AS by_time,
         ROW_NUMBER() OVER (PARTITION BY source ORDER BY written DESC) AS by_writing
  FROM done WINDOW w AS (PARTITION BY source ORDER BY written)
), found AS (
  -- s: the first row after a restart; its "last" is the row written before it,
  -- which was stamped below an older row, t. "other": the two rows compared
  -- are of two files, or of two contents of one file.
  SELECT 'skipped' AS what, s.source, s.last_end, s.starts AS to_byte, s.inode,
         CASE WHEN s.last_inode <> s.inode
                OR (s.last_page_len = s.page_len AND s.last_page <> s.page)
              THEN 1 ELSE 0 END AS other
  FROM ranked s JOIN done t ON t.source = s.source AND t.ends = s.starts
    AND t.written < s.last_written AND t.created_at > s.last_created
  WHERE s.starts <> s.last_end
  UNION
  SELECT 'next restart', l.source, l.ends, t.ends, t.inode,
         CASE WHEN l.inode <> t.inode OR (l.page_len = t.page_len AND l.page <> t.page)
              THEN 1 ELSE 0 END
  FROM ranked t JOIN ranked l ON l.source = t.source
  WHERE t.by_time = 1 AND l.by_writing = 1 AND l.written > t.written
)
SELECT CASE WHEN what = 'next restart' AND other = 1
            THEN 'next restart if its inode is ' || COALESCE(CAST(inode AS TEXT), 'unknown')
            ELSE what END AS what,
       source, CASE other WHEN 1 THEN 0 ELSE last_end END AS from_byte, to_byte
FROM found
WHERE to_byte > CASE other WHEN 1 THEN 0 ELSE last_end END;
```

```sql
-- PostgreSQL
WITH done AS (
  SELECT CASE source_type
           WHEN 'kafka' THEN concat(progress_end_json::jsonb ->> 'topic', '/',
             progress_end_json::jsonb ->> 'partition', ' ',
             progress_end_json::jsonb ->> 'consumer_group', ' ',
             progress_end_json::jsonb ->> 'topic_id')
           ELSE progress_end_json::jsonb ->> 'path' END AS source,
         COALESCE((progress_start_json::jsonb ->> 'start_byte')::bigint,
                  (progress_start_json::jsonb ->> 'start_offset')::bigint) AS starts,
         COALESCE((progress_end_json::jsonb ->> 'end_byte')::bigint,
                  (progress_end_json::jsonb ->> 'end_offset')::bigint + 1) AS ends,
         progress_end_json::jsonb ->> 'inode' AS inode,
         progress_end_json::jsonb #>> '{content_fingerprint,len}' AS page_len,
         progress_end_json::jsonb #>> '{content_fingerprint,sha256}' AS page,
         created_at, -age(xmin)::bigint AS written
  FROM batches WHERE state = 'source_committed'
), ranked AS (
  SELECT *, LAG(ends) OVER w AS last_end, LAG(inode) OVER w AS last_inode,
         LAG(page_len) OVER w AS last_page_len, LAG(page) OVER w AS last_page,
         LAG(created_at) OVER w AS last_created, LAG(written) OVER w AS last_written,
         ROW_NUMBER() OVER (PARTITION BY source ORDER BY created_at DESC) AS by_time,
         ROW_NUMBER() OVER (PARTITION BY source ORDER BY written DESC) AS by_writing
  FROM done WINDOW w AS (PARTITION BY source ORDER BY written)
), found AS (
  -- s: the first row after a restart; its "last" is the row written before it,
  -- which was stamped below an older row, t. "other": the two rows compared
  -- are of two files, or of two contents of one file.
  SELECT 'skipped' AS what, s.source, s.last_end, s.starts AS to_byte, s.inode,
         CASE WHEN s.last_inode <> s.inode
                OR (s.last_page_len = s.page_len AND s.last_page <> s.page)
              THEN 1 ELSE 0 END AS other
  FROM ranked s JOIN done t ON t.source = s.source AND t.ends = s.starts
    AND t.written < s.last_written AND t.created_at > s.last_created
  WHERE s.starts <> s.last_end
  UNION
  SELECT 'next restart', l.source, l.ends, t.ends, t.inode,
         CASE WHEN l.inode <> t.inode OR (l.page_len = t.page_len AND l.page <> t.page)
              THEN 1 ELSE 0 END
  FROM ranked t JOIN ranked l ON l.source = t.source
  WHERE t.by_time = 1 AND l.by_writing = 1 AND l.written > t.written
)
SELECT CASE WHEN what = 'next restart' AND other = 1
            THEN 'next restart if its inode is ' || COALESCE(CAST(inode AS TEXT), 'unknown')
            ELSE what END AS what,
       source, CASE other WHEN 1 THEN 0 ELSE last_end END AS from_byte, to_byte
FROM found
WHERE to_byte > CASE other WHEN 1 THEN 0 ELSE last_end END;
```

**What to do for a file or a spool.** If it has not been cut short or replaced
since, copy the stretch into a new file that the source's `paths` match, and the
engine archives it. Do this with the engine stopped, before its start, on
PostgreSQL for each `next restart`, and wherever `delete_after_commit` is on. In
the file's directory, with `FROM_BYTE` and `TO_BYTE` set to the numbers of the
row (`paths` must not match `recovered.part`):

```bash
rm -f recovered.part
if [ "$(wc -c < app.log)" -ge "$TO_BYTE" ]; then
  { tail -c +$((FROM_BYTE + 1)) app.log | head -c $((TO_BYTE - FROM_BYTE - 1))
    tail -c +$((TO_BYTE)) app.log | head -n 1; } > recovered.part
fi
if [ -s recovered.part ] && [ -z "$(tail -c 1 recovered.part)" ]; then
  mv recovered.part app.log.recovered
else
  rm -f recovered.part
  echo "nothing copied: app.log does not reach the end of the line at TO_BYTE yet"
fi
```

- **The file must have reached `to_byte`** when it is copied, and the copy must
  have at least `to_byte` - `from_byte` bytes. What is written into the stretch
  after a shorter copy is in no object: the engine resumes behind it. If nothing
  was copied, leave the engine stopped and copy again when the file is long
  enough. If it is still far from that, start the engine instead: a file shorter
  than `to_byte` is read from its start, and lines are archived twice.
- **`to_byte` can be inside a line** of the new content. The commands copy on to
  the end of that line, because the engine does not archive a last line without
  its newline. The end of that line is archived once more on its own, where the
  restart resumed.
- Lines of the copy that were archived after all are then archived twice.

**What to do for Kafka.** `from_byte` and `to_byte` are offsets: the first that
was not archived, and the first after it that was read or will be. The engine
has no command that reads a committed range again (`vtopctl replay` takes
unfinished batches only), and on PostgreSQL a start goes past a `next restart`
row. While the topic still retains the offsets, a second engine can read them:
follow [Read one hole only](#read-one-hole-only). The first engine need not wait
for this.

**On a release to v0.12.6, after a step back:** do not restart the engine until
the clock has passed the time it showed before the step and each source has
archived something since. The running engine holds the right position in memory,
and a row created later than all others makes the ledger agree with it.

**Going back to v0.12.6 or earlier** brings all of this back. Do not do it while
the clock is behind the ledger (the first message above): every source's next
rows then sort below its older ones, and after a clock that was years ahead that
lasts for years.

### PostgreSQL: spools before the first start of v0.12.17

This is for a syslog spool source with a PostgreSQL ledger that a release from
v0.7.0 to v0.12.6 may have written while the clock was set back. A batch of a
spool that is not committed yet can look older there than the last commit.
v0.12.17 and later then do not see that the spool was written over, and can skip
lines. So these steps are also for a first start of v0.13.0 or later, if v0.12.17
never ran. Do not start the old release again to settle such a batch: it can close
a failed one without reading it again.

1. Stop every engine that uses the ledger. Run the query above, and archive what
   it names as `next restart`.
2. List the spools that have such a batch:

   ```sql
   SELECT b.progress_end_json::jsonb ->> 'path' AS path, b.batch_id, b.state, b.created_at
   FROM batches b
   WHERE b.source_type = 'syslog_spool'
     AND b.state NOT IN ('source_committed', 'superseded')
     AND b.created_at <= COALESCE((
       SELECT max(c.created_at) FROM batches c
       WHERE c.source_type = 'syslog_spool' AND c.state = 'source_committed'
         AND c.progress_end_json::jsonb ->> 'path' = b.progress_end_json::jsonb ->> 'path'),
       b.created_at)
   ORDER BY 1, b.created_at;
   ```

3. If it gives no row, start the new release. Otherwise copy each spool that it
   names, whole, to a new name that the source's `paths` match, right before you
   start the new release. Nothing should write to the spool between the copy and
   the start: lines written in that time can be missed. Keep the copy until it is
   archived. Lines can be archived twice by that.

## Kafka records that are missing from the archive

`vtopctl audit-coverage` exits 1 and prints a `hole` line for a Kafka partition,
or the query under [The host's clock was set back](#the-hosts-clock-was-set-back)
names a stretch of one:

```text
hole [40842, 49408): failed and never re-archived (...)
```

The first number is the first offset that is missing, the second the first one
after the hole. `gap` lines are something else: compaction and transactions leave
them.

v0.11.0 to v0.12.10 could leave such a hole after failed uploads (#1175 has the
cause). Upgrading does not close it. In our runs a plain restart of the engine did
not either, nor did `vtopctl replay --batch-id` for a failed batch of the lowest
hole. A second engine with its own ledger can read the records again
**while the topic still has them**. What the topic no longer retains cannot be
recovered from Kafka.

There are two ways. They set `auto_offset_reset` differently, so do not mix them.

| | [Read from the hole to the end](#read-from-the-hole-to-the-end) | [Read one hole only](#read-one-hole-only) |
|---|---|---|
| Use it for | holes that `audit-coverage` names, one or many, in any number of partitions | one stretch of one partition, as the clock query names it, or when you need few duplicates and accept that it was not tested on this fault |
| The second engine | starts at the lowest hole of each partition and reads on to the end | starts at the hole and is stopped just after it |
| `auto_offset_reset` | `earliest`: every partition gets an offset first, so it only matters if retention removes one, and `latest` would then jump to the end in releases before v0.13.0 | `latest`: a partition that gets no offset by mistake is not read from its start by a release before v0.13.0 |
| Duplicates | everything from the lowest hole to the end of the partition | what is read after the hole until the engine is stopped |
| Tested on | 13 runs in which v0.12.10's Kafka source had left holes | one hole of 120 offsets that was made by hand, not on this fault |

For both, use v0.12.11 or later as the second engine: with v0.11.0 to v0.12.10 a
failed upload during the repair can leave a new hole. For a topic that was deleted
and created again, use the steps under
[VtopKafkaTopicRecreated](runbooks.md#vtopkafkatopicrecreated) instead. A `hole`
that says `failed and never re-archived` under the old topic's id cannot be read
again, and records skipped at the start of the new topic are named as a `hole` only
where its ranges begin exactly at the end of the old one's.

### Read from the hole to the end

Points marked (not tested) were not part of our runs. Example names: topic
`app-logs`, broker `kafka:9092`, new group `vtop-repair`.

1. **Stop the first engine**, as we did in our runs, if you can wait for its lag to
   be 0 or close to it. While it is stopped it archives nothing, from any source,
   and Kafka's retention goes on: make sure that every topic keeps its records for
   longer than the repair takes. By the code the first engine can also go on
   running, because the second one shares no ledger, group or work directory with
   it (not tested with these steps).
   **Find the holes:** `vtopctl audit-coverage --config /etc/vtop/config.yaml`.
   For every partition (`app-logs[0]`), note the first number of its lowest `hole`
   line and the second number of its last one. If a failed batch names a range
   below the partition's first committed offset, the audit prints it as a `hole`
   too: treat it the same (not tested).
2. **Check that Kafka still has that offset** (not tested):
   `kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic app-logs --time earliest`.
   If a partition's earliest offset is above the start of the hole, retention has
   removed the records between the two, and no engine can bring those back. Start
   at the earliest offset then. If the earliest offset is at or above the end of a
   partition's last hole, nothing of it can be brought back: leave that partition
   at its end.
3. **Copy the config** to `/etc/vtop/repair.yaml` and change these in the copy:
    - its own `engine.name`, `engine.work_dir` and `engine.state_store`. We used a
      new SQLite file, `sqlite:///var/lib/vtop-repair/state.db`; the directory must
      exist.
    - its own directory for `engine.ledger_digest_dir`, if that is set.
    - `sources.kafka.consumer_group: vtop-repair`, and
      `sources.kafka.auto_offset_reset: earliest`.
    - `sources.kafka.topic_include_regex` for this topic alone (`^app-logs$`). Our
      test had one topic.
    - no `sources.file` and no `sources.syslog_spool`: started with `vtopctl run`,
      the copy would archive them again, and delete files where
      `delete_after_commit` is on.

    Keep the bucket.

4. **Set the new group's offsets before the engine's first run:** all partitions to
   the end, then each partition with a hole to the start of its lowest hole. A
   partition without an offset would be read as `auto_offset_reset` says.

    ```bash
    kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group vtop-repair \
      --topic app-logs --reset-offsets --to-latest --execute
    kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group vtop-repair \
      --topic app-logs:0 --reset-offsets --to-offset 40842 --execute
    ```

5. **Run this again and again:**
   `vtopctl process-once --source kafka --config /etc/vtop/repair.yaml`, until for
   each repaired partition `CURRENT-OFFSET` of the new group is at or above the
   second number of its last hole:
   `kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group vtop-repair`.
   Everything up to there is then archived. In our runs we went on until the lag was
   0, with nothing being written to the topic. With a producer running, or with
   transactions, the lag may never be 0 (not tested). A partition with a transaction that
   is still open is named: nothing from its first record on is read before it ends
   ([VtopKafkaTransactionOpen](runbooks.md#vtopkafkatransactionopen)). One run reads at most
   `batching.max_records` records of the topic (default 10,000), so a large topic
   needs a loop; ours took 9 to 17 runs with 20,000. If it exits with an error, stop
   and look at the error first.
6. **Check it:** `vtopctl audit-coverage --config /etc/vtop/repair.yaml` must exit
   0, and for each repaired partition print `ok` and a range that begins at the
   offset you set and ends after its last hole. Then start the first engine again,
   if you stopped it. **The audit of the first ledger still exits 1 and keeps naming
   the hole.** Keep both outputs, and the repair ledger.

**The price is duplicates.** Everything from the start of the lowest hole to the end
of the partition is archived a second time, normally in other objects: about 160,000
to 330,000 extra copies in runs of 375,000 records. Readers must drop the duplicates;
each manifest names its object's partition and offsets. Where both engines cut the
same batch, two manifests can name the same object, so do not delete objects as
duplicates without checking that.

**What was tested** ([run](https://github.com/allamiro/vtop-engine/actions/runs/51457518672)):
13 runs in which v0.12.10's Kafka source had left holes, 6 with a SQLite ledger and 7
with PostgreSQL. The repair closed all of them: its audit passed, and no record was
missing from the bucket. (In one run all of the records, and in two runs a part, were
in the bucket before the repair, in objects that no committed batch names.) The repair
ledger was SQLite each time, one engine ran at a time, and there was no other load.
The repair engine was the old one too. v0.12.11 differs from it only in how the Kafka
source goes back after a failed batch, so by the code the steps are the same with it.

### Read one hole only

`FROM` is the first offset that is missing and `TO` the first one after the hole: the
two numbers of the `hole` line, or `from_byte` and `to_byte` of the clock query. The
first engine need not stop for this.

1. Check that the topic still has `FROM`, as in step 2 above (not tested). If
   retention has removed it, the second engine goes to the end of the partition and
   reads nothing of the hole.
2. Give the second engine a configuration of its own: another `engine.name`,
   `engine.work_dir` and `engine.state_store` (a new SQLite file), and in
   `sources.kafka` another `consumer_group`, a `topic_include_regex` for this topic
   alone and `auto_offset_reset: latest`. No other source.
3. Set that group's offsets before its first start, **first every partition to the end**,
   then this one to the hole. From v0.13.0 on a partition without an offset is read from
   its start, because the group has one for another partition of the topic:

    ```bash
    kafka-consumer-groups.sh --bootstrap-server BROKER --group NEW_GROUP \
      --topic TOPIC --reset-offsets --to-latest --execute
    kafka-consumer-groups.sh --bootstrap-server BROKER --group NEW_GROUP \
      --topic TOPIC:PARTITION --reset-offsets --to-offset FROM --execute
    ```

4. Run it until the group's committed offset for the partition
   (`kafka-consumer-groups.sh --bootstrap-server BROKER --group NEW_GROUP --describe`)
   is `TO` or higher, then stop it for good. An engine commits an offset only once
   the records below it are archived and verified. What it read from `TO` on is
   archived twice.

It works because an engine takes a partition's position from the ledger rows of its
own `consumer_group`, and without any from the group's committed offset. The steps
were [run](https://github.com/allamiro/vtop-engine/actions/runs/51199628808) against
Kafka 3.7.2 and 4.4.0. The first engine's ledger was changed by hand so that it
skipped 120 offsets; the second engine archived each of them once, and no record of
the topic was missing.

## Stopping

- **`shutdown flush incomplete`, exit 1.** The engine could not archive
  everything it had buffered. Nothing is lost: source progress was not
  committed for those batches, so the next start reads them again.
- **The stop hangs.** The flush is waiting on an unreachable object store. A
  second SIGINT or SIGTERM abandons it and exits 1, safely. Give the service
  manager a longer stop timeout next time. See
  [Stopping `vtopctl run`](../reference/cli.md#stopping-vtopctl-run).

## A range without a leader after its node restarted

A data node was killed or lost power, came back on its own disk, and the range
still has no leader.

**From v0.13.0, in a range with more than one replica,** the node asks the others
before it uses the lease that the process before it held. If that one may have led under it, the node takes a new
epoch. It says so once, in an INFO line that begins `this node has a lease whose
epoch may have been used`. How that line ends tells you what comes next:

- `is taking a new one at once`: a leader within a few seconds. This is the ordinary
  case: metadata renewed the lease one `lease_duration_ms` or more after it had granted it,
  and the node knows that the process that led under it is gone.
- `The range has a leader once it has run out`: metadata has not yet renewed the lease one
  `lease_duration_ms` after it had granted it, it did not say when that was, or other
  replicas hold more records. Wait for about one lease
  duration (15 seconds by default), and a few seconds more if another replica has more
  records.
- `Nothing to do, unless this comes back at every start`: the file `led-grant` in the data
  directory does not name this lease, as at the first start after an upgrade, or on a data
  directory from a backup. Wait as above. If it comes back at every such restart, the file
  cannot be written: look whether the disk is full or the file belongs to another user.

A WARN line with the same beginning and `It waits until that lease has run out` means that
the node cannot tell whether its old process is gone. One that was paused may still be there.
The line says why:

- `could not be locked`: it is so after every such restart. The line `cannot lock` from the
  start of the node has the cause. Keep the data directory on a file system that takes locks,
  or free space if the disk is full
  ([One process on a data directory](../deploy/cluster-plane.md#one-process-on-a-data-directory)).
- `has the boot id of another machine, or of this one before it was started again`: nothing to
  do if this machine was started again. If not, another machine has the same directory. Make
  sure that no process there uses it.
- `has no boot id that can be read`: it is so after every such restart on a system other than
  Linux. On Linux, make `/proc/sys/kernel/random/boot_id` readable for the node.

If none of these lines is there, and the log says "this replica is not campaigning", too few
replicas answer. That line names the ones that are missing.

**Up to v0.12.x, and from v0.13.0 on in a range of one replica or with an
administrative lease,** the node logs one WARN line again and again, with this message
and this error:

```text
refusing to expose the boundary this round: its transition record could not be written first, and a boundary metadata does not hold cannot floor the next promotion (#449)
error=metadata refused the promotion report (Rejected(InvalidTransition("epoch <N> is already recorded as established; an established transition is final"))); the transition stays as it was
```

Read the lease:

```bash
vtopctl meta range-lease --config <meta client yaml> \
  --topic-uuid <topic uuid> --range-uuid <range uuid>
```

**It prints a time after `expires_at_ms=`.** Wait. The node renews the lease
once more before it lets it run out, so a replica leads at a new epoch after about two
lease durations (15 seconds each by default).

**It prints `expires_at_ms=never`.** This is an *administrative lease*: an
operator's program gave the range to this node, with no end. `vtopctl`
has no command for that. The node does not lead again by itself, and no other
replica may take over. This holds for v0.13.0 too. It was read in the code,
not run.

- **Cause.** The restarted node reports its promotion a second time, metadata
  keeps the first report and refuses the second, and the epoch never changes
  because this lease never runs out.
- **What to do.** Stop that data node in the normal way (SIGTERM, not a kill) and
  wait until it has ended. On the way out it gives the lease back and logs
  `range lease released for shutdown`. Then start it on the same disk. The
  range now has an ordinary lease that any of its replicas can take. If it must
  stay on this node, grant the administrative lease again with the program that
  granted it.
- **If the log says `lease release refused` or `lease release failed` instead**,
  this lease does not run out, whatever the line says. Metadata was not
  reachable, or it is below feature level 9 and allows only operators to
  release a lease. Release it, or grant it again, with the program that granted
  it. The same is needed when the node does not come back at all.

An orderly stop of a healthy node gives an administrative lease back too. So do
not count on such a lease to keep a range on one node across restarts.

## A data node has no address for the metadata leader

A data node logs this WARN line for a range at once, and then once a minute
while it lasts. It says it at once again when another such voter leads, or when
metadata had answered in between:

```text
the metadata leader is node <N>, and lease.admin_peers has no entry for it, so this node cannot ask it. Until it has one, or another voter leads, this node cannot take the range or keep it, and as a follower it refuses the leader's writes. ...
```

Only the metadata leader answers for a range's lease. A voter that does not lead
gives the leader's node id, and the address has to be in the data node's own
config. So a node that lists one voter works while that voter leads, and is cut
off by the next metadata election. It has no fault otherwise, and neither does
the metadata group.

**What it costs.** This node cannot take over the range. If it leads, it loses
the lease when that runs out. If all replicas of the range have the same gap,
the range has no leader until a voter that they list leads again.

**What to do.** List every metadata voter in `lease.admin_peers`, the one in
`admin_endpoint` too, on every data node of the range, and restart them one at a
time:

```yaml
lease:
  admin_endpoint: "meta-1.example.com:9201"
  admin_peers:
    - { node_id: 1, endpoint: "meta-1.example.com:9201" }
    - { node_id: 2, endpoint: "meta-2.example.com:9201" }
    - { node_id: 3, endpoint: "meta-3.example.com:9201" }
```

`node_id` is the voter's id in its own config. Do this also after a voter was
added or replaced. The Helm chart lists every metadata pod by itself.

Releases without this line log `lease agent round failed; retrying`, or on a
follower `lease watch round failed`, in every round, with `is not the metadata
leader; it named node <N>`. The same line in every round, with the same number,
means the same thing. A few of them during an election do not.

## Cluster plane on Kubernetes

| Symptom | Cause and fix |
|---|---|
| `helm template` fails with `... is required` | An identity or Secret name has no value. The chart never defaults them; the message names the value. |
| Pods restart once or twice on a fresh install | A node exits when a peer's name does not resolve yet. It settles within about a minute. Do not loosen the probes. |
| Every pod stays not ready under `data.topology: replicated` | Expected until `vtopctl meta init` has run and the topic, range and node registrations exist. Bootstrap first. |
| `vtopctl meta` fails during the TLS handshake | Port-forward a specific pod, not the Service, and set `server_name` in `admin.yaml` to that pod's headless FQDN; the default `localhost` never matches. |
| A pod reports `503 not ready: <reason>` on `/readyz` | Read the reason. A fenced lease holder going not ready is correct: it must refuse writes. |

See [Kubernetes with Helm](../deploy/kubernetes.md) and the
[chart README](../../helm/vtop/README.md).

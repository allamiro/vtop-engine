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
| `vtop_source_read_errors_total` rising, or `process-once` prints `source(s) could not be read` | A source cannot be read. The WARN line `source read failed; skipping this cycle` names it and the reason. It is tried again on every pass, and the line repeats once a minute. If the line names a directory, the engine cannot list it: let the engine's user read it, or narrow the pattern. |
| `process cycle error` in the log, on every pass | The engine cannot list a source, for example because no Kafka broker answers. Nothing of that source type is read, and `vtop_source_read_errors_total` counts each try. The line has the reason. |
| `vtop_kafka_partition_events_total{event="recreated_or_truncated"}` above zero | A Kafka topic was deleted and recreated, or its log was cut short, while the engine ran. A recreated topic is read from its beginning, and a WARN line says that its id changed: nothing to do. Without that line, records can be missing from the archive, and a restart does not read them. See [VtopKafkaTopicRecreated](runbooks.md#vtopkafkatopicrecreated). |
| `vtop_kafka_partition_events_total{event="start_deferred"}` keeps rising | Kafka partitions are not read yet, because the consumer group's coordinator or the partition's leader does not say where the reading has to start, or because a batch failed and the broker does not say whether the topic is still the one it was read from. Every partition that has a start is read, and nothing is skipped. **No alert fires on this event, and lag monitoring does not show such a partition**, because the group can have no offset for it. Alert on a rise of the counter that goes on for some minutes, and look for the WARN lines that say a partition is "not read yet" or "not assigned yet". They name the topic, the partition, the reason and, in `waiting_secs`, how long it has waited. Bring the leader or the coordinator back: the engine asks again about every 10 seconds (every 30 for a failed batch), and nothing has to be done on its side. The engine waits for each question itself, and reads nothing else meanwhile; uploads go on. It waits at most 10 seconds to learn who the leaders are (5 for the broker it is connected to, and 5 over a new connection to another of the `bootstrap_servers` if that one hangs, which a WARN line says) and 5 for the leaders together (1 for each that does not answer, if that is more). Partitions that are being read already stand still for that time. One pass can ask more than one such question. If no broker answers at all, the first of a pass takes up to 10 seconds instead of the 5 up to v0.12.16, and each further one 5 as before. Until then the topic's retention goes on removing records the engine has not read. |
| `process-once` prints `range(s) that failed earlier could not be read again` | A batch failed, and its source no longer has the range: the file was deleted, truncated or replaced since, or the Kafka topic was deleted and created again. The ERROR line with `will not be re-read` names it. `vtopctl list-batches` shows the batch, which is not archived. Restore the file if you have it, or accept the loss. For a file or spool every run says so until then. For a Kafka topic only one run does: it retires the range, which `vtopctl audit-coverage` reports as a `hole` from then on. |
| WARN `kafka partitions are still waiting` | From v0.12.17 on. For ten minutes nothing was read of Kafka partitions that hold records. `partitions` is how many, `lag` how many offsets they are behind in all, and `named` lists the ten that have waited longest. The line comes at most once a minute while it lasts. With a backlog in many partitions some wait until others are done, and a store that takes less than arrives makes all of them slow. Nothing is skipped, but the topic's retention goes on: raise `retention.ms` and `retention.bytes` first, so that they are longer than the backlog takes at the pace the engine archives now. Do not start a second engine to share the work, because each one reads every partition. **With `auto_offset_reset: latest`, do not restart the engine while partitions wait**: a start goes to the end of a partition that nothing was archived of yet and skips what is in it, and this line does not name such partitions. If one partition waits and the others are read to their ends, look at its leader, and for other lines that name it. A lag of 1 on an idle partition can be the marker of a transaction, while a record over `batching.max_bytes` stops another topic: nothing of it waits. |
| `process-once` prints `Kafka partition(s) or recreated topic(s) are not read yet` | The engine does not know yet where to start in the partitions the line names, or whether the topic is still the one a failed batch was read from. They can hold records that are not archived, so do not delete the topic. The log has a WARN line for each with the reason. Run it again. If a failed batch waits and the broker will never give the topic's id, see [VtopKafkaTopicRecreated](runbooks.md#vtopkafkatopicrecreated). |
| `process-once` prints `range(s) that failed earlier were read again only in part` | A batch failed, and its range cannot be read to its end now, so it is not archived. The next run reads it again from its start, which is enough when a Kafka partition was only slow. If it stops there too, repeating the command does not help: the WARN line `source read failed; skipping this cycle` for that source says why. If a record is longer than `batching.max_bytes`, set the limit back to what it was when the range failed. |
| `process-once` prints `source(s) hold more than one run reads of each` | Not a fault. One run archives at most `batching.max_records` lines and `batching.max_bytes` of each file or spool, so a larger one takes several runs. Run it again until it prints `no records available`, or use `vtopctl run`. |
| The log says `a file changed before its turn to be read` or `a spool changed before its turn` | A file or spool waiting for its turn in a large backlog was renamed, cut short or removed. If it was not found under a name a source pattern matches, what it held is not archived: look for the inode in the line under a new name (`find DIR -inum N`), and add a pattern that matches the names files are rotated to. If it was cut short (`copytruncate`), what was cut is archived only from a copy that a pattern matches; the line comes in either case. |
| `vtop_retention_lost_records_total` rising | Kafka retention deleted records before the engine read them. They cannot be archived. Raise the topic's retention above the engine's worst-case lag. |
| `vtop_source_replay_refused_total` rising | A failed range could not be re-read from its source, for example a file rotated away and removed. The path is in the ERROR line beside it. |
| `vtop_recovery_held_total{reason="ledger_write_failed"}` above zero | At startup the state store refused recovery's replay decision for a range. The range was held, not lost: it is read again with the ranges above it, which are archived twice. Fix the state store (disk, permissions, connectivity); the next start resolves the old rows. The batch id is in the ERROR line beside it. |
| `vtop_upload_throttled_total` rising | The object store is throttling. Consider `batching.adaptive_width.enabled`. |
| `vtopctl audit-coverage` exits non-zero | A hole in the archive. See [Scrub and coverage audit](scrub-and-audit.md). |

`vtopctl status` and `vtopctl list-batches --json` show where each batch is in
its lifecycle. `vtopctl replay --batch-id <id>` runs recovery for one batch.

### Kafka partitions that wait behind a backlog

With a backlog in many partitions of one topic, every release up to v0.12.17 reads some of
them over and over and the others not at all until the backlog is gone
([Known limitations](../reference/limitations.md#known-limitations), *Kafka topic with many
partitions and a backlog*). The topic's retention can remove their records before that.

**How to see it.** v0.12.17 names such partitions after ten minutes, in the WARN line `kafka
partitions are still waiting`. In older releases:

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
3. **kafka-exporter**: look at `kafka_consumergroup_lag` for each partition. One without an
   offset has a lag of -1 and is left out of the topic's sum, so `VtopSourceLagGrowing` does
   not see it.

`vtop_retention_lost_records_total` and `VtopRetentionLoss` tell you what was lost, and only
for partitions with an offset. A partition that nothing was archived of yet can lose records
without either. If its oldest offset
(`kafka-get-offsets.sh --bootstrap-server BROKER --topic TOPIC --time earliest`) rises before
anything of it is archived, records are gone.

**What to do:**

- **Raise the topic's retention**, both `retention.ms` and `retention.bytes`, before the
  backlog is worked off. It has to be longer than the whole backlog takes at the pace the
  engine archives **now**. That pace is low while this lasts: 4 MiB/s in our run. If more is
  written than archived, the backlog does not end and no retention is long enough.
- **With `auto_offset_reset: latest`, do not restart the engine** while partitions wait. In every
  release before v0.13.0, v0.12.17 included, a start goes to the end of a partition that nothing
  was archived of yet and that the consumer group has no offset for, and skips what is in it. If a
  restart cannot wait, stop the engine, give the group an offset on these partitions
  (`kafka-consumer-groups.sh --bootstrap-server BROKER --group GROUP --topic TOPIC:PARTITIONS
  --reset-offsets --to-earliest --execute`, or `--to-offset`; not tested for this case), and start
  it again. The offset must not expire before a record of the partition is archived, by default
  7 days after it was set. With `earliest` a partition without an offset is read from its beginning.
- **With `latest`, a partition that retention has passed goes to the end of its log too**, in the
  same releases, and the records it still holds are skipped: see
  [Known limitations](../reference/limitations.md).
- **Do not start a second engine to share the work.** Engines do not divide the partitions of a
  topic: each reads all of them, and everything is archived twice.
- **To save single partitions** before retention reaches them, a second engine can archive just
  those: with its own `engine.name`, `consumer_group`, ledger and work directory, and with an
  offset set for **every** partition of the topic before its first start. The ones to save get
  their oldest offset, or the first engine's if it has one, and all others the end. Take a few
  at a time, since the second engine has the same fault. Use the steps under *What to do
  for Kafka* in [The host's clock was set back](#the-hosts-clock-was-set-back) (not tested for
  this case), with the first engine running. Two things differ. Before step 2, set the end for
  all partitions, with `--topic TOPIC --reset-offsets --to-latest --execute`; then do step 2 for
  each one to save. In step 3 there is no `to_byte`: stop when the group's offset is where the
  first engine has begun to read by now, or at the partition's end. What it reads is archived again when the first engine gets there,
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

1. Give it a configuration of its own: another `engine.name`, `engine.work_dir`
   and `engine.state_store` (a new SQLite file), and in `sources.kafka` another
   `consumer_group`, a `topic_include_regex` for this topic alone and
   `auto_offset_reset: latest`. No other source.
2. Set that group's offset before its first start:
   `kafka-consumer-groups.sh --bootstrap-server BROKER --group NEW_GROUP --topic TOPIC:PARTITION --reset-offsets --to-offset FROM_BYTE --execute`.
3. Run it until the group's committed offset for the partition
   (`kafka-consumer-groups.sh --bootstrap-server BROKER --group NEW_GROUP --describe`)
   is `to_byte` or higher, then stop it for good. An engine commits an offset
   only once the records below it are archived and verified. What it read from
   `to_byte` on is archived twice.

The first engine need not wait for this. It works because an engine takes a
partition's position from the ledger rows of its own `consumer_group`, and
without any from the group's committed offset. The steps were
[run](https://github.com/allamiro/vtop-engine/actions/runs/51199628808) against
Kafka 3.7.2 and 4.4.0. The first engine's ledger was changed by hand so that it
skipped 120 offsets; the second engine archived each of them once, and no record
of the topic was missing. Offsets the topic no longer retains cannot be recovered
from Kafka.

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
v0.12.17 then does not see that the spool was written over, and can skip lines.
Do not start the old release again to settle such a batch: it can close a failed
one without reading it again.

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

## Stopping

- **`shutdown flush incomplete`, exit 1.** The engine could not archive
  everything it had buffered. Nothing is lost: source progress was not
  committed for those batches, so the next start reads them again.
- **The stop hangs.** The flush is waiting on an unreachable object store. A
  second SIGINT or SIGTERM abandons it and exits 1, safely. Give the service
  manager a longer stop timeout next time. See
  [Stopping `vtopctl run`](../reference/cli.md#stopping-vtopctl-run).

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

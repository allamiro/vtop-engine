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
   
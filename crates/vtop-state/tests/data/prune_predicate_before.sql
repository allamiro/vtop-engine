-- The rows a prune may delete, as every release to v0.12.16 asked for them, with the
-- rule for a row that was archived late. The answer of the present form is compared
-- with this one, which reads every row of a path or a topic id for each row.
b.updated_at < $2
AND (b.state = $4
OR (b.state = $1
AND CASE
WHEN b.source_type = 'kafka'
AND (b.progress_end_json::jsonb ->> 'topic_id') IS NOT NULL THEN ( ((b.progress_end_json::jsonb ->> 'end_offset')::bigint) < ( SELECT MAX((n.progress_end_json::jsonb ->> 'end_offset')::bigint) FROM batches n
WHERE n.state = $1
AND n.source_type = 'kafka'
AND (n.progress_end_json::jsonb ->> 'topic') = (b.progress_end_json::jsonb ->> 'topic')
AND (n.progress_end_json::jsonb ->> 'partition') = (b.progress_end_json::jsonb ->> 'partition')
AND (n.progress_end_json::jsonb ->> 'consumer_group') = (b.progress_end_json::jsonb ->> 'consumer_group')
AND (n.progress_end_json::jsonb ->> 'topic_id') = (b.progress_end_json::jsonb ->> 'topic_id') )
OR EXISTS ( SELECT 1 FROM batches n
WHERE n.state = $1
AND n.source_type = 'kafka'
AND (n.progress_end_json::jsonb ->> 'topic') = (b.progress_end_json::jsonb ->> 'topic')
AND (n.progress_end_json::jsonb ->> 'partition') = (b.progress_end_json::jsonb ->> 'partition')
AND (n.progress_end_json::jsonb ->> 'consumer_group') = (b.progress_end_json::jsonb ->> 'consumer_group')
AND (n.progress_end_json::jsonb ->> 'topic_id') = (b.progress_end_json::jsonb ->> 'topic_id')
AND ((n.progress_end_json::jsonb ->> 'end_offset')::bigint) = ((b.progress_end_json::jsonb ->> 'end_offset')::bigint)
AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) ))
AND (SELECT MAX((m.progress_end_json::jsonb ->> 'end_offset')::bigint) FROM batches m
WHERE m.state = $1
AND m.source_type = 'kafka'
AND (m.progress_end_json::jsonb ->> 'topic') = (b.progress_end_json::jsonb ->> 'topic')
AND (m.progress_end_json::jsonb ->> 'partition') = (b.progress_end_json::jsonb ->> 'partition')
AND (m.progress_end_json::jsonb ->> 'consumer_group') = (b.progress_end_json::jsonb ->> 'consumer_group')
AND (m.progress_end_json::jsonb ->> 'topic_id') = (b.progress_end_json::jsonb ->> 'topic_id') ) <= (SELECT (w.progress_end_json::jsonb ->> 'end_offset')::bigint FROM batches w
WHERE w.state = $1
AND w.source_type = 'kafka'
AND (w.progress_end_json::jsonb ->> 'topic') = (b.progress_end_json::jsonb ->> 'topic')
AND (w.progress_end_json::jsonb ->> 'partition') = (b.progress_end_json::jsonb ->> 'partition')
AND (w.progress_end_json::jsonb ->> 'consumer_group') = (b.progress_end_json::jsonb ->> 'consumer_group')
AND (w.progress_end_json::jsonb ->> 'topic_id') = (b.progress_end_json::jsonb ->> 'topic_id')
ORDER BY w.created_at DESC, w.batch_id DESC LIMIT 1)
WHEN b.source_type = 'kafka' THEN EXISTS ( SELECT 1 FROM batches n
WHERE n.state = $1
AND n.source_type = 'kafka'
AND (n.progress_end_json::jsonb ->> 'topic') = (b.progress_end_json::jsonb ->> 'topic')
AND (n.progress_end_json::jsonb ->> 'partition') = (b.progress_end_json::jsonb ->> 'partition')
AND (n.progress_end_json::jsonb ->> 'consumer_group') = (b.progress_end_json::jsonb ->> 'consumer_group')
AND (n.progress_end_json::jsonb ->> 'topic_id') IS NULL
AND (n.created_at, n.batch_id) > (b.created_at, b.batch_id) )
ELSE EXISTS ( SELECT 1 FROM batches n
WHERE n.state = $1
AND n.source_type = b.source_type
AND COALESCE(n.progress_end_json::jsonb ->> 'path', n.source_name) = COALESCE(b.progress_end_json::jsonb ->> 'path', b.source_name)
AND (n.progress_end_json::jsonb ->> 'partition') IS NOT DISTINCT FROM (b.progress_end_json::jsonb ->> 'partition')
AND (n.progress_end_json::jsonb ->> 'consumer_group') IS NOT DISTINCT FROM (b.progress_end_json::jsonb ->> 'consumer_group')
AND ((n.progress_end_json::jsonb -> 'resume') IS NULL
OR (n.progress_end_json::jsonb ->> 'inode') IS NOT DISTINCT FROM (b.progress_end_json::jsonb ->> 'inode'))
AND (n.created_at > b.created_at
OR (n.created_at = b.created_at
AND n.batch_id > b.batch_id)) )
AND NOT EXISTS ( SELECT 1 FROM batches f
WHERE f.state IN ('failed', 'replay_required')
AND f.source_type = b.source_type
AND COALESCE(f.progress_end_json::jsonb ->> 'path', f.source_name) = COALESCE(b.progress_end_json::jsonb ->> 'path', b.source_name)
AND (f.created_at, f.batch_id) < (b.created_at, b.batch_id)
AND (f.progress_end_json::jsonb ->> 'inode') IS NOT DISTINCT FROM (b.progress_end_json::jsonb ->> 'inode')
AND (f.progress_start_json::jsonb ->> 'start_byte')::bigint < (b.progress_end_json::jsonb ->> 'end_byte')::bigint
AND (f.progress_end_json::jsonb ->> 'end_byte')::bigint > (b.progress_start_json::jsonb ->> 'start_byte')::bigint ) END))

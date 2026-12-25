#!/bin/bash
# pg_plan.sh CONTAINER: which index PostgreSQL reads committed_over by, among 200,000 committed rows of other files
set -euo pipefail
q() { docker exec -i "$1" psql -v ON_ERROR_STOP=1 -U vtop -d "$2"; }
grep -q "ROW_NUMBER() OVER (ORDER BY created_at DESC, batch_id DESC) AS rn" crates/vtop-state/src/pg_store.rs
echo "CREATE DATABASE plan" | q "$1" vtop
q "$1" plan < crates/vtop-state/migrations/postgres/0001_state_store.sql > /dev/null
q "$1" plan <<'S' | tee plan.txt
ALTER TABLE batches DISABLE TRIGGER USER;
INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, progress_start_json, progress_end_json, created_at, updated_at)
SELECT 'b' || n, 't', 'file', '/var/log/' || n / 10 || '.log', 'raw', 'source_committed',
  json_build_object('source_type', 'file', 'path', '/var/log/' || n / 10 || '.log', 'inode', n / 10, 'start_byte', n % 10 * 100, 'end_byte', n % 10 * 100)::text,
  json_build_object('source_type', 'file', 'path', '/var/log/' || n / 10 || '.log', 'inode', n / 10, 'start_byte', n % 10 * 100, 'end_byte', n % 10 * 100 + 100)::text,
  '2026-12-25T00:00:00Z', '2026-12-25T00:00:00Z' FROM generate_series(1, 200000) n;
ANALYZE batches;
SET plan_cache_mode = force_generic_plan;
PREPARE over(text, text, text, text, bigint, bigint) AS
WITH of_file AS (SELECT *, ROW_NUMBER() OVER (ORDER BY created_at DESC, batch_id DESC) AS rn FROM batches
  WHERE state = $1 AND source_type = $2 AND COALESCE(progress_end_json::jsonb ->> 'path', source_name) = $3
    AND progress_end_json::jsonb ->> 'inode' = $4)
SELECT rn, batch_id FROM of_file WHERE rn = 1
  OR ((progress_end_json::jsonb ->> 'end_byte')::bigint > $5 AND (progress_start_json::jsonb ->> 'start_byte')::bigint < $6) ORDER BY rn DESC;
EXPLAIN (ANALYZE, COSTS OFF) EXECUTE over('source_committed', 'file', '/var/log/77.log', '77', 0, 1000);
EXPLAIN (ANALYZE, COSTS OFF) EXECUTE over('source_committed', 'file', '/var/log/none.log', '1', 0, 1000);
S
[ "$(grep -cE 'Index (Only )?Scan (Backward )?using idx_batches_commit_newest|Bitmap Index Scan on idx_batches_commit_newest' plan.txt)" = 2 ]

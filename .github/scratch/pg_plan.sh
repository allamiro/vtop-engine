#!/bin/bash
# pg_plan.sh CONTAINER: how PostgreSQL finds the open rows of files, among 300,000 rows of which 100 are open
set -euo pipefail
q() { docker exec -i "$1" psql -v ON_ERROR_STOP=1 -U vtop -d "$2"; }
W='(state < $1 OR (state > $1 AND state < $2) OR state > $2)'
grep -qF "$W" crates/vtop-state/src/pg_store.rs
echo "CREATE DATABASE plan" | q "$1" vtop
q "$1" plan < crates/vtop-state/migrations/postgres/0001_state_store.sql > /dev/null
q "$1" plan <<S | tee plan.txt
ALTER TABLE batches DISABLE TRIGGER USER;
INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, progress_start_json, progress_end_json, created_at, updated_at)
SELECT 'b' || n, 't', CASE WHEN n % 6000 = 0 THEN 'kafka' ELSE 'file' END, '/var/log/' || n / 10 || '.log', 'raw',
  CASE WHEN n % 3000 = 0 THEN (ARRAY['failed', 'replay_required', 'sealed', 'verified', 'discovered', 'batching'])[n / 3000 % 6 + 1]
       WHEN n % 7 = 0 THEN 'superseded' ELSE 'source_committed' END,
  json_build_object('source_type', 'file', 'path', '/var/log/' || n / 10 || '.log', 'inode', n / 10, 'start_byte', n % 10 * 100, 'end_byte', n % 10 * 100)::text,
  json_build_object('source_type', 'file', 'path', '/var/log/' || n / 10 || '.log', 'inode', n / 10, 'start_byte', n % 10 * 100, 'end_byte', n % 10 * 100 + 100)::text,
  '2026-12-25T00:00:00Z', '2026-12-25T00:00:00Z' FROM generate_series(1, 300000) n;
ANALYZE batches;
PREPARE open_rows(text, text, text) AS SELECT batch_id, state FROM batches WHERE $W AND source_type = \$3 ORDER BY created_at ASC;
EXPLAIN (ANALYZE, COSTS OFF) EXECUTE open_rows('source_committed', 'superseded', 'file');
\\echo the plan after ten times
\\o /dev/null
EXECUTE open_rows('source_committed', 'superseded', 'file');
EXECUTE open_rows('source_committed', 'superseded', 'file');
EXECUTE open_rows('source_committed', 'superseded', 'file');
EXECUTE open_rows('source_committed', 'superseded', 'file');
EXECUTE open_rows('source_committed', 'superseded', 'file');
EXECUTE open_rows('source_committed', 'superseded', 'file');
EXECUTE open_rows('source_committed', 'superseded', 'file');
EXECUTE open_rows('source_committed', 'superseded', 'file');
EXECUTE open_rows('source_committed', 'superseded', 'file');
EXECUTE open_rows('source_committed', 'superseded', 'file');
\\o
EXPLAIN (ANALYZE, COSTS OFF) EXECUTE open_rows('source_committed', 'superseded', 'file');
SET plan_cache_mode = force_generic_plan;
\echo generic
EXPLAIN (ANALYZE, COSTS OFF) EXECUTE open_rows('source_committed', 'superseded', 'file');
\echo the old form
EXPLAIN (ANALYZE, COSTS OFF) SELECT batch_id, state FROM batches WHERE state NOT IN ('source_committed', 'superseded') AND source_type = 'file' ORDER BY created_at ASC;
SELECT 'open rows ' || count(*) FROM batches WHERE state NOT IN ('source_committed', 'superseded') AND source_type = 'file';
S
custom=$(sed '/^the plan after ten times/,$d' plan.txt)
grep -q "Seq Scan" <<< "$custom" && exit 1
[ "$(grep -c 'idx_batches_state' <<< "$custom")" -ge 3 ]
# A pooled connection keeps the statement: PostgreSQL must not change to the plan for any values.
later=$(sed -n '/^the plan after ten times/,/^generic/p' plan.txt)
[ "$(grep -c 'idx_batches_state' <<< "$later")" -ge 3 ]
grep -qE 'rows=50(\.00)? loops=1' <<< "$custom" && grep -q 'open rows 50' plan.txt

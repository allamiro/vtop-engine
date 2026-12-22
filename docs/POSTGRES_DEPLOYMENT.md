# PostgreSQL deployment and least privilege

VTOP deliberately separates PostgreSQL schema ownership from engine runtime
access. Normal startup never executes DDL. It checks that the expected columns
and the commit-rule invariant trigger exist (the trigger enforces
[VTOP_PROTOCOL_DRAFT.md §13](VTOP_PROTOCOL_DRAFT.md#13-commit-rule) at the
database layer; durable state persistence implements §14), then operates with
table DML only.

## Supported PostgreSQL versions

| Major | Minor CI runs | Upstream support ends |
|---|---|---|
| 18 | 18.7 | 2030-11-14 |
| 17 | 17.12 | 2029-11-08 |
| 16 | 16.16 | 2028-11-09 |
| 15 | 15.20 | 2027-11-11 |

Each major is a leg of the job `postgres backend (battery)` in
`.github/workflows/postgres-matrix.yml`, run against the official
`postgres:<major>` image pinned by digest there, in one place. All four run
every night (00:47 UTC) on `main`, and on a manual dispatch that names no
majors (a dispatch may name a subset). A pull request
whose change the `postgres` path filter in `.github/workflows/ci.yml` matches
(the state store, `vtop-core`, the two test files, the build files and
`ci.yml`) runs the oldest and the newest major, 15 and 18, as the checks
`postgres / postgres backend (battery) (pg 15)` and `(pg 18)`; a pull request
that changes `postgres-matrix.yml` itself, a pin for instance, runs all four.
Every leg
checks that the server reports its major, then runs:

- the state-store battery (`crates/vtop-state/tests/pg_battery.rs`): the
  behaviour shared with SQLite, the commit-rule trigger and the
  `audit_events` trigger refusing a bypass, the migration's repairs and
  refusals, the schema marker, and the narrow runtime role;
- `vtopctl migrate` run twice on an empty database, the second leaving the
  schema exactly as the first left it
  (`crates/vtop-cli/tests/postgres_migrate_restore.rs`);
- a ledger dumped with `pg_dump` and restored into a migrated schema in each
  way "Restoring the ledger from a backup" under
  [Upgrades and rollback](#upgrades-and-rollback) describes, with the client
  tools of the same major (same file);
- the engine's recovery over a PostgreSQL ledger
  (`tests/integration_state_recovery.rs`);
- the client's TLS: what it offers and what each kind of server makes of it,
  first against rustls servers on loopback
  (`crates/vtop-state/tests/pg_tls_group.rs`), then with TLS turned on in the
  leg's server, through a sniffer that reads the server's choice off the wire
  while the schema is migrated and the store opened with
  `sslmode=verify-full` (`crates/vtop-state/tests/pg_tls_live.rs`). The leg
  fails unless the server chooses the group in the table under
  [Post-quantum key exchange](#post-quantum-key-exchange), with a
  HelloRetryRequest where the table names one; on PostgreSQL 18
  it runs once with the default `ssl_groups` and once with the hybrid group
  first, and then changes `ssl_groups` while a store is open.

The minor in the table is the one each pinned image held when the pins were
last refreshed; other minors of the same major are not run. The end dates
are PostgreSQL's own [versioning policy](https://www.postgresql.org/support/versioning/),
read on 2026-11-14.

From v0.12.0, PostgreSQL 15 is the oldest supported major. PostgreSQL 14
left upstream support on 2026-11-12; v0.11.0 kept it, and v0.12.0 drops it:
its CI leg and its row were removed together on `main`, and the v0.12.0
upgrade notes say so. Until v0.12.0 is released, v0.11.x stays supported
([support policy](SUPPORT.md)) and stays supported on PostgreSQL 14, which
its release was tested on. For v0.12.0, PostgreSQL 14 and older are not
supported: no CI leg runs them. The engine does not check the server's major
when it connects, so it does not refuse a PostgreSQL 14 server; it is
untested there. Move such a ledger to a supported major before upgrading to
v0.12.0 (outside the matrix, see below).

A major is added to the CI matrix first and listed here once its leg passes.
One is dropped in the first release after its upstream end of life, named in
that release's upgrade notes, and its leg and its row go together.

Not covered by the matrix: managed services (see
[Managed-service smoke test](#managed-service-smoke-test)), the
PostgreSQL-compatible stores [PRODUCTION_HA.md](PRODUCTION_HA.md) mentions
(YugabyteDB, CockroachDB), and moving a ledger between majors
(`pg_upgrade`, or a dump from one major restored into another).

## Identities

Use two database identities:

| Identity | Used by | Required access |
|---|---|---|
| migration owner | deployment job or init step | owns the VTOP schema objects and applies DDL |
| engine runtime | every running engine | `CONNECT`, schema `USAGE`, `SELECT, INSERT, UPDATE` on `batches`, and `SELECT, INSERT` on `audit_events` with `USAGE` on its sequence (#694) |

Do not make the runtime role a table owner. Do not grant it `CREATE`, `ALTER`,
`DROP`, `DELETE`, `TRUNCATE`, `REFERENCES`, or `TRIGGER`.

## Deployment sequence

The config contains only a secret reference:

```yaml
engine:
  state_store: { env: VTOP_STATE_STORE }
```

1. In the migration job, make `VTOP_STATE_STORE` resolve to the migration
   owner's URL and run:

   ```bash
   vtopctl migrate --config /etc/vtop/config.yaml
   ```

2. Apply the runtime grants below as a database administrator. Replace the
   database, schema, and role names for the deployment.

   ```sql
   REVOKE CREATE ON SCHEMA public FROM PUBLIC;

   GRANT CONNECT ON DATABASE vtop TO vtop_runtime;
   GRANT USAGE ON SCHEMA public TO vtop_runtime;
   GRANT SELECT, INSERT, UPDATE ON TABLE public.batches TO vtop_runtime;
   GRANT SELECT, INSERT ON TABLE public.audit_events TO vtop_runtime;
   GRANT USAGE ON SEQUENCE public.audit_events_seq_seq TO vtop_runtime;

   REVOKE DELETE, TRUNCATE, REFERENCES, TRIGGER
       ON TABLE public.batches FROM vtop_runtime;
   ```

   `audit_events` (#694) holds the audit records of `replay`,
   `prune-ledger` and `migrate`, which are refused when they cannot write
   them. It is append only: a trigger refuses `UPDATE`, `DELETE` and
   `TRUNCATE` to every role but the table's owner (the migration identity),
   whatever is granted. Engines of this release refuse a schema without the
   table at startup, naming it and `vtopctl migrate`; an older release
   pointed at a migrated database ignores it. The migration creates it with
   `CREATE TABLE IF NOT EXISTS`, and the schema marker is unchanged. See
   [Auditing](operate/auditing.md).

   Ledger retention (#128) is a MAINTENANCE operation, not a runtime one:
   the runtime role keeps its DELETE denial, and the engine refuses
   `engine.ledger_retention_days` on PostgreSQL at startup. Schedule
   `vtopctl prune-ledger --older-than-days N` (cron/systemd timer) with a
   dedicated maintenance identity instead. Each pass writes a digest of its
   candidate rows before deleting them (each is re-checked at deletion, so a
   row that gained a reason to stay is digested but kept) (`--digest-dir`, or
   `engine.ledger_digest_dir`; without either it is
   `<engine.work_dir>/ledger-digests`, which is scratch - name a durable,
   backed-up directory), which `vtopctl audit-coverage` reads (#560); run both
   against the same directory.

   One run deletes at most `--limit` rows (default 500) and exits 0 even when
   more were eligible, so a schedule that runs it once silently falls behind
   whenever more rows become eligible between runs than the limit (about one
   per committed batch, plus the superseded rows): a batch every 30 seconds is
   about 2,880 a day, against 500 for a daily run. Run it in a loop until a
   pass deletes fewer rows than the `--limit` it was given; the loop is in
   [PostgreSQL deployment](deploy/postgresql.md), step 5. The grants:

   ```sql
   GRANT CONNECT ON DATABASE vtop TO vtop_maintenance;
   GRANT USAGE ON SCHEMA public TO vtop_maintenance;
   GRANT SELECT, DELETE ON TABLE public.batches TO vtop_maintenance;
   GRANT SELECT, INSERT ON TABLE public.audit_events TO vtop_maintenance;
   GRANT USAGE ON SEQUENCE public.audit_events_seq_seq TO vtop_maintenance;
   ```

   `prune-ledger` writes its attempt to `audit_events` before it deletes
   anything, and is refused without these grants.

   The prune predicate itself protects recovery: only SOURCE_COMMITTED rows
   below the age cutoff whose per-path max-end_byte successor survives are
   deleted, so cursor seeding is unchanged by any prune.

   Each run deletes at most `--limit` rows (default 500). Run it often
   enough to keep up with the rows the engine retires, or run it again until
   a run deletes fewer than its limit: a schedule slower than the inflow lets
   the table grow however long it runs. Keep autovacuum on for `batches`: a
   DELETE leaves dead tuples that autovacuum makes reusable, so the table's
   files level off rather than grow. Autovacuum gives back only the empty
   pages at the end of a table (`vacuum_truncate`, on by default); space
   freed anywhere else is reused, not returned, unless `VACUUM FULL` or
   `pg_repack` rewrites the table, under a lock, which is not for a database
   an engine is writing to. (A SQLite ledger created in
   `auto_vacuum = INCREMENTAL` mode returns up to 2,048 freed pages, 8 MiB,
   per prune; an older ledger keeps its freed pages. Nothing in the engine
   does that for PostgreSQL.)

3. In the engine workload, make the same `VTOP_STATE_STORE` reference resolve
   to the runtime role's URL. Do not mount the migration secret into the engine
   container.

`hostaddr` in the URL, or `PGHOSTADDR` in the environment, replaces the host
as the address the engine and `vtopctl` dial. A URL that names `localhost` but
carries a `hostaddr` on another machine is therefore a remote connection, and
from the release after v0.12.1 it is refused without `sslmode=verify-full`.
Check for a stray `PGHOSTADDR` if a local URL is refused after an upgrade.

For remote PostgreSQL, both URLs must use `sslmode=verify-full`; supply
`sslrootcert` when the database CA is private. Passing URLs through the secret
reference keeps credentials out of config serialization and command arguments.

## Post-quantum key exchange

The engine's PostgreSQL client (sqlx, on rustls with aws-lc-rs) offers the
hybrid post-quantum group X25519MLKEM768 first, then P-384, X25519 and P-256
([security model](SECURITY_MODEL.md#tls-for-postgresql-state-stores)). An
engine's first connection sends key shares for X25519MLKEM768 and P-384;
after that it remembers the group the server chose and sends a share for
that one alone.
Releases up to v0.12.x offered no hybrid group. The server chooses, and
PostgreSQL itself, not OpenSSL's default, sets the groups its OpenSSL may
use:

| Server | Group on a first connection, with the server's default settings | Can it negotiate X25519MLKEM768? |
|---|---|---|
| PostgreSQL 15, 16, 17 | P-256, after a HelloRetryRequest: `ssl_ecdh_curve` (default `prime256v1`) is the whole list | No. `ssl_ecdh_curve` names one elliptic curve. |
| PostgreSQL 18 | X25519, after a HelloRetryRequest: `ssl_groups` defaults to `X25519:prime256v1` | Yes, when the server's OpenSSL is 3.5 or newer and `ssl_groups` names it |

To have a PostgreSQL 18 server negotiate the hybrid group, put it first in
`ssl_groups`, keep the classical groups after it, reload, and then **restart
the engines**:

```sql
ALTER SYSTEM SET ssl_groups = 'X25519MLKEM768:X25519:prime256v1';
SELECT pg_reload_conf();
```

Check the server log after the reload: an OpenSSL older than 3.5 does not
know the group, and PostgreSQL then reports "could not set group names
specified in ssl_groups".

The reload alone does not move an engine that is already running. Its open
connections keep their keys, and its new ones still send only the X25519
share the server chose before. Groups joined by `:` form one tuple, and within
a tuple OpenSSL takes a group it already has a share for, so those
connections complete on X25519 until the engine restarts.

With `/` after the hybrid group (`X25519MLKEM768/X25519:prime256v1`) the
group is a tuple of its own, and the server asks a running engine's new
connections for it with a HelloRetryRequest. Connections already open still
keep their keys until they are replaced, so restart the engines in this case
too if every connection must be on the hybrid group. CI tests both forms
against PostgreSQL 18 with OpenSSL 3.5.

Do not set the hybrid group alone: a client
without it, a VTOP engine or `vtopctl` up to v0.12.x among them, then fails
the handshake.

The engine does not record which group a connection negotiated, because sqlx
exposes no TLS state, and it does not refuse a classical handshake. To check a
server from outside, connect with an OpenSSL 3.5 or newer client
(`openssl s_client -starttls postgres -connect <host>:5432 -groups X25519MLKEM768`)
and read the group it reports. That shows what the server can negotiate with a
new client, not what a running engine's connections use. Managed services (Amazon RDS, Cloud SQL and
others) are not verified: whether they expose `ssl_groups`, and which
OpenSSL they run, is theirs to say.

## Failure behavior

If the table, required columns (`verification_class` since #664,
`sealed_at` since #626), or
invariant trigger are absent, the
trigger is disabled or its function lacks a current schema version marker,
or the `state_enum` CHECK does not admit every state the engine writes
(`superseded` since #567), engine startup fails with instructions to run
`vtopctl migrate`. It does not try to repair the
schema. If the runtime role lacks `USAGE` or `SELECT`, startup reports the
missing runtime access. Migration failures remain fatal to the deployment step.

The migration SQL is packaged at
`crates/vtop-state/migrations/postgres/0001_state_store.sql`. It is idempotent
and may also be reviewed or applied by an external migration system. Keep one
migration job per database; engine replicas should start only after it succeeds.

## Upgrades and rollback

- Run the new binary's migration step before rolling out its engine replicas.
- **The client's TLS stack changes in v0.13.0.** From v0.13.0 the engine's
  PostgreSQL client is rustls on aws-lc-rs and offers
  X25519MLKEM768 first ([Post-quantum key exchange](#post-quantum-key-exchange));
  before, it was rustls on ring and offered P-384, X25519 and P-256. Trust is
  unchanged (`sslmode=verify-full`, `sslrootcert`, and the same bundled public
  roots), and every server that completed a handshake with the old client
  still has a group in common with the new one, so nothing needs changing to
  upgrade or roll back. A server whose `ssl_groups` names only the hybrid
  group refuses the older engines.
- Keep schema ownership with the migration identity so later releases can
  upgrade without widening runtime privileges.
- A runtime rollback may use the upgraded backward-compatible schema. Do not
  drop columns or the invariant trigger while any VTOP process can access the
  database.
- **`superseded` (#567) needs the migration.** The release that adds the
  terminal `SUPERSEDED` state widens the `state_enum` CHECK. `vtopctl
  migrate` replaces the constraint in place, only if it lacks the state. The
  replacement validates every row while it holds the table's lock, and a
  later re-run does nothing. Engines of that release refuse to start on a
  schema without it.
  Older engines keep running on the widened schema; they never write the
  state. An older engine that READS a superseded row fails closed: its startup
  recovery claim, and `vtopctl status`, stop with `unknown batch state:
  superseded` rather than misreading it. So once an upgraded engine has
  written a superseded row - which its recovery does to the first stale
  handed-back row it finds - an older engine sharing the ledger cannot
  restart. Upgrade every
  engine on a ledger together, or drain the older ones first. Rolling back
  past this release means restoring a ledger backup taken before the upgrade.
- **`verification_class` (#664) needs the migration.** The release that
  records which class of verification a row passed adds a nullable
  `verification_class` column (`ADD COLUMN IF NOT EXISTS`, no default, no
  rewrite of existing rows). Engines of that release name the column at
  startup and refuse a schema without it, asking for `vtopctl migrate`; run
  it before rolling them out, as above. **Restart every older engine right
  after the migration** (or drain them before it). Engines before #664 read
  whole rows with `SELECT *` and `RETURNING *` through statements each
  connection caches, and once the column exists PostgreSQL refuses a cached
  one with `cached plan must not change result type` until the connection is
  replaced. A running engine reads whole rows in its startup recovery and
  when a later pass settles a VERIFIED row whose source commit failed
  (#659): that settle read fails and is retried, and the row waits for the
  next restart's recovery. Its batch writes (insert, transitions) name their
  columns and are unaffected; a v0.8.0 engine running through this
  migration archived and committed its next batch normally. The commit rule
  is not affected either way. Restarted, an older
  engine runs on the migrated schema, before and after an upgraded engine
  has written a class: it never names the column, a row it verifies keeps
  NULL, and NULL is read as unknown and counted as before. The class decides
  only which counter a recovered commit is counted in, never whether a row
  commits, so an older engine ignoring it misreads nothing. Engines of this
  release name every column they read, so a column a later migration adds
  does not affect them while they run. The schema marker is not bumped (see
  below). A rollback may keep the column; do not drop it while any engine of
  that release can reach the database.
- **`sealed_at` (#626) needs the migration.** v0.10.0 records, with each
  row's first write, the instant the batch's contents were fixed, in a
  nullable `sealed_at` column (`ADD COLUMN IF NOT EXISTS`, no default, no
  rewrite of existing rows); a replay reads it back to file its object under
  the same hour, so it names the same key. Engines of that release name the
  column at startup and refuse a schema without it, asking for `vtopctl
  migrate`; run it before rolling them out. Engines of the release before
  (v0.9.0) keep running on the migrated schema with no restart: they name
  their columns, so a connection open during the migration is unaffected,
  and they never write this one, so a row they insert keeps NULL and its
  replay is filed under the hour it runs in, as in v0.9.0
  (`scripts/ledger-compat.sh` runs this). The marker is not bumped (see
  below). A rollback to v0.9.0 may keep the column; do not drop it while any
  engine of v0.10.0 or later can reach the database.
- Changes to the JSON inside ledger rows need no migration step. The content
  fingerprint added to file and spool markers (#578) is such a change: no
  DDL, older rows keep being read and judged as before. See the ledger format
  note in [`ARCHITECTURE.md`](ARCHITECTURE.md) §7.2.
- The invariant trigger also refuses an `INSERT` in any state but `batching`
  (#625). Re-running `vtopctl migrate` replaces the trigger function in
  place. Every release inserts only `batching`, so an older engine on the
  upgraded schema is unaffected.
- Schema version marker. The first non-empty line of the trigger function's
  body (`prosrc`) is the SQL comment `-- vtop-state-schema 3`, written on the
  line right after `$fn$`. Engine startup reads only that line: it requires
  the trigger to be enabled and its function body to open with a marker of
  at least the version the engine was built for (2 since #625, 3 since #567,
  whose migration also widens the state CHECK), not just a trigger with that
  name. Startup also checks the `state_enum` CHECK itself, so a current
  marker over an old CHECK is refused as well. A missing or unparseable marker, or one on any
  later line, counts as an old schema.
  An engine from this release therefore refuses to start, with instructions
  to run `vtopctl migrate`, until the migration has run, so run it before
  rolling out the engines, as above. The marker is part of the body, so
  whatever installs a body also sets its marker. If an older release's
  `vtopctl migrate` is run against an upgraded database, its
  `CREATE OR REPLACE` installs the older, unmarked body, and this release's
  engines refuse to start until this release's migration runs again.
  **Any future change to the trigger or its function, or to the schema the
  migration leaves that an engine could misread or an older release's
  migration would undo, must bump this marker** in the migration together
  with `MIN_SCHEMA_VERSION` and `SCHEMA_VERSION` in `pg_store.rs`. A new
  nullable column that startup names and older engines never name does not:
  startup already refuses a schema without it, and an older release's
  migration never drops it. The `verification_class` column (#664) and the
  `sealed_at` column (#626) are such changes, and leave the marker at 3.
- **A newer schema is refused (since #664).** Engines and `vtopctl migrate`
  from #664 on read markers from `MIN_SCHEMA_VERSION` to `SCHEMA_VERSION`
  (both 3 today). A higher marker means a newer release migrated the
  database for a change this one could misread, so startup refuses it, and
  so does this release's `vtopctl migrate`, which would otherwise install its
  older trigger body over the newer one. The migration SQL carries the same
  guard itself, in its own transaction under an advisory lock that every
  migration from #664 on takes, so it holds for SQL applied by an external
  migration system and for two migrations run at once. Startup checks the
  marker before the columns, so a newer schema that dropped or renamed a
  column is refused as newer, not sent to `vtopctl migrate`. The refusal names the marker it
  found and the versions this release reads: `schema marker 4 (-- vtop-state-schema 4 ...)
  is newer than this release supports (minimum 3, newest 3): a newer release
  has migrated this database. Nothing was started or changed. ...`. Releases
  before #664 accept every marker at or above their minimum and cannot be
  made to refuse; they are covered by the rule that the marker is bumped
  only for changes they would misread. When a later release bumps the
  marker, engines of this release keep running until restarted, and refuse
  to start after: upgrade them before restarting them.
- Restoring the ledger from a backup. Stop every engine first, and **always
  finish with `vtopctl migrate`**. A schema restored from an older archive
  (`pg_restore`, or `--schema-only`) carries that release's trigger
  function, and the migration's `CREATE OR REPLACE` installs the current one
  and re-creates the trigger enabled. A data-only restore into a migrated
  schema (`pg_restore --data-only`) is refused by the trigger, as it already
  was for `source_committed` rows.

  **Into a database `vtopctl migrate` has just created, clear its audit
  records first.** Since #694 the migration writes two records (its
  attempt and its outcome) to `audit_events`, which take `seq` 1 and 2.
  The audit rows in a backup start at 1 too, so their restore fails on
  the table's primary key (`duplicate key value violates unique constraint
  "audit_events_pkey"`); `pg_restore` goes on to restore `batches` and
  exits non-zero, leaving a ledger without its audit trail. Before the
  data-only restore, have the owner (the migration identity) run
  `TRUNCATE audit_events`. Only the owner may: the table's trigger refuses
  it to every other role. The two records stay in the log stream (target
  `vtop::audit`) and in the audit file when one is configured (see
  [Auditing](operate/auditing.md)), and the `vtopctl migrate` run after
  the restore writes its own records after the restored ones;
  `vtopctl audit verify` passes on the result.

  Restore the data in one of two ways:
  - `pg_restore --data-only --disable-triggers`. This issues
    `ALTER TABLE batches DISABLE TRIGGER ALL`, which only the table's owner
    (the migration identity) or a superuser may run; the runtime role is
    refused with `must be owner of table batches`. The pg_restore
    documentation says to run it as a superuser, and a superuser is required
    once the table has foreign-key triggers, which `batches` does not.
  - Without superuser: once the schema exists (`vtopctl migrate`, or
    `pg_restore --schema-only` followed by `vtopctl migrate`), have the
    owner run `ALTER TABLE batches DISABLE TRIGGER trg_commit_after_verify`,
    then restore with `--data-only`.

  Then run `vtopctl migrate` before any engine starts. Startup refuses a
  disabled trigger, and a function restored from an older archive, which
  has no current marker.
- Test grants after role changes: runtime must be able to read/write ledger
  rows but must fail `CREATE TABLE`, `ALTER TABLE`, `DELETE`, and `TRUNCATE`.

## Managed-service smoke test

The CI job `postgres managed smoke (opt-in)` runs the battery, `vtopctl
migrate` twice, the restore test and the recovery test against a managed
PostgreSQL service (Amazon RDS, Google Cloud SQL and the like). It needs a
cloud account and repository secrets, which only a maintainer can set up;
until they exist, the job reports that it skipped, and no managed service
has been tested by the project. A pull request from a fork never sees the
secrets, so the job skips there too.

To turn it on:

1. Create a **throwaway** instance of a supported major. The tests drop and
   create databases named `vtop_test_*`, truncate the ledger tables of the
   database the URL names, and create the roles `vtop_runtime_test` and
   `vtop_restore_owner`. Never point it at a database that holds a ledger.
2. Allow connections to it from GitHub-hosted runners.
3. Add these repository secrets:

   | Secret | Value |
   |---|---|
   | `VTOP_MANAGED_POSTGRES_URL` | The instance's admin user (the RDS master user, Cloud SQL's `postgres` user), which may create databases and roles: `postgres://<admin>:<password>@<host>:5432/<database>?sslmode=verify-full&sslrootcert=/tmp/vtop-managed-postgres-ca.pem` |
   | `VTOP_MANAGED_POSTGRES_RUNTIME_URL` | `postgres://vtop_runtime_test:vtop-runtime-test@<host>:5432/<database>?sslmode=verify-full&sslrootcert=/tmp/vtop-managed-postgres-ca.pem`. The battery creates the role with this password. |
   | `VTOP_MANAGED_POSTGRES_CA` | The service's CA bundle (PEM). RDS and Cloud SQL sign with a private CA, which `sslmode=verify-full` needs; the job writes it to the path the URLs name. |

4. Add the repository variable `VTOP_MANAGED_POSTGRES_CLIENT_IMAGE`: the image
   whose major is the instance's, as pinned in
   `.github/workflows/postgres-matrix.yml` (`postgres:<major>@sha256:...`). `pg_dump` and `pg_restore` run from it;
   the test refuses client tools of another major.

With the URL secret set and either of the others missing, the job fails and
names what is missing, rather than running part of the smoke.

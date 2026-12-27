# Single engine with PostgreSQL

One engine whose ledger lives in PostgreSQL, so it outlives the engine's host.
This is Tier 1 in
[Production HA §9](../PRODUCTION_HA.md#9-deployment-topologies). Everything on
[Single engine with SQLite](single-node.md) applies; this page covers what
changes. The full rollout, grants and schema rules are in
[PostgreSQL in depth](../POSTGRES_DEPLOYMENT.md).

## Prerequisites

| Item | Notes |
|---|---|
| A supported PostgreSQL major | 15 to 18. PostgreSQL 14 left upstream support on 2026-11-12 and is not supported from v0.12.0. The list, and what CI runs on each, is in [Supported PostgreSQL versions](../POSTGRES_DEPLOYMENT.md#supported-postgresql-versions). |
| `vtopctl` with PostgreSQL support | The [container image](../install/container.md) includes it from v0.11.0. The release binaries do not: build with `cargo build --release --locked -p vtop-cli --features postgres` ([Build from source](../install/from-source.md)). |
| PostgreSQL over TLS | Every connection that is not loopback or a Unix socket must use `sslmode=verify-full`, with `sslrootcert` for a private CA. |
| Three database identities | A **migration** identity that owns the schema, a **runtime** identity for the engine (`SELECT, INSERT, UPDATE` on `batches`), and a **maintenance** identity for pruning (`SELECT, DELETE`). |
| A durable digest directory | Where `vtopctl prune-ledger` writes the rows it deletes. Without one it is `<work_dir>/ledger-digests`, which is scratch. |

## Steps

1. **Reference the URL, never inline it.** In `config.yaml`:

    ```yaml
    engine:
      state_store: { env: VTOP_STATE_STORE }
      ledger_digest_dir: /var/lib/vtop/ledger-digests
    ```

    An inline `postgres://` URL is refused.
    `{ file: /run/secrets/vtop-state-store }` works too.

    A password with an `@`, a `/`, a space or a quote has to be percent-encoded
    in the URL (`@` is `%40`); otherwise a part of it can stay in a message.

2. **Migrate, as the migration identity.** With `VTOP_STATE_STORE` holding the
   migration owner's URL:

    ```bash
    vtopctl migrate --config /etc/vtop/config.yaml
    ```

    The engine never changes the schema itself.

3. **Grant the runtime and maintenance roles**, as a database administrator.
   The exact `GRANT` and `REVOKE` statements are in
   [PostgreSQL in depth](../POSTGRES_DEPLOYMENT.md#deployment-sequence).

4. **Start the engine as the runtime identity.** Point `VTOP_STATE_STORE` at
   the runtime role's URL. Never mount the migration secret into the engine.

5. **Schedule pruning as the maintenance identity.**
   `engine.ledger_retention_days` is refused on PostgreSQL; run this from cron
   or a systemd timer instead:

    ```bash
    vtopctl prune-ledger --config /etc/vtop/config.yaml --older-than-days 30
    ```

    It deletes at most `--limit` rows (default 500) per run, and exits 0
    when more were eligible: nothing says rows were left behind. **A schedule
    that runs it once falls behind, silently, whenever more rows become
    eligible between two runs than the limit.** About one row becomes
    eligible for every batch the engine commits, plus every row it marks
    superseded, so an engine that commits a batch every 30 seconds makes
    about 2,880 a day: a daily run deleting 500 leaves about 2,400 more behind
    each day, and the ledger grows without bound. (The first 72 hour soak ran
    it hourly at 500 against about 680 eligible rows an hour, and its ledger
    grew for three days; see [Soak validation](../SOAK_VALIDATION.md).) A run
    that printed `pruned 500 committed ledger row(s)`, its whole limit, has
    most likely left rows. Run it again until a pass deletes fewer than the limit:

    ```bash
    limit=500
    while :; do
      out="$(vtopctl prune-ledger --config /etc/vtop/config.yaml \
        --older-than-days 30 --limit "$limit")" || exit   # a failed pass fails the job
      printf '%s\n' "$out"
      n="$(printf '%s\n' "$out" | sed -n 's/^pruned \([0-9]*\) committed.*/\1/p')"
      [ -n "$n" ] || exit 1                                 # no count: do not call it drained
      [ "$n" -ge "$limit" ] || break
    done
    ```

    Every pass writes its two audit records; a pass with candidate rows also
    writes its own digest (the last, empty pass writes none). Candidates are
    re-checked when they are deleted, so a pass can delete fewer than it
    listed. A candidate that fails the re-check is kept on purpose, not left
    behind: one that has since become the row recovery reads its cursor from,
    for example the newest committed row for its path, or, for Kafka, the
    committed row with the highest end offset for its topic, partition and
    group (not necessarily the newest one). It is
    in that pass's digest, and it stays in the ledger until a newer row
    commits after it and a later run finds it eligible again. A pass that
    deleted fewer than the limit for this reason also ends the loop, so rows
    beyond its list wait for the next scheduled run. Small passes keep each
    digest, and each hold of the table, small.

    A pass asks the ledger twice, for the list and for the delete. Each has ten
    times `engine.state_store_timeout_seconds` (300 seconds by default). One that
    takes longer fails with `state store prune_candidates did not complete
    within` or `state store prune_listed did not complete within`, and the
    command ends with an error. The pass then deletes nothing: from v0.13.0 the
    delete is undone also where the server goes on with it. The next run starts
    from the same rows. If only the delete failed, the digest of the pass is
    there already and names rows that are still in the ledger; that does no harm.
    In releases before v0.13.0 a pass on a path or a Kafka topic with very many
    rows can run into this every time
    ([Limitations](../reference/limitations.md)).

    Keep autovacuum on for `batches`: it makes deleted rows' space reusable,
    so the table's files level off rather than grow. It gives back only the
    empty pages at the end of the table (`vacuum_truncate`, on by default);
    to return the rest, the table must be rewritten (`VACUUM FULL` or
    `pg_repack`, under a lock).

## Verify it works

- The engine logs at every start that it is single-instance on this database.
  That is expected.
- `vtopctl status` and `vtopctl audit-coverage --check-storage` as on
  [Single engine with SQLite](single-node.md#verify-it-works).
- Startup refuses a schema that is missing, old, or has its trigger disabled,
  and tells you to run `vtopctl migrate`.
- The runtime role must fail `CREATE TABLE`, `ALTER TABLE`, `DELETE` and
  `TRUNCATE`; test it after any role change.

## What to monitor

As for SQLite, plus the database itself. `engine.state_store_timeout_seconds`
(default 30) bounds each ledger request, so a database that stops answering
fails requests instead of hanging the engine.

## Upgrade notes

Run the new release's `vtopctl migrate` before the new engine starts. A
release whose schema adds a state (such as `superseded` in v0.8.0) refuses to
start on the old schema, and once it has written such a row, an older engine
cannot restart on that ledger. Back up the database first; see
[Upgrades](../operate/upgrades.md) and
[Backup and recovery](../operate/backup-and-recovery.md).

# Backup and recovery

The engine recovers from its own crashes by itself. What it cannot recover
without help is a lost ledger or lost objects, so those are what you back up.
This page gives the commands for backing up and restoring the ledger on SQLite
and on PostgreSQL, the recovery targets, and the drill that CI runs against
each procedure and what it measured. When there is no backup, or the bucket or
a whole region is lost, see [Disaster recovery](disaster-recovery.md). To turn the
archive back into files, see [Get the data back from the bucket](restore.md). The
metadata nodes of the cluster plane are a different case: putting back an older
copy of them can lose acknowledged records, so read
[The metadata tier](#the-metadata-tier) first.

## What the engine recovers by itself

On every start, recovery reads the ledger and finishes or undoes what was in
flight. A batch that was not verified is read again from the source; a
verified batch whose commit did not happen has its commit retried. Nothing
needs doing by hand, and the source still holds every range that was not
committed. The full table is on
[How it works](../concepts/how-it-works.md#what-happens-when-something-fails).

To run recovery as a one-shot command, with the engine stopped:

```bash
vtopctl replay --config /etc/vtop/config.yaml
```

It covers every batch that is not finished. `--batch-id <batch_id>` does not limit
it to one: it prints that batch's state first. The command reads no source. A range
it sets to be read again is archived by the next `vtopctl run` or `process-once`.

## What to back up

| What | Why | How |
|---|---|---|
| **The ledger** | Each batch's state, and the cursor recovery resumes from. The coverage audit and the scrub read it. | SQLite: the online backup, while the engine runs ([below](#sqlite)). PostgreSQL: `pg_dump`, or a base backup with WAL archiving ([below](#postgresql)). |
| **Prune digests** | The rows pruning deleted, which the audit and scrub still account for. | `engine.ledger_digest_dir`, or `<database file>.ledger-digests/` beside a SQLite file. **On PostgreSQL, set `engine.ledger_digest_dir` to a durable directory** (the commands below use `/var/lib/vtop/ledger-digests`): unset, the digests go to `<engine.work_dir>/ledger-digests`, which is scratch and is not what this page backs up. Copy it **after** the ledger backup, so no digest a backed-up row needs is missing. |
| **The bucket** | The archive itself: objects and manifests. | Bucket versioning, replication or the store's backup. With `upload.require_object_versioning`, manifests are pinned by version, so an overwritten manifest cannot roll a batch back. |
| **The metadata of the cluster plane**, if you run it | The last resort when a majority of the metadata voters has lost its disks. **There is no tested way to restore it.** | `vtopctl meta backup`, from v0.14.0 ([below](#take-a-backup-of-the-metadata)). |
| **Config and secrets** | To rebuild the engine. | Your configuration management. Never commit the secrets. |

`engine.work_dir` is scratch and needs no backup.

**Where and as whom.** Run the commands on this page on the engine's host (or
a host that can reach its database), as the user the engine runs as
(`vtop` in [the example unit](https://github.com/allamiro/vtop-engine/blob/main/examples/systemd/vtop-engine.service)),
with `/etc/vtop/config.yaml` the engine's config. To stop and start the engine,
use whatever runs it: `systemctl stop vtop-engine` / `systemctl start
vtop-engine` for that unit, or scale the Deployment to 0 and back to 1. The
PostgreSQL commands need `VTOP_STATE_STORE` exported in your shell (the same
value the engine's `engine.state_store: { env: VTOP_STATE_STORE }` resolves
to), a `vtopctl` built with the `postgres` feature (the release binaries are not,
and container images before v0.11.0 are not; see
[Install](../install/index.md)), and, when a manifest MAC
key is configured, that key in the environment for every `vtopctl` command
below (`migrate`, `scrub` and `audit verify` need it).

A copy of a SQLite file taken while the engine runs can miss recent writes:
the ledger runs in WAL mode, and the newest rows may be in the `-wal` file.
Use the online backup below, or stop the engine first.

## Recovery targets

What a restore costs, in two numbers. Both are measured by the drill.

- **RPO, the ledger history the restore loses.** The gap between the newest
  write the lost ledger held and the newest the restored one holds, read from
  the rows' own `updated_at`. It is set by how often you back up (SQLite,
  `pg_dump`) or by `archive_timeout` and how fast WAL reaches the archive
  (PostgreSQL with WAL archiving).
- **RTO, the time to be archiving again.** From the first step of the restore
  until the engine commits a batch again. It includes the restore, `vtopctl
  migrate` on PostgreSQL, the engine's start and its recovery. It does not
  include noticing the failure, or fetching a backup from somewhere else.

**The archive loses nothing to either.** The ledger rows in the lost window
describe batches whose objects are already in the bucket, and whose source
ranges the restored ledger does not show as committed. The engine reads those
ranges from the source again. A range read again is a duplicate, or reuses the
object it finds at the same key after a strong verification; it is never a
hole. A source that has already deleted what it handed over is the exception,
under [what the drill does not cover](#what-the-drill-does-not-cover).

The drill fails when a measured number is past one of these bounds. The
bounds are the script's, and the script refuses to run when this table lists
different ones.

| Bound | Seconds | What it bounds |
|---|---|---|
| `VTOP_DRILL_BACKUP_INTERVAL_S` | 8 | SQLite and `pg_dump`: how long the engine runs after the backup before the ledger is destroyed (the interval between backups, in the drill). |
| `VTOP_DRILL_ARCHIVE_TIMEOUT_S` | 5 | PostgreSQL with WAL archiving: `archive_timeout` on the primary. |
| `VTOP_DRILL_SQLITE_RPO_S` | 13 | SQLite RPO: the backup interval, plus 5 for the age of the newest row the backup holds and the time the engine takes to stop. |
| `VTOP_DRILL_DUMP_RPO_S` | 13 | `pg_dump` RPO: the same. |
| `VTOP_DRILL_PITR_RPO_S` | 10 | WAL archiving RPO: `archive_timeout`, plus 5 for the archive command's own time. |
| `VTOP_DRILL_SQLITE_RTO_S` | 60 | SQLite RTO. |
| `VTOP_DRILL_DUMP_RTO_S` | 90 | `pg_dump` RTO. |
| `VTOP_DRILL_PITR_RTO_S` | 120 | WAL archiving RTO: new server from the base backup, replay of the archive, `vtopctl migrate`, first commit. |

A bound that holds in the drill is a bound on the procedure, not on your
deployment: your backup interval and `archive_timeout` set your RPO, and your
ledger's size and your storage set your RTO. See
[Choosing your own targets](#choosing-your-own-targets).

### What the drill measured

Each row is one run of the drill, with the conditions below it. They show
that the procedures work and what their parts cost on a small ledger; they are
not a promise about yours.

| Mode | RPO | RTO | Backup took | Ledger rows lost, archived again | Where |
|---|---|---|---|---|---|
| SQLite, `.backup` | 6.2 s | 0.44 s | 9 ms | 3 | CI |
| PostgreSQL 14, `pg_dump` | 8.2 s | 0.95 s | 0.14 s | 4 | CI |
| PostgreSQL 15, `pg_dump` | 8.2 s | 1.06 s | 0.14 s | 4 | CI |
| PostgreSQL 16, `pg_dump` | 8.2 s | 1.03 s | 0.14 s | 4 | CI |
| PostgreSQL 17, `pg_dump` | 8.2 s | 1.07 s | 0.14 s | 4 | CI |
| PostgreSQL 18, `pg_dump` | 8.2 s | 0.74 s | 0.09 s | 4 | CI |
| PostgreSQL 14, base backup and WAL archive | 2.3 s | 1.2 s | 0.17 s | 1 | laptop |
| PostgreSQL 18, base backup and WAL archive | 4.1 s | 1.1 s | 0.20 s | 2 | laptop |

Conditions, for every row: a `vtopctl` debug build; a file source grown by
about 20 records a second of 85 bytes, in batches of up to 40 records or 2
seconds; the bucket a local directory; a ledger of a few dozen rows; a backup
interval of 8 seconds and `archive_timeout` of 5 seconds. Every run archived
every source record (430 to 980 of them) and passed the checks under
[The drill](#the-drill).

- **CI** is a GitHub-hosted `ubuntu-latest` runner, the images then pinned in
  `postgres-matrix.yml`, in the run of this page's pull request for the
  SQLite and dump modes.
- **laptop** is Docker Desktop on an arm64 laptop with two CPUs, PostgreSQL
  from `postgres:18-alpine` and the `postgres:14` image then pinned in
  `postgres-matrix.yml` (14.25). The WAL
  archiving rows are from here because they were measured with the disaster
  placed late in an archive interval (below); CI measures them the same way
  from the nightly on, and keeps the figures as an artifact.
- **PostgreSQL 14** is not supported from v0.12.0 and the drill no longer runs
  on it ([Supported PostgreSQL versions](../POSTGRES_DEPLOYMENT.md#supported-postgresql-versions)).
  Its rows are kept as they were measured.

Reading them:

- The RPO of a backup taken at intervals is up to the interval, and less when
  the engine was between writes at the moment of the loss. The 6 to 8 seconds
  above are an 8-second interval.
- The RPO of WAL archiving falls anywhere from 0 to `archive_timeout`,
  depending on where in that interval the server is lost: a lost host loses the
  WAL it had not yet archived. The drill ends the server 3 seconds after a
  segment was archived, so that it measures a loss and not the best case; the
  2 to 4 seconds above are that stretch.
- The RTO is small because the ledger is small and the engine reads the
  backlog (the records written since the backup) in one pass. The restore step
  of the PostgreSQL modes was about a second.

CI measures the same numbers on every run and keeps them in the workflow run's
summary and as an artifact: `restore drill (sqlite)` in the CI workflow, and
`restore drill (pg N)` in the `postgres matrix` workflow, nightly.

## SQLite

**Back up** while the engine runs. `.backup` uses SQLite's online backup API,
which copies a consistent snapshot even while the engine writes:

```bash
umask 077
sqlite3 /var/lib/vtop/state.db ".timeout 10000" ".backup '/backup/state.db'"
mkdir -p /backup/digests
# after the database; the directory exists once `vtopctl prune-ledger` has run
[ -d /var/lib/vtop/state.db.ledger-digests ] \
  && cp -a /var/lib/vtop/state.db.ledger-digests/. /backup/digests/
sqlite3 /backup/state.db 'PRAGMA integrity_check'               # prints: ok
```

Run it as the engine's user, so the copy belongs to it.

The `umask 077` matters on the way back: the engine refuses a ledger other
local users can reach ([Secret files](secrets.md)), and `.backup` creates the
copy with your umask's mode.

**Restore.** Stop every engine first (a crashed one is already stopped;
`systemctl status vtop-engine` says which), and every `vtopctl` command that
reads this ledger, a scheduled `scrub` or `audit-coverage` and its timer or
CronJob included. Do the same before you move a ledger. With no file at the
path, `scrub`, `audit-coverage`, `audit verify` and `prune-ledger` exit 1 and
create none, and in a program that already runs each new connection fails and
creates none. An engine, `vtopctl status` and the other commands that start then
still create an empty ledger there. An engine that starts on the empty one knows
nothing of what is archived and archives the files again.

```bash
rm -f /var/lib/vtop/state.db /var/lib/vtop/state.db-wal /var/lib/vtop/state.db-shm
cp /backup/state.db /var/lib/vtop/state.db
chmod 0600 /var/lib/vtop/state.db
rm -rf /var/lib/vtop/state.db.ledger-digests
mkdir -p /var/lib/vtop/state.db.ledger-digests
cp -a /backup/digests/. /var/lib/vtop/state.db.ledger-digests/
chown -R vtop:vtop /var/lib/vtop/state.db /var/lib/vtop/state.db.ledger-digests  # if you ran this as root
systemctl start vtop-engine        # or: vtopctl run --config /etc/vtop/config.yaml
```

Remove the old `-wal` and `-shm` files: a WAL left from the lost ledger does
not belong to the restored file. Recovery reconciles what was in flight, and
the engine reads again whatever the source holds past the restored ledger's
newest commit. Then [check the result](#check-the-result).

### The file's size after a prune

A SQLite file does not shrink when rows are deleted: the pages go on the
file's free list and later writes reuse them. A ledger this release creates
is in `auto_vacuum = INCREMENTAL` mode, and every prune
(`vtopctl prune-ledger`, or `engine.ledger_retention_days`) then moves up to
2,048 pages (8 MiB) from the end of the file into free slots and cuts the
file by as many, so a pruned backlog is given back over a few prunes. A
prune that finds nothing left to delete still returns pages earlier prunes
left on the free list. Each connection also caps the `-wal` file at 8 MiB
once a checkpoint has copied it back (`journal_size_limit`). How many rows a
prune deletes is bounded: `vtopctl prune-ledger` deletes at most `--limit`
rows a run (default 500), and the engine at most `engine.ledger_prune_batch`
rows a pass (default 500), at most one pass a minute. If rows arrive faster
than that, the ledger grows whatever the mode: run `vtopctl prune-ledger`
often enough, or again until a run deletes fewer than its limit, or raise
`engine.ledger_prune_batch`.

A ledger created by an earlier release keeps the mode it was created with
(`NONE`, check with `sqlite3 /var/lib/vtop/state.db 'PRAGMA auto_vacuum'`,
which prints `0`): it plateaus at its largest size and stays there, which is
harmless. To convert it once and get the space back, with every engine
stopped and after a [backup](#sqlite):

```bash
sqlite3 /var/lib/vtop/state.db ".timeout 10000" \
  "PRAGMA auto_vacuum = INCREMENTAL" "VACUUM" "PRAGMA auto_vacuum"   # prints: 2
sqlite3 /var/lib/vtop/state.db 'PRAGMA integrity_check'               # prints: ok
```

`VACUUM` rewrites the whole file, needs free disk space of about its size,
and holds an exclusive lock while it runs. It keeps every row and the schema
version; the file's mode and owner are kept too. A release that does not
run `incremental_vacuum` (every one before this) reads and writes a
converted or a newly created ledger as before, and its prunes leave the
freed pages on the free list.

## PostgreSQL

Two procedures, which the drill runs separately. A dump is simple and loses
what was written since the last one. WAL archiving with a base backup loses
at most about `archive_timeout`, and can also recover to a moment you choose,
which is the way back from a mistake rather than from a lost host.

### Dump and restore

```bash
# Back up while the engine runs. pg_dump reads one snapshot.
pg_dump --format=custom --file=/backup/ledger.dump "$VTOP_STATE_STORE"
mkdir -p /backup/digests
cp -a /var/lib/vtop/ledger-digests/. /backup/digests/           # after the dump

# Restore, with every engine stopped, into an empty database.
psql "$ADMIN_URL" -c "CREATE DATABASE vtop OWNER $LEDGER_OWNER"
pg_restore --exit-on-error --dbname="$VTOP_STATE_STORE" /backup/ledger.dump
mkdir -p /var/lib/vtop/ledger-digests
cp -a /backup/digests/. /var/lib/vtop/ledger-digests/
vtopctl migrate --config /etc/vtop/config.yaml                  # always, before any engine starts
vtopctl status --config /etc/vtop/config.yaml                   # the backup's batches, not 0
vtopctl run --config /etc/vtop/config.yaml
```

`ADMIN_URL` is a PostgreSQL URL for the server's maintenance database
(`postgres://<admin role>:<password>@<host>:<port>/postgres`), as a role that
may create databases, and `VTOP_STATE_STORE` names the database being created
(`vtop` here) on the same server. `LEDGER_OWNER` is the role in
`VTOP_STATE_STORE`: since PostgreSQL 15 only a database's owner may create
tables in its `public` schema, so in a database left to the admin role
`pg_restore` stops with `permission denied for schema public`. An admin role
that is not a superuser must be a member of `LEDGER_OWNER` to give it the
database. With two identities, see **Roles** below.

`pg_dump` and `pg_restore` must be of the server's major version or a newer
one: an older `pg_dump` refuses the server, and an older `pg_restore` cannot
read the dump. If `status` prints `total batches: 0`, `VTOP_STATE_STORE` names
another, empty database, which `vtopctl migrate` sets up without complaint.

**Roles.** A dump holds the database, not the cluster's roles. If your
deployment runs the two identities of
[PostgreSQL in depth](../POSTGRES_DEPLOYMENT.md#identities) (a migration
owner that owns the schema and a runtime role the engine connects as), the
server you restore into, if it is not the one you dumped from, needs both
roles **before** `pg_restore` (create them from your deployment's own script,
or keep `pg_dumpall --roles-only` beside the dump): the dump names the owner
and the grants, and `--exit-on-error` stops at the first role that does not
exist. The migration owner does the restore: `LEDGER_OWNER` is that role, and
`VTOP_STATE_STORE` is its URL, not the runtime role's, for both `pg_restore`
and `vtopctl migrate`. After them, check the runtime role's grants against
[the deployment sequence](../POSTGRES_DEPLOYMENT.md#deployment-sequence), and
set `VTOP_STATE_STORE` to the runtime role's URL before the engine starts.

A dump that carries the schema as well as the rows restores into an empty
database without disabling the commit rule's trigger: `pg_restore` loads the
rows before it creates the triggers. `vtopctl migrate` after it re-creates the
trigger and its function from this release's, which a schema restored from an
older dump needs, and the engine refuses to start without. A data-only restore
into a schema `vtopctl migrate` has already created is a different procedure,
with steps for the trigger and the audit records, in
[PostgreSQL in depth](../POSTGRES_DEPLOYMENT.md#upgrades-and-rollback).

### Base backup and WAL archiving

Archive WAL to storage that survives the loss of the server and its disk, and
take a base backup of the data directory. On the primary:

```ini
# postgresql.conf
archive_mode = on
archive_command = 'test ! -f /walarch/%f && cp %p /walarch/%f'   # any command that durably copies the file
archive_timeout = 60        # force a segment switch this often while the ledger is written
```

`archive_mode` takes a server restart; the other two reload. Then take the
base backup, from a role that has the `REPLICATION` attribute and a
`pg_hba.conf` entry for replication connections (without one the command stops
with "no pg_hba.conf entry for replication connection"):

```bash
pg_basebackup --host=<primary> --username=<replication role> \
  --pgdata=/basebackup/base --wal-method=stream --checkpoint=fast
```

Copy the prune digests (`engine.ledger_digest_dir`) to the same storage **after
every `vtopctl prune-ledger`**, not only when you take a base backup: a recovery
to the end of the archive replays the pruning's deletions, and a digest written
since your last copy is lost with the host while the rows it recorded are gone
from the recovered ledger.

```bash
mkdir -p /backup/digests
cp -a /var/lib/vtop/ledger-digests/. /backup/digests/
```

`archive_timeout` bounds the RPO: a server lost between two switches loses
the WAL of that interval. The drill sets it to 5 seconds so that it can
measure; a production value is a trade between that loss and the many small
segment files it writes.

**Restore to the end of the archive** after losing the server and its disk:

1. Copy the base backup into an empty data directory, owned by the server's
   user, mode `0700`.
2. `touch <datadir>/recovery.signal`.
3. Start the server with `restore_command` pointing at the archive and
   `recovery_target_action = promote` (on the command line, as below, for a
   restore you watch; for a service, put the two settings in the data
   directory's `postgresql.auto.conf` and start it as you start any server):

   ```bash
   postgres -D <datadir> \
     -c 'restore_command=cp /walarch/%f %p' \
     -c recovery_target_action=promote
   ```

4. Wait until `SELECT pg_is_in_recovery()` is false (`psql -c 'SELECT
   pg_is_in_recovery()'` prints `f`; the server log ends the replay with
   "archive recovery complete").
5. Put the digest directory back (`mkdir -p` it and `cp -a /backup/digests/. <dir>/`),
   run `vtopctl migrate`, and start the engine.

**Restore to a time**, for a ledger that was damaged at a known moment, adds
`-c recovery_target_time='2026-11-20 18:52:18.465513+00'` to the same start.
The recovered ledger stops at that time. The engine then reads again from the
source everything that was archived after it. The target must be earlier than
the newest WAL in the archive.

After a recovery the new server is on a new timeline and archives nothing
until you configure it again: turn archiving back on and take a new base
backup before relying on it.

## Check the result

The same three commands the drill runs after every restore:

```bash
vtopctl audit-coverage --config /etc/vtop/config.yaml --check-storage
vtopctl scrub --config /etc/vtop/config.yaml --sample 100
vtopctl audit verify --config /etc/vtop/config.yaml
```

The first two read the prune digests from `engine.ledger_digest_dir`; if you
restored them somewhere else, add `--digest-dir <dir>` to both. Each command
exits non-zero on a finding; read the exit code, not only the text.

The first reports every committed range as tiled, with no hole and every
committed object and manifest present; a range the restored ledger does not
yet show as committed is `pending`, not a hole, until the engine has archived
it again. The second reads a random sample of the committed batches back from
the bucket and checks each against its manifest. The third recomputes the
audit trail's hash chain, which a restore must leave unbroken. Keep the row
count and last link it prints: a chain cannot show rows removed from its end
([Auditing](auditing.md)).

## The metadata tier

This section is about the cluster plane: the metadata nodes (`vtop-node meta`,
or the metadata role of a `vtop-node node`) and the data nodes they serve. From
v0.14.0 a command takes a backup. What it says of older copies holds for every
release, because nothing restores one yet.

!!! warning "Do not restore the metadata tier from a backup if anything else is possible"
    An older copy can lose acknowledged records, without an error. There is no
    tested procedure for it, also not for a copy from `vtopctl meta backup`. What
    this section says about restoring was written from the code. Nothing of that
    was run on a cluster.

### When you do not need a backup

| What is lost | What to do |
|---|---|
| One metadata voter of three | The other two hold everything. Replace the voter by a new node with a new id: `vtopctl meta add-learner`, then `vtopctl meta change-membership`. The steps are under [VtopMetaRaftStopped](runbooks.md#vtopmetaraftstopped). Do not put an older copy of its directory back: like an empty one, it has forgotten what the voter confirmed |
| Two of three are down, and their disks are intact | Start them on the disks they have |
| A data node's disk | [A replica's disk was lost](lost-replica-disk.md) |

Only when a majority of the voters has lost its disks for good is nothing left
but a copy. `vtopctl` has no command that continues with the voters that remain.

### Take a backup of the metadata

`vtopctl meta backup` has the metadata node that leads write a copy of the whole state. A
copy of the `data_dir` of a running voter is not the same: its files change while you copy
them, so the copy can be unusable.

**Prepare.** Give every metadata node a directory for backups, because the one that
leads at that moment writes the file:

```yaml
# in the config of each metadata node; not in the Helm chart yet
backup_dir: /var/backups/vtop-meta
backup_max_files: 16
```

Create the directory yourself, owned by the user of the node, with mode 0700. If it can be
on another filesystem than `data_dir`, put it there: a backup that fills the disk of
`data_dir` stops the voter. On a node with both roles, keep it out of the `data_dir` of
the data role too. A node that finds something wrong with the directory says so when it
starts. If the directory gives no answer, as a mount whose server is gone, the node starts
after five seconds without it, and refuses backups until it answers. Under systemd with
`ProtectSystem=strict`, name it in `ReadWritePaths=`. The keys are in the
[reference](../configure/reference.md#metadata-node-backups). **A node before v0.14.0
refuses to start with these keys,** so add them after the upgrade of that node.

**Take one,** with an operator certificate:

```bash
vtopctl meta backup --config /etc/vtop/admin.yaml
```

It prints the id of the node that wrote it, the file, its BLAKE3, and the log entry up to
which the state goes. Writes go on meanwhile. They wait only while the state is encoded,
as for each snapshot a voter writes by itself: about half a second for 255 MiB, 0.14 s for
64 MiB. While it writes a backup, the node needs more memory, about two to two and a half
times the size of the file. In a measurement with 800,000 topics the file had 151 MiB, a
whole backup took less than two seconds, and the memory rose by 313 MiB.

There are two files, readable by the node's user only, because they hold the names of
all topics and consumer groups and the addresses of the nodes:

- `meta-backup-<time>-<log index>-<id>.vmsnap` is the state, in the format of a
  snapshot. It gets this name only when it is complete, so a node that is stopped in the
  middle leaves no file that looks like a backup. What it can leave are
  `.meta-backup-*.tmp` files, and a `.json` without its `.vmsnap`. Delete those.
- The `.json` beside it says what is in it: the cluster, the log index and term, the
  feature level, the voters and learners, and how many records and ranges there are. It is
  small, and names no topic.

**Copy both files off that host, then check the copy.** A backup on the disk of a voter
is lost with it. The check needs no cluster:

```bash
vtopctl meta backup verify meta-backup-20270101T120000Z-00000000000000000812-<id>.vmsnap
```

It ends with an error if the file is damaged or cut, or if anything the `.json` says of
the state is not so in the file. It does not say whether the copy is recent: each grant of
a lease and each topic that came after the log index is missing in it.

**How often.** Every day, and after each change of the voters, of a range's replica set
or of the feature level. Take one again rather than keep an old one: the
older it is, the more it has forgotten, as the next part explains. Keep
them in a place that outlives the cluster, and as closed as the metadata itself.

**Which release can read one.** A later release has to read a backup of today. Its format
is that of a metadata snapshot, and the tests of each build open the snapshots that
earlier releases wrote. An older release need not read a newer one. From v0.14.0, the
first with `verify`, that command then says so, by the version of the file and by the
metadata feature level in it. So note the release that wrote the backup, which the
`.json` names, and keep the `vtopctl` of that release with the backups.

**What is not in it.** The file has the metadata nodes of that moment. It does not have
the node ids that were used before and removed. Keep a list of them with the backups,
because a new metadata node must never get an id that another one had.

**Nothing deletes a backup.** When the directory holds `backup_max_files` of them, the
next one is refused, and the message says so. What an interrupted backup left, a
`.meta-backup-*.vmsnap.tmp`, counts as one too. The limit keeps a script that runs wild from
filling a disk. Delete the old ones after you checked their copies.

| What `vtopctl meta backup` says | What to do |
|---|---|
| `no backup_dir is configured there` | The node that leads has no `backup_dir`. Set it on every metadata node |
| `backup_max_files is ...` | Copy the backups away, and delete them |
| `could not make sure that it still leads` | The metadata nodes have no majority. Nothing was written. Repair that first, and then ask again |
| `this node is writing another backup` | Wait for that one |
| `of a release that has no vtopctl meta backup` | Upgrade every metadata node |
| `its backup_dir ... does not answer since the node started` | Look at that mount. When it answers, the node takes backups again without a restart |
| `the backup may have been written` | The connection broke. Look in the directory of that node |
| `may be there all the same` | The last step failed. If the file has its name, it is whole: check it with `verify`, and take another one |
| `no answer about the backup within ...` | The command waits for 30 minutes at most. Look at the disk of `backup_dir` on the node that leads, and whether the file is there |

Each request is in the [audit trail](auditing.md) as `cluster.backup`.

### What an older copy no longer knows

Each time a node takes the leadership of a range, metadata gives it the next
number, the *fencing epoch*. Every replica stores which epoch wrote which part
of its log. When two replicas differ, those numbers decide which records are
kept. That works only because no number is ever given twice.

An older copy has forgotten everything since it was made:

- **The epochs granted since.** Metadata counts on from the old number and
  grants the same epochs a second time. A replica refuses an epoch lower than
  its own, and accepts one that is equal. So a second leader can write under an
  epoch that an earlier leader already used. The replicas then see the same
  number at the same place, take two different records for the same one, and
  report no difference. If the wrong one is used later, an acknowledged record
  is gone.
- **Changes to a range's replica set.** Metadata names the old members again. A
  majority of the old set can be nodes that lack the newest records.
- **What each promotion proved**, and that a range has acknowledged records at
  all. A new leader is held to both.
- **That an override was used.** `vtopctl node promote-unproven` and, from
  v0.14.0, `vtopctl node accept-lost-records` can be used once. A copy made
  between the command and its use holds it as unused.
- **Topics, node registrations and consumer group positions** that are newer
  than the copy. A group that keeps its positions in metadata reads records
  again.

Up to v0.12.x the data nodes do not stop this. A node that wants to lead asks for
one epoch after the other until the replicas accept, and the first one they
accept can be a number that was already used. From v0.12.2 on a node does this
only while the replicas are at most 256 epochs ahead. Further ahead it does not
try, and logs an error that begins `replicas of this range hold a much newer epoch
than metadata has granted`.

**From v0.13.0 a node does not lead under a number that was used.** Before it
takes the lease it asks the replicas which epochs they know, and it leads only
above every one that a majority may have followed. It logs a warning for the
numbers it passes over, and counts them in `vtop_broker_epochs_not_used_total`.
That closes the first point of the list, for a gap of up to 256, and none of the
others. **These cases stay open:**

- A replica that still runs an earlier release. It does not tell its number, so
  the node uses the last epoch of its history, which can be too low.
- Replicas that lost their disks, or were restored from a copy themselves: what
  they knew is gone.
- A replica that was restarted and then followed a leader with a lower number,
  which only an earlier release can become. It can forget the higher one.
- A copy that is restored within one round of a node that is asking for the lease, if
  another node led in that round too. The answers the first node counts are then older
  than that leader. A round is at most one `lease.renew_interval_ms` long by the node's own
  clock, which stands still while a virtual machine is suspended. So stop the data nodes
  before the restore, and do not only suspend their machines.
- A lease that an operator's program granted. The node cannot take a new one over
  it, so it logs a warning and goes on. While too few replicas answer, it says that
  instead and asks again in every round.
- A refusal that metadata keeps from a node that had not asked. A later leader takes a
  refusal to mean that nobody led under that epoch, and does not look for its records.
  From v0.13.0 only a node that asked reports one like that. What a replica of an
  earlier release reported stays, also after the upgrade. Below metadata feature level 8
  the refusal of a node that has no epoch history looks the same too.
- A range of four or more replicas, or one whose members have changed since, if metadata
  was restored twice, each time from a copy that was made after a node had refused to
  lead under an epoch and before the same node led under it after all. The copy says that
  it never led. **What avoids it:** before metadata is restored a second time, write one
  new record to each such range, with quorum durability (`acks=all` for a Kafka client),
  and wait until it is acknowledged. Reading the old records is not enough. If the data
  nodes were not started since the first restore, there is nothing to do.

On a v1 range an old record that a producer sends again, and reads of the newest
records, can wait after that until the next new record is written: metadata cannot say
who led under a number that was passed over. The same holds for every older number once
more than 64 were passed over. On a range that nobody writes to that can be long, and
one record with any producer ends it. See
[Promotion boundary stuck](https://github.com/allamiro/vtop-engine/blob/main/observability/README.md#promotion-boundary-stuck).

**From v0.14.0 a node stops when it finds that metadata is older than the replicas.**
It compares the epoch that metadata has for the range with the one in its own history,
and a node that asks to lead compares it with those of the others too. If metadata is
lower, the node does not follow it: it takes no writes of the range, gives no vote and
does not ask to lead. The exception is a node that an operator names with
`promote-unproven`, [the last resort](runbooks.md#vtopmetadatabehind). A node that
stops logs an error that begins `metadata is older than the replicas of this range`,
and `vtop_broker_metadata_behind` is 1
([VtopMetadataBehind](runbooks.md#vtopmetadatabehind)). Newer metadata ends that by
itself. This is a sign of an older copy and no proof: a wrong metadata address, or a
`fencing_epoch` that is set too high, looks the same. It does not make an older copy
safe, and it does not see all of them:

- **Metadata that has counted past the number.** The copy looks as new as the replicas
  then, and what it has forgotten stays forgotten. A data node of an earlier release does
  that, so upgrade every data node. So do the grants described below.
- **A copy in which the range was never led.** The node climbs above the replicas' numbers,
  as from v0.13.0.
- **Replicas that do not know the number, or do not answer.** That is one that lost its
  disk, has a broken history or is down. A replica that was behind when the last leader came
  has its epoch only in the file `fencing-epochs.leader`. Its word does not count against a
  majority that knows nothing of it.
- **A node that cannot hear the replica with the number.** It asks to lead, and takes an
  epoch for that. Nodes that heard the number give it no vote, but a majority of others
  that did not can. And each epoch it takes brings metadata nearer to the number.
- **A second restore** is found as the first is, as long as that copy is below the replicas
  too. Stop the data nodes for that one as well. It can bring back a `promote-unproven`
  that was used before. A node that runs meanwhile does not count that one if metadata's
  log position is lower than the last one it saw, or if the time of the
  `promote-unproven` is before the node stopped. So one case is left: the position is
  not lower, and the clock it was given by was ahead.
- **A restart** of one node or of all of them changes nothing: the histories are on the
  disks. Only an operator's word is not remembered. If the node that was named restarts
  before it leads, name it again.

So the steps below stay as they are.

### If a majority of the voters is really gone

These steps keep what is there, and tell you whether the copy is too old. They
do not make an old copy safe.

1. **Note each replica's epoch while the data nodes still run.** On the
   `/metrics` of every data node of the range, read
   `vtop_broker_meta_fencing_epoch{topic,range}`, the newest epoch the node has
   seen. It needs no metadata. If Prometheus scrapes the nodes, take the
   highest value it ever stored, for every node that was ever a replica of the
   range: a node that restarted since can show less. Do this for every range.
2. **Stop every data node, before the restore.** A node that runs through the
   restore acts at once on what the old copy says. On nodes that run both
   roles, metadata must then be started alone (`vtop-node meta`), without the
   data role.
3. **Keep every disk as it is:** the data directories of all data nodes, and
   the directories of all metadata voters, the survivor's too. Delete nothing,
   repair nothing.
4. **Restore the metadata directories** and start only the metadata nodes.
   Whether voters started from copied directories form a working group was not
   tested.
5. **Compare, for every range.** This reads metadata only:

   ```bash
   vtopctl meta range-lease --config <meta client yaml> \
     --topic-uuid <topic uuid> --range-uuid <range uuid>
   ```

   Compare its `fencing_epoch` with the highest number from step 1. Compare
   the members that `vtopctl meta replica-set` prints with the set in the data
   nodes' configuration.

| What you find | What it means |
|---|---|
| A replica's epoch is higher than metadata's | The copy is too old. The next grants repeat numbers that were used, and nodes from v0.13.0 on pass over them only as far as [described above](#what-an-older-copy-no-longer-knows). From v0.14.0 a node stops instead. **Do not start the data nodes.** There is no tested way to continue. [The last resort](runbooks.md#vtopmetadatabehind) can lose acknowledged records |
| They are equal | The next grant is a new number. What else changed since the copy was made is still missing, and nothing shows it. There is no tested way to continue here either |
| Metadata's epoch is higher | The same as equal |
| You could not read the epoch of a replica | You do not know. Treat it as higher |
| The replica sets differ | The copy is from before a change of the set. **Do not start the data nodes** |

In all of these cases, first look for a newer copy, or a voter's disk that can
still be read. If there is none, keep the disks and
[ask](../SUPPORT.md) before you start anything.

**An idea from the code, not a procedure.** Metadata raises a range's epoch by
one for each lease an operator's program grants, and asks no data node about it.
So with all data nodes stopped, enough grants would bring the number above every
replica's. Nobody has tried this. `vtopctl` has no command that grants a lease.
It would restore the numbers only: the replica set, the override and the results
of promotions stay as old as the copy.

### Before you raise the feature level

A raise cannot be undone, and an older copy of the metadata directories is not a
way back from it, for the reasons above. Such a copy has forgotten nothing only
if no data node ran, and no `vtopctl` command changed anything, since it was made.

## The drill

[`scripts/restore-drill.sh`](https://github.com/allamiro/vtop-engine/blob/main/scripts/restore-drill.sh)
runs the procedures above against a live engine, in three modes.

```bash
scripts/restore-drill.sh sqlite          target/debug/vtopctl
RESTORE_DRILL_PG_IMAGE=postgres:18 \
  scripts/restore-drill.sh postgres-dump target/debug/vtopctl
RESTORE_DRILL_PG_IMAGE=postgres:18 \
  scripts/restore-drill.sh postgres-pitr target/debug/vtopctl
```

Each mode:

1. starts a writer that appends to a file about 20 records a second, and an
   engine (`vtopctl run`) that archives it to a local directory, with the
   state store under test;
2. waits for six committed batches and runs `vtopctl prune-ledger`, so the
   backup holds a digest;
3. takes the backup while the engine runs, lets the engine run on for the
   backup interval, then kills it with SIGKILL and destroys the ledger (for
   WAL archiving, the server and its data volume, keeping the archive and the
   base backup, 3 seconds after a WAL segment was archived so that some of the
   ledger's history is lost);
4. restores as this page says, and starts the engine again, while the writer
   keeps writing;
5. stops the writer and waits for the engine to archive the source to its
   last byte, then stops it with SIGTERM, which must exit 0;
6. checks the restored ledger: `audit-coverage --check-storage` exits 0, says
   every committed object and manifest is present, and reports no `FAIL`, hole,
   gap, unproven or pending range; `scrub --sample 100` exits 0 and checked at
   least one batch; `audit verify` passes; and every record the source ever
   held (each carries a sequence number) is found in an object a committed
   ledger or digest row names, counted from the objects themselves;
7. compares the measured RPO and RTO with the bounds above, and fails when
   either is past its bound.

The WAL-archiving mode restores twice from the same base backup and archive:
to the end of the archive, which gives the RPO and RTO and is checked as above,
and to a time between the backup and the disaster, which must leave a ledger
whose newest write is not after that time and earlier than the full recovery's,
and from which the engine also resumes with the same checks.

The SQLite mode runs on every pull request that touches the state store,
the engine, the file source or the CLI, and on every push to `main`
(`restore drill (sqlite)` in `ci.yml`). The PostgreSQL modes run nightly and on
dispatch, on every major in the supported list, from the images pinned in
`postgres-matrix.yml` (`restore drill` in that workflow), and on a pull request
that changes that workflow. Each run writes its measurements as a JSON file,
kept as a workflow artifact, and into the run's summary.

### What the drill does not cover

- **A prune after the last digest copy.** The drill copies the digest directory
  once, after the backup, as the page says to for a dump or SQLite. For WAL
  archiving the page says to copy it after every prune; the drill does not
  prune again after its copy, so that rule is the page's, not the drill's.
- **A ledger of any size.** The drill's ledger holds a few dozen rows. The
  restore step of RTO grows with the ledger and, for WAL archiving, with the
  WAL between the base backup and the end of the archive; measure it on a copy
  of your own.
- **The object store.** The drill's bucket is a local directory that the
  disaster does not touch. Backing up and restoring the archive is the store's
  job (versioning, replication); a lost bucket and a lost region are drilled
  in [Disaster recovery](disaster-recovery.md).
- **A source that keeps its position outside the ledger.** The drill reads a
  file, whose position the engine seeds from the ledger. A Kafka source keeps
  its consumer group's offsets in the broker, which a restore of the ledger
  does not move, so the restored ledger and the group can disagree. The
  [region drill](disaster-recovery.md#a-region-is-lost) restores an older
  ledger under a newer group: the engine sees the group ahead of the ledger,
  resumes from the ledger and says so, with no hole. Run `audit-coverage`
  after a restore, and do not treat the restore as complete until it passes.
- **A source that deletes after commit.** With `delete_after_commit` the engine
  removes bytes it has committed. A restore to a ledger older than a deletion
  cannot bring those bytes back from the source; the archive still holds the
  objects, and the `scrub` reads only batches a ledger or digest row names.
- **The metadata tier.** No drill restores it, also not from the file that
  `vtopctl meta backup` writes, and restoring an older copy is not safe: see [The metadata tier](#the-metadata-tier).
- **Managed services.** A managed PostgreSQL has its own backup and
  point-in-time restore; use that, and run the checks above on the result.

### Choosing your own targets

Decide the RPO you can accept, then set the interval to it: a dump or SQLite
backup every `N` minutes loses up to `N` minutes of ledger history, and WAL
archiving with `archive_timeout = T` loses up to about `T` seconds. The loss
costs rework, not data: the engine archives the range again. Measure the RTO
by running the drill's procedure, not the script, on a copy of your ledger.

## Downgrades

Downgrades are not supported. Restoring a backup taken before an upgrade is
the only way back; see [Upgrades](upgrades.md). That restore is this page's
procedure, and `vtopctl migrate` after it brings the schema to the running
release. It is the ledger's way back only. For the cluster plane's metadata
nodes there is none that was tested, and an older copy of them can lose
acknowledged records: see [The metadata tier](#the-metadata-tier).

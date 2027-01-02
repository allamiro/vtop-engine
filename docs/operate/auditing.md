# Auditing

An audit record proves who changed engine or cluster state, when, from
where, and what changed. Logs explain what the engine decided; metrics show
trends. The audit trail is a separate record (#694), built the same way by
`vtopctl` and by every `vtop-node`.

## What is recorded

Every operator command in the table below writes one record per outcome.
The destructive ledger commands write an `attempt` record **before** they
act, and are refused when it cannot be written. An outcome is recorded also when
the command's output cannot be written, for example to a full disk.

| Action | Written by | When |
|---|---|---|
| `ledger.prune` | `vtopctl prune-ledger` | `attempt` before a row is deleted; then `success` (rows deleted, digest file) or `failure`. |
| `ledger.replay` | `vtopctl replay` | `attempt` before recovery moves a row; then `success` (how many rows were committed, sent back to be re-read, superseded or left pending) or `failure`. The target is the ledger: recovery covers every incomplete batch, and `params.batch_id` is only the batch `--batch-id` asked about. The work-directory and abandoned-multipart cleanup the engine runs when it opens happens before the attempt and is not covered. |
| `ledger.migrate` | `vtopctl migrate` | `attempt` to the log and the audit file (the table does not exist yet), and there after the migration `success` or `failure`; then, when it succeeded, the rows of both in the new table. |
| `scrub.cursor` | `vtopctl scrub --cursor-file` | After the run: whether the cursor moved, and whether the scrub passed. `success` when the command succeeded or the cursor moved; a command that failed gives the `reason`. A cursor file that cannot be read after the run is recorded as not moved, with a warning in the log. A scrub without a cursor changes nothing and writes no record. |
| `cluster.init`, `cluster.membership` | `vtopctl meta init`, `add-learner`, `change-membership`; the admin endpoint; every metadata replica | The client's record, the endpoint's record with the caller's certificate identity, and each replica's record of the membership entry it applied. When `vtopctl` could not send the request, for example because its config could not be read, there is only the client's: outcome `failure`, and a reason that begins with `not sent:`. The same goes for the `cluster.*` rows below. |
| `cluster.enable_features` | `vtopctl meta enable-features`; the admin endpoint; every replica | As above, with the level it was raised from (`before.level`, when the cluster answered) and to. |
| `cluster.create_topic` | `vtopctl meta create-topic`; the admin endpoint; every replica | As above. |
| `cluster.propose` | any other audited `vtopctl meta` or `vtopctl tier` command; the admin endpoint; every replica | `params.command` names the command (`SetNodeState`, `ProposeRebalance`, `CommitTierEvidence`, ...). |
| `cluster.backup` | `vtopctl meta backup`; the admin endpoint of the node that leads | `success` with the node, the file, its size, and the log index and term of the state (`params.state_index`, `params.state_term`); `failure`; or, at the endpoint, `refused` with the reason (no operator, no `backup_dir`, the directory is full, no majority). It changes no state of the cluster, so no replica has an applied record. Releases before v0.14.0 show this action as unknown. `vtopctl meta backup verify` only reads, and writes no record. |
| `promotion.attest` | `vtopctl node promote-unproven` (#636); the admin endpoint; every replica | Including a refusal before anything was sent (no `--i-accept-data-loss`). From v0.14.0 also `vtopctl node accept-lost-records` (`params.command` is `AcceptLostRecords`), with the accepted mark in `params.accepted_mark` and its epoch in `params.accepted_mark_epoch`. `params.replaces` is the id of the unused statement that `--replaces` named. A run that only shows the loss leaves no record. |
| `meta.raise_term` | `vtopctl meta raise-term --term` | `success` with the vote before and after, `failure`, or `refused` with the reason. A run that had nothing to do is a `success` with the same vote before and after. `params.state_id` is the state id that `vtopctl meta compare-voters` gave for the node. Without `--term` the command only reads, and writes no record. `vtopctl meta compare-voters` writes none either. |
| `node.repair` | `vtopctl node repair` (`params.side: client`); the leader serving the transfer (`params.side: serving`) | The client's outcome: `success` when the copy is done, with `after.next_offset` and `after.remaining_gap`, the records the replica still has to catch up (above 0, the exit status is 1; `null` when the leader's offset could not be read, and it is 2); and `failure` when the repair stopped before that. `params.checked_against_metadata` says what came of the check against metadata: `not_requested` (no `--meta-config`), `not_answered` (metadata did not answer the last check, or the repair stopped before it could ask, for example over a config file it could not read), `refused` (metadata contradicts the source), `source_only` (the source was the recorded leader before the copy, and the repair stopped before the second check), or `passed` (both checks). The leader's grant or refusal of the listing that starts a transfer, its refusal of any chunk, and the outcome of a `seal_tail`. |
| `node.reconfigure_range` | `vtopctl node reconfigure-range` | The thresholds written, or the failure. |
| `audit.gap` | every metadata replica (#706) | A range of applied records this replica owes and cannot re-derive: `params.from_index`, `through_index` and `reason` (`snapshot_install`, `log_purged`). Outcome `failure`. See "Applied records: at least once" below. |
| `security.override` | Any `vtopctl` command that reads a key, state-store, ledger or audit file other local users can read, accepted only because `security.allow_loose_secret_permissions` is true (#733) | Once per file per process, outcome `success`. The target is the file; `params` are `file_kind`, `mode`, `exposed_to` and `setting`. See [Secret files](secrets.md#the-override). |
| `native.session` | A data node's native produce/fetch plane, at the hello | Refusals only, outcome `refused`: a client certificate that chains to the CA but is not the one issued to the principal it asked to act as (its CN is another UUID, or not a UUID), a session with no readable certificate, a principal this node does not serve, a role other than producer or consumer. The actor is the certificate's CN (`source: certificate`) or anonymous; the target is the principal the client asked for; `params` are `role` and `served_principal`; the reason says what happened, what the node did and what to do. Admitted sessions are not recorded: they change no state. |

Not audited: the archive path itself (`vtopctl run` and `process-once`
archive and commit batches; that is the batch lifecycle, in the ledger and
the logs), and the object-store work of `vtopctl tier copy`, `rehydrate` and
`cleanup-abandoned` (the tier evidence they commit to the metadata plane is
audited, as `cluster.propose` `CommitTierEvidence`).

On the cluster plane, every **refusal** by the admin endpoint's authorization
policy is recorded, whatever the command: a node certificate asking for another
node's lease, a non-operator asking for a membership change or for the audit
tail. Successful commands are recorded for
the operator command kinds only. The commands the nodes propose themselves all
the time (lease acquire and renew, promotion and version reports, a
leaseholder's split) and the consumer-group commands the Kafka gateway proposes
for its clients are not: they run all the time or at client rate. A lease grant
and the outcome of its promotion are kept as a range transition instead, which
`vtopctl meta transitions` lists: from feature level 11 one for each of a
range's newest 1,024 epochs and for every recorded promotion. Which node held
an older epoch with no recorded promotion, and why it was refused, is then in
neither place; to keep it, [export the transitions
regularly](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures). The
list is an exhaustive match in `crates/vtop-meta/src/audit.rs`; a new command
does not compile until it is put on one side.

A metadata node that is told to stop first answers the admin requests it has
begun, for at most 5 seconds, so that their records are written; it takes no new
one. If one is left after that, or the node is killed, the endpoint's record of it
is missing. The client's record and the replicas' applied records say what became
of the command.

These leave no audit record:

* A connection to the admin endpoint whose certificate has no readable Common
  Name, and a request that the endpoint cannot decode. Who asked, or for what, is
  not known. The node says so in a warning, at most one in 10 seconds with the
  number since the last. During a rolling upgrade such a warning can say that the
  request is of a newer release; it ends when the node is upgraded too. A kind of
  request that the node does not know gets an error as its answer, and no warning.
* The client's side of a `vtopctl meta` command that is interrupted or killed after
  it was sent. The endpoint's and the replicas' records are written, and say
  whether it took effect.
* A scrub that is killed after it has moved its cursor. The cursor file says where
  the next one starts.

## The record

One JSON object per record, with a stable `audit_version`. Fields are only
ever added to version 1, and a reader ignores what it does not know.

```json
{
  "audit_version": 1,
  "audit_id": "6f1c0a52-2a43-4d87-9b8e-1b2f5d0c7a02",
  "time": "2026-11-14T10:00:01.000Z",
  "actor": {"kind": "os", "uid": 1000, "name": "ops-alice", "name_source": "passwd",
            "host": "edge-1", "source": "os"},
  "action": "ledger.prune",
  "stage": "local",
  "target": {"kind": "ledger"},
  "params": {"digest_dir": "/var/lib/vtop/ledger-digests", "limit": "500", "older_than_days": "30"},
  "outcome": "success",
  "after": {"deleted": 12, "digest": "/var/lib/vtop/ledger-digests/prune-20261114T100000Z.jsonl"},
  "correlation": {"request_id": "0d6e7a2e-...", "attempt_id": "6f1c0a52-...-7a01",
                  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736", "span_id": "00f067aa0ba902b7"},
  "engine": "edge-1"
}
```

| Field | Meaning |
|---|---|
| `outcome` | `attempt`, `success`, `failure` or `refused`. `reason` says why for the last two. |
| `stage` | `local` (a command that acted itself), `client` (a command that asked a cluster), `edge` (the admin endpoint, or a leader serving a transfer) or `applied` (a metadata replica applying the committed entry). |
| `params` | An allowlist per action, never a dump of the command: a connection string, a key, a key variable's value or a URL is never on it. Every value and reason is redacted again (URLs cut to their host, long hex runs, access key ids, `password=` and `token=` values, quoted ones and ones with spaces around the `=` too) and bounded to 1 KiB. |
| `before`, `after` | What changed, where it is cheap to say. |
| `correlation.request_id` | Joins the client, edge and applied records of one cluster command (its envelope's request id), and the attempt and outcome of a ledger command. A bootstrap or membership request from `vtopctl meta init`, `add-learner` or `change-membership` carries the client's request id to the endpoint (#706), so the client's record and the endpoint's share it; the replicas' applied records of a membership entry carry none (the entry has no room for one) and are joined on `log_index` and `log_term`, which the endpoint's record of a successful change names. A metadata node that predates the request is sent the older form, which carries no id: `vtopctl` says so, and those two records are joined by time. |
| `correlation.attempt_id` | On an outcome, the `audit_id` of its attempt. |
| `correlation.trace_id`, `span_id` | The OpenTelemetry trace the command ran in, when export is on (#683): the same ids its JSON log lines carry. |
| `correlation.log_index` | The metadata log index a cluster command committed at. Dedupe applied records on the engine and this index: a replica delivers each of its applied records at least once (#706), so a crash can repeat one, marked `replayed`. A follower that redirects a request to the leader writes no edge record; the leader does. On the endpoint's record of a successful bootstrap or membership change, the membership entry it committed (#706); a joint change writes two entries and names the second, which holds the new voters alone. |
| `correlation.log_term` | On an applied record, the entry's term (#706). With the index it names the entry, the same on every replica. The endpoint's record of a membership change names it with the index. |
| `time` | When the record was written. On an applied record of a command, the entry's own `issued_at_ms` as its proposer stamped it, never the replica's clock, so every replica writes the same time (#706). That stamp is the proposer's claim, not checked against any clock. An entry stamped 0 carries no time: `vtopctl meta` sends 0 unless given `--issued-at-ms`, except for `enable-features`, which stamps the current time. Its applied records, membership records and `audit.gap` records are timed by the replica that writes them. |
| `replayed` | `true` on a record delivered again after a crash, a refusing sink or a restart (#706); it may duplicate one this replica already wrote. Absent means false. |
| `engine` | The engine's `engine.name`, `meta-<id>` for a metadata node, or a data node's UUID. |

### What the actor proves

| `actor.source` | What it is |
|---|---|
| `os` | A local command: the numeric `uid` the kernel reports, the user name that uid has in `/etc/passwd` (`name_source: passwd`, else `$USER`, labelled `env`), the host name, and `$SUDO_USER` when set. As strong as the host's logins, and **not authentication**: anyone who can run `vtopctl` as a user is that user. |
| `certificate` | The verified client certificate's Common Name on the admin endpoint (`kind: certificate` for an operator, `node` for a node), or the peer's certificate on the replica plane. |
| `claimed` | A peer on a plaintext replica plane, which only declared its UUID. |
| `raft` | The replica that applied a cluster command. The requester is in the `edge` record with the same request id. |
| `none` | A write on a plaintext admin endpoint (`kind: anonymous`). The endpoint warns once per connection that its audit records name no actor. |

If an auditor needs more than a host login for a cluster change, run it
through the admin endpoint over mTLS with one certificate per operator
(`meta.adminAuthorization`): the edge record then names the certificate.
Below metadata feature level 9 the actor is recorded at the edge only: it
lives in the serving node's log stream and audit file, not in the replicated
log, so a node that loses its audit file leaves the applied records with no
actor, and the leader says so once per term (`audit: the cluster runs at
feature level 8 ...`).

### The actor in the replicated log (feature level 9)

From level 9 (`vtopctl meta enable-features --level 9`, after every metadata
voter, data node and engine runs the release) the leader commits an audited
operator command together with its actor, as one log entry. The actor is what
the leader itself verified, never what the client declared:

| Recorded | Meaning |
|---|---|
| The identity | The certificate's Common Name for an operator, the node uuid for a data node, the node id for a metadata node, or `anonymous` on a plaintext endpoint. A Common Name over 128 bytes is refused before anything is proposed: `refused: the certificate's common name is N bytes and the replicated audit record holds 1 to 128. Nothing was proposed and the cluster is unchanged. Reissue the operator certificate with a common name of that length.` |
| The peer address | The address the leader saw the connection come from: no port, no host name. |
| `vouched_by` | The metadata node that checked the certificate: the leader. |
| The leader's clock | When it wrapped the command. Audit only: applying the entry never reads it. |
| The command | Its request id, its kind and a digest of its bytes, so the actor stays bound to one command after the log is purged, and whether the state machine applied or rejected it. |

Every replica's applied record of such a command carries the actor from the
entry, as three parameters: `requested_by` (`certificate:<name>` for an
operator, `node:<uuid>` for a data node, `meta-<id>` for a metadata node, or
`anonymous`), `requested_from` (the address the leader saw, left out when it
saw none) and `vouched_by` (`meta-<id>` of the leader). They are read from the
committed entry, never from what the replica itself observed, so the three
replicas write the same values for one entry and a replica that lost the edge
record still names the actor. A command committed bare (below level 9, or a
node's own release) has none of them.

The cluster state keeps the last 1024 such entries and a snapshot carries
them, so a replica that restarts or installs a snapshot still knows who asked.
A retry of a request that was already applied records nothing, so a second
caller can never take credit for the first one's command. A client cannot send
an actor: the admin endpoint refuses a command that arrives already attributed
(`kind 40`), before authorization, and records the refusal.

A node's own traffic is not attributed: a data node handing a range back
(`ReleaseRangeLeaseAsHolder`, or `ReleaseRangeLease` below level 9, under a
node certificate) is left bare, so a rolling
restart of a node that holds hundreds of ranges cannot push operators' commands
out of the 1024. An operator's own release is attributed. Commands committed
before the raise to 9 have no actor in the log; their edge and applied records
still name the request. The raise itself is committed bare.

An older metadata voter cannot decode the entry: it reads kind 40 as a newer
format ("written by a newer release ... downgrade is not supported"), not as
corruption. Upgrade every voter before the raise.

### Who asked for a membership change (feature level 10)

A bootstrap or membership change is no command: openraft commits it as an
entry of its own, which has no room for an actor. Below level 10 its actor is
therefore in the endpoint's record only. From level 10 (`vtopctl meta
enable-features --level 10`, after every metadata voter, data node and engine
runs the release; the raise waits for every metadata member to show it
implements the level) the leader commits who asked for an `add-learner` or a
`change-membership` first, as an attributed membership intent, and only once
it is committed starts the change:

* The intent is one log entry (kind 40 with a membership-intent subject) with
  the actor, the address and the voucher above, the client's request id (a
  fresh one for a client that sends the older frames 15 to 17), and the
  operation with its node id or voters. It changes nothing but the tail.
* Every replica's applied record of the intent is a `cluster.membership`
  record with `params.command` `MembershipIntent`, the `operation` (`add_learner`
  or `change_membership`), its `node_id` or `voters` and
  `retain_removed_as_learners`, and `requested_by`, `requested_from` and
  `vouched_by`. Its `correlation.request_id` is the client's, so it joins the
  client's and the endpoint's records like any command's.
* The endpoint's record of the change names the intent's log index in
  `params.intent_log_index` beside the membership entry's `log_index` and
  `log_term`, so it joins the replicas' records of both entries.
* The tail keeps the intent with the outcome `recorded`: whether the change
  committed is the membership entry's to say, not the intent's.
* The voters are recorded as Raft applies them: sorted, each one once. The
  endpoint's record keeps the list as the client sent it.
* The leader first confirms with a majority that it leads and has applied
  everything committed before it, so a leader elected right after the raise to
  10 cannot miss the raise. It tries for 5 seconds. If it cannot, the change is
  refused: `add_learner was not started: this leader could not confirm within
  5s that it has applied everything committed before it (...). Membership is
  unchanged. Retry once a majority of the metadata voters is reachable`.
* If the intent cannot be committed, the change is not started and the
  membership is unchanged: `add_learner was not started: its audit entry was
  not confirmed committed (...). Membership is unchanged. Retry once a leader
  is reachable`.
* If the intent commits and the change then fails (Raft refuses a voter that is
  no learner, or another change is under way), the tail holds an intent with no
  membership entry after it: who asked is still true, and the change did not
  happen. The endpoint's record of the failure names the intent in
  `params.intent_log_index`. A leader that loses office in between writes that
  record too, and there the next membership entry says whether the change was
  made.
* A client that repeats a request id is retrying only when the same caller
  asks for the same change and no other membership change was asked for since.
  The change then runs again under the intent already recorded, and the
  endpoint's record names that one. Any other use of a used id is refused and
  starts nothing: `change_membership was not started: request <id> already
  recorded another caller's membership change at log index 41. Send a new
  request id. Membership is unchanged`. The text says which it was: another
  caller, a different change, a later change, or an id whose entry the tail no
  longer holds.
* The leader refuses such a use before writing anything. Two requests with one
  id that arrive together can both reach the log; every replica then judges the
  second the same way. A refused one has an applied record with the outcome
  `failure`. A true retry has a second applied record with the outcome
  `success`, and no tail entry of its own.
* `vtopctl meta add-learner` and `change-membership` make a new request id on
  every run, so running the command again records a second intent. Only a
  client that chooses its own ids can retry one.
* The rule starts with the raise. A change already under way when the raise to
  10 commits may have no intent. Two changes asked for at the same moment can
  interleave in the log (both intents, then both changes): the endpoint's
  record of each names its own intent and its own membership entry.
* A request the log cannot hold, such as an empty list of voters, is refused
  before anything is proposed: `change_membership was not started: the
  request cannot be written to the metadata log (...)`.
* A bootstrap (`vtopctl meta init`) records no intent at any level: it runs
  before any level exists. Its actor stays in the client's and endpoint's
  records.

A voter on a release before level 10 cannot decode a membership intent: it
reads it as a newer format, not as corruption. The raise to 10 is refused
while any metadata member is below it.

### Applied records: at least once

Each metadata replica keeps an audit frontier, `meta.audited`, in its data
directory: every applied record it owes at or below it was accepted by its
sinks (#706). The frontier is saved only after delivery, so:

* **A crash** between applying an entry and writing its record no longer
  loses the record. The node delivers it at its next start, before Raft
  runs, marked `replayed`.
* **A sink that refuses** (an audit file on a full disk) does not stop the
  node or the apply. The frontier stays behind and the records are
  delivered again, in order and marked `replayed`, at the next apply, by a
  retry every 10 seconds, and at restart.
  `vtop_audit_delivery_lag_entries` stays above 0 while that lasts, and a
  rate-limited warning names the index, the error and what to fix. A warning
  that cannot be written either, for example to a stderr on the same full
  disk, is dropped.
* **What the log no longer holds** cannot be re-derived on that replica. A
  replica that catches up by installing a snapshot, or whose log was purged
  past a frontier that fell behind while its sink was failing, writes one
  `audit.gap` record naming the index range and why, and a warning. The other
  replicas wrote their own records for those entries: copy their audit files
  and dedupe on `engine` and `correlation.log_index`.

While the sink refuses, an apply does not try again within the 10-second
retry interval, and a backlog is delivered at most 256 entries at a time, so
neither a failing sink nor its recovery stalls the metadata tier. A write to
the audit file that fails part-way is cut off again, or the next record
starts on a new line, so a re-delivered record is never glued to a fragment.

`meta.audited` also keeps the highest index a snapshot install brought the
node past; a replay never reads the log at or below it, because the log there
may be a branch the snapshot replaced.

If `meta.audited` is damaged, the node refuses to start and names the file.
Removing it re-pins the frontier at the applied index on the next start:
the records it still owed are not re-delivered by that node, and the other
replicas' files hold theirs.

With no `VTOP_AUDIT_LOG`, the log stream is the only sink, and the guarantee
covers a process crash only: what the log pipeline does after it is outside
the node. A data directory written by a release before #706 has no
`meta.audited`: the first start pins it at the applied index and replays
nothing from before. Older releases ignore the file.

## Where records go

| Sink | When | Notes |
|---|---|---|
| The log stream, target `vtop::audit` | Always | Written whatever `RUST_LOG` or `--log-level` say, never sampled or rate-limited. INFO for `attempt` and `success`, WARN for `failure` and `refused`. The message is `audit: <action> <outcome>` (closed sets, so a pipeline may index it); `summary` says who did it and on what, and `audit_id`, `action`, `outcome` and `actor` sit beside the full record in `record`. A sink's own error line on this target carries `audit_sink_error=true` and no `record`. |
| An append-only JSONL file | `VTOP_AUDIT_LOG=/path` | One record per line, synced before the command goes on (and the file's directory, once, before the first record, so a file created by the run is not lost to a crash). Created with mode `0600` (an existing file keeps its mode). A set but unwritable path stops the command (or the node) at startup, naming the path. Several processes may append to one file (a node and `vtopctl` runs): each append holds an exclusive lock on the file, so a failed append is cut back without touching another process's record, and a record never starts inside another writer's fragment (a writer from v0.10.1 or earlier takes no lock). An append waits at most 3 seconds for a lock another process holds; after that it fails and is counted as a sink failure, and the node's delivery of applied records tries it again, so a paused writer cannot stop the node. `vtopctl` also refuses an existing file group or other can write, or other users can read outside a closed directory; group read is accepted, for a log shipper (#733, [Secret files](secrets.md)). Rotate it by moving the file away while nothing writes to it (between `vtopctl` runs; for a node, at a restart); `logrotate`'s `copytruncate` can lose a record appended between the copy and the truncate. |
| The state store's `audit_events` table | The ledger commands | Append only, hash-chained (below). `prune-ledger` never touches it; there is no retention for it yet. |

`vtopctl meta`, `node` and `tier` now install a log subscriber: WARN and
above unless `--log-level` says otherwise, and audit records always.

### When a sink cannot be written

* **Before a destructive ledger command** (`prune-ledger`, `replay`,
  `migrate`): the command is refused. Nothing is changed, a `refused` record
  goes to whichever sinks still work, and the command exits non-zero:
  `could not record the audit attempt (...); prune-ledger was not run and
  the ledger was not changed. Fix the audit sink that failed ...`. There is
  no switch to run it unrecorded.
* **After it acted**: the command exits non-zero saying it ran and which
  record could not be written; the attempt record and the log stream hold
  what was asked.
* **Anywhere else** (a cluster client, a node, a scrub): the record is in the
  log stream, the file failure is logged at ERROR and counted, and the
  command or node goes on. If the log stream cannot be written either, for
  example to a stderr on the same full disk, the record is in neither, and the
  ERROR line is lost with it. A running engine or node still counts both
  failures. `vtopctl meta`, `node`, `tier` and `scrub` serve no metrics: nothing
  tells you then that the record is missing, and the exit status is that of the
  command. Keep the audit file and the log on different disks.

Every failure is counted on `vtop_audit_write_failures_total{sink}`.
`sink="log"` counts a line that stderr did not take. Without an audit file that
record is lost, unless the ledger's table has it: a metadata node keeps an
applied record and tries it again, as when the file fails, and a ledger command
is refused when no sink took its attempt. That includes `migrate`, whose attempt
cannot go to the table yet. An audit file that is named and cannot be written
refuses a ledger command as before, whatever stderr does. A line that stderr took
and the log pipeline then dropped cannot be seen here.

On a node `sink="log"` also counts a record that could not be built at all. The
node writes a short record in its place: the action, the command, the actor (for
an applied record, the node that applied it), the outcome, the request id, and
the log index and term, with a `reason` that says what was left out. A data node
does the same for the record of a refused native session and of a segment
transfer. Its short record leaves out the range, the name in the client's
certificate and the reason of the refusal.

## Reading it

```bash
# The ledger's table (the ledger commands' records):
vtopctl audit list --config /etc/vtop/config.yaml
# An audit file a node or an engine wrote:
vtopctl audit list --file /var/log/vtop/audit.jsonl --action cluster.membership
# Filters: --since/--until (RFC 3339), --actor (name, uid, sudo user, or who
# asked on an applied record), --action, --target (id or kind), --outcome;
# --limit (the newest N, default 100).
vtopctl --json audit list --config /etc/vtop/config.yaml --outcome refused
```

`--json` prints each record exactly as stored, one per line. A record from
a newer release (a newer `audit_version`, or an action this build does not
know) is printed as stored with a warning on stderr, never dropped.

In Loki, with JSON logs:

```logql
{service=~"vtop.*"} | json | target="vtop::audit" | fields_record != "" | line_format "{{.fields_record}}"
```

A cluster command is read from each metadata node's audit file (or log
stream): the edge record of the node that served the request and the applied
records of every replica, joined by `correlation.request_id`. A bootstrap or
membership change is the exception: its client and edge records share the
request id, and its edge record and the replicas' applied records share
`correlation.log_index` and `log_term` (the membership entry has no request
id). From level 10 the replicas' applied records of the change's intent carry
the request id as well, and the edge record names the intent's log index
(`params.intent_log_index`).

`--actor ops-alice` matches a record whose actor is `ops-alice` and an applied
record whose `requested_by` is `certificate:ops-alice` (#706), so one filter
finds the edge record and every replica's applied records of the same
command; `--actor certificate:ops-alice` matches the applied ones only. The
table's ACTOR column names who asked first on an applied record:
`certificate:ops-alice via node meta-2 (applying replica)`.

### Reading the tail from the cluster

From level 9 the cluster state itself holds who asked for each of the last
1024 attributed commands (see "The actor in the replicated log" above), and
from level 10 for each membership change (its intent). Read it through the
leader with an operator certificate:

```bash
vtopctl meta audit-tail --config /etc/vtop/admin.yaml
# Keep it as audit records, and read them like any audit file:
vtopctl --json meta audit-tail --config /etc/vtop/admin.yaml > tail-$(date +%F).jsonl
vtopctl audit list --file tail-$(date +%F).jsonl --actor ops-alice
# Next time, only what was attributed since:
vtopctl --json meta audit-tail --config /etc/vtop/admin.yaml --after-index 812
```

The table shows each entry's log index, time, command, whether the state
machine applied or rejected it, `requested_by`, `requested_from`,
`vouched_by` and request id, oldest first. With `--json`, stdout carries one
`audit_version` 1 record per entry and nothing else: `stage: applied`, the
metadata node that served the read as the actor (`meta-<id>`, `source:
raft`; the node that served each page, if leadership moved while the read
paged), the action the command is recorded under (`cluster.create_topic`,
`cluster.enable_features`, `promotion.attest`, else `cluster.propose`; a
membership intent is `cluster.membership` with `params.command`
`MembershipIntent`, its `params.operation`, and `outcome: success`, for what
it records is that the leader was asked), target `cluster`, `params.command`
and the three attribution parameters,
`correlation.request_id` and `log_index`. Its `time` is the entry's
`issued_at_ms`, or the leader's clock when the proposer stamped none; never
the time of the export. A rejected entry is `outcome: failure` with the error
kind in `reason`. An entry naming a command kind (or a membership operation)
this `vtopctl` does not know is a newer release's: it is named on stderr and
left out. In the table a membership intent's outcome reads `recorded`. A failed
write to stdout fails the command, so a cut export never reads as whole. The tail keeps no parameters: the applied records with the
same `request_id` and `log_index` carry them.

What the read stands on goes to stderr: the number of entries read, the node
that served them, how many the tail holds, the oldest log index, and the
`--after-index` to pass next time. The read is linearizable: a follower
redirects it to the leader, and it pages through the tail 256 entries at a
time. A read that is served writes no audit record of its own; a refused one
does, with `params.command` `ReadAuditTail` and the certificate's name.

* It is authorized like bootstrap and membership changes: the tail names
  operators and the addresses they came from, so under an enforcing
  `admin_authorization` only a Common Name in `operator_common_names` reads
  it. A data node's certificate or any other name is refused (`... is not a
  configured operator ...`). Without `admin_authorization`, every CA-signed
  client may, as with every other admin command.
* Below level 9 the tail is empty and the command says so, naming the level
  and the `enable-features` step. The admin endpoints' audit files hold who
  asked.
* The tail is 1024 entries, evicted oldest first. When it is full and its
  oldest entry lies above `--after-index`, the command warns that entries in
  between may have been evicted; it warns too when eviction passes the read
  between two of its pages. Their applied records are in the metadata
  nodes' audit files. Export before 1024 more commands are attributed.
* An entry written by a newer release is named on stderr and left out, never
  guessed at: upgrade `vtopctl` to read it.
* An older metadata node refuses the read as an unknown kind. `vtopctl`
  then asks every other member, and only when each refuses it too does it
  say `this metadata tier predates the audit tail read (frame 34): nothing
  was read`; upgrade the metadata nodes, or read their audit files with
  `vtopctl audit list --file`. When a member cannot be asked at all, it
  says so instead, since that member may serve the read.

## Tamper evidence

Each `audit_events` row stores the previous row's link and its own:
`link = BLAKE3(previous link, newline, the record as stored)`. With a
manifest MAC key configured (`manifest_mac_key_env` or the
[`manifest.mac` keyring](manifest-key-rotation.md)), the link is keyed with a
key derived from the signing key for this purpose alone, and the row's
`chain` names the key id (`blake3-keyed:<id>`), so a writer who can edit the
table cannot recompute the chain without the key, and a rotated key keeps
verifying the rows it wrote while it stays configured.

```bash
vtopctl audit verify --config /etc/vtop/config.yaml
# audit chain: 42 row(s), 42 keyed; last row 42 link 9f86...
# verdict: PASSED (keep the row count and last link elsewhere: ...)
```

With a SQLite ledger that is not at the configured path it exits 1 and creates
none. It exits non-zero and names each row where an edited, deleted, inserted or
reordered row breaks the chain, and an unkeyed row after a keyed one; with a
signing key configured, a table that holds rows but no keyed row at all (a
table rewritten without the key) fails too. A keyed row whose key this
configuration does not hold (a retired key, or none configured) is counted
under `NOT CHECKED`: its links to the rows around it are still checked, and
it does not fail the verdict, so retiring a key does not fail every later
verify.

`prune-ledger`, `replay` and `migrate` key their rows, so with a key
configured they need it in their environment, as the engine does, and stop
naming the variable when it is missing. `vtopctl audit list` does not need
the key. A chain cannot show rows removed
from its **end**: keep the printed count and last link somewhere the
database's writers cannot reach, and compare.

Append only is also a database property:

* **PostgreSQL**: a trigger refuses `UPDATE`, `DELETE` and `TRUNCATE` on
  `audit_events` for every role but the table's owner (the migration
  identity), so a maintenance role granted `DELETE` for `prune-ledger` still
  cannot remove a row.
* **SQLite**: triggers refuse `UPDATE` and `DELETE`. Anyone who can write the
  file can drop them; the chain is what shows that.

## PostgreSQL

`vtopctl migrate` creates the table (and its sequence and trigger). Engines
of this release refuse a schema without it at startup, naming
`audit_events` and `vtopctl migrate`. Grant the runtime role:

```sql
GRANT SELECT, INSERT ON TABLE audit_events TO vtop_runtime;
GRANT USAGE ON SEQUENCE audit_events_seq_seq TO vtop_runtime;
```

and the same to the maintenance role that runs `prune-ledger`. See
[PostgreSQL deployment](../POSTGRES_DEPLOYMENT.md).

## Metrics

| Metric | Labels |
|---|---|
| `vtop_audit_events_total` | `action` (the actions above), `outcome` |
| `vtop_audit_write_failures_total` | `sink`: `log`, `file`, `ledger` |
| `vtop_audit_replayed_total` (metadata nodes) | `reason`: `restart`, `retry`, `snapshot` |
| `vtop_audit_gaps_total` (metadata nodes) | `reason`: `snapshot_install`, `log_purged`, `tail_evicted` |
| `vtop_audit_delivery_lag_entries` (metadata nodes) | none: applied entries whose records are not delivered yet |

On the engine's `/metrics` (`vtopctl run` with `VTOP_METRICS_ADDR`) and every
node's. A one-shot `vtopctl` command has no registry: its records are in the
log, the file and the table. The [shipped rules](monitoring.md#alerts) fire on any
increase of `vtop_audit_write_failures_total`
([VtopAuditWriteFailed](runbooks.md#vtopauditwritefailed)) and of
`vtop_audit_gaps_total{reason="log_purged"}`
([VtopAuditRecordsMissing](runbooks.md#vtopauditrecordsmissing): copy the other
replicas' audit files for the range the `audit.gap` record names). Look at a rising
`vtop_audit_events_total{outcome="refused"}`. On metadata nodes,
`vtop_audit_delivery_lag_entries` above 0 for more than a minute is a failing sink,
which the first alert reports too. `reason="snapshot_install"` is routine: a node added or replaced
catches up by snapshot, and its gap names entries it never applied. It is
worth a look only when no node was added or replaced.

## Compatibility

* The record, the file and the table are new; no wire format, Raft entry,
  snapshot or manifest changes, and the cluster upgrade procedure is
  unchanged.
* `meta.audited` (#706) is a new file in a metadata data directory; older
  releases ignore it. The record gains `replayed` and `correlation.log_term`
  and the action `audit.gap`, all additions to `audit_version` 1: an older
  `vtopctl audit list` prints an `audit.gap` record as stored, with a warning.
* Bootstrap and membership requests with a request id (#706) are a new admin
  frame, kind 33, carrying the same three operations as kinds 15 to 17,
  which stay. A metadata node that predates it refuses kind 33 as an unknown
  kind before it runs anything, and `vtopctl` sends the older form, once,
  with `note: this metadata node predates request-id membership requests
  (frame 33) ...` on stderr. No Raft entry or snapshot changes, and no
  feature level is involved.
* The audit-tail read (#706) is two new admin frames, kind 34 (request) and 35
  (response), on the metadata admin endpoint. An older metadata node answers
  kind 34 as an unknown kind, and `vtopctl meta audit-tail` says the tier
  predates the read instead of failing obscurely; no other command changes.
  Each entry in the response carries the bytes the snapshot stores for it,
  each with its own length, so an entry a newer release writes is skipped
  and named, not misread. No Raft entry or snapshot changes.
* A backup of the metadata is two new admin frames, kind 36 (request) and 37
  (response). An older metadata node refuses kind 36 as an unknown kind and
  writes nothing; `vtopctl` asks the other members, and if all of them are older
  says that the tier has to be upgraded. No Raft entry, snapshot or feature level
  is involved.
* The membership intent (#706) is feature level 10: a new subject of the
  kind-40 entry (tag 2), a new outcome of the tail entry (3, recorded) and a
  new admin-record parameter (`intent_log_index`). Nothing is written until
  an operator raises the level, and the raise waits for every metadata member
  to implement it; a voter that predates it refuses the entry as a newer
  format, and an older `vtopctl meta audit-tail` names an intent entry on
  stderr as a newer release's and leaves it out. The raise is one-way: a
  metadata node on a release before level 10 refuses the raised directory at
  open ("... downgrade is not supported") and changes nothing.
* An older engine or node writes no audit records: in a mixed fleet the trail
  is only as complete as its least-upgraded node.
* An older release opening an upgraded SQLite file or PostgreSQL database
  ignores the table. Downgrade stays unsupported; the table is left in place.

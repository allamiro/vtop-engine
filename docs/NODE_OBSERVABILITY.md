# Node operational surface

Every long-running VTOP process — the archive engine (`vtopctl run`) and the
cluster nodes (`vtop-node meta`, `vtop-node data`) — exposes the same three HTTP
endpoints and the same log encoding. This document is the contract: what is
served, what each metric means, and what `/readyz` is allowed to claim.

Tracked by [#224](https://github.com/allamiro/vtop-engine/issues/224); the
nodes it applies to come from [#215](https://github.com/allamiro/vtop-engine/issues/215).

## Endpoints

| Path | Meaning |
|---|---|
| `GET /metrics` | Prometheus text format (`version=0.0.4`), `vtop_`-prefixed. |
| `GET /healthz` | Process liveness. Always `200` while the accept loop turns. |
| `GET /readyz` | Readiness level. `200 ready`, or `503 not ready: <reason>`. |

Only `GET` is answered; every other method gets `405` with an `Allow: GET`
header. The endpoint is unauthenticated, so it should not respond to verbs it
does not implement as though it did.

`/healthz` deliberately never consults the node's opinion of itself. A wedged
node must stay up to be inspected, so liveness answers `200` and the difference
from `/readyz` is the diagnostic.

The endpoint is **unauthenticated** (#78). Bind it to loopback or a management
interface, never a public one. It serves 16 connections, at most 8 from one
address. Everything behind one proxy, NAT or port mapping shares 8 connections,
and no key changes that. Each connection has a 10-second deadline, so a client
that can reach the port cannot spawn unbounded work.

The endpoint can be served over TLS (#294 slice 4). In a node config:

```yaml
observability:
  listen: "0.0.0.0:9500"
  tls:
    cert: /etc/vtop/tls/observe/cert.pem
    key: /etc/vtop/tls/observe/key.pem
    # client_ca: /etc/vtop/tls/observe/scrapers-ca.pem   # set → mutual TLS
```

Server-only TLS keeps kubelet probes working (`scheme: HTTPS`; the kubelet does
not verify the certificate) and lets Prometheus verify the endpoint against its
CA. `client_ca` makes the endpoint mutual: only a scraper presenting a
certificate under that CA is served, and a kubelet probe — which presents none
— is refused at the handshake, so pair it with an exec probe or leave it off.
The engine's env-configured endpoint takes the same three as
`VTOP_METRICS_TLS_CERT`, `VTOP_METRICS_TLS_KEY` and `VTOP_METRICS_TLS_CLIENT_CA`;
half a pair disables the endpoint rather than serving it plaintext. The
transport is the one configured, never negotiated: a plaintext probe against a
TLS endpoint is closed at the handshake, not answered.

A renewed certificate is taken over without a restart if the `cert` file also has
the certificate of the CA that signed it. A client CA is enough only if it is that
same CA. [The certificate of a metrics endpoint](deploy/cluster-plane.md#the-certificate-of-a-metrics-endpoint)
has the details.

### Enabling it

The engine is opt-in through the environment, because a single-binary lab
should not open a port nobody asked for:

```bash
VTOP_METRICS_ADDR=127.0.0.1:9090 vtopctl run --config config.yaml
```

Cluster nodes name the address in their config, and a configured address that
cannot bind is a **fatal** startup error — a node that silently came up
unscrapeable would pass its own health gate while being invisible to the one
thing meant to watch it:

```yaml
observability:
  listen: "127.0.0.1:9500"
```

Omitting the `observability` block keeps a node exactly as it was before #224,
so every existing config file stays valid.

## Readiness semantics per role

Readiness is a **level with a reason**, not a one-shot startup marker. The
reason is served in the body so a failing health gate names what to look at.

| Role | Ready when | Notably NOT gated on |
|---|---|---|
| `meta` | Raft store opened; peer and admin listeners bound. | Having a leader. A fresh cluster has no leader until the admin `init` RPC lands, and that RPC arrives over the very endpoint being gated — requiring leadership would deadlock bringup. Leadership is published as `vtop_meta_raft_state{state="leader"}` instead, where it is alertable without being a startup precondition. |
| `data` leader / standalone | Segment opened, native listener bound, **and this process still holds the live lease** — the metadata epoch equals the epoch it was granted. | Follower connectivity. A scenario may deliberately start a leader against a dead follower. |
| `data` follower | Segment opened and replica listener bound. | — |

The lease condition is the one that earns the split: a leaseholder that
metadata has fenced keeps its process healthy and its listener bound, but must
stop advertising itself as ready, because every write sent to it from that
moment on is one it is obliged to refuse.

Note that the test is ownership, not existence. After a lease *steal* the
metadata lease is very much alive — for the new holder. Reporting "a lease is
active" there would tell an operator this node can take writes at the exact
moment it began rejecting them, so both `/readyz` and `broker_lease_active`
require the metadata epoch to equal the epoch this broker was granted.

The same holds for a lease that was not renewed in time. The leader refuses from
shortly before its lease ends
([when](deploy/cluster-plane.md#when-a-lease-is-not-renewed-in-time)), and both say so from that moment
on, without a delay. If the renewal still comes through, both go back. The node
does not wait before it reports not ready; the threshold of the probe does that.

## Metric catalogue

All names carry the `vtop_` prefix. Labels are closed sets: `role`, `state`,
`reason`, and `scope` are enums; `topic`/`range` are bounded by the ranges a
process hosts and `peer`/`follower` by cluster membership. Offsets, request ids,
and paths are never labels — they belong in logs.

Metrics are collected at scrape time from live process state. There is no
sampling task, so a panel cannot show a value the node stopped believing
minutes ago. The one consequence worth knowing: offsets and the fencing view are
read through non-blocking accessors, so if the append path holds its state lock
across an fsync the gauge simply does not advance that scrape. **A frozen offset
gauge is the honest signal that writes have stalled**, not a broken exporter.
The alternative — blocking — would park a runtime worker behind the stalling
disk and take the endpoint down under exactly the failure it exists to diagnose.

Counters are exported as the broker's own running total rather than mirrored
into a Prometheus counter by delta. Mirroring is racy: concurrent scrapes can
each add the same delta and leave the export permanently above its source.

### Every node

| Metric | Type | Meaning |
|---|---|---|
| `vtop_node_info{role,node_id}` | gauge | Always 1; identifies the process. |
| `vtop_listener_connections_refused_total{plane,reason}` | counter | Connections a capped listener closed (#732). `plane`: `meta_peer` (`max_peer_connections`, default 256) and `meta_admin` (`max_admin_connections`, default 1024) on a metadata node, `replica` (`max_replica_connections`, default 256) on a data node that serves the replica plane. `reason`: `capacity`, closed at accept because the cap was reached (open connections are not touched); `handshake_timeout`, closed because it sent no first request within 10 s of accept, so a silent socket cannot keep its slot; `idle_timeout`, on the two metadata listeners, closed because it sent no further request, or did not take its answer, for 60 s (the `replica` listener has no such limit, so its series stays 0). A rate-limited WARN names the peer and the key. |
| `vtop_listener_connections_failed_total{plane}` | counter | Connections of the same listeners that ended on a fault of this node (a panic in the task that served them). Only that connection is closed, and a rate-limited WARN names its peer. Expected to stay 0: report it if it does not. |
| `vtop_tls_certificate_not_after_timestamp_seconds{plane,part}` | gauge | When the TLS certificate this process has loaded ends, in Unix seconds (#727). `plane`: `meta_peer`, `meta_admin`, `lease_admin` (a data node's calls to metadata), `replica`, `native`, `metrics`. `part`: `cert`, the certificate it shows, with its chain; `ca`, the CA certificates it accepts others by. The first end counts, in a file and among everything the process has loaded for the plane. So a renewed file changes this only when the process shows it: within a minute if it is taken over, otherwise after a restart (`vtop_tls_certificate_reloads_total`). A plane without TLS has no series. From 14 days before the end a WARN names the file and the date, at the start and once a day. `VtopCertificateEndsSoon` and `VtopCertificateEnding` fire on it. |
| `vtop_tls_certificate_reloads_total{plane,result}` | counter | What came of looking at a plane's TLS files, which a node does once a minute (#727). Nothing is counted while they are what it has loaded. `result`: `renewed`, the plane shows a new certificate from now on, once for each; `waits_for_restart`, a change that only a start takes: a certificate of another CA, with other names, for fewer uses, with another kind of key or without its intermediate CA, one whose CA the node cannot tell, as of a [metrics endpoint](deploy/cluster-plane.md#the-certificate-of-a-metrics-endpoint) without it, a changed `ca` or client CA file, or a file that still has the old certificate after a copy of it was renewed elsewhere; `failed`, the files cannot be read or used. The last two count every minute that it stays so, and a WARN has the reason and what to do before a restart, at once and then every hour. A read that hangs is not counted: a WARN names the files. `plane` as above. [Which certificates are taken over](deploy/cluster-plane.md#renew-the-certificates-in-time). |
| `vtop_metrics_connections_failed_total` | counter | Connections of the metrics endpoint that ended on a fault of this process and got no answer. The endpoint goes on, and a WARN at powers of two names the peer. Expected to stay 0: report it if it does not. |
| `vtop_meta_client_voter_changes_total{reason}` | counter | Times a metadata client of this process went to another metadata voter, by why it left the one before (#727). Every data node has several clients (the lease agent, a follower's lease watcher, the replica-set watch, the version report, the Kafka offset store), so one bad voter counts once for each. `reason`: `not_leader`, normal after an election and at start, when the configured `admin_endpoint` is not the leader; `unreachable`, no connection; `no_answer`, connected or not, but no answer within a fifth of `renew_interval_ms`, at most a second; `error`, the voter answered with an error: to a lease request or another change, only that its Raft core stopped or that it has no quorum; to a read, any error but a refused certificate, and also that it runs an older release that does not know the read, when another voter then answered it. The log line has the voter's own words in `detail`. One log line per change names both addresses. An increase in anything but `not_leader` means the voter named in `from` needs a look; the node itself went on working. Stays 0 on a process without a `lease` block. |

### Metadata nodes

| Metric | Type | Meaning |
|---|---|---|
| `vtop_meta_raft_running` | gauge | 0 once a fatal error stopped the Raft core (a failed write to its data directory, a full disk above all). The node then ends its process with an error that names the cause (#727), so a scrape sees 0 for a moment at most: on a co-located node, while its data role drains. On v0.12.2 and older the process stays up at 0 and still answers `/healthz`. `VtopMetaRaftStopped` pages on it. |
| `vtop_meta_raft_term` | gauge | Current Raft term. |
| `vtop_meta_raft_state{state}` | gauge | One-hot across `learner\|follower\|candidate\|leader\|shutdown`, so `sum by (state)` counts leaders across a cluster directly. |
| `vtop_meta_raft_leader_id` | gauge | Believed leader; `-1` when none is known. |
| `vtop_meta_raft_last_log_index` | gauge | Last local log index, in the 1-based VTOP index space `vtopctl meta status` prints. |
| `vtop_meta_raft_last_applied_index` | gauge | Last index applied to the metadata state machine. |
| `vtop_meta_raft_snapshot_index` | gauge | Last index in the newest local snapshot. |
| `vtop_meta_raft_purged_index` | gauge | Last purged index, inclusive. |
| `vtop_meta_raft_voters` / `_learners` | gauge | Committed membership sizes — the numbers a 3→5 growth scenario asserts against. |
| `vtop_meta_raft_millis_since_quorum_ack` | gauge | Milliseconds since a quorum acknowledged this leader; `-1` when not leading. **A climbing value on a self-declared leader is the signature of a partition** — it is what separates "isolated" from "slow". `VtopMetaLeaderWithoutQuorum` fires above 10 seconds. |
| `vtop_meta_raft_peer_matched_index{peer}` | gauge | Highest index each peer acknowledged, or `-1` for a peer that has acknowledged nothing. Leader only. |
| `vtop_meta_raft_peer_lag_entries{peer}` | gauge | Entries each peer trails the leader by; `-1` when the peer has never acknowledged, since its lag is unknown rather than total. |
| `vtop_meta_state_records` | gauge | Records in this node's applied metadata state, all kinds together (#727). Every metadata node holds the whole state in memory and writes it into every snapshot, and exports its own count. Absent until it has been read once; a busy state machine leaves the last value standing. `VtopMetaStateGrowing` watches it. |
| `vtop_meta_snapshot_bytes` | gauge | Size of the newest metadata snapshot file on this node; 0 before the first. A snapshot may hold at most 512 MiB, and 256 MiB in releases before v0.12.17. `VtopMetaSnapshotLarge` pages over 128 MiB. |
| `vtop_meta_group_refusals_total{what}` | counter | What this node refused as metadata leader because its newest snapshot is large: a new consumer group above 192 MiB (`what="group"`), and above 224 MiB a new member or position of a known one (`what="position"`). Both are there from the first scrape. The client is answered INVALID_GROUP_ID; a commit that replaces a position is not refused, unless another member of the group stored it (above 224 MiB; a gateway always uses the same member). `VtopMetaGroupsRefused` watches it. |
| `vtop_meta_group_cursor_offset{topic,range,group}` | gauge | Next offset each consumer group will read on each range, from this node's applied state (#571). `topic` is the name and `range` the UUID, as on the data nodes, so lag and time to eviction are PromQL joins against `vtop_broker_log_start_offset`. Only the metadata leader exports it (a follower's copy can stand above a cursor committed backwards); the others export none. A busy state machine leaves the last values standing; a removed cursor disappears. `group` is the group name, or its UUID when the group record is gone. |
| `vtop_meta_group_cursor_series_truncated` | gauge | 1 when some cursors were not exported: more than the 10,000-series bound exist, or an offset is beyond what a gauge carries. A cursor whose topic has been deleted is not exported either, and does NOT set it: there is no log left for it to lag behind, and it would hold the flag at 1 after every topic deletion. |

Absent values report `-1`, never `0`: a Raft node with no log has no last
index, and `0` is a real value in the neighbouring series. The same rule covers
a freshly added learner that has replied to nothing — reporting `0` there would
render "no contact at all" as real replication progress.

Per-peer series are cleared when a node stops leading, so a demoted node does
not keep publishing the follower lag it saw at the instant of the failover.

### Data-plane nodes

| Metric | Type | Meaning |
|---|---|---|
| `vtop_broker_local_committed_offset{topic,range}` | gauge | This replica's durable commit boundary. |
| `vtop_broker_next_offset{topic,range}` | gauge | Next offset to assign, including records not yet durable. |
| `vtop_broker_cluster_committed_offset{topic,range}` | gauge | Quorum-committed HWM; fetch never exposes above it. |
| `vtop_broker_held_fencing_epoch{topic,range}` | gauge | Epoch this process was granted as leaseholder. |
| `vtop_broker_meta_fencing_epoch{topic,range}` | gauge | Latest metadata-committed epoch observed. |
| `vtop_broker_requests_refused_past_lease_deadline_total{topic,range}` | counter | Produces and fetches this node's broker refused as the leader because its lease was not renewed in time (#727). Leaders with a lease, and candidates; exported at zero from the first scrape. A healthy cluster counts none. Fetches and lists of offsets that the Kafka gateway refuses by itself are in `vtop_kafka_requests_refused_total`. |
| `vtop_broker_lease_active{topic,range}` | gauge | 1 while *this* broker holds the live lease (metadata epoch equals its granted epoch) and may serve, 0 once fenced or stolen, and while the lease was not renewed in time. `VtopRangeWithoutLeader` pages when no replica of a range reports 1 (#727). |
| `vtop_broker_boundary_pending{topic,range}` | gauge | 1 while a new leader may not show all it holds yet (leader only). On a v2 range its epoch's marker is not on a majority, and every read is refused. On a v1 range a leader in between may hold another record at the same offset (#727): reads are served up to `vtop_broker_cluster_committed_offset` and refused from there, and a new record on the range ends it. `/readyz` stays 200 in that case, so that the record can reach the node. `VtopPromotionBoundaryStuck` fires after 2 minutes. |
| `vtop_broker_follower_durable_offset{follower}` | gauge | Per-follower acknowledged offset (leader only). |
| `vtop_broker_follower_below_catch_up_horizon{follower}` | gauge | 1 while the follower is durable only below the leader's log start, so the leader cannot catch it up from its log and it needs a rebuild (leader only, #881). `VtopFollowerBelowCatchUpHorizon` fires after 5 minutes. |
| `vtop_broker_follower_behind_confirmed{follower}` | gauge | 1 while the follower holds fewer records than it confirmed to this leader: its disk went back to an older copy, or was replaced (leader only, from v0.14.0). The leader sends it the records again, and it is 0 once they are all there, or when the lease is granted anew. See [A replica's disk was lost or replaced](operate/lost-replica-disk.md). |
| `vtop_broker_follower_lag_records{follower}` | gauge | Records each follower trails the leader by. `VtopFollowerLagGrowing` fires when it keeps growing for about 20 minutes. |
| `vtop_broker_follower_connected{follower}` | gauge | 1 while a live replication stream exists. `follower` is the node UUID. The five `follower_*` series here are exported by the node that leads, whether it was rendered as the leader or is a candidate holding the lease. A candidate drops them when it stops leading, so a former leader does not keep reporting streams it no longer has. `VtopRangeShortOfReplicas` pages on it (#727). |
| `vtop_broker_campaign_withheld{topic,range}` | gauge | 1 while the range's lease is free and this node is not campaigning for it, because its last attempt to lead was refused or failed (#727), or, from v0.13.0, because too few replicas answer or can say which epochs were used, or, from v0.13.4, because it gave the range up when it found that another replica holds acknowledged records it lacks. The log line "this replica is not campaigning" gives the reason, and the time to its next attempt if it waits for one. It asks the replicas again on every poll meanwhile, and attempts at once when their answers let it lead; with nothing to go on it attempts after 5 minutes, and then ever more rarely, at least once an hour. After it gave the range up it waits 5 minutes at most, and less if it gets the records. Unlike `vtop_broker_promotion_refusals_total`, it also covers a node whose replica set is not the recorded one. |
| `vtop_broker_epochs_not_used_total{topic,range}` | counter | Epochs that metadata granted this node and it did not lead under, because replicas of the range knew them already (from v0.13.0). It rises once in a new range whose replicas are configured with `fencing_epoch: 1`. Otherwise metadata was most likely restored from an older copy, and [what such a copy no longer knows](operate/backup-and-recovery.md#what-an-older-copy-no-longer-knows) applies. |
| `vtop_broker_metadata_behind{topic,range}` | gauge | 1 while this node, or a replica it asked, has a higher fencing epoch for the range than metadata has (from v0.14.0). That is a sign of metadata that was put back from an older copy. A wrong metadata address, or a `fencing_epoch` that is set too high, looks the same. The node does not follow that metadata: until an operator names it, it takes no writes of the range, gives no vote and does not ask to lead. If it is the leader, it stops serving and does not renew its lease, and the range has no leader. If another node leads and has not found it, the range goes on ([VtopMetadataBehind](operate/runbooks.md#vtopmetadatabehind)). Every node with a `lease` block exports it, a follower too. A node without one reads no metadata and does not. It goes back to 0 when metadata has passed every higher epoch the node knows. An epoch that it knows only from another replica counts until no replica names it any more. The label says which node noticed, and not which one has the higher epoch: that is in `named_by` in its log. 0 means that this node saw nothing of the kind, not that metadata is complete |
| `vtop_broker_replica_set_mismatch{topic,range}` | gauge | 1 while this node's configured replica set is not the one metadata recorded for the range, so this node cannot lead it (#727). Read every 30 seconds in every role, so it also shows on a replica that follows a healthy leader. A node with `role: follower` knows only itself: 1 means the recorded set leaves it out. 0 also while no set was ever recorded. No series before the first answer from metadata, nor on a node without a `lease` block; afterwards, while metadata does not answer this node, the last answer stands. It can then be out of date, because the set can be changed while only this node is cut off; a WARN line "could not be read" says so after 5 minutes. The log lists the members that are only in one of the two sets. `VtopReplicaSetMismatch` fires after an hour. |
| `vtop_broker_epoch_history_broken{topic,range}` | gauge | 1 while this replica's epoch history is broken and may have a hole: it then answers every fence with no history and gets no replication session until `vtopctl node repair`. Exported by leaders, followers and candidates; the `VtopEpochHistoryBroken` alert pages on it (#881). |
| `vtop_broker_epoch_history_write_pending{topic,range}` | gauge | 1 while the disk refuses a write to this replica's epoch history (a full disk, say): the replica takes no record, gives no vote and cannot lead until the write succeeds, and retries it about once a second. It needs space, not a repair. Same roles; the `VtopEpochHistoryWritePending` alert pages after 5 minutes (#727). |
| `vtop_broker_journal_fill_ratio{topic,range,journal}` | gauge | How full a journal of this replica is, from 0 to 1 (#727). `epoch_history`: an entry for every change of leader, 4,096 at most; at 1 the next one marks the history broken. `producer_epochs`: the producers whose entry is still needed, 1,198,372 at most (64 MiB); at 1 new producers are refused. Nothing shortens the first. The second shortens itself from 4,096 entries on, so it rises and falls. The replicas of a range fill up together. Leaders, followers and candidates; `VtopJournalNearlyFull` fires above 0.75. |
| `vtop_broker_log_failing{topic,range,operation}` | gauge | 1 while this replica's storage refuses an operation on the range's log (#727). `append`: a write; back to 0 with the next record that is written. `read`: a read, on the node that leads only; back to 0 when the same read works again or retention has removed those records. `producer_epoch`: the record of a new producer epoch, without which new producers are refused before the log is asked. `leader_history` (from v0.13.0): the file `fencing-epochs.leader` was damaged when the node opened the range; back to 0 when the leader has written it anew, which it does when it connects. Only storage errors count, not a request that is too large or out of sequence. A leader keeps its lease meanwhile, so `vtop_broker_lease_active` stays 1. Leaders, followers and candidates; `VtopRangeLogFailing` pages after a minute. |
| `vtop_broker_follower_online{topic,range}` | gauge | Follower's own view of whether it accepts appends. |
| `vtop_broker_replica_writes_refused_total{topic,range,reason}` | counter | Replicated writes (appends, high-water marks, fences) this replica refused (R8, #727). `reason`: `not_lease_holder`, from a member of the replica set at an epoch metadata granted to another node. Followers and candidates; exported at zero from the first scrape, and a candidate's count survives its role changes. A healthy cluster never counts one: a non-zero value is a node writing without the lease (a stale or misconfigured role) or one whose replica certificate's CN is not its node UUID. A rate-limited WARN names the sender and the holder, and the sender's own log repeats the refusal. `lease_view_inactive`: an append or a high-water mark at the right epoch, refused because this replica's view of the range's lease was not active: it had not read the lease yet or could not read it from metadata, the lease had ended, or metadata no longer had the range. One failed read can count a few. On a range nobody has written to since its last change of leader, the leader sends its mark again every 10 seconds, so the count rises by about one in 10 seconds for as long as the view is not active. If it keeps rising, this replica does not reach the metadata nodes and acknowledges nothing, and the loss of one more replica can stop the range. The replica's log says since when, and says so when it ends; the leader's log names the replica and the records. A count that stands still does not prove that this replica takes writes again: only refusals at the epoch it holds are counted, so one that has also missed a change of leader refuses everything uncounted. The leader's log shows that once it has lasted 10 seconds. An alert or a sum over this metric needs the `reason` label: `VtopWriteWithoutLease` (page) fires on the first, `VtopReplicaLeaseUnread` (ticket) on the second once it has gone on for 15 minutes. |
| `vtop_broker_retention_retained_bytes{topic,range}` | gauge | Content bytes the range holds after the latest retention pass (#561). Absent while retention is disabled or before the first pass. Every role exports it under the same name. |
| `vtop_broker_retention_producer_state_bytes{topic,range}` | gauge | Bytes of the producer sidecars beside those segments, which count toward the bound too (#727). A sidecar whose size cannot be read counts as 0 until it can be; the log names it once. See [what a range takes on disk](NATIVE_BROKER_ARCHITECTURE.md#what-a-range-takes-on-disk). |
| `vtop_broker_retention_bound_bytes{topic,range}` | gauge | The range's retention bound. |
| `vtop_broker_retention_blocked{topic,range,reason}` | gauge | 1 while the latest pass ended above the bound. `committed_floor`: the oldest segment holds records a follower or the quorum mark has not passed, so disk grows until replication catches up. `active_segment`: the bound is smaller than one segment. `producer_state`: the records fit the bound and the producer sidecars beside them do not; records are not reclaimed below half the bound for that, so raise the bound or use larger segments. A range near that point can go over its bound for a moment at every roll; the log names it once. A pass that reclaims nothing used to look the same as a range under its bound. `VtopRetentionBlocked` fires after 15 minutes. |
| `vtop_broker_retention_last_pass_failed{topic,range}` | gauge | 1 while the latest pass failed outright (retried after the next append, and every 10 seconds while the producer epoch journal is 70% full or more; the log repeats the error every 5 minutes at most). `VtopRetentionFailing` fires after 10 minutes. |
| `vtop_broker_log_start_offset{topic,range}` | gauge | First offset the replica still holds; retention moves it. A consumer below it is told `OffsetOutOfRange` (#571). Removed while a candidate has no role installed. |
| `vtop_broker_produce_phase_seconds_total{phase}` | counter | Time produce flushes spent in each phase (#752): `local_fsync` (the leader's append and fsync, under the broker's locks), `replicate` (the replica round, until a quorum acked or it gave up), `commit` (the lease re-check, the high-water mark advance and its propagation to followers). One flush is one admitted request, or one group with group commit on, so a mean per flush divides by the produce requests answered (`vtop_broker_requests_total{kind="produce"}`, less those refused before the append) or by `vtop_broker_group_commits_total`. A standalone `LocalFsync` produce spends nothing in the other two. |
| `vtop_broker_group_commit_enabled` | gauge | 1 when concurrent produce requests on the range share one fsync and one replication round (group commit), 0 when each has its own. The `group_commit_*` series below exist only while it is 1. |
| `vtop_broker_group_commits_total` | counter | Commit groups sealed and flushed. |
| `vtop_broker_group_commit_requests_total` | counter | Produce requests folded into groups; divided by `commits_total`, the mean group size. |
| `vtop_broker_group_commit_records_total` / `_bytes_total` | counter | Volume folded into groups. |
| `vtop_broker_group_commit_sync_nanoseconds_total` | counter | Time spent flushing groups: the local fsync, the replication round and the commit **together**, not the fsync alone. Divided by `commits_total` it is the mean barrier per group; `vtop_broker_produce_phase_seconds_total` splits it. |
| `vtop_broker_group_commit_queue_wait_nanoseconds_total` | counter | For each group, how long its longest-waiting request waited to join, summed over groups: one wait per group, not a sum over requests. |
| `vtop_broker_group_commit_last_batch_records` / `_bytes` | gauge | Size of the most recent group. |
| `vtop_broker_group_commit_overloaded_total` | counter | Produce requests answered `Overloaded` (retryable, nothing appended) because `group_commit.max_pending_requests` requests were already queued. A rate above zero means the range receives more than one barrier can drain; the node also logs a rate-limited WARN. |
| `vtop_broker_group_commit_overlapped_total` | counter | Groups sealed while the previous group was still in its replication round, so their local append and fsync ran during it (#752). The replication rounds themselves still run one at a time, in offset order, and at most two groups are in flight. Zero when one producer writes the range and has one request in the broker at a time. With `kafka.max_in_flight_produce` at 1 that is so for every Kafka producer; above 1 an idempotent one that sends ahead can have more. Divided by `commits_total`, the share of groups that overlapped. |
| `vtop_broker_group_commit_split_groups_total` | counter | Groups the log refused as a whole for something one member caused (a sequence, fencing or size refusal) and re-ran request by request, so only that member failed (#752). A steady rate means a client keeps sending a request the log refuses. |
| `vtop_broker_requests_total{kind,outcome}` | counter | Requests answered, by kind (`produce`, `fetch`, `commit_cursor`, `fetch_cursor`, `replica_append`, `other`) and whether the broker served or refused. A refusal is often the system working — a fencing rejection is correct behaviour — so it is counted apart from a success rather than folded into one error rate. |
| `vtop_broker_request_duration_seconds{kind}` | histogram | Time the broker held a request. **Measured around its own work, not the socket write**, so a slow consumer's TCP backpressure cannot be mistaken for a slow log. Buckets run 50µs–1s, dense where an fsync and a quorum round-trip live. |
| `vtop_broker_produced_records_total` / `_bytes_total` | counter | Volume accepted by *successful* produce requests; a refused append is not throughput. |
| `vtop_broker_fetched_records_total` / `_bytes_total` | counter | Volume returned by successful fetch requests. |
| `vtop_broker_sessions_active{role}` | gauge | Authenticated sessions open now, by role. |
| `vtop_broker_sessions_accepted_total{role}` | counter | Sessions that completed authorization and negotiation. |
| `vtop_broker_sessions_refused_total{reason}` | counter | Connections that never became sessions: `capacity`, `unauthorized`, `handshake`. |
| `vtop_broker_sessions_failed_total` | counter | Native sessions that ended on a fault of this node. Only that session is closed, and a rate-limited WARN names its peer. Expected to stay 0: report it if it does not. |
| `vtop_broker_memory_used_bytes{scope}` | gauge | Bytes charged to each budget ledger (`process`, `shard`, `fetch_queue`, `replica`). |
| `vtop_broker_memory_queue_depth` | gauge | Admissions blocked waiting for budget. |
| `vtop_broker_memory_rejections_total{reason}` | counter | Admissions refused, by which ledger refused (#187). |
| `vtop_broker_backpressure_nanoseconds_total` / `_events_total` | counter | Time and count spent waiting on admission. |

### Recovery integrity

The differentiator neither Kafka nor Northguard exposes: recovery health is
alertable, not just throughput. (These are segment-recovery counters; metrics
for archive-path verification status — strong vs backend-limited per
[VTOP_PROTOCOL_DRAFT.md §17](VTOP_PROTOCOL_DRAFT.md#17-verification-semantics)
— are follow-up work.)

| Metric | Type | Meaning |
|---|---|---|
| `vtop_broker_segment_recovered` | gauge | 1 when this process re-opened an existing segment, 0 when it created a fresh one — so an all-zero recovery report cannot be mistaken for a clean recovery. |
| `vtop_broker_segment_recovery_truncated_bytes` | gauge | Bytes discarded past the durable boundary at open. Non-zero after a crash is expected and benign; **non-zero on every restart means the fsync story is wrong**. |
| `vtop_broker_segment_recovery_recovered_bytes` / `_records` | gauge | What recovery accepted as durable. |

## `vtopctl node status`

Admin parity with `vtopctl meta status`. That command reports what the metadata
group believes; this one reports where each replica's disk has actually got to,
asked over the replication plane rather than the observability endpoint.

That distinction is the point. `/metrics` is the right shape for dashboards and
alerts, but it requires every node to be scraped and healthy enough to serve
HTTP. `node status` still answers when the endpoint is unreachable or was never
configured.

```bash
vtopctl node status --config node-client.yaml          # human-readable
vtopctl node status --config node-client.yaml --json   # machine-readable
```

```yaml
range:
  topic: telemetry
  topic_epoch: 1
  range_id: 8b1f...-...
  range_generation: 0
ca_cert: /etc/vtop/pki/ca.pem
# The operator certificate's CN must be a UUID — see the note below.
client_cert: /etc/vtop/pki/operator.pem
client_key: /etc/vtop/pki/operator.key
replicas:
  - node_uuid: 3f2a...-...     # must equal the replica certificate's CN
    addr: "10.0.0.11:9300"
    server_name: replica-1
    role: leader               # optional; defaults to follower
  - node_uuid: 7c4e...-...
    addr: "10.0.0.12:9300"
    server_name: replica-2
```

Behaviour worth knowing:

* **Lag is measured against the declared leader**, whose commit boundary defines
  the range. With no leader declared — or with the leader unreachable — the
  furthest-ahead replica becomes the reference and the output *says so*, because
  "lag against the furthest-ahead replica" is a weaker claim and must not be
  mistaken for the stronger one.
* **Unreachable replicas are reported, not omitted.** A partial picture is what
  an operator needs mid-incident. The exit code is non-zero when any replica
  failed to answer, so a script cannot read "two of three replicas" as success.
* Each replica's certificate CN is checked against the configured `node_uuid`,
  so a reused address cannot quietly answer for a different node.
* **The operator certificate's own CN must be a UUID.** The replication plane
  identifies every peer by a UUID CN and refuses anything else at the transport,
  before a status request is read — so a certificate with a human-readable
  subject makes every replica look unreachable. Issue the operator certificate
  from the same CA with a UUID subject. Widening that to a named operator
  identity is a change to the replication plane's authorization model, not
  something a status command should introduce.
* The **leader answers too**: a leader that names `replica_listen` serves a
  status-only handler, so lag is measured against its boundary. Every write path
  on that handler refuses — it is a replica of its own range, but accepting an
  append there would let another process replicate into a range this one still
  leads.
* If nothing answers there is no reference at all, rather than a reference of
  zero — which would report every replica as perfectly caught up.

## Scraping a live cluster

`docker-compose.observability.yml` scrapes the cluster nodes at the ports the
live-chaos harness binds on the Docker host — **not** compose services, because
there is no `vtop-node` service in the lab compose yet and inventing one here
would produce a scrape config that looks correct and resolves to nothing.

| Target | Port | Derived from |
|---|---|---|
| `vtop-meta-{1,2,3}` | 9501–9503 | `CHAOS_META_METRICS_BASE_PORT` + node id |
| `vtop-data-leader` | 9600 | `CHAOS_DATA_METRICS_BASE_PORT` + 0 |
| `vtop-data-follower-{1,2}` | 9601–9602 | `CHAOS_DATA_METRICS_BASE_PORT` + replica index |

So bringing up the observability stack and then running
`scripts/live-chaos/scenarios/00-bringup.sh` makes every target live, and the
"VTOP Cluster — nodes" dashboard populates. Nodes that are not running report
DOWN in the Alloy UI, which is the honest state rather than a silent gap.

Alloy's compose service maps `host.docker.internal` to the host gateway, so the
same config works on Linux as well as Docker Desktop.

## Structured logs

Both binaries honour `VTOP_LOG_FORMAT=json` (`vtopctl` also accepts `--json`),
emitting `{"level":…}` lines a Loki pipeline can parse without a regex. Logs go
to **stderr** only: stdout carries machine-readable command output and the
live-cluster ready markers the chaos harness parses.

In pretty mode, ANSI colour is emitted only to a real terminal. Writing escape
codes into a container's captured stderr corrupts every downstream parser — a
`level=~"WARN"` filter then matches nothing because the field names are wrapped
in escape sequences.

A panic is one line in the same format, with the target `vtop::panic`. See
[Logs and auditing](operate/logs-and-auditing.md#logs).

## Audit records

A metadata node writes the audit records of the cluster plane (#694): the
admin endpoint's record of every refused request and every operator command,
with the caller's certificate identity, and each replica's record of the
entries it applied, with the log index. A data node leading a range records
the transfers it grants or refuses to `vtopctl node repair`. They go to the
`vtop::audit` log target and, with `VTOP_AUDIT_LOG=/path` set, to an
append-only JSONL file; a set but unwritable path stops `meta`, `data` and
`node` at startup, naming the path. `vtop_audit_events_total{action,outcome}`
and `vtop_audit_write_failures_total{sink}` are on every node's `/metrics`.
A metadata node also exports its applied-record delivery (#706):
`vtop_audit_replayed_total{reason}` (records delivered again after a crash or
a refusing sink, marked `replayed`), `vtop_audit_gaps_total{reason}`
(`audit.gap` records: ranges it could not re-derive) and
`vtop_audit_delivery_lag_entries` (applied entries not yet delivered; above 0
for long means the audit sink is failing). See
[operate/auditing.md](operate/auditing.md).
Read a node's file with `vtopctl audit list --file`; see
[operate/auditing.md](operate/auditing.md).

## OpenTelemetry

`vtop-node` carries the same OpenTelemetry export as the engine (#683), built
in and idle until `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Then its registry,
every metric in the catalogue above, is also sent over OTLP/HTTP every
`OTEL_METRIC_EXPORT_INTERVAL`, with `service.name=vtop-node`. The node opens
no spans of its own yet, so it sends no traces. The exporter's own counters
(`vtop_otel_*`) are on every node's `/metrics` and read 0 with export off. The
variables, the messages and the guarantees (a bounded queue, a 5 s flush at
shutdown, startup refusing an unsupported setting) are in
[observability/README.md](../observability/README.md#opentelemetry).

## What is not here yet

* Proof-verification and evidence-gate counters cover segment recovery.
  Retention is visible (`vtop_broker_retention_*`), but no metric says how far
  tier or retention evidence lags behind sealing.

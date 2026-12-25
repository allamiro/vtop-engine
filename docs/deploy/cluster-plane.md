# Native cluster plane

The cluster plane is VTOP's own replicated log, built alongside the archive
engine and not needed by it. This page runs it as processes you manage; on
Kubernetes, use [Kubernetes with Helm](kubernetes.md). What it is:
[Architecture](../concepts/architecture.md#the-cluster-plane-optional). Its
design is the [native broker architecture](../NATIVE_BROKER_ARCHITECTURE.md).

!!! warning "Prototype"

    Read the known limitations of the release you deploy in the
    [roadmap](../ROADMAP.md) before depending on it.

## Prerequisites

- `vtop-node` and `vtopctl` from the same release.
- Three or five hosts (or ports) for the metadata voters.
- A CA and per-node leaf certificates for each plane, with the CN rules on
  [Kubernetes with Helm](kubernetes.md#tls-secrets).
- A YAML config per node. Every config struct rejects unknown keys, so a
  misspelled key is a startup error. The quickest way to see a complete,
  valid config is to render the chart: `helm template` writes each node's
  config into the ConfigMap. The live-chaos harness,
  [`scripts/live-chaos/lib.sh`](../../scripts/live-chaos/lib.sh), writes and
  starts real three-node clusters and is the reference for hand-written
  configs.

## Steps

1. **Start each node** in its role:

    ```bash
    vtop-node meta --config meta.yaml   # a metadata Raft voter
    vtop-node data --config data.yaml   # a data-plane replica
    vtop-node node --config node.yaml   # both roles in one process
    ```

2. **Bootstrap the metadata group once**, with every listed voter running and
   empty: `vtopctl meta init --members 1,2,3 --config admin.yaml`.

3. **Register topics, ranges and nodes** through `vtopctl meta`
   (`create-topic`, `register-node`, and the rest; `vtopctl meta --help` lists
   them).

!!! warning "A replica must keep its disk"
    The cluster's promise about acknowledged records assumes each replica comes
    back with the storage it had synced. A replica started on a restored disk,
    or on a new one that has been refilled only in part, counts in elections and
    can let a shorter replica win; up to v0.12.2 an empty one does too. If a disk is lost or replaced, do not start the node
    on it: follow [A replica's disk was lost](../operate/lost-replica-disk.md).

### Run every node under a supervisor

A node ends its process when it cannot do its job any more, instead of staying
up and answering with errors. A metadata voter does so when a write to its data
directory fails, on a full disk for example: a closed port sends its clients to
the other voters at once. **Something has to start it again**, or the group
stays one voter short until somebody notices. Kubernetes does this for the
pods of the chart. On plain hosts, use a systemd unit like this one:

```ini
# /etc/systemd/system/vtop-node.service
[Unit]
Description=VTOP cluster node
Wants=network-online.target
After=network-online.target
# Never give up: a full disk may take longer to free than systemd's default
# limit on restarts allows.
StartLimitIntervalSec=0

[Service]
User=vtop
Group=vtop
# meta, data or node, with that role's config.
ExecStart=/usr/local/bin/vtop-node meta --config /etc/vtop/meta.yaml
Restart=always
RestartSec=5
# SIGTERM is an orderly stop; a data node hands its lease back.
TimeoutStopSec=60
LimitNOFILE=65536
# The data_dir in the config must be below this directory.
StateDirectory=vtop
UMask=0077
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

The unit is an example and is not in the packages. Set `TimeoutStopSec` above
the range's lease duration. A supervisor also hides a node that restarts in a
loop, so alert on restarts; the runbook of
[VtopMetaRaftStopped](../operate/runbooks.md#vtopmetaraftstopped) says what to
look for.

A data node does not depend on one metadata voter, provided its `lease` block
lists them all in `admin_peers`. It stays with the voter that served it last. A
voter that refuses the connection, answers that it cannot serve, or names
another leader is passed over at once. One that has not answered after a fifth
of `renew_interval_ms`, at most a second, is still listened to while the next is
asked. Each change of voter is logged with its reason and counted in
`vtop_meta_client_voter_changes_total`.

What that leaves of the lease, in seconds, when voters hang. A rival with the
largest clock difference metadata tolerates can see up to 2 seconds less than
the whole lease; that is taken off already:

| `duration_ms` / `renew_interval_ms` / `poll_interval_ms` | One voter hangs | Two voters hang | A round is lost, the next one succeeds |
|---|---|---|---|
| 15000 / 5000 / 2000 (defaults) | 6.95 | 5.95 | 0.95 |
| 6000 / 2000 / 500 | 2.35 | 1.95 | 0.25 |
| 1000 / 300 / 50 | 0.39 | 0.33 | 0.1 |

The last column follows from the three settings alone and is the same in v0.12.x:
one lost round is what they are checked for at start, and settings that leave
nothing are refused. Before v0.13.0 the first two columns were a lost lease when
the voter that hung was the one the node asked first.

While its lease may still be valid, a node asks again as often as before. A node
that does not hold the lease refuses the leader's writes until it has read who
leads, and again from a read that gets no answer until the next one that does.
So after such a read it looks again sooner: after at most 250 ms, then 500 ms and
1 s, as long as that is shorter than `poll_interval_ms`, each wait shortened at
random by up to half. Then it reads every `poll_interval_ms` as before. At the
default of 2 s that is three reads more for each such node in a whole outage,
however long it lasts. A candidate that finds the lease free in such a look
campaigns when it would have without it.

Once no voter has served it for a whole lease duration it also pauses between
requests, at random up to twice `poll_interval_ms` and at most three seconds. A
lease request that waited so long that metadata would refuse it as too old is
made again with the current time.

`vtopctl meta` uses the same client, with these differences:

- It asks the next voter after one second and gives up on a voter after 10. If a
  command that changes something ends with "may or may not have been applied",
  look at the state before you run it again.
- With `peers` in the client configuration, `vtopctl meta status` can be answered
  by another voter than `endpoint`, with exit code 0. It then prints a note on
  standard error. To check one particular voter, use a configuration without
  `peers`, or compare the `node_id` in the answer.
- It does not send `init`, `add-learner` or `change-membership` to a second voter
  because the first is slow, reports an error, or loses the connection after the
  request was sent: those have no protection of their own against running twice,
  and adding a learner may rightly take long. After a lost connection the command
  ends and says that the change may have started. If one hangs, stop it. In both
  cases look at `vtopctl meta status` before you name another voter as the
  endpoint and send the change again.

The ports the Helm chart uses for each plane:

| Port (chart default) | Plane |
|---|---|
| 9100 | Metadata peer (Raft) |
| 9200 | Metadata admin (`vtopctl meta`) |
| 9300 | Replica plane |
| 9400 | Native produce and fetch |
| 9500 | `/metrics`, `/healthz`, `/readyz` (unauthenticated) |

### Keep the clocks of all nodes in step

Run a time service (NTP or chrony) on every metadata and data node, and alert
when it stops. A lease request carries the time of the node that asks. The
metadata leader refuses it if that time differs from its own by more than one
second. A lease longer than 20 seconds allows a twentieth of the lease instead,
and one shorter than 10 seconds a tenth of it.

- One data node with a wrong clock cannot take or keep a lease. The others can.
- **If the clock of the metadata leader is wrong, no node can.** Every range is
  without a leader one lease later, and each node logs a clock error as if its
  own clock were wrong. If all of them report about the same difference, look at
  the metadata leader (`vtop_meta_raft_state{state="leader"}` is 1 there). Put
  its clock right, or stop that process: another voter then leads.

No acknowledged record is lost by this.

### Renew the certificates in time

A node reads its certificates once, at its start. A file that is renewed on disk
changes nothing until the node is restarted, and nothing warns before a
certificate ends. Metadata requests make a new TLS connection each time, so they
fail as soon as a certificate has ended, and the leases run out after that. If
all certificates were made on one day, they end on one day, and the whole
cluster stops.

- Watch the end date outside VTOP, for example with
  `openssl x509 -enddate -noout -in <cert>`, and renew weeks before it.
- To renew, replace the files and restart one node at a time. Wait until each is
  ready before the next.
- To change the CA, first add the new CA to every node's `ca` file, which can
  hold several, and restart them one by one. Then replace the certificates the
  same way, and remove the old CA last.

### The Kafka gateway

The gateway is a `kafka:` block in a data node's config. A leader, a
standalone node or a candidate may serve it (a static follower may not), and
its listener stays on loopback unless the config sets `any_interface`. The
Helm chart renders it for a replicated range when `data.kafka.enabled` is set
([Helm](../install/helm.md#the-kafka-gateway-on-a-replicated-range)).

| Key | Default | Meaning |
|---|---|---|
| `kafka.brokers` | - | Candidates only, and required there. Every member of `peers` as a Kafka broker, `{ node_uuid, node_id, host, port }`, this node included at its own `kafka.node_id`; the same list on every member. Metadata lists them all and names whichever member holds the lease as the partition's leader, and FindCoordinator names it as the group coordinator, so a client bootstrapped from any member follows a failover with no restart. Ids are unique in 0..=255 and endpoints are distinct. A candidate does not take `kafka.partitions` or `kafka.topics`. |

#### What a Kafka client sees through a failover

On a replicated range every candidate serves the gateway and lists every
member in `kafka.brokers`, so a client that bootstrapped from any one of them
is never told only about a broker that is gone.

| Moment | What the member answers | What the client does |
|---|---|---|
| Steady state | The member holding the lease serves Produce, Fetch and ListOffsets. A member that follows answers each `NOT_LEADER_OR_FOLLOWER`, and its Metadata lists every member and names the lease holder as the partition's leader, at its epoch. | A client that asked a follower is sent to the holder by its next metadata refresh. |
| The holder dies | Its connections reset. Until its lease lapses the survivors still name it as the leader; once it has lapsed they name nobody (`LEADER_NOT_AVAILABLE`) until a survivor takes it. | The client's requests fail and it refreshes metadata from a member it knows. Under `metadata.recovery.strategy=rebootstrap` or `none` alike, it still knows the two survivors. |
| A survivor takes the lease | Its gateway installs a bridge over the broker it just opened. The INFO line `kafka gateway for range ... is now serving at epoch N` says so. The other survivor's Metadata names it. | The next refresh finds the new leader. The client retries what it had not been acknowledged for. |
| A retry | The new leader finds the client's producer in the log it inherited (the identity is derived from the range, the client's producer id and epoch) and acknowledges a batch it already holds with its original offsets. | An idempotent producer sees no error and no duplicate. |

What the operator does: nothing. The failover needs no restart, no config
change and no client change. The client's outage is the lease's lapse, the
election of a survivor, the survivor opening the range at a write quorum
([#750](https://github.com/allamiro/vtop-engine/issues/750)), and one metadata
refresh. Live-chaos scenarios 27 and 28 measure it for librdkafka and for the
JVM client, with `metadata.recovery.strategy` both ways, and 30 and 31 in this
chart's co-located shape: with release binaries and the chart's default lease
(15 s) a producer resumed 12.5 s to 15.9 s after the leader was killed, on one
GitHub-hosted runner (2 vCPUs, every process on one host)
([Kafka clients and a failover](../LIVE_CHAOS_VALIDATION.md#kafka-clients-and-a-failover-751)).
Those ranges were nearly empty. The survivor reads the whole range before it
serves it. From v0.13.0 that adds about 4 s (1 KiB records) to 10 s (100-byte
records) for each GiB the range holds on a 4-vCPU runner, and twice that before
([measured](../LIVE_CHAOS_VALIDATION.md#the-time-grows-with-the-retained-range)).
Set `retention.max_total_bytes` with that in mind.
A leader that stalls past its lease and comes back acknowledges nothing and
refuses by name (scenario 32).

Known limits. An idempotent producer can send 2,147,483,647 records to one
partition in one session. The next ones are refused with `INVALID_RECORD`, and
the application gets them back as failed: a Kafka broker would count on from 0,
the gateway does not. At 10,000 records a second to one partition that is 2.5
days. Restart such a producer before that, or give it a new session.

A group's membership is held in memory by each gateway, so after
a failover the members rejoin; committed offsets are on the metadata plane and
survive. Measured (scenario 33, same conditions): a stock consumer group, the
same process, read on 13.0 s to 14.4 s after the kill from its committed
offset, and the records it had consumed after its last commit came again (41
for a JVM consumer committing every 500 ms; 369 to 1,761 for librdkafka, which
commits every 5 s and reads on through the failover before it rejoins). Size
`auto.commit.interval.ms` for what a consumer may read twice. `kafka.brokers` must name what clients dial: a client that cannot
reach or resolve the host a member advertises cannot follow a failover to it.

How it
compares with Apache Kafka, with every condition, is in the
[Kafka comparison](../benchmarks/kafka-comparison.md) and
[Kafka failover](../benchmarks/kafka-failover.md) reports.

## Verify it works

- `vtopctl meta status --config admin.yaml`: membership and a leader.
- `vtopctl node status --config node-client.yaml`: each replica's committed
  offset and lag.
- `/readyz` on each node's observability address.
- [Live chaos validation](../LIVE_CHAOS_VALIDATION.md) describes the
  scenarios the harness runs, and what they do not prove yet.

## What to monitor

The node metrics and readiness rules are in
[Node endpoints and metrics](../NODE_OBSERVABILITY.md), and the provisioned
cluster alerts on [Metrics and alerts](../operate/monitoring.md#alerts).

## Upgrade notes

Upgrade every node first, then raise the feature level with
`vtopctl meta node-versions` and `vtopctl meta enable-features`. Raising is
permanent; see [Upgrades](../operate/upgrades.md#2-then-raise-the-cluster-feature-level).

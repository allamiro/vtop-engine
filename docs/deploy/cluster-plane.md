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

A node that does not hold the range's lease refuses the leader's writes until it
has read who leads, and again from a read that gets no answer until the next one
that does. So after such a read it looks again sooner than `poll_interval_ms`:
after at most 250 ms, then 500 ms and 1 s, as long as that is shorter, each wait
shortened at random by up to half. Then it reads every `poll_interval_ms` as
before. At the default of 2 s that is three reads more for each such node in a
whole outage, however long it lasts. A candidate that finds the lease free in
such a look campaigns when it would have without it.

The ports the Helm chart uses for each plane:

| Port (chart default) | Plane |
|---|---|
| 9100 | Metadata peer (Raft) |
| 9200 | Metadata admin (`vtopctl meta`) |
| 9300 | Replica plane |
| 9400 | Native produce and fetch |
| 9500 | `/metrics`, `/healthz`, `/readyz` (unauthenticated) |

### After you remove a metadata node

Removing a node from the group does not end its certificate. Do this as well:

1. Stop the removed node, and make sure that nothing starts it again.
2. Delete its private key, with every copy and backup of it.
3. If somebody else may have the key, block the way from that host to the peer
   ports, and change the CA. Add the new CA to every `ca` file, behind the old
   one, and restart the processes one by one. Then replace the certificates, and
   restart again. Then take the old CA out of the files, and restart once more.
   VTOP reads no revocation list: a certificate is good until its end date, or
   until its CA is gone from the `ca` files.
4. Do not give its node number to another node.

### The Kafka gateway

The gateway is a `kafka:` block in a data node's config. A leader, a
standalone node or a candidate may serve it (a static follower may not), and
its listener stays on loopback unless the config sets `any_interface`. The
Helm chart renders it for a replicated range when `data.kafka.enabled` is set
([Helm](../install/helm.md#the-kafka-gateway-on-a-replicated-range)).

| Key | Default | Meaning |
|---|---|---|
| `kafka.brokers` | - | Candidates only, and required there. Every member of `peers` as a Kafka broker, `{ node_uuid, node_id, host, port }`, this node included at its own `kafka.node_id`; the same list on every member. Metadata lists them all and names whichever member holds the lease as the partition's leader, and FindCoordinator names it as the group coordinator, so a client bootstrapped from any member follows a failover with no restart. Ids are unique in 0..=255 and endpoints are distinct. A candidate does not take `kafka.partitions` or `kafka.topics`. |

#### The lowest client versions for a consumer group

| Client | Lowest version | What an older one does |
|---|---|---|
| librdkafka, and what is built on it (kcat and the clients for Python, Go and .NET) | 1.8.0. From 2.0.0 on a consumer also goes on by itself after an outage of the metadata plane | 1.3 to 1.7 read only where the group has a committed offset. A new group reports "Required feature not supported by broker" and reads nothing: these versions ask for the first or the last offset with version 0 of ListOffsets, and the gateway serves 1 to 5. Up to 1.2 a consumer cannot commit either: it sends version 1 of OffsetCommit, and the gateway serves 5 to 7 |
| Java | 2.1.0 | cannot commit, for the same reason |

Ubuntu 22.04 ships librdkafka 1.8.0. Debian 11 (1.6.0) and Ubuntu 20.04 (1.2.1) ship
one that is too old. The lowest versions come from the sources of the clients.

#### What a Kafka client sees through a failover

On a replicated range every candidate serves the gateway and lists every
member in `kafka.brokers`, so a client that bootstrapped from any one of them
is never told only about a broker that is gone.

| Moment | What the member answers | What the client does |
|---|---|---|
| Steady state | The member holding the lease serves Produce, Fetch and ListOffsets. A member that follows answers each `NOT_LEADER_OR_FOLLOWER`, and its Metadata lists every member and names the lease holder as the partition's leader, at its epoch. | A client that asked a follower is sent to the holder by its next metadata refresh. |
| The holder dies | Its connections reset. Until its lease lapses the survivors still name it as the leader; once it has lapsed they name nobody (`LEADER_NOT_AVAILABLE`) until a survivor takes it. | The client's requests fail and it refreshes metadata from a member it knows. Under `metadata.recovery.strategy=rebootstrap` or `none` alike, it still knows the two survivors. |
| A survivor takes the lease | Its gateway installs a bridge over the broker it just opened. The INFO line `kafka gateway for range ... is now serving at epoch N` says so. The other survivor's Metadata names it. | The next refresh finds the new leader. The client retries what it had not been acknowledged for. |
| The holder gives up the range and runs on, for example when metadata does not answer for longer than the lease | A member that waits in JoinGroup or SyncGroup hears `NOT_COORDINATOR` at once. What it asks this node about the group after that, a commit too, is refused with the same code or with `COORDINATOR_NOT_AVAILABLE`. | It looks for the coordinator, pauses, and joins again, until a holder answers. Before v0.12.17 the answer was `REBALANCE_IN_PROGRESS`. A JVM consumer before 2.8 ends on it. librdkafka reports "JoinGroup failed" to the application and joins again. |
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
A leader that stalls past its lease and comes back acknowledges nothing and
refuses by name (scenario 32).

Known limits. A group's membership is held in memory by each gateway, so after
a failover the members rejoin; committed offsets are on the metadata plane and
survive. Measured (scenario 33, same conditions): a stock consumer group, the
same process, read on 13.0 s to 14.4 s after the kill from its committed
offset, and the records it had consumed after its last commit came again (41
for a JVM consumer committing every 500 ms; 369 to 1,761 for librdkafka, which
commits every 5 s and reads on through the failover before it rejoins). Size
`auto.commit.interval.ms` for what a consumer may read twice.

**While the metadata plane does not answer**, the committed offsets cannot be read
or written. A consumer that joins its group in that time waits, and goes on from
its committed offset when metadata answers again. Up to v0.12.16 it did not:
the gateway said so in a way that clients take as final. The JVM client ended with
an exception, and a librdkafka consumer stayed in the group without reading. Such
a consumer has to be restarted. librdkafka before 2.0 still needs that: 1.6 to 1.9
do not ask again after the first answer, and older ones give up after the third
request. The node counts these requests in
`vtop_kafka_requests_refused_total{api="offset_fetch",reason="not_read"}`.

**While the leader's disk does not answer a read**, a consumer gets
`KAFKA_STORAGE_ERROR`, after 5 s at the latest. It asks again and skips nothing.
The node says so in its log, and counts it in
`vtop_kafka_requests_refused_total{api="fetch",reason="not_read"}`. Up to v0.12.16
the JVM consumer ended there with "Unexpected error code 7". So did one at the end
of the log whose `fetch.max.wait.ms` was 5 s or more.
A commit needs a read as well. It is answered `REQUEST_TIMED_OUT` after 5 s at the
latest, and the client commits again.
The node still holds the range, so its Metadata names it as the leader all the time.
A node that no longer holds the range names the one that does.

**A topic on another cluster** (`kafka.topics` with the backend `kafka`): what a
producer sees when that cluster does not answer.

| | A producer with `enable.idempotence`, the default of newer Java clients | A producer without it |
|---|---|---|
| What it is told | `REQUEST_TIMED_OUT`. It sends the batch again | the same |
| The batch had not been sent, because the gateway could not connect | it is stored once. One exception: with several batches in flight and a producer that is new to the gateway or to the other cluster, the connection can come back between two of them. The later one is stored then, and the producer gives the earlier one back as failed | it is stored once. With several batches in flight, a later one can be stored before it |
| The batch was stored, and only the answer was lost | it is stored once: the gateway passes the repeat on with the same producer id and sequence | **it can be stored twice**, and after a later one, as when such a producer writes to that cluster itself |

The producer id that the other cluster knows is only in the gateway's memory. When the
gateway restarts between the two tries, a batch of an idempotent producer can be stored
twice as well. Up to v0.12.16 the answer was `BROKER_NOT_AVAILABLE`: the Java producer
gave the records back to the application as failed, and librdkafka sent them again.

**A lookup by timestamp is not served.** `offsetsForTimes` of the Java consumer ends
in a timeout, not in a refusal.

`kafka.brokers` must name what clients dial: a client that cannot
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

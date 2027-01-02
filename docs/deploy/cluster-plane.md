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
the range's lease duration, and not below 60: a data node plans its stop for up
to 55 seconds, for clients with slow requests or a disk that hangs. A supervisor also hides a node that restarts in a
loop, so alert on restarts; the runbook of
[VtopMetaRaftStopped](../operate/runbooks.md#vtopmetaraftstopped) says what to
look for.

### One process on a data directory

A data node runs one range and has one data directory. From v0.13.0 it locks that
directory (the empty file `data.lock`) before it reads anything there, and keeps the lock
until its process has ended. A metadata node does the same with `meta.lock`. This matters
when a process was paused and not ended: its container was paused, or its program was
stopped with SIGSTOP. If a successor starts on the same directory and the first one goes
on, both write at the end of the same log, and the next start can cut a record that was
acknowledged.

- **A second process** waits up to 10 seconds, changes nothing, and then ends with exit
  code 1 and a line that says `another process holds .../data.lock`. End the first one,
  also if it is paused: `fuser` or `lsof` on that file names it. If the two share a network
  and `observability.listen` is set, the second one ends at once instead, with `bind
  observability endpoint`, because the first one still has that port.
- **After a crash or `kill -9`** the kernel ends the lock with the process, so a restart
  on the same machine does not wait. A process that hangs in a call to the disk cannot end, and keeps the lock.
  Then each start fails after 10 seconds, and the supervisor tries again until the old
  process is gone.
- **`vtopctl node repair`, `vtopctl node reconfigure-range` and `vtop-node seal-active`**
  write to a data directory and take the same lock, so they are refused beside a node.
  `vtopctl meta raise-term` takes `meta.lock` in the same way, and wants it to be there: do not
  delete that file either. Its time says when the node started last.
  Commands that only read, such as `vtopctl segment compare` and `vtopctl node status`, take
  none.
- **Where a lock cannot be taken,** on some network file systems or on a full disk that has
  no `data.lock` yet, the node logs `warning: cannot lock` once and runs without it. On SMB
  it does so also if another process holds the lock, so the lock does not protect there.
- **On NFS, after a machine died,** the file server can keep that machine's lock, and a
  start on another machine fails after 10 seconds, again and again. With NFSv4 the server
  lets go of it when the lease of the dead client is over, 90 seconds by default on a Linux
  server: let the supervisor try again. With NFSv3 it can keep it until that machine is back
  or its locks are cleared on the server.
- **Two machines that mount the same disk are not protected,** unless the file system carries
  locks from one to the other. Do not rely on that. A node that is started on the other
  machine waits for its old lease
  ([below](#when-a-lease-is-not-renewed-in-time)), but that wait does not replace the lock:
  end the old process first.

A backup of the metadata is not a copy of the metadata node's directory:
[take one with `vtopctl meta backup`](../operate/backup-and-recovery.md#take-a-backup-of-the-metadata).

Do not delete `data.lock`: a node that runs would then no longer be protected by it.

A data node does not depend on one metadata voter, provided its `lease` block
lists them all in `admin_peers`. It stays with the voter that served it last. A
voter that refuses the connection, answers that it cannot serve, or names
another leader is passed over at once. One that has not answered after a fifth
of `renew_interval_ms`, at most a second, is still listened to while the next is
asked. Each change of voter is logged with its reason and counted in
`vtop_meta_client_voter_changes_total`. A voter that is not listed is no help: while
it leads, the node cannot take or keep its range, and
[says so once a minute](../operate/troubleshooting.md#a-data-node-has-no-address-for-the-metadata-leader).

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

### When a lease is not renewed in time

**A leader whose lease is not renewed in time stops by itself**, from v0.13.0. It
counts the lease from the moment the renewal was asked for, and refuses from twice
the largest clock difference metadata tolerates before its end: with the defaults
13 s after the last request that was granted. From then on another node may hold
the range. The leader appends nothing, answers no read, deletes nothing and sends
its followers nothing more. One append is excepted: if the time runs out while the
leader's own disk still writes it, the followers get it, and the client is told
that it was not acknowledged. The leader stops also when the rest of the process
stands still, because it looks at the clock itself for each request. It looks at
two, the wall clock and one that cannot be set, and the one that is further on
counts.

This is not a change of leader. If the renewal still comes through, the lease was
given to nobody else, and the leader goes on at the same epoch. So one lost round
and a slow one after it stop the range for a few seconds, as a rule 4 at most with
the defaults; after that the node gives the range up. If metadata has granted a
renewal and only the answer was lost, the leader sees that when it reads the lease
in its next round, and counts from that renewal. Meanwhile:

- `vtop_broker_lease_active` is 0, and `/readyz` says that the lease was not
  renewed in time. The chart takes a pod out of a Service after three refused
  probes in a row, 5 s apart, so a pause of 4 s does not. With
  `failureThreshold: 1`, or a load balancer that acts on one refusal, it does.
- A Kafka client gets `NOT_LEADER_OR_FOLLOWER` for a produce, a fetch and a list of
  offsets, finds no leader in the metadata, and tries again. A fetch gets it only
  after the time the client lets it wait (`fetch.max.wait.ms`), and after half a
  second at the latest, so that consumers do not ask in a tight loop. With
  `fetch.max.wait.ms=0` it gets it at once. The consumer group stays as it is, and
  commits go on.
- A native client gets `Fenced` with `retryable` set. After an append that was
  under way, the record can be in the log all the same: sent again with the same
  sequence, it is stored once.
- A refused request counts in
  `vtop_broker_requests_refused_past_lease_deadline_total`. **No alert covers short
  pauses that keep coming back**: `VtopRangeWithoutLeader` waits for two minutes
  without a leader. Watch that counter if they matter to you.

**If metadata answers nobody, writes to a replicated range stop sooner**, within a
few seconds, in this release and in earlier ones. A follower that cannot read the
lease does not know who leads, and takes no writes until it can, so no write
reaches a majority. They go on within a few seconds after metadata answers again.

A node can also find that it holds a lease and not know for how long, when it was
restarted before metadata had recorded it as the leader. It then refuses until its
first renewal is granted, which it asks for as soon as it has taken the range up.
The members of a consumer group wait as long. If metadata has no leader just then,
the node asks again at most 7 seconds after the last time, with the defaults, until
metadata answers. If the lease has run out by then, it asks for a new one.

A leader that was recorded and is restarted within its lease is not in this
position. It serves nothing under the old epoch, asks the other replicas which epochs
they know, and takes a new one. It does that at once if metadata renewed the old lease
a whole `lease_duration_ms` or more after it had granted it. If not, it renews nothing,
and the range has a leader when the old lease has run out: after about 15 seconds by
default, and a few more if another replica has more records. So a node that crashes
again and again takes one epoch for a lease length, and not one at every start. A node
that was granted a lease and killed before it led does the same if a majority may know
that epoch, and goes on under it if not. The new leader knows from the start how long
its lease runs.

**Where the node cannot tell that its old process is gone, it waits for its old lease as
before,** because a process that was paused may still be there
([One process on a data directory](#one-process-on-a-data-directory)). This holds for any
number of replicas.

It can tell if that process held the lock of the data directory on this machine. So a
leader with the lock writes down which grant it leads under and the boot id of its machine,
in the small file `led-grant` in the data directory. It does that after its first renewal,
and tries again after each later one if it fails. A node that restarts takes a new epoch at
once only if it has the lock too, and that file names the lease that it finds and the boot
id of now. In all other cases it waits:

- The data directory cannot be locked.
- The first start after an upgrade, because an earlier release does not write the file, and
  the first start on a directory from a backup.
- The machine was started again, or the node now runs on another machine that has the same
  disk. That is one wait, and only for what is left of the old lease.
- The system has no boot id. The node reads it from `/proc/sys/kernel/random/boot_id`, which
  only Linux has. Containers on one machine share it, and the lock holds between them.

The file holds no record, and nothing else reads it: if it is lost,
one restart takes longer. A write that fails does not stop the leader. The log says why a
node waits
([Troubleshooting](../operate/troubleshooting.md#a-range-without-a-leader-after-its-node-restarted)).

**A range of one replica always waits for the old lease,** about two lease lengths, as
every range did up to v0.12.x.

A node without an epoch history needs an operator's attestation to lead. If that arrives
while the node still holds a lease from before its restart, it counts from the next epoch
on, and the range can wait up to about two lease lengths for a leader.

What this does not cover:

- A machine that was suspended, or paused by its hypervisor, until its wall clock
  is right again: the other clock can have stood still too. Records that a
  majority acknowledged are safe then as well, because the new leader fenced that
  majority. A read can miss the newest of them.
- An answer that was still in time when it was checked, and leaves the machine
  late.
- Two metadata leaders, one after the other, whose own clocks differ. That
  difference comes on top of the one that is allowed for.
- A `lease_duration_ms` that is changed node by node. The room for clocks that
  differ is worked out from the node's own lease, and a node with a longer one is
  allowed a larger difference: going from 15 to 60 seconds, up to 3 seconds.
- An operator's grant to another node, or a release. They take the lease away at
  once. An old leader whose lease agent stands still goes on until its own time
  is up. A grant by an operator itself never runs out, and neither does an epoch
  from the configuration of a range without a `lease` block.
- A data node of an earlier release does not look at the clock. The above holds
  once every data node of the range is on v0.13.0.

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

If all certificates were made on one day, they end on one day, and the whole
cluster stops.

A node compares its TLS files with what it has loaded once a minute, by content.
**It takes a renewed certificate over without a restart** if whoever accepts the
old one accepts the new one too:

- The same CA has signed both. The node checks the signature, not only the name.
  That CA must be in the `ca` file it has loaded, or behind the certificate in the
  `cert` file.
- The CN is the same, every SAN of the old certificate is still there, and it can
  be used as a server and as a client if the old one could.
- A root CA in the `ca` file that accepts the old certificate accepts the new one
  too. Such a CA can limit the names.
- It has the same kind of key, with the same curve. An RSA key may have another
  length.
- It is valid now, its key fits, and the key file has the
  [permissions](../operate/secrets.md) a start asks for.

New connections show the new certificate, and open ones go on. The log says
`is taken over` with the end date. A connection that resumes an earlier TLS session
shows no certificate, and that works for a day. So a peer that refuses the new one
may be noticed only a day later, or when one side is restarted.

**Everything else waits for a restart.** The node goes on with what it has and logs
a WARN that says `waits for a restart`, at once and then every hour. The line has
every reason and what to do before the restart. Two lines, one of each kind below,
often mean a file from another cluster.

- **Another CA, other CA certificates behind the certificate, or a changed `ca`
  file.** No node can know whom the others trust, so the order below stays in your
  hands. Do not restart before every node and client trusts the CA.
- **Another CN, a SAN less, a name the CA does not allow, not for every use of the
  old one, another kind of key, or an intermediate CA that stood behind the old
  certificate and is missing now.** After a restart the others may refuse this
  node, and no change of a `ca` file helps. Check first that it is the right file:
  each node has a certificate of its own.

If a node uses copies of one certificate in several files, a renewal in one of them
is shown everywhere. A WARN names each file that has another one, with its end date,
because a restart goes by the file. If that is still the old one, replace it too.

Files that cannot be read or used change nothing either, and a WARN has the reason.
If their disk or mount does not answer, a WARN names the files. That holds up
nothing else, not even the files on another disk.

If an intermediate CA signs your certificates, that one is "the same CA". It and
every other CA certificate behind yours in the `cert` file must stay the same, byte
for byte. A renewed intermediate waits for a restart, also under the same root: a
peer may trust only the old intermediate.

The same goes for the metrics endpoints, of a node and of the engine. Theirs often
need one more certificate in the file:
[The certificate of a metrics endpoint](#the-certificate-of-a-metrics-endpoint).

Turning TLS on or off, or a new path in the configuration, needs a restart.

**What warns you.** From 14 days before the end:

- Each process logs a WARN that names the file and the date, at its start and
  then once a day.
- The alert [VtopCertificateEndsSoon](../operate/runbooks.md#vtopcertificateendssoon)
  opens a ticket. At two days
  [VtopCertificateEnding](../operate/runbooks.md#vtopcertificateending) pages.
  Both read `vtop_tls_certificate_not_after_timestamp_seconds`, the end date of
  what each process has loaded.

They cover the TLS files of `vtop-node` and of the engine's metrics endpoint. They
do not cover the certificates of clients: `vtopctl`, producers, consumers,
scrapers, and what the engine uses towards its object store, Kafka and
PostgreSQL. For those, look at the file:
`openssl x509 -enddate -noout -in <cert>`.

**What stops, and in which order.** A certificate is checked when two processes
connect for the first time. A connection that is open is not checked again. A
process that connects again to one it knows can resume the earlier TLS session,
which checks no certificate either. That works for a day after their last
connection, and only while neither of them was restarted.

1. At the end date every connection that does not resume one is refused, with
   `certificate expired` in the message. Metadata nodes never resume: they start
   anew for every message. Once a majority has ended, the group has no working
   leader. A new `vtopctl meta` fails too.
2. No lease can be renewed or taken. Each range stops taking writes when its
   lease runs out, and no other replica can take it over.
3. If only data nodes have ended, nothing may stop at first. Their replication
   streams go on, and so do their calls to the metadata nodes, which resume.
   They stop when one side is restarted, perhaps weeks later, or when a stream
   breaks that was open for more than a day. So give such a node its new files
   before you restart any node it talks to, a metadata node above all.

No acknowledged record is lost by this. An ended CA certificate does not stop
VTOP's own connections: a node goes on accepting what that CA issued. Other
programs may not.

**To renew the certificates:**

1. Make new ones with the same names (CN and SAN) from the same CA.
2. Replace a node's certificate and key together, with the
   [permissions](../operate/secrets.md) they had.
3. Within a minute the log says that the certificate is taken over, and the gauge
   shows the new date. `vtop_tls_certificate_reloads_total` counts what came of
   it: `renewed`, `waits_for_restart` or `failed`. If a node reads the files
   between your two writes, it logs one WARN about the key and takes both over a
   minute later.

**To change the CA**, in this order:

1. Add the new CA to every `ca` file, behind the old one: the file can hold
   several. Do this on every node, and for every client. Restart them one by one.
2. Only then replace the certificates, and restart the nodes one by one again: a
   certificate of another CA is not taken over while a node runs.
3. Remove the old CA from the files last, and restart again.

A certificate of the new CA is refused by every process that has loaded only the
old one. Do not even put one on disk before the first step is done everywhere: a
node that restarts for another reason would show it.

**If they have ended already**, put the new files on every node, and restart
nothing. Certificates of the same CA are taken over within a minute after their
end too. The metadata group then has a leader again, and the replication streams
come back.

**If they have ended and the new ones need a restart**, because another CA signed
them, put the new files on every node first. What to restart first depends on whose
certificates have ended:

- **Those of a majority of the metadata nodes.** No lease can be renewed any
  more. Restart the metadata nodes first: a majority with new certificates has a
  leader again. Then the data nodes.
- **Those of data nodes, while the metadata group works.** Restart the data nodes
  first, and no metadata node before all of them are done. They renew their
  leases in TLS sessions that the metadata nodes remember. A restarted metadata
  node has forgotten them and refuses the ended certificates, and the ranges lose
  their leases. If some metadata nodes have ended too, but no majority, restart
  those after the ended data nodes, one at a time. If no data node has ended,
  restart them at once.

In a co-located cluster (`vtop-node node`, and the chart's default) every process
is both, so each restart renews both roles. There you have no such choice: follow
the three steps for the data nodes below.

Do not restart the data nodes of a range one at a time here. A follower with a
new certificate and a leader with an ended one refuse each other, so the follower
does not catch up while that leader runs:

1. Restart one follower.
2. Restart the leader's node next, without waiting for that follower.
3. The two can talk to each other, and one of them leads. Then restart the rest,
   one at a time, and wait until each has caught up.

The range takes no writes between steps 2 and 3. No acknowledged record is lost.
These steps follow from the code and from tests of its parts. They have not been
rehearsed on a cluster.

On Kubernetes, a changed Secret reaches the pods' files by itself: see
[Renew the TLS Secrets](kubernetes.md#renew-the-tls-secrets).

#### The certificate of a metrics endpoint

The metrics endpoint of a node (`observability.tls`) and of the engine
(`VTOP_METRICS_TLS_CERT`) follows the rules above. One of them is easy to miss: the
process must have loaded **the certificate of the CA that signed the endpoint's
own**. It looks for it in these places:

- **Behind the endpoint's own certificate, in the `cert` file.** Put it there if
  the endpoint has no client CA, and also if its client CA is another one, such as
  a CA only for scrapers.
- **In the `client_ca` file**, if the same CA signed the endpoint's certificate.
- **In the `ca` file of the node itself**, if the endpoint shows the same
  certificate as the node.

If it is in none, nothing proves that the same CA signed the new certificate.
Each renewal then waits for a restart, and the WARN in the log says so.

To change that, put the CA's certificate behind the endpoint's own and restart the
process **once**. It has not loaded that CA yet, so this change waits for a restart
too. From then on renewals are taken over, if each new file has the same CA
certificate behind the new one. The gauge then shows the earlier of the two end
dates.

**A self-signed certificate always waits for a restart.** There is no CA that could
prove the next one.

What common tools give you:

| Tool | What to put into the `cert` file |
|---|---|
| `openssl x509 -req` | It writes the certificate alone. Add the CA's behind it. |
| certbot | `fullchain.pem`, not `cert.pem`. It has the intermediate CA. If the next certificate comes from another intermediate, it waits for a restart. |
| cert-manager | `tls.crt` has the intermediate CAs, if there are any, but not the root. If the root signs directly, add `ca.crt` behind it. |

### After you remove a metadata node

`vtopctl meta change-membership` takes a node out of the group. It does not end
the node's certificate. The peer port of the other metadata nodes goes on
accepting it: they accept every certificate of the CA whose name (CN) is a node
number, member or not. They have to. A voter that was away can meet a leader that
was added in the meantime, and it learns of that only from that leader. Do this
as well:

1. Stop the removed node, and make sure that nothing starts it again.
2. Delete its private key, with every copy and backup of it.
3. If somebody else may have the key, block the way from that host to the peer
   ports, and [change the CA](#renew-the-certificates-in-time) in the order given
   there. VTOP reads no revocation list: a certificate is good until its end
   date, or until its CA is gone from the `ca` files.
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
| `kafka.max_in_flight_produce` | 1 | How many produce requests of one client connection may be in the broker at a time, 1 to 5. See [below](#several-produce-requests-of-one-connection). |

#### Several produce requests of one connection

A Kafka producer sends up to five requests without waiting for an answer. At
the default of `kafka.max_in_flight_produce: 1` the gateway still takes them one
after another, and each waits for its own fsync and its own round to the
followers. With the key at 5 an idempotent producer's requests are in the broker
together and share those. That gains most where a flush takes long and few
producers write. The Helm chart has no value for this key yet.

What the key does not change:

- A record is acknowledged when a quorum holds it, and not before.
- The records of an idempotent producer are in the log in the order it sent
  them, each once. A producer without idempotence has neither promise, with the
  key or without it: what it sends again is in the log again.
- Answers come in the order of the requests.

It works for producers with `enable.idempotence=true` (the default of newer
Java clients) whose requests carry one partition each, which is so when the
node is the broker of one partition. Requests of other producers go one at a
time, as they did: without sequence numbers the log could not tell a request that
is sent again from a new one. Group commit has to be on, as it is by default:
without it the broker takes one request at a time, and the key gains nothing.

When a request fails in a way the client tries again (`REQUEST_TIMED_OUT`,
`NOT_LEADER_OR_FOLLOWER`), the ones behind it are told to try again as well, and
not that they are out of order. The client sends them all again, in order. The
node has two lines for it. A request it held back before the log saw it is a WARN
line that starts with "native produce held", at the default of 1 as well. A
request the log had refused as out of order is an INFO line that starts with
"kafka produce told to retry". Both name the sequence that is missing, and there
is one for each request, so a longer outage writes many of the first.

Limits:

- All requests of a connection that are under way are no larger together than
  one request may be (32 MiB). That counts the bytes on the wire. Compressed
  batches take more memory once they are unpacked: each request may unpack to
  16 MiB, so five of them to 80 MiB where one at a time takes 16. Each request
  under way also holds a thread.
- The requests of one producer that are under way together span no more than
  65,536 records, the number the log can still recognise when they are sent
  again. A single request with more records than that goes by itself.
- Over all connections the gateway takes 128 requests beside others. A
  connection that finds no room goes on one request at a time, and
  `vtop_kafka_produce_waited_total` counts that.

Set the key on every candidate of a range, and only once they all run a version
that knows it: an older node does not start with a key it does not know. Take it
out again before you go back to an older version. It changes nothing on disk or
between the nodes, and it may differ from node to node for a while.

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
| The new leader cannot tell yet where the log ends (`vtop_broker_boundary_pending` is 1) | From v0.13.1 on it refuses the latest offset, and a fetch there, with a retryable error. It takes new records and serves those below. On a v2 range this lasts one round trip to the followers, on a v1 range that nobody writes to it can last until the next record. | It asks again. A consumer that has an offset reads on. A new group with `auto.offset.reset=latest` waits ([details](../operate/upgrades.md#the-latest-offset-can-be-refused-for-a-while)). |
| The holder gives up the range and runs on, for example when metadata does not answer for longer than the lease | A member that waits in JoinGroup or SyncGroup hears `NOT_COORDINATOR` at once. What it asks this node about the group after that, a commit too, is refused with the same code or with `COORDINATOR_NOT_AVAILABLE`. | It looks for the coordinator, pauses, and joins again, until a holder answers. Before v0.12.17 the answer was `REBALANCE_IN_PROGRESS`. A JVM consumer before 2.8 ends on it. librdkafka reports "JoinGroup failed" to the application and joins again. |
| A retry | The new leader finds the client's producer in the log it inherited (the identity is derived from the range, the client's producer id and epoch) and acknowledges a batch it already holds with its original offsets. A batch with 65,536 or more newer records of the same producer behind it is answered `DUPLICATE_SEQUENCE_NUMBER`, once a majority is known to hold it. Until then it is answered `REQUEST_TIMED_OUT`. | An idempotent producer sees no error and no duplicate. It takes `DUPLICATE_SEQUENCE_NUMBER` for "delivered", and the application gets no offset for that batch. It retries after `REQUEST_TIMED_OUT`; on a v1 range that nobody writes to, this can go on until its `delivery.timeout.ms` ([when](../reference/limitations.md)). |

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
serves it. From v0.13.0 that adds about 3 s (1 KiB records) to 8 s (100-byte
records) for each GiB the range holds on a 4-vCPU runner, and twice that before
([measured](../LIVE_CHAOS_VALIDATION.md#the-time-grows-with-the-retained-range)).
Set `retention.max_total_bytes` with that in mind.
A leader that stalls past its lease and comes back acknowledges nothing and
refuses by name (scenario 32). One that is only late with a renewal
[pauses](#when-a-lease-is-not-renewed-in-time) and goes on.

Known limits. An idempotent producer can send 2,147,483,647 records to one
partition in one session: a Kafka broker would count on from 0, the gateway does
not. The batch that would go past that is refused with `INVALID_RECORD`, and the
application gets it back as failed. The client then takes a new epoch by itself
and counts from 0 again. Batches that it had already sent behind the refused one
are answered `REQUEST_TIMED_OUT`, and as a rule it sends them again under the new
epoch. A Java client that does not hear of the refusal, because its connection
drops, can wait until its `delivery.timeout.ms` and give them back as failed.
**Up to v0.13.2 the gateway called those batches delivered, and their records
were lost** ([which producers, and what to do](../reference/limitations.md)). At
10,000 records a second to one partition the limit is reached after 2.5 days.
Restart such a producer before that, or give it a new session.

A group's membership is held in memory by each gateway, so after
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
in a timeout, not in a refusal. A VTOP engine that reads from the gateway with
`auto_offset_reset: latest` starts a partition that had to wait at the end it was
told, and says so in a WARN line (from v0.13.1 on; for v0.13.0 see the
[known limitations](../reference/limitations.md#known-limitations)).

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

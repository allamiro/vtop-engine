# A replica's disk was lost or replaced

This page is for the cluster plane: a range replicated over three data nodes
(a leader and two followers). It says what the cluster promises about
acknowledged records, what that promise assumes about each node's disk, and what to
do on any release when a disk is lost, replaced, or comes back empty or with older
records.

It does not apply to the archive engine, to a single-replica range, or to a
metadata node (a lost metadata voter is replaced through
[membership change](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)).

## What is promised, and what it assumes

A produce is acknowledged only after a majority of the range's replicas have the
record on disk. When the leader fails, a new leader is chosen from the replicas
that answered a fence, and the election refuses a candidate unless a majority of
those answers hold no more records than the candidate does. Together this means
an acknowledged record is on at least one replica of every majority that can
later elect a leader, and the new leader holds it.

That reasoning assumes one thing about each replica: **when it comes back, it has
the storage it had synced.** A replica that says "I hold records up to 100" must
still hold them. The cluster has one other record of it, and not a complete one:
metadata keeps what each replica answered when a leader was last elected, and, from
v0.14.0 at metadata feature level 12, what each confirmed up to the leader's last
lease renewal.

A disk that is lost, replaced, or restored from an older copy breaks the
assumption. The node starts, holds fewer records than it acknowledged, and says
so honestly (an empty replica answers 0), but the election still counts that
answer as a valid vote. **In every release up to and including v0.12.2, losing a
replica's disk is not covered by the promise.** Two cases of it are covered since:
[a replica that comes back empty](#a-replica-that-comes-back-empty-from-v0123) from
v0.12.3 on, and
[one that comes back with older records](#a-replica-that-comes-back-with-older-records-from-v0134)
from v0.13.4 on, as long as it holds less than metadata knows it held. From v0.14.0
metadata [knows more](#what-the-leaders-reported-from-v0140). The rest is still
a limit, and the steps on this page apply to every release.
Since v0.12.2 a node whose segment files were deleted, while its small files
stayed, refuses to start
([#1078](https://github.com/allamiro/vtop-engine/pull/1078)).

### What can happen

Three replicas: A leads, B and C follow. A and B hold records up to 100 and
acknowledged them; C is behind at 50. B's disk is replaced and B restarts empty.
Then A goes down before B has caught up. C and B are a majority. B answers 0,
which is not above C's 50, so both count as votes for C, and C is elected. C's
log ends at 50, so records 50 to 99, which producers were told were stored,
are no longer served, and the new records take their offsets. When A returns, it is made to discard its copy of
those records, because C's leadership supersedes them.

It takes all of: a replica that lost its disk and is running, the leader down
before that replica has caught up, and a candidate that was behind. If the leader
returns first, or the empty replica is kept stopped, nothing is lost: the leader
holds the records. A replica that is refilling is as risky as an empty one: at
offset 5, its vote misleads in the same way. A candidate running v0.13.4 or later
normally excludes that vote until the replica reaches its last confirmed position.
Only elections recorded by a leader running v0.8.0 or later at metadata feature
level 6 or higher can establish that position. It can be lower than the offset
the replica actually reached
([details](#a-replica-that-comes-back-with-older-records-from-v0134)).

### A follower that lost records while the leader runs (from v0.14.0)

The leader remembers what each follower confirmed since it got the lease. A
follower that comes back with less has lost records, and the leader says so once:
`it confirmed this leader's records up to offset 100 and now holds them up to
offset 50 only`. `vtop_broker_follower_behind_confirmed` is 1 for it until the leader
has sent it all of them again. Nobody has to do anything for that. If nobody
replaced or restored that disk, find out what did.

While it is 1, keep the leader and the other replicas running: this is the time in
which the steps on this page matter. After a restart or a new election the leader
does not remember, and the metric is 0 although the replica may still be filling.

At metadata feature level 12 the leader writes the position down in metadata before
it sends the records ([Level 12](../reference/compatibility.md#level-12-replica-positions)).
Then the next election knows it too
([what the leaders reported](#what-the-leaders-reported-from-v0140)).

### The leader itself lost records

The leader can be the replica that lacks acknowledged records: its own disk went
back to an older copy, or it was elected with the vote of a replica whose disk
did. In releases up to v0.13.3 it goes on. When a follower that holds the records
connects, the leader logs that it is `missing acknowledged records`, keeps that
follower out, and with its other follower acknowledges new records at the offsets
of the lost ones.

From v0.13.4 a leader that finds this stops, unless it knows a reason why the
replica with the records could not lead. That replica can still lead as long as
nothing was written since the leader lost them:

- It acknowledges nothing more, hands the lease back, and does not ask for it
  again for 5 minutes, or until it has the records.
- For as long, it gives no vote to a replica whose log ends before those records.
  So the next leader is the replica that holds them, or one that has as many.
- The others then take the records from the new leader. Nobody has to do
  anything, unless retention on it has removed the next record that one of them
  needs. No append can catch that one up, so writes stay refused if too few others
  are left for a majority. `vtop_broker_follower_below_catch_up_horizon` is 1 for it
  on the new leader. Rebuild it from there (steps below).

Otherwise it goes on, as before, and its log says why.

**What you see.** The log line says what was found, at which epoch the leader
stopped, and for how long. `vtop_broker_campaign_withheld` is 1 on it while the
range has no leader.

**What to do.** Nothing, if the range has a leader again. If it has none, the
replica with the records is down or cannot be reached. Start it within those 5
minutes, on the disk it had. If you need longer, stop the node that wrote the
line, and start it again only when the range has a leader. A restart makes a node
forget the wait, so one that starts earlier can lead or vote without the records.
Left running, it may lead again after the 5 minutes, and then it goes on, since a
range must not stay down for ever because of one replica that is gone or wrong. If
the replica with the records asked for its vote meanwhile and still did not send
them, the node stops once more when it meets that replica, and not a third time.
Each node waits for itself: a third one that lacks the records too can lead after
that, find the same, and wait another 5 minutes.

If you give the records up, name the replica that is to lead with `vtopctl node
promote-unproven`. It has to be a candidate (`role: candidate`). The nodes read that
at their next look at metadata. They then vote for the one you named, until another
replica leads. As long as it keeps the lease it wins with that, it does
not stop when the replica with the records comes back. It remembers this in memory
and for that lease only. After a restart, or if it loses the lease, it can stop like
any other leader, as long as nothing new was written.

**What it does not cover:**

- Anything written before the replica with the records connects. The range then has
  two versions at those offsets, and that replica cannot lead the others any more.
  One new record on a `segment_format: v1` range is enough. On a v2 range it is
  always so after an election, because the new leader writes a marker of its own
  first. The leader goes on, and you decide which side stays ([the
  runbook](runbooks.md#vtoprangeshortofreplicas), "When the leader is the one
  missing records").
- Records that the returning replica cannot prove. A follower keeps on disk up to
  where it knows the records to be acknowledged, and can be behind with that until
  the next write, or until it is stopped with SIGTERM. If it was killed before that,
  its newest records count as not acknowledged, and the next write of the leader
  removes them from it without a question. Copy its directory aside before you start
  it.
- A leader whose last record is one that retention has removed on the other replica,
  or whose own retention has removed all it had. Nothing is left by which the two
  could be compared. The leader goes on, because it cannot tell whether it has other
  records.
- A range of more than two replicas whose leader has an empty log. Empty replicas
  elected it, and they do not count in the election of one that has records, so that
  one could not lead. The leader goes on.
- A range with one candidate, whose other replicas only follow (`role: follower`).
  The replica with the records never asks for the lease, and the leader does not know
  that. It stops, the range has no leader for 5 minutes, and then the same node leads
  again without the records and goes on. To keep them, stop the node before the 5
  minutes are over, and start the replica that holds them as a candidate.
- A range with fixed roles (`role: leader`), or with a lease that an operator
  granted without an end. No other replica can take over there, so the leader goes
  on, and its log line says why.
- A leader that was named with `vtopctl node promote-unproven`. The loss was
  accepted there.

### How sure this is

This was found by reading the code (the promotion vote in
`crates/vtop-node/src/promotion.rs`, and how a data node opens an empty
directory), and then reproduced in a test that runs the real promotion and
replication code over simulated disks, on the unfixed code: records that a
majority had acknowledged were gone from every replica at the end
([#1078](https://github.com/allamiro/vtop-engine/pull/1078)). It has not been
seen on real processes or in production.

Of the seven [steps for a lost disk](#when-a-replicas-disk-is-lost-steps), 5 to
7 have been run on real processes, by the repair drill
([cluster soak validation](../CLUSTER_SOAK_VALIDATION.md)). Its replica had a
broken epoch history, not a lost disk, and its range was a few thousand records
of two epochs on one machine. Steps 1 to 4, and the Kubernetes steps, have not been run on a
cluster.

That a leader which lacks records stops and the replica with the records leads next
is tested over simulated disks, and on real processes on one machine by [live-chaos
scenario 41](../LIVE_CHAOS_VALIDATION.md).

## The same risk in other places

- **A new member of a replica set.** A node added to a range's set
  ([change a range's replica set](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures))
  starts empty and counts in elections once the new set is in force. It is the
  same case as a replaced disk. The old leader does not send D records until it
  is restarted with the new set, so D catches up from the new leader after the
  set is recorded. Restart the old leader (the last step of that procedure) only
  after D's committed offset equals the new leader's (`vtopctl node status`):
  while the old leader is down, D's short answer can count in an election. If
  D's offset does not move, retention has probably removed the start of the
  log, and D cannot refill itself: stop D and rebuild it from the new leader
  with the steps below (`--from` the new leader, its epoch, `--seal-tail`).
- **A replica restored from a backup or a volume snapshot** and started under the
  same node identity. It forgets every record acknowledged since the copy was
  taken, so it is a lost disk too. From v0.13.4 a candidate can exclude it if it
  falls short of its [confirmed position](#a-replica-that-comes-back-with-older-records-from-v0134).
  If it still reaches that position, the election cannot detect the loss. Do not
  start a restored directory: discard it and rebuild the replica from the leader (steps
  below).
- **The oldest segment files of a replica were deleted**, all files of each.
  Retention leaves the same directory, so the node starts without a word. Its
  log still ends where it did, so elections are not affected, but if it becomes
  the leader it serves the range without those records, and a replica rebuilt
  from it lacks them too. Stop it, wait until another replica leads if this
  one did, and rebuild it from the leader (steps below).
- **A replica rebuilt with `vtopctl node repair` and started** counts the moment
  its process starts, at the offset the repair reached (from v0.13.4 not below its
  [confirmed position](#a-replica-that-comes-back-with-older-records-from-v0134)). Repair it from the leader
  with `--seal-tail`, as below; without it the copy can stop well short.

## When a replica's disk is lost: steps

Do these in order. Stop at the first step that does not hold.

Running the Helm chart? A StatefulSet restarts a stopped pod by itself, and the
chart fixes `data_dir`, so steps 1, 5 and 6 cannot be done as written. Do steps
2, 3, 4 and 7 as written and replace steps 1, 5 and 6 with
[the Kubernetes steps](#on-kubernetes-the-helm-chart) below.

1. **Do not start the node on the empty or new disk.** Leave it stopped. A
   stopped replica is absent from an election, which is safe; an empty running
   replica is the problem. The range now runs on two of its three replicas.
2. **Take no other replica of this range down on purpose** until step 7: no
   rolling restart, no maintenance. A second failure now leaves the range
   without a leader.
3. **Make sure the range has a leader.** Read it:

   ```bash
   vtopctl meta range-lease --config <meta client yaml> \
     --topic-uuid <topic uuid> --range-uuid <range uuid>
   ```

   It prints the holder and the fencing epoch. If the leader is down and its
   disk is intact, bring that node back first and wait until the lease is held
   again. It holds the records. Never start the replica with the lost disk
   before the leader is back.
4. **If two of the three replicas lost their disks, or the old leader's disk is
   lost too, stop here.** The surviving replica may be missing acknowledged
   records, and no release can tell in every case. Keep every directory as it is and
   follow [disaster recovery](disaster-recovery.md). `vtopctl node
   promote-unproven` is the last resort and loses whatever the replica it names
   does not hold ([the procedure](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)).
   From v0.14.0, at metadata feature level 12, do not start with that. First
   [see what is lost](#accept-that-acknowledged-records-are-lost-from-v0140).
5. **Rebuild the replica from the leader, into a new, empty directory, with
   `--seal-tail`.** The node must still be stopped (`repair` refuses a directory
   that holds a live range):

   ```bash
   vtopctl node repair --config node-client.yaml \
     --from <node uuid of the range's leader> \
     --into <a new, empty directory on the replica's host> \
     --fencing-epoch <the range's current epoch> --seal-tail \
     --meta-config <meta client yaml> --topic <topic uuid>
   ```

   - `node-client.yaml` is the node client config of
     [`vtopctl node status`](../NODE_OBSERVABILITY.md#vtopctl-node-status). The
     leader authorizes a repair by the UUID in the certificate that config
     presents (`client_cert`), not by the replica being rebuilt. Use that
     replica's own node certificate there, or an operator certificate whose
     UUID is listed under `transfer_peers` (next point). An operator
     certificate that is not listed is refused, even for a configured follower.
   - `--from` must be the leader. Only the leader serves a repair; any other
     replica refuses it.
   - `--fencing-epoch` is the epoch step 3 printed. The leader checks it on
     every chunk and refuses a stale one.
   - `--meta-config` and `--topic` are what step 3 used. With them the repair
     asks metadata before it copies anything, and again before it finishes the
     copy. It is refused if `--from` is not the recorded leader at that epoch
     (the message names the ones to give), if the epoch history it would install
     does not fit the recorded epochs and boundaries, or if the leader's log ends
     below a boundary metadata recorded. A leader that was just deposed can still
     serve a copy at its old epoch, and only metadata knows. Without the two
     options the repair warns that nothing was checked. They came with v0.13.0;
     leave them out with an older `vtopctl`.
   - Read what a refusal says about the copy, because there are two kinds. "Metadata
     could not be asked" says nothing against the copy: keep it, and run the same
     command again into the same directory once metadata answers. The repair has
     then already retried for `--timeout-seconds` (30 by default), and a finished
     part is not copied again. The kept copy is of use only while the same node leads
     at the same epoch: if step 3 shows another by then, remove the copy and start
     over from the new leader in a new, empty directory. Any other refusal of these two checks is metadata's
     answer: remove the copy and use a new, empty directory. A copy refused after it
     was made is marked, and a later repair into it, or a node started on it, is
     refused too. If it is the leader's epoch history that does not fit, go to
     [the leader's epoch history is refused](#the-leaders-epoch-history-is-refused).
   - `--seal-tail` makes the leader seal its tail first, so the copy reaches the
     leader's last record at that moment. That is at or past every record the
     replica had acknowledged before the loss, except records the leader's
     retention has already removed. Without it the copy stops at the
     last sealed segment, which on a range that has not rolled is nothing: you
     would have an empty replica.
   - The leader allows the UUIDs of its own configured followers and the UUIDs
     under `transfer_peers` in its config, and nothing else. A rebuilt replica
     that kept its identity is one of its followers, so its own certificate
     needs no entry. Any other certificate needs one, and the leader reads that
     list only when it starts: a change needs a restart of the leader, so
     prefer the replica's own certificate.
   - Exit status 0 means no records remain to catch up. 1 means the replica is
     behind by the number of records printed (written after the seal); that is
     fine, and the replica fetches them from the leader after it starts. 2 means the
     gap could not be measured. A repair that fails partway can be run again into the
     same directory; a finished one cannot, so use a new directory. If the host lost
     power during a repair, use another new, empty directory: a repair cut off in its
     last write can report that it finished and leave a directory the node refuses to
     start on. Nothing is lost, because the leader still has the records.
6. **Point the node's `data_dir` at the new directory and start it.**
7. **Wait for it to catch up before any other work on the range.** `vtopctl node
   status --config node-client.yaml` shows each replica's committed offset; the
   rebuilt replica's must reach the leader's. Then remove the old, empty
   directory.

If `vtopctl node repair` cannot run (no leader can be brought back), the range
stays on two replicas. That is slower to recover and safe; starting the empty
replica is neither.

## The leader's epoch history is refused

A repair with `--meta-config` stops with "the epoch history of <uuid> does not fit
what metadata records for the range". It will say so for every repair from that
leader, because the entry it names is in the leader's own history. Do not drop
`--meta-config` to get past it: the copy would then carry the entry on, unchecked.

First find out what the entry is. `node-client.yaml` must list every replica of
the range:

```bash
vtopctl meta transitions --config <meta client yaml> \
  --topic-uuid <topic uuid> --range-uuid <range uuid> --replicas node-client.yaml
```

It prints each epoch with the time it was granted and the boundary its promotion
proved, then each replica's history as `epoch@first offset`, with what is wrong. The
stopped replica is listed as not reachable.

**The known cause is an old, wrongly labelled entry.** Before v0.8.0 a follower that
was behind when an epoch began filed the older records it was then sent under the
new epoch (#640). Its history says that the epoch began earlier than it did, about
records that are right. An upgrade does not correct such an entry, and a repair
copies it. For example: A led epoch 5, which began at offset 100. B was behind and
recorded that epoch 5 began at 80. Later B led, and A was rebuilt from B. Now A,
which led epoch 5 itself, holds a history that puts it at 80, and once A leads again
every repair from A is refused.

Take it for this cause only if all of these are true:

- every finding is `BELOW BOUNDARY`, and none is `STRAY EPOCH`;
- each epoch named was granted before all data nodes ran v0.8.0;
- the leader was rebuilt with `vtopctl node repair` after that epoch.

They make this cause likely. They do not prove that the records are right, so keep
the stopped replica's old directory until the end of the steps below.

If one of them is not true, or you cannot tell, do not repair any replica from this
leader. Keep every replica's directory as it is, leave the stopped replica stopped,
and follow [disaster recovery](disaster-recovery.md).

**The way out is to repair from another leader**, one whose history has no finding.
These steps follow from how a leader is elected. They have not been rehearsed on a
cluster.

1. Leave the replica you want to rebuild stopped. Every other replica must run, and
   have the leader's committed offset (`vtopctl node status`). The list above must
   show no finding for at least one of them. **Pause the producers first**, and
   compare the offsets after that: a leader that holds records the other replica
   lacks wins the next election again.
2. Stop the leader's data node, wait until its lease has run out
   (`lease_duration_ms`, 15 seconds by default), and start it again **on the disk it
   has**. In a range of three nobody leads until it is back, because the last
   replica cannot be elected alone. The other replica is then elected with its vote.
3. Read the holder and the epoch with `vtopctl meta range-lease`. If the same node
   leads again, compare the offsets again and repeat step 2. If a replica that has a
   finding leads, or no replica is without one, stop: the range is safe on the
   replicas it has, and no leader can be repaired from yet.
4. Repair the stopped replica from the new leader, at the new epoch, with
   `--meta-config` as in step 5 above, and start it. The producers can go on now.
5. When it has caught up, the old leader can be rebuilt from the new one in the
   same way, if the new leader's history has the named epoch begin at or above the
   boundary. If it begins below it there too, a rebuild changes nothing: leave it.
   The replicas agree with each other, and only a repair from the old leader is
   refused.
6. Remove the first replica's old directory only when every replica has caught up
   and consumers read the range as you expect.

## On Kubernetes (the Helm chart)

!!! warning "Not run on a cluster"
    These steps were written from the chart templates (`helm/vtop/templates`,
    `values.yaml`) and from the source of `vtopctl node repair`
    (`crates/vtop-cli/src/node_tools.rs`). They have not been run on a cluster.
    Read each one before you run it, and expect to adjust names.

These steps are for `data.topology: replicated`, the only topology with more
than one replica of a range.

Names used below: `<ns>` is the namespace, `<k>` the pod ordinal of the replica
that lost its disk, and `<L>` the ordinal of the pod that holds the range's
lease. `<fullname>` is the chart's full name (the release name, with the chart
name added unless the release name already contains it). Every `kubectl`
command takes `-n <ns>`. Two names depend on the chart mode:

| Chart mode | StatefulSet `<sts>` | Data claim `<claim>` | Pod FQDN of ordinal `i` |
|---|---|---|---|
| co-located (default) | `<fullname>` | `data-<fullname>-<k>` (the metadata claim is `meta-<fullname>-<k>`) | `<sts>-<i>.<sts>-headless.<ns>.svc.<clusterDomain>` |
| `deployment.mode: separated` | `<fullname>-data` | `data-<fullname>-data-<k>` | `<sts>-<i>.<sts>-headless.<ns>.svc.<clusterDomain>` |

The pod of ordinal `i` is `<sts>-<i>`.

What the chart cannot do today, stated plainly, because each one shapes the
steps:

- It has **no way to keep one pod from starting**, other than scaling the
  StatefulSet down from the top ordinal. It also has no check that refuses to
  start the node on an empty volume. A pod whose volume claim is deleted comes
  back at once on a new, empty claim.
- It **cannot point `data_dir` anywhere else**: both nodes read
  `/var/lib/vtop/data`, the root of the volume. So a rebuilt directory has to
  be moved into the root of the volume.
- It **cannot set `transfer_peers`**, so a repair has to present the lost
  replica's own certificate, not an operator certificate.

None of this is changed here.

### What stopping the pod costs the metadata group

In the default co-located mode the pod runs a metadata voter and the data
replica in one process, so stopping the replica stops that voter. With the
default three voters, the other two are a majority, and metadata keeps working
**only while both stay up**: every lease renewal and every election goes through
it. Before you stop the pod, check each of the other pods:

```bash
kubectl -n <ns> port-forward pod/<sts>-<i> 9200:9200 &
vtopctl meta status --config admin.yaml      # admin.yaml names that pod's FQDN as server_name
```

Forward a specific pod, not the Service, as the chart's README says, and leave
`peers` out of `admin.yaml`: with it, another voter can answer for one that does
not. The `node_id` in the answer must be that pod's. Every other voter must
answer, and one must be the leader. It is **not safe** to stop
the pod when:

- another voter is down or far behind: the group has no majority, and the
  range loses its leader;
- `replicaCount` is 2 or less: stopping one voter leaves no majority;
- the pod's `meta` volume was lost too. A metadata voter that restarts empty is
  its own problem, replaced through
  [membership change](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures),
  and not covered here; do not start that pod either, and stop here;
- the pod is the range's leader. Its disk is the old leader's disk: step 4.

Scaling and deleting are not evictions, so the PodDisruptionBudget does **not**
stop you from taking a second voter. In `separated` mode the data pods hold no
voter, so only the last point applies, and metadata must still be healthy for
the lease.

The stopped voter loses nothing: its `meta` volume is kept, and it catches up
when the pod returns.

### Steps for the chart

These replace steps 1, 5 and 6 above.

1. **Hold the pod before anything else touches its volume.** Never delete a
   replica's data volume claim to unstick a pod: the StatefulSet makes a new
   empty claim and a new pod at once, and the node starts on it.

   - If the pod is the **highest ordinal** (`<k>` is one less than the
     StatefulSet's replica count), scale the StatefulSet down to `<k>`:

     ```bash
     kubectl -n <ns> scale statefulset <sts> --replicas=<k>
     ```

     The pod is deleted and its claims are kept: the chart sets no
     `persistentVolumeClaimRetentionPolicy`, and the default keeps them. The
     other pods' configs are not touched. **Do not run `helm upgrade` until the
     end**: it renders `replicas` from `replicaCount` and brings the pod back.
   - For **any other ordinal** there is no switch. The workaround is to delete
     the StatefulSet and leave its pods and claims, then delete the one pod,
     which nothing now recreates:

     ```bash
     kubectl -n <ns> get statefulset <sts> -o yaml > statefulset-backup.yaml
     kubectl -n <ns> delete statefulset <sts> --cascade=orphan
     kubectl -n <ns> delete pod <sts>-<k>
     ```

     The cost is that, until the StatefulSet is recreated (step 7), nothing
     restarts any pod of the set that dies. Keep this window short and watch
     `kubectl -n <ns> get pods`. This is the same orphan delete that is used to
     change a StatefulSet's immutable fields without restarting its pods.

   Check that `kubectl -n <ns> get pod <sts>-<k>` says not found. Then check
   `kubectl -n <ns> get pvc <claim>`. If it is `Bound`, carry on. If it is
   gone (the volume was lost with its claim), create it again under the same
   name, with the chart's `persistence.data` values, before the next step:

   ```yaml
   apiVersion: v1
   kind: PersistentVolumeClaim
   metadata:
     name: <claim>
   spec:
     accessModes: [ReadWriteOnce]     # persistence.data.accessModes
     storageClassName: <persistence.data.storageClass>   # leave the line out if it is empty
     resources:
       requests:
         storage: <persistence.data.size>
   ```
2. **Run a one-off pod that mounts the volume**, with the lost replica's own
   certificate. The volume can be mounted by it because the replica's pod is
   gone. Save the two manifests below as `lost-disk-client.yaml` and
   `lost-disk-repair.yaml`, and fill in the values from
   `helm get values <release> -a` (`data.range.*`, `data.nodeUuids`,
   `data.lease.topicUuid`, `tls.dataSecretName`, `tls.serverName`,
   `ports.replica`, `ports.metaAdmin`, `clusterDomain`). For the image, copy
   the one the replicas run, because `image.tag` is empty in the values when
   the chart's default is used and the chart then resolves it to its app
   version:

   ```bash
   kubectl -n <ns> get pod <sts>-<L> -o jsonpath='{.spec.containers[0].image}'
   ```

   ```yaml
   apiVersion: v1
   kind: ConfigMap
   metadata:
     name: lost-disk-client
   data:
     node-client.yaml: |
       range:
         topic: <data.range.topic>
         topic_epoch: <data.range.topicEpoch>
         range_id: <data.range.rangeId>
         range_generation: <data.range.rangeGeneration>
       ca_cert: /etc/vtop/tls/data/ca.pem
       client_cert: /etc/vtop/tls/data/node-<k>.pem
       client_key: /etc/vtop/tls/data/node-<k>-key.pem
       replicas:
         - node_uuid: <data.nodeUuids[L]>
           addr: "<pod FQDN of ordinal L>:<ports.replica>"
           server_name: <tls.serverName if you set one, else the same FQDN>
           role: leader
     meta-client.yaml: |
       # With transport.admin: plaintext, put `transport: plaintext` here and
       # leave out the server names and the three PEM paths.
       endpoint: "<metadata pod FQDN>:<ports.metaAdmin>"
       server_name: <tls.serverName if you set one, else the same FQDN>
       ca_cert: /etc/vtop/tls/data/ca.pem
       client_cert: /etc/vtop/tls/data/node-<k>.pem
       client_key: /etc/vtop/tls/data/node-<k>-key.pem
       peers:                    # each other metadata pod that runs
         - node_id: <its ordinal + 1>
           endpoint: "<its FQDN>:<ports.metaAdmin>"
           server_name: <tls.serverName if you set one, else the same FQDN>
   ```

   `meta-client.yaml` is for the check against metadata in step 4. The metadata
   pods are the pods of `<sts>` in the co-located mode, and
   `<fullname>-meta-<i>.<fullname>-meta-headless.<ns>.svc.<clusterDomain>` in
   `separated` mode. List every one that runs, because only the metadata leader
   answers, and not the pod you hold: its name does not resolve, and the repair
   then stops before it asks. Reading metadata needs no operator certificate, so
   the replica's own is enough.

   ```yaml
   apiVersion: v1
   kind: Pod
   metadata:
     name: lost-disk-repair
     # With networkPolicy.enabled, give the pod the two labels the chart's pods
     # have (see `kubectl get pod <sts>-0 --show-labels`):
     # app.kubernetes.io/name and app.kubernetes.io/instance. Otherwise the
     # policy refuses its traffic to the replica port.
   spec:
     restartPolicy: Never
     automountServiceAccountToken: false
     securityContext:            # the chart's podSecurityContext
       runAsNonRoot: true
       runAsUser: 10001
       runAsGroup: 10001
       fsGroup: 10001
       seccompProfile: { type: RuntimeDefault }
     containers:
       - name: repair
         image: <the image printed above>
         command: ["sleep", "infinity"]
         securityContext:        # the chart's containerSecurityContext
           allowPrivilegeEscalation: false
           readOnlyRootFilesystem: true
           capabilities: { drop: [ALL] }
         volumeMounts:
           - { name: data, mountPath: /var/lib/vtop/data }
           - { name: tls, mountPath: /etc/vtop/tls/data, readOnly: true }
           - { name: client, mountPath: /etc/client, readOnly: true }
           - { name: tmp, mountPath: /tmp }
     volumes:
       - name: data
         persistentVolumeClaim: { claimName: <claim> }
       - name: tls
         secret: { secretName: <tls.dataSecretName>, defaultMode: 0440 }
       - name: client
         configMap: { name: lost-disk-client }
       - name: tmp
         emptyDir: {}
   ```

   ```bash
   kubectl -n <ns> apply -f lost-disk-client.yaml -f lost-disk-repair.yaml
   kubectl -n <ns> wait --for=condition=Ready pod/lost-disk-repair --timeout=300s
   ```

   - **Which certificate.** The pod presents `node-<k>.pem` from the data TLS
     Secret: the lost replica's own, whose CN is `data.nodeUuids[<k>]`. A
     leader allows the other peers in its config, and this replica is one, so no
     `transfer_peers` entry is needed. An operator certificate would be refused,
     and the chart cannot add it. Anyone who can create a pod in the namespace
     and mount that Secret can use it, so delete the pod when you are done.
   - **Run it as the chart's user, not as root.** The node runs as uid 10001
     and must be able to write what the repair leaves. Files made by root are
     not writable by it.
   - `--from` in the repair below must be the leader's node UUID, the
     `node_uuid` in the `replicas` list.
3. **Put anything that is on the volume aside.** A new volume can hold only
   `lost+found`, which counts as content to the repair. A volume the node
   already started on holds a new, empty range, which would clash with the
   repaired files. Move it, delete nothing:

   ```bash
   kubectl -n <ns> exec lost-disk-repair -- sh -ec '
     cd /var/lib/vtop/data
     ls -A
     mkdir old
     find . -mindepth 1 -maxdepth 1 ! -name old ! -name lost+found -exec mv {} old/ \;'
   ```

   The `ls -A` line shows what was there. If it lists anything besides
   `lost+found`, the volume was not new: it may be a restored copy, or the empty
   range the node created. It is now in `old`. Do not copy anything back from
   it; remove `old` once the replica has caught up (step 7 of the main list).
4. **Repair into a subdirectory** of the volume, with `--seal-tail`, from the
   leader:

   ```bash
   kubectl -n <ns> exec lost-disk-repair -- vtopctl node repair \
     --config /etc/client/node-client.yaml \
     --from <node uuid of the leader> \
     --into /var/lib/vtop/data/rebuild \
     --fencing-epoch <the range's current epoch> --seal-tail \
     --meta-config /etc/client/meta-client.yaml --topic <data.lease.topicUuid>
   ```

   With an image older than v0.13.0 leave the last line out. The exit codes and the flags are those of step 5 above. A repair needs a
   directory with nothing in it, and a volume root is never empty on a file
   system that makes `lost+found`, so it goes into `rebuild`. If the pod, the
   node or the host lost power during the repair, run it again into `rebuild-2`
   (then `rebuild-3`), and use the directory whose repair finished, called
   `<done>` below, in the next step. Do the same after a refusal that says to
   remove the copy; after "metadata could not be asked", run it again into the
   same directory. Never use an interrupted or refused one.
5. **Move the result into the root of the volume.** The node reads the root;
   this is the swap that `data_dir` would have done:

   ```bash
   kubectl -n <ns> exec lost-disk-repair -- sh -ec '
     cd /var/lib/vtop/data
     find <done> -mindepth 1 -maxdepth 1 -exec mv {} . \;
     rmdir <done>
     for d in rebuild*; do if [ -d "$d" ]; then mv "$d" "old/interrupted-$d"; fi; done
     sync
     ls -lnA'
   ```

   The `for` line moves any interrupted attempt into `old`, out of the way, and
   does nothing if there is none.

   - **A repaired directory can be moved.** Nothing in it records its own path:
     the node and the log build every path from `data_dir`, and the repair
     writes none. A `mv` inside one volume is a rename, so ownership and
     permissions are exactly what the repair wrote, and the repair ran as the
     node's uid. The last line prints numeric owners: every repaired entry
     should show `10001` as the owner (`lost+found` belongs to root, as it
     always does).
   - It is not one atomic step. If it is cut off, run the same `find` again to
     move what is left. This is safe because the pod is still held, so the node
     cannot start on a half-moved volume. Do not release the hold until `ls -A`
     shows the repaired files and no `rebuild*` directory.
   - The files `.vtop-repair-owned` and `.vtop-repair-lock` come along. They are
     the same files a repaired directory holds when `data_dir` points at it
     directly.
6. **Remove the one-off pod**, and keep the claim:

   ```bash
   kubectl -n <ns> delete pod lost-disk-repair
   kubectl -n <ns> delete configmap lost-disk-client
   ```
7. **Let the StatefulSet start the replica.** The pod now opens the repaired
   volume.

   - Highest ordinal: `kubectl -n <ns> scale statefulset <sts>
     --replicas=<k+1>`, the old replica count.
   - Any other ordinal: recreate the StatefulSet that step 1 deleted, from the
     rendered chart: `helm get manifest <release> | kubectl -n <ns> apply -f -`.
     It takes the running pods back and, with an unchanged template, does not
     restart them. If you cannot do that, `kubectl apply -f
     statefulset-backup.yaml` after deleting `status`, `uid`,
     `resourceVersion` and `creationTimestamp` from it.

   Then follow step 7 above. To read each replica's committed offset, run
   `vtopctl node status` from a copy of the one-off pod that has no `data`
   volume, with every replica in its `replicas` list (and `role: leader` on the
   leader). Do not run `helm upgrade` or touch any other pod of the range until
   the rebuilt replica has caught up.

## If records were already hidden

If a promotion happened with an empty or short replica counted, and the old
leader has not started yet: **copy the old leader's data directory aside before
it starts.** When it returns it discards the records the new leader's log
supersedes, and its copy may be the only one. The node logs it as `discarded N
record(s) from offset X that the epoch E fence kept in dispute`.

## A replica that comes back empty, from v0.12.3

A replica that holds no record at all does not count in an election once the
range is known to have acknowledged records. In the example above, C is refused
and nobody leads until A returns: records 50 to 99 are kept, and the range is
unavailable meanwhile.

**What you see.** The data node that is refused logs `refusing promotion: the
range has acknowledged records, and the replicas in without_records hold none`,
and while it waits, `the range has no leader and this replica is not campaigning
for it` with the same `without_records`, the UUIDs of the empty replicas.
`vtop_broker_promotion_refusals_total{reason="lineage_unproven"}` keeps rising
and `vtop_broker_campaign_withheld` is 1.

**What to do**, in this order:

1. Bring back a replica that holds records, the last leader if you can. The
   range has a leader again within a few lease lifetimes; nothing else is
   needed.
2. The leader then sends the empty replica its records again. If that replica's
   committed offset does not move, rebuild it from the leader (step 5 above).
3. Only if no other replica can come back: `vtopctl node promote-unproven`
   ([the procedure](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures))
   makes one replica you name lead. Every acknowledged record it does not hold
   is lost.

### A pair with one empty replica

In a range of two replicas nobody else can come back. If the pair is recorded in
metadata (`vtopctl meta set-replica-set`) and has been [led
since](#led-with-the-whole-log), the replica that kept its disk leads again by
itself. If it is not, the range waits, where v0.12.2 and earlier releases elected that replica.

A pair acknowledges a record only when both replicas have it on disk. So the
replica that kept its disk holds every acknowledged record, and `vtopctl node
promote-unproven` naming it loses none of them, if **one** of these is true:

- it was the range's last leader (the last promotion `vtopctl meta transitions`
  lists as established);
- the range has always been these two replicas.

If neither is, the other replica may have held records this one never received.
That happens when a range of one or three replicas was changed to a pair, and this
replica had not caught up before the other lost its disk. Restore the lost disk
or a backup if you can, before you accept the loss. The same holds if the replica
you name was itself restored from an older copy.

Both replicas must run, the empty one too: the override counts its answer, it does
not do without it. It needs metadata feature level 8. Afterwards wait until the
empty replica has caught up, record the pair with `set-replica-set`, and restart
the leader once so that the range has been led under it: the next lost disk then
needs no override.

#### Led with the whole log

The range has been led under a set once there was a promotion after the set was
recorded, in which a majority of the set held every record the new
leader held. One promotion under load may not be enough: if the follower was one
record behind at that moment, it does not count. Wait until the follower has
caught up and restart the leader, so that the next promotion shows it. `vtopctl
meta set-replica-set` asks for the same before it accepts the next change.

### What is still not covered

- A replica that holds some records again: one that is being refilled, a
  repaired copy that stopped short of the leader's last record, or a restored
  backup or snapshot. Before v0.13.4 it counts with the records it has. From
  v0.13.4 some of these are covered: see
  [the next section](#a-replica-that-comes-back-with-older-records-from-v0134).
- A range that nothing says has records. The candidate knows of them from the
  boundary an earlier promotion recorded in metadata, or from a committed offset
  a leader sent it. A range that has had only its first leader, whose remaining
  replicas saw no committed offset, looks like a new range.
- A range whose recorded set was reduced to the empty replica itself. It has
  nobody to ask, so it leads with nothing. Do not remove the replica that holds
  the records, even while it is down.
- An election in which the candidate still runs v0.12.2 or older. The candidate
  applies the rule, so it applies on each data node as soon as that node is
  upgraded.

### What it costs

A replica that is empty because it never received a record is
treated the same, since it cannot tell. So with three replicas, one down and one
empty, the third does not lead, even if it was the last leader. In a set of two
or four replicas that is [recorded in metadata](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
and has been [led since](#led-with-the-whole-log), one empty replica does count,
because the election then still finds every acknowledged record. If the set is not
recorded, it does not.

A range that has just grown can wait too, because the new replica is empty:

- from two replicas to three, if the old leader holds a record its follower had
  not received, or is down;
- from three to four, if fewer than two of the replicas that answered the last
  promotion before the change (`vtopctl meta transitions` lists them) are up and
  hold no more than the candidate. A replica can be missing there because it was
  down or because its disk was full.

In both cases [restart the old leader with the new
set](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures). It holds every
acknowledged record, but it leads only if these are up as well:

- from two replicas to three: its follower from before the change. The new
  replica does not count.
- from three to four: one other replica that answered the last promotion before
  the change, and any third one. That may be the new replica.

If they are not, the range waits until they are back, and nothing is lost
meanwhile.

## A replica that comes back with older records, from v0.13.4

At metadata feature level 6 or higher, a leader running v0.8.0 or later records
a verdict on the history of each replica that answered the election. A candidate
running v0.13.4 or later needs these verdicts to use the election record.
Raising the feature level leaves older, offset-only records unchanged.

Only an answer whose history agreed with the candidate's (`Agreed`) or was
brought into agreement (`Reconciled`) can establish a confirmed position.
An `Unknown` verdict tells the candidate nothing about which records the
replica held, so that answer contributes no position.

For each qualifying answer, the confirmed position is the lower of the
replica's reported offset and the election boundary (the offset up to which
the range is settled), subject to [these exceptions](#what-is-not-covered-by-it).
If it answered with less than it had confirmed before, and was counted because every
replica answered, the earlier position stays, with the epoch it comes from.
A replica that holds some records, but fewer than that, has lost some since,
perhaps newer ones too. It does not count in an election until it holds as many
again.

It does count if every replica of the set answers, the histories of all of them can
be compared with the candidate's, and none holds more records than the candidate.
Then no disk has a record that the candidate lacks, and waiting would bring nothing
back. What no replica holds any more is lost either way.

**What you see.** A data node that asks for votes logs `a replica holds less than it
confirmed when it answered an earlier promotion`, at most every 30 seconds, with the
`replica`, what it `holds`, what it `confirmed` and `confirmed_at_epoch`. `counted`
says whether it counted this time. If nobody can lead without it, the log says
`refusing promotion: the replicas in behind hold less than they once confirmed`, and
while the node waits, `the range has no leader and this replica is not campaigning
for it` with the same `behind`.
`vtop_broker_promotion_refusals_total{reason="lineage_unproven"}` keeps rising
and `vtop_broker_campaign_withheld` is 1. A node that itself holds some
records, but ends below the last published boundary, is refused with
`reason="below_published"`: it cannot lead at all before another one has filled it. An
empty one is refused with `lineage_unproven`.

**What to do**, in this order:

1. Bring back a replica that holds the records: the last leader, if its disk is the one
   it had. It has to run as a candidate (`role: candidate`), because one with
   `role: follower` never asks for the lease. The range has a leader again within a few
   lease lifetimes.
2. The leader then sends the replica that is behind what it lacks. If its committed
   offset does not move, rebuild it from the leader (step 5 above). **Keep the leader
   up until the replica's committed offset equals its own** (`vtopctl node status`).
   The replica counts again from its confirmed position on, and it may have held more
   than that.
3. Only if no other replica can come back: `vtopctl node promote-unproven`
   ([the procedure](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures))
   makes one replica you name lead. Copy every replica's directory aside first. The one
   you name has to run as a candidate and reach the others. It is refused if it ends below the last boundary
   that `vtopctl meta transitions` lists. Every acknowledged record it does not hold is
   lost. At metadata feature level 12 it is also refused if it lacks records below the mark,
   and if no replica is left that has them, go on with
   [what is lost](#accept-that-acknowledged-records-are-lost-from-v0140). Below level 12, if
   no replica is left that reaches that boundary, follow [disaster
   recovery](disaster-recovery.md). The command needs metadata feature level 8, and the
   rule on this page works from level 6 on: raise the level before you need it.

Find out why the replica has fewer records, also when the range has a leader. Its
disk was replaced and it is still being filled, or the disk was restored from a
backup or a snapshot, or a repair stopped short.

### What is not covered by it

An acknowledged record can still be lost in these cases:

- **Records acknowledged since the last election the replica answered.** If the
  replica still holds its confirmed position, nothing says that it ever held more, and
  it counts. On a range that kept one leader for months, a copy from any time in these
  months is such a case. This is the most likely one, and the reason not to start a
  restored directory.
- **Records the replica held above the boundary of that election.** This is the usual
  failover with a replica that lagged. A and B hold 100 records, C holds 50, and A
  goes down. B is elected with the vote of C, so the boundary is 50, and so is the
  confirmed position of B, although it answered with 100. If B now goes back to a copy
  with 80 records, it counts, also if the copy is from before that election, and the
  records from 80 to 99 can be lost.
- **A replica that is being filled again**, from its confirmed position on and until it
  has caught up with the leader.
- A range that has had only its first leader, which was elected when the range was
  empty.
- A replica that did not answer the last elections, because it was down. What it held
  is not recorded.
- After an epoch was granted to a node that may not hold every settled record: one
  that did not answer the election the position comes from, or did not agree with the
  leader there. Such a node can cut records from a healthy replica, so the recorded
  numbers say nothing from then on, until the replica answers a next election. If it
  answers that one with fewer records than it once held, only those count as confirmed.
  For an epoch of its own a candidate knows where it can have cut: where the records
  of an epoch begin in its own log. So if the candidate did not answer that election, a
  copy that ends exactly there still counts, unless another replica that answered it
  is up and holds what it confirmed.
- After the replica set was recorded anew, after a promotion with
  `promote-unproven`, or after an election recorded without verdicts (metadata
  feature level below 6 or a leader older than v0.8.0). The replica must answer
  another election that records the verdicts before it has a confirmed position again.
- An election in which the candidate still runs v0.13.3 or older.
- A metadata tier that was restored from an older copy. It may have forgotten the
  last elections too.

### What it costs

With three replicas, one down and one behind, the third does not lead, even if it has
every record, because it cannot know that. v0.13.3 and earlier releases elected it. The
same holds for a set of four with one down and one behind. In a pair, one that is
behind and the other one up make every replica of the set, so the other one leads.

Even with every replica up the range can wait: if one of them has no usable epoch
history, or the histories of two of them cannot be compared, or one holds more than the
candidate and cannot lead itself. A repair needs a leader, so `promote-unproven` is the
way out then.

That is also so if a leader lost records while it was running, stopped for it, and the
third replica is down. The replica that holds the records may then not count the one
that lost them, and waits. If you know that it holds them all, as the follower that
acknowledged every record with that leader does, `promote-unproven` naming it loses
nothing.

There are two known ways in which the rule can call a healthy replica behind. In the
first, a metadata tier was put back from an older copy, so that it names another holder
for an epoch than the one that led. In the second, another replica's disk went back to
an older copy, in a set of five or more. Nothing is lost by it: the range leads again
when every replica answers, and `promote-unproven` is there if one cannot.

These rules were tested with the real election and replication code over simulated
disks. A disk was put back on real processes only at metadata feature level 12, where
[the next section](#what-the-leaders-reported-from-v0140) applies too.

## What the leaders reported, from v0.14.0

The two rules above know what a replica held at the last election. At [metadata
feature level 12](../reference/compatibility.md#level-12-replica-positions) the leader
also tells metadata, with every renewal of its lease, up to where each replica
confirmed records, and up to where a majority did. The second is the **mark**: every
record below it was acknowledged, or could have been. `vtopctl meta replica-positions`
shows both. An election uses them in three ways:

- **A node whose log ends below the mark does not lead.** The refusal is
  `below_published`.
- **A replica that holds less than it confirmed does not count**, as in [the section
  above](#a-replica-that-comes-back-with-older-records-from-v0134), until it holds as
  much again. This position is newer, and it is there also when the range has had only
  its first leader.
- **A node that has another record at the mark does not lead**, although it has enough
  of them. Each position says in which epoch its last record was written. If the
  leader that reported it wrote that record itself, every copy has that epoch, and a
  node with another one lacks the record. The refusal is `below_published`, and
  `promote-unproven` does not change it.

There is one case in between. A leader also reports a mark whose last record an earlier
leader wrote. A replica that got that record from a release before v0.8.0 can have
another epoch for it. So a node with another epoch there may have the same record, or
another one. A replica with the recorded epoch can lead as soon as a majority has
answered, and then it settles this. The node with another epoch leads only
once every replica of the set has answered, with a history that
agrees with its own and no more records than it has. Until then the refusal is
`lineage_unproven`, and the log says `its record before offset ... is of epoch ..., and a
majority confirmed one of epoch ... there`, with the replicas it waits for in
`not_in_agreement`. Bring those back. **`promote-unproven` ends this wait too, and here it
can lose acknowledged records**: one of those replicas may hold them, and this node not.
Use it only if none of them can come back.

**In all these cases no other replica discards a record because of this node.** A node
that stands for election normally sends its epoch history, and the others discard what it
shows to be replaced. A disk that went back can show that of an acknowledged record. So a
node first reads what was reported, and the last boundary that a promotion published. If it
is at odds with the report in one of these ways, or ends below that boundary, it asks for
the votes without its history. So it does too if none of the last 4,096 epochs of the range
says which boundary that is, and there were older ones. It sends the history only after the
answers let it lead, and only to the replicas that answered: everybody agrees with it, or
the answers are enough under the word of an operator who named it. So naming a replica that
ends below the mark, or has another record there, with `promote-unproven` costs nothing: it
is refused, and the others keep what they have.

A range with one replica compares its own log with the mark before it serves, if it was
once recorded with more replicas. It has nobody to wait for, so only what is certain
holds it back: a log that ends below the mark, or another record there.

**If the records are lost for good**, no replica can lead any more, by design. An operator
has to [accept the loss](#accept-that-acknowledged-records-are-lost-from-v0140).

**What it still does not cover:**

- Records acknowledged since the last report. A leader reports with each renewal
  (every 5 seconds with the default lease), so a replica that lost only those counts. It
  can also lead, and make the others discard them, if its old copy has another record
  there of a newer epoch.
- A mark with epoch 0. The leader could not say the epoch, or the range was promoted
  with `promote-unproven` by a replica without a history. Then only the offset is
  compared, and a node with as many other records as the mark says can lead. Its
  candidacy then also makes the others discard theirs. The next leader that knows the
  epoch fills it in.
- A replica that is being filled again, from its position on and until it has caught up.
- A leader that does not report: one of an older release, one whose lease was granted
  without an end, and a range with one replica.
- A range with fixed roles (`role: leader`). Nobody elects that leader. It sends its
  history to its followers as soon as it connects to them, before it compares anything, and
  without a `lease` it never compares. If its disk went back to an older copy, they can
  discard acknowledged records. Do not start it on such a disk.
- A metadata tier that was restored from an older copy, as above.

**What it costs.** With one replica down, a range can wait where it did not before: for
the replica that holds the records. That is what the rule is for. A healthy range does not
wait: what a majority confirmed is on every replica that can be elected with its vote. If
metadata does not say what was reported, nobody leads until it does, as with the recorded
boundaries.

This was tested with the real election and replication code over simulated disks, and on
real processes on one machine: [live-chaos scenario 42](../LIVE_CHAOS_VALIDATION.md) puts
disks back to older copies at feature level 12, and then accepts a loss with the command
below. It has three replicas and a range of 160 records.

### Accept that acknowledged records are lost, from v0.14.0

This is the last resort, for a range that has no leader because every disk that had some
acknowledged records is gone. Do these in order, and stop as soon as the range has a
leader.

1. **Bring back every replica whose disk may still hold the records**, on the disk it had,
   as a candidate (`role: candidate`). If one of them holds them and a second replica
   counts, it leads. Wait some lease lifetimes. If it does not lead although it holds them,
   step 4 says so, and what to do.
2. **Stop the replicas and copy every replica's data directory aside**, also the ones that
   look useless. Later the other replicas discard what the named one does not have, and a
   copy is then the only place where a record can still be found. **Delete no
   file**, neither in the directories nor in the copies. Start the replicas again.
3. **Look for a backup of a replica's data directory that reaches the mark.** The mark is
   what `vtopctl meta replica-positions` shows for the range. Here, and only
   here, a restored copy is better than none: nobody else has the records. Restore it into a
   new, empty directory, never over the one that the replica has. Point that node's
   `data_dir` at it, and start it as in step 1. The Helm chart fixes `data_dir`: there you
   hold the pod, put aside what is on the volume, and move the copy into its root, as in
   [the Kubernetes steps](#on-kubernetes-the-helm-chart).

   A backup that ends below the mark can still be worth it, if it ends above every replica
   that is left. It does not lead by itself, but fewer records are lost if you name that
   replica in step 4.
4. **See what is lost.** This changes nothing:

   ```bash
   vtopctl node accept-lost-records --meta-config <meta client yaml> \
     --topic <topic uuid> --range <range uuid> \
     --replica <node uuid> --replicas node-client.yaml
   ```

   `node-client.yaml` has to list every replica of the range. The command prints the mark,
   who holds the lease, what each replica once confirmed, what each holds now, and which
   records `--replica` lacks. It prints no command to go on with without `--replicas`, or
   while the replica that you name does not answer: start that one, or run this where it can
   be reached. Nor if the range has a leader: then it says until when the lease runs. If that
   leader is gone, run it again after that. Its lease can also have no end. Then
   [release it first](troubleshooting.md#a-range-without-a-leader-after-its-node-restarted).

   **If one of the replicas holds the mark, no loss has to be accepted.** The command says
   which one, and prints nothing to go on with. Run that one as a candidate. It leads
   by itself once every replica answers with a history that can be compared, and none holds
   more. With one of them down it does not, if the others have new disks, hold less than they
   confirmed, or have no epoch history. So if it does not lead within some lease lifetimes,
   name it with
   `vtopctl node promote-unproven`
   ([the procedure](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)). If no
   other replica can answer, then start one on a new, empty directory. If the
   replica has an epoch history, no record up to the mark is lost by that. Only the offset
   was compared if it has none, if the mark is of epoch 0, or if a promotion published more
   than the mark: the command says so then. Newer records were not reported, and can be lost.

   **If that replica can never lead**, because it is not in the recorded replica set or its
   disk is failing, put it back in the set, or copy its log to a good disk if it can be read.
   Only if you give it up, stop it and run this again. As long as it answers, no other
   replica leads by an accepted loss.

   Otherwise run it for each replica, and name the one that lacks the fewest:

    - `at least N acknowledged record(s)` are the ones behind the end of its log, up to the
      mark. Newer ones were not reported.
    - `Its records from offset N on may be others than the acknowledged ones` counts more
      than the end of its log. That replica has records of a leader that lost the range
      before they were acknowledged, and none of the acknowledged ones from there on is
      certain. So a shorter log without that line can be the better choice. The line is there
      if the recorded epochs, the promotions in metadata or the history of another replica
      show it. Without an epoch history nothing can show it.
    - `It reaches the mark` is a replica that may have the acknowledged records, or others in
      their place. `promote-unproven` is enough for it, and accepts no loss up to the mark.
    - `it may hold the records` is a replica that had a part in the range once, and was not
      asked or did not answer. Look for its disk before you go on.
    - `While it answers, no loss ... is used` is a replica that reaches the mark, by where its
      log ends on the disk, and does not show that it has other records there. It may have the
      acknowledged ones. So the one that you name does not lead while this one answers, and
      nobody discards anything. Let this one lead. Stop it only if it never can, or if you
      know that its records are others.
    - `While it answers, ... leads only if` is a replica whose log ends above that of the one
      you named, and below the mark. Name that one if it lacks less. If not, stop it, and
      start it on a new, empty directory after step 5. Running, it can keep the one you named
      from leading, because a majority has to end no higher than the new leader.
    - `Its disk has more` is a replica that keeps records which the last candidate did not
      have. `vtopctl node status` leaves them out of its offset.
    - `no promotion has used it yet` is a statement that somebody made before: a loss that was
      accepted, or a replica that was named with `promote-unproven`. A new one takes its
      place. The printed command names it with `--replaces`, so that nobody's word is
      replaced without notice.

   To look at the histories yourself:

   ```bash
   vtopctl meta transitions --config <meta client yaml> \
     --topic-uuid <topic uuid> --range-uuid <range uuid> --replicas node-client.yaml
   ```
5. **Accept the loss.** Step 4 printed the command, with the mark that it showed:

   ```bash
   vtopctl node accept-lost-records --meta-config <meta client yaml> \
     --topic <topic uuid> --range <range uuid> --replica <node uuid> \
     --replicas node-client.yaml \
     --accepted-mark <offset>@<epoch> --i-accept-data-loss --operator <you>
   ```

   The replicas are asked once more, and nothing is sent if one of them holds the mark by
   now, if somebody leads, or if there is a statement that is not the one in `--replaces`.

   **The clock of your machine counts.** Whether the last lease has run out is judged by it.
   If it is ahead, a leader that is there can look gone, so the command looks for 6 seconds
   whether the lease is renewed. That is enough for the default
   `renew_interval_ms` of 5 seconds. If yours is longer, compare the clock with those of the
   data nodes first. If it is behind, a lease that has run out can look live. Metadata
   refuses the command if your clock is more than 6 seconds ahead of or behind that of its
   leader. Set it right then, and run the command again.

   Metadata also refuses it while the range is led, and if more was
   acknowledged since step 4: go back to it then. The acceptance is recorded with your name
   (`promotion.attest` in the audit log). Until it is used, step 4 shows it. A command that
   got no answer is repeated with the `--request-id` that it printed. Metadata answers an id
   that it knows as it did the first time, so a new attempt after a refusal goes without it.

   **To take it back** before it is used, run `vtopctl node promote-unproven` for the replica
   that has the records, if one turned up. The newer statement replaces the older one.
6. **Wait for the leader.** The named replica leads at its next attempt, if it is a
   candidate and a majority of the replicas, itself included, answers and ends no higher than
   it. **With three replicas one other has to answer, with five two others.** If too few are
   left, start as many as are missing now, each on a new, empty directory. **Run step 4 again
   first**: a replica can have come back since. If one holds the mark, take back the
   acceptance as above and let that one lead. The answers of the empty ones count
   because you accepted the loss, and the new leader fills them. If retention has removed the
   start of its log, it cannot: rebuild them as in step 7. No write is acknowledged until a
   majority has caught up. Do not start them before step 5. The Helm chart fixes `data_dir`, so
   there you make the root of the volume empty instead: hold the pod, and put aside what is on
   the volume, as in steps 1 to 3 of
   [the Kubernetes steps](#on-kubernetes-the-helm-chart). Do not delete the claim.

   If the named replica does not lead although enough others answer, read its log. `refusing
   promotion: an operator accepted for this node that acknowledged records are lost, and the
   replicas in holders answer and may have them` means that the acceptance was not used, for
   the sake of the replicas in `holders`. Nobody discarded a record. Go back to step 4 for
   them.

   `vtopctl meta transitions` shows the promotion as `ATTESTED`, with the mark that was given
   up. What was recorded for the range before is gone then, and it begins again from what that
   replica has.
7. **Look at the other replicas.** They follow the new leader, and discard what it does not
   have. So **do not start a disk with the records that turns up only now**: as soon as it
   follows, they are gone from it too. Keep it, or a copy of it. `vtopctl segment compare`
   shows what it has that the range lacks, and a producer can send that again.

   A replica that knows that more was acknowledged than the leader has does not discard it. It
   takes no new record either, and `vtopctl node status` shows an offset for it
   that does not follow the leader's. [Rebuild it from the new
   leader](#when-a-replicas-disk-is-lost-steps) (`vtopctl node repair` with `--seal-tail`,
   into a new, empty directory).
8. **Tell those who use the range.** A consumer can have read records that are not there any
   more, and new records take their offsets. Producers that were told the records are
   stored will not send them again by themselves. `vtopctl segment compare` shows where
   two copies of step 2 differ.

Until the replica named in step 5 leads, another one can still lead, if it has every record
up to the mark and a majority counts for it. Then the acceptance is used up without an
effect, and none of these records is lost.

The command needs metadata feature level 12. Below it, no mark is recorded, and
`promote-unproven` is the way out. It does not help a replica that ends below the last
boundary that `vtopctl meta transitions` lists.

## What not to do

- Do not start a replica on an empty directory, a new disk, or a restored copy. The one
  exception are the steps to [accept a loss](#accept-that-acknowledged-records-are-lost-from-v0140),
  which say when: a restored copy in step 3, and empty directories in steps 4
  and 6.
- Do not delete files from a data directory to free space or to get past an
  error. A missing segment is a lost record, not clutter.
- Do not hand-edit or copy `epochs`, `committed-floor` or `fencing-epochs*`
  from another replica into a directory. They describe that directory's own
  records.
- Do not rebuild two replicas of one range at once.
- On Kubernetes, do not delete a replica's data volume claim, and do not run
  `helm upgrade`, while the range is short a replica. Hold the pod first.

## What is planned

A fix is planned so that a replica with new, empty or older storage is not
counted in an election until it has caught up with everything it may have
acknowledged. Until then, the steps above are the protection for the cases that
are [still](#what-is-still-not-covered) [not covered](#what-is-not-covered-by-it), also
[from v0.14.0 on](#what-the-leaders-reported-from-v0140).

# The metadata group runs and has no leader

This page is for the cluster plane. It is for a metadata group whose voters all
run and reach each other, and that elects no leader for minutes. It uses two
commands on the directories of stopped voters: `vtopctl meta raise-term` and
`vtopctl meta compare-voters`.

Without a leader no lease is renewed, so the ranges stop taking writes when their
leases end. Records that were acknowledged stay where they are. There is time to
do this slowly.

**The page has steps for one case only:** the comparison in step 3 names the voters
to use. If it does not, there are no tested steps. Then nothing is changed.

## Is it this?

Ask every voter with `vtopctl meta status`. It is this only if all of these are
true:

- Every voter answers. If one is down, start it first, on the disk it had:
  [VtopMetaRaftStopped](runbooks.md#vtopmetaraftstopped).
- No voter leads, or more than one says that it does and none commits, for more
  than five minutes. An ordinary election takes seconds.
- The peer ports are open between the voters, and the certificates are good.

It cannot be repaired with this page if the disk of a voter is gone, or if a change of the
voters has begun and is not done. Step 3 says no then.

Two causes are known. They can come together:

- **The saved terms of the voters are far apart.** A voter follows a term only up
  to a limit that goes by its clock. The log of a voter then says that a request
  of another one is refused because its term is above the limit.
- **One voter or more saved itself as the leader, without an election.** A release
  before v0.12.17 could save that. Such a voter starts as the leader and never
  asks for a vote.

Before you go on:

1. Compare the clocks of the voters, and set the ones that are wrong. A clock that
   was behind counts at once. Wait five minutes, and look again.
2. If the refused messages come from a node that is not a voter of this group,
   stop it or block it first:
   [After you remove a metadata node](../deploy/cluster-plane.md#after-you-remove-a-metadata-node).
3. Bring every voter to v0.12.17 or newer, and start it once. The commands rely on
   the lock that a node takes on its directory from that release on.
4. Look for two warnings in the log of each voter, at its last start.

   `warning: cannot lock`: **the commands refuse a directory that cannot be locked**,
   and nothing switches that off: they could not tell whether a node runs there. If the
   cause can go away, a full disk for example, remove it and start the voter once more. If
   it cannot, because the filesystem has no locks, there is no file of that voter, step 3
   says no, and this page has no way for the group. A node that runs without the lock does
   not stop the commands if they get the lock later: be sure that it is stopped.

   `warning: cannot note this start`: the voter could not leave the mark that shows the
   commands that it ran. The disk is full, or `meta.lock` belongs to another user than the
   node. Mend that, start the voter once more, and look again. While the warning stays,
   the commands do not see it if this voter is started between the steps below.

## Steps

### 1. Stop everything

**First note a number for each range,** while the data nodes still run: the highest
`vtop_broker_meta_fencing_epoch{topic,range}` that any of its data nodes shows on
`/metrics`. It is the newest epoch, the number of a leadership, that the node knows. It
stays there while metadata has no leader, and when the lease runs out. After a restart a
node does not know it until metadata answers. So if Prometheus scrapes the nodes, take the
highest value it has, from before the trouble until now:

```text
max by (topic, range) (max_over_time(vtop_broker_meta_fencing_epoch[30d]))
```

Then stop every data node and every metadata voter, and make sure that nothing starts
one again: `systemctl disable --now <unit>`. In a node with both roles the two stop
together. For containers see [below](#in-containers-without-kubernetes).

**The data nodes have to be stopped too, and stay so until the checks in step 7 are
done.** One that runs asks for a lease as soon as metadata has a leader, and then the
check of the epochs comes too late. And not every one stops taking records without
metadata: a lease that an operator's program granted has no end.

Copy nothing back from a backup.

### 2. Write a file of each voter

When **all** voters are stopped, run this on each of them, as the user of the node's
unit (`vtop` here). The epochs on the disks of the data nodes are read
[in step 7](#the-epochs-of-the-ranges); they do not change while the nodes are stopped.

```bash
sudo -u vtop vtopctl --json meta raise-term --data-dir <data_dir> \
  --cluster-id <cluster_id> --node-id <node_id> > voter-<node_id>-$(hostname).json
```

Take the three values from the configuration of the node on this host. A directory
does not say whose it is: with the id of another node the command works too, and the
file has the wrong name on it. Give the directory with its whole path, from `/` on. The
command refuses any other: step 3 prints that path in the command for step 6.

The command changes nothing. The file has the node id, the cluster id, the path of
the directory, terms, indexes and digests, and nothing of what the entries say.

**Make no file for a directory that is a restored or older copy, or that is on a
disk that was replaced.** Entries the voter acknowledged can be missing from it, and
no command can see that. Step 3 then says that the group cannot be repaired, and
that is right.

**With a large state it takes long.** Every few seconds it says on stderr which entry it
has reached. For a snapshot of 250 MiB reckon with 10 to 20 minutes for each voter, and
with as much for each run in steps 5 and 6. It needs about as much memory as the node itself
([the table](runbooks.md#memory-for-a-large-metadata-state)). Both are estimates and were
not measured. If it is stopped or killed, nothing has changed.

If the command fails for a voter, it says why. A voter without a file cannot be
left away in step 3. If it tells you to start the voter once, do that and stop it, and
then write the files of **all** voters again.

It fails for good if a snapshot does not fit what this voter had. Then a snapshot of
another node took the place of its entries. If the message says that the entries in the log
give another state, there is a second possible reason: an older release applied one of
them differently, and nothing is lost. The command cannot tell which. Go on as step 3
says for a group that cannot be repaired.

**When you have the first file, start no metadata node until step 7**, not even for a
moment, and not one that step 3 leaves out. If one was started, all files are void:
stop it, delete all files, and write those of all voters again. A node that runs can tell
another one that it has an entry and write nothing new, so a client can be told of something
that the files do not show. Three checks help with that:

- Step 3 refuses the files if a voter was started after the file of another one was
  written, or less than 10 seconds before. It goes by the clocks of the two hosts, so it
  does not see every start.
- Step 5 shows whether a voter that is left out was started after its own file was written.
- Step 6 refuses a voter that you use if it was started after its own file was written.

The last two do not go by a clock. None of them is sure to see a start that the voter could
not note (`warning: cannot note this start`), or a start with a release before v0.12.17.

So wait 10 seconds after the last voter was started before you write the first file. If you
looked at the logs and stopped the voters in between, that time is over.

**Were voters removed from the group since the trouble began?** Then look for their
directories before you raise anything, and keep them. A removed node can be the only one
that still has an entry a client was told of. The comparison does not take its file and
does not name it. If you find one that ran as a voter in that time, stop here and ask for
help.

### 3. Compare them

Bring the files to one host:

```bash
vtopctl meta compare-voters voter-1-*.json voter-2-*.json voter-3-*.json
```

It takes one file of **every** voter. If it says `nothing was compared`, something is wrong
with the files. That says nothing about the group. The name of a file has the node id in it,
so a wrong file stays there when the right one is written. **Delete the wrong file first, and
all old files before you write those of all voters again.**

| What it says | What to do |
|---|---|
| A file cannot be used: it is not there, is not such a file, was changed or cut, or has another format | Write that one again, with the same release of `vtopctl` as the others |
| There is no file of a voter | Write it. If there can be none, the group cannot be repaired with this page |
| There are two files of one node, or the files are of different clusters | Look at the values in the configuration on each host. Delete the wrong file, and write it with the right values |
| A node is not a voter | Leave its file away, and do not start that node |
| Two files are of one directory | One was written with the wrong node id or on the wrong disk. Look at both hosts, and write the files of **all** voters again |
| A voter was started after the file of another one was written, or a file is older than a raise | Write the files of **all** voters again, while all of them are stopped |
| A file is not whole | Write that one again |

If it says the same about a start or a raise when all files are written again, a clock is
wrong, or was wrong when that voter was started or raised. Compare the clocks of the hosts and
set the wrong one. If the clock was ahead at that time, start that voter once, stop it, and
write the files of all voters again. After a raise let it run for a minute, so that it saves a
new vote.

Otherwise it has two answers.

**It names the voters to use.** They are a majority of all voters. It gives the term
to raise them to, and the whole command for each of them. It also names each node
that must never start again under its id, with the reason. **No other node of this group
may run either.** That includes nodes that were removed from it long ago, and the command
does not know them: with an old log such a node can win an election.

First it lists each file with its node id and its directory. **Check each line against
the configuration on the host in the file's name.** If one is wrong, delete that file, write
it with the right values, and compare again. Otherwise step 5 can put away a healthy voter.
Then go on with step 4.

**It says that the group cannot be repaired by raising the terms**, gives the reason,
and ends with an error. It does that whenever it is not sure. Then stop here:

- Change nothing. Start no voter and no data node. Keep every directory as it is.
- What is left is a restore. There is no tested way for it.
  [The metadata tier](backup-and-recovery.md#the-metadata-tier) says what an older
  copy can lose, and what to compare before the data nodes start.
- Ask for help with the files from step 2 at hand.

**The answer is also no if a voter was only away for long,** although nothing is wrong with
the group. `applied` in one file is then some thousand below the others, and the reason is
mostly this one:

```text
node 3 has applied entries through 41210, and it cannot be shown that node 1 has the same ones
```

It can also be this one:

```text
nodes [1, 2] show no entry after which all of them have the same state, so it is not known
whether what their logs no longer have is the same
```

The others no longer have the entries that this voter ends with, so nobody can show that
they are the same. It can happen from about 1,000 entries behind on, and is likely from
5,000 on. A busy cluster writes those in minutes. It matters even more how far back the logs
of the good voters go: one that was sent a snapshot not long ago has a short one. Do not raise
anything by hand, and do not leave that voter's file away: it can be the one that has something
that the others lost. Say which voter was away, and since when, when you ask for help.

### 4. Know what the comparison does not see

Read this before you raise anything. A raise cannot be taken back.

- **An older copy of a directory** looks like a voter with fewer entries. Be sure
  that each file comes from the disk the voter always had.
- **An entry that was on a majority and is no longer.** A voter that led without an
  election can have taken it off the others. The comparison finds it if a voter still
  shows that it had applied it. It does not if that voter took a snapshot of the wrong
  leader since, or was removed. **Then an entry that a client was told of can be gone,
  and the comparison names voters to use all the same.** In a model it missed about eight of
  ten such cases. The raise changes nothing about that. Do the two things below.
- **What happened after the files were written.** A raise is refused if the directory
  has something else than its file, or if its node was started since. It looks at no
  other directory. For the voters that are left out there is the check in step 5.
- **The data nodes.** It compares metadata only.

**Compare the audit records before the raise, and keep the files.** They are not in the
metadata directory, so they stay when a snapshot takes the place of an entry. Take the
[audit files](auditing.md) of all voters, or the audit lines in their logs, also of
the voters that are left out and of removed nodes. Look at the records with the `stage`
`applied`. If the same `correlation.log_index` has two different values of
`correlation.log_term`, two leaders had their own entry there, and one of them is gone from
the group, although a client can have been told that it was done. **A record that only one
node has** can mean the same. This was not tried on such a group.

**If you find one,** raising the terms does not bring the entry back, and does not make it
worse. Before you go on:

1. Copy the metadata directories and the audit files of **all** voters to another disk, also
   of those that are left out. Leave the directories where they are. Start no node on a copy,
   and write no file of step 2 from one.
2. Note each such command: `params.command`, the ids in `params`, and
   `correlation.request_id`. The record does not have all arguments. Ask who gave the command
   for the rest.
3. **If the `action` is `cluster.membership`, stop here and ask for help.** A change of the
   voters or learners can be gone, so the voters in the files may not be all, and the
   comparison did not ask the others.
4. For every other command go on. After step 7 look whether what it did is there. If not:
   [Commands that are gone](#commands-that-are-gone).

**No difference proves nothing.** Many commands have no record: leases (acquire and renew),
promotions, version reports, the splits that a leaseholder asks for, and consumer groups.
Records can be missing too, where a file was rotated away or a node was behind. **A lease
that is gone is the worst of them:** metadata then gives an epoch a second time, and records
that were acknowledged can be lost. Step 7 has a check for it, before a data node starts.

**After the raise, also look at what was done since the trouble began:** topics that were
created, members, feature levels, placements. If something is gone, the same section says
what to do.

### 5. Put the other nodes away

For each node that must never start again under its id, before anything is started:

1. Keep its unit disabled.
2. If it is a voter, check that it did not run after its file was written. Run the command that
   step 3 printed for it with `FIRST`, as the user of the unit. It only reads:

   ```bash
   sudo -u vtop vtopctl meta raise-term --data-dir <data_dir> --cluster-id <cluster_id> \
     --node-id <node_id> --state-id <state id>
   ```

   It has to say that the directory is as it was when the voters were compared.
3. Move its metadata directory away, and keep it.

**Raise nothing before this check has passed for every voter that is left out.** Such a voter
can have something that a client was told of, and an old file does not show it. If the check
fails:

- The directory is not as it was: put back the directories that you moved away, delete all
  files, write those of **all** voters again (step 2), and go on from step 3.
- A process uses the directory: find out which one, stop it, and do the same.
- The disk cannot be read any more: stop here. It is not known what this voter has, and the
  group cannot be repaired with this page. Ask for help.

If it came back later under its id, it could vote again, or keep entries that differ
from those of the others. Nothing would report that.

Then plan the node that takes its place. It gets a **new** id and an empty directory.
Write it into `peers` in the configuration of **every** voter that you use. They read
that only when they start.

### 6. Raise every voter that you use

On each of these voters run the command that step 3 printed for it, as the user of the
unit again:

```bash
sudo -u vtop vtopctl meta raise-term --data-dir <data_dir> --cluster-id <cluster_id> \
  --node-id <node_id> --term <term> --state-id <state id> --confirm
```

- Every voter that you use gets the same number. One raised voter is not enough. Do
  not raise the others.
- Without `--confirm` it checks everything, changes nothing, and ends with an error.
- `--above-the-clock` is in the printed command if the number is above the clock, in
  milliseconds since 1970. That is so when a voter has a term up there.
- If you do not know whether it was done, or if it says that the raise was not completed,
  run the same command again. If it was done, it says that there is nothing to do. It says
  that only if nothing else has changed since the comparison. If the voter was started in
  between, it is refused.

Only the file of the saved vote changes. It keeps its owner and its mode. Each run
with `--term` leaves a record in the [audit log](auditing.md), with the state id. `sudo` drops
the variable that names the file. If you use it, write `sudo -u vtop env VTOP_AUDIT_LOG=<file> vtopctl ...`,
with a file that the unit's user can write.

**If a raise is refused,** start nothing, also not the voters that are raised already.
The command says why. Then compare the whole group again:

1. Move each voter's directory that you moved away in step 5 back to its old place. Its
   unit stays disabled.
2. If a process used a directory, find out which one, and stop it.
3. Delete all files, write those of **all** voters again (step 2), also of the raised ones,
   and go on from step 3. The new term is above the first one, so all of them are raised again.

### 7. Start these voters, and check

Start every voter that you use, and nothing else. Ask each of them with `vtopctl meta
status`, with a client configuration without `peers`. Within a minute all of them have to
show

- the same leader,
- the same term,
- the same `last_applied`.

If they do not, stop them and ask for help. Start no data node.

#### The epochs of the ranges

**Do this for every range, before any data node starts.** Each time a node takes the
leadership of a range, metadata gives it the next epoch. If a lease is gone from the group,
metadata counts on from the old number and gives the same epoch twice. Replicas refuse a
lower epoch than their own, but not the same one. Then two different records can be taken for
one. From v0.13.0 a data node passes over the numbers that were used, up to 256 of them, and
counts them in `vtop_broker_epochs_not_used_total`. That does not cover every case, and a
data node of an earlier release does not do it at all
([more about it](backup-and-recovery.md#what-an-older-copy-no-longer-knows)). So check here.

1. Read the newest epoch on the disk of **every** data node of the range, with the node
   stopped. The file `fencing-epochs` in the data directory has them. No `vtopctl` command
   shows it, so this reads the file (GNU `tail` and `od`). It changes nothing:

   ```bash
   sudo -u vtop tail -c +11 <data_dir>/fencing-epochs | od -An -v -t u8 -w16 --endian=big | tail -n 2
   ```

   Each line is an epoch and the offset where it begins. Take the highest **first** number.
2. Take the highest of these numbers and the one from step 1 of the page. The disk is the better
   source: the metric has only what a node knew while it ran.
3. Compare it with metadata, and the members with the replicas that the data nodes have in
   their configuration:

   ```bash
   vtopctl meta range-lease --config <meta client yaml> --topic-uuid <topic uuid> --range-uuid <range uuid>
   vtopctl meta replica-set --config <meta client yaml> --topic-uuid <topic uuid> --range-uuid <range uuid>
   ```

| What you find | What to do |
|---|---|
| `fencing_epoch` is as high as your number or higher, and the members are the same, or it says `no replica set recorded` | Go on |
| Your number is higher, or it says `range not found` and you have a number | A lease is gone. **Start no data node** |
| No number for one of the data nodes: the disk cannot be read, or the file is not there or shows nothing | You do not know. **Start no data node** |
| The members differ | A change of the replica set can be gone. **Start no data node** |

If you may not start the data nodes, keep every disk as it is, and ask for help with the
numbers at hand. There is no tested way to go on.

**This check does not prove that nothing is gone.** An epoch can have been given twice before
you stopped the nodes, and then the numbers are equal. Nobody has tried the check on such a
group. A data node without `lease:` in its configuration has its epoch from there, not from
metadata. Leave it out of the check.

Only when every range is in order, start the data nodes.

**With both roles in one node** (`vtop-node node`) the data role would start together
with the voter, before the check. So start the metadata role alone first, **through the
node's own unit**. It then runs as the right user and has its environment, such as the
key that `transition_mac_key_env` names. Started by hand as root it would leave files in
the directory that the unit's user cannot read, and the node would not start again.

1. Put the block under `meta:` into a file of its own that the unit's user can read, for
   example `/etc/vtop/meta-only.yaml`.
2. Give the unit another command, in
   `/etc/systemd/system/<unit>.service.d/meta-only.conf`:

   ```ini
   [Service]
   ExecStart=
   ExecStart=/usr/local/bin/vtop-node meta --config /etc/vtop/meta-only.yaml
   ```

3. `systemctl daemon-reload`, start the units, and do both checks above.
4. Then go from node to node: delete `meta-only.conf`, `systemctl daemon-reload`,
   `systemctl restart <unit>`. Go on with the next node when all voters show one leader and
   one term again, and `last_applied` on the restarted one has reached the number that the
   leader showed when you looked. The numbers do not stay the same any more, because the
   data roles write, and the term rises when the leader is restarted. If you use only two
   voters, there is no leader while one of them restarts.

### 8. Enable the units again

`systemctl enable <unit>` for every voter that you use and for every data node.
Otherwise none of them comes back after the next reboot. **Not** for the nodes that you
put away in step 5.

### 9. Replace the nodes you put away

1. Start the new node from step 5, and enable its unit.
2. `vtopctl meta add-learner`, and wait until its `last_applied` has caught up.
3. `vtopctl meta change-membership --voters ...`, with the new node and without the
   old one.

Do that for one node at a time. Until then the group has a voter less, and with three
voters it stands still if one more is down.

If a node that you put away has the data role too, its replicas are down. They stay down
until that role runs alone (`vtop-node data --config`, with the block under `data:`, through
the unit as in step 7), or until the replica is [replaced](lost-replica-disk.md). Its data
directory stays where it is.

## Commands that are gone

This is for the commands that you noted in step 4. Look first whether what the command did is
there. If it is, do nothing. If not, most can be given again, after the data nodes run:

- Read the current numbers first (`--expected-generation` and the like). The old ones no
  longer fit.
- Give it the `correlation.request_id` of the record as `--request-id`. If the group did have
  the command, it then answers as it did the first time and does not do it twice. It remembers
  the last 65,536 commands, those for leases too.

**Not these, or not just like that:**

| `params.command` | Why, and what to do |
|---|---|
| `CreateTopic` | Only with the `topic_uuid` and the `root_range_uuid` of the record. Not if a data node has an epoch for the range: the epochs would begin at 1 again. Not if somebody made a topic of the same name since: the name would go to the old one |
| `AttestUnprovenPromotion`, `AcceptLostRecords` | **Never from the record.** It says that records may be lost, and was meant for the replicas as they were then. If the range refuses to elect again, decide anew |
| `ConfirmReplicaRetired`, `ConfirmRetentionExpired` | They say that bytes are deleted. Only if you have looked, and they are |
| `PlanReplicaRetirement`, `PlanRetention` | They allow a deletion. Decide anew. If the bytes are gone already, ask for help |
| `RegisterSealedSegment`, `MarkSegmentVerified`, `CommitReplacementProof`, `CommitTierEvidence` | They carry what a check has shown. Run the check or the copy again (`vtopctl segment verify`, `vtopctl tier copy`), and take its numbers |
| `SetRangeReplicaSet` | The check in step 7 stops you before this. Ask for help |
| `SetNodeState` | Only if it still fits the node. `dead` cannot be taken back, the node has to register again |
| `SetTopicRetentionPolicy` | It can allow deletion without an archive. Only if that is still wanted |
| `GrantRangeLease`, `ReleaseRangeLease`, `ReleaseRangeLeaseAsHolder` | Not at all. The data nodes ask for their leases themselves |

## In containers without Kubernetes

The steps are the same, with these differences:

- Step 1: a restart policy starts a container again. Set it to `no`
  (`docker update --restart=no <container>`) and stop the container. Step 8: set it back.
- Steps 2, 5 and 6: run `vtopctl` in a new container with the same image, the same user and the
  same volume, and with `vtopctl` as its entry point.
- Step 7, both roles in one node: a new container with the same image, user, volume, network
  and environment that runs `vtop-node meta`. Read the epochs in a container too, with the
  volume of the data directory. The image has `tail` and `od`.

## On Kubernetes

**These steps fit only if step 3 names every voter as one to use, and no node that must
never start again.** The chart starts every pod of the set, and a voter cannot be left
out. If step 3 names one, stop here, keep the StatefulSet at 0, and ask for help.

**And they fit only the separated mode.** In the co-located mode, the default, the data nodes
start together with the voters. So the epochs of the ranges cannot be compared before that
(step 7), and there are no tried steps to start the voters alone. Note the epochs, write the
files of steps 2 and 3, and ask for help before you raise anything.

Each metadata pod has its directory at `/var/lib/vtop/meta`. **The node id is the number of
the pod plus one:** the pod that ends in `-0` is node 1.

1. Note the epoch of each range (step 1 of the page). Stop what sets the number of pods
   back: a GitOps controller (pause it for this release), an autoscaler. Run no `helm
   upgrade` until the end: it brings the pods back.
2. Scale the StatefulSet that has the metadata pods to 0 (its name ends in `-meta`), and the
   one with the data nodes. In the co-located mode that is one set.
3. Start one pod for each metadata claim, with the image of the release, the chart's
   `podSecurityContext`, and that claim mounted at `/var/lib/vtop/meta`. Give it the memory
   limit of the node, or [more](runbooks.md#memory-for-a-large-metadata-state). Run the
   commands of steps 2 and 6 there, without `sudo`. Put the name of the claim into the name
   of the file: it ends in the number of the pod. The pod in
   [A replica's disk was lost](lost-replica-disk.md#steps-for-the-chart) shows how such
   a pod looks. Read the epochs in such a pod too, with the data claim mounted at
   `/var/lib/vtop/data`, which is the data directory.
4. Delete these pods before you scale up. Do not delete a claim.
5. Scale up the metadata pods first, do both checks of step 7, and only then scale up the data
   nodes.
6. Start the controller from step 1 again.

**"Start this voter once" means here:** delete the pods from point 3, scale the StatefulSet up
to its old number, wait until each voter's log is past its start, look there for the two
warnings, and scale to 0 again. All voters start with that, so the files of all of them have to
be written again. In the co-located mode the data nodes ran as well, so note the epochs again too.

**If the command says that `meta.lock` belongs to another user,** `podSecurityContext.runAsUser`
was changed most likely, and nothing is wrong with the voter. The pod from point 3 runs as the
node's user and cannot give files to somebody. With the StatefulSet at 0 and that pod deleted,
run this one once for each such claim:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: meta-owner
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  containers:
    - name: chown
      image: <the image of the release>
      # runAsUser and runAsGroup of podSecurityContext
      command: ["chown", "-R", "10001:10001", "/var/lib/vtop/meta"]
      securityContext:
        runAsUser: 0
        runAsNonRoot: false
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities: { drop: [ALL], add: [CHOWN, DAC_OVERRIDE] }
      volumeMounts:
        - { name: meta, mountPath: /var/lib/vtop/meta }
  volumes:
    - name: meta
      persistentVolumeClaim: { claimName: <the claim> }
```

Run nothing else as root there. When it has completed, delete it, start the voters once as
above, and write the files of all of them again.

A namespace with the pod security level `restricted` refuses a pod that runs as root. Starting
the voter once does not help by itself, because the file keeps its owner. If the message says
that it is `meta.lock` that has the old user, delete **only that file**, in the pod from point 3.
Nothing reads what is in it, and the node makes a new one that is its own. Do this only while the
StatefulSet is at 0. Then start the voters once, and write all files again. If it is
`meta.hardstate` that has the old user, leave it alone and ask for help.

## What not to do

- Do not delete the file `meta.hardstate`, and do not edit it. The voter would vote
  again in terms where it has voted. If the file is lost, so is the vote: the command
  says so, and there is no file of that voter.
- Do not restore a metadata directory from a backup.
- Do not start a voter empty under its old node id.
- Do not start `vtop-node` by hand as root on the directory of a voter.

## How sure this is

- Tests with three real voters on one machine show the two causes, a group that goes on
  after the raise, a voter that lacks committed entries and is left out, and voters with
  different entries, which the comparison refuses
  (`crates/vtop-meta/tests/vote_bound.rs`).
- The rule of the comparison was tried on random histories of groups in two small models.
  A voter it named never removed an entry that a client was told of, except in the cases
  that step 4 and step 2 name. A model is not a cluster.
- The checks of the times of starts and files were tested with made-up times, not on hosts
  whose clocks differ.
- Not measured: how long the commands take on a large state, and how much memory they need.
- Not tried: the comparison of the audit records in step 4, the check of the epochs in step 7,
  and giving a command again.
- Not run: the steps for containers and for Kubernetes, the start of one role alone out of a
  node with both, the pod that changes the owner, and the replacement in step 9 after a raise.

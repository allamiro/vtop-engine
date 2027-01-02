# Upgrades

VTOP is at 0.x: a minor version may break compatibility. Two rules hold for
every upgrade.

- **Upgrades are tested.** CI checks that a data directory written by the
  newest patch of each released minor series (v0.2 onwards) opens under the
  current build, serves its records byte for byte, and still serves them after
  a restart ([`scripts/upgrade-compat.sh`](../../scripts/upgrade-compat.sh)).
- **Downgrades are not supported**, except for what the
  [compatibility matrix](../reference/compatibility.md#downgrade) records for
  the previous release: the state ledger, its prune digests and the audit
  trail. A newer release may write data an older one cannot read, and nothing
  else tests that path. Going back means a fresh directory, or a verified
  backup taken before the upgrade. That holds for the state ledger. Do not put
  back an older copy of the metadata nodes' directories: it can lose
  acknowledged records ([The metadata tier](backup-and-recovery.md#the-metadata-tier)).

The source for this page is the release notes in the [roadmap](../ROADMAP.md);
read the section for the release you are moving to. What each format
promises, and the rules for changing one, are in the
[compatibility policy](../reference/compatibility.md); which releases get
fixes is in [Versioning and support](../SUPPORT.md).

## Upgrading from v0.13.3 to v0.13.4

A patch release. There is no config, format, ledger schema, frame, default or feature-level step, and no
migration. The image's `latest` tag moves to 0.13.4. The Helm chart is 0.7.29. No template, value or
alert rule in it changed. Archive engines are not affected by the faults that it fixes.

> **Coming from v0.13.2 or older,** go straight to v0.13.4. Follow the steps
> [for v0.13.3](#upgrading-from-v0132-to-v0133), those [for v0.13.2](#upgrading-from-v0131-to-v0132) from v0.13.1,
> those [for v0.13.1](#upgrading-from-v0130-to-v0131) from v0.13.0, or those
> [for v0.13.0](#upgrading-from-v012x-to-v0130) from v0.12.x, with v0.13.4 in place of the release they name. Before
> you restart any data node, do step 1 for v0.13.3 and look for `range.segment` (step 1 for v0.13.2).
> The steps below apply from every release, above all step 1: let every replica catch up.

1. **Restart one data node at a time, and let every replica catch up before the next restart.** On each range, the
   follower's committed offset must equal the leader's (`vtopctl node status`). This matters more than before: with
   three replicas, **a range that needs a new leader now waits if one replica is down and another is known to have
   lost some of its records**, for example because its disk was replaced and is still being filled (from metadata
   feature level 6 on, see step 2). In rare cases it waits [with all replicas
   up](lost-replica-disk.md#a-replica-that-comes-back-with-older-records-from-v0134). Up to v0.13.3 it elected a
   leader that may have lacked acknowledged records.
2. **Replace the binaries or the image of every data node.** Stop each with SIGTERM. The order does not matter
   otherwise, and nodes of v0.13.3 and v0.13.4 can run side by side (from the code, not run). A range has the first
   rule, that a leader which lacks records stops, once every node that can lead it runs this release. The second, that
   a replica known to have lost records does not count, is kept by a candidate that runs this release. It also needs
   **metadata feature level 6 or higher**, and uses only the elections recorded since by a leader of v0.8.0 or later.
   A new cluster starts at level 3. Once every metadata node and every data
   node runs this release, `vtopctl meta enable-features --level 6` raises it. The raise is permanent.
3. **Replace the metadata nodes,** one at a time. Wait until the group has a leader and the node has caught up
   (`vtopctl meta status`) before the next one. An earlier release can have left a node without its
   record of what it purged. Such a node writes the right one at its first start with this release. If its disk is
   full, that start fails and says so.
4. `vtopctl` and the engines can follow at any time. Only a `vtopctl` older than v0.8.0 has to be replaced before the
   raise to level 6: it cannot read the elections that are recorded from then on.

### What you can see

- **A range without a leader, and `a replica holds less than it confirmed when it answered an earlier promotion` in
  the log.** The line names the replica. Bring back the one that is down, and run it as a candidate
  (`role: candidate`), because a fixed follower never asks for the lease. The steps are in
  [A replica that comes back with older records](lost-replica-disk.md#a-replica-that-comes-back-with-older-records-from-v0134).
- **A leader that stops by itself** and logs that it is `missing acknowledged records`. The replica that holds them
  can lead next, if it runs as a candidate. The range can be without a leader for about 5 minutes for each node that
  lacks them, one after the other, and a node can do this twice. Do not restart it while it waits: it then forgets the
  wait, and can lead without the records. If the replica with the records needs longer than 5 minutes, stop this node
  until the range has a leader ([The leader itself lost
  records](lost-replica-disk.md#the-leader-itself-lost-records)).
- `vtop_broker_campaign_withheld` is 1 on a node that waits for either reason.

**Neither rule makes it safe to start a replica from an older copy of its disk.** Both close only a part of the gap.
Keep the copy aside: it can be the only one of a record. Rebuild the replica from a leader that holds the records, by
[the steps for a lost disk](lost-replica-disk.md#when-a-replicas-disk-is-lost-steps).

### Before you go back to v0.13.3

No file has to be changed or looked for. The faults are then back. Let every replica catch up first.

## Upgrading from v0.13.2 to v0.13.3

> Install v0.13.4 or a later v0.13 release, not v0.13.3 ([why](#upgrading-from-v0133-to-v0134)). Do step 1 below
> first, and then the steps of that section.

A patch release. There is no config, format, ledger schema, frame, default or feature-level step, and no
migration. The image's `latest` tag moves to 0.13.3. The Helm chart is 0.7.28. No template, value or
alert rule in it changed.

> **Coming from v0.13.1 or older,** go to v0.13.3 at once. Follow the steps
> [for v0.13.2](#upgrading-from-v0131-to-v0132), those [for v0.13.1](#upgrading-from-v0130-to-v0131) from v0.13.0,
> or those [for v0.13.0](#upgrading-from-v012x-to-v0130) from v0.12.x, with v0.13.3 in place of the release they
> name. Before you restart any data node, do step 1 below and look for `range.segment` (step 1 for v0.13.2).

1. **Is there an idempotent Kafka producer that writes more than 2,147,483,647 records to one partition
   without a restart,** on a replicated range or on a single node? At 10,000 records a second that takes 2.5
   days. The Java client is idempotent by default since 3.0, librdkafka only with `enable.idempotence=true`. A
   partition whose end offset is below that number is not affected.
     - If there is a producer that may be near the number, restart it first. Up to v0.13.2 the batches behind
       that number can be called delivered and be missing.
     - To see whether it has happened, look in the logs of the nodes that led the range for the WARN line
       `kafka produce refused` with `the set's sequences would pass 2147483647`. The records that this producer
       sent right after that batch can be missing although they were called delivered: up to four batches, or more if
       its connection dropped. Compare them with their source and send the missing ones again.
2. **Replace the binaries or the image of every data node, and restart,** one node at a time. Stop each
   with SIGTERM. The order does not matter otherwise. The fix is on the side of the node that leads a
   range, so a range has it once every node that can lead it runs this release.
3. **Replace the engines** at any time. Those that read files or syslog spools read large files faster. The
   metadata nodes and `vtopctl` can follow at any time.

### What you can see

- **A producer that reaches the last sequence number** gets one batch back as failed (`INVALID_RECORD`), as before. The
  batches behind it are now told to retry (`REQUEST_TIMED_OUT`), and the client sends them under a new
  epoch. A batch that does not get through before the client's `delivery.timeout.ms` comes back to the application as
  failed, as with any retry. The Java client can also stand still on the partition until then, if it did not hear of the
  refusal. The node writes a WARN line that says `this producer used up its 2147483648 sequences`. What is left in the
  Java client is in the [known limitations](../reference/limitations.md#known-limitations).
- **Engines** read a large file in pieces of up to 256 KiB instead of 8 KiB. What is archived, the positions
  and the digests are the same. A source reads eight files at once, and the buffers for them take at most
  4 MiB together.

### Before you go back to v0.13.2

No file has to be changed or looked for. The fault of the producers is then back: restart an idempotent
producer that may be near 2,147,483,647 records to one partition before you go back, and again before it gets
there.

## Upgrading from v0.13.1 to v0.13.2

> Install v0.13.4 or a later v0.13 release, not v0.13.2 ([why](#upgrading-from-v0132-to-v0133)). Do step 1 of that
> section first. Let every replica catch up before each restart
> ([step 1 for v0.13.4](#upgrading-from-v0133-to-v0134)). The other steps are the same.

A patch release. There is no config, format, ledger schema, frame, default or feature-level step, and no
migration. The image's `latest` tag moves to 0.13.2. The Helm chart is 0.7.27. No template, value or
alert rule in it changed. Archive engines and metadata nodes carry none of the three faults that it
fixes, so for them it changes nothing.

> **Coming from v0.13.0 or v0.12.x,** go to v0.13.2 at once. Follow the steps
> [for v0.13.1](#upgrading-from-v0130-to-v0131), or those [for v0.13.0](#upgrading-from-v012x-to-v0130) from
> v0.12.x, with v0.13.2 in place of the release they name. Do step 1 below first, before you restart any
> data node.

1. **Look for a file `range.segment` in the data directory of every data node.** Only a range that
   v0.1.0 or v0.2.0 created has one. If there is none, go to step 2. If there is one, retention can have
   left that range with a gap between its files. A node that still runs does not show it, and refuses the
   range when it starts again, with v0.13.1 as with v0.13.2. So for such a range:
     - Upgrade one replica at a time, those that follow first and the leader last. Wait each time until
       the range has a leader and the replica has all records again.
     - If a replica is refused, rebuild it from the node that leads the range now, before you go on. The
       steps are in the [runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures), under "A
       range whose first file is `range.segment` is refused after a restart". Delete nothing. If the node
       has the metadata role too, its voter is down until then, so take no other node down.
     - If the range has a single replica, or no `lease` block, nothing else leads it while its leader is
       down. Stop that node, copy its directory away, and start the new release. Only a start shows whether
       the range has the gap. If it is refused, keep the copy, and move nothing before you have followed the
       numbered steps of the same point in the runbook. They find out whether records are lost: from the
       retention bound of that time, from the sizes of the files, and from the other replicas.
     - If you know that a replica's log was once cut to offset 0 and it still has `range.segment`, rebuild
       it also if it opens.
2. **Replace the binaries or the image of every data node, and restart,** one node at a time. Stop each
   with SIGTERM. The order does not matter otherwise. Both fixes for producers are on the side of
   the node that leads a range, so a range has them once every node that can lead it runs this release.
   Then replace the metadata nodes, the engines and `vtopctl` at any time.

### What a producer can see

A Kafka client that sends a batch again after 65,536 or more newer records of its own was told at once that
it is delivered (`DUPLICATE_SEQUENCE_NUMBER`). It is now told so only when a majority holds the batch, and
until then to retry (`REQUEST_TIMED_OUT`). With a majority up, that takes one round trip to the
followers as a rule, and longer if they have to catch up first. In one case it lasts until somebody writes a
new record to the range ([known limitations](../reference/limitations.md#known-limitations)). If nobody does,
the client gives the batch back to the application as failed once its `delivery.timeout.ms` has passed,
although a majority may have it.

No metric changed its name. The WARN line `native produce held: an earlier set of this producer failed
part-way at sequence` now says `failed at sequence`: match on `native produce held`. The error for a gap
behind `range.segment` has a longer text.

### Before you go back to v0.13.1

Stop the node first. Then look in its data directory for a file `range.retention-intent` or
`range.truncate-intent`. It says that a removal was stopped half way. On a range that v0.1.0 or v0.2.0
created, v0.13.1 would then leave a range that does not open, also if `range.segment` is already gone. If
there is such a file, start v0.13.2 once more, wait until the range is open, stop it and look again. If the
range is refused, rebuild it first. Without such a file there is nothing to do.

## Upgrading from v0.13.0 to v0.13.1

> Install v0.13.4 or a later v0.13 release, not v0.13.1. Before you restart a data node, do
> [step 1 for v0.13.3](#upgrading-from-v0132-to-v0133) and [step 1 for v0.13.2](#upgrading-from-v0131-to-v0132).
> Let every replica catch up before each restart ([step 1 for v0.13.4](#upgrading-from-v0133-to-v0134)). The other
> steps are the same.

A patch release. There is no config, format, ledger schema, frame, default or feature-level step, and no
migration. The image's `latest` tag moves to 0.13.1. The Helm chart is 0.7.26. No template, value or
alert rule in it changed.

> **Coming from v0.12.x,** go to v0.13.1 at once and leave v0.13.0 out. Follow the steps
> [for v0.13.0](#upgrading-from-v012x-to-v0130), with v0.13.1 in its place.

1. **Before you stop the engine, only with `auto_offset_reset: latest` and a source that reads from the
   Kafka gateway of a VTOP data node:** look in the engine's log for the WARN line
   `kafka partition is not assigned yet`. If it repeats for a partition, and
   `vtop_kafka_partition_events_total{event="start_deferred"}` keeps rising, v0.13.0 is not reading that
   partition. What the next start does depends on the other partitions of the topic:
     - **The group has no offset for any of them, and the ledger has no batch of the topic:** the
       partition begins at the end of the log at that time, and what was written while it waited is
       skipped. To archive it, give the source `auto_offset_reset: earliest` for the first start of the
       new release. Every partition without an offset is then read from the beginning of its log.
     - **Otherwise:** the partition begins at the beginning of its log. Nothing is skipped, and records
       that `latest` was to leave out are archived too. The engine commits an offset as soon as it starts
       a partition, also one without a record, so this is the usual case.
2. **Replace the binaries or the image, and restart,** one node at a time. Stop each with SIGTERM. The
   order matters if something reads from the Kafka gateway of your data nodes:
     1. the engines that read from it, and every gateway that has a topic on that cluster (`kafka.topics`);
     2. then the data nodes of that cluster;
     3. the metadata nodes at any time, and `vtopctl` last.

   The new gateway refuses an answer that v0.13.0 gave, and an engine or a gateway of v0.13.0 does not
   take that well: a partition that is new to the engine can stay unread as in step 1, and the older
   gateway can tell its clients that a topic has no leader. If you go back to v0.13.0, take the opposite
   order. The fixes of the replication are on the leader's side. A range is protected from the loss of
   an acknowledged record ([known limitations](../reference/limitations.md#known-limitations)), and its
   followers get what they missed by themselves, once every node that can lead it runs this release.
3. **If you have rules on log lines or on errors of Kafka clients,** read the next two sections.

### The latest offset can be refused for a while

After a leader change the Kafka gateway cannot always tell at once where the log ends. It now says so
with a retryable error, `OFFSET_NOT_AVAILABLE` or `LEADER_NOT_AVAILABLE` by the version of the request,
where it gave an end that can be too low. So it does for a fetch at that offset when other partitions
have filled the response, where the answer was empty. Clients ask again by themselves.
`vtop_broker_boundary_pending` is 1 meanwhile.

On a `segment_format: v2` range this takes one round trip to the followers, or as long as too few of them
answer. On a `v1` range that nobody writes to, it can last until the next record. Meanwhile:

- **A consumer group without an offset and with `auto.offset.reset=latest` waits.** It can miss the record
  that ends the wait, and any that come before it asks again. If it must not, use `earliest`, or commit
  an offset for the group first.
- **Tools that show the lag** report an error or a timeout.
- **Consumers that have an offset** are not affected.
- **A VTOP engine that is restarted meanwhile** can wait too, with the WARN line
  `a kafka partition is not read yet`, if nothing is archived of the partition or the group's offset is
  gone. It skips nothing.

### Log lines and exit codes

- Three WARN lines of the Kafka source are new. They say from where a partition is read whose leader does
  not look offsets up by time: `kafka partition is read from offset, the end of its log`,
  `kafka partition is read from offset, where its consumer group stood` and
  `kafka partition is read from the beginning of its log (offset from, to log_end)`. Only the first can
  leave records out. Do not match on `does not look offsets up by time`: the line
  `kafka partition is not assigned yet` has these words now too.
- Some lines about a Kafka leader give the reason in other words: `answered with an error`,
  `was not reached in time` or `did not say it`, where they had `did not answer`. The INFO line
  `is pinned where it started` says `is pinned at offset`.
- The line about a follower that refuses records from the leader's log names the range and says
  `this is tried again`, where it said `the session is retried`. For the first 10 seconds it does not
  appear if the follower has only not read the newest grant yet.
- The line about a leader that cannot read its own log for a follower says `this is tried again`, where
  it said `retrying on the next session`.
- The line about an append that a follower refused for its lease says that the replica gets the records
  again `by itself`, where it said `with a later write`.
- `vtop-node produce` no longer ends with an error when a batch that was sent before does not move the
  committed offset. It does end with one if the committed offset goes back.
- The WARN line that says `the session fence at epoch` and `was refused` can appear for about two seconds
  after a leader is granted its range again, while `vtop_broker_follower_connected` is 0 for that
  follower. It comes if a producer sends a record
  again before the follower has read the grant, and it passes by itself.

## Upgrading from v0.12.x to v0.13.0

> Install v0.13.4 or a later v0.13 release, not v0.13.0 ([why](#upgrading-from-v0130-to-v0131)). Before you restart
> a data node, do [step 1 for v0.13.3](#upgrading-from-v0132-to-v0133) and
> [step 1 for v0.13.2](#upgrading-from-v0131-to-v0132). Let every replica catch up before each restart
> ([step 1 for v0.13.4](#upgrading-from-v0133-to-v0134)). The other steps are the same.

Replace the binaries or the image of every archive engine, metadata voter and data node, in any
order, one node at a time. Nodes of v0.12.17 and v0.13.0 can run side by side. No config key, ledger
schema, manifest version or wire frame changes, and installing the binary takes no one-way step. A
PostgreSQL ledger needs no `vtopctl migrate`. The
cluster stays at the feature level it has until you
[raise it](#raise-the-feature-level-to-10-or-11), which is permanent. The Helm chart is 0.7.25, and
the image's `latest` tag moves to 0.13.0.

**Check these before the first start.** Each can stop something that worked, or remove something:

| If you have | Do this first |
|---|---|
| an engine with an S3 backend | run `vtopctl validate` of the new release. [A bucket name with a dot, a double dash, `/` or `:` is refused](#a-bucket-name-that-the-engine-would-rewrite-is-refused) |
| an S3 bucket with versioning | [check the policy for `s3:GetObjectVersion`](#check-the-s3-permissions-before-you-stop-the-old-release) |
| data nodes with `replica_transport: tls` | compare the name in each replica certificate with the node's own `node_uuid`. [With a wrong one, quorum writes fail](#only-the-lease-holder-writes-to-a-replica) |
| data nodes with `retention.max_total_bytes` | raise the bound on every node if you need the history you have. [The same bound keeps fewer records](#retention-counts-the-producer-sidecars) |
| a follower without a `lease` block beside a leader with one | [give it one](#a-data-node-asks-the-replicas-before-it-takes-a-ranges-lease) |
| a replicated range that has, or once had, its `fencing_epoch` from the configuration | read [Replicated ranges](#replicated-ranges-a-leader-compares-its-followers) and [old directories](#old-directories-that-you-kept-of-a-rebuilt-replica) |
| a Kafka source with `auto_offset_reset: latest` | give every partition an offset, as below |
| a Kafka source that can have a backlog | check that the engine has memory for it, or lower `batching.max_concurrent_batches` ([why](#a-kafka-backlog-needs-more-memory)) |
| file sources with `delete_after_commit` | let the old release finish its deletes, and read [what is kept now](#delete_after_commit-reads-a-file-once-more-before-it-deletes-it) |
| a scheduled `vtopctl audit-coverage` | run it once with the old release and keep the output. [It can fail on a ledger that passed](#vtopctl-audit-coverage-can-fail-on-a-ledger-that-passed-before) |
| a scheduled `vtopctl scrub` and a ledger that is pruned | see that it reads the directory the prune writes its digests to (`--digest-dir`, or `engine.ledger_digest_dir`). Otherwise it reports healthy batches that are pruned while it runs as `unreadable`, and exits with 1 |
| the shipped alert rules | read [New alerts](#new-alerts): 33 are new, and 14 of them page |
| scripts or alerts on log lines or exit codes | read [Smaller changes](#smaller-changes-that-a-script-or-an-alert-can-notice) |

> **Coming from v0.12.16 or earlier,** read the notes of [v0.12.17](#upgrading-from-v01216-to-v01217)
> first. They have steps before the first start: with `delete_after_commit`, and with a syslog spool
> source and a PostgreSQL ledger. On a cluster with many consumer groups a new one is refused while the
> metadata snapshot is over 192 MiB, and over 256 MiB there is no way back to an older release.
>
> **Coming from v0.12.15 or earlier,** follow the steps for every release in between too, those of
> [v0.12.16](#upgrading-from-v01215-to-v01216) above all. If the `fencing_epoch` of a replicated range
> was ever raised in the configuration, the upgrade alone is not enough: **the followers of that range
> have to be rebuilt.** Read [these steps](#a-range-whose-epoch-was-raised-in-the-configuration) before
> you upgrade, and before you rebuild anything. The leader can be the one that lacks acknowledged
> records, and from v0.13.0 on a follower cuts what differs from its leader's log and is above its mark
> of acknowledged records. If you go to v0.13.0 directly, read v0.13.0 where those steps say that a node
> has to run v0.12.16: it has the same fix.
>
> **On a cluster,** read [below](#replicated-ranges-a-leader-compares-its-followers) what replicated
> ranges need besides.

> **With a Kafka source and `auto_offset_reset: latest`, read this before you stop
> the old release.** A partition that nothing was archived of, in a topic the consumer group
> has read before, is now read **from the beginning of its log**. That can be a lot of old
> data. In a topic that was empty until then, what is written during the stop is skipped once
> more. The commands below avoid both. The default, `earliest`, does not change.

Under `latest` the engine began such a partition at the end of its log, at every start
again. So what was written to it while the engine was stopped was skipped, without a word.
It concerns a partition that had no record while the engine read it, one that was added
while the engine was stopped, and one whose first batch was still on its way when the engine
was killed. The engine now commits where it starts a partition as the offset of its consumer
group, and a restart begins there.

An older release committed no such offset, so the first start after the upgrade cannot tell
where the partition was begun. What it does depends on the rest of the topic:

| The group has | The partition is read from | The log says |
|---|---|---|
| an offset for another partition of the topic, or the ledger has a batch of the topic | the beginning of its log | a WARN with the partition, the offset it reads `from` and the `log_end` |
| no offset for any partition of the topic | **the end of its log, so what was written while the engine was stopped is skipped once more** | only an INFO line, `kafka partition is read from the end of its log` |

The second row is not only for a topic that the group has never read. An older release also
left no offset for a topic in which nothing was written while it ran.

**To skip nothing and to read nothing old,** give these partitions an offset just before you
stop the old release:

1. List the partitions of each topic, and the ones the group has an offset for. The second
   command does not list a partition without an offset, because the engine is not a member
   of its group:

    ```sh
    kafka-topics.sh --bootstrap-server BROKER --describe --topic TOPIC
    kafka-consumer-groups.sh --bootstrap-server BROKER --group GROUP --describe
    ```

2. For each partition that only the first command lists, set the offset to the end of its
   log. The engine can run meanwhile. If the partition has just got its first records, wait
   until the group has an offset for it instead:

    ```sh
    kafka-consumer-groups.sh --bootstrap-server BROKER --group GROUP \
      --topic TOPIC:PARTITION --reset-offsets --to-latest --execute
    ```

3. Stop the engine, upgrade and start. It begins at the offset the group has, if its ledger
   has no batch of the partition.

If the old release is stopped already, the same command skips the old records of a partition
in the first row. For a topic in the second row, `--to-earliest` in place of `--to-latest`
reads its whole log.

**If you set the offsets of a new group by hand, set them for every partition of the
topic.** One that has none is read from its beginning, because the group then counts as one
that has read the topic. Up to now it began at the end.

**Stop the engine before you set an offset by hand in a topic that was deleted and created
again.** While nothing is archived of the partition, the engine puts its own start back every
10 minutes there, because the offset it finds could be the old topic's.

**A change from `latest` to `earliest` no longer reads such a partition from the beginning of
its log.** The group now has an offset for it, and the engine goes on there. To read the log
from its beginning, stop the engine and set the partition's offset with `--to-earliest`.

The engine's principal needs no new permission: it already reads and commits offsets of its
group. Tools that show the group's lag now show these partitions too, from the start on. The
offset's metadata says `vtop: started here, nothing archived yet`.

**When retention, or a log that was cut short, has passed the engine's position,** the
partition is now read on from the oldest record that is left, under `latest` too. Older
releases went on at the end of the log there and skipped what was still in it. After an
unclean leader election that cut the log, this can read much of a partition again, and
archive it a second time.

`vtop_retention_lost_records_total` can rise where it stayed at 0 before: records that were
removed between two checks were not counted, and neither were those of a partition that nothing
was archived of yet.

### `delete_after_commit` reads a file once more before it deletes it

The engine compares the file with the digest of what it archived. It keeps the file, with a
WARN, if the file holds other bytes: a part of it was then written after the engine had read
it, and is not in the archive. [What to do](troubleshooting.md).

- **Expect one more read of each file that is deleted**, as a rule from the disk, because an
  hour after it was archived the file has left the page cache. All deletes together read for
  about one second in each pass. Large files on a slow disk are deleted later than before.
  `vtop_file_delete_waiting_bytes` is new and says how much is still to be compared: if it
  keeps rising, the deletes fall behind
  ([sizing](../PRODUCTION_HA.md#11-hardware-sizing-starting-points--validate-with-benchmarks)).
- **On an overlay or on tmpfs a large file holds up the engine.** The root of a container is an
  overlay. There each file is compared in one go, and no source is read until that is done. If it
  takes longer than a second, a WARN names the file:
  `comparing this file with what was archived takes longer than a pass has for it`. The file is
  then deleted like any other. Keep the source files on a volume of their own, on a disk, and long
  files are compared a part at a time.
- **`process-once` with `delete_quiet_seconds: 0` takes longer.** It ends only when every
  file it archived is compared and deleted.
- **A file that a release before v0.12.0 archived a part of has no digest, and is never
  deleted.** Every such file that is still in the source directories is concerned: those that
  waited for their delete or were still being read at the upgrade from v0.11 or earlier, and,
  if you turn `delete_after_commit` on only now, all that were archived before v0.12.0. That
  is so for files from before v0.7.0 as well, which earlier releases deleted. Before
  the upgrade, let the old release finish: wait until it has deleted what it archived. What is
  left after it: the WARN `nothing recorded a digest of the N bytes` names the first file, and
  INFO lines name the others. Copy each to a new name that a pattern matches, which archives it
  again, or remove it yourself once you have compared it with the archive. Each file is named once
  in each run of the engine, so the WARN comes again only when another such file is found more than
  an hour later, or after a restart. No alert covers these files, and they take up disk space:
  `vtop_file_delete_decisions_total{outcome="unprovable"}` counts them. A few files of v0.12
  have no digest either: those that were renamed while a batch of them was on its way.
- **A file of which a range failed and was read again is compared with that read too.** The
  file can have been changed by then and changed back since. The failed bytes are then in the
  file only, and earlier releases deleted it. The WARN says `A range of it failed and was read
  again`. For this the engine asks the store for the whole archive of such a file, and reads the
  file one time more. If that takes more than an hour, the file is kept until the next start.
- **Such a file from before the upgrade is kept until you remove it.** Earlier releases recorded no digest
  for most of these reads, so nothing can be compared. Before the upgrade, let the old release
  finish and delete what it archived. What is left after it is named once in each run of the
  engine: `their row in the ledger has no digest to compare the file with`. Copy it to a new name
  that a pattern matches, which archives it again, or remove it yourself once you have compared it
  with the archive. It is counted as `unprovable`.
- **A file is kept if the ledger has no row of a part of it.** Earlier releases deleted it, with an
  INFO line `the store was not asked for a part of`. The part can be one that failed and never had a
  row, and then the file is the only copy. If you set `engine.ledger_retention_days` or run `vtopctl
  prune-ledger`, expect such files among those that were archived in more than one batch and not
  deleted before the engine was started again, or of which a failed range was read again after the
  file had left its path: a file that is written for longer than the retention, one that a process
  holds open for so long, and all old files if you turn `delete_after_commit` on later. One WARN, at
  most once a minute, says how many they are and names the first with its bytes: `the ledger has no
  committed batch of a part of each`. They are counted as `unprovable`, and they take up disk space
  until you remove them. [How to list all of them and be rid of them](troubleshooting.md). Do not go
  by `vtopctl audit-coverage`: it does not judge what lies below the first range it has a row of,
  and says `ok` also if those bytes were never archived. Without retention, and for a file of one
  batch, nothing changes.
- **A file whose times moved after it was read is compared too.** It is kept as before. If it
  holds what was archived the count stays `metadata_changed`, and the line now says so. If it
  does not, it is counted as `not_archived`. Such a file is not deleted, so it is read in full
  again after each start, and with `process-once` and no quiet period in each run. After a
  `chown -R` or a restore over the source directories that is every file in them. [What to
  do](troubleshooting.md).
- **New alert `VtopFileNotArchived`** (ticket): a file was kept because it does not hold what
  was archived. The archive can then have wrong bytes for it.
- Files that an earlier release deleted this way cannot be found by the engine. Records that hold
  long runs of NUL bytes in the archive are the sign of it.

### A Kafka backlog needs more memory

**A backlog can be read many times faster, so watch the memory and the store after a long
stop.** A topic is no longer paused at the end of a read pass while one full batch for each of its
partitions fits into `batching.max_concurrent_batches` times `batching.max_bytes`. The store then
gets more at once, and the batches of all partitions can be in memory at the same time: with the
defaults up to about 800 MiB, beside as much that is being stored (calculated). Slow reading kept
many engines below that. If yours has less memory, lower `batching.max_concurrent_batches` before the
upgrade. Not every topic is read faster
([which ones](troubleshooting.md#kafka-partitions-that-wait-behind-a-backlog)). No key changes.

**A WARN line, which v0.12.17 has too, and a new alert name partitions that wait.** `kafka partitions are still
waiting` comes once a minute while nothing was read for ten minutes of a partition that holds
records, and [`VtopKafkaPartitionWaiting`](runbooks.md#vtopkafkapartitionwaiting) fires after
half an hour. Older releases left such partitions waiting too, and before v0.12.17 mostly without a
word. An alert of your own on WARN can fire for it.

### `vtopctl audit-coverage` can fail on a ledger that passed before

A filesystem gives the inode number of a deleted file to the next new one, and many files
begin with the same bytes. The audit used to take two such files for one. So it could pass
although a range of the first file failed and was lost with it, because the rows of the
second one covered the range. It now compares what the rows record of the bytes. That
concerns file, whole-file and syslog spool sources, not Kafka.

- **A range is `undecided`** if later batches cover it and the rows do not show that they are
  of the same file. The unit is `part`, the last line says `coverage audit UNDECIDED`, and
  **the command exits non-zero**. The audit does not say that such a range is lost: mostly it is
  not. [Look for its lines in the archive](runbooks.md#a-range-the-coverage-audit-lists-as-undecided).
- **A range that no batch of the ledger has is `undecided`** if the file was read on above it and
  batches of what the file held before cover it. The audit used to pass over it. The line says
  `the ledger has no row of that read for it`, and with `--json` the entry has the `reason` `no_row`.
  [What leaves such a range](runbooks.md#a-range-without-a-row). It can be a false alarm for a
  renamed file, if the range is archived under the name before
  ([how to tell](runbooks.md#a-range-that-is-archived-under-an-earlier-name)).
- **`not judged [0, N)`** is a new line, for a file or spool whose first row begins above byte 0. The
  audit judged nothing below it before either, and did not say so. It still passes. With `--json` the
  unit has `not_judged_below`. A batch below the first archived range that is still on its way is
  listed as `pending` now, also one of a Kafka partition.
- **`--allow-undecided`** makes the audit pass when nothing else is wrong. The ranges are still
  listed, in the text, with `--json` and in the new gauge
  `vtop_coverage_audit_undecided_ranges`, and the last line counts them: `coverage audit PASSED,
  2 ranges undecided`. A range that is known to be lost still fails the audit.
- **More ranges are a `hole`.** A failed range at the end of a file that was replaced or cut short
  since is one now. It was `pending`, although nothing could read it again. The audit then fails.
- **A `hole` can have a reason.** If the file was written again in place after the range was first
  read, the line says so, and `--json` has a new field `reason` in that entry of `failed_holes`.
  `--allow-undecided` does not cover such a range.
  [How to judge it](runbooks.md#vtopsourcereplayrefused).
- **Expect undecided ranges once after the upgrade**, if the ledger still has failed batches of
  files. The rows of earlier releases do not say when a file was made, and a range that was read
  again while the engine ran has no digest in its row. The first start of v0.13.0 closes such
  rows as before, when later batches have the range and the same pages. It now says so with a WARN for
  each, `is taken as archived, without proof`, and the audit lists the range from then on, until
  the row is pruned and its digest file is removed.

  **Before the upgrade**, restart the old release once while its store is reachable, and let it
  read its sources to the end. That closes the rows of what failed before, without the mark. Run
  `vtopctl audit-coverage` of the old release and keep its output. If you check the archive with a
  scheduled audit, add `--allow-undecided` to it after the upgrade only when you have looked at what
  it lists. The runbook says
  [how to check such a range by hand](runbooks.md#a-range-the-coverage-audit-lists-as-undecided).

New rows have what is needed to tell: on the usual local filesystems (ext4, XFS, Btrfs) the
ledger records when each file was made (`born` in the row's marker). It is not in a manifest or a
log line. An older release ignores it, so a downgrade needs no step.

**On NFS and some FUSE mounts there is no such time.** There, expect undecided ranges after every
outage of the store, not only once. A log that was created during the outage fails from byte 0,
grows, and is archived in a longer batch from byte 0. Nothing in the two rows can be compared, so
the range stays undecided until the row of the failed batch is pruned and its digest file is
removed, although nothing was lost. Look at the listed ranges after an outage, keep the list, and
run the scheduled audit with `--allow-undecided`
([how to compare](runbooks.md#a-range-the-coverage-audit-lists-as-undecided)).

**A file that is written over in place** (logrotate's `copytruncate`) keeps the time it was made.
If the store was away since before anything of it was archived, or if the new content begins with
all that was archived of the old one, the rows are those of a file that only grew. The audit can
then pass over a range that was lost with the old content. In most cases the engine names such a
range: look for `will not be re-read` in the log and at `vtop_source_replay_refused_total`.
The other way round, if such a file was cut and written again during an outage, a range of the new
content that failed and was archived later can be listed as undecided, although it is in the archive.
Rotation by rename does not have this gap.

### A syslog spool that was deleted and made again is read from its start

A new spool can get the inode number of the old one. If it also begins with the same 4,096 bytes
and is no shorter, earlier releases read on from the old position. The lines before that position
were never archived, and nothing said so. This release also compares when the two were made. If the
times differ, the new spool is read from its start, and the log says `file replaced at the same
inode (this one was made at ..., the one that was read at ...`. You do not have to do anything.

No release of v0.12.x has this fix, because their ledger does not record when a spool was made. If you
stay on v0.12.x, see "Syslog spool rewritten in place" in the
[known limitations](../reference/limitations.md#known-limitations) for how to avoid it.

- **It works from the first batch this release commits for a spool.** Older rows do not say when
  the spool was made. Do not replace a spool between the stop of the old release and that batch.
- **Lines can be archived twice, once for each spool,** where a filesystem gives the same spool a new
  time. overlayfs does it at the first write to a file that came with the container's image. Keep
  spools on a volume.
- **If the log says `reads in a row found ... made at another time`,** the filesystem does not keep
  the time: the spool still had the line that was read last. The engine no longer looks at the time
  for that spool until the next start, and tells a new one by that line alone. Rotate the spool to
  another name. On such a filesystem a start can also name a failed range as lost, with
  `it will not be re-read`, that was archived when the spool was read from its start: the ledger
  has two times for one spool. Look for the lines in the later batches of the spool.

**A spool that is written over in place** keeps the time it was made, so this does not tell it from the
old one. If the engine was stopped while batches of the old or of the new content were not committed yet,
releases before v0.12.17 could go on from a position in the old content, and lines were never archived.
Since v0.12.17 a start looks at the order in which the batches were made. A batch of the old content no longer moves the
position, and if one of the new content was begun the engine reads on from where it begins. The log then
has the INFO line `is archived up to byte ..., and a batch of it that is not committed and may be a later
one begins at`, the INFO line `does not hold a batch any more that ends at byte`, or the WARN
`not committing a VERIFIED batch of syslog spool`. The second comes after a rotation too. You do not
have to do anything. Lines can be archived twice. If nothing is at the path of the spool any more, such a
batch can stay `VERIFIED`, with that WARN at each start. It is archived, and nothing is lost by the
waiting: the spool can come back, for example with its disk. Once another spool is there, a start normally
commits it. Until then `vtopctl audit-coverage` can call its range a `hole`
([Batches stay VERIFIED](runbooks.md#batches-stay-verified)).
Rotate by rename where you can: a spool that was written over while no batch of the new content was
begun is still taken for the old one if it begins with the same 4,096 bytes and is no shorter than the
last batch of the old content reached.

### A lost range is named as soon as the engine finds its file replaced

This concerns file, whole-file and syslog spool sources. A batch fails, and its file is cut or
written over, or its spool is replaced or renamed, before the range is read again. The range is then
missing from the archive. A file that is renamed, removed or replaced is still read as long as the
engine holds it open, which it does for up to 128 files with failed batches: nothing is lost then,
and nothing is named. Do not restart the engine before it has read such a file.

Earlier releases named and counted a lost range only at the next start. Until then the log had only
WARN lines, such as `file truncated` or `cannot be rebuilt as first cut`. Before v0.12.17 none of them
said that lines are lost, and the second one, which a whole file does not have, said `nothing is lost`.
v0.12.17 says `may be gone` instead if the file or spool is shorter than the range's end, or if the spool
was replaced while the engine ran. Now the running engine names the range in the pass that finds the
other content, with the ERROR line `it will not be re-read`, and counts it in
`vtop_source_replay_refused_total`. So the alert `VtopSourceReplayRefused` can fire earlier than
before, for a loss that you would have seen later.

`process-once` counts such a range as well, with the line `could not be read again from their source`.
Most of these ranges keep their open batch, and each later run then counts them again. A script that runs
`process-once` until it prints `no records available` does not end then: have it stop at that line, and
look at the ERROR lines.

If a batch of the new file failed as well, a start names the range of the old one too. Earlier
releases handed both back as one. For a spool with the inode number and the first page of the old
one, they then archived bytes of the new spool for the range of the old one, and closed its batch without
a word.

**To check an archive that an earlier release wrote**, if a spool was deleted and made again under
its name while batches failed: the ledger has no mark of it, so the lines have to tell. Take each
spool batch that `vtopctl list-batches` shows as `superseded`, and the later `source_committed` one of
the same path that covers its range. If the lines of that range in the later object were written after
the `created_at` of the superseded batch, they are of the new spool, and the range of the old one is
not in the archive. The runbook has the steps, for a range that the
[audit lists as undecided](runbooks.md#a-range-the-coverage-audit-lists-as-undecided). The beginning
of a new spool that was read on from the old position leaves no trace in the ledger either: look
whether the first lines of the spool are in the archive.

### Check the S3 permissions before you stop the old release

This is not a change of v0.13.0. The documentation of earlier releases left
`s3:GetObjectVersion` out of the permissions the engine needs on S3. **If the bucket has
versioning, look at the policy of the engine's identity**, whatever release it runs:

- Without the action, and with a manifest MAC key, nothing is committed. The log says
  `stored manifest download failed: get_object ... (version ...)`. Each try leaves one
  more manifest in the bucket.
- The same with `upload.object_lock`. The log then says `the retention of object ...
  could not be read` and names `s3:GetObjectRetention`, but it can be this action that
  is missing.
- Without the action and without these two settings, the engine runs as usual. But a
  start after a crash cannot check the batches that were verified and not yet
  committed. The log says `recovery re-check: the stored batch does not check out` with
  `result="unreadable"`. This release and earlier ones then read their ranges again, or
  give them up if the source no longer has them. `vtopctl scrub` reports every batch as
  `unreadable`.

Add the action before you restart the engine. [How to check a
policy](../SECURITY_MODEL.md#check-a-policy-that-is-in-use), and [policies to
copy](../SECURITY_MODEL.md#s3-policies-to-copy). If a range was given up this way, its object
and manifest are still in the bucket, and a [restore](restore.md) finds them.

### Replicated ranges: a leader compares its followers

A leader now compares the records of a follower with its own before it counts the follower for a
majority (PR #1234). Both have to run v0.13.0 for that.

- **If the leader of a range without a `lease` block ever lost records from its disk before the
  upgrade, rebuild the followers of that range,** also if it was given a lease since. The comparison
  does not find wrong records that a follower already counts as acknowledged. Do it once the leader
  runs v0.13.0, one follower at a time, with [`vtopctl node
  repair`](#a-range-whose-epoch-was-raised-in-the-configuration) into a new directory, and keep the
  old one. **Not if the leader's log says `missing acknowledged records`:** then a follower holds
  records that this leader lacks. Rebuild nothing from it, and follow [the
  runbook](runbooks.md#vtoprangeshortofreplicas), "When the leader is the one missing records".
- **Upgrade one data node at a time, and stop it with SIGTERM.** A follower counts for no majority
  while it is compared. Wait until `vtop_broker_follower_connected` on the leader is 1 for it before
  you go on. After the leader itself, wait for all of its followers.
- **Most comparisons are short.** A follower has stored up to where its records are acknowledged since
  v0.5.0, and only what is above that is compared. **All of its log is compared, once,** if it has
  stored nothing of that kind, as after a rebuild. A node that led is compared from what it stored
  last, which can be long ago: if it was killed while it led on a release before v0.13.0, or if it led
  on one before v0.12.8, however it stopped. By arithmetic, 100 GB take about 15 to 20 minutes, and
  longer on a slow disk or network.

The [known limitations](../reference/limitations.md#known-limitations) have the details, in the row on a
range with a fencing epoch from the configuration.

### A data node locks its data directory

From v0.13.0 a data node locks its data directory, and a second process on it ends after 10
seconds with an error. [One process on a data
directory](../deploy/cluster-plane.md#one-process-on-a-data-directory) says what that covers.
There is nothing to configure. The directory gets one new file, the empty `data.lock`. A data
node of an earlier release ignores it. `vtopctl node repair` of an earlier release counts it as
content, and refuses a directory that holds nothing else: use the new `vtopctl`, or an empty
directory.

**An earlier release takes no lock,** so the new one does not notice it. When you upgrade a
node, make sure that its old process has ended before the new one starts, also a paused one.

### Old directories that you kept of a rebuilt replica

This is for replicated ranges only. The notes for earlier releases say to keep the old data
directory of a replica that was rebuilt, because it can hold the only copy of an acknowledged
record, and no release had a command to find out. This one has: `vtopctl segment compare`.
It reads directories that any release wrote and changes nothing in them, and it does not need
the cluster to be upgraded: the new `vtopctl` alone is enough. If one of the two cases in the notes above
can concern a range (its leader lost records from its disk, or its epoch was raised in the
configuration), compare copies of its replicas **before** you upgrade its nodes: from v0.13.0 on a
follower cuts what differs from its leader's log and is above its mark.

1. Copy the data directory of every replica of the range, one after the other: stop its node, copy,
   and start it again. Wait until it has caught up before you go on with the next one. If the leader
   stops, another replica takes the lease. Without a lease, the range takes no writes until the node
   is back.
2. Compare each old directory with each of the copies, as root on the host, not in a container:

    ```bash
    vtopctl segment compare <old directory> <copy of a replica's directory>
    ```

3. Remove an old directory only if every one of these comparisons ended with 0 or 7 **and** its line
   with `Now:` says that the old directory is not needed. If one has no such line, ended with an
   error or says `NOT CHECKED`, keep the directory, and start no node on it.
   [Compare two replicas](compare-replicas.md) says what to do then.

Expect to be told to keep an old directory whose oldest records retention has removed from the
replicas since. The line says how many there are. If nobody needs them, and it names nothing else, the
directory can go.

### A data node asks the replicas before it takes a range's lease

Metadata that was restored from an older copy grants epochs a second time. From
v0.13.0 a data node asks the replicas which epochs they know, and leads only above
the ones a majority may have followed. Five things change for you:

- **While too few replicas answer, no epoch is taken any more.** The range has no
  leader then, as before. The WARN line "this replica is not campaigning" names the
  replicas that are missing, and the range has a leader again as soon as enough of
  them are back.
- **The first leader of a new range has epoch 2** if its replicas are configured
  with `fencing_epoch: 1`. With 0 it stays 1.
- **A follower without a `lease` block no longer works beside a leader with one, not
  even in a new range.** It accepts only the `fencing_epoch` of its config. So up to
  now it worked until the leader's epoch changed for the first time, and a restart of
  the leader does that. From v0.13.0 the leader of a new range begins above that
  number. Give each such follower a `lease` block and `fencing_epoch: 0`, and restart
  it. It says at its start that it has none, and names this case when it refuses the
  leader: "This node has no `lease` block". The Helm chart sets
  both already, and a range whose leader has no `lease` block is not affected.
- **On a v1 range one wait ends only with a new record.** A node was granted the lease
  and did not report whether it leads: because it stopped, or because the grant came
  late and it took the next epoch instead. The next leader may then refuse an old
  record that a producer sends again, and reads of the newest records, both retryably.
  Up to now the return of that node ended this too. Any new record does. The leader's
  WARN line says which of the two it is
  ([Promotion boundary stuck](https://github.com/allamiro/vtop-engine/blob/main/observability/README.md#promotion-boundary-stuck)).
- **A leader that was killed and is back within its lease leads again sooner.** It takes
  a new epoch at once if metadata renewed its lease one `lease_duration_ms` or more after
  the grant, and else when the old lease has run out. Before, the range had no leader for
  about two lease lengths, 30 seconds by default. Where the node cannot tell that its old
  process is gone, it waits for its old lease as before, because a process that was paused
  may still be there: if it cannot lock the data directory, after the machine was started
  again, and on a system other than Linux. So it does for a lease of an earlier release,
  which took no lock. That wait does not replace a look at the old process: end it first
  ([A data node locks its data directory](#a-data-node-locks-its-data-directory)). The data
  directory of a leader gets one new small file for this, `led-grant`, and an earlier release
  ignores it. A range of one replica always waits
  ([why](../deploy/cluster-plane.md#when-a-lease-is-not-renewed-in-time)). An orderly stop gives the lease back, as before.

When a range has a leader, before v0.13.0 and from then on:

| Replicas | Before | From v0.13.0 |
|---|---|---|
| One | Leads alone | The same. It asks nobody |
| Two, one down | No replica can take over. A leader that is up goes on leading, and acknowledges no quorum write | The same, and no epoch is used up |
| Three, one down | Has a leader | The same, but for the case below the table |
| Three, two down | As two, one down | The same, and no epoch is used up |
| A new range whose nodes start one after another | A leader once a majority is up | The same |
| The leader killed and started again within its lease | A leader after about two lease lengths | At once, or when the old lease has run out. With one replica the same as before, and without a lock on the data directory when the old lease has run out |
| All restarted at once | A leader once a majority is up and the old lease has run out | The same. If the old leader is among the first that are up, it need not wait for its old lease |
| A rolling upgrade beside an earlier release | A leader while a majority is up | The same. An earlier release answers with its history, and that counts |

**One case has no leader any more.** A replica finds its file `fencing-epochs.leader`
damaged when it opens the range, the range has no leader then, and no more replicas are
up than a majority: two of three, one of them with the damaged file, or two of two, both
with one. Before, such a replica went on without the file. But the file may name an epoch
that was used, so now its answer is not enough. Start the replica that is down, and the
range has a leader. Only if it is lost for good, use `vtopctl node promote-unproven`.

While the range has a leader this repairs itself: the leader writes the file anew when it
connects to the restarted replica. Until then the replica's log names the file, and
`vtop_broker_log_failing{operation="leader_history"}` is 1. If that lasts a minute,
[VtopRangeLogFailing](runbooks.md#vtoprangelogfailing) pages, before a second replica
fails.

Where there is no leader because too few replicas answer, a node that is up logs the
WARN line above, `vtop_broker_campaign_withheld` is 1,
`vtop_broker_promotion_refusals_total` rises, and the alerts are
[VtopRangeWithoutLeader](runbooks.md#vtoprangewithoutleader) after 2 minutes and
[VtopPromotionsRefused](runbooks.md#vtoppromotionsrefused) after 10.

A replica of an earlier release does not tell its number, so the protection is
complete once every replica of a range runs v0.13.0. The order of the upgrade does
not change. See [what an older copy no longer
knows](backup-and-recovery.md#what-an-older-copy-no-longer-knows).

### Only the lease holder writes to a replica

A replica that reads the range's lease (every candidate, and a follower with a `lease` block) now
refuses an append, a high-water mark or a fence from any node that metadata does not name as the
holder (PR #1025). It writes nothing for that node, logs a warning and counts it on
`vtop_broker_replica_writes_refused_total{reason="not_lease_holder"}`. It does not cover a follower
without a `lease` block, or a plaintext replica plane.

- **Check the replica certificates before the upgrade.** On every data node whose `replica_transport`
  is `tls`, the CN of `replica_tls.cert` must be that node's own `node_uuid`. Reissue the certificate
  where they differ:

    ```sh
    openssl x509 -noout -subject -in REPLICA_CERT
    ```

  Two setups worked with a wrong one, and stop being acknowledged by each replica as it is upgraded:
  a `role: leader` whose certificate names another UUID, with followers that have a `lease` block; and
  a candidate whose certificate names another member of `peers`, for example one certificate copied to
  two nodes, once it leads.
- **A lease granted by hand** must name the node that leads, for the same reason.
- **If one was missed,** quorum writes fail. The leader logs that the session fence was refused, or
  that a replica `refused an append`, with the reason. The follower logs the certificate's name and the
  holder's, and [VtopWriteWithoutLease](runbooks.md#vtopwritewithoutlease) pages. No record is lost: the
  refused ones were never acknowledged. Reissue the certificate and restart the leader.
- **The counter is new.** It also counts, under another `reason`, the refusals of a replica that cannot
  confirm the lease (PR #1146). Select `reason` in a rule of your own.

### Retention counts the producer sidecars

Every segment after a range's first keeps a copy of the producer state beside its records, about 3 MiB
for one busy producer. `retention.max_total_bytes` counted the records only. It now counts both (PR
#1099). Records are never taken below half the bound for this. A range that needs more stays over it and
reports `vtop_broker_retention_blocked{reason="producer_state"}`. Without a `retention` block nothing is
deleted, and nothing changes.

- **A range keeps fewer records under the same bound.** The first retention pass after the upgrade can
  delete sealed segments that v0.12.x kept. By calculation, with one busy producer, 4 MiB segments and a
  64 MiB bound: about 34 MiB of records instead of 62. With one busy producer and the default segment
  size of 8 GiB: 0.04% less. With 1,000 busy producers even 8 GiB segments keep about a quarter less.
- **Records that a consumer has not read can go.** Only records below the committed floor are deleted,
  but that floor is about replication, not about consumers. A consumer that is too far behind gets
  `OffsetOutOfRange`.
- **Before the first node is upgraded,** check how far consumers are behind. To keep the history that
  v0.12.x kept, raise `retention.max_total_bytes` on **every** node by the size of the `.producers` files
  in the range's data directory. Do it before the new release first runs there: its first append can
  already delete. Until then v0.12.x keeps more with the raised bound, so check that the disk has room.
- **During a rolling upgrade the replicas keep different amounts.** A consumer can get
  `OffsetOutOfRange` when the leadership moves to one that was upgraded without a raised bound.
- **Going back to v0.12.x does not bring deleted segments back.**

### A leader refuses once its lease was not renewed in time

A leader now looks at the clock for each request, and refuses from 13 seconds after the last lease
request that was granted, with the default lease of 15 seconds (PR #1340). If the renewal still comes
through, it goes on at the same epoch.
[When a lease is not renewed in time](../deploy/cluster-plane.md#when-a-lease-is-not-renewed-in-time) has
the details.

- **A range can pause for a few seconds where it did not before:** when one renewal is lost and the next
  one takes more than about a second. Kafka clients try again by themselves. A native client has to treat
  `Fenced` with `retryable` set as an error to repeat. No alert covers short pauses that keep coming back:
  watch `vtop_broker_requests_refused_past_lease_deadline_total`.
- **It holds for a range once all of its data nodes run v0.13.0.**

### Raise the feature level to 10 or 11

This is optional, and **permanent**. Nothing in v0.13.0 needs it but the two things below. Do it when
every node has run v0.13.0 for as long as you want to be able to go back.

| Level | What it switches on |
|---|---|
| 10 | Who asked for a change of the metadata group's members is committed before the change (#706) |
| 11 (includes 10) | Old leader epochs without a recorded promotion share one record, so the metadata state of a range that nobody can lead stops growing (#727) |

1. Upgrade every metadata voter, data node and `vtopctl`.
2. **Before level 11,** export what it gives up, for each range:

    ```sh
    vtopctl --json meta transitions --config admin.yaml \
      --topic-uuid TOPIC --range-uuid RANGE --from-epoch 1 --limit 256
    ```

   One call lists the whole chain from `--from-epoch` on; `--limit` is only the size of a page. For an old
   epoch without a recorded promotion, which node held it, when it was granted and why it was refused are dropped, and the audit log
   does not have them either. The newest 1,024 epochs of a range, and every epoch a promotion was
   established under, keep their records. Folding goes on after the raise, so export again before 1,024
   more epochs pass, or stay at level 10.
3. Look at the level that is in force, which this prints:

    ```sh
    vtopctl meta node-versions --config admin.yaml
    ```

   **If it is below 7, raise it to 7 first,** also permanently: data nodes can report their release only
   from level 7 on, and a raise above 7 is refused until each has. A cluster that was never raised is at
   level 3.

    ```sh
    vtopctl meta enable-features --level 7 --config admin.yaml
    ```

   Go on when the list shows a release for each data node.
4. See that every node reports the level, then raise it:

    ```sh
    vtopctl meta node-versions --level 11 --config admin.yaml
    vtopctl meta enable-features --level 11 --config admin.yaml
    ```

   The raise waits for every metadata member and every counted data node to show that it implements the
   level, and names the ones that hold it back.
5. To get memory back after level 11, restart the metadata voters one at a time.

**After the raise a metadata node on v0.12.x or earlier refuses its directory** (`downgrade is not
supported`) and changes nothing, because the log holds a raise above the level it implements. `vtopctl meta
transitions` of v0.12.x or earlier reports each folded record as a broken link and exits non-zero.
`vtopctl meta audit-tail` of v0.12.x leaves out the new entries and says so.

Two things change at every level: an `add-learner` or a `change-membership` is refused if the leader cannot
confirm with a majority within 5 seconds that it is current, where it was appended and waited before; and a
metadata node that is told to stop answers the admin requests it has begun first, which can take 5 seconds.

### A bucket name that the engine would rewrite is refused

The engine writes only to bucket names of lower case letters, digits and single dashes. It used to rewrite
any other without a word, so `logs.example.com` was archived to `logs-example-com`.

- **An engine whose `upload.bucket` has a dot, a double dash, `/` or `:` does not start** on an S3 backend,
  and no command accepts that configuration. The error names the bucket that earlier releases wrote to. If
  your archive is there, put that name into `upload.bucket`, and nothing else changes.
- **Upper case and `_`** still work, with a warning.

### A restart archives what it finds in files and spools at once

`vtopctl run` now seals what was waiting in a file or a spool the first time it has read that file to its
end, and no longer after `batching.max_batch_age_seconds` (PR #1162). `whole_file` and Kafka sources wait as
before. There is nothing to configure.

- **Each start writes at most one object more, with its manifest, for each file that had new data.** An
  engine that is killed again and again over many live files can write very many small objects: 1,000 files
  that are all being written, with a kill every 8 s, come to up to 450,000 objects an hour (calculated).
  Set a delay between two starts (`RestartSec=` with systemd) and alert on restarts.
- **Restarts while the store is down write ledger rows, and rows stay.** Every later start tries the early
  batch of each file again, with one new row for it.
- **A start that finds a new file takes longer,** because it reads the ledger twice and holds less in memory
  (PR #1166): 15.5 s instead of 8.7 with 800,000 batches of 80,000 files on SQLite. A log directory that
  rotates to new names has a new file at almost every start.

### A damaged value in the ledger can refuse a start

If a row of a configured source type has a position that no release writes, the engine does not start, and
names the table, the column and the row. Before, it ended with a panic that did not, or passed over the row.
Nothing changes for a ledger that only releases wrote. [The
runbook](runbooks.md#vtopledgerrowunreadable) says how to put it right.

### New alerts

The rules file and the chart's `PrometheusRule` (off by default) have 33 more alerts. [Metrics and
alerts](monitoring.md#alerts) lists them, and each has a runbook. These can fire right after the upgrade, for
something that was so before:

| Alert | When |
|---|---|
| `VtopEngineDown` (page) | It looks for a scrape job named `vtop-engine`. Set it to the name of yours: with another name the alert never fires |
| `VtopRangeLogFailing` (page) | A replica's disk is already full, or refuses reads |
| `VtopSourceReadErrors` (page) | Reads of a source fail for 20 minutes: a directory under a wide pattern that the engine's user may not open, or a Kafka cluster that nobody can reach |
| `VtopKafkaPartitionUnreadable` (page) | The checksums of Kafka batches are checked now. An engine that archived a damaged batch without a word stops at the next one, in that partition; the others go on |
| `VtopJournalNearlyFull` (ticket) | A producer or fencing epoch journal is over 75% full |
| `VtopRetentionBlocked` (ticket) | A range stays over its bound for 15 minutes, now also because of its producer sidecars |
| `VtopSourcePatternEmpty` (ticket) | A pattern matches nothing for 30 minutes, also one that is meant to be empty |
| `VtopCertificateEndsSoon` (ticket) | A certificate ends within 14 days, so it stays on for certificates that are made for less |
| `VtopKafkaTransactionOpen` (ticket) | A transaction has been open for over 20 minutes |

- **If you also run the lab's Grafana rules,** six node conditions alert twice: retention blocked, retention
  failing, follower below the catch-up horizon, promotion boundary stuck, metadata leader without a quorum,
  and group cursor below the log start. Turn one of the two off.
- **If you loaded the example rule `VtopManifestKeyUnknown`,** remove it, or an unknown key pages twice.
- **With an older engine** `VtopEngineNotCycling` stays quiet, because its metric is missing.

### Smaller changes that a script or an alert can notice

- **A panic is one line in the format of the log.** What looks for `panicked at` has to look for `a thread
  panicked`, or for the target `vtop::panic`. The panic's message is there only with `VTOP_PANIC_MESSAGE=1`.
- **Exit codes.** `vtopctl` exits with 1 where it ended with a panic and 101, because its output or its error
  could not be written. `vtopctl scrub` exits with 1 if a batch is pruned while it runs and its digest is not
  in the directory it reads, or if it could not read the ledger to its end (`INCOMPLETE`).
- **`vtopctl scrub` says `unreadable`** where it said `missing`, while a `localfs` disk is away.
- **A loop that repeats `process-once` until it prints `no records available` needs a limit on its runs.** The
  line does not come while a transaction is open, or while a batch of a newer release waits.
- **Changed texts.** `the ledger has committed ranges of kafka topic(s) that the brokers do not list` begins
  with `the ledger has ranges of`. The table of `vtopctl list-batches` has two more columns before `SOURCE`;
  a script should read `--json`. In a text log a control character in a value is escaped.
- **More ERROR lines.** Each batch that ends in an error before it was verified has one.
- **Connections.** The metadata peer and admin listeners close a connection that sent no request for 60
  seconds. The observability endpoint serves at most 8 of its 16 connections to one address, so everything
  behind one proxy, NAT or port mapping shares 8. No key changes that.
- **A data node ends with an error** if the task that keeps or reads its lease ends unexpectedly. Run every
  node under a supervisor.
- **`vtopctl meta status` with `peers` configured** can be answered by another voter than `endpoint`. Compare
  `node_id` when you check one in particular.
- **`vtopctl meta` gives up on a voter after 10 seconds** instead of never, except for `init`, `add-learner`
  and `change-membership`. If it says `may or may not have been applied`, look at the state before you run
  the command again.
- **With `RUST_BACKTRACE=1`** a backtrace is one line, where it was many.
- **TLS.** The cluster planes, the metrics endpoints and the OTLP export no longer offer P-384 for the key
  exchange. They offer X25519MLKEM768, X25519 and P-256. A PostgreSQL connection offers X25519MLKEM768 too.
- **Files named `<id>.<why>.multipart.json` can stay in `engine.work_dir`.** Each is the only record of an
  upload that nothing goes on with. They hold nothing up. Keep the bucket's lifecycle rule for incomplete
  uploads ([PRODUCTION_HA.md](../PRODUCTION_HA.md) §7.6).
- **`vtopctl` is 7.8 MB larger and `vtop-node` 3.7 MB,** because the released binaries keep the names of their
  functions (PR #1351). That was measured in a native x86_64 build on Ubuntu 24.04, not on the archives or the image.

### Before you go back to v0.12.17

Only what the [compatibility matrix](../reference/compatibility.md#downgrade) records is tested: the state
ledger, its prune digests, the audit trail, and a metadata directory whose feature level was not raised.

- **After a raise to level 10 or 11 there is no way back.** Do not put back an older copy of the metadata
  nodes' directories: it [can lose acknowledged records](backup-and-recovery.md#the-metadata-tier).
- **Look for `range.roll-intent` in the data directory** of each data node, with the node stopped. If it is
  there, a crash interrupted the roll of a segment. Start v0.13.0 once more, which finishes the roll and
  removes the file, and stop it again. If you cannot do that, delete the file. v0.12.17 ignores it and never
  removes it, and after records were written there it is wrong. **Never delete a `.active` file:** one that is
  longer than its header holds records.
- `data.lock` and `led-grant` can stay. v0.12.17 ignores them. It also takes no lock, so make sure that the
  process of v0.13.0 has ended.
- An engine can archive a range twice after the way back, if a failed range of a file was archived late. Nothing
  is lost by it.
- The faults that this release fixes are then back.

## Upgrading from v0.12.16 to v0.12.17

> **File and syslog spool sources:** this release fixes faults that lost lines. It does not read lines
> again that an earlier release skipped ([below](#ranges-that-an-earlier-release-skipped)). With a syslog
> spool source and a PostgreSQL ledger, read [this step](#postgresql-a-ledger-written-while-the-clock-was-set-back) before the first start.
> With `delete_after_commit`, run the audit before the first start.
>
> **On a cluster:** upgrade every node (`vtop-node`), and `vtopctl` last. The release has two security
> fixes for metadata nodes, and a metadata node that runs an older release is still open to the faults:
> [GHSA-9r67-p3m6-672c](https://github.com/allamiro/vtop-engine/security/advisories/GHSA-9r67-p3m6-672c)
> (consumer groups that fill the metadata) and
> [GHSA-rh6v-737g-gv8v](https://github.com/allamiro/vtop-engine/security/advisories/GHSA-rh6v-737g-gv8v)
> (what a metadata node takes from another one). If somebody else may have the key of a metadata
> node, also of a removed one,
> [take it out of use](../deploy/cluster-plane.md#after-you-remove-a-metadata-node) first.
> Before the upgrade, look at the size
> of the metadata snapshot: over 192 MiB a new consumer group is refused, and over 256 MiB there is no
> way back ([below](#a-large-metadata-state)). On a data node, read about retention and disk room below.

A patch release. There is no config, format, ledger schema, frame, default or feature-level step, and no
migration. One limit is higher: a metadata snapshot may hold 512 MiB, where it was 256 MiB. **Once a
snapshot is over 256 MiB, there is no way back to an earlier release.** The image's `latest` tag moves
to 0.12.17. The Helm chart is 0.7.24. No template and no value in it changed, but its
[alert rules](#alerts-and-the-helm-chart) did.

> **Coming from v0.12.15 or earlier,** follow the steps for every release in between.

1. **Before the first start:**
   - **With `delete_after_commit`,** stop the engine and run `vtopctl audit-coverage`. Copy the lines of
     every hole while the file is still there ([below](#ranges-that-an-earlier-release-skipped)). After the
     start the file can be deleted.
   - With a syslog spool source and a PostgreSQL ledger, the step below.
   - On data nodes with `retention`, check the two points under
     [Data nodes](#data-nodes-retention-and-disk-room).
   - On a cluster, look at the [size of the metadata snapshot](#a-large-metadata-state) and at the memory
     limit of the metadata nodes.
   - **If a replicated range has, or once had, its `fencing_epoch` from the configuration,** and its
     leader's disk failed, was replaced or was put back from a copy, or its log names a failed sync, do
     not restart that leader for the upgrade. Read
     [Known limitations](../reference/limitations.md#known-limitations) first.
2. **Replace the binaries or the image, and restart,** one node at a time and in any order. Stop a node
   with SIGTERM. A rolling upgrade is safe. After a metadata node, wait until it has caught up before
   the next one ([how to see it](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)).
   **End the old process before the new one starts on the same directory,** also a paused one. Before
   v0.13.0 nothing stops a second data node process on a data directory, and the two can cut
   acknowledged records. A metadata directory is locked from this release on, but an older release
   takes no lock.
3. **Without `delete_after_commit`, look now for ranges that were skipped** ([below](#ranges-that-an-earlier-release-skipped)).
4. **Load the new alert rules,** if you use a copy of them ([below](#alerts-and-the-helm-chart)).
5. **If you have rules on log lines,** see [Log lines](#log-lines).

### PostgreSQL: a ledger written while the clock was set back

This is only for a syslog spool source with a PostgreSQL ledger that has rows that a release before
v0.12.7 wrote after the host's clock was set back. v0.12.17 takes such rows for older than the last
commit, and can skip lines that v0.12.16 would keep.

Follow the [three steps](troubleshooting.md#postgresql-spools-before-the-first-start-of-v01217) in
Troubleshooting. The query in the second one names the spools that are concerned. Do not start the old
release again for this.

### Ranges that an earlier release skipped

**After a rotation or truncation and a crash (v0.7.0 to v0.12.16).** The first start of v0.12.17 closes
the row of such a range and does not read it again. Run `vtopctl audit-coverage`, before or after the
upgrade: it lists the range as a hole, `failed and never re-archived`. If the file or its rotated copy
still has the lines, copy that stretch into a new file, as
[Troubleshooting](troubleshooting.md#the-hosts-clock-was-set-back) says under "What to do for a file or a
spool". The audit goes on to list the range after such a copy.

**With `delete_after_commit`,** run the audit with the engine stopped, before the first start, and copy
the lines then: a file that is still there can be deleted after the start. If it is gone, only a copy
from elsewhere has the lines.

**From a file or spool that was written over in place.** With files, and rarely with spools, it takes two
failed batches (v0.11.0 to v0.12.16), one of the old content and one of the new. Look in the log for the
ERROR `it will not be re-read`. For spools there is almost never a line, and no audit names them. If
spools of one path begin with the same 4,096 bytes, check whether the first lines after the header of
each are in the archive. If some are missing and the spool still exists, copy it to a new name that a
pattern matches, and keep the copy until it is archived. The whole copy is archived, so its other lines
are there twice. [Known limitations](../reference/limitations.md#known-limitations) has the conditions.

### What is read twice now

- What is left of a spool that was only cut at its end.
- An ordinary spool, once, if v0.12.16 or older had set its position back at a start and was stopped
  before the next commit.
- An ordinary spool, once, if the ledger has rows written after a clock that was set back, or was
  copied by a tool that does not keep the order of rows (SQLite), or if a start found no spool at the
  path and the engine stopped again before the next commit.

[Known limitations](../reference/limitations.md#known-limitations) has the other cases. A `VERIFIED` batch
can also wait at a start, with the WARN `not committing a VERIFIED range`.

### Data nodes: retention and disk room

- **Retention can now remove records from a range that nobody writes to.** Until now a data node applied
  `retention.max_total_bytes` only after a write. It now also does so every ten seconds once the range's
  producer epoch journal, the file `epochs` in the data directory, is 70% full (about 47 MB). The bound
  is the same, and no record above the committed mark is removed. If you lowered `max_total_bytes`,
  restarted the node, and counted on the old records staying until the next write, copy them away or
  raise the bound before the upgrade. A range without `retention` loses nothing.
- **Leave up to 64 MiB more room on the disk for each range.** The journal now shortens itself while the
  node runs, and writes a second copy of the file to do it. The copy is at most 64 MiB and is gone when
  the pass ends. If the disk refuses it, producers go on, the log says `could not be shortened`, and the
  node tries again every five minutes.
- **A journal that is already full needs no rebuild first.** On a v2 range it makes room by itself after
  the upgrade. Apart from replaced epochs, a v1 range makes room only once `retention` has removed old
  records: not without `retention`, not while the whole log fits into `max_total_bytes`, and not while
  the producers are all in the newest segment. On both, the newest epoch of a producer stays if it is
  above 0.

### Metadata nodes

- **A node that stops again and again** with `breaks contiguity` or `the applied frontier is`, after a
  snapshot install that did not finish: v0.12.17 corrects it at the start. Delete nothing, above all not
  `meta.purged`: a node that was elected with the wrong mark would then lead at once with its short log
  and write over entries that clients were told of, and no later release can see that.
- **A metadata directory gets the empty file `meta.lock`.** Do not delete it while a node runs. A second
  process on the directory waits up to 10 seconds and ends. Releases before v0.12.17 take no lock. On a
  network filesystem the lock of a machine that died can stay until the server drops it.
- **On btrfs or ZFS,** a stopped voter with a full disk now refuses to start until there is room
  ([runbook](runbooks.md#vtopmetaraftstopped)).
- **A group with 512 members or more,** voters and learners together, keeps them and takes no new one. Only
  the leader judges. To make room, take a member out: run `vtopctl meta change-membership` with a list of
  voters that leaves it out, and without `--retain-removed-as-learners`. A learner has to be made a voter
  first, which makes no room by itself. Do this for one member at a time, and only while all voters run.
- **The longer snapshot waits** hold once a node of this release leads.
- **A metadata node now checks what another one sends** before it uses it: the leader and the term that a
  message names, and that a snapshot is whole, of this cluster, and the one its message names. What does
  not fit is refused with a WARN line that has the reason. The node goes on. While a node catches up, one
  such line about a part of a snapshot from the leader does no harm: a restart of this node or a slow
  connection is enough for one, and the leader sends the snapshot again. The
  [runbook](runbooks.md#vtopmetaraftstopped) says what to do about the others.
- **The checks hold only on the nodes that run this release,** so upgrade every metadata node. If you have
  removed a metadata node from the group, read
  [After you remove a metadata node](../deploy/cluster-plane.md#after-you-remove-a-metadata-node).
- **Keep the clocks of the metadata nodes right.** The highest term that a node takes from another one goes
  by its clock.
- **A node that is sent a snapshot which needs a newer release** now goes on without it, and does not catch
  up until it is upgraded. Until now it stopped.
- **Always start a metadata node as the same user.** Each start changes the time of `meta.lock`, and a node
  that can neither set it nor write to the file warns `cannot note this start`.
- **Two new commands** are for a group whose voters all run and that elects no leader:
  `vtopctl meta compare-voters` and `vtopctl meta raise-term`. Use them only as
  [their page](metadata-without-a-leader.md) says.

### A large metadata state

This is for a cluster. Before the upgrade, look at `vtop_meta_snapshot_bytes` on the metadata
nodes, or at the size of the newest `.vmsnap` file in a metadata node's data directory.

| Newest snapshot | What changes with this release |
|---|---|
| under 128 MiB | nothing |
| over 128 MiB | [VtopMetaSnapshotLarge](runbooks.md#vtopmetasnapshotlarge) fires, if you load the new rules. Look at the [memory limit](runbooks.md#memory-for-a-large-metadata-state) |
| over 192 MiB | **a consumer group that the cluster does not know yet is refused.** Its client gets `INVALID_GROUP_ID`. Groups that exist go on, on new partitions too |
| over 224 MiB | a new partition of a known group is refused as well. A member can still move the positions it has stored. A data node that still runs v0.12.16 answers `INVALID_REQUEST` for a refused partition |
| over 256 MiB | the metadata nodes have stopped, and this release starts them again |
| over 512 MiB | every metadata node stops when it writes the next one, and does so again after a start |

**v0.12.16 never shows more than 256 MiB, because it cannot write more.** If its metadata nodes have
stopped and the log says `snapshot payload exceeds its bound`, the state is over 256 MiB, whatever the
newest file says. The first snapshot of v0.12.17 then closes the way back. Close below 256 MiB, v0.12.16
still starts, and stops when the state passes it.

It does not matter what made the state large. If it is records of lease epochs, new groups are
refused all the same.

**If you are over 192 MiB:**

1. **Before the upgrade, let each new group that you will need commit once,** on every partition it
   reads. After it, use the name of a group that is not used any more: seek to where the consumer
   should start, and commit that first.
2. **Give every metadata node enough memory:** 4 GiB for a snapshot of 256 MiB, 8 GiB for 512 MiB. A
   node that is sent a snapshot holds several copies of it for a moment. This is an estimate from the
   code, 16 times the snapshot ([the table](runbooks.md#memory-for-a-large-metadata-state)). In one run on
   one machine the peak was 12 times. By the estimate the Helm chart's default limit, 2 GiB, is used up at
   about 128 MiB.
3. **Upgrade every metadata node.** The limits hold only while the leader runs this release, and a node
   of an older one stops when the snapshot passes 256 MiB.
4. **Find what adds records and stop it**
   ([VtopMetaStateGrowing](runbooks.md#vtopmetastategrowing)). Nothing removes a consumer group, so the
   snapshot does not shrink. Records of lease epochs stay in v0.12.x; v0.13.0 can fold them.

**If the metadata nodes have stopped because the snapshot passed 256 MiB,** first raise the memory limit
of each to at least 4 GiB. The chart's default, 2 GiB, is not enough. Then install this release on all of
them and start them all. There is no leader until most of them run, so do not wait for one node
before you go on to the next. Keep the data directories as they are.

**There is no way back while the snapshot is over 256 MiB:** an older release refuses the file and does
not start.

### Kafka clients and producers

- **A producer to a topic on an external cluster** that does not answer now gets `REQUEST_TIMED_OUT` and
  sends again, where the send failed before. **Without idempotence the batch can be stored twice.** With
  idempotence it can be stored twice if the gateway restarts between the two tries. A producer that is
  new to the gateway or to the other cluster, with several batches in flight, can get an earlier batch
  back as failed. The table is in [Cluster plane](../deploy/cluster-plane.md).
- **Other error codes change too** (`KAFKA_STORAGE_ERROR` for a read that cannot be done,
  `NOT_COORDINATOR` for a waiting member when the range is given up, `COORDINATOR_LOAD_IN_PROGRESS` for
  offsets that cannot be read, `REQUEST_TIMED_OUT` or `NOT_LEADER_OR_FOLLOWER` in place of
  `INVALID_RECORD` during a lost quorum). A failed OffsetCommit gets `NOT_COORDINATOR` or
  `REQUEST_TIMED_OUT`, and an OffsetFetch of version 1 that cannot be read has its connection closed.
  Metadata answers `LEADER_NOT_AVAILABLE` for a topic on an external cluster that does not answer. For a
  native topic it no longer reads the log, so a disk that hangs gives no error there.
- **A new consumer group can be refused** with `INVALID_GROUP_ID`, once the metadata snapshot is over
  192 MiB ([above](#a-large-metadata-state)). Clients do not retry that. A consumer that ignores it starts
  at its `auto.offset.reset` next time, and with `latest` it skips records: stop it until its group can be
  stored ([runbook](runbooks.md#vtopmetagroupsrefused)).
- **`vtop_kafka_requests_refused_total` has the new value `reason="not_read"`** for `api="offset_fetch"`
  and `api="fetch"`.

### Alerts and the Helm chart

- **Two new alerts:** [VtopMetaSnapshotLarge](runbooks.md#vtopmetasnapshotlarge) (page) fires when the
  metadata snapshot has been over 128 MiB for 10 minutes, and
  [VtopMetaGroupsRefused](runbooks.md#vtopmetagroupsrefused) (ticket) when a consumer group was refused.
  The text of [VtopMetaStateGrowing](runbooks.md#vtopmetastategrowing) is new, and its thresholds are not.
  The second alert reads the new metric `vtop_meta_group_refusals_total{what}`.
- **With the Helm chart** the upgrade brings the rules if `metrics.prometheusRule.enabled` is set. If you
  load `vtop-rules.yaml` yourself, take the new file.
- **The chart's default memory limit, 2 GiB,** is unchanged. It is used up at a metadata snapshot of about
  128 MiB, by an estimate ([Memory for a large metadata state](../install/helm.md#memory-for-a-large-metadata-state)).

### Log lines

New lines, among others: the WARN lines `kafka partitions are still waiting`, `native produce left open`,
the line that names `lease.admin_peers` and one about a Kafka broker that is up and does not answer, and on
a data node's stderr `could not be shortened` for the journal. On a metadata node:
`is refused, and nothing of it is saved`, `is not used`, `refused before it was proposed`, `cannot lock` and `cannot note this start`.

Changed lines: the gateway's `kafka offsets: the plane refuses the commit` and `... the membership` are now
`kafka OffsetCommit refused: the metadata plane takes nothing new for this group`. A rule on
`lease agent round failed` or `lease watch round failed` no longer finds the missing-address case at the
default level. The WARN for a range that cannot be read again now says `may be gone` where the range can be
lost. The texts of three WARN lines of the Kafka source changed. `kafka offsets: the metadata plane did not
answer a read` comes only at the 1st, 2nd, 4th, 8th time and so on, with the count in `unread`.

### Going back to v0.12.16

**On a cluster, look at the metadata snapshot first.** While it is over 256 MiB there is no way back:
v0.12.16 refuses the file and does not start. Apart from that, v0.12.16 reads everything this release
leaves behind, and ignores `meta.lock`. The faults are then back. Records that retention removed do not
come back. A metadata node that goes back before its next snapshot or membership change can have the old
membership case again.

**On a host with a file or syslog spool source, look before you go back.** If a file or spool was
rotated, cut short or written over, a start of v0.12.16 can skip lines: it commits a `verified` batch and
reads on from its end, also past lines that are not archived, and it can close a failed batch without
reading it again.

1. With `delete_after_commit`, run `vtopctl audit-coverage` first, and copy what it lists as a hole. Then
   let v0.12.17 run until uploads work and what was waiting is archived. Restart it once, and let it
   archive again. Only a start closes the row of a failed batch that was read again.
2. Stop it, and wait for the log line `shutdown flush complete`. Without that line, start v0.12.17 again
   and repeat steps 1 and 2: the query cannot show lines that were read and have no batch yet. If uploads
   do not come back, do step 4 for every file and spool that is not archived to its end. Then run this
   while the engine is stopped:

   ```sql
   SELECT batch_id, source_type, state, created_at, progress_end_json FROM batches
   WHERE source_type IN ('file', 'syslog_spool')
     AND state NOT IN ('source_committed', 'superseded')
   ORDER BY created_at;
   ```

3. **No row:** start v0.12.16.
4. **A row is left:** `progress_end_json` names the file or spool: `path`, and `inode` (compare it with
   `ls -i`).
   - If its disk is not mounted, mount it. Then do steps 1 and 2 once more.
   - If the row stays, copy the file or spool whole to a name that no pattern matches, right before you
     start v0.12.16. Nothing should write to it from the copy until v0.12.16 has begun to read: lines
     written in that time can be missed.
   - If the file at `path` has another inode, the row is of one that was renamed or deleted since. Copy
     that one, if it still exists under a name that no pattern matches.
   - After the start, give the copy a name that a pattern matches, and keep it until it is archived. Some
     lines are archived twice by that.
   - If the file or spool is gone, there is nothing to copy.

**Known open in v0.12.17.** The [roadmap](../ROADMAP.md) lists it under v0.12.17.

## Upgrading from v0.12.15 to v0.12.16

> **On a cluster:** upgrade every node (`vtop-node`), metadata nodes and data nodes. The release has a
> security fix, and a node that runs an older release is still open to the fault. The security advisory
> [GHSA-fmw7-pj9j-rmj7](https://github.com/allamiro/vtop-engine/security/advisories/GHSA-fmw7-pj9j-rmj7)
> has the details.
> Upgrade `vtopctl` last. If the `fencing_epoch` of a replicated range was ever raised in the
> configuration, upgrading is not enough. Read
> [these steps](#a-range-whose-epoch-was-raised-in-the-configuration) before you rebuild anything.
>
> **An archive engine without a cluster** gains little from this release.

A patch release with a security fix (PR #1249) and three fixes for data nodes (PRs #1240, #1244
and #1262). There is no config, format, schema, frame, default or feature-level step, and no one-way
change. The image's `latest` tag moves to 0.12.16. The Helm chart is 0.7.23: nothing in it changed but the versions.

> **Coming from v0.12.14 or earlier,** follow the steps for every release in between. With
> `backend: localfs`, [v0.12.15](#upgrading-from-v01214-to-v01215) asks for the archive's disk to be
> mounted before the first start.

1. **Replace the binaries or the image, and restart,** one node at a time and in any order. Stop
   a node with SIGTERM. A rolling upgrade is safe. After a metadata node, wait until it has caught up
   before the next one ([how to see it](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)).
   While a range's leader runs an older release, its followers go on filing records as that leader does,
   so the fix for a raised epoch does nothing before the leader has it.
2. **If a node does not start,** go on with [metadata nodes](#metadata-nodes-that-do-not-start) or
   [data nodes](#a-data-node-that-does-not-start).
3. **If a range's epoch was ever raised in the configuration,** read
   [below](#a-range-whose-epoch-was-raised-in-the-configuration) before you rebuild its followers: today's
   leader can be the one that lacks acknowledged records.
4. **If you alert on metrics,** watch the new `vtop_broker_sessions_failed_total` of the data nodes. It
   is expected to stay 0; if it rises, the node's log names the peer.

### Metadata nodes that do not start

**This part is for one fault:** stderr has a panic in `redact.rs` that says a byte index is not a char
boundary. The node stopped at an audit record that it still has to write, so it ends again at every start
until v0.12.16 writes it. The cause is in the security advisory
[GHSA-fmw7-pj9j-rmj7](https://github.com/allamiro/vtop-engine/security/advisories/GHSA-fmw7-pj9j-rmj7).
Without that panic, replace no voter, and go on with the [runbook](runbooks.md#vtopmetaraftstopped).

A node of v0.11.0 to v0.12.2 stays up instead, with a green `/healthz`, and answers with errors: count it
as down, and stop it. In v0.10.x a restart should recover the node. Treat the stderr of such a node, and
the log store it goes to, as if it could hold a secret from a request.

- **No majority of the voters works.** Do not go one node at a time and do not wait for a leader: one
  appears once a majority runs. Install v0.12.16 or later on every metadata node, also on those that still
  run, and start them all.
- **A majority still works.** First install v0.12.16 or later on the nodes that are down, and start them.
  Then upgrade the others one at a time, and soon: an older build stops when it applies such an entry. Let
  each catch up before the next.

In both cases:

1. **Keep every data directory and configuration as it is.** Do not replace a voter and do not restore one
   from a copy.
2. **From v0.12.0 or later, go to v0.12.16 or later directly.** The releases in between have the fault
   too. For a metadata node they have one step of their own: a supervisor that restarts it
   ([v0.12.3](#upgrading-from-v0122-to-v0123)). v0.13.0 has more for nodes with a data role: read [its
   notes](#upgrading-from-v012x-to-v0130) first if you go there. Leave archive engines for later, because
   some of these releases have steps for them. In the co-located mode, read the notes for data nodes too,
   once the group has a leader: [v0.12.2](#upgrading-from-v0121-to-v0122),
   [v0.12.3](#upgrading-from-v0122-to-v0123) and [v0.12.8](#upgrading-from-v0127-to-v0128). From an older
   minor release, follow the upgrade steps for every release in between.
3. **Under systemd,** a node that failed too often may need `systemctl reset-failed` before it starts.
4. **With the Helm chart,** run `helm upgrade` without `--atomic` and without `--wait`.
    - No majority works: set `rollingUpdate.partition` of the StatefulSet to 0 first, because a deleted
      pod whose number is below the partition comes back with the old image. After the upgrade delete each
      metadata pod that still runs the old image, and no other. In the co-located mode every pod is a
      metadata pod. The volumes stay.
    - A majority still works: hold the pods back and let them go [one by
      one](../deploy/kubernetes.md#upgrade-notes). The highest number goes first. In a group of three, if
      the pod that is down has a lower number than the ones restarted first, there is no leader for as
      long as each of those restarts takes. That is expected: wait for each to catch up. If Kubernetes
      does not replace the pod whose turn it is after you lowered the partition, delete that pod yourself:
      some versions wait for the pod that is down.
5. **Check** that there is a leader and that every voter's `last_applied` reaches the leader's. Ask each
   voter by itself with `vtopctl meta status`: use a client configuration without `peers`, or compare the
   `node_id`, because another voter can answer for one that is down.

If a node still does not start, it has another cause: its last log lines name it, and the
[runbook](runbooks.md#vtopmetaraftstopped) goes on from there.

**What was tested:** voters of v0.12.16 that still have to write such records start, one alone and two of
three, which then have a leader again (`crates/vtop-node/src/meta_full_disk/audit_records.rs`). The test
runs inside one process and puts the entries into the store of a stopped node. A node that an older
release left in this state was not tried. The steps for Kubernetes follow from its documented behaviour
and were not run on a cluster.

### A data node that does not start

A data node now refuses to start if its disk fails to read one of these files in `data_dir`:
`range.truncate-intent`, `range.retention-intent`, `committed-floor`, `fencing-epochs.leader` and
`fencing-epochs.broken`. Before, it started all the same, and with an unfinished cut it could later
delete acknowledged records on that replica. The error names the file and what the disk answered:

```text
I/O error at <data_dir>/range.truncate-intent: Input/output error (os error 5)
```

1. **Start the node again.** The error does not say that the file is damaged.
2. **If the same file fails again, look at the disk.** If the disk is bad, rebuild the replica on
   another one from the range's leader, as the
   [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) says.
3. **Do not delete the file,** and do not go back to v0.12.15 to get past the error: it starts without
   what the file says.

A running candidate reads these files at each change of role too, and can stop with the same error.

### A range whose epoch was raised in the configuration

Up to v0.12.15 a node that started at a raised `fencing_epoch` did not write that epoch into its
history, so the records that followed were filed under the older one. The upgrade does not put that
right, and nothing on the disk shows it. If you cannot rule it out for a range, take the steps below.

**Which ranges**

- A replicated range without a `lease` block whose `fencing_epoch` was ever raised with a release up
  to v0.12.15, also if it was given a lease since.
- A range with a lease, if a node's configured `fencing_epoch` was above 1 and was just the epoch that
  metadata granted.
- Any replicated range on a plaintext replica plane (`replica_transport: plaintext`), before it gets a
  lease.

A range that had a lease from its first record on is not affected otherwise. That is every
`replicated` range that the Helm chart created since v0.4.0: the chart requires the lease and
`data.fencingEpoch: 0` for it.

**First find out which nodes have led the range.** Before the range had a lease, only your own record of
the configurations shows it. From the lease on, `vtopctl meta transitions` lists the holder of each
epoch. Do not rebuild yet if you cannot tell, or if another node led the range before the node that leads
now, at an epoch from the configuration (raised or not, or granted and the same as the configured one).
Today's leader can then be the one that lacks acknowledged records, and the followers can hold the only
copies.

1. Stop the producers and every node of the range, and copy the data directory of every replica. A
   directory in use changes: a follower can cut records there.
2. Do not give the range a lease if it has none.
3. Once every directory is copied, you can start the nodes and the producers again as they were. Start no
   node on a copy, and rebuild nothing until your report is answered.
4. Keep the copies, and [report it](https://github.com/allamiro/vtop-engine/issues/new?template=data_safety.yml).
   Do not attach records or keys: the report is public. No release before v0.13.0 has a command that
   shows which records one replica has and another lacks. Equal offsets in `vtopctl node status` do not
   rule it out, and `vtopctl segment verify` does not read the newest segment of a range. **With the
   `vtopctl` of v0.13.0 or later, [compare the copies](compare-replicas.md).** The nodes can still run
   v0.12.16, and the last lines of the output say what you may do.

**When to rebuild.** Only if no other node led before, as above, or once your report is answered:

- **The range has no lease yet:** after the leader has started with v0.12.16, and before the range
  gets the lease. A copy made before the leader's first start with v0.12.16 does not help.
- **The range already has a lease:** from the node that leads, once that node runs v0.12.16.
- **The replica plane is plaintext:** change it to TLS first, since a plaintext plane refuses a
  repair. Then rebuild from the leader on v0.12.16, before the range gets a lease.

**How.** One follower at a time: stop it, rebuild it into a new, empty directory, point its `data_dir`
there and start it. Wait until it has caught up before the next one.

```bash
vtopctl node repair --config node-client.yaml \
  --from <node uuid of the range's leader> --into <a new, empty directory> \
  --fencing-epoch <the range's current epoch> --seal-tail
```

Without a lease, the current epoch is the `fencing_epoch` in the leader's configuration. The other
arguments are explained [in the runbooks](runbooks.md#vtopepochhistorybroken).

**Keep the old directory of every follower, also after it has caught up.** The repair does not change it
and does not compare it with the leader's records. It ends with `remaining gap: 0` also if only the old
directory has a record. Remove it only when you know that no record is missing: from v0.13.0 on,
[`vtopctl segment compare`](compare-replicas.md) says so. If you have already
rebuilt a follower and still have its old directory, keep it, and do not start a node on it.

**Still not covered.** A leader whose own history is empty, because it is broken or was never known
for the records it holds, names no epoch, and its followers go on filing new records under the older
one. The [known limitations](../reference/limitations.md#known-limitations) have the details.

**Going back.** v0.12.15 reads everything this release leaves behind. The faults are then back. Do not go
back with a metadata node to get past an error at the start.

**Known open in v0.12.16.** What [v0.12.15](#upgrading-from-v01214-to-v01215) lists as open is still
open. Three more faults are known and not fixed here, and the
[roadmap](../ROADMAP.md#v01216--a-security-fix-a-file-a-data-node-cannot-read-and-an-epoch-raised-in-the-configuration)
describes them under v0.12.16. Two are faults of data nodes and metadata nodes after a failed sync, and v0.12.17 fixes them. The
third can lose an acknowledged record of a replicated range without a `lease` block, after its leader lost
the last records it wrote. **If the disk of such a leader failed, was replaced or was put back from a copy,
or if its log names a failed sync, read the roadmap's steps before you start it again.**

## Upgrading from v0.12.14 to v0.12.15

> **With `backend: localfs`:** mount the archive's disk before the first start of this release
> ([below](#an-archive-in-a-local-directory)).
>
> **On a cluster:** upgrade every data node (`vtop-node`).

A patch release with two fixes, one for the archive engine with the `localfs` backend (PR #1227) and
one for data nodes (PR #1222). There is no config, format, schema, frame, default or feature-level
step, and no one-way change. Engines and nodes can be upgraded in any order. The image's `latest`
tag moves to 0.12.15. The Helm chart is 0.7.22: nothing in it changed but the versions.

> **Coming from v0.12.13 or earlier,** follow the steps for every release in between.
> [v0.12.14](#upgrading-from-v01213-to-v01214) asks for a look at the log with `copytruncate` file
> sources, and with a Kafka source [v0.12.13](#upgrading-from-v01212-to-v01213) asks for an audit
> before the upgrade.

1. **With `backend: localfs`, prepare the archive's directory** as [below](#an-archive-in-a-local-directory).
2. **Replace the binaries or the image, and restart.** Stop an engine or a node with SIGTERM.
3. **On a cluster, look at the replica lag after the last node.** A follower that acknowledged what it
   does not hold now refuses it, so a lag that was hidden can show. If it stays, the data node's log
   says why.

### An archive in a local directory

The engine puts a file, `.vtop-archive`, into `<local_path>/<bucket>/` and writes only where it finds
that file. While the archive's disk is not mounted, batches fail, their source data stays, and they
are archived when the disk is back. Before this release the engine archived into the empty mount
point and committed.

**Before the first start**

1. **Mount the archive's disk.**
2. **Look whether an earlier release archived into the bare mount point.** Such objects are hidden
   under the mounted disk. With the disk unmounted, or through a bind mount of the parent
   directory, look into `<local_path>`. If there are objects, move them into the archive on the
   disk, each to the same path, and leave the mount point empty. Otherwise the bare mount point is
   taken for the archive.
3. **Make sure that the engine may create a file in the bucket's directory.** If it may not, it says so
   in a WARN; create the file by hand.

**If the engine does not start,** and the error says that the directory holds none of the last objects
of the ledger, the disk is probably not mounted. If the directory is right all the same, because the
disk is new, the objects were moved away, or the ledger archived to another backend before, create the
file:

```bash
mkdir -p <local_path>/<bucket>
touch <local_path>/<bucket>/.vtop-archive
```

Do not delete the file, and copy it when you move the archive. [A local archive on its own
disk](../configure/reference.md#a-local-archive-on-its-own-disk) has the rules, a template in `bucket`
included, and the cases that are not covered.

**Going back.** v0.12.14 reads everything this release leaves behind, and ignores the new file. The
faults are then back.

**Known open in v0.12.15.** What [v0.12.14](#upgrading-from-v01213-to-v01214) lists as open is still
open, except for its first two points, which this release fixes.

## Upgrading from v0.12.13 to v0.12.14

> **With a file source whose logs are rotated with `copytruncate`:** search the engine's log
> for `it will not be re-read` ([below](#a-range-that-an-earlier-release-skipped)).
>
> **With Kafka topics compressed with zstd:** they are read from now on. If you excluded them
> with `topic_exclude_regex`, take that out.

A patch release with three fixes for the archive engine (PRs #1205, #1208 and #1213). The
cluster plane is unchanged. There is no config, format, schema, frame, default or feature-level
step, no marker, and no one-way change. Engines and nodes can be upgraded in any order. The
image's `latest` tag moves to 0.12.14. The Helm chart is 0.7.21: nothing in it changed but the
versions.

> **Coming from v0.12.12 or earlier,** follow the steps for every release in between. With a
> Kafka source, [v0.12.13](#upgrading-from-v01212-to-v01213) asks for an audit before the
> upgrade.

1. **Replace the binaries or the image, and restart.** Stop an engine with SIGTERM.
2. **Watch the log of the first start for `does not prove that bytes`.** The line names a copy
   of a file and the byte where the engine goes on in it. There is nothing to do: some lines
   above that byte are archived twice.
3. **With zstd topics, check that the consumer group moves.** The engine reads such a topic from
   where it had committed it. What the topic's own retention has removed by then is not in the
   archive.

**What changed**

- **A copy left by `copytruncate`** is resumed at the first byte that is not proven to be archived
  of the original, and not at the end of its newest archived batch. In rare cases a copy with
  nothing missing is now read from a lower byte, or from its beginning, and archived twice: the
  ledger no longer has the rows of the file's first ranges (`engine.ledger_retention_days`,
  `vtopctl prune-ledger`), has them under another path, or has more than 262,144 rows of the files
  that were copied.
- **A file with a modification time that no calendar has** no longer ends the engine. It is read, and
  `delete_after_commit` keeps it.
- **The lines before a disk sector that cannot be read** are archived. The read after them reports
  the error, as before.
- **zstd** is built into the Kafka client of the released binaries and the image.

### A range that an earlier release skipped

v0.12.0 to v0.12.13 are affected. The engine said that a range would not be read again, but not that
a copy it was about to read still had it.

**Who is affected**

Only a file source, line by line or with `whole_file`, and only when all of this came together:

1. A batch of a file failed, for example because the store could not be reached.
2. The range could not be read again. Nearly always, the file had been copied and truncated in place first (logrotate's `copytruncate`). Rarely, the path could not be opened at that moment, for example because of its mode, and the engine held no descriptor of the file either; the file was then copied and truncated later.
3. A later batch of the same content was committed.
4. The engine was started again with a pattern that matches the copy (such as `app.log*`), before anything of the copy was archived and before anything new of the file was.

The start then took the copy for archived up to the end of the later batch, and went on from there. Rotation by rename is not affected, and neither are the syslog spool and Kafka sources.

**What to do**

1. **Search the engine's log for `it will not be re-read`.** The file is in `start`. If no such line names a file of a file source, there is nothing to do.

    Then get the ranges with `vtopctl audit-coverage --config /etc/vtop/config.yaml`. The line `hole [40, 80): failed and never re-archived` under a file means that byte 40 up to, but not including, byte 80 is missing. A range without a row in the ledger is printed as `gap [40, 80)` and is missing too. So is a range printed as `pending` that was read before the truncation: it lies above a failed one and was never committed. Go by the audit also if the log is gone. The log alone is not enough: before v0.12.13 it named only the lowest failed range of a file, without its end, and a line at a start can name a range that was archived in the meantime.
2. **For each such file, look for an INFO line `it is a copy of the file archived under` with that file's name.** It gives the copy and the byte where the copy was resumed. If that byte is above the range, the range was skipped in the copy too.
3. **While the copy still exists, take the range out of it and have it archived as a file of its own.** The upgrade does not do this by itself once a batch of the copy was committed.

    ```bash
    FROM=40 TO=80
    tail -c +$((FROM + 1)) /var/log/app/app.log.1 | head -c $((TO - FROM)) > /var/log/app/part.tmp
    mv /var/log/app/part.tmp /var/log/app/app.log.recovered-1
    ```

    The first name must not match a pattern of the source. The second must match one, and no file may have had it before. Decompress a compressed copy first. Later rotations can have renumbered it, so look at the bytes before you archive them.

    `audit-coverage` goes on to report the hole, because it judges each file by itself. Keep a note of it.

The ERROR line for the lost range comes again at every start, and counts again, also after the copy was
archived. That is as before.

**Going back.** v0.12.13 reads everything this release leaves behind. The faults are then back, and
zstd topics have to be excluded again.

**Known open in v0.12.14.**

- **With the `localfs` backend, an archive disk that is not mounted is not noticed.** The engine
  creates its directory in the empty mount point and archives there. With `delete_after_commit` the
  sources are then deleted. Have the service depend on the mount (`RequiresMountsFor=` in systemd). A
  fix is planned for the next patch release (PR #1212).
- **A follower whose cut of its log fails, for example on an I/O error, can acknowledge records that
  it does not hold** (data nodes only). Restart a data node after an error of its log's disk. A fix is
  planned for the next patch release.
- **A copy of a file that began again with the same bytes can still be resumed too high.** [Known
  limitations](../reference/limitations.md#known-limitations) has the details.
- **One Kafka partition whose records cannot be decoded ends the pass for every topic,** and the error
  does not name it.
- What [v0.12.13](#upgrading-from-v01212-to-v01213) lists as open is still open.

## Upgrading from v0.12.12 to v0.12.13

> **With a Kafka source, three things to do before the upgrade:**
>
> - **Run `vtopctl audit-coverage` and keep what it prints.** Run it again after the first
>   start. It can fail on a ledger that passed before (step 1).
> - **If you plan to move to another Kafka cluster with the same ledger, read step 2
>   first.** The engine reads every topic there from its beginning, whatever offsets the
>   consumer group has.
> - **A script that runs `process-once` until it prints `no records available` needs a
>   limit on its runs** (step 5).
>
> **Any source:** `vtop_source_replay_refused_total` can rise by more than one for one
> event (step 3).

A patch release with one fix for the archive engine's Kafka source (PR #1189). PR #1194
changes no behaviour. The cluster plane is unchanged. There is no config, format, schema,
frame, default or feature-level step, no marker, and no one-way change. Engines and nodes
can be upgraded in any order. The image's `latest` tag moves to 0.12.13. The Helm chart is
0.7.20: nothing in it changed but the versions.

> **Coming from v0.12.10 or earlier with a Kafka source,** the audit before the upgrade
> has a second reason: failed uploads could leave a hole. See the notes for
> [v0.12.11](#upgrading-from-v01210-to-v01211). Steps that bring such records back while
> Kafka still has them are in
> [Troubleshooting on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/operate/troubleshooting.md#kafka-records-that-are-missing-from-the-archive).
>
> **Coming from v0.12.7 or earlier with data nodes (`vtop-node`), upgrade every data
> node:** until a range's leader runs v0.12.8 or later, repeated leader changes can lose
> an acknowledged record. If you run only the archive engine, this does not concern you.
> In both cases follow the steps for every release in between, as the notes for
> [v0.12.10](#upgrading-from-v0129-to-v01210) say.

1. **Run the coverage audit before the upgrade and after it** (Kafka sources). The engine
    can go on running: the command only reads the ledger and the prune digests.

    ```bash
    vtopctl audit-coverage --config /etc/vtop/config.yaml
    ```

    It can exit 1 where it passed before, and a job that runs it can turn red. The upgrade
    loses nothing: the audit now judges a topic that was deleted and created again apart
    from the old one, by its topic id. What you can see:

    - `hole [0, N): the topic was deleted and recreated ...`. An earlier release skipped the
      first records of the new topic. The engine does not read them again by itself, but
      names them at every start in a WARN line,
      `records of the kafka topic ... are probably missing from the archive`. While the
      topic still holds them, the
      [runbook](runbooks.md#vtopkafkatopicrecreated) has steps that archive them with a
      second engine. Look at the topic's retention first.
    - `hole [A, B): failed and never re-archived`, under the old topic's id. A batch of the
      old topic failed, and the topic was deleted before the range was read again. It was
      listed as pending before, or not at all. The records are not always missing: a range
      that was read in the minute before the engine found the change can be of the new
      topic, and is then archived under the new id. The ledger cannot tell the two apart.
      Recover the range from another copy if you have one.
    - `part`, with `not judged [0, N)`. The new topic's ranges begin above 0, and not where
      the old one's end. Retention can leave the same picture. This alone does not fail the
      audit.

    A `hole` stays in the audit, also after you brought the records back, and there is no
    setting that marks it as dealt with. Keep a note of it and compare later runs with that
    note. The JSON output has two new optional fields: `topic_id` in the unit, and
    `recreated_hole`.

2. **The same ledger with another Kafka cluster is read from the beginning.** A topic has
    another id on every cluster, so every topic of a mirror looks deleted and created
    again, if the ledger holds its id (recorded since v0.10.3). Nothing is lost, but all that the new cluster holds is archived again, also
    where somebody set the group's offsets by hand. Up to v0.12.12 the group's offsets
    there decided. To go on at a chosen offset, before the move: let the engine finish the
    old cluster, stop it, set a `consumer_group` that was never used, set that group's
    offsets on the new cluster, and start. The
    [runbook](runbooks.md#vtopkafkatopicrecreated) has the commands. They were not tried
    with two clusters.

3. **More ranges are named and counted as lost** (all sources). Each failed range that its
    source will not give again is named and counted, not only the lowest one. There is one
    ERROR line and one count in `vtop_source_replay_refused_total` for each. Before, only
    the lowest failed range of a partition, file or spool was named, so the counter can
    now rise by more than one for one event. The alert `VtopSourceReplayRefused` fires on
    any rise, as before. An alert of your own with a higher threshold can need a new one.

    - The next start names and counts a lost Kafka range once more. It can also name one
      that a later batch had archived: `vtopctl audit-coverage` lists only what is missing.
    - A file that is removed after its range was handed back can be named only at the next
      start.
    - **`VtopSourceReplayRefused` can page at a start after the upgrade although nothing new
      was lost.** That is when the ledger still has a failed batch of a topic that was
      deleted and created again. The start names that batch once and retires it. Run
      `vtopctl audit-coverage`: only a `hole` for that range under the old topic's id means
      that records are missing.

4. **A Kafka partition can wait, without an end.** A failed range is read again only while
    the broker still names the topic it was read from. If the broker does not confirm the
    topic, because it does not answer, gives no id or no longer has the topic, the
    partition with the failed range is not read. Nothing is skipped and every other
    partition is read, but the topic's retention goes on. A WARN line,
    `a kafka partition with a failed range to read again is not read yet`, gives the reason
    in `why`, and `vtop_kafka_partition_events_total{event="start_deferred"}` rises. **No
    alert that is shipped fires on it.** Set one on a rise that goes on for some minutes. If
    the broker will never give the id again, for example because the topic was deleted for
    good, a restart does not help: the
    [runbook](runbooks.md#vtopkafkatopicrecreated) has the way out.

5. **`process-once` does not call a waiting partition drained.** It prints
    `Kafka partition(s) or recreated topic(s) are not read yet` and names them, in place of
    `no records available`. The exit code is still 0. A script that repeats the command
    until it sees the old line needs a limit on its runs: with a failed batch of a topic
    that was deleted for good, the old line never comes.

6. **With `auto_offset_reset: latest`, deleting the consumer group no longer skips the
    backlog.** The engine reads on from where its ledger has the partition committed. To
    start at the end of the log, use a `consumer_group` that was never used. This holds
    while the log still reaches back to the ledger's position (see "Known open"). Records
    that an earlier release skipped this way are not read again. `vtopctl audit-coverage`
    lists them as a `gap`, which does not fail the audit, because compaction leaves such
    gaps too. With `earliest` nothing changes:
    the partition is read from the start of its log.

7. **A recreated topic is read from its beginning, whatever `auto_offset_reset` says.** You
    need not stop the engine or restart it for that, if the broker gives topic ids (Kafka
    2.8 or later, and the engine's principal may describe the topic). What the engine read
    of the new topic before it found the change, up to about a minute, is archived twice. A
    topic that was recreated shortly before the old release stopped can be read once more
    from its beginning. **Before you delete a topic, let the engine archive what is left in
    it:** what was not archived goes with it.

8. **Log lines.** These are new, or changed, for the Kafka source. An alert on WARN can fire
    for them.

    | Level | The line says | What to do |
    |---|---|---|
    | WARN | `the kafka topic ... was deleted and recreated (its id changed)`, or `... since the engine last committed these partitions` at a start | nothing: the new topic is read from its beginning |
    | WARN | `records of the kafka topic ... are probably missing from the archive`, at every start | an earlier release skipped them: see step 1 |
    | WARN | `the log of this kafka partition ends below where the ledger has it committed` | check the topic's other partitions if the topic was recreated |
    | WARN | `a kafka partition is not read yet`, `a kafka partition to be read from the beginning of its log is not read yet`, `the recreated kafka topic ... is not read yet` | nothing is skipped. If it repeats, check the leader or coordinator that the line names |
    | WARN | `a kafka partition with a failed range to read again is not read yet`, with the reason in `why` | nothing is skipped. If it repeats, check the brokers. If the topic was deleted for good, see step 4 |
    | WARN | `a failed range of this kafka partition was read again, and the broker then gave the topic another id` | nothing: what was read is dropped, and another of these lines follows |
    | WARN | `a broker names an id of the kafka topic ... that the engine takes for an older topic's`, and `the brokers do not agree on the id of the kafka topic` | look for a broker that has lost contact with its controller |
    | WARN | `the consumer group has no committed offset for this partition` and `could not ask the broker for the consumer group's committed offset`: they now say which position is used | with `latest`, nothing: the ledger is used |
    | ERROR | `a failed range of ... was to be read again, and its topic was deleted and recreated first`, one line for each range, with the offsets that are not archived in `range` | recover the range from another copy if you have one. Step 1 has the case where its records are archived under the new id |
    | ERROR | a failed batch `was not archived, and its topic was deleted and recreated since`, at a start: the batch is retired | nothing is left to read again. `vtopctl audit-coverage` lists as a hole what is missing. A range that a later batch archived is not missing |
    | INFO | `no kafka offset committed: the range is archived and verified, and was read from the topic as it was before it was deleted and recreated`, `kafka partition is read from the beginning of its log`, and `the ledger holds ranges of the kafka topic ... from before it was deleted and recreated` | nothing |

    `could not hand a failed range back to its source; it will not be re-read` (ERROR, every
    source) is not new, but now comes once for each range, with `range`, and not only for the
    lowest one. The same holds at a start for `recovery could not hand an incomplete range
    back to its source; it will not be re-read`.

**What was fixed.** Three faults of the Kafka source, in releases up to v0.12.12:

- A topic was deleted and created again. The engine kept its position in the old topic, and
  skipped the records of the new one below it as soon as the new log was longer.
- With `auto_offset_reset: latest`, a start that found no offset of the consumer group began
  at the end of the log. What was written since the last commit was never read.
- A batch failed, and its topic was deleted and created again before the range was read
  again. The engine read those offsets from the new topic. The ledger and the manifest then
  name the old topic's range over records of the new topic, the lost range was reported
  nowhere, and the audit takes it for archived. **A ledger does not show where this
  happened.** If you know that a topic was recreated while batches were failing, compare the
  archive of that time with the producers or another copy.

**Which sources.**

- **Kafka:** had the three faults, fixed here. A Kafka source has no files.
- **File, whole files and syslog spool:** do not have them. They number their bytes by the
  file, not by a name that can be given to other content, and have no group offset. A spool
  that is replaced by one with the same inode number and the same first 4,096 bytes is still
  open, see below. Step 3 changes what they log and count.

**Tested, and only read in the code.**

- Tested on a live Kafka broker (4.3.1): a topic recreated while the engine runs, is
  stopped, or was killed; a failed range of such a topic; a group that was deleted, with
  `latest` and `earliest`; a partition that waits while another topic is read. The first two
  faults were also tested on three brokers, the third on one only
  ([run](https://github.com/allamiro/vtop-engine/actions/runs/51489402364),
  [run](https://github.com/allamiro/vtop-engine/actions/runs/51720569802)). The v0.12.12
  binary skipped the first 200 records of a recreated topic: this release's audit fails on
  that ledger and names the range.
- Tested with a stand-in for the broker or the source: what `process-once` prints and its
  exit code, the way out with a new consumer group, and one ERROR line and one count for
  each lost range of Kafka, files and spools. Whole files share the code of files and were
  not tried on their own.
- Only read in the code: the move to another cluster, a broker before Kafka 2.8, and the
  last two faults in a released binary. They were seen on this release's code without the
  fix.
- Not run: this change on AWS.

**Known open in v0.12.13.**

- **A recreated Kafka topic can still lose its first records without an error** where the
  engine cannot see the change: a broker that gives no topic ids (before Kafka 2.8, or when
  the engine's principal may not describe the topic), and a topic recreated while the engine
  was stopped when every range the ledger holds of it was recorded without an id. There,
  stop the engine before you recreate the topic, then read the new topic with a consumer
  group that was never used and a ledger of its own. A broker that still serves the old log
  more than 5 seconds after the engine found the new topic can give records of the old topic
  that are archived as the new one's.
- **A failed range can still be read from the new topic** if brokers go on naming the old
  topic while the partition's leader already serves the new log, if the engine restarts in
  between (also from one `process-once` to the next), or if the range was recorded without a
  topic id. Its records are then archived as the old topic's range.
- **The audit can pass although a failed range is lost.** For Kafka, that is when a broker
  names the old topic again after the running engine gave the range up. The log then has the
  ERROR line `its topic was deleted and recreated first`, and after it the WARN
  `the brokers do not agree on the id of the kafka topic`: go by the ERROR line. For files,
  whole files and spools, it is when the file is gone and no later range of it was archived:
  go by the ERROR line `it will not be re-read` and the alert `VtopSourceReplayRefused`.
- **An archived Kafka range can be named as lost.** This is rare: the engine was killed after
  a batch was verified and before its commit, an earlier try of the same range had failed,
  and the topic was recreated soon after the start.
  `vtopctl audit-coverage` lists only what is missing.
- **With `auto_offset_reset: latest`, a Kafka source can still skip records that are in the
  topic,** when retention has removed the position that the engine wants to read from, while
  it was stopped or before it read a failed batch again. It then goes on at the end of the
  log. Use `earliest`, the default.
- **A consumer group whose offset is above the end of the log,** for example after an unclean
  leader election, is not compared with the log. With `latest` the engine goes on at the end
  of the log, and a range whose upload fails is then not read again.
- **A range without a topic id that was verified, but whose Kafka commit failed before the
  topic was recreated,** is committed at the next start. That can put the old position back,
  so that records of the new topic are skipped.
- **A file or syslog spool that is renamed to a name no pattern matches is not followed.**
  What the engine had not read by the rename is missing from the archive, and so is what a
  writer still adds to the old file afterwards. This holds for file, whole-file and syslog
  spool sources, as in earlier releases. While the engine runs and has caught up, the gap is
  what was written since its last read, about one `batching.idle_poll_interval_ms` (2 s by
  default). With a backlog, after a stop, or between two `process-once` runs, it is
  everything that was not read yet.
    - How it shows: hardly at all. No metric counts it, and `process-once` still exits 0. A
      WARN, `file replaced (inode A -> B); the new file is read from byte 0`, comes at every
      such rotation and does not say that lines were lost.
    - What to do: have a pattern match the names your logs are rotated to, and use names that
      do not change after the rename, such as logrotate's `dateext`. Do not compress or
      delete a rotated file before the engine has read it. The file source then goes on where
      it was; a renamed spool is read again from its start, so its lines are archived twice.
      If lines are missing already and the old file still exists, add such a pattern and
      restart the engine.
    - The v0.12.10 and v0.12.12 notes say that the file source follows a renamed file. That is
      so only if a pattern matches the new name. File and whole-file sources do read a failed
      batch again from the renamed file, unless more than 128 files have one at once.
- **A syslog spool that is replaced, or cut short and written again in place, can lose its
  beginning to the archive,** as in earlier releases. If the new content has the same inode
  number and the same first 4,096 bytes, and is long enough, the engine goes on at the old
  position. The beginning of the new content, up to that position, is skipped without an
  error. The sure way to avoid it is to put no constant header of 4 KiB or more at the start
  of spools.
- **A syslog spool that is rotated while the object store refuses batches can lose the lines
  of a failed batch,** as in v0.12.12. If the spool was renamed before the batch is read
  again, and no pattern matches the new name, the lines are missing. The same happens if the
  engine may not open the spool or its directory at the moment the batch fails. Do not rotate
  spools while `vtop_failed_total` rises. How it shows, how to get the lines archived
  afterwards, and what `copytruncate` does to files, whole files and spools are in the notes
  for [v0.12.12](#upgrading-from-v01211-to-v01212).
- **Some paths are still left out without a log line:** a name that is not valid UTF-8, and
  two cases behind a `**` in a pattern.
  [Known limitations](../reference/limitations.md#known-limitations) names them.
- **The rest of the list for [v0.12.10](#upgrading-from-v0129-to-v01210) is unchanged:** a
  syslog spool that is renamed while it is being archived, an engine that is killed again and
  again before its batches are due, an empty SQLite ledger, a replica's lost disk, a range
  that stays without a leader, an older copy of the metadata nodes' directories, and a crash
  in the middle of a segment roll.

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.12 reads everything this release leaves behind. The
faults are then back, and its audit again counts the old topic's ranges for the new one's.

## Upgrading from v0.12.11 to v0.12.12

> **With a file, whole-file or syslog spool source, the log can name directories that
> were left out without a word before.** Up to v0.12.11, a directory that the engine's
> user may not read was skipped, with no log line and no count. Now it counts as a read
> error on every pass, and an alert of your own on `vtop_source_read_errors_total` can
> page. You can look for such directories before the upgrade (step 1).

A patch release with one fix for the archive engine (PR #1182). The
cluster plane is unchanged. There is no config, format, schema, frame, default or
feature-level step, no marker, and no one-way change. Engines and nodes can be
upgraded in any order. The image's `latest` tag moves to 0.12.12. The Helm chart is
0.7.19: nothing in it changed but the versions.

> **Coming from v0.12.10 or earlier with a Kafka source, run `vtopctl audit-coverage`
> before the upgrade,** as the notes for
> [v0.12.11](#upgrading-from-v01210-to-v01211) say. Steps that bring lost records
> back while Kafka still has them are in
> [Troubleshooting on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/operate/troubleshooting.md#kafka-records-that-are-missing-from-the-archive).
>
> **Coming from v0.12.7 or earlier with data nodes (`vtop-node`), upgrade every data
> node:** until a range's leader runs v0.12.8 or later, repeated leader changes can lose
> an acknowledged record. If you run only the archive engine, this does not concern you.
> In both cases follow the steps for every release in between, as the notes for
> [v0.12.10](#upgrading-from-v0129-to-v01210) say.

1. **Directories and files that cannot be looked up are named now** (file, whole-file
    and syslog spool sources). Every release up to v0.12.11 left out a directory that the
    engine's user may not list, and a file whose directory this user may not search (no
    `x`), also when the path is written without a wildcard. Now each one counts in
    `vtop_source_read_errors_total` on every pass, and a WARN line
    `source read failed; skipping this cycle` names it. The files are late, not lost,
    while they are still on disk: once the directory is open, the engine archives them
    from their first line, without a restart. v0.12.11 does that too. A file that the
    engine may not open (mode `000`) was reported before, and still is.

    The labels of the metric are `tenant` and `source_type`; the path is only in the log.
    The alert rules shipped with this release have none on it. If you load
    `VtopSourceReadErrors` from the rules on `main`, or have an alert of your own, it can
    fire about 20 minutes after the upgrade.

    You can look for such paths before the upgrade. You need not: after it the log names
    them. For the pattern `/var/log/**/*.log` and an engine that runs as `vtop`:

    ```bash
    cd / && sudo -u vtop find -L /var/log -ls >/dev/null
    ```

    - `/var/log` is the last directory before the first wildcard. For a path without a
      wildcard, give the whole path.
    - The list of files goes to `/dev/null`. Each `Permission denied` line that is left
      names a path the engine's user cannot get at, also when a directory above it is the
      closed one. Give that user read and search (`r-x`) on the closed directory, or
      narrow the pattern.
    - No output means that nothing was found. Any other line, such as `unknown user`,
      means that the check did not run.
    - It works on Linux and macOS. For a container, run it inside:
      `docker exec vtop-engine find -L /logs -ls >/dev/null`, with your container and path.
    - It looks at the whole tree, so it can name directories that your pattern does not
      reach, and `lost+found`, which the engine leaves out by itself. It cannot see what
      systemd closes for the service only, for example with `ProtectHome=true`.

2. **A Kafka cluster that nobody can reach counts in the same metric.** Up to v0.12.11
    there was an ERROR line, `process cycle error`, but no count. If you have an alert on
    the metric, silence it for planned work on the brokers.

3. **The WARN `source read failed` comes once a minute for each path, no longer on every
    pass.** Two closed directories give two lines. Whoever counts these lines sees fewer of
    them: the number held back is in `suppressed`, and the metric counts every failure. One
    pass names at most 100 paths, and one line more gives the number of the others.

4. **`process-once` can start to write to stderr.** For a path that cannot be read it now
    prints `source(s) could not be read`, with a WARN line on stderr, so cron can start to
    send mail for it. It still exits 0. Up to v0.12.11 it could say `no records available`
    for a directory that it could not list.

5. **`vtopctl discover` lists such paths like any other.** It does not mark them.

**Which sources.**

- **File and whole files:** had the silent directories and files, fixed here.
- **Syslog spool:** had them too, fixed here.
  A spool that was replaced or written again is not covered, see below.
- **Kafka:** a cluster that cannot be listed now counts.
  A recreated topic is not covered, see below.

**Known open in v0.12.12.**

- A Kafka topic that is deleted and created again while the engine runs can lose
  the first records of the new topic to the archive, as in earlier releases, and
  a restart does not bring them. Before you recreate a topic, stop the engine and make
  sure that `auto_offset_reset` is `earliest`; start it again afterwards. The steps for a
  topic that was recreated are in the
  [runbook on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/operate/runbooks.md#vtopkafkatopicrecreated).
- With `auto_offset_reset: latest`, a Kafka source can go on at the end of a partition
  and skip records that are still in the topic, as in earlier releases. Use `earliest`,
  the default. It happens when
    - retention has removed the position that the engine wants to read from, while it was
      stopped or before it read a failed batch again;
    - a start finds no offset of the consumer group for the partition: the group was
      deleted, or its offset has expired. Kafka's default is 7 days after the last commit
      for that partition, also while the engine runs. With `earliest` nothing is skipped in
      this case, but the engine reads the partition from its first record, so what is still
      there is archived twice.
- A syslog spool that is replaced, or cut short and written again in place, can lose its
  beginning to the archive, as in earlier releases. If the new content has the same inode
  number and the same first 4,096 bytes, and is long enough, the engine goes on at the old
  position. The beginning of the new content, up to that position, is skipped without an
  error. The sure way to avoid it is to put no constant header of 4 KiB or more at the
  start of spools.
- A syslog spool that is rotated while the object store refuses batches can lose the lines
  of a failed batch to the archive. The engine reads such a batch again from its spool. If
  the spool was renamed before that, and no pattern matches the new name, the lines are
  missing. Ordinary log rotation during an outage is enough. The same happens if the engine
  may not open the spool or its directory at the moment the batch fails.
    - How it shows: the alert `VtopSourceReplayRefused` and an ERROR line that says
      `it will not be re-read`. In five tries the ERROR line came only at the next start of
      the engine. Until then a WARN, `cannot be rebuilt as first cut`, said `nothing is
      lost`, which is wrong. If a pattern matches the new name, the lines are archived from
      there, but the alert still comes.
    - What to do: do not rotate spools while `vtop_failed_total` rises. To get the lines
      archived afterwards, copy the rotated spool to a new name that a pattern matches
      (tested). The engine archives the whole copy, so its other lines are archived twice.
    - Other sources: file and whole-file sources read a failed batch again from the renamed
      file and do not have this, unless more than 128 files have a failed batch at once.
      Kafka has no files. (Corrected after the release: lines that such a source had not
      read at all by the rename are missing in the same way.)
    - With `copytruncate`, files, whole files and spools all lose the lines of a failed
      batch, because only the copy still has them. In three tries each, the ERROR line came
      at once for whole files, but only at the next start for files and spools. Here too, a
      second copy under a name that a pattern matches got the lines archived (tested for
      all three).
    - Found in v0.12.11; earlier releases were not checked one by one.
- The rest of the list for [v0.12.10](#upgrading-from-v0129-to-v01210) is
  unchanged: a file or syslog spool that is renamed while it is being archived, an
  engine that is killed again and again before its batches are due, an empty SQLite
  ledger, a replica's lost disk, a range that stays without a leader, an older copy
  of the metadata nodes' directories, and a crash in the middle of a segment roll.
  (Corrected after the release: the first point named spools only.)

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.11 reads everything this release leaves behind. The
fault is then back.

## Upgrading from v0.12.10 to v0.12.11

> **With a Kafka source, run `vtopctl audit-coverage` before the upgrade.** v0.11.0
> to v0.12.10 can leave a hole in the archive of a partition after failed uploads,
> without an error. The upgrade stops new ones. It does not bring back a range
> that is already lost.

A patch release with one fix for the archive engine's Kafka source (PR
#1174). The cluster plane is unchanged. There is no config, format, schema,
frame, default or feature-level step, no marker, and no one-way change. Engines
and nodes can be upgraded in any order. The image's `latest` tag moves to 0.12.11.
The Helm chart is 0.7.18: nothing in it changed but the versions.

> **Coming from v0.12.7 or earlier, upgrade every data node before it leads a
> range again,** and follow the steps for every release in between, as the notes
> for [v0.12.10](#upgrading-from-v0129-to-v01210) say.

1. **Before the upgrade, look for holes that are already there** (Kafka sources).
    The engine can go on running: the command only reads the ledger and the prune
    digests.

    ```bash
    vtopctl audit-coverage --config /etc/vtop/config.yaml
    ```

    A lost range makes it exit 1. It names the partition, the offsets (the second
    one is the first offset after the hole) and the failed batches:

    ```text
    hole [40842, 49408): failed and never re-archived (...)
    ```

    Keep the output. The engine's log does not report the hole as a fault: it says
    that the range is already archived, or at the next start that there is nothing to
    re-read, and it says the same when that is true. The consumer group's lag goes
    back to 0. Only the audit tells the two apart. It has limits. It says nothing of
    a partition that has not committed a batch yet. Below a partition's first
    committed offset it reports only ranges that a failed batch names. Rows that
    were pruned without a digest are not seen.

2. **After the first start of v0.12.11, run it again.** That start marks the row of
    a range that is already lost as `SUPERSEDED`, because the partition has
    committed past it. So does a restart of an earlier release. The range is not
    read again. In our tests the audit still named the hole after a restart, in 13
    of 13 runs. Those restarts were of the old release; by the code the new one
    behaves the same. Keep the first output anyway.

3. **If there is a hole, look at the topic's retention first.** The missing records
    are then only in Kafka, until the topic's own retention removes them. While Kafka
    still has them, a second engine can bring them back. The steps are in
    [Troubleshooting](troubleshooting.md#kafka-records-that-are-missing-from-the-archive).
    They were tested after the pages inside v0.12.11 were finished, so those still
    say that there are none.
    With v0.12.10's Kafka source, small batches and the store stopped five times for
    20 s, 12 of 12 runs left a hole: 987 to 9,194 of 375,000 records a run that no
    committed batch covers. In three of the 12, all or a part of them were still in
    the bucket, in objects that no committed batch names. With the fix nothing was
    lost in 12 of 12 runs ([run](https://github.com/allamiro/vtop-engine/actions/runs/51457518672)).

4. **What changed.** Two batches of one partition were in flight and both failed.
    If the one with the higher offsets failed first, in an earlier pass, the source
    went back to its start, and then refused to go back further for the lower one,
    as if that position were a committed offset. The next commit went past the
    lower range. Now a rewind stops only at what the ledger or this process has
    committed or, where they give no resume point for the partition, at the
    consumer group's offset at the first rewind. It never moves forward over a
    range that is still to be read again. Records above the lower range can be
    archived twice, as after any failed batch.
    `batching.max_concurrent_batches: 1` is not a full way around it on an older
    release: in staged failures it avoided the loss when only the store failed (0
    of 6, against 6 of 6 at the default), but not when a ledger write failed first
    (3 of 3 lost).

5. **Log lines.** One is changed and two are new.
    - INFO, changed: the ledger, or this process, has committed the partition
      through that offset. Up to v0.12.10 the line ended with
      `the range is already archived`. A commit further up does not show that, and
      for a lost range it was not true. The line begins with
      `kafka rewind clamped to the committed frontier`.
    - WARN, new: the engine has no resume point for the partition from the ledger,
      and only the consumer group's offset stops the rewind. Nothing then shows
      that the records below it are archived. Once the partition has committed a
      batch, run the audit. The line begins with
      `kafka rewind stops at the offset the consumer group had committed`.
    - WARN, new: the broker did not answer, or answered with an error. The range is
      read again from its start, which can archive records twice and skips none.
      The line begins with
      `could not read the consumer group's committed offset for the first rewind`.

    An alert on WARN can fire for the two new ones.

**Which sources.**

- **Kafka:** had the fault, fixed here.
- **File:** does not have it. A rewind stops only at the committed byte.
- **Whole files:** do not have it, for the same reason.
- **Syslog spool:** does not have it, for the same reason.

**Known open in v0.12.11.**

- A Kafka topic that is deleted and created again while the engine runs can lose
  the first records of the new topic to the archive, as in earlier releases, and
  a restart does not bring them. The steps are in the
  [runbook on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/operate/runbooks.md#vtopkafkatopicrecreated).
- A syslog spool that is replaced or written again can lose its start to the
  archive, as in earlier releases. If the new spool has the same inode number and
  the same first 4,096 bytes, and is long enough, the engine goes on at the old
  position and skips what is below it, without an error.
- The rest of the list for [v0.12.10](#upgrading-from-v0129-to-v01210) is
  unchanged: a file or syslog spool that is renamed while it is being archived, an
  engine that is killed again and again before its batches are due, an empty SQLite
  ledger, a replica's lost disk, a range that stays without a leader, an older copy
  of the metadata nodes' directories, and a crash in the middle of a segment roll.
  (Corrected after the release: the first point named spools only.)

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.10 reads everything this release leaves behind. The fault
is then back.

## Upgrading from v0.12.9 to v0.12.10

> **For the syslog spool source, check two things first.**
>
> - **Memory:** about 2.5 times `batching.max_concurrent_batches` times
>   `batching.max_bytes`, plus about 50 MB, has to fit in the engine's memory
>   limit. The defaults need about 2 GiB.
> - **Rotated names:** if a pattern matches the names your spools are rotated to,
>   use names that do not change after the rename, such as logrotate's
>   `dateext`. Numbered names are archived again at every rotation. If no
>   pattern matches the rotated names, what was not read by the rename is lost
>   to the archive, for files as for spools. (Corrected after the release.)
>
> **For file and spool sources, `process-once` can now log a WARN on an ordinary
> run.** An alert on WARN, or cron's mail, can come for it. It is not a fault.

A patch release with one fix for the archive engine (PR #1169). The cluster plane
is unchanged. There is no config, format, schema, frame, default or feature-level
step, no marker, and no one-way change. Engines and nodes can be upgraded in any
order. The image's `latest` tag moves to 0.12.10. The Helm chart is 0.7.17:
nothing in it changed but the versions.

> **Coming from v0.12.7 or earlier, upgrade every data node before it leads a
> range again.** Only a leader on v0.12.8 or later has the fix for the loss of an
> acknowledged record after repeated leader changes. Follow the steps for every
> release in between: those for v0.12.7 have one that a PostgreSQL ledger needs
> before the first start, and since
> [v0.12.9](#upgrading-from-v0128-to-v0129) a scheduled check of a SQLite ledger
> that is missing fails.

1. **A large syslog spool backlog no longer has to fit in memory.** Up to
   v0.12.9 one pass of the syslog spool source read up to `batching.max_bytes`
   from every spool with new data. With a memory limit below that, the kernel
   killed each start in its first pass and nothing was archived. No data was
   lost by it. A pass now takes in what fits in `max_concurrent_batches` times
   `max_bytes`, as the file source does since v0.12.6. With the file and the
   spool source both enabled, each has that much.
   The memory limit still has to be above that: set the two values so that
   about 2.5 times their product, plus about 50 MB, fits in it. The defaults
   multiply to 800 MiB, so a host with 1 GiB on the defaults can still be
   killed. Lower either value there. This was measured on the syslog spool
   source with lines of 201 bytes; shorter lines cost more memory per byte,
   and with both sources enabled the product counts twice.
2. **If a pattern matches the names your spools are rotated to, expect more
   lines archived twice while a backlog drains.** The syslog spool source reads
   a renamed spool again from its start, so what was archived before the
   rename, up to the whole spool, is archived again. That is not new, but the
   engine now reads the active spool more often during a backlog and archives
   more of it before the rename. In our test (a backlog of 1.25 GiB, 40 times
   the room, and a rename every 3 s) 64 to 83 % of the live lines were archived
   twice in six runs, against 14 to 19 % with v0.12.9 in three.
   **If your rotation renumbers old files** (logrotate's default: `.1` becomes
   `.2`), every matched rotated file is read again at every rotation, in this
   release and earlier ones: with `rotate 7` and `app.log*` a line can be
   archived up to eight times. Use names that do not change after the rename,
   such as logrotate's `dateext`. We measured both: eight times with numbered
   names and twice with `dateext`, the same on v0.12.9 and v0.12.10.
   Matching loses nothing only if the rotated file stays as it is until it has
   been read, not if it is compressed or deleted first.
   Not matching the rotated names avoids the duplicates, at a price: what the
   engine had not read by the rename is lost to the archive. In the backlog test
   that was 17 to 34 % of the live lines (78 to 84 % with v0.12.9). With no
   backlog the gap is what was written since the last read, up to about one
   `batching.idle_poll_interval_ms` (2 s by default; a lower value makes it
   smaller). With a backlog or a stopped engine it can be the whole spool.
   Choose by which of the two you can carry, and rename less often if you can.
   The duplicates are the syslog spool source's only. The file source follows a
   renamed file to a name that a pattern matches: in the renumbering test, where
   the pattern matched, it archived every line once. If no pattern matches the
   new name, the file source has the same gap as the spool source, in whole-file
   mode too. It was not in the backlog runs above
   ([Known limitations](../reference/limitations.md#known-limitations)).
   (Corrected after the release.)
3. **`process-once` says when a file or spool holds more than one run reads.**
   A run archives at most `max_records` lines and `max_bytes` of each. The new
   line, `source(s) hold more than one run reads of each`, comes after the
   batches, on stdout, or on stderr with `--json`. A WARN event, with the count
   in `sources_read_in_part`, goes to stderr with and without `--json`. Both now
   come from every run that leaves complete lines unread, an ordinary run over
   plain files included. So a run that wrote nothing to stderr with
   `engine.log_level: WARN` can write there now: cron sends mail for it, and an
   alert on WARN fires. Exit codes and what a run archives are the same.
4. **The time for a syslog spool backlog is about the same.** In five pairs of
   runs each: 40 spools of 32 MiB in 24.7 s against 24.9 s with v0.12.9, and
   3,000 spools of 128 KiB in 17.7 s against 17.8 s, with about a third of the
   memory in the first case (517 MB against 1,802 MB). Eight spools of 64 MiB
   took 11.0 s against 9.3 s. That difference is at the end of the drain: the
   last batches are read later now, and wait 1 to 3 s for their age
   (`batching.max_batch_age_seconds`, 1 s in this test) and an idle pause. It
   comes once in a drain and does not grow with the backlog. With a rename
   every 3 s on one CPU, a backlog of 1.25 GiB took 58 to 60 s against 52 to
   53 s, because more small batches of the active spool are archived meanwhile.

**Known open in v0.12.10.**

- A syslog spool that is renamed while it is being archived costs duplicates or
  a gap, and a file that is renamed to a name no pattern matches costs a gap: see
  step 2. (Corrected after the release.)
- A Kafka topic that is deleted and created again while the engine runs can lose
  the first records of the new topic to the archive, as in earlier releases, and
  a restart does not bring them. The steps are in the
  [runbook on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/operate/runbooks.md#vtopkafkatopicrecreated).
- An engine that is killed again and again before its batches reach
  `batching.max_batch_age_seconds` (60 s by default) archives nothing from a
  source that does not fill a batch, for as long as that goes on, as in earlier
  releases. The data is late, not lost, while the source still has it. An orderly
  stop archives what was read. A lower value shortens the wait. For files and
  spools, but not with `whole_file`, the fix (#1162) comes with v0.13.0.
- An empty SQLite ledger that is already at the path still passes the checks, as
  in v0.12.9.
- A replica's lost disk is covered only in part, as in v0.12.9. Read
  [A replica's disk was lost](lost-replica-disk.md).
- After repeated leader changes a range can stay without a leader until the
  first leader returns, as in v0.12.9. No record is lost by it.
- Do not put back an older copy of the metadata nodes' directories: it can lose
  acknowledged records, and there is no tested procedure for it.
- A crash in the middle of a segment roll can leave a data node that refuses
  to start, with "its tail was sealed without a successor", as in earlier
  releases. The
  [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
  has the steps. The fix (#1081) comes with v0.13.0.

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.9 reads everything this release leaves behind. A large
syslog spool backlog then has to fit in memory again.

## Upgrading from v0.12.8 to v0.12.9

> **A scheduled check that passed by mistake now fails.** With a SQLite ledger,
> `vtopctl scrub`, `audit-coverage`, `audit verify` and `prune-ledger` exit 1
> when there is no file at the path that `engine.state_store` names. Before,
> they created an empty ledger there, and the checks said PASSED of it. If one
> of them now says `there is no ledger at ...` on an engine that has been
> running, its earlier passes said nothing about the archive.

A patch release with two fixes for SQLite ledgers (PR #1155), two for
the cluster plane (PRs #1148 and #1151) and one for the macOS release build (PR
#1154). There is no config, format, schema, frame, default or
feature-level step, no marker, and no one-way change. Nodes and engines can be
upgraded in any order. The image's `latest` tag moves to 0.12.9. The Helm chart
is 0.7.16: nothing in it changed but the versions.

> **Coming from v0.12.7 or earlier, upgrade every data node before it leads a
> range again.** Only a leader on v0.12.8 or later has the fix for the loss of an
> acknowledged record after repeated leader changes. Follow the steps for
> [v0.12.8](#upgrading-from-v0127-to-v0128) and for every release in between:
> those for v0.12.7 have one that a PostgreSQL ledger needs before the first
> start.

1. **Look once at what your scheduled checks print, before the upgrade or after
   it** (SQLite ledgers only). On an engine that has archived something, 0 ledger
   rows mean that the check reads another ledger than the engine:
   `0 ledger row(s)` in the first line of the scrub and of the coverage audit, or
   `total batches: 0` from `vtopctl status`. With `--json` it is
   `sources.ledger_rows` at 0 for the scrub and `ledger_rows` at 0 for the
   coverage audit. Correct the path or mount the volume, and run both again. A
   container job without the ledger's volume began with a new ledger at every
   run.
2. **Look for an empty ledger that is already there.** It counts as a ledger, so
   the checks still pass on it. An earlier release may have left one at a wrong
   path. `vtopctl status`, `verify-manifest`, `audit list` and other commands
   still create one where there is none. Do not start an engine on it: its file
   and spool sources are read again from the beginning.
3. **Start the schedule of the checks after the engine's first start**, which
   creates the ledger. A check that runs before it exits 1 now.
4. **Do not trust an old metrics file.** A refused run leaves the file as it was,
   so it can go on showing `vtop_coverage_audit_passed 1` and an old success of
   the scrub, also one that an empty ledger gave. Watch the exit status of the
   job, or alert on the age of `vtop_scrub_last_run_timestamp_seconds` and
   `vtop_coverage_audit_last_run_timestamp_seconds`.
5. **`scrub` and `audit-coverage` with `--digest-dir` need the ledger too.** With
   the SQLite ledger lost they used to check the batches in the prune digests
   alone. They are refused now. Restore the ledger from its backup first. If only
   the digests are left, copy the config, set `engine.state_store` in the copy to
   a new file that no engine uses, and run `vtopctl migrate --config <copy>`,
   which creates an empty ledger there. Then run both commands with
   `--config <copy> --digest-dir <dir>`. They check the pruned batches alone and
   report 0 ledger rows. A batch that was still in the lost ledger is in no
   digest, so it is not checked.
6. **Upgrade the data nodes one at a time.** Start each again and let it catch up
   before you stop the next. On a `segment_format: v1` range (the default) that
   nobody writes to, stop each node in order (SIGTERM) and restart the one that
   leads last, as for v0.12.8.
7. **Expect a few more reads when metadata does not answer.** Each node that does
   not hold the lease reads it three times more in a whole outage. With three
   voters its busiest second has about 12 requests instead of about 3.

**Known open in v0.12.9.**

- A replica's lost disk is covered only in part, as in v0.12.8. Read
  [A replica's disk was lost](lost-replica-disk.md).
- After repeated leader changes a range can stay without a leader until the
  first leader returns, as in v0.12.8. No record is lost by it.
- Do not put back an older copy of the metadata nodes' directories: it can lose
  acknowledged records, and there is no tested procedure for it.
- A crash in the middle of a segment roll can leave a data node that refuses
  to start, with "its tail was sealed without a successor", as in earlier
  releases. The
  [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
  has the steps. The fix (#1081) comes with v0.13.0.
- An empty SQLite ledger that is already at the path still passes the checks:
  see step 2.

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.8 reads everything this release leaves behind, and its
checks again pass on a SQLite ledger that is missing.

## Upgrading from v0.12.7 to v0.12.8

> **Upgrade every data node that can lead a range.** This release fixes the loss
> of an acknowledged record after repeated leader changes. The fix is the
> leader's: a range stays exposed while a node on an earlier release leads it,
> whatever its followers run.

A patch release with one fix for replicated ranges (PR #1142). The archive
engine is unchanged. There is no config, format, schema, frame, default or
feature-level step, no marker, and no one-way change. The image's `latest` tag
moves to 0.12.8. From an earlier release, follow the steps below first: those
for v0.12.7 have one that a PostgreSQL ledger needs before the first start. The
Helm chart is 0.7.15: nothing in it changed but the versions.

1. **Upgrade the data nodes one at a time, in any order.** Start each again and
   let it catch up before you stop the next. On a `segment_format: v1` range (the
   default) that nobody writes to, stop each node in order (SIGTERM) and restart
   the one that leads last. Otherwise readers may wait at an older position until
   the node being restarted is back. A plain `helm upgrade` cannot follow that
   order: a StatefulSet replaces its pods by number, the highest first, whoever
   leads.
2. **Know what a wait looks like.** On a v1 range, after two leader changes in a
   row, a producer's resend of an old record can be refused, and consumers get
   everything up to the last known mark and wait there. Both are retryable.
   `vtop_broker_boundary_pending` is 1 while reads wait, the Grafana rule
   "Promotion boundary stuck" fires after two minutes, and the leader logs a WARN
   every two minutes that says what ends the wait.
   - One new record on the range always does. A topic with traffic needs nothing.
   - In a set of up to three replicas whose members have not changed since, the
     return of the node that led in between does too, if that node wrote nothing
     then.
   - An ordinary failover waits for nothing, unless the new leader's own epoch
     history does not name the writer of its last record. Then only a new record
     ends the wait.

   The steps are in
   [Promotion boundary stuck](https://github.com/allamiro/vtop-engine/blob/v0.12.8/observability/README.md#promotion-boundary-stuck).
3. **A Kafka producer with one request in flight**
   (`max.in.flight.requests.per.connection=1`) cannot send the new record that
   would end the wait. It repeats the refused one until its delivery timeout (2
   minutes by default in the Java client), and that send then fails with an
   unknown outcome. Any other producer's record on the range ends the wait. This
   is from reading, not from a run.
4. **A former leader can refuse to start in one more case**: its log is shorter
   than the mark it stored when it stopped in order. The directory has then lost
   committed records. The steps are in the
   [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures),
   "A data node refuses to start because records are missing".

**Known open in v0.12.8.**

- A replica's lost disk is covered only in part, as in v0.12.7, and the new fix
  does not cover a disk that was replaced or restored from an older copy. Read
  [A replica's disk was lost](lost-replica-disk.md).
- After the order of failures that this release fixes, a range can stay without a
  leader until the first leader returns. No record is lost by it.
- Do not put back an older copy of the metadata nodes' directories: it can lose
  acknowledged records, and there is no tested procedure for it.
- A crash in the middle of a segment roll can leave a data node that refuses
  to start, with "its tail was sealed without a successor", as in earlier
  releases. The
  [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
  has the steps. The fix (#1081) comes with v0.13.0.
- With a SQLite ledger, `vtopctl scrub`, `audit-coverage` and `audit verify`
  report PASSED and exit 0 when the ledger file is not there (a wrong path, or a
  volume that is not mounted): they create an empty ledger and find nothing in
  it. `prune-ledger` creates one too and exits 0. The metrics files of the scrub
  and the coverage audit report a success as well. Before a scheduled check,
  test that the ledger file exists. Then look at the number of ledger rows in
  the report (`sources.ledger_rows` in the scrub's JSON, `ledger_rows` in the
  coverage audit's): 0 means that nothing in the ledger was checked. Do not
  start an engine on such an empty ledger: it reads its file and spool sources
  again from the beginning. PostgreSQL ledgers are not affected. This comes from
  reading the code. Fixed in v0.12.9.

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.7 reads everything this release leaves behind. A range
that an earlier release leads is exposed to the loss again.

## Upgrading from v0.12.6 to v0.12.7

> **PostgreSQL ledger: run the query BEFORE the first start.** If the host's
> clock may ever have been set back while an engine of v0.7.0 to v0.12.6 used
> the ledger (an NTP step, a restored VM, a reset hardware clock), run the
> PostgreSQL query in
> [Troubleshooting](troubleshooting.md#the-hosts-clock-was-set-back) with the
> engine stopped, and stop any scheduled `vtopctl prune-ledger` until you have.
> v0.12.7 still skips lines at such a row, and a prune can delete the row that
> shows it. Do not wait for a message: a start warns only while the clock is
> still behind the ledger, not when it has caught up.

A patch release with two fixes for the archive engine (PRs #1128 and #1134).
There is no config, format, schema, default or feature-level step, no marker,
and no one-way change. The image's `latest` tag moves to 0.12.7. From an
earlier release, follow the steps below first. The Helm chart is 0.7.14:
nothing in it changed but the versions.

1. **Stop the engine.** If the clock may have been set back, do the next two
   steps before you start anything.
2. **Run the query for your ledger.** On PostgreSQL this is a required step. On
   SQLite v0.12.7 reads the ledger safely without it, but only the query shows
   what an earlier restart skipped. No output means that the ledger shows
   nothing; it cannot show a row that a prune has deleted. With 1,000,000 rows
   it took 31 s on PostgreSQL and 15 s on SQLite.
3. **Act on what it prints**, as the page says under *What to do*, before the
   first start: for each `skipped` line, and on PostgreSQL for each
   `next restart` line, copy the stretch of the file into a new file that the
   source's `paths` match. Use the page's commands: they copy nothing until the
   file has reached the end of the stretch, and they copy the last line whole.
   The upgrade does not archive those lines by itself. With
   `delete_after_commit` on, a start can delete the file that holds them. For
   Kafka the query names the partition and the offsets. No command archives them
   again, but a second engine with its own ledger and consumer group can, while
   the topic retains them; the page has the steps.
4. **Replace the binaries or the image and start.** On SQLite, one WARN for each
   source that an earlier release archived across a step
   (`the ledger holds two newest rows for ...`) is expected. It ends with the
   source's next batch.
5. **If the engine says that its clock is behind the ledger**, fix the time
   synchronisation. Archiving goes on, and restarts resume where they should
   from the rows v0.12.7 wrote. On PostgreSQL, if you have not run the query,
   stop the engine and run it now.
   Until the clock has passed the newest row, `created_at` in the ledger runs
   ahead of the clock.

**Known open in v0.12.7.**

- An acknowledged record of a replicated range can be lost after repeated leader
  changes, with no disk lost. Every release up to v0.12.7 that elects a range
  leader has it, and v0.12.8 fixes it. The conditions are in the
  [known limitations](../reference/limitations.md).
- A replica's lost disk is covered only in part, as in v0.12.6. Read
  [A replica's disk was lost](lost-replica-disk.md).
- Do not put back an older copy of the metadata nodes' directories: it can lose
  acknowledged records, and there is no tested procedure for it.
- A crash in the middle of a segment roll can leave a data node that refuses
  to start, with "its tail was sealed without a successor", as in earlier
  releases. The
  [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
  has the steps. The fix (#1081) comes with v0.13.0.

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.6 reads everything this release leaves behind. Do not go
back while the clock is behind the ledger (step 5): v0.12.6 stamps rows with the
clock alone, so every source is open to the fault again until the clock has
passed the newest row. After a clock that was years ahead, that is years.

## Upgrading from v0.12.5 to v0.12.6

A patch release with fixes for the archive engine (PRs #1046, #1116, #1121 and
#1126). Replace the binaries or the image. There is no config, format, default
or feature-level step, no marker, and no one-way change, and no order for the
upgrade. The image's `latest` tag moves to 0.12.6. From an earlier release,
follow the steps below first. The Helm chart is 0.7.13: nothing in it changed
but the versions.

1. **Files that an earlier release left unread are archived now.** Up to v0.12.5
   a pass kept every file open until it ended. With more files under a source
   than the process may have open, the rest failed with `Too many open files`,
   `process-once` still exited 0, and a later run could print `no records
   available` with files not archived. Run the engine once after the upgrade. If
   you drained a directory with an earlier release, compare its files with the
   ledger before you delete anything
   ([Cutover and sign-off](verified-migration.md#cutover-and-sign-off)). A limit
   on open files of about 300 is now enough, however many files there are.
2. **One `process-once` takes in the whole backlog and says what it could not
   archive.** Give a loop that waits for `no records available` a limit on the
   number of runs: the line is not printed while a file cannot be read or a
   failed range is gone from its source. New lines can follow the batches; with
   `--json` they go to stderr. The exit codes are the same.
3. **Files can wait longer for their turn.** v0.12.5 opened every file within
   seconds; now a file of a later pass is read minutes later in a large run. A
   file that was renamed by then to a name that no pattern matches is not
   archived, and a WARN names it (`changed before its turn to be read`). Let the
   patterns match the rotated names, and do not run a large `process-once` over
   files that are being rotated ([The archive path](../reference/archive-path.md)).
4. **A failed Kafka range that stays unfinished.** If `process-once` prints
   `range(s) that failed earlier were read again only in part` again and again,
   and the log has no WARN for the source, raise `batching.source_poll_wait_ms`.
   No part of the range is committed until it is whole.
5. **The time for a file.** About the same as v0.12.5. With 20,000 files of 4
   KiB on one machine, two runs each, `process-once` took 2.9 ms for each new
   file against 3.0 ms with v0.12.5, and 3.6 ms against 3.8 ms after a store
   outage. During an outage a run ends sooner: 1.5 ms against 2.6 ms for each
   file. With 100,000 files after an outage a single run each took 6.6 ms
   against 5.4 ms, but v0.12.5 read only 67,223 of the files there, so the two
   did not do the same work.

**Known open in v0.12.6.**

- An acknowledged record of a replicated range can be lost after repeated leader
  changes, with no disk lost, and the archive engine can skip lines after the
  host's clock is set back. v0.12.8 fixes the first and v0.12.7 the second; on
  PostgreSQL the second also needs a query before the first start of v0.12.7.
  The conditions are in the [known limitations](../reference/limitations.md).
- A replica's lost disk is covered only in part, as in v0.12.5. Read
  [A replica's disk was lost](lost-replica-disk.md).
- Do not put back an older copy of the metadata nodes' directories: it can lose
  acknowledged records, and there is no tested procedure for it.
- A crash in the middle of a segment roll can leave a data node that refuses
  to start, with "its tail was sealed without a successor", as in earlier
  releases. The
  [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
  has the steps. The fix (#1081) comes with v0.13.0.

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.5 reads everything this release leaves behind.

## Upgrading from v0.12.4 to v0.12.5

A patch release with one fix for the archive engine (PR #1107). Replace the
binaries or the image. There is no config, format, default or feature-level
step, no marker, and no one-way change, and no order for the upgrade: engines,
data nodes and metadata nodes can go in any order. The image's `latest` tag
moves to 0.12.5. From an earlier release, follow the steps below first. The
Helm chart is 0.7.12: nothing in it changed but the versions.

1. **The engine's retry back-off now grows while a store keeps failing.**
   v0.11.0 to v0.12.4 retried a failing store at about the idle interval
   (`batching.idle_poll_interval_ms`, 2 s by default) for as long as the outage
   lasted, because the cycle that only sent a failed batch again ended the
   count of failures in a row. It put more load on a store that was already
   failing and, for a fault that shows at verification, left an object in the
   store with no ledger row naming it for each attempt. No acknowledged data is
   involved. In the disaster-recovery drill, a 20 s verification fault at an
   idle interval of 300 ms (the drill's setting) cost 148 failed attempts and
   142 such objects before, and costs 14 and 12 now.
2. **After a long outage the next try can be up to 60 s away.** The wait is the
   idle interval, doubled for each failure in a row, up to a minute, less up to
   a quarter as jitter. A commit of any stream starts the count again. If you
   set the idle interval low to retry fast, it is now only the first wait after
   a failure. The wait holds up the whole loop: while another stream keeps
   failing, a stream with nothing to commit for several failing rounds can find
   its next records read up to a minute late. With the default settings that
   can happen for each batch such a quiet stream seals on age; the delay stays
   at about a minute and does not add up.
3. **Failed-batch counters rise more slowly during an outage.** A rule or a
   dashboard that counts failed batches per minute sees fewer. No alert rule
   changed.

**Known open in v0.12.5.**

- A replica's lost disk is covered only in part. An empty replica no longer
  helps elect a leader that lacks acknowledged records, since v0.12.3. One that
  holds some of its records again, such as a refilled or restored one, still
  counts with what it has, and every release up to and including v0.12.5 can
  lose acknowledged records then. Read
  [A replica's disk was lost](lost-replica-disk.md).
- A crash in the middle of a segment roll can leave a data node that refuses
  to start, with "its tail was sealed without a successor", as in earlier
  releases. The
  [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
  has the steps. The fix (#1081) comes with v0.13.0.

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.4 reads everything this release leaves behind.

## Upgrading from v0.12.3 to v0.12.4

A patch release with one fix for the cluster plane (#727, PR #1089). Replace
the binaries or the image, one node at a time. There is no config, format or
feature-level step, and no one-way change. The image's `latest` tag moves to
0.12.4. From an earlier release, follow the steps below first. The Helm chart
is 0.7.11: nothing in it changed but the versions.

1. **A full disk no longer stops a replica from taking producers until a
   restart.** The producer epoch journal is the file `epochs` in a data node's
   data directory. In v0.12.3 and every earlier release, one write to it that
   the disk refused switched it off until the node opened it again, and the
   replica refused every producer, known ones too. Now producers whose epoch
   the file holds go on. A new producer, or a new epoch of a known one, gets a
   retryable storage error until there is room, and is then taken with nothing
   to do. Free space and wait; do not restart the node for this. If a replica
   of v0.12.3 or older is in that state, upgrade it or restart it once there is
   room.
2. **The log is the only sign.** It says `producer epoch journal <path> could
   not be written`, again about every five minutes while producers ask, and
   `producer epoch journal <path> is written again` when it is over. No metric
   or alert is new. `VtopEpochHistoryWritePending` watches the fencing-epoch
   journal on the same disk, not this one.
3. **Each start writes that file once more, so leave room for a second copy.**
   Once per process start and range, a data node writes the whole file to
   `epochs.rewrite`, fsyncs it, renames it into place and fsyncs the directory.
   The file has 56 bytes for each producer and epoch it has admitted, and
   cannot grow past 64 MiB. At that size the write takes 0.1 to 0.6 s on a disk
   that writes 100 to 500 MB/s; that is calculated, not measured. If the disk
   refuses it, the node starts all the same, and new producers wait until there
   is room, as does the producer of the file's last entry. A role change does
   not repeat the write when the file is known to be whole.

**What does not repair itself.** As in v0.12.3: a replica whose epoch history
was marked broken stays refused until `vtopctl node repair`
([Epoch history after a failed write](../EPOCH_HISTORY_AFTER_A_FAILED_WRITE.md)),
and a v1 follower that already holds a stale producer's record stays behind
until it is rebuilt.

**Known open in v0.12.4.**

- A replica's lost disk is covered only in part. An empty replica no longer
  helps elect a leader that lacks acknowledged records, since v0.12.3. One that
  holds some of its records again, such as a refilled or restored one, still
  counts with what it has, and every release up to and including v0.12.4 can
  lose acknowledged records then. Read
  [A replica's disk was lost](lost-replica-disk.md).
- A crash in the middle of a segment roll can leave a data node that refuses
  to start, with "its tail was sealed without a successor", as in earlier
  releases. The
  [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
  has the steps. The fix (#1081) comes with v0.13.0.

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.3 reads everything this release leaves behind. An
`epochs.rewrite` left by a crash is harmless: no release reads it.

## Upgrading from v0.12.2 to v0.12.3

A patch release with five fixes and a set of alerts for the cluster plane
(#727). Replace the binaries or the image, one node at a time. There is no
config, format or feature-level step, and no one-way change. The image's
`latest` tag moves to 0.12.3. From an earlier release, follow the steps below
first. The Helm chart is 0.7.10: its templates and values are the same, and its
alert rules are new.

**Read first: a replica's lost disk is covered only in part.** v0.12.3 stops
one case: an empty replica no longer helps elect a leader that lacks
acknowledged records. A replica that holds some of its records again, such as
a refilled or restored one, still counts with what it has. Every release up to
and including v0.12.2 can lose acknowledged records when an empty replica is
counted, and every release up to and including v0.12.3 when a replica that
holds some of its records is. It was found by reading the code and by a test
over simulated disks, not in operation. Read
[A replica's disk was lost](lost-replica-disk.md).

1. **Run every metadata node under a supervisor that restarts it.** A metadata
   node now ends its process when its Raft core stops, a full disk above all,
   instead of staying up and answering every request with an error. Without a
   supervisor, the node stays down after a full disk until somebody starts it.
   The kubelet does it for the chart's pods. On plain hosts, use a systemd unit
   with `Restart=always` and `StartLimitIntervalSec=0`; an example is on the
   [cluster-plane page](../deploy/cluster-plane.md#run-every-node-under-a-supervisor).
   On a co-located node (`vtop-node node`), a full metadata volume therefore
   also stops the data replica, even when the replica's own volume has room. A
   range with a `lease` moves to another replica; one without is down until the
   node stays up. Free space first: a node that ends again for the same reason
   is the sign. Until the upgrade, a node of v0.12.2 or older with a full
   metadata disk stays up without working: stop it at once, and start it when
   there is room.
2. **A range can now wait without a leader where v0.12.2 elected one and could
   lose records.** After a lost disk, an empty replica no longer helps elect a
   leader once the range is known to have acknowledged records. The data node
   that is refused logs `refusing promotion: the range has acknowledged
   records, and the replicas in without_records hold none`, and while it
   waits, `the range has no leader and this replica is not campaigning for
   it`. `vtop_broker_promotion_refusals_total{reason="lineage_unproven"}`
   rises and `vtop_broker_campaign_withheld` is 1. Bring back a replica that
   holds records, the last leader if you can. Use `vtopctl node
   promote-unproven` only if none can return. It is lossless only if the
   replica you name was the last leader or the range was always this pair. Do
   not start a replica on a new, empty or restored disk to end the wait. The
   page above has the steps, what the rule costs and what it does not cover.
3. **Record the replica set of every range of two or four replicas** with
   `vtopctl meta set-replica-set`, and once the follower has caught up, restart
   the leader once so that the range has been led under the set. A recorded
   set that has been led since still elects a leader beside one empty replica.
   An unrecorded one waits. The rule applies on each data node as soon as that
   node is upgraded, and only when that node is the candidate: upgrade every
   data node. An election whose candidate runs v0.12.2 or older still counts
   an empty replica.
4. **When you grow a range from two replicas to three and no new leader
   appears, restart the old leader with the new set.** To replace a member
   that is down or lost its disk, remove it first and add the new one after
   that.
5. **Reload the alert rules** (`observability/prometheus/vtop-rules.yaml`, or
   the chart's `PrometheusRule` from chart 0.7.10). `VtopEpochHistoryWritePending`
   (page, 5 minutes), `VtopMetaRaftStopped` (page) and `VtopMetaVoterMissing`
   (page, 10 minutes) are new, and `VtopEpochHistoryBroken` now means only
   "needs a repair". Scrape all voters of a metadata group under one `job`, or
   `VtopMetaVoterMissing` reads wrong. On a node of v0.12.2 or older,
   `VtopMetaRaftStopped` fires until the node is stopped. Each alert has a
   [runbook](runbooks.md) section.
6. **A replica with a full disk now waits and rejoins by itself.** It takes no
   record, gives no vote and cannot lead until its journal write succeeds, and
   it retries by itself. Free space on its disk. Do not run `vtopctl node
   repair` on it for this. If two replicas of a range wait at once, the range
   has no leader until one has space. The new gauge is
   `vtop_broker_epoch_history_write_pending`. A replica that v0.12.2 or an
   earlier release marked broken stays refused and still needs `vtopctl node
   repair`.
7. **A v1 range may already hold a stale producer's record.** In v0.12.1 a
   leader rebuilt by `vtopctl node repair` had no record of producer epochs,
   so in a v1 range it could accept a record from a producer session that had
   already been replaced. If a quorum took that record, the range's log holds
   an older epoch after a newer one, and it stays that way. From v0.12.2, a
   follower that has to refill across that point refuses the record and stays
   behind. The log of the follower itself says nothing. From v0.12.3 the
   range's leader prints this, at most once every 10 seconds for each range
   and follower:

    ```text
    warning: replica <node id>: it refused an append of range <topic>/<range id>, so the write is not acknowledged there (producer <id> epoch <n> is fenced: ...) (#727)
    ```

    A leader of v0.12.2 prints only the line for a refused catch-up append,
    and not always. The sign that is always there is on the leader's metrics:
    `vtop_broker_follower_durable_offset` for that follower stands still while
    the range takes writes, and `vtop_broker_follower_lag_records` grows. It
    does not recover by itself. Stop that follower and rebuild it into a new,
    empty directory with `vtopctl node repair --seal-tail` from the range's
    leader; the repair copies the sealed segments as they are and does not
    repeat the check. Records in the log are not changed or lost by this. It
    was found by reading the code and has not been seen in operation. v2 ranges
    are not affected.
8. **Run `vtopctl node repair` only with the current epoch and the leader from
   metadata.** Right after a set change or an administrative grant, look the
   leader up again first: a leader that was just deposed can still serve a copy
   at its old epoch.
9. **`vtopctl node reconfigure-range`** no longer leaves `.vtop-repair-lock`
   in a directory without a range (#1093). A lock that an earlier release left
   is not removed. If it stops the first start of a data node, no repair was
   ever run on that directory, and the file is the only one in it, delete it.

**Alerts for a range that lost one replica (#1074).** Six alerts are new:
`VtopFollowerDisconnected` (ticket, 2 minutes), `VtopRangeShortOfReplicas`
(page, 10 minutes), `VtopRangeWithoutLeader` (page, 2 minutes),
`VtopFencingEpochChurn` (page), `VtopPromotionsRefused` (page, 10 minutes) and
`VtopMetaStateGrowing` (ticket, 2 hours). `VtopFollowerDisconnected` fires
during a planned restart that takes longer than 2 minutes, and
`VtopRangeShortOfReplicas` during a rolling restart that takes about 3 minutes
or more for each replica. Neither fires while a follower gains on the leader.
In a mixed-version cluster an older candidate exports no follower series, so
those two stay quiet for the ranges it leads until it is upgraded. The new
gauges are `vtop_meta_state_records` and `vtop_meta_snapshot_bytes`. No alert
has fired on a live cluster.

**What does not repair itself.** A replica whose epoch history was marked
broken stays refused until `vtopctl node repair`
([Epoch history after a failed write](../EPOCH_HISTORY_AFTER_A_FAILED_WRITE.md)).
A v1 follower that already holds a stale producer's record stays behind until
it is rebuilt.

**Known open in v0.12.3.**

- A replica's lost disk is covered only in part (see the first paragraph).
- A crash in the middle of a segment roll can leave a data node that refuses
  to start, with "its tail was sealed without a successor", as in earlier
  releases (#1081). The
  [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
  has the steps.

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. v0.12.2 reads everything this release leaves behind. A node
that goes back to v0.12.2 while its epoch journal owes a write finds what it
finds after a crash in the middle of that write.

## Upgrading from v0.12.1 to v0.12.2

A patch release with nine fixes for the cluster plane (#727). Replace the
binaries or the image, one node at a time. There is no config, format or
feature-level step, and no one-way change. The image's `latest` tag moves to
0.12.2. From an earlier release, follow the v0.12.1 steps below first. Each
rule here applies on a node as soon as that node is upgraded.

**Read first: a replica's lost disk is still not covered.** Every release up
to and including v0.12.2 can lose acknowledged records when a replica comes
back on a disk that was lost, replaced or restored from an older copy. It was
found by reading the code and by a test over simulated disks, not in
operation. The conditions, and the steps that avoid it, are in
[A replica's disk was lost](lost-replica-disk.md). v0.12.2 closes one way into
it, the first item below.

1. **A data node now refuses to start on a directory that lost its segment
   files.** That is a directory that still holds `epochs`, `committed-floor`
   or `fencing-epochs` but no segment file, or whose log ends below its
   `committed-floor`. It also refuses a directory that an unfinished
   `vtopctl node repair` began to fill and copied nothing into. Before, it
   opened an empty range and voted in elections, which could hide records that
   were acknowledged. The error names the directory and the file. After the
   upgrade, check that every data node starts. If one does not, rebuild that
   replica from the range's leader with `vtopctl node repair --seal-tail`, or
   run the same repair again if the error names an unfinished one. Do not
   delete segment files to make room on a full disk, and do not copy files in
   from another replica to get past the error.
2. **A replica that was refused now waits instead of taking a new epoch every
   few seconds.** A range that nobody can lead stays without a leader until
   something changes. The replica asks the others on every poll and leads as
   soon as their answers let it. With nothing new it takes the lease after 5
   minutes, then 10, 20 and 40, then once an hour. Watch
   `vtop_broker_campaign_withheld` (new, 1 while it waits) and
   `vtop_broker_promotion_refusals_total`. To end the wait, bring back a
   replica that holds the records. Use `vtopctl node promote-unproven` only
   if none can return.
3. **PostgreSQL: a `hostaddr` or `PGHOSTADDR` that points off the machine is
   a remote connection**, even beside a `localhost` URL. The engine and
   `vtopctl` now refuse it without `sslmode=verify-full`. Check the
   connection strings and the environment before you restart them.
4. **A data node restarts after a first segment that was never finished.** It
   finishes the creation and prints a `first_segment_unfinished` line. Before,
   it stayed down.
5. **A range's disk use is bounded in a v2 range.** A producer keeps its
   newest 65,536 records across its epochs. Sidecars written by an earlier
   release are not rewritten; they go when their segment does. This does not
   bound v1 ranges (the default) or the number of distinct producers, which
   includes every restart of an idempotent Kafka client.
6. **`vtopctl node repair`** is audited as `success` when the copy is finished
   but ends a few records behind the leader. Exit codes are the same. Without
   `--seal-tail` it now warns that the copy can end before records the replica
   acknowledged.
7. **A v1 range may already hold a stale producer's record.** In v0.12.1 a
   leader rebuilt by `vtopctl node repair` had no record of producer epochs,
   so in a v1 range it could accept a record from a producer session that had
   already been replaced. If a quorum took that record, the range's log holds
   an older epoch after a newer one, and it stays that way. From v0.12.2, a
   follower that has to refill across that point refuses the record and stays
   behind. The log of the follower itself says nothing. The range's leader
   prints this, at most once every 10 seconds:

    ```text
    warning: replica <node id> at <address>: it refused a catch-up append from this leader's log (Fenced: producer <id> epoch <n> is fenced: this replica's log already holds records of its epoch <m>, so the leader took a stale session's record); the session is retried (#881)
    ```

    The line can be missing while the leader still has the record in its
    memory buffer. The sign that is always there is on the leader's metrics:
    `vtop_broker_follower_durable_offset` for that follower stands still while
    the range takes writes, and `vtop_broker_follower_lag_records` grows. It
    does not recover by itself. Stop that follower and rebuild it into a new,
    empty directory with `vtopctl node repair --seal-tail` from the range's
    leader; the repair copies the sealed segments as they are and does not
    repeat the check. Records in the log are not changed or lost by this. It
    was found by reading the code and has not been seen in operation. v2
    ranges are not affected.

**What does not repair itself.** A replica already marked broken (its epoch
history was marked by a failed write) still needs `vtopctl node repair`
([Epoch history after a failed write](../EPOCH_HISTORY_AFTER_A_FAILED_WRITE.md)).
A v1 follower that already holds a stale producer's record stays behind until
it is rebuilt.

**Known open in v0.12.2.** The fix for each is planned for the next patch
releases.

- An empty replica can still help elect a leader that lacks acknowledged
  records (#1091). Keep a replica on a new or empty disk stopped, and follow
  [A replica's disk was lost](lost-replica-disk.md).
- A full disk on a data node can leave a replica marked broken until
  `vtopctl node repair` (#1080).
- A metadata node with a full disk stays up without working (#1083). Stop it
  at once, and start it when there is room.
- A refused `vtopctl node reconfigure-range` on a directory without a range
  leaves `.vtop-repair-lock` there (#1093), and the data node then refuses
  the first start, with advice about a repair that never ran. If no repair was
  ever run on that directory, delete the file.
- A crash in the middle of a segment roll can leave a data node that refuses
  to start, with "its tail was sealed without a successor", as in earlier
  releases (#1081). The
  [operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
  has the steps.

**Downgrade.** Only what the
[compatibility matrix](../reference/compatibility.md#downgrade) records for the
previous release. One case is known: v0.12.2 writes sidecars that can remember
less than v0.12.1 expects. v0.12.1 reads them, which was checked in the code
and not with a released binary, with one exception. If a node crashes in the
middle of a segment roll and is started next with v0.12.1, v0.12.1 may refuse
the range. v0.12.2 repairs this when the new segment was already created. If
v0.12.2 refuses too, with "its tail was sealed without a successor", follow that
entry in the
[operator runbook](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures).

## Upgrading from v0.12.0 to v0.12.1

A patch release with one fix for the data node (#727). Replace the
binaries or the image; there is no config, format or feature-level step, and
no one-way change. The image's `latest` tag moves to 0.12.1. From an earlier
release, follow the v0.12.0 steps below first.

- **A data node now restarts after a crash or a full disk cut its producer
  epoch journal short.** v0.12.0 and earlier refused to start ("producer
  epoch journal is corrupt: journal has a torn epoch entry") and stayed down
  until the file was repaired by hand. The partial last entry is now cut off
  at startup with a WARN naming the file and the bytes removed. The entry was
  never acknowledged, so nothing a client was told is lost. Real damage (a
  checksum mismatch in a whole entry, a wrong magic or version, an epoch that
  does not advance, a journal over its size cap) is still refused and the
  file left as found.
- **Not changed:** a follower whose epoch history was marked broken by a
  failed write (for example a full disk) still needs `vtopctl node repair`
  before it counts toward a promotion
  ([Epoch history after a failed write](../EPOCH_HISTORY_AFTER_A_FAILED_WRITE.md)).

## Upgrading from v0.12.0-rc.4 to v0.12.0

The final release of v0.12.0, built from the same engine code as
v0.12.0-rc.4: only version strings and documentation changed. Replace the
binaries or the image; there is no config, format or feature-level step.
The image's `latest` tag moves to 0.12.0. Coming from v0.11.2 or an earlier
release candidate, follow the v0.12.0-rc.4 steps below first (and the
earlier steps before them).

## Upgrading from v0.12.0-rc.3 to v0.12.0-rc.4

A release candidate, published as a pre-release: the image's `latest` tag
stays on v0.11.2, so pull `0.12.0-rc.4` by name. Coming from an earlier
release, follow the v0.12.0-rc.3 steps below first (and the earlier steps
before them).

1. **Check every data node's `group_commit:` section first.** Group commit is
   on by default for the data node from this release (#752).
   - A **follower** config with a `group_commit:` section that does not say
     `enabled: false` (an empty `group_commit: {}`, or tuning keys alone)
     stops the node at startup: a follower refuses group commit, and a
     section that leaves `enabled` out now asks for it. Set `enabled: false`
     in it or remove it. A follower config without the section is unaffected.
   - A **leader, candidate or standalone** config without the section, or
     with one that does not set `enabled`, runs group commit after the
     upgrade. To keep one fsync and one replication round per request, set
     `group_commit: { enabled: false }`.
   - The Helm chart writes no `group_commit:` section and has no value for
     one, so its data pods run with group commit on after the upgrade.
2. **Replace the binaries or the image** of every engine, metadata voter and
   data node, in any order. No config key, feature level, schema marker or
   frame changes, nothing is one-way (`enabled: false` turns group commit off
   again), and the Helm chart (0.7.6) changes only its `appVersion`.

What behaves differently:

- **Concurrent produce requests on a data node's range share one fsync and
  one replication round.** Each is still acknowledged only after its group's
  fsync and a quorum covering its offsets, and a lone request waits for
  nothing (`max_delay_ms` 0). A node with it on logs `group commit on for
  range ...` at INFO at startup, exports `vtop_broker_group_commit_enabled` 1
  and the `vtop_broker_group_commit_*` series, and answers a produce request
  `Overloaded` (retryable, nothing appended) when 256 are already queued for a
  group. Dashboards and alerts on those series start to see data.

The notes are in
[v0.12.0-rc.4](../ROADMAP.md#v0120-rc4--group-commit-on-by-default-for-the-data-node).

## Upgrading from v0.12.0-rc.2 to v0.12.0-rc.3

A release candidate, published as a pre-release: the image's `latest` tag
stays on v0.11.2, so pull `0.12.0-rc.3` by name. Coming from an earlier
release, follow the v0.12.0-rc.2 steps below first (and the v0.12.0-rc.1
steps before them from v0.11.2).

1. **Move a PostgreSQL 14 ledger to PostgreSQL 15 or later first.**
   PostgreSQL 14 is no longer supported (#1009): no CI leg runs it, and the
   engine does not refuse a PostgreSQL 14 server, so nothing stops you; it is
   untested there. Use PostgreSQL's own procedure (`pg_upgrade`, or a dump
   restored into the new major), which VTOP's matrix does not cover. A
   SQLite ledger is not affected. See
   [Supported PostgreSQL versions](../POSTGRES_DEPLOYMENT.md#supported-postgresql-versions).
2. **Replace the binaries or the image** of every engine, metadata voter and
   data node, in any order. No config key, feature level, schema marker,
   default or frame changes, nothing is one-way, and the Helm chart (0.7.5)
   changes only its `appVersion`.

What behaves differently:

- **A Kafka source reads again as soon as a broker outage ends.** During an
  outage that has not ended, a read pass now waits out its poll window while
  it drains the transport errors librdkafka queued, instead of failing on the
  first. It still fails, and the read-error metric and the `adapter read pass
  failed` warning still fire once per pass; when the pass ended on a
  transport error, the error says how many transport error events it
  drained. Offsets are still committed only after verification.
- **A rotated file found under two or more new names is read from byte 0
  under each.** An earlier build could resume one of them at a committed
  row's end. Expect duplicate objects for such a file, never a gap (#1030).
- **`vtopctl meta audit-tail` stopped at its page limit** writes nothing;
  retry with the `--after-index` its error gives, which is now where the read
  started (#1030).
- **The local directory upload backend is labelled `preview`.** Nothing it
  does changes.

The notes are in
[v0.12.0-rc.3](../ROADMAP.md#v0120-rc3--a-kafka-source-that-reads-again-as-soon-as-a-broker-outage-ends-and-soaks-that-run-the-published-release).

## Upgrading from v0.12.0-rc.1 to v0.12.0-rc.2

A release candidate, published as a pre-release: the image's `latest` tag
stays on v0.11.2, so pull `0.12.0-rc.2` by name. Coming from v0.11.2, follow
the v0.12.0-rc.1 steps below first. Replace the binaries or the image of every
engine, metadata voter and data node, and the `vtopctl` operators run against
the cluster (the new commands below are in it), in any order. No config key,
feature level, schema marker or default changes, nothing is one-way, and the
Helm chart (0.7.4) changes only its `appVersion`.

- **The licence changes.** This release is AGPL-3.0-only; v0.12.0-rc.1 and
  earlier stay MIT. Running it needs nothing. Distributing it, or offering a
  modified version to users over a network, means offering the corresponding
  source under the AGPL, or a commercial license instead.
- **`vtopctl meta audit-tail` and request ids on membership commands need
  upgraded metadata voters.** When a voter on v0.12.0-rc.1 or earlier refuses
  `meta audit-tail`, the command asks every other member, so a mixed tier can
  still serve it through an upgraded one. It reads nothing and says the tier
  predates it only when every member refuses it; when a member cannot be
  asked, it says the tier's age is not known. The tail is empty on a cluster
  below feature level 9 (from v0.11.0), and the command names the
  `enable-features` step. `meta init`, `add-learner` and `change-membership`
  against an older voter fall back to the older request and say the client's
  and the endpoint's audit records cannot be joined by request id. The change
  itself is made either way.
- **`vtopctl audit list --actor`** also matches applied records whose
  `requested_by` names that actor, so it can return more records.

The notes are in
[v0.12.0-rc.2](../ROADMAP.md#v0120-rc2--a-licence-change-the-core-is-agpl-30-only-from-this-release-and-the-clusters-audit-tail-can-be-read-back).

## Upgrading from v0.11.2 to v0.12.0-rc.1

A release candidate, published as a pre-release: the image's `latest` tag
stays on v0.11.2, so pull `0.12.0-rc.1` by name. Replace the binaries or the
image of every engine, metadata voter and data node, in any order. No feature
level, schema marker or wire frame changes, and there is no feature level to
raise. The Helm chart (0.7.3) changes only its `appVersion`.

- **Manifest `0.4` is the default writer.** If any engine, `vtopctl scrub`,
  auditor or other reader of the archive is on v0.7.0 or earlier, set
  `manifest.write_version: "0.3"` in every engine's config before upgrading
  it. The key only stops new `0.4` manifests: `0.4` manifests already in the
  archive from an earlier opt-in stay unreadable to those readers, so upgrade
  them to v0.8.0 or later, then remove the key. `"0.3"` cannot be combined with a
  `manifest.mac` keyring, which config load refuses: keep
  `manifest_mac_key_env`, or no MAC, until then. Otherwise nothing is needed:
  every release from v0.8.0 reads `0.4`, and going back to `"0.3"` is a
  config change, not a one-way step.
- **TLS on the cluster planes offers X25519MLKEM768 first.** v0.11.2 peers
  still connect with X25519; nothing to configure.
- **`config_version` and `vtopctl validate --strict` are new.** Run
  `vtopctl validate --strict` to find keys your config sets that loading
  ignores.
- **A new SQLite ledger gives its space back after a prune.** An existing
  ledger keeps its mode; the one-off conversion is in
  [Backup and recovery](backup-and-recovery.md#the-files-size-after-a-prune).

The notes are in
[v0.12.0-rc.1](../ROADMAP.md#v0120-rc1--manifest-04-by-default-a-post-quantum-key-exchange-on-the-cluster-planes-and-rotated-files-that-are-not-archived-twice).

## Upgrading from v0.11.1 to v0.11.2

A patch release: replace the binaries, in any order. No config key, schema
marker, feature level or default changes, and the Helm chart (0.7.2) changes
only its `appVersion`. Before upgrading, check that no lease agent is
configured with a lease above 120 s (it now refuses to start) and that, on a
TLS replica plane, every node replicating to a candidate is in that
candidate's `peers` list (other writers are now refused). The notes are in
[v0.11.2](../ROADMAP.md#v0112--a-replay-reuses-a-verified-object-and-hardening).

## Upgrading from v0.11.0 to v0.11.1

A patch release: replace the binaries, in any order. Nothing to configure, no
schema marker, feature level or default changes, and the Helm chart (0.7.1)
changes only its `appVersion`. It writes uncompressed objects in 1 MiB writes
instead of 8 KiB, which brings back the CPU per byte that v0.11.0 lost with
`compression: none` and several windows in flight. The notes are in
[v0.11.1](../ROADMAP.md#v0111--an-uncompressed-object-is-written-in-1-mib-writes).

## Upgrading from v0.10.4 to v0.11.0

v0.11.0 keeps sealed batches in flight across the archive engine's cycles,
turns the Helm chart's admin authorization on by default, refuses a node TLS
private key other users can read, caps the connections each cluster listener
holds, wires group commit into the data node (off by default), and adds
metadata feature level 9. The full notes are in
[v0.11.0](../ROADMAP.md#v0110--batches-in-flight-across-cycles-a-cluster-plane-that-is-secure-by-default-and-group-commit-wired-into-the-data-node)
in the roadmap.

1. **Helm: name your operators first.** `meta.adminAuthorization.enabled` now
   defaults to `true`, and a render with no
   `meta.adminAuthorization.operatorCommonNames` stops with a message naming
   the three ways out; nothing is changed in the cluster. Find the Common Name
   of each certificate your `vtopctl` uses against the admin plane
   (`openssl x509 -noout -subject -in operator.pem`) and set
   `--set 'meta.adminAuthorization.operatorCommonNames={vtop-admin}'`. A lab
   can set `enabled: false`; a plaintext admin plane needs that opt-out.
2. **Make every `vtop-node` TLS private key owner-only** (`chmod 0400`, or a
   `0700` directory the node's user owns) before its node restarts onto this
   release. A node refuses a key other users can read, with no override
   ([Secrets](secrets.md#upgrading-to-the-release-with-this-check)).
3. **Before restarting a data node, check `vtop_broker_epoch_history_broken`.**
   A replica that broke under v0.10.4 has no mark on disk, so a restart forgets
   its break; repair it with `vtopctl node repair` instead of restarting it.
4. **Replace the binaries or the image** on every archive engine, metadata
   voter and data node, in any order. Below feature level 9 no wire frame,
   schema marker or on-disk format differs from v0.10.4's.
5. **Then raise the feature level to 9**, only if you want a cluster command's
   actor in the replicated log and a data node's lease release to be immediate
   under the admin policy: `vtopctl meta node-versions --level 9`, then
   `vtopctl meta enable-features --level 9`. The raise is permanent, and a
   v0.10.4 voter (which supports up to level 8) cannot read what level 9
   writes. Below level 9 a data node's release is refused by the policy and
   the lease lapses on its deadline (15 s by default), so a planned handover
   waits that long.
6. **Then use the new settings**, once every engine and node runs this
   release: the Kafka source's `ssl_certificate_location`, `ssl_key_location`
   and `ssl_key_password_env` (an older engine ignores them and connects without
   a client certificate), and the node keys `group_commit:`,
   `max_peer_connections`, `max_admin_connections`, `max_replica_connections`
   and `kafka.brokers` (an older node refuses to start with any of them).

- **Archive engine.** It reads while batches upload, so it can hold up to
  `batching.max_concurrent_batches` times `batching.max_bytes` of sealed
  batches, and uses more CPU for the same work in less time.
  `vtop_sealed_batches_in_flight` is new. On a long link to the object store
  set `net.ipv4.tcp_slow_start_after_idle=0` on the engine's host
  ([A long link to the object store](../deploy/single-node.md#a-long-link-to-the-object-store)).
- **`vtopctl tier copy` under `upload.object_lock`** now writes the copy under
  the lock and checks its retention; before, it refused the config. A
  `compliance` copy cannot be removed by anyone before its date.
- **Reports and images.** Every `vtopctl --json` report that is an object gains
  `"report_version": 1`. The container image's `vtopctl` opens a PostgreSQL
  state store; the release archives do not.
- **Connection caps.** The metadata peer, metadata admin and replica listeners
  hold at most 256, 1024 and 256 connections and close one over the cap at
  accept; `vtop_listener_connections_refused_total{plane,reason}` counts them.
- Downgrade is not supported, except for what the
  [compatibility matrix](../reference/compatibility.md#downgrade) records. A
  metadata directory raised to level 9 cannot be opened by v0.10.4.
- **Helm chart 0.7.0** (`appVersion` 0.11.0). A values-contract change: see
  step 1.

## Upgrading from v0.10.3 to v0.10.4

v0.10.4 fixes a lost range in the archive engine that v0.7.0 through v0.10.3
carry, pauses writes to a bucket whose versioning is suspended under a running
engine, and fixes four cluster-plane faults: a full disk during a segment
roll, a follower a new leader could not catch up, a candidate that kept
winning the lease without a quorum, and a broken epoch history nobody was
told about. The full notes are in
[v0.10.4](../ROADMAP.md#v0104--two-failed-windows-of-one-source-no-longer-lose-the-lower-one-and-a-bucket-that-stops-versioning-pauses-writes)
in the roadmap.

- **Nothing to do for the lost-range fix (#891).** In v0.7.0 through
  v0.10.3, when two or more windows of one file, spool file or Kafka
  partition failed in the same cycle, the source rewound to the highest
  failed start and the lower range was never archived. To check a ledger
  those releases wrote, run `vtopctl audit-coverage` (with `--check-storage`
  to also probe the objects) and look for a unit with an unarchived range
  below a later commit. A range the bug lost still has its FAILED or SUPERSEDED row (or a prune digest of one), so it is reported as a failed hole and the command fails, for Kafka partitions as for files; a Kafka gap that no failed row explains is reported without failing, so read the report as well as the exit status. See
  [Scrub and coverage audit](scrub-and-audit.md#coverage-audit).
- **With `upload.require_object_versioning` set, a bucket whose versioning
  is suspended is no longer written to until it is re-enabled (#883).** The
  engine logs the ERROR `bucket_versioning_paused`, sets
  `vtop_bucket_versioning_paused`, and replays the batches once versioning
  is Enabled. Load the new alert rules so `VtopBucketVersioningPaused` pages.
- **New metrics and alerts.** `vtop_bucket_versioning_paused`,
  `vtop_bucket_versioning_paused_batches_total`,
  `vtop_broker_follower_below_catch_up_horizon` and
  `vtop_broker_epoch_history_broken` are new. The Prometheus rules gain
  `VtopBucketVersioningPaused`, `VtopStateStoreWritesSlow` and
  `VtopEpochHistoryBroken`; the Grafana alerts gain "Follower below the
  catch-up horizon". Reload `observability/prometheus/vtop-rules.yaml`, or
  upgrade the chart if it renders the PrometheusRule.
- **Otherwise a drop-in replacement.** Replace the binaries in any order;
  v0.10.3 and v0.10.4 engines, voters and data nodes can run side by side.
  No config key or default, schema marker, wire format or cluster feature
  level changes, and no one-way step is added.
- **Helm chart 0.6.3** (`appVersion` 0.10.4). No template or values change;
  the chart's copy of the alert rules gains the three alerts above.
- Downgrade is not supported.

## Upgrading from v0.10.2 to v0.10.3

v0.10.3 fixes where a Kafka partition resumes, makes the `localfs` backend
fsync before a write is reported done, unsticks a source under a long
directory, binds a native client certificate to the principal it acts as,
and adds encryption at rest through S3 server-side encryption. The full notes are in
[v0.10.3](../ROADMAP.md#v0103--a-kafka-resume-that-survives-a-recreated-topic-durable-local-writes-and-client-certificates-bound-to-their-principal)
in the roadmap.

- **Reissue native client certificates whose CN is not the node's
  `principal_id`, before upgrading a data node.** A v0.10.3 data node admits
  a native TLS session only when the client certificate's Common Name is its
  `principal_id` (#854). Compare each client's
  `openssl x509 -noout -subject -in <cert>` with the node's `principal_id` and
  reissue the ones that differ with `CN=<principal_id>`. A v0.10.2 node does
  not read the CN, so reissue first, then upgrade. A refused client gets
  `Unauthorized`, and the node writes a `native.session` audit record naming
  the CN it saw. A plaintext native plane is unaffected.
- **On PostgreSQL, run v0.10.3's `vtopctl migrate` before its engines
  start.** It adds two partial indexes on the Kafka rows of `batches` that
  pruning uses; the schema marker stays 3. `CREATE INDEX` blocks writes to
  `batches` while it builds, so on a large ledger run it in a quiet window.
  Until it runs, pruning is correct and slower. SQLite creates the indexes on
  connect.
- **Kafka sources need nothing.** New ledger rows record the topic's id
  (`topic_id`) and a partition resumes from the highest committed end of the
  topic's current id; rows written before the upgrade keep the old rule until
  rows with the id exist (#855). An older engine ignores the field.
- **Sources under long paths.** A name over 200 bytes is now shortened, so a
  replay of a range archived under a name of 201 to about 241 bytes writes a
  new object instead of reusing the old one: a duplicate, never a loss (#851).
- **`localfs` writes are slower**, by an fsync of the file and its
  directories (#827).
- **Upgrade every engine before setting `upload.server_side_encryption`
  (#856).** A v0.10.2 engine ignores the key without a word and writes
  objects unencrypted, so keep a bucket default encryption as the floor.
  Objects written before the mode was set stay as they were, and `vtopctl
  scrub` reports each as a mismatch. With `sse-kms` the identity needs
  `kms:GenerateDataKey` and `kms:Decrypt`.
- **Otherwise a drop-in replacement.** Replace the binaries in any order;
  v0.10.2 and v0.10.3 engines, voters and data nodes can run side by side,
  apart from the native client certificates above. No schema marker, wire
  format or cluster feature level changes, and no one-way step is added. The
  one new key is `upload.server_side_encryption`.
- **Helm chart 0.6.2** (`appVersion` 0.10.3). No template or values change.
- Downgrade is not supported.

## Upgrading from v0.10.1 to v0.10.2

v0.10.2 fixes the size of the batches `vtopctl run` seals, recovers a replay
over an Object Lock that ended, and refuses key, ledger and audit files that
other local users can reach. The full notes are in
[v0.10.2](../ROADMAP.md#v0102--batches-stay-within-max_bytes-and-a-linux-archive-for-every-linux)
in the roadmap.

- **Run `vtopctl validate` with the v0.10.2 binary first.** The engine now
  refuses to start when a manifest key file, the state-store secret file, the
  SQLite ledger (or its `-wal` and `-shm`) or the `VTOP_AUDIT_LOG` file can be
  reached by other local users (#775). A ledger written 0644 by an earlier
  release is refused unless its directory is owned by the engine's user and
  closed (0700); a group- or world-writable file is always refused. `validate`
  lists every refused file and changes nothing. Fix them with `chmod`, or
  accept readable files with `security.allow_loose_secret_permissions: true`,
  which is announced and audited. See
  [Secret files and their permissions](secrets.md).
- **Otherwise a drop-in replacement.** Replace the binaries in any order;
  v0.10.1 and v0.10.2 engines, voters and data nodes can run side by side. No
  schema, on-disk or wire format, or cluster feature level changes, and no
  one-way step is added. A raise of the feature level to 8 or above now asks
  every metadata member first, so a cluster still at level 7 needs every voter
  on v0.10.2 before that raise.
- **Batches are smaller in `run`.** They now hold at most `batching.max_bytes`,
  where they held about twice that, so expect more objects for the same bytes.
- **The Linux archives** run on glibc 2.17 or later; the new `-linux-musl`
  archives run on any Linux. See [binaries](../install/binaries.md).
- **Helm chart 0.6.1** (`appVersion` 0.10.2). No template or values key
  changes; the shipped alert rules gain `VtopObjectLockFallback`.
- Downgrade is not supported.

## Upgrading from v0.10.0 to v0.10.1

v0.10.1 fixes the Linux archives: v0.10.0's did not start on a host with a
glibc older than 2.39, such as Debian 12, Ubuntu 22.04 or RHEL 8 and 9
(#808). The full notes are in
[v0.10.1](../ROADMAP.md#v0101--the-linux-archives-run-on-glibc-228) in the
roadmap.

- **A drop-in replacement.** Replace the binaries in any order; v0.10.0 and
  v0.10.1 engines, voters and data nodes can run side by side. No schema,
  on-disk or wire format, `config.yaml` key or cluster feature level changes.
- **The Linux archives need glibc 2.28 or later**: Debian 10, Ubuntu 20.04,
  and RHEL, AlmaLinux and Rocky Linux 8 and later. musl distributions such as
  Alpine are not supported; use the container image.
- **Helm chart 0.6.0** (`appVersion` 0.10.1). The new
  `metrics.prometheusRule` values are optional and off by default, and an
  existing values file renders as before. Turning `enabled` on needs the
  Prometheus Operator CRDs; without them, load
  `observability/prometheus/vtop-rules.yaml` with `rule_files`.

## Upgrading from v0.9.0 to v0.10.0

The full notes, including what an older engine does with each new key, are in
[v0.10.0](../ROADMAP.md#v0100--an-archive-that-can-be-audited-receipts-object-lock-key-rotation-an-audit-trail-and-replays-that-land-on-the-object-already-archived)
in the roadmap. The steps that need an operator, in order:

1. **PostgreSQL: run `vtopctl migrate` from v0.10.0, with the migration
   identity, before starting v0.10.0 engines.** It adds the nullable
   `sealed_at` column and the append-only `audit_events` table, and v0.10.0
   engines refuse a schema without them. Grant the runtime and maintenance
   roles `SELECT, INSERT` on `audit_events` and `USAGE` on
   `audit_events_seq_seq` ([PostgreSQL deployment](../POSTGRES_DEPLOYMENT.md)).
   The schema marker stays 3, so v0.9.0 engines keep running on the migrated
   schema. SQLite adds both on open.
2. **Upgrade every engine, metadata voter and data node.** On Kubernetes,
   install chart `0.5.3` from the v0.10.0 checkout (`appVersion` `0.10.0`).
3. **Raise the cluster feature level to 8 only if you want
   `vtopctl node promote-unproven`**: `vtopctl meta node-versions --level 8`,
   then `vtopctl meta enable-features --level 8`. The raise is permanent.
4. **Then turn on the new settings**, once every engine, `vtopctl` and
   auditor that reads the archive runs v0.10.0. Older engines silently ignore
   them, and two are not harmless in a mixed fleet: under `manifest.mac` an
   older engine keeps signing with its one key and cannot verify manifests
   signed with a new one, and under `upload.object_lock` it writes unlocked
   objects. `manifest.write_version: "0.4"` writes manifests that readers
   before v0.8.0 report as tampered.

Check before upgrading: `vtopctl prune-ledger`, `replay` and `migrate` now
fail when their audit record cannot be written, and need the manifest MAC key
in their environment when one is configured; `upload.require_object_versioning`
against a store without versioning refuses to start; and a delete under
`delete_without_open_check` with no lease is counted `deleted_unchecked`, not
`deleted`.

## Upgrading from v0.8.0 to v0.9.0

v0.9.0 is a bug-fix release. The full notes are in
[v0.9.0](../ROADMAP.md#v090--bug-fixes-deletes-that-wait-for-proof-kafka-partitions-that-are-never-left-unread-portable-builds)
in the roadmap; the steps that need an operator are:

- **PostgreSQL: run `vtopctl migrate` before starting v0.9.0 engines.** It
  adds the nullable `verification_class` column, and the schema marker stays
  3, so v0.8.0 engines keep working against the migrated database. Restart
  any v0.8.0 engine that was running during the migration: until its
  connections are replaced, its whole-row reads fail. SQLite migrates on
  connect.
- **`delete_after_commit` keeps files it cannot prove are closed**: on
  macOS, NFS or FUSE, another user's file, and in any container without
  `CAP_LEASE`. Watch disk use and `vtop_file_delete_decisions_total{outcome}`.
- **Kerberos (SASL GSSAPI) for the Kafka source is no longer in the default
  build.** If you use `sasl_mechanism: GSSAPI`, build with
  `--features kafka-gssapi`.
- **New key older engines silently ignore:**
  `sources.file.delete_without_open_check`. Upgrade every engine before
  relying on the new delete rules.

On Kubernetes, install chart `0.5.2` from the v0.9.0 checkout (its
`appVersion`, and so its default image tag, is `0.9.0`).

## Upgrading from v0.7.0 to v0.8.0

### 1. Upgrade every node first

Replace the binaries or image on every archive engine, every metadata voter
and every data node before you raise the feature level or set any of the new
keys below.

On Kubernetes, install chart `0.5.1` from the v0.8.0 checkout (its
`appVersion`, and so its default image tag, is `0.8.0`) with `helm upgrade`,
or set `image.tag: "0.8.0"`.

### 2. Then raise the cluster feature level

Cluster plane only. v0.7.0 supports feature levels up to 5 and v0.8.0 up to 7.
Raising is permanent: there is no lowering. v0.11.0 and later refuse to open,
or to install a snapshot or apply a raise from, a metadata directory recorded
at a level above the one they support. The message names both levels and says
to run a newer binary; the directory is left as it was. Releases before
v0.11.0 do not have this check: v0.8.0 and v0.9.0, for example, open a level-8
directory and report level 3 or 8 depending on where the raise sits, so keep
every voter on a release that supports the level before you raise it.

```bash
# What every registered node reports it runs.
vtopctl meta node-versions --config admin.yaml

# Raise once every metadata voter runs v0.8.0.
vtopctl meta enable-features --level 7 --config admin.yaml
```

Level 7 lets data nodes report their release to metadata. From then on, a
raise above 7 (in a later release) is refused while any counted node has not
reported that level, and the refusal names each one. `node-versions --level N`
answers whether level `N` could be raised now, and exits non-zero if not.

From level 8 the metadata voters are checked too (#706): the leader asks every
voter and learner what it runs before it proposes the raise, and refuses,
proposing nothing, unless each answers that it supports the level. A voter
still on v0.9.0 or older cannot answer, so the refusal names it ("closed
without answering"); upgrade it and raise again. The leader must run this
release for the check to happen: raise once `vtopctl meta status` shows an
upgraded node leads.

### 3. Then use the new settings

Engines older than v0.8.0 silently ignore these keys, so set them only once
every engine runs v0.8.0:

| Key | What it does |
|---|---|
| `upload.request_min_bytes_per_second` | A request body's deadline grows with its size. |
| `upload.max_egress_bytes_per_second` | An operator ceiling on upload bandwidth. |
| A stream's `checksum` block | Per-stream checksum algorithm. Keep the global `checksum.algorithm` strong during the rollout. |

### One-way changes

After these, a v0.7.0 binary can no longer use the data:

- Once the engine writes a `SUPERSEDED` row, the state store carries schema
  marker 3 and v0.7.0 refuses it.
- An older binary refuses to start while a kept dispute is pending.
- Fencing journal and sidecar rewrites stage through `<file>.rewrite` and a
  rename.

### Manifests

v0.8.0 still writes manifest version `0.3`. Its readers check the version
first, read `0.1` to `0.4`, and report a newer manifest as newer rather than
as tampered: recovery leaves such a batch VERIFIED and pending, and
`vtopctl scrub` reports `unsupported_version`. Readers before v0.8.0 cannot
read `0.4`, so upgrade every engine and auditor before a later release turns
`0.4` on. The details are under
[v0.10.0 in detail](../ROADMAP.md#v0100-in-detail) in the roadmap.

Verification receipts (`manifest.verification_receipts`, from v0.10.0)
need no reader upgrade: a reader that does not know them never fetches them. Older engines ignore the key and write
none, so turn on `vtopctl scrub --require-receipts` only once every engine
writes them; see [Verification receipts](verification-receipts.md).

## Secret-file permissions (v0.10.2, #733)

Engines of v0.10.2 and later refuse to start when a manifest key file, the
`engine.state_store` secret file, the SQLite ledger (or its `-wal` or `-shm`
file) or the `VTOP_AUDIT_LOG` file can be read or written by other local
users, where earlier releases started. A `0644` ledger inside a `0700` data
directory still starts, and so does a Kubernetes Secret mounted with
`defaultMode: 0400` and `fsGroup`. Before upgrading, run the new release's
`vtopctl validate` against each engine's config on its host or in its pod:
it names every file that would be refused, with the `chmod` that fixes it.
The rule, the mounting recipes and the
`security.allow_loose_secret_permissions` override are in
[Secret files and their permissions](secrets.md#upgrading-to-the-release-with-this-check).

## Before any upgrade

- Read the release's section in the [roadmap](../ROADMAP.md), including its
  known limitations.
- [Verify the release](../RELEASE_VERIFICATION.md) you are installing.
- Back up the state ledger (the SQLite file and its `.ledger-digests`
  directory, or the PostgreSQL database), since you cannot downgrade.
- On PostgreSQL, the engine never changes the schema itself. Run
  `vtopctl migrate` from the new release with the migration identity before
  the new engines start, as in the
  [deployment sequence](../POSTGRES_DEPLOYMENT.md#deployment-sequence).
- Run the new release's `vtopctl validate` against each engine's config,
  where the engine runs: it reports what the new engine would refuse at
  startup (since v0.10.2, the
  [secret-file permissions](secrets.md) too).
- Stop each engine with SIGTERM and let its shutdown flush finish.

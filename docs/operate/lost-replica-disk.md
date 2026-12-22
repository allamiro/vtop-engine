# A replica's disk was lost or replaced

This page is for the cluster plane: a range replicated over three data nodes
(a leader and two followers). It says what the cluster promises about
acknowledged records, what that promise assumes about each node's disk, and what to
do on v0.12.1 when a disk is lost, replaced or comes back empty.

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
still hold them. The cluster has no other record of what a replica acknowledged.

A disk that is lost, replaced, or restored from an older copy breaks the
assumption. The node starts, holds fewer records than it acknowledged, and says
so honestly (an empty replica answers 0), but the election still counts that
answer as a valid vote. **In every release up to and including v0.12.1, losing a
replica's disk is not covered by the promise.** Releases after v0.12.1 cover one
case of it, [a replica that comes back empty](#a-replica-that-comes-back-empty-after-v0121).
The rest is still a limit, and the steps on this page apply to every release.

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
offset 5, its vote misleads in the same way.

### How sure this is

This was found by reading the code (the promotion vote in
`crates/vtop-node/src/promotion.rs`, and how a data node opens an empty
directory), and then reproduced in a test that runs the real promotion and
replication code over simulated disks, on the unfixed code: records that a
majority had acknowledged were gone from every replica at the end
([#1078](https://github.com/allamiro/vtop-engine/pull/1078)). It has not been
seen on real processes or in production, and the steps below have not been run
on a cluster.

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
  taken, so it is a lost disk too. Do not start a restored directory: discard
  it and rebuild the replica from the leader (steps below).
- **The oldest segment files of a replica were deleted**, all files of each.
  Retention leaves the same directory, so the node starts without a word. Its
  log still ends where it did, so elections are not affected, but if it becomes
  the leader it serves the range without those records, and a replica rebuilt
  from it lacks them too. Stop it, wait until another replica leads if this
  one did, and rebuild it from the leader (steps below).
- **A replica rebuilt with `vtopctl node repair` and started** counts the moment
  its process starts, at the offset the repair reached. Repair it from the leader
  with `--seal-tail`, as below; without it the copy can stop well short.

## When a replica's disk is lost: steps

Do these in order. Stop at the first step that does not hold.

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
   records and nothing in v0.12.1 can tell. Keep every directory as it is and
   follow [disaster recovery](disaster-recovery.md). `vtopctl node
   promote-unproven` is the last resort and loses whatever the replica it names
   does not hold ([the procedure](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)).
5. **Rebuild the replica from the leader, into a new, empty directory, with
   `--seal-tail`.** The node must still be stopped (`repair` refuses a directory
   that holds a live range):

   ```bash
   vtopctl node repair --config node-client.yaml \
     --from <node uuid of the range's leader> \
     --into <a new, empty directory on the replica's host> \
     --fencing-epoch <the range's current epoch> --seal-tail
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

## If records were already hidden

If a promotion happened with an empty or short replica counted, and the old
leader has not started yet: **copy the old leader's data directory aside before
it starts.** When it returns it discards the records the new leader's log
supersedes, and its copy may be the only one. The node logs it as `discarded N
record(s) from offset X that the epoch E fence kept in dispute`.

## A replica that comes back empty, after v0.12.1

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

**What is still not covered:**

- A replica that holds some records again: one that is being refilled, a
  repaired copy that stopped short of the leader's last record, or a restored
  backup or snapshot. It counts with the records it has.
- A range that nothing says has records. The candidate knows of them from the
  boundary an earlier promotion recorded in metadata, or from a committed offset
  a leader sent it. A range that has had only its first leader, whose remaining
  replicas saw no committed offset, looks like a new range.
- One case after a member was added to a set of odd size, so that the set is now
  even: the empty replica is an old member, and it did not answer the last
  promotion before the change either. It is taken for the new member until the
  range has been led under the new set.
- An election in which the candidate still runs v0.12.1 or older: the candidate
  applies the rule. The protection is complete once every data node of the
  range is upgraded.

**What it costs.** A replica that is empty because it never received a record is
treated the same, since it cannot tell. So with three replicas, one down and one
empty, the third does not lead, even if it was the last leader. In a set of two
or four replicas that is [recorded in metadata](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)
and has been led since, one empty replica does count, because the election then
still finds every acknowledged record. If the set is not recorded, it does not.

## What not to do

- Do not start a replica on an empty directory, a new disk, or a restored copy.
- Do not delete files from a data directory to free space or to get past an
  error. A missing segment is a lost record, not clutter.
- Do not hand-edit or copy `epochs`, `committed-floor` or `fencing-epochs*`
  from another replica into a directory. They describe that directory's own
  records.
- Do not rebuild two replicas of one range at once.

## What is planned

A fix is planned so that a replica with new, empty or older storage is not
counted in an election until it has caught up with everything it may have
acknowledged. Until then, the steps above are the protection for the cases that
are [still not covered](#a-replica-that-comes-back-empty-after-v0121).

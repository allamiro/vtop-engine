# Epoch history after a failed journal write

What a data node replica does when its disk refuses a write to its epoch
journal, and why that leaves no hole in the history. Written for #881 as a
recommendation; #727 implemented it, after a soak in which a disk that was full
for a minute took a replica out of its range until an operator repaired it.

## The journal, and why a hole is dangerous

Each replica keeps a fencing-epoch journal next to its log: the epoch
that wrote each stretch of the log, as `(epoch, start_offset)` entries, plus
the leader lineage it is filing records under (#640). Promotion and fencing
compare these histories, not offsets (#577). Two replicas both at offset 90
need not hold the same records, and only a history can tell.

Suppose the write that records epoch E+1 at offset X fails, and the replica
then takes records at and after X under E+1. On disk those records are
attributed to E, the last entry that was written. That history answers fences
as if it were proven:

- **A promotion could count it** as agreeing with a candidate whose epoch-E
  records at X are different bytes. That is the #577 hole: an offset counted
  for records that are not the same records. An acknowledged record held only
  by the replicas that are not counted can then be overwritten.
- **Reconciliation could cut the wrong suffix**, since the divergence point is
  computed from the misattributed entry.

The hole is not the failed write. It is the records taken after it.

## The rule

**No record is appended while the journal owes a write.** When the disk
refuses one:

1. The journal remembers what it owes, and where the log ended. What it owes
   is the new state, never the one before it: the epoch it adopts, the cut, or
   the history the new leader sent with its fence.
2. The replica refuses appends and fences with a retryable error, gives no
   vote, does not become leader, and answers that its history is unknown. A
   leader refuses produce requests. A newer epoch still becomes visible, so an
   older leader stays fenced.
3. The write is retried when the next request, fence or lease poll comes, and
   on a leader also by a timer, since a leader nobody writes to gets no
   request: the first time at once, then at most once a second.
4. When it succeeds, the replica takes part again. A fence is answered as done
   only then, with everything it brought on disk. The log has not moved, so
   the entry says what it would have said in time. If the log is not where it
   was, the replica is marked broken instead.

A leader that waits also refuses to list its segments for
`vtopctl node repair`. It cannot say yet which leader wrote its records, so a
replica repaired from it would hold records whose history nobody can prove.

It costs the append path two atomic loads while nothing is owed.

`vtop_broker_epoch_history_write_pending` is 1 meanwhile, and the
[VtopEpochHistoryWritePending](operate/runbooks.md#vtopepochhistorywritepending)
alert fires after five minutes. The action is to free space and wait.

### The write that comes after records

One write follows the records it describes: a follower that is catching up
files each batch under the entries of the leader that sent it. Those entries
are on disk before the first of these records arrives, in the
`fencing-epochs.leader` file that the fence writes. So when the filing fails,
the batch stays and is acknowledged, and nothing further is appended until it
is filed. A crash before then loses nothing: the node files the records from
that same file when it opens the journal, as it always has.

### The history a new leader sends

A fence brings the new leader's history, and the follower files what it
catches up under it. If the disk refuses that history, memory keeps it, not
the one from the leader before, and the retry writes it. Keeping the old one
would be worse than a refusal: the retry would write the old one, succeed, and
the next records would be filed under the wrong epoch with no mark and no
alert. The leader does not send its history twice, so nothing would correct
it.

A dispute, records a fence kept because it could not show that they were
unacknowledged, is not retried this way. If its record cannot be written the
fence is refused, and the leader's next fence starts that step again.

### The retry trusts nothing the failed write left

A failed write can leave part of an entry. A failed fsync is worse: the bytes
can still be read back although the disk does not have them, and the next fsync
can report success without writing them. So the retry never continues the old
file. It writes the whole journal to `fencing-epochs.rewrite`, fsyncs it,
renames it into place and fsyncs the directory.

The same is done once for each range when a node starts, because the process
before it may have died after such a failure. It is one file of at most 64 KiB
(4,096 entries), written and fsynced. A change of role in a running node skips
it when the file is known to be whole, so a failover does not pay for it.

<<<<<<< HEAD
One file is still read back without being written again: the record of a
dispute, `fencing-epochs.kept-dispute`. If its fsync fails, and the node then
changes role in the same process or restarts, the record counts as written. A
power loss after that can lose it. The next session with a leader starts with a
fence, which compares the histories again and records the same dispute before
the replica takes a record. This was so before v0.12.2 too.
||||||| c7f43642
`vtopctl node repair` rebuilds the range directory, history included, from
a replica whose history is intact. It is always safe and needs an operator.
=======
`vtopctl node repair --seal-tail` rebuilds the range directory, history
included, from the range's leader. Only the leader serves a repair; a follower
refuses it, even when its own history is intact. It is always safe and needs
an operator.
>>>>>>> origin/main

A `fencing-epochs.rewrite` or `fencing-epochs.leader.rewrite` left by a crash
is harmless. It is never read, and the next rewrite replaces it.

### A disk that is full at start

The node starts. What it could not write is owed as above, and the range heals
when there is room. It neither exits nor restarts in a loop.

### Two replicas waiting at once

With two of three replicas waiting, no candidate can prove a majority's
history, so the range has no leader until one of them has space. That is
right: neither can yet show which leader wrote its records.

## What still marks a history broken

A replica is marked **broken** when no free space could make its history whole.
Only `vtopctl node repair --seal-tail` brings it back: it rebuilds the range
directory, history included, from the range's leader. Only the leader serves a
repair; a follower refuses it, even when its own history is intact. The mark is
set when:

- the journal refuses the entry itself: it holds its 4,096 entries, or the
  entry contradicts an earlier one;
- the log is not where it was when the disk refused the write;
- **an earlier release marked it.** v0.12.1 and older marked a replica on any
  failed journal write, and went on appending over sessions already open. This
  release cannot tell which of those histories has a hole, so it refuses them
  all, as before.

The mark is a file beside the journal, `fencing-epochs.broken`. It holds the
operator message and is read at every open, so a restart keeps refusing. A
full disk can refuse the mark too. It is then retried, and the replica
appends nothing until it is on disk, so a crash before that leaves a history
that still describes every record in the log. The
[VtopEpochHistoryBroken](operate/runbooks.md#vtopepochhistorybroken) alert means
exactly this state: it needs a repair.

## Compatibility

No file format and no wire format changed. A journal, lineage or mark written
by this release reads the same in v0.12.1. A node that goes back to v0.12.1
while a write is owed opens a journal without the refused entry, over a log
with no record that entry would have described, or with records it files from
`fencing-epochs.leader` itself. Both are what it finds after a crash in the
middle of the write.

## What was not done

**Rebuilding from the leader**: truncating a broken replica to the last offset
its history describes and letting the leader catch it up. It discards records,
which is safe only if the leader holds every one of them byte for byte, and
the #611 rule lets a replica discard only what the caller proves
unacknowledged. A broken replica cannot answer the fence that would carry that
proof. Repair already does this with a whole directory.

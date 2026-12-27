# Which records one replica has and another lacks

From v0.13.0 on, `vtopctl segment compare` reads the data directories of two replicas of a
range and says which records only one of them has. It is for the time after a fault, before
you rebuild a replica or delete an old directory: that directory can hold the only copy of
an acknowledged record, and nothing else shows it. Equal offsets in `vtopctl node status` do
not rule it out, and neither do equal epoch histories.

It changes nothing in either directory. It needs no configuration, no key and no running
node, and it works on directories that any release wrote.

## Run it

1. **Do not delete or rebuild anything.**
2. **Stop the two nodes, or stop them and copy their data directories.** A directory in use
   changes while it is read. A copy is better: you can start the nodes again, and the copy
   stays as it was. Copy every file, also the small ones beside the log, into an
   empty directory.
3. **Bring both directories to one host,** and run:

    ```bash
    vtopctl segment compare /copies/node-a /copies/node-b
    ```

    Run it as root on Linux, on the host itself and not in a container: then it can also see that a
    process still has a file of a directory open. Everywhere else it says `NOT CHECKED`, and
    compares all the same. For that it only needs to read the files, so a volume can be mounted
    read-only.

4. **Read the last lines.** They begin with `Result:`, and the line with `Now:` says what
   you may do.
5. **Repeat it with every other replica of the range.** A record that both directories lack
   can be in the third.

It reads both logs from the beginning, so it takes about as long as reading them from the
disk. If much differs, a part is read again, once for every 100,000 records that differ: all from the
first difference on, and the older records of the log that starts earlier. Its memory does not
grow with the size of the range.

## What the result means

| Exit code | `Result:` | What you may do |
|---|---|---|
| 0 | `the same`, and neither has another record | **Either directory can go** without losing a record |
| 7 | `A and B hold the same ... records from offset ... on, where they were compared, but that is not all there is` | Keep the one that `Now:` names |
| 7 | `no client's record is missing on either side`, where they were compared: some are at another offset, because a producer sent them again, or only the markers that leaders write differ | Neither directory is needed, unless `Now:` says to keep one |
| 7 | `from offset ... on, A has every client's record of B, and ...` more | Keep A, and do not rebuild it from B. B is not needed, unless `Now:` says to keep it |
| 7 | `each side has records that the other lacks` | Keep both, and rebuild neither from the other |
| 7 | `NOTHING WAS COMPARED`: one log ends before the other starts | Keep both. Neither can stand in for the other |
| 3 | `NOT KNOWN`: something could not be read, or is in use | Keep both as they are. **This is not "the same"**, also if everything that could be read is |
| 2 | None: the arguments are wrong, or these are not two replicas of one range | |
| 1 | None: the result could not be printed | |

**Delete a directory only if all of this is so,** and keep it in every other case, also after an error:

- The exit code is 0 or 7.
- The line with `Now:` says that this directory is not needed.
- The output does not say `NOT CHECKED`. It says so if it could not look at every process of the
  host, and one of them can have a file open. Run it as root on Linux, not in a container, to avoid
  that.
- It is the directory that you compared, and not the original of a copy. Records can have come into
  the original since.
- The node that used it is stopped, and no other host uses the directory. The command cannot see
  other hosts.

A script deletes only on exit code 0, and only if `open_files_seen` is true for both sides. The last
two points are for whoever starts the script: nothing in the output shows them.

The line with `Now:` says to keep a directory if it has more than what both are sure to go on having:

- **Older records, from before the other log starts.** Retention deletes them on each replica by
  itself, so **two sound replicas often give 7** for this reason alone. If nobody needs those
  records, the directory can go: the line says that it has nothing else. A log also starts later
  if its oldest files were lost, and the command cannot tell the two apart.
- **Records that the other log has only among its older ones,** where retention deletes first.
- **Records after its last commit,** which a crash can leave. One case is not noticed: if the output says
  that `bytes at the end of its newest file are no whole record`, that is nearly always a record that a
  crash cut off. But if the length of that record is damaged, whole records can follow it. They
  were not committed on this replica.
- **What an interrupted retention left of its oldest records.**

It says to keep both if both logs end before a stored mark: records that were acknowledged are then in
neither, and have to be looked for in the other replicas first.

If one side has more, the range has to go on with that side. If its node leads, the other
one gets the rest from it, or is [rebuilt from it](runbooks.md#vtopfollowerdisconnected). If
the other one leads, [the runbook](runbooks.md#vtoprangeshortofreplicas) has the steps to
change that.

If each side has records that the other lacks, no command brings the two together. The list
names the records, by producer, sequence, time and size, for the application that wrote them
to send them again, or for their owner to give them up.

## What it says of a record

- **A record is the same** if its producer, producer epoch, sequence, time, key and value are.
  A record that is not at the same offset is looked for in the other log. So one that a producer
  sent again after a fault counts as found.
- **`only in A` can be too much, in rare cases.** If A holds the same record twice, which no
  sound log does, and B has the first of the two at the same offset, the second is still listed as one
  that B does not have. This errs towards keeping a directory: you may keep one that is not
  needed. It never makes a directory look unneeded.
- **`below the mark of A: a client may have been told`.** Each replica stores how far it
  knew the range to be acknowledged. A record that only one side has, at an offset below such a
  mark, can be one that a client was told is safe. The command cannot say that it is: the client
  can have been told of another record at that offset.
- **`above the stored marks: not known whether a client was told`.** The mark is stored with a
  delay. A record above it can have been acknowledged too.
- **`the log of B starts at offset ...`.** Retention deletes the oldest records of each
  replica by itself. Records from before the later start are not compared, and not counted as
  missing. The other replica can still have them: `Now:` then says to keep it.
- **`written and not committed`.** Records after the last commit of a log that was not
  closed in order. No replica counted them, and the next start of a node deletes them. They are
  counted and not compared.
- **`a leader's epoch marker`** is not a client's record.

Keys and values are never printed, only their lengths. Producer ids, sequences and times are,
and so are topic names and paths: look at the output before you publish it.

A segment written in the v1 format stores a hash of the producer and its epoch. The command
names the producer if one of the two directories still knows it (the file `epochs`), and prints
the hash if not. A v1 and a v2 log can be compared.

## Long lists, and scripts

All records that differ are counted, and the first 1,000 are listed. `--limit` lists up to
10,000. `--from-offset` begins the list at an offset, and the output says where it goes on.

`--json` prints the same as one object. **A script should go by the exit code**
([above](#what-the-result-means)).
`keep` names the directories to keep, `a`, `b` or both, for the reasons above. `outcome` is about the
records that were compared, and does not say that a directory can go: `same`, `same_where_compared`,
`same_records_at_other_offsets`, `a_has_more`, `b_has_more`, `both_have_more`, `no_offset_in_common`
or `not_all_read`.

## What it does not do

- It does not look at a third replica, or ask a node or metadata.
- It does not check the logs against anything but each other and their own checksums. A record
  that both lack is not noticed, unless both logs end before a stored mark: then it says so.
- It does not say which side is right. It does not repair, join or replay anything.
- It cannot always see that a directory is in use. It looks at the files before and after, and on
  Linux at the open files of every process of its host. It finds a file by its path, and by what it
  is if the path is another one, as for a process in a container with the directory as a volume. The
  output says `NOT CHECKED` if it could not look at one of the processes, if it runs in a container
  itself, or if it lacks the right to look at every process (`CAP_SYS_PTRACE`), which root can lack
  too. **It does not see, and does not say so:** a node on another host that has the directory over the
  network, a process that only maps a file or only stands in the directory, a file that one thread
  opened for itself alone, and a file that was deleted or is no volume, if a process in a
  container has it open. Stop the node.
- It does not notice that both directories come from the same node, for example if one node was
  copied twice. They are the same then, and say nothing about the other replica. Check where each copy
  comes from.
- It does not choose between two files of one directory that hold the same offsets. It names them and
  says `NOT KNOWN`, because only one of the two is read and the other can have the only copy of a
  record. A node leaves no two such files and does not start with them. They come from outside: a copy
  that was made while the node ran, two copies in one place, or a `vtopctl node repair` that was
  interrupted and then run again from another replica, whose files begin at other offsets. Make the copy
  again, into an empty directory and with the node stopped, or run the repair again into an empty
  directory. If the node's own directory has them, keep both files, and look for the records in the other
  replicas.
- `NOT KNOWN` can stay, also for a copy: an interrupted cut, a crash while a new segment was begun, or
  something behind the last commit that is no record and not just the cut-off end of one, is
  only mended by the next start of a node, and that start can delete records. Copy the directory
  first, and compare again after the node was started and stopped.
  A damaged entry of `committed-floor` stays longer: the node writes over it when it next stores a
  higher mark, so not while no records come in.

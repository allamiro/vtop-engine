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
   stays as it was. Copy every file, also the small ones beside the log.
3. **Bring both directories to one host,** and run:

    ```bash
    vtopctl segment compare /copies/node-a /copies/node-b
    ```

    The user needs to read the files. Run it as the user of the node or as root: then it can
    also see, on Linux, that a process still has a file of a directory open. Read permission is
    enough, so a volume can be mounted read-only.

4. **Read the last lines.** They begin with `Result:`, and the line with `Now:` says what
   you may do.
5. **Repeat it with every other replica of the range.** A record that both directories lack
   can be in the third.

It reads both logs from the beginning, so it takes about as long as reading them from the
disk. If much differs, the part from the first difference on is read again, once for every
100,000 records that differ. Its memory does not grow with the size of the range.

## What the result means

| Exit code | `Result:` | What you may do |
|---|---|---|
| 0 | `the same`, from the offset it names on | Neither directory is needed for a record that the other lacks |
| 7 | `the logs differ, but no client's record is missing on either side`: some are at another offset, because a producer sent them again | The same |
| 7 | `the logs differ only in the markers that leaders write` | The same |
| 7 | `A has every client's record of B, and ...` more | Keep A, and do not rebuild it from B. B is not needed for a record that A lacks |
| 7 | `each side has records that the other lacks` | Keep both, and rebuild neither from the other |
| 3 | `NOT KNOWN`: something could not be read, or is in use | Keep both as they are. **This is not "the same"**, also if everything that could be read is |
| 2 | None: the arguments are wrong, or these are not two replicas of one range | |
| 1 | None: the result could not be printed | |

If one side has more, the range has to go on with that side. If its node leads, the other
one gets the rest from it, or is [rebuilt from it](runbooks.md#vtopfollowerdisconnected). If
the other one leads, [the runbook](runbooks.md#vtoprangeshortofreplicas) has the steps to
change that.

If each side has records that the other lacks, no command brings the two together. The list
names the records, by producer, sequence, time and size, for the application that wrote them
to send them again, or for their owner to give them up.

## What it says of a record

- **A record is the same** if its producer, producer epoch, sequence, time, key and value are.
  A record that is not at the same offset is looked for in the rest of the other log. So one
  that a producer sent again after a fault counts as found.
- **`below the mark of A: a client may have been told`.** Each replica stores how far it
  knew the range to be acknowledged. A record that only one side has, at an offset below such a
  mark, can be one that a client was told is safe. The command cannot say that it is: the client
  can have been told of another record at that offset.
- **`above the stored marks: not known whether a client was told`.** The mark is stored with a
  delay. A record above it can have been acknowledged too.
- **`the log of B starts at offset ...`.** Retention deletes the oldest records of each
  replica by itself. Records from before the later start are not compared, and not counted as
  missing. The other replica can still have them: the last lines say so.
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

`--json` prints the same as one object. `outcome` is `same`, `same_records_at_other_offsets`,
`a_has_more`, `b_has_more`, `both_have_more` or `not_all_read`. A script should go by the exit
code, and take only 0 for "the same".

## What it does not do

- It does not look at a third replica, or ask a node or metadata.
- It does not check the logs against anything but each other and their own checksums. A record
  that both lack is not noticed, unless both logs end before a stored mark: then it says so.
- It does not say which side is right. It does not repair, join or replay anything.
- It cannot always see that a directory is in use. It looks at the files before and after, and on
  Linux at the open files of the processes that its user may see. On another host or in another
  container a node can have the directory open without that. Stop the node.

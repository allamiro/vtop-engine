# Get the data back from the bucket

This page is for the day when the archive is all that is left: the source is
gone, and perhaps the engine and its ledger too. It puts files, syslog spools
and Kafka partitions together again from the objects and manifests alone.

You need a copy of the bucket on a local disk, `python3` (3.9 or later), and
[`scripts/restore-from-bucket.py`](https://github.com/allamiro/vtop-engine/blob/main/scripts/restore-from-bucket.py).
For zstd objects you also need the `zstd` command, or Python 3.14, and for
blake3 checksums the `b3sum` command. The script uses no engine, no ledger and
no network, and it writes nothing into the copy.

If the ledger is there, [scrub and audit the archive](scrub-and-audit.md) first:
the ledger knows which batches were committed, and the bucket does not.

## Steps

1. **Copy the bucket**, or the prefix you need, with its directory structure. A copy
   may leave out the names of the prefix itself, as `aws s3 sync` does.
   A bucket per format (`telemetry-{format}`) means one copy and one run for
   each.

    ```bash
    aws s3 sync s3://telemetry-data /restore/bucket
    ```

    A `localfs` archive needs no copy: use `<local_path>/<bucket>`.

2. **Check that the manifests are genuine**, if they carry a MAC. Without a key,
   anyone who could write to the bucket could have written a manifest that fits
   its object. [`vtopctl verify-manifest`](../reference/cli.md) checks one, and
   the [scrub](scrub-and-audit.md) checks all that a ledger knows.

3. **Restore.** The output directory must be empty, with room for everything
   uncompressed.

    ```bash
    python3 scripts/restore-from-bucket.py \
      --archive /restore/bucket --out /restore/out --json /restore/report.json
    ```

4. **Read what it says.** Exit status 0 means that every object matches its
   manifest, and that no range is missing between the first and the last archived
   byte of a source. The [cases below](#what-the-bucket-alone-cannot-say) are the
   exception. Status 1 means that there is a `PROBLEM:` line, which names
   the source and the range. A `NOTE:` line does not change the status, but read
   it: it says where the order of the batches was all there was to go by. Status 2
   means that it could not run, or stopped.

## What you get

| Source | File | Content |
|---|---|---|
| File, `whole_file` included | `<tenant>/file/<path>` | The bytes of the file, up to the last archived one |
| Syslog spool | `<tenant>/syslog_spool/<path>` | The same |
| Kafka partition | `<tenant>/kafka/<topic>/<partition>` | The record values in offset order, each followed by a newline unless it ends in one |

A source whose name cannot be a file name here goes to `vtop-unplaced/<number>`.
A `PROBLEM:` line gives its name.

- **A range that was archived twice** is written once. The script compares the
  bytes.
- **A file that was renamed** is one file, under its first name. The report
  lists the others. A syslog spool is archived again from its start under a new
  name, so it gives two files.
- **A path that held several files** one after the other gives one file for each,
  numbered in the order in which they were first archived: `app.log~1`, `app.log~2`. So does a file that was cut to
  nothing and written again, a Kafka topic that was deleted and created again,
  and the same path on two hosts with different `engine.name`s.

## What a `PROBLEM` means

| Line | Meaning |
|---|---|
| `bytes A..B are not in the archive` | No object holds that range. If the ledger is there, `vtopctl audit-coverage` says more. |
| `… ends there, so this may be a copy of it` | logrotate's `copytruncate` leaves a copy. The engine archives of it only what it had not read of the original. Put the two files together: the original first. |
| `offsets A..B are not in the archive`, `N of the offsets A..B have no record` | For Kafka this is normal in a compacted topic, and where a transaction ended or was aborted. Otherwise records are missing. |
| `… is not restored: its object …` | The object is missing or is not what its manifest says, and there is no second copy of it. Look for an older version of the object, or in a replica of the bucket. |
| `… fits more than one file that this path held`, `… fits an older file, although …`, `… is in another directory` | See the next section. The bytes are there. Which of the files they belong to is a guess. `fits an older file` also comes for each range when two file systems have files with the same inode number that both grow, or one file is read under two names: the files are right then. |
| `… has the records that an older topic had at these offsets` | A Kafka topic was created again and began with the same records as the old one. They were written into both. |
| `… holds N records, more than it has offsets` | A manifest from before v0.8.0 can give only the last part of its range for Kafka. The object is written in full, at the offset that the manifest gives. |
| `… is a symbolic link to a directory` | The script does not follow it. Copy what it points to into the copy of the bucket. |
| `… its records can be there twice` | A part of a compacted Kafka range was archived again. Its records cannot be matched by offset, so both objects are written in full. |
| `the engine names A and B were taken for one engine` | Where the engine's name and the source's name are both long, an object's name carries only the end of each and a hash. The hash did not say which engine it is, and one engine here has that end. If they are two hosts, look at the files with their shared paths. |
| `N object(s) were checked by their size only` | The manifest has no checksum (`checksum.algorithm: none`), or it is a blake3 one and `b3sum` is not installed. |
| `N object(s) have no manifest here` | An upload that never finished leaves such an object, and the engine archived its range again. If a manifest was lost, the object is the only copy: look at the range in its name. |
| `manifest … cannot be used` | It is damaged, or from a release that this script does not know. Take the script from that release. |

## What the bucket alone cannot say

- **Where the source ended.** For a file, a `NOTE:` gives the size it had when it
  was last read. What came after that leaves no trace, and for spools and Kafka
  nothing does. Compare the end of each range in the report with the source, or
  with the ledger, if one of them is left.
- **Whether two ranges that touch come from one file.** A manifest records the
  path, the inode and the range, but nothing that names the file's content. The
  script tells two files apart where their ranges overlap with other bytes.
  Otherwise it goes by the path or inode and by the order of the batches, and
  takes the newest file. Where that leaves a doubt, there is a `PROBLEM:` line.
  These cases are joined without one:
    - a range of one file is missing, came late, or equals a range of an older
      one, and a range of another file with the same path or inode fits exactly
      in its place. The result then holds bytes of two files, and the missing
      range is not named. For example: the first range of a new file is missing
      and its second one begins where the old file ended, or the first range of
      the old file has expired and the new file ends where the rest of the old
      one begins;
    - a new file has the same bytes as the old one, or begins with all of them,
      such as a CSV file that held only its header. The two are one file then. No
      byte is lost if all ranges of both are there;
    - a Kafka topic was created again, and its first archived offset is the one
      after the last of the old topic;
    - two hosts share a bucket, a path and an inode number, and their objects have
      no engine name: every object from before v0.9.0, and later ones without a
      checksum, from a backend other than `s3_native` and `localfs`, or written
      again under another name because the first one was taken.
- **More of a Kafka record than its value.** Keys, headers, timestamps and the
  difference between a null and an empty value are not in the archive. A value
  that holds a newline cannot be told from two.
- **The mode, owner and times of a file.** They are not in the archive.

## Tested

`crates/vtop-cli/tests/restore_from_bucket.rs` archives files and spools with
the engine and compares the restored bytes, for each compression: files that are
appended to, renamed, and cut to nothing and written again, with a failed upload
in between, and again after the ledger was deleted. Kafka partitions, damaged
archives and manifests from before v0.8.0 are tested with made-up archives only.
Not tested: archives of gigabytes. The script holds up to four uncompressed
objects in memory.

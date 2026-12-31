# Verified migration of a file estate

This guide moves a **finished** set of files (log archives, evidence
directories, exported datasets) from a local or mounted filesystem into
S3-compatible storage. Each file's position counts as done only after the
store has proved it holds the file's exact bytes, and the result can be
checked against the `sha256sum` list you already have for the source.

It is one narrow shape of migration: files that nothing writes to any more,
one direction, into one bucket. The [limits](#limits) section lists what it
does not cover.

VTOP is a prototype. The file source, the `s3_native` backend and the scrub
are `preview` on [Component status](../reference/component-status.md), and
the Object Lock profile is `experimental`. Keep the source until a full scrub
has passed and the migration is signed off.

## How it works

The file source with `whole_file: true` reads each file as one record, and
with `compression.type: none` the object it writes is the file byte for
byte. The engine computes the object's SHA-256, uploads it, writes a manifest
naming that digest, and verifies the stored object before it records the
file's byte range as committed (the commit rule, [protocol
§13](../VTOP_PROTOCOL_DRAFT.md)). So:

- the `object.checksum` in each manifest is the `sha256sum` of the source
  file. `crates/vtop-cli/tests/whole_file_source_digest.rs` checks this end
  to end, for a single PUT and for a multipart upload, against a digest
  produced by `sha256sum`;
- with the default `gzip` (or `zstd`) the stored object is compressed, and
  its digest is the compressed object's. Comparing it with `sha256sum` then
  needs the object decompressed first. The same test checks that it differs.

One file becomes one object, one manifest and, with receipts on, one receipt.
The object name is derived from the source path, its byte range, the inode
and the content digest ([Archive path](../reference/archive-path.md)), not
from the file name alone; the manifest's `source_progress` records the path,
inode, byte range, size and mtime.

## Only finished files

The whole-file source has no "file is finished" check. Each read archives the
file as far as it has been written at that moment:

- A file read at length N and later at length M becomes **two objects**, for
  bytes [0, N) and [N, M). They are pieces of one file, not copies; a reader
  puts the file back together from the manifests by path, inode and range.
  The manifest of the first piece does not hold the `sha256sum` of the
  finished file.
- A file truncated after it was read is read again from byte 0, and a new
  file at the same path (another inode) is read from byte 0.
- A file changed in place is archived again in full only when its first
  4 KiB, or the 4 KiB just below the archived end, changes; the engine logs
  a WARN. A change confined to the bytes between those two pages is not seen
  ([ARCHITECTURE.md §7.2](../ARCHITECTURE.md#72-rotation-and-truncation-of-file-and-spool-sources)).

So the estate must be quiet, and new files must arrive whole. **Write each
file under a name or directory the `paths` patterns do not match, on the
same filesystem, then rename it into the watched directory.** A rename on
one filesystem is atomic: the engine sees either no file or the whole file.
A copy across filesystems, or a tool that writes the final name directly, is
not. Note that `*` in a pattern also matches names that start with a dot, so
a hidden temporary name inside the watched directory is still matched: use a
staging directory outside it.

## The profile

[`examples/migration/config.yaml`](../../examples/migration/config.yaml) is
the full config, and `crates/vtop-cli/src/config_corpus.rs` and
`tests/validate_strict.rs` check that it parses, validates under `--strict`
and keeps the settings below. The parts that matter:

```yaml
batching:
  max_bytes: 104857600          # the largest file that can be archived
  max_concurrent_batches: 4
compression:
  type: none                    # the object is the file, byte for byte
checksum:
  algorithm: sha256
manifest:
  write_version: "0.4"
  verification_receipts: true
  mac:
    active: migration-2026
    keys:
      - {id: migration-2026, file: /run/secrets/vtop-manifest-mac}
sources:
  file:
    enabled: true
    paths:
      - /srv/estate/outbox/**/*
    whole_file: true
    delete_after_commit: false  # keep the source until sign-off
upload:
  backend: s3_native
  bucket: estate-archive
  create_bucket: false
  require_strong_verification: true
  require_object_versioning: true
  multipart_threshold_bytes: 134217728   # above max_bytes: one PUT per object
```

What each setting buys:

| Setting | Why |
|---|---|
| `whole_file: true` | One file is one record and one object, with no line framing. |
| `compression.type: none` | The manifest's SHA-256 is the source file's. |
| `checksum.algorithm: sha256` | The digest a `sha256sum` list uses, and the one S3 can compute itself on a single PUT. |
| `require_strong_verification: true` (the default) | A size-only check never commits a file. |
| `require_object_versioning: true` | Every manifest is pinned to its stored version, which recovery and the scrub read ([reference](../configure/reference.md#upload)). |
| `manifest.write_version: "0.4"` and `manifest.mac` | Manifests that name their verification method and carry a keyed MAC, so a rewritten manifest fails the scrub ([key rotation](manifest-key-rotation.md)). |
| `manifest.verification_receipts: true` | A signed record beside each manifest of how the store proved the object ([Verification receipts](verification-receipts.md)). |
| `delete_after_commit: false` | Nothing in the source is deleted. Keep it that way until sign-off. |

Optional, both checked before a file commits:

```yaml
upload:
  require_object_versioning: true
  create_bucket: false
  object_lock:
    mode: governance
    retain_days: 365
  server_side_encryption:
    mode: sse-kms
    kms_key_id: arn:aws:kms:us-east-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab
    bucket_key: true
```

`object_lock` needs a bucket created with Object Lock, and the identity
needs the permissions in [S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md);
`compliance` mode cannot be shortened by anyone. With
`server_side_encryption`, a file whose stored object is not reported as
encrypted the way it was asked for fails verification and is replayed
([reference](../configure/reference.md#uploadserver_side_encryption)).

Check the config without contacting anything:

```bash
vtopctl validate --config /etc/vtop/migration.yaml --strict --print-effective
```

`--print-effective` prints `verification_method` per stream; with this
profile on `s3_native` it is `store_checksum`.

## One PUT or resumable parts

`upload.multipart_threshold_bytes` decides how each object is uploaded, and
that decides how the store proves it:

| Upload | How VTOP verifies it | What it costs |
|---|---|---|
| One PUT (object smaller than `multipart_threshold_bytes`) | `store_checksum`: VTOP sends the SHA-256 with the PUT and S3 computes it over what it stored. | Nothing extra is read. A failed PUT is sent again whole. |
| Multipart (object at least `multipart_threshold_bytes`) | `read_back`: VTOP downloads the stored object and hashes it, because S3 keeps no whole-object SHA-256 for a multipart upload, only a checksum of the part checksums ([S3 object integrity](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html)). | Every object is read once more: egress and time over a WAN. A failed part is sent again alone, and a session interrupted by a crash resumes ([reference](../configure/reference.md#upload), `multipart_part_attempts`). |

Both are the strong class. The verification receipts record which method
ran for each object (`store_checksum` or `read_back`), and the S3
compatibility run on AWS covers both
([S3 compatibility](../reference/s3-compatibility.md): `receipts.a_single_put_names_store_checksum`,
`receipts.a_multipart_object_names_read_back`). Whichever ran, the digest in
the manifest is the SHA-256 of the whole file.

The default threshold is 8 MiB, so with the default `max_bytes` (100 MiB)
every file from 8 MiB to 100 MiB is read back. The example profile sets the
threshold above `max_bytes`, so every object is a single PUT: no read-back,
at the price of resending a whole file when a PUT fails. S3 accepts a single
PUT of up to 5 GB. Keep the default threshold instead when the link is
unreliable enough that resending whole files costs more than reading each
one back, or when the store does not return a SHA-256 for a PUT (the
`verification method seen` row of the
[S3 compatibility matrix](../reference/s3-compatibility.md) shows what each
tested store did).

## Size and memory

`batching.max_bytes` is the largest file this profile can archive. A file
larger than it is refused on every pass and never archived: the engine logs
`source read failed; skipping this cycle` with the path once a minute, counts it in
`vtop_source_read_errors_total`, and reads the other files on. Find such
files before you start:

```bash
find /srv/estate/outbox -type f -size +104857600c
```

Empty files are not archived at all: a whole-file read of an empty file
yields no record, so it gets no object, manifest or ledger row
(`read_opened` in `crates/vtop-adapters/src/file_source.rs`). List them too,
and keep the list with the migration record:

```bash
find /srv/estate/outbox -type f -empty
```

Raising `max_bytes` raises memory use, and no measurement of it is
published: [Sizing from measurements](sizing.md) gives figures only for runs
that were made. What the code does:

- each file is read into memory whole, at its size;
- one read pass takes in at most 4,096 files with unread bytes, up to eight
  at a time, and only while their bytes, with what is already buffered or
  waiting to be uploaded, fit in `max_concurrent_batches` times `max_bytes`;
  it always takes in at least one file, whatever its size. The files it
  leaves are read by later passes;
- sealed batches waiting to be uploaded are bounded: reading pauses while
  they hold `max_concurrent_batches` times `max_bytes`
  ([reference](../configure/reference.md#batching)).

So feed the watched directory **in waves**: rename a bounded set of files
into it, wait until they are committed (`vtopctl list-batches`, below), then
the next set. Size a wave and `max_bytes` so that the wave's total size plus
`max_concurrent_batches` times `max_bytes` fits in memory with headroom, and
check the engine's resident memory on the first waves. A streaming whole-file
mode is planned ([Roadmap](../ROADMAP.md)).

## Run it

For a fixed estate, one run at a time:

```bash
vtopctl process-once --source file --config /etc/vtop/migration.yaml
```

It reads every file that is there when it starts once, archives and verifies
what it read, and exits. Over more files than one pass takes in (above) it
makes several passes. A file whose batch failed prints `committed=false`; the
next run reads it again, and takes in the files added since. A run that finds
nothing new prints `no records available`. It does not print that line while a
file could not be read, such as one over `max_bytes`: it prints how many
instead, and the log names each with the reason. Or run the engine
(`vtopctl run`) while waves are renamed in; it stops after the current pass on
SIGTERM ([CLI](../reference/cli.md#stopping-vtopctl-run)). Run windows (off hours,
say) are a cron job or a systemd timer around either; there is no schedule
inside the engine. `upload.max_egress_bytes_per_second` caps the upload
rate of the process (`s3_native` only); it is read at startup.

## Cutover and sign-off

1. **Freeze.** Stop every writer of the estate. Move the last files in by
   rename. Nothing in the watched directory may change from here on.
2. **Drain.** Run `vtopctl process-once --source file` until it prints
   `no records available` (or let `run` go idle), then stop the engine. The
   first run tries every file; the next reads again what failed in it, or
   shows that nothing is left. A run that could not read a file prints how many
   it could not read, never `no records available`, and exits 0 all the same:
   find each one in the log (`source read failed; skipping this cycle`), fix or
   move it, and go on. `run` going idle does not show this, so search its log
   for the same line. A script that repeats the command until it sees the line
   needs a limit on the number of runs: while one file cannot be read, or a
   range that failed is gone from its source, the line never comes. A
   directory the engine may not list or enter, a dead link and an unmounted
   share are not reported at all: step 3 is what finds the files behind them.
3. **Every file is committed.** List the ledger:

   ```bash
   vtopctl --json list-batches --config /etc/vtop/migration.yaml > batches.json
   ```

   Each row has `batch_id`, `state`, `source_type`, `source_name` (the file's
   path), `object_uri` and `record_count`. Every file that is not empty
   should have exactly one row in `source_committed`. An empty file never
   has one ([limits](#limits)). A non-empty file with no committed row was
   not archived;
   a file with two or more was read while it was still being written (see
   [Only finished files](#only-finished-files)). Rows in `failed`,
   `replay_required` or `superseded` are attempts, not files; the next pass
   replays a failed range.
4. **No holes, everything present.**

   ```bash
   vtopctl audit-coverage --config /etc/vtop/migration.yaml --check-storage
   ```

   It checks that each file's committed ranges tile with no gap, and makes one
   HEAD per committed object and manifest to check it is present at its
   recorded size ([Scrub and coverage audit](scrub-and-audit.md#coverage-audit)).
5. **Everything intact and authentic.** A full scrub, not a sample:

   ```bash
   vtopctl scrub --config /etc/vtop/migration.yaml --require-receipts --json > scrub.json
   # with upload.object_lock set, add --check-retention
   ```

   It reads every committed manifest at its pinned version, checks its
   self-hash, MAC and binding to the ledger row, and checks the stored
   object against it the way the engine verified it
   ([Scrub](scrub-and-audit.md#scrub)). For a single-PUT object that is the
   SHA-256 the store recorded at the write (a HEAD with checksum mode), not a
   new read of the bytes; a multipart object is read back in full. Every
   result must be `ok`. Throttle it with `--max-bytes-per-sec` if the
   read-backs would load the link.
6. **Against your own list.** For any file, the manifest names the digest
   you can compare with the source's `sha256sum`. The manifest sits beside
   its object as `<batch_id>.manifest.json`, so for a row of `batches.json`:

   ```bash
   vtopctl verify-manifest --config /etc/vtop/migration.yaml \
     --manifest s3://estate-archive/<object prefix>/<batch_id>.manifest.json
   aws s3 cp s3://estate-archive/<object prefix>/<batch_id>.manifest.json - | jq -r .object.checksum
   sha256sum /srv/estate/outbox/<path>
   ```

   `verify-manifest` checks the manifest's self-hash and MAC, downloads the
   stored object and hashes it against the manifest: unlike the scrub of a
   single-PUT object, it reads the bytes. Run it on a sample, or on every
   file if your sign-off requires a full re-read. The two digests printed last must be equal. For
   a single-PUT object S3 also returns its own SHA-256 with
   `aws s3api head-object --checksum-mode ENABLED`, base64-encoded.
7. **Sign off, then release the source.** Keep `batches.json`, `scrub.json`,
   the audit output and your `sha256sum` comparison as the migration record.
   Only then delete the source, by your own procedure, or by setting
   `delete_after_commit: true` for files nothing writes any more (on Linux
   it deletes a file only after a write lease shows no process holds it;
   read the row in the [reference](../configure/reference.md#sourcesfile)
   first). The engine then asks the store for the objects of a file before it
   deletes it, except for batches that were pruned from the ledger. Releases before v0.13.0 do not: they delete a file on the word of
   the ledger, also when its objects have expired since. Run `vtopctl scrub`
   again right before.

There is no single exported report of all of the above yet: the evidence is
the ledger, the manifests, the receipts and the scrub output. An
`export-report` command is planned ([Roadmap](../ROADMAP.md)).

## Limits

| Limit | What it means here | What to do |
|---|---|---|
| `max_bytes` is the largest file, and memory grows with it | A file over `batching.max_bytes` is refused on every pass; each file is held in memory whole; a pass takes in at most 4,096 files, each up to `max_bytes`, and stops taking in files once their bytes would pass `max_concurrent_batches` times `max_bytes` (after its first). | Find large files first (`find -size`), feed waves, size memory as in [Size and memory](#size-and-memory). Streaming whole files is planned, not in v0.13.0. |
| Empty files are not archived | A zero-byte file produces no object, manifest or ledger row, so it is missing from the bucket and from `list-batches`. | List them with `find -type f -empty` before the run and keep the list with the migration record; recreate them from it if the destination needs them. |
| No "file is finished" check | A file read while it grows is archived as several pieces. | Write, then rename into the watched directory. A settled-file gate is planned. |
| No source-side plan or dry run | Nothing reports in advance how many files, how many bytes, which are too large or how many requests the run will make. | `find` and `du` on the source; a test run on a copy of a sample. `vtopctl plan` is planned. |
| No `storage_class` | Objects land in the bucket's default class (STANDARD on AWS). Whether the scrub reads an object already moved to an archive class that must be restored first is not tested. | Finish the scrub and sign-off first, then move objects with a lifecycle rule; keep any class you will scrub readable. `upload.storage_class` is planned. |
| No cloud-to-cloud copy | The sources are local or mounted files, Kafka and syslog spools. VTOP cannot read from a bucket. | Use the store's own replication or copy tools for bucket to bucket. |
| Metadata beyond the marker | The manifest keeps path, inode, byte range, size and mtime. File mode, owner, ACLs, extended attributes and symbolic links are not recorded. | Record them separately if they matter. |
| One engine per source | The file source is single-owner. | Run one engine for an estate. |

## See also

- [Science archive](science-archive.md): the same profile for instrument and
  observational data, with Object Lock, legal hold and a scrub schedule.
- [Scrub and coverage audit](scrub-and-audit.md), [Verification
  receipts](verification-receipts.md), [S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md),
  [Disaster recovery](disaster-recovery.md).

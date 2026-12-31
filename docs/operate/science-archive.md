# Science archive: instrument and observational data

This guide archives finished data files (detector and sequencer output,
microscope images, observation files, exported simulation results) from an
instrument or an analysis host into S3-compatible storage, with the fixity
evidence a preservation plan asks for. It covers the bit-level part of
preservation: copying the bytes off the source with their checksum proved,
keeping them under retention, and checking them again on a schedule. It does
not cover identifiers, descriptive metadata, packaging or access; the
[standards section](#how-this-maps-to-preservation-standards) says which
parts VTOP supports and which stay with you or your repository.

VTOP is a prototype. The file source, the `s3_native` backend and the scrub
are `preview` on [Component status](../reference/component-status.md), and
the Object Lock profile is `experimental`. Keep the data on the instrument
side until a scrub of it has passed.

## What VTOP does with a data file

With `sources.file.whole_file: true` and `compression.type: none`, each file
is archived as one object holding its exact bytes. The engine records the
object's SHA-256 in a manifest, uploads both, and verifies the stored object
(from the SHA-256 the store computed, or by reading it back) before it marks
the file's bytes as committed. The manifest's `object.checksum` is therefore
the `sha256sum` of the file: `crates/vtop-cli/tests/whole_file_source_digest.rs`
checks this end to end against a digest `sha256sum` produced. With `gzip` or
`zstd` the object is compressed and its digest is not the file's.

Each manifest also records the file's path, inode, byte range, size and
mtime, the tenant, the upload backend, the time it was written, and (in a
version 0.4 manifest) the verification method planned. With a MAC keyring it is signed; with receipts
on, a signed receipt beside it names the method the store actually ran.
Neither the ledger nor the manifest records who produced the file, with
which instrument, or under which project: that metadata is yours.

## Getting files in: write, then rename

The whole-file source has no "file is finished" check: each read archives a
file as far as it has been written. A detector still writing a file when the
engine reads it is archived in pieces, [0, N) now and [N, M) later, and no
single manifest holds the finished file's digest. A file truncated after it
was read is read again from byte 0. A file changed in place is archived again
only when its first 4 KiB or the 4 KiB below the archived end changes; a
change between those pages is not seen
([ARCHITECTURE.md §7.2](../ARCHITECTURE.md#72-rotation-and-truncation-of-file-and-spool-sources)).

So **the acquisition software (or a small wrapper) must write each file
under a staging directory on the same filesystem and rename it into the
watched directory when it is complete.** A rename within one filesystem is
atomic. Writing straight to the final name, or copying across filesystems,
is not. A hidden name inside the watched directory does not help: `*` in a
`paths` pattern matches names that start with a dot.

If the instrument writes a checksum file beside each data file (`.md5`,
`.sha256`), VTOP does not read it: it records the digest of the bytes it
read, and proves the store holds those, but it does not check them against
the instrument's own value. Compare the two yourself (step 6 of the
[sign-off in the migration guide](verified-migration.md#cutover-and-sign-off)
shows how to get the manifest's digest). A check against an expected
checksum is planned.

## The profile

[`examples/science-archive/config.yaml`](../../examples/science-archive/config.yaml)
is the full config; `crates/vtop-cli/src/config_corpus.rs` and
`tests/validate_strict.rs` check that it parses, validates under `--strict`
and keeps these settings:

```yaml
compression:
  type: none
checksum:
  algorithm: sha256
manifest:
  write_version: "0.4"
  verification_receipts: true
  mac:
    active: archive-2026
    keys:
      - {id: archive-2026, file: /run/secrets/vtop-manifest-mac}
sources:
  file:
    enabled: true
    paths:
      - /srv/instrument/outbox/**/*
    whole_file: true
    delete_after_commit: false
upload:
  backend: s3_native
  bucket: science-archive
  create_bucket: false
  require_strong_verification: true
  require_object_versioning: true
  multipart_threshold_bytes: 134217728
  object_lock:
    mode: governance
    retain_days: 3650
    legal_hold: true
  server_side_encryption:
    mode: sse-kms
    kms_key_id: arn:aws:kms:us-east-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab
    bucket_key: true
```

The settings shared with a migration (whole files, no compression, SHA-256,
versioning, MAC, receipts, the multipart threshold) are explained in
[Verified migration](verified-migration.md#the-profile), and so is the
choice between one PUT verified by the store's checksum and resumable parts
verified by reading back ([multipart threshold](verified-migration.md#one-put-or-resumable-parts)).
Read [Size and memory](verified-migration.md#size-and-memory) before raising
`batching.max_bytes`: it is the largest file the profile can archive
(100 MiB by default), each file is held in memory whole, and a larger one is
refused on every pass. Instrument files of many GB do not fit this profile
today; streaming whole files is planned, not in v0.13.0.

### Object Lock and legal hold

`object_lock` writes every object, manifest and receipt under a retention
lock, and the engine refuses to commit a file whose stored object or
manifest does not carry the retention and the legal hold it asked for. The
bucket must be created with Object Lock, and the engine's identity needs the
permissions in [S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md).

- `governance` can be shortened or removed by a principal with
  `s3:BypassGovernanceRetention`; `compliance` cannot be, by anyone, until
  the date passes. Choose `compliance` only once you are sure of the period:
  an object written by mistake stays, and is paid for, until then.
- `retain_days` is 1 to 3650, counted from each write. A data management
  plan with a longer horizon needs one of two things outside VTOP: the legal
  hold, which has no end date and stays until someone with
  `s3:PutObjectLegalHold` removes it, or extending each object's retention
  date later with the store's own `PutObjectRetention` (S3 allows a
  retention date to be extended). No VTOP command extends retention.
- `vtopctl scrub --check-retention` reports a retention date that has passed
  as `elapsed`, which is not a finding. It checks the retention mode and
  date, **not the legal hold**: a legal hold removed after the commit is not
  reported. Audit legal holds with the store's own tools (an S3 Inventory
  report lists the Object Lock legal hold status of each object).

### Encryption with a named KMS key

With `server_side_encryption.mode: sse-kms` and a `kms_key_id`, every write
asks the store to encrypt with that key, and a file whose stored object the
store does not report as encrypted with it (by key id or key ARN) fails
verification and is replayed, not committed
([reference](../configure/reference.md#uploadserver_side_encryption)). For
restricted data (human-subjects data, embargoed observations) this gives
encryption at rest under a key your institution controls; access control is
the key policy and the bucket policy, which are yours. SSE-C and client-side
encryption are not supported.

## Fixity checks on a schedule, and a fixity log

The engine checks each file once, before it commits it. After that,
`vtopctl scrub` checks each committed object against its signed manifest,
and `vtopctl audit-coverage` checks that no committed range is missing
([Scrub and coverage audit](scrub-and-audit.md)). Neither runs inside the
engine: schedule them.

**What the scrub compares depends on how the object was verified.** It
judges each object the way the engine did (`verify_object` in
`crates/vtop-upload/src/s3_native.rs`). With this profile every object is a
single PUT with SHA-256, so the scrub asks the store for the object's size,
encryption and the SHA-256 the store recorded when it was written (a HEAD
with checksum mode), and compares that with the manifest. **It does not read
the bytes again.** That finds an object that is gone, replaced at its key by
other content, or changed in size, and a manifest that was altered; it relies
on the store itself to keep the bytes matching the checksum it recorded. An
object with no store checksum (a multipart upload, or `checksum.algorithm:
blake3`) is read back in full and hashed.

When your plan asks for the stored bytes to be re-read and re-hashed:

- `vtopctl verify-manifest --manifest <uri>` downloads the object and hashes
  it, for one file at a time (the sign-off step in the
  [migration guide](verified-migration.md#cutover-and-sign-off) shows how to
  find the manifest's URI);
- S3 Batch Operations can compute checksums of stored objects from their
  bytes at rest ([S3 object integrity at rest](https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-at-rest.html)),
  to compare with the manifests' digests;
- or set `upload.multipart_threshold_bytes` low enough that every object is
  a multipart upload, so the scrub reads each one back, at the cost of the
  egress below.

A schedule that walks the whole archive about once a month and keeps every
result as a dated log. Start it after the engine's first start: before that
there is no SQLite ledger, and both checks exit 1.

```bash
#!/bin/sh
# /usr/local/bin/vtop-fixity: one slice of the archive per run. Both checks
# run; the job fails if either finds a problem.
day=$(date -u +%Y-%m-%dT%H%M%SZ)
vtopctl scrub --config /etc/vtop/science-archive.yaml \
  --digest-dir /var/lib/vtop/ledger-digests \
  --cursor-file /var/lib/vtop/scrub.cursor --limit 2000 \
  --check-retention --require-receipts \
  --max-bytes-per-sec 20000000 \
  --metrics-file /var/lib/node_exporter/textfile/vtop_scrub.prom --json \
  > "/var/log/vtop/fixity/scrub-$day.json"
scrub=$?
vtopctl audit-coverage --config /etc/vtop/science-archive.yaml \
  --digest-dir /var/lib/vtop/ledger-digests --check-storage \
  > "/var/log/vtop/fixity/coverage-$day.txt"
coverage=$?
[ "$scrub" -eq 0 ] && [ "$coverage" -eq 0 ]
```

```text
0 2 * * * /usr/local/bin/vtop-fixity
```

Size `--limit` from your archive: the number of committed files divided by
the number of runs in the pass you want (here, daily runs and a 30-day pass:
2,000 a run covers 60,000 files). For a single-PUT SHA-256 object a check
costs a HEAD and the manifest's GET; for an object that is read back it also
costs a GET of the whole object and its bytes in egress, which on a large
archive in another region is the dominant cost. `--max-bytes-per-sec` (by
recorded size) keeps a run off the link at busy times. `--sample N --seed S`
checks a random sample instead, between full passes.

Each run's JSON is the fixity log: which batches were checked, when, and the
result of each (`ok`, `missing`, `mismatched`, `unauthenticated`,
`unreadable`). Keep the files somewhere other than the archive bucket, and
for as long as the data. The scrub exits non-zero on any finding, so the cron
job fails visibly, and `vtop_scrub_last_finding_timestamp_seconds` in the
metrics file is the series to alert on
([alerting](scrub-and-audit.md#alert-on-the-results)).

The scrub **detects** damage and repairs nothing. Repair needs a second good
copy: the source, if it still holds the file, or a replica
([Disaster recovery](disaster-recovery.md)). Detection without a second copy
only tells you what was lost.

## A second copy and its audit

VTOP writes one copy. A second, geographically separate copy is the store's
replication (S3 Cross-Region Replication, MinIO bucket replication). AWS
documents that replicas keep the source object's metadata, including its
version ID ([S3 replication](https://docs.aws.amazon.com/AmazonS3/latest/userguide/replication.html)).
Object Lock retention and encryption reach the replica only as the
replication rule is configured to carry them.

Can the scrub and the coverage audit check the replica? From the code:

- Both commands read the ledger and take each object's location from the
  `s3://<bucket>/<key>` URI recorded there, not from `upload.bucket`; the
  scrub reads each manifest at the version id the ledger pinned, and refuses
  a manifest whose object and manifest URIs do not match the ledger row.
  Only `upload.endpoint_url`, `upload.region` and the credentials decide
  which store is asked.
- So they can check a replica **that is reachable under the same bucket
  name** at another endpoint, and that keeps the version ids. Run them with
  a copy of the config that changes `upload.endpoint_url` and
  `upload.region` (and nothing that writes):

  ```bash
  vtopctl audit-coverage --config /etc/vtop/science-archive-replica.yaml \
    --digest-dir /var/lib/vtop/ledger-digests --check-storage
  vtopctl scrub --config /etc/vtop/science-archive-replica.yaml \
    --digest-dir /var/lib/vtop/ledger-digests --require-receipts --json \
    > "/var/log/vtop/fixity/replica-scrub-$(date -u +%Y-%m-%d).json"
  ```

  The [region-lost drill](disaster-recovery.md#a-region-is-lost) does
  exactly this against a MinIO replica, with the primary's ledger restored
  from a backup, and both pass (`scripts/dr-drill/region-lost.sh`).
- **On AWS this does not work**: bucket names are global, so a replica is
  always a bucket with another name, and the ledger and the signed
  manifests name the primary bucket. Pointing the config at the replica's
  bucket changes nothing the scrub reads. There is no VTOP command that
  audits a replica under another bucket name today; audit it with the
  store's own tools (S3 Batch Operations can compute checksums of objects at
  rest, and S3 Inventory lists them), against the digests in the manifests.

Use a read-only identity for these runs: neither command writes, and a
replica should be writable only by the replication.

## How this maps to preservation standards

VTOP **supports** some of the practices these frameworks describe, at the
bit level. It is not certified against any of them, and using it does not
make an archive compliant: each framework is about an organisation's whole
programme, and most of it is the operator's.

### NDSA Levels of Digital Preservation

Mapped to the version 1 matrix
([NDSA, 2013](https://www.digitalpreservation.gov/documents/NDSA_Levels_Archiving_2013.pdf));
later versions exist ([NDSA Levels](https://ndsa.org/publications/levels-of-digital-preservation/))
and an assessment should use the current one.

| NDSA v1 activity | What VTOP supports | What stays with you |
|---|---|---|
| Fixity, level 1: check fixity on ingest if provided, create it if not | Creates a SHA-256 for each file it reads and proves the store holds those bytes before it commits. | Comparing against a checksum the instrument provided (VTOP does not read it). |
| Fixity, level 2: check fixity on all ingests | Every file, every time: there is no unverified commit (`require_strong_verification: true`). | |
| Fixity, level 3: check at fixed intervals, keep fixity logs, supply an audit on demand, detect corrupt data | `vtopctl scrub` on a schedule, its JSON per run as the log, its findings and metrics as detection; `audit-coverage` for missing ranges. For single-PUT objects the scrub compares the store's recorded SHA-256, not a re-read of the bytes ([above](#fixity-checks-on-a-schedule-and-a-fixity-log)). | The schedule, keeping the logs, producing the audit, and any re-read of the bytes your plan requires. |
| Fixity, level 4: check in response to events, replace or repair corrupted data, no one person with write access to all copies | A scrub can be run after any event. Object Lock limits who can delete or overwrite. | Repair (the scrub repairs nothing), the second copy, and the access policy on each copy. |
| Storage, levels 1 to 4: two or three copies, in places with different disaster threats | One copy, verified. | Replication, and auditing the replica ([above](#a-second-copy-and-its-audit)). |
| Information security, level 3: logs of who did what, deletions included | The engine's audit trail records the state-changing commands run against it ([Auditing](auditing.md)). | The store's access logs and the key policy's logs. |
| Metadata, levels 1 to 4 | Path, inode, size, mtime and digest of each file, in a signed manifest. | Inventory, descriptive and preservation metadata. |

### OAIS (ISO 14721, CCSDS 650.0-M-3)

In the [OAIS reference model](https://ccsds.org/Pubs/650x0m3.pdf), Fixity
Information "documents the mechanisms that ensure that the Content Data
Object has not been altered in an undocumented manner", and is one part of
the Preservation Description Information with Reference, Provenance,
Context and Access Rights Information.

- **Fixity Information**: the manifest's SHA-256 and the verification method
  in the manifest and the receipt; the scrub's results over time.
- **Provenance Information**, for the transfer step only: the manifest's
  source path, inode, byte range and mtime, the upload backend and
  the time; and the engine's audit trail. Not how the data was produced.
- **Archival Storage**: VTOP is an ingest-and-verify step in front of it;
  the store holds the data.
- Reference, Context and Access Rights Information, Data Management, Access
  and Preservation Planning are not VTOP's.

### FAIR

The [FAIR principles](https://www.gofair.foundation/fair-principles/) are
about identifiers, metadata, access protocols and licences. VTOP provides
none of these: it mints no identifier, stores no descriptive metadata and
serves no data. What it adds is evidence that the bytes a FAIR record points
to are the bytes that were produced, which supports reuse (R1.2, detailed
provenance) for the transfer step only.

### BagIt (RFC 8493)

VTOP does not write bags. The manifests hold, for every file, the SHA-256
that a BagIt `manifest-sha256.txt` lists ([RFC 8493](https://www.rfc-editor.org/rfc/rfc8493)),
so a bag can be built from them; an export command is planned. Until then, a
restored set of files can be checked with `sha256sum -c` against a list you
build from the manifests.

## Text for a data management plan

Adapt this to what you actually deploy, and keep the claims to what you run:

> Raw data files are transferred from the acquisition systems to
> [institution] object storage by VTOP Engine. Each file is renamed into a
> transfer directory only when complete. For each file, VTOP records a
> SHA-256 checksum in a signed manifest and confirms that the stored copy
> matches it before the transfer counts as complete; files are kept on the
> acquisition side until then. Stored files are retained under S3 Object
> Lock ([governance or compliance] mode, [N] years, with a legal hold) and
> encrypted with an institution-managed KMS key. A fixity check of every
> stored file runs at least every [30 days]; each run's results are kept as a
> dated log for the life of the data and are available for audit. A second
> copy is kept in [region or site] by the storage service's replication and
> audited [how]. Descriptive metadata and persistent identifiers are managed
> in [repository].

## Limits

| Limit | What to do |
|---|---|
| Files larger than `batching.max_bytes` (100 MiB by default) are refused; each file is held in memory whole. | Size as in [Size and memory](verified-migration.md#size-and-memory). Streaming whole files is planned, not in v0.13.0. |
| No "file is finished" check. | Write, then rename into the watched directory. A settled-file gate is planned. |
| No check against an instrument-supplied checksum. | Compare yourself; an expected-checksum check is planned. |
| No BagIt or RO-Crate export. | Build them from the manifests; `vtopctl export` and `bag-verify` are planned. Files come back under their original paths with [a script](restore.md). |
| Retention at most 3650 days per write; the scrub does not check legal holds. | Legal hold or extending retention with the store; audit holds with S3 Inventory. |
| No audit of a replica under another bucket name (every AWS replica). | Store tools, against the manifests' digests. |
| No repair. | Keep a second copy; restore from it ([Disaster recovery](disaster-recovery.md)). |
| Empty (zero-byte) files are not archived: a whole-file read of an empty file yields no record, so it gets no object, manifest or ledger row. | List them before the transfer (`find <dir> -type f -empty`) and keep that list with the archive's records; their content is nothing, and their SHA-256 is that of empty input. |
| The scheduled scrub compares the store's recorded SHA-256 for single-PUT objects; it does not re-read their bytes. | `verify-manifest`, S3 Batch Operations checksums, or multipart uploads (read back), as above. |
| Not measured at millions of files; one object, one manifest and one ledger row per file. | Pack many small files into one container (tar, zip) before the rename, if the request count matters. |
| `storage_class` cannot be set; whether the scrub reads an object moved to an archive class that needs a restore is not tested. | Transition with a lifecycle rule only to classes you can still read, or accept that the scrub cannot check them. `upload.storage_class` is planned. |

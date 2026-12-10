# Retention, disposition and erasure

A design note for the people who decide how long the archive keeps what, and
what happens at the end: a records manager, a data protection officer, the
operator who carries it out. It says what VTOP does, what it does not, and
how to build a retention schedule, disposal and erasure around it with the
store's own features. It is not legal advice.

The settings are those of the [regulated deployment profile](regulated-deployment.md);
the rules they support are in the [compliance control mapping](../reference/compliance-mapping.md).

## What VTOP does and does not do

VTOP keeps what it writes for the period it is told, and proves it:
`upload.object_lock` writes each object, manifest and receipt under an
Object Lock retention of `retain_days`, and a batch whose stored retention
is missing or shorter is not committed ([S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md)).

It does not:

- classify records, or map a class of record to a retention period;
- give different streams different retention periods within one engine;
- expire, delete or dispose of anything in the archive, or record a
  disposal;
- place, release or record a legal hold on objects already written, or
  extend their retention;
- redact or remove personal data from what it archives.

The store does the expiry, holds and deletion; the operator decides them.
Hold and extension commands are planned for v0.13
([Roadmap](../ROADMAP.md#planned-for-v013)).

## A retention schedule

A schedule lists each class of record, how long it is kept, and the rule
that sets the period. Some periods those rules name: six years for FINRA
4511 and SEC 17a-4(b) records, five years under CFTC 1.31, twelve months of
audit log history under PCI DSS 10.5.1, six years for HIPAA documentation
under 164.316(b)(2)(i). What applies to which records is the firm's
decision.

**One engine per retention period.** `retain_days` is one value for
everything an engine writes, and the retention the engine sets on an object
replaces the bucket default for that object (they are not combined). So
several buckets with different default retentions do not give several
periods while `upload.object_lock` is set: every object would carry the
engine's `retain_days`. Give each period its own engine:

| Class | Engine config | `retain_days` | Bucket | Sources |
|---|---|---|---|---|
| Books and records, 6 years | `/etc/vtop/records-6y/config.yaml` | 2193 | its own, with a 2193-day default | the topics or paths of that class only |
| Cardholder-environment audit logs, 12 months | `/etc/vtop/pci-12m/config.yaml` | 367 | its own, with a 367-day default | |
| Operational logs, 90 days | `/etc/vtop/ops-90d/config.yaml` | 91 | its own | |

Each engine has its own config, ledger (`engine.state_store`), work
directory, digest directory and bucket, and reads only its class's sources:
for Kafka, its own `consumer_group` and a `topic_include_regex` that matches
only that class's topics. A source read by two engines is archived twice,
once under each period. Each period in the table carries one extra day for
clock error ([Clocks](#clocks-retain-until-is-the-engines-clock)).

**Per-class buckets without the profile.** The `{retention_class}`
placeholder works in `upload.bucket`, so one engine can route each stream
to the bucket its `retention_class` names (every stream must then set one in
`streams.yaml`, or the placeholder resolves to nothing):

```yaml
upload:
  bucket: "archive-{retention_class}"
```

With `upload.object_lock` **unset**, the engine sends no retention, and S3
applies each bucket's own default retention to every object written there.
That gives per-class periods from one engine, but the engine then checks
nothing: no bucket check at startup, no retention read back before commit,
and `vtopctl scrub --check-retention` is refused. The store still enforces
each bucket's default. Prefer one engine per period where the check matters.

## Legal hold today

A legal hold keeps an object version from being deleted until the hold is
removed, whatever its retention. `upload.object_lock.legal_hold: true` holds
every object the engine writes from then on, which is rarely what a
litigation hold needs. For records already archived, use the store's tools
under the records officer's role
([Identities](regulated-deployment.md#identities)):

1. **Select.** Objects, manifests and receipts of a batch share one key
   prefix, made from `partitioning.template` (by default tenant, source,
   format, year, month, day and hour; the date is the engine's seal time).
   List every version under the prefixes in scope:
   `aws s3api list-object-versions --bucket B --prefix "tenant=T/source=S/format=F/year=2026/month=11/"`.
   `vtopctl --json list-batches --config C` lists committed batches with
   their object URIs, if you select by source.
2. **Place the hold** on each version:
   `aws s3api put-object-legal-hold --bucket B --key K --version-id V --legal-hold Status=ON`,
   or, for many objects, an S3 Batch Operations job with the
   *Object Lock legal hold* operation over a manifest of bucket, key and
   version id.
3. **Record it.** VTOP's audit trail does not see the hold. CloudTrail data
   events record each `PutObjectLegalHold`; keep the hold's reference, its
   scope, who asked and the job report with the matter's file.
4. **Late writes.** A batch written under a held prefix after the hold was
   placed (a late record, a replay) is not held. Hold a period after it has
   closed, and list the prefix again before you rely on it.
5. **Release** with `Status=OFF` the same way, when counsel says so.

A retention can be **extended** the same way, with `put-object-retention` or
the Batch Operations *Object Lock retention* operation and a later date. A
compliance-mode retention can be extended and never shortened.

## Disposition at the end of retention

When `retain_until` passes, an object can be deleted, but nothing deletes
it. Disposal is a lifecycle rule on the bucket, and its evidence comes from
the store and from the ledger.

**The lifecycle rule.** In a versioned bucket, a lifecycle `Expiration`
adds a delete marker over the current version, and does so even while the
version is locked; `NoncurrentVersionExpiration` then deletes the version
permanently, but not while it is locked or held. So:

- set `Expiration` **after** `retain_days`, never before it: a delete marker
  over a record still in retention hides it, and the scrub reports its batch
  `missing`;
- let `NoncurrentVersionExpiration` do the permanent deletion a day later;
- abort incomplete multipart uploads on a window longer than
  `upload.multipart_abandon_after_secs` (a day by default).

For the six-year engine (`retain_days: 2193`):

```json
{
  "Rules": [{
    "ID": "dispose-after-retention",
    "Status": "Enabled",
    "Filter": {"Prefix": ""},
    "Expiration": {"Days": 2194},
    "NoncurrentVersionExpiration": {"NoncurrentDays": 1},
    "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}
  }]
}
```

```bash
aws s3api put-bucket-lifecycle-configuration --bucket example-telemetry-archive-6y \
  --lifecycle-configuration file://dispose-after-retention.json
```

Lifecycle days are counted from the object's creation by the store's clock;
`retain_until` is counted from the write by the engine's. The extra day
covers the difference. A prefix under a legal hold that outlasts its
retention keeps its data (the hold blocks the permanent delete), but the
`Expiration` still adds delete markers: exclude held prefixes from the rule,
or disable it, while a hold is in place.

**Keep the scrub in step.** The scrub reads every committed batch in the
ledger and in the prune digests of its `--digest-dir`, and it has no notion
of a disposed batch: once lifecycle removes a batch's objects, it reports
the batch `missing`, a finding. Before the lifecycle rule reaches a period,
move that period's rows out of the scrub's view with `vtopctl prune-ledger`,
writing their digest to a directory the scheduled scrub and coverage audit
are **not** given:

```bash
# Daily, a day before the lifecycle rule's Expiration (2194 - 1 days).
vtopctl prune-ledger --config /etc/vtop/config.yaml \
  --older-than-days 2193 --digest-dir /var/lib/vtop/disposed-digests
```

`--limit` (500 by default) caps the rows deleted per run: run it until it
deletes nothing. The newest committed row of each source path (and, for
Kafka, of each partition) is never pruned, because the engine resumes from
it; for a source that stopped writing years ago, that one batch is reported
`missing` once its objects expire. Recognise it by its date.

**Disposal evidence.** Keep together, for as long as your schedule says:

- the lifecycle configuration, and its history (CloudTrail management
  events record `PutBucketLifecycleConfiguration`);
- the store's record of each expiration: S3 server access logs record
  `S3.EXPIRE.OBJECT` and `S3.CREATE.DELETEMARKER`, and the CloudTrail guide
  lists lifecycle events (`ExpireObject`, `CreateDeleteMarker`) among S3
  data events. Check which your account receives; the S3 guide says
  lifecycle actions are not in CloudTrail object-level logging and that
  access logs are best effort;
- the digest files in the disposal directory: each lists the ledger rows of
  the disposed batches, with a SHA-256 trailer that catches a truncated or
  edited file (it is not a signature);
- the `ledger.prune` audit records `prune-ledger` writes, an attempt and an
  outcome naming the digest file and the rows deleted
  ([Auditing](auditing.md#what-is-recorded)).

## Personal data, erasure and retention

GDPR Article 17 gives a right to erasure, with exceptions where processing
is needed to comply with a legal obligation (17(3)(b)) or for legal claims
(17(3)(e)). Article 5(1)(e) limits storage to what the purpose needs. An
Object Lock archive cannot honour an erasure request for a record still in
retention: in compliance mode nobody can delete it before its date. So the
decisions belong before the write:

- **Keep personal data out where you can.** Redact or pseudonymise upstream,
  before records reach Kafka, the files or the spool. VTOP archives what it
  reads and does not transform it.
- **Separate what must be kept from what need not be.** Streams that carry
  personal data and are kept under a legal obligation go to their own engine
  and bucket, with the period that obligation sets; everything else gets the
  shortest period that serves its purpose.
- **Write down the basis.** For each class, the obligation that justifies
  keeping it, and who decided. A request for erasure is then answered by
  that record, and the data is disposed of at the end of the period as
  above.
- **Tenants.** A tenant whose data may have to go as a whole (a customer who
  leaves) is easiest to handle with its own engine, bucket and KMS key.

**Crypto-shredding and its limits.** Destroying the KMS key makes every
object encrypted under it unreadable ([Security model §7.1](../SECURITY_MODEL.md#71-encryption-at-rest-uploadserver_side_encryption)).
It is sometimes proposed as erasure for immutable storage. Before relying on
it:

- **The unit is the key.** An engine encrypts everything it writes under one
  `kms_key_id`, so destroying it makes unreadable everything that engine
  wrote under it, not one person's records. Per-person keys are not possible.
- **The ciphertext stays.** Locked objects remain in the bucket, and are
  billed, until their retention ends. The scrub can no longer read them and
  reports them as findings from then on.
- **Copies.** Replicas are encrypted under the destination region's key,
  which must be destroyed too; copies elsewhere (the SIEM, exports, backups)
  are not affected.
- **It is final.** AWS KMS deletes a key only after a waiting period of 7 to
  30 days, and nothing encrypted under it can be read again.
- **It is not settled law.** We found no regulator guidance that accepts
  crypto-shredding as erasure; the European Data Protection Board has said
  it may issue guidance on erasure in backups. Take legal advice.

## PCI DSS 10.5.1: a hot SIEM and a cold archive

PCI DSS 10.5.1 asks for twelve months of audit log history, the most recent
three months immediately available for analysis. VTOP is an archive, not a
search tier, so split the two:

- **Both read the same stream.** The SIEM and VTOP each consume the Kafka
  topics, under their own consumer groups. VTOP commits its offsets only
  after the object is verified; the SIEM's progress is independent of it.
- **The SIEM keeps at least three months searchable.** That is where the
  "immediately available" part is met, and where an assessor checks it.
- **VTOP keeps at least twelve months**, locked: `retain_days: 367` (a leap
  year and a day for clock error), or longer if another rule applies.
- **Kafka retention is longer than the engine's worst lag.** Records the
  broker deletes before the engine reads them are never archived; the engine
  says so (`VtopRetentionLoss`).
- **Bringing older data back.** VTOP has no command that loads archived
  records into a SIEM. Each object is a batch of one source's records in its
  format (`.cef`, `.jsonl`, ...), compressed with the codec its manifest
  names. A restore job selects the objects for the period, checks each
  manifest (`vtopctl verify-manifest`), downloads and decompresses the object,
  and feeds it to the SIEM's own file or S3 ingestion.

## Clocks: retain-until is the engine's clock

The retention date on each write is computed by the engine: the engine
host's clock at the write (at `CreateMultipartUpload` for a multipart
object) plus `retain_days`, in whole seconds rounded up
(`crates/vtop-upload/src/base.rs`, `ObjectLockPolicy::request_at`). Before
commit, the engine checks that the store kept at least the date it sent, not
that the date was right, so clock skew between the engine and the store
never fails a batch ([S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md#what-the-engine-does)).
The engine does not compare its clock with the store's and does not warn
about skew.

What a wrong clock does:

- **Behind by D:** every object is retained D less than `retain_days` from
  the true time of the write. Under a rule that counts from creation, that
  is a record released early.
- **Ahead by D:** every object is retained D longer. Under compliance mode
  that cannot be taken back.
- **Other dates:** the time partition in each object key (seal time by
  default), the receipt's `verified_at` and the audit records' times come
  from the same clock. Lifecycle rules count from the store's clock.

What bounds it on AWS: S3 refuses a signed request whose time is more than 15
minutes from its own (`RequestTimeTooSkewed`), so a larger skew stops writes
instead of mis-dating them. The engine soak saw the same with MinIO and a
clock an hour ahead: batches failed, nothing from them was committed, and
they were archived once the clock was back ([Engine soak](../SOAK_VALIDATION.md)).
Within the window, the error goes into the dates.

So:

- run NTP (chrony or systemd-timesyncd) on the engine host against an
  approved source, and alert on its offset (node_exporter's timex collector
  exports `node_timex_offset_seconds` and `node_timex_sync_status`);
- add a day to `retain_days`, as the profile does; it covers any skew the
  store accepts;
- after a clock incident, `vtopctl scrub --check-retention` reports each
  batch's stored mode; compare `retain_until` on a sample with
  `aws s3api get-object-retention` if the dates matter.

## Sources

- GDPR Article 17: <https://gdpr-info.eu/art-17-gdpr/>
- EDPB, coordinated enforcement report on the right to erasure (2025): <https://www.edpb.europa.eu/system/files/2026-02/edpb_cef-report_2025_right-to-erasure_en.pdf>
- PCI DSS v4 requirement 10, as transcribed by Microsoft (secondary; confirm with the PCI SSC): <https://learn.microsoft.com/en-us/entra/standards/pci-requirement-10>
- AWS, Object Lock considerations (lifecycle, replication): <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-managing.html>
- AWS, S3 Batch Operations legal hold: <https://docs.aws.amazon.com/AmazonS3/latest/userguide/batch-ops-legal-hold.html>; retention: <https://docs.aws.amazon.com/AmazonS3/latest/userguide/batch-ops-retention-date.html>
- AWS, S3 Lifecycle and logging: <https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-and-other-bucket-config.html>
- AWS, CloudTrail S3 data events including lifecycle events: <https://docs.aws.amazon.com/awscloudtrail/latest/userguide/logging-s3-data-events-governance.html>
- AWS, S3 request time stamps (`RequestTimeTooSkewed`): <https://docs.aws.amazon.com/AmazonS3/latest/userguide/RESTAuthentication.html>
- Why a delete marker is not removal under Object Lock: <https://repost.aws/knowledge-center/s3-object-lock-delete>

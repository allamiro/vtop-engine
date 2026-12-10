# Regulated deployment profile

A deployment of the engine for an archive that a records rule or an auditor
will examine: telemetry written once, kept for years, and shown later to be
complete and unchanged. It puts together settings that each have their own
page, and adds what lies outside the engine: the bucket, the identities, the
store's audit trail and replication.

The engine half is [`examples/regulated/config.yaml`](../../examples/regulated/config.yaml).
It is parsed and validated, with `vtopctl validate --strict`, by the
repository's tests. Which requirement each part supports, and what it does
not cover, is in the [compliance control mapping](../reference/compliance-mapping.md).
Using the profile does not make a deployment compliant with any rule.

The AWS commands and policies on this page are written from the AWS
documentation and were not run as written. The engine's side of Object Lock
was run against AWS S3 once, on v0.11.1 on 2026-11-23: an object and a
manifest written under each mode, governance and compliance (with a
four-second retention), for both checksum paths, and a multipart object
under governance, were accepted and their retention read back exactly
(`object_lock.every_write_path_lands_locked` and
`object_lock.a_multipart_object_carries_its_lock` in
[S3 compatibility](../reference/s3-compatibility.md#aws)).

## What the profile sets

| Setting | Value | Why | Page |
|---|---|---|---|
| `upload.backend` | `s3_native` | The only backend that writes under Object Lock and server-side encryption. | [Config reference](../configure/reference.md#upload) |
| `upload.object_lock` | `mode: compliance`, `retain_days: 2193` | Every object, manifest and receipt is locked for six years and a day, and a batch whose stored lock is missing, shorter or in the other mode is not committed. | [S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md) |
| `upload.require_object_versioning` | `true` | The ledger pins each manifest version; the profile requires it. | [Config reference](../configure/reference.md#upload) |
| `upload.create_bucket` | `false` | You create the bucket, with Object Lock; the profile refuses `true`. | |
| `upload.require_strong_verification` | `true` | Commit only on a digest of the stored content. | [Security model §6](../SECURITY_MODEL.md#6-integrity-verification-and-chain-of-custody) |
| `upload.server_side_encryption` | `sse-kms`, a key ARN, `bucket_key: true` | Every write encrypted under your key, and the key the store reports checked before commit. | [Security model §7.1](../SECURITY_MODEL.md#71-encryption-at-rest-uploadserver_side_encryption) |
| `upload.verify_tls` | `true` | An `http://` endpoint is refused. | |
| `manifest.write_version`, `manifest.mac` | `"0.4"`, a keyring | Manifests and the audit chain carry a keyed MAC, with key ids so the key can be rotated. | [Key rotation](manifest-key-rotation.md) |
| `manifest.verification_receipts` | `true` | A signed record, per batch, of how it was verified. | [Verification receipts](verification-receipts.md) |
| `checksum.algorithm` | `sha256` | Sent with every PUT, and compared with the checksum the store computes. | |
| `sources.kafka` | mutual TLS, `enable_auto_commit: false` | Offsets are committed only after verification. | [Kafka brokers](../install/kafka.md#mutual-tls) |
| `engine.ledger_digest_dir` | a durable directory | Prune digests are part of the evidence; the scrub and the coverage audit read them. | [Scrub and audit](scrub-and-audit.md) |

Before you copy it:

- **Compliance mode cannot be undone.** Nobody, the account root included,
  can delete a compliance-locked object version or shorten its retention
  until the date passes, and objects from failed attempts are locked too.
  Run the profile first with `mode: governance` and `retain_days: 1` on a
  scratch bucket.
- **One retention period per engine.** `retain_days` applies to everything
  the engine writes. A second period needs a second engine
  ([Retention, disposition and erasure](retention-and-disposition.md#a-retention-schedule)).
- **Every engine that writes to the bucket runs v0.10.0 or later.** Older
  engines ignore `upload.object_lock` and write unlocked objects. Every
  reader of the archive (each engine, `vtopctl scrub`, an auditor's copy)
  runs a release that reads `0.4` manifests and the keyring before the
  active key changes ([Key rotation](manifest-key-rotation.md#before-you-start)).
- **The dates come from the engine's clock.** See
  [Clocks](retention-and-disposition.md#clocks-retain-until-is-the-engines-clock).

Check the file before every deployment, and the startup lines after:

```bash
vtopctl validate --strict --config /etc/vtop/config.yaml
# At startup (abridged): "object lock enabled: mode=compliance retain_days=2193
# legal_hold=false on bucket example-telemetry-archive-6y (checked)", then a WARN
# that compliance retention cannot be shortened or removed by anyone.
```

## The bucket

Object Lock can be enabled only when a bucket is created. Create it with
Object Lock, a compliance-mode **default retention** (the floor for anything
that writes without asking for a lock), default encryption under the same
KMS key, and public access blocked:

```bash
BUCKET=example-telemetry-archive-6y REGION=eu-west-1
KEY=arn:aws:kms:eu-west-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab
aws s3api create-bucket --bucket "$BUCKET" --region "$REGION" \
  --create-bucket-configuration LocationConstraint="$REGION" \
  --object-lock-enabled-for-bucket
aws s3api put-object-lock-configuration --bucket "$BUCKET" \
  --object-lock-configuration \
  '{"ObjectLockEnabled":"Enabled","Rule":{"DefaultRetention":{"Mode":"COMPLIANCE","Days":2193}}}'
aws s3api put-bucket-encryption --bucket "$BUCKET" \
  --server-side-encryption-configuration \
  "{\"Rules\":[{\"ApplyServerSideEncryptionByDefault\":{\"SSEAlgorithm\":\"aws:kms\",\"KMSMasterKeyID\":\"$KEY\"},\"BucketKeyEnabled\":true}]}"
aws s3api put-public-access-block --bucket "$BUCKET" \
  --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
```

A bucket created with Object Lock is versioned. The retention the engine
sets on each object replaces the bucket default for that object (they are
not combined), so keep `retain_days` at least the default.

A bucket policy that refuses requests without TLS:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Sid": "DenyInsecureTransport",
    "Effect": "Deny",
    "Principal": "*",
    "Action": "s3:*",
    "Resource": ["arn:aws:s3:::example-telemetry-archive-6y",
                 "arn:aws:s3:::example-telemetry-archive-6y/*"],
    "Condition": {"Bool": {"aws:SecureTransport": "false"}}
  }]
}
```

A policy that denies `s3:PutObject` when the encryption header is absent is
often recommended. Test it with a multipart upload before relying on it:
VTOP sends the header on `CreateMultipartUpload` and not on `UploadPart`
([Security model §7.1](../SECURITY_MODEL.md#71-encryption-at-rest-uploadserver_side_encryption)),
and `UploadPart` is authorised as `s3:PutObject`. The engine already fails
any batch whose stored objects are not encrypted as asked.

## Identities

Four roles, each with only what it needs. No person uses the writer role.

| Role | Used by | Needs | Must not have |
|---|---|---|---|
| **Writer** | The engine | On the bucket: `s3:ListBucket`, `s3:ListBucketMultipartUploads`, `s3:GetBucketVersioning`, `s3:GetBucketObjectLockConfiguration`. On its objects: `s3:PutObject`, `s3:GetObject`, `s3:GetObjectVersion`, `s3:PutObjectRetention`, `s3:GetObjectRetention`, `s3:AbortMultipartUpload`, `s3:ListMultipartUploadParts`. On the KMS key: `kms:GenerateDataKey`, `kms:Decrypt`. | Any delete, `s3:BypassGovernanceRetention`, `s3:PutObjectLegalHold`, bucket configuration changes, `s3:CreateBucket` |
| **Verifier** | The scheduled scrub and coverage audit; an auditor | `s3:ListBucket`, `s3:GetObject`, `s3:GetObjectVersion`, `s3:GetObjectRetention`, `kms:Decrypt`; read access to the ledger and the digest directory | Any write to the bucket |
| **Records officer** | Legal holds and retention extensions ([today, by hand](retention-and-disposition.md#legal-hold-today)) | `s3:PutObjectLegalHold`, `s3:GetObjectLegalHold`, `s3:PutObjectRetention`, `s3:GetObjectRetention`, `s3:GetObjectVersion`; S3 Batch Operations if used | Deletes; the writer's credentials |
| **Break-glass** | Emergencies only, under two-person control and alerting | Under governance mode, `s3:BypassGovernanceRetention`; KMS key administration | Day-to-day use |

The writer's list comes from the [security model §5.1](../SECURITY_MODEL.md#51-per-backend-least-privilege),
the [Object Lock permissions](../OBJECT_LOCK_DEPLOYMENT.md#identities-and-permissions)
and the role the AWS compatibility leg runs under
([S3 compatibility matrix](s3-compatibility-matrix.md)), less that role's
deletes and legal-hold permissions. Under compliance mode a bypass changes
nothing; the break-glass role then covers the KMS key and the bucket policy.

The KMS key deserves its own guard: a key that is disabled or deleted makes
every object under it unreadable, and Object Lock does not stop that. Restrict
`kms:DisableKey` and `kms:ScheduleKeyDeletion` on the archive key to the
break-glass role (a key policy or an organization's service control policy),
and alert on both in CloudTrail. Cohasset's assessment makes the firm
responsible for keeping its AWS accounts open (closing one deletes its
buckets, locked objects included) and its encryption keys available until
the retention and legal holds have expired.

The engine's own audit trail records operator commands on the ledger. The
actor of a local command is the host login, which is not authentication, and
no command needs a second person ([Security model §10](../SECURITY_MODEL.md#10-audit-and-failure-logging)):
host access control is where separation of duties is enforced.

## CloudTrail

VTOP records what it committed, not who read or changed the bucket. That is
the store's audit trail:

- Enable **CloudTrail data events** for the bucket, writes and reads. They
  record object-level calls, including `PutObjectRetention`,
  `PutObjectLegalHold` and `GetObject` (PCI DSS 10.2.1.3 asks for access to
  audit logs to be logged).
- Keep them in a CloudTrail Lake event data store, or deliver them with a
  trail to a bucket in a separate account that the archive's writers cannot
  reach, under its own Object Lock, with **log file integrity validation**
  on. Cohasset's assessment recommends one of the two (Lake, or trails to a
  secure bucket or a SIEM) when CloudTrail is the audit system for
  17a-4(f)(3)(iii).
- Enable **server access logging** too if you need lifecycle expirations
  recorded: the S3 guide lists them there (`S3.EXPIRE.OBJECT`,
  `S3.CREATE.DELETEMARKER`); the CloudTrail guide also lists lifecycle events
  among S3 data events. Check which your account receives before relying on
  either as disposal evidence.

## Replication

17a-4(f)(2)(v) asks for a backup set or redundancy, and Cohasset's opinion on
it rests on cross-region replication. Replicate the bucket to one in another
region:

- The destination must be created with Object Lock and versioning. S3
  replicates each object's retention and legal hold with it.
- The replication role needs `s3:GetObjectRetention` and
  `s3:GetObjectLegalHold` on the source.
- SSE-KMS objects are replicated only when the replication rule selects them,
  and are encrypted under a key in the destination region that you name.

The engine verifies what it wrote to the source bucket, not the replica, and
does not check that replication is configured. Monitor replication with the
store's metrics, and see [Disaster recovery](disaster-recovery.md#a-region-is-lost)
for what a restored engine does with a replica.

## Scheduled checks

Run these under the verifier role. Each is read-only against the bucket.

```bash
# Hourly: a slice of the archive, with retention and receipts.
vtopctl scrub --config /etc/vtop/config.yaml \
  --digest-dir /var/lib/vtop/ledger-digests \
  --cursor-file /var/lib/vtop/scrub.cursor --limit 6000 \
  --check-retention --require-receipts \
  --metrics-file /var/lib/node_exporter/textfile/vtop_scrub.prom --json \
  > /var/log/vtop/scrub.json

# Daily: no holes, and every committed object present at its size.
vtopctl audit-coverage --config /etc/vtop/config.yaml --check-storage \
  --metrics-file /var/lib/node_exporter/textfile/vtop_coverage.prom

# Daily: the audit trail's chain, and its anchor kept where the engine
# cannot write (a chain cannot show rows removed from its end).
vtopctl audit verify --config /etc/vtop/config.yaml
```

Size `--limit` so a full pass completes within the window your rules allow
for detecting a change ([Scrub and audit](scrub-and-audit.md#schedule-them)).
Route the scrub and coverage alerts, and keep the JSON output and metrics
files: they are the record that the checks ran.

## Checklist

- [ ] Bucket created with Object Lock, a compliance default retention, SSE-KMS default encryption, public access blocked, TLS-only policy.
- [ ] `retain_days` at least the longest period a rule requires for this engine's records, plus a margin for clock error, and at least the bucket default.
- [ ] `vtopctl validate --strict` passes; the startup line says `mode=compliance` and `(checked)`.
- [ ] Writer, verifier, records officer and break-glass roles separate; nobody uses the writer's credentials.
- [ ] KMS key deletion and disabling restricted and alerted on.
- [ ] CloudTrail data events (read and write) for the bucket, delivered to a separate account with integrity validation or to CloudTrail Lake.
- [ ] Cross-region replication to a locked bucket, monitored.
- [ ] Scrub with `--check-retention --require-receipts`, coverage audit with `--check-storage`, and `audit verify` scheduled; their alerts routed.
- [ ] The ledger, the digest directory and the MAC keys backed up, and kept as long as the archive.
- [ ] NTP on the engine host, with its offset monitored.
- [ ] A written procedure for legal holds and for producing records, until VTOP has commands for them.
- [ ] A test of the whole profile with governance mode and a one-day retention, recorded.

## Sources

- AWS, S3 Object Lock considerations (lifecycle, replication): <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock-managing.html>
- AWS, logging S3 data events with CloudTrail: <https://docs.aws.amazon.com/awscloudtrail/latest/userguide/logging-s3-data-events-governance.html>
- AWS, CloudTrail log file integrity validation: <https://docs.aws.amazon.com/awscloudtrail/latest/userguide/cloudtrail-log-file-validation-intro.html>
- AWS, S3 Lifecycle and logging: <https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-and-other-bucket-config.html>
- Cohasset Associates, Amazon S3 compliance assessment: <https://d1.awsstatic.com/onedam/marketing-channels/website/aws/en_US/whitepapers/compliance/Amazon-S3-Compliance-Assessment-2026.pdf>

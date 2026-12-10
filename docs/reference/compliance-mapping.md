# Compliance control mapping

This page maps requirements from records and audit-logging rules to what
VTOP does, what the object store does, and what is left to the operator. It
is written for the people who assess a deployment: a records manager, a
compliance officer, an internal or external auditor.

Read it with three limits in mind:

- **VTOP is not certified or assessed against any of these rules, and this
  page does not say that a deployment complies with them.** It says which
  requirement a VTOP feature supports, and what else has to be true. Whether
  a deployment meets a rule is decided by the firm, its auditors and its
  regulators.
- **The store's assessment is the store's.** Cohasset Associates assessed
  Amazon S3 with Object Lock against SEC 17a-4(f), FINRA 4511(c) and CFTC
  1.31, under conditions its report lists. That assessment covers S3, not
  VTOP and not any other S3-compatible store. VTOP is a writer that asks S3
  for those conditions on every write and refuses to commit a batch when
  they were not applied.
- **This is not legal advice.** The requirement column paraphrases the rule;
  the sources at the end are the text to rely on. Two of them were read
  through secondary sources, as marked.

The deployment this page assumes is the
[regulated deployment profile](../operate/regulated-deployment.md): `s3_native`
on AWS S3, `upload.object_lock` in compliance mode, SSE-KMS under a named key,
the manifest MAC keyring, verification receipts, strong verification, and the
scheduled scrub and coverage audit. A row that depends on a setting says so.

## Who provides what

| Party | Provides |
|---|---|
| **VTOP** | A source position is committed only after the stored object and its manifest are verified (the [commit rule](../VTOP_PROTOCOL_DRAFT.md#13-commit-rule)). With the profile: each object, manifest and receipt is written under the Object Lock retention and server-side encryption it asks for, and both are read back on the exact version written before the batch may be committed ([S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md), [Security model §7.1](../SECURITY_MODEL.md#71-encryption-at-rest-uploadserver_side_encryption)). Manifests bind each object's SHA-256 to the source range it covers and carry a keyed MAC. A hash-chained audit trail of operator commands. Read-only checks that re-verify the archive later. |
| **The store (AWS S3)** | Write-once storage: a locked object version cannot be deleted or have its retention shortened until its date passes (in compliance mode, by nobody). Versioning, legal hold, encryption with KMS keys, replication, lifecycle rules, and its own audit trail (CloudTrail data events, server access logs). Its clock, its durability and its availability. |
| **The operator** | Deciding which records must be kept and for how long, and by which rule. Creating the bucket with Object Lock and a default retention; the IAM split; the KMS key policy; CloudTrail; replication; lifecycle rules for disposal. Keeping the MAC keys, the ledger backup and the audit anchor. Running and reading the scheduled checks. Legal holds. Producing records to an examiner. Clocks. Everything a rule asks of the firm rather than of a system (a designated officer, an undertaking, written policies, access reviews). |

## The evidence VTOP produces

Every check below is read-only against the bucket. All of them read the
ledger, so keep the ledger (and its prune digests) as long as the archive.

| Evidence | Command or signal | What it shows |
|---|---|---|
| Content and binding of every committed batch | `vtopctl scrub --config C --json` ([Scrub](../operate/scrub-and-audit.md#scrub)) | Each object's stored content matches its manifest, the manifest authenticates (MAC) and binds to its ledger row, and the manifest's key still holds the pinned version. Results `ok`, `missing`, `mismatched`, `unauthenticated`, `unreadable`. |
| Retention on every committed batch | `vtopctl scrub --check-retention` | Each object and manifest is under the configured Object Lock mode: `locked`, `elapsed`, or the findings `missing` and `mode_mismatch`. |
| How each batch was verified | `vtopctl scrub --require-receipts`; [Verification receipts](../operate/verification-receipts.md) | A receipt per batch, signed like the manifest, naming the verification class and the method the store ran. |
| No holes in what was archived | `vtopctl audit-coverage --check-storage` ([Coverage audit](../operate/scrub-and-audit.md#coverage-audit)) | Committed ranges tile each source; every committed object and manifest is present at its recorded size. Exits non-zero on lost data. |
| Who ran which state-changing command | `vtopctl audit list`, `vtopctl audit verify` ([Auditing](../operate/auditing.md)) | Attributed audit records; the hash chain is intact (keyed when a MAC key is configured). |
| One manifest, by hand | `vtopctl verify-manifest --config C --manifest URI` | Self-hash, MAC, and that the manifest is the one written to that key. |
| What the engine is configured to enforce | Startup log lines; `vtop_object_lock_mode`, `vtop_server_side_encryption_mode`, `vtop_verification_mode` gauges; `vtopctl validate --strict` | The lock mode, the encryption mode and the verification mode in force. |
| Failures as they happen | The shipped alerts and their [runbooks](../operate/runbooks.md) | Verification failures, lock-check failures, versioning paused, scrub findings, a scrub that has not run, records lost to Kafka retention. |

What these do not give an auditor is in [Known gaps](#known-gaps).

## SEC 17a-4(f), FINRA 4511 and CFTC 1.31

Calibration first: these rules apply to the records a broker-dealer or a
futures firm must keep. Operational telemetry is often not one of them. Where
a firm does treat a log stream as a required record, the archive is one part
of its electronic recordkeeping system, and the firm's designated officer or
third party, not the software, answers for it.

Since the 2022 amendments, 17a-4(f)(2)(i) accepts either a complete
time-stamped audit trail or non-rewriteable, non-erasable storage (WORM).
This profile is the WORM route, on S3.

| Requirement (paraphrased) | VTOP | Store | Operator |
|---|---|---|---|
| (f)(2)(i)(B) Preserve records in a non-rewriteable, non-erasable format | Writes every object, manifest and receipt under Object Lock; refuses a bucket without Object Lock; fails a batch whose stored retention is missing, shorter or in the other mode. Compliance mode is set in the profile. | Enforces the lock. Cohasset's assessment covers S3 Object Lock in compliance mode, and in governance mode with procedural controls and monitoring of anyone who holds `s3:BypassGovernanceRetention`. | Create the bucket with Object Lock and a default retention; use compliance mode; set `retain_days` to the period the rule requires (3 or 6 years under 17a-4(a)/(b), 6 under FINRA 4511, 5 under CFTC 1.31), plus a margin for clock error ([Clocks](../operate/retention-and-disposition.md#clocks-retain-until-is-the-engines-clock)). |
| Retention applied at the time of writing (a Cohasset condition) | The retention is sent with each PUT and read back before the batch commits; a batch whose objects are not locked never commits. | | Keep the bucket default retention as the floor for any other writer. |
| (f)(2)(ii) Verify automatically the completeness and accuracy of the storage process | SHA-256 sent with every PUT and compared with the store's checksum or a read-back; the manifest verified; coverage audit for completeness; scheduled scrub. | Computes and returns the checksum. | Schedule the scrub and the coverage audit and act on findings. |
| (f)(2)(iv) Download and transfer copies, in human-readable and electronic formats | Objects are ordinary S3 objects in the source's format (`.cef`, `.jsonl`, ...), compressed with the codec the manifest names. | `GetObject`. | **No VTOP export exists** ([gaps](#known-gaps)): selecting, verifying and packaging records for an examiner is the operator's procedure today. |
| (f)(2)(v) A backup set or redundancy | | S3 replication to a second bucket with Object Lock (replicas keep the source's retention). | Set up cross-region replication ([profile](../operate/regulated-deployment.md#replication)). VTOP does not check that replication is configured. |
| (f)(3)(iii) An audit system for the WORM storage | VTOP's audit trail records operator commands on the ledger, not reads or writes of the bucket. | CloudTrail data events record object-level API calls, retention and legal-hold changes. | Enable CloudTrail data events for the bucket and keep them ([profile](../operate/regulated-deployment.md#cloudtrail)). |
| Legal hold placed and released as needed (a Cohasset condition) | `upload.object_lock.legal_hold` places a hold on **every** new object; nothing places or releases one on objects already written ([gaps](#known-gaps)). | `PutObjectLegalHold`; S3 Batch Operations for many objects. | Place and release holds with the store's tools ([procedure](../operate/retention-and-disposition.md#legal-hold-today)). |
| CFTC 1.31: authenticity and reliability; produce records promptly | Manifest MAC and the scrub show the stored object is the one committed. | | Inventory of the systems needed to read the records (the VTOP release, the MAC keys, the KMS key, the ledger), and a tested way to produce them. |
| (f)(3)(v) Undertaking by a designated executive officer or third party | | | Entirely the firm's. |

## PCI DSS v4.0.1, requirement 10

Requirement wording here is from a secondary transcription; check it against
the PCI Security Standards Council's text before quoting it.

| Requirement (paraphrased) | VTOP | Store | Operator |
|---|---|---|---|
| 10.3.2 Protect audit log files from modification | Object Lock on every write, verified; manifest MAC; scrub reports changed objects (`mismatched`, `unauthenticated`). | Enforces the lock. | Compliance mode, or governance with `s3:BypassGovernanceRetention` held only by a break-glass identity. |
| 10.3.3 Back up logs promptly to a central server or media that is difficult to alter | Seals a batch when its oldest record reaches `batching.max_batch_age_seconds` (60 s in the profile) and writes it to locked storage. | | Size the engine so its lag stays low; alert on `VtopSourceLagGrowing` and `VtopNoCommits`. |
| 10.3.4 File-integrity monitoring or change detection on logs | The scheduled scrub re-verifies stored content and alerts on any finding (`VtopArchiveScrubFindings`); `VtopArchiveScrubStale` and `VtopArchiveScrubPassOverdue` alert when it stops running. | | Schedule the scrub so a full pass completes within your detection window. |
| 10.5.1 Keep 12 months of history, 3 months immediately available for analysis | 12 months or more in the locked archive. VTOP is not a search tier. | | Keep the most recent three months in the SIEM; VTOP is the long-term copy behind it ([hot and cold](../operate/retention-and-disposition.md#pci-dss-1051-a-hot-siem-and-a-cold-archive)). |
| 10.6 Time synchronisation | Retain-until dates, key dates and `verified_at` come from the engine host's clock. | The store's own clock. | NTP on the engine host, monitored ([Clocks](../operate/retention-and-disposition.md#clocks-retain-until-is-the-engines-clock)). |
| 10.7.2 Detect, alert on and respond to failures of critical security control systems, including audit logging | Fails closed: a batch that is not locked, encrypted or verified does not commit, and is alerted on (`VtopVerificationFailures`, `VtopObjectLockCheckFailed`, `VtopObjectLockFallback`, `VtopBucketVersioningPaused`). Records lost to Kafka retention before the engine read them are alerted on (`VtopRetentionLoss`). | | Route the alerts; follow the runbooks; record each failure. |
| 10.2.1.3 Log access to audit logs | Not covered: reads of the archive (scrub, `verify-manifest`, a download) are not in VTOP's audit trail. | CloudTrail data events record `GetObject`. | Enable read data events for the bucket. |

## HIPAA Security Rule

| Requirement (paraphrased) | VTOP | Store | Operator |
|---|---|---|---|
| 164.312(b) Audit controls: record and examine activity in systems that contain ePHI | Archives the activity logs the operator sends it, and keeps them verifiable. It does not decide what is logged. | | Choose the sources; review the logs. |
| 164.312(c)(1), (c)(2) Integrity; a mechanism to authenticate ePHI | SHA-256 per object, verified before commit and by the scrub; manifest MAC. Applies to ePHI only where logs contain it. | | Keep ePHI out of logs where possible. |
| 164.312(a)(2)(iv), (e)(2)(ii) Encryption (addressable) | SSE-KMS on every write, verified before commit; TLS to S3 (`verify_tls: true` refuses `http://`) and to Kafka (mutual TLS in the profile). | Encrypts at rest with the KMS key. | KMS key policy; who may decrypt. |
| 164.316(b)(2)(i) Keep required documentation for six years | Object Lock retention, one value per engine. | | Decide what is "documentation". 164.312(b) itself sets no log retention period. |

## SOX IT general controls

SOX sets no log retention period for the registrant. Section 802 concerns
destroying or falsifying financial and audit records, and auditors keep
their own workpapers for seven years (PCAOB AS 1215). ITGC evidence is kept
for the period the company's policy and its auditor agree.

| Control area | VTOP | Operator |
|---|---|---|
| Change and access logs are complete and unaltered | Commit rule; coverage audit; Object Lock; scrub. | Decide which systems' logs are in scope and route them to VTOP. |
| Changes to the archive system itself are attributable | Audit records for `prune-ledger`, `replay`, `migrate` and the cluster commands; the destructive ledger commands refuse to run when their record cannot be written. | Restrict who may run them. |
| Segregation of duties | Not provided: a local command's actor is the host login, not an authenticated identity, and no command needs a second person ([Security model §10](../SECURITY_MODEL.md#10-audit-and-failure-logging)). | The IAM split in the [profile](../operate/regulated-deployment.md#identities), host access control, and a review of who holds which role. |

## ISO/IEC 27001:2022 Annex A

Control wording is from summaries; the standard itself is paywalled.

| Control | VTOP | Operator |
|---|---|---|
| A.8.15 Logging: produce, store, protect and analyse logs | Store and protect: verified, locked, encrypted archive; tamper evidence ([Tamper evidence](tamper-evidence.md)). Producing and analysing logs are outside VTOP. | Logging policy; analysis in the SIEM. |
| A.8.17 Clock synchronisation | Depends on the host clock; does not check it ([Clocks](../operate/retention-and-disposition.md#clocks-retain-until-is-the-engines-clock)). | NTP to an approved source, monitored. |
| A.5.33 Protection of records | Object Lock, MAC, scrub. | Records schedule; [disposition](../operate/retention-and-disposition.md#disposition-at-the-end-of-retention). |
| A.8.10 Information deletion | No deletion function; disposal is the store's lifecycle rule. | Lifecycle rules and disposal evidence. |

## NIST SP 800-53 Rev. 5, audit and accountability

| Control | VTOP | Store | Operator |
|---|---|---|---|
| AU-9 Protection of audit information | Locked, encrypted, verified archive; hash-chained audit trail. | Lock and encryption enforcement. | Access control to the bucket, the ledger and the keys. |
| AU-9(2) Store on a separate physical system | The archive is in the object store, apart from the systems that produced the logs. | | Use an account or region apart from the source systems. |
| AU-9(3) Cryptographic protection | Partly: a keyed BLAKE3 MAC on each manifest and on the audit chain. The control names signed hashes with **asymmetric** cryptography; VTOP's MAC is symmetric, so anyone who can verify can also forge. | | Hold the MAC keys apart from the bucket's writers. |
| AU-9(4) Access by a subset of privileged users | | IAM. | The IAM split; no human holds the writer role. |
| AU-9(5) Dual authorization for movement or deletion | Not provided by VTOP. Compliance mode removes deletion before the date for everyone. | | Dual control for KMS key deletion and bucket policy changes. |
| AU-9(6) Read-only access | The scrub and the coverage audit need read access to the bucket only. | IAM. | Give auditors read-only roles. |
| AU-10 Non-repudiation | **Not provided.** A MAC proves a key holder wrote a manifest, not which one; there are no public-key signatures ([gaps](#known-gaps)). | | |
| AU-11 Audit record retention | Object Lock retention, verified on each write; one value per engine. | Holds the lock. | Set the period from the records policy. |
| AU-11(1) Long-term retrieval capability | The [compatibility policy](compatibility.md) commits every release to read every manifest and receipt version an earlier release wrote. | | Keep a VTOP release, the MAC keys and the KMS key for as long as the records. |
| AU-5 Response to audit logging process failures | Fails closed and alerts (see PCI 10.7.2 above). | | Act on the alerts. |
| AU-8 Time stamps | From the engine host's clock. | | NTP, monitored. |

## Known gaps

These are the things an auditor or a litigation team will ask for that VTOP
does not do today. Each is planned for v0.13 ([Roadmap](../ROADMAP.md#planned-for-v013)).
Until then, the workaround is given.

| Gap | What it means | Until then |
|---|---|---|
| **No legal hold or retention extension on objects already written.** | `upload.object_lock.legal_hold` is a write-time setting: it holds every new object or none. Nothing in VTOP places, releases or records a hold on an archive that exists, or extends a retention. | The store's tools: `PutObjectLegalHold` and `PutObjectRetention`, or S3 Batch Operations for many objects, run under a separate identity and recorded by CloudTrail ([procedure](../operate/retention-and-disposition.md#legal-hold-today)). |
| **One retention value per engine.** | `retain_days` applies to everything an engine writes, and the engine's per-object retention replaces the bucket default, so per-class buckets with different defaults do not give per-class periods while the profile is on. | One engine per retention class, each with its own config, bucket and sources ([retention schedule](../operate/retention-and-disposition.md#a-retention-schedule)). |
| **A MAC, not a public signature.** | Verifying a manifest or receipt needs the secret key, so an auditor who can verify can also forge. No non-repudiation (AU-10), and a bucket-only auditor cannot prove that nothing is missing for a period without the engine's ledger. Truncating the end of the audit trail is not caught by the chain alone. | Let the auditor watch or rerun the scrub, knowing that the keys it needs could also sign; keep the row count and last link `audit verify` prints outside the engine's reach ([Auditing](../operate/auditing.md#tamper-evidence)). |
| **No auditor export or report.** | The evidence above is separate outputs. Nothing selects records for a period, verifies them and packages them with a chain-of-custody record, and the read-side checks are not themselves audited. | Run the checks above, keep their JSON output and metrics files, and copy objects with the store's tools. |

Also not provided, and not planned for v0.13: dual authorization for the
destructive ledger commands, event-based retention, and Object Lock on any
backend other than `s3_native`. Stores other than AWS S3 have their own
vendors' assessments or none; using one for a regulated archive is the
operator's judgement ([S3 compatibility](s3-compatibility.md)).

## Sources

Regulators and standards:

- SEC 17 CFR 240.17a-4: <https://www.ecfr.gov/current/title-17/part-240/section-240.17a-4>
- SEC release 34-96034 (2022 amendments): <https://www.sec.gov/rules/final/2022/34-96034.pdf>
- FINRA Rule 4511: <https://www.finra.org/rules-guidance/rulebooks/finra-rules/4511>
- CFTC 17 CFR 1.31: <https://www.ecfr.gov/current/title-17/part-1/section-1.31>
- HIPAA 45 CFR 164.312: <https://www.ecfr.gov/current/title-45/part-164/section-164.312>; 164.316: <https://www.ecfr.gov/current/title-45/part-164/section-164.316>
- PCAOB AS 1215: <https://pcaobus.org/oversight/standards/auditing-standards/details/AS1215>
- NIST SP 800-53 Rev. 5: <https://nvlpubs.nist.gov/nistpubs/SpecialPublications/NIST.SP.800-53r5.pdf>
- PCI DSS v4 requirement 10, as transcribed by Microsoft (secondary; confirm with the PCI SSC): <https://learn.microsoft.com/en-us/entra/standards/pci-requirement-10>
- ISO/IEC 27001:2022 A.8.15, summary (secondary): <https://www.isms.online/iso-27001/annex-a-2022/8-15-logging-2022/>

Store and assessor:

- Cohasset Associates, Amazon S3 compliance assessment: <https://d1.awsstatic.com/onedam/marketing-channels/website/aws/en_US/whitepapers/compliance/Amazon-S3-Compliance-Assessment-2026.pdf>
- AWS, SEC Rule 17a-4(f): <https://aws.amazon.com/compliance/secrule17a-4f/>
- AWS, S3 Object Lock: <https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html>

# Pilot readiness checklist

What a site needs in place before it starts a pilot of the archive engine:
one real deployment, outside the project's lab, run for 30 days or more and
written up afterwards with the [pilot report template](pilot-report-template.md).
The pilot is the evidence for criterion G1 of the production-readiness bar
(#714, tracked in #738; its row is on the [1.0 release gate](../reference/release-gate.md)).
G1 passes when the deployment runs 30 days or more, archives at least 1 TB
of source bytes,
and ends with a clean scrub and a coverage audit with zero holes.

Go through the list with the maintainer before day 1. An item that cannot be
ticked is written down with the reason; it does not stop the pilot by
itself, but the report says what was missing.

Every component the pilot runs is labelled **preview** or **experimental**
on [Component status](../reference/component-status.md). A preview component
is meant to be used with the source data retained and a scheduled scrub, and
this checklist asks for both.

## Scope

The pilot is the **archive engine** (`vtopctl run`): one or more Kafka
topics, a directory tree or a syslog spool, archived into an S3-compatible
store, with a SQLite or PostgreSQL ledger. The native cluster plane
(`vtop-node`) and the Kafka gateway are not part of G1.

- [ ] The sources, the store and the ledger are named, and each is a real
      system the site runs, not a copy built for the pilot.
- [ ] One engine per ledger. Several engines sharing a ledger (fleet mode)
      is not built ([Several engines](../deploy/ha.md)). If the site wants to
      survive the loss of the engine's host, it uses the standby procedure
      in [Losing the engine's host](../deploy/engine-host-loss.md), with a
      PostgreSQL ledger.

## Versions

- [ ] The release is the newest patch of a minor that receives fixes
      ([Versioning and support](../SUPPORT.md)). Record `vtopctl --version`.
- [ ] The download was verified as in
      [Verify a release](../RELEASE_VERIFICATION.md): `cosign verify-blob`
      against the archive's Sigstore bundle, `gh attestation verify`, and
      `sha256sum --check --ignore-missing SHA256SUMS`. For the image,
      `cosign verify` with the identity pinned to the release workflow at the
      tag.
- [ ] The platform is one the release is built and tested for
      ([Release binaries](../install/binaries.md)).
- [ ] Kafka sources: the broker version is inside the range the Kafka matrix
      tests (the B2 row of the [release gate](../reference/release-gate.md)).
- [ ] PostgreSQL ledger: the server version is inside the range the
      PostgreSQL matrix tests (the B3 row), and `vtopctl` was built with the
      `postgres` feature. The release archives are not; see
      [Install](../install/index.md).
- [ ] The object store's verification method and Object Lock behaviour are
      known from [S3 compatibility](../reference/s3-compatibility.md). A store
      not in that table is tested before the pilot, not during it.

## Configuration

- [ ] `vtopctl validate --strict --config <config>` passes and prints no
      WARNING. Keep its output.
- [ ] `vtopctl validate --print-effective --config <config>` is saved with
      the pilot record ([Effective settings](../configure/print-effective.md)),
      secrets removed. Every later change to it is written down, because the
      report has a section for what changed.
- [ ] Strong verification is on: `upload.require_strong_verification` is not
      `false`. Once running, `vtop_verification_mode{mode="size_only"}` reads
      `0`.
- [ ] A manifest MAC key is configured (`manifest.mac`, which needs
      `manifest.write_version: "0.4"`, or `manifest_mac_key_env`), so the
      scrub can tell an unauthenticated manifest from a good one and the
      audit chain is keyed
      ([Rotate the manifest MAC key](manifest-key-rotation.md)). The key is
      stored outside the engine's host as well.
- [ ] Bucket versioning is on and `upload.require_object_versioning: true`,
      so each manifest is pinned by version.
- [ ] The engine's identity has `s3:GetObjectVersion` and
      `s3:GetBucketVersioning`. Without the first, a versioned bucket fails
      every batch when a MAC key or `upload.object_lock` is set, and without them
      it fails only at the next recovery or scrub
      ([Policies to copy](../SECURITY_MODEL.md#s3-policies-to-copy), and
      [how to check one](../SECURITY_MODEL.md#check-a-policy-that-is-in-use)).
- [ ] Decided, and written down: `upload.object_lock`
      ([S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md)),
      `manifest.verification_receipts`
      ([Verification receipts](verification-receipts.md)) and
      `upload.server_side_encryption`. Each is optional; the report states
      which were on.
- [ ] Kafka sources: `sources.kafka.security_protocol` is `ssl` or
      `sasl_ssl` unless the broker is on loopback.
- [ ] File sources: `sources.file.delete_after_commit` stays `false` for the
      pilot, so the source keeps what it handed over. When you turn it on
      later, the engine deletes the files it has archived meanwhile as well,
      after it has asked the store for the objects of every batch the ledger
      still has of them, also under the name a file had before it was renamed
      or copied. Batches pruned from the ledger are not asked for. Releases to v0.12.13 do
      not ask: check first that the bucket still has them (`vtopctl scrub`),
      above all with a lifecycle rule on it.
- [ ] Secret files pass the permission check `vtopctl validate` runs
      ([Secret files and their permissions](secrets.md)), and
      `security.allow_loose_secret_permissions` is not set.
- [ ] If the ledger is pruned (`engine.ledger_retention_days`, or
      `vtopctl prune-ledger`), `engine.ledger_digest_dir` names a durable
      directory that is backed up, and every scrub and audit passes
      `--digest-dir`. Without the digests they see only the rows still in
      the ledger.
- [ ] `VTOP_AUDIT_LOG` names a file on durable storage, so the commands
      that change state (`prune-ledger`, `replay`, `migrate`,
      `scrub --cursor-file`, and the audited `meta`, `node` and `tier`
      commands) leave a record there as well as in the log stream
      ([Auditing](auditing.md#what-is-recorded)). Other commands, `run`
      and `process-once` among them, are not audit records: they are in
      the logs and the ledger.

## Monitoring

- [ ] `VTOP_METRICS_ADDR` is set, bound to loopback or a management network
      (the endpoint is unauthenticated), and Prometheus scrapes it
      ([Metrics and alerts](monitoring.md)).
- [ ] Prometheus keeps the engine's series for the whole pilot plus a
      margin, 45 days or more. Prometheus's own default retention is 15
      days, which is too short for the report's 30-day queries. If that
      cannot be changed, export each week's own increase, as the
      [report template](pilot-report-template.md#how-to-use-it) describes.
- [ ] Kafka sources: kafka-exporter runs, so `kafka_consumergroup_lag` exists
      for `VtopSourceLagGrowing`; the engine exports no lag of its own
      ([Service level objectives](slos.md)).
- [ ] The scrub and the coverage audit write `--metrics-file` into a
      directory a node exporter's textfile collector reads (or a step after
      each run pushes the file to a Pushgateway; the commands do not push),
      so `vtop_scrub_*` and `vtop_coverage_audit_*` reach
      Prometheus ([Scrub and coverage audit](scrub-and-audit.md#alert-on-the-results)).
- [ ] Logs are kept for the whole pilot, as JSON (`VTOP_LOG_FORMAT=json`),
      so an incident can be traced by its `batch_id`
      ([Logs and auditing](logs-and-auditing.md)).

## Alerting

- [ ] The shipped rules,
      [`observability/prometheus/vtop-rules.yaml`](../../observability/prometheus/vtop-rules.yaml),
      are loaded unchanged, or each change is written down with its reason.
- [ ] The scrub alerts from the
      [observability README](../../observability/README.md#archive-scrub)
      are loaded too: they read `vtop_scrub_last_finding_timestamp_seconds`,
      `vtop_scrub_last_success_timestamp_seconds` and
      `vtop_scrub_last_pass_complete_timestamp_seconds`.
- [ ] A page reaches a named person. One test alert was sent end to end
      before day 1, and its arrival time noted.
- [ ] The site knows where to report what it finds: a data-safety problem
      through the
      [data-safety issue form](https://github.com/allamiro/vtop-engine/issues/new?template=data_safety.yml),
      a vulnerability privately as the [security policy](../security-policy.md)
      says, and anything else to the maintainer contact agreed for the
      pilot.

## Runbooks the operators have read

Each person who may be paged has read these before day 1, and the report
names who read them.

- [ ] [Alert runbooks](runbooks.md): every shipped alert, what the engine
      already did, what to do.
- [ ] [Scrub and coverage audit](scrub-and-audit.md): what each result
      means and which are findings.
- [ ] [Backup and recovery](backup-and-recovery.md) and
      [Disaster recovery](disaster-recovery.md).
- [ ] [Troubleshooting](troubleshooting.md).
- [ ] [Upgrades](upgrades.md), before any upgrade during the pilot.
- [ ] [Losing the engine's host](../deploy/engine-host-loss.md), if a
      standby is part of the topology.

## Backup and recovery

- [ ] The ledger is backed up on a schedule: the SQLite online backup, or
      `pg_dump`, or a base backup with WAL archiving
      ([Backup and recovery](backup-and-recovery.md#what-to-back-up)). The
      interval is written down; it sets the RPO.
- [ ] The prune digests are copied after each ledger backup.
- [ ] One restore was done from a real backup before day 1, following
      [Backup and recovery](backup-and-recovery.md), and its RPO and RTO were
      written down.
- [ ] The bucket is protected by versioning, replication or the store's own
      backup, and the report will say which.
- [ ] The configuration and the secrets can rebuild the engine on another
      host from configuration management.
- [ ] Kafka sources: the topics' retention is longer than the longest outage
      the site would tolerate before acting, so an outage ends in a replay and
      not in `vtop_retention_lost_records_total`. Write the retention down.

## Data volume and capacity

G1 needs at least 1 TB of source bytes archived in the pilot: 10^12 bytes
the engine committed, counted before compression (`vtop_bytes_in_total`).
Source bytes measure the data the site trusted to the archive, and do not
depend on the codec or the data's compressibility. 1 TB in 30 days is about
33 GB a day, or about 0.39 MB/s on average (10^12 bytes over 2,592,000
seconds). The report also records the bytes written to the store
(`vtop_bytes_out_total`, after compression), but G1 is not read against them.
`vtop_bytes_in_total` does not count a batch that recovery commits at
startup, so it can only understate the total.

- [ ] The expected source volume per day is written down, with how it was
      estimated. If it is under about 33 GB a day, the pilot is planned for
      longer than 30 days, long enough to reach 1 TB.
- [ ] The store has room, and budget, for the pilot's objects. Under
      `upload.object_lock` nothing can be deleted before its retention date,
      including the second objects failed attempts leave
      ([Scrub and coverage audit](scrub-and-audit.md#objects-no-committed-row-names)).
- [ ] The engine's `engine.work_dir` disk has room for `engine.work_max_bytes`
      (default 10 GiB) plus the batches in flight.
- [ ] The scrub schedule covers the whole archive at least once a week. The
      sizing rule (for example, `--limit 6000` an hour for about a million
      batches) is in [Schedule them](scrub-and-audit.md#schedule-them).
- [ ] A day-7 checkpoint is agreed: `sum(increase(vtop_bytes_in_total[7d]))`
      in Prometheus. Under about 233 GB means the pilot is extended.

## Day 0: the baseline

Run these on the day the pilot starts, once the engine has started for the
first time: its first start creates the SQLite ledger that they read. Keep the
outputs, and note the time.
The report compares the last day with them.

- [ ] `vtopctl --version`.
- [ ] `vtopctl status --config <config>`: the ledger's batches by state.
- [ ] `vtopctl audit-coverage --config <config> --check-storage --metrics-file <file>`
      exits `0`.
- [ ] `vtopctl scrub --config <config> --json --metrics-file <file>` over the
      whole archive (no `--limit`, no `--sample`) exits `0`, if the archive
      already holds anything.
- [ ] `vtopctl audit verify --config <config>` prints `PASSED`. Keep the row
      count and last link it prints somewhere the database's writers cannot
      reach.
- [ ] The ledger's first backup is taken.

## People and agreement

- [ ] A named operator at the site, and a named contact for the maintainer.
- [ ] Each operator keeps a time log for the pilot, by activity (setup,
      alerts, routine checks, upgrades, incidents). The report's operator
      effort comes from it; there is no metric for it.
- [ ] The site agrees that a report will be published, and what must be
      anonymised in it (names, hosts, buckets, topics, volumes rounded or
      not). The template marks the fields that usually need it.
- [ ] The end date is set, and what happens to the archive afterwards is
      decided.

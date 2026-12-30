# Operate

Day-two work for a running engine, and for the cluster plane where it
differs. Set up monitoring first, then the scheduled checks that prove the
archive is complete, then the procedures you will need less often.

<div class="grid cards" markdown>

-   **Metrics and alerts**

    ---

    The endpoint, the metrics that carry the commit rule, and alert rules.

    [:octicons-arrow-right-24: Monitoring](monitoring.md)

-   **Alert runbooks and objectives**

    ---

    What each shipped alert means, what the engine already did, and what to
    do; the objectives the alerts protect.

    [:octicons-arrow-right-24: Runbooks](runbooks.md) ·
    [Service level objectives](slos.md)

-   **Logs and auditing**

    ---

    Log format and levels, the audit trail, and where the other evidence lives.

    [:octicons-arrow-right-24: Logs and auditing](logs-and-auditing.md)

-   **Scrub and coverage audit**

    ---

    Prove the archive has no holes and every object is still intact.

    [:octicons-arrow-right-24: Scrub and audit](scrub-and-audit.md)

-   **Rotate the manifest MAC key**

    ---

    Add a key as verify-only, switch the signing key, scrub, and retire a
    withdrawn key.

    [:octicons-arrow-right-24: Key rotation](manifest-key-rotation.md)

-   **Verification receipts**

    ---

    Record in the archive how each object was verified, and check those
    records with the scrub.

    [:octicons-arrow-right-24: Verification receipts](verification-receipts.md)

-   **S3 Object Lock**

    ---

    Write every object under a retention lock, and have the engine refuse a
    bucket or a batch that does not carry it.

    [:octicons-arrow-right-24: Object Lock profile](../OBJECT_LOCK_DEPLOYMENT.md)

-   **Upgrades**

    ---

    Upgrade order, feature levels, one-way changes.

    [:octicons-arrow-right-24: Upgrades](upgrades.md)

-   **Backup and recovery**

    ---

    What to back up, the commands to restore the ledger, and the RPO and RTO a drill measures.

    [:octicons-arrow-right-24: Backup and recovery](backup-and-recovery.md)

-   **Disaster recovery**

    ---

    A lost ledger with no backup, a lost bucket, a lost region, a full disk,
    failed verification and a key rotation: what the engine rebuilds, what it
    cannot, the steps, and the drills that run them.

    [:octicons-arrow-right-24: Disaster recovery](disaster-recovery.md)

-   **Get the data back from the bucket**

    ---

    Files, spools and Kafka partitions in their original order, from the
    objects and manifests alone.

    [:octicons-arrow-right-24: Restore](restore.md)

-   **A replica's disk was lost**

    ---

    What the cluster promises about acknowledged records, why a replica on a
    new, empty or restored disk breaks that promise, and the steps to rebuild
    it from the leader.

    [:octicons-arrow-right-24: A replica's disk was lost](lost-replica-disk.md) ·
    [Compare two replicas](compare-replicas.md)

-   **The metadata group has no leader**

    ---

    The voters run and elect nobody for minutes: how to tell, how to compare
    them, and the steps with `vtopctl meta raise-term`.

    [:octicons-arrow-right-24: The metadata group has no leader](metadata-without-a-leader.md)

-   **Whole-file archives**

    ---

    Move a finished file estate into S3 with each file's `sha256sum` proved,
    or archive instrument data under retention with scheduled fixity checks.

    [:octicons-arrow-right-24: Verified migration](verified-migration.md) ·
    [Science archive](science-archive.md)

-   **Pilot readiness and report**

    ---

    What a site needs before a 30-day pilot, and the report it publishes
    afterwards, every number with its source.

    [:octicons-arrow-right-24: Readiness checklist](pilot-readiness.md) ·
    [Report template](pilot-report-template.md)

-   **Troubleshooting**

    ---

    Error messages, missing data, stuck stops, the cluster plane.

    [:octicons-arrow-right-24: Troubleshooting](troubleshooting.md)

</div>

The engine's runbook and rollback procedures are in
[Production HA §18](../PRODUCTION_HA.md#18-operator-runbook--rollback-procedures).

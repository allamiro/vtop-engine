---
title: Home
description: Replay-safe telemetry archiving into S3-compatible object storage. Source progress is committed only after the stored object is verified.
hide:
  - navigation
  - toc
---

# Archive Kafka, files and syslog spools to S3-compatible storage

VTOP Engine packs each batch into a compressed, checksummed object with a
manifest. It checks the stored copy, and only then commits the Kafka offset,
file offset or spool offset. If anything fails first, the data is read again.
It is a prototype: see the [known limitations](reference/limitations.md).

[Get started](getting-started/index.md){ .md-button .md-button--primary }
[What VTOP is](introduction/what-is-vtop.md){ .md-button }

!!! info "The one rule"

    **Source progress is committed only after the stored object is verified.**

    A Kafka offset, a file byte offset or a syslog spool offset never advances
    until the object and its manifest are in storage and have been verified.
    If anything fails before that point, the data is still in the source and
    is read again. The normative statement is
    [protocol §13, the commit rule](VTOP_PROTOCOL_DRAFT.md#13-commit-rule).

<div class="grid cards" markdown>

-   :material-download: **Install**

    ---

    Signed release binaries for Linux and macOS, a multi-arch container
    image, a Helm chart, or a build from source.

    [:octicons-arrow-right-24: Install VTOP](install/index.md)

-   :material-server: **Deploy**

    ---

    One engine with SQLite, a PostgreSQL ledger, or the cluster plane on
    Kubernetes.

    [:octicons-arrow-right-24: Choose a deployment](deploy/index.md)

-   :material-chart-line: **Operate**

    ---

    Metrics and alerts, re-verifying the archive, upgrades and
    troubleshooting.

    [:octicons-arrow-right-24: Run it in production](operate/index.md)

</div>

## Start here

The docs read in order, and every page ends with a link to the next one.

1. [Introduction](introduction/index.md): what VTOP is, and when to use it.
2. [Concepts](concepts/index.md): how a batch is archived, and the parts of a
   deployment.
3. [Getting started](getting-started/index.md): the Docker lab, then your
   first real archive.
4. [Install](install/index.md), [Deploy](deploy/index.md),
   [Configure](configure/index.md) and [Operate](operate/index.md).

Measurements, with every condition: [Measured results](benchmarks/index.md).
What is shipped and what is not: the [roadmap](ROADMAP.md).

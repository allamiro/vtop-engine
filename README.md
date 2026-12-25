<div align="center">

<img src="docs/assets/vtop-logo.png" alt="VTOP Engine logo" width="180" />

# VTOP Engine

**Verified Telemetry Object Protocol Engine**

Moves telemetry from Kafka topics, append-only files and syslog spools into
object storage, and advances the source position only after the stored object
has been verified.

[![CI](https://github.com/allamiro/vtop-engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/allamiro/vtop-engine/actions/workflows/ci.yml?query=branch%3Amain)
[![Release](https://img.shields.io/github/v/release/allamiro/vtop-engine?sort=semver)](https://github.com/allamiro/vtop-engine/releases)
[![License: AGPL-3.0-only](https://img.shields.io/badge/license-AGPL--3.0--only-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-2021-orange.svg)](https://www.rust-lang.org)
[![Status: prototype](https://img.shields.io/badge/status-prototype-blue.svg)](#status-and-limits)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/card-hero-dark.svg">
  <img alt="Prototype, 0.x. Source progress moves only after the stored object is verified. The rule: SOURCE_COMMITTED is forbidden until VERIFIED is true. Measured, not claimed (single host, indicative, not a production benchmark). Acknowledged records lost or duplicated, VTOP: 0 lost, 0 duplicated. 15 leader failovers, 7,125,000 records read back, through VTOP's native client. Kafka resumed sooner after a kill -9 of the leader: 10.2 s for Kafka, 19.6 s for VTOP. Share of a lossy 100 ms link carried: 0.967. The shipped default, median of 5 runs. One upload at a time carried 0.25. Objects committed on a policed uplink: 96 of 96. 0 of 32 before the fix in #666, which lets a request's deadline grow with its body. Kafka's produce rate over VTOP's Kafka gateway: 12.0x to 13.9x (Behind). Records per second at saturation, same JVM producer, 2 CPUs per node. Here VTOP is behind." src="docs/assets/readme/card-hero-light.svg" width="600">
</picture>

[Site](https://allamiro.github.io/vtop-engine/) · [The rule](#the-one-rule) · [Evidence](#evidence) · [Quick start](#quick-start) · [How it works](#how-it-works) · [Documentation](#documentation)

</div>

The documentation site is [allamiro.github.io/vtop-engine](https://allamiro.github.io/vtop-engine/).

---

<a name="core-rule"></a>

## The one rule

```text
SOURCE_COMMITTED is forbidden until VERIFIED is true.
```

A Kafka offset, a file byte offset or a syslog spool offset is committed only
after the batch's object and manifest are in object storage and the stored
bytes match the checksum. Until then the data stays at the source, so a crash,
a failed upload or a failed check leads to a replay, not a gap.

```mermaid
stateDiagram-v2
    direction TB
    [*] --> DISCOVERED
    DISCOVERED --> BATCHING
    BATCHING --> SEALED
    SEALED --> COMPRESSED
    COMPRESSED --> CHECKSUMMED
    CHECKSUMMED --> OBJECT_UPLOADED
    OBJECT_UPLOADED --> MANIFEST_UPLOADED
    MANIFEST_UPLOADED --> VERIFIED
    VERIFIED --> SOURCE_COMMITTED : the only edge into a commit
    SOURCE_COMMITTED --> [*]
    FAILED --> REPLAY_REQUIRED
    REPLAY_REQUIRED --> BATCHING : replay from the uncommitted position
    FAILED --> SUPERSEDED
    REPLAY_REQUIRED --> SUPERSEDED
    note left of FAILED
        Every state except SOURCE_COMMITTED
        and SUPERSEDED can move to FAILED.
    end note
```

One function enforces the rule:
[`transition()` in `vtop-core`](crates/vtop-core/src/state_machine.rs). A
commit from any state other than `VERIFIED` returns `CommitBeforeVerified`,
and a unit test asserts that for each pipeline state before it. `SUPERSEDED` retires
a failed batch whose range the source has since committed past. The normative
text is [protocol §13](docs/VTOP_PROTOCOL_DRAFT.md#13-commit-rule).

---

## At a glance

On a long, lossy link, VTOP's uploads fill the link only when several run at
once; the shipped default does.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/card-link-share-dark.svg">
  <img alt="Bar list. Share of the link carried, by uploads in flight. Lossy 100 ms link: 10 Mbit/s, 1% burst loss. One part in flight per object; median of 2 runs per row. 1 upload at a time 0.25, 2 at once 0.45, 4 at once 0.82, 8 at once 0.92, 16 at once 1.00. Shipped default: 0.967, at its own part settings, median of 5 runs, against the whole link at 1.0." src="docs/assets/readme/card-link-share-light.svg" width="600">
</picture>

Where VTOP is behind: through the same producer, Apache Kafka carries an order
of magnitude more records per second than VTOP's Kafka gateway.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/card-throughput-dark.svg">
  <img alt="Column chart. Produce throughput at saturation, MiB/s. 100 B records: Apache Kafka 27.95, VTOP (Kafka gateway) 2.33. 1 KiB records: Apache Kafka 32.19, VTOP (Kafka gateway) 2.32. Kafka carries 12.0x to 13.9x VTOP's records per second." src="docs/assets/readme/card-throughput-light.svg" width="600">
</picture>

The cards above are drawn by
[`benchmarks/readme_cards.py`](benchmarks/readme_cards.py) from the same files
as the charts below, through
[`benchmarks/site_facts.py`](benchmarks/site_facts.py).

---

## Evidence

[`benchmarks/readme_charts.py`](benchmarks/readme_charts.py) draws every chart
below from measurements committed in this repository. CI redraws them on every
change to the data or the script, and fails if an image differs. All runs are
on a single host, so they show behaviour and relative cost, not capacity.

### Upload throughput on a long, lossy link

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/egress-utilisation-dark.svg">
  <img alt="Line charts of the share of a 10 Mbit/s, 100 ms link that VTOP's uploads carried, against the number of objects uploaded at once, for a clean link and one with 1% burst loss. With one part in flight and 1% loss, one upload at a time carries 0.25 of the link and 16 at once carry about all of it. The shipped default carries 0.960 of the clean link and 0.967 of the lossy one." src="docs/assets/readme/egress-utilisation-light.svg">
</picture>

With 1% burst loss, one upload at a time carries 0.25 of the link. The shipped
default (8 objects in flight, 4 parts each) carries **0.960** of a clean link
and **0.967** of a lossy one, the median of 5 runs each.
Data: [`483-tcp-baseline/points.csv`](benchmarks/measurements/483-tcp-baseline/points.csv).
Method and every condition: [EGRESS_TRANSPORT_RESEARCH.md](docs/EGRESS_TRANSPORT_RESEARCH.md).

### A policed uplink, before and after a fix

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/policed-uplink-dark.svg">
  <img alt="Bar chart of objects committed at the shipped upload defaults. On a 10 Mbit/s policed uplink, 0 of 32 with a fixed request deadline and 96 of 96 with one that grows with the body. On clean and lossy 100 ms links, every object committed both ways." src="docs/assets/readme/policed-uplink-light.svg">
</picture>

On a 10 Mbit/s policed uplink, which drops what exceeds its rate instead of
queueing it, a fixed 300 s request deadline committed **0 of 32** objects:
every part upload hit the deadline and was sent again from its first byte, so
no source position moved. With a deadline that grows with the size of the
request body, as shipped since v0.8.0, the same link committed **96 of 96**.
Data: [`663-policed-uplink/runs.csv`](benchmarks/measurements/663-policed-uplink/runs.csv).

### Leader failover, against Apache Kafka

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/kafka-failover-dark.svg">
  <img alt="Dot plot of the seconds without an acknowledgement after a leader fault, Apache Kafka against VTOP. kill -9: Kafka 10.2 s, VTOP 19.6 s. Orderly stop: Kafka 1.0 s, VTOP 7.0 s. Network partition: Kafka 30.0 s, VTOP 31.0 s. No acknowledged record was lost or duplicated in any repetition." src="docs/assets/readme/kafka-failover-light.svg">
</picture>

All 30 failovers, 15 per system, read back every acknowledged record:
**0 lost, 0 duplicated**, 14,250,000 records in all. Kafka's producer resumes
sooner after a `kill -9` of the leader (10.2 s, against 19.6 s for VTOP) and
after an orderly stop (1.0 s, against 7.0 s); a network partition costs both
about 30 s. This is the v0.11.1 run on one AWS c6i.4xlarge, five repetitions per
fault. VTOP was driven through its native client in that harness, so the two
systems are measured through different clients.
A Kafka client now can, with no restart and no configuration change (#751):
live-chaos scenarios 27, 28, 30 and 31 killed the range leader under a stock
librdkafka producer and under the JVM client of Apache Kafka 4.4.0, in the
split and the co-located `vtop-node node` shape, with every acknowledged record
read back once and in order. With release binaries and the chart's 15 s lease
they resumed 12.5 s to 15.9 s after the kill, and a consumer group (scenario 33)
read on from its committed offset 13.0 s to 14.4 s after it. The ranges were
nearly empty, and the time
[grows with what a range retains](docs/LIVE_CHAOS_VALIDATION.md#the-time-grows-with-the-retained-range),
from v0.13.0 by about 4 s (1 KiB records) to 10 s (100-byte records) for each
GiB on a 4-vCPU runner, and by twice that before. The failover times are from one
GitHub-hosted runner (2 vCPUs, every process on one host); they are not a
comparison with Kafka's numbers above
([details](docs/LIVE_CHAOS_VALIDATION.md#kafka-clients-and-a-failover-751)).
Data and the full report: [kafka-failover.md](docs/benchmarks/kafka-failover.md).

### Produce throughput, against Apache Kafka

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/kafka-throughput-dark.svg">
  <img alt="Bar chart of produce throughput at saturation in MiB/s. 100 B records: Apache Kafka 27.95, VTOP's Kafka gateway 2.33. 1 KiB records: Apache Kafka 32.19, VTOP's Kafka gateway 2.32. Kafka carries 12.0x and 13.9x VTOP's records per second." src="docs/assets/readme/kafka-throughput-light.svg">
</picture>

Through the same JVM producer, Kafka carries 12.0x to 13.9x the records per
second of VTOP's Kafka gateway. Each system ran as shipped: a Kafka `acks=all`
acknowledgement does not wait for an fsync, and a VTOP quorum acknowledgement
waits for two replicas to fsync. On one AWS c6i.4xlarge with a gp3 data
volume (v0.11.1, one producer, one partition) the gap at 100 B was 59.1x: each
durable append took about 24 ms there, against about 6 ms on the laptop
([aws-v0.11.1.md](docs/benchmarks/aws-v0.11.1.md)).
Data, latency and consume results: [kafka-comparison.md](docs/benchmarks/kafka-comparison.md).

> [!NOTE]
> The failover comparison ran on one AWS c6i.4xlarge (Docker Engine on Linux,
> gp3 data volume) on v0.11.1; the throughput comparison ran on one laptop
> (Apple M5 Max) in a Docker Desktop VM. Each three-node cluster ran in turn at
> 2 CPUs and 2 GiB per node. Both are indicative, not a production benchmark.
> The v0.11.1 AWS round, throughput included, is in
> [aws-v0.11.1.md](docs/benchmarks/aws-v0.11.1.md).

---

## Tested against

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/readme/card-tested-dark.svg">
  <img alt="Tested against: Apache Kafka 3.7.2 to 4.4.0 (8 releases, live-broker tests, nightly); Apache Kafka 4.3.2 (benchmarks); Apache Kafka 4.3.1 (Docker lab and live-broker tests in CI); Kafka JVM client 4.3.2 (benchmarks); librdkafka 2.16.0 (the engine's Kafka source); PostgreSQL 15 to 18 (4 majors, state-store tests, nightly); MinIO RELEASE.2025-09-07T16-13-09Z (Docker lab and live S3 tests in CI); AWS S3 as of 2026-11-23 (S3 compatibility matrix); Zenko CloudServer 9.5.5 (S3 compatibility matrix); Garage v2.5.0 (S3 compatibility matrix); RustFS 1.0.5 (S3 compatibility matrix); SeaweedFS 4.53 (S3 compatibility matrix); Versity S3 Gateway v1.11.0 (S3 compatibility matrix)." src="docs/assets/readme/card-tested-light.svg" width="600">
</picture>

---

## Quick start

The Docker lab runs Kafka, MinIO, seeded telemetry and the engine, with every
port bound to loopback:

```bash
docker compose up -d
docker compose logs -f vtop-engine
```

Each batch logs `format_detected`, `object_uploaded`, `manifest_uploaded`,
`verification_passed` and `source_committed`, in that order. The MinIO
console is at `http://localhost:9001`; the objects are in the `telemetry-data`
bucket.

To build it yourself, install the
[native prerequisites](docs/install/from-source.md) first:

```bash
cargo build --release --locked
./target/release/vtopctl validate --config examples/config.yaml
./target/release/vtopctl discover --config examples/config.yaml
```

| Next | |
|---|---|
| [Quick start in full](docs/getting-started/quickstart.md) | the lab's services and security, Kafka and file walkthroughs |
| [Building from source](docs/install/from-source.md) | prerequisites per platform, optional builds, troubleshooting |
| [Release binaries](docs/install/binaries.md) | downloads, run-time libraries, checking signatures |
| [The CLI](docs/reference/cli.md) | every `vtopctl` command, and how the engine stops |

The same quick start, on the documentation site:
[allamiro.github.io/vtop-engine/getting-started/quickstart](https://allamiro.github.io/vtop-engine/getting-started/quickstart/).

---

## How it works

```mermaid
flowchart LR
    S["Source<br/>Kafka, file,<br/>syslog spool"]
    B["Batch<br/>seal, compress,<br/>checksum"]
    U["Upload<br/>object, then<br/>manifest"]
    V{"Verify<br/>stored<br/>bytes"}
    C(["Commit<br/>source<br/>position"])
    R["Replay from<br/>the last committed<br/>position"]
    L[("State store")]

    S --> B --> U --> V
    V ==>|verified| C
    V -->|"mismatch,<br/>timeout, crash"| R
    R --> B
    V -.-> L
    C -.-> L
```

1. A source adapter reads records, and the engine seals them into a batch.
2. The batch is compressed and checksummed (SHA-256 or BLAKE3). A **manifest**
   records the source position, object URI, checksum, format and compression,
   with an optional keyed-BLAKE3 MAC.
3. The object is uploaded, then the manifest.
4. Verification checks what the store holds, not what was sent: a
   service-computed SHA-256, a streamed BLAKE3, or a download and re-hash. An
   ETag, a sidecar or uploader-written metadata never counts as proof.
5. Only a `VERIFIED` batch commits its source position. Every state change is
   written to the state store (SQLite or PostgreSQL), so after a crash the
   engine retries a pending commit or replays from the source.

| Crash point | Recovery |
|---|---|
| before or during upload | replay from the source |
| after upload, before verification | replay from the source |
| after verification, before the commit | retry the commit |
| after the commit | nothing to do |

The engine detects the format of each batch (CEF, LEEF, JSON, JSON Lines,
syslog, raw) unless the stream sets it. The manifest, verification levels,
recovery and metrics are in the
[archive path reference](docs/reference/archive-path.md), and the code layout
is in [ARCHITECTURE.md](docs/ARCHITECTURE.md).

---

## Sources and backends

| Source | Progress marker | What is committed, after verification |
|---|---|---|
| Kafka | topic, partition, offset range | consumer offsets; auto-commit is disabled |
| File | path, inode, byte range | the last safe byte offset; a partial trailing line never is. `whole_file` mode archives binary or pre-compressed files byte for byte |
| Syslog spool | spool ID, byte range | as for files; rsyslog or syslog-ng deliver into the spool |

| Upload backend | How the stored object is verified |
|---|---|
| native S3 (`s3_native`), for any S3-compatible store | service-computed SHA-256 or streamed BLAKE3 |
| LocalFS, for local or air-gapped storage | the stored file is streamed through the digest |
| AWS CLI, s3cmd, MinIO client (explicit opt-in) | downloaded and re-hashed |
| mock, for tests | the stored in-memory bytes are hashed |

<!-- s3-compat:start -->
The live S3 tests last ran, with every outcome as expected, against: AWS S3, Zenko CloudServer, Garage, MinIO (lab, source-built), RustFS, SeaweedFS, Versity S3 Gateway. Which server supports which capability and verification method: [S3 compatibility](docs/reference/s3-compatibility.md).
<!-- s3-compat:end -->

The Kafka source is a Cargo feature: `cargo build -p vtop-cli --no-default-features`
builds without it. The same repository holds a native Rust broker and control
plane (Raft metadata, quorum replication, fenced range leadership), in which
Kafka is an optional edge adapter; see
[NATIVE_BROKER_ARCHITECTURE.md](docs/NATIVE_BROKER_ARCHITECTURE.md).

---

## Status and limits

> [!NOTE]
> VTOP Engine is a **prototype / reference implementation** of a proposed
> protocol and method. Releases are signed and attested; the 0.x series means
> the API may still change.
>
> This repository supports candidate-invention disclosure work. It is **not**
> patented or patent-pending; see
> [INVENTION_DISCLOSURE_DRAFT.md](docs/INVENTION_DISCLOSURE_DRAFT.md).

The limits that matter most when evaluating it:

- **A replay reuses the stored object only when it produces the same bytes.**
  Objects are named by source, range and content digest, so a replay of
  the same bytes reuses what is stored and never overwrites anything, and a
  replay is rebuilt as first cut. A replay that cannot be rebuilt as cut (the
  source rewrote or dropped the range), a replay of a row from before v0.10.0 in a later hour under
  seal-time partitioning, with no checksum, or on a command backend still
  writes a second object (no data
  is lost), so the protocol's deterministic naming rule
  ([§15.1](docs/VTOP_PROTOCOL_DRAFT.md#151-object-key)) is narrowed, not met.
- **Size-only verification is an opt-out, and it accepts same-size
  corruption.** Strong verification is the default; the opt-out is reported at
  startup, by `vtopctl validate`, and in the metrics.
- **The Kafka gateway is slower than Apache Kafka**, by 12.0x to 13.9x in
  records per second in the comparison above. A Kafka client follows a VTOP
  failover without reconfiguration (#751): with release binaries and the
  chart's 15 s lease, producers resumed 12.5 s to 15.9 s after a leader kill,
  in the split and the co-located `vtop-node node` shape, and a consumer group
  read on 13.0 s to 14.4 s after it
  ([measurements](docs/LIVE_CHAOS_VALIDATION.md#release-binaries-and-the-charts-lease)),
  with nearly empty ranges. From v0.13.0 each GiB a range holds adds about 4 s
  (1 KiB records) to 10 s (100-byte records) on a 4-vCPU runner, and twice that
  before.
  The failover times are from one host class only: a GitHub-hosted runner with
  every process on it. A group's membership is not carried across a failover;
  its members rejoin.
- **Not built yet:** public-key manifest signatures. **Not measured yet:**
  a million files archived to their end. The committed runs reach 300,000
  files; the one that tried a million (v0.12.0-rc.4) ran out of memory
  ([sizing](docs/operate/sizing.md)).

Data-safety bugs were still being found as late as December 2026; each one is
in the [data-safety register](docs/reference/data-safety-register.md). Keep the
source data until a scrub of the archive passes.

**What 1.0 covers:** the archive engine (its Kafka, file and syslog spool
sources, S3 upload, ledger, verification and audit) and the formats it writes.
The engine is **preview** today and meant to be production at 1.0; its S3
Object Lock profile is **experimental** today and preview at 1.0. The cluster
plane (metadata plane, data node, replicated broker) is **preview** today and
stays preview at 1.0. The Kafka gateway is **experimental** today and preview at
1.0. Datagram egress is not built and not part of 1.0. Nothing is labelled
production today.

The label of every part, and why it has it, is in the
[component status table](docs/reference/component-status.md). The maintainer
confirmed its labels (#740). A label states what the evidence supports, not a
promise of support. Where each criterion of the 1.0 bar stands, with its
evidence and the date it was checked, is in the
[1.0 release gate](docs/reference/release-gate.md).

The full table, with what is done and what is planned, is in
[limitations.md](docs/reference/limitations.md). Per-release limits are in
[ROADMAP.md](docs/ROADMAP.md), and the engine's HA status is in
[PRODUCTION_HA.md](docs/PRODUCTION_HA.md).

---

## Documentation

Everything below is also on the documentation site,
[allamiro.github.io/vtop-engine](https://allamiro.github.io/vtop-engine/),
with search and a reading order.

| Document | What it covers |
|---|---|
| [docs/README.md](docs/README.md) | the documentation index and reading order |
| [VTOP_PROTOCOL_DRAFT.md](docs/VTOP_PROTOCOL_DRAFT.md) | the protocol: state machine, commit and replay rules, conformance profiles |
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | crates, the engine's runtime flow, recovery, implementation status |
| [Archive path reference](docs/reference/archive-path.md) | sources, formats, the manifest, verification, recovery, metrics |
| [PRODUCTION_HA.md](docs/PRODUCTION_HA.md) | engine HA: status, design and phased roadmap |
| [Component status](docs/reference/component-status.md) | production, preview or experimental for each component, with the evidence and the criteria still open |
| [1.0 release gate](docs/reference/release-gate.md) | every criterion of the 1.0 bar: met, partial or not met, its evidence and the date checked |
| [ROADMAP.md](docs/ROADMAP.md) | engine and cluster-plane releases, per-release limitations and upgrade notes |
| [Compatibility policy](docs/reference/compatibility.md) | what each format promises, upgrade and downgrade rules, deprecation |
| [SUPPORT.md](docs/SUPPORT.md) | versioning, which releases get fixes, and the 1.x support window |
| [SECURITY_MODEL.md](docs/SECURITY_MODEL.md) | the security model and its normative rules |
| [SECURITY.md](SECURITY.md) | reporting a vulnerability: the private channel, response times, supported versions |
| [RELEASE_VERIFICATION.md](docs/RELEASE_VERIFICATION.md) | checking a release's signatures, SBOM and provenance |
| [LIVE_CHAOS_VALIDATION.md](docs/LIVE_CHAOS_VALIDATION.md) | the live-chaos suite: real processes, real TLS, injected faults |
| [benchmarks/README.md](benchmarks/README.md) | the benchmark harness, its scenarios and its calibration gate |
| [INVENTION_DISCLOSURE_DRAFT.md](docs/INVENTION_DISCLOSURE_DRAFT.md) | the candidate-invention disclosure draft |
| [PRIOR_ART_SEARCH_PLAN.md](docs/PRIOR_ART_SEARCH_PLAN.md) | the prior-art search plan |
| [CONTRIBUTING.md](CONTRIBUTING.md) | how changes get in, and the naming and claims rules |

---

## Security

Report a vulnerability privately, through
[GitHub's private vulnerability reporting](https://github.com/allamiro/vtop-engine/security/advisories/new),
never in a public issue. [SECURITY.md](SECURITY.md) gives the response times,
the supported versions and the disclosure rule.

---

## Citing VTOP Engine

If you use VTOP Engine in research, please cite it. GitHub's **Cite this repository** button (from CITATION.cff) gives APA and BibTeX.

```bibtex
@software{suliman_vtop_engine,
  author  = {Suliman, Tamir},
  title   = {{VTOP Engine: Verified Telemetry Object Protocol Engine}},
  year    = {2026},
  version = {0.12.14},
  url     = {https://github.com/allamiro/vtop-engine},
  license = {AGPL-3.0-only}
}
```

---

## License

VTOP Engine is open source under the **[GNU Affero General Public License v3.0
only](LICENSE)** (AGPL-3.0-only) from v0.12.0, © 2026 Tamir Suliman. Releases
v0.1.0 through v0.11.2, and the pre-release v0.12.0-rc.1, were published under
the MIT License, and those copies stay under MIT.

| Edition | License | Use |
|---|---|---|
| **Core** (this repository) | [AGPL-3.0-only](LICENSE) | Free for any use, including production and commercial use. If you modify it and offer it to others, including over a network, you must offer them your modified source under the same licence |
| **Commercial license** | by agreement | For anyone who needs to use or embed VTOP without the AGPL's conditions |
| **Enterprise Edition** (code under `ee/`, or marked `VTOP Engine Enterprise Edition`) | [LICENSE-EE](LICENSE-EE) | Free to evaluate, develop and test; production use needs a commercial subscription |

Data safety is never part of the paid edition. Durability, fencing,
replication, failover and verification stay in the open core, and the core
builds and passes CI on its own. [COMMERCIAL.md](COMMERCIAL.md) sets out these
rules and how to ask for commercial terms.

# Independent security review: scope and brief

The scope of the independent security review the 1.0 bar asks for, and the
brief a reviewer works from. It serves criterion D1 of the
production-readiness bar (#714, tracked in #730; its row is on the
[1.0 release gate](release-gate.md)): a named independent reviewer delivers a
report covering the engine, the cluster admin and replica planes, the Kafka
gateway and the cryptographic inventory; the report is published, redacted if
need be; and every high and critical finding is fixed or accepted in writing.

Everything here is drawn from the public repository: the
[security model](../SECURITY_MODEL.md), the
[security policy](../security-policy.md), the deployment pages and the code.
No private design material is needed. Treat any claim on this page as something
to test, not as a finding already made.

Checked against the code on 2026-12-24.

## Taking this on

Anyone who has not contributed to the code under review can do this, a person
or a firm. It is unpaid: there is no budget for it, and no contract is needed.
You can take the whole of it or one [work package](#work-packages).

1. **Say which part you take.** Comment on #730 with the package, your name or
   handle, and roughly when you expect to report. If you would rather not say so
   in public, just start: your first private report, or the report itself, can say
   which package it belongs to.
2. **Pick the review target.** Unless #730 names a release, take the newest
   published release on the day you start. Write its version and the commit its
   tag points to in your comment on #730, or at the top of your report. You need no
   answer before you start. Read the pages at that commit: the links on the
   documentation site that lead to code and scripts open `main`.
3. **Work on systems of your own**, under the
   [rules of engagement](#rules-of-engagement).
4. **Report** as [below](#findings-how-they-are-reported-and-tracked). A finding
   can be sent the day it is made; it does not have to wait for the report.

The report is published, and it names its author, because D1 asks for a named
reviewer. Advisories credit you as the [security policy](../security-policy.md)
says. That policy applies to all of this work, its response targets and its
statement on good-faith research included.

What to expect of the code: no component is labelled `production` today. The
archive engine and the cluster plane are `preview` and the Kafka gateway is
`experimental` ([Component status](component-status.md)), so findings are
likely. The code is licensed AGPL-3.0-only, and nothing in the repository is
under the enterprise licence
([COMMERCIAL.md](https://github.com/allamiro/vtop-engine/blob/main/COMMERCIAL.md)).

## The system in one paragraph

VTOP archives telemetry from Kafka, files and syslog spools into
S3-compatible object storage, and makes one promise: a source position is
committed only after the stored object and its manifest have been verified
(the commit rule, [protocol draft §13](../VTOP_PROTOCOL_DRAFT.md#13-commit-rule)).
The **archive engine** (`vtopctl run`) keeps its state in a ledger (SQLite or
PostgreSQL). Beside it, and not needed by it, is the **cluster plane**: the
`vtop-node` process, which runs a Raft metadata group (`vtop-meta`) and
replicated data nodes (`vtop-broker`), and can serve Kafka clients through
the **Kafka gateway** (`vtop-kafka`). Which parts are production, preview or
experimental is on [Component status](component-status.md).

## In scope

The review covers the code at one pinned commit, the release built from it,
and the deployment shapes the repository documents. Priority 1 is what D1
names: the archive engine, the metadata admin plane, the replica plane, the
Kafka gateway and the cryptographic inventory. Priority 2 is everything else,
in scope as time allows: the metadata peer plane, the native produce and fetch
plane, the observability endpoints, OTLP export, supply chain and release
signing, the container image and the chart. Anything the
[threat map](../SECURITY_MODEL.md#17-threat-map) lists that this page does not
name is in scope at priority 2.

### Size of the code

About 312,000 lines of Rust in 15 crates, their inline tests included (`main` on
2026-12-24):

```bash
find crates/*/src -name '*.rs' -print0 | xargs -0 cat | wc -l
```

The code map is the threat map itself. This prints the current `file:line` of
every control and every test it names:

```bash
python3 scripts/check-threat-map.py --lines
```

The crates are described in
[Architecture](../ARCHITECTURE.md#3-workspace-layout) and, for the cluster
plane, in [Native broker architecture](../NATIVE_BROKER_ARCHITECTURE.md).

### Work packages

Each package can be taken by one person and reported on its own. Lines are those
of the files to start in, tests included. The claims to test are the *Control*
cells of the package's threat map rows; the *Residual risk* cells say what is
already known. A package can be cut further: a report says what was not examined,
and a small part examined well is useful.

| Package | The question | Threat map rows | Start in | Lines |
|---|---|---|---|---|
| **P1** Cryptographic inventory | Is each primitive of [§16](../SECURITY_MODEL.md#16-cryptographic-primitive-inventory) used as its row says, and what is the answer to Q1? | A6, A9, A10, A25, I2, R5 | `crates/vtop-core/src/manifest.rs`, `manifest/`, `checksum.rs`; `crates/vtop-state/src/audit.rs`; `crates/vtop-log/src/types.rs`, `proof.rs`; `crates/vtop-cli/src/tier_tools.rs`; `crates/vtop-tls/src/` | 9,600 |
| **P2** Metadata admin plane | Can a certificate do more than its role allows, or a client exhaust or crash the plane? | M2, M3, M5, M6, I6, I7, T1, T4 | `crates/vtop-meta/src/transport/` | 15,700 |
| **P3** Replica plane | Can a peer that should not write to, fence or read a replica do so? | R1 to R8 | `crates/vtop-broker/src/replication/`; `crates/vtop-node/src/data_node.rs`, `data_node/` | 20,200 |
| **P4** Kafka gateway | What can a client do to the gateway with bytes alone? | K1 to K9 | `crates/vtop-kafka/src/` | 23,900 |
| **P5** Commit rule and tampering | Can the engine be made to commit what was not verified, or to accept altered data? | A5 to A12 | `crates/vtop-core/src/state_machine.rs`, `replay.rs`, `manifest.rs`; `crates/vtop-cli/src/engine.rs`; `crates/vtop-upload/src/s3_native.rs` | 27,300 |
| **P6** Engine clients and secrets | Can a link or a credential of the engine be read, downgraded or leaked? | A1 to A4, A13 to A20, I1, I3 to I5 | `crates/vtop-adapters/src/kafka_source.rs`; `crates/vtop-upload/src/`; `crates/vtop-state/src/pg_store.rs`; `crates/vtop-core/src/secret_file.rs`; `crates/vtop-cli/src/audit.rs`; `crates/vtop-observe/src/audit.rs` | 28,000 |

P1 to P6 are priority 1 and together cover what D1 names. Whoever has little time
does most for D1 with P1, the smallest, or with one plane of P2 to P4.

### Planes and endpoints

| Listener or client | Default port | Who connects | Transport and identity | Read first | Priority |
|---|---|---|---|---|---|
| Metadata peer plane (Raft) | 9100 | Other metadata voters | TLS 1.3, mutual; the leaf CN is the Raft node id, a safety input | [§2 Native broker transport](../SECURITY_MODEL.md#native-broker-transport); `crates/vtop-meta/src/transport/` | 2 |
| Metadata admin plane (`vtopctl meta`) | 9200 | Operators, and data nodes for their own lease | TLS 1.3, mutual; `admin_authorization` maps operator CNs; a node may act on its own lease only | [§2](../SECURITY_MODEL.md#native-broker-transport); `crates/vtop-meta/src/transport/admin.rs` | 1 |
| Replica plane | 9300 | Data nodes of a range, and operators (`vtopctl node status`, `vtopctl node repair`) | TLS 1.3, mutual; the leaf CN is the node UUID | [§17.4](../SECURITY_MODEL.md#174-cluster-plane-replica-plane); `crates/vtop-broker/src/replication/`; `crates/vtop-node/src/data_node.rs` | 1 |
| Native produce and fetch | 9400 | Producers and consumers | TLS 1.3, mutual; the leaf CN must equal the node's `principal_id` | [§17.5](../SECURITY_MODEL.md#175-cluster-plane-native-produce-and-fetch); `crates/vtop-broker/src/lib.rs`; `crates/vtop-node/src/native_auth.rs` | 2 |
| Kafka gateway | 9092 in the chart | Stock Kafka clients | **No TLS and no SASL** (threat map row K2); loopback unless `any_interface`; the chart requires `acknowledgeUnauthenticated` | [§17.6](../SECURITY_MODEL.md#176-kafka-gateway); [Native cluster plane](../deploy/cluster-plane.md#the-kafka-gateway); `crates/vtop-kafka/src/` | 1 |
| Gateway to an external Kafka cluster (client) | - | The gateway, on `kafka`, `dual` and `shadow` routes | **No TLS and no credentials** (threat map row K8) | `crates/vtop-kafka/src/remote.rs` | 1 |
| Node `/metrics`, `/healthz`, `/readyz` | 9500 | Scrapers and probes | Unauthenticated by default; TLS 1.3 with an optional client CA (`observability.tls`) | [Node endpoints and metrics](../NODE_OBSERVABILITY.md) | 2 |
| Engine `/metrics`, `/healthz`, `/readyz` | `VTOP_METRICS_ADDR` | Scrapers and probes | Unauthenticated; TLS with `VTOP_METRICS_TLS_CERT`/`_KEY`, mutual with `VTOP_METRICS_TLS_CLIENT_CA` | [Metrics and alerts](../operate/monitoring.md#turn-on-the-endpoint); `crates/vtop-observe/` | 2 |
| Engine to Kafka (client) | - | The engine | librdkafka; TLS and SASL when configured, a warning when not | [§2 TLS for Kafka](../SECURITY_MODEL.md#tls-for-kafka); `crates/vtop-adapters/` | 1 |
| Engine to the object store (client) | - | The engine | AWS SDK over rustls; SigV4 | [§2](../SECURITY_MODEL.md#tls-for-s3-compatible-endpoints); `crates/vtop-upload/` | 1 |
| Engine to PostgreSQL (client) | - | The engine | `sslmode=verify-full` required off loopback | [§2](../SECURITY_MODEL.md#tls-for-postgresql-state-stores); `crates/vtop-state/` | 1 |
| Engine and node to an OTLP collector (client) | - | Off until configured | rustls; headers from `OTEL_EXPORTER_OTLP_HEADERS` | [§2 OpenTelemetry export](../SECURITY_MODEL.md#opentelemetry-export-683) | 2 |

The ports are the Helm chart's defaults; a hand-written node config sets its
own, and the live-chaos harness below counts up from these and serves the
gateway from 9420. The transports differ by listener:

- the four cluster planes (peer, admin, replica, native) each have a node
  config knob that defaults to `tls`; `plaintext` binds only to loopback,
  and `plaintext-on-any-interface` must be spelled out. A plane in
  plaintext authenticates no peer, so what can reach it is its only gate.
  In the chart that gate exists only with `networkPolicy.enabled: true`
  (off by default): the policy then admits the peer plane from the
  release's own pods only, and the admin, replica and native planes from
  those pods and from the peers listed in `networkPolicy.clientFrom`. The
  chart can render that shape (`helm/vtop/ci/plaintext-values.yaml`);
- a fifth knob, `lease.transport`, sets how a data node dials the admin plane
  for its lease, `tls` by default. It is a client, so it has no loopback rule of
  its own: the listener it dials has one. Read all five in a hand-written node
  config;
- the Kafka gateway has no TLS and no SASL at all;
- the node's observability endpoint is plaintext unless `observability.tls`
  is set, and the engine's unless `VTOP_METRICS_TLS_CERT` and `_KEY` are.
  A TLS setting that is set but wrong disables the endpoint rather than
  serving it in plaintext ([§2](../SECURITY_MODEL.md#native-broker-transport)).

### Topics

1. **TLS.** Every first-party rustls endpoint (the cluster planes,
   `/metrics`, the OTLP client) names rustls's aws-lc-rs provider where it
   is built, and the AWS SDK's S3 client uses the same provider (#975;
   [§16.2](../SECURITY_MODEL.md#162-delegated-primitives-an-external-library-chooses-and-implements)).
   A cluster plane left at `tls` is TLS 1.3 only and mutual, and offers
   X25519MLKEM768 first; a plane set to `plaintext` has neither, and the
   rules for choosing it are in scope. The PostgreSQL client (sqlx) also
   uses rustls with aws-lc-rs, but builds its own configuration: VTOP
   picks the provider through a sqlx feature and cannot set the groups there
   ([§2](../SECURITY_MODEL.md#tls-for-postgresql-state-stores)). Check certificate and hostname validation on every client and server,
   the refusal of the other transport on each plane (no downgrade), the
   loopback rule for plaintext, and the private-key permission checks. No
   FIPS claim is made, so FIPS validation is not a finding.
2. **Authentication and authorization.** CN binding on each plane; the
   admin authorization policy and its Helm default; what a data node's
   certificate can and cannot do on the admin plane; the native plane's
   principal and role checks; the producer and consumer identity checks
   (rows N1 to N3); what an operator certificate can do (row I7).
3. **The replicated log.** Leases, fencing epochs and promotion under a
   hostile peer; transfer of sealed segments to a peer that is not a
   follower (row R2); frame decoding and length limits on every wire;
   connection and session caps.
4. **The state store.** The PostgreSQL TLS floor and roles (the runtime role
   cannot alter or delete the audit table); the MD5 authentication path the
   PostgreSQL client still answers when a server asks for it
   ([§16.2](../SECURITY_MODEL.md#162-delegated-primitives-an-external-library-chooses-and-implements));
   SQLite file permissions; the audit chain and `vtopctl audit verify`; and the
   attribution of admin commands in the cluster's own log (rows I6 and I7).
5. **The archive path and the commit rule.** Whether an adversary with write
   access to the bucket but without the manifest MAC key can make the engine
   commit unverified data, or make corruption pass verification or the
   scrub ([§6](../SECURITY_MODEL.md#6-integrity-verification-and-chain-of-custody)
   to [§8](../SECURITY_MODEL.md#8-manifest-authentication),
   [Tamper evidence](tamper-evidence.md)).
6. **Object storage credentials.** The permissions each backend needs
   ([§5](../SECURITY_MODEL.md#5-object-storage-permissions-and-least-privilege)),
   the Object Lock profile and the governance bypass, server-side
   encryption, and the command-line backends' path, environment allowlist
   and timeouts. Least privilege is a known gap (row A14). Which endpoint
   schemes the S3 backend accepts (row A3) and the transport seam under it
   ([§2](../SECURITY_MODEL.md#the-egress-transport-seam-479-reviewed-under-488))
   are in scope.
7. **Secrets.** Secret-file permission checks, redaction in logs, errors,
   metric labels, audit records, spans and `vtopctl validate --print-effective`
   ([§3](../SECURITY_MODEL.md#3-credential-handling),
   [§11](../SECURITY_MODEL.md#11-secret-redaction)).
8. **The cryptographic inventory**
   ([§16](../SECURITY_MODEL.md#16-cryptographic-primitive-inventory)): is each
   primitive used as the table says, and is its proposed class right?
   Question Q1 there (are the unkeyed BLAKE3 content commitments a security
   function?) is open and in scope. So are the segment commit key and the
   tier copies it protects (`vtopctl tier copy`, `vtopctl tier rehydrate`).
9. **Decoders.** Everything that parses bytes an adversary can reach: wire
   frames, Kafka requests and record batches, manifests, receipts, segments,
   ledger rows and audit records. The fuzz targets under
   `fuzz/fuzz_targets/` run nightly against `main`, not against the pinned
   commit, so a decoder that changed between the two has not had that
   coverage: run the targets at the pinned commit, or record that they were
   not run ([`fuzz/README.md`](../../fuzz/README.md): `cargo-fuzz` and the
   nightly toolchain CI pins). A crash is a finding and is reported like any
   other, its input with it. A target the reviewer adds is welcome.
10. **Supply chain and release signing** (priority 2)
    ([§13](../SECURITY_MODEL.md#13-supply-chain-security),
    [Verify a release](../RELEASE_VERIFICATION.md)). The release workflow
    (`.github/workflows/release.yml`); the cosign keyless signatures on the
    image and on each archive's Sigstore bundle, and the identity a user is
    told to pin; the build provenance attestations; `SHA256SUMS`, which is
    integrity only; the SBOM; the reproducibility check; action pinning
    (row A23); `cargo audit` and `cargo deny` with their documented
    exceptions.
11. **Container image and Helm chart** (priority 2): the non-root user, the
    read-only root filesystem and dropped capabilities (row A24); the
    chart's TLS and authorization defaults and its refusals.

## Out of scope

- Properties the security model lists as **not provided**
  ([§14](../SECURITY_MODEL.md#14-security-properties-provided-vs-not-provided)):
  authorization and tenant isolation inside VTOP, public-key manifest
  signing, client-side encryption, an encrypted ledger or work directory.
  A finding that one of them is missing restates §14; a finding that the
  documentation claims one is in scope.
- Findings that need an already-compromised host, or a credential the
  security model treats as trusted: storage credentials, the state-store
  URL, the manifest MAC key. This follows the
  [security policy](../security-policy.md). What a writer to the bucket or the
  database can make VTOP commit, accept or hide **is in scope**. That such a
  writer can delete or read what its credential allows is not a finding.
- A cluster listener its operator switched to plaintext. The refusal to bind
  plaintext off loopback, the transport defaults, and the checks a plaintext
  plane still claims to make (rows R1, M3 and N4) are in scope.
- What is not built: the datagram egress transport (the seam it would use is in
  scope), engine fleet mode (several engines on one ledger) and an engine Helm
  chart ([Component status](component-status.md#not-built)).
- The systems VTOP talks to: Kafka brokers, object stores, PostgreSQL,
  Kubernetes, Prometheus, OTLP collectors, and the GitHub and Sigstore
  services themselves. How VTOP uses them is in scope.
- Test and lab tooling: the Docker lab and its public lab credentials, the
  benchmark harnesses, the live-chaos scripts, `vtop-s3-testkit`, the
  `vtop-node produce` and `verify` scenario client, and builds with the
  `failpoints` feature (CI fails if a release enables it).
- Volumetric denial of service from the network beyond the documented
  connection and session caps, physical access and social engineering.

## Threat model to test against

Start from [§1 Threat model](../SECURITY_MODEL.md#1-threat-model): the assets
(telemetry in flight and at rest, manifests, the ledger, credentials), the
adversaries and the trust boundaries. The review tests whether each control
in the [threat map](../SECURITY_MODEL.md#17-threat-map) holds against these
adversaries:

| Adversary | Can | Must not be able to |
|---|---|---|
| Network attacker | Observe and change traffic on any link | Read or change data on a link whose default is TLS (the cluster planes, the S3 client, PostgreSQL off loopback, a collector at an `https://` address); downgrade a plane or a client to plaintext; impersonate a peer |
| Holder of a CA-signed certificate for another role (for example a data node's) | Complete a TLS handshake on every plane; `admin_authorization` is enforcing | Act beyond its role: change membership, take another node's lease, produce as another principal, pull a range it neither follows nor is listed for in `transfer_peers` |
| Client that reaches the Kafka gateway | Speak the Kafka protocol to it | Crash it or exhaust it beyond its caps, or reach a topic the gateway does not serve |
| Storage tamperer without the MAC key | Overwrite, delete or replay objects, manifests and receipts | Make a batch commit unverified, make tampering pass verification or the scrub, or turn a finding into "upgrade the binary" |
| Writer with database access but without the MAC key | Edit ledger and audit rows | Edit the audit chain without `vtopctl audit verify` failing (removal from the end is a documented limit) |
| Other local user on the engine or node host (Unix) | Read files that are readable to them | Change a MAC key file, the state-store secret, the ledger, the audit file or a node's TLS key; read one outside the cases [§3](../SECURITY_MODEL.md#3-credential-handling) allows |
| Hostile source content | Send arbitrary bytes through Kafka, files or spools | Exhaust the engine's memory or escape the object tree |
| Someone outside the release workflow (a mirror, a registry, a swapped download) | Replace or alter an archive or image after it is built | Make it pass the documented verification (cosign, attestation, `SHA256SUMS`) |
| Compromised or vulnerable dependency | Run code inside the build and the engine | Have a published advisory and still pass `cargo audit` and `cargo deny`. One that nobody has reported passes: a documented limit (row A21), and the signatures do not help, since the trusted workflow signs what it built |
| Reader of logs, metrics, spans or audit records | Read everything the engine and the nodes emit | Find a credential in it (rows A20, I5). Redaction is by pattern, a documented limit |
| Operator with a valid certificate, or an object-store credential wider than needed | Run every cluster-scoped command; read or delete what the credential allows | Act without an attributable record on the admin plane (rows I6, I7). Nothing in VTOP limits either one's reach (rows I7, A14) |

What the table assumes:

- **Links whose default is not TLS:** the Kafka source (it warns off loopback),
  the Kafka gateway and its link to an external cluster, and the `/metrics`
  endpoints of the engine and the node.
- **An enforcing `admin_authorization`** is the chart's default. A hand-written
  node config without the block accepts every certificate the CA signed as an
  operator's, and warns at startup (row M2).
- **The two rows "without the MAC key"** need a MAC key configured. Without one
  the manifest's hash and the audit chain detect corruption, not tampering (rows
  A6, I2). The storage row also needs `require_strong_verification` left on.

The project rule from the [security policy](../security-policy.md) applies to
the result: anything that lets an attacker cause one of the outcomes VTOP
exists to prevent is at least high, whatever its score. Those outcomes are a
source position committed without verified data, a lost or silently skipped
range, an acknowledged record lost, corruption that passes verification, and
the deletion of source bytes that were not archived.

The known gaps are listed in [§17.9](../SECURITY_MODEL.md#179-gaps). A gap
listed there is still a finding if the reviewer judges it more serious than
the model says, and a gap missing from the list is a finding of its own.

## Build and run a test cluster

Use the [review target](#taking-this-on) you picked. Every step below runs on the
reviewer's own machines: a Linux host with Docker is enough for all but step 4.

1. **Get the binaries.** Either download the release and verify it as in
   [Verify a release](../RELEASE_VERIFICATION.md), or build from source at
   the pinned commit ([Building from source](../install/from-source.md)):

    ```bash
    cargo build --release --locked                          # vtopctl and vtop-node, with the Kafka source
    cargo build --release --locked -p vtop-cli --features postgres   # vtopctl with the PostgreSQL ledger
    ```

2. **The archive engine with Kafka and an S3 store.** The Docker lab runs
   Kafka, MinIO, seeded telemetry and the engine on one machine, bound to
   loopback ([Quick start](../getting-started/quickstart.md)):

    ```bash
    docker compose up -d
    ```

    The lab is the weakest configuration. For one closer to production, add
    TLS and SASL to Kafka ([Kafka](../install/kafka.md)), a manifest MAC key
    ([Rotate the manifest MAC key](../operate/manifest-key-rotation.md)),
    object versions and Object Lock
    ([S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md)) and a PostgreSQL ledger
    ([Single engine with PostgreSQL](../deploy/postgresql.md)), and check the
    result with `vtopctl validate --strict`.

3. **A three-node cluster plane on one Linux host.** The live-chaos harness
   mints a CA and leaf certificates
   ([`scripts/live-chaos/gen-certs.sh`](../../scripts/live-chaos/gen-certs.sh)),
   writes node configs and starts real processes over mTLS
   ([Live chaos validation](../LIVE_CHAOS_VALIDATION.md#build-and-run)):

    ```bash
    CHAOS_KEEP=1 bash scripts/live-chaos/scenarios/00-bringup.sh
    ```

    It runs `target/release/vtop-node` and `target/release/vtopctl` of the
    checkout. For downloaded binaries, set `CHAOS_VTOP_NODE` and `CHAOS_VTOPCTL`
    to their paths. The host needs bash, openssl, curl, `python3`, GNU `timeout`,
    a C compiler, `unshare`, `ip`, `iptables`, and unprivileged user and mount
    namespaces.

    The scenario stops its nodes when it ends; `CHAOS_KEEP=1` keeps the work
    directory, with the certificates and every node and admin config, for
    starting the nodes again by hand (`vtop-node meta --config`,
    `vtop-node data --config`). Scenario `11-admin-authorization.sh` shows
    the admin policy. The bring-up starts no Kafka gateway: scenario
    `16-kafka-gateway.sh` does.

4. **On Kubernetes.** The chart and its TLS Secrets are described in
   [Kubernetes with Helm](../deploy/kubernetes.md);
   [`scripts/k8s-smoke.sh`](../../scripts/k8s-smoke.sh) installs it in four
   shapes (standalone, a second release beside it, replicated, and separate
   metadata and data tiers) against a cluster the reviewer provides, from an
   image built with `docker build -t vtop-engine:local -f docker/Dockerfile .`.
   It installs no gateway and no plaintext plane: CI only renders those values files
   (`replicated-kafka-values.yaml` and `plaintext-values.yaml` under
   `helm/vtop/ci/`), so install them by hand.

## Rules of engagement

- Test only systems you own or are allowed to test.
- The project's shared systems are not targets: its GitHub Actions runs, its
  cloud accounts and buckets, its container registry, its documentation site.
  Read the workflows; to run one, fork the repository.
- No deployment of a VTOP user is a target, nor are GitHub and Sigstore.
- Do not access, change or delete other people's data.

## Findings: how they are reported and tracked

**Severity.** CVSS v3.1 base score bands, as the
[security policy](../security-policy.md) uses them: critical 9.0 to 10.0,
high 7.0 to 8.9, medium 4.0 to 6.9, low 0.1 to 3.9, raised to at least high
by the project rule above. Each finding gives its vector string. A
hardening note with no attack is *informational*.

**Each finding carries:** an ID that starts with its package (`P4-1`, `P4-2`,
...), a title, the severity and vector, the component and files at the pinned commit, the adversary from
the table above, the steps or a test that shows it, the impact, and a
recommendation.

**Reporting.** Every finding with a severity, a low one included, is reported
privately through
[GitHub private vulnerability reporting](https://github.com/allamiro/vtop-engine/security/advisories/new),
one advisory per finding, as the [security policy](../security-policy.md)
describes; its coordinated-disclosure terms and its targets for a reply and a
fix apply. Only informational notes go straight into the report. No detail of an
unfixed finding goes into a public issue, pull request, discussion or comment.

**Disposition.** Every finding ends in one of these:

| Status | Meaning | Required for high and critical |
|---|---|---|
| Fixed | Merged with a test that fails without the fix, and released; the advisory is published | The release, the pull request and the test |
| Accepted | Not fixed, with the reason, the residual risk, any compensating control, and the date it is looked at again | Written by the maintainer on #730, without exploit detail until the advisory is published |
| Disputed | The maintainer and the reviewer disagree | Both views in the report; counts as open for D1 while either side rates it high or critical |

D1 is met when published reports together cover P1 to P6 and each high and
critical finding is fixed or accepted in writing on #730.

**The report** names its author and gives the pinned commit and release, the
dates, what was examined and how, **what was not examined**, the findings table
with each status, and a retest of the fixed findings.

**Handing it over.** Send the draft privately, in an advisory of its own titled
`Security review: P4` (your package's number), through the same form. A public
pull request with the report is right only when the report holds no unfixed
finding. The report is published in the repository under `docs/`, redacted if
need be, and linked from the D1 row of the [release gate](release-gate.md).

## What is ready, and what is agreed at the start

Checked on 2026-12-24.

- [x] **This brief**, with the scope, the work packages, the rules of engagement
      and the way findings are handled.
- [x] **Private vulnerability reporting**, the channel above, is switched on for
      the repository.
- [ ] A **named, independent reviewer** for each package. Nobody has come forward
      yet.
- [ ] The **review target**: the release the reviewer picked, and its commit,
      written on #730 or at the top of the report. Changes merged during the
      review are out of its scope unless both sides agree to add them.
- [ ] The **decision** on each finding: fixed or accepted, in writing on #730, for
      every high and critical one.
- [ ] The **reports**, published and linked from the release gate.

Questions go on #730, or into the private advisory when they touch a finding. The
maintainer answers them; no time is promised beyond the security policy's targets
for a report. No test machines are provided. Object Lock can be tested against the
lab's MinIO.

The review has not started. The ladder in #714 placed it in 0.11 and 0.12; it now
has to finish before `1.0.0-rc.1`, which needs this criterion met
([the rule](release-gate.md#the-rule)).

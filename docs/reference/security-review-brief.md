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
No private design material is needed: with the pinned release and a test
environment (see [what the maintainer must provide](#what-the-maintainer-must-provide)),
a reviewer can start from these. Treat any claim on this page as something
to test, not as a finding already made.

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
names; priority 2 is in scope as time allows.

### Planes and endpoints

| Listener or client | Default port | Who connects | Transport and identity | Read first | Priority |
|---|---|---|---|---|---|
| Metadata peer plane (Raft) | 9100 | Other metadata voters | TLS 1.3, mutual; the leaf CN is the Raft node id, a safety input | [§2 Native broker transport](../SECURITY_MODEL.md#native-broker-transport); `crates/vtop-meta/src/transport/` | 1 |
| Metadata admin plane (`vtopctl meta`) | 9200 | Operators, and data nodes for their own lease | TLS 1.3, mutual; `admin_authorization` maps operator CNs; a node may act on its own lease only | [§2](../SECURITY_MODEL.md#native-broker-transport); `crates/vtop-meta/src/transport/admin.rs` | 1 |
| Replica plane | 9300 | Data nodes of a range | TLS 1.3, mutual; the leaf CN is the node UUID | `crates/vtop-broker/src/replication/`; `crates/vtop-node/src/data_node.rs` | 1 |
| Native produce and fetch | 9400 | Producers and consumers | TLS 1.3, mutual; the leaf CN must equal the node's `principal_id` | `crates/vtop-broker/src/lib.rs`; `crates/vtop-node/src/native_auth.rs` | 1 |
| Kafka gateway | 9092 in the chart | Stock Kafka clients | **No TLS and no SASL** (threat map row K2); loopback unless `any_interface`; the chart requires `acknowledgeUnauthenticated` | [Native cluster plane](../deploy/cluster-plane.md#the-kafka-gateway); `crates/vtop-kafka/src/` | 1 |
| Node `/metrics`, `/healthz`, `/readyz` | 9500 | Scrapers and probes | Unauthenticated by default; TLS 1.3 with an optional client CA (`observability.tls`) | [Node endpoints and metrics](../NODE_OBSERVABILITY.md) | 2 |
| Engine `/metrics`, `/healthz`, `/readyz` | `VTOP_METRICS_ADDR` | Scrapers and probes | Unauthenticated; TLS with `VTOP_METRICS_TLS_CERT`/`_KEY`, mutual with `VTOP_METRICS_TLS_CLIENT_CA` | [Metrics and alerts](../operate/monitoring.md#turn-on-the-endpoint); `crates/vtop-observe/` | 2 |
| Engine to Kafka (client) | - | The engine | librdkafka; TLS and SASL when configured, a warning when not | [§2 TLS for Kafka](../SECURITY_MODEL.md#tls-for-kafka); `crates/vtop-adapters/` | 1 |
| Engine to the object store (client) | - | The engine | AWS SDK over rustls; SigV4 | [§2](../SECURITY_MODEL.md#tls-for-s3-compatible-endpoints); `crates/vtop-upload/` | 1 |
| Engine to PostgreSQL (client) | - | The engine | `sslmode=verify-full` required off loopback | [§2](../SECURITY_MODEL.md#tls-for-postgresql-state-stores); `crates/vtop-state/` | 1 |
| Engine and node to an OTLP collector (client) | - | Off until configured | rustls; headers from `OTEL_EXPORTER_OTLP_HEADERS` | [§2 OpenTelemetry export](../SECURITY_MODEL.md#opentelemetry-export-683) | 2 |

The ports are the Helm chart's defaults; a hand-written node config sets its
own. The transports differ by listener:

- the four cluster planes (peer, admin, replica, native) each have a node
  config knob that defaults to `tls`; `plaintext` binds only to loopback,
  and `plaintext-on-any-interface` must be spelled out. A plane in
  plaintext authenticates no peer, so what can reach it is its only gate.
  In the chart that gate exists only with `networkPolicy.enabled: true`
  (off by default): the policy then admits the peer plane from the
  release's own pods only, and the admin, replica and native planes from
  those pods and from the peers listed in `networkPolicy.clientFrom`. The
  chart can render that shape (`helm/vtop/ci/plaintext-values.yaml`);
- the Kafka gateway has no TLS and no SASL at all;
- the node's observability endpoint is plaintext unless `observability.tls`
  is set, and the engine's unless `VTOP_METRICS_TLS_CERT` and `_KEY` are.
  A TLS setting that is set but wrong disables the endpoint rather than
  serving it in plaintext ([§2](../SECURITY_MODEL.md#native-broker-transport)).

### Topics

1. **TLS.** Every first-party rustls endpoint (the cluster planes,
   `/metrics`, the OTLP client) names rustls's aws-lc-rs provider where it
   is built, and so does the AWS SDK's S3 client, with rustls's own group
   order (#975; [§16.2](../SECURITY_MODEL.md#162-delegated-primitives-an-external-library-chooses-and-implements)).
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
   SQLite file permissions; the audit chain and `vtopctl audit verify`.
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
   and timeouts. Least privilege is a known gap (row A14).
7. **Secrets.** Secret-file permission checks, redaction in logs, errors,
   metric labels, audit records, spans and `vtopctl validate --print-effective`
   ([§3](../SECURITY_MODEL.md#3-credential-handling),
   [§11](../SECURITY_MODEL.md#11-secret-redaction)).
8. **The cryptographic inventory**
   ([§16](../SECURITY_MODEL.md#16-cryptographic-primitive-inventory)): is each
   primitive used as the table says, and is its proposed class right?
   Question Q1 there (are the unkeyed BLAKE3 content commitments a security
   function?) is open and in scope.
9. **Decoders.** Everything that parses bytes an adversary can reach: wire
   frames, Kafka requests and record batches, manifests, receipts, segments,
   ledger rows and audit records. The fuzz targets under
   `fuzz/fuzz_targets/` run nightly against `main`, not against the pinned
   commit, so a decoder that changed between the two has not had that
   coverage: run the targets at the pinned commit, or record that they were
   not run. A target the reviewer adds is welcome.
10. **Supply chain and release signing**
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
  [security policy](../security-policy.md).
- A cluster listener its operator switched to plaintext. The refusal to bind
  plaintext off loopback, and the transport defaults, are in scope.
- What is not built: the datagram egress transport, engine fleet mode (several
  engines on one ledger) and an engine Helm chart
  ([Component status](component-status.md#not-built)).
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
| Network attacker | Observe and change traffic on any link | Read or change data on a link left at its TLS default; downgrade a plane or a client to plaintext; impersonate a peer |
| Holder of a CA-signed certificate for another role (for example a data node's) | Complete a TLS handshake on every plane | Act beyond its role: change membership, take another node's lease, produce as another principal, pull a range it does not follow |
| Client that reaches the Kafka gateway | Speak the Kafka protocol to it | Crash it or exhaust it beyond its caps, or reach a topic the gateway does not serve |
| Storage tamperer without the MAC key | Overwrite, delete or replay objects, manifests and receipts | Make a batch commit unverified, make tampering pass verification or the scrub, or turn a finding into "upgrade the binary" |
| Writer with database access but without the MAC key | Edit ledger and audit rows | Edit the audit chain without `vtopctl audit verify` failing (removal from the end is a documented limit) |
| Other local user on the engine or node host | Read files that are readable to them | Read or change keys, the ledger, the state-store secret or the audit file |
| Hostile source content | Send arbitrary bytes through Kafka, files or spools | Exhaust the engine's memory or escape the object tree |
| Someone outside the release workflow (a mirror, a registry, a swapped download) | Replace or alter an archive or image after it is built | Make it pass the documented verification (cosign, attestation, `SHA256SUMS`) |
| Compromised or vulnerable dependency | Run code inside the build and the engine | Go unnoticed by the dependency checks (`cargo audit`, `cargo deny`); the signatures do not help here, since the trusted workflow signs what it built |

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

Use the commit or release the review is pinned to. Every step below runs on
the reviewer's own machines.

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

    For a configuration closer to production (TLS to Kafka, a manifest MAC
    key, versioning, Object Lock, PostgreSQL), follow
    [Your first real archive](../getting-started/first-archive.md) and
    [Single engine with PostgreSQL](../deploy/postgresql.md), and check the
    result with `vtopctl validate --strict`.

3. **A three-node cluster plane on one Linux host.** The live-chaos harness
   mints a CA and leaf certificates
   ([`scripts/live-chaos/gen-certs.sh`](../../scripts/live-chaos/gen-certs.sh)),
   writes node configs and starts real processes over mTLS
   ([Live chaos validation](../LIVE_CHAOS_VALIDATION.md#build-and-run)):

    ```bash
    cargo build --release -p vtop-node -p vtop-cli --no-default-features
    CHAOS_KEEP=1 bash scripts/live-chaos/scenarios/00-bringup.sh
    ```

    The scenario stops its nodes when it ends; `CHAOS_KEEP=1` keeps the work
    directory, with the certificates and every node and admin config, for
    starting the nodes again by hand (`vtop-node meta --config`,
    `vtop-node data --config`). Scenario `11-admin-authorization.sh` shows
    the admin policy and scenario `16-kafka-gateway.sh` the gateway.

4. **On Kubernetes.** The chart and its TLS Secrets are described in
   [Kubernetes with Helm](../deploy/kubernetes.md);
   [`scripts/k8s-smoke.sh`](../../scripts/k8s-smoke.sh) installs it in three
   shapes against a cluster the reviewer provides, from an image built with
   `docker build -f docker/Dockerfile`. The values files under
   `helm/vtop/ci/` at the pinned commit include a replicated range and the Kafka gateway.

5. **The repository's own checks**, for orientation:
   `python3 scripts/check-threat-map.py --lines` prints the current
   `file:line` of every control and test the threat map names.

## Findings: how they are reported and tracked

**Severity.** CVSS v3.1 base score bands, as the
[security policy](../security-policy.md) uses them: critical 9.0 to 10.0,
high 7.0 to 8.9, medium 4.0 to 6.9, low 0.1 to 3.9, raised to at least high
by the project rule above. Each finding gives its vector string. A
hardening note with no attack is *informational*.

**Each finding carries:** an ID (`SR-1`, `SR-2`, ...), a title, the severity
and vector, the component and files at the pinned commit, the adversary from
the table above, the steps or a test that shows it, the impact, and a
recommendation.

**Reporting.** A finding of medium or above that is exploitable in a
supported release is reported privately through
[GitHub private vulnerability reporting](https://github.com/allamiro/vtop-engine/security/advisories/new),
one advisory per finding, as the [security policy](../security-policy.md)
describes, and keeps to its coordinated-disclosure terms. Low and
informational findings may go straight into the report. Nothing about an
unfixed finding of medium or above goes into a public issue, pull request
or comment.

**Disposition.** Every finding ends in one of these:

| Status | Meaning | Required for high and critical |
|---|---|---|
| Fixed | Merged with a test that fails without the fix, and released; the advisory is published | The release, the pull request and the test |
| Accepted | Not fixed, with the reason, the residual risk, any compensating control, and the date it is looked at again | Written by the maintainer on #730, without exploit detail until the advisory is published |
| Disputed | The maintainer and the reviewer disagree | Both views in the report; counts as open for D1 |

D1 is met when the report is published and every high and critical finding
is fixed or accepted, as the release gate's row states.

**The report** gives the pinned commit and release, the dates, what was
examined and how, **what was not examined**, the findings table with each
status, and a retest of the fixed findings. It is published in the repository
under `docs/`, redacted where a finding is not yet fixed, and linked from the
D1 row of the [release gate](release-gate.md).

## What the maintainer must provide

- [ ] A **named, independent reviewer**: a person or firm that has not
      contributed to the code under review, with the contract and budget.
- [ ] The **pinned commit** and the release built from it, written at the
      top of the report. Changes merged during the review are out of its
      scope unless both sides agree to add them.
- [ ] This brief, a kick-off call, and a **technical contact** who answers a
      question within two working days.
- [ ] **Private vulnerability reporting** enabled on the repository (it is
      the channel above), and an agreed way to share private findings with
      the reviewer.
- [ ] A **test environment**, or the budget for the reviewer's own: a Linux
      host for the cluster plane (bash, openssl, curl, a C compiler,
      `unshare`, `ip`, `iptables`, and unprivileged user and mount
      namespaces), Docker for the lab, and optionally a Kubernetes cluster.
      An object store with Object Lock if the reviewer is to test against a
      real one; MinIO in the lab is enough otherwise.
- [ ] **Rules of engagement** in writing: what the reviewer may test (only
      their own or provided systems), what they may not (any system of the
      project's users, GitHub or Sigstore themselves), and the reporting
      deadlines.
- [ ] The **decisions** on each finding: fixed or accepted, in writing on
      #730, for every high and critical one.
- [ ] The **publication terms**: that the report will be published, what may
      be redacted and until when, and how the reviewer is credited.
- [ ] The **schedule**. The ladder in #714 puts the review in 0.11 and 0.12
      so that its findings land before the release candidate.

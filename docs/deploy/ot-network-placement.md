# OT network placement: zones, conduits and one-way links

Where the archive engine sits in an operational technology (OT) network, which
connections it needs, and how to write those down for an IEC 62443 zones and
conduits design or a Purdue model architecture. It also covers the one-way
(data diode) pattern. The engine's own deployment is on
[Industrial edge sites](industrial-edge.md); its credentials, private CA and
proxy are on [Store credentials, private CAs and proxies](store-identity.md).

!!! note "No certification or compliance claim"

    VTOP is not certified against IEC 62443 or any other standard, and using
    it does not make a system compliant. This page lists the facts an
    integrator needs to place the engine in a zone and to define its conduits.
    The risk assessment, the zone and conduit design, the target security
    levels and the evidence for them are the asset owner's and the
    integrator's. The standards' text is not public, and this page does not
    quote their requirements.

## The engine's network surface

Everything below is what the code opens. Nothing else is connected to or
listened on.

| Direction | Peer | When | Protocol | Notes |
|---|---|---|---|---|
| Outbound | Object store | Always (`upload.backend: s3_native`) | HTTPS (TLS), SigV4-signed | Upload, then verification (a HEAD, or a GET for a read-back). `verify_tls: true` (the default) refuses a plaintext `http://` endpoint. Through an HTTP proxy when `HTTPS_PROXY` is set ([proxies](store-identity.md#proxies)). |
| Outbound | Credential endpoints of the AWS SDK chain | Only for the credential source in use | HTTPS, or HTTP to a link-local or loopback endpoint | STS for web identity or SSO; the container credentials endpoint; the EC2 instance metadata service at `169.254.169.254`, tried last unless `AWS_EC2_METADATA_DISABLED=true` ([credentials](store-identity.md#credentials)). |
| Outbound | Kafka brokers | With `sources.kafka` | Kafka protocol, TLS and SASL or mutual TLS as configured | A plaintext listener that is not on loopback is warned about at every start. |
| Outbound | PostgreSQL | With a PostgreSQL ledger | PostgreSQL over TLS, `sslmode=verify-full` | A SQLite ledger is a local file and opens no connection. |
| Outbound | OTLP collector | Only when `OTEL_EXPORTER_OTLP_ENDPOINT` (or a per-signal endpoint) is set | HTTP/protobuf, TLS for `https://` | Spans and metrics, redacted; no record content ([OpenTelemetry export](../SECURITY_MODEL.md#opentelemetry-export-683)). |
| Outbound | DNS | Always | DNS | To resolve the peers above (not the store's name when a proxy is used). |
| Inbound | Prometheus scraper | Only when `VTOP_METRICS_ADDR` is set | HTTP, or TLS 1.3 with optional client certificates | `/metrics`, `/healthz`, `/readyz`. Nothing listens unless it is set ([environment variables](../configure/basics.md#environment-variables)). |

Local, not network: the file and syslog spool sources read local paths, and
the SQLite ledger and work directory are local files. The engine accepts no
connection from a data source: sources are read, never received.

## Purdue model placement

NIST SP 800-82 Rev. 3, section 5.2.3.1, describes organising OT network
segmentation by the Purdue model, ISA-95 levels or a three-tier IIoT
architecture, with a DMZ as an enforcement boundary between segments, and
firewall rules that permit connections only between adjacent levels
([NIST SP 800-82r3](https://csrc.nist.gov/pubs/sp/800/82/r3/final)). Two
placements suit the engine:

- **In the DMZ between site operations (Level 3) and the enterprise
  (Level 4)**, sometimes called Level 3.5. Collectors and historians at
  Level 3 push files to a spool, or records to Kafka, in the DMZ; the engine
  reads them there and connects outward to the store. Nothing in Level 3
  needs a route to the store, and nothing outside reaches into Level 3.
- **At Level 3**, beside the historian, when the spool cannot leave that
  level. The engine then needs an outbound path through the DMZ to the store,
  normally a forward proxy in the DMZ (`HTTPS_PROXY`), so the Level 3 host
  never talks to the internet directly.

The engine has no business at Levels 0 to 2. It does not talk to devices or
controllers, and it is not a real-time component.

## Zones and conduits

IEC 62443-3-2 (security risk assessment for system design) partitions a
system into zones and assigns the conduits between them
([ISA/IEC 62443 series](https://www.isa.org/standards-and-publications/isa-standards/isa-iec-62443-series-of-standards)).
The engine host belongs in the zone of the spool or Kafka it reads. Its
conduits, as an integrator would list them:

| Conduit | From | To | Carries | What VTOP contributes | What the operator provides |
|---|---|---|---|---|---|
| Collection | Collectors, historian (Level 3 zone) | Spool or Kafka (the engine's zone) | Process data | Nothing: this is the collector's or the diode's transfer. VTOP does not authenticate sources or check what arrives in the spool. | The transfer, its authentication and its integrity. File permissions on the spool. |
| Archive | Engine | Object store (enterprise or cloud zone) | Objects, manifests | TLS with certificate verification that cannot be turned off; SigV4 request signing; the store's SHA-256 of each object compared with the engine's before the source position moves; optional manifest MAC, Object Lock and SSE ([tamper evidence](../reference/tamper-evidence.md)). | The firewall or proxy rule (one destination, TCP 443); least-privilege store credentials ([security model §5](../SECURITY_MODEL.md#5-object-storage-permissions-and-least-privilege)); the CA trusted for the store. |
| Telemetry (optional) | Engine | OTLP collector | Traces and metrics, redacted | Outbound only; no listener. | The collector, and TLS for an off-host one. |
| Monitoring (optional) | Prometheus | Engine | Metrics scrape | TLS 1.3 and client certificates when configured. Read-only endpoints. | Whether to open it at all; the scraper's certificate. |
| State (optional) | Engine | PostgreSQL | The ledger | `sslmode=verify-full` required for a remote database. | The database, its CA and its identities ([PostgreSQL deployment](../POSTGRES_DEPLOYMENT.md)). |

What VTOP does not provide in any zone: authentication or authorisation of
the data sources, access control on the spool, encryption of the local ledger,
work directory or spool (use disk encryption), and any control over the
collectors or the network devices that enforce the conduits.

## One-way links (data diodes)

A data diode lets data leave a network and nothing come back. NIST
SP 800-82r3 describes unidirectional gateways as hardware that permits data
to flow one way and "is physically unable to send any information at all back
to the source network", with software that replicates databases and emulates
protocol servers (glossary, and appendix E.1.2). The UK NCSC notes that "a
diode solely ensures data directionality", and that a diode feeding software
parsers on the trusted side is not a cross-domain solution
([NCSC secure connectivity, principle 5](https://www.ncsc.gov.uk/collection/operational-technology/secure-connectivity/principle-5)).

VTOP's verification needs a return path: after each upload the engine asks
the store what it holds (a HEAD request, or a GET), and moves the source
position only on the answer. So the engine cannot sit on the sending side of
a diode with the store on the far side. There is no mode that commits without
verifying, and there will not be one.

The pattern that works puts the engine on the **receiving** side:

```text
 OT zone (sending side)          | diode |   receiving side
 collector -> diode sender  ===>  one-way  ===> diode receiver -> spool -> VTOP engine -> object store
                                                (writes files)            (verifies here)
```

- The diode's own software carries the data across and writes files on the
  receiving side. Have it write each file under a temporary name and rename it
  when complete, and point the engine's file source at the finished names,
  with `whole_file: true` and `delete_after_commit: true`, as for
  [historian exports](industrial-edge.md#historian-exports-read-whole).
- **The diode leg is not verified by VTOP.** What the engine proves is that
  the stored object holds exactly the bytes that were in the receiving-side
  spool. It cannot tell whether those bytes are what left the OT zone: a file
  the diode transfer lost, truncated or altered arrives in the spool as it
  is, and is archived and verified as it is. Integrity across the diode, such
  as digests computed on the sending side and checked on the receiving side
  before a file is released into the spool, is the diode transfer's job. VTOP
  does not read or check such digests.
- Nothing needs to cross back into the OT zone for VTOP: the engine, its
  ledger and its credentials all stay on the receiving side.

VTOP is not a diode transport and not a cross-domain solution.

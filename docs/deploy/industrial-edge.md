# Industrial edge sites

One engine at a remote facility (a plant, a substation, a well site, a
vessel) that archives sensor and process data to object storage over a slow,
unreliable or metered uplink. This page covers the ways data gets to the
engine, an example profile for a small gateway, how to size the spool the
data waits in, and what is not shown yet.

Where the engine sits in an OT network, and the one-way (data diode) pattern,
are on [OT network placement](ot-network-placement.md). How the engine gets
store credentials, trusts a private CA and uses a proxy are on
[Store credentials, private CAs and proxies](store-identity.md).

!!! warning "Prototype, and not yet shown on edge hardware"

    VTOP is a prototype ([component status](../reference/component-status.md)).
    No edge deployment has been run, and its memory, CPU and flash writes on
    an ARM board have not been measured. The profile below is chosen by
    arithmetic from the code's limits, not from a measurement. See
    [What is not shown yet](#what-is-not-shown-yet).

## What VTOP does here, and what it does not

VTOP does not speak MQTT, OPC UA, Modbus or a historian's protocol. It reads
three kinds of source: Kafka topics, files, and syslog spools
([`sources`](../configure/reference.md#sources)). At an edge site, something
else collects the data and writes it to one of those. VTOP is the part after
that: it uploads what was written, verifies the stored copy, and only then
moves its position in the source.

| VTOP does | VTOP does not |
|---|---|
| Archive finished files from a local spool, byte for byte ([`whole_file`](../configure/reference.md#sourcesfile)), and delete each one only after a verified commit covers it. | Collect from devices, PLCs or historians. Use a collector or the vendor's gateway. |
| Read a Kafka topic that an MQTT bridge writes to, and commit the consumer offset only after verification. | Hold a queue of its own, or drop data to make room in one. |
| Wait out an outage of any length: the data stays in the source, and the engine resumes from its ledger. | Report when a reading was taken, for file and spool sources: objects are filed under the time the batch was sealed (see [limitations](#what-is-not-shown-yet)). |
| Cap its upload body rate (`upload.max_egress_bytes_per_second`). | Keep to a byte budget per day or month, or upload only in a time window. |
| Push its traces and metrics outbound over OTLP, with no listener opened. | Run as a real-time or control-loop transport: a batch is sealed after `batching.max_batch_age_seconds` at the latest, and then uploaded and verified. |

## Why VTOP never drops data it has not verified

Most edge buffers are bounded queues that throw data away when they are full,
usually the oldest first:

- Fluent Bit with filesystem buffering: when an output reaches its
  `storage.total_limit_size`, "the oldest chunk from its queue will be
  discarded to make room for new data"
  ([buffering and storage](https://docs.fluentbit.io/manual/administration/buffering-and-storage)).
- Telegraf: per output, "by default, the oldest metrics are overwritten in
  favor of new ones when the buffer fills up"
  ([configuration](https://github.com/influxdata/telegraf/blob/master/docs/CONFIGURATION.md)).

That is a sound choice for a live dashboard. It is the wrong one for an
archive that must say what it holds: after a long outage, the dropped part is
simply missing, and nothing downstream can tell.

VTOP has no queue to overflow. The source is the buffer, and the engine's rule
is that a source position never moves before the stored copy is verified
(`SOURCE_COMMITTED` is forbidden until `VERIFIED`; see
[How it works](../concepts/how-it-works.md)). What that means for each source:

- **Files.** The engine never deletes a source file unless
  `delete_after_commit` is set. With it, a file is deleted only after a
  committed batch covers it to its end, it has stayed unwritten for
  `delete_quiet_seconds`, and the engine holds a Linux write lease proving no
  process has it open ([`sources.file`](../configure/reference.md#sourcesfile)).
- **Kafka.** Offsets are committed only after verification
  (`enable_auto_commit: true` is refused). The broker's retention still
  applies: records it deletes before the engine reads them are counted in
  `vtop_retention_lost_records_total`, which pages
  ([VtopRetentionLoss](../operate/runbooks.md#vtopretentionloss)).
- **The work directory** holds only staging copies of batches in flight. A
  failed batch, or a crash, is replayed from the source; `engine.work_max_bytes`
  removes staging a crash left behind, never source data.

The cost is that during an outage the spool grows, and the spool's disk is the
limit. When it is full, it is the collector's write that fails, and the
collector's own buffer policy decides what happens next. That is why the spool
must be sized ([below](#sizing-the-spool)) and why the collector must be
configured not to delete or overwrite data the engine has not archived yet.

## Getting the data in

Three paths, each ending in a source VTOP reads. The VTOP side of each is the
file or Kafka source as documented and tested. The collector configurations
are taken from the collectors' own documentation, linked beside them; the
project has not run these collectors end to end with VTOP.

### A collector writing rotated files to a spool

The collector writes to a live file and renames it when it reaches a size.
The engine reads only the renamed (finished) files, each as one whole record,
and deletes each after its commit. A file is never read while it is still
being written.

With Fluent Bit's [file output](https://docs.fluentbit.io/manual/pipeline/outputs/file),
in the classic configuration format:

```text
[OUTPUT]
    Name             file
    Match            *
    Path             /var/spool/vtop/collector
    File             metrics.log
    Format           plain
    Rotate           On
    Rotate_Max_Size  2M
    Rotate_Max_Files 10000
```

- `Format plain` writes each record as JSON, without a tag or timestamp
  prefix.
- A rotated file is named `metrics.log.<YYYYMMDD_HHMMSS_XXXXXXXX>`, with a
  `.gz` suffix while `rotate_gzip` is on (its default). The profile's pattern
  `/var/spool/vtop/collector/*.log.*` matches those names and not the live
  `metrics.log`. A gzipped file is archived as it is, byte for byte.
- `Rotate_Max_Size` must stay below the profile's `batching.max_bytes`
  (4 MiB): a whole file larger than that is refused, and stays in the spool
  unread, until `max_bytes` is raised.
- **Fluent Bit deletes the oldest rotated file once there are
  `rotate_max_files` of them** (default 7), whether or not VTOP has archived
  it. In normal running VTOP deletes each archived file, so few accumulate;
  during an outage they pile up. Set the limit to more files than the longest
  outage produces, as in [Sizing the spool](#sizing-the-spool).
- Check that the Fluent Bit release you run documents these keys: rotation
  is described on the current documentation page.

Any collector that writes finished files under a name the pattern can tell
from the live one works the same way. Telegraf's `outputs.file` can rotate
(`rotation_max_size`, and `rotation_max_archives = -1` so it never deletes
one), but its documentation does not state the rotated file's name, so check
it on your release before writing the pattern
([outputs.file](https://github.com/influxdata/telegraf/blob/master/plugins/outputs/file/README.md)).

### An MQTT broker bridged to Kafka

The bridge subscribes to the broker and produces to a Kafka topic; the engine
reads the topic with its Kafka source. Kafka is then the buffer, bounded by
the topic's retention rather than by a count of messages, and the engine
commits offsets only after verification.

With Telegraf as the bridge (`inputs.mqtt_consumer` to `outputs.kafka`):

```toml
[[inputs.mqtt_consumer]]
  servers = ["ssl://mqtt.site.internal:8883"]
  topics = ["plant/#"]
  qos = 1
  persistent_session = true
  client_id = "vtop-bridge-site-01"
  data_format = "json"

[[outputs.kafka]]
  brokers = ["kafka.site.internal:9093"]
  topic = "plant-telemetry"
  required_acks = -1
  enable_tls = true
  tls_ca = "/etc/telegraf/site-ca.pem"
```

- `qos = 1` with `persistent_session = true` and a fixed `client_id` lets the
  broker keep messages the bridge has not acknowledged across a restart; the
  [mqtt_consumer documentation](https://github.com/influxdata/telegraf/blob/master/plugins/inputs/mqtt_consumer/README.md)
  says to enable the persistent session with QoS 1 or 2, and that it needs
  `client_id`.
- `required_acks = -1` waits for every in-sync replica, and `enable_tls`
  with `tls_ca` makes the bridge speak TLS to the same listener the engine
  uses below, trusting the site's CA; the output is plaintext unless
  `enable_tls` is set, whatever the port
  ([outputs.kafka](https://github.com/influxdata/telegraf/blob/master/plugins/outputs/kafka/README.md)).
- While Kafka is down, Telegraf's own output buffer fills and then overwrites
  its oldest metrics, as quoted above. Keep Kafka on the site network, beside
  the engine, so it is the uplink that fails, not Kafka.

A broker's own Kafka integration or a Kafka Connect MQTT source does the same
job; the engine sees only the topic. On the engine:

```yaml
sources:
  kafka:
    enabled: true
    bootstrap_servers:
      - kafka.site.internal:9093
    consumer_group: vtop-engine
    topic_include_regex: "^plant-telemetry$"
    security_protocol: ssl
    ssl_ca_location: /etc/vtop/site-ca.pem
```

Set the topic's `retention.ms` and `retention.bytes` to cover the longest
uplink outage, as for the spool below, and alert on
`vtop_retention_lost_records_total`.

### Historian exports read whole

A historian or SCADA system that exports CSV files on a schedule: point the
file source at the export directory with `whole_file: true`, so that each
export is archived as one byte-exact object.

- **Write each export under another name and rename it into place** when it
  is complete (in the same filesystem, where a rename is atomic): for
  example, export to `/var/spool/vtop/historian/incoming/report.csv.part` and
  rename to `/var/spool/vtop/historian/report.csv`. A whole-file read takes
  everything the file holds at that moment; if the export is still being
  written, the engine archives the part written so far, and the rest later as
  a further object, splitting the export between objects at any byte. The
  code reads from the cursor to the end of the file
  (`crates/vtop-adapters/src/file_source.rs`, `read_opened`), and a file that
  grows is read again from where the last read ended (the test
  `a_markers_tail_is_the_page_of_the_file_that_ends_at_its_end` appends to a
  file between reads in whole-file mode).
- **Do not use line mode for CSV.** Line by line, a large export is cut across
  batches, and only the first object carries the header row.
- **Each export must fit in `batching.max_bytes`.** A larger one is refused
  with an error naming the file and stays in the directory, unread, counted in
  `vtop_source_read_errors_total`. If your exports are larger, raise
  `max_bytes`, and see what that does to verification under
  [Verification without reading the object back](#verification-without-reading-the-object-back).

## The edge profile

[`examples/industrial-edge/config.yaml`](../../examples/industrial-edge/config.yaml)
is a complete config for one gateway reading a spool of finished files. CI
parses and validates it (`crates/vtop-cli/src/config_corpus.rs`) and runs
`vtopctl validate --strict` on it (`crates/vtop-cli/tests/validate_strict.rs`).
What each choice is for:

| Setting | Value | Why |
|---|---|---|
| `batching.max_bytes` | 4 MiB | Each file is one record, so this is the largest file accepted. Small objects re-send little when an upload fails. |
| `batching.max_concurrent_batches` | 2 | One batch uploads while the next is compressed. Reading pauses while sealed batches hold twice this many batches or this many times `max_bytes`. In releases up to v0.12.5 (v0.12.9 for a syslog spool source) it does not bound one read pass, which reads every matching file ([below](#resource-limits-under-systemd)). |
| `batching.max_batch_age_seconds` | 300 | Fewer, larger objects for line-based sources. |
| `compression` | `zstd`, level 3 | On the CEF sample measured in [`examples/config.yaml`](../../examples/config.yaml): a better ratio than gzip -1 at several times gzip -6's throughput. Measure on your own data. |
| `checksum.algorithm` | `sha256` | Verified from the store's own checksum, with no download (next section). |
| `upload.multipart_threshold_bytes` | 16 MiB | Above any object this profile makes, so every object is a single PUT. A test checks the profile keeps it at least twice `max_bytes`. |
| `upload.max_egress_bytes_per_second` | 250000 | About 2 Mbit/s of upload bodies; set it to the share of the uplink the archive may take. |
| `sources.file.whole_file` | `true` | Finished files archived byte for byte. |
| `sources.file.delete_after_commit` | `true`, quiet period 300 s | The spool is emptied only of what is verified and committed. |
| `engine.work_max_bytes` | 1 GiB | A ceiling on staging left behind by crashes, cleaned at startup. |

### Verification without reading the object back

Verifying a stored object can cost as much downlink as the upload cost
uplink. On a metered link, avoid that: with `checksum.algorithm: sha256` on
`upload.backend: s3_native`, an object uploaded in a single PUT is verified by
one HEAD request that returns the store's own SHA-256 of what it stored. No
stored bytes are downloaded. What the code does:

- The PUT carries the engine's SHA-256 (`x-amz-checksum-sha256`), so the store
  recomputes it and refuses a body that does not match
  (`crates/vtop-upload/src/s3_native.rs`, the `put` path).
- Verification sends `HeadObject` with checksum mode enabled and compares the
  checksum the store returns with the engine's (`verify_object`). The test
  `native_s3_method_matches_verify_object`
  (`crates/vtop-upload/tests/verification_method.rs`) checks that this sends
  exactly one HEAD, and that a multipart object, which has no whole-object
  SHA-256, is verified with a HEAD and a GET of the whole body.
- Every store in the [S3 compatibility](../reference/s3-compatibility.md)
  matrix returned the SHA-256 for a single PUT (`checksum_sha256_returned`).

The stored body **is** read back, costing its size in downlink, when:

- the object is at least `upload.multipart_threshold_bytes` (multipart);
- the algorithm is `blake3`, for any object;
- the store returns no SHA-256 for the object (the engine then reads it back
  rather than fail it);
- the backend is a command backend (`awscli`, `s3cmd`, `minio`), which
  downloads every object to hash it.

The manifest is uploaded and verified the same way, so it costs one more PUT
and HEAD per batch. Which check ran is in the engine's `verification_passed`
log line: `object_check` reads "S3 service-computed SHA-256 verified" for the
HEAD, and "verified by read-back" for a download. With
`manifest.verification_receipts: true`, each batch's receipt names the method
too ([verification receipts](../operate/verification-receipts.md)).

Raising `max_bytes` past the threshold is a trade: a multipart upload resumes
after a failure and re-sends only the missing parts, but its verification
downloads the whole object; a single PUT is verified with a HEAD but is sent
again whole when it fails.

### The upload rate cap

`upload.max_egress_bytes_per_second` is one token bucket for the whole
process, in front of every object, manifest and part body the `s3_native`
backend sends. It counts bodies only: request headers, TLS, the HEAD requests
and their answers are not shaped or counted. Any other backend refuses it at
startup. With it set, `vtop_upload_egress_bytes_total` counts the bytes sent
([`upload`](../configure/reference.md#upload)).

A request with a body is allowed `upload.request_timeout_seconds` plus its
size at `upload.request_min_bytes_per_second` (4096 by default), per attempt.
The uploads in flight share the link, so on a very slow link lower that rate
below the link's rate divided by `max_concurrent_batches`; otherwise a large
body can time out and be sent again.

### Resource limits under systemd

Start from the unit in
[`examples/systemd/vtop-engine.service`](../../examples/systemd/vtop-engine.service)
and add the drop-in
[`examples/industrial-edge/edge-limits.conf`](../../examples/industrial-edge/edge-limits.conf)
as `/etc/systemd/system/vtop-engine.service.d/edge-limits.conf`. It sets
`MemoryMax`, `MemoryHigh`, `CPUQuota`, a lower CPU and I/O priority, makes
the spool writable so `delete_after_commit` can remove archived files, and
grants `CAP_LEASE`. A delete needs a Linux write lease on the file, which the
engine can take only on a file it owns or with that capability; without
either, every archived file is kept with a warning and the spool only grows
([`sources.file`](../configure/reference.md#sourcesfile)). The engine's user
also needs write permission on the spool directory, because a delete renames
the file within it first.

Its memory values are ceilings, not a measured footprint, and they hold only
while the engine sees **a few files at a time**. Watch `MemoryCurrent`
(`systemctl show vtop-engine -p MemoryCurrent`) on your hardware under your
load before lowering them.

!!! warning "A backlog is read in one pass"

    In releases up to v0.12.5, one read pass of the file source reads every
    matching file that has unread bytes, up to `max_bytes` from each, and
    holds them all until the pass ends; only then are batches sealed and
    uploaded. `max_concurrent_batches` bounds
    what is uploaded at once, not what one pass reads. After an outage, a
    spool of a thousand 2 MiB files is about 2 GiB in memory in a single pass.
    Under `MemoryMax=256M` that pass is killed, systemd restarts the engine,
    and the next pass reads the same files again: nothing is lost or
    committed unverified, but the backlog never drains.

    From v0.12.6 a pass is bounded: at most 4,096 files,
    and only while their bytes, with what is already buffered or waiting to
    be uploaded, fit in `max_concurrent_batches` times `max_bytes`, but
    always at least one file (#1046). What that means in memory on a small
    board has not been measured. All of this holds for a syslog spool source
    too, whose pass is bounded from v0.12.10: read v0.12.9 for v0.12.5 here.

    On a release up to v0.12.5, keep the number of files the pattern matches
    small:

    - Have the collector write its finished files to a directory the pattern
      does **not** match (an outbox on the same filesystem), and release them
      into the watched directory a few at a time, oldest first, with a rename,
      only while the watched directory holds fewer than a set number of
      files. A systemd timer running a short script is enough. Memory is then
      about that number times the largest file. The project has not tested
      such a script.
    - Or size `MemoryMax` for the whole backlog you plan to survive, which on
      a small board is rarely possible.

    Archived files leave the watched directory `delete_quiet_seconds` after
    their commit; until then they are not read again.

The runtime, TLS and the source clients' buffers come on top of the files
read, and none of it has been measured on edge hardware. If the engine is
killed at the limit, systemd restarts it and recovery replays from the ledger;
nothing that was not verified is committed.

Put the ledger (`engine.state_store`) and `engine.work_dir` on a filesystem
the spool cannot fill.

## Sizing the spool

The spool must hold everything collected while the uplink is down, and the
uplink must then be fast enough to drain it.

- **Spool size** at least: collection rate x longest outage you plan for x a
  margin. For example, 50 kB/s for a 72-hour outage is 12.96 GB; with a
  margin of 1.5, about 20 GB.
- **Catch-up time**: backlog / (upload cap - collection rate). For the same
  example with a 250 kB/s cap: 12.96 GB / 200 kB/s, about 18 hours. A cap at
  or below the collection rate never catches up.
- **Collector limits** (Fluent Bit's `rotate_max_files`, Kafka's topic
  retention) must cover the same outage, or the collector deletes data before
  VTOP archives it.
- **Memory during catch-up**: the engine reads every matching file in one
  pass, so release files into the watched directory a few at a time, as in
  [Resource limits under systemd](#resource-limits-under-systemd).

What to watch:

- The spool filesystem's free space (for example `node_filesystem_avail_bytes`
  from the Prometheus node exporter).
- [VtopNoCommits](../operate/runbooks.md#vtopnocommits): nothing committed for
  30 minutes while data waits.
- `vtop_source_read_errors_total`: for example a file larger than `max_bytes`.
- From a site that cannot be reached for scraping, the same metrics pushed
  outbound over OTLP, set with `OTEL_EXPORTER_OTLP_ENDPOINT`
  ([OpenTelemetry export](../SECURITY_MODEL.md#opentelemetry-export-683)).
  No listener is opened for it.

There is no metric for the age of the oldest byte not yet archived per source;
a spool's oldest file's age is the nearest stand-in.

## What is not shown yet

These are recorded in [Known limitations](../reference/limitations.md):

- **Footprint on edge hardware: not yet measured.** No RSS, CPU, binary size,
  flash write or wire-bytes figure exists for any ARM board. Release binaries
  exist for aarch64 (glibc and static musl); there is no 32-bit ARM build
  ([release binaries](../install/binaries.md)).
- **The collector recipes above have not been run end to end** with VTOP in
  CI. The VTOP side of each (the whole-file source, the Kafka source) is
  tested; the collectors' settings are from their documentation.
- **Event time for file and spool sources.** Objects from these sources are
  filed under the hour the batch was sealed, so data collected before a long
  outage lands under the hour it was uploaded. `partitioning.time_source:
  event` applies to Kafka message timestamps only. Planned, not in
  v0.13.0 ([roadmap](../ROADMAP.md#planned-not-in-v0130)).
- **A read pass is not bounded in bytes in releases up to v0.12.5.** The file
  source reads every matching file with unread bytes in one pass, so the
  memory a backlog takes grows with the number of files waiting. Bounded from
  v0.12.6 (#1046).
- **A board without a battery-backed clock.** It starts at a wrong time, often
  in the past, until it has reached a time server. In releases v0.7.0 to
  v0.12.6 a file can be read again from its start, or lines of a file cut short
  in place can be skipped, when the clock is set back under an existing ledger
  ([Troubleshooting](../operate/troubleshooting.md#the-hosts-clock-was-set-back)).
  Later releases create their rows in order, but a PostgreSQL ledger that an
  earlier one wrote needs the query on that page before their first start. In
  every release objects are filed
  under the hour the clock shows, and a store refuses uploads signed at a time
  too far from its own. Start the engine after the time is synchronised
  (`After=time-sync.target`, with `chrony-wait` or
  `systemd-time-wait-sync`). No run on such a board has been made.
- **No byte budget or upload window** for a metered link. Only the rate cap
  exists. A budget is planned, not in v0.13.0.
- **The bytes on the wire per archived byte** (with HEAD verification versus
  read-back) have not been measured.

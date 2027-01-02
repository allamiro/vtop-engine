# `config.yaml` reference

Every key the archive engine reads from `config.yaml`, its default and what it
does. The source of truth is
[`crates/vtop-core/src/config.rs`](../../crates/vtop-core/src/config.rs); the
annotated example is [`examples/config.yaml`](../../examples/config.yaml). The
per-stream file is on [Streams](streams.md), and the cluster plane's
`vtop-node` configs are separate (see [Cluster plane](../deploy/cluster-plane.md)).

**Required** means the engine refuses a config without it. A dash in the
Default column means the key is unset unless you set it.

!!! warning "Unknown keys are ignored"

    Most sections accept a key they do not know and ignore it, so a misspelled
    key falls back to its default without an error. The exceptions, which
    refuse unknown keys, are `upload.transports.<name>`, `upload.object_lock`,
    `upload.server_side_encryption`,
    a stream's `checksum` block, and the `{ env: ... }` / `{ file: ... }` forms of
    `engine.state_store`. Find every ignored key with
    `vtopctl validate --strict`, which fails and names each one (and the
    nearest real key, when there is one). Check what took effect with
    `vtopctl validate --print-effective`.

## Top level

| Key | Default | Meaning |
|---|---|---|
| `config_version` | - (read as `1`) | The version of this file's layout, a whole number. Only `1` exists, so setting it changes nothing today. A file that declares a version newer than the binary reads is refused, naming both, so it is never read as if it were current. An engine from before this key ignores it. |
| `engine` | **Required** | Engine identity, ledger and working directory. |
| `batching` | **Required** (may be `{}`) | When a batch is sealed, and how many are verified at once. |
| `compression` | **Required** (may be `{}`) | Codec for sealed batches. |
| `checksum` | `algorithm: sha256` | Global object checksum. |
| `manifest_mac_key_env` | - | Name of an environment variable holding the manifest MAC key: one key, with no key id. For several keys, use [`manifest.mac`](#manifestmac). |
| `manifest` | `{}` | How manifests are written; see [`manifest`](#manifest). |
| `sources` | **Required** (may be `{}`) | Kafka, file and syslog spool sources. |
| `upload` | **Required** | Object storage target and upload limits. |
| `partitioning` | See [partitioning](#partitioning) | Object key layout. |
| `security` | `{}` | How files other local users can reach are treated; see [`security`](#security). |

## `engine`

| Key | Default | Meaning |
|---|---|---|
| `name` | **Required** | Engine name. The ledger notes it as the owner of each open batch. After a change right behind a crash, the first start leaves the batches of the old name alone until their lease has run out (10 minutes), and a WARN line says from when a restart recovers them. |
| `tenant` | `default` | Tenant used for sources no stream maps. |
| `state_store` | **Required** | The ledger. A SQLite URL inline (`"sqlite:///data/state/vtop-state.db"`), or for PostgreSQL a secret reference: `{ env: VTOP_STATE_STORE }` or `{ file: /run/secrets/vtop-state-store }`. An inline `postgres://` URL is refused. PostgreSQL also needs a build with `--features postgres`. A `file:` reference, and a SQLite ledger with its `-wal` and `-shm` files, that other local users can reach is refused at startup ([Secret files](../operate/secrets.md)); a new ledger is created `0600`. |
| `work_dir` | **Required** | Staging directory for batches in flight. Created if missing. Scratch. |
| `work_retention_seconds` | `86400` | Staging files left by a crash and older than this are removed. Successful batches remove theirs at once. |
| `work_max_bytes` | `10737418240` (10 GiB) | Ceiling on VTOP staging files in `work_dir`. Startup removes the oldest until the directory is under it. |
| `log_level` | `INFO` | Log level. `--log-level` overrides it, and `RUST_LOG` overrides both. |
| `ledger_retention_days` | - (no pruning) | Prune `SOURCE_COMMITTED` rows older than this many days, on idle cycles. The newest committed row per source path is always kept, and for Kafka the committed row with the highest end offset per topic, partition, consumer group and topic id (the newest row for rows recorded without a topic id). Refused on PostgreSQL; schedule `vtopctl prune-ledger` there instead. With `delete_after_commit`, a file whose first rows were pruned before it could be deleted is kept from v0.13.0 on: see [Upgrading](../operate/upgrades.md). Choose more days than a file is written for and waits for its delete. |
| `ledger_prune_batch` | `500` | Most rows deleted per prune pass. Must be at least 1. |
| `state_store_timeout_seconds` | `30` | Limit for one state-store request. Whole-ledger scans (startup recovery, pruning) get ten times it. A read at the start that needs longer because the ledger is long goes on, with a WARN, while the store answers other requests, up to sixty times the limit (30 minutes at the default) for each such read; releases before v0.13.0 stop at ten times, and then every start fails. The engine acts on a stop request when the start is over; killing it before that is safe. `vtopctl status`, `audit-coverage` and `scrub` read every row one after the other and may take longer: they fail when no row has arrived for ten times the limit, which takes at most twenty times it to notice (10 minutes at the default, 20 s at `1`). Before the first row they wait like a start, up to sixty times the limit while the store answers. The list of batch ids that `list-batches` and `audit-coverage --check-storage` read, and each page of 500 rows after it, must finish within ten times the limit. A scrub whose next page cannot be read tries again for four times the limit, two minutes at most; with a database that does not answer it can take 12 minutes to stop at the default. Must be > 0. |
| `ledger_digest_dir` | - | Where prune digests are written and read. Unset: `<database file>.ledger-digests` beside a SQLite file, otherwise `<work_dir>/ledger-digests`, which is scratch; name a durable directory for PostgreSQL. |

## `batching`

| Key | Default | Meaning |
|---|---|---|
| `max_records` | `10000` | Seal a batch at this many records. |
| `max_bytes` | `104857600` (100 MiB) | Seal a batch at this many bytes. Also the per-batch ceiling: an oversized record is rejected without advancing source progress. |
| `max_batch_age_seconds` | `60` | Seal a batch this many seconds after its first record was read. Time that passed counts, not the host's clock: setting the clock back or forward does not move it. Time the host spends suspended may not count. What `vtopctl run` finds waiting in a file or a spool when it starts is sealed as soon as it has been read, [without waiting for this age](../reference/archive-path.md#what-a-start-archives-at-once), but for `whole_file` sources, which still wait. |
| `source_poll_wait_ms` | `250` | Longest a read pass waits for data. Paid once per pass on the Kafka plane; file and spool reads do not wait. |
| `idle_poll_interval_ms` | `2000` | Pause between cycles, only after a cycle that read nothing. Also the first wait after a batch fails; it doubles with each further failure while nothing commits, up to 60 s, and starts over at this value once a batch of any stream commits. The wait holds up every stream. |
| `max_concurrent_batches` | `8` | Batches in the verify phase (compress, checksum, upload, manifest, verify) at once, across cycles: the engine reads on while they are on the wire. Source commits stay serial and in read order. Reading pauses while sealed batches hold this many times `max_bytes`, or number twice this many. From v0.13.0 on this many times `max_bytes` is also the room for the batches that fill up while a Kafka backlog is read without pauses ([Kafka partitions that wait](../operate/troubleshooting.md#kafka-partitions-that-wait-behind-a-backlog)). Zero is refused. |
| `adaptive_width.enabled` | `false` | Let the upload width follow the store's throttles: `max_concurrent_batches` becomes the ceiling, a throttled cycle halves the width and a clean one adds one. |
| `adaptive_width.min_width` | `1` | The width the controller never goes below. |

## `compression`

| Key | Default | Meaning |
|---|---|---|
| `type` | `gzip` | `gzip`, `zstd` or `none`. Recorded in each manifest. |
| `level` | `6` | Codec level. |

The default stays `gzip` so a config that omits it keeps its output format;
[`examples/config.yaml`](../../examples/config.yaml) records why it sets
`zstd` level 3 explicitly.

## `checksum`

| Key | Default | Meaning |
|---|---|---|
| `algorithm` | `sha256` | `sha256`, `blake3` or `none`. A stream can override it in `streams.yaml`. `none` means size-only verification. |

With `upload.backend: s3_native`, `sha256` is verified from the store's own
checksum when the store kept one (a multipart object may not have one, and is
then read back), and `blake3` by reading the stored bytes back. `validate
--print-effective` prints the method per stream as `verification_method`.

## `manifest_mac_key_env`

The **name** of an environment variable whose value is a 32-byte key in 64 hex
characters. When set, every manifest carries a keyed BLAKE3 MAC, and a missing
or invalid MAC fails verification and recovery. A configured but missing or
malformed key is a startup error. Unsigned manifests written before the
cutover are rejected, so verify any backlog first. This key writes no key id;
to rotate it, move to [`manifest.mac`](#manifestmac), listing it there with
`legacy: true`. Setting both is refused. See
[Security model §8](../SECURITY_MODEL.md#8-manifest-authentication).

## `manifest`

| Key | Default | Meaning |
|---|---|---|
| `write_version` | `"0.4"` (`"0.3"` before v0.12.0) | The manifest version new batches get: `"0.4"` or `"0.3"`, quoted. Anything else, an unquoted number included, fails config load. `"0.4"` adds `verification_plan` (the configured verification method and `require_strong`) and is hashed over the stored document. `"0.3"` is deprecated since v0.12.0: accepted through 1.x, with a warning at every start and from `vtopctl validate`, and removed no earlier than 2.0. |
| `mac` | - | The manifest MAC keyring: several keys by id, one signing. Requires an effective `write_version` of `"0.4"`; leaving the key out gives the default, `"0.4"`. See [`manifest.mac`](#manifestmac). |
| `verification_receipts` | `false` | Write a verification receipt, `<batch_id>.receipt.json`, beside each manifest once its batch is verified: the verification class and the method the store ran, signed like a 0.4 manifest. Never part of the commit. Works with either manifest version. See [Verification receipts](../operate/verification-receipts.md). |

Which readers read a `0.4` manifest: v0.8.0 and every later release
(`vtopctl verify-manifest`, `vtopctl scrub` and an engine's recovery). v0.7.0
and earlier report `0.4` manifests as tampered, and recovery on such an
engine replays their batches (duplicates, not loss). From v0.12.0 the engine
writes `0.4` unless `write_version` is set, so **an archive that a v0.7.0 or
earlier engine, scrub or auditor still reads needs `write_version: "0.3"`
in the config before the engine is upgraded to v0.12.0**, and the reader
upgraded before the key is removed. The key is accepted by v0.10.0 and later,
and ignored by earlier engines (which write `0.3` or older anyway), so it can
be set ahead of the upgrade on a mixed fleet.

While the default applies, the engine says at startup, as a warning, that it
writes `0.4` and how to keep `0.3`; setting `"0.4"` explicitly acknowledges
it and makes that line informational. A misspelled key inside the section is
ignored, so check the startup line or `validate --print-effective`. Setting
`"0.3"` goes back to the old writer at the next start; `0.4` manifests
already written stay readable. See the protocol draft,
[§11.2](../VTOP_PROTOCOL_DRAFT.md#112-field-reference), and the
[compatibility policy](../reference/compatibility.md#reader-first).

`verification_receipts: true` adds one small object per batch beside its
manifest. A consumer that lists the archive's prefix sees them, which is why
it is off by default. An engine before this release ignores the key and
writes none. A receipt that cannot be written is logged and counted, and the
batch commits regardless; `vtopctl scrub` reports receipts that are missing.
See the protocol draft, [§11.3](../VTOP_PROTOCOL_DRAFT.md#113-verification-receipt-extension).

### `manifest.mac`

Several manifest MAC keys, each with an id, so the key can be rotated (#685).
The active key signs new manifests and its id is written in
`manifest.mac_key_id`; every key verifies the manifests that name it. The
procedure is [Rotate the manifest MAC key](../operate/manifest-key-rotation.md).

```yaml
manifest:
  write_version: "0.4"
  mac:
    active: q4-2026
    keys:
      - {id: q3-2026, env: VTOP_MANIFEST_MAC_Q3, legacy: true}
      - {id: q4-2026, file: /run/secrets/vtop-manifest-mac-q4}
    retired: [q1-2026]
```

| Key | Default | Meaning |
|---|---|---|
| `active` | required | The id of the key that signs new manifests. It must be one of `keys`, not a retired id. |
| `keys` | required | Every key that verifies, the active one included. Each entry has `id`, one of `env` or `file`, and optionally `legacy`. |
| `keys[].id` | required | 1 to 64 characters from `[A-Za-z0-9._-]`, unique across `keys` and `retired`. `none` and `other` are reserved (they are metric labels). The id appears in manifests, messages and the per-key metrics, so it is a label, never a secret. |
| `keys[].env` | - | Name of the environment variable holding the key, 64 hex characters. |
| `keys[].file` | - | Path of a file holding the key, such as a mounted secret. Read once at startup, at most 4 KiB, trimmed. Refused before it is read when other local users can write it, or read it outside a Kubernetes Secret mount or a closed directory: see [Secret files](../operate/secrets.md). |
| `keys[].legacy` | `false` | This key verifies manifests that name no key id: every manifest written before key ids, and any written with `manifest_mac_key_env`. At most one key. |
| `retired` | `[]` | Tombstoned ids, for a key that was withdrawn or compromised. A manifest naming one fails authentication as "retired". No key material is configured for them. A key rotated out in the normal way is not retired: it stays in `keys` as a verify-only entry. |

Rules checked when the config loads, each refused with a message naming the
key:

- `write_version` must be `"0.4"` (the default; set to `"0.3"` it is
  refused): a key id can only be recorded in a version 0.4 manifest, because
  a 0.3 reader drops fields it does not know and would report the manifest as
  tampered.
- `manifest.mac` and `manifest_mac_key_env` cannot both be set.
- Ids are well formed and unique, `active` names a key, at most one key is
  `legacy`, and each key sets exactly one of `env` and `file`.
- Unknown keys inside `manifest.mac` are refused, unlike most of the config:
  a misspelt `retired` would otherwise leave a withdrawn key authenticating.
  A later release's new key here is therefore refused by this one.

At startup, a key that is missing or not 64 hex characters stops the engine,
naming the key id and the variable or file, never the value. The startup log
and `validate --print-effective` show the keyring by id and source kind
(`env` or `file`), never a value, a variable name or a path. Engines before
the keyring release ignore the whole section; see the rotation page for why
every reader must be upgraded first.

## `security`

How the engine treats a manifest key file, the `engine.state_store` secret
file, the SQLite ledger (with its `-wal` and `-shm` files) and the
`VTOP_AUDIT_LOG` file that other local users can reach (#733). The rule is on
[Secret files and their permissions](../operate/secrets.md).

| Key | Default | Meaning |
|---|---|---|
| `allow_loose_secret_permissions` | `false` | Start even when one of those files can be read by other users (it is refused otherwise). Each such file is announced: a WARN, a count on `vtop_secret_file_permission_overrides_total` and a `security.override` audit record. A file other users can **write** is refused whatever this says. |

Unknown keys inside `security` are refused, so a misspelt override fails at
load rather than leaving the check in a state you did not mean. Engines
before this release ignore the whole section.

## `sources`

Each source is optional. A source block that is present but has
`enabled: false` is not read.

### `sources.kafka`

The Kafka releases the source is tested against are listed in
[Supported Kafka brokers](../install/kafka.md).

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Read Kafka. |
| `bootstrap_servers` | **Required** in the block | Broker list. Must not be empty when enabled. |
| `consumer_group` | `vtop-engine` | Kafka `group.id`. |
| `topic_include_regex` | `.*` | Topics to read. |
| `topic_exclude_regex` | `^__.*` | Topics to skip. |
| `auto_offset_reset` | `earliest` | Kafka `auto.offset.reset` for a partition with no committed offset. With `latest`, a partition that the ledger has committed ranges of is read on from there instead, also after the consumer group was deleted. The engine commits the end of the log it starts at as the group's offset, so a restart begins there too. A partition without an offset in a topic that the group has read before is read from its beginning. Where retention has removed the records at a position, the partition is read on from the oldest one that is left. To start at the end of the log, use a `consumer_group` that was never used. |
| `enable_auto_commit` | `false` | Must be `false`; `true` is refused. Offsets are committed only after verification. |
| `security_protocol` | - | Kafka `security.protocol`. Unset is librdkafka's `plaintext`. Unset, `plaintext` or `sasl_plaintext` with a bootstrap server that is not a loopback address is warned about on every start and by `vtopctl validate` (#732). |
| `sasl_mechanism` | - | Kafka `sasl.mechanism`. GSSAPI needs a build with `--features kafka-gssapi`. |
| `sasl_username` | - | Kafka `sasl.username`. |
| `sasl_password_env` | - | Name of the environment variable holding the SASL password. |
| `ssl_ca_location` | - | Kafka `ssl.ca.location`. |
| `ssl_certificate_location` | - | Mutual TLS: the PEM client certificate (`ssl.certificate.location`). Set with `ssl_key_location`, and only with `security_protocol` `SSL` or `SASL_SSL`. See [Kafka brokers](../install/kafka.md#mutual-tls). An engine before v0.11.0 ignores the three mutual TLS keys and connects without a client certificate, so a broker that requires one refuses it. |
| `ssl_key_location` | - | Mutual TLS: the PEM key of the client certificate (`ssl.key.location`). An engine before v0.11.0 ignores it, as it does `ssl_certificate_location`. |
| `ssl_key_password_env` | - | Name of the environment variable holding the client key's passphrase, for an encrypted key. An engine before v0.11.0 ignores it, as it does `ssl_certificate_location`. |

### `sources.file`

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Read files. |
| `paths` | **Required** in the block | Glob patterns of files to read. Match the names your logs are rotated to as well. A file renamed to a name that no pattern matches is read to its end by the engine that was reading it, up to 128 files; what is written to one while no engine runs, or between two `process-once` runs, is not archived, and the next start names it at WARN, with [exceptions](../reference/limitations.md). |
| `whole_file` | `false` | Read each file as one record instead of line by line. Needed for binary or already-compressed files. There is no "file is finished" check: each read archives the file as far as it has been written, and bytes added later go into further objects for the later byte ranges; readers put a file back together from its manifests by path, inode and range. Drop files atomically: write each one under a name the `paths` patterns do not match, on the same filesystem, then rename it into place. A file changed in place is archived again in full only when its first 4 KiB or the 4 KiB below the archived end changes; other changes are not seen. A file larger than `batching.max_bytes` is refused on every pass and never archived, and each file is read into memory whole. With `compression.type: none` the object is the file byte for byte, so its manifest's SHA-256 is the file's `sha256sum`. See [Verified migration](../operate/verified-migration.md) and [Science archive](../operate/science-archive.md). |
| `delete_after_commit` | `false` | Delete a file once a committed batch covers it to its end and it has stayed unwritten for `delete_quiet_seconds`. On Linux the engine first takes a write lease, so a file any process still holds open is kept. A file with a failed range that is not archived is kept too. Where no lease can be taken (macOS, NFS or FUSE, another user's file, a container without `CAP_LEASE`) the file is kept, unless `delete_without_open_check` is set. A file that was archived before the last start is deleted only if the store still has every object and manifest the ledger names for it, also under a name it had before: the engine asks for each with a HEAD request, which on S3 needs `s3:ListBucket` to tell a missing object from a refused request. If one is missing, or there is no answer, the file is kept. So it is while the ledger has a batch that read a part of it and was not archived. Releases to v0.12.13 delete it without asking. From v0.13.0 on the file is read once more before it is deleted ([what that costs](../PRODUCTION_HA.md#11-hardware-sizing-starting-points--validate-with-benchmarks)), and is kept if it does not hold the bytes that were archived, or if no digest of them was recorded. It is also kept if the ledger has no row any more of a part of it, as `ledger_retention_days` can leave it. If a range of it failed and was read again, it is read once more than that, and compared with what the re-read archived too. For finished files only, never a live log. In releases to v0.12.6, leave it off where the host's clock can be set back: a file can then be deleted with lines that were never archived ([known limitations](../reference/limitations.md)). |
| `delete_quiet_seconds` | `3600` | How long a fully archived file must stay unwritten before it is deleted. |
| `delete_without_open_check` | `false` | Where the engine can't check that no process holds a file open (macOS and other non-Linux platforms, NFS and other non-local filesystems, another user's file when the engine lacks `CAP_LEASE`), delete the file on `delete_quiet_seconds` alone. **A file a writer still holds open is deleted with it**: the writer's later lines go into a file no path names and nothing archives them. That happens in two cases: the writer is silent for longer than the quiet period and then writes, or it writes between the engine's final check and the unlink. Where a check is possible it is always made, and a file some process has open is kept whatever this says. Each unchecked delete is logged and counted as `deleted_unchecked`. The engine warns at startup and in `vtopctl validate`. Prefer fixing the cause: run the engine as the files' owner, on Linux, on a local filesystem. |

### `sources.syslog_spool`

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Read syslog spool files written by rsyslog or syslog-ng. |
| `paths` | **Required** in the block | Glob patterns of spool files. Match the names your spools are rotated to as well: a spool renamed to a name that no pattern matches loses what was not read yet, and one that a pattern matches is archived again from its start ([limitations](../reference/limitations.md)). Each batch's marker records the earliest and latest time its lines start with, when they start with an RFC 3339 or RFC 5424 timestamp ([limitations](../reference/limitations.md)). |

## `upload`

| Key | Default | Meaning |
|---|---|---|
| `backend` | `s3_native` | `s3_native`, `localfs`, `awscli`, `s3cmd` or `minio` (the last three run an external client). `mock`, `mock_fail` and `mock_limited` are for tests. |
| `bucket` | **Required** | Target bucket. May use [placeholders](#partitioning), for example `telemetry-{format}`. The engine writes only to names of lower case letters, digits and single dashes, see [bucket names](#bucket-names). |
| `prefix` | `""` | Key prefix. |
| `endpoint_url` | - | S3-compatible endpoint. `VTOP_S3_ENDPOINT_URL` overrides it. |
| `region` | `us-east-1` | Region. |
| `force_path_style` | `false` | Path-style addressing, as MinIO needs. `VTOP_S3_FORCE_PATH_STYLE` overrides it. |
| `verify_tls` | `true` | When true, a plaintext `http://` endpoint is refused. `false` is the lab opt-out that allows plaintext; it does not turn off certificate checks on `https://`. `VTOP_S3_VERIFY_TLS` overrides it. |
| `transport` | `tcp_tls` | Egress transport. `tcp_tls` is the only one registered. `VTOP_S3_TRANSPORT` overrides it. |
| `transports` | `{}` | Per-transport tuning, keyed by transport name. See [below](#uploadtransports). |
| `request_timeout_seconds` | `300` | `s3_native`: limit for one attempt of one request. Must be > 0. |
| `request_min_bytes_per_second` | `4096` | `s3_native`: a request with a body is also allowed its size at this rate, per attempt, so a slow link stretches the deadline. Must be > 0. |
| `max_egress_bytes_per_second` | - | `s3_native` only: a ceiling on this process's total upload body bytes per second. At least 1024. Other backends refuse it. |
| `max_concurrency_ceiling` | - | An operator maximum above the concurrency settings: `batching.max_concurrent_batches`, `batching.adaptive_width.min_width` and every `transports.*.max_concurrency` must be at or below it. |
| `create_bucket` | `false` | `s3_native` only: create the bucket if it does not exist. Needs the CreateBucket permission. Looked at once per bucket and start: a bucket deleted while the engine runs is not made again, and its batches fail until a restart. |
| `require_strong_verification` | `true` | Commit only when verification is derived from stored content or a store-computed digest. `false` accepts same-size corruption; the engine warns at startup and in `validate`. |
| `require_object_versioning` | `false` | Hardened profile: the bucket must have versioning enabled and every manifest upload must return a version, which recovery then reads. A backend that cannot address object versions refuses startup, and so does a literal bucket without versioning or on a store that does not implement it; a templated bucket, or one `create_bucket` will create, is checked at its first upload instead. A bucket that does not keep versions at a batch (its versioning suspended under a running engine, or a templated bucket without it) is not written to: the engine stops writing to it, checks its versioning again on a backoff (5 s, doubling to 60 s) and resumes once it is enabled; nothing in it commits meanwhile (`vtop_bucket_versioning_paused`, runbook [VtopBucketVersioningPaused](../operate/runbooks.md#vtopbucketversioningpaused)). |
| `object_lock` | - | `s3_native` only (any other backend is refused at load): the S3 Object Lock profile. Write every object and manifest under a retention lock, refuse a bucket without Object Lock, and fail a batch whose stored object or manifest does not carry the retention asked for. Needs `require_object_versioning: true`; refuses `create_bucket: true`. See [below](#uploadobject_lock). |
| `server_side_encryption` | `{mode: none}` | `s3_native` only (any mode but `none` is refused at load on every other backend): encryption at rest through S3 server-side encryption. Every object, manifest and verification receipt write, single-part and multipart, asks the store to encrypt it, and a batch whose stored object is not reported as encrypted the way it was asked for fails verification, as a checksum mismatch does, and is replayed. `none` sends no encryption header and checks nothing. SSE-C is not supported. See [below](#uploadserver_side_encryption). |
| `local_path` | - | `localfs` only, and required there: objects are written under `<local_path>/<bucket>/<key>`. The bucket's directory gets a file `.vtop-archive`. While it is missing, nothing is written there: the disk is probably not mounted. See [below](#a-local-archive-on-its-own-disk). |
| `command_binary` | - | `awscli`, `s3cmd`, `minio`: absolute path of the client. Required for those backends; PATH is never searched. |
| `profile` | - | Command backends: named profile or alias (`minio` defaults to `local`). |
| `command_timeout_seconds` | `300` | Command backends: limit for each external command. |
| `command_max_output_bytes` | `1048576` | Command backends: most stdout or stderr captured. |
| `command_env_allowlist` | `[]` | Command backends: exact environment variable names passed to the otherwise empty child environment. |
| `multipart_part_size_bytes` | `8388608` (8 MiB) | Multipart part size. S3 needs at least 5 MiB for non-final parts. Must be > 0. |
| `multipart_threshold_bytes` | `8388608` (8 MiB) | Use multipart for objects at least this large, on backends that support it. Must be > 0. |
| `multipart_max_parallelism` | `4` | Parts in flight per object. Must be > 0; at most 10,000 on `s3_native`. |
| `multipart_abandon_after_secs` | `86400` | An incomplete multipart session older than this is treated as abandoned: the engine aborts its upload at the store and deletes the session, at startup and then every quarter of this window (at most every 15 minutes) while it runs. Must be > 0. |
| `multipart_part_attempts` | `3` | Requests per multipart part, the first included, before the part and the upload fail. Only the failed part is sent again, after a wait that doubles from 1 s to at most 30 s, drawn at random below that; the parts that completed are kept. Each request also gets the backend's own retries and its `request_timeout_seconds` deadline, so the longest one part can take is this many times that. If the upload still fails and the object is under its content-derived key (#626), the session is kept and the replay of the same bytes resumes it; under a per-attempt key (checksums off, a command backend, or a derived key that could not be used, such as a HEAD refused for lack of `s3:ListBucket`) it is aborted. At least 1. |

### `upload.transports`

Tuning for one transport, using the same keys for every transport. Only the
active `transport` may carry a non-empty block, and a key the transport cannot
honour is refused at startup.

| Key | Default | Meaning |
|---|---|---|
| `target_rate_bytes_per_second` | - | Intended rate. `tcp_tls` refuses it; the enforced cap is `upload.max_egress_bytes_per_second`. |
| `max_concurrency` | - | Objects in flight on this path; the smaller of this and `batching.max_concurrent_batches` applies. |
| `part_size_bytes` | - | Part size; for `tcp_tls` it maps onto `multipart_part_size_bytes`. |
| `parts_in_flight` | - | Parts per object; for `tcp_tls` it maps onto `multipart_max_parallelism`. |
| `redundancy` | `none` | Only `none` is implemented. |

### `upload.object_lock`

The S3 Object Lock profile (#684). Unset by default, and unset sends no lock
header and checks nothing. Unknown keys inside the block are refused. An
engine older than v0.10.0 ignores the block and writes unlocked objects. The
deployment profile, with the bucket setup and the permissions, is
[S3 Object Lock](../OBJECT_LOCK_DEPLOYMENT.md).

| Key | Default | Meaning |
|---|---|---|
| `mode` | **Required** in the block | `governance` (a principal with `s3:BypassGovernanceRetention` can shorten or remove it) or `compliance` (nobody can, the account root included, until the date passes; the engine warns at startup). |
| `retain_days` | **Required** in the block | Days each object and manifest is retained, counted from its write (from its CreateMultipartUpload for a multipart object). 1 to 3650. |
| `legal_hold` | `false` | Also place a legal hold on every object and manifest. It has no end date: it stays until someone with `s3:PutObjectLegalHold` removes it. |

### `upload.server_side_encryption`

Encryption at rest through the store (SSE-S3 or SSE-KMS). Unset is the same as
`mode: none`: no encryption header is sent and nothing is checked. Unknown keys
inside the block are refused, so a misspelled key cannot fall back to writing
unencrypted objects. The block is read by `s3_native` only: any other backend
refuses a mode other than `none` at load, because it would write plaintext
while the config says otherwise. SSE-C (a key VTOP would have to supply on
every request) is out of scope. How it is checked, and what the identity needs
to be allowed, is in the
[security model](../SECURITY_MODEL.md#7-data-at-rest-and-object-immutability).

```yaml
upload:
  server_side_encryption:
    mode: sse-kms
    kms_key_id: arn:aws:kms:eu-west-1:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab
    bucket_key: true
```

| Key | Default | Meaning |
|---|---|---|
| `mode` | `none` | `none`; `sse-s3` (`x-amz-server-side-encryption: AES256`, keys the store manages); or `sse-kms` (`aws:kms`). Verification fails the batch when the store reports no encryption, or an algorithm other than the one asked for. |
| `kms_key_id` | - | `sse-kms` only, and optional. **Unset**, the request carries `aws:kms` and no key id, so the store applies its default KMS key: on AWS, the account's AWS-managed `aws/s3` key, which has no monthly charge. Verification then accepts any `aws:kms` object and checks the algorithm only; it does not check that the key is `aws/s3`. **Set** (a key id, a key ARN, an alias or an alias ARN), it is sent with every write and verification also checks the key the store reports: a match by key id or by key ARN passes, anything else fails the batch. A store reports the key's ARN and never an alias, so for an alias only the algorithm is checked and the engine says so at startup. Refused with any other mode. |
| `bucket_key` | `false` | `sse-kms` only: ask S3 to use an S3 Bucket Key, which cuts the KMS requests a busy bucket makes. Not checked at verification. Refused with any other mode. |

### A local archive on its own disk

With `backend: localfs` the archive is often a mounted disk or share. While it
is not mounted, its path is an empty directory on another disk, and an object
written there is hidden or gone once the disk is back.

The engine therefore puts a file, `.vtop-archive`, into
`<local_path>/<bucket>/` before the first object. While that file is missing,
nothing is written: each batch fails, its source data stays, and it is
archived when the disk is back. If a bucket has never had the file, the engine
looks for the newest objects the ledger has in it, or in the other buckets if
it has none there:

- one of them is there: an archive from a release before v0.12.15, or a new
  bucket in it. It gets the file;
- the ledger has no object at all: a new archive. The directory and the file
  are created;
- none is there: nothing is written, and with a literal `bucket` the engine
  does not start. Mount the disk. If the directory is right all the same,
  create the file: `mkdir -p <local_path>/<bucket>` and
  `touch <local_path>/<bucket>/.vtop-archive`. That is the case for a new disk,
  for objects that were moved away, for a ledger that archived to another
  backend before, and for a bucket per day whose earlier directories are all
  gone.

With a template in `bucket`, each bucket is looked at before its first upload
and not at the start. Do not delete the file, and copy it when you move the
archive.

Reads ask the same question. While neither the file nor a recorded object can
be found, an object that is not there is not called missing: a verified batch
waits, `vtopctl scrub` reports it as `unreadable`, and `delete_after_commit`
keeps the source file.

**Not covered:**

- a disk that is not mounted at the very first start of an engine, while its
  ledger has no committed object;
- a mount point into which an earlier release archived: it holds objects of the
  ledger, so it is taken for the archive, and stays so. Mount the disk before
  the first start of v0.12.15, and move such objects away from the bare mount
  point first;
- a disk mounted below the bucket's directory, such as at
  `<local_path>/<bucket>/<prefix>`: the file is then on the disk above it;
- a bucket on a disk of its own that has no file yet and no rows in the ledger
  (new, or pruned), while other buckets under the same `local_path` are there;
- a bucket's directory in which the engine may not create a file. It says so in
  a WARN; create the file by hand;
- `vtopctl tier copy` to a bucket without the file. It has no ledger to ask.

## `partitioning`

| Key | Default | Meaning |
|---|---|---|
| `template` | `tenant={tenant}/source={source}/format={format}/year={yyyy}/month={mm}/day={dd}/hour={hh}/` | Object key layout under `upload.prefix`. |
| `time_source` | `seal` | Which clock fills `{yyyy}` to `{hh}`: `seal`, when the batch was sealed; or `event`, the earliest record time the source reported (Kafka message timestamps), falling back to the seal time. |

Placeholders, in `template` and in `upload.bucket`: `{tenant}`, `{source}`,
`{format}` (the format's extension, such as `cef` or `jsonl`), `{yyyy}`,
`{mm}`, `{dd}`, `{hh}`, and `{retention_class}` for a stream that sets one. An
unknown placeholder resolves to nothing; in `upload.bucket` the engine warns
about it.

### Bucket names

The engine writes only to bucket names of lower case letters, digits and single
dashes.

- **A name with a dot, a double dash, `/` or `:` (such as an ARN) is refused**
  at the start, and by every command that reads the configuration. It can name
  another bucket than the one the engine would write to. For an access point,
  use its alias. Releases before v0.13.0 rewrote such a name without a
  word: `logs.example.com` was archived to `logs-example-com`.
- **Any other name is rewritten, with a warning at the start:** upper case to
  lower case, and every other character to a dash. A new S3 bucket cannot be
  named `Telemetry_CEF`, so the engine takes `telemetry-cef`. With
  `backend: localfs` a name with dots is treated the same way.
- **A placeholder's value is always rewritten like that.** With
  `logs-{tenant}`, the tenants `acme_eu` and `acme.eu` share one bucket. The
  engine warns at the start when two configured tenants can.

## Metadata node: backups

These two keys are not in `config.yaml`. They belong to the config of a metadata node
(`vtop-node meta`), or to the `meta` part of a node with both roles, from v0.14.0. Such a
config refuses unknown keys, so an older node does not start with them.

| Key | Default | Meaning |
|---|---|---|
| `backup_dir` | — | The directory into which this node writes a copy of the metadata when it leads and `vtopctl meta backup` asks for one. An absolute path of a directory that exists; the node does not create it, and starts with a warning if it is missing. It must not be in `data_dir`, nor contain it. On a node with both roles the same holds for the `data_dir` of the data role. Otherwise the node refuses to start. If it gives no answer within five seconds, the node starts and refuses backups until it does. Unset, each request is refused. The path comes from here only; a request cannot name one. |
| `backup_max_files` | `16` | With this many backups in `backup_dir`, unfinished ones counted, the next one is refused. The node never deletes one. At least 1. |

How to take, check and keep them is in
[Take a backup of the metadata](../operate/backup-and-recovery.md#take-a-backup-of-the-metadata).

## Environment variables

Secrets and deployment overrides come from the environment; the list is on
[Config basics](basics.md#environment-variables).

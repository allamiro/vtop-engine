# Supported Kafka brokers

The Kafka source (`sources.kafka`) reads through librdkafka, which the
binaries compile in. This page says which brokers that path is tested
against, what "tested" covers, and what is not tested.

## Supported range

- **Apache Kafka 3.7 to 4.4**, KRaft, every release line in the table below.
  The oldest, 3.7, is the first release the official `apache/kafka` image
  exists for.
- **Listeners:** PLAINTEXT, TLS (`security_protocol: SSL`), TLS with a
  client certificate (mutual TLS), and SASL over PLAINTEXT or TLS, with the
  mechanisms PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512.
- **One broker that is not Apache Kafka:** Redpanda, smoke-tested (see
  below).
- **Compressed topics:** gzip, snappy, lz4 and zstd. Releases up to v0.12.13
  cannot read zstd: a pass that meets a zstd batch ends with an error and
  reads nothing from any topic. On those releases, exclude such topics
  (`topic_exclude_regex`).

Anything outside this is either listed under "Not tested" or not claimed.

## Tested releases

"Supported" means the release below is run every night by the
[kafka matrix](https://github.com/allamiro/vtop-engine/blob/main/.github/workflows/kafka-matrix.yml)
workflow: a single-node KRaft broker from the official `apache/kafka` image,
pinned by digest, and the whole live-broker test suite
(`tests/integration_kafka_to_minio.rs`, every test marked `#[ignore]`)
against it; the leg fails unless all of them pass. That suite includes the
read and commit tests, the stale-commit tests of #614 and the
stall-recovery tests of #623. A leg first checks that the broker reports the
release it is named for.

| Kafka release line | Patch tested | When it runs |
|---|---|---|
| 3.7 | 3.7.2 | nightly, and on every pull request that changes the Kafka path |
| 3.8 | 3.8.1 | nightly |
| 3.9 | 3.9.2 | nightly |
| 4.0 | 4.0.2 | nightly |
| 4.1 | 4.1.2 | nightly |
| 4.2 | 4.2.2 | nightly |
| 4.3 | 4.3.2 | nightly; the per-pull-request `kafka integration (live broker)` job runs 4.3.1 |
| 4.4 | 4.4.0 | nightly |

Other patch releases of these lines are expected to behave the same and are
not run. A pull request that changes the workflow or `scripts/kafka-broker.sh`
runs every release in the table (plaintext) before it merges, and the oldest
and newest releases through every listener below.

## Authentication and encryption

The same suite runs through each of these listeners, on the release named in
the second column, and each leg also runs the refusal tests of
`tests/integration_kafka_auth.rs`. A leg is one broker with one listener; the
broker is started by `scripts/kafka-broker.sh`, which also creates the user
(`vtop`) and, for TLS, a CA and a server certificate for `localhost` (and,
for mutual TLS, a client certificate that CA signed and one another CA
signed).

| Listener (`security_protocol`) | `sasl_mechanism` | Releases | Refusal tests |
|---|---|---|---|
| `PLAINTEXT` | none | every release | none: there is nothing to refuse |
| `SSL` | none | every release | no CA, another CA, a plaintext client |
| `SSL`, client certificate required | none | 3.7.2 and 4.4.0 | the TLS ones, no client certificate, a client certificate another CA signed |
| `SASL_SSL` | `SCRAM-SHA-512` | every release | the SASL ones of the rows below, and the TLS ones |
| `SASL_PLAINTEXT` | `PLAIN` | 3.7.2 and 4.4.0 | wrong password, unknown user, no credentials, a client with no SASL |
| `SASL_PLAINTEXT` | `SCRAM-SHA-256` | 3.7.2 and 4.4.0 | the same |
| `SASL_PLAINTEXT` | `SCRAM-SHA-512` | 3.7.2 and 4.4.0 | the same |

The refusal tests first read the topic with the right credentials, so a
refusal is the credential's doing and not a broker that is down, and then
present the wrong one: the source must fail within a bounded time, with an
error that does not contain the password, and read no record. They run nightly
and on dispatch, never on an ordinary pull request.

The legs' client settings are exactly the `sources.kafka` settings
(`security_protocol`, `sasl_mechanism`, `sasl_username`, `sasl_password_env`,
`ssl_ca_location`, `ssl_certificate_location`, `ssl_key_location`), set through `VTOP_TEST_KAFKA_*` environment variables read
by the test config (`tests/kafka_broker_env.rs`).

## Mutual TLS

A listener that requires client certificates (`ssl.client.auth=required`)
takes a certificate and its key:

```yaml
sources:
  kafka:
    security_protocol: SSL          # or SASL_SSL
    ssl_ca_location: /etc/vtop/kafka/ca.pem
    ssl_certificate_location: /etc/vtop/kafka/client.pem
    ssl_key_location: /etc/vtop/kafka/client.key
    # ssl_key_password_env: VTOP_KAFKA_KEY_PASSWORD   # for an encrypted key
```

Both files are PEM. The certificate and the key are set together, and only
with `SSL` or `SASL_SSL`; anything else is refused when the config loads,
naming the keys. A key passphrase is read from the environment variable
`ssl_key_password_env` names, never from the file. Keep the key readable by
the engine's user only. An engine older than this setting ignores the keys
and connects without a certificate, which such a listener refuses.

The `mtls` legs above run the whole suite presenting the certificate, and
check that the broker refuses a client with none and one whose certificate
another CA signed.

## What the archive keeps of a record

**The value, and nothing else.** An archived object holds the values of a range
of records in offset order, each ended by a newline. The manifest and the ledger
name the topic, the partition and the first and last offset. From the archive you
get back the values as lines, not the records:

| In the topic | In the archive |
|---|---|
| Key, headers, the timestamp and offset of each record | not kept |
| A record without a value (a tombstone) | an empty line, as for an empty value |
| A value with a newline in it (Avro, Protobuf, formatted JSON, a stack trace) | the same bytes, but nothing says where the record ends |
| A value that ends in a newline | the same line as for the value without it |
| Records removed by compaction, records of aborted transactions, transaction markers | nothing: line N is not the first offset plus N |

For one JSON document or log line per record, with a key you do not need, this
loses nothing. Otherwise keep the topic's own retention as long as you need the
records, or put what you need into the value.

The engine says once per topic, in a WARN, which of the first three it has met,
and again after a restart, and counts it in `vtop_kafka_partition_events_total`
(`not_kept_null`, `not_kept_newline`, `not_kept_key`, `not_kept_headers`).
Verification, `vtopctl scrub` and `vtopctl audit-coverage` do not see it: they
compare the archive with what was to be written.

## A three-broker cluster

The [kafka cluster](https://github.com/allamiro/vtop-engine/blob/main/.github/workflows/kafka-cluster.yml)
workflow starts three Apache Kafka 4.4.0 nodes in KRaft, each broker and
controller (`scripts/kafka-cluster.sh`). The restart tests' topics are at
replication 3 with `min.insync.replicas` 2; the live suite's own topics keep
the replication 1 it creates them with. It runs the whole live suite with the three
nodes as `bootstrap_servers`, and then `tests/integration_kafka_cluster.rs`:

- the leader of the partition the engine is reading is stopped between two
  batches, records keep arriving at the other two nodes, and the node is
  started again and catches up while the engine reads on;
- a follower is stopped the same way.

Each requires every record committed exactly once, in order, without a
restart of the engine, and the consumer group's offset at the end of the
partition. It runs nightly and on dispatch, and on a pull request that
changes the workflow, the script or the test.

## A topic that is deleted and created again

The [kafka recreated topic](https://github.com/allamiro/vtop-engine/blob/main/.github/workflows/kafka-recreated-topic.yml)
workflow runs `vtopctl run` against an Apache Kafka 4.4.0 broker while its
topic is deleted and created again under the same name
(`scripts/kafka-recreated-topic.sh`): with the broker out of reach, with a
producer that writes on, with batches of the old topic under way, with a failed
batch of it still to be read again, with the engine stopped, stopped and started
again while the broker does not answer, killed in the middle of the change, and
killed with a second recreation before the next start. Each requires every record
of the new topic in the store, from its first offset. It runs once with the
ledger in SQLite and a local store and once in PostgreSQL and an S3 server,
nightly and on dispatch, and on a pull request that changes the workflow, the
script or the Kafka source. What an operator sees and does is in the
[runbook](../operate/runbooks.md#vtopkafkatopicrecreated).

## A broker that is not Apache Kafka

**Redpanda v26.3.1** (`redpandadata/redpanda`, a single node in
`dev-container` mode, pinned by digest) runs a smoke of the live suite on its
plaintext listener, nightly and on dispatch: nine of the suite's tests, covering a read, a commit that moves progress and nothing else does, the stale-commit tests of #614 and the stall-recovery test of #623. The leg fails unless every one passes, and a leg first checks that the broker reports `v26.3.1`. The whole suite also passed on this release when it was run by hand; it is not in the nightly. Redpanda with
authentication or TLS is not tested. Other Kafka-compatible brokers are not
tested and nothing here is claimed for them.

## Not tested

- **ZooKeeper-mode brokers and releases before 3.7.** Expected to work, since
  the engine uses only the consumer, offset-commit and topic-metadata APIs,
  whose versions librdkafka negotiates with each broker, but untested. 3.7 is
  the first release with an official `apache/kafka` image.
- **Brokers other than Apache Kafka and the Redpanda smoke above.**
- **Clusters larger than three brokers, and other failures.** The cluster
  job below stops one node at a time, in an orderly way; a crash, a network
  partition and a rolling upgrade are not exercised.
- **SASL OAUTHBEARER and delegation tokens.** Not tested.
- **Kerberos (SASL GSSAPI).** Needs a build with `--features kafka-gssapi`
  ([from-source.md](from-source.md)) and is not tested.

## Run the suite against one release

The CI legs and a local run start the broker with the same script:

```bash
scripts/kafka-broker.sh up apache/kafka:3.7.2
scripts/kafka-broker.sh seed
VTOP_TEST_KAFKA=localhost:9092 \
  cargo test -p vtop-cli --test integration_kafka_to_minio -- --ignored
scripts/kafka-broker.sh down
```

The script publishes port 9092 and advertises `localhost`. To run the tests
from another container, set `KAFKA_ADVERTISED_HOST` and
`KAFKA_DOCKER_NETWORK`, or start the test container with
`--network container:vtop-kafka-broker` and keep the defaults; the script's
header lists every setting.

The script's other listeners, and the refusal tests, are run the same way:

```bash
scripts/kafka-broker.sh up apache/kafka:3.7.2 sasl-ssl     # or tls, sasl-plaintext
scripts/kafka-broker.sh seed
# client-env prints the VTOP_TEST_KAFKA_* lines for the running broker; its
# argument is the SASL mechanism (PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512).
set -a; eval "$(scripts/kafka-broker.sh client-env SCRAM-SHA-512)"; set +a
cargo test -p vtop-cli --test integration_kafka_to_minio -- --ignored
# sasl_ tests need a SASL listener, tls_ tests a TLS one (sasl-ssl has both)
cargo test -p vtop-cli --test integration_kafka_auth -- --ignored sasl_
cargo test -p vtop-cli --test integration_kafka_auth -- --ignored tls_
scripts/kafka-broker.sh down
```

A Redpanda image takes the plain mode only:
`scripts/kafka-broker.sh up redpandadata/redpanda:v26.3.1`.

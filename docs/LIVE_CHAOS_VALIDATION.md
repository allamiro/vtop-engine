# Live cluster chaos validation

The `scripts/live-chaos` harness runs metadata and native data-plane nodes as
real operating-system processes with real filesystem durability and mTLS TCP
transport. It complements the deterministic simulated-disk and fault-router
suites; it does not replace them.

## Build and run

```bash
cargo build --release -p vtop-node -p vtop-cli --no-default-features
scripts/live-chaos/run-all.sh
```

For a faster local correctness pass, build the same packages without
`--release` and run with `CHAOS_PROFILE=debug`.

The scenarios with a stock Kafka client (17 to 21, 24 to 27, 30, 32, 33, 39 and 40) need
`kcat` or `kafkacat`. Use one on librdkafka 2.5.0 or newer; `kcat -V` prints the
release. An idempotent producer of librdkafka 2.3.0 and 2.4.0 can stop by itself with
`Unable to reconstruct MessageSet` after a failover
([librdkafka #4736](https://github.com/confluentinc/librdkafka/issues/4736)), and
Ubuntu 24.04's `kcat` runs on 2.3.0. CI installs its client with
`scripts/live-chaos/install-kafka-client.sh`: Ubuntu's `kcat` on the
librdkafka release that `Cargo.lock` pins.

The Linux host needs `bash`, `openssl`, `curl`, a C compiler, `unshare`, `ip`,
and `iptables`. Unprivileged user and mount namespaces must be enabled. Each
scenario owns a fresh `$TMPDIR/vtop-chaos.*` directory (`/tmp` when `TMPDIR`
is unset) and removes it on exit; `CHAOS_KEEP=1` retains generated evidence.
A caller-supplied `CHAOS_WORKDIR` is never deleted automatically.
For `run-all.sh`, that value is treated as a root and each scenario receives
its own named subdirectory; for a directly invoked scenario it is the exact
work directory.

Every scenario preflights its required tools, binary executability, scratch
writability, and free space before starting nodes. Namespace-dependent
scenarios also test the exact user/mount/network namespace capability they
need. Failures include a remediation, such as selecting a larger local disk,
moving `CARGO_TARGET_DIR` to an exec-enabled filesystem, or enabling the
required Linux namespaces. A scratch filesystem mounted `noexec` is supported:
compiled fault-injection shims are kept under `target/live-chaos`, and the
harness prints a notice explaining `TMPDIR`, `CHAOS_WORKDIR`, and
`VTOP_TEST_EXEC_TMPDIR` alternatives. If `target/live-chaos` is not writable,
set `CHAOS_SHIM_DIR` to a writable local directory. Override the conservative
256 MiB free-space check with `CHAOS_MIN_FREE_MIB` only after reviewing
scenario sizes.

### Environment overrides

All deployment-sensitive harness values have defaults and can be overridden
without editing a scenario:

| Setting | Default | Purpose |
|---|---:|---|
| `CHAOS_WORKDIR` | unset | Exact directory for one scenario; root of per-scenario directories under `run-all.sh`. |
| `CHAOS_TMPDIR` | `$TMPDIR`, then `/tmp` | Parent directory for automatically generated, unique work directories; created when missing. |
| `CHAOS_SHIM_DIR` | `target/live-chaos` | Writable directory for compiled `LD_PRELOAD` fault shims. |
| `CHAOS_MIN_FREE_MIB` | `256` | Scratch-space preflight floor. |
| `CHAOS_PROFILE` | `release` | Cargo target profile directory containing `vtop-node` and `vtopctl`. |
| `CHAOS_META_HOST`, `CHAOS_DATA_HOST` | `127.0.0.1` | Metadata and native/replica listen hosts. |
| `CHAOS_META_PEER_BASE_PORT` | `9100` | Metadata peer ports are this base plus node ID. |
| `CHAOS_META_ADMIN_BASE_PORT` | `9200` | Metadata admin ports are this base plus node ID. |
| `CHAOS_REPLICA_BASE_PORT` | `9300` | Replica ports are this base plus replica number. |
| `CHAOS_NATIVE_PORT` | `9400` | Native producer/fetch port. |
| `CHAOS_KAFKA_BASE_PORT` | `9420` | Kafka gateway listeners (#225): kafka-0 for scenario 16's standalone and scenario 26's, kafka-1 for scenario 17's leader, kafka-2 for scenario 18's, kafka-3 for scenarios 19 and 20, kafka-4 and kafka-5 for the two partitions of scenarios 21 and 24, kafka-5 again for scenario 25's, kafka-6 to kafka-8 for the three candidates of scenarios 27, 28, 30 to 33 (#751) and 39, in either shape, and kafka-6 again for scenario 40's leader. |
| `CHAOS_KAFKA_RECORDS`, `CHAOS_KAFKA_KILL_AFTER_ACKS`, `CHAOS_KAFKA_FAILOVER_LIMIT_SECONDS` | `4000`, `800`, `60` (scenario 27); `3000`, `600`, `60` (scenario 28) | The records streamed, the acknowledgements after which the leader is killed, and the longest the client may wait for an acknowledgement after the kill (#751). |
| `CHAOS_RESTART_LIMIT_MS` | the lease less one renewal interval (`10000`) | Scenario 39: the longest time from the kill of the leader to a new leader. Set it above two leases to measure a build that waits for the old lease. `CHAOS_39_UNLOCKED=1` (default `0`) makes the lock of the data directory impossible for the restarted node; the limit is then a lease more (`25000`), and a leader before the old lease can have run out fails the run. The scenario takes `CHAOS_KAFKA_RECORDS` and `CHAOS_KAFKA_KILL_AFTER_ACKS` as scenario 27 does, and its lease defaults are 15000, 5000 and 2000 ms. |
| `CHAOS_40_CLIENTS`, `CHAOS_40_STALLS`, `CHAOS_KAFKA_STALL_SECONDS`, `CHAOS_40_ACKS_BETWEEN`, `CHAOS_KAFKA_RATE`, `CHAOS_40_MAX_IN_FLIGHT` | `librdkafka jvm`, `3`, `6`, `900`, `300`, `5` | Scenario 40: the producers to run, each on a fresh cluster (the Java one needs `CHAOS_KAFKA_HOME` or `CHAOS_KAFKA_IMAGE`, and is left out with a log line without them), how often both followers are stopped and for how long (3 to 12 s, since the leader waits 2 s for a quorum and its lease must outlast the stop), the acknowledgements between two faults, records a second, and the leader's `kafka.max_in_flight_produce` (2 to 5). It streams 18,000 records (`CHAOS_KAFKA_RECORDS`) and has the lease of scenario 39. |
| `CHAOS_KAFKA_PACE_EVERY`, `CHAOS_KAFKA_PACE_SLEEP` | `10`, `0.1` | Scenario 27's pace: a pause of that many seconds after every that many records, 100 records a second. Scenario 28 sets `CHAOS_KAFKA_RATE` (default `100`), records a second, instead. |
| `CHAOS_KAFKA_HOME`, `CHAOS_KAFKA_IMAGE`, `CHAOS_KAFKA_STRATEGIES` | unset, unset, `rebootstrap none` | Scenario 28's (and 31's) client: an unpacked Apache Kafka distribution, or an `apache/kafka` image to copy `/opt/kafka` out of with `docker`; with neither the scenario skips. The `metadata.recovery.strategy` values to run, one failover each. A JVM (17 or newer) must be on `PATH`. |
| `CHAOS_KAFKA_SHAPE` | `split` | The processes the Kafka-candidate scenarios (27, 28, 32, 33) run on (#751): `split` is three `vtop-node meta` processes beside three `vtop-node data` candidates; `colocated` is three `vtop-node node` processes, each a metadata voter and a candidate, whose lease asks its own voter first and lists all three in `admin_peers`. Scenarios 30 and 31 set `colocated` and run 27 and 28. |
| `CHAOS_KAFKA_KILL_AFTER_CONSUMED`, `CHAOS_KAFKA_COMMIT_INTERVAL_MS`, `CHAOS_KAFKA_GROUP_CLIENTS` | `800`, `500`, `librdkafka jvm` | Scenario 33: the deliveries after which the leader (and the group's coordinator) is killed, the JVM consumer's `auto.commit.interval.ms`, and the consumers to run, each on a fresh cluster (the JVM one needs `CHAOS_KAFKA_HOME` or `CHAOS_KAFKA_IMAGE`, and is left out with a log line without them). `kcat` commits at librdkafka's own 5 s: its `-X` tries the topic configuration first, and `auto.commit.interval.ms` is also the name of a legacy topic property, which is where it lands. |
| `CHAOS_KAFKA_PAUSE_AFTER_ACKS`, `CHAOS_KAFKA_RESUME_ACKS`, `CHAOS_KAFKA_PAUSE_LIMIT_SECONDS` | `800`, `200`, `120` | Scenario 32: the acknowledgements after which the leader is paused, how many more must arrive through the new leader before the old one is resumed, and the longest the client may wait for an acknowledgement after the pause. A paused leader keeps its socket open, so librdkafka waits out its own timeouts before it looks elsewhere: 60 to 71 s in CI under either lease, so the bound is 120 s (it was 90 when it assumed the 30 s request timeout alone). |
| `CHAOS_META_METRICS_BASE_PORT` | `9500` | Metadata `/metrics` ports are this base plus node ID (#224). |
| `CHAOS_DATA_METRICS_BASE_PORT` | `9600` | Data-plane `/metrics` ports: base+0 for the leader, base+1/2 for followers. |
| `CHAOS_TOPIC_UUID` | `aaaaaaaa-…-b1` | Metadata's UUID for the topic, distinct from the wire-level topic name. |
| `CHAOS_LEASE_DURATION_MS` | `6000` | Range-lease TTL (#223). Short so a scenario need not sit through a production-length lease. |
| `CHAOS_LEASE_RENEW_MS` | `2000` | Renewal interval — a third of the TTL, so two renewals can fail without a failover. |
| `CHAOS_LEASE_POLL_MS` | `500` | How often a non-holder re-checks for a lapsed lease. |
| `CHAOS_READY_TIMEOUT_SECONDS` | `20` | Process readiness deadline. |
| `CHAOS_ELECTION_TIMEOUT_SECONDS` | `30` | Election and convergence deadline. |
| `CHAOS_PROGRESS_TIMEOUT_SECONDS` | `30` | Producer-progress deadline. |
| `CHAOS_PRODUCE_MAX_RETRIES`, `CHAOS_PRODUCE_MAX_ACK_GAP_MS` | `3`, `10000` | What the producer of scenario 23 and of the repair drill may live through from the moment the scenario has taken a replica away: how many refusals that read `Overloaded quorum not reached` it answers by sending the batch again from the acknowledged floor, each time at least 2.2 s after the attempt before and after the last acknowledgement, and the longest time without an acknowledgement. The remaining follower missing one metadata read costs one refusal and a little over 2 s. A range that stays refused uses up the retries in 7 to 9 s, and a leader that never answers runs into the second bound; either fails the scenario, and the failure says which. While every replica is up the first refusal ends the stream, and so does any other refusal at any time, the broker's other `Overloaded` ones included. Every other scenario fails on the first refusal, or bounds its own retries by a deadline. |
| `CHAOS_STOP_TIMEOUT_SECONDS` | `10` | Hard-stop observation deadline. |
| `CHAOS_CLUSTER_ID`, `CHAOS_RANGE_ID`, `CHAOS_SEGMENT_ID` | deterministic UUIDs | Fixture identities. |
| `CHAOS_PRINCIPAL_ID`, `CHAOS_LEADER_UUID`, `CHAOS_FOLLOWER1_UUID`, `CHAOS_FOLLOWER2_UUID` | deterministic UUIDs | TLS/data-plane fixture identities. |
| `CHAOS_TOPIC`, `CHAOS_FENCING_EPOCH` | `chaos.v1`, `18` | Native range and fencing fixture values. |
| `CHAOS_GROUP_COMMIT` | unset | For the configs the harness writes, `on` or `off` writes `group_commit: { enabled: true }` (or `false`) into every config of a node that takes produce requests: a leader, a standalone node, a candidate and a promoted follower, never a follower (#752). Unset leaves the section out, so the binary's default decides. Scenario 25 is the exception: it always writes its own section with group commit on, whatever this says. See [Group commit on](#group-commit-on-752). |
| `CHAOS_SCENARIOS` | unset | `run-all.sh` only: the scenario numbers to run (`"04 05b 23"`); a number no scenario has is an error. |

A metadata election can come at any time on a loaded host, also in a scenario
that does not touch the metadata plane. So every data node with a `lease` block
names all three metadata voters in `lease.admin_peers`, and the scenarios' own
reads of a lease, reads of a placement and set-up commands go on to the voter
that leads. `meta_admin` and `emit_admin_config` ask one node and no other. They
are for what a node says of itself, and for a node that has to refuse.

Scenario workloads are parameterized too: `CHAOS_BRINGUP_*`, `CHAOS_GROW_*`,
`CHAOS_KILL9_*`, `CHAOS_DISKFULL_*`, `CHAOS_FSYNC_*`, `CHAOS_CLOCK_*`, and
scenario 23's `CHAOS_611_SEED`, `CHAOS_611_SHARED`, `CHAOS_611_BATCH` and
`CHAOS_611_SUFFIX_MAX`.
The defaults in the scenario table are the minimum reference workloads used
for the documented assertions. Invalid values, port collisions, and a
disk-full workload too small to exhaust its tmpfs fail during preflight with
an actionable message.

## Readiness gating

Node startup is gated on `GET /readyz` (#224), not on a stdout ready marker.
The marker proves a node reached the end of its startup path exactly once; the
endpoint reports whether it is servable *right now*, which is a different and
stronger claim — a marker cannot go back to false when a leader is fenced, a
partition heals, or a disk fills. Scenarios that need the current state call
`await_ready` / `await_not_ready`, and a failed gate prints the reason the node
served rather than only an HTTP code.

Nodes started inside their own network namespace (scenario `06`) are not
reachable from the harness, so the marker remains their only available signal.
Everywhere else the health gate is authoritative.

Because those gates are now load-bearing for every other scenario, the
endpoints themselves get a scenario: `08-operational-surface`. A gate nobody
checks is a gate that silently stops working.

## Scenarios and assertions

| Scenario | Live fault or transition | Assertions |
|---|---|---|
| `00-bringup` | Three metadata voters and three native replicas start cold | Metadata election/commit converges; 5,000 quorum-acknowledged records read back byte-exactly; every replica seals and passes `vtopctl segment verify`. |
| `01-meta-membership-grow` | Metadata membership grows 3 → 5 during committed metadata proposals and a concurrent 100,000-record native producer | No proposal is lost; all five voters converge and catch up; native produce/fetch remains byte-exact; all native replicas independently verify. |
| `02-meta-membership-shrink-fenced-leader` | Metadata membership shrinks 5 → 3 with the current leader removed | A survivor takes leadership and commits; the removed voter leaves membership and refuses direct proposals. |
| `03-meta-voter-replacement` | A fresh metadata learner catches up and replaces one voter | Replacement catches up before promotion; the retired voter can be killed without losing metadata availability. |
| `04-leader-kill9-durability` | Native leader receives `SIGKILL` during quorum production | Every acknowledged record survives recovery; fetch stays below the reported committed HWM; both followers contain the acknowledged floor; all recovered artifacts independently verify; the producer's and the recovery read's [operation history](#operation-histories-728) passes the checker. |
| `05-follower-diskfull` | One follower writes into an 8 MiB tmpfs until `ENOSPC` | Leader plus healthy follower continue quorum commits; the full follower stays alive and reports only its durable prefix; its recovered prefix and both healthy artifacts verify. |
| `05b-follower-fsync-failure` | One follower's live `fsync`/`fdatasync` calls return `EIO` | The failing follower remains fail-closed at its durable prefix while the healthy quorum commits; all recovered artifacts verify. |
| `06-partition-meta-leader` | Per-node network namespaces plus `iptables` isolate the metadata leader's peer traffic | Survivors elect and commit in a higher term; the isolated leader cannot commit; after healing it steps down, converges, and refuses direct proposals. |
| `07-clock-skew` | `CLOCK_REALTIME` on one metadata node is shifted +1 hour while monotonic time stays honest | The shim proves the applied clock offset; exactly one leader is observed; proposals commit and the skewed member converges. |
| `09-range-leader-failover` | A range leader is `SIGKILL`ed mid-flight under sustained quorum produce, and the follower holding the acknowledged floor is restarted as a lease-driven leader over the data it already replicated (#223) | The follower acquires the lease within the TTL at a strictly higher fencing epoch; every acknowledged record is still readable byte-exactly once the new quorum settles; the restarted old leader (on its own ports) never reports ready and is refused with a `Fenced` error under its stale epoch; every surviving replica artifact verifies offline; the [operation history](#operation-histories-728) of both producers, the fenced probe and every read passes the checker. |
| `10-colocated-node` | `vtop-node node` hosts a metadata voter and a data replica in ONE process (#215), which is then `SIGKILL`ed and restarted | One `/metrics` scrape carries both planes; `/readyz` opens only as the conjunction of both roles and both then serve (admin RPCs, produce); every acknowledged record survives the shared-fate restart byte-exactly and the sealed artifact verifies offline. |
| `08-operational-surface` | Every node's `/metrics`, `/healthz`, and `/readyz` under a live cluster (#224) | The metric names the dashboards query are published on every role; exactly one node claims Raft leadership over `/metrics`; the committed offset agrees between `/metrics` and `vtopctl node status`; the endpoint answers `GET` only; a killed node stops answering its health gate while survivors stay ready. |
| `11-admin-authorization` | Admin transport authorization enforced by the running binary over real mTLS (#238) | An operator certificate retains the full surface; a data-node certificate is refused membership changes (and the refusal says so), may still read, and can still acquire its **own** range lease — so the policy does not break the failover path. |
| `12-data-replica-replacement` | A data replica is lost permanently; a fresh node joins, is repaired from a survivor, and the dead replica is retired (#242) | The replica set committed is the one placement computed; `vtopctl node repair` populates the newcomer byte-for-byte and the artifact verifies independently; retirement is **refused before** the replacement proof commits and accepted after; every previously acknowledged record remains readable. |
| `13-orderly-shutdown` | The range leader and a follower are stopped with SIGTERM instead of SIGKILL (#280) | The signal is handled within a deadline (an ignored SIGTERM fails the scenario); the departing leader releases its range lease so the replacement acquires it without waiting out the lease deadline; every acknowledged record is readable after the handoff; both stopping nodes write their final commit boundary; the stopped leader's sealed artifact verifies offline. |
| `14-candidate-failover` | Three identical candidate configs; the range leader is SIGKILLed mid-hold (#284) | Exactly one candidate takes the range from ONE config shape — the winner is not scripted; quorum produce lands at the winner's own native address; after the kill a SURVIVOR takes the range with no process started, no config rewritten, and no port moved — the promotion appears in its log as a role change, not a restart; quorum produce resumes at the new epoch on the survivor's own address; every record acknowledged before the kill is intact; the survivor serves within 3 s (`CHAOS_PROMOTION_SERVE_LIMIT_MS`) of the lease changing hands, at a write quorum of replica streams, and logs that it serves with 1 of 2 streams connected (#750: it used to wait its whole 10 s deadline for the killed leader's stream). The producers, every read and who led are recorded, and both history checkers pass (#728). |
| `15-plaintext-lab` | The whole cluster on loopback without a certificate: every plane `transport: plaintext` (#294) | The lab boots and serves; a leased replicated leader is refused on a plaintext replica plane, naming the knob to turn (`replica_transport: tls`); a plaintext listener off loopback is refused, naming the way out; the warnings are on the log. |
| `16-kafka-gateway` | A standalone node serves Kafka's wire protocol beside its native plane (#225), exercised with nothing but bash and `/dev/tcp` | ApiVersions v0 answers with the served keys; Metadata v1 names the range's topic behind the gateway; a version outside the served range is refused by closing the connection; the ready line names the listener and the node warns that the protocol carries no vtop identity. |
| `17-kafka-stock-client` | librdkafka (`kcat`) against the gateway on a leader with two followers; one follower is `SIGKILL`ed while ONE paced producer is mid-stream (#225 acceptance) | 20,000 keyed records produced with `acks=all` by one process, every delivery a quorum acknowledgement; the kill lands after a watermark floor and before the stream ends (the scenario fails if the producer had already finished); the same process finishes with no failed delivery and the watermark reaches 20,000; the same client reads everything back byte-exact and in order from `-o beginning`; the surviving follower's committed offset covers every acknowledgement; the leader's and the follower's sealed segments pass `vtopctl segment verify`. |
| `18-kafka-idempotent-producer` | librdkafka (`kcat`) with `enable.idempotence=true` against the gateway on a leader with two followers; InitProducerId mints the id, and BOTH followers are `SIGSTOP`ped mid-stream past the client's request timeout so it retries batches the leader still holds; every retry is answered with its original offset (#457 slice 1 acceptance) | 20,000 keyed records produced with `acks=all` and `enable.idempotence=true` by one process; the stall (both followers `SIGSTOP`ped) lands after a watermark floor and before the stream ends (the scenario fails if the producer had already finished); the same process finishes with no failed delivery and no fatal error, and the watermark reaches 20,000 — not one more; the leader's log names at least one retried set acknowledged with its original offset; the same client reads everything back byte-exact, in order and with no key twice from `-o beginning`; follower 1's committed offset covers every acknowledgement; the leader's and follower 1's sealed segments pass `vtopctl segment verify`. |
| `19-kafka-consumer-group` | librdkafka's consumer group (`kcat -G`) against the gateway on a leader with two followers (#457 slice 2): FindCoordinator, JoinGroup, SyncGroup, Heartbeat, OffsetFetch and LeaveGroup, the client-side assignor assigning the range's one partition; auto-commit on at a short interval, the durable store being the next slice | 5,000 keyed records produced; the group consumer's rebalance line names `TOPIC [0]`; it reads all 5,000 byte-exact and in order from the earliest offset and exits at the end; every commit is refused BY NAME on the leader's log (no store yet), the refusal is on the client's log, and the consumer reads everything and exits clean with no other error; the leader's sealed segment passes `vtopctl segment verify`. |
| `20-kafka-offsets-resume` | a group's committed offset is a cursor on the metadata plane (#457 slice 2b): on a three-node data plane under a lease from a three-node metadata plane, a stock group consumer (`kcat -G`) reads the first half of the records and leaves, committing; `vtopctl meta group-cursor` reads the position back from the plane as an unpinned cursor at exactly that offset; a second consumer under the same group resumes at record N/2+1 and reads the rest byte-exact; the cursor then stands at N, and the leader's log names no refused commit. | the durable-store acceptance the issue asks for: commit, restart, resume — with the position living on the plane between the two consumers, not in the gateway |
| `21-kafka-two-partitions` | two members of one group over two partitions, one each (#457 slice 4b): two standalone gateways, each leading one Kafka partition of the same topic and naming the other in `kafka.partitions`; a stock group (`kcat -G`, range assignor) of two members finds the one coordinator the topology elects, is assigned one partition each, and each member reads only the records produced to its partition — byte-exact, no overlap. Standalone: commits are refused by name (no metadata plane), as scenario 19; the assignment is the criterion. | the remaining in-flight acceptance of #457: two members, two partitions, one each |
| `22-meta-rolling-upgrade` | a rolling upgrade of the metadata tier (#554): three voters start on the PREVIOUS release (`CHAOS_OLD_VTOP_NODE`) and are replaced one at a time by this build; after each replacement a write must commit within the progress deadline and every voter must reach the leader's applied index; with two voters replaced and the third still on the previous release, a leader on this build refuses `enable-features --level 8` and the refusal names the old voter as closing the connection without answering the version question (#706; while the old voter leads it is restarted, still on the previous release, until a node on this build does); once all are upgraded `vtopctl meta enable-features --level 4` raises the feature level, a voter restarted on the raised log reopens, and a lower level leaves 4 in force. Skips (exit 77, reported as SKIP by `run-all.sh`) without an old binary; CI's upgrade job runs it against the newest release tag. Against v0.6.0, raising the level with one voter still old leaves that voter unable to append (`applied 5, the leader 7`) - the failure this scenario catches, and the reason the leader gates new kinds. Then (#634) `vtopctl meta node-versions --level 8` lists the registered nodes and finds none a raise waits for (placeholders with no range and no report are not counted), `enable-features --level 7` raises the report level on the metadata tier alone, and a static range runs with one follower on the previous release and one on this build behind a leader on this build: the leader opens each session with a version hello, the old follower answers it as every release before the handshake does, and both followers must reach every acknowledged record, with no protocol error in the old follower's log. Last (#743), this build's highest feature level, which includes level 9, the level that commits an operator's command with its actor (command kind 40, #706): a data node on the previous release that watches metadata reports its release and level, and when that release does not implement the level the raise is refused naming the node (`<uuid> (release R, supports level L)`) and leaves the level in force unchanged, and the node restarted on this build reports it; when it does, it is counted and holds nothing back. A write committed below level 9 leaves every voter's applied audit record (`VTOP_AUDIT_LOG`, one file per voter) with no actor, and a write after the raise leaves all three naming the same `requested_by` (`anonymous` on the plaintext lab, the admin certificate otherwise), `requested_from` and `vouched_by` (#940). From level 10 (#706) a change of voters (to the same three) is committed after its membership intent, and every voter's applied `cluster.membership` record of the intent (`params.command` `MembershipIntent`) names the same `requested_by`, `requested_from`, `vouched_by` and request id. Then the rollback the compatibility policy describes: when the previous release implements the level, voters 3 and 2 go back to it and rejoin, voter 1 is stopped so only the previous release can lead, its leader commits an attributed write, and voter 1 restarted on this build appends that kind-40 entry and names the actor with a `vouched_by` on the previous release; when the previous release does not implement the level, voter 3 rolled back to it exits non-zero saying `downgrade is not supported` (a newer format below level 9, a newer feature level at it), and every file of its directory hashes as before. When the previous release implements level 9 but not this build's highest (v0.11.x and v0.12.x under a level-10 build), the tier is first raised to 9 and that rollback round trip runs at 9, before the raise to 10 makes the step one-way. The tier ends on this build, at the level, committing. | the mixed-version check #554 asks for: the gate holds against a real previous release, not only a simulated one; #634's: a new leader falls back to the old replica protocol against a real previous-release follower; and #743's at level 9: a raise waits for a previous-release data node that cannot vouch for it, the actor is committed in the log and read back alike on every voter, and a rollback either rejoins (kind 40 written by one release and read by the other) or is refused without a byte changed; and #706's at level 10: a membership change's intent names the actor on every voter, and a previous release at 9 rolls back before the raise to 10 and refuses the directory after it |
| `23-acked-suffix-failover` | The #611 shape on three candidates over TLS: one follower C is SIGKILLed after a shared prefix, so the leader L and the other follower R alone acknowledge the next records; L is SIGKILLed mid-stream; metadata has R as draining, so R gets no lease, and C is restarted, asks R which epochs were used, and takes the lease; R is made active again and answers C's fence; then L restarts so R has a follower that holds its tail (a new leader does not stream a lagging follower up from its log, #341). Both followers' committed offsets must cover the shared prefix before C is killed, so what C lacks is exactly the suffix. `CHAOS_611_SEED` picks the lagging follower and how much suffix is acknowledged before L dies, in [`CHAOS_611_BATCH`, `CHAOS_611_SUFFIX_MAX`] (defaults 20 and 2000); `CHAOS_611_SHARED` (default 200) sizes the prefix. | C, which lacks acknowledged records, never logs a role change to leader, and R takes the range at an epoch newer than both L's and the one C was refused at; C's refusal by R's answer (Raft §5.4.1) is reported; quorum produce resumes on the candidate that serves; every record acknowledged before the kill reads back byte-exact from it. When L returns holding records past R's tail that nobody acknowledged, nothing fences it and no quorum forms (#641): the scenario reports it and exits 77 (SKIP), never PASS. It also exits 77 when C comes back holding every acknowledged record, since the shape was then not reached. Once C is dead, the producer sends a batch refused with `Overloaded quorum not reached` again, within `CHAOS_PRODUCE_MAX_RETRIES` and `CHAOS_PRODUCE_MAX_ACK_GAP_MS`; the RESULT line gives the retries and the longest time without an acknowledgement. The producers, every read and who led are recorded, and both history checkers pass (#728). |
| `24-kafka-replicated-partitions` | Two Kafka partitions of one topic, each a range with a leader and two followers, the leaders on different hosts and every host a replica of both under one certificate (#596: the shape of the Kafka comparison's multi-partition cells). Each leader lists both partitions in `kafka.partitions`. ONE idempotent librdkafka producer (`enable.idempotence=true`, `acks=all`) lets its partitioner spread keyed records over both, then a `kcat -G` group consumer reads them. No metadata plane, as in the benchmark. | Both partitions are written, and their watermarks sum to the records produced. librdkafka's own debug lines show it acquired exactly one producer id from one leader and wrote every batch of BOTH partitions under it, so the other leader accepted an id it did not mint. The group reads exactly the input, each record once, each partition in produced order. A follower of each range committed every acknowledged record (`replica-status`). |
| `25-group-commit-under-kill` | Group commit on (`group_commit: {enabled: true}`, #752) on a leader with two followers; FOUR idempotent librdkafka producers (`kcat`, `enable.idempotence=true`, `acks=all`) stream keyed records through the gateway concurrently; the leader is `SIGKILL`ed mid-stream and restarted from the same config. `CHAOS_GROUP_COMMIT_DELAY_MS` (default 2) sets the window so sharing is reliable on a loopback lab; `CHAOS_GC_RECORDS` (default 4,000 per producer) sizes the streams. | The leader logs that group commit is on and exports `vtop_broker_group_commit_enabled` 1. Before the kill `vtop_broker_group_commit_requests_total` exceeds `vtop_broker_group_commits_total` (requests shared barriers). Every producer finishes with no failed delivery and no fatal error; the watermark is exactly the records sent; each producer's records read back byte-exact and in the order it sent them, no key twice and none missing; the restarted leader seals groups again; both followers committed every record. |
| `26-kafka-compressed-produce` | librdkafka (`kcat -z`) produces through the gateway on a standalone node with each codec the gateway decompresses, gzip and zstd (#596), with librdkafka's message debug on | Every record reads back byte-exact and in order, and the watermark after each codec's stream equals the records produced. librdkafka's own debug lines say which batches it compressed: zstd must arrive compressed, so the gateway decompressed it and Fetch served it uncompressed. Against this gateway librdkafka 2.8.0 logs "Broker does not support compression type gzip: not compressing batch" and sends gzip, snappy and lz4 uncompressed, because its feature check wants protocol versions below the gateway's Produce v3 floor; the scenario reports that for gzip and does not count it as coverage. Batches the pinned Java producer compressed with gzip and zstd are decoded by the gateway's unit tests (`crates/vtop-kafka/tests/fixtures`). A codec the local kcat was built without is skipped by name (`kcat -V` features); with no codec compressed the scenario exits 77 (SKIP). |
| `27-kafka-client-follows-failover` | Three candidates (#284), each serving the Kafka gateway and listing all three as brokers in `kafka.brokers`. ONE idempotent librdkafka producer (`kcat`, `enable.idempotence=true`, `acks=all`, stock timeouts) bootstrapped from all three streams 4,000 keyed records at 100 a second; after 800 acknowledgements the range's leader is `SIGKILL`ed. The client is not restarted or reconfigured and no survivor is restarted or re-rendered (#751). | Exactly one candidate reports `vtop_kafka_gateway_serving` 1, and the two that follow list all three brokers and name the holder as the partition's leader. A survivor takes the range at a newer epoch with a role-change line, not a start, and its gateway logs that it is serving at that epoch. The same producer process finishes all 4,000 records with no failed delivery and no fatal idempotence error. The same client reads everything back through the new leader byte-exact, in order, with no key twice. The high watermark is at most 4,000 plus one boundary marker per epoch. The time from the kill to the first acknowledgement after it, and to the end of the longest silence that ends after it, are printed and bounded by `CHAOS_KAFKA_FAILOVER_LIMIT_SECONDS` (60). |
| `28-kafka-jvm-client-failover` | The same failover with the JVM client of an Apache Kafka distribution (`kafka-verifiable-producer`, idempotent, `acks=all`, 3,000 records at 100 a second, the leader killed after 600 acknowledgements), once with `metadata.recovery.strategy=rebootstrap` and once with `none`, each on a fresh cluster. Skips without `CHAOS_KAFKA_HOME` or `CHAOS_KAFKA_IMAGE`; CI sets the pinned `apache/kafka` image (#751). | For each strategy: a survivor takes the range in place and its gateway says it is serving; the producer finishes all 3,000 sends with none failed; `kafka-console-consumer` reads partition 0 back and every acknowledged value is at exactly the offset it was acknowledged at, once, and in produced order; the kill-to-first-acknowledgement and kill-to-resume times are printed. |
| `30-kafka-failover-colocated` | Scenario 27 with `CHAOS_KAFKA_SHAPE=colocated`: three `vtop-node node` processes, each a metadata voter and a candidate serving the Kafka gateway, the shape the Helm chart renders for a replicated topology and `benchmarks/kafka_compare/vtop/ha-node-*.yaml` run. The `SIGKILL` of the range's leader also removes a Raft voter, which may be the metadata leader (#751). | Every assertion of 27. The lease is read from the two survivors only, so a run that killed the metadata leader waits for an election rather than reading a dead node; the result line names the shape, the profile, the lease and whether the killed process hosted the metadata leader (`killed_meta_leader`). |
| `31-kafka-jvm-failover-colocated` | Scenario 28 with `CHAOS_KAFKA_SHAPE=colocated` (the JVM client, both `metadata.recovery.strategy` values, each on a fresh co-located trio). Skips as 28 does (#751). | Every assertion of 28, in the co-located shape; under `none` the client still finds the new leader through a surviving member's metadata. |
| `32-kafka-paused-leader` | Three candidates serving Kafka (as 27); one idempotent librdkafka producer streams; after 800 acknowledgements the leader is `SIGSTOP`ped. While it sleeps a survivor takes the range, one raw Kafka Produce (the request a client holding pre-failover metadata sends) is queued in the paused leader's socket, and the producer resumes through the new leader; then the old leader is `SIGCONT`ed (#751). | Safety: the queued Produce is not acknowledged, whichever of the old gateway and its lease agent runs first; no record sent to the old leader appears in the new leader's log; every acknowledged record reads back once and in order. Liveness: the old leader's `vtop_kafka_gateway_serving` goes to 0 within one renew plus one poll interval (plus 2 s for the scrape) of the resume, it logs a role change to follower, its Metadata names the new leader, and a second raw Produce to it is answered `NOT_LEADER_OR_FOLLOWER`; the producer finishes every record with no failed delivery, and the pause-to-resume time is printed and bounded by `CHAOS_KAFKA_PAUSE_LIMIT_SECONDS`. Control: the same raw Produce sent to the new leader is acknowledged, so the refusals are the old leader's answer and not a malformed request. |
| `33-kafka-consumer-group-failover` | Three candidates serving Kafka (as 27). ONE stock group consumer with auto-commit on, bootstrapped from all three (`kcat -G` at librdkafka's 5 s interval, then, with a Kafka distribution, `kafka-console-consumer --group` every 500 ms, each on a fresh cluster), reads while one idempotent librdkafka producer streams 3,000 records; after 800 deliveries the group's committed offset is read from the metadata plane and the range's leader, which is also the group's coordinator, is `SIGKILL`ed. Group membership is not carried across a failover; the committed offset is (#751). | The same consumer process delivers every produced record at least once, with its produced value, at one offset, first delivered in produced order. Every rewind goes back no further than the offset committed before the kill, so only records after the last commit are delivered again; they are counted, not bounded by a number, because librdkafka keeps fetching through the failover while its commits wait for a coordinator, and everything it delivers before it rejoins comes again. The committed offset kept up before the kill (it covers what was delivered one commit interval and 2 s earlier). No offset reset (`OFFSET_OUT_OF_RANGE`). The group's committed offset on the plane reaches the high watermark, and a fresh member of the group reads nothing. The time from the kill to the end of the longest silence in the deliveries (the rejoin and resume) is printed and bounded by `CHAOS_KAFKA_FAILOVER_LIMIT_SECONDS`; for `kcat` so is the time until it reports the partition assigned again. |
| `34-rolling-upgrade-under-load` | A rolling upgrade of the whole cluster under load (#743, row C4 of the [release gate](reference/release-gate.md)): three metadata voters and three data-node candidates for one range (#284) start on the oldest released `vtop-node` of a chain (`CHAOS_UPGRADE_FROM`, oldest first), at that release's highest feature level, read from its tag's source. A native producer writes to whoever holds the range at 200 records a second for the whole run, one session per producer epoch, every batch in the operation history. Each hop restarts the voters, then the candidates, highest ordinal first, on the next binary over the same data directory (SIGTERM, then SIGKILL if a 30 s grace period runs out, as a rollout does; the count is reported), and raises the tier to that release's highest level; the last hop is to this build. A hop is at most one minor (the scenario refuses a longer one): a fleet mixing N-2 and N is not supported ([compatibility](reference/compatibility.md#upgrade)), so N-2 reaches this build through N-1. Skips (exit 77) without `CHAOS_UPGRADE_FROM`; the Compat workflow's `rolling-upgrade` job runs it nightly from N-1 and from N-2 through N-1, with the published, signature-checked archives. | After every restart, within the step deadline: the producer is acknowledged 200 more times, a metadata write commits, and the restarted voter reaches the leader's applied index or the restarted candidate the range's published committed offset, before the next node stops. At the end: the tier runs this build's highest feature level and commits a write at it, every data node reports this build's release, the producer is acknowledged after the raise; a final read of the whole range covers every acknowledged record, the data-plane history checker finds no record lost, duplicated, reordered, rewritten or phantom (each value byte-checked against the producer's value for its sequence) and the control-plane checker no second leader for a term or an epoch; every replica's segments, written by every release in the chain, pass `vtopctl segment verify --require self` under this build. |
| `35-wedged-range` | The seven-day soak's wedge (#727) on three candidates at a 3 s lease: one follower is stopped, the mark a full disk leaves (`fencing-epochs.broken`) is planted in its directory, and it is started again; then the leader is `SIGKILL`ed and stays down. The replica that is left can prove its own records and nobody else's, so no candidate may lead, for `CHAOS_WEDGE_SECONDS` (120). Then the killed node is started again as a plain follower, which never campaigns, so only the candidate that was waiting can take the range. | The restarted follower reports its broken history on `/metrics`. While nobody can lead: no candidate claims the range, its epoch moves by at most 4, and 2 more after 5 minutes, 10 more, 20, 40 and then every hour (before the fix it moved about once every two lease lifetimes for as long as it lasted, 87,000 times in the soak), the healthy replica's epoch history stays whole, its refused promotions keep being counted, and `vtop_broker_campaign_withheld` is 1. Within `CHAOS_WEDGE_RECOVERY_SECONDS` (30) of the killed node's start the waiting candidate leads, takes a quorum produce, and serves every acknowledged record; both history checkers pass. The metadata nodes' resident memory is logged, not judged, and the size of a metadata snapshot is not checked: the run is too short for one to be taken. |
| `36-meta-memory-plateau` | A cluster whose metadata plane does nothing but renew leases (#727): three voters, and four data nodes that each lead one range and renew its lease every 10 ms, until `CHAOS_PLATEAU_COMMANDS` (100,000) have been committed after the table of recent request ids is full, for at most `CHAOS_PLATEAU_SECONDS` (3,600). Needs a release build to get there in time. An hour of the seven-day soak's idle command traffic passes in under half a minute. Skips (exit 77) unless `CHAOS_SCENARIOS` names it or `CHAOS_PLATEAU_COMMANDS` is set, because of its length. | From the first snapshot after that table holds its 65,536 entries, a line fitted to each voter's resident memory rises by less than `CHAOS_PLATEAU_KIB_PER_10K` (1,024) KiB for every 10,000 commands committed. The largest single step is reported, with whether the voter took a snapshot in it. A run too short to judge fails. The whole series is logged and kept in `logs/meta-rss.tsv`. |
| `37-meta-leader-diskfull` | Each metadata voter writes to a tmpfs of its own, and the leader's is filled to the last byte (#727) | The leader's process ends by itself, and its log names the cause and what to do; the other two voters elect a leader and commit; the same node, started again on the same directory once it has room, catches up with no repair. |
| `38-inherited-record` | The order of leader changes behind an acknowledged-record loss (#727, Raft's figure 8), on three candidates and a v1 range, placed with `SIGKILL` alone. A leads and dies with a record r nobody else has. B leads with C's vote and dies with a record x at the same offset, which nobody else has. A leads again, with C, and r is sent again. `CHAOS_38_SEED` leaves x out in one run of four, and in half of the runs A is killed only once its mark is stored (`CHAOS_38_RIVAL` and `CHAOS_38_STORED` decide them instead). | While B may hold another record there: r is refused, retryably, no reader is shown it, also when it is on a quorum, and the node stays ready. What else a reader is told depends on the mark A came back with, which a leader stores about once a second and the scenario reads from A's disk. If acknowledged records are above that mark, `vtop_broker_boundary_pending` is 1, and a reader gets what is below the mark and is refused when it asks there. If none are, the gauge is 0 and the reader gets them all. One new record ends that, or, without x, B's return alone with nothing new written. Every acknowledged record then survives A's death and return, and reads back byte-exact; who led and every read are recorded, and both history checkers pass. If r is acknowledged at once, B is made to lead and the history is judged before the scenario fails. When a kill did not leave the logs as described, the scenario says which and exits 77 (SKIP). |
| `39-leader-restart-within-lease` | Three candidates serving Kafka (as 27, split shape), with a lease of 15 s renewed every 5 s. ONE idempotent librdkafka producer streams 4,000 records. The leader has held its epoch for longer than one lease when it is `SIGKILL`ed, and it is started again at once on the same disk, while its own lease still runs. | A leader is back before the old lease can have run out (`CHAOS_RESTART_LIMIT_MS`, 10 s), and under a newer epoch than before. The producer finishes with no failed delivery, and every acknowledged record reads back byte-exact, in order, once. Who led is recorded, and the control-plane checker passes. The result line has the times from the kill to the leader and to the resumed stream, the number of epochs taken, and whether the same node leads. With `CHAOS_39_UNLOCKED=1` nobody leads before the old lease can have run out, and the node logs why it waits. |
| `40-pipelined-quorum-stall` | A leader serving Kafka under a lease, and two followers (the shape of 09), with `kafka.max_in_flight_produce: 5`. ONE idempotent producer streams 18,000 records in small batches, once librdkafka and, with a Kafka distribution, once the Java producer, each on a fresh cluster. Both followers are `SIGSTOP`ped for 6 s and resumed, three times. Then the leader is `SIGKILL`ed mid-stream and started again inside its lease (#596). | Before the first fault the leader's metrics show that requests of this one producer shared a commit group, or that its groups overlapped. The producer finishes with no failed delivery and no fatal error. Every record reads back once, in the order it was produced, and a retry was deduplicated. The result line counts the sets that were held behind a failed one, and the answers that were changed from out of order to a retry; a run without one of the latter says so. |
| `41-leader-missing-records` | A leader that lacks acknowledged records, because a disk went back to an older copy (#727). Three candidates and a v1 range. A leads, all hold 50 records, C is `SIGKILL`ed and A's directory is copied. 50 more are acknowledged by A and B. Both are `SIGKILL`ed, the copy takes the place of A's directory, and A and C start: one of them leads with 50 records. Then B starts. All of it once more on another node's disk, and this time the leader writes before the replica with the records starts. | The leader learns from B that it lacks the records, stops by itself and logs why. B leads next, and neither of the others does before. All records read back byte-exact from B, the other two take what they lacked, and a quorum produce goes on. Both history checkers pass for this round. The second round is not judged by them, since it loses acknowledged records, as before: there the leader goes on, says that its log has records of its own there, and serves. |
| `42-recorded-replica-positions` | Disks that go back to older copies at metadata feature level 12 (#727). Three candidates and a v1 range; the level is raised while the range is led, and then the leader is `SIGKILL`ed once. First, C's directory is copied and 50 more records are acknowledged by all three. All are `SIGKILL`ed, C gets the copy, and B and C start; A starts later. Then the directories of both followers are copied, 50 more records are acknowledged by all three, all are `SIGKILL`ed, the leader's disk is gone and the followers get the copies. `vtopctl node accept-lost-records` is run to see the loss, and then the command that it printed. `CHAOS_FEATURE_LEVEL` (default 12) is the level the cluster is raised to. | Metadata has each record as confirmed before a disk is put back. C does not count, so B and C wait, C never leads, and with A back a replica with every record does. All records read back byte-exact, C takes what it lacked, a quorum produce goes on, and both history checkers pass. In the second part nobody leads, the command names the 50 records, and nobody leads before its command is run. Then the replica that was named leads, `vtopctl meta transitions` shows `ATTESTED` with the mark, the 110 records that were not given up read back byte-exact, and the third replica is filled on its new disk. With `CHAOS_FEATURE_LEVEL=11` the scenario has to fail: one of the two followers leads with 110 of 160 records. |
| `29-leader-ahead-after-full-restart` | A whole replica set killed at once and restarted over a PLAINTEXT plane, on a range in the default (v1) format (#599): after a shared prefix both followers are `SIGKILL`ed, the leader alone appends and fsyncs one batch no quorum can acknowledge (the client is told `quorum not reached`), then the leader is `SIGKILL`ed and all three nodes restart, so the leader's log is strictly longer than both followers' and its retransmission buffer is empty. `CHAOS_AHEAD_SHARED`, `CHAOS_AHEAD_LEADER_ONLY` and `CHAOS_AHEAD_AFTER` (defaults 1,000, 100 and 1,000) size the three stretches and `CHAOS_AHEAD_RECOVERY_SECONDS` (default 60) bounds the wait. | A quorum produce succeeds within the bound with no operator action; every record, the batch only the leader held included, reads back byte-exact and in order; both followers' committed offset equals the whole log; all three sealed segments pass `vtopctl segment verify`. |

Scenario 07 skews a Raft **voter**. Skew on a lease **proposer** (a data node)
is a different path and is covered deterministically, not live, in
`crates/vtop-meta/tests/raft_three_node.rs`: the metadata leader refuses a
lease request whose clock is further from its own than the tolerance below
(#555), and that test drives a proposer an hour fast and an hour slow through
the real propose path, asserting neither can take a lease, push a deadline out,
or renew; that a follower redirects instead of reporting skew; that a retry of
an already-committed request is answered from the dedup table; and that
takeover follows the replicated deadline (refused one millisecond before it,
granted at it). A live scenario that skews a lease-holding data node would build on
`09-range-leader-failover` and has not been written.

What the guard does and does not do. It **bounds** the error; it does not
remove it. An accepted request keeps the proposer's timestamp, and the
tolerance (`lease_skew_bound_ms`) is the greater of a twentieth of the lease and one second,
capped at a tenth of the lease, so a deadline can be off by up to that much in either
direction, and a holder slow by it facing a rival fast by it loses twice it from the lease.
The lease agent's pacing validation subtracts that twice-the-tolerance from the lease before
checking that one lost round fits; the cap keeps it to a fifth of any lease, which is what
lets this suite's 6 s / 2 s / 0.5 s pacing pass (4.5 s needed, 4.8 s left). The leader's check
is also made on a snapshot of its role immediately before the proposal, not
inside the proposal: if leadership moves to another node in that window, one
skewed request can be replicated without being judged. That request is a
single lease deadline, and the next acquire or renewal is judged by the new
leader; closing the window outright would need the check inside a
leader-serialized proposal path, which this change does not attempt. The test
covers an hour-fast renewal and an hour-slow acquisition; it does not skew a
holder after a successful renewal, so takeover timing against a holder whose
clock drifts mid-lease is exercised only for the replicated deadline itself.

The data scenarios stop each process before offline sealing. Recovery first
truncates any tail beyond the durable commit boundary, then `vtopctl segment
verify` checks the resulting sealed bundle. For the disk-full follower, the
quiesced namespace-visible active file and commit boundary are copied out
before its private tmpfs disappears.

## Kafka clients and a failover (#751)

Until #751 a Kafka client could not follow a VTOP failover: a candidate refused
the gateway, and the one shape that fails over without a restart is every node
a candidate. Scenarios 27 and 28 are the live proof that it can now, with the
two Kafka clients that matter, and they measure what the client sees; 30 to
33 extend them to the co-located shape, a paused leader and a consumer group.

Both start three candidates with `kafka.brokers` on every one (the same list,
each at its own broker id), bootstrap the client from all three, and
`SIGKILL` the lease holder while the client is mid-stream. The client is the
same process before and after, with no restart and no configuration change.

Scenarios 30 and 31 run 27 and 28 unchanged on the co-located shape: three
`vtop-node node` processes, each a metadata voter and a candidate, as the Helm
chart deploys a replicated topology. There the kill also takes a Raft voter,
and when that voter led the metadata plane the survivors elect a new leader
before the lease can move; each result line says whether that happened
(`killed_meta_leader`). Scenario 32 pauses the leader instead of killing it,
which is the case a lease exists for: the old leader keeps its sockets, wakes
up still believing it leads, and must acknowledge nothing and refuse by name.
Scenario 33 kills the leader under a stock consumer group, whose coordinator
it also is.

The first node that takes the lease is not always the one that can lead. A
candidate learns only by asking the others that one of them holds more records.
It refuses then and lets the lease run out, and the other one leads at the next
epoch. The scenarios follow the lease (`await_failover_leader` in `lib.sh`) and
print one line for each such hand-on. Each costs about one lease, so every result
line says how many there were (`hand_ons`); compare times only between runs with
the same number. Any other way to lose the range fails the scenario: a holder
that could lead and did not, that missed its quorum, that was granted an epoch
the replicas know already, or that did not say why.

**What is measured.** Two times, from the kill, both in milliseconds, taken from
the clock the client's acknowledgements are stamped with:

- *kill to first acknowledgement after it*: the first acknowledgement the
  client reports after the kill. It can be a straggler the dead leader sent
  just before it died (in two runs it arrived 1 ms after the kill), so it is not
  the outage.
- *kill to resume*: the end of the longest silence between acknowledgements
  that ends after the kill. This is the outage the client lived through, and
  the number to read.

kcat prints a delivery report when its main loop next polls, which at this pace
is once per input burst (about every 0.1 s), so its times run late by up to
that. Its first acknowledgement after the kill (about 0.34 s in every run) can
only be one the leader sent before it died, since no node serves until the
survivor does. The JVM tool prints each one from the client's own callback. In
run 3 of scenario 27 the new leader logged that its gateway was serving 5.5 s
after the kill, and the client's first acknowledgement after the silence
followed 0.3 s later.

**Measured**, four runs of each scenario (run 4 on the tree with main merged in), every record of every run read back:

| Run | Client | Strategy | Kill to first ack | Kill to resume | Longest silence |
|---|---|---|---:|---:|---:|
| 1 | librdkafka 2.8.0 (kcat 1.7.1) | stock | 341 ms | 5,739 ms | 5,393 ms |
| 2 | librdkafka | stock | 341 ms | 6,558 ms | 6,208 ms |
| 3 | librdkafka | stock | 338 ms | 5,747 ms | 5,400 ms |
| 4 | librdkafka | stock | 283 ms | 6,493 ms | 6,202 ms |
| 1 | Kafka client 4.4.0 (JVM) | `rebootstrap` | 5,645 ms | 5,645 ms | 5,673 ms |
| 2 | Kafka client 4.4.0 | `rebootstrap` | 5,677 ms | 5,677 ms | 5,677 ms |
| 3 | Kafka client 4.4.0 | `rebootstrap` | 1 ms | 5,500 ms | 5,499 ms |
| 4 | Kafka client 4.4.0 | `rebootstrap` | 1 ms | 5,769 ms | 5,767 ms |
| 1 | Kafka client 4.4.0 | `none` | 5,724 ms | 5,724 ms | 5,738 ms |
| 2 | Kafka client 4.4.0 | `none` | 5,634 ms | 5,634 ms | 5,661 ms |
| 3 | Kafka client 4.4.0 | `none` | 5,591 ms | 5,591 ms | 5,630 ms |
| 4 | Kafka client 4.4.0 | `none` | 5,687 ms | 5,687 ms | 5,705 ms |

Every run: all records acknowledged, none failed, all read back through the
new leader once and in order, and under 7 s from the kill to the client
acknowledged again. One earlier attempt of scenario 27 stopped on a harness
check after the failover (a follower that never changed role was asked for a
role-change line) and is not counted. In the four runs of scenario 27 the new
leader's log names no retried set it acknowledged with an original offset, so
the duplicate check was not exercised by these kills; whether a retry meets it
depends on where the kill lands.

**Conditions.** One host: an Apple M5 Max under Docker Desktop 4.100.0, the
scenarios run in one `rust:latest` Linux container capped at 2 CPUs and 6 GB,
with debug binaries (as the CI job runs them), the three metadata nodes, the
three candidates and the client all in that container. The lease is the
harness's: 6 s long, renewed every 2 s, polled every 500 ms
(`CHAOS_LEASE_*`). The clients keep their stock timeouts and retry settings,
except that the Kafka tool sends with no retries unless told, and an
idempotent producer is refused with none, so scenario 28 sets
`retries=2147483647`, the client's own default. `enable.idempotence=true` and
`acks=all` throughout; one partition.

**What it says, and what it does not.** The outage tracks the lease:
5.5 s to 6.6 s against a 6 s lease. A killed leader's lease is still on
record until it lapses, so the wait is the rest of the lease, the poll, a
survivor opening the range at a write quorum (#750), and one metadata refresh.
These numbers are the harness's short lease, on one laptop; the chart's lease
is measured below. They are not comparable with the failover
report's numbers, which use each system's shipped timeouts and a different
client for VTOP
([Kafka failover](benchmarks/kafka-failover.md)). Under `rebootstrap` and `none`
alike the JVM client found the new leader through its ordinary metadata
refresh: `rebootstrap` acts only when no broker the client knows answers for
`metadata.recovery.rebootstrap.trigger.ms` (5 minutes by default), which never
happened here because every member is listed in `kafka.brokers` and two of them
stayed up, so the two strategies behaved alike.

### Release binaries and the chart's lease

[`kafka-failover-release.yml`](../.github/workflows/kafka-failover-release.yml)
runs scenarios 27, 28 and 30 to 33 with release binaries and the Helm chart's
default lease (`helm/vtop/values.yaml`: 15 s long, renewed every 5 s, polled
every 2 s), `CHAOS_KAFKA_FAILOVER_LIMIT_SECONDS=90`, four times each on a fresh
cluster, and writes every result line to its job summary and an artifact. It
runs when dispatched, and on a pull request that changes it, the script that
installs its client (`scripts/live-chaos/install-kafka-client.sh`) or one of those
scenarios; it does not run on every pull request.

**Conditions.** One GitHub-hosted `ubuntu-latest` runner (2 vCPUs), every
process on that one host over loopback: the metadata nodes, the candidates,
the producer and the consumer. librdkafka from Ubuntu's `kafkacat` package,
the JVM client of Apache Kafka 4.4.0 from the pinned `apache/kafka` image.
These are one host class; a second (dedicated hardware) is #737's, and none of
this ran on AWS.

**Measured** in its run 45271870645 (the code of #947), four runs each, every
run passing, times from the kill (or the pause) in seconds, min to max:

| Scenario | Client | Shape | Kill to resume |
|---|---|---|---:|
| 27 | librdkafka producer | split | 12.5 to 13.5 |
| 30 | librdkafka producer | co-located | 12.5 to 13.5 |
| 28 | JVM producer, `rebootstrap` | split | 14.8 to 15.9 |
| 28 | JVM producer, `none` | split | 13.7 to 15.4 |
| 31 | JVM producer, `rebootstrap` | co-located | 14.9 to 15.3 |
| 31 | JVM producer, `none` | co-located | 15.0 to 15.5 |
| 33 | librdkafka group consumer | split | 13.5 to 14.4 |
| 33 | JVM group consumer | split | 13.0 to 13.5 |

The co-located shape costs nothing measurable over the split one, although in
all eight of its runs (and in the debug run of ci.yml) the killed process
hosted the metadata leader as well as the range's leader (`killed_meta_leader=yes`):
a candidate asks its own process's voter first, so the one beside the metadata
leader wins the first acquisition, and the kill is the compound fault every
time. The election it forces (300 to 600 ms) is inside the lease's lapse, which
dominates. With the 6 s lease and debug binaries (ci.yml, one run) the same
shape resumed in 6.2 s (librdkafka) and 5.7 s (JVM, both strategies).

These ranges held next to nothing. With more in the range it takes longer:
[the time grows with the retained range](#the-time-grows-with-the-retained-range).

**A paused leader (scenario 32).** In every run the old leader, resumed after
60.9 s to 70.8 s stopped, read the Produce queued in its socket before its
lease agent had demoted it, tried to append, found no quorum (the replicas had
moved to the new epoch) and answered `REQUEST_TIMED_OUT`: not acknowledged, and
not in the new leader's log. Its gateway stopped claiming to serve 27 ms to 30 ms
after the resume (49 ms in debug), it changed role to follower, its Metadata
named the new leader, and a second Produce to it was refused
`NOT_LEADER_OR_FOLLOWER`. The producer resumed 60.7 s to 70.6 s after the pause,
under the 6 s and the 15 s lease alike: a paused leader keeps its socket open,
and librdkafka waits out its own timeouts on it before it looks elsewhere. That
wait is the client's, not the lease's.

**A consumer group (scenario 33).** A group's membership is the coordinator's
memory and is not carried across a failover; the committed offset is, on the
metadata plane. In every run the same consumer process (no restart) was refused
under its old generation, rejoined the new holder's coordinator, resumed from
the committed offset, delivered every record at least once and in order, and
ended with the group's committed offset at the end of the partition (a fresh
member read nothing). No offset was reset. Records after the last commit were
delivered again, and how many depends on the client:

- the JVM consumer, auto-committing every 500 ms, had 779 committed when the
  leader died with 819 delivered, and got 41 records again;
- librdkafka (kcat) commits at its own 5 s interval (kcat cannot change it: its
  `-X` sets the legacy topic property of the same name), so 451 was committed at
  the kill, and it went on fetching from the new leader with its old assignment
  while its commits waited for a coordinator. It got 369 records again when it
  rejoined at once, and 1,720 and 1,761 when it read on for about 14 s first.

Deliveries resumed 13.0 s to 14.4 s after the kill, the lease's lapse again;
kcat reported its partition assigned again 14.1 s to 15.4 s after it, in two
runs after it had already read on from the new leader.

Two faults the scenarios found were fixed with them:

- The JVM consumer died in the first fetch after a failover ("Unexpected error
  code 7 while fetching") in three of four runs: a promoted node refuses reads
  until its promotion boundary is proven, and the gateway answered that
  `REQUEST_TIMED_OUT`, which a JVM consumer does not expect on a Fetch. It is
  now `OFFSET_NOT_AVAILABLE`, Kafka's own answer for a new leader whose high
  watermark has not caught up, which both clients retry.
- The workflows' log upload on failure never ran (an `if:` without a status
  function is ANDed with `success()`).

Not covered: group state carried across a failover (it is not, by design; the
members rejoin), exactly-once consumption (that needs transactions, out of
scope), a second host class, and a consumer of a co-located cluster (33 runs
split only).

### The time grows with the retained range

A node reads and hashes every record of a range before it serves it: at its
start, and at every change of role. A takeover therefore takes the time above
**plus** the time to open the range on the new leader. Nothing reads from or
writes to the range until then.

| Range | Records | Read from | before | From v0.13.0 |
|---|---|---|---:|---:|
| 1 GiB in 5 segments | 954,000 of 1 KiB | disk | 6.4 s | 3.3 s |
| | | memory | 6.1 s | 3.1 s |
| 1 GiB in 5 segments | 5,316,000 of 100 bytes | disk | 15.5 s | 8.0 s |
| | | memory | 15.2 s | 7.7 s |
| 4 GiB in 5 segments | 3,814,500 of 1 KiB | disk | 25.5 s | 13.1 s |
| | | memory | 24.4 s | 12.2 s |
| 4 GiB in one open segment | 3,814,500 of 1 KiB | disk | 25.5 s | 13.3 s |
| | | memory | 24.3 s | 12.2 s |
| 24 GiB in 25 segments | 22,886,500 of 1 KiB | disk | 157.6 s | 79.1 s |

**Conditions.** Median of three opens each (24 GiB: mean of two), run 51855606653.
One GitHub-hosted `ubuntu-24.04` runner (4 vCPUs of an Intel Xeon
6975P-C, 16 GB of memory), whose disk read 0.5 to 1.4 GB/s. Only the opening of the
range was timed, with release builds and segment format v2: `main` before and after the
change that reads a range once instead of twice, on the same files. "Disk" is
with the page cache dropped before each open, "memory" is the open right after
it. No failover was timed with a large range.

So count on a little over 3 s for each GiB of 1 KiB records and 8 s for each GiB of 100-byte
records on such a host, at any segment size. A faster disk helps little: the
range already in memory took nearly as long, because one thread hashes it. The
processor counts: on a runner with a Xeon Platinum 8573C all of it took about a
third longer.
`retention.max_total_bytes` bounds what a range holds and with it this time.

From v0.13.0 a node logs `opening range ...` with the bytes and the segments when
the range holds 256 MiB or more, and `range ... is open` with the time it took.
It does so at its start and at a change of role. When it reads the range again to
heal the log after a failed write or a failed cut, it logs neither line, but it
takes as long. A follower does that after a failed group commit, and again at
each request while its disk still fails. It takes no records for that range in
the meantime.

## Group commit on (#752)

Group commit is on by default since #752's gates held, and the suite above
runs at the binary's default, so it runs with group commit on (scenario 25
writes its own section, with a 2 ms window). Before the default changed, one
of those gates was the live-chaos suite passing with it on, and
[`live-chaos-group-commit.yml`](../.github/workflows/live-chaos-group-commit.yml)
was that run. It writes the section explicitly, so it runs with group commit
on whatever the default is: the scenarios that produce through a data node, with
`CHAOS_GROUP_COMMIT=on`, so every leader, standalone, candidate and promoted
follower runs with `group_commit: { enabled: true }` and the data node config
section's defaults otherwise (a window of 0, natural batching, not the 5 ms
of the library's `GroupCommitConfig` default).

| Scenarios | What produces, and through what |
|---|---|
| 00, 01, 04, 05, 05b, 08, 09, 10, 12, 13, 14, 15 | Native produce through a leader, a standalone node, a co-located one, a promoted follower or a candidate, across a kill, a full disk, a failed fsync, failover, replica replacement, an orderly shutdown and the plaintext lab |
| 17, 18, 19, 20, 21, 24, 26 | The Kafka gateway's produce path: a stock client, the idempotent producer, a consumer group, offsets across a restart, two partitions standalone and replicated, compressed batches |
| 23 | An acknowledged suffix kept across a failover (#611) |
| 27, 29, 30, 32, 33 | Kafka clients across a failover (split and co-located), a full restart with the leader ahead, a paused leader, a consumer group |

Not run: 02, 03, 06, 07, 11, 16 and 22 produce through no data node (the
metadata plane, admin authorization, the gateway's surface, the metadata
rolling upgrade); 25 already runs with group commit on in ci.yml; 28 and 31
are 27 and 30 with the JVM producer, the same server path, and need the
`apache/kafka` image this lane does not pull.

Each scenario keeps its own assertions; nothing is loosened for the lane. On
top of them `run-all.sh` fails a scenario that passed when no `.log` file
under its directory (its `logs/`, or each cluster's when it runs several)
says `group commit on for range`, the line a node with group commit on
writes when it starts serving as leader (at startup, or on promotion). Only
logs the run wrote count, so a reused `CHAOS_WORKDIR` cannot pass on an
earlier run's; the lane needs `CHAOS_WORKDIR`, and `run-all.sh` refuses
`CHAOS_GROUP_COMMIT=on` without it. A scenario whose configs the switch never
reached is not evidence about group commit, and must not pass as it.

It runs nightly, when dispatched (the `scenarios` input narrows it), and on a
pull request that changes the workflow, the harness (`scripts/live-chaos/`,
less the cluster soak), the group commit code
(`crates/vtop-broker/src/group_commit.rs`, `produce_phases.rs`, and `lib.rs`,
which attaches it to a range) or the data node code that configures it and
logs that it is on (`crates/vtop-node/src/data_node.rs`, `config.rs`). One job with
debug binaries under the live-chaos job's cache key: the same scenarios at the
default took 6.5 minutes of ci.yml's run 48429853507 after the build, so a
warm run is about ten minutes. It is a correctness gate; throughput, latency
and crash safety under load with group commit on and off are #752's A/B,
measured separately.

To run it locally:

```bash
cargo build -p vtop-node -p vtop-cli --no-default-features
CHAOS_PROFILE=debug CHAOS_GROUP_COMMIT=on CHAOS_WORKDIR=/tmp/chaos-gc \
  CHAOS_SCENARIOS="00 04 09 14 23" scripts/live-chaos/run-all.sh
```

## Operation histories (#728)

The assertions above each check one outcome a scenario chose in advance. A
history checks the run as a whole: the clients record what they did and what
they were told, and a checker decides afterwards whether any single log could
have produced that. It is the Jepsen approach, scaled to what the native data
plane promises.

Recording. `vtop-node produce --history FILE` appends one JSON line before
each batch goes out (its producer, epoch and sequences) and one when it is
answered: `ok` with the offsets the broker answered with (a resent batch it already holds is answered with its original offsets), `fail` for a refusal made before
anything was appended (`WrongRange`, a sequence conflict), or `info` when the
outcome is unknown: no answer, a dropped connection, or an answer that does not
settle it. `Overloaded` ("quorum not reached") is `info`, because the leader
appended the batch before its quorum wait expired, so the records may still
surface; so is `Fenced`, because the broker checks the lease again after
appending and replicating, before it publishes the commit, and answers the
same way. `--fenced-probe` records every refusal as `fail`: the caller says
the target is a leader it fenced, whose records must never surface. `vtop-node verify --dump FILE` records what one read found
up to the committed high watermark, compressed into runs of consecutive
offsets and sequences. `lib.sh` puts each client's file under
`$WORKDIR/history/` (`history_file NAME`); `CHAOS_READ_HISTORY` makes
`await_verified_floor` record every attempt; `assert_fenced_produce` records
its probe (`--fenced-probe`) when given a history file, at a producer sequence
(2^40) no stream reaches, so the probe's record could not pass for one of the
stream's own.

Checking. `check_history` runs
`scripts/live-chaos/history/check_history.py` over every file and fails the
scenario on any violation, keeping the JSON summary in
`logs/history-check.json`. Its field `unproven` counts the violations that a missing part of the history could explain. Only the cluster soak
uses it, to judge a run that was cut short; a scenario fails on those too.
Against the last read, and every earlier read
against it:

| Check | What fails it |
|---|---|
| `lost` | an acknowledged record missing from its acknowledged offset, or a different record there (the #611 and #261 shapes) |
| `duplicate` | one offset acknowledged for two different records, one record acknowledged at two offsets, or an acknowledged or unanswered record visible a second time. A record is its producer's id, epoch and sequence: a retry from a new process sends the same records again, so an unanswered attempt cannot account for a copy of what its retry was acknowledged for, and a resent batch the broker answers with its original offsets is one copy |
| `order` | a producer's records out of sequence order: per producer id and epoch, across its processes, a higher sequence acknowledged at a lower offset (an unanswered batch is only accepted where it keeps that order) |
| `phantom` | a visible record that no acknowledged batch claims and no whole unanswered batch accounts for; a record of a refused (`fail`) batch, which is what a fenced leader's writes would be (the #641 shape). An unanswered batch accounts only for records no read showed before it was sent |
| `rewritten` | a record an earlier read saw, below the last read's high watermark, that the last read sees differently |
| `missed` | a record the last read holds below an earlier read's high watermark that the earlier read did not see: a committed record is visible to every read that covers it |
| `hwm` | a later read reporting a lower committed high watermark |
| `unkeyed` | a visible record whose key is not a producer sequence |
| `unavailable` | liveness: acknowledged records exist and the last read is `unserved`, a read attempted after the faults stopped that no node could serve (the #640 shape: no leader established again). An `unserved` read followed by a served one is service that came back, and is valid. No live scenario writes the event yet; the promotion sweep's histories do (below) |

An unanswered batch may surface once, whole, or not at all; the checker
does not count either outcome as a violation. Matching unanswered batches to
the visible records they explain is a search: it backtracks, so a phantom is
reported only when no assignment of whole batches accounts for the records. Offsets the consumer never sees
(a promotion's boundary marker, #240) are gaps, not records, and are not
counted against anything; `verify --max-offset-gaps` still bounds them.

Known limits of the checker:

- **The search has a budget.** When matching unanswered batches to a visible
  run takes more than `SEARCH_BUDGET` (100,000) steps, the run is reported as
  unexplained, a `phantom`, even if some assignment would account for it.
  Example: thousands of overlapping unanswered batches from many producers
  under one long visible run. Live scenarios leave a handful of unanswered
  batches.
- **A record is first seen when its read ends.** Each record is stamped with
  the end of the first read that showed it, not with the moment that read
  fetched it, so an unanswered batch sent while a read was running may
  account for records that read had already fetched. Example: a read fetches
  sequences 0..9 at offsets 10..19, then a producer sends 0..9 under a new
  epoch, gets no answer, and the read ends. The copy is accepted as that
  batch.

- **Whole batches are judged against the last read only.** An unanswered
  batch must surface whole in the last read; an earlier read that showed
  part of it is not held to that. Example: sequences 0..9 acknowledged, an
  unanswered 10..19, a read showing 0..14 at watermark 15, then a read showing
  0..19 at watermark 20: valid.
- **An unanswered attempt's time is borrowed without placing it whole.** A
  record an acknowledged retry was answered for is accepted as earlier than
  the first read that showed it when any unanswered attempt of the same
  producer and epoch covers its sequence, whether or not that attempt could
  account for the whole read. Example: an unanswered 0..9, a read showing
  only 0..4 at watermark 5, then a retry of 0..4 acknowledged at 0..4: valid.

- **A read that `verify` rejects leaves nothing in the history.** `verify
  --dump` writes a read only when it completes, so a read stopped by a content
  mismatch, an offset going back or too many gaps is absent, and
  `await_verified_floor` retries it and overwrites its log. A later good read
  then passes the scenario and the checker. Example: scenario 09's read meets
  a corrupted acknowledged record once, and the retry reads it intact. The
  cluster soak marks such reads itself and fails on them.

- **Acknowledgements are judged against the last read only.** A history
  records when a read ended, not when it started, so a read that began after
  an acknowledgement and did not show it is not held to it. Example:
  sequences 0..9 acknowledged at 0..9, a read showing nothing at watermark 0,
  then a read showing all ten at watermark 10: valid.

The checker's own tests (`test_check_history.py`, run in the live-chaos job
before the scenarios) build histories by hand, clean ones and ones shaped like
#611, #261 and #641, and pin the verdict on each.

Scenarios 04, 09, 14, 23, 38, 41 and 42 record and check data-plane histories.

### Who led: control-plane histories

The data-plane history says what the clients wrote and read. A second
recorder, `scripts/live-chaos/history/record_control.py`, says who led. It
polls until the scenario checks the history, and stamps every observation
with the wall-clock instants it was asked for and answered (`invoke_ms`,
`complete_ms`), so observations can be ordered in real time:

- `meta_status`: `vtopctl meta status` against each metadata node: its Raft
  term, its server state, and its vote (term, voted-for, committed);
- `lease_read`: `vtopctl meta range-lease`, the linearizable read of the
  range's lease, rotated over the metadata nodes: the range's fencing epoch,
  the lease's holder, epoch and deadline, and the applied index it was served
  at;
- `node_lease`: each data node's own `/metrics`: whether it is the authorized
  leaseholder (`vtop_broker_lease_active`) and at which epoch.

A failed observation (a killed node, a frozen one, a metadata group
mid-election) is recorded as failed and is evidence of nothing.
`control_history_start` in `lib.sh` starts it, the scenario's exit stops it,
and `check_history` runs `check_control.py` over what it has written so far
(a scenario that goes on is checked again later), keeping the summary in
`logs/control-check.json`:

| Check | What fails it |
|---|---|
| `meta_leader` | two metadata nodes Leader in one Raft term, or a committed vote naming another leader for the term |
| `lease_holder` | one lease epoch read with two holders |
| `lease_order` | a lease read that began after another ended reporting an older range fencing epoch, or "not found" for a range a read already found. The epoch only grows, so this real-time order is exactly what a linearizable history of reads allows |
| `meta_index` | the same for the applied index a read was served at: a linearizable metadata read never goes back in the log |
| `epoch_leader` | two data nodes acting as the leaseholder of one epoch, or a node acting as the leaseholder of an epoch metadata granted to another |
| `unknown_grant` | a node acting on an epoch that a lease read begun afterwards does not reach: a grant metadata never made, or lost |
| `stale_leader` | a deposed leader still acting at its epoch after a read that ended earlier reported a newer one, past the latest deadline any read reported for its lease, and still saying so 2 s later. A data node's gauges keep their last value while a scrape cannot take its lease view, so a single late observation can be a cached one |
| `coverage` | a scenario that started the recorder ends up with no answered observation of one kind (Raft status, lease read, data node), or the recorder stopped early: a recorder that saw nothing checked nothing |

Its limits: it sees what it polls, by default every 400 ms for a data node,
500 ms for a lease read and 2 s for a node's Raft status
(`CHAOS_CONTROL_NODE_MS`, `CHAOS_CONTROL_LEASE_MS`, `CHAOS_CONTROL_STATUS_MS`;
each `vtopctl` call is a process and a TLS handshake, and the scenarios run on
two CPUs), so a violation shorter than that can fall between two
observations. A lease with no deadline (an
operator's grant) is not held to `stale_leader`, and an operator's
revocation of a live lease is not modelled; no scenario does either.
`stale_leader` compares a data node's deadline with the recorder's clock,
which is sound on one host and not across hosts with skewed clocks.

Scenarios 14, 23, 38, 39, 41 and 42 record the control plane from the moment the
candidates start. In 23, should the candidate that lacks acknowledged records lead after
all, the scenario reads what it serves into the history and runs the
checkers before it fails, so the history is the first to judge the run.

### The checkers against the bugs they exist for

The unit tests feed the checkers hand-built histories shaped like each bug.
That shows each rule is right, not that a run with the bug breaks one.
`scripts/live-chaos/history/reintroduce/run.sh` does the second: it copies
the tree, applies a patch from that directory that undoes the bug's fix, runs
that build, and judges what it recorded with this tree's checkers. The
patches never ship: they are applied to a copy, and only this script runs the
build they make. On every pull request that touches Rust, `ci.yml`
(`build-and-test`) checks that each patch still applies to the tree, so a
change that moves a hunk fails there and not on the day someone runs them.

| Bug | The patch undoes |
|---|---|
| #611 | #616: a fence discards a suffix the candidate merely lacks |
| #641 | #649: a returning deposed leader's sessions open unfenced |
| #261 | #263: a diverged replica is not reconciled at the fence, and acks the new leader's records over its own |
| #640 | #648: a follower files caught-up records under its own adopted epoch |
| `inherited` | #1142: a leader acknowledges a record an older epoch wrote although another leader may hold a different one there |

**Deterministic runs (`run.sh --sweep <bug>`).** The shapes need a replica
that has not learned a commit mark, a deposed leader returning with records
past the new leader's, or two failovers around a catch-up. The tests below
reach them by construction, and with `VTOP_SWEEP_HISTORY_DIR` set each writes its
runs as client histories in the format `check_history.py` reads:

- The promotion crash sweep (`crates/vtop-node/src/promotion_crash_sweep.rs`).
  Three replicas run the real replica append, fence, reconciliation,
  journals and segment log, each on a simulated disk, with a crash at every
  storage operation and the death of every node after every step of the #611
  sequence. It writes its three runs with no fault, its reproductions and
  second-failover guard, and the first five failing runs of each full sweep
  (`VTOP_SWEEP_HISTORY_FAILING`), never one file per swept run. A second
  shape, `promotion_crash_sweep/inherited_record.rs`, runs the two failovers
  of the `inherited` bug with the node's real broker as the leader, on a v1
  and a v2 range, and once more with metadata restored in between from a copy
  that lacks the second leader's epoch.
- The loopback tests of a returning deposed leader (in
  `crates/vtop-broker/tests/networked_replication.rs`). A leader drives two
  followers through the real `NetworkedReplicaSet` over local TLS; one
  follower holds records of the old epoch past the leader's tail, is held off
  while the leader commits, and comes back. `deposed_leader_returns` brings it
  back to the leader that replaced it, in two timings.
  `a_deposed_leader_returning_to_a_later_successor_holds_what_was_acknowledged_meanwhile`
  brings it back after the leader has changed once more, and then serves its
  log as the next leader would. The sweep models the leader's session fence
  instead of running `NetworkedReplicaSet`, so it cannot show #641; these
  tests can.

A history holds acknowledgements and reads only: every acknowledgement to a
producer in order (a second one at the same offset stays, which is how a
replaced record shows), every record sent and never acknowledged as
indeterminate, and a read of every replica up to the final leader's
high-water mark, the final leader's last. A run in which no leader finished
ends with an `unserved` read. `check_history.py` judges each file, and
`run.sh` exits 0 when it flags any. The tests' own assertions fail on a
patched build too; that is not the verdict. On the fixed code, `ci.yml` runs
the same tests with the variable set and requires all eleven histories they
write to be valid.

What the deterministic runs showed, on 2026-12-22 (main at `61e6483d` with
the third loopback test added, debug builds on GitHub-hosted `ubuntu-latest`
runners, `chaos-campaign.yml` dispatched with `reintroduce: all` and
`mode: sweep`, run [51168188747](https://github.com/allamiro/vtop-engine/actions/runs/51168188747)):
**each of the four bugs, re-introduced, was flagged by `check_history.py`, by
the check its shape predicts.**

| Bug | Histories flagged | Checks | What the histories show |
|---|---|---|---|
| #611 | 4 of 9 | `lost`, `duplicate`, `order` | With no fault, R truncates acknowledged 5..10 at C's fence and C is established at 5: offsets 5 and 6 are acknowledged again for C's records, and 7..9 lie past the final mark of 7. The sweep stops at its no-fault run, so only the no-fault runs and the guards wrote histories |
| #641 | 1 of 9 | `lost`, `rewritten` | The replica that returns to a later successor keeps its own old-epoch records at 5 and 6 under the mark, where records of the first successor were acknowledged. Its ack makes the next quorum, and served as the next leader's log it has lost both. The six sweep histories are valid, as expected: the sweep does not run the code this patch changes. The other two loopback histories are valid too, see below |
| #261 | 12 of 19 | `rewritten`, `lost` | A replica keeps its old-epoch record at 5 under the new leader's mark (in some sweep runs after acknowledging the leader's record there while holding its own); in the #641 reproduction, in five failing runs of each of two shapes, and in the return to a later successor, which also loses 5 and 6 |
| #640 | 10 of 19 | `unavailable` | The first five failing runs of each acknowledged shape (R killed after steps 28 to 41): no leader is established again within 12 elections, with acknowledged records. The no-fault runs and the named reproduction, `reproduction_two_caught_up_replicas_cannot_prove_a_quorum_after_the_leader_is_lost`, stay valid with this patch: that guard no longer reaches the shape, and the full sweep does |

The first such runs, on 2026-11-23 (commit `3fea09d8`), had eight histories
and flagged #641 in both timings of the return to the leader's own successor,
and #261 in 14 of 18. Neither timing shows #641 any more, because two later
fixes cover it there: a conflicting append replaces the follower's tail
(#937), and a record not acknowledged as this leader's own stays queued and
caps the mark (#957). Measured in 30 runs each: with #641 put back both
timings are flagged at `888602d3`, before #957, and on main with either of the
two fixes taken out, and neither is on main as it is
([run](https://github.com/allamiro/vtop-engine/actions/runs/51158096462),
[controls without #641](https://github.com/allamiro/vtop-engine/actions/runs/51164749838),
all valid). A leader that never held the missing records cannot send them
again, so only the session fence protects the return to a later successor:
that history is flagged in 30 of 30 runs with #641 put back and in none
without it. #261 no longer shows in the same two timings, nor in the no-fault
outvoted run; which change covers it there was not examined.

`inherited` followed on 2026-12-22, in the
[run](https://github.com/allamiro/vtop-engine/actions/runs/51170124165) that
tested its fix: 6 of 15 histories flagged, all `lost`. They are the v1
reproduction and the first five failing runs of the v1 shape. The v2 shape stays
valid with this patch, because there the new leader's marker reaches a majority
before the resend is answered; the v2 loss is held by a broker test instead,
`v2_what_was_acknowledged_survives_the_rival`.

What this does not show. These are not live processes. The sweep runs the
real replica code on simulated disks with the network as in-process calls,
and models the leader's write path, its session fence, the promotion probe
and metadata (its header lists exactly which). The loopback test runs real
sockets and TLS, in one process, with the returning replica held off by a
gate rather than killed. The return to a later successor does not run the
last election: it asserts that the replica holds the newest epoch, which the
election's rule compares first, and then serves its log. Neither covers a
pause, a partition or clock skew, and the patched runs were one dispatch per
bug, not a campaign.

**Live runs (`run.sh <bug> [runs]`).** The live mode builds `vtop-node` and
`vtopctl` from the patched copy, runs the scenarios that can reach the bug's
shape (23 for the four numbered bugs, 14 for #640 as well, and 38 for
`inherited`), and runs both checkers over each
run's histories whatever the scenario's own verdict. On 2026-11-22 (debug
builds, in a two-CPU Linux container) **no live run reached a bug's shape**:

| Bug | Runs | What happened |
|---|---|---|
| #611 | 13 of scenario 23 | 11 passed; 2 stopped at the producer's 30-second wait for a long suffix, before any read. The #611 window is an acknowledged record above the surviving follower's known high-water mark, and in every run R had learned the mark of every acknowledged record before L died, so the patched fence discarded nothing acknowledged. |
| #641 | 12 of scenario 23 | Every run passed. The shape needs L to return holding records past R's tail; in these runs L's tail equalled R's every time, so there was nothing for an unfenced session to keep. (An unpatched run that day did reach it, with seed 604: L 20 records past R, and the scenario skipped as #641's guard requires.) |
| #261 | 12 of scenario 23 | As #641: the diverged suffix the patch leaves unreconciled never existed. |
| #640 | 3 each of scenarios 14 and 23 | Every run passed. The shape needs a follower to catch up records an older epoch wrote after adopting a newer one, then a second failover; neither scenario produces that sequence. With `--stall-ms`, the control checker would report the stall it causes. |

`inherited` is the first bug a live run reached, because scenario 38 places the
leader changes instead of waiting for them. On 2026-12-22, in one
[run](https://github.com/allamiro/vtop-engine/actions/runs/51170124165) on a
GitHub-hosted runner with debug builds: with the bug put back, 3 of 3 runs were
flagged `lost`; on the fixed build, scenario 38 passed 20 of 20 runs with seeds
0 to 19, 15 with the second record at the offset and 5 without, and skipped none.

Reaching the shapes of the other four live would take a scenario that holds a follower's
commit marks back while the leader acknowledges (a delivery shim on the
replica plane, for #611), one that returns the deposed leader with an
in-flight suffix on purpose rather than by timing (#641, #261), and two
failovers around a catch-up (#640). `chaos-campaign.yml` with `mode: live`
runs the live mode many times.

### The long campaign

`scripts/live-chaos/history/campaign.sh` runs the scenarios that hold a
nemesis (04 and 09 kill, 05 fills a disk, 06 partitions, 07 skews a clock,
14 and 38 kill, 23 kills and drains) one after another with a fresh seed each,
until `CAMPAIGN_HOURS` (default 24) is up. Each run is judged by its own
assertions and, where it records histories, by both checkers; the campaign
writes one line per run to `runs.jsonl` and a `summary.json`, keeps the work
directory of every run that failed, and exits 1 if any did.

It runs from `.github/workflows/chaos-campaign.yml`, on `workflow_dispatch`
only: never on a pull request or a schedule. A hosted job stops at six
hours, so the total is split into legs that run side by side (24 hours as six
legs of four hours by default), and a report job sums them. The same
workflow, given `reintroduce`, runs the re-introduction runner instead.

The first 24-hour campaign ran on 2026-12-08, on `main` at `be8d3ac1`
([run 48055993244](https://github.com/allamiro/vtop-engine/actions/runs/48055993244),
six legs on GitHub-hosted runners, scenarios 04, 05, 06, 07, 09, 14 and 23):
8,945 runs over 24.0 hours of scenario time, **0 history violations** from
either checker. The run is marked failed because 3 runs failed their
scenario's own liveness assertion, and none of them recorded a violation:
twice in 07 (clock skew), a setup proposal found no metadata leader, and a
sample saw no leader where it expected one; once in 06 (partitioned metadata
leader), the survivors did not elect a leader within the scenario's window.
These are metadata-leader elections that stalled, in about 0.03% of the
runs. All three were engine defects rather than tight windows:

- 06, run 430: the leader was isolated and the two survivors split the vote
  in 58 terms in a row over 31 seconds, campaigning 546 ms apart each time
  and within 4 ms of each other; no leader in the 30 s the scenario allows.
  openraft 0.9.26 draws a node's election timeout once, at start, and checks
  it on a 90 ms tick, so two members that drew the same number of ticks and
  lost the leader together stay in step for ever. Each node now holds off its
  next campaign for a delay drawn afresh for every campaign
  (`crates/vtop-meta/src/raft/election_jitter.rs`); the paused-clock tests in
  `crates/vtop-meta/tests/raft_three_node.rs` show the split never resolving
  without it and a leader elected with it.
- 07, runs 865 and 1383: a heartbeat that missed its 60 ms deadline on a
  loaded runner was reported to openraft as an unreachable peer, so nothing
  was sent to that follower for openraft's 500 ms backoff. With the missed
  deadline and up to one 90 ms tick before the next heartbeat, the follower
  heard nothing for up to 650 ms, past its 300 to 600 ms election timeout. It
  campaigned with a log it could not win on and, openraft 0.9 having no
  pre-vote, its higher term deposed the leader: a proposal found no leader
  (865) and a sample found none (1383).
  The node with the skewed clock was the one that campaigned in 865 and not
  in 1383; elections run on monotonic time and the skew played no part. A
  missed deadline is now a timeout, which openraft retries on the next
  heartbeat, and an unreachable peer is retried after one heartbeat interval.

Until a campaign with these fixes is green, the
[release gate](reference/release-gate.md) holds criterion A4 at partial.

## Engine crash sweep (#725)

The scenarios above drive the cluster plane. The archive engine (`vtopctl
run`: a source, batches, the object store, the ledger) has its own harness,
`scripts/live-chaos/engine/run-sweep.sh`, which sources the same `lib.sh`. It
kills the engine with `SIGKILL` at every failpoint, against a real source
(a Kafka broker, a file, or a syslog spool file), the lab's MinIO and a
ledger (SQLite, or PostgreSQL), restarts it and checks what the restart made
of it. Ten legs
run the same script with different knobs (see "The legs" below), and four more
run it at the engine's default width ("Two batches that fail in an outage").

**System model.** One crash-recovery engine process; a partially synchronous
network; honest processes. The fault is the `SIGKILL`; four legs also hold a
second fault (the store down, the work directory full) while the engine runs
towards the failpoint.

**How the kill lands.** A failpoint, not a timer: a build with the cargo
feature `failpoints` reads `VTOP_FAILPOINT=<point>` (or `<point>:<n>` for the
nth hit) and, on reaching that line, sends itself `SIGKILL`: no destructor
runs and nothing is flushed. The feature is off by default; without it the
hook is an empty inline function and the variable is not read. No release
archive, container image or chart enables it, and
`scripts/check-failpoints-absent.sh` (the `failpoints absent from release
builds` job) fails if the workspace's default features, `release.yml` or the
Dockerfile ever would. The same script, given a built binary, looks for the
line the failpoint prints before the kill: ci.yml's test job runs it on its
release build of `vtopctl` (it must be absent), and the sweep runs it on its
own build (it must be present, the positive control). An unknown point refuses to start and lists the valid
ones; the sweep reads its point list from that refusal, so the list lives in
one place (`crates/vtop-cli/src/failpoints.rs`) and a full run fails if it
did not run every entry.

**The points.** Ledger points are placed by a decorator around the state
store, so every path that writes a transition (the pipeline, recovery, the
settle pass) has them; the others are explicit calls.

| Point | Where the engine is when it dies | Ledger row at the kill |
|---|---|---|
| `before_insert`, `after_insert` | around the row's first write | none / `BATCHING` |
| `before_ledger_<S>`, `after_ledger_<S>` for S in `sealed`, `compressed`, `checksummed`, `object_uploaded`, `manifest_uploaded`, `verified`, `source_committed` | around the transition to S | the state before S / S |
| `mid_object_put` | a multipart upload has stored a part and is not complete (the sweep sends this leg's objects as multipart) | `CHECKSUMMED` |
| `after_object_put_before_ledger` | the object is in the store, the ledger does not say so | `CHECKSUMMED` |
| `after_manifest_put_before_ledger` | the manifest is in the store, the ledger does not say so | `OBJECT_UPLOADED` |
| `before_source_commit` | VERIFIED is in the ledger, the source's position is not committed | `VERIFIED` |
| `after_source_commit_before_ledger` | the source's position is committed (the Kafka offset on the broker; a file's cursor in the engine), SOURCE_COMMITTED is not written | `VERIFIED` |

`crates/vtop-cli/tests/failpoints.rs` pins this table on every build of the
feature: each point kills a real `vtopctl process-once` (exit by signal 9),
the ledger is in the state above, and a restart archives every record of a
local file into a local store.

**The legs.** The issue asks for "SQLite and PostgreSQL, Kafka and file
sources, and with a store outage and ENOSPC". Each leg is the whole script with
`ENGINE_SWEEP_BACKEND`, `ENGINE_SWEEP_SOURCE` and `ENGINE_SWEEP_FAULT` set, so
every leg is held to every invariant below.

| Leg | Ledger | Source | Fault while the engine runs towards the point |
|---|---|---|---|
| `sqlite-kafka` | SQLite | Kafka | none (the baseline, and the only leg a pull request runs) |
| `postgres-kafka` | PostgreSQL, one database per point, schema applied by `vtopctl migrate` | Kafka | none |
| `sqlite-file` | SQLite | one file, read through the file source | none |
| `sqlite-spool` | SQLite | one spool file, read through the syslog spool source (its own adapter: cursor, markers, replay); its commit rule is read from the ledger's cursor, as for a file | none |
| `sqlite-kafka-store-outage` | SQLite | Kafka | MinIO is stopped (`docker stop`) for up to `ENGINE_SWEEP_FAULT_SECONDS` (12), then started again; the engine is not restarted in between |
| `sqlite-kafka-enospc` | SQLite | Kafka | the engine's work directory is a 16 KiB tmpfs with no free page, for the same time, then the filler is deleted; the engine is not restarted in between |
| `sqlite-spool-store-outage`, `sqlite-spool-enospc` | SQLite | one spool file | the same two faults: the batches that fail are handed back to the spool source, which has replay code of its own |
| `postgres-spool` | PostgreSQL | one spool file, its cursor in PostgreSQL | none |
| `postgres-kafka-host-loss` | PostgreSQL | Kafka | none; the kill takes the host (#739): the dead engine's work directory is deleted and the restart is a standby with a new one, on the same ledger, group and bucket ([Losing the engine's host](deploy/engine-host-loss.md)) |

In the four fault legs a point the engine reaches while the fault is on is
killed there (a kill with the store down, or the disk full); a point that
waits on the store or the disk is reached after the fault lifts, so the
engine has to recover from the failed attempts without a restart, and then
dies at the point. Either way the restart and every check that follows are
the same as without a fault.

**What is checked, per point.** Each point has its own ledger (a SQLite file
or a PostgreSQL database), work directory and object prefix; a Kafka leg also
gives each point its own consumer group over one seeded topic, and the file
leg reads one file written once.

| Invariant | Kind | How |
|---|---|---|
| The commit rule at the source: the source's committed position never passes the end of the highest range the ledger records as VERIFIED | safety | Kafka: the group's committed offset, read from the broker (`kafka-consumer-groups.sh`), against the ledger, at the kill and again after the restart. "No committed offset" counts only when the broker said so (the offsets table without one, or the group not found); a query that failed or timed out, which the tool reports with exit status 0, is retried three times and then fails the check. File: the file's committed position is in the engine and the ledger is its durable record, so the position is the ledger's cursor (the highest SOURCE_COMMITTED end byte); that comparison cannot fail by itself, so the next two rows are what bites for a file |
| The commit rule in the ledger: no SOURCE_COMMITTED row lacks what the VERIFIED write leaves (the verification class, which only `mark_verified` sets, the object and the manifest) | safety | the ledger read at the kill and after the restart: SQLite opened read-only, so the WAL the kill left is not checkpointed; PostgreSQL through `psql` in the server's container |
| The order, whatever the source: at the kill a ledger row is in the state the failpoint sits beside (the table above), the newest live one when batches did not overlap, so the engine reached the source commit only with the batch VERIFIED | safety | `KILL_STATE` in `sweep_checks.py`, a unit test holds it equal to the state table in `tests/failpoints.rs` and to the points the engine defines |
| No hole | safety | `vtopctl audit-coverage --check-storage` passes, `vtopctl scrub` is clean, and every produced record is found in the objects the store holds, copied out with `mc` and counted by the harness, not by the engine |
| Duplicates only where the at-least-once window is open | safety | the extra copies are counted against the table below |
| The restart commits every record and stops cleanly | liveness | bounded poll on the group's committed offset and the ledger, then `SIGTERM` and exit 0 |

| Points | Extra record copies allowed | Why |
|---|---|---|
| `before_insert` to `after_ledger_checksummed`, and `mid_object_put` | 0 | no object of the batch is in the store yet; the replay builds it from the source |
| every later point | one batch (`ENGINE_SWEEP_BATCH_RECORDS`, 20) | the store holds the batch's object while its range is uncommitted; a replay that cannot rebuild the same bytes writes a second object ([ARCHITECTURE](ARCHITECTURE.md) section 13, item 3) |

The ten legs run one batch at a time through upload and verification
(`batching.max_concurrent_batches: 1`). Batches stay in flight across cycles
([ARCHITECTURE](ARCHITECTURE.md) section 5.2), so a batch read after the one
the kill interrupts can already be VERIFIED and waiting for it to commit; the
order check therefore accepts the failpoint's state on any row, not only the
newest. Such a waiting row is committed by recovery, not replayed, so the
extra copies allowed stay at one batch.

**Two batches that fail in an outage.** With one batch in flight no two batches
of one unit (a partition, a file) can fail together. The engine's default is
eight, and the loss that #1175 fixed in the Kafka source needs two: while the
engine still had it, the `sqlite-kafka-store-outage` leg was green on each of
the six nights from 2026-12-18 to 2026-12-23. The four
`ordered_outage` legs leave `max_concurrent_batches` out of the config, so the
default applies, and make that failure on purpose, in both orders:

| Leg | Source |
|---|---|
| `sqlite-kafka-ordered-outage` | Kafka, one partition |
| `sqlite-file-ordered-outage` | a file, line by line |
| `sqlite-whole-file-ordered-outage` | a file with `whole_file: true`: a read is one record, and a file that grows is read again from where the last read ended, so one file does have two batches in flight |
| `sqlite-spool-ordered-outage` | a syslog spool file |

A stopped MinIO fails every upload at once, and chance decides which failure the
engine hears of first. So `scripts/live-chaos/engine/outage-proxy.py` stands in
front of MinIO and is the outage: it leaves the upload of a data object without
an answer, and cuts the connection of the one the harness names. A round:

1. A batch is archived, so the source has a committed position.
2. The outage begins. Two more batches are written, and both uploads wait.
3. The first one is cut until the engine gives it up and hands its range back to
   the source. The range is read again, and its new upload waits.
4. The second one is cut, and fails.
5. The outage ends and a fourth batch is written. Its commit would pass a range
   that was skipped.

`upper_first` fails the later range first, `lower_first` the earlier one. Each
order runs without a kill, with a `SIGKILL` while the store is still away, and
with a kill at five failpoints after the outage:
`after_object_put_before_ledger`, `after_manifest_put_before_ledger`,
`before_source_commit`, `after_source_commit_before_ledger` and
`after_ledger_source_committed`. That is fourteen rounds a leg. The kill is in
the first batch to reach the failpoint after the outage. In the `upper_first`
rounds of `before_source_commit` and `after_source_commit_before_ledger` it is in
the second, except for a whole file ("Which rounds can show a skipped range"
says why). The failpoints before an object is stored are not run: they would
fire while the two batches are being built.

A round passes only if it proves it got there, from two records that do not
depend on each other: the proxy's events (both uploads waited before the first
was cut, and the right one was cut first) and the engine's log (the first batch
failed and was handed back before the second one failed). The `upper_first`
rounds whose kill must come after a commit prove that too: at the kill the ledger
is committed at least to the end of the lower failed range. A round that cannot
show it has found nothing out: it prints `NO RESULT` with what was not seen, the
other rounds still run, and the leg exits 3. After that the invariants above
apply. Extra copies allowed:

| Round | Kafka, file, spool | Whole file |
|---|---|---|
| no kill, `lower_first` | 0 | 0 |
| no kill, `upper_first` | 0 | one batch: the re-read of a whole file is not cut where the upper window started, so both archive it |
| a kill | one batch | three batches, the ones not committed at the kill, for the same reason |

**Running it.**

```bash
cargo build -p vtop-cli --features failpoints --bin vtopctl
docker compose build minio && docker compose up -d --wait minio
# a broker that advertises an address the engine can reach, for example the
# kafka service of the `engine crash sweep` workflow, then:
CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
ENGINE_SWEEP_POINTS=before_source_commit CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
```

The other legs add knobs to the same script:

```bash
# PostgreSQL ledger: a build with the postgres feature, and a running server
cargo build -p vtop-cli --features failpoints,postgres --bin vtopctl
ENGINE_SWEEP_BACKEND=postgres ENGINE_SWEEP_PG_CONTAINER=<container> CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
# file source, or the syslog spool source
ENGINE_SWEEP_SOURCE=file CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
ENGINE_SWEEP_SOURCE=syslog_spool CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
# host loss (PostgreSQL ledger and Kafka source only)
ENGINE_SWEEP_FAULT=host_loss ENGINE_SWEEP_BACKEND=postgres ENGINE_SWEEP_PG_CONTAINER=<container> CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
# store outage / ENOSPC (the latter mounts a tmpfs: root or passwordless sudo)
ENGINE_SWEEP_FAULT=store_outage CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
ENGINE_SWEEP_FAULT=enospc CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
# two batches that fail in an outage: kafka, file, whole_file or syslog_spool
ENGINE_SWEEP_FAULT=ordered_outage ENGINE_SWEEP_SOURCE=whole_file CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
ENGINE_SWEEP_FAULT=ordered_outage ENGINE_SWEEP_POINTS=upper_first-none CHAOS_PROFILE=debug scripts/live-chaos/engine/run-sweep.sh
```

Knobs (`ENGINE_SWEEP_POINTS`, `ENGINE_SWEEP_BACKEND`, `ENGINE_SWEEP_SOURCE`,
`ENGINE_SWEEP_FAULT`, `ENGINE_SWEEP_FAULT_SECONDS`, `ENGINE_SWEEP_RECORDS`,
`ENGINE_SWEEP_BATCH_RECORDS`, `ENGINE_SWEEP_POINT_TIMEOUT_SECONDS`, the Kafka,
PostgreSQL and MinIO containers, the S3 endpoint and bucket) are documented
and validated in the script header. `CHAOS_VTOPCTL` points at the failpoints
build when it is not `target/$CHAOS_PROFILE/vtopctl`.

**Where it runs.** The `engine crash sweep` workflow
(`.github/workflows/engine-crash-sweep.yml`): every point on every leg
nightly at 06:37 UTC, and on dispatch (which can name points, a record count
and legs); the five commit-boundary points (`mid_object_put`,
`after_object_put_before_ledger`, `after_manifest_put_before_ledger`,
`before_source_commit`, `after_source_commit_before_ledger`) of the
`sqlite-kafka` leg on a pull request that changes the engine, the ledger, the
upload path, the adapters or the harness (and every leg, with those five
points, on a pull request that changes the workflow itself, since the nightly
runs only from `main`; an `ordered_outage` leg always runs its fourteen rounds,
unless a dispatch names some). The job is a matrix over the legs;
its check names are `engine crash sweep (real Kafka, MinIO) (<leg>)`. The objects
of the `sqlite-file` and `postgres-kafka` legs are compressed with zstd, those of the
others with gzip. The
PostgreSQL image is the one `postgres-matrix.yml` pins for major 18.

**Measured.** Local runs, all 21 points, 50 records each, batches of 20, a
debug build in a container capped at two CPUs, `apache/kafka:4.3.1` and the
lab's MinIO capped at one CPU each (and PostgreSQL 18 at one for its leg), all
on one laptop. Every leg passed, with no duplicate at any point:

| Leg | Time | Per point |
|---|---|---|
| `sqlite-kafka` | 262 s | 12 to 13 s |
| `postgres-kafka` | 285 s | 13 to 14 s |
| `sqlite-file` | 98 s | 4 to 5 s |
| `sqlite-spool` | 74 s | 3 to 5 s (measured later, with the MinIO image only: no broker running) |
| `postgres-kafka-host-loss` | 244 s | 10 to 15 s; 8 to 12 s from the kill to every record committed by the standby (measured later, Kafka, MinIO and PostgreSQL 18 at under a CPU each) |
| `sqlite-kafka-store-outage` | 616 s | 22 s for a point reached before the store is touched, 33 to 35 s for the rest (12 s of outage, then the recovery) |
| `sqlite-kafka-enospc` | 495 s | 12 to 13 s, then 25 to 28 s once the staging write needs space |
| `sqlite-spool-store-outage` | 432 s | 13 to 14 s, then 24 to 26 s once the store is needed (this row and the next two: measured later, on GitHub-hosted runners) |
| `sqlite-spool-enospc` | 291 s | 2 to 3 s, then 15 to 18 s once the staging write needs space |
| `postgres-spool` | 75 s | 3 to 4 s |

The five pull-request points of the `sqlite-kafka` leg take about 55 s.

The four `ordered_outage` legs were measured in CI, on GitHub's `ubuntu-24.04`
runners, with 80 records a round
([run](https://github.com/allamiro/vtop-engine/actions/runs/51485206448), 56 of 56
rounds reached the shape and passed). The job's time includes the build:

| Leg | Fourteen rounds | Per round | Job | Extra copies seen |
|---|---|---|---|---|
| `sqlite-kafka-ordered-outage` | 367 s | 22 to 29 s | 19 min 9 s | none |
| `sqlite-file-ordered-outage` | 93 s | 5 to 8 s | 5 min 36 s | none |
| `sqlite-whole-file-ordered-outage` | 236 s | 15 to 19 s | 12 min 1 s | none, one or two batches (at most the bound above) |
| `sqlite-spool-ordered-outage` | 106 s | 6 to 10 s | 9 min 48 s | none |

How long a job takes depends mostly on the runner's build: in an
[earlier run](https://github.com/allamiro/vtop-engine/actions/runs/51480988961),
with twelve rounds, the same four took 5 to 8 minutes each.

**Which rounds can show a skipped range.** The Kafka source of v0.12.10 still has
the fault. Files, whole files and syslog spools never had it: their rewind is
held back by the committed byte alone (#1175). For them the same mistake was
planted in the adapters: where an earlier rewind landed was taken for a commit.

| Round | Kafka, v0.12.10 | File and spool, planted | Whole file, planted |
|---|---|---|---|
| `upper_first-none` | lost 3 of 3 | lost 2 of 2 | lost 2 of 2 |
| `upper_first-before_source_commit` | lost 3 of 3 | lost 3 of 3 | passed 3 of 3 |
| `upper_first-after_source_commit_before_ledger` | lost 3 of 3 | lost 3 of 3 | passed 3 of 3 |
| `upper_first-after_ledger_source_committed` | lost 5 of 5 | lost 5 of 5 | lost 5 of 5 |

([Kafka](https://github.com/allamiro/vtop-engine/actions/runs/51488149201),
[planted](https://github.com/allamiro/vtop-engine/actions/runs/51485211791)). A
loss was always 20 of 80 records, the lower failed batch, and
`vtopctl audit-coverage` named the range as a hole. In an earlier run
`upper_first-none` alone lost
[15 of 15 times](https://github.com/allamiro/vtop-engine/actions/runs/51473230150)
on v0.12.10.

**The other ten rounds are no protection against that fault**, nor are the two
that passed for a whole file. They reach the shape and still cannot fail, for one
of two reasons:

- in `lower_first` the lower range goes back first, so nothing is skipped;
- in the other `upper_first` rounds the kill comes before the ledger holds a
  commit above the skipped range. The restart then reads every failed range
  again and heals the gap. Once the ledger holds such a commit, a restart retires
  the range as `SUPERSEDED` and the loss is final.

On v0.12.10 nine of the ten were run two or three times each, and none lost a record
([run](https://github.com/allamiro/vtop-engine/actions/runs/51475761663)); the
tenth, `lower_first-after_ledger_source_committed`, passed 2 of 2 times in the
Kafka run above. What these rounds do check is that a restart with two failed
batches of one unit loses nothing and archives no more twice than the table above
allows.

Two of the kills are one batch later for that reason. With one of them moved back
to the first batch, the round ends as `NO RESULT`, the next one still runs, and
the leg exits 3 (both runs above; Kafka, file and spool). A whole file's stay in the
first batch, because one re-read can take in both ranges and a third commit is
then not certain; `after_ledger_source_committed` needs none.

With a width of one set in the harness, the Kafka and file legs end as
`NO RESULT` with exit code 3
([run](https://github.com/allamiro/vtop-engine/actions/runs/51469763344)).

**What a broken commit order looks like.** With `mark_verified` moved behind
the source commit (a deliberate mutation of the engine: the ledger's
transitions stay legal, so neither the state machine nor the database's
trigger can see it), the commit-boundary points fail on every leg that has a
ledger and a source to compare it with:

| Leg and point | Result |
|---|---|
| `sqlite-kafka`, `after_source_commit_before_ledger` | "COMMIT RULE VIOLATED: the consumer group's committed position is 20, but in the ledger no range is recorded as VERIFIED or SOURCE_COMMITTED, so positions 0..19 were committed at the source before they were verified. Ledger states: {"MANIFEST_UPLOADED": 1}" |
| `postgres-kafka`, `after_source_commit_before_ledger` | the same message, read from PostgreSQL |
| `sqlite-kafka`, `postgres-kafka` and `sqlite-file`, `before_source_commit` | "the ledger holds a MANIFEST_UPLOADED row, but a kill at this point must find a VERIFIED row: the engine reached the point out of order" |
| `sqlite-file`, `after_source_commit_before_ledger` | the same: a file's committed position is in the engine's memory, so the broker comparison has nothing to read, and the ledger state at the kill is what shows the commit running ahead |
| `sqlite-spool`, `before_source_commit` | "the ledger holds a MANIFEST_UPLOADED row, but a kill at this point must find a VERIFIED row: the engine reached the point out of order" (run later, on this leg alone) |

The three store-write points (`mid_object_put`,
`after_object_put_before_ledger`, `after_manifest_put_before_ledger`) pass
under the mutation on every leg, as they should: it changes nothing before the
source commit. With the mutation reverted, all fifteen runs (those three and
the two above, on three legs) pass. The order check at the
kill (`KILL_STATE`) is also what fails `before_source_commit` on the
`sqlite-kafka` leg, where the broker's offset has not moved yet and the
offset comparison could not.

**Not covered.** Power loss, which
`kill -9` does not model (the page cache survives it), stays with
`crates/vtop-cli/tests/ledger_power_loss.rs`; PostgreSQL with the file source
(the two knobs are independent, but the nightly runs the PostgreSQL ledger
only with Kafka and a spool); a PostgreSQL outage while the engine runs; a full disk
combined with the file source or PostgreSQL; and a store
outage combined with PostgreSQL. For the ordered outages: three or more batches
of one unit, in every order; more than one partition or file at
once; a failed ledger write in place of a failed upload; a broker, rather than
the store, that goes away; and a file or spool renamed, truncated or replaced
during the outage. The proxy ends an upload by closing its connection, so
an answer that is an error or arrives late is not covered either.

## Engine upgrade under load (#743)

`scripts/live-chaos/engine/run-upgrade.sh` swaps the archive engine's binary
mid-run, from a released `vtopctl` to this build, over the same SQLite or
PostgreSQL ledger, work directory, Kafka consumer group and bucket, while a producer is still
writing the topic (row C4 of the [release gate](reference/release-gate.md)).
It reuses the crash sweep's engine config (one batch in flight), its ledger
reader and commit-rule check (`sweep_checks.py`) and its read-back of the
store.

**System model.** One crash-recovery engine process at a time, a real Kafka
broker, the lab's MinIO and a SQLite or PostgreSQL ledger
(`ENGINE_UPGRADE_BACKEND`); a partially synchronous network; honest
processes. The fault is the operator's swap: each released binary runs
until it has committed `ENGINE_UPGRADE_STEP_RECORDS` (600) more records and is
stopped with `SIGKILL` (`ENGINE_UPGRADE_STOP=kill`: a poller reads the ledger
read-only every 5 ms and sends the signal the moment a batch is past BATCHING
and not yet SOURCE_COMMITTED, and the run fails if the ledger shows no batch in
flight after the kill, so the new binary always has the old one's batch to
recover) or `SIGTERM` (`term`: the stop, upgrade, start that the
[compatibility policy](reference/compatibility.md#upgrade) supports for N-2's
state at rest). This build runs last and drains the topic (3,000 records in
batches of 50, produced in chunks of 100 about every second). On PostgreSQL
the operator's steps are part of the swap: the release runs `vtopctl migrate`
on a fresh database before it starts, and this build runs its own before it
takes over. A PostgreSQL run swaps from one release only, since only N-1
shares a PostgreSQL ledger with this build, and drops its database at exit.
The poller there keeps one `psql` session open in the server's container,
rather than a `docker exec` per poll. The server finishes a `COMMIT` it has
already received even from a frozen client, so after freezing the engine the
poller waits, for up to 2 s, until no other session on the ledger's database
is `active` in `pg_stat_activity`, and only then reads the ledger again; if
that does not happen, or cannot be read, the run fails rather than kill on a
guess. The read after the kill counts a sealed batch only (BATCHING is the
next window, not the batch the kill left), so a `COMMIT` that still landed
after the kill fails the swap. The poller's exit says which of these
happened: a kill, no batch in flight, an unreadable ledger, an engine that had
already exited, or a fault of its own.

**Invariants.** Safety: the commit rule at every swap and at the end (the
group's committed offset never passes the highest VERIFIED range, and no
SOURCE_COMMITTED row lacks the VERIFIED write's evidence); no hole (this
build's `vtopctl audit-coverage --check-storage` and `vtopctl scrub` over
everything both binaries wrote, the older release's manifests included, and
every produced record found in the store by an independent count); duplicates
only for a `SIGKILL` swap, at most one batch per swap. Liveness: each released
binary commits its step within `ENGINE_UPGRADE_TIMEOUT_SECONDS` (180), and
this build commits the rest and exits 0 on `SIGTERM`. On PostgreSQL also: this
build's `vtopctl migrate` exits 0 on the ledger the release wrote, and once
this build has drained, the release's `status` and `list-batches` exit 0 on
the ledger this build wrote and list the same batches in the same states (the
downgrade read the [compatibility policy](reference/compatibility.md#downgrade)
records for N-1). The manifest versions in the archive are reported, since the
releases and this build can write different ones.

**Where it runs.** The Compat workflow's `engine-upgrade` job, nightly and on
dispatch (`only: upgrade` runs it and `rolling-upgrade` without the cells):
the newest release (N-1) swapped by `SIGKILL`, and the newest patch of the
minor before it (N-2) stopped by `SIGTERM`, both on SQLite from the published
archives; and N-1 swapped by `SIGKILL` on PostgreSQL 18, built from its tag
with the `postgres` feature, which the published archives lack. Only N-1 runs
on PostgreSQL because only N-1 shares a PostgreSQL ledger with this build;
N-2's PostgreSQL ledger at rest is the `ledger-postgres` cell's. The
workflow's `alert` job posts a nightly failure to the open issue titled
"compat: the nightly compatibility matrix failed" when there is one, and to
#743 otherwise.

The first dispatched run with the in-flight kill
([run](https://github.com/allamiro/vtop-engine/actions/runs/48445826661)):
v0.11.2 committed 650 records and was killed with a batch at CHECKSUMMED;
this build handed it back for replay, archived all 3,000 records with no
duplicate copy, and audit-coverage and scrub passed over 60 manifests (14 at
manifest 0.3 from v0.11.2, 46 at 0.4). v0.10.4 committed 700 records, exited 0
on `SIGTERM`, and the same checks passed with no duplicate. Both legs passed
again in the
[nightly run of 2026-12-11](https://github.com/allamiro/vtop-engine/actions/runs/48876175926)
on main. The PostgreSQL leg's first
[dispatched run](https://github.com/allamiro/vtop-engine/actions/runs/48892770529):
v0.11.2 migrated a fresh database, committed 600 records and was killed with
a batch at CHECKSUMMED; this build's `vtopctl migrate` exited 0, it handed
the batch back for replay and archived all 3,000 records with no duplicate
copy; audit-coverage and scrub passed over 60 manifests (12 at 0.3, 48 at
0.4); and v0.11.2's `status` and `list-batches` over the ledger this build
wrote listed the same 61 batches in the same states. With the bounded settle
on `pg_stat_activity` and the sealed-only read after the kill, it passed
again ([run](https://github.com/allamiro/vtop-engine/actions/runs/48900134745)): v0.11.2 was killed with a batch at COMPRESSED after
650 records, and the same checks passed over 60 manifests (14 at 0.3, 46 at
0.4), with no duplicate and the same 61 batches read back.

## Scope boundaries

This harness is an integration foundation for issue #215, not the final
production cluster daemon.

- Metadata and native data-plane processes are assembled separately, except
  in scenario 10, which hosts both in one process, and scenarios 30 and 31,
  which host a voter and a candidate in each of three. Range leadership on the
  data plane follows metadata leases from the live Raft group: scenarios 09,
  14, 23, 27, 28, 30 and 31 kill a range leader and assert that another node
  takes the range under a lease (09 also asserts that the restarted old leader
  is refused as fenced), 32 pauses one past its lease and asserts that it
  comes back deposed, and 33 kills one under a consumer group. Scenarios 30 and 31 host a metadata voter and a candidate
  in each of three processes, so the kill also removes a voter. Membership changes (scenarios 01 to 03) and data replica-set
  changes (scenario 12) are driven by the operator; the harness does not
  claim that a data node reacts to a membership change on its own.
- Scenario 03 validates metadata voter replacement, and only that. The
  #180/#181 replacement-proof lifecycle for a sealed DATA replica is
  exercised end to end by scenario 12 — operator-driven, through
  `vtopctl node repair --seal-tail`, which seals the leader's active tail
  into the transferable prefix and asserts the repaired replica holds the
  full acknowledged floor (the closure #306 tracked) — so the one thing
  still unproven here is automated repair with no operator in the loop.
- Scenario 04 proves acknowledged durability and same-directory recovery;
  it does not fail over. Lease-driven failover is scenarios 09, 14, 23, 27,
  28, 30, 31 and 33; 27, 28 and 30 to 33 are the ones a Kafka client rides
  through.
- Consumer-group cursors are exercised live through the Kafka gateway:
  scenario 20 commits a group's offset as a cursor on the metadata plane, and
  a second consumer resumes from it, and scenario 33 carries a running group
  through a kill of its coordinator, resuming from the committed offset with
  no restart (scenarios 19 and 21 run groups on nodes with no metadata plane,
  where every commit is refused by name). Group membership itself is not
  carried across a failover; members rejoin. The native
  protocol's own cursor commit is covered by the metadata state machine and
  deterministic Raft tests, not by this harness, so it claims no end-to-end
  cursor continuity across membership changes.
- Offline segment verification applies to scenarios that create data-plane
  artifacts. Metadata-only scenarios have no segment files to verify.

These boundaries must remain explicit in pull-request and issue updates;
passing this suite alone is not grounds to close every remaining #215 item.

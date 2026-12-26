//! The audit records of a real metadata voter: for commands whose text holds a
//! character of more than one byte in front of a URL, for entries whose records
//! a voter still owes when it starts, and for a record that cannot be built.
//! The voters are those of the parent module, and their disks stay healthy.
//!
//! The audit sink, its counters and the name a voter writes under belong to the
//! process. Each test here therefore runs in a process of its own ([`alone`]):
//! the voters of no other test write into its file.

use super::*;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use vtop_meta::{
    Attribution, CommandActor, MetaLogConfig, MetaLogEntry, MetaLogPayload, MetaStorage,
    MetaStorageConfig, TlsMaterial,
};
use vtop_observe::audit::{read_record, Action, AuditEvent, Outcome, ReadRecord, Stage};

/// Names with a character of two, three and four bytes in front of a URL, and
/// what a record keeps of each.
const NAMES: [(&str, &str); 3] = [
    ("\u{e9}https://u:pw@h.example/p", "\u{e9}https://h.example"),
    ("\u{201c}s3://bucket/key", "\u{201c}s3://bucket"),
    ("\u{1f600}://u:pw@h/p", "\u{1f600}://h"),
];

/// What a test says when the record is there and its name is not: a short
/// record stands in its place.
const NAME: &str = "the record keeps the name, cut to the host";

/// How long one test may take in its process.
const LIMIT: Duration = Duration::from_secs(180);

/// Run `test`, which is the test `name` of this module, in a process of its
/// own, with an audit file of its own.
fn alone<F: std::future::Future<Output = ()>>(name: &str, test: impl FnOnce(AuditFile) -> F) {
    const FILE: &str = "VTOP_TEST_AUDIT_RECORDS_FILE";
    if let Some(path) = std::env::var_os(FILE) {
        let audit = AuditFile(PathBuf::from(path));
        vtop_observe::audit::sink().open_file(&audit.0).unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        return runtime.block_on(test(audit));
    }
    let dir = tempfile::tempdir().unwrap();
    let said = dir.path().join("output");
    let output = std::fs::File::create(&said).unwrap();
    let (_, module) = module_path!().split_once("::").unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg(format!("{module}::{name}"))
        .env(FILE, dir.path().join("audit.jsonl"))
        .stdin(Stdio::null())
        .stdout(output.try_clone().unwrap())
        .stderr(output)
        .spawn()
        .unwrap();
    let until = Instant::now() + LIMIT;
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= until {
            child.kill().unwrap();
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = child.wait().unwrap();
    let said = String::from_utf8_lossy(&std::fs::read(&said).unwrap()).into_owned();
    assert!(
        status.success(),
        "{name}, which has {LIMIT:?}: {status}\n{said}"
    );
    assert!(said.contains("1 passed"), "{name} did not run\n{said}");
}

/// The audit file of this process.
struct AuditFile(PathBuf);

impl AuditFile {
    /// Every record, in the order they were written. A voter can be writing,
    /// so the last line may end inside a character.
    fn records(&self) -> Vec<AuditEvent> {
        String::from_utf8_lossy(&std::fs::read(&self.0).unwrap())
            .lines()
            .filter_map(|line| match read_record(line) {
                ReadRecord::V1(event) => Some(*event),
                _ => None,
            })
            .collect()
    }

    fn records_of(&self, request: Uuid) -> Vec<AuditEvent> {
        let request = request.to_string();
        let mut records = self.records();
        records.retain(|event| event.correlation.request_id.as_deref() == Some(request.as_str()));
        records
    }

    fn gaps(&self) -> Vec<AuditEvent> {
        let mut records = self.records();
        records.retain(|event| event.action == Action::AuditGap);
        records
    }

    /// The applied records voter `id` wrote for `owed`.
    fn applied_by(&self, id: u64, owed: &[Owed]) -> Vec<AuditEvent> {
        let voter = format!("meta-{id}");
        let mut records = self.records();
        records.retain(|event| {
            event.stage == Stage::Applied
                && event.actor.name.as_deref() == Some(voter.as_str())
                && owed.iter().any(|owed| owed.is_in(event))
        });
        records
    }

    /// Voter `id` wrote one record for each of `owed`, the entries from index
    /// `first` on, in the order of the log.
    fn assert_applied_once(&self, id: u64, first: u64, owed: &[Owed], replayed: bool) {
        let records = self.applied_by(id, owed);
        let found: Vec<_> = records
            .iter()
            .map(|record| {
                let index = record.correlation.log_index;
                (index, record.outcome, record.replayed)
            })
            .collect();
        let wanted: Vec<_> = (first..)
            .zip(owed)
            .map(|(index, _)| (Some(index), Outcome::Success, replayed))
            .collect();
        assert_eq!(found, wanted, "the records of voter {id}: {records:?}");
        for (record, owed) in records.iter().zip(owed) {
            assert!(owed.is_in(record), "{owed:?}: {record:?}");
            assert_eq!(name_in(record), owed.kept, "{NAME}: {record:?}");
            let asked_by = record.params.get("requested_by").map(String::as_str);
            assert_eq!(asked_by, owed.asked_by, "{record:?}");
        }
    }
}

fn create_topic(request_id: Uuid, name: &str) -> MetadataCommand {
    MetadataCommand::CreateTopic {
        env: CommandEnvelope {
            request_id,
            issued_at_ms: now_ms(),
        },
        name: name.to_owned(),
        topic_uuid: Uuid::new_v4(),
        root_range_uuid: Uuid::new_v4(),
    }
}

fn name_in(event: &AuditEvent) -> Option<&str> {
    event.params.get("name").map(String::as_str)
}

// --- entries whose records are owed -----------------------------------------

/// A committed command whose applied record is not written yet.
#[derive(Debug)]
struct Owed {
    request: Uuid,
    command: MetadataCommand,
    /// The topic's name in the record, or `None` in a short one.
    kept: Option<&'static str>,
    /// Who asked, as the record says it, or `None` when the entry does not.
    asked_by: Option<&'static str>,
}

impl Owed {
    fn topic(name: &str, kept: Option<&'static str>) -> Self {
        let request = Uuid::new_v4();
        Self {
            request,
            command: create_topic(request, name),
            kept,
            asked_by: None,
        }
    }

    /// The same with the name of who asked in the entry, as a leader writes an
    /// operator's command from feature level 9 on.
    fn attributed(mut self) -> Self {
        self.command = MetadataCommand::Attributed {
            attribution: Attribution {
                actor: CommandActor::Named("ops".to_owned()),
                peer: None,
                vouched_by: 1,
                recorded_at_ms: now_ms(),
            },
            subject: Box::new(self.command),
        };
        self.asked_by = Some("certificate:ops");
        self
    }

    fn is_in(&self, event: &AuditEvent) -> bool {
        event.correlation.request_id.as_deref() == Some(self.request.to_string().as_str())
    }
}

/// [`NAMES`] and one more, whose entry says who asked, with a plain one before
/// and after them.
///
/// The level is not raised for that one: a voter reads, applies and records such
/// an entry without looking at the level.
fn owed() -> Vec<Owed> {
    let mut owed: Vec<_> = [("before", "before")]
        .into_iter()
        .chain(NAMES)
        .map(|(name, kept)| Owed::topic(name, Some(kept)))
        .collect();
    let named = Owed::topic("\u{e9}s3://bucket/key", Some("\u{e9}s3://bucket"));
    owed.push(named.attributed());
    owed.push(Owed::topic("after", Some("after")));
    owed
}

/// Append and apply `owed` in the store of the stopped `voter`. Gives the store
/// and the index of the first entry.
///
/// The store knows nothing of audit records, so this is much like a voter that
/// ended after it saved how far it applied and before it wrote the records. A
/// real one can differ:
///
/// - The saved frontier of the records can be lower. This voter stopped in
///   order and had saved it; one that did not writes older records again too.
/// - The entries can be of a later term than the entry before them. Here they
///   have the term of the last one applied.
/// - The log can hold later entries that are not applied yet. Here it ends with
///   the last of `owed`.
fn owe(voter: &Voter, config: MetaStorageConfig, owed: &[Owed]) -> (MetaStorage, u64) {
    let dir = voter._dir.path();
    let mut storage = MetaStorage::open_with(&Env::real(), dir, CLUSTER, config).unwrap();
    let (applied, term) = (storage.last_applied(), storage.last_applied_term());
    assert_eq!(storage.log().last_index(), Some(applied));
    let entries: Vec<_> = (applied + 1..)
        .zip(owed)
        .map(|(index, owed)| MetaLogEntry {
            term,
            index,
            payload: MetaLogPayload::Normal(owed.command.clone()),
        })
        .collect();
    storage.append(&entries).unwrap();
    let last = applied + entries.len() as u64;
    let answers = storage.apply_through(last).unwrap();
    assert!(
        answers
            .iter()
            .all(|answer| matches!(answer, MetadataResponse::TopicCreated { .. })),
        "{answers:?}"
    );
    assert_eq!(storage.last_applied(), last);
    (storage, applied + 1)
}

/// Stop `voter` in order, as a signal does.
async fn stop(voter: &mut Voter) {
    let process = voter.process.as_ref().expect("a started voter");
    process.shutdown.send(true).unwrap();
    let ended = voter.ended(PATIENCE).await;
    assert!(
        matches!(&ended, Some(Ended::Returned(Ok(())))),
        "precondition: voter {} stops in order: {ended:?}",
        voter.id
    );
}

/// Start `voter` and wait until it answers.
async fn start(voter: &mut Voter) {
    voter.start();
    let until = Instant::now() + PATIENCE;
    while voter.status().await.is_none() {
        assert!(
            voter.running() && Instant::now() < until,
            "voter {} does not start",
            voter.id
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn assert_takes_a_write(cluster: &Cluster) {
    let answer = cluster.propose(some_write()).await;
    assert!(matches!(answer, MetadataResponse::Ack { .. }), "{answer:?}");
}

// --- the tests --------------------------------------------------------------

#[test]
fn a_topic_with_such_a_name_is_created_and_recorded() {
    alone("a_topic_with_such_a_name_is_created_and_recorded", create);
}

async fn create(audit: AuditFile) {
    let cluster = Cluster::start(1).await;
    for (name, kept) in NAMES {
        let request = Uuid::new_v4();
        let answer = cluster.propose(create_topic(request, name)).await;
        assert!(
            matches!(answer, MetadataResponse::TopicCreated { .. }),
            "{name:?}: {answer:?}"
        );
        let records = audit.records_of(request);
        for stage in [Stage::Applied, Stage::Edge] {
            let of_stage: Vec<_> = records.iter().filter(|r| r.stage == stage).collect();
            assert!(!of_stage.is_empty(), "{name:?}, {stage:?}: {records:?}");
            assert!(
                of_stage.iter().all(|r| name_in(r) == Some(kept)),
                "{NAME}: {records:?}"
            );
            // `propose` asks again after 2 s, and an attempt that got no
            // answer has a record that says so: of the endpoint's, one is
            // enough.
            let succeeded = |r: &&&AuditEvent| r.outcome == Outcome::Success;
            let wanted = match stage {
                Stage::Applied => of_stage.len(),
                _ => 1,
            };
            assert!(
                of_stage.iter().filter(succeeded).count() >= wanted,
                "{name:?}, {stage:?}: {records:?}"
            );
        }
    }
}

/// A voter that ended after it applied its entries and before it wrote their
/// audit records starts, writes each once, in the order of the log, and serves.
/// Its next start writes none of them again.
#[test]
fn a_voter_starts_with_records_it_still_owes_and_writes_each_once() {
    alone(
        "a_voter_starts_with_records_it_still_owes_and_writes_each_once",
        restart,
    );
}

async fn restart(audit: AuditFile) {
    let mut cluster = Cluster::start(1).await;
    stop(&mut cluster.voters[0]).await;
    let owed = owed();
    let (storage, first) = owe(&cluster.voters[0], MetaStorageConfig::default(), &owed);
    let last = storage.last_applied();
    drop(storage);
    assert!(audit.applied_by(1, &owed).is_empty());

    start(&mut cluster.voters[0]).await;
    audit.assert_applied_once(1, first, &owed, true);
    assert_takes_a_write(&cluster).await;

    stop(&mut cluster.voters[0]).await;
    let dir = cluster.voters[0]._dir.path();
    let storage = MetaStorage::open_in(&Env::real(), dir, CLUSTER).unwrap();
    let audited = storage.audited_frontier();
    assert!(audited >= Some(last), "{audited:?}, and {last} is applied");
    drop(storage);

    start(&mut cluster.voters[0]).await;
    assert_takes_a_write(&cluster).await;
    audit.assert_applied_once(1, first, &owed, true);
    assert!(audit.gaps().is_empty());
}

/// Two of three voters applied entries and owe their records, and the third
/// never had the entries. The two form a majority again, and the third gets the
/// entries from them and writes its own records.
#[test]
fn a_majority_that_owes_such_records_comes_back_and_the_third_voter_follows() {
    alone(
        "a_majority_that_owes_such_records_comes_back_and_the_third_voter_follows",
        majority,
    );
}

async fn majority(audit: AuditFile) {
    let mut cluster = Cluster::start(3).await;
    // Raft lets a voter that led go on as the leader of its term when it
    // starts, so the leader is one of the two that hold the entries.
    let leader = cluster.leader(None).await;
    let (follower, third) = ((leader + 1) % 3, (leader + 2) % 3);
    let until = Instant::now() + PATIENCE;
    loop {
        let mut applied = Vec::new();
        for voter in &cluster.voters {
            applied.push(voter.status().await.and_then(|status| status.last_applied));
        }
        if applied[0].is_some() && applied.iter().all(|one| *one == applied[0]) {
            break;
        }
        assert!(
            Instant::now() < until,
            "the voters differ in what they applied: {applied:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The leader last: nobody can take its place, so no log grows.
    for voter in [third, follower, leader] {
        stop(&mut cluster.voters[voter]).await;
    }
    let owed = owed();
    let mut firsts = Vec::new();
    for voter in [leader, follower] {
        let (_, first) = owe(&cluster.voters[voter], MetaStorageConfig::default(), &owed);
        firsts.push(first);
    }
    let first = firsts[0];
    assert_eq!(firsts, [first, first], "precondition: one log");
    let ids = [leader, follower, third].map(|voter| cluster.voters[voter].id);

    start(&mut cluster.voters[follower]).await;
    audit.assert_applied_once(ids[1], first, &owed, true);
    let state = cluster.voters[follower].state().await;
    assert!(!state.contains("Leader"), "alone, and {state}");

    start(&mut cluster.voters[leader]).await;
    audit.assert_applied_once(ids[0], first, &owed, true);
    cluster.leader(None).await;
    assert_takes_a_write(&cluster).await;

    start(&mut cluster.voters[third]).await;
    let until = Instant::now() + PATIENCE;
    while audit.applied_by(ids[2], &owed).len() < owed.len() {
        assert!(
            cluster.voters[third].running() && Instant::now() < until,
            "the third voter does not catch up: {}",
            cluster.states().await
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    audit.assert_applied_once(ids[2], first, &owed, false);
    for id in [ids[0], ids[1]] {
        audit.assert_applied_once(id, first, &owed, true);
    }
    assert!(audit.gaps().is_empty());
}

/// A snapshot that covers the entries hides nothing while the log still holds
/// them: their records are written from the log, and no gap is named.
#[test]
fn a_snapshot_over_entries_whose_records_are_owed_names_no_gap() {
    alone(
        "a_snapshot_over_entries_whose_records_are_owed_names_no_gap",
        snapshot,
    );
}

async fn snapshot(audit: AuditFile) {
    let mut cluster = Cluster::start(1).await;
    stop(&mut cluster.voters[0]).await;
    let owed = owed();
    let (mut storage, first) = owe(&cluster.voters[0], MetaStorageConfig::default(), &owed);
    let covered = storage.write_snapshot().unwrap().last_index;
    assert_eq!(covered, storage.last_applied());
    drop(storage);

    start(&mut cluster.voters[0]).await;
    audit.assert_applied_once(1, first, &owed, true);
    assert!(audit.gaps().is_empty());
    assert_takes_a_write(&cluster).await;
}

/// Entries purged before their records were written: one gap names them, the
/// entries the log still holds get their records, and the voter serves.
#[test]
fn entries_purged_before_their_records_are_named_by_one_gap() {
    alone(
        "entries_purged_before_their_records_are_named_by_one_gap",
        purge,
    );
}

async fn purge(audit: AuditFile) {
    let mut cluster = Cluster::start(1).await;
    stop(&mut cluster.voters[0]).await;
    let owed = owed();
    // A purge removes whole chunks of the log, so they are small here.
    let chunks = MetaStorageConfig {
        log: MetaLogConfig {
            max_chunk_bytes: 256,
        },
    };
    let (mut storage, first) = owe(&cluster.voters[0], chunks, &owed);
    let (last, term) = (storage.last_applied(), storage.last_applied_term());
    storage.write_snapshot().unwrap();
    // In the order the voter does it.
    storage.save_purged(term, first + 2).unwrap();
    storage.purge_upto(first + 2).unwrap();
    let left = storage.log().first_index().unwrap();
    drop(storage);
    assert!(
        first < left && left <= last,
        "precondition: the log begins at {left}, among the entries {first} to {last}"
    );

    start(&mut cluster.voters[0]).await;
    assert_takes_a_write(&cluster).await;
    let gaps = audit.gaps();
    assert_eq!(gaps.len(), 1, "{gaps:?}");
    let named = |param: &str| gaps[0].params.get(param).cloned();
    assert_eq!(named("from_index"), Some(first.to_string()));
    assert_eq!(named("through_index"), Some((left - 1).to_string()));
    let (gone, held) = owed.split_at((left - first) as usize);
    assert!(audit.applied_by(1, gone).is_empty());
    audit.assert_applied_once(1, left, held, true);
}

/// A node that is a metadata voter and a data node in one process, where the
/// voter still owes such records: `/readyz` turns green, which takes both
/// roles.
#[test]
fn a_node_with_both_roles_gets_ready_while_its_voter_owes_such_records() {
    alone(
        "a_node_with_both_roles_gets_ready_while_its_voter_owes_such_records",
        both_roles,
    );
}

async fn both_roles(audit: AuditFile) {
    let mut cluster = Cluster::start(1).await;
    stop(&mut cluster.voters[0]).await;
    let owed = owed();
    let (storage, first) = owe(&cluster.voters[0], MetaStorageConfig::default(), &owed);
    drop(storage);

    let range = tempfile::tempdir().unwrap();
    let (native, metrics) = (free_address(), free_address());
    let voter: String = cluster.voters[0]
        .yaml
        .lines()
        .map(|line| format!("  {line}\n"))
        .collect();
    let yaml = format!(
        "meta:\n{voter}\
         data:\n  role: standalone\n  node_uuid: {NODE_A}\n  cluster_id: {CLUSTER}\n  \
         data_dir: \"{}\"\n  fencing_epoch: 1\n  \
         range: {{ topic: telemetry, topic_epoch: 1, range_id: {RANGE}, range_generation: 0 }}\n  \
         segment_id: {}\n  native_listen: \"{native}\"\n  native_transport: plaintext\n  \
         replica_transport: plaintext\n  principal_id: {NODE_B}\n\
         observability: {{ listen: \"{metrics}\" }}\n",
        range.path().display(),
        Uuid::from_u128(0xD1),
    );
    let config = serde_yaml::from_str(&yaml).unwrap();
    let (shutdown, stopping) = watch::channel(false);
    let mut node = std::pin::pin!(crate::colocated::run(config, stopping));
    let ready = async {
        let until = Instant::now() + PATIENCE;
        loop {
            let answer = readyz(metrics).await.unwrap_or_else(|e| e.to_string());
            if answer.starts_with("HTTP/1.1 200") {
                break;
            }
            assert!(Instant::now() < until, "/readyz: {answer}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_takes_a_write(&cluster).await;
    };
    tokio::select! {
        ended = &mut node => panic!("the node ends: {ended:?}"),
        () = ready => {}
    }
    audit.assert_applied_once(1, first, &owed, true);
    shutdown.send(true).unwrap();
    node.await.unwrap();
}

/// What `/readyz` at `metrics` answers.
async fn readyz(metrics: SocketAddr) -> io::Result<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let ask = async {
        let mut stream = tokio::net::TcpStream::connect(metrics).await?;
        stream
            .write_all(b"GET /readyz HTTP/1.1\r\nHost: node\r\nConnection: close\r\n\r\n")
            .await?;
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await?;
        Ok::<_, io::Error>(answer)
    };
    tokio::time::timeout(Duration::from_secs(2), ask)
        .await
        .unwrap_or_else(|late| Err(late.into()))
}

// --- a record that cannot be built ------------------------------------------

/// A topic's name that ends the building of a record under [`Choking`].
const UNBUILDABLE: &str = "no-record-holds-this";

/// Part of the reason a short record gives.
const SHORT: &str = "could not be built";

/// A log layer that panics on an audit record with [`UNBUILDABLE`] in it. The
/// record's line is written inside the node's auditor, so to the voter this is
/// an auditor that panics on the record.
struct Choking;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Choking {
    fn enabled(
        &self,
        line: &tracing::Metadata<'_>,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        line.target() == vtop_observe::audit::TARGET
    }

    fn on_event(&self, line: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Fields;
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                let value = format!("{value:?}");
                assert!(!value.contains(UNBUILDABLE), "no record for this name");
            }
        }
        line.record(&mut Fields);
    }
}

/// Let this process's records choke, and give what reads the counter of the
/// records the log did not get. To be called before the first voter starts: the
/// first counters a process installs are the ones it counts on.
fn choke() -> impl Fn() -> u64 {
    use tracing_subscriber::layer::SubscriberExt;
    let layers = tracing_subscriber::registry().with(Choking);
    tracing::subscriber::set_global_default(layers).unwrap();
    let registry = vtop_surface::Registry::new();
    vtop_observe::audit::register_counters(&registry).unwrap();
    move || {
        let mut text = Vec::new();
        let encoder = prometheus::TextEncoder::new();
        prometheus::Encoder::encode(&encoder, &registry.gather(), &mut text).unwrap();
        String::from_utf8(text)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("audit_write_failures_total{sink=\"log\"} "))
            .map_or(0, |count| count.parse().unwrap())
    }
}

/// A record that cannot be built is counted, a short one takes its place, and
/// the command is answered.
#[test]
fn a_record_that_cannot_be_built_is_counted_and_the_command_is_answered() {
    alone(
        "a_record_that_cannot_be_built_is_counted_and_the_command_is_answered",
        unbuildable,
    );
}

async fn unbuildable(audit: AuditFile) {
    let unbuilt = choke();
    let cluster = Cluster::start(1).await;
    assert_eq!(unbuilt(), 0);
    let request = Uuid::new_v4();
    // Asked once, so there is one record of each stage.
    let client = cluster.client();
    let asked = client.propose(create_topic(request, UNBUILDABLE));
    let answer = tokio::time::timeout(PATIENCE, asked)
        .await
        .expect("an answer in time")
        .expect("an answer")
        .response;
    assert!(
        matches!(answer, MetadataResponse::TopicCreated { .. }),
        "{answer:?}"
    );
    let records = audit.records_of(request);
    let stages: Vec<_> = records.iter().map(|record| record.stage).collect();
    assert_eq!(stages, [Stage::Applied, Stage::Edge], "{records:?}");
    for record in &records {
        assert_eq!(record.action, Action::ClusterCreateTopic);
        assert_eq!(record.outcome, Outcome::Success);
        assert_eq!(name_in(record), None);
        let reason = record.reason.as_deref().unwrap_or_default();
        assert!(reason.contains(SHORT), "{record:?}");
    }
    assert_eq!(unbuilt(), 2, "one for each record");
    assert_takes_a_write(&cluster).await;
    assert_eq!(unbuilt(), 2);
}

/// The same for a record the voter owes when it starts.
#[test]
fn a_voter_starts_when_a_record_it_owes_cannot_be_built() {
    alone(
        "a_voter_starts_when_a_record_it_owes_cannot_be_built",
        owed_unbuildable,
    );
}

async fn owed_unbuildable(audit: AuditFile) {
    let unbuilt = choke();
    let mut cluster = Cluster::start(1).await;
    stop(&mut cluster.voters[0]).await;
    let owed = [
        Owed::topic("before", Some("before")),
        Owed::topic(UNBUILDABLE, None),
        Owed::topic("after", Some("after")),
    ];
    let (storage, first) = owe(&cluster.voters[0], MetaStorageConfig::default(), &owed);
    drop(storage);
    assert_eq!(unbuilt(), 0);

    start(&mut cluster.voters[0]).await;
    audit.assert_applied_once(1, first, &owed, true);
    assert_eq!(unbuilt(), 1);
    assert_takes_a_write(&cluster).await;
}

// --- a command that is refused ----------------------------------------------

/// A self-signed certificate for `cn`, valid for `localhost`, and its key, in
/// `dir`.
fn certificate(dir: &Path, cn: &str) -> (PathBuf, PathBuf) {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    params.distinguished_name = rcgen::DistinguishedName::new();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, cn);
    let paths = (
        dir.join(format!("{cn}.pem")),
        dir.join(format!("{cn}-key.pem")),
    );
    std::fs::write(&paths.0, params.self_signed(&key).unwrap().pem()).unwrap();
    std::fs::write(&paths.1, key.serialize_pem()).unwrap();
    // Owner-only, as a node requires of every TLS private key (#732).
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&paths.1, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    paths
}

/// A command that is refused leaves its record, and the one who asked is told.
#[test]
fn a_refused_command_with_such_a_name_is_answered_and_recorded() {
    alone(
        "a_refused_command_with_such_a_name_is_answered_and_recorded",
        refuse,
    );
}

async fn refuse(audit: AuditFile) {
    let dir = tempfile::tempdir().unwrap();
    let (server, server_key) = certificate(dir.path(), "1");
    let (caller, caller_key) = certificate(dir.path(), "somebody");
    let (peer, admin) = (free_address(), free_address());
    let yaml = format!(
        "node_id: 1\ncluster_id: {CLUSTER}\ndata_dir: \"{}\"\n\
         peer_listen: \"{peer}\"\nadmin_listen: \"{admin}\"\n\
         peer_transport: plaintext\nadmin_transport: tls\nadmin_authorization: {{}}\n\
         tls: {{ ca: \"{}\", cert: \"{}\", key: \"{}\" }}\n",
        dir.path().join("data").display(),
        caller.display(),
        server.display(),
        server_key.display(),
    );
    let client = AdminClient::new(
        TlsMaterial::from_pem_files(&caller, caller_key, &server).unwrap(),
        admin,
        "localhost",
    )
    .unwrap();
    let mut voter = Voter {
        id: 1,
        yaml,
        admin,
        disk: Arc::default(),
        gate: vtop_observe::ReadinessGate::default(),
        process: None,
        _dir: dir,
    };
    voter.start();
    let until = Instant::now() + PATIENCE;
    while within(client.status()).await.is_none() {
        assert!(
            voter.running() && Instant::now() < until,
            "the voter does not start"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for (name, kept) in NAMES {
        let request = Uuid::new_v4();
        let asked = client.propose(create_topic(request, name));
        let answer = tokio::time::timeout(PATIENCE, asked)
            .await
            .expect("an answer")
            .expect_err("a refusal")
            .to_string();
        assert!(answer.contains("is not a configured operator"), "{answer}");
        let records = audit.records_of(request);
        assert_eq!(records.len(), 1, "{name:?}: {records:?}");
        assert_eq!(records[0].stage, Stage::Edge);
        assert_eq!(records[0].outcome, Outcome::Refused);
        assert_eq!(records[0].actor.name.as_deref(), Some("somebody"));
        assert_eq!(name_in(&records[0]), Some(kept), "{NAME}: {records:?}");
    }
}

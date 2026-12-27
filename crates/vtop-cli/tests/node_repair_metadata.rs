//! `vtopctl node repair --meta-config`: a copy is refused when its source is
//! not what metadata records for the range (#727). The real binary, against a
//! leader on the mTLS replica plane and a metadata stand-in.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use uuid::Uuid;
use vtop_broker::fencing_epochs::FencingEpochJournal;
use vtop_broker::replication::{
    LeaderSegmentTransferHandler, ReplicaPeerHandler, ReplicaPeerServer, ReplicaTlsMaterial,
};
use vtop_broker::{LocalBroker, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::{KeyRange, RangeLineage, SegmentConfig, SegmentDescriptor, SegmentSet};
use vtop_meta::transport::{
    AdminLeaseView, AdminMembershipResponse, AdminReadRangeTransitionsRequest,
    AdminReadRangeTransitionsResponse, AdminReadSegmentPlacementRequest,
    AdminReadSegmentPlacementResponse, AdminTransitionView, TransportError, TransportResult,
};
use vtop_meta::{GrantKind, PromotionOutcome, TransitionOutcome};
use vtop_protocol::{
    Durability, ErrorCode, FetchSegmentChunkRequest, FetchSegmentChunkResponse, Message,
    ProduceRecord, ProduceRequest, RangeIdentity, ReplicaEpochStart, Role, SealTailResponse,
    SealedSegmentEntry, WireFrame,
};

const LEADER: Uuid = Uuid::from_u128(0xA1);
const OTHER: Uuid = Uuid::from_u128(0xA2);
const REPAIRED: Uuid = Uuid::from_u128(0xA9);
const TOPIC: Uuid = Uuid::from_u128(0x70);
const EPOCH: u64 = 18;
const RECORDS: u64 = 12;

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

/// A leader at [`EPOCH`] whose log holds [`RECORDS`] records.
fn leader(dir: &Path) -> Arc<LocalBroker> {
    let range = range();
    let descriptor = SegmentDescriptor {
        segment_id: Uuid::from_u128(0xD1),
        topic: range.topic.clone(),
        topic_epoch: range.topic_epoch,
        lineage: RangeLineage {
            range_id: range.range_id,
            generation: range.range_generation,
            key_range: KeyRange::full(),
            parents: Vec::new(),
        },
        base_offset: 0,
    };
    let set =
        SegmentSet::create_in(&Env::real(), dir, descriptor, SegmentConfig::default()).unwrap();
    let epochs = ProducerEpochJournal::open(dir.join("epochs")).unwrap();
    let broker = LocalBroker::new(set, epochs, range.clone(), EPOCH).unwrap();
    for sequence in 0..RECORDS {
        let response = broker.handle(
            Role::Producer,
            WireFrame {
                request_id: sequence + 1,
                stream_id: 1,
                message: Message::ProduceRequest(ProduceRequest {
                    range: range.clone(),
                    fencing_epoch: EPOCH,
                    producer_id: Uuid::from_u128(0xB1),
                    producer_epoch: 1,
                    first_sequence: sequence,
                    durability: Durability::LocalFsync,
                    records: vec![ProduceRecord {
                        timestamp_millis: 1_000,
                        key: b"k".to_vec(),
                        value: b"v".to_vec(),
                    }],
                }),
            },
        );
        assert!(
            matches!(response.message, Message::ProduceResponse(_)),
            "{response:?}"
        );
    }
    Arc::new(broker)
}

/// The leader's transfer plane, with the epoch history a case gives it.
struct Source {
    inner: LeaderSegmentTransferHandler,
    history: Vec<ReplicaEpochStart>,
}

impl ReplicaPeerHandler for Source {
    fn node_id(&self) -> Uuid {
        LEADER
    }
    fn apply_append(
        &self,
        peer: Option<Uuid>,
        request: &vtop_protocol::ReplicaAppendRequest,
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (ErrorCode, String)> {
        self.inner.apply_append(peer, request)
    }
    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[vtop_protocol::ReplicaAppendRequest],
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (ErrorCode, String)> {
        self.inner.apply_append_batch(peer, requests)
    }
    fn observe_hwm(
        &self,
        peer: Option<Uuid>,
        update: &vtop_protocol::CommittedHwmUpdate,
    ) -> Result<(), (ErrorCode, String)> {
        self.inner.observe_hwm(peer, update)
    }
    fn status(
        &self,
        range: &RangeIdentity,
    ) -> Result<vtop_protocol::ReplicaStatusResponse, (ErrorCode, String)> {
        self.inner.status(range)
    }
    fn epoch_history(
        &self,
        _range: &RangeIdentity,
    ) -> Result<Vec<ReplicaEpochStart>, (ErrorCode, String)> {
        Ok(self.history.clone())
    }
    fn list_sealed_segments(
        &self,
        peer: Uuid,
        range: &RangeIdentity,
        fencing_epoch: u64,
    ) -> Result<Vec<SealedSegmentEntry>, (ErrorCode, String)> {
        self.inner.list_sealed_segments(peer, range, fencing_epoch)
    }
    fn fetch_segment_chunk(
        &self,
        peer: Uuid,
        request: &FetchSegmentChunkRequest,
    ) -> Result<FetchSegmentChunkResponse, (ErrorCode, String)> {
        self.inner.fetch_segment_chunk(peer, request)
    }
    fn seal_tail(
        &self,
        peer: Uuid,
        range: &RangeIdentity,
        fencing_epoch: u64,
    ) -> Result<SealTailResponse, (ErrorCode, String)> {
        self.inner.seal_tail(peer, range, fencing_epoch)
    }
}

/// What becomes of a read.
#[derive(Clone, Copy)]
enum Fault {
    No,
    /// The next one fails, as while a leader is being elected.
    Once,
    Always,
    /// The endpoint takes the request and never answers.
    Stalls,
    /// The node is from before the read of the range's epochs.
    Predates,
}

/// The range's lease and epochs as metadata records them.
struct Metadata {
    /// Only the second check reads the epochs, so this fault is only there.
    epochs: Mutex<Fault>,
    /// And this one is met by the first check before it.
    lease: Mutex<Fault>,
    /// The leader each lease read names, if one, and the range's epoch; the
    /// last entry from then on.
    holders: Vec<(Option<Uuid>, u64)>,
    lease_reads: AtomicUsize,
    chain: Vec<AdminTransitionView>,
}

async fn meet(fault: &Mutex<Fault>) -> TransportResult<()> {
    let met = {
        let mut fault = fault.lock().unwrap();
        let met = *fault;
        if matches!(met, Fault::Once) {
            *fault = Fault::No;
        }
        met
    };
    match met {
        Fault::No => Ok(()),
        Fault::Once | Fault::Always => Err(TransportError::Protocol("no quorum".into())),
        Fault::Stalls => std::future::pending().await,
        Fault::Predates => Err(TransportError::UnexpectedKind(
            vtop_meta::transport::wire::KIND_ADMIN_READ_RANGE_TRANSITIONS_REQ,
        )),
    }
}

fn unused() -> TransportError {
    TransportError::Protocol("not served by this fake".into())
}

#[async_trait::async_trait]
impl vtop_meta::AdminHandler for Metadata {
    async fn status(&self) -> TransportResult<vtop_meta::AdminStatusResponse> {
        Ok(vtop_meta::transport::stub_status(vtop_meta::MetaNodeId(1)))
    }
    async fn propose(
        &self,
        _: vtop_meta::MetadataCommand,
    ) -> TransportResult<vtop_meta::AdminProposeResponse> {
        Err(unused())
    }
    async fn init(&self, _: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
        Err(unused())
    }
    async fn add_learner(&self, _: u64) -> TransportResult<AdminMembershipResponse> {
        Err(unused())
    }
    async fn change_membership(
        &self,
        _: Vec<u64>,
        _: bool,
    ) -> TransportResult<AdminMembershipResponse> {
        Err(unused())
    }
    async fn read_segment_placement(
        &self,
        _: AdminReadSegmentPlacementRequest,
    ) -> TransportResult<AdminReadSegmentPlacementResponse> {
        Err(unused())
    }
    async fn read_range_lease(
        &self,
        request: vtop_meta::AdminReadRangeLeaseRequest,
    ) -> TransportResult<vtop_meta::AdminReadRangeLeaseResponse> {
        assert_eq!(
            (request.topic_uuid, request.range_uuid),
            (TOPIC, range().range_id)
        );
        meet(&self.lease).await?;
        let read = self.lease_reads.fetch_add(1, Ordering::SeqCst);
        let (holder, fencing_epoch) = self.holders[read.min(self.holders.len() - 1)];
        Ok(vtop_meta::AdminReadRangeLeaseResponse {
            found: true,
            range_generation: 1,
            fencing_epoch,
            lease: holder.map(|holder_node_uuid| AdminLeaseView {
                holder_node_uuid,
                fencing_epoch,
                expires_at_ms: None,
            }),
            read_at_applied_index: 5,
        })
    }
    async fn read_range_transitions(
        &self,
        request: AdminReadRangeTransitionsRequest,
    ) -> TransportResult<AdminReadRangeTransitionsResponse> {
        meet(&self.epochs).await?;
        Ok(AdminReadRangeTransitionsResponse {
            found: true,
            transitions: self
                .chain
                .iter()
                .filter(|view| view.epoch_to >= request.from_epoch)
                .cloned()
                .collect(),
            read_at_applied_index: 5,
        })
    }
}

/// A chain in which epochs 2 to 16 were never led and are one record: the
/// first leader's, the run, another node's at `other`, and the source's at
/// `boundary`.
fn chain(other: u64, boundary: u64) -> Vec<AdminTransitionView> {
    let led = |boundary_offset: u64| TransitionOutcome::Reported {
        outcome: PromotionOutcome::Established {
            boundary_offset: Some(boundary_offset),
            sealed_prefix_end: None,
            quorum: Vec::new(),
            votes: 2,
            required: 2,
            attestation: None,
        },
        reported_at_ms: 1,
        reported_apply_index: 1,
    };
    [
        (0, 1, LEADER, led(0)),
        (1, 16, OTHER, TransitionOutcome::Pending),
        (16, 17, OTHER, led(other)),
        (17, EPOCH, LEADER, led(boundary)),
    ]
    .into_iter()
    .map(
        |(epoch_from, epoch_to, holder_to, outcome)| AdminTransitionView {
            epoch_from,
            epoch_to,
            holder_from: None,
            holder_to,
            grant: GrantKind::Election,
            granted_at_ms: 1,
            granted_apply_index: 1,
            outcome,
            mac: None,
        },
    )
    .collect()
}

struct Case {
    holders: Vec<(Option<Uuid>, u64)>,
    chain: Vec<AdminTransitionView>,
    history: Vec<(u64, u64)>,
}

impl Default for Case {
    /// A source that is what metadata records.
    fn default() -> Self {
        Self {
            holders: vec![(Some(LEADER), EPOCH)],
            chain: chain(4, 8),
            history: vec![(1, 0), (9, 3), (17, 4), (EPOCH, 8)],
        }
    }
}

/// One run of the command.
struct Ran {
    code: Option<i32>,
    stderr: String,
    /// `checked_against_metadata` of its audit record.
    checked: String,
    /// And how that says it ended.
    outcome: String,
}

/// The leader and metadata a repair talks to, and the directory it fills.
struct Cluster {
    dir: tempfile::TempDir,
    metadata: Arc<Metadata>,
    serving: [tokio::task::JoinHandle<()>; 2],
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for task in &self.serving {
            task.abort();
        }
    }
}

fn pem_for(dir: &Path, node: Uuid) {
    let key = rcgen::KeyPair::generate().unwrap();
    let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    params.distinguished_name = rcgen::DistinguishedName::new();
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, node.to_string());
    let cert = params.self_signed(&key).unwrap();
    std::fs::write(dir.join(format!("{node}.pem")), cert.pem()).unwrap();
    std::fs::write(dir.join(format!("{node}.key")), key.serialize_pem()).unwrap();
}

impl Cluster {
    async fn start(case: Case) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: String| dir.path().join(name);
        pem_for(dir.path(), LEADER);
        pem_for(dir.path(), REPAIRED);
        let material = vtop_meta::TlsMaterial::from_pem_files(
            path(format!("{LEADER}.pem")),
            path(format!("{LEADER}.key")),
            path(format!("{REPAIRED}.pem")),
        )
        .unwrap();

        let log = path("leader".to_owned());
        std::fs::create_dir(&log).unwrap();
        let source = Source {
            inner: LeaderSegmentTransferHandler::new(leader(&log)),
            history: case
                .history
                .iter()
                .map(|&(epoch, start_offset)| ReplicaEpochStart {
                    epoch,
                    start_offset,
                })
                .collect(),
        };
        let replica = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let replica_addr = replica.local_addr().unwrap();
        let server = ReplicaPeerServer::new(
            ReplicaTlsMaterial {
                certificate_chain: material.certificate_chain,
                private_key: material.private_key,
                trust_roots: material.trust_roots,
            },
            LEADER,
            Arc::new(source),
        )
        .unwrap();
        let serving = tokio::spawn(async move {
            let (_stop, stopped) = tokio::sync::oneshot::channel();
            let _ = server.serve(replica, stopped).await;
        });

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let metadata_addr = listener.local_addr().unwrap();
        let metadata = Arc::new(Metadata {
            epochs: Mutex::new(Fault::No),
            lease: Mutex::new(Fault::No),
            holders: case.holders,
            lease_reads: AtomicUsize::new(0),
            chain: case.chain,
        });
        let admin = vtop_meta::AdminServer::plaintext(
            Arc::clone(&metadata) as Arc<dyn vtop_meta::AdminHandler>,
            vtop_meta::transport::AdminAuthorizer::permissive(),
        )
        .unwrap();
        let answering = tokio::spawn(async move {
            let _ = admin.serve(listener).await;
        });

        let range = range();
        std::fs::write(
            path("node-client.yaml".to_owned()),
            format!(
                "range: {{ topic: {}, topic_epoch: 1, range_id: {}, range_generation: 0 }}\n\
                 ca_cert: {ca}\n\
                 client_cert: {cert}\n\
                 client_key: {key}\n\
                 replicas:\n\
                 \x20 - {{ node_uuid: {LEADER}, addr: \"{replica_addr}\", server_name: localhost, role: leader }}\n",
                range.topic,
                range.range_id,
                ca = path(format!("{LEADER}.pem")).display(),
                cert = path(format!("{REPAIRED}.pem")).display(),
                key = path(format!("{REPAIRED}.key")).display(),
            ),
        )
        .unwrap();
        std::fs::write(
            path("meta-client.yaml".to_owned()),
            format!("endpoint: \"{metadata_addr}\"\ntransport: plaintext\n"),
        )
        .unwrap();
        Self {
            dir,
            metadata,
            serving: [serving, answering],
        }
    }

    /// Run `vtopctl node repair --from LEADER --fencing-epoch EPOCH --seal-tail`.
    /// The time is short where a check is to run out of it.
    async fn repair(&self, timeout_seconds: u64) -> Ran {
        self.repair_printing_to(std::process::Stdio::piped(), timeout_seconds)
            .await
    }

    async fn repair_printing_to(&self, stdout: std::process::Stdio, timeout_seconds: u64) -> Ran {
        let audit = self.dir.path().join("audit.jsonl");
        let output = tokio::process::Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")))
            .args(["node", "repair", "--seal-tail"])
            .arg("--config")
            .arg(self.dir.path().join("node-client.yaml"))
            .arg("--meta-config")
            .arg(self.dir.path().join("meta-client.yaml"))
            .args(["--topic", &TOPIC.to_string()])
            .args(["--from", &LEADER.to_string()])
            .args(["--fencing-epoch", &EPOCH.to_string()])
            .args(["--timeout-seconds", &timeout_seconds.to_string()])
            .arg("--into")
            .arg(self.destination())
            .env("VTOP_AUDIT_LOG", &audit)
            .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
            .stdin(std::process::Stdio::null())
            .stdout(stdout)
            .stderr(std::process::Stdio::piped())
            // Not `output()`: tokio's puts a pipe in the place of `stdout`.
            .spawn()
            .expect("run vtopctl")
            .wait_with_output()
            .await
            .expect("wait for vtopctl");
        let records = std::fs::read_to_string(audit).unwrap();
        let record: serde_json::Value =
            serde_json::from_str(records.lines().last().unwrap()).unwrap();
        Ran {
            code: output.status.code(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            checked: record["params"]["checked_against_metadata"]
                .as_str()
                .unwrap()
                .to_owned(),
            outcome: record["outcome"].as_str().unwrap().to_owned(),
        }
    }

    /// Whether a data node could start on the destination.
    fn adopted(&self) -> bool {
        std::fs::read_dir(self.destination())
            .into_iter()
            .flatten()
            .any(|entry| entry.unwrap().path().extension() == Some("active".as_ref()))
    }

    fn condemned(&self) -> bool {
        self.destination().join(vtop_log::CONDEMNED_MARKER).exists()
    }

    fn destination(&self) -> std::path::PathBuf {
        self.dir.path().join("rebuilt")
    }
}

/// A data node that found nothing to start on left its lock file there. While it has
/// the directory, nothing is copied. Once it is gone, the file is not in the way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repair_is_refused_into_a_directory_that_a_data_node_has() {
    let cluster = Cluster::start(Case::default()).await;
    let into = cluster.destination();
    std::fs::create_dir(&into).unwrap();
    let node = vtop_meta::directory_lock::RANGE.take(&into);
    let node = node.await.unwrap().expect("a lock");
    let ran = cluster.repair(30).await;
    assert_eq!(ran.code, Some(1), "{}", ran.stderr);
    let why = "a data node runs on it already";
    assert!(ran.stderr.contains(why), "{}", ran.stderr);
    let files = std::fs::read_dir(&into).unwrap().count();
    assert_eq!(files, 1, "only the lock file");

    // It makes a file and ends while the command waits for it.
    let made = into.join("a-file-of-the-node");
    let ends = async {
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        std::fs::write(&made, "").unwrap();
        drop(node);
    };
    let (ran, ()) = tokio::join!(cluster.repair(30), ends);
    assert_eq!(ran.code, Some(1), "{}", ran.stderr);
    assert!(ran.stderr.contains("is not empty"), "{}", ran.stderr);
    let files = std::fs::read_dir(&into).unwrap().count();
    assert_eq!(files, 2, "nothing of a repair");

    std::fs::remove_file(&made).unwrap();
    let ran = cluster.repair(30).await;
    assert_eq!(ran.code, Some(0), "{}", ran.stderr);
    assert!(cluster.adopted());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_source_that_fits_the_record_is_copied_epochs_of_a_folded_run_included() {
    let cluster = Cluster::start(Case::default()).await;
    let ran = cluster.repair(30).await;
    assert_eq!(ran.code, Some(0), "{}", ran.stderr);
    assert_eq!(ran.checked, "passed");
    assert!(cluster.adopted());
    let journal = FencingEpochJournal::open(cluster.destination().join("fencing-epochs")).unwrap();
    let copied: Vec<(u64, u64)> = journal
        .entries()
        .iter()
        .map(|entry| (entry.epoch, entry.start_offset))
        .collect();
    assert_eq!(copied, Case::default().history);
}

/// The copy is finished and recorded when nobody reads what is printed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repair_whose_output_cannot_be_written_is_finished_and_recorded() {
    let cluster = Cluster::start(Case::default()).await;
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let ran = cluster.repair_printing_to(writer.into(), 30).await;
    assert_eq!(ran.code, Some(1), "{}", ran.stderr);
    assert!(
        ran.stderr.contains("the output could not be written") && !ran.stderr.contains("panicked"),
        "{}",
        ran.stderr
    );
    assert!(cluster.adopted());
    assert_eq!(ran.outcome, "success");
}

/// A leader that was just deposed answers at its old epoch like any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deposed_leader_is_refused_before_anything_is_copied() {
    let cluster = Cluster::start(Case {
        holders: vec![(Some(OTHER), EPOCH + 1)],
        ..Case::default()
    })
    .await;
    let ran = cluster.repair(30).await;
    assert_eq!(ran.code, Some(1), "{}", ran.stderr);
    assert_eq!(ran.checked, "refused");
    assert!(
        ran.stderr.contains(&format!(
            "Repair with --from {OTHER} --fencing-epoch {}",
            EPOCH + 1
        )) && ran.stderr.contains("Nothing was copied"),
        "{}",
        ran.stderr
    );
    assert!(!cluster.destination().exists());
}

/// And one deposed while the copy ran is refused before the copy is finished.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leader_deposed_during_the_copy_leaves_nothing_to_start_on() {
    let cluster = Cluster::start(Case {
        holders: vec![(Some(LEADER), EPOCH), (Some(OTHER), EPOCH + 1)],
        ..Case::default()
    })
    .await;
    let ran = cluster.repair(30).await;
    assert_eq!(ran.code, Some(1), "{}", ran.stderr);
    assert!(
        ran.stderr.contains(&format!("--from {OTHER}"))
            && ran.stderr.contains("no node starts on it"),
        "{}",
        ran.stderr
    );
    assert!(!cluster.adopted());
    // Its segments may not be the next leader's, and a repair into the same
    // directory would keep them.
    assert!(cluster.condemned());
}

/// A leader that stopped in order after it had served the copy was the last
/// one, so the copy is finished. Before the copy nobody leads, so there is
/// nobody to copy from; and another epoch means that somebody led since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lease_released_during_the_copy_does_not_condemn_it() {
    let leads = (Some(LEADER), EPOCH);
    for (holders, code, checked) in [
        (vec![leads, (None, EPOCH)], Some(0), "passed"),
        (vec![(None, EPOCH)], Some(1), "refused"),
        (vec![leads, (None, EPOCH + 1)], Some(1), "refused"),
    ] {
        let copies = holders[0] == leads;
        let cluster = Cluster::start(Case {
            holders,
            ..Case::default()
        })
        .await;
        let ran = cluster.repair(30).await;
        assert_eq!(ran.code, code, "{}", ran.stderr);
        assert_eq!(ran.checked, checked, "{}", ran.stderr);
        assert_eq!(cluster.adopted(), code == Some(0));
        assert_eq!(cluster.condemned(), copies && code == Some(1));
        assert_eq!(cluster.destination().exists(), copies);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_history_or_a_log_that_contradicts_a_recorded_boundary_is_refused() {
    let below = Cluster::start(Case {
        history: vec![(1, 0), (EPOCH, 6)],
        ..Case::default()
    })
    .await;
    let ran = below.repair(30).await;
    assert_eq!(ran.code, Some(1), "{}", ran.stderr);
    assert_eq!(ran.checked, "refused");
    assert!(
        ran.stderr.contains("does not fit what metadata records")
            && ran.stderr.contains("below 8")
            && ran.stderr.contains("docs/operate/lost-replica-disk.md"),
        "{}",
        ran.stderr
    );
    assert!(!below.adopted() && !below.destination().join("fencing-epochs").exists());
    // The verdict stays with the directory.
    let again = below.repair(30).await;
    assert_eq!(again.code, Some(1), "{}", again.stderr);
    assert_eq!(again.checked, "source_only");
    assert!(
        again.stderr.contains("condemned by an earlier repair") && again.stderr.contains("below 8"),
        "{}",
        again.stderr
    );
    assert!(!below.adopted());

    let boundary = RECORDS + 5;
    let short = Cluster::start(Case {
        chain: chain(boundary, boundary),
        history: vec![(1, 0)],
        ..Case::default()
    })
    .await;
    let ran = short.repair(30).await;
    assert_eq!(ran.code, Some(1), "{}", ran.stderr);
    assert!(ran.stderr.contains("lacks 5 of them"), "{}", ran.stderr);
    assert!(!short.adopted());
}

/// Metadata that cannot be asked before the copy: nothing is copied, and the
/// command does not wait longer than it was told to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_that_does_not_answer_the_first_check_stops_the_repair_before_the_copy() {
    for stalled in [false, true] {
        let cluster = Cluster::start(Case::default()).await;
        if stalled {
            *cluster.metadata.lease.lock().unwrap() = Fault::Stalls;
        } else {
            // Nothing listens there any more.
            cluster.serving[1].abort();
            while !cluster.serving[1].is_finished() {
                tokio::task::yield_now().await;
            }
        }
        let ran = tokio::time::timeout(std::time::Duration::from_secs(60), cluster.repair(3))
            .await
            .expect("the check is bounded");
        assert_eq!(ran.code, Some(1), "stalled {stalled}: {}", ran.stderr);
        assert_eq!(ran.checked, "not_answered");
        assert!(
            ran.stderr.contains("metadata could not be asked")
                && ran.stderr.contains("Nothing was copied"),
            "stalled {stalled}: {}",
            ran.stderr
        );
        assert!(!cluster.destination().exists());
    }
}

/// Metadata that cannot be asked after the copy says nothing against it: the
/// copy stays, and the same command finishes it later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_that_does_not_answer_the_second_check_leaves_a_copy_to_finish() {
    for (fault, says) in [
        (Fault::Always, "once metadata answers"),
        (Fault::Stalls, "--timeout-seconds"),
        (Fault::Predates, "after metadata was upgraded"),
    ] {
        let cluster = Cluster::start(Case::default()).await;
        *cluster.metadata.epochs.lock().unwrap() = fault;
        let ran = tokio::time::timeout(std::time::Duration::from_secs(60), cluster.repair(3))
            .await
            .expect("the check is bounded");
        assert_eq!(ran.code, Some(1), "{}", ran.stderr);
        assert_eq!(ran.checked, "not_answered");
        assert!(
            ran.stderr.contains(says)
                && ran.stderr.contains("the same directory")
                && !ran.stderr.contains("remove it"),
            "{}",
            ran.stderr
        );
        assert!(!cluster.adopted() && !cluster.condemned());

        *cluster.metadata.epochs.lock().unwrap() = Fault::No;
        let again = cluster.repair(30).await;
        assert_eq!(again.code, Some(0), "{}", again.stderr);
        assert_eq!(again.checked, "passed");
        assert!(cluster.adopted());
    }
}

/// An election of the metadata leader is waited out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_that_fails_once_is_asked_again() {
    let cluster = Cluster::start(Case::default()).await;
    *cluster.metadata.lease.lock().unwrap() = Fault::Once;
    *cluster.metadata.epochs.lock().unwrap() = Fault::Once;
    let ran = cluster.repair(30).await;
    assert_eq!(ran.code, Some(0), "{}", ran.stderr);
    assert!(cluster.adopted());
}

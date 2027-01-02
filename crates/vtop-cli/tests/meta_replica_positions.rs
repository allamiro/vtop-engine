//! `vtopctl meta replica-positions` and `vtopctl node accept-lost-records` through
//! the real binary, against a metadata node in this process that is taken from the
//! level of a new cluster to the one that has positions.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;
use vtop_broker::replication::{ReplicaPeerHandler, ReplicaPeerServer};
use vtop_log::env::Env;
use vtop_meta::command::CommandEnvelope;
use vtop_meta::transport::{
    read_frame, write_frame, AdminAuthorizer, AdminError, AdminHandler, AdminServer,
    TransportError, VtpmFrame, KIND_ADMIN_ERROR,
};
use vtop_meta::{
    start_meta_node, AnswerLineage, ConfirmedOffset, FollowerPosition, MetaNode, MetaNodeTimers,
    MetadataCommand, MetadataError, MetadataResponse, PeerDirectory, PromotionOutcome,
    QuorumAnswer, REPLICA_POSITIONS_FEATURE_LEVEL,
};
use vtop_protocol::{
    CommittedHwmUpdate, ErrorCode, RangeIdentity, ReplicaAppendRequest, ReplicaAppendResponse,
    ReplicaEpochStart, ReplicaStatusResponse,
};

const TOPIC: Uuid = Uuid::from_u128(0x70);
const RANGE: Uuid = Uuid::from_u128(0x71);
const LEADER: Uuid = Uuid::from_u128(0xa1);
const FOLLOWER: Uuid = Uuid::from_u128(0xa2);
const PATIENCE: Duration = Duration::from_secs(20);

struct Node {
    node: MetaNode,
    _data: tempfile::TempDir,
    dir: tempfile::TempDir,
    config: PathBuf,
}

fn client_config(dir: &Path, addr: std::net::SocketAddr) -> PathBuf {
    let config = dir.join("meta.yaml");
    let text = format!("endpoint: \"{addr}\"\ntransport: plaintext\n");
    std::fs::write(&config, text).unwrap();
    config
}

fn env() -> CommandEnvelope {
    CommandEnvelope {
        request_id: Uuid::new_v4(),
        issued_at_ms: chrono::Utc::now().timestamp_millis(),
    }
}

async fn start() -> Node {
    let (data, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = start_meta_node(
        &Env::real(),
        data.path(),
        Uuid::from_u128(0xC0),
        1,
        PeerDirectory::new(),
        None,
        MetaNodeTimers::default(),
    )
    .await
    .unwrap();
    AdminHandler::init(node.consensus.as_ref(), vec![1])
        .await
        .unwrap();
    let elected = async {
        while node.consensus.observe().current_leader.is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(PATIENCE, elected).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = client_config(dir.path(), listener.local_addr().unwrap());
    let server = AdminServer::plaintext(
        Arc::clone(&node.consensus) as Arc<dyn AdminHandler>,
        AdminAuthorizer::permissive(),
    )
    .unwrap();
    tokio::spawn(server.serve(listener));
    Node {
        node,
        _data: data,
        dir,
        config,
    }
}

impl Node {
    async fn apply(&self, command: MetadataCommand) -> Result<MetadataResponse, TransportError> {
        AdminHandler::propose(self.node.consensus.as_ref(), command)
            .await
            .map(|answer| answer.response)
    }

    async fn accepted(&self, command: MetadataCommand) {
        let answer = self.apply(command).await.unwrap();
        assert!(
            !matches!(answer, MetadataResponse::Rejected(_)),
            "{answer:?}"
        );
    }

    /// Two nodes are registered, and one leads the range at epoch 1.
    async fn is_led(&self) {
        self.is_led_since(env()).await;
    }

    /// The same by the clock of `granted`.
    async fn is_led_since(&self, granted: CommandEnvelope) {
        self.is_led_for(granted, 60_000).await;
    }

    /// The same under a lease of `lease_duration_ms`.
    async fn is_led_for(&self, granted: CommandEnvelope, lease_duration_ms: u64) {
        for (node_uuid, addr) in [(LEADER, "n1:9300"), (FOLLOWER, "n2:9300")] {
            self.accepted(MetadataCommand::RegisterNode {
                env: env(),
                node_uuid,
                addr: addr.to_owned(),
                expected_generation: None,
            })
            .await;
        }
        self.accepted(MetadataCommand::AcquireRangeLease {
            env: granted,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: LEADER,
            expected_range_generation: 0,
            lease_duration_ms,
        })
        .await;
        self.accepted(MetadataCommand::ReportPromotionOutcome {
            env: env(),
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: LEADER,
            fencing_epoch: 1,
            outcome: PromotionOutcome::Established {
                boundary_offset: None,
                sealed_prefix_end: None,
                quorum: [LEADER, FOLLOWER]
                    .map(|node_uuid| QuorumAnswer {
                        node_uuid,
                        offset: 0,
                        lineage: Some(AnswerLineage::Agreed),
                    })
                    .to_vec(),
                votes: 2,
                required: 2,
                attestation: None,
            },
        })
        .await;
    }

    /// The topic of these tests, in a cluster that has positions.
    async fn has_positions(&self) {
        self.accepted(MetadataCommand::CreateTopic {
            env: env(),
            name: "events.v1".to_owned(),
            topic_uuid: TOPIC,
            root_range_uuid: RANGE,
        })
        .await;
        self.accepted(MetadataCommand::SetFeatureLevel {
            env: env(),
            feature_level: REPLICA_POSITIONS_FEATURE_LEVEL,
        })
        .await;
    }

    /// The leader of `epoch` is gone for good: its lease is over.
    async fn is_released(&self, epoch: u64) {
        self.accepted(MetadataCommand::ReleaseRangeLease {
            env: env(),
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            expected_fencing_epoch: epoch,
        })
        .await;
    }

    /// The lease goes to `holder`, if nobody has it.
    async fn is_granted(&self, holder: Uuid) -> MetadataResponse {
        let read = AdminHandler::read_range_lease(
            self.node.consensus.as_ref(),
            vtop_meta::transport::AdminReadRangeLeaseRequest {
                topic_uuid: TOPIC,
                range_uuid: RANGE,
            },
        );
        let generation = read.await.unwrap().range_generation;
        self.apply(MetadataCommand::AcquireRangeLease {
            env: env(),
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: holder,
            expected_range_generation: generation,
            lease_duration_ms: 60_000,
        })
        .await
        .unwrap()
    }

    /// What an operator stated, and no promotion has used.
    async fn live(&self) -> Option<vtop_meta::PromotionAttestation> {
        let read = AdminHandler::read_promotion_attestation(
            self.node.consensus.as_ref(),
            vtop_meta::transport::AdminReadPromotionAttestationRequest {
                topic_uuid: TOPIC,
                range_uuid: RANGE,
            },
        );
        read.await.unwrap().attestation
    }

    fn audit_log(&self) -> PathBuf {
        self.dir.path().join("audit.log")
    }

    /// `vtopctl node accept-lost-records` for `replica`, with `more`.
    fn accepting(&self, replica: Uuid, more: &[&str]) -> Vec<String> {
        let (topic, range) = (TOPIC.to_string(), RANGE.to_string());
        let replica = replica.to_string();
        let mut args = vec!["node", "accept-lost-records"];
        args.extend(["--meta-config", self.config.to_str().unwrap()]);
        args.extend(["--topic", &topic, "--range", &range]);
        args.extend(["--replica", &replica]);
        args.extend(more);
        args.into_iter().map(str::to_owned).collect()
    }

    async fn accept_lost(&self, replica: Uuid, more: &[&str]) -> Output {
        let args = self.accepting(replica, more);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        vtopctl(&args, &self.audit_log()).await
    }

    async fn asked(&self, range: Uuid, json: bool) -> Output {
        let mut args = vec!["meta", "replica-positions"];
        if json {
            args.insert(0, "--json");
        }
        let (topic, range) = (TOPIC.to_string(), range.to_string());
        let config = self.config.to_str().unwrap();
        args.extend(["--config", config, "--topic-uuid", &topic]);
        args.extend(["--range-uuid", &range]);
        vtopctl(&args, &self.dir.path().join("audit.log")).await
    }
}

async fn vtopctl(args: &[&str], audit_log: &Path) -> Output {
    let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
    let audit_log = audit_log.to_owned();
    tokio::task::spawn_blocking(move || {
        Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")))
            .args(&args)
            .env("VTOP_AUDIT_LOG", &audit_log)
            .env_remove("RUST_LOG")
            .env_remove("VTOP_LOG_FORMAT")
            .stdin(Stdio::null())
            .output()
            .expect("spawn vtopctl")
    })
    .await
    .unwrap()
}

/// What a run that failed said.
fn said_when_refused(out: Output) -> String {
    assert_eq!(
        out.status.code(),
        Some(1),
        "it was not refused: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    String::from_utf8(out.stderr).unwrap()
}

fn stdout(out: &Output) -> String {
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    String::from_utf8(out.stdout.clone()).unwrap()
}

/// A renewal of the grant 1 that reports `mark`, with the follower 20 behind.
fn renewal(mark: u64, log_end: u64) -> MetadataCommand {
    renewal_at(env(), mark, log_end)
}

/// The same by the clock of `env`.
fn renewal_at(env: CommandEnvelope, mark: u64, log_end: u64) -> MetadataCommand {
    MetadataCommand::RenewRangeLeaseWithPositions {
        env,
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: LEADER,
        expected_fencing_epoch: 1,
        lease_duration_ms: 60_000,
        holder_log_end: log_end,
        mark: ConfirmedOffset {
            offset: mark,
            epoch: 1,
        },
        followers: vec![FollowerPosition {
            node_uuid: FOLLOWER,
            confirmed: ConfirmedOffset {
                offset: mark - 20,
                epoch: 1,
            },
        }],
    }
}

/// The level gates the command; then the command shows what a renewal left, and
/// a renewal of a leader that lost records changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn positions_are_shown_from_level_12_on_as_a_leader_reported_them() {
    let node = start().await;
    node.accepted(MetadataCommand::CreateTopic {
        env: env(),
        name: "events.v1".to_owned(),
        topic_uuid: TOPIC,
        root_range_uuid: RANGE,
    })
    .await;

    // A new cluster is below the level: nobody can report, and the command
    // says so instead of "none yet".
    let gated = node.apply(renewal(500, 520)).await.unwrap_err().to_string();
    assert!(gated.contains("feature level"), "{gated}");
    let text = stdout(&node.asked(RANGE, false).await);
    assert!(
        text.contains("the cluster is at feature level 3, and they need level 12"),
        "{text}"
    );
    node.accepted(MetadataCommand::SetFeatureLevel {
        env: env(),
        feature_level: REPLICA_POSITIONS_FEATURE_LEVEL - 1,
    })
    .await;
    for command in [
        renewal(500, 520),
        MetadataCommand::AcceptLostRecords {
            env: env(),
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            replica_node_uuid: LEADER,
            operator: "oncall".to_owned(),
            accepted_mark: ConfirmedOffset::default(),
        },
    ] {
        let gated = node.apply(command).await.unwrap_err().to_string();
        assert!(
            gated.contains("needs metadata feature level 12 and the cluster runs at 11"),
            "{gated}"
        );
    }

    node.accepted(MetadataCommand::SetFeatureLevel {
        env: env(),
        feature_level: REPLICA_POSITIONS_FEATURE_LEVEL,
    })
    .await;
    let text = stdout(&node.asked(RANGE, false).await);
    assert!(text.contains("no leader has reported any"), "{text}");

    node.is_led().await;
    node.accepted(renewal(500, 520)).await;

    let out = node.asked(RANGE, true).await;
    let report: Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(report["report_version"], 1);
    assert_eq!(report["range_found"], true);
    assert_eq!(report["feature_level"], 12);
    let positions = &report["positions"];
    assert_eq!(positions["reported_under_epoch"], 1);
    assert_eq!(
        positions["mark"],
        json!({"offset": 500, "epoch": 1, "confirmed_under_epoch": 1})
    );
    assert_eq!(
        positions["replicas"],
        json!([
            {"node_uuid": LEADER, "offset": 500, "epoch": 1, "confirmed_under_epoch": 1},
            {"node_uuid": FOLLOWER, "offset": 480, "epoch": 1, "confirmed_under_epoch": 1},
        ])
    );

    // The leader's log went back. Its renewal is refused and leaves the record.
    let refused = node.apply(renewal(400, 450)).await.unwrap();
    assert_eq!(
        refused,
        MetadataResponse::Rejected(MetadataError::RecordsMissing {
            held: 450,
            confirmed: 500,
        })
    );
    let text = stdout(&node.asked(RANGE, false).await);
    assert!(
        text.contains("mark offset 500 epoch 1 confirmed under epoch 1; last report under epoch 1"),
        "{text}"
    );
    assert!(
        text.contains(&format!("{FOLLOWER} offset 480 epoch 1")),
        "{text}"
    );

    let unknown = node.asked(Uuid::from_u128(0xbad), false).await;
    assert_eq!(unknown.status.code(), Some(1));
    let said = String::from_utf8_lossy(&unknown.stderr).into_owned();
    assert!(said.contains("not found"), "{said}");
}

/// A loss is shown first, with the command that accepts exactly that, and nothing is
/// recorded meanwhile. A mark that is not the recorded one is refused by metadata. The
/// acceptance then names the replica, the mark and the operator, in metadata and in
/// the audit record, and so does the record of a run that was refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_loss_is_accepted_for_the_mark_that_was_shown_and_audited() {
    let node = start().await;
    node.accepted(MetadataCommand::CreateTopic {
        env: env(),
        name: "events.v1".to_owned(),
        topic_uuid: TOPIC,
        root_range_uuid: RANGE,
    })
    .await;
    let audit_log = node.dir.path().join("audit.log");
    let (topic, range) = (TOPIC.to_string(), RANGE.to_string());
    let follower = FOLLOWER.to_string();
    // The disk of the other one is gone.
    let (left, _up) = replicas(node.dir.path(), "left.yaml", &[(FOLLOWER, 480)]).await;
    let run = |more: &[&str]| {
        let mut args = vec!["node", "accept-lost-records"];
        args.extend(["--meta-config", node.config.to_str().unwrap()]);
        args.extend(["--topic", &topic, "--range", &range]);
        args.extend(["--replica", &follower]);
        args.extend(more);
        let args: Vec<String> = args.into_iter().map(str::to_owned).collect();
        let audit_log = audit_log.clone();
        async move {
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            vtopctl(&args, &audit_log).await
        }
    };
    let live = || async {
        let read = AdminHandler::read_promotion_attestation(
            node.node.consensus.as_ref(),
            vtop_meta::transport::AdminReadPromotionAttestationRequest {
                topic_uuid: TOPIC,
                range_uuid: RANGE,
            },
        );
        read.await.unwrap().attestation
    };
    let refused = |out: Output| {
        assert_eq!(out.status.code(), Some(1));
        String::from_utf8(out.stderr).unwrap()
    };

    // Below the level: it says so, and metadata refuses what is sent anyway.
    let text = stdout(&run(&[]).await);
    assert!(text.contains("below metadata feature level 12"), "{text}");
    let accept = ["--i-accept-data-loss", "--operator", "oncall"];
    let with = |mark: &'static str| [&accept[..], &["--accepted-mark", mark]].concat();
    let said = refused(run(&with("0@0")).await);
    assert!(
        said.contains("no loss can be accepted below metadata feature level 12"),
        "{said}"
    );

    node.accepted(MetadataCommand::SetFeatureLevel {
        env: env(),
        feature_level: REPLICA_POSITIONS_FEATURE_LEVEL,
    })
    .await;
    node.is_led().await;
    node.accepted(renewal(500, 520)).await;

    // The range is led, so nothing is lost, and nothing is accepted for later.
    let text = stdout(&run(&[]).await);
    assert!(
        text.contains(&format!("{LEADER} leads the range at epoch 1")),
        "{text}"
    );
    assert!(!text.contains("--accepted-mark"), "{text}");
    let said = refused(run(&with("500@1")).await);
    assert!(said.contains("so there is no loss to accept"), "{said}");
    assert_eq!(live().await, None);

    node.accepted(MetadataCommand::ReleaseRangeLease {
        env: env(),
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        expected_fencing_epoch: 1,
    })
    .await;
    // Nothing is offered or accepted before the replicas are asked.
    let text = stdout(&run(&[]).await);
    assert!(text.contains("nobody asked the replicas"), "{text}");
    assert!(!text.contains("--accepted-mark"), "{text}");
    let said = refused(run(&with("500@1")).await);
    assert!(said.contains("nobody asked the replicas"), "{said}");
    assert_eq!(live().await, None);

    let asking = |more: &[&'static str]| {
        let args = [&["--replicas", &left], more].concat();
        run(&args)
    };
    let text = stdout(&asking(&[]).await);
    for part in [
        "nobody holds the lease",
        &format!("{FOLLOWER} ends at offset 480: at least 20 acknowledged record(s)"),
        "mark offset 500 epoch 1",
        &format!("{FOLLOWER} offset 480 epoch 1"),
        &format!("{LEADER} is not in the --replicas file: it may hold the records"),
        "--accepted-mark 500@1 --i-accept-data-loss",
        "nothing was recorded",
    ] {
        assert!(text.contains(part), "{part:?} is not in: {text}");
    }
    let said = refused(run(&accept).await);
    assert!(said.contains("--accepted-mark"), "{said}");
    let said = refused(run(&["--accepted-mark", "500@1"]).await);
    assert!(said.contains("--i-accept-data-loss"), "{said}");
    let wrong = asking(&with("480@1")).await;
    let printed = String::from_utf8_lossy(&wrong.stdout).into_owned();
    refused(wrong);
    assert!(
        printed.contains("known to be acknowledged up to 500 of epoch 1"),
        "{printed}"
    );
    assert_eq!(live().await, None);

    stdout(&asking(&with("500@1")).await);
    let live = live().await.expect("the acceptance is recorded");
    assert_eq!(live.replica_node_uuid, FOLLOWER);
    assert_eq!(live.operator, "oncall");
    assert_eq!(
        live.accepted_mark,
        Some(ConfirmedOffset {
            offset: 500,
            epoch: 1,
        })
    );

    let log = std::fs::read_to_string(&audit_log).unwrap();
    let records: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let of = |outcome: &str| {
        let of = records.iter().filter(|it| it["outcome"] == outcome);
        of.collect::<Vec<_>>()
    };
    assert!(records
        .iter()
        .all(|it| it["action"] == "promotion.attest"
            && it["params"]["replica_node_uuid"] == follower));
    let accepted = of("success");
    assert_eq!(accepted.len(), 1, "{log}");
    let params = &accepted[0]["params"];
    assert_eq!(params["command"], "AcceptLostRecords");
    assert_eq!(params["operator"], "oncall");
    assert_eq!(params["accepted_mark"], "500");
    assert_eq!(params["accepted_mark_epoch"], "1");
    // The run while the range was led, the one that asked nobody, the one without the mark
    // and the one without the word, all before sending.
    let unsent = of("refused");
    assert_eq!(unsent.len(), 4, "{log}");
    for at in [0, 1, 3] {
        assert_eq!(unsent[at]["params"]["accepted_mark"], "500", "{log}");
    }
    assert_eq!(
        of("failure").len(),
        2,
        "the level and the wrong mark: {log}"
    );
}

/// A replica that says what it holds, and does nothing else.
struct Says {
    node_uuid: Uuid,
    end: u64,
    history: Vec<ReplicaEpochStart>,
}

type Refusal = (ErrorCode, String);

fn only_says() -> Refusal {
    (
        ErrorCode::InvalidRequest,
        "it only says what it holds".to_owned(),
    )
}

impl ReplicaPeerHandler for Says {
    fn node_id(&self) -> Uuid {
        self.node_uuid
    }
    fn apply_append(
        &self,
        _peer: Option<Uuid>,
        _request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, Refusal> {
        Err(only_says())
    }
    fn apply_append_batch(
        &self,
        _peer: Option<Uuid>,
        _requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, Refusal> {
        Err(only_says())
    }
    fn observe_hwm(
        &self,
        _peer: Option<Uuid>,
        _update: &CommittedHwmUpdate,
    ) -> Result<(), Refusal> {
        Err(only_says())
    }
    fn status(&self, _range: &RangeIdentity) -> Result<ReplicaStatusResponse, Refusal> {
        Ok(ReplicaStatusResponse {
            local_committed_offset: self.end,
            next_offset: self.end,
        })
    }
    fn epoch_history(&self, _range: &RangeIdentity) -> Result<Vec<ReplicaEpochStart>, Refusal> {
        Ok(self.history.clone())
    }
}

/// A `vtopctl node status` config for replicas that hold so many records of epoch 1.
/// They answer as long as the senders live.
async fn replicas(
    dir: &Path,
    name: &str,
    ends: &[(Uuid, u64)],
) -> (String, Vec<tokio::sync::oneshot::Sender<()>>) {
    let mut config = format!(
        "range:\n  topic: events.v1\n  topic_epoch: 1\n  range_id: {RANGE}\n  \
         range_generation: 1\ntransport: plaintext\nreplicas:\n"
    );
    let mut running = Vec::new();
    for (node_uuid, end) in ends.iter().copied() {
        let says = Says {
            node_uuid,
            end,
            history: vec![ReplicaEpochStart {
                epoch: 1,
                start_offset: 0,
            }],
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        config += &format!(
            "  - node_uuid: {node_uuid}\n    addr: \"{addr}\"\n    server_name: replica\n"
        );
        let server = ReplicaPeerServer::plaintext(node_uuid, Arc::new(says));
        let (stop, stopped) = tokio::sync::oneshot::channel();
        tokio::spawn(async move { server.serve(listener, stopped).await });
        running.push(stop);
    }
    let path = dir.join(name);
    std::fs::write(&path, config).unwrap();
    (path.to_str().unwrap().to_owned(), running)
}

/// The replicas are asked what they hold, in the preview and again before the loss is
/// accepted. While one of them holds the mark there is no command to copy, and none is
/// taken. An id that was used is not used for another loss.
#[tokio::test(flavor = "multi_thread")]
async fn a_loss_is_not_accepted_while_a_replica_that_is_asked_holds_the_mark() {
    let node = start().await;
    node.accepted(MetadataCommand::CreateTopic {
        env: env(),
        name: "events.v1".to_owned(),
        topic_uuid: TOPIC,
        root_range_uuid: RANGE,
    })
    .await;
    node.accepted(MetadataCommand::SetFeatureLevel {
        env: env(),
        feature_level: REPLICA_POSITIONS_FEATURE_LEVEL,
    })
    .await;
    node.is_led().await;
    node.accepted(renewal(500, 520)).await;
    let release = env();
    let of_the_release = release.request_id.to_string();
    node.accepted(MetadataCommand::ReleaseRangeLease {
        env: release,
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        expected_fencing_epoch: 1,
    })
    .await;
    let dir = node.dir.path();
    let (both, _up) = replicas(dir, "both of them.yaml", &[(LEADER, 500), (FOLLOWER, 480)]).await;
    let (short, _up_too) = replicas(dir, "short.yaml", &[(LEADER, 300), (FOLLOWER, 480)]).await;
    let (topic, range) = (TOPIC.to_string(), RANGE.to_string());
    let audit_log = dir.join("audit.log");
    let run = |replica: Uuid, more: &[&str]| {
        let mut args = vec!["node", "accept-lost-records"];
        let replica = replica.to_string();
        args.extend(["--meta-config", node.config.to_str().unwrap()]);
        args.extend(["--topic", &topic, "--range", &range]);
        args.extend(["--replica", &replica]);
        args.extend(more);
        let args: Vec<String> = args.into_iter().map(str::to_owned).collect();
        let audit_log = audit_log.clone();
        async move {
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            vtopctl(&args, &audit_log).await
        }
    };
    let accept = ["--accepted-mark", "500@1", "--i-accept-data-loss"];
    let holder = format!("{LEADER} holds the mark");

    let text = stdout(&run(FOLLOWER, &["--replicas", &both]).await);
    assert!(text.contains(&holder), "{text}");
    assert!(!text.contains("To accept the loss"), "{text}");
    let out = run(FOLLOWER, &[&accept[..], &["--replicas", &both]].concat()).await;
    assert_eq!(out.status.code(), Some(1));
    let said = String::from_utf8(out.stderr).unwrap();
    assert!(said.contains(&holder), "{said}");

    let text = stdout(&run(FOLLOWER, &["--replicas", &short]).await);
    for part in [
        &format!("{LEADER} holds records up to offset 300 now, newest epoch 1"),
        &format!("{FOLLOWER} ends at offset 480: at least 20 acknowledged record(s)"),
        &format!("--replicas {short} --accepted-mark 500@1 --i-accept-data-loss"),
    ] {
        assert!(text.contains(part), "{part:?} is not in: {text}");
    }
    // Metadata answers the id of another request as it did then, and records nothing.
    let of_another = ["--replicas", &short, "--request-id", &of_the_release];
    let with_id = [&accept[..], &of_another].concat();
    let out = run(FOLLOWER, &with_id).await;
    assert_eq!(out.status.code(), Some(1));
    let said = String::from_utf8(out.stderr).unwrap();
    assert!(said.contains("metadata has no acceptance"), "{said}");
    let printed = String::from_utf8(out.stdout).unwrap();
    assert!(!printed.contains("committed"), "{printed}");
    let log = std::fs::read_to_string(&audit_log).unwrap();
    let last: Value = serde_json::from_str(log.lines().last().unwrap()).unwrap();
    assert_eq!(last["correlation"]["request_id"], of_the_release, "{log}");
    assert_eq!(last["outcome"], "failure", "nothing was accepted: {log}");

    let id = Uuid::new_v4().to_string();
    let with_id = [&accept[..], &["--replicas", &short, "--request-id", &id]].concat();
    stdout(&run(FOLLOWER, &with_id).await);
    // A run that got no answer is made again, and finds it recorded.
    stdout(&run(FOLLOWER, &with_id).await);
    let text = stdout(&run(FOLLOWER, &[]).await);
    assert!(
        text.contains(&format!(
            "an accepted loss up to 500@1 is recorded for {FOLLOWER} as {id}"
        )),
        "{text}"
    );
    let out = run(LEADER, &with_id).await;
    assert_eq!(out.status.code(), Some(1));
    let said = String::from_utf8(out.stderr).unwrap();
    assert!(said.contains("was used for replica"), "{said}");
}

/// The clock of this machine is an hour ahead of the nodes', so a live lease looks like
/// one that ran out, to metadata too, which judges by the time in the command. The leader
/// renews it, and that is seen. Once it is gone the loss is accepted. Then the one who
/// accepted it asks for the same again after it was used up, and a script gets an object.
#[tokio::test(flavor = "multi_thread")]
async fn a_lease_that_is_renewed_has_not_run_out_whatever_the_clock_says() {
    let node = start().await;
    node.accepted(MetadataCommand::CreateTopic {
        env: env(),
        name: "events.v1".to_owned(),
        topic_uuid: TOPIC,
        root_range_uuid: RANGE,
    })
    .await;
    node.accepted(MetadataCommand::SetFeatureLevel {
        env: env(),
        feature_level: REPLICA_POSITIONS_FEATURE_LEVEL,
    })
    .await;
    let an_hour_ago = || {
        let now = env();
        CommandEnvelope {
            issued_at_ms: now.issued_at_ms - 3_600_000,
            ..now
        }
    };
    let consensus = &node.node.consensus;
    consensus.set_leader_clock(move || an_hour_ago().issued_at_ms);
    let renewed = || renewal_at(an_hour_ago(), 500, 520);
    node.is_led_since(an_hour_ago()).await;
    node.accepted(renewed()).await;
    let dir = node.dir.path();
    let (left, _up) = replicas(dir, "left.yaml", &[(FOLLOWER, 480)]).await;
    let (topic, range) = (TOPIC.to_string(), RANGE.to_string());
    let (follower, id) = (FOLLOWER.to_string(), Uuid::new_v4().to_string());
    let audit_log = dir.join("audit.log");
    let mut args = vec!["--json", "node", "accept-lost-records"];
    args.extend(["--meta-config", node.config.to_str().unwrap()]);
    args.extend(["--topic", &topic, "--range", &range, "--replica", &follower]);
    args.extend(["--replicas", &left, "--request-id", &id]);
    args.extend(["--accepted-mark", "500@1", "--i-accept-data-loss"]);
    args.extend(["--operator", "oncall"]);

    let leads = async {
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            node.accepted(renewed()).await;
        }
    };
    let out = tokio::select! {
        out = vtopctl(&args, &audit_log) => out,
        () = leads => unreachable!("the leader goes on"),
    };
    assert_eq!(out.status.code(), Some(1));
    let said = String::from_utf8(out.stderr).unwrap();
    assert!(
        said.contains(&format!("while this ran: {LEADER} holds epoch 1")),
        "{said}"
    );

    // Without a renewal metadata refuses it all the same, for the clock. With the clock
    // set right it is accepted, and the lease has run out by every clock.
    let said = said_when_refused(vtopctl(&args, &audit_log).await);
    assert!(
        said.contains("the clock of the machine that sent the acceptance"),
        "{said}"
    );
    consensus.set_leader_clock(|| env().issued_at_ms);
    stdout(&vtopctl(&args, &audit_log).await);
    let read = AdminHandler::read_range_lease(
        node.node.consensus.as_ref(),
        vtop_meta::transport::AdminReadRangeLeaseRequest {
            topic_uuid: TOPIC,
            range_uuid: RANGE,
        },
    );
    let generation = read.await.unwrap().range_generation;
    let acquired = node
        .apply(MetadataCommand::AcquireRangeLease {
            env: env(),
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: FOLLOWER,
            expected_range_generation: generation,
            lease_duration_ms: 60_000,
        })
        .await
        .unwrap();
    assert_eq!(
        acquired,
        MetadataResponse::LeaseGranted { fencing_epoch: 2 }
    );
    node.accepted(MetadataCommand::ReportPromotionOutcome {
        env: env(),
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: FOLLOWER,
        fencing_epoch: 2,
        outcome: PromotionOutcome::Established {
            boundary_offset: Some(480),
            sealed_prefix_end: None,
            quorum: [(FOLLOWER, 480), (LEADER, 0)]
                .map(|(node_uuid, offset)| QuorumAnswer {
                    node_uuid,
                    offset,
                    lineage: Some(AnswerLineage::Agreed),
                })
                .to_vec(),
            votes: 2,
            required: 2,
            attestation: None,
        },
    })
    .await;
    let report: Value = serde_json::from_str(&stdout(&vtopctl(&args, &audit_log).await)).unwrap();
    assert_eq!(
        report,
        json!({"report_version": 1, "request_id": id, "used_up_at_epoch": 2, "sent": false})
    );
}

/// The flags of a run that accepts the loss of what is above a mark of 500, epoch 1.
const ACCEPT: [&str; 5] = [
    "--accepted-mark",
    "500@1",
    "--i-accept-data-loss",
    "--operator",
    "oncall",
];

/// No leader has reported a position, as right after the raise. What is known to be
/// acknowledged is the boundary of a promotion, and the replicas that answered for it may
/// have the records, and so may the others of the replica set. They are named, one that
/// is down and two that are not in the file.
#[tokio::test(flavor = "multi_thread")]
async fn who_may_hold_the_records_is_said_where_no_leader_reported_any() {
    const ADDED: Uuid = Uuid::from_u128(0xa3);
    const LAST: Uuid = Uuid::from_u128(0xa4);
    let node = start().await;
    node.has_positions().await;
    node.is_led().await;
    node.is_released(1).await;
    for (node_uuid, addr) in [(ADDED, "n3:9300"), (LAST, "n4:9300")] {
        node.accepted(MetadataCommand::RegisterNode {
            env: env(),
            node_uuid,
            addr: addr.to_owned(),
            expected_generation: None,
        })
        .await;
    }
    let granted = node.is_granted(LEADER).await;
    assert_eq!(granted, MetadataResponse::LeaseGranted { fencing_epoch: 2 });
    node.accepted(MetadataCommand::ReportPromotionOutcome {
        env: env(),
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: LEADER,
        fencing_epoch: 2,
        outcome: PromotionOutcome::Established {
            boundary_offset: Some(600),
            sealed_prefix_end: None,
            quorum: [LEADER, LAST]
                .map(|node_uuid| QuorumAnswer {
                    node_uuid,
                    offset: 600,
                    lineage: Some(AnswerLineage::Agreed),
                })
                .to_vec(),
            votes: 2,
            required: 2,
            attestation: None,
        },
    })
    .await;
    node.accepted(MetadataCommand::SetRangeReplicaSet {
        env: env(),
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        members: vec![LEADER, FOLLOWER, ADDED],
        expected_generation: 0,
    })
    .await;

    let dir = node.dir.path();
    let (path, mut up) = replicas(dir, "r.yaml", &[(LEADER, 600), (FOLLOWER, 480)]).await;
    // The server of the last leader is gone, and its address with it.
    drop(up.remove(0));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let text = stdout(&node.accept_lost(FOLLOWER, &["--replicas", &path]).await);
    for part in [
        &format!("{LEADER} did not say what it holds: it may hold the records"),
        &format!("{ADDED} is not in the --replicas file: it may hold the records"),
        &format!("{LAST} is not in the --replicas file: it may hold the records"),
        "--accepted-mark 600@2 --i-accept-data-loss",
    ] {
        assert!(text.contains(part), "{part:?} is not in: {text}");
    }
    let accept = [
        &["--replicas", &path, "--accepted-mark", "600@2"],
        &ACCEPT[2..],
    ]
    .concat();
    let out = node.accept_lost(FOLLOWER, &accept).await;
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{said}");
    for silent in [LEADER, ADDED, LAST] {
        assert!(said.contains(&silent.to_string()), "{silent}: {said}");
    }
}

/// Nobody can say what is lost while the replica that is to lead does not answer.
#[tokio::test(flavor = "multi_thread")]
async fn no_loss_is_accepted_for_a_replica_that_does_not_answer() {
    let node = start().await;
    node.has_positions().await;
    node.is_led().await;
    node.accepted(renewal(500, 520)).await;
    node.is_released(1).await;
    let dir = node.dir.path();
    let (path, mut up) = replicas(dir, "r.yaml", &[(FOLLOWER, 480), (LEADER, 300)]).await;
    drop(up.remove(0));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let accept = [&["--replicas", &path], &ACCEPT[..]].concat();
    let said = said_when_refused(node.accept_lost(FOLLOWER, &accept).await);
    assert!(
        said.contains("Start it, or run this where it can be reached"),
        "{said}"
    );
    assert_eq!(node.live().await, None);
    let text = stdout(&node.accept_lost(FOLLOWER, &["--replicas", &path]).await);
    assert!(!text.contains("--accepted-mark"), "{text}");
}

/// Another operator named a replica, and no promotion has used that yet. An acceptance
/// takes its place, so it is shown, and replaced only by a run that names it. Not by one
/// that names another, and not by one that does not know of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_of_somebody_else_is_replaced_only_by_its_name() {
    let node = start().await;
    node.has_positions().await;
    node.is_led().await;
    node.accepted(renewal(500, 520)).await;
    node.is_released(1).await;
    let theirs = env();
    let their_id = theirs.request_id;
    node.accepted(MetadataCommand::AttestUnprovenPromotion {
        env: theirs,
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        replica_node_uuid: LEADER,
        operator: "somebody else".to_owned(),
    })
    .await;
    let dir = node.dir.path();
    let (path, _up) = replicas(dir, "r.yaml", &[(FOLLOWER, 480), (LEADER, 300)]).await;
    let accept = [&["--replicas", &path], &ACCEPT[..]].concat();
    let out = node.accept_lost(FOLLOWER, &accept).await;
    let live = node.live().await.expect("a statement is live");
    assert_eq!(
        live.attestation_id,
        their_id,
        "the statement of somebody else was replaced: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let said = said_when_refused(out);
    let pass_it = format!("--replaces {their_id}");
    for part in [
        &pass_it,
        "\"somebody else\"",
        "a plain attestation",
        &LEADER.to_string(),
    ] {
        assert!(said.contains(part), "{part:?} is not in: {said}");
    }
    let another = Uuid::new_v4().to_string();
    let naming = |id: &str| -> Vec<String> {
        let more = ["--replaces", id];
        accept
            .iter()
            .chain(&more)
            .map(|it| (*it).to_owned())
            .collect()
    };
    let wrong = naming(&another);
    let wrong: Vec<&str> = wrong.iter().map(String::as_str).collect();
    let said = said_when_refused(node.accept_lost(FOLLOWER, &wrong).await);
    assert!(said.contains(&pass_it), "{said}");
    assert_eq!(node.live().await.unwrap().attestation_id, their_id);

    // The preview prints the whole command, for a person and for a script.
    let text = stdout(&node.accept_lost(FOLLOWER, &["--replicas", &path]).await);
    assert!(text.contains(&pass_it), "{text}");
    let mut args = node.accepting(FOLLOWER, &["--replicas", &path]);
    args.insert(0, "--json".to_owned());
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let report = stdout(&vtopctl(&args, &node.audit_log()).await);
    let report: Value = serde_json::from_str(&report).unwrap();
    assert_eq!(report["replaces_to_pass"], their_id.to_string());

    let id = Uuid::new_v4().to_string();
    let right = naming(&their_id.to_string());
    let right: Vec<&str> = right.iter().map(String::as_str).collect();
    let with_id = [&right[..], &["--request-id", &id]].concat();
    stdout(&node.accept_lost(FOLLOWER, &with_id).await);
    let live = node.live().await.unwrap();
    assert_eq!(live.attestation_id.to_string(), id);
    assert_eq!(live.replica_node_uuid, FOLLOWER);
    // Its own retry finds itself there, and is not stopped by that.
    stdout(&node.accept_lost(FOLLOWER, &with_id).await);
    let log = std::fs::read_to_string(node.audit_log()).unwrap();
    let records: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let of = |outcome: &str, replaces: &str| {
        let of = records
            .iter()
            .filter(|it| it["outcome"] == outcome && it["params"]["replaces"] == *replaces);
        of.count()
    };
    assert_eq!(of("refused", &another), 1, "{log}");
    assert_eq!(of("success", &their_id.to_string()), 2, "{log}");
}

/// Metadata judges by the time in the command whether the range is led. So an acceptance
/// from a machine whose clock is wrong is refused, whichever way it is wrong, and says
/// whose clock that is. With the right time the same run is accepted.
#[tokio::test(flavor = "multi_thread")]
async fn a_loss_is_not_accepted_by_a_clock_that_is_wrong() {
    for (ahead_ms, word) in [(3_600_000, "behind"), (-3_600_000, "ahead of")] {
        let node = start().await;
        node.has_positions().await;
        node.is_led().await;
        node.accepted(renewal(500, 520)).await;
        node.is_released(1).await;
        let dir = node.dir.path();
        let (path, _up) = replicas(dir, "r.yaml", &[(FOLLOWER, 480)]).await;
        let accept = [&["--replicas", &path], &ACCEPT[..]].concat();
        let consensus = &node.node.consensus;
        consensus.set_leader_clock(move || env().issued_at_ms + ahead_ms);
        let out = node.accept_lost(FOLLOWER, &accept).await;
        assert_eq!(
            node.live().await,
            None,
            "a loss is accepted by a clock {word}"
        );
        let said = said_when_refused(out);
        for part in [
            "the clock of the machine that sent the acceptance",
            word,
            "nothing was recorded",
        ] {
            assert!(said.contains(part), "{part:?} is not in: {said}");
        }
        consensus.set_leader_clock(|| env().issued_at_ms);
        stdout(&node.accept_lost(FOLLOWER, &accept).await);
        assert!(node.live().await.is_some());
    }
}

/// The clock of this machine is ahead by less than metadata tolerates, and the lease of
/// the leader is shorter than that. So it looks like one that ran out, here and by the
/// time in the command. Only a look at the lease for some seconds shows that it is renewed.
#[tokio::test(flavor = "multi_thread")]
async fn a_short_lease_is_seen_to_be_renewed_by_a_clock_that_is_a_little_ahead() {
    const LEASE_MS: u64 = 4_000;
    let node = start().await;
    node.has_positions().await;
    let a_little_ago = || CommandEnvelope {
        issued_at_ms: env().issued_at_ms - 5_500,
        ..env()
    };
    let consensus = &node.node.consensus;
    consensus.set_leader_clock(move || a_little_ago().issued_at_ms);
    node.is_led_for(a_little_ago(), LEASE_MS).await;
    let renewed = || {
        let mut renewal = renewal_at(a_little_ago(), 500, 520);
        if let MetadataCommand::RenewRangeLeaseWithPositions {
            lease_duration_ms, ..
        } = &mut renewal
        {
            *lease_duration_ms = LEASE_MS;
        }
        renewal
    };
    node.accepted(renewed()).await;
    let dir = node.dir.path();
    let (path, _up) = replicas(dir, "r.yaml", &[(FOLLOWER, 480)]).await;
    let accept = [&["--replicas", &path], &ACCEPT[..]].concat();
    let leads = async {
        loop {
            tokio::time::sleep(Duration::from_millis(500)).await;
            node.accepted(renewed()).await;
        }
    };
    let out = tokio::select! {
        out = node.accept_lost(FOLLOWER, &accept) => out,
        () = leads => unreachable!("the leader goes on"),
    };
    let live = node.live().await;
    assert_eq!(live, None, "a loss is accepted while the range is led");
    let said = said_when_refused(out);
    let renewed = "the lease of the range was renewed while this ran";
    assert!(said.contains(renewed), "{said}");
}

/// The lease of the last leader has run out, and another replica gets it while this looks
/// whether it is renewed. That is an election, and no clock is wrong.
#[tokio::test(flavor = "multi_thread")]
async fn an_election_meanwhile_is_not_taken_for_a_wrong_clock() {
    use std::io::{BufRead, BufReader, Read};
    let node = start().await;
    node.has_positions().await;
    let an_hour_ago = || CommandEnvelope {
        issued_at_ms: env().issued_at_ms - 3_600_000,
        ..env()
    };
    let consensus = &node.node.consensus;
    consensus.set_leader_clock(move || an_hour_ago().issued_at_ms);
    node.is_led_since(an_hour_ago()).await;
    node.accepted(renewal_at(an_hour_ago(), 500, 520)).await;
    consensus.set_leader_clock(|| env().issued_at_ms);
    let dir = node.dir.path();
    let (path, _up) = replicas(dir, "r.yaml", &[(FOLLOWER, 480)]).await;
    let accept = [&["--replicas", &path], &ACCEPT[..]].concat();
    let mut run = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")))
        .args(node.accepting(FOLLOWER, &accept))
        .env("VTOP_AUDIT_LOG", node.audit_log())
        .env_remove("RUST_LOG")
        .env_remove("VTOP_LOG_FORMAT")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn vtopctl");
    let (mut run, mut stderr, mut said) = tokio::task::spawn_blocking(move || {
        let mut stderr = BufReader::new(run.stderr.take().unwrap());
        let mut said = String::new();
        while !said.contains("whether it is renewed") {
            let read = stderr.read_line(&mut said).unwrap();
            assert!(
                read > 0,
                "it did not look whether the lease is renewed: {said}"
            );
        }
        (run, stderr, said)
    })
    .await
    .unwrap();
    let granted = node.is_granted(FOLLOWER).await;
    assert_eq!(granted, MetadataResponse::LeaseGranted { fencing_epoch: 2 });
    let (code, said) = tokio::task::spawn_blocking(move || {
        stderr.read_to_string(&mut said).unwrap();
        (run.wait().unwrap().code(), said)
    })
    .await
    .unwrap();
    assert_eq!(code, Some(1), "{said}");
    let (_, refusal) = said.split_once("whether it is renewed").unwrap();
    assert!(
        refusal.contains(&format!("{FOLLOWER} was granted epoch 2 meanwhile")),
        "{refusal}"
    );
    assert!(!refusal.contains("clock"), "{refusal}");
    assert_eq!(node.live().await, None);
}

/// A metadata node of an older release knows no such read. That is not shown as
/// a range without positions.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_metadata_node_is_named_as_the_reason() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let config = client_config(dir.path(), listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                while let Ok(asked) = read_frame(&mut stream).await {
                    let refusal = AdminError {
                        message: TransportError::UnexpectedKind(asked.kind).to_string(),
                        not_leader: None,
                    };
                    let frame = VtpmFrame {
                        kind: KIND_ADMIN_ERROR,
                        payload: refusal.encode().unwrap(),
                    };
                    if write_frame(&mut stream, &frame).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    let (topic, range) = (TOPIC.to_string(), RANGE.to_string());
    let out = vtopctl(
        &[
            "--json",
            "meta",
            "replica-positions",
            "--config",
            config.to_str().unwrap(),
            "--topic-uuid",
            &topic,
            "--range-uuid",
            &range,
        ],
        &dir.path().join("audit.log"),
    )
    .await;
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty(), "nothing a script could take for one");
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        said.contains("upgrade every metadata node to v0.14.0 or later"),
        "{said}"
    );
}

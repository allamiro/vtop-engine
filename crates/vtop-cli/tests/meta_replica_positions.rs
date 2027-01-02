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
            lease_duration_ms: 60_000,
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

fn stdout(out: &Output) -> String {
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    String::from_utf8(out.stdout.clone()).unwrap()
}

/// A renewal of the grant 1 that reports `mark`, with the follower 20 behind.
fn renewal(mark: u64, log_end: u64) -> MetadataCommand {
    MetadataCommand::RenewRangeLeaseWithPositions {
        env: env(),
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
    let renewed = || match renewal(500, 520) {
        MetadataCommand::RenewRangeLeaseWithPositions {
            topic_uuid,
            range_uuid,
            holder_node_uuid,
            expected_fencing_epoch,
            lease_duration_ms,
            holder_log_end,
            mark,
            followers,
            ..
        } => MetadataCommand::RenewRangeLeaseWithPositions {
            env: an_hour_ago(),
            topic_uuid,
            range_uuid,
            holder_node_uuid,
            expected_fencing_epoch,
            lease_duration_ms,
            holder_log_end,
            mark,
            followers,
        },
        other => other,
    };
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

    stdout(&vtopctl(&args, &audit_log).await);
    // By the nodes' clock the lease still runs, and another holder needs it released.
    node.accepted(MetadataCommand::ReleaseRangeLease {
        env: an_hour_ago(),
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        expected_fencing_epoch: 1,
    })
    .await;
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
            env: an_hour_ago(),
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

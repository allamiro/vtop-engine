//! `vtopctl meta replica-positions` through the real binary, against a metadata
//! node in this process that is taken from the level of a new cluster to the
//! one that has positions.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;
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

    for (node_uuid, addr) in [(LEADER, "n1:9300"), (FOLLOWER, "n2:9300")] {
        node.accepted(MetadataCommand::RegisterNode {
            env: env(),
            node_uuid,
            addr: addr.to_owned(),
            expected_generation: None,
        })
        .await;
    }
    node.accepted(MetadataCommand::AcquireRangeLease {
        env: env(),
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: LEADER,
        expected_range_generation: 0,
        lease_duration_ms: 60_000,
    })
    .await;
    node.accepted(MetadataCommand::ReportPromotionOutcome {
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
    assert!(said.contains("upgrade them to v0.14.0 or later"), "{said}");
}

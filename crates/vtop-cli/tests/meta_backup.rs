//! `vtopctl meta backup` and `vtopctl meta backup verify`, through the real
//! binary against a metadata node in this process.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_meta::command::CommandEnvelope;
use vtop_meta::storage::backup::BackupDir;
use vtop_meta::transport::{
    read_frame, write_frame, AdminAuthorizer, AdminError, AdminHandler, AdminServer,
    TransportError, VtpmFrame, KIND_ADMIN_ERROR,
};
use vtop_meta::{
    start_meta_node, MetaNode, MetaNodeTimers, MetadataCommand, MetadataResponse, PeerDirectory,
};

const CLUSTER: Uuid = Uuid::from_u128(0xC0);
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

/// The only voter of a cluster with one topic, and no `backup_dir` yet.
async fn node() -> Node {
    let (data, dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = start_meta_node(
        &Env::real(),
        data.path(),
        CLUSTER,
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
    let created = AdminHandler::propose(
        node.consensus.as_ref(),
        MetadataCommand::CreateTopic {
            env: CommandEnvelope {
                request_id: Uuid::new_v4(),
                issued_at_ms: 1_750_000_000_000,
            },
            name: "events.v1".to_owned(),
            topic_uuid: Uuid::from_u128(0x70),
            root_range_uuid: Uuid::from_u128(0x71),
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(created.response, MetadataResponse::TopicCreated { .. }),
        "{:?}",
        created.response
    );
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

/// What a command that must fail said.
fn refused(out: &Output) -> String {
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(out.status.code(), Some(1), "{stdout}");
    assert_eq!(stdout, "", "nothing that a script could take for a report");
    String::from_utf8(out.stderr.clone()).unwrap()
}

fn records(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// A backup is asked for, checked where it is, copied, and checked again. A copy
/// that is damaged, cut, or beside the description of another one is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backup_is_written_verified_and_a_bad_copy_is_refused() {
    let Node {
        node,
        dir,
        config,
        _data,
    } = node().await;
    let root = dir.path();
    let (audit, config) = (root.join("audit.jsonl"), config.display().to_string());
    let backup = ["--json", "meta", "backup", "--config", &config];

    let error = refused(&vtopctl(&backup, &audit).await);
    assert!(
        error.contains("Set backup_dir on every metadata node"),
        "{error}"
    );

    let backups = root.join("backups");
    std::fs::create_dir(&backups).unwrap();
    node.consensus.set_backup_dir(BackupDir {
        path: backups.clone(),
        max_files: 2,
    });
    let written: Value = serde_json::from_str(&stdout(&vtopctl(&backup, &audit).await)).unwrap();
    assert_eq!(written["report_version"], 1);
    assert_eq!(written["ranges"], 1);
    assert_eq!(written["backups_held"], 1);
    let file = written["file"].as_str().unwrap().to_owned();
    assert_eq!(Path::new(&file).parent(), Some(backups.as_path()));

    let verify = ["--json", "meta", "backup", "verify", &file];
    let held: Value = serde_json::from_str(&stdout(&vtopctl(&verify, &audit).await)).unwrap();
    assert_eq!(held["report_version"], 1);
    assert_eq!(held["description"], "agrees");
    assert_eq!(held["cluster_id"], CLUSTER.to_string());
    assert_eq!(held["voters"], serde_json::json!([1]));
    for same in [
        "bytes",
        "blake3",
        "last_index",
        "last_term",
        "feature_level",
        "ranges",
    ] {
        assert_eq!(held[same], written[same], "{same}");
    }

    // For a person, and of a copy without its description.
    let copy = root.join("copy.vmsnap");
    std::fs::copy(&file, &copy).unwrap();
    let copied = copy.to_str().unwrap();
    let check = ["meta", "backup", "verify", copied];
    let text = stdout(&vtopctl(&check, &audit).await);
    assert!(text.contains("copy.vmsnap: whole"), "{text}");
    assert!(text.contains("1 range(s)"), "{text}");
    assert!(text.contains("voters:  1\n"), "{text}");
    assert!(text.contains("there is no description"), "{text}");

    let text = stdout(&vtopctl(&["meta", "backup", "--config", &config], &audit).await);
    assert!(text.contains("2 of at most 2 backups"), "{text}");
    assert!(text.contains("no tested way to restore"), "{text}");
    let error = refused(&vtopctl(&backup, &audit).await);
    assert!(error.contains("backup_max_files is 2"), "{error}");

    // A description in which one thing is not as in the snapshot.
    let described = |path: &str| Path::new(path).with_extension("json");
    let own: Value = serde_json::from_slice(&std::fs::read(described(&file)).unwrap()).unwrap();
    std::fs::write(described(copied), own.to_string()).unwrap();
    stdout(&vtopctl(&check, &audit).await);
    for (name, wrong) in [
        ("kind", serde_json::json!("notes")),
        ("bytes", serde_json::json!(1_000)),
        ("blake3", serde_json::json!("00")),
        ("cluster_id", serde_json::json!(Uuid::from_u128(1))),
        ("last_index", serde_json::json!(1_000)),
        ("last_term", serde_json::json!(1_000)),
        ("feature_level", serde_json::json!(1_000)),
        ("records", serde_json::json!(1_000)),
        ("ranges", serde_json::json!(1_000)),
        ("voters", serde_json::json!([1, 2])),
        ("outgoing_voters", serde_json::json!([2])),
        ("learners", serde_json::json!([2])),
    ] {
        let mut other = own.clone();
        other[name] = wrong.clone();
        std::fs::write(described(copied), other.to_string()).unwrap();
        let error = refused(&vtopctl(&check, &audit).await);
        assert!(error.contains("does not belong to it"), "{error}");
        assert!(error.contains(&format!("`{name}` is {wrong}")), "{error}");
    }
    // Something else in its place, which is not read to its end.
    std::fs::write(described(copied), vec![b' '; (1 << 20) + 1]).unwrap();
    let error = refused(&vtopctl(&check, &audit).await);
    assert!(error.contains("more than 1048576 bytes"), "{error}");
    std::fs::remove_file(described(copied)).unwrap();
    std::os::unix::fs::symlink("/dev/zero", described(copied)).unwrap();
    let error = refused(&vtopctl(&check, &audit).await);
    assert!(error.contains("it is not a regular file"), "{error}");
    std::fs::remove_file(described(copied)).unwrap();

    let mut other = own;
    other["format"] = serde_json::json!(2);
    std::fs::write(described(copied), other.to_string()).unwrap();
    let text = stdout(&vtopctl(&check, &audit).await);
    assert!(text.contains("of a later release"), "{text}");
    std::fs::remove_file(described(copied)).unwrap();

    let whole = std::fs::read(&file).unwrap();
    let mut damaged = whole.clone();
    damaged[whole.len() / 2] ^= 1;
    for (what, bytes) in [
        ("damaged", damaged.as_slice()),
        ("cut", &whole[..whole.len() - 1]),
        ("empty", &[][..]),
        ("another file", &b"{}"[..]),
    ] {
        std::fs::write(&copy, bytes).unwrap();
        let error = refused(&vtopctl(&check, &audit).await);
        assert!(error.contains("not a whole backup"), "{what}: {error}");
    }
    let error = refused(&vtopctl(&["meta", "backup", "verify", "/dev/null"], &audit).await);
    assert!(error.contains("not a regular file"), "{error}");

    // Each request left the client's record, and no check did.
    let records = records(&audit);
    let outcomes: Vec<_> = records
        .iter()
        .map(|record| {
            assert_eq!(record["action"], "cluster.backup", "{record}");
            assert_eq!(record["stage"], "client", "{record}");
            record["outcome"].as_str().unwrap()
        })
        .collect();
    assert_eq!(outcomes, ["failure", "success", "success", "failure"]);
    assert_eq!(records[1]["params"]["file"], file.as_str());
    assert_eq!(
        records[1]["params"]["state_index"],
        written["last_index"].to_string()
    );
    assert!(records[3]["reason"]
        .as_str()
        .unwrap()
        .contains("backup_max_files"));
}

/// A metadata node of an older release answers any kind it does not know with
/// its number. The command says what that means.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_predates_backups_is_named_as_the_reason() {
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = client_config(dir.path(), listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            while let Ok(request) = read_frame(&mut stream).await {
                let refusal = AdminError {
                    message: TransportError::UnexpectedKind(request.kind).to_string(),
                    not_leader: None,
                };
                let frame = VtpmFrame {
                    kind: KIND_ADMIN_ERROR,
                    payload: refusal.encode().unwrap(),
                };
                if write_frame(&mut stream, &frame).await.is_err() {
                    break;
                }
            }
        }
    });
    let config = config.display().to_string();
    let audit = dir.path().join("audit.jsonl");
    let out = vtopctl(&["meta", "backup", "--config", &config], &audit).await;
    let error = refused(&out);
    assert!(error.contains("no backup was written"), "{error}");
    assert!(
        error.contains("Upgrade every metadata node first"),
        "{error}"
    );
}

/// `--config` is for the request, and `verify` needs none.
#[tokio::test]
async fn the_arguments_of_the_request_and_of_the_check_do_not_mix() {
    let dir = tempfile::tempdir().unwrap();
    let audit = dir.path().join("audit.jsonl");
    for args in [
        &["meta", "backup"][..],
        &["meta", "backup", "--config", "x.yaml", "verify", "y.vmsnap"],
        &["meta", "backup", "verify"],
    ] {
        let out = vtopctl(args, &audit).await;
        assert_eq!(out.status.code(), Some(2), "{args:?}");
    }
    assert!(records(&audit).is_empty());
}

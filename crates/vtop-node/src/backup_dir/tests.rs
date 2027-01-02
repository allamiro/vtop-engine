use super::*;
use crate::colocated::ColocatedNodeConfig;
use std::sync::mpsc::channel;
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_meta::transport::{AdminHandler, TransportError};
use vtop_meta::{start_meta_node, MetaNodeTimers, PeerDirectory};

fn meta_yaml(data: &Path, extra: &str) -> String {
    format!(
        "node_id: 1\n\
         cluster_id: 11111111-2222-3333-4444-555555555555\n\
         data_dir: \"{}\"\n\
         peer_listen: 127.0.0.1:9100\n\
         admin_listen: 127.0.0.1:9200\n{extra}",
        data.display()
    )
}

/// A metadata node with `extra` in its configuration, and its data in `data`.
fn meta_with(data: &Path, extra: &str) -> MetaNodeConfig {
    serde_yaml::from_str(&meta_yaml(data, extra)).unwrap()
}

fn key(path: &Path) -> String {
    format!("backup_dir: \"{}\"\n", path.display())
}

fn is_within<T: std::fmt::Debug>(judged: &Result<T, String>) -> bool {
    judged
        .as_ref()
        .is_err_and(|why| why.contains("within each other"))
}

#[test]
fn the_backup_directory_is_absolute_and_away_from_the_data() {
    let data = Path::new("/var/lib/vtop/meta");
    assert_eq!(meta_with(data, "").backup_dir(), Ok(None));
    let beside = Path::new("/var/lib/vtop/backups");
    assert_eq!(
        meta_with(data, &key(beside)).backup_dir(),
        Ok(Some(BackupDir {
            path: beside.into(),
            max_files: 16,
        }))
    );
    let more = format!("{}backup_max_files: 40\n", key(beside));
    let more = meta_with(data, &more).backup_dir().unwrap().unwrap();
    assert_eq!(more.max_files, 40);

    let none = meta_with(data, "backup_max_files: 0\n").backup_dir();
    assert!(none.unwrap_err().contains("at least 1"));
    let relative = meta_with(data, "backup_dir: backups\n").backup_dir();
    assert!(relative.unwrap_err().contains("must be an absolute path"));
    // A name that begins like the other one is no path within it.
    let like = Path::new("/var/lib/vtop/meta-backups");
    assert!(meta_with(data, &key(like)).backup_dir().is_ok());
    for within in [
        "/var/lib/vtop/meta",
        "/var/lib/vtop/meta/backups",
        "/var/lib/vtop/./other/../meta/backups",
        "/var/lib/vtop",
        "/",
    ] {
        let refused = meta_with(data, &key(Path::new(within))).backup_dir();
        assert!(is_within(&refused), "{within}: {refused:?}");
    }
    // Where the process was started counts for a path that is not absolute.
    let here = std::env::current_dir().unwrap().join("meta/backups");
    let refused = meta_with(Path::new("meta"), &key(&here)).backup_dir();
    assert!(is_within(&refused), "{refused:?}");
}

/// What the paths alone do not show.
#[tokio::test]
async fn a_symlink_into_the_data_is_found() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("meta");
    std::fs::create_dir(&data).unwrap();
    let link = root.path().join("link");
    std::os::unix::fs::symlink(&data, &link).unwrap();
    let parent = root.path().join("parent");
    std::os::unix::fs::symlink(root.path(), &parent).unwrap();
    for path in [
        link.clone(),
        link.join("backups"),
        link.join("not/yet"),
        parent.join("not-yet/../meta/backups"),
    ] {
        let config = meta_with(&data, &key(&path));
        assert!(config.backup_dir().is_ok(), "{}", path.display());
        let refused = judge(&config).await.map(drop);
        assert!(is_within(&refused), "{}: {refused:?}", path.display());
    }
    let mut config = meta_with(&root.path().join("elsewhere"), &key(&link));
    assert!(judge(&config).await.is_ok());
    // And so for the directory of the data role.
    config.data_role_dir = Some(data);
    let refused = judge(&config).await.map(drop);
    assert!(is_within(&refused), "{refused:?}");
}

/// A node with both roles refuses a directory within the one of its data role,
/// before either role has a port.
#[tokio::test]
async fn the_backups_are_not_in_the_directory_of_the_data_role() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("data");
    let config = |backups: &Path| -> ColocatedNodeConfig {
        let indent = |yaml: String| yaml.replace('\n', "\n  ");
        let meta = indent(meta_yaml(&root.path().join("meta"), &key(backups)));
        let data = indent(format!(
            "role: standalone\n\
             node_uuid: aaaaaaaa-0000-0000-0000-0000000000a1\n\
             cluster_id: 11111111-2222-3333-4444-555555555555\n\
             data_dir: \"{}\"\n\
             fencing_epoch: 1\n\
             range: {{ topic: t, topic_epoch: 1, range_id: aaaaaaaa-0000-0000-0000-0000000000d0, range_generation: 0 }}\n\
             segment_id: aaaaaaaa-0000-0000-0000-0000000000e0\n\
             replica_tls: {{ ca: ca.pem, cert: node.pem, key: node-key.pem }}\n",
            data.display()
        ));
        serde_yaml::from_str(&format!("meta:\n  {meta}\ndata:\n  {data}\n")).unwrap()
    };
    let run = |config| async {
        let (_stop, stopping) = tokio::sync::watch::channel(false);
        let run = crate::colocated::run(config, stopping);
        let ended = tokio::time::timeout(Duration::from_secs(60), run).await;
        ended.expect("it does not start")
    };
    for within in [data.join("backups"), data.clone(), root.path().to_owned()] {
        let refused = run(config(&within)).await;
        assert!(is_within(&refused), "{}: {refused:?}", within.display());
        assert!(!data.exists(), "a role was started");
    }
}

/// The keys as the operator's page shows them.
#[test]
fn the_backup_keys_in_the_docs_are_what_a_node_takes() {
    let page =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/operate/backup-and-recovery.md");
    let page = std::fs::read_to_string(page).unwrap();
    let snippet = page
        .split("```yaml\n")
        .skip(1)
        .filter_map(|rest| rest.split("```").next())
        .find(|block| block.contains("backup_dir:"))
        .expect("the page shows the keys");
    assert_eq!(
        meta_with(Path::new("/var/lib/vtop"), snippet).backup_dir(),
        Ok(Some(BackupDir {
            path: "/var/backups/vtop-meta".into(),
            max_files: 16,
        }))
    );
}

#[test]
fn a_backup_directory_that_will_not_do_is_warned_about() {
    let root = tempfile::tempdir().unwrap();
    let data = [root.path().to_owned()];
    let missing = root.path().join("none");
    let said = warning(&missing, &data).unwrap();
    assert!(said.contains("does not create it"), "{said}");
    assert!(!missing.exists());

    std::fs::write(&missing, "").unwrap();
    let said = warning(&missing, &data).unwrap();
    assert!(said.contains("is not a directory"), "{said}");

    let backups = root.path().join("backups");
    std::fs::create_dir(&backups).unwrap();
    let said = warning(&backups, &data).unwrap();
    assert!(said.contains("lost with it"), "{said}");
}

/// A mount that does not answer keeps no voter from starting. It refuses backups
/// until the mount answers, and then takes them, if the directory will do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_starts_while_the_disk_for_backups_does_not_answer() {
    let (data, backups) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let node = start_meta_node(
        &Env::real(),
        data.path(),
        Uuid::from_u128(7),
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
    let long = Duration::from_secs(20);
    node.consensus
        .raft()
        .wait(Some(long))
        .metrics(|m| m.current_leader == Some(1), "the only voter leads")
        .await
        .unwrap();
    let dir = BackupDir {
        path: backups.path().into(),
        max_files: 2,
    };
    let refusal = || async {
        match node.consensus.backup().await {
            Ok(written) => Err(written),
            Err(TransportError::Refused(why)) => Ok(why),
            Err(other) => panic!("{other}"),
        }
    };
    for (found, usable) in [(Err("it is no good".to_owned()), false), (Ok(None), true)] {
        let (answer, answers) = channel::<Found>();
        let patience = Duration::from_millis(100);
        let judged = judge_within(patience, dir.clone(), move || answers.recv().unwrap());
        let judged = tokio::time::timeout(long, judged).await;
        let judged = judged.expect("the start goes on").unwrap();
        assert!(matches!(judged, Judged::Silent(..)));
        judged.hand_to(&node.consensus);
        let why = refusal().await.unwrap();
        assert!(why.contains("does not answer"), "{why}");

        answer.send(found).unwrap();
        let settled = async {
            loop {
                match refusal().await {
                    Ok(why) if why.contains("does not answer") => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    other => break other,
                }
            }
        };
        match tokio::time::timeout(long, settled).await.unwrap() {
            Ok(why) => assert!(!usable && why.contains("it is no good"), "{why}"),
            Err(written) => assert!(usable && written.held == 1, "{written:?}"),
        }
    }
    node.consensus.raft().shutdown().await.unwrap();
}

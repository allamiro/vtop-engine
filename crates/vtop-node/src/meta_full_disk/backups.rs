//! `vtopctl meta backup` against a running metadata node, and with a full disk.

use super::{envelope, Cluster, PATIENCE};
use std::path::Path;
use std::time::Instant;
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_meta::storage::backup::read_backup;
use vtop_meta::{MetadataCommand, MetadataResponse};

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// The node writes the backup where its own configuration says, and nowhere
/// before it says so. When the disk is full the request fails and leaves
/// nothing, and the voter goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_writes_backups_where_it_is_configured_to_and_survives_a_full_disk() {
    let mut cluster = Cluster::start(1).await;
    let ask = |cluster: &Cluster, nth: u128| {
        let client = cluster.client();
        async move {
            tokio::time::timeout(PATIENCE, client.backup(Uuid::from_u128(nth)))
                .await
                .expect("an answer")
        }
    };
    let refused = ask(&cluster, 1).await.unwrap_err().to_string();
    assert!(refused.contains("no backup_dir is configured"), "{refused}");

    let dir = tempfile::tempdir().unwrap();
    let voter = &mut cluster.voters[0];
    voter.kill();
    voter
        .yaml
        .push_str(&format!("backup_dir: \"{}\"\n", dir.path().display()));
    voter.start();
    let until = Instant::now() + PATIENCE;
    let first = loop {
        // Not ready, or not the leader yet.
        match ask(&cluster, 2).await {
            Ok(first) => break first,
            Err(error) => assert!(Instant::now() < until, "{error}"),
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    assert_eq!(Path::new(&first.path).parent(), Some(dir.path()));
    let held = read_backup(&Env::real(), Path::new(&first.path)).unwrap();
    assert_eq!(
        (held.last_index, held.blake3),
        (first.last_index, first.blake3)
    );
    assert_eq!(held.summary.ranges, 1);
    let whole = names(dir.path());
    assert_eq!(whole.len(), 2, "{whole:?}");

    let voter = &cluster.voters[0];
    voter.disk.fill();
    let failed = ask(&cluster, 3).await.unwrap_err().to_string();
    assert!(failed.contains("could not write the backup"), "{failed}");
    assert!(failed.contains("no space left"), "{failed}");
    assert_eq!(names(dir.path()), whole);
    voter.disk.give_space();

    let answer = cluster
        .propose(MetadataCommand::CreateTopic {
            env: envelope(),
            name: "after".to_owned(),
            topic_uuid: Uuid::new_v4(),
            root_range_uuid: Uuid::new_v4(),
        })
        .await;
    assert!(
        matches!(answer, MetadataResponse::TopicCreated { .. }),
        "{answer:?}"
    );
    let second = ask(&cluster, 4).await.unwrap();
    assert!(second.last_index > first.last_index);
    assert_eq!((second.ranges, second.held, second.max_files), (2, 2, 16));
}

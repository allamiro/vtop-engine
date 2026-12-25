//! A range whose epoch history has no room left (#727), and what is left to do
//! then. Every replica records every change of leader, so all of them reach the
//! limit together.

use super::*;
use std::path::{Path, PathBuf};
use vtop_broker::kept_dispute::{sidecar_path, KeptDisputeRecord};

const FULL: u64 = MAX_REPLICA_EPOCH_STARTS as u64;
/// Every file of a replica's epoch history has this name or begins with it.
const HISTORY: &str = "fencing-epochs";

impl Cluster {
    fn history_file(&self, node: usize) -> (Env, PathBuf) {
        let path = Path::new(DATA_DIR).join(HISTORY);
        (self.disks[node].env(SEED), path)
    }

    /// Put `epochs` on the disk of `node`, which is down, as its history.
    fn write_history(&self, node: usize, epochs: &[EpochStart]) {
        let mut bytes = b"VTOPFNC1\x00\x01".to_vec();
        for entry in epochs {
            bytes.extend_from_slice(&entry.epoch.to_be_bytes());
            bytes.extend_from_slice(&entry.start_offset.to_be_bytes());
        }
        let (env, path) = self.history_file(node);
        let mut file = env.storage.open(&path, OpenMode::CreateNew).unwrap();
        file.write_all(&bytes).unwrap();
        file.sync_data().unwrap();
        env.storage.sync_dir(DATA_DIR.as_ref()).unwrap();
    }

    /// Take the history of `node`, which is down, off its disk: every file whose
    /// name begins with [`HISTORY`], as the runbook says.
    fn remove_history(&self, node: usize) {
        let env = self.disks[node].env(SEED);
        for entry in env.storage.read_dir(DATA_DIR.as_ref()).unwrap() {
            let name = entry.path.file_name().unwrap().to_string_lossy();
            if name.starts_with(HISTORY) {
                env.storage.remove_file(&entry.path).unwrap();
            }
        }
        env.storage.sync_dir(DATA_DIR.as_ref()).unwrap();
    }

    /// Leave a dispute over the records from `from` on the disk of `node`, which
    /// is down, as the fence of a candidate that lacks them leaves it.
    fn dispute(&self, node: usize, fence_epoch: u64, from: u64) {
        let (env, path) = self.history_file(node);
        let mut history = FencingEpochJournal::open_in(&env, &path).unwrap();
        let suffix_epoch = history.epoch_owning(from).unwrap();
        history
            .record_kept_dispute(KeptDisputeRecord {
                fence_epoch,
                from,
                suffix_epoch,
                caller_tail: 0,
            })
            .unwrap();
        assert!(env.storage.exists(&sidecar_path(&path)).unwrap());
    }

    /// The replica of the last promotion that metadata lists as established.
    fn last_established(&self) -> usize {
        let chain = self
            .metadata
            .read(|state, _| state.range_transitions(TOPIC, RANGE, 0, usize::MAX));
        let last = chain.iter().rev().find(|transition| {
            matches!(
                transition.outcome,
                TransitionOutcome::Reported {
                    outcome: PromotionOutcome::Established { .. },
                    ..
                }
            )
        });
        let holder = last.expect("somebody has led").holder_to;
        (0..3).find(|node| node_id(*node) == holder).unwrap()
    }

    /// `vtopctl node promote-unproven --replica <node>`.
    fn attest(&self, node: usize) {
        let (_, answer) = self
            .metadata
            .apply(&MetadataCommand::AttestUnprovenPromotion {
                env: CommandEnvelope {
                    request_id: Uuid::new_v4(),
                    issued_at_ms: wall_ms(),
                },
                topic_uuid: TOPIC,
                range_uuid: RANGE,
                replica_node_uuid: node_id(node),
                operator: "a test".to_owned(),
            });
        assert!(
            !matches!(answer, MetadataResponse::Rejected(_)),
            "{answer:?}"
        );
    }
}

/// The range has had as many leaders as a history holds, less one. The next
/// leader fits, and the one after it breaks the history of every replica that
/// is up, and of the third as soon as it is back. Nobody can lead any more.
///
/// An operator's attestation alone does not help: the promotion is made, and
/// the history stays broken. It helps a replica whose history was taken away
/// while everything was down: its log is then the range's history, in one
/// entry, and with that history on the others the range changes leader again.
/// That is so too when a candidate had disputed some of its records.
#[tokio::test(start_paused = true)]
async fn a_full_epoch_history_leaves_the_range_without_a_leader() {
    let _clock = virtual_clock::follow();
    let mut cluster = Cluster::new();
    for grant in 1..FULL {
        assert_eq!(cluster.metadata.grant(node_id(grant as usize % 3)), grant);
        tokio::time::sleep(2 * CONFIG.lease_duration).await;
    }
    let past: Vec<_> = (1..FULL)
        .map(|epoch| EpochStart {
            epoch,
            start_offset: 0,
        })
        .collect();
    for node in 0..3 {
        cluster.write_history(node, &past);
        cluster.start(node);
        let fill = cluster.replica(node).journal_fill().epoch_history;
        assert!((0.75..1.0).contains(&fill), "{fill}");
    }
    let last = cluster
        .leader_after(FULL - 1, 4 * CONFIG.lease_duration)
        .await
        .expect("there is room for one more leader");
    assert_eq!(last.fencing_epoch, FULL);
    for node in 0..3 {
        cluster.send(last, node, 0..RECORDS);
        let replica = cluster.replica(node);
        assert_eq!(replica.journal_fill().epoch_history, 1.0);
        assert!(!replica.epoch_history_broken());
    }

    let long = 100 * CONFIG.lease_duration;
    cluster.kill(last.node).await;
    assert_eq!(cluster.leader_after(FULL, long).await, None);
    cluster.start(last.node);
    assert_eq!(cluster.leader_after(FULL, long).await, None);
    for node in 0..3 {
        assert!(cluster.replica(node).epoch_history_broken(), "node {node}");
        assert_eq!(cluster.replica(node).next_offset(), RECORDS);
    }

    let named = HEALTHY;
    cluster.attest(named);
    let attested = cluster
        .leader_after(FULL, long)
        .await
        .expect("an attested promotion");
    assert_eq!(attested.node, named);
    assert!(cluster.replica(named).epoch_history_broken());

    for node in 0..3 {
        cluster.kill(node).await;
    }
    tokio::time::sleep(2 * CONFIG.lease_duration).await;
    cluster.dispute(named, attested.fencing_epoch, RECORDS - 2);
    cluster.remove_history(named);
    for node in 0..3 {
        cluster.start(node);
    }
    cluster.attest(named);
    let led = cluster
        .leader_after(attested.fencing_epoch, long)
        .await
        .expect("a leader with a new history");
    assert_eq!((led.node, led.committed_offset), (named, Some(RECORDS)));
    let history = cluster.replica(named).epoch_starts();
    assert_eq!(
        history,
        [EpochStart {
            epoch: led.fencing_epoch,
            start_offset: 0
        }]
    );
    assert!(cluster.replica(named).journal_fill().epoch_history < 0.001);

    // What a repair from this leader installs: its records, which the others
    // hold already, and its history.
    for node in (0..3).filter(|node| *node != named) {
        cluster.kill(node).await;
        cluster.remove_history(node);
        cluster.write_history(node, &history);
        cluster.start(node);
    }
    cluster.kill(named).await;
    let next = cluster
        .leader_after(led.fencing_epoch, long)
        .await
        .expect("the next change of leader needs no attestation");
    assert_ne!(next.node, named);
    assert_eq!(next.committed_offset, Some(RECORDS));
}

/// Which replica to name. An old leader holds the most, but the records past
/// the third were never acknowledged, and it lacks two that the next leader
/// acknowledged with the other replica. The last promotion that metadata lists
/// as established names the replica that has them, and the longer log of the
/// old leader does not stop it.
#[tokio::test(start_paused = true)]
async fn the_last_established_leader_holds_what_was_acknowledged_and_the_longest_log_does_not() {
    const COMMON: u64 = 3;
    let _clock = virtual_clock::follow();
    let lease = CONFIG.lease_duration;
    let mut cluster = Cluster::new();
    cluster.start(LOST);
    tokio::time::sleep(CONFIG.poll_interval / 2).await;
    cluster.start(HEALTHY);
    cluster.start(BROKEN);
    let old = cluster.leader_after(0, 2 * lease).await.expect("a leader");
    assert_eq!(old.node, LOST, "precondition");
    for node in 0..3 {
        cluster.send(old, node, 0..COMMON);
    }
    cluster.send(old, LOST, COMMON..COMMON + 10);
    cluster.kill(LOST).await;
    let last = cluster
        .leader_after(old.fencing_epoch, 4 * lease)
        .await
        .expect("the other two are a majority");
    for node in [HEALTHY, BROKEN] {
        cluster.send(last, node, COMMON..RECORDS);
        cluster.kill(node).await;
    }

    for disk in &cluster.disks {
        break_the_epoch_history(&disk.env(SEED));
    }
    let named = cluster.last_established();
    assert_eq!(named, last.node);
    cluster.remove_history(named);
    for node in 0..3 {
        cluster.start(node);
    }
    assert_eq!(cluster.replica(LOST).next_offset(), COMMON + 10);
    cluster.attest(named);
    let led = cluster
        .leader_after(last.fencing_epoch, 100 * lease)
        .await
        .expect("the attested replica leads");
    assert_eq!((led.node, led.committed_offset), (named, Some(RECORDS)));
    assert_eq!(cluster.replica(named).next_offset(), RECORDS);
}

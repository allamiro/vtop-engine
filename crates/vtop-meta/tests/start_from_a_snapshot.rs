//! What a metadata node needs in its directory to go on from a snapshot alone,
//! with a membership of one new node and no log: a group that lost every voter
//! would have to begin like that.
//!
//! No command does this, and none of it is supported. The tests hold what the
//! pinned Raft library needs, so that a change of the library shows here:
//!
//! * the snapshot file, with the new membership in its header, and
//! * `meta.hardstate` with a term that is not below the one of the snapshot, and
//!   no vote.
//!
//! The log is then empty, and after the first write it begins right behind the
//! snapshot. What lies before it the node takes from the snapshot, and saves that
//! in `meta.purged` itself.
//!
//! Without the second file the node begins at term 0. It elects itself, but an
//! entry of its first term comes *before* the snapshot in the order of the log,
//! so nothing is ever committed.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_meta::{
    start_meta_node, CommandEnvelope, HardState, HardStateFile, MembershipLogId, MetaKey,
    MetaMembership, MetaNode, MetaNodeId, MetaNodeTimers, MetaSnapshots, MetaStateMachine,
    MetaStorage, MetadataCommand, PeerDirectory,
};

const CLUSTER: Uuid = Uuid::from_u128(0x5a7e);
/// The only member after the restart. The old group never had this id.
const NEW_NODE: u64 = 41;
/// The snapshot covers this many entries.
const COVERED: u64 = 30;
/// How long the node may take to lead and commit. Far more than it needs.
const PATIENCE: Duration = Duration::from_secs(60);
/// Longer than sixteen of the longest election timeouts.
const LONG_ENOUGH_TO_FAIL: Duration = Duration::from_secs(10);

fn create_topic(number: u64) -> MetadataCommand {
    let number = u128::from(number);
    MetadataCommand::CreateTopic {
        env: CommandEnvelope {
            request_id: Uuid::from_u128(number),
            issued_at_ms: 1_750_000_000_000,
        },
        name: format!("topic-{number}"),
        topic_uuid: Uuid::from_u128((1 << 64) | number),
        root_range_uuid: Uuid::from_u128((2 << 64) | number),
    }
}

fn holds_topic(state: &MetaStateMachine, number: u64) -> bool {
    let topic_uuid = Uuid::from_u128((1 << 64) | u128::from(number));
    state.record(&MetaKey::Topic { topic_uuid }).is_some()
}

/// Put a snapshot into `dir` that ends in `term` and names [`NEW_NODE`] alone.
fn put_snapshot(dir: &Path, term: u64, membership_log_id: Option<MembershipLogId>) {
    let mut state = MetaStateMachine::new();
    for index in 1..=COVERED {
        state.apply(index, &create_topic(index));
    }
    let membership = MetaMembership {
        voters: vec![MetaNodeId(NEW_NODE)],
        ..MetaMembership::default()
    };
    MetaSnapshots::open_in(&Env::real(), dir, CLUSTER)
        .unwrap()
        .write(
            COVERED,
            term,
            membership,
            "from-a-copy",
            &state.encode_snapshot().unwrap(),
            membership_log_id,
        )
        .unwrap();
}

fn put_term_without_a_vote(dir: &Path, term: u64) {
    HardStateFile::open_in(&Env::real(), dir.join("meta.hardstate"))
        .unwrap()
        .save(HardState::unvoted(term))
        .unwrap();
}

/// The membership is as old as the newest entry, which is what a tool that
/// writes the new membership into the header would have to say.
fn of_the_last_entry(term: u64) -> Option<MembershipLogId> {
    Some(MembershipLogId {
        term,
        index: COVERED,
    })
}

fn files(dir: &Path) -> BTreeSet<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

async fn start(dir: &Path) -> MetaNode {
    start_meta_node(
        &Env::real(),
        dir,
        CLUSTER,
        NEW_NODE,
        PeerDirectory::new(),
        None,
        MetaNodeTimers::default(),
    )
    .await
    .unwrap()
}

/// Write one topic as soon as the node leads. False when none was committed
/// within `patience`.
async fn commits(node: &MetaNode, number: u64, patience: Duration) -> bool {
    let write = async {
        loop {
            let leads = node.consensus.observe().current_leader == Some(MetaNodeId(NEW_NODE));
            // An error says that the node does not lead, or that its Raft core
            // has ended. Both are "not committed" here.
            if leads
                && node
                    .consensus
                    .raft()
                    .client_write(create_topic(number))
                    .await
                    .is_ok()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(patience, write).await.is_ok()
}

async fn stop(node: MetaNode) {
    // The error is that the core has ended already.
    let _ = node.consensus.raft().shutdown().await;
}

/// The node leads, commits, and after a restart leads and commits again, with
/// all that the snapshot held.
async fn goes_on(dir: &Path, covered_term: u64, first_term: u64) {
    let node = start(dir).await;
    assert!(
        commits(&node, COVERED + 1, PATIENCE).await,
        "{:?}",
        node.consensus.observe()
    );
    let seen = node.consensus.observe();
    assert!(seen.current_term >= first_term, "{seen:?}");
    assert_eq!((seen.voters, seen.learners), (1, 0), "{seen:?}");
    stop(node).await;

    let node = start(dir).await;
    assert!(
        commits(&node, COVERED + 2, PATIENCE).await,
        "after a restart: {:?}",
        node.consensus.observe()
    );
    stop(node).await;

    let storage = MetaStorage::open_in(&Env::real(), dir, CLUSTER).unwrap();
    let purged = storage.last_purged().expect("the node saved it");
    assert_eq!((purged.term, purged.index), (covered_term, COVERED));
    for number in 1..=COVERED + 2 {
        assert!(holds_topic(storage.state(), number), "topic {number}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_and_a_term_are_enough() {
    let dir = tempfile::tempdir().unwrap();
    put_snapshot(dir.path(), 7, of_the_last_entry(7));
    put_term_without_a_vote(dir.path(), 7);
    let snapshot = format!("snapshot-{COVERED:020}-{:020}.vmsnap", 7);
    assert_eq!(
        files(dir.path()),
        BTreeSet::from([snapshot, "meta.hardstate".to_owned()])
    );
    goes_on(dir.path(), 7, 8).await;
}

/// A snapshot of version 1 does not say which entry the membership is from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_log_id_of_the_membership_may_be_missing() {
    let dir = tempfile::tempdir().unwrap();
    put_snapshot(dir.path(), 7, None);
    put_term_without_a_vote(dir.path(), 7);
    goes_on(dir.path(), 7, 8).await;
}

/// The group never had a second election, which no tool may count on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_of_the_first_term_is_enough_alone() {
    let dir = tempfile::tempdir().unwrap();
    put_snapshot(dir.path(), 1, of_the_last_entry(1));
    assert_eq!(files(dir.path()).len(), 1);
    goes_on(dir.path(), 1, 1).await;
}

/// The node starts and elects itself, and that is where it ends: see the top of
/// this file. A debug build of the Raft library stops with an assertion, and a
/// release build waits for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_of_a_later_term_is_not_enough_alone() {
    let dir = tempfile::tempdir().unwrap();
    // More elections than the node holds in the time of this test.
    put_snapshot(dir.path(), 10_000, of_the_last_entry(10_000));
    let node = start(dir.path()).await;
    assert!(
        !commits(&node, COVERED + 1, LONG_ENOUGH_TO_FAIL).await,
        "a node without a term committed a write: {:?}",
        node.consensus.observe()
    );
    stop(node).await;
}

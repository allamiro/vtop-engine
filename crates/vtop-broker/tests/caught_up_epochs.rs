//! A follower files the records a new leader catches it up on under the
//! epochs that WROTE them, so its epoch history equals the leader's (#640).
//!
//! The failure: a follower adopted a new epoch at its own tail. When it was
//! behind, the records the new leader then sent it were filed under the new
//! epoch, while the leader filed the same bytes under the epoch that wrote
//! them. The two histories diverged below both tails, so since #577 every
//! later fence answer between them was Unknown and never counted, and after a
//! second failover no candidate could be established.
//!
//! The sequence is the #611 one the promotion crash sweep found it in:
//!
//! 1. Epoch 18 writes 0..5 to R and C, and 5..10 to R only.
//! 2. Metadata grants 19 to C. C fences itself and R; R keeps 5..10 and
//!    refuses C its vote.
//! 3. Metadata grants 20 to R. R fences itself and C, which adopted 20 at its
//!    tail, 5.
//! 4. R catches C up on 5..10 and writes its first epoch-20 record at 10.

use std::path::Path;
use std::sync::Arc;
use tempfile::TempDir;
use uuid::Uuid;
use vtop_broker::fencing_epochs::{
    clamp_lineage, compare_lineages, EpochStart, FencingEpochJournal, Lineage,
};
use vtop_broker::replication::{
    ClusterCommittedOffset, HighestEpoch, InProcessFollower, ReplicaEpochs, ReplicaPeerServer,
    ReplicaStatusClient,
};
use vtop_broker::{MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::{ActiveSegment, KeyRange, RangeLineage, SegmentConfig, SegmentDescriptor};
use vtop_protocol::{
    read_frame, write_frame, Message, ProduceRecord, ProtocolLimits, RangeIdentity,
    ReplicaAppendRequest, ReplicaEpochHistoryRequest, ReplicaEpochStart, WireFrame,
    REPLICA_HIGHEST_EPOCH_STREAM, REPLICA_HIGHEST_EPOCH_UNKNOWN,
};

const OLD_EPOCH: u64 = 18;
const C_EPOCH: u64 = 19;
const R_EPOCH: u64 = 20;
const SHARED: u64 = 5;
const R_TAIL: u64 = 10;

fn range_identity() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn segment_at(dir: &Path) -> ActiveSegment {
    let path = dir.join("range.active");
    if path.exists() {
        return ActiveSegment::recover(path).unwrap();
    }
    let range = range_identity();
    ActiveSegment::create(
        path,
        SegmentDescriptor {
            segment_id: Uuid::from_u128(0xE1),
            topic: range.topic.clone(),
            topic_epoch: range.topic_epoch,
            lineage: RangeLineage {
                range_id: range.range_id,
                generation: range.range_generation,
                key_range: KeyRange::full(),
                parents: Vec::new(),
            },
            base_offset: 0,
        },
        SegmentConfig::default(),
    )
    .unwrap()
}

struct Replica {
    dir: TempDir,
    id: Uuid,
    meta: MetaFencingEpoch,
    node: Arc<InProcessFollower>,
}

impl Replica {
    fn new(id: u128) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let id = Uuid::from_u128(id);
        let (meta, node) = Self::open(dir.path(), id);
        Self {
            dir,
            id,
            meta,
            node,
        }
    }

    /// Open the replica from its directory the way `data_node` does.
    fn open(dir: &Path, id: Uuid) -> (MetaFencingEpoch, Arc<InProcessFollower>) {
        Self::open_holding(dir, id, OLD_EPOCH)
    }

    /// Open already holding `held`, as a process does that reads its grant
    /// before it constructs the replica: no adoption runs.
    fn open_holding(dir: &Path, id: Uuid, held: u64) -> (MetaFencingEpoch, Arc<InProcessFollower>) {
        let meta = MetaFencingEpoch::new(held);
        let node = Arc::new(
            InProcessFollower::new(
                id,
                segment_at(dir),
                ProducerEpochJournal::open(dir.join("epochs")).unwrap(),
                range_identity(),
                held,
                meta.clone(),
                ClusterCommittedOffset::new(0),
            )
            .unwrap(),
        );
        node.set_fencing_epoch_journal(
            FencingEpochJournal::open(dir.join("fencing-epochs")).unwrap(),
        );
        (meta, node)
    }

    /// A process death and restart: nothing in memory survives, and the
    /// lease watcher adopts metadata's current grant.
    fn restart(self, granted: u64) -> Self {
        let replica = self.reopen();
        replica.grant(granted);
        replica
    }

    /// Reopen from disk with nothing adopted yet: what the replica answers
    /// before its lease watcher has run.
    fn reopen(self) -> Self {
        let Replica {
            dir,
            id,
            meta,
            node,
        } = self;
        // The old handles go before the same files are reopened.
        drop(node);
        drop(meta);
        let (meta, node) = Self::open(dir.path(), id);
        Replica {
            dir,
            id,
            meta,
            node,
        }
    }

    /// Reopen holding `held`, with the file of its epoch history lost.
    fn without_its_history(self, held: u64) -> Self {
        let Replica {
            dir,
            id,
            meta,
            node,
        } = self;
        drop(node);
        drop(meta);
        std::fs::remove_file(dir.path().join("fencing-epochs")).unwrap();
        let (meta, node) = Self::open_holding(dir.path(), id, held);
        Replica {
            dir,
            id,
            meta,
            node,
        }
    }

    /// Metadata grants `epoch` and this replica's lease watcher adopts it.
    fn grant(&self, epoch: u64) {
        self.meta.set(epoch);
        self.node.adopt_fencing_epoch(epoch);
    }

    fn append(&self, epoch: u64, offset: u64) {
        self.node
            .apply_append(&record(epoch, offset))
            .unwrap_or_else(|error| panic!("append at {offset} under {epoch}: {error:?}"));
    }
}

/// The record at `offset`, sent under `epoch`. One producer per record, so a
/// record resent under a newer epoch is the same record.
fn record(epoch: u64, offset: u64) -> ReplicaAppendRequest {
    ReplicaAppendRequest {
        range: range_identity(),
        fencing_epoch: epoch,
        leader_node_id: Uuid::from_u128(0xA0),
        expected_base_offset: offset,
        producer_id: Uuid::from_u128(0x1000 + u128::from(offset)),
        producer_epoch: 1,
        first_sequence: 0,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: format!("o{offset}").into_bytes(),
        }],
    }
}

fn starts(pairs: &[(u64, u64)]) -> Vec<EpochStart> {
    pairs
        .iter()
        .map(|&(epoch, start_offset)| EpochStart {
            epoch,
            start_offset,
        })
        .collect()
}

/// Steps 1 to 3 of the module docs: R is fenced at 20 and C has been fenced
/// by it, C still at 5.
fn up_to_the_fence_at_20() -> (Replica, Replica) {
    let r = Replica::new(0xB1);
    let c = Replica::new(0xB2);
    for offset in 0..SHARED {
        r.append(OLD_EPOCH, offset);
        c.append(OLD_EPOCH, offset);
    }
    for offset in SHARED..R_TAIL {
        r.append(OLD_EPOCH, offset);
    }

    // Epoch 19 goes to C, which is refused: R keeps 5..10.
    r.grant(C_EPOCH);
    c.meta.set(C_EPOCH);
    c.node.fence_locally(C_EPOCH).unwrap();
    let answer = r.node.fence(C_EPOCH, &c.node.epoch_starts()).unwrap();
    assert_eq!(
        answer.truncated_records, 0,
        "R keeps the records C lacks (#611)"
    );
    assert_eq!(answer.next_offset, R_TAIL);

    // Epoch 20 goes to R. C's watcher adopts it first, at C's tail.
    c.grant(R_EPOCH);
    r.meta.set(R_EPOCH);
    r.node.fence_locally(R_EPOCH).unwrap();
    c.node.fence(R_EPOCH, &r.node.epoch_starts()).unwrap();
    (r, c)
}

/// Step 4: R catches C up on 5..10, then writes its first record at 10.
fn catch_up_and_write(r: &Replica, c: &Replica) {
    for offset in SHARED..R_TAIL {
        c.append(R_EPOCH, offset);
    }
    r.append(R_EPOCH, R_TAIL);
    c.append(R_EPOCH, R_TAIL);
}

fn assert_c_files_like_r(r: &Replica, c: &Replica) {
    let leader = r.node.epoch_starts();
    let follower = c.node.epoch_starts();
    assert_eq!(
        leader,
        starts(&[(OLD_EPOCH, 0), (C_EPOCH, R_TAIL), (R_EPOCH, R_TAIL)]),
        "R files 5..10 under epoch 18, which wrote them"
    );
    assert_eq!(
        follower, leader,
        "after the catch-up C's history must equal the leader's: C holds the same bytes, and \
         before #640 it filed 5..10 under the epochs it adopted at its tail, 5"
    );
    let tail = c.node.next_offset();
    assert_eq!(tail, r.node.next_offset());
    assert_eq!(
        clamp_lineage(&follower, 0, tail),
        clamp_lineage(&leader, 0, tail),
        "every record either holds is attributed to the same epoch"
    );
    // The next failover compares exactly these. Diverged below both tails,
    // the answer would be Unknown and never counted (#577).
    assert_eq!(compare_lineages(&follower, &leader), Lineage::Agreed);
    assert_eq!(compare_lineages(&leader, &follower), Lineage::Agreed);
}

#[test]
fn after_a_catch_up_the_followers_history_equals_the_leaders() {
    let (r, c) = up_to_the_fence_at_20();
    catch_up_and_write(&r, &c);
    assert_c_files_like_r(&r, &c);
}

#[test]
fn at_the_fence_the_followers_adoptions_at_its_tail_own_nothing() {
    let (_r, c) = up_to_the_fence_at_20();
    assert_eq!(
        c.node.epoch_starts(),
        starts(&[(OLD_EPOCH, 0)]),
        "at the fence C owns nothing under 19 or 20: its adoptions at its tail were \
         provisional, and the leader's history says neither epoch wrote at 5"
    );
}

/// What `node` answers over the replica plane: to this release's client, and
/// the frame it sends to a request on `stream`, which is read as every release
/// before this one reads it.
fn asked(node: &Replica, stream: u64) -> (ReplicaEpochs, u64, Vec<ReplicaEpochStart>) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = ReplicaPeerServer::plaintext(node.id, node.node.clone());
        let (_stop, stopped) = tokio::sync::oneshot::channel();
        tokio::spawn(server.serve(listener, stopped));
        let known = ReplicaStatusClient::plaintext()
            .known_epochs(addr, "localhost", node.id, &range_identity())
            .await
            .unwrap();

        let limits = ProtocolLimits::default();
        let mut older = tokio::net::TcpStream::connect(addr).await.unwrap();
        let request = WireFrame {
            request_id: 1,
            stream_id: stream,
            message: Message::ReplicaEpochHistoryRequest(ReplicaEpochHistoryRequest {
                range: range_identity(),
            }),
        };
        write_frame(&mut older, &request, limits).await.unwrap();
        let reply = read_frame(&mut older, limits).await.unwrap();
        let reply = reply.expect("the replica closed the connection");
        let history = match reply.message {
            Message::ReplicaEpochHistoryResponse(response) => response.epoch_starts,
            other => panic!("not a history: {other:?}"),
        };
        (known, reply.stream_id, history)
    })
}

fn told(history: &[(u64, u64)], highest_epoch: HighestEpoch) -> ReplicaEpochs {
    let entry = |&(epoch, start_offset): &(u64, u64)| ReplicaEpochStart {
        epoch,
        start_offset,
    };
    ReplicaEpochs {
        epoch_starts: history.iter().map(entry).collect(),
        highest_epoch,
    }
}

/// Metadata restored from an older copy can grant an epoch again that this
/// replica was already fenced at. Its history does not name that epoch before
/// the leader has caught it up, so the answer tells it apart from the history.
#[test]
fn a_follower_tells_an_epoch_that_the_fence_took_out_of_its_history() {
    let (r, c) = up_to_the_fence_at_20();
    let behind = told(&[(OLD_EPOCH, 0)], HighestEpoch::AtLeast(R_EPOCH));
    let on_disk = |c: &Replica| {
        let (known, stream, history) = asked(c, REPLICA_HIGHEST_EPOCH_STREAM);
        assert_eq!(known, behind);
        // A reader that does not know the number sees the same history.
        assert_eq!((stream, &history), (R_EPOCH, &behind.epoch_starts));
        // On any other stream the answer is what it always was.
        for other in [0, 7] {
            let (_, stream, history) = asked(c, other);
            assert_eq!((stream, &history), (other, &behind.epoch_starts));
        }
    };
    on_disk(&c);
    // Before its lease watcher has told it anything.
    let c = c.reopen();
    on_disk(&c);

    let c = c.restart(R_EPOCH);
    catch_up_and_write(&r, &c);
    let caught_up = [(OLD_EPOCH, 0), (C_EPOCH, R_TAIL), (R_EPOCH, R_TAIL)];
    let (known, ..) = asked(&c, 0);
    assert_eq!(known, told(&caught_up, HighestEpoch::AtLeast(R_EPOCH)));
}

/// "None" is an answer. A replica that cannot tell does not give it.
#[test]
fn a_follower_tells_that_it_knows_no_epoch_only_if_that_is_so() {
    let new = Replica::new(0xB1).without_its_history(0);
    let (known, stream, _) = asked(&new, REPLICA_HIGHEST_EPOCH_STREAM);
    let none = told(&[], HighestEpoch::AtLeast(0));
    assert_eq!((known, stream), (none, 0));

    // Records, and no history of who wrote them.
    let c = Replica::new(0xB2);
    c.append(OLD_EPOCH, 0);
    let c = c.without_its_history(OLD_EPOCH);
    let (known, stream, _) = asked(&c, REPLICA_HIGHEST_EPOCH_STREAM);
    let unknown = told(&[], HighestEpoch::Unknown);
    assert_eq!((known, stream), (unknown, REPLICA_HIGHEST_EPOCH_UNKNOWN));
}

fn damage_the_leaders_history(node: &Replica) {
    let beside = node.dir.path().join("fencing-epochs.leader");
    let mut bytes = std::fs::read(&beside).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(&beside, bytes).unwrap();
}

/// The file with the leader's history names the epoch, and it is damaged. What
/// is left names 18, and the replica knows that this may not be all.
#[test]
fn a_follower_that_cannot_read_its_leaders_history_says_that_it_cannot_tell() {
    let (_r, c) = up_to_the_fence_at_20();
    damage_the_leaders_history(&c);
    let c = c.reopen();
    let (known, stream, history) = asked(&c, REPLICA_HIGHEST_EPOCH_STREAM);
    let unknown = told(&[(OLD_EPOCH, 0)], HighestEpoch::Unknown);
    assert_eq!(stream, REPLICA_HIGHEST_EPOCH_UNKNOWN);
    // An older reader sees the history that it always saw.
    assert_eq!(history, unknown.epoch_starts);
    assert_eq!(known, unknown);
}

/// A start finds the damaged file, and the metric says so. While the range has a
/// leader that is over at once: the leader opens its next session with a fence,
/// the fence brings its history, and that is written in place of the file. A
/// leader that sends no history replaces nothing.
#[test]
fn the_leaders_next_session_replaces_a_damaged_history_file() {
    let (r, c) = up_to_the_fence_at_20();
    assert!(!c.node.log_failing().leader_history);
    damage_the_leaders_history(&c);
    let c = c.restart(R_EPOCH);
    let says = |c: &Replica| {
        let (known, ..) = asked(c, 0);
        (known.highest_epoch, c.node.log_failing().leader_history)
    };
    assert_eq!(says(&c), (HighestEpoch::Unknown, true));
    c.node.fence(R_EPOCH, &[]).unwrap();
    assert_eq!(says(&c), (HighestEpoch::Unknown, true));

    c.node.fence(R_EPOCH, &r.node.epoch_starts()).unwrap();
    assert_eq!(says(&c), (HighestEpoch::AtLeast(R_EPOCH), false));
    let c = c.restart(R_EPOCH);
    assert_eq!(says(&c), (HighestEpoch::AtLeast(R_EPOCH), false));
    catch_up_and_write(&r, &c);
    assert_c_files_like_r(&r, &c);
}

/// A leader whose own history broke goes on leading, and sends none when it
/// opens its session again. The follower drops the one it had, which was all
/// that named the epoch, and still holds that epoch.
#[test]
fn a_follower_tells_the_epoch_it_holds_after_its_leader_sent_no_history() {
    let (_r, c) = up_to_the_fence_at_20();
    c.node.fence(R_EPOCH, &[]).unwrap();
    let (known, ..) = asked(&c, 0);
    let holds = told(&[(OLD_EPOCH, 0)], HighestEpoch::AtLeast(R_EPOCH));
    assert_eq!(known, holds);
}

#[test]
fn a_restart_between_the_fence_and_the_catch_up_keeps_the_leaders_lineage() {
    let (r, c) = up_to_the_fence_at_20();
    let c = c.restart(R_EPOCH);
    assert_eq!(
        c.node.epoch_starts(),
        starts(&[(OLD_EPOCH, 0)]),
        "the restarted watcher's adoption of 20 at the tail is filed by the lineage the \
         fence left on disk, not recorded at 5"
    );
    catch_up_and_write(&r, &c);
    assert_c_files_like_r(&r, &c);
}

#[test]
fn a_catch_up_cut_short_by_a_restart_resumes_under_the_same_lineage() {
    let (r, c) = up_to_the_fence_at_20();
    for offset in SHARED..8 {
        c.append(R_EPOCH, offset);
    }
    assert_eq!(c.node.epoch_starts(), starts(&[(OLD_EPOCH, 0)]));
    let c = c.restart(R_EPOCH);
    for offset in 8..R_TAIL {
        c.append(R_EPOCH, offset);
    }
    r.append(R_EPOCH, R_TAIL);
    c.append(R_EPOCH, R_TAIL);
    assert_c_files_like_r(&r, &c);
}

/// The replica that kept a dispute takes nothing from the caller: its records
/// past the divergence are its own, and the caller's history says nothing
/// about who wrote them.
#[test]
fn a_replica_that_keeps_a_dispute_files_nothing_by_the_callers_history() {
    let (r, _c) = up_to_the_fence_at_20();
    assert_eq!(
        r.node.epoch_starts(),
        starts(&[(OLD_EPOCH, 0), (C_EPOCH, R_TAIL), (R_EPOCH, R_TAIL)]),
        "R's own records stay under 18; C's history (19 from 5) was not taken"
    );
}

/// A caller whose history does not name the epoch it fences at (#648
/// review: a lease-driven broker adopts its grant only after the probe)
/// says where every epoch up to its own began, but not where its new one
/// begins. Taken as the lineage, it would drop the follower's adoption of
/// that epoch and replace it with nothing, filing the new leader's records
/// under the old epoch. It is not taken: the follower keeps the adoption at
/// its tail, as before #640.
#[test]
fn a_fence_whose_history_lacks_its_own_epoch_is_not_taken_as_the_lineage() {
    let r = Replica::new(0xB1);
    let c = Replica::new(0xB2);
    for offset in 0..SHARED {
        r.append(OLD_EPOCH, offset);
        c.append(OLD_EPOCH, offset);
    }
    for offset in SHARED..R_TAIL {
        r.append(OLD_EPOCH, offset);
    }
    c.grant(R_EPOCH);
    let without_its_epoch = r.node.epoch_starts();
    assert_eq!(without_its_epoch, starts(&[(OLD_EPOCH, 0)]));
    c.node.fence(R_EPOCH, &without_its_epoch).unwrap();
    assert_eq!(
        c.node.epoch_starts(),
        starts(&[(OLD_EPOCH, 0), (R_EPOCH, SHARED)]),
        "the adoption at the tail stays: the caller's history says nothing about where \
         its epoch begins"
    );
}

/// A follower already at the leader's tail is unchanged: the leader's epoch
/// begins exactly at its tail, which is what adoption recorded before #640.
#[test]
fn an_in_sync_follower_records_the_epoch_at_its_tail_as_before() {
    let r = Replica::new(0xB1);
    let c = Replica::new(0xB2);
    for offset in 0..SHARED {
        r.append(OLD_EPOCH, offset);
        c.append(OLD_EPOCH, offset);
    }
    c.grant(R_EPOCH);
    r.meta.set(R_EPOCH);
    r.node.fence_locally(R_EPOCH).unwrap();
    c.node.fence(R_EPOCH, &r.node.epoch_starts()).unwrap();
    assert_eq!(
        c.node.epoch_starts(),
        starts(&[(OLD_EPOCH, 0), (R_EPOCH, SHARED)])
    );
    r.append(R_EPOCH, SHARED);
    c.append(R_EPOCH, SHARED);
    assert_eq!(c.node.epoch_starts(), r.node.epoch_starts());
}

/// A crash after an append is durable but before the journal is re-derived
/// from the lineage (#648 review). C holds R's first epoch-20 record at 10,
/// but its journal still ends with epoch 18: the follow that records 19 and
/// 20 at 10 never ran. Metadata moves on to 21 while C is down, so neither
/// its restart's adoption nor any append is under 20, the lineage's epoch.
/// The open must replay the lineage before the replica answers anything, or
/// C reports the record at 10 as written by 18, and keeps that.
#[test]
fn the_open_replays_the_lineage_over_records_a_crash_left_unfiled() {
    let (r, c) = up_to_the_fence_at_20();
    catch_up_and_write(&r, &c);
    let (dir, id) = crash_in_the_window(c);
    let (meta, node) = Replica::open(dir.path(), id);
    let c = Replica {
        dir,
        id,
        meta,
        node,
    };

    assert_eq!(
        c.node.epoch_starts(),
        r.node.epoch_starts(),
        "reopened, C must answer with the leader's history for the records it holds, before \
         anything is adopted or appended"
    );
    // Metadata moved on while C was down.
    c.grant(R_EPOCH + 1);
    let mut expected = r.node.epoch_starts();
    expected.push(EpochStart {
        epoch: R_EPOCH + 1,
        start_offset: R_TAIL + 1,
    });
    assert_eq!(c.node.epoch_starts(), expected);
    let c = c.reopen();
    assert_eq!(c.node.epoch_starts(), expected, "and it is durable");
}

/// Kill C and leave its directory in the crash window: the leader's record
/// at 10 durable, the journal as the fence left it (the follow that records
/// 19 and 20 at 10 never ran), and the lineage sidecar intact.
fn crash_in_the_window(c: Replica) -> (TempDir, Uuid) {
    let Replica {
        dir,
        id,
        meta,
        node,
    } = c;
    drop(node);
    drop(meta);
    let mut journal = FencingEpochJournal::open(dir.path().join("fencing-epochs")).unwrap();
    journal.truncate_to(1).unwrap();
    assert_eq!(journal.entries(), starts(&[(OLD_EPOCH, 0)]).as_slice());
    assert_eq!(journal.leader_lineage_epoch(), Some(R_EPOCH));
    drop(journal);
    (dir, id)
}

/// #648 review (cubic, P1): in the crash window, metadata moved on to 21
/// while C was down, and the first thing C does is adopt it. That adoption
/// is not under the lineage's epoch, so it never re-derived anything and
/// recorded 21 at the tail over records still filed under 18. Only the
/// adoption is checked here, not the open before it.
#[test]
fn adopting_a_newer_epoch_after_the_crash_window_keeps_the_leaders_history() {
    let (r, c) = up_to_the_fence_at_20();
    catch_up_and_write(&r, &c);
    let (dir, id) = crash_in_the_window(c);
    let (meta, node) = Replica::open(dir.path(), id);
    let c = Replica {
        dir,
        id,
        meta,
        node,
    };
    c.grant(R_EPOCH + 1);
    let mut expected = r.node.epoch_starts();
    expected.push(EpochStart {
        epoch: R_EPOCH + 1,
        start_offset: R_TAIL + 1,
    });
    assert_eq!(
        c.node.epoch_starts(),
        expected,
        "the records at 10 are epoch 20's, as R files them; 21 begins at the tail"
    );
}

/// #648 review (cubic, P1): in the crash window, C restarts already holding
/// the lineage's epoch (no adoption runs), and the leader retransmits the
/// batch C already holds. That append takes the committed-duplicate path,
/// which acks without appending and so without following the lineage. The
/// history must still be the leader's, from the replay at open.
#[test]
fn a_committed_duplicate_after_the_crash_window_answers_the_leaders_history() {
    let (r, c) = up_to_the_fence_at_20();
    catch_up_and_write(&r, &c);
    let (dir, id) = crash_in_the_window(c);
    let (meta, node) = Replica::open_holding(dir.path(), id, R_EPOCH);
    let c = Replica {
        dir,
        id,
        meta,
        node,
    };
    c.append(R_EPOCH, R_TAIL);
    assert_eq!(
        c.node.next_offset(),
        R_TAIL + 1,
        "the retransmission was a duplicate"
    );
    assert_eq!(c.node.epoch_starts(), r.node.epoch_starts());
    // And the fence the next candidate sends sees the same.
    c.meta.set(R_EPOCH + 1);
    let answer = c.node.fence(R_EPOCH + 1, &r.node.epoch_starts()).unwrap();
    assert_eq!(
        clamp_lineage(&answer.epoch_starts, 0, answer.next_offset),
        clamp_lineage(&r.node.epoch_starts(), 0, answer.next_offset),
        "the fence answer attributes every record C holds as R does"
    );
}

/// Steps for a dispute the new leader's lineage must outlive (#640, with
/// #635). R holds 5..10 written under 19, a leadership C never followed; C
/// holds 5..7 written under 18. Metadata grants 20 to C. R keeps 5..10 in
/// dispute from 5: C proves nothing about them (its record at 5 is older than
/// R's). C's history says its epoch-20 records begin at its tail, 7, which a
/// tail adoption at the settlement's cut, 5, would get wrong.
fn a_dispute_kept_against_c_at_20() -> (Replica, Replica) {
    let r = Replica::new(0xB1);
    let c = Replica::new(0xB2);
    for offset in 0..SHARED {
        r.append(OLD_EPOCH, offset);
        c.append(OLD_EPOCH, offset);
    }
    for offset in SHARED..7 {
        c.append(OLD_EPOCH, offset);
    }
    r.grant(C_EPOCH);
    for offset in SHARED..R_TAIL {
        r.node
            .apply_append(&ReplicaAppendRequest {
                producer_id: Uuid::from_u128(0x2000 + u128::from(offset)),
                ..record(C_EPOCH, offset)
            })
            .unwrap();
    }
    r.grant(R_EPOCH);
    c.meta.set(R_EPOCH);
    c.node.fence_locally(R_EPOCH).unwrap();
    assert_eq!(
        c.node.epoch_starts(),
        starts(&[(OLD_EPOCH, 0), (R_EPOCH, 7)])
    );
    let answer = r.node.fence(R_EPOCH, &c.node.epoch_starts()).unwrap();
    assert_eq!((answer.truncated_records, answer.next_offset), (0, R_TAIL));
    assert_eq!(
        r.node.replication_status().1,
        SHARED,
        "precondition: R keeps 5..10 in dispute"
    );
    (r, c)
}

/// The leader C catches R up from where R's status ends, then writes its
/// first epoch-20 record at its tail. The first append settles R's dispute.
fn c_settles_r(r: &Replica, c: &Replica) {
    let (_, from) = r.node.replication_status();
    for offset in from..7 {
        r.append(R_EPOCH, offset);
    }
    c.append(R_EPOCH, 7);
    r.append(R_EPOCH, 7);
}

#[test]
fn a_settled_dispute_files_the_leaders_records_by_its_lineage() {
    let (r, c) = a_dispute_kept_against_c_at_20();
    c_settles_r(&r, &c);
    assert_eq!(r.node.next_offset(), 8);
    assert_eq!(
        r.node.epoch_starts(),
        c.node.epoch_starts(),
        "R files 5..7 under 18 and 7 on under 20, as C does"
    );
}

/// #648 review: the history the fence carried is held, like the dispute,
/// across a restart between the fence and the settlement (#635 persists the
/// dispute). In memory only, the restart lost it and the settlement filed
/// R's tail by the held epoch at the cut, `[(18,0),(20,5)]`, against C's
/// `[(18,0),(20,7)]`.
#[test]
fn a_restart_between_the_fence_and_the_settlement_keeps_the_waiting_lineage() {
    let (r, c) = a_dispute_kept_against_c_at_20();
    let r = r.restart(R_EPOCH);
    assert_eq!(
        r.node.replication_status().1,
        SHARED,
        "precondition: the dispute survived the restart (#635)"
    );
    c_settles_r(&r, &c);
    assert_eq!(r.node.next_offset(), 8);
    assert_eq!(r.node.epoch_starts(), c.node.epoch_starts());
}

/// #648 review (Codex P2): an append group whose later member is refused
/// leaves its earlier members in the log, and the refusal returned before
/// the lineage was followed. Here the first member carries 5..11 (R's 5..10
/// and its first epoch-20 record at 10) and the second is malformed, so C
/// holds 10 still filed under 18. Metadata then moves to 21 before any retry:
/// adopting 21 must first file what C holds by the lineage it still holds,
/// or it records 21 at 11 over a record filed under the wrong epoch.
#[test]
fn a_refused_append_group_leaves_no_record_filed_outside_the_lineage() {
    let (r, c) = up_to_the_fence_at_20();
    r.append(R_EPOCH, R_TAIL);
    let caught_up = ReplicaAppendRequest {
        producer_id: Uuid::from_u128(0x3000),
        records: (SHARED..=R_TAIL)
            .map(|offset| ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: format!("o{offset}").into_bytes(),
            })
            .collect(),
        ..record(R_EPOCH, SHARED)
    };
    let malformed = ReplicaAppendRequest {
        producer_id: Uuid::from_u128(0x3001),
        expected_base_offset: 99,
        ..record(R_EPOCH, 99)
    };
    assert!(
        c.node.apply_append_batch(&[caught_up, malformed]).is_err(),
        "precondition: the group is refused"
    );
    assert_eq!(
        c.node.next_offset(),
        R_TAIL + 1,
        "precondition: the first member stayed in the log"
    );
    c.grant(R_EPOCH + 1);
    let mut expected = r.node.epoch_starts();
    expected.push(EpochStart {
        epoch: R_EPOCH + 1,
        start_offset: R_TAIL + 1,
    });
    assert_eq!(
        c.node.epoch_starts(),
        expected,
        "the record at 10 is epoch 20's, as R files it; 21 begins at the tail"
    );
}

/// The newest epoch of a journal that holds as many as it may (see
/// [`fill_journal`]).
const LAST_THAT_FITS: u64 = vtop_protocol::MAX_REPLICA_EPOCH_STARTS as u64;

/// A journal at its bound, on the simulated disk `env`: the next epoch
/// breaks the history. A full disk no longer does (#727,
/// `epoch_journal_full_disk.rs`), since the write can still be done later;
/// this entry never can.
fn fill_journal(env: &vtop_log::env::Env) {
    use std::io::Write;
    let mut bytes = b"VTOPFNC1\x00\x01".to_vec();
    for epoch in 1..=LAST_THAT_FITS {
        bytes.extend_from_slice(&epoch.to_be_bytes());
        bytes.extend_from_slice(&0_u64.to_be_bytes());
    }
    let mut file = env
        .storage
        .open(
            Path::new("/journal/fencing-epochs"),
            vtop_log::env::OpenMode::CreateAppend,
        )
        .unwrap();
    file.write_all(&bytes).unwrap();
    file.sync_data().unwrap();
}

/// A follower over a real segment directory, with its epoch journal on the
/// simulated disk `env` at `/journal/fencing-epochs`.
fn follower_on(
    dir: &Path,
    env: &vtop_log::env::Env,
    held: u64,
) -> (MetaFencingEpoch, InProcessFollower) {
    let meta = MetaFencingEpoch::new(held);
    let node = InProcessFollower::new(
        Uuid::from_u128(0xA1),
        segment_at(dir),
        ProducerEpochJournal::open(dir.join("epochs")).unwrap(),
        range_identity(),
        held,
        meta.clone(),
        ClusterCommittedOffset::new(0),
    )
    .unwrap();
    node.set_fencing_epoch_journal(
        FencingEpochJournal::open_in(env, "/journal/fencing-epochs").unwrap(),
    );
    (meta, node)
}

fn one_record(
    node: &InProcessFollower,
    epoch: u64,
    offset: u64,
) -> Result<(), (vtop_protocol::ErrorCode, String)> {
    node.apply_append(&ReplicaAppendRequest {
        range: range_identity(),
        fencing_epoch: epoch,
        leader_node_id: Uuid::from_u128(0xA2),
        expected_base_offset: offset,
        producer_id: Uuid::from_u128(0xB1),
        producer_epoch: 1,
        first_sequence: offset,
        records: vec![ProduceRecord {
            timestamp_millis: 1,
            key: b"k".to_vec(),
            value: b"v0".to_vec(),
        }],
    })
    .map(drop)
}

/// #881: an epoch the journal cannot take breaks a replica's history for
/// good, and that used to be silent: the replica sat out every later epoch
/// ("no epoch history this leader can compare") with nothing in its own log
/// to say why.
///
/// Invariant: the entry the journal refuses marks the history broken, says
/// what happened, what the replica now does and what to do
/// (`vtopctl node repair`), and the replica still answers with no history.
#[test]
fn an_epoch_the_journal_cannot_take_breaks_the_history_loudly_and_keeps_refusing() {
    use vtop_log::sim::SimStorage;

    let dir = tempfile::tempdir().unwrap();
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/journal"));
    let env = sim.env(0x5eed_0881);
    fill_journal(&env);
    let (meta, node) = follower_on(dir.path(), &env, LAST_THAT_FITS);
    // A record under the history, so the replica holds something a leader
    // would need that history to judge.
    one_record(&node, LAST_THAT_FITS, 0).unwrap();
    assert!(!node.epoch_history_broken());
    assert!(!node.epoch_starts().is_empty(), "precondition: a history");

    meta.set(LAST_THAT_FITS + 1);
    node.adopt_fencing_epoch(LAST_THAT_FITS + 1);

    assert!(
        node.epoch_history_broken(),
        "the refused entry must break the history"
    );
    assert!(
        !node.epoch_history_write_pending(),
        "nothing waits for the disk: no retry can write this entry"
    );
    let reason = node
        .epoch_history_broken_reason()
        .expect("a broken history says why");
    for needed in [
        "its epoch history is broken",
        "recording an adopted epoch",
        "no leader gives it a replication session",
        "vtopctl node repair",
    ] {
        assert!(reason.contains(needed), "{needed:?} missing from: {reason}");
    }

    // No history to offer, so no leader can reconcile against it or count
    // it, whatever is granted next.
    assert!(node.epoch_starts().is_empty());
    meta.set(LAST_THAT_FITS + 2);
    node.adopt_fencing_epoch(LAST_THAT_FITS + 2);
    assert!(node.epoch_history_broken());
    assert!(node.epoch_starts().is_empty());
}

/// #881, approved follow-up: the broken mark is durable. Before this, it
/// lived in memory, and a restart reopened the journal without the refused
/// entry and offered the surviving ones as if whole - the one way a history
/// with a hole could be served again.
///
/// Invariant: once broken, a replica keeps answering with no history across
/// a restart, with the earlier reason; a mark a full disk refused is written
/// as soon as space is back, and no record is taken before it is (#727); and
/// a repair (installing the source's history) clears it, after which the
/// replica answers with a history again. A directory that never broke
/// behaves exactly as before.
#[test]
fn a_broken_epoch_history_stays_broken_across_a_restart_until_repair() {
    use vtop_log::sim::{FaultPlan, SimStorage};
    let marker = Path::new("/journal/fencing-epochs.broken");
    let dir = tempfile::tempdir().unwrap();
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/journal"));
    let env = sim.env(0x5eed_0882);
    fill_journal(&env);

    let (meta, node) = follower_on(dir.path(), &env, LAST_THAT_FITS);
    one_record(&node, LAST_THAT_FITS, 0).unwrap();
    let healthy_history = node.epoch_starts();
    assert!(!healthy_history.is_empty());
    assert!(!sim_exists(&env, marker), "a healthy directory has no mark");

    // The history breaks while the disk is full: the mark's own write fails.
    sim.set_fault(FaultPlan::FailOpsFrom {
        op: sim.op_count(),
        kind: std::io::ErrorKind::StorageFull,
    });
    let next = LAST_THAT_FITS + 1;
    meta.set(next);
    node.adopt_fencing_epoch(next);
    assert!(node.epoch_history_broken());
    let (code, message) = one_record(&node, next, 1)
        .expect_err("a record was taken over a break no restart would remember");
    assert_eq!(code, vtop_protocol::ErrorCode::Storage, "{message}");
    assert_eq!(node.next_offset(), 1);

    // Space is back: the next consultation of the history writes the mark.
    sim.set_fault(FaultPlan::None);
    assert!(!sim_exists(&env, marker), "the full disk refused the mark");
    std::thread::sleep(std::time::Duration::from_millis(1_100));
    assert!(node.epoch_starts().is_empty());
    assert!(
        sim_exists(&env, marker),
        "the pending mark is written once space is back"
    );

    // Restart. The journal reopens without the refused entry - and the mark
    // still refuses the history it holds.
    drop(node);
    let (_meta, node) = follower_on(dir.path(), &env, next);
    assert!(
        node.epoch_history_broken(),
        "a restart must not clear the break"
    );
    assert!(node.epoch_starts().is_empty());
    let reason = node.epoch_history_broken_reason().unwrap();
    assert!(reason.contains("recording an adopted epoch"), "{reason}");
    assert!(reason.contains("vtopctl node repair"), "{reason}");

    // Repair installs the source's history, which clears the mark.
    drop(node);
    vtop_broker::fencing_epochs::install_transferred_history(
        &env,
        "/journal/fencing-epochs",
        &healthy_history,
        1,
    )
    .unwrap();
    assert!(!sim_exists(&env, marker));
    let (_meta, node) = follower_on(dir.path(), &env, next);
    assert!(!node.epoch_history_broken());
    assert_eq!(node.epoch_starts(), healthy_history);
}

/// The window the mark cannot close: the history breaks and the process
/// dies before the mark is on disk (here the full disk refuses it, and the
/// crash follows). The restarted replica has no mark - and that is safe,
/// because the hazard a mark guards against is records appended AFTER the
/// break under a history that does not describe them, and a replica takes
/// none until the mark is on disk. What the restart opens is the history
/// from before the break over a log that ends where it ended then: the state
/// ordinary journal recovery after a crash mid-write already handles.
#[test]
fn a_crash_before_the_mark_lands_leaves_the_earlier_history_over_an_unchanged_log() {
    use vtop_log::sim::{FaultPlan, SimStorage};
    let dir = tempfile::tempdir().unwrap();
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/journal"));
    let env = sim.env(0x5eed_0883);
    fill_journal(&env);

    let (meta, node) = follower_on(dir.path(), &env, LAST_THAT_FITS);
    one_record(&node, LAST_THAT_FITS, 0).unwrap();
    let before = node.epoch_starts();
    let tail_before = node.next_offset();

    sim.set_fault(FaultPlan::FailOpsFrom {
        op: sim.op_count(),
        kind: std::io::ErrorKind::StorageFull,
    });
    let next = LAST_THAT_FITS + 1;
    meta.set(next);
    node.adopt_fencing_epoch(next);
    assert!(node.epoch_history_broken());
    assert!(
        one_record(&node, next, tail_before).is_err(),
        "a record was taken before the mark was on disk"
    );
    // Dies in the window: nothing after the failure reaches the disk.
    sim.crash();
    drop(node);
    sim.reboot();
    sim.set_fault(FaultPlan::None);

    let (_meta, node) = follower_on(dir.path(), &env, LAST_THAT_FITS);
    assert!(
        !node.epoch_history_broken(),
        "no mark landed, so nothing marks it"
    );
    assert_eq!(
        node.epoch_starts(),
        before,
        "the history is the one from before the break"
    );
    assert_eq!(
        node.next_offset(),
        tail_before,
        "and the log ends where it did: no record was taken after the break"
    );
}

fn sim_exists(env: &vtop_log::env::Env, path: &Path) -> bool {
    env.storage.exists(path).unwrap()
}

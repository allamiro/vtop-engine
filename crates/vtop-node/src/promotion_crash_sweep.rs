//! Deterministic crash sweep over the #611 promotion sequence.
//!
//! #611: a replica that held a quorum-acknowledged record the candidate lacked
//! truncated it at the fence, then granted the candidate its vote. #616 makes
//! the fence keep such a suffix (`caller_supersedes_suffix`), makes the
//! candidate count the replica's full answer (`fenced_lineage` with the
//! candidate's tail), and makes an outvoted replica discard a kept suffix on
//! the established leader's first append or high-water mark over it
//! (`KeptDispute`). This sweep crashes every replica at every durable step of
//! that sequence and checks, after restart and completion, that nothing
//! acknowledged was lost.
//!
//! # System model
//!
//! Crash-recovery processes, honest (non-Byzantine) nodes, and a network that
//! delivers or drops whole requests. Three replicas L, R and C, RF=3, each on
//! its own simulated disk (`vtop_log::sim`), each opened through the same
//! steps `data_node` runs at startup: its `open_segments`, the producer epoch
//! journal, the fencing-epoch journal and the committed-floor file. A crash is
//! a power loss on that disk (unsynced bytes vanish, a write in flight may be
//! torn) together with the death of the process, so nothing held in memory
//! survives. A crashed node restarts at the next step, the way a supervisor
//! restarts it, and adopts metadata's current grant as its lease watcher does.
//!
//! What runs the real code and what is modelled:
//!
//! * Real: every replica's append, fence and reconciliation, kept-dispute
//!   settlement, high-water-mark handling, both journals, the floor file, the
//!   segment log and its recovery; the candidate's local fence
//!   (`fence_locally`), lineage verdict (`promotion::fenced_lineage`) and
//!   vote (`promotion::establish`).
//! * Modelled: the leader's write path is the leader's own replica taking the
//!   append (the same records, durably, under the leader's epoch), with the
//!   producer acknowledged once the leader's copy and one follower's copy are
//!   both durable. The candidate's probe calls each follower's `fence`
//!   in-process with the history `ReplicaPlaneProbe` would send and judges the
//!   answer the way it does; the TLS path itself is covered by the
//!   `lease_agent` tests over a real replica-plane server. Metadata is a
//!   counter that grants the next epoch to the next candidate. The new
//!   leader's boundary marker is an ordinary record from its own producer.
//!   A leader's session with a follower opens with the fence
//!   `NetworkedReplicaSet` sends (#641): the leader's epoch and history,
//!   before the status read, any record, or any mark. A session lasts while
//!   both the follower's process and the leader's epoch do; a restarted
//!   follower gets a new one.
//!
//! # The sequence (the #611 issue body)
//!
//! 1. L leads at epoch 18. Offsets 0..5 reach all three replicas and every
//!    replica learns the mark 5 (setup; not swept).
//! 2. L appends 5..10. R stores each one durably before L does; C never
//!    receives them. A record is acknowledged when L's and R's copies are
//!    both durable.
//! 3. L dies before R learns the mark moved past 5.
//! 4. Metadata grants the next epoch to C. C fences itself, then fences R
//!    (and L, when it is up) with its epoch history.
//! 5. R reconciles, keeps the disputed suffix, and answers. C counts the
//!    answer and is refused, or is established.
//! 6. Whoever is established catches the followers up, appends its marker
//!    and one new record, and publishes its high-water mark. An outvoted
//!    replica settles its kept dispute here.
//! 7. Every node that is down restarts, catches up, and learns the final mark.
//!
//! Three shapes of that sequence:
//!
//! * `AckedLeaderStaysDown`: 5..10 acknowledged, L stays down until a new
//!   leader has published. The issue's scenario.
//! * `AckedLeaderReturns`: the same, but L restarts before the election.
//! * `UnackedOutvoted`: L's own copies of 5..10 are not durable when it dies,
//!   so nothing past 5 was acknowledged. L restarts with 5, C and L outvote
//!   R, and R must discard its kept suffix rather than ack C's records over
//!   it. This is the settlement path.
//!
//! # Faults swept, one per run
//!
//! For each shape and each node's disk: a crash before every storage
//! operation that node performs after setup, and a crash during every write
//! at its first byte, its middle byte and its last byte. Separately, the
//! death and restart of every node after every step (a step is one append,
//! fence, mark or restart on one node), with unsynced bytes lost.
//!
//! # Invariants (safety)
//!
//! * No acknowledged record is lost: every record a leader acknowledged to a
//!   producer, and every record under a high-water mark a leader published,
//!   is at its offset, with its bytes, on the final leader.
//! * No replica acks a record it does not hold: whenever a follower acks an
//!   append, its durable log holds that request's bytes at that offset.
//! * Replicas agree below the final high-water mark.
//!
//! And liveness: some candidate is established, and every node catches up,
//! within a bounded number of elections once faults stop. Every node reopens
//! after its fault: a replica whose own open refuses after a crash is a
//! failed run, not a node that is merely out (#727).
//!
//! # Known gaps: none open
//!
//! Each failing run is matched against these by signature
//! (`Outcome::known_issues`) and printed with its issue number. A failure
//! that matches none of them fails the test, so the sweep stays a guard.
//!
//! * #635, fixed by #643 and no longer expected. A kept dispute was held in
//!   memory only, so a replica restarted between its fence and the
//!   settlement forgot it, and the established leader's first append over
//!   the suffix was acked as a duplicate of a record the replica did not
//!   hold (#261). The dispute now survives a restart. A violation on a node
//!   restarted while it held one is a new failure again; the report still
//!   names such restarts.
//! * #640, fixed and no longer expected. A follower's fencing-epoch journal
//!   recorded an adopted epoch at its own tail, so records a new leader then
//!   caught it up on were filed under that epoch rather than the one that
//!   wrote them. After a second failover the replicas could not prove each
//!   other's lineage, every answer was Unknown, and no candidate was
//!   established again. A fenced follower now files them under the leader's
//!   own entries. A run whose last election fails for want of a provable
//!   quorum is a new failure again. Guard:
//!   `reproduction_two_caught_up_replicas_cannot_prove_a_quorum_after_the_leader_is_lost`.
//!
//! Fixed and no longer matched: #641, a deposed leader absent from the
//! election that replaced it, which came back unfenced and kept its
//! unacknowledged suffix under the new leader's mark. Every session now opens
//! with a fence, so such a run fails the sweep. Reproduction, kept as a
//! guard:
//! `reproduction_a_returning_deposed_leader_keeps_its_unacknowledged_suffix_under_the_mark`.
//!
//! # Client histories (#728)
//!
//! With `VTOP_SWEEP_HISTORY_DIR` set, a run is also written as the history a
//! client would have recorded, in the format
//! `scripts/live-chaos/history/check_history.py` reads, so the checker the
//! live scenarios use judges the same run independently of the assertions
//! above. It holds acknowledgements and reads only: every producer
//! acknowledgement in order (a second one at the same offset stays, which is
//! how the checker sees a replaced record), every record a leader sent and
//! never acknowledged as indeterminate, then one read of every replica's
//! durable log up to the final leader's high-water mark, the final leader's
//! last. A run in which no leader finished ends with a read no node could
//! serve. Written: each shape's run with no fault, the reproductions, and the
//! first few failing runs of each sweep (`VTOP_SWEEP_HISTORY_FAILING`,
//! default 5), never one file per swept run. Unset, nothing is written.
//! `scripts/live-chaos/history/reintroduce/run.sh --sweep` runs this on a
//! build with a fixed bug re-introduced and requires the checker to flag it.
//!
//! # A fourth shape: a resend after two failovers (#727)
//!
//! `inherited_record` runs it, with the leader's own broker, since the rule it
//! tests is the broker's.
//!
//! # A fifth shape: a disk put back from an older copy
//!
//! Every shape above assumes that a replica comes back with what it had synced.
//! `restored_disk` takes that away: a node's disk is copied after one step and
//! put back after a later one.

// A node is an index into the cluster, `NAMES` and the trace arrays at once.
#![allow(clippy::needless_range_loop)]

mod inherited_record;
mod restored_disk;

use crate::confirmed::{listed, Behind, ConfirmedPositions};
use crate::data_node::{open_segments, FirstSegment};
use crate::promotion::{
    establish, fenced_lineage, held_by, records_are_known, set_aside_behind, set_aside_empty,
    EmptyReplicas, Promotion, ReplicaProbe,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use uuid::Uuid;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::fencing_epochs::{EpochStart, FencingEpochJournal};
use vtop_broker::replication::{ClusterCommittedOffset, InProcessFollower};
use vtop_broker::{MetaFencingEpoch, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage, TraceKind};
use vtop_log::{KeyRange, RangeLineage, SegmentConfig, SegmentDescriptor, SegmentSet};
use vtop_meta::transport::AdminTransitionView;
use vtop_meta::{AnswerLineage, PromotionOutcome, QuorumAnswer, TransitionOutcome};
use vtop_protocol::{CommittedHwmUpdate, ProduceRecord, RangeIdentity, ReplicaAppendRequest};

const SEED: u64 = 0x5eed_0611;
const DATA_DIR: &str = "/node";
const PRODUCER_EPOCHS: &str = "/node/epochs";
const FENCING_EPOCHS: &str = "/node/fencing-epochs";
const COMMITTED_FLOOR: &str = "/node/committed-floor";
const OLD_EPOCH: u64 = 18;
const REPLICATION_FACTOR: usize = 3;
/// Records every replica holds and knows committed before the sweep starts.
const SHARED: u64 = 5;
/// Records L appends in step 2.
const DISPUTED: std::ops::Range<u64> = 5..10;
/// The same in the shapes in which L is promoted twice before.
const AFTER_TWO_PROMOTIONS: u64 = 3;
/// Elections a run may take before it counts as a liveness failure.
const MAX_ELECTIONS: usize = 12;

const L: usize = 0;
const R: usize = 1;
const C: usize = 2;
const NAMES: [&str; 3] = ["L", "R", "C"];
/// Candidates in the order metadata grants them: C first, as in the issue.
const CANDIDATE_ORDER: [usize; 3] = [C, R, L];

fn node_id(node: usize) -> Uuid {
    Uuid::from_u128(node as u128 + 1)
}

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn descriptor() -> SegmentDescriptor {
    let range = range();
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
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    AckedLeaderStaysDown,
    AckedLeaderReturns,
    UnackedOutvoted,
    /// L is promoted twice and leads each time, so metadata knows what every
    /// replica held then. It appends what only R receives, and dies. R is up.
    PromotedTwice,
    /// The same, and it is R that stays down. L is back before the election.
    PromotedTwiceFollowerDown,
}

const SHAPES: [Shape; 3] = [
    Shape::AckedLeaderStaysDown,
    Shape::AckedLeaderReturns,
    Shape::UnackedOutvoted,
];

#[derive(Clone, Copy, Debug)]
enum Fault {
    None,
    Storage {
        node: usize,
        plan: FaultPlan,
    },
    /// Kill the node after the driver's `step`-th step and restart it.
    ProcessDeath {
        node: usize,
        step: u64,
    },
    /// A storage fault after which the node's disk is lost: once it fires,
    /// the node is never restarted. Not swept; a reproduction uses it to
    /// take a replica out for good. Before #727 a torn producer-epoch entry
    /// did that, because the journal refused to reopen; a refusal to reopen
    /// is now a failure of the run.
    DiskLost {
        node: usize,
        plan: FaultPlan,
    },
    /// The node stops when L dies, and its segment files are gone when it
    /// starts again; the small files beside them are not. Someone cleared the
    /// big files from a full disk. Not swept. The node must refuse to start,
    /// so here a refusal is not a failure of the run.
    SegmentFilesLost {
        node: usize,
    },
    /// The node stops when L dies, and starts again on an empty directory: its
    /// disk was replaced. Nothing is left to tell it so, and it opens an empty
    /// range. Not swept.
    DirectoryEmptied {
        node: usize,
    },
    /// The node's disk is copied after the driver's step `copied_after`, and
    /// that copy is put back after step `restored_after`, when the node stops
    /// and starts again. It opens normally: the files on a disk agree with each
    /// other, and nothing on it says that it is an old one.
    DiskRestored {
        node: usize,
        copied_after: u64,
        restored_after: u64,
    },
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Fault::None => write!(f, "no fault"),
            Fault::Storage { node, plan } => write!(f, "{} disk {plan:?}", NAMES[*node]),
            Fault::ProcessDeath { node, step } => {
                write!(f, "{} killed and restarted after step {step}", NAMES[*node])
            }
            Fault::DiskLost { node, plan } => {
                write!(f, "{} disk {plan:?}, then the disk is lost", NAMES[*node])
            }
            Fault::SegmentFilesLost { node } => {
                write!(f, "{} loses its segment files", NAMES[*node])
            }
            Fault::DirectoryEmptied { node } => {
                write!(f, "{} starts again on an empty disk", NAMES[*node])
            }
            Fault::DiskRestored {
                node,
                copied_after,
                restored_after,
            } => write!(
                f,
                "{}'s disk of step {copied_after} put back after step {restored_after}",
                NAMES[*node]
            ),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Violation {
    /// A leader acknowledged or published different bytes at an offset that
    /// already holds an acknowledged record: the earlier one was lost, at
    /// the moment the later one replaced it.
    AcknowledgedRecordReplaced {
        offset: u64,
        acknowledged: String,
        replaced_by: String,
    },
    /// A record a leader acknowledged or published is not on the final
    /// leader at its offset.
    AckedRecordLost {
        offset: u64,
        expected: String,
        found: Option<String>,
    },
    /// A follower acked an append while its durable log held other bytes at
    /// that offset (#261).
    AckWithoutTheRecord {
        node: usize,
        offset: u64,
        sent: String,
        holds: Option<String>,
    },
    /// A replica disagrees with the final leader below the final mark.
    DivergedBelowMark {
        node: usize,
        offset: u64,
        leader: String,
        holds: Option<String>,
    },
    Liveness(String),
}

/// Where each written run's client history goes; unset, nothing is written.
const HISTORY_DIR: &str = "VTOP_SWEEP_HISTORY_DIR";
/// Failing runs written per swept shape: the sweeps are thousands of runs.
const HISTORY_FAILING: &str = "VTOP_SWEEP_HISTORY_FAILING";
const HISTORY_FAILING_DEFAULT: usize = 5;
/// The one producer stream every record belongs to in a written history.
const HISTORY_PRODUCER: &str = "sweep-producer";

/// A run as a client saw it (see "Client histories" above).
#[derive(Debug, Default)]
struct ClientHistory {
    /// The producer sequence of each record value, in the order each was
    /// first sent. Values are unique within a run, so a sequence names one
    /// record across the whole history, which is how the checker matches
    /// a read to an acknowledgement.
    sequences: HashMap<String, u64>,
    /// Every acknowledgement to a producer, in order: (sequence, offset).
    acks: Vec<(u64, u64)>,
    /// One read per replica, the final leader's last: (node, its durable
    /// records, the final leader's high-water mark).
    reads: Vec<(usize, BTreeMap<u64, String>, u64)>,
    /// No leader finished, so the final read found no node to serve it.
    unserved: bool,
}

impl ClientHistory {
    fn sent(&mut self, value: &str) {
        let next = self.sequences.len() as u64;
        self.sequences.entry(value.to_owned()).or_insert(next);
    }

    fn acknowledged(&mut self, value: &str, offset: u64) {
        self.sent(value);
        let sequence = self.sequences[value];
        self.acks.push((sequence, offset));
    }

    /// The history as JSON lines, one event per line, in time order.
    fn render(&self) -> String {
        let mut lines = Vec::new();
        let mut time = 0_u64;
        let mut event = |mut value: Value| {
            time += 1;
            value["time_us"] = json!(time);
            lines.push(value.to_string());
        };
        let mut batch = 0_u64;
        for (sequence, offset) in &self.acks {
            batch += 1;
            event(
                json!({"op": "produce", "type": "invoke", "process": HISTORY_PRODUCER,
                "batch": batch, "first_sequence": sequence, "count": 1}),
            );
            event(
                json!({"op": "produce", "type": "ok", "process": HISTORY_PRODUCER,
                "batch": batch, "first_offset": offset, "committed_next_offset": offset + 1}),
            );
        }
        // Sent and never acknowledged: visible once or not at all.
        let acked: BTreeSet<u64> = self.acks.iter().map(|(sequence, _)| *sequence).collect();
        let mut unacked: Vec<u64> = self
            .sequences
            .values()
            .copied()
            .filter(|sequence| !acked.contains(sequence))
            .collect();
        unacked.sort_unstable();
        for sequence in unacked {
            batch += 1;
            event(
                json!({"op": "produce", "type": "invoke", "process": HISTORY_PRODUCER,
                "batch": batch, "first_sequence": sequence, "count": 1}),
            );
            event(
                json!({"op": "produce", "type": "info", "process": HISTORY_PRODUCER,
                "batch": batch}),
            );
        }
        for (node, records, mark) in &self.reads {
            let process = format!("read-{}", NAMES[*node]);
            // Runs of consecutive offsets holding consecutive sequences.
            let mut runs: Vec<(u64, u64, u64)> = Vec::new();
            for (offset, value) in records.range(..*mark) {
                let Some(&sequence) = self.sequences.get(value) else {
                    event(json!({"op": "read", "type": "unkeyed", "process": process,
                        "offset": offset}));
                    continue;
                };
                match runs.last_mut() {
                    Some((first, first_sequence, count))
                        if *first + *count == *offset && *first_sequence + *count == sequence =>
                    {
                        *count += 1;
                    }
                    _ => runs.push((*offset, sequence, 1)),
                }
            }
            for (offset, first_sequence, count) in runs {
                event(json!({"op": "read", "type": "records", "process": process,
                    "offset": offset, "first_sequence": first_sequence, "count": count,
                    "values_match": true}));
            }
            event(json!({"op": "read", "type": "end", "process": process,
                "high_watermark": mark, "start_offset": 0}));
        }
        if self.unserved {
            event(json!({"op": "read", "type": "unserved", "process": "read-final"}));
        }
        let mut text = lines.join("\n");
        text.push('\n');
        text
    }
}

/// Write `outcome`'s client history as `<VTOP_SWEEP_HISTORY_DIR>/<name>.jsonl`.
/// False, and nothing written, when the variable is unset.
fn write_history(outcome: &Outcome, name: &str) -> bool {
    write_rendered(&outcome.history, name)
}

fn write_rendered(history: &ClientHistory, name: &str) -> bool {
    let Some(dir) = std::env::var_os(HISTORY_DIR).map(PathBuf::from) else {
        return false;
    };
    let path = dir.join(format!("{name}.jsonl"));
    if let Err(error) =
        std::fs::create_dir_all(&dir).and_then(|()| std::fs::write(&path, history.render()))
    {
        panic!(
            "could not write the client history {}: {error}",
            path.display()
        );
    }
    true
}

fn failing_histories_per_shape() -> usize {
    std::env::var(HISTORY_FAILING)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(HISTORY_FAILING_DEFAULT)
}

/// How a run ended.
#[derive(Debug)]
struct Outcome {
    violations: Vec<Violation>,
    /// `(node, dispute start)` for every restart of a node that held a kept
    /// dispute at the time: the #635 exposure.
    forgotten_disputes: Vec<(usize, u64)>,
    /// What the run did, for the failure message.
    log: Vec<String>,
    /// Ops each disk performed after setup, and the trace of each (clean
    /// runs only).
    traces: Vec<Vec<vtop_log::sim::TraceEntry>>,
    first_op: [u64; 3],
    steps: u64,
    /// Where each durable log ended after each step (clean runs of the shapes
    /// with two promotions only).
    ends: Vec<[u64; 3]>,
    /// The steps done when L died.
    leader_died_after: u64,
    copy_put_back: Option<PutBack>,
    /// The first election's result, for the no-fault assertions.
    first_promotion: Option<(usize, Promotion)>,
    final_leader: Option<usize>,
    acknowledged: BTreeMap<u64, String>,
    /// The last election's result, for the failure report.
    last_promotion: Option<Promotion>,
    history: ClientHistory,
}

impl Outcome {
    /// The known issues this run's violations match, one per violation, or
    /// `None` when any violation matches none of them: a new failure, which
    /// fails the sweep.
    ///
    /// * #635 is fixed (#643) and matched no longer.
    /// * #640 is fixed (#648) and matched no longer: a run whose last
    ///   election failed for want of a provable quorum is a new failure.
    /// * #641 (a returning deposed leader never fenced) is fixed and matched
    ///   no longer: a run that shows it is a new failure.
    ///
    /// With none open, any violation is a new failure. A future issue adds
    /// its signature here.
    fn known_issues(&self) -> Option<BTreeSet<u32>> {
        if self.violations.is_empty() {
            Some(BTreeSet::new())
        } else {
            None
        }
    }

    fn report(&self, shape: Shape, fault: &Fault) -> String {
        format!(
            "shape {shape:?}, {fault}, seed {SEED:#x}\n  violations: {:#?}\n  forgotten \
             disputes (node, from): {:?}\n  last election: {:?}\n  run:\n    {}",
            self.violations,
            self.forgotten_disputes
                .iter()
                .map(|(node, from)| (NAMES[*node], *from))
                .collect::<Vec<_>>(),
            self.last_promotion,
            self.log.join("\n    ")
        )
    }
}

struct Node {
    disk: SimStorage,
    env: Env,
    meta: MetaFencingEpoch,
    replica: Option<Arc<InProcessFollower>>,
    /// Kept down by the scenario (L after it dies), not restarted on the
    /// next step.
    held_down: bool,
    /// Why this node stays down for the rest of the run: its disk was lost
    /// (`Fault::DiskLost`), or its open refused, which is also a violation.
    stays_out: Option<String>,
}

struct Cluster {
    shape: Shape,
    fault: Fault,
    nodes: Vec<Node>,
    granted: u64,
    published: u64,
    /// The node that last completed an election, until it is deposed.
    leader: Option<usize>,
    steps: u64,
    elections: usize,
    /// Offset -> bytes of every record a leader acknowledged to a producer or
    /// put under a published high-water mark.
    acknowledged: BTreeMap<u64, String>,
    /// The request each record value was first sent in, for resending it.
    templates: HashMap<String, ReplicaAppendRequest>,
    next_producer: u128,
    violations: Vec<Violation>,
    forgotten_disputes: Vec<(usize, u64)>,
    log: Vec<String>,
    first_promotion: Option<(usize, Promotion)>,
    last_promotion: Option<Promotion>,
    /// Per node: a fence reply that announced a kept suffix was sent, and
    /// the dispute it announced is still held (#635's precondition).
    announced_dispute: [bool; 3],
    /// Per follower: the leader, epoch and replica process of its current
    /// session (#641). A session opens with a fence, so a follower whose
    /// process or leader changed is fenced before it is sent anything.
    sessions: [Option<Session>; 3],
    history: ClientHistory,
    ends: Vec<[u64; 3]>,
    leader_died_after: u64,
    /// The copy [`Fault::DiskRestored`] made.
    copy: Option<SimDiskState>,
    /// The process that leads, or led last.
    leading: Option<Arc<InProcessFollower>>,
    /// What metadata knows of each epoch since the setup.
    chain: Vec<AdminTransitionView>,
    copy_put_back: Option<PutBack>,
}

/// The disk that [`Fault::DiskRestored`] put back.
#[derive(Clone, Copy, Debug)]
struct PutBack {
    /// Where the log on it ends.
    end: u64,
    /// The records the node held, up to the boundary, at the last promotion it
    /// answered.
    confirmed: u64,
}

/// One leader-to-follower session, as `NetworkedReplicaSet` holds it.
#[derive(Clone)]
struct Session {
    leader: usize,
    epoch: u64,
    /// The leader's process: a restarted leader's connections are gone too
    /// (#649 review).
    leader_process: Arc<InProcessFollower>,
    follower: Arc<InProcessFollower>,
}

/// The durable records on `disk`, read from a copy so the read itself
/// changes nothing and counts no operation.
fn durable_records(disk: &SimStorage) -> BTreeMap<u64, String> {
    let copy = SimStorage::new();
    copy.restore(&disk.snapshot());
    let env = copy.env(SEED);
    let mut set = match SegmentSet::open_in(&env, DATA_DIR) {
        Ok(Some(set)) => set,
        Ok(None) => return BTreeMap::new(),
        Err(error) => panic!("a durable log the sweep reads back does not open: {error}"),
    };
    let base = set.base_offset();
    set.fetch_through(base, usize::MAX, usize::MAX, u64::MAX)
        .expect("read the durable log back")
        .records
        .into_iter()
        .map(|fetched| {
            (
                fetched.offset,
                String::from_utf8_lossy(&fetched.record.value).into_owned(),
            )
        })
        .collect()
}

/// Where a log with these records ends.
fn end_of(records: &BTreeMap<u64, String>) -> u64 {
    records.keys().next_back().map_or(0, |last| last + 1)
}

/// The grant of `epoch` to `holder`, as metadata's transition chain keeps it
/// until the holder has reported on it.
fn granted(epoch: u64, holder: usize) -> AdminTransitionView {
    AdminTransitionView {
        epoch_from: epoch - 1,
        epoch_to: epoch,
        holder_from: None,
        holder_to: node_id(holder),
        grant: vtop_meta::GrantKind::Election,
        granted_at_ms: 0,
        granted_apply_index: epoch,
        outcome: TransitionOutcome::Pending,
        mac: None,
    }
}

/// What the holder reports to metadata once `probes` have established
/// `boundary`.
fn established(boundary: u64, probes: &[ReplicaProbe]) -> PromotionOutcome {
    let answered = probes.iter().filter_map(|probe| {
        Some(QuorumAnswer {
            node_uuid: probe.node_id,
            offset: probe.local_committed_offset?,
            lineage: Some(probe.lineage),
        })
    });
    PromotionOutcome::Established {
        boundary_offset: Some(boundary),
        sealed_prefix_end: None,
        quorum: answered.collect(),
        votes: 2,
        required: 2,
        attestation: None,
    }
}

/// Write `outcome` into the grant it is about, the newest of `chain`.
fn report_to(chain: &mut [AdminTransitionView], outcome: PromotionOutcome) {
    let grant = chain.last_mut().expect("this epoch's grant");
    grant.outcome = TransitionOutcome::Reported {
        outcome,
        reported_at_ms: 0,
        reported_apply_index: grant.epoch_to,
    };
}

/// The replicas that hold less than `chain` says they did, and their answers
/// made uncounted, as a candidate does it after its fence. `own` is its history.
fn judge_who_is_behind(
    candidate: usize,
    own: &[EpochStart],
    chain: &[AdminTransitionView],
    probes: &mut [ReplicaProbe],
) -> Vec<Behind> {
    let mut positions = ConfirmedPositions::new(node_id(candidate), None);
    chain.iter().for_each(|view| positions.note(view));
    let behind = positions.behind(own, &held_by(probes));
    set_aside_behind(probes, REPLICATION_FACTOR, node_id(candidate), &behind);
    behind
}

/// Open a replica from `env` exactly as `data_node` does after a restart.
fn open_replica(
    node: usize,
    env: &Env,
    meta: &MetaFencingEpoch,
) -> Result<Arc<InProcessFollower>, String> {
    let first_segment = FirstSegment::V1(descriptor(), SegmentConfig::default());
    let (set, _) = open_segments(env, Path::new(DATA_DIR), first_segment, &range())?;
    let floor =
        CommittedFloorFile::open_in(env, COMMITTED_FLOOR).map_err(|error| error.to_string())?;
    let replica = InProcessFollower::new(
        node_id(node),
        set,
        ProducerEpochJournal::open_in(env, PRODUCER_EPOCHS).map_err(|error| error.to_string())?,
        range(),
        OLD_EPOCH,
        meta.clone(),
        ClusterCommittedOffset::new(floor.floor()),
    )
    .map_err(|error| error.to_string())?;
    replica.set_fencing_epoch_journal(
        FencingEpochJournal::open_in(env, FENCING_EPOCHS).map_err(|error| error.to_string())?,
    );
    replica.set_committed_floor(floor);
    Ok(Arc::new(replica))
}

/// The three disks after setup (step 1), built once.
fn setup_disks() -> Vec<SimDiskState> {
    let disks: Vec<SimStorage> = (0..3).map(|_| SimStorage::new()).collect();
    let mut cluster = Cluster {
        shape: Shape::AckedLeaderStaysDown,
        fault: Fault::None,
        nodes: disks
            .iter()
            .map(|disk| {
                disk.create_dir_all(Path::new(DATA_DIR));
                Node {
                    disk: disk.clone(),
                    env: disk.env(SEED),
                    meta: MetaFencingEpoch::new(OLD_EPOCH),
                    replica: None,
                    held_down: false,
                    stays_out: None,
                }
            })
            .collect(),
        granted: OLD_EPOCH,
        published: 0,
        leader: None,
        steps: 0,
        elections: 0,
        acknowledged: BTreeMap::new(),
        templates: HashMap::new(),
        next_producer: 0,
        violations: Vec::new(),
        forgotten_disputes: Vec::new(),
        log: Vec::new(),
        first_promotion: None,
        last_promotion: None,
        announced_dispute: [false; 3],
        sessions: [None, None, None],
        history: ClientHistory::default(),
        ends: Vec::new(),
        leader_died_after: 0,
        copy: None,
        leading: None,
        chain: Vec::new(),
        copy_put_back: None,
    };
    for node in 0..3 {
        let opened = open_replica(node, &cluster.nodes[node].env, &cluster.nodes[node].meta)
            .expect("a fresh replica opens");
        cluster.nodes[node].replica = Some(opened);
    }
    cluster.open_setup_sessions();
    for offset in 0..SHARED {
        let request = cluster.new_record(format!("e{OLD_EPOCH}-o{offset}"), OLD_EPOCH, L, offset);
        assert!(
            cluster.replicate(L, &request, &[R, C]),
            "setup record {offset} must reach a quorum"
        );
        cluster.acknowledged.insert(offset, value_of(&request));
    }
    cluster.publish_mark(L, OLD_EPOCH, SHARED, &[L, R, C]);
    for node in 0..3 {
        cluster.nodes[node]
            .replica
            .as_ref()
            .expect("up")
            .quiesce()
            .expect("an orderly stop after setup");
    }
    assert!(cluster.violations.is_empty(), "{:?}", cluster.violations);
    disks.iter().map(SimStorage::snapshot).collect()
}

fn value_of(request: &ReplicaAppendRequest) -> String {
    String::from_utf8_lossy(&request.records[0].value).into_owned()
}

impl Cluster {
    fn note(&mut self, line: String) {
        self.log.push(format!("[step {}] {line}", self.steps));
    }

    fn up(&self, node: usize) -> Option<Arc<InProcessFollower>> {
        self.nodes[node].replica.clone()
    }

    fn new_record(
        &mut self,
        value: String,
        epoch: u64,
        leader: usize,
        offset: u64,
    ) -> ReplicaAppendRequest {
        // One producer per record: no record's sequence depends on another's,
        // so a resend after truncation is never a sequence conflict.
        self.next_producer += 1;
        let request = ReplicaAppendRequest {
            range: range(),
            fencing_epoch: epoch,
            leader_node_id: node_id(leader),
            expected_base_offset: offset,
            producer_id: Uuid::from_u128(0xB000_0000 + self.next_producer),
            producer_epoch: 1,
            first_sequence: 0,
            records: vec![ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: value.clone().into_bytes(),
            }],
        };
        self.history.sent(&value);
        self.templates.insert(value, request.clone());
        request
    }

    /// The step that just ran touched `node`. Count it, apply a process
    /// death scheduled after it, and restart any node whose disk crashed.
    fn after_step(&mut self, _node: usize) {
        self.steps += 1;
        if let Fault::DiskRestored {
            node,
            copied_after,
            restored_after,
        } = self.fault
        {
            if copied_after == self.steps {
                self.copy = Some(self.nodes[node].disk.snapshot());
            }
            if restored_after == self.steps {
                self.put_the_copy_back(node);
            }
        }
        if let Fault::ProcessDeath { node: victim, step } = self.fault {
            if step == self.steps && self.nodes[victim].replica.is_some() {
                self.note(format!("{} killed (fault)", NAMES[victim]));
                self.kill(victim);
                self.nodes[victim].disk.reboot();
                if !self.nodes[victim].held_down {
                    self.restart(victim);
                }
            }
        }
        for index in 0..3 {
            if self.nodes[index].disk.has_crashed() {
                self.note(format!("{}'s disk crashed (fault)", NAMES[index]));
                self.kill(index);
                self.nodes[index].disk.reboot();
                if matches!(self.fault, Fault::DiskLost { node, .. } if node == index) {
                    self.note(format!("{}'s disk is lost; it stays down", NAMES[index]));
                    self.nodes[index].stays_out = Some("its disk was lost (fault)".to_owned());
                }
                if !self.nodes[index].held_down {
                    self.restart(index);
                }
            }
        }
        let is_copied = matches!(
            self.shape,
            Shape::PromotedTwice | Shape::PromotedTwiceFollowerDown
        );
        if is_copied && matches!(self.fault, Fault::None) {
            let end_on = |node: usize| end_of(&durable_records(&self.nodes[node].disk));
            self.ends.push([end_on(L), end_on(R), end_on(C)]);
        }
    }

    /// Stop `node` and start it again on the copy of its disk.
    fn put_the_copy_back(&mut self, node: usize) {
        let copy = self.copy.take().expect("the copy is older");
        self.kill(node);
        self.nodes[node].disk.restore(&copy);
        let put_back = PutBack {
            end: end_of(&durable_records(&self.nodes[node].disk)),
            confirmed: self.confirmed_by(node),
        };
        self.note(format!(
            "{}'s disk is replaced by an older copy: {put_back:?}",
            NAMES[node]
        ));
        self.copy_put_back = Some(put_back);
        if !self.nodes[node].held_down {
            self.restart(node);
        }
    }

    fn confirmed_by(&self, node: usize) -> u64 {
        let answered = self
            .chain
            .iter()
            .rev()
            .find_map(|view| match &view.outcome {
                TransitionOutcome::Reported {
                    outcome:
                        PromotionOutcome::Established {
                            boundary_offset: Some(boundary),
                            quorum,
                            ..
                        },
                    ..
                } => quorum
                    .iter()
                    .find(|answer| answer.node_uuid == node_id(node) && answer.counts())
                    .map(|answer| answer.offset.min(*boundary)),
                _ => None,
            });
        answered.unwrap_or(0)
    }

    /// Process death with power loss: memory and unsynced bytes are gone.
    fn kill(&mut self, node: usize) {
        if let Some(replica) = self.nodes[node].replica.take() {
            let (_, reported) = replica.replication_status();
            let held = replica.next_offset();
            if reported < held && self.announced_dispute[node] {
                self.forgotten_disputes.push((node, reported));
                self.note(format!(
                    "{} dies holding a kept dispute from {reported} (held {held}) that its \
                     fence reply announced (#635)",
                    NAMES[node]
                ));
            }
        }
        self.announced_dispute[node] = false;
        self.nodes[node].disk.crash();
    }

    /// Restart `node` from its disk and adopt metadata's grant, as the lease
    /// watcher does. A restart whose own storage crashes is retried once; a
    /// fault fires once.
    fn restart(&mut self, node: usize) {
        if self.nodes[node].stays_out.is_some() {
            return;
        }
        for _ in 0..2 {
            let meta = MetaFencingEpoch::new(OLD_EPOCH);
            let opened = open_replica(node, &self.nodes[node].env, &meta);
            let crashed = self.nodes[node].disk.has_crashed();
            match opened {
                Ok(replica) if !crashed => {
                    if self.granted > OLD_EPOCH {
                        replica.adopt_fencing_epoch(self.granted);
                        meta.set(self.granted);
                    }
                    if self.nodes[node].disk.has_crashed() {
                        self.nodes[node].disk.reboot();
                        continue;
                    }
                    self.note(format!(
                        "{} restarted: next {}, committed {}",
                        NAMES[node],
                        replica.next_offset(),
                        replica.local_committed_offset()
                    ));
                    self.nodes[node].meta = meta;
                    self.nodes[node].replica = Some(replica);
                    return;
                }
                Ok(_) => {
                    self.nodes[node].disk.reboot();
                }
                Err(error) if crashed => {
                    self.note(format!("{} restart crashed: {error}", NAMES[node]));
                    self.nodes[node].disk.reboot();
                }
                Err(error) => {
                    // Every file a replica opens either reopens after a crash
                    // or a full disk, or names real corruption, and no crash
                    // here corrupts anything. A refusal is a node kept down
                    // by its own recovery: the #727 failure, where a torn
                    // producer-epoch entry kept data-1 down for 6.5 days of
                    // the soak. It used to pass here as "the node is out".
                    self.note(format!(
                        "{} refuses to reopen and stays down: {error}",
                        NAMES[node]
                    ));
                    let lost_its_files = matches!(
                        self.fault,
                        Fault::SegmentFilesLost { node: lost } if lost == node
                    );
                    if !(lost_its_files && error.contains("holds no segment files")) {
                        self.violations.push(Violation::Liveness(format!(
                            "{} refuses to reopen after the fault: {error}",
                            NAMES[node]
                        )));
                    }
                    self.nodes[node].stays_out = Some(error);
                    return;
                }
            }
        }
        self.violations.push(Violation::Liveness(format!(
            "{} could not be restarted",
            NAMES[node]
        )));
    }

    /// Stop `node`, remove its files whose name starts with `prefix`, and
    /// start it again.
    fn lose_files(&mut self, node: usize, prefix: &str) {
        self.note(format!("{} loses its files {prefix}*", NAMES[node]));
        self.kill(node);
        self.nodes[node].disk.reboot();
        let storage = &self.nodes[node].env.storage;
        for entry in storage.read_dir(Path::new(DATA_DIR)).expect("list") {
            let name = entry.path.file_name().and_then(|name| name.to_str());
            if name.is_some_and(|name| name.starts_with(prefix)) {
                storage.remove_file(&entry.path).expect("remove");
            }
        }
        storage.sync_dir(Path::new(DATA_DIR)).expect("sync");
        self.restart(node);
    }

    /// The sessions L held with R and C at epoch 18 before the sweep began.
    fn open_setup_sessions(&mut self) {
        let Some(leader_process) = self.up(L) else {
            return;
        };
        self.leading = Some(Arc::clone(&leader_process));
        for follower in [R, C] {
            self.sessions[follower] = self.up(follower).map(|replica| Session {
                leader: L,
                epoch: OLD_EPOCH,
                leader_process: Arc::clone(&leader_process),
                follower: replica,
            });
        }
    }

    /// Whether `leader` holds a live session with `follower` at `epoch`: the
    /// same leader process and the same follower process that opened it.
    /// Either one restarting drops its connections, so the next send opens
    /// a new, fenced session.
    fn has_session(&self, leader: usize, epoch: u64, follower: usize) -> bool {
        let (Some(replica), Some(leader_process)) = (
            self.nodes[follower].replica.as_ref(),
            self.nodes[leader].replica.as_ref(),
        ) else {
            return false;
        };
        self.sessions[follower].as_ref().is_some_and(|session| {
            session.leader == leader
                && session.epoch == epoch
                && Arc::ptr_eq(&session.leader_process, leader_process)
                && Arc::ptr_eq(&session.follower, replica)
        })
    }

    /// Make sure `leader` has a session with `follower` at `epoch`, opening
    /// one with the fence `NetworkedReplicaSet` sends (#641) if the follower
    /// restarted or the leader changed since the last. False when the
    /// follower is down or refused the fence: nothing is sent to it.
    fn session(&mut self, leader: usize, epoch: u64, follower: usize) -> bool {
        let Some(replica) = self.up(follower) else {
            return false;
        };
        if self.has_session(leader, epoch, follower) {
            return true;
        }
        self.sessions[follower] = None;
        // A leader that restarted is a follower, and opens no session at the
        // epoch it led under. On an older copy of its disk its history would
        // make the follower give up records it has just acknowledged.
        let leading = self.leading.clone();
        let Some(own) = leading.filter(|own| self.still_the_same(leader, own)) else {
            return false;
        };
        let history = own.epoch_starts();
        let answer = replica.fence(epoch, &history);
        let dead = self.nodes[follower].disk.has_crashed();
        let opened = match answer {
            // As the driver does (#649 review): a follower holding records
            // with no history to compare gets no session.
            Ok(outcome)
                if !dead
                    && outcome.fencing_epoch == epoch
                    && !history.is_empty()
                    && outcome.epoch_starts.is_empty()
                    && outcome.next_offset > 0 =>
            {
                self.note(format!(
                    "{} refuses {} a session at {epoch}: {} record(s) and no history",
                    NAMES[leader], NAMES[follower], outcome.next_offset
                ));
                false
            }
            Ok(outcome) if !dead && outcome.fencing_epoch == epoch => {
                let (_, reported) = replica.replication_status();
                self.announced_dispute[follower] = reported < replica.next_offset();
                self.note(format!(
                    "{} opens a session with {} at {epoch}: next {}, reports {reported}, \
                     truncated {}",
                    NAMES[leader], NAMES[follower], outcome.next_offset, outcome.truncated_records
                ));
                true
            }
            Ok(_) => false,
            Err((code, reason)) => {
                self.note(format!(
                    "{} refused {}'s session fence at {epoch}: {code:?} {reason}",
                    NAMES[follower], NAMES[leader]
                ));
                false
            }
        };
        self.after_step(follower);
        if opened && self.still_the_same(follower, &replica) && self.still_the_same(leader, &own) {
            self.sessions[follower] = Some(Session {
                leader,
                epoch,
                leader_process: own,
                follower: replica,
            });
            return true;
        }
        false
    }

    /// Send `request` to follower `node` over the request's leader's
    /// session. True when it acked; an ack is checked against the bytes the
    /// follower durably holds.
    fn send(&mut self, node: usize, request: &ReplicaAppendRequest) -> bool {
        let leader = (request.leader_node_id.as_u128() - 1) as usize;
        if !self.session(leader, request.fencing_epoch, node) {
            return false;
        }
        let Some(replica) = self.up(node) else {
            return false;
        };
        let answer = replica.apply_append(request);
        let crashed = self.nodes[node].disk.has_crashed();
        let end = request.expected_base_offset + request.records.len() as u64;
        let acked = !crashed
            && answer
                .as_ref()
                .is_ok_and(|response| response.local_committed_offset >= end);
        if acked {
            let held = durable_records(&self.nodes[node].disk);
            let offset = request.expected_base_offset;
            let sent = value_of(request);
            let holds = held.get(&offset).cloned();
            if holds.as_deref() != Some(sent.as_str()) {
                self.note(format!(
                    "{} ACKED {sent} at {offset} while holding {holds:?}",
                    NAMES[node]
                ));
                self.violations.push(Violation::AckWithoutTheRecord {
                    node,
                    offset,
                    sent,
                    holds,
                });
            }
        } else if let Err((code, reason)) = &answer {
            self.note(format!(
                "{} refused {} at {}: {code:?} {reason}",
                NAMES[node],
                value_of(request),
                request.expected_base_offset
            ));
        }
        self.after_step(node);
        acked
    }

    /// The leader's write: followers first, then the leader's own copy.
    /// Committed when the leader and one follower hold it durably.
    fn replicate(
        &mut self,
        leader: usize,
        request: &ReplicaAppendRequest,
        followers: &[usize],
    ) -> bool {
        let Some(own) = self.up(leader) else {
            return false;
        };
        let mut follower_acks = 0;
        for follower in followers {
            if self.send(*follower, request) {
                follower_acks += 1;
            }
        }
        if !self.still_the_same(leader, &own) {
            return false;
        }
        let end = request.expected_base_offset + request.records.len() as u64;
        let answer = own.apply_append(request);
        let local = !self.nodes[leader].disk.has_crashed()
            && answer
                .as_ref()
                .is_ok_and(|response| response.local_committed_offset >= end);
        if let Err((code, reason)) = &answer {
            self.note(format!(
                "leader {} refused its own {}: {code:?} {reason}",
                NAMES[leader],
                value_of(request)
            ));
        }
        self.after_step(leader);
        local && follower_acks >= 1 && self.still_the_same(leader, &own)
    }

    fn still_the_same(&self, node: usize, replica: &Arc<InProcessFollower>) -> bool {
        self.nodes[node]
            .replica
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, replica))
    }

    /// Record that `value` at `offset` was acknowledged or published. The
    /// first acknowledgement of an offset is the oracle and is never
    /// replaced (#646 review): different bytes acknowledged there later mean
    /// the first record was lost, and comparing the final leader against
    /// the replacement would hide exactly that.
    fn acknowledge(&mut self, offset: u64, value: String) {
        match self.acknowledged.get(&offset) {
            None => {
                self.acknowledged.insert(offset, value);
            }
            Some(first) if *first == value => {}
            Some(first) => {
                let first = first.clone();
                let already = self.violations.iter().any(|violation| {
                    matches!(
                        violation,
                        Violation::AcknowledgedRecordReplaced { offset: at, replaced_by, .. }
                            if *at == offset && *replaced_by == value
                    )
                });
                if already {
                    return;
                }
                self.note(format!(
                    "LOSS: {value} acknowledged at {offset}, where {first} was acknowledged"
                ));
                self.violations.push(Violation::AcknowledgedRecordReplaced {
                    offset,
                    acknowledged: first,
                    replaced_by: value,
                });
            }
        }
    }

    /// Publish `mark` to `to` (the leader included) at `epoch`.
    fn publish_mark(&mut self, leader: usize, epoch: u64, mark: u64, to: &[usize]) {
        let leader_log = durable_records(&self.nodes[leader].disk);
        for offset in 0..mark {
            if let Some(value) = leader_log.get(&offset) {
                self.acknowledge(offset, value.clone());
            }
        }
        for node in to {
            // A mark reaches a follower only over a session (#641).
            let fresh = *node != leader && !self.has_session(leader, epoch, *node);
            if *node != leader && !self.session(leader, epoch, *node) {
                continue;
            }
            let Some(replica) = self.up(*node) else {
                continue;
            };
            if let Err((code, reason)) = replica.observe_hwm(&CommittedHwmUpdate {
                range: range(),
                fencing_epoch: epoch,
                committed_high_watermark: mark,
            }) {
                self.note(format!(
                    "{} refused the mark {mark}: {code:?} {reason}",
                    NAMES[*node]
                ));
            }
            self.after_step(*node);
            // A session the mark opened goes on as the driver's does: it
            // sends the mark first, then retransmits from where the
            // follower's status said it ends.
            if fresh {
                self.catch_up(leader, epoch, *node);
            }
        }
    }

    /// The prelude of the shapes with two promotions. False if L does not lead
    /// at the end of it, which only a fault can do.
    fn lead_twice(&mut self) -> bool {
        for _ in 0..2 {
            let epoch = self.granted + 1;
            let Some(Promotion::Established {
                committed_offset, ..
            }) = self.elect(L, epoch)
            else {
                return false;
            };
            self.published = self.published.max(committed_offset);
            if !self.lead(L, epoch) {
                return false;
            }
        }
        true
    }

    /// Step 2: L appends `records` at `epoch`, R first, C partitioned away.
    fn leader_appends_the_disputed_suffix(&mut self, epoch: u64, records: std::ops::Range<u64>) {
        let Some(leader) = self.up(L) else {
            return;
        };
        if self.shape == Shape::UnackedOutvoted {
            // L's own copies stay in its page cache: they die with it.
            leader.set_hold_fsync(true);
        }
        for offset in records {
            if !self.still_the_same(L, &leader) {
                self.note(format!(
                    "L is gone; nothing more is appended under epoch {epoch}"
                ));
                return;
            }
            let request = self.new_record(format!("e{epoch}-o{offset}"), epoch, L, offset);
            if self.replicate(L, &request, &[R]) {
                self.note(format!("acknowledged {} at {offset}", value_of(&request)));
                self.history.acknowledged(&value_of(&request), offset);
                self.acknowledge(offset, value_of(&request));
            }
        }
    }

    /// Metadata grants `epoch` to `candidate`; every other up node's lease
    /// watcher adopts it.
    fn grant(&mut self, candidate: usize, epoch: u64) {
        self.granted = epoch;
        self.chain.push(granted(epoch, candidate));
        self.note(format!(
            "metadata grants epoch {epoch} to {}",
            NAMES[candidate]
        ));
        for node in 0..3 {
            let Some(replica) = self.up(node) else {
                continue;
            };
            if node != candidate {
                replica.adopt_fencing_epoch(epoch);
            }
            self.nodes[node].meta.set(epoch);
            self.after_step(node);
        }
    }

    /// One election: fence, probe, judge and vote, as `ReplicaPlaneProbe`
    /// and `establish` do.
    fn elect(&mut self, candidate: usize, epoch: u64) -> Option<Promotion> {
        self.grant(candidate, epoch);
        let (promotion, probes) = self.ask_and_judge(candidate, epoch)?;
        if let Promotion::Established {
            committed_offset, ..
        } = promotion
        {
            report_to(&mut self.chain, established(committed_offset, &probes));
        }
        Some(promotion)
    }

    /// The election without its grant: what a candidate does again on every
    /// round it holds a refused epoch, and before it takes another (#727).
    fn ask(&mut self, candidate: usize, epoch: u64) -> Option<Promotion> {
        let (promotion, _) = self.ask_and_judge(candidate, epoch)?;
        Some(promotion)
    }

    /// The verdict, and the answers as they were counted.
    fn ask_and_judge(
        &mut self,
        candidate: usize,
        epoch: u64,
    ) -> Option<(Promotion, Vec<ReplicaProbe>)> {
        let own = self.up(candidate)?;
        let vote = own.fence_locally(epoch).ok();
        let lineage = own.epoch_starts();
        let candidate_tail = match vote {
            Some(committed) => own.next_offset().max(committed),
            None => u64::MAX,
        };
        self.after_step(candidate);
        if !self.still_the_same(candidate, &own) {
            return None;
        }
        let mut probes = vec![ReplicaProbe {
            node_id: node_id(candidate),
            local_committed_offset: vote,
            lineage: if lineage.is_empty() && vote != Some(0) {
                AnswerLineage::Unknown
            } else {
                AnswerLineage::Agreed
            },
            holds: None,
        }];
        for node in 0..3 {
            if node == candidate {
                continue;
            }
            let Some(replica) = self.up(node) else {
                probes.push(ReplicaProbe {
                    node_id: node_id(node),
                    local_committed_offset: None,
                    lineage: AnswerLineage::Unknown,
                    holds: None,
                });
                continue;
            };
            let answer = replica.fence(epoch, &lineage);
            // A process that died during the fence sent no reply.
            let dead = self.nodes[node].disk.has_crashed();
            let probe = match answer {
                Ok(outcome) if !dead => {
                    let verdict = fenced_lineage(
                        &lineage,
                        &outcome.epoch_starts,
                        outcome.next_offset,
                        outcome.truncated_records,
                        candidate_tail,
                    );
                    // The reply leaves the process here. Only a dispute a
                    // reply announced can be forgotten in #635's sense; one
                    // installed by a fence that died before replying leaves
                    // the replica absent from the election, and the next
                    // leader's session fences it (#641).
                    let (_, reported) = replica.replication_status();
                    self.announced_dispute[node] = reported < replica.next_offset();
                    self.note(format!(
                        "{} fenced at {epoch}: committed {}, next {}, truncated {}, {verdict:?}",
                        NAMES[node],
                        outcome.local_committed_offset,
                        outcome.next_offset,
                        outcome.truncated_records
                    ));
                    ReplicaProbe {
                        node_id: node_id(node),
                        local_committed_offset: Some(outcome.local_committed_offset),
                        lineage: verdict,
                        holds: None,
                    }
                }
                Ok(_) => ReplicaProbe {
                    node_id: node_id(node),
                    local_committed_offset: None,
                    lineage: AnswerLineage::Unknown,
                    holds: None,
                },
                Err((code, reason)) => {
                    self.note(format!(
                        "{} refused the fence at {epoch}: {code:?} {reason}",
                        NAMES[node]
                    ));
                    ReplicaProbe {
                        node_id: node_id(node),
                        local_committed_offset: None,
                        lineage: AnswerLineage::Unknown,
                        holds: None,
                    }
                }
            };
            probes.push(probe);
            self.after_step(node);
        }
        if !self.still_the_same(candidate, &own) {
            return None;
        }
        let behind = judge_who_is_behind(candidate, &lineage, &self.chain, &mut probes);
        if !behind.is_empty() {
            self.note(format!("behind: {}", listed(&behind)));
        }
        // Only a disk that was put back may hold less than it did. Any other
        // replica called behind is a healthy one that a range may need.
        let put_back = match self.fault {
            Fault::DiskRestored { node, .. } => Some(node_id(node)),
            _ => None,
        };
        let accused: Vec<Behind> = behind
            .into_iter()
            .filter(|replica| Some(replica.node) != put_back)
            .collect();
        if !accused.is_empty() {
            self.violations.push(Violation::Liveness(format!(
                "behind on an intact disk: {}",
                listed(&accused)
            )));
        }
        // What a candidate knows of acknowledged records (#727): the floor
        // metadata has, and the marks it has seen. No set is recorded here.
        let mark = own.cluster_committed().get();
        let known = records_are_known(Some(self.published), Some(mark));
        let rule = EmptyReplicas::rule(known, None, None);
        for node in set_aside_empty(&mut probes, node_id(candidate), &rule) {
            self.note(format!("{node} holds nothing, so it does not count"));
        }
        let promotion = establish(
            &probes,
            REPLICATION_FACTOR,
            node_id(candidate),
            Some(self.published),
        );
        self.note(format!(
            "{} at epoch {epoch} (own vote {vote:?}): {promotion:?}",
            NAMES[candidate]
        ));
        if self.first_promotion.is_none() {
            self.first_promotion = Some((candidate, promotion.clone()));
        }
        self.last_promotion = Some(promotion.clone());
        Some((promotion, probes))
    }

    /// Bring `follower` up to the leader's log, from where its reconnect
    /// status says it ends.
    fn catch_up(&mut self, leader: usize, epoch: u64, follower: usize) -> bool {
        if self.nodes[follower].stays_out.is_some() {
            return true;
        }
        if !self.session(leader, epoch, follower) {
            return false;
        }
        let Some(replica) = self.up(follower) else {
            return false;
        };
        let (_, from) = replica.replication_status();
        let leader_log = durable_records(&self.nodes[leader].disk);
        let tail = end_of(&leader_log);
        for offset in from..tail {
            let value = leader_log
                .get(&offset)
                .expect("a leader's durable log has no holes")
                .clone();
            let mut request = self.templates[&value].clone();
            request.fencing_epoch = epoch;
            request.leader_node_id = node_id(leader);
            request.expected_base_offset = offset;
            if !self.send(follower, &request) {
                return false;
            }
        }
        true
    }

    /// A new record from `leader`, replicated to every up follower once each
    /// is caught up. Returns whether it committed and was published.
    fn produce(&mut self, leader: usize, epoch: u64, value: String) -> bool {
        let Some(own) = self.up(leader) else {
            return false;
        };
        let followers: Vec<usize> = (0..3).filter(|node| *node != leader).collect();
        for follower in &followers {
            self.catch_up(leader, epoch, *follower);
        }
        if !self.still_the_same(leader, &own) {
            return false;
        }
        let offset = own.next_offset();
        let request = self.new_record(value, epoch, leader, offset);
        let up: Vec<usize> = followers
            .iter()
            .copied()
            .filter(|node| self.nodes[*node].replica.is_some())
            .collect();
        if !self.replicate(leader, &request, &up) {
            self.note(format!("{} did not commit", value_of(&request)));
            return false;
        }
        self.note(format!("acknowledged {} at {offset}", value_of(&request)));
        self.history.acknowledged(&value_of(&request), offset);
        self.acknowledge(offset, value_of(&request));
        self.publish_mark(leader, epoch, offset + 1, &[0, 1, 2]);
        self.still_the_same(leader, &own)
    }

    /// The established leader's first writes: its marker, then one new
    /// record. False when it lost leadership or could not commit.
    fn lead(&mut self, leader: usize, epoch: u64) -> bool {
        // Leadership belongs to this process. A leader that restarted is a
        // follower until an election says otherwise.
        let Some(own) = self.up(leader) else {
            return false;
        };
        self.leading = Some(Arc::clone(&own));
        for attempt in 0..3 {
            if self.produce(leader, epoch, format!("marker-e{epoch}-{attempt}")) {
                return self.produce(leader, epoch, format!("post-e{epoch}"))
                    && self.still_the_same(leader, &own);
            }
            if !self.still_the_same(leader, &own) {
                return false;
            }
        }
        false
    }

    /// An orderly reopen of `node`'s directory: commit, drop, open.
    /// True when the node came out of the flip still holding the role: the
    /// same process reopened its directory. A death or crash during the flip
    /// restarts it as a follower, and leadership then needs a new election
    /// (#646 review).
    fn role_flip(&mut self, node: usize) -> bool {
        let Some(replica) = self.up(node) else {
            return false;
        };
        self.note(format!(
            "{} reopens its directory for the role flip",
            NAMES[node]
        ));
        if let Err(error) = replica.quiesce() {
            self.note(format!("{} pre-flip commit failed: {error}", NAMES[node]));
        }
        // The step is counted while the process still holds its replica, so
        // a death scheduled here fires (#646 review: taken first, the
        // replica was already gone and the kill was skipped). A death or a
        // crash restarts the node from its directory as a follower: the
        // process that won the election is gone, and with it the role.
        self.after_step(node);
        if !self.still_the_same(node, &replica) {
            self.note(format!(
                "{} died during the role flip; its leadership died with it",
                NAMES[node]
            ));
            return false;
        }
        self.nodes[node].replica = None;
        drop(replica);
        self.restart(node);
        self.nodes[node].replica.is_some()
    }

    /// Restart the nodes the scenario held down. True if there were any.
    fn release_held_down(&mut self) -> bool {
        let mut released = false;
        for node in 0..3 {
            if self.nodes[node].held_down {
                self.nodes[node].held_down = false;
                self.nodes[node].disk.reboot();
                self.restart(node);
                released = true;
            }
        }
        released
    }

    fn run(mut self, first_op: [u64; 3]) -> Outcome {
        // Step 2.
        match self.shape {
            Shape::PromotedTwice | Shape::PromotedTwiceFollowerDown => {
                if self.lead_twice() {
                    let next = self.up(L).expect("L leads").next_offset();
                    self.leader_appends_the_disputed_suffix(
                        self.granted,
                        next..next + AFTER_TWO_PROMOTIONS,
                    );
                }
                // The one that counts is the first without L.
                self.first_promotion = None;
            }
            _ => self.leader_appends_the_disputed_suffix(OLD_EPOCH, DISPUTED),
        }
        self.leader_died_after = self.steps;
        // Step 3: L dies before R learns the mark moved past 5.
        if self.nodes[L].replica.is_some() {
            self.note("L dies before R learns the mark".to_owned());
            self.kill(L);
            self.nodes[L].disk.reboot();
        }
        self.nodes[L].replica = None;
        match self.shape {
            Shape::AckedLeaderStaysDown | Shape::PromotedTwice => self.nodes[L].held_down = true,
            Shape::AckedLeaderReturns | Shape::UnackedOutvoted => self.restart(L),
            Shape::PromotedTwiceFollowerDown => {
                self.restart(L);
                self.note("R goes down".to_owned());
                self.kill(R);
                self.nodes[R].disk.reboot();
                self.nodes[R].held_down = true;
            }
        }
        match self.fault {
            Fault::SegmentFilesLost { node } => self.lose_files(node, "range-"),
            Fault::DirectoryEmptied { node } => self.lose_files(node, ""),
            _ => {}
        }

        // Steps 4-7.
        let mut final_leader = None;
        let mut round = 0;
        while self.elections < MAX_ELECTIONS {
            let candidate = CANDIDATE_ORDER[round % 3];
            round += 1;
            if self.nodes[candidate].replica.is_none() {
                if (0..3).all(|node| self.nodes[node].replica.is_none())
                    && !self.release_held_down()
                {
                    break;
                }
                continue;
            }
            self.elections += 1;
            let epoch = self.granted + 1;
            let Some(promotion) = self.elect(candidate, epoch) else {
                continue;
            };
            let Promotion::Established {
                committed_offset, ..
            } = promotion
            else {
                // Two refusals in a row with L held down: let it back.
                if self.elections >= 3 {
                    self.release_held_down();
                }
                continue;
            };
            self.published = self.published.max(committed_offset);
            // The process that won. `elect` checked it was still running
            // when `establish` answered; leadership is this process's, not
            // the node's (#646 review): a candidate that dies during the
            // deposed leader's flip and restarts is a follower.
            let Some(winner) = self.up(candidate) else {
                continue;
            };
            // The role flip `data_node` performs: the deposed leader and the
            // new one each reopen their directory, so nothing held in memory
            // (a kept dispute included) crosses the flip.
            if let Some(deposed) = self.leader.take() {
                if deposed != candidate {
                    self.role_flip(deposed);
                }
            }
            if !self.still_the_same(candidate, &winner) {
                self.note(format!(
                    "{} died during the deposed leader's role flip; its leadership died with it",
                    NAMES[candidate]
                ));
                continue;
            }
            if !self.role_flip(candidate) {
                continue;
            }
            let Some(leading) = self.up(candidate) else {
                continue;
            };
            self.leader = Some(candidate);
            if !self.lead(candidate, epoch) {
                continue;
            }
            // Step 7: everyone comes back, catches up and learns the final
            // mark. Retried, since a fault can land here too.
            self.release_held_down();
            for _ in 0..3 {
                for node in 0..3 {
                    if self.nodes[node].replica.is_none() && !self.nodes[node].held_down {
                        self.nodes[node].disk.reboot();
                        self.restart(node);
                    }
                }
                let own = Arc::clone(&leading);
                if !self.still_the_same(candidate, &own) {
                    break;
                }
                let mut finished = true;
                for follower in (0..3).filter(|node| *node != candidate) {
                    finished &= self.catch_up(candidate, epoch, follower);
                }
                if !self.still_the_same(candidate, &own) {
                    break;
                }
                if finished {
                    let mark = own.next_offset();
                    self.publish_mark(candidate, epoch, mark, &[0, 1, 2]);
                    if self.still_the_same(candidate, &own) {
                        final_leader = Some(candidate);
                    }
                    break;
                }
            }
            if final_leader.is_some() {
                break;
            }
        }

        match final_leader {
            Some(leader) => self.check(leader),
            None => self.violations.push(Violation::Liveness(format!(
                "no leader finished within {MAX_ELECTIONS} elections"
            ))),
        }
        if final_leader.is_none() {
            self.check_majority_durability();
            self.history.unserved = true;
        }
        Outcome {
            history: self.history,
            violations: self.violations,
            last_promotion: self.last_promotion,
            forgotten_disputes: self.forgotten_disputes,
            log: self.log,
            traces: self.nodes.iter().map(|node| node.disk.trace()).collect(),
            first_op,
            steps: self.steps,
            ends: self.ends,
            leader_died_after: self.leader_died_after,
            copy_put_back: self.copy_put_back,
            first_promotion: self.first_promotion,
            final_leader,
            acknowledged: self.acknowledged,
        }
    }

    /// With no leader to read back from, the safety invariant is that every
    /// acknowledged record is still durable, with its bytes, on a majority.
    fn check_majority_durability(&mut self) {
        let logs: Vec<BTreeMap<u64, String>> = (0..3)
            .map(|node| durable_records(&self.nodes[node].disk))
            .collect();
        for (offset, expected) in &self.acknowledged {
            let holders = logs
                .iter()
                .filter(|log| log.get(offset) == Some(expected))
                .count();
            if holders < REPLICATION_FACTOR / 2 + 1 {
                self.violations.push(Violation::AckedRecordLost {
                    offset: *offset,
                    expected: expected.clone(),
                    found: None,
                });
            }
        }
    }

    /// The safety invariants, read back from each disk.
    fn check(&mut self, leader: usize) {
        let leader_log = durable_records(&self.nodes[leader].disk);
        for (offset, expected) in &self.acknowledged {
            let found = leader_log.get(offset).cloned();
            if found.as_deref() != Some(expected.as_str()) {
                self.violations.push(Violation::AckedRecordLost {
                    offset: *offset,
                    expected: expected.clone(),
                    found,
                });
            }
        }
        let mark = self
            .up(leader)
            .map_or(0, |replica| replica.cluster_committed().get());
        for node in (0..3).filter(|node| *node != leader) {
            if self.nodes[node].stays_out.is_some() {
                continue;
            }
            let held = durable_records(&self.nodes[node].disk);
            self.history.reads.push((node, held.clone(), mark));
            for offset in 0..mark {
                let holds = held.get(&offset).cloned();
                let expected = leader_log.get(&offset).cloned().unwrap_or_default();
                if holds.as_deref() != Some(expected.as_str()) {
                    self.violations.push(Violation::DivergedBelowMark {
                        node,
                        offset,
                        leader: expected,
                        holds,
                    });
                    break;
                }
            }
        }
        // The final leader's read comes last: the checker judges every
        // acknowledgement against the last read.
        self.history.reads.push((leader, leader_log, mark));
    }
}

/// A cluster reopened from the setup disks, and each disk's operation count
/// once its replica is up.
fn open_cluster(shape: Shape, setup: &[SimDiskState]) -> (Cluster, [u64; 3]) {
    let mut nodes = Vec::new();
    for disk_state in setup {
        let disk = SimStorage::new();
        disk.restore(disk_state);
        nodes.push(Node {
            env: disk.env(SEED),
            disk,
            meta: MetaFencingEpoch::new(OLD_EPOCH),
            replica: None,
            held_down: false,
            stays_out: None,
        });
    }
    let mut cluster = Cluster {
        shape,
        fault: Fault::None,
        nodes,
        granted: OLD_EPOCH,
        published: 0,
        leader: None,
        steps: 0,
        elections: 0,
        acknowledged: (0..SHARED)
            .map(|offset| (offset, format!("e{OLD_EPOCH}-o{offset}")))
            .collect(),
        templates: HashMap::new(),
        next_producer: 1_000,
        violations: Vec::new(),
        forgotten_disputes: Vec::new(),
        log: Vec::new(),
        first_promotion: None,
        last_promotion: None,
        announced_dispute: [false; 3],
        sessions: [None, None, None],
        history: ClientHistory::default(),
        ends: Vec::new(),
        leader_died_after: 0,
        copy: None,
        leading: None,
        chain: Vec::new(),
        copy_put_back: None,
    };
    // The shared records' requests, for resending them in a catch-up. Setup
    // acknowledged each of them.
    for offset in 0..SHARED {
        let request = cluster.new_record(format!("e{OLD_EPOCH}-o{offset}"), OLD_EPOCH, L, offset);
        cluster.history.acknowledged(&value_of(&request), offset);
    }
    let mut first_op = [0; 3];
    for node in 0..3 {
        let opened = open_replica(node, &cluster.nodes[node].env, &cluster.nodes[node].meta)
            .expect("a setup disk opens");
        cluster.nodes[node].replica = Some(opened);
        first_op[node] = cluster.nodes[node].disk.op_count();
    }
    cluster.open_setup_sessions();
    (cluster, first_op)
}

/// Run one shape under one fault, from the setup disks.
fn run(shape: Shape, fault: Fault, setup: &[SimDiskState]) -> Outcome {
    let (mut cluster, first_op) = open_cluster(shape, setup);
    if let Fault::Storage { node, plan } | Fault::DiskLost { node, plan } = fault {
        cluster.nodes[node].disk.set_fault(plan);
    }
    if matches!(fault, Fault::SegmentFilesLost { .. }) {
        // L's own promotion published at most what every replica held.
        cluster.published = SHARED;
    }
    cluster.fault = fault;
    cluster.run(first_op)
}

/// Every fault the sweep runs for `shape`, derived from its clean run.
fn faults_for(clean: &Outcome) -> Vec<Fault> {
    let mut faults = storage_faults(&clean.traces, clean.first_op);
    for step in 1..=clean.steps {
        for node in 0..3 {
            faults.push(Fault::ProcessDeath { node, step });
        }
    }
    faults
}

/// A crash before every storage operation each node performed from `first_op`
/// on, and during each of its writes.
fn storage_faults(traces: &[Vec<vtop_log::sim::TraceEntry>], first_op: [u64; 3]) -> Vec<Fault> {
    let mut faults = Vec::new();
    for node in 0..3 {
        for entry in traces[node]
            .iter()
            .filter(|entry| entry.index >= first_op[node])
        {
            faults.push(Fault::Storage {
                node,
                plan: FaultPlan::CrashBefore(entry.index),
            });
            if entry.kind == TraceKind::HandleWrite && entry.len > 0 {
                let len = entry.len as usize;
                let mut cuts = vec![1, len / 2, len - 1];
                cuts.sort_unstable();
                cuts.dedup();
                for byte_cut in cuts.into_iter().filter(|cut| *cut > 0 && *cut < len) {
                    faults.push(Fault::Storage {
                        node,
                        plan: FaultPlan::CrashDuringWrite {
                            op: entry.index,
                            byte_cut,
                        },
                    });
                }
            }
        }
    }
    faults
}

/// What the sweep of one shape found.
struct Sweep {
    runs: usize,
    passed: usize,
    /// Failures matching a known issue: the issue numbers, then the case.
    known: Vec<(BTreeSet<u32>, String)>,
    new_failures: Vec<(String, String)>,
}

/// No issue is open: #635, #640 and #641 are fixed. A future one gets its
/// number and title here, with a signature in `Outcome::known_issues`.
fn issue_title(_issue: u32) -> &'static str {
    "unknown"
}

fn issue_labels(issues: &BTreeSet<u32>) -> String {
    issues
        .iter()
        .map(|issue| format!("#{issue}, {}", issue_title(*issue)))
        .collect::<Vec<_>>()
        .join("; ")
}

/// One line per violation, for the summary.
fn summary(outcome: &Outcome) -> String {
    outcome
        .violations
        .iter()
        .map(|violation| match violation {
            Violation::AckedRecordLost {
                offset,
                expected,
                found,
            } => format!("acked {expected} at {offset} lost (final leader holds {found:?})"),
            Violation::AcknowledgedRecordReplaced {
                offset,
                acknowledged,
                replaced_by,
            } => format!("acked {acknowledged} at {offset} replaced by {replaced_by}"),
            Violation::AckWithoutTheRecord {
                node,
                offset,
                sent,
                holds,
            } => format!(
                "{} acked {sent} at {offset} holding {holds:?}",
                NAMES[*node]
            ),
            Violation::DivergedBelowMark {
                node,
                offset,
                leader,
                holds,
            } => format!(
                "{} holds {holds:?} at {offset} below the mark, leader {leader}",
                NAMES[*node]
            ),
            Violation::Liveness(why)
                if outcome.log.iter().any(|line| {
                    line.contains("kept in dispute") && line.contains("below its high-water mark")
                }) =>
            {
                format!(
                    "liveness: {why}; a replica refused every append over a dispute it kept \
                     below its own high-water mark"
                )
            }
            Violation::Liveness(why) => format!("liveness: {why}"),
        })
        .collect::<Vec<_>>()
        .join("; ")
}

fn sweep(shape: Shape, setup: &[SimDiskState]) -> Sweep {
    let clean = run(shape, Fault::None, setup);
    if !clean.violations.is_empty() {
        write_history(&clean, &format!("promotion-sweep-{shape:?}-no-fault"));
    }
    assert!(
        clean.violations.is_empty(),
        "the clean run of {shape:?} must pass before faults are swept:\n{}",
        clean.report(shape, &Fault::None)
    );
    let mut result = Sweep {
        runs: 0,
        passed: 0,
        known: Vec::new(),
        new_failures: Vec::new(),
    };
    let histories = failing_histories_per_shape();
    let mut written = 0;
    for fault in faults_for(&clean) {
        let outcome = run(shape, fault, setup);
        result.runs += 1;
        if !outcome.violations.is_empty() && written < histories {
            written += 1;
            let name = format!("promotion-sweep-{shape:?}-failing-{written}");
            if write_history(&outcome, &name) {
                eprintln!("client history {name}: {fault}: {}", summary(&outcome));
            }
        }
        let known = outcome.known_issues();
        if std::env::var_os("VTOP_SWEEP_VERBOSE").is_some() {
            let verdict = match (&known, outcome.violations.is_empty()) {
                (_, true) => "pass".to_owned(),
                (Some(issues), false) => {
                    format!("{}: {}", issue_labels(issues), summary(&outcome))
                }
                (None, false) => format!("NEW: {}", summary(&outcome)),
            };
            eprintln!("RESULT {shape:?} | {fault} | {verdict}");
        }
        if outcome.violations.is_empty() {
            result.passed += 1;
        } else if let Some(issues) = known {
            result
                .known
                .push((issues, format!("{fault}: {}", summary(&outcome))));
        } else {
            result.new_failures.push((
                format!("{fault}: {}", summary(&outcome)),
                outcome.report(shape, &fault),
            ));
        }
    }
    result
}

fn assert_sweep(shape: Shape) {
    let setup = setup_disks();
    let result = sweep(shape, &setup);
    eprintln!(
        "{shape:?}: {} runs, {} passed, {} matching a known issue (none is open); {} new \
         failures",
        result.runs,
        result.passed,
        result.known.len(),
        result.new_failures.len()
    );
    for (issues, case) in &result.known {
        eprintln!("  EXPECTED FAILURE ({}): {case}", issue_labels(issues));
    }
    for (case, _) in &result.new_failures {
        eprintln!("  NEW FAILURE: {case}");
    }
    assert!(
        result.new_failures.is_empty(),
        "{} of {} crash points lost an acknowledged record, acked a record a replica \
         does not hold, or never finished. First:\n{}",
        result.new_failures.len(),
        result.runs,
        result.new_failures[0].1
    );
}

/// The issue's own sequence with no fault: C is refused because R kept
/// 5..10 and answered 10, R is established, and nothing acknowledged is
/// lost. Before #616, R truncated 5..10 at the fence and C was established
/// at 5, losing five acknowledged records.
#[test]
fn the_611_sequence_without_a_fault_loses_no_acknowledged_record() {
    let setup = setup_disks();
    // Every shape's history is written before any assertion can stop the
    // test, so a build with a bug re-introduced still leaves all three.
    let outcomes: Vec<(Shape, Outcome)> = SHAPES
        .into_iter()
        .map(|shape| {
            let outcome = run(shape, Fault::None, &setup);
            write_history(&outcome, &format!("promotion-sweep-{shape:?}-no-fault"));
            (shape, outcome)
        })
        .collect();
    for (shape, outcome) in outcomes {
        assert!(
            outcome.violations.is_empty(),
            "{}",
            outcome.report(shape, &Fault::None)
        );
        let (candidate, promotion) = outcome.first_promotion.clone().expect("an election ran");
        assert_eq!(candidate, C, "metadata grants C first");
        match shape {
            Shape::AckedLeaderStaysDown | Shape::AckedLeaderReturns => {
                assert!(
                    DISPUTED
                        .clone()
                        .all(|offset| outcome.acknowledged.contains_key(&offset)),
                    "precondition: 5..10 were acknowledged\n{}",
                    outcome.report(shape, &Fault::None)
                );
                // Refused by R's answer alone (L down), or by L's and R's
                // together, which put the floor itself above C.
                let refused = match shape {
                    Shape::AckedLeaderStaysDown => matches!(
                        promotion,
                        Promotion::CandidateBehindVoters {
                            candidate_offset: SHARED,
                            votes: 1,
                            ..
                        }
                    ),
                    _ => matches!(
                        promotion,
                        Promotion::LeaderBehind {
                            leader_committed_offset: Some(SHARED),
                            ..
                        }
                    ),
                };
                assert!(
                    refused,
                    "C lacks acknowledged 5..10 and must be refused: {promotion:?}\n{}",
                    outcome.report(shape, &Fault::None)
                );
                assert_ne!(outcome.final_leader, Some(C));
            }
            Shape::UnackedOutvoted => {
                assert!(
                    !DISPUTED.clone().any(|offset| outcome
                        .acknowledged
                        .get(&offset)
                        .is_some_and(|value| value.starts_with(&format!("e{OLD_EPOCH}-")))),
                    "precondition: nothing past 5 was acknowledged under epoch 18"
                );
                assert!(
                    matches!(
                        promotion,
                        Promotion::Established {
                            committed_offset: SHARED,
                            ..
                        }
                    ),
                    "C and L outvote R: {promotion:?}\n{}",
                    outcome.report(shape, &Fault::None)
                );
                assert_eq!(outcome.final_leader, Some(C));
            }
            Shape::PromotedTwice | Shape::PromotedTwiceFollowerDown => {
                unreachable!("not in SHAPES")
            }
        }
    }
}

#[test]
fn a_crash_at_every_step_of_the_611_sequence_loses_no_acknowledged_record() {
    assert_sweep(Shape::AckedLeaderStaysDown);
}

#[test]
fn a_crash_at_every_step_with_the_deposed_leader_back_loses_no_acknowledged_record() {
    assert_sweep(Shape::AckedLeaderReturns);
}

#[test]
fn a_crash_at_every_step_of_an_outvoted_dispute_loses_no_acknowledged_record() {
    assert_sweep(Shape::UnackedOutvoted);
}

/// Was the first #640 reproduction; passes since #616's 786fb07 and stays
/// as a guard. The established leader R dies after it caught C up on 5..10
/// and committed its marker. Before the #640 fix C filed 5..10 under the
/// epoch it adopted at its own tail and R under 18, so they disagreed about
/// who wrote them, and only L, restarted and agreeing with R, let R be
/// established again; C now files them under 18 as R does. Before 786fb07,
/// C kept the "disputed" 5..12 below its own high-water mark and refused
/// every append from the next leader, so no leader ever finished.
#[test]
fn a_second_failover_after_a_catch_up_still_finishes_with_two_agreeing_replicas() {
    let setup = setup_disks();
    let fault = Fault::ProcessDeath { node: R, step: 30 };
    let outcome = run(Shape::AckedLeaderStaysDown, fault, &setup);
    write_history(&outcome, "promotion-sweep-second-failover");
    assert!(
        outcome.violations.is_empty(),
        "{}",
        outcome.report(Shape::AckedLeaderStaysDown, &fault)
    );
}

/// The index of `node`'s `ordinal`-th (from 1) `kind` operation on `file`
/// in the clean run of `shape`. Reproductions name a crash point this way,
/// not by bare index, so a change that adds a storage operation elsewhere
/// (#640 added the lineage sidecar's probe at open) moves the index without
/// moving the crash.
fn nth_op(
    shape: Shape,
    setup: &[SimDiskState],
    node: usize,
    kind: TraceKind,
    file: &str,
    ordinal: usize,
) -> u64 {
    let clean = run(shape, Fault::None, setup);
    clean.traces[node]
        .iter()
        .filter(|entry| entry.kind == kind && entry.path == Path::new(file))
        .nth(ordinal - 1)
        .unwrap_or_else(|| {
            panic!(
                "the clean {shape:?} run has no {kind:?} #{ordinal} on {}'s {file}",
                NAMES[node]
            )
        })
        .index
}

/// #640, the guard. R leads at 20 after catching C up on 5..10, and L, back
/// before the election, has caught up too. R's disk crashes as R takes its
/// marker, tearing its sixth write to the producer-epoch journal, and is lost,
/// so R stays out. (Until #727 the torn entry alone kept R out, because the
/// journal refused to reopen; it now reopens, so the fault says the disk is
/// lost.) L and C hold identical bytes. Before the fix each filed the records it
/// caught up on under the epoch it adopted at its own tail, so each judged
/// the other's answer Unknown and neither was ever established: the range
/// was unavailable with two healthy replicas. Each now files them under the
/// leader's own entries, so they agree and one of them is established.
#[test]
fn reproduction_two_caught_up_replicas_cannot_prove_a_quorum_after_the_leader_is_lost() {
    let setup = setup_disks();
    let op = nth_op(
        Shape::AckedLeaderReturns,
        &setup,
        R,
        TraceKind::HandleWrite,
        PRODUCER_EPOCHS,
        6,
    );
    let fault = Fault::DiskLost {
        node: R,
        plan: FaultPlan::CrashDuringWrite { op, byte_cut: 28 },
    };
    let outcome = run(Shape::AckedLeaderReturns, fault, &setup);
    write_history(&outcome, "promotion-sweep-reproduction-640");
    assert!(
        outcome.violations.is_empty(),
        "{}",
        outcome.report(Shape::AckedLeaderReturns, &fault)
    );
}

/// #641, found by the sweep: the "absent replica" gap `promotion.rs` listed.
/// R's disk dies before it acks L's first record of 5..10, so L holds 5..10
/// unacknowledged. L dies, C and R establish C at 5, and L returns without
/// having been fenced by that election. It used to report its full tail and
/// keep its epoch-18 records under the new leader's published mark (the
/// leader's appends there would be acked as duplicates, #261). C's session
/// with L now opens with C's fence: L keeps 5..10 in dispute, reports 5, and
/// discards them on C's first record there, then catches up.
#[test]
fn reproduction_a_returning_deposed_leader_keeps_its_unacknowledged_suffix_under_the_mark() {
    let setup = setup_disks();
    // R's second length probe of its producer-epoch journal (op 67 when the
    // sweep found it), named by kind, file and ordinal so a storage
    // operation added elsewhere cannot move the crash.
    let op = nth_op(
        Shape::AckedLeaderStaysDown,
        &setup,
        R,
        TraceKind::HandleLen,
        PRODUCER_EPOCHS,
        2,
    );
    let fault = Fault::Storage {
        node: R,
        plan: FaultPlan::CrashBefore(op),
    };
    let outcome = run(Shape::AckedLeaderStaysDown, fault, &setup);
    write_history(&outcome, "promotion-sweep-reproduction-641");
    assert!(
        outcome.violations.is_empty(),
        "{}",
        outcome.report(Shape::AckedLeaderStaysDown, &fault)
    );
}

/// #727, the acknowledged record a later leader cut. A leads at 1 and puts `r`
/// on itself, B leads at 2 and puts `x` there, A leads at 3 and `r` is resent.
/// Without the rule it was acknowledged at once, B's log then counted as newer
/// than C's, and B led again and cut `r` from C.
#[test]
fn reproduction_inherited_record_acknowledged_after_two_failovers_v1() {
    inherited_record::assert_reproduction(false);
}

/// The same on a v2 range, where B's marker is in the place of `r` too.
#[test]
fn reproduction_inherited_record_acknowledged_after_two_failovers_v2() {
    inherited_record::assert_reproduction(true);
}

#[test]
fn a_crash_at_every_step_of_a_resend_after_two_failovers_loses_no_record_v1() {
    inherited_record::assert_sweep(inherited_record::Shape::TwoFailovers, false);
}

#[test]
fn a_crash_at_every_step_of_a_resend_after_two_failovers_loses_no_record_v2() {
    inherited_record::assert_sweep(inherited_record::Shape::TwoFailovers, true);
}

/// The same when metadata is restored in between from a copy that lacks B's
/// epoch. Whoever leads next is named as its holder, and wrote nothing under it.
#[test]
fn a_crash_at_every_step_after_metadata_forgot_an_epoch_loses_no_record_v1() {
    inherited_record::assert_sweep(inherited_record::Shape::MetadataForgets, false);
}

#[test]
fn a_crash_at_every_step_after_metadata_forgot_an_epoch_loses_no_record_v2() {
    inherited_record::assert_sweep(inherited_record::Shape::MetadataForgets, true);
}

/// The same, and whoever dies between its grant and its promotion is back while
/// that lease still runs.
#[test]
fn a_crash_at_every_step_with_a_restart_within_the_lease_loses_no_record_v1() {
    inherited_record::assert_sweep(inherited_record::Shape::OwnGrantStillRuns, false);
}

#[test]
fn a_crash_at_every_step_with_a_restart_within_the_lease_loses_no_record_v2() {
    inherited_record::assert_sweep(inherited_record::Shape::OwnGrantStillRuns, true);
}

/// NOT WANTED, and written down so that a fix is noticed: an acknowledged
/// record is lost if the disk of the node that led in between was restored
/// from a copy older than its term. Its history says that it never wrote, and
/// nothing tells the leader otherwise. See "Lost replica disk" in
/// docs/reference/limitations.md. When this test fails, the limit is gone:
/// change that page.
#[test]
fn known_limit_a_disk_restored_from_an_older_copy_still_loses_an_acknowledged_record() {
    let (lost, log) = inherited_record::a_restored_disk_hides_a_rival();
    assert!(
        lost.iter().any(|violation| matches!(
            violation,
            Violation::AckedRecordLost { expected, .. } if expected.starts_with("r ")
        )),
        "{lost:?}\n{}",
        log.join("\n")
    );
}

/// L and R acknowledged 5..10, C is behind at 5, and L is down when R comes
/// back without its segment files (#727). An empty R agrees with everyone and
/// outvotes nobody, so it used to make C the leader: 5..10 were hidden and C
/// wrote its own records there. L, back with its log intact, kept 5..10 in
/// dispute when C fenced it, and discarded them when C's first append covered
/// them. R now refuses to start. C is short of a quorum until L is back, and
/// L, which holds every acknowledged record, leads.
#[test]
fn a_replica_without_its_segment_files_does_not_elect_a_leader_that_lacks_its_records() {
    let setup = setup_disks();
    let shape = Shape::AckedLeaderStaysDown;
    let fault = Fault::SegmentFilesLost { node: R };
    let outcome = run(shape, fault, &setup);
    let report = outcome.report(shape, &fault);
    assert!(
        DISPUTED
            .clone()
            .all(|offset| outcome.acknowledged.contains_key(&offset)),
        "precondition: 5..10 were acknowledged\n{report}"
    );
    assert_eq!(
        outcome.first_promotion,
        Some((
            C,
            Promotion::QuorumUnavailable {
                answered: 1,
                required: 2,
                unproven: 0,
            }
        )),
        "C lacks acknowledged 5..10 and must not lead\n{report}"
    );
    assert!(outcome.violations.is_empty(), "{report}");
    assert_eq!(outcome.final_leader, Some(L), "{report}");
}

/// #727, the seven-day soak's wedge, on the real replicas. C has lost its epoch
/// history for good, as to a full disk in the soak. L dies. R can
/// prove its own lineage but not C's, so it is refused, and the lease agent
/// has it ask again at the epoch it was refused at, for days, instead of
/// taking a new one each time.
///
/// Safety: asking again is not a new way to fence or to vote. The verdict
/// stays a refusal however often it is asked, R's log and history do not
/// move, and R's disk sees no operation, so there is no step a crash could
/// cut short that the first fence did not already have. Liveness: once L is
/// back the same question gets a majority, and the next epoch is established
/// with everything acknowledged still there.
#[test]
fn asking_again_at_a_refused_epoch_spends_no_history_and_the_range_recovers() {
    let (mut cluster, _) = open_cluster(Shape::AckedLeaderStaysDown, &setup_disks());
    cluster.kill(C);
    cluster.nodes[C].disk.reboot();
    crate::wedged_range::break_the_epoch_history(&cluster.nodes[C].env);
    cluster.restart(C);
    let led = cluster.elect(L, OLD_EPOCH + 1);
    assert!(
        matches!(led, Some(Promotion::Established { .. })),
        "L leads with R's answer: {led:?}"
    );
    assert!(
        cluster.up(C).expect("C is up").epoch_starts().is_empty(),
        "precondition: C's history is broken"
    );

    cluster.kill(L);
    cluster.nodes[L].disk.reboot();
    cluster.nodes[L].held_down = true;
    let refused_at = OLD_EPOCH + 2;
    let refused = cluster.elect(R, refused_at);
    assert!(
        matches!(refused, Some(Promotion::LineageUnproven { .. })),
        "R cannot prove a majority without L: {refused:?}"
    );

    let r = cluster.up(R).expect("R is up");
    let history = r.epoch_starts();
    let tail = r.next_offset();
    let operations = cluster.nodes[R].disk.op_count();
    // More rounds than the journal has entries.
    for round in 0..5_000 {
        assert_eq!(cluster.ask(R, refused_at), refused, "round {round}");
    }
    assert_eq!(r.epoch_starts(), history, "R's history moved");
    assert_eq!(r.next_offset(), tail, "R's log moved");
    assert_eq!(
        cluster.nodes[R].disk.op_count(),
        operations,
        "asking again touched R's disk"
    );

    cluster.nodes[L].held_down = false;
    cluster.restart(L);
    let asked = cluster.ask(R, refused_at);
    assert!(
        matches!(asked, Some(Promotion::Established { .. })),
        "L is back, so asking says so: {asked:?}"
    );
    let promoted = cluster.elect(R, refused_at + 1);
    assert!(
        matches!(
            promoted,
            Some(Promotion::Established { committed_offset, .. }) if committed_offset >= SHARED
        ),
        "{promoted:?}"
    );
    assert_eq!(r.epoch_starts().len(), history.len() + 1);
    assert!(cluster.violations.is_empty(), "{:?}", cluster.violations);
}

/// The same loss with nothing left on R's disk (#727), so R cannot know and
/// opens an empty range. R acknowledged 5..10 with L and has forgotten it. C
/// knows that records up to 5 were acknowledged, so it does not count an R that
/// holds none of them. Counted, R completed C's majority: C led, wrote over
/// 5..10, and L discarded its copy, the last one, when it returned. Now C waits.
/// L returns and leads with every record, and R is refilled from it.
#[test]
fn a_replica_on_an_empty_disk_does_not_elect_a_leader_that_lacks_its_records() {
    let setup = setup_disks();
    let shape = Shape::AckedLeaderStaysDown;
    let fault = Fault::DirectoryEmptied { node: R };
    let outcome = run(shape, fault, &setup);
    let report = outcome.report(shape, &fault);
    assert!(
        DISPUTED
            .clone()
            .all(|offset| outcome.acknowledged.contains_key(&offset)),
        "precondition: 5..10 were acknowledged\n{report}"
    );
    assert!(outcome.violations.is_empty(), "{report}");
    assert_eq!(
        outcome.first_promotion,
        Some((
            C,
            Promotion::LineageUnproven {
                answered: 1,
                required: 2,
                unproven: 1,
            }
        )),
        "C lacks acknowledged 5..10 and must not lead\n{report}"
    );
    assert_eq!(outcome.final_leader, Some(L), "{report}");
}

/// The client history keeps every acknowledgement, a replaced one included:
/// `b` acknowledged at 1 and then `d` acknowledged at 1 are two `ok` events,
/// which is how the checker sees the replacement (#728). A record sent and
/// never acknowledged is indeterminate, and each replica's read follows the
/// records it holds below the mark, the final leader's last.
#[test]
fn the_client_history_keeps_a_replaced_acknowledgement_and_reads_every_replica() {
    let mut history = ClientHistory::default();
    for value in ["a", "b", "c", "d"] {
        history.sent(value);
    }
    history.acknowledged("a", 0);
    history.acknowledged("b", 1);
    history.acknowledged("d", 1);
    let records = |values: &[&str]| -> BTreeMap<u64, String> {
        (0..)
            .zip(values.iter().map(|value| (*value).to_owned()))
            .collect()
    };
    history.reads.push((R, records(&["a", "b", "c"]), 2));
    history.reads.push((C, records(&["a", "d"]), 2));
    let lines: Vec<Value> = history
        .render()
        .lines()
        .map(|line| serde_json::from_str(line).expect("each line is one JSON event"))
        .collect();
    let produce = |kind: &str, batch: u64, sequence: Option<u64>, offset: Option<u64>| {
        let mut event = json!({"op": "produce", "type": kind, "process": HISTORY_PRODUCER,
            "batch": batch});
        if let Some(sequence) = sequence {
            event["first_sequence"] = json!(sequence);
            event["count"] = json!(1);
        }
        if let Some(offset) = offset {
            event["first_offset"] = json!(offset);
            event["committed_next_offset"] = json!(offset + 1);
        }
        event
    };
    let read = |node: &str, kind: &str, fields: Value| {
        let mut event = json!({"op": "read", "type": kind, "process": format!("read-{node}")});
        for (key, value) in fields.as_object().expect("an object") {
            event[key] = value.clone();
        }
        event
    };
    let mut expected = vec![
        produce("invoke", 1, Some(0), None),
        produce("ok", 1, None, Some(0)),
        produce("invoke", 2, Some(1), None),
        produce("ok", 2, None, Some(1)),
        produce("invoke", 3, Some(3), None),
        produce("ok", 3, None, Some(1)),
        produce("invoke", 4, Some(2), None),
        produce("info", 4, None, None),
        // R holds c at 2, above the mark: not part of its read.
        read(
            "R",
            "records",
            json!({"offset": 0, "first_sequence": 0, "count": 2, "values_match": true}),
        ),
        read("R", "end", json!({"high_watermark": 2, "start_offset": 0})),
        read(
            "C",
            "records",
            json!({"offset": 0, "first_sequence": 0, "count": 1, "values_match": true}),
        ),
        read(
            "C",
            "records",
            json!({"offset": 1, "first_sequence": 3, "count": 1, "values_match": true}),
        ),
        read("C", "end", json!({"high_watermark": 2, "start_offset": 0})),
    ];
    for (time, event) in expected.iter_mut().enumerate() {
        event["time_us"] = json!(time + 1);
    }
    assert_eq!(lines, expected);

    // No leader finished: the history ends with a read nobody served.
    history.reads.clear();
    history.unserved = true;
    let last: Value = serde_json::from_str(
        history
            .render()
            .lines()
            .next_back()
            .expect("the history is not empty"),
    )
    .expect("one JSON event");
    assert_eq!(
        (&last["type"], &last["op"]),
        (&json!("unserved"), &json!("read"))
    );
}

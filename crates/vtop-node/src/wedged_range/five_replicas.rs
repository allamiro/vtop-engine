//! What a leader of five replicas may believe about an older epoch (`rivals.rs`),
//! on real replicas. The cluster of the parent module has three, and there a second
//! copy of a record is a majority. So here the grants, the fences and the appends
//! are made by hand, in the order that matters.

use super::*;
use crate::rivals::{rivals, CountedSet, GrantHistory};

const A: usize = 0;
const B: usize = 1;
const C: usize = 2;
const D: usize = 3;
const E: usize = 4;

struct Five(Vec<Arc<InProcessFollower>>);

impl Five {
    fn new() -> Self {
        let replicas = (0..5).map(|node| {
            let disk = SimStorage::new();
            disk.create_dir_all(std::path::Path::new(DATA_DIR));
            replica_on(&disk.env(SEED), node, 0)
        });
        Self(replicas.collect())
    }

    /// `leader` is granted `epoch`, `up` hear of it, and it fences them. What the
    /// fences brought back, and whose answers a promotion can count.
    fn lead(&self, leader: usize, epoch: u64, up: &[usize]) -> (Vec<FencedHistory>, Vec<Uuid>) {
        for node in up.iter().copied().chain([leader]) {
            let replica = &self.0[node];
            replica
                .meta_fencing_epoch()
                .observe_holder(epoch, node_id(leader));
            replica.adopt_fencing_epoch(epoch);
            replica.meta_fencing_epoch().set(epoch);
        }
        let own = self.0[leader].epoch_starts();
        let tail = self.0[leader].next_offset();
        let mut histories = vec![FencedHistory {
            node_id: node_id(leader),
            fencing_epoch: epoch,
            epoch_starts: own.clone(),
            next_offset: tail,
        }];
        let mut answered = vec![node_id(leader)];
        for node in up.iter().copied() {
            let outcome = self.0[node]
                .fence_sent_by(Some(node_id(leader)), epoch, &own)
                .unwrap_or_else(|refusal| panic!("{node} at {epoch}: {refusal:?}"));
            let lineage = fenced_lineage(
                &own,
                &outcome.epoch_starts,
                outcome.next_offset,
                outcome.truncated_records,
                tail,
            );
            if lineage.is_provable() {
                answered.push(node_id(node));
            }
            histories.push(FencedHistory {
                node_id: node_id(node),
                fencing_epoch: epoch,
                epoch_starts: outcome.epoch_starts,
                next_offset: outcome.next_offset,
            });
        }
        (histories, answered)
    }

    /// `leader` writes `record` under `epoch` on `nodes`.
    fn write(&self, leader: usize, epoch: u64, record: &ReplicaAppendRequest, nodes: &[usize]) {
        let request = ReplicaAppendRequest {
            fencing_epoch: epoch,
            leader_node_id: node_id(leader),
            ..record.clone()
        };
        for node in nodes {
            self.0[*node]
                .apply_append(&request)
                .unwrap_or_else(|refusal| panic!("{node} at {epoch}: {refusal:?}"));
        }
    }

    fn ends_at(&self, node: usize) -> u64 {
        self.0[node].next_offset()
    }
}

fn reported(epoch: u64, holder: usize, outcome: PromotionOutcome) -> AdminTransitionView {
    AdminTransitionView {
        epoch_from: epoch - 1,
        epoch_to: epoch,
        holder_from: None,
        holder_to: node_id(holder),
        grant: vtop_meta::GrantKind::Election,
        granted_at_ms: 0,
        granted_apply_index: epoch,
        outcome: TransitionOutcome::Reported {
            outcome,
            reported_at_ms: 0,
            reported_apply_index: epoch,
        },
        mac: None,
    }
}

fn led(epoch: u64, holder: usize) -> AdminTransitionView {
    let outcome = PromotionOutcome::Established {
        boundary_offset: Some(0),
        sealed_prefix_end: None,
        quorum: Vec::new(),
        votes: 3,
        required: 3,
        attestation: None,
    };
    reported(epoch, holder, outcome)
}

/// Metadata was copied after B had refused to lead under 2, and restored after it
/// had led under 2 after all. B wrote x at offset 0, on itself and D. A holds r
/// there, from epoch 1. It leads at 3 and sends r again, which cuts x at B. At 4
/// B's answer and its log show nothing of x, and metadata has its refusal. But D
/// still holds x, and x is newer than r. So D takes the range from three replicas
/// that hold r, and A must not have acknowledged r at 4.
#[test]
fn a_leader_that_cut_a_record_itself_does_not_believe_an_older_refusal() {
    let five = Five::new();
    let r = append(1, A, 0);
    let mut x = append(2, B, 0);
    x.producer_id = Uuid::from_u128(0xB9);
    x.records[0].value = b"x".to_vec();
    let of_3 = append(3, A, 1);

    five.lead(A, 1, &[]);
    five.write(A, 1, &r, &[A]);
    five.lead(B, 2, &[C, D, E]);
    five.write(B, 2, &x, &[B, D]);

    five.lead(A, 3, &[C, E]);
    five.write(A, 3, &of_3, &[A]);
    let (_, answered) = five.lead(A, 3, &[B]);
    assert_eq!(
        answered,
        [node_id(A)],
        "precondition: B still holds x, and its answer does not count"
    );
    five.write(A, 3, &r, &[B]);

    let (histories, answered) = five.lead(A, 4, &[B, C, E]);
    assert_eq!(
        answered,
        [A, B, C, E].map(node_id),
        "precondition: B's answer counts again"
    );
    let refused = PromotionOutcome::Refused {
        reason: vtop_meta::PromotionRefusal::CandidateBehindVoters,
    };
    let mut chain = GrantHistory::new(&answered);
    for grant in [led(1, A), reported(2, B, refused), led(3, A)] {
        chain.note(&grant);
    }
    let set = CountedSet {
        configured_size: 5,
        recorded: None,
    };
    let found = rivals(node_id(A), 4, set, Some(&chain), &histories);
    five.write(A, 4, &r, &[E]);
    assert_eq!(five.ends_at(E), 1, "precondition: three of five hold r");

    five.lead(D, 5, &[C, E]);
    assert_eq!(five.ends_at(E), 0, "precondition: D's fence cuts r at E");
    let blocks_r = Rival {
        epoch: 2,
        holder: Some(node_id(B)),
        history_rules_out: false,
    };
    assert_eq!(found, [blocks_r], "r was acknowledged at 4 and is lost");
}

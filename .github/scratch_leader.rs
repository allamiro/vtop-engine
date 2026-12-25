//! Scratch: a leader's group commit (append and fsync in one call, with a roll) on a disk where a
//! failed fsync keeps or loses its pages. Lists every fault after which an acknowledged record is
//! gone after a power loss.
use std::io::ErrorKind;
use std::path::Path;
use uuid::Uuid;
use vtop_log::sim::{FaultPlan, SimStorage};
use vtop_log::*;

static ROLLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static HELD: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RUNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn rec(s: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(0xB1),
        producer_epoch: 0,
        sequence: s,
        timestamp_millis: 1000,
        attributes: 0,
        key: b"k".to_vec(),
        value: format!("v{s}").into_bytes(),
    }
}

fn create(env: &env::Env, v2: bool, max: u64) -> SegmentSet {
    let lineage = RangeLineage {
        range_id: Uuid::from_u128(0xC1),
        generation: 0,
        key_range: KeyRange::full(),
        parents: Vec::new(),
    };
    if v2 {
        let mut c = SegmentConfigV2::default();
        c.max_segment_records = max;
        let d = SegmentDescriptorV2 {
            segment_id: Uuid::from_u128(0xE1),
            topic: "t.v1".into(),
            topic_epoch: 1,
            lineage,
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: Uuid::from_u128(1),
            creation_fencing_epoch: 1,
        };
        SegmentSet::create_v2_in(env, "/range", d, c).unwrap()
    } else {
        let mut c = SegmentConfig::default();
        c.max_segment_records = max;
        let d = SegmentDescriptor {
            segment_id: Uuid::from_u128(0xE1),
            topic: "t.v1".into(),
            topic_epoch: 1,
            lineage,
            base_offset: 0,
        };
        SegmentSet::create_in(env, "/range", d, c).unwrap()
    }
}

fn run(
    v2: bool,
    max: u64,
    loses: bool,
    restart: bool,
    fault: Option<FaultPlan>,
) -> Result<(u64, u64), String> {
    RUNS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/range"));
    sim.set_failed_sync_loses_writes(loses);
    let env = sim.env(7);
    let mut set = create(&env, v2, max);
    for s in 0..4 {
        set.append_group_minting(&[rec(s)], Durability::Fsync)
            .unwrap();
    }
    let first = sim.op_count();
    if let Some(fault) = fault {
        sim.set_fault(fault);
    }
    let group: Vec<_> = (4..7).map(rec).collect();
    let answer = set.append_group_minting(&group, Durability::Fsync);
    let last = sim.op_count();
    sim.set_fault(FaultPlan::None);
    if answer.is_err() {
        if restart {
            drop(set);
            set = match SegmentSet::open_in(&env, "/range") {
                // As the data node does at its start.
                Err(LogError::TailSealedWithoutSuccessor { .. }) => {
                    ROLLS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    match SegmentSet::finish_interrupted_roll_in(&env, "/range") {
                        Ok(Ok(set)) => set,
                        Ok(Err(_)) => return Err("ROLL UNPROVEN".to_owned()),
                        Err(e) => return Err(format!("ROLL REFUSED {e}")),
                    }
                }
                opened => opened.map_err(|e| format!("RESTART REFUSED {e}"))?.unwrap(),
            };
            // A leader takes the group again only for what the log lacks.
            let has = set.next_offset() - 4;
            if has > 0 {
                HELD.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            if has < 3 {
                let rest: Vec<_> = (4 + has..7).map(rec).collect();
                set.append_group_minting(&rest, Durability::Fsync)
                    .map_err(|e| format!("RETRY REFUSED {e}"))?;
            }
        } else {
            set.append_group_minting(&group, Durability::Fsync)
                .map_err(|e| format!("RETRY REFUSED {e}"))?;
        }
    }
    set.append_group_minting(&[rec(7)], Durability::Fsync)
        .map_err(|e| format!("NEXT REFUSED {e}"))?;
    drop(set);
    sim.crash();
    sim.reboot();
    let mut log = SegmentSet::open_in(&env, "/range")
        .map_err(|e| format!("LOST, open refused: {e}"))?
        .unwrap();
    let held = log
        .fetch_through(0, usize::MAX, usize::MAX, log.next_offset())
        .map_err(|e| format!("LOST, read refused: {e}"))?;
    let seqs: Vec<_> = held.records.iter().map(|r| r.record.sequence).collect();
    if seqs != (0..8).collect::<Vec<_>>() {
        return Err(format!("LOST, holds {seqs:?}"));
    }
    Ok((first, last))
}

#[test]
fn leader_group() {
    let kind = ErrorKind::StorageFull;
    let mut bad = 0;
    for loses in [false, true] {
        for restart in [false, true] {
            for v2 in [false, true] {
                for max in [1000, 4, 5, 6] {
                    let (first, last) = run(v2, max, loses, restart, None).unwrap();
                    for op in first..last {
                        for fault in [
                            FaultPlan::FailOp { op, kind },
                            FaultPlan::FailOpsFrom { op, kind },
                        ] {
                            if let Err(e) = run(v2, max, loses, restart, Some(fault)) {
                                bad += 1;
                                let sim = SimStorage::new();
                                sim.create_dir_all(Path::new("/range"));
                                let env = sim.env(7);
                                let mut set = create(&env, v2, max);
                                for s in 0..4 {
                                    set.append_group_minting(&[rec(s)], Durability::Fsync)
                                        .unwrap();
                                }
                                let g: Vec<_> = (4..7).map(rec).collect();
                                set.append_group_minting(&g, Durability::Fsync).unwrap();
                                let at = &sim.trace()[op as usize];
                                println!("LEADER loses={loses} restart={restart} v2={v2} max={max} {fault:?} at {:?} {}: {e}", at.kind, at.path.display());
                            }
                        }
                    }
                }
            }
        }
    }
    println!(
        "LEADER bad={bad} runs={RUNS:?} rolls_finished={ROLLS:?} group_held_after_restart={HELD:?}"
    );
}

//! Scratch: what an open answers and leaves behind, for many damaged and
//! interrupted directories. Printed, to be compared between two builds.
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage};
use vtop_log::*;

const ROOT: &str = "/log";

fn record(sequence: u64) -> LogRecord {
    LogRecord { producer_id: Uuid::from_u128(1 + u128::from(sequence % 2)), producer_epoch: 0, sequence: sequence / 2,
        timestamp_millis: 0, attributes: 0, key: Vec::new(), value: sequence.to_be_bytes().to_vec() }
}
fn create(env: &Env, v2: bool) -> VtopLogResult<SegmentSet> {
    let (segment_id, topic) = (Uuid::from_u128(2), "e".to_owned());
    let lineage = RangeLineage::root(Uuid::from_u128(3));
    if v2 {
        let d = SegmentDescriptorV2 { segment_id, topic, topic_epoch: 1, lineage, base_offset: 0, segment_generation: 0,
            creation_node_id: Uuid::from_u128(4), creation_fencing_epoch: 1 };
        SegmentSet::create_v2_in(env, ROOT, d, SegmentConfigV2 { max_segment_records: 2, ..SegmentConfigV2::default() })
    } else {
        let d = SegmentDescriptor { segment_id, topic, topic_epoch: 1, lineage, base_offset: 0 };
        SegmentSet::create_in(env, ROOT, d, SegmentConfig { max_segment_records: 2, ..SegmentConfig::default() })
    }
}
fn workload(env: &Env, v2: bool) -> VtopLogResult<()> {
    let mut set = create(env, v2)?;
    for s in 0..7 { set.append_group_minting(&[record(s)], Durability::Fsync)?; }
    set.truncate_to(6)?; // inside or at the tail
    set.truncate_to(4)?; // across segments
    for s in 4..9 { set.append_group_minting(&[record(s)], Durability::Fsync)?; }
    set.append_group_minting(&[record(9)], Durability::Buffered)?;
    set.commit()?;
    set.retain(&RetentionPolicy { max_total_bytes: 1 }, 5)?;
    set.reconfigure_minting(RollThresholds { max_segment_records: Some(3), ..RollThresholds::default() })?;
    for s in 10..13 { set.append_group_minting(&[record(s)], Durability::Fsync)?; }
    Ok(())
}
fn hash(disk: &SimDiskState) -> String {
    let mut h = blake3::Hasher::new();
    for (p, b) in &disk.files { h.update(p.to_string_lossy().as_bytes()); h.update(&[0]); h.update(&(b.len() as u64).to_be_bytes()); h.update(b); }
    h.finalize().to_hex()[..16].to_owned()
}
fn say(result: VtopLogResult<Option<SegmentSet>>) -> String {
    match result {
        Err(e) => format!("ERR {e}"),
        Ok(None) => "NONE".into(),
        Ok(Some(mut set)) => {
            let (mut at, end) = (set.base_offset(), set.next_offset());
            let mut h = blake3::Hasher::new();
            while at < end {
                match set.fetch_through(at, usize::MAX, usize::MAX, end) {
                    Ok(b) if b.next_offset > at => { at = b.next_offset; for r in b.records { h.update(&r.offset.to_be_bytes()); h.update(&r.record.value); } }
                    other => return format!("OPEN {}..{end} FETCH {:?}", set.base_offset(), other.map(|b| b.next_offset)),
                }
            }
            let more = set.append_group_minting(&[record(set.next_offset())], Durability::Fsync).map(|_| set.next_offset());
            format!("OPEN {}..{end} {} {:?} next append {more:?}", set.base_offset(), &h.finalize().to_hex()[..16], set.active().recovery_report())
        }
    }
}
fn outcomes(sim: &SimStorage, disk: &SimDiskState, what: &str) {
    for how in ["open", "adopt", "finish"] {
        sim.restore(disk);
        let env = sim.env(7);
        let said = match how {
            "open" => say(SegmentSet::open_in(&env, ROOT)),
            "adopt" => say(SegmentSet::adopt_in(&env, ROOT, Uuid::from_u128(99)).map(Some)),
            _ => match SegmentSet::finish_interrupted_roll_in(&env, ROOT) { Ok(Err(why)) => format!("UNPROVEN {why:?}"), Ok(Ok(set)) => say(Ok(Some(set))), Err(e) => say(Err(e)) },
        };
        let after = hash(&sim.snapshot());
        let catalog = StartupCatalog::discover_in(&sim.env(8), ROOT).map(|c| (c.entries.len(), c.quarantined.len()));
        println!("OUTCOME {what} {how}: {} disk {after} then {catalog:?}", said.replace('\n', " "));
    }
}
#[test]
fn print_outcomes() {
    for v2 in [false, true] {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        let empty = sim.snapshot();
        workload(&sim.env(1), v2).unwrap();
        let (whole, ops) = (sim.snapshot(), sim.op_count());
        outcomes(&sim, &whole, &format!("v2={v2} whole"));
        // Damage: bytes, cuts, missing and exchanged files.
        let paths: Vec<PathBuf> = whole.files.keys().cloned().collect();
        for p in &paths {
            let len = whole.files[p].len();
            let n = p.file_name().unwrap().to_string_lossy().into_owned();
            for at in 0..len { for mask in [1u8, 0x80] {
                let mut d = whole.clone(); d.files.get_mut(p).unwrap()[at] ^= mask; outcomes(&sim, &d, &format!("v2={v2} flip {n} {at} {mask}")); } }
            for at in 0..len { let mut d = whole.clone(); d.files.get_mut(p).unwrap().truncate(at); outcomes(&sim, &d, &format!("v2={v2} cut {n} {at}")); }
            { let mut d = whole.clone(); d.files.get_mut(p).unwrap().extend_from_slice(b"junk"); outcomes(&sim, &d, &format!("v2={v2} longer {n}")); }
            for q in &paths {
                let m = q.file_name().unwrap().to_string_lossy().into_owned();
                let mut d = whole.clone(); d.files.remove(p); d.files.remove(q); outcomes(&sim, &d, &format!("v2={v2} without {n} {m}"));
                let mut d = whole.clone(); let b = whole.files[q].clone(); d.files.insert(p.clone(), b); outcomes(&sim, &d, &format!("v2={v2} {n} holds {m}"));
            }
        }
        // Crashes at every operation of the workload, on both kinds of cut.
        let mut seen = BTreeSet::new();
        for op in 0..ops {
            let plans = [FaultPlan::CrashBefore(op), FaultPlan::CrashDuringWrite { op, byte_cut: 0 }, FaultPlan::CrashDuringWrite { op, byte_cut: 1 },
                FaultPlan::CrashDuringWrite { op, byte_cut: 20 }, FaultPlan::CrashDuringWrite { op, byte_cut: 150 }, FaultPlan::CrashDuringWrite { op, byte_cut: 100_000 }];
            for plan in plans {
                sim.restore(&empty);
                sim.set_fault(plan);
                let _ = workload(&sim.env(1), v2);
                if !sim.has_crashed() { continue; }
                sim.reboot();
                let disk = sim.snapshot();
                if !seen.insert(hash(&disk)) { continue; }
                outcomes(&sim, &disk, &format!("v2={v2} {plan:?}"));
            }
        }
        println!("CRASH STATES v2={v2}: {} over {ops} operations", seen.len());
    }
}
/// Any operation of an open can fail or be the last: the next open of the same
/// directory answers as if this one had not been tried.
#[test]
fn an_open_that_is_cut_short_costs_nothing() {
    let strip = |said: String| said.split(" next append").next().unwrap().to_owned();
    let range_of = |said: &str| said.split(" RecoveryReport").next().unwrap().to_owned();
    let (mut tried, mut wrong) = (0, 0);
    for v2 in [false, true] {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        let empty = sim.snapshot();
        workload(&sim.env(1), v2).unwrap();
        let ops = sim.op_count();
        let mut states = vec![sim.snapshot()];
        let mut stale = sim.snapshot();
        for (p, b) in stale.files.iter_mut() { if p.extension().is_some_and(|k| k == "index" || k == "chunks") { b[0] ^= 1; } }
        states.push(stale);
        for op in (0..ops).step_by(3) {
            sim.restore(&empty); sim.set_fault(FaultPlan::CrashBefore(op)); let _ = workload(&sim.env(1), v2);
            if sim.has_crashed() { sim.reboot(); states.push(sim.snapshot()); }
        }
        let mut seen = BTreeSet::new();
        for disk in states.into_iter().filter(|d| seen.insert(hash(d))) {
            sim.restore(&disk);
            let good = SegmentSet::open_in(&sim.env(7), ROOT);
            if good.is_err() { continue; }
            let n = sim.op_count();
            let good = range_of(&strip(say(good)));
            for op in 0..n { for fault in 0..3 {
                sim.restore(&disk);
                sim.set_fault(match fault { 0 => FaultPlan::CrashBefore(op), 1 => FaultPlan::FailOp { op, kind: std::io::ErrorKind::Other }, _ => FaultPlan::CrashDuringWrite { op, byte_cut: 5 } });
                let first = SegmentSet::open_in(&sim.env(7), ROOT);
                if fault == 1 { if let Ok(Some(set)) = first { let said = range_of(&strip(say(Ok(Some(set))))); if said != good { wrong += 1; println!("DIFFERS v2={v2} FailOp {op}/{n} of {}: {said} | {good}", hash(&disk)); } } }
                else { drop(first); }
                sim.crash();
                sim.reboot();
                let again = say(SegmentSet::open_in(&sim.env(7), ROOT));
                // The failed call may have appended one record in `say`.
                let again = range_of(&strip(again));
                if fault != 1 && again != good { wrong += 1; println!("DIFFERS v2={v2} op {op}/{n} fault {fault} of {}: {again} | {good}", hash(&disk)); }
                tried += 1;
            } }
        }
    }
    println!("CUT SHORT: {tried} opens, {wrong} differ");
    assert_eq!(wrong, 0);
}

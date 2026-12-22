//! TEMPORARY (#727): measures what the state costs, and fails so CI prints it.
//! Removed by the next commit.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_meta::{
    CommandEnvelope, MetaKey, MetaLog, MetaLogConfig, MetaLogEntry, MetaLogPayload,
    MetaStateMachine, MetaValue, MetadataCommand, PromotionOutcome, PromotionRefusal,
};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live = LIVE.fetch_add(layout.size(), Ordering::SeqCst) + layout.size();
        PEAK.fetch_max(live, Ordering::SeqCst);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
        System.dealloc(pointer, layout)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const NODE: Uuid = Uuid::from_u128(0x10);
const TOPIC: Uuid = Uuid::from_u128(0x20);
const RANGE: Uuid = Uuid::from_u128(0x21);

fn envelope(index: u64) -> CommandEnvelope {
    CommandEnvelope {
        request_id: Uuid::from_u128(u128::from(index) << 32),
        issued_at_ms: 1_750_000_000_000 + index as i64,
    }
}

fn renewal(index: u64) -> MetadataCommand {
    MetadataCommand::RenewRangeLease {
        env: envelope(index),
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: NODE,
        expected_fencing_epoch: 1,
        lease_duration_ms: 6_000,
    }
}

fn rss_kib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|rest| rest.split_whitespace().next()?.parse().ok())
        .unwrap_or(0)
}

#[test]
fn measure() {
    let mut out = format!("size_of MetaValue = {}\n", std::mem::size_of::<MetaValue>());
    let live = || LIVE.load(Ordering::SeqCst);
    let mut state = MetaStateMachine::new();
    state.apply(
        1,
        &MetadataCommand::RegisterNode {
            env: envelope(1),
            node_uuid: NODE,
            addr: "10.0.0.1:9200".to_owned(),
            expected_generation: None,
        },
    );
    state.apply(
        2,
        &MetadataCommand::CreateTopic {
            env: envelope(2),
            name: "events.v1".to_owned(),
            topic_uuid: TOPIC,
            root_range_uuid: RANGE,
        },
    );
    let range_key = MetaKey::Range {
        topic_uuid: TOPIC,
        range_uuid: RANGE,
    };
    let mut index = 3;
    let acquire = |state: &mut MetaStateMachine, index: &mut u64| {
        let Some(MetaValue::Range(range)) = state.record(&range_key) else {
            panic!("no range");
        };
        let generation = range.generation;
        state.apply(
            *index,
            &MetadataCommand::AcquireRangeLease {
                env: envelope(*index),
                topic_uuid: TOPIC,
                range_uuid: RANGE,
                holder_node_uuid: NODE,
                expected_range_generation: generation,
                lease_duration_ms: 6_000,
            },
        );
        *index += 1;
    };
    acquire(&mut state, &mut index);
    let empty = live();
    for _ in 0..65_536 {
        state.apply(index, &renewal(index));
        index += 1;
    }
    let dedup_full = live();
    let snapshot = state.encode_snapshot().unwrap().len();
    out += &format!(
        "dedup full: {} live bytes, snapshot {snapshot}\n",
        dedup_full - empty
    );
    for target in [10_000_u64, 50_000, 87_021] {
        while state.record_count() < target as usize {
            acquire(&mut state, &mut index);
            let epoch = match state.record(&range_key) {
                Some(MetaValue::Range(range)) => range.fencing_epoch,
                _ => unreachable!(),
            };
            state.apply(
                index,
                &MetadataCommand::ReportPromotionOutcome {
                    env: envelope(index),
                    topic_uuid: TOPIC,
                    range_uuid: RANGE,
                    holder_node_uuid: NODE,
                    fencing_epoch: epoch,
                    outcome: PromotionOutcome::Refused {
                        reason: PromotionRefusal::QuorumUnavailable,
                    },
                },
            );
            index += 1;
        }
        let grown = live() - dedup_full;
        let before = live();
        PEAK.store(before, Ordering::SeqCst);
        let snapshot = state.encode_snapshot().unwrap();
        let encode_peak = PEAK.load(Ordering::SeqCst) - before;
        let decoded_before = live();
        let decoded = MetaStateMachine::decode_snapshot(&snapshot).unwrap();
        let decoded_live = live() - decoded_before;
        out += &format!(
            "{target} transitions: +{grown} live bytes ({} each); snapshot {} bytes; encode peak \
             +{encode_peak}; decoded copy {decoded_live} ({} records)\n",
            grown / target as usize,
            snapshot.len(),
            decoded.record_count()
        );
    }
    drop(state);

    // Resident memory after four threads each read the newest entry back, by
    // the length of the chunk it is in.
    for commands in [1_800_u64, 10_800, 21_600, 43_200] {
        let dir = tempfile::tempdir().unwrap();
        let mut log = MetaLog::open_in(
            &Env::real(),
            dir.path(),
            Uuid::from_u128(1),
            MetaLogConfig::default(),
        )
        .unwrap();
        let entries: Vec<MetaLogEntry> = (1..=commands)
            .map(|index| MetaLogEntry {
                term: 1,
                index,
                payload: MetaLogPayload::Normal(renewal(index)),
            })
            .collect();
        for batch in entries.chunks(5_000) {
            log.append(batch).unwrap();
        }
        drop(entries);
        let before = rss_kib();
        let log = Arc::new(Mutex::new(log));
        let done = Arc::new(std::sync::Barrier::new(5));
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let (log, done) = (Arc::clone(&log), Arc::clone(&done));
                std::thread::spawn(move || {
                    for _ in 0..50 {
                        log.lock()
                            .unwrap()
                            .read_range(commands, commands + 1)
                            .unwrap();
                    }
                    done.wait();
                    done.wait();
                })
            })
            .collect();
        done.wait();
        let after = rss_kib();
        done.wait();
        for thread in threads {
            thread.join().unwrap();
        }
        out += &format!(
            "{commands} renewals ({} h of the soak): RSS {before} -> {after} KiB with 4 idle \
             reader threads\n",
            commands / 1_800
        );
    }
    panic!("MEASURED\n{out}");
}

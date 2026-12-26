//! What `vtopctl segment compare` takes of memory does not grow with the
//! range, neither if the two replicas are the same nor if every record
//! differs: it holds descriptions of at most 100,000 records at a time.
//!
//! The figure is the kernel's for a child, taken by a small process between
//! this test and `vtopctl`, for the reason `ledger_read_memory.rs` gives.
#![cfg(target_os = "linux")]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::path::Path;
use std::process::{Command, Stdio};
use tempfile::TempDir;
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_log::{
    Durability, LogRecord, RangeLineage, SegmentConfigV2, SegmentDescriptorV2, SegmentSet,
};

/// Holds the command line to measure, as a JSON array, in the small process.
const MEASURE: &str = "VTOP_TEST_MEASURE";
/// Before the figure in the small process's output.
const PEAK: &str = "peak-bytes=";

fn own_peak() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let peak = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|value| value.trim().strip_suffix(" kB"))
        .expect("VmHWM in /proc/self/status");
    peak.trim().parse::<u64>().unwrap() * 1024
}

/// In the small process: run the command and print its peak and exit code.
#[allow(clippy::zombie_processes, reason = "wait4 below waits for the child")]
fn measure(command: &str) {
    let argv: Vec<String> = serde_json::from_str(command).unwrap();
    let child = Command::new(&argv[0])
        .args(&argv[1..])
        .env_remove(MEASURE)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .expect("spawn vtopctl");
    let pid = libc::pid_t::try_from(child.id()).unwrap();
    let mut status = 0;
    // SAFETY: `rusage` is plain integers, for which zero is a value.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: both pointers are to live locals, and `pid` is a child nothing
    // else waits for: `child` is dropped without a wait.
    let waited = unsafe { libc::wait4(pid, &mut status, 0, &mut usage) };
    assert_eq!(waited, pid, "wait4: {}", std::io::Error::last_os_error());
    assert!(libc::WIFEXITED(status), "{argv:?} was killed: {status}");
    let peak = u64::try_from(usage.ru_maxrss).unwrap() * 1024;
    println!(
        "{PEAK}{peak} exit={} own={}",
        libc::WEXITSTATUS(status),
        own_peak()
    );
}

/// The peak resident memory of a comparison, in bytes.
fn peak(one: &Path, two: &Path, exit: i32) -> u64 {
    let vtopctl = tested_binary(env!("CARGO_BIN_EXE_vtopctl"));
    let argv = [
        vtopctl.to_str().unwrap(),
        "segment",
        "compare",
        one.to_str().unwrap(),
        two.to_str().unwrap(),
    ];
    let out = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "the_memory_does_not_grow_with_the_range"])
        .arg("--nocapture")
        .env(MEASURE, serde_json::to_string(&argv).unwrap())
        .output()
        .expect("spawn this test again");
    let said = String::from_utf8_lossy(&out.stdout);
    let errors = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}{errors}");
    let (_, line) = said.split_once(PEAK).expect("a figure");
    let mut words = line.lines().next().unwrap().split(' ');
    let peak: u64 = words.next().unwrap().parse().unwrap();
    assert_eq!(words.next(), Some(format!("exit={exit}").as_str()));
    let own = words.next().unwrap().strip_prefix("own=").unwrap();
    let own: u64 = own.parse().unwrap();
    assert!(own < peak, "masked: the small process took {own} of {peak}");
    peak
}

/// A replica with `count` records of one producer.
fn replica(producer: u128, count: u64) -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let descriptor = SegmentDescriptorV2 {
        segment_id: Uuid::new_v4(),
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        lineage: RangeLineage::root(Uuid::from_u128(0xC1)),
        base_offset: 0,
        segment_generation: 0,
        creation_node_id: Uuid::from_u128(0xA1),
        creation_fencing_epoch: 1,
    };
    let config = SegmentConfigV2 {
        max_segment_records: 50_000,
        ..SegmentConfigV2::default()
    };
    let mut log = SegmentSet::create_v2_in(&Env::real(), dir.path(), descriptor, config).unwrap();
    for from in (0..count).step_by(1_000) {
        let group: Vec<LogRecord> = (from..count.min(from + 1_000))
            .map(|sequence| LogRecord {
                producer_id: Uuid::from_u128(producer),
                producer_epoch: 1,
                sequence,
                timestamp_millis: 1_700_000_000_000,
                attributes: 0,
                key: Vec::new(),
                value: vec![7; 200],
            })
            .collect();
        log.append_group_minting(&group, Durability::Fsync).unwrap();
    }
    dir
}

/// Two sizes and what lies between them, so that what a process takes at all
/// does not count. The smaller one already fills what may be held: 60,000
/// records of each side, all of them different.
#[test]
fn the_memory_does_not_grow_with_the_range() {
    if let Ok(command) = std::env::var(MEASURE) {
        return measure(&command);
    }
    const FEW: u64 = 60_000;
    const MANY: u64 = 240_000;
    let of = |count| {
        let [one, same, other] = [0xB1, 0xB1, 0xB2].map(|producer| replica(producer, count));
        [
            peak(one.path(), same.path(), 0),
            peak(one.path(), other.path(), 7),
        ]
    };
    let (few, many) = (of(FEW), of(MANY));
    println!("same, all different: {few:?} bytes at {FEW} records, {many:?} at {MANY}");
    // 180,000 more records of 200 bytes and more on each side: 72 MB of them.
    for (few, many) in few.into_iter().zip(many) {
        assert!(many < few + 12 * 1024 * 1024, "{few} bytes, then {many}");
    }
    // The descriptions of 100,000 records and what finds them.
    assert!(many[1] < many[0] + 100 * 1024 * 1024, "{many:?}");
}

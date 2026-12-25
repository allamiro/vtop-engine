//! What `status`, `list-batches`, `audit-coverage`, `scrub` and a start of the
//! engine (`replay`) take of memory for each ledger row (#736). They used to
//! load every row before they printed anything. What they keep now still grows
//! with the ledger, except in `status`, by a small part of a row.
//!
//! The batch ids here are 12 characters. Real ones are longer, up to 200
//! bytes, and each command that keeps the ids takes that much more a batch.
//!
//! This test has a file, and so a process, to itself, and it still does not
//! measure `vtopctl` from that process. The kernel's figure for a child
//! (`wait4`'s `ru_maxrss`) starts at the peak of the process that spawned it,
//! because a new process shares its parent's memory until it executes its own
//! program. Measured from here, where a ledger of 34,000 rows is written, the
//! figure would be the test's own peak whenever that is the larger one, and
//! hide what `vtopctl` takes. So the test runs itself again as a small process
//! that does nothing but spawn `vtopctl` and report the figure, and that
//! process checks that its own peak is far below what it reports.
#![cfg(target_os = "linux")]

#[path = "support/ledger.rs"]
mod support;

use std::process::{Command, Stdio};

use support::Ledger;

/// Holds the command line to measure, as a JSON array, in the small process.
const MEASURE: &str = "VTOP_TEST_MEASURE";

/// Before the figure in the small process's output.
const PEAK: &str = "peak-bytes=";

/// The peak resident memory of this process, in bytes.
fn own_peak() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let peak = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|value| value.trim().strip_suffix(" kB"))
        .expect("VmHWM in /proc/self/status");
    peak.trim().parse::<u64>().unwrap() * 1024
}

/// In the small process: run the command and print its peak.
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
    assert_eq!(status, 0, "{argv:?} failed");
    let peak = u64::try_from(usage.ru_maxrss).unwrap() * 1024;
    let own = own_peak();
    assert!(
        own < peak / 2,
        "masked: this process peaked at {own} bytes, and the figure for {argv:?} is {peak}, \
         which may be that peak and not the command's"
    );
    println!("{PEAK}{peak}");
}

/// The peak resident memory of a run, in bytes, as the kernel counted it.
fn peak(ledger: &Ledger, args: &[&str]) -> u64 {
    let command = ledger.command(args);
    let argv: Vec<&str> = std::iter::once(command.get_program())
        .chain(command.get_args())
        .map(|word| word.to_str().unwrap())
        .collect();
    let mut small = Command::new(std::env::current_exe().unwrap());
    small
        .args([
            "--exact",
            "the_memory_a_run_takes_for_each_row_is_bounded",
            "--nocapture",
        ])
        .env(MEASURE, serde_json::to_string(&argv).unwrap());
    // What `Ledger::command` keeps from the environment.
    for (name, value) in command.get_envs() {
        assert!(value.is_none(), "{name:?} is set and would not be");
        small.env_remove(name);
    }
    let out = small.output().expect("spawn this test again");
    let (stdout, stderr) = (
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    assert!(out.status.success(), "{args:?}: {stdout}{stderr}");
    let (_, figure) = stdout
        .split_once(PEAK)
        .unwrap_or_else(|| panic!("no figure for {args:?}: {stdout}{stderr}"));
    figure.lines().next().unwrap().parse().unwrap()
}

/// Two sizes and the slope between them, so that what a process takes at all
/// does not count; the distance between them is large enough that SQLite's
/// caches, a few MB, are small beside what one more kilobyte a row would add.
///
/// Before #736 `replay` took about 3 to 5 KB a row here, and each of the others
/// 5 to 9.
#[test]
fn the_memory_a_run_takes_for_each_row_is_bounded() {
    match std::env::var(MEASURE) {
        Ok(command) => measure(&command),
        Err(_) => tokio::runtime::Runtime::new().unwrap().block_on(compare()),
    }
}

async fn compare() {
    const FEW: u32 = 4_000;
    const MANY: u32 = 34_000;
    let ledger = Ledger::new().await;
    ledger.committed(0, FEW).await;
    ledger.objects(0, FEW);
    std::fs::write(ledger.dir.path().join("app.log"), "one line\n").unwrap();
    // A scrub that has nothing left to check: what it keeps of the ledger to
    // choose from. The rows of the batches it does check come and go by page.
    let cursor = ledger.dir.path().join("scrub.cursor");
    let scrub = ["scrub", "--cursor-file", cursor.to_str().unwrap()];
    let peak = |args: &[&str]| {
        let at_the_end = r#"{"vtop_scrub_cursor": 1, "after": "zzz", "passes_completed": 0,
            "pass_started_at": null, "updated_at": ""}"#;
        std::fs::write(&cursor, at_the_end).unwrap();
        peak(&ledger, args)
    };
    let commands: [(&[&str], u64); 9] = [
        // Counts, nothing a row.
        (&["status"], 400),
        // The ids.
        (&["list-batches"], 700),
        (&["--json", "list-batches"], 700),
        // The same, of a filter that passes every row.
        (&["list-batches", "--state", "source_committed"], 700),
        // A row in short, its file's name, and the file's report.
        (&["audit-coverage"], 1_200),
        (&["--json", "audit-coverage"], 1_200),
        // The same, and the ids. The rows come and go by page.
        (&["audit-coverage", "--check-storage"], 1_200),
        // The ids.
        (&scrub, 700),
        // The cursor of each file. The rows come and go by path, and one file
        // is new, so they are read twice.
        (&["replay"], 2_000),
    ];
    let few: Vec<u64> = commands.iter().map(|(args, _)| peak(args)).collect();
    ledger.committed(FEW, MANY).await;
    ledger.objects(FEW, MANY);
    let mut over = Vec::new();
    for ((args, limit), few) in commands.iter().zip(few) {
        let many = peak(args);
        let a_row = many.saturating_sub(few) / u64::from(MANY - FEW);
        println!("{args:?}: {few} bytes at {FEW} rows, {many} at {MANY}: {a_row} a row");
        if a_row > *limit {
            over.push(format!("{args:?}: {a_row} bytes a row, at most {limit}"));
        }
    }
    println!("the test's own peak: {} bytes", own_peak());
    assert!(over.is_empty(), "{over:#?}");
}

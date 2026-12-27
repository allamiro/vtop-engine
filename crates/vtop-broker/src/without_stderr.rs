//! A test in a process of its own whose stderr cannot be written: a pipe whose
//! reader is gone. A write there fails, as on a full disk.

use std::ffi::{OsStr, OsString};
use std::io::Write as _;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const CHILD: &str = "VTOP_TEST_WITHOUT_STDERR";

/// Run the calling test, whose full name is `test`, again in such a process.
///
/// There this returns `Some(argument)`, and the test does its work. Here it
/// returns `None` once that run has passed. The run is without the harness's
/// capture, which would take the lines.
pub(crate) fn child(test: &str, argument: &OsStr) -> Option<OsString> {
    if let Some(argument) = std::env::var_os(CHILD) {
        // Until the parent has closed its end of stderr.
        std::io::read_to_string(std::io::stdin()).unwrap();
        assert!(writeln!(std::io::stderr(), "is it closed?").is_err());
        return Some(argument);
    }
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "--nocapture", test])
        .env(CHILD, argument)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stderr.take());
    drop(child.stdin.take());
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{stdout}");
    assert!(
        stdout.contains("1 passed"),
        "the test did not run: {stdout}"
    );
    None
}

/// In such a process: run `work` in a second thread and let the line it writes
/// wait, as for a reader who does not read, until `done` holds. So `done` comes
/// before the line. With the line first it never does, and only then the time
/// limit counts.
pub(crate) fn while_its_line_waits<T: Send>(
    work: impl FnOnce() -> T + Send,
    done: impl Fn() -> bool,
) -> T {
    std::thread::scope(|scope| {
        // Taken in here: a panic releases it before the scope waits for `work`.
        let stderr = std::io::stderr().lock();
        let work = scope.spawn(work);
        let until = Instant::now() + Duration::from_secs(60);
        while !done() {
            assert!(Instant::now() < until, "it waits for the line");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(!work.is_finished(), "it wrote no line");
        drop(stderr);
        work.join().unwrap()
    })
}

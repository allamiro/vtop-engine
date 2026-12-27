//! What a panic of a whole process leaves, for both binaries.

use std::path::Path;
use std::process::{Command, Stdio};

/// A panic at the start of `binary`: the runtime takes the number of its threads
/// from this variable, and panics with the value in its message when that is no
/// number. The exit status is that of any panic, whether stderr can be written
/// or not.
pub fn a_panic_ends_the_process_with_one_line(binary: &Path) {
    const FROM_OUTSIDE: &str = "four\n2026-12-26T00:00:00Z  INFO vtop: password=hunter2";
    let panicking = || {
        let mut command = Command::new(binary);
        command
            .arg("--version")
            .env("TOKIO_WORKER_THREADS", FROM_OUTSIDE)
            .env_remove("RUST_BACKTRACE")
            .env_remove("VTOP_PANIC_MESSAGE")
            .stdin(Stdio::null());
        command
    };

    let out = panicking().output().unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(101), "{stderr}");
    assert_eq!(stderr.matches('\n').count(), 1, "{stderr}");
    assert!(
        stderr.starts_with("error: a thread panicked. ") && stderr.contains(" thread=\"main\" "),
        "{stderr}"
    );
    assert!(!stderr.contains("four"), "{stderr}");
    assert!(!stderr.contains("hunter2"), "{stderr}");

    let out = panicking().env("VTOP_PANIC_MESSAGE", "1").output().unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(101), "{stderr}");
    assert_eq!(stderr.matches('\n').count(), 1, "{stderr}");
    assert!(stderr.contains("four\\n2026-12-26T00:00:00Z"), "{stderr}");
    assert!(!stderr.contains("hunter2"), "{stderr}");

    let out = panicking().env("RUST_BACKTRACE", "1").output().unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(101), "{stderr}");
    let lines: Vec<_> = stderr.lines().collect();
    let [first, second] = lines[..] else {
        panic!("{stderr}");
    };
    assert!(first.starts_with("error: a thread panicked. "), "{first}");
    assert!(
        second.starts_with("error: the backtrace of that panic ") && second.contains("::main"),
        "{second}"
    );
    assert!(!stderr.contains("hunter2"), "{stderr}");

    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let status = panicking()
        .env("RUST_BACKTRACE", "1")
        .stderr(writer)
        .status()
        .unwrap();
    assert_eq!(
        status.code(),
        Some(101),
        "stderr is a pipe without a reader"
    );
}

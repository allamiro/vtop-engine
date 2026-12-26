//! The exit status of `vtopctl run` and `process-once` when stdout or stderr
//! cannot be written, for example because it is a file on a full disk or a pipe
//! whose reader is gone. It was 101, that of a panic.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

/// Places that take no output, and what each is.
fn unwritable() -> Vec<(&'static str, Stdio)> {
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let mut places = vec![("a pipe without a reader", Stdio::from(writer))];
    if cfg!(target_os = "linux") {
        let full = std::fs::OpenOptions::new().write(true).open("/dev/full");
        places.push(("a full disk", full.unwrap().into()));
    }
    places
}

/// A config that archives one file of one line.
fn config(root: &Path) -> PathBuf {
    std::fs::create_dir(root.join("src")).unwrap();
    std::fs::write(root.join("src/a.log"), "a line\n").unwrap();
    let config = root.join("config.yaml");
    // Single-quoted YAML: a path is taken as it is.
    let at = root.display();
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: output-not-written
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  file:
    enabled: true
    paths: ['{at}/src/*.log']
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: '{at}/store'
partitioning: {{}}
"#
        ),
    )
    .unwrap();
    config
}

fn vtopctl(args: &[&str], config: &Path, stdout: Stdio, stderr: Stdio) -> Output {
    let mut command = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
    command.args(args).arg("--config").arg(config);
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") || name == "RUST_LOG" || name == "VTOP_LOG_FORMAT" {
            command.env_remove(name);
        }
    }
    command
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(stderr)
        .output()
        .unwrap()
}

const RUN: &[&str] = &["run"];
const ONCE: &[&str] = &["process-once", "--source", "file"];

#[test]
fn an_error_exits_with_1_when_stderr_cannot_be_written() {
    for args in [RUN, ONCE] {
        let dir = tempfile::tempdir().unwrap();
        let config = config(dir.path());
        // The ledger's file is a directory: the engine does not start.
        std::fs::create_dir(dir.path().join("state.db")).unwrap();
        let out = vtopctl(args, &config, Stdio::null(), Stdio::piped());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {stderr}");
        assert!(stderr.contains("\nerror: "), "{args:?}: {stderr}");
        for (place, stderr) in unwritable() {
            let out = vtopctl(args, &config, Stdio::null(), stderr);
            assert_eq!(out.status.code(), Some(1), "{args:?}, stderr is {place}");
        }
    }
}

/// The batch is archived, and then its line cannot be printed: that is an error
/// of the command, which says so on stderr.
#[test]
fn a_summary_that_cannot_be_written_is_an_error_and_not_a_panic() {
    for global in [&[][..], &["--json"][..]] {
        let args = [global, ONCE].concat();
        for (place, stdout) in unwritable() {
            let dir = tempfile::tempdir().unwrap();
            let config = config(dir.path());
            let out = vtopctl(&args, &config, stdout, Stdio::piped());
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(1), "{args:?}, {place}: {stderr}");
            assert!(
                stderr.contains("error: the output could not be written")
                    && !stderr.contains("panicked"),
                "{args:?}, {place}: {stderr}"
            );
            let next = vtopctl(ONCE, &config, Stdio::piped(), Stdio::piped());
            let stdout = String::from_utf8_lossy(&next.stdout);
            assert!(next.status.success(), "{place}: {stdout}");
            assert!(
                stdout.starts_with("no records available"),
                "the batch was archived the first time: {stdout}"
            );
        }
    }
}

/// With `--json` only stderr says that data is left at the source. A script that
/// cannot be told must not take the run for a complete one.
#[test]
fn notes_that_cannot_be_written_are_an_error() {
    let json = [&["--json"][..], ONCE].concat();
    for (place, stderr) in unwritable() {
        let dir = tempfile::tempdir().unwrap();
        let config = config(dir.path());
        // A last line without a newline is not archived.
        std::fs::write(dir.path().join("src/b.log"), "a line\nno newline").unwrap();
        let out = vtopctl(&json, &config, Stdio::piped(), stderr);
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(out.status.code(), Some(1), "{place}: {stdout}");
        assert_eq!(stdout.matches("\"committed\": true").count(), 2, "{stdout}");
        // The next run archives nothing twice, and says it again.
        let next = vtopctl(&json, &config, Stdio::piped(), Stdio::piped());
        let notes = String::from_utf8_lossy(&next.stderr);
        assert_eq!(next.status.code(), Some(0), "{place}: {notes}");
        assert_eq!(next.stdout, b"[]\n", "{place}");
        assert!(
            notes.contains("has no newline and is not archived"),
            "{notes}"
        );
    }
}

/// A stderr that cannot be written changes nothing when there is nothing to say
/// there: no data is left, or it is said on stdout.
#[test]
fn a_run_with_no_notes_for_stderr_exits_with_0_when_it_cannot_be_written() {
    for (global, left) in [(&["--json"][..], false), (&[][..], false), (&[][..], true)] {
        let args = [global, ONCE].concat();
        for (place, stderr) in unwritable() {
            let dir = tempfile::tempdir().unwrap();
            let config = config(dir.path());
            if left {
                std::fs::write(dir.path().join("src/a.log"), "a line\nno newline").unwrap();
            }
            let out = vtopctl(&args, &config, Stdio::piped(), stderr);
            let stdout = String::from_utf8_lossy(&out.stdout);
            assert_eq!(out.status.code(), Some(0), "{args:?}, {place}: {stdout}");
            assert_eq!(stdout.contains("no newline"), left, "{args:?}: {stdout}");
        }
    }
}

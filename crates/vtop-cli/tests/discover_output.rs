//! What `vtopctl discover` prints, which it does one source at a time (#736):
//! the text it printed when it built the whole of it first.

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::process::{Command, Output, Stdio};

struct Files {
    dir: tempfile::TempDir,
}

impl Files {
    fn new(names: &[&str]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("in")).unwrap();
        for name in names {
            std::fs::write(dir.path().join("in").join(name), "a line\n").unwrap();
        }
        let d = dir.path().display();
        std::fs::write(
            dir.path().join("config.yaml"),
            format!(
                "engine:\n  name: discover\n  tenant: default\n  \
                 state_store: \"sqlite://{d}/state.db\"\n  work_dir: \"{d}/work\"\n\
                 batching: {{}}\ncompression: {{}}\n\
                 sources:\n  file:\n    enabled: true\n    paths:\n      - \"{d}/in/*.log\"\n\
                 upload:\n  backend: mock\n  bucket: archive\n"
            ),
        )
        .unwrap();
        Self { dir }
    }

    fn path(&self, name: &str) -> String {
        format!("{}/in/{name}", self.dir.path().display())
    }

    fn discover(&self, args: &[&str], stdout: Stdio) -> Output {
        Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")))
            .args(args)
            .arg("discover")
            .arg("--config")
            .arg(self.dir.path().join("config.yaml"))
            .env_remove("VTOP_LOG_FORMAT")
            .env_remove("RUST_LOG")
            .env_remove("RUST_BACKTRACE")
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
            .wait_with_output()
            .unwrap()
    }

    fn printed(&self, args: &[&str]) -> String {
        let out = self.discover(args, Stdio::piped());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{stderr}");
        String::from_utf8(out.stdout).unwrap()
    }
}

const NAMES: [&str; 3] = ["app.log", "line\nbreak \"quoted\".log", "other.log"];

#[test]
fn each_source_is_a_line() {
    let files = Files::new(&NAMES);
    let mut expected = String::from("TYPE           FORMAT   SOURCE\n");
    for name in NAMES {
        expected += &format!("file raw {}\n", files.path(name));
    }
    assert_eq!(files.printed(&[]), expected);

    assert_eq!(
        Files::new(&[]).printed(&[]),
        "TYPE           FORMAT   SOURCE\n"
    );
}

#[test]
fn the_json_is_one_array() {
    let files = Files::new(&NAMES);
    let rows = NAMES.map(|name| {
        serde_json::json!({
            "source_type": "file", "source_name": files.path(name), "format": "raw",
        })
    });
    let expected = serde_json::to_string_pretty(&rows).unwrap() + "\n";
    assert_eq!(files.printed(&["--json"]), expected);

    assert_eq!(Files::new(&[]).printed(&["--json"]), "[]\n");
}

/// A reader that closed the pipe is an error the command reports; it was a
/// panic, with exit status 101.
#[test]
fn a_reader_that_is_gone_is_an_error_and_not_a_panic() {
    let files = Files::new(&NAMES);
    for args in [&[][..], &["--json"][..]] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let out = files.discover(args, writer.into());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "{args:?}: {stderr}");
        assert!(
            stderr.contains("the output could not be written") && !stderr.contains("panicked"),
            "{args:?}: {stderr}"
        );
    }
}

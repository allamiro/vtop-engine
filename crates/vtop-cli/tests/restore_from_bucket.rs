//! The bytes of every source can be put together again from the bucket alone.
//!
//! The engine archives files that are appended to, renamed, cut to nothing and
//! written again, with an upload that fails and is repeated, and once more from
//! the start after its ledger is lost. Then `scripts/restore-from-bucket.py`
//! gets a copy of the bucket and nothing else, and what it writes is compared
//! with what was in the files, byte for byte.
//!
//! Not here: a Kafka source, which needs a broker. The script's own tests cover
//! its ranges.
#![cfg(unix)]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const SCRIPT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../scripts/restore-from-bucket.py"
);

fn config(root: &Path, kind: &str, extra: &str, compression: &str) -> PathBuf {
    let at = root.display();
    let config = root.join("config.yaml");
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: restore
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{max_batch_age_seconds: 1, idle_poll_interval_ms: 100}}
compression: {{type: {compression}}}
checksum: {{algorithm: sha256}}
sources:
  {kind}:
    enabled: true
{extra}    paths: ['{at}/logs/*']
upload:
  backend: localfs
  bucket: telemetry-data
  local_path: '{at}/archive'
partitioning: {{}}
"#
        ),
    )
    .unwrap();
    config
}

fn text(out: &Output) -> String {
    String::from_utf8_lossy(&[&out.stdout[..], &out.stderr].concat()).into_owned()
}

/// One `process-once`.
fn pass(config: &Path, kind: &str) -> Output {
    let source = if kind == "syslog_spool" {
        "syslog"
    } else {
        kind
    };
    let mut command = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
    command.args(["process-once", "--source", source, "--config"]);
    command.arg(config);
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") || name.starts_with("VTOP_") || name == "RUST_LOG" {
            command.env_remove(name);
        }
    }
    command.output().unwrap()
}

/// Every file below `dir`, by its path relative to `root`.
fn files(root: &Path, dir: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(root, &path));
        } else {
            let name = path.strip_prefix(root).unwrap().to_str().unwrap();
            found.insert(name.to_owned(), std::fs::read(&path).unwrap());
        }
    }
    found
}

/// `count` lines from `first` on, some of them awkward: empty, with a carriage
/// return, not UTF-8, longer than a page.
fn lines(tag: &str, first: usize, count: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for n in first..first + count {
        match n % 7 {
            2 => {}
            3 => out.extend(format!("{tag} {n} ends in a carriage return\r").bytes()),
            4 => out.extend([0xff, 0x00, 0xfe]),
            5 => out.extend(format!("{tag} {n} {}", "long ".repeat(1_000)).bytes()),
            _ => out.extend(format!("2026-12-25T00:00:00Z {tag} {n}").bytes()),
        }
        out.push(b'\n');
    }
    out
}

fn the_bucket_alone_gives_the_bytes_back(kind: &str, extra: &str) {
    for compression in ["none", "gzip", "zstd"] {
        let dir = tempfile::tempdir().unwrap();
        // The engine records the path as the pattern spells it.
        let root = dir.path();
        let logs = root.join("logs");
        std::fs::create_dir(&logs).unwrap();
        let config = config(root, kind, extra, compression);
        let archive = || {
            let out = pass(&config, kind);
            let said = text(&out);
            assert!(out.status.success(), "{said}");
            assert!(said.contains("committed=true"), "{said}");
            assert!(!said.contains("committed=false"), "{said}");
        };
        let (app, cut) = (logs.join("app.log"), logs.join("cut.log"));
        let append = |path: &Path, data: &[u8]| {
            use std::io::Write as _;
            let mut file = std::fs::OpenOptions::new();
            let mut file = file.create(true).append(true).open(path).unwrap();
            file.write_all(data).unwrap();
        };

        append(&app, &lines("app", 0, 40));
        append(&cut, &lines("before", 0, 30));
        archive();
        append(&app, &lines("app", 40, 40));
        // An upload that fails: a file is where the keys need a directory.
        let keys = root.join("archive/telemetry-data/tenant=default");
        let aside = root.join("aside");
        std::fs::rename(&keys, &aside).unwrap();
        std::fs::write(&keys, "in the way").unwrap();
        let failed = text(&pass(&config, kind));
        assert!(failed.contains("committed=false"), "{failed}");
        std::fs::remove_file(&keys).unwrap();
        std::fs::rename(&aside, &keys).unwrap();
        archive();
        // Renamed with its last lines unread, and a new file at its path.
        append(&app, &lines("app", 80, 5));
        let renamed = logs.join("app.log.1");
        std::fs::rename(&app, &renamed).unwrap();
        append(&app, &lines("new", 0, 20));
        // Cut to nothing, and written again with other bytes.
        std::fs::write(&cut, lines("after", 0, 10)).unwrap();
        archive();
        // The new content grows past the end of the old.
        append(&cut, &lines("after", 10, 50));
        archive();

        let at = |path: &Path, n: &str| {
            let path = path.strip_prefix("/").unwrap().to_str().unwrap();
            format!("default/{kind}/{path}{n}")
        };
        // A renamed spool is read again from its start, under its new name.
        let follows = kind == "file";
        let mut wanted = BTreeMap::from([
            (
                at(&app, "~1"),
                lines("app", 0, if follows { 85 } else { 80 }),
            ),
            (at(&app, "~2"), lines("new", 0, 20)),
            (at(&cut, "~1"), lines("before", 0, 30)),
            (at(&cut, "~2"), lines("after", 0, 60)),
        ]);
        if !follows {
            wanted.insert(at(&renamed, ""), lines("app", 0, 85));
        }
        same(&restore(root, "first"), &wanted, compression);

        // The ledger is lost, and the engine archives everything again. The
        // archive holds the same files as before, and each byte is written once.
        for entry in std::fs::read_dir(root).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_str().unwrap();
            if name.starts_with("state.db") {
                std::fs::remove_file(&path).unwrap();
            }
        }
        archive();
        same(&restore(root, "second"), &wanted, compression);
    }
}

fn same(found: &BTreeMap<String, Vec<u8>>, wanted: &BTreeMap<String, Vec<u8>>, context: &str) {
    let names = |files: &BTreeMap<String, Vec<u8>>| files.keys().cloned().collect::<Vec<_>>();
    assert_eq!(names(found), names(wanted), "{context}");
    for (name, bytes) in wanted {
        assert!(found[name] == *bytes, "{context}: {name} differs");
    }
}

/// Run the script over a copy of the bucket. It has to find nothing wrong.
fn restore(root: &Path, time: &str) -> BTreeMap<String, Vec<u8>> {
    let out = root.join(format!("restored-{time}"));
    let run = Command::new("python3")
        .arg(SCRIPT)
        .arg("--archive")
        .arg(root.join("archive/telemetry-data"))
        .arg("--out")
        .arg(&out)
        .output()
        .expect("this test needs python3");
    assert!(run.status.success(), "{}", text(&run));
    files(&out, &out)
}

#[test]
fn a_file_source_can_be_restored_from_the_bucket_alone() {
    the_bucket_alone_gives_the_bytes_back("file", "");
}

#[test]
fn a_whole_file_source_can_be_restored_from_the_bucket_alone() {
    the_bucket_alone_gives_the_bytes_back("file", "    whole_file: true\n");
}

#[test]
fn a_syslog_spool_source_can_be_restored_from_the_bucket_alone() {
    the_bucket_alone_gives_the_bytes_back("syslog_spool", "");
}

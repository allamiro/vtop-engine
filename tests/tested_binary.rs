//! Which binary a test starts: the one cargo built beside it, or the one of a
//! release archive (#741, criterion B4).
//!
//! `cargo test` builds `vtopctl` and `vtop-node` for the tests that start
//! them, and that build is not the released one: another profile, other
//! libraries, on Linux another C library. With `VTOP_TEST_BIN_DIR` set to the
//! unpacked archive, the same tests start the archive's binaries. Shared with
//! `#[path]` by every test in `crates/*/tests` that starts one.
//!
//! - `VTOP_TEST_BIN_DIR`: the directory that holds `vtopctl` and `vtop-node`,
//!   as an absolute path. Unset: the binary cargo built. Set, the binary has to
//!   be there: a test never goes back to the source build by itself.
//! - `VTOP_TEST_BIN_LOG`: a file that gets a line, the test program's name and
//!   the binary's path, each time a test asks for the archive's binary.
//!
//! `scripts/archive-suite-run.sh` sets both, and fails a test program that is
//! not in that file. `scripts/tests/test_archive_suite.py`, which runs on every
//! pull request, fails a test that names `CARGO_BIN_EXE_*` and does not ask here.

use std::io::Write;
use std::path::{Path, PathBuf};

/// The binary to start in place of `built`, which is `env!("CARGO_BIN_EXE_…")`.
pub fn tested_binary(built: &str) -> PathBuf {
    let built = Path::new(built);
    let Some(dir) = std::env::var_os("VTOP_TEST_BIN_DIR") else {
        return built.to_path_buf();
    };
    // Tests run in their package's directory, so a relative path would name
    // another place than it did in the shell that set it.
    let dir = Path::new(&dir);
    assert!(
        dir.is_absolute(),
        "VTOP_TEST_BIN_DIR is {dir:?}, which is not an absolute path"
    );
    let binary = dir.join(built.file_name().expect("a path to a binary"));
    let found = binary
        .canonicalize()
        .unwrap_or_else(|e| panic!("VTOP_TEST_BIN_DIR is set, and {binary:?} is not there: {e}"));
    assert_ne!(
        Some(found),
        built.canonicalize().ok(),
        "VTOP_TEST_BIN_DIR names the source build, not a release archive"
    );
    if let Some(log) = std::env::var_os("VTOP_TEST_BIN_LOG") {
        let program = std::env::current_exe().unwrap();
        let program = program.file_name().unwrap().to_string_lossy();
        // One write: the tests of a program run at the same time.
        let line = format!("{program}\t{}\n", binary.display());
        std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&log)
            .and_then(|mut file| file.write_all(line.as_bytes()))
            .unwrap_or_else(|e| panic!("cannot write VTOP_TEST_BIN_LOG {log:?}: {e}"));
    }
    binary
}

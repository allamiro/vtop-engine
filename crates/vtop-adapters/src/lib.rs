//! # vtop-adapters
//!
//! Source adapters for the VTOP Engine. Each adapter implements
//! [`base::SourceAdapter`]. `commit_progress` MUST only be invoked by the
//! engine after a batch reaches `VERIFIED`; adapters never auto-commit.

pub mod base;
pub mod continuity;
pub mod file_source;
#[cfg(feature = "kafka")]
mod kafka_queues;
#[cfg(feature = "kafka")]
pub mod kafka_source;
#[cfg(feature = "kafka")]
mod kafka_topic_id;
mod listing;
pub mod lost_range;
pub mod open_lines;
#[cfg(feature = "kafka")]
mod open_transactions;
mod patterns;
mod rotated;
#[cfg(feature = "kafka")]
mod stepped_over;
pub mod syslog_spool_source;
#[cfg(test)]
mod test_logs;
#[cfg(feature = "kafka")]
mod topics;
#[cfg(feature = "kafka")]
mod unreadable;
#[cfg(feature = "kafka")]
mod waiting;
pub mod warn_limit;
mod write_lease;

pub use base::{DiscoveredSource, ReadResult, ReplayRange, SourceAdapter};
pub use file_source::FileSource;
#[cfg(feature = "kafka")]
pub use kafka_source::KafkaSource;
pub use syslog_spool_source::SyslogSpoolSource;

/// Make a FIFO at `path`, for the tests that check one is never opened.
///
/// NOT BY A CHILD PROCESS ON LINUX. A delete (#619) takes a write lease,
/// which the kernel refuses while any other open file description of the
/// file exists, in any process. A child process started by a test holds a
/// copy of every descriptor open in this process from its fork until its
/// exec closes them, so a descriptor that a test running alongside has just
/// closed stays open that long, and that test's delete is kept as `open`:
/// right for the engine, a flake for a test that expects the delete
/// (`a_delete_closes_a_descriptor_the_adapter_still_held_for_that_path`
/// failed this way in a release run while `a_delete_finding_a_fifo_never_
/// opens_it` ran the `mkfifo` command). Off Linux no lease is taken, so the
/// command changes no outcome there, and rustix has no `mkfifoat` on macOS.
#[cfg(all(test, unix))]
pub(crate) fn make_fifo(path: &std::path::Path) {
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{mkfifoat, Mode, CWD};
        mkfifoat(CWD, path, Mode::RUSR | Mode::WUSR)
            .unwrap_or_else(|error| panic!("mkfifo {}: {error}", path.display()));
    }
    #[cfg(not(target_os = "linux"))]
    {
        let made = std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .expect("mkfifo runs");
        assert!(made.success(), "mkfifo {}: {made}", path.display());
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    /// No test in this binary starts a child process on Linux: its copy of
    /// this process's descriptors makes a file another test is deleting look
    /// held open (see [`super::make_fifo`]). Only `make_fifo`'s branch off
    /// Linux may.
    #[test]
    fn no_test_here_starts_a_child_process() {
        let needle = concat!("process::", "Command");
        let src = concat!(env!("CARGO_MANIFEST_DIR"), "/src");
        let mut found = Vec::new();
        for entry in std::fs::read_dir(src).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|ext| ext == "rs") {
                let text = std::fs::read_to_string(&path).unwrap();
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                found.extend(text.matches(needle).map(|_| name.clone()));
            }
        }
        assert_eq!(
            found,
            ["lib.rs"],
            "a source file names {needle}: a child process started by a test keeps other \
             tests' files open until it execs, and their deletes are then kept; make a FIFO \
             with make_fifo"
        );
    }
}

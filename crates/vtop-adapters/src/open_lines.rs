//! Says which files end in a line without a newline.
//!
//! Such a line is not archived: its writer may not have finished it. For a
//! log that is a moment. For a file that something wrote and closed, an
//! exported CSV or JSON file for one, it is for ever, and the line is missing
//! from the archive while every other sign is green.

use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};
use vtop_core::types::SourceType;

/// How long the end of a file stays as it is before the engine speaks of it.
const GRACE: Duration = Duration::from_secs(60);

/// How many files one line names.
const MAX_NAMED: usize = 10;

/// The part of a file behind its last newline.
#[derive(Debug)]
struct OpenLine {
    from: u64,
    /// The size of the file.
    to: u64,
    since: Instant,
    said: bool,
}

/// The files of a source whose last read stopped before a line without a
/// newline.
#[derive(Debug, Default)]
pub(crate) struct OpenLines {
    files: BTreeMap<String, OpenLine>,
}

impl OpenLines {
    /// A read of `path` ended at byte `end` of `size`. `at_end`: no whole line
    /// is left behind it.
    pub(crate) fn read(&mut self, path: &str, at_end: bool, end: u64, size: u64) {
        self.read_at(path, at_end && end < size, end, size, Instant::now());
    }

    fn read_at(&mut self, path: &str, open: bool, from: u64, to: u64, now: Instant) {
        if !open {
            self.files.remove(path);
            return;
        }
        // A file is read on every pass while its last line is open.
        if let Some(line) = self.files.get_mut(path) {
            if (line.from, line.to) != (from, to) {
                (line.from, line.to, line.since, line.said) = (from, to, now, false);
            }
            return;
        }
        let line = OpenLine {
            from,
            to,
            since: now,
            said: false,
        };
        self.files.insert(path.to_owned(), line);
    }

    /// Take in a listing: `there` are the files the source has now.
    pub(crate) fn listed<'a>(
        &mut self,
        source_type: &SourceType,
        there: impl Iterator<Item = &'a str>,
    ) {
        if !self.files.is_empty() {
            let there: HashSet<&str> = there.collect();
            self.files.retain(|path, _| there.contains(path.as_str()));
        }
        let now = Instant::now();
        let source_type = source_type.as_str();
        if let Some(metrics) = vtop_core::telemetry::metrics() {
            let gauge = metrics.source_open_lines.with_label_values(&[source_type]);
            gauge.set(i64::try_from(self.lasting(now)).unwrap_or(i64::MAX));
        }
        let new = self.not_said(now);
        if !new.is_empty() {
            tracing::warn!(
                source_type,
                files = new.len(),
                "the last line of {} file(s) has no newline and has not changed for {GRACE:?}, so \
                 it is not archived: {}. The engine archives it when its newline is written",
                new.len(),
                name(&new)
            );
        }
    }

    fn lasting(&self, now: Instant) -> usize {
        self.files.values().filter(|line| line.lasts(now)).count()
    }

    /// The files whose line lasts and was not spoken of.
    fn not_said(&mut self, now: Instant) -> Vec<String> {
        let mut names = Vec::new();
        for (path, line) in &mut self.files {
            if line.lasts(now) && !line.said {
                line.said = true;
                names.push(line.of(path));
            }
        }
        names
    }

    /// Every file whose last read stopped before an open line, however new.
    pub(crate) fn all(&self) -> Vec<String> {
        let files = self.files.iter();
        files.map(|(path, line)| line.of(path)).collect()
    }
}

impl OpenLine {
    fn lasts(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.since) >= GRACE
    }

    fn of(&self, path: &str) -> String {
        format!("{path} ({} bytes)", self.to.saturating_sub(self.from))
    }
}

/// The first of `files`, and how many more there are.
pub fn name(files: &[String]) -> String {
    let named = files.len().min(MAX_NAMED);
    let mut names = files[..named].join(", ");
    if files.len() > named {
        names.push_str(&format!(" and {} more", files.len() - named));
    }
    names
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_open_line_is_said_once_when_it_has_not_changed_for_a_minute() {
        let mut lines = OpenLines::default();
        let start = Instant::now();
        let at = |seconds: u64| start + Duration::from_secs(seconds);
        lines.read_at("a", true, 2, 5, at(0));
        assert_eq!(lines.all(), ["a (3 bytes)"], "known at once");
        lines.read_at("a", true, 2, 5, at(59));
        assert_eq!(
            (lines.lasting(at(59)), lines.not_said(at(59)).len()),
            (0, 0)
        );
        // More of the line is written: it may still be finished.
        lines.read_at("a", true, 2, 6, at(59));
        assert_eq!(lines.lasting(at(60)), 0);
        assert_eq!(lines.not_said(at(119)), ["a (4 bytes)"]);
        lines.read_at("a", true, 2, 6, at(120));
        assert!(lines.not_said(at(200)).is_empty(), "once");
        assert_eq!(lines.lasting(at(200)), 1, "and it still counts");
        // The newline is written.
        lines.read_at("a", false, 7, 7, at(201));
        assert_eq!(lines.lasting(at(400)), 0);
        assert!(lines.all().is_empty());
    }

    #[test]
    fn a_file_that_is_gone_is_forgotten() {
        let mut lines = OpenLines::default();
        lines.read("a", true, 2, 5);
        lines.read("b", true, 0, 1);
        // Read in part, with whole lines left; and read to its end.
        lines.read("c", false, 2, 5);
        lines.read("d", true, 5, 5);
        assert_eq!(lines.all(), ["a (3 bytes)", "b (1 bytes)"]);
        lines.listed(&SourceType::File, ["b", "c"].into_iter());
        assert_eq!(lines.all(), ["b (1 bytes)"]);
    }

    #[test]
    fn a_line_names_ten_files_at_most() {
        let files: Vec<String> = (0..12).map(|n| format!("f{n}")).collect();
        assert_eq!(name(&files[..2]), "f0, f1");
        assert!(name(&files[..10]).ends_with(", f9"));
        assert!(name(&files).ends_with(", f9 and 2 more"));
    }
}

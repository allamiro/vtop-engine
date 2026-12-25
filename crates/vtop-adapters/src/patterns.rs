//! Says which patterns of a source match no file.
//!
//! Such a pattern is not an error: its application may not have started yet.
//! It is also what a mount that did not come back after a reboot, a renamed
//! directory and a misspelled path look like, and then nothing is archived
//! while every other sign is green.

use crate::listing::directory_of;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use vtop_core::types::SourceType;

/// How long a pattern that did match may match nothing before a line says so.
/// Between the rename of a rotation and the new file there is none for a
/// moment.
const GRACE: Duration = Duration::from_secs(60);

/// What one listing found for one pattern.
#[derive(Debug, Clone, Default)]
pub(crate) struct Matched {
    pub(crate) files: usize,
    /// Paths that could not be looked up. Their reads fail and name them, so
    /// a pattern with one of these is not an empty one.
    pub(crate) unseen: usize,
    /// Files the engine wrote itself ([`crate::OwnFiles`]), which are left
    /// out of `files`, and one of them.
    pub(crate) own: usize,
    pub(crate) own_example: Option<PathBuf>,
}

impl Matched {
    pub(crate) fn leave_out(&mut self, path: PathBuf) {
        self.own += 1;
        self.own_example.get_or_insert(path);
    }
}

/// A line to log about one pattern.
#[derive(Debug, PartialEq, Eq)]
enum Line {
    NeverMatched,
    NoLongerMatches,
    MatchesAgain,
}

#[derive(Debug, Default)]
struct State {
    matched_before: bool,
    empty_since: Option<Instant>,
    said: bool,
    said_own: bool,
}

/// What the last listings found for each pattern of a source.
#[derive(Debug, Default)]
pub(crate) struct Patterns {
    states: HashMap<String, State>,
}

impl Patterns {
    /// Take in one listing: `found` has one entry for each of `patterns`, in
    /// their order. With `deletes`, the source removes what it has archived,
    /// so a pattern without a file is normal, unless its directory is gone
    /// too.
    pub(crate) fn listed(
        &mut self,
        source_type: &SourceType,
        patterns: &[String],
        found: &[Matched],
        deletes: bool,
    ) {
        let mut empty = 0;
        for (pattern, found) in patterns.iter().zip(found) {
            let directory = directory_of(pattern);
            let there = found.files > 0 || directory.is_dir();
            let is_empty = found.files + found.unseen + found.own == 0 && !(deletes && there);
            empty += i64::from(is_empty);
            if let Some(line) = self.next_line(pattern, found.files > 0, is_empty, Instant::now()) {
                log(source_type, pattern, directory, there, &line);
            }
            if let Some(example) = &found.own_example {
                let state = self.states.entry(pattern.clone()).or_default();
                if !std::mem::replace(&mut state.said_own, true) {
                    log_own(source_type, pattern, found.own, example);
                }
            }
        }
        if let Some(metrics) = vtop_core::telemetry::metrics() {
            let files: usize = found.iter().map(|found| found.files).sum();
            let label = [source_type.as_str()];
            let matched = metrics.source_files_matched.with_label_values(&label);
            matched.set(i64::try_from(files).unwrap_or(i64::MAX));
            let patterns = metrics.source_patterns_empty.with_label_values(&label);
            patterns.set(empty);
        }
    }

    fn next_line(
        &mut self,
        pattern: &str,
        has_files: bool,
        is_empty: bool,
        now: Instant,
    ) -> Option<Line> {
        let state = self.states.entry(pattern.to_owned()).or_default();
        if !is_empty {
            state.matched_before |= has_files;
            state.empty_since = None;
            return std::mem::take(&mut state.said).then_some(Line::MatchesAgain);
        }
        let since = *state.empty_since.get_or_insert(now);
        let wait = state.matched_before && now.saturating_duration_since(since) < GRACE;
        if state.said || wait {
            return None;
        }
        state.said = true;
        Some(if state.matched_before {
            Line::NoLongerMatches
        } else {
            Line::NeverMatched
        })
    }
}

fn log(source_type: &SourceType, pattern: &str, directory: PathBuf, there: bool, line: &Line) {
    let source_type = source_type.as_str();
    let directory = directory.display();
    match line {
        Line::NeverMatched => tracing::warn!(
            source_type,
            pattern,
            %directory,
            directory_exists = there,
            "source pattern matches no file, so nothing is archived for it; the engine looks \
             again on every pass. If files should be there, check that the directory is mounted \
             and that the pattern is spelled right"
        ),
        Line::NoLongerMatches => tracing::warn!(
            source_type,
            pattern,
            %directory,
            directory_exists = there,
            "source pattern no longer matches any file, so nothing is archived for it; the \
             engine looks again on every pass. Check that the directory is still mounted and \
             that the application still writes there"
        ),
        Line::MatchesAgain => tracing::info!(
            source_type,
            pattern,
            "source pattern is not empty any more; the engine reads what it matches"
        ),
    }
}

fn log_own(source_type: &SourceType, pattern: &str, files: usize, example: &Path) {
    tracing::warn!(
        source_type = source_type.as_str(),
        pattern,
        files,
        example = %example.display(),
        "source pattern matches files that this engine writes itself: its archive, its ledger or \
         its work directory. They are neither archived nor deleted; every other file that the \
         pattern matches is. Name the application's directories in the pattern, or keep the \
         engine's own files outside of them"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pattern_is_said_once_to_match_nothing_and_once_to_match_again() {
        let mut patterns = Patterns::default();
        let start = Instant::now();
        let mut at = |seconds: u64, files: bool| {
            let now = start + Duration::from_secs(seconds);
            patterns.next_line("/logs/*.log", files, !files, now)
        };
        assert_eq!(at(0, false), Some(Line::NeverMatched));
        assert_eq!(at(1, false), None);
        assert_eq!(at(4_000, false), None);
        assert_eq!(at(4_001, true), Some(Line::MatchesAgain));
        assert_eq!(at(4_002, true), None);
        // A rotation: no file for a moment.
        assert_eq!(at(4_003, false), None);
        assert_eq!(at(4_004, true), None);
        // The time counts from the last listing that found one.
        assert_eq!(at(4_050, false), None);
        assert_eq!(at(4_109, false), None);
        assert_eq!(at(4_110, false), Some(Line::NoLongerMatches));
        assert_eq!(at(4_111, false), None);
        assert_eq!(at(4_112, true), Some(Line::MatchesAgain));
    }

    #[test]
    fn a_pattern_with_only_unseen_paths_is_neither_empty_nor_known_to_match() {
        let mut patterns = Patterns::default();
        let now = Instant::now();
        assert_eq!(patterns.next_line("p", false, false, now), None);
        assert_eq!(
            patterns.next_line("p", false, true, now),
            Some(Line::NeverMatched)
        );
    }
}

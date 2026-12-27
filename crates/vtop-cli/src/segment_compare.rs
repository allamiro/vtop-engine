//! `vtopctl segment compare`: which records one replica of a range has and
//! another lacks.
//!
//! It is for the hour after a fault, when one of the two directories may hold
//! the only copy of a record. So it writes nothing in them, not even a lock
//! file, and it ends with what may be done now. A result that is not certain
//! never reads like "the same": see [`next_steps`].
//!
//! The key and the value of a record are never printed, only their lengths.

use crate::report::{pretty, report_json, Printer};
use crate::segment_tools::{EXIT_CORRUPT, EXIT_DIFFERENT, EXIT_OK, EXIT_USAGE};
use clap::Args;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::SystemTime;
use vtop_broker::compare_replicas::{
    compare, Comparison, Difference, Found, Mark, Options, Outcome, Refusal, Side,
};
use vtop_broker::fencing_epochs::Lineage;
use vtop_core::errors::VtopError;
use vtop_log::env::Env;

/// Entries of an epoch history shown in the text. JSON has all.
const EPOCHS_SHOWN: usize = 8;
/// Problems and unread stretches shown in the text.
const PROBLEMS_SHOWN: usize = 20;

const PAGE: &str = "docs/operate/compare-replicas.md";

#[derive(Args, Debug)]
pub struct CompareArgs {
    /// Data directory of one replica of the range, or a copy of it. Stop the
    /// node first, or compare copies.
    #[arg(value_name = "DIR_A")]
    pub one: PathBuf,

    /// Data directory of another replica of the same range, or a copy of it.
    #[arg(value_name = "DIR_B")]
    pub two: PathBuf,

    /// The most records that differ to list. All are counted.
    #[arg(
        long,
        value_name = "N",
        default_value_t = 1000,
        value_parser = clap::value_parser!(u32).range(1..=10_000)
    )]
    pub limit: u32,

    /// List the records that differ from this offset on. All are counted.
    #[arg(long, value_name = "OFFSET", default_value_t = 0)]
    pub from_offset: u64,
}

pub fn run(args: &CompareArgs, json: bool) -> i32 {
    let directories = match directories(args) {
        Ok(directories) => directories,
        Err(message) => {
            eprintln!("error: {message}");
            return EXIT_USAGE;
        }
    };
    let options = Options {
        limit: args.limit as usize,
        from_offset: args.from_offset,
        ..Options::default()
    };
    let [one, two] = &directories;
    let before = [Seen::now(one), Seen::now(two)];
    let compared = compare(&Env::real(), [one, two], options);
    let mut comparison = match compared {
        Ok(comparison) => comparison,
        Err(refusal) => return refused(&refusal),
    };
    for (side, before) in comparison.sides.iter_mut().zip(&before) {
        let after = Seen::now(&side.directory);
        side.in_use = before.in_use(&after);
        side.open_files_seen = before.open_files.all_seen && after.open_files.all_seen;
    }
    let code = exit_code(&comparison);
    let mut out = Printer::stdout();
    let printed = if json {
        pretty(&as_json(&comparison))
            .map_err(VtopError::from)
            .and_then(|report| out.line(&report))
    } else {
        out.text(&as_text(&comparison))
    };
    match printed.and_then(|()| out.flush()) {
        Ok(()) => code,
        Err(error) => {
            eprintln!("error: {error}");
            1
        }
    }
}

fn directories(args: &CompareArgs) -> Result<[PathBuf; 2], String> {
    let real = |path: &Path| {
        std::fs::canonicalize(path)
            .and_then(|path| std::fs::read_dir(&path).map(|_| path))
            .map_err(|error| format!("{} cannot be read: {error}", path.display()))
    };
    let (one, two) = (real(&args.one)?, real(&args.two)?);
    if one == two {
        return Err(format!(
            "both arguments name {}: give the directories of two replicas",
            one.display()
        ));
    }
    Ok([one, two])
}

fn refused(refusal: &Refusal) -> i32 {
    match refusal {
        Refusal::OtherRange(names) => {
            let [one, two] = names.as_ref();
            eprintln!(
                "error: these are not two replicas of one range. DIR_A: topic {}, epoch {}, range \
                 {}. DIR_B: topic {}, epoch {}, range {}. Nothing was compared.",
                one.topic, one.topic_epoch, one.range_id, two.topic, two.topic_epoch, two.range_id
            );
            EXIT_USAGE
        }
        Refusal::CannotList { directory, why } => {
            eprintln!(
                "error: {} could not be listed ({why}). Nothing was compared, and nothing was \
                 changed.",
                directory.display()
            );
            EXIT_CORRUPT
        }
        Refusal::NoLog {
            directory,
            problems,
        } => {
            eprintln!(
                "error: no segment of a range could be read in {}. Nothing was compared, and \
                 nothing was changed.",
                directory.display()
            );
            for problem in problems.iter().take(PROBLEMS_SHOWN) {
                eprintln!("  {}: {}", problem.path.display(), problem.what);
            }
            if problems.iter().all(|problem| problem.path == *directory) {
                eprintln!("Give the data directory of a data node: the one with *.active in it.");
                EXIT_USAGE
            } else {
                EXIT_CORRUPT
            }
        }
    }
}

/// What a directory looks like from outside, to see whether something else
/// changed it in the meantime.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    /// `None` if they could not be looked at.
    files: Option<BTreeMap<OsString, (u64, SystemTime)>>,
    open_files: OpenFiles,
}

impl Seen {
    fn now(directory: &Path) -> Self {
        let files = std::fs::read_dir(directory).and_then(|entries| {
            entries
                .map(|entry| {
                    let entry = entry?;
                    let about = entry.metadata()?;
                    Ok((entry.file_name(), (about.len(), about.modified()?)))
                })
                .collect()
        });
        Self {
            files: files.ok(),
            open_files: OpenFiles::of(directory),
        }
    }

    fn in_use(&self, after: &Self) -> Option<String> {
        if let Some(process) = self.open_files.holder.or(after.open_files.holder) {
            return Some(format!("process {process} has a file of it open"));
        }
        if self.files.is_none() || self.files != after.files {
            return Some("its files changed while they were read".to_owned());
        }
        None
    }
}

/// Which process has a file of a directory open.
#[derive(Debug, Default, PartialEq, Eq)]
struct OpenFiles {
    holder: Option<u32>,
    /// Every process of this host was looked at. A directory is deleted on
    /// this, so whatever could not be looked at makes it false.
    all_seen: bool,
}

#[cfg(not(target_os = "linux"))]
impl OpenFiles {
    fn of(_directory: &Path) -> Self {
        Self::default()
    }
}

#[cfg(target_os = "linux")]
impl OpenFiles {
    fn of(directory: &Path) -> Self {
        Self::listed_in(Path::new("/proc"), directory)
    }

    fn listed_in(proc: &Path, directory: &Path) -> Self {
        let Ok(processes) = std::fs::read_dir(proc) else {
            return Self::default();
        };
        let mut seen = Self {
            holder: None,
            all_seen: lists_every_process(proc),
        };
        for entry in processes {
            let Ok(entry) = entry else {
                seen.all_seen = false;
                continue;
            };
            let number = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse().ok());
            let Some(process) = number.filter(|process| *process != std::process::id()) else {
                continue;
            };
            seen.look_at(process, &entry.path().join("fd"), directory);
        }
        seen
    }

    fn look_at(&mut self, process: u32, open_files: &Path, directory: &Path) {
        let mut note = |is_of_it: std::io::Result<bool>| match is_of_it {
            Ok(true) => {
                self.holder.get_or_insert(process);
            }
            Ok(false) => {}
            Err(error) if is_gone(&error) => {}
            Err(_) => self.all_seen = false,
        };
        match std::fs::read_dir(open_files) {
            // To list them does not take the right to see what they are.
            Ok(files) => files
                .map(|file| is_file_of(&file?.path(), directory))
                .for_each(note),
            Err(error) => note(Err(error)),
        }
    }
}

/// The process ended or closed the file in the meantime. No other error says
/// that there is nothing to see.
#[cfg(target_os = "linux")]
fn is_gone(error: &std::io::Error) -> bool {
    const ESRCH: i32 = 3;
    error.kind() == std::io::ErrorKind::NotFound || error.raw_os_error() == Some(ESRCH)
}

/// Whether the open file that `link` stands for is one of `directory`.
#[cfg(target_os = "linux")]
fn is_file_of(link: &Path, directory: &Path) -> std::io::Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let path = std::fs::read_link(link)?;
    if path.parent() == Some(directory) {
        return Ok(true);
    }
    // In a container, or through a second mount, the file has another path and
    // the same name.
    let Some(name) = path.file_name() else {
        return Ok(false);
    };
    let own = match std::fs::symlink_metadata(directory.join(name)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        own => own?,
    };
    let open = std::fs::metadata(link)?;
    Ok((open.dev(), open.ino()) == (own.dev(), own.ino()))
}

/// Whether `proc` lists every process of the host. It can leave some out, and
/// no error tells: those outside of a container, and, if it is mounted with
/// `hidepid`, those that this process has no right to look at.
#[cfg(target_os = "linux")]
fn lists_every_process(proc: &Path) -> bool {
    // `PROC_PID_INIT_INO` of the kernel: the process namespace of the host.
    const OF_THE_HOST: &str = "pid:[4026531836]";
    const CAP_SYS_PTRACE: u32 = 19;
    let on_the_host = std::fs::read_link(proc.join("self/ns/pid"))
        .is_ok_and(|namespace| namespace == Path::new(OF_THE_HOST));
    let rights = std::fs::read_to_string(proc.join("self/status"))
        .ok()
        .and_then(|status| {
            let rights = status
                .lines()
                .find_map(|line| line.strip_prefix("CapEff:"))?;
            u64::from_str_radix(rights.trim(), 16).ok()
        });
    // The first process is always there.
    on_the_host
        && rights.is_some_and(|rights| rights & (1 << CAP_SYS_PTRACE) != 0)
        && proc.join("1").exists()
}

/// 0 only if either directory can go without losing a record: scripts delete on
/// it.
pub fn exit_code(comparison: &Comparison) -> i32 {
    match comparison.outcome() {
        Outcome::NotAllRead => EXIT_CORRUPT,
        Outcome::Same => EXIT_OK,
        Outcome::NoOffsetInCommon
        | Outcome::SameWhereCompared
        | Outcome::SameRecordsOtherOffsets
        | Outcome::OneHasMore(_)
        | Outcome::BothHaveMore => EXIT_DIFFERENT,
    }
}

fn letter(side: usize) -> &'static str {
    ["A", "B"][side]
}

fn records(count: u64) -> String {
    match count {
        1 => "1 record".to_owned(),
        _ => format!("{count} records"),
    }
}

/// The offsets `from..to`, in words.
fn offsets(from: u64, to: Option<u64>) -> String {
    match to {
        None => format!("offset {from} and all after it"),
        Some(to) if to == from + 1 => format!("offset {from}"),
        Some(to) => format!("offsets {from} to {}", to - 1),
    }
}

/// The report without `--json`. What may be done now comes last.
pub fn as_text(comparison: &Comparison) -> String {
    let mut text = String::new();
    // Writing to a string cannot fail.
    let _ = write_text(&mut text, comparison);
    text
}

fn write_text(text: &mut String, comparison: &Comparison) -> std::fmt::Result {
    let name = &comparison.sides[0].name;
    writeln!(
        text,
        "Topic {}, epoch {}, range {}",
        name.topic, name.topic_epoch, name.range_id
    )?;
    for (index, side) in comparison.sides.iter().enumerate() {
        writeln!(text, "\n{}: {}", letter(index), side.directory.display())?;
        for line in about_side(side) {
            writeln!(text, "   {line}")?;
        }
    }
    writeln!(text)?;
    for line in about_both(comparison) {
        writeln!(text, "{line}")?;
    }
    if !comparison.differences.is_empty() {
        writeln!(text, "\nRecords that differ:")?;
        for difference in &comparison.differences {
            writeln!(text, "  {}", about_record(difference))?;
        }
    }
    if let Some(next) = comparison.list_goes_on_from {
        writeln!(
            text,
            "  More follow. The list goes on with --from-offset {next}."
        )?;
    }
    writeln!(text)?;
    for line in next_steps(comparison) {
        writeln!(text, "{line}")?;
    }
    Ok(())
}

fn about_side(side: &Side) -> Vec<String> {
    let mut lines = Vec::new();
    let files = match side.segments {
        1 => "1 segment file".to_owned(),
        many => format!("{many} segment files"),
    };
    let more = if side.end_known {
        ""
    } else {
        ", and it is not known whether more followed"
    };
    lines.push(if side.start == side.end {
        format!(
            "no record, the log starts at offset {}{more}; {files}",
            side.start
        )
    } else {
        format!(
            "log: {}{more}; {files}",
            offsets(side.start, Some(side.end))
        )
    });
    lines.push(match side.mark {
        Mark::Stored(mark) => {
            format!("mark: {mark}. It had learned that the range is acknowledged up to there")
        }
        Mark::None => "mark: none stored".to_owned(),
        Mark::Unreadable => "mark: COULD NOT BE READ".to_owned(),
    });
    if let Some(short) = lost_below_the_mark(side) {
        lines.push(format!(
            "ITS LOG ENDS BELOW ITS MARK: {} between the two are not in it",
            records(short)
        ));
    }
    let skipped = side.history.len().saturating_sub(EPOCHS_SHOWN);
    let shown: Vec<String> = side.history[skipped..]
        .iter()
        .map(|entry| format!("{} from offset {}", entry.epoch, entry.start_offset))
        .collect();
    lines.push(match (shown.is_empty(), skipped) {
        (true, _) => "epoch history: none".to_owned(),
        (false, 0) => format!("epoch history: {}", shown.join(", ")),
        (false, _) => format!(
            "epoch history: {skipped} older (see --json), then {}",
            shown.join(", ")
        ),
    });
    if let Some(reason) = &side.broken_history {
        lines.push(format!(
            "its epoch history is marked as broken, and the replica does not take part until it \
             is repaired: {}",
            reason.trim_end()
        ));
    }
    if let Some(dispute) = &side.kept_dispute {
        lines.push(format!(
            "from offset {} on it keeps records that the leader of epoch {} did not have",
            dispute.from, dispute.fence_epoch
        ));
    }
    if let Some(behind) = side.behind_the_commit {
        if behind.records > 0 {
            lines.push(format!(
                "after its log, from offset {} on, {} written and not committed: not compared, \
                 and the next start of a node deletes them",
                behind.from,
                records(behind.records)
            ));
        }
        if behind.torn_bytes > 0 {
            lines.push(format!(
                "{} bytes at the end of its newest file are no whole record",
                behind.torn_bytes
            ));
        }
    }
    if let Some(cut) = side.unfinished_cut {
        lines.push(format!(
            "A CUT AT OFFSET {cut} WAS BEGUN AND NOT FINISHED: the next start of a node deletes \
             every record from there on"
        ));
    }
    if let Some(new_start) = side.unfinished_retention {
        lines.push(format!(
            "retention was deleting the records below offset {new_start} and did not finish: they \
             were not read"
        ));
    }
    if let Some(why) = &side.in_use {
        lines.push(format!("IN USE: {why}"));
    }
    for (from, to) in side.not_read.iter().take(PROBLEMS_SHOWN) {
        lines.push(format!("NOT READ: {}", offsets(*from, *to)));
    }
    let more = side.not_read.len().saturating_sub(PROBLEMS_SHOWN) as u64 + side.more_not_read;
    if more > 0 {
        lines.push(format!("NOT READ: {more} more stretches"));
    }
    for problem in side.problems.iter().take(PROBLEMS_SHOWN) {
        lines.push(format!("{}: {}", problem.path.display(), problem.what));
    }
    let more = side.problems.len().saturating_sub(PROBLEMS_SHOWN) as u64 + side.more_problems;
    if more > 0 {
        lines.push(format!("{more} more problems (see --json)"));
    }
    lines
}

/// Records that the replica knew to be acknowledged and that are not in its
/// log, if the log ends before its mark.
fn lost_below_the_mark(side: &Side) -> Option<u64> {
    match side.mark {
        Mark::Stored(mark) if side.end_known && mark > side.end => Some(mark - side.end),
        _ => None,
    }
}

fn about_both(comparison: &Comparison) -> Vec<String> {
    let mut lines = vec![format!(
        "Compared from offset {} on: {} the same at the same offset.",
        comparison.compared_from,
        records(comparison.same)
    )];
    for side in [0, 1] {
        let (this, other) = (&comparison.sides[side], &comparison.sides[1 - side]);
        if this.start < other.start {
            lines.push(format!(
                "{} starts earlier, at offset {}. The log of {} starts at offset {}, as after \
                 retention, or if its oldest files are missing, so older records were not compared.",
                letter(side),
                this.start,
                letter(1 - side),
                other.start
            ));
        }
    }
    let differ = comparison.first_difference.is_some();
    lines.push(match comparison.histories {
        Lineage::Agreed if differ => {
            "The epoch histories agree, although the records do not.".to_owned()
        }
        Lineage::Agreed => "The epoch histories agree.".to_owned(),
        Lineage::DivergesAt(offset) => {
            format!("The epoch histories differ from offset {offset} on.")
        }
        Lineage::Unknown => {
            "The epoch histories cannot be compared: at least one is empty.".to_owned()
        }
    });
    let Some(first) = comparison.first_difference else {
        lines.push("No difference was found.".to_owned());
        return lines;
    };
    lines.push(format!("First difference: offset {first}."));
    for (index, side) in comparison.sides.iter().enumerate() {
        let (this, other) = (letter(index), letter(1 - index));
        let counts = &side.counts;
        // While the other side was not read in full, a record may be there.
        let absent = if comparison.sides[1 - index].is_whole() {
            format!("only in {this}")
        } else {
            format!("in {this}, and not found in what could be read of {other}")
        };
        let mut said = vec![format!("{} {absent}", records(counts.only_here))];
        if counts.with_other_content > 0 {
            said.push(format!(
                "{} with the producer and sequence of a record of {other}, but other content",
                records(counts.with_other_content)
            ));
        }
        if counts.at_another_offset > 0 {
            said.push(format!(
                "{} that {other} has at another offset",
                records(counts.at_another_offset)
            ));
        }
        if counts.epoch_markers > 0 {
            said.push(format!(
                "{} that a leader wrote at the start of its epoch, not a client",
                records(counts.epoch_markers)
            ));
        }
        lines.push(format!("{this}: {}.", said.join("; ")));
        if counts.missing_there() > 0 {
            lines.push(format!(
                "   {} of those that {other} does not have are below a stored mark: a client may \
                 have been told that they are safe. Of the others that is not known.",
                counts.missing_below_a_mark
            ));
        }
    }
    lines
}

fn about_record(difference: &Difference) -> String {
    let (this, other) = (letter(difference.side), letter(1 - difference.side));
    let found = if difference.epoch_marker {
        "a leader's epoch marker, not a client's record".to_owned()
    } else {
        match difference.found {
            Found::OnlyHere => format!("not in {other}"),
            Found::AtAnotherOffset(at) => format!("in {other} at offset {at}"),
            Found::WithOtherContent(at) => format!("in {other} at offset {at} with other content"),
        }
    };
    let producer = match difference.producer {
        Some((producer, epoch)) => format!("producer {producer} epoch {epoch}"),
        None => format!("producer hash {}", difference.producer_hash),
    };
    let filed = match difference.filed_epoch {
        Some(epoch) => format!("filed under epoch {epoch}"),
        None => "filed under no epoch".to_owned(),
    };
    let told = match difference.below_mark {
        _ if difference.epoch_marker || !difference.found.is_missing() => String::new(),
        [false, false] => {
            ", above the stored marks: not known whether a client was told".to_owned()
        }
        [true, false] => ", below the mark of A: a client may have been told".to_owned(),
        [false, true] => ", below the mark of B: a client may have been told".to_owned(),
        [true, true] => ", below the marks of A and B: a client may have been told".to_owned(),
    };
    format!(
        "{this} offset {}: {found}; {producer} sequence {}, time {}, key {} bytes, value {} \
         bytes, {filed}{told}",
        difference.offset,
        difference.sequence,
        time(difference.timestamp_millis),
        difference.key_bytes,
        difference.value_bytes,
    )
}

/// The time as the client gave it.
fn time(millis: i64) -> String {
    match chrono::DateTime::from_timestamp_millis(millis) {
        Some(time) => time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        None => format!("{millis} ms"),
    }
}

/// The end of the report: the result in one sentence, and what may be done
/// now.
pub fn next_steps(comparison: &Comparison) -> Vec<String> {
    let [a, b] = &comparison.sides;
    let from = comparison.compared_from;
    let outcome = comparison.outcome();
    let mut lines = match outcome {
        Outcome::NotAllRead => not_all_read(comparison),
        Outcome::NoOffsetInCommon => apart(comparison),
        Outcome::Same => vec![
            if comparison.same == 0 {
                "Result: the same. Neither log holds a record.".to_owned()
            } else {
                format!(
                    "Result: the same. A and B hold the same {} from offset {from} on, and \
                     neither has another one.",
                    records(comparison.same)
                )
            },
            may_go(comparison),
        ],
        Outcome::SameWhereCompared => vec![
            format!(
                "Result: A and B hold the same {} from offset {from} on, where they were \
                 compared, but that is not all there is.",
                records(comparison.same)
            ),
            may_go(comparison),
        ],
        Outcome::SameRecordsOtherOffsets => vec![
            if a.counts.at_another_offset + b.counts.at_another_offset > 0 {
                format!(
                    "Result: the logs differ, but from offset {from} on, where they were \
                     compared, no client's record is missing on either side: some are at another \
                     offset."
                )
            } else {
                format!(
                    "Result: from offset {from} on, where they were compared, the logs differ \
                     only in the markers that leaders write at the start of their epoch. No \
                     client's record is missing there on either side."
                )
            },
            may_go(comparison),
        ],
        Outcome::OneHasMore(more) => one_has_more(comparison, more),
        Outcome::BothHaveMore => vec![
            format!(
                "Result: each side has records that the other lacks: {} in A, {} in B.",
                a.counts.missing_there(),
                b.counts.missing_there()
            ),
            "Now: keep both directories, and rebuild neither from the other: either may be the \
             only one with its records. No command brings the two together. The list above names \
             the records, for the application that wrote them to send them again, or for their \
             owner to give them up."
                .to_owned(),
        ],
    };
    let missing = comparison.acknowledged_in_neither();
    match outcome {
        Outcome::SameRecordsOtherOffsets if missing.is_none() => lines.push(
            "The replica that does not lead takes over the log of the one that does. If it does \
             not catch up by itself, rebuild it from the leader, into a new directory."
                .to_owned(),
        ),
        // The line with "Now:" of the others says it.
        Outcome::NotAllRead | Outcome::NoOffsetInCommon | Outcome::BothHaveMore => {
            lines.extend(missing.map(|missing| ends_before_a_mark(comparison, missing)));
        }
        _ => {}
    }
    if outcome != Outcome::NotAllRead {
        lines.push(
            "This is about these two directories only. Compare every other replica of the range \
             too: it can have records that both lack."
                .to_owned(),
        );
    }
    if !comparison.sides.iter().all(|side| side.open_files_seen) {
        lines.push(
            "NOT CHECKED: whether another process has one of the directories open, because not every \
             process of the host could be looked at. Delete nothing on this result. Compare again on \
             Linux, as root and not in a container."
                .to_owned(),
        );
    }
    lines.push(format!(
        "Nothing was changed in either directory. See {PAGE}."
    ));
    lines
}

/// One log ends before the other starts.
fn apart(comparison: &Comparison) -> Vec<String> {
    let [a, b] = [0, 1].map(|side| {
        let side = &comparison.sides[side];
        if side.start == side.end {
            format!("no record and starts at offset {}", side.start)
        } else {
            offsets(side.start, Some(side.end))
        }
    });
    let mut result = format!(
        "Result: NOTHING WAS COMPARED, because the logs have no offset in common. A holds {a}, and \
         B holds {b}."
    );
    if let Some((from, to)) = comparison.between() {
        let _ = write!(result, " Neither has {}.", offsets(from, Some(to)));
    }
    vec![
        result,
        "Now: keep both directories, and rebuild neither from the other: neither can stand in for \
         the other. Compare each with a replica that holds offsets of both."
            .to_owned(),
    ]
}

/// The line for two directories of which neither lacks a compared record.
fn may_go(comparison: &Comparison) -> String {
    if let Some(keep) = keep_both(comparison) {
        return keep;
    }
    match comparison.keep() {
        [false, false] => {
            "Now: neither directory is needed for a record that the other lacks.".to_owned()
        }
        // The one to keep comes first.
        [false, true] => format!(
            "Now: {} {}",
            needed_or_not(comparison, 1),
            needed_or_not(comparison, 0)
        ),
        [true, _] => format!(
            "Now: {} {}",
            needed_or_not(comparison, 0),
            needed_or_not(comparison, 1)
        ),
    }
}

/// Acknowledged records that neither has: nothing is to be deleted before
/// somebody has looked for them.
fn keep_both(comparison: &Comparison) -> Option<String> {
    let missing = comparison.acknowledged_in_neither()?;
    Some(format!(
        "Now: keep both directories. {}",
        ends_before_a_mark(comparison, missing)
    ))
}

fn ends_before_a_mark(comparison: &Comparison, (from, to): (u64, u64)) -> String {
    let missing = offsets(from, Some(to));
    let what = match ends_not_known(comparison).as_slice() {
        [] => format!(
            "BOTH LOGS END BEFORE A STORED MARK: it says that the range is acknowledged up to \
             offset {to}, and neither log has {missing}. Look for them in the other replicas"
        ),
        unread => format!(
            "WHAT COULD BE READ ENDS BEFORE A STORED MARK: it says that the range is acknowledged \
             up to offset {to}. The records at {missing} may be in the part of {} that could not \
             be read. Look for them there and in the other replicas",
            unread.join(" or ")
        ),
    };
    format!("{what} before you delete or rebuild anything.")
}

/// The sides whose end could not be read. They can hold more than was found.
fn ends_not_known(comparison: &Comparison) -> Vec<&'static str> {
    let unread = |side: &usize| !comparison.sides[*side].end_known;
    [0, 1].into_iter().filter(unread).map(letter).collect()
}

/// Whether the directory of a side that lacks nothing of the comparison can
/// go. People delete it on this sentence, so the sentence itself says what the
/// side has besides.
fn needed_or_not(comparison: &Comparison, side: usize) -> String {
    let (this, other) = (letter(side), letter(1 - side));
    let rest = comparison.uncompared(side);
    let from = comparison.compared_from;
    let mut reasons = Vec::new();
    if rest.older > 0 {
        reasons.push(format!(
            "its {} from before offset {from}, where the log of {other} starts",
            records(rest.older)
        ));
    }
    if rest.only_among_older_there > 0 {
        reasons.push(format!(
            "its {} that {other} has only from before offset {from}, where retention deletes first",
            records(rest.only_among_older_there)
        ));
    }
    if let Some(below) = rest.being_deleted_below {
        reasons.push(format!(
            "what is left of its records below offset {below}, which retention was deleting and \
             which were not read"
        ));
    }
    if rest.behind_the_commit > 0 {
        reasons.push(format!(
            "its {} from after its last commit, not compared",
            records(rest.behind_the_commit)
        ));
    }
    if reasons.is_empty() {
        return format!("{this} is not needed for a record that {other} lacks.");
    }
    let besides = if reasons.len() == 1 && rest.older > 0 {
        format!("From offset {from} on,")
    } else {
        "Apart from that,".to_owned()
    };
    format!(
        "Keep {this}, unless nobody needs {}. {besides} {this} has nothing that {other} lacks.",
        reasons.join(", and ")
    )
}

fn not_all_read(comparison: &Comparison) -> Vec<String> {
    let mut lines = vec![
        "Result: NOT KNOWN. Not everything could be read, so this does not show that the two are \
         the same, and there can be more differences than the ones above."
            .to_owned(),
        "Now: keep both directories as they are. Rebuild neither, and start no node on one that \
         has no copy: a start can delete what is said above."
            .to_owned(),
    ];
    for (index, side) in comparison.sides.iter().enumerate() {
        let this = letter(index);
        if side.in_use.is_some() {
            lines.push(format!(
                "{this} is in use: stop its node, or copy the directory while the node is \
                 stopped, and compare again."
            ));
        }
        if !side.problems.is_empty() || !side.not_read.is_empty() {
            lines.push(format!(
                "{this} could not be read in full: copy it again with its node stopped, into an \
                 empty directory on another disk, and compare the copy. If the same place fails \
                 again, look for its records in the other replicas."
            ));
        }
        if side.unfinished_cut.is_some() {
            lines.push(format!(
                "{this} has an unfinished cut, also in a copy: only the next start of a node \
                 finishes it, and deletes the records above. Copy the directory before that, and \
                 compare again after the node was started and stopped."
            ));
        }
    }
    lines
}

fn one_has_more(comparison: &Comparison, more: usize) -> Vec<String> {
    let (rich, poor) = (letter(more), letter(1 - more));
    let counts = &comparison.sides[more].counts;
    let less = &comparison.sides[1 - more];
    let mut lines = vec![format!(
        "Result: from offset {} on, {rich} has every client's record of {poor}, and {} that \
         {poor} does not have.",
        comparison.compared_from,
        records(counts.missing_there())
    )];
    if let Some(keep) = keep_both(comparison) {
        lines.push(keep);
        return lines;
    }
    lines.push(format!(
        "Now: keep {rich}, and do not rebuild it from {poor}. {}",
        needed_or_not(comparison, 1 - more)
    ));
    let ends_there = comparison.first_difference == Some(less.end);
    lines.push(if ends_there {
        format!(
            "{poor} is the same up to offset {} and ends there. If the node of {rich} leads the \
             range, {poor} gets the rest from it by itself. If the node of {poor} leads, the \
             range has to go on with {rich}, or those records are gone from it.",
            less.end
        )
    } else {
        format!(
            "The range has to go on with {rich}: let its node lead, and rebuild {poor} from it, \
             into a new directory."
        )
    });
    lines
}

pub fn as_json(comparison: &Comparison) -> Value {
    let name = &comparison.sides[0].name;
    let outcome = match comparison.outcome() {
        Outcome::NotAllRead => "not_all_read",
        Outcome::NoOffsetInCommon => "no_offset_in_common",
        Outcome::Same => "same",
        Outcome::SameWhereCompared => "same_where_compared",
        Outcome::SameRecordsOtherOffsets => "same_records_at_other_offsets",
        Outcome::OneHasMore(0) => "a_has_more",
        Outcome::OneHasMore(_) => "b_has_more",
        Outcome::BothHaveMore => "both_have_more",
    };
    let stretch = |(from, to): (u64, u64)| json!({"from": from, "to": to});
    // Not if an unread part can hold them.
    let acknowledged = comparison
        .acknowledged_in_neither()
        .filter(|_| ends_not_known(comparison).is_empty())
        .map(stretch);
    let keep: Vec<&str> = ["a", "b"]
        .into_iter()
        .zip(comparison.keep())
        .filter_map(|(side, keep)| keep.then_some(side))
        .collect();
    let histories = match comparison.histories {
        Lineage::Agreed => json!({"agree": true}),
        Lineage::DivergesAt(offset) => json!({"agree": false, "differ_from": offset}),
        Lineage::Unknown => json!({"agree": null}),
    };
    let differences: Vec<Value> = comparison.differences.iter().map(record_json).collect();
    report_json!({
        "outcome": outcome,
        "exit_code": exit_code(comparison),
        "keep": keep,
        "topic": name.topic,
        "topic_epoch": name.topic_epoch,
        "range_id": name.range_id.to_string(),
        "a": side_json(&comparison.sides[0]),
        "b": side_json(&comparison.sides[1]),
        "compared_from": comparison.compared_from,
        "same_records": comparison.same,
        "first_difference": comparison.first_difference,
        "in_neither": comparison.between().map(stretch),
        "acknowledged_in_neither": acknowledged,
        "epoch_histories": histories,
        "differences": differences,
        "differences_go_on_from": comparison.list_goes_on_from,
        "next_steps": next_steps(comparison),
    })
}

fn side_json(side: &Side) -> Value {
    let (mark, mark_state) = match side.mark {
        Mark::Stored(mark) => (Some(mark), "stored"),
        Mark::None => (None, "none"),
        Mark::Unreadable => (None, "unreadable"),
    };
    let stretch = |(from, to): &(u64, Option<u64>)| json!({"from": from, "to": to});
    let counted = json!({
        "not_compared": side.not_compared,
        "only_here": side.counts.only_here,
        "at_another_offset": side.counts.at_another_offset,
        "only_among_older_there": side.counts.only_among_older,
        "with_other_content": side.counts.with_other_content,
        "missing_there_below_a_mark": side.counts.missing_below_a_mark,
        "epoch_markers": side.counts.epoch_markers,
    });
    json!({
        "directory": side.directory.display().to_string(),
        "range_generation": side.name.range_generation,
        "read_in_full": side.is_whole(),
        "segment_files": side.segments,
        "start_offset": side.start,
        "next_offset": side.end,
        "next_offset_known": side.end_known,
        "mark": mark,
        "mark_state": mark_state,
        "epoch_history": side.history.iter().map(|entry| json!({
            "epoch": entry.epoch,
            "start_offset": entry.start_offset,
        })).collect::<Vec<_>>(),
        "epoch_history_broken": side.broken_history,
        "kept_dispute": side.kept_dispute.map(|dispute| json!({
            "from": dispute.from,
            "fence_epoch": dispute.fence_epoch,
        })),
        "not_committed": side.behind_the_commit.map(|behind| json!({
            "from": behind.from,
            "records": behind.records,
            "torn_bytes": behind.torn_bytes,
        })),
        "unfinished_cut": side.unfinished_cut,
        "unfinished_retention": side.unfinished_retention,
        "in_use": side.in_use,
        "open_files_seen": side.open_files_seen,
        "records": counted,
        "not_read": side.not_read.iter().map(stretch).collect::<Vec<_>>(),
        "more_not_read": side.more_not_read,
        "problems": side.problems.iter().map(|problem| json!({
            "path": problem.path.display().to_string(),
            "what": problem.what,
        })).collect::<Vec<_>>(),
        "more_problems": side.more_problems,
    })
}

fn record_json(difference: &Difference) -> Value {
    let (found, other_offset) = match difference.found {
        Found::OnlyHere => ("only_here", None),
        Found::AtAnotherOffset(at) => ("at_another_offset", Some(at)),
        Found::WithOtherContent(at) => ("with_other_content", Some(at)),
    };
    let marks: Vec<&str> = [0, 1]
        .into_iter()
        .filter(|side| difference.below_mark[*side])
        .map(|side| ["a", "b"][side])
        .collect();
    let side = ["a", "b"][difference.side];
    json!({
        "side": side,
        "offset": difference.offset,
        "found": found,
        "other_offset": other_offset,
        "epoch_marker": difference.epoch_marker,
        "producer_id": difference.producer.map(|(producer, _)| producer.to_string()),
        "producer_epoch": difference.producer.map(|(_, epoch)| epoch),
        "producer_hash": difference.producer_hash.to_string(),
        "sequence": difference.sequence,
        "timestamp_millis": difference.timestamp_millis,
        "key_bytes": difference.key_bytes,
        "value_bytes": difference.value_bytes,
        "filed_epoch": difference.filed_epoch,
        "below_mark_of": marks,
    })
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Error;
    use std::os::unix::fs::symlink;
    use tempfile::TempDir;

    /// No process of the machine has this number.
    const PROCESS: u32 = u32::MAX;

    /// What root sees on a host: the first process, and one that has `file`
    /// open.
    fn a_proc(file: &Path) -> TempDir {
        let proc = tempfile::tempdir().unwrap();
        let open_files = proc.path().join(format!("{PROCESS}/fd"));
        for path in ["1/fd", "self/ns"] {
            fs::create_dir_all(proc.path().join(path)).unwrap();
        }
        fs::create_dir_all(&open_files).unwrap();
        symlink(file, open_files.join("0")).unwrap();
        symlink("pid:[4026531836]", proc.path().join("self/ns/pid")).unwrap();
        fs::write(
            proc.path().join("self/status"),
            "Name:\tvtopctl\nCapEff:\t000001ffffffffff\n",
        )
        .unwrap();
        proc
    }

    /// Safety: scripts delete a directory if every process was looked at and
    /// none has it open. An error is no look, unless it says that there is
    /// nothing left to see.
    #[test]
    fn what_could_not_be_looked_at_is_not_seen() {
        type Change = fn(&Path);
        let changes: [(&str, bool, Change); 9] = [
            ("nothing", true, |_| {}),
            ("a process that ended", true, |proc| {
                fs::create_dir(proc.join("77")).unwrap();
            }),
            // It can be listed, and reading the link is an error, as for root
            // without CAP_SYS_PTRACE.
            ("a file that cannot be told", false, |proc| {
                fs::write(proc.join(format!("{PROCESS}/fd/1")), "").unwrap();
            }),
            ("files that cannot be listed", false, |proc| {
                fs::remove_dir(proc.join("1/fd")).unwrap();
                fs::write(proc.join("1/fd"), "").unwrap();
            }),
            ("no right to look at every process", false, |proc| {
                fs::write(proc.join("self/status"), "CapEff:\t00000000a80425fb\n").unwrap();
            }),
            ("rights that are not known", false, |proc| {
                fs::remove_file(proc.join("self/status")).unwrap();
            }),
            ("a container", false, |proc| {
                fs::remove_file(proc.join("self/ns/pid")).unwrap();
                symlink("pid:[4026532201]", proc.join("self/ns/pid")).unwrap();
            }),
            ("a hidden first process", false, |proc| {
                fs::remove_dir_all(proc.join("1")).unwrap();
            }),
            ("no list", false, |proc| fs::remove_dir_all(proc).unwrap()),
        ];
        let directory = tempfile::tempdir().unwrap();
        for (what, all_seen, change) in changes {
            let proc = a_proc(Path::new("/dev/null"));
            change(proc.path());
            let seen = OpenFiles::listed_in(proc.path(), directory.path());
            let expected = OpenFiles {
                holder: None,
                all_seen,
            };
            assert_eq!(seen, expected, "{what}");
        }
    }

    #[test]
    fn only_a_file_or_process_that_is_gone_is_passed_over() {
        let [enoent, esrch, eperm, eacces, eio] =
            [2, 3, 1, 13, 5].map(|number| is_gone(&Error::from_raw_os_error(number)));
        assert!(enoent && esrch);
        assert!(!eperm && !eacces && !eio);
    }

    /// The path of an open file is the one that its process sees.
    #[test]
    fn a_file_is_known_by_what_it_is_and_not_only_by_its_path() {
        let [directory, elsewhere] = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let own = directory.path().join("range.active");
        let other_path = elsewhere.path().join("range.active");
        fs::write(&own, "").unwrap();
        let holder = |file: &Path, unreadable: bool| {
            let proc = a_proc(file);
            if unreadable {
                fs::write(proc.path().join(format!("{PROCESS}/fd/1")), "").unwrap();
            }
            let seen = OpenFiles::listed_in(proc.path(), directory.path());
            assert_eq!(seen.all_seen, !unreadable);
            seen.holder
        };
        assert_eq!(holder(&own, false), Some(PROCESS));
        assert_eq!(holder(&own, true), Some(PROCESS));
        let deleted = directory.path().join("range.active (deleted)");
        assert_eq!(holder(&deleted, false), Some(PROCESS));
        fs::hard_link(&own, &other_path).unwrap();
        assert_eq!(holder(&other_path, false), Some(PROCESS));
        fs::remove_file(&other_path).unwrap();
        fs::write(&other_path, "").unwrap();
        assert_eq!(holder(&other_path, false), None);
    }
}

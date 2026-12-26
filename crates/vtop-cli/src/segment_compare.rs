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
        side.in_use = before.in_use(&Seen::now(&side.directory));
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
    files: Option<BTreeMap<OsString, (u64, Option<SystemTime>)>>,
    holder: Option<u32>,
}

impl Seen {
    fn now(directory: &Path) -> Self {
        let files = std::fs::read_dir(directory).and_then(|entries| {
            entries
                .map(|entry| {
                    let entry = entry?;
                    let about = entry.metadata()?;
                    Ok((entry.file_name(), (about.len(), about.modified().ok())))
                })
                .collect()
        });
        Self {
            files: files.ok(),
            holder: holder(directory),
        }
    }

    fn in_use(&self, after: &Self) -> Option<String> {
        if let Some(process) = self.holder.or(after.holder) {
            return Some(format!("process {process} has a file of it open"));
        }
        if self.files.is_none() || self.files != after.files {
            return Some("its files changed while they were read".to_owned());
        }
        None
    }
}

/// A process that has a file of `directory` open, as far as this one may see.
#[cfg(target_os = "linux")]
fn holder(directory: &Path) -> Option<u32> {
    let numbered = |entry: std::io::Result<std::fs::DirEntry>| -> Option<(u32, PathBuf)> {
        let entry = entry.ok()?;
        Some((entry.file_name().to_str()?.parse().ok()?, entry.path()))
    };
    std::fs::read_dir("/proc")
        .ok()?
        .filter_map(numbered)
        .filter(|(process, _)| *process != std::process::id())
        .find(|(_, about)| {
            let Ok(open) = std::fs::read_dir(about.join("fd")) else {
                return false;
            };
            open.filter_map(Result::ok)
                .filter_map(|file| std::fs::read_link(file.path()).ok())
                .any(|file| file.parent() == Some(directory))
        })
        .map(|(process, _)| process)
}

#[cfg(not(target_os = "linux"))]
fn holder(_directory: &Path) -> Option<u32> {
    None
}

pub fn exit_code(comparison: &Comparison) -> i32 {
    match comparison.outcome() {
        Outcome::NotAllRead => EXIT_CORRUPT,
        Outcome::Same => EXIT_OK,
        Outcome::SameRecordsOtherOffsets | Outcome::OneHasMore(_) | Outcome::BothHaveMore => {
            EXIT_DIFFERENT
        }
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
                "{} starts earlier, at offset {}. The log of {} starts at offset {}, as it does \
                 after retention, so older records were not compared.",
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
    let mut lines = match comparison.outcome() {
        Outcome::NotAllRead => not_all_read(comparison),
        Outcome::Same => vec![
            format!(
                "Result: the same. From offset {} on, A and B hold the same records.",
                comparison.compared_from
            ),
            "Now: neither directory is needed for a record that the other lacks.".to_owned(),
        ],
        Outcome::SameRecordsOtherOffsets => vec![
            if a.counts.at_another_offset + b.counts.at_another_offset > 0 {
                "Result: the logs differ, but no client's record is missing on either side: each \
                 has every record of the other, some at another offset."
            } else {
                "Result: the logs differ only in the markers that leaders write at the start of \
                 their epoch. No client's record is missing on either side."
            }
            .to_owned(),
            "Now: neither directory is needed for a record that the other lacks. The replica that \
             does not lead takes over the log of the one that does. If it does not catch up by \
             itself, rebuild it from the leader."
                .to_owned(),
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
    if comparison.outcome() != Outcome::NotAllRead {
        for (index, side) in comparison.sides.iter().enumerate() {
            let other = &comparison.sides[1 - index];
            if side.start < other.start {
                lines.push(format!(
                    "{} also has {} from before the start of the other log. Keep it if you still \
                     need them.",
                    letter(index),
                    records(side.not_compared)
                ));
            }
        }
        // Acknowledged, and in neither of the two.
        let end = a.end.max(b.end);
        let known = |side: &Side| match side.mark {
            Mark::Stored(mark) => mark,
            Mark::None | Mark::Unreadable => 0,
        };
        let mark = known(a).max(known(b));
        if mark > end {
            lines.push(format!(
                "BOTH LOGS END BEFORE A STORED MARK: records at {} were acknowledged and are in \
                 neither. Look for them in the other replicas before you delete or rebuild \
                 anything.",
                offsets(end, Some(mark))
            ));
        }
        lines.push(
            "This is about these two directories only. Compare every other replica of the range \
             too: it can have records that both lack."
                .to_owned(),
        );
    }
    lines.push(format!(
        "Nothing was changed in either directory. See {PAGE}."
    ));
    lines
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
                "{this} could not be read in full: copy it to another disk and compare the copy. \
                 If the same place fails again, look for its records in the other replicas."
            ));
        }
        if side.unfinished_cut.is_some() {
            lines.push(format!(
                "{this} has an unfinished cut: copy the directory before a node starts on it."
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
        "Result: {rich} has every client's record of {poor}, and {} that {poor} does not have.",
        records(counts.missing_there())
    )];
    lines.push(format!(
        "Now: keep {rich}, and do not rebuild it from {poor}. {poor} is not needed for a record \
         that {rich} lacks."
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
            "The range has to go on with {rich}: let its node lead, and rebuild {poor} from it."
        )
    });
    lines
}

pub fn as_json(comparison: &Comparison) -> Value {
    let name = &comparison.sides[0].name;
    let outcome = match comparison.outcome() {
        Outcome::NotAllRead => "not_all_read",
        Outcome::Same => "same",
        Outcome::SameRecordsOtherOffsets => "same_records_at_other_offsets",
        Outcome::OneHasMore(0) => "a_has_more",
        Outcome::OneHasMore(_) => "b_has_more",
        Outcome::BothHaveMore => "both_have_more",
    };
    let histories = match comparison.histories {
        Lineage::Agreed => json!({"agree": true}),
        Lineage::DivergesAt(offset) => json!({"agree": false, "differ_from": offset}),
        Lineage::Unknown => json!({"agree": null}),
    };
    let differences: Vec<Value> = comparison.differences.iter().map(record_json).collect();
    report_json!({
        "outcome": outcome,
        "exit_code": exit_code(comparison),
        "topic": name.topic,
        "topic_epoch": name.topic_epoch,
        "range_id": name.range_id.to_string(),
        "a": side_json(&comparison.sides[0]),
        "b": side_json(&comparison.sides[1]),
        "compared_from": comparison.compared_from,
        "same_records": comparison.same,
        "first_difference": comparison.first_difference,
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

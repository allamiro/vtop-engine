//! `vtopctl meta compare-voters`: what every voter of a stopped group has saved,
//! as `vtopctl meta raise-term --json` wrote it, and which voters can go on.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use uuid::Uuid;
use vtop_meta::raft::compare_voters::{compare, NotUsable, Usable};
use vtop_meta::raft::raise_term::{End, SavedEntry, SavedState};
use vtop_meta::storage::hardstate::HardState;
use vtop_meta::MetaNodeId;

/// Far more than the file of a voter has: a log of 65,536 entries is 10 MiB.
const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;
const KIND: &str = "vtop.meta.saved_state";
/// It goes up when an older command would read the file wrong.
const FORMAT: u32 = 1;

const NO_OTHER_NODE: &str = "Start no other node of this group either, also none that was \
                            removed from it: it can win an election with an old log. If any \
                            metadata node was started after the files were written, they are \
                            void: write all of them again.";

/// Read before the rest, which another format can have in another form.
#[derive(Deserialize)]
struct Format {
    kind: String,
    format: u32,
}

/// The file of one voter: its node id, its cluster, its directory, terms,
/// indexes and digests, and nothing of what the entries say.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct SavedStateFile {
    kind: String,
    format: u32,
    node_id: u64,
    cluster_id: Uuid,
    data_dir: String,
    read_at_ms: i64,
    raised_at_ms: Option<i64>,
    last_start_ns: u64,
    vote_saved_ns: u64,
    vote: Vote,
    snapshot_end: Option<Position>,
    applied: Position,
    highest_term: u64,
    voters: BTreeSet<u64>,
    learners: BTreeSet<u64>,
    voters_change: bool,
    /// Of everything above but the place, `read_at_ms` and `raised_at_ms`, and of
    /// the lists below.
    state_id: String,
    entries: Vec<Entry>,
    states: Vec<Entry>,
    snapshots: Vec<Entry>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Vote {
    term: u64,
    voted_for: Option<u64>,
    vote_committed: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct Position {
    term: u64,
    index: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct Entry {
    term: u64,
    index: u64,
    digest: String,
}

impl From<&SavedState> for SavedStateFile {
    fn from(state: &SavedState) -> Self {
        let position = |end: End| Position {
            term: end.term,
            index: end.index,
        };
        let entries = |list: &[SavedEntry]| {
            let entry = |entry: &SavedEntry| Entry {
                term: entry.term,
                index: entry.index,
                digest: entry.digest.clone(),
            };
            list.iter().map(entry).collect()
        };
        Self {
            kind: KIND.to_owned(),
            format: FORMAT,
            node_id: state.node_id,
            cluster_id: state.cluster_id,
            data_dir: state.data_dir.clone(),
            read_at_ms: state.read_at_ms,
            raised_at_ms: state.raised_at_ms,
            last_start_ns: state.last_start_ns,
            vote_saved_ns: state.vote_saved_ns,
            vote: Vote {
                term: state.vote.term,
                voted_for: state.vote.voted_for.map(|id| id.0),
                vote_committed: state.vote.vote_committed,
            },
            snapshot_end: state.snapshot_end.map(position),
            applied: position(state.applied),
            highest_term: state.highest_term,
            voters: state.voters.clone(),
            learners: state.learners.clone(),
            voters_change: state.voters_change,
            state_id: state.id(),
            entries: entries(&state.entries),
            states: entries(&state.states),
            snapshots: entries(&state.snapshots),
        }
    }
}

impl SavedStateFile {
    fn state(self) -> SavedState {
        let end = |position: Position| End {
            term: position.term,
            index: position.index,
        };
        let entries = |list: Vec<Entry>| {
            let entry = |entry: Entry| SavedEntry {
                term: entry.term,
                index: entry.index,
                digest: entry.digest,
            };
            list.into_iter().map(entry).collect()
        };
        SavedState {
            node_id: self.node_id,
            cluster_id: self.cluster_id,
            data_dir: self.data_dir,
            read_at_ms: self.read_at_ms,
            raised_at_ms: self.raised_at_ms,
            last_start_ns: self.last_start_ns,
            vote_saved_ns: self.vote_saved_ns,
            vote: HardState {
                term: self.vote.term,
                voted_for: self.vote.voted_for.map(MetaNodeId),
                vote_committed: self.vote.vote_committed,
            },
            snapshot_end: self.snapshot_end.map(end),
            applied: end(self.applied),
            highest_term: self.highest_term,
            voters: self.voters,
            learners: self.learners,
            voters_change: self.voters_change,
            entries: entries(self.entries),
            states: entries(self.states),
            snapshots: entries(self.snapshots),
        }
    }
}

fn read(path: &Path) -> Result<SavedState, String> {
    let cannot = |why: String| format!("cannot use {}: {why}", path.display());
    let mut text = String::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_FILE_BYTES + 1).read_to_string(&mut text))
        .map_err(|error| cannot(error.to_string()))?;
    if text.len() as u64 > MAX_FILE_BYTES {
        return Err(cannot(format!("it has more than {MAX_FILE_BYTES} bytes")));
    }
    let not_such_a_file = |error: serde_json::Error| {
        cannot(format!(
            "it is not what `vtopctl --json meta raise-term` writes without --term: {error}"
        ))
    };
    let Format { kind, format } = serde_json::from_str::<Format>(&text).map_err(not_such_a_file)?;
    if (kind.as_str(), format) != (KIND, FORMAT) {
        return Err(cannot(format!(
            "it is {kind:?}, format {format}, and this command reads {KIND:?}, format {FORMAT}. \
             Use one release of vtopctl for all voters"
        )));
    }
    let file: SavedStateFile = serde_json::from_str(&text).map_err(not_such_a_file)?;
    let state_id = file.state_id.clone();
    let state = file.state();
    if state.id() != state_id {
        return Err(cannot("it was changed or cut. Write it again".to_owned()));
    }
    // The id leaves the name out, and it is printed.
    if state.data_dir.chars().any(char::is_control) {
        return Err(cannot(format!(
            "the name of its directory has control characters: {:?}",
            state.data_dir
        )));
    }
    Ok(state)
}

/// Say which voters can be used and what to do with each node, or fail.
pub(crate) fn run(files: &[PathBuf], json: bool) -> Result<(), String> {
    let saved = files
        .iter()
        .map(|file| read(file))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|why| format!("nothing was compared: {why}"))?;
    let usable = compare(&saved).map_err(|why| match why {
        NotUsable::Files(why) => format!(
            "nothing was compared: {why}. This says nothing about the group. Raise nothing until \
             there is one right file of every voter. See docs/operate/metadata-without-a-leader.md"
        ),
        NotUsable::Group(why) => format!(
            "this group cannot be repaired by raising the terms: {why}. Change nothing, start no \
             voter, and keep every directory as it is. See \
             docs/operate/metadata-without-a-leader.md"
        ),
    })?;
    let clock = vtop_log::env::Env::real().clock.now_millis();
    let above_the_clock = u64::try_from(clock).unwrap_or(0) < usable.term;
    let raises: Vec<_> = saved
        .iter()
        .filter(|state| usable.voters.contains(&state.node_id))
        .map(|state| (state, raise_command(state, usable.term, above_the_clock)))
        .collect();
    let checks = checks(&saved, &usable);
    if json {
        let commands = |list: &[(&SavedState, String)]| {
            list.iter()
                .map(|(state, command)| {
                    serde_json::json!({
                        "node_id": state.node_id,
                        "data_dir": state.data_dir,
                        "state_id": state.id(),
                        "command": command,
                    })
                })
                .collect::<Vec<_>>()
        };
        let report = serde_json::json!({
            "files": files
                .iter()
                .zip(&saved)
                .map(|(file, state)| {
                    serde_json::json!({
                        "file": file.display().to_string(),
                        "node_id": state.node_id,
                        "data_dir": state.data_dir,
                    })
                })
                .collect::<Vec<_>>(),
            "voters_to_use": usable.voters,
            "term": usable.term,
            "above_the_clock": above_the_clock,
            "never_start_again": usable
                .left_out
                .iter()
                .map(|(id, why)| serde_json::json!({ "node_id": id, "reason": why }))
                .collect::<Vec<_>>(),
            "learners_never_start_again": usable.learners,
            "note": NO_OTHER_NODE,
            "checks_before_the_raises": commands(&checks),
            "raises": commands(&raises),
        });
        let text = crate::report::pretty(&report).map_err(|error| error.to_string())?;
        println!("{text}");
        return Ok(());
    }
    // A directory does not say whose it is, so the operator has to.
    println!("compare each node id with the host its file came from:");
    for (file, state) in files.iter().zip(&saved) {
        let (file, node) = (file.display(), state.node_id);
        println!("  {file}: node {node}, {}", state.data_dir);
    }
    print!("\n{}", report(&usable, &checks, &raises));
    Ok(())
}

/// The command for each voter that is left out. No raise looks at it, so this has
/// to show that it did not run after its file was written.
fn checks<'a>(saved: &'a [SavedState], usable: &Usable) -> Vec<(&'a SavedState, String)> {
    let is_left_out =
        |state: &SavedState| usable.left_out.iter().any(|(id, _)| *id == state.node_id);
    saved
        .iter()
        .filter(|state| is_left_out(state))
        .map(|state| (state, check_command(state)))
        .collect()
}

fn report(
    usable: &Usable,
    checks: &[(&SavedState, String)],
    raises: &[(&SavedState, String)],
) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let ids: Vec<_> = usable.voters.iter().map(u64::to_string).collect();
    let _ = writeln!(out, "voters to use: {}", ids.join(", "));
    let _ = writeln!(out, "raise each of them to term {}", usable.term);
    for (id, why) in &usable.left_out {
        let _ = writeln!(out, "NEVER START AGAIN under its id: node {id}. {why}");
    }
    for id in &usable.learners {
        let _ = writeln!(
            out,
            "NEVER START AGAIN under its id: node {id}. It is a learner, and nobody compared it"
        );
    }
    let _ = writeln!(out, "{NO_OTHER_NODE}");
    for (state, command) in checks {
        let _ = writeln!(
            out,
            "\nFIRST, before any raise, on the host of node {}, which is left out:\n  {command}\n\
             It only reads. If it fails, raise nothing, and write the files of all voters again.",
            state.node_id
        );
    }
    for (state, command) in raises {
        let _ = writeln!(out, "\non the host of node {}:\n  {command}", state.node_id);
    }
    out
}

fn check_command(state: &SavedState) -> String {
    format!(
        "vtopctl meta raise-term --data-dir {} --cluster-id {} --node-id {} --state-id {}",
        quoted(&state.data_dir),
        state.cluster_id,
        state.node_id,
        state.id()
    )
}

fn raise_command(state: &SavedState, term: u64, above_the_clock: bool) -> String {
    format!(
        "vtopctl meta raise-term --data-dir {} --cluster-id {} --node-id {} --term {term} \
         --state-id {}{} --confirm",
        quoted(&state.data_dir),
        state.cluster_id,
        state.node_id,
        state.id(),
        if above_the_clock {
            " --above-the-clock"
        } else {
            ""
        }
    )
}

/// For a shell. The name comes from a file.
fn quoted(text: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "/._-".contains(c);
    if !text.is_empty() && text.chars().all(plain) {
        text.to_owned()
    } else {
        format!("'{}'", text.replace('\'', r"'\''"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> SavedState {
        let entry = |index| SavedEntry {
            term: 4,
            index,
            digest: format!("{index:032x}"),
        };
        SavedState {
            node_id: 1,
            cluster_id: Uuid::from_u128(7),
            data_dir: "/var/lib/vtop/meta".to_owned(),
            read_at_ms: 1_750_000_000_000,
            raised_at_ms: None,
            last_start_ns: 1_750_000_000_000_000_007,
            vote_saved_ns: 1_750_000_000_000_000_009,
            vote: HardState {
                term: u64::MAX - 1,
                voted_for: Some(MetaNodeId(1)),
                vote_committed: true,
            },
            snapshot_end: Some(End { term: 4, index: 6 }),
            applied: End { term: 4, index: 7 },
            highest_term: 4,
            voters: BTreeSet::from([1, 2, 3]),
            learners: BTreeSet::from([4]),
            voters_change: false,
            entries: (5..=8).map(entry).collect(),
            states: (6..=8).map(entry).collect(),
            snapshots: vec![entry(6)],
        }
    }

    #[test]
    fn a_file_is_read_as_it_was_written_and_a_changed_one_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node-1.json");
        let text = crate::report::pretty(&SavedStateFile::from(&state())).unwrap();
        std::fs::write(&path, &text).unwrap();
        assert_eq!(read(&path).unwrap(), state());

        for (from, to, reason) in [
            ("\"node_id\": 1", "\"node_id\": 2", "changed or cut"),
            (
                "\"highest_term\": 4",
                "\"highest_term\": 3",
                "changed or cut",
            ),
            ("\"format\": 1", "\"format\": 2", "format 2"),
            ("\"applied\"", "\"was_applied\"", "is not what"),
            ("lib/vtop/meta", "\\u001b[2J", "control characters"),
        ] {
            let changed = text.replacen(from, to, 1);
            assert_ne!(changed, text, "{from}");
            std::fs::write(&path, changed).unwrap();
            let why = read(&path).unwrap_err();
            assert!(why.contains(reason), "{why}");
            assert!(!why.contains('\u{1b}'), "{why:?}");
        }

        // A later format can have other fields too.
        let later = text.replacen("\"format\": 1", "\"format\": 2", 1).replacen(
            "\"applied\"",
            "\"was_applied\"",
            1,
        );
        std::fs::write(&path, later).unwrap();
        let why = read(&path).unwrap_err();
        assert!(why.contains("Use one release of vtopctl"), "{why}");
    }

    #[test]
    fn a_term_above_the_clock_is_confirmed_in_the_printed_command() {
        let above = raise_command(&state(), 9, true);
        assert!(above.ends_with(" --above-the-clock --confirm"), "{above}");
        let below = raise_command(&state(), 9, false);
        assert!(!below.contains("--above-the-clock"), "{below}");
        assert!(below.ends_with(" --confirm"), "{below}");
    }

    #[test]
    fn a_voter_that_is_left_out_is_checked_before_the_raises() {
        let left_out = SavedState {
            node_id: 3,
            ..state()
        };
        let saved = [state(), left_out];
        let usable = Usable {
            voters: vec![1],
            left_out: vec![(3, "it lacks entry 7".to_owned())],
            learners: BTreeSet::new(),
            term: 9,
        };
        let checks = checks(&saved, &usable);
        let raises = [(&saved[0], raise_command(&saved[0], 9, false))];
        let text = report(&usable, &checks, &raises);
        let check = format!("--node-id 3 --state-id {}\n", saved[1].id());
        let (check, raise) = (text.find(&check), text.find("--term 9"));
        assert!(check.is_some() && check < raise, "{text}");
        assert_eq!(text.matches("vtopctl meta raise-term").count(), 2, "{text}");
    }

    #[test]
    fn a_directory_name_is_one_word_for_the_shell() {
        assert_eq!(quoted("/var/lib/vtop/meta-1"), "/var/lib/vtop/meta-1");
        assert_eq!(quoted("/a b/$(id)'"), r"'/a b/$(id)'\'''");
        assert_eq!(quoted(""), "''");
    }
}

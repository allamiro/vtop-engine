//! Which voters of a stopped group can go on, by what each of them has saved
//! (`vtopctl meta compare-voters`).
//!
//! A raise of the terms makes voters follow each other again. It does not look at
//! their logs, and neither does Raft in this state. Two things can be wrong there,
//! once a voter has made itself the leader:
//!
//! - It lacks committed entries, and its log ends in a higher term than the
//!   others. Then it wins the election, and those entries are gone.
//! - It has another entry than the others under one term and index. Raft compares
//!   no more than these two, so both entries stay, and the states differ.
//!
//! # The rule
//!
//! It takes what every voter has saved, and says "cannot" when in doubt.
//!
//! 1. A voter is left out if it lacks an entry that a majority can have. That is
//!    one that a majority shows, where a voter whose log does not go back that
//!    far counts as one that has it. It is also left out if it lacks something
//!    that another voter has applied, or has in a snapshot: that was committed.
//! 2. A majority of all voters is left.
//! 3. If two of these share an entry by term and index, everything before it that
//!    both show is the same. Raft keeps that true by itself. Looking for
//!    different entries under one term and index is not enough: two leaders of
//!    one term both begin with an empty entry, which is the same one, on top of
//!    logs that differ.
//! 4. After one entry that all of these have, their state is the same. That
//!    covers what the logs no longer show.
//! 5. The same for each of them and every other voter that has applied something,
//!    one that is left out too.
//! 6. No snapshot of a voter, also an older one, ends with another entry or
//!    another state than a voter that is left shows there.
//!
//! In a model with random lives of a group no voter that this rule let in could
//! win without an entry that a client was told of, and none kept another state
//! than the leader.
//!
//! What the rule cannot see is an entry that a wrong leader took off a majority
//! before, if no voter shows any more that it had applied it. A client can have
//! been told of it all the same: the voter that applied it took a snapshot of
//! that leader since, or it was removed from the group. Where the disk of a
//! voter still shows such a snapshot, there is no file of that voter (see
//! `raise_term`), or the sixth part can find it. In the model most of these cases
//! are not found.

use super::raise_term::{End, SavedEntry, SavedState};
use crate::storage::hardstate::LAST_TERM;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use thiserror::Error;

/// How long after a start every other file has to be read. The two times are from
/// the clocks of two hosts, and nobody sees by eye that these are some seconds
/// apart.
const AFTER_A_START_MS: i64 = 10_000;

/// What to do with each node of a group that can go on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Usable {
    /// The voters to raise and to start: a majority of all of them.
    pub voters: Vec<u64>,
    /// The voters that must never start again under their id, and why.
    pub left_out: Vec<(u64, String)>,
    /// Nobody compared them. They must not start again under their id either.
    pub learners: BTreeSet<u64>,
    /// The term to raise every used voter to.
    pub term: u64,
}

/// Why no voters are named.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum NotUsable {
    /// The files are not one of each voter, from one time. That says nothing about
    /// the group.
    #[error("{0}")]
    Files(String),
    /// The group cannot be repaired by raising the terms.
    #[error("{0}")]
    Group(String),
}

/// Which of the voters can be used, or why none are named.
pub fn compare(saved: &[SavedState]) -> Result<Usable, NotUsable> {
    let voters = one_group(saved)?;
    let logs = saved
        .iter()
        .map(Log::of)
        .collect::<Result<Vec<_>, _>>()
        .map_err(NotUsable::Files)?;
    by_the_rule(saved, &voters, &logs).map_err(NotUsable::Group)
}

fn by_the_rule(
    saved: &[SavedState],
    voters: &BTreeSet<u64>,
    logs: &[Log<'_>],
) -> Result<Usable, String> {
    let majority = voters.len() / 2 + 1;

    let shared = held_by_a_majority(logs, majority);
    let (mut used, mut left_out) = (Vec::new(), Vec::new());
    for log in logs {
        match lacks(log, &shared, logs) {
            None => used.push(log),
            Some(why) => left_out.push((log.node(), why)),
        }
    }
    if used.len() < majority {
        let reasons: Vec<_> = left_out
            .iter()
            .map(|(id, why)| format!("node {id}: {why}"))
            .collect();
        return Err(format!(
            "only {} of {} voters could be used, and that is no majority. {}",
            used.len(),
            voters.len(),
            reasons.join(". ")
        ));
    }
    for (position, one) in used.iter().enumerate() {
        for other in &used[position + 1..] {
            if let Some(index) = first_difference(one, other) {
                return Err(format!(
                    "nodes {} and {} have different entries at index {index}, and Raft would keep \
                     both",
                    one.node(),
                    other.node()
                ));
            }
        }
    }
    if !share_a_state(&used) {
        return Err(format!(
            "nodes {:?} show no entry after which all of them have the same state, so it is not \
             known whether what their logs no longer have is the same",
            used.iter().map(|log| log.node()).collect::<Vec<_>>()
        ));
    }
    for one in &used {
        for other in logs {
            let applied = other.saved.applied.index > 0 && one.node() != other.node();
            if applied && !share_a_state(&[*one, other]) {
                return Err(format!(
                    "node {} has applied entries through {}, and it cannot be shown that node {} \
                     has the same ones",
                    other.node(),
                    other.saved.applied.index,
                    one.node()
                ));
            }
        }
    }
    for one in &used {
        for other in logs {
            if let Some(end) = other.saved.snapshots.iter().find(|end| one.denies(end)) {
                return Err(format!(
                    "a snapshot of node {} ends with entry {} of term {}, and node {} has another \
                     entry or another state there",
                    other.node(),
                    end.index,
                    end.term,
                    one.node()
                ));
            }
        }
    }

    let highest = saved
        .iter()
        .map(|state| state.vote.term.max(state.highest_term))
        .max()
        .unwrap_or(0);
    if highest >= LAST_TERM {
        return Err(format!(
            "a voter has the term {highest}, and {LAST_TERM} is the last one a node can be raised \
             to"
        ));
    }
    Ok(Usable {
        voters: used.iter().map(|log| log.node()).collect(),
        left_out,
        learners: saved
            .iter()
            .flat_map(|state| state.learners.difference(voters))
            .copied()
            .collect(),
        term: highest + 1,
    })
}

/// The voters, if there is one file of each of them, and all are from one group
/// of which no voter was started or raised in between.
fn one_group(saved: &[SavedState]) -> Result<BTreeSet<u64>, NotUsable> {
    let Some(first) = saved.first() else {
        return Err(NotUsable::Files("there is no file".to_owned()));
    };
    let mut nodes = BTreeSet::new();
    for state in saved {
        let id = state.node_id;
        if state.cluster_id != first.cluster_id {
            return Err(NotUsable::Files(format!(
                "the files are of different clusters: node {} is in {}, and node {id} in {}",
                first.node_id, first.cluster_id, state.cluster_id
            )));
        }
        if !nodes.insert(id) {
            return Err(NotUsable::Files(format!(
                "there are two files of node {id}"
            )));
        }
    }
    for (position, one) in saved.iter().enumerate() {
        let mut others = saved[position + 1..].iter();
        if let Some(other) = others.find(|other| of_one_directory(one, other)) {
            return Err(NotUsable::Files(format!(
                "the files of nodes {} and {} are of one directory: the last start and the saved \
                 vote are the same, and from the same time. Look at the directory and the node id \
                 on the host of each, and write the files of all voters again. If these are two \
                 directories, start one of the two voters once and stop it before that",
                one.node_id, other.node_id
            )));
        }
    }
    for started in saved {
        // A voter's own file has its last start in it.
        let at = i64::try_from(started.last_start_ns / 1_000_000).unwrap_or(i64::MAX);
        let older = saved.iter().find(|state| {
            state.node_id != started.node_id
                && state.read_at_ms < at.saturating_add(AFTER_A_START_MS)
        });
        if let Some(older) = older {
            return Err(NotUsable::Files(format!(
                "node {} was started after the file of node {} was written, or less than {} \
                 seconds before, by the clocks of their hosts. Write the files of all voters \
                 again, while all of them are stopped. If the answer is the same then, one of the \
                 two clocks is wrong, or was at that start: set it, start node {} once, stop it, \
                 and write all files again",
                started.node_id,
                older.node_id,
                AFTER_A_START_MS / 1_000,
                started.node_id
            )));
        }
    }
    for raised in saved {
        let older = saved
            .iter()
            .find(|state| raised.raised_at_ms.is_some_and(|at| state.read_at_ms < at));
        if let Some(older) = older {
            return Err(NotUsable::Files(format!(
                "the file of node {} is older than the raise of node {}, by the clocks of their \
                 hosts. Write the files of all voters again, while all of them are stopped. If the \
                 answer is the same then, a clock is wrong, or was at that raise: set it, start \
                 node {} for a minute, stop it, and write all files again",
                older.node_id, raised.node_id, raised.node_id
            )));
        }
    }
    // After the times: an old file can have an old membership.
    for state in saved {
        let id = state.node_id;
        if state.voters_change {
            return Err(NotUsable::Group(format!(
                "a change of the voters has begun on node {id} and is not done"
            )));
        }
        if state.voters != first.voters {
            return Err(NotUsable::Group(format!(
                "nodes {} and {id} do not agree on who votes: {:?} and {:?}",
                first.node_id, first.voters, state.voters
            )));
        }
    }
    let voters = first.voters.clone();
    if let Some(id) = nodes.difference(&voters).next() {
        return Err(NotUsable::Files(format!(
            "node {id} is not a voter. Leave its file away, and do not start it"
        )));
    }
    if let Some(id) = voters.difference(&nodes).next() {
        return Err(NotUsable::Files(format!(
            "there is no file of node {id}, which is a voter. What it has is not known"
        )));
    }
    Ok(voters)
}

/// Whether two files are of one directory, given with two node ids. The start
/// alone does not show it: some disks keep whole seconds, and two voters can be
/// started in the same one.
fn of_one_directory(one: &SavedState, other: &SavedState) -> bool {
    one.last_start_ns == other.last_start_ns
        && one.vote_saved_ns == other.vote_saved_ns
        && one.vote == other.vote
        && one.applied == other.applied
        && one.last_entry() == other.last_entry()
}

/// What one voter has, by index.
struct Log<'a> {
    saved: &'a SavedState,
    /// The first entry it shows, or the one after its last if it shows none.
    first: u64,
    last: u64,
    states: BTreeMap<u64, &'a SavedEntry>,
}

impl<'a> Log<'a> {
    fn of(saved: &'a SavedState) -> Result<Self, String> {
        let covered = saved.snapshot_end.map_or(0, |end| end.index);
        let (first, last) = match (saved.entries.first(), saved.entries.last()) {
            (Some(first), Some(last)) => (first.index, last.index),
            _ => (covered.saturating_add(1), covered),
        };
        let in_order = (first..).zip(&saved.entries).all(|(i, e)| i == e.index);
        if first == 0 || !in_order || saved.applied.index > last || covered > last {
            return Err(format!(
                "the file of node {} is not whole. Write it again",
                saved.node_id
            ));
        }
        Ok(Self {
            saved,
            first,
            last,
            states: saved.states.iter().map(|s| (s.index, s)).collect(),
        })
    }

    fn node(&self) -> u64 {
        self.saved.node_id
    }

    fn entry(&self, index: u64) -> Option<&'a SavedEntry> {
        let position = usize::try_from(index.checked_sub(self.first)?).ok()?;
        self.saved.entries.get(position)
    }

    /// Whether the snapshot covers `index` and the log no longer shows it.
    fn hides(&self, index: u64) -> bool {
        index < self.first
    }

    /// Whether it shows something else where a snapshot ends.
    fn denies(&self, end: &SavedEntry) -> bool {
        let snapshots = &self.saved.snapshots;
        let state = self.states.get(&end.index).copied();
        self.entry(end.index).is_some_and(|e| e.term != end.term)
            || state.is_some_and(|state| state != end)
            || snapshots.iter().any(|s| s.index == end.index && s != end)
    }

    fn has_end(&self, end: End) -> bool {
        match self.entry(end.index) {
            Some(entry) => entry.term == end.term,
            None => self.saved.snapshot_end == Some(end),
        }
    }
}

/// The entries that a majority can have.
fn held_by_a_majority<'a>(logs: &[Log<'a>], majority: usize) -> Vec<&'a SavedEntry> {
    let mut shown: HashMap<&SavedEntry, usize> = HashMap::new();
    for entry in logs.iter().flat_map(|log| &log.saved.entries) {
        *shown.entry(entry).or_default() += 1;
    }
    let mut held: Vec<_> = shown
        .into_iter()
        .filter(|(entry, count)| {
            let hidden = logs.iter().filter(|log| log.hides(entry.index)).count();
            count + hidden >= majority
        })
        .map(|(entry, _)| entry)
        .collect();
    held.sort_by_key(|entry| (entry.index, entry.term));
    held
}

/// Why `log` has to be left out: the first committed entry it lacks, or one that
/// can be.
fn lacks(log: &Log<'_>, held: &[&SavedEntry], logs: &[Log<'_>]) -> Option<String> {
    let lacking = held
        .iter()
        .find(|entry| !log.hides(entry.index) && log.entry(entry.index) != Some(**entry));
    if let Some(entry) = lacking {
        return Some(format!(
            "it lacks entry {} of term {}, which a majority can have",
            entry.index, entry.term
        ));
    }
    let covered = |log: &Log<'_>| log.saved.snapshot_end.map_or(0, |end| end.index);
    for other in logs {
        if let Some(end) = other.saved.snapshot_end {
            if covered(log) < end.index && !log.has_end(end) {
                return Some(format!(
                    "it lacks entry {} of term {}, with which the snapshot of node {} ends",
                    end.index,
                    end.term,
                    other.node()
                ));
            }
        }
        let applied = other.saved.applied.index;
        let differs = (log.first.max(other.first)..=applied)
            .find(|index| log.entry(*index) != other.entry(*index));
        if differs.is_some() || log.last < applied {
            return Some(format!(
                "it lacks entry {}, which node {} has applied",
                differs.unwrap_or(applied),
                other.node()
            ));
        }
    }
    None
}

/// The first index at which both show another entry, at or below the newest one
/// that they share by term and index.
fn first_difference(one: &Log<'_>, other: &Log<'_>) -> Option<u64> {
    let both = one.first.max(other.first)..=one.last.min(other.last);
    let term = |log: &Log<'_>, index| log.entry(index).map(|entry| entry.term);
    let shared = both
        .clone()
        .rev()
        .find(|index| term(one, *index) == term(other, *index))?;
    both.take_while(|index| *index <= shared)
        .find(|index| one.entry(*index) != other.entry(*index))
}

/// Whether there is an entry that all have, after which their state is the same,
/// and from which on all of them show their entries.
fn share_a_state(logs: &[&Log<'_>]) -> bool {
    let Some((one, others)) = logs.split_first() else {
        return false;
    };
    let shown_from = logs.iter().map(|log| log.first).max().unwrap_or(1);
    one.states.range(shown_from - 1..).any(|(index, state)| {
        others
            .iter()
            .all(|log| log.states.get(index) == Some(state))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::MetaNodeId;
    use crate::storage::hardstate::HardState;
    use uuid::Uuid;

    fn entry(term: u64, index: u64, what: &str) -> SavedEntry {
        SavedEntry {
            term,
            index,
            digest: what.to_owned(),
        }
    }

    /// Voter `node_id` of `voters` with a log from entry 1 on, of terms and
    /// contents. Its log shows the entries after `hidden`, its snapshot covers
    /// `covered` and it has applied `applied` of them. An entry `blank` changes no
    /// state.
    fn voter(
        node_id: u64,
        voters: u64,
        log: &[(u64, &str)],
        [hidden, covered, applied]: [usize; 3],
    ) -> SavedState {
        let end = |index: usize| End {
            term: index.checked_sub(1).map_or(0, |last| log[last].0),
            index: index as u64,
        };
        let state = |index: usize| {
            let applied: Vec<_> = log[..index]
                .iter()
                .map(|(_, what)| *what)
                .filter(|what| *what != "blank")
                .collect();
            entry(end(index).term, index as u64, &applied.join(" "))
        };
        SavedState {
            node_id,
            cluster_id: Uuid::from_u128(7),
            data_dir: format!("/meta-{node_id}"),
            read_at_ms: 1_000_000,
            raised_at_ms: None,
            last_start_ns: node_id,
            vote_saved_ns: node_id,
            vote: HardState {
                term: end(log.len()).term,
                voted_for: Some(MetaNodeId(node_id)),
                vote_committed: true,
            },
            snapshot_end: (covered > 0).then(|| end(covered)),
            applied: end(applied.max(covered)),
            highest_term: end(log.len()).term,
            voters: (1..=voters).collect(),
            learners: BTreeSet::new(),
            voters_change: false,
            entries: (hidden..log.len())
                .map(|at| entry(log[at].0, at as u64 + 1, log[at].1))
                .collect(),
            states: (covered.max(1)..=log.len()).map(state).collect(),
            snapshots: (covered > 0).then(|| state(covered)).into_iter().collect(),
        }
    }

    const NOTHING: [usize; 3] = [0, 0, 0];

    fn refusal(saved: &[SavedState]) -> String {
        compare(saved).unwrap_err().to_string()
    }

    /// The lives of groups from the model of this rule, with its answers: voters
    /// that led themselves, that followed such a leader, and that lack entries.
    #[test]
    fn the_answers_are_those_of_the_model() {
        let cases = include_str!("compare_voters_cases.jsonl");
        let (mut used, mut refused) = (0, 0);
        for (line, case) in cases.lines().enumerate() {
            let case: serde_json::Value = serde_json::from_str(case).unwrap();
            let voters = case["voters"].as_array().unwrap();
            let saved: Vec<_> = (1..)
                .zip(voters)
                .map(|(node_id, saved)| {
                    let log: Vec<_> = saved["log"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|entry| (entry[0].as_u64().unwrap(), entry[1].as_str().unwrap()))
                        .collect();
                    let ends = ["hidden", "covered", "applied"]
                        .map(|name| saved[name].as_u64().unwrap() as usize);
                    voter(node_id, voters.len() as u64, &log, ends)
                })
                .collect();
            let answer = compare(&saved);
            let expected = case["use"].as_array().map(|ids| {
                let ids = ids.iter().map(|id| id.as_u64().unwrap());
                ids.collect::<Vec<_>>()
            });
            match (&answer, expected) {
                (Ok(answer), Some(ids)) => {
                    assert_eq!(answer.voters, ids, "line {}", line + 1);
                    used += 1;
                }
                (Err(_), None) => refused += 1,
                (answer, expected) => panic!("line {}: {answer:?}, not {expected:?}", line + 1),
            }
        }
        assert!(used >= 50 && refused >= 50, "{used} used, {refused} not");
    }

    /// A slow voter made itself the leader. Its last entry has the highest term,
    /// so it would win, and what the others have committed would be gone.
    #[test]
    fn a_voter_that_lacks_committed_entries_is_left_out() {
        let log = [(5, "a"), (5, "b"), (5, "c")];
        let saved = [
            voter(1, 3, &log, [0, 0, 3]),
            voter(2, 3, &log, NOTHING),
            voter(3, 3, &[(5, "a"), (1 << 50, "blank")], NOTHING),
        ];
        let answer = compare(&saved).unwrap();
        assert_eq!(answer.voters, [1, 2]);
        assert_eq!(answer.left_out.len(), 1);
        assert_eq!(answer.left_out[0].0, 3);
        let why = "it lacks entry 2 of term 5, which a majority can have";
        assert_eq!(answer.left_out[0].1, why, "{answer:?}");
        assert_eq!(answer.term, (1 << 50) + 1, "above the voter left out too");
    }

    /// Two voters led themselves in one term. Their empty entries are the same
    /// one, on logs that differ.
    #[test]
    fn a_shared_entry_on_logs_that_differ_is_refused() {
        let saved = [
            voter(1, 3, &[(5, "a"), (5, "b"), (9, "blank")], NOTHING),
            voter(2, 3, &[(5, "a"), (6, "c"), (9, "blank")], NOTHING),
            voter(3, 3, &[(5, "a")], NOTHING),
        ];
        let why = refusal(&saved);
        assert!(why.contains("different entries at index 2"), "{why}");
        let mut other = saved.clone();
        other[1] = voter(2, 3, &[(5, "a"), (5, "d")], NOTHING);
        let why = refusal(&other);
        assert!(why.contains("different entries at index 2"), "{why}");
    }

    /// What differed is behind a snapshot, and everything the logs show is the
    /// same.
    #[test]
    fn a_difference_that_the_logs_no_longer_show_is_refused() {
        let end = [(6, "x"), (6, "y")];
        let one = [&[(5, "a"), (5, "b")][..], &end].concat();
        let other = [&[(5, "a"), (5, "c")][..], &end].concat();
        let saved = [
            voter(1, 3, &one, [2, 2, 2]),
            voter(2, 3, &other, [2, 2, 2]),
            voter(3, 3, &one, [2, 2, 2]),
        ];
        let why = refusal(&saved);
        assert!(why.contains("no entry after which"), "{why}");
    }

    /// A client was told of an entry that only one voter still has. The others
    /// followed a wrong leader since.
    #[test]
    fn an_applied_entry_that_the_others_lack_is_refused() {
        let after = [(5, "a"), (9, "blank")];
        let saved = [
            voter(1, 3, &[(5, "a"), (5, "b")], [0, 0, 2]),
            voter(2, 3, &after, NOTHING),
            voter(3, 3, &after, NOTHING),
        ];
        let why = refusal(&saved);
        assert!(why.contains("which node 1 has applied"), "{why}");
        let mut nobody_was_told = saved.clone();
        nobody_was_told[0] = voter(1, 3, &[(5, "a"), (5, "b")], NOTHING);
        assert_eq!(compare(&nobody_was_told).unwrap().voters, [2, 3]);
    }

    /// The voter that told a client of an entry took a snapshot of a wrong leader
    /// since. Its older snapshot has the entry, and its log goes back to the newer
    /// one only.
    #[test]
    fn an_older_snapshot_that_differs_is_refused() {
        let log = [(5, "a"), (6, "blank"), (6, "c"), (6, "d")];
        let group = || {
            [
                voter(1, 3, &log, [3, 3, 3]),
                voter(2, 3, &log, [1, 1, 3]),
                voter(3, 3, &log, [1, 1, 3]),
            ]
        };
        assert_eq!(compare(&group()).unwrap().voters, [1, 2, 3]);
        for end in [entry(5, 2, "a b"), entry(6, 2, "a b")] {
            let mut saved = group();
            saved[0].snapshots.insert(0, end);
            let why = refusal(&saved);
            assert!(why.contains("a snapshot of node 1 ends with"), "{why}");
        }
        let mut same = group();
        same[0].snapshots.insert(0, entry(6, 2, "a"));
        assert_eq!(compare(&same).unwrap().voters, [1, 2, 3]);
    }

    /// Voter 3 has as many entries as the snapshots of the others cover, and other
    /// ones. Their logs do not show it, and the ends of the snapshots do.
    #[test]
    fn a_voter_that_lacks_the_end_of_a_snapshot_is_left_out() {
        let log = [(5, "a"), (5, "b"), (5, "c")];
        let saved = [
            voter(1, 3, &log, [3, 3, 3]),
            voter(2, 3, &log, [3, 3, 3]),
            voter(3, 3, &[(5, "a"), (6, "d"), (6, "blank")], NOTHING),
        ];
        let answer = compare(&saved).unwrap();
        assert_eq!(answer.voters, [1, 2]);
        let why = &answer.left_out[0].1;
        assert!(
            why.contains("with which the snapshot of node 1 ends"),
            "{why}"
        );
    }

    /// Voter 1 has applied an entry that its file does not show, and no snapshot
    /// covers it. The others end before it.
    #[test]
    fn a_log_that_ends_before_what_another_applied_is_left_out() {
        let log = [(5, "a"), (5, "b"), (5, "c"), (5, "d")];
        let saved = [
            voter(1, 3, &log, [3, 0, 2]),
            voter(2, 3, &log[..1], NOTHING),
            voter(3, 3, &log[..1], NOTHING),
        ];
        let why = refusal(&saved);
        assert!(why.contains("only 1 of 3"), "{why}");
        assert!(
            why.contains("lacks entry 2, which node 1 has applied"),
            "{why}"
        );
    }

    /// The directory of voter 1 is given as the one of voter 5 too. Voter 5 has
    /// something that a client was told of, and nobody would look at it.
    #[test]
    fn one_directory_given_as_two_voters_is_refused() {
        let log = [(5, "a"), (5, "c"), (9, "blank")];
        let mut saved = [
            voter(1, 5, &log[..1], NOTHING),
            voter(2, 5, &log, [0, 0, 2]),
            voter(3, 5, &log, NOTHING),
            voter(4, 5, &log, NOTHING),
            voter(5, 5, &log[..1], NOTHING),
        ];
        assert_eq!(compare(&saved).unwrap().voters, [2, 3, 4]);
        let again = SavedState {
            node_id: 5,
            ..saved[0].clone()
        };
        saved[4] = again.clone();
        let why = refusal(&saved);
        assert!(why.contains("nodes 1 and 5 are of one directory"), "{why}");
        // Two voters can have one of the times in common.
        saved[4].last_start_ns += 1;
        assert_eq!(compare(&saved).unwrap().voters, [2, 3, 4]);
        saved[4] = again;
        saved[4].vote_saved_ns += 1;
        assert_eq!(compare(&saved).unwrap().voters, [2, 3, 4]);
    }

    /// Voter 1 has an old file. The group ran since, and voter 1 applied entry 3 of
    /// term 6. Voter 3 has another one there and would win.
    #[test]
    fn a_file_from_before_a_start_is_refused() {
        const MS: u64 = 1_000_000;
        let log = [(5, "a"), (6, "blank"), (6, "x")];
        let other = [(5, "a"), (6, "blank"), (9, "blank")];
        let mut saved = [
            voter(1, 3, &log[..1], [0, 0, 1]),
            voter(2, 3, &log, [0, 0, 2]),
            voter(3, 3, &other, [0, 0, 2]),
        ];
        // Without the times nothing tells.
        assert_eq!(compare(&saved).unwrap().voters, [2, 3]);
        for state in &mut saved[1..] {
            state.last_start_ns = 1_500_000 * MS;
            state.read_at_ms = 2_000_000;
        }
        let why = refusal(&saved);
        assert!(
            why.contains("node 2 was started after the file of node 1"),
            "{why}"
        );
        assert!(matches!(compare(&saved), Err(NotUsable::Files(_))));
        // Ten seconds are for clocks that are a little apart.
        for (start, usable) in [(990_001, false), (990_000, true)] {
            for state in &mut saved[1..] {
                state.last_start_ns = start * MS;
            }
            assert_eq!(compare(&saved).is_ok(), usable, "{start}");
        }
        // Its own start is before its own file, whatever the clock says.
        for state in &mut saved[1..] {
            state.last_start_ns = 3;
        }
        saved[0].last_start_ns = 1_500_000 * MS;
        assert_eq!(compare(&saved).unwrap().voters, [2, 3]);
    }

    /// Files that are not one of each voter, from one time.
    #[test]
    fn a_set_of_files_that_is_not_whole_is_refused() {
        let log = [(5, "a"), (5, "b")];
        let group = || [1, 2, 3].map(|id| voter(id, 3, &log, NOTHING));
        assert_eq!(compare(&group()).unwrap().voters, [1, 2, 3]);
        let changed = |change: fn(&mut SavedState)| {
            let mut saved = group();
            change(&mut saved[1]);
            refusal(&saved)
        };

        assert!(refusal(&[]).contains("no file"));
        assert!(refusal(&group()[..2]).contains("no file of node 3"));
        let twice = [group().to_vec(), group()[..1].to_vec()].concat();
        assert!(refusal(&twice).contains("two files of node 1"));
        let mut learner = group().to_vec();
        learner.push(voter(4, 3, &log, NOTHING));
        assert!(refusal(&learner).contains("node 4 is not a voter"));

        let other_cluster = changed(|state| state.cluster_id = Uuid::from_u128(8));
        assert!(other_cluster.contains("different clusters"));
        assert!(changed(|state| state.voters_change = true).contains("has begun"));
        let other_voters = changed(|state| state.voters = BTreeSet::from([1, 2]));
        assert!(other_voters.contains("do not agree"));
        let raised = changed(|state| state.raised_at_ms = Some(1_000_001));
        assert!(raised.contains("older than the raise of node 2"));
        assert!(raised.contains("start node 2 for a minute"), "{raised}");
        let gap = changed(|state| state.entries[1].index = 7);
        assert!(gap.contains("not whole"));
        assert!(changed(|state| state.vote.term = LAST_TERM).contains("the last one"));

        // Only some of these say something about the group.
        let mut changing = group();
        changing[1].voters_change = true;
        assert!(matches!(compare(&changing), Err(NotUsable::Group(_))));
        let missing = compare(&group()[..2]);
        assert!(matches!(missing, Err(NotUsable::Files(_))));
    }

    /// The file of voter 1 is from before the end of a change of the voters. New
    /// files are enough then, and the group is not given up.
    #[test]
    fn an_old_file_is_no_fault_of_the_group() {
        let old_membership: [fn(&mut SavedState); 2] = [
            |state| state.voters_change = true,
            |state| state.voters = BTreeSet::from([1, 2]),
        ];
        for change in old_membership {
            let mut saved = [1, 2, 3].map(|id| voter(id, 3, &[(5, "a")], NOTHING));
            change(&mut saved[0]);
            assert!(matches!(compare(&saved), Err(NotUsable::Group(_))));
            for state in &mut saved[1..] {
                state.last_start_ns = 1_500_000_000_000;
                state.read_at_ms = 2_000_000;
            }
            let answer = compare(&saved);
            assert!(
                matches!(&answer, Err(NotUsable::Files(why)) if why.contains("was started after")),
                "{answer:?}"
            );
        }
    }

    #[test]
    fn a_learner_is_never_one_to_start() {
        let mut saved = [1, 2, 3].map(|id| voter(id, 3, &[(5, "a")], NOTHING));
        saved[0].learners = BTreeSet::from([4]);
        let answer = compare(&saved).unwrap();
        assert_eq!(answer.learners, BTreeSet::from([4]));
        assert_eq!(answer.voters, [1, 2, 3]);
    }
}

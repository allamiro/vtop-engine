//! Raise the saved term of a stopped voter (`vtopctl meta raise-term`).
//!
//! A group can be without a leader although every voter runs and their network
//! works: the saved terms are so far apart that the voters do not follow each
//! other (see `vote_guard`), or each of them goes by a vote that the others do
//! not share. Waiting does not end that. Voters that are raised to one term
//! follow each other again.
//!
//! # Why this is safe while the other voters run
//!
//! A node may go to a higher term at any time. It does so whenever it hears of
//! one, and nobody has to agree. What it must not do is vote twice in one term,
//! and the saved vote is what keeps it from that. A raise leaves the higher term
//! and no vote:
//!
//! - In a term below it the node votes no more, and it follows no leader of one.
//!   So the vote that is forgotten cannot be cast a second time.
//! - In that term and above it the node has not voted. A vote is saved before it
//!   is answered, and the saved term was lower. So its next vote there is its
//!   first.
//!
//! The log and the snapshots stay as they are. An entry this node acknowledged
//! is still there, and it still votes only for a node that has as much. The
//! price is one election, because the leader of a lower term steps down when it
//! hears of the higher one.
//!
//! Two things have to be true for that, and the command cannot see the first:
//!
//! - The directory is the one the node last ran on. In an older copy of it the
//!   entries are missing that the node acknowledged since. Such a voter has to
//!   be replaced.
//! - No node runs on the directory. It could vote between the look at the saved
//!   vote and the raise. The lock is for that. A directory without the lock file
//!   is refused, because no node that takes the lock has run there.
//!
//! What the voters have is another matter: a leader that lacks committed entries
//! can be elected in the new term. [`super::compare_voters`] is for that. It says
//! which voters can be used, and a raise needs what it gives out.

use crate::command::SUPPORTED_FEATURE_LEVEL;
use crate::directory_lock::{self, METADATA};
use crate::state::MetaStateMachine;
use crate::storage::hardstate::{HardState, HardStateFile, HARD_STATE_FILE_NAME, LAST_TERM};
use crate::storage::log::{MetaLog, MetaLogPayload, MetaMembership};
use crate::storage::snapshot::SnapshotMeta;
use crate::storage::{first_raise_above, MetaStorage, MetaStoreError, MetaStoreResult};
use std::collections::BTreeSet;
use std::io::{self, Cursor, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use uuid::Uuid;
use vtop_log::env::{DirEntryInfo, Env, OpenMode, Storage, StorageFile};

/// The directory of a stopped metadata node, and whose it has to be.
#[derive(Clone, Copy, Debug)]
pub struct StoppedNode<'a> {
    pub data_dir: &'a Path,
    pub cluster_id: Uuid,
    /// The directory does not say whose it is. It is refused if this node is in
    /// none of the memberships it has.
    pub node_id: u64,
}

/// The most entries of a log that are shown, the newest ones. A node keeps some
/// thousands: it writes a snapshot every 5,000 entries, and cuts the log then.
const MAX_SHOWN: u64 = 1 << 16;
/// Entries that are read at once.
const AT_ONCE: u64 = 1_024;
/// A digest is taken after each of the last entries,
const DIGEST_LAST: u64 = 256;
/// after every 16th of those that are newer than about one snapshot,
const DIGEST_NEAR: u64 = 5_000;
const DIGEST_NEAR_EVERY: u64 = 16;
/// and after every 256th before that.
const DIGEST_EVERY: u64 = 256;
/// How often a long read says how far it is.
const SAY_EVERY: Duration = Duration::from_secs(5);

/// Whether the digest of the state is taken after entry `index` of a log that
/// ends with `last`. The state is worked out after every entry. A digest reads
/// all of it, about a second or more for some hundred MiB, so there is not one
/// for each.
///
/// Two voters are compared where both have a digest. So it goes by the number of
/// the entry, and not by where a log begins, and the far numbers are among the
/// near ones.
fn takes_digest(index: u64, last: u64) -> bool {
    let back = last - index;
    back < DIGEST_LAST
        || back < DIGEST_NEAR && index.is_multiple_of(DIGEST_NEAR_EVERY)
        || index.is_multiple_of(DIGEST_EVERY)
}

/// The end of a log, of a snapshot, or of what was applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct End {
    pub term: u64,
    pub index: u64,
}

/// What the directory of a stopped node has: terms, indexes and digests, and
/// nothing of what the entries say.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SavedState {
    pub node_id: u64,
    pub cluster_id: Uuid,
    pub data_dir: String,
    /// Milliseconds since 1970, by the clock of this host.
    pub read_at_ms: i64,
    /// When the saved term was raised, if that was the last change of the vote.
    pub raised_at_ms: Option<i64>,
    /// When a node started on the directory last, in nanoseconds since 1970. A
    /// voter that ran after the comparison can have told a leader that it has an
    /// entry, and have the same files as before.
    pub last_start_ns: u64,
    /// When the vote was saved last, in nanoseconds since 1970. Two files of one
    /// directory have this and the last start in common.
    pub vote_saved_ns: u64,
    pub vote: HardState,
    pub snapshot_end: Option<End>,
    /// The last entry the node has applied. It was committed.
    pub applied: End,
    /// The highest term in the log and the snapshot, 0 if they have no entry.
    pub highest_term: u64,
    /// The nodes of the newest membership, the outgoing voters of a change too.
    pub voters: BTreeSet<u64>,
    pub learners: BTreeSet<u64>,
    /// A change of the voters has begun and is not done.
    pub voters_change: bool,
    /// The entries in the log, the oldest first and none left out in between. Two
    /// voters can have different entries with one term and index. Then the
    /// digests differ.
    pub entries: Vec<SavedEntry>,
    /// The state after some of the entries, and at the end of a snapshot:
    /// everything that was applied up to there, and the membership. It begins as
    /// far back as the log and the older snapshot allow.
    pub states: Vec<SavedEntry>,
    /// The end of every snapshot and the state in it, the oldest first. The log
    /// does not always go back to an older one.
    pub snapshots: Vec<SavedEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SavedEntry {
    pub term: u64,
    pub index: u64,
    /// The first 16 bytes of a BLAKE3 hash, in hex.
    pub digest: String,
}

impl SavedState {
    /// The last entry, in the log or in the snapshot.
    pub fn last_entry(&self) -> Option<End> {
        let in_log = self.entries.last().map(|entry| End {
            term: entry.term,
            index: entry.index,
        });
        in_log.or(self.snapshot_end)
    }

    /// Names all of it but the place, the time it was read and the time of a
    /// raise. A raise is refused if the directory has something else by then, or
    /// if a node was started on it.
    ///
    /// It has two parts. The first one is of the vote, which is all that a raise
    /// changes. Each has less than 32 digits: an audit record takes a longer run of
    /// them for a secret, and leaves it out.
    pub fn id(&self) -> String {
        let mut hash = blake3::Hasher::new();
        for number in [
            self.vote_saved_ns,
            self.vote.term,
            u64::from(self.vote.vote_committed),
            u64::from(self.vote.voted_for.is_some()),
            self.vote.voted_for.map_or(0, |id| id.0),
        ] {
            hash.update(&number.to_le_bytes());
        }
        format!(
            "{}-{}",
            &hash.finalize().to_hex()[..16],
            self.id_without_vote()
        )
    }

    /// The part of the id that a raise does not change.
    fn id_without_vote(&self) -> String {
        let mut hash = blake3::Hasher::new();
        let mut number = |number: u64| {
            hash.update(&number.to_le_bytes());
        };
        number(self.node_id);
        number(self.last_start_ns);
        number(u64::from(self.snapshot_end.is_some()));
        for end in self.snapshot_end.iter().chain([&self.applied]) {
            number(end.term);
            number(end.index);
        }
        number(self.highest_term);
        number(u64::from(self.voters_change));
        for ids in [&self.voters, &self.learners] {
            number(ids.len() as u64);
            ids.iter().copied().for_each(&mut number);
        }
        for list in [&self.entries, &self.states, &self.snapshots] {
            hash.update(&(list.len() as u64).to_le_bytes());
            for entry in list {
                hash.update(&entry.term.to_le_bytes());
                hash.update(&entry.index.to_le_bytes());
                hash.update(&(entry.digest.len() as u64).to_le_bytes());
                hash.update(entry.digest.as_bytes());
            }
        }
        hash.update(self.cluster_id.as_bytes());
        hash.finalize().to_hex()[..24].to_owned()
    }
}

fn short(hash: blake3::Hash) -> String {
    hash.to_hex()[..32].to_owned()
}

/// What to raise the saved term to, and what the operator confirmed.
#[derive(Clone, Copy, Debug)]
pub struct TermRaise<'a> {
    pub term: u64,
    /// [`SavedState::id`] of what the voters were compared with.
    pub state_id: &'a str,
    /// Without it everything is checked and nothing is written.
    pub confirmed: bool,
    /// The term may be above the number of milliseconds since 1970. The voters
    /// take such a term from each other only if their own ones are up there.
    pub above_the_clock: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Raised {
    Done,
    /// The saved vote is this term without a node already, and everything else is
    /// as it was compared.
    NothingToDo,
    /// Everything is as it has to be. It was not confirmed.
    NotConfirmed,
}

#[derive(Debug, Error)]
pub enum RaiseTermError {
    #[error("{0}. The saved vote was not changed")]
    Refused(String),
    #[error("the raise was not completed: {0}. Run the command again with the same term")]
    NotSaved(String),
}

fn refused(why: impl std::fmt::Display) -> RaiseTermError {
    RaiseTermError::Refused(why.to_string())
}

impl From<MetaStoreError> for RaiseTermError {
    fn from(error: MetaStoreError) -> Self {
        match error {
            // It says what to do.
            MetaStoreError::NoTermLeft { .. } => refused(error),
            error => refused(format!("the directory cannot be read completely: {error}")),
        }
    }
}

fn no_file(why: impl std::fmt::Display) -> RaiseTermError {
    refused(format!(
        "{why}. No file can be written for this voter, so the group cannot be repaired by raising \
         the terms. Keep the directory as it is, and ask for help with it at hand"
    ))
}

/// A leader that was elected by its log has every entry that this node applied,
/// so its snapshot has the same ones.
fn replaced(how: impl std::fmt::Display) -> RaiseTermError {
    no_file(format!(
        "a snapshot of another node took the place of entries that this node had: {how}. That \
         other node led without them, and an entry that a client was told of can be gone"
    ))
}

/// Read the directory of a stopped node, and change nothing in it.
pub async fn read_stopped_node(
    env: &Env,
    node: StoppedNode<'_>,
) -> Result<SavedState, RaiseTermError> {
    let _lock = lock(env, node.data_dir).await?;
    read(env, node)
}

/// The same, and refused if the directory is not the one with this
/// [`SavedState::id`]. Nobody raises a voter that is left out, so this has to show
/// that its file is still true.
pub async fn check_stopped_node(
    env: &Env,
    node: StoppedNode<'_>,
    state_id: &str,
) -> Result<SavedState, RaiseTermError> {
    let state = read_stopped_node(env, node).await?;
    as_compared(&state, state_id)?;
    Ok(state)
}

fn as_compared(state: &SavedState, state_id: &str) -> Result<(), RaiseTermError> {
    if state.id() == state_id {
        return Ok(());
    }
    Err(refused(
        "the directory is not as it was when the voters were compared, or the node was started \
         since, or the state id is not the one compare-voters gave for this node. Stop every \
         voter, write the files of all of them again, and compare them again",
    ))
}

/// Raise the saved term of a stopped node, with no vote in it. The answer has
/// the state before.
///
/// Everything is checked first, and the directory is locked meanwhile. Only the
/// file of the saved vote is written, as an election writes it. It keeps its
/// owner and its mode.
pub async fn raise_saved_term(
    env: &Env,
    node: StoppedNode<'_>,
    raise: TermRaise<'_>,
) -> Result<(SavedState, Raised), RaiseTermError> {
    let _lock = lock(env, node.data_dir).await?;
    let state = read(env, node)?;
    // A node that ran can have this vote too: it takes the term of a raised one.
    // So the rest has to be what was compared. A raise does not change it.
    let compared = raise.state_id.split_once('-').map(|(_, rest)| rest);
    if state.vote == HardState::unvoted(raise.term)
        && compared == Some(state.id_without_vote().as_str())
    {
        // The run that raised it can have ended before its last step.
        env.storage
            .sync_dir(node.data_dir)
            .map_err(|error| RaiseTermError::NotSaved(error.to_string()))?;
        return Ok((state, Raised::NothingToDo));
    }
    as_compared(&state, raise.state_id)?;
    judge(&state, raise, env.clock.now_millis()).map_err(refused)?;
    if !raise.confirmed {
        return Ok((state, Raised::NotConfirmed));
    }
    let env = Env {
        storage: Arc::new(KeepsOwner(Arc::clone(&env.storage))),
        ..env.clone()
    };
    save(&env, node.data_dir, raise.term)
        .map_err(|error| RaiseTermError::NotSaved(error.to_string()))?;
    Ok((state, Raised::Done))
}

/// As an election writes it: a new file, synced, in the place of the old one.
fn save(env: &Env, data_dir: &Path, term: u64) -> MetaStoreResult<()> {
    HardStateFile::open_in(env, data_dir.join(HARD_STATE_FILE_NAME))?.save(HardState::unvoted(term))
}

/// Why the saved term of a node with `state` is not raised, if it is not.
fn judge(state: &SavedState, raise: TermRaise<'_>, clock: i64) -> Result<(), String> {
    let (term, saved) = (raise.term, state.vote.term);
    if term < saved {
        return Err(format!(
            "the saved term is {saved}. A lower one would let the node vote again where it has \
             voted"
        ));
    }
    if term == saved {
        return Err(format!(
            "the node has voted in term {term} already. Take a higher one"
        ));
    }
    if term > LAST_TERM {
        return Err(format!(
            "{LAST_TERM} is the last term a node can be raised to, so that elections can follow"
        ));
    }
    // The node saves the term of a leader before it takes an entry from it. If
    // it did not, its vote in that term is not known.
    let highest = state.highest_term;
    if term <= highest {
        return Err(format!(
            "there is an entry of term {highest} in the directory. Take a higher term"
        ));
    }
    let clock = u64::try_from(clock).unwrap_or(0);
    if term > clock && !raise.above_the_clock {
        return Err(format!(
            "term {term} is above {clock}, the milliseconds since 1970. Voters with terms below \
             that do not follow it, and it cannot be taken back. Compare it with the terms of all \
             voters, and confirm it if one of them is up there"
        ));
    }
    Ok(())
}

/// Lock the directory, and leave no new file in it.
async fn lock(env: &Env, data_dir: &Path) -> Result<std::fs::File, RaiseTermError> {
    if !data_dir.is_absolute() {
        return Err(refused(format!(
            "{} is not a whole path. Give the directory with its whole path: the command for the \
             raise has it too, and can be run from another place",
            data_dir.display()
        )));
    }
    let there = |path: &Path| {
        env.storage
            .exists(path)
            .map_err(|error| refused(format!("cannot read {}: {error}", path.display())))
    };
    let vote = data_dir.join(HARD_STATE_FILE_NAME);
    if !there(&vote)? {
        let others = env.storage.read_dir(data_dir).unwrap_or_default();
        let node = others.iter().any(|entry| {
            let name = entry.path.file_name().unwrap_or_default();
            name.to_string_lossy().starts_with("meta.")
                || entry.path.extension().is_some_and(|end| end == "vmlog")
                || entry.path.extension().is_some_and(|end| end == "vmsnap")
        });
        return Err(if node {
            no_file(format!(
                "{} is not there, and other files of the node are: its vote is lost. Never start \
                 this voter again under its id: it would vote again in terms where it has voted",
                vote.display()
            ))
        } else {
            refused(format!(
                "{} is not there, so {} is not the directory of a metadata node that has voted",
                vote.display(),
                data_dir.display()
            ))
        });
    }
    let lock = data_dir.join(METADATA.file_name);
    if !there(&lock)? {
        return Err(refused(format!(
            "{} is not there. No node of v0.12.17 or newer has run here and could lock the \
             directory, so this command cannot tell whether a node runs. Start this voter with \
             v0.12.17 or newer, look for a warning that it cannot lock, and stop it",
            lock.display()
        )));
    }
    let owner = |path: &Path| {
        owner_of(path).map_err(|error| refused(format!("cannot read {}: {error}", path.display())))
    };
    one_owner(data_dir, owner(&vote)?, owner(&lock)?).map_err(refused)?;
    let file = METADATA.take(data_dir).await.map_err(refused)?;
    file.ok_or_else(|| {
        refused(format!(
            "{} cannot be locked, so this command cannot tell whether a node runs on it",
            data_dir.display()
        ))
    })
}

/// The user that a file belongs to.
#[cfg(unix)]
fn owner_of(path: &Path) -> io::Result<u32> {
    use std::os::unix::fs::MetadataExt;
    Ok(std::fs::metadata(path)?.uid())
}

#[cfg(not(unix))]
fn owner_of(_: &Path) -> io::Result<u32> {
    Ok(0)
}

/// The node writes its vote as its own user. If the lock file belongs to another
/// one, the node can fail to note its starts there.
fn one_owner(data_dir: &Path, vote: u32, lock: u32) -> Result<(), String> {
    if vote == lock {
        return Ok(());
    }
    let (dir, file) = (data_dir.display(), METADATA.file_name);
    Err(format!(
        "{file} belongs to user {lock}, and {HARD_STATE_FILE_NAME} to user {vote}. The node may \
         not be able to note its starts in {file} then, and this command could not tell that it \
         ran. Look at the owners with `ls -ln {dir}`, and at the user that the node runs as. Give \
         every file in {dir} to that user. Then start this voter once, look in its log for a \
         warning that it cannot note this start, stop it, and write the files of all voters again"
    ))
}

fn read(env: &Env, node: StoppedNode<'_>) -> Result<SavedState, RaiseTermError> {
    let state = read_all(env, node)?;
    if !state.voters.contains(&node.node_id) && !state.learners.contains(&node.node_id) {
        return Err(refused(format!(
            "node {} is not in the group of this directory. It has the voters {:?} and the \
             learners {:?}",
            node.node_id, state.voters, state.learners
        )));
    }
    Ok(state)
}

/// Open the directory as a node that starts does, and work out the state after
/// the entries in the log. The last ones are not all committed. That is no
/// matter: a state here is only compared, and only where the entries are the same.
///
/// The state is worked out from as far back as the log goes, not from the newest
/// snapshot. So a voter that was behind the others' snapshots still shares a
/// state with them. And where a snapshot ends, the state in it has to be the one
/// that the log gives. If it is not, the snapshot is of a leader that did not
/// have what this node had.
fn read_all(env: &Env, node: StoppedNode<'_>) -> Result<SavedState, RaiseTermError> {
    let env = Env {
        storage: Arc::new(ReadOnly(Arc::clone(&env.storage))),
        ..env.clone()
    };
    let storage = MetaStorage::open_in(&env, node.data_dir, node.cluster_id)?;
    let log = storage.log();
    let published = storage.snapshots().published();
    let end_of = |meta: &SnapshotMeta| End {
        term: meta.last_term,
        index: meta.last_index,
    };
    let last = log.last_index().unwrap_or(0).min(u64::MAX - 1);
    let first = log.first_index();
    for pair in published.windows(2) {
        let (one, other) = (end_of(&pair[0]), end_of(&pair[1]));
        if one.index == other.index {
            return Err(replaced(format!(
                "one snapshot ends with entry {} of term {}, and another with that entry of term {}",
                one.index, one.term, other.term
            )));
        }
    }
    for end in published.iter().map(end_of) {
        // What is not committed is cut from the log before an install.
        if first.is_some_and(|first| first <= end.index) && end.index <= last {
            let term = term_at(log, end.index)?;
            if term != end.term {
                return Err(replaced(format!(
                    "the log has entry {} of term {term}, and a snapshot ends with it in term {}",
                    end.index, end.term
                )));
            }
        }
    }
    let snapshot_end = published.last().map(end_of);
    let covered = snapshot_end.map_or(0, |end| end.index);
    let shown_from = first_shown(log, snapshot_end);
    // Before the state for the replay is there: each of these is as large.
    let mut snapshots = Vec::with_capacity(published.len());
    for meta in published {
        let (state, membership) = in_snapshot(&storage, meta)?;
        snapshots.push(digest_of_state(end_of(meta), &state, &membership)?);
    }
    let ends_at = |index: u64| snapshots.iter().find(|end| end.index == index);
    let base = replay_from(published, first, last);
    let (mut state, mut membership) = match base {
        Some(meta) => in_snapshot(&storage, meta)?,
        None => (MetaStateMachine::new(), MetaMembership::default()),
    };
    let from = base.map_or(0, |meta| meta.last_index);
    let (mut entries, mut states) = (Vec::new(), Vec::new());
    states.extend(base.and_then(|meta| ends_at(meta.last_index)).cloned());
    let mut said = Instant::now();
    // The state is known up to an entry that only a newer release can apply.
    let mut state_known = true;
    let mut next = shown_from.min(from.saturating_add(1));
    while next <= last {
        let through = last.min(next.saturating_add(AT_ONCE - 1));
        for entry in &log.read_range(next, through + 1)? {
            let at = End {
                term: entry.term,
                index: entry.index,
            };
            if entry.index >= shown_from {
                let frame = entry.encode_frame().map_err(unusable)?;
                entries.push(saved_entry(at, blake3::hash(&frame)));
            }
            if entry.index <= from {
                continue;
            }
            // Below the end of the snapshot the voters have applied it, whatever
            // came of it.
            let newer = entry.index > covered
                && first_raise_above(std::slice::from_ref(entry), SUPPORTED_FEATURE_LEVEL)
                    .is_some();
            match &entry.payload {
                MetaLogPayload::Membership(changed) => membership = changed.clone(),
                MetaLogPayload::Normal(command) if state_known && !newer => {
                    state.apply(entry.index, command);
                }
                MetaLogPayload::Normal(_) => state_known = false,
                MetaLogPayload::Blank => {}
            }
            if said.elapsed() >= SAY_EVERY {
                said = Instant::now();
                crate::stderr_line!("reading the log: entry {} of {last}", at.index);
            }
            let snapshot = ends_at(at.index);
            let taken = snapshot.is_some()
                || takes_digest(at.index, last)
                    // One before that is compared with nothing.
                    && at.index.saturating_add(1) >= shown_from;
            if !state_known || !taken {
                continue;
            }
            let digest = digest_of_state(at, &state, &membership)?;
            if snapshot.is_some_and(|end| *end != digest) {
                return Err(no_file(format!(
                    "the entries in the log through {} give another state than the snapshot that \
                     ends there. Either a snapshot of another node took the place of entries that \
                     this node had, and an entry that a client was told of can be gone. Or an \
                     older release applied one of the entries differently than this one does. This \
                     command cannot tell which",
                    at.index
                )));
            }
            states.push(digest);
        }
        next = through + 1;
    }
    let applied = applied_end(&storage, snapshot_end)?;
    let last_term = match last {
        0 => 0,
        last => term_at(log, last)?,
    };
    let vote = *storage.hard_state();
    let vote_saved_ns = directory_lock::changed_ns(&node.data_dir.join(HARD_STATE_FILE_NAME))
        .map_err(|error| unusable(format!("{HARD_STATE_FILE_NAME}: {error}")))?;
    let outgoing = membership.joint_outgoing.iter().flatten();
    Ok(SavedState {
        node_id: node.node_id,
        cluster_id: node.cluster_id,
        data_dir: node.data_dir.display().to_string(),
        read_at_ms: env.clock.now_millis(),
        raised_at_ms: (vote.term > 0 && vote == HardState::unvoted(vote.term))
            .then(|| i64::try_from(vote_saved_ns / 1_000_000).unwrap_or(i64::MAX)),
        last_start_ns: directory_lock::last_start(node.data_dir)
            .map_err(|error| unusable(format!("{}: {error}", METADATA.file_name)))?,
        vote_saved_ns,
        vote,
        snapshot_end,
        applied,
        highest_term: last_term.max(snapshot_end.map_or(0, |end| end.term)),
        voters: membership
            .voters
            .iter()
            .chain(outgoing)
            .map(|id| id.0)
            .collect(),
        learners: membership.learners.iter().map(|(id, _)| id.0).collect(),
        voters_change: membership.joint_outgoing.is_some(),
        entries,
        states,
        snapshots,
    })
}

fn unusable(error: impl std::fmt::Display) -> MetaStoreError {
    MetaStoreError::InvalidConfig(error.to_string())
}

fn saved_entry(at: End, digest: blake3::Hash) -> SavedEntry {
    SavedEntry {
        term: at.term,
        index: at.index,
        digest: short(digest),
    }
}

/// The membership is not in the state machine, and two voters can differ in it.
fn digest_of_state(
    at: End,
    state: &MetaStateMachine,
    membership: &MetaMembership,
) -> MetaStoreResult<SavedEntry> {
    let mut hash = blake3::Hasher::new();
    let membership = membership.encode().map_err(unusable)?;
    hash.update(&(membership.len() as u64).to_le_bytes());
    hash.update(&membership);
    hash.update(&state.encode_snapshot().map_err(unusable)?);
    Ok(saved_entry(at, hash.finalize()))
}

fn term_at(log: &MetaLog, index: u64) -> MetaStoreResult<u64> {
    let read = log.read_range(index, index.saturating_add(1))?;
    read.first()
        .map(|entry| entry.term)
        .ok_or_else(|| unusable(format!("the log has no entry {index}")))
}

/// The first entry of the log that counts. After a snapshot from the leader took
/// the place of the log, older entries can still be in the files: then the log
/// ends before the snapshot does.
fn first_shown(log: &MetaLog, snapshot_end: Option<End>) -> u64 {
    let (Some(first), Some(last)) = (log.first_index(), log.last_index()) else {
        return 1;
    };
    let first = match snapshot_end {
        Some(end) if end.index > last => end.index.saturating_add(1),
        _ => first,
    };
    first.max(last.saturating_sub(MAX_SHOWN - 1))
}

/// The oldest snapshot from which the log goes on without a gap to the end of
/// the newest one. `None` is the beginning, before the first entry.
fn replay_from(published: &[SnapshotMeta], first: Option<u64>, last: u64) -> Option<&SnapshotMeta> {
    let newest = published.last()?;
    let Some(first) = first.filter(|_| newest.last_index <= last) else {
        return Some(newest);
    };
    if first == 1 {
        return None;
    }
    let mut oldest_first = published.iter();
    oldest_first
        .find(|meta| first <= meta.last_index.saturating_add(1))
        .or(Some(newest))
}

fn in_snapshot(
    storage: &MetaStorage,
    meta: &SnapshotMeta,
) -> MetaStoreResult<(MetaStateMachine, MetaMembership)> {
    let state = MetaStateMachine::decode_snapshot(&storage.snapshots().read(meta)?);
    Ok((state.map_err(unusable)?, meta.membership.clone()))
}

/// What the node has applied, which has to be in the snapshot or in the log.
fn applied_end(storage: &MetaStorage, snapshot_end: Option<End>) -> MetaStoreResult<End> {
    let Some(applied) = storage.applied_frontier() else {
        return Err(unusable(
            "the file meta.applied is not there, so it is not known what the node has applied",
        ));
    };
    if let Some(end) = snapshot_end.filter(|end| end.index >= applied.index) {
        return Ok(end);
    }
    let (term, index) = (applied.term, applied.index);
    if index > 0 {
        let last = storage.log().last_index().unwrap_or(0);
        if index > last || term_at(storage.log(), index)? != term {
            return Err(unusable(format!(
                "the node has applied entry {index} of term {term}, and its log does not have it"
            )));
        }
    }
    Ok(End { term, index })
}

/// A disk that is read and not written. An open ends a torn log and writes its
/// tail again. Here that goes to a copy in memory, and a file it would delete
/// stays.
struct ReadOnly(Arc<dyn Storage>);

fn read_only() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "the directory is only read here",
    )
}

impl Storage for ReadOnly {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        match mode {
            OpenMode::Read => self.0.open(path, mode),
            OpenMode::ReadWrite => Ok(Box::new(Copied(Cursor::new(self.0.read(path)?)))),
            OpenMode::CreateNew | OpenMode::CreateNewPrivate | OpenMode::CreateAppend => {
                Err(read_only())
            }
        }
    }
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.0.read(path)
    }
    fn rename(&self, _: &Path, _: &Path) -> io::Result<()> {
        Err(read_only())
    }
    fn remove_file(&self, _: &Path) -> io::Result<()> {
        Ok(())
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.0.exists(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        self.0.read_dir(path)
    }
    fn sync_dir(&self, _: &Path) -> io::Result<()> {
        Ok(())
    }
}

struct Copied(Cursor<Vec<u8>>);

impl Read for Copied {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.0.read(buffer)
    }
}

impl Write for Copied {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.0.write(buffer)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for Copied {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.0.seek(position)
    }
}

impl StorageFile for Copied {
    fn sync_data(&mut self) -> io::Result<()> {
        Ok(())
    }
    fn set_len(&mut self, len: u64) -> io::Result<()> {
        let len = usize::try_from(len).map_err(io::Error::other)?;
        self.0.get_mut().resize(len, 0);
        Ok(())
    }
    fn len(&self) -> io::Result<u64> {
        Ok(self.0.get_ref().len() as u64)
    }
}

/// A disk on which a file that takes the place of another one gets its owner and
/// its mode first. The command can run as root, and the node has to read the
/// file.
struct KeepsOwner(Arc<dyn Storage>);

impl Storage for KeepsOwner {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        self.0.open(path, mode)
    }
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.0.read(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let file = std::fs::File::open(from)?;
        give_owner_of(to, &file)?;
        file.sync_all()?;
        self.0.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.0.remove_file(path)
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.0.exists(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        self.0.read_dir(path)
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.0.sync_dir(path)
    }
}

/// Give `file` the owner, the group and the mode of the file at `model`. One
/// that has them is left alone: the node's own user may not set an owner.
#[cfg(unix)]
fn give_owner_of(model: &Path, file: &std::fs::File) -> io::Result<()> {
    use std::os::unix::fs::{fchown, MetadataExt};
    let (model, now) = (std::fs::metadata(model)?, file.metadata()?);
    if (model.uid(), model.gid()) != (now.uid(), now.gid()) {
        fchown(file, Some(model.uid()), Some(model.gid()))?;
    }
    // After the owner: a change of the owner can clear bits of the mode.
    if model.mode() != file.metadata()?.mode() {
        file.set_permissions(model.permissions())?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn give_owner_of(_model: &Path, _file: &std::fs::File) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keys::MetaNodeId;
    use crate::storage::log::MetaLogEntry;
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use vtop_log::sim::{FaultPlan, SimStorage};

    const CLUSTER: Uuid = Uuid::from_u128(0x7e12);
    const LOCK: &str = METADATA.file_name;

    /// The directory of stopped voter 1: its vote in term 5 for node 2, and
    /// entries of term 4 in a snapshot and in the log.
    fn voter() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let mut storage = MetaStorage::open_in(&Env::real(), dir.path(), CLUSTER).unwrap();
        let mut entries: Vec<_> = (1..=9).map(|index| blank(4, index)).collect();
        entries[0].payload = MetaLogPayload::Membership(MetaMembership {
            voters: vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3)],
            learners: Vec::new(),
            joint_outgoing: None,
        });
        storage.append(&entries).unwrap();
        storage.ensure_raft_applied_frontier().unwrap();
        storage.apply_through(6).unwrap();
        storage.write_snapshot().unwrap();
        storage.save_hard_state(saved()).unwrap();
        // As a node leaves it that has run here.
        std::fs::write(dir.path().join(LOCK), "").unwrap();
        dir
    }

    fn blank(term: u64, index: u64) -> MetaLogEntry {
        MetaLogEntry {
            term,
            index,
            payload: MetaLogPayload::Blank,
        }
    }

    fn saved() -> HardState {
        HardState {
            term: 5,
            voted_for: Some(MetaNodeId(2)),
            vote_committed: true,
        }
    }

    fn node(data_dir: &Path) -> StoppedNode<'_> {
        StoppedNode {
            data_dir,
            cluster_id: CLUSTER,
            node_id: 1,
        }
    }

    fn to(term: u64) -> TermRaise<'static> {
        TermRaise {
            term,
            state_id: "",
            confirmed: true,
            above_the_clock: true,
        }
    }

    /// Every file with what is in it.
    fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return BTreeMap::new();
        };
        entries
            .map(|entry| entry.unwrap().path())
            .map(|path| (path.clone(), std::fs::read(&path).unwrap()))
            .collect()
    }

    fn vote_in(dir: &Path) -> HardState {
        let path = dir.join(HARD_STATE_FILE_NAME);
        *HardStateFile::open_in(&Env::real(), path).unwrap().state()
    }

    async fn shown(dir: &Path) -> SavedState {
        read_stopped_node(&Env::real(), node(dir)).await.unwrap()
    }

    /// With the state as it is now.
    async fn raise(dir: &Path, raise: TermRaise<'_>) -> Result<Raised, RaiseTermError> {
        let state_id = shown(dir).await.id();
        let raise = TermRaise {
            state_id: &state_id,
            ..raise
        };
        raise_saved_term(&Env::real(), node(dir), raise)
            .await
            .map(|(_, raised)| raised)
    }

    /// Refused, with every file as it was. Returns the reason.
    async fn refusal(node: StoppedNode<'_>, raise: TermRaise<'_>) -> String {
        let before = files(node.data_dir);
        let read = read_stopped_node(&Env::real(), node).await;
        let state_id = read.map_or_else(|_| String::new(), |state| state.id());
        let raise = TermRaise {
            state_id: &state_id,
            ..raise
        };
        let answer = raise_saved_term(&Env::real(), node, raise).await;
        assert_eq!(files(node.data_dir), before, "{answer:?}");
        match answer {
            Err(RaiseTermError::Refused(why)) => why,
            other => panic!("not refused: {other:?}"),
        }
    }

    /// The log ends in an append that a crash broke off. The next start of the
    /// node cuts it, and not this command.
    #[tokio::test]
    async fn a_raise_changes_the_saved_vote_and_nothing_else() {
        let dir = voter();
        let dir = dir.path();
        let log = files(dir)
            .into_keys()
            .find(|path| path.extension().is_some_and(|end| end == "vmlog"))
            .unwrap();
        let whole = std::fs::read(&log).unwrap();
        std::fs::write(&log, &whole[..whole.len() - 3]).unwrap();
        let mut before = files(dir);

        let state = shown(dir).await;
        assert_eq!(state.vote, saved());
        let end = |index| End { term: 4, index };
        assert_eq!(state.snapshot_end, Some(end(6)));
        assert_eq!(state.applied, end(6));
        assert_eq!(state.last_entry(), Some(end(8)), "the ninth is cut off");
        assert_eq!(state.highest_term, 4);
        assert_eq!(state.raised_at_ms, None);
        assert_eq!(state.voters, BTreeSet::from([1, 2, 3]));
        let plan = TermRaise {
            confirmed: false,
            ..to(9)
        };
        assert_eq!(raise(dir, plan).await.unwrap(), Raised::NotConfirmed);
        assert_eq!(files(dir), before, "nothing is written until then");

        assert_eq!(raise(dir, to(9)).await.unwrap(), Raised::Done);
        let raised = vote_in(dir);
        assert_eq!(
            (raised.term, raised.voted_for, raised.vote_committed),
            (9, None, false)
        );
        let mut after = files(dir);
        // The same again, for one who does not know how the first run ended.
        assert_eq!(raise(dir, to(9)).await.unwrap(), Raised::NothingToDo);
        assert_eq!(files(dir), after);
        for files in [&mut before, &mut after] {
            files.remove(&dir.join(HARD_STATE_FILE_NAME));
        }
        assert_eq!(after, before);
        MetaStorage::open_in(&Env::real(), dir, CLUSTER).expect("a node starts with it");
    }

    #[tokio::test]
    async fn a_term_that_forgets_a_vote_or_leaves_no_room_is_refused() {
        let dir = voter();
        let node = node(dir.path());
        for (term, reason) in [
            (0, "the saved term is 5"),
            (4, "the saved term is 5"),
            (5, "has voted in term 5"),
            (LAST_TERM + 1, "the last term"),
            (u64::MAX, "the last term"),
        ] {
            let why = refusal(node, to(term)).await;
            assert!(why.contains(reason), "term {term}: {why}");
        }
        let above = TermRaise {
            above_the_clock: false,
            ..to(1 << 50)
        };
        assert!(refusal(node, above).await.contains("since 1970"));
        raise(dir.path(), to(1 << 50)).await.unwrap();
        raise(dir.path(), to(LAST_TERM)).await.unwrap();
    }

    /// A log takes no entry of a lower term than its last one, and in the term of
    /// that one the vote of the node is not known.
    #[tokio::test]
    async fn a_term_not_above_the_newest_entry_is_refused() {
        let dir = voter();
        let mut storage = MetaStorage::open_in(&Env::real(), dir.path(), CLUSTER).unwrap();
        storage.append(&[blank(80, 10)]).unwrap();
        drop(storage);
        for term in [79, 80] {
            let why = refusal(node(dir.path()), to(term)).await;
            assert!(why.contains("an entry of term 80"), "{why}");
        }
        raise(dir.path(), to(81)).await.unwrap();
    }

    #[tokio::test]
    async fn a_directory_that_is_not_whole_or_not_the_one_named_is_refused() {
        let dir = voter();
        let own = node(dir.path());
        let other_cluster = StoppedNode {
            cluster_id: Uuid::from_u128(1),
            ..own
        };
        assert!(refusal(other_cluster, to(9)).await.contains("cluster"));
        let other_node = StoppedNode { node_id: 4, ..own };
        let why = refusal(other_node, to(9)).await;
        assert!(why.contains("node 4 is not in the group"), "{why}");

        for (path, whole) in files(dir.path()) {
            if path.ends_with(LOCK) {
                continue; // nothing is in it
            }
            let mut damaged = whole.clone();
            damaged[whole.len() / 2] ^= 1;
            std::fs::write(&path, &damaged).unwrap();
            refusal(own, to(9)).await;
            std::fs::write(&path, &whole).unwrap();
        }
        raise(dir.path(), to(9)).await.unwrap();
    }

    #[tokio::test]
    async fn a_directory_without_a_saved_vote_is_refused_and_gets_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let why = refusal(node(dir.path()), to(9)).await;
        assert!(
            why.contains("not the directory of a metadata node"),
            "{why}"
        );
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        refusal(node(&dir.path().join("not there")), to(9)).await;
        let why = refusal(node(Path::new("meta")), to(9)).await;
        assert!(why.contains("not a whole path"), "{why}");
    }

    /// A log or a snapshot beside it says that the node has voted.
    #[tokio::test]
    async fn a_voter_whose_vote_is_lost_has_no_file() {
        let dir = voter();
        std::fs::remove_file(dir.path().join(HARD_STATE_FILE_NAME)).unwrap();
        let why = refusal(node(dir.path()), to(9)).await;
        assert!(why.contains("its vote is lost"), "{why}");
        assert!(why.contains("No file can be written"), "{why}");
    }

    /// Without the lock file no node that takes the lock has run here. The
    /// command does not make one: it only reads until a raise is confirmed.
    #[tokio::test]
    async fn a_directory_without_the_lock_file_is_refused() {
        let dir = voter();
        std::fs::remove_file(dir.path().join(LOCK)).unwrap();
        let why = refusal(node(dir.path()), to(9)).await;
        assert!(why.contains("v0.12.17 or newer"), "{why}");
    }

    /// A node that lost entries it has applied, or the record of what it has
    /// applied, cannot be compared.
    #[tokio::test]
    async fn a_directory_without_what_was_applied_is_refused() {
        let dir = voter();
        let mut storage = MetaStorage::open_in(&Env::real(), dir.path(), CLUSTER).unwrap();
        storage.apply_through(9).unwrap();
        drop(storage);
        assert_eq!(shown(dir.path()).await.applied, End { term: 4, index: 9 });
        let log = files(dir.path())
            .into_keys()
            .find(|path| path.extension().is_some_and(|end| end == "vmlog"))
            .unwrap();
        let whole = std::fs::read(&log).unwrap();
        std::fs::write(&log, &whole[..whole.len() - 3]).unwrap();
        let why = refusal(node(dir.path()), to(9)).await;
        assert!(why.contains("has applied entry 9"), "{why}");
        std::fs::write(&log, &whole).unwrap();
        std::fs::remove_file(dir.path().join("meta.applied")).unwrap();
        let why = refusal(node(dir.path()), to(9)).await;
        assert!(why.contains("meta.applied is not there"), "{why}");
    }

    /// The voters are compared, and then one of them runs again. What was
    /// compared is not what it has.
    #[tokio::test]
    async fn a_raise_after_the_directory_changed_is_refused() {
        let dir = voter();
        let compared = shown(dir.path()).await.id();
        assert_eq!(shown(dir.path()).await.id(), compared, "it was only read");
        let mut storage = MetaStorage::open_in(&Env::real(), dir.path(), CLUSTER).unwrap();
        storage.append(&[blank(5, 10)]).unwrap();
        drop(storage);
        let before = files(dir.path());
        let raise = TermRaise {
            state_id: &compared,
            ..to(9)
        };
        let answer = raise_saved_term(&Env::real(), node(dir.path()), raise).await;
        assert!(
            matches!(&answer, Err(RaiseTermError::Refused(why)) if why.contains("not as it was")),
            "{answer:?}"
        );
        assert_eq!(files(dir.path()), before);
    }

    /// The vote is all that changed since the comparison: the node gave it to a
    /// candidate of a later term, or saved the same one again.
    #[tokio::test]
    async fn a_raise_after_another_vote_was_saved_is_refused() {
        let later = HardState {
            term: 6,
            voted_for: Some(MetaNodeId(3)),
            vote_committed: false,
        };
        for vote in [later, saved()] {
            let dir = voter();
            let dir = dir.path();
            let path = dir.join(HARD_STATE_FILE_NAME);
            // The file is from another moment than the one written below.
            let file = std::fs::File::options().write(true).open(&path).unwrap();
            let an_hour_ago = std::time::SystemTime::now() - Duration::from_secs(3_600);
            file.set_modified(an_hour_ago).unwrap();
            drop(file);
            let compared = shown(dir).await;
            let state_id = compared.id();
            let mut storage = HardStateFile::open_in(&Env::real(), path).unwrap();
            storage.save(vote).unwrap();
            drop(storage);
            let now = shown(dir).await;
            assert_eq!(now.vote, vote);
            assert_eq!(now.id_without_vote(), compared.id_without_vote());

            let before = files(dir);
            let raise = TermRaise {
                state_id: &state_id,
                ..to(9)
            };
            let answer = raise_saved_term(&Env::real(), node(dir), raise).await;
            assert!(
                matches!(&answer, Err(RaiseTermError::Refused(why)) if why.contains("not as it was")),
                "{vote:?}: {answer:?}"
            );
            assert_eq!(files(dir), before);
        }
    }

    /// Each part of the saved vote is in the state id.
    #[tokio::test]
    async fn the_state_id_has_all_of_the_vote() {
        let state = shown(voter().path()).await;
        let mut seen = vec![state.id()];
        let HardState {
            term, voted_for, ..
        } = state.vote;
        for (part, vote, vote_saved_ns) in [
            ("its time", state.vote, state.vote_saved_ns + 1),
            (
                "its term",
                HardState {
                    term: term + 1,
                    ..state.vote
                },
                state.vote_saved_ns,
            ),
            (
                "its node",
                HardState {
                    voted_for: voted_for.map(|id| MetaNodeId(id.0 + 1)),
                    ..state.vote
                },
                state.vote_saved_ns,
            ),
            (
                "that it has no node",
                HardState {
                    voted_for: None,
                    ..state.vote
                },
                state.vote_saved_ns,
            ),
            (
                "that it is committed",
                HardState {
                    vote_committed: false,
                    ..state.vote
                },
                state.vote_saved_ns,
            ),
        ] {
            let other = SavedState {
                vote,
                vote_saved_ns,
                ..state.clone()
            };
            assert!(!seen.contains(&other.id()), "{part} is not in the id");
            seen.push(other.id());
        }
    }

    /// The vote that a raise leaves is also that of a node that ran and heard of a
    /// raised one. It is no sign that this directory is the one compared.
    #[tokio::test]
    async fn nothing_is_to_do_only_on_the_directory_that_was_compared() {
        let env = Env::real();
        let dir = voter();
        let dir = dir.path();
        let compared = shown(dir).await.id();
        let same = TermRaise {
            state_id: &compared,
            ..to(9)
        };
        for expected in [Raised::Done, Raised::NothingToDo, Raised::NothingToDo] {
            let (_, raised) = raise_saved_term(&env, node(dir), same).await.unwrap();
            assert_eq!(raised, expected);
        }
        let lock = METADATA.take(dir).await.unwrap().unwrap();
        directory_lock::mark_start(&lock);
        drop(lock);
        let answer = raise_saved_term(&env, node(dir), same).await;
        assert!(
            matches!(&answer, Err(RaiseTermError::Refused(why)) if why.contains("started since")),
            "{answer:?}"
        );

        // This one was never raised. It took an entry, and then the term.
        let dir = voter();
        let dir = dir.path();
        let compared = shown(dir).await.id();
        let same = TermRaise {
            state_id: &compared,
            ..to(9)
        };
        let mut storage = MetaStorage::open_in(&env, dir, CLUSTER).unwrap();
        storage.append(&[blank(5, 10)]).unwrap();
        storage.save_hard_state(HardState::unvoted(9)).unwrap();
        drop(storage);
        let answer = raise_saved_term(&env, node(dir), same).await;
        assert!(
            matches!(&answer, Err(RaiseTermError::Refused(why)) if why.contains("not as it was")),
            "{answer:?}"
        );
    }

    /// A voter that is left out is not raised. The check sees all the same that it
    /// ran after its file was written, and changes nothing.
    #[tokio::test]
    async fn a_check_shows_whether_the_directory_is_as_it_was_compared() {
        let env = Env::real();
        let dir = voter();
        let dir = dir.path();
        let compared = shown(dir).await;
        let before = files(dir);
        let checked = check_stopped_node(&env, node(dir), &compared.id()).await;
        assert_eq!(checked.unwrap().id(), compared.id());

        let lock = METADATA.take(dir).await.unwrap().unwrap();
        directory_lock::mark_start(&lock);
        drop(lock);
        let checked = check_stopped_node(&env, node(dir), &compared.id()).await;
        assert!(
            matches!(&checked, Err(RaiseTermError::Refused(why)) if why.contains("started since")),
            "{checked:?}"
        );
        assert_eq!(files(dir), before);
    }

    /// A disk on which no directory can be synced.
    struct NoSync(Arc<dyn Storage>);

    impl Storage for NoSync {
        fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
            self.0.open(path, mode)
        }
        fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
            self.0.read(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
            self.0.rename(from, to)
        }
        fn remove_file(&self, path: &Path) -> io::Result<()> {
            self.0.remove_file(path)
        }
        fn exists(&self, path: &Path) -> io::Result<bool> {
            self.0.exists(path)
        }
        fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
            self.0.read_dir(path)
        }
        fn sync_dir(&self, _: &Path) -> io::Result<()> {
            Err(io::Error::other("not synced"))
        }
    }

    /// The new vote has its name, and a loss of power can still take it back. A
    /// second run says that there is nothing to do only when that is over.
    #[tokio::test]
    async fn a_second_run_syncs_what_the_first_one_did_not() {
        let dir = voter();
        let dir = dir.path();
        let env = Env::real();
        let no_sync = Env {
            storage: Arc::new(NoSync(Arc::clone(&env.storage))),
            ..env.clone()
        };
        let compared = shown(dir).await.id();
        let same = TermRaise {
            state_id: &compared,
            ..to(9)
        };
        for run in ["first", "second"] {
            let answer = raise_saved_term(&no_sync, node(dir), same).await;
            assert!(
                matches!(&answer, Err(RaiseTermError::NotSaved(_))),
                "{run}: {answer:?}"
            );
            assert_eq!(vote_in(dir), HardState::unvoted(9), "{run}");
        }
        let (_, raised) = raise_saved_term(&env, node(dir), same).await.unwrap();
        assert_eq!(raised, Raised::NothingToDo);
    }

    /// Two voters with the same entries have the same state after each of them,
    /// whatever their snapshots cover.
    #[tokio::test]
    async fn the_state_is_the_same_whatever_the_snapshot_covers() {
        let (one, other) = (voter(), voter());
        let mut storage = MetaStorage::open_in(&Env::real(), other.path(), CLUSTER).unwrap();
        storage.apply_through(8).unwrap();
        storage.write_snapshot().unwrap();
        drop(storage);
        let (one, other) = (shown(one.path()).await, shown(other.path()).await);
        let at = |state: &SavedState| state.states.iter().map(|s| s.index).collect::<Vec<_>>();
        // The log of both goes back to the first entry.
        assert_eq!(at(&one), [1, 2, 3, 4, 5, 6, 7, 8, 9]);
        assert_eq!(one.states, other.states);
    }

    /// The states are shown from the first entry on, from the older snapshot on,
    /// or from the newest one on, as far back as the log goes.
    #[tokio::test]
    async fn the_states_begin_as_far_back_as_the_log_goes() {
        let dir = voter();
        // Small files, so that a purge can delete some.
        let config = crate::storage::MetaStorageConfig {
            log: crate::storage::log::MetaLogConfig {
                max_chunk_bytes: 256,
            },
        };
        let mut storage =
            MetaStorage::open_with(&Env::real(), dir.path(), CLUSTER, config).unwrap();
        let more: Vec<_> = (10..=40).map(|index| blank(4, index)).collect();
        storage.append(&more).unwrap();
        for covered in [20, 30] {
            storage.apply_through(covered).unwrap();
            storage.write_snapshot().unwrap();
        }
        for (purged, from) in [(0, 1), (15, 20), (28, 30)] {
            storage.purge_upto(purged).unwrap();
            assert!(purged == 0 || storage.log().first_index() > Some(1));
            let state = shown(dir.path()).await;
            assert_eq!(state.states[0].index, from, "purged through {purged}");
            assert_eq!(state.states.last().unwrap().index, 40);
        }
    }

    /// The digests of a long log are few. Voters whose logs begin and end at other
    /// entries still have one after the same entry.
    #[tokio::test]
    async fn voters_with_other_ends_of_the_log_share_a_state() {
        let config = crate::storage::MetaStorageConfig {
            log: crate::storage::log::MetaLogConfig {
                max_chunk_bytes: 16 * 1024,
            },
        };
        let mut saved = Vec::new();
        // The end of the log, the snapshots, and up to where the log is purged.
        for (node_id, last, covered, purged) in [
            (1, 12_000, [2_900, 11_000], 0),
            (2, 12_000, [2_900, 11_000], 2_890),
            (3, 6_001, [500, 5_500], 0),
        ] {
            let dir = voter();
            let mut storage =
                MetaStorage::open_with(&Env::real(), dir.path(), CLUSTER, config).unwrap();
            let more: Vec<_> = (10..=last).map(|index| blank(4, index)).collect();
            storage.append(&more).unwrap();
            for covered in covered {
                storage.apply_through(covered).unwrap();
                storage.write_snapshot().unwrap();
            }
            storage.purge_upto(purged).unwrap();
            drop(storage);
            let node = StoppedNode {
                node_id,
                ..node(dir.path())
            };
            let mut state = read_stopped_node(&Env::real(), node).await.unwrap();
            assert!(state.states.len() < 700, "{}", state.states.len());
            // The next directory is made after this file, and that looks like a
            // start.
            state.read_at_ms += 3_600_000;
            saved.push(state);
        }
        let begins = saved[1].entries[0].index;
        assert!((1_000..=2_891).contains(&begins), "{begins}");
        assert_eq!(saved[1].states[0].index, 2_900);
        let answer = crate::raft::compare_voters::compare(&saved).unwrap();
        assert_eq!(answer.voters, [1, 2]);
        assert_eq!(answer.left_out.len(), 1, "{:?}", answer.left_out);
    }

    /// A digest of a state of some hundred MiB takes about a second or more.
    #[test]
    fn the_most_entries_shown_have_less_than_800_digests() {
        for last in [MAX_SHOWN, MAX_SHOWN + 77, 1 << 40] {
            let shown = last - (MAX_SHOWN - 1)..=last;
            let taken = shown.filter(|index| takes_digest(*index, last)).count();
            assert!((700..800).contains(&taken), "{taken} of {last}");
        }
    }

    /// The node had applied entries, and then a snapshot of a leader that never
    /// had them came. Three things show it. Without them there is a file.
    #[tokio::test]
    async fn a_snapshot_over_what_the_node_had_is_refused() {
        let install = |dir: &Path, term, index, state: &MetaStateMachine| {
            let mut storage = MetaStorage::open_in(&Env::real(), dir, CLUSTER).unwrap();
            storage.apply_through(9).unwrap();
            let membership = storage.membership().clone();
            drop(storage);
            crate::storage::snapshot::MetaSnapshots::open_in(&Env::real(), dir, CLUSTER)
                .unwrap()
                .write(
                    index,
                    term,
                    membership,
                    "another node's",
                    &state.encode_snapshot().unwrap(),
                    None,
                )
                .unwrap();
        };
        let same = MetaStateMachine::new();
        let mut other = MetaStateMachine::new();
        other.apply(
            7,
            &crate::command::MetadataCommand::PutKeyRecord {
                env: crate::command::CommandEnvelope {
                    request_id: Uuid::from_u128(1),
                    issued_at_ms: 0,
                },
                key_uuid: Uuid::from_u128(2),
                scheme: 1,
                public_material_digest: [3; 32],
            },
        );
        for (term, index, state, reason) in [
            (4, 9, &same, None),
            (4, 9, &other, Some("give another state")),
            (7, 9, &same, Some("the log has entry 9 of term 4")),
            (
                7,
                6,
                &same,
                Some("one snapshot ends with entry 6 of term 4"),
            ),
        ] {
            let dir = voter();
            install(dir.path(), term, index, state);
            match reason {
                None => assert_eq!(shown(dir.path()).await.applied.index, 9),
                Some(reason) => {
                    let why = refusal(node(dir.path()), to(9)).await;
                    assert!(why.contains(reason), "{why}");
                    assert!(why.contains("a client was told of"), "{why}");
                    assert_eq!(
                        why.contains("an older release applied"),
                        reason.contains("another state"),
                        "{why}"
                    );
                }
            }
        }
    }

    /// A voter that runs again can say that it has an entry, and write nothing.
    #[tokio::test]
    async fn a_raise_after_the_node_was_started_is_refused() {
        let dir = voter();
        let compared = shown(dir.path()).await;
        let before = files(dir.path());
        let lock = METADATA.take(dir.path()).await.unwrap().unwrap();
        directory_lock::mark_start(&lock);
        drop(lock);
        assert_eq!(files(dir.path()), before, "the files are the same");
        let now = shown(dir.path()).await;
        assert_ne!(now.last_start_ns, compared.last_start_ns);
        let raise = TermRaise {
            state_id: &compared.id(),
            ..to(9)
        };
        let answer = raise_saved_term(&Env::real(), node(dir.path()), raise).await;
        assert!(
            matches!(&answer, Err(RaiseTermError::Refused(why)) if why.contains("started since")),
            "{answer:?}"
        );
        assert_eq!(files(dir.path()), before);
    }

    /// Only the owner of a file may set its time, so a start can go unnoticed.
    #[test]
    fn a_lock_file_of_another_user_is_refused() {
        let dir = Path::new("/var/lib/vtop/meta");
        one_owner(dir, 1_000, 1_000).unwrap();
        let why = one_owner(dir, 1_000, 0).unwrap_err();
        assert!(why.contains("meta.lock belongs to user 0"), "{why}");
        assert!(why.contains("meta.hardstate to user 1000"), "{why}");
        assert!(why.contains("ls -ln /var/lib/vtop/meta"), "{why}");
    }

    /// A start that cannot set the time writes a byte and cuts it off. If it is
    /// killed in between, the byte is still there.
    #[tokio::test]
    async fn a_byte_in_the_lock_file_changes_nothing() {
        let dir = voter();
        std::fs::write(dir.path().join(LOCK), "\n").unwrap();
        let state = shown(dir.path()).await;
        assert_eq!(state.id(), shown(dir.path()).await.id());
        assert_eq!(raise(dir.path(), to(9)).await.unwrap(), Raised::Done);
        assert_eq!(std::fs::read(dir.path().join(LOCK)).unwrap(), b"\n");
    }

    /// The power goes before each step of the write, and during it. The vote is
    /// the old one or the new one, and a second run ends it.
    #[test]
    fn a_crash_during_the_raise_leaves_the_old_vote_or_the_new_one() {
        let dir = Path::new("/meta");
        let sim = SimStorage::new();
        sim.create_dir_all(dir);
        let path = dir.join(HARD_STATE_FILE_NAME);
        let vote = |env: &Env| *HardStateFile::open_in(env, &path).unwrap().state();
        let mut file = HardStateFile::open_in(&sim.env(1), &path).unwrap();
        file.save(saved()).unwrap();
        let disk = sim.snapshot();

        sim.restore(&disk);
        save(&sim.env(2), dir, 9).unwrap();
        let steps = sim.op_count();
        assert!(steps > 3, "a write, a sync, a rename: {steps}");
        let mut seen = BTreeSet::new();
        for op in 0..=steps {
            for plan in [
                FaultPlan::CrashBefore(op),
                FaultPlan::CrashDuringWrite { op, byte_cut: 7 },
            ] {
                sim.restore(&disk);
                sim.set_fault(plan);
                let _ = save(&sim.env(2), dir, 9);
                sim.set_fault(FaultPlan::None);
                if !sim.has_crashed() {
                    sim.crash();
                }
                sim.reboot();
                let left = vote(&sim.env(3));
                assert!(
                    left == saved() || left == HardState::unvoted(9),
                    "operation {op}: {left:?}"
                );
                seen.insert(left.term);
                // What the first run left behind is not in the way.
                if left == saved() {
                    save(&sim.env(4), dir, 9).unwrap();
                }
                assert_eq!(vote(&sim.env(5)), HardState::unvoted(9), "operation {op}");
            }
        }
        assert_eq!(seen, BTreeSet::from([5, 9]), "both ends are met");
    }

    #[tokio::test(start_paused = true)]
    async fn a_directory_in_use_is_refused() {
        let dir = voter();
        let running = METADATA.take(dir.path()).await.unwrap();
        let running = running.expect("a lock");
        let why = refusal(node(dir.path()), to(9)).await;
        assert!(why.contains("another process"), "{why}");
        drop(running);
        raise(dir.path(), to(9)).await.unwrap();
    }

    /// Two voters that wrote different entries under one term and index. The
    /// term and the index are the same, and the digest is not.
    #[tokio::test]
    async fn different_entries_with_one_log_id_have_different_digests() {
        let mut seen = Vec::new();
        for learner in [7, 8, 8] {
            let dir = voter();
            let mut storage = MetaStorage::open_in(&Env::real(), dir.path(), CLUSTER).unwrap();
            let entry = MetaLogEntry {
                payload: MetaLogPayload::Membership(MetaMembership {
                    voters: vec![MetaNodeId(1)],
                    learners: vec![(MetaNodeId(learner), String::new())],
                    joint_outgoing: None,
                }),
                ..blank(5, 10)
            };
            storage.append(&[entry]).unwrap();
            drop(storage);
            let mut state = shown(dir.path()).await;
            // The id of a state has the times of the last start and of the vote in
            // it, and these directories were not made at the same time.
            state.last_start_ns = 0;
            state.vote_saved_ns = 0;
            assert_eq!(state.last_entry(), Some(End { term: 5, index: 10 }));
            assert_eq!(state.learners, BTreeSet::from([learner]));
            seen.push(state);
        }
        let [one, other, again] = &seen[..] else {
            panic!("three voters");
        };
        assert_eq!(one.entries[..9], other.entries[..9], "the same before it");
        assert_ne!(one.entries[9], other.entries[9]);
        assert_ne!(one.states.last(), other.states.last(), "of the membership");
        assert_ne!(one.id(), other.id());
        assert_eq!(other.entries, again.entries);
        assert_eq!(other.states, again.states);
        assert_eq!(other.id(), again.id());
    }

    /// The command can run as root, or with another mask, than the node.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_file_of_the_vote_keeps_its_mode() {
        use std::os::unix::fs::PermissionsExt;
        let dir = voter();
        let path = dir.path().join(HARD_STATE_FILE_NAME);
        for (term, mode) in [(9, 0o600), (10, 0o664)] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            raise(dir.path(), to(term)).await.unwrap();
            let now = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(now & 0o777, mode);
        }
    }
}

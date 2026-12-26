//! Why a message from another metadata node is not handed to the raft library.

use crate::keys::MetaNodeId;

/// One reason per rule. The rules are in `raft/vote_guard.rs` and
/// `raft/snapshot_receiver.rs`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PeerRefusal {
    #[error(
        "term {term} is above {limit}, the highest one this node takes over now: a term goes up \
         by one for each election, and the limit goes by the clock"
    )]
    AboveLimit { term: u64, limit: u64 },
    #[error("a vote of term {term} says that a leader was elected, and does not say which node")]
    LeaderNotNamed { term: u64 },
    #[error("a vote of term {term} names this node, and this node did not cast it")]
    NamesThisNode { term: u64 },
    #[error(
        "a vote of term {term} in it names this node, and it is higher than the vote of the \
         request"
    )]
    AnswerAboveRequest { term: u64 },
    #[error("it asks for a vote in term {term} and says that it is the leader of it already")]
    CandidateIsLeader { term: u64 },
    #[error(
        "it comes as from the leader of term {term}, and its vote says that the election is not \
         over"
    )]
    LeaderNotElected { term: u64 },
    #[error(
        "it names node {named} as the leader of term {term}, and the leader of that term is \
         node {leader}"
    )]
    SecondLeader {
        term: u64,
        leader: MetaNodeId,
        named: MetaNodeId,
    },
    #[error(
        "it has a log id of term {log_term}, and the term of its sender is {term}: a leader has \
         no entry from a later term than its own"
    )]
    LogAboveTerm { term: u64, log_term: u64 },
    #[error(
        "it has a log id of entry {index} and term {term}, and this node has committed entry \
         {committed_index} of term {committed_term}: what is committed does not change, and the \
         terms in a log do not go down"
    )]
    LogAgainstCommitted {
        index: u64,
        term: u64,
        committed_index: u64,
        committed_term: u64,
    },
    #[error(
        "entry {index} of term {term} in it comes after entry {after_index} of term \
         {after_term}: entries follow each other one by one, and their terms do not go down"
    )]
    EntriesDoNotFollow {
        index: u64,
        term: u64,
        after_index: u64,
        after_term: u64,
    },
    #[error("it does not fit the request: {0}")]
    AnswerDoesNotFit(&'static str),
    #[error("the snapshot in it is not used: {0}")]
    Snapshot(String),
    #[error("a part of a snapshot does not follow: {0}. The leader sends the snapshot again")]
    SnapshotPart(String),
    #[error(
        "another snapshot is being checked, and this one does not come from the leader this node \
         follows. It can be sent again"
    )]
    SnapshotLater,
}

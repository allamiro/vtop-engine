//! Every source through the same faults: one table, scenario by source.
//!
//! WHY. A limit on what one read pass holds was added for files (#736) and
//! not for syslog spools, which kept the fault for two more releases. Nothing
//! asked the question of the other sources. Here every pair of a source and a
//! scenario has an answer ([`cell`]), and the matches that give it have no
//! `_` arm: a new source, a new mode or a new scenario does not compile until
//! someone has said what is expected of it.
//!
//! WHAT IS OBSERVED. A scenario drives the real engine on a SQLite ledger and
//! returns what it saw ([`Outcome`]). Lost and doubled lines are read back
//! from the objects that COMMITTED rows name, not from the engine's counters
//! or its report. What the engine told its operator is part of the result: the
//! ranges it counted as refused, whether a line names the loss, and any warning
//! or error a cell does not declare.
//!
//! LOSSES. A [`Cell::Runs`] never loses a line, nor archives one twice; a
//! [`Cell::Repeats`] archives lines twice and gives the reason. Where nothing
//! could have been archived, the cell is a [`Cell::AcceptedLoss`], and the
//! engine says so.
//!
//! KNOWN GAPS. A [`Cell::KnownGap`] names the exact wrong result, so it fails
//! when the gap is closed (then the cell becomes `Runs`) and when the result
//! changes. A broken setup cannot pass for a gap: the same steps without the
//! fault must archive every line once, with no refused range and no warning, on
//! the same source, in the same test.
//!
//! System model: one engine at a time, stopped and started between passes; a
//! local filesystem; an honest store that refuses or delays a put. "Nothing is
//! lost" is a safety property, asked after the engine has settled and again
//! after a restart.
//!
//! NOT HERE. What a source costs in time or memory where no bound is broken:
//! that spools are looked at one after another, what is held for each path that
//! is skipped, and the cursors of paths that are gone. A directory that
//! cannot be read when sources are looked for: no range is at stake yet. A
//! spool range recorded without a fingerprint, by an older release: no engine
//! of this build writes such a row.
//!
//! The Kafka column needs a broker and is ignored without one:
//!
//! ```bash
//! VTOP_TEST_KAFKA=localhost:9092 cargo test -p vtop-cli --lib source_matrix -- --ignored
//! ```

use super::*;

mod deleted;
mod late;
mod old_seed;
mod owed;
mod unreadable;
mod written_over;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// Every way the engine reads: each `SourceAdapter`, and each mode of one
/// that reads differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    File,
    WholeFile,
    SyslogSpool,
    Kafka,
}

/// The rows of the table for each source type. One list makes the match and
/// [`SOURCE_TYPES`]: a new [`SourceType`] does not compile until it is here,
/// and once it is here every test below asks about it.
macro_rules! source_types {
    ($($source_type:ident => [$($source:ident),+],)+) => {
        const SOURCE_TYPES: &[SourceType] = &[$(SourceType::$source_type,)+];

        impl Source {
            fn of(source_type: &SourceType) -> &'static [Source] {
                match source_type {
                    $(SourceType::$source_type => &[$(Source::$source,)+],)+
                }
            }
        }
    };
}

source_types! {
    File => [File, WholeFile],
    SyslogSpool => [SyslogSpool],
    Kafka => [Kafka],
}

impl Source {
    fn source_type(self) -> SourceType {
        match self {
            Source::File | Source::WholeFile => SourceType::File,
            Source::SyslogSpool => SourceType::SyslogSpool,
            Source::Kafka => SourceType::Kafka,
        }
    }

    /// Whether its cells need a broker, and run in a test of their own.
    fn is_live(self) -> bool {
        match self {
            Source::File | Source::WholeFile | Source::SyslogSpool => false,
            Source::Kafka => true,
        }
    }
}

/// The scenarios, and one test for each over the sources that need no broker.
macro_rules! scenarios {
    ($($(#[$doc:meta])* $variant:ident => $test:ident,)*) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum Scenario {
            $($(#[$doc])* $variant,)*
        }

        impl Scenario {
            const ALL: &'static [Scenario] = &[$(Scenario::$variant,)*];
        }

        $(
            #[tokio::test]
            async fn $test() {
                let mut wrong = Vec::new();
                for source in SOURCE_TYPES.iter().flat_map(Source::of) {
                    if !source.is_live() {
                        wrong.extend(check(*source, Scenario::$variant).await);
                    }
                }
                assert!(wrong.is_empty(), "{}", wrong.join("\n"));
            }
        )*
    };
}

scenarios! {
    /// A batch is on the wire when its file is renamed to a name no pattern
    /// matches, and then fails.
    RenamedWhileUploading => a_failed_range_renamed_away_while_it_uploaded,
    /// A batch fails, its range is handed back, and its file is renamed to a
    /// name no pattern matches before it is read again.
    RenamedAfterHandBack => a_failed_range_renamed_away_after_it_was_handed_back,
    /// The same for [`CROWD`] files at once, more than the file source keeps
    /// descriptors on.
    CrowdRenamedAfterHandBack => many_failed_ranges_renamed_away_after_they_were_handed_back,
    /// [`CROWD`] batches failed, and all their files are renamed to names no
    /// pattern matches while the engine is stopped.
    CrowdRenamedWhileStopped => many_failed_ranges_renamed_away_while_stopped,
    /// As [`Scenario::RenamedWhileUploading`], to a name a pattern matches.
    RenamedToMatchedName => a_failed_range_renamed_to_a_matched_name,
    /// A batch fails while its file cannot be opened; later it can again.
    UnreadableAtHandBack => a_failed_range_whose_file_cannot_be_opened_once,
    /// The same, and it is the directory of the file that is closed.
    DirectoryClosedAtHandBack => a_failed_range_whose_directory_is_closed_once,
    /// A batch fails while its file cannot be opened, for [`CROWD`] files at
    /// once.
    CrowdUnreadableAtHandBack => many_failed_ranges_whose_files_cannot_be_opened_once,
    /// A batch fails while its file cannot be opened and is not held open, and
    /// what was read above it is committed. The file can be opened again when
    /// the engine is started next.
    CommittedPastWhileUnreadable => a_failed_range_committed_past_while_its_file_was_closed,
    /// A batch fails, the engine stops, its file is renamed to a name no
    /// pattern matches, and cannot be opened while the engine starts.
    RotatedAndUnreadableAtStart => a_failed_range_whose_rotated_file_cannot_be_opened_at_a_start,
    /// The reads of a file that was renamed away fail while a failed range is
    /// read again from it, for as long as its descriptor is kept.
    ReadErrorOnReRead => a_failed_range_whose_file_fails_one_read,
    /// A batch fails and the engine stops; the next one stops again once it
    /// has recovered and before it has read anything.
    StoppedAfterRecovery => a_failed_range_and_a_second_stop_before_it_is_read_again,
    /// A batch is on the wire when its file is copied and truncated, and then
    /// fails: its bytes are gone from the file.
    CopyTruncated => a_failed_range_whose_file_is_copied_and_truncated,
    /// An archived file is written over with a longer one that keeps the
    /// inode and the first page.
    RewrittenKeepingFirstPage => a_file_rewritten_in_place_with_the_same_first_page,
    /// An archived file is renamed to a name a pattern matches while the
    /// engine runs.
    RenamedWhileRunning => an_archived_file_renamed_while_running,
    /// The same while the engine is stopped.
    RenamedWhileStopped => an_archived_file_renamed_while_stopped,
    /// An archived file is copied to a name a pattern matches and truncated
    /// while the engine is stopped.
    CopiedWhileStopped => an_archived_file_copied_and_truncated_while_stopped,
    /// The same, with nothing unread in the copy, and the engine is started
    /// again after the original has new lines.
    CopiedAndStartedAgain => an_archived_copy_with_nothing_unread_over_several_starts,
    /// A file is copied and truncated while a range of it is on the wire. The
    /// range fails and is gone from the file, and a range above it is
    /// committed. The engine is started again with a pattern that matches the
    /// copy, which still holds the range.
    CopyOverALostRange => a_copy_that_holds_a_range_its_original_lost,
    /// The same, and the original has new lines in the archive by then.
    CopyOverALostRangeReplaced => a_copy_that_holds_a_range_its_replaced_original_lost,
    /// That again, with a pattern that matches the copy from the start: the
    /// engine is stopped before a batch of the copy is archived.
    CopyOverALostRangeUnfinished => a_copy_with_a_lost_range_that_was_read_and_not_archived,
    /// Two patterns match one file.
    TwoPatterns => a_file_that_two_patterns_match,
    /// Two names, hard links, of one file.
    HardLink => a_file_with_two_names,
    /// Two windows of one unit are on the wire, and both fail, the lower one
    /// first.
    LowerWindowFailsFirst => two_failed_windows_of_one_source_the_lower_one_first,
    /// The same, and the upper one fails and is read again before the lower
    /// one fails.
    UpperWindowFailsFirst => two_failed_windows_of_one_source_the_upper_one_first,
    /// Two batches are archived. The ledger refuses the write that the lower one
    /// is committed, takes that of the upper one, and the engine is stopped
    /// before it writes the first again.
    LowerCommitNotRecorded => a_batch_not_recorded_as_committed_below_one_that_is,
    /// The same, and the ledger does not say at the start which of the two is
    /// older: the position is set back, and the upper one is read again.
    LowerCommitNotRecordedAndNoAnswer => the_same_when_the_ledger_does_not_answer_at_the_start,
    /// The same, and the file cannot be opened while the engine starts: the
    /// position stays, with this release and before it.
    LowerCommitNotRecordedAndUnreadable => the_same_of_a_file_that_cannot_be_opened_at_the_start,
    /// The same as the first, and the object store refuses every read at the
    /// start: the lower one waits for it.
    LowerCommitNotRecordedAndStoreUnreadable => the_same_and_a_store_that_cannot_be_read_at_the_start,
    /// An archived file is written over with a shorter one that keeps the inode
    /// and the first page. That one is archived, the ledger refuses the write
    /// that it is committed, the engine is stopped, and the file grows over the
    /// length it had.
    RewrittenAndCommitNotRecorded => a_rewritten_file_not_recorded_as_committed,
    /// The same, and the ledger does not answer when the start asks about that
    /// batch: a pass reads on before it is recorded.
    RewrittenAndNoAnswer => a_rewritten_file_when_the_ledger_does_not_answer_at_the_start,
    /// The same as the first, and the last batch of the old content is not recorded
    /// as committed either: the start commits one after the other.
    RewrittenAndTwoNotRecorded => a_rewritten_file_with_a_batch_of_each_content_not_recorded,
    /// The same as the first, and the object store refuses every read at the
    /// start: the batch waits for it, and passes read on meanwhile.
    RewrittenAndStoreUnreadable => a_rewritten_file_and_a_store_that_cannot_be_read_at_the_start,
    /// The same, with a batch of each content.
    RewrittenTwiceAndStoreUnreadable => a_rewritten_file_with_a_batch_of_each_content_and_such_a_store,
    /// The same as the first, and the file cannot be opened while the engine starts.
    RewrittenAndCommitNotRecordedAndUnreadable =>
        a_rewritten_file_not_recorded_as_committed_that_cannot_be_opened_at_the_start,
    /// The same, and the engine is killed while the first batch of the new content is
    /// on the wire. The file can be opened.
    RewrittenAndKilled => a_rewritten_file_whose_first_batch_was_on_the_wire,
    /// A batch fails and its source grows before the range is read again.
    GrownBeforeReRead => a_failed_range_whose_source_grows_before_it_is_read_again,
    /// More is waiting than the engine may hold, and the store is stalled.
    BacklogOverBound => a_backlog_over_what_the_engine_may_hold,
    /// The same, all of it failed ranges whose files were renamed away.
    ManyRotatedReReads => many_rotated_re_reads_over_what_the_engine_may_hold,
    /// `process-once` over more than one pass takes in.
    ProcessOnceDrain => a_backlog_process_once_drains,
    /// The first `process-once` of an engine whose source is slow to answer.
    ProcessOnceSlowSource => what_a_first_process_once_makes_of_a_slow_source,
    /// What waits at a start is archived without waiting for its age.
    SealedAtStart => what_waits_at_a_start,
    /// The source is deleted and made again under its name, longer than it
    /// was, while the engine runs.
    ReplacedWhileRunning => a_source_deleted_and_made_again_while_running,
    /// The same while the engine is stopped, and nothing but the content past
    /// the first page tells the two apart: a file is written over in place, so
    /// that it keeps its inode and the time it was made. One that was made anew
    /// is in `tests/renamed_unlisted.rs`.
    ReplacedWhileStopped => a_source_deleted_and_made_again_while_stopped,
    /// A batch fails, its range is handed back, and the source is deleted and
    /// made again under its name, longer than it was, before it is read again.
    ReplacedAfterHandBack => a_failed_range_whose_source_is_deleted_and_made_again,
    /// The source is replaced while the engine is stopped. The next engine is
    /// killed with the first range of the new one on the wire and the second
    /// VERIFIED, so the newest committed row is still of the old one.
    FirstRangeOpenAtStart => the_first_range_of_a_new_source_open_at_a_start,
    /// The rest of a file that was renamed to a name no pattern matches: a
    /// failed range of it has been read again and archived, and the engine is
    /// restarted before it has read what follows.
    RestOfRotatedAfterRestart => the_rest_of_a_rotated_file_after_a_restart,
    /// A file grows and is renamed to a name no pattern matches before the
    /// engine has read the new lines.
    RenamedBeforeItWasRead => lines_renamed_away_before_they_were_read,
    /// The same while the engine is stopped. For a topic: the broker removes
    /// the records, as retention does.
    RemovedWhileStopped => lines_removed_while_stopped_before_they_were_read,
    /// Two batches of a source are VERIFIED and not committed when the engine
    /// ends, and it starts twice while the store refuses every read.
    StoreUnreadableAtStart => verified_batches_and_a_store_that_cannot_be_read_at_a_start,
    /// The same, and the source no longer has the two ranges.
    StoreUnreadableAndSourceGone => verified_batches_whose_source_is_gone_and_a_store_that_cannot_be_read,
    /// The same, and the store then turns out to have lost the upper object.
    ObjectMissingAfterTheStart => a_verified_batch_whose_object_turns_out_to_be_missing,
    /// The store takes no write either: every re-read fails at its upload. Then
    /// the source loses the two ranges, and then the store is back.
    StoreAwayThenSourceGone => verified_batches_whose_re_reads_fail_at_the_upload,
    /// One unit cannot be positioned; the others have data.
    SeekFails => a_unit_that_cannot_be_positioned,
}

/// More files than the file source keeps descriptors on (128).
const CROWD: usize = 130;

/// The file of the scenarios that need one.
const APP: &str = "app.log";

/// What a scenario saw. Groups of lines are named as the scenario wrote them;
/// "failed (2 of 130)" is two lines of the group `failed`.
/// The WARN and ERROR lines that are more than the ordinary course of a batch
/// that failed ([`ROUTINE`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Told {
    /// A range is given up.
    GivenUp,
    /// Records were gone before they were read.
    Removed,
    /// A file was renamed, and what is written to it from a byte on is not
    /// archived. The line names the file and the byte.
    LeftBehind,
    /// A file is not what it was, and is read from its start. Nothing about
    /// lines that are missing.
    ReadFromStart,
    /// A copy is read from the first byte its original's rows do not prove
    /// archived. What it holds above that is archived twice.
    ReadFromGap,
    /// A range cannot be read again as it was. The line adds that nothing is
    /// lost, which is not so when the range never was archived: that is said of
    /// one that is there to be read, under another name.
    NotAsCut,
    /// Renamed files are let go to keep the descriptors within their limit.
    /// Nothing about lines that are missing: at most, that what a writer still
    /// adds will be.
    LetGo,
    /// Two names of one file are archived twice.
    TwoNames,
    /// A topic was made again. Nothing about records that are missing.
    TopicMadeAgain,
    /// Every file of a pattern was renamed away or deleted, and none has come
    /// after it.
    NoFile,
    /// VERIFIED batches wait until the store can be read. The line says that
    /// nothing is lost by that.
    WaitsForTheStore,
    /// The object of a VERIFIED batch is missing or wrong. What becomes of its
    /// range is another line.
    BadObject,
    /// What is at the key of a range could not be read or is not good, so a
    /// re-read is stored under a key of its own. The line says that nothing is
    /// lost.
    KeyOfItsOwn,
    /// A range that is read again has other bytes than the batch of it that
    /// waits: its file was written over. The line says that nothing is lost.
    OtherBytes,
}

impl Told {
    const ALL: &'static [Told] = &[
        Told::GivenUp,
        Told::Removed,
        Told::LeftBehind,
        Told::ReadFromStart,
        Told::ReadFromGap,
        Told::NotAsCut,
        Told::LetGo,
        Told::TwoNames,
        Told::TopicMadeAgain,
        Told::NoFile,
        Told::WaitsForTheStore,
        Told::BadObject,
        Told::KeyOfItsOwn,
        Told::OtherBytes,
    ];

    /// Words its lines have and no others.
    fn phrases(self) -> &'static [&'static str] {
        match self {
            Told::GivenUp => &[
                "it will not be re-read",
                "and its topic was deleted and recreated",
            ],
            Told::Removed => &["retention removed records this source had not read"],
            Told::LeftBehind => &[
                "descriptor was kept on it, and no source pattern matches the name it has now",
                "are not archived: it is the file last archived as",
                "are not archived: it is the file read here to byte",
            ],
            Told::ReadFromStart => &[
                "file replaced (inode",
                "file replaced at the same inode",
                "file content replaced at the same inode",
                "rewritten at the same inode",
                "file truncated (length",
            ],
            Told::ReadFromGap => &["but the ledger does not prove that bytes"],
            Told::NotAsCut => &["cannot be rebuilt as first cut"],
            Told::LetGo => &[
                "closed the descriptor on a rotated file to stay within the limit",
                "file(s) were let go before they had not grown for",
            ],
            Told::TwoNames => &["two directory entries name one file"],
            Told::TopicMadeAgain => &[
                "was deleted and recreated (its id changed)",
                "was deleted and recreated since the engine last committed",
            ],
            Told::NoFile => &["source pattern matches no file"],
            Told::WaitsForTheStore => &[
                "so the batch stays VERIFIED and is not given up",
                "is still not committed: ",
                "wait for the object store, and their source cannot be read again now",
            ],
            Told::BadObject => &["recovery re-check: the stored batch does not check out"],
            Told::KeyOfItsOwn => &["instead of overwriting it; nothing is lost"],
            Told::OtherBytes => &["was rebuilt as first cut, but its bytes differ"],
        }
    }

    /// Whether it tells the operator that records are missing.
    fn names_a_loss(self) -> bool {
        match self {
            Told::GivenUp | Told::Removed | Told::LeftBehind => true,
            Told::ReadFromStart
            | Told::ReadFromGap
            | Told::NotAsCut
            | Told::LetGo
            | Told::TwoNames
            | Told::TopicMadeAgain
            | Told::NoFile
            | Told::WaitsForTheStore
            | Told::BadObject
            | Told::KeyOfItsOwn
            | Told::OtherBytes => false,
        }
    }
}

/// What an engine logs of a batch that failed and is read again, wherever its
/// file is by then.
const ROUTINE: &[&str] = &[
    "batch failed",
    "commit failed after verify",
    "recovery could not check whether a VERIFIED range is already committed",
    "could not record the commit of an earlier VERIFIED row",
    // The same of one whose object could not be read back.
    "batch ended in an error before it was VERIFIED",
    "its range was handed back to the source and will be re-read",
    "recovered: REPLAY_REQUIRED",
    "recovered: FAILED (its first bytes, or all of them, are archived",
    "rewound for replay",
    "file rotated away since the range was read; the range is re-read",
    "has left its path; re-reading the range",
    "committed batch belongs to a",
    "is VERIFIED, but an earlier range of the same source failed",
    "is waiting for the source to commit past it",
    "not committing a VERIFIED range above a range of the same source",
    "recovery: not committing a VERIFIED batch of syslog spool",
    "the ledger did not say whether batch",
    "read does not continue the buffered window",
    // Of a range whose file cannot be opened now, or was committed past.
    "not given up: the engine tries again, at least once a minute",
    "are not given up: the engine tries again, at least once a minute",
    "The engine reads them again and archives them, and tries again if that fails",
    // Of a file that was renamed away and does not answer.
    "could not re-read a failed range from the file it was rotated to",
    "source read failed; skipping this cycle",
    // Of a store that is busy. Neither line names a range that is missing.
    "upload_throttled",
    "the store throttled the check of",
];

/// Whether `line` says that a write waited over two seconds, and under ten, for
/// a connection to the ledger. That says how slow the machine is, not what the
/// engine did. It was seen where the batches of [`CROWD`] files end together and
/// queue for the one connection of a SQLite ledger, and once with a few batches
/// on PostgreSQL. A wait of ten seconds or more is reported: something hangs.
fn is_queue_for_the_ledger(line: &str) -> bool {
    let waited = line
        .contains("acquired connection, but time to acquire exceeded slow threshold")
        .then(|| line.split_once("acquired_after_secs="))
        .flatten()
        .and_then(|(_, rest)| rest.split_whitespace().next()?.parse::<f64>().ok());
    waited.is_some_and(|seconds| seconds < 10.0)
}

/// What the engine told its operator. A line that is neither [`ROUTINE`] nor
/// [`Told`] is kept whole, so a cell that says nothing of it fails.
#[derive(Debug, Clone, Default, PartialEq)]
struct Heard {
    /// Ranges counted in `vtop_source_replay_refused_total`, which pages.
    refused: u64,
    told: BTreeSet<Told>,
    other: Vec<String>,
}

impl Heard {
    fn is_nothing(&self) -> bool {
        self == &Self::default()
    }
    fn names_a_loss(&self) -> bool {
        self.told.iter().any(|told| told.names_a_loss())
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
struct Outcome {
    /// Lines in no committed object once the engine had settled.
    lost: Vec<String>,
    /// Lines in no committed object after a restart as well.
    lost_after_restart: Vec<String>,
    /// Lines in more than one committed object, at the end.
    twice: Vec<String>,
    /// What the engine told its operator until it had settled.
    heard: Heard,
    /// And after a restart.
    heard_after_restart: Heard,
    /// How many sources' worth of records it held, where that was over the
    /// bound.
    over_bound: Option<usize>,
    /// Anything else the scenario declares.
    note: &'static str,
}

impl Outcome {
    fn once() -> Self {
        Self::default()
    }
    fn lost(mut self, groups: &[&str]) -> Self {
        self.lost = groups.iter().map(|g| g.to_string()).collect();
        self
    }
    /// Lost, and a restart does not bring it back.
    fn lost_for_good(self, groups: &[&str]) -> Self {
        let mut seen = self.lost(groups);
        seen.lost_after_restart.clone_from(&seen.lost);
        seen
    }
    fn twice(mut self, groups: &[&str]) -> Self {
        self.twice = groups.iter().map(|g| g.to_string()).collect();
        self
    }
    /// `ranges` were counted as refused, and lines say that they are given up.
    fn refused(mut self, ranges: u64) -> Self {
        self.heard.refused = ranges;
        self.told(Told::GivenUp)
    }
    fn told(mut self, told: Told) -> Self {
        self.heard.told.insert(told);
        self
    }
    /// The same after a restart.
    fn then_refused(mut self, ranges: u64) -> Self {
        self.heard_after_restart.refused = ranges;
        self.then_told(Told::GivenUp)
    }
    fn then_told(mut self, told: Told) -> Self {
        self.heard_after_restart.told.insert(told);
        self
    }
    fn held(mut self, sources: usize) -> Self {
        self.over_bound = Some(sources);
        self
    }
    fn note(mut self, note: &'static str) -> Self {
        self.note = note;
        self
    }
    /// Every line archived once, within the bound, and no operator called.
    fn is_clean(&self) -> bool {
        self.lost.is_empty()
            && self.lost_after_restart.is_empty()
            && self.twice.is_empty()
            && self.over_bound.is_none()
            && self.heard.is_nothing()
            && self.heard_after_restart.is_nothing()
    }
}

#[derive(Debug)]
enum Cell {
    /// The scenario runs, and this is the right result. No line is lost.
    Runs(Outcome),
    /// It runs as it should, and lines are in more than one object: why.
    Repeats(&'static str, Outcome),
    /// Lines are lost that no engine could have archived, and it says so.
    AcceptedLoss(&'static str, Outcome),
    /// The source has no such case.
    NotApplicable(&'static str),
    /// The source could, and by decision does not.
    ByDecision(&'static str),
    /// The case cannot arise before the known gap of that scenario is closed.
    /// Then this needs an answer, and the table fails until it has one.
    Behind(Scenario),
    /// A known fault: exactly this wrong result, until it is fixed.
    KnownGap {
        finding: &'static str,
        wrong: Outcome,
    },
    /// The source has the case, and no test here can make it happen yet.
    NotShown(&'static str),
}
use Cell::{AcceptedLoss, Behind, ByDecision, KnownGap, NotApplicable, NotShown, Repeats, Runs};

const NO_PATHS: &str = "a partition has no path, name or descriptor";
const BROKER_AWAY: &str = "a range is handed back by setting the partition's cursor, which asks \
                           the broker nothing, and is read once the broker gives the topic's id: \
                           until then the partition waits, and a line says so. The waiting is \
                           tested in the adapter, with no broker away here";
const AS_CUT: &str = "the failed range is rebuilt as first cut";
const PAGE_IN_BOTH: &str = "the first page is in the old content and in the new, once in each";

const NOTHING_THERE: &str = "process-once found nothing, with records waiting";

const FILE_DROPPED: &str = "a range handed back to a file not held is dropped when the file is \
                            renamed first: a line names the file and the byte, and the range is \
                            not counted as refused";
const SPOOL_DROPPED: &str = "a spool range handed back is lost when its file is renamed or \
                             replaced first: the source keeps no descriptor on a spool. It is \
                             named and counted at once";

/// [`SPOOL_DROPPED`], for so many spools.
fn dropped(ranges: u64) -> Outcome {
    Outcome::once()
        .lost_for_good(&["failed"])
        .refused(ranges)
        .told(Told::ReadFromStart)
        .then_refused(ranges)
}

const NEVER_READ: &str = "lines never read are lost with their file's name and nothing says so";

fn never_read() -> Outcome {
    Outcome::once()
        .lost_for_good(&["unread"])
        .told(Told::ReadFromStart)
}

fn gap(finding: &'static str, wrong: Outcome) -> Cell {
    KnownGap { finding, wrong }
}

/// What is expected of `source` in `scenario`.
fn cell(source: Source, scenario: Scenario) -> Cell {
    use Scenario::*;
    use Source::*;
    match scenario {
        RenamedWhileUploading => match source {
            File | WholeFile => Runs(Outcome::once().told(Told::ReadFromStart)),
            SyslogSpool => gap(
                "a spool range is not looked for under the name its file was renamed to",
                Outcome::once()
                    .lost_for_good(&["failed"])
                    .refused(1)
                    .told(Told::ReadFromStart)
                    .then_refused(1),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        RenamedAfterHandBack => match source {
            File | WholeFile => Runs(Outcome::once().told(Told::ReadFromStart)),
            SyslogSpool => gap(SPOOL_DROPPED, dropped(1)),
            Kafka => NotApplicable(NO_PATHS),
        },
        CrowdRenamedAfterHandBack => match source {
            File => gap(
                FILE_DROPPED,
                Outcome::once()
                    .lost(&["failed (2 of 130)"])
                    .told(Told::LeftBehind)
                    .told(Told::ReadFromStart)
                    .told(Told::NotAsCut)
                    .told(Told::LetGo)
                    .then_told(Told::LetGo),
            ),
            WholeFile => gap(
                FILE_DROPPED,
                Outcome::once()
                    .lost(&["failed (2 of 130)"])
                    .told(Told::LeftBehind)
                    .told(Told::ReadFromStart)
                    .told(Told::LetGo)
                    .then_told(Told::LetGo),
            ),
            SyslogSpool => gap(SPOOL_DROPPED, dropped(130)),
            Kafka => NotApplicable(NO_PATHS),
        },
        CrowdRenamedWhileStopped => match source {
            // The 128 are read to their ends: none of them is left behind.
            // Two of them wait for a descriptor.
            File | WholeFile => Runs(Outcome::once().told(Told::LetGo).then_told(Told::LetGo)),
            SyslogSpool => gap(
                "a spool range is not looked for under the name its file was renamed to",
                Outcome::once()
                    .lost_for_good(&["failed"])
                    .refused(130)
                    .then_refused(130),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        RenamedToMatchedName => match source {
            File | WholeFile => Repeats(
                "the range is read again from the file it was read from, and that file is a \
                 source of its own under its new name",
                Outcome::once().twice(&["failed"]).told(Told::ReadFromStart),
            ),
            SyslogSpool => gap(
                "a false alarm: a spool range archived under its new name is counted as given up",
                Outcome::once()
                    .refused(1)
                    .told(Told::ReadFromStart)
                    .then_refused(1),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        // The file has grown by the time it is read again.
        UnreadableAtHandBack
        | DirectoryClosedAtHandBack
        | CrowdUnreadableAtHandBack
        | CommittedPastWhileUnreadable => match source {
            File | WholeFile | SyslogSpool => Runs(Outcome::once()),
            Kafka => NotShown(BROKER_AWAY),
        },
        RotatedAndUnreadableAtStart => match source {
            File | WholeFile => Runs(Outcome::once()),
            SyslogSpool => Behind(RenamedWhileUploading),
            Kafka => NotApplicable(NO_PATHS),
        },
        ReadErrorOnReRead => match source {
            // The descriptor is given up, and the file is found by its inode.
            File | WholeFile => Runs(Outcome::once().told(Told::ReadFromStart)),
            SyslogSpool => Behind(RenamedWhileUploading),
            Kafka => NotApplicable(NO_PATHS),
        },
        StoppedAfterRecovery => match source {
            File | WholeFile | SyslogSpool | Kafka => Runs(Outcome::once()),
        },
        CopyTruncated => match source {
            File | WholeFile | SyslogSpool => AcceptedLoss(
                "the bytes are gone from the file, and a copy is not proof of them",
                Outcome::once()
                    .lost_for_good(&["failed"])
                    .refused(1)
                    .told(Told::ReadFromStart)
                    .then_refused(1),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        RewrittenKeepingFirstPage => match source {
            File | WholeFile => Repeats(
                PAGE_IN_BOTH,
                Outcome::once().twice(&["page"]).told(Told::ReadFromStart),
            ),
            SyslogSpool => gap(
                "a spool rewritten in place behind its first page is read on from the old position",
                Outcome::once().lost_for_good(&["fresh (4 of 8)"]),
            ),
            Kafka => NotApplicable("a log is only appended to; a topic made again is its own row"),
        },
        RenamedWhileRunning | RenamedWhileStopped => match source {
            File | WholeFile => Runs(Outcome::once().told(Told::ReadFromStart)),
            SyslogSpool => gap(
                "a spool renamed to a matched name is read again from its first byte",
                Outcome::once()
                    .twice(&["archived"])
                    .told(Told::ReadFromStart),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        CopiedWhileStopped => match source {
            File | WholeFile => Runs(Outcome::once().told(Told::ReadFromStart)),
            SyslogSpool => gap(
                "a copy of a spool made while the engine was stopped is archived again (#984)",
                Outcome::once()
                    .twice(&["archived"])
                    .told(Told::ReadFromStart),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        CopiedAndStartedAgain => match source {
            File | WholeFile => Runs(Outcome::once().told(Told::ReadFromStart)),
            SyslogSpool => gap(
                "a copy of a spool made while the engine was stopped is archived again (#984)",
                Outcome::once()
                    .twice(&["archived"])
                    .told(Told::ReadFromStart),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        CopyOverALostRange | CopyOverALostRangeReplaced | CopyOverALostRangeUnfinished => {
            match source {
                File | WholeFile => gap(
                    "a range that its file lost is archived from a copy, and named as lost",
                    Outcome::once()
                        .twice(&["above"])
                        .refused(2)
                        .told(Told::ReadFromStart)
                        .told(Told::ReadFromGap)
                        .then_refused(1),
                ),
                SyslogSpool => gap(
                    "a range that its spool lost is archived from a copy, and named as lost",
                    Outcome::once()
                        .twice(&["archived", "above"])
                        .refused(2)
                        .told(Told::ReadFromStart)
                        .then_refused(1),
                ),
                Kafka => NotApplicable(NO_PATHS),
            }
        }
        TwoPatterns => match source {
            File | WholeFile => Runs(Outcome::once()),
            SyslogSpool => gap(
                "a spool that two patterns match is read once for each",
                Outcome::once().twice(&["archived", "later"]),
            ),
            Kafka => NotApplicable("one pattern selects the topics"),
        },
        HardLink => match source {
            File | WholeFile => Repeats(
                "two names are two sources by ruling (#378), and the engine says so",
                Outcome::once()
                    .twice(&["archived"])
                    .told(Told::TwoNames)
                    .then_told(Told::TwoNames),
            ),
            SyslogSpool => gap(
                "two names of one spool are archived twice and nothing says so",
                Outcome::once().twice(&["archived"]),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        LowerWindowFailsFirst => match source {
            File | WholeFile | SyslogSpool | Kafka => Runs(Outcome::once()),
        },
        UpperWindowFailsFirst => match source {
            File | SyslogSpool | Kafka => Runs(Outcome::once()),
            WholeFile => Repeats(
                "the upper window is archived when the lower one is handed back, and the re-read \
                 of a whole file is not cut where that window started: it holds both",
                Outcome::once().twice(&["second"]),
            ),
        },
        LowerCommitNotRecorded => Runs(Outcome::once()),
        LowerCommitNotRecordedAndNoAnswer => match source {
            File | WholeFile | SyslogSpool => Repeats(
                "not known to be older, the lower batch sets the position back to its end",
                Outcome::once().twice(&["second"]),
            ),
            Kafka => NotApplicable("it is not asked which row is older: the position only goes on"),
        },
        LowerCommitNotRecordedAndStoreUnreadable => Runs(
            Outcome::once()
                .told(Told::WaitsForTheStore)
                .told(Told::KeyOfItsOwn),
        ),
        // A commit moves the position only of a file it can open.
        LowerCommitNotRecordedAndUnreadable => match source {
            File | WholeFile | SyslogSpool => Runs(Outcome::once()),
            Kafka => NotApplicable(NO_PATHS),
        },
        // The new lines are read again in another cut than that of the batch that
        // waits, or nothing proves that the two have the same bytes: both are
        // committed.
        RewrittenAndStoreUnreadable | RewrittenTwiceAndStoreUnreadable => {
            let told = Outcome::once()
                .told(Told::ReadFromStart)
                .told(Told::WaitsForTheStore)
                .told(Told::KeyOfItsOwn);
            let is_twice = scenario == RewrittenTwiceAndStoreUnreadable;
            match source {
                File if is_twice => Repeats(PAGE_IN_BOTH, told.twice(&["page", "fresh"])),
                File => Repeats(
                    PAGE_IN_BOTH,
                    told.twice(&["page", "fresh"]).told(Told::NotAsCut),
                ),
                WholeFile => Repeats(PAGE_IN_BOTH, told.twice(&["page", "fresh"])),
                // Read again from the start of the waiting batch, and as it was cut: the
                // waiting row is closed as a copy.
                SyslogSpool => Repeats(PAGE_IN_BOTH, told.twice(&["page"])),
                Kafka => NotApplicable(NO_PATHS),
            }
        }
        RewrittenAndCommitNotRecorded | RewrittenAndNoAnswer | RewrittenAndTwoNotRecorded => {
            match source {
                File | WholeFile | SyslogSpool => Repeats(
                    PAGE_IN_BOTH,
                    Outcome::once().twice(&["page"]).told(Told::ReadFromStart),
                ),
                Kafka => NotApplicable(NO_PATHS),
            }
        }
        RewrittenAndCommitNotRecordedAndUnreadable => match source {
            File | WholeFile | SyslogSpool => Repeats(
                "the start could not find out that the file is another one, so what it read of it \
                 before is read again",
                Outcome::once()
                    .twice(&["page", "fresh"])
                    .told(Told::ReadFromStart),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        RewrittenAndKilled => match source {
            // The read that finds the other content does not stop at a recorded end.
            File => Repeats(
                PAGE_IN_BOTH,
                Outcome::once()
                    .twice(&["page"])
                    .told(Told::ReadFromStart)
                    .told(Told::NotAsCut),
            ),
            WholeFile | SyslogSpool => Repeats(
                PAGE_IN_BOTH,
                Outcome::once().twice(&["page"]).told(Told::ReadFromStart),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        // A whole file is one record and cannot stop at a recorded end (#626).
        GrownBeforeReRead => match source {
            File | SyslogSpool | Kafka => Runs(Outcome::once().note(AS_CUT)),
            WholeFile => Runs(Outcome::once()),
        },
        BacklogOverBound => match source {
            File | WholeFile | SyslogSpool => Runs(Outcome::once()),
            Kafka => gap(
                "what is buffered over all topics has no bound",
                Outcome::once().held(BACKLOG),
            ),
        },
        ManyRotatedReReads => match source {
            File | WholeFile => Runs(Outcome::once().then_told(Told::NoFile)),
            // A spool is not read under another name yet.
            SyslogSpool => Behind(RenamedWhileUploading),
            Kafka => NotApplicable(NO_PATHS),
        },
        ProcessOnceDrain => match source {
            File | WholeFile | SyslogSpool | Kafka => Runs(Outcome::once()),
        },
        ProcessOnceSlowSource => match source {
            File | WholeFile | SyslogSpool => {
                NotApplicable("a file has no first answer to wait for: it is opened and read")
            }
            Kafka => gap(
                "process-once takes a first poll that came back empty for a drained topic",
                Outcome::once().note(NOTHING_THERE),
            ),
        },
        SealedAtStart => match source {
            File | SyslogSpool => Runs(Outcome::once()),
            WholeFile => ByDecision("a file still being written would become two objects (#736)"),
            Kafka => ByDecision("a poll does not tell that a partition has nothing more (#736)"),
        },
        ReplacedWhileStopped => match source {
            File | WholeFile => Repeats(
                PAGE_IN_BOTH,
                Outcome::once().twice(&["page"]).told(Told::ReadFromStart),
            ),
            SyslogSpool => gap(
                "a spool written over in place, with the same first page, is read on",
                Outcome::once().lost_for_good(&["fresh (4 of 8)"]),
            ),
            Kafka => Repeats(
                PAGE_IN_BOTH,
                Outcome::once().twice(&["page"]).told(Told::TopicMadeAgain),
            ),
        },
        ReplacedWhileRunning => match source {
            File | WholeFile | SyslogSpool => Runs(Outcome::once().told(Told::ReadFromStart)),
            Kafka => Repeats(
                "what is read of the new topic before the engine finds out is read again",
                Outcome::once()
                    .twice(&["fresh (4 of 8)"])
                    .told(Told::TopicMadeAgain),
            ),
        },
        // The file source has the old file open and archives the range from it.
        ReplacedAfterHandBack => match source {
            File | WholeFile => Runs(Outcome::once().told(Told::ReadFromStart)),
            SyslogSpool => gap(SPOOL_DROPPED, dropped(1)),
            // The engine asks for the topic's id before it reads the range
            // again. The next start finds the row, says the same once more, and
            // retires it.
            Kafka => AcceptedLoss(
                "the records went with their topic before they could be read again",
                Outcome::once()
                    .lost_for_good(&["failed"])
                    .refused(1)
                    .told(Told::TopicMadeAgain)
                    .then_refused(1),
            ),
        },
        FirstRangeOpenAtStart => match source {
            // The read that finds the new file begins at byte 0 and does not stop
            // where the failed range ended. Here two lines are a batch, so the
            // same objects come of it.
            File | SyslogSpool => Runs(
                Outcome::once()
                    .told(Told::ReadFromStart)
                    .told(Told::NotAsCut),
            ),
            WholeFile => Repeats(
                "the re-read of a whole file is not cut where the verified range started: it \
                 holds both",
                Outcome::once().twice(&["upper"]).told(Told::ReadFromStart),
            ),
            Kafka => Runs(Outcome::once().told(Told::TopicMadeAgain)),
        },
        RestOfRotatedAfterRestart => match source {
            File => Runs(Outcome::once().told(Told::ReadFromStart)),
            WholeFile => Runs(Outcome::once().told(Told::ReadFromStart)),
            SyslogSpool => Behind(RenamedAfterHandBack),
            Kafka => NotApplicable(NO_PATHS),
        },
        // Of the files the source keeps a descriptor on. One past the limit is
        // read no further, and named (`CrowdRenamedAfterHandBack`).
        RenamedBeforeItWasRead => match source {
            File | WholeFile => Runs(Outcome::once().told(Told::ReadFromStart)),
            SyslogSpool => gap(NEVER_READ, never_read()),
            Kafka => NotShown(
                "a running consumer fetches new records before this table can remove them. The \
                 live Kafka suite removes them behind a full pass, and the loss is counted",
            ),
        },
        RemovedWhileStopped => match source {
            File | WholeFile => gap(
                "a file renamed while the engine was stopped is found and named at the start, and \
                 the lines never read of it are not read",
                never_read().told(Told::LeftBehind),
            ),
            SyslogSpool => gap(NEVER_READ, never_read()),
            Kafka => AcceptedLoss(
                "the broker removed the records before they were read (#361)",
                Outcome::once()
                    .lost_for_good(&["unread"])
                    .told(Told::Removed),
            ),
        },
        StoreUnreadableAtStart => match source {
            File | SyslogSpool | Kafka => Runs(
                Outcome::once()
                    .told(Told::WaitsForTheStore)
                    .told(Told::KeyOfItsOwn),
            ),
            WholeFile => Repeats(
                "a whole file is read again in one piece, which nothing proves to start with the \
                 bytes of the lower batch: both are committed",
                Outcome::once()
                    .twice(&["first"])
                    .told(Told::WaitsForTheStore)
                    .told(Told::KeyOfItsOwn),
            ),
        },
        StoreUnreadableAndSourceGone => match source {
            File | WholeFile | SyslogSpool => Runs(
                Outcome::once()
                    .told(Told::WaitsForTheStore)
                    .told(Told::NoFile)
                    .then_told(Told::NoFile),
            ),
            Kafka => gap(
                "records that a VERIFIED batch holds are called removed before they were read",
                Outcome::once()
                    .told(Told::WaitsForTheStore)
                    .told(Told::KeyOfItsOwn)
                    .told(Told::Removed),
            ),
        },
        ObjectMissingAfterTheStart => match source {
            File | WholeFile | SyslogSpool => AcceptedLoss(
                "neither the store nor the source has the range",
                Outcome::once()
                    .lost_for_good(&["second"])
                    .refused(1)
                    .told(Told::WaitsForTheStore)
                    .told(Told::BadObject)
                    .told(Told::NoFile)
                    .then_refused(1)
                    .then_told(Told::NoFile),
            ),
            Kafka => AcceptedLoss(
                "neither the store nor the broker has the range",
                Outcome::once()
                    .lost_for_good(&["second"])
                    .refused(1)
                    .told(Told::WaitsForTheStore)
                    .told(Told::BadObject)
                    .told(Told::KeyOfItsOwn)
                    .told(Told::Removed),
            ),
        },
        StoreAwayThenSourceGone => match source {
            File | SyslogSpool => Runs(
                Outcome::once()
                    .told(Told::WaitsForTheStore)
                    .told(Told::KeyOfItsOwn)
                    .then_told(Told::NoFile),
            ),
            WholeFile => Repeats(
                "the engine still has the deleted file open and reads it again in one piece, \
                 which nothing proves to start with the bytes of the lower batch: both are \
                 committed",
                Outcome::once()
                    .twice(&["first", "second"])
                    .told(Told::WaitsForTheStore)
                    .told(Told::KeyOfItsOwn)
                    .then_told(Told::NoFile),
            ),
            Kafka => gap(
                "records that a VERIFIED batch holds are called removed before they were read",
                Outcome::once()
                    .told(Told::WaitsForTheStore)
                    .told(Told::KeyOfItsOwn)
                    .told(Told::Removed),
            ),
        },
        SeekFails => match source {
            File | WholeFile | SyslogSpool => {
                NotApplicable("each file is opened and positioned by its own read")
            }
            Kafka => NotShown(
                "one seek that fails ends the pass for every topic; nothing outside the adapter \
                 can make a seek fail",
            ),
        },
    }
}

/// How many sources a backlog scenario has.
const BACKLOG: usize = 8;

/// Run one cell and compare. What is wrong with it, or nothing.
async fn check(source: Source, scenario: Scenario) -> Option<String> {
    let expected = cell(source, scenario);
    let at = format!("{scenario:?} / {source:?}");
    let (gap, want) = match &expected {
        NotApplicable(why) => {
            println!("source_matrix | {at} | not applicable: {why}");
            return None;
        }
        ByDecision(why) => {
            println!("source_matrix | {at} | by decision: {why}");
            return None;
        }
        Behind(gap) => {
            println!("source_matrix | {at} | behind the gap of {gap:?}");
            return None;
        }
        NotShown(why) => {
            println!("source_matrix | {at} | NOT SHOWN: {why}");
            return None;
        }
        Runs(want) | Repeats(_, want) | AcceptedLoss(_, want) => (None, want),
        KnownGap { finding, wrong } => (Some(*finding), wrong),
    };
    if scenario.closes_a_path() && no_mode_stops_us() {
        println!("source_matrix | {at} | NOT RUN: this user opens a file whatever its mode");
        return None;
    }
    let started = Instant::now();
    // Boxed: the future of a whole engine is large, and a test's stack is not.
    let got = Box::pin(observe(source, scenario, true)).await;
    let took = started.elapsed().as_millis();
    println!("source_matrix | {at} | {got:?} | gap: {gap:?} | {took} ms");
    if &got != want {
        return Some(match gap {
            Some(finding) => format!(
                "{at}: the known gap ({finding}) no longer gives the result it is declared with. \
                 If it is fixed, make the cell `Runs`.\n  declared {want:?}\n  observed {got:?}"
            ),
            None => format!("{at}:\n  expected {want:?}\n  observed {got:?}"),
        });
    }
    if gap.is_some() {
        let control = Box::pin(observe(source, scenario, false)).await;
        println!("source_matrix | {at} | without the fault: {control:?}");
        if !control.is_clean() {
            return Some(format!(
                "{at}: the steps without the fault do not archive every line once, so what the \
                 gap shows may be the setup's: {control:?}"
            ));
        }
    }
    None
}

/// An engine on one source, what was written to that source, and the store.
struct Rig {
    source: Source,
    dir: tempfile::TempDir,
    cfg: VtopConfig,
    /// Boxed: it is large, and the frame of `observe` has room for each rig.
    engine: Option<Box<Engine>>,
    store: Arc<GatedObjects>,
    /// Every line written that has to be archived, by group.
    written: Vec<(&'static str, String)>,
    logs: CapturedLogs,
    /// How much of `logs`, and of the count of refused ranges, a look has
    /// already told of.
    seen: (usize, u64),
    /// How long an engine waits for a store that does not answer, if not as long
    /// as it does.
    patience: Option<Duration>,
    _capturing: tracing::subscriber::DefaultGuard,
    #[cfg(feature = "kafka")]
    topics: live::Topics,
}

impl Rig {
    /// `patterns` are names in the rig's directory.
    async fn new(
        source: Source,
        tag: &str,
        patterns: &[&str],
        adjust: impl FnOnce(&mut VtopConfig),
    ) -> Self {
        telemetry::init().unwrap();
        let (logs, _capturing) = CapturedLogs::start();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("src")).unwrap();
        let paths: Vec<String> = patterns
            .iter()
            .map(|p| {
                dir.path()
                    .join("src")
                    .join(p)
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &format!("sqlite://{}", dir.path().join("state.db").display()),
            paths.clone(),
            "mock",
        );
        // The objects are read back as text.
        cfg.compression.kind = vtop_core::types::CompressionType::None;
        // Nothing is sealed for its age: a scenario seals.
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.engine.tenant = format!("matrix-{source:?}-{tag}").to_lowercase();
        #[cfg(feature = "kafka")]
        let topics = live::Topics::new();
        match source {
            Source::File => {}
            Source::WholeFile => cfg.sources.file.as_mut().unwrap().whole_file = true,
            Source::SyslogSpool => {
                cfg.sources.file = None;
                cfg.sources.syslog_spool = Some(vtop_core::config::SyslogSpoolConfig {
                    enabled: true,
                    paths,
                });
            }
            Source::Kafka => {
                cfg.sources.file = None;
                cfg.batching.source_poll_wait_ms = 500;
                #[cfg(feature = "kafka")]
                {
                    cfg.sources.kafka = Some(topics.source_config());
                }
            }
        }
        adjust(&mut cfg);
        let mut rig = Self {
            source,
            dir,
            cfg,
            engine: None,
            store: GatedObjects::new(),
            written: Vec::new(),
            logs,
            seen: (0, 0),
            patience: None,
            _capturing,
            #[cfg(feature = "kafka")]
            topics,
        };
        rig.start().await;
        rig
    }

    async fn start(&mut self) {
        let engine = self.new_engine().await;
        self.recover(engine).await;
    }

    /// Start, with `meanwhile` between the recognition of the files and the
    /// recovery of the rows.
    async fn start_and(&mut self, meanwhile: impl FnOnce() + Send + 'static) {
        let mut engine = self.new_engine().await;
        let ledger = FaultyLedger::install(&mut engine, &[]).await;
        *ledger.at_claim.lock().unwrap() = Some(Box::new(meanwhile));
        self.recover(engine).await;
        let changed = ledger.at_claim.lock().unwrap().is_none();
        assert!(changed, "no change was made while the engine started");
    }

    async fn new_engine(&self) -> Box<Engine> {
        assert!(self.engine.is_none(), "one engine at a time");
        self.make_engine().await
    }

    /// A second process of the engine, started while the first runs.
    async fn another(&self) -> Box<Engine> {
        let mut engine = self.make_engine().await;
        Box::pin(engine.recover()).await.unwrap();
        engine
    }

    async fn make_engine(&self) -> Box<Engine> {
        let made = Box::pin(Engine::new(
            self.cfg.clone(),
            StreamsConfig { streams: vec![] },
        ))
        .await;
        let mut engine = Box::new(made.unwrap());
        engine.backend = self.store.clone();
        if let Some(patience) = self.patience {
            engine.late.wait_only(patience);
        }
        engine
    }

    async fn recover(&mut self, mut engine: Box<Engine>) {
        Box::pin(engine.recover()).await.unwrap();
        self.engine = Some(engine);
    }

    fn stop(&mut self) {
        drop(self.engine.take().expect("running"));
    }

    fn engine(&mut self) -> &mut Engine {
        self.engine.as_mut().expect("running")
    }

    /// The path `name` in the source directory.
    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join("src").join(name)
    }

    /// Append `lines` new lines of `len` bytes, newline included, to `name`: a
    /// file, or the topic that stands for it.
    async fn write_lines(&mut self, name: &str, group: &'static str, lines: usize, len: usize) {
        let from = self.written.len();
        for n in from..from + lines {
            let line = format!("{group} {n:04} ");
            let line = format!("{line}{}", "x".repeat((len - 1).saturating_sub(line.len())));
            self.written.push((group, line));
        }
        let new: Vec<String> = self.written[from..]
            .iter()
            .map(|(_, l)| l.clone())
            .collect();
        if self.source == Source::Kafka {
            #[cfg(feature = "kafka")]
            self.topics.produce(name, &new).await;
        } else {
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(self.path(name))
                .unwrap();
            writeln!(file, "{}", new.join("\n")).unwrap();
        }
    }

    async fn write(&mut self, name: &str, group: &'static str, lines: usize) {
        self.write_lines(name, group, lines, 20).await;
    }

    async fn rows(&self) -> Vec<BatchRecord> {
        self.engine
            .as_ref()
            .expect("running")
            .store
            .list_batches()
            .await
            .unwrap()
    }

    async fn failed_rows(&self) -> usize {
        self.rows()
            .await
            .iter()
            .filter(|r| matches!(r.state, BatchState::Failed | BatchState::ReplayRequired))
            .count()
    }

    /// The store refuses `batches` puts, and a pass seals exactly that many
    /// batches. `change` is made once all of them have been read and none has
    /// settled, or not at all; the last thing before it returns, every one of
    /// them has failed and been handed back.
    async fn fail_batches(&mut self, batches: usize, change: Option<Box<dyn FnOnce() + '_>>) {
        let failed = self.failed_rows().await;
        let before = self.rows().await.len();
        // The gate of an earlier call is open, and the first one counts.
        self.store.gates.lock().unwrap().clear();
        for _ in 0..batches {
            self.store.refuse_once("");
        }
        let gate = change.is_some().then(|| self.store.gate(""));
        let source_type = self.source.source_type();
        let ledger = self.engine().store.clone();
        let sealed = ledger.clone();
        let changing = async {
            let (Some(gate), Some(change)) = (gate, change) else {
                return;
            };
            while ledger.list_batches().await.unwrap().len() < before + batches {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            change();
            gate.add_permits(1_000_000);
        };
        let engine = self.engine.as_mut().expect("running");
        let running = async {
            // A Kafka poll may come back empty before the first records do.
            while sealed.list_batches().await.unwrap().len() < before + batches {
                let _ = Box::pin(engine.run_source(source_type.clone(), true)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(running, changing)
        })
        .await
        .expect("the batches were not sealed and settled");
        assert_eq!(
            self.failed_rows().await,
            failed + batches,
            "every batch of the pass failed"
        );
    }

    /// Forced passes until nothing more is to come. Errors are passed over, as
    /// the run loop does.
    async fn settle(&mut self) {
        let source_type = self.source.source_type();
        // Files answer at once, and eight passes are more than a scenario
        // needs. A broker does not: until every line is there, and a little
        // longer for what may come twice, or for as long as it may take. A
        // topic made again is left alone for five seconds first.
        let (least, longest) = match self.source {
            Source::File | Source::WholeFile | Source::SyslogSpool => (8, Duration::ZERO),
            Source::Kafka => (3, Duration::from_secs(30)),
        };
        let began = Instant::now();
        let mut passes = 0;
        while passes < least || (began.elapsed() < longest && !self.lines_lost().await.is_empty()) {
            let _ = Box::pin(self.engine().run_source(source_type.clone(), true)).await;
            passes += 1;
        }
    }

    /// The lines of the objects that committed rows name, and how many
    /// objects each is in.
    async fn archived(&self) -> BTreeMap<String, usize> {
        let mut objects = BTreeSet::new();
        for row in self.rows().await {
            if row.state == BatchState::SourceCommitted {
                objects.insert(row.object_uri.expect("a committed row names its object"));
            }
        }
        let mut lines = BTreeMap::new();
        for uri in objects {
            let body = self.store.inner.get_object(&uri).await.unwrap();
            for line in String::from_utf8(body).unwrap().lines() {
                *lines.entry(line.to_owned()).or_insert(0) += 1;
            }
        }
        for line in lines.keys() {
            assert!(
                self.written.iter().any(|(_, written)| written == line),
                "archived, and never written: {line:?}"
            );
        }
        lines
    }

    /// The groups with a line whose number of copies `is` true for.
    async fn groups(&self, is: impl Fn(usize) -> bool) -> Vec<String> {
        let archived = self.archived().await;
        let mut groups: Vec<(&str, usize, usize)> = Vec::new();
        for (group, line) in &self.written {
            let hit = usize::from(is(archived.get(line).copied().unwrap_or(0)));
            match groups.iter_mut().find(|(g, ..)| g == group) {
                Some((_, hits, of)) => {
                    *hits += hit;
                    *of += 1;
                }
                None => groups.push((group, hit, 1)),
            }
        }
        groups
            .into_iter()
            .filter(|(_, hits, _)| *hits > 0)
            .map(|(group, hits, of)| {
                if hits == of {
                    group.to_owned()
                } else {
                    format!("{group} ({hits} of {of})")
                }
            })
            .collect()
    }

    async fn lines_lost(&self) -> Vec<String> {
        self.groups(|copies| copies == 0).await
    }

    /// Replays of this rig's source the engine has counted as refused.
    fn refused(&self) -> u64 {
        counter_value(
            "vtop_source_replay_refused_total",
            &[("tenant", self.cfg.engine.tenant.as_str())],
        )
    }

    /// What the engine told its operator since this was last asked.
    fn heard(&mut self) -> Heard {
        let (lines, refused) = (self.logs.lines(), self.refused());
        let (from, counted) = std::mem::replace(&mut self.seen, (lines.len(), refused));
        let mut heard = Heard {
            refused: refused - counted,
            ..Heard::default()
        };
        for line in &lines[from..] {
            let has = |phrases: &[&str]| phrases.iter().any(|phrase| line.contains(phrase));
            let mut told = Told::ALL.iter().filter(|told| has(told.phrases()));
            if let Some(told) = told.next() {
                heard.told.insert(*told);
            } else if !has(ROUTINE) && !is_queue_for_the_ledger(line) {
                heard.other.push(line.clone());
            }
        }
        heard
    }

    /// What this run of the engine leaves.
    async fn look(&mut self) -> Outcome {
        Outcome {
            lost: self.lines_lost().await,
            twice: self.groups(|copies| copies > 1).await,
            heard: self.heard(),
            ..Outcome::default()
        }
    }

    /// Let the engine settle, look; restart it, let it settle, look again.
    async fn outcome(mut self) -> Outcome {
        self.over_a_restart().await
    }

    async fn over_a_restart(&mut self) -> Outcome {
        self.settle().await;
        let first = self.look().await;
        self.stop();
        self.start().await;
        self.settle().await;
        let last = self.look().await;
        Outcome {
            lost: first.lost,
            lost_after_restart: last.lost,
            twice: last.twice,
            heard: first.heard,
            heard_after_restart: last.heard,
            ..Outcome::default()
        }
    }

    /// Passes against a store that takes nothing, until the engine reads no
    /// more or holds everything: how many sources' worth of records it held at
    /// most, when that is over its budget and the one read a pass always takes.
    async fn held_over_bound(&mut self, sources: usize) -> Option<usize> {
        let source_type = self.source.source_type();
        let each = self.written.iter().map(|(_, l)| l.len()).sum::<usize>() / sources;
        let gate = self.store.gate("");
        let mut most = 0;
        for _ in 0..20 {
            // A pass over a full engine waits for a batch, and none ends here.
            if self.engine().inflight_is_full(&source_type) || most >= sources {
                break;
            }
            let _ = Box::pin(self.engine().run_source(source_type.clone(), false)).await;
            let engine = self.engine();
            let buffered: usize = engine.pending.values().map(|b| b.batcher.byte_len()).sum();
            let held = buffered + engine.inflight_bytes(&source_type);
            most = most.max((held + each / 2) / each);
        }
        assert!(most > 0, "the passes read nothing");
        let bound = self.engine().inflight_byte_budget() / each + 1;
        gate.add_permits(1_000_000);
        (most > bound).then_some(most)
    }
}

impl Scenario {
    /// Whether it takes a path's mode away ([`lock_out`]).
    fn closes_a_path(self) -> bool {
        use Scenario::*;
        matches!(
            self,
            UnreadableAtHandBack
                | DirectoryClosedAtHandBack
                | CrowdUnreadableAtHandBack
                | CommittedPastWhileUnreadable
                | RotatedAndUnreadableAtStart
                | LowerCommitNotRecordedAndUnreadable
                | RewrittenAndCommitNotRecordedAndUnreadable
        )
    }
}

/// Whether this user may open a file of mode 000, as root may in a container:
/// a path cannot be closed to it. A scenario that is not in
/// [`Scenario::closes_a_path`] fails in [`lock_out`] then.
fn no_mode_stops_us() -> bool {
    use std::os::unix::fs::PermissionsExt;
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::set_permissions(file.path(), std::fs::Permissions::from_mode(0o000)).unwrap();
    std::fs::File::open(file.path()).is_ok()
}

/// Make `path` unreadable, and prove it.
fn lock_out(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o000)).unwrap();
    let error = std::fs::File::open(path).expect_err("this user opens a path of mode 000");
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
}

fn let_in(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let mode = if path.is_dir() { 0o755 } else { 0o644 };
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// Rename `path` to `path.1`, as rotation does.
fn rotate(path: &Path) {
    std::fs::rename(path, format!("{}.1", path.display())).unwrap();
}

/// The name of the `n`th source of a scenario with many.
fn nth(n: usize) -> String {
    format!("app-{n:03}.log")
}

/// Run `scenario` on `source` and say what became of the lines. Without
/// `fault` the steps are the same but for the one the scenario is named after.
async fn observe(source: Source, scenario: Scenario, fault: bool) -> Outcome {
    let tag = format!("{scenario:?}-{fault}");
    let none = |_: &mut VtopConfig| {};
    let two_lines = |cfg: &mut VtopConfig| cfg.batching.max_records = 2;
    match scenario {
        Scenario::RenamedWhileUploading | Scenario::RenamedToMatchedName => {
            let pattern = match scenario {
                Scenario::RenamedToMatchedName => "app.log*",
                _ => APP,
            };
            let mut rig = Rig::new(source, &tag, &[pattern], none).await;
            rig.write(APP, "failed", 2).await;
            let path = rig.path(APP);
            let change = Box::new(move || {
                if fault {
                    rotate(&path);
                }
            });
            rig.fail_batches(1, Some(change)).await;
            rig.write(APP, "new", 2).await;
            rig.outcome().await
        }
        Scenario::RenamedAfterHandBack => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            assert_eq!(rig.refused(), 0, "the range was handed back");
            if fault {
                rotate(&rig.path(APP));
            }
            rig.write(APP, "new", 2).await;
            rig.outcome().await
        }
        Scenario::CrowdRenamedAfterHandBack | Scenario::CrowdRenamedWhileStopped => {
            let stopped = scenario == Scenario::CrowdRenamedWhileStopped;
            let mut rig = Rig::new(source, &tag, &["app-*.log"], none).await;
            for n in 0..CROWD {
                rig.write(&nth(n), "failed", 1).await;
            }
            rig.fail_batches(CROWD, None).await;
            assert_eq!(rig.refused(), 0, "every range was handed back");
            if stopped {
                rig.stop();
            }
            for n in 0..CROWD {
                if fault {
                    rotate(&rig.path(&nth(n)));
                }
                rig.write(&nth(n), "new", 1).await;
            }
            if stopped {
                rig.start().await;
            }
            rig.outcome().await
        }
        Scenario::UnreadableAtHandBack
        | Scenario::DirectoryClosedAtHandBack
        | Scenario::CrowdUnreadableAtHandBack => {
            let files = match scenario {
                Scenario::CrowdUnreadableAtHandBack => CROWD,
                _ => 1,
            };
            let mut rig = Rig::new(source, &tag, &["app-*.log"], none).await;
            for n in 0..files {
                rig.write(&nth(n), "failed", 1).await;
            }
            let paths: Vec<PathBuf> = match scenario {
                Scenario::DirectoryClosedAtHandBack => vec![rig.dir.path().join("src")],
                _ => (0..files).map(|n| rig.path(&nth(n))).collect(),
            };
            let locked = paths.clone();
            let change = Box::new(move || {
                if fault {
                    locked.iter().for_each(|path| lock_out(path));
                }
            });
            rig.fail_batches(files, Some(change)).await;
            paths.iter().for_each(|path| let_in(path));
            for n in 0..files {
                rig.write(&nth(n), "later", 1).await;
            }
            rig.outcome().await
        }
        Scenario::CommittedPastWhileUnreadable => {
            let mut rig = Rig::new(source, &tag, &[APP], |cfg| cfg.batching.max_records = 2).await;
            Box::pin(rig.leave_behind(APP, "failed", 2, "above", fault)).await;
            // That the file cannot be read meanwhile is said too.
            let mut before = rig.heard();
            before.other.retain(|l| !l.contains("skipping this cycle"));
            rig.stop();
            let_in(&rig.path(APP));
            rig.start().await;
            rig.write(APP, "new", 2).await;
            let mut outcome = rig.outcome().await;
            outcome.heard.refused += before.refused;
            outcome.heard.told.append(&mut before.told);
            outcome.heard.other.append(&mut before.other);
            outcome
        }
        Scenario::RotatedAndUnreadableAtStart => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "failed", 4).await;
            rig.fail_batches(1, None).await;
            rig.stop();
            let rotated = rig.path("app.log.1");
            if fault {
                rotate(&rig.path(APP));
                lock_out(&rotated);
            }
            rig.start().await;
            if fault {
                let_in(&rotated);
            }
            rig.write(APP, "new", 2).await;
            rig.outcome().await
        }
        Scenario::StoppedAfterRecovery => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            for _ in 0..if fault { 2 } else { 1 } {
                rig.stop();
                rig.start().await;
            }
            rig.write(APP, "new", 2).await;
            rig.outcome().await
        }
        Scenario::CopyTruncated => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "failed", 2).await;
            let path = rig.path(APP);
            let change = Box::new(move || {
                if fault {
                    std::fs::copy(&path, format!("{}.1", path.display())).unwrap();
                    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
                    file.set_len(0).unwrap();
                }
            });
            rig.fail_batches(1, Some(change)).await;
            rig.write(APP, "new", 1).await;
            rig.outcome().await
        }
        Scenario::RewrittenKeepingFirstPage => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            // 4,200 bytes, over the page a fingerprint covers.
            rig.write_lines(APP, "page", 42, 100).await;
            let page = std::fs::read(rig.path(APP)).unwrap();
            assert!(page.len() > ContentFingerprint::MAX_LEN);
            rig.write(APP, "old", 4).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new());
            if fault {
                use std::os::unix::fs::MetadataExt;
                let inode = std::fs::metadata(rig.path(APP)).unwrap().ino();
                std::fs::write(rig.path(APP), page).unwrap();
                assert_eq!(std::fs::metadata(rig.path(APP)).unwrap().ino(), inode);
            }
            rig.write(APP, "fresh", 8).await;
            rig.outcome().await
        }
        Scenario::RenamedWhileRunning | Scenario::RenamedWhileStopped => {
            let stopped = scenario == Scenario::RenamedWhileStopped;
            let mut rig = Rig::new(source, &tag, &["app.log*"], none).await;
            rig.write(APP, "archived", 2).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new());
            if stopped {
                rig.stop();
            }
            if fault {
                rotate(&rig.path(APP));
            }
            rig.write(APP, "new", 2).await;
            if stopped {
                rig.start().await;
            }
            rig.outcome().await
        }
        Scenario::CopiedWhileStopped => {
            let mut rig = Rig::new(source, &tag, &["app.log*"], none).await;
            rig.write(APP, "archived", 4).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new());
            rig.stop();
            rig.write(APP, "unread", 2).await;
            if fault {
                std::fs::copy(rig.path(APP), rig.path("app.log.1")).unwrap();
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .open(rig.path(APP))
                    .unwrap();
                file.set_len(0).unwrap();
            }
            rig.write(APP, "new", 1).await;
            rig.start().await;
            rig.outcome().await
        }
        Scenario::CopiedAndStartedAgain => {
            let mut rig = Rig::new(source, &tag, &["app.log*"], none).await;
            rig.write(APP, "archived", 4).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new());
            rig.stop();
            if fault {
                std::fs::copy(rig.path(APP), rig.path("app.log.1")).unwrap();
                let file = std::fs::OpenOptions::new()
                    .write(true)
                    .open(rig.path(APP))
                    .unwrap();
                file.set_len(0).unwrap();
            }
            rig.write(APP, "new", 1).await;
            for _ in 0..2 {
                rig.start().await;
                rig.settle().await;
                rig.stop();
            }
            rig.start().await;
            rig.outcome().await
        }
        Scenario::CopyOverALostRange
        | Scenario::CopyOverALostRangeReplaced
        | Scenario::CopyOverALostRangeUnfinished => {
            let matched = scenario == Scenario::CopyOverALostRangeUnfinished;
            let pattern = if matched { "app.log*" } else { APP };
            let replaced = scenario != Scenario::CopyOverALostRange;
            let mut rig = Rig::new(source, &tag, &[pattern], two_lines).await;
            Box::pin(rig.lose_a_range(replaced, fault)).await;
            rig.start().await;
            if scenario == Scenario::CopyOverALostRange {
                rig.write(APP, "new", 2).await;
            }
            rig.outcome().await
        }
        Scenario::TwoPatterns => {
            let patterns: &[&str] = if fault { &[APP, "*.log"] } else { &[APP] };
            let mut rig = Rig::new(source, &tag, patterns, none).await;
            // Two passes over a file that grows, and nothing sealed between
            // them: windows cut apart. Two equal windows would be one object.
            rig.write(APP, "archived", 2).await;
            let _ = Box::pin(rig.engine().run_source(source.source_type(), false)).await;
            rig.write(APP, "later", 2).await;
            rig.outcome().await
        }
        Scenario::HardLink => {
            let mut rig = Rig::new(source, &tag, &["*.log"], none).await;
            rig.write(APP, "archived", 2).await;
            if fault {
                std::fs::hard_link(rig.path(APP), rig.path("link.log")).unwrap();
            }
            rig.outcome().await
        }
        Scenario::LowerWindowFailsFirst | Scenario::UpperWindowFailsFirst => {
            let mut rig = Rig::new(source, &tag, &[APP], |cfg| {
                // A whole file's read is one record.
                cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
            })
            .await;
            // Each window's puts, by where it starts in the object's name: two
            // lines of 20 bytes, or two records. Which failure settles first
            // decides what is read again, so the test says which.
            let starts = match source {
                Source::File | Source::WholeFile | Source::SyslogSpool => ["-b0-", "-b40-"],
                Source::Kafka => ["-p0-0-", "-p0-2-"],
            };
            let [lower, upper] = starts.map(|start| {
                if fault {
                    rig.store.refuse_once(start);
                }
                rig.store.gate(start)
            });
            for (window, group) in ["first", "second"].into_iter().enumerate() {
                rig.write(APP, group, 2).await;
                rig.passes_until("a window is sealed", |rows| rows.len() == window + 1)
                    .await;
            }
            let failed = |rows: &[BatchRecord]| {
                let failed = |r: &&BatchRecord| {
                    matches!(r.state, BatchState::Failed | BatchState::ReplayRequired)
                };
                rows.iter().filter(failed).count()
            };
            if !fault {
                lower.add_permits(1_000_000);
                upper.add_permits(1_000_000);
                return rig.outcome().await;
            }
            if scenario == Scenario::LowerWindowFailsFirst {
                lower.add_permits(1_000_000);
                // The row says FAILED before the engine has the failure: only
                // a third row shows that the lower window went back first.
                rig.passes_until("the lower window failed and is read again", |rows| {
                    failed(rows) == 1 && rows.len() > 2
                })
                .await;
                upper.add_permits(1_000_000);
            } else {
                upper.add_permits(1_000_000);
                rig.passes_until("the upper window failed and is read again", |rows| {
                    failed(rows) == 1 && rows.len() == 3
                })
                .await;
                lower.add_permits(1_000_000);
            }
            rig.passes_until("both windows failed", |rows| failed(rows) == 2)
                .await;
            rig.outcome().await
        }
        Scenario::LowerCommitNotRecorded
        | Scenario::LowerCommitNotRecordedAndNoAnswer
        | Scenario::LowerCommitNotRecordedAndUnreadable
        | Scenario::LowerCommitNotRecordedAndStoreUnreadable => {
            let mut rig = Rig::new(source, &tag, &[APP], |cfg| {
                // A whole file's read is one record.
                cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
            })
            .await;
            let starts = match source {
                Source::File | Source::WholeFile | Source::SyslogSpool => ["-b0-", "-b40-"],
                Source::Kafka => ["-p0-0-", "-p0-2-"],
            };
            let [lower, upper] = starts.map(|start| rig.store.gate(start));
            for (window, group) in ["first", "second"].into_iter().enumerate() {
                rig.write(APP, group, 2).await;
                rig.passes_until("a window is sealed", |rows| rows.len() == window + 1)
                    .await;
            }
            if fault {
                let refused = [LedgerWrite::To(BatchState::SourceCommitted)];
                FaultyLedger::install(rig.engine(), &refused).await;
            }
            let are =
                |rows: &[BatchRecord], state| rows.iter().filter(|r| r.state == state).count();
            // The upper one is ready when the lower one is, so one pass has both.
            upper.add_permits(1_000_000);
            rig.passes_until("the upper window is verified", |rows| {
                are(rows, BatchState::Verified) == 1
            })
            .await;
            lower.add_permits(1_000_000);
            rig.passes_until("a window is committed", |rows| {
                are(rows, BatchState::SourceCommitted) > 0
            })
            .await;
            if fault {
                let mut rows = rig.rows().await;
                rows.sort_by_key(|row| start_position(&row.progress_start));
                let states: Vec<BatchState> = rows.iter().map(|row| row.state).collect();
                let want = [BatchState::Verified, BatchState::SourceCommitted];
                assert_eq!(
                    states, want,
                    "the lower one is not recorded, the upper one is"
                );
            }
            rig.stop();
            // Cut anew, a range that is read again is in another object.
            rig.cfg.batching.max_records = 100;
            rig.write(APP, "later", 1).await;
            let path = rig.path(APP);
            let closed = fault && scenario == Scenario::LowerCommitNotRecordedAndUnreadable;
            if closed {
                lock_out(&path);
            }
            let mut engine = rig.new_engine().await;
            if fault && scenario == Scenario::LowerCommitNotRecordedAndNoAnswer {
                FaultyLedger::install(&mut engine, &[LedgerWrite::Order]).await;
            }
            if fault && scenario == Scenario::LowerCommitNotRecordedAndStoreUnreadable {
                rig.recover_unread(engine).await;
            } else {
                rig.recover(engine).await;
            }
            if closed {
                let_in(&path);
            }
            rig.outcome().await
        }
        Scenario::RewrittenAndCommitNotRecorded
        | Scenario::RewrittenAndCommitNotRecordedAndUnreadable
        | Scenario::RewrittenAndNoAnswer
        | Scenario::RewrittenAndKilled
        | Scenario::RewrittenAndTwoNotRecorded
        | Scenario::RewrittenAndStoreUnreadable
        | Scenario::RewrittenTwiceAndStoreUnreadable => {
            let killed = fault && scenario == Scenario::RewrittenAndKilled;
            let is_unread = matches!(
                scenario,
                Scenario::RewrittenAndStoreUnreadable | Scenario::RewrittenTwiceAndStoreUnreadable
            );
            let both = matches!(
                scenario,
                Scenario::RewrittenAndTwoNotRecorded | Scenario::RewrittenTwiceAndStoreUnreadable
            );
            let mut rig = Rig::new(source, &tag, &[APP], |cfg| {
                if scenario == Scenario::RewrittenAndKilled {
                    // All of the new content, so that a pass seals it by itself.
                    cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 44 };
                }
            })
            .await;
            // 4,200 bytes, over the page a fingerprint covers.
            rig.write_lines(APP, "page", 42, 100).await;
            let page = std::fs::read(rig.path(APP)).unwrap();
            assert!(page.len() > ContentFingerprint::MAX_LEN);
            // Until the engine is stopped, or once.
            let refused = [LedgerWrite::To(BatchState::SourceCommitted); 1_000];
            if both {
                rig.settle().await;
                if fault {
                    FaultyLedger::install(rig.engine(), &refused).await;
                }
            }
            rig.write(APP, "old", 4).await;
            rig.settle().await;
            let lost: &[&str] = if both && fault { &["old"] } else { &[] };
            assert_eq!(rig.lines_lost().await, lost);
            if fault {
                std::fs::write(rig.path(APP), page).unwrap();
                if killed {
                    rig.store.gate("");
                } else if !both {
                    FaultyLedger::install(rig.engine(), &refused[..1]).await;
                }
            }
            rig.write(APP, "fresh", 2).await;
            let made = rig.rows().await.len();
            // The pass that commits it, and none after it.
            let verified = |rows: &[BatchRecord]| {
                let last = rows.iter().max_by(|a, b| a.created_at.cmp(&b.created_at));
                last.is_some_and(|row| {
                    rows.len() > 1
                        && end_position(&row.progress_end) == 4_240
                        && (row.state == BatchState::Verified) != killed
                })
            };
            let source_type = source.source_type();
            if killed {
                rig.passes_until("it is on the wire", |rows| rows.len() > made)
                    .await;
            }
            for _ in 0..20 {
                if !fault || verified(&rig.rows().await) {
                    break;
                }
                let _ = Box::pin(rig.engine().run_source(source_type.clone(), true)).await;
            }
            assert!(
                !fault || verified(&rig.rows().await),
                "{:?}",
                rig.rows().await
            );
            let rows = rig.rows().await;
            let waiting = rows.iter().filter(|r| r.state == BatchState::Verified);
            assert_eq!(
                waiting.count(),
                usize::from(fault && !killed) + usize::from(fault && both),
                "{rows:?}"
            );
            rig.stop();
            rig.store.gates.lock().unwrap().clear();
            // From 4,240 to 4,440, over the 4,280 that were archived before.
            rig.write(APP, "later", 10).await;
            let mut engine = rig.new_engine().await;
            if fault && scenario == Scenario::RewrittenAndNoAnswer {
                FaultyLedger::install(&mut engine, &[LedgerWrite::Copies]).await;
            }
            let path = rig.path(APP);
            let closed = fault && scenario == Scenario::RewrittenAndCommitNotRecordedAndUnreadable;
            if closed {
                lock_out(&path);
            }
            if fault && is_unread {
                rig.recover_unread(engine).await;
            } else {
                rig.recover(engine).await;
            }
            if closed {
                let_in(&path);
            }
            rig.outcome().await
        }
        Scenario::GrownBeforeReRead => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            rig.write(APP, "later", 2).await;
            rig.settle().await;
            // One object holds the failed range and nothing else.
            let as_cut = rig.has_object_of("failed").await;
            let outcome = rig.outcome().await;
            if as_cut {
                outcome.note(AS_CUT)
            } else {
                outcome
            }
        }
        Scenario::BacklogOverBound => {
            let mut rig = Rig::new(source, &tag, &["app-*.log"], |cfg| {
                cfg.batching.max_bytes = 2_000;
                cfg.batching.max_concurrent_batches = if fault { 1 } else { BACKLOG };
            })
            .await;
            for n in 0..BACKLOG {
                rig.write_lines(&nth(n), "waiting", 10, 100).await;
            }
            let over_bound = rig.held_over_bound(BACKLOG).await;
            Outcome {
                over_bound,
                ..rig.outcome().await
            }
        }
        Scenario::ManyRotatedReReads => {
            let mut rig = Rig::new(source, &tag, &["app-*.log"], |cfg| {
                cfg.batching.max_bytes = 2_000;
                cfg.batching.max_concurrent_batches = BACKLOG;
            })
            .await;
            for n in 0..BACKLOG {
                rig.write_lines(&nth(n), "failed", 10, 100).await;
            }
            rig.fail_batches(BACKLOG, None).await;
            if fault {
                for n in 0..BACKLOG {
                    rotate(&rig.path(&nth(n)));
                }
            }
            // Room for two of them from here.
            rig.engine().config.batching.max_concurrent_batches = 1;
            let over_bound = rig.held_over_bound(BACKLOG).await;
            Outcome {
                over_bound,
                ..rig.outcome().await
            }
        }
        Scenario::ProcessOnceDrain => {
            let mut rig = Rig::new(source, &tag, &["app-*.log"], |cfg| {
                if source != Source::Kafka {
                    cfg.batching.source_poll_wait_ms = 5_000;
                }
                cfg.batching.max_records = 4;
            })
            .await;
            rig.engine().file_sources_per_pass = 4;
            let source_type = source.source_type();
            if source == Source::Kafka {
                // One topic of several batches. A Kafka run is one poll, and
                // may find nothing before the first records are there.
                rig.write(APP, "waiting", 11).await;
                let deadline = Instant::now() + Duration::from_secs(60);
                while !rig.lines_lost().await.is_empty() && Instant::now() < deadline {
                    Box::pin(rig.engine().process_once(source_type.clone()))
                        .await
                        .unwrap();
                }
            } else {
                for n in 0..11 {
                    rig.write(&nth(n), "waiting", 1).await;
                }
                Box::pin(rig.engine().process_once(source_type))
                    .await
                    .unwrap();
            }
            let lost = rig.lines_lost().await;
            Outcome {
                lost,
                ..rig.outcome().await
            }
        }
        Scenario::ProcessOnceSlowSource => {
            // Less than a broker takes for a first fetch, as a rule: the
            // requests before the poll can take so long that the records are
            // there by then. The source was not slow then, and it is asked
            // again, on a topic of its own.
            let tries = if fault && source.is_live() { 10 } else { 1 };
            for n in 1.. {
                let mut rig = Rig::new(source, &format!("{tag}-{n}"), &[APP], |cfg| {
                    if fault {
                        cfg.batching.source_poll_wait_ms = 1;
                    }
                })
                .await;
                rig.write(APP, "waiting", 2).await;
                let archived = Box::pin(rig.engine().process_once(source.source_type()))
                    .await
                    .unwrap();
                // The command names a partition that is not read yet, and does
                // not call the topic drained then.
                let waiting = rig.engine().partitions_waiting(&source.source_type());
                let nothing = archived.is_empty() && waiting.is_empty();
                if !nothing && n < tries {
                    println!(
                        "source_matrix | {tag} | try {n}: not taken for drained: {} batches, \
                         waiting {waiting:?}",
                        archived.len()
                    );
                    continue;
                }
                rig.engine().config.batching.source_poll_wait_ms = 500;
                let outcome = rig.outcome().await;
                return if fault && nothing {
                    outcome.note(NOTHING_THERE)
                } else {
                    outcome
                };
            }
            unreachable!("the last try returns")
        }
        Scenario::SealedAtStart => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.stop();
            rig.write(APP, "waiting", 2).await;
            rig.start().await;
            rig.engine().start_catch_up();
            // Unforced, and an hour from any threshold.
            let deadline = Instant::now() + Duration::from_secs(30);
            while !rig.lines_lost().await.is_empty() && Instant::now() < deadline {
                let _ = Box::pin(rig.engine().run_source(source.source_type(), false)).await;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let lost = rig.lines_lost().await;
            Outcome {
                lost,
                ..rig.outcome().await
            }
        }
        Scenario::ReplacedWhileRunning => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "old", 4).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new());
            if fault {
                rig.delete(APP).await;
            }
            rig.write(APP, "fresh", 8).await;
            if source == Source::Kafka && fault {
                rig.passes_until_logged("id changed").await;
            }
            rig.outcome().await
        }
        Scenario::ReplacedWhileStopped => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write_lines(APP, "page", 42, 100).await;
            rig.write(APP, "old", 4).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new());
            rig.stop();
            if fault {
                rig.make_again(APP, "page").await;
            }
            rig.write(APP, "fresh", 8).await;
            rig.start().await;
            rig.outcome().await
        }
        Scenario::ReplacedAfterHandBack => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "failed", 4).await;
            rig.fail_batches(1, None).await;
            if fault {
                rig.delete(APP).await;
            }
            rig.write(APP, "fresh", 8).await;
            if source == Source::Kafka && fault {
                rig.passes_until_logged("id changed").await;
            }
            rig.outcome().await
        }
        Scenario::FirstRangeOpenAtStart => {
            let mut rig = Rig::new(source, &tag, &[APP], |cfg| {
                // A whole file's read is one record.
                cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
            })
            .await;
            rig.write(APP, "archived", 5).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new());
            let before = rig.rows().await.len();
            rig.stop();
            if fault {
                if source == Source::Kafka {
                    rig.delete(APP).await;
                } else {
                    std::fs::write(rig.path(APP), "").unwrap();
                }
                rig.store.gate(match source {
                    Source::File | Source::WholeFile | Source::SyslogSpool => "-b0-",
                    Source::Kafka => "-p0-0-",
                });
            }
            rig.write(APP, "lower", 2).await;
            rig.start().await;
            rig.passes_until("the first range is sealed", |rows| rows.len() == before + 1)
                .await;
            rig.write(APP, "upper", 2).await;
            rig.passes_until("the second range is verified", |rows| {
                let verified = rows.iter().any(|row| row.state == BatchState::Verified);
                rows.len() == before + 2 && (verified || !fault)
            })
            .await;
            if !fault {
                rig.settle().await;
            }
            rig.stop();
            rig.store.gates.lock().unwrap().clear();
            // Longer than the old one was: its length does not tell them apart.
            rig.write(APP, "later", 2).await;
            rig.start().await;
            rig.outcome().await
        }
        Scenario::RestOfRotatedAfterRestart => {
            let mut rig = Rig::new(source, &tag, &[APP], |cfg| {
                // A read ends with the failed range. A whole file is one record.
                cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
            })
            .await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            rig.write(APP, "rest", 2).await;
            if fault {
                rotate(&rig.path(APP));
            }
            let deadline = Instant::now() + Duration::from_secs(60);
            while rig.lines_lost().await.iter().any(|group| group == "failed") {
                assert!(
                    Instant::now() < deadline,
                    "the failed range is not archived"
                );
                let _ = Box::pin(rig.engine().run_source(source.source_type(), true)).await;
            }
            let left = rig.lines_lost().await;
            assert_eq!(
                left.is_empty(),
                source == Source::WholeFile,
                "the engine stops before it has read the rest: {left:?}"
            );
            rig.stop();
            rig.write(APP, "new", 2).await;
            rig.start().await;
            rig.outcome().await
        }
        Scenario::RenamedBeforeItWasRead | Scenario::RemovedWhileStopped => {
            let stopped = scenario == Scenario::RemovedWhileStopped;
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "read", 2).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new());
            if stopped {
                rig.stop();
            }
            rig.write(APP, "unread", 4).await;
            if fault {
                match source {
                    Source::File | Source::WholeFile | Source::SyslogSpool => {
                        rotate(&rig.path(APP));
                    }
                    Source::Kafka => {
                        #[cfg(feature = "kafka")]
                        rig.topics.remove_below(APP, 6).await;
                    }
                }
            }
            rig.write(APP, "new", 2).await;
            if stopped {
                rig.start().await;
            }
            rig.outcome().await
        }
        Scenario::ReadErrorOnReRead => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "failed", 2).await;
            let path = rig.path(APP);
            rig.fail_batches(1, Some(Box::new(move || rotate(&path))))
                .await;
            if fault {
                rig.files()
                    .expect("a file source")
                    .fail_rereads(1, Duration::ZERO);
            }
            rig.write(APP, "new", 2).await;
            rig.outcome().await
        }
        Scenario::StoreUnreadableAtStart
        | Scenario::StoreUnreadableAndSourceGone
        | Scenario::ObjectMissingAfterTheStart => {
            Box::pin(late::observe(source, scenario, &tag, fault)).await
        }
        Scenario::StoreAwayThenSourceGone => Box::pin(late::store_away(source, &tag, fault)).await,
        Scenario::SeekFails => unreachable!("no cell of it runs"),
    }
}

impl Rig {
    /// Keep no descriptor on a file, as one more than the source holds has it.
    fn hold_no_file(&mut self) {
        if let Some(files) = self.files() {
            files.hold_at_most(0);
        }
    }

    /// Descriptors are kept again, on what is read from now on.
    fn make_room(&mut self) {
        if let Some(files) = self.files() {
            files.hold_at_most(8);
        }
    }

    fn files(&mut self) -> Option<&mut FileSource> {
        let files = self.engine().adapters.get_mut(&SourceType::File)?;
        files.as_any_mut().downcast_mut::<FileSource>()
    }

    /// The first two lines of a file are archived, the next two fail while the
    /// file is copied and truncated, and the last one is archived. The engine is
    /// stopped, and its patterns match the copy from now on. `replaced` when new
    /// lines of the file were archived before that. For batches of two lines.
    async fn lose_a_range(&mut self, replaced: bool, fault: bool) {
        let source_type = self.source.source_type();
        let rig = self;
        // The second batch is on the wire, and the last line waits for more
        // until it has failed. A batch that is made before that is held
        // back, and not committed. Each line is read by itself: a read of a
        // whole file is one record.
        let second = "app_log-b40-80";
        let gate = rig.store.gate(second);
        rig.store.refuse_once(second);
        let deadline = Instant::now() + Duration::from_secs(60);
        let groups = ["archived", "archived", "failed", "failed", "above"];
        for (n, group) in groups.into_iter().enumerate() {
            rig.write(APP, group, 1).await;
            while rig.rows().await.len() < n.div_ceil(2)
                || rig.engine().pending.values().all(|b| b.is_empty()) != (n % 2 == 1)
            {
                assert!(Instant::now() < deadline, "line {n} is not read");
                let _ = Box::pin(rig.engine().run_source(source_type.clone(), false)).await;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        if fault {
            for _ in 0..1_000 {
                rig.store.refuse_once("app_log_1");
            }
            std::fs::copy(rig.path(APP), rig.path("app.log.1")).unwrap();
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(rig.path(APP))
                .unwrap();
            file.set_len(0).unwrap();
        }
        gate.add_permits(1_000_000);
        let failed = |row: &BatchRecord| {
            matches!(row.state, BatchState::Failed | BatchState::ReplayRequired)
        };
        // Failed, and settled by the engine. The copy goes on failing.
        let file = format!("{}|", rig.path(APP).display());
        let of_the_file = |batch: &InFlight| batch.unit.contains(&file);
        while !rig.rows().await.iter().any(failed)
            || rig.engine().inflight.values().flatten().any(of_the_file)
        {
            assert!(Instant::now() < deadline, "the second batch has not failed");
            tokio::time::sleep(Duration::from_millis(5)).await;
            let _ = Box::pin(rig.engine().run_source(source_type.clone(), false)).await;
        }
        rig.settle().await;
        let ends = |row: &BatchRecord| end_position(&row.progress_end);
        let rows = rig.rows().await;
        let committed = |row: &&BatchRecord| row.state == BatchState::SourceCommitted;
        assert_eq!(rows.iter().filter(committed).map(ends).max(), Some(100));
        if fault {
            assert!(rig.lines_lost().await.contains(&"failed".to_owned()));
        }
        if replaced {
            rig.write(APP, "new", 2).await;
            rig.settle().await;
        }
        rig.stop();
        rig.store.refused.lock().unwrap().clear();
        let paths = vec![rig.path("app.log*").to_string_lossy().into_owned()];
        if let Some(spool) = &mut rig.cfg.sources.syslog_spool {
            spool.paths = paths;
        } else {
            rig.cfg.sources.file.as_mut().unwrap().paths = paths;
        }
    }

    /// `lines` lines of `group` are a batch that fails while `name` cannot be
    /// opened, and one line of `above`, read before that, is committed. The
    /// file stays closed. `lines` is what the engine seals a batch at. Without
    /// `fault` the file stays open.
    async fn leave_behind(
        &mut self,
        name: &str,
        group: &'static str,
        lines: usize,
        above: &'static str,
        fault: bool,
    ) {
        self.hold_no_file();
        let failed = self.failed_rows().await;
        let gate = self.fail_next();
        let rows = self.rows().await.len();
        for _ in 0..lines {
            self.write(name, group, 1).await;
            self.pass_unforced().await;
        }
        assert_eq!(self.rows().await.len(), rows + 1, "{group}: one batch");
        let closes = fault.then(|| self.path(name));
        self.commit_past(name, above, failed, gate, closes).await;
        if fault {
            let lost = self.lines_lost().await;
            assert!(lost.iter().any(|g| g == group), "{group} failed: {lost:?}");
        }
    }

    /// The next put is refused, once the gate returned is opened.
    fn fail_next(&mut self) -> Arc<tokio::sync::Semaphore> {
        // The gate of an earlier call is open, and the first one counts.
        self.store.gates.lock().unwrap().clear();
        self.store.refuse_once("");
        self.store.gate("")
    }

    async fn pass_unforced(&mut self) {
        let source_type = self.source.source_type();
        let _ = Box::pin(self.engine().run_source(source_type, false)).await;
    }

    /// Read one line of `above`, lock `closes`, let the batch that waits at
    /// `gate` fail, one more than `failed`, and commit the line.
    async fn commit_past(
        &mut self,
        name: &str,
        above: &'static str,
        failed: usize,
        gate: Arc<tokio::sync::Semaphore>,
        closes: Option<PathBuf>,
    ) {
        let rows = self.rows().await.len();
        self.write(name, above, 1).await;
        self.pass_unforced().await;
        assert_eq!(self.rows().await.len(), rows, "{above}: buffered");
        if let Some(path) = &closes {
            lock_out(path);
        }
        gate.add_permits(1_000_000);
        self.passes_until("the batch failed", |rows| {
            let is_failed = |r: &&BatchRecord| {
                matches!(r.state, BatchState::Failed | BatchState::ReplayRequired)
            };
            rows.iter().filter(is_failed).count() > failed
        })
        .await;
        self.pass_until_none_is_under_way().await;
        let source_type = self.source.source_type();
        let _ = Box::pin(self.engine().run_source(source_type, true)).await;
        if closes.is_some() {
            let lost = self.lines_lost().await;
            assert!(!lost.iter().any(|g| g == above), "{above}: {lost:?}");
        }
    }

    /// Unforced passes until the engine has heard of the end of every batch. A
    /// batch writes its row first, and only then does the engine hear of it.
    async fn pass_until_none_is_under_way(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while self.engine().inflight.values().any(|q| !q.is_empty()) {
            assert!(
                Instant::now() < deadline,
                "a batch is still under way after 60 s"
            );
            self.pass_unforced().await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// Unforced passes until the ledger's rows are as `done` wants them.
    async fn passes_until(&mut self, what: &str, done: impl Fn(&[BatchRecord]) -> bool) {
        let source_type = self.source.source_type();
        for _ in 0..500 {
            if done(&self.rows().await) {
                return;
            }
            let _ = Box::pin(self.engine().run_source(source_type.clone(), false)).await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let mut seen = std::collections::BTreeMap::<String, u32>::new();
        for r in self.rows().await {
            let key = format!("{:?} {}..{}", r.state, start_position(&r.progress_start), end_position(&r.progress_end));
            *seen.entry(key).or_default() += 1;
        }
        let lines: Vec<String> = self.logs.lines().iter().map(|l| l.to_string()).collect();
        for line in lines.iter().take(12).chain(lines.iter().rev().take(14).collect::<Vec<_>>().into_iter().rev()) {
            println!("LOG {line}");
        }
        let source = self.source;
        println!("SOURCE {:?} QUEUE {:?}", source, self.engine().inflight.values().flatten().map(|w| (start_position(&w.window.start), end_position(&w.window.end), w.superseded, w.not_read_again)).collect::<Vec<_>>());
        panic!("{what}: not after 500 passes, the rows are {seen:?}");
    }

    /// Forced passes until the engine logs `phrase`, for two minutes.
    async fn passes_until_logged(&mut self, phrase: &str) {
        let source_type = self.source.source_type();
        let deadline = Instant::now() + Duration::from_secs(120);
        while !self.logs.lines().iter().any(|line| line.contains(phrase)) {
            assert!(
                Instant::now() < deadline,
                "the engine did not log {phrase:?} in two minutes; it logged:\n{}",
                self.logs.lines().join("\n")
            );
            let _ = Box::pin(self.engine().run_source(source_type.clone(), true)).await;
        }
    }

    /// Whether a committed object holds the lines of `group` and no others.
    async fn has_object_of(&self, group: &str) -> bool {
        let want: String = self
            .written
            .iter()
            .filter(|(g, _)| *g == group)
            .map(|(_, line)| format!("{line}\n"))
            .collect();
        for row in self.rows().await {
            if row.state == BatchState::SourceCommitted {
                let uri = row.object_uri.expect("a committed row names its object");
                if self.store.get_object(&uri).await.unwrap() == want.as_bytes() {
                    return true;
                }
            }
        }
        false
    }

    /// While the engine is stopped: `name` is gone and there again with the
    /// lines of `group`, a file at the inode it had. Whether a file system
    /// gives an inode out again, and to whom, is not the test's to decide
    /// (APFS never does), so the file is written over in place. To an engine
    /// that starts afterwards the two differ in the birth time alone, which no
    /// source reads.
    async fn make_again(&mut self, name: &str, group: &str) {
        let lines: Vec<String> = self
            .written
            .iter()
            .filter(|(g, _)| *g == group)
            .map(|(_, line)| line.clone())
            .collect();
        if self.source == Source::Kafka {
            self.delete(name).await;
            #[cfg(feature = "kafka")]
            self.topics.produce(name, &lines).await;
            return;
        }
        use std::os::unix::fs::MetadataExt;
        let path = self.path(name);
        let had = std::fs::metadata(&path).unwrap().ino();
        let content = lines.join("\n") + "\n";
        assert!(content.len() > ContentFingerprint::MAX_LEN);
        std::fs::write(&path, content).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), had);
    }

    async fn delete(&mut self, name: &str) {
        if self.source == Source::Kafka {
            #[cfg(feature = "kafka")]
            self.topics.delete(name).await;
        } else {
            std::fs::remove_file(self.path(name)).unwrap();
        }
    }
}

/// Every pair has an answer, and the answer fits its kind: no `Runs` cell
/// loses a line or archives one twice, a `Repeats` cell says why it does, an
/// accepted loss is told as one, and a gap is wrong.
#[test]
fn every_cell_is_what_it_says_it_is() {
    for source_type in SOURCE_TYPES {
        for source in Source::of(source_type) {
            assert_eq!(&source.source_type(), source_type);
            for scenario in Scenario::ALL {
                let at = format!("{scenario:?} / {source:?}");
                match cell(*source, *scenario) {
                    cell @ (Runs(_) | Repeats(..)) => {
                        let (why, outcome) = match cell {
                            Repeats(why, outcome) => (why, outcome),
                            Runs(outcome) => ("", outcome),
                            _ => unreachable!("one of the two"),
                        };
                        assert_eq!(!outcome.twice.is_empty(), !why.is_empty(), "{at} says why");
                        assert!(outcome.lost.is_empty(), "{at}: a loss is not `Runs`");
                        assert!(outcome.lost_after_restart.is_empty(), "{at}");
                        assert_eq!(outcome.over_bound, None, "{at}");
                        for heard in [outcome.heard, outcome.heard_after_restart] {
                            assert_eq!(heard.refused, 0, "{at}: a false alarm is a gap");
                            assert!(!heard.names_a_loss(), "{at}: a false alarm is a gap");
                        }
                    }
                    AcceptedLoss(why, outcome) => {
                        assert!(!why.is_empty(), "{at} says why");
                        assert!(!outcome.lost_after_restart.is_empty(), "{at} loses nothing");
                        assert!(outcome.heard.names_a_loss(), "{at}: nobody is told");
                    }
                    KnownGap { finding, wrong } => {
                        assert!(!finding.is_empty(), "{at} names its finding");
                        assert!(
                            !wrong.is_clean() || !wrong.note.is_empty(),
                            "{at}: not wrong"
                        );
                    }
                    Behind(gap) => assert!(
                        matches!(cell(*source, gap), KnownGap { .. }),
                        "{at} waited for the gap of {gap:?}, which is closed: it can happen now"
                    ),
                    NotApplicable(why) | ByDecision(why) | NotShown(why) => {
                        assert!(!why.is_empty(), "{at} says why");
                    }
                }
            }
        }
    }
}

/// The Kafka column. One test, so the whole column is reported whatever fails
/// in it, and without a broker it fails.
#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn the_kafka_column() {
    live::require_broker();
    let mut wrong = Vec::new();
    for scenario in Scenario::ALL {
        wrong.extend(check(Source::Kafka, *scenario).await);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

// Where the broker is, as the other live tests read it.
#[cfg(feature = "kafka")]
#[path = "../../../../../tests/kafka_broker_env.rs"]
mod broker_env;

/// The topics of a live cell.
#[cfg(feature = "kafka")]
mod live {
    use super::broker_env;
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::consumer::{BaseConsumer, Consumer};
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
    use rdkafka::{Offset, TopicPartitionList};
    use std::collections::BTreeSet;
    use std::time::{Duration, Instant};
    use vtop_adapters::kafka_source::build_client_config;
    use vtop_core::config::KafkaSourceConfig;

    const TIMEOUT: Duration = Duration::from_secs(10);

    fn config(group: &str, topics: String) -> KafkaSourceConfig {
        let mut cfg = KafkaSourceConfig {
            enabled: true,
            bootstrap_servers: vec![broker_env::bootstrap()],
            consumer_group: group.to_owned(),
            topic_include_regex: topics,
            topic_exclude_regex: "^__.*".into(),
            auto_offset_reset: "earliest".into(),
            enable_auto_commit: false,
            security_protocol: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password_env: None,
            ssl_ca_location: None,
            ssl_certificate_location: None,
            ssl_key_location: None,
            ssl_key_password_env: None,
        };
        broker_env::apply(&mut cfg);
        cfg
    }

    /// Fail, rather than have every cell time out, when no broker answers.
    pub(super) fn require_broker() {
        let consumer: BaseConsumer = build_client_config(&config("vtop-matrix-probe", ".*".into()))
            .unwrap()
            .create()
            .unwrap();
        consumer
            .fetch_metadata(None, TIMEOUT)
            .expect("no broker answers at VTOP_TEST_KAFKA; this test needs one");
    }

    /// Single-partition topics under a prefix of their own, deleted on drop.
    pub(super) struct Topics {
        prefix: String,
        made: BTreeSet<String>,
    }

    impl Topics {
        pub(super) fn new() -> Self {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            Self {
                prefix: format!("it_matrix_{nanos}_"),
                made: BTreeSet::new(),
            }
        }

        pub(super) fn source_config(&self) -> KafkaSourceConfig {
            config(
                &format!("vtop-{}", self.prefix),
                format!("^{}.*$", self.prefix),
            )
        }

        fn admin() -> AdminClient<DefaultClientContext> {
            build_client_config(&config("vtop-matrix-admin", ".*".into()))
                .unwrap()
                .create()
                .unwrap()
        }

        /// Append `lines` to the topic that stands for `name`, made if it is
        /// not there, and wait until the broker has them.
        pub(super) async fn produce(&mut self, name: &str, lines: &[String]) {
            let topic = format!("{}{name}", self.prefix);
            if !self.made.contains(&topic) {
                // A topic just deleted under this name may still be going.
                let deadline = Instant::now() + Duration::from_secs(60);
                loop {
                    let made = Self::admin()
                        .create_topics(
                            &[NewTopic::new(&topic, 1, TopicReplication::Fixed(1))],
                            &AdminOptions::new().operation_timeout(Some(TIMEOUT)),
                        )
                        .await
                        .expect("create_topics")
                        .remove(0);
                    match made {
                        Ok(_) => break,
                        Err(e) if Instant::now() < deadline => {
                            println!("creating {topic}: {e:?}; trying again");
                            tokio::time::sleep(Duration::from_millis(250)).await;
                        }
                        Err(e) => panic!("creating {topic}: {e:?}"),
                    }
                }
                self.made.insert(topic.clone());
            }
            let producer: BaseProducer =
                build_client_config(&config("vtop-matrix-producer", ".*".into()))
                    .unwrap()
                    .create()
                    .unwrap();
            for line in lines {
                producer
                    .send(BaseRecord::<(), str>::to(&topic).payload(line))
                    .expect("enqueue produce");
            }
            producer.flush(TIMEOUT).expect("flush produce");
        }

        /// Remove the records of `name` below `offset`, as retention does.
        pub(super) async fn remove_below(&self, name: &str, offset: i64) {
            let mut below = TopicPartitionList::new();
            below
                .add_partition_offset(&format!("{}{name}", self.prefix), 0, Offset::Offset(offset))
                .unwrap();
            let removed = Self::admin()
                .delete_records(
                    &below,
                    &AdminOptions::new().operation_timeout(Some(TIMEOUT)),
                )
                .await
                .expect("delete_records");
            removed.elements()[0]
                .error()
                .expect("the records are removed");
        }

        /// The offset the group has committed of `name`; `None` before the first.
        pub(super) fn committed(&self, name: &str) -> Option<i64> {
            let consumer: BaseConsumer = build_client_config(&self.source_config())
                .unwrap()
                .create()
                .unwrap();
            let mut of = TopicPartitionList::new();
            of.add_partition(&format!("{}{name}", self.prefix), 0);
            let committed = consumer.committed_offsets(of, TIMEOUT).unwrap();
            match committed.elements()[0].offset() {
                Offset::Offset(at) => Some(at),
                _ => None,
            }
        }

        pub(super) async fn delete(&mut self, name: &str) {
            let topic = format!("{}{name}", self.prefix);
            assert!(self.made.remove(&topic));
            Self::admin()
                .delete_topics(
                    &[topic.as_str()],
                    &AdminOptions::new().operation_timeout(Some(TIMEOUT)),
                )
                .await
                .expect("delete_topics")
                .remove(0)
                .expect("the topic is deleted");
        }
    }

    impl Drop for Topics {
        fn drop(&mut self) {
            let made: Vec<&str> = self.made.iter().map(String::as_str).collect();
            if made.is_empty() {
                return;
            }
            let options = AdminOptions::new().operation_timeout(Some(TIMEOUT));
            // Driven by the client's own thread, so no runtime is needed.
            let deleted = futures::executor::block_on(Self::admin().delete_topics(&made, &options));
            if let Err(e) = deleted {
                eprintln!("deleting {made:?} failed: {e}");
            }
        }
    }
}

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
//! or its report.
//!
//! KNOWN GAPS. A [`Cell::KnownGap`] names the exact wrong result, so it fails
//! when the gap is closed (then the cell becomes `Runs`) and when the result
//! changes. A broken setup cannot pass for a gap: the same steps without the
//! fault must archive every line once, on the same source, in the same test.
//!
//! System model: one engine at a time, stopped and started between passes; a
//! local filesystem; an honest store that refuses or delays a put. "Nothing is
//! lost" is a safety property, asked after the engine has settled and again
//! after a restart.
//!
//! The Kafka column needs a broker and is ignored without one:
//!
//! ```bash
//! VTOP_TEST_KAFKA=localhost:9092 cargo test -p vtop-cli --lib source_matrix -- --ignored
//! ```

use super::*;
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

impl Source {
    /// The rows of the table for one source type. No `_` arm: a new
    /// [`SourceType`] does not compile here until it has one.
    fn of(source_type: &SourceType) -> &'static [Source] {
        match source_type {
            SourceType::File => &[Source::File, Source::WholeFile],
            SourceType::SyslogSpool => &[Source::SyslogSpool],
            SourceType::Kafka => &[Source::Kafka],
        }
    }

    fn source_type(self) -> SourceType {
        match self {
            Source::File | Source::WholeFile => SourceType::File,
            Source::SyslogSpool => SourceType::SyslogSpool,
            Source::Kafka => SourceType::Kafka,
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
                for source_type in [SourceType::File, SourceType::SyslogSpool] {
                    for source in Source::of(&source_type) {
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
    /// The same for [`CROWD`] files at once.
    CrowdUnreadableAtHandBack => many_failed_ranges_whose_files_cannot_be_opened_once,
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
    /// A batch fails and its source grows before the range is read again.
    GrownBeforeReRead => a_failed_range_whose_source_grows_before_it_is_read_again,
    /// More is waiting than the engine may hold, and the store is stalled.
    BacklogOverBound => a_backlog_over_what_the_engine_may_hold,
    /// The same, all of it failed ranges whose files were renamed away.
    ManyRotatedReReads => many_rotated_re_reads_over_what_the_engine_may_hold,
    /// `process-once` over more than one pass takes in.
    ProcessOnceDrain => a_backlog_process_once_drains,
    /// What waits at a start is archived without waiting for its age.
    SealedAtStart => what_waits_at_a_start,
    /// The source is deleted and made again under its name, longer than it
    /// was, while the engine runs.
    ReplacedWhileRunning => a_source_deleted_and_made_again_while_running,
    /// A file grows and is renamed to a name no pattern matches before the
    /// engine has read the new lines.
    RenamedBeforeItWasRead => lines_renamed_away_before_they_were_read,
    /// One unit cannot be positioned; the others have data.
    SeekFails => a_unit_that_cannot_be_positioned,
}

/// More files than the file source keeps descriptors on (128).
const CROWD: usize = 130;

/// What a scenario saw. Groups of lines are named as the scenario wrote them;
/// "failed (2 of 130)" is two lines of the group `failed`.
#[derive(Debug, Clone, Default, PartialEq)]
struct Outcome {
    /// Lines in no committed object once the engine had settled.
    lost: Vec<String>,
    /// Lines in no committed object after a restart as well.
    lost_after_restart: Vec<String>,
    /// Lines in more than one committed object, at the end.
    twice: Vec<String>,
    /// Whether the run that lost lines, or archived them twice, said so: it
    /// counted a refused replay, or logged the line the scenario looks for.
    said: bool,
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
    fn said(mut self) -> Self {
        self.said = true;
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
    /// Every line archived once, within the bound.
    fn is_clean(&self) -> bool {
        self.lost.is_empty()
            && self.lost_after_restart.is_empty()
            && self.twice.is_empty()
            && self.over_bound.is_none()
    }
}

#[derive(Debug)]
enum Cell {
    /// The scenario runs, and this is the right result.
    Runs(Outcome),
    /// The source has no such case.
    NotApplicable(&'static str),
    /// A known fault: exactly this wrong result, until it is fixed.
    KnownGap {
        finding: &'static str,
        wrong: Outcome,
    },
    /// The source has the case, and no test here can make it happen yet.
    NotShown(&'static str),
}
use Cell::{KnownGap, NotApplicable, NotShown, Runs};

const NO_PATHS: &str = "a partition has no path, name or descriptor";
const CURSOR_ONLY: &str = "handing a range back only sets the partition's cursor";
const AS_CUT: &str = "the failed range is rebuilt as first cut";
/// Of 130 rows still to be read again, a start hands back 128, and which ones
/// is chance: the rows of ranges read again from a renamed file stay as they
/// are, so a later start may or may not choose the two that are missing.
const ONE_RUN: &str = "not looked at after another restart, whose result is chance";

fn gap(finding: &'static str, wrong: Outcome) -> Cell {
    KnownGap { finding, wrong }
}

/// What is expected of `source` in `scenario`.
fn cell(source: Source, scenario: Scenario) -> Cell {
    use Scenario::*;
    use Source::*;
    match scenario {
        RenamedWhileUploading => match source {
            File | WholeFile => Runs(Outcome::once()),
            SyslogSpool => gap(
                "a spool range is not looked for under the name its file was renamed to",
                Outcome::once().lost_for_good(&["failed"]).said(),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        RenamedAfterHandBack => match source {
            File | WholeFile => Runs(Outcome::once()),
            SyslogSpool => gap(
                "a spool range handed back is dropped unsaid when its file is renamed first",
                Outcome::once().lost_for_good(&["failed"]),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        CrowdRenamedAfterHandBack => match source {
            File | WholeFile => gap(
                "a range handed back to a file not held is dropped unsaid when it is renamed first",
                Outcome::once().lost(&["failed (2 of 130)"]).note(ONE_RUN),
            ),
            SyslogSpool => gap(
                "a spool range handed back is dropped unsaid when its file is renamed first",
                Outcome::once().lost(&["failed"]).note(ONE_RUN),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        CrowdRenamedWhileStopped => match source {
            File | WholeFile => gap(
                "a failed range whose file is found is given up when 128 others are read again",
                Outcome::once()
                    .lost(&["failed (2 of 130)"])
                    .said()
                    .note(ONE_RUN),
            ),
            SyslogSpool => gap(
                "a spool range is not looked for under the name its file was renamed to",
                Outcome::once().lost(&["failed"]).said().note(ONE_RUN),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        // The range is read again from the file it was read from, and that file
        // is a source of its own under its new name.
        RenamedToMatchedName => match source {
            File | WholeFile => Runs(Outcome::once().twice(&["failed"])),
            SyslogSpool => Runs(Outcome::once()),
            Kafka => NotApplicable(NO_PATHS),
        },
        UnreadableAtHandBack => match source {
            File | WholeFile => Runs(Outcome::once()),
            SyslogSpool => gap(
                "a spool that cannot be opened once is taken for one that is gone",
                Outcome::once().lost_for_good(&["failed"]).said(),
            ),
            Kafka => NotApplicable(CURSOR_ONLY),
        },
        CrowdUnreadableAtHandBack => match source {
            File | WholeFile => gap(
                "a file not held that cannot be opened once is taken for one that is gone",
                Outcome::once().lost_for_good(&["failed (2 of 130)"]).said(),
            ),
            SyslogSpool => gap(
                "a spool that cannot be opened once is taken for one that is gone",
                Outcome::once().lost_for_good(&["failed"]).said(),
            ),
            Kafka => NotApplicable(CURSOR_ONLY),
        },
        // The bytes are gone from the file, and a copy is not proof of them:
        // the loss is right, and said.
        CopyTruncated => match source {
            File | WholeFile | SyslogSpool => {
                Runs(Outcome::once().lost_for_good(&["failed"]).said())
            }
            Kafka => NotApplicable(NO_PATHS),
        },
        // The first page is in the file twice, once in each content.
        RewrittenKeepingFirstPage => match source {
            File | WholeFile => Runs(Outcome::once().twice(&["page"]).said()),
            SyslogSpool => gap(
                "a spool rewritten in place behind its first page is read on from the old position",
                Outcome::once().lost_for_good(&["fresh (4 of 8)"]),
            ),
            Kafka => NotApplicable("a log is only appended to; a topic made again is its own row"),
        },
        RenamedWhileRunning | RenamedWhileStopped => match source {
            File | WholeFile => Runs(Outcome::once()),
            SyslogSpool => gap(
                "a spool renamed to a matched name is read again from its first byte",
                Outcome::once().twice(&["archived"]),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        TwoPatterns => match source {
            File | WholeFile => Runs(Outcome::once()),
            SyslogSpool => gap(
                "a spool that two patterns match is read once for each",
                Outcome::once().twice(&["archived", "later"]),
            ),
            Kafka => NotApplicable("one pattern selects the topics"),
        },
        // Two sources by ruling (#378), and the engine says so.
        HardLink => match source {
            File | WholeFile => Runs(Outcome::once().twice(&["archived"]).said()),
            SyslogSpool => gap(
                "two names of one spool are archived twice and nothing says so",
                Outcome::once().twice(&["archived"]),
            ),
            Kafka => NotApplicable(NO_PATHS),
        },
        LowerWindowFailsFirst => match source {
            File | WholeFile | SyslogSpool | Kafka => Runs(Outcome::once()),
        },
        // The upper window is archived when the lower one is handed back, and
        // the re-read of a whole file is not cut where that window started: it
        // holds both, in an object of its own.
        UpperWindowFailsFirst => match source {
            File | SyslogSpool => Runs(Outcome::once()),
            Kafka => gap(
                "a rewind is not let below where an earlier one landed, committed or not",
                Outcome::once().lost_for_good(&["first"]),
            ),
            WholeFile => Runs(Outcome::once().twice(&["second"])),
        },
        // A whole file is one record and cannot stop at a recorded end (#626).
        GrownBeforeReRead => match source {
            File | SyslogSpool | Kafka => Runs(Outcome::once().note(AS_CUT)),
            WholeFile => Runs(Outcome::once()),
        },
        BacklogOverBound => match source {
            File | WholeFile => Runs(Outcome::once()),
            SyslogSpool => gap(
                "a pass over spools has no bound",
                Outcome::once().held(BACKLOG),
            ),
            Kafka => gap(
                "what is buffered over all topics has no bound",
                Outcome::once().held(BACKLOG),
            ),
        },
        ManyRotatedReReads => match source {
            File | WholeFile => gap(
                "re-reads of rotated files take nothing from a pass's bound",
                Outcome::once().held(BACKLOG),
            ),
            SyslogSpool => {
                NotApplicable("a spool is not read under another name (RenamedWhileUploading)")
            }
            Kafka => NotApplicable(NO_PATHS),
        },
        ProcessOnceDrain => match source {
            File | WholeFile | SyslogSpool | Kafka => Runs(Outcome::once()),
        },
        SealedAtStart => match source {
            File | SyslogSpool => Runs(Outcome::once()),
            WholeFile => {
                NotApplicable("a file still being written would become two objects (#736)")
            }
            Kafka => NotApplicable("a poll does not tell that a partition has nothing more (#736)"),
        },
        ReplacedWhileRunning => match source {
            File | WholeFile | SyslogSpool => Runs(Outcome::once()),
            Kafka => gap(
                "a topic made again is read on from the old topic's position",
                Outcome::once().lost_for_good(&["fresh (4 of 8)"]).said(),
            ),
        },
        RenamedBeforeItWasRead => match source {
            File | WholeFile | SyslogSpool => gap(
                "lines never read are lost with their file's name and nothing says so",
                Outcome::once().lost_for_good(&["unread"]),
            ),
            Kafka => NotApplicable("records removed before they were read are counted (#361)"),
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
        NotShown(why) => {
            println!("source_matrix | {at} | NOT SHOWN: {why}");
            return None;
        }
        Runs(want) => (None, want),
        KnownGap { finding, wrong } => (Some(*finding), wrong),
    };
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
    engine: Option<Engine>,
    store: Arc<GatedObjects>,
    /// Every line written that has to be archived, by group.
    written: Vec<(&'static str, String)>,
    logs: CapturedLogs,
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
        let (logs, _capturing) = CapturedLogs::start_at(tracing::Level::INFO);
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
            _capturing,
            #[cfg(feature = "kafka")]
            topics,
        };
        rig.start().await;
        rig
    }

    async fn start(&mut self) {
        assert!(self.engine.is_none(), "one engine at a time");
        let mut engine = Box::pin(Engine::new(
            self.cfg.clone(),
            StreamsConfig { streams: vec![] },
        ))
        .await
        .unwrap();
        engine.backend = self.store.clone();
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
        assert_eq!(self.failed_rows().await, 0, "the first failure of the rig");
        let before = self.rows().await.len();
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
            batches,
            "every batch of the pass failed"
        );
    }

    /// Forced passes until nothing more is to come. Errors are passed over, as
    /// the run loop does.
    async fn settle(&mut self) {
        let source_type = self.source.source_type();
        // Files answer at once, and eight passes are more than a scenario
        // needs. A broker does not: until every line is there, and a little
        // longer for what may come twice, or for as long as it may take.
        let (least, most) = match self.source {
            Source::File | Source::WholeFile | Source::SyslogSpool => (8, 8),
            Source::Kafka => (3, 20),
        };
        for pass in 1..=most {
            let _ = Box::pin(self.engine().run_source(source_type.clone(), true)).await;
            if pass >= least && self.lines_lost().await.is_empty() {
                return;
            }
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
            let body = self.store.get_object(&uri).await.unwrap();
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

    /// What this run of the engine leaves. `says` is what the engine logs of a
    /// loss or a duplicate, where that is not a refused replay.
    async fn look(&self, says: &str) -> Outcome {
        let lost = self.lines_lost().await;
        let twice = self.groups(|copies| copies > 1).await;
        let logged = || self.logs.lines().iter().any(|line| line.contains(says));
        let said = self.refused() > 0 || (!says.is_empty() && logged());
        Outcome {
            said: said && !(lost.is_empty() && twice.is_empty()),
            lost,
            twice,
            ..Outcome::default()
        }
    }

    /// Let the engine settle, look; restart it, let it settle, look again.
    async fn outcome(mut self, says: &str) -> Outcome {
        self.settle().await;
        let first = self.look(says).await;
        self.stop();
        self.start().await;
        self.settle().await;
        let last = self.look(says).await;
        let said = if first.is_clean() {
            last.said
        } else {
            first.said
        };
        Outcome {
            lost: first.lost,
            lost_after_restart: last.lost,
            twice: last.twice,
            said,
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

/// Make `path` unreadable, and prove it.
fn lock_out(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o000)).unwrap();
    let error = std::fs::File::open(path).expect_err(
        "a file with mode 000 can be opened: this test must not run as root, whom no mode stops",
    );
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
}

fn let_in(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644)).unwrap();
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
    const APP: &str = "app.log";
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
            rig.outcome("").await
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
            rig.outcome("").await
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
            rig.settle().await;
            let seen = rig.look("").await;
            seen.note(ONE_RUN)
        }
        Scenario::UnreadableAtHandBack | Scenario::CrowdUnreadableAtHandBack => {
            let files = match scenario {
                Scenario::CrowdUnreadableAtHandBack => CROWD,
                _ => 1,
            };
            let mut rig = Rig::new(source, &tag, &["app-*.log"], none).await;
            for n in 0..files {
                rig.write(&nth(n), "failed", 1).await;
            }
            let paths: Vec<PathBuf> = (0..files).map(|n| rig.path(&nth(n))).collect();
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
            rig.outcome("").await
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
            rig.outcome("").await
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
            rig.outcome("rewritten at the same inode").await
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
            rig.outcome("").await
        }
        Scenario::TwoPatterns => {
            let patterns: &[&str] = if fault { &[APP, "*.log"] } else { &[APP] };
            let mut rig = Rig::new(source, &tag, patterns, none).await;
            // Two passes over a file that grows, and nothing sealed between
            // them: windows cut apart. Two equal windows would be one object.
            rig.write(APP, "archived", 2).await;
            let _ = Box::pin(rig.engine().run_source(source.source_type(), false)).await;
            rig.write(APP, "later", 2).await;
            rig.outcome("").await
        }
        Scenario::HardLink => {
            let mut rig = Rig::new(source, &tag, &["*.log"], none).await;
            rig.write(APP, "archived", 2).await;
            if fault {
                std::fs::hard_link(rig.path(APP), rig.path("link.log")).unwrap();
            }
            rig.outcome("two directory entries name one file").await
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
                return rig.outcome("").await;
            }
            if scenario == Scenario::LowerWindowFailsFirst {
                lower.add_permits(1_000_000);
                rig.passes_until("the lower window failed", |rows| failed(rows) == 1)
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
            rig.outcome("").await
        }
        Scenario::GrownBeforeReRead => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            rig.write(APP, "later", 2).await;
            rig.settle().await;
            // One object holds the failed range and nothing else.
            let as_cut = rig.has_object_of("failed").await;
            let outcome = rig.outcome("").await;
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
                ..rig.outcome("").await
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
                ..rig.outcome("").await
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
                // One topic of several batches. A Kafka run is one poll, so
                // it is repeated until one finds nothing, as an operator does.
                rig.write(APP, "waiting", 11).await;
                while !Box::pin(rig.engine().process_once(source_type.clone()))
                    .await
                    .unwrap()
                    .is_empty()
                {}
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
                ..rig.outcome("").await
            }
        }
        Scenario::SealedAtStart => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.stop();
            rig.write(APP, "waiting", 2).await;
            rig.start().await;
            // Unforced, and a day from any threshold.
            for _ in 0..100 {
                let _ = Box::pin(rig.engine().run_source(source.source_type(), false)).await;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            let lost = rig.lines_lost().await;
            Outcome {
                lost,
                ..rig.outcome("").await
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
            rig.outcome("id changed").await
        }
        Scenario::RenamedBeforeItWasRead => {
            let mut rig = Rig::new(source, &tag, &[APP], none).await;
            rig.write(APP, "read", 2).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new());
            rig.write(APP, "unread", 4).await;
            if fault {
                rotate(&rig.path(APP));
            }
            rig.write(APP, "new", 2).await;
            rig.outcome("were not read before").await
        }
        Scenario::SeekFails => unreachable!("no cell of it runs"),
    }
}

impl Rig {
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
        let states: Vec<_> = self.rows().await.iter().map(|r| r.state).collect();
        panic!("{what}: not after 500 passes, the rows are {states:?}");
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

    async fn delete(&mut self, name: &str) {
        if self.source == Source::Kafka {
            #[cfg(feature = "kafka")]
            self.topics.delete(name).await;
        } else {
            std::fs::remove_file(self.path(name)).unwrap();
        }
    }
}

/// Every pair has an answer, and a source type is not without a row.
#[test]
fn every_source_has_a_cell_in_every_scenario() {
    for source_type in [SourceType::File, SourceType::SyslogSpool, SourceType::Kafka] {
        for source in Source::of(&source_type) {
            assert_eq!(source.source_type(), source_type);
            for scenario in Scenario::ALL {
                let (NotApplicable(why) | NotShown(why) | KnownGap { finding: why, .. }) =
                    cell(*source, *scenario)
                else {
                    continue;
                };
                assert!(!why.is_empty(), "{scenario:?} / {source:?} says why");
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

/// Which settings keep the lower of two failed Kafka windows (throwaway).
#[cfg(feature = "kafka")]
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    /// The store refuses each window's put once; the upper one may go first.
    Store,
    /// The ledger refuses the upper window's row, then the store the lower.
    LedgerThenStore,
    /// The ledger refuses the upper window's row and the lower's VERIFIED.
    LedgerOnly,
    /// `process-once` with both puts refused once.
    ProcessOnce,
}

#[cfg(feature = "kafka")]
async fn two_windows(width: usize, way: Way, n: usize) -> bool {
    const APP: &str = "app.log";
    let tag = format!("w{width}-{way:?}-{n}");
    let mut rig = Rig::new(Source::Kafka, &tag, &[APP], |cfg| {
        cfg.batching.max_records = 2;
        cfg.batching.max_concurrent_batches = width;
    })
    .await;
    if matches!(way, Way::Store | Way::ProcessOnce | Way::LedgerThenStore) {
        rig.store.refuse_once("-p0-0-");
    }
    if matches!(way, Way::Store | Way::ProcessOnce) {
        rig.store.refuse_once("-p0-2-");
    }
    if way == Way::ProcessOnce {
        rig.write(APP, "first", 2).await;
        rig.write(APP, "second", 2).await;
        for _ in 0..6 {
            let _ = Box::pin(rig.engine().process_once(SourceType::Kafka)).await;
        }
    } else {
        let lower = rig.store.gate("-p0-0-");
        rig.write(APP, "first", 2).await;
        rig.passes_until("the lower window is sealed", |rows| rows.len() == 1)
            .await;
        match way {
            Way::LedgerThenStore => {
                FaultyLedger::install(rig.engine(), &[LedgerWrite::Insert]).await
            }
            Way::LedgerOnly => {
                FaultyLedger::install(
                    rig.engine(),
                    &[LedgerWrite::Insert, LedgerWrite::To(BatchState::Verified)],
                )
                .await
            }
            _ => {}
        }
        rig.write(APP, "second", 2).await;
        for _ in 0..12 {
            // A pass over a full engine waits for a batch, and none ends here.
            if rig.engine().inflight_is_full(&SourceType::Kafka) {
                break;
            }
            let _ = Box::pin(rig.engine().run_source(SourceType::Kafka, false)).await;
        }
        let states: Vec<_> = rig.rows().await.iter().map(|r| r.state).collect();
        println!("WIDTH | {tag} | before the lower one is let go: {states:?}");
        lower.add_permits(1_000_000);
    }
    let logs = rig.logs.clone();
    let got = rig.outcome("").await;
    let lines = logs.lines();
    for line in lines.iter().filter(|l| {
        l.contains("rewound for replay") || l.contains("clamped") || l.contains("refused")
    }) {
        println!("WIDTH |   {}", line.chars().take(260).collect::<String>());
    }
    println!(
        "WIDTH | {tag} | lost={:?} after_restart={:?} twice={:?}",
        got.lost, got.lost_after_restart, got.twice
    );
    got.lost.is_empty()
}

#[cfg(feature = "kafka")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "throwaway"]
async fn width_question() {
    for (width, way, times) in [
        (1, Way::Store, 6),
        (1, Way::LedgerThenStore, 3),
        (1, Way::LedgerOnly, 3),
        (8, Way::ProcessOnce, 3),
        (8, Way::Store, 6),
    ] {
        let mut lost = 0;
        for n in 0..times {
            let case = Box::pin(two_windows(width, way, n));
            match tokio::time::timeout(Duration::from_secs(150), case).await {
                Ok(true) => {}
                Ok(false) => lost += 1,
                Err(_) => println!("WIDTH | w{width} {way:?} {n} HUNG"),
            }
        }
        println!(
            "WIDTH-RESULT | max_concurrent_batches={width} {way:?}: lost in {lost} of {times}"
        );
    }
}

/// Three windows of one partition fail in `order`, after one that committed
/// or not, and with a restart after the `restart`th failure or none.
#[cfg(feature = "kafka")]
async fn failures_in_order(order: [usize; 3], before: bool, restart: Option<usize>) -> bool {
    const APP: &str = "app.log";
    let tag = format!("{order:?}-{before}-{restart:?}").replace(['[', ']', ' ', ',', '(', ')'], "");
    let mut rig = Rig::new(Source::Kafka, &tag, &[APP], |cfg| {
        cfg.batching.max_records = 2;
    })
    .await;
    if before {
        rig.write(APP, "before", 2).await;
        rig.settle().await;
    }
    let first = if before { 2 } else { 0 };
    let gates: Vec<_> = (0..3)
        .map(|w| {
            let at = format!("-p0-{}-", first + 2 * w);
            rig.store.refuse_once(&at);
            rig.store.gate(&at)
        })
        .collect();
    let rows = rig.rows().await.len();
    for (w, group) in ["w0", "w1", "w2"].into_iter().enumerate() {
        rig.write(APP, group, 2).await;
        rig.passes_until("a window is sealed", |r| r.len() == rows + w + 1)
            .await;
    }
    for (step, &w) in order.iter().enumerate() {
        gates[w].add_permits(1_000_000);
        for _ in 0..6 {
            let _ = Box::pin(rig.engine().run_source(SourceType::Kafka, false)).await;
        }
        if restart == Some(step) {
            rig.stop();
            rig.start().await;
        }
    }
    let got = rig.outcome("").await;
    println!("ORDERS | {order:?} after a commit: {before}, restart after: {restart:?} | {got:?}");
    got.lost.is_empty() && got.lost_after_restart.is_empty()
}

#[cfg(feature = "kafka")]
#[tokio::test]
#[ignore = "throwaway"]
async fn orders_of_failure() {
    let mut lost = Vec::new();
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut cases = 0;
    for order in orders {
        for (before, restart) in [
            (false, None),
            (true, None),
            (false, Some(0)),
            (false, Some(1)),
            (true, Some(0)),
        ] {
            cases += 1;
            let case = Box::pin(failures_in_order(order, before, restart));
            match tokio::time::timeout(Duration::from_secs(150), case).await {
                Ok(true) => {}
                Ok(false) => lost.push((order, before, restart)),
                Err(_) => panic!("{order:?} {before} {restart:?} hung"),
            }
        }
    }
    println!(
        "ORDERS-RESULT | lost in {} of {cases}: {lost:?}",
        lost.len()
    );
    assert!(lost.is_empty());
}

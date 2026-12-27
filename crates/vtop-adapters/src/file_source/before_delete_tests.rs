//! A file is deleted only if it holds the bytes that were archived
//! ([`super::before_delete`]).

use std::fs::File;
use std::os::unix::fs::FileExt;

use super::before_delete::{
    compare, kind_shows_every_write, Bytes, Compared, Time, READ, UNREADABLE,
};
use super::tests::Events;
use super::*;

const MODES: [(&str, bool); 2] = [("lines", false), ("whole files", true)];
const OTHER_BYTES: &str = "are not the ones that were archived";
const NO_DIGEST: &str = "nothing recorded a digest of the";
const THE_SAME: &str = "was compared just now with what was archived and is the same";

struct Log {
    dir: tempfile::TempDir,
    whole: bool,
    fs: FileSource,
}

/// The first bytes of a file, more than a page.
fn start() -> String {
    (0..900).map(|n| format!("start {n}\n")).collect()
}

/// The last ones: more than a block of the digest, so that a restart that reads
/// on after them does not read the hole before them again.
fn end() -> String {
    (0..9000).map(|n| format!("end {n}\n")).collect()
}

/// `len` bytes of lines.
fn filling(len: usize) -> String {
    let mut text = "filled later\n".repeat(len / 13 + 1);
    text.truncate(len - 1);
    text + "\n"
}

const HOLE: usize = 256 << 10;

/// Lines of as many bytes as `reads` reads of a comparison take.
fn long(reads: usize) -> String {
    ("x".repeat(127) + "\n").repeat(reads * READ as usize / 128)
}

impl Log {
    fn new(whole: bool, delete: bool) -> Self {
        Self::within(tempfile::tempdir().unwrap(), whole, delete)
    }

    fn within(dir: tempfile::TempDir, whole: bool, delete: bool) -> Self {
        let fs = Self::source(&dir, whole, delete);
        Self { dir, whole, fs }
    }

    fn source(dir: &tempfile::TempDir, whole: bool, delete: bool) -> FileSource {
        let pattern = dir.path().join("*.log").display().to_string();
        let mut fs = FileSource::with_mode(vec![pattern], TelemetryFormat::Raw, delete, whole)
            .with_delete_quiet_period(Duration::ZERO)
            // Off Linux there is no open-file check to pass.
            .with_delete_without_open_check(!cfg!(target_os = "linux"));
        // As on a disk, wherever the tests run.
        fs.shows_every_write = Some(true);
        fs
    }

    fn at(&self) -> String {
        self.dir.path().join("a.log").display().to_string()
    }

    fn write(&self, at: usize, text: &str) {
        let mut options = File::options();
        let file = options.create(true).truncate(false).write(true);
        let file = file.open(self.at()).unwrap();
        file.write_all_at(text.as_bytes(), at as u64).unwrap();
    }

    fn len(&self) -> usize {
        std::fs::metadata(self.at()).unwrap().len() as usize
    }

    fn is_there(&self) -> bool {
        Path::new(&self.at()).exists()
    }

    /// What one pass reads, not committed.
    async fn read(&mut self) -> Vec<ReadResult> {
        let sources = self.fs.discover_sources().await.unwrap();
        let report = self
            .fs
            .read_all_batch_candidates(&sources, 100_000, 8 << 20, Duration::ZERO)
            .await
            .unwrap();
        let reads = report.outcomes.into_iter().flat_map(|one| one.result);
        reads.flatten().filter(|read| !read.is_empty()).collect()
    }

    /// One pass, and what it read committed: the last end marker.
    async fn pass(&mut self) -> Option<ProgressMarker> {
        let mut end = None;
        for read in self.read().await {
            self.fs.commit_progress(&read.progress_end).await.unwrap();
            end = Some(read.progress_end);
        }
        end
    }

    /// The next process, with `row` as the newest committed one of the file.
    fn restart(&mut self, row: &ProgressMarker) {
        self.fs = Self::source(&self.dir, self.whole, self.fs.delete_after_commit);
        let ProgressMarker::File {
            path,
            inode,
            end_byte,
            file_size,
            mtime,
            content_fingerprint,
            tail_fingerprint,
            ..
        } = row
        else {
            panic!("a file marker");
        };
        let (content, tail) = (content_fingerprint.clone(), tail_fingerprint.clone());
        let size = Some(*file_size);
        self.fs
            .seed_committed_from(path, *end_byte, *inode, size, content, tail);
        let digest = row.prefix_digest().cloned();
        self.fs.seed_prefix_digest(path, *end_byte, digest);
        self.fs.arm_delete_from_seed(path, Some(mtime), row.ctime());
    }

    /// Since when the delete of the file waits.
    fn waits_since(&self) -> Instant {
        let cursor = &self.fs.cursors[&self.at()];
        cursor.delete_candidate().unwrap().since
    }

    /// How many bytes of the file earlier attempts have compared.
    fn compared(&self) -> u64 {
        let cursor = &self.fs.cursors[&self.at()];
        cursor.delete_candidate().unwrap().bytes.done()
    }

    fn the_store_has_all(&mut self) {
        for asked in self.fs.archives_to_ask(usize::MAX) {
            self.fs
                .archive_answered(&asked, ArchiveAnswer::There, Instant::now());
        }
    }

    /// Passes enough for a delete that is due.
    async fn passes(&mut self) {
        for _ in 0..3 {
            self.the_store_has_all();
            self.pass().await;
        }
    }
}

/// Where a restart comes in the test below.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Restart {
    Never,
    BeforeTheHoleIsFilled,
    BeforeTheDelete,
}

/// The fault: a file that is filled out of order is read over a hole. The hole
/// is filled, the file gets its last bytes, and those are read and committed.
/// It has the inode, the length, the pages and the times of that last read, and
/// was deleted, with the only copy of what is in the hole.
#[tokio::test]
async fn a_file_filled_after_it_was_read_is_not_deleted() {
    for (mode, whole) in MODES {
        for restart in [
            Restart::Never,
            Restart::BeforeTheHoleIsFilled,
            Restart::BeforeTheDelete,
        ] {
            for filled in [true, false] {
                let case = format!("{mode}, restart {restart:?}, filled {filled}");
                let mut log = Log::new(whole, true);
                // Another process has it open until it is complete.
                log.fs.delete_quiet = Duration::from_secs(3600);
                let (first, last) = (start(), end());
                log.write(0, &first);
                log.write(first.len() + HOLE, &last);
                let row = log.pass().await.expect("the control: it is read");
                if restart == Restart::BeforeTheHoleIsFilled {
                    log.restart(&row);
                    log.fs.delete_quiet = Duration::from_secs(3600);
                }
                if filled {
                    log.write(first.len(), &filling(HOLE));
                }
                log.write(log.len(), &last);
                let row = log.pass().await.expect("the control: its end is read");
                assert!(log.is_there(), "{case}: the control");
                let content = std::fs::read(log.at()).unwrap();

                let (events, _guard) = Events::capture();
                log.fs.delete_quiet = Duration::ZERO;
                if restart == Restart::BeforeTheDelete {
                    log.restart(&row);
                }
                log.passes().await;
                assert_eq!(log.is_there(), filled, "{case}");
                let warned = events.levels(OTHER_BYTES);
                if filled {
                    assert_eq!(std::fs::read(log.at()).unwrap(), content, "{case}");
                    assert_eq!(warned, [tracing::Level::WARN], "{case}");
                } else {
                    // A hole that stays one is archived as what it reads as.
                    assert!(warned.is_empty(), "{case}");
                }
            }
        }
    }
}

/// With the delete off nothing is compared, and nothing is said.
#[tokio::test]
async fn a_file_that_is_not_to_be_deleted_is_not_compared() {
    for (mode, whole) in MODES {
        let mut log = Log::new(whole, false);
        log.write(0, &start());
        log.write(start().len() + HOLE, &end());
        log.pass().await.unwrap();
        log.write(start().len(), &filling(HOLE));
        log.write(log.len(), &end());
        log.pass().await.unwrap();
        let (events, _guard) = Events::capture();
        log.passes().await;
        assert!(log.is_there(), "{mode}");
        assert!(events.levels("not deleting").is_empty(), "{mode}");
        assert!(log.fs.cursors[&log.at()].digests().is_empty());
    }
}

/// A file that no pass has the time to hash at once is hashed over several, and
/// is deleted after the last. The first ones say nothing at WARN or INFO.
#[tokio::test]
async fn a_long_file_is_compared_over_several_passes() {
    let long = "x".repeat(99) + "\n";
    let long = long.repeat((2 * READ as usize + 1000) / 100);
    for changed in [false, true] {
        let mut log = Log::new(false, true);
        log.fs.hash_for = Duration::ZERO;
        log.write(0, &long);
        // The commit is the first attempt.
        let (events, _guard) = Events::capture();
        log.pass().await.unwrap();
        assert_eq!(log.compared(), READ, "changed {changed}");
        log.pass().await;
        assert_eq!(log.compared(), 2 * READ, "changed {changed}");
        assert!(events
            .levels("not deleting")
            .iter()
            .all(|level| *level == tracing::Level::DEBUG));
        if changed {
            // In the part that is hashed already.
            std::thread::sleep(Duration::from_millis(30));
            log.write(5000, "y");
        }
        log.pass().await;
        assert_eq!(log.is_there(), changed);
        if changed {
            assert_eq!(log.compared(), 0, "what was hashed counts no more");
        }
        log.passes().await;
        assert_eq!(log.is_there(), changed);
        assert_eq!(events.levels(OTHER_BYTES).len(), usize::from(changed));
    }
}

/// A file whose times move again and again while it is compared is not hashed
/// from its start in every pass, which would never come to an end: each time it
/// waits for the quiet period once more. Once it rests it is judged.
#[tokio::test]
async fn a_long_file_whose_times_keep_moving_waits_each_time() {
    let mut log = Log::new(false, true);
    log.fs.hash_for = Duration::ZERO;
    log.write(0, &long(3));
    let (events, _guard) = Events::capture();
    log.pass().await.unwrap();
    let touch = |log: &Log, second: u64| {
        let file = File::options().write(true).open(log.at()).unwrap();
        let at = SystemTime::UNIX_EPOCH + Duration::from_secs(second);
        file.set_modified(at).unwrap();
    };
    let changed = "its mtime or ctime changed while it was compared";
    let mut levels = vec![tracing::Level::WARN];
    for round in 0..3 {
        assert_eq!(log.compared(), READ, "round {round}: the control");
        assert_eq!(log.fs.still_to_compare().len(), 1, "round {round}");
        touch(&log, 1_000 + round);
        log.pass().await;
        assert_eq!(events.levels(changed), levels, "round {round}");
        levels.push(tracing::Level::DEBUG);
        log.fs.delete_quiet = Duration::from_secs(3600);
        for pass in 0..3 {
            assert_eq!(log.compared(), 0, "round {round}, pass {pass}: it waits");
            assert!(log.fs.still_to_compare().is_empty(), "round {round}");
            touch(&log, 2_000 + 10 * round + pass);
            log.pass().await;
        }
        log.fs.delete_quiet = Duration::ZERO;
        log.pass().await;
    }
    log.pass().await;
    assert_eq!(log.compared(), 2 * READ);
    log.pass().await;
    assert!(log.is_there());
    assert_eq!(events.levels(THE_SAME), [tracing::Level::WARN]);
    assert!(log.fs.cursors[&log.at()].delete_candidate().is_none());
}

/// Whether a file was named is asked for each reason: that a process had it open
/// was said at INFO, and does not keep back the WARN for a bad block. A reason
/// that repeats is not said again.
#[tokio::test]
async fn each_reason_a_file_is_kept_for_is_said_once() {
    use tracing::Level;
    let mut log = Log::new(false, true);
    log.fs.delete_quiet = Duration::from_secs(3600);
    log.write(0, &start());
    log.pass().await.unwrap();
    let path = log.at();
    let (events, _guard) = Events::capture();
    type CameTo = fn() -> DeleteAttempt;
    let reasons: [(&str, Level, CameTo); 5] = [
        ("it is open elsewhere", Level::INFO, || {
            let (during, ctime) = (false, None);
            DeleteAttempt::Open { during, ctime }
        }),
        ("cannot be read again at byte 7", Level::WARN, || {
            let error = std::io::Error::other("a bad block");
            DeleteAttempt::Unreadable { at: 7, error }
        }),
        ("changed while it was compared", Level::WARN, || {
            DeleteAttempt::Touched
        }),
        ("the rename aside failed", Level::WARN, || {
            DeleteAttempt::Stuck("EBUSY".into())
        }),
        ("the disk said no", Level::WARN, || {
            let what = "the disk said no".into();
            DeleteAttempt::Failed { what, ctime: None }
        }),
    ];
    for round in 0..2 {
        for (said, level, came_to) in &reasons {
            let attempted = Attempted {
                came_to: came_to(),
                hashed: None,
                hashing: Duration::ZERO,
                touched: None,
            };
            assert!(!log.fs.settle_delete(&path, attempted));
            let levels = events.levels(said);
            let expected = if round == 0 { *level } else { Level::DEBUG };
            assert_eq!(levels.len(), round + 1, "{said}");
            assert_eq!(levels[round], expected, "{said}");
        }
    }
}

/// What the store or the ledger says of the file in the test below.
#[derive(Clone, Debug, PartialEq)]
enum Says {
    NothingYet,
    All,
    Gone,
}

/// A file that is only touched holds what the engine read. Whether all of that
/// is archived the ledger and the store have to say, for an earlier run can have
/// left a range of it open. So a file whose times moved is asked for like any
/// other, and before that nothing is said of it.
#[tokio::test]
async fn a_touched_file_is_called_archived_only_when_the_store_has_it() {
    for says in [Says::NothingYet, Says::All, Says::Gone] {
        let mut log = Log::new(false, true);
        log.fs.delete_quiet = Duration::from_secs(3600);
        log.write(0, &start());
        let row = log.pass().await.unwrap();
        // The clock of a filesystem goes in ticks of some milliseconds.
        std::thread::sleep(Duration::from_millis(30));
        set_mode(Path::new(&log.at()), 0o600);
        let (events, _guard) = Events::capture();
        log.restart(&row);
        log.pass().await;
        let mut asked = log.fs.archives_to_ask(9);
        assert_eq!(asked.len(), 1, "{says:?}");
        let asked = asked.remove(0);
        let answer = match says {
            Says::NothingYet => ArchiveAnswer::Unknown,
            Says::All => ArchiveAnswer::There,
            Says::Gone => ArchiveAnswer::Missing("an object is gone".into()),
        };
        assert!(events.levels("not deleting").is_empty(), "{says:?}");
        log.fs.archive_answered(&asked, answer, Instant::now());
        for _ in 0..3 {
            log.pass().await;
        }
        assert!(log.is_there(), "{says:?}");
        let said = [THE_SAME, "were archived", "an object is gone"];
        let said = said.map(|text| events.levels(text).len());
        let expected = match says {
            Says::NothingYet => [0, 0, 0],
            Says::All => [1, 1, 0],
            Says::Gone => [0, 0, 1],
        };
        assert_eq!(said, expected, "{says:?}");
        // To remove the file is the advice for objects that expired. It was not
        // compared, so it can hold something new.
        let unread = events.levels("it can also hold what was never archived");
        assert_eq!(unread.len(), usize::from(says == Says::Gone), "{says:?}");
        let waits = log.fs.cursors[&log.at()].delete_candidate().is_some();
        assert_eq!(waits, says == Says::NothingYet, "{says:?}");
    }
}

/// Without a digest nothing is compared, and nothing asked: the line does not
/// say that the file is archived.
#[tokio::test]
async fn a_touched_file_that_was_not_compared_is_not_called_archived() {
    let mut log = Log::new(false, true);
    log.fs.delete_quiet = Duration::from_secs(3600);
    log.write(0, &start());
    let row = log.pass().await.unwrap().with_prefix_digest(None);
    std::thread::sleep(Duration::from_millis(30));
    set_mode(Path::new(&log.at()), 0o600);
    let (events, _guard) = Events::capture();
    log.restart(&row);
    let warned = [tracing::Level::WARN];
    assert_eq!(events.levels("not deleting"), warned);
    assert_eq!(events.levels("not known to hold what was archived"), warned);
    assert!(events.levels("were archived").is_empty());
}

/// When the times of a file move, in the test below.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Moved {
    BeforeTheCommit,
    BeforeTheDelete,
    WhileTheEngineIsStopped,
}

/// The usual end of a download that sets the length first: the hole is filled
/// and the file does not grow, so only its times move. It is compared all the
/// same, and said to hold what is not archived. One that was only touched is
/// kept too, as before, and that is said in other words.
#[tokio::test]
async fn a_file_filled_without_growing_is_not_taken_for_a_touched_one() {
    for (mode, whole) in MODES {
        for (moved, touched) in [
            (Moved::BeforeTheCommit, "recorded when it read the file"),
            (Moved::BeforeTheDelete, "changed since they were read"),
            (
                Moved::WhileTheEngineIsStopped,
                "archived before the restart",
            ),
        ] {
            for filled in [true, false] {
                let case = format!("{mode}, {moved:?}, filled {filled}");
                let mut log = Log::new(whole, true);
                log.fs.delete_quiet = Duration::from_secs(3600);
                log.write(0, &start());
                log.write(start().len() + HOLE, &end());
                let row = log.read().await.remove(0).progress_end;
                if moved != Moved::BeforeTheCommit {
                    log.fs.commit_progress(&row).await.unwrap();
                }
                // The clock of a filesystem goes in ticks of some milliseconds.
                std::thread::sleep(Duration::from_millis(30));
                if filled {
                    log.write(start().len(), &filling(HOLE));
                } else {
                    set_mode(Path::new(&log.at()), 0o600);
                }
                let content = std::fs::read(log.at()).unwrap();
                let (events, _guard) = Events::capture();
                match moved {
                    Moved::BeforeTheCommit => log.fs.commit_progress(&row).await.unwrap(),
                    Moved::BeforeTheDelete => {}
                    Moved::WhileTheEngineIsStopped => {
                        log.restart(&row);
                        log.fs.delete_quiet = Duration::from_secs(3600);
                    }
                }
                assert!(events.levels("not deleting").is_empty(), "{case}: too soon");
                assert!(log.fs.archives_to_ask(9).is_empty(), "{case}: too soon");
                log.fs.delete_quiet = Duration::ZERO;
                let asks = usize::from(moved == Moved::WhileTheEngineIsStopped);
                assert_eq!(log.fs.archives_to_ask(9).len(), asks, "{case}");
                log.passes().await;
                assert_eq!(std::fs::read(log.at()).unwrap(), content, "{case}");
                let warned = [tracing::Level::WARN];
                assert_eq!(events.levels("not deleting"), warned, "{case}");
                let said = [OTHER_BYTES, THE_SAME, touched].map(|text| events.levels(text).len());
                assert_eq!(said, if filled { [1, 0, 0] } else { [0, 1, 1] }, "{case}");
                let cursor = &log.fs.cursors[&log.at()];
                assert!(cursor.delete_candidate().is_none(), "{case}");
            }
        }
    }
}

/// Where no lease can be taken, a file whose times moved is compared too: it is
/// not deleted in any case.
#[tokio::test]
async fn a_touched_file_is_compared_without_a_lease() {
    let mut log = Log::new(false, true);
    log.fs = log.fs.with_delete_without_open_check(false);
    log.fs.no_open_check = true;
    log.write(0, &start());
    log.write(start().len() + HOLE, &end());
    let row = log.read().await.remove(0).progress_end;
    std::thread::sleep(Duration::from_millis(30));
    log.write(start().len(), &filling(HOLE));
    let (events, _guard) = Events::capture();
    log.fs.commit_progress(&row).await.unwrap();
    assert!(log.is_there());
    assert_eq!(events.levels(OTHER_BYTES), [tracing::Level::WARN]);
}

/// A file that is touched each time it is compared waits, and is judged when it
/// rests.
#[tokio::test]
async fn a_file_that_does_not_rest_is_judged_later() {
    let mut log = Log::new(false, true);
    log.write(0, &start());
    log.fs.while_hashed = Some(std::sync::Arc::new(|path: &Path| {
        std::thread::sleep(Duration::from_millis(30));
        set_mode(path, 0o600);
    }));
    let (events, _guard) = Events::capture();
    log.pass().await.unwrap();
    let mut levels = vec![tracing::Level::WARN];
    let changed = "its mtime or ctime changed while it was compared";
    for _ in 0..2 {
        assert_eq!(events.levels(changed), levels);
        assert_eq!(events.levels("not deleting"), levels);
        assert!(log.fs.still_to_compare().is_empty());
        let since = log.waits_since();
        log.pass().await;
        assert!(log.waits_since() > since, "its wait starts again");
        levels.push(tracing::Level::DEBUG);
    }
    // And it is waited for.
    log.fs.delete_quiet = Duration::from_secs(3600);
    log.pass().await;
    assert_eq!(events.levels(changed), levels);
    log.fs.delete_quiet = Duration::ZERO;
    log.fs.while_hashed = None;
    log.pass().await;
    assert!(log.is_there());
    assert_eq!(events.levels(THE_SAME), [tracing::Level::WARN]);
}

/// A process that opens the file while it is hashed gets it, soon: the delete
/// is off until the quiet period is over once more. What was hashed is not
/// hashed again then.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_file_opened_while_it_is_compared_is_kept() {
    let mut log = Log::new(false, true);
    log.write(0, &start());
    let opened = std::sync::Arc::new(std::sync::Mutex::new(0));
    let count = opened.clone();
    log.fs.while_hashed = Some(std::sync::Arc::new(move |path: &Path| {
        use std::os::unix::fs::OpenOptionsExt;
        // It breaks the lease, and does not wait for it to be given back.
        let mut options = File::options();
        let open = options.append(true).custom_flags(libc::O_NONBLOCK);
        assert!(open.open(path).is_err(), "the lease holds it up");
        *count.lock().unwrap() += 1;
    }));
    let (events, _guard) = Events::capture();
    log.pass().await.unwrap();
    assert!(log.is_there());
    assert_eq!(*opened.lock().unwrap(), 1, "it ends at once");
    assert_eq!(
        events.levels("it is open elsewhere"),
        [tracing::Level::INFO]
    );
    assert_eq!(log.compared(), log.len() as u64);

    let count = opened.clone();
    log.fs.while_hashed = Some(std::sync::Arc::new(move |_: &Path| {
        *count.lock().unwrap() += 1;
    }));
    log.passes().await;
    assert!(!log.is_there());
    assert_eq!(*opened.lock().unwrap(), 1);
}

/// On a filesystem in memory a file can be written to between two attempts, and
/// its ctime stays. So it is hashed in one, however long it is.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_long_file_in_memory_is_compared_in_one_attempt() {
    let mut log = Log::within(tempfile::tempdir_in("/dev/shm").unwrap(), false, true);
    log.fs.shows_every_write = None;
    log.fs.hash_for = Duration::ZERO;
    log.write(0, &long(4));
    let shows = |path: &str| before_delete::shows_every_write(&File::open(path).unwrap());
    assert!(!shows(&log.at()));
    assert!(shows("/proc/self/stat"));
    let read = std::sync::Arc::new(std::sync::Mutex::new(0));
    let count = read.clone();
    log.fs.while_hashed = Some(std::sync::Arc::new(move |_: &Path| {
        *count.lock().unwrap() += 1;
    }));
    log.pass().await.unwrap();
    assert!(log.is_there(), "a commit has no time for it");
    assert_eq!(*read.lock().unwrap(), 1);
    log.pass().await;
    assert!(!log.is_there());
    assert_eq!(*read.lock().unwrap(), 1 + 4, "from its start");
}

/// An overlay does not say whether its upper directory is in memory. So it is
/// treated as if it were.
#[test]
fn an_overlay_is_taken_for_a_filesystem_in_memory() {
    for (kind, name) in crate::write_lease::LOCAL_FILESYSTEMS {
        let in_memory = ["tmpfs", "overlay"].contains(name);
        assert_eq!(kind_shows_every_write(*kind), !in_memory, "{name}");
    }
    assert!(!kind_shows_every_write(0x8584_58f6), "ramfs");
}

/// While a file is compared to its end in one attempt no source is read. If that
/// takes longer than a pass has for a file, a WARN says so, once. The file is
/// deleted all the same.
#[tokio::test]
async fn a_long_comparison_in_one_attempt_is_named() {
    for (shows, time, deleted, named) in [
        (false, Duration::ZERO, true, 1),
        (false, Duration::from_secs(600), true, 0),
        (true, Duration::ZERO, false, 0),
    ] {
        let mut log = Log::new(false, true);
        log.fs.shows_every_write = Some(shows);
        log.fs.delete_quiet = Duration::from_secs(3600);
        log.write(0, &long(3));
        log.pass().await.unwrap();
        log.fs.delete_quiet = Duration::ZERO;
        let path = log.at();
        let mut job = log.fs.due_delete(&path).unwrap();
        job.time = Time::Until(Instant::now() + time);
        // On this thread, whose events are recorded.
        let (events, _guard) = Events::capture();
        job.run();
        assert_eq!(!log.is_there(), deleted, "{shows}, {time:?}");
        assert_eq!(
            events.levels("no source is read until that is done"),
            vec![tracing::Level::WARN; named],
            "{shows}, {time:?}"
        );
    }
}

/// A read of one source alone has the time of a pass too. So it deletes a long
/// file on such a filesystem, where the read that a commit makes counts for
/// nothing. Once the engine stops it does not.
#[tokio::test]
async fn a_read_of_one_source_compares_such_a_file_to_its_end() {
    for stops in [false, true] {
        let mut log = Log::new(false, true);
        log.fs.shows_every_write = Some(false);
        log.write(0, &long(3));
        log.pass().await.unwrap();
        assert!(log.is_there(), "the commit has no time for it");
        if stops {
            log.fs.compare_no_more();
        }
        let source = log.fs.discover_sources().await.unwrap().remove(0);
        for _ in 0..3 {
            let read = log
                .fs
                .read_batch_candidates(&source, 100, 1 << 20, Duration::ZERO);
            let read = read.await.unwrap();
            assert!(read.iter().all(ReadResult::is_empty));
            assert_eq!(log.is_there(), stops);
            if !stops {
                break;
            }
        }
    }
}

/// An engine that stops does not wait for such a file: it is compared after the
/// next start.
#[tokio::test]
async fn an_engine_that_stops_compares_no_file_to_its_end() {
    let mut log = Log::new(false, true);
    log.fs.shows_every_write = Some(false);
    log.write(0, &long(3));
    let read = std::sync::Arc::new(std::sync::Mutex::new(0));
    let count = read.clone();
    log.fs.while_hashed = Some(std::sync::Arc::new(move |_: &Path| {
        *count.lock().unwrap() += 1;
    }));
    log.pass().await.unwrap();
    assert_eq!(*read.lock().unwrap(), 1, "the commit");
    log.fs.compare_no_more();
    log.pass().await;
    assert!(log.is_there());
    assert_eq!(*read.lock().unwrap(), 1 + 1);
    log.fs.stops = false;
    log.pass().await;
    assert!(!log.is_there());
    assert_eq!(*read.lock().unwrap(), 1 + 1 + 3, "from its start");
}

/// A read that fails is tried again after the quiet period, from where it
/// failed. It is said once at WARN.
#[tokio::test]
async fn a_file_that_cannot_be_read_again_is_tried_again() {
    let mut log = Log::new(false, true);
    log.fs.hash_for = Duration::from_secs(600);
    log.write(0, &long(2));
    let bad = (
        inode_of(&std::fs::metadata(log.at()).unwrap()).unwrap(),
        READ,
    );
    UNREADABLE.lock().unwrap().push(bad);
    let (events, _guard) = Events::capture();
    log.pass().await.unwrap();
    for level in [tracing::Level::WARN, tracing::Level::DEBUG] {
        let before = events.levels("cannot be read again at byte 1048576").len();
        let since = log.waits_since();
        log.pass().await;
        assert!(log.waits_since() > since, "its wait starts again");
        let said = events.levels("cannot be read again at byte 1048576");
        assert_eq!(said[before..], [level]);
        assert_eq!(log.compared(), READ);
        assert!(
            log.fs.still_to_compare().is_empty(),
            "nothing to go on with"
        );
    }
    log.fs.delete_quiet = Duration::from_secs(3600);
    let before = events.levels("not deleting").len();
    log.pass().await;
    assert_eq!(events.levels("not deleting").len(), before, "it waits");
    log.fs.delete_quiet = Duration::ZERO;
    UNREADABLE.lock().unwrap().retain(|file| *file != bad);
    log.pass().await;
    assert!(!log.is_there());
}

/// `count` files of two reads each, all committed, whose deletes are due.
async fn many(count: usize) -> (Log, Vec<String>) {
    let mut log = Log::new(true, true);
    log.fs.delete_quiet = Duration::from_secs(3600);
    let at = |n: usize| log.dir.path().join(format!("{n:02}.log"));
    let paths: Vec<PathBuf> = (0..count).map(at).collect();
    for path in &paths {
        std::fs::write(path, long(2)).unwrap();
        log.pass().await.unwrap();
    }
    log.fs.delete_quiet = Duration::ZERO;
    let paths = paths.iter().map(|path| path.display().to_string());
    (log, paths.collect())
}

/// How much of each file is compared; `None` for one that is deleted.
fn compared(log: &Log, paths: &[String]) -> Vec<Option<u64>> {
    let of = |path: &String| {
        let cursor = log.fs.cursors.get(path)?;
        Some(cursor.delete_candidate()?.bytes.done())
    };
    paths.iter().map(of).collect()
}

/// When the time of a pass is over no further file is started. All that wait
/// are counted, the ones that are not started too.
#[tokio::test]
async fn a_pass_starts_no_file_when_its_time_is_over() {
    let count = 2 * FILE_READ_CONCURRENCY + 4;
    let (mut log, paths) = many(count).await;
    log.fs.hash_for = Duration::from_millis(1);
    log.fs.while_hashed = Some(std::sync::Arc::new(|_: &Path| {
        std::thread::sleep(Duration::from_millis(30));
    }));
    log.pass().await;
    let started = compared(&log, &paths);
    let of = |done| started.iter().filter(|part| **part == Some(done)).count();
    assert_eq!(of(READ), FILE_READ_CONCURRENCY, "{started:?}");
    assert_eq!(of(0), count - FILE_READ_CONCURRENCY, "{started:?}");
    let waiting = log.fs.still_to_compare();
    assert_eq!(waiting.len(), count);
    let bytes: u64 = waiting.iter().map(|file| file.bytes).sum();
    assert_eq!(bytes, (2 * count - FILE_READ_CONCURRENCY) as u64 * READ);

    // With time enough all go in one pass.
    log.fs.while_hashed = None;
    log.fs.hash_for = Duration::from_secs(600);
    log.pass().await;
    assert_eq!(compared(&log, &paths), vec![None; count]);
    assert!(paths.iter().all(|path| !Path::new(path).exists()));
    assert!(log.fs.still_to_compare().is_empty());
}

/// Without any time, as while the engine stops, each pass reads one file a bit
/// further, the one that has waited longest, until all are deleted.
#[tokio::test]
async fn a_pass_without_time_goes_on_with_one_file() {
    let (mut log, paths) = many(3).await;
    log.fs.compare_no_more();
    for expected in [
        [Some(READ), Some(0), Some(0)],
        [None, Some(0), Some(0)],
        [None, Some(READ), Some(0)],
        [None, None, Some(0)],
        [None, None, Some(READ)],
        [None, None, None],
    ] {
        log.pass().await;
        assert_eq!(compared(&log, &paths), expected);
    }
}

/// The one that has waited longest is first, the one with the least left to
/// compare is second, and so on.
#[tokio::test]
async fn deletes_are_started_by_how_long_they_wait_and_by_what_is_left() {
    let (mut log, paths) = many(4).await;
    let now = Instant::now();
    let mut order = |files: [(u64, usize); 4]| -> Vec<usize> {
        let mut due = Vec::new();
        for (n, (len, done)) in files.into_iter().enumerate() {
            let cursor = log.fs.cursors.get_mut(&paths[n]).unwrap();
            let candidate = cursor.delete_candidate_mut().unwrap();
            // The first of the list was committed last.
            candidate.since = now - Duration::from_secs(n as u64);
            candidate.end_byte = len;
            let mut chain = PrefixChain::new();
            chain.update(&vec![b'x'; done]);
            candidate.bytes.hashed = Some(Box::new(chain));
            due.push((n, log.fs.due_delete(&paths[n]).unwrap()));
        }
        in_turns(due).into_iter().map(|(n, _)| n).collect()
    };
    assert_eq!(order([(50, 0), (500, 0), (100, 0), (900, 0)]), [3, 0, 2, 1]);
    // Of the second, 40 bytes are left.
    assert_eq!(
        order([(50, 0), (500, 460), (100, 0), (900, 0)]),
        [3, 1, 2, 0]
    );
}

/// The time of a pass is over when every place of the pool has used its own.
#[test]
fn files_are_started_until_the_time_of_every_place_is_over() {
    let each = Duration::from_millis(250);
    let of_all = Duration::from_millis(250 * FILE_READ_CONCURRENCY as u64);
    let just_before = of_all - Duration::from_nanos(1);
    for (turn, spent, starts) in [
        (0, Duration::ZERO, true),
        (0, of_all, true),
        (1, Duration::ZERO, true),
        (1, each, true),
        (1, just_before, true),
        (1, of_all, false),
        (FILE_READ_CONCURRENCY + 1, just_before, true),
        (FILE_READ_CONCURRENCY + 1, of_all, false),
    ] {
        assert_eq!(may_start(turn, spent, each), starts, "{turn}, {spent:?}");
    }
    // Without any time only the first is started.
    assert!(may_start(0, Duration::ZERO, Duration::ZERO));
    assert!(!may_start(1, Duration::ZERO, Duration::ZERO));
}

/// A file that somebody removes before its delete is no file that cannot be
/// read.
#[tokio::test]
async fn a_file_removed_before_its_delete_is_not_read() {
    let mut log = Log::new(false, true);
    log.fs.hash_for = Duration::ZERO;
    log.write(0, &long(2));
    log.pass().await.unwrap();
    assert_eq!(log.fs.still_to_compare().len(), 1, "the control");
    let sources = log.fs.discover_sources().await.unwrap();
    std::fs::remove_file(log.at()).unwrap();
    let (events, _guard) = Events::capture();
    let read = log
        .fs
        .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO);
    let report = read.await.unwrap();
    assert!(report.outcomes.iter().all(|one| one.result.is_ok()));
    assert_eq!(events.levels("it is gone"), [tracing::Level::INFO]);
    assert!(log.fs.still_to_compare().is_empty());
}

/// Removed or renamed between two passes, the file is in no list any more, and
/// waits for nothing. One that this pass was not given still does.
#[tokio::test]
async fn a_file_that_leaves_between_two_passes_is_not_waited_for() {
    let (mut log, paths) = many(3).await;
    log.fs.hash_for = Duration::ZERO;
    log.pass().await;
    assert_eq!(log.fs.still_to_compare().len(), 3, "the control");
    std::fs::remove_file(&paths[0]).unwrap();
    std::fs::rename(&paths[1], log.dir.path().join("old")).unwrap();
    let nothing = log
        .fs
        .read_all_batch_candidates(&[], 100, 1 << 20, Duration::ZERO);
    nothing.await.unwrap();
    let waiting = log.fs.still_to_compare();
    let waiting: Vec<_> = waiting
        .iter()
        .map(|file| &file.source.source_name)
        .collect();
    assert_eq!(waiting, [&paths[2]]);
}

fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// A commit deletes a file of one read at once. It does not wait for a longer
/// one: the next pass deletes that, at once if it has the time.
#[tokio::test]
async fn a_commit_deletes_a_short_file_and_the_next_pass_a_long_one() {
    for (reads, by_the_commit) in [(1, true), (2, false)] {
        let mut log = Log::new(true, true);
        log.fs.hash_for = Duration::from_secs(600);
        log.write(0, &long(reads));
        log.pass().await.unwrap();
        assert_eq!(log.is_there(), !by_the_commit, "{reads}");
        log.pass().await;
        assert!(!log.is_there(), "{reads}");
    }
}

/// Batches are read ahead: one is committed when the next one is read already.
/// The digest goes on over what is read, not from what is committed.
#[tokio::test]
async fn a_file_that_is_read_ahead_of_its_commits_keeps_its_digest() {
    for (mode, whole) in MODES {
        let mut log = Log::new(whole, true);
        log.fs.delete_quiet = Duration::from_secs(3600);
        log.write(0, &start());
        let first = log.read().await.remove(0).progress_end;
        log.write(log.len(), &end());
        let second = log.read().await.remove(0).progress_end;
        log.fs.commit_progress(&first).await.unwrap();
        log.write(log.len(), "more\n");
        let third = log.read().await.remove(0).progress_end;
        log.fs.commit_progress(&second).await.unwrap();
        log.fs.delete_quiet = Duration::ZERO;
        log.fs.commit_progress(&third).await.unwrap();
        assert!(!log.is_there(), "{mode}");
    }
}

/// A digest is of the bytes below one position, and taken for no other.
#[test]
fn a_digest_is_handed_on_only_for_where_it_ends() {
    let mut chain = PrefixChain::new();
    chain.update(b"one\n");
    let digest = SeededDigest::of(&chain.digest()).unwrap();
    for state in [
        PrefixState::Hashed(chain),
        PrefixState::Seeded { at: 4, digest },
    ] {
        for (at, known) in [(0, None), (3, None), (4, Some(digest)), (5, None)] {
            assert_eq!(PrefixState::seed_at(Some(&state), at), known, "{at}");
        }
    }
    assert_eq!(PrefixState::seed_at(None, 0), None);
}

/// What happens to the path of a file while it is hashed, and what is said.
#[tokio::test]
async fn a_file_that_leaves_its_path_while_it_is_compared_is_kept() {
    for (change, said) in [
        ("renamed", "it is gone"),
        ("rotated", "another file (inode"),
        ("touched", "its mtime or ctime changed"),
        (
            "touched, and its directory closed",
            "its mtime or ctime changed",
        ),
    ] {
        let mut log = Log::new(false, true);
        log.write(0, &start());
        let to = log.dir.path().join("a.log.1");
        let kept = if change.starts_with("touched") {
            Path::new(&log.at()).to_path_buf()
        } else {
            to.clone()
        };
        log.fs.while_hashed = Some(std::sync::Arc::new(move |path: &Path| {
            // The clock of a filesystem goes in ticks of some milliseconds.
            std::thread::sleep(Duration::from_millis(30));
            if change.starts_with("touched") {
                set_mode(path, 0o600);
                if change != "touched" {
                    set_mode(path.parent().unwrap(), 0);
                }
                return;
            }
            std::fs::rename(path, &to).unwrap();
            if change == "rotated" {
                std::fs::write(path, "new\n").unwrap();
            }
        }));
        let (events, _guard) = Events::capture();
        log.pass().await.unwrap();
        set_mode(log.dir.path(), 0o700);
        assert_eq!(events.levels("not deleting").len(), 1, "{change}");
        assert_eq!(events.levels(said).len(), 1, "{change}");
        assert_eq!(std::fs::read_to_string(kept).unwrap(), start(), "{change}");
        assert_eq!(log.is_there(), change != "renamed", "{change}");
    }
}

/// What came before a failed batch was read again, in the test below.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Before {
    /// The batch before it was committed.
    Committed,
    /// It was committed by another process, with a digest.
    CommittedThenRestart,
    /// With a row that has none, as one from before v0.12.0.
    CommittedWithoutDigest,
    /// It was committed after the failure, before the range was read again.
    CommittedMeanwhile,
    /// It was committed only after the range was read again.
    CommittedLast,
}

/// A batch fails, and its range is read again: the digest goes on from there,
/// also if that is above the committed point, and the file is deleted. With a row
/// that has no digest the file has none, and is kept.
#[tokio::test]
async fn a_file_a_batch_of_which_failed_is_deleted_if_it_has_a_digest() {
    for (mode, whole) in MODES {
        for (before, deleted) in [
            (Before::Committed, true),
            (Before::CommittedThenRestart, true),
            (Before::CommittedWithoutDigest, false),
            (Before::CommittedMeanwhile, true),
            (Before::CommittedLast, true),
        ] {
            let case = format!("{mode}, {before:?}");
            let mut log = Log::new(whole, true);
            log.fs.delete_quiet = Duration::from_secs(3600);
            log.write(0, &start());
            let mut row = log.read().await.remove(0).progress_end;
            if before == Before::CommittedWithoutDigest {
                row = row.with_prefix_digest(None);
            }
            let meanwhile = matches!(before, Before::CommittedMeanwhile | Before::CommittedLast);
            if !meanwhile {
                log.fs.commit_progress(&row).await.unwrap();
            }
            if !meanwhile && before != Before::Committed {
                log.restart(&row);
                log.fs.delete_quiet = Duration::from_secs(3600);
            }
            log.write(log.len(), &end());
            let failed = log.read().await.remove(0);
            log.fs
                .replay_from_marker(&failed.progress_start)
                .await
                .unwrap();
            if before == Before::CommittedMeanwhile {
                log.fs.commit_progress(&row).await.unwrap();
            }
            let again = log.read().await.remove(0);
            assert_eq!(again.records, failed.records, "{case}: the control");
            if before == Before::CommittedLast {
                log.fs.commit_progress(&row).await.unwrap();
            }
            let (events, _guard) = Events::capture();
            log.fs.delete_quiet = Duration::ZERO;
            log.fs.commit_progress(&again.progress_end).await.unwrap();
            log.passes().await;
            assert_eq!(log.is_there(), !deleted, "{case}");
            let said = events.levels(NO_DIGEST).len();
            assert_eq!(said, usize::from(!deleted), "{case}");
        }
    }
}

/// Several batches of one file are on their way, and one in the middle fails. Each
/// of the reads before it can be where the file is read again from.
#[tokio::test]
async fn a_file_read_again_from_between_two_batches_keeps_its_digest() {
    for (mode, whole) in MODES {
        for failed in 0..4 {
            let case = format!("{mode}, {failed}");
            let mut log = Log::new(whole, true);
            log.fs.delete_quiet = Duration::from_secs(3600);
            let mut reads = Vec::new();
            for _ in 0..4 {
                log.write(if reads.is_empty() { 0 } else { log.len() }, &end());
                reads.push(log.read().await.remove(0));
            }
            log.fs
                .replay_from_marker(&reads[failed].progress_start)
                .await
                .unwrap();
            let again = log.read().await;
            let last = again.last().unwrap().progress_end.clone();
            for read in &reads[..failed] {
                log.fs.commit_progress(&read.progress_end).await.unwrap();
            }
            log.fs.delete_quiet = Duration::ZERO;
            log.fs.commit_progress(&last).await.unwrap();
            log.passes().await;
            assert!(!log.is_there(), "{case}");
        }
    }
}

/// Without the delete the rows of a range that is read again have a digest too:
/// it is what shows that the range which failed is archived. And nothing is kept
/// of a file once all that was read of it is committed.
#[tokio::test]
async fn without_the_delete_a_range_read_again_has_a_digest_and_nothing_stays() {
    for (mode, whole) in MODES {
        for before_the_first in [false, true] {
            for failed in 0..4 {
                let case = format!("{mode}, {before_the_first}, {failed}");
                let mut log = Log::new(whole, false);
                log.write(0, &start());
                if before_the_first {
                    log.pass().await.unwrap();
                    assert!(log.fs.cursors[&log.at()].digests().is_empty(), "{case}");
                }
                let mut reads = Vec::new();
                for _ in 0..4 {
                    log.write(log.len(), &end());
                    reads.push(log.read().await.remove(0));
                }
                log.fs
                    .replay_from_marker(&reads[failed].progress_start)
                    .await
                    .unwrap();
                let kept = log.fs.cursors[&log.at()].digests().len();
                // From the committed point it goes on with the cursor's own.
                assert_eq!(kept > 0, failed > 0, "{case}");
                let again = log.read().await;
                for read in &again {
                    let digest = read.progress_end.prefix_digest();
                    assert!(digest.is_some(), "{case}");
                }
                let last = again.last().unwrap().progress_end.clone();
                assert_eq!(
                    last.prefix_digest(),
                    reads[3].progress_end.prefix_digest(),
                    "{case}: of the same bytes"
                );
                for read in &reads[..failed] {
                    log.fs.commit_progress(&read.progress_end).await.unwrap();
                    // None of what is below the committed point is kept.
                    let ProgressMarker::File { end_byte, .. } = &read.progress_end else {
                        panic!("{case}: {read:?}");
                    };
                    let first = log.fs.cursors[&log.at()].digests().first();
                    assert_eq!(first.map(|(at, _)| at), Some(end_byte), "{case}");
                }
                log.fs.commit_progress(&last).await.unwrap();
                assert!(log.fs.cursors[&log.at()].digests().is_empty(), "{case}");
                log.passes().await;
                assert!(log.fs.cursors[&log.at()].digests().is_empty(), "{case}");
                // Nor after a start, whose first read finds nothing new.
                log.restart(&last);
                assert!(log.pass().await.is_none(), "{case}");
                let cursor = &log.fs.cursors[&log.at()];
                let read = cursor
                    .seen
                    .as_ref()
                    .is_some_and(|seen| seen.mtime.is_some());
                assert!(read, "{case}: the control: it is read");
                assert!(cursor.digests().is_empty(), "{case}");
                assert!(log.is_there(), "{case}");
            }
        }
    }
}

/// Without the delete, a start commits a batch that was VERIFIED when the engine
/// stopped, before it has read the file. Only that row knows the digest of what is
/// below, and what is read next has one because of it.
#[tokio::test]
async fn without_the_delete_a_batch_committed_by_a_start_hands_its_digest_on() {
    for (mode, whole) in MODES {
        let mut log = Log::new(whole, false);
        log.write(0, &start());
        let verified = log.read().await.remove(0).progress_end;
        log.fs = Log::source(&log.dir, whole, false);
        log.fs.commit_progress(&verified).await.unwrap();
        let from = log.len();
        log.write(from, &end());
        let reads = log.read().await;
        let begins = reads[0].progress_start.range_token();
        assert_eq!(begins, format!("b{from}-{from}"), "{mode}");
        let after = reads.last().unwrap().progress_end.prefix_digest().cloned();
        assert!(after.is_some(), "{mode}");
        // As a read of all of it from byte 0 has it.
        log.fs = Log::source(&log.dir, whole, false);
        let all = log.read().await.pop().unwrap();
        assert_eq!(after.as_ref(), all.progress_end.prefix_digest(), "{mode}");
    }
}

/// The digests a cursor keeps: that of the committed point, and of each read
/// after it that is not read again.
#[test]
fn a_cursor_keeps_the_digests_it_can_be_read_again_from() {
    let digest = |n: u8| SeededDigest {
        chain: [n; 32],
        sha256: [n; 32],
    };
    let kept = |cursor: &FileCursor| -> Vec<(u64, u8)> {
        let of = |(at, digest): &(u64, SeededDigest)| (*at, digest.chain[0]);
        cursor.digests().iter().map(of).collect()
    };
    let mut cursor = FileCursor::default();
    cursor.note_digest(0, 10, None);
    assert!(cursor.rare.is_none(), "nothing is kept for nothing");
    for n in 1..=4 {
        let end = u64::from(n) * 10;
        cursor.note_digest(end - 10, end, Some(digest(n)));
    }
    assert_eq!(kept(&cursor), [(10, 1), (20, 2), (30, 3), (40, 4)]);
    cursor.note_committed_digest(20, Some(digest(2)));
    assert_eq!(kept(&cursor), [(20, 2), (30, 3), (40, 4)]);

    // Moved to where a read ended, and to where none did.
    for (at, known) in [(30, Some(digest(3))), (31, None)] {
        cursor.prefix = None;
        cursor.read_byte = at;
        cursor.take_up_digest();
        assert_eq!(PrefixState::seed_at(cursor.prefix.as_ref(), at), known);
    }
    // Read again from 30, and once more without a byte.
    cursor.note_digest(30, 35, Some(digest(5)));
    cursor.note_digest(35, 35, Some(digest(5)));
    assert_eq!(kept(&cursor), [(20, 2), (30, 3), (35, 5)]);
    cursor.note_digest(20, 25, None);
    assert_eq!(kept(&cursor), [(20, 2)]);

    for n in 0..MAX_DIGESTS as u64 {
        cursor.note_digest(20 + n, 21 + n, Some(digest(6)));
    }
    assert_eq!(cursor.digests().len(), MAX_DIGESTS);
    assert_eq!(
        kept(&cursor)[..2],
        [(20, 2), (22, 6)],
        "not the committed one"
    );
    cursor.note_committed_digest(1000, None);
    assert!(cursor.rare.is_none());
}

/// WARN again after an hour, and INFO between.
#[test]
fn a_file_without_a_digest_is_named_at_warn_once_an_hour() {
    let start = Instant::now();
    let mut warned = None;
    for (after, level) in [
        (0, tracing::Level::WARN),
        (1, tracing::Level::INFO),
        (3_599, tracing::Level::INFO),
        (3_600, tracing::Level::WARN),
        (3_601, tracing::Level::INFO),
        (7_200, tracing::Level::WARN),
    ] {
        let now = start + Duration::from_secs(after);
        assert_eq!(hourly(&mut warned, now), level, "{after}");
    }
}

/// The hole reaches into the last block before the point a restart reads on
/// from. That block is read again and is not the one that was archived: there is
/// no digest from then on, and the file is kept for that.
#[tokio::test]
async fn a_file_filled_just_below_where_a_restart_reads_on_is_not_deleted() {
    for (mode, whole) in MODES {
        let mut log = Log::new(whole, true);
        log.fs.delete_quiet = Duration::from_secs(3600);
        log.write(0, &start());
        // Ends a page and a bit below the end of the file.
        let last = &end()[..5000];
        let last = format!("{}\n", &last[..last.rfind('\n').unwrap()]);
        log.write(start().len() + HOLE, &last);
        let row = log.pass().await.unwrap();
        log.restart(&row);
        log.write(start().len(), &filling(HOLE));
        log.write(log.len(), &end());
        let (events, _guard) = Events::capture();
        log.passes().await;
        assert!(log.is_there(), "{mode}");
        assert_eq!(events.levels(NO_DIGEST).len(), 1, "{mode}");
    }
}

/// Recovery commits the VERIFIED batch that follows the seed: the digest is
/// that batch's from there on, and what comes after it is read on with it.
#[tokio::test]
async fn a_file_a_batch_of_which_recovery_committed_is_deleted() {
    for (mode, whole) in MODES {
        let mut log = Log::new(whole, true);
        log.fs.delete_quiet = Duration::from_secs(3600);
        log.write(0, &start());
        let row = log.pass().await.unwrap();
        log.write(log.len(), &end());
        let verified = log.read().await.remove(0).progress_end;
        log.write(log.len(), "more\n");
        log.restart(&row);
        log.fs.commit_progress(&verified).await.unwrap();
        log.passes().await;
        assert!(!log.is_there(), "{mode}");
    }
}

/// A file is renamed while the engine runs and reads it, with the delete off:
/// its rows under the new name have the digest of the whole file, so it can be
/// deleted once the delete is turned on. Not if something that was read of it
/// under the old name was not committed by then.
#[tokio::test]
async fn a_file_that_is_renamed_keeps_its_digest() {
    for (mode, whole) in MODES {
        for committed in [true, false] {
            let case = format!("{mode}, committed {committed}");
            let mut log = Log::new(whole, false);
            log.write(0, &start());
            log.pass().await.unwrap();
            log.write(log.len(), &end());
            if committed {
                log.pass().await.unwrap();
            } else {
                assert_eq!(log.read().await.len(), 1, "{case}");
            }
            log.write(log.len(), "more\n");
            let to = log.dir.path().join("b.log");
            std::fs::rename(log.at(), &to).unwrap();
            let read = log.read().await.remove(0);
            let ProgressMarker::File {
                path, start_byte, ..
            } = &read.progress_start
            else {
                panic!("{case}: a file marker");
            };
            assert_eq!(*path, to.display().to_string(), "{case}");
            assert_ne!(*start_byte, 0, "{case}: the control, it is resumed");
            let mut chain = PrefixChain::new();
            chain.update(&std::fs::read(&to).unwrap());
            let whole_file = committed.then(|| chain.digest());
            let digest = read.progress_end.prefix_digest().cloned();
            assert_eq!(digest, whole_file, "{case}");
        }
    }
}

/// A row that has no digest keeps the file, with one line.
#[tokio::test]
async fn a_file_without_a_digest_is_kept() {
    for (mode, whole) in MODES {
        let mut log = Log::new(whole, true);
        log.fs.delete_quiet = Duration::from_secs(3600);
        log.write(0, &start());
        let row = log.pass().await.unwrap().with_prefix_digest(None);
        log.restart(&row);
        let (events, _guard) = Events::capture();
        log.passes().await;
        assert!(log.is_there(), "{mode}");
        assert_eq!(events.levels(NO_DIGEST).len(), 1, "{mode}");
        assert!(log.fs.cursors[&log.at()].delete_candidate().is_none());
    }
}

/// The comparison by itself: what each way it can end is told by.
#[test]
fn a_comparison_ends_with_what_it_found() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.log");
    let len = 2 * READ + 7;
    let text = vec![b'x'; len as usize];
    std::fs::write(&path, &text).unwrap();
    let digest = |bytes: &[u8]| {
        let mut chain = PrefixChain::new();
        chain.update(bytes);
        SeededDigest::of(&chain.digest()).unwrap()
    };
    let file = File::open(&path).unwrap();
    let later = Time::Until(Instant::now() + Duration::from_secs(3600));
    let over = |time, end, archived, file: &File, opened: bool| {
        let mut chain = PrefixChain::new();
        let found = compare(file, end, archived, &mut chain, time, || opened);
        (found, chain.pos())
    };

    for time in [later, Time::All] {
        let same = over(time, len, digest(&text), &file, false);
        assert!(matches!(same, (Compared::Same, at) if at == len));
        let other = over(time, len, digest(&text[1..]), &file, false);
        assert!(matches!(other, (Compared::Other, _)));
    }

    // In as many attempts as it takes, each from where the last one stopped.
    for time in [Time::OneRead, Time::Until(Instant::now())] {
        let mut stops = Vec::new();
        let mut chain = PrefixChain::new();
        let last = loop {
            match compare(&file, len, digest(&text), &mut chain, time, || false) {
                Compared::NotYet => stops.push(chain.pos()),
                last => break last,
            }
        };
        assert_eq!(stops, [READ, 2 * READ]);
        assert!(matches!(last, Compared::Same));
    }

    // Only the archived bytes count.
    for end in [9, READ, READ + 9] {
        let first = digest(&text[..end as usize]);
        let of_a_part = over(later, end, first, &file, false);
        assert!(matches!(of_a_part, (Compared::Same, at) if at == end));
    }

    // What was read before the file was opened, or could not be read, stays.
    let opened = over(later, len, digest(&text), &file, true);
    assert!(matches!(opened, (Compared::Opened, READ)), "{opened:?}");
    let short = over(later, len + 1, digest(&text), &file, false);
    assert!(
        matches!(short, (Compared::EndsAt(at), _) if at == len),
        "{short:?}"
    );
    let closed = File::options().write(true).open(&path).unwrap();
    let unread = over(later, len, digest(&text), &closed, false);
    assert!(
        matches!(unread, (Compared::Unreadable(0, _), 0)),
        "{unread:?}"
    );
    assert_eq!(Bytes::new(None).done(), 0);
}

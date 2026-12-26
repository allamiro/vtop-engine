//! A copy of what a file held before its present content
//! ([`super::replaced`]).

use super::replaced::*;
use super::*;

const PAGE: usize = ContentFingerprint::MAX_LEN;

fn inode_at(path: &str) -> u64 {
    inode_of(&std::fs::metadata(path).unwrap()).unwrap()
}

/// The row of `text`, archived to `end` from the file now at `path`.
fn row(path: &str, text: &[u8], end: usize) -> CommittedFile {
    let mut chain = PrefixChain::new();
    chain.update(&text[..end]);
    CommittedFile {
        path: path.to_owned(),
        archived: ArchivedEnd {
            inode: Some(inode_at(path)),
            end_byte: end as u64,
            content: ContentFingerprint::of(text),
            tail: ContentFingerprint::of_tail(&text[..end]),
        },
        observed_size: Some(text.len() as u64),
        prefix: Some(chain.digest()),
        ctime: None,
    }
}

fn replaced(row: &CommittedFile, replaced_at: DateTime<Utc>) -> ReplacedContent {
    ReplacedContent {
        batch_id: format!("{:?}", row.prefix),
        row: row.clone(),
        replaced_at,
    }
}

/// `app.log` held `old`, archived to its end, and then `new`, archived too.
struct Rotated {
    dir: tempfile::TempDir,
    old: CommittedFile,
    new: CommittedFile,
}

impl Rotated {
    fn new(old: &[u8], new: &[u8]) -> Self {
        Self::new_in(tempfile::tempdir().unwrap(), old, new)
    }

    fn new_in(dir: tempfile::TempDir, old: &[u8], new: &[u8]) -> Self {
        let log = dir.path().join("app.log").display().to_string();
        std::fs::write(&log, old).unwrap();
        let old = row(&log, old, old.len());
        std::fs::write(&log, new).unwrap();
        let new = row(&log, new, new.len());
        assert_eq!(old.archived.inode, new.archived.inode, "copytruncate");
        Self { dir, old, new }
    }

    fn at(&self, name: &str) -> String {
        self.dir.path().join(name).display().to_string()
    }

    fn write(&self, name: &str, text: &[u8]) -> String {
        std::fs::write(self.at(name), text).unwrap();
        self.at(name)
    }

    /// A source at a start: the seed of `app.log`, and what the ledger has
    /// behind it.
    async fn start(&self, contents: &[ReplacedContent]) -> (FileSource, Vec<Recognised>) {
        let rows = LedgerRows::whole_contents(contents);
        self.start_with(contents, &rows).await
    }

    async fn start_with(
        &self,
        contents: &[ReplacedContent],
        rows: &LedgerRows,
    ) -> (FileSource, Vec<Recognised>) {
        let mut fs = self.seeded(false);
        let mut first = fs.wanted_rows().expect("a file no seed names");
        first.keep([self.new.clone()]);
        let of_newest = LedgerRows::whole(&first.kept);
        let (none, undecided) = fs.recognise(&first, &of_newest).await;
        assert_eq!((none, undecided.is_none()), (vec![], true), "precondition");
        let mut wanted = fs.wanted_contents().expect("a file no seed names");
        for content in contents {
            wanted.keep(content.clone());
        }
        let recognised = fs.recognise_replaced(wanted, rows).await;
        (fs, recognised)
    }

    fn seeded(&self, delete_after_commit: bool) -> FileSource {
        let pattern = vec![self.at("app.log*")];
        let mut fs = FileSource::new(pattern, TelemetryFormat::Raw, delete_after_commit);
        let row = &self.new;
        fs.seed_committed_from(
            &row.path,
            row.archived.end_byte,
            row.archived.inode,
            row.observed_size,
            row.archived.content.clone(),
            row.archived.tail.clone(),
        );
        fs
    }
}

/// What is read of `path`, and the digest the last read records.
async fn read(fs: &mut FileSource, path: &str) -> (Vec<u8>, Option<PrefixDigest>) {
    let sources = fs.discover_sources().await.unwrap();
    let source = sources.iter().find(|s| s.source_name == path).unwrap();
    let reads = fs
        .read_batch_candidates(source, 10_000, 1 << 20, Duration::ZERO)
        .await
        .unwrap();
    let records = reads.iter().flat_map(|read| &read.records);
    let bytes = records.flat_map(|line| [line.as_slice(), b"\n"].concat());
    let last = reads.last().and_then(|r| r.progress_end.prefix_digest());
    (bytes.collect(), last.cloned())
}

/// The copy is resumed where the archive of the old content ends, what is
/// behind that is read, and the digest goes on from the proof. Before, the
/// copy was read from its first byte.
#[tokio::test]
async fn a_copy_of_what_a_file_held_before_is_resumed_at_its_end() {
    let log = Rotated::new(b"one\ntwo\n", b"new\n");
    for text in ["one\ntwo\n", "one\ntwo\nthree\n"] {
        let copy = log.write("app.log.1", text.as_bytes());
        let (mut fs, recognised) = log.start(&[replaced(&log.old, Utc::now())]).await;
        assert_eq!(
            recognised,
            [Recognised {
                path: copy.clone(),
                from_path: log.at("app.log"),
                end_byte: 8,
            }]
        );
        let (bytes, digest) = read(&mut fs, &copy).await;
        assert_eq!(bytes, &text.as_bytes()[8..]);
        if !bytes.is_empty() {
            assert_eq!(digest, row(&copy, text.as_bytes(), text.len()).prefix);
        }
        let (bytes, _) = read(&mut fs, &log.at("app.log")).await;
        assert!(bytes.is_empty(), "the original is archived");
    }
}

/// A file that is not a copy of all that was archived, or that cannot be told
/// from one, is read from its first byte.
#[tokio::test]
async fn a_file_that_is_not_such_a_copy_is_read_from_its_start() {
    type Change = fn(&Rotated, &mut Vec<u8>, &mut ReplacedContent);
    let cases: [(&str, Change); 14] = [
        ("other bytes between the same two pages", |_, text, _| {
            text[PAGE + 10] = b'X';
        }),
        ("another last page", |_, text, _| {
            let at = text.len() - 5;
            text[at] = b'X';
        }),
        ("another first page", |_, text, _| text[5] = b'X'),
        ("truncated and refilled to the same length", |_, text, _| {
            let at = text.len();
            text[PAGE..at].fill(b'X');
            text[at - 1] = b'\n';
        }),
        ("shorter than what was archived", |_, text, _| {
            text.truncate(PAGE + 500);
            text.push(b'\n');
        }),
        ("shorter than the original was seen", |_, text, content| {
            content.row.observed_size = Some(text.len() as u64 + 1);
        }),
        ("written after the content was replaced", |_, _, content| {
            content.replaced_at -= chrono::Duration::hours(2);
        }),
        ("the original holds the bytes again", |log, text, _| {
            log.write("app.log", text);
        }),
        ("the inode of the original", |log, _, content| {
            content.row.archived.inode = Some(inode_at(&log.at("app.log.1")));
        }),
        ("the same path", |log, _, content| {
            content.row.path = log.at("app.log.1");
        }),
        ("a row without a digest", |_, _, content| {
            content.row.prefix = None;
        }),
        ("a row without a first page", |_, _, content| {
            content.row.archived.content = None;
        }),
        ("a row without a last page", |_, _, content| {
            content.row.archived.tail = None;
        }),
        ("a row without an inode", |_, _, content| {
            content.row.archived.inode = None;
        }),
    ];
    let old: Vec<u8> = (0..1_500)
        .flat_map(|n| format!("{n:08}\n").into_bytes())
        .collect();
    assert!(old.len() > 3 * PAGE, "a page of neither fingerprint");
    for (case, change) in cases {
        let log = Rotated::new(&old, b"new\n");
        let mut text = old.clone();
        let mut content = replaced(&log.old, Utc::now() + chrono::Duration::hours(1));
        let copy = log.write("app.log.1", &text);
        let (_, proven) = log.start(std::slice::from_ref(&content)).await;
        assert_eq!(proven.len(), 1, "{case}: a copy without the change");

        change(&log, &mut text, &mut content);
        log.write("app.log.1", &text);
        let (mut fs, recognised) = log.start(&[content]).await;
        assert!(recognised.is_empty(), "{case}: {recognised:?}");
        let (bytes, _) = read(&mut fs, &copy).await;
        assert_eq!(bytes, text, "{case}: from its first byte");
    }
}

/// The row at the end of a content says what was read below it. `[10, 20)` was
/// lost, so the copy is resumed there: by a row that is behind the newest, and
/// by the newest one.
#[tokio::test]
async fn a_copy_is_resumed_where_a_range_of_its_original_is_missing() {
    let old: Vec<u8> = (0..1_000)
        .flat_map(|n| format!("line {n:04}\n").into_bytes())
        .collect();
    for newest in [false, true] {
        for (from, to) in [(10, 20), (PAGE + 100, 2 * PAGE), (0, 10)] {
            let log = Rotated::new(&old, b"new\n");
            let copy = log.write("app.log.1", &old);
            let of = |start: usize, end: usize| LedgerRow {
                start_byte: start as u64,
                end_byte: end as u64,
                prefix: row(&copy, &old, end.max(1)).prefix,
                ..archived::whole(&log.old)
            };
            let rows = [of(to, old.len()), of(0, from)];
            let (mut fs, recognised) = if newest {
                let mut fs = log.seeded(false);
                let mut wanted = fs.wanted_rows().unwrap();
                wanted.keep([log.old.clone()]);
                let rows = LedgerRows::given(&log.old, &rows);
                let (recognised, _) = fs.recognise(&wanted, &rows).await;
                (fs, recognised)
            } else {
                let content = replaced(&log.old, Utc::now());
                let rows = LedgerRows::given_content(&content, &rows);
                log.start_with(&[content], &rows).await
            };
            let at = format!("newest: {newest}, {from}..{to}");
            let ends: Vec<u64> = recognised.iter().map(|file| file.end_byte).collect();
            let want: &[u64] = if from == 0 { &[] } else { &[from as u64] };
            assert_eq!(ends, want, "{at}");
            let (bytes, digest) = read(&mut fs, &copy).await;
            assert_eq!(bytes, old[from..], "{at}");
            assert_eq!(digest, row(&copy, &old, old.len()).prefix, "{at}");
        }
    }
}

/// The time a content was replaced is a bound a copy can meet exactly.
#[tokio::test]
async fn a_copy_written_as_its_content_was_replaced_is_a_copy() {
    let log = Rotated::new(b"one\ntwo\n", b"new\n");
    let copy = log.write("app.log.1", b"one\ntwo\n");
    let written = std::fs::metadata(&copy).unwrap().modified().unwrap();
    let (_, recognised) = log.start(&[replaced(&log.old, written.into())]).await;
    assert_eq!(recognised.len(), 1);
}

/// Other bytes of the same length, and the old mtime put back: only the ctime
/// tells that the file is not the one that was hashed.
#[cfg(unix)]
#[tokio::test]
async fn a_copy_that_is_written_over_while_it_is_compared_is_read_from_its_start() {
    let log = Rotated::new(b"one\ntwo\n", b"new\n");
    let copy = log.write("app.log.1", b"one\ntwo\n");
    let mtime = std::fs::metadata(&copy).unwrap().modified().unwrap();
    let writer = copy.clone();
    let write_over = move || {
        // A later second, so a coarse ctime still moves.
        std::thread::sleep(Duration::from_millis(1100));
        std::fs::write(&writer, b"ONE\nTWO\n").unwrap();
        let file = std::fs::File::options().write(true).open(&writer).unwrap();
        file.set_modified(mtime).unwrap();
    };
    READ_HOOKS
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .insert(copy.clone(), Box::new(write_over));
    let (mut fs, recognised) = log.start(&[replaced(&log.old, Utc::now())]).await;
    let now = std::fs::metadata(&copy).unwrap().modified().unwrap();
    assert_eq!(now, mtime, "precondition: the mtime tells nothing");
    assert_eq!(recognised.len(), 0);
    assert_eq!(read(&mut fs, &copy).await.0, b"ONE\nTWO\n");
}

/// A copy whose mtime no date can hold does not stop the start. Nothing shows
/// when it was written, so it is read from its first byte. On tmpfs, which
/// keeps such a time; ext4 does not.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_copy_with_an_absurd_mtime_is_read_from_its_start() {
    let dir = tempfile::tempdir_in("/dev/shm").unwrap();
    let log = Rotated::new_in(dir, b"one\ntwo\n", b"new\n");
    let copy = log.write("app.log.1", b"one\ntwo\n");
    let at = SystemTime::UNIX_EPOCH + Duration::from_secs(1_770_000_000_000_000);
    let file = std::fs::File::options().write(true).open(&copy).unwrap();
    file.set_modified(at).unwrap();
    assert_eq!(file.metadata().unwrap().modified().unwrap(), at);
    let (mut fs, recognised) = log.start(&[replaced(&log.old, Utc::now())]).await;
    assert_eq!(recognised.len(), 0);
    assert_eq!(read(&mut fs, &copy).await.0, b"one\ntwo\n");
}

/// Two files with the same bytes: each needs a content of its own that was
/// archived. With one, the second can be new lines that look like the old.
#[tokio::test]
async fn a_replaced_content_resumes_one_file() {
    let log = Rotated::new(b"one\ntwo\n", b"new\n");
    for name in ["app.log.1", "app.log.2"] {
        log.write(name, b"one\ntwo\n");
    }
    let content = replaced(&log.old, Utc::now());
    let resumed = |recognised: Vec<Recognised>| -> Vec<String> {
        recognised.into_iter().map(|file| file.path).collect()
    };
    let (_, one) = log.start(std::slice::from_ref(&content)).await;
    assert_eq!(resumed(one), [log.at("app.log.1")]);
    let (_, both) = log.start(&[content.clone(), content.clone()]).await;
    assert_eq!(resumed(both), [log.at("app.log.1"), log.at("app.log.2")]);
    // Another content of the same file stays for the copy of its own.
    let mut other = row(&log.write("app.log.3", b"older\n"), b"older\n", 6);
    other.path = log.at("app.log");
    other.archived.inode = log.old.archived.inode;
    let (_, each) = log.start(&[replaced(&other, Utc::now()), content]).await;
    assert_eq!(resumed(each), [log.at("app.log.1"), log.at("app.log.3")]);
}

/// A file that differs from the copy only between the two pages is no copy, so
/// it does not take the row from the one that is. What is archived would be told
/// right without the digest of every byte: no row counts for such a file.
#[tokio::test]
async fn a_file_with_the_two_pages_of_a_copy_does_not_take_its_row() {
    let old: Vec<u8> = (0..1_500)
        .flat_map(|n| format!("{n:08}\n").into_bytes())
        .collect();
    let mut other = old.clone();
    other[PAGE + 10] = b'X';
    let log = Rotated::new(&old, b"new\n");
    log.write("app.log.1", &other);
    let copy = log.write("app.log.2", &old);
    let (_, recognised) = log.start(&[replaced(&log.old, Utc::now())]).await;
    let resumed: Vec<String> = recognised.into_iter().map(|file| file.path).collect();
    assert_eq!(resumed, [copy]);
}

/// A range that was read again leaves more than one row of a content.
#[tokio::test]
async fn of_several_rows_that_prove_a_copy_the_one_that_ends_last_is_taken() {
    let log = Rotated::new(b"one\ntwo\nthree\n", b"new\n");
    let copy = log.write("app.log.1", b"one\ntwo\nthree\nfour\n");
    let ends = [4, 14, 8].map(|end| {
        let mut row = row(&copy, b"one\ntwo\nthree\n", end);
        row.path = log.at("app.log");
        row.archived.inode = log.old.archived.inode;
        replaced(&row, Utc::now())
    });
    let (mut fs, recognised) = log.start(&ends).await;
    assert_eq!(recognised.len(), 1);
    assert_eq!(recognised[0].end_byte, 14);
    assert_eq!(read(&mut fs, &copy).await.0, b"four\n");
}

/// `[4, 8)` failed and was read again, and so was what is above it. Before the
/// second reading the ledger does not show that all of it was archived.
#[tokio::test]
async fn of_two_rows_with_the_same_end_the_one_that_was_replaced_last_is_taken() {
    let text = b"one\ntwo\nthree\n";
    let log = Rotated::new(text, b"new\n");
    let copy = log.write("app.log.1", text);
    let of = |start: u64, end: usize, committed| LedgerRow {
        start_byte: start,
        end_byte: end as u64,
        prefix: row(&copy, text, end).prefix,
        committed,
        ..archived::whole(&log.old)
    };
    let content = |batch_id: &str, replaced_at| ReplacedContent {
        batch_id: batch_id.into(),
        ..replaced(&log.old, replaced_at)
    };
    let now = Utc::now();
    let late = content("late", now + chrono::Duration::hours(1));
    let mut contents = [content("early", now), late];
    for _ in 0..2 {
        contents.reverse();
        let mut rows = LedgerRows::wanted_for(&contents);
        for (batch_id, one) in [
            ("late", of(8, 14, true)),
            ("", of(4, 8, true)),
            ("early", of(8, 14, true)),
            ("", of(4, 8, false)),
            ("", of(0, 4, true)),
        ] {
            rows.keep(&log.old.path, batch_id, one);
        }
        let (_, recognised) = log.start_with(&contents, &rows).await;
        assert_eq!(recognised[0].end_byte, 14);
        let (_, recognised) = log.start_with(&[content("early", now)], &rows).await;
        assert_eq!(recognised[0].end_byte, 4);
    }
}

/// Nothing is asked of the ledger for files that their seeds name, for empty
/// ones, before anything was archived, or where nothing is recognised.
#[tokio::test]
async fn the_ledger_is_asked_only_for_a_file_no_seed_names() {
    let log = Rotated::new(b"one\n", b"new\n");
    assert!(log.seeded(false).wanted_contents().is_none(), "named");
    log.write("app.log.1", b"");
    assert!(log.seeded(false).wanted_contents().is_none(), "empty");
    log.write("app.log.1", b"one\n");
    assert!(log.seeded(false).wanted_contents().is_some());
    assert!(
        log.seeded(true).wanted_contents().is_none(),
        "deleted later"
    );
    let fresh = FileSource::new(vec![log.at("app.log*")], TelemetryFormat::Raw, false);
    assert!(fresh.wanted_contents().is_none(), "nothing is archived");
}

/// What a start keeps of the ledger does not grow with it: of up to 64 new
/// files, the rows that start like one; of more, those among them with a full
/// page; and of these the 4,096 that were replaced last.
#[test]
fn what_is_kept_of_the_ledger_is_bounded() {
    let log = Rotated::new(b"one\n", b"new\n");
    let text = |n: usize, len: usize| -> Vec<u8> {
        let line = format!("{n:08}\n").into_bytes();
        line.into_iter().cycle().take(len).collect()
    };
    let of = |text: &[u8]| replaced(&row(&log.at("app.log"), text, text.len()), Utc::now());
    let kept = |files: usize, content: &[u8]| {
        // The first file has more than a page, the others less.
        let heads = (0..files).map(|n| text(n, if n == 0 { PAGE } else { 100 }));
        let mut wanted = WantedContents::of(heads);
        wanted.keep(of(content));
        wanted.kept.len()
    };
    for (files, short) in [(1, 0), (2, 1), (64, 1), (65, 0), (200, 0)] {
        assert_eq!(kept(files, &text(0, PAGE + 50)), 1, "{files}: a full page");
        assert_eq!(kept(files, &text(0, 50)), usize::from(files <= 64));
        assert_eq!(kept(files, &text(1, 50)), short, "{files}: a short content");
        assert_eq!(kept(files, &text(1, 101)), 0, "longer than the file");
        assert_eq!(kept(files, &text(1, PAGE + 50)), 0, "{files}: another page");
        assert_eq!(kept(files, &text(999, 50)), 0, "{files}: another content");
    }

    let mut wanted = WantedContents::of([text(0, 100)]);
    let content = of(&text(0, 50));
    let start = Utc::now();
    let at = |n: usize| start + chrono::Duration::seconds(n as i64);
    let mut keep = |n: usize| {
        let mut content = content.clone();
        content.replaced_at = at(n);
        wanted.keep(content);
        wanted.kept.len()
    };
    for n in 1..2 * 4_096 {
        assert_eq!(keep(n), n);
    }
    assert_eq!(keep(0), 4_096);
    let oldest = wanted.kept.iter().map(|content| content.replaced_at).min();
    assert_eq!(oldest, Some(at(4_096)));
}

//! What is held for one file, and how often the ledger is read, however long
//! the file's history is.

use std::os::unix::fs::MetadataExt;

use super::*;

/// A file of its own, all of it archived, with `text`.
struct OneFile {
    _dir: tempfile::TempDir,
    question: ArchiveQuestion,
    text: Vec<u8>,
    store: Arc<dyn StateStore>,
    bucket: Arc<Bucket>,
}

impl OneFile {
    async fn new(text: Vec<u8>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file").display().to_string();
        std::fs::write(&path, &text).unwrap();
        let question = ArchiveQuestion {
            inode: std::fs::metadata(&path).unwrap().ino(),
            end_byte: text.len() as u64,
            path,
        };
        Self {
            _dir: dir,
            question,
            text,
            store: ledger().await,
            bucket: Arc::default(),
        }
    }

    /// Row `n`, of bytes `range` of a file at `path` that held `text`. It is this
    /// file if `other` is 0.
    async fn commit(&self, path: &str, other: u64, n: u32, range: (u64, u64), text: &[u8]) {
        let inode = Some(self.question.inode + other);
        commit_of(
            &*self.store,
            &self.bucket,
            path,
            inode,
            n,
            range,
            Some(text),
        )
        .await;
    }

    async fn said(&self) -> (Answered, usize) {
        said(&self.store, &self.bucket, self.question.clone()).await
    }

    /// How often the ledger is read for it.
    async fn scans(&self) -> usize {
        let round = Round {
            store: self.store.clone(),
            backend: self.bucket.clone(),
            answers: unbounded_channel().0,
            unanswered: AtomicUsize::new(0),
        };
        let file = Asked::new(self.question.clone());
        let left = round.under_its_name(file).await.expect("not covered");
        round.under_other_names(vec![left]).await
    }
}

/// The batches of a renamed file, more than two pages of the ledger. A scan
/// notes one name for them, and every one is asked for.
#[tokio::test]
async fn a_long_history_is_read_a_page_at_a_time() {
    const BATCHES: u32 = 2 * ROWS_PER_PAGE + 5;
    let end = u64::from(BATCHES) * 10;
    let file = OneFile::new(vec![b'a'; end as usize]).await;
    for n in 0..BATCHES {
        let start = u64::from(n) * 10;
        let (range, text) = ((start, start + 10), &file.text);
        file.commit("/log", 0, n, range, text).await;
        // What another file had there. It is not of this one.
        if n % 100 == 0 {
            let other = vec![b'x'; text.len()];
            file.commit("/log", 1, BATCHES + n, range, &other).await;
        }
    }
    let mut searches = [Search::of(Asked::new(file.question.clone()))];
    let mut ends = Ends::new();
    let scan = scan_ledger(&*file.store, &mut searches, &mut ends).await;
    scan.unwrap();
    let [name] = &searches[0].names[..] else {
        panic!("one name");
    };
    assert_eq!(name.newest.1, format!("log-{:05}", BATCHES - 1));
    assert_eq!(name.oldest.as_deref(), Some("log-00000"));
    assert_eq!(searches[0].endings.len(), 1);
    // Every page of them after that one scan.
    assert_eq!(file.scans().await, 1, "scans of the ledger");

    let (found, requests) = file.said().await;
    assert_eq!(found.answer, ArchiveAnswer::There);
    assert_eq!(found.not_asked, None);
    assert_eq!(requests, 2 * BATCHES as usize);
    let first = "s3://b/log-00000.log";
    file.bucket.sizes.lock().unwrap().remove(first);
    let (found, _) = file.said().await;
    assert!(names(&found.answer, first), "{:?}", found.answer);
}

/// Reading stops at the oldest row that the scan noted: a path can have the rows
/// of years before the file.
#[tokio::test]
async fn the_rows_before_a_file_are_not_read() {
    let file = OneFile::new(vec![b'a'; 100]).await;
    for n in 0..50 {
        file.commit("/log", 1, n, (0, 100), &[b'x'; 100]).await;
    }
    file.commit("/log", 0, 50, (0, 100), &file.text).await;
    let mut searches = [Search::of(Asked::new(file.question.clone()))];
    let scan = scan_ledger(&*file.store, &mut searches, &mut Ends::new()).await;
    scan.unwrap();
    let mut names = searches[0].names_of(file.question.inode, None);
    let [name] = &mut names[..] else {
        panic!("one name");
    };
    name.fill(&*file.store, 16).await.unwrap();
    assert_eq!((name.rows.len(), name.has_more), (1, false));
}

/// One scan finds the rows of a renamed file, also when the first ones were
/// pruned, and those of a copy. Each copy before that takes one more.
#[tokio::test]
async fn the_ledger_is_read_once_for_a_copy_and_once_more_for_each_copy_of_one() {
    /// Path, how the inode differs, range.
    type Row = (&'static str, u64, (u64, u64));
    let cases: [(&str, &[Row], usize); 6] = [
        (
            "renamed",
            &[("/log", 0, (0, 100)), ("/log", 0, (100, 200))],
            1,
        ),
        ("renamed, the first pruned", &[("/log", 0, (100, 200))], 1),
        ("nothing is left", &[], 1),
        (
            "a copy of a renamed file",
            &[("/old", 1, (0, 100)), ("/log", 1, (100, 200))],
            1,
        ),
        (
            "a copy of a copy",
            &[("/log", 1, (0, 100)), ("/log.1", 2, (100, 200))],
            2,
        ),
        (
            "a copy of a copy of a copy",
            &[
                ("/log", 1, (0, 50)),
                ("/log.1", 2, (50, 100)),
                ("/log.2", 3, (100, 200)),
            ],
            3,
        ),
    ];
    for (what, rows, scans) in cases {
        let file = OneFile::new((0..=255).chain(0..44).collect()).await;
        for (n, (path, other, range)) in (0..).zip(rows) {
            file.commit(path, *other, n, *range, &file.text).await;
        }
        let path = file.question.path.clone();
        file.commit(&path, 0, 90, (200, 300), &file.text).await;
        assert_eq!(file.scans().await, scans, "{what}");
    }
}

/// A file with more names than are held is kept, and the log says why. With as
/// many as are held it has its answer.
#[tokio::test]
async fn a_file_archived_under_too_many_names_is_kept() {
    let mut file = OneFile::new((0..=255).cycle().take(700).collect()).await;
    let held = MOST_NAMES as u32;
    for n in 0..=held {
        let start = u64::from(n) * 10;
        let range = (start, start + 10);
        let path = format!("/log.{n}");
        file.commit(&path, 0, n, range, &file.text).await;
        file.question.end_byte = range.1;
        if n + 1 < held {
            continue;
        }
        let (found, _) = file.said().await;
        if n < held {
            assert_eq!(found.answer, ArchiveAnswer::There);
            continue;
        }
        assert_eq!(found.answer, ArchiveAnswer::Unknown);
        let why = found.why.unwrap();
        assert!(why.contains("more than 64 names"), "{why}");
    }
}

/// An original that held many texts with the same first page, each archived up
/// to the same byte. The rows that a copy can be read on from are looked at some
/// at a time, and the ledger is read again for the next ones, up to a limit.
#[tokio::test]
async fn a_copy_is_found_among_many_texts_of_the_same_length() {
    let text = |n: u32| [vec![b'a'; 5_000], n.to_be_bytes().to_vec()].concat();
    let most = (MOST_SCANS * MOST_ENDINGS) as u32;
    for (later, scans) in [(MOST_ENDINGS as u32 * 2 + 1, 3), (most, MOST_SCANS)] {
        let file = OneFile::new(text(0)).await;
        let range = (0, file.question.end_byte);
        for n in 0..=later {
            file.commit("/log", 1, n, range, &text(n)).await;
        }
        assert_eq!(file.scans().await, scans, "{later} later ones");
        let (found, _) = file.said().await;
        if later < most {
            assert_eq!(found.answer, ArchiveAnswer::There);
            continue;
        }
        assert_eq!(found.answer, ArchiveAnswer::Unknown);
        let why = found.why.unwrap();
        assert!(why.contains("too many times over"), "{why}");
    }
}

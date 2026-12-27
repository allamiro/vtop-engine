//! What is held for one file, and how often the ledger is read, however long
//! the file's history is. And rows that the search could pass over.

use std::os::unix::fs::MetadataExt;

use super::histories::Ledger;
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
        Self::on(&Ledger::Sqlite, text).await
    }

    async fn on(ledger: &Ledger, text: Vec<u8>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file").display().to_string();
        std::fs::write(&path, &text).unwrap();
        let question = ArchiveQuestion {
            inode: std::fs::metadata(&path).unwrap().ino(),
            end_byte: text.len() as u64,
            path,
            read_apart: 0,
        };
        Self {
            _dir: dir,
            question,
            text,
            store: ledger.empty().await,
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

    /// The same, all of them created at one instant.
    async fn commit_at_once(&self, path: &str, other: u64, n: u32, range: (u64, u64), text: &[u8]) {
        let row = Committed {
            path,
            inode: Some(self.question.inode + other),
            n,
            at: 5,
            state: BatchState::SourceCommitted,
            range,
            text,
            records: Records::Digest,
        };
        commit_row(&*self.store, &self.bucket, row).await;
    }

    async fn said(&self) -> (Answered, usize) {
        said(&self.store, &self.bucket, self.question.clone()).await
    }

    fn search(&self) -> Search {
        let file = Asked::new(self.question.clone(), &Unfinished::default());
        Search::of(file, Arc::default())
    }

    /// A round, and the answers it gives.
    fn round(&self) -> (Round, UnboundedReceiver<Answered>) {
        let (answers, said) = unbounded_channel();
        let round = Round {
            store: self.store.clone(),
            backend: self.bucket.clone(),
            answers,
            unanswered: AtomicUsize::new(0),
            ends_waiting: AtomicUsize::new(0),
        };
        (round, said)
    }

    /// How often the ledger is read for it.
    async fn scans(&self) -> usize {
        let (round, _) = self.round();
        let file = Asked::new(self.question.clone(), &Unfinished::default());
        let left = round.under_its_name(file).await.expect("not covered");
        round.under_other_names(vec![left], &Arc::default()).await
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
    let mut searches = [file.search()];
    let scan = scan_ledger(&*file.store, &mut searches, &mut Seen::new()).await;
    scan.unwrap();
    let [name] = &searches[0].names[..] else {
        panic!("one name");
    };
    assert_eq!(name.newest.0, created_at(BATCHES - 1));
    let oldest = name.oldest.as_ref().map(|((at, _), _)| at);
    assert_eq!(oldest, Some(&created_at(0)));
    assert_eq!(searches[0].endings.len(), 1);
    // Every page of them after that one scan.
    assert_eq!(file.scans().await, 1, "scans of the ledger");

    let (found, requests) = file.said().await;
    assert_eq!(found.answer, ArchiveAnswer::There);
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
    let mut searches = [file.search()];
    let scan = scan_ledger(&*file.store, &mut searches, &mut Seen::new()).await;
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
        let why = found.why.unwrap().to_string();
        assert!(why.contains("more than 64 other names"), "{why}");
        assert!(why.contains("stays until you remove it"), "{why}");
    }
}

/// A range of the file was read again, so the digest of every batch of it is held. With
/// as many batches as are held it is compared with all of them. With more it is kept,
/// and none is held any more. The same if no range was, and the rows do not say when the
/// file was made.
#[tokio::test]
async fn a_file_with_too_many_batches_to_compare_is_kept() {
    let each = (MOST_ENDS..=MOST_ENDS + 2).map(|batches| (batches, false));
    for (batches, is_old) in each.chain([(MOST_ENDS, true), (MOST_ENDS + 1, true)]) {
        let file = OneFile::new(vec![b'a'; batches]).await;
        let mut asked = Asked::new(file.question.clone(), &Unfinished::default());
        let mut chain = PrefixChain::new();
        for start in 0..batches as u64 {
            chain.update(b"a");
            let digest = chain.digest().sha256;
            let range = Range {
                path: &file.question.path,
                inode: Some(file.question.inode),
                start,
                end: start + 1,
                digest: Some(&digest),
                is_dated: !is_old,
            };
            asked
                .again
                .add(&range, !is_old, start + 1 == batches as u64);
        }
        let (round, _) = file.round();
        let found = round.not_as_read(&mut asked).await.unwrap();
        assert_eq!(asked.again.ends.capacity(), 0, "of {batches}");
        if batches == MOST_ENDS {
            assert_eq!(found, None);
            continue;
        }
        let Some(ArchiveAnswer::Unproven(why)) = &found else {
            panic!("{found:?}");
        };
        assert!(why.contains("more than 131072 batches"), "{why}");
        assert_eq!(why.contains("was read again"), !is_old, "{why}");
    }
}

/// The files that wait for a scan of the ledger hold what was found of them. If that is
/// too much, one more has no answer in this round, and is asked for again later.
#[tokio::test]
async fn the_files_that_wait_for_a_scan_hold_so_many_batches_together() {
    let mut file = OneFile::new(vec![b'a'; 20]).await;
    file.question.read_apart = 1;
    let path = file.question.path.clone();
    file.commit(&path, 0, 1, (10, 20), &file.text).await;
    for others in [MOST_ENDS_WAITING - 1, MOST_ENDS_WAITING] {
        let (round, mut said) = file.round();
        round.ends_waiting.store(others, Ordering::Relaxed);
        let asked = Asked::new(file.question.clone(), &Unfinished::default());
        let left = round.under_its_name(asked).await;
        let waiting = || round.ends_waiting.load(Ordering::Relaxed);
        assert_eq!(waiting(), MOST_ENDS_WAITING);
        if others < MOST_ENDS_WAITING {
            let search = Search::of(left.expect("not covered"), Arc::default());
            assert!(round.look(search, &Seen::new()).await.is_none());
            assert_eq!(waiting(), others, "it does not wait any more");
            continue;
        }
        assert!(left.is_none());
        let answer = said.try_recv().unwrap();
        assert_eq!(answer.answer, ArchiveAnswer::Unknown);
        let why = answer.why.unwrap().to_string();
        assert!(why.contains("too many batches to look for"), "{why}");
    }
}

/// The name that is one too many has nothing to ask for in its newest row. But
/// that row shows an older one, which has no page, to be of the file.
#[tokio::test]
async fn a_name_that_was_left_out_can_be_that_of_a_row_without_a_page() {
    let most = MOST_NAMES as u32;
    for names in [most - 1, most] {
        let end = 200 + u64::from(names) * 10;
        let file = OneFile::new((0..=255).cycle().take(end as usize).collect()).await;
        let (path, inode) = (file.question.path.clone(), Some(file.question.inode));
        commit(&*file.store, &file.bucket, "/late", inode, 0, (0, 100)).await;
        file.commit("/late", 0, 1, (100, 200), &file.text).await;
        for n in 0..names {
            let (name, start) = (format!("/log.{n}"), 200 + u64::from(n) * 10);
            let range = (start, start + 10);
            file.commit(&name, 0, 2 + n, range, &file.text).await;
        }
        file.commit(&path, 0, 90, (100, 200), &file.text).await;
        let (found, _) = file.said().await;
        if names < most {
            // It is found, and has nothing that the file could be held to.
            let ArchiveAnswer::Unproven(why) = &found.answer else {
                panic!("{:?}: {:?}", found.answer, found.why);
            };
            assert!(why.contains("bytes 0 to 100 of it"), "{why}");
            continue;
        }
        assert_eq!(found.answer, ArchiveAnswer::Unknown);
        let why = found.why.unwrap().to_string();
        assert!(why.contains("more than 64 other names"), "{why}");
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
        // The copy was read on, so a part of it is found in any case.
        let file = OneFile::new([text(0), b"more".to_vec()].concat()).await;
        let (path, end) = (file.question.path.clone(), file.question.end_byte);
        let range = (0, end - 4);
        for n in 0..=later {
            file.commit("/log", 1, n, range, &text(n)).await;
        }
        let read_on = (range.1, end);
        file.commit(&path, 0, later + 1, read_on, &file.text).await;
        assert_eq!(file.scans().await, scans, "{later} later ones");
        let (found, _) = file.said().await;
        if later < most {
            assert_eq!(found.answer, ArchiveAnswer::There);
            continue;
        }
        assert_eq!(found.answer, ArchiveAnswer::Unknown);
        let why = found.why.unwrap().to_string();
        assert!(why.contains("too many times over"), "{why}");
    }
}

/// The first rows of a file are gone, and batches of what the file held at other
/// times were retired. One more scan looks at them. None is of its bytes, so it is
/// kept for the rows that are gone. With more than are held there is no answer.
#[tokio::test]
async fn too_many_retired_batches_leave_no_answer() {
    let text = |n: u32| [vec![b'a'; 5_000], n.to_be_bytes().to_vec()].concat();
    let file = OneFile::new([text(0), b"more".to_vec()].concat()).await;
    let (path, end) = (file.question.path.clone(), file.question.end_byte);
    file.commit(&path, 0, 0, (end - 4, end), &file.text).await;
    assert_eq!(file.scans().await, 1);
    for n in 1..=MOST_RETIRED as u32 + 1 {
        if n > MOST_RETIRED as u32 {
            assert_eq!(file.scans().await, 2);
            let (found, _) = file.said().await;
            let to = end - 4;
            let expected = ArchiveAnswer::NoRow { from: 0, to };
            assert_eq!(found.answer, expected, "{:?}", found.why);
        }
        let text = text(n);
        let inode = Some(file.question.inode);
        let batch = batch_of("/log", inode, n, (0, end - 4), Some(&text));
        let state = BatchState::Superseded;
        commit_row(&*file.store, &file.bucket, Committed { state, ..batch }).await;
    }
    let (found, _) = file.said().await;
    assert_eq!(found.answer, ArchiveAnswer::Unknown);
    let why = found.why.unwrap().to_string();
    assert!(
        why.contains("more than 64 batches that were retired"),
        "{why}"
    );
}

/// Many files had the inode number before this one, and an old release recorded
/// no page of them. Their names can never count, so they are not noted, or the
/// file would have too many. The name that a later row shows to be of the file
/// does count, also for a row without a page.
#[tokio::test]
async fn names_that_nothing_shows_to_be_of_the_file_are_not_noted() {
    let file = OneFile::new((0..=255).cycle().take(300).collect()).await;
    let inode = Some(file.question.inode);
    for n in 0..=MOST_NAMES as u32 {
        let path = format!("/old.{n}");
        commit(&*file.store, &file.bucket, &path, inode, n, (0, 200)).await;
    }
    commit(&*file.store, &file.bucket, "/log", inode, 98, (100, 200)).await;
    file.commit("/log", 0, 99, (200, 300), &file.text).await;
    let (found, requests) = file.said().await;
    let ArchiveAnswer::Unproven(why) = &found.answer else {
        panic!("{:?}: {:?}", found.answer, found.why);
    };
    assert!(why.contains("bytes 100 to 200 of it"), "{why}");
    assert_eq!(requests, 4);
}

/// So many names that a page of one has fewer rows than there are. The rows are
/// taken in the order of the ledger all the same: of two batches of a range the
/// newer one is asked for.
#[tokio::test]
async fn many_names_are_read_page_by_page_in_the_order_of_the_ledger() {
    const NAMES: u32 = 40;
    const RANGES: u32 = 10 * NAMES;
    let text = (0..=255).cycle().take(RANGES as usize * 10).collect();
    let file = OneFile::new(text).await;
    for n in 0..2 * RANGES {
        let start = u64::from(n % RANGES) * 10;
        // Other names for the second batch of a range.
        let path = format!("/log.{}", (n + n / RANGES * 7) % NAMES);
        file.commit(&path, 0, n, (start, start + 10), &file.text)
            .await;
    }
    let (found, requests) = file.said().await;
    assert_eq!(found.answer, ArchiveAnswer::There, "{:?}", found.why);
    assert_eq!(requests, 2 * RANGES as usize);
    let uris = file.bucket.uris.lock().unwrap();
    let number = |uri: &String| -> u32 {
        let (name, _) = uri.rsplit_once('.').unwrap();
        name.rsplit_once('-').unwrap().1.parse().unwrap()
    };
    let older = uris.iter().find(|uri| number(uri) < RANGES);
    assert_eq!(older, None, "not the newest batch of its range");
}

/// A round for `file` alone, and what happens in the ledger meanwhile: after the
/// first scan or, if `is_later`, after what that led to was asked for. A batch of
/// another file is committed that was made before that scan. Then `gone` rows are
/// pruned as the engine prunes them, or a batch is made and committed.
async fn said_after_a_prune(file: &OneFile, is_later: bool, gone: Option<u64>) -> Answered {
    let (round, mut said) = file.round();
    let left = round
        .under_its_name(Asked::new(file.question.clone(), &Unfinished::default()))
        .await;
    let mut searches = vec![Search::of(left.expect("not covered"), Arc::default())];
    let mut seen = Seen::new();
    let digests = tempfile::tempdir().unwrap();
    let inode = Some(file.question.inode + 7);
    let old = Committed {
        at: 0,
        state: BatchState::Batching,
        ..batch_of("/other", inode, 80, (0, 3_000), Some(&file.text))
    };
    let id = row_of(&old).batch_id;
    commit_row(&*file.store, &file.bucket, old).await;
    for scan in 0.. {
        let read = scan_ledger(&*file.store, &mut searches, &mut seen).await;
        read.unwrap();
        for is_looked_at in [false, true] {
            if is_looked_at {
                let Some(again) = round.look(searches.remove(0), &seen).await else {
                    return said.try_recv().unwrap();
                };
                searches = vec![again];
            }
            if scan > 0 || is_looked_at != is_later {
                continue;
            }
            let state = BatchState::SourceCommitted;
            go_on_to(&*file.store, &file.bucket, id.clone(), state).await;
            if let Some(gone) = gone {
                let pruned = crate::coverage::prune_with_digest(
                    &*file.store,
                    "2100-01-01T00:00:00Z",
                    10,
                    digests.path(),
                );
                assert_eq!(pruned.await.unwrap().0, gone);
            } else {
                file.commit("/new", 8, 90, (0, 3_000), &file.text).await;
            }
        }
    }
    unreachable!()
}

/// Rows that a scan of the ledger saw are pruned before they are asked for. They
/// were not asked for then, and their objects may be gone: no answer. Without that,
/// each of these files counts as archived.
async fn a_row_that_is_pruned_while_it_is_looked_for_leaves_no_answer(on: &Ledger) {
    use BatchState::{SourceCommitted, Superseded};
    let page = |tail: u8| [vec![b'a'; 5_000], vec![tail; 200]].concat();
    let (text, another) = (&page(b'b'), &page(b'c'));
    // The file's own path is "", and its inode is 0. The oldest row comes first.
    type Row<'r> = (&'r str, u64, (u64, u64), &'r Vec<u8>);
    let own: Row<'_> = ("", 0, (5_100, 5_200), text);
    let cases: [(&str, &[Row<'_>], BatchState, bool, u64); 8] = [
        // The last one of a path is the newest, which is never pruned.
        (
            "a copy, and the row it was read on from",
            &[
                ("/log", 1, (0, 3_000), text),
                ("/log", 1, (3_000, 5_100), text),
                ("/log", 9, (0, 50), text),
                own,
            ],
            SourceCommitted,
            false,
            2,
        ),
        (
            "a copy, and rows of its original under an earlier name",
            &[
                ("/old", 1, (0, 3_000), text),
                ("/old", 1, (2_000, 4_000), text),
                ("/old", 9, (0, 50), text),
                ("/log", 1, (3_500, 5_100), text),
                own,
            ],
            SourceCommitted,
            false,
            2,
        ),
        (
            "a copy, whose original held something else later",
            &[
                ("/log", 1, (500, 3_000), text),
                ("/log", 1, (2_500, 5_100), text),
                ("/log", 1, (0, 5_100), another),
                own,
            ],
            SourceCommitted,
            false,
            2,
        ),
        (
            "renamed",
            &[
                ("/log", 0, (0, 100), text),
                ("/log", 0, (100, 200), text),
                ("/log", 0, (200, 5_200), text),
            ],
            SourceCommitted,
            false,
            2,
        ),
        // None of them ends where the one that is left begins.
        (
            "renamed, and the rows overlap",
            &[
                ("/log", 0, (0, 120), text),
                ("/log", 0, (80, 220), text),
                ("/log", 0, (200, 5_200), text),
            ],
            SourceCommitted,
            false,
            2,
        ),
        // These are seen by the first scan, and looked for by the second.
        (
            "a copy of a copy",
            &[
                ("/a", 1, (0, 3_000), text),
                ("/a", 9, (0, 50), text),
                ("/b", 2, (3_000, 5_100), text),
                own,
            ],
            SourceCommitted,
            true,
            1,
        ),
        // The first row of all is pruned, which ends where no part does.
        (
            "a copy of a copy, and the rows overlap",
            &[
                ("/a", 1, (0, 1_600), text),
                ("/a", 1, (1_400, 3_000), text),
                ("/b", 2, (3_000, 5_100), text),
                own,
            ],
            SourceCommitted,
            true,
            1,
        ),
        (
            "renamed, and a batch was retired",
            &[("/log", 0, (0, 3_000), text), ("", 0, (3_000, 5_200), text)],
            Superseded,
            true,
            1,
        ),
    ];
    for (what, rows, first, is_later, gone) in cases {
        // No row begins below that: the copy is kept for these bytes then.
        let begins = rows.iter().filter(|row| std::ptr::eq(row.3, text));
        let begins = begins.map(|row| row.2 .0).min().unwrap();
        assert_eq!(begins > 0, what.ends_with("something else later"), "{what}");
        for gone in [None, Some(gone)] {
            let file = OneFile::on(on, text.clone()).await;
            let path = file.question.path.clone();
            for (n, &(at, other, range, text)) in rows.iter().enumerate() {
                let at = if at.is_empty() { &path } else { at };
                let inode = Some(file.question.inode + other);
                let batch = batch_of(at, inode, n as u32, range, Some(text));
                let state = if n == 0 { first } else { SourceCommitted };
                commit_row(&*file.store, &file.bucket, Committed { state, ..batch }).await;
            }
            let found = said_after_a_prune(&file, is_later, gone).await;
            let why = found.why.map(|why| why.to_string()).unwrap_or_default();
            if gone.is_some() {
                assert_eq!(found.answer, ArchiveAnswer::Unknown, "{what}");
                assert!(why.contains("were pruned from the ledger"), "{what}: {why}");
            } else if first == Superseded {
                assert!(found.held.is_some(), "{what}: {why}");
            } else if begins > 0 {
                let (from, to) = (0, begins);
                let expected = ArchiveAnswer::NoRow { from, to };
                assert_eq!(found.answer, expected, "{what}: {why}");
            } else {
                assert_eq!(found.answer, ArchiveAnswer::There, "{what}: {why}");
            }
        }
    }
}

/// The same under the path of the file itself: more rows than a page has, and the
/// rest is pruned while the store is asked for the first ones.
async fn a_row_of_its_own_path_that_is_pruned_meanwhile_leaves_no_answer(on: &Ledger) {
    const BATCHES: u32 = ROWS_PER_PAGE + 50;
    for is_pruned in [false, true] {
        let file = OneFile::on(on, vec![b'a'; BATCHES as usize * 10]).await;
        let path = file.question.path.clone();
        for n in 0..BATCHES {
            let start = u64::from(n) * 10;
            let range = (start, start + 10);
            file.commit(&path, 0, n, range, &file.text).await;
        }
        if is_pruned {
            let store = file.store.clone();
            *file.bucket.meanwhile.lock().unwrap() = Some(Box::pin(async move {
                let digests = tempfile::tempdir().unwrap();
                let cutoff = "2100-01-01T00:00:00Z";
                let pruned =
                    crate::coverage::prune_with_digest(&*store, cutoff, 1_000, digests.path());
                assert_eq!(pruned.await.unwrap().0, u64::from(BATCHES) - 1);
            }));
        }
        let (found, _) = file.said().await;
        let why = found.why.map(|why| why.to_string()).unwrap_or_default();
        if is_pruned {
            assert_eq!(found.answer, ArchiveAnswer::Unknown, "its own path");
            assert!(why.contains("were pruned from the ledger"), "{why}");
        } else {
            assert_eq!(found.answer, ArchiveAnswer::There, "its own path: {why}");
        }
    }
}

#[tokio::test]
async fn a_row_pruned_while_it_is_looked_for_leaves_no_answer_on_sqlite() {
    a_row_that_is_pruned_while_it_is_looked_for_leaves_no_answer(&Ledger::Sqlite).await;
    a_row_of_its_own_path_that_is_pruned_meanwhile_leaves_no_answer(&Ledger::Sqlite).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn a_row_pruned_while_it_is_looked_for_leaves_no_answer_on_postgres() {
    let Some(ledger) = Ledger::postgres("vtop_archive_check_pruned").await else {
        return;
    };
    a_row_that_is_pruned_while_it_is_looked_for_leaves_no_answer(&ledger).await;
    a_row_of_its_own_path_that_is_pruned_meanwhile_leaves_no_answer(&ledger).await;
}

/// Many files with lines of one length, so that their batches end at the same bytes.
/// While one of them is looked for, a batch of another is committed that was made
/// before, and one of a third is pruned: it still gets its answer.
#[tokio::test]
async fn what_becomes_of_the_batches_of_other_files_changes_no_answer() {
    let of = |n: u8| [vec![n; 5_000], vec![b'b'; 200]].concat();
    let file = OneFile::new(of(0)).await;
    let path = file.question.path.clone();
    file.commit("/pruned", 9, 1, (0, 3_000), &of(1)).await;
    file.commit("/pruned", 9, 2, (3_000, 5_100), &of(1)).await;
    for n in 3..20 {
        let (path, inode) = (format!("/other.{n}"), 10 + u64::from(n));
        file.commit(&path, inode, n.into(), (0, 3_000), &of(n))
            .await;
    }
    file.commit("/a", 1, 50, (0, 3_000), &file.text).await;
    file.commit("/b", 2, 51, (3_000, 5_100), &file.text).await;
    file.commit(&path, 0, 52, (5_100, 5_200), &file.text).await;
    let found = said_after_a_prune(&file, true, Some(1)).await;
    let why = found.why.map(|why| why.to_string());
    assert_eq!(found.answer, ArchiveAnswer::There, "{why:?}");
}

/// Rows of one instant come from the ledger in any order. None is passed over,
/// wherever the ids place it. The rows overlap, and none ends where the one above
/// it begins: that would be another way to find it, with a scan for each.
async fn no_row_of_one_instant_is_passed_over(on: Ledger) {
    let text: Vec<u8> = (0..=255).cycle().take(300).collect();
    let ranges = [(0, 150), (50, 250), (200, 300)];
    // A renamed file, whose batches were written in this order.
    for order in [[0, 1, 2], [2, 0, 1], [1, 2, 0]] {
        let file = OneFile::on(&on, text.clone()).await;
        for n in order {
            let range = ranges[n as usize];
            file.commit_at_once("/log", 0, n, range, &file.text).await;
        }
        let (found, requests) = file.said().await;
        assert_eq!(found.answer, ArchiveAnswer::There, "{order:?}");
        assert_eq!(requests, 6, "{order:?}");
    }
    // The original of a copy was renamed. Its first batch comes from the ledger
    // before the one the copy was read on from, or after it.
    let (first, second) = ((0, 150), (100, 200));
    for rows in [
        [("/a", first), ("/log", second)],
        [("/z", first), ("/log", second)],
        [("/log", second), ("/a", first)],
        [("/log", second), ("/z", first)],
    ] {
        let file = OneFile::on(&on, text.clone()).await;
        let path = file.question.path.clone();
        file.commit(&path, 0, 90, (200, 300), &file.text).await;
        for (path, range) in rows {
            file.commit_at_once(path, 1, 1, range, &file.text).await;
        }
        let (found, requests) = file.said().await;
        assert_eq!(found.answer, ArchiveAnswer::There, "{rows:?}");
        assert_eq!(requests, 6, "{rows:?}");
    }
    // More rows that a copy can have been read on from than one scan holds.
    let text = |n: u32| [vec![b'a'; 5_000], n.to_be_bytes().to_vec()].concat();
    for is_it in [0, MOST_ENDINGS as u32 + 3] {
        let file = OneFile::on(&on, text(is_it)).await;
        let range = (0, file.question.end_byte);
        for n in 0..MOST_ENDINGS as u32 + 4 {
            file.commit_at_once("/log", 1, n, range, &text(n)).await;
        }
        let (found, requests) = file.said().await;
        assert_eq!(found.answer, ArchiveAnswer::There, "{is_it}");
        assert_eq!(requests, 2, "{is_it}");
    }
}

/// With more rows of one instant than are looked at together, one could be passed
/// over: no answer.
#[tokio::test]
async fn too_many_rows_of_one_instant_leave_no_answer() {
    let file = OneFile::new((0..=255).cycle().take(300).collect()).await;
    file.commit_at_once("/log", 0, 0, (0, 300), &file.text)
        .await;
    for n in 1..=MOST_OF_ONE_INSTANT as u32 {
        if n == MOST_OF_ONE_INSTANT as u32 {
            assert_eq!(file.said().await.0.answer, ArchiveAnswer::There);
        }
        file.commit_at_once("/other", 1, n, (0, 100), &file.text)
            .await;
    }
    let (found, _) = file.said().await;
    assert_eq!(found.answer, ArchiveAnswer::Unknown);
    let why = found.why.unwrap().to_string();
    assert!(why.contains("more than 1000 batches were created"), "{why}");
}

#[tokio::test]
async fn no_row_of_one_instant_is_passed_over_on_sqlite() {
    no_row_of_one_instant_is_passed_over(Ledger::Sqlite).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn no_row_of_one_instant_is_passed_over_on_postgres() {
    let Some(ledger) = Ledger::postgres("vtop_archive_check_instant").await else {
        return;
    };
    no_row_of_one_instant_is_passed_over(ledger).await;
}

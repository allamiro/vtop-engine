//! The search for the rows of a renamed or copied file, held against one that
//! has every row of the ledger in memory. That was the search before it was
//! bounded.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::os::unix::fs::MetadataExt;

use super::*;

/// How many histories are made.
const HISTORIES: u64 = 150;

/// One letter of a generated text. Four are a page, so two texts can have the
/// same first and last page and differ in between.
const LETTER: usize = 1024;

/// The same numbers in every run.
struct Dice(u64);

impl Dice {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((x ^ (x >> 31)) % n as u64) as usize
    }

    fn one_of<T: Copy>(&mut self, of: &[T]) -> T {
        of[self.below(of.len())]
    }

    fn text(&mut self, letters: usize) -> String {
        (0..letters).map(|_| self.one_of(&['a', 'b'])).collect()
    }
}

/// A file as it is: which one, its text in letters, and how much is archived.
#[derive(Clone)]
struct There {
    inode: u64,
    text: String,
    archived: usize,
}

struct Batch {
    path: &'static str,
    inode: u64,
    range: (usize, usize),
    text: String,
    records: Records,
    state: BatchState,
}

/// Files that are written, archived in batches, renamed, copied, truncated and
/// deleted. Some ranges are archived twice, some are left out, an inode number
/// is used again, and then rows are pruned. Beside some rows there is one of the
/// same range that is not committed. The oldest row first.
fn history(dice: &mut Dice) -> (Vec<Batch>, BTreeMap<&'static str, There>) {
    let mut aside = Dice(!dice.0);
    let mut files = BTreeMap::new();
    let mut batches = Vec::new();
    let mut last = 0;
    let mut new = |text: String, inode: Option<u64>| {
        last += u64::from(inode.is_none());
        There {
            inode: inode.unwrap_or(last),
            text,
            archived: 0,
        }
    };
    files.insert("/log", new(String::new(), None));
    for _ in 0..4 + dice.below(24) {
        let paths: Vec<&'static str> = files.keys().copied().collect();
        let path = dice.one_of(&paths);
        let mut file: There = files[path].clone();
        match dice.below(100) {
            0..50 => {
                let more = 1 + dice.below(5);
                file.text += &dice.text(more);
                let again = dice.below(10) == 0;
                let start = if again {
                    dice.below(file.archived + 1)
                } else {
                    file.archived
                };
                let end = start + 1 + dice.below(file.text.len() - start);
                file.archived = file.archived.max(end);
                let batch = |records, state| Batch {
                    path,
                    inode: file.inode,
                    range: (start, end),
                    text: file.text.clone(),
                    records,
                    state,
                };
                let records = dice.one_of(&[
                    Records::Digest,
                    Records::Digest,
                    Records::Digest,
                    Records::Digest,
                    Records::Pages,
                    Records::Nothing,
                ]);
                let committed = batch(records, BatchState::SourceCommitted);
                if aside.below(4) == 0 {
                    let state = aside.one_of(&[
                        BatchState::Batching,
                        BatchState::Verified,
                        BatchState::Failed,
                        BatchState::Superseded,
                    ]);
                    batches.push(batch(Records::Digest, state));
                }
                batches.push(committed);
                files.insert(path, file);
            }
            50..65 => {
                let to = dice.one_of(&["/log", "/log.1", "/log.2", "/log.3", "/x"]);
                files.remove(path);
                files.insert(to, file);
            }
            65..80 => {
                let to = dice.one_of(&["/log.1", "/log.2", "/log.3", "/y"]);
                if to != path {
                    let mut copy = new(file.text.clone(), None);
                    copy.archived = file.archived;
                    files.insert(to, copy);
                    if dice.below(10) < 7 {
                        (file.text, file.archived) = (String::new(), 0);
                        files.insert(path, file);
                    }
                }
            }
            80..87 => {
                file.text = dice.one_of(&["aaaab", "aaaaaa", ""]).to_owned();
                file.archived = 0;
                files.insert(path, file);
            }
            87..92 if files.len() > 1 => {
                files.remove(path);
            }
            92..96 => {
                let to = dice.one_of(&["/z", "/log", "/log.1"]);
                let used = 1 + dice.below(file.inode as usize) as u64;
                let text = dice.text(6);
                files.insert(to, new(text, Some(used)));
            }
            _ => {
                let text = dice.text(6);
                files.insert("/log", new(text, None));
            }
        }
    }
    let kept = dice.one_of(&[10, 10, 8, 5]);
    batches.retain(|batch| batch.state != BatchState::SourceCommitted || dice.below(10) < kept);
    (batches, files)
}

/// What every committed row of the ledger says at once, the newest first: the
/// rows of the file, and what they do not cover.
fn with_every_row(
    rows: &[BatchRecord],
    question: &ArchiveQuestion,
) -> (Vec<String>, Vec<(u64, u64)>) {
    let mut open = vec![(0, question.end_byte)];
    let mut found = Vec::new();
    let is_own = |range: &Range<'_>| range.path == question.path;
    for row in rows {
        let range = Range::of(row).unwrap();
        let is_of_it = range.inode.is_none_or(|inode| inode == question.inode);
        if is_own(&range) && is_of_it && take_out(&mut open, range.start, range.end) {
            found.push(row.batch_id.clone());
        }
    }
    let mut bytes = SameBytes::open(&question.path, question.inode).unwrap();
    let mut names = HashSet::new();
    let mut original: Option<(u64, Option<&String>)> = Some((question.inode, None));
    // Each turn finds a row at least, or is the last.
    while !open.is_empty() {
        let before = found.len();
        if let Some((inode, below)) = original.take() {
            for row in rows {
                let range = Range::of(row).unwrap();
                let is_seen = is_own(&range) && range.inode == Some(question.inode);
                let is_older = below.is_none_or(|below| row.created_at <= *below);
                if is_seen || !is_older || range.inode != Some(inode) {
                    continue;
                }
                let same = bytes.has_pages_of(&row.progress_end).unwrap();
                if same.unwrap_or(names.contains(range.path)) {
                    names.insert(range.path.to_owned());
                    if take_out(&mut open, range.start, range.end) {
                        found.push(row.batch_id.clone());
                    }
                }
            }
        }
        for row in rows {
            let range = Range::of(row).unwrap();
            let is_seen = is_own(&range) && range.inode == Some(question.inode);
            let ends_there = open.iter().any(|&(_, to)| to == range.end);
            if !is_seen && ends_there && bytes.has_digest_of(&row.progress_end).unwrap() {
                take_out(&mut open, range.start, range.end);
                found.push(row.batch_id.clone());
                names = HashSet::from([range.path.to_owned()]);
                original = range.inode.map(|inode| (inode, Some(&row.created_at)));
                break;
            }
        }
        if found.len() == before {
            break;
        }
    }
    (found, open)
}

fn in_bytes(text: &str) -> Vec<u8> {
    let letters = text.bytes();
    letters.flat_map(|letter| [letter; LETTER]).collect()
}

/// Every file of every history has the answer that all rows at once give, and
/// the same objects are asked for. So many rows after each other have the same
/// time.
async fn the_answers_are_those_of_every_row(on: Ledger, of_one_instant: u32) {
    let mut seen = [0; 4];
    for seed in 0..HISTORIES {
        let (batches, files) = history(&mut Dice(seed));
        for (path, there) in files.iter().filter(|(_, there)| there.archived > 0) {
            let dir = tempfile::tempdir().unwrap();
            let name = |path: &str| format!("{}{path}", dir.path().display());
            let question = ArchiveQuestion {
                path: name(path),
                inode: 0,
                end_byte: (there.archived * LETTER) as u64,
            };
            std::fs::write(&question.path, in_bytes(&there.text)).unwrap();
            let own = std::fs::metadata(&question.path).unwrap().ino();
            let question = ArchiveQuestion {
                inode: own,
                ..question
            };
            let (store, bucket) = (on.empty().await, Arc::new(Bucket::default()));
            for (n, batch) in (0..).zip(&batches) {
                let is_it = batch.inode == there.inode;
                let row = Committed {
                    path: &name(batch.path),
                    inode: Some(if is_it { own } else { own + 1 + batch.inode }),
                    n,
                    at: n / of_one_instant,
                    state: batch.state,
                    range: (
                        (batch.range.0 * LETTER) as u64,
                        (batch.range.1 * LETTER) as u64,
                    ),
                    text: &in_bytes(&batch.text),
                    records: batch.records,
                };
                commit_row(&*store, &bucket, row).await;
            }
            let mut rows = Vec::new();
            store
                .for_each_batch(&mut |row| {
                    rows.push(row);
                    Ok(())
                })
                .await
                .unwrap();
            rows.retain(|row: &BatchRecord| row.state == BatchState::SourceCommitted);
            rows.sort_by_key(|row| std::cmp::Reverse(position(row)));
            let (mut expected, open) = with_every_row(&rows, &question);
            let is_elsewhere = |row: &BatchRecord| {
                row.source_name != question.path && expected.contains(&row.batch_id)
            };
            let elsewhere = rows.iter().any(is_elsewhere);

            let (found, _) = said(&store, &bucket, question).await;
            let mut at = format!("history {seed}, {path}, rows:");
            for row in &rows {
                let range = Range::of(row).unwrap();
                let (inode, path) = (range.inode, &row.batch_id);
                write!(at, "\n  {path} {inode:?} {}..{}", range.start, range.end).unwrap();
            }
            if expected.is_empty() {
                assert_eq!(found.answer, ArchiveAnswer::Unknown, "{at}");
                seen[0] += 1;
                continue;
            }
            assert_eq!(found.answer, ArchiveAnswer::There, "{at}");
            assert_eq!(found.not_asked, open.first().copied(), "{at}");
            let mut asked: Vec<String> = bucket.uris.lock().unwrap().iter().cloned().collect();
            asked.retain(|uri| uri.ends_with(".log"));
            for id in &mut expected {
                *id = format!("s3://b/{id}.log");
            }
            expected.sort();
            assert_eq!(asked, expected, "{at}");
            seen[1] += 1;
            seen[2] += usize::from(elsewhere);
            seen[3] += usize::from(found.not_asked.is_some());
        }
    }
    let [unknown, there, elsewhere, partly] = seen;
    println!("{unknown} unknown, {there} there, {elsewhere} with rows elsewhere, {partly} partly");
    assert!(unknown >= 3 && there >= 100 && elsewhere >= 30 && partly >= 20);
}

#[tokio::test]
async fn the_answers_are_those_of_every_row_on_sqlite() {
    the_answers_are_those_of_every_row(Ledger::Sqlite, 1).await;
}

#[tokio::test]
async fn so_they_are_when_rows_have_the_same_time_on_sqlite() {
    the_answers_are_those_of_every_row(Ledger::Sqlite, 3).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn the_answers_are_those_of_every_row_on_postgres() {
    let Some(ledger) = Ledger::postgres("vtop_archive_check").await else {
        return;
    };
    the_answers_are_those_of_every_row(ledger, 1).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn so_they_are_when_rows_have_the_same_time_on_postgres() {
    let Some(ledger) = Ledger::postgres("vtop_archive_check_same_time").await else {
        return;
    };
    the_answers_are_those_of_every_row(ledger, 3).await;
}

/// An empty ledger for each file.
pub(super) enum Ledger {
    Sqlite,
    #[cfg(feature = "postgres")]
    Postgres(Arc<vtop_state::PgStateStore>),
}

impl Ledger {
    /// A database of its own, or `None` without a server to test on.
    #[cfg(feature = "postgres")]
    pub(super) async fn postgres(name: &str) -> Option<Self> {
        let Ok(admin) = std::env::var("VTOP_TEST_POSTGRES") else {
            eprintln!("VTOP_TEST_POSTGRES not set; skipping {name} on PostgreSQL");
            return None;
        };
        vtop_state::migrate_state_store(&admin).await.unwrap();
        let on = vtop_state::PgStateStore::connect(&admin).await.unwrap();
        for sql in [
            format!("DROP DATABASE IF EXISTS {name}"),
            format!("CREATE DATABASE {name}"),
        ] {
            // `execute_raw` takes literals; a test process is short.
            let sql = Box::leak(sql.into_boxed_str());
            on.execute_raw(sql).await.unwrap();
        }
        let (base, _) = admin.rsplit_once('/').unwrap();
        let url = format!("{base}/{name}");
        vtop_state::migrate_state_store(&url).await.unwrap();
        let store = vtop_state::PgStateStore::connect(&url).await.unwrap();
        Some(Self::Postgres(Arc::new(store)))
    }

    pub(super) async fn empty(&self) -> Arc<dyn StateStore> {
        match self {
            Self::Sqlite => ledger().await,
            #[cfg(feature = "postgres")]
            Self::Postgres(store) => {
                store.execute_raw("TRUNCATE batches").await.unwrap();
                store.clone()
            }
        }
    }
}

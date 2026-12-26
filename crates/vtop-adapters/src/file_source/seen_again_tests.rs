//! A file with a position of its own, looked at once more for what is archived
//! of it under another path ([`FileSource::look_again_at`]).

use super::*;

const PAGE: usize = ContentFingerprint::MAX_LEN;

/// The row of the first `end` bytes of `text`, read from the file at `path`.
fn row(path: &str, text: &[u8], end: usize) -> CommittedFile {
    let mut chain = PrefixChain::new();
    chain.update(&text[..end]);
    let md = std::fs::metadata(path).unwrap();
    CommittedFile {
        path: path.to_owned(),
        archived: ArchivedEnd {
            inode: inode_of(&md),
            end_byte: end as u64,
            content: ContentFingerprint::of(&text[..end]),
            tail: ContentFingerprint::of_tail(&text[..end]),
        },
        observed_size: Some(end as u64),
        prefix: Some(chain.digest()),
        ctime: ctime_at(&md),
    }
}

/// `app.log` was archived up to its end, and `app.log.1` holds that and more.
/// An earlier start went on there above it, and archived the rest.
struct Seen {
    dir: tempfile::TempDir,
    text: Vec<u8>,
    first: CommittedFile,
    own: CommittedFile,
    /// The ledger's rows of `app.log`.
    ledger: Vec<LedgerRow>,
    /// The inode that the engine asks for.
    asked: u64,
    delete_after_commit: bool,
    /// The most of a file that is compared.
    at_most: u64,
}

impl Seen {
    fn new(renamed: bool, first: &str, more: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (log, now) = (dir.path().join("app.log"), dir.path().join("app.log.1"));
        std::fs::write(&log, first).unwrap();
        let first = row(&log.to_string_lossy(), first.as_bytes(), first.len());
        if renamed {
            std::fs::rename(&log, &now).unwrap();
        } else {
            std::fs::copy(&log, &now).unwrap();
            std::fs::write(&log, "").unwrap();
        }
        let mut text = std::fs::read(&now).unwrap();
        text.extend_from_slice(more.as_bytes());
        std::fs::write(&now, &text).unwrap();
        let own = row(&now.to_string_lossy(), &text, text.len());
        Self {
            dir,
            text,
            ledger: vec![archived::whole(&first)],
            first,
            asked: own.archived.inode.unwrap(),
            own,
            delete_after_commit: false,
            at_most: MOST_COMPARED_AGAIN,
        }
    }

    /// Other bytes in the file, at the same inode.
    fn rewrite(&mut self, at: usize) {
        self.text[at] = b'X';
        std::fs::write(&self.own.path, &self.text).unwrap();
        self.own = row(&self.own.path, &self.text, self.text.len());
    }

    /// A start, as the engine makes it. Returns the byte below which all is
    /// archived under another path.
    async fn start(&self) -> (FileSource, Option<u64>) {
        let pattern = self.dir.path().join("app.log*").display().to_string();
        let raw = TelemetryFormat::Raw;
        let mut fs = FileSource::new(vec![pattern], raw, self.delete_after_commit);
        fs.compared_again_at_most = self.at_most;
        for row in [&self.first, &self.own] {
            fs.seed_committed_from(
                &row.path,
                row.archived.end_byte,
                row.archived.inode,
                row.observed_size,
                row.archived.content.clone(),
                row.archived.tail.clone(),
            );
        }
        fs.look_again_at([(self.own.path.clone(), self.asked)]);
        if let Some(mut wanted) = fs.wanted_rows() {
            wanted.keep([self.first.clone(), self.own.clone()]);
            let mut rows = wanted.ledger_rows(&fs);
            let end = self.first.archived.end_byte;
            assert!(rows.long_work(end).is_none(), "not much");
            if let Some(text) = rows.long_work(0) {
                assert!(text.contains(&format!("1 file(s), {end} bytes")), "{text}");
            }
            for row in &self.ledger {
                rows.keep(&self.first.path, "", row.clone());
            }
            let (recognised, undecided) = fs.recognise(&wanted, &rows).await;
            assert_eq!(recognised, [], "it is not resumed anywhere");
            assert!(undecided.is_none());
        }
        let cursor = &fs.cursors[&self.own.path];
        let at = (cursor.committed_byte, cursor.read_byte);
        let end = self.own.archived.end_byte;
        assert_eq!(at, (end, end), "the position is where it was");
        let noted = fs.resumed.get(&self.own.path);
        let below = noted.map(|marker| match marker {
            ProgressMarker::File { end_byte, .. } => *end_byte,
            other => panic!("a file marker: {other:?}"),
        });
        (fs, below)
    }
}

fn long() -> String {
    (0..1_500).map(|n| format!("line {n}\n")).collect()
}

/// What is archived under the first name is found out again, for a copy and for
/// the file itself under a new name.
#[tokio::test]
async fn what_an_earlier_start_recognised_is_found_again() {
    for renamed in [true, false] {
        for first in ["one\ntwo\n", &long()] {
            let seen = Seen::new(renamed, first, "more\n");
            let (fs, below) = seen.start().await;
            let expected = Some(first.len() as u64);
            assert_eq!(below, expected, "renamed: {renamed}");
            // Or it would stand for a new file with the inode too.
            let noted = &fs.resumed[&seen.own.path];
            assert!(noted.ctime().is_some(), "renamed: {renamed}");
            assert!(fs.looked_at_again.is_empty(), "looked at once");
            assert_eq!(fs.files_hashed(), 1);
        }
    }
}

/// When anything is not as it has to be, nothing counts as archived: the bytes
/// are archived once more under their own name.
#[tokio::test]
async fn what_is_not_proven_does_not_count_as_archived() {
    type Change = fn(&mut Seen);
    let cases: [(&str, [bool; 2], Change); 7] = [
        ("other bytes between the pages", [true, true], |seen| {
            seen.rewrite(PAGE + 10);
        }),
        ("another first page", [true, true], |seen| seen.rewrite(3)),
        ("the first bytes failed", [true, true], |seen| {
            seen.ledger[0].start_byte = 5;
        }),
        ("no row is left", [true, true], |seen| seen.ledger.clear()),
        ("a new file with the inode", [true, false], |seen| {
            seen.first.ctime = DateTime::from_timestamp(1_000_000_000, 0);
        }),
        ("another file is asked for", [true, true], |seen| {
            seen.asked += 1;
        }),
        ("delete_after_commit", [true, true], |seen| {
            seen.delete_after_commit = true;
        }),
    ];
    for (case, kinds, change) in cases {
        for (renamed, _) in [true, false].into_iter().zip(kinds).filter(|(_, is)| *is) {
            let mut seen = Seen::new(renamed, &long(), "more\n");
            change(&mut seen);
            let (fs, below) = seen.start().await;
            assert_eq!(below, None, "{case}, renamed: {renamed}");
            let asks = fs.can_look_again_at(&seen.own.path, seen.asked);
            let is_not_of_it = case == "another file is asked for" || case == "delete_after_commit";
            assert_eq!(asks, !is_not_of_it, "{case}, renamed: {renamed}");
        }
    }
}

/// Of a file with a position of its own no more is hashed than the limit. A file
/// that is new to the source is compared whatever its size: that decides where
/// it is read from.
#[tokio::test]
async fn no_more_than_the_limit_is_compared_again() {
    for renamed in [true, false] {
        for (above, expected) in [(0, true), (1, false)] {
            let at = format!("renamed: {renamed}, above the limit: {above}");
            let mut seen = Seen::new(renamed, &long(), "more\n");
            let end = seen.first.archived.end_byte;
            seen.at_most = end - above;
            let (fs, below) = seen.start().await;
            assert_eq!(below, expected.then_some(end), "{at}");
            assert_eq!(fs.files_hashed(), usize::from(expected), "{at}");
            assert!(
                fs.looked_at_again.is_empty(),
                "{at}: not looked for further"
            );
            assert!(
                fs.wanted_contents().is_none(),
                "{at}: not looked for further"
            );
        }
    }
    let seen = Seen::new(false, &long(), "more\n");
    let pattern = seen.dir.path().join("app.log*").display().to_string();
    let mut fs = FileSource::new(vec![pattern], TelemetryFormat::Raw, false);
    fs.compared_again_at_most = 0;
    let row = &seen.first;
    fs.seed_committed_from(
        &row.path,
        row.archived.end_byte,
        row.archived.inode,
        row.observed_size,
        row.archived.content.clone(),
        row.archived.tail.clone(),
    );
    let mut wanted = fs.wanted_rows().expect("a new file");
    wanted.keep([row.clone()]);
    let mut rows = wanted.ledger_rows(&fs);
    rows.keep(&row.path, "", seen.ledger[0].clone());
    let (recognised, _) = fs.recognise(&wanted, &rows).await;
    assert_eq!(recognised.len(), 1, "a new file");
}

/// A file whose last page is another one is not hashed, so it is not counted.
#[tokio::test]
async fn a_file_with_another_last_page_is_not_hashed() {
    let mut seen = Seen::new(false, &long(), "more\n");
    let end = seen.first.archived.end_byte as usize;
    seen.rewrite(end - 10);
    let (fs, below) = seen.start().await;
    assert_eq!((below, fs.files_hashed()), (None, 0));
    assert!(!fs.looked_at_again.is_empty(), "looked for further");
}

/// A file is hashed once in a start, also when its bytes turn out to be others.
#[tokio::test]
async fn a_file_is_hashed_once_whatever_comes_of_it() {
    let mut seen = Seen::new(false, &long(), "more\n");
    seen.rewrite(PAGE + 10);
    let (fs, below) = seen.start().await;
    assert_eq!((below, fs.files_hashed()), (None, 1));
    assert!(fs.looked_at_again.is_empty());
    assert!(fs.wanted_contents().is_none(), "and not looked for further");
}

/// After a long outage thousands of files can have a failed batch. Each is
/// hashed once, and what is hashed is said before.
#[tokio::test]
async fn thousands_of_files_are_hashed_once_each() {
    const FILES: usize = 2_000;
    let dir = tempfile::tempdir().unwrap();
    let pattern = dir.path().join("*.log*").display().to_string();
    let mut fs = FileSource::new(vec![pattern], TelemetryFormat::Raw, false);
    let (mut committed, mut asked, mut bytes) = (Vec::new(), Vec::new(), 0);
    for n in 0..FILES {
        let log = dir.path().join(format!("{n}.log")).display().to_string();
        let (first, copy) = (format!("first {n}\n"), format!("{log}.1"));
        std::fs::write(&log, &first).unwrap();
        committed.push(row(&log, first.as_bytes(), first.len()));
        bytes += first.len() as u64;
        std::fs::write(&log, "").unwrap();
        let text = format!("{first}more\n");
        std::fs::write(&copy, &text).unwrap();
        let own = row(&copy, text.as_bytes(), text.len());
        asked.push((copy, own.archived.inode.unwrap()));
        committed.push(own);
    }
    for row in &committed {
        fs.seed_committed_from(
            &row.path,
            row.archived.end_byte,
            row.archived.inode,
            row.observed_size,
            row.archived.content.clone(),
            row.archived.tail.clone(),
        );
    }
    fs.look_again_at(asked);
    let mut wanted = fs.wanted_rows();
    while let Some(mut picked) = wanted {
        picked.keep(committed.iter().cloned());
        let mut rows = picked.ledger_rows(&fs);
        let text = rows.long_work(bytes - 1).expect("something to hash");
        assert!(
            text.contains(&format!("{FILES} file(s), {bytes} bytes")),
            "{text}"
        );
        for row in &committed {
            rows.keep(&row.path, "", archived::whole(row));
        }
        (_, wanted) = fs.recognise(&picked, &rows).await;
    }
    assert_eq!(fs.resumed.len(), FILES, "all are found");
    assert_eq!(fs.files_hashed(), FILES);
    assert!(fs.wanted_contents().is_none(), "none is looked for further");
}

//! #736: a read pass that keeps only what must wait gives what the pass that
//! kept everything gave ([`super::pass_as_it_was`]).

use std::collections::BTreeMap;
use std::path::PathBuf;

use super::tests::{src, Draw};
use super::*;

/// How often each kind of thing was seen, so that a comparison which never
/// meets one fails.
#[derive(Default)]
pub(super) struct Seen(BTreeMap<String, usize>);

impl Seen {
    pub(super) fn note(&mut self, what: &str) {
        *self.0.entry(what.to_string()).or_default() += 1;
    }

    pub(super) fn outcome(&mut self, outcome: &PassOutcome, drained: bool) {
        let what = match outcome {
            PassOutcome::SkippedUnchanged(_) => "skipped",
            PassOutcome::Read(Ok(slice)) if slice.records.is_empty() => "an empty read",
            PassOutcome::Read(Ok(_)) => "a read",
            PassOutcome::Read(Err(_)) => "a failed read",
            PassOutcome::Rotated(Ok(_)) => "a rotated read",
            PassOutcome::Rotated(Err(_)) => "a failed rotated read",
            PassOutcome::Rewound(Ok(_)) => "a rewound read",
            PassOutcome::Rewound(Err(_)) => "a failed rewound read",
            PassOutcome::Nothing => "nothing",
            PassOutcome::Deferred => "deferred",
        };
        self.note(what);
        if drained {
            self.note(&format!("{what}, drained"));
        }
    }

    fn at_least(&self, times: usize, kinds: &[&str]) {
        let rare: Vec<&&str> = kinds
            .iter()
            .filter(|kind| self.0.get(**kind).is_none_or(|seen| *seen < times))
            .collect();
        assert!(rare.is_empty(), "too few of {rare:?} in {:#?}", self.0);
    }
}

/// One to `most` whole lines, of a few kinds, so that files share their first
/// page often.
fn lines(draw: &mut Draw, most: usize) -> String {
    const LINES: [&str; 4] = ["same\n", "a line\n", "another, longer line\n", "\n"];
    (0..1 + draw.below(most))
        .map(|_| LINES[draw.below(LINES.len())])
        .collect()
}

fn sorted<T: Ord>(all: impl IntoIterator<Item = T>) -> Vec<T> {
    let mut all: Vec<T> = all.into_iter().collect();
    all.sort_unstable();
    all
}

/// What a descriptor is kept for, but not since when.
fn held_text(held: &HeldFile) -> String {
    let HeldFile {
        file: _,
        inode,
        content,
        read_end,
        committed,
        min_len,
        tail,
        since: _,
        touched: _,
        fed,
    } = held;
    let fed = fed.is_some();
    format!("{inode} {content:?} {read_end} {committed} {min_len} {tail:?} {fed}")
}

fn cursor_text(cursor: &FileCursor) -> String {
    let FileCursor {
        read_byte,
        committed_byte,
        confirmed_for,
        seen,
        generations,
        rare,
        prefix,
        waiting,
        archived_before,
    } = cursor;
    let digest = prefix.as_ref().map(|prefix| match prefix {
        PrefixState::Hashed(chain) => format!("{:?}", chain.digest()),
        seeded => format!("{seeded:?}"),
    });
    format!(
        "{read_byte} {committed_byte} {confirmed_for:?} {seen:?} {generations:?} {rare:?} \
         {digest:?} {waiting:?} {archived_before}"
    )
}

/// All a pass leaves in the source, a line for each thing: what a pass before
/// #736 left in a fixed order, in that order.
fn state_of(fs: &FileSource) -> Vec<String> {
    let mut state = sorted(
        fs.cursors
            .iter()
            .map(|(path, cursor)| format!("cursor {path}: {}", cursor_text(cursor))),
    );
    state.extend(sorted(
        fs.held
            .iter()
            .map(|(path, held)| format!("held {path}: {}", held_text(held))),
    ));
    state.extend(fs.rotated.iter().map(|rotated| {
        format!(
            "rotated {}: {} {:?}",
            rotated.path,
            held_text(&rotated.held),
            rotated.replay
        )
    }));
    state.extend(sorted(
        fs.cuts
            .iter()
            .map(|(path, cuts)| format!("cuts {path}: {cuts:?}")),
    ));
    state.extend(fs.departed.iter().map(|gone| format!("departed {gone:?}")));
    state.push(format!("refused cuts {:?}", fs.refused_cuts));
    state.push(format!("refused re-reads {:?}", fs.refused_rereads));
    state.push(format!("reached cuts {:?}", fs.reached_cut));
    state.push(format!("unfinished {:?}", sorted(&fs.unfinished)));
    state.push(format!("read in part {:?}", sorted(&fs.read_in_part)));
    state.push(format!("at the end {:?}", sorted(&fs.at_end)));
    state.push(format!("deferred {:?}", fs.pass_deferred));
    state.push(format!("resume {:?}", fs.pass_resume));
    state.push(format!("admitted {:?}", sorted(&fs.pass_admitted)));
    state.push(format!(
        "waiting {} in pass {}, {:?}",
        fs.waiting, fs.pass_no, fs.lost_while_left
    ));
    state
}

/// What one pass is given beside the sources.
struct Bounds {
    records: usize,
    bytes: usize,
    limit: Option<PassLimit>,
    continuing: std::collections::HashSet<String>,
}

fn no_bounds() -> Bounds {
    Bounds {
        records: 100,
        bytes: 1 << 20,
        limit: None,
        continuing: Default::default(),
    }
}

/// Two sources with one history over one tree, one of which makes its passes
/// as they were.
struct Pair {
    old: FileSource,
    new: FileSource,
}

impl Pair {
    fn of(mut source: impl FnMut() -> FileSource) -> Self {
        Self {
            old: source(),
            new: source(),
        }
    }

    fn each(&mut self, mut change: impl FnMut(&mut FileSource)) {
        change(&mut self.old);
        change(&mut self.new);
    }

    /// One pass of each, the same in all they give and leave. Returns the
    /// reads that have records.
    async fn pass(
        &mut self,
        paths: &[String],
        bounds: &Bounds,
        seen: &mut Seen,
        case: &str,
    ) -> Vec<ReadResult> {
        let sources: Vec<DiscoveredSource> = paths.iter().map(|path| src(path)).collect();
        self.each(|fs| fs.limit_next_pass(bounds.limit, bounds.continuing.clone()));
        let old = self
            .old
            .pass_as_it_was(&sources, bounds.records, bounds.bytes, seen)
            .await
            .unwrap();
        let new = self
            .new
            .read_all_batch_candidates(&sources, bounds.records, bounds.bytes, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(new.outcomes.len(), sources.len(), "{case}");
        let mut got = Vec::new();
        for (index, (old, new)) in old.outcomes.into_iter().zip(new.outcomes).enumerate() {
            assert_eq!((old.source_index, new.source_index), (index, index));
            let old = match old.result {
                Ok(reads) if reads.iter().all(ReadResult::is_empty) => Ok(Vec::new()),
                other => other,
            };
            assert_eq!(
                format!("{:?}", new.result),
                format!("{old:?}"),
                "{case}: {}",
                paths[index]
            );
            got.extend(new.result.into_iter().flatten());
        }
        self.same(case);
        assert!(self.new.holders.is_none(), "{case}: the index is let go");
        got.retain(|read| !read.is_empty());
        got
    }

    fn same(&self, case: &str) {
        let (old, new) = (state_of(&self.old), state_of(&self.new));
        for (old, new) in old.iter().zip(&new) {
            assert_eq!(new, old, "{case}");
        }
        assert_eq!(new.len(), old.len(), "{case}");
    }

    async fn commit(&mut self, end: &ProgressMarker) {
        let old = self.old.commit_progress(end).await;
        let new = self.new.commit_progress(end).await;
        assert_eq!(format!("{new:?}"), format!("{old:?}"));
    }

    /// Hand `read` back, to be read again: as the window it was, if `as_cut`.
    async fn hand_back(&mut self, start: &ProgressMarker, end: &ProgressMarker, as_cut: bool) {
        if as_cut {
            let range = ReplayRange {
                start: start.clone(),
                end: end.clone(),
            };
            let old = self.old.bound_replays(std::slice::from_ref(&range));
            assert_eq!(self.new.bound_replays(&[range]), old);
        }
        let old = self.old.replay_from_marker(start).await;
        let new = self.new.replay_from_marker(start).await;
        assert_eq!(format!("{new:?}"), format!("{old:?}"));
    }

    /// What the engine takes after each pass.
    fn take(&mut self, seen: &mut Seen) {
        for _ in &self.new.refused_cuts {
            seen.note("a refused cut");
        }
        if self.new.cursors.values().any(FileCursor::handed_on) {
            seen.note("an adopted file");
        }
        self.each(|fs| {
            fs.take_refused_cuts();
            fs.take_refused_rereads();
            fs.take_lost_while_left();
            fs.take_unfinished();
            fs.take_at_end();
        });
    }
}

/// What a generated history may do. A byte bound and a file rewritten in
/// place, or read whole, do not go together: what such a read is charged for
/// can exceed its slot, so whether the next file still has room depends on
/// which of them ends first, before #736 as after it.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind {
    BytesBounded,
    InPlace,
    WholeFile,
}

/// The files of a generated history: `f00.log` and on, their rotated names
/// `.1`, which a pattern matches, and `.2`, which none does.
struct Tree {
    dir: tempfile::TempDir,
    files: usize,
    kind: Kind,
    buried: usize,
}

impl Tree {
    fn new(files: usize, kind: Kind) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("logs")).unwrap();
        std::fs::create_dir_all(dir.path().join("gone")).unwrap();
        Self {
            dir,
            files,
            kind,
            buried: 0,
        }
    }

    fn at(&self, n: usize, rotated: &str) -> PathBuf {
        self.dir.path().join(format!("logs/f{n:02}.log{rotated}"))
    }

    fn patterns(&self) -> Vec<String> {
        ["logs/*.log", "logs/*.log.1"]
            .iter()
            .map(|pattern| self.dir.path().join(pattern).display().to_string())
            .collect()
    }

    /// Take away what is at `path`. With a byte bound its inode is not free
    /// for the next file, which would be one rewritten in place.
    fn bury(&mut self, path: &Path, draw: &mut Draw) {
        if path.is_dir() {
            std::fs::remove_dir(path).unwrap();
        } else if path.exists() {
            if self.kind != Kind::BytesBounded && draw.one_in(2) {
                std::fs::remove_file(path).unwrap();
                return;
            }
            self.buried += 1;
            let grave = self.dir.path().join(format!("gone/{}", self.buried));
            std::fs::rename(path, grave).unwrap();
        }
    }

    /// One change, to one file.
    fn change(&mut self, draw: &mut Draw) {
        let n = draw.below(self.files);
        let path = self.at(n, "");
        let is_file = path.is_file();
        let of = if self.kind == Kind::BytesBounded {
            13
        } else {
            17
        };
        match draw.below(of) {
            0..=3 if is_file || !path.exists() => append(&path, &lines(draw, 3)),
            // Part of a line, which a later append ends.
            4 if is_file => append(&path, "part"),
            5 if !path.exists() => std::fs::write(&path, "").unwrap(),
            6 | 7 if is_file => {
                let to = self.at(n, ".1");
                self.bury(&to, draw);
                std::fs::rename(&path, &to).unwrap();
                if !draw.one_in(3) {
                    std::fs::write(&path, lines(draw, 3)).unwrap();
                }
            }
            8 if is_file => {
                let to = self.at(n, ".2");
                self.bury(&to, draw);
                std::fs::rename(&path, &to).unwrap();
                if !draw.one_in(3) {
                    std::fs::write(&path, lines(draw, 3)).unwrap();
                }
            }
            9 if is_file => {
                let to = self.at(draw.below(self.files), "");
                if !to.exists() {
                    std::fs::rename(&path, &to).unwrap();
                }
            }
            10 => self.bury(&path, draw),
            11 if is_file => {
                let to = self.at(draw.below(self.files), ".1");
                if !to.exists() {
                    std::fs::hard_link(&path, &to).unwrap();
                }
            }
            12 => {
                let was_dir = path.is_dir();
                self.bury(&path, draw);
                if !was_dir {
                    std::fs::create_dir(&path).unwrap();
                }
            }
            13 if is_file => {
                // copytruncate
                let to = self.at(n, ".1");
                self.bury(&to, draw);
                std::fs::copy(&path, &to).unwrap();
                std::fs::write(&path, "").unwrap();
            }
            14 => {
                for name in ["", ".1", ".2"] {
                    let path = self.at(n, name);
                    if path.is_file() {
                        let len = std::fs::metadata(&path).unwrap().len();
                        let file = std::fs::File::options().write(true).open(&path).unwrap();
                        file.set_len(len / 2).unwrap();
                    }
                }
            }
            15 | 16 if is_file => {
                // Other bytes, no fewer.
                let len = std::fs::metadata(&path).unwrap().len() as usize;
                let mut text = "rewritten\n".repeat(len / 10 + 1);
                if draw.one_in(2) {
                    text.truncate(len);
                }
                std::fs::write(&path, text).unwrap();
            }
            _ => {}
        }
    }
}

fn append(path: &Path, text: &str) {
    use std::io::Write;
    let mut file = std::fs::File::options()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

/// Seed `path` as a restart does, archived up to `end`.
fn seed(fs: &mut FileSource, path: &str, end: usize) {
    let bytes = std::fs::read(path).unwrap();
    let md = std::fs::metadata(path).unwrap();
    fs.seed_committed_from(
        path,
        end as u64,
        inode_of(&md),
        Some(bytes.len() as u64),
        ContentFingerprint::of(&bytes),
        ContentFingerprint::of_tail(&bytes[..end]),
    );
    fs.seed_ctime(path, ctime_at(&md));
    let mut chain = PrefixChain::new();
    chain.update(&bytes[..end]);
    fs.seed_prefix_digest(path, end as u64, Some(chain.digest()));
}

/// Reads end in an order that has nothing to do with the one they start in.
fn delay_reads(pair: &mut Pair) {
    pair.each(|fs| {
        let calls = std::sync::atomic::AtomicU64::new(1);
        fs.read_delay = Some(Box::new(move |_| {
            let call = calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Duration::from_millis(Draw(call).below(4) as u64)
        }));
    });
}

/// One generated history of a tree and what was read of it.
async fn compare(history: u64, seen: &mut Seen) {
    let mut draw = Draw(history);
    let kind = [Kind::BytesBounded, Kind::InPlace, Kind::WholeFile][draw.below(3)];
    let files = 6 + draw.below(15);
    let mut tree = Tree::new(files, kind);
    for n in 0..files {
        if !draw.one_in(4) {
            std::fs::write(tree.at(n, ""), lines(&mut draw, 4)).unwrap();
        }
    }
    let patterns = tree.patterns();
    let mut pair = Pair::of(|| {
        let whole = kind == Kind::WholeFile;
        FileSource::with_mode(patterns.clone(), TelemetryFormat::Raw, false, whole)
    });
    // In some, or the test would mostly wait.
    if draw.one_in(4) {
        delay_reads(&mut pair);
    }
    for n in 0..files {
        let path = tree.at(n, "");
        if path.is_file() && draw.one_in(3) {
            let bytes = std::fs::read(&path).unwrap();
            let mut end = bytes.len();
            if kind != Kind::WholeFile && draw.one_in(2) {
                end = bytes.iter().position(|byte| *byte == b'\n').unwrap() + 1;
            }
            pair.each(|fs| seed(fs, &path.display().to_string(), end));
        }
    }
    let mut out: Vec<(ProgressMarker, ProgressMarker)> = Vec::new();
    let mut listed: Vec<String> = Vec::new();
    for round in 0..6 + draw.below(5) {
        let case = format!("history {history} ({kind:?}), round {round}");
        for _ in 0..draw.below(2 * files) {
            tree.change(&mut draw);
        }
        // What the pass is given can be older than what is there.
        if round == 0 || !draw.one_in(5) {
            let found = pair.new.discover_sources().await.unwrap();
            listed = found.into_iter().map(|found| found.source_name).collect();
            listed.retain(|_| !draw.one_in(12));
            if draw.one_in(4) {
                listed.push(tree.at(files, "").display().to_string());
                listed.sort();
            }
        }
        let bounds = Bounds {
            records: [1, 2, 100][draw.below(3)],
            bytes: [15, 64, 1 << 20][draw.below(3)],
            limit: (!draw.one_in(4)).then(|| PassLimit {
                files: 1 + draw.below(files),
                bytes: if kind == Kind::BytesBounded && draw.one_in(2) {
                    1 + draw.below(200)
                } else {
                    usize::MAX
                },
            }),
            continuing: listed.iter().filter(|_| draw.one_in(6)).cloned().collect(),
        };
        let reads = pair.pass(&listed, &bounds, seen, &case).await;
        if !pair.new.pass_deferred.is_empty() && !reads.is_empty() {
            seen.note("a bound reached on the way");
        }
        pair.take(seen);
        out.extend(
            reads
                .into_iter()
                .map(|read| (read.progress_start, read.progress_end)),
        );
        let mut kept = Vec::new();
        for (start, end) in out {
            match draw.below(8) {
                0..=3 => pair.commit(&end).await,
                4 | 5 => {
                    let as_cut = draw.one_in(2);
                    pair.hand_back(&start, &end, as_cut).await;
                }
                _ => kept.push((start, end)),
            }
        }
        out = kept;
        pair.same(&case);
    }
}

#[tokio::test]
async fn a_pass_is_the_pass_as_it_was() {
    let mut seen = Seen::default();
    for history in 0..300 {
        compare(history, &mut seen).await;
    }
    println!("SEEN {:?}", seen.0);
    seen.at_least(
        20,
        &[
            "skipped",
            "deferred",
            "deferred, drained",
            "a read",
            "a read, drained",
            "an empty read",
            "a failed read",
            "a rotated read",
            "a failed rotated read",
            "a rewound read",
            "nothing, drained",
            "a bound reached on the way",
            "a pass that wraps",
            REPLACED,
            CUT,
            GONE,
            "a lost file found in the pass",
            "a lost file found in a new listing",
            "an adopted file",
            "a refused cut",
        ],
    );
    seen.at_least(2, &["skipped, drained"]);
}

/// A file under two new names at once: the pass over them resumes the first
/// in the list at what was archived, whichever of the two was read first, and
/// reads the other from its first byte.
#[tokio::test]
async fn of_two_new_names_the_first_in_the_list_is_resumed() {
    for first_read in [0, 1] {
        for slow in [0, 1] {
            let case = format!("read first: {first_read}, slow: {slow}");
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).display().to_string();
            let names = [p("a.1"), p("a.2")];
            std::fs::write(p("c"), "one\ntwo\n").unwrap();
            let mut pair = Pair::of(|| FileSource::new(vec![p("*")], TelemetryFormat::Raw, false));
            let mut seen = Seen::default();
            let reads = pair.pass(&[p("c")], &no_bounds(), &mut seen, &case).await;
            pair.commit(&reads[0].progress_end).await;
            std::fs::rename(p("c"), p("a.1")).unwrap();
            std::fs::hard_link(p("a.1"), p("a.2")).unwrap();
            append(&dir.path().join("a.1"), "three\n");
            pair.each(|fs| {
                fs.pass_resume = Some(names[first_read].clone());
                let slow = names[slow].clone();
                fs.read_delay = Some(Box::new(move |path| {
                    Duration::from_millis(if path == slow { 50 } else { 0 })
                }));
            });
            pair.pass(&names, &no_bounds(), &mut seen, &case).await;
            let committed = |name: &String| pair.new.cursors[name].committed_byte;
            assert_eq!(
                (committed(&names[0]), committed(&names[1])),
                (8, 0),
                "{case}"
            );
        }
    }
}

/// Files rotated between two passes while a descriptor is held on each: the
/// same ones are kept, in the same order, also where there is no room for
/// them all.
#[tokio::test]
async fn descriptors_of_rotated_files_are_kept_in_the_order_of_the_list() {
    for rotations in [2, 3] {
        for max_held in [4, 5, 6, 128] {
            let case = format!("{rotations} rotations, at most {max_held}");
            let dir = tempfile::tempdir().unwrap();
            let names: Vec<String> = (0..4)
                .map(|n| dir.path().join(format!("{n}.log")).display().to_string())
                .collect();
            for name in &names {
                std::fs::write(name, "old\n").unwrap();
            }
            let pattern = dir.path().join("*.log").display().to_string();
            let mut pair = Pair::of(|| {
                FileSource::new(vec![pattern.clone()], TelemetryFormat::Raw, false)
                    .with_hold_limits(max_held, Duration::from_secs(3600))
            });
            // The last ends first.
            pair.each(|fs| {
                fs.read_delay = Some(Box::new(|path| {
                    let digit = path.as_bytes()[path.len() - 5] - b'0';
                    Duration::from_millis(40 - 10 * u64::from(digit))
                }));
            });
            let mut seen = Seen::default();
            pair.pass(&names, &no_bounds(), &mut seen, &case).await;
            assert_eq!(pair.new.held.len(), 4, "{case}");
            for name in &names[..rotations] {
                std::fs::rename(name, format!("{name}.gone")).unwrap();
                std::fs::write(name, "new\n").unwrap();
            }
            pair.pass(&names, &no_bounds(), &mut seen, &case).await;
            let kept: Vec<&str> = pair.new.rotated.iter().map(|r| r.path.as_str()).collect();
            let from = rotations - rotations.min(max_held - 4);
            assert_eq!(kept, names[from..rotations], "{case}");
        }
    }
}

/// Windows handed back in several files, and a byte bound with room to read
/// on after some of them: the first in the list are read on.
#[tokio::test]
async fn the_room_after_cuts_goes_to_the_first_in_the_list() {
    let mut read_on = std::collections::BTreeSet::new();
    for files in [2, 3] {
        for bytes in 1..60 {
            let case = format!("{files} files, {bytes} bytes");
            let dir = tempfile::tempdir().unwrap();
            let names: Vec<String> = (0..files)
                .map(|n| dir.path().join(format!("{n}.log")).display().to_string())
                .collect();
            for name in &names {
                std::fs::write(name, "one\ntwo\nsix\nten\n").unwrap();
            }
            let pattern = dir.path().join("*.log").display().to_string();
            let mut pair =
                Pair::of(|| FileSource::new(vec![pattern.clone()], TelemetryFormat::Raw, false));
            delay_reads(&mut pair);
            let mut seen = Seen::default();
            let one = Bounds {
                records: 1,
                ..no_bounds()
            };
            let windows = pair.pass(&names, &one, &mut seen, &case).await;
            for read in windows {
                pair.hand_back(&read.progress_start, &read.progress_end, true)
                    .await;
            }
            let bounded = Bounds {
                limit: Some(PassLimit { files: 9, bytes }),
                ..no_bounds()
            };
            let reads = pair.pass(&names, &bounded, &mut seen, &case).await;
            let on: Vec<bool> = names
                .iter()
                .map(|name| pair.new.cursors[name].read_byte > 4)
                .collect();
            assert!(on.is_sorted_by(|a, b| a >= b), "{case}: {on:?}");
            read_on.insert((reads.len(), on));
        }
    }
    assert!(
        read_on.iter().any(|(_, on)| on[0] && !on[1]),
        "{read_on:?}: none had room for one file only"
    );
}

/// A file whose windows are read on after one another for as long as a pass
/// does that: that it stopped at a cut is of that pass, and the next one does
/// not read on for it.
#[tokio::test]
async fn a_cut_reached_in_one_pass_is_not_read_on_from_in_the_next() {
    let case = "twenty windows of a line";
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.log").display().to_string();
    std::fs::write(&path, "one\n".repeat(25)).unwrap();
    let names = [path.clone()];
    let mut pair = Pair::of(|| FileSource::new(vec![path.clone()], TelemetryFormat::Raw, false));
    let mut seen = Seen::default();
    let one = Bounds {
        records: 1,
        ..no_bounds()
    };
    let mut windows = Vec::new();
    for _ in 0..20 {
        windows.extend(pair.pass(&names, &one, &mut seen, case).await);
    }
    // The first one last: reading goes on from the one handed back last.
    for read in windows.iter().rev() {
        pair.hand_back(&read.progress_start, &read.progress_end, true)
            .await;
    }
    let reads = pair.pass(&names, &no_bounds(), &mut seen, case).await;
    assert_eq!(reads.len(), 17, "the first, and 16 after it");
    assert_eq!(pair.new.reached_cut, names, "stopped at one more cut");
    pair.pass(&names, &one, &mut seen, case).await;
    assert!(pair.new.reached_cut.is_empty());
}

/// Where a file that waited has gone is told by the file that was read, and
/// not by the stat before it: one cut short meanwhile, and written on while it
/// is read, is as long as it was.
#[tokio::test]
async fn a_file_that_waited_is_found_by_what_was_read() {
    let dir = tempfile::tempdir().unwrap();
    let p = |name: &str| dir.path().join(name).display().to_string();
    std::fs::write(p("a.log"), "a\n").unwrap();
    std::fs::write(p("b.log"), "one\ntwo\n").unwrap();
    let mut fs = FileSource::new(vec![p("*.log")], TelemetryFormat::Raw, false);
    fs.limit_next_pass(
        Some(PassLimit {
            files: 1,
            bytes: usize::MAX,
        }),
        Default::default(),
    );
    fs.read_all_batch_candidates(
        &[src(&p("a.log")), src(&p("b.log"))],
        100,
        1 << 20,
        Duration::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(fs.waiting, 1, "b.log waits");
    std::fs::rename(p("b.log"), p("c.log")).unwrap();
    std::fs::write(p("c.log"), "one\n").unwrap();
    let to = dir.path().join("c.log");
    READ_HOOKS
        .lock()
        .unwrap()
        .get_or_insert_default()
        .insert(p("c.log"), Box::new(move || append(&to, "two\n")));
    fs.read_all_batch_candidates(
        &[src(&p("a.log")), src(&p("c.log"))],
        100,
        1 << 20,
        Duration::ZERO,
    )
    .await
    .unwrap();
    assert_eq!(std::fs::read(p("c.log")).unwrap(), b"one\ntwo\n");
    assert_eq!(fs.take_lost_while_left(), LostWhileLeft::default());
}

/// As many reads run at a time as before, neither one after another nor one
/// for every file.
#[tokio::test]
async fn a_pass_runs_as_many_reads_at_a_time_as_it_may() {
    let dir = tempfile::tempdir().unwrap();
    let sources: Vec<DiscoveredSource> = (0..3 * FILE_READ_CONCURRENCY)
        .map(|n| {
            let path = dir.path().join(format!("{n:02}.log"));
            std::fs::write(&path, "one\n").unwrap();
            src(&path.display().to_string())
        })
        .collect();
    let mut fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
    let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    fs.read_delay = Some(Box::new({
        let started = started.clone();
        move |_| {
            started.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // None ends while the test looks.
            Duration::from_secs(3600)
        }
    }));
    let mut pass =
        std::pin::pin!(fs.read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO));
    for _ in 0..3 {
        assert!(futures::poll!(pass.as_mut()).is_pending());
        let running = started.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(running, FILE_READ_CONCURRENCY);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Every read of a pass is made of the state the pass began with: nothing one
/// of them found is in a cursor before the last has ended.
#[tokio::test]
async fn nothing_is_applied_before_the_last_read() {
    let dir = tempfile::tempdir().unwrap();
    let names: Vec<String> = (0..30)
        .map(|n| dir.path().join(format!("{n:02}.log")).display().to_string())
        .collect();
    for name in &names {
        std::fs::write(name, "one\n").unwrap();
    }
    let sources: Vec<DiscoveredSource> = names.iter().map(|name| src(name)).collect();
    let pattern = dir.path().join("*").display().to_string();
    let mut fs = FileSource::new(vec![pattern], TelemetryFormat::Raw, false);
    fs.read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
        .await
        .unwrap();
    for (n, name) in names.iter().enumerate() {
        match n % 5 {
            0 => append(Path::new(name), "two\n"),
            1 => std::fs::rename(name, format!("{name}.1")).unwrap(),
            2 => {
                std::fs::rename(name, format!("{name}.1")).unwrap();
                std::fs::write(name, "new\n").unwrap();
            }
            3 => std::fs::write(name, "").unwrap(),
            _ => {}
        }
    }
    let before = state_of(&fs);
    let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    fs.after_reads = Some(Box::new({
        let ran = ran.clone();
        move |fs| {
            // The count of the passes is of the pass that runs.
            let (now, then) = (state_of(fs), &before);
            assert_eq!(now[..now.len() - 1], then[..then.len() - 1]);
            ran.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }));
    let report = fs
        .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
        .await
        .unwrap();
    assert!(ran.load(std::sync::atomic::Ordering::Relaxed));
    let read = |n: usize| report.outcomes[n].result.as_ref().map(Vec::len).ok();
    assert_eq!([read(0), read(1), read(2)], [Some(1), None, Some(1)]);
}

/// A pass that deletes some of its files gives each of the others its own
/// outcome, and with a bound does not wait for the turn of one that is gone.
#[tokio::test]
async fn a_pass_that_deletes_files_reads_those_between_them() {
    for files in [None, Some(1), Some(2)] {
        let dir = tempfile::tempdir().unwrap();
        let names: Vec<String> = (0..12)
            .map(|n| dir.path().join(format!("{n:02}.log")).display().to_string())
            .collect();
        let sources: Vec<DiscoveredSource> = names.iter().map(|name| src(name)).collect();
        let pattern = dir.path().join("*").display().to_string();
        let mut fs = FileSource::new(vec![pattern], TelemetryFormat::Raw, true)
            .with_delete_quiet_period(Duration::from_millis(300));
        for name in &names {
            std::fs::write(name, "old\n").unwrap();
        }
        let report = fs
            .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        for outcome in report.outcomes {
            let end = &outcome.result.unwrap()[0].progress_end;
            fs.commit_progress(end).await.unwrap();
        }
        // Of each three the first is due, the second grew, the third is gone.
        for (n, name) in names.iter().enumerate() {
            match n % 3 {
                0 => {}
                1 => append(Path::new(name), &format!("new {n}\n")),
                _ => std::fs::remove_file(name).unwrap(),
            }
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
        let mut read = BTreeMap::new();
        for pass in 0..names.len() {
            let limit = files.map(|files| PassLimit {
                files,
                bytes: usize::MAX,
            });
            fs.limit_next_pass(limit, Default::default());
            let reads = fs.read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO);
            let report = tokio::time::timeout(Duration::from_secs(60), reads)
                .await
                .expect("a pass waits for a turn that never comes")
                .unwrap();
            assert_eq!(report.outcomes.len(), names.len());
            for (n, outcome) in report.outcomes.into_iter().enumerate() {
                assert_eq!(outcome.source_index, n);
                match (n % 3, outcome.result) {
                    // Deleted in the first pass, and gone in the next ones.
                    (0, result) => assert_eq!(result.is_ok(), pass == 0, "{n} in {pass}"),
                    (1, result) => {
                        for line in result.unwrap().iter().flat_map(|read| &read.records) {
                            read.insert(n, String::from_utf8(line.clone()).unwrap());
                        }
                    }
                    // Removed by somebody else: looked at for new lines.
                    (_, result) => assert!(result.unwrap().iter().all(ReadResult::is_empty)),
                }
            }
            if !fs.left_files_unread() {
                break;
            }
            assert!(files.is_some());
        }
        let all: BTreeMap<usize, String> = [1, 4, 7, 10].map(|n| (n, format!("new {n}"))).into();
        assert_eq!(read, all, "{files:?}");
    }
}

/// The lines of what a pass read, by the place of their source in its list.
fn lines_read(report: AdapterReadReport) -> Vec<(usize, String)> {
    let of = |outcome: SourceReadOutcome| {
        let reads = outcome.result.unwrap().into_iter();
        let lines = reads.flat_map(|read| read.records);
        lines
            .map(|line| String::from_utf8(line).unwrap().trim_end().to_owned())
            .map(|line| (outcome.source_index, line))
            .collect::<Vec<_>>()
    };
    report.outcomes.into_iter().flat_map(of).collect()
}

/// One pass over `sources` within `limit`, committed at once.
async fn pass_within(
    fs: &mut FileSource,
    sources: &[DiscoveredSource],
    limit: PassLimit,
) -> Vec<(usize, String)> {
    fs.limit_next_pass(Some(limit), Default::default());
    let pass = fs.read_all_batch_candidates(sources, 100, 1 << 20, Duration::ZERO);
    let report = tokio::time::timeout(Duration::from_secs(60), pass)
        .await
        .expect("a pass waits for a turn or a slot that never comes")
        .unwrap();
    let reads = report.outcomes.iter();
    let ends: Vec<ProgressMarker> = reads
        .flat_map(|outcome| outcome.result.iter().flatten())
        .map(|read| read.progress_end.clone())
        .collect();
    for end in &ends {
        fs.commit_progress(end).await.unwrap();
    }
    lines_read(report)
}

/// Every file of a tree is rotated at once, each with a range to be read
/// again: a pass takes in no more of them than of any other files, and what it
/// leaves is read by the next ones, the old file before the new one.
#[tokio::test]
async fn reads_of_files_rotated_away_stay_within_the_bound_of_a_pass() {
    const FILES: usize = 6;
    for whole_file in [false, true] {
        for rotated_first in [true, false] {
            for limit in [
                PassLimit {
                    files: 2,
                    bytes: usize::MAX,
                },
                // Two of the six-byte files.
                PassLimit {
                    files: 99,
                    bytes: 12,
                },
            ] {
                let case = format!(
                    "whole file: {whole_file}, rotated before the ranges are handed back: \
                     {rotated_first}, {limit:?}"
                );
                let dir = tempfile::tempdir().unwrap();
                let names: Vec<String> = (0..FILES)
                    .map(|n| dir.path().join(format!("{n}.log")).display().to_string())
                    .collect();
                for (n, name) in names.iter().enumerate() {
                    std::fs::write(name, format!("old {n}\n")).unwrap();
                }
                let rotate = || {
                    for (n, name) in names.iter().enumerate() {
                        std::fs::rename(name, format!("{name}.1")).unwrap();
                        std::fs::write(name, format!("new {n}\n")).unwrap();
                    }
                };
                let sources: Vec<DiscoveredSource> = names.iter().map(|name| src(name)).collect();
                let pattern = dir.path().join("*.log").display().to_string();
                let mut fs =
                    FileSource::with_mode(vec![pattern], TelemetryFormat::Raw, false, whole_file);
                let first = fs
                    .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
                    .await
                    .unwrap();
                if rotated_first {
                    rotate();
                }
                for outcome in first.outcomes {
                    let start = &outcome.result.unwrap()[0].progress_start;
                    fs.replay_from_marker(start).await.expect(&case);
                }
                if !rotated_first {
                    rotate();
                }

                let mut read: BTreeMap<usize, Vec<String>> = BTreeMap::new();
                for pass in 0..3 * FILES {
                    let got = pass_within(&mut fs, &sources, limit).await;
                    assert!(got.len() <= 2, "{case}: pass {pass} read {got:?}");
                    if pass == 0 {
                        let left = FILES - got.len();
                        assert_eq!(fs.files_left_last_pass(), left, "{case}");
                        assert_eq!(fs.waiting, left, "{case}: with a new file at its path");
                    }
                    for (n, line) in got {
                        read.entry(n).or_default().push(line);
                    }
                }
                let all: BTreeMap<usize, Vec<String>> = (0..FILES)
                    .map(|n| (n, vec![format!("old {n}"), format!("new {n}")]))
                    .collect();
                assert_eq!(read, all, "{case}");
                assert!(!fs.left_files_unread(), "{case}");
            }
        }
    }
}

/// A file rotated away has only an unfinished line left: the slot it was given
/// is the one the new file at its path is read with, in the same pass.
#[tokio::test]
async fn a_rotated_file_with_no_whole_line_left_gives_its_slot_to_the_new_file() {
    let dir = tempfile::tempdir().unwrap();
    let p = |name: &str| dir.path().join(name).display().to_string();
    std::fs::write(p("a.log"), "old\npart").unwrap();
    std::fs::write(p("b.log"), "").unwrap();
    let sources = [src(&p("a.log")), src(&p("b.log"))];
    let mut fs = FileSource::new(vec![p("*.log")], TelemetryFormat::Raw, false);
    let mut first = fs
        .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
        .await
        .unwrap();
    let start = first.outcomes.remove(0).result.unwrap()[0]
        .progress_start
        .clone();
    std::fs::rename(p("a.log"), p("a.log.1")).unwrap();
    std::fs::write(p("a.log"), "new\n").unwrap();
    std::fs::write(p("b.log"), "b\n").unwrap();
    fs.replay_from_marker(&start).await.unwrap();

    let mut passes = Vec::new();
    for _ in 0..4 {
        let one = PassLimit {
            files: 1,
            bytes: usize::MAX,
        };
        let got = pass_within(&mut fs, &sources, one).await;
        passes.push(got.into_iter().map(|(_, line)| line).collect::<Vec<_>>());
    }
    assert_eq!(passes, [vec!["old"], vec!["b"], vec!["new"], vec![]]);
}

/// The flush of a stop takes in no new files. A file rotated away is not one:
/// the next start may not find it again.
#[tokio::test]
async fn a_pass_without_room_for_a_file_still_reads_what_a_descriptor_reaches() {
    for rotated_first in [true, false] {
        for old in ["old\n", "old\npart"] {
            let case = format!("rotated first: {rotated_first}, {old:?}");
            let dir = tempfile::tempdir().unwrap();
            let p = |name: &str| dir.path().join(name).display().to_string();
            std::fs::write(p("a.log"), old).unwrap();
            let sources = [src(&p("a.log"))];
            let mut fs = FileSource::new(vec![p("*.log")], TelemetryFormat::Raw, false);
            let mut first = fs
                .read_all_batch_candidates(&sources, 100, 1 << 20, Duration::ZERO)
                .await
                .unwrap();
            let first = first.outcomes.remove(0).result.unwrap();
            let rotate = || {
                std::fs::rename(p("a.log"), p("a.log.1")).unwrap();
                std::fs::write(p("a.log"), "new\n").unwrap();
            };
            if rotated_first {
                rotate();
            }
            let start = &first[0].progress_start;
            fs.replay_from_marker(start).await.unwrap();
            if !rotated_first {
                rotate();
            }
            let none = PassLimit {
                files: 0,
                bytes: usize::MAX,
            };
            let got = pass_within(&mut fs, &sources, none).await;
            assert_eq!(got, [(0, "old".to_owned())], "{case}");
            let got = pass_within(&mut fs, &sources, none).await;
            assert!(got.is_empty(), "{case}: the new file waits: {got:?}");
            assert!(fs.left_files_unread(), "{case}");
        }
    }
}

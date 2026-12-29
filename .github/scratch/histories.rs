//! Histories of one spool or file, made up from a seed: it grows and is written
//! over in place, batches of it fail, wait or are archived, the engine is stopped
//! and started. After the last start every line that is in the file is in an
//! object of a committed batch.
//!
//! All contents begin with the same first page. A rewrite that nothing can tell,
//! because the file was as long as before when the engine next looked and no batch
//! of the new content is in the ledger, is a known limitation: such a history is
//! left out.

use super::*;
use std::collections::{BTreeMap, BTreeSet};

/// The question what is committed with the same bytes, where this ledger has it.
const COPIES: Option<LedgerWrite> = Some(LedgerWrite::Copies);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Good,
    /// The first upload is refused. The retry goes through.
    FailOnce,
    FailAll,
    /// Held before its object is stored.
    Hang,
    /// Held after that.
    HangManifest,
    /// VERIFIED. No commit is recorded until the engine stops.
    NoCommit,
    /// The same, for one commit.
    NoCommitOnce,
    /// One stored object does not read back.
    BadRead,
}

const FATES: [(Fate, char); 8] = [
    (Fate::Good, 'G'),
    (Fate::FailOnce, 'O'),
    (Fate::FailAll, 'A'),
    (Fate::Hang, 'H'),
    (Fate::HangManifest, 'M'),
    (Fate::NoCommit, 'C'),
    (Fate::NoCommitOnce, 'c'),
    (Fate::BadRead, 'V'),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum How {
    Plain,
    /// The ledger does not say what is committed with the same bytes.
    NoCopies,
    /// The file cannot be opened.
    Locked,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Append(usize),
    /// Written over in place: the same first page, then this many new lines.
    Rewrite(usize),
    Pass(bool, Fate),
    Stop,
    Start(How),
    /// What a start of an earlier release did: a failed range that ends below what
    /// is committed is closed.
    CloseOld,
}

fn write_op(op: &Op) -> String {
    match op {
        Op::Append(lines) => format!("a{lines}"),
        Op::Rewrite(lines) => format!("r{lines}"),
        Op::Pass(force, fate) => {
            let fate = FATES.iter().find(|(of, _)| of == fate).unwrap().1;
            format!("{}{fate}", if *force { 'f' } else { 'p' })
        }
        Op::Stop => "x".to_owned(),
        Op::Start(How::Plain) => "s".to_owned(),
        Op::Start(How::NoCopies) => "sC".to_owned(),
        Op::Start(How::Locked) => "sL".to_owned(),
        Op::CloseOld => "o".to_owned(),
    }
}

fn read_op(op: &str) -> Op {
    let (kind, rest) = op.split_at(1);
    match kind {
        "a" => Op::Append(rest.parse().unwrap()),
        "r" => Op::Rewrite(rest.parse().unwrap()),
        "p" | "f" => {
            let of = rest.chars().next().unwrap();
            let fate = FATES.iter().find(|(_, name)| *name == of).unwrap().0;
            Op::Pass(kind == "f", fate)
        }
        "x" => Op::Stop,
        "o" => Op::CloseOld,
        "s" => Op::Start(match rest {
            "C" => How::NoCopies,
            "L" => How::Locked,
            _ => How::Plain,
        }),
        _ => panic!("no such step: {op}"),
    }
}

/// SplitMix64.
struct Dice(u64);

impl Dice {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn pick<T: Copy>(&mut self, of: &[(u64, T)]) -> T {
        let all: u64 = of.iter().map(|(weight, _)| weight).sum();
        let mut at = self.next() % all;
        for (weight, this) in of {
            if at < *weight {
                return *this;
            }
            at -= weight;
        }
        unreachable!()
    }
}

const PASSES: [(u64, Fate); 8] = [
    (6, Fate::Good),
    (4, Fate::FailOnce),
    (3, Fate::FailAll),
    (3, Fate::Hang),
    (1, Fate::HangManifest),
    (4, Fate::NoCommit),
    (2, Fate::NoCommitOnce),
    (1, Fate::BadRead),
];
const STARTS: [(u64, How); 3] = [(70, How::Plain), (15, How::NoCopies), (15, How::Locked)];

fn a_pass(dice: &mut Dice) -> Op {
    let fate = dice.pick(&PASSES);
    let held = matches!(fate, Fate::Hang | Fate::HangManifest);
    Op::Pass(!held && dice.next() % 3 != 0, fate)
}

fn few(dice: &mut Dice) -> usize {
    dice.pick(&[(3, 1), (3, 2), (2, 3), (2, 4), (1, 6)])
}

/// Two in three keep to an order that is likely to matter: it grows and is read,
/// is written over and read, and grows while the engine is stopped. The others are
/// any steps in any order.
fn made_up(seed: u64) -> Vec<Op> {
    let mut dice = Dice(seed);
    let mut ops = vec![Op::Start(How::Plain)];
    if seed % 3 != 0 {
        let mut lines = 1;
        for _ in 0..1 + dice.next() % 3 {
            let more = few(&mut dice);
            lines += more;
            ops.push(Op::Append(more));
            for _ in 0..1 + dice.next() % 2 {
                ops.push(a_pass(&mut dice));
            }
        }
        for _ in 0..dice.pick(&[(1, 0), (6, 1), (2, 2)]) {
            let new = few(&mut dice).min(lines - 1).max(1);
            lines = new;
            ops.push(Op::Rewrite(new));
            for _ in 0..1 + dice.next() % 2 {
                ops.push(a_pass(&mut dice));
            }
        }
        for _ in 0..1 + dice.next() % 2 {
            ops.push(Op::Stop);
            if dice.next() % 5 == 0 {
                ops.push(Op::CloseOld);
            }
            ops.push(Op::Append(dice.pick(&[(1, 1), (1, 2), (1, 4), (3, 12)])));
            ops.push(Op::Start(dice.pick(&STARTS)));
            if dice.next() % 3 != 0 {
                ops.push(a_pass(&mut dice));
            }
        }
        return ops;
    }
    let steps = 6 + dice.next() % 9;
    let mut runs = true;
    while (ops.len() as u64) < steps {
        let op = if runs {
            match dice.pick(&[(26, 0), (12, 1), (46, 2), (16, 3)]) {
                0 => Op::Append(few(&mut dice)),
                1 => Op::Rewrite(dice.pick(&[(1, 0), (4, 1), (4, 2), (3, 3), (2, 4), (1, 8)])),
                2 => a_pass(&mut dice),
                _ => Op::Stop,
            }
        } else {
            match dice.pick(&[(30, 0), (10, 1), (10, 2), (50, 3)]) {
                0 => Op::Append(dice.pick(&[(1, 1), (1, 2), (1, 4), (3, 12)])),
                1 => Op::Rewrite(few(&mut dice)),
                2 => Op::CloseOld,
                _ => Op::Start(dice.pick(&STARTS)),
            }
        };
        runs = match op {
            Op::Stop => false,
            Op::Start(_) => true,
            _ => runs,
        };
        ops.push(op);
    }
    ops
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Spool,
    File,
    /// A file that is archived as one record.
    Whole,
}

struct World {
    dir: tempfile::TempDir,
    cfg: VtopConfig,
    of: SourceType,
    store: Arc<GatedObjects>,
    engine: Option<Box<Engine>>,
    written: usize,
    /// The lines that are in the file now.
    content: Vec<String>,
    /// How long the file was when the engine last looked, or what the ledger says
    /// of that after a stop.
    known: u64,
    /// Written over since then.
    unseen: bool,
    /// The batches there were when it was last written over, until one of the new
    /// content is in the ledger.
    before: Option<BTreeSet<String>>,
    cannot_tell: bool,
}

#[derive(Debug, Default)]
struct End {
    /// In no object after a start, or at the end.
    lost: Vec<String>,
    /// In none at the end, though the file has grown since.
    for_good: Vec<String>,
    twice: usize,
    named: u64,
    /// The file and the rows after each step, if asked for.
    shown: String,
}

fn header() -> String {
    format!("{}\n", "h".repeat(4_099))
}

fn size_seen(marker: &ProgressMarker) -> u64 {
    let end = u64::try_from(end_position(marker)).unwrap();
    match marker {
        ProgressMarker::File { file_size, .. } => end.max(*file_size),
        ProgressMarker::SyslogSpool { file_size, .. } => end.max(file_size.unwrap_or(0)),
        _ => end,
    }
}

impl World {
    fn new(of: Kind, tenant: &str) -> Self {
        let (of, whole) = match of {
            Kind::Spool => (SourceType::SyslogSpool, false),
            Kind::File => (SourceType::File, false),
            Kind::Whole => (SourceType::File, true),
        };
        let dir = tempfile::tempdir().unwrap();
        let paths = vec![dir.path().join("in.log").to_string_lossy().into_owned()];
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &format!("sqlite://{}", dir.path().join("state.db").display()),
            paths.clone(),
            "mock",
        );
        cfg.engine.tenant = tenant.to_owned();
        cfg.compression.kind = vtop_core::types::CompressionType::None;
        cfg.batching.max_records = 2;
        cfg.batching.max_batch_age_seconds = 3_600;
        if whole {
            cfg.batching.max_records = 1;
            cfg.sources.file.as_mut().unwrap().whole_file = true;
        }
        if of == SourceType::SyslogSpool {
            cfg.sources.file = None;
            cfg.sources.syslog_spool = Some(vtop_core::config::SyslogSpoolConfig {
                enabled: true,
                paths,
            });
        }
        let mut world = Self {
            dir,
            cfg,
            of,
            store: GatedObjects::new(),
            engine: None,
            written: 0,
            content: Vec::new(),
            known: 0,
            unseen: false,
            before: None,
            cannot_tell: false,
        };
        let first = world.lines(1);
        std::fs::write(world.path(), format!("{}{first}", header())).unwrap();
        world
    }

    fn path(&self) -> std::path::PathBuf {
        self.dir.path().join("in.log")
    }

    fn ledger(&self) -> String {
        format!("sqlite://{}", self.dir.path().join("state.db").display())
    }

    fn len(&self) -> u64 {
        std::fs::metadata(self.path()).unwrap().len()
    }

    fn lines(&mut self, count: usize) -> String {
        let mut text = String::new();
        for _ in 0..count {
            let line = format!("line {:06} ", self.written);
            let line = format!("{line:x<99}");
            self.written += 1;
            text.push_str(&line);
            text.push('\n');
            self.content.push(line);
        }
        text
    }

    async fn rows(&self) -> Vec<BatchRecord> {
        match &self.engine {
            Some(engine) => engine.store.list_batches().await.unwrap(),
            None => {
                let store = vtop_state::connect_state_store(&self.ledger())
                    .await
                    .unwrap();
                store.list_batches().await.unwrap()
            }
        }
    }

    /// The engine is about to read the file.
    fn look(&mut self) {
        let len = self.len();
        self.cannot_tell |= std::mem::take(&mut self.unseen) && len >= self.known;
        self.known = len;
    }

    async fn cycle(&mut self, force: bool) {
        let engine = self.engine.as_mut().unwrap();
        let pass = Box::pin(engine.run_source(self.of.clone(), force));
        let _ = tokio::time::timeout(Duration::from_secs(20), pass).await;
    }

    fn quiet(&self) -> bool {
        let engine = self.engine.as_ref().unwrap();
        engine.inflight.values().all(VecDeque::is_empty)
    }

    fn release(&self) {
        for gates in [&self.store.gates, &self.store.manifest_gates] {
            for (_, gate) in gates.lock().unwrap().drain(..) {
                gate.add_permits(1_000_000);
            }
        }
    }

    async fn refuse(&mut self, write: LedgerWrite, times: usize) {
        let engine = self.engine.as_mut().unwrap();
        let _ = FaultyLedger::install(engine, &vec![write; times]).await;
    }

    async fn pass(&mut self, force: bool, fate: Fate) {
        self.release();
        self.look();
        let commit = LedgerWrite::To(BatchState::SourceCommitted);
        let mut rounds = 30;
        match fate {
            Fate::Good => {}
            Fate::FailOnce => self.store.refuse_once(""),
            Fate::FailAll => {
                (0..1_000).for_each(|_| self.store.refuse_once(""));
                rounds = 3;
            }
            Fate::Hang => {
                self.store.gate("");
                rounds = 2;
            }
            Fate::HangManifest => {
                self.store.gate_manifest("");
                rounds = 2;
            }
            Fate::NoCommit => self.refuse(commit, 1_000).await,
            Fate::NoCommitOnce => self.refuse(commit, 1).await,
            Fate::BadRead => self.store.fail_reads("", 1),
        }
        for round in 0..rounds {
            self.cycle(force).await;
            if round > 0 && self.quiet() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        self.store.refused.lock().unwrap().clear();
        self.store.bad_reads.lock().unwrap().clear();
    }

    async fn stop(&mut self) {
        if self.engine.is_none() {
            return;
        }
        if let Some(before) = &self.before {
            let rows = self.rows().await;
            let is_new = |row: &BatchRecord| {
                start_position(&row.progress_start) == 0 && !before.contains(&row.batch_id)
            };
            if rows.iter().any(is_new) {
                self.before = None;
            }
        }
        // Dropping the engine aborts its batches.
        self.engine = None;
        self.store.gates.lock().unwrap().clear();
        self.store.manifest_gates.lock().unwrap().clear();
    }

    /// The newest committed batch.
    fn seed(rows: &[BatchRecord]) -> Option<&BatchRecord> {
        let committed = |row: &&BatchRecord| row.state == BatchState::SourceCommitted;
        let at = |row: &&BatchRecord| (row.created_at.clone(), row.batch_id.clone());
        rows.iter().filter(committed).max_by_key(at)
    }

    async fn start(&mut self, how: How) {
        if self.engine.is_some() {
            return;
        }
        if self.unseen || self.before.is_some() {
            let rows = self.rows().await;
            let seed = Self::seed(&rows).map(|row| size_seen(&row.progress_end));
            self.unseen = seed.is_some();
            self.known = seed.unwrap_or(0);
        }
        let streams = StreamsConfig { streams: vec![] };
        let engine = Box::pin(Engine::new(self.cfg.clone(), streams)).await;
        let mut engine = Box::new(engine.unwrap());
        engine.backend = self.store.clone();
        self.engine = Some(engine);
        if let (How::NoCopies, Some(copies)) = (how, COPIES) {
            self.refuse(copies, 3).await;
        }
        use std::os::unix::fs::PermissionsExt;
        let mode = |mode| std::fs::Permissions::from_mode(mode);
        if how == How::Locked {
            std::fs::set_permissions(self.path(), mode(0o000)).unwrap();
        }
        let done = Box::pin(self.engine.as_mut().unwrap().recover()).await;
        std::fs::set_permissions(self.path(), mode(0o644)).unwrap();
        done.unwrap();
    }

    async fn close_old(&mut self) {
        if self.engine.is_some() {
            return;
        }
        let rows = self.rows().await;
        let Some(end) = Self::seed(&rows).map(|row| end_position(&row.progress_end)) else {
            return;
        };
        let store = vtop_state::connect_state_store(&self.ledger()).await;
        let store = store.unwrap();
        let (now, lease) = (Utc::now(), chrono::Duration::seconds(60));
        let (from, to) = (now.to_rfc3339(), (now + lease).to_rfc3339());
        let name = &self.cfg.engine.name;
        let rows = store.claim_incomplete_batches(name, &from, &to);
        for row in rows.await.unwrap() {
            if row.state == BatchState::Verified || end_position(&row.progress_end) > end {
                continue;
            }
            let id = &row.batch_id;
            store.mark_failed(id, "a test").await.unwrap();
            let patch = BatchPatch::default();
            let closed = store.update_batch_state(id, BatchState::Superseded, &patch);
            closed.await.unwrap();
        }
    }

    async fn play(&mut self, op: Op) {
        match op {
            Op::Append(count) => {
                let text = self.lines(count);
                let file = std::fs::OpenOptions::new().append(true).open(self.path());
                std::io::Write::write_all(&mut file.unwrap(), text.as_bytes()).unwrap();
            }
            Op::Rewrite(count) => {
                let rows = self.rows().await;
                self.before = Some(rows.into_iter().map(|row| row.batch_id).collect());
                self.unseen = true;
                self.content.clear();
                let text = self.lines(count);
                std::fs::write(self.path(), format!("{}{text}", header())).unwrap();
            }
            Op::Pass(force, fate) => {
                if self.engine.is_some() {
                    self.pass(force, fate).await;
                }
            }
            Op::Stop => self.stop().await,
            Op::Start(how) => self.start(how).await,
            Op::CloseOld => self.close_old().await,
        }
    }

    /// The file and the rows, in a few words.
    async fn show(&self) -> String {
        let number = |line: &str| {
            let digits = line.get(5..11).unwrap_or_default().to_owned();
            digits.trim_start_matches('0').to_owned()
        };
        let content: Vec<String> = self.content.iter().map(|line| number(line)).collect();
        let mut text = format!("{} bytes, lines {}", self.len(), content.join(","));
        let mut rows = self.rows().await;
        rows.sort_by_key(|row| (row.created_at.clone(), row.batch_id.clone()));
        for row in rows {
            let from = start_position(&row.progress_start);
            let to = end_position(&row.progress_end);
            text.push_str(&format!("; {from}-{to} {:?}", row.state));
            if row.state == BatchState::SourceCommitted {
                let uri = row.object_uri.unwrap_or_default();
                let body = self.store.get_object(&uri).await.unwrap_or_default();
                let body = String::from_utf8(body).unwrap();
                let lines = body.lines().filter(|line| line.starts_with("line"));
                let lines: Vec<String> = lines.map(number).collect();
                text.push_str(&format!(" ({})", lines.join(",")));
            }
        }
        text
    }

    /// How often each line is in an object of a committed batch.
    async fn copies(&self) -> BTreeMap<String, usize> {
        let rows = self.rows().await.into_iter();
        let objects: BTreeSet<String> = rows
            .filter(|row| row.state == BatchState::SourceCommitted)
            .filter_map(|row| row.object_uri)
            .collect();
        let mut copies = BTreeMap::new();
        for uri in objects {
            let body = self.store.get_object(&uri).await.unwrap_or_default();
            for line in String::from_utf8(body).unwrap().lines() {
                *copies.entry(line.to_owned()).or_default() += 1;
            }
        }
        copies
    }
}

/// `None`: left out, see above.
async fn play(of: Kind, tenant: &str, ops: &[Op]) -> Option<End> {
    let mut world = World::new(of, tenant);
    let mut shown = std::env::var("VTOP_SHOW").ok().map(|_| Vec::new());
    for op in ops {
        Box::pin(world.play(*op)).await;
        if let Some(shown) = &mut shown {
            let now = Box::pin(world.show()).await;
            shown.push(format!("[{}] {now}", write_op(op)));
        }
        if world.cannot_tell {
            return None;
        }
    }
    let refused = || counter_value("vtop_source_replay_refused_total", &[("tenant", tenant)]);
    let mut end = End::default();
    let before = refused();
    // Two starts. If a line is missing then, the file grows, and there is a third: a
    // range that is read again waits for a file that is shorter than it was.
    for turn in 0..3 {
        if turn == 2 {
            if end.lost.is_empty() {
                break;
            }
            world.play(Op::Append(8)).await;
        }
        world.stop().await;
        world.start(How::Plain).await;
        // Until two passes in a row have archived nothing.
        let (mut last, mut same) = (usize::MAX, 0);
        for pass in 0.. {
            assert!(pass < 60, "it goes on for ever");
            Box::pin(world.pass(true, Fate::Good)).await;
            let rows = world.rows().await;
            let done = |row: &&BatchRecord| row.state == BatchState::SourceCommitted;
            let now = rows.iter().filter(done).count();
            same = if now == last { same + 1 } else { 0 };
            last = now;
            if same == 2 {
                break;
            }
        }
        if let Some(shown) = &mut shown {
            shown.push(format!("[settled] {}", Box::pin(world.show()).await));
        }
        if world.cannot_tell {
            return None;
        }
        let copies = Box::pin(world.copies()).await;
        end.for_good.clear();
        for line in &world.content {
            if !copies.contains_key(line) {
                end.for_good.push(line.clone());
                if !end.lost.contains(line) {
                    end.lost.push(line.clone());
                }
            }
        }
        let twice = copies.iter().filter(|(line, _)| line.starts_with("line"));
        end.twice = twice.map(|(_, copies)| copies - 1).sum();
    }
    end.named = refused() - before;
    end.shown = shown.unwrap_or_default().join(" # ");
    Some(end)
}

/// Play them on all cores, and tell of each as it ends.
fn play_all(histories: &[(Kind, Vec<Op>)], tell: impl Fn(usize, String) + Sync) {
    telemetry::init().unwrap();
    let next = std::sync::atomic::AtomicUsize::new(0);
    let workers = 2 * std::thread::available_parallelism().unwrap().get();
    std::thread::scope(|scope| {
        for worker in 0..workers {
            let (next, tell) = (&next, &tell);
            let work = move || loop {
                let at = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let Some((of, ops)) = histories.get(at) else {
                    return;
                };
                let tenant = format!("histories-{worker}");
                let played = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    runtime.block_on(Box::pin(play(*of, &tenant, ops)))
                }));
                tell(
                    at,
                    match played {
                        Err(_) => "PANIC".to_owned(),
                        Ok(None) => "LEFTOUT".to_owned(),
                        Ok(Some(end)) => format!(
                            "{} lost={} twice={} named={} {}",
                            match (end.for_good.is_empty(), end.lost.is_empty()) {
                                (false, _) => "LOST",
                                (true, false) => "LATE",
                                (true, true) => "OK",
                            },
                            end.lost.len(),
                            end.twice,
                            end.named,
                            end.shown
                        ),
                    },
                );
            };
            let thread = std::thread::Builder::new().stack_size(64 << 20);
            thread.spawn_scoped(scope, work).unwrap();
        }
    });
}

/// `VTOP_HISTORIES`: a file with one on each line, as `spool s a2 pG x`, or
/// `spool:FROM:TO` for the seeds in that range. The answers go to `VTOP_ANSWERS`.
#[test]
#[ignore = "takes its histories from the environment"]
fn the_histories_that_are_asked_for() {
    let of = |name: &str| match name {
        "spool" => Kind::Spool,
        "whole" => Kind::Whole,
        _ => Kind::File,
    };
    let asked = std::fs::read_to_string(std::env::var("VTOP_HISTORIES").unwrap()).unwrap();
    let mut histories = Vec::new();
    let mut names = Vec::new();
    for line in asked.lines() {
        let mut words = line.split_whitespace();
        let first = words.next().unwrap();
        let mut seeds = first.split(':');
        let name = seeds.next().unwrap();
        if let (Some(from), Some(to)) = (seeds.next(), seeds.next()) {
            for seed in from.parse::<u64>().unwrap()..to.parse().unwrap() {
                histories.push((of(name), made_up(seed)));
                names.push(name);
            }
        } else {
            histories.push((of(name), words.map(read_op).collect()));
            names.push(name);
        }
    }
    let file = std::fs::File::create(std::env::var("VTOP_ANSWERS").unwrap()).unwrap();
    let file = std::sync::Mutex::new(std::io::BufWriter::new(file));
    play_all(&histories, |at, answer| {
        let ops: Vec<String> = histories[at].1.iter().map(write_op).collect();
        let mut file = file.lock().unwrap();
        use std::io::Write;
        writeln!(file, "{at}\t{} {}\t{answer}", names[at], ops.join(" ")).unwrap();
    });
}

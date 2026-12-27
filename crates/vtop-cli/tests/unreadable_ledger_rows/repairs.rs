//! What the runbook says of a row that is put right by hand
//! (`VtopLedgerRowUnreadable` in `docs/operate/runbooks.md`): where the right
//! value is, what a wrong one costs, and the commands.
//!
//! The costs are measured. Three ranges of ten lines are archived, and ten new
//! lines are in the source. Then one value of one row is made wrong, as a wrong
//! repair leaves it, the real `vtopctl` runs until it finds nothing more, and
//! the lines that are missing in the archive or there twice are the cost. The
//! row is
//!
//! - the last committed one, from which its source goes on;
//! - an open one that is the last of its source: its range is not archived;
//! - an open one whose source is committed past it. Its range is not archived
//!   either, and the start judges by the row alone what is missing. The engine
//!   leaves such a row only for a file or a spool.

use super::*;
use serde_json::json;

/// Lines of ten bytes, ten to a range.
const RANGE: usize = 10;

#[derive(Clone, Copy, Debug, PartialEq)]
enum At {
    Committed,
    OpenLast,
    OpenBelow,
}

impl At {
    /// Which of the three rows.
    fn row(self) -> usize {
        match self {
            At::Committed | At::OpenLast => 2,
            At::OpenBelow => 1,
        }
    }
}

/// What is wrong in the row.
#[derive(Clone, Copy, Debug)]
enum Wrong {
    Nothing,
    /// By so many lines.
    Start(i64),
    End(i64),
    /// The path or the topic is another one.
    Name,
    #[cfg(feature = "kafka")]
    Group,
    Inode,
    SourceType(&'static str),
    /// Not wrong: both positions taken whole from the manifest.
    FromManifest,
    State(&'static str),
    Deleted,
}

/// The files of the lab that a run changes, to begin each case with the same.
/// With their modes: a start refuses a ledger that others may read.
struct Snapshot(Vec<(PathBuf, std::fs::Permissions, Vec<u8>)>);

impl Snapshot {
    const CHANGES: [&'static str; 5] =
        ["store", "work", "state.db", "state.db-wal", "state.db-shm"];

    fn take(lab: &Lab) -> Self {
        let mut found = Vec::new();
        let mut left: Vec<PathBuf> = Self::CHANGES.map(|n| lab.dir.path().join(n)).to_vec();
        while let Some(path) = left.pop() {
            if path.is_dir() {
                left.extend(std::fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
            } else if path.exists() {
                let mode = std::fs::metadata(&path).unwrap().permissions();
                let bytes = std::fs::read(&path).unwrap();
                found.push((path, mode, bytes));
            }
        }
        Self(found)
    }

    fn put_back(&self, lab: &Lab) {
        for path in Self::CHANGES.map(|name| lab.dir.path().join(name)) {
            if path.is_dir() {
                std::fs::remove_dir_all(&path).unwrap();
            } else if path.exists() {
                std::fs::remove_file(&path).unwrap();
            }
        }
        for (path, mode, bytes) in &self.0 {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, bytes).unwrap();
            std::fs::set_permissions(path, mode.clone()).unwrap();
        }
    }
}

fn sqlite_file(lab: &Lab) -> &Path {
    match &lab.ledger {
        Ledger::Sqlite(path) => path,
        #[cfg(feature = "postgres")]
        Ledger::Postgres(_) => panic!("only on SQLite"),
    }
}

/// A row with all that a repair can touch.
#[derive(Clone, Debug)]
struct Whole {
    id: String,
    start: Value,
    end: Value,
    manifest_uri: String,
}

/// The rows, the oldest first.
fn whole_rows(lab: &Lab) -> Vec<Whole> {
    let path = sqlite_file(lab);
    if !path.exists() {
        return Vec::new();
    }
    let rows: Vec<(String, String, String, String)> = block_on(async {
        let url = format!("sqlite://{}", path.display());
        let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
        let rows = sqlx::query_as(
            "SELECT batch_id, progress_start_json, progress_end_json, manifest_uri \
             FROM batches ORDER BY created_at, batch_id",
        );
        let rows = rows.fetch_all(&pool).await.unwrap();
        pool.close().await;
        rows
    });
    let json = |text: &str| serde_json::from_str(text).unwrap();
    rows.into_iter()
        .map(|(id, start, end, manifest_uri)| Whole {
            id,
            start: json(&start),
            end: json(&end),
            manifest_uri,
        })
        .collect()
}

/// Runs until so many lines are archived.
fn archive(lab: &Lab, lines: usize) {
    let began = Instant::now();
    while lab.archived().len() < lines {
        let out = lab.process_once();
        assert!(out.status.success(), "{:?}: {}", lab.source, log(&out));
        assert!(began.elapsed() < BOUND, "{:?}: {}", lab.source, log(&out));
    }
}

/// Three ranges archived, one after the other, and ten new lines.
fn three_ranges(source: Source) -> (Lab, Vec<Whole>) {
    let mut lab = Lab::new(LedgerKind::Sqlite, source).unwrap();
    let rows = three_more_ranges(&mut lab);
    (lab, rows)
}

/// The same after what is archived already. Its rows are not among those given.
fn three_more_ranges(lab: &mut Lab) -> Vec<Whole> {
    let (lines, rows) = (lab.archived().len(), whole_rows(lab).len());
    for _ in 0..3 {
        lab.write();
        archive(lab, lines + lab.written);
    }
    let new = whole_rows(lab).split_off(rows);
    let of = lab.source;
    assert_eq!(new.len(), 3, "{of:?}: one row for each range: {new:?}");
    lab.write();
    new
}

/// The names of the fields of a position: where it begins and ends, and what one
/// line is in it.
fn fields(source: Source) -> (&'static str, &'static str, i64) {
    match source {
        #[cfg(feature = "kafka")]
        Source::Kafka => ("start_offset", "end_offset", 1),
        _ => ("start_byte", "end_byte", 10),
    }
}

/// The manifest at `uri`.
fn manifest(lab: &Lab, uri: &str) -> Value {
    let name = uri.rsplit('/').next().unwrap();
    let mut dirs = vec![lab.dir.path().join("store")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.ends_with(name) {
                return serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
            }
        }
    }
    panic!("no manifest {uri}");
}

/// The range of `row` was never archived, and the row is open.
fn never_archived(lab: &Lab, row: &Whole, line: usize) {
    let text = format!("line-{line:04}");
    let objects = lab.objects();
    let mut of_it = objects.iter().filter(|(_, lines)| lines.contains(&text));
    let (object, _) = of_it.next().expect("the object of the range");
    let name = object.file_name().unwrap().to_str().unwrap();
    let stem = object.file_stem().unwrap().to_str().unwrap();
    let mut gone = 0;
    for entry in std::fs::read_dir(object.parent().unwrap()).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name().to_str().unwrap().starts_with(stem) {
            std::fs::remove_file(entry.path()).unwrap();
            gone += 1;
        }
    }
    assert!(gone >= 2, "the object and its manifest, not {gone}: {name}");
    lab.ledger.run(format!(
        "UPDATE batches SET state = 'failed', object_uri = NULL, manifest_uri = NULL, \
         object_sha256 = NULL, manifest_sha256 = NULL WHERE batch_id = '{}'",
        row.id
    ));
}

fn make_wrong(lab: &Lab, row: &Whole, wrong: Wrong) {
    let (start, end, line) = fields(lab.source);
    let (mut started, mut ended) = (row.start.clone(), row.end.clone());
    let by = |value: &Value, lines: i64| json!(value.as_i64().unwrap() + lines * line);
    let mut set = String::new();
    match wrong {
        Wrong::Nothing => {}
        Wrong::Start(lines) => started[start] = by(&row.start[start], lines),
        Wrong::End(lines) => ended[end] = by(&row.end[end], lines),
        Wrong::Name => {
            for json in [&mut started, &mut ended] {
                let name = if json.get("path").is_some() {
                    "path"
                } else {
                    "topic"
                };
                json[name] = json!(format!("{}-other", json[name].as_str().unwrap()));
            }
        }
        Wrong::Inode => {
            for json in [&mut started, &mut ended] {
                json["inode"] = json!(json["inode"].as_u64().unwrap() + 1_000_000);
            }
        }
        #[cfg(feature = "kafka")]
        Wrong::Group => {
            for json in [&mut started, &mut ended] {
                json["consumer_group"] = json!("other");
            }
        }
        Wrong::FromManifest => {
            for json in [&mut started, &mut ended] {
                let topic_id = json.get("topic_id").cloned();
                *json = manifest(lab, &row.manifest_uri)["source_progress"].clone();
                if let Some(topic_id) = topic_id {
                    json["topic_id"] = topic_id;
                }
            }
        }
        Wrong::SourceType(of) => set = format!(", source_type = '{of}'"),
        Wrong::State(state) => set = format!(", state = '{state}'"),
        Wrong::Deleted => {
            let id = &row.id;
            lab.ledger
                .run(format!("DELETE FROM batches WHERE batch_id = '{id}'"));
            return;
        }
    }
    let quoted = |json: &Value| json.to_string().replace('\'', "''");
    if let Wrong::State("source_committed") = wrong {
        // The way there that the ledger's rule allows.
        lab.ledger.run(format!(
            "UPDATE batches SET state = 'verified' WHERE batch_id = '{}'",
            row.id
        ));
    }
    lab.ledger.run(format!(
        "UPDATE batches SET progress_start_json = '{}', progress_end_json = '{}'{set} \
         WHERE batch_id = '{}'",
        quoted(&started),
        quoted(&ended),
        row.id
    ));
}

/// Line numbers as `20-24`.
fn ranges(mut lines: Vec<usize>) -> String {
    lines.dedup();
    let mut parts: Vec<(usize, usize)> = Vec::new();
    for n in lines {
        match parts.last_mut() {
            Some((_, last)) if *last + 1 == n => *last = n,
            _ => parts.push((n, n)),
        }
    }
    let parts: Vec<String> = parts.iter().map(|(a, b)| format!("{a}-{b}")).collect();
    parts.join(",")
}

/// `lost 20-24`, `twice 0-9`, both, `none`, or `refused` when no start is made.
fn cost(lab: &Lab, prefix: &str, lines: usize) -> String {
    for run in 0..3 {
        // A range that cannot be archived ends a run with an error, too.
        let out = lab.process_once();
        if out.status.success() {
            continue;
        }
        let said = log(&out);
        if run == 0 && said.contains("cannot be read: table batches") {
            return "refused".into();
        }
        eprintln!("run {run}: {:?}, {}", out.status, said.trim_end());
    }
    let archived = lab.archived();
    let times = |n: &usize| {
        let line = format!("{prefix}-{n:04}");
        archived.iter().filter(|there| **there == line).count()
    };
    let lost = ranges((0..lines).filter(|n| times(n) == 0).collect());
    let twice = ranges((0..lines).filter(|n| times(n) > 1).collect());
    match (lost.as_str(), twice.as_str()) {
        ("", "") => "none".into(),
        (lost, "") => format!("lost {lost}"),
        ("", twice) => format!("twice {twice}"),
        (lost, twice) => format!("lost {lost}, twice {twice}"),
    }
}

/// Files take one lab, put back before each case. A run on a partition waits for
/// its broker, so each case has a lab of its own, all at the same time.
fn check_costs(source: Source, cases: &[(At, Wrong, &str)]) {
    let of_a_lab = match source {
        #[cfg(feature = "kafka")]
        Source::Kafka => 1,
        _ => cases.len(),
    };
    let other: Vec<String> = std::thread::scope(|scope| {
        let labs = cases.chunks(of_a_lab);
        let labs = labs.map(|cases| scope.spawn(move || costs_that_differ(source, cases)));
        let labs: Vec<_> = labs.collect();
        labs.into_iter()
            .flat_map(|lab| lab.join().unwrap())
            .collect()
    });
    assert!(other.is_empty(), "{source:?}:\n{}", other.join("\n"));
}

fn costs_that_differ(source: Source, cases: &[(At, Wrong, &str)]) -> Vec<String> {
    let (lab, rows) = three_ranges(source);
    let before = Snapshot::take(&lab);
    let mut other = Vec::new();
    for (at, wrong, want) in cases {
        before.put_back(&lab);
        let row = at.row();
        if *at != At::Committed {
            never_archived(&lab, &rows[row], row * RANGE);
        }
        make_wrong(&lab, &rows[row], *wrong);
        let is = cost(&lab, "line", lab.written);
        eprintln!("{source:?}, {at:?}, {wrong:?}: {is}");
        if is != *want {
            other.push(format!("{at:?}, {wrong:?}: {is}, not {want}"));
        }
    }
    other
}

/// A file whose last committed row does not fit its bytes is read from the
/// beginning: the row has a digest of the bytes below its end. With an open row
/// under a name that no file has, the file is archived under both names from there
/// on.
const OF_A_FILE: &[(At, Wrong, &str)] = &[
    (At::Committed, Wrong::Nothing, "none"),
    (At::Committed, Wrong::FromManifest, "none"),
    (At::Committed, Wrong::End(5), "twice 0-29"),
    (At::Committed, Wrong::End(-5), "twice 0-29"),
    (At::Committed, Wrong::Start(5), "none"),
    (At::Committed, Wrong::Start(-5), "none"),
    (At::Committed, Wrong::Name, "twice 20-29"),
    (At::Committed, Wrong::Inode, "twice 20-29"),
    (
        At::Committed,
        Wrong::SourceType("syslog_spool"),
        "twice 20-29",
    ),
    (At::Committed, Wrong::SourceType("kafka"), "twice 20-29"),
    (At::Committed, Wrong::Deleted, "twice 20-29"),
    (At::OpenLast, Wrong::Nothing, "none"),
    (At::OpenLast, Wrong::End(5), "none"),
    (At::OpenLast, Wrong::End(-5), "none"),
    (At::OpenLast, Wrong::Start(5), "lost 20-24"),
    (At::OpenLast, Wrong::Start(-5), "twice 15-19"),
    (At::OpenLast, Wrong::Name, "twice 20-39"),
    (At::OpenLast, Wrong::Inode, "none"),
    (At::OpenLast, Wrong::SourceType("syslog_spool"), "none"),
    (At::OpenLast, Wrong::State("source_committed"), "lost 20-29"),
    (At::OpenLast, Wrong::Deleted, "none"),
    (At::OpenBelow, Wrong::Nothing, "none"),
    (At::OpenBelow, Wrong::End(5), "lost 10-19"),
    (At::OpenBelow, Wrong::End(-5), "lost 10-19"),
    (At::OpenBelow, Wrong::Start(5), "lost 10-14"),
    (At::OpenBelow, Wrong::Start(-5), "twice 5-9"),
    (At::OpenBelow, Wrong::Name, "twice 20-39"),
    (At::OpenBelow, Wrong::Inode, "lost 10-19"),
    (At::OpenBelow, Wrong::SourceType("syslog_spool"), "none"),
    (
        At::OpenBelow,
        Wrong::State("source_committed"),
        "lost 10-19",
    ),
    (At::OpenBelow, Wrong::Deleted, "lost 10-19"),
];

#[test]
fn what_a_wrong_repair_costs_of_a_file() {
    check_costs(Source::File, OF_A_FILE);
}

#[test]
fn what_a_wrong_repair_costs_of_a_whole_file() {
    check_costs(Source::WholeFile, OF_A_FILE);
}

/// The row of a spool has no digest of what is below its end.
#[test]
fn what_a_wrong_repair_costs_of_a_spool() {
    check_costs(
        Source::SyslogSpool,
        &[
            (At::Committed, Wrong::Nothing, "none"),
            (At::Committed, Wrong::FromManifest, "none"),
            (At::Committed, Wrong::End(5), "lost 30-34"),
            (At::Committed, Wrong::End(-5), "twice 25-29"),
            (At::Committed, Wrong::Start(5), "none"),
            (At::Committed, Wrong::Start(-5), "none"),
            (At::Committed, Wrong::Name, "twice 20-29"),
            (At::Committed, Wrong::Inode, "twice 0-29"),
            (At::Committed, Wrong::SourceType("file"), "twice 20-29"),
            (At::Committed, Wrong::SourceType("kafka"), "twice 20-29"),
            (At::Committed, Wrong::Deleted, "twice 20-29"),
            (At::OpenLast, Wrong::Nothing, "none"),
            (At::OpenLast, Wrong::End(5), "none"),
            (At::OpenLast, Wrong::End(-5), "none"),
            // The spool is read on from where it is committed.
            (At::OpenLast, Wrong::Start(5), "none"),
            (At::OpenLast, Wrong::Start(-5), "twice 15-19"),
            (At::OpenLast, Wrong::Name, "none"),
            // As a later file at that path would leave it, so the spool is read again.
            (At::OpenLast, Wrong::Inode, "twice 0-19"),
            (At::OpenLast, Wrong::SourceType("file"), "none"),
            (At::OpenLast, Wrong::State("source_committed"), "lost 20-29"),
            (At::OpenLast, Wrong::Deleted, "none"),
            (At::OpenBelow, Wrong::Nothing, "none"),
            (At::OpenBelow, Wrong::End(5), "none"),
            (At::OpenBelow, Wrong::End(-5), "lost 15-19"),
            (At::OpenBelow, Wrong::Start(5), "lost 10-14"),
            (At::OpenBelow, Wrong::Start(-5), "twice 5-9"),
            (At::OpenBelow, Wrong::Name, "lost 10-19"),
            (At::OpenBelow, Wrong::Inode, "lost 10-19"),
            (At::OpenBelow, Wrong::SourceType("file"), "none"),
            (
                At::OpenBelow,
                Wrong::State("source_committed"),
                "lost 10-19",
            ),
            (At::OpenBelow, Wrong::Deleted, "lost 10-19"),
        ],
    );
}

#[cfg(feature = "kafka")]
#[test]
fn what_a_wrong_repair_costs_of_a_partition() {
    check_costs(
        Source::Kafka,
        &[
            (At::Committed, Wrong::Nothing, "none"),
            (At::Committed, Wrong::FromManifest, "none"),
            (At::Committed, Wrong::End(5), "lost 30-34"),
            (At::Committed, Wrong::End(-5), "twice 25-29"),
            (At::Committed, Wrong::Start(5), "none"),
            (At::Committed, Wrong::Name, "twice 20-29"),
            (At::Committed, Wrong::Group, "twice 20-29"),
            (At::Committed, Wrong::SourceType("file"), "twice 20-29"),
            (At::Committed, Wrong::Deleted, "twice 20-29"),
            (At::OpenLast, Wrong::Nothing, "none"),
            (At::OpenLast, Wrong::End(5), "none"),
            (At::OpenLast, Wrong::End(-5), "none"),
            (At::OpenLast, Wrong::Start(5), "lost 20-24"),
            (At::OpenLast, Wrong::Start(-5), "none"),
            (At::OpenLast, Wrong::Name, "none"),
            (At::OpenLast, Wrong::SourceType("file"), "none"),
            (At::OpenLast, Wrong::State("source_committed"), "lost 20-29"),
            (At::OpenLast, Wrong::Deleted, "none"),
        ],
    );
}

/// The row of a source is given to another one, which has ten lines archived and
/// thirty new ones. What it costs the first one, and what the other.
fn check_the_costs_of_another_one(source: Source, cases: &[(At, [&str; 2])]) {
    let other: Vec<String> = std::thread::scope(|scope| {
        let costs = |at: At| move || costs_of_another_one(source, at);
        let labs = cases
            .iter()
            .map(|(at, want)| (at, want, scope.spawn(costs(*at))));
        let labs: Vec<_> = labs.collect();
        let differs = labs.into_iter().filter_map(|(at, want, lab)| {
            let is = lab.join().unwrap();
            (is != *want).then(|| format!("{at:?}: {is:?}, not {want:?}"))
        });
        differs.collect()
    });
    assert!(other.is_empty(), "{source:?}:\n{}", other.join("\n"));
}

fn costs_of_another_one(source: Source, at: At) -> [String; 2] {
    let lines: Vec<String> = (0..40).map(|n| format!("next-{n:04}")).collect();
    let mut lab = Lab::new(LedgerKind::Sqlite, source).unwrap();
    let path = lab.dir.path().join("app.log");
    let other = lab.dir.path().join("next.log");
    let config = std::fs::read_to_string(&lab.config).unwrap();
    let both = format!("'{}', '{}'", path.display(), other.display());
    let config = config.replace(&format!("'{}'", path.display()), &both);
    std::fs::write(&lab.config, config).unwrap();
    let write = |lab: &Lab, lines: &[String]| {
        #[cfg(feature = "kafka")]
        if let Some(broker) = &lab.broker {
            broker.produce(1, lines);
            return;
        }
        let other = lab.dir.path().join("next.log");
        let mut file = std::fs::OpenOptions::new();
        let mut file = file.create(true).append(true).open(&other).unwrap();
        writeln!(file, "{}", lines.join("\n")).unwrap();
    };
    write(&lab, &lines[..RANGE]);
    archive(&lab, RANGE);
    let of_the_other = whole_rows(&lab).remove(0);
    let rows = three_more_ranges(&mut lab);
    let row = &rows[at.row()];
    if at != At::Committed {
        never_archived(&lab, row, at.row() * RANGE);
    }
    let (mut start, mut end) = (row.start.clone(), row.end.clone());
    for json in [&mut start, &mut end] {
        for name in ["path", "inode", "partition"] {
            if let Some(of_the_other) = of_the_other.end.get(name) {
                json[name] = of_the_other.clone();
            }
        }
    }
    lab.ledger.run(format!(
        "UPDATE batches SET progress_start_json = '{start}', progress_end_json = '{end}' \
         WHERE batch_id = '{}'",
        row.id
    ));
    write(&lab, &lines[RANGE..]);
    let is = [
        cost(&lab, "line", lab.written),
        cost(&lab, "next", lines.len()),
    ];
    eprintln!("{source:?}, {at:?}, another one: {is:?}");
    is
}

#[test]
fn what_another_file_costs() {
    for source in [Source::File, Source::WholeFile, Source::SyslogSpool] {
        // A spool that does not hold a later batch of its own is read again.
        let of_the_other = match source {
            Source::SyslogSpool => "twice 0-9",
            _ => "none",
        };
        check_the_costs_of_another_one(
            source,
            &[
                (At::Committed, ["twice 20-29", "twice 0-9"]),
                (At::OpenLast, ["none", of_the_other]),
                (At::OpenBelow, ["lost 10-19", of_the_other]),
            ],
        );
    }
}

/// The other partition goes on at a place that is not its own.
#[cfg(feature = "kafka")]
#[test]
fn what_another_partition_costs() {
    check_the_costs_of_another_one(
        Source::Kafka,
        &[
            (At::Committed, ["twice 20-29", "lost 10-29"]),
            (At::OpenLast, ["none", "lost 10-19"]),
        ],
    );
}

/// Where the page says that the right value is.
fn the_right_value_is_elsewhere(source: Source) {
    let (lab, rows) = three_ranges(source);
    let (start, end, line) = fields(source);
    for (n, row) in rows.iter().enumerate() {
        // The other column has all but the end.
        for field in [
            "path",
            "inode",
            "topic",
            "partition",
            "consumer_group",
            "topic_id",
            start,
        ] {
            assert_eq!(
                row.start.get(field),
                row.end.get(field),
                "{source:?}, {field}"
            );
        }
        assert_eq!(row.start[start], json!((n * RANGE) as i64 * line));
        assert_eq!(row.start["source_type"], json!(source.name()));
        // The manifest has the end.
        let progress = &manifest(&lab, &row.manifest_uri)["source_progress"];
        assert_eq!(progress[end], row.end[end], "{source:?}");
        assert_eq!(progress[start], row.end[start], "{source:?}");
    }
}

#[test]
fn the_right_value_is_where_the_runbook_says() {
    for source in [Source::File, Source::WholeFile, Source::SyslogSpool] {
        the_right_value_is_elsewhere(source);
    }
    #[cfg(feature = "kafka")]
    the_right_value_is_elsewhere(Source::Kafka);
}

/// The commands of the runbook's section below the line `-- <title>`.
fn block_of_the_runbook(title: &str) -> String {
    let page = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/operate/runbooks.md");
    let page = std::fs::read_to_string(page).unwrap();
    let (_, section) = page.split_once("\n## VtopLedgerRowUnreadable\n").unwrap();
    let section = section.split("\n## ").next().unwrap();
    let blocks = section.split("```sql\n").skip(1);
    let mut blocks = blocks.map(|block| block.split("```").next().unwrap());
    let begins = format!("-- {title}\n");
    let block = blocks.find(|block| block.trim_start().starts_with(&begins));
    block.expect("the commands").to_owned()
}

/// `commands` with the row and the value, as the page says.
fn filled_in(commands: &str, row: &str, value: &str) -> String {
    for placeholder in ["<row>", "<value>"] {
        assert_eq!(commands.matches(placeholder).count(), 1, "{commands}");
    }
    commands
        .replace("<row>", &row.replace('\'', "''"))
        .replace("<value>", &value.replace('\'', "''"))
}

/// `progress_end_json` of two rows is no JSON any more, changed on the disk. The
/// page is followed from its first command to its last. SQLite refuses the plain
/// correction, and would not make the indexes again with one row left.
fn put_right_on_sqlite(source: Source) {
    let (lab, _) = three_ranges(source);
    let path = sqlite_file(&lab);
    let mut rows = lab.ledger.rows();
    rows.remove(1);
    // With every program stopped, all of the ledger is in the one file.
    let mut bytes = std::fs::read(path).unwrap();
    for (id, _, end) in &rows {
        let at: Vec<usize> = bytes
            .windows(end.len())
            .enumerate()
            .filter(|(_, there)| *there == end.as_bytes())
            .map(|(at, _)| at)
            .collect();
        assert!(!at.is_empty(), "{id} is not in one piece");
        for at in at {
            bytes[at] = b'#';
        }
    }
    std::fs::write(path, bytes).unwrap();

    let out = lab.process_once();
    let said = log(&out);
    assert_eq!(out.status.code(), Some(1), "{said}");
    let why = "cannot be read: table batches, column progress_end_json: it is not JSON";
    let named = |(id, ..): &Row| said.contains(&format!("ledger row {id} {why}"));
    assert!(rows.iter().any(named), "{said}");

    let on = |sql: String| {
        block_on(async {
            let url = format!("sqlite://{}", path.display());
            let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
            let mut one = pool.acquire().await.unwrap();
            let sql = sqlx::raw_sql(sqlx::AssertSqlSafe(sql));
            let found = sql.fetch_all(&mut *one).await;
            drop(one);
            pool.close().await;
            let found = found.map_err(|e| e.to_string())?;
            let first = |row: &sqlx::sqlite::SqliteRow| sqlx::Row::get::<String, _>(row, 0);
            Ok::<Vec<String>, String>(found.iter().map(first).collect())
        })
    };
    let mut listed = on(block_of_the_runbook("Rows that are not JSON (SQLite)")).unwrap();
    listed.sort_unstable();
    let mut ids: Vec<String> = rows.iter().map(|(id, ..)| id.clone()).collect();
    ids.sort_unstable();
    assert_eq!(listed, ids);

    for (id, _, end) in &rows {
        let end = end.replace('\'', "''");
        for plain in [
            format!("UPDATE batches SET progress_end_json = '{end}' WHERE batch_id = '{id}'"),
            format!("DELETE FROM batches WHERE batch_id = '{id}'"),
        ] {
            let refused = on(plain).unwrap_err();
            assert!(refused.contains("malformed JSON"), "{refused}");
        }
    }
    // An `UPDATE` for each, in the one transaction.
    let block = block_of_the_runbook("SQLite");
    let of_a_row = |line: &&str| line.contains("<row>");
    let update = block.lines().find(of_a_row).unwrap().to_owned();
    let updates: Vec<String> = rows
        .iter()
        .map(|(id, _, end)| filled_in(&update, id, end))
        .collect();
    on(block.replace(&update, &updates.join("\n"))).unwrap();
    lab.archive_all(&format!("{source:?}, put right"));
    let indexes = on(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND name IN \
         ('idx_batches_commit_cursor', 'idx_batches_commit_newest', \
          'idx_batches_kafka_max_end', 'idx_batches_kafka_id_newest')"
            .into(),
    );
    assert_eq!(indexes.unwrap().len(), 4, "the engine makes them again");
}

#[test]
fn the_commands_of_the_runbook_work_on_sqlite() {
    put_right_on_sqlite(Source::File);
    #[cfg(feature = "kafka")]
    put_right_on_sqlite(Source::Kafka);
}

mod postgres {
    #[cfg(feature = "postgres")]
    use super::*;

    /// PostgreSQL works out no index entry of the old value, so the correction
    /// needs only the trigger out of the way.
    #[cfg(feature = "postgres")]
    #[test]
    fn the_commands_of_the_runbook_work() {
        let Some(mut lab) = Lab::named(LedgerKind::Postgres, Source::File, "repairs") else {
            return;
        };
        lab.write();
        lab.archive_all("before");
        lab.write();
        let (id, state, end) = lab.ledger.rows().remove(0);
        // Each has a field of the JSON, so PostgreSQL would refuse the damage.
        lab.ledger.run(
            "DROP INDEX idx_batches_commit_cursor, idx_batches_commit_newest, \
             idx_batches_kafka_max_end, idx_batches_kafka_id_newest"
                .into(),
        );
        lab.ledger
            .write(&(id.clone(), state, format!("#{}", &end[1..])));
        let out = lab.process_once();
        let said = log(&out);
        assert_eq!(out.status.code(), Some(1), "{said}");
        assert!(
            said.contains(&format!("ledger row {id} cannot be read")),
            "{said}"
        );
        lab.ledger
            .run(filled_in(&block_of_the_runbook("PostgreSQL"), &id, &end));
        // The indexes that the damage needed out of the way can be made again.
        let Ledger::Postgres(url) = &lab.ledger else {
            unreachable!();
        };
        block_on(vtop_state::migrate_state_store(url)).unwrap();
        lab.archive_all("put right");
    }
}

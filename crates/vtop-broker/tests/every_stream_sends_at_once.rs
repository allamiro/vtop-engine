//! Every TCP stream the workspace opens or accepts takes `TCP_NODELAY`, or
//! is listed here with the reason it does not.
//!
//! This reads the source, because a path without the option works and is only
//! slower: `networked_replication.rs` measures the replica plane, and a new
//! path is one nobody has thought of measuring. It knows the calls below; a
//! stream made another way (a crate that dials for us) it cannot see.

use std::path::{Path, PathBuf};

const OPENS: [&str; 4] = [
    "TcpStream::connect(",
    "TcpStream::connect_timeout(",
    ".accept()",
    "TcpSocket::new",
];
/// How many lines after the call the option has to be set.
const WITHIN: usize = 12;
/// Streams that go without, by file, with the number of them.
const WITHOUT: [(&str, usize, &str); 1] = [(
    "vtop-observe/src/server.rs",
    1,
    "the metrics endpoint answers one request on a connection and closes it",
)];

/// The `mod` line a `#[cfg(...test...)]` at line `at` stands over, if it does.
fn test_module(lines: &[&str], at: usize) -> Option<usize> {
    let gate = lines[at];
    if !gate.starts_with("#[cfg(") || !gate.contains("test") || gate.contains("not(test") {
        return None;
    }
    (at + 1..lines.len())
        .find(|&next| !lines[next].starts_with("#["))
        .filter(|&next| lines[next].contains("mod "))
}

/// `source` by lines, its test modules blank: from the gate of an outermost
/// `mod ... {` to the brace that closes it at the start of a line. Such a
/// module can stand anywhere in a file, and what follows it is code again.
fn without_test_modules(source: &str) -> Vec<&str> {
    let mut lines: Vec<&str> = source.lines().collect();
    let mut at = 0;
    while at < lines.len() {
        if test_module(&lines, at).is_some_and(|line| lines[line].ends_with('{')) {
            while at < lines.len() && lines[at] != "}" {
                lines[at] = "";
                at += 1;
            }
        }
        at += 1;
    }
    lines
}

/// The test modules `file` keeps in files of their own, without the `.rs`.
fn test_module_files(file: &Path, source: &str) -> Vec<PathBuf> {
    let lines: Vec<&str> = source.lines().collect();
    let dir = match file.file_stem().and_then(|stem| stem.to_str()) {
        Some("mod" | "lib" | "main") => file.parent().unwrap().to_path_buf(),
        _ => file.with_extension(""),
    };
    (0..lines.len())
        .filter_map(|at| test_module(&lines, at))
        .filter_map(|line| lines[line].strip_suffix(';')?.split("mod ").nth(1))
        .map(|name| dir.join(name))
        .collect()
}

/// The lines (from 1) of `source` that open a stream and do not set the
/// option, and how many open one. Comments and test modules do not count.
fn without_no_delay(source: &str) -> (Vec<usize>, usize) {
    let code = without_test_modules(source);
    let opens = |line: &str| {
        !line.trim_start().starts_with("//") && OPENS.iter().any(|call| line.contains(call))
    };
    let mut missing = Vec::new();
    let mut found = 0;
    for (at, line) in code.iter().enumerate() {
        if !opens(line) {
            continue;
        }
        found += 1;
        let set = code[at + 1..]
            .iter()
            .take(WITHIN)
            .take_while(|line| !opens(line))
            .any(|line| line.contains("no_delay(") && line.contains(".set_nodelay(true)"));
        if !set {
            missing.push(at + 1);
        }
    }
    (missing, found)
}

fn sources(dir: &Path, into: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            // Servers and proxies for tests.
            if path.file_name().is_some_and(|name| name != "testkit") {
                sources(&path, into);
            }
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            into.push(path);
        }
    }
}

#[test]
fn every_stream_takes_no_delay_or_says_why_not() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    for entry in std::fs::read_dir(crates).unwrap() {
        let src = entry.unwrap().path().join("src");
        if src.is_dir() {
            sources(&src, &mut files);
        }
    }
    let files: Vec<(PathBuf, String)> = files
        .into_iter()
        .map(|file| {
            let source = std::fs::read_to_string(&file).unwrap();
            (file, source)
        })
        .collect();
    let tests: Vec<PathBuf> = files
        .iter()
        .flat_map(|(file, source)| test_module_files(file, source))
        .collect();
    let mut wrong = Vec::new();
    let mut found = 0;
    for (file, source) in files {
        let module = file.with_extension("");
        if tests.iter().any(|test| module.starts_with(test)) {
            continue;
        }
        let name = file.strip_prefix(crates).unwrap().display().to_string();
        let (missing, opened) = without_no_delay(&source);
        found += opened;
        let allowed = WITHOUT
            .iter()
            .find(|(listed, ..)| *listed == name)
            .map_or(0, |(_, count, _)| *count);
        if missing.len() != allowed {
            wrong.push(format!(
                "{name}, lines {missing:?} (allowed without: {allowed})"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "a TCP stream is opened or accepted without TCP_NODELAY. Follow it with \
         `no_delay(\"<plane>\", stream.set_nodelay(true))` (vtop_meta::transport), or list it in \
         WITHOUT with the reason: {wrong:#?}"
    );
    // A search that finds nothing passes too.
    assert!(found >= 17, "only {found} streams found: is OPENS current?");
}

#[test]
fn a_stream_without_the_option_is_found() {
    let set =
        "let tcp = TcpStream::connect(addr).await?;\nno_delay(\"p\", tcp.set_nodelay(true));\n";
    assert_eq!(without_no_delay(set), (vec![], 1));
    let forgotten = "// TcpStream::connect(\nlet tcp = TcpStream::connect(addr).await?;\n";
    assert_eq!(without_no_delay(forgotten), (vec![2], 1));
    // The second one's call does not serve the first.
    assert_eq!(
        without_no_delay(&format!("let (a, _) = l.accept().await?;\n{set}")),
        (vec![1], 2)
    );
    let in_tests = format!("#[cfg(test)]\nmod tests {{\n{forgotten}}}\n");
    assert_eq!(without_no_delay(&in_tests), (vec![], 0));
    // Only the module is left out, not the code below it.
    assert_eq!(
        without_no_delay(&format!("{in_tests}{forgotten}")),
        (vec![7], 1)
    );
    // Code that is there when nothing is tested is no test module.
    let not_tests = in_tests.replace("(test)", "(not(test))");
    assert_eq!(without_no_delay(&not_tests), (vec![4], 1));
    // A test module in a file of its own, beside main.rs or below its parent.
    let declared = "mod a;\n#[cfg(test)]\nmod b;\nmod c;\n";
    let of = |file: &str| test_module_files(Path::new(file), declared);
    assert_eq!(of("src/main.rs"), [Path::new("src/b")]);
    assert_eq!(of("src/x.rs"), [Path::new("src/x/b")]);
}

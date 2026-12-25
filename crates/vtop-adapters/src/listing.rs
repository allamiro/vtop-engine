//! The files a source's patterns name, and the paths among them that could not
//! be looked up.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::Metadata;
use std::io::{Error, ErrorKind};
use std::path::{Path, PathBuf};
use vtop_core::errors::VtopError;

/// One path a pattern names.
pub(crate) enum Match {
    /// A regular file, with the one stat that said so.
    File(PathBuf, Metadata),
    /// A path that is there, or may be, and could not be looked up: a
    /// directory that cannot be listed, or a file in one that cannot be
    /// searched. It goes on as a source. Its read fails, and that names it,
    /// counts it and tries it again on every pass, as for a file that cannot
    /// be opened. Left out here, nothing said that it is not archived. With
    /// it why it could not be looked up, for a read that finds out less.
    Unseen(PathBuf, String),
}

/// The paths a listing could not look up, and why.
pub(crate) type Unseen = HashMap<String, String>;

/// Whether `path` is one of `unseen` or below one: a listing without it does
/// not say that it is gone.
pub(crate) fn hidden(path: &str, unseen: &Unseen) -> bool {
    let is_unseen = |above: &Path| above.to_str().is_some_and(|a| unseen.contains_key(a));
    !unseen.is_empty() && Path::new(path).ancestors().any(is_unseen)
}

/// The error of a read of `path`, which the listing could not look up for
/// `reason`. The read itself can say something else: a directory whose
/// listing failed for want of a descriptor opens a moment later, and is then
/// "not a regular file".
pub(crate) fn unseen_error(path: &str, reason: &str) -> VtopError {
    VtopError::Source(format!("{path} could not be looked up: {reason}"))
}

/// Whether `e` says that nothing is at a path, rather than that it could not
/// be found out.
fn absent(e: &Error) -> bool {
    matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

/// Hand every path `pattern` names to `found`, in `glob`'s (sorted) order.
///
/// `glob` drops two kinds of failure without a word: a component without a
/// wildcard that cannot be looked up, and a match of a wildcard component
/// that is a link to a place that cannot. Both are asked here. For the
/// components before the first wildcard when nothing matched, and for each
/// wildcard with more behind it: every path the components up to it match,
/// with the plain ones behind it (`/logs/*/app.log`, where one directory
/// cannot be searched; `/logs/*/*.log`, where `/logs/app` is a link to below
/// a closed one). Not from `**` on, which would list the whole tree a second
/// time; the limitations page says so. A path can be handed over twice.
pub(crate) fn each_match(pattern: &str, mut found: impl FnMut(Match)) -> Result<(), VtopError> {
    let entries =
        glob::glob(pattern).map_err(|e| VtopError::Source(format!("bad glob {pattern}: {e}")))?;
    let mut nothing = true;
    for entry in entries {
        nothing = false;
        let path = match entry {
            Ok(path) => path,
            Err(e) => {
                if !absent(e.error()) && !is_fscks(e.path()) {
                    found(Match::Unseen(e.path().to_owned(), e.error().to_string()));
                }
                continue;
            }
        };
        match std::fs::metadata(&path) {
            Ok(md) if md.is_file() => found(Match::File(path, md)),
            Ok(_) => {}
            Err(e) if absent(&e) => {}
            Err(e) => found(Match::Unseen(path, e.to_string())),
        }
    }
    let mut ask = |named: PathBuf| match std::fs::metadata(&named) {
        Err(e) if !absent(&e) => found(Match::Unseen(named, e.to_string())),
        _ => {}
    };
    if nothing {
        ask(before_wildcards(pattern));
    }
    for (above, rest) in behind_wildcards(pattern) {
        // A directory that cannot be listed was handed over above.
        for (path, is_directory) in directories_and_links(&above) {
            if !rest.is_empty() {
                ask(rest.iter().fold(path, |path, name| below(&path, name)));
            } else if !is_directory {
                ask(path);
            }
        }
    }
    Ok(())
}

/// `path` and `name` behind it, spelled as `glob` does: a file that waits for
/// a later pass is known by its path, letter for letter. `./logs/*` gives
/// `logs/app`, and `/var/./log/*` gives `/var/./log/app`.
fn below(path: &Path, name: &str) -> PathBuf {
    if path == Path::new(".") {
        PathBuf::from(name)
    } else {
        path.join(name)
    }
}

/// Where a walk along `pattern` starts, and its components.
fn walk(pattern: &str) -> (PathBuf, impl Iterator<Item = &str>) {
    let start = if pattern.starts_with('/') { "/" } else { "." };
    let parts = pattern.split('/').filter(|part| !part.is_empty());
    (PathBuf::from(start), parts)
}

/// The directories (`true`) and the links (`false`) that `pattern` matches,
/// for a pattern without `**`. The types come with the names, so the plain
/// files between them, which can be very many, cost no look-up each.
fn directories_and_links(pattern: &str) -> Vec<(PathBuf, bool)> {
    let (start, parts) = walk(pattern);
    let mut matches = vec![(start, true)];
    for part in parts {
        if !is_wildcard(part) {
            for (path, _) in &mut matches {
                *path = below(path, part);
            }
            continue;
        }
        // `glob` took the whole pattern, so this one is good.
        let Ok(names) = glob::Pattern::new(part) else {
            return Vec::new();
        };
        let mut next = Vec::new();
        for (dir, _) in &matches {
            for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                let is_directory = match entry.file_type() {
                    Ok(kind) if !kind.is_dir() && !kind.is_symlink() => continue,
                    Ok(kind) => kind.is_dir(),
                    Err(_) => false,
                };
                if let Some(name) = entry.file_name().to_str().filter(|n| names.matches(n)) {
                    next.push((below(dir, name), is_directory));
                }
            }
        }
        matches = next;
    }
    matches.retain(|(path, _)| !is_fscks(path));
    matches.sort();
    matches
}

/// Whether `path` is the directory fsck puts what it finds in. Every ext4
/// filesystem has one at its root, for root only.
fn is_fscks(path: &Path) -> bool {
    path.file_name() == Some(OsStr::new("lost+found"))
}

fn is_wildcard(part: &str) -> bool {
    part.contains(['*', '?', '['])
}

/// The components of `pattern` before the first that holds a wildcard: the
/// whole path, if none does.
fn before_wildcards(pattern: &str) -> PathBuf {
    let (start, parts) = walk(pattern);
    parts
        .take_while(|part| !is_wildcard(part))
        .fold(start, |path, name| below(&path, name))
}

/// The directory `pattern` looks in: the last one it names before a wildcard.
pub(crate) fn directory_of(pattern: &str) -> PathBuf {
    let named = before_wildcards(pattern);
    if pattern.split('/').any(is_wildcard) {
        return named;
    }
    match named.parent() {
        Some(above) if above != Path::new("") => above.to_owned(),
        Some(_) => PathBuf::from("."),
        None => named,
    }
}

/// For each component with a wildcard that is not the last one: the pattern
/// up to it, and the run of components without a wildcard behind it, which
/// can be empty. None from `**` on.
fn behind_wildcards(pattern: &str) -> Vec<(String, Vec<&str>)> {
    let parts: Vec<&str> = walk(pattern).1.collect();
    let root = if pattern.starts_with('/') { "/" } else { "" };
    let tree = parts.iter().position(|part| *part == "**");
    (1..parts.len().min(tree.map_or(usize::MAX, |at| at + 1)))
        .filter(|&at| is_wildcard(parts[at - 1]))
        .map(|at| {
            let run = parts[at..].iter().take_while(|part| !is_wildcard(part));
            (
                root.to_owned() + &parts[..at].join("/"),
                run.copied().collect(),
            )
        })
        .collect()
}

/// `path`, which is absolute, as a path from this process's directory that
/// begins with `./`.
#[cfg(all(test, unix))]
pub(crate) fn from_here(path: &Path) -> String {
    let up = std::env::current_dir().unwrap().components().count() - 1;
    let path = path.strip_prefix("/").unwrap().display();
    format!("./{}{path}", "../".repeat(up))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pattern_is_cut_before_its_first_wildcard() {
        for (pattern, named) in [
            ("/var/log/app.log", "/var/log/app.log"),
            ("/var/log/*.log", "/var/log"),
            ("/var/log/**/x/*.log", "/var/log"),
            ("logs/a?/x.log", "logs"),
            ("logs/[ab]/x.log", "logs"),
            ("*.log", "."),
            ("./logs/x.log", "logs/x.log"),
            ("/var/./log/*.log", "/var/./log"),
        ] {
            assert_eq!(before_wildcards(pattern).to_str(), Some(named), "{pattern}");
        }
    }

    #[test]
    fn a_pattern_looks_in_the_last_directory_it_names() {
        for (pattern, directory) in [
            ("/var/log/app.log", "/var/log"),
            ("/var/log/*.log", "/var/log"),
            ("/var/log/**/x/*.log", "/var/log"),
            ("/app.log", "/"),
            ("app.log", "."),
            ("*.log", "."),
        ] {
            assert_eq!(directory_of(pattern).to_str(), Some(directory), "{pattern}");
        }
    }

    /// The files and the unseen paths `pattern` names below `root`, both as
    /// paths relative to it.
    #[cfg(unix)]
    fn listed(root: &Path, pattern: &str) -> (Vec<String>, Vec<String>) {
        let (mut files, mut unseen) = (Vec::new(), Vec::new());
        let relative = |path: &Path| {
            path.strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .into_owned()
        };
        each_match(&format!("{}/{pattern}", root.display()), |m| match m {
            Match::File(path, _) => files.push(relative(&path)),
            Match::Unseen(path, _) => unseen.push(relative(&path)),
        })
        .unwrap();
        (files, unseen)
    }

    /// What is not there is not reported: a file that is rotated away, a
    /// source that is created later, a dangling link, a file where a
    /// directory is meant, and a directory that matches.
    #[cfg(unix)]
    #[test]
    fn a_path_that_is_not_there_is_not_unseen() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir(root.join("d.log")).unwrap();
        std::fs::write(root.join("a.log"), "x\n").unwrap();
        std::os::unix::fs::symlink(root.join("gone"), root.join("b.log")).unwrap();
        assert_eq!(listed(root, "*.log"), (vec!["a.log".to_owned()], vec![]));
        for pattern in ["later.log", "later/*.log", "a.log/x.log", "a.log/*"] {
            assert_eq!(listed(root, pattern), (vec![], vec![]), "{pattern}");
        }
    }

    /// A link to itself fails for root too, so this runs for every user.
    #[cfg(unix)]
    #[test]
    fn a_path_that_cannot_be_looked_up_is_unseen() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(root.join("a.log"), "x\n").unwrap();
        std::os::unix::fs::symlink(root.join("loop.log"), root.join("loop.log")).unwrap();
        let unseen = |name: &str| vec![name.to_owned()];
        assert_eq!(
            listed(root, "*.log"),
            (vec!["a.log".to_owned()], unseen("loop.log")),
            "matched by a wildcard"
        );
        assert_eq!(
            listed(root, "loop.log"),
            (vec![], unseen("loop.log")),
            "named without one"
        );
        assert_eq!(
            listed(root, "loop.log/*.log"),
            (vec![], unseen("loop.log")),
            "a directory before the wildcard"
        );
    }

    #[test]
    fn a_pattern_is_cut_behind_each_wildcard() {
        let cut = |pattern: &str| -> Vec<(String, String)> {
            behind_wildcards(pattern)
                .into_iter()
                .map(|(above, run)| (above, run.join("/")))
                .collect()
        };
        let pair = |a: &str, b: &str| (a.to_owned(), b.to_owned());
        assert_eq!(cut("/logs/*/app.log"), [pair("/logs/*", "app.log")]);
        assert_eq!(
            cut("/logs/a?/x/y/*/app.log"),
            [pair("/logs/a?", "x/y"), pair("/logs/a?/x/y/*", "app.log")]
        );
        assert_eq!(cut("/logs/*/*.log"), [pair("/logs/*", "")]);
        assert_eq!(cut("/logs/*/**/app.log"), [pair("/logs/*", "")]);
        for pattern in ["/logs/*.log", "/logs/app.log", "/logs/**/app.log", "**/*/a"] {
            assert_eq!(cut(pattern), [], "{pattern}");
        }
    }

    /// `/logs/*/*.log` with very many files in `/logs`: none of them is looked
    /// up, and the directories and links between them are.
    #[cfg(unix)]
    #[test]
    fn only_directories_and_links_between_wildcards_are_looked_up() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for name in ["app1", "app2", "other", "lost+found"] {
            std::fs::create_dir_all(root.join(name).join("sub")).unwrap();
            std::fs::write(root.join(name).join("file"), "x\n").unwrap();
        }
        std::fs::write(root.join("app3"), "x\n").unwrap();
        symlink(root.join("app1"), root.join("app4")).unwrap();
        symlink(root.join("app3"), root.join("app5")).unwrap();
        let matched = |pattern: &str| -> Vec<(String, bool)> {
            let relative = |path: PathBuf| {
                let path = path.strip_prefix(root).unwrap();
                path.to_string_lossy().into_owned()
            };
            directories_and_links(root.join(pattern).to_str().unwrap())
                .into_iter()
                .map(|(path, is_directory)| (relative(path), is_directory))
                .collect()
        };
        let pair = |path: &str, is_directory| (path.to_owned(), is_directory);
        assert_eq!(
            matched("app*"),
            [
                pair("app1", true),
                pair("app2", true),
                pair("app4", false),
                pair("app5", false)
            ]
        );
        assert_eq!(
            matched("app[1-9]/*"),
            ["app1/sub", "app2/sub", "app4/sub"].map(|path| pair(path, true)),
            "a link to a directory is followed, as glob does"
        );
        assert_eq!(matched("l*"), [], "fsck's directory");
    }

    /// A path is spelled as `glob` spells it, whatever the pattern looks like.
    #[cfg(unix)]
    #[test]
    fn a_directory_is_spelled_as_glob_spells_it() {
        let text = |path: &Path| path.to_str().unwrap().to_owned();
        let ours = |pattern: &str| -> Vec<String> {
            let found = directories_and_links(pattern);
            found.iter().map(|(path, _)| text(path)).collect()
        };
        // Tests run in the directory of their crate.
        assert_eq!(ours("./sr*"), ["src"]);
        let here = text(&std::env::current_dir().unwrap());
        for pattern in [
            "sr*".to_owned(),
            "././sr*".to_owned(),
            ".././vtop-a*/./sr*".to_owned(),
            "./../vtop-adapters//sr*".to_owned(),
            format!("{here}/sr*"),
            format!("{here}/./sr*"),
            format!("/{here}/../*/sr*"),
            from_here(Path::new(&here)) + "/sr*",
        ] {
            let globs = glob::glob(&pattern).unwrap().flatten();
            let globs: Vec<String> = globs.map(|path| text(&path)).collect();
            assert!(!globs.is_empty(), "{pattern}");
            assert_eq!(ours(&pattern), globs, "{pattern}");
        }
    }

    /// A name behind a wildcard: `glob` says nothing of one it cannot look
    /// up. One that is not there is still nothing to report.
    #[cfg(unix)]
    #[test]
    fn a_name_behind_a_wildcard_that_cannot_be_looked_up_is_unseen() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for name in ["bad", "good", "none", "lost+found"] {
            std::fs::create_dir(root.join(name)).unwrap();
        }
        std::fs::write(root.join("good/app.log"), "x\n").unwrap();
        let mode = |mode| {
            for name in ["bad", "lost+found"] {
                let mode = std::fs::Permissions::from_mode(mode);
                std::fs::set_permissions(root.join(name), mode).unwrap();
            }
        };
        mode(0o000);
        let root_reads_everything = std::fs::read_dir(root.join("bad")).is_ok();
        let named = listed(root, "*/app.log");
        let in_the_middle = listed(root, "*/app.log/*.gz");
        mode(0o755);
        if root_reads_everything {
            return;
        }
        assert_eq!(
            named,
            (
                vec!["good/app.log".to_owned()],
                vec!["bad/app.log".to_owned()]
            )
        );
        assert_eq!(in_the_middle, (vec![], vec!["bad/app.log".to_owned()]));
    }

    /// A link that a wildcard matches, to a directory below a closed one:
    /// `glob` takes it for no directory and says nothing. A link to nothing, a
    /// file and an open directory are still nothing to report.
    #[cfg(unix)]
    #[test]
    fn a_link_to_below_a_closed_directory_is_unseen() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let closed = root.join("closed");
        std::fs::create_dir_all(closed.join("app")).unwrap();
        std::fs::create_dir_all(root.join("logs/open")).unwrap();
        std::fs::write(root.join("logs/open/a.log"), "x\n").unwrap();
        std::fs::write(root.join("logs/readme"), "x\n").unwrap();
        symlink(closed.join("app"), root.join("logs/app")).unwrap();
        symlink(root.join("gone"), root.join("logs/dangling")).unwrap();
        let mode = |mode| {
            std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        mode(0o000);
        let root_reads_everything = std::fs::read_dir(&closed).is_ok();
        let found = ["logs/*/*.log", "logs/*/**/*.log"].map(|pattern| listed(root, pattern));
        mode(0o755);
        if !root_reads_everything {
            let expected = (vec!["logs/open/a.log".into()], vec!["logs/app".into()]);
            assert_eq!(found, [expected.clone(), expected]);
        }
    }

    #[test]
    fn what_is_below_an_unseen_path_is_hidden() {
        let unseen = Unseen::from([("/logs/closed".to_owned(), String::new())]);
        assert!(hidden("/logs/closed/a.log", &unseen));
        assert!(hidden("/logs/closed", &unseen));
        assert!(!hidden("/logs/closed2/a.log", &unseen));
        assert!(!hidden("/logs/a.log", &unseen));
    }

    #[cfg(unix)]
    #[test]
    fn a_directory_that_cannot_be_listed_is_unseen_but_for_lost_and_found() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mode = |name: &str, mode: u32| {
            std::fs::set_permissions(root.join(name), std::fs::Permissions::from_mode(mode))
                .unwrap();
        };
        for name in ["closed", "lost+found", "open"] {
            std::fs::create_dir(root.join(name)).unwrap();
            std::fs::write(root.join(name).join("a.log"), "x\n").unwrap();
        }
        for name in ["closed", "lost+found"] {
            mode(name, 0o000);
        }
        let root_user = std::fs::read_dir(root.join("closed")).is_ok();
        let found = listed(root, "*/*.log");
        for name in ["closed", "lost+found"] {
            mode(name, 0o755);
        }
        if !root_user {
            assert_eq!(
                found,
                (vec!["open/a.log".to_owned()], vec!["closed".to_owned()])
            );
        }
    }
}

//! What a message says of a task that ended early.

/// The log target of the line that a panic leaves in `vtopctl` and `vtop-node`.
pub const PANIC_TARGET: &str = "vtop::panic";

/// Why a task ended, for a message. The runtime's `error` for a task that
/// panicked quotes the panic, which can hold text from outside, so that one is
/// not used. Any other, as that of a cancelled task, keeps its own words.
///
/// `panicked` is what the error's `is_panic` says.
pub fn task_ended(panicked: bool, error: &dyn std::fmt::Display) -> String {
    if panicked {
        format!("it panicked; the log line with the target {PANIC_TARGET} says where")
    } else {
        error.to_string()
    }
}

#[cfg(test)]
mod tests {
    /// The error of a task that is passed to `map_err` as it is keeps the
    /// runtime's text, which quotes a panic. A line whose error is another one
    /// is named here.
    #[test]
    fn no_error_of_a_task_is_made_an_io_error_as_it_is() {
        const OF_NO_TASK: [&str; 1] = ["settings.acceptor()"];
        let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let mut left: Vec<_> = std::fs::read_dir(crates)
            .unwrap()
            .map(|entry| entry.unwrap().path().join("src"))
            .collect();
        let (mut read, mut found) = (0, Vec::new());
        while let Some(path) = left.pop() {
            if path.is_dir() && !path.ends_with("testkit") {
                let entries = std::fs::read_dir(&path).unwrap();
                left.extend(entries.map(|entry| entry.unwrap().path()));
            } else if path.extension().is_some_and(|of| of == "rs") {
                read += 1;
                let source = std::fs::read_to_string(&path).unwrap();
                let quotes = concat!("map_err(std::io::Error::", "other)");
                let lines = source.lines().filter(|line| line.contains(quotes));
                let lines = lines.filter(|line| !OF_NO_TASK.iter().any(|of| line.contains(of)));
                found.extend(lines.map(|line| format!("{}: {}", path.display(), line.trim())));
            }
        }
        assert!(read > 100, "only {read} files: not the workspace");
        assert!(found.is_empty(), "use task_ended: {found:#?}");
    }
}

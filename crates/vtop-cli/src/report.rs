//! The version of a `--json` report (#743).
//!
//! Every `vtopctl` command that prints a JSON **object** with `--json` stamps
//! it with `report_version`, so a script can tell which shape of that report it
//! is reading, and a later release can change a report without the script
//! guessing. The field is additive: a reader that ignores unknown fields
//! needs no change. A report whose shape changes incompatibly bumps the number
//! (never within a minor of 1.x, `docs/reference/compatibility.md`).
//!
//! Output that is not an object cannot carry a field without changing shape, so
//! it is versioned by what it is and is listed in [`NOT_STAMPED`] with the
//! reason: an array of rows, a map of counts, a stored record that has its own
//! version marker, and the effective-config report, which has one too. A test
//! reads this crate's sources and fails for any other place that prints JSON.

use std::io::Write;

use serde::Serialize;
use serde_json::Value;
use vtop_core::errors::VtopError;

/// The current version of every stamped report. They share one number: a
/// report changing incompatibly is the event that matters, not which one.
pub const REPORT_VERSION: u64 = 1;

/// The field a stamped report carries.
pub const REPORT_FIELD: &str = "report_version";

/// A JSON report with `report_version` set when it is an object. Any other
/// value is returned as it is (see the module note).
pub fn stamp(mut value: Value) -> Value {
    if let Value::Object(map) = &mut value {
        map.insert(REPORT_FIELD.to_owned(), Value::from(REPORT_VERSION));
    }
    value
}

/// [`serde_json::to_string_pretty`] of a stamped report: a drop-in for the
/// call a command made before it had a version.
pub fn pretty<T: Serialize + ?Sized>(report: &T) -> Result<String, serde_json::Error> {
    serde_json::to_string_pretty(&stamp(serde_json::to_value(report)?))
}

/// A pretty-printed JSON array written a row at a time (#736): the pieces
/// [`JsonRows::row`] gives, then [`JsonRows::end`], are the text of
/// [`serde_json::to_string_pretty`] of the whole array. Until the end is
/// written the text is not valid JSON, so output that stopped at an error
/// cannot be taken for a complete one.
pub struct JsonRows {
    /// The line break and indentation before each row.
    indent: &'static str,
    end: &'static str,
    started: bool,
}

impl JsonRows {
    /// An array that is the whole output.
    pub fn top_level() -> Self {
        Self {
            indent: "\n  ",
            end: "\n]",
            started: false,
        }
    }

    /// An array in a field of the outermost object.
    pub fn nested() -> Self {
        Self {
            indent: "\n    ",
            end: "\n  ]",
            started: false,
        }
    }

    /// The next row's text, with what separates it from the one before.
    pub fn row<T: Serialize + ?Sized>(&mut self, row: &T) -> Result<String, serde_json::Error> {
        // Through `Value`, as `pretty` goes: it orders the keys. A line break
        // inside a string is escaped, so every one here is layout.
        let text = serde_json::to_string_pretty(&serde_json::to_value(row)?)?;
        let before = if self.started { "," } else { "[" };
        self.started = true;
        Ok(format!(
            "{before}{}{}",
            self.indent,
            text.replace('\n', self.indent)
        ))
    }

    /// What closes the array.
    pub fn end(&self) -> &'static str {
        if self.started {
            self.end
        } else {
            "[]"
        }
    }
}

/// Standard output for a report that is printed in pieces (#736).
///
/// Stdout itself writes at every line break, so a reader that takes one line
/// and closes the pipe (`| head -n 1`) is gone before the next line is
/// written, however short the report is. Held back here, a report of less
/// than [`Printer::HELD`] is one write, as it is when it is one string. A
/// write that fails is an error for the command to return, where `print!`
/// panics.
pub struct Printer<W: Write = std::io::Stdout>(std::io::BufWriter<W>);

impl Printer {
    pub fn stdout() -> Self {
        Self::to(std::io::stdout())
    }
}

impl<W: Write> Printer<W> {
    /// Bytes held before they are written.
    pub const HELD: usize = 64 * 1024;

    pub fn to(out: W) -> Self {
        Self(std::io::BufWriter::with_capacity(Self::HELD, out))
    }

    pub fn text(&mut self, text: &str) -> Result<(), VtopError> {
        self.0.write_all(text.as_bytes()).map_err(not_written)
    }

    pub fn line(&mut self, line: &str) -> Result<(), VtopError> {
        self.text(line)?;
        self.text("\n")
    }

    /// Write what is held. A report that ends without this may lose its end
    /// and not say so.
    pub fn flush(&mut self) -> Result<(), VtopError> {
        self.0.flush().map_err(not_written)
    }
}

/// Print one report that ends in a line break. Unlike `println!`, a write that
/// fails is an error for the command to return.
pub fn print(report: &str) -> Result<(), VtopError> {
    let mut out = Printer::stdout();
    out.line(report)?;
    out.flush()
}

fn not_written(error: std::io::Error) -> VtopError {
    VtopError::Other(format!("the output could not be written: {error}"))
}

/// `serde_json::json!` of a stamped report.
macro_rules! report_json {
    ($($json:tt)+) => {
        $crate::report::stamp(serde_json::json!($($json)+))
    };
}
pub(crate) use report_json;

/// Every place a command prints JSON that is not stamped:
/// `(file, how many print statements, what they print, why there is no
/// `report_version`)`. The source scan in the tests holds this list to the
/// code: a new JSON print is either stamped or listed here, and a listed one
/// that goes away must be removed.
pub const NOT_STAMPED: &[(&str, usize, &str, &str)] = &[
    (
        "commands.rs",
        1,
        "receipt --json: each stored receipt line",
        "a stored record with its own `receipt_version`, printed as written",
    ),
    (
        "commands.rs",
        1,
        "process-once --json",
        "an array of rows: a row gains fields, the array has nowhere to put one",
    ),
    (
        "commands.rs",
        0,
        "discover --json and list-batches --json, whose rows `JsonRows` prints",
        "arrays of rows, as the one above",
    ),
    (
        "commands.rs",
        1,
        "status --json",
        "a map from batch state to count: a key that is not a state would be read as one",
    ),
    (
        "commands.rs",
        1,
        "validate --print-effective --json",
        "carries its own `effective_version`",
    ),
    (
        "segment_tools.rs",
        1,
        "segment verify --json",
        "an array with one report per file",
    ),
    (
        "segment_tools.rs",
        1,
        "segment prove-chunk --json",
        "a proof file that `segment verify-chunk` reads back, versioned by its `scheme`",
    ),
];

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn an_object_gains_the_field_and_keeps_its_own() {
        let stamped = stamp(serde_json::json!({"status": "ok", "passed": true}));
        assert_eq!(stamped["report_version"], 1);
        assert_eq!(stamped["status"], "ok");
        assert_eq!(stamped["passed"], true);
    }

    #[test]
    fn rows_written_one_at_a_time_are_the_text_of_the_whole_array() {
        let row = |name: &str| {
            serde_json::json!({
                "name": name, "empty": [], "none": {}, "nested": {"list": [1, 2], "a": "b"},
            })
        };
        let rows = [row("a"), row("line\nbreak \"quoted\""), row("\u{e9}")];
        for count in 0..=rows.len() {
            let rows = &rows[..count];
            let written = |mut json: JsonRows| {
                let mut text = String::new();
                for row in rows {
                    text.push_str(&json.row(row).unwrap());
                    assert!(
                        serde_json::from_str::<Value>(&text).is_err(),
                        "output cut short here would read as complete: {text}"
                    );
                }
                text + json.end()
            };
            assert_eq!(
                written(JsonRows::top_level()),
                serde_json::to_string_pretty(rows).unwrap()
            );
            assert_eq!(
                format!("{{\n  \"rows\": {}\n}}", written(JsonRows::nested())),
                serde_json::to_string_pretty(&serde_json::json!({ "rows": rows })).unwrap()
            );
        }
    }

    /// A reader that counts the writes, and is gone after `takes` of them.
    struct Reader {
        takes: usize,
        writes: std::rc::Rc<std::cell::RefCell<Vec<String>>>,
    }

    impl Write for Reader {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let mut writes = self.writes.borrow_mut();
            if writes.len() == self.takes {
                return Err(std::io::ErrorKind::BrokenPipe.into());
            }
            writes.push(String::from_utf8(bytes.to_vec()).unwrap());
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_short_report_is_one_write_and_a_failed_write_is_an_error() {
        let writes = std::rc::Rc::default();
        let reader = |takes| Reader {
            takes,
            writes: std::rc::Rc::clone(&writes),
        };
        let mut out = Printer::to(reader(1));
        for line in ["one", "two", "three"] {
            out.line(line).unwrap();
        }
        out.flush().unwrap();
        drop(out);
        assert_eq!(*writes.borrow(), ["one\ntwo\nthree\n"]);

        // The reader is gone: said at the flush, or where the held bytes
        // are over the limit, and never a panic.
        let mut out = Printer::to(reader(1));
        out.line("four").unwrap();
        let error = out.flush().unwrap_err().to_string();
        assert!(error.contains("could not be written"), "{error}");
        let mut out = Printer::to(reader(1));
        let mut lines = 0;
        while out.line("a line of a report").is_ok() {
            lines += 1;
            assert!(lines < 100_000, "a failed write was not reported");
        }
        assert!(lines > 1_000);
    }

    #[test]
    fn anything_that_is_not_an_object_is_left_alone() {
        for value in [
            serde_json::json!([{"a": 1}]),
            serde_json::json!(3),
            serde_json::json!("x"),
            Value::Null,
        ] {
            assert_eq!(stamp(value.clone()), value);
        }
    }

    #[test]
    fn pretty_prints_the_stamped_report() {
        let text = pretty(&serde_json::json!({"found": false})).unwrap();
        let parsed: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed["found"], false);
        assert_eq!(parsed["report_version"], REPORT_VERSION);
    }

    /// Every JSON print in this crate goes through `pretty` or `report_json!`,
    /// or is one of the [`NOT_STAMPED`] ones. Written as a scan of the sources
    /// because the commands print from many modules and a new one is the thing
    /// to catch.
    #[test]
    fn every_json_print_is_stamped_or_listed() {
        let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut unstamped: Vec<(String, usize)> = Vec::new();
        for entry in std::fs::read_dir(&src).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                continue;
            }
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if name == "report.rs" {
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            // Only the code above the file's test module prints for a user.
            let code = text.split("\n#[cfg(test)]\nmod ").next().unwrap();
            for (index, line) in code.lines().enumerate() {
                let prints_json = line.contains("serde_json::to_string_pretty(")
                    || (line.contains("println!(") && line.contains("serde_json::json!("))
                    || line.trim_start().starts_with("serde_json::json!({")
                        && code
                            .lines()
                            .nth(index.wrapping_sub(1))
                            .is_some_and(|previous| previous.trim() == "\"{}\",");
                if prints_json {
                    unstamped.push((name.clone(), index + 1));
                }
            }
        }
        let mut found = std::collections::BTreeMap::new();
        for (file, _) in &unstamped {
            *found.entry(file.clone()).or_insert(0usize) += 1;
        }
        let mut listed = std::collections::BTreeMap::new();
        for (file, prints, _, _) in NOT_STAMPED {
            *listed.entry((*file).to_owned()).or_insert(0usize) += prints;
        }
        assert_eq!(
            found, listed,
            "the unstamped JSON prints per file differ from NOT_STAMPED: print through \
             crate::report::pretty or report_json!, or list the output in NOT_STAMPED with the \
             reason it has no report_version (and remove an entry whose print is gone)"
        );
    }
}

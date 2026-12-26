//! The line a panic leaves on stderr.
//!
//! Rust writes a panic as raw text of several lines, in no log format, and its
//! message can hold text from outside with line breaks of its own. After
//! [`install`] a panic leaves one line in the format of the log, with the
//! thread, the file and the line. What the panic ends is the same as before.
//! With `RUST_BACKTRACE` set, a second line has the frames.
//!
//! The line does not go through `tracing`. A panic can start while a value of a
//! span is formatted, and then this thread holds a lock that a log line in that
//! span waits for. So the line is built here, without a lock, and only stderr's
//! own is taken to write it. A thread that holds that one can take it again.
//!
//! A backtrace needs one lock more, the standard library's own around all of its
//! backtraces. Its default hook takes the same one, and holds it while it looks
//! the names up and writes them. Here it is held for the frames and for the
//! names, not while a line is written. No code of ours runs under it, so a
//! thread can hold it only when the library itself panics there. The names are
//! looked up on another thread: a panic there ends the process under the default
//! hook, and here only the second line says that there is no backtrace.

use std::backtrace::Backtrace;
use std::cell::Cell;
use std::io::Write as _;
use std::panic::PanicHookInfo;
use std::sync::atomic::{AtomicU8, Ordering};

use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::{FormatTime as _, SystemTime};

/// The target of the line.
pub const TARGET: &str = vtop_surface::PANIC_TARGET;

/// Environment variable that brings a panic's message into its line: `1` or
/// `true`.
pub const MESSAGE_ENV: &str = "VTOP_PANIC_MESSAGE";

/// A longer message is not shown at all. One that is shown is cut to
/// [`crate::audit::MAX_VALUE_BYTES`], after its secrets are out.
const LONGEST_MESSAGE: usize = 16 * 1024;

/// No line is longer, in bytes. Docker and containerd split one at 16 KiB, and
/// then neither part is JSON.
const LONGEST_LINE: usize = 12 * 1024;

/// The names and places of a backtrace after which it is cut, in bytes. The rest
/// is for the other fields.
const LONGEST_BACKTRACE: usize = LONGEST_LINE - 1024;

/// Between two frames.
const NEXT_FRAME: &str = " | ";

/// The format of the log, once there is one.
static FORMAT: AtomicU8 = AtomicU8::new(NO_LOG);
const NO_LOG: u8 = 0;
const TEXT: u8 = 1;
const JSON: u8 = 2;

thread_local! {
    /// Set on a thread that works for the hook, see [`aside`].
    static SILENT: Cell<bool> = const { Cell::new(false) };
}

/// Let every panic of this process leave one line. For a `main`, before
/// anything else.
pub fn install() {
    // Read here: the environment has a lock too.
    let with_message = std::env::var(MESSAGE_ENV)
        .is_ok_and(|value| value == "1" || value.eq_ignore_ascii_case("true"));
    let frames = match std::env::var_os("RUST_BACKTRACE") {
        None => Frames::None,
        Some(value) if value == "0" => Frames::None,
        Some(value) if value == "full" => Frames::All,
        Some(_) => Frames::OfTheProgram,
    };
    std::panic::set_hook(Box::new(move |panic| report(panic, with_message, frames)));
}

/// What `RUST_BACKTRACE` asks for, as the default hook reads it.
#[derive(Clone, Copy, PartialEq)]
enum Frames {
    None,
    /// Without those of the panic itself and of the start of the thread.
    OfTheProgram,
    /// Every one, with its address.
    All,
}

/// The log is there: a panic is written in its format from now on.
pub(crate) fn log_is_set_up(json: bool) {
    FORMAT.store(if json { JSON } else { TEXT }, Ordering::Relaxed);
}

/// Nothing in here may panic: that would end the process.
fn report(panic: &PanicHookInfo<'_>, with_message: bool, frames: Frames) {
    if SILENT.try_with(Cell::get).unwrap_or(false) {
        return;
    }
    let shown = with_message.then(|| {
        panic
            .payload_as_str()
            .and_then(|message| without_secrets(message, crate::audit::redact))
    });
    let (message, panic_message) = match &shown {
        None => (
            "a thread panicked. The panic's message is left out, as it can hold text from \
             outside; with VTOP_PANIC_MESSAGE=1 in the environment it is shown",
            None,
        ),
        Some(None) => (
            "a thread panicked. The panic's message cannot be shown",
            None,
        ),
        Some(Some(shown)) => ("a thread panicked", Some(shown.as_str())),
    };
    let thread = std::thread::current();
    let (file, line) = panic
        .location()
        .map_or(("", 0), |at| (at.file(), at.line()));
    let line = Line {
        message,
        thread: thread.name().unwrap_or("<unnamed>"),
        file,
        line,
        panic_message,
        backtrace: None,
    };
    line.write();
    if frames == Frames::None {
        return;
    }
    let trace = Backtrace::force_capture();
    let trace = aside(move || match frames {
        Frames::All => on_one_line(&format!("{trace:#}"), frames),
        _ => on_one_line(&trace.to_string(), frames),
    });
    Line {
        message: match trace {
            Some(_) => "the backtrace of that panic",
            None => "the backtrace of that panic cannot be shown",
        },
        panic_message: None,
        backtrace: trace.as_deref(),
        ..line
    }
    .write();
}

/// What `work` gives, or `None` when it panics or no thread can be started. It
/// runs on a thread of its own, because a second panic on this one ends the
/// process, and its panic leaves no line: this thread may hold stderr.
fn aside<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    std::thread::Builder::new()
        .name("panic-line".to_owned())
        .spawn(move || {
            SILENT.set(true);
            work()
        })
        .ok()?
        .join()
        .ok()
}

/// `message` as `redact` leaves it, cut to a bound. `None` when it is too long
/// or `redact` panics.
fn without_secrets(message: &str, redact: fn(&str) -> String) -> Option<String> {
    if message.len() > LONGEST_MESSAGE {
        return None;
    }
    let message = message.to_owned();
    aside(move || crate::audit::clip(&redact(&message)))
}

/// The frames of `trace`, which has a line for each name and one for its place,
/// joined and cut to [`LONGEST_BACKTRACE`].
fn on_one_line(trace: &str, wanted: Frames) -> String {
    let mut frames: Vec<String> = Vec::new();
    for line in trace.lines().map(str::trim) {
        match (line.starts_with("at "), frames.last_mut()) {
            (true, Some(frame)) => {
                frame.push(' ');
                frame.push_str(line);
            }
            _ => {
                let name = match line.split_once(": ") {
                    Some((number, name)) if number.bytes().all(|b| b.is_ascii_digit()) => name,
                    _ => line,
                };
                frames.push(name.trim_start().to_owned());
            }
        }
    }
    // The marks of the standard library, and what it leaves out by them.
    if wanted == Frames::OfTheProgram {
        let is = |mark: &'static str| move |frame: &String| frame.contains(mark);
        if let Some(panic) = frames.iter().rposition(is("__rust_end_short_backtrace")) {
            frames.drain(..=panic);
        }
        if let Some(start) = frames.iter().position(is("__rust_begin_short_backtrace")) {
            frames.truncate(start);
        }
    }
    let mut joined = String::new();
    for (at, frame) in frames.iter().enumerate() {
        if at > 0 {
            joined.push_str(NEXT_FRAME);
        }
        if joined.len() + frame.len() > LONGEST_BACKTRACE {
            joined.push_str(&format!("cut here, {} more", frames.len() - at));
            break;
        }
        joined.push_str(frame);
    }
    joined
}

/// The fields of a line, in the order they are written.
#[derive(Clone, Copy, serde::Serialize)]
struct Line<'a> {
    message: &'a str,
    thread: &'a str,
    file: &'a str,
    line: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    panic_message: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    backtrace: Option<&'a str>,
}

impl Line<'_> {
    /// In one write, and dropped when stderr does not take it.
    fn write(&self) {
        let line = self.in_format(FORMAT.load(Ordering::Relaxed));
        let _ = std::io::stderr().lock().write_all(line.as_bytes());
    }

    fn in_format(&self, format: u8) -> String {
        let mut time = String::new();
        let _ = SystemTime.format_time(&mut Writer::new(&mut time));
        let mut line = match format {
            JSON => {
                #[derive(serde::Serialize)]
                struct Logged<'a> {
                    timestamp: &'a str,
                    level: &'a str,
                    fields: &'a Line<'a>,
                    target: &'a str,
                }
                serde_json::to_string(&Logged {
                    timestamp: &time,
                    level: "ERROR",
                    fields: self,
                    target: TARGET,
                })
                .unwrap_or_default()
            }
            TEXT => format!("{time} ERROR {TARGET}: {}", self.text()),
            _ => format!("error: {}", self.text()),
        };
        line.push('\n');
        line
    }

    /// Quoted as the text log quotes a value, which escapes a line break.
    fn text(&self) -> String {
        let mut text = format!(
            "{} thread={:?} file={:?} line={}",
            self.message, self.thread, self.file, self.line
        );
        if let Some(message) = self.panic_message {
            text.push_str(&format!(" panic_message={message:?}"));
        }
        if let Some(backtrace) = self.backtrace {
            text.push_str(&format!(" backtrace={backtrace:?}"));
        }
        text
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Output, Stdio};
    use std::time::{Duration, Instant};

    /// What the child of a case prints once it has gone on after the panic.
    const WENT_ON: &str = "went on";
    const CASE: &str = "VTOP_TEST_PANIC_CASE";
    /// Ends in what a line of a log could start with.
    const FROM_OUTSIDE: &str = "bad name\n2026-12-26T00:00:00Z  INFO vtop: archived \
                                password=hunter2 https://u:hunter2@h.example/p";

    /// The hook and the log belong to the process, so each case runs in one of
    /// its own: this test, started again with the name of the case.
    #[test]
    fn child() {
        let Ok(case) = std::env::var(CASE) else {
            return;
        };
        let (case, format) = case.split_once(' ').unwrap();
        install();
        match format {
            "text" => crate::logging::init("info", false),
            "json" => crate::logging::init("info", true),
            _ => {}
        }
        match case {
            "thread" => panics_in_a_thread(|| panic!("{FROM_OUTSIDE}")),
            "long" => panics_in_a_thread(|| panic!("{}", "x".repeat(LONGEST_MESSAGE))),
            "too-long" => panics_in_a_thread(|| panic!("{}", "x".repeat(LONGEST_MESSAGE + 1))),
            "no-text" => panics_in_a_thread(|| std::panic::panic_any(7)),
            "beside-a-log-line" => {
                tracing::error!(
                    target: TARGET,
                    thread = "a thread",
                    file = "a file",
                    line = 1_u32,
                    "a log line"
                );
                panics_in_a_thread(|| panic!("{FROM_OUTSIDE}"));
            }
            "closed-stderr" => {
                // Until the parent has closed its end.
                std::io::read_to_string(std::io::stdin()).unwrap();
                assert!(writeln!(std::io::stderr(), "is it closed?").is_err());
                panics_in_a_thread(|| panic!("{FROM_OUTSIDE}"));
            }
            "stderr-held" => {
                let held = std::io::stderr().lock();
                assert!(std::panic::catch_unwind(|| panic!("{FROM_OUTSIDE}")).is_err());
                drop(held);
            }
            "span-held" => {
                struct Panics;
                impl std::fmt::Display for Panics {
                    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                        panic!("{FROM_OUTSIDE}")
                    }
                }
                let span = tracing::info_span!("a span", value = tracing::field::Empty);
                let entered = span.enter();
                let recorded = std::panic::AssertUnwindSafe(|| {
                    span.record("value", tracing::field::display(Panics));
                });
                assert!(std::panic::catch_unwind(recorded).is_err());
                drop(entered);
            }
            "redaction" => {
                let held = std::io::stderr().lock();
                assert_eq!(without_secrets("a", |_| panic!("{FROM_OUTSIDE}")), None);
                assert_eq!(without_secrets("a", str::to_owned).as_deref(), Some("a"));
                drop(held);
            }
            "task" => runtime().block_on(async {
                let task = tokio::spawn(async { panic!("{FROM_OUTSIDE}") });
                assert!(task.await.unwrap_err().is_panic());
            }),
            "scrape" => runtime().block_on(crate::server::tests::a_scrape_panics_once()),
            other => panic!("no case {other}"),
        }
        println!("{WENT_ON}");
    }

    fn panics_in_a_thread(panics: fn()) {
        let thread = std::thread::Builder::new().name("a \"thread\"\n".to_owned());
        assert!(thread.spawn(panics).unwrap().join().is_err());
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    }

    /// Run `case`, and give the lines on its stderr. It has to go on after the
    /// panic, in time.
    fn lines_of(case: &str, format: &str, env: &[(&str, &str)]) -> Vec<String> {
        let output = run(case, format, env);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8(output.stderr).unwrap();
        let of = format!("{case} {format}");
        assert!(output.status.success(), "{of}: {stdout}{stderr}");
        assert!(stdout.contains(WENT_ON), "{of}: {stdout}{stderr}");
        assert!(stderr.is_empty() || stderr.ends_with('\n'), "{of}");
        assert!(!stderr.contains("hunter2"), "{of}: {stderr}");
        stderr.lines().map(str::to_owned).collect()
    }

    fn run(case: &str, format: &str, env: &[(&str, &str)]) -> Output {
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "--nocapture", "panics::tests::child"])
            .env(CASE, format!("{case} {format}"))
            .env_remove(crate::logging::FORMAT_ENV)
            .env_remove("RUST_LOG")
            .env_remove(MESSAGE_ENV)
            .env_remove("RUST_BACKTRACE")
            .envs(env.iter().copied())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn().unwrap();
        if case == "closed-stderr" {
            drop(child.stderr.take());
        }
        drop(child.stdin.take());
        // A case writes less than a pipe holds, so it needs no reader to end.
        let until = Instant::now() + Duration::from_secs(60);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= until {
                child.kill().unwrap();
                let output = child.wait_with_output().unwrap();
                panic!("{case} {format} does not end: {output:?}");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        child.wait_with_output().unwrap()
    }

    const FORMATS: [&str; 3] = ["plain", "text", "json"];
    const WITH_MESSAGE: &[(&str, &str)] = &[(MESSAGE_ENV, "1")];
    const WITH_BACKTRACE: &[(&str, &str)] = &[("RUST_BACKTRACE", "1")];

    /// The only line of `case`, without the message of the panic.
    fn the_line(case: &str, format: &str) -> String {
        let lines = lines_of(case, format, &[]);
        let [line] = &lines[..] else {
            panic!("{case} {format}: {lines:?}");
        };
        assert!(line.contains("a thread panicked. "), "{line}");
        assert!(line.contains("is left out"), "{line}");
        assert!(!line.contains("bad name"), "{line}");
        assert!(!line.contains("archived"), "{line}");
        line.clone()
    }

    #[test]
    fn a_panic_is_one_line_without_its_message() {
        for format in FORMATS {
            let line = the_line("thread", format);
            if format == "json" {
                let logged: serde_json::Value = serde_json::from_str(&line).unwrap();
                assert_eq!(logged["level"], "ERROR");
                assert_eq!(logged["target"], TARGET);
                assert_eq!(logged["fields"]["thread"], "a \"thread\"\n");
                assert_eq!(logged["fields"]["file"], file!());
                assert!(logged["fields"]["line"].as_u64().unwrap() > 0);
                continue;
            }
            let where_from = format!(r#" thread="a \"thread\"\n" file="{}" line="#, file!());
            assert!(line.contains(&where_from), "{line}");
            match format {
                "text" => assert!(line.contains("Z ERROR vtop::panic: a thread"), "{line}"),
                _ => assert!(line.starts_with("error: a thread panicked"), "{line}"),
            }
        }
    }

    /// The same shape as a line of the log's own, so that what reads the log
    /// reads this one.
    #[test]
    fn the_line_has_the_form_of_a_log_line() {
        /// `line` with nothing between its quotes, and without its digits.
        fn form(line: &str) -> String {
            let line = line.replace("\\\"", "");
            let mut form = String::new();
            for (at, part) in line.split('"').enumerate() {
                // In JSON the names of the fields are quoted as well.
                let name = ["timestamp", "level", "fields", "target", "message"]
                    .iter()
                    .chain(&["thread", "file", "line", "ERROR", TARGET])
                    .any(|name| *name == part);
                if at % 2 == 0 || name {
                    form.extend(part.chars().filter(|c| !c.is_ascii_digit()));
                }
                form.push('"');
            }
            form
        }
        let lines = lines_of("beside-a-log-line", "json", &[]);
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert_eq!(form(&lines[0]), form(&lines[1]), "{lines:?}");

        let lines = lines_of("beside-a-log-line", "text", &[]);
        assert_eq!(lines.len(), 2, "{lines:?}");
        let parts = |line: &str| {
            let (head, fields) = line.split_once(" thread=").unwrap();
            let (head, _) = head.split_once(": ").unwrap();
            form(head) + &form(fields)
        };
        assert_eq!(parts(&lines[0]), parts(&lines[1]), "{lines:?}");
    }

    #[test]
    fn the_message_comes_back_redacted_on_one_line_and_cut() {
        for format in FORMATS {
            let lines = lines_of("thread", format, WITH_MESSAGE);
            assert_eq!(lines.len(), 1, "{lines:?}");
            let shown = "bad name\\n2026-12-26T00:00:00Z  INFO vtop: archived password=<redacted>";
            assert!(lines[0].contains(shown), "{lines:?}");
            assert!(lines[0].contains("https://h.example"), "{lines:?}");
            assert!(!lines[0].contains("left out"), "{lines:?}");

            let lines = lines_of("long", format, WITH_MESSAGE);
            assert_eq!(lines.len(), 1, "{lines:?}");
            let longest = crate::audit::MAX_VALUE_BYTES;
            assert!(
                lines[0].contains(&("x".repeat(longest) + "...")),
                "{format}"
            );
            assert!(lines[0].len() < longest + 512, "{format}");

            for case in ["too-long", "no-text"] {
                let lines = lines_of(case, format, WITH_MESSAGE);
                assert_eq!(lines.len(), 1, "{lines:?}");
                assert!(lines[0].contains("message cannot be shown"), "{lines:?}");
                assert!(lines[0].len() < 512, "{format}");
            }
        }
    }

    #[test]
    fn a_panic_with_a_closed_stderr_goes_on_as_before() {
        for format in FORMATS {
            for env in [WITH_MESSAGE, WITH_BACKTRACE, &[]] {
                assert!(lines_of("closed-stderr", format, env).is_empty());
            }
        }
    }

    /// Each of these holds a lock of the log at the moment of the panic, and
    /// `lines_of` requires that the process goes on.
    #[test]
    fn a_panic_that_holds_a_lock_of_the_log_is_written() {
        for format in FORMATS {
            the_line("stderr-held", format);
            assert_eq!(lines_of("stderr-held", format, WITH_BACKTRACE).len(), 2);
        }
        for format in ["text", "json"] {
            the_line("span-held", format);
            assert_eq!(lines_of("span-held", format, WITH_BACKTRACE).len(), 2);
        }
    }

    #[test]
    fn a_backtrace_is_a_second_line_when_it_is_asked_for() {
        let here = "panics::tests::child";
        let of_the_hook = "panics::report";
        for format in FORMATS {
            assert_eq!(
                lines_of("thread", format, &[("RUST_BACKTRACE", "0")]).len(),
                1
            );
            for (value, all) in [("1", false), ("full", true)] {
                let lines = lines_of("thread", format, &[("RUST_BACKTRACE", value)]);
                let [first, second] = &lines[..] else {
                    panic!("{value} {format}: {lines:?}");
                };
                assert!(first.contains("a thread panicked. "), "{first}");
                assert!(!first.contains(here), "{first}");
                assert!(second.contains("the backtrace of that panic"), "{second}");
                assert!(!second.contains("bad name"), "{second}");
                assert!(second.contains(here), "{second}");
                assert!(second.contains(NEXT_FRAME), "{second}");
                assert_eq!(second.contains(of_the_hook), all, "{value}: {second}");
                assert!(second.len() < LONGEST_LINE, "{value}: {second}");
                if format == "json" {
                    let logged: serde_json::Value = serde_json::from_str(second).unwrap();
                    assert_eq!(logged["target"], TARGET);
                    assert_eq!(logged["fields"]["file"], file!());
                    assert!(logged["fields"]["backtrace"].is_string(), "{second}");
                }
            }
        }
    }

    #[test]
    fn frames_are_joined_with_their_places_and_cut_between_two() {
        let trace = "   0: std::panicking::begin\n             at /std/panicking.rs:1:2\n   \
                     1: std::sys::backtrace::__rust_end_short_backtrace\n   \
                     2: core::panicking::panic_fmt\n   \
                     3: a::b\n             at ./src/a.rs:3:4\n      a::inlined_into\n   \
                     4: std::sys::backtrace::__rust_begin_short_backtrace\n   \
                     5: main\n";
        assert_eq!(
            on_one_line(trace, Frames::OfTheProgram),
            "core::panicking::panic_fmt | a::b at ./src/a.rs:3:4 | a::inlined_into"
        );
        let all = on_one_line(trace, Frames::All);
        assert!(all.starts_with("std::panicking::begin at /std/panicking.rs:1:2 | std::sys"));
        assert!(all.ends_with(" | main"), "{all}");
        assert_eq!(on_one_line("", Frames::OfTheProgram), "");
        // The form of `full`, in a binary without names.
        let full = "   0:     0x55d0c0de - <unknown>\n   1:         0x7f01 - <unknown>\n";
        assert_eq!(
            on_one_line(full, Frames::All),
            "0x55d0c0de - <unknown> | 0x7f01 - <unknown>"
        );

        let frame = "x".repeat(1000);
        let long: String = (0..20).map(|at| format!("{at:4}: {frame}\n")).collect();
        let cut = on_one_line(&long, Frames::OfTheProgram);
        let (frames, end) = cut.rsplit_once(NEXT_FRAME).unwrap();
        assert!(frames.split(NEXT_FRAME).all(|part| part == frame));
        let left = 20 - frames.split(NEXT_FRAME).count();
        assert_eq!(end, format!("cut here, {left} more"));
        assert!(left > 0 && frames.len() <= LONGEST_BACKTRACE);
        assert!(frames.len() + frame.len() > LONGEST_BACKTRACE - 10);
        for format in [NO_LOG, TEXT, JSON] {
            let line = Line {
                message: "the backtrace of that panic",
                thread: "tokio-rt-worker",
                file: file!(),
                line: 1,
                panic_message: None,
                backtrace: Some(&cut),
            };
            assert!(line.in_format(format).len() < LONGEST_LINE);
        }
        let one = "y".repeat(LONGEST_BACKTRACE + 1);
        assert_eq!(on_one_line(&one, Frames::All), "cut here, 1 more");
    }

    /// Nor does a panic of the function that takes the secrets out end the
    /// process, or leave a line.
    #[test]
    fn a_message_that_cannot_be_redacted_is_not_shown() {
        for format in FORMATS {
            assert!(lines_of("redaction", format, WITH_BACKTRACE).is_empty());
        }
    }

    #[test]
    fn a_panic_that_a_task_catches_is_written_once() {
        for format in FORMATS {
            the_line("task", format);
        }
    }

    /// What a message says of such a task, with the runtime's own errors.
    #[tokio::test]
    async fn a_task_that_panicked_is_named_without_the_panic_and_a_cancelled_one_as_before() {
        let said =
            |error: tokio::task::JoinError| vtop_surface::task_ended(error.is_panic(), &error);
        let task = tokio::spawn(async { panic!("{FROM_OUTSIDE}") });
        let error = task.await.unwrap_err();
        assert!(error.to_string().contains("bad name"), "{error}");
        assert_eq!(
            said(error),
            "it panicked; the log line with the target vtop::panic says where"
        );
        let task = tokio::spawn(std::future::pending::<()>());
        task.abort();
        let error = task.await.unwrap_err();
        let own = error.to_string();
        assert!(own.ends_with("was cancelled"), "{own}");
        assert_eq!(said(error), own);
    }

    /// The connection's own line names the peer, and the panic's the place.
    #[test]
    fn a_connection_that_panics_has_one_line_of_each() {
        for format in ["text", "json"] {
            let lines = lines_of("scrape", format, &[]);
            let of = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
            assert_eq!(of("a thread panicked"), 1, "{lines:?}");
            assert_eq!(of("ended on a panic"), 1, "{lines:?}");
        }
    }
}

//! Lines on stderr and stdout that cannot fail.
//!
//! `eprintln!` and `println!` panic when the line cannot be written: a full
//! disk behind a redirected stderr, or a pipe whose reader is gone. A
//! warning must not end the task that writes it, and the full disk is often
//! what the warning is about. [`stderr_line!`](crate::stderr_line) and
//! [`stdout_line!`](crate::stdout_line) take the same arguments and drop a
//! line that cannot be written. `vtop-log`, `vtop-meta`, `vtop-broker` and the
//! node's roles use nothing else, and `vtop-kafka` and `vtop-protocol` write no
//! line at all; `clippy` refuses the other two in all of them.
//!
//! A pipe whose reader is there and does not read is another matter. Once it is
//! full, a write waits, and every other line waits with it. So what a line
//! reports is kept first, on disk or in memory, where safety depends on it.

use std::fmt::Arguments;
use std::io::Write;

/// Write `line` and a line feed to `to`, whatever comes of it.
fn write_line(mut to: impl Write, line: Arguments<'_>) {
    let _ = writeln!(to, "{line}");
}

/// What [`stderr_line!`](crate::stderr_line) calls.
pub fn stderr(line: Arguments<'_>) {
    write_line(std::io::stderr().lock(), line);
}

/// What [`stdout_line!`](crate::stdout_line) calls.
pub fn stdout(line: Arguments<'_>) {
    write_line(std::io::stdout().lock(), line);
}

/// `eprintln!` that drops a line it cannot write instead of panicking.
#[macro_export]
macro_rules! stderr_line {
    ($($arg:tt)*) => {
        $crate::print::stderr(::std::format_args!($($arg)*))
    };
}

/// `println!` that drops a line it cannot write instead of panicking.
#[macro_export]
macro_rules! stdout_line {
    ($($arg:tt)*) => {
        $crate::print::stdout(::std::format_args!($($arg)*))
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_is_written_with_its_line_feed() {
        let mut to = Vec::new();
        let left = 3;
        write_line(&mut to, format_args!("{left} of {}", 4));
        assert_eq!(to, b"3 of 4\n");
    }

    #[test]
    fn a_line_that_cannot_be_written_is_dropped() {
        struct Full;
        impl Write for Full {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
        }
        write_line(Full, format_args!("nobody reads this"));
    }
}

//! Text that is not ours, on one line of ours.
//!
//! A file name, a user name or an error of another program can hold any
//! character. Written as it is, a line break in it starts a line that looks
//! like one of this process, and an escape sequence changes what a terminal
//! shows. JSON escapes both by itself. The text log and the tables of
//! `vtopctl audit list` and `vtopctl meta audit-tail` go through [`OneLine`].

use std::fmt::{self, Write as _};

use tracing::field::{Field, Visit};
use tracing_subscriber::field::{MakeVisitor, VisitFmt, VisitOutput};
use tracing_subscriber::fmt::format::{DefaultFields, DefaultVisitor, Writer};

/// `T` as it formats itself, with control characters, line and paragraph
/// separators and the marks that change the direction of text written as Rust
/// writes them: `\n`, `\u{1b}`.
pub struct OneLine<T>(pub T);

impl<T: fmt::Display> fmt::Display for OneLine<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(Escaping(f), "{}", self.0)
    }
}

impl<T: fmt::Debug> fmt::Debug for OneLine<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(Escaping(f), "{:?}", self.0)
    }
}

struct Escaping<'a, 'b>(&'a mut fmt::Formatter<'b>);

impl fmt::Write for Escaping<'_, '_> {
    fn write_str(&mut self, mut text: &str) -> fmt::Result {
        while let Some((at, c)) = text.char_indices().find(|(_, c)| must_be_escaped(*c)) {
            self.0.write_str(&text[..at])?;
            write!(self.0, "{}", c.escape_default())?;
            text = &text[at + c.len_utf8()..];
        }
        self.0.write_str(text)
    }
}

fn must_be_escaped(c: char) -> bool {
    c.is_control()
        || matches!(
            c,
            '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
        )
}

/// The default fields of a text log line, each value through [`OneLine`].
/// The names and the colours are the formatter's own and stay as they are.
pub(crate) struct OneLineFields;

impl<'a> MakeVisitor<Writer<'a>> for OneLineFields {
    type Visitor = OneLineVisitor<'a>;

    fn make_visitor(&self, target: Writer<'a>) -> Self::Visitor {
        OneLineVisitor(DefaultFields::new().make_visitor(target))
    }
}

pub(crate) struct OneLineVisitor<'a>(DefaultVisitor<'a>);

impl Visit for OneLineVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.0.record_debug(field, &OneLine(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        // Quoted, and with that escaped, except the message.
        if field.name() == "message" {
            self.record_debug(field, &format_args!("{value}"));
        } else {
            self.record_debug(field, &value);
        }
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        let mut text = value.to_string();
        let mut source = value.source();
        while let Some(error) = source {
            let _ = write!(text, ": {error}");
            source = error.source();
        }
        self.record_debug(field, &format_args!("{text}"));
    }
}

impl VisitOutput<fmt::Result> for OneLineVisitor<'_> {
    fn finish(self) -> fmt::Result {
        self.0.finish()
    }
}

impl VisitFmt for OneLineVisitor<'_> {
    fn writer(&mut self) -> &mut dyn fmt::Write {
        self.0.writer()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_starts_a_line_or_moves_text_is_escaped_and_nothing_else() {
        for (text, one_line) in [
            ("/var/log/a b.log", "/var/log/a b.log"),
            ("é 日本 \"quoted\" \\n", "é 日本 \"quoted\" \\n"),
            ("a\nb\r\n\tc", "a\\nb\\r\\n\\tc"),
            ("\u{1b}[2K\u{7f}\u{85}", "\\u{1b}[2K\\u{7f}\\u{85}"),
            (
                "a\u{2028}b\u{202e}c\u{2066}",
                "a\\u{2028}b\\u{202e}c\\u{2066}",
            ),
            ("\n", "\\n"),
            ("", ""),
        ] {
            assert_eq!(OneLine(text).to_string(), one_line);
            assert_eq!(format!("{:?}", OneLine(format_args!("{text}"))), one_line);
        }
    }
}

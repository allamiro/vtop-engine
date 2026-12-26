//! Redaction for what the exporter writes into span statuses and log lines,
//! and the rate limit on its warnings.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use vtop_surface::TextUrl;

/// A message with its secrets taken out, for a span status or a log line:
///
/// * every URL is cut to `scheme://host[:port]`: the user-info can hold a
///   password, and the path and query string a signature (a presigned S3
///   URL) or a token;
/// * every run of 32 or more hex digits becomes `<hex>`: a MAC, a key or a
///   digest is no use to whoever reads a trace and can be a secret;
/// * every AWS access key id (`AKIA...`, `ASIA...`) becomes `<key-id>`,
///   whatever stands in front of it (`%3DAKIA...` in an encoded query).
pub fn redact(message: &str) -> String {
    // The key ids before the hex runs: a key id starts with a hex digit.
    redact_hex(&redact_key_ids(&redact_urls(message)))
}

fn redact_urls(message: &str) -> String {
    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    while let Some((before, after)) = rest.split_once("://") {
        let url = TextUrl::read(after);
        out.push_str(before);
        out.push_str("://");
        out.push_str(url.host);
        if url.cut_short {
            out.push_str(":<redacted>");
        }
        rest = url.rest;
    }
    out.push_str(rest);
    out
}

fn redact_hex(message: &str) -> String {
    let mut out = String::with_capacity(message.len());
    let mut run = String::new();
    let flush = |run: &mut String, out: &mut String| {
        if run.len() >= 32 {
            out.push_str("<hex>");
        } else {
            out.push_str(run);
        }
        run.clear();
    };
    for c in message.chars() {
        if c.is_ascii_hexdigit() {
            run.push(c);
        } else {
            flush(&mut run, &mut out);
            out.push(c);
        }
    }
    flush(&mut run, &mut out);
    out
}

/// The access key ids alone of what [`redact`] takes out, for a message whose
/// URLs and digests an operator needs.
pub fn redact_key_ids(message: &str) -> String {
    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(c) = rest.chars().next() {
        let mut taken = c.len_utf8();
        if rest.starts_with("AKIA") || rest.starts_with("ASIA") {
            let id = rest
                .bytes()
                .take_while(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                .count();
            if id >= 20 {
                out.push_str("<key-id>");
                rest = &rest[id..];
                continue;
            }
            taken = 4;
        }
        out.push_str(&rest[..taken]);
        rest = &rest[taken..];
    }
    out
}

/// A warning that is logged at most once per interval, carrying the count of
/// what happened since it was last logged.
pub(crate) struct RateLimited {
    interval: Duration,
    last: Mutex<Option<Instant>>,
    since: AtomicU64,
}

impl RateLimited {
    pub(crate) const fn new(interval: Duration) -> Self {
        Self {
            interval,
            last: Mutex::new(None),
            since: AtomicU64::new(0),
        }
    }

    /// Count `n` more; returns the total since the last warning when a warning
    /// is due now (the first one always is), and resets it.
    pub(crate) fn note(&self, n: u64) -> Option<u64> {
        self.since.fetch_add(n, Ordering::Relaxed);
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if last.is_some_and(|at| now.duration_since(at) < self.interval) {
            return None;
        }
        *last = Some(now);
        Some(self.since.swap(0, Ordering::Relaxed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_keep_their_host_only() {
        assert_eq!(
            redact("PUT 'https://AKIA0000000000000000:pw@bucket.s3.example:9000/k/o?X-Amz-Signature=abc' failed"),
            "PUT 'https://bucket.s3.example:9000' failed"
        );
        assert_eq!(
            redact("dispatch failure: http://minio:9000/telemetry/obj.jsonl.gz?versionId=7"),
            "dispatch failure: http://minio:9000"
        );
        assert_eq!(redact("no url here"), "no url here");
    }

    /// A password or a query can hold what usually ends a URL in a message.
    #[test]
    fn a_url_loses_all_of_its_password_and_query() {
        for password in [
            "SEC/RET",
            "SEC?RET",
            "SEC#RET",
            "SEC'RET",
            "SEC\"RET",
            "SEC)RET",
            "SEC<RET",
            "SEC>RET",
            "SEC`RET",
            "SEC RET",
            "SEC@RET",
            "SEC,RET",
            "SEC:RET",
            "SEC',\"RET",
            "9SEC/RET",
            "!!/SECRET",
        ] {
            assert_eq!(
                redact(&format!("GET https://u:{password}@h.example:9000/p failed")),
                "GET https://h.example:9000 failed",
                "{password:?}"
            );
        }
        for (message, expected) in [
            ("https://u:SECRET%40h.example/p", "https://h.example"),
            ("https://proxy/https://u:SECRET@h/p", "https://proxy"),
            ("https://h/p?a=\"b\"&sig=SECRET", "https://h"),
            ("'https://h/p?a='b'&sig=SECRET'", "'https://h'"),
            ("(https://h/p?a=(b)&sig=SECRET)", "(https://h)"),
            ("https://[::1]:9000/p?sig=SECRET", "https://[::1]:9000"),
            // The end of the message is missing.
            ("https://u:SECRET", "https://u:<redacted>"),
            // What stands behind a URL is kept.
            ("https://h:9000: refused", "https://h:9000: refused"),
            (
                r#"{"url":"https://h/p","next":"x"}"#,
                r#"{"url":"https://h","next":"x"}"#,
            ),
            ("<E>https://h/p</E><M>no</M>", "<E>https://h</E><M>no</M>"),
        ] {
            assert_eq!(redact(message), expected, "{message:?}");
        }
    }

    #[test]
    fn a_key_id_is_removed_whatever_stands_before_it() {
        for before in ["", " ", "=", "%3D", "%2F", "x", "9", "\u{e9}"] {
            assert_eq!(
                redact(&format!("{before}AKIAIOSFODNN7EXAMPLE%2F20261114")),
                format!("{before}<key-id>%2F20261114"),
            );
        }
        let digest = "9f86d081884c7d659a2feaa0c55ad015";
        assert_eq!(
            redact(&format!("{digest}AKIAIOSFODNN7EXAMPLE")),
            "<hex><key-id>"
        );
        assert_eq!(
            redact("AKIA and ASIA7 are short"),
            "AKIA and ASIA7 are short"
        );
    }

    /// Characters of two, three and four bytes, one of them a space.
    const WIDE: [char; 8] = [
        '\u{e9}',
        '\u{df}',
        '\u{a0}',
        '\u{201c}',
        '\u{2192}',
        '\u{6f22}',
        '\u{1f600}',
        '\u{10348}',
    ];

    /// Every place a character of more than one byte can take next to what is
    /// cut: in front of it, behind it, and inside a URL.
    #[test]
    fn a_character_of_more_than_one_byte_may_stand_anywhere() {
        let mac = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
        let key = "AKIAIOSFODNN7EXAMPLE";
        for c in WIDE {
            for (message, expected) in [
                // In front of a URL, with and without a scheme.
                (
                    format!("{c}https://u:pw@h.example/p?s=1"),
                    format!("{c}https://h.example"),
                ),
                (
                    format!("at {c}{c}s3://bucket/key"),
                    format!("at {c}{c}s3://bucket"),
                ),
                (format!("{c}://u:pw@h/p"), format!("{c}://h")),
                (
                    format!("https{c}ftp://u:pw@h/p"),
                    format!("https{c}ftp://h"),
                ),
                // Between two URLs, and behind the last one.
                (
                    format!("https://a/1 {c}https://u:pw@b/2 {c}"),
                    format!("https://a {c}https://b {c}"),
                ),
                // Inside one: the user-info, the host, the path.
                (
                    format!("https://u{c}:p{c}w@h.example/p").replace('\u{a0}', "x"),
                    "https://h.example".to_owned(),
                ),
                (
                    format!("https://h.example/{c}?s={c}").replace('\u{a0}', "x"),
                    "https://h.example".to_owned(),
                ),
                // Next to a hex run and to a key id.
                (format!("{c}{mac}{c}"), format!("{c}<hex>{c}")),
                (format!("{c}{key}{c}"), format!("{c}<key-id>{c}")),
                (
                    format!("{mac}{c}{key}{c}https://u:pw@h/p"),
                    format!("<hex>{c}<key-id>{c}https://h"),
                ),
                // Alone.
                (c.to_string(), c.to_string()),
            ] {
                assert_eq!(redact(&message), expected, "{message:?}");
            }
        }
    }

    /// A small generator of its own: the same numbers on every run.
    struct Numbers(u64);

    impl Numbers {
        fn below(&mut self, n: usize) -> usize {
            // xorshift64
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }

        fn pick<T: Copy>(&mut self, of: &[T]) -> T {
            of[self.below(of.len())]
        }
    }

    /// Text put together at random from what is cut and what is kept, with
    /// the answer put together beside it.
    #[test]
    fn random_text_keeps_what_is_kept_and_loses_what_is_cut() {
        let mut numbers = Numbers(0x5eed_0001);
        // None of these belongs to a scheme, a hex run or a key id. A URL
        // ends at the space that follows it.
        let plain = [' ', '\n', '(', '=', ',', '\'', '"', '_', '#', '@', '/'];
        for _ in 0..20_000 {
            let (mut message, mut expected) = (String::new(), String::new());
            for _ in 0..=numbers.below(6) {
                for _ in 0..=numbers.below(3) {
                    let c = if numbers.below(2) == 0 {
                        numbers.pick(&WIDE)
                    } else {
                        numbers.pick(&plain)
                    };
                    message.push(c);
                    expected.push(c);
                }
                let inside = numbers.pick(&['a', '\u{e9}', '\u{6f22}', '\u{1f600}']);
                let (cut, kept) = match numbers.below(4) {
                    0 => (
                        format!("https://user:SECRET{inside}@h.example:9000/{inside}?sig=SECRET "),
                        "https://h.example:9000 ",
                    ),
                    1 => (format!("s3://bucket/{inside}/SECRET "), "s3://bucket "),
                    2 => ("0123456789abcdef".repeat(2 + numbers.below(3)), "<hex>"),
                    _ => ("ASIAIOSFODNN7EXAMPLE".to_owned(), "<key-id>"),
                };
                message.push_str(&cut);
                expected.push_str(kept);
            }
            assert_eq!(redact(&message), expected, "{message:?}");
        }
    }

    /// Any text at all: whatever stands next to whatever, there is an answer,
    /// and it holds no hex run.
    #[test]
    fn random_characters_are_always_answered() {
        let mut numbers = Numbers(0x5eed_0002);
        let pieces = [
            "://",
            "https",
            "s3",
            "+",
            "-",
            ".",
            "@",
            "/",
            "?",
            "#",
            ":",
            " ",
            "'",
            ")",
            "AKIA",
            "ASIA",
            "A",
            "7",
            "f",
            "0123456789abcdef",
            "\u{0}",
            "\u{7f}",
            "\u{80}",
            "\u{7ff}",
            "\u{800}",
            "\u{ffff}",
            "\u{10000}",
            "\u{10ffff}",
            "\u{301}",
            "\u{2003}",
        ];
        for _ in 0..50_000 {
            let mut message = String::new();
            for _ in 0..numbers.below(24) {
                message.push_str(numbers.pick(&pieces));
                if numbers.below(4) == 0 {
                    let any = numbers.below(0x11_0000) as u32;
                    message.push(char::from_u32(any).unwrap_or('\u{fffd}'));
                }
            }
            let redacted = redact(&message);
            let longest = redacted
                .split(|c: char| !c.is_ascii_hexdigit())
                .map(str::len)
                .max()
                .unwrap_or(0);
            assert!(longest < 32, "{message:?} became {redacted:?}");
        }
    }

    #[test]
    fn digests_macs_and_key_ids_are_removed() {
        let mac = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
        assert_eq!(
            redact(&format!("manifest MAC mismatch: expected {mac}, got {mac}")),
            "manifest MAC mismatch: expected <hex>, got <hex>"
        );
        assert_eq!(
            redact("credentials for AKIAIOSFODNN7EXAMPLE rejected"),
            "credentials for <key-id> rejected"
        );
        assert_eq!(
            redact("batch b0-47 ok"),
            "batch b0-47 ok",
            "short hex is kept"
        );
    }

    #[test]
    fn a_rate_limited_warning_carries_the_count_since_the_last_one() {
        let limit = RateLimited::new(Duration::from_secs(60));
        assert_eq!(limit.note(3), Some(3), "the first warning is due at once");
        assert_eq!(limit.note(2), None);
        assert_eq!(limit.note(5), None);
        let fast = RateLimited::new(Duration::ZERO);
        assert_eq!(fast.note(1), Some(1));
        assert_eq!(fast.note(4), Some(4));
    }
}

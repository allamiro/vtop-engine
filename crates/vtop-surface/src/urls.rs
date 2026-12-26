//! Where a URL inside a message ends, and which part of it is its host.
//!
//! An error message quotes URLs as they were written, also where a character
//! of the password had to be percent-encoded and is not. Every function that
//! takes the secrets out of a message reads its URLs here, so they agree on
//! what a URL is.

/// What can close the text around a URL: `'https://h'`, `(https://h)`.
const CLOSERS: [char; 8] = ['\'', '"', '`', '<', '>', ')', ']', '}'];

/// A URL found in a message, without its user info.
#[derive(Debug, PartialEq, Eq)]
pub struct TextUrl<'a> {
    /// The host and its port. Where [`TextUrl::cut_short`] is set, only what
    /// stands before the first `:`.
    pub host: &'a str,
    /// The text behind `name:` is no port, and no `@` follows it: the end of
    /// a password may be missing (a shortened message). It is not in `host`.
    pub cut_short: bool,
    /// The path up to the query. `None` where it holds another URL, which can
    /// have user info of its own.
    pub path: Option<&'a str>,
    /// Whether a query or a fragment followed.
    pub has_query: bool,
    /// The message behind the URL.
    pub rest: &'a str,
}

impl<'a> TextUrl<'a> {
    /// Read the URL whose `://` stands directly before `after`.
    ///
    /// The user info ends at the last `@` of the authority. Where the
    /// authority holds none and is no `host:port` either, a character of the
    /// password ended it too early, and the user info ends at the next `@` of
    /// the line. That is a guess: a password with an `@`, a `/`, a space or a
    /// quote has to be percent-encoded in a URL.
    pub fn read(after: &'a str) -> Self {
        let (url, rest) = after.split_at(url_len(after));
        let authority = authority_of(url);
        let encoded = authority.rfind("%40");
        if let Some(at) = authority.rfind('@') {
            return Self::behind(&url[at + 1..], rest);
        }
        if encoded.is_none() && is_host(url) {
            return Self::behind(url, rest);
        }
        let near = after.split("://").next().unwrap_or_default();
        let near = near.split(['\n', '\r']).next().unwrap_or_default();
        if let Some(at) = near.find('@') {
            let after = &after[at + 1..];
            let (url, rest) = after.split_at(url_len(after));
            let host = authority_of(url).rfind('@').map_or(0, |at| at + 1);
            return Self::behind(&url[host..], rest);
        }
        if let Some(at) = encoded {
            return Self::behind(&url[at + 3..], rest);
        }
        Self {
            host: authority.split(':').next().unwrap_or_default(),
            cut_short: true,
            path: Some(""),
            has_query: false,
            rest,
        }
    }

    /// The parts of a URL whose user info is gone already.
    fn behind(url: &'a str, rest: &'a str) -> Self {
        let host = authority_of(url);
        let query = url.find(['?', '#']);
        let address = &url[..query.unwrap_or(url.len())];
        Self {
            host,
            cut_short: false,
            path: (!address.contains("://")).then(|| &address[host.len()..]),
            has_query: query.is_some(),
            rest,
        }
    }
}

fn authority_of(url: &str) -> &str {
    url.split(['/', '?', '#']).next().unwrap_or_default()
}

/// Whether the authority of `url` reads as `host`, `host:port`, `[v6]:port` or
/// a list of them. Where the URL ends with it, the punctuation of the message
/// may follow: `https://h:9000: refused`.
fn is_host(url: &str) -> bool {
    let mut authority = authority_of(url);
    if authority.len() == url.len() {
        authority = authority.trim_end_matches(|c: char| !c.is_alphanumeric() && c != ']');
    }
    authority.split(',').all(|host| {
        let port = match host.strip_prefix('[').and_then(|h| h.split_once(']')) {
            Some((_, port)) => port.strip_prefix(':').unwrap_or(port),
            None => host.split_once(':').map_or("", |(_, port)| port),
        };
        port.len() <= 5 && port.bytes().all(|b| b.is_ascii_digit())
    })
}

/// The length of the URL at the start of `text`. It ends at a space, or at a
/// character that closes the text around it. Such a character is part of the
/// URL where it closes a bracket the URL opened, and where the URL goes on
/// behind it: with a letter, or with a sign of a query or of user info
/// before the next closer.
fn url_len(text: &str) -> usize {
    let mut open = 0_usize;
    let mut at = 0;
    while let Some(c) = text[at..].chars().next() {
        if c.is_whitespace() {
            return at;
        }
        if matches!(c, '(' | '[' | '{') {
            open += 1;
        } else if open > 0 && matches!(c, ')' | ']' | '}') {
            open -= 1;
        } else if CLOSERS.contains(&c) {
            let behind = text[at..].trim_start_matches(CLOSERS);
            if !goes_on(behind) {
                return at;
            }
            at = text.len() - behind.len();
            continue;
        }
        at += c.len_utf8();
    }
    text.len()
}

fn goes_on(behind: &str) -> bool {
    let next = behind
        .split(|c: char| c.is_whitespace() || CLOSERS.contains(&c))
        .next()
        .unwrap_or_default();
    next.starts_with(char::is_alphanumeric) || next.contains(['=', '&', '@'])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_url_ends_where_the_text_around_it_goes_on() {
        for (after, url) in [
            ("h/p failed", "h/p"),
            ("h/p' failed", "h/p"),
            ("h/p\",\"next\":\"x\"}", "h/p"),
            ("h/p</Endpoint><Message>no</Message>", "h/p"),
            ("h/p) (b", "h/p"),
            ("h/p_(1)) failed", "h/p_(1)"),
            ("[::1]:9000/b/k: refused", "[::1]:9000/b/k:"),
            ("h/p?a='b'&s=S' failed", "h/p?a='b'&s=S"),
            ("h/p?s=a\"b\" failed", "h/p?s=a\"b"),
            ("", ""),
        ] {
            assert_eq!(&after[..url_len(after)], url, "{after:?}");
        }
    }

    #[test]
    fn a_host_is_told_from_user_info() {
        for url in [
            "",
            "h",
            "h/p",
            "h:",
            "h:9000",
            "h:9000:",
            "h:9000/p",
            "h:9000?q",
            "[::1]",
            "[::1]:9000/p",
            "h1:1,h2:2/p",
        ] {
            assert!(is_host(url), "{url:?}");
        }
        for url in ["u:pw", "u:9a", "u:123456", "u:!/x", "u:12!/x", "[u:pw"] {
            assert!(!is_host(url), "{url:?}");
        }
    }
}

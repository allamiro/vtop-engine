//! Fuzz what takes the secrets out of a message: `vtop_observe::otel::redact`
//! (span statuses and log lines), `vtop_observe::audit::redact` (every value
//! of an audit record) and `vtop_upload::multipart::redact_urls` (upload and
//! scrub errors). They read text from outside: an error quotes a key, a path
//! or a store's answer. The contract is that none panics on any text, and
//! that the marks at both ends of a URL's password, and its signature, are
//! gone whatever stands between and around them.
#![no_main]

use libfuzzer_sys::fuzz_target;
use vtop_observe::{audit, otel};
use vtop_upload::multipart::redact_urls;

/// The ends of the password, and the signature.
const MARK: &str = "Zq7sekrit";
const KEY_ID: &str = "AKIAIOSFODNN7EXAMPLE";

fuzz_target!(|data: &[u8]| {
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    otel::redact(text);
    audit::redact(text);
    redact_urls(text);
    if text.contains(MARK) {
        return;
    }

    // Not in the password here: an `@` and a line break end the user info, and
    // a `://` starts another URL.
    let password = format!("{MARK}{}{MARK}", text.replace(['@', '\n', '\r'], ""));
    if password.contains("://") {
        return;
    }
    let message = format!(
        "{text}\nGET https://user:{password}@h.example/p?a={KEY_ID}&sig={MARK} {text}{KEY_ID}"
    );
    for redacted in [otel::redact(&message), audit::redact(&message)] {
        assert!(!redacted.contains(MARK), "{message:?} became {redacted:?}");
        assert!(
            !redacted.contains(KEY_ID),
            "{message:?} became {redacted:?}"
        );
    }
    let redacted = redact_urls(&message);
    assert!(!redacted.contains(MARK), "{message:?} became {redacted:?}");
});

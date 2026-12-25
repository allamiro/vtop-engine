//! For the tests that capture the log lines of their own thread.

/// Call this before a test sets a subscriber for its thread.
///
/// Whether anybody wants a log line is decided once for the process, by the
/// first thread that reaches it. With a single subscriber registered, `tracing`
/// asks only that thread's own, and a thread of another test has none: the line
/// was then off for good, and the test that captures it got nothing. With this
/// global default every thread has one, and it never says "never". It wants no
/// line itself.
pub(crate) fn keep_every_line_capturable() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        tracing::subscriber::set_global_default(Undecided)
            .expect("no test of this crate sets a global default");
    });
}

struct Undecided;

impl tracing::Subscriber for Undecided {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        false
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

//! `TCP_NODELAY` on every Kafka connection: a small write is sent at once
//! instead of waiting for the other side to acknowledge the one before.
//! `vtop_meta::transport::no_delay`, in this crate's logging: the gateway
//! also builds without the cluster crates.

use std::sync::atomic::{AtomicU64, Ordering};

static FAILED: AtomicU64 = AtomicU64::new(0);

/// Take the result of `set_nodelay`. A stream without the option works, only
/// slower, so a failure is a warning, thinned out as they pile up (a client
/// that hangs up before it is served can cause it), and never an error.
pub(crate) fn no_delay(connection: &str, set: std::io::Result<()>) {
    if let Err(error) = set {
        let failed = FAILED.fetch_add(1, Ordering::Relaxed) + 1;
        if failed.is_power_of_two() {
            tracing::warn!(
                connection,
                %error,
                failed,
                "could not set TCP_NODELAY on a kafka connection; it is used without, and a \
                 small message on it can wait 40 ms"
            );
        }
    }
}

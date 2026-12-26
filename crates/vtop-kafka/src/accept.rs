//! Accepting connections, and trying a failed `accept` again.
//!
//! `accept` can fail for reasons that say nothing about the listener. It goes
//! on after a pause, because a failure that persists would otherwise be tried
//! again at full speed.
//!
//! As in `vtop_broker` and `vtop_meta`, in this crate's logging: the gateway
//! also builds without the cluster crates.

use std::future::Future;
use std::time::Duration;

/// How long to wait after a failed `accept` before trying again.
pub(crate) const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(500);

/// Await `accept` until it succeeds, pausing `delay` after each failure and
/// logging one line for it, which names `plane`.
pub(crate) async fn accept_retrying<F, Fut, T>(plane: &str, delay: Duration, mut accept: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = std::io::Result<T>>,
{
    loop {
        match accept().await {
            Ok(accepted) => return accepted,
            Err(error) => {
                tracing::warn!(%error, "{plane} accept failed; retrying");
                tokio::time::sleep(delay).await;
            }
        }
    }
}

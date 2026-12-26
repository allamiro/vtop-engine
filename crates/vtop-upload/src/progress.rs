//! A read of the store that is watched: whether any byte of it still comes.
//!
//! An object is read whole to be checked, and a large one takes as long as it
//! takes. What tells a slow store from one that hangs is the time since the last
//! byte. The readers of the backends that see the bytes of an object as they
//! arrive note them here ([`Noted`]), and whoever waits looks at that
//! ([`unless_idle`]). See [`crate::UploadBackend::shows_progress`].

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, ReadBuf};
use tokio::time::Instant;

/// When something last came.
type Last = Arc<Mutex<Instant>>;

tokio::task_local! {
    static LAST: Last;
}

fn locked(last: &Mutex<Instant>) -> std::sync::MutexGuard<'_, Instant> {
    // An instant is whole whatever became of who held the lock.
    last.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A reader whose bytes count as progress of the [`unless_idle`] around it.
pub(crate) struct Noted<R>(pub(crate) R);

impl<R: AsyncRead + Unpin> AsyncRead for Noted<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let read = Pin::new(&mut self.get_mut().0).poll_read(cx, buf);
        if buf.filled().len() > before {
            // Outside of a watch there is nobody to tell.
            let _ = LAST.try_with(|last| *locked(last) = Instant::now());
        }
        read
    }
}

/// What `question` comes to, or `None` once nothing has come for `idle`: no
/// byte of an object, and no answer. `question` is dropped then. Only what is
/// polled as a part of `question` counts, not a task it spawns.
pub async fn unless_idle<F: Future>(idle: Duration, question: F) -> Option<F::Output> {
    let last: Last = Arc::new(Mutex::new(Instant::now()));
    let watched = LAST.scope(Arc::clone(&last), question);
    tokio::pin!(watched);
    loop {
        let until = *locked(&last) + idle;
        tokio::select! {
            biased;
            answer = &mut watched => return Some(answer),
            () = tokio::time::sleep_until(until) => {}
        }
        if *locked(&last) + idle <= Instant::now() {
            return None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const IDLE: Duration = Duration::from_secs(30);

    /// Ten bytes, one each `every`, and then nothing more, without an end.
    fn dripping(every: Duration) -> impl AsyncRead + Unpin {
        let (mut tx, rx) = tokio::io::duplex(1);
        tokio::spawn(async move {
            for _ in 0..10 {
                tokio::time::sleep(every).await;
                tx.write_all(b"x").await.unwrap();
            }
            std::future::pending::<()>().await;
        });
        rx
    }

    async fn read(count: usize, mut from: impl AsyncRead + Unpin) -> usize {
        let mut bytes = vec![0; count];
        from.read_exact(&mut bytes).await.unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_read_is_waited_for_and_one_that_stands_still_is_not() {
        let slow = Duration::from_secs(29);
        let began = Instant::now();
        let all = unless_idle(IDLE, read(10, Noted(dripping(slow)))).await;
        assert_eq!(all, Some(10));
        assert!(began.elapsed() >= slow * 10, "longer than the limit");

        // The last byte does not come.
        let began = Instant::now();
        let some = unless_idle(IDLE, read(11, Noted(dripping(slow)))).await;
        assert_eq!(some, None);
        let waited = began.elapsed();
        assert!(waited >= slow * 10 + IDLE, "{waited:?}");
        assert!(waited < slow * 10 + IDLE * 2, "{waited:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_question_without_a_byte_ends_at_the_limit() {
        let began = Instant::now();
        assert!(unless_idle(IDLE, std::future::pending::<()>())
            .await
            .is_none());
        assert!(began.elapsed() < IDLE + Duration::from_secs(1));
        // Bytes that nobody notes are none.
        let quiet = unless_idle(IDLE, read(10, dripping(Duration::from_secs(29)))).await;
        assert_eq!(quiet, None);
        // An answer in time is one, with no bytes at all.
        let late = tokio::time::sleep(IDLE - Duration::from_secs(1));
        assert!(unless_idle(IDLE, late).await.is_some());
        // Outside of a watch a noted reader is a reader.
        assert_eq!(read(1, Noted(dripping(IDLE))).await, 1);
    }
}

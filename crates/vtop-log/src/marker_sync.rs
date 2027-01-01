//! A thread that syncs the commit marker's temporary file while the segment is
//! synced (#596).
//!
//! A commit syncs the segment, then the temporary file of the new marker, gives
//! that file the marker's name, and syncs the directory. The name is what makes
//! records count after a restart, so it must wait for both files. The two syncs
//! need not wait for each other: nobody reads the temporary file, and an open
//! removes one that a crash left behind. So one of them can run here.
//!
//! The thread has no queue. A commit hands it one file and does not go on until
//! the answer for that file is back. A commit that cannot wait, because its own
//! sync panicked, takes the thread down with it: the next commit must never
//! read the answer meant for the last one.

use crate::env::StorageFile;
use std::io;
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;

type File = Box<dyn StorageFile>;

/// The one of a range, which each of its tails uses in turn.
pub(crate) type SharedMarkerSync = Option<Arc<MarkerSync>>;

/// What a log that commits this way holds: at most one thread, started by the
/// first commit of new records, and ended and joined when the log is dropped.
#[derive(Default)]
pub(crate) struct MarkerSync(Mutex<State>);

#[derive(Default)]
enum State {
    /// A log that only follows, reads or waits costs no thread.
    #[default]
    NotStarted,
    Idle(SyncThread),
    /// A commit has the thread, or it is gone for good. Either way the next
    /// commit does one sync after the other.
    Away,
}

impl MarkerSync {
    /// The thread, for one commit. `None` if that commit has to sync one file
    /// after the other.
    pub(crate) fn take(&self, new_records: bool) -> Option<SyncThread> {
        let mut state = self.lock();
        if matches!(*state, State::NotStarted) && !new_records {
            return None;
        }
        match std::mem::replace(&mut *state, State::Away) {
            State::Idle(thread) => Some(thread),
            State::Away => None,
            State::NotStarted => SyncThread::start()
                .inspect_err(|problem| {
                    crate::stderr_line!(
                        "the thread that syncs commit markers could not start: {problem}. \
                         Nothing is at risk: this log syncs one file after the other until it is \
                         opened again, and each append takes one disk sync longer"
                    );
                })
                .ok(),
        }
    }

    /// Give back a thread that answered and can answer again.
    pub(crate) fn give_back(&self, thread: SyncThread) {
        *self.lock() = State::Idle(thread);
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

pub(crate) struct SyncThread {
    /// `None` only while it is dropped.
    files: Option<SyncSender<File>>,
    answers: Receiver<io::Result<()>>,
    thread: Option<JoinHandle<()>>,
}

impl SyncThread {
    fn start() -> io::Result<Self> {
        // One place each, so that neither side waits for the other to be there.
        let (files, to_sync) = sync_channel::<File>(1);
        let (answer, answers) = sync_channel(1);
        let thread = std::thread::Builder::new()
            .name("commit-marker".to_owned())
            .spawn(move || {
                for mut file in to_sync {
                    let synced = file.sync_data();
                    drop(file);
                    if answer.send(synced).is_err() {
                        return;
                    }
                }
            })?;
        Ok(Self {
            files: Some(files),
            answers,
            thread: Some(thread),
        })
    }

    /// Sync `marker` on the thread and run `records` here, and return when both
    /// are done: what became of the records, and of the marker.
    pub(crate) fn sync_both(
        &mut self,
        marker: File,
        records: impl FnOnce() -> io::Result<()>,
    ) -> (io::Result<()>, Result<io::Result<()>, ThreadEnded>) {
        let sent = match &self.files {
            Some(files) => files.send(marker).is_ok(),
            None => false,
        };
        let records = records();
        let marker = match sent {
            true => self.answers.recv().map_err(|_| ThreadEnded),
            false => Err(ThreadEnded),
        };
        (records, marker)
    }
}

/// The thread ended without an answer. Its sync panicked.
#[derive(Debug)]
pub(crate) struct ThreadEnded;

impl From<ThreadEnded> for io::Error {
    fn from(_: ThreadEnded) -> Self {
        io::Error::other("the thread that syncs commit markers ended before it answered")
    }
}

impl Drop for SyncThread {
    /// Wait for a sync that is under way: whoever opens the log next must not
    /// meet a thread of the last one.
    fn drop(&mut self) {
        drop(self.files.take());
        if let Some(thread) = self.thread.take() {
            // A panic in there was already reported by the commit that saw it.
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    /// Says that its thread has ended, some time after that began to end.
    struct SaysSo(Arc<AtomicBool>);

    impl Drop for SaysSo {
        fn drop(&mut self) {
            std::thread::sleep(Duration::from_millis(300));
            self.0.store(true, Ordering::SeqCst);
        }
    }

    thread_local! {
        static AT_THE_END: RefCell<Option<SaysSo>> = const { RefCell::new(None) };
    }

    struct Marker(Arc<AtomicBool>);

    impl Read for Marker {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Ok(0)
        }
    }
    impl Write for Marker {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    impl Seek for Marker {
        fn seek(&mut self, _: SeekFrom) -> io::Result<u64> {
            Ok(0)
        }
    }
    impl StorageFile for Marker {
        fn sync_data(&mut self) -> io::Result<()> {
            AT_THE_END.with(|end| *end.borrow_mut() = Some(SaysSo(Arc::clone(&self.0))));
            Ok(())
        }
        fn set_len(&mut self, _: u64) -> io::Result<()> {
            Ok(())
        }
        fn len(&self) -> io::Result<u64> {
            Ok(0)
        }
    }

    #[test]
    fn the_thread_has_ended_when_the_log_is_dropped() {
        let ended = Arc::new(AtomicBool::new(false));
        let log = MarkerSync::default();
        let mut thread = log.take(true).expect("it starts");
        let (records, marker) = thread.sync_both(Box::new(Marker(Arc::clone(&ended))), || Ok(()));
        records.unwrap();
        marker.unwrap().unwrap();
        log.give_back(thread);
        assert!(
            !ended.load(Ordering::SeqCst),
            "it waits for the next commit"
        );
        drop(log);
        assert!(
            ended.load(Ordering::SeqCst),
            "the log is gone and its thread still runs"
        );
    }

    #[test]
    fn no_thread_before_there_are_records_to_commit() {
        let log = MarkerSync::default();
        assert!(log.take(false).is_none());
        let thread = log.take(true).expect("it starts");
        assert!(log.take(true).is_none(), "one commit at a time has it");
        log.give_back(thread);
        assert!(log.take(false).is_some());
    }
}

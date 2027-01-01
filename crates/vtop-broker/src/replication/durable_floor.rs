//! The follower's durable floor: who writes it, and when (#240, #596).
//!
//! [`crate::committed_floor`] is the file. This is the one place in a follower
//! that writes it, always with the mark the follower has now, read under the
//! file's lock.
//!
//! # What an acknowledgement promises about the floor
//!
//! When a follower answers an append it wrote, the floor on its disk is no
//! lower than the mark it had when that append began: [`DurableFloor::persist`]
//! runs after the log's own syncs and before the answer, and a mark and an
//! append exclude each other. That held from the start and it holds unchanged,
//! and so does its one exception: a file that cannot be written holds up no
//! append ([`Shared::save_mark`]).
//!
//! # Why a thread writes it too
//!
//! It used to be written only there, so its sync came after the three of the
//! log, and every acknowledgement waited for four in a row. The value is known
//! much earlier: a leader sends the mark before the next append. So a thread
//! writes the floor as soon as the mark has moved, while the append's own syncs
//! run, and `persist` normally finds nothing left to do. If it comes while the
//! thread writes, it waits for that write; if the thread has not begun, it
//! writes the floor itself, as before. Nothing depends on the thread: without
//! it, or if it ended, all is as it was.
//!
//! It also closes a gap. A mark that no append followed was stored only when
//! the node stopped in order, so a follower of a quiet range that was killed
//! had forgotten the last one.
//!
//! The thread has one flag and no queue. It writes the mark of the moment, so
//! marks that arrive while it writes cost one more write together.

use super::ClusterCommittedOffset;
use crate::committed_floor::CommittedFloorFile;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

pub(super) struct DurableFloor {
    shared: Arc<Shared>,
}

struct Shared {
    /// The mark of the follower. It is never above what the follower's log has
    /// on disk, and only ever moves up, so neither is any floor written here.
    mark: ClusterCommittedOffset,
    /// `None` for a harness that never attaches one, which leaves the guard at
    /// zero after a restart, and once a write has failed.
    ///
    /// Lock order: this, then `early`.
    file: Mutex<Option<CommittedFloorFile>>,
    /// Whether a nonzero floor is on disk, or there is no file to write: then
    /// [`DurableFloor::arm`] is one atomic load.
    armed: AtomicBool,
    early: Mutex<Early>,
    wake: Condvar,
}

/// What the thread is told.
#[derive(Default)]
struct Early {
    running: bool,
    /// The mark has moved since the thread last looked.
    moved: bool,
    stopped: bool,
}

impl DurableFloor {
    pub(super) fn new(mark: ClusterCommittedOffset) -> Self {
        Self {
            shared: Arc::new(Shared {
                mark,
                file: Mutex::new(None),
                armed: AtomicBool::new(false),
                early: Mutex::new(Early::default()),
                wake: Condvar::new(),
            }),
        }
    }

    pub(super) fn attach(&self, file: CommittedFloorFile) {
        // A file that has a floor is armed: the guard it seeds works from the
        // first fence. The file goes in before the flag, so that an `arm` that
        // comes between the two sees it.
        let armed = file.floor() != 0;
        *self.shared.lock_file() = Some(file);
        self.shared.armed.store(armed, Ordering::Release);
    }

    /// Give the file up: a mark that still comes is not stored here.
    pub(super) fn detach(&self) {
        *self.shared.lock_file() = None;
        self.shared.armed.store(true, Ordering::Release);
    }

    /// Start the thread. Once per follower; a second call does nothing.
    pub(super) fn write_early(&self) -> std::io::Result<()> {
        let mut early = self.shared.lock_early();
        if early.running || early.stopped {
            return Ok(());
        }
        let shared = Arc::clone(&self.shared);
        std::thread::Builder::new()
            .name("committed-floor".to_owned())
            .spawn(move || shared.write_when_it_moves())?;
        early.running = true;
        Ok(())
    }

    /// Tell the thread that the mark has moved. No I/O and no wait for any, so
    /// the loop that reads a leader's frames can call it.
    pub(super) fn mark_moved(&self) {
        let mut early = self.shared.lock_early();
        if early.running {
            early.moved = true;
            self.shared.wake.notify_one();
        }
    }

    /// Return once the mark is on disk, or the file has given up. Called after
    /// the syncs of an append and before its answer, and when the node stops.
    /// Never with the follower's state locked: whoever needs that would wait
    /// for this sync too.
    pub(super) fn persist(&self) {
        self.shared.save_mark(&mut self.shared.lock_file());
    }

    /// Make the FIRST mark durable before the frame that brought it is done
    /// (#240). Without any floor a restart has nothing to refuse a cut with;
    /// every later mark only raises one that is there, and is left to the
    /// thread and the next append.
    pub(super) fn arm(&self) {
        if self.shared.armed.load(Ordering::Acquire) {
            return;
        }
        // Blocking, not `try_lock`: whoever holds the lock may have read the
        // mark before it moved, and this would be the only chance to store it
        // on a range that now goes quiet. It ends with the first floor.
        self.persist();
    }

    /// Return once the thread writes no more, now or later. Another owner opens
    /// the file next, and two would write over each other's frames.
    pub(super) fn stop_writing_early(&self) {
        self.shared.tell_to_stop();
        // It looks at the flag again with this lock held, before it writes. So
        // whoever gets the lock after the flag is set finds the write done, or
        // never begun.
        drop(self.shared.lock_file());
    }
}

impl Drop for DurableFloor {
    /// Only tells the thread. To wait here would hold up the end of a process
    /// whose disk hangs.
    fn drop(&mut self) {
        self.shared.tell_to_stop();
    }
}

impl Shared {
    fn lock_file(&self) -> MutexGuard<'_, Option<CommittedFloorFile>> {
        self.file
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn lock_early(&self) -> MutexGuard<'_, Early> {
        self.early
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn tell_to_stop(&self) {
        self.lock_early().stopped = true;
        self.wake.notify_one();
    }

    fn write_when_it_moves(&self) {
        loop {
            {
                let mut early = self.lock_early();
                while !early.moved && !early.stopped {
                    early = self
                        .wake
                        .wait(early)
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                }
                early.moved = false;
            }
            let mut file = self.lock_file();
            if self.lock_early().stopped {
                return;
            }
            self.save_mark(&mut file);
        }
    }

    /// Write the mark, unless it is there already.
    ///
    /// It is read with the file locked. Read before, it could be older than what
    /// another caller stored meanwhile, and the file refuses to go back: that
    /// would be taken for a failed write and end the storing for good.
    ///
    /// A failed write is reported once and ends it until the next open. The
    /// floor is protection. To refuse the append over it would turn a damaged
    /// side file into an outage.
    fn save_mark(&self, file: &mut Option<CommittedFloorFile>) {
        let floor = self.mark.get();
        if let Some(Err(problem)) = file.as_mut().map(|file| file.save(floor)) {
            vtop_log::stderr_line!(
                "committed-floor persist failed; the in-memory guard keeps serving and the \
                 durable floor stops advancing until the next open: {problem}"
            );
            *file = None;
        }
        // A save of zero settles nothing: there is still no floor to recover.
        if floor != 0 || file.is_none() {
            self.armed.store(true, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    const LONG: Duration = Duration::from_secs(20);

    fn becomes(what: &str, this: impl Fn() -> bool) {
        let began = Instant::now();
        while !this() {
            assert!(began.elapsed() < LONG, "not within {LONG:?}: {what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// The thread has seen that the mark moved, and the stop comes before it has
    /// the file. Whoever stopped it then opens the file, so it must not write.
    #[test]
    fn a_write_that_had_not_begun_at_the_stop_is_never_made() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("committed-floor");
        let mark = ClusterCommittedOffset::new(0);
        let floor = DurableFloor::new(mark.clone());
        floor.attach(CommittedFloorFile::open(&path).unwrap());
        mark.advance_to(3);
        floor.arm();
        floor.write_early().unwrap();

        let file = floor.shared.lock_file();
        mark.advance_to(5);
        floor.mark_moved();
        becomes("the thread takes the word", || {
            !floor.shared.lock_early().moved
        });
        floor.shared.tell_to_stop();
        drop(file);
        becomes("the thread ends", || Arc::strong_count(&floor.shared) == 1);
        assert_eq!(CommittedFloorFile::open(&path).unwrap().floor(), 3);
    }

    /// A process replaces its follower at every change of role.
    #[test]
    fn the_thread_ends_with_its_follower() {
        let floor = DurableFloor::new(ClusterCommittedOffset::new(0));
        floor.write_early().unwrap();
        floor.write_early().unwrap();
        assert_eq!(Arc::strong_count(&floor.shared), 2, "one thread");
        let shared = Arc::downgrade(&floor.shared);
        drop(floor);
        becomes("the thread ends", || shared.strong_count() == 0);
    }
}

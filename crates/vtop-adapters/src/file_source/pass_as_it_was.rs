//! The read pass as it was before #736 made it keep only what must wait, for
//! `pass_tests` to compare the pass with. It held a job, an outcome and a path
//! for every file until the last read had ended. Its text is unchanged but for
//! what `Seen` counts, the files read on after a rename (`follow`), the delay a
//! test gives a read, a deleted file's outcome, which has no variant of its own
//! any more, and the shape of what the patterns match. It knows no path that
//! could not be looked up.

use super::pass_tests::Seen;
use super::*;

/// One file's outcome in a pass: its place in the list, its turn, path and
/// start, what came of it, and the rest of what [`FileSource::run_job`] gives.
type PassRead = (
    usize,
    usize,
    String,
    u64,
    PassOutcome,
    Vec<u64>,
    bool,
    Option<Waiting>,
);

impl FileSource {
    pub(super) async fn pass_as_it_was(
        &mut self,
        sources: &[DiscoveredSource],
        max_records: usize,
        max_bytes: usize,
        seen: &mut Seen,
    ) -> Result<AdapterReadReport, VtopError> {
        use futures::StreamExt;
        let started = std::time::Instant::now();

        let whole_file = self.whole_file;
        // STAT BEFORE READ (#100), decided INSIDE the bounded pipeline
        // (#412). The signal is unchanged — a directory of rotated logs is
        // mostly cold, and a stat costs a fraction of an open-seek-read —
        // but the stats used to run as a sequential synchronous pre-pass on
        // the executor thread, so a large directory on a slow or network
        // filesystem serialized every stat before the first read dispatched,
        // while the reads they gated went through tokio::fs. Only the cursor
        // snapshot is taken up front; each job stats and decides for itself
        // under the same bounded concurrency as the read it gates.
        // Fully archived files that have stayed unwritten for the quiet period
        // go first (#619): nothing in them is left to read, and reading one
        // would only recreate the cursor its delete dropped.
        //
        // The deletes are blocking I/O (open, read, rename, unlink), so they
        // run on the blocking pool under the same bound as the reads, never
        // inline on the executor one after another (review of #631): a
        // directory whose quiet periods run out together would otherwise
        // serialize them all ahead of every read, the pre-pass #412 removed.
        // Only the decision of which are due, and the cursor updates after,
        // run here.
        // Expired rotated descriptors are closed first: one still open on a
        // file would make its delete's lease fail.
        self.expire_rotated();
        self.follow_departures().await;
        let mut due: Vec<(usize, DeleteJob)> = sources
            .iter()
            .enumerate()
            .filter_map(|(i, s)| self.due_delete(&s.source_name).map(|job| (i, job)))
            .collect();
        Self::lend_once(&mut due);
        let attempts: Vec<(usize, DeleteAttempt)> = futures::stream::iter(
            due.into_iter()
                .map(|(i, job)| async move { (i, job.run_blocking().await) }),
        )
        .buffer_unordered(FILE_READ_CONCURRENCY)
        .collect()
        .await;
        // A set, so the filter below stays linear however many go at once.
        let mut deleted = std::collections::HashSet::new();
        for (i, attempt) in attempts {
            if self.settle_delete(&sources[i].source_name, attempt) {
                deleted.insert(i);
            }
        }
        self.reached_cut.clear();
        self.holders = None;
        let mut jobs: Vec<(usize, ReadJob)> = sources
            .iter()
            .enumerate()
            .filter(|(i, _)| !deleted.contains(i))
            .map(|(i, s)| (i, self.read_job(&s.source_name)))
            .collect();
        // A bounded pass (#736) starts where the last one stopped, so every
        // file with something new gets its turn however many there are. The
        // outcomes are put back in source order below, so only the order the
        // reads are started in (and so which take the bound) changes.
        let limit = self.pass_limit.take();
        let continuing = std::mem::take(&mut self.pass_continuing);
        // Where the last bounded pass stopped; when that file is gone, the
        // first one whose name sorts after it (review of #1046, N2), so the
        // pass does not fall back to the top of the list.
        let resume_at = self.pass_resume.take().and_then(|resume| {
            jobs.iter()
                .position(|(i, _)| sources[*i].source_name == resume)
                .or_else(|| {
                    jobs.iter()
                        .position(|(i, _)| sources[*i].source_name > resume)
                })
        });
        if let Some(at) = resume_at {
            jobs.rotate_left(at);
        }
        let budget = limit.map(PassBudget::new);
        let budget = budget.as_ref();
        let places = self.room_to_keep(jobs.iter().map(|(_, job)| job.path.as_str()));
        let places = &places;
        let keep = Some(places);

        let results: Vec<PassRead> =
            futures::stream::iter(jobs.into_iter().enumerate().map(|(order, (i, job))| {
                // Every job of a bounded pass has a turn, in start order. A
                // file whose buffer the engine already counts takes no file
                // of the bound, only bytes (Codex review of #1046): unbounded,
                // a pass over a wide live tree could read `max_bytes` into
                // every buffer at once.
                let turn = budget.map(|budget| Turn {
                    budget,
                    order,
                    passed: false,
                    file: !continuing.contains(&job.path),
                });
                let delay = self.read_delay.as_ref().map(|delay| delay(&job.path));
                async move {
                    let (path, start) = (job.path.clone(), job.start);
                    let (outcome, drained, admitted, found) =
                        Self::run_job(job, max_records, max_bytes, whole_file, turn, keep).await;
                    places.read(&path);
                    if let Some(delay) = delay {
                        tokio::time::sleep(delay).await;
                    }
                    (i, order, path, start, outcome, drained, admitted, found)
                }
            }))
            .buffer_unordered(FILE_READ_CONCURRENCY)
            .collect()
            .await;
        for (.., outcome, drained, _, _) in &results {
            seen.outcome(outcome, !drained.is_empty());
        }
        if resume_at.is_some_and(|at| at > 0) {
            seen.note("a pass that wraps");
        }
        self.note_lost_as_it_was(&results, seen);
        // The first file, in the order the reads were started, that the bound
        // left unread: the next pass starts with it.
        self.pass_deferred = results
            .iter()
            .filter(|(.., outcome, _, _, _)| matches!(outcome, PassOutcome::Deferred))
            .map(|(i, ..)| *i)
            .collect();
        self.pass_deferred.sort_unstable();
        let deferred = self.pass_deferred.len();
        self.pass_resume = results
            .iter()
            .filter(|(.., outcome, _, _, _)| matches!(outcome, PassOutcome::Deferred))
            .min_by_key(|(_, order, ..)| *order)
            .map(|(_, _, path, ..)| path.clone());
        self.pass_admitted = results
            .iter()
            .filter(|(.., admitted, _)| *admitted)
            .map(|(_, _, path, ..)| path.clone())
            .collect();
        if deferred > 0 {
            tracing::debug!(
                deferred,
                admitted = self.pass_admitted.len(),
                "file_cycle_deferred: files with new data left for a later pass, which bounds \
                 what one pass holds in memory"
            );
        }
        let mut results: Vec<(usize, String, u64, PassOutcome, Vec<u64>)> = results
            .into_iter()
            .map(|(i, _, path, start, outcome, drained, ..)| (i, path, start, outcome, drained))
            .collect();
        results.extend(deleted.into_iter().map(|i| {
            (
                i,
                sources[i].source_name.clone(),
                0,
                PassOutcome::Nothing,
                Vec::new(),
            )
        }));
        // buffer_unordered completes in I/O order; report in source order.
        results.sort_by_key(|(i, ..)| *i);
        // COUNTED, not silent. The issue asks for deferred work to be visible,
        // and a cycle that skipped nine files out of ten is a very different
        // cycle from one that read all ten and found them empty — they look
        // identical in every other metric.
        let skipped_count = results
            .iter()
            .filter(|(_, _, _, outcome, _)| matches!(outcome, PassOutcome::SkippedUnchanged(_)))
            .count();
        if skipped_count > 0 {
            tracing::debug!(
                skipped = skipped_count,
                read = results.len() - skipped_count,
                "file_cycle_skipped_unchanged"
            );
        }

        let mut report = AdapterReadReport {
            outcomes: Vec::with_capacity(results.len()),
            productive_ms: 0,
            empty_ms: 0,
            failed_ms: 0,
            retention_lost: Vec::new(),
        };
        let mut any_records = false;
        let mut any_failed = false;
        // What the reads on after cuts may take (#736): the byte room less
        // what the pass's reads kept.
        let mut room = budget.map_or(usize::MAX, PassBudget::bytes_left);
        // One loop in source order — the sort above already restored it, and
        // a skipped file reports an empty read at the cursor it already
        // holds, so the caller sees one outcome per source however the cycle
        // got there.
        self.pending = results
            .iter()
            .filter(|(_, path, ..)| self.held.contains_key(path))
            .filter(|(.., outcome, _)| match outcome {
                PassOutcome::SkippedUnchanged(_) | PassOutcome::Deferred => false,
                PassOutcome::Read(Ok(slice)) => !slice.records.is_empty(),
                _ => true,
            })
            .map(|(_, path, ..)| path.clone())
            .collect();
        for (source_index, path, start, outcome, drained) in results {
            let mut result = self.apply_outcome(&path, start, outcome, &drained);
            if let Ok(reads) = &mut result {
                self.read_on_after_cuts(&path, reads, max_records, max_bytes, &mut room)
                    .await;
            }
            match &result {
                Ok(reads) => any_records |= reads.iter().any(|read| !read.is_empty()),
                Err(_) => any_failed = true,
            }
            report.outcomes.push(SourceReadOutcome {
                source_index,
                result,
            });
        }
        self.pending.clear();
        self.report_unheld();
        // The reads overlapped, so the pass's wall-clock is one shared bucket
        // (splitting per source would double-count it): productive if ANY file
        // yielded, else failed if ANY file errored, else empty. File reads
        // never block on a poll window, so this is microseconds either way.
        let elapsed = started.elapsed().as_millis() as u64;
        if any_records {
            report.productive_ms = elapsed;
        } else if any_failed {
            report.failed_ms = elapsed;
        } else {
            report.empty_ms = elapsed;
        }
        Ok(report)
    }

    fn note_lost_as_it_was(&mut self, results: &[PassRead], seen: &mut Seen) {
        const REPLACED: &str = "another file is at its path";
        const CUT: &str = "it was cut short";
        const GONE: &str = "it is gone from its path";
        // The file a path held in this pass: the one read, through its own
        // descriptor, or else the one the stat before it found.
        let held = |(.., outcome, _, _, found): &PassRead| match outcome {
            PassOutcome::Read(Ok(slice)) => found.map(|found| Waiting {
                inode: slice.identity.inode.unwrap_or_default(),
                size: slice.identity.file_size,
                ..found
            }),
            _ => *found,
        };
        self.pass_no = self.pass_no.wrapping_add(1);
        let mut still = 0;
        let mut lost: Vec<(String, Waiting, &str)> = Vec::new();
        for read in results {
            let (_, _, path, _, outcome, ..) = read;
            let deferred = matches!(outcome, PassOutcome::Deferred);
            if self.waiting == 0 && !deferred {
                continue;
            }
            let Some(cursor) = self.cursors.get_mut(path) else {
                continue;
            };
            let was = cursor.waiting.take().map(|was| *was);
            let now = held(read);
            if let (Some(was), Some(now)) = (was, now) {
                let named = matches!(outcome, PassOutcome::Read(Err(_)));
                if !named && was.file() != now.file() {
                    lost.push((path.clone(), was, REPLACED));
                } else if !named && now.size < was.size {
                    lost.push((path.clone(), was, CUT));
                }
            }
            // A rotated file's range is read before the path itself, whose
            // turn is then still to come.
            let waits = deferred
                || was.is_some()
                    && matches!(outcome, PassOutcome::Rotated(_) | PassOutcome::Rewound(_));
            if let Some(file) = now.or(was).filter(|_| waits) {
                cursor.waiting = Some(Box::new(Waiting {
                    pass: self.pass_no,
                    ..file
                }));
                still += 1;
            }
        }
        if self.waiting > 0 {
            for (path, cursor) in &mut self.cursors {
                if let Some(was) = cursor.waiting.take_if(|was| was.pass != self.pass_no) {
                    lost.push((path.clone(), *was, GONE));
                }
            }
        }
        self.waiting = still;
        lost.retain(|(path, was, why)| *why == CUT || !self.follows(path, was.inode));

        // Where the files that left their path are now. Only those are looked
        // up, and the listing is made only when this pass did not have them.
        fn look_up(
            lost: &[(String, Waiting, &str)],
            files: impl Iterator<Item = Waiting>,
        ) -> HashMap<(u64, u64), u64> {
            let wanted: std::collections::HashSet<(u64, u64)> = lost
                .iter()
                .filter(|(_, _, why)| *why != CUT)
                .map(|(_, was, _)| was.file())
                .collect();
            let mut found: HashMap<(u64, u64), u64> = HashMap::new();
            for file in files.filter(|file| wanted.contains(&file.file())) {
                let size = found.entry(file.file()).or_default();
                *size = file.size.max(*size);
            }
            found
        }
        let is_there = |found: &HashMap<(u64, u64), u64>, was: &Waiting, why: &str| {
            why != CUT && found.get(&was.file()).is_some_and(|size| *size >= was.size)
        };
        for (_, _, why) in &lost {
            seen.note(why);
        }
        let missed = lost.len();
        if lost.iter().any(|(_, _, why)| *why != CUT) {
            let here = look_up(&lost, results.iter().filter_map(held));
            lost.retain(|(_, was, why)| !is_there(&here, was, why));
        }
        if lost.len() < missed {
            seen.note("a lost file found in the pass");
        }
        if lost.iter().any(|(_, _, why)| *why != CUT) {
            let listed = self
                .matched_files()
                .map(|matched| matched.files)
                .unwrap_or_default();
            let there = look_up(
                &lost,
                listed.iter().map(|file| Waiting::known(file.id, file.len)),
            );
            let before = lost.len();
            lost.retain(|(path, was, why)| {
                let moved = is_there(&there, was, why);
                if moved {
                    tracing::debug!(
                        path,
                        inode = was.inode,
                        "renamed before its turn to be read, to a name a source pattern matches"
                    );
                }
                !moved
            });
            self.lost_while_left.moved += before - lost.len();
            if lost.len() < before {
                seen.note("a lost file found in a new listing");
            }
        }

        let unnamed = lost.len().saturating_sub(MAX_LOST_NAMED);
        for (path, was, _) in lost.iter().filter(|(_, _, why)| *why != CUT) {
            self.named_as_lost(path, was.inode);
        }
        self.lost_while_left.lost += lost.len();
        self.lost_while_left.unnamed += unnamed;
        for (n, (path, was, why)) in lost.iter().enumerate() {
            let (inode, size) = (was.inode, was.size);
            if n >= MAX_LOST_NAMED {
                tracing::debug!(path, inode, size, "a file changed before its turn: {why}");
            } else if *why == CUT {
                tracing::warn!(
                    path,
                    inode,
                    size,
                    "a file changed before its turn to be read: {why}; skipping this cycle what \
                     was cut. It is archived only from a copy that a source pattern matches"
                );
            } else {
                tracing::warn!(
                    path,
                    inode,
                    size,
                    "a file changed before its turn to be read: {why}; skipping this cycle what \
                     the file held. It was not found under a name a source pattern matches: \
                     look for its inode under a new name (`find DIR -inum {inode}`), and have \
                     a pattern match the names files are rotated to"
                );
            }
        }
        if unnamed > 0 {
            tracing::warn!(
                files = unnamed,
                "more files changed before their turn to be read; skipping this cycle what they \
                 held. Each is named at DEBUG only"
            );
        }
    }
}

# Data-safety register

Every data-safety bug found in VTOP so far: when it was introduced, when and
how it was found, and what fixed it. It is the record the data-safety quiet
period is measured from, so it is kept complete by a check, not by memory.

## What counts

VTOP's one promise is that a source's progress is committed only after its
batch is VERIFIED. A **data-safety bug** is one that can reach one of these
five outcomes, the classes in the *Class* column:

| Class | What it means |
|---|---|
| commit without verified data | a source position committed without verified data |
| lost range | a lost or silently skipped range |
| acknowledged record lost | an acknowledged record lost |
| corruption passes verification | corruption that passes verification |
| unarchived bytes deleted | deletion of source bytes that were not archived |

Out: duplicates (VTOP is at-least-once, so a replay that stores a range twice
loses nothing), liveness failures where nothing is lost but the engine or a
range stops or retries, and a bug that only fails a batch in the safe
direction. A bug that the code analysis shows can reach one of the five
outcomes counts even when no loss was observed; its row says "derived, not
reproduced".

Issues are classified by hand after triage and carry the
[`data-safety` label](https://github.com/allamiro/vtop-engine/issues?q=label%3Adata-safety).
The [data-safety issue form](https://github.com/allamiro/vtop-engine/issues/new?template=data_safety.yml)
does not add it, because a suspected report is not yet a classified bug.

## Quiet period

The quiet period is the number of days since the most recent data-safety bug
was found: the most recent `data-safety` issue's opening date, or the latest
*Found* date in the [pull-request table](#found-and-fixed-in-a-pull-request),
whichever is later:

```bash
scripts/check-data-safety-register.py --quiet-days
```

Every release records that number in its release pull request. It is a
measurement, not yet a gate: the production-readiness bar (#714, criterion A1)
asks for 90 days or three consecutive releases, whichever is longer, with the
fault, soak and history-checking campaigns running inside the window.

Data-safety bugs were still being found as late as December 2026 (#1208, #1212 and #1220, found 2026-12-25; #1189, found 2026-12-24; #1174, found 2026-12-23; #1134 and #1142, found 2026-12-22; before them #1030, found 2026-12-08).
#1091, found on 2026-12-22 in promotion and fixed in part in v0.12.3, has its
row in the [register on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/reference/data-safety-register.md)
and not here. Until a
quiet period has passed, keep the source data until a
[scrub](../operate/scrub-and-audit.md) of the archive passes.

## Adding a row

When an issue is labelled `data-safety`, add a row in issue-number order:

- **Introduced**: the commit or PR that brought the bug in and the first
  release that carried it, read from `git log -S` and `git tag --contains`.
  "Never released" when it was fixed before a release shipped it. Where the
  origin cannot be traced, say so; do not guess.
- **Found**: the date the issue was opened (UTC), which the check compares.
- **Fixed**: the PR, the first release that carries it and the merge date;
  `open` while the issue is open.
- **Found by**: review, soak or chaos run, user, CI, or other.

A data-safety bug found while working on something else is fixed in a pull
request, not filed as an issue. Its row goes in the
[pull-request table](#found-and-fixed-in-a-pull-request) instead, keyed by
that pull request, with the same columns; its *Found* date is the day the
pull request was opened.

`scripts/check-data-safety-register.py` compares the table below with the
labelled issues. The `data-safety register` workflow runs it on every pull
request that touches this page, weekly, and whenever the label is added or
removed; a red run means a row is missing, stale or unlabelled.

## Register

Releases: v0.1.0 2026-08-05, v0.2.0 08-06, v0.3.0 08-09, v0.3.1 08-10,
v0.4.0 08-28, v0.5.0 09-05, v0.6.0 09-07, v0.7.0 11-10, v0.8.0 11-12, v0.9.0 11-14,
v0.10.0 11-15, v0.10.1 11-15, v0.10.2 11-20, v0.10.3 11-21, v0.10.4 11-22, v0.11.0 11-23, v0.11.1 11-23,
v0.11.2 11-23; v0.12.0-rc.1 12-09, v0.12.0-rc.2 12-10, v0.12.0-rc.3 12-11 and
v0.12.0-rc.4 12-11 (pre-releases); v0.12.0 12-12, v0.12.1 12-22, v0.12.2 12-22,
v0.12.3 12-22, v0.12.4 12-22, v0.12.5 12-22, v0.12.6 12-23, v0.12.7 12-23, v0.12.8 12-23, v0.12.9 12-23, v0.12.10 12-23, v0.12.11 12-24, v0.12.12 12-24, v0.12.13 12-25, v0.12.14 12-25.

| Issue | Class | Component | Introduced | Found | Fixed | Found by | What happened |
|---|---|---|---|---|---|---|---|
| [#64](https://github.com/allamiro/vtop-engine/issues/64) | corruption passes verification | upload (verification) | the first commit, 9bb5ca5 (the aws CLI backend trusted uploaded metadata), and 474ee39 (the local-fs sidecar); never released | 2026-07-18 | #137 · before v0.1.0 · 2026-07-19 | review | "Strong" verification could pass on an engine-written sidecar or on user metadata instead of the stored bytes. |
| [#65](https://github.com/allamiro/vtop-engine/issues/65) | unarchived bytes deleted | file source | the first commit, 9bb5ca5; never released | 2026-07-18 | #124 · before v0.1.0 · 2026-07-19 | review | The progress marker took the inode from a second `stat` of the path, so after a rotation `delete_after_commit` could delete the replacement file. |
| [#68](https://github.com/allamiro/vtop-engine/issues/68) | corruption passes verification | `vtopctl verify-manifest` | the first commit, 9bb5ca5; never released | 2026-07-18 | #113 · before v0.1.0 · 2026-07-19 | review | `verify-manifest` only sent a HEAD, so it reported success for a corrupted or replaced object. |
| [#261](https://github.com/allamiro/vtop-engine/issues/261) | acknowledged record lost | broker replication | #176 (e05beec) · v0.1.0 | 2026-08-05 | #263 · v0.2.0 · 2026-08-06 | review (while building #259) | A diverged follower acknowledged the new leader's records at offsets where it held different bytes, so a record was acknowledged without a quorum holding it. |
| [#264](https://github.com/allamiro/vtop-engine/issues/264) | acknowledged record lost | broker replication | #176 (e05beec) · v0.1.0 | 2026-08-06 | #266 · v0.2.0 · 2026-08-06 | review | High-water-mark updates to a busy follower were dropped, so it could allow a truncation of acknowledged records. Derived, not reproduced. |
| [#315](https://github.com/allamiro/vtop-engine/issues/315) | acknowledged record lost | replica repair | the sealed-segment transfer of #270 (#278, 6df215e) and `vtopctl node repair` (#303) · v0.3.0 | 2026-08-09 | #320 · v0.3.1 · 2026-08-10 | chaos run (live scenario of #242) | A repaired replica received no epoch history, so the next leader transition truncated everything the repair had written to it, committed records included. Derived: the issue records the replica emptied, not an acknowledgement lost from every copy. |
| [#449](https://github.com/allamiro/vtop-engine/issues/449) | acknowledged record lost | promotion | #235 (23fd315) · v0.1.0 | 2026-09-05 | #461 · v0.6.0 · 2026-09-05 | review (#240 analysis) | A promotion could publish a boundary below one already published, sending watermarks backwards and truncating acknowledged records off the replica still holding them. Derived, not reproduced. |
| [#552](https://github.com/allamiro/vtop-engine/issues/552) | lost range | engine | the first commit, 9bb5ca5 · v0.1.0 | 2026-10-14 | #563 · v0.7.0 · 2026-10-15 | review | A FAILED batch was never re-read, and a later range of the same source could commit past it. Derived, not reproduced. |
| [#553](https://github.com/allamiro/vtop-engine/issues/553) | acknowledged record lost | replication quorum | #235 (23fd315) · v0.1.0 | 2026-10-14 | #576 · v0.7.0 · 2026-10-15 | review | Quorum size came from each node's own config, so during a replica-set change two disjoint majorities could form. Derived, not reproduced. |
| [#558](https://github.com/allamiro/vtop-engine/issues/558) | lost range | file and spool sources | the first commit, 9bb5ca5 · v0.1.0 | 2026-10-14 | #564 · v0.7.0 · 2026-10-15 | review | Rotation or truncation was not detected, so a new file was read from the old file's offset and its start was skipped. |
| [#578](https://github.com/allamiro/vtop-engine/issues/578) | lost range | file and spool sources, coverage audit | the first commit, 9bb5ca5 (markers without content identity) · v0.1.0 | 2026-10-15 | #606 · v0.7.0 · 2026-11-10 | review (while building #573) | A same-inode replacement at least as large as the old read position looked like the old file, so its unread start counted as archived. |
| [#611](https://github.com/allamiro/vtop-engine/issues/611) | acknowledged record lost | promotion | #263 (9702232, reconciliation at the fence) · v0.2.0 | 2026-11-10 | #616 · v0.8.0 · 2026-11-11 | review (of #607) | A replica ahead of the candidate could truncate a quorum-acknowledged record at the fence and then vote for a candidate without it. Derived, not reproduced. |
| [#614](https://github.com/allamiro/vtop-engine/issues/614) | commit without verified data | Kafka source | the first commit, 9bb5ca5 · v0.1.0; reachable only with two engines on one state store, which is unsupported | 2026-11-10 | #617 · v0.8.0 · 2026-11-10 | review | A stale engine's offset commit was not fenced; its commit past a range sent back for replay skipped that range (#617's test `a_stale_commit_past_a_range_sent_back_for_replay_does_not_skip_it`). |
| [#619](https://github.com/allamiro/vtop-engine/issues/619) | unarchived bytes deleted | file source | the first commit, 9bb5ca5 · v0.1.0 | 2026-11-10 | #631 · v0.8.0 · 2026-11-11 and #689 · v0.9.0 · 2026-11-14 (in part); #753 and #713 · v0.10.0 · 2026-11-15 | review | `delete_after_commit` checked the length and then unlinked the path, so lines appended in between, or by a writer still holding the file open, were deleted unarchived. |
| [#620](https://github.com/allamiro/vtop-engine/issues/620) | lost range | file source | the first commit, 9bb5ca5 · v0.1.0; narrowed by #564 (inode and length) and #606 (first 4 KiB) | 2026-11-10 | #632 · v0.8.0 · 2026-11-11 | review | A rewrite that kept the first 4 KiB and regrew past the cursor was read as a continuation, so its rewritten bytes below the cursor were skipped. |
| [#621](https://github.com/allamiro/vtop-engine/issues/621) | lost range | file source | #563 (a157549, a failed range handed back to its source) · v0.7.0 | 2026-11-10 | #647 · v0.8.0 · 2026-11-11 | review | A failed range from a file rotated since it was read was refused by the rewind, and was archived only if the rotated name matched a source pattern. |
| [#622](https://github.com/allamiro/vtop-engine/issues/622) | corruption passes verification | engine, manifest | 94b7da9 (batches of several reads) · v0.1.0 | 2026-11-10 | #630 · v0.8.0 · 2026-11-11 | review (3,955 of 4,056 manifests) | A batch of several reads wrote a manifest whose `source_progress` started at the last read, so the manifest misstated its range and still verified. No record was lost: the ledger held the right range ([note](#labelled-rows-that-record-no-loss)). |
| [#623](https://github.com/allamiro/vtop-engine/issues/623) | lost range | Kafka source | most likely #121 (8877bb3, the Stored-offset retry) · v0.1.0; the issue's leading hypothesis, not confirmed by a reproduction | 2026-11-10 | #644 · v0.8.0 · 2026-11-11 | other (one benchmark run) | A partition stopped being read until the engine restarted; whatever Kafka retention removed meanwhile was never archived. Derived, not reproduced. |
| [#635](https://github.com/allamiro/vtop-engine/issues/635) | acknowledged record lost | replication | #616 (1c6ab48); never released | 2026-11-10 | #643 · v0.8.0 · 2026-11-11 | review (of #616) | A kept disputed suffix was remembered in memory only, so a restart reopened the #261 gap: an acknowledgement over different bytes. Derived, not reproduced. |
| [#639](https://github.com/allamiro/vtop-engine/issues/639) | lost range | engine recovery | #563 (a157549) · v0.7.0 | 2026-11-11 | #645 · v0.8.0 · 2026-11-11 | review | A range whose replay decision could not be recorded was not held back, so a higher VERIFIED range committed past it. |
| [#640](https://github.com/allamiro/vtop-engine/issues/640) | none of the five: liveness | replication (fencing epochs) | #320 (5ec236a, adoption recorded at the replica's tail) · v0.3.1; not confirmed by running the reproduction there | 2026-11-11 | #648 · v0.8.0 · 2026-11-11 | chaos run (deterministic promotion crash sweep) | A follower filed caught-up records under its newly adopted epoch, so after a second failover no quorum was provable and no leader could be elected. No acknowledged record was lost in any run ([note](#labelled-rows-that-record-no-loss)). |
| [#641](https://github.com/allamiro/vtop-engine/issues/641) | acknowledged record lost | promotion | #235 (23fd315) · v0.1.0 | 2026-11-11 | #649 · v0.8.0 · 2026-11-11 | chaos run (deterministic promotion crash sweep) | A deposed leader absent from the election kept its old-epoch records under the new high-water mark and acknowledged the new leader's records there as duplicates. Derived: no run lost an acknowledged record. |
| [#657](https://github.com/allamiro/vtop-engine/issues/657) | none of the five: liveness | metadata tier | #430 (33e7d14, the transition records) · v0.5.0; the release in which a record could first exceed the 1024-byte bound is not traced | 2026-11-11 | #662 · v0.8.0 · 2026-11-11 | review (while building #656) | A snapshot could be written that could not be read back, so a voter could not restore and the tier could lose quorum. No data-plane record was lost ([note](#labelled-rows-that-record-no-loss)). |
| [#782](https://github.com/allamiro/vtop-engine/issues/782) | lost range | engine recovery | #563 (a157549, a range left mid-pipeline is not rewound when its replay decision cannot be recorded, the path reproduced) · v0.7.0; for a stale VERIFIED range, #126 (e2cdcfa) · v0.1.0, derived, not reproduced | 2026-11-15 | #785 · v0.10.0 · 2026-11-15 | experiment (a three-range recovery fixture) | A range held during recovery, because its replay decision could not be recorded, was passed after the pass ended: a later range's rewind moved the reader past it, and the running pipeline committed progress beyond it, so it was never archived. |

### Labelled rows that record no loss

Three labelled issues record, in the issue or in the PR that fixed it, that
nothing was lost: #622 (the manifest misstated its range; the ledger and
recovery were right), #640 and #657 (a range or the metadata tier stopped,
which is a liveness failure). They carry the label from the triage that
created this register. If that is revised and the label removed, move the row
to the table below with the reason; the check enforces either place.

## Considered and not labelled

| Issue | Why it is not labelled |
|---|---|
| [#73](https://github.com/allamiro/vtop-engine/issues/73) | A benchmark cleanup could delete a directory the caller passed in. It is not source data the engine archives. |
| [#453](https://github.com/allamiro/vtop-engine/issues/453) | Liveness: an append the replica plane could not frame was refused, so the quorum never arrived and the client timed out. Nothing was acknowledged. |
| [#465](https://github.com/allamiro/vtop-engine/issues/465) | Liveness: a metadata node wedged on a vote write. Nothing was lost. |
| [#482](https://github.com/allamiro/vtop-engine/issues/482) | Multipart upload as first planned would have failed every batch above 8 MiB: the safe direction. |
| [#557](https://github.com/allamiro/vtop-engine/issues/557) | The issue's worst case is a duplicate or a mixed ledger row. The path from a stale writer to a skipped range is #614, which is labelled. |
| [#577](https://github.com/allamiro/vtop-engine/issues/577) | An Unknown-lineage answer was counted by offset. Neither the issue nor its fix (#607) shows a path to a lost record. Revisit if the history checker (#728) finds one. |
| [#626](https://github.com/allamiro/vtop-engine/issues/626) | Duplicates only: a replay writes a second object. Open. |
| [#627](https://github.com/allamiro/vtop-engine/issues/627) | The running engine's rewind after a failed FAILED write costs at most a duplicate (#638's test `a_failed_failed_write_costs_one_duplicate_object_and_no_gap`). The documented rule would have lost the range, and #638 corrected the docs. |
| [#986](https://github.com/allamiro/vtop-engine/pull/986) (a pull request, with its follow-up #989) | A duplicate. The nightly disaster-recovery drill `verification-failed` (first failed 2026-11-28, again 2026-12-07) found two `SOURCE_COMMITTED` rows over one range naming two objects: during a store fault a batch wrote its range under its attempt key, verified, was held back, and was committed beside its rebuild, which had reused the derived-key object. Both objects held the range and both had verified, so its 20 records were committed twice and none was lost. #986 retires such a held row instead of committing it, when a committed row of the same unit names the same range with the same digest in another object; #989 counts a retirement finished in a later pass. |

## Found and fixed in a pull request

Data-safety bugs found while working and fixed in the pull request that found
them, with no issue filed. The check keeps these rows unique and in order,
refuses a labelled issue here, and counts their *Found* dates in the quiet
period.

| Pull request | Class | Component | Introduced | Found | Fixed | Found by | What happened |
|---|---|---|---|---|---|---|---|
| [#891](https://github.com/allamiro/vtop-engine/pull/891) | lost range | engine; file, syslog-spool and Kafka sources | #563 (a157549, a failed range handed back to its source) · v0.7.0; v0.7.0 through v0.10.3 carry it | 2026-11-21 | #891 · v0.10.4 · 2026-11-21 | review (while prototyping pipelined archive cycles) | Two windows of one unit that failed in the same pass were both handed back, and the source applied the higher start last: the next pass read on above the lower window, a later window committed past it, and the restart's rewind of it was clamped to that commit, so it was never archived. Reproduced for the file and spool sources through the engine and for all three at the adapter. |
| [#924](https://github.com/allamiro/vtop-engine/pull/924) | lost range | engine | #892 (e0fa7772, batches stay in flight across cycles); never released | 2026-11-22 | #924 · never released · 2026-11-22 | review (of #892, after it merged) | With upload width 1, a window queued later could take the only upload slot and reach VERIFIED before an earlier window had a ledger row, because a batch task wrote its first row only after it got a slot. A crash then let recovery commit the later window and advance the source past the earlier one's data, since its hold-back sees only recorded rows. The run loop now writes each window's row in seal order before its task is spawned. In the bounded model of the archive path, without seal-order rows the minimal counterexample is 2 windows in flight and one plain kill, with no power loss (121 states); with them there are 0 violations in 20 configurations, the largest of 10.3 million states. Derived and modelled; no loss observed. |
| [#937](https://github.com/allamiro/vtop-engine/pull/937) | acknowledged record lost | broker replication | not traced: the follower's duplicate path that acknowledged an append below its tail without comparing bytes; v0.11.2 and every earlier release carry it | 2026-11-23 | #937 · v0.12.0-rc.1 (a pre-release) · 2026-11-23 | review (while working on the full-replica-set crash benchmark, #599) | A restarted leader holding fewer records than its followers appended at an offset they already held with other bytes; a follower acknowledged it without comparing bytes, so a quorum was reported for a record no follower held, the #261 shape within one epoch. The follower now compares bytes, takes the leader's record over an unacknowledged tail and refuses below its committed mark. Derived, not reproduced in a deployment. |
| [#957](https://github.com/allamiro/vtop-engine/pull/957) | acknowledged record lost | broker replication | not traced: a fresh replica session sends the committed mark before its queued append; every release through v0.11.2 carries it | 2026-11-23 | #957 · v0.12.0-rc.1 (a pre-release) · 2026-11-24 | CI (#937's test failed twice on the v0.11.2 release branch) | After #937, a follower that connected late received the committed mark before the leader's append, so its own stale record sat under the mark, the truncate was refused and the follower kept a different record at a committed offset; promoted, it could drop the acknowledged record the other follower held. Every round is now queued on every follower before the quorum is awaited, and a follower's mark never exceeds what it has agreed this tenure. Derived from the code and two CI logs; the new late-follower tests force the order. |
| [#1030](https://github.com/allamiro/vtop-engine/pull/1030) | lost range | file source (rotated files) | #977 (0fbe6301, resume a file renamed away while the engine was stopped) · v0.12.0-rc.1; v0.12.0-rc.1 and v0.12.0-rc.2 (pre-releases) carry it | 2026-12-08 | #1030 · v0.12.0-rc.3 (a pre-release) · 2026-12-11 | review (of #977, on its pull request) | Inode numbers are per filesystem. With file patterns over more than one filesystem, a committed row for a rotated file on one filesystem could be taken as a file on another with the same inode number, and when that file's first and end 4 KiB pages matched the archived ones, its cursor moved past bytes that were never archived. A committed row is now taken as a renamed file only when its directory is on the candidate's filesystem. Derived from the code: the reviewer reproduced the precondition (equal inode numbers and matching boundary pages on two filesystems), not a loss. |
| [#1134](https://github.com/allamiro/vtop-engine/pull/1134) | lost range; unarchived bytes deleted | engine; state ledger (SQLite and PostgreSQL); file, syslog-spool and Kafka sources | #564 (ebe7355d, the restart cursor and the prune rank a path's rows by `created_at`, the host's wall clock, instead of by the highest end byte) · v0.7.0, for file and spool sources; #617 (c9131208, the ledger decides where a Kafka partition resumes) · v0.8.0, for Kafka; every release from those up to v0.12.6 carries it | 2026-12-22 | #1134 · v0.12.7 · 2026-12-23, in part: rows an earlier release wrote in the wrong order are read safely on SQLite; on PostgreSQL they are found by a query | review (reading the engine for what the soak's clock step does not test) | After the host's clock was set back, a new ledger row sorted below older ones. A file or spool cut short in place (`copytruncate`) and archived again from its start was then resumed, after a restart, at the old content's end, and the lines between were in no object; `delete_after_commit` then deleted the file. The fingerprints catch it unless they match (the first and the end 4 KiB of a file, the first 4 KiB of a spool) or the rows carry none. A Kafka partition whose offsets were used again (an unclean leader election; a recreated topic whose rows carry no topic id) resumed too high. Pruning could delete the row that was right. An engine now creates no row below the newest in its ledger. Reproduced through the engine on both ledgers, with a clock moved in the test (Kafka up to the offset the ledger answers); not seen in a deployment. |
| [#1142](https://github.com/allamiro/vtop-engine/pull/1142) | acknowledged record lost | broker replication, promotion | the first release that elects a range leader (#223, 8db31189) · v0.1.0; v0.1.0 through v0.12.7 carry it | 2026-12-22 | #1142 · v0.12.8 · 2026-12-23, unless a replica's disk was replaced or restored from an older copy ([known limitations](limitations.md)) | review (of a design for #727); reproduced against the broker and its replicas in [20 of 20 tries](https://github.com/allamiro/vtop-engine/actions/runs/51108159669) for both segment formats | After two leader changes, a leader could acknowledge the resend of a record an earlier epoch had written, before any record of its own epoch was on a majority. If the leader in between had written another record at that offset on its own disk only, and then led again, the replicas discarded the acknowledged record as superseded: Raft's figure 8. On a v1 range (the default) a promotion could also show such a record to consumers. A leader now acknowledges and shows an inherited record only when no other epoch can have written one there, or together with a record of its own epoch. Not seen in a deployment; releases before v0.12.5 are judged from their code. |
| [#1174](https://github.com/allamiro/vtop-engine/pull/1174) | lost range | Kafka source | #563 (a1575498, where a rewind landed is taken for committed) · v0.7.0, reached since #892 (e0fa7772, batches stay in flight across cycles) · v0.11.0; v0.11.0 through v0.12.10 carry it | 2026-12-23 | #1174 · v0.12.11 · 2026-12-23 | review (a table test that puts every source through the same faults) | Two batches of one partition were in flight and both failed, the higher one first, in an earlier pass. Its rewind set the partition's position, and the lower batch's rewind was then not let below that position, as if it were a commit. The lower batch was never read again, the next commit went past it, and the log called it already archived. A 60 s outage of the object store was enough on v0.12.9. `vtopctl audit-coverage` names the hole; the consumer group shows no lag. Only the ledger's frontier, this process's own commits and, where the ledger has none, the group's offset at the first rewind clamp a rewind now, and a rewind no longer moves a partition forward over a range still to be read again. |
| [#1189](https://github.com/allamiro/vtop-engine/pull/1189) | lost range | Kafka source; engine | not traced: the source keeps its position by topic name and partition, and did not act on a changed topic id while it ran; releases up to v0.12.12 carry it (seen with the v0.12.8 and v0.12.12 binaries, the others judged from their code) | 2026-12-24 | #1189 · v0.12.13 · 2026-12-25, in part: not with a broker that gives no topic ids, nor in the other cases that [known limitations](limitations.md) names | review (of what the engine does with a topic id that changed); reproduced against a broker with the v0.12.12 binary ([run](https://github.com/allamiro/vtop-engine/actions/runs/51720569802)) | A topic was deleted and created again under the same name. The new log numbers its records from 0. Once it was longer than the engine's position in the old one, the broker answered that position without an error, and the records below it were in no object. A restart did not read them, and `vtopctl audit-coverage` passed. Two more faults are fixed with it. With `auto_offset_reset: latest`, a start that found no offset of the consumer group began at the end of the log and skipped what was written since the last commit. And a failed range whose topic was recreated before the re-read was read from the new topic: its records were archived as the old topic's range, and the lost range was named nowhere. The new topic is now read from the beginning of its log, a start without the group's offset goes on from the ledger, and a failed range is read again only while the broker names the topic it was read from. A gap from an earlier release is named, not read again ([runbook](../operate/runbooks.md#vtopkafkatopicrecreated)). Not seen in a deployment. |
| [#1208](https://github.com/allamiro/vtop-engine/pull/1208) | lost range | file source (copied files) | #984 (7e893a92, resume a file copied and truncated while the engine was stopped at its committed end) · v0.12.0-rc.1; v0.12.0 through v0.12.13 carry it | 2026-12-25 | #1208 · v0.12.14 · 2026-12-25, in part: not for a file that began again with the same bytes, when nothing else had been archived of it and a batch of them failed without a row in the ledger ([known limitations](limitations.md)) | review (of the copy recognition); reproduced with the engine's own test ([run](https://github.com/allamiro/vtop-engine/actions/runs/51788647840)) | A copy left by `copytruncate` was resumed at the end of the original's newest committed row. The digest in that row proves which bytes were read, not that they were archived. A batch below it had failed and its range was not read again, as a rule because the file was truncated first, so only the copy still held the range, and it was skipped there. The ERROR line for the range named the original, not the copy. Such a copy is now resumed where the archived ranges of the original stop |
| [#1212](https://github.com/allamiro/vtop-engine/pull/1212) | commit without verified data; unarchived bytes deleted | local directory backend (`localfs`), every source | 474ee39d, the backend itself, which creates the directories it needs · v0.1.0; every release through v0.12.14 carries it | 2026-12-25 | #1227 · v0.12.15 · 2026-12-25 (#1212 on `main`), in part: not a disk missing at the first start of an engine without a committed object, nor the other cases that [the reference](../configure/reference.md#a-local-archive-on-its-own-disk) names | review (of what each backend does when its store is away); reproduced with a real mount ([run](https://github.com/allamiro/vtop-engine/actions/runs/51818813876)) | While the archive's disk was not mounted, the engine wrote into its empty mount point on another disk, verified the objects there and committed. With `delete_after_commit` it then deleted the source file, and the only copy was hidden or gone once the disk was back. The bucket's directory now has a file `.vtop-archive`, and nothing is written while it is missing. Not seen in a deployment. |
| [#1220](https://github.com/allamiro/vtop-engine/pull/1220) | acknowledged record lost | broker replication | not traced: a follower acknowledges what it takes for a duplicate on the offsets alone; seen in the code of v0.12.14, earlier releases were not checked | 2026-12-25 | #1222 · v0.12.15 · 2026-12-25 (#1220 on `main`) | review (of what a cut of a log does when the disk fails) | A follower could acknowledge a record that was not on its disk: after a cut that failed half-way, for a retry it held at another offset after its leader had restarted without its last records, and for a new record below its log start. The leader could then hold an acknowledged record alone, and lose it with its disk. The follower now refuses such an append, and finishes a failed cut at its next request. Derived, with tests on a storage simulator; not seen in a deployment. |

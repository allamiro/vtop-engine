# Bug fixes and their failing tests

Criterion A6 of the [release gate](release-gate.md): a sample of 20 bug fixes,
each with its new test failing on the code without the fix. Taken on 2026-12-26.

**6 of the 20 have a run that shows the test failing without the fix. The other
14 have a test and no such run. None has neither.** A6 is therefore partial.

## How the sample was chosen

1. Population: one pull request for each row of the two counted tables of the
   [data-safety register](data-safety-register.md) at 347254df7, 42 in all. It
   is the pull request that keys the row or, for a row keyed by an issue, the
   first one in its *Fixed* column. One of them, #1208, was merged to the v0.12
   release line and not to `main`, where its counterpart is #1235.
2. Order: by the SHA-256 of the pull request's number written as text, lowest
   first.
3. Sample: the first 20.

These are fixes of data-safety bugs only, so the sample says nothing about other
fixes.

## What counts as a run

A run whose log shows the named test failing without the fix, after a build
that succeeded. A failure quoted in a pull request from a local build does not
count, and neither does a run that stopped at a build error.

## With a run

| Fix | Test | Crate | Code it failed on | Run |
|---|---|---|---|---|
| [#1234](https://github.com/allamiro/vtop-engine/pull/1234) | `a_leader_with_another_acknowledged_record_gets_no_session` | `vtop-broker` | the fix taken out by a script, scratch commit b8d3a046e | [51835128583](https://github.com/allamiro/vtop-engine/actions/runs/51835128583) |
| [#1091](https://github.com/allamiro/vtop-engine/pull/1091) | `a_replica_on_an_empty_disk_does_not_elect_a_leader_that_lacks_its_records` | `vtop-node` | 78748ef2a, which has the test and not the fix | [50986016981](https://github.com/allamiro/vtop-engine/actions/runs/50986016981) |
| [#1208](https://github.com/allamiro/vtop-engine/pull/1208) | `a_copy_is_not_resumed_above_a_lost_range::lines_on_sqlite` | `vtop-cli` | the rule taken out by a script, scratch commit 22264fb32 | [51788647840](https://github.com/allamiro/vtop-engine/actions/runs/51788647840) |
| [#1175](https://github.com/allamiro/vtop-engine/pull/1175) | `a_lower_range_handed_back_after_a_higher_one_is_read_again` | `vtop-adapters` | the old logic planted by a script, scratch commit 1accbb41c | [51438766511](https://github.com/allamiro/vtop-engine/actions/runs/51438766511); its log names the test and does not print the assertion |
| [#1134](https://github.com/allamiro/vtop-engine/pull/1134) | `a_stamp_is_the_clocks_or_just_above_the_newest_row` | `vtop-cli` | the released stamping put back by a script, scratch commit 079ac28b9 | [51183280303](https://github.com/allamiro/vtop-engine/actions/runs/51183280303); its log names the test and does not print the assertion |
| [#1142](https://github.com/allamiro/vtop-engine/pull/1142) | `v1_what_was_acknowledged_survives_the_rival` | `vtop-broker` | the old behaviour put back, scratch commit ec55daa4f | [51191266293](https://github.com/allamiro/vtop-engine/actions/runs/51191266293) |

GitHub keeps the logs of these runs for 90 days, so the failure each one shows
is copied here.

```text
#1234  test a_leader_with_another_acknowledged_record_gets_no_session ... FAILED
       acknowledged on the word of a follower that was not compared
#1091  thread 'promotion_crash_sweep::a_replica_on_an_empty_disk_does_not_elect_a_leader_that_lacks_its_records' panicked
       violations: [ AcknowledgedRecordReplaced {
#1208  thread 'engine::tests::a_copy_is_not_resumed_above_a_lost_range::lines_on_sqlite' panicked
       "whole files: false, BeforeTheReRead: bytes 40 to 79 are in no committed batch"
#1175  PLANTED | the old logic: a landing is a commit, nothing waits | CAUGHT by
       ... a_lower_range_handed_back_after_a_higher_one_is_read_again ...
#1134  BREAK 1 the clock alone ->  24 failed: ...
       row_stamps::tests::a_stamp_is_the_clocks_or_just_above_the_newest_row ...
#1142  thread 'v1_what_was_acknowledged_survives_the_rival' panicked
       the leader of epoch 3 acknowledged r (Ok(1)); the leader of epoch 4 then cut 1 record(s)
       from the only other replica that held it
```

## Without a run

What a later run needs: put the test, as the fix merged it, on the old code and
see it fail. Where it does not build there, because it uses code that the fix
added, take the fix out of the merged code instead. The old commit is the parent
of the fix's squash merge unless the row says otherwise.

| Fix | Test | Crate | Old commit |
|---|---|---|---|
| [#924](https://github.com/allamiro/vtop-engine/pull/924) | `a_window_has_its_ledger_row_before_its_task_has_an_upload_slot` | `vtop-cli` | the parent of 260401d23, on the branch of the pull request |
| [#630](https://github.com/allamiro/vtop-engine/pull/630) | `a_window_of_several_reads_names_its_whole_range_in_its_manifest_and_batch_id` | `vtop-cli` | c91312085 |
| [#1030](https://github.com/allamiro/vtop-engine/pull/1030) | `only_rows_of_the_files_inode_whose_path_no_longer_names_it_are_tried` | `vtop-adapters` | 5a041d052 |
| [#632](https://github.com/allamiro/vtop-engine/pull/632) | `an_in_place_rewrite_that_keeps_the_first_page_is_read_from_byte_zero` | `vtop-adapters` | 1c6ab48b6 |
| [#645](https://github.com/allamiro/vtop-engine/pull/645) | `a_stale_verified_range_whose_failed_write_fails_holds_back_the_range_above_it` | `vtop-cli` | cd374a20c |
| [#957](https://github.com/allamiro/vtop-engine/pull/957) | `a_late_v1_follower_takes_the_leaders_append_before_its_mark_on_a_plaintext_plane` | `vtop-broker` | 5b3bb80c1 |
| [#263](https://github.com/allamiro/vtop-engine/pull/263) | `a_diverged_replica_discards_the_deposed_leaders_records_while_fenced` | `vtop-broker` | 824a7f855 |
| [#649](https://github.com/allamiro/vtop-engine/pull/649) | `a_deposed_leader_absent_from_the_election_discards_its_unacknowledged_suffix_and_catches_up` | `vtop-broker` | e3973de28 |
| [#564](https://github.com/allamiro/vtop-engine/pull/564) | `a_rotated_file_is_read_from_byte_zero_even_when_it_outgrows_the_old_position` | `vtop-adapters` | a15754984 |
| [#643](https://github.com/allamiro/vtop-engine/pull/643) | `a_crash_before_every_operation_never_acks_over_an_announced_kept_suffix` | `vtop-broker` | c0ed7ca, which the pull request names |
| [#616](https://github.com/allamiro/vtop-engine/pull/616) | `a_replica_ahead_of_the_caller_in_its_own_epoch_keeps_its_records_through_the_fence` | `vtop-broker` | b7267d9e3 |
| [#124](https://github.com/allamiro/vtop-engine/pull/124) | `marker_identity_comes_from_the_file_actually_read` | `vtop-adapters` | 182b23453 |
| [#113](https://github.com/allamiro/vtop-engine/pull/113) | `verify_manifest_checks_content_not_just_existence` | the root package | d84e26a25 |
| [#631](https://github.com/allamiro/vtop-engine/pull/631) | `a_line_appended_between_the_delete_check_and_the_unlink_is_not_lost` | `vtop-adapters` | 474e77d95 |

Notes:

- #263: #616 renamed its test to
  `a_diverged_replica_discards_records_a_newer_leadership_superseded_while_fenced`.
- #1030 extends a test that existed before it; the others add the test named.
- #630: its pull request reports the test failing with the engine's new helper
  replaced by `read.progress_end`.

#!/usr/bin/env python3
"""Put the tests of the review into the tree at hand, and a change if asked."""
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent


def edit(path, pairs):
    path = pathlib.Path(path)
    text = path.read_text()
    for old, new in pairs:
        assert text.count(old) == 1, (str(path), text.count(old), old)
        text = text.replace(old, new)
    path.write_text(text)


def add(path, snippet):
    path = pathlib.Path(path)
    path.write_text(path.read_text() + (HERE / snippet).read_text())


add("crates/vtop-broker/tests/group_commit.rs", "group_commit_review2.rs")
add("crates/vtop-kafka/tests/shared_producer.rs", "shared_producer_review2.rs")
edit("crates/vtop-kafka/tests/shared_producer.rs", [
    ('dir.path().join("range.active")', "dir.path().join(review2_first_file())"),
    ("            SegmentConfig::default(),\n", "            review2_v1_config(),\n"),
    ("            SegmentConfigV2::default(),\n", "            review2_v2_config(),\n"),
])
if "suggested" in sys.argv[1:]:
    edit("crates/vtop-kafka/src/native.rs", [
        ("    held: Option<u64>,", "    held: std::collections::BTreeSet<u64>,"),
        ("failed.held = None;", "failed.held.clear();"),
        ("failed.held == Some(set.start)", "failed.held.contains(&set.start)"),
        ("failed.held = Some(failed.held.map_or(set.start, |held| held.min(set.start)));",
         "failed.held.retain(|held| *held < set.start);\n"
         "        failed.held.insert(set.start);\n"
         "        if failed.held.len() > MAX_FAILED_SETS {\n"
         "            failed.held.pop_first();\n"
         "        }"),
    ])
    edit("crates/vtop-broker/src/lib.rs", [
        ("                        &state.segment,\n                        producer_id,\n                        producer_epoch,\n                    ) =>",
         "                        &state.segment,\n                        producer_id,\n                        producer_epoch,\n"
         "                        records.last().map_or(0, |record| record.sequence),\n                    ) =>"),
        ("        stored_id: Uuid,\n        stored_epoch: u64,\n    ) -> bool {\n"
         "        let needed = log\n"
         "            .remembered_offsets(stored_id, stored_epoch)\n"
         "            .map_or_else(|| log.next_offset(), |(oldest, _)| oldest);\n",
         "        stored_id: Uuid,\n        stored_epoch: u64,\n        last: u64,\n    ) -> bool {\n"),
        (".is_some_and(|mark| mark.get() >= needed)",
         ".is_some_and(|mark| log.first_sequence_from(stored_id, stored_epoch, mark.get()) > last)"),
        ("fn commit_the_log(&self, fencing_epoch: u64)", "fn commit_the_log(&self, fencing_epoch: u64, newest: Option<u64>)"),
        ("        let last = match self.read_for_a_follower(end - 1, 1, true) {\n"
         "            CatchUpRead::Appends(last) => last,\n"
         "            CatchUpRead::Unavailable(why) => return Err(NotCommitted::Waits(why)),\n",
         "        let (last, end) = match self.read_for_a_follower(end - 1, 1, true) {\n"
         "            CatchUpRead::Appends(last) => (last, end),\n"
         "            // A v1 log does not name its last producer. The one that asks is\n"
         "            // known, and a log up to its newest record is enough for it.\n"
         "            CatchUpRead::Unavailable(why) => {\n"
         "                match newest.map(|at| (self.read_for_a_follower(at, 1, true), at + 1)) {\n"
         "                    Some((CatchUpRead::Appends(last), end)) => (last, end),\n"
         "                    _ => return Err(NotCommitted::Waits(why)),\n"
         "                }\n"
         "            }\n"),
        ("        let committed = self.commit_the_log(batch[0].request.fencing_epoch);\n",
         "        let newest = match problem {\n"
         "            vtop_log::LogError::SequenceBelowWindow {\n"
         "                producer_id,\n"
         "                producer_epoch,\n"
         "                ..\n"
         "            } => {\n"
         "                let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());\n"
         "                let remembered = state.segment.remembered_offsets(*producer_id, *producer_epoch);\n"
         "                remembered.map(|(_, newest)| newest)\n"
         "            }\n"
         "            _ => None,\n"
         "        };\n"
         "        let committed = self.commit_the_log(batch[0].request.fencing_epoch, newest);\n"),
    ])

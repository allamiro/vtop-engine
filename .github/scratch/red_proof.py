#!/usr/bin/env python3
"""Show that each new test fails without the handling it is for.

Each entry takes one piece of handling out of the source, builds, runs the tests
that guard it, and wants every one of them to FAIL. The source must still
compile: a build error proves nothing. `--check` only looks whether every piece
is found exactly once. `--shard I/N` runs a part.
"""

import argparse
import re
import subprocess
import sys
from pathlib import Path

BACKUP = "crates/vtop-meta/src/storage/backup.rs"
SNAPSHOT = "crates/vtop-meta/src/storage/snapshot.rs"
BACKUPS = "crates/vtop-meta/src/raft/backups.rs"
CONSENSUS = "crates/vtop-meta/src/raft/consensus.rs"
ADMIN = "crates/vtop-meta/src/transport/admin.rs"
ENV = "crates/vtop-log/src/env.rs"
DIR = "crates/vtop-node/src/backup_dir.rs"
BOTH = "crates/vtop-node/src/colocated.rs"
META_NODE = "crates/vtop-node/src/meta_node.rs"
CLI = "crates/vtop-cli/src/meta_backup.rs"
HARD = "crates/vtop-meta/tests/start_from_a_snapshot.rs"

META = ["-p", "vtop-meta", "--lib"]
THREE = ["-p", "vtop-meta", "--test", "raft_three_node"]
ALONE = ["-p", "vtop-meta", "--test", "start_from_a_snapshot"]
LOG = ["-p", "vtop-log", "--lib"]
NODE = ["-p", "vtop-node", "--bin", "vtop-node"]
CTL = ["-p", "vtop-cli", "--no-default-features", "--test", "meta_backup"]

WHOLE = "a_backup_is_written_verified_and_a_bad_copy_is_refused"
OPERATORS = "a_backup_is_for_operators_and_every_outcome_is_recorded"
PAST = "a_backup_walks_past_a_node_that_predates_it_and_waits"
KILLED = "a_process_killed_in_the_middle_of_a_write_leaves_no_backup"
STARTS = "a_node_starts_while_the_disk_for_backups_does_not_answer"
LINK = "a_symlink_into_the_data_is_found"
DIRECTORY = "the_backup_directory_is_absolute_and_away_from_the_data"

# name, [(file, old, new)], [(cargo target, [tests])]
ENTRIES = [
    (
        "the term beside a snapshot is not below its own",
        [(HARD, "    put_snapshot(dir.path(), 7, None);\n", "    put_snapshot(dir.path(), 7_000, None);\n")],
        [(ALONE, ["the_log_id_of_the_membership_may_be_missing"])],
    ),
    (
        "a former leader that is cut off is refused",
        [(CONSENSUS, "        self.membership_fence()\n            .await\n            .map_err(|error| match error {\n                redirect", "        Ok::<(), ConsensusError>(())\n            .map_err(|error| match error {\n                redirect")],
        [(THREE, ["a_leader_that_is_cut_off_writes_no_backup", "a_backup_is_written_by_the_leader_and_holds_what_was_acknowledged"])],
    ),
    (
        "the snapshot has its name after the description",
        [
            (BACKUP, "        let contents = contents_of(&path, written.bytes())?;\n", "        let contents = contents_of(&path, written.bytes())?;\n        written.publish()?;\n"),
        ],
        [(META, ["a_crash_anywhere_leaves_no_backup_that_is_not_whole"])],
    ),
    (
        "the snapshot is written under another name first",
        [(BACKUP, "            unfinished(&file_name),\n            path.clone(),\n", "            path.clone(),\n            path.clone(),\n")],
        [(META, ["a_crash_anywhere_leaves_no_backup_that_is_not_whole", KILLED])],
    ),
    (
        "a failed backup takes its description away",
        [(BACKUP, "            if matches!(env.storage.exists(&path), Ok(false)) {", "            if false {")],
        [(META, ["a_full_disk_leaves_nothing_behind"])],
    ),
    (
        "the directory has a limit",
        [(BACKUP, ">= self.max_files {", ">= u32::MAX {")],
        [(META, ["a_full_directory_is_refused_and_nothing_is_deleted"])],
    ),
    (
        "unfinished backups count",
        [(BACKUP, "held.finished.saturating_add(held.unfinished) >=", "held.finished >=")],
        [(META, ["a_full_directory_is_refused_and_nothing_is_deleted"])],
    ),
    (
        "a backup of a newer release is not called damaged",
        [(BACKUP, "    if summary.feature_level > SUPPORTED_FEATURE_LEVEL {", "    if false {")],
        [(META, ["a_backup_above_this_builds_level_is_of_a_newer_release"])],
    ),
    (
        "only the owner reads a backup",
        [(ENV, "mode(&mut options, 0o600)", "mode(&mut options, 0o644)")],
        [(LOG, ["a_private_file_is_new_and_only_its_owner_reads_it"]), (META, ["only_the_owner_reads_a_backup"])],
    ),
    (
        "one backup at a time",
        [(BACKUPS, "            let _running = match running.try_lock() {", "            let running = Arc::new(Mutex::new(()));\n            let _running = match running.try_lock() {")],
        [(META, ["writes_go_on_during_a_backup_and_a_second_one_waits_for_nothing"])],
    ),
    (
        "the store is not locked while the file is written",
        [(BACKUPS, "            let written = dir.write(&env, node_id, || {\n                store.with_storage(|storage| storage.encode_snapshot())\n            })?;", "            let guard = store.lock();\n            let written = dir.write(&env, node_id, || guard.storage.encode_snapshot())?;\n            drop(guard);")],
        [(META, ["writes_go_on_during_a_backup_and_a_second_one_waits_for_nothing"])],
    ),
    (
        "operators only",
        [(ADMIN, "    if let Err(refusal) = authorizer.authorize_cluster(identity) {\n        record.outcome = crate::audit::AuditOutcome::Refused;\n        record.reason = Some(format!(\"{}; no backup", "    if let (true, Err(refusal)) = (false, authorizer.authorize_cluster(identity)) {\n        record.outcome = crate::audit::AuditOutcome::Refused;\n        record.reason = Some(format!(\"{}; no backup")],
        [(META, [OPERATORS])],
    ),
    (
        "the audit record of a backup",
        [(ADMIN, "                (\"bytes\", done.bytes.to_string()),\n            ];\n            crate::audit::emit(&record);", "                (\"bytes\", done.bytes.to_string()),\n            ];")],
        [(META, [OPERATORS])],
    ),
    (
        "the walk past a node that predates the request",
        [(ADMIN, "self.round_trip_past_older(request, decode, predates_backup_request);", "self.round_trip_past_older(request, decode, |_| false);")],
        [(META, [PAST])],
    ),
    (
        "a backup takes its time",
        [(ADMIN, "        if request.kind == KIND_ADMIN_BACKUP_REQ {\n            return self", "        if false {\n            return self")],
        [(META, [PAST])],
    ),
    (
        "what a broken connection may mean",
        [(ADMIN, "let then = if request.kind == KIND_ADMIN_BACKUP_REQ {", "let then = if false {")],
        [(META, ["a_backup_whose_connection_breaks_may_have_been_written"])],
    ),
    (
        "the directory has its description before the snapshot has its name",
        [(BACKUP, "sync_parent(env.storage.as_ref(), &described).and_then(|()| written.publish())", "written.publish()")],
        [(META, ["whatever_part_of_it_reached_the_disk_no_backup_is_without_its_description"])],
    ),
    (
        "an error after the name says so",
        [(BACKUP, "            return Err(BackupError::MayBeThere { path, source });", "            return Err(source.into());")],
        [(META, ["a_full_disk_leaves_nothing_behind", "an_error_after_the_backup_has_its_name_says_that_it_may_be_there"])],
    ),
    (
        "no second node is asked when the connection broke",
        [(ADMIN, "if request.kind == KIND_ADMIN_BACKUP_REQ && is_broken(&error) =>", "if false && is_broken(&error) =>")],
        [(META, ["a_backup_whose_connection_breaks_may_have_been_written"])],
    ),
    (
        "the wait for a backup has an end",
        [(ADMIN, "        match tokio::time::timeout(limit, answer).await {", "        match tokio::time::timeout(limit * 100_000, answer).await {")],
        [(META, ["a_backup_that_is_never_answered_ends_the_wait"])],
    ),
    (
        "the paths alone show a directory in the data",
        [(DIR, "        refuse_within_each_other(path, &self.data_dirs(), without_dots)?;\n", "")],
        [(NODE, [DIRECTORY])],
    ),
    (
        "a path with dots is judged by where it leads",
        [(DIR, "                plain.pop();\n", "                plain.push(component);\n")],
        [(NODE, [DIRECTORY])],
    ),
    (
        "a symlink into the data is found",
        [(DIR, "    refuse_within_each_other(backups, data_dirs, resolved)?;\n", "")],
        [(NODE, [LINK])],
    ),
    (
        "the directory of the data role counts",
        [(DIR, "            .chain(data_role)", "            .chain(data_role.take(0))")],
        [(NODE, [LINK, "the_backups_are_not_in_the_directory_of_the_data_role"])],
    ),
    (
        "a node with both roles says where the data role has its directory",
        [(BOTH, "    config.meta.data_role_dir = Some(config.data.data_dir.clone());", "    config.meta.data_role_dir = None;")],
        [(NODE, ["the_backups_are_not_in_the_directory_of_the_data_role"])],
    ),
    (
        "the start does not wait for a disk that does not answer",
        [(DIR, "tokio::time::timeout(patience, &mut answered)", "tokio::time::timeout(patience * 10_000, &mut answered)")],
        [(NODE, [STARTS])],
    ),
    (
        "a late answer makes the directory usable",
        [(DIR, "                    node.set_backup_dir(dir);\n", "")],
        [(NODE, [STARTS])],
    ),
    (
        "a late answer that is no good is said",
        [(DIR, "node.refuse_backups(format!(\"{why}. Correct it and restart the node\"));", "drop((node, why));")],
        [(NODE, [STARTS])],
    ),
    (
        "the node hands the directory on",
        [(META_NODE, "        backups.hand_to(&node.consensus);", "        drop(backups);")],
        [(NODE, ["a_node_writes_backups_where_it_is_configured_to_and_survives_a_full_disk"])],
    ),
    (
        "the description must be of the file",
        [(CLI, "        if said[name] != is {", "        if false {")],
        [(CTL, [WHOLE])],
    ),
    (
        "all of the description is compared",
        [(CLI, "        if said[name] != is {", "        if [\"bytes\", \"blake3\", \"cluster_id\", \"last_index\", \"last_term\"].contains(&name) && said[name] != is {")],
        [(CTL, [WHOLE])],
    ),
    (
        "the kind of the description",
        [(CLI, "    if said[\"kind\"] != BACKUP_DESCRIPTION_KIND {", "    if false && said[\"kind\"] != BACKUP_DESCRIPTION_KIND {")],
        [(CTL, [WHOLE])],
    ),
    (
        "a description has a largest size",
        [(CLI, "    if text.len() as u64 > MAX_DESCRIPTION_BYTES {", "    if false {")],
        [(CTL, [WHOLE])],
    ),
    (
        "a description is a regular file",
        [(CLI, "    if !is_regular(path)? {", "    if false && !is_regular(path)? {")],
        [(CTL, [WHOLE])],
    ),
    (
        "an older node is named as the reason",
        [(CLI, "            let why = if predates_backup_request(&error) {", "            let why = if false {")],
        [(CTL, ["a_node_that_predates_backups_is_named_as_the_reason"])],
    ),
    (
        "the client's audit record",
        [(CLI, "    crate::audit::record_best_effort(&event);\n", "    drop(event);\n")],
        [(CTL, [WHOLE])],
    ),
]


def apply(edits):
    """Apply `edits` and return the sources as they were."""
    before = {}
    for path, old, new in edits:
        text = Path(path).read_text()
        before.setdefault(path, text)
        found = text.count(old)
        if found != 1:
            restore(before)
            raise SystemExit(f"{path}: found {found} times, wanted once:\n{old}")
        Path(path).write_text(text.replace(old, new))
    return before


def restore(before):
    for path, text in before.items():
        Path(path).write_text(text)


def cargo(target, *args):
    command = ["cargo", "test", "--locked", *target, *args]
    return subprocess.run(
        command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=1500
    )


def prove(name, edits, runs):
    """What is wrong with the proof, or nothing."""
    wrong = []
    before = apply(edits)
    try:
        for target, tests in runs:
            built = cargo(target, "--no-run")
            if built.returncode != 0:
                print(built.stdout[-6000:])
                wrong.append(f"{name}: does not build")
                continue
            for test in tests:
                ran = cargo(target, "--", test)
                failed = re.search(rf"^test \S*{test} \.\.\. FAILED$", ran.stdout, re.M)
                # The test's own, or else the last one: a test may make a thread or a
                # sync panic on purpose, and its threads may panic after it.
                own = rf"thread '\S*{test}'.* panicked at .*(?:\n.*){{0,4}}"
                reasons = re.findall(own, ran.stdout) or re.findall(
                    r"panicked at .*(?:\n.*){0,4}", ran.stdout
                )
                print(f"  {test}: {'red' if failed else 'NOT RED'}")
                if failed:
                    print("    " + (reasons[-1] if reasons else "").replace("\n", "\n    "))
                else:
                    print(ran.stdout[-3000:])
                    wrong.append(f"{name}: {test} did not fail")
    finally:
        restore(before)
    return wrong


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--shard", default="0/1")
    parser.add_argument("--only", default="", help="the entries that tests of these names guard, with commas")
    args = parser.parse_args()
    if args.check:
        for name, edits, _ in ENTRIES:
            restore(apply(edits))
        print(f"{len(ENTRIES)} entries apply")
        return
    index, count = (int(part) for part in args.shard.split("/"))
    wrong = []
    chosen = [e for e in ENTRIES if any(name in str(e[2]) for name in args.only.split(","))]
    if not chosen:
        sys.exit(f"no entry has a test like {args.only}")
    for name, edits, runs in chosen[index::count]:
        print(f"== without: {name}", flush=True)
        wrong += prove(name, edits, runs)
        sys.stdout.flush()
    for problem in wrong:
        print(f"::error::{problem}")
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()

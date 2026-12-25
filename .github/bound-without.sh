# Take one fix out at a time; the test named must fail with LOST. Then all of them must pass.
set -u
bad=0
must_fail() { # cargo arguments, part, test, message
  test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $2"; bad=1; return; }
  echo "== without $2"; git diff crates | grep '^[-+] '
  timeout 1500 cargo test --locked $1 --no-fail-fast > out.txt 2>&1
  grep -Eq "^test (.*::)?$3 ... FAILED" out.txt && grep -qE "$4" out.txt && echo "ok: $3 fails without: $2" || { echo "PASSES OR FAILS FOR ANOTHER REASON WITHOUT $2: $3"; tail -n 40 out.txt; bad=1; }
  grep -E '^test .*(FAILED|ok)$|^error|LOST' out.txt | cut -c1-300
  git checkout -q -- crates
}
python3 - <<'P'
p='crates/vtop-log/src/segment.rs'; s=open(p).read()
a="        sync_parent(env.storage.as_ref(), &path)?;\n        if scan.truncated_bytes > 0 {\n"
assert s.count(a)==1; open(p,'w').write(s.replace(a,"        if scan.truncated_bytes > 0 {\n            sync_parent(env.storage.as_ref(), &path)?;\n"))
P
must_fail "-p vtop-log --test held_after_a_restart" "the directory sync at an open" what_a_restarted_process_holds_survives_a_power_loss 'LOST:'
python3 - <<'P'
p='crates/vtop-log/src/segment.rs'; s=open(p).read()
a="        sync_parent(env.storage.as_ref(), &path)?;\n        if scan.truncated_bytes > 0 {\n"
assert s.count(a)==1; open(p,'w').write(s.replace(a,"        if scan.truncated_bytes > 0 {\n            sync_parent(env.storage.as_ref(), &path)?;\n"))
P
must_fail "-p vtop-broker --test restarted_follower" "the directory sync, seen by the leader" a_restarted_follower_acknowledges_only_what_a_power_loss_leaves 'LOST:'
sed -i 's/^                file\.write_all(&read\[\.\.keep\])?;$//' crates/vtop-meta/src/storage/log.rs
must_fail "-p vtop-meta --test storage_crash_sweep" "the tail chunk written again" what_a_restarted_node_answers_from_survives_a_power_loss 'chunk header checksum mismatch'
sed -i 's/persisted\.is_some() && marker\.sync_name()\.is_ok();/persisted.is_some();/' crates/vtop-broker/src/fencing_epochs.rs
must_fail "-p vtop-broker --lib a_mark_that_was" "the sync of the broken mark, once" a_mark_that_was_read_back_is_on_disk_before_a_record_is_taken 'LOST:'
# An entry whose fsync failed and that could not be cut out, apart from the header of a chunk.
python3 - <<'P'
p='crates/vtop-meta/src/storage/log.rs'; s=open(p).read()
a="                file.write_all(&read[..keep])?;\n"
assert s.count(a)==1; open(p,'w').write(s.replace(a,"                file.write_all(&read[..keep.min(CHUNK_HEADER_BYTES as usize)])?;\n"))
P
must_fail "-p vtop-meta --test storage_crash_sweep" "the entries written again, only the header is" what_a_restarted_node_answers_from_survives_a_power_loss 'LOST:|does not open'
# The error of a read, taken for what the mark says.
sed -i 's/let persisted = marker\.read()\.unwrap_or_else(|_| marker\.at_open\.clone());/let persisted = marker.read().unwrap_or_else(|error| Some(error.to_string()));/' crates/vtop-broker/src/fencing_epochs.rs
must_fail "-p vtop-broker --lib a_whole_history" "the open's answer when the read fails" a_whole_history_gets_no_mark_from_a_disk_that_cannot_be_read 'panicked'
# The open as it was: it sets the length to what it read, and compares nothing.
sed -i 's/^                if now != read {$/                if false \&\& now != read {/; s/^                if keep < read\.len() {$/                if true || keep < read.len() {/' crates/vtop-meta/src/storage/log.rs
must_fail "-p vtop-meta --lib a_second_process" "the look at what another process wrote" a_second_process_takes_back_nothing_the_running_one_wrote 'LOST:'
python3 - <<'P'
p='crates/vtop-log/src/segment_set.rs'; s=open(p).read()
i=s.index("fn finish_pending_retention("); a="        env.storage\n            .sync_dir(directory)\n            .map_err(|source| io_error(directory, source))?;\n        finish_retention("
j=s.index(a,i); open(p,'w').write(s[:j]+"        finish_retention("+s[j+len(a):])
P
must_fail "-p vtop-log --test unfinished_marker" "the sync of the retention marker" a_marker_is_on_the_disk_before_a_file_it_names_is_deleted 'NOT SYNCED: range.retention-intent'
exit $bad

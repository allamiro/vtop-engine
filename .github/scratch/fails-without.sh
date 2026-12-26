#!/usr/bin/env bash
# The new tests pass on this commit, and fail with the code they are for
# taken out. Green when both hold.
set -u
bad=0
passes() { # cargo arguments, tests
  local args=$1; shift
  # shellcheck disable=SC2086
  cargo test --locked --no-fail-fast $args > out.txt 2>&1 || { tail -n 80 out.txt; exit 1; }
  for t in "$@"; do
    if grep -Eq "^test (.*::)?$t \.\.\. ok" out.txt; then echo "passes: $t"; else echo "DID NOT RUN: $t"; exit 1; fi
  done
}
fails() { # patch, cargo arguments, message, tests
  local patch=$1 args=$2 message=$3; shift 3
  git apply ".github/scratch/$patch" || { echo "DOES NOT APPLY: $patch"; exit 1; }
  # shellcheck disable=SC2086
  cargo test --locked --no-fail-fast $args > out.txt 2>&1
  if grep -qE '^error(\[|: could not compile)' out.txt; then echo "DOES NOT COMPILE with $patch"; tail -n 60 out.txt; bad=1; fi
  for t in "$@"; do
    if grep -Eq "^test (.*::)?$t \.\.\. FAILED" out.txt; then echo "ok, fails with $patch: $t"; else echo "DOES NOT FAIL with $patch: $t"; bad=1; fi
  done
  if grep -qE "$message" out.txt; then echo "ok, says: $message"; else echo "FAILS FOR ANOTHER REASON with $patch"; tail -n 60 out.txt; bad=1; fi
  grep -E 'panicked' -A3 out.txt | cut -c1-300 | head -40
  git checkout -q -- crates
}
digest=a_newer_digest_is_newer_whatever_else_it_changed
cursor=a_newer_cursor_is_newer_whatever_else_it_changed
session=a_newer_session_is_refused_and_its_upload_is_aborted_not_orphaned
passes "-p vtop-cli --lib a_newer_" $digest $cursor
passes "-p vtop-upload --test multipart_resume a_newer_session" $session
fails readers-before.patch "-p vtop-cli --lib a_newer_" 'ledger digest d: |scrub cursor c is not a cursor' $digest $cursor
fails multipart-before.patch "-p vtop-upload --test multipart_resume a_newer_session" 'unsupported multipart session schema 2' $session
fails multipart-orphan.patch "-p vtop-upload --test multipart_resume a_newer_session" 'a newer session is not resumed' $session
exit $bad

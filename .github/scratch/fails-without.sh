#!/usr/bin/env bash
# The new tests pass on this commit, and each fails, for its own reason, with
# the code it is for taken out. Green when both hold.
set -u
bad=0
HERE=.github/scratch
# The commit the stack begins at: origin/main without any of it.
BASE="$(git rev-parse HEAD~6)"

# check <how> <cargo test arguments> <test=text its failure has>...
#   how: "pass", "patch:FILE", or "base:FILE FILE" (these files as on main)
check() {
  local how=$1 args=$2 pair t message
  shift 2
  echo "== $how: cargo test $args"
  case "$how" in
    patch:*) git apply "$HERE/${how#patch:}" || { echo "DOES NOT APPLY"; exit 1; } ;;
    base:*)
      # shellcheck disable=SC2086
      git checkout -q "$BASE" -- ${how#base:} || exit 1 ;;
  esac
  # shellcheck disable=SC2086
  cargo test --locked --no-fail-fast $args > out.txt 2>&1
  local rc=$?
  if grep -qE '^error(\[|: could not compile)' out.txt; then echo "DOES NOT COMPILE"; tail -n 60 out.txt; bad=1; fi
  if [[ $how == pass && $rc -ne 0 ]]; then echo "EXIT $rc"; tail -n 80 out.txt; bad=1; fi
  for pair in "$@"; do
    t=${pair%%=*} message=${pair#*=}
    if [[ $how == pass ]]; then
      if grep -Eq "^test (.*::)?$t \.\.\. ok" out.txt; then echo "passes: $t"; else echo "DID NOT PASS: $t"; bad=1; fi
      continue
    fi
    if ! grep -Eq "^test (.*::)?$t \.\.\. FAILED" out.txt; then echo "DOES NOT FAIL: $t"; bad=1; continue; fi
    # The test's own part of the failure output.
    if awk -v t="$t" '/^---- .* stdout ----$/ { on = ($2 == t || $2 ~ ("::" t "$")) } /^failures:$/ { on = 0 } on' out.txt \
      | tee one.txt | grep -qF -- "$message"; then
      echo "ok, fails: $t: $message"
    else
      echo "FAILS FOR ANOTHER REASON: $t"; head -c 1500 one.txt; bad=1
    fi
  done
  git checkout -q HEAD -- crates
}

digest='a_newer_digest_is_newer_whatever_else_it_changed=ledger digest d: '
cursor='a_newer_cursor_is_newer_whatever_else_it_changed=scrub cursor c is not a cursor'
readers="-p vtop-cli --lib a_newer_"
check pass "$readers" "$digest" "$cursor"
check patch:readers-before.patch "$readers" "$digest" "$cursor"

old="base:crates/vtop-upload/src/multipart.rs crates/vtop-cli/src/engine.rs"
upload=(
  'a_session_file_that_can_never_be_read_is_set_aside=both are kept'
  'a_newer_session_is_set_aside_and_the_object_goes_on=the object waits for the file'
  'a_session_that_is_not_this_uploads_is_set_aside_and_not_aborted=the object waits for the file'
  "an_upload_that_could_not_be_aborted_is_left_to_the_sweep=the upload's id is kept"
)
check pass "-p vtop-upload --test multipart_resume" "${upload[@]}" a_damaged_session_file_is_replaced_by_a_new_upload=
check "$old" "-p vtop-upload --test multipart_resume" "${upload[@]}"
check patch:overwrite-and-abort.patch "-p vtop-upload --test multipart_resume" \
  'a_session_file_that_can_never_be_read_is_set_aside=both are kept' \
  "a_session_that_is_not_this_uploads_is_set_aside_and_not_aborted=the other object's upload was still there to resume"
engine='a_session_file_that_cannot_be_used_holds_no_source=file, refused: the source is held'
check pass "-p vtop-cli --test multipart_resume a_session_file_that" "$engine"
check "$old" "-p vtop-cli --test multipart_resume a_session_file_that" "$engine"
way='a_session_in_the_way_is_kept_for_the_replay=the session was deleted'
check pass "-p vtop-cli --lib a_session_in_the_way" "$way"
check patch:engine-aborts-it.patch "-p vtop-cli --lib a_session_in_the_way" "$way"
none=a_process_out_of_descriptors_keeps_the_session_and_orphans_no_upload
out="-p vtop-upload --test session_out_of_descriptors"
check pass "$out" "$none="
check patch:save-without-abort.patch "$out" "$none=an upload is orphaned"
check patch:no-look-for-the-file.patch "$out" "$none=the file is kept"
check patch:session-parts-before.patch "$out" "$none=setting multipart session"
parts=(
  'a_newer_session_is_newer_whatever_else_it_changed=Err(Damaged('
  'only_an_error_that_passes_by_itself_leaves_the_file_to_the_next_attempt=code: 24'
  'a_lost_upload_whose_session_file_cannot_be_read_or_moved_says_what_to_do=setting multipart session'
  'a_pass_of_the_sweep_logs_the_files_it_cannot_read_once=left: 4'
  'a_failed_abort_of_a_session_without_a_digest_is_logged=left: 0'
)
check pass "-p vtop-upload --lib multipart::" "${parts[@]}"
check patch:session-parts-before.patch "-p vtop-upload --lib multipart::" "${parts[@]}"

receipt='a_receipt_refuses_duplicate_keys_fractions_oversize_and_says_when_it_is_newer=verification receipt is malformed'
check pass "-p vtop-core --test verification_receipt" "$receipt"
check patch:receipt-decode-first.patch "-p vtop-core --test verification_receipt" "$receipt"
exit $bad

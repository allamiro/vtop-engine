#!/usr/bin/env bash
# The digests-audit cell (#743): the prune digest, the audit trail and the
# scrub cursor across a release and this build. ledger-scenario.sh makes them:
# `prune-ledger` writes a digest (a copy of the ledger's schema that outlives
# the ledger) and, from v0.10.0 on, two `audit_events` rows and the same
# records in the audit file, and a scrub stopped after one batch leaves its
# cursor.
#
#   upgrade  the released vtopctl writes them; this build's `audit-coverage`
#            and `scrub` read the digest and `audit verify` and `audit list`
#            read the audit chain, `audit list --file` reads the audit file,
#            and `scrub --cursor-file` finishes the pass;
#   forward  this build writes them; the released vtopctl reads the digest
#            (`audit-coverage`, and `scrub` where the release has it) and
#            the chain and the audit file (`audit`, where it has it), and
#            finishes the pass from the cursor.
#
# What a release has is decided by its tag: `scrub` from v0.8.0, `audit` from
# v0.10.0. A step an older release cannot take is left out. This build has both
# commands, whatever the release, or the cell fails; it does not pass with less
# checked. Every command that runs must exit 0, report
# PASSED, and the audit list must show the prune; or, where expected.yaml says
# `refuse`, the first command that fails must print the message and leave the
# ledger exactly as it was.
#
# Usage: digests-audit.sh <tag> <direction> <expect> <released-bin-dir> <head-bin-dir> <workdir> [message]
set -euo pipefail
[[ $# -ge 6 ]] || { echo "usage: digests-audit.sh <tag> <direction> <expect> <released-bin-dir> <head-bin-dir> <workdir> [message]" >&2; exit 2; }
TAG="$1" DIRECTION="$2" EXPECT="$3" RELEASED="$4/vtopctl" HEAD="$5/vtopctl" WORKDIR="$6"
MESSAGE="${7:-}"
CELL=digests-audit
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/compat/cells/lib.sh
source "$here/lib.sh"

case "$EXPECT" in
  pass | refuse) ;;
  *) fail "the digests-audit cell expects pass or refuse, not $EXPECT" ;;
esac
for command in scrub audit; do
  has_command "$HEAD" "$command" || fail "this build has no $command command"
done
release_has_scrub="" release_has_audit=""
if at_least v0.8.0; then release_has_scrub=1; fi
if at_least v0.10.0; then release_has_audit=1; fi
DIR="$WORKDIR/ledger"
rm -rf "$DIR"
mkdir -p "$WORKDIR"

case "$DIRECTION" in
  upgrade) writer="$RELEASED" reader="$HEAD" ;;
  forward) writer="$HEAD" reader="$RELEASED" ;;
  *) fail "no direction $DIRECTION" ;;
esac

(umask 022 && LEDGER_SCENARIO_NODE_FILES=1 "$here/../ledger-scenario.sh" "$writer" "$DIR") > /dev/null 2> "$WORKDIR/scenario.log" \
  || { cat "$WORKDIR/scenario.log" >&2; fail "the writer could not make the ledger and its digest"; }
if [[ "$DIRECTION" == upgrade ]]; then
  adopt_ledger "$HEAD" "$DIR"
fi
require_ledger "$DIR" "the writer"
ls "$DIR"/state.db.ledger-digests/ledger-digest-*.jsonl > /dev/null \
  || fail "prune-ledger wrote no digest"
digest_rows="$(cat "$DIR"/state.db.ledger-digests/ledger-digest-*.jsonl | grep -c '"batch_id"' || true)"
[[ "$digest_rows" -ge 1 ]] || fail "the digest holds no rows"
if [[ "$DIRECTION" == forward ]]; then
  # The reader must meet what this build adds to a digest row (#626): the
  # `sealed_at` key, which a release before it ignores as an unknown field.
  grep -q '"sealed_at"' "$DIR"/state.db.ledger-digests/ledger-digest-*.jsonl \
    || fail "this build's digest rows carry no sealed_at, so the release is not tested on it"
fi

ledger_before="$(ledger_digest "$DIR/state.db")"
refused=""
ran=""

# step <name> <must-contain> <command...>: run it unless an earlier step was
# refused. A non-zero exit is a refusal (judged below); a zero exit must
# print <must-contain>.
step() {
  local name="$1" needle="$2"
  shift 2
  [[ -z "$refused" ]] || return 0
  run "$name" "$@"
  if [[ "$RC" -ne 0 ]]; then
    refused="$name"
    return 0
  fi
  grep -qE -- "$needle" "$WORKDIR/logs/$name.log" \
    || { sed 's/^/    /' "$WORKDIR/logs/$name.log" >&2; fail "$name exited 0 without '$needle' in its output"; }
  ran="$ran $name"
}

step reader-audit-coverage 'coverage audit PASSED' "$reader" audit-coverage --config "$DIR/good.yaml"
if [[ -z "$refused" ]]; then
  grep -qE "from [1-9][0-9]* digest file" "$WORKDIR/logs/reader-audit-coverage.log" \
    || { cat "$WORKDIR/logs/reader-audit-coverage.log" >&2; fail "audit-coverage did not read the digest"; }
fi
if [[ "$DIRECTION" == upgrade || -n "$release_has_scrub" ]]; then
  step reader-scrub 'scrub PASSED' "$reader" scrub --config "$DIR/good.yaml"
fi
# The audit chain exists from v0.10.0, so it needs a writer and a reader that
# both have it.
if [[ -n "$release_has_audit" ]]; then
  step reader-audit-verify 'verdict: PASSED' "$reader" audit verify --config "$DIR/good.yaml"
  step reader-audit-list 'ledger\.prune' "$reader" audit list --config "$DIR/good.yaml"
  [[ -s "$DIR/audit.jsonl" ]] || fail "the writer wrote no audit file"
  step reader-audit-file 'ledger\.prune' "$reader" audit list --file "$DIR/audit.jsonl"
else
  log "the release has no audit chain (it starts with v0.10.0): not checked"
fi

# The scrub cursor exists from v0.8.0. The reader resumes after the batch the
# writer stopped at and finishes the writer's pass.
if [[ -n "$release_has_scrub" ]]; then
  cursor="$DIR/scrub.cursor"
  [[ -s "$cursor" ]] || fail "the writer left no scrub cursor"
  after="$(python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["after"])' "$cursor")"
  step reader-scrub-cursor "\"resumed_after\": ?\"$after\"" \
    "$reader" --json scrub --config "$DIR/good.yaml" --cursor-file "$cursor"
  if [[ -z "$refused" ]]; then
    python3 -I - "$cursor" << 'PY' || fail "the reader did not finish the writer's pass: $(cat "$cursor")"
import json, sys
cursor = json.load(open(sys.argv[1]))
sys.exit(0 if cursor["after"] is None and cursor["passes_completed"] == 1 else 1)
PY
  fi
else
  log "the release has no scrub (it starts with v0.8.0): the cursor is not checked"
fi

case "$EXPECT" in
  pass)
    if [[ -n "$refused" ]]; then
      sed 's/^/    /' "$WORKDIR/logs/$refused.log" >&2
      fail "$refused exited non-zero; expected pass"
    fi
    log "ok: $digest_rows digested row(s) read by:$ran"
    ;;
  refuse)
    [[ -n "$refused" ]] || fail "expected a refusal and every command passed"
    grep -qE -- "$MESSAGE" "$WORKDIR/logs/$refused.log" \
      || { sed 's/^/    /' "$WORKDIR/logs/$refused.log" >&2; fail "$refused refused, but its output does not match '$MESSAGE'"; }
    [[ "$(ledger_digest "$DIR/state.db")" == "$ledger_before" ]] \
      || fail "the refusal changed the ledger"
    log "ok: $refused refused with the expected message and changed nothing"
    ;;
  *) fail "the digests-audit cell expects pass or refuse, not $EXPECT" ;;
esac

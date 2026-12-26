# The named tests pass with everything in place. Then each part is taken out,
# and the test named for it must fail. $1 is the list of parts.
set -uo pipefail
bad=0
kind() { [ "$1" = vtop-broker ] && echo "--test group_commit" || { [ "$1" = vtop-node ] && echo "--bin vtop-node" || echo "--lib"; }; }
judge() { # script:part, crate, test, what it says (extended regular expression)
  if [ "$MODE" = names ]; then
    timeout 900 cargo test -p $2 --locked $(kind $2) "$3" >out.txt 2>&1
    if grep -q '^test result: ok. 1 passed' out.txt; then echo "ok: in place: $3"; else echo "BAD: in place: $3 does not pass"; tail -60 out.txt; exit 1; fi
    return
  fi
  python3 ".github/out${1%%:*}.py" "${1#*:}" || { echo "BAD: $1: NOT TAKEN OUT"; bad=1; git checkout -q HEAD -- crates; return; }
  if ! timeout 1800 cargo test -p $2 --locked $(kind $2) --no-run >out.txt 2>&1; then echo "BAD: $1: DOES NOT COMPILE"; tail -40 out.txt; bad=1; git checkout -q HEAD -- crates; return; fi
  timeout 600 cargo test -p $2 --locked $(kind $2) "$3" >out.txt 2>&1
  if ! grep -q '^test result' out.txt; then echo "BAD: $1: HANGS"; tail -40 out.txt; bad=1
  elif grep -q "^test .*$3 .*FAILED" out.txt && grep -qE "$4" out.txt; then echo "ok: $1: $3 fails: $(grep -E "$4" out.txt | head -1)"
  else echo "BAD: $1: expected $3 to fail with [$4]"; grep -A6 'panicked at\|^test ' out.txt; bad=1; fi
  git checkout -q HEAD -- crates
}
for MODE in names out; do . ".github/parts-$1.sh"; done
exit $bad

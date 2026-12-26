#!/usr/bin/env bash
# Every commit of the stack in its turn: the checks that need no build, and for
# the one other commit that changes the engine, clippy and the crate's tests.
set -euo pipefail
head="$(git rev-parse HEAD)"
for back in 5 4 3 2 1; do
  git checkout -q "$head~$back"
  git log -1 --format='== alone: %h %s'
  python -m unittest discover -s scripts/compat/tests > ut.txt 2>&1 || { tail -n 80 ut.txt; exit 1; }
  grep -E '^(Ran|OK)' ut.txt
  python scripts/check-format-registry.py --base "$(git rev-parse "$head~6")"
  python scripts/check-docs-yaml.py
  python scripts/check-release-gate.py
  bash scripts/check-naming.sh
  if [[ $back -eq 3 ]]; then
    cargo clippy --workspace --all-targets --locked -- -D warnings
    cargo test --locked --no-fail-fast -p vtop-cli --lib
  fi
done

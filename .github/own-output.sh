set -euo pipefail
t="cargo test -p vtop-cli --locked --test own_output"
case $1 in
  lint) cargo fmt --all --check; scripts/check-naming.sh
        cargo clippy -p vtop-core -p vtop-adapters -p vtop-cli --all-targets --locked -- -D warnings ;;
  lib)  cargo test -p vtop-core -p vtop-adapters --lib --locked; cargo test -p vtop-cli --locked --test pattern_matches_nothing --test unlistable_sources ;;
  with) $t ;;
  without)
    git checkout -q HEAD~2 -- crates/vtop-adapters crates/vtop-core crates/vtop-cli/src
    if $t 2>&1 | tee out.log; then echo "passes without the change"; exit 1; fi
    grep -q 'test result: FAILED. 0 passed; 4 failed' out.log ;;
esac

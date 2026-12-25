set -euo pipefail
case $1 in
  lint) cargo fmt --all --check; scripts/check-naming.sh
        cargo clippy -p vtop-state -p vtop-cli --all-targets --locked -- -D warnings
        cargo clippy -p vtop-state -p vtop-cli --all-targets --locked --features vtop-cli/postgres,vtop-state/postgres -- -D warnings ;;
  lib)  cargo test -p vtop-state --locked ;;
  with) cargo test -p vtop-state --lib --locked a_row_that_cannot_be_read_is_named
        cargo test -p vtop-cli --lib --locked a_start_says_which_open_rows ;;
  without)
    python3 - <<'P'
p='crates/vtop-cli/src/engine.rs'; s=open(p).read()
a='        self.warn_of_rows_held_by_others(now).await?;\n'; assert s.count(a)==1
open(p,'w').write(s.replace(a,'        if false { self.warn_of_rows_held_by_others(now).await?; }\n'))
p='crates/vtop-state/src/sqlite_store.rs'; s=open(p).read()
a='.map_err(|e| unreadable_row(&batch_id, &e))'; assert s.count(a)==1
open(p,'w').write(s.replace(a,'.map_err(|e| if batch_id.is_empty() { unreadable_row(&batch_id, &e) } else { e })'))
P
    if cargo test -p vtop-state --lib --locked a_row_that_cannot_be_read_is_named 2>&1 | tee a.log; then echo "passes without the change"; exit 1; fi
    grep -q 'a_row_that_cannot_be_read_is_named ... FAILED' a.log
    if cargo test -p vtop-cli --lib --locked a_start_says_which_open_rows 2>&1 | tee b.log; then echo "passes without the change"; exit 1; fi
    grep -q 'still_holds ... FAILED' b.log ;;
esac

set -u; . .github/bf/lib.sh; bad=0
echo "=== main with the fix"
cargo fmt --all --check || bad=1
cargo clippy -p vtop-cli --all-targets --locked -- -D warnings || bad=1
cargo test -p vtop-cli --locked --no-fail-fast --lib --test integration_scrub --test orphan_objects --test surface_snapshot --test audit_trail --test audit_cluster_client --test effective_config || bad=1
bins && { tests "main, fix"; commands "main, fix, debug" "$VTOPCTL"; helps > help.fix; }
guard "main, fix"
echo "=== main without the fix"; unfix
bins && { tests "main, no fix"; helps > help.main; }
wc -l help.main help.fix; grep -c '^##' help.fix; cmp help.main help.fix && echo "HELP is the same, byte for byte" || { bad=1; diff help.main help.fix | head -40; }
echo "=== would the guard test catch it"; git checkout -q HEAD -- crates/vtop-cli/tests/surface_snapshot.rs
o=$(cargo test -p vtop-cli --test surface_snapshot 2>&1) && { echo "GUARD DOES NOT CATCH IT"; bad=1; } || echo "GUARD without the fix: $(grep -aE 'overflowed|panicked' <<<"$o" | head -2)"
exit $bad

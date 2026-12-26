set -u; . .github/bf/lib.sh; bad=0
echo "=== versions of #1306, without the fix: has to overflow"; cp .github/bf/lock.1306 Cargo.lock; unfix
for t in integration_scrub orphan_objects; do o=$(cargo test -p vtop-cli --locked --test $t 2>&1) && { echo "DOES NOT OVERFLOW: $t"; bad=1; } || echo "without the fix $t: $(grep -aE 'overflowed its stack|^error' <<<"$o" | head -3)"; done
echo "=== versions of #1306, with the fix: has to pass"; fix
cargo test -p vtop-cli --locked --no-fail-fast --lib --test integration_scrub --test orphan_objects --test surface_snapshot || bad=1
bins && tests "#1306, fix"
guard "#1306, fix"
exit $bad

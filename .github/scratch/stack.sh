#!/bin/bash
# stack.sh TEST: the stack TEST needs, and the frames at its overflow
sudo apt-get update -q >/dev/null; sudo apt-get install -y -q gdb | tail -2; ulimit -c 0
bin=$(cargo test -p vtop-cli --no-default-features --features failpoints --lib --locked --no-run 2>&1 | sed -nE 's/.*Executable .*\((.*)\)/\1/p')
echo "binary $bin"
for kb in 1536 2048 2560 3072 4096 6144 8192 16384; do
  RUST_MIN_STACK=$((kb * 1024)) "$bin" "$1" > /tmp/out 2>&1 && { echo "passes with $kb KB"; break; } || echo "fails with $kb KB: $(grep -m1 -E 'overflowed|panicked' /tmp/out)"
done
cat > /tmp/frames.py <<'PY_END'
import gdb
f = gdb.newest_frame(); prev = None; rows = []
while f is not None and len(rows) < 400:
    sp = int(f.read_register("rsp"))
    rows.append((sp, f.name() or "?")); f = f.older()
print("FRAMES", len(rows))
for (sp, name), (up, _) in zip(rows, rows[1:]):
    if up - sp > 8192: print(f"{(up - sp) // 1024:6} KB  {name[:230]}")
print("total KB", (rows[-1][0] - rows[0][0]) // 1024)
PY_END
gdb -batch -ex "handle SIGSEGV stop nopass" -ex run -ex "source /tmp/frames.py" --args "$bin" "$1" 2>&1 | tail -120

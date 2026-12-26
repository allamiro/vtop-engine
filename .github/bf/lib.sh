# Measuring only: how much stack a test or a command needs.
export RUST_BACKTRACE=0
SCRUB_T=a_finding_whose_metrics_could_not_be_published_is_found_again
ORPH_T=the_command_lists_pages_and_counts_without_deleting_or_failing
bins() { # sets SCRUB_B ORPH_B VTOPCTL for the tree as it is
  cargo test -p vtop-cli --test integration_scrub --test orphan_objects --no-run --message-format=json 2>build.err > build.json || { tail -40 build.err; return 1; }
  SCRUB_B=$(python3 .github/bf/exe.py integration_scrub); ORPH_B=$(python3 .github/bf/exe.py orphan_objects)
  VTOPCTL=$PWD/target/debug/vtopctl; ls -la "$SCRUB_B" "$ORPH_B" "$VTOPCTL"
}
one() { "$1" --exact "$2" --test-threads=4; }
need() { # smallest RUST_MIN_STACK (KiB, steps of 16) a test passes with
  local lo=128 hi=16384 mid; LAST=2048
  RUST_MIN_STACK=$((hi*1024)) one "$1" "$2" >/dev/null 2>&1 || { echo "NEED $3 $2: fails at $hi KiB too"; return; }
  while [ $((hi-lo)) -gt 16 ]; do mid=$(((lo+hi)/2))
    if RUST_MIN_STACK=$((mid*1024)) one "$1" "$2" >/dev/null 2>&1; then hi=$mid; else lo=$mid; fi; done
  echo "NEED $3 $2: $hi KiB of the 2048 KiB of a test thread. Below it: $(RUST_MIN_STACK=$((lo*1024)) one "$1" "$2" 2>&1 | grep -a overflowed)"
  LAST=$hi
}
where() { # frames of the overflow, with the stack given in KiB
  echo "--- frames of $2, $3, on $4 KiB"
  RUST_MIN_STACK=$(($4*1024)) timeout 300 gdb -batch -nx -ex 'set pagination off' -ex 'set print thread-events off' -ex run -ex 'source .github/bf/frames.py' --args "$1" --exact "$2" --test-threads=4 2>&1 | grep -aE 'FRAME|unwind|SIGSEGV|rror' | head -70
}
tests() { # label
  need "$SCRUB_B" $SCRUB_T "$1"; where "$SCRUB_B" $SCRUB_T "$1" $((LAST-32))
  need "$ORPH_B" $ORPH_T "$1"; where "$ORPH_B" $ORPH_T "$1" $((LAST-32))
}
work() { # a fresh archive to run commands on
  D=$(mktemp -d); seq 1 50 > "$D/app.log"; mkdir "$D/store"
  cat > "$D/c.yaml" <<Y
engine: {name: bf, state_store: "sqlite://$D/state.db", work_dir: $D/work}
batching: {}
compression: {type: gzip, level: 6}
checksum: {algorithm: sha256}
sources: {file: {enabled: true, paths: ["$D/app.log"]}}
upload: {backend: localfs, bucket: telemetry-data, local_path: $D/store}
partitioning: {}
Y
}
fits() { # KiB of main stack, then the command; the engine's run is told to stop after 3 s
  local k=$1; shift; work
  if [ "$1" != process-once ]; then "$BIN" process-once --source file --config "$D/c.yaml" >/dev/null 2>&1 || echo "SETUP FAILED" >&2; fi
  if [ "$1" = run ]; then (ulimit -S -s $k; timeout -s TERM 3 "$BIN" run --config "$D/c.yaml" >"$D/out" 2>&1); [ $? -eq 124 ] && ! grep -aq overflowed "$D/out"; r=$?
  else (ulimit -S -s $k; "$BIN" "$1" --config "$D/c.yaml" "${@:2}" >"$D/out" 2>&1); r=$?; fi
  [ $r = 0 ] || SAID=$(grep -a -m1 -E 'overflowed|rror' "$D/out")
  rm -rf "$D"; return $r
}
commands() { # label binary: the main thread's stack each command needs
  BIN=$2; for c in "process-once --source file" status "scrub --metrics-file /tmp/bf.prom" "audit-coverage --check-storage" replay "prune-ledger --older-than-days 1" migrate run; do
    local lo=128 hi=8192 mid; SAID=
    fits $hi $c || { echo "COMMAND $1 $c: fails at $hi KiB: $SAID"; continue; }
    while [ $((hi-lo)) -gt 32 ]; do mid=$(((lo+hi)/2)); if fits $mid $c; then hi=$mid; else lo=$mid; fi; done
    fits $lo $c; echo "COMMAND $1 $c: $hi KiB of the 8192 KiB of a main thread. Below it: $SAID"; done
  for k in 256 512 1024; do RUST_MIN_STACK=$((k*1024)) fits 8192 process-once --source file && echo "WORKERS $1: process-once passes with $k KiB for its other threads" || echo "WORKERS $1: process-once FAILS with $k KiB for its other threads: $SAID"; done
}
big() { # label binary: the biggest frames of vtopctl's own functions
  echo "--- biggest frames of vtop code, $1"; python3 .github/bf/big.py "$2" | head -45
}
unfix() { git checkout -q HEAD~2 -- crates; git diff --cached --stat | tail -1; }
fix() { git checkout -q HEAD -- crates; git status --short crates | head; }
helps() { # every help text of vtopctl, short and long
  "$VTOPCTL" --help; "$VTOPCTL" -h
  for c in $("$VTOPCTL" --help | awk '/^Commands:/{p=1;next} /^$/{p=0} p&&/^  [a-z]/{print $1}'); do echo "## $c"; "$VTOPCTL" $c --help; "$VTOPCTL" $c -h
    for d in $("$VTOPCTL" $c --help | awk '/^Commands:/{p=1;next} /^Options:/{p=0} p&&/^  [a-z]/{print $1}'); do echo "## $c $d"; "$VTOPCTL" $c $d --help; "$VTOPCTL" $c $d -h; done; done 2>&1
}
GUARD=the_vtopctl_command_tree_is_defined_on_half_a_test_threads_stack
guard() { # label: smallest stack the guard test passes with, in steps of 32 KiB
  local k
  for k in $(seq 384 32 2400); do sed -i "s/stack_size(.*)/stack_size($k * 1024)/" crates/vtop-cli/tests/surface_snapshot.rs
    cargo test -p vtop-cli --test surface_snapshot $GUARD >/dev/null 2>&1 && { echo "GUARD $1: passes with $k KiB of its 1024"; break; }; done
  git checkout -q HEAD -- crates/vtop-cli/tests/surface_snapshot.rs
}

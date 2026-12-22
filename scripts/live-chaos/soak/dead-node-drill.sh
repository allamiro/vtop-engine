#!/usr/bin/env bash
# The cluster soak against a data node that dies and never starts again (#727).
#
#   scripts/live-chaos/soak/dead-node-drill.sh RUN_DIR
#
# Runs the `smoke` profile (cluster-soak.sh, with the same binaries and
# environment; the only change is a higher `failed_recoveries_abort`, so that it
# is the dead node and not the recoveries it spoils that ends the run) and, once the first fault has been recovered from, kills data-2
# and makes every later start of it fail, as a node whose log no longer opens
# does. The drill passes when the soak
#
#   * stops early, naming data-2, well before the profile's duration;
#   * exits 1, with a verdict that begins with the abort;
#   * still took its final evidence: the read after the load stopped, the
#     history check, and `vtopctl segment verify` on all three replicas.
#
# It takes about ten minutes. Exit status: 0 the drill passed, 1 it failed.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/../../.." && pwd)"
NODE=data-2
[[ $# -eq 1 && -n "$1" ]] || { echo "usage: dead-node-drill.sh RUN_DIR" >&2; exit 2; }
RUN_DIR="$1"
REAL_NODE="${CHAOS_VTOP_NODE:-$REPO_ROOT/target/${CHAOS_PROFILE:-release}/vtop-node}"
[[ -x "$REAL_NODE" ]] || { echo "no vtop-node at $REAL_NODE" >&2; exit 2; }
# Checked here, before anything is killed: an earlier run's records name a pid
# that may be anyone's by now.
[[ ! -e "$RUN_DIR/events.jsonl" && ! -e "$RUN_DIR/work" ]] \
  || { echo "$RUN_DIR already holds a run; give the drill a new directory" >&2; exit 2; }
DRILL="$(mktemp -d)"
KILLER=""
# shellcheck disable=SC2317,SC2329 # run by the trap
cleanup() {
  [[ -z "$KILLER" ]] || kill "$KILLER" 2> /dev/null || true
  rm -rf "$DRILL"
}
trap cleanup EXIT

# The node the harness starts: vtop-node itself, but for data-2 once it is dead.
cat > "$DRILL/vtop-node" <<EOF
#!/usr/bin/env bash
if [[ "\${1:-}" == data && -e "$DRILL/dead" && "\$*" == *candidate-${NODE#data-}* ]]; then
  echo "dead-node drill: $NODE does not start" >&2
  exit 1
fi
exec "$REAL_NODE" "\$@"
EOF
chmod +x "$DRILL/vtop-node"
python3 - "$HERE/profiles/smoke.json" "$DRILL/profile.json" <<'EOF'
import json, sys
profile = json.load(open(sys.argv[1]))
profile.update(name="dead-node", failed_recoveries_abort=100)
json.dump(profile, open(sys.argv[2], "w"), indent=2)
EOF

kill_the_node() {
  until grep -qs '"kind": "recovered"' "$RUN_DIR/events.jsonl"; do sleep 1; done
  touch "$DRILL/dead"
  echo "[drill] killing $NODE for good"
  kill -KILL "$(cat "$RUN_DIR/work/nodes/$NODE.pid")"
}
kill_the_node &
KILLER=$!

code=0
CHAOS_VTOP_NODE="$DRILL/vtop-node" "$HERE/cluster-soak.sh" "$DRILL/profile.json" "$RUN_DIR" || code=$?

python3 - "$RUN_DIR" "$NODE" "$code" <<'EOF'
import json
import sys
from pathlib import Path

run, node, code = Path(sys.argv[1]), sys.argv[2], int(sys.argv[3])
failures = []


def check(what, ok, saw):
    print(f"[drill] {'ok  ' if ok else 'FAIL'}  {what}: {saw}")
    if not ok:
        failures.append(what)


def load(name, default):
    path = run / name
    return json.loads(path.read_text()) if path.exists() else default


profile = load("profile.json", {})
aborted = load("aborted.json", {})
verdict = load("verdict.json", {"criteria": []})
events = [json.loads(line) for line in (run / "events.jsonl").read_text().splitlines()]
kinds = [e["kind"] for e in events]
text = (run / "verdict.txt").read_text() if (run / "verdict.txt").exists() else ""
broken = {c["id"] for c in verdict["criteria"] if not c["passed"]}

check("the soak's exit status is a failure", code == 1, code)
check("it aborted because the node stayed down", (aborted.get("rule"), aborted.get("node")) == ("node_down", node),
      aborted.get("reason", "no aborted.json"))
early = aborted.get("elapsed_s", 1e9)
since = aborted.get("since_s", 0)
limit = profile.get("node_down_abort_s", 0)
check("it aborted soon after the limit", limit <= early - since <= limit + 180, f"{early - since:.0f} s down, limit {limit} s")
check("it aborted before the profile's duration", early < profile.get("duration_s", 0), f"{early:.0f} s")
check("the verdict begins with the abort", text.startswith("SOAK ABORTED EARLY"), text.splitlines()[:1])
check("the verdict fails ran_to_completion", verdict.get("passed") is False and "ran_to_completion" in broken, sorted(broken))
after = kinds[kinds.index("soak_aborted"):] if "soak_aborted" in kinds else []
check("no fault started after the abort", "soak_aborted" in kinds and "fault_start" not in after, after)
final = [e for e in events if e["kind"] == "final_read"]
check("the final read was taken", bool(final) and final[-1].get("ok") is True, final[-1:])
history = load("history-check.json", {})
check("the history was checked, and nothing acknowledged was lost",
      history.get("valid") is True and history.get("acknowledged_records", 0) > 0,
      f"{history.get('acknowledged_records', 0)} records, violations {history.get('violations')}")
replicas = load("finals.json", {}).get("replicas", {})
check("every replica's segments were verified",
      len(replicas) == 3 and all(r["segments"] and not r["failed"] for r in replicas.values()), replicas)
check("the run reached its end", "run_end" in after, kinds[-1])
sys.exit(1 if failures else 0)
EOF

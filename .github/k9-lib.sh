# Each case states the exit code it wants and the words it must print; one miss fails the job at the end.
set -u
export VTOP_ENGINE_REF=v0.12.11
FO="python3 benchmarks/kafka_compare/failover.py --host-disk hosted-runner"
RUN="python3 benchmarks/kafka_compare/run.py --host-disk hosted-runner"
RES=benchmarks/kafka_compare/results
BAD=0
result() { # name, yes or no, what was seen
  [ "$2" = yes ] || BAD=1
  echo "RESULT $1 ok=$2: $3"
}
check() { # name, wanted exit (a number or nonzero), words, command...
  local name=$1 want=$2 words=$3; shift 3
  echo "::group::$name"; local t0=$SECONDS
  "$@" >"$RUNNER_TEMP/$name.log" 2>&1; local rc=$?
  tail -n 60 "$RUNNER_TEMP/$name.log"; echo "::endgroup::"
  local ok=yes
  if [ "$want" = nonzero ]; then [ $rc -ne 0 ] || ok=no; else [ $rc -eq "$want" ] || ok=no; fi
  grep -qE "$words" "$RUNNER_TEMP/$name.log" || ok=no
  result "$name" $ok "exit=$rc wanted=$want secs=$((SECONDS - t0)): $(grep -oE "$words" "$RUNNER_TEMP/$name.log" | head -1)"
}
rows() { # run id: the control, the load step and every row
  echo "== $1"; cat "$RES/$1/control.csv" 2>/dev/null
  python3 - "$RES/$1" <<'P'
import csv, json, sys
m = json.load(open(f"{sys.argv[1]}/environment.json"))
print("state", m["run_state"], "clock", m["comparable"].get("clock"), "rate", m["matrix"]["offered_rate"], "batch",
      m["matrix"]["vtop_batch"], "load step", json.dumps(m["matrix"]["load_step"]))
for row in csv.DictReader(open(f"{sys.argv[1]}/failover.csv")):
    print({k: v for k, v in row.items() if v and k not in ("env_fingerprint", "run_id", "kafka_image", "vtop_commit")})
P
}
okrow() { # run id, system, fault, idempotence: an ok row of that cell with a passed read-back
  python3 - "$RES/$1/failover.csv" "$2" "$3" "$4" <<'P' && result "$1/$2/$3/$4" yes "ok row" || result "$1/$2/$3/$4" no "no ok row"
import csv, sys
rows = [r for r in csv.DictReader(open(sys.argv[1])) if [r["system"], r["fault"], r["idempotence"]] == sys.argv[2:]]
sys.exit(not any(r["status"] == "ok" and r["verify"] == "passed" for r in rows))
P
}
rules() { # container prefix: prints the pid of the node that holds the cut's rules, if one does
  local n p
  for n in 1 2 3; do
    p=$(docker inspect -f '{{.State.Pid}}' "$1-$n-1" 2>/dev/null) || continue
    [ "${p:-0}" -gt 0 ] || continue
    sudo nsenter --target "$p" --net iptables -S 2>/dev/null | grep -q vtop-failover-cut && { echo "$p"; return 0; }
  done
  return 1
}

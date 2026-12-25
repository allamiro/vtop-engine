#!/bin/bash
# restart_loop.sh VTOPCTL TIMES LABEL: the scenario `epoch` again and again
set -uo pipefail
bin=$1 times=$2 label=$3
S=scripts/kafka-recreated-topic.sh
python3 - "$S" <<'PY'
import sys
p = sys.argv[1]; s = open(p).read()
at = '  say "FAILED: $*"\n'
assert s.count(at) == 1
s = s.replace(at, at + '''  echo "--- sockets of port 9092"; sudo ss -tanp '( sport = :9092 or dport = :9092 )' || true
  echo "--- the broker over the host port"; timeout 20 python3 .github/scratch/ask_broker.py || echo "no answer: $?"
  echo "--- threads"; for t in /proc/$PID/task/*; do echo "$(cat $t/comm) $(cat $t/wchan 2>/dev/null)"; done | sort | uniq -c
''')
open(p, 'w').write(s)
PY
bad=0
for i in $(seq "$times"); do
  began=$SECONDS
  if RECREATED_WAIT=100 RECREATED_WORK="$PWD/loop/$label-$i" bash "$S" "$bin" epoch >"loop-$label-$i.txt" 2>&1; then
    echo "LOOP $label $i passed in $((SECONDS - began)) s"; rm -rf "loop/$label-$i"
  else
    bad=$((bad + 1)); echo "LOOP $label $i FAILED after $((SECONDS - began)) s"; cut -c1-400 "loop-$label-$i.txt" | head -60
  fi
done
git checkout -q "$S"
echo "LOOP RESULT $label: $bad of $times failed"

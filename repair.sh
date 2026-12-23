# Sourced by outage.sh after a run that lost records: what shows the loss and
# what brings the records back. Prints facts.
count() { # label: distinct records in the store
  rm -rf "$ROOT/objects"; aws s3 sync --quiet --endpoint-url "$S3" "s3://$BUCKET" "$ROOT/objects"
  find "$ROOT/objects" -type f -name '*.gz' -exec zcat {} + | grep -oE 'id-[0-9]{9}' > "$ROOT/all"; sort -u "$ROOT/all" > "$ROOT/got"
  say "REPAIR $1: missing $(comm -23 "$ROOT/want" "$ROOT/got" | wc -l), extra copies $(($(wc -l < "$ROOT/all") - $(wc -l < "$ROOT/got")))"
}
say "REPAIR lag as Kafka shows it:"; k kafka-consumer-groups.sh --describe --group "$NAME" 2>/dev/null | cut -c1-140
kill -TERM $PID; wait $PID
start; sleep 25; count "after a plain restart"
"$VTOPCTL" audit-coverage --config "$ROOT/config.yaml" --json > "$ROOT/audit.json"; say "REPAIR audit after the restart exits $?"
kill -TERM $PID; wait $PID
"$VTOPCTL" list-batches --config "$ROOT/config.yaml" --json > "$ROOT/rows.json" 2>"$ROOT/rows.err" || tail -2 "$ROOT/rows.err"
python3 - "$ROOT" <<'P' | tee "$ROOT/holes"
import json,sys
root=sys.argv[1]
text=open(root+'/audit.json').read(); a=json.loads(text)
rows=open(root+'/rows.json').read()
try: rows=json.loads(rows)
except Exception: rows=[json.loads(l) for l in rows.splitlines() if l.strip()]
if isinstance(rows,dict): rows=rows.get('batches') or rows.get('rows')
units=a.get('units',a if isinstance(a,list) else [])
print('# a row:',json.dumps(rows[0])[:900],file=sys.stderr)
for u in units:
    p=u['unit']['partition']
    for h in u['failed_holes']: print('hole',p,h['start'],h['end'],','.join(h['failed_batches'][:3]))
    for h in u['unexplained_holes']: print('unexplained',p,h['start'],h['end'],'-')
    low=[]
    for r in rows:
        s=r.get('progress_start') or {}; e=r.get('progress_end') or {}
        s=s.get('Kafka',s); e=e.get('Kafka',e)
        if s.get('partition')==p and r['state']!='SOURCE_COMMITTED' and s['start_offset']<u['audited_from']: low.append((s['start_offset'],e['end_offset']+1,r['batch_id'],r['state']))
    for s,e,b,st in sorted(low)[:3]: print('before-first-commit',p,s,min(e,u['audited_from']),b,st)
P
first=$(awk '$1=="hole"||$1=="before-first-commit"{split($5,b,","); print b[1]; exit}' "$ROOT/holes")
if [ -n "$first" ]; then
  "$VTOPCTL" replay --config "$ROOT/config.yaml" --batch-id "$first" 2>&1 | tail -4 | cut -c1-300; count "after vtopctl replay --batch-id"
fi
# A second engine: its own group, ledger and work directory, the same store.
# The new group starts at the lowest hole of each partition that has one and
# at the end of the others.
sed -E "s|^engine:.*|engine: {name: $NAME-repair, state_store: 'sqlite://$ROOT/repair.db', work_dir: '$ROOT/work-repair'}|; s|consumer_group: .*|consumer_group: $NAME-repair|; s|^batching:.*|batching: {max_records: 20000}|" "$ROOT/config.yaml" > "$ROOT/repair.yaml"
k kafka-consumer-groups.sh --group "$NAME-repair" --topic "$TOPIC" --reset-offsets --to-latest --execute | tail -n +2 | cut -c1-140
awk '$1=="hole"||$1=="before-first-commit"{if(!($2 in m)||$3<m[$2])m[$2]=$3} END{for(p in m) print p, m[p]}' "$ROOT/holes" | while read -r p at; do
  k kafka-consumer-groups.sh --group "$NAME-repair" --topic "$TOPIC:$p" --reset-offsets --to-offset "$at" --execute </dev/null | tail -n +2 | cut -c1-140
done
for n in $(seq 1 100); do
  VTOP_METRICS_ADDR=127.0.0.1:9402 "$VTOPCTL" process-once --source kafka --config "$ROOT/repair.yaml" > "$ROOT/repair-$n.log" 2>&1; rc=$?
  left=$(k kafka-consumer-groups.sh --describe --group "$NAME-repair" 2>/dev/null | awk -v t="$TOPIC" '$2==t{n+=$6} END{print n+0}')
  [ $rc = 0 ] && [ "$left" != 0 ] || break
done
say "REPAIR process-once ran $n times, the last exits $rc, lag of the repair group: $left"; count "after the second engine"
"$VTOPCTL" audit-coverage --config "$ROOT/repair.yaml" | head -8 | cut -c1-200
"$VTOPCTL" audit-coverage --config "$ROOT/config.yaml" > /dev/null; say "REPAIR audit of the first ledger still exits $?"
start; sleep 5

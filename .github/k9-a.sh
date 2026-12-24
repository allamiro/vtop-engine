#!/usr/bin/env bash
. "$RUNNER_TEMP/k9-lib.sh"
check sat 0 "done: .*results.csv" $RUN --run-id k9-sat --sizes 1024 --reps 3 --sat-records 1024:150000 --fixed-seconds 10 --no-e2e --no-fsync-parity --no-consume --group-commit off,on
check other-host nonzero "did not measure what this run uses" $FO --dry-run --rate-from 20261109T232328Z
check other-disk nonzero "host_disk was 'hosted-runner', here 'another'" python3 benchmarks/kafka_compare/failover.py --host-disk another --rate-from k9-sat --run-id k9-disk
check matched 0 "vtop-control: ok: 0 failovers" $FO --run-id k9-matched --rate-from k9-sat --profile matched-timeouts --control-seconds 60 --min-ok 1 --max-attempts 3
rows k9-matched
for s in kafka vtop; do for f in kill9_leader stop_leader partition_leader kill9_leader_controller kill9_controller kill9_follower; do okrow k9-matched $s $f on; done; done
check report-floor nonzero "refus" python3 benchmarks/kafka_compare/report.py $RES/k9-matched
exit $BAD

# shellcheck shell=bash
#
# Port-forwards for scripts/k8s-smoke.sh, sourced by it and by the bats suite
# in scripts/tests/k8s-forward.bats.
#
# A forward is ready when its LOCAL port accepts a connection, and only then
# (#786). These helpers used to start `kubectl port-forward` in the background
# and sleep a fixed 4 s. On a slow runner the forward was not listening yet, the
# single `curl` that followed exited 7 ("couldn't connect"), and the helm job
# failed while the deployment under test was fine. So the wait is now on the
# condition itself: poll the port until it accepts, bounded by
# FORWARD_WAIT_SECONDS, and start the forward again if kubectl exited.
#
# The caller supplies:
#   WORK      a directory for the forwards' own output, kept for the failure
#             message instead of being thrown away to /dev/null;
#   FORWARDS  a space-separated list of pids, which the caller's cleanup kills.
#             The pid of the forward now serving the port is always the LAST
#             entry, so `${FORWARDS##* }` names it.

FORWARD_WAIT_SECONDS="${FORWARD_WAIT_SECONDS:-30}"

# True once something accepts a TCP connection on 127.0.0.1:<port>. Bounded,
# so a listener that accepts the SYN and then never completes cannot hang the
# probe.
forward_port_open() { # localport
  timeout 2 bash -c ": </dev/tcp/127.0.0.1/$1" 2>/dev/null
}

forward_start() { # namespace pod localport remoteport log
  kubectl -n "$1" port-forward "pod/$2" "$3:$4" >>"$5" 2>&1 &
  FORWARDS="${FORWARDS:-} $!"
  # Job control off for this shell, so tearing the forwards down at exit does
  # not print a "Terminated" line per child over the test's own output.
  disown 2>/dev/null || true
}

# Starts a forward and waits until its local port accepts. Returns 1, after
# printing what happened, what was done and what to check, when the port is not
# accepting within FORWARD_WAIT_SECONDS. Returns rather than exits, because two
# callers sit inside retry loops where a forward to a restarting pod failing is
# an expected outcome of one attempt, not of the run.
forward_open() { # namespace pod localport remoteport
  local log="$WORK/port-forward-$3.log"
  local deadline=$((SECONDS + FORWARD_WAIT_SECONDS)) starts=1 pid
  : >"$log"
  forward_start "$1" "$2" "$3" "$4" "$log"
  while :; do
    forward_port_open "$3" && return 0
    pid="${FORWARDS##* }"
    if ! kill -0 "$pid" 2>/dev/null && [ "$SECONDS" -lt "$deadline" ]; then
      # At most one start a second: a pod that is not there yet must not turn
      # this into a busy spin of API calls.
      sleep 1
      # kubectl exited (the pod is not there yet, or the API stream dropped):
      # a forward that is gone will never start listening, so start another.
      starts=$((starts + 1))
      forward_start "$1" "$2" "$3" "$4" "$log"
    fi
    if [ "$SECONDS" -ge "$deadline" ]; then
      kill "${FORWARDS##* }" 2>/dev/null || true
      {
        printf '[k8s-smoke] the port-forward to pod/%s port %s in namespace %s was not accepting on localhost:%s after %ss (%s start(s)).\n' \
          "$2" "$4" "$1" "$3" "$FORWARD_WAIT_SECONDS" "$starts"
        printf '[k8s-smoke] the forward was stopped. Check that the pod is Running and that nothing else holds port %s. kubectl port-forward said:\n' "$3"
        sed 's/^/[k8s-smoke]   /' "$log"
      } >&2
      return 1
    fi
    sleep 0.5
  done
}

# A forward that OUTLIVES its pod (#515). `kubectl port-forward` binds to a
# pod, not a Service, and exits for good when that pod is deleted — which the
# per-attempt forwards in k8s-smoke.sh handle by re-forwarding on every
# attempt, on a fresh port. A forward named in a CONFIG FILE cannot do that:
# the port is baked into the file, so the only way to keep that endpoint
# meaning "this pod" across a restart is to re-attach on the same port whenever
# kubectl exits. The one-second pause is not a settle: it keeps a pod that does
# not exist yet from turning the loop into a busy spin of API calls.
#
# The subshell's TERM trap takes the current kubectl down with it, so the
# cleanup's `kill` on the recorded pid still leaves no port-forward behind.
# The supervisor restarts kubectl itself, so the readiness wait here only
# polls the port. A timeout is a WARNING, not a failure: the supervisor keeps
# re-attaching, and every use of these ports sits in a bounded retry loop that
# fails with its own message if the pod never answers. The fixed sleep this
# replaces never failed here either.
forward_supervised_open() { # namespace pod localport remoteport
  local log="$WORK/port-forward-$3.log"
  local deadline=$((SECONDS + FORWARD_WAIT_SECONDS))
  : >"$log"
  (
    child=""
    trap 'kill "$child" 2>/dev/null; exit 0' TERM
    while :; do
      kubectl -n "$1" port-forward "pod/$2" "$3:$4" >>"$log" 2>&1 &
      child=$!
      wait "$child" || true
      sleep 1
    done
  ) &
  FORWARDS="${FORWARDS:-} $!"
  disown 2>/dev/null || true
  until forward_port_open "$3"; do
    if [ "$SECONDS" -ge "$deadline" ]; then
      {
        printf '[k8s-smoke] the supervised port-forward to pod/%s port %s in namespace %s was not accepting on localhost:%s after %ss.\n' \
          "$2" "$4" "$1" "$3" "$FORWARD_WAIT_SECONDS"
        printf '[k8s-smoke] continuing: the supervisor keeps restarting it, and the retries that use this port fail if it never answers. If they do, check that the pod is Running and that nothing else holds port %s. kubectl port-forward said:\n' "$3"
        sed 's/^/[k8s-smoke]   /' "$log"
      } >&2
      return 0
    fi
    sleep 0.5
  done
}

# Runs "$@" until it succeeds or <seconds> have passed since the first try,
# pausing <pause> seconds after each failure. Returns 0 at the first success,
# 1 once the window has passed. Bounded by elapsed time, not by a count,
# because what one attempt costs varies: a forward that never opens takes
# FORWARD_WAIT_SECONDS, while one that opens at once and meets a server still
# starting fails in under a second (review of #789: a count of 90 meant six
# minutes when every attempt began with a fixed 4 s sleep, and under one minute
# without it).
retry_for() { # seconds pause command...
  local seconds="$1" pause="$2"
  shift 2
  local deadline=$((SECONDS + seconds))
  while :; do
    "$@" && return 0
    [ "$SECONDS" -lt "$deadline" ] || return 1
    sleep "$pause"
  done
}

# Runs a produce of <records> records, from the first one that no earlier
# attempt got acknowledged; <acked-file> is where the client keeps that count.
# Never again from the start: the broker answers a batch it already holds with
# the range's present end, and the client refuses an answer that does not
# advance by one batch, so two batches sent again fail for good.
produce_rest() { # records acked-file command...
  local records="$1" acked="$2" floor
  shift 2
  floor="$(cat "$acked" 2>/dev/null)" || floor=0
  [ "$floor" -lt "$records" ] || return 0
  "$@" --first-sequence "$floor" --records "$((records - floor))" --acked-file "$acked"
}

# True when what the client was told means "the holder is not serving yet",
# which passes with time, and nothing else (#727). Two answers do:
#
#   the peer closed the handshake unanswered
#       the holder has the lease but does not lead yet, and a candidate that
#       does not lead closes the connection. The client adds this sentence to
#       every handshake that was cut short.
#   quorum not reached
#       it leads, and too few followers acknowledged in time.
#
# Anything else, such as a bad certificate, a wrong epoch or a range with no
# replica set, stays wrong however often it is asked.
holder_not_serving_yet() { # client-log
  grep -qE 'the peer closed the handshake unanswered|quorum not reached' "$1"
}

# Runs a produce until it is accepted, retrying only while the holder is not
# serving yet and only for <seconds>: a range that never replicates still
# fails. Returns 1, after printing what the client was told, when a refusal is
# of another kind or the window has passed. <client-log> is where the command
# writes the client's output; it is emptied before every attempt, so an attempt
# that never reached the client cannot be judged by the one before it.
produce_until_served() { # seconds pause client-log command...
  local seconds="$1" pause="$2" log="$3" begin=$SECONDS attempts=0 told="" why
  shift 3
  while :; do
    attempts=$((attempts + 1))
    : >"$log"
    if "$@"; then
      [ "$attempts" -eq 1 ] || printf \
        '[k8s-smoke] the produce was accepted on attempt %s, %ss after the first; the holder was not serving before that: %s\n' \
        "$attempts" "$((SECONDS - begin))" "$told"
      return 0
    fi
    told="$(tail -n 1 "$log")"
    if ! holder_not_serving_yet "$log"; then
      why="this does not pass with time, so it was not tried again"
    elif [ $((SECONDS - begin)) -ge "$seconds" ]; then
      why="the holder did not serve within ${seconds}s"
    else
      sleep "$pause"
      continue
    fi
    {
      printf '[k8s-smoke] the produce was refused on attempt %s, %ss after the first: %s. The client said:\n' \
        "$attempts" "$((SECONDS - begin))" "$why"
      sed 's/^/[k8s-smoke]   /' "$log"
    } >&2
    return 1
  done
}

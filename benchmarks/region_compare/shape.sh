#!/bin/sh
# The limited link (#747), installed on ONE interface: the outward one of the gateway container that carries the
# engine container's traffic and nobody else's. run.py feeds this file to `sh -s` in that container.
#
#   shape.sh apply IFACE RATE_KBIT BURST QUEUE_BYTES LOSS_P LOSS_R   install a shape (QUEUE_BYTES 0: a policer)
#   shape.sh clear IFACE                                             remove it
#   shape.sh show IFACE                                              what is installed, without counters
#   shape.sh drops IFACE                                             packets the shape dropped so far
#
# Not in the engine's own network namespace, on purpose: there, a drop is not a loss. The sender's kernel is told
# at once that its packet was not queued and sends it again without having lost anything, and a queue never fills
# because each socket is held to a few packets in it. A policer or 1% loss would then cost a sender nothing.
#
# Only the upload is shaped. The gateway's download leaves by its other interface.
set -eu

action="$1" iface="$2"

clear_shape() {
  tc qdisc del dev "$iface" root 2> /dev/null || true
  tc qdisc del dev "$iface" clsact 2> /dev/null || true
}

case "$action" in
  apply)
    rate="$3" burst="$4" queue="$5" loss_p="$6" loss_r="$7"
    clear_shape
    if [ "$queue" = 0 ]; then
      # A token bucket and no queue: what is over the rate is dropped at once.
      tc qdisc add dev "$iface" clsact
      tc filter add dev "$iface" egress protocol all prio 1 u32 match u32 0 0 \
        action police rate "${rate}kbit" burst "$burst" conform-exceed drop/ok
    elif [ "$loss_p" = 0 ]; then
      tc qdisc add dev "$iface" root handle 10: tbf rate "${rate}kbit" burst "$burst" limit "$queue"
    else
      # Loss first, then the bottleneck, whose byte limit is the only queue (lib/netem.py has the measurements).
      tc qdisc add dev "$iface" root handle 1: netem limit 10000 loss gemodel "${loss_p}%" "${loss_r}%"
      tc qdisc add dev "$iface" parent 1:1 handle 10: tbf rate "${rate}kbit" burst "$burst" limit "$queue"
    fi
    ;;
  clear) clear_shape ;;
  show)
    tc qdisc show dev "$iface"
    tc filter show dev "$iface" egress 2> /dev/null || true
    ;;
  drops)
    # The largest counter, not the sum: a parent queue counts its child's drops as its own.
    { tc -s qdisc show dev "$iface"; tc -s filter show dev "$iface" egress 2> /dev/null || true; } |
      sed -n 's/.*dropped \([0-9][0-9]*\).*/\1/p' | awk '$1 > most { most = $1 } END { print most + 0 }'
    ;;
  *)
    echo "shape.sh: no such action: $action" >&2
    exit 2
    ;;
esac

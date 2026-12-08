#!/bin/sh
# Copied into the kind node by scripts/ci-k8s-rolling.sh and run there: once a
# second, the TCP sockets on the peer port (9192) of every heartwood process on the
# node, seen from inside each pod's network namespace. That shows what no log can:
# a link whose remote end has gone (CLOSE-WAIT, or unacknowledged bytes piling up in
# Send-Q with retransmissions) while the broker still treats it as up.
# Stops when /tmp/hw-sock-stop exists.
while [ ! -e /tmp/hw-sock-stop ]; do
  ts=$(date -u +%H:%M:%S.%3N)
  for d in /proc/[0-9]*; do
    [ "$(cat "$d/comm" 2>/dev/null)" = heartwood ] || continue
    pid=${d#/proc/}
    host=$(tr '\0' '\n' < "$d/environ" 2>/dev/null | sed -n 's/^HOSTNAME=//p')
    echo "== $ts $host pid=$pid"
    if command -v ss >/dev/null 2>&1 && command -v nsenter >/dev/null 2>&1; then
      nsenter -t "$pid" -n ss -tnoi state all '( sport = :9192 or dport = :9192 )' 2>&1
    else
      cat "$d/net/tcp"
    fi
  done
  sleep 1
done

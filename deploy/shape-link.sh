#!/usr/bin/env bash
# Optional real network shaping for the backend-to-backend link.
#
# The migration already paces its bulk transfer at --rate (default 4 MiB/s)
# in application code, which is enough for the representative scenario.  Use
# this script inside the East/West containers (or on their hosts) to shape the
# actual TCP link with tc when reproducing the deployment network exactly.
#
# Requires CAP_NET_ADMIN (docker compose: cap_add: [NET_ADMIN]) and the
# iproute2 `tc` binary in the image (the python:3.11-slim image does not
# ship it; install with `apt-get update && apt-get install -y iproute2` in a
# derived image).
#
# Usage: shape-link.sh <interface> <rate>   e.g. shape-link.sh eth0 4mbit
set -euo pipefail

IFACE="${1:?interface required, e.g. eth0}"
RATE="${2:-32mbit}"   # 4 MiB/s ~= 32 Mbit/s

tc qdisc del dev "$IFACE" root 2>/dev/null || true
tc qdisc add dev "$IFACE" root handle 1: htb default 12
tc class add dev "$IFACE" parent 1: classid 1:1 htb rate "$RATE" ceil "$RATE"
tc class add dev "$IFACE" parent 1: classid 1:12 htb rate "$RATE" ceil "$RATE"
tc filter add dev "$IFACE" protocol ip parent 1: prio 1 u32 \
    match ip dst 0.0.0.0/0 flowid 1:1
echo "shaped $IFACE to $RATE"

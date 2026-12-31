#!/bin/sh
# tailscaled can report readiness before the node gets its IPv4 address.
set -eu
address=${TICKACHE_BIND%:*}
test -n "$address"
tries=0
until /usr/sbin/ip -o -4 address show dev tailscale0 2>/dev/null | /usr/bin/grep -Fq " inet $address/"; do
    tries=$((tries + 1))
    if [ "$tries" -ge 60 ]; then
        echo "Tickache listener address is absent on tailscale0" >&2
        exit 1
    fi
    sleep 1
done

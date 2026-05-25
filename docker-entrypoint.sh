#!/bin/sh
set -e

CONFIG="${AMPS_CONFIG:-/etc/amps/config.xml}"

mkdir -p /var/lib/amps/sow

if [ ! -f "$CONFIG" ]; then
    echo "[entrypoint] No config found at $CONFIG, generating sample..."
    mkdir -p "$(dirname "$CONFIG")"
    "$AMPS_HOME/bin/ampServer" --sample-config > "$CONFIG"
    echo "[entrypoint] Sample config written to $CONFIG"
fi

exec "$@"

#!/bin/sh
set -eu

PUID="${PUID:-99}"
PGID="${PGID:-100}"

mkdir -p /config /data /podcasts

# Seed starter config files on first run so Unraid Compose Manager users need zero CLI setup
if [ ! -f /config/feeds.yaml ] && [ -f /app/defaults/feeds.yaml ]; then
    cp /app/defaults/feeds.yaml /config/feeds.yaml
    echo "Created default /config/feeds.yaml"
fi

if [ ! -f /config/urls.txt ] && [ -f /app/defaults/urls.txt ]; then
    cp /app/defaults/urls.txt /config/urls.txt
    echo "Created default /config/urls.txt"
fi

chown -R "${PUID}:${PGID}" /config /data 2>/dev/null || true

exec gosu "${PUID}:${PGID}" python /app/app.py "$@"

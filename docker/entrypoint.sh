#!/bin/bash
# `schedule` (default): run main.py every day at RUN_AT (container local time,
# TZ=Europe/London), forever. Anything else is passed straight to main.py, e.g.
#   docker compose run --rm car-scraper --dry-run
set -u
CONFIG="${CONFIG:-/app/config.yaml}"
RUN_AT="${RUN_AT:-02:00}"

if [ "${1:-schedule}" != "schedule" ]; then
    exec python /app/main.py --config "$CONFIG" "$@"
fi

run_once() {
    python /app/main.py --config "$CONFIG" || echo "[entrypoint] run exited with status $?"
}

[ "${RUN_ON_START:-0}" = "1" ] && run_once

while true; do
    now=$(date +%s)
    target=$(date -d "today $RUN_AT" +%s)
    [ "$target" -le "$now" ] && target=$(date -d "tomorrow $RUN_AT" +%s)
    wait_s=$(( target - now + RANDOM % 300 ))   # up to 5 min jitter, like the old systemd timer
    echo "[entrypoint] next run at $(date -d "@$((now + wait_s))" '+%F %T %Z') (in ${wait_s}s)"
    sleep "$wait_s"
    run_once
done

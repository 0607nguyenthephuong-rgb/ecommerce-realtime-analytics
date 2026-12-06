#!/usr/bin/env bash
# Delete old rows of the realtime tables.
#
# rt_payment_minute gets one row per 5-second window, product and status, so a
# busy replay fills it quickly. Run this now and then (or from cron).
#
#   bash scripts/prune_rt_tables.sh          # keep the last 24 hours
#   bash scripts/prune_rt_tables.sh 6        # keep the last 6 hours
set -Eeuo pipefail

HOURS="${1:-24}"
if ! [[ "$HOURS" =~ ^[0-9]+$ ]] || (( HOURS < 1 )); then
    echo "usage: $0 [HOURS_TO_KEEP]   (a positive whole number)" >&2
    exit 2
fi

docker exec ecommerce-postgres psql -U ecommerce -d ecommerce -v ON_ERROR_STOP=1 -c \
    "DELETE FROM rt_payment_minute WHERE window_start < now() - make_interval(hours => ${HOURS})"

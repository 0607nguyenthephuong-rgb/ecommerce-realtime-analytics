#!/usr/bin/env bash
set -euo pipefail

# Start the lakehouse consumers for the direct online path:
# client/API or CSV simulator -> Kafka -> Bronze -> Silver -> Gold.
# Oracle and the Oracle outbox relay are intentionally not started.
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_ROOT"

# The direct online pipeline has no transactional Oracle dependency. Stopping
# an already-running optional Oracle container frees substantial local RAM but
# preserves its named volume for the legacy simulation.
if [[ -n "$(docker compose ps -q oracle)" ]]; then
    docker compose stop oracle
fi

export ECOMMERCE_DIRECT_KAFKA=1
exec bash scripts/run_pipeline.sh

#!/bin/bash
set -euo pipefail

ANALYTICS_TOPIC="${ECOMMERCE_TOPIC:-ecommerce.events.replay}"
PAYMENTS_TOPIC="${ECOMMERCE_PAYMENTS_TOPIC:-ecommerce.payments}"
BOOTSTRAP="kafka:19092"
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LAKEHOUSE_ROOT="${ECOMMERCE_LAKEHOUSE_ROOT:-$PROJECT_ROOT/lakehouse}"

if [[ "$ANALYTICS_TOPIC" == "$PAYMENTS_TOPIC" ]]; then
    echo "ERROR: Analytics and payments topics must be different" >&2
    exit 1
fi

# Recreating a topic resets its offsets, but Spark checkpoints still refer to
# the previous topic. Refuse a partial reset that can skip or duplicate data.
if [[ -d "$LAKEHOUSE_ROOT" ]] && \
    [[ -n "$(find "$LAKEHOUSE_ROOT" -type f \
        \( -name metadata -o -name '*.parquet' \) -print -quit)" ]]; then
    echo "ERROR: Lakehouse data/checkpoints already exist in $LAKEHOUSE_ROOT" >&2
    echo "Stop the pipeline and archive the entire lakehouse directory before resetting Kafka." >&2
    echo "Oracle data is kept; previously processed CSV rows will remain deduplicated." >&2
    exit 1
fi

# Check Kafka container
if [ "$(docker inspect -f '{{.State.Running}}' kafka)" != "true" ]; then
    echo "Kafka is not running."
    exit 1
fi

# Deleting a topic does not delete the committed offsets of its consumer groups.
# A worker that restarts with an old offset would skip or re-read data, so the
# project's groups are removed too. Kafka refuses to delete a group that still
# has live members, which is the signal to stop the worker first.
CONSUMER_GROUPS=(
    ecommerce-simple-recommendation   # recommendation.online_consumer
    ecommerce-reco-projection         # recommendation.projection_consumer
    flink-cep-purchases flink-cep-declines flink-rt-metrics flink-rt-declines
)
existing_groups="$(docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$BOOTSTRAP" --list)"
for group in "${CONSUMER_GROUPS[@]}"; do
    if grep -Fxq "$group" <<<"$existing_groups"; then
        if ! docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
            --bootstrap-server "$BOOTSTRAP" --delete --group "$group"; then
            echo "ERROR: could not delete consumer group $group." >&2
            echo "Stop the worker/Flink job that uses it, then run this script again." >&2
            exit 1
        fi
    fi
done

for topic in "$ANALYTICS_TOPIC" "$PAYMENTS_TOPIC"; do
    if docker exec kafka /opt/kafka/bin/kafka-topics.sh \
        --list --bootstrap-server "$BOOTSTRAP" | grep -Fxq "$topic"; then
        echo "Deleting topic: $topic"
        docker exec kafka /opt/kafka/bin/kafka-topics.sh \
            --delete --topic "$topic" --bootstrap-server "$BOOTSTRAP"
        until ! docker exec kafka /opt/kafka/bin/kafka-topics.sh \
            --list --bootstrap-server "$BOOTSTRAP" | grep -Fxq "$topic"; do
            sleep 1
        done
    fi
    docker exec kafka /opt/kafka/bin/kafka-topics.sh \
        --create --topic "$topic" --bootstrap-server "$BOOTSTRAP" \
        --partitions 3 --replication-factor 1
done

echo "Kafka topics reset complete"
echo "Note: reco_projection_offsets in PostgreSQL still holds the projection"
echo "consumer's offsets for ecommerce.reco.* topics; they are not touched here."

"""Kafka event consumer for the lightweight session-based recommendation mode."""
import json
import logging
import os
import time
from datetime import datetime

from confluent_kafka import Consumer

from . import api
from .config import kafka_bootstrap


LOG = logging.getLogger(__name__)

REQUIRED = ("event_id", "user_id", "product_id", "event_type", "event_time")
EVENT_TYPES = ("view", "cart", "remove_from_cart", "purchase")
ATTEMPTS = 5          # tries per event before the worker gives up
COMMIT_EVERY = int(os.environ.get("RECO_WORKER_COMMIT_EVERY", "50"))


def parse_message(raw):
    """The event dict, or None for a message that can never be processed.

    Such a message is logged and skipped. Raising instead would make the worker
    restart on the same offset forever.
    """
    try:
        payload = json.loads(raw)
        if not isinstance(payload, dict):
            raise ValueError("not a JSON object")
        missing = [name for name in REQUIRED if payload.get(name) in (None, "")]
        if missing:
            raise ValueError(f"missing {', '.join(missing)}")
        if payload["event_type"] not in EVENT_TYPES:
            raise ValueError(f"unsupported event_type {payload['event_type']!r}")
        payload["user_id"], payload["product_id"] = int(payload["user_id"]), int(payload["product_id"])
        if datetime.fromisoformat(str(payload["event_time"])).tzinfo is None:
            raise ValueError("event_time has no timezone")
    except (ValueError, TypeError) as exc:
        LOG.error("Skipping malformed event message: %s", exc)
        return None
    return payload


def result_limit(payload):
    cap = api.CONFIG["candidates"]["limit"]
    try:
        return max(1, min(int(payload.get("recommendation_limit") or 20), cap))
    except (TypeError, ValueError):
        return 20


def handle(payload):
    """Apply one event exactly once and store the recommendation for it."""
    api.apply_online_event(payload)
    recommendation = api.recommendations(int(payload["user_id"]), result_limit(payload))
    api.store_online_recommendation(payload["event_id"], int(payload["user_id"]), recommendation)


def handle_with_retry(payload, attempts=ATTEMPTS):
    """Retry transient failures (database restart, brief outage) with a growing delay."""
    for attempt in range(1, attempts + 1):
        try:
            return handle(payload)
        except Exception:
            LOG.exception("Could not process recommendation event_id=%s (attempt %s/%s)",
                          payload.get("event_id"), attempt, attempts)
            if attempt == attempts:
                raise
            time.sleep(min(2 ** attempt, 30))


def serve(bootstrap=None, topic=None, group="ecommerce-simple-recommendation"):
    bootstrap = bootstrap or kafka_bootstrap()
    topic = topic or os.environ.get("ECOMMERCE_TOPIC", "ecommerce.events.replay")
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": group,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    api.pool.open()
    consumer.subscribe([topic])
    processed = 0
    uncommitted = None  # last handled message not yet committed

    def commit():
        nonlocal uncommitted
        if uncommitted is not None:
            consumer.commit(message=uncommitted, asynchronous=False)
            uncommitted = None

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                commit()  # idle: do not leave handled messages uncommitted
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            payload = parse_message(message.value())
            if payload is not None:
                handle_with_retry(payload)
            # Committing in batches is safe: handling is idempotent (the event
            # ledger), so a crash only replays the last few events as duplicates.
            uncommitted = message
            processed += 1
            if processed % COMMIT_EVERY == 0:
                commit()
            if payload is None:
                continue
            if processed % 100 == 0:
                api.prune_longterm_profiles(api.prune_reference_time(datetime.fromisoformat(payload["event_time"])))
            if processed % 1000 == 0:
                # Housekeeping must never stop event processing.
                try:
                    LOG.info("pruned old online events: %s", api.prune_online_events())
                except Exception:
                    LOG.exception("Could not prune old online events; will retry")
    finally:
        try:
            commit()
        finally:
            consumer.close()
            api.pool.close()


if __name__ == "__main__":
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
    serve()

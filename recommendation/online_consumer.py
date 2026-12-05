"""Kafka event consumer for the lightweight session-based recommendation mode."""
import json
import logging
import os
from datetime import datetime

from confluent_kafka import Consumer

from . import api


LOG = logging.getLogger(__name__)


def serve(bootstrap=None, topic=None, group="ecommerce-simple-recommendation"):
    bootstrap = bootstrap or os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = topic or os.environ.get("ECOMMERCE_TOPIC", "ecommerce.events.replay")
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": group,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    api.pool.open()
    consumer.subscribe([topic])
    processed = 0
    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            payload = json.loads(message.value())
            try:
                api.update_online_session(payload)
                api.update_longterm_profile(payload)
                recommendation = api.recommendations(int(payload["user_id"]), 20)
                api.store_online_recommendation(payload["event_id"], int(payload["user_id"]), recommendation)
                consumer.commit(message=message, asynchronous=False)
                processed += 1
                if processed % 100 == 0:
                    api.prune_longterm_profiles(datetime.fromisoformat(payload["event_time"]))
            except Exception:
                LOG.exception("Could not process recommendation event_id=%s", payload.get("event_id"))
                raise
    finally:
        consumer.close()
        api.pool.close()


if __name__ == "__main__":
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
    serve()

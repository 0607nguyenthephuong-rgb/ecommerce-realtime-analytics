"""Publish committed Oracle outbox rows to Kafka with at-least-once delivery."""

import argparse
import os
import time

from confluent_kafka import Producer

from ingestion.oracle_payments import connect_app


def create_producer(bootstrap_servers):
    return Producer({
        "bootstrap.servers": bootstrap_servers,
        "client.id": "ecommerce-oracle-outbox",
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "snappy",
        "linger.ms": 20,
        "message.timeout.ms": 120000,
    })


SELECT_PENDING = """
SELECT outbox_id, topic, message_key, payload
  FROM payment_outbox
 WHERE published_at IS NULL
 ORDER BY created_at, outbox_id
 FOR UPDATE SKIP LOCKED
"""

# One Kafka flush and one Oracle commit per batch. 500 rows keeps each fetch
# small enough for CLOB reads while amortising the round trips.
DEFAULT_BATCH_SIZE = 500




def publish_batch(connection, producer, batch_size):
    """Publish up to batch_size pending rows and mark them in one commit.

    Kafka confirmations are checked before the UPDATE, so a crash between the
    two re-sends the same rows: delivery stays at-least-once and Silver removes
    the repeats with its event_id MERGE.
    """
    try:
        with connection.cursor() as cursor:
            cursor.arraysize = batch_size
            cursor.execute(SELECT_PENDING)
            rows = cursor.fetchmany(batch_size)
            if not rows:
                connection.rollback()
                return 0

            errors = {}
            outbox_ids = []
            topics = {}

            for outbox_id, topic, key, payload in rows:
                if hasattr(payload, "read"):
                    payload = payload.read()
                outbox_id = str(outbox_id)
                outbox_ids.append(outbox_id)
                topics[topic] = topics.get(topic, 0) + 1

                def callback(error, message, outbox_id=outbox_id):
                    if error is not None:
                        errors[outbox_id] = error

                while True:
                    try:
                        producer.produce(
                            topic=topic, key=str(key).encode("utf-8"),
                            value=payload.encode("utf-8"), on_delivery=callback,
                        )
                        break
                    except BufferError:
                        producer.poll(0.1)

            pending = producer.flush(120)
            if pending or errors:
                raise RuntimeError(
                    f"Kafka did not confirm {pending} message(s): {errors}"
                )

            binds = {f"o{index}": outbox_id
                     for index, outbox_id in enumerate(outbox_ids)}
            placeholders = ", ".join(f":{name}" for name in binds)
            cursor.execute(
                "UPDATE payment_outbox SET published_at = SYSTIMESTAMP "
                f"WHERE outbox_id IN ({placeholders}) AND published_at IS NULL",
                binds,
            )
            if cursor.rowcount != len(outbox_ids):
                raise RuntimeError(
                    f"Outbox rows changed during publish: expected "
                    f"{len(outbox_ids)}, updated {cursor.rowcount}"
                )
            connection.commit()
            detail = ", ".join(f"{topic}={count}" for topic, count in topics.items())
            print(f"Published {len(outbox_ids)} events ({detail})", flush=True)
            return len(outbox_ids)
    except Exception:
        connection.rollback()
        raise


def main():
    parser = argparse.ArgumentParser(description="Oracle outbox -> Kafka")
    parser.add_argument("--bootstrap-servers", default=os.environ.get(
        "ECOMMERCE_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--poll-seconds", type=float, default=1.0)
    parser.add_argument("--max-events", type=int, default=0)
    parser.add_argument(
        "--batch-size", type=int, default=DEFAULT_BATCH_SIZE,
        help="outbox rows published per Kafka flush and commit",
    )
    parser.add_argument("--once", action="store_true",
                        help="publish all pending rows and exit")
    args = parser.parse_args()
    if args.poll_seconds <= 0 or args.max_events < 0 or args.batch_size < 1:
        parser.error(
            "poll-seconds must be positive, max-events nonnegative, "
            "batch-size at least 1"
        )

    producer = create_producer(args.bootstrap_servers)
    published = 0
    with connect_app() as connection:
        print("Oracle outbox relay started", flush=True)
        while not args.max_events or published < args.max_events:
            limit = args.batch_size
            if args.max_events:
                limit = min(limit, args.max_events - published)
            count = publish_batch(connection, producer, limit)
            if count:
                published += count
            elif args.once:
                break
            else:
                time.sleep(args.poll_seconds)
    print(f"Oracle outbox relay complete: published={published}", flush=True)


if __name__ == "__main__":
    main()

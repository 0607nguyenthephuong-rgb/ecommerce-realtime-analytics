"""Publish realistic demo traffic through the Oracle outbox path.

Every event goes through ingestion.oracle_payments.process_event, so it follows
the same path as the CSV replay: Oracle -> outbox -> relay -> Kafka -> Flink
(and Spark, when the lakehouse jobs are running).

Typical use after a backfill, with Flink reading latest-offset:

    python scripts/gen_demo_traffic.py --rate 5 --decline-pct 20 \\
        --card-testing-every 60 --duration 900
"""

import argparse
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingestion.oracle_payments import connect_app, process_event

PRODUCTS = {
    99112345: "19.90",
    99112346: "29.90",
    99112347: "49.90",
    99112348: "9.90",
}
CARD_TEST_PRODUCT = 99900001
CARD_TEST_PRICE = "250.00"
CARD_TEST_USER = 900000001
USERS = (900000002, 900000003, 900000004, 900000005, 900000006)


def make_event(kind, product_id, user_id, price, outcome=None, quantity=1):
    event = {
        "event_id": f"demo-{uuid.uuid4().hex}",
        "event_time": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "event_type": kind,
        "product_id": product_id,
        "category_id": "10",
        "category_code": "demo.live",
        "brand": "DEMO",
        "price": price,
        "user_id": user_id,
        "user_session": f"demo-session-{user_id}",
        "quantity": quantity,
    }
    if outcome:
        event["payment_outcome"] = outcome
    return event


def emit(connection, event, analytics_topic, payments_topic, counts):
    try:
        result = process_event(connection, event, analytics_topic, payments_topic)
    except Exception as exc:  # keep the generator alive on invalid duplicates
        counts["error"] += 1
        print(f"  skip {event['event_id']}: {exc}", flush=True)
        return
    counts[result] += 1


def card_testing_chain(connection, analytics_topic, payments_topic, counts):
    """Seed the catalogue price, then emit DECLINED x3 followed by SUCCEEDED.

    The card-testing pattern needs an approved amount above 100 in the same
    catalogue, so the first event seeds the price used by the following rows.
    """
    # The CEP pattern is ordered by the Kafka record timestamp, which has
    # millisecond resolution: a small gap keeps D -> D -> D -> A strictly
    # increasing instead of collapsing into the same millisecond.
    chain_gap = 0.4

    emit(connection, make_event("view", CARD_TEST_PRODUCT, CARD_TEST_USER,
                                CARD_TEST_PRICE),
         analytics_topic, payments_topic, counts)
    time.sleep(chain_gap)
    for _ in range(3):
        emit(connection, make_event("purchase", CARD_TEST_PRODUCT, CARD_TEST_USER,
                                    CARD_TEST_PRICE, outcome="declined"),
             analytics_topic, payments_topic, counts)
        time.sleep(chain_gap)
    emit(connection, make_event("purchase", CARD_TEST_PRODUCT, CARD_TEST_USER,
                                CARD_TEST_PRICE, outcome="succeeded"),
         analytics_topic, payments_topic, counts)
    print("  card-testing chain: 3 declined + 1 approved", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=float, default=5.0, help="events per second")
    parser.add_argument("--purchase-pct", type=float, default=30.0)
    parser.add_argument("--decline-pct", type=float, default=20.0,
                        help="share of purchases that is declined")
    parser.add_argument("--card-testing-every", type=float, default=60.0,
                        help="seconds between card-testing chains (0 disables)")
    parser.add_argument("--duration", type=float, default=900.0,
                        help="seconds to run (0 = until Ctrl+C)")
    parser.add_argument("--analytics-topic", default=os.environ.get(
        "ECOMMERCE_TOPIC", "ecommerce.events.replay"))
    parser.add_argument("--payments-topic", default=os.environ.get(
        "ECOMMERCE_PAYMENTS_TOPIC", "ecommerce.payments"))
    args = parser.parse_args()

    if args.rate <= 0 or args.card_testing_every < 0 or args.duration < 0:
        parser.error("rate must be positive; intervals must be >= 0")
    if not 0 <= args.purchase_pct <= 100 or not 0 <= args.decline_pct <= 100:
        parser.error("percentages must be between 0 and 100")

    counts = {"activity": 0, "paid": 0, "declined": 0,
              "duplicate": 0, "error": 0}
    started = time.monotonic()
    deadline = started + args.duration if args.duration else None
    next_card_test = (started + args.card_testing_every
                      if args.card_testing_every else None)
    interval = 1.0 / args.rate
    sent = 0

    with connect_app() as connection:
        print(f"demo traffic: {args.rate}/s, purchases {args.purchase_pct}%, "
              f"declines {args.decline_pct}% of purchases", flush=True)
        try:
            while True:
                now = time.monotonic()
                if deadline is not None and now >= deadline:
                    break
                if next_card_test is not None and now >= next_card_test:
                    card_testing_chain(connection, args.analytics_topic,
                                       args.payments_topic, counts)
                    next_card_test = now + args.card_testing_every

                product_id = random.choice(list(PRODUCTS))
                price = PRODUCTS[product_id]
                user_id = random.choice(USERS)
                if random.random() * 100 < args.purchase_pct:
                    outcome = ("declined"
                               if random.random() * 100 < args.decline_pct
                               else "succeeded")
                    event = make_event("purchase", product_id, user_id, price,
                                       outcome=outcome)
                else:
                    kind = random.choices(
                        ["view", "cart", "remove_from_cart"],
                        weights=[70, 20, 10])[0]
                    event = make_event(kind, product_id, user_id, price)
                emit(connection, event, args.analytics_topic,
                     args.payments_topic, counts)
                sent += 1
                if sent % 20 == 0:
                    print(f"  sent={sent} {counts}", flush=True)
                time.sleep(interval)
        except KeyboardInterrupt:
            print("\nstopped by user", flush=True)

    print(f"demo traffic complete: sent={sent} {counts}", flush=True)


if __name__ == "__main__":
    main()

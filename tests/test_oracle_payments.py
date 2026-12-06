"""Oracle integration check for checkout amount, decline, catalogue and idempotency.

Needs a running Oracle (docker compose up -d oracle, then
scripts/init_oracle_payments.sh). Without one, pytest skips it. It can also be
run directly: python tests/test_oracle_payments.py
"""

import uuid

import pytest

pytest.importorskip("oracledb")

from ingestion.oracle_payments import connect_app, initialize_schema, process_event  # noqa: E402

MONEY = "TO_CHAR({column}, 'FM9999999999999999990D00', 'NLS_NUMERIC_CHARACTERS = ''.,''')"


def event(event_id, kind, product_id, price, outcome="succeeded", quantity=1):
    return {
        "event_id": event_id,
        "event_time": "2020-01-01T00:00:00+00:00",
        "event_type": kind,
        "product_id": product_id,
        "price": price,
        "user_id": 42,
        "quantity": quantity,
        "payment_outcome": outcome,
    }


def main():
    initialize_schema()
    token = uuid.uuid4().hex[:12]
    product_id = 900000000000 + int(token[:8], 16)
    zero_product_id = product_id + 1
    event_ids = [f"payment-test-{token}-{n}" for n in range(6)]
    topics = ("analytics.test", "payments.test")
    with connect_app() as connection:
        try:
            assert process_event(connection, event(
                event_ids[0], "view", product_id, "10.29"), *topics) == "activity"
            assert process_event(connection, event(
                event_ids[1], "purchase", product_id, "0.01", quantity=2), *topics) == "paid"
            assert process_event(connection, event(
                event_ids[1], "purchase", product_id, "0.01", quantity=2), *topics) == "duplicate"
            assert process_event(connection, event(
                event_ids[2], "purchase", product_id, "0.01", "declined"), *topics) == "declined"

            with connection.cursor() as cursor:
                cursor.execute(f"""
                    SELECT o.status, {MONEY.format(column="o.total_amount")},
                           p.status, {MONEY.format(column="p.amount")}
                      FROM payment_orders o JOIN payment_transactions p
                        ON o.order_id = p.order_id
                     WHERE o.source_event_id IN (:one, :two)
                     ORDER BY o.source_event_id
                """, one=event_ids[1], two=event_ids[2])
                rows = cursor.fetchall()
                assert rows == [
                    ("PAID", "20.58", "SUCCEEDED", "20.58"),
                    ("PAYMENT_FAILED", "10.29", "DECLINED", "10.29"),
                ], rows
                cursor.execute("""
                    SELECT topic, COUNT(*) FROM payment_outbox
                     WHERE source_event_id IN (:one, :two, :three)
                     GROUP BY topic ORDER BY topic
                """, one=event_ids[0], two=event_ids[1], three=event_ids[2])
                assert cursor.fetchall() == [("analytics.test", 2), ("payments.test", 1)]

            # A zero price must not become the catalogue price: the first
            # positive price replaces it and the purchase is charged with that.
            assert process_event(connection, event(
                event_ids[3], "view", zero_product_id, "0.00"), *topics) == "activity"
            assert process_event(connection, event(
                event_ids[4], "view", zero_product_id, "5.00"), *topics) == "activity"
            assert process_event(connection, event(
                event_ids[5], "purchase", zero_product_id, "0.00"), *topics) == "paid"
            with connection.cursor() as cursor:
                cursor.execute(
                    f"SELECT {MONEY.format(column='total_amount')} FROM payment_orders "
                    "WHERE source_event_id = :id", id=event_ids[5])
                assert cursor.fetchone()[0] == "5.00"
            print("Oracle payment integration check passed", flush=True)
        finally:
            with connection.cursor() as cursor:
                binds = {f"i{n}": value for n, value in enumerate(event_ids)}
                marks = ", ".join(f":{name}" for name in binds)
                cursor.execute(
                    f"DELETE FROM payment_outbox WHERE source_event_id IN ({marks})", binds)
                cursor.execute(
                    "DELETE FROM payment_transactions WHERE order_id IN ("
                    f"SELECT order_id FROM payment_orders WHERE source_event_id IN ({marks}))",
                    binds)
                cursor.execute(
                    f"DELETE FROM payment_orders WHERE source_event_id IN ({marks})", binds)
                cursor.execute(
                    f"DELETE FROM payment_ingested_events WHERE event_id IN ({marks})", binds)
                cursor.execute(
                    "DELETE FROM payment_catalog WHERE product_id IN (:a, :b)",
                    a=product_id, b=zero_product_id)
            connection.commit()


def test_oracle_payment_integration():
    try:
        connect_app().close()
    except Exception as exc:  # no Oracle reachable or schema user missing
        pytest.skip(f"Oracle is not available: {exc}")
    main()


if __name__ == "__main__":
    main()

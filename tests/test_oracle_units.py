"""Oracle-free checks: event validation, outbox chunking and the retry loop."""

import argparse

import pytest

pytest.importorskip("oracledb")

from ingestion.oracle_payments import validate_event  # noqa: E402
from producer import oracle_producer  # noqa: E402


def make(**overrides):
    event = {
        "event_id": "e1", "event_time": "2019-11-01 00:00:00 UTC",
        "event_type": "purchase", "product_id": 1003461, "user_id": 520088904,
        "price": "489.07",
    }
    event.update(overrides)
    return event


def test_valid_event_is_normalised():
    info = validate_event(make())
    assert info["quantity"] == 1
    assert info["outcome"] == "succeeded"
    assert info["event_time"].utcoffset().total_seconds() == 0


def test_zero_price_is_valid_but_negative_is_not():
    assert str(validate_event(make(price="0.00"))["source_price"]) == "0.00"
    with pytest.raises(ValueError):
        validate_event(make(price="-1.00"))


@pytest.mark.parametrize("overrides", [
    {"event_id": ""}, {"event_id": "x" * 65}, {"event_type": "refund"},
    {"product_id": 0}, {"user_id": "abc"}, {"quantity": 0},
    {"price": "1.005"}, {"price": None}, {"event_time": "not a time"},
    {"event_time": "2019-11-01T00:00:00"}, {"payment_outcome": "maybe"},
    {"brand": "b" * 256},
])
def test_invalid_events_are_rejected(overrides):
    with pytest.raises(ValueError):
        validate_event(make(**overrides))


def test_chunked_stays_below_oracle_in_list_limit():
    chunks = list(oracle_producer.chunked(list(range(5000)), oracle_producer.UPDATE_CHUNK))
    assert sum(len(chunk) for chunk in chunks) == 5000
    assert max(len(chunk) for chunk in chunks) <= 1000
    assert list(oracle_producer.chunked([], 10)) == []


class FakeConnection:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def relay_args(**overrides):
    values = dict(max_events=0, batch_size=10, poll_seconds=0.01, once=True, max_retries=2)
    values.update(overrides)
    return argparse.Namespace(**values)


def test_relay_retries_transient_errors(monkeypatch):
    calls = {"n": 0}

    def flaky(connection, producer, limit):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("temporary failure")
        return 0 if calls["n"] > 2 else 3

    monkeypatch.setattr(oracle_producer, "connect_app", FakeConnection)
    monkeypatch.setattr(oracle_producer, "publish_batch", flaky)
    monkeypatch.setattr(oracle_producer.time, "sleep", lambda seconds: None)
    assert oracle_producer.run_relay(relay_args(), producer=None) == 3


def test_relay_gives_up_after_max_retries(monkeypatch):
    def always_fails(connection, producer, limit):
        raise RuntimeError("down")

    monkeypatch.setattr(oracle_producer, "connect_app", FakeConnection)
    monkeypatch.setattr(oracle_producer, "publish_batch", always_fails)
    monkeypatch.setattr(oracle_producer.time, "sleep", lambda seconds: None)
    with pytest.raises(RuntimeError, match="down"):
        oracle_producer.run_relay(relay_args(max_retries=2), producer=None)

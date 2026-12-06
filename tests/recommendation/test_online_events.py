from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from recommendation import api


class FakeProducer:
    def __init__(self):
        self.produced = []

    def produce(self, topic, key, value, on_delivery):
        self.produced.append((topic, key, value))
        on_delivery(None, None)

    def flush(self, _seconds):
        return 0


def test_online_event_requires_silver_compatible_price():
    with pytest.raises(ValidationError):
        api.OnlineEvent(event_id="e1", user_id=1, product_id=2, event_type="view")


def test_publish_online_event_uses_kafka_ack_and_second_precision(monkeypatch):
    producer = FakeProducer()
    monkeypatch.setattr(api, "_kafka_producer", producer)
    event = api.OnlineEvent(
        event_id="e1", user_id=1, product_id=2, event_type="view", price="10.50",
        event_time=datetime(2024, 1, 2, 3, 4, 5, 999999, tzinfo=timezone.utc),
    )

    payload = api.publish_online_event(event)

    assert payload["event_time"] == "2024-01-02T03:04:05+00:00"
    assert payload["event_schema_version"] == 1
    assert producer.produced[0][0] == "ecommerce.events.replay"


def test_event_endpoint_returns_stream_worker_recommendations(monkeypatch):
    event = api.OnlineEvent(event_id="e2", user_id=1, product_id=2, event_type="cart", price="4.50")
    monkeypatch.setattr(api, "publish_online_event", lambda value: {
        "event_id": value.event_id, "event_time": "2024-01-02T03:04:05+00:00"})
    monkeypatch.setattr(api, "online_recommendation", lambda event_id: {
        "user_id": 1, "items": [{"product_id": 99}]})

    response = api.record_event(event)

    assert response["status"] == "processed"
    assert response["recommendations"]["items"][0]["product_id"] == 99


@pytest.mark.parametrize("overrides", [
    {"price": "-1"}, {"price": "abc"}, {"price": "   "}, {"event_id": "  "},
    {"user_id": 0}, {"quantity": 0}, {"recommendation_limit": 0},
    {"recommendation_limit": 201}, {"event_type": "refund"},
])
def test_invalid_online_events_are_rejected(overrides):
    values = dict(event_id="e1", user_id=1, product_id=2, event_type="view", price="1.00")
    values.update(overrides)
    with pytest.raises(ValidationError):
        api.OnlineEvent(**values)


def test_requested_recommendation_limit_travels_to_the_worker(monkeypatch):
    producer = FakeProducer()
    monkeypatch.setattr(api, "_kafka_producer", producer)
    event = api.OnlineEvent(event_id="e3", user_id=1, product_id=2, event_type="view",
                            price="1.00", recommendation_limit=50)
    assert api.publish_online_event(event)["recommendation_limit"] == 50

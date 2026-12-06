import json

import pytest

from recommendation import online_consumer as worker


def message(**overrides):
    event = {"event_id": "e1", "user_id": 1, "product_id": 2, "event_type": "view",
             "event_time": "2024-01-02T03:04:05+00:00"}
    event.update(overrides)
    return json.dumps(event).encode()


def test_valid_message_is_parsed():
    payload = worker.parse_message(message(user_id="7"))
    assert payload["user_id"] == 7 and payload["event_id"] == "e1"


@pytest.mark.parametrize("raw", [
    b"not json", b"[1, 2]", message(event_id=None), message(event_type="refund"),
    message(user_id="abc"), message(event_time="2024-01-02T03:04:05"),
    message(event_time="yesterday"),
])
def test_malformed_messages_are_skipped_not_fatal(raw):
    assert worker.parse_message(raw) is None


def test_result_limit_defaults_and_is_capped(monkeypatch):
    cap = worker.api.CONFIG["candidates"]["limit"]
    assert worker.result_limit({}) == 20
    assert worker.result_limit({"recommendation_limit": 50}) == 50
    assert worker.result_limit({"recommendation_limit": cap + 500}) == cap
    assert worker.result_limit({"recommendation_limit": "x"}) == 20


def test_handle_applies_once_then_stores_result_with_requested_limit(monkeypatch):
    calls = []
    monkeypatch.setattr(worker.api, "apply_online_event", lambda payload: calls.append("apply"))
    monkeypatch.setattr(worker.api, "recommendations",
                        lambda user, limit: calls.append(("recommend", user, limit)) or {"items": []})
    monkeypatch.setattr(worker.api, "store_online_recommendation",
                        lambda event_id, user, result: calls.append(("store", event_id, user)))
    worker.handle({"event_id": "e9", "user_id": 4, "recommendation_limit": 35})
    assert calls == ["apply", ("recommend", 4, 35), ("store", "e9", 4)]


def test_transient_failure_is_retried_then_raised(monkeypatch):
    attempts = {"n": 0}

    def flaky(payload):
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise RuntimeError("database restarting")

    monkeypatch.setattr(worker, "handle", flaky)
    monkeypatch.setattr(worker.time, "sleep", lambda seconds: None)
    worker.handle_with_retry({"event_id": "e1"})
    assert attempts["n"] == 3

    monkeypatch.setattr(worker, "handle", lambda payload: (_ for _ in ()).throw(RuntimeError("down")))
    with pytest.raises(RuntimeError, match="down"):
        worker.handle_with_retry({"event_id": "e1"}, attempts=2)

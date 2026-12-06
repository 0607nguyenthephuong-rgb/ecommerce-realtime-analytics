"""Exactly-once effect of apply_online_event (needs a throwaway PostgreSQL).

Opt-in: set RECO_TEST_POSTGRES_DSN, see test_online_retention.py.
"""
import os
from pathlib import Path

import pytest

DSN = os.environ.get("RECO_TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="set RECO_TEST_POSTGRES_DSN to a disposable PostgreSQL")

SQL = Path(__file__).resolve().parents[2] / "deploy" / "postgres" / "init" / "02_recommendation_tables.sql"


@pytest.fixture()
def database(monkeypatch):
    import psycopg
    from psycopg_pool import ConnectionPool

    from recommendation import api

    pool = ConnectionPool(DSN, min_size=0, max_size=2, open=True)
    monkeypatch.setattr(api, "pool", pool)
    with psycopg.connect(DSN, autocommit=True) as connection:
        connection.execute(SQL.read_text(encoding="utf-8"))
        for table in ("reco_online_recommendation", "reco_online_event", "reco_rt_session", "reco_user_profile"):
            connection.execute(f"DELETE FROM {table}")
    yield pool
    pool.close()


def event(event_id, when, kind="view", product=5):
    return {"event_id": event_id, "user_id": 1, "product_id": product, "event_type": kind,
            "event_time": when, "category_id": "c1", "brand": "b1"}


def profile(pool):
    with pool.connection() as connection:
        return connection.execute("SELECT payload FROM reco_user_profile WHERE user_id=1").fetchone()[0]


def test_redelivered_event_is_not_counted_twice(database):
    from recommendation import api

    assert api.apply_online_event(event("e1", "2024-01-02T03:00:00+00:00")) is True
    first = profile(database)
    assert api.apply_online_event(event("e1", "2024-01-02T03:00:00+00:00")) is False
    assert profile(database) == first
    assert first["evidence"] == 1.0


def test_completed_sessions_count_sessions_not_events(database):
    from recommendation import api

    for number, when in enumerate(["2024-01-02T03:00:00+00:00", "2024-01-02T03:05:00+00:00",
                                   "2024-01-02T03:10:00+00:00"]):
        api.apply_online_event(event(f"s1-{number}", when))
    assert profile(database)["completed_sessions"] == 0   # still inside the first session
    api.apply_online_event(event("s2-0", "2024-01-02T09:00:00+00:00"))  # gap > 30 min
    assert profile(database)["completed_sessions"] == 1


def test_late_event_does_not_move_last_activity_back(database):
    from recommendation import api

    api.apply_online_event(event("a", "2024-01-02T10:00:00+00:00"))
    api.apply_online_event(event("b", "2024-01-02T09:00:00+00:00"))
    assert profile(database)["last_activity"] == "2024-01-02T10:00:00+00:00"

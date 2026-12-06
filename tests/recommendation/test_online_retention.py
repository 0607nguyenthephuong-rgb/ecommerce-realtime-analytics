"""Retention of the per-event ledger and results (needs a throwaway PostgreSQL).

Opt-in: set RECO_TEST_POSTGRES_DSN to a database you do not mind filling with
reco_* tables, for example a disposable container:

    docker run -d --rm --name reco-test-pg -e POSTGRES_PASSWORD=t \
        -p 127.0.0.1:55432:5432 postgres:17-alpine
    RECO_TEST_POSTGRES_DSN=postgresql://postgres:t@127.0.0.1:55432/postgres \
        python -m pytest tests/recommendation/test_online_retention.py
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
    from psycopg.types.json import Jsonb
    from psycopg_pool import ConnectionPool

    from recommendation import api

    pool = ConnectionPool(DSN, min_size=0, max_size=2, open=True)
    monkeypatch.setattr(api, "pool", pool)
    with psycopg.connect(DSN, autocommit=True) as connection:
        connection.execute(SQL.read_text(encoding="utf-8"))
        # The schema must be re-appliable on an existing database.
        connection.execute(SQL.read_text(encoding="utf-8"))
        connection.execute("DELETE FROM reco_online_recommendation")
        connection.execute("DELETE FROM reco_online_event")
        connection.execute("""INSERT INTO reco_online_event(event_id,user_id,event_time,payload,received_at)
            VALUES ('old-with-old-result',1,now(),'{}'::jsonb, now() - interval '10 days'),
                   ('old-without-result', 1,now(),'{}'::jsonb, now() - interval '10 days'),
                   ('old-with-new-result',1,now(),'{}'::jsonb, now() - interval '10 days'),
                   ('recent',             1,now(),'{}'::jsonb, now() - interval '1 day')""")
        connection.execute("""INSERT INTO reco_online_recommendation(event_id,user_id,payload,generated_at)
            VALUES ('old-with-old-result',1,%s, now() - interval '10 days'),
                   ('old-with-new-result',1,%s, now() - interval '1 hour'),
                   ('recent',             1,%s, now() - interval '1 day')""",
                           (Jsonb({}), Jsonb({}), Jsonb({})))
    yield pool
    pool.close()


def _ids(pool, table):
    with pool.connection() as connection:
        return {row[0] for row in connection.execute(f"SELECT event_id FROM {table}")}


def test_prune_removes_only_rows_older_than_retention(database):
    from recommendation import api

    result = api.prune_online_events(7)

    assert result == {"recommendations_deleted": 1, "events_deleted": 2}
    assert _ids(database, "reco_online_recommendation") == {"old-with-new-result", "recent"}
    # An old event that still has a newer result is kept (foreign key and audit).
    assert _ids(database, "reco_online_event") == {"old-with-new-result", "recent"}


def test_prune_is_idempotent(database):
    from recommendation import api

    api.prune_online_events(7)
    assert api.prune_online_events(7) == {"recommendations_deleted": 0, "events_deleted": 0}


def test_retention_days_comes_from_environment(monkeypatch):
    from recommendation import api

    monkeypatch.delenv("RECO_ONLINE_EVENT_RETENTION_DAYS", raising=False)
    assert api.online_event_retention_days() == 7
    monkeypatch.setenv("RECO_ONLINE_EVENT_RETENTION_DAYS", "30")
    assert api.online_event_retention_days() == 30
    monkeypatch.setenv("RECO_ONLINE_EVENT_RETENTION_DAYS", "0")
    with pytest.raises(ValueError):
        api.online_event_retention_days()

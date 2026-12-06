"""projection_consumer: poison messages are skipped, a future epoch waits."""
from contextlib import contextmanager

import pytest

from recommendation import projection_consumer as pc


class FakeCursor:
    def __init__(self, rows):
        self.rows, self.sql = rows, []

    def execute(self, sql, params=None):
        self.sql.append(" ".join(sql.split()))

    def fetchone(self):
        return self.rows.pop(0) if self.rows else None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class FakeConnection:
    def __init__(self, rows):
        self.cursor_obj = FakeCursor(rows)

    @contextmanager
    def transaction(self):
        yield

    def cursor(self):
        return self.cursor_obj


SESSION = "ecommerce.reco.session_snapshots"


def test_future_epoch_raises_epoch_ahead():
    connection = FakeConnection([(1,), None])
    with pytest.raises(pc.EpochAhead):
        pc.apply_message(connection, "g", SESSION, 0, 5,
                         {"epoch": 2, "revision": 1, "user_id": 1, "session_key": "k"})


def test_missing_fields_are_poison():
    connection = FakeConnection([(1,), None])
    with pytest.raises(pc.PoisonMessage):
        pc.apply_message(connection, "g", SESSION, 0, 5, {"epoch": 1})
    assert not any("INSERT INTO reco_projection_offsets" in sql for sql in connection.cursor_obj.sql)


def test_old_epoch_is_ignored_but_offset_recorded():
    connection = FakeConnection([(3,), None])
    commit = pc.apply_message(connection, "g", SESSION, 0, 5,
                              {"epoch": 1, "revision": 1, "user_id": 1, "session_key": "k"})
    assert commit == 6
    assert any("INSERT INTO reco_projection_offsets" in sql for sql in connection.cursor_obj.sql)


def test_already_applied_offset_is_not_reprojected():
    connection = FakeConnection([(1,), (10,)])
    commit = pc.apply_message(connection, "g", SESSION, 0, 5, {"epoch": 99})
    assert commit == 10

import json

from fastapi.testclient import TestClient

from ui import control, system
from ui.app import app


def test_delta_rows_counts_live_files(tmp_path):
    log = tmp_path / "_delta_log"
    log.mkdir()
    (log / "00000000000000000000.json").write_text("\n".join(json.dumps(a) for a in [
        {"add": {"path": "a.parquet", "size": 10, "stats": json.dumps({"numRecords": 5})}},
        {"add": {"path": "b.parquet", "size": 20, "stats": json.dumps({"numRecords": 7})}}]))
    (log / "00000000000000000001.json").write_text(json.dumps({"remove": {"path": "a.parquet"}}))
    assert system.delta_rows(tmp_path) == {"rows": 7, "files": 1, "bytes": 20}


def test_pages_and_static_are_served():
    client = TestClient(app)
    assert client.get("/").status_code == 200
    assert client.get("/static/core.js").status_code == 200


def test_proxy_reports_missing_api(monkeypatch):
    monkeypatch.setattr(control, "RECO_API", "http://127.0.0.1:9")
    response = TestClient(app).get("/reco/v1/demo/users")
    assert response.status_code == 503 and "API gợi ý" in response.json()["detail"]


def test_simulation_is_validated_before_oracle_is_needed(monkeypatch):
    client = TestClient(app)
    good = {"kind": "view", "user_id": 5, "product_id": 99112345, "price": "19.90"}
    assert client.post("/api/control/simulate", json={"rows": []}).status_code == 422
    assert client.post("/api/control/simulate", json={"rows": [{**good, "kind": "boom"}]}).status_code == 422
    assert client.post("/api/control/simulate", json={"rows": [{**good, "price": "abc"}]}).status_code == 422
    monkeypatch.setattr(control, "_port", lambda host, port: False)
    response = client.post("/api/control/simulate", json={"rows": [good]})
    assert response.status_code == 503 and "Oracle" in response.json()["detail"]


def test_purchase_needs_an_outcome(monkeypatch):
    monkeypatch.setattr(control, "_port", lambda host, port: True)
    row = {"kind": "purchase", "user_id": 5, "product_id": 99112345, "price": "19.90"}
    response = TestClient(app).post("/api/control/simulate", json={"rows": [row]})
    assert response.status_code == 422 and "kết quả" in response.json()["detail"]


def test_draft_has_requested_size_and_valid_rows():
    client = TestClient(app)
    rows = client.get("/api/control/draft?count=25").json()["rows"]
    assert len(rows) == 25
    assert all((row["kind"] == "purchase") == (row["outcome"] is not None) for row in rows)
    assert len(client.get("/api/control/draft?count=9999").json()["rows"]) == 9999
    assert client.get("/api/control/draft?count=10000").status_code == 422
    assert rows[0]["delay"] == 0 and all(row["delay"] >= 0.1 for row in rows[1:])
    catalog = client.get("/api/control/catalog").json()
    assert {row["product_id"] for row in rows} <= {p["product_id"] for p in catalog["products"]}


def test_stopping_an_unknown_job_is_404():
    assert TestClient(app).post("/api/control/jobs/nope/stop").status_code == 404


class _FakeGenerator:
    """Stands in for scripts/gen_demo_traffic.py so the timing logic runs without Oracle."""
    sent = []

    class _Connection:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def connect_app(self):
        return self._Connection()

    def make_event(self, kind, product, user, price, outcome=None, quantity=1):
        return {"kind": kind, "user": user, "at": __import__("time").monotonic()}

    def process_event(self, connection, event, analytics, payments):
        self.sent.append(event)
        return "activity"


def _row(kind="view", user=5, delay=0.0):
    return {"kind": kind, "user_id": user, "product_id": 1, "price": "1.00", "quantity": 1,
            "outcome": "declined" if kind == "purchase" else None, "delay": delay}


def test_rows_are_spread_over_time(monkeypatch):
    fake = _FakeGenerator()
    fake.sent = []
    monkeypatch.setattr(control, "_generator", lambda: fake)
    control._jobs["t1"] = {"id": "t1", "total": 3, "sent": 0, "state": "running", "results": [None] * 3}
    control._run("t1", [_row(), _row(delay=0.3), _row(delay=0.3)])
    job = control._jobs["t1"]
    assert job["state"] == "done" and job["sent"] == 3
    gaps = [b["at"] - a["at"] for a, b in zip(fake.sent, fake.sent[1:])]
    assert all(gap >= 0.28 for gap in gaps)


def test_consecutive_purchases_of_one_user_keep_a_minimum_gap(monkeypatch):
    fake = _FakeGenerator()
    fake.sent = []
    monkeypatch.setattr(control, "_generator", lambda: fake)
    control._jobs["t2"] = {"id": "t2", "total": 2, "sent": 0, "state": "running", "results": [None] * 2}
    control._run("t2", [_row("purchase"), _row("purchase", delay=0.0)])
    assert fake.sent[1]["at"] - fake.sent[0]["at"] >= 0.38


def test_stop_cancels_remaining_rows(monkeypatch):
    fake = _FakeGenerator()
    fake.sent = []
    monkeypatch.setattr(control, "_generator", lambda: fake)
    control._jobs["t3"] = {"id": "t3", "total": 3, "sent": 0, "state": "running", "results": [None] * 3, "cancel": True}
    control._run("t3", [_row(), _row(delay=5), _row(delay=5)])
    assert control._jobs["t3"]["state"] == "stopped" and control._jobs["t3"]["sent"] == 0


def test_paces_differ_but_keep_the_average_gap():
    import statistics

    client = TestClient(app)
    stats = {}
    for pace in ("natural", "bursty", "fixed"):
        delays = [r["delay"] for r in client.get(f"/api/control/draft?count=600&gap=2&pace={pace}").json()["rows"][1:]]
        stats[pace] = (statistics.mean(delays), statistics.pstdev(delays))
    assert all(1.2 < mean < 2.6 for mean, _ in stats.values())
    assert stats["fixed"][1] == 0 and stats["natural"][1] > 0.5 and stats["bursty"][1] > stats["natural"][1] * 0.8


def test_no_gap_means_everything_at_once():
    rows = TestClient(app).get("/api/control/draft?count=20&gap=0").json()["rows"]
    assert {row["delay"] for row in rows} == {0}


def test_sessions_make_purchases_follow_a_view_of_the_same_item():
    rows = TestClient(app).get("/api/control/draft?count=400&purchase_pct=100&gap=1").json()["rows"]
    seen = set()
    for row in rows:
        if row["kind"] == "view":
            seen.add((row["user_id"], row["product_id"]))
        if row["kind"] == "purchase" and rows.index(row) > 40:
            assert (row["user_id"], row["product_id"]) in seen


def test_speed_must_be_at_least_one():
    row = {"kind": "view", "user_id": 5, "product_id": 1, "price": "1.00"}
    assert TestClient(app).post("/api/control/simulate", json={"rows": [row], "speed": 0}).status_code == 422


def test_bucket_sizes_cover_every_range_with_few_points():
    from ui import realtime

    for minutes in (5, 15, 60, 360, 1440, 10080, 43200):
        size = realtime.bucket_seconds(minutes)
        assert minutes * 60 / size <= 150
        assert 946684800 % size == 0   # aligned to the date_bin origin used by the SQL
    assert realtime.bucket_seconds(5) == 5 and realtime.bucket_seconds(43200) == 21600


def test_long_ranges_are_accepted_and_clamped():
    from ui import realtime

    assert realtime.MAX_MINUTES == 43200


def test_clear_history_truncates_only_the_flink_tables(monkeypatch):
    from ui import realtime

    calls = []

    class Cursor:
        def __init__(self, row):
            self.row = row

        def fetchone(self):
            return self.row

    class Conn:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, sql):
            calls.append(sql)
            return Cursor({"n": 7})

    monkeypatch.setattr(realtime.psycopg, "connect", lambda *a, **k: Conn())
    body = TestClient(app).post("/api/control/clear-history").json()
    assert body == {"payments": 7, "alerts": 7}
    assert any(sql.startswith("TRUNCATE rt_payment_minute, fraud_alerts") for sql in calls)
    assert not any("reco_" in sql for sql in calls)

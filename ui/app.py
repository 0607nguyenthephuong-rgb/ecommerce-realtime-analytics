"""Realtime dashboard API for the Flink fast path.

Run from the repo root:  uvicorn ui.app:app --port 8088
Override the DB connection with ECOMMERCE_PG_DSN.
"""
import os
from pathlib import Path

import psycopg
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from psycopg.rows import dict_row

DSN = os.environ.get(
    "ECOMMERCE_PG_DSN",
    "host=127.0.0.1 port=5433 dbname=ecommerce user=ecommerce password=ecommerce_dev_password",
)
app = FastAPI(title="Ecommerce Realtime UI")

# Same predicate everywhere: window_start inside the last N minutes.
LAST = "window_start > now() - (%(m)s::int * interval '1 minute')"


def run(sql: str, params: dict | None = None):
    try:
        with psycopg.connect(DSN, row_factory=dict_row, connect_timeout=3) as conn:
            return conn.execute(sql, params or {}).fetchall()
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail=f"Postgres: {str(exc).splitlines()[0]}")


def bucket_seconds(minutes: int) -> int:
    return 5 if minutes <= 5 else 10 if minutes <= 15 else 30


@app.get("/")
def index():
    return FileResponse(Path(__file__).with_name("index.html"))


@app.get("/api/overview")
def overview(minutes: int = 15):
    """Current window vs the previous window of the same length."""
    p = {"m": max(1, min(minutes, 720))}
    period = f"CASE WHEN {LAST} THEN 'cur' ELSE 'prev' END"
    twice = "window_start > now() - (%(m)s::int * 2 * interval '1 minute')"
    pay = run(
        f"""SELECT {period} AS period,
                   COALESCE(SUM(tx_count) FILTER (WHERE status='SUCCEEDED'),0)::bigint AS ok_tx,
                   COALESCE(SUM(tx_count) FILTER (WHERE status='DECLINED'),0)::bigint AS bad_tx,
                   COALESCE(SUM(amount_sum) FILTER (WHERE status='SUCCEEDED'),0)::float AS ok_amount,
                   COALESCE(SUM(amount_sum) FILTER (WHERE status='DECLINED'),0)::float AS bad_amount
            FROM rt_payment_minute WHERE {twice} GROUP BY 1""", p)
    lat = run(
        f"""SELECT {period} AS period, AVG(latency_ms)::float AS avg_ms,
                   percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)::float AS p95_ms
            FROM v_rt_latency WHERE {twice} GROUP BY 1""", p)
    alr = run(
        f"""SELECT CASE WHEN approved_at > now() - (%(m)s::int * interval '1 minute')
                        THEN 'cur' ELSE 'prev' END AS period, count(*)::bigint AS alerts
            FROM fraud_alerts
            WHERE approved_at > now() - (%(m)s::int * 2 * interval '1 minute') GROUP BY 1""", p)
    fresh = run("SELECT EXTRACT(EPOCH FROM now() - max(emitted_at))::float AS age_s FROM rt_payment_minute")
    out = {"minutes": p["m"], "cur": {}, "prev": {}, "freshness_s": fresh[0]["age_s"]}
    for rows in (pay, lat, alr):
        for r in rows:
            out[r.pop("period")].update(r)
    return out


@app.get("/api/series")
def series(minutes: int = 15):
    p = {"m": max(1, min(minutes, 720)), "b": bucket_seconds(minutes)}
    bin_ = "date_bin(%(b)s::int * interval '1 second', window_start, TIMESTAMPTZ '2000-01-01')"
    pay = run(
        f"""SELECT {bin_} AS t,
                   COALESCE(SUM(tx_count) FILTER (WHERE status='SUCCEEDED'),0)::bigint AS ok_tx,
                   COALESCE(SUM(tx_count) FILTER (WHERE status='DECLINED'),0)::bigint AS bad_tx,
                   COALESCE(SUM(amount_sum) FILTER (WHERE status='SUCCEEDED'),0)::float AS ok_amount,
                   COALESCE(SUM(amount_sum) FILTER (WHERE status='DECLINED'),0)::float AS bad_amount
            FROM rt_payment_minute WHERE {LAST} GROUP BY 1 ORDER BY 1""", p)
    lat = run(
        f"""SELECT {bin_} AS t,
                   percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)::float AS p95_ms
            FROM v_rt_latency WHERE {LAST} GROUP BY 1 ORDER BY 1""", p)
    return {"bucket_s": p["b"], "payments": pay, "latency": lat}


@app.get("/api/products")
def products(minutes: int = 15, limit: int = 10):
    return run(
        f"""SELECT product_id, SUM(tx_count)::bigint AS tx,
                   COALESCE(SUM(tx_count) FILTER (WHERE status='DECLINED'),0)::bigint AS declined,
                   COALESCE(SUM(amount_sum) FILTER (WHERE status='SUCCEEDED'),0)::float AS revenue
            FROM rt_payment_minute WHERE {LAST}
            GROUP BY 1 ORDER BY revenue DESC, tx DESC LIMIT %(n)s::int""",
        {"m": max(1, min(minutes, 720)), "n": max(1, min(limit, 50))})


@app.get("/api/alerts")
def alerts(limit: int = 20):
    return run(
        """SELECT user_id, first_decline, approved_at, detected_at, declines,
                  avg_declined_amount::float AS avg_declined, approved_amount::float AS approved
           FROM fraud_alerts ORDER BY approved_at DESC LIMIT %(n)s::int""",
        {"n": max(1, min(limit, 100))})

"""Realtime dashboard for the Flink fast path. Run: uvicorn ui.app:app --port 8000"""
import os
from pathlib import Path

import psycopg
from fastapi import FastAPI
from fastapi.responses import FileResponse
from psycopg.rows import dict_row

DSN = os.environ.get(
    "ECOMMERCE_PG_DSN",
    "host=127.0.0.1 port=5433 dbname=ecommerce user=ecommerce password=ecommerce_dev_password",
)
app = FastAPI(title="Ecommerce Realtime UI")


def query(sql: str, *args):
    with psycopg.connect(DSN, row_factory=dict_row) as conn:
        return conn.execute(sql, args).fetchall()


@app.get("/")
def index():
    return FileResponse(Path(__file__).with_name("index.html"))


@app.get("/api/summary")
def summary(minutes: int = 15):
    rows = query(
        """SELECT status, COALESCE(SUM(tx_count),0)::bigint AS tx,
                  COALESCE(SUM(amount_sum),0)::float AS amount
           FROM rt_payment_minute
           WHERE window_start > now() - make_interval(mins => %s) GROUP BY status""",
        minutes,
    )
    lat = query(
        """SELECT COALESCE(AVG(latency_ms),0)::int AS avg_ms, COALESCE(MAX(latency_ms),0)::int AS max_ms
           FROM v_rt_latency WHERE window_start > now() - make_interval(mins => %s)""",
        minutes,
    )[0]
    return {"minutes": minutes, "by_status": rows, "latency": lat}


@app.get("/api/series")
def series(minutes: int = 15):
    return query(
        """SELECT window_start, status, SUM(tx_count)::bigint AS tx, SUM(amount_sum)::float AS amount
           FROM rt_payment_minute
           WHERE window_start > now() - make_interval(mins => %s)
           GROUP BY 1, 2 ORDER BY 1""",
        minutes,
    )


@app.get("/api/alerts")
def alerts(limit: int = 20):
    return query(
        """SELECT user_id, first_decline, approved_at, declines,
                  avg_declined_amount::float AS avg_declined, approved_amount::float AS approved
           FROM fraud_alerts ORDER BY approved_at DESC LIMIT %s""",
        limit,
    )

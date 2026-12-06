"""Buttons of the demo: generate payment traffic, and pass calls through to the recommendation API."""
import importlib.util
import os
import random
import threading
import time
import uuid
from pathlib import Path

import httpx
from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import BaseModel, Field

from .system import RECO_API, _port

ROOT = Path(__file__).resolve().parent.parent
router = APIRouter()
_jobs = {}
_lock = threading.Lock()


def _generator():
    spec = importlib.util.spec_from_file_location("gen_demo_traffic", ROOT / "scripts" / "gen_demo_traffic.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


KINDS = ("view", "cart", "remove_from_cart", "purchase")
OUTCOMES = ("succeeded", "declined")


class Row(BaseModel):
    kind: str = Field(pattern="^(view|cart|remove_from_cart|purchase)$")
    user_id: int = Field(gt=0)
    product_id: int = Field(gt=0)
    price: str = Field(pattern=r"^\d{1,9}(\.\d{1,2})?$")
    quantity: int = Field(default=1, ge=1, le=100)
    outcome: str | None = Field(default=None, pattern="^(succeeded|declined)$")
    delay: float = Field(default=1.0, ge=0, le=60)  # seconds to wait after the previous row


class Simulation(BaseModel):
    rows: list[Row] = Field(min_length=1, max_length=20000)
    speed: float = Field(default=1, ge=1, le=1000)  # replay faster than the delays in the table


@router.get("/api/control/catalog")
def catalog():
    """What a row of the draft table may contain."""
    gen = _generator()
    return {"products": [{"product_id": p, "price": price} for p, price in gen.PRODUCTS.items()],
            "users": list(gen.USERS), "kinds": list(KINDS), "outcomes": list(OUTCOMES),
            "card_testing": {"user_id": gen.CARD_TEST_USER, "product_id": gen.CARD_TEST_PRODUCT,
                             "price": gen.CARD_TEST_PRICE}}


def _session(gen, rng, decline_pct, buyer):
    """One shopper visit: a few views, maybe a cart, and for a buyer a purchase of the same item."""
    user = rng.choice(gen.USERS)
    product = rng.choice(list(gen.PRODUCTS))
    price = gen.PRODUCTS[product]
    steps = [("view", product)] * 1
    for _ in range(rng.choice([0, 1, 1, 2])):
        steps.append(("view", rng.choice(list(gen.PRODUCTS))))
    steps.append(("view", product))
    if buyer or rng.random() < 0.25:
        steps.append(("cart", product))
        if not buyer and rng.random() < 0.3:
            steps.append(("remove_from_cart", product))
    if buyer:
        steps.append(("purchase", product))
    rows = []
    for kind, item in steps:
        row = {"kind": kind, "user_id": user, "product_id": item, "price": gen.PRODUCTS[item], "quantity": 1,
               "outcome": None}
        if kind == "purchase":
            row.update(quantity=rng.choice([1, 1, 1, 2, 3]),
                       outcome="declined" if rng.random() * 100 < decline_pct else "succeeded")
        rows.append(row)
    return rows


@router.get("/api/control/draft")
def draft(count: int = Query(default=10, ge=1, le=9999), decline_pct: float = Query(default=20, ge=0, le=100),
          purchase_pct: float = Query(default=40, ge=0, le=100), gap: float = Query(default=1.5, ge=0, le=60),
          pace: str = Query(default="natural", pattern="^(natural|bursty|fixed)$")):
    """`count` transactions as an editable table; nothing is sent.

    Events come as shopper sessions (views, cart, purchase) that overlap in time. `pace` decides the
    timing: natural = random (exponential) gaps, bursty = rushes and lulls, fixed = equal gaps.
    `gap` is the average number of seconds between two transactions.
    """
    gen = _generator()
    rng = random.Random()
    if pace == "fixed":
        rows = []
        while len(rows) < count:
            rows.extend(_session(gen, rng, decline_pct, rng.random() * 100 < purchase_pct))
        rows = rows[:count]
        for index, row in enumerate(rows):
            row["delay"] = 0 if not index or not gap else round(gap, 1)
        return {"rows": rows}
    per_session = 3.0
    events, clock, rush, left = [], 0.0, False, 0
    while len(events) < count * 1.3 + 10:
        if pace == "bursty":
            if left <= 0:
                rush, left = not rush, rng.randint(6, 20)
            left -= 1
        factor = (0.25 if rush else 2.0) if pace == "bursty" else 1.0
        clock += rng.expovariate(1 / max(gap * per_session * factor, 1e-6)) if gap else 0.0
        at = clock
        for row in _session(gen, rng, decline_pct, rng.random() * 100 < purchase_pct):
            at += rng.expovariate(1 / max(gap * 1.2, 1e-6)) if gap else 0.0
            events.append((at, row))
    events.sort(key=lambda pair: pair[0])
    chosen = events[:count]
    span = chosen[-1][0] - chosen[0][0]
    # Overlapping sessions make the raw stream denser than asked: rescale so the average gap is `gap`.
    scale = gap * (count - 1) / span if span > 0 and gap else 1.0
    rows, previous = [], chosen[0][0]
    for at, row in chosen:
        row["delay"] = 0 if not rows else round(min(max((at - previous) * scale, 0.1 if gap else 0), max(10 * gap, 3)), 1)
        previous = at
        rows.append(row)
    return {"rows": rows}


def _run(job_id, rows, speed=1.0):
    job = _jobs[job_id]
    try:
        gen = _generator()
        analytics = os.environ.get("ECOMMERCE_TOPIC", "ecommerce.events.replay")
        payments = os.environ.get("ECOMMERCE_PAYMENTS_TOPIC", "ecommerce.payments")
        with gen.connect_app() as connection:
            previous = None
            for index, row in enumerate(rows):
                wait = (row["delay"] / speed) if index else 0
                # The card-testing pattern is ordered by the Kafka record time (ms): consecutive
                # purchases of one user need a gap, otherwise D, D, D, A can land in the same ms.
                if previous and previous["kind"] == "purchase" and row["kind"] == "purchase" \
                        and previous["user_id"] == row["user_id"]:
                    wait = max(wait, 0.4)
                deadline = time.monotonic() + wait
                while time.monotonic() < deadline:
                    if job.get("cancel"):
                        break
                    time.sleep(min(0.1, max(deadline - time.monotonic(), 0)))
                if job.get("cancel"):
                    job["state"] = "stopped"
                    job["finished"] = time.time()
                    return
                event = gen.make_event(row["kind"], row["product_id"], row["user_id"], row["price"],
                                       outcome=(row["outcome"] or "succeeded") if row["kind"] == "purchase" else None,
                                       quantity=row["quantity"] if row["kind"] == "purchase" else 1)
                try:
                    job["results"][index] = gen.process_event(connection, event, analytics, payments)
                except Exception as exc:
                    job["results"][index] = "error: " + str(exc).splitlines()[0][:80]
                job["sent"] += 1
                previous = row
        job["state"] = "done"
    except Exception as exc:
        job.update(state="error", error=str(exc).splitlines()[0][:200])
    job["finished"] = time.time()


@router.post("/api/control/simulate")
def simulate(request: Simulation):
    if not _port("127.0.0.1", 1521):
        raise HTTPException(503, "Oracle chưa chạy. Bật: docker compose --profile oracle up -d oracle, rồi bash scripts/mode.sh demo")
    rows = [row.model_dump() for row in request.rows]
    for index, row in enumerate(rows, 1):
        if row["kind"] == "purchase" and row["outcome"] is None:
            raise HTTPException(422, f"dòng {index}: giao dịch mua cần kết quả thanh toán")
    with _lock:
        if any(job["state"] == "running" for job in _jobs.values()):
            raise HTTPException(409, "đang có một đợt mô phỏng chạy, hãy chờ nó xong")
        job_id = uuid.uuid4().hex[:8]
        _jobs[job_id] = {"id": job_id, "total": len(rows), "sent": 0, "state": "running",
                         "started": time.time(), "results": [None] * len(rows)}
    threading.Thread(target=_run, args=(job_id, rows, request.speed), daemon=True).start()
    return _jobs[job_id]


@router.post("/api/control/jobs/{job_id}/stop")
def stop(job_id: str):
    job = _jobs.get(job_id)
    if job is None:
        raise HTTPException(404, "không có đợt mô phỏng này")
    job["cancel"] = True
    return {"id": job_id, "stopping": True}


@router.get("/api/control/jobs")
def jobs():
    return sorted(_jobs.values(), key=lambda job: -job["started"])[:5]


@router.api_route("/reco/{path:path}", methods=["GET", "POST"])
async def reco(path: str, request: Request):
    """Pass-through to the recommendation API, so the page needs no CORS."""
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            upstream = await client.request(request.method, f"{RECO_API}/{path}", params=request.query_params,
                                            content=await request.body(),
                                            headers={"content-type": request.headers.get("content-type", "application/json")})
    except httpx.HTTPError:
        raise HTTPException(503, "API gợi ý chưa chạy. Bật: python -m recommendation.cli serve")
    return Response(upstream.content, status_code=upstream.status_code,
                    media_type=upstream.headers.get("content-type", "application/json"))

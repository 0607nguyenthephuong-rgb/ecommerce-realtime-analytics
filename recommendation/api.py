"""Recommendation reads plus the direct, Kafka-backed online event boundary."""
import json
import os
import logging
import time
import uuid
from contextlib import asynccontextmanager, contextmanager
from decimal import Decimal, InvalidOperation
from datetime import datetime, timedelta, timezone
from threading import Lock
from typing import Literal

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field, field_validator
from psycopg_pool import ConnectionPool
from psycopg.types.json import Jsonb

from . import calibration
from .config import DEFAULT_CONFIG, kafka_bootstrap, load_config, postgres_dsn
from .feature_schema import FEATURES
from .features import build_features
from .retrieval import generate_candidates
from .stores.postgres import PostgresStore
from .train import load_verified_model


LOG = logging.getLogger(__name__)


CONFIG = load_config(os.environ.get("RECO_CONFIG", DEFAULT_CONFIG))
DSN = postgres_dsn()
# The sync endpoints run in a thread pool and /v1/events polls the database while
# it waits, so a handful of connections is not enough under concurrent requests.
pool = ConnectionPool(DSN, min_size=0, max_size=int(os.environ.get("RECO_DB_POOL_MAX", "10")), open=False)


@asynccontextmanager
async def lifespan(_app):
    pool.open()
    LOG.info("recommendation clock mode=%s (replay: 'now' is data_as_of; "
             "live: 'now' is the wall clock; see configs/recommendation.yaml)",
             CONFIG["clock"]["mode"])
    try:
        yield
    finally:
        pool.close()


app = FastAPI(title="Ecommerce Recommendation", lifespan=lifespan)
_loaded_model = None
_loaded_version = None
_kafka_producer = None
_kafka_lock = Lock()


class OnlineEvent(BaseModel):
    """A behaviour signal, not an order or payment authorization."""

    event_id: str = Field(min_length=1, max_length=256)
    user_id: int = Field(gt=0)
    product_id: int = Field(gt=0)
    event_type: Literal["view", "cart", "remove_from_cart", "purchase"]
    event_time: datetime | None = None
    category_id: str | None = Field(default=None, max_length=256)
    category_code: str | None = Field(default=None, max_length=512)
    brand: str | None = Field(default=None, max_length=256)
    price: str = Field(min_length=1, max_length=64)
    quantity: int | None = Field(default=None, gt=0)
    user_session: str | None = Field(default=None, max_length=256)
    recommendation_limit: int = Field(default=20, ge=1, le=200)

    @field_validator("event_id", "category_id", "category_code", "brand", "price", "user_session")
    @classmethod
    def strip_optional_strings(cls, value):
        if value is None:
            return None
        value = value.strip()
        if not value:
            raise ValueError("must not be blank")
        return value

    @field_validator("price")
    @classmethod
    def validate_price(cls, value):
        try:
            amount = Decimal(value)
        except (InvalidOperation, ValueError) as exc:
            raise ValueError("must be a decimal number") from exc
        if not amount.is_finite() or amount < 0:
            raise ValueError("must be a non-negative decimal number")
        return format(amount, "f")


def kafka_producer():
    """Create one thread-safe producer lazily, so API startup needs no broker."""
    global _kafka_producer
    with _kafka_lock:
        if _kafka_producer is None:
            try:
                from confluent_kafka import Producer
            except ImportError as exc:
                raise RuntimeError("confluent-kafka is not installed") from exc
            _kafka_producer = Producer({
                "bootstrap.servers": kafka_bootstrap(),
                "enable.idempotence": True,
            })
    return _kafka_producer


def publish_online_event(event: OnlineEvent):
    """Return only after Kafka acknowledges the event, or raise a safe error."""
    occurred_at = event.event_time or datetime.now(timezone.utc)
    if occurred_at.tzinfo is None or occurred_at.utcoffset() is None:
        raise HTTPException(422, "event_time must include a timezone")
    # recommendation_limit stays in the payload: the Kafka worker reads it to size the result.
    payload = event.model_dump()
    # Silver's source timestamp format is second precision. Keeping that
    # contract avoids rejecting a browser event whose default timestamp has
    # Python microseconds.
    payload["event_time"] = occurred_at.astimezone(timezone.utc).replace(microsecond=0).isoformat()
    payload["ingestion_time"] = time.time()
    payload["event_schema_version"] = 1
    delivery_error = []

    def delivered(error, _message):
        if error is not None:
            delivery_error.append(str(error))

    try:
        producer = kafka_producer()
        producer.produce(
            os.environ.get("ECOMMERCE_TOPIC", "ecommerce.events.replay"),
            key=str(event.user_id),
            value=json.dumps(payload, separators=(",", ":")),
            on_delivery=delivered,
        )
        pending = producer.flush(10)
    except Exception as exc:
        LOG.exception("Could not publish online event event_id=%s", event.event_id)
        raise HTTPException(503, "event stream unavailable; retry with the same event_id") from exc
    if pending or delivery_error:
        raise HTTPException(503, "event stream unavailable; retry with the same event_id")
    return payload


def _empty_session(occurred_at):
    return {
        "started_at": occurred_at.isoformat(), "positive_count": 0,
        "view_count": 0, "cart_count": 0, "purchase_count": 0,
        "remove_count": 0, "unique_items": 0, "unique_categories": 0,
        "unique_brands": 0, "duration_seconds": 0, "last_age_seconds": 0,
        "recent_items": [], "current_cart": [], "purchased_items": [],
        "category_affinity": {}, "brand_affinity": {},
    }


def _update_affinity(session, name, value, weight):
    if not value or weight <= 0:
        return
    affinity = dict(session.get(name, {}))
    affinity[value] = float(affinity.get(value, 0)) + weight
    total = sum(affinity.values())
    session[name] = {key: score / total for key, score in affinity.items()} if total else {}


def _normalise(values):
    total = sum(values.values())
    return {key: value / total for key, value in values.items()} if total else {}


@contextmanager
def _pooled(connection=None):
    """The caller's connection (already in a transaction), or one from the pool."""
    if connection is not None:
        yield connection
    else:
        with pool.connection() as own:
            yield own


def update_longterm_profile(payload, connection=None, completed_session=None):
    """Decay historical preferences, then add the just-observed behaviour.

    completed_session says whether this event closed a previous session. None
    keeps the older behaviour of counting one per weighted event.
    """
    occurred_at = datetime.fromisoformat(payload["event_time"])
    user_id, event_type = payload["user_id"], payload["event_type"]
    weight = {"view": 1.0, "cart": 3.0, "purchase": 6.0, "remove_from_cart": 0.0}[event_type]
    profile_config = CONFIG["profile"]
    half_life = float(profile_config["half_life_days"])
    minimum = float(profile_config["minimum_decayed_evidence"])
    category = payload.get("category_id") or payload.get("category_code")

    with _pooled(connection) as connection:
        with connection.transaction():
            row = connection.execute("SELECT payload FROM reco_user_profile WHERE user_id=%s FOR UPDATE", (user_id,)).fetchone()
            current = dict(row[0]) if row else {}
            last = datetime.fromisoformat(current.get("last_activity", payload["event_time"]))
            elapsed_days = max((occurred_at - last).total_seconds() / 86400, 0)
            decay = 0.5 ** (elapsed_days / half_life)
            evidence = float(current.get("decayed_evidence", current.get("evidence", 0))) * decay + weight
            category_mass = {key: float(value) * float(current.get("decayed_evidence", 1)) * decay
                             for key, value in current.get("category_affinity", {}).items()}
            brand_mass = {key: float(value) * float(current.get("decayed_evidence", 1)) * decay
                          for key, value in current.get("brand_affinity", {}).items()}
            if weight:
                if category: category_mass[category] = category_mass.get(category, 0) + weight
                if payload.get("brand"): brand_mass[payload["brand"]] = brand_mass.get(payload["brand"], 0) + weight
            first = current.get("first_activity", payload["event_time"])
            sessions = int(current.get("completed_sessions", 0)) + int(bool(weight) if completed_session is None else completed_session)
            purchases = int(current.get("purchase_count", 0)) + int(event_type == "purchase")
            current.update({
                "eligible": evidence >= minimum,
                "completed_sessions": sessions,
                "active_days": int(current.get("active_days", 0)) + int(elapsed_days >= 1),
                "session_item_interactions": int(current.get("session_item_interactions", 0)) + int(bool(weight)),
                "evidence": evidence, "decayed_evidence": evidence,
                "confidence": evidence / (evidence + float(profile_config["confidence_prior_sessions"])),
                "category_affinity": _normalise(category_mass),
                "category_shrunk": _normalise(category_mass), "brand_affinity": _normalise(brand_mass),
                "purchase_count": purchases, "repeat_ratio": current.get("repeat_ratio", 0),
                "first_activity": first,
                # An event that arrives late must not move the last activity backwards.
                "last_activity": max(last, occurred_at).isoformat(),
                "price": current.get("price", {}), "repeat": current.get("repeat", {}),
            })
            valid_until = occurred_at + timedelta(days=int(profile_config["history_days"]))
            connection.execute("""INSERT INTO reco_user_profile(user_id,profile_version,eligibility_valid_until,data_as_of,payload)
                VALUES (%s,%s,%s,%s,%s) ON CONFLICT(user_id) DO UPDATE SET
                profile_version=excluded.profile_version,eligibility_valid_until=excluded.eligibility_valid_until,
                data_as_of=excluded.data_as_of,payload=excluded.payload,published_at=now()""",
                (user_id, "online-decay-v1", valid_until, occurred_at, Jsonb(current)))


def prune_longterm_profiles(as_of):
    """Remove profiles that expired or have decayed below the evidence floor."""
    profile_config = CONFIG["profile"]
    with pool.connection() as connection:
        with connection.transaction():
            result = connection.execute("""DELETE FROM reco_user_profile
                WHERE eligibility_valid_until < %s
                OR (EXTRACT(day FROM %s - (payload->>'first_activity')::timestamptz) >= %s
                    AND COALESCE((payload->>'decayed_evidence')::double precision, 0)
                        * power(0.5, GREATEST(EXTRACT(epoch FROM %s - (payload->>'last_activity')::timestamptz), 0)
                          / 86400.0 / %s) < %s)""",
                (as_of, as_of, int(profile_config["minimum_profile_age_days"]), as_of,
                 float(profile_config["half_life_days"]), float(profile_config["minimum_decayed_evidence"])))
    return result.rowcount


def online_event_retention_days():
    """How long the idempotency ledger and per-event results are kept (default 7).

    This is an environment setting, not a configs/recommendation.yaml key: a
    changed YAML changes config_hash and forces an explicit backfill.
    """
    days = int(os.environ.get("RECO_ONLINE_EVENT_RETENTION_DAYS", "7"))
    if days < 1:
        raise ValueError("RECO_ONLINE_EVENT_RETENTION_DAYS must be at least 1")
    return days


def prune_online_events(retention_days=None):
    """Delete old rows of reco_online_event / reco_online_recommendation.

    Both tables gain one row per event and would otherwise grow forever. An
    event whose id is retried after the retention window is processed again.
    Results go first because reco_online_recommendation references the event;
    an event that still has a newer result is kept.
    """
    days = online_event_retention_days() if retention_days is None else int(retention_days)
    with pool.connection() as connection:
        with connection.transaction():
            results = connection.execute(
                "DELETE FROM reco_online_recommendation "
                "WHERE generated_at < now() - make_interval(days => %s)", (days,)).rowcount
            events = connection.execute(
                "DELETE FROM reco_online_event e "
                "WHERE e.received_at < now() - make_interval(days => %s) "
                "AND NOT EXISTS (SELECT 1 FROM reco_online_recommendation r "
                "                WHERE r.event_id = e.event_id)", (days,)).rowcount
    return {"recommendations_deleted": results, "events_deleted": events}


def update_online_session(payload, connection=None):
    """Apply an event to the session synchronously; False when it was already seen."""
    return _apply_session(payload, connection) is not None


def apply_online_event(payload):
    """Ledger, session and long-term profile in ONE transaction.

    A redelivered or retried event_id is recognised by the ledger and changes
    nothing, so neither the session nor the profile is counted twice. Returns
    False for such a duplicate.
    """
    with pool.connection() as connection:
        with connection.transaction():
            applied = _apply_session(payload, connection)
            if applied is None:
                return False
            update_longterm_profile(payload, connection,
                                    completed_session=int(applied["closed_previous_session"]))
            return True


def _apply_session(payload, connection=None):
    """Session update; None for a duplicate, otherwise details for the profile."""
    occurred_at = datetime.fromisoformat(payload["event_time"])
    weights = {"view": 1.0, "cart": 3.0, "purchase": 6.0, "remove_from_cart": 0.0}
    event_type, product_id, user_id = payload["event_type"], payload["product_id"], payload["user_id"]

    with _pooled(connection) as connection:
        with connection.transaction():
            cursor = connection.cursor()
            cursor.execute("""INSERT INTO reco_online_event(event_id,user_id,event_time,payload)
                VALUES (%s,%s,%s,%s) ON CONFLICT(event_id) DO NOTHING RETURNING event_id""",
                (payload["event_id"], user_id, occurred_at, Jsonb(payload)))
            inserted = cursor.fetchone() is not None
            if not inserted:
                return None
            cursor.execute("SELECT stream_epoch FROM reco_control WHERE singleton=true FOR SHARE")
            row = cursor.fetchone()
            if row is None:
                raise HTTPException(503, "recommendation control unavailable")
            epoch = row[0]
            cursor.execute("""SELECT session_key,epoch,revision,last_event_time,payload
                FROM reco_rt_session WHERE user_id=%s FOR UPDATE""", (user_id,))
            existing = cursor.fetchone()
            gap = timedelta(minutes=CONFIG["session"]["gap_minutes"])
            new_session = (existing is None or existing[1] != epoch or
                           occurred_at - existing[3] > gap)
            if new_session:
                session_key = f"api-{user_id}-{payload['event_id']}"
                revision, session = 1, _empty_session(occurred_at)
            else:
                session_key, _, revision, _, session = existing
                revision += 1
                session = dict(session)
                session.setdefault("started_at", existing[3].isoformat())

            session["last_age_seconds"] = 0
            started_at = datetime.fromisoformat(session["started_at"])
            session["duration_seconds"] = max((occurred_at - started_at).total_seconds(), 0)
            counts = {"view": "view_count", "cart": "cart_count", "purchase": "purchase_count",
                      "remove_from_cart": "remove_count"}
            session[counts[event_type]] = int(session.get(counts[event_type], 0)) + 1
            weight = weights[event_type]
            if weight:
                session["positive_count"] = int(session.get("positive_count", 0)) + 1
                recent = [int(item) for item in session.get("recent_items", []) if int(item) != product_id]
                recent.append(product_id)
                session["recent_items"] = recent[-CONFIG["session"]["recent_items_limit"]:]
                _update_affinity(session, "category_affinity", payload.get("category_id") or payload.get("category_code"), weight)
                _update_affinity(session, "brand_affinity", payload.get("brand"), weight)
            cart = {int(item) for item in session.get("current_cart", [])}
            purchased = {int(item) for item in session.get("purchased_items", [])}
            if event_type == "cart":
                cart.add(product_id)
            elif event_type in ("remove_from_cart", "purchase"):
                cart.discard(product_id)
            if event_type == "purchase":
                purchased.add(product_id)
            session["current_cart"] = sorted(cart)
            session["purchased_items"] = sorted(purchased)
            session["unique_items"] = len(set(session["recent_items"]))
            session["unique_categories"] = len(session.get("category_affinity", {}))
            session["unique_brands"] = len(session.get("brand_affinity", {}))
            cursor.execute("""INSERT INTO reco_rt_session
                (user_id,session_key,epoch,revision,last_event_time,payload,source_offsets)
                VALUES (%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT(user_id) DO UPDATE SET session_key=excluded.session_key,
                    epoch=excluded.epoch,revision=excluded.revision,
                    last_event_time=excluded.last_event_time,payload=excluded.payload,
                    source_offsets=excluded.source_offsets,published_at=now()""",
                (user_id, session_key, epoch, revision, occurred_at, Jsonb(session), Jsonb({"source": "api"})))
    return {"new_session": new_session,
            "closed_previous_session": bool(new_session and existing is not None)}


def store_online_recommendation(event_id, user_id, recommendation):
    """Persist worker output so the HTTP request can fetch the exact event result."""
    safe_payload = json.loads(json.dumps(recommendation, default=str))
    with pool.connection() as connection:
        with connection.transaction():
            connection.execute("""INSERT INTO reco_online_recommendation(event_id,user_id,payload)
                VALUES (%s,%s,%s) ON CONFLICT(event_id) DO UPDATE SET
                  user_id=excluded.user_id,payload=excluded.payload,generated_at=now()""",
                (event_id, user_id, Jsonb(safe_payload)))


def online_recommendation(event_id):
    with pool.connection() as connection:
        row = connection.execute("SELECT payload FROM reco_online_recommendation WHERE event_id=%s", (event_id,)).fetchone()
    return row[0] if row else None


def model_for(version):
    global _loaded_model, _loaded_version
    if not version:
        return None
    if version != _loaded_version:
        root = os.environ.get("RECO_MODEL_ROOT", "models/recommendation")
        try:
            candidate, _ = load_verified_model(root, version)
        except (FileNotFoundError, ValueError, ImportError):
            return None
        _loaded_model, _loaded_version = candidate, version
        global _loaded_calibration
        _loaded_calibration = calibration.load(root, version)
    return _loaded_model


_loaded_calibration = None


def explain_items(model, candidates, features, wanted, top=6):
    """Per-item feature contributions (LightGBM SHAP values) for the items to be shown.

    A contribution is how far a feature moved this item's score away from the
    model's average score; positive pushes it up the list.
    """
    import numpy as np

    matrix = np.asarray(features, dtype=np.float32)
    contributions = model.predict(matrix, pred_contrib=True)
    result = {}
    for position, candidate in enumerate(candidates):
        if candidate.product_id not in wanted:
            continue
        row = contributions[position]
        ranked = sorted(range(len(FEATURES)), key=lambda index: -abs(row[index]))[:top]
        result[candidate.product_id] = {
            "base": round(float(row[-1]), 4),
            "features": [{"feature": FEATURES[index], "value": round(float(matrix[position][index]), 4),
                          "contribution": round(float(row[index]), 4)} for index in ranked]}
    return result


def prune_reference_time(event_time):
    """Time against which profiles are judged expired when pruning.

    In replay mode the data clock is data_as_of; an event stamped with the wall
    clock must not make every historical profile look expired.
    """
    if CONFIG["clock"]["mode"] != "replay":
        return event_time
    with pool.connection() as connection:
        row = connection.execute("SELECT data_as_of FROM reco_control WHERE singleton=true").fetchone()
    return min(event_time, row[0]) if row and row[0] else event_time


def default_min_probability():
    """Minimum probability applied when a request does not give one (0 = off)."""
    try:
        return max(0.0, min(float(os.environ.get("RECO_MIN_PROBABILITY", "0") or 0), 1.0))
    except ValueError:
        return 0.0


@app.get("/health/live")
def live():
    return {"status": "ok"}


@app.get("/health/ready")
def ready():
    try:
        with pool.connection() as connection:
            row = connection.execute(
                "SELECT active_bundle, active_index, active_model FROM reco_control WHERE singleton=true").fetchone()
            if row is None or row[0] is None:
                raise HTTPException(503, "recommendation bundle unavailable")
        # Ready needs a bundle; the index and model are optional (the ranker falls
        # back to retrieval scores), so they are reported rather than required.
        return {"status": "ready", "neighbor_index": row[1] is not None, "model": row[2] is not None}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(503, "PostgreSQL unavailable") from exc


@app.get("/v1/recommendation/status")
def status():
    with pool.connection() as connection:
        row = connection.execute("SELECT active_bundle,active_index,active_model,data_as_of,updated_at,stream_epoch FROM reco_control WHERE singleton=true").fetchone()
    if row is None:
        raise HTTPException(503, "recommendation control unavailable")
    return dict(zip(("feature_bundle_version", "neighbor_index_version", "model_version", "data_as_of", "published_at", "stream_epoch"), row))


@app.post("/v1/events")
def record_event(event: OnlineEvent):
    """Publish one event; the Kafka worker updates session and model output."""
    if event.recommendation_limit > CONFIG["candidates"]["limit"]:
        raise HTTPException(422, "recommendation_limit exceeds configured candidate cap")
    payload = publish_online_event(event)
    timeout = float(os.environ.get("RECO_EVENT_WAIT_SECONDS", "2"))
    deadline = time.monotonic() + max(timeout, 0)
    recommendation = online_recommendation(payload["event_id"])
    while recommendation is None and time.monotonic() < deadline:
        time.sleep(0.05)
        recommendation = online_recommendation(payload["event_id"])
    response = {"status": "processed" if recommendation else "accepted",
                "event_id": payload["event_id"], "event_time": payload["event_time"]}
    if recommendation:
        response["recommendations"] = recommendation
    else:
        response["result_url"] = f"/v1/events/{payload['event_id']}/recommendations"
    return response


@app.get("/v1/events/{event_id}/recommendations")
def event_recommendations(event_id: str):
    recommendation = online_recommendation(event_id)
    if recommendation is None:
        raise HTTPException(404, "recommendation for event is not ready")
    return recommendation


@app.get("/v1/recommendations")
def recommendations(user_id: int = Query(gt=0), limit: int = Query(default=20, ge=1, le=200),
                    min_probability: float | None = Query(default=None, ge=0, le=1),
                    explain: bool = Query(default=False)):
    """Ranked items. With a calibrated model each item carries `probability`
    (chance it is carted or bought within 24 h); `min_probability` (or the
    RECO_MIN_PROBABILITY default) drops items below it, so the list can be shorter or empty."""
    started = time.monotonic()
    if not isinstance(min_probability, (int, float)):  # called directly, not through HTTP
        min_probability = default_min_probability()
    explain = explain is True
    if limit > CONFIG["candidates"]["limit"]:
        raise HTTPException(422, "limit exceeds configured candidate cap")
    with pool.connection() as connection:
        with connection.transaction():
            connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            control = connection.execute("SELECT active_bundle,active_index,active_model,data_as_of,stream_epoch FROM reco_control WHERE singleton=true").fetchone()
            if control is None or control[3] is None:
                raise HTTPException(503, "recommendation bundle unavailable")
            bundle, index, model_version, cutoff, stream_epoch = control
            business_now = datetime.now(timezone.utc) if CONFIG["clock"]["mode"] == "live" else cutoff
            raw_profile = connection.execute("SELECT eligibility_valid_until,payload FROM reco_user_profile WHERE user_id=%s", (user_id,)).fetchone()
            raw_session = connection.execute("SELECT last_event_time,payload FROM reco_rt_session WHERE user_id=%s AND epoch=%s", (user_id,stream_epoch)).fetchone()
            profile_expired = bool(raw_profile and raw_profile[0] and raw_profile[0] <= business_now)
            profile = raw_profile[1] if raw_profile and not profile_expired else {}
            session_stale = bool(raw_session and raw_session[0] + timedelta(minutes=CONFIG["session"]["gap_minutes"]) < business_now)
            session = raw_session[1] if raw_session and not session_stale else {}
            if session:
                session["last_age_seconds"] = max((business_now - raw_session[0]).total_seconds(), 0)
            context = {"cutoff": business_now, "profile": profile, "session": session,
                       "profile_expired": profile_expired, "session_stale": session_stale,
                       "recent_items": session.get("recent_items", []),
                       "current_cart": session.get("current_cart", []),
                       "purchased_in_session": session.get("purchased_items", [])}
            store = PostgresStore(connection, bundle, index, stream_epoch)
            candidates = generate_candidates(context, store, CONFIG["candidates"])
            features = build_features(context, candidates, store)
            model = model_for(model_version)
            if model is not None and features:
                import numpy as np
                scores = model.predict(np.asarray(features, dtype=np.float32))
                scored = sorted(zip(candidates, scores), key=lambda pair: (-pair[1], pair[0].product_id))
            else:
                scored = [(candidate, candidate.score) for candidate in candidates]
            contributions = {}
            if explain and model is not None and features:
                contributions = explain_items(model, candidates, features, {c.product_id for c, _ in scored[:limit]})
            probabilities = None
            if model is not None and features and _loaded_calibration:
                probabilities = calibration.apply_platt([score for _, score in scored], *_loaded_calibration)
            items, dropped = [], 0
            for position, (candidate, score) in enumerate(scored):
                item = {"product_id": candidate.product_id, "score": float(score),
                        "sources": sorted(candidate.sources)}
                if candidate.product_id in contributions:
                    item["explanation"] = contributions[candidate.product_id]
                if probabilities is not None:
                    item["probability"] = round(float(probabilities[position]), 6)
                    if item["probability"] < min_probability:
                        dropped += 1
                        continue
                if len(items) < limit:
                    items.append(item)
    reason = "profile_expired" if profile_expired else ("new_or_ineligible_user" if not profile else None)
    if reason is None and session_stale:
        reason = "session_stale"
    if reason is None and dropped and not items:
        reason = "below_min_probability"
    LOG.info("recommendation request user=%s latency_ms=%.1f candidates=%s returned=%s profile=%s model=%s",
             user_id, (time.monotonic()-started)*1000, len(candidates), len(items), bool(profile), model_version)
    return {"request_id": str(uuid.uuid4()), "user_id": user_id,
            "data_as_of": cutoff, "model_version": model_version if model is not None else None,
            "feature_bundle_version": bundle, "neighbor_index_version": index,
            "min_probability": min_probability if probabilities is not None else None,
            "filtered_out": dropped, "candidate_count": len(candidates),
            "source_counts": {name: sum(1 for c in candidates if name in c.sources)
                              for name in sorted({n for c in candidates for n in c.sources})},
            "profile_used": bool(profile), "fallback_reason": reason or ("model_unavailable" if model is None else None),
            "items": items}


from .demo_routes import router as demo_router  # noqa: E402  (needs the objects above)

app.include_router(demo_router)

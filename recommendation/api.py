"""Read-only recommendation API; one database snapshot per request."""
import os
import logging
import time
import uuid
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, HTTPException, Query
from psycopg_pool import ConnectionPool

from .config import DEFAULT_CONFIG, load_config
from .features import build_features
from .retrieval import generate_candidates
from .stores.postgres import PostgresStore
from .train import load_verified_model


LOG = logging.getLogger(__name__)


CONFIG = load_config(os.environ.get("RECO_CONFIG", DEFAULT_CONFIG))
DSN = os.environ.get("RECO_POSTGRES_DSN", "postgresql://ecommerce:ecommerce_dev_password@localhost:5432/ecommerce")
pool = ConnectionPool(DSN, min_size=0, max_size=4, open=False)
app = FastAPI(title="Ecommerce Recommendation")
_loaded_model = None
_loaded_version = None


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
    return _loaded_model


@app.on_event("startup")
def startup():
    pool.open()


@app.on_event("shutdown")
def shutdown():
    pool.close()


@app.get("/health/live")
def live():
    return {"status": "ok"}


@app.get("/health/ready")
def ready():
    try:
        with pool.connection() as connection:
            row = connection.execute("SELECT active_bundle FROM reco_control WHERE singleton=true").fetchone()
            if row is None or row[0] is None:
                raise HTTPException(503, "recommendation bundle unavailable")
        return {"status": "ready"}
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


@app.get("/v1/recommendations")
def recommendations(user_id: int = Query(gt=0), limit: int = Query(default=20, ge=1, le=200)):
    started = time.monotonic()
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
            items = [{"product_id": candidate.product_id, "score": float(score),
                      "sources": sorted(candidate.sources)} for candidate, score in scored[:limit]]
    reason = "profile_expired" if profile_expired else ("new_or_ineligible_user" if not profile else None)
    if reason is None and session_stale:
        reason = "session_stale"
    LOG.info("recommendation request user=%s latency_ms=%.1f candidates=%s returned=%s profile=%s model=%s",
             user_id, (time.monotonic()-started)*1000, len(candidates), len(items), bool(profile), model_version)
    return {"request_id": str(uuid.uuid4()), "user_id": user_id,
            "data_as_of": cutoff, "model_version": model_version if model is not None else None,
            "feature_bundle_version": bundle, "neighbor_index_version": index,
            "profile_used": bool(profile), "fallback_reason": reason or ("model_unavailable" if model is None else None),
            "items": items}

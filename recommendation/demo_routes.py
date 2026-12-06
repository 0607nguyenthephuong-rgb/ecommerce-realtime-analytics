"""Read-only helpers for the demo UI in ui/ (sample users, user state, product info)."""
from fastapi import APIRouter, HTTPException, Query

router = APIRouter()


def _api():
    from . import api  # imported late: api includes this router at its end
    return api


def _top(mapping, count=5):
    ranked = sorted((mapping or {}).items(), key=lambda pair: -pair[1])[:count]
    return [{"key": key, "weight": round(float(weight), 4)} for key, weight in ranked]


@router.get("/v1/demo/users")
def demo_users(limit: int = Query(default=12, ge=1, le=50)):
    """Users worth trying: those with the strongest long-term profile, then those with a live session."""
    api = _api()
    with api.pool.connection() as connection:
        control = connection.execute(
            "SELECT active_model,data_as_of,stream_epoch FROM reco_control WHERE singleton=true").fetchone()
        profiles = connection.execute(
            """SELECT user_id, (payload->>'completed_sessions')::int, (payload->>'active_days')::int,
                      (payload->>'evidence')::float
               FROM reco_user_profile WHERE (payload->>'completed_sessions')::int > 0
               ORDER BY (payload->>'evidence')::float DESC NULLS LAST, user_id
               LIMIT %s""", (limit,)).fetchall()
        sessions = []
        if control:
            sessions = connection.execute(
                "SELECT user_id FROM reco_rt_session WHERE epoch=%s ORDER BY last_event_time DESC LIMIT 10",
                (control[2],)).fetchall()
    live = {row[0] for row in sessions}
    users = [{"user_id": row[0], "eligible": True, "completed_sessions": row[1], "active_days": row[2],
              "session_active": row[0] in live} for row in profiles]
    return {"model_version": control[0] if control else None, "data_as_of": control[1] if control else None,
            "clock_mode": api.CONFIG["clock"]["mode"], "min_probability_default": api.default_min_probability(),
            "users": users, "live_session_users": sorted(live)}


@router.get("/v1/users/{user_id}/state")
def user_state(user_id: int):
    """What the recommender knows about one user: long-term profile and current session."""
    api = _api()
    with api.pool.connection() as connection:
        control = connection.execute(
            "SELECT data_as_of,stream_epoch FROM reco_control WHERE singleton=true").fetchone()
        if control is None:
            raise HTTPException(503, "recommendation bundle unavailable")
        profile = connection.execute(
            "SELECT eligibility_valid_until,payload FROM reco_user_profile WHERE user_id=%s", (user_id,)).fetchone()
        session = connection.execute(
            "SELECT last_event_time,payload FROM reco_rt_session WHERE user_id=%s AND epoch=%s",
            (user_id, control[1])).fetchone()
    body = profile[1] if profile else {}
    return {"user_id": user_id, "data_as_of": control[0],
            "profile": None if not profile else {
                "eligible": bool(body.get("eligible")), "valid_until": profile[0],
                "completed_sessions": body.get("completed_sessions"), "active_days": body.get("active_days"),
                "session_item_interactions": body.get("session_item_interactions"),
                "purchase_count": body.get("purchase_count"), "repeat_ratio": body.get("repeat_ratio"),
                "evidence": body.get("evidence"), "confidence": body.get("confidence"),
                "top_categories": _top(body.get("category_affinity")),
                "top_brands": _top(body.get("brand_affinity"))},
            "session": None if not session else {
                "last_event_time": session[0], "recent_items": session[1].get("recent_items", []),
                "current_cart": session[1].get("current_cart", []),
                "purchased_items": session[1].get("purchased_items", [])}}


@router.get("/v1/products")
def products(ids: str = Query(description="comma-separated product ids, at most 100")):
    """Catalogue facts for a list of products."""
    try:
        wanted = [int(part) for part in ids.split(",") if part.strip()][:100]
    except ValueError:
        raise HTTPException(422, "ids must be integers")
    if not wanted:
        return {"products": []}
    api = _api()
    with api.pool.connection() as connection:
        rows = connection.execute(
            "SELECT product_id,category_key,brand_key,payload FROM reco_product WHERE product_id = ANY(%s)",
            (wanted,)).fetchall()
    found = {row[0]: {"product_id": row[0], "category_id": row[1], "brand": row[2],
                      "category_code": row[3].get("category_code"), "price": row[3].get("price"),
                      "views_7d": row[3].get("views_7d"), "carts_7d": row[3].get("carts_7d"),
                      "purchases_30d": row[3].get("purchases_30d"), "age_days": row[3].get("age_days")}
             for row in rows}
    return {"products": [found.get(product_id, {"product_id": product_id, "unknown": True})
                         for product_id in wanted]}

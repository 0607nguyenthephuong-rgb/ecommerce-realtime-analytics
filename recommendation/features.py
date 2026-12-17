"""Numeric candidate features. Missing observations remain NaN with flags."""
import math
from datetime import datetime, timezone

from .feature_schema import FEATURES, SCHEMA_HASH


def build_features(context, candidates, stores, schema=FEATURES):
    rows = []
    for candidate in candidates:
        product = stores.product(candidate.product_id, context) or {}
        profile = context.get("profile") or {}
        session = context.get("session") or {}
        category = product.get("category_key")
        brand = product.get("brand_key")
        cat_aff = profile.get("category_affinity", {})
        brand_aff = profile.get("brand_affinity", {})
        price = product.get("price")
        price_stats = profile.get("price", {}).get(category, {}) if category else {}
        channel = price_stats.get("purchase") if price_stats.get("purchase", {}).get("support", 0) >= 3 else price_stats.get("browse", {})
        mean = channel.get("mean") if channel else None
        variance = channel.get("variance", 0) if channel else 0
        log_price = math.log1p(float(price)) if price is not None else float("nan")
        diff = log_price - mean if mean is not None and price is not None else float("nan")
        repeat_values = profile.get("repeat", {})
        repeat = repeat_values.get(candidate.product_id, repeat_values.get(str(candidate.product_id), {}))
        last = repeat.get("last_purchase")
        if isinstance(last, str):
            last = datetime.fromisoformat(last)
            if last.tzinfo is None:
                last = last.replace(tzinfo=timezone.utc)
        age = (context["cutoff"] - last).total_seconds()/86400 if last else float("nan")
        interval = repeat.get("mean_interval_seconds")
        values = {
            "session_positive_count": session.get("positive_count", 0),
            "session_view_count": session.get("view_count", 0),
            "session_cart_count": session.get("cart_count", 0),
            "session_purchase_count": session.get("purchase_count", 0),
            "session_remove_count": session.get("remove_count", 0),
            "session_unique_items": session.get("unique_items", 0),
            "session_unique_categories": session.get("unique_categories", 0),
            "session_unique_brands": session.get("unique_brands", 0),
            "session_duration_seconds": session.get("duration_seconds", 0),
            "session_last_age_seconds": session.get("last_age_seconds", 0),
            "session_cart_count_current": len(context.get("current_cart", ())),
            "user_eligible": int(profile.get("eligible", False)),
            "user_completed_sessions": profile.get("completed_sessions", 0),
            "user_active_days": profile.get("active_days", 0),
            "user_session_item_interactions": profile.get("session_item_interactions", 0),
            "user_evidence": profile.get("evidence", 0),
            "user_confidence": profile.get("confidence", 0),
            "user_purchase_count": profile.get("purchase_count", 0),
            "user_repeat_ratio": profile.get("repeat_ratio", 0),
            "user_profile_missing": int(not bool(profile)),
            "product_views_1d": product.get("views_1d", 0),
            "product_views_7d": product.get("views_7d", 0),
            "product_views_30d": product.get("views_30d", 0),
            "product_carts_7d": product.get("carts_7d", 0),
            "product_purchases_7d": product.get("purchases_7d", 0),
            "product_purchases_30d": product.get("purchases_30d", 0),
            "product_purchase_view_ratio": product.get("purchase_view_ratio", 0),
            "product_price_log": log_price,
            "product_age_days": product.get("age_days", float("nan")),
            "product_metadata_missing": int(not category and not brand),
            "category_session_affinity": session.get("category_affinity", {}).get(category, 0),
            "category_user_affinity": cat_aff.get(category, 0),
            "category_user_shrunk_affinity": profile.get("category_shrunk", {}).get(category, 0),
            "category_missing": int(category is None),
            "brand_session_affinity": session.get("brand_affinity", {}).get(brand, 0),
            "brand_user_affinity": brand_aff.get(brand, 0),
            "brand_missing": int(brand is None),
            "price_purchase_mean": price_stats.get("purchase", {}).get("mean", float("nan")),
            "price_browse_mean": price_stats.get("browse", {}).get("mean", float("nan")),
            "price_signed_log_difference": diff,
            "price_normalized_distance": abs(diff) / max(math.sqrt(variance), 0.1) if not math.isnan(diff) else float("nan"),
            "price_support": channel.get("support", 0) if channel else 0,
            "price_missing": int(math.isnan(diff)),
            "repeat_purchased": int(bool(repeat)),
            "repeat_count": repeat.get("count", 0),
            "repeat_days_since_last": age,
            "repeat_mean_interval_days": interval/86400 if interval is not None else float("nan"),
            "repeat_interval_support": repeat.get("interval_support", 0),
            "repeat_interval_ratio": age/(interval/86400) if interval and not math.isnan(age) else float("nan"),
            "retrieval_score": candidate.score,
            **{f"retrieval_{name}": int(name in candidate.sources) for name in ("covisitation", "category", "brand", "repeat", "trending", "fallback", "semantic")},
            "semantic_similarity": stores.semantic_similarity(candidate.product_id, context) if "semantic" in candidate.sources else 0.0,
            "session_snapshot_stale": int(context.get("session_stale", False)),
            "profile_expired": int(context.get("profile_expired", False)),
        }
        if set(values) != set(schema):
            raise ValueError("Feature schema mismatch")
        rows.append([float(values[key]) for key in schema])
    return rows

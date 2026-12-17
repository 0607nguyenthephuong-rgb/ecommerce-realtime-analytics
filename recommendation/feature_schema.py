"""Versioned, ordered numeric features for LambdaRank and heuristic fallback."""
import hashlib
import json


FEATURES = (
    "session_positive_count", "session_view_count", "session_cart_count",
    "session_purchase_count", "session_remove_count", "session_unique_items",
    "session_unique_categories", "session_unique_brands", "session_duration_seconds",
    "session_last_age_seconds", "session_cart_count_current",
    "user_eligible", "user_completed_sessions", "user_active_days",
    "user_session_item_interactions", "user_evidence", "user_confidence",
    "user_purchase_count", "user_repeat_ratio", "user_profile_missing",
    "product_views_1d", "product_views_7d", "product_views_30d",
    "product_carts_7d", "product_purchases_7d", "product_purchases_30d",
    "product_purchase_view_ratio", "product_price_log", "product_age_days",
    "product_metadata_missing", "category_session_affinity", "category_user_affinity",
    "category_user_shrunk_affinity", "category_missing", "brand_session_affinity",
    "brand_user_affinity", "brand_missing", "price_purchase_mean",
    "price_browse_mean", "price_signed_log_difference", "price_normalized_distance",
    "price_support", "price_missing", "repeat_purchased", "repeat_count",
    "repeat_days_since_last", "repeat_mean_interval_days", "repeat_interval_support",
    "repeat_interval_ratio", "retrieval_score", "retrieval_covisitation",
    "retrieval_category", "retrieval_brand", "retrieval_repeat", "retrieval_trending",
    "retrieval_fallback", "retrieval_semantic", "semantic_similarity",
    "session_snapshot_stale", "profile_expired",
)

SCHEMA_HASH = hashlib.sha256(json.dumps(FEATURES, separators=(",", ":")).encode()).hexdigest()

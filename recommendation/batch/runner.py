"""Versioned Spark/Delta feature bundles from a pinned Silver snapshot.

This correctness-first job writes immutable output bundles. It never mutates
Silver, Gold analytics, or the active serving bundle. Publication is separate.
"""
import hashlib
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

from ..config import config_hash
from .profiles import affinity_frames, price_frame


def session_frame(events, config, cutoff):
    gap = config["session"]["gap_minutes"] * 60
    order = Window.partitionBy("user_id").orderBy("event_time", "event_id")
    cumulative = order.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    prior = F.lag("event_time").over(order)
    with_gap = events.withColumn("previous_time", prior).withColumn(
        "new_session", F.when(F.col("previous_time").isNull() |
                              ((F.col("event_time").cast("long") - F.col("previous_time").cast("long")) > gap), 1).otherwise(0)
    )
    with_number = with_gap.withColumn("session_number", F.sum("new_session").over(cumulative))
    keys = with_number.groupBy("user_id", "session_number").agg(
        F.min_by("event_id", F.struct("event_time", "event_id")).alias("anchor_event_id"),
        F.min("event_time").alias("start_time"), F.max("event_time").alias("last_event_time"))
    keyed = with_number.join(keys, ["user_id", "session_number"])
    keyed = keyed.withColumn("session_key", F.sha2(F.concat(
        F.lit("10:session-v1"),
        F.length(F.col("user_id").cast("string")).cast("string"), F.lit(":"), F.col("user_id").cast("string"),
        F.length("anchor_event_id").cast("string"), F.lit(":"), F.col("anchor_event_id")), 256))
    finality_seconds = gap + config["session"]["allowed_lateness_minutes"] * 60
    keyed = keyed.withColumn("is_final", F.col("last_event_time").cast("long") + finality_seconds < F.lit(int(cutoff.timestamp())))
    return keyed


def feature_frames(keyed, config, cutoff):
    if "user_session" not in keyed.columns:
        keyed = keyed.withColumn("user_session", F.lit(None).cast("string"))
    weights = config["interaction_weights"]
    weight = F.create_map(*[part for key, value in weights.items() for part in (F.lit(key), F.lit(float(value)))])
    enriched = keyed.withColumn("positive_weight", weight[F.col("event_type")])
    sessions = enriched.groupBy("user_id", "session_key").agg(
        F.first("anchor_event_id").alias("anchor_event_id"),
        F.min("start_time").alias("start_time"),
        F.max("last_event_time").alias("last_event_time"),
        F.max("is_final").alias("is_final"),
        F.count("event_id").alias("event_count"),
        F.countDistinct(F.when(F.col("positive_weight") > 0, F.col("product_id"))).alias("positive_items"),
        F.countDistinct(F.to_date("event_time")).alias("active_days_in_session"),
        F.sort_array(F.collect_set(F.to_date("event_time"))).alias("active_dates"),
        F.sort_array(F.collect_set("user_session")).alias("source_user_sessions"),
        F.sha2(F.to_json(F.sort_array(F.collect_list(F.struct(
            "event_time", "event_id", "event_type", "product_id",
            "category_id", "brand", "observed_unit_price")))), 256).alias("content_hash"),
        F.sum((F.col("event_type") == "purchase").cast("long")).alias("purchase_events")
    ).withColumn("session_day", F.to_date("last_event_time"))
    sessions = sessions.withColumn("summary_version", F.col("content_hash")).withColumn(
        "close_after", F.expr(f"last_event_time + INTERVAL {config['session']['gap_minutes']} MINUTES")).withColumn(
        "next_finalize_at", F.expr(f"last_event_time + INTERVAL {config['session']['gap_minutes'] + config['session']['allowed_lateness_minutes']} MINUTES"))

    # One row per session-item, with the strongest action for preference mass.
    item_order = Window.partitionBy("session_key", "product_id").orderBy(F.desc("event_time"), F.desc("event_id"))
    latest = enriched.filter(F.col("positive_weight") > 0).withColumn("item_latest", F.row_number().over(item_order)).filter("item_latest=1")
    max_weight = enriched.filter(F.col("positive_weight") > 0).groupBy("session_key", "product_id").agg(
        F.max("positive_weight").alias("max_positive_weight"),
        F.min_by("event_time", F.struct("event_time", "event_id")).alias("first_positive_time")
    )
    items = latest.join(max_weight, ["session_key", "product_id"]).select(
        "session_key", "user_id", "product_id", "last_event_time", "is_final", "event_month",
        "category_id", "category_code", "brand", "price", "checkout_unit_price", "observed_unit_price", "quantity",
        "max_positive_weight", "first_positive_time")
    active = items.filter(F.col("max_positive_weight") > 0)

    # Category and brand q vectors normalize each session once, even when
    # the same item has hundreds of views.
    known_category = active.filter(F.col("category_id").isNotNull())
    cat = known_category.groupBy("session_key", "user_id", "category_id").agg(F.sum("max_positive_weight").alias("mass"))
    cat = cat.withColumn("q", F.col("mass") / F.sum("mass").over(Window.partitionBy("session_key")))
    known_brand = active.filter(F.col("brand").isNotNull())
    brand = known_brand.groupBy("session_key", "user_id", "brand").agg(F.sum("max_positive_weight").alias("mass"))
    brand = brand.withColumn("q", F.col("mass") / F.sum("mass").over(Window.partitionBy("session_key")))

    # Daily activity has event dates; completed session counts use end date.
    events_daily = enriched.groupBy("user_id", F.to_date("event_time").alias("activity_date")).agg(
        F.count("event_id").alias("event_count"),
        F.sum((F.col("positive_weight") > 0).cast("long")).alias("positive_event_count"),
        F.max("event_time").alias("last_event_time"))
    completed_daily = sessions.filter("is_final").groupBy("user_id", F.col("session_day").alias("activity_date")).agg(
        F.count("session_key").alias("completed_sessions"),
        F.sum("positive_items").alias("session_item_interactions"),
        F.sum((F.col("purchase_events") > 0).cast("long")).alias("purchase_sessions"))
    activity = events_daily.join(completed_daily, ["user_id", "activity_date"], "full").fillna(
        0, ["event_count", "positive_event_count", "completed_sessions", "session_item_interactions", "purchase_sessions"])

    day_start = F.date_sub(F.to_date(F.lit(cutoff.isoformat())), config["eligibility"]["history_days"] - 1)
    recent_start = F.date_sub(F.to_date(F.lit(cutoff.isoformat())), config["eligibility"]["recent_activity_days"] - 1)
    summary = activity.filter(F.col("activity_date") >= day_start).groupBy("user_id").agg(
        F.sum("completed_sessions").alias("completed_sessions"),
        F.countDistinct("activity_date").alias("active_days"),
        F.sum("session_item_interactions").alias("session_item_interactions"),
        F.max("last_event_time").alias("last_event_time"),
        F.max((F.col("activity_date") >= recent_start).cast("int")).alias("active_recently"))
    eligibility = config["eligibility"]
    profiles = summary.withColumn("eligible",
        (F.col("completed_sessions") >= eligibility["min_completed_sessions"]) &
        (F.col("active_days") >= eligibility["min_active_days"]) &
        (F.col("session_item_interactions") >= eligibility["min_session_item_interactions"]) &
        (F.col("active_recently") == 1))

    product_daily = enriched.groupBy("product_id", F.to_date("event_time").alias("event_date")).agg(
        *[F.sum((F.col("event_type") == name).cast("long")).alias(f"{name}_count") for name in weights],
        F.countDistinct("user_id").alias("distinct_users"))

    final_sessions = sessions.filter("is_final").select("session_key", "user_id", "session_day", "last_event_time")
    lam = 0.6931471805599453 / (config["profile"]["half_life_days"] * 86400)
    session_ref = F.to_timestamp("session_day")
    category_daily = cat.join(final_sessions, ["session_key", "user_id"]).withColumn(
        "weighted_q", F.col("q") * F.exp(F.lit(lam) * (F.col("last_event_time").cast("long") - session_ref.cast("long"))))
    category_daily = category_daily.groupBy("user_id", "session_day", "category_id").agg(
        F.sum("weighted_q").alias("category_mass"), F.count("session_key").alias("session_support"))
    brand_daily = brand.join(final_sessions, ["session_key", "user_id"]).withColumn(
        "weighted_q", F.col("q") * F.exp(F.lit(lam) * (F.col("last_event_time").cast("long") - session_ref.cast("long"))))
    brand_daily = brand_daily.groupBy("user_id", "session_day", "brand").agg(
        F.sum("weighted_q").alias("brand_mass"), F.count("session_key").alias("session_support"))
    profile_evidence, category_affinity, brand_affinity = affinity_frames(
        category_daily, brand_daily, sessions, cutoff, config)

    # Purchase history retains every distinct event, including repeated buys
    # of the same item. Window expiry is evaluated from session end day.
    purchase_projection = enriched.filter(F.col("event_type") == "purchase").join(
        final_sessions.select("session_key", "session_day"), "session_key").select(
            "event_id", "event_time", "user_id", "product_id", "session_key",
            "session_day", "category_id", "observed_unit_price")
    purchase_order = Window.partitionBy("user_id", "product_id").orderBy("event_time", "event_id")
    purchase_window_start = F.date_sub(F.to_date(F.lit(cutoff.isoformat())), config["profile"]["history_days"] - 1)
    purchase_events = purchase_projection.filter(F.col("session_day") >= purchase_window_start)
    purchase_events = purchase_events.withColumn("previous_purchase_time", F.lag("event_time").over(purchase_order))
    purchase_profile = purchase_events.groupBy("user_id", "product_id").agg(
        F.countDistinct("event_id").alias("purchase_count"),
        F.min("event_time").alias("first_purchase"), F.max("event_time").alias("last_purchase"),
        F.sum(F.when(F.col("previous_purchase_time").isNotNull(),
                     F.col("event_time").cast("long") - F.col("previous_purchase_time").cast("long")).otherwise(0)).alias("interval_sum_seconds"),
        F.count("previous_purchase_time").alias("interval_support"))
    purchase_profile = purchase_profile.withColumn("repeat_count", F.greatest(F.col("purchase_count") - 1, F.lit(0)))
    price_profile = price_frame(items, purchase_events, final_sessions, cutoff, config)

    latest_product = Window.partitionBy("product_id").orderBy(F.desc("event_time"), F.desc("event_id"))
    product_reference = enriched.filter(F.col("category_id").isNotNull() | F.col("brand").isNotNull() |
        F.col("observed_unit_price").isNotNull()).withColumn("rn", F.row_number().over(latest_product)).filter("rn=1").select(
        "product_id", "category_id", "category_code", "brand", "observed_unit_price",
        F.col("event_time").alias("last_seen_time"))
    product_first = enriched.groupBy("product_id").agg(F.min("event_time").alias("first_seen_time"))
    product_reference = product_reference.join(product_first, "product_id")
    age_days = F.datediff(F.to_date(F.lit(cutoff.isoformat())), F.col("event_date"))
    product_features = product_daily.groupBy("product_id").agg(
        *[F.sum(F.when(age_days.between(0, days - 1), F.col(f"{kind}_count")).otherwise(0)).alias(f"{kind}_{days}d")
          for days in config["product"]["windows_days"] for kind in ("view", "cart", "purchase", "remove_from_cart")])
    product_features = product_features.join(product_reference, "product_id")

    # Exact pair contributions from distinct positive session items. A
    # bounded context reduces emitted pairs; node support is diagonal.
    pair_session = active.join(final_sessions, ["session_key", "user_id", "last_event_time"]).select(
        "session_key", "user_id", "session_day", "last_event_time", "product_id", "max_positive_weight", "first_positive_time")
    position_order = Window.partitionBy("session_key").orderBy("first_positive_time", "product_id")
    pair_session = pair_session.withColumn("position", F.row_number().over(position_order)).withColumn(
        "session_items", F.count("product_id").over(Window.partitionBy("session_key")))
    left = pair_session.alias("l")
    right = pair_session.alias("r")
    distance = config["covisitation"]["context_items"]
    pairs = left.join(right, (F.col("l.session_key") == F.col("r.session_key")) &
                      (F.col("r.position") >= F.col("l.position")) &
                      (F.col("r.position") - F.col("l.position") <= distance))
    pairs = pairs.select(F.col("l.session_key").alias("session_key"),
                         F.col("l.user_id").alias("user_id"),
                         F.col("l.session_day").alias("session_day"),
                         F.col("l.product_id").alias("source_item"),
                         F.col("r.product_id").alias("target_item"),
                         (F.when(F.col("l.product_id") == F.col("r.product_id"), F.col("l.max_positive_weight"))
                          .otherwise(F.least(F.col("l.max_positive_weight"), F.col("r.max_positive_weight")))
                          / F.col("l.session_items")).alias("mass"),
                         F.col("l.last_event_time").alias("last_event_time"))
    reverse = pairs.filter(F.col("source_item") != F.col("target_item")).select(
        "session_key", "user_id", "session_day", F.col("target_item").alias("source_item"),
        F.col("source_item").alias("target_item"), "mass", "last_event_time")
    pair_rows = pairs.unionByName(reverse)
    pair_lam = 0.6931471805599453 / (config["covisitation"]["half_life_days"] * 86400)
    pair_contributions = pair_rows.withColumn("reference_mass", F.col("mass") * F.exp(
        F.lit(pair_lam) * (F.col("last_event_time").cast("long") - F.to_timestamp("session_day").cast("long"))))
    pair_contributions = pair_contributions.select("session_key", "user_id", "session_day",
        "source_item", "target_item", "reference_mass")
    pair_daily_counts = pair_contributions.groupBy("session_day", "source_item", "target_item").agg(
        F.sum("reference_mass").alias("reference_mass"), F.count("*").alias("session_support"))

    return {"sessions": sessions, "session_items": items, "category_q": cat,
            "brand_q": brand, "activity": activity, "profiles": profiles,
            "profile_evidence": profile_evidence, "category_affinity": category_affinity,
            "brand_affinity": brand_affinity,
            "product_daily": product_daily, "category_daily": category_daily,
            "brand_daily": brand_daily, "purchase_events": purchase_projection,
            "purchase_profile": purchase_profile,
            "price_profile": price_profile,
            "product_reference": product_reference, "product_features": product_features,
            "pair_contributions": pair_contributions,
            "pair_daily_counts": pair_daily_counts}


def canonical_events(spark, silver_path, source_version, cutoff):
    source = spark.read.format("delta").option("versionAsOf", source_version).load(str(silver_path))
    for name, kind in (("checkout_unit_price", "decimal(18,2)"),
                       ("quantity", "int"), ("payment_status", "string"),
                       ("event_schema_version", "int"), ("user_session", "string")):
        if name not in source.columns:
            source = source.withColumn(name, F.lit(None).cast(kind))
    source = source.withColumn("quantity_assumed", F.col("quantity").isNull() & F.col("event_schema_version").isNull())
    source = source.withColumn("observed_unit_price", F.when(
        F.col("event_type") != "purchase", F.col("price")
    ).otherwise(F.coalesce(F.col("checkout_unit_price"),
        F.when(F.col("quantity") > 0, F.col("price") / F.col("quantity")),
        F.when(F.col("quantity_assumed"), F.col("price")))))
    source = source.withColumn("price_source", F.when(F.col("event_type") != "purchase", F.lit("event_price"))
        .when(F.col("checkout_unit_price").isNotNull(), F.lit("checkout_unit_price"))
        .when(F.col("quantity") > 0, F.lit("checkout_amount_div_quantity"))
        .when(F.col("quantity_assumed"), F.lit("legacy_amount_assumed_quantity_one"))
        .otherwise(F.lit("missing")))
    return source.filter(F.col("event_time") < F.lit(cutoff)).select(
        "event_id", "event_time", "event_month", "event_type", "user_id", "product_id",
        "category_id", "category_code", "brand", "price", "checkout_unit_price",
        "observed_unit_price", "quantity", "quantity_assumed", "price_source", "payment_status",
        "user_session")


def refresh(silver_path, output_root, cutoff, config, source_frontier, source_version=None):
    if source_frontier < cutoff:
        raise ValueError("source frontier must cover the requested cutoff")
    spark = (SparkSession.builder.appName("ecommerce-recommendation-refresh")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(config["resources"]["spark_shuffle_partitions"]))
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    try:
        if source_version is None:
            source_version = spark.sql(f"DESCRIBE HISTORY delta.`{silver_path}` LIMIT 1").first()["version"]
        events = canonical_events(spark, silver_path, source_version, cutoff)
        run_id = hashlib.sha256(f"{silver_path}:{source_version}:{cutoff.isoformat()}:{source_frontier.isoformat()}:{config_hash(config)}".encode()).hexdigest()[:24]
        output = Path(output_root) / "bundles" / run_id
        if (output / "manifest.json").exists():
            return json.loads((output / "manifest.json").read_text())
        output.mkdir(parents=True, exist_ok=True)
        plan = {"run_id": run_id, "source_version": source_version,
                "source_frontier": source_frontier.isoformat(),
                "data_as_of": cutoff.isoformat(), "config_hash": config_hash(config)}
        plan_path = output / "plan.json"
        if plan_path.exists() and json.loads(plan_path.read_text()) != plan:
            raise RuntimeError("incomplete bootstrap plan differs from pinned inputs")
        plan_path.write_text(json.dumps(plan, indent=2))
        keyed = session_frame(events, config, cutoff)
        frames = feature_frames(keyed, config, cutoff)
        frames["sessions"] = frames["sessions"].withColumn("source_snapshot_version", F.lit(int(source_version)))
        frames["session_items"] = frames["session_items"].withColumn("source_snapshot_version", F.lit(int(source_version)))
        for name, frame in frames.items():
            path = output / name
            if (path / "_delta_log").exists():
                continue
            if path.exists():
                shutil.rmtree(path)
            frame.write.format("delta").mode("errorifexists").save(str(path))
        manifest = {**plan,
                    "purchase_semantics": "successful_analytics_purchase",
                    "tables": sorted(frames), "state": "READY"}
        temp = output / "manifest.json.tmp"
        temp.write_text(json.dumps(manifest, indent=2))
        temp.replace(output / "manifest.json")
        return manifest
    finally:
        spark.stop()

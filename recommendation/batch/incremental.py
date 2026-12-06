"""CDF-selected affected entities with immutable, replayable derived bundles.

Only changed users are sessionized from Silver. Changed products are recounted
from the pinned snapshot. Derived tables are rebuilt from prior immutable
state plus absolute affected rows. This is correctness-first: the derived
tables are still rewritten, so large-volume hourly targets need further IO
optimization.

The change feed is read from the previously published Silver version. Run a
refresh before scripts/compact.sh's retention (7 days by default) runs out: if
the interval is vacuumed, refresh fails and a backfill is required.
"""
import hashlib
import json
import shutil
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

from ..config import config_hash
from .profiles import affinity_frames, price_frame
from .runner import canonical_events, feature_frames, session_frame


USER_FRAMES = ("sessions", "session_items", "category_q", "brand_q",
               "activity", "category_daily", "brand_daily",
               "purchase_events", "pair_contributions")


def _read(spark, bundle, name):
    path = bundle / name
    if not (path / "_delta_log").exists():
        raise RuntimeError(f"prior bundle lacks {name}; explicit backfill with current schema required")
    return spark.read.format("delta").load(str(path))


def _replace_user(old, new, affected):
    return old.join(affected, "user_id", "left_anti").select(*old.columns).unionByName(
        new.select(*old.columns))


def _replace_product(old, new, affected):
    return old.join(affected, "product_id", "left_anti").select(*old.columns).unionByName(
        new.select(*old.columns))


def _eligibility(activity, cutoff, config):
    gate = config["eligibility"]
    day_start = F.date_sub(F.to_date(F.lit(cutoff.isoformat())), gate["history_days"] - 1)
    recent_start = F.date_sub(F.to_date(F.lit(cutoff.isoformat())), gate["recent_activity_days"] - 1)
    summary = activity.filter(F.col("activity_date") >= day_start).groupBy("user_id").agg(
        F.sum("completed_sessions").alias("completed_sessions"),
        F.countDistinct("activity_date").alias("active_days"),
        F.sum("session_item_interactions").alias("session_item_interactions"),
        F.max("last_event_time").alias("last_event_time"),
        F.max((F.col("activity_date") >= recent_start).cast("int")).alias("active_recently"))
    return summary.withColumn("eligible",
        (F.col("completed_sessions") >= gate["min_completed_sessions"]) &
        (F.col("active_days") >= gate["min_active_days"]) &
        (F.col("session_item_interactions") >= gate["min_session_item_interactions"]) &
        (F.col("active_recently") == 1))


def _purchase_profile(purchases, cutoff, config):
    start = F.date_sub(F.to_date(F.lit(cutoff.isoformat())), config["profile"]["history_days"] - 1)
    order = Window.partitionBy("user_id", "product_id").orderBy("event_time", "event_id")
    rows = purchases.filter(F.col("session_day") >= start).withColumn(
        "previous_purchase_time", F.lag("event_time").over(order))
    profile = rows.groupBy("user_id", "product_id").agg(
        F.countDistinct("event_id").alias("purchase_count"),
        F.min("event_time").alias("first_purchase"),
        F.max("event_time").alias("last_purchase"),
        F.sum(F.when(F.col("previous_purchase_time").isNotNull(),
            F.col("event_time").cast("long") - F.col("previous_purchase_time").cast("long"))
            .otherwise(0)).alias("interval_sum_seconds"),
        F.count("previous_purchase_time").alias("interval_support"))
    return profile.withColumn("repeat_count", F.greatest(F.col("purchase_count") - 1, F.lit(0)))


def _product_frames(events, config):
    weights = config["interaction_weights"]
    changed_daily = events.groupBy("product_id", F.to_date("event_time").alias("event_date")).agg(
        *[F.sum((F.col("event_type") == name).cast("long")).alias(f"{name}_count") for name in weights],
        F.countDistinct("user_id").alias("distinct_users"))
    latest = Window.partitionBy("product_id").orderBy(F.desc("event_time"), F.desc("event_id"))
    changed_reference = events.filter(F.col("category_id").isNotNull() |
        F.col("brand").isNotNull() | F.col("observed_unit_price").isNotNull())
    changed_reference = changed_reference.withColumn("rn", F.row_number().over(latest)).filter("rn=1").select(
        "product_id", "category_id", "category_code", "brand", "observed_unit_price",
        F.col("event_time").alias("last_seen_time"))
    first = events.groupBy("product_id").agg(F.min("event_time").alias("first_seen_time"))
    changed_reference = changed_reference.join(first, "product_id")
    return changed_daily, changed_reference


def _product_features(daily, reference, cutoff, config):
    age = F.datediff(F.to_date(F.lit(cutoff.isoformat())), F.col("event_date"))
    result = daily.groupBy("product_id").agg(
        *[F.sum(F.when(age.between(0, days - 1), F.col(f"{kind}_count")).otherwise(0)).alias(f"{kind}_{days}d")
          for days in config["product"]["windows_days"]
          for kind in ("view", "cart", "purchase", "remove_from_cart")])
    return result.join(reference, "product_id")


def refresh_incremental(silver_path, output_root, cutoff, config, source_frontier,
                        prior_bundle, source_version=None):
    if source_frontier < cutoff:
        raise ValueError("source frontier must cover cutoff")
    prior_bundle = Path(prior_bundle)
    prior = json.loads((prior_bundle / "manifest.json").read_text())
    previous_cutoff = datetime.fromisoformat(prior["data_as_of"])
    if cutoff <= previous_cutoff:
        raise ValueError("incremental cutoff must advance")
    if prior["config_hash"] != config_hash(config):
        raise ValueError("config changed; explicit backfill required")
    spark = (SparkSession.builder.appName("ecommerce-recommendation-incremental")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(config["resources"]["spark_shuffle_partitions"]))
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    try:
        if source_version is None:
            source_version = spark.sql(f"DESCRIBE HISTORY delta.`{silver_path}` LIMIT 1").first()["version"]
        if source_version < prior["source_version"]:
            raise RuntimeError("Silver version precedes published source version")
        identity = f"{silver_path}:{prior['run_id']}:{source_version}:{cutoff.isoformat()}:{source_frontier.isoformat()}:{config_hash(config)}"
        run_id = hashlib.sha256(identity.encode()).hexdigest()[:24]
        output = Path(output_root) / "bundles" / run_id
        if (output / "manifest.json").exists():
            return json.loads((output / "manifest.json").read_text())
        plan = {"run_id": run_id, "base_bundle": prior["run_id"],
                "source_start_version": prior["source_version"] + 1,
                "source_version": source_version, "data_as_of": cutoff.isoformat(),
                "source_frontier": source_frontier.isoformat(), "config_hash": config_hash(config)}
        output.mkdir(parents=True, exist_ok=True)
        plan_path = output / "plan.json"
        if plan_path.exists() and json.loads(plan_path.read_text()) != plan:
            raise RuntimeError("incomplete run plan differs from pinned inputs")
        plan_path.write_text(json.dumps(plan, indent=2))

        events = canonical_events(spark, silver_path, source_version, cutoff)
        visible = events.filter(F.col("event_time") >= F.lit(previous_cutoff))
        cdf_path = output / "cdf_keys"
        if not (cdf_path / "_delta_log").exists():
            if cdf_path.exists():
                shutil.rmtree(cdf_path)
            if source_version > prior["source_version"]:
                changes = (spark.read.format("delta").option("readChangeFeed", "true")
                    .option("startingVersion", prior["source_version"] + 1)
                    .option("endingVersion", source_version).load(str(silver_path)))
                changes = changes.select("user_id", "product_id")
            else:
                changes = events.limit(0).select("user_id", "product_id")
            # Includes insert, delete and both update images. Durable before
            # affected/output stages so retry never loses old entity keys.
            changes.distinct().write.format("delta").save(str(cdf_path))
        changed_keys = spark.read.format("delta").load(str(cdf_path))
        changed_users = changed_keys.select("user_id")
        changed_products = changed_keys.select("product_id")
        due = _read(spark, prior_bundle, "sessions").filter(
            (~F.col("is_final")) & (F.col("next_finalize_at") < F.lit(cutoff))).select("user_id")
        user_path = output / "affected_users"
        product_path = output / "affected_products"
        if not (user_path / "_delta_log").exists():
            if user_path.exists():
                shutil.rmtree(user_path)
            changed_users.unionByName(visible.select("user_id")).unionByName(due).filter(
                F.col("user_id").isNotNull()).distinct().write.format("delta").save(str(user_path))
        if not (product_path / "_delta_log").exists():
            if product_path.exists():
                shutil.rmtree(product_path)
            changed_products.unionByName(visible.select("product_id")).filter(
                F.col("product_id").isNotNull()).distinct().write.format("delta").save(str(product_path))
        affected_users = spark.read.format("delta").load(str(user_path))
        affected_products = spark.read.format("delta").load(str(product_path))
        partial_events = events.join(affected_users, "user_id")
        partial = feature_frames(session_frame(partial_events, config, cutoff), config, cutoff)
        partial["sessions"] = partial["sessions"].withColumn("source_snapshot_version", F.lit(int(source_version)))
        partial["session_items"] = partial["session_items"].withColumn("source_snapshot_version", F.lit(int(source_version)))
        frames = {name: _replace_user(_read(spark, prior_bundle, name), partial[name], affected_users)
                  for name in USER_FRAMES}
        product_events = events.join(affected_products, "product_id")
        changed_daily, changed_reference = _product_frames(product_events, config)
        frames["product_daily"] = _replace_product(_read(spark, prior_bundle, "product_daily"),
            changed_daily, affected_products)
        frames["product_reference"] = _replace_product(_read(spark, prior_bundle, "product_reference"),
            changed_reference, affected_products)
        frames["profiles"] = _eligibility(frames["activity"], cutoff, config)
        evidence, category_affinity, brand_affinity = affinity_frames(
            frames["category_daily"], frames["brand_daily"], frames["sessions"], cutoff, config)
        frames["profile_evidence"] = evidence
        frames["category_affinity"] = category_affinity
        frames["brand_affinity"] = brand_affinity
        frames["purchase_profile"] = _purchase_profile(frames["purchase_events"], cutoff, config)
        final = frames["sessions"].filter("is_final").select(
            "session_key", "session_day", "last_event_time")
        frames["price_profile"] = price_frame(frames["session_items"],
            frames["purchase_events"], final, cutoff, config)
        frames["product_features"] = _product_features(frames["product_daily"],
            frames["product_reference"], cutoff, config)
        frames["pair_daily_counts"] = frames["pair_contributions"].groupBy(
            "session_day", "source_item", "target_item").agg(
            F.sum("reference_mass").alias("reference_mass"),
            F.count("*").alias("session_support"))
        for name, frame in frames.items():
            path = output / name
            if (path / "_delta_log").exists():
                continue
            if path.exists():
                shutil.rmtree(path)
            frame.write.format("delta").mode("errorifexists").save(str(path))
        manifest = {**plan, "affected_users": affected_users.count(),
                    "affected_products": affected_products.count(),
                    "purchase_semantics": "successful_analytics_purchase",
                    "tables": sorted(frames), "state": "READY"}
        temp = output / "manifest.json.tmp"
        temp.write_text(json.dumps(manifest, indent=2))
        temp.replace(output / "manifest.json")
        return manifest
    finally:
        spark.stop()

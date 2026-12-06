"""Publish one immutable recommendation bundle to PostgreSQL atomically."""
import json
import os
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path


def _batches(rows, size=500):
    batch = []
    for row in rows:
        batch.append(row)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def _json_default(value):
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc).isoformat() if value.tzinfo is None else value.isoformat()
    return str(value)


PROFILE_HISTORY_KEEP = 3
PROFILE_HISTORY_DDL = """CREATE TABLE IF NOT EXISTS reco_user_profile_history (
  user_id bigint NOT NULL, profile_version text NOT NULL,
  eligibility_valid_until timestamptz, data_as_of timestamptz NOT NULL,
  payload jsonb NOT NULL, archived_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, profile_version))"""


def materialize(bundle_path, postgres_dsn, index_path=None, price_prior=None):
    import psycopg
    from psycopg.types.json import Jsonb
    from pyspark.sql import SparkSession, functions as F

    bundle = Path(bundle_path)
    manifest = json.loads((bundle / "manifest.json").read_text())
    if manifest["state"] != "READY":
        raise ValueError("bundle is not READY")
    index_manifest = None
    if index_path:
        index_manifest = json.loads((Path(index_path) / "manifest.json").read_text())
        if index_manifest["bundle_version"] != manifest["run_id"]:
            raise ValueError("neighbor index and feature bundle differ")
        if datetime.fromisoformat(index_manifest["data_as_of"]) > datetime.fromisoformat(manifest["data_as_of"]):
            raise ValueError("neighbor index is newer than serving data clock")
    spark = (SparkSession.builder.appName("ecommerce-recommendation-materialize")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    try:
        products = spark.read.format("delta").load(str(bundle / "product_features"))
        profiles = spark.read.format("delta").load(str(bundle / "profiles"))
        evidence = spark.read.format("delta").load(str(bundle / "profile_evidence"))
        category = spark.read.format("delta").load(str(bundle / "category_affinity"))
        brand = spark.read.format("delta").load(str(bundle / "brand_affinity"))
        purchases = spark.read.format("delta").load(str(bundle / "purchase_profile"))
        price_rows = spark.read.format("delta").load(str(bundle / "price_profile"))
        active_at = datetime.fromisoformat(manifest["data_as_of"])
        active_naive = active_at.replace(tzinfo=None)
        def sparse_map(frame, field, value):
            return frame.groupBy("user_id").agg(F.map_from_entries(F.collect_list(
                F.struct(F.col("dimension_key"), F.col(value)))).alias(field))

        cat_map = sparse_map(category, "category_affinity", "affinity")
        cat_shrunk = sparse_map(category, "category_shrunk", "shrunk_affinity")
        brand_map = sparse_map(brand, "brand_affinity", "affinity")
        if price_prior is None:
            from .config import load_config
            price_prior = load_config()["profile"]["price_prior_strength"]
        # Shrink each user's category price moments toward the population's
        # (same formula as profile_math.shrink_price, used by training replay).
        population = price_rows.groupBy("category_id", "channel").agg(
            (F.sum("sum_wx") / F.sum("sum_w")).alias("pop_mean"),
            (F.sum("sum_wx2") / F.sum("sum_w")).alias("pop_second"))
        price_rows = price_rows.join(population, ["category_id", "channel"], "left")
        prior = F.lit(float(price_prior))
        has_pop = F.col("pop_mean").isNotNull() & (prior > 0)
        total = F.col("sum_w") + prior
        price_rows = price_rows.withColumn("mean", F.when(has_pop,
            (F.col("sum_wx") + prior * F.col("pop_mean")) / total).otherwise(
            F.col("sum_wx") / F.col("sum_w"))).withColumn("second", F.when(has_pop,
            (F.col("sum_wx2") + prior * F.col("pop_second")) / total).otherwise(
            F.col("sum_wx2") / F.col("sum_w")))
        price_rows = price_rows.withColumn(
            "variance", F.greatest(F.col("second") - F.col("mean") * F.col("mean"), F.lit(0.0)))
        price_rows = price_rows.withColumn("price_value", F.struct(
            F.col("mean"), F.col("variance"), F.col("support")))
        price_category = price_rows.groupBy("user_id", "category_id").agg(
            F.map_from_entries(F.collect_list(F.struct("channel", "price_value"))).alias("channels"))
        price_map = price_category.withColumn("dimension_key", F.col("category_id").cast("string"))
        price_map = sparse_map(price_map, "price", "channels")
        repeat = purchases.withColumn("dimension_key", F.col("product_id").cast("string")).withColumn(
            "repeat_value", F.struct(F.col("purchase_count").alias("count"),
                F.col("repeat_count"), F.col("last_purchase"),
                F.when(F.col("interval_support") > 0,
                    F.col("interval_sum_seconds") / F.col("interval_support")).alias("mean_interval_seconds"),
                F.col("interval_support")))
        repeat_map = sparse_map(repeat, "repeat", "repeat_value")
        purchase_totals = purchases.groupBy("user_id").agg(
            F.sum("purchase_count").alias("purchase_count"),
            F.sum("repeat_count").alias("repeat_count"))
        profiles = (profiles.filter("eligible")
            .join(evidence, "user_id", "left")
            .join(cat_map, "user_id", "left")
            .join(cat_shrunk, "user_id", "left")
            .join(brand_map, "user_id", "left")
            .join(price_map, "user_id", "left")
            .join(repeat_map, "user_id", "left")
            .join(purchase_totals, "user_id", "left"))
        with psycopg.connect(postgres_dsn) as connection:
            with connection.transaction():
                with connection.cursor() as cursor:
                    cursor.execute("SELECT pg_advisory_xact_lock(hashtext('ecommerce-recommendation-publish'))")
                    if manifest.get("base_bundle"):
                        cursor.execute("SELECT active_bundle FROM reco_control WHERE singleton=true FOR UPDATE")
                        current = cursor.fetchone()[0]
                        if current not in (manifest["base_bundle"], manifest["run_id"]):
                            raise RuntimeError("published base changed; refuse stale bundle publication")
                    # All changed rows and pointer update share one transaction.
                    cursor.execute("DELETE FROM reco_category_candidates")
                    cursor.execute("DELETE FROM reco_brand_candidates")
                    cursor.execute("DELETE FROM reco_product")
                    # Archive the profiles being replaced, then keep only the
                    # newest PROFILE_HISTORY_KEEP archived versions per user.
                    cursor.execute(PROFILE_HISTORY_DDL)
                    cursor.execute("""INSERT INTO reco_user_profile_history
                        (user_id,profile_version,eligibility_valid_until,data_as_of,payload)
                        SELECT user_id,profile_version,eligibility_valid_until,data_as_of,payload
                        FROM reco_user_profile WHERE profile_version <> %s
                        ON CONFLICT (user_id,profile_version) DO NOTHING""", (manifest["run_id"],))
                    cursor.execute("""DELETE FROM reco_user_profile_history h USING (
                        SELECT user_id, profile_version, row_number() OVER (
                            PARTITION BY user_id ORDER BY data_as_of DESC, archived_at DESC) AS n
                        FROM reco_user_profile_history) old
                        WHERE h.user_id=old.user_id AND h.profile_version=old.profile_version AND old.n > %s""",
                        (PROFILE_HISTORY_KEEP,))
                    cursor.execute("DELETE FROM reco_user_profile")
                    for batch in _batches(profiles.toLocalIterator()):
                        values = []
                        for row in batch:
                            record = row.asDict(recursive=True)
                            values.append((record["user_id"], manifest["run_id"],
                                active_at + timedelta(days=1), active_at,
                                Jsonb(json.loads(json.dumps({
                                    "eligible": bool(record["eligible"]),
                                    "completed_sessions": record["completed_sessions"],
                                    "active_days": record["active_days"],
                                    "session_item_interactions": record["session_item_interactions"],
                                    "evidence": record["evidence"], "confidence": record["confidence"],
                                    "category_affinity": record["category_affinity"] or {},
                                    "category_shrunk": record["category_shrunk"] or {},
                                    "brand_affinity": record["brand_affinity"] or {},
                                    "price": record["price"] or {},
                                    "repeat": record["repeat"] or {},
                                    "purchase_count": record["purchase_count"] or 0,
                                    "repeat_ratio": (record["repeat_count"] or 0) / max(record["purchase_count"] or 0, 1)
                                }, default=_json_default)))))
                        cursor.executemany("INSERT INTO reco_user_profile(user_id,profile_version,eligibility_valid_until,data_as_of,payload) VALUES (%s,%s,%s,%s,%s)", values)
                    for batch in _batches(products.toLocalIterator()):
                        values = []
                        for row in batch:
                            record = row.asDict()
                            item = record.pop("product_id")
                            first = record.pop("first_seen_time")
                            last = record.pop("last_seen_time")
                            category = record.pop("category_id")
                            brand = record.pop("brand")
                            active = last >= active_naive - timedelta(days=90)
                            payload = {key: float(value) if isinstance(value, (int, float)) else str(value) if value is not None else None
                                       for key, value in record.items()}
                            payload["price"] = payload.get("observed_unit_price")
                            for kind, plural in (("view", "views"), ("cart", "carts"), ("purchase", "purchases")):
                                for days in (1, 7, 30):
                                    payload[f"{plural}_{days}d"] = payload.get(f"{kind}_{days}d", 0)
                            payload["purchase_view_ratio"] = (payload.get("purchases_7d") or 0) / max(payload.get("views_7d") or 0, 1)
                            payload["age_days"] = max((active_naive - first).total_seconds() / 86400, 0)
                            values.append((item, manifest["run_id"], manifest["run_id"], first,
                                           active, category, brand, Jsonb(payload)))
                        cursor.executemany("INSERT INTO reco_product(product_id,reference_version,feature_version,first_seen_time,observed_active,category_key,brand_key,payload) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", values)
                    # Materialize ranked candidate lists once, never scan all
                    # products inside an API request.
                    ranking = F.col("purchase_7d") * 6 + F.col("cart_7d") * 3 + F.col("view_7d")
                    from pyspark.sql import Window
                    for key, table, column in (("category_id", "reco_category_candidates", "category_key"),
                                               ("brand", "reco_brand_candidates", "brand_key")):
                        ranked = products.filter(F.col(key).isNotNull()).withColumn("score", ranking).withColumn(
                            "rank", F.row_number().over(Window.partitionBy(key).orderBy(F.desc("score"), F.asc("product_id")))).filter("rank<=100")
                        rows = ((r[key], r["rank"], r["product_id"], float(r["score"]), manifest["run_id"])
                                for r in ranked.select(key, "rank", "product_id", "score").toLocalIterator())
                        for batch in _batches(rows):
                            cursor.executemany(f"INSERT INTO {table}({column},rank,product_id,score,bundle_version) VALUES (%s,%s,%s,%s,%s)", batch)
                    top = products.withColumn("score", ranking).orderBy(F.desc("score"), F.asc("product_id")).limit(100)
                    cursor.execute("DELETE FROM reco_bundle_trending WHERE bundle_version=%s", (manifest["run_id"],))
                    cursor.executemany("INSERT INTO reco_bundle_trending(bundle_version,product_id,rank,score) VALUES (%s,%s,%s,%s)",
                        [(manifest["run_id"], row.product_id, rank, float(row.score))
                         for rank, row in enumerate(top.toLocalIterator(), 1)])
                    if index_manifest:
                        index_version = index_manifest["index_version"]
                        cursor.execute("DELETE FROM reco_item_neighbors WHERE index_version=%s", (index_version,))
                        neighbors = spark.read.format("delta").load(str(Path(index_path) / "neighbors"))
                        rows = ((index_version, r.source_item, r.target_item, r.rank, r.score, r.support)
                                for r in neighbors.toLocalIterator())
                        for batch in _batches(rows):
                            cursor.executemany("INSERT INTO reco_item_neighbors(index_version,source_item,target_item,rank,score,support) VALUES (%s,%s,%s,%s,%s,%s)", batch)
                    else:
                        index_version = None
                    cursor.execute("SELECT active_bundle, active_index FROM reco_control WHERE singleton=true FOR UPDATE")
                    previous_bundle, previous_index = cursor.fetchone()
                    cursor.execute("""UPDATE reco_control SET active_bundle=%s,
                        active_index=CASE WHEN data_as_of IS NOT NULL AND %s < data_as_of
                                          THEN %s ELSE COALESCE(%s,active_index) END,
                        active_model=CASE WHEN data_as_of IS NOT NULL AND %s < data_as_of
                                          THEN NULL ELSE active_model END,
                        data_as_of=%s,source_frontier=%s,updated_at=now() WHERE singleton=true""",
                                   (manifest["run_id"], active_at, index_version, index_version,
                                    active_at, active_at, datetime.fromisoformat(manifest["source_frontier"])))
                    # Keep the active version and the one before it (quick rollback);
                    # older neighbor indexes and bundle trending rows are dropped so
                    # the tables do not grow with every hourly/daily publication.
                    cursor.execute("SELECT active_bundle, active_index FROM reco_control WHERE singleton=true")
                    active_bundle, active_index = cursor.fetchone()
                    keep_bundles = sorted({b for b in (active_bundle, previous_bundle, manifest["run_id"]) if b})
                    keep_indexes = sorted({i for i in (active_index, previous_index) if i})
                    cursor.execute("DELETE FROM reco_bundle_trending WHERE bundle_version <> ALL(%s)", (keep_bundles,))
                    if keep_indexes:
                        cursor.execute("DELETE FROM reco_item_neighbors WHERE index_version <> ALL(%s)", (keep_indexes,))
                    cursor.execute("""INSERT INTO reco_pipeline_runs
                        (run_id,config_hash,source_version,data_as_of,state,manifest)
                        VALUES (%s,%s,%s,%s,'PUBLISHED',%s)
                        ON CONFLICT(run_id) DO UPDATE SET
                          state='PUBLISHED',manifest=excluded.manifest,updated_at=now()""",
                        (manifest["run_id"], manifest["config_hash"],
                         int(manifest["source_version"]), active_at, Jsonb(manifest)))
        return manifest["run_id"]
    finally:
        spark.stop()

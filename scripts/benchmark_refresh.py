"""Measure a full backfill and an incremental refresh on synthetic Silver data.

    PYTHONPATH=. PYSPARK_SUBMIT_ARGS="--driver-memory 4g --packages io.delta:delta-spark_2.12:3.3.2 pyspark-shell" \
      python scripts/benchmark_refresh.py --events 2000000 --change-pct 1

It builds a Silver Delta table of --events rows (with the change feed on), runs a
backfill, appends --change-pct percent more events, runs the incremental refresh
and prints how long each took and how many bytes each bundle table occupies.
Nothing outside a temporary folder is touched (use --keep to inspect it).
"""
import argparse
import json
import shutil
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from recommendation.batch.incremental import refresh_incremental
from recommendation.batch.runner import refresh
from recommendation.config import load_config

BASE = datetime(2019, 10, 1, tzinfo=timezone.utc)


def folder_bytes(path):
    return sum(p.stat().st_size for p in Path(path).rglob("*") if p.is_file())


def synthetic(spark, first, count, users, products, start, span_seconds, seed_offset=0):
    """`count` events; every 10 consecutive ids belong to one user, forming one session."""
    ids = spark.range(first, first + count)
    step = span_seconds / max(count, 1)
    frame = (ids.withColumn("n", F.col("id") - F.lit(first))
        .withColumn("user_id", ((F.col("id") / 10).cast("long") * F.lit(2654435761) + seed_offset) % users + 1)
        .withColumn("product_id", (F.col("id") * F.lit(40503) + (F.col("id") / 7).cast("long")) % products + 1)
        .withColumn("event_time", (F.lit(int(start.timestamp())) + F.col("n") * F.lit(step)).cast("timestamp"))
        .withColumn("kind", F.col("id") % 100))
    return frame.select(
        F.concat(F.lit("b"), F.col("id").cast("string")).alias("event_id"),
        "event_time",
        F.date_format("event_time", "yyyy-MM").alias("event_month"),
        F.when(F.col("kind") < 3, "purchase").when(F.col("kind") < 13, "cart").otherwise("view").alias("event_type"),
        "user_id", "product_id",
        (F.col("product_id") % 200).cast("string").alias("category_id"),
        F.lit("cat.code").alias("category_code"),
        (F.col("product_id") % 500).cast("string").alias("brand"),
        (F.col("product_id") % 90 + 5).cast("double").alias("price"),
        F.when(F.col("kind") < 3, (F.col("product_id") % 90 + 5).cast("double")).alias("checkout_unit_price"),
        F.when(F.col("kind") < 3, F.lit(1)).alias("quantity"))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=1_000_000)
    parser.add_argument("--users", type=int, default=0, help="default: events / 20")
    parser.add_argument("--products", type=int, default=0, help="default: events / 100")
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--change-pct", type=float, default=1.0)
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    users = args.users or max(args.events // 20, 10)
    products = args.products or max(args.events // 100, 10)

    root = Path(tempfile.mkdtemp(prefix="reco-bench-"))
    config = load_config()
    config["eligibility"].update(min_completed_sessions=1, min_active_days=1,
                                 min_session_item_interactions=1)
    spark = (SparkSession.builder.master("local[*]").appName("reco-bench-source")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(config["resources"]["spark_shuffle_partitions"]))
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    silver = root / "silver"
    gold = root / "gold_ml"
    span = args.days * 86400
    cutoff = BASE + timedelta(seconds=span + 3600)
    started = time.monotonic()
    synthetic(spark, 0, args.events, users, products, BASE, span).write.format("delta").option(
        "delta.enableChangeDataFeed", "true").save(str(silver))
    generate_seconds = time.monotonic() - started
    spark.stop()

    started = time.monotonic()
    first = refresh(silver, gold, cutoff, config, cutoff + timedelta(hours=1))
    backfill_seconds = time.monotonic() - started
    first_path = gold / "bundles" / first["run_id"]

    spark = (SparkSession.builder.master("local[*]").appName("reco-bench-append")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    extra = max(int(args.events * args.change_pct / 100), 10)
    synthetic(spark, args.events, extra, users, products, cutoff + timedelta(minutes=1), 3000,
              seed_offset=12345).write.format("delta").mode("append").save(str(silver))
    spark.stop()

    next_cutoff = cutoff + timedelta(hours=1)
    started = time.monotonic()
    second = refresh_incremental(silver, gold, next_cutoff, config, next_cutoff + timedelta(hours=1), first_path)
    refresh_seconds = time.monotonic() - started
    second_path = gold / "bundles" / second["run_id"]

    tables = {}
    for table in sorted(second["tables"]):
        tables[table] = {"backfill_mb": round(folder_bytes(first_path / table) / 1e6, 2),
                         "refresh_mb": round(folder_bytes(second_path / table) / 1e6, 2)}
    report = {"events": args.events, "users": users, "products": products,
              "changed_events": extra, "affected_users": second["affected_users"],
              "affected_products": second["affected_products"],
              "seconds": {"generate": round(generate_seconds, 1), "backfill": round(backfill_seconds, 1),
                          "incremental_refresh": round(refresh_seconds, 1)},
              "bundle_mb": {"backfill": round(folder_bytes(first_path) / 1e6, 1),
                            "refresh": round(folder_bytes(second_path) / 1e6, 1)},
              "tables": tables}
    print(json.dumps(report, indent=2), flush=True)
    if args.keep:
        print(f"kept {root}")
    else:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()

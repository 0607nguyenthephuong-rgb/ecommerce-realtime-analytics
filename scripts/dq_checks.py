"""Data-quality assertions for the lakehouse (exit code 1 when something fails).

Run it while the pipeline is idle, or pass --wait-seconds so the Gold-vs-Silver
comparison can wait for Gold to catch up (Gold trails Silver by one trigger,
30 seconds by default).

    spark-submit --packages io.delta:delta-spark_2.12:3.3.2 scripts/dq_checks.py
"""

import argparse
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LAKEHOUSE = os.environ.get("ECOMMERCE_LAKEHOUSE_ROOT", str(ROOT / "lakehouse"))
EVENT_TYPES = ("view", "cart", "remove_from_cart", "purchase")


def gold_matches_silver(spark, lakehouse):
    """Return (ok, detail) comparing per-type event counts of Silver and Gold."""
    silver = spark.read.format("delta").load(f"{lakehouse}/silver/ecommerce_events_delta")
    gold = spark.read.format("delta").load(f"{lakehouse}/gold/daily_product_metrics")
    by_type = {row["event_type"]: row["count"] for row in
               silver.groupBy("event_type").count().collect()}
    row = gold.select(
        F.sum("view_count").alias("view"), F.sum("cart_count").alias("cart"),
        F.sum("remove_from_cart_count").alias("remove_from_cart"),
        F.sum("purchase_count").alias("purchase")).first()
    details = {kind: (by_type.get(kind, 0) or 0, row[kind] or 0) for kind in EVENT_TYPES}
    return all(left == right for left, right in details.values()), details


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--lakehouse", default=DEFAULT_LAKEHOUSE,
                        help="default: ECOMMERCE_LAKEHOUSE_ROOT or <project>/lakehouse")
    parser.add_argument("--wait-seconds", type=int, default=0,
                        help="how long Gold may take to catch up with Silver")
    parser.add_argument("--max-quarantine-ratio", type=float, default=0.05,
                        help="fail when more than this share of Bronze rows is quarantined")
    args = parser.parse_args()
    lakehouse = args.lakehouse

    spark = (SparkSession.builder.appName("ecommerce-dq")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    silver = spark.read.format("delta").load(f"{lakehouse}/silver/ecommerce_events_delta")
    gold = spark.read.format("delta").load(f"{lakehouse}/gold/daily_product_metrics")
    quar = spark.read.format("delta").load(f"{lakehouse}/quarantine/ecommerce_events_delta")

    failures = []

    def check(name, ok, detail=""):
        print(f"{'PASS' if ok else 'FAIL'}  {name}{(' -> ' + str(detail)) if detail else ''}", flush=True)
        if not ok:
            failures.append(name)

    silver_rows = silver.count()
    unique_ids = silver.select("event_id").distinct().count()
    check("silver has rows", silver_rows > 0, silver_rows)
    check("silver event_id unique", unique_ids == silver_rows, f"{unique_ids} vs {silver_rows}")

    nulls = silver.filter(
        F.col("event_id").isNull() | F.col("event_time").isNull()
        | F.col("event_type").isNull() | F.col("product_id").isNull()
        | F.col("user_id").isNull()).count()
    check("silver required fields not null", nulls == 0, nulls)

    negative_price = silver.filter(F.col("price") < 0).count()
    check("silver price >= 0", negative_price == 0, negative_price)

    bad_types = silver.filter(~F.col("event_type").isin(*EVENT_TYPES)).count()
    check("silver event_type allowed", bad_types == 0, bad_types)

    # Bronze -> Silver: every Bronze row ends up valid (once per event_id) or in
    # quarantine, so Silver + quarantine can never exceed Bronze.
    bronze_format = os.environ.get("ECOMMERCE_BRONZE_FORMAT", "parquet").lower()
    bronze_path = os.environ.get("ECOMMERCE_BRONZE_PATH", f"{lakehouse}/bronze/ecommerce_events")
    bronze_rows = spark.read.format(bronze_format).load(bronze_path).count()
    quarantined = quar.count()
    check("bronze rows cover silver + quarantine", silver_rows + quarantined <= bronze_rows,
          f"bronze={bronze_rows} silver={silver_rows} quarantine={quarantined}")
    ratio = quarantined / bronze_rows if bronze_rows else 0.0
    check(f"quarantine share <= {args.max_quarantine_ratio:.1%}",
          ratio <= args.max_quarantine_ratio, f"{ratio:.2%}")

    deadline = time.monotonic() + args.wait_seconds
    while True:
        ok, details = gold_matches_silver(spark, lakehouse)
        if ok or time.monotonic() >= deadline:
            break
        time.sleep(10)
    for kind, (silver_value, gold_value) in details.items():
        check(f"gold {kind} count matches silver", silver_value == gold_value,
              f"silver={silver_value} gold={gold_value}")

    negative_value = gold.filter(F.col("purchase_value") < 0).count()
    check("gold purchase_value >= 0", negative_value == 0, negative_value)

    print(f"\nDQ RESULT: {'PASS' if not failures else 'FAIL (' + ', '.join(failures) + ')'}", flush=True)
    spark.stop()
    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()

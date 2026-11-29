"""Data-quality assertions for the lakehouse (exit code 1 when something fails)."""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse", default="/home/quyen/code/ecommerce-realtime-analytics/lakehouse")
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("ecommerce-dq")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    silver = spark.read.format("delta").load(f"{args.lakehouse}/silver/ecommerce_events_delta")
    gold = spark.read.format("delta").load(f"{args.lakehouse}/gold/daily_product_metrics")
    quar = spark.read.format("delta").load(f"{args.lakehouse}/quarantine/ecommerce_events_delta")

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

    bad_types = silver.filter(~F.col("event_type").isin(
        "view", "cart", "remove_from_cart", "purchase")).count()
    check("silver event_type allowed", bad_types == 0, bad_types)

    by_type = {row["event_type"]: row["count"] for row in
               silver.groupBy("event_type").count().collect()}
    gold_row = gold.select(
        F.sum("view_count").alias("v"), F.sum("cart_count").alias("c"),
        F.sum("remove_from_cart_count").alias("r"),
        F.sum("purchase_count").alias("p"),
        F.sum("purchase_value").alias("value")).first()
    pairs = [("view", gold_row["v"]), ("cart", gold_row["c"]),
             ("remove_from_cart", gold_row["r"]), ("purchase", gold_row["p"] )]
    for kind, gold_value in pairs:
        check(f"gold {kind} count matches silver",
              (by_type.get(kind, 0) or 0) == (gold_value or 0),
              f"silver={by_type.get(kind, 0)} gold={gold_value}")

    negative_value = gold.filter(F.col("purchase_value") < 0).count()
    check("gold purchase_value >= 0", negative_value == 0, negative_value)

    dq_dupes = silver.groupBy("event_id").count().filter(F.col("count") > 1).count()
    check("silver no duplicate event_id rows", dq_dupes == 0, dq_dupes)

    check("quarantine reported", True, quar.count())

    print(f"\nDQ RESULT: {'PASS' if not failures else 'FAIL (' + ', '.join(failures) + ')'}", flush=True)
    spark.stop()
    raise SystemExit(1 if failures else 0)


if __name__ == "__main__":
    main()

"""Write the offline training sample into a local Silver Delta table.

    PYTHONPATH=. PYSPARK_SUBMIT_ARGS="--packages io.delta:delta-spark_2.12:3.3.2 pyspark-shell" \
      python scripts/load_sample_to_silver.py [--input data/training/2019-Oct.jsonl]

Gives `recommendation.cli backfill` the same events the model was trained on,
without running Kafka and the Spark streaming jobs. It refuses to touch an
existing Silver table. The table has the change feed on, as the refresh needs.
"""
import argparse
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parent.parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default=str(ROOT / "data" / "training" / "2019-Oct.jsonl"))
    args = parser.parse_args()
    lake = Path(os.environ.get("ECOMMERCE_LAKEHOUSE_ROOT", ROOT / "lakehouse")).resolve()
    silver = lake / "silver" / "ecommerce_events_delta"
    if silver.exists():
        raise SystemExit(f"{silver} already exists; refusing to overwrite it")
    spark = (SparkSession.builder.master("local[*]").appName("sample-to-silver")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    raw = spark.read.json(args.input)
    events = raw.select(
        "event_id",
        F.to_timestamp("event_time").alias("event_time"),
        "event_type",
        F.col("product_id").cast("long").alias("product_id"),
        F.col("category_key").alias("category_id"),
        F.lit(None).cast("string").alias("category_code"),
        F.col("brand_key").alias("brand"),
        F.col("observed_unit_price").cast("decimal(18,2)").alias("price"),
        F.lit(None).cast("decimal(18,2)").alias("checkout_unit_price"),
        F.lit(None).cast("int").alias("quantity"),
        F.lit(None).cast("string").alias("payment_status"),
        F.lit(None).cast("int").alias("event_schema_version"),
        F.col("user_id").cast("long").alias("user_id"),
        F.col("source_user_session").alias("user_session"),
    ).withColumn("event_date", F.to_date("event_time")) \
     .withColumn("event_month", F.date_format("event_time", "yyyy-MM"))
    (events.write.format("delta").option("delta.enableChangeDataFeed", "true")
        .partitionBy("event_month").save(str(silver)))
    print(f"wrote {events.count():,} events to {silver}")
    spark.stop()


if __name__ == "__main__":
    main()

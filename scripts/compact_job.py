"""Compact and vacuum the Delta tables (small-file fix for 10-30 s micro-batches)."""

import argparse

from pyspark.sql import SparkSession


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse", required=True)
    parser.add_argument("--retention-hours", type=int, default=168)
    parser.add_argument("--zorder-column", default="")
    return parser.parse_args()


def count_files(spark, path):
    jvm = spark._jvm
    uri = jvm.java.net.URI(path)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, spark._jsc.hadoopConfiguration())
    files = fs.listFiles(jvm.org.apache.hadoop.fs.Path(path), True)
    total = 0
    size = 0
    while files.hasNext():
        status = files.next()
        if status.getPath().getName().endswith(".parquet"):
            total += 1
            size += status.getLen()
    return total, size


def main():
    args = parse_args()
    spark = (
        SparkSession.builder.appName("ecommerce-compaction")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    tables = [
        ("silver", f"{args.lakehouse}/silver/ecommerce_events_delta"),
        ("gold", f"{args.lakehouse}/gold/daily_product_metrics"),
    ]
    for name, path in tables:
        before_files, before_size = count_files(spark, path)
        zorder = f" ZORDER BY ({args.zorder_column})" if args.zorder_column else ""
        row = spark.sql(f"OPTIMIZE delta.`{path}`{zorder}").first()
        payload = row.asDict(recursive=True) if row is not None else {}
        # Delta 3.x nests the counters under `metrics`; older builds expose them
        # directly, so accept both shapes.
        metrics = payload.get("metrics") or payload
        spark.sql(f"VACUUM delta.`{path}` RETAIN {args.retention_hours} HOURS").collect()
        after_files, after_size = count_files(spark, path)
        print(
            f"{name:<7} files {before_files:>5} -> {after_files:<5} "
            f"size {before_size/1048576:8.1f} MB -> {after_size/1048576:8.1f} MB "
            f"| optimize: added={metrics.get('numFilesAdded', '?')} "
            f"removed={metrics.get('numFilesRemoved', '?')}",
            flush=True,
        )
    spark.stop()


if __name__ == "__main__":
    main()

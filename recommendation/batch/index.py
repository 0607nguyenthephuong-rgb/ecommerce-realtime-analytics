"""Immutable neighbor index derived from a ready pair-statistics bundle."""
import hashlib
import json
import shutil
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F


def build_index(bundle_path, cutoff, config):
    bundle = Path(bundle_path)
    manifest = json.loads((bundle / "manifest.json").read_text())
    if manifest["state"] != "READY" or datetime.fromisoformat(manifest["data_as_of"]) > cutoff:
        raise ValueError("bundle is not ready at cutoff")
    version = hashlib.sha256(f"{manifest['run_id']}:{cutoff.isoformat()}:{config['covisitation']}".encode()).hexdigest()[:24]
    destination = bundle.parent.parent / "indexes" / version
    if (destination / "manifest.json").exists():
        return json.loads((destination / "manifest.json").read_text())
    spark = (SparkSession.builder.appName("ecommerce-recommendation-index")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(config["resources"]["spark_shuffle_partitions"]))
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    try:
        df = spark.read.format("delta").load(str(bundle / "pair_daily_counts"))
        start = cutoff.date().toordinal() - config["covisitation"]["history_days"] + 1
        df = df.filter(F.col("session_day") >= F.lit(datetime.fromordinal(start).date()))
        lam = 0.6931471805599453 / (config["covisitation"]["half_life_days"] * 86400)
        df = df.withColumn("mass", F.col("reference_mass") * F.exp(-F.lit(lam) *
            (F.lit(int(cutoff.timestamp())) - F.to_timestamp("session_day").cast("long"))))
        aggregate = df.groupBy("source_item", "target_item").agg(
            F.sum("mass").alias("mass"), F.sum("session_support").alias("support"))
        node = aggregate.filter("source_item=target_item").select(
            F.col("source_item").alias("node"), F.col("mass").alias("node_mass"))
        edges = aggregate.filter("source_item<>target_item").filter(
            F.col("support") >= config["covisitation"]["min_pair_sessions"])
        src = node.select(F.col("node").alias("src_item"), F.col("node_mass").alias("src_mass"))
        dst = node.select(F.col("node").alias("dst_item"), F.col("node_mass").alias("dst_mass"))
        edges = edges.join(src, edges.source_item == src.src_item).drop("src_item")
        edges = edges.join(dst, edges.target_item == dst.dst_item).drop("dst_item")
        edges = edges.withColumn("score", F.col("mass") / F.sqrt(F.greatest(F.col("src_mass"), F.lit(1e-12)) *
                     F.greatest(F.col("dst_mass"), F.lit(1e-12))))
        rank = Window.partitionBy("source_item").orderBy(F.desc("score"), F.asc("target_item"))
        edges = edges.withColumn("rank", F.row_number().over(rank)).filter(
            F.col("rank") <= config["covisitation"]["neighbor_top_k"])
        if destination.exists():
            # No manifest.json (checked above) means an earlier run died half way.
            shutil.rmtree(destination)
        destination.mkdir(parents=True, exist_ok=False)
        edges.select("source_item", "target_item", "score", "support", "rank").write.format("delta").save(str(destination / "neighbors"))
        result = {"index_version": version, "bundle_version": manifest["run_id"],
                  "data_as_of": cutoff.isoformat(), "state": "READY"}
        (destination / "manifest.json").write_text(json.dumps(result, indent=2))
        return result
    finally:
        spark.stop()

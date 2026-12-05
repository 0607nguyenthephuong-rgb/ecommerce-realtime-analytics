"""Opt-in Delta integration: changed-key refresh must equal full recomputation."""
import os
from datetime import datetime, timezone

import pytest

from recommendation.config import load_config


@pytest.mark.skipif(os.environ.get("RECO_RUN_SLOW") != "1",
                    reason="set RECO_RUN_SLOW=1 under spark-submit for multi-bundle Delta test")
def test_cdf_update_delete_and_expiry_match_full(tmp_path):
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession
    from recommendation.batch.incremental import refresh_incremental
    from recommendation.batch.runner import refresh

    def spark_session():
        return (SparkSession.builder.master("local[1]").appName("reco-incremental-equality")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                .getOrCreate())

    silver = tmp_path / "silver"
    spark = spark_session()
    rows = [
        ("a", datetime(2019,10,1,0,0), "2019-10", "view", 1, 11, "cat", "code", "brand", 10.0, None, None),
        ("b", datetime(2019,10,1,0,1), "2019-10", "cart", 1, 12, "cat", "code", "brand", 12.0, 12.0, 1),
        ("c", datetime(2019,10,1,2,0), "2019-10", "view", 2, 13, "other", "code", "brand", 13.0, None, None),
    ]
    names = ["event_id","event_time","event_month","event_type","user_id","product_id",
             "category_id","category_code","brand","price","checkout_unit_price","quantity"]
    spark.createDataFrame(rows, names).write.format("delta").option(
        "delta.enableChangeDataFeed", "true").save(str(silver))
    spark.stop()
    config = load_config()
    frontier = datetime(2019,12,10,tzinfo=timezone.utc)
    first = refresh(silver, tmp_path, datetime(2019,10,1,1,tzinfo=timezone.utc), config, frontier)

    def step(prior, cutoff):
        incremental = refresh_incremental(silver, tmp_path, cutoff, config, frontier,
                                          tmp_path / "bundles" / prior["run_id"])
        full = refresh(silver, tmp_path / "full", cutoff, config, frontier)
        spark = spark_session()
        for name in ("sessions", "session_items", "activity", "profiles",
                     "product_reference", "product_features", "pair_daily_counts",
                     "category_affinity", "purchase_profile", "price_profile"):
            actual = spark.read.format("delta").load(str(tmp_path / "bundles" / incremental["run_id"] / name))
            expected = spark.read.format("delta").load(str(tmp_path / "full" / "bundles" / full["run_id"] / name))
            if "source_snapshot_version" in actual.columns:
                actual = actual.drop("source_snapshot_version")
                expected = expected.drop("source_snapshot_version")
            columns = sorted(actual.columns)
            actual = actual.select(*columns)
            expected = expected.select(*columns)
            assert actual.exceptAll(expected).count() == 0, name
            assert expected.exceptAll(actual).count() == 0, name
        spark.stop()
        return incremental

    second = step(first, datetime(2019,10,1,3,tzinfo=timezone.utc))
    spark = spark_session()
    spark.sql(f"UPDATE delta.`{silver}` SET user_id=3,product_id=14 WHERE event_id='b'")
    spark.stop()
    third = step(second, datetime(2019,10,1,4,tzinfo=timezone.utc))
    assert refresh_incremental(silver, tmp_path, datetime(2019,10,1,4,tzinfo=timezone.utc),
        config, frontier, tmp_path / "bundles" / second["run_id"])["run_id"] == third["run_id"]
    spark = spark_session()
    spark.sql(f"DELETE FROM delta.`{silver}` WHERE event_id='c'")
    spark.stop()
    fourth = step(third, datetime(2019,10,1,5,tzinfo=timezone.utc))
    assert fourth["affected_users"] == 1
    # No CDF rows: session/profile/product expiry must still recompute.
    step(fourth, datetime(2019,12,1,tzinfo=timezone.utc))

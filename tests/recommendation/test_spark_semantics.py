"""Spark output must agree with the shared canonical session contract."""
from datetime import datetime, timezone
import pytest
import tempfile
from pathlib import Path

from recommendation.config import load_config
from recommendation.time_utils import stable_key


def test_session_boundary_key_and_finality():
    pytest.importorskip("pyspark", reason="run with spark-submit when PySpark is installed outside conda")
    from pyspark.sql import SparkSession
    from recommendation.batch.runner import session_frame, feature_frames

    spark = (SparkSession.builder.master("local[1]").appName("reco-semantic-fixture")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    try:
        t = datetime(2019, 10, 1, tzinfo=timezone.utc)
        rows = [
            ("a", t.replace(tzinfo=None), "view", 101, 11, "cat", "brand", 10.0),
            ("b", datetime(2019, 10, 1, 0, 30), "view", 101, 12, "cat", "brand", 12.0),
            ("c", datetime(2019, 10, 1, 1, 0, 1), "view", 101, 13, "other", "brand", 13.0),
        ]
        columns = ["event_id", "event_time", "event_type", "user_id", "product_id",
                   "category_id", "brand", "observed_unit_price"]
        from pyspark.sql import functions as F
        events = (spark.createDataFrame(rows, columns)
                  .withColumn("event_month", F.lit("2019-10"))
                  .withColumn("category_code", F.lit(None).cast("string"))
                  .withColumn("price", F.col("observed_unit_price"))
                  .withColumn("checkout_unit_price", F.lit(None).cast("double"))
                  .withColumn("quantity", F.lit(None).cast("int")))
        config = load_config()
        cutoff = datetime(2019, 10, 1, 1, 30, tzinfo=timezone.utc)
        keyed = session_frame(events, config, cutoff)
        sessions = feature_frames(keyed, config, cutoff)["sessions"].collect()
        assert len(sessions) == 2
        by_anchor = {row.anchor_event_id: row for row in sessions}
        assert by_anchor["a"].session_key == stable_key("session-v1", 101, "a")
        assert by_anchor["a"].event_count == 2
        assert by_anchor["a"].is_final is True
        assert by_anchor["c"].is_final is False
    finally:
        spark.stop()


def test_correction_delete_and_retry_use_new_absolute_bundle():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession
    from recommendation.batch.runner import refresh

    def spark_session():
        return (SparkSession.builder.master("local[1]").appName("reco-correction-fixture")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                .getOrCreate())

    with tempfile.TemporaryDirectory(prefix="reco-correction-") as directory:
        root = Path(directory)
        silver = root / "silver"
        spark = spark_session()
        rows = [
            ("a", datetime(2019,10,1,0,0), "2019-10", "view", 1, 11, "cat", "code", "brand", 10.0, None, None),
            ("b", datetime(2019,10,1,0,1), "2019-10", "view", 1, 12, "cat", "code", "brand", 12.0, 12.0, 1),
        ]
        columns = ["event_id","event_time","event_month","event_type","user_id","product_id",
                   "category_id","category_code","brand","price","checkout_unit_price","quantity"]
        spark.createDataFrame(rows, columns).write.format("delta").option(
            "delta.enableChangeDataFeed", "true").save(str(silver))
        spark.stop()
        config = load_config()
        cutoff = datetime(2019,10,1,1,0,tzinfo=timezone.utc)
        frontier = datetime(2019,10,1,2,0,tzinfo=timezone.utc)

        def pairs(manifest):
            current = spark_session()
            result = {(r.source_item, r.target_item) for r in current.read.format("delta").load(
                str(root / "bundles" / manifest["run_id"] / "pair_daily_counts")).collect()}
            current.stop()
            return result

        initial = refresh(silver, root, cutoff, config, frontier)
        assert (11,12) in pairs(initial)
        current = spark_session()
        current.sql(f"UPDATE delta.`{silver}` SET product_id=13 WHERE event_id='b'")
        current.stop()
        corrected = refresh(silver, root, cutoff, config, frontier)
        assert corrected["run_id"] != initial["run_id"]
        assert (11,12) not in pairs(corrected)
        assert (11,13) in pairs(corrected)
        assert refresh(silver, root, cutoff, config, frontier)["run_id"] == corrected["run_id"]
        current = spark_session()
        current.sql(f"DELETE FROM delta.`{silver}` WHERE event_id='b'")
        current.stop()
        deleted = refresh(silver, root, cutoff, config, frontier)
        assert (11,13) not in pairs(deleted)

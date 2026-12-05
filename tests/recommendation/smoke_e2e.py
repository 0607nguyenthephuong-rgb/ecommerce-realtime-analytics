"""Isolated fixture: Delta bundle -> index -> PostgreSQL -> API -> model reload."""
import argparse
import copy
import json
import os
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession
import yaml

from recommendation.batch.index import build_index
from recommendation.batch.runner import refresh
from recommendation.config import load_config
from recommendation.feature_schema import FEATURES
from recommendation.materialize import materialize
from recommendation.train import fit_ranker


def main(dsn):
    root = Path(tempfile.mkdtemp(prefix="reco-e2e-"))
    spark = (SparkSession.builder.master("local[1]").appName("reco-e2e-source")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    rows = [
        ("a", datetime(2019,10,1,0,0), "2019-10", "view", 1, 11, "cat", "code", "brand", 10.0, None, None),
        ("b", datetime(2019,10,1,0,1), "2019-10", "cart", 1, 12, "cat", "code", "brand", 12.0, None, None),
        ("c", datetime(2019,10,1,0,2), "2019-10", "purchase", 1, 12, "cat", "code", "brand", 12.0, 12.0, 1),
        ("d", datetime(2019,10,1,1,0), "2019-10", "view", 2, 11, "cat", "code", "brand", 10.0, None, None),
    ]
    columns = ["event_id","event_time","event_month","event_type","user_id","product_id",
               "category_id","category_code","brand","price","checkout_unit_price","quantity"]
    silver = root / "lakehouse" / "silver" / "ecommerce_events_delta"
    source_frame = spark.createDataFrame(rows, columns)
    source_schema = source_frame.schema
    source_frame.write.format("delta").option(
        "delta.enableChangeDataFeed", "true").save(str(silver))
    spark.stop()
    config = load_config()
    config["eligibility"].update(min_completed_sessions=1, min_active_days=1,
                                 min_session_item_interactions=1)
    config_file = root / "recommendation.yaml"
    config_file.write_text(yaml.safe_dump(config, sort_keys=False))
    gold = root / "lakehouse" / "gold_ml"
    cutoff = datetime(2019,10,2,tzinfo=timezone.utc)
    bundle = refresh(silver, gold, cutoff, config,
                     datetime(2019,10,3,tzinfo=timezone.utc))
    bundle_path = gold / "bundles" / bundle["run_id"]
    index = build_index(bundle_path, cutoff, config)
    materialize(bundle_path, dsn, gold / "indexes" / index["index_version"])

    # Exercise the operational refresh command against the published pointer,
    # rather than selecting an arbitrary READY bundle from disk.
    later = datetime(2019,10,2,2,tzinfo=timezone.utc)
    spark = (SparkSession.builder.master("local[1]").appName("reco-e2e-append")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.createDataFrame([("e", datetime(2019,10,2,0,30), "2019-10", "view", 1, 13,
                            "cat", "code", "brand", 13.0, None, None)], source_schema).write.format(
                            "delta").mode("append").save(str(silver))
    spark.stop()
    os.environ["ECOMMERCE_LAKEHOUSE_ROOT"] = str(root / "lakehouse")
    from recommendation.cli import main as cli_main
    assert cli_main(["refresh", "--config", str(config_file), "--as-of", later.isoformat(),
                     "--source-frontier", datetime(2019,10,3,tzinfo=timezone.utc).isoformat(),
                     "--postgres-dsn", dsn]) == 0
    ready = [path for path in (gold / "bundles").glob("*/manifest.json")
             if json.loads(path.read_text())["data_as_of"] == later.isoformat()]
    assert len(ready) == 1
    refreshed = json.loads(ready[0].read_text())
    assert refreshed["base_bundle"] == bundle["run_id"]
    assert cli_main(["materialize", "--config", str(config_file),
                     "--bundle-version", refreshed["run_id"], "--postgres-dsn", dsn]) == 0

    training = []
    validation = []
    for query in range(40):
        destination = training if query < 30 else validation
        for item in (11,12):
            vector = [0.0] * len(FEATURES)
            vector[0] = float(item == 12)
            destination.append({"query_id": f"q{query}", "product_id": item,
                                "features": vector, "label": int(item == 12)})
    training_config = copy.deepcopy(config)
    training_config["training"].update(n_estimators=20, early_stopping_rounds=5, n_jobs=1)
    model_root = root / "models"
    model = fit_ranker(training, validation, training_config, model_root, "smoke-synthetic")
    assert fit_ranker(training, validation, training_config, model_root,
                      "smoke-synthetic")["model_version"] == model["model_version"]
    (model_root / model["model_version"] / "evaluation.json").write_text(json.dumps(
        {"dataset_version": "smoke-synthetic", "model_version": model["model_version"],
         "metrics": {"ndcg@20": 1.0}}))
    os.environ["RECO_MODEL_ROOT"] = str(model_root)
    os.environ["RECO_POSTGRES_DSN"] = dsn
    assert cli_main(["activate-model", "--dataset-version", "smoke-synthetic",
                     "--model-version", model["model_version"], "--postgres-dsn", dsn]) == 0
    from fastapi.testclient import TestClient
    from recommendation.api import app
    with TestClient(app) as client:
        known = client.get("/v1/recommendations?user_id=1&limit=5")
        unknown = client.get("/v1/recommendations?user_id=999&limit=5")
        assert known.status_code == unknown.status_code == 200
        assert known.json()["profile_used"] is True
        assert unknown.json()["profile_used"] is False
        assert known.json()["model_version"] == model["model_version"]
        assert known.json()["items"]
    print(json.dumps({"status": "PASS", "bundle": refreshed["run_id"],
                      "index": index["index_version"], "model": model["model_version"],
                      "fixture_events": len(rows) + 1, "output_root": str(root)}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dsn", required=True)
    main(parser.parse_args().dsn)

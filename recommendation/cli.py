"""Operational entry points for recommendation feature and serving jobs."""
import argparse
import fcntl
import json
import os
import sys
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from .config import DEFAULT_CONFIG, kafka_bootstrap, load_config, postgres_dsn


ROOT = Path(__file__).resolve().parent.parent


def timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError("timestamp must include a timezone")
    return parsed.astimezone(timezone.utc)


def paths():
    lake = Path(os.environ.get("ECOMMERCE_LAKEHOUSE_ROOT", ROOT / "lakehouse")).resolve()
    return lake / "silver" / "ecommerce_events_delta", lake / "gold_ml"


@contextmanager
def writer_lock(root):
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".writer.lock").open("w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError(f"another recommendation writer is running (lock {root / '.writer.lock'}); "
                               "wait for it to finish and retry") from None
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def spark_session(name="recommendation-cli"):
    from pyspark.sql import SparkSession

    return (SparkSession.builder.appName(name)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.3.2")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .getOrCreate())


def ensure_pyspark():
    """Make pyspark importable. The pip package in the virtualenv is used when
    present; otherwise fall back to a standalone Spark in SPARK_HOME (/opt/spark)."""
    try:
        import pyspark  # noqa: F401
    except ModuleNotFoundError:
        spark_home = Path(os.environ.get("SPARK_HOME", "/opt/spark"))
        python_dir = spark_home / "python"
        if not python_dir.is_dir():
            raise RuntimeError("PySpark is unavailable; set SPARK_HOME or launch with spark-submit")
        sys.path.insert(0, str(python_dir))
        for archive in (python_dir / "lib").glob("py4j-*-src.zip"):
            sys.path.insert(0, str(archive))
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_SUBMIT_ARGS",
        "--packages io.delta:delta-spark_2.12:3.3.2 pyspark-shell")


def source_state(spark, silver, include_coverage=True):
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{silver}`").first().asDict()
    version = spark.sql(f"DESCRIBE HISTORY delta.`{silver}` LIMIT 1").first()["version"]
    state = {"silver_version": version, "cdf_enabled": detail.get("properties", {}).get(
        "delta.enableChangeDataFeed", "false").lower() == "true"}
    if include_coverage:
        from pyspark.sql import functions as F
        coverage = (spark.read.format("delta").option("versionAsOf", version).load(str(silver))
                    .agg(F.min("event_time").alias("min_event"),
                         F.max("event_time").alias("max_event"), F.count("*").alias("rows")).first())
        state.update(min_event=coverage.min_event, max_event=coverage.max_event, rows=coverage.rows)
    return state


def bundle_at(root, cutoff=None, version=None):
    if version:
        path = root / "bundles" / version
        if not (path / "manifest.json").exists():
            raise FileNotFoundError(path / "manifest.json")
        return path
    found = []
    for file in (root / "bundles").glob("*/manifest.json"):
        manifest = json.loads(file.read_text())
        as_of = timestamp(manifest["data_as_of"])
        if manifest["state"] == "READY" and (cutoff is None or as_of <= cutoff):
            found.append((as_of, file.parent))
    if not found:
        raise FileNotFoundError("no READY feature bundle at requested cutoff")
    return max(found, key=lambda pair: pair[0])[1]


def published_bundle(root, dsn):
    import psycopg

    with psycopg.connect(dsn) as connection:
        row = connection.execute("SELECT active_bundle FROM reco_control WHERE singleton=true").fetchone()
    if row is None or row[0] is None:
        raise RuntimeError("no published bundle; materialize a backfill first")
    return bundle_at(root, version=row[0])


def run(args):
    config = load_config(args.config)
    silver, root = paths()
    if args.command in ("inspect", "backfill", "refresh", "build-index", "materialize"):
        ensure_pyspark()
    if args.command == "serve":
        import uvicorn
        os.environ["RECO_CONFIG"] = str(Path(args.config).resolve())
        uvicorn.run("recommendation.api:app", host=args.host, port=args.port, workers=1)
        return {"status": "stopped"}
    if args.command == "project-stream":
        from .projection_consumer import consume
        consume(args.bootstrap, args.postgres_dsn)
        return {"status": "stopped"}
    if args.command == "schedule":
        from .scheduler import serve
        return serve(args.config, root, args.frontier_file, args.postgres_dsn,
                     args.interval_minutes, args.once, args.dry_run)
    if args.command in ("replay", "finalize-labels", "train", "evaluate", "calibrate", "activate-model"):
        from .dataset import (create_reference_dataset, finalize_reference_labels,
                              train_dataset, evaluate_dataset, calibrate_dataset)
        folder = root / "replay" / args.dataset_version
        model_root = Path(os.environ.get("RECO_MODEL_ROOT", ROOT / "models" / "recommendation"))
        if args.command == "replay":
            if args.dry_run:
                return {"would_replay": str(args.input_events), "dataset": str(folder)}
            return create_reference_dataset(args.input_events, root, args.dataset_version,
                                            args.from_time, args.to_time, args.observed_until, config)
        if args.command == "finalize-labels":
            if args.dry_run:
                return {"would_finalize": str(folder)}
            return finalize_reference_labels(folder, config)
        if args.command == "train":
            if args.dry_run:
                return {"would_train": str(folder), "model_root": str(model_root)}
            with writer_lock(root):
                return train_dataset(folder, model_root, config)
        if args.command == "calibrate":
            return calibrate_dataset(folder, model_root, args.model_version, config)
        if args.command == "evaluate":
            metrics = evaluate_dataset(folder, model_root, args.model_version, config)
            target = model_root / args.model_version / "evaluation.json"
            target.write_text(json.dumps({"dataset_version": args.dataset_version,
                                          "model_version": args.model_version,
                                          "metrics": metrics}, indent=2))
            return metrics
        from .train import load_verified_model
        from psycopg.types.json import Jsonb
        import psycopg
        _, manifest = load_verified_model(model_root, args.model_version)
        if manifest["dataset_version"] != args.dataset_version:
            raise ValueError("model and dataset version differ")
        evaluation = json.loads((model_root / args.model_version / "evaluation.json").read_text())
        if evaluation["dataset_version"] != args.dataset_version:
            raise ValueError("evaluation and dataset version differ")
        if args.dry_run:
            return {"would_activate_model": args.model_version}
        with psycopg.connect(args.postgres_dsn) as connection:
            with connection.transaction():
                with connection.cursor() as cursor:
                    cursor.execute("SELECT pg_advisory_xact_lock(hashtext('ecommerce-recommendation-publish'))")
                    cursor.execute("""INSERT INTO reco_model_registry
                        (model_version,dataset_version,feature_schema_hash,model_sha256,manifest,evaluation)
                        VALUES (%s,%s,%s,%s,%s,%s)
                        ON CONFLICT(model_version) DO NOTHING""",
                        (args.model_version, args.dataset_version, manifest["feature_schema_hash"],
                         manifest["model_sha256"], Jsonb(manifest), Jsonb(evaluation)))
                    cursor.execute("UPDATE reco_control SET active_model=%s,updated_at=now() WHERE singleton=true",
                                   (args.model_version,))
        return {"active_model": args.model_version}
    if args.command == "materialize":
        bundle = bundle_at(root, version=args.bundle_version)
        if args.dry_run:
            return {"would_materialize": str(bundle)}
        from .materialize import materialize
        return {"bundle_version": materialize(bundle, args.postgres_dsn,
                                                  root / "indexes" / args.index_version if args.index_version else None,
                                                  price_prior=config["profile"]["price_prior_strength"])}
    if args.command == "build-index":
        bundle = bundle_at(root, args.as_of, args.bundle_version)
        if args.dry_run:
            return {"would_build_index_from": str(bundle), "as_of": args.as_of}
        from .batch.index import build_index
        with writer_lock(root):
            return build_index(bundle, args.as_of, config)
    if args.command in ("inspect", "backfill", "refresh"):
        if not (silver / "_delta_log").exists():
            raise FileNotFoundError(f"Silver Delta table absent: {silver}")
        spark = spark_session()
        try:
            state = source_state(spark, silver, args.command != "refresh")
            if args.command == "inspect":
                return {"silver_path": str(silver), "lakehouse_root": str(root), **state,
                        "host_memory_bytes": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")}
            if not state["cdf_enabled"]:
                if args.command == "refresh":
                    raise RuntimeError("Silver CDF is disabled; refresh cannot prove its input interval")
                if not args.dry_run:
                    spark.sql(f"ALTER TABLE delta.`{silver}` SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
                    state = source_state(spark, silver)
            if args.source_frontier < args.as_of:
                raise ValueError("source frontier precedes requested cutoff")
            prior = None
            prior_path = None
            if args.command == "refresh":
                prior_path = published_bundle(root, args.postgres_dsn)
                prior = json.loads((prior_path / "manifest.json").read_text())
                if args.as_of <= timestamp(prior["data_as_of"]):
                    raise ValueError("refresh cutoff must be newer than the published bundle")
                start = int(prior["source_version"]) + 1
                end = int(state["silver_version"])
                if end < start - 1:
                    raise RuntimeError("Silver version moved behind the published source version")
                # The incremental run persists old/new CDF keys before writing
                # any derived table. A missing CDF range fails at that stage.
            if args.dry_run:
                return {"would_run": args.command, "as_of": args.as_of,
                        "source_version": state["silver_version"],
                        "previous_version": prior["source_version"] if prior else None}
            from .batch.runner import refresh
            with writer_lock(root):
                if args.command == "refresh":
                    # Recheck the published base after acquiring the writer lease.
                    current_path = published_bundle(root, args.postgres_dsn)
                    if current_path != prior_path:
                        raise RuntimeError("published base changed while preparing refresh; retry")
                    from .batch.incremental import refresh_incremental
                    result = refresh_incremental(silver, root, args.as_of, config,
                        args.source_frontier, prior_path, source_version=state["silver_version"])
                else:
                    result = refresh(silver, root, args.as_of, config, args.source_frontier,
                                     source_version=state["silver_version"])
            return result
        finally:
            spark.stop()
    raise NotImplementedError(args.command)


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    for name in ("inspect", "backfill", "refresh", "build-index", "materialize",
                 "replay", "finalize-labels", "train", "evaluate", "calibrate", "activate-model",
                 "serve", "project-stream", "schedule"):
        command = sub.add_parser(name)
        command.add_argument("--config", default=str(DEFAULT_CONFIG))
        if name in ("backfill", "refresh", "build-index"):
            command.add_argument("--as-of", type=timestamp, required=True)
        if name in ("backfill", "refresh"):
            command.add_argument("--source-frontier", type=timestamp, required=True,
                help="operator-verified complete event-time frontier")
        if name in ("backfill", "refresh", "build-index", "materialize"):
            command.add_argument("--dry-run", action="store_true")
        if name in ("build-index", "materialize"):
            command.add_argument("--bundle-version")
        if name in ("replay", "finalize-labels", "train", "evaluate", "calibrate", "activate-model"):
            command.add_argument("--dataset-version", required=True)
        if name == "replay":
            command.add_argument("--input-events", required=True,
                help="bounded canonical Event JSONL fixture, at most 100k events")
            command.add_argument("--from", dest="from_time", type=timestamp, required=True)
            command.add_argument("--to", dest="to_time", type=timestamp, required=True)
            command.add_argument("--observed-until", type=timestamp, required=True)
        if name in ("evaluate", "calibrate", "activate-model"):
            command.add_argument("--model-version", required=True)
        if name in ("replay", "finalize-labels", "train", "activate-model"):
            command.add_argument("--dry-run", action="store_true")
        if name == "materialize":
            command.add_argument("--index-version")
        if name in ("materialize", "project-stream", "schedule", "activate-model", "refresh"):
            command.add_argument("--postgres-dsn", default=postgres_dsn())
        if name == "project-stream":
            command.add_argument("--bootstrap", default=kafka_bootstrap())
        if name == "serve":
            command.add_argument("--host", default="127.0.0.1")
            command.add_argument("--port", type=int, default=int(os.environ.get("RECO_API_PORT", "8000")))
        if name == "schedule":
            command.add_argument("--frontier-file", default=str(ROOT / "recommendation-state" / "source-frontier.txt"))
            command.add_argument("--interval-minutes", type=int, default=60)
            command.add_argument("--once", action="store_true")
            command.add_argument("--dry-run", action="store_true")
    return p


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        result = run(args)
        print(json.dumps(result, default=str, sort_keys=True))
    except Exception as exc:
        print(json.dumps({"error": type(exc).__name__, "detail": str(exc)}, sort_keys=True), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

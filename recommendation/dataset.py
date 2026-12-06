"""Immutable bounded reference datasets for leakage and model tests."""
import json
from dataclasses import asdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from .contracts import Event, Query
from .evaluate import evaluate_queries, mean_candidate_recall
from .labels import label_queries, temporal_split
from .replay import replay
from .train import fit_ranker, load_verified_model


def _write_rows(path, rows):
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, default=str, sort_keys=True) + "\n")


def _read_rows(path, max_rows=None):
    with path.open(encoding="utf-8") as handle:
        rows = []
        for line in handle:
            if line.strip():
                rows.append(json.loads(line))
                if max_rows is not None and len(rows) > max_rows:
                    raise MemoryError(f"bounded reference input exceeds {max_rows:,} rows: {path}")
        return rows


def _event(row):
    data = dict(row)
    data["event_time"] = datetime.fromisoformat(data["event_time"].replace("Z", "+00:00"))
    if data.get("observed_unit_price") is not None:
        data["observed_unit_price"] = Decimal(str(data["observed_unit_price"]))
    return Event(**data)


def create_reference_dataset(input_path, output_root, dataset_version, start, end,
                             observed_until, config):
    events = [_event(row) for row in _read_rows(Path(input_path), max_rows=100_000)]
    if not start < end <= observed_until:
        raise ValueError("query range must end by observed frontier")
    output = Path(output_root) / "replay" / dataset_version
    if output.exists():
        raise FileExistsError(output)
    results = [row for row in replay(events, config, observed_until)
               if start <= row["query"].cutoff < end]
    output.mkdir(parents=True)
    queries = []
    features = []
    for result in results:
        query = result["query"]
        queries.append({"query_id": query.query_id, "user_id": query.user_id,
                        "cutoff": query.cutoff.isoformat(), "session_key": query.session_key,
                        "trigger_event_id": query.trigger_event_id,
                        "candidate_ids": list(query.candidate_ids)})
        for candidate, vector in zip(result["candidates"], result["features"]):
            features.append({"query_id": query.query_id,
                             "product_id": candidate.product_id,
                             "features": vector, "retrieval_score": candidate.score,
                             "sources": sorted(candidate.sources)})
    _write_rows(output / "events.jsonl", [asdict(event) for event in events])
    _write_rows(output / "queries.jsonl", queries)
    _write_rows(output / "candidate_features.jsonl", features)
    manifest = {"dataset_version": dataset_version, "mode": "bounded_reference",
                "from": start.isoformat(), "to": end.isoformat(),
                "observed_until": observed_until.isoformat(), "events": len(events),
                "queries": len(queries), "candidate_rows": len(features), "state": "REPLAYED"}
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def finalize_reference_labels(folder, config):
    folder = Path(folder)
    manifest = json.loads((folder / "manifest.json").read_text())
    if manifest["state"] not in ("REPLAYED", "LABELED"):
        raise ValueError("dataset is not replayed")
    observed_until = datetime.fromisoformat(manifest["observed_until"])
    events = [_event(row) for row in _read_rows(folder / "events.jsonl")]
    queries = [_query(row) for row in _read_rows(folder / "queries.jsonl")]
    labels = label_queries(queries, events, observed_until,
                           config["training"]["label_horizon_hours"])
    by_query = {row["query_id"]: row for row in labels}
    query_data = {row["query_id"]: row for row in _read_rows(folder / "queries.jsonl")}
    rows = []
    for candidate in _read_rows(folder / "candidate_features.jsonl"):
        label = by_query[candidate["query_id"]]
        if label["censored"]:
            continue
        rows.append({**candidate, "label": label["labels"][candidate["product_id"]],
                     "cutoff": query_data[candidate["query_id"]]["cutoff"],
                     "future_positive_ids": label["future_positive_ids"]})
    _write_rows(folder / "labels.jsonl", labels)
    _write_rows(folder / "rows.jsonl", rows)
    manifest.update({"state": "LABELED", "labeled_rows": len(rows),
                     "censored_queries": sum(row["censored"] for row in labels)})
    (folder / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def _query(row):
    return Query(row["query_id"], int(row["user_id"]),
                 datetime.fromisoformat(row["cutoff"]), row["session_key"],
                 row["trigger_event_id"], tuple(row["candidate_ids"]))


def split_rows(folder, config):
    folder = Path(folder)
    manifest = json.loads((folder / "manifest.json").read_text())
    if manifest["state"] != "LABELED":
        raise ValueError("finalize labels before training")
    end = datetime.fromisoformat(manifest["to"])
    from datetime import timedelta
    test_start = end - timedelta(days=config["training"]["test_days"])
    validation_start = test_start - timedelta(days=config["training"]["validation_days"])
    rows_file = folder / "rows.jsonl"
    budget = config["resources"]["training_process_budget_mb"] * 1024 * 1024
    estimated_python_bytes = rows_file.stat().st_size * 8
    if estimated_python_bytes > budget:
        raise MemoryError(f"training rows may exceed process budget: estimated {estimated_python_bytes:,} > {budget:,} bytes")
    rows = _read_rows(rows_file, max_rows=config["training"]["max_training_rows"] * 2)
    for row in rows:
        row["cutoff"] = datetime.fromisoformat(row["cutoff"])
    return temporal_split(rows, validation_start, test_start,
                          datetime.fromisoformat(manifest["observed_until"]),
                          config["training"]["label_horizon_hours"])


def train_dataset(folder, model_root, config):
    folder = Path(folder)
    split = split_rows(folder, config)
    return fit_ranker(split["train"], split["validation"], config, model_root, folder.name)


def evaluate_dataset(folder, model_root, model_version, config):
    split = split_rows(folder, config)
    model, _ = load_verified_model(model_root, model_version)
    from collections import defaultdict
    from .feature_schema import FEATURES
    import numpy as np
    grouped = defaultdict(list)
    for row in split["test"]:
        if len(row["features"]) != len(FEATURES):
            raise ValueError("feature length mismatch")
        grouped[row["query_id"]].append(row)
    index = {name: position for position, name in enumerate(FEATURES)}

    def popularity(row):
        values = row["features"]
        return (6 * values[index["product_purchases_7d"]] + 3 * values[index["product_carts_7d"]]
                + values[index["product_views_7d"]])

    strategies = {"model": [], "retrieval_rrf": [], "popularity_7d": []}
    coverage = []
    for rows in grouped.values():
        positives = rows[0]["future_positive_ids"]
        predictions = model.predict(np.asarray([row["features"] for row in rows], dtype=np.float32))
        orderings = {
            "model": [row for row, score in sorted(zip(rows, predictions),
                      key=lambda pair: (-pair[1], pair[0]["product_id"]))],
            "retrieval_rrf": sorted(rows, key=lambda row: (-row["retrieval_score"], row["product_id"])),
            "popularity_7d": sorted(rows, key=lambda row: (-popularity(row), row["product_id"])),
        }
        for name, ordered in orderings.items():
            strategies[name].append({"ranked_items": [row["product_id"] for row in ordered],
                                     "future_positive_ids": positives})
        coverage.append({"candidate_ids": [row["product_id"] for row in rows],
                         "future_positive_ids": positives})
    result = evaluate_queries(strategies["model"], 20)
    result["baselines"] = {name: evaluate_queries(strategies[name], 20)
                           for name in ("retrieval_rrf", "popularity_7d")}
    result["candidate_recall"] = mean_candidate_recall(coverage)
    return result

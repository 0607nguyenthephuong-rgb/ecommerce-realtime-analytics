"""Immutable bounded reference datasets for leakage and model tests."""
import json
import shutil
from collections import defaultdict
from dataclasses import asdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from .contracts import Event, Query
from .evaluate import evaluate_queries, mean_candidate_recall
from .labels import label_queries, temporal_split
from .replay import iter_replay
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
    # Write to a partial folder and rename it when complete, so an interrupted
    # replay leaves no half-written dataset behind.
    partial = output.with_name(output.name + ".partial")
    # Two replays of one version would write into the same folder and corrupt it.
    # The lock is released by the OS if the process dies, so it never goes stale.
    import fcntl
    output.parent.mkdir(parents=True, exist_ok=True)
    lock = open(output.with_name(output.name + ".lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        raise RuntimeError(f"another replay of {dataset_version} is already running; "
                           "wait for it or use a different RECO_DATASET_VERSION")
    if partial.exists():
        shutil.rmtree(partial)
    partial.mkdir(parents=True)
    query_count = candidate_rows = 0
    with (partial / "queries.jsonl").open("w", encoding="utf-8") as queries_file, \
            (partial / "candidate_features.jsonl").open("w", encoding="utf-8") as features_file:
        for result in iter_replay(events, config, observed_until, window=(start, end)):
            query = result["query"]
            queries_file.write(json.dumps({
                "query_id": query.query_id, "user_id": query.user_id,
                "cutoff": query.cutoff.isoformat(), "session_key": query.session_key,
                "trigger_event_id": query.trigger_event_id,
                "candidate_ids": list(query.candidate_ids)}, default=str, sort_keys=True) + "\n")
            query_count += 1
            for candidate, vector in zip(result["candidates"], result["features"]):
                features_file.write(json.dumps({
                    "query_id": query.query_id, "product_id": candidate.product_id,
                    "features": vector, "retrieval_score": candidate.score,
                    "sources": sorted(candidate.sources)}, default=str, sort_keys=True) + "\n")
                candidate_rows += 1
    _write_rows(partial / "events.jsonl", [asdict(event) for event in events])
    manifest = {"dataset_version": dataset_version, "mode": "bounded_reference",
                "from": start.isoformat(), "to": end.isoformat(),
                "observed_until": observed_until.isoformat(), "events": len(events),
                "queries": query_count, "candidate_rows": candidate_rows, "state": "REPLAYED"}
    (partial / "manifest.json").write_text(json.dumps(manifest, indent=2))
    partial.rename(output)
    lock.close()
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
    written = 0
    # Stream: the candidate file can hold millions of rows, far more than fits in memory.
    with (folder / "candidate_features.jsonl").open(encoding="utf-8") as source, \
            (folder / "rows.jsonl").open("w", encoding="utf-8") as target:
        for line in source:
            if not line.strip():
                continue
            candidate = json.loads(line)
            label = by_query[candidate["query_id"]]
            if label["censored"]:
                continue
            target.write(json.dumps({**candidate, "label": label["labels"][candidate["product_id"]],
                                     "cutoff": query_data[candidate["query_id"]]["cutoff"],
                                     "future_positive_ids": label["future_positive_ids"]},
                                    default=str, sort_keys=True) + "\n")
            written += 1
    _write_rows(folder / "labels.jsonl", labels)
    manifest.update({"state": "LABELED", "labeled_rows": written,
                     "censored_queries": sum(row["censored"] for row in labels)})
    (folder / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def _query(row):
    return Query(row["query_id"], int(row["user_id"]),
                 datetime.fromisoformat(row["cutoff"]), row["session_key"],
                 row["trigger_event_id"], tuple(row["candidate_ids"]))


def _informative(group):
    return any(row["label"] for row in group) and any(not row["label"] for row in group)


def split_rows(folder, config, only=("train", "validation", "test"), informative_only=True):
    """Time split read as a stream.

    Rows of one query are contiguous in the file. Train and validation keep only
    queries that have both a positive and a negative candidate (the only ones
    LambdaRank can learn from), so memory follows the useful rows, not the file.
    Test keeps every query so the evaluation counts are unchanged.
    `informative_only=False` keeps every query in every part (calibration needs
    the true share of positives, which dropping empty queries would inflate).
    """
    folder = Path(folder)
    manifest = json.loads((folder / "manifest.json").read_text())
    if manifest["state"] != "LABELED":
        raise ValueError("finalize labels before training")
    from datetime import timedelta
    end = datetime.fromisoformat(manifest["to"])
    test_start = end - timedelta(days=config["training"]["test_days"])
    validation_start = test_start - timedelta(days=config["training"]["validation_days"])
    observed_until = datetime.fromisoformat(manifest["observed_until"])
    horizon = config["training"]["label_horizon_hours"]
    budget = config["resources"]["training_process_budget_mb"] * 1024 * 1024
    # A feature row is ~2.4 KB as a Python dict with its floats.
    per_row = 2400
    result = {"train": [], "validation": [], "test": [], "purged": [], "censored": []}
    kept = 0

    def flush(group):
        nonlocal kept
        if not group:
            return
        group[0]["cutoff"] = datetime.fromisoformat(group[0]["cutoff"])
        for row in group[1:]:
            row["cutoff"] = group[0]["cutoff"]
        part = temporal_split(group[:1], validation_start, test_start, observed_until, horizon)
        name = next(key for key, value in part.items() if value)
        if name not in only:
            return
        if informative_only and name != "test" and not _informative(group):
            return
        result[name].extend(group)
        kept += len(group)
        if kept * per_row > budget:
            raise MemoryError(f"training rows exceed process budget: {kept:,} rows kept, "
                              f"estimated {kept * per_row:,} > {budget:,} bytes")

    group, current = [], None
    with (folder / "rows.jsonl").open(encoding="utf-8") as handle:
        for line in handle:
            if not line.strip():
                continue
            row = json.loads(line)
            if row["query_id"] != current:
                flush(group)
                group, current = [], row["query_id"]
            group.append(row)
    flush(group)
    return result


def train_dataset(folder, model_root, config):
    folder = Path(folder)
    split = split_rows(folder, config)
    return fit_ranker(split["train"], split["validation"], config, model_root, folder.name)


def evaluate_dataset(folder, model_root, model_version, config):
    split = split_rows(folder, config, only=("test",))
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

    names = ("model", "retrieval_rrf", "popularity_7d")
    groups = {"all": None, "eligible": 1.0, "not_eligible": 0.0}
    strategies = {group: {name: [] for name in names} for group in groups}
    coverage = {group: [] for group in groups}
    for rows in grouped.values():
        positives = rows[0]["future_positive_ids"]
        eligible = rows[0]["features"][index["user_eligible"]]
        predictions = model.predict(np.asarray([row["features"] for row in rows], dtype=np.float32))
        orderings = {
            "model": [row for row, score in sorted(zip(rows, predictions),
                      key=lambda pair: (-pair[1], pair[0]["product_id"]))],
            "retrieval_rrf": sorted(rows, key=lambda row: (-row["retrieval_score"], row["product_id"])),
            "popularity_7d": sorted(rows, key=lambda row: (-popularity(row), row["product_id"])),
        }
        covered = {"candidate_ids": [row["product_id"] for row in rows], "future_positive_ids": positives}
        for group, wanted in groups.items():
            if wanted is not None and eligible != wanted:
                continue
            for name, ordered in orderings.items():
                strategies[group][name].append({"ranked_items": [row["product_id"] for row in ordered],
                                                "future_positive_ids": positives})
            coverage[group].append(covered)

    def report(group):
        result = evaluate_queries(strategies[group]["model"], 20)
        result["baselines"] = {name: evaluate_queries(strategies[group][name], 20)
                               for name in ("retrieval_rrf", "popularity_7d")}
        result["candidate_recall"] = mean_candidate_recall(coverage[group])
        return result

    result = report("all")
    # Same metrics for users with a usable long-term profile and for the rest,
    # to decide whether the ranker should serve both groups.
    result["by_user_group"] = {group: report(group) for group in ("eligible", "not_eligible")}
    return result


def calibrate_dataset(folder, model_root, model_version, config):
    """Fit score -> probability on validation, check it on the untouched test period."""
    import numpy as np
    from . import calibration

    model, manifest = load_verified_model(model_root, model_version)
    if manifest.get("dataset_version") != Path(folder).name:
        raise ValueError("model was trained on a different dataset version")
    split = split_rows(folder, config, only=("validation", "test"), informative_only=False)

    def scored(rows):
        scores = model.predict(np.asarray([row["features"] for row in rows], dtype=np.float32))
        return scores, np.asarray([1 if row["label"] else 0 for row in rows])

    valid_scores, valid_labels = scored(split["validation"])
    slope, intercept = calibration.fit_platt(valid_scores, valid_labels)
    test_scores, test_labels = scored(split["test"])
    test_probability = calibration.apply_platt(test_scores, slope, intercept)
    per_query = []
    by_query = defaultdict(list)
    for position, row in enumerate(split["test"]):
        by_query[row["query_id"]].append(position)
    for positions in by_query.values():
        per_query.append((test_probability[positions], test_labels[positions]))
    report = {"model_version": model_version, "dataset_version": Path(folder).name,
              "method": "platt", "target": "label >= 1 (cart or purchase within the label horizon)",
              "slope": slope, "intercept": intercept,
              "fit_on": {"split": "validation", "queries": len({r["query_id"] for r in split["validation"]}),
                         "rows": len(valid_labels), "positives": int(valid_labels.sum())},
              "test": {"queries": len(per_query), "rows": len(test_labels), "positives": int(test_labels.sum()),
                       "base_rate": round(float(test_labels.mean()), 6),
                       "reliability": calibration.reliability(test_probability, test_labels),
                       "thresholds": calibration.threshold_table(
                           per_query, [0.0, 0.005, 0.01, 0.02, 0.03, 0.05, 0.08, 0.12, 0.2])}}
    calibration.save(Path(model_root) / model_version, report)
    return report

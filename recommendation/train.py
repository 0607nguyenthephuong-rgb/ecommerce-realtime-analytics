"""LightGBM LambdaRank with group integrity, budget checks and artifact manifest."""
import hashlib
import json
import tempfile
from collections import defaultdict
from pathlib import Path

from .feature_schema import FEATURES, SCHEMA_HASH


def prepare_groups(rows, max_rows, seed=20261129):
    """Keep whole query groups; never split candidate rows at a budget edge."""
    by_query = defaultdict(list)
    for row in rows:
        by_query[row["query_id"]].append(row)
    ordered = sorted(by_query, key=lambda key: hashlib.sha256(f"{seed}:{key}".encode()).digest())
    kept = []
    skipped = 0
    for key in ordered:
        group = by_query[key]
        if len(kept) + len(group) <= max_rows:
            kept.extend(group)
        else:
            skipped += 1
    return sorted(kept, key=lambda row: (row["query_id"], row["product_id"])), skipped


def matrix_and_groups(rows):
    import numpy as np

    if not rows:
        raise ValueError("no training rows")
    X = np.asarray([row["features"] for row in rows], dtype=np.float32)
    y = np.asarray([int(row["label"]) for row in rows], dtype=np.int32)
    if X.shape[1] != len(FEATURES):
        raise ValueError("feature schema mismatch")
    group = []
    current = None
    seen = set()
    for row in rows:
        key = row["query_id"]
        if key != current:
            if key in seen:
                raise ValueError("query groups must be contiguous")
            seen.add(key)
            group.append(0)
            current = key
        group[-1] += 1
    assert sum(group) == len(X)
    return X, y, group


def filter_informative(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[row["query_id"]].append(row)
    selected = [row for key, group in groups.items()
                if any(r["label"] for r in group) and any(not r["label"] for r in group)
                for row in group]
    return sorted(selected, key=lambda row: (row["query_id"], row["product_id"]))


def fit_ranker(train_rows, validation_rows, config, output_dir, dataset_version):
    import lightgbm as lgb

    settings = config["training"]
    train_rows, skipped = prepare_groups(filter_informative(train_rows), settings["max_training_rows"], settings["selection_seed"])
    validation_rows = filter_informative(validation_rows)
    if not train_rows or not validation_rows:
        raise ValueError("LambdaRank needs positive and negative candidates in both train and validation groups")
    lower_bound = (len(train_rows) + len(validation_rows)) * len(FEATURES) * 4
    if lower_bound * 4 > config["resources"]["training_process_budget_mb"] * 1024 * 1024:
        raise MemoryError(f"estimated materialization exceeds training budget: {lower_bound * 4:,} bytes")
    identity = {"dataset_version": dataset_version, "feature_schema_hash": SCHEMA_HASH,
                "settings": settings,
                "train": [(row["query_id"], row["product_id"], row["label"], row["features"])
                          for row in train_rows],
                "validation": [(row["query_id"], row["product_id"], row["label"], row["features"])
                               for row in validation_rows]}
    fingerprint = hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    version = fingerprint[:16]
    target = Path(output_dir) / version
    if target.exists():
        _, prior = load_verified_model(output_dir, version)
        if prior.get("training_fingerprint") != fingerprint:
            raise ValueError("model version collision with different training inputs")
        return prior
    X, y, group = matrix_and_groups(train_rows)
    Xv, yv, valid_group = matrix_and_groups(validation_rows)
    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", n_estimators=settings["n_estimators"],
        learning_rate=settings["learning_rate"], num_leaves=settings["num_leaves"],
        max_bin=settings["max_bin"], force_col_wise=True,
        histogram_pool_size=settings["histogram_pool_size_mb"],
        n_jobs=settings["n_jobs"], random_state=settings["selection_seed"],
        label_gain=[0, 1],
    )
    model.fit(X, y, group=group, eval_set=[(Xv, yv)], eval_group=[valid_group],
              eval_at=[10, 20], callbacks=[lgb.early_stopping(settings["early_stopping_rounds"])])
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".model-", dir=output_dir) as staging:
        model_path = Path(staging) / "model.txt"
        model.booster_.save_model(str(model_path))
        checksum = hashlib.sha256(model_path.read_bytes()).hexdigest()
        manifest = {"model_version": version, "dataset_version": dataset_version,
                    "training_fingerprint": fingerprint,
                    "feature_schema_hash": SCHEMA_HASH, "feature_order": FEATURES,
                    "model_sha256": checksum, "train_rows": len(train_rows),
                    "validation_rows": len(validation_rows), "train_groups": len(group),
                    "validation_groups": len(valid_group), "skipped_budget_groups": skipped,
                    "best_iteration": model.best_iteration_, "status": "TRAINED"}
        (Path(staging) / "manifest.json").write_text(json.dumps(manifest, indent=2, default=list))
        Path(staging).rename(target)
    return manifest


def load_verified_model(model_root, version):
    import lightgbm as lgb

    folder = Path(model_root) / version
    manifest = json.loads((folder / "manifest.json").read_text())
    model_file = folder / "model.txt"
    if (manifest["feature_schema_hash"] != SCHEMA_HASH or
        manifest.get("feature_order") != list(FEATURES) or
        manifest["model_sha256"] != hashlib.sha256(model_file.read_bytes()).hexdigest()):
        raise ValueError("model artifact checksum/schema mismatch")
    return lgb.Booster(model_file=str(model_file)), manifest

"""LightGBM LambdaRank with group integrity, budget checks and artifact manifest."""
import hashlib
import json
import os
import sys
import tempfile
import time
from collections import defaultdict
from pathlib import Path

from .feature_schema import FEATURES, SCHEMA_HASH


# Memory estimate before training: the float32 matrix, times a factor for the
# extra copies made while building it and LightGBM's binned dataset and histograms.
BYTES_PER_VALUE = 4
COPY_FACTOR = 3


def say(text=""):
    """Training progress goes to stderr; stdout stays reserved for the JSON result."""
    print(text, file=sys.stderr, flush=True)


class TrainingLog:
    """LightGBM callback: a progress table per boosting round ("epoch") plus a history."""

    COLUMNS = ("train", "valid")

    def __init__(self, total_rounds, every, patience, started=None):
        self.total = total_rounds
        self.every = max(int(every), 1)
        self.patience = patience
        self.started = started or time.monotonic()
        self.history = []
        self.best = None          # (iteration, valid ndcg@20)
        self.header_printed = False

    def _row(self, result):
        values = {}
        for data, metric, value, _ in result:
            values[f"{data}:{metric}"] = float(value)
        return values

    def __call__(self, env):
        values = self._row(env.evaluation_result_list)
        iteration = env.iteration + 1
        elapsed = time.monotonic() - self.started
        self.history.append({"epoch": iteration, "seconds": round(elapsed, 2), **values})
        score = values.get("valid:ndcg@20")
        improved = score is not None and (self.best is None or score > self.best[1])
        if improved:
            self.best = (iteration, score)
        last = iteration == env.end_iteration
        if iteration == 1 or iteration % self.every == 0 or improved and iteration <= 5 or last:
            self._print(iteration, values, elapsed, improved)

    def _print(self, iteration, values, elapsed, improved):
        if not self.header_printed:
            say(f"{'epoch':>11} | {'train ndcg@10':>13} {'train ndcg@20':>13} | "
                f"{'valid ndcg@10':>13} {'valid ndcg@20':>13} | {'best@20':>8} {'time':>7}")
            say("-" * 90)
            self.header_printed = True
        best = f"{self.best[1]:.4f}" if self.best else "-"
        mark = " *" if improved else ""
        say(f"{iteration:>5}/{self.total:<5} | {values.get('training:ndcg@10', float('nan')):>13.4f} "
            f"{values.get('training:ndcg@20', float('nan')):>13.4f} | "
            f"{values.get('valid:ndcg@10', float('nan')):>13.4f} "
            f"{values.get('valid:ndcg@20', float('nan')):>13.4f} | {best:>8} {elapsed:>6.1f}s{mark}")


def feature_importance(booster, top=15):
    gains = booster.feature_importance(importance_type="gain")
    total = float(sum(gains)) or 1.0
    ranked = sorted(zip(FEATURES, gains), key=lambda pair: -pair[1])[:top]
    return [{"feature": name, "gain_share": round(float(gain) / total, 4)} for name, gain in ranked]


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
    matrix_bytes = (len(train_rows) + len(validation_rows)) * len(FEATURES) * BYTES_PER_VALUE
    estimated = matrix_bytes * COPY_FACTOR
    if estimated > config["resources"]["training_process_budget_mb"] * 1024 * 1024:
        raise MemoryError(f"estimated training memory {estimated:,} bytes (matrix {matrix_bytes:,} x "
                          f"{COPY_FACTOR}) exceeds training_process_budget_mb")
    label_gain = list(settings["label_gain"])
    top_grade = max(int(row["label"]) for row in train_rows + validation_rows)
    if len(label_gain) <= top_grade:
        raise ValueError(f"training.label_gain needs {top_grade + 1} entries, has {len(label_gain)}")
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
    say()
    say("=" * 90)
    say(f" Training LightGBM LambdaRank   dataset={dataset_version}   model={version}")
    say("=" * 90)
    positives = sum(1 for row in train_rows if row["label"])
    say(f" train       : {len(group):,} queries, {len(train_rows):,} rows, "
        f"{positives:,} relevant ({100 * positives / len(train_rows):.2f}%)")
    positives_v = sum(1 for row in validation_rows if row["label"])
    say(f" validation  : {len(valid_group):,} queries, {len(validation_rows):,} rows, "
        f"{positives_v:,} relevant ({100 * positives_v / len(validation_rows):.2f}%)")
    say(f" features    : {len(FEATURES)}   memory estimate: {estimated / 1e6:,.1f} MB "
        f"of {config['resources']['training_process_budget_mb']:,} MB budget")
    say(f" parameters  : epochs<={settings['n_estimators']}  lr={settings['learning_rate']}  "
        f"leaves={settings['num_leaves']}  max_bin={settings['max_bin']}  "
        f"early_stopping={settings['early_stopping_rounds']}  label_gain={label_gain}")
    say(f" (one epoch = one boosting round; * marks a new best validation ndcg@20)")
    say("-" * 90)
    log = TrainingLog(settings["n_estimators"], os.environ.get("RECO_TRAIN_LOG_EVERY", 10),
                      settings["early_stopping_rounds"])
    model = lgb.LGBMRanker(
        objective="lambdarank", metric="ndcg", n_estimators=settings["n_estimators"],
        learning_rate=settings["learning_rate"], num_leaves=settings["num_leaves"],
        max_bin=settings["max_bin"], force_col_wise=True,
        histogram_pool_size=settings["histogram_pool_size_mb"],
        n_jobs=settings["n_jobs"], random_state=settings["selection_seed"],
        label_gain=label_gain, verbose=-1,
    )
    model.fit(X, y, group=group, eval_set=[(X, y), (Xv, yv)], eval_names=["training", "valid"],
              eval_group=[group, valid_group], eval_at=[10, 20],
              callbacks=[log, lgb.early_stopping(settings["early_stopping_rounds"], verbose=False)])
    elapsed = time.monotonic() - log.started
    best_epoch = model.best_iteration_
    best_valid = next((row for row in log.history if row["epoch"] == best_epoch), log.history[-1])
    say("-" * 90)
    say(f" finished {len(log.history)} epochs in {elapsed:.1f}s"
        + (" (early stopping)" if len(log.history) < settings["n_estimators"] else ""))
    say(f" best epoch  : {best_epoch}   valid ndcg@10={best_valid.get('valid:ndcg@10', float('nan')):.4f}  "
        f"ndcg@20={best_valid.get('valid:ndcg@20', float('nan')):.4f}   "
        f"train ndcg@20={best_valid.get('training:ndcg@20', float('nan')):.4f}")
    importance = feature_importance(model.booster_)
    say(" top features by gain:")
    for item in importance[:10]:
        say(f"   {item['feature']:<32} {100 * item['gain_share']:5.1f}%  " + "#" * int(item["gain_share"] * 60))
    say("=" * 90)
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
        (Path(staging) / "training_log.json").write_text(json.dumps(
            {"dataset_version": dataset_version, "model_version": version,
             "parameters": {key: settings[key] for key in (
                 "n_estimators", "learning_rate", "num_leaves", "max_bin",
                 "early_stopping_rounds", "label_gain")},
             "seconds": round(elapsed, 2), "best_epoch": best_epoch,
             "history": log.history, "feature_importance": importance}, indent=2))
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

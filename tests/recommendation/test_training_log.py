"""fit_ranker prints a per-epoch progress table and stores the training history."""
import copy
import json
import random

import pytest

pytest.importorskip("lightgbm")

from recommendation.config import load_config
from recommendation.feature_schema import FEATURES
from recommendation.train import fit_ranker, load_verified_model


def rows(prefix, queries, seed):
    rng = random.Random(seed)
    result = []
    for q in range(queries):
        for item in range(8):
            vector = [0.0] * len(FEATURES)
            strength = rng.random()
            vector[0] = strength
            grade = 2 if strength > 0.9 else 1 if strength > 0.75 else 0
            result.append({"query_id": f"{prefix}{q}", "product_id": item, "features": vector,
                           "label": grade})
    return result


def test_progress_table_history_and_graded_labels(tmp_path, capsys, monkeypatch):
    monkeypatch.setenv("RECO_TRAIN_LOG_EVERY", "5")
    config = copy.deepcopy(load_config())
    config["training"].update(n_estimators=30, early_stopping_rounds=10, n_jobs=1)
    manifest = fit_ranker(rows("t", 60, 1), rows("v", 20, 2), config, tmp_path, "unit")
    err = capsys.readouterr().err
    assert "Training LightGBM LambdaRank" in err
    assert "valid ndcg@20" in err and "top features by gain" in err
    assert "best epoch" in err
    log = json.loads((tmp_path / manifest["model_version"] / "training_log.json").read_text())
    assert log["history"] and {"epoch", "valid:ndcg@20", "training:ndcg@20"} <= set(log["history"][0])
    assert log["feature_importance"][0]["feature"] == FEATURES[0]
    load_verified_model(tmp_path, manifest["model_version"])


def test_label_gain_must_cover_every_grade(tmp_path):
    config = copy.deepcopy(load_config())
    config["training"].update(n_estimators=3, label_gain=[0, 1], n_jobs=1)
    with pytest.raises(ValueError, match="label_gain"):
        fit_ranker(rows("t", 20, 1), rows("v", 10, 2), config, tmp_path, "unit")

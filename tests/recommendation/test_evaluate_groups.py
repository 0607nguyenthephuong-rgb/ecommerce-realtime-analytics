"""evaluate_dataset reports the model, two baselines and the eligible / not-eligible split."""
import copy
import json
import random

import pytest

pytest.importorskip("lightgbm")

from recommendation.config import load_config
from recommendation.dataset import evaluate_dataset
from recommendation.feature_schema import FEATURES
from recommendation.train import fit_ranker


def rows(prefix, queries, seed, cutoff):
    rng = random.Random(seed)
    out = []
    for q in range(queries):
        eligible = q % 2
        positive = rng.randrange(8)
        for item in range(8):
            vector = [0.0] * len(FEATURES)
            vector[FEATURES.index("user_eligible")] = float(eligible)
            vector[FEATURES.index("retrieval_score")] = rng.random()
            vector[FEATURES.index("product_purchases_7d")] = float(item == positive) * 5
            out.append({"query_id": f"{prefix}{q}", "product_id": item, "features": vector,
                        "retrieval_score": vector[FEATURES.index("retrieval_score")],
                        "label": 2 if item == positive else 0, "cutoff": cutoff,
                        "future_positive_ids": [positive]})
    return out


def test_group_split(tmp_path, monkeypatch):
    config = copy.deepcopy(load_config())
    config["training"].update(n_estimators=10, early_stopping_rounds=5, n_jobs=1)
    manifest = fit_ranker(rows("t", 40, 1, "x"), rows("v", 20, 2, "x"), config, tmp_path / "m", "unit")
    test_rows = rows("e", 30, 3, "x")
    folder = tmp_path / "ds"
    folder.mkdir()
    monkeypatch.setattr("recommendation.dataset.split_rows", lambda f, c, only=None: {"test": test_rows})
    result = evaluate_dataset(folder, tmp_path / "m", manifest["model_version"], config)
    assert result["queries"] == 30
    groups = result["by_user_group"]
    assert groups["eligible"]["queries"] == 15 and groups["not_eligible"]["queries"] == 15
    for report in (result, groups["eligible"], groups["not_eligible"]):
        assert set(report["baselines"]) == {"retrieval_rrf", "popularity_7d"}
        assert report["candidate_recall"] == 1.0
    assert result["ndcg@20"] > 0.9   # the purchases_7d feature makes the positive easy to rank
    json.dumps(result)

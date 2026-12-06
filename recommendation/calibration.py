"""Turn ranking scores into probabilities, so a minimum confidence can be applied.

LambdaRank scores only order items; their size means nothing. A Platt fit
(logistic regression on the score) is monotone, so the order never changes, and
it maps a score to P(candidate is carted or bought within the label horizon).
"""
import json
import math
from pathlib import Path

import numpy as np

FILE = "calibration.json"


def fit_platt(scores, labels):
    """Return (slope, intercept) of sigmoid(slope * score + intercept)."""
    from sklearn.linear_model import LogisticRegression

    scores = np.asarray(scores, dtype=np.float64).reshape(-1, 1)
    labels = np.asarray(labels, dtype=np.int32)
    if labels.sum() == 0 or labels.sum() == len(labels):
        raise ValueError("calibration needs both positive and negative candidates")
    fit = LogisticRegression(C=1e6, max_iter=1000).fit(scores, labels)
    return float(fit.coef_[0][0]), float(fit.intercept_[0])


def apply_platt(scores, slope, intercept):
    z = np.clip(slope * np.asarray(scores, dtype=np.float64) + intercept, -60, 60)
    return 1.0 / (1.0 + np.exp(-z))


def reliability(probabilities, labels, bins=10):
    """Equal-count bins: mean predicted vs observed rate, plus ECE and Brier."""
    p = np.asarray(probabilities, dtype=np.float64)
    y = np.asarray(labels, dtype=np.float64)
    order = np.argsort(p)
    table, ece = [], 0.0
    for chunk in np.array_split(order, bins):
        if len(chunk) == 0:
            continue
        predicted, observed = float(p[chunk].mean()), float(y[chunk].mean())
        ece += len(chunk) / len(p) * abs(predicted - observed)
        table.append({"rows": int(len(chunk)), "predicted": round(predicted, 5),
                      "observed": round(observed, 5)})
    return {"ece": round(float(ece), 6), "brier": round(float(np.mean((p - y) ** 2)), 6),
            "bins": table}


def threshold_table(per_query, thresholds):
    """What a minimum probability does: how many queries still get a list, and how good it is.

    per_query: list of (probabilities, labels) arrays, one pair per query.
    """
    total = len(per_query)
    result = []
    for threshold in thresholds:
        served = kept = hits = 0
        for probabilities, labels in per_query:
            mask = probabilities >= threshold
            if mask.any():
                served += 1
                kept += int(mask.sum())
                hits += int(labels[mask].sum())
        result.append({"min_probability": threshold,
                       "queries_with_items": round(served / total, 4) if total else 0.0,
                       "avg_items_per_served_query": round(kept / served, 2) if served else 0.0,
                       "precision_of_kept_items": round(hits / kept, 4) if kept else None})
    return result


def save(folder, payload):
    (Path(folder) / FILE).write_text(json.dumps(payload, indent=2))


def load(model_root, version):
    """(slope, intercept) for a model, or None when it was never calibrated."""
    path = Path(model_root) / version / FILE
    if not path.is_file():
        return None
    data = json.loads(path.read_text())
    if data.get("model_version") != version:
        return None
    return data["slope"], data["intercept"]

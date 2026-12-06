import numpy as np

from recommendation import calibration


def test_platt_recovers_known_probability_and_keeps_order():
    rng = np.random.default_rng(1)
    scores = rng.normal(size=60_000)
    true = 1 / (1 + np.exp(-(1.5 * scores - 4)))
    labels = (rng.random(60_000) < true).astype(int)
    slope, intercept = calibration.fit_platt(scores, labels)
    assert abs(slope - 1.5) < 0.15 and abs(intercept + 4) < 0.3
    probabilities = calibration.apply_platt(scores, slope, intercept)
    assert (np.argsort(probabilities) == np.argsort(scores)).all()
    assert calibration.reliability(probabilities, labels)["ece"] < 0.005


def test_fit_needs_both_classes():
    try:
        calibration.fit_platt([0.1, 0.2, 0.3], [0, 0, 0])
    except ValueError:
        return
    raise AssertionError("expected ValueError")


def test_threshold_table_counts_served_queries():
    per_query = [(np.array([0.2, 0.01]), np.array([1, 0])),
                 (np.array([0.02, 0.01]), np.array([0, 0]))]
    table = {row["min_probability"]: row for row in calibration.threshold_table(per_query, [0.0, 0.05, 0.5])}
    assert table[0.0]["queries_with_items"] == 1.0
    assert table[0.05]["queries_with_items"] == 0.5 and table[0.05]["precision_of_kept_items"] == 1.0
    assert table[0.5]["queries_with_items"] == 0.0 and table[0.5]["precision_of_kept_items"] is None


def test_load_ignores_other_model(tmp_path):
    (tmp_path / "m1").mkdir()
    calibration.save(tmp_path / "m1", {"model_version": "other", "slope": 1.0, "intercept": 0.0})
    assert calibration.load(tmp_path, "m1") is None
    calibration.save(tmp_path / "m1", {"model_version": "m1", "slope": 2.0, "intercept": -1.0})
    assert calibration.load(tmp_path, "m1") == (2.0, -1.0)
    assert calibration.load(tmp_path, "missing") is None

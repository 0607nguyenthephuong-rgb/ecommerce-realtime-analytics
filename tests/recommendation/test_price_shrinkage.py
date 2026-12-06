"""Population shrinkage of user category price moments."""
import math

from recommendation.profile_math import shrink_price


def moment(prices, weight=1.0):
    xs = [math.log1p(p) for p in prices]
    sum_w = weight * len(xs)
    sum_wx = weight * sum(xs)
    sum_wx2 = weight * sum(x * x for x in xs)
    mean = sum_wx / sum_w
    return {"sum_w": sum_w, "sum_wx": sum_wx, "sum_wx2": sum_wx2, "support": len(xs),
            "mean": mean, "variance": max(sum_wx2 / sum_w - mean * mean, 0.0)}


def test_user_with_little_evidence_moves_toward_population():
    user = {"c": {"purchase": moment([100.0])}}
    population = {"c": {"purchase": moment([10.0] * 50 + [100.0])}}
    result = shrink_price(user, population, 5.0)["c"]["purchase"]
    assert math.log1p(10.0) < result["mean"] < math.log1p(100.0)
    assert result["support"] == 1
    assert result["variance"] >= 0


def test_lots_of_evidence_stays_close_to_user():
    user = {"c": {"purchase": moment([100.0] * 200)}}
    population = {"c": {"purchase": moment([10.0] * 500)}}
    result = shrink_price(user, population, 5.0)["c"]["purchase"]
    assert abs(result["mean"] - math.log1p(100.0)) < 0.2


def test_zero_prior_or_missing_population_keeps_user_values():
    user = {"c": {"browse": moment([20.0, 30.0])}}
    assert shrink_price(user, {}, 5.0)["c"]["browse"]["mean"] == user["c"]["browse"]["mean"]
    population = {"c": {"browse": moment([5.0])}}
    assert shrink_price(user, population, 0)["c"]["browse"]["mean"] == user["c"]["browse"]["mean"]


def test_shrinking_does_not_mutate_inputs():
    user = {"c": {"purchase": moment([100.0])}}
    before = dict(user["c"]["purchase"])
    shrink_price(user, {"c": {"purchase": moment([10.0])}}, 5.0)
    assert user["c"]["purchase"] == before

"""Candidate scoring rules shared by the training replay and online serving.

`retrieval_score` and the candidate set are model inputs, so the offline store
(stores/replay.py) and the PostgreSQL store (stores/postgres.py) must compute
them the same way. Both call the helpers below; change a rule here and both
sides move together (tests/recommendation/test_candidate_parity.py checks it).
"""
from collections import defaultdict

# Interaction weights for popularity and trending (match the Flink job,
# TrendingOperator input, and reco_bundle_trending in materialize.py).
EVENT_WEIGHTS = {"view": 1.0, "cart": 3.0, "purchase": 6.0, "remove_from_cart": 0.0}
POPULARITY_DAYS = 7          # calendar days behind the bundle trending / category lists
TREND_WINDOW_MINUTES = 60    # realtime trending window (TrendingOperator)
SEED_ITEMS = 20              # most recent session items used as co-visit seeds
PREFERRED_VALUES = 5         # categories / brands looked up per request
POOL_PER_VALUE = 100         # products kept per category / brand (materialize.py)


def covisit_scores(recent_items, neighbors_of):
    """Sum neighbour scores of the latest session items, newest item weighted most.

    `neighbors_of(seed)` yields (product_id, score) pairs; position 0 is the
    most recent item and a seed at position p contributes score / (1 + p).
    """
    scores = defaultdict(float)
    for position, seed in enumerate(reversed(list(recent_items)[-SEED_ITEMS:])):
        for item, score in neighbors_of(seed):
            scores[item] += score / (1 + position)
    return scores


def semantic_scores(recent_items, neighbors_of):
    """Recency-weighted mean cosine similarity across available session seeds."""
    seeds = list(recent_items)[-SEED_ITEMS:]
    denominator = sum(1.0 / (1 + position) for position in range(len(seeds))) or 1.0
    scores = covisit_scores(seeds, neighbors_of)
    return {item: score / denominator for item, score in scores.items()}


def preferred_values(context, kind):
    """Top categories/brands: the session's if it has any, else the long-term profile's."""
    preference = context.get("session", {}).get(f"{kind}_affinity") or \
        context.get("profile", {}).get(f"{kind}_affinity", {})
    return sorted(preference, key=lambda value: (-preference[value], value))[:PREFERRED_VALUES]


def ranked(scores, limit):
    """Positive scores, best first, ties by product id."""
    return [(item, float(score)) for item, score in
            sorted(scores.items(), key=lambda pair: (-pair[1], pair[0])) if score > 0][:limit]

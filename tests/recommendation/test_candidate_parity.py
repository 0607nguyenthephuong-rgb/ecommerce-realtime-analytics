"""The training replay store and the PostgreSQL store must score candidates alike."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from recommendation import candidate_policy as policy
from recommendation.contracts import Event
from recommendation.session_reference import sessionize
from recommendation.stores.postgres import PostgresStore
from recommendation.stores.replay import ReplayStore

BASE = datetime(2019, 10, 1, tzinfo=timezone.utc)
CONFIG = {"product": {"catalog_active_lookback_days": 90},
          "covisitation": {"context_items": 10, "half_life_days": 7, "history_days": 14,
                           "min_pair_sessions": 1, "neighbor_top_k": 50}}


def ev(name, minute, product, user, kind="view", category="c1", brand="b1"):
    return Event(name, BASE + timedelta(minutes=minute), kind, user, product,
                 category, brand, Decimal("5.00"))


class FakeCursor:
    """Answers the few queries PostgresStore.candidates issues, from a ReplayStore's data."""

    def __init__(self, store):
        self.store, self.rows = store, []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=None):
        sql = " ".join(sql.split())
        if "FROM reco_item_neighbors" in sql:
            seeds = set(params[1])
            self.rows = [(seed, item, score) for seed in seeds
                         for item, score, _ in self.store.neighbor_index.get(seed, ())]
        elif "reco_category_candidates" in sql or "reco_brand_candidates" in sql:
            key = "category_key" if "reco_category" in sql else "brand_key"
            wanted, limit = set(params[0]), params[2]
            best = {}
            pools = {}
            for item, product in self.store.products.items():
                if product.get(key) in wanted and self.store.weekly[item] > 0:
                    pools.setdefault(product[key], []).append((-self.store.weekly[item], item))
            for rows in pools.values():
                for negative, item in sorted(rows)[:policy.POOL_PER_VALUE]:   # what materialize stores
                    best[item] = max(best.get(item, 0), -negative)
            self.rows = sorted(best.items(), key=lambda row: (-row[1], row[0]))[:limit]
        elif "FROM reco_rt_trending" in sql:
            self.rows = []
        elif "FROM reco_bundle_trending" in sql:
            top = policy.ranked(self.store.weekly, 100)
            self.rows = [(item, score) for item, score in top][:params[1]]

    def fetchall(self):
        return self.rows


class FakeConnection:
    def __init__(self, store):
        self.store = store

    def cursor(self):
        return FakeCursor(self.store)


def build():
    events = []
    n = 0
    for user in range(1, 8):
        for step, product in enumerate([1, 2, 3, 4, 5][: 3 + user % 3]):
            n += 1
            events.append(ev(f"e{n}", user * 100 + step, product + user % 2, user,
                             "purchase" if step == 2 else ("cart" if step == 1 else "view"),
                             category=f"c{product % 3}", brand=f"b{product % 2}"))
    cutoff = BASE + timedelta(days=1)
    sessions = sessionize(events)
    replay = ReplayStore(events, sessions, cutoff, CONFIG)
    postgres = PostgresStore(FakeConnection(replay), "bundle", "index")
    return replay, postgres


def test_each_source_scores_the_same_in_both_stores():
    replay, postgres = build()
    context = {"recent_items": [1, 2, 3], "session": {"category_affinity": {"c1": 0.7, "c2": 0.3},
                                                        "brand_affinity": {"b1": 1.0}},
               "profile": {"repeat": {"2": {"count": 3}}}}
    for source in ("covisitation", "category", "brand", "repeat", "trending"):
        assert replay.candidates(source, context, 50) == postgres.candidates(source, context, 50), source


def test_covisitation_weights_the_newest_seed_most():
    scores = policy.covisit_scores([1, 2], lambda seed: {1: [(9, 1.0)], 2: [(9, 1.0), (8, 1.0)]}[seed])
    assert scores[9] == 1.0 + 0.5
    assert scores[8] == 1.0


def test_session_preference_wins_over_profile():
    context = {"session": {"category_affinity": {"s": 1.0}}, "profile": {"category_affinity": {"p": 1.0}}}
    assert policy.preferred_values(context, "category") == ["s"]
    assert policy.preferred_values({"profile": {"category_affinity": {"p": 1.0}}}, "category") == ["p"]


def test_replay_product_counters_match_the_bundle_windows():
    replay, _ = build()
    product = replay.product(1, {})
    assert {"views_1d", "views_7d", "views_30d", "carts_7d", "purchases_7d",
            "purchases_30d", "purchase_view_ratio", "age_days"} <= set(product)
    assert product["views_30d"] >= product["views_7d"] >= product["views_1d"]

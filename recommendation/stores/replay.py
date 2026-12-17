"""In-memory point-in-time store for bounded historical fixtures and evaluation.

Scores follow recommendation/candidate_policy.py and the product counters follow
the Spark bundle (calendar-day windows relative to the cutoff), so the features
seen in training match what the API reads from PostgreSQL.
"""
from collections import Counter, defaultdict
from datetime import timedelta

from .. import candidate_policy as policy
from ..covisitation import neighbors, pair_daily
from ..time_utils import calendar_window_start


def build_neighbor_index(sessions, cutoff, config):
    """Item neighbours from sessions finished before `cutoff` (what the serving index holds)."""
    settings = config["covisitation"]
    return neighbors(pair_daily(sessions, settings["context_items"], settings["half_life_days"]),
                     cutoff, settings["history_days"], settings["half_life_days"],
                     settings["min_pair_sessions"], settings["neighbor_top_k"])


class ReplayStore:
    def __init__(self, events=(), sessions=(), cutoff=None, config=None, neighbor_index=None, semantic_index=None):
        self.events = [e for e in events if e.event_time < cutoff]
        self.sessions = [s for s in sessions if s.last_time < cutoff]
        self.cutoff = cutoff
        self.config = config
        self.products = {}
        self.by_product = defaultdict(list)
        for event in sorted(self.events, key=lambda e: e.key):
            self.by_product[event.product_id].append(event)
            self.products[event.product_id] = {
                "category_key": event.category_key, "brand_key": event.brand_key,
                "price": event.observed_unit_price,
                "first_seen": self.products.get(event.product_id, {}).get("first_seen", event.event_time),
                "last_seen": event.event_time,
            }
        weekly_start = calendar_window_start(cutoff, policy.POPULARITY_DAYS)
        trend_start = cutoff.replace(second=0, microsecond=0) - timedelta(minutes=policy.TREND_WINDOW_MINUTES - 1)
        self.weekly = Counter()
        self.trend = Counter()
        for event in self.events:
            weight = policy.EVENT_WEIGHTS[event.event_type]
            if event.event_time.date() >= weekly_start:
                self.weekly[event.product_id] += weight
            if event.event_time >= trend_start:
                self.trend[event.product_id] += weight
        # A prebuilt index lets a replay share one index across the queries of a day,
        # the way serving reuses the index published with the last bundle.
        self.neighbor_index = neighbor_index if neighbor_index is not None else \
            build_neighbor_index(self.sessions, cutoff, config)
        self.semantic_index = semantic_index or {}
        self._semantic_scores = {}

    def active_products(self, context, candidate_ids=None):
        start = calendar_window_start(self.cutoff, self.config["product"]["catalog_active_lookback_days"])
        return {item for item, row in self.products.items() if row["last_seen"].date() >= start and (candidate_ids is None or item in candidate_ids)}

    def _trending(self, limit):
        # Same rule as serving: the realtime window, else the 7-day bundle list.
        source = self.trend if any(score > 0 for score in self.trend.values()) else self.weekly
        return policy.ranked(source, limit)

    def candidates(self, source, context, limit):
        if source == "covisitation":
            scores = policy.covisit_scores(
                context.get("recent_items", ()),
                lambda seed: [(item, score) for item, score, _ in self.neighbor_index.get(seed, ())])
            return policy.ranked(scores, limit)
        if source in ("category", "brand"):
            key = "category_key" if source == "category" else "brand_key"
            wanted = set(policy.preferred_values(context, source))
            if not wanted:
                return []
            pools = defaultdict(list)
            for item, product in self.products.items():
                if product.get(key) in wanted and self.weekly[item] > 0:
                    pools[product[key]].append((-self.weekly[item], item))
            scores = {}
            for rows in pools.values():
                for negative, item in sorted(rows)[:policy.POOL_PER_VALUE]:
                    scores[item] = max(scores.get(item, 0.0), -negative)
            return policy.ranked(scores, limit)
        if source == "repeat":
            repeated = context.get("profile", {}).get("repeat", {})
            return sorted(((int(item), float(row["count"])) for item, row in repeated.items()),
                          key=lambda row: (-row[1], row[0]))[:limit]
        if source == "semantic":
            self._semantic_scores = policy.semantic_scores(
                context.get("recent_items", ()), lambda seed: self.semantic_index.get(seed, ()))
            return policy.ranked(self._semantic_scores, limit)
        if source == "trending":
            return self._trending(limit)
        raise ValueError(f"unknown source: {source}")

    def fallback_products(self, context, limit):
        return [item for item, _ in self._trending(limit)]

    def product(self, product_id, context):
        base = self.products.get(product_id)
        if base is None:
            return {}
        today = self.cutoff.date()
        counts = defaultdict(lambda: defaultdict(int))
        for event in self.by_product[product_id]:
            age = (today - event.event_time.date()).days
            for days in (1, 7, 30):
                if 0 <= age < days:
                    counts[days][event.event_type] += 1
        views_7d = counts[7]["view"]
        first = base["first_seen"]
        return {**base,
                "views_1d": counts[1]["view"], "views_7d": views_7d, "views_30d": counts[30]["view"],
                "carts_7d": counts[7]["cart"], "purchases_7d": counts[7]["purchase"],
                "purchases_30d": counts[30]["purchase"],
                "purchase_view_ratio": counts[7]["purchase"] / max(views_7d, 1),
                "age_days": max((self.cutoff - first).total_seconds() / 86400, 0)}

    def semantic_similarity(self, product_id, context):
        return self._semantic_scores.get(product_id, 0.0)

"""In-memory point-in-time store for bounded historical fixtures and evaluation."""
from collections import Counter, defaultdict

from ..covisitation import neighbors, pair_daily
from ..time_utils import calendar_window_start


class ReplayStore:
    def __init__(self, events=(), sessions=(), cutoff=None, config=None):
        self.events = [e for e in events if e.event_time < cutoff]
        self.sessions = [s for s in sessions if s.last_time < cutoff]
        self.cutoff = cutoff
        self.config = config
        self.products = {}
        self.popularity = Counter()
        for event in sorted(self.events, key=lambda e: e.key):
            self.products[event.product_id] = {
                "category_key": event.category_key, "brand_key": event.brand_key,
                "price": event.observed_unit_price, "first_seen": self.products.get(event.product_id, {}).get("first_seen", event.event_time),
                "last_seen": event.event_time,
            }
            self.popularity[event.product_id] += {"view": 1, "cart": 3, "purchase": 6, "remove_from_cart": 0}[event.event_type]
        self.neighbor_index = neighbors(pair_daily(self.sessions, config["covisitation"]["context_items"], config["covisitation"]["half_life_days"]),
                                        cutoff, config["covisitation"]["history_days"], config["covisitation"]["half_life_days"],
                                        config["covisitation"]["min_pair_sessions"], config["covisitation"]["neighbor_top_k"])

    def active_products(self, context, candidate_ids=None):
        start = calendar_window_start(self.cutoff, self.config["product"]["catalog_active_lookback_days"])
        return {item for item, row in self.products.items() if row["last_seen"].date() >= start and (candidate_ids is None or item in candidate_ids)}

    def candidates(self, source, context, limit):
        scores = defaultdict(float)
        if source == "covisitation":
            for position, seed in enumerate(context.get("recent_items", ())[-20:][::-1]):
                for item, score, _ in self.neighbor_index.get(seed, ()):
                    scores[item] += score / (1 + position)
        elif source in ("category", "brand"):
            key = "category_key" if source == "category" else "brand_key"
            preference = context.get("session", {}).get(f"{source}_affinity", {})
            preference = {**context.get("profile", {}).get(f"{source}_affinity", {}), **preference}
            for item, product in self.products.items():
                scores[item] = preference.get(product.get(key), 0) * self.popularity[item]
        elif source == "repeat":
            for item, row in context.get("profile", {}).get("repeat", {}).items():
                scores[item] = row["count"]
        elif source == "trending":
            scores.update(self.popularity)
        return [(item, score) for item, score in sorted(scores.items(), key=lambda kv: (-kv[1], kv[0])) if score > 0][:limit]

    def fallback_products(self, context, limit):
        return [item for item, _ in self.popularity.most_common(limit)]

    def product(self, product_id, context):
        return self.products.get(product_id, {})

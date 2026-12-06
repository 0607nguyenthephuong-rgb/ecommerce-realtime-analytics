import unittest
import math
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from recommendation.contracts import Event, Query
from recommendation.covisitation import apply_pair_correction, pair_daily
from recommendation.evaluate import ranking_metrics
from recommendation.labels import label_queries, temporal_split
from recommendation.profile_math import affinity_at, daily_masses, eligibility, repeat_profile
from recommendation.retrieval import generate_candidates
from recommendation.session_reference import sessionize


BASE = datetime(2019, 10, 1, tzinfo=timezone.utc)


def event(name, minute, product=1, kind="view", user=1, category="c", brand="b"):
    return Event(name, BASE + timedelta(minutes=minute), kind, user, product,
                 category, brand, Decimal("9.90"))


class ReferenceTests(unittest.TestCase):
    def test_gap_duplicate_and_bridge(self):
        rows = [event("a", 0), event("b", 30), event("c", 60.01)]
        self.assertEqual([len(s.events) for s in sessionize(rows + rows[:1])], [2, 1])
        self.assertEqual([len(s.events) for s in sessionize(rows + [event("bridge", 45)])], [4])

    def test_session_normalization_decay(self):
        rows = [event(f"v{i}", i, 1) for i in range(10)] + [event("cart", 11, 2, "cart", category="d")]
        session = sessionize(rows)[0]
        q = session.preference("category_key")
        self.assertAlmostEqual(sum(q.values()), 1)
        self.assertAlmostEqual(q["c"], 0.25)
        bucket = daily_masses([session], "category_key", 14)
        at_one = affinity_at(bucket, BASE + timedelta(hours=1), 60, 14)
        at_two = affinity_at(bucket, BASE + timedelta(days=1), 60, 14)
        self.assertAlmostEqual(at_one["raw"]["c"], at_two["raw"]["c"])
        self.assertLess(at_two["confidence"], at_one["confidence"])

    def test_cart_order_and_repeat(self):
        rows = [event("cart", 0, kind="cart"), event("view", 1), event("buy", 2, kind="purchase"),
                event("buy2", 40, kind="purchase")]
        sessions = sessionize(rows)
        self.assertEqual(sessions[0].current_cart, set())
        self.assertEqual(repeat_profile(sessions, BASE + timedelta(hours=2), 60)[1]["repeat_count"], 1)

    def test_pair_absolute_retry(self):
        old = sessionize([event("a", 0, 1), event("b", 1, 2)])
        new = sessionize([event("a", 0, 1), event("b", 1, 3)])
        base = pair_daily(old)
        expected = pair_daily(new)
        self.assertEqual(apply_pair_correction(base, old, new), expected)
        self.assertEqual(apply_pair_correction(base, old, new), expected)

    def test_labels_censoring_and_metrics(self):
        query = Query("q", 1, BASE, "s", "v", (1, 2))
        purchase = event("buy", 60, 2, "purchase")
        immature = label_queries([query], [purchase], BASE + timedelta(hours=1))[0]
        self.assertTrue(immature["censored"])
        mature = label_queries([query], [purchase], BASE + timedelta(hours=25))[0]
        self.assertEqual(mature["labels"], {1: 0, 2: 2})
        cart_only = label_queries([query], [event("add", 60, 1, "cart"), purchase],
                                  BASE + timedelta(hours=25))[0]
        self.assertEqual(cart_only["labels"], {1: 1, 2: 2})
        self.assertEqual(cart_only["future_positive_ids"], [2])
        score = ranking_metrics([1], {2}, 20)
        self.assertEqual(score["recall"], 0)
        self.assertEqual(score["ndcg"], 0)

    def test_retrieval_excludes_current_purchase_and_future_catalog(self):
        from recommendation.stores.replay import ReplayStore
        config = {"product": {"catalog_active_lookback_days": 90},
                  "covisitation": {"context_items": 10, "half_life_days": 7,
                                   "history_days": 14, "min_pair_sessions": 1, "neighbor_top_k": 50}}
        policy = dict(limit=20, covisitation_budget=10, category_budget=10,
                      brand_budget=10, repeat_budget=10, trending_budget=10,
                      reserved_per_nonempty_source=2, exclude_purchased_in_current_session=True)
        cutoff = BASE + timedelta(hours=1)
        store = ReplayStore([event("a", 0, 1), event("b", 0, 2), event("future", 120, 3)], [], cutoff, config)
        context = {"cutoff": cutoff, "purchased_in_session": {1}, "session": {}}
        self.assertEqual([c.product_id for c in generate_candidates(context, store, policy)], [2])

    def test_future_event_cannot_change_prior_query_content(self):
        from recommendation.config import load_config
        from recommendation.replay import replay
        config = load_config()
        observed_until = BASE + timedelta(hours=3)
        history = [event("a", 0, 1), event("b", 40, 2), event("c", 80, 1)]
        baseline = replay(history, config, observed_until)
        with_future = replay(history + [event("future", 120, 3, category="new")],
                             config, observed_until)
        self.assertEqual(len(baseline), 3)
        for before, after in zip(baseline, with_future):
            self.assertEqual(before["query"], after["query"])
            self.assertEqual(before["candidates"], after["candidates"])
            for old_vector, new_vector in zip(before["features"], after["features"]):
                self.assertTrue(all(a == b or (math.isnan(a) and math.isnan(b))
                                    for a, b in zip(old_vector, new_vector)))


if __name__ == "__main__":
    unittest.main()

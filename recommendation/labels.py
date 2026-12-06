"""Mature graded future labels with explicit censoring.

A candidate's grade within the horizon is 2 when the user buys it, 1 when the
user only adds it to the cart, else 0. Purchases stay the success measure:
`future_positive_ids` (used for Recall/NDCG) lists purchases only.
"""
from datetime import timedelta

CART_GRADE = 1
PURCHASE_GRADE = 2


def label_queries(queries, events, observed_until, horizon_hours=24):
    purchases = {}
    carts = {}
    for event in events:
        if event.event_type == "purchase":
            purchases.setdefault(event.user_id, []).append(event)
        elif event.event_type == "cart":
            carts.setdefault(event.user_id, []).append(event)
    result = []
    horizon = timedelta(hours=horizon_hours)
    for query in queries:
        end = query.cutoff + horizon
        censored = end > observed_until
        future = {event.product_id for event in purchases.get(query.user_id, ())
                  if query.cutoff < event.event_time <= end}
        carted = {event.product_id for event in carts.get(query.user_id, ())
                  if query.cutoff < event.event_time <= end} - future
        result.append({"query_id": query.query_id, "horizon_end": end.isoformat(),
                       "censored": censored, "future_positive_ids": sorted(future),
                       "labels": None if censored else {
                           item: PURCHASE_GRADE if item in future else CART_GRADE if item in carted else 0
                           for item in query.candidate_ids}})
    return result


def temporal_split(rows, validation_start, test_start, observed_until, horizon_hours=24):
    horizon = timedelta(hours=horizon_hours)
    result = {"train": [], "validation": [], "test": [], "purged": [], "censored": []}
    for row in rows:
        cutoff = row["cutoff"]
        end = cutoff + horizon
        if end > observed_until:
            result["censored"].append(row)
        elif cutoff < validation_start:
            result["train" if end <= validation_start else "purged"].append(row)
        elif cutoff < test_start:
            result["validation" if end <= test_start else "purged"].append(row)
        else:
            result["test"].append(row)
    return result

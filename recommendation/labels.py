"""Mature future-purchase labels with explicit censoring."""
from datetime import timedelta


def label_queries(queries, events, observed_until, horizon_hours=24):
    purchases = {}
    for event in events:
        if event.event_type == "purchase":
            purchases.setdefault(event.user_id, []).append(event)
    result = []
    horizon = timedelta(hours=horizon_hours)
    for query in queries:
        end = query.cutoff + horizon
        censored = end > observed_until
        future = {event.product_id for event in purchases.get(query.user_id, ())
                  if query.cutoff < event.event_time <= end}
        result.append({"query_id": query.query_id, "horizon_end": end.isoformat(),
                       "censored": censored, "future_positive_ids": sorted(future),
                       "labels": None if censored else {item: int(item in future) for item in query.candidate_ids}})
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

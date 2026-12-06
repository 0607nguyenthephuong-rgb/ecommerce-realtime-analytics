"""End-to-end retrieval and ranking metrics with full-positive denominators."""
import math


def ranking_metrics(ranked_items, future_positive_ids, k=20):
    positives = set(future_positive_ids)
    if not positives:
        return {"has_positive": False, "recall": None, "ndcg": None}
    hits = [int(item in positives) for item in ranked_items[:k]]
    dcg = sum(hit / math.log2(position + 2) for position, hit in enumerate(hits))
    ideal = sum(1 / math.log2(position + 2) for position in range(min(len(positives), k)))
    return {"has_positive": True,
            "recall": sum(hits) / len(positives),
            "ndcg": dcg / ideal if ideal else 0.0}


def candidate_recall(candidate_ids, future_positive_ids):
    """Share of the future purchases that the retrieval step put in the candidate set.

    Ranking can never recover a product that was not retrieved, so this is the
    ceiling for Recall@k.
    """
    positives = set(future_positive_ids)
    if not positives:
        return None
    return len(positives & set(candidate_ids)) / len(positives)


def mean_candidate_recall(rows):
    values = [candidate_recall(row["candidate_ids"], row["future_positive_ids"]) for row in rows]
    values = [value for value in values if value is not None]
    return sum(values) / len(values) if values else None


def evaluate_queries(queries, k=20):
    rows = [ranking_metrics(row["ranked_items"], row["future_positive_ids"], k)
            for row in queries if not row.get("censored")]
    positive = [row for row in rows if row["has_positive"]]
    return {"queries": len(rows), "positive_queries": len(positive),
            "no_positive_queries": len(rows) - len(positive),
            f"recall@{k}": sum(row["recall"] for row in positive)/len(positive) if positive else None,
            f"ndcg@{k}": sum(row["ndcg"] for row in positive)/len(positive) if positive else None}

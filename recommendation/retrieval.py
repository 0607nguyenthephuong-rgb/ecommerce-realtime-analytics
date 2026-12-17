"""Single candidate policy used by offline replay and online serving adapters."""
from collections import defaultdict

from .contracts import Candidate


SOURCES = ("covisitation", "category", "brand", "repeat", "trending", "semantic")


def generate_candidates(context, stores, policy):
    """Stores returns ranked (product_id, source_score) rows for each source."""
    sources = SOURCES if policy.get("semantic_enabled", False) else SOURCES[:-1]
    budgets = {name: int(policy[f"{name}_budget"]) for name in sources}
    limit = int(policy["limit"])
    excluded = set(context.get("purchased_in_session", ())) if policy.get("exclude_purchased_in_current_session", True) else set()
    if policy.get("exclude_current_cart", False):
        excluded.update(context.get("current_cart", ()))
    raw = {}
    for name in sources:
        rows = stores.candidates(name, context, budgets[name])
        raw[name] = rows
    fallback = stores.fallback_products(context, limit)
    active = stores.active_products(context, {item for rows in raw.values() for item, _ in rows} | set(fallback))
    for name in sources:
        rows = raw[name]
        seen = set()
        kept = []
        for item, score in rows:
            if item not in seen and item in active and item not in excluded:
                kept.append((item, float(score)))
                seen.add(item)
            if len(kept) == budgets[name]:
                break
        raw[name] = kept
    merged = {}
    for name, rows in raw.items():
        for rank, (item, _) in enumerate(rows, 1):
            candidate = merged.setdefault(item, Candidate(item))
            candidate.sources.add(name)
            candidate.source_ranks[name] = rank
            candidate.score += 1.0 / (60 + rank)
    ordered = {name: [item for item, _ in raw[name]] for name in sources}
    selected = []
    selected_ids = set()
    reserve = int(policy.get("reserved_per_nonempty_source", 10))
    for round_index in range(reserve):
        for name in sources:
            if len(selected) >= limit:
                break
            if round_index < len(ordered[name]):
                item = ordered[name][round_index]
                if item not in selected_ids:
                    selected.append(merged[item])
                    selected_ids.add(item)
    for item, candidate in sorted(merged.items(), key=lambda entry: (-entry[1].score, entry[0])):
        if len(selected) >= limit:
            break
        if item not in selected_ids:
            selected.append(candidate)
            selected_ids.add(item)
    if len(selected) < limit:
        for item in fallback:
            if len(selected) >= limit:
                break
            if item in active and item not in excluded and item not in selected_ids:
                selected.append(Candidate(item, sources={"fallback"}))
                selected_ids.add(item)
    return selected

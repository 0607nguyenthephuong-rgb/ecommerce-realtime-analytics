"""Exact session contribution and decayed co-visitation neighbor index."""
import math
from collections import defaultdict

from .time_utils import calendar_window_start, decay


def session_pairs(session, context_items=10):
    items = session.positive_items_in_order()
    weights = session.item_weights
    denominator = max(len(items), 1)
    result = {}
    for position, source in enumerate(items):
        result[(source, source)] = (weights[source] / denominator, 1)
        for target in items[position + 1:position + 1 + context_items]:
            contribution = min(weights[source], weights[target]) / denominator
            result[(source, target)] = (contribution, 1)
            result[(target, source)] = (contribution, 1)
    return result


def pair_daily(sessions, context_items=10, half_life_days=7):
    result = defaultdict(lambda: [0.0, 0])
    for session in sessions:
        day = session.last_time.date()
        for (source, target), (mass, support) in session_pairs(session, context_items).items():
            key = (day, source, target)
            result[key][0] += mass / decay((session.last_time - session.last_time.replace(hour=0, minute=0, second=0, microsecond=0)).total_seconds(), half_life_days)
            result[key][1] += support
    return dict(result)


def apply_pair_correction(base, old_sessions, new_sessions, context_items=10, half_life_days=7):
    """Absolute replacement from pinned base; retries must reuse that base."""
    old = pair_daily(old_sessions, context_items, half_life_days)
    new = pair_daily(new_sessions, context_items, half_life_days)
    result = {key: value[:] for key, value in base.items()}
    for key in old.keys() | new.keys():
        old_mass, old_support = old.get(key, (0.0, 0))
        new_mass, new_support = new.get(key, (0.0, 0))
        base_mass, base_support = base.get(key, (0.0, 0))
        value = [base_mass + new_mass - old_mass, base_support + new_support - old_support]
        if value[1] < 0 or value[0] < -1e-8:
            raise ValueError(f"negative pair contribution at {key}")
        if value[1] == 0:
            result.pop(key, None)
        else:
            result[key] = [max(value[0], 0.0), value[1]]
    return result


def neighbors(daily, cutoff, history_days=14, half_life_days=7, min_support=2, top_k=50):
    start = calendar_window_start(cutoff, history_days)
    mass = defaultdict(float)
    support = defaultdict(int)
    for (day, source, target), (value, count) in daily.items():
        if start <= day <= cutoff.date():
            midnight = cutoff.replace(hour=0, minute=0, second=0, microsecond=0)
            seconds = (cutoff - midnight).total_seconds() + (cutoff.date() - day).days * 86400
            key = (source, target)
            mass[key] += value * decay(seconds, half_life_days)
            support[key] += count
    results = defaultdict(list)
    for (source, target), value in mass.items():
        if source == target or support[(source, target)] < min_support:
            continue
        score = value / math.sqrt(max(mass.get((source, source), 0), 1e-12) * max(mass.get((target, target), 0), 1e-12))
        results[source].append((target, score, support[(source, target)]))
    return {source: sorted(rows, key=lambda row: (-row[1], row[0]))[:top_k] for source, rows in results.items()}

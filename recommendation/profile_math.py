"""Eligibility, exact daily decay, price channels and repeat purchases."""
import math
from collections import defaultdict
from datetime import datetime, time, timezone

from .session_reference import sessionize
from .time_utils import calendar_window_start, decay


def eligibility(sessions, cutoff, config):
    settings = config["eligibility"]
    start = calendar_window_start(cutoff, settings["history_days"])
    recent = calendar_window_start(cutoff, settings["recent_activity_days"])
    completed = [s for s in sessions if s.last_time < cutoff and s.last_time.date() >= start]
    active_days = {day for s in completed for day in s.active_dates if day >= start}
    interactions = sum(len(s.item_weights) for s in completed)
    return {
        "eligible": len(completed) >= settings["min_completed_sessions"]
        and len(active_days) >= settings["min_active_days"]
        and interactions >= settings["min_session_item_interactions"]
        and any(day >= recent for day in active_days),
        "completed_sessions": len(completed),
        "active_days": len(active_days),
        "session_item_interactions": interactions,
    }


def daily_masses(sessions, attribute, half_life_days):
    """Store statistics at UTC midnight; query-time multiplication is exact."""
    result = defaultdict(lambda: {"mass": defaultdict(float), "evidence": 0.0, "evidence_sq": 0.0})
    lam = math.log(2) / (half_life_days * 86400)
    for session in sessions:
        day = session.last_time.date()
        midnight = datetime.combine(day, time.min, timezone.utc)
        factor = math.exp(lam * (session.last_time - midnight).total_seconds())
        bucket = result[day]
        bucket["evidence"] += factor
        bucket["evidence_sq"] += factor * factor
        for key, q in session.preference(attribute).items():
            bucket["mass"][key] += factor * q
    return result


def affinity_at(buckets, cutoff, history_days, half_life_days, prior=5.0, population=None):
    start = calendar_window_start(cutoff, history_days)
    masses = defaultdict(float)
    evidence = squared = 0.0
    for day, bucket in buckets.items():
        if not start <= day <= cutoff.date():
            continue
        midnight = datetime.combine(day, time.min, timezone.utc)
        factor = decay((cutoff - midnight).total_seconds(), half_life_days)
        evidence += bucket["evidence"] * factor
        squared += bucket["evidence_sq"] * factor * factor
        for key, amount in bucket["mass"].items():
            masses[key] += amount * factor
    total = sum(masses.values())
    raw = {key: amount / total for key, amount in masses.items()} if total else {}
    confidence = evidence / (evidence + prior) if evidence else 0.0
    population = population or {}
    shrunk = {key: confidence * raw.get(key, 0) + (1 - confidence) * population.get(key, 0)
              for key in raw.keys() | population.keys()}
    return {"raw": raw, "shrunk": shrunk, "evidence": evidence,
            "confidence": confidence, "ess": evidence * evidence / squared if squared else 0.0}


def price_channels(sessions, cutoff, history_days, half_life_days):
    """Separate log-price purchase and browse moments by category."""
    start = calendar_window_start(cutoff, history_days)
    result = defaultdict(lambda: defaultdict(lambda: {"sum_w": 0.0, "sum_wx": 0.0, "sum_wx2": 0.0, "support": 0}))
    for session in sessions:
        if not (start <= session.last_time.date() <= cutoff.date() and session.last_time < cutoff):
            continue
        factor = decay((cutoff - session.last_time).total_seconds(), half_life_days)
        observations = {"purchase": {}, "browse": {}}
        for event in session.events:
            if event.category_key is None or event.observed_unit_price is None:
                continue
            if event.event_type in ("view", "cart"):
                observations["browse"][event.product_id] = event
            elif event.event_type == "purchase":
                observations["purchase"][event.product_id] = event
                observations["browse"][event.product_id] = event
        for channel, items in observations.items():
            if not items:
                continue
            weight = factor / len(items)
            for event in items.values():
                x = math.log1p(float(event.observed_unit_price))
                moment = result[event.category_key][channel]
                moment["sum_w"] += weight
                moment["sum_wx"] += weight * x
                moment["sum_wx2"] += weight * x * x
                moment["support"] += 1
    for channels in result.values():
        for moment in channels.values():
            moment["mean"] = moment["sum_wx"] / moment["sum_w"]
            moment["variance"] = max(moment["sum_wx2"] / moment["sum_w"] - moment["mean"] ** 2, 0)
    return result


def shrink_price(user_channels, population, prior):
    """Pull each user's category price moments toward the population's.

    `user_channels` and `population` are price_channels() results (population is
    computed over all users' sessions). With sum_w as the amount of evidence:
    shrunk = (user_sum + prior * population_mean) / (sum_w + prior), applied to
    the first and second moments; a category without population data is kept.
    """
    result = {}
    for category, channels in user_channels.items():
        result[category] = {}
        for channel, moment in channels.items():
            pop = population.get(category, {}).get(channel)
            if not pop or pop["sum_w"] <= 0 or prior <= 0:
                result[category][channel] = dict(moment)
                continue
            total = moment["sum_w"] + prior
            mean = (moment["sum_wx"] + prior * pop["sum_wx"] / pop["sum_w"]) / total
            second = (moment["sum_wx2"] + prior * pop["sum_wx2"] / pop["sum_w"]) / total
            result[category][channel] = {**moment, "mean": mean,
                                         "variance": max(second - mean * mean, 0.0)}
    return result


def repeat_profile(sessions, cutoff, history_days):
    start = calendar_window_start(cutoff, history_days)
    purchases = defaultdict(dict)
    for session in sessions:
        if start <= session.last_time.date() <= cutoff.date() and session.last_time < cutoff:
            for event in session.purchases:
                purchases[event.product_id][event.event_id] = event
    result = {}
    for product_id, by_id in purchases.items():
        events = sorted(by_id.values(), key=lambda event: event.key)
        intervals = [(b.event_time - a.event_time).total_seconds() for a, b in zip(events, events[1:])]
        result[product_id] = {"count": len(events), "repeat_count": max(len(events)-1, 0),
                              "last_purchase": events[-1].event_time,
                              "mean_interval_seconds": sum(intervals)/len(intervals) if intervals else None,
                              "interval_support": len(intervals)}
    return result

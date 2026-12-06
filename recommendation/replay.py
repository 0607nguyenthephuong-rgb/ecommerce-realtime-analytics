"""Point-in-time bounded-fixture replay; no future event enters retrieval state."""
from collections import defaultdict
from datetime import timedelta

from .contracts import Query
from .features import build_features
from .profile_math import (affinity_at, daily_masses, eligibility, price_channels,
                           repeat_profile, shrink_price)
from .retrieval import generate_candidates
from .session_reference import sessionize, event_counts
from .stores.replay import ReplayStore
from .time_utils import stable_key


def replay(events, config, observed_until):
    """Reference replay for deterministic fixtures and regression oracles.

    Production volume must use the Spark batch path; this intentionally fails
    rather than collecting unbounded history into a local Python process.
    """
    events = sorted({event.event_id: event for event in events}.values(), key=lambda event: event.key)
    if len(events) > 100_000:
        raise ValueError("reference replay limited to 100k events; use batch runner")
    seen = []
    seen_by_user = defaultdict(list)
    results = []
    query_positions = set(config["training"]["query_positive_event_positions"])
    for event in events:
        if event.event_time > observed_until:
            break
        prior = seen_by_user[event.user_id]
        prior.append(event)
        seen.append(event)
        sessions = sessionize(prior, config["session"]["gap_minutes"])
        current = sessions[-1]
        positives = [e for e in current.events if e.event_type in ("view", "cart", "purchase")]
        if event.event_type == "purchase" or len(positives) not in query_positions or event != positives[-1]:
            continue
        if sum(row["query"].session_key == current.key for row in results) >= config["training"]["max_queries_per_session"]:
            continue
        # Completed sessions must be closed before the cutoff; the current
        # session is only available as a prefix, never as its final summary.
        gap = timedelta(minutes=config["session"]["gap_minutes"] + config["session"]["allowed_lateness_minutes"])
        final = [s for s in sessions[:-1] if s.last_time + gap < event.event_time]
        everyone = [s for user in seen_by_user.values() for s in sessionize(user)
                    if s.last_time + gap < event.event_time]
        gate = eligibility(final, event.event_time, config)
        profile = {**gate} if gate["eligible"] else {}
        if profile:
            settings = config["profile"]
            for attribute, name in (("category_key", "category"), ("brand_key", "brand")):
                stats = affinity_at(daily_masses(final, attribute, settings["half_life_days"]), event.event_time,
                                    settings["history_days"], settings["half_life_days"], settings["confidence_prior_sessions"])
                profile[f"{name}_affinity"] = stats["raw"]
                profile[f"{name}_shrunk"] = stats["shrunk"]
                profile["evidence"] = stats["evidence"]
                profile["confidence"] = stats["confidence"]
            own = price_channels(final, event.event_time, settings["history_days"], settings["half_life_days"])
            population = price_channels(everyone, event.event_time, settings["history_days"], settings["half_life_days"])
            profile["price"] = shrink_price(own, population, settings["price_prior_strength"])
            profile["repeat"] = repeat_profile(final, event.event_time, settings["history_days"])
        counts = event_counts(current)
        session = {"positive_count": len(positives), "view_count": counts["view"],
                   "cart_count": counts["cart"], "purchase_count": counts["purchase"],
                   "remove_count": counts["remove_from_cart"], "unique_items": len(current.item_weights),
                   "unique_categories": len(current.preference("category_key")),
                   "unique_brands": len(current.preference("brand_key")),
                   "duration_seconds": (event.event_time-current.events[0].event_time).total_seconds(),
                   "last_age_seconds": 0.0, "category_affinity": current.preference("category_key"),
                   "brand_affinity": current.preference("brand_key")}
        context = {"cutoff": event.event_time, "profile": profile, "session": session,
                   "current_cart": current.current_cart, "recent_items": current.positive_items_in_order(),
                   "purchased_in_session": {e.product_id for e in current.purchases}}
        # Store sees only events strictly earlier than cutoff. The triggering
        # event may contribute to the current session context above.
        store = ReplayStore(seen, everyone, event.event_time, config)
        candidates = generate_candidates(context, store, config["candidates"])
        query = Query(stable_key("query-v1", event.user_id, event.event_id), event.user_id,
                      event.event_time, current.key, event.event_id,
                      tuple(candidate.product_id for candidate in candidates))
        results.append({"query": query, "candidates": candidates,
                        "features": build_features(context, candidates, store)})
        if len(results) > config.get("resources", {}).get("reference_query_cap", 5_000):
            raise MemoryError("bounded reference replay query cap reached; use distributed historical replay")
    return results

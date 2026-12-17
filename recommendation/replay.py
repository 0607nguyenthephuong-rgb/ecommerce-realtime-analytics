"""Point-in-time bounded-fixture replay; no future event enters retrieval state."""
import os
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from .contracts import Query
from .features import build_features
from .profile_math import (affinity_at, daily_masses, eligibility, price_channels,
                           repeat_profile, shrink_price)
from .retrieval import generate_candidates
from .session_reference import sessionize, event_counts
from .stores.replay import ReplayStore, build_neighbor_index
from .time_utils import stable_key


def _semantic_snapshot(path):
    import json
    result = {}
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            row = json.loads(line)
            result.setdefault(int(row["source_item"]), []).append(
                (int(row["target_item"]), float(row["similarity"])))
    return result


def _say(text):
    print(text, file=sys.stderr, flush=True)


def _trigger_events(events, config, observed_until):
    """Events that start a training query, with the per-session cap applied.

    Cheap pass: only the user's own sessions are needed, no store is built.
    """
    positions = set(config["training"]["query_positive_event_positions"])
    per_session = config["training"]["max_queries_per_session"]
    seen_by_user = defaultdict(list)
    taken = defaultdict(int)
    triggers = []
    for event in events:
        if event.event_time > observed_until:
            break
        prior = seen_by_user[event.user_id]
        prior.append(event)
        current = sessionize(prior, config["session"]["gap_minutes"])[-1]
        positives = [e for e in current.events if e.event_type in ("view", "cart", "purchase")]
        if event.event_type == "purchase" or len(positives) not in positions or event != positives[-1]:
            continue
        if taken[current.key] >= per_session:
            continue
        taken[current.key] += 1
        triggers.append(event)
    return triggers


def _sample(triggers, cap):
    """At most `cap` triggers, chosen by a stable hash so the choice spans the whole period."""
    if len(triggers) <= cap:
        return triggers
    ranked = sorted(triggers, key=lambda event: stable_key("replay-sample-v1", event.event_id))
    return sorted(ranked[:cap], key=lambda event: event.key)


def iter_replay(events, config, observed_until, window=None, progress=True):
    """Yield one result per sampled training query, in event-time order.

    `window` is an optional (start, end) range of query cut-offs. When more
    queries qualify than `resources.reference_query_cap`, a stable hash sample
    is replayed instead of failing, so the whole range stays represented.
    Results are yielded one by one so a caller can write them out without
    holding every feature vector in memory.
    """
    events = sorted({event.event_id: event for event in events}.values(), key=lambda event: event.key)
    semantic_index = {}
    if config["candidates"].get("semantic_enabled", False):
        snapshot = os.environ.get("RECO_SEMANTIC_SNAPSHOT")
        if not snapshot:
            raise ValueError("RECO_SEMANTIC_SNAPSHOT is required for semantic training replay")
        semantic_index = _semantic_snapshot(snapshot)
    if len(events) > 100_000:
        raise ValueError("reference replay limited to 100k events; use batch runner")
    cap = int(os.environ.get("RECO_REPLAY_QUERIES") or
              config.get("resources", {}).get("reference_query_cap", 5_000))
    triggers = _trigger_events(events, config, observed_until)
    if window is not None:
        triggers = [event for event in triggers if window[0] <= event.event_time < window[1]]
    chosen = _sample(triggers, cap)
    wanted = {event.event_id for event in chosen}
    if progress:
        note = "" if len(chosen) == len(triggers) else f" (sampled from {len(triggers):,} possible)"
        _say(f"[replay] {len(events):,} events, {len(chosen):,} queries to build{note}")

    gap = timedelta(minutes=config["session"]["gap_minutes"] + config["session"]["allowed_lateness_minutes"])
    seen = []
    seen_by_user = defaultdict(list)
    sessions_cache = {}

    def user_sessions(user_id):
        # Re-sessionize a user only when they have new events.
        history = seen_by_user[user_id]
        cached = sessions_cache.get(user_id)
        if cached is None or cached[0] != len(history):
            cached = (len(history), sessionize(history))
            sessions_cache[user_id] = cached
        return cached[1]

    index_cache = {}

    def neighbor_index_for(day):
        """Neighbour index built once per calendar day from sessions finished before it starts."""
        if day not in index_cache:
            index_cache.clear()
            day_start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
            finished = [s for user in seen_by_user for s in user_sessions(user)
                        if s.last_time + gap < day_start]
            index_cache[day] = build_neighbor_index(finished, day_start, config)
        return index_cache[day]

    started = time.monotonic()
    done = 0
    for event in events:
        if event.event_time > observed_until:
            break
        prior = seen_by_user[event.user_id]
        prior.append(event)
        seen.append(event)
        if event.event_id not in wanted:
            continue
        sessions = sessionize(prior, config["session"]["gap_minutes"])
        current = sessions[-1]
        positives = [e for e in current.events if e.event_type in ("view", "cart", "purchase")]
        # Completed sessions must be closed before the cutoff; the current
        # session is only available as a prefix, never as its final summary.
        final = [s for s in sessions[:-1] if s.last_time + gap < event.event_time]
        everyone = [s for user in seen_by_user for s in user_sessions(user)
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
        store = ReplayStore(seen, (), event.event_time, config,
                            neighbor_index=neighbor_index_for(event.event_time.date()),
                            semantic_index=semantic_index)
        candidates = generate_candidates(context, store, config["candidates"])
        query = Query(stable_key("query-v1", event.user_id, event.event_id), event.user_id,
                      event.event_time, current.key, event.event_id,
                      tuple(candidate.product_id for candidate in candidates))
        done += 1
        if progress and (done == 1 or done % 25 == 0 or done == len(chosen)):
            elapsed = time.monotonic() - started
            remaining = elapsed / done * (len(chosen) - done)
            _say(f"[replay] {done:,}/{len(chosen):,} queries  elapsed {elapsed / 60:.1f} min  "
                 f"est. remaining {remaining / 60:.1f} min  (later queries cost more)")
        yield {"query": query, "candidates": candidates,
               "features": build_features(context, candidates, store)}


def replay(events, config, observed_until, window=None, progress=False):
    """Reference replay for deterministic fixtures and regression oracles.

    Production volume must use the Spark batch path; this intentionally fails
    rather than collecting unbounded history into a local Python process.
    """
    return list(iter_replay(events, config, observed_until, window, progress))

"""Canonical, deterministic sessions used for batch and replay correctness."""
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import timedelta

from .contracts import Event
from .time_utils import stable_key


WEIGHTS = {"view": 1.0, "cart": 3.0, "purchase": 6.0, "remove_from_cart": 0.0}


@dataclass
class Session:
    user_id: int
    events: list[Event] = field(default_factory=list)

    @property
    def key(self):
        return stable_key("session-v1", self.user_id, self.events[0].event_id)

    @property
    def last_time(self):
        return self.events[-1].event_time

    @property
    def active_dates(self):
        return {event.event_time.date() for event in self.events}

    @property
    def item_weights(self):
        result = defaultdict(float)
        for event in self.events:
            result[event.product_id] = max(result[event.product_id], WEIGHTS[event.event_type])
        return {item: weight for item, weight in result.items() if weight > 0}

    @property
    def current_cart(self):
        result = set()
        for event in self.events:
            if event.event_type == "cart":
                result.add(event.product_id)
            elif event.event_type in ("remove_from_cart", "purchase"):
                result.discard(event.product_id)
        return result

    @property
    def purchases(self):
        return [event for event in self.events if event.event_type == "purchase"]

    def preference(self, attribute):
        latest = {}
        for event in self.events:
            if WEIGHTS[event.event_type] > 0 and getattr(event, attribute):
                latest[event.product_id] = getattr(event, attribute)
        mass = defaultdict(float)
        for item, weight in self.item_weights.items():
            if item in latest:
                mass[latest[item]] += weight
        total = sum(mass.values())
        return {key: value / total for key, value in mass.items()} if total else {}

    def positive_items_in_order(self):
        seen = set()
        result = []
        for event in self.events:
            if WEIGHTS[event.event_type] > 0 and event.product_id not in seen:
                seen.add(event.product_id)
                result.append(event.product_id)
        return result


def sessionize(events, gap_minutes=30):
    """Full recompute oracle. Sorting handles out-of-order and late bridges."""
    by_user = defaultdict(dict)
    for event in events:
        prior = by_user[event.user_id].get(event.event_id)
        if prior is not None and prior != event:
            raise ValueError(f"conflicting duplicate event_id: {event.event_id}")
        by_user[event.user_id][event.event_id] = event
    result = []
    gap = timedelta(minutes=gap_minutes)
    for user_id, unique in by_user.items():
        current = None
        for event in sorted(unique.values(), key=lambda value: value.key):
            if current is None or event.event_time - current.last_time > gap:
                current = Session(user_id)
                result.append(current)
            current.events.append(event)
    return sorted(result, key=lambda session: (session.last_time, session.key))


def event_counts(session):
    return Counter(event.event_type for event in session.events)

"""Event-time window and stable identity helpers."""
import hashlib
import math
from datetime import datetime, timedelta, timezone


def utc(value):
    if value.tzinfo is None:
        raise ValueError("timezone required")
    return value.astimezone(timezone.utc)


def calendar_window_start(cutoff: datetime, days: int):
    return (utc(cutoff).date() - timedelta(days=days - 1))


def decay(age_seconds: float, half_life_days: float):
    if age_seconds < 0:
        raise ValueError("future contribution")
    return math.exp(-math.log(2) * age_seconds / (half_life_days * 86400))


def stable_key(*parts):
    serialized = "".join(f"{len(str(p))}:{p}" for p in parts)
    return hashlib.sha256(serialized.encode()).hexdigest()

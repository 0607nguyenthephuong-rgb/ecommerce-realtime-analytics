"""Replay samples queries instead of failing at the cap, and dataset creation is atomic."""
import copy
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from recommendation.config import load_config
from recommendation.contracts import Event
from recommendation.dataset import create_reference_dataset
from recommendation.replay import iter_replay, replay

BASE = datetime(2019, 10, 1, tzinfo=timezone.utc)


def events(users=30, per_user=4):
    rows = []
    for user in range(1, users + 1):
        for step in range(per_user):
            rows.append(Event(f"u{user}-{step}", BASE + timedelta(hours=user, minutes=step),
                              "view", user, 1 + (user + step) % 6, f"c{user % 3}", f"b{user % 2}",
                              Decimal("5.00")))
    return rows


def config(cap):
    cfg = copy.deepcopy(load_config())
    cfg["resources"]["reference_query_cap"] = cap
    return cfg


def test_cap_samples_instead_of_failing_and_is_deterministic():
    observed = BASE + timedelta(days=3)
    everything = replay(events(), config(10_000), observed)
    sampled = replay(events(), config(7), observed)
    again = replay(events(), config(7), observed)
    assert len(everything) > 7
    assert len(sampled) == 7
    assert [r["query"].query_id for r in sampled] == [r["query"].query_id for r in again]
    # the sample is drawn from the full set and stays in time order
    full_ids = {r["query"].query_id for r in everything}
    assert {r["query"].query_id for r in sampled} <= full_ids
    cutoffs = [r["query"].cutoff for r in sampled]
    assert cutoffs == sorted(cutoffs)


def test_window_limits_the_queries():
    observed = BASE + timedelta(days=3)
    start, end = BASE + timedelta(hours=10), BASE + timedelta(hours=20)
    rows = replay(events(), config(10_000), observed, window=(start, end))
    assert rows and all(start <= r["query"].cutoff < end for r in rows)


def test_iter_replay_is_lazy():
    generator = iter_replay(events(), config(10_000), BASE + timedelta(days=3), progress=False)
    first = next(generator)
    assert {"query", "candidates", "features"} <= set(first)


def test_dataset_is_written_atomically(tmp_path):
    rows = [{"event_id": e.event_id, "event_time": e.event_time.isoformat(), "event_type": e.event_type,
             "user_id": e.user_id, "product_id": e.product_id, "category_key": e.category_key,
             "brand_key": e.brand_key, "observed_unit_price": "5.00"} for e in events()]
    source = tmp_path / "events.jsonl"
    source.write_text("\n".join(json.dumps(r) for r in rows))
    manifest = create_reference_dataset(source, tmp_path, "v", BASE, BASE + timedelta(days=2),
                                        BASE + timedelta(days=3), config(10_000))
    folder = tmp_path / "replay" / "v"
    assert manifest["state"] == "REPLAYED" and manifest["queries"] > 0
    assert folder.is_dir() and not (tmp_path / "replay" / "v.partial").exists()
    assert len((folder / "queries.jsonl").read_text().splitlines()) == manifest["queries"]
    with pytest.raises(FileExistsError):
        create_reference_dataset(source, tmp_path, "v", BASE, BASE + timedelta(days=2),
                                 BASE + timedelta(days=3), config(10_000))

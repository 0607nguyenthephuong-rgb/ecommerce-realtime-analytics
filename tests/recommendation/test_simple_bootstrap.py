import json
from pathlib import Path

from recommendation.simple_bootstrap import load_events


def write(tmp_path, rows):
    path = tmp_path / "events.jsonl"
    path.write_text("\n".join(json.dumps(row) for row in rows) + "\n")
    return path


def event(day, hour, kind, product=1, user=9):
    return {"event_time": f"2019-11-{day:02d}T{hour:02d}:00:00+00:00", "event_type": kind,
            "product_id": product, "user_id": user, "observed_unit_price": "5.00",
            "category_key": "c", "brand_key": "b", "source_user_session": f"s{user}"}


def test_product_counters_accumulate(tmp_path):
    path = write(tmp_path, [event(1, 0, "view"), event(1, 1, "view"), event(1, 2, "view"),
                            event(1, 3, "cart"), event(1, 4, "purchase")])
    product = load_events(path)[0][1]
    assert (product["views_7d"], product["carts_7d"], product["purchases_7d"]) == (3, 1, 1)
    assert product["purchase_view_ratio"] == 1 / 3


def test_windows_count_back_from_latest_event_day(tmp_path):
    rows = [event(1, 0, "view"),    # 29 days before the latest -> only in 30d
            event(22, 0, "view"),   # 8 days before            -> only in 30d
            event(24, 0, "view"),   # 6 days before            -> 7d and 30d
            event(30, 8, "view"),   # latest day                -> 1d, 7d, 30d
            event(30, 9, "purchase")]
    product = load_events(write(tmp_path, rows))[0][1]
    assert (product["views_1d"], product["views_7d"], product["views_30d"]) == (1, 2, 4)
    assert product["purchases_1d"] == 1
    assert 29.3 < product["age_days"] < 29.5  # first seen Nov 1 00:00, latest Nov 30 09:00


def test_counters_are_per_product(tmp_path):
    path = write(tmp_path, [event(1, 0, "view", product=1), event(1, 1, "view", product=2),
                            event(1, 2, "view", product=2)])
    products = load_events(path)[0]
    assert products[1]["views_7d"] == 1 and products[2]["views_7d"] == 2

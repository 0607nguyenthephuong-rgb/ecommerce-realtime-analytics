"""Build a compact serving catalog from the offline training JSONL (no Spark).

This is the quick path. Compared with the Spark bundle (recommendation.batch):
every user with at least one event counts as eligible (no session/day
thresholds from the config), and the per-category price and repeat-purchase
profiles are left empty, so the ranker sees zeros for those features.

Running it REPLACES the whole serving catalog, including the real-time
trending rows (reco_rt_trending*) that the Flink projection writes. They fill
up again as Flink keeps running.
"""
import argparse
import hashlib
import json
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from .config import postgres_dsn


WEIGHT = {"view": 1.0, "cart": 3.0, "purchase": 6.0, "remove_from_cart": 0.0}


def load_events(path):
    products, category, brand, popularity = {}, defaultdict(Counter), defaultdict(Counter), Counter()
    item_events, first_seen = defaultdict(list), {}
    sessions, profiles, latest = defaultdict(list), defaultdict(lambda: {
        "categories": Counter(), "brands": Counter(), "sessions": set(), "days": set(),
        "items": set(), "purchases": Counter(), "events": 0, "first": None, "last": None}), None
    with path.open(encoding="utf-8") as source:
        for line in source:
            event = json.loads(line)
            event_time = datetime.fromisoformat(event["event_time"])
            latest = max(latest, event_time) if latest else event_time
            item, weight = int(event["product_id"]), WEIGHT[event["event_type"]]
            price = event.get("observed_unit_price")
            known = products.get(item, {})
            # Descriptive fields: the most recent event wins. The counters are
            # filled in after the loop, once the latest event time is known.
            products[item] = {"price": float(price) if price is not None else known.get("price", 0.0),
                              "category_key": event.get("category_key"), "brand_key": event.get("brand_key")}
            item_events[item].append((event_time.date().toordinal(), event["event_type"]))
            first_seen[item] = min(first_seen[item], event_time) if item in first_seen else event_time
            popularity[item] += weight
            profile = profiles[int(event["user_id"])]
            profile["events"] += 1
            profile["first"] = min(profile["first"], event_time) if profile["first"] else event_time
            profile["last"] = max(profile["last"], event_time) if profile["last"] else event_time
            profile["sessions"].add(event.get("source_user_session") or str(event["user_id"]))
            profile["days"].add(event_time.date().isoformat())
            profile["items"].add(item)
            if event.get("category_key") and weight: profile["categories"][event["category_key"]] += weight
            if event.get("brand_key") and weight: profile["brands"][event["brand_key"]] += weight
            if event["event_type"] == "purchase": profile["purchases"][item] += 1
            if event.get("category_key"): category[event["category_key"]][item] += weight
            if event.get("brand_key"): brand[event["brand_key"]][item] += weight
            if weight:
                sessions[event.get("source_user_session") or str(event["user_id"])].append(item)
    # Windows count calendar days back from the latest event, the same rule the
    # Spark bundle uses: "7d" means the 7 days ending on the latest event's day.
    latest_day = latest.date().toordinal()
    for item, row in products.items():
        counts = Counter()
        for day, kind in item_events[item]:
            age = latest_day - day
            for days in (1, 7, 30):
                if age < days:
                    counts[kind, days] += 1
        for kind, name in (("view", "views"), ("cart", "carts"), ("purchase", "purchases")):
            for days in (1, 7, 30):
                row[f"{name}_{days}d"] = counts[kind, days]
        row["purchase_view_ratio"] = row["purchases_7d"] / max(row["views_7d"], 1)
        row["age_days"] = max((latest - first_seen[item]).total_seconds() / 86400, 0)
    return products, category, brand, popularity, sessions, profiles, latest


def bootstrap(input_path, dsn):
    products, category, brand, popularity, sessions, profiles, latest = load_events(input_path)
    digest = hashlib.sha256(input_path.read_bytes()).hexdigest()[:16]
    bundle, index = f"simple-{digest}", f"simple-index-{digest}"
    pairs = Counter()
    for items in sessions.values():
        unique = list(dict.fromkeys(items))[-10:]
        for source in unique:
            for target in unique:
                if source != target:
                    pairs[source, target] += 1
    with psycopg.connect(dsn) as connection:
        with connection.transaction():
            with connection.cursor() as cursor:
                cursor.execute("DELETE FROM reco_rt_trending")
                cursor.execute("DELETE FROM reco_rt_trending_versions")
                cursor.execute("DELETE FROM reco_product")
                cursor.execute("DELETE FROM reco_user_profile")
                cursor.execute("DELETE FROM reco_category_candidates")
                cursor.execute("DELETE FROM reco_brand_candidates")
                cursor.execute("DELETE FROM reco_bundle_trending")
                cursor.execute("DELETE FROM reco_item_neighbors")
                cursor.executemany("""INSERT INTO reco_product(product_id,reference_version,feature_version,
                    first_seen_time,observed_active,category_key,brand_key,payload)
                    VALUES (%s,%s,%s,%s,true,%s,%s,%s)""",
                    [(item, bundle, bundle, latest, row.pop("category_key"), row.pop("brand_key"), Jsonb(row))
                     for item, row in products.items()])
                profile_rows = []
                for user_id, state in profiles.items():
                    evidence = state["events"]
                    normalize = lambda counts: {key: value / sum(counts.values()) for key, value in counts.items()} if counts else {}
                    purchase_count = sum(state["purchases"].values())
                    repeat_count = sum(max(count - 1, 0) for count in state["purchases"].values())
                    profile_rows.append((user_id, bundle, latest + timedelta(days=60), latest, Jsonb({
                        "eligible": evidence > 0,
                        "completed_sessions": len(state["sessions"]),
                        "active_days": len(state["days"]),
                        "session_item_interactions": len(state["items"]),
                        "evidence": evidence, "confidence": min(evidence / 20.0, 1.0),
                        "decayed_evidence": float(evidence),
                        "first_activity": state["first"].isoformat(),
                        "last_activity": state["last"].isoformat(),
                        "category_affinity": normalize(state["categories"]),
                        "category_shrunk": normalize(state["categories"]),
                        "brand_affinity": normalize(state["brands"]), "price": {}, "repeat": {},
                        "purchase_count": purchase_count,
                        "repeat_ratio": repeat_count / max(purchase_count, 1),
                    })))
                if profile_rows:
                    cursor.executemany("""INSERT INTO reco_user_profile
                        (user_id,profile_version,eligibility_valid_until,data_as_of,payload)
                        VALUES (%s,%s,%s,%s,%s)""", profile_rows)
                for values, table, column in ((category, "reco_category_candidates", "category_key"),
                                              (brand, "reco_brand_candidates", "brand_key")):
                    rows = []
                    for key, counts in values.items():
                        rows.extend((key, rank, item, float(score), bundle)
                                    for rank, (item, score) in enumerate(counts.most_common(100), 1))
                    if rows:
                        cursor.executemany(f"INSERT INTO {table}({column},rank,product_id,score,bundle_version) VALUES (%s,%s,%s,%s,%s)", rows)
                cursor.executemany("INSERT INTO reco_bundle_trending(bundle_version,product_id,rank,score) VALUES (%s,%s,%s,%s)",
                    [(bundle, item, rank, float(score)) for rank, (item, score) in enumerate(popularity.most_common(100), 1)])
                by_source = defaultdict(list)
                for (source, target), score in pairs.items(): by_source[source].append((target, score))
                neighbor_rows = []
                for source, targets in by_source.items():
                    neighbor_rows.extend((index, source, target, rank, float(score), score)
                                         for rank, (target, score) in enumerate(sorted(targets, key=lambda x: (-x[1], x[0]))[:50], 1))
                if neighbor_rows:
                    cursor.executemany("""INSERT INTO reco_item_neighbors(index_version,source_item,target_item,rank,score,support)
                        VALUES (%s,%s,%s,%s,%s,%s)""", neighbor_rows)
                cursor.execute("""UPDATE reco_control SET active_bundle=%s,active_index=%s,
                    data_as_of=%s,source_frontier=%s,updated_at=now() WHERE singleton=true""",
                    (bundle, index, latest, latest))
    return {"bundle_version": bundle, "index_version": index, "products": len(products)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--postgres-dsn", default=postgres_dsn())
    args = parser.parse_args()
    if not args.input.is_file(): parser.error(f"input not found: {args.input}")
    print(json.dumps(bootstrap(args.input, args.postgres_dsn), sort_keys=True))


if __name__ == "__main__":
    main()

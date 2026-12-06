#!/usr/bin/env python3
"""Create a bounded canonical event JSONL from one offline CSV month.

The first source month is deliberately kept outside Oracle/Kafka. Sampling is
by source user-session, so a selected session remains intact rather than being
split into unrelated events. The replay trainer is intentionally bounded to
100,000 events on a local machine.
"""
import argparse
import csv
import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path


def event_time(value):
    return datetime.strptime(value.strip(), "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)


def first_record(path):
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        row = next(csv.DictReader(source), None)
    if row is None:
        raise ValueError(f"CSV is empty: {path}")
    return event_time(row["event_time"])


def source_file(data_dir, selected):
    if selected:
        path = (data_dir / selected).resolve()
        if not path.is_file() or data_dir not in path.parents:
            raise ValueError(f"training CSV must be below data directory: {selected}")
        return path
    files = [path for path in data_dir.glob("*.csv") if path.is_file()]
    if not files:
        raise FileNotFoundError(f"No CSV files found in {data_dir}")
    return min(files, key=lambda path: (first_record(path), path.name))


def session_key(row, when):
    source_session = (row.get("user_session") or "").strip()
    if source_session:
        return f"session:{row['user_id']}:{source_session}"
    return f"fallback:{row['user_id']}:{when.date().isoformat()}"


def keep_session(key, total_rows, max_events):
    if total_rows <= max_events:
        return True
    # Use 95% of the hard cap to accommodate deterministic session-size skew.
    numerator = min(950_000, max(1, int(max_events * 950_000 / total_rows)))
    bucket = int(hashlib.sha256(key.encode()).hexdigest()[:12], 16) % 1_000_000
    return bucket < numerator


def count_rows(path):
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        return sum(1 for _ in csv.DictReader(source))


def file_sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def canonical(row, when, source_name, line_number):
    price = row.get("price")
    return {
        "event_id": hashlib.sha256(f"offline-training-v1:{source_name}:{line_number}".encode()).hexdigest(),
        "event_time": when.isoformat(),
        "event_type": row["event_type"],
        "user_id": int(row["user_id"]),
        "product_id": int(row["product_id"]),
        # category_id first, like the online API, the Spark bundle and the Flink job: the
        # candidate tables and profile affinities are keyed by it, so the training
        # data has to use the same key or category features are always zero online.
        "category_key": row.get("category_id") or row.get("category_code") or None,
        "brand_key": row.get("brand") or None,
        "observed_unit_price": price if price not in (None, "") else None,
        "quantity": int(row["quantity"]) if row.get("quantity") not in (None, "") else None,
        "price_source": "offline_csv_price" if price not in (None, "") else "missing",
        "source_user_session": row.get("user_session") or None,
    }


def create_dataset(input_path, output_path, max_events):
    total = count_rows(input_path)
    selected = []
    with input_path.open("r", encoding="utf-8-sig", newline="") as source:
        for line_number, row in enumerate(csv.DictReader(source), start=2):
            when = event_time(row["event_time"])
            if keep_session(session_key(row, when), total, max_events):
                selected.append(canonical(row, when, input_path.name, line_number))
    if len(selected) > max_events:
        raise RuntimeError(f"session sample has {len(selected):,} events above cap {max_events:,}; lower --max-events")
    if not selected:
        raise RuntimeError("session sample is empty")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as target:
        for row in selected:
            target.write(json.dumps(row, sort_keys=True) + "\n")
    start = datetime.fromisoformat(selected[0]["event_time"])
    observed_until = datetime.fromisoformat(selected[-1]["event_time"])
    # Labels need a complete 24-hour purchase horizon. The config validates
    # this independently; this makes the safe query window explicit.
    replay_to = observed_until - timedelta(hours=24)
    if replay_to <= start:
        raise RuntimeError("selected month is shorter than the 24-hour label horizon")
    manifest = {
        "source_csv": str(input_path), "rows_in_source": total,
        "events_selected": len(selected), "max_events": max_events,
        "input_sha256": file_sha256(input_path),
        "event_start": start.isoformat(), "observed_until": observed_until.isoformat(),
        "replay_from": start.isoformat(), "replay_to": replay_to.isoformat(),
    }
    manifest_path = output_path.with_suffix(".manifest.json")
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--input-file", help="relative CSV path; default is the earliest source month")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--max-events", type=int, default=12_000)
    parser.add_argument("--print-first-file", action="store_true")
    args = parser.parse_args()
    data_dir = args.data_dir.resolve()
    input_path = source_file(data_dir, args.input_file)
    if args.print_first_file:
        print(input_path.relative_to(data_dir).as_posix())
        return
    if args.max_events < 1 or args.max_events > 100_000:
        parser.error("--max-events must be between 1 and 100000")
    output = args.output or data_dir / "training" / f"{input_path.stem}.jsonl"
    print(json.dumps(create_dataset(input_path, output, args.max_events), sort_keys=True))


if __name__ == "__main__":
    main()

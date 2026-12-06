#!/usr/bin/env python3
"""Create a bounded canonical event JSONL from one offline CSV month.

The first source month is deliberately kept outside Oracle/Kafka. Sampling is
by user: a selected user keeps every event of the month, so sessions stay intact
and the user has a real history (a long-term profile needs several sessions
over several days; sampling single sessions would leave nobody eligible). The
replay trainer is intentionally bounded to 100,000 events on a local machine.
"""
import argparse
import csv
import hashlib
import json
import sys
import zlib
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


def user_bucket(user_id):
    """Stable 0..999999 bucket of a user; the same users are picked on every run."""
    return zlib.crc32(f"user:{user_id}".encode()) % 1_000_000


def count_rows(path):
    """Row count from newline bytes: a fast scan, far cheaper than parsing every row."""
    newlines = 0
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(8 * 1024 * 1024), b""):
            newlines += chunk.count(b"\n")
    return max(newlines - 1, 0)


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


def create_dataset(input_path, output_path, max_events, progress=True):
    total = count_rows(input_path)
    # Slightly over-select, then drop the highest-bucket users until the cap holds.
    numerator = 1_000_000 if total <= max_events else min(
        1_000_000, max(1, int(max_events * 1_000_000 / total * 1.1)))
    selected = []
    buckets = []
    with input_path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source)
        header = next(reader)
        user_index = header.index("user_id")
        for line_number, values in enumerate(reader, start=2):
            if progress and line_number % 5_000_000 == 0:
                print(f"  scanned {line_number:,} of ~{total:,} rows, kept {len(selected):,}",
                      file=sys.stderr, flush=True)
            bucket = user_bucket(values[user_index].strip())
            if bucket < numerator:
                row = dict(zip(header, values))
                selected.append(canonical(row, event_time(row["event_time"]), input_path.name, line_number))
                buckets.append(bucket)
    if len(selected) > max_events:
        per_user = {}
        for row, bucket in zip(selected, buckets):
            key = (bucket, row["user_id"])
            per_user[key] = per_user.get(key, 0) + 1
        keep, running = set(), 0
        for key in sorted(per_user):
            if running + per_user[key] > max_events:
                break
            running += per_user[key]
            keep.add(key)
        selected = [row for row, bucket in zip(selected, buckets) if (bucket, row["user_id"]) in keep]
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
        "users_selected": len({row["user_id"] for row in selected}), "sampling": "by_user",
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

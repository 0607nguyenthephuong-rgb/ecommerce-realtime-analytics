"""Shared CSV reading for the two replay paths.

producer/producer.py (CSV -> Oracle) and scripts/replay_csv_to_kafka.py
(CSV -> Kafka) must read the same files, in the same order, and give every row
the same event_id. Keeping that logic in one place stops the two paths from
drifting apart.
"""

import csv
import hashlib
import heapq
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path


def parse_event_time(value):
    return datetime.strptime(
        value.strip(), "%Y-%m-%d %H:%M:%S UTC"
    ).replace(tzinfo=timezone.utc)


def discover_csv_files(data_dir, pattern, excluded_files=()):
    excluded = {Path(value).as_posix() for value in excluded_files}
    files = sorted(path for path in data_dir.glob(pattern) if path.is_file())
    files = [path for path in files if path.relative_to(data_dir).as_posix() not in excluded]
    if not files:
        raise FileNotFoundError(f"No CSV files found in {data_dir}")
    for path in files:
        print(f"CSV: {path.relative_to(data_dir)}", flush=True)
    return files


def make_event_id(file_path, line_number, data_dir):
    """Stable id from file name and line, so replaying a row is idempotent."""
    source = f"{file_path.relative_to(data_dir).as_posix()}:{line_number}"
    return hashlib.sha256(source.encode("utf-8")).hexdigest()


def merge_csv_files(files):
    """Merge files sorted by event_time, using memory proportional to file count."""
    with ExitStack() as stack:
        readers = []
        last_times = [None] * len(files)
        heap = []

        def read_next(index):
            reader = readers[index]
            try:
                row = next(reader)
            except StopIteration:
                return
            event_time = parse_event_time(row["event_time"])
            if last_times[index] is not None and event_time < last_times[index]:
                raise ValueError(
                    f"CSV is not sorted by event_time: {files[index]} "
                    f"at line {reader.line_num}"
                )
            last_times[index] = event_time
            heapq.heappush(heap, (event_time, index, reader.line_num, row))

        for file_path in files:
            source = stack.enter_context(open(
                file_path, "r", encoding="utf-8-sig", newline=""
            ))
            readers.append(csv.DictReader(source))

        for index in range(len(files)):
            read_next(index)

        while heap:
            event_time, index, line_number, row = heapq.heappop(heap)
            yield files[index], line_number, row, event_time
            read_next(index)


def build_event(row, event_time, event_id):
    """Canonical event from one CSV row (without any payment outcome)."""
    event = {
        "event_id": event_id,
        "event_time": event_time.isoformat(),
        "event_type": row["event_type"],
        "product_id": int(row["product_id"]),
        "category_id": row.get("category_id"),
        "category_code": row.get("category_code"),
        "brand": row.get("brand"),
        "price": row["price"],
        "user_id": int(row["user_id"]),
        "user_session": row.get("user_session"),
        "ingestion_time": time.time(),
    }
    if row.get("quantity") not in (None, ""):
        event["quantity"] = int(row["quantity"])
    return event

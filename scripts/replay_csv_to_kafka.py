#!/usr/bin/env python3
"""Replay chronological CSV behaviour events directly to Kafka.

This is a demo/load utility. Production web or mobile clients should use the
POST /v1/events endpoint, which waits for Kafka delivery before replying.
"""

import argparse
import csv
import hashlib
import heapq
import json
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer


def parse_event_time(value):
    return datetime.strptime(value.strip(), "%Y-%m-%d %H:%M:%S UTC").replace(tzinfo=timezone.utc)


def discover_csv_files(data_dir, pattern, excluded_files=()):
    excluded = {Path(value).as_posix() for value in excluded_files}
    files = [path for path in sorted(data_dir.glob(pattern)) if path.is_file()]
    files = [path for path in files if path.relative_to(data_dir).as_posix() not in excluded]
    if not files:
        raise FileNotFoundError(f"No CSV files found in {data_dir}")
    for path in files:
        print(f"CSV: {path.relative_to(data_dir)}", flush=True)
    return files


def make_event_id(file_path, line_number, data_dir):
    source = f"{file_path.relative_to(data_dir).as_posix()}:{line_number}"
    return hashlib.sha256(source.encode("utf-8")).hexdigest()


def merge_csv_files(files):
    """Merge sorted CSVs with memory proportional to the number of files."""
    with ExitStack() as stack:
        readers, last_times, heap = [], [None] * len(files), []

        def read_next(index):
            try:
                row = next(readers[index])
            except StopIteration:
                return
            event_time = parse_event_time(row["event_time"])
            if last_times[index] is not None and event_time < last_times[index]:
                raise ValueError(f"CSV is not sorted by event_time: {files[index]} at line {readers[index].line_num}")
            last_times[index] = event_time
            heapq.heappush(heap, (event_time, index, readers[index].line_num, row))

        for path in files:
            source = stack.enter_context(open(path, "r", encoding="utf-8-sig", newline=""))
            readers.append(csv.DictReader(source))
        for index in range(len(files)):
            read_next(index)
        while heap:
            event_time, index, line_number, row = heapq.heappop(heap)
            yield files[index], line_number, row, event_time
            read_next(index)


def build_event(row, event_time, event_id):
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


def replay(files, data_dir, producer, topic, speed, max_events, log_every):
    first_event_time = None
    replay_start = None
    published = 0

    for file_path, line_number, row, event_time in merge_csv_files(files):
        if max_events and published >= max_events:
            break
        if first_event_time is None:
            first_event_time = event_time
            replay_start = time.monotonic()
        target_time = replay_start + (event_time - first_event_time).total_seconds() / speed
        remaining = target_time - time.monotonic()
        if remaining > 0:
            time.sleep(remaining)

        event_id = make_event_id(file_path, line_number, data_dir)
        event = build_event(row, event_time, event_id)
        event["event_schema_version"] = 1
        producer.produce(
            topic,
            key=str(event["user_id"]),
            value=json.dumps(event, separators=(",", ":")),
        )
        producer.poll(0)
        published += 1
        if published % log_every == 0:
            if producer.flush(30):
                raise RuntimeError("Kafka did not acknowledge queued events")
            print(f"Kafka published={published:,}", flush=True)

    if producer.flush(30):
        raise RuntimeError("Kafka did not acknowledge queued events")
    print(f"Kafka replay complete: published={published:,}", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Replay CSV events directly to Kafka")
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--pattern", default="*.csv")
    parser.add_argument("--exclude-file", action="append", default=[])
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="ecommerce.events.replay")
    parser.add_argument("--speed", type=float, default=600)
    parser.add_argument("--max-events", type=int, default=0)
    parser.add_argument("--log-every", type=int, default=10000)
    args = parser.parse_args()
    if args.speed <= 0 or args.max_events < 0 or args.log_every <= 0:
        parser.error("speed/log-every must be positive; max-events must be >= 0")
    data_dir = args.data_dir.resolve()
    if not data_dir.is_dir():
        parser.error(f"CSV directory not found: {data_dir}")
    files = discover_csv_files(data_dir, args.pattern, args.exclude_file)
    print(f"Streaming CSV -> Kafka topic {args.topic} at {args.speed}x", flush=True)
    producer = Producer({"bootstrap.servers": args.bootstrap_servers, "enable.idempotence": True})
    replay(files, data_dir, producer, args.topic, args.speed, args.max_events, args.log_every)


if __name__ == "__main__":
    main()

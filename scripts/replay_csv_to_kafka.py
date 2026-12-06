#!/usr/bin/env python3
"""Replay chronological CSV behaviour events directly to Kafka.

This is a demo/load utility. Production web or mobile clients should use the
POST /v1/events endpoint, which waits for Kafka delivery before replying.
"""

import argparse
import json
import sys
import time
from pathlib import Path

from confluent_kafka import Producer

# Run as "python scripts/replay_csv_to_kafka.py", so the project root is not on
# sys.path by default.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingestion.csv_events import (  # noqa: E402
    build_event, discover_csv_files, make_event_id, merge_csv_files,
)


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
        while True:
            try:
                producer.produce(
                    topic,
                    key=str(event["user_id"]),
                    value=json.dumps(event, separators=(",", ":")),
                )
                break
            except BufferError:
                # Local queue is full: let delivery reports drain it, then retry.
                producer.poll(0.5)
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

"""Replay chronological CSV events directly into Oracle transactions."""

import argparse
import time
from pathlib import Path

from ingestion.csv_events import (  # noqa: F401  (re-exported for tests)
    build_event as build_base_event, discover_csv_files, make_event_id,
    merge_csv_files, parse_event_time,
)
from ingestion.oracle_payments import connect_app, process_event


def build_event(row, event_time, event_id, decline_rate=0.0):
    event = build_base_event(row, event_time, event_id)
    if row.get("payment_outcome") not in (None, ""):
        event["payment_outcome"] = row["payment_outcome"]
    elif decline_rate > 0 and event["event_type"] == "purchase":
        # The public dataset has no payment outcome column, so the outcome
        # is simulated here. Deriving it from the event id keeps a replay
        # of the same CSV row deterministic and reproducible.
        bucket = int(event_id[:8], 16) % 10000
        event["payment_outcome"] = (
            "declined" if bucket < round(decline_rate * 10000)
            else "succeeded"
        )
    return event


def replay(files, data_dir, analytics_topic, payments_topic, speed,
           max_events, log_every, decline_rate=0.0):
    counts = {"activity": 0, "paid": 0, "declined": 0, "duplicate": 0}
    first_event_time = None
    replay_start = None
    scanned = 0

    with connect_app() as connection:
        for file_path, line_number, row, event_time in merge_csv_files(files):
            if max_events and scanned >= max_events:
                break
            if first_event_time is None:
                first_event_time = event_time
                replay_start = time.monotonic()
            target_time = replay_start + (
                event_time - first_event_time
            ).total_seconds() / speed
            remaining = target_time - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)

            event_id = make_event_id(file_path, line_number, data_dir)
            try:
                event = build_event(row, event_time, event_id, decline_rate)
                result = process_event(
                    connection, event, analytics_topic, payments_topic
                )
            except Exception as exc:
                raise RuntimeError(
                    f"Could not process {file_path}:{line_number} "
                    f"(event_id={event_id})"
                ) from exc
            counts[result] += 1
            scanned += 1
            if scanned % log_every == 0:
                print(f"Oracle processed={scanned:,} results={counts}", flush=True)

    print(f"Oracle replay complete: scanned={scanned:,} results={counts}", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Stream CSV events into Oracle")
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--pattern", default="*.csv")
    parser.add_argument("--exclude-file", action="append", default=[],
                        help="relative CSV path to keep out of the Oracle/Kafka stream; repeatable")
    parser.add_argument("--analytics-topic", default="ecommerce.events.replay")
    parser.add_argument("--payments-topic", default="ecommerce.payments")
    parser.add_argument("--speed", type=float, default=600)
    parser.add_argument("--max-events", type=int, default=0)
    parser.add_argument("--log-every", type=int, default=10000)
    parser.add_argument(
        "--decline-rate", type=float, default=0.0,
        help="0..1; share of purchases simulated as declined when the CSV "
             "has no payment_outcome column (deterministic per event id)",
    )
    args = parser.parse_args()
    if args.speed <= 0 or args.max_events < 0 or args.log_every <= 0:
        parser.error("speed/log-every must be positive; max-events must be >= 0")
    if not 0.0 <= args.decline_rate <= 1.0:
        parser.error("decline-rate must be between 0 and 1")
    if args.analytics_topic == args.payments_topic:
        parser.error("analytics and payments topics must differ")
    data_dir = args.data_dir.resolve()
    if not data_dir.is_dir():
        parser.error(f"CSV directory not found: {data_dir}")
    files = discover_csv_files(data_dir, args.pattern, args.exclude_file)
    print(f"Streaming CSV -> Oracle at {args.speed}x", flush=True)
    replay(files, data_dir, args.analytics_topic, args.payments_topic,
           args.speed, args.max_events, args.log_every, args.decline_rate)


if __name__ == "__main__":
    main()

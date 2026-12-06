"""Inspect, export and republish quarantined events.

Quarantined rows keep the original payload, so the useful workflow is:

    python scripts/replay_quarantine.py --stats
    python scripts/replay_quarantine.py --export /tmp/quarantine.jsonl
    # fix the payloads, then push the corrected lines back into Kafka:
    python scripts/replay_quarantine.py --publish /tmp/quarantine_fixed.jsonl

Published events keep their event_id, so Silver's MERGE treats a retry as a
no-op and the lakehouse stays idempotent.
"""

import argparse
import json
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent


def build_spark():
    spark = (SparkSession.builder.appName("quarantine-replay")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakehouse", default=str(ROOT / "lakehouse"))
    parser.add_argument("--stats", action="store_true")
    parser.add_argument("--export")
    parser.add_argument("--publish")
    parser.add_argument("--topic", default=os.environ.get(
        "ECOMMERCE_TOPIC", "ecommerce.events.replay"))
    parser.add_argument("--bootstrap-servers", default=os.environ.get(
        "ECOMMERCE_BOOTSTRAP_SERVERS", "localhost:9092"))
    args = parser.parse_args()

    if args.publish:
        from confluent_kafka import Producer
        producer = Producer({"bootstrap.servers": args.bootstrap_servers})
        sent = 0
        with open(args.publish, encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                while True:
                    try:
                        producer.produce(args.topic, value=line.encode("utf-8"))
                        break
                    except BufferError:
                        producer.poll(0.5)  # queue full: let deliveries drain it
                sent += 1
                if sent % 500 == 0:
                    producer.poll(0)
        pending = producer.flush(60)
        if pending:
            print(f"ERROR: {pending} message(s) not confirmed", file=sys.stderr)
            raise SystemExit(1)
        print(f"republished {sent} event(s) to {args.topic}")
        return

    spark = build_spark()
    quarantine = spark.read.format("delta").load(
        f"{args.lakehouse}/quarantine/ecommerce_events_delta")

    if args.stats or not args.export:
        print(f"quarantined rows: {quarantine.count()}", flush=True)
        rows = (quarantine.selectExpr("explode(validation_errors) AS reason")
                .groupBy("reason").count().orderBy("count", ascending=False).collect())
        for row in rows:
            print(f"  {row['reason']:<28}{row['count']}")

    if args.export:
        target = Path(args.export)
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("w", encoding="utf-8") as handle:
            # toLocalIterator streams one partition at a time instead of
            # collecting the whole table into driver memory.
            for row in quarantine.select("raw_json").toLocalIterator():
                if row["raw_json"]:
                    handle.write(row["raw_json"] + "\n")
        print(f"exported to {target}")

    spark.stop()


if __name__ == "__main__":
    main()

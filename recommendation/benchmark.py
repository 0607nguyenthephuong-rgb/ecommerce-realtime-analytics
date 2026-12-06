"""Small, reproducible single-client API latency probe."""
import argparse
import json
import os
import platform
import statistics
import time
from datetime import datetime, timezone

import httpx


def percentile(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(ordered)-1)
    return ordered[lower] + (ordered[upper]-ordered[lower]) * (position-lower)


def measure(url, user_id, requests, warmup=5):
    if requests < 1 or warmup < 0:
        raise ValueError("requests must be positive and warmup nonnegative")
    timings = []
    statuses = {}
    versions = {}
    fallbacks = {}
    with httpx.Client(timeout=10) as client:
        for iteration in range(warmup + requests):
            started = time.perf_counter()
            response = client.get(url, params={"user_id": user_id, "limit": 20})
            elapsed = (time.perf_counter() - started) * 1000
            if iteration < warmup:
                continue
            timings.append(elapsed)
            statuses[str(response.status_code)] = statuses.get(str(response.status_code), 0) + 1
            if response.is_success:
                data = response.json()
                version = str(data.get("model_version"))
                versions[version] = versions.get(version, 0) + 1
                fallback = str(data.get("fallback_reason"))
                fallbacks[fallback] = fallbacks.get(fallback, 0) + 1
    return {"observed_at": datetime.now(timezone.utc).isoformat(),
            "url": url, "user_id": user_id, "requests": requests,
            "warmup": warmup, "python": platform.python_version(),
            "latency_ms": {"p50": percentile(timings, .50),
                           "p95": percentile(timings, .95),
                           "p99": percentile(timings, .99),
                           "mean": statistics.mean(timings)},
            "status_counts": statuses, "model_versions": versions,
            "fallback_counts": fallbacks}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=f"http://127.0.0.1:{os.environ.get('RECO_API_PORT', '8000')}/v1/recommendations")
    parser.add_argument("--user-id", type=int, required=True)
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--warmup", type=int, default=5)
    parser.add_argument("--output")
    args = parser.parse_args()
    result = measure(args.url, args.user_id, args.requests, args.warmup)
    payload = json.dumps(result, indent=2)
    if args.output:
        from pathlib import Path
        Path(args.output).write_text(payload)
    print(payload)
    if any(not code.startswith("2") for code in result["status_counts"]):
        raise SystemExit(1)  # a latency number over failed requests means nothing


if __name__ == "__main__":
    main()

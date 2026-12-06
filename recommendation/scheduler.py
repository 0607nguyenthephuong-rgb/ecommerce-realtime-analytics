"""Sequential hourly feature publication behind an operator verified frontier."""
import json
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path


def next_cutoff(last_as_of):
    if last_as_of.tzinfo is None:
        raise ValueError("UTC timestamp required")
    return last_as_of.astimezone(timezone.utc) + timedelta(hours=1)


def _command(*args):
    output = subprocess.run([sys.executable, "-m", "recommendation.cli", *map(str, args)],
                            capture_output=True, text=True)
    if output.returncode != 0:
        # The CLI reports its error as JSON on stderr; show it instead of a bare exit code.
        detail = (output.stderr.strip().splitlines() or ["no error output"])[-1]
        raise RuntimeError(f"recommendation.cli {args[0]} failed (exit {output.returncode}): {detail}")
    return json.loads(output.stdout.strip().splitlines()[-1])


def cycle(config_path, root, frontier_file, postgres_dsn, dry_run=False):
    from .cli import published_bundle, timestamp

    frontier_path = Path(frontier_file)
    if not frontier_path.exists():
        raise FileNotFoundError(f"verified source frontier file absent: {frontier_path}")
    frontier = timestamp(frontier_path.read_text().strip())
    bundle = published_bundle(root, postgres_dsn)
    previous = json.loads((bundle / "manifest.json").read_text())
    cutoff = next_cutoff(timestamp(previous["data_as_of"]))
    if cutoff > frontier:
        return {"status": "caught_up", "next_as_of": cutoff.isoformat(),
                "source_frontier": frontier.isoformat()}
    common = ("--config", config_path)
    if dry_run:
        return {"status": "would_refresh", "as_of": cutoff.isoformat(),
                "source_frontier": frontier.isoformat()}
    result = _command("refresh", *common, "--as-of", cutoff.isoformat(),
                      "--source-frontier", frontier.isoformat(),
                      "--postgres-dsn", postgres_dsn)
    index_version = None
    if cutoff.hour == 0:
        index = _command("build-index", *common, "--as-of", cutoff.isoformat(),
                         "--bundle-version", result["run_id"])
        index_version = index["index_version"]
    materialize_args = ["materialize", *common, "--bundle-version", result["run_id"],
                        "--postgres-dsn", postgres_dsn]
    if index_version:
        materialize_args.extend(("--index-version", index_version))
    _command(*materialize_args)
    return {"status": "published", "as_of": cutoff.isoformat(),
            "bundle_version": result["run_id"], "index_version": index_version}


def serve(config_path, root, frontier_file, postgres_dsn, interval_minutes=60,
          once=False, dry_run=False, max_failures=5):
    """Publish hour after hour until caught up with the frontier, then poll.

    After a published hour the next one starts immediately, so a backlog is
    worked off at full speed; the loop only sleeps once there is nothing left to
    publish. A failed cycle is retried with a growing delay, and the error is
    raised after max_failures consecutive failures.
    """
    if interval_minutes < 1:
        raise ValueError("interval_minutes must be positive")
    failures = 0
    while True:
        try:
            result = cycle(config_path, root, frontier_file, postgres_dsn, dry_run)
        except Exception as exc:
            failures += 1
            if once or failures >= max_failures:
                raise
            delay = min(60 * 2 ** failures, interval_minutes * 60)
            print(json.dumps({"status": "failed", "error": str(exc), "failures": failures,
                              "retry_in_seconds": delay}), flush=True)
            time.sleep(delay)
            continue
        failures = 0
        print(json.dumps(result), flush=True)
        if once:
            return result
        if result["status"] != "published":
            time.sleep(interval_minutes * 60)

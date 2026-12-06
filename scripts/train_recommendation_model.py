#!/usr/bin/env python3
"""Build, evaluate and optionally activate a bounded monthly ranking model."""
import argparse
import json
import subprocess
import sys
import os
from pathlib import Path


def run_cli(*arguments):
    command = [sys.executable, "-m", "recommendation.cli", *map(str, arguments)]
    # stderr is inherited so training progress shows live; stdout carries the JSON result.
    completed = subprocess.run(command, text=True, stdout=subprocess.PIPE)
    if completed.stdout:
        print(completed.stdout, end="")
    if completed.returncode:
        raise SystemExit(completed.returncode)
    for line in reversed(completed.stdout.splitlines()):
        try:
            return json.loads(line)
        except json.JSONDecodeError:
            continue
    raise RuntimeError(f"CLI did not emit JSON: {' '.join(command)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-version", required=True)
    parser.add_argument("--input-events", type=Path, required=True)
    parser.add_argument("--from", dest="from_time", required=True)
    parser.add_argument("--to", dest="to_time", required=True)
    parser.add_argument("--observed-until", required=True)
    parser.add_argument("--config", default="configs/recommendation.yaml")
    parser.add_argument("--activate", action="store_true",
                        help="activate only when evaluation meets --min-ndcg-at-20")
    parser.add_argument("--min-ndcg-at-20", type=float, default=0.0)
    parser.add_argument("--postgres-dsn")
    args = parser.parse_args()
    if not 0.0 <= args.min_ndcg_at_20 <= 1.0:
        parser.error("--min-ndcg-at-20 must be between 0 and 1")
    if not args.input_events.is_file():
        parser.error(f"event input absent: {args.input_events}")
    common = ("--config", args.config, "--dataset-version", args.dataset_version)
    lakehouse = Path(os.environ.get("ECOMMERCE_LAKEHOUSE_ROOT", "lakehouse"))
    dataset_folder = lakehouse / "gold_ml" / "replay" / args.dataset_version
    manifest_path = dataset_folder / "manifest.json"
    if manifest_path.exists():
        state = json.loads(manifest_path.read_text()).get("state")
        if state not in {"REPLAYED", "LABELED"}:
            raise RuntimeError(f"existing dataset is not usable: {dataset_folder} ({state})")
        replay = {"status": "reused", "dataset": str(dataset_folder), "state": state}
    else:
        replay = run_cli("replay", *common, "--input-events", args.input_events,
                         "--from", args.from_time, "--to", args.to_time,
                         "--observed-until", args.observed_until)
        state = "REPLAYED"
    labeled = (run_cli("finalize-labels", *common) if state == "REPLAYED"
               else {"status": "reused", "dataset": str(dataset_folder), "state": "LABELED"})
    model = run_cli("train", *common)
    version = model["model_version"]
    metrics = run_cli("evaluate", *common, "--model-version", version)
    calibration = run_cli("calibrate", *common, "--model-version", version)
    ndcg = metrics.get("ndcg@20")
    summary = {"dataset": args.dataset_version, "replay": replay,
               "labeled": labeled, "model": model, "metrics": metrics, "calibration": calibration,
               "activated": False}
    if args.activate:
        if ndcg is None or ndcg < args.min_ndcg_at_20:
            raise RuntimeError(f"model withheld: ndcg@20={ndcg} below {args.min_ndcg_at_20}")
        activation = ["activate-model", *common, "--model-version", version]
        if args.postgres_dsn:
            activation.extend(("--postgres-dsn", args.postgres_dsn))
        summary["activation"] = run_cli(*activation)
        summary["activated"] = True
    print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    main()

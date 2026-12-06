"""System facts for the demo: component status, lakehouse sizes and the model report."""
import json
import os
import socket
import subprocess
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg
from fastapi import APIRouter, HTTPException
from psycopg.rows import dict_row

from .realtime import DSN

ROOT = Path(__file__).resolve().parent.parent
LAKE = Path(os.environ.get("ECOMMERCE_LAKEHOUSE_ROOT", ROOT / "lakehouse"))
MODELS = Path(os.environ.get("RECO_MODEL_ROOT", ROOT / "models" / "recommendation"))
RECO_API = os.environ.get("RECO_API_URL", "http://127.0.0.1:8000")
FLINK = os.environ.get("FLINK_URL", "http://127.0.0.1:8081")

router = APIRouter()


def _port(host, port):
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


def _http(url, timeout=1.5):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return json.loads(response.read() or b"null")
    except Exception:
        return None


def _running(pattern):
    """True when a process whose command line contains `pattern` exists."""
    try:
        out = subprocess.run(["pgrep", "-f", pattern], capture_output=True, text=True, timeout=2).stdout.split()
    except Exception:
        return False
    return any(pid != str(os.getpid()) for pid in out)


def _query(sql, params=None):
    with psycopg.connect(DSN, row_factory=dict_row, connect_timeout=2) as conn:
        return conn.execute(sql, params or {}).fetchall()


def _component(key, name, group, check, hint):
    try:
        ok, detail = check()
    except Exception as exc:
        ok, detail = False, str(exc).splitlines()[0][:120]
    return {"key": key, "name": name, "group": group, "up": bool(ok), "detail": detail, "hint": hint}


def _postgres():
    row = _query("SELECT now() AS t")
    return bool(row), "kết nối được"


def _flink():
    data = _http(FLINK + "/jobs/overview")
    if data is None:
        return False, "không kết nối được cổng 8081"
    jobs = [j for j in data.get("jobs", []) if j.get("state") == "RUNNING"]
    return bool(jobs), f"{len(jobs)} job đang chạy" if jobs else "chưa có job nào chạy"


def _reco_api():
    data = _http(RECO_API + "/health/ready")
    return data is not None, "sẵn sàng" if data is not None else "chưa chạy"


def _model():
    row = _query("SELECT active_model, active_bundle, data_as_of FROM reco_control WHERE singleton=true")
    if not row or not row[0]["active_model"]:
        return False, "chưa kích hoạt model"
    return True, row[0]["active_model"]


def _bundle():
    row = _query("SELECT active_bundle, active_index FROM reco_control WHERE singleton=true")
    if not row or not row[0]["active_bundle"]:
        return False, "chưa nạp gói đặc trưng vào PostgreSQL"
    return True, "bundle " + str(row[0]["active_bundle"])[:8] + (" + chỉ mục láng giềng" if row[0]["active_index"] else "")


CHECKS = [
    ("oracle", "Oracle (nguồn giao dịch)", "ingest", lambda: (_port("127.0.0.1", 1521), "cổng 1521"),
     "docker compose --profile oracle up -d oracle"),
    ("kafka", "Kafka", "ingest", lambda: (_port("127.0.0.1", 9092), "cổng 9092"), "docker compose up -d kafka"),
    ("relay", "Relay outbox → Kafka", "ingest",
     lambda: (_running("producer.oracle_producer"), "tiến trình producer.oracle_producer"),
     "bash scripts/mode.sh demo"),
    ("flink", "Flink (CEP + cửa sổ)", "realtime", _flink, "bash scripts/mode.sh demo"),
    ("postgres", "PostgreSQL", "serving", _postgres, "docker compose up -d postgres"),
    ("grafana", "Grafana", "realtime", lambda: (_port("127.0.0.1", 3000), "cổng 3000"), "bash scripts/mode.sh demo"),
    ("spark", "Spark streaming (lakehouse)", "batch",
     lambda: (_running("run_pipeline.sh") or _running("silver_ingestion"), "tiến trình run_pipeline"),
     "bash scripts/mode.sh backfill"),
    ("reco_api", "API gợi ý", "serving", _reco_api, "python -m recommendation.cli serve"),
    ("bundle", "Gói đặc trưng (bundle + chỉ mục)", "serving", _bundle,
     "python -m recommendation.cli materialize ... (xem README)"),
    ("ui", "Trang demo", "serving", lambda: (True, "đang phục vụ chính trang này"), ""),
    ("model", "Model đang kích hoạt", "serving", _model, "python -m recommendation.cli activate-model ..."),
    ("worker", "Worker sự kiện gợi ý", "serving",
     lambda: (_running("recommendation.online_consumer"), "tiến trình online_consumer"),
     "python -m recommendation.online_consumer"),
]


@router.get("/api/status")
def status():
    with ThreadPoolExecutor(max_workers=len(CHECKS)) as pool:
        components = list(pool.map(lambda c: _component(c[0], c[1], c[2], c[3], c[4]), CHECKS))
    by_key = {c["key"]: c for c in components}
    mode = "demo" if by_key["flink"]["up"] else "backfill" if by_key["spark"]["up"] else "idle"
    # Flink+Grafana and Spark never run together (RAM): the idle side is switched off on purpose.
    idle = {"demo": ("spark",), "backfill": ("flink", "grafana", "relay")}.get(mode, ())
    for key in idle:
        if not by_key[key]["up"]:
            by_key[key]["standby"] = True
            by_key[key]["detail"] = "tắt có chủ đích: " + ("đang ở chế độ demo, Spark nhường RAM cho Flink" if mode == "demo"
                                                           else "đang ở chế độ backfill, nhường RAM cho Spark")
    memory = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            key, value = line.split(":", 1)
            if key in ("MemTotal", "MemAvailable"):
                memory[key] = int(value.split()[0]) // 1024
    except OSError:
        pass
    return {"mode": mode, "components": components, "memory_mb": memory}


def delta_rows(path):
    """Row and file counts from the Delta log (no Spark needed)."""
    log = Path(path) / "_delta_log"
    live = {}
    for entry in sorted(log.glob("*.json")):
        for line in entry.read_text().splitlines():
            action = json.loads(line)
            if "add" in action:
                stats = json.loads(action["add"].get("stats") or "{}")
                live[action["add"]["path"]] = (stats.get("numRecords") or 0, action["add"].get("size") or 0)
            elif "remove" in action:
                live.pop(action["remove"]["path"], None)
    return {"rows": sum(v[0] for v in live.values()), "files": len(live), "bytes": sum(v[1] for v in live.values())}


def _folder_bytes(path):
    return sum(p.stat().st_size for p in Path(path).rglob("*") if p.is_file())


@router.get("/api/lakehouse")
def lakehouse():
    tables = []
    for layer in sorted(p for p in LAKE.glob("*") if p.is_dir() and p.name != "gold_ml"):
        for table in sorted(p for p in layer.glob("*") if p.is_dir()):
            entry = {"layer": layer.name, "name": table.name}
            if (table / "_delta_log").is_dir():
                entry.update(delta_rows(table), format="delta")
            else:
                entry.update(format="parquet", files=sum(1 for _ in table.rglob("*.parquet")), bytes=_folder_bytes(table))
            tables.append(entry)
    gold = LAKE / "gold_ml"
    bundles = [{"id": p.name, "mb": round(_folder_bytes(p) / 1e6, 1)} for p in sorted((gold / "bundles").glob("*"))] \
        if (gold / "bundles").is_dir() else []
    indexes = [p.name for p in sorted((gold / "indexes").glob("*"))] if (gold / "indexes").is_dir() else []
    replays = []
    for folder in sorted((gold / "replay").glob("*")) if (gold / "replay").is_dir() else []:
        manifest = folder / "manifest.json"
        if manifest.is_file():
            data = json.loads(manifest.read_text())
            replays.append({"id": folder.name, "queries": data.get("queries"), "rows": data.get("candidate_rows"),
                            "state": data.get("state")})
    database = {}
    try:
        for key, sql in (("reco_product", "reco_product"), ("reco_user_profile", "reco_user_profile"),
                         ("reco_rt_session", "reco_rt_session"), ("rt_payment_minute", "rt_payment_minute"),
                         ("fraud_alerts", "fraud_alerts")):
            database[key] = _query(f"SELECT count(*) AS n FROM {sql}")[0]["n"]
        control = _query("SELECT active_bundle, active_index, active_model, data_as_of FROM reco_control WHERE singleton=true")
        database["control"] = control[0] if control else None
    except psycopg.Error as exc:
        database["error"] = str(exc).splitlines()[0]
    return {"tables": tables, "bundles": bundles, "indexes": indexes, "replays": replays, "database": database}


def _json(path):
    return json.loads(path.read_text()) if path.is_file() else None


@router.get("/api/model-report")
def model_report(model: str | None = None):
    versions = sorted(p.name for p in MODELS.glob("*") if (p / "manifest.json").is_file()) if MODELS.is_dir() else []
    if model is None:
        try:
            row = _query("SELECT active_model FROM reco_control WHERE singleton=true")
            model = row[0]["active_model"] if row else None
        except psycopg.Error:
            model = None
    if not model or model not in versions:
        raise HTTPException(404, "chưa có model để báo cáo")
    folder = MODELS / model
    manifest = _json(folder / "manifest.json")
    manifest.pop("feature_order", None)
    evaluation = _json(folder / "evaluation.json")
    return {"model": model, "versions": versions, "manifest": manifest,
            "training": _json(folder / "training_log.json"),
            "evaluation": evaluation["metrics"] if evaluation else None,
            "calibration": _json(folder / "calibration.json")}

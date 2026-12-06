"""The Flink job hard-codes session numbers that also live in the YAML config.

The Java job cannot read configs/recommendation.yaml, so the same values are
written twice. If someone changes only one side, Python and Flink would
sessionize differently without any error. This test fails on that drift.
"""
import re
from pathlib import Path

from recommendation.config import load_config

ROOT = Path(__file__).resolve().parents[2]
JAVA = ROOT / "flink-recommendation" / "src" / "main" / "java" / "ecommerce" / "recommendation" / "SessionOperator.java"


def _java_constant(name):
    source = JAVA.read_text(encoding="utf-8")
    match = re.search(rf"static final long {name}\s*=\s*([^;]+);", source)
    assert match, f"{name} not found in {JAVA.name}; update this test with the Java change"
    return match.group(1).strip()


def _minutes(expression):
    match = re.fullmatch(r"(\d+)\s*\*\s*60\s*\*\s*1000L", expression)
    assert match, f"unexpected form {expression!r}; expected '<n> * 60 * 1000L'"
    return int(match.group(1))


def test_flink_session_gap_matches_config():
    session = load_config()["session"]
    assert _minutes(_java_constant("GAP")) == session["gap_minutes"]


def test_flink_allowed_lateness_matches_config():
    session = load_config()["session"]
    assert _minutes(_java_constant("LATENESS")) == session["allowed_lateness_minutes"]


def test_flink_snapshot_interval_matches_config():
    session = load_config()["session"]
    match = re.fullmatch(r"(\d+)L", _java_constant("EMIT_EVERY"))
    assert match, "EMIT_EVERY should be written as '<milliseconds>L'"
    assert int(match.group(1)) == session["snapshot_interval_seconds"] * 1000

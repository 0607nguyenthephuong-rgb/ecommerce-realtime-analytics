"""Pytest wrappers around the script-style checks kept in this folder.

Running the files directly still works; these wrappers only make
``pytest tests/`` execute them in one go.
"""

from tests.test_gold_pipeline import run as run_gold
from tests.test_oracle_payments import main as run_oracle
from tests.test_silver_pipeline import main as run_silver


def test_oracle_payments():
    run_oracle()


def test_silver_pipeline():
    run_silver()


def test_gold_pipeline():
    run_gold()

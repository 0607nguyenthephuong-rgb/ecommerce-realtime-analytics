import json

import pytest

from recommendation import scheduler


def run_serve(monkeypatch, outcomes, **kwargs):
    """Drive serve() with scripted cycle() results; return the sleeps requested."""
    calls, sleeps = iter(outcomes), []
    stop_after = kwargs.pop("stop_after", 1)

    def fake_cycle(*args, **kw):
        outcome = next(calls)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    class Stop(Exception):
        pass

    def fake_sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) >= stop_after:
            raise Stop

    monkeypatch.setattr(scheduler, "cycle", fake_cycle)
    monkeypatch.setattr(scheduler.time, "sleep", fake_sleep)
    with pytest.raises((Stop, StopIteration, RuntimeError)):
        scheduler.serve("cfg", "root", "frontier", "dsn", interval_minutes=60, **kwargs)
    return sleeps


def test_backlog_is_worked_off_without_sleeping(monkeypatch):
    published = {"status": "published"}
    sleeps = run_serve(monkeypatch, [published, published, published, {"status": "caught_up"}])
    assert sleeps == [3600]  # slept once, only after catching up


def test_failed_cycle_is_retried_then_raised(monkeypatch):
    sleeps = run_serve(monkeypatch, [RuntimeError("down")] * 5, max_failures=3, stop_after=10)
    assert sleeps == [120, 240]  # growing delay; third failure is raised


def test_command_reports_cli_error(monkeypatch):
    class Result:
        returncode, stdout = 1, ""
        stderr = json.dumps({"error": "FileNotFoundError", "detail": "no bundle"}) + "\n"

    monkeypatch.setattr(scheduler.subprocess, "run", lambda *a, **k: Result())
    with pytest.raises(RuntimeError, match="no bundle"):
        scheduler._command("refresh")

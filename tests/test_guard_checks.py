from datetime import date, datetime, timezone

import pytest

from app.core.fingerprint import to_finding
from app.guard import expected
from app.guard.checks import CronHealth, Freshness
from app.guard.core import Check, Expected, Load, Rule, RunContext, Target
from app.guard.runner import run_target
from tests.fakes import FakeDB


def _run(check, rows, now):
    s = {name: setting.default for name, setting in check.settings.items()}
    return check.run(RunContext(now), FakeDB(rows=rows), s)


def test_freshness_follows_holidays_and_sla_hour_with_one_fingerprint():
    check, stale = Freshness("idx_daily_data"), {"idx_daily_data": [{"date": "2026-03-17"}]}
    before_sla_after_lebaran = datetime(2026, 3, 25, 5, tzinfo=timezone.utc)
    assert _run(check, stale, before_sla_after_lebaran)[1] == []
    late = [_run(check, stale, datetime(2026, 3, d, 14, tzinfo=timezone.utc))[1][0] for d in (25, 26)]
    assert to_finding("t", late[0])["fingerprint"] == to_finding("t", late[1])["fingerprint"]


def test_cron_health_flags_missed_failed_and_unparseable_jobs():
    now = datetime(2026, 11, 27, 12, tzinfo=timezone.utc)
    jobs = [
        {"jobid": 1, "jobname": "ok", "schedule": "0 * * * *", "active": True, "last_start": "2026-11-27T10:59:00+00:00", "last_status": "succeeded"},
        {"jobid": 8, "jobname": "silent", "schedule": "0 2 * * *", "active": True, "last_start": None, "last_status": None},
        {"jobid": 9, "jobname": "broke", "schedule": "0 * * * *", "active": True, "last_start": "2026-11-27T10:59:00+00:00", "last_status": "failed"},
        {"jobid": 10, "jobname": "fast", "schedule": "30 seconds", "active": True, "last_start": None, "last_status": None},
        {"jobid": 11, "jobname": "off", "schedule": "0 2 * * *", "active": False, "last_start": None, "last_status": None},
    ]
    _, found = _run(CronHealth(), {"guard_cron_status": jobs}, now)
    assert sorted((f["id"], f["type"]) for f in found) == [
        (8, "cron.no_recent_run"), (9, "cron.failed"), (10, "cron.unparsed_schedule")]


class Boom(Check):
    name = "boom"

    def run(self, ctx, db, s):
        raise RuntimeError("x")


class Late(Check):
    def __init__(self, name):
        self.name = name

    def run(self, ctx, db, s):
        return 5, [{"type": "late", "field": "t.date", "message": "late"}]


@pytest.mark.asyncio
async def test_run_target_records_error_skip_and_configured_severity():
    db = FakeDB(rows={"guard_setting": [
        {"target": "t", "check_name": "late", "name": "severity", "value": "WARN"},
        {"target": "t", "check_name": "off", "name": "enabled", "value": False},
    ]})
    result = await run_target(db, Target("t", 1, "o", (), (Boom(), Late("late"), Late("off"))))
    assert {c["check_name"]: c["status"] for c in result["checks"]} == {"boom": "ERROR", "late": "WARN", "off": "SKIPPED"}
    assert result["status"] == "error" and [a["severity"] for a in result["anomalies"]] == ["WARN"]
    assert [c["check_name"] for c in db.ops_for("guard_run", "insert")[0]["checks"]] == ["boom", "late", "off"]


@pytest.mark.asyncio
async def test_expected_findings_are_suppressed_and_empty_loads_are_no_data(monkeypatch):
    monkeypatch.setattr(expected, "load", lambda db: (Expected("t", "rows", (("symbol", "OK.JK"),), "by design",
                                                               "o", date(2099, 1, 1)),))
    found = Rule("rows", {"r": Load("x", "symbol")}, lambda data, ctx, s: [
        {"symbol": r["symbol"], "message": "m"} for r in data["r"]])
    empty = Rule("empty", {"e": Load("y", "symbol")}, lambda data, ctx, s: [])
    db = FakeDB(rows={"x": [{"symbol": "OK.JK"}]})
    result = await run_target(db, Target("t", 1, "o", (), (found, empty)), store=False)
    by = {c["check_name"]: c for c in result["checks"]}
    assert (by["rows"]["status"], by["rows"]["suppressed"]) == ("PASS", 1)
    assert by["empty"]["status"] == "NO_DATA" and result["status"] == "error"

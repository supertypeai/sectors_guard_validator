from datetime import datetime, timedelta, timezone

import pytest

from app.core import persist
from app.guard import alerts
from app.guard.lifecycle import plan
from tests.fakes import FakeDB

NOW = datetime(2026, 11, 27, tzinfo=timezone.utc)


def f(fp, sev="FAIL"):
    return fp, {"fingerprint": fp, "severity": sev, "message": fp}


def resolved(days, clean):
    return {"state": "resolved", "clean_runs": clean, "resolved_at": (NOW - timedelta(days=days)).isoformat()}


def test_lifecycle_states_and_alerts():
    findings = dict([f("new"), f("acked"), f("back", "WARN"), f("hand_back"), f("old_back"), f("muted")])
    special = {
        "acked": {"state": "acknowledged"},
        "back": resolved(3, 2),
        "hand_back": resolved(3, 0),
        "old_back": resolved(30, 2),
        "muted": {"state": "open", "muted_until": (NOW + timedelta(days=2)).isoformat()},
    }
    p = plan(findings, special, active={"acked", "muted"}, now=NOW)
    rows = {r["fingerprint"]: (r["state"], r["severity"]) for r in p.upserts}
    assert rows["acked"] == ("acknowledged", "FAIL")
    assert rows["back"] == ("regressed", "FAIL")
    assert rows["hand_back"] == ("open", "FAIL") and rows["old_back"] == ("open", "FAIL")
    assert sorted(r["fingerprint"] for r in p.alertable) == ["back", "hand_back", "new", "old_back"]
    assert plan(dict([f("x")]), {}, active=None, now=NOW).alertable == []


@pytest.mark.parametrize("extra,updates", [({"full_scan": True}, 2), ({}, 0), ({"full_scan": True, "status": "error"}, 0)])
def test_only_full_successful_scans_auto_resolve(extra, updates):
    db = FakeDB()
    persist.record_run(db, {"table_name": "t", "status": "flagged", "total_rows": 5,
                            "anomalies": [{"type": "x", "symbol": "S", "severity": "flagged", "message": "m"}], **extra})
    assert len(db.ops_for("guard_finding", "update")) == updates


def test_alert_cap_holds_back_and_records(monkeypatch):
    posted = []
    monkeypatch.setattr(alerts, "post", lambda text, report=None: posted.append(text) or True)
    db = FakeDB(rows={"guard_alert": [{}, {}, {}]})
    alerts.notify(db, "t", [{"fingerprint": "a", "check_name": "c", "message": "m"}])
    assert posted == [] and db.ops_for("guard_alert", "insert")[0]["delivered"] is False

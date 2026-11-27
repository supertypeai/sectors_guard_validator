from datetime import datetime, timezone

from app.api import guard_router as gr
from app.guard import views
from tests.fakes import FakeDB


def test_bulk_snooze_updates_once_and_logs_one_event(client, auth_header, monkeypatch):
    row = {"target": "t", "check_name": "c", "message": "m", "state": "open", "ack_by": None}
    db = FakeDB(rows={"guard_finding": [{**row, "fingerprint": "a"}, {**row, "fingerprint": "b"},
                                        {**row, "fingerprint": "r", "state": "resolved"}]})
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    body = {"actor": "ana", "action": "snooze", "fingerprints": ["a", "b", "r"], "note": "vendor late", "days": 7}
    assert client.post("/api/guard/findings/bulk", json={**body, "days": 40}, headers=auth_header).status_code == 422
    assert client.post("/api/guard/findings/bulk", json={**body, "note": " "}, headers=auth_header).status_code == 422
    r = client.post("/api/guard/findings/bulk", json=body, headers=auth_header)
    assert r.status_code == 200 and r.json()["skipped"] == ["r"]
    [update] = db.ops_for("guard_finding", "update")
    assert set(update) == {"muted_until", "snooze_reason"}
    [event] = db.ops_for("guard_event", "insert")
    assert event["action"] == "snooze" and event["fingerprints"] == ["a", "b"] and event["target"] == "t"
    assert event["detail"]["prior"]["a"] == {"muted_until": None, "snooze_reason": None}
    assert event["detail"]["via"] == "ui"


def test_next_runs_respect_hours_and_weekdays():
    sunday_23_wib = datetime(2026, 11, 29, 16, 0, tzinfo=timezone.utc)
    slots = {s["at"][11:13]: s["targets"] for s in views.next_runs(sunday_23_wib, 8)}
    assert "reporting_cadence" in slots["06"] and "dividends" not in slots["06"]


def test_exception_validation_and_event(client, auth_header, monkeypatch):
    db = FakeDB(rows={"guard_exception": [{"id": 1}]})
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    body = {"actor": "ana", "target": "financials_annual", "check": "negative_debt",
            "match": {"symbol": "X.JK"}, "reason": "restated", "expires": "2027-05-01"}
    post = lambda b: client.post("/api/guard/exceptions", json=b, headers=auth_header).status_code
    assert post({**body, "check": "nope"}) == 404
    assert post({**body, "expires": "2020-01-01"}) == 422
    assert post({**body, "match": {}}) == 422
    assert post({**body, "match": {"close": 0}}) == 422
    assert post(body) == 200
    assert db.ops_for("guard_event", "insert")[0]["action"] == "exception_add"

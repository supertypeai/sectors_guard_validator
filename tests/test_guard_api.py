from datetime import datetime, timezone

from app.api import guard_router as gr
from app.guard import corrections, views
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


def test_resolve_with_correction_validates_first_then_records_it(client, auth_header, monkeypatch):
    row = {"target": "filings", "check_name": "c", "message": "m", "state": "open", "ack_by": None}
    db = FakeDB(rows={"guard_finding": [{**row, "fingerprint": "a"}], "guard_event": [{"id": 5}],
                      "guard_correction": [{"id": 11}]})
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    fix = {"item": "Insider trading", "particulars": "Duplicated filing", "pre_value": "2", "post_value": "1"}
    body = {"actor": "ana", "action": "resolve", "fingerprints": ["a"]}
    post = lambda **b: client.post("/api/guard/findings/bulk", json={**body, **b}, headers=auth_header)
    assert post(correction={**fix, "source": "ftp://x"}).status_code == 422
    assert post(action="ack", correction=fix).status_code == 422
    assert not db.ops_for("guard_finding", "update")
    r = post(correction=fix)
    assert r.status_code == 200 and r.json()["correction_id"] == 11
    [saved] = db.ops_for("guard_correction", "insert")
    assert saved["fingerprints"] == ["a"] and saved["market"] == "IDX" and saved["event_id"] == 5
    [event] = db.ops_for("guard_event", "insert")
    assert event["detail"]["correction"] is True and "Duplicated filing" in event["summary"]


def test_withdraw_skips_partly_undone_corrections():
    db = FakeDB(rows={"guard_correction": [{"id": 1, "fingerprints": ["a"]}, {"id": 2, "fingerprints": ["a", "b"]}]})
    corrections.withdraw(db, 5, {"a"}, datetime(2026, 12, 16, tzinfo=timezone.utc))
    [update] = [ops for t, ops in db.calls if t == "guard_correction" and ops[0][0] == "update"]
    assert ("eq", ("id", 1), {}) in update


def test_inbox_threads_reports_into_boxes(client, auth_header, monkeypatch):
    base = {"target": "general", "key": {}, "period": None, "severity": "WARN", "first_seen": "2026-11-20T00:00:00+00:00",
            "muted_until": None, "snooze_reason": None, "ack_by": None, "ack_at": None, "ack_note": None,
            "resolved_at": None}
    findings = [{**base, "fingerprint": "a", "state": "open", "message": "BBCA volume 10x"},
                {**base, "fingerprint": "b", "state": "acknowledged", "message": "TLKM dividend", "ack_by": "Budi"}]
    log = [{"id": 1, "at": "2026-11-20T00:00:00+00:00", "actor": "Ana", "action": "report", "summary": "",
            "detail": {"details": "seen on the stock page", "via": "mcp"}, "fingerprints": ["a"]},
           {"id": 2, "at": "2026-11-21T00:00:00+00:00", "actor": "Budi", "action": "comment", "summary": "",
            "detail": {"text": "checking"}, "fingerprints": ["a"]}]
    db = FakeDB(rows={"guard_finding": findings, "guard_event": log})
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    get = lambda **p: client.get("/api/guard/inbox", params=p, headers=auth_header).json()
    r = get(box="new")
    [item] = r["items"]
    assert (item["reporter"], item["via"], item["comments"]) == ("Ana", "mcp", 1)
    assert item["last_activity"]["actor"] == "Budi" and r["counts"]["in_progress"] == 1
    assert [i["fingerprint"] for i in get(box="all", mine="budi")["items"]] == ["b"]
    assert client.get("/api/guard/inbox", params={"box": "x"}, headers=auth_header).status_code == 422


def test_findings_hide_reported_unless_asked(client, auth_header, monkeypatch):
    db = FakeDB(rows={"guard_finding": []})
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    get = lambda **p: client.get("/api/guard/findings", params=p, headers=auth_header)
    get()
    get(source="reported")
    get(source="all")
    assert db.ops_for("guard_finding", "neq") == ["check_name"]
    assert db.ops_for("guard_finding", "eq") == ["check_name"]
    assert get(source="x").status_code == 422


def test_next_runs_respect_hours_and_weekdays():
    sunday_23_wib = datetime(2026, 11, 29, 16, 0, tzinfo=timezone.utc)
    slots = {s["at"][11:13]: s["targets"] for s in views.next_runs(sunday_23_wib, 8)}
    assert "reporting_cadence" in slots["06"] and "dividends" not in slots["06"]


def test_exception_validation_and_event(client, auth_header, monkeypatch):
    db = FakeDB()
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    body = {"actor": "ana", "target": "financials_annual", "check": "negative_debt",
            "match": {"symbol": "X.JK"}, "reason": "restated", "expires": "2027-05-01"}
    post = lambda b: client.post("/api/guard/exceptions", json=b, headers=auth_header).status_code
    assert post({**body, "check": "nope"}) == 404
    assert post({**body, "expires": "2020-01-01"}) == 422
    assert post({**body, "match": {}}) == 422
    assert post({**body, "match": {"close": 0}}) == 422
    assert post(body) == 200 and post(body) == 200
    stored = db.ops_for("guard_setting", "upsert")
    assert stored[0]["kind"] == "exception" and stored[0]["name"] == stored[1]["name"]
    assert db.ops_for("guard_event", "insert")[0]["action"] == "exception_add"

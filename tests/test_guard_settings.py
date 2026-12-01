from app.api import guard_router as gr
from tests.fakes import FakeDB


def test_setting_range_enforced_and_audited(client, auth_header, monkeypatch):
    db = FakeDB(rows={"guard_setting": [{"value": 35.0}]})
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    body = {"actor": "ana", "target": "idx_daily_data", "check": "price_move", "name": "max_abs_pct"}
    assert client.put("/api/guard/settings", json={**body, "value": 9000}, headers=auth_header).status_code == 422
    assert client.put("/api/guard/settings", json={**body, "actor": " ", "value": 40}, headers=auth_header).status_code == 422
    assert client.put("/api/guard/settings", json={**body, "value": 40}, headers=auth_header).status_code == 200
    saved = db.ops_for("guard_setting", "upsert")
    assert len(saved) == 1 and saved[0]["kind"] == "check" and saved[0]["value"] == 40.0
    event = db.ops_for("guard_event", "insert")
    assert len(event) == 1 and event[0]["detail"]["old"] == 35.0 and event[0]["detail"]["new"] == 40.0

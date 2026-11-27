from app.api import guard_router as gr
from tests.fakes import FakeDB


def test_setting_range_enforced_and_audited(client, auth_header, monkeypatch):
    db = FakeDB(rows={"guard_setting": [{"value": 35.0}]})
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    body = {"actor": "ana", "target": "idx_daily_data", "check": "price_move", "name": "max_abs_pct"}
    assert client.put("/api/guard/settings", json={**body, "value": 9000}, headers=auth_header).status_code == 422
    assert client.put("/api/guard/settings", json={**body, "actor": " ", "value": 40}, headers=auth_header).status_code == 422
    assert client.put("/api/guard/settings", json={**body, "value": 40}, headers=auth_header).status_code == 200
    audit = db.ops_for("guard_setting_audit", "insert")
    assert len(audit) == 1 and audit[0]["old_value"] == 35.0 and audit[0]["new_value"] == 40.0

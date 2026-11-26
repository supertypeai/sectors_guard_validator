import app.api.routes as routes
from tests.fakes import FakeDB


def test_guard_group_route_stores_both_and_emails_parent(client, auth_header, monkeypatch):
    db, emailed = FakeDB(), []

    class Guard:
        async def validate(self, only=None):
            return {"status": "flagged", "anomalies_count": 1, "total_rows": 3, "validation_timestamp": "t",
                    "anomalies": [{"type": "x", "message": f"group {only}", "severity": "flagged"}]}

    class Email:
        async def notify_validation_complete(self, name, result, send_email):
            emailed.append(name)

    monkeypatch.setitem(routes.GUARD_VALIDATORS, "sgx_agm_guard", Guard)
    monkeypatch.setattr(routes, "get_supabase_client", lambda: db)
    monkeypatch.setattr(routes, "EmailHelper", Email)

    assert client.post("/api/validation/run/sgx-agm-guard/enums", headers=auth_header).status_code == 200
    assert db.ops_for("validation_results", "insert")[0]["table_name"] == "sgx_agm_guard_enums"
    assert db.ops_for("guard_run", "insert")[0]["target"] == "sgx_agm_guard_enums"
    assert emailed == ["sgx_agm_guard"]

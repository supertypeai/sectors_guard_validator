import json

from app.api import guard_router as gr
from tests.fakes import FakeDB


def rpc(client, auth_header, method, params=None, id_=1):
    body = {"jsonrpc": "2.0", "method": method, **({"id": id_} if id_ is not None else {}), "params": params or {}}
    return client.post("/mcp", json=body, headers=auth_header)


def test_mcp_handshake_tools_and_attributed_writes(client, auth_header, monkeypatch):
    db = FakeDB(rows={"guard_finding": [{"fingerprint": "a", "target": "t", "check_name": "c", "message": "m"}]})
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    assert client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"}).status_code == 401

    init = rpc(client, auth_header, "initialize", {"protocolVersion": "2025-06-18"}).json()["result"]
    assert init["protocolVersion"] == "2025-06-18" and "tools" in init["capabilities"]
    assert rpc(client, auth_header, "notifications/initialized", id_=None).status_code == 202
    assert rpc(client, auth_header, "server/discover").json()["error"]["code"] == -32601

    tools = {t["name"]: t for t in rpc(client, auth_header, "tools/list").json()["result"]["tools"]}
    assert tools["list_findings"]["annotations"]["readOnlyHint"] is True
    assert tools["delete_exception"]["annotations"]["destructiveHint"] is True
    assert "actor" in tools["update_findings"]["inputSchema"]["required"]

    call = lambda args: rpc(client, auth_header, "tools/call", {"name": "update_findings", "arguments": args}).json()["result"]
    args = {"actor": "ana", "action": "snooze", "fingerprints": ["a"], "note": "vendor late", "days": 7}
    assert call({**args, "days": 40})["isError"] and call({**args, "note": " "})["isError"]
    ok = call(args)
    assert not ok["isError"] and json.loads(ok["content"][0]["text"]) == {"updated": 1}
    [event] = db.ops_for("guard_event", "insert")
    assert event["actor"] == "ana via Claude" and event["action"] == "snooze"

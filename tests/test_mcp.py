from app.api import guard_router as gr
from tests.fakes import FakeDB


def rpc(client, auth_header, method, params=None, id_=1):
    body = {"jsonrpc": "2.0", "method": method, **({"id": id_} if id_ is not None else {}), "params": params or {}}
    return client.post("/mcp", json=body, headers=auth_header)


def test_mcp_handshake_tools_prompts_and_tracked_writes(client, auth_header, monkeypatch):
    db = FakeDB(rows={"guard_finding": [{"fingerprint": "a", "target": "t", "check_name": "c", "message": "m",
                                         "state": "open"}]})
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    assert client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"}).status_code == 401

    init = rpc(client, auth_header, "initialize", {"protocolVersion": "2025-06-18"}).json()["result"]
    assert init["protocolVersion"] == "2025-06-18" and {"tools", "prompts"} <= set(init["capabilities"])
    assert rpc(client, auth_header, "notifications/initialized", id_=None).status_code == 202
    assert rpc(client, auth_header, "server/discover").json()["error"]["code"] == -32601

    tools = {t["name"]: t for t in rpc(client, auth_header, "tools/list").json()["result"]["tools"]}
    assert tools["whats_changed"]["annotations"]["readOnlyHint"] is True
    assert tools["delete_exception"]["annotations"]["destructiveHint"] is True
    assert "actor" in tools["report_issue"]["inputSchema"]["required"]
    prompt = rpc(client, auth_header, "prompts/get", {"name": "investigate_finding",
                                                      "arguments": {"fingerprint": "abc"}}).json()["result"]
    assert "abc" in prompt["messages"][0]["content"]["text"]
    assert rpc(client, auth_header, "prompts/get", {"name": "investigate_finding"}).json()["error"]["code"] == -32602

    call = lambda args: rpc(client, auth_header, "tools/call", {"name": "update_findings", "arguments": args}).json()["result"]
    args = {"actor": "ana", "action": "snooze", "fingerprints": ["a"], "note": "vendor late", "days": 7}
    assert call({**args, "days": 40})["isError"] and call({**args, "note": " "})["isError"]
    assert not call(args)["isError"]
    [event] = db.ops_for("guard_event", "insert")
    assert event["actor"] == "ana" and event["detail"]["via"] == "mcp"


def test_mcp_resolves_with_a_correction_and_lists_them(client, auth_header, monkeypatch):
    db = FakeDB(rows={"guard_finding": [{"fingerprint": "a", "target": "filings", "check_name": "c", "message": "m",
                                         "state": "open"}],
                      "guard_event": [{"id": 5}],
                      "guard_correction": [{"id": 11, "fingerprints": ["a"], "item": "Insider trading"}]})
    monkeypatch.setattr(gr, "get_supabase_client", lambda: db)
    call = lambda name, args: rpc(client, auth_header, "tools/call", {"name": name, "arguments": args}).json()["result"]
    fix = {"item": "Insider trading", "particulars": "Duplicated filing", "pre_value": "2", "post_value": "1",
           "treatment_date": "2026-12-16"}
    resolve = {"actor": "ana", "action": "resolve", "fingerprints": ["a"]}
    assert call("update_findings", {**resolve, "correction": {**fix, "item": "Price"}})["isError"]
    assert not call("update_findings", {**resolve, "correction": fix})["isError"]
    [saved] = db.ops_for("guard_correction", "insert")
    assert saved["particulars"] == "Duplicated filing" and saved["treatment_date"] == "2026-12-16"
    listed = call("list_corrections", {"visibility": "public"})
    assert not listed["isError"] and '"message": "m"' in listed["content"][0]["text"]

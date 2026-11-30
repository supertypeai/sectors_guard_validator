from collections import Counter
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from app.guard import delivery, destinations, messages
from app.guard.destinations import SendError

NOW = datetime(2026, 11, 30, 5, tzinfo=timezone.utc)


def cfgs(**over):
    out = {n: delivery.default(n) for n in ("email", "viably", "webhook")}
    for name, values in over.items():
        out[name] = {**out[name], **values}
    return out


def f(fp, sev="FAIL", state="open"):
    return {"fingerprint": fp, "severity": sev, "state": state, "check_name": "c", "message": fp}


def test_email_is_backup_unless_nothing_else_subscribes(monkeypatch):
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    assert delivery.route(cfgs(), "alert") == ["email"]
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "http://hook")
    assert delivery.route(cfgs(), "alert") == ["webhook"]
    assert delivery.route(cfgs(webhook={"enabled": False}), "alert") == ["email"]
    assert delivery.route(cfgs(webhook={"mode": "digest"}), "alert") == ["email"]
    assert delivery.route(cfgs(email={"target": {"backup": False}}), "alert") == ["email", "webhook"]
    assert delivery.backups(cfgs(), "alert", "webhook") == ["email"]


def test_alert_plan_threshold_quiet_regression_and_cap():
    c = cfgs(webhook={"enabled": False}, viably={"enabled": True, "min_severity": "WARN"},
             email={"target": {"backup": False}})
    last = {("viably", "seen"): NOW - timedelta(days=2), ("viably", "back"): NOW - timedelta(days=2),
            ("viably", "flap"): NOW - timedelta(hours=3)}
    findings = [f("new"), f("warn", "WARN"), f("seen"), f("back", state="regressed"), f("flap", state="regressed")]
    plans = delivery.plan_alerts(c, findings, Counter(viably=3), last, NOW)
    assert [x["fingerprint"] for x in plans["email"][0]] == ["new", "seen", "back", "flap"]
    assert plans["email"][1] == "pending"
    assert [x["fingerprint"] for x in plans["viably"][0]] == ["new", "warn", "back"]
    assert plans["viably"][1] == "held"


@pytest.fixture
def sink(monkeypatch):
    out = {"updates": [], "enqueued": []}
    monkeypatch.setattr(delivery, "_update", lambda db, rid, values: out["updates"].append(values) or values)
    monkeypatch.setattr(delivery, "_enqueue", lambda db, c, rows: out["enqueued"].extend(rows))
    return out


def row(attempts=0, **extra):
    msg = messages.alert("t", [f("a")])
    return {"id": 1, "destination": "webhook", "event": "alert", "dedupe_key": "k", "message": msg.to_json(),
            "attempts": attempts, **extra}


@pytest.mark.parametrize("error,attempts,status,failover", [
    (SendError("HTTP 500"), 0, "pending", False),
    (SendError("HTTP 500"), 2, "failed", True),
    (SendError("HTTP 403", permanent=True), 0, "failed", True),
    (None, 0, "sent", False),
])
def test_retry_until_final_then_fail_over_to_backup(monkeypatch, sink, error, attempts, status, failover):
    def send(msg, cfg, key):
        if error:
            raise error
        return "ref-1"
    monkeypatch.setattr(destinations.DESTINATIONS["webhook"], "send", send)
    out = delivery.deliver(None, row(attempts), cfgs(), NOW)
    assert out["status"] == status and out["attempts"] == attempts + 1
    assert [r["destination"] for r in sink["enqueued"]] == (["email"] if failover else [])
    assert all(r["dedupe_key"] == "k:backup" for r in sink["enqueued"])


def test_manual_retry_and_tests_never_fail_over(monkeypatch, sink):
    monkeypatch.setattr(destinations.DESTINATIONS["webhook"], "send",
                        lambda *a: (_ for _ in ()).throw(SendError("HTTP 500")))
    assert delivery.deliver(None, row(), cfgs(), NOW, manual=True)["status"] == "failed"
    assert delivery.deliver(None, row(test=True), cfgs(), NOW)["status"] == "failed"
    assert sink["enqueued"] == []


class Transport:
    def __init__(self, status=200, body=None):
        self.calls, self.status, self.body = [], status, body or {"data": {}}

    def __call__(self, url, json, headers, timeout):
        self.calls.append((url, json, headers))
        return httpx.Response(self.status, json=self.body, request=httpx.Request("POST", url))


@pytest.fixture
def viably_env(monkeypatch):
    for k in ("VIABLY_API_KEY", "VIABLY_RELAY_URL", "VIABLY_RELAY_TOKEN"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("VIABLY_API_KEY", "vbl_test")
    return monkeypatch


def test_viably_relay_payload_and_rest_scope_error(viably_env):
    v, cfg = destinations.Viably(), {"target": {"channel": "C05R7CQ36KB"}}
    viably_env.setenv("VIABLY_RELAY_URL", "https://hq.viably.app/x")
    viably_env.setenv("VIABLY_RELAY_TOKEN", "relay-secret")
    t = Transport()
    viably_env.setattr(destinations.httpx, "post", t)
    v.send(messages.alert("tier1_prices", [f("a"), f("b", "WARN")]), cfg, "alert-key")
    url, body, headers = t.calls[0]
    assert url == "https://hq.viably.app/x" and headers["Authorization"] == "Bearer relay-secret"
    assert body["type"] == "devops" and body["event_id"] == "sectors-guard:alert-key"
    assert body["channels"] == ["C05R7CQ36KB"] and body["status"] == "FAIL" and body["target"] == "tier1_prices"

    denied = Transport(403, {"error": "This token lacks the issues:write scope"})
    viably_env.setattr(destinations.httpx, "post", denied)
    report = messages.reported({"fingerprint": "fp", "target": "general", "severity": "WARN", "message": "@here x"},
                               "ana", "details")
    with pytest.raises(SendError) as e:
        v.send(report, cfg, "r")
    assert e.value.permanent and str(e.value) == "HTTP 403: This token lacks the issues:write scope"
    url, body, _ = denied.calls[0]
    assert url.endswith("/create_issue") and body["channel"] == "C05R7CQ36KB" and "@" not in body["title"]


def test_viably_test_without_relay_uses_rest_and_resolves(viably_env):
    t = Transport(body={"data": {"issue": {"id": 42}}})
    viably_env.setattr(destinations.httpx, "post", t)
    ref = destinations.Viably().send(messages.test("Viably", "ana", NOW), {"target": {"channel": "C1"}}, "k")
    assert ref == "42" and [c[0].rsplit("/", 1)[1] for c in t.calls] == ["create_issue", "resolve_issue"]

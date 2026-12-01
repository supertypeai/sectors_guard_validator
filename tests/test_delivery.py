import asyncio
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


def test_backup_email_only_when_nothing_else_subscribes(monkeypatch):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "http://hook")
    assert delivery.route(cfgs(), "alert") == ["email", "webhook"]
    backup = {"target": {"backup": True}}
    assert delivery.route(cfgs(email=backup), "alert") == ["webhook"]
    assert delivery.route(cfgs(email=backup, webhook={"enabled": False}), "alert") == ["email"]
    assert delivery.route(cfgs(email=backup, webhook={"mode": "digest"}), "alert") == ["email"]
    assert delivery.backups(cfgs(email=backup), "alert", "webhook") == ["email"]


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


OWNERS = {"idx_daily_data": ["ana@x.io", "bo@x.io"], "idx_filings": ["bo@x.io"], "idx_news": []}


@pytest.fixture
def routed(monkeypatch):
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    target = {"recipients": ["team@x.io"], "backup": False, "routing": "tables"}
    out = {"rows": [], "cfgs": cfgs(email={"target": target}),
           "history": (Counter(), {}), "own": {}}
    monkeypatch.setattr(delivery, "load", lambda db, fresh=False: out["cfgs"])
    monkeypatch.setattr(delivery, "own_recipients", lambda db, fresh=False: out["own"])
    monkeypatch.setattr(delivery, "table_recipients", lambda db, fresh=False: OWNERS)
    monkeypatch.setattr(delivery, "alert_history", lambda db, fps, now, shared=(): out["history"])
    monkeypatch.setattr(delivery, "_enqueue", lambda db, rows: out["rows"].extend(rows))
    return out


def sent(rows):
    return {tuple(r["message"]["data"]["to"]): (sorted(r["fingerprints"]), r["status"]) for r in rows}


def tf(fp, target, check):
    return {**f(fp), "target": target, "check_name": check}


PRICES, FILINGS, CRON = (tf("p", "tier1_prices", "freshness:idx_daily_data"),
                         tf("q", "filings", "price_in_day_range"), tf("c", "pipeline_health", "pg_cron"))


def test_alerts_one_email_per_person_for_their_tables_and_unowned_to_shared(routed):
    delivery.enqueue_alerts(None, [("tier1_prices", [PRICES], "o"), ("filings", [FILINGS], "o"),
                                   ("pipeline_health", [CRON], "o")], NOW)
    assert sent(routed["rows"]) == {("ana@x.io",): (["p"], "pending"), ("bo@x.io",): (["p", "q"], "pending"),
                                    ("team@x.io",): (["c"], "pending")}
    assert all(r["destination"] == "email" for r in routed["rows"])


def test_alert_quiet_and_cap_are_per_person(routed):
    routed["history"] = (Counter({"email:bo@x.io": delivery.DAILY_CAP}), {("email:ana@x.io", "p"): NOW - timedelta(hours=1)})
    delivery.enqueue_alerts(None, [("tier1_prices", [PRICES], None)], NOW)
    assert sent(routed["rows"]) == {("bo@x.io",): (["p"], "held")}


def test_people_with_the_same_findings_share_one_message(routed):
    delivery.enqueue_alerts(None, [("tier1_prices", [tf("r", "tier1_prices", "freshness:idx_daily_data")], None)], NOW)
    assert sent(routed["rows"]) == {("ana@x.io", "bo@x.io"): (["r"], "pending")}


def test_a_regression_gets_its_own_alert_but_a_retried_run_dedupes(routed):
    def keys(state, now):
        routed["rows"].clear()
        delivery.enqueue_alerts(None, [("tier1_prices", [{**PRICES, "state": state}], None)], now)
        return {(r["destination"], r["dedupe_key"]) for r in routed["rows"]}

    first = keys("open", NOW)
    assert keys("open", NOW + timedelta(hours=1)) == first
    assert not keys("regressed", NOW) & first
    assert not keys("open", NOW + timedelta(days=3)) & first


def test_daily_cap_counts_alerts_planned_earlier_in_the_same_run(routed):
    routed["cfgs"]["webhook"]["enabled"] = True
    routed["history"] = (Counter(webhook=delivery.DAILY_CAP - 1), {})
    batches = [(f"t{i}", [tf(f"x{i}", f"t{i}", "c")], None) for i in range(4)]
    delivery.enqueue_alerts(None, batches, NOW)
    assert [r["status"] for r in routed["rows"] if r["destination"] == "webhook"] == ["pending", "held", "held", "held"]


def test_review_and_reported_route_by_table(routed):
    notes = [{**PRICES, "explanation": "x"}, {**CRON, "explanation": "y"}]
    delivery.publish(None, messages.review(notes), "review:h", NOW, notes, messages.review)
    assert sent(routed["rows"]) == {("ana@x.io", "bo@x.io"): (["p"], "pending"), ("team@x.io",): (["c"], "pending")}


def test_digest_full_for_shared_list_and_scoped_for_owners(routed):
    report = {"new_or_regressed_fail": [PRICES, FILINGS, CRON], "new_or_regressed_warn": [], "errored_targets": ["filings"],
              "snoozes_expired": [], "snoozes_expiring": [], "setting_changes": [],
              "open_by_target": {"filings": 1, "tier1_prices": 2}, "held_alerts": 0, "older_than_14d": 0,
              "layer2": {"ok": False, "error": "x"}, "agreement": {"reviewed": 0},
              "expected_expiring": [], "targets_ran": 3, "targets_known": 3}
    routed["cfgs"]["email"]["digest_hour"] = NOW.astimezone(delivery.WIB).hour
    delivery.enqueue_digests(None, NOW, lambda db, now: report)
    by = {tuple(r["message"]["data"]["to"]): r["message"] for r in routed["rows"]}
    assert set(by) == {("team@x.io",), ("ana@x.io",), ("bo@x.io",)}
    assert by[("team@x.io",)]["fingerprints"] == ["p", "q", "c"]
    assert by[("ana@x.io",)]["fingerprints"] == ["p"] and "Errored" not in " ".join(by[("ana@x.io",)]["lines"])
    assert by[("bo@x.io",)]["fingerprints"] == ["p", "q"] and "Errored: filings" in by[("bo@x.io",)]["lines"]


def test_shared_mode_sends_every_guard_email_only_to_the_shared_list(routed):
    routed["cfgs"]["email"]["target"] = {"recipients": ["team@x.io"], "backup": False}
    delivery.enqueue_alerts(None, [("tier1_prices", [PRICES], "o"), ("filings", [FILINGS], "o")], NOW)
    notes = [{**PRICES, "explanation": "x"}]
    delivery.publish(None, messages.review(notes), "review:h", NOW, notes, messages.review)
    assert [(r["event"], r["message"]["data"]["to"]) for r in routed["rows"]] == \
        [("alert", ["team@x.io"]), ("review", ["team@x.io"])]
    assert delivery.digest_audience(None, routed["cfgs"]["email"]) == [(((), (), ()), ["team@x.io"])]


GHA = tf("g", "github_actions", "github_actions")


@pytest.mark.parametrize("routing", ["shared", "tables"])
@pytest.mark.parametrize("own", [{}, {"github_actions": ["ops@x.io"]}])
def test_github_actions_findings_go_to_their_own_list_only_when_set(routed, routing, own):
    routed["cfgs"]["email"]["target"]["routing"] = routing
    routed["own"] = own
    delivery.enqueue_alerts(None, [("github_actions", [GHA], None), ("pipeline_health", [CRON], None)], NOW)
    gha_to = ("ops@x.io",) if own else ("team@x.io",)
    assert {to: fps for to, (fps, _) in sent(routed["rows"]).items()} == \
        ({gha_to: ["g"], ("team@x.io",): ["c"]} if own else {("team@x.io",): ["c", "g"]})
    audience = dict((tuple(p), s) for s, p in delivery.digest_audience(None, routed["cfgs"]["email"]))
    assert audience[("team@x.io",)] == ((), (), ("github_actions",) if own else ())
    if own:
        assert audience[("ops@x.io",)] == ((), ("github_actions",), ())
        report = {"new_or_regressed_fail": [GHA, CRON], "new_or_regressed_warn": [], "errored_targets": [],
                  "snoozes_expired": [], "snoozes_expiring": [], "setting_changes": [],
                  "open_by_target": {"github_actions": 1, "pipeline_health": 1}, "layer2": {"ok": False}}
        assert delivery.scoped(report, audience[("team@x.io",)])["new_or_regressed_fail"] == [CRON]
        assert delivery.scoped(report, audience[("ops@x.io",)])["new_or_regressed_fail"] == [GHA]


def test_saving_recipients_keeps_the_routing_mode():
    assert "routing" not in delivery.clean_target("email", {"recipients": ["a@x.io"]})
    assert delivery.clean_target("email", {"routing": "tables"})["routing"] == "tables"
    with pytest.raises(ValueError):
        delivery.clean_target("email", {"routing": "everyone"})


def test_legacy_emails_use_table_owners_whatever_the_guard_routing(monkeypatch):
    from app.notifications.validation_email_service import ValidationEmailService
    from tests.fakes import FakeDB
    monkeypatch.setattr(delivery, "load", lambda db, fresh=False: cfgs(email={"target": {"recipients": ["team@x.io"]}}))
    service = object.__new__(ValidationEmailService)
    service.supabase = FakeDB(rows={"validation_configs": {"email_recipients": ["ana@x.io"]}})
    assert asyncio.run(service._get_email_recipients("idx_daily_data")) == ["ana@x.io"]


def test_email_sends_to_the_addressed_people_not_the_shared_list():
    msg = delivery.addressed(messages.system("x"), ["ana@x.io"])
    assert destinations.Email.recipients({"target": {"recipients": ["team@x.io"]}}, msg) == ["ana@x.io"]
    assert destinations.Email.recipients({"target": {"recipients": ["team@x.io"]}}) == ["team@x.io"]


@pytest.fixture
def sink(monkeypatch):
    out = {"updates": [], "enqueued": []}
    monkeypatch.setattr(delivery, "_update", lambda db, rid, values: out["updates"].append(values) or values)
    monkeypatch.setattr(delivery, "_enqueue", lambda db, rows: out["enqueued"].extend(rows))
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
    out = delivery.deliver(None, row(attempts), cfgs(email={"target": {"backup": True}}), NOW)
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

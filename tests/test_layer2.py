from datetime import datetime, timezone

import pytest

from app.guard import layer2
from tests.fakes import FakeDB

EXPORTED = {"prompt_version": "p", "input_hash": "h",
            "findings": [{"fingerprint": "a", "target": "t", "check_name": "c"}, {"fingerprint": "b"}]}


def test_ingest_keeps_known_fingerprints_and_labels_and_only_writes_the_review():
    db = FakeDB()
    notes = [{"fingerprint": "a", "label": "real_error", "explanation": "x" * 5000},
             {"fingerprint": "a", "label": "expected"}, {"fingerprint": ["a"], "label": "expected"},
             {"fingerprint": "zzz", "label": "expected"}, {"fingerprint": "b", "label": "close_it"}, "junk"]
    assert layer2.ingest(db, notes, EXPORTED, "m") == 1
    updates = db.ops_for("guard_finding", "update")
    assert [list(u) for u in updates] == [["review"]] and len(updates[0]["review"]["explanation"]) == 2000
    assert [a for t, ops in db.calls if t == "guard_finding" for n, a, _ in ops if n == "in_"] == \
        [("fingerprint", ["a"])]
    assert [(e["action"], e["target"], e["check_name"]) for e in db.ops_for("guard_event", "insert")] == \
        [("review", "t", "c")]


def test_ingest_fails_when_no_valid_note_comes_back():
    with pytest.raises(ValueError):
        layer2.ingest(FakeDB(), {"not": "a list"}, EXPORTED, "m")


def test_export_asks_for_fail_first_and_skips_labelled_and_recently_noted():
    findings = [{"fingerprint": f"f{i}", "target": "x", "check_name": "y"} for i in range(layer2.CAP)]
    db = FakeDB(rows={"guard_finding": findings})
    layer2.export(db)
    ops = [ops for t, ops in db.calls if t == "guard_finding"]
    assert ("severity", "FAIL") in [a for n, a, _ in ops[0] if n == "eq"]
    assert ("review->>reviewed_label", "null") in [a for n, a, _ in ops[0] if n == "is_"]
    assert any(n in ("or_", "or") and "review->>at.lt." in str(a) for n, a, _ in ops[0])


def sector(fp, sub):
    return {"fingerprint": fp, "target": "idx_sector_reports", "check_name": "missing_recent_data", "severity": "FAIL",
            "key": {"sector": "Energy", "sub_sector": sub}, "period": None,
            "message": f"Sector 'Energy' - Sub-sector '{sub}': no data for 2026-11-30. Latest date: 2026-11-27"}


def test_export_collapses_same_cause_findings_and_keeps_per_symbol_rule_findings_apart(monkeypatch):
    target, check = next((t.name, c.name) for t in layer2.TARGETS.values() for c in t.checks if c.loads)
    rule = [{"fingerprint": f"r{s}", "target": target, "check_name": check, "severity": "FAIL",
             "key": {"symbol": s}, "period": "2025", "message": "same text"} for s in ("A.JK", "B.JK")]
    stale = [sector("s1", "Oil"), sector("s2", "Coal"), {**sector("s3", "Gas"), "message": "Latest date: 2026-10-01"}]
    monkeypatch.setattr(layer2, "_evidence", lambda db, f: [{"close": 1}] if f["fingerprint"] == "rB.JK" else [])
    monkeypatch.setattr(layer2, "_candidates", lambda db, now: stale + rule)
    out = layer2.export(FakeDB())["findings"]
    assert [(e["fingerprint"], e["fingerprints"], e.get("count")) for e in out] == [
        ("rB.JK", ["rB.JK"], None), ("s1", ["s1", "s2"], 2), ("s3", ["s3"], None), ("rA.JK", ["rA.JK"], None)]
    assert out[1]["examples"] == [{"sector": "Energy", "sub_sector": "Oil"}, {"sector": "Energy", "sub_sector": "Coal"}]


def test_ingest_applies_a_group_note_to_every_member_and_only_them(monkeypatch):
    sent = []
    monkeypatch.setattr(layer2.delivery, "publish", lambda db, msg, key, items=None, make=None: sent.append(items))
    exported = {"prompt_version": "p", "input_hash": "h",
                "findings": [{**sector("s1", "Oil"), "fingerprints": ["s1", "s2", "s9"], "count": 3},
                             {**sector("s3", "Gas"), "fingerprints": ["s3"]}]}
    db = FakeDB()
    notes = [{"fingerprint": "s1", "label": "needs_person", "explanation": "x"},
             {"fingerprint": "s2", "label": "expected", "explanation": "member ids are not entries"},
             {"fingerprint": "s3", "label": "expected", "explanation": "y"}]
    assert layer2.ingest(db, notes, exported, "m") == 2
    updates = [(a, u["review"]["label"]) for (t, ops) in db.calls if t == "guard_finding"
               for u in [ops[0][1][0]] for n, a, _ in ops if n == "in_"]
    assert updates == [(("fingerprint", ["s1", "s2", "s9"]), "needs_person"), (("fingerprint", ["s3"]), "expected")]
    assert [e["fingerprints"] for e in db.ops_for("guard_event", "insert")] == [["s1", "s2", "s9"], ["s3"]]
    assert [n["fingerprint"] for n in sent[0]] == ["s1", "s2", "s9"]


def test_a_large_group_is_updated_in_chunks_covering_every_member():
    members = [f"m{i}" for i in range(250)]
    exported = {"prompt_version": "p", "input_hash": "h",
                "findings": [{**sector("m0", "Oil"), "fingerprints": members, "count": 250}]}
    db = FakeDB()
    layer2.ingest(db, [{"fingerprint": "m0", "label": "expected", "explanation": "x"}], exported, "m")
    chunks = [a[1] for t, ops in db.calls if t == "guard_finding" for n, a, _ in ops if n == "in_"]
    assert [len(c) for c in chunks] == [100, 100, 50] and sum(chunks, []) == members


def test_label_records_verdict_and_claude_label_for_agreement():
    db = FakeDB(rows={"guard_finding": [{"target": "t", "check_name": "c", "review": {"label": "expected"}}]})
    out = layer2.label(db, "a", "ana", "real_error", datetime(2026, 11, 30, tzinfo=timezone.utc))
    assert out["reviewed_label"] == "real_error" and out["label"] == "expected"
    event = db.ops_for("guard_event", "insert")[0]
    assert (event["target"], event["check_name"]) == ("t", "c")
    assert event["detail"] == {"label": "real_error", "claude_label": "expected", "via": "ui"}
    with pytest.raises(LookupError):
        layer2.label(FakeDB(rows={"guard_finding": [{"review": None}]}), "a", "ana", "expected", datetime.now())


@pytest.mark.parametrize("statuses,paged", [(["ERROR"] * 3, True), (["ERROR", "ERROR", "PASS"], False)])
def test_fail_pages_only_after_three_errors_in_a_row(monkeypatch, statuses, paged):
    sent = []
    monkeypatch.setattr(layer2.delivery, "publish", lambda db, msg, key: sent.append(msg))
    layer2.fail(FakeDB(rows={"guard_run": [{"status": s} for s in statuses]}), "boom")
    assert bool(sent) == paged

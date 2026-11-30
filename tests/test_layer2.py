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
    assert [a for t, ops in db.calls if t == "guard_finding" for n, a, _ in ops if n == "eq"] == [("fingerprint", "a")]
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
    assert len(ops) == 1
    assert ("severity", "FAIL") in [a for n, a, _ in ops[0] if n == "eq"]
    assert ("review->>reviewed_label", "null") in [a for n, a, _ in ops[0] if n == "is_"]
    assert any(n in ("or_", "or") and "review->>at.lt." in str(a) for n, a, _ in ops[0])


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

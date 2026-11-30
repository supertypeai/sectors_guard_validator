import pytest

from app.guard import layer2
from tests.fakes import FakeDB

EXPORTED = {"prompt_version": "p", "input_hash": "h", "findings": [{"fingerprint": "a"}, {"fingerprint": "b"}]}


def test_ingest_keeps_known_fingerprints_and_labels_and_never_touches_findings():
    db = FakeDB()
    notes = [{"fingerprint": "a", "label": "real_error", "explanation": "x" * 5000},
             {"fingerprint": "a", "label": "expected"}, {"fingerprint": ["a"], "label": "expected"},
             {"fingerprint": "zzz", "label": "expected"}, {"fingerprint": "b", "label": "close_it"}, "junk"]
    assert layer2.ingest(db, notes, EXPORTED, "m") == 1
    stored = db.ops_for("guard_note", "insert")[0]
    assert [n["fingerprint"] for n in stored] == ["a"] and len(stored[0]["explanation"]) == 2000
    assert not [t for t, _ in db.calls if t == "guard_finding"]


def test_ingest_fails_when_no_valid_note_comes_back():
    with pytest.raises(ValueError):
        layer2.ingest(FakeDB(), {"not": "a list"}, EXPORTED, "m")


def test_export_asks_for_fail_before_warn_skips_recent_notes_and_caps():
    findings = [{"fingerprint": f"f{i}", "target": "x", "check_name": "y"} for i in range(layer2.CAP + 5)]
    db = FakeDB(rows={"guard_finding": findings, "guard_note": [{"fingerprint": "f0"}]})
    out = layer2.export(db)
    queries = [ops for t, ops in db.calls if t == "guard_finding"]
    sev = [next(a[1] for n, a, _ in ops if n == "eq" and a[0] == "severity") for ops in queries]
    fps = [f["fingerprint"] for f in out["findings"]]
    assert sev == ["FAIL"] and len(fps) == layer2.CAP and "f0" not in fps


@pytest.mark.parametrize("statuses,paged", [(["ERROR"] * 3, True), (["ERROR", "ERROR", "PASS"], False)])
def test_fail_pages_only_after_three_errors_in_a_row(monkeypatch, statuses, paged):
    sent = []
    monkeypatch.setattr(layer2.delivery, "publish", lambda db, msg, key: sent.append(msg))
    layer2.fail(FakeDB(rows={"guard_run": [{"status": s} for s in statuses]}), "boom")
    assert bool(sent) == paged

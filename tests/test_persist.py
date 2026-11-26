from app.core import persist
from tests.fakes import FakeDB

RESULT = {"table_name": "idx_dividend", "status": "flagged", "total_rows": 100,
          "validation_timestamp": "2026-11-26T00:00:00+00:00"}


def test_record_run_stores_every_finding_and_finishes_last():
    db = FakeDB()
    many = [{"type": "x", "symbol": f"S{i}", "date": "2025-01-01", "severity": "info", "message": ""}
            for i in range(1201)]
    assert persist.record_run(db, {**RESULT, "anomalies": many}) == 7
    assert sum(len(p) for p in db.ops_for("guard_finding", "upsert")) == 1201
    assert sum(len(p) for p in db.ops_for("guard_finding_seen", "insert")) == 1201
    run = db.ops_for("guard_run", "insert")[0]
    assert run["findings"] == 1201 and run["finished_at"] is None and run["status"] == "FAIL"
    assert db.calls[-1][0] == "guard_run" and "finished_at" in db.ops_for("guard_run", "update")[0]


def test_record_run_never_raises_and_respects_flag(monkeypatch):
    assert persist.record_run(FakeDB(fail=True), RESULT) is None
    monkeypatch.delenv("GUARD_STORE_ENABLED")
    db = FakeDB()
    assert persist.record_run(db, RESULT) is None and db.calls == []


def test_legacy_row_truncates_large_payloads():
    big = [{"type": "x", "message": "m" * 1000, "severity": "flagged"}] * 100
    row = persist.legacy_row({**RESULT, "anomalies": big})
    assert len(row["anomalies"]) == 21 and row["anomalies"][-1]["type"] == "truncated_results"

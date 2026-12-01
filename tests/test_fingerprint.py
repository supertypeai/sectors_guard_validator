import pandas as pd

from app.core.fingerprint import to_finding


def test_same_problem_same_fingerprint_across_runs():
    base = {"type": "x", "symbol": "S", "severity": "flagged"}
    forms = ["2025-01-01", pd.Timestamp("2025-01-01"), "2025-01-01T00:00:00"]
    fps = {to_finding("t", {**base, "date": d, "message": f"v={i}"})["fingerprint"] for i, d in enumerate(forms)}
    assert len(fps) == 1


def test_real_anomaly_shapes_do_not_collide():
    shapes = [
        {"type": "rpc_error", "rpc_function": "get_a", "message": "m"},
        {"type": "rpc_error", "rpc_function": "get_b", "message": "m"},
        {"type": "null_check", "field": "close", "symbol": "S", "date": "2025-01-01", "message": "m"},
        {"type": "null_check", "field": "volume", "symbol": "S", "date": "2025-01-01", "message": "m"},
        {"type": "agm.missing", "message": "AAA has no AGM"},
        {"type": "agm.missing", "message": "BBB has no AGM"},
        {"type": "dividend", "symbol": "S", "ex_date": "2025-03-01", "message": "m"},
        {"type": "dividend", "symbol": "S", "payment_date": "2025-03-01", "message": "m"},
        {"type": "filing_price_discrepancy", "ticker": "AAAA", "record_id": 2911, "filing_date": "2025-01-02", "message": "m"},
        {"type": "filing_price_discrepancy", "ticker": "AAAA", "record_id": 3208, "filing_date": "2025-01-02", "message": "m"},
        {"type": "duplicate_transaction", "symbol": "AAAA", "record_ids": [1, 2], "message": "m"},
        {"type": "duplicate_transaction", "symbol": "AAAA", "record_ids": [3, 4], "message": "m"},
    ]
    fps = [to_finding("t", a)["fingerprint"] for a in shapes]
    assert len(set(fps)) == len(fps)

from __future__ import annotations

import hashlib
import json

import pandas as pd

from .severity import from_legacy

KEY_FIELDS = ("symbol", "ticker", "record_id", "older_record_id", "record_ids", "rpc_function", "function_name", "field",
              "columns", "id", "sector", "sub_sector", "metric_key", "table")
PERIOD_FIELDS = ("date", "year", "financial_year", "ex_date", "payment_date", "filing_date",
                 "transaction_date", "timestamp", "actual_date", "first_split_date",
                 "latest_close_date", "target_date", "period")


def _sha(text: str, n: int) -> str:
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:n]


def fingerprint(target: str, check: str, key: dict, period: str | None) -> str:
    return _sha("|".join([target, check, json.dumps(key, sort_keys=True, default=str), period or ""]), 20)


def _present(value) -> bool:
    if isinstance(value, (list, tuple, dict)):
        return bool(value)
    return value is not None and value != "" and not pd.isna(value)


def _period(value) -> str:
    if isinstance(value, (int, float)) or (isinstance(value, str) and value.isdigit()):
        return str(int(value))
    try:
        return pd.Timestamp(value).date().isoformat()
    except (ValueError, TypeError):
        return str(value)


def to_finding(target: str, anomaly: dict) -> dict:
    check = anomaly.get("type", "unknown")
    if anomaly.get("metric"):
        check = f"{check}.{anomaly['metric']}"
    key = json.loads(json.dumps({k: anomaly[k] for k in KEY_FIELDS if _present(anomaly.get(k))}, default=str))
    pf = next((f for f in PERIOD_FIELDS if _present(anomaly.get(f))), None)
    period = _period(anomaly[pf]) if pf else None
    if pf and pf not in ("date", "year", "period"):
        key["period_field"] = pf
    message = str(anomaly.get("message", ""))
    if not key and period is None:
        key = {"message_sha": _sha(message, 12)}
    return {
        "fingerprint": fingerprint(target, check, key, period),
        "target": target,
        "check_name": check,
        "key": key,
        "period": period,
        "severity": from_legacy(anomaly.get("severity")),
        "message": message[:2000],
    }

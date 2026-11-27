from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

from postgrest.types import ReturnMethod

from .fingerprint import to_finding
from .severity import run_status

logger = logging.getLogger(__name__)
CHUNK = 500
LEGACY_MAX_CHARS = 50_000
LEGACY_KEEP = 20


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def legacy_row(result: dict) -> dict:
    anomalies = list(result.get("anomalies") or [])
    if len(json.dumps(anomalies, default=str)) > LEGACY_MAX_CHARS:
        total = len(anomalies)
        anomalies = anomalies[:LEGACY_KEEP] + [{
            "type": "truncated_results",
            "message": f"Results truncated - showing first {LEGACY_KEEP} out of {total} anomalies",
            "severity": "info",
        }]
    return {
        "table_name": result["table_name"],
        "status": result.get("status"),
        "total_rows": result.get("total_rows", 0),
        "anomalies_count": result.get("anomalies_count", 0),
        "anomalies": json.loads(json.dumps(anomalies, default=str)),
        "validations_performed": result.get("validations_performed", []),
        "validation_timestamp": result.get("validation_timestamp"),
    }


def store_legacy_row(db, result: dict) -> None:
    db.table("validation_results").insert(legacy_row(result), returning=ReturnMethod.minimal).execute()


def store_all(db, row: dict) -> int | None:
    try:
        store_legacy_row(db, row)
    except Exception:
        logger.exception("legacy store failed for %s", row.get("table_name"))
    return record_run(db, row)


def record_run(db, result: dict) -> int | None:
    if os.getenv("GUARD_STORE_ENABLED") != "1":
        return None
    target = result.get("table_name") or "unknown"
    try:
        findings: dict[str, dict] = {}
        for a in result.get("anomalies") or []:
            f = to_finding(target, a)
            prev = findings.get(f["fingerprint"])
            if prev and prev["message"] != f["message"]:
                logger.warning("fingerprint collision in %s/%s: %r vs %r",
                               target, f["check_name"], prev["message"][:80], f["message"][:80])
            findings[f["fingerprint"]] = f
        run_id = db.table("guard_run").insert({
            "target": target,
            "started_at": result.get("validation_timestamp") or _now(),
            "finished_at": None,
            "status": run_status(result.get("status")),
            "rows_scanned": int(result.get("total_rows") or 0),
            "findings": len(findings),
            "error": result.get("error"),
            "git_sha": os.getenv("GIT_SHA"),
            "settings": result.get("settings") or {},
        }).execute().data[0]["id"]
        if result.get("checks"):
            db.table("guard_check_result").insert([{**c, "run_id": run_id} for c in result["checks"]],
                                                   returning=ReturnMethod.minimal).execute()

        now = _now()
        rows = list(findings.values())
        for i in range(0, len(rows), CHUNK):
            part = [{**r, "last_seen": now, "last_run_id": run_id} for r in rows[i:i + CHUNK]]
            db.table("guard_finding").upsert(part, on_conflict="fingerprint",
                                             returning=ReturnMethod.minimal).execute()
            db.table("guard_finding_seen").insert(
                [{"run_id": run_id, "fingerprint": r["fingerprint"]} for r in part],
                returning=ReturnMethod.minimal).execute()

        db.table("guard_run").update({"finished_at": _now()}).eq("id", run_id).execute()
        return run_id
    except Exception:
        logger.exception("record_run failed for %s", target)
        return None

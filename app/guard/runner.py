from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone

from ..core.persist import record_run
from ..core.severity import FAIL, WARN, legacy_status
from .core import WIB, RunContext
from .registry import due
from .report import send_report
from .settings import SettingsStore


def _run_check(check, ctx, db, s) -> tuple[dict, list[dict]]:
    if not s["enabled"]:
        return {"check_name": check.name, "status": "SKIPPED", "rows_scanned": 0, "duration_ms": 0, "error": None}, []
    t0 = time.perf_counter()
    try:
        rows, found = check.run(ctx, db, s)
        status, error = (s["severity"] if found else "PASS"), None
    except Exception as e:
        rows, found, status, error = 0, [], "ERROR", f"{type(e).__name__}: {e}"[:1000]
    return ({"check_name": check.name, "status": status, "rows_scanned": rows,
             "duration_ms": int((time.perf_counter() - t0) * 1000), "error": error},
            [{**f, "severity": s["severity"]} for f in found])


async def run_target(db, target, now: datetime | None = None, store: bool = True) -> dict:
    ctx = RunContext(now or datetime.now(timezone.utc))
    settings = await asyncio.to_thread(SettingsStore.load, db)
    pairs = await asyncio.gather(*(
        asyncio.to_thread(_run_check, c, ctx, db, settings.resolve(target.name, c.name, c.settings))
        for c in target.checks))
    checks = [c for c, _ in pairs]
    anomalies = [a for _, found in pairs for a in found]
    statuses = [c["status"] for c in checks]
    errors = [f"{c['check_name']}: {c['error']}" for c in checks if c["status"] == "ERROR"]
    result = {
        "table_name": target.name,
        "status": "error" if errors else legacy_status(statuses.count(FAIL), statuses.count(WARN)),
        "total_rows": sum(c["rows_scanned"] for c in checks),
        "anomalies": anomalies,
        "anomalies_count": sum(a["severity"] == FAIL for a in anomalies),
        "validations_performed": [c.name for c in target.checks],
        "validation_timestamp": ctx.now.isoformat(),
        "checks": checks,
        "settings": settings.used,
        "error": "; ".join(errors) or None,
        "full_scan": True,
        "alert": True,
        "owner": target.owner,
    }
    if store:
        await asyncio.to_thread(record_run, db, result)
    return result


REPORT_HOUR_WIB = 9


async def run_due(db, now: datetime | None = None, store: bool = True) -> list[dict]:
    now = now or datetime.now(timezone.utc)
    hour = now.astimezone(WIB).hour
    results = [await run_target(db, t, now, store) for t in due(hour)]
    if store and hour == REPORT_HOUR_WIB:
        await asyncio.to_thread(send_report, db, now)
    return results

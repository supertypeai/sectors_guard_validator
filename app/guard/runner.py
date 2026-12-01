from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone

from ..core.persist import record_run
from ..core.severity import FAIL, WARN, legacy_status
from .core import ERROR, NO_DATA, PASS, SKIPPED, WIB, RunContext, iso_z
from . import expected
from .registry import TARGETS, due
from . import delivery, report
from .settings import SettingsStore

logger = logging.getLogger(__name__)
UPSTREAM_HOURS = 26
SWEEP_WEEKDAY, SWEEP_HOUR_WIB = 6, 3
PRUNE_HOUR_WIB = 3


def _ms(t0: float) -> int:
    return int((time.perf_counter() - t0) * 1000)


def _result(name: str, status: str, rows: int = 0, ms: int = 0, error: str | None = None, suppressed: int = 0) -> dict:
    return {"check_name": name, "status": status, "rows_scanned": rows, "duration_ms": ms,
            "error": error, "suppressed": suppressed}


def _run_check(target: str, check, ctx, db, s, exceptions=()) -> tuple[dict, list[dict]]:
    if not s["enabled"]:
        return _result(check.name, SKIPPED), []
    t0 = time.perf_counter()
    try:
        rows, found = check.run(ctx, db, s)
    except Exception as e:
        return _result(check.name, ERROR, ms=_ms(t0), error=f"{type(e).__name__}: {e}"[:1000]), []
    kept = [{"type": check.name, **f, "severity": s["severity"]} for f in found
            if not expected.is_expected(exceptions, target, check.name, f, ctx.today)]
    no_data = not rows and not check.empty_ok
    status = NO_DATA if no_data else (s["severity"] if kept else PASS)
    return _result(check.name, status, rows, _ms(t0), "no rows scanned" if no_data else None,
                   len(found) - len(kept)), kept


def _upstream_chain(target) -> list[str]:
    chain, todo = [], list(target.upstream)
    while todo:
        name = todo.pop(0)
        if name not in chain:
            chain.append(name)
            todo += TARGETS[name].upstream
    return chain


def upstream_block(db, target, ctx) -> str | None:
    if ctx.full or not target.upstream:
        return None
    since = iso_z(ctx.now - timedelta(hours=UPSTREAM_HOURS))
    for name in _upstream_chain(target):
        try:
            rows = (db.table("guard_run").select("status").eq("target", name).gte("started_at", since)
                    .not_.is_("finished_at", "null").order("id", desc=True).limit(1).execute().data)
        except Exception:
            logger.warning("upstream status for %s unavailable", name, exc_info=True)
            continue
        if rows and rows[0]["status"] in (FAIL, ERROR):
            return f"upstream {name} is {rows[0]['status']}"
    return None


async def run_target(db, target, now: datetime | None = None, store: bool = True, full: bool = False,
                     alerts: list | None = None) -> dict:
    ctx = RunContext(now or datetime.now(timezone.utc), full)
    blocked = await asyncio.to_thread(upstream_block, db, target, ctx)
    settings = await asyncio.to_thread(SettingsStore.load, db)
    if blocked:
        pairs = [(_result(c.name, SKIPPED, error=blocked), []) for c in target.checks]
    else:
        exceptions = await asyncio.to_thread(expected.load, db)
        pairs = await asyncio.gather(*(
            asyncio.to_thread(_run_check, target.name, c, ctx, db,
                              settings.resolve(target.name, c.name, c.settings), exceptions)
            for c in target.checks))
    checks = [c for c, _ in pairs]
    anomalies = [a for _, found in pairs for a in found]
    statuses = [c["status"] for c in checks]
    errors = [f"{c['check_name']}: {c['error']}" for c in checks if c["status"] in (ERROR, NO_DATA)]
    result = {
        "table_name": target.name,
        "status": "skipped" if blocked else "error" if errors else legacy_status(statuses.count(FAIL), statuses.count(WARN)),
        "total_rows": sum(c["rows_scanned"] for c in checks),
        "anomalies": anomalies,
        "anomalies_count": sum(a["severity"] == FAIL for a in anomalies),
        "validations_performed": [c.name for c in target.checks],
        "validation_timestamp": ctx.now.isoformat(),
        "checks": checks,
        "settings": settings.used,
        "error": "; ".join(errors) or None,
        "full_scan": not blocked and (full or not target.windowed),
        "alert": True,
        "owner": target.owner,
        "blocked": blocked,
    }
    if store and not blocked:
        await asyncio.to_thread(record_run, db, result, alerts)
    return result


async def run_due(db, now: datetime | None = None, store: bool = True) -> list[dict]:
    now = now or datetime.now(timezone.utc)
    local = now.astimezone(WIB)
    targets = due(local.hour, local.weekday())
    sweep = local.weekday() == SWEEP_WEEKDAY and local.hour == SWEEP_HOUR_WIB
    if sweep:
        targets += [t for t in TARGETS.values() if t.windowed and t not in targets]
    alerts: list = []
    results = [await run_target(db, t, now, store, full=sweep and t.windowed, alerts=alerts) for t in targets]
    if store:
        await asyncio.to_thread(deliver_due, db, now, alerts)
        if local.hour == PRUNE_HOUR_WIB:
            await asyncio.to_thread(prune, db)
    return results


def prune(db) -> None:
    try:
        logger.info("guard_prune removed %s", db.rpc("guard_prune", {}).execute().data)
    except Exception:
        logger.exception("guard_prune failed")


def deliver_due(db, now: datetime, alerts: list = ()) -> None:
    try:
        delivery.enqueue_alerts(db, list(alerts), now)
        delivery.enqueue_digests(db, now, report.build)
        delivery.dispatch(db)
    except Exception:
        logger.exception("delivery failed")

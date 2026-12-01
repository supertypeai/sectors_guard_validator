from __future__ import annotations

import logging
from contextlib import contextmanager
from contextvars import ContextVar

logger = logging.getLogger(__name__)
VIA: ContextVar[str] = ContextVar("guard_via", default="ui")


@contextmanager
def via(source: str):
    token = VIA.set(source)
    try:
        yield
    finally:
        VIA.reset(token)


def record(db, actor: str, action: str, *, target: str | None = None, check: str | None = None,
           fingerprints=(), summary: str = "", detail: dict | None = None) -> int | None:
    try:
        rows = db.table("guard_event").insert({"actor": actor, "action": action, "target": target, "check_name": check,
                                               "fingerprints": list(fingerprints), "summary": summary[:500],
                                               "detail": {**(detail or {}), "via": VIA.get()}}).execute().data
        return rows[0].get("id") if rows else None
    except Exception:
        logger.warning("guard_event write failed for %s", action, exc_info=True)
        return None

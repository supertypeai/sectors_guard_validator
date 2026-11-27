from __future__ import annotations

import logging

from postgrest.types import ReturnMethod

logger = logging.getLogger(__name__)


def record(db, actor: str, action: str, *, target: str | None = None, check: str | None = None,
           fingerprints=(), summary: str = "", detail: dict | None = None) -> None:
    try:
        db.table("guard_event").insert({"actor": actor, "action": action, "target": target, "check_name": check,
                                        "fingerprints": list(fingerprints), "summary": summary[:500],
                                        "detail": detail or {}}, returning=ReturnMethod.minimal).execute()
    except Exception:
        logger.warning("guard_event write failed for %s", action, exc_info=True)

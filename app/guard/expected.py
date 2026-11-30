from __future__ import annotations

import json
import logging
from datetime import date, datetime, timezone

from ..core.fingerprint import _sha
from .core import Expected

logger = logging.getLogger(__name__)
KIND = "exception"
COLS = "target,check_name,name,value,updated_by"


def exception_id(target: str, check: str, match: dict) -> str:
    return _sha(f"{target}|{check}|{json.dumps(match, sort_keys=True)}", 12)


def as_row(r: dict) -> dict:
    v = r["value"]
    return {"id": r["name"], "target": r["target"], "check_name": r["check_name"], "match": v["match"],
            "reason": v["reason"], "actor": r["updated_by"], "expires": v["expires"], "created_at": v.get("created_at")}


def rows(db, target: str | None = None) -> list[dict]:
    q = db.table("guard_setting").select(COLS).eq("kind", KIND)
    if target:
        q = q.eq("target", target)
    return sorted(map(as_row, q.execute().data or []), key=lambda r: r["expires"])


def add(db, target: str, check: str, match: dict, reason: str, actor: str, expires: date) -> dict:
    value = {"match": match, "reason": reason, "expires": expires.isoformat(),
             "created_at": datetime.now(timezone.utc).isoformat()}
    row = {"kind": KIND, "target": target, "check_name": check, "name": exception_id(target, check, match),
           "value": value, "updated_by": actor, "updated_at": value["created_at"]}
    db.table("guard_setting").upsert(row, on_conflict="kind,target,check_name,name").execute()
    return as_row(row)


def delete(db, exc_id: str) -> dict | None:
    found = db.table("guard_setting").delete().eq("kind", KIND).eq("name", exc_id).execute().data
    return as_row(found[0]) if found else None


def load(db) -> tuple:
    try:
        return tuple(Expected(r["target"], r["check_name"], tuple(sorted(r["match"].items())), r["reason"], r["actor"],
                              date.fromisoformat(str(r["expires"])[:10])) for r in rows(db))
    except Exception:
        logger.warning("exceptions unavailable; running without them", exc_info=True)
        return ()


def is_expected(exceptions, target: str, check: str, finding: dict, today: date) -> bool:
    return any(e.covers(target, check, finding, today) for e in exceptions)


def expiring(exceptions, today: date, days: int = 14) -> list:
    return [e for e in exceptions if 0 <= (e.expires - today).days <= days]

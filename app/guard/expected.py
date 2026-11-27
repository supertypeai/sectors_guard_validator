from __future__ import annotations

import logging
from datetime import date

from .core import Expected

logger = logging.getLogger(__name__)
OWNER = "data-pipeline"
COLS = "id,target,check_name,match,reason,actor,expires,created_at"

FALLBACK: tuple = (
    Expected("financials_annual", "negative_debt", (("symbol", "CRAB.JK"),),
             "Negative total debt confirmed against the filing", OWNER, date(2027, 11, 30)),
)


def from_row(r: dict) -> Expected:
    return Expected(r["target"], r["check_name"], tuple(sorted(r["match"].items())), r["reason"], r["actor"],
                    date.fromisoformat(str(r["expires"])[:10]))


def load(db) -> tuple:
    try:
        return tuple(map(from_row, db.table("guard_exception").select(COLS).execute().data or []))
    except Exception:
        logger.warning("guard_exception unavailable; using the built-in exceptions", exc_info=True)
        return FALLBACK


def is_expected(exceptions, target: str, check: str, finding: dict, today: date) -> bool:
    return any(e.covers(target, check, finding, today) for e in exceptions)


def expiring(exceptions, today: date, days: int = 14) -> list:
    return [e for e in exceptions if 0 <= (e.expires - today).days <= days]

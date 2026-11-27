from __future__ import annotations

from datetime import date

from .core import Expected

OWNER = "data-pipeline"

EXPECTED: tuple = (
    Expected("financials_annual", "negative_debt", (("symbol", "CRAB.JK"),),
             "Negative total debt confirmed against the filing", OWNER, date(2027, 11, 30)),
)


def is_expected(target: str, check: str, finding: dict, today: date) -> bool:
    return any(e.covers(target, check, finding, today) for e in EXPECTED)


def expiring(today: date, days: int = 14) -> list[Expected]:
    return [e for e in EXPECTED if 0 <= (e.expires - today).days <= days]

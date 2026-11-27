from __future__ import annotations

from ...core.severity import FAIL, WARN
from ..core import Load, Rule
from .common import hit

PROFILES = Load("idx_company_profile", "symbol,directors,commissioners")
POSITIONS = {
    "directors": {"Director", "President Director", "Vice President Director"},
    "commissioners": {"Commissioner", "President Commissioner", "Vice President Commissioner"},
}


def _entries(r, col):
    return [e for e in r.get(col) or [] if isinstance(e, dict)]


def position_vocab(data, ctx, s):
    for r in data["profiles"]:
        for col, allowed in POSITIONS.items():
            bad = sorted({str(e.get("position")) for e in _entries(r, col) if e.get("position") not in allowed})
            if bad:
                yield hit(f"{r['symbol']}: non-standard {col} positions {bad}", symbol=r["symbol"], field=col)


def affiliation_key(data, ctx, s):
    for r in data["profiles"]:
        n = sum("affiliation" not in e for e in _entries(r, "directors"))
        if n:
            yield hit(f"{r['symbol']}: {n} director entries without the affiliation key", symbol=r["symbol"],
                      field="directors")


RULES = (
    Rule("position_vocab", {"profiles": PROFILES}, position_vocab, FAIL),
    Rule("affiliation_key", {"profiles": PROFILES}, affiliation_key, WARN),
)

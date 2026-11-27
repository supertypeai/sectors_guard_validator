from __future__ import annotations

import math
from collections import defaultdict
from datetime import date


def num(v) -> float | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def day(v) -> date | None:
    return date.fromisoformat(str(v)[:10]) if v else None


def group(rows, key: str = "symbol") -> dict:
    out = defaultdict(list)
    for r in rows:
        out[r[key]].append(r)
    return out


def latest_by(rows, col: str = "date", key: str = "symbol") -> dict:
    out = {}
    for r in rows:
        v = r.get(col)
        if v is not None and (r[key] not in out or str(v) > str(out[r[key]])):
            out[r[key]] = v
    return out


def tol(base: float, rel: float, abs_tol: float) -> float:
    return max(abs(base) * rel, abs_tol)


def rel_diff(a: float, b: float) -> float:
    return abs(a - b) / max(abs(a), abs(b)) if (a or b) else 0.0


def calc(fn, *fields):
    def value(r):
        vals = [r.get(f) for f in fields]
        return None if None in vals else fn(*vals)
    return value


def hit(message: str, **key) -> dict:
    return {"message": message, **{k: v for k, v in key.items() if v is not None}}

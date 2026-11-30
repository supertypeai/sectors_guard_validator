from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta

from ..core.severity import FAIL, INFO, WARN
from .core import parse_ts

REGRESS_DAYS = 14
ACTIVE = ("open", "acknowledged", "regressed")
REPORTED = "reported"
_BUMP = {INFO: WARN, WARN: FAIL, FAIL: FAIL}


@dataclass
class Plan:
    upserts: list = field(default_factory=list)
    alertable: list = field(default_factory=list)


def _state(prev: dict, cutoff: datetime) -> str:
    state = prev.get("state", "open")
    if state != "resolved":
        return state
    auto = (prev.get("clean_runs") or 0) >= 1
    recent = (parse_ts(prev.get("resolved_at")) or cutoff) > cutoff
    return "regressed" if auto and recent else "open"


def plan(findings: dict, special: dict, active: set | None, now: datetime) -> Plan:
    iso, cutoff, out = now.isoformat(), now - timedelta(days=REGRESS_DAYS), Plan()
    for fp, f in findings.items():
        prev = special.get(fp) or {}
        state = _state(prev, cutoff)
        sev = _BUMP[f["severity"]] if state == "regressed" else f["severity"]
        row = {**f, "severity": sev, "state": state, "clean_runs": 0, "last_seen": iso}
        out.upserts.append(row)
        is_new = active is not None and (fp not in active or prev.get("state") == "resolved")
        muted = (parse_ts(prev.get("muted_until")) or now) > now
        if is_new and sev in (FAIL, WARN) and state != "acknowledged" and not muted:
            out.alertable.append(row)
    return out

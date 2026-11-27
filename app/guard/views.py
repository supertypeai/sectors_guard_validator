from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta

from ..core.fetch import fetch_all, or_filter
from ..core.severity import FAIL, INFO, WARN
from .core import WIB, iso_z, parse_ts
from .lifecycle import ACTIVE
from .registry import TARGETS, due

VIEWS = ("attention", "open", "acknowledged", "snoozed", "resolved")
SORTS = {"newest": ("first_seen", True), "oldest": ("first_seen", False), "recent": ("last_seen", True)}
RANK = {FAIL: 0, WARN: 1, INFO: 2}
_UNSAFE = str.maketrans("", "", ',()*:"\\%')


def clean(text: str) -> str:
    return " ".join(text.translate(_UNSAFE).split())[:60]


@dataclass(frozen=True)
class FindingFilter:
    view: str = "attention"
    severity: tuple = ()
    target: tuple = ()
    check: str | None = None
    q: str = ""

    def apply(self, q, now: datetime, view_only: bool = False):
        ts = iso_z(now)
        if self.view == "attention":
            q = or_filter(q.in_("state", ["open", "regressed"]), f"muted_until.is.null,muted_until.lte.{ts}")
        elif self.view == "open":
            q = q.in_("state", list(ACTIVE))
        elif self.view == "acknowledged":
            q = q.eq("state", "acknowledged")
        elif self.view == "snoozed":
            q = q.in_("state", list(ACTIVE)).gt("muted_until", ts)
        else:
            q = q.eq("state", "resolved").gte("resolved_at", iso_z(now - timedelta(days=7)))
        if view_only:
            return q
        if self.severity:
            q = q.in_("severity", list(self.severity))
        if self.target:
            q = q.in_("target", list(self.target))
        if self.check:
            q = q.eq("check_name", self.check)
        if text := clean(self.q):
            q = or_filter(q, f"message.ilike.*{text}*,key->>symbol.ilike.*{text}*,fingerprint.eq.{text}")
        return q


def _count(q) -> int:
    return q.limit(1).execute().count or 0


def groups(db, f: FindingFilter, now: datetime, by: str = "check") -> dict:
    cols = "fingerprint,target,check_name,severity,state,first_seen"
    rows = fetch_all(lambda: f.apply(db.table("guard_finding").select(cols), now), order=("fingerprint",))
    scope = fetch_all(lambda: f.apply(db.table("guard_finding").select("fingerprint,target,check_name,severity"),
                                      now, view_only=True), order=("fingerprint",))
    day = now - timedelta(days=1)
    acc: dict = defaultdict(lambda: {"count": 0, "new_24h": 0, "regressed": 0, "severity": INFO})
    for r in rows:
        g = acc[(r["target"], r["check_name"] if by == "check" else None)]
        g["count"] += 1
        g["new_24h"] += (parse_ts(r["first_seen"]) or now) > day
        g["regressed"] += r["state"] == "regressed"
        if RANK[r["severity"]] < RANK[g["severity"]]:
            g["severity"] = r["severity"]
    out = [{"target": t, "check_name": c, **g} for (t, c), g in acc.items()]
    out.sort(key=lambda g: (RANK[g["severity"]], -g["count"], g["target"], g["check_name"] or ""))
    views = {v: _count(FindingFilter(v).apply(db.table("guard_finding").select("fingerprint", count="exact"),
                                              now, view_only=True)) for v in VIEWS}
    return {"groups": out, "total": len(rows), "views": views,
            "facets": {k: dict(Counter(r[k] for r in scope).most_common())
                       for k in ("target", "check_name", "severity")}}


def next_runs(now: datetime, hours: int = 24) -> list[dict]:
    base = now.astimezone(WIB).replace(minute=0, second=0, microsecond=0)
    slots = (base + timedelta(hours=i) for i in range(1, hours + 1))
    return [{"at": t.isoformat(), "targets": names} for t in slots
            if (names := [x.name for x in due(t.hour, t.weekday())])]


def schedule_view(t) -> dict:
    return {"name": t.name, "tier": t.tier, "owner": t.owner, "hours_wib": list(t.hours_wib),
            "weekdays": list(t.weekdays), "upstream": list(t.upstream), "description": t.description}


def overview(db, now: datetime) -> dict:
    runs = fetch_all(lambda: db.table("guard_run").select("id,target,status,started_at,finished_at,findings,error")
                     .gte("started_at", iso_z(now - timedelta(days=8))), order=("id",))
    latest = {r["target"]: r for r in runs}
    active = fetch_all(lambda: db.table("guard_finding").select("fingerprint,target,severity,state,first_seen,muted_until")
                       .in_("state", list(ACTIVE)), order=("fingerprint",))
    day = now - timedelta(days=1)
    attention = [f for f in active if f["state"] != "acknowledged" and (parse_ts(f["muted_until"]) or now) <= now]
    counts: dict = defaultdict(Counter)
    for f in attention:
        counts[f["target"]][f["severity"]] += 1
    today = now.astimezone(WIB).date()
    exceptions = db.table("guard_exception").select("expires").gte("expires", today.isoformat()).execute().data or []
    kpis = {
        "attention_fail": sum(f["severity"] == FAIL for f in attention),
        "attention_warn": sum(f["severity"] == WARN for f in attention),
        "attention": len(attention),
        "new_24h": sum((parse_ts(f["first_seen"]) or now) > day for f in active),
        "regressed": sum(f["state"] == "regressed" for f in active),
        "acknowledged": sum(f["state"] == "acknowledged" for f in active),
        "oldest_days": max(((now - parse_ts(f["first_seen"])).days for f in attention), default=0),
    }
    errored = sorted(t for t, r in latest.items() if t in TARGETS and r["status"] == "ERROR")
    status = "red" if kpis["attention_fail"] or errored else "amber" if kpis["attention_warn"] else "green"
    return {
        "generated_at": now.isoformat(),
        "status": status,
        "errored": errored,
        "kpis": kpis,
        "exceptions": {"active": len(exceptions),
                       "expiring": sum((parse_ts(e["expires"]).date() - today).days <= 14 for e in exceptions)},
        "targets": [{**schedule_view(t), "last_run": latest.get(t.name), "counts": dict(counts[t.name])}
                    for t in TARGETS.values()],
        "next": next_runs(now),
    }

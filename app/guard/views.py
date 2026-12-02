from __future__ import annotations

import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta

from ..core.fetch import fetch_all, or_filter
from ..core.severity import FAIL, INFO, WARN
from . import expected, lineage
from .core import WIB, iso_z, parse_ts
from .lifecycle import ACTIVE, REPORTED
from .registry import TARGETS, due

IDENT = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
SAMPLES = 3

VIEWS = ("attention", "open", "acknowledged", "snoozed", "resolved")
FINDING_SOURCES = ("checks", "reported", "all")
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
    source: str = "checks"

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
        if self.source == "checks" and not self.check:
            q = q.neq("check_name", REPORTED)
        elif self.source == "reported":
            q = q.eq("check_name", REPORTED)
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
    views = {v: _count(FindingFilter(v, source=f.source).apply(db.table("guard_finding").select("fingerprint", count="exact"),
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
    rows = fetch_all(lambda: db.table("guard_finding")
                     .select("fingerprint,target,check_name,severity,state,first_seen,muted_until")
                     .in_("state", list(ACTIVE)), order=("fingerprint",))
    active = [f for f in rows if f["check_name"] != REPORTED]
    reported = Counter(box_of(f, now) for f in rows if f["check_name"] == REPORTED)
    day = now - timedelta(days=1)
    attention = [f for f in active if f["state"] != "acknowledged" and (parse_ts(f["muted_until"]) or now) <= now]
    counts: dict = defaultdict(Counter)
    for f in attention:
        counts[f["target"]][f["severity"]] += 1
    today = now.astimezone(WIB).date()
    exceptions = [e for e in expected.rows(db) if e["expires"] >= today.isoformat()]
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
        "reported": {b: reported.get(b, 0) for b in ("new", "in_progress", "snoozed")},
        "exceptions": {"active": len(exceptions),
                       "expiring": sum((parse_ts(e["expires"]).date() - today).days <= 14 for e in exceptions)},
        "targets": [{**schedule_view(t), "last_run": latest.get(t.name), "counts": dict(counts[t.name])}
                    for t in TARGETS.values()],
        "next": next_runs(now),
    }


def _bucket(rows: list[dict], samples: int = SAMPLES) -> list[dict]:
    acc: dict = {}
    for r in rows:
        g = acc.setdefault((r["target"], r["check_name"]), {"target": r["target"], "check_name": r["check_name"],
                                                            "count": 0, "severity": INFO, "samples": []})
        g["count"] += 1
        if RANK[r["severity"]] < RANK[g["severity"]]:
            g["severity"] = r["severity"]
        if len(g["samples"]) < samples:
            g["samples"].append({k: r[k] for k in ("fingerprint", "severity", "message") if k in r})
    return sorted(acc.values(), key=lambda g: (RANK[g["severity"]], -g["count"]))


def changes(db, since: datetime, now: datetime) -> dict:
    ts = iso_z(since)
    cols = "fingerprint,target,check_name,severity,message,state"
    new = fetch_all(lambda: db.table("guard_finding").select(cols).gte("first_seen", ts), order=("fingerprint",))
    regressed = fetch_all(lambda: db.table("guard_finding").select(cols).eq("state", "regressed").gte("last_seen", ts),
                          order=("fingerprint",))
    resolved = fetch_all(lambda: db.table("guard_finding").select(cols).eq("state", "resolved")
                         .gte("resolved_at", ts), order=("fingerprint",))
    runs = (db.table("guard_run").select("id,target,status,started_at,findings,error").gte("started_at", ts)
            .order("id", desc=True).limit(300).execute().data or [])
    log = (db.table("guard_event").select("id,at,actor,action,target,check_name,summary,fingerprints,detail")
           .gte("at", ts).order("id", desc=True).limit(100).execute().data or [])
    return {
        "since": since.isoformat(), "next_since": now.isoformat(),
        "new": {"count": len(new), "groups": _bucket(new)},
        "regressed": {"count": len(regressed), "groups": _bucket(regressed)},
        "resolved": {"count": len(resolved), "groups": _bucket(resolved, 0)},
        "runs": {"count": len(runs), "by_status": dict(Counter(r["status"] for r in runs)),
                 "problems": [r for r in runs if r["status"] in ("ERROR", FAIL)][:20]},
        "activity": [{**{k: e[k] for k in ("id", "at", "actor", "action", "target", "check_name", "summary")},
                      "findings": len(e["fingerprints"]), "via": (e.get("detail") or {}).get("via", "ui")}
                     for e in log],
    }


def data_sources(db, now: datetime) -> dict:
    rows = fetch_all(lambda: FindingFilter().apply(db.table("guard_finding").select("fingerprint,target,check_name"), now),
                     order=("fingerprint",))
    hits: dict = defaultdict(Counter)
    for r in rows:
        for t in lineage.tables(r["target"], r["check_name"]):
            hits[t][r["target"]] += 1
    return {**lineage.catalog(), "open": {t: {"count": sum(c.values()), "targets": sorted(c)} for t, c in hits.items()}}


def reads(check) -> list[dict]:
    if loads := getattr(check, "loads", None):
        return [{"table": l.table, "columns": l.columns, "date_column": l.date_column} for l in loads.values()]
    out = []
    if table := getattr(check, "table", None):
        out.append({"table": table, "columns": None, "date_column": getattr(check, "column", None)})
    if source := getattr(check, "source", None):
        out.append({"table": source, "columns": None, "date_column": getattr(check, "source_column", None)})
    return out


def _sources() -> dict:
    out: dict = {}
    for t in TARGETS.values():
        for c in t.checks:
            for r in reads(c):
                s = out.setdefault(r["table"], {"columns": set(), "date_columns": set()})
                s["columns"] |= set((r["columns"] or "").split(",")) - {""}
                if r["date_column"]:
                    s["date_columns"].add(r["date_column"])
    return out


SOURCES = _sources()


def _ident(name: str) -> str:
    if not IDENT.match(name or ""):
        raise ValueError(f"invalid column name {name!r}")
    return name


def source_rows(db, table: str, columns: list[str], where: dict, date_column: str | None, date_from: str | None,
                date_to: str | None, limit: int) -> dict:
    if table not in SOURCES:
        raise LookupError(f"table must be one the checks read: {sorted(SOURCES)}")
    spec = SOURCES[table]
    cols = [_ident(c) for c in columns] or sorted(spec["columns"]) or ["*"]
    dc = _ident(date_column) if date_column else next(iter(sorted(spec["date_columns"])), None)
    q = db.table(table).select(",".join(cols))
    for k, v in where.items():
        if isinstance(v, (dict, list)) or v is None:
            raise ValueError(f"where.{k} must be a scalar")
        q = q.eq(_ident(k), v)
    if (date_from or date_to) and not dc:
        raise ValueError("this table has no date column; pass date_column")
    if date_from:
        q = q.gte(dc, date_from)
    if date_to:
        q = q.lte(dc, date_to)
    if dc:
        q = q.order(f"{dc}.desc")
    rows = q.limit(max(1, min(limit, 200))).execute().data or []
    return {"table": table, "rows": rows, "count": len(rows), "ordered_by": dc}


def target_health(db, target: str, now: datetime) -> dict:
    t = TARGETS.get(target)
    if t is None:
        raise LookupError(f"unknown target {target}")
    runs = (db.table("guard_run").select("id,status,started_at,finished_at,rows_scanned,findings,error")
            .eq("target", target).order("id", desc=True).limit(10).execute().data or [])
    active = fetch_all(lambda: db.table("guard_finding").select("fingerprint,check_name,severity,state,muted_until")
                       .eq("target", target).in_("state", list(ACTIVE)), order=("fingerprint",))
    by_check: dict = defaultdict(Counter)
    for f in active:
        snoozed = (parse_ts(f["muted_until"]) or now) > now
        by_check[f["check_name"]]["snoozed" if snoozed else f["state"] if f["state"] != "open" else f["severity"]] += 1
    exceptions = expected.rows(db, target)
    log = (db.table("guard_event").select("id,at,actor,action,check_name,summary,detail").eq("target", target)
           .order("id", desc=True).limit(15).execute().data or [])
    return {
        **schedule_view(t),
        "next_run": next((s["at"] for s in next_runs(now, 24 * 8) if target in s["targets"]), None),
        "runs": runs,
        "open_by_check": {c: dict(n) for c, n in by_check.items()},
        "exceptions": exceptions,
        "recent_activity": [{**{k: e[k] for k in ("id", "at", "actor", "action", "check_name", "summary")},
                             "via": (e.get("detail") or {}).get("via", "ui")} for e in log],
    }


BOXES = ("new", "in_progress", "snoozed", "done", "all")
INBOX_COLS = ("fingerprint,target,key,period,severity,state,message,first_seen,muted_until,snooze_reason,ack_by,ack_at,"
              "ack_note,resolved_at")


def box_of(r: dict, now: datetime) -> str:
    if r["state"] == "resolved":
        return "done"
    if (until := parse_ts(r.get("muted_until"))) and until > now:
        return "snoozed"
    return "in_progress" if r["state"] == "acknowledged" else "new"


def _threads(db, fps: list[str]) -> dict:
    out = defaultdict(list)
    for i in range(0, len(fps), 100):
        rows = (db.table("guard_event").select("id,at,actor,action,summary,detail,fingerprints")
                .ov("fingerprints", fps[i:i + 100]).order("id").limit(5000).execute().data or [])
        for e in rows:
            for fp in e["fingerprints"]:
                out[fp].append(e)
    return out


def _thread_meta(log: list[dict]) -> dict:
    first = next((e for e in log if e["action"] == "report"), None)
    last = log[-1] if log else None
    return {
        "reporter": first and first["actor"], "via": first and (first.get("detail") or {}).get("via", "ui"),
        "details": first and (first.get("detail") or {}).get("details", ""),
        "comments": sum(e["action"] == "comment" for e in log),
        "last_activity": last and {"at": last["at"], "actor": last["actor"], "action": last["action"],
                                   "via": (last.get("detail") or {}).get("via", "ui")},
    }


def inbox(db, box: str, mine: str | None, q: str, limit: int, offset: int, now: datetime) -> dict:
    rows = fetch_all(lambda: db.table("guard_finding").select(INBOX_COLS).eq("check_name", REPORTED),
                     order=("first_seen.desc", "fingerprint"))
    threads = _threads(db, [r["fingerprint"] for r in rows])
    items = [{**r, **_thread_meta(threads.get(r["fingerprint"], [])), "box": box_of(r, now)} for r in rows]
    if mine := (mine or "").strip().casefold():
        items = [i for i in items if mine in ((i["reporter"] or "").casefold(), (i["ack_by"] or "").casefold())]
    if q := q.strip().casefold():
        items = [i for i in items if q in " ".join(map(str, (i["message"], i["details"], i["target"], i["key"]))).casefold()]
    counts = Counter(i["box"] for i in items)
    shown = [i for i in items if box in ("all", i["box"])]
    shown.sort(key=lambda i: (i["last_activity"] or {}).get("at") or i["first_seen"], reverse=True)
    return {"items": shown[offset:offset + limit], "total": len(shown),
            "counts": {b: counts.get(b, 0) for b in BOXES if b != "all"} | {"all": len(items)}}

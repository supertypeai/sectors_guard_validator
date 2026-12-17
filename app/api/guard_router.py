from __future__ import annotations

import asyncio
import json
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Literal

from fastapi import APIRouter, BackgroundTasks, HTTPException
from pydantic import BaseModel

from ..core.fetch import or_filter
from ..database.connection import get_supabase_client
from ..guard import actions, corrections, delivery, events, expected, layer2, lineage, views
from ..guard import github_actions as gha
from ..guard.core import WIB, parse_ts
from ..guard.lifecycle import ACTIVE
from ..guard.registry import LEGACY_SETTINGS, TARGETS, specs
from ..guard.report import send_report
from ..guard.runner import run_due, run_target
from ..guard.settings import SettingsStore, save_setting

guard_router = APIRouter()
logger = logging.getLogger(__name__)
FINDING_COLS = ("fingerprint,target,check_name,key,period,severity,state,message,first_seen,last_seen,"
                "seen_count,muted_until,snooze_reason,ack_by,ack_at,ack_note,resolved_at,review")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _guarded(fn, *args):
    try:
        return fn(*args)
    except LookupError as e:
        raise HTTPException(404, str(e).strip("'\""))
    except ValueError as e:
        raise HTTPException(422, str(e))


def _need(value: str, what: str) -> str:
    if not value.strip():
        raise HTTPException(422, f"{what} is required")
    return value.strip()


def _csv(value: str | None) -> tuple:
    return tuple(v for v in (value or "").split(",") if v)


def _page(limit: int, offset: int, cap: int = 200) -> tuple[int, int]:
    limit = max(1, min(limit, cap))
    return max(0, offset), limit


class RunRequest(BaseModel):
    targets: list[str]
    actor: str = "api"


@guard_router.post("/run")
async def run(req: RunRequest):
    unknown = [n for n in req.targets if n not in TARGETS]
    if unknown:
        raise HTTPException(404, f"unknown targets: {unknown}")
    db = get_supabase_client()
    alerts: list = []
    results = [await run_target(db, TARGETS[n], alerts=alerts) for n in req.targets]
    await asyncio.to_thread(delivery.enqueue_alerts, db, alerts)
    delivery.kick(db)
    for r in results:
        events.record(db, req.actor, "run", target=r["table_name"],
                      summary=f"{r['status']} · {r['anomalies_count']} FAIL · {len(r['anomalies'])} findings",
                      detail={"status": r["status"], "checks": {c["check_name"]: c["status"] for c in r["checks"]}})
    return {"results": results}


async def _tick():
    await run_due(get_supabase_client())


@guard_router.post("/tick", status_code=202)
async def tick(background: BackgroundTasks):
    background.add_task(_tick)
    return {"accepted": True, "hour_wib": _now().astimezone(WIB).hour}


def _settings_view(store: SettingsStore, target: str, check: str, spec: dict) -> dict:
    values = store.resolve(target, check, spec)
    return {name: {**s.spec(), "value": values[name]} for name, s in spec.items()}


@guard_router.get("/manifest")
def manifest():
    store = SettingsStore.load(get_supabase_client())
    targets = [{**views.schedule_view(t),
                "checks": [{"name": c.name, "reads": views.reads(c),
                            "settings": _settings_view(store, t.name, c.name, c.settings)}
                           for c in t.checks]}
               for t in TARGETS.values()]
    legacy = [{"target": t, "check": c, "settings": _settings_view(store, t, c, spec)}
              for (t, c), spec in LEGACY_SETTINGS.items()]
    return {"targets": targets, "legacy": legacy,
            "corrections": {"items": corrections.ITEMS, "markets": corrections.MARKETS,
                            "default_item": corrections.DEFAULT_ITEM}}


@guard_router.get("/overview")
def overview():
    return views.overview(get_supabase_client(), _now())


Source = Literal["checks", "reported", "all"]


def _filter(view: str, severity: str | None, target: str | None, check: str | None, q: str,
            source: str) -> views.FindingFilter:
    if view not in views.VIEWS:
        raise HTTPException(422, f"view must be one of {list(views.VIEWS)}")
    return views.FindingFilter(view, _csv(severity), _csv(target), check or None, q, source)


@guard_router.get("/findings")
def findings(view: str = "attention", severity: str | None = None, target: str | None = None,
             check: str | None = None, q: str = "", sort: str = "newest", limit: int = 50, offset: int = 0,
             source: Source = "checks"):
    f = _filter(view, severity, target, check, q, source)
    col, desc = views.SORTS.get(sort, views.SORTS["newest"])
    offset, limit = _page(limit, offset)
    db = get_supabase_client()
    res = (f.apply(db.table("guard_finding").select(FINDING_COLS, count="exact"), _now())
           .order(f"{col}{'.desc' if desc else ''},fingerprint").range(offset, offset + limit).execute())
    return {"findings": [views.sourced(f) for f in res.data or []], "total": res.count or 0}


@guard_router.get("/findings/groups")
def finding_groups(view: str = "attention", severity: str | None = None, target: str | None = None,
                   check: str | None = None, q: str = "", by: Literal["check", "target"] = "check",
                   source: Source = "checks"):
    return views.groups(get_supabase_client(), _filter(view, severity, target, check, q, source), _now(), by)


@guard_router.get("/findings/{fp}")
def finding(fp: str):
    db = get_supabase_client()
    rows = db.table("guard_finding").select(FINDING_COLS).eq("fingerprint", fp).limit(1).execute().data
    if not rows:
        raise HTTPException(404, "finding not found")
    log =(db.table("guard_event").select("id,at,actor,action,summary,detail").contains("fingerprints", [fp])
           .order("id", desc=True).limit(50).execute().data or [])
    f = rows[0]
    related = []
    if symbol := (f.get("key") or {}).get("symbol"):
        related = (db.table("guard_finding").select("fingerprint,target,check_name,severity,state,message,first_seen")
                   .contains("key", {"symbol": symbol}).in_("state", list(ACTIVE)).neq("fingerprint", fp)
                   .order("first_seen", desc=True).limit(20).execute().data or [])
    return {"finding": views.sourced(f), "events": log, "related": related,
            "corrections": corrections.for_finding(db, fp)}


class Bulk(BaseModel):
    actor: str
    action: Literal["ack", "snooze", "resolve", "reopen"]
    fingerprints: list[str]
    note: str = ""
    days: int = 7
    correction: dict | None = None


def _act(b: Bulk) -> dict:
    return _guarded(actions.act, get_supabase_client(), _need(b.actor, "actor"), b.action, b.fingerprints, b.note,
                    b.days, _now(), b.correction)


@guard_router.post("/findings/bulk")
def bulk(body: Bulk):
    out = _act(body)
    return {k: out[k] for k in ("updated", "skipped", "event_id", "correction_id") if k in out}


@guard_router.get("/corrections")
def correction_list(market: Literal["IDX", "US", "SGX"] | None = None,
                    visibility: Literal["public", "hidden", "all"] = "all", q: str = "", limit: int = 50,
                    offset: int = 0):
    offset, limit = _page(limit, offset)
    return corrections.listing(get_supabase_client(), market, visibility, views.clean(q), limit, offset)


@guard_router.post("/corrections/{cid}")
def edit_correction(cid: int, fields: dict):
    return _guarded(corrections.update, get_supabase_client(), cid, fields, _now().astimezone(WIB).date())


class Actor(BaseModel):
    actor: str


@guard_router.post("/events/{event_id}/undo")
def undo_event(event_id: int, body: Actor):
    return _guarded(actions.undo, get_supabase_client(), _need(body.actor, "actor"), event_id, _now())


class CommentIn(BaseModel):
    actor: str
    text: str
    fingerprint: str | None = None
    target: str | None = None
    check: str | None = None


@guard_router.post("/comments")
def add_comment(body: CommentIn):
    return _guarded(actions.comment, get_supabase_client(), _need(body.actor, "actor"), body.text, body.fingerprint,
                    body.target, body.check)


class ReportIn(BaseModel):
    actor: str
    target: str
    message: str
    severity: Literal["FAIL", "WARN", "INFO"] = "WARN"
    key: dict = {}
    period: str | None = None
    details: str = ""


@guard_router.post("/reports")
def report_issue(body: ReportIn):
    return _guarded(actions.report, get_supabase_client(), _need(body.actor, "actor"), body.target, body.message,
                    body.severity, body.key, body.period, body.details, _now())


@guard_router.get("/changes")
def changes(since: str | None = None, hours: int = 24):
    start = parse_ts(since) if since else _now() - timedelta(hours=max(1, min(hours, 24 * 30)))
    if start is None:
        raise HTTPException(422, "since must be an ISO timestamp")
    return views.changes(get_supabase_client(), start, _now())


@guard_router.get("/inbox")
def inbox(box: str = "new", mine: str | None = None, q: str = "", limit: int = 50, offset: int = 0):
    if box not in views.BOXES:
        raise HTTPException(422, f"box must be one of {list(views.BOXES)}")
    offset, limit = _page(limit, offset)
    return views.inbox(get_supabase_client(), box, mine, q, limit, offset, _now())


@guard_router.get("/targets/{target}/health")
def target_health(target: str):
    return _guarded(views.target_health, get_supabase_client(), target, _now())


@guard_router.get("/github-actions")
def github_actions():
    db, name, now = get_supabase_client(), gha.GitHubActions.name, _now()
    s = SettingsStore.load(db).get(name, name)
    snap = gha.snapshot(now, s) or {}
    rows = (db.table("guard_finding").select("fingerprint,key,state,severity,first_seen,muted_until")
            .eq("target", name).in_("state", list(ACTIVE)).execute().data or [])
    open_ = {(r.get("key") or {}).get("id"): r for r in rows}
    flows = snap.get("workflows", [])
    runs = {(w["repo"], w["file"]): w.get("last_run") for w in flows}
    return {"configured": bool(gha.token()), "org": gha.org(), "checked_at": snap.get("at"),
            "workflows": [{**w, "finding": open_.get(gha.key(w)), "next_run": gha.next_run(w, now),
                           "writes": lineage.tables_of(w["repo"], w["file"])}
                          for w in flows if gha.ingestion(w, s["exclude"])],
            "unscheduled": [{**b, "last_run": runs.get((b["repo"], next(iter(b["workflows"]), None)))}
                            for b in lineage.blind_spots()]}


class Review(BaseModel):
    actor: str
    label: str


@guard_router.post("/findings/{fp}/review")
def review_note(fp: str, body: Review):
    if body.label not in layer2.LABELS:
        raise HTTPException(422, f"label must be one of {list(layer2.LABELS)}")
    return _guarded(layer2.label, get_supabase_client(), fp, _need(body.actor, "actor"), body.label, _now())


class SettingChange(BaseModel):
    actor: str
    target: str
    check: str
    name: str
    value: object


@guard_router.put("/settings")
def put_setting(body: SettingChange):
    actor, db = _need(body.actor, "actor"), get_supabase_client()
    try:
        saved = save_setting(db, body.target, body.check, body.name, body.value, actor)
    except KeyError as e:
        raise HTTPException(404, f"unknown setting {e}")
    except (TypeError, ValueError) as e:
        raise HTTPException(422, str(e))
    events.record(db, actor, "setting", target=body.target, check=body.check,
                  summary=f"{body.name} → {json.dumps(saved['value'])}",
                  detail={"name": body.name, "old": saved.get("old"), "new": saved["value"]})
    return saved


@guard_router.post("/report")
def report():
    return send_report(get_supabase_client())


@guard_router.get("/runs")
def runs(target: str | None = None, status: str | None = None, limit: int = 50, offset: int = 0):
    offset, limit = _page(limit, offset)
    q = get_supabase_client().table("guard_run").select(
        "id,target,status,started_at,finished_at,rows_scanned,findings,error", count="exact")
    if target:
        q = q.in_("target", list(_csv(target)))
    if status:
        q = q.in_("status", list(_csv(status)))
    res = q.order("id", desc=True).range(offset, offset + limit).execute()
    return {"runs": res.data or [], "total": res.count or 0}


@guard_router.get("/runs/{run_id}")
def run_detail(run_id: int):
    db = get_supabase_client()
    rows = db.table("guard_run").select("*").eq("id", run_id).limit(1).execute().data
    if not rows:
        raise HTTPException(404, "run not found")
    run = rows[0]
    return {"run": run, "checks": sorted(run.pop("checks", None) or [], key=lambda c: c["check_name"])}


def _hides(db, target: str, check: str, match: dict) -> int:
    q = (db.table("guard_finding").select("fingerprint", count="exact").eq("target", target)
         .eq("check_name", check).in_("state", ["open", "acknowledged", "regressed"]).contains("key", match))
    return q.limit(1).execute().count or 0


@guard_router.get("/exceptions")
def exceptions():
    db = get_supabase_client()
    return {"exceptions": [{**r, "hides": _hides(db, r["target"], r["check_name"], r["match"])}
                           for r in expected.rows(db)]}


def _match(raw) -> dict:
    try:
        match = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        raise HTTPException(422, "match must be a JSON object")
    if not isinstance(match, dict) or not match:
        raise HTTPException(422, "match needs at least one field")
    return _guarded(actions.clean_key, match)


def _known(target: str, check: str) -> None:
    if (target, check) not in specs():
        raise HTTPException(404, f"unknown check {target}/{check}")


@guard_router.get("/exceptions/preview")
def preview_exception(target: str, check: str, match: str):
    _known(target, check)
    return {"count": _hides(get_supabase_client(), target, check, _match(match))}


class ExceptionIn(BaseModel):
    actor: str
    target: str
    check: str
    match: dict
    reason: str
    expires: date


@guard_router.post("/exceptions")
def add_exception(body: ExceptionIn):
    _known(body.target, body.check)
    actor, reason, match = _need(body.actor, "actor"), _need(body.reason, "reason"), _match(body.match)
    today = _now().astimezone(WIB).date()
    if not today < body.expires <= today + timedelta(days=731):
        raise HTTPException(422, "end date must be within the next two years")
    db = get_supabase_client()
    row = expected.add(db, body.target, body.check, match, reason, actor, body.expires)
    events.record(db, actor, "exception_add", target=body.target, check=body.check,
                  summary=f"{json.dumps(match)} until {body.expires} · {reason}", detail={"id": row["id"]})
    return row


@guard_router.post("/exceptions/{exc_id}/delete")
def delete_exception(exc_id: str, body: Actor):
    actor, db = _need(body.actor, "actor"), get_supabase_client()
    r = expected.delete(db, exc_id)
    if r is None:
        raise HTTPException(404, "exception not found")
    events.record(db, actor, "exception_delete", target=r["target"], check=r["check_name"],
                  summary=f"{json.dumps(r['match'])} · {r['reason']}", detail={"row": r})
    return r


@guard_router.get("/activity")
def activity(actor: str | None = None, action: str | None = None, target: str | None = None,
             since: str | None = None, q: str = "", via: str | None = None, fingerprint: str | None = None,
             limit: int = 50, offset: int = 0):
    offset, limit = _page(limit, offset, cap=1000)
    db = get_supabase_client()
    query = db.table("guard_event").select("*", count="exact")
    if via == "ui":
        query = or_filter(query, "detail->>via.is.null,detail->>via.eq.ui")
    elif via:
        query = query.eq("detail->>via", via)
    if fingerprint:
        query = query.contains("fingerprints", [fingerprint])
    if actor:
        query = query.in_("actor", list(_csv(actor)))
    if action:
        query = query.in_("action", list(_csv(action)))
    if target:
        query = query.in_("target", list(_csv(target)))
    if since:
        query = query.gte("at", since)
    if text := views.clean(q):
        query = or_filter(query, f"summary.ilike.*{text}*,target.ilike.*{text}*,check_name.ilike.*{text}*")
    res = query.order("at.desc,id.desc").range(offset, offset + limit).execute()
    actors = db.table("guard_event").select("actor").order("at", desc=True).limit(1000).execute().data or []
    return {"events": res.data or [], "total": res.count or 0, "actors": sorted({a["actor"] for a in actors})}

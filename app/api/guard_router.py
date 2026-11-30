from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta, timezone
from typing import Literal

from fastapi import APIRouter, BackgroundTasks, HTTPException
from pydantic import BaseModel

from ..core.fetch import or_filter
from ..database.connection import get_supabase_client
from ..guard import actions, delivery, events, layer2, views
from ..guard.core import WIB, parse_ts
from ..guard.expected import COLS as EXCEPTION_COLS
from ..guard.lifecycle import ACTIVE
from ..guard.registry import LEGACY_SETTINGS, TARGETS, specs
from ..guard.report import send_report
from ..guard.runner import run_due, run_target
from ..guard.settings import SettingsStore, save_setting

guard_router = APIRouter()
logger = logging.getLogger(__name__)
FINDING_COLS = ("fingerprint,target,check_name,key,period,severity,state,message,first_seen,last_seen,"
                "muted_until,snooze_reason,ack_by,ack_at,ack_note,resolved_at")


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
    results = [await run_target(db, TARGETS[n]) for n in req.targets]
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
    return {"targets": targets, "legacy": legacy}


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
    rows = res.data or []
    try:
        notes = layer2.latest_notes(db, [r["fingerprint"] for r in rows])
    except Exception:
        logger.warning("guard notes unavailable", exc_info=True)
        notes = {}
    return {"findings": [{**r, "note": notes.get(r["fingerprint"])} for r in rows], "total": res.count or 0}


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
    notes = (db.table("guard_note").select("id,label,explanation,evidence,model,created_at,reviewed_label,"
                                           "reviewed_by,reviewed_at")
             .eq("fingerprint", fp).order("id", desc=True).limit(10).execute().data or [])
    seen = (db.table("guard_finding_seen").select("run_id,guard_run(started_at,status)").eq("fingerprint", fp)
            .order("run_id", desc=True).limit(30).execute().data or [])
    log = (db.table("guard_event").select("id,at,actor,action,summary,detail").contains("fingerprints", [fp])
           .order("id", desc=True).limit(50).execute().data or [])
    f = rows[0]
    related = []
    if symbol := (f.get("key") or {}).get("symbol"):
        related = (db.table("guard_finding").select("fingerprint,target,check_name,severity,state,message,first_seen")
                   .contains("key", {"symbol": symbol}).in_("state", list(ACTIVE)).neq("fingerprint", fp)
                   .order("first_seen", desc=True).limit(20).execute().data or [])
    return {"finding": f, "notes": notes, "seen": seen, "events": log, "related": related}


class Bulk(BaseModel):
    actor: str
    action: Literal["ack", "snooze", "resolve", "reopen"]
    fingerprints: list[str]
    note: str = ""
    days: int = 7


def _act(b: Bulk) -> dict:
    return _guarded(actions.act, get_supabase_client(), _need(b.actor, "actor"), b.action, b.fingerprints, b.note,
                    b.days, _now())


@guard_router.post("/findings/bulk")
def bulk(body: Bulk):
    out = _act(body)
    return {"updated": out["updated"], "skipped": out["skipped"], "event_id": out["event_id"]}


class Actor(BaseModel):
    actor: str
    note: str = ""


class Snooze(Actor):
    days: int = 7


def _one(fp: str, action: str, body: Actor) -> dict:
    out = _act(Bulk(actor=body.actor, action=action, fingerprints=[fp], note=body.note,
                    days=getattr(body, "days", 7)))
    if not out["rows"]:
        raise HTTPException(404, "finding not found or already in that state")
    return out["rows"][0]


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


@guard_router.get("/sources")
def sources():
    return {t: {"columns": sorted(s["columns"]), "date_columns": sorted(s["date_columns"])}
            for t, s in sorted(views.SOURCES.items())}


@guard_router.post("/findings/{fp}/ack")
def ack(fp: str, body: Actor):
    return _one(fp, "ack", body)


@guard_router.post("/findings/{fp}/resolve")
def resolve(fp: str, body: Actor):
    return _one(fp, "resolve", body)


@guard_router.post("/findings/{fp}/snooze")
def snooze(fp: str, body: Snooze):
    return _one(fp, "snooze", body)


class Review(BaseModel):
    actor: str
    label: str


@guard_router.post("/notes/{note_id}/review")
def review_note(note_id: int, body: Review):
    if body.label not in layer2.LABELS:
        raise HTTPException(422, f"label must be one of {list(layer2.LABELS)}")
    actor, db = _need(body.actor, "actor"), get_supabase_client()
    rows = (db.table("guard_note")
            .update({"reviewed_label": body.label, "reviewed_by": actor, "reviewed_at": _now().isoformat()})
            .eq("id", note_id).execute().data)
    if not rows:
        raise HTTPException(404, "note not found")
    note = rows[0]
    events.record(db, actor, "label", fingerprints=[note["fingerprint"]],
                  summary=f"{body.label} (Claude said {note['label']})", detail={"note_id": note_id})
    return note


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


@guard_router.get("/settings/audit")
def settings_audit(limit: int = 50):
    return {"changes": get_supabase_client().table("guard_setting_audit").select("*")
            .order("at", desc=True).limit(min(limit, 500)).execute().data}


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
    checks = db.table("guard_check_result").select("*").eq("run_id", run_id).order("check_name").execute().data
    return {"run": rows[0], "checks": checks or []}


def _hides(db, target: str, check: str, match: dict) -> int:
    q = (db.table("guard_finding").select("fingerprint", count="exact").eq("target", target)
         .eq("check_name", check).in_("state", ["open", "acknowledged", "regressed"]).contains("key", match))
    return q.limit(1).execute().count or 0


@guard_router.get("/exceptions")
def exceptions():
    db = get_supabase_client()
    rows = db.table("guard_exception").select(EXCEPTION_COLS).order("expires").execute().data or []
    return {"exceptions": [{**r, "hides": _hides(db, r["target"], r["check_name"], r["match"])} for r in rows]}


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
    row = db.table("guard_exception").insert({"target": body.target, "check_name": body.check, "match": match,
                                              "reason": reason, "actor": actor,
                                              "expires": body.expires.isoformat()}).execute().data[0]
    events.record(db, actor, "exception_add", target=body.target, check=body.check,
                  summary=f"{json.dumps(match)} until {body.expires} · {reason}", detail={"id": row.get("id")})
    return row


@guard_router.post("/exceptions/{exc_id}/delete")
def delete_exception(exc_id: int, body: Actor):
    actor, db = _need(body.actor, "actor"), get_supabase_client()
    rows = db.table("guard_exception").delete().eq("id", exc_id).execute().data
    if not rows:
        raise HTTPException(404, "exception not found")
    r = rows[0]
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

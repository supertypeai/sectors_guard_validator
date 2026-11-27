from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, BackgroundTasks, HTTPException
from pydantic import BaseModel

from ..database.connection import get_supabase_client
from ..guard import layer2
from ..guard.core import WIB
from ..guard.registry import LEGACY_SETTINGS, TARGETS
from ..guard.report import send_report
from ..guard.runner import run_due, run_target
from ..guard.settings import SettingsStore, save_setting

guard_router = APIRouter()
logger = logging.getLogger(__name__)


class RunRequest(BaseModel):
    targets: list[str]


@guard_router.post("/run")
async def run(req: RunRequest):
    unknown = [n for n in req.targets if n not in TARGETS]
    if unknown:
        raise HTTPException(404, f"unknown targets: {unknown}")
    db = get_supabase_client()
    return {"results": [await run_target(db, TARGETS[n]) for n in req.targets]}


async def _tick():
    await run_due(get_supabase_client())


@guard_router.post("/tick", status_code=202)
async def tick(background: BackgroundTasks):
    background.add_task(_tick)
    return {"accepted": True, "hour_wib": datetime.now(timezone.utc).astimezone(WIB).hour}


def _settings_view(store: SettingsStore, target: str, check: str, spec: dict) -> dict:
    values = store.resolve(target, check, spec)
    return {name: {**s.spec(), "value": values[name]} for name, s in spec.items()}


class Actor(BaseModel):
    actor: str
    note: str = ""


class Snooze(Actor):
    days: int = 7


FINDING_COLS = ("fingerprint,target,check_name,key,period,severity,state,message,first_seen,last_seen,"
                "muted_until,snooze_reason,ack_by,ack_at,ack_note")


def _need(value: str, what: str) -> str:
    if not value.strip():
        raise HTTPException(422, f"{what} is required")
    return value.strip()


def _update_finding(fp: str, values: dict) -> dict:
    rows = get_supabase_client().table("guard_finding").update(values).eq("fingerprint", fp).execute().data
    if not rows:
        raise HTTPException(404, "finding not found")
    return rows[0]


@guard_router.get("/findings")
def findings(target: str | None = None, state: str = "open,regressed,acknowledged", limit: int = 200, offset: int = 0):
    db = get_supabase_client()
    q = db.table("guard_finding").select(FINDING_COLS).in_("state", state.split(","))
    if target:
        q = q.eq("target", target)
    rows = q.order("last_seen", desc=True).range(offset, offset + min(limit, 1000)).execute().data or []
    try:
        notes = layer2.latest_notes(db, [f["fingerprint"] for f in rows])
    except Exception:
        logger.warning("guard notes unavailable", exc_info=True)
        notes = {}
    return {"findings": [{**f, "note": notes.get(f["fingerprint"])} for f in rows]}


class Review(BaseModel):
    actor: str
    label: str


@guard_router.post("/notes/{note_id}/review")
def review_note(note_id: int, body: Review):
    if body.label not in layer2.LABELS:
        raise HTTPException(422, f"label must be one of {list(layer2.LABELS)}")
    rows = (get_supabase_client().table("guard_note")
            .update({"reviewed_label": body.label, "reviewed_by": _need(body.actor, "actor"), "reviewed_at": _now()})
            .eq("id", note_id).execute().data)
    if not rows:
        raise HTTPException(404, "note not found")
    return rows[0]


@guard_router.post("/findings/{fp}/ack")
def ack(fp: str, body: Actor):
    return _update_finding(fp, {"state": "acknowledged", "ack_by": _need(body.actor, "actor"),
                                "ack_at": _now(), "ack_note": body.note})


@guard_router.post("/findings/{fp}/resolve")
def resolve(fp: str, body: Actor):
    return _update_finding(fp, {"state": "resolved", "resolved_at": _now(), "clean_runs": 0,
                                "ack_by": _need(body.actor, "actor"), "ack_at": _now(), "ack_note": body.note})


@guard_router.post("/findings/{fp}/snooze")
def snooze(fp: str, body: Snooze):
    if not 1 <= body.days <= 30:
        raise HTTPException(422, "days must be 1-30")
    until = datetime.now(timezone.utc) + timedelta(days=body.days)
    return _update_finding(fp, {"muted_until": until.isoformat(), "snooze_reason": _need(body.note, "reason"),
                                "ack_by": _need(body.actor, "actor"), "ack_at": _now()})


class SettingChange(BaseModel):
    actor: str
    target: str
    check: str
    name: str
    value: object


@guard_router.put("/settings")
def put_setting(body: SettingChange):
    try:
        return save_setting(get_supabase_client(), body.target, body.check, body.name, body.value,
                            _need(body.actor, "actor"))
    except KeyError as e:
        raise HTTPException(404, f"unknown setting {e}")
    except (TypeError, ValueError) as e:
        raise HTTPException(422, str(e))


@guard_router.get("/settings/audit")
def settings_audit(limit: int = 50):
    return {"changes": get_supabase_client().table("guard_setting_audit").select("*")
            .order("at", desc=True).limit(min(limit, 500)).execute().data}


@guard_router.post("/report")
def report():
    return send_report(get_supabase_client())


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


@guard_router.get("/manifest")
def manifest():
    store = SettingsStore.load(get_supabase_client())
    targets = [{"name": t.name, "tier": t.tier, "owner": t.owner, "hours_wib": list(t.hours_wib),
                "weekdays": list(t.weekdays), "upstream": list(t.upstream), "description": t.description,
                "checks": [{"name": c.name, "settings": _settings_view(store, t.name, c.name, c.settings)}
                           for c in t.checks]}
               for t in TARGETS.values()]
    legacy = [{"target": t, "check": c, "settings": _settings_view(store, t, c, spec)}
              for (t, c), spec in LEGACY_SETTINGS.items()]
    return {"targets": targets, "legacy": legacy}

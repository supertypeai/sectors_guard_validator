from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from ..database.connection import get_supabase_client
from ..guard import delivery, events
from ..guard.destinations import DESTINATIONS
from .guard_router import _guarded, _need, _page

integrations_router = APIRouter()
Name = Literal["email", "viably", "webhook"]
DELIVERY_COLS = ("id,created_at,destination,event,dedupe_key,severity,title,fingerprints,status,attempts,"
                 "next_attempt_at,sent_at,error,ref,test,actor")


def _view(name: str, cfg: dict) -> dict:
    return {**cfg, **DESTINATIONS[name].describe(cfg)}


def _legacy_tables(db) -> list[dict]:
    try:
        rows = db.table("validation_configs").select("table_name,email_recipients").order("table_name").execute().data
    except Exception:
        return []
    return [{"table": r["table_name"], "recipients": r.get("email_recipients") or []} for r in rows or []]


@integrations_router.get("/integrations")
def integrations():
    db = get_supabase_client()
    cfgs = delivery.load(db, fresh=True)
    return {"destinations": [_view(n, c) for n, c in cfgs.items()],
            "events": [{"key": k, "label": label, "description": d} for k, (label, d) in delivery.EVENTS.items()],
            "stored": any(c["stored"] for c in cfgs.values()), "legacy_tables": _legacy_tables(db),
            "limits": {"daily_cap": delivery.DAILY_CAP, "quiet_days": delivery.QUIET_DAYS,
                       "max_attempts": delivery.MAX_ATTEMPTS}}


class DestinationIn(BaseModel):
    actor: str
    enabled: bool | None = None
    events: list[str] | None = None
    min_severity: Literal["FAIL", "WARN"] | None = None
    mode: Literal["immediate", "digest"] | None = None
    digest_hour: int | None = None
    target: dict | None = None


@integrations_router.put("/integrations/{name}")
def save_destination(name: Name, body: DestinationIn):
    db, actor = get_supabase_client(), _need(body.actor, "actor")
    changes = body.model_dump(exclude={"actor"}, exclude_none=True)
    try:
        return _view(name, _guarded(delivery.save, db, name, changes, actor))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(503, f"could not save; is the 2026-11-30 delivery migration applied? ({type(e).__name__})")


class Actor(BaseModel):
    actor: str


@integrations_router.post("/integrations/{name}/test")
def test_destination(name: Name, body: Actor):
    return delivery.send_test(get_supabase_client(), name, _need(body.actor, "actor"))


@integrations_router.get("/integrations/deliveries")
def deliveries(destination: str | None = None, status: str | None = None, limit: int = 20, offset: int = 0):
    offset, limit = _page(limit, offset, 100)
    q = get_supabase_client().table(delivery.TABLE).select(DELIVERY_COLS, count="exact")
    if destination:
        q = q.eq("destination", destination)
    if status:
        q = q.eq("status", status)
    try:
        res = q.order("id", desc=True).range(offset, offset + limit - 1).execute()
    except Exception:
        return {"deliveries": [], "total": 0, "available": False}
    return {"deliveries": res.data or [], "total": res.count or 0, "available": True}


@integrations_router.post("/integrations/deliveries/{delivery_id}/retry")
def retry_delivery(delivery_id: int, body: Actor):
    return _guarded(delivery.retry, get_supabase_client(), delivery_id, _need(body.actor, "actor"))


class TableRecipients(BaseModel):
    actor: str
    recipients: list[str]


@integrations_router.put("/integrations/email/tables/{table}")
def save_table_recipients(table: str, body: TableRecipients):
    db, actor = get_supabase_client(), _need(body.actor, "actor")
    emails = _guarded(delivery.clean_target, "email", {"recipients": body.recipients})["recipients"]
    old = db.table("validation_configs").select("email_recipients").eq("table_name", table).limit(1).execute().data
    if not old:
        raise HTTPException(404, f"no legacy config for {table}")
    db.table("validation_configs").update({"email_recipients": emails}).eq("table_name", table).execute()
    events.record(db, actor, "integration", target=table,
                  summary=f"Email recipients for {table}: {', '.join(old[0].get('email_recipients') or []) or 'default'}"
                          f" → {', '.join(emails) or 'default'}",
                  detail={"destination": "email", "kind": "table_recipients", "table": table,
                          "old": old[0].get("email_recipients"), "new": emails})
    return {"table": table, "recipients": emails}

from __future__ import annotations

from typing import Literal

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from ..database.connection import get_supabase_client
from ..guard import delivery, events
from ..guard.destinations import DESTINATIONS
from ..guard.registry import CHECK_TABLES
from .guard_router import _guarded, _need, _page

integrations_router = APIRouter()
Name = Literal["email", "viably", "webhook"]
DELIVERY_COLS = ("id,created_at,destination,event,dedupe_key,severity,title,fingerprints,status,attempts,"
                 "next_attempt_at,sent_at,error,ref,test,actor,to:message->data->to")


def _view(name: str, cfg: dict) -> dict:
    return {**cfg, **DESTINATIONS[name].describe(cfg)}


def _tables(db) -> list[dict]:
    owned = delivery.table_recipients(db, fresh=True)
    used: dict = {}
    for (target, _), tables in CHECK_TABLES.items():
        for t in tables:
            used.setdefault(t, []).append(target)
    return [{"table": t, "recipients": owned.get(t, []), "targets": sorted(set(used.get(t, []))),
             "legacy": t in owned} for t in sorted(set(owned) | set(used))]


@integrations_router.get("/integrations")
def integrations():
    db = get_supabase_client()
    cfgs = delivery.load(db, fresh=True)
    return {"destinations": [_view(n, c) for n, c in cfgs.items()],
            "events": [{"key": k, "label": label, "description": d} for k, (label, d) in delivery.EVENTS.items()],
            "stored": any(c["stored"] for c in cfgs.values()), "tables": _tables(db),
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
    return _view(name, _guarded(delivery.save, db, name, changes, actor))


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
    res = q.order("id", desc=True).range(offset, offset + limit - 1).execute()
    return {"deliveries": res.data or [], "total": res.count or 0}


@integrations_router.post("/integrations/deliveries/{delivery_id}/retry")
def retry_delivery(delivery_id: int, body: Actor):
    return _guarded(delivery.retry, get_supabase_client(), delivery_id, _need(body.actor, "actor"))


class TableRecipients(BaseModel):
    actor: str
    tables: dict[str, list[str]]


@integrations_router.put("/integrations/email/tables")
def save_table_recipients(body: TableRecipients):
    db, actor = get_supabase_client(), _need(body.actor, "actor")
    known = {t["table"] for t in _tables(db)}
    if unknown := sorted(set(body.tables) - known):
        raise HTTPException(404, f"unknown table: {', '.join(unknown)}")
    wanted = {t: _guarded(delivery.clean_target, "email", {"recipients": r})["recipients"] for t, r in body.tables.items()}
    old = {r["table_name"]: r.get("email_recipients") or [] for r in db.table("validation_configs")
           .select("table_name,email_recipients").in_("table_name", list(wanted)).execute().data or []}
    for table, emails in wanted.items():
        if table not in old:
            db.table("validation_configs").insert({"table_name": table, "email_recipients": emails,
                                                   "validation_types": [], "config_data": {}}).execute()
        elif old[table] != emails:
            db.table("validation_configs").update({"email_recipients": emails}).eq("table_name", table).execute()
        else:
            continue
        events.record(db, actor, "integration", target=table,
                      summary=f"Email recipients for {table}: {', '.join(old.get(table) or []) or 'shared list'}"
                              f" → {', '.join(emails) or 'shared list'}",
                      detail={"destination": "email", "kind": "table_recipients", "table": table,
                              "old": old.get(table), "new": emails})
    delivery.table_recipients(db, fresh=True)
    return {"tables": _tables(db)}

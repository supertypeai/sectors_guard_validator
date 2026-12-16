from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timedelta

from ..core.fingerprint import KEY_FIELDS, fingerprint
from ..core.severity import FAIL, INFO, WARN
from . import corrections, delivery, events, messages
from .core import WIB, parse_ts
from .lifecycle import ACTIVE, REPORTED
from .registry import TARGETS

ACTIONS = ("ack", "snooze", "resolve", "reopen")
COLS = ("fingerprint,target,check_name,message,state,muted_until,snooze_reason,ack_by,ack_at,ack_note,resolved_at,"
        "clean_runs")
CHUNK = 100
GENERAL = "general"


def _chunks(items: list, n: int = CHUNK):
    return (items[i:i + n] for i in range(0, len(items), n))


def _rows(db, fps: list[str]) -> list[dict]:
    return [r for chunk in _chunks(fps)
            for r in db.table("guard_finding").select(COLS).in_("fingerprint", chunk).execute().data or []]


def _muted(r: dict, now: datetime) -> bool:
    return (parse_ts(r.get("muted_until")) or now) > now


def applies(action: str, r: dict, now: datetime) -> bool:
    if action == "ack":
        return r["state"] in ("open", "regressed")
    if action in ("snooze", "resolve"):
        return r["state"] in ACTIVE
    return r["state"] in ("acknowledged", "resolved") or _muted(r, now)


def _values(action: str, r: dict, actor: str, note: str, days: int, now: datetime) -> dict:
    iso = now.isoformat()
    if action == "ack":
        return {"state": "acknowledged", "ack_by": actor, "ack_at": iso, "ack_note": note or None}
    if action == "resolve":
        return {"state": "resolved", "resolved_at": iso, "clean_runs": 0, "ack_by": actor, "ack_at": iso,
                "ack_note": note or None}
    if action == "snooze":
        return {"muted_until": (now + timedelta(days=days)).isoformat(), "snooze_reason": note}
    return {"state": "regressed" if r["state"] == "regressed" else "open", "muted_until": None, "snooze_reason": None,
            "ack_by": None, "ack_at": None, "ack_note": None, "resolved_at": None}


def _apply(db, changes: dict[str, dict]) -> list[dict]:
    groups: dict = defaultdict(list)
    for fp, values in changes.items():
        groups[json.dumps(values, sort_keys=True, default=str)].append(fp)
    return [r for key, fps in groups.items() for chunk in _chunks(fps)
            for r in db.table("guard_finding").update(json.loads(key)).in_("fingerprint", chunk).execute().data or []]


def _scope(rows: list[dict]) -> tuple:
    pairs = {(r["target"], r["check_name"]) for r in rows}
    return next(iter(pairs)) if len(pairs) == 1 else (None, None)


def act(db, actor: str, action: str, fingerprints: list[str], note: str, days: int, now: datetime,
        correction: dict | None = None) -> dict:
    if action not in ACTIONS:
        raise ValueError(f"action must be one of {list(ACTIONS)}")
    if correction is not None:
        if action != "resolve":
            raise ValueError("a correction needs resolve")
        correction = corrections.clean(correction, now.astimezone(WIB).date())
    fps = list(dict.fromkeys(fingerprints))
    if not 1 <= len(fps) <= 500:
        raise ValueError("between 1 and 500 fingerprints")
    note = note.strip()
    if action == "snooze" and not 1 <= days <= 30:
        raise ValueError("days must be 1-30")
    if action == "snooze" and not note:
        raise ValueError("a reason is required to snooze")
    rows = [r for r in _rows(db, fps) if applies(action, r, now)]
    eligible = {r["fingerprint"] for r in rows}
    skipped = [fp for fp in fps if fp not in eligible]
    if not rows:
        return {"updated": 0, "skipped": skipped, "event_id": None, "rows": []}
    target, check = _scope(rows)
    if correction is not None and target is None:
        raise ValueError("a correction covers findings of one check; resolve them separately")
    changes = {r["fingerprint"]: _values(action, r, actor, note, days, now) for r in rows}
    updated = _apply(db, changes)
    prior = {r["fingerprint"]: {c: r.get(c) for c in changes[r["fingerprint"]]} for r in rows}
    what = f"{len(rows)} findings" if len(rows) > 1 else rows[0]["message"][:120]
    extra = f"{days} days · {note}" if action == "snooze" else correction["particulars"] if correction else note
    event_id = events.record(db, actor, action, target=target, check=check, fingerprints=list(changes),
                             summary=f"{what} · {extra}" if extra else what,
                             detail={"prior": prior, **({"days": days} if action == "snooze" else {}),
                                     **({"correction": True} if correction else {})})
    out = {"updated": len(updated), "skipped": skipped, "event_id": event_id, "rows": updated}
    if correction:
        out["correction_id"] = corrections.record(db, actor, event_id, target, check, list(changes), correction)["id"]
    return out


def _still(action: str, r: dict, now: datetime) -> bool:
    if action == "ack":
        return r["state"] == "acknowledged"
    if action == "resolve":
        return r["state"] == "resolved"
    if action == "snooze":
        return _muted(r, now)
    return r["state"] in ("open", "regressed") and not _muted(r, now)


def undo(db, actor: str, event_id: int, now: datetime) -> dict:
    found = db.table("guard_event").select("*").eq("id", event_id).limit(1).execute().data
    if not found:
        raise LookupError("event not found")
    ev = found[0]
    prior = (ev.get("detail") or {}).get("prior")
    if ev["action"] not in ACTIONS or not prior:
        raise ValueError(f"a {ev['action']} event can't be undone")
    if db.table("guard_event").select("id").eq("action", "undo").eq("detail->>undoes", str(event_id)).limit(1) \
            .execute().data:
        raise ValueError("already undone")
    fps = list(prior)
    touched = {fp for chunk in _chunks(fps)
               for e in db.table("guard_event").select("fingerprints").gt("id", event_id)
               .not_.in_("action", ["comment", "correction"])
               .ov("fingerprints", chunk).execute().data or [] for fp in e["fingerprints"]}
    rows = [r for r in _rows(db, fps) if r["fingerprint"] not in touched and _still(ev["action"], r, now)]
    restore = {r["fingerprint"]: prior[r["fingerprint"]] for r in rows}
    skipped = [fp for fp in fps if fp not in restore]
    if not restore:
        return {"restored": 0, "skipped": skipped, "event_id": None}
    _apply(db, restore)
    if ev["action"] == "resolve":
        corrections.withdraw(db, event_id, set(restore), now)
    new_id = events.record(db, actor, "undo", target=ev.get("target"), check=ev.get("check_name"),
                           fingerprints=list(restore), summary=f"Undid {ev['action']} of {len(restore)} findings",
                           detail={"undoes": event_id, "action": ev["action"]})
    return {"restored": len(restore), "skipped": skipped, "event_id": new_id}


def comment(db, actor: str, text: str, fingerprint_: str | None, target: str | None, check: str | None) -> dict:
    text = text.strip()
    if not text:
        raise ValueError("comment text is required")
    if fingerprint_:
        rows = db.table("guard_finding").select("target,check_name").eq("fingerprint", fingerprint_).limit(1) \
            .execute().data
        if not rows:
            raise LookupError("finding not found")
        target, check = rows[0]["target"], rows[0]["check_name"]
    elif target not in TARGETS and target != GENERAL:
        raise LookupError(f"unknown target {target}; use a target name or '{GENERAL}'")
    event_id = events.record(db, actor, "comment", target=target, check=check,
                             fingerprints=[fingerprint_] if fingerprint_ else [], summary=text,
                             detail={"text": text[:4000]})
    return {"event_id": event_id, "target": target, "check": check, "fingerprint": fingerprint_}


def clean_key(key: dict) -> dict:
    bad = [k for k, v in key.items() if k not in KEY_FIELDS or isinstance(v, (dict, list)) or v in (None, "")]
    if bad:
        raise ValueError(f"key fields must be one of {list(KEY_FIELDS)} with a scalar value: {bad}")
    return key


def report(db, actor: str, target: str, message: str, severity: str, key: dict, period: str | None,
           details: str, now: datetime) -> dict:
    message, details = message.strip(), details.strip()
    if target not in TARGETS and target != GENERAL:
        raise LookupError(f"unknown target {target}; use a target name or '{GENERAL}'")
    if severity not in (FAIL, WARN, INFO):
        raise ValueError("severity must be FAIL, WARN or INFO")
    if not message:
        raise ValueError("message is required")
    key = clean_key(key)
    fp = fingerprint(target, REPORTED, key or {"message": message.lower()}, period)
    existing = db.table("guard_finding").select("fingerprint,state").eq("fingerprint", fp).limit(1).execute().data
    if existing and existing[0]["state"] in ACTIVE:
        if details:
            comment(db, actor, details, fp, None, None)
        return {"fingerprint": fp, "created": False, "state": existing[0]["state"], "event_id": None}
    iso = now.isoformat()
    row = {"fingerprint": fp, "target": target, "check_name": REPORTED, "key": key, "period": period,
           "severity": severity, "message": message[:500], "state": "open", "first_seen": iso, "last_seen": iso,
           "muted_until": None, "ack_by": None, "ack_at": None, "ack_note": None, "resolved_at": None, "clean_runs": 0}
    db.table("guard_finding").upsert(row).execute()
    event_id = events.record(db, actor, "report", target=target, check=REPORTED, fingerprints=[fp],
                             summary=f"{severity} · {message[:200]}", detail={"details": details[:4000]})
    if delivery.publish(db, messages.reported(row, actor, details), f"reported:{fp}:{iso}", now, [row],
                        lambda part: messages.reported(part[0], actor, details)):
        delivery.kick(db)
    return {"fingerprint": fp, "created": True, "state": "open", "event_id": event_id}

from __future__ import annotations

import hashlib
import logging
import re
import threading
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

from postgrest.types import ReturnMethod

from ..core.severity import FAIL, WARN
from . import events, messages
from .core import WIB, iso_z, parse_ts
from .destinations import DESTINATIONS, LEGACY, SendError
from .messages import ALERT, DIGEST, REPORTED, REVIEW, SYSTEM, Message, at_least

logger = logging.getLogger(__name__)
TABLE, CONFIG = "guard_delivery", "guard_destination"
DAILY_CAP, MAX_ATTEMPTS, BATCH, CACHE_SECONDS = 3, 3, 50, 60
QUIET_DAYS, REGRESSED_QUIET_HOURS, CLAIM_MINUTES, FP_CHUNK = 7, 24, 15, 200
SENT = ("pending", "sending", "sent")
EMAIL_RE = re.compile(r"^[^\s@,]+@[^\s@,]+\.[^\s@,]+$")
FIELDS = ("enabled", "events", "min_severity", "mode", "digest_hour", "target")
EVENTS = {
    ALERT: ("New findings and regressions", "Right after a run finds new or regressed findings at or above the threshold"),
    DIGEST: ("Daily digest", "One summary a day at the digest time"),
    REPORTED: ("Reported issues", "When someone reports an issue from Findings > Reported"),
    REVIEW: ("Claude review", "Findings Claude marked as needing a person"),
    SYSTEM: ("Guard health", "Guard itself is failing, such as Claude review failing 3 days in a row"),
    LEGACY: ("Legacy validator alerts", "Per-table emails from the legacy validators"),
}
DEFAULTS = {
    "email": {"enabled": True, "events": [ALERT, DIGEST, SYSTEM, LEGACY], "target": {"backup": True}},
    "viably": {"enabled": False, "events": [ALERT, DIGEST, REPORTED, REVIEW, SYSTEM], "target": {}},
    "webhook": {"enabled": True, "events": [ALERT, DIGEST, SYSTEM], "target": {}},
}
_cache: dict = {}


def default(name: str) -> dict:
    out = {"name": name, "min_severity": FAIL, "mode": "immediate", "digest_hour": 9, "stored": False, **DEFAULTS[name]}
    if name == "webhook":
        out["enabled"] = DESTINATIONS[name].missing(ALERT, out) is None
    return out


def load(db, fresh: bool = False) -> dict:
    hit = _cache.get("cfg")
    if hit and not fresh and time.monotonic() - hit[0] < CACHE_SECONDS:
        return hit[1]
    out = {name: default(name) for name in DESTINATIONS}
    try:
        for r in db.table(CONFIG).select("*").execute().data or []:
            if r["name"] in out:
                out[r["name"]] = {**out[r["name"]], **{k: r[k] for k in FIELDS if r.get(k) is not None},
                                  "stored": True, "updated_by": r.get("updated_by"), "updated_at": r.get("updated_at")}
    except Exception:
        logger.warning("guard_destination unavailable; using defaults", exc_info=True)
    _cache["cfg"] = (time.monotonic(), out)
    return out


def wants(cfg: dict, event: str) -> bool:
    return (cfg["enabled"] and event in cfg["events"]
            and not (event == ALERT and cfg["mode"] == "digest"))


def is_backup(cfg: dict) -> bool:
    return bool((cfg.get("target") or {}).get("backup"))


def route(cfgs: dict, event: str) -> list[str]:
    subscribed = [n for n, c in cfgs.items() if wants(c, event)]
    primary = [n for n in subscribed if not is_backup(cfgs[n])]
    return primary or subscribed


def backups(cfgs: dict, event: str, failed: str) -> list[str]:
    return [n for n, c in cfgs.items() if n != failed and is_backup(c) and wants(c, event)]


def _key(*parts) -> str:
    return hashlib.sha1(":".join(map(str, parts)).encode()).hexdigest()[:16]


def _row(name: str, msg: Message, key: str, now: datetime, status: str = "pending", **extra) -> dict:
    return {"destination": name, "event": msg.event, "dedupe_key": key, "severity": msg.severity,
            "title": msg.title[:300], "message": msg.to_json(), "fingerprints": msg.fingerprints[:1000],
            "status": status, "next_attempt_at": now.isoformat(), **extra}


def _insert(db, rows: list[dict]) -> None:
    if rows:
        db.table(TABLE).upsert(rows, on_conflict="destination,event,dedupe_key", ignore_duplicates=True,
                               returning=ReturnMethod.minimal).execute()


def _send_direct(cfgs: dict, name: str, raw: dict, key: str) -> bool:
    try:
        DESTINATIONS[name].send(Message.from_json(raw), cfgs[name], key)
        return True
    except Exception:
        logger.warning("direct %s delivery failed", name, exc_info=True)
        return False


def _fallback(cfgs: dict, rows: list[dict]) -> None:
    for r in rows:
        if r["status"] == "pending" and not _send_direct(cfgs, r["destination"], r["message"], r["dedupe_key"]):
            for name in backups(cfgs, r["event"], r["destination"]):
                _send_direct(cfgs, name, r["message"], r["dedupe_key"])


def _enqueue(db, cfgs: dict, rows: list[dict]) -> None:
    try:
        _insert(db, rows)
    except Exception:
        logger.warning("guard_delivery unavailable; sending directly", exc_info=True)
        _fallback(cfgs, rows)


def publish(db, msg: Message, key: str, now: datetime | None = None) -> list[str]:
    now = now or datetime.now(timezone.utc)
    cfgs = load(db)
    names = route(cfgs, msg.event)
    _enqueue(db, cfgs, [_row(n, msg, key, now) for n in names])
    return names


def _alerts(db):
    return db.table(TABLE).select("destination,fingerprints,created_at").eq("event", ALERT).eq("test", False) \
        .in_("status", list(SENT))


def alert_history(db, fingerprints: list[str], now: datetime) -> tuple[Counter, dict]:
    midnight = now.astimezone(WIB).replace(hour=0, minute=0, second=0, microsecond=0)
    last: dict = {}
    try:
        today = Counter(r["destination"] for r in _alerts(db).gte("created_at", iso_z(midnight)).execute().data or [])
        for i in range(0, len(fingerprints), FP_CHUNK):
            for r in (_alerts(db).ov("fingerprints", fingerprints[i:i + FP_CHUNK])
                      .gte("created_at", iso_z(now - timedelta(days=QUIET_DAYS))).execute().data or []):
                at = parse_ts(r["created_at"])
                for fp in r["fingerprints"] or []:
                    last[(r["destination"], fp)] = max(last.get((r["destination"], fp), at), at)
    except Exception:
        logger.warning("alert history unavailable", exc_info=True)
        return Counter(), {}
    return today, last


def plan_alerts(cfgs: dict, findings: list[dict], sent_today: Counter, last: dict,
                now: datetime) -> dict[str, tuple[list, str]]:
    def quiet(name: str, f: dict) -> bool:
        at = last.get((name, f["fingerprint"]))
        window = timedelta(hours=REGRESSED_QUIET_HOURS) if f.get("state") == "regressed" else timedelta(days=QUIET_DAYS)
        return at is not None and now - at < window

    out = {}
    for name in route(cfgs, ALERT):
        picked = [f for f in findings if at_least(f["severity"], cfgs[name]["min_severity"]) and not quiet(name, f)]
        if picked:
            out[name] = (picked, "held" if sent_today[name] >= DAILY_CAP else "pending")
    return out


def enqueue_alert(db, target: str, findings: list[dict], owner: str | None = None, now: datetime | None = None) -> None:
    if not findings:
        return
    now = now or datetime.now(timezone.utc)
    cfgs = load(db)
    if not route(cfgs, ALERT):
        return
    plans = plan_alerts(cfgs, findings, *alert_history(db, [f["fingerprint"] for f in findings], now), now)
    rows = [_row(name, messages.alert(target, picked, owner), _key(target, *sorted(f["fingerprint"] for f in picked)),
                 now, status) for name, (picked, status) in plans.items()]
    _enqueue(db, cfgs, rows)


def held_today(db, now: datetime) -> int:
    try:
        return (db.table(TABLE).select("id", count="exact").eq("status", "held")
                .gte("created_at", iso_z(now - timedelta(days=1))).limit(1).execute().count or 0)
    except Exception:
        return 0


def enqueue_digests(db, now: datetime, build, force: bool = False) -> list[str]:
    local = now.astimezone(WIB)
    cfgs = load(db)
    due = [n for n in route(cfgs, DIGEST) if force or int(cfgs[n]["digest_hour"]) == local.hour]
    if not due:
        return []
    report = build(db, now)
    key = f"digest:{local:%Y-%m-%dT%H:%M}" if force else f"digest:{local.date()}"
    rows = [_row(n, messages.digest(report, cfgs[n]["min_severity"]), key, now) for n in due]
    _enqueue(db, cfgs, rows)
    return due


def _update(db, row_id: int, values: dict) -> dict:
    data = db.table(TABLE).update(values).eq("id", row_id).execute().data
    return data[0] if data else values


def _failover(db, row: dict, cfgs: dict, now: datetime) -> None:
    names = backups(cfgs, row["event"], row["destination"])
    msg = Message.from_json(row["message"])
    _enqueue(db, cfgs, [_row(n, msg, f"{row['dedupe_key']}:backup", now) for n in names])


def deliver(db, row: dict, cfgs: dict, now: datetime | None = None, manual: bool = False) -> dict:
    now = now or datetime.now(timezone.utc)
    attempts = (row.get("attempts") or 0) + 1
    dest, cfg = DESTINATIONS[row["destination"]], cfgs[row["destination"]]
    try:
        ref = dest.send(Message.from_json(row["message"]), cfg, row["dedupe_key"])
    except Exception as e:
        err = e if isinstance(e, SendError) else SendError(f"{type(e).__name__}")
        final = err.permanent or attempts >= MAX_ATTEMPTS or manual or row.get("test")
        wait = err.retry_after or 300 * 2 ** (attempts - 1)
        out = _update(db, row["id"], {"status": "failed" if final else "pending", "attempts": attempts,
                                      "error": str(err)[:500], "next_attempt_at": (now + timedelta(seconds=wait)).isoformat()})
        if final and not (manual or row.get("test")):
            _failover(db, row, cfgs, now)
        return out
    return _update(db, row["id"], {"status": "sent", "attempts": attempts, "error": None, "ref": ref,
                                   "sent_at": now.isoformat()})


def _claim(db, row: dict, now: datetime) -> bool:
    return bool(db.table(TABLE).update({"status": "sending",
                                        "next_attempt_at": (now + timedelta(minutes=CLAIM_MINUTES)).isoformat()})
                .eq("id", row["id"]).eq("status", row["status"]).execute().data)


def dispatch(db, now: datetime | None = None) -> Counter:
    now = now or datetime.now(timezone.utc)
    done: Counter = Counter()
    cutoff = iso_z(now + timedelta(seconds=1))
    try:
        db.table(TABLE).update({"status": "pending"}, returning=ReturnMethod.minimal).eq("status", "sending") \
            .lt("next_attempt_at", cutoff).execute()
        rows = (db.table(TABLE).select("*").eq("status", "pending").lte("next_attempt_at", cutoff)
                .order("id").limit(BATCH).execute().data or [])
    except Exception:
        logger.warning("guard_delivery unavailable; nothing to dispatch", exc_info=True)
        return done
    cfgs = load(db, fresh=True)
    for row in rows:
        if _claim(db, row, now):
            done[deliver(db, {**row, "status": "sending"}, cfgs, now)["status"]] += 1
    return done


def kick(db) -> None:
    threading.Thread(target=dispatch, args=(db,), daemon=True, name="guard-delivery").start()


def send_test(db, name: str, actor: str, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    cfgs = load(db, fresh=True)
    msg = messages.test(DESTINATIONS[name].label, actor, now)
    row = {**_row(name, msg, f"test:{uuid.uuid4().hex}", now, "sending", test=True, actor=actor),
           "next_attempt_at": (now + timedelta(minutes=CLAIM_MINUTES)).isoformat()}
    try:
        stored = db.table(TABLE).insert(row).execute().data[0]
    except Exception:
        logger.warning("guard_delivery unavailable; test not logged", exc_info=True)
        try:
            DESTINATIONS[name].send(msg, cfgs[name], row["dedupe_key"])
            out = {**row, "status": "sent", "attempts": 1}
        except SendError as e:
            out = {**row, "status": "failed", "attempts": 1, "error": str(e)}
    else:
        out = deliver(db, stored, cfgs, now)
    events.record(db, actor, "integration", summary=f"Test to {DESTINATIONS[name].label}: {out['status']}"
                  + (f" ({out.get('error')})" if out.get("error") else ""),
                  detail={"destination": name, "kind": "test", "status": out["status"]})
    return out


def retry(db, row_id: int, actor: str, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    rows = db.table(TABLE).select("*").eq("id", row_id).limit(1).execute().data
    if not rows:
        raise LookupError(f"delivery {row_id} not found")
    row = rows[0]
    if row["status"] not in ("failed", "held"):
        raise ValueError(f"delivery {row_id} is {row['status']}; only failed or held deliveries can be retried")
    if not _claim(db, row, now):
        raise ValueError(f"delivery {row_id} is already being sent")
    out = deliver(db, {**row, "status": "sending"}, load(db, fresh=True), now, manual=True)
    events.record(db, actor, "integration", summary=f"Retried {row['event']} to {DESTINATIONS[row['destination']].label}: "
                  f"{out['status']}", fingerprints=row.get("fingerprints") or [],
                  detail={"destination": row["destination"], "kind": "retry", "delivery": row_id, "status": out["status"]})
    return out


def clean(name: str, body: dict) -> dict:
    dest, out = DESTINATIONS[name], {}
    if "enabled" in body:
        out["enabled"] = bool(body["enabled"])
    if "events" in body:
        bad = [e for e in body["events"] if e not in dest.events]
        if bad:
            raise ValueError(f"{dest.label} cannot send {bad}")
        out["events"] = [e for e in dest.events if e in body["events"]]
    if "min_severity" in body:
        if body["min_severity"] not in (FAIL, WARN):
            raise ValueError("min_severity must be FAIL or WARN")
        out["min_severity"] = body["min_severity"]
    if "mode" in body:
        if body["mode"] not in ("immediate", "digest"):
            raise ValueError("mode must be immediate or digest")
        out["mode"] = body["mode"]
    if "digest_hour" in body:
        hour = int(body["digest_hour"])
        if not 0 <= hour <= 23:
            raise ValueError("digest_hour must be 0-23 (WIB)")
        out["digest_hour"] = hour
    if "target" in body:
        out["target"] = clean_target(name, body["target"] or {})
    return out


def clean_target(name: str, t: dict) -> dict:
    if name == "email":
        emails = list(dict.fromkeys(str(e).strip().lower() for e in t.get("recipients") or [] if str(e).strip()))
        if bad := [e for e in emails if not EMAIL_RE.match(e)]:
            raise ValueError(f"invalid email: {', '.join(bad)}")
        return {"recipients": emails, "backup": bool(t.get("backup"))}
    if name == "viably":
        channel = str(t.get("channel") or "").strip()
        return {"channel": channel or None, "channel_name": str(t.get("channel_name") or "").strip() or None}
    return {}


def _fmt(v) -> str:
    if isinstance(v, list):
        return ", ".join(map(str, v)) or "none"
    if isinstance(v, dict):
        return ", ".join(f"{k}={_fmt(x)}" for k, x in v.items() if x not in (None, "")) or "none"
    return str(v)


def save(db, name: str, body: dict, actor: str) -> dict:
    changes = clean(name, body)
    old = load(db, fresh=True)[name]
    new = {**{k: old[k] for k in FIELDS}, **changes}
    diff = {k: (old[k], new[k]) for k in FIELDS if old[k] != new[k]}
    if not diff:
        return old
    db.table(CONFIG).upsert({"name": name, **new, "updated_by": actor,
                             "updated_at": datetime.now(timezone.utc).isoformat()},
                            on_conflict="name", returning=ReturnMethod.minimal).execute()
    label = DESTINATIONS[name].label
    events.record(db, actor, "integration",
                  summary=f"{label}: " + "; ".join(f"{k} {_fmt(a)} → {_fmt(b)}" for k, (a, b) in diff.items()),
                  detail={"destination": name, "kind": "settings", "old": {k: a for k, (a, _) in diff.items()},
                          "new": {k: b for k, (_, b) in diff.items()}})
    return load(db, fresh=True)[name]


def legacy_recipients(db) -> list[str] | None:
    cfg = load(db)["email"]
    if not wants(cfg, LEGACY):
        return None
    return DESTINATIONS["email"].recipients(cfg)

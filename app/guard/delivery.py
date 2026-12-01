from __future__ import annotations

import hashlib
import logging
import threading
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

from postgrest.types import ReturnMethod

from ..core.severity import FAIL, WARN
from . import events, messages
from .core import EMAIL_RE, WIB, iso_z, parse_ts
from .destinations import DESTINATIONS, LEGACY, SendError
from .messages import ALERT, DIGEST, REPORTED, REVIEW, SYSTEM, Message, at_least
from .registry import specs, tables_for
from .settings import SettingsStore

logger = logging.getLogger(__name__)
TABLE, CONFIG, KIND = "guard_delivery", "guard_setting", "destination"
DAILY_CAP, MAX_ATTEMPTS, BATCH, CACHE_SECONDS = 3, 3, 50, 60
QUIET_DAYS, REGRESSED_QUIET_HOURS, CLAIM_MINUTES, FP_CHUNK = 7, 24, 15, 200
SENT = ("pending", "sending", "sent")
ROUTING = ("shared", "tables")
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
    "email": {"enabled": True, "events": [ALERT, DIGEST, REVIEW, SYSTEM, LEGACY],
              "target": {"backup": False, "routing": "shared"}},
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
        for r in db.table(CONFIG).select("name,value,updated_by,updated_at").eq("kind", KIND).execute().data or []:
            if r["name"] in out:
                v = r["value"] or {}
                out[r["name"]] = {**out[r["name"]], **{k: v[k] for k in FIELDS if v.get(k) is not None},
                                  "stored": True, "updated_by": r.get("updated_by"), "updated_at": r.get("updated_at")}
    except Exception:
        logger.warning("destination settings unavailable; using defaults", exc_info=True)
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


def _enqueue(db, rows: list[dict]) -> None:
    if rows:
        db.table(TABLE).upsert(rows, on_conflict="destination,event,dedupe_key", ignore_duplicates=True,
                               returning=ReturnMethod.minimal).execute()


def table_recipients(db, fresh: bool = False) -> dict[str, list[str]]:
    hit = _cache.get("tables")
    if hit and not fresh and time.monotonic() - hit[0] < CACHE_SECONDS:
        return hit[1]
    try:
        rows = db.table("validation_configs").select("table_name,email_recipients").execute().data or []
    except Exception:
        logger.warning("table recipients unavailable; using the shared list", exc_info=True)
        rows = []
    out = {r["table_name"]: [str(e).strip().lower() for e in r.get("email_recipients") or [] if str(e).strip()]
           for r in rows}
    _cache["tables"] = (time.monotonic(), out)
    return out


def own_recipients(db, fresh: bool = False) -> dict[str, list[str]]:
    hit = _cache.get("own")
    if hit and not fresh and time.monotonic() - hit[0] < CACHE_SECONDS:
        return hit[1]
    store, out = SettingsStore.load(db), {}
    for (target, check), spec in specs().items():
        emails = "recipients" in spec and store.resolve(target, check, {"recipients": spec["recipients"]})["recipients"]
        if emails:
            out[target] = emails.split(", ")
    _cache["own"] = (time.monotonic(), out)
    return out


def finding_tables(f: dict) -> tuple:
    return tables_for(f.get("target") or "", f.get("check_name"))


def owners(db, cfg: dict) -> dict[str, list[str]]:
    return table_recipients(db) if (cfg.get("target") or {}).get("routing") == "tables" else {}


def people_for(db, cfg: dict, tables) -> list[str]:
    owned = owners(db, cfg)
    return sorted({p for t in tables for p in owned.get(t, [])}) or DESTINATIONS["email"].recipients(cfg)


def per_person(db, cfg: dict, items: list, tables_of=finding_tables) -> dict[str, list]:
    own, mine = own_recipients(db), defaultdict(list)
    for it in items:
        for p in own.get(it.get("target")) or people_for(db, cfg, tables_of(it)):
            mine[p].append(it)
    return dict(mine)


def grouped(plans: dict[str, tuple]) -> list[tuple[list[str], tuple]]:
    groups: dict = defaultdict(list)
    for person, plan in plans.items():
        groups[(tuple(id(x) for x in plan[0]), *plan[1:])].append(person)
    return [(people, plans[people[0]]) for people in groups.values()]


def addressed(msg: Message, people: list[str]) -> Message:
    msg.data = {**msg.data, "to": people}
    return msg


def publish(db, msg: Message, key: str, now: datetime | None = None, items: list | None = None,
            make=None) -> list[str]:
    now = now or datetime.now(timezone.utc)
    cfgs = load(db)
    names = route(cfgs, msg.event)
    rows = []
    for n in names:
        if n == "email" and make and items:
            rows += [_row(n, addressed(make(part), people), f"{key}:{_key(*people)}", now)
                     for people, (part,) in grouped({p: (xs,) for p, xs in per_person(db, cfgs[n], items).items()})]
        else:
            rows.append(_row(n, msg, key, now))
    _enqueue(db, rows)
    return names


def _alerts(db):
    return db.table(TABLE).select("destination,fingerprints,created_at,to:message->data->to").eq("event", ALERT) \
        .eq("test", False).in_("status", list(SENT))


def _lanes(row: dict, shared: list[str]) -> list[str]:
    if row["destination"] != "email":
        return [row["destination"]]
    return [f"email:{p}" for p in (row.get("to") or shared)]


def alert_history(db, fingerprints: list[str], now: datetime, shared: list[str] = ()) -> tuple[Counter, dict]:
    midnight = now.astimezone(WIB).replace(hour=0, minute=0, second=0, microsecond=0)
    last: dict = {}
    try:
        today = Counter(lane for r in _alerts(db).gte("created_at", iso_z(midnight)).execute().data or []
                        for lane in _lanes(r, shared))
        for i in range(0, len(fingerprints), FP_CHUNK):
            for r in (_alerts(db).ov("fingerprints", fingerprints[i:i + FP_CHUNK])
                      .gte("created_at", iso_z(now - timedelta(days=QUIET_DAYS))).execute().data or []):
                at = parse_ts(r["created_at"])
                for lane in _lanes(r, shared):
                    for fp in r["fingerprints"] or []:
                        last[(lane, fp)] = max(last.get((lane, fp), at), at)
    except Exception:
        logger.warning("alert history unavailable", exc_info=True)
        return Counter(), {}
    return today, last


def plan_alerts(cfgs: dict, findings: list[dict], sent_today: Counter, last: dict, now: datetime,
                people: dict[str, list] | None = None) -> dict[str, tuple[list, str]]:
    def quiet(lane: str, f: dict) -> bool:
        at = last.get((lane, f["fingerprint"]))
        window = timedelta(hours=REGRESSED_QUIET_HOURS) if f.get("state") == "regressed" else timedelta(days=QUIET_DAYS)
        return at is not None and now - at < window

    out = {}
    for name in route(cfgs, ALERT):
        lanes = ({f"email:{p}": fs for p, fs in people.items()} if name == "email" and people is not None
                 else {name: findings})
        for lane, items in lanes.items():
            picked = [f for f in items if at_least(f["severity"], cfgs[name]["min_severity"]) and not quiet(lane, f)]
            if picked:
                out[lane] = (picked, "held" if sent_today[lane] >= DAILY_CAP else "pending")
    return out


def _episode(findings: list[dict], now: datetime) -> list:
    return [now.astimezone(WIB).date(), *sorted(f"{f['fingerprint']}:{f.get('state')}" for f in findings)]


def enqueue_alerts(db, batches: list[tuple[str, list, str | None]], now: datetime | None = None) -> None:
    findings = [{**f, "target": f.get("target") or target} for target, fs, _ in batches for f in fs]
    if not findings:
        return
    now = now or datetime.now(timezone.utc)
    cfgs = load(db)
    if not route(cfgs, ALERT):
        return
    email = cfgs["email"]
    today, last = alert_history(db, [f["fingerprint"] for f in findings], now, DESTINATIONS["email"].recipients(email))
    rows = []
    for target, fs, owner in batches:
        plans = plan_alerts(cfgs, fs, today, last, now, people={})
        today.update(lane for lane, (_, status) in plans.items() if status == "pending")
        rows += [_row(lane, messages.alert(target, picked, owner), _key(target, *_episode(picked, now)), now, status)
                 for lane, (picked, status) in plans.items()]
    if "email" in route(cfgs, ALERT):
        owners = {o for _, _, o in batches}
        owner = owners.pop() if len(owners) == 1 else None
        plans = plan_alerts(cfgs, findings, today, last, now, per_person(db, email, findings))
        for people, (picked, status) in grouped({lane.removeprefix("email:"): p for lane, p in plans.items()
                                                 if lane.startswith("email:")}):
            rows.append(_row("email", addressed(messages.alert(None, picked, owner), people),
                             _key("email", *people, *_episode(picked, now)), now, status))
    _enqueue(db, rows)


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
    rows = []
    for n in due:
        floor = cfgs[n]["min_severity"]
        if n != "email":
            rows.append(_row(n, messages.digest(report, floor), key, now))
            continue
        for scope, people in digest_audience(db, cfgs[n]):
            msg = messages.digest(scoped(report, scope) if any(scope) else report, floor)
            rows.append(_row(n, addressed(msg, people), f"{key}:{_key(*people)}", now))
    _enqueue(db, rows)
    return due


def digest_audience(db, cfg: dict) -> list[tuple[tuple, list[str]]]:
    """Each scope is (tables, targets, skipped targets); an empty scope is the full report."""
    shared, own = set(DESTINATIONS["email"].recipients(cfg)), own_recipients(db)
    tables: dict = defaultdict(set)
    for table, people in owners(db, cfg).items():
        for p in people:
            tables[p].add(table)
    targets: dict = defaultdict(set)
    for target, people in own.items():
        for p in people:
            targets[p].add(target)
    groups: dict = defaultdict(list)
    for p in sorted(shared | tables.keys() | targets.keys()):
        skip = tuple(sorted(t for t, people in own.items() if p not in people))
        scope = ((), (), skip) if p in shared else (tuple(sorted(tables[p])), tuple(sorted(targets[p])), skip)
        groups[scope].append(p)
    return list(groups.items())


def scoped(r: dict, scope: tuple) -> dict:
    mine, targets, skip = set(scope[0]), set(scope[1]), set(scope[2])

    def keep_target(t: str, check: str | None = None) -> bool:
        if t in skip:
            return False
        return not (mine or targets) or t in targets or bool(mine & set(tables_for(t, check)))

    def keep(x: dict) -> bool:
        return keep_target(x.get("target") or "", x.get("check_name"))

    tables = scope[0]
    l2 = r["layer2"]
    return {**r, "tables": list(tables), "errored_targets": [t for t in r["errored_targets"] if keep_target(t)],
            "open_by_target": {t: n for t, n in r["open_by_target"].items() if keep_target(t)},
            "layer2": {**l2, "needs_person": [n for n in l2.get("needs_person", []) if keep(n)]} if l2["ok"] else l2,
            **{k: [x for x in r.get(k, []) if keep(x)] for k in
               ("snoozes_expired", "snoozes_expiring", "new_or_regressed_fail", "new_or_regressed_warn",
                "setting_changes")}}


def _update(db, row_id: int, values: dict) -> dict:
    data = db.table(TABLE).update(values).eq("id", row_id).execute().data
    return data[0] if data else values


def _failover(db, row: dict, cfgs: dict, now: datetime) -> None:
    names = backups(cfgs, row["event"], row["destination"])
    msg = Message.from_json(row["message"])
    _enqueue(db, [_row(n, msg, f"{row['dedupe_key']}:backup", now) for n in names])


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
    out = deliver(db, db.table(TABLE).insert(row).execute().data[0], cfgs, now)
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
        if t.get("routing", "shared") not in ROUTING:
            raise ValueError(f"invalid routing: {t['routing']}")
        out = {"recipients": emails, "backup": bool(t.get("backup"))}
        return out | {"routing": t["routing"]} if "routing" in t else out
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
    if "target" in changes:
        changes["target"] = {**(old["target"] or {}), **changes["target"]}
    new = {**{k: old[k] for k in FIELDS}, **changes}
    diff = {k: (old[k], new[k]) for k in FIELDS if old[k] != new[k]}
    if not diff:
        return old
    db.table(CONFIG).upsert({"kind": KIND, "target": "", "check_name": "", "name": name, "value": new,
                             "updated_by": actor, "updated_at": datetime.now(timezone.utc).isoformat()},
                            on_conflict="kind,target,check_name,name", returning=ReturnMethod.minimal).execute()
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

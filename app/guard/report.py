from __future__ import annotations

import logging
from collections import Counter
from datetime import datetime, timedelta, timezone

from ..core.fetch import fetch_all, or_filter
from ..core.severity import FAIL, WARN
from .core import PASS, WIB, iso_z, parse_ts
from . import delivery, expected
from .layer2 import TARGET as LAYER2
from .lifecycle import ACTIVE

logger = logging.getLogger(__name__)
FINDING_COLS = "fingerprint,target,check_name,key,severity,state,message,first_seen,muted_until"


def build(db, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    day, week, fortnight = (iso_z(now - timedelta(days=d)) for d in (1, 7, 14))
    def findings():
        return db.table("guard_finding")

    all_runs = fetch_all(lambda: db.table("guard_run").select("id,target,status,finished_at,error")
                         .gte("started_at", week), order=("id",))
    recent = [r for r in all_runs if r["finished_at"] and parse_ts(r["finished_at"]) > now - timedelta(days=1)]
    runs = [r for r in all_runs if r["target"] != LAYER2]
    finished = [r for r in recent if r["target"] != LAYER2]
    urgent = fetch_all(lambda: or_filter(
        findings().select(FINDING_COLS).in_("severity", [FAIL, WARN]).in_("state", ["open", "regressed"]),
        f"state.eq.regressed,first_seen.gt.{day}"), order=("fingerprint",))
    open_targets = fetch_all(lambda: findings().select("target").in_("state", list(ACTIVE)), order=("fingerprint",))
    return {
        "generated_at": now.isoformat(),
        "targets_ran": len({r["target"] for r in finished}),
        "targets_known": len({r["target"] for r in runs}),
        "errored_targets": sorted({r["target"] for r in finished if r["status"] == "ERROR"}),
        "snoozes_expired": findings().select(FINDING_COLS).in_("state", list(ACTIVE))
                           .gt("muted_until", day).lte("muted_until", iso_z(now)).execute().data or [],
        **{f"new_or_regressed_{sev.lower()}": [f for f in urgent if f["severity"] == sev
                                               and (parse_ts(f["muted_until"]) or now) <= now] for sev in (FAIL, WARN)},
        "open_by_target": dict(Counter(r["target"] for r in open_targets).most_common()),
        "older_than_14d": findings().select("fingerprint", count="exact").in_("state", list(ACTIVE))
                          .lt("first_seen", fortnight).limit(1).execute().count or 0,
        "snoozes_expiring": findings().select(FINDING_COLS).in_("state", list(ACTIVE))
                            .gt("muted_until", iso_z(now)).lte("muted_until", iso_z(now + timedelta(days=7)))
                            .execute().data or [],
        "held_alerts": delivery.held_today(db, now),
        "setting_changes": [{"target": e["target"], "check_name": e["check_name"], "name": e["detail"].get("name"),
                             "old_value": e["detail"].get("old"), "new_value": e["detail"].get("new"),
                             "actor": e["actor"], "at": e["at"]}
                            for e in db.table("guard_event").select("target,check_name,actor,at,detail")
                            .eq("action", "setting").gte("at", day).order("at", desc=True).execute().data or []],
        **_notes_section(db, [r for r in recent if r["target"] == LAYER2], day, week),
        "expected_expiring": [f"{e.target}/{e.check} {dict(e.match)} until {e.expires}"
                              for e in expected.expiring(expected.load(db), now.astimezone(WIB).date())],
    }


def _layer2(db, runs: list, since: str) -> dict:
    last = runs[-1] if runs else None
    if last is None or last["status"] != PASS:
        return {"ok": False, "error": (last or {}).get("error") or "no run in 24h"}
    rows = fetch_all(lambda: db.table("guard_finding").select("fingerprint,target,check_name,review")
                     .gte("review->>at", since), order=("fingerprint",))
    notes = [{"fingerprint": r["fingerprint"], "target": r.get("target"), "check_name": r.get("check_name"),
              "label": r["review"]["label"], "explanation": r["review"].get("explanation", "")} for r in rows]
    return {"ok": True, "labels": dict(Counter(n["label"] for n in notes)),
            "needs_person": [n for n in notes if n["label"] == "needs_person"][:10]}


def _agreement(db, since: str) -> dict:
    rows = fetch_all(lambda: db.table("guard_event").select("id,detail").eq("action", "label").gte("at", since),
                     order=("id",))
    return {"agreed": sum(r["detail"].get("label") == r["detail"].get("claude_label") for r in rows),
            "reviewed": len(rows)}


def _notes_section(db, runs: list, day: str, week: str) -> dict:
    try:
        return {"layer2": _layer2(db, runs, day), "agreement": _agreement(db, week)}
    except Exception as e:
        logger.warning("Claude notes unavailable", exc_info=True)
        return {"layer2": {"ok": False, "error": f"notes unavailable: {type(e).__name__}"},
                "agreement": {"agreed": 0, "reviewed": 0}}


def send_report(db, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    return {"destinations": delivery.enqueue_digests(db, now, build, force=True), "sent": delivery.dispatch(db, now)}

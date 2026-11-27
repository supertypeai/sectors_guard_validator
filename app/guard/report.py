from __future__ import annotations

import logging
from collections import Counter
from datetime import datetime, timedelta, timezone

from ..core.fetch import fetch_all, or_filter
from ..core.severity import FAIL
from .alerts import post
from .core import PASS, WIB, iso_z, parse_ts
from . import expected
from .layer2 import TARGET as LAYER2
from .lifecycle import ACTIVE

logger = logging.getLogger(__name__)
FINDING_COLS = "fingerprint,target,check_name,severity,state,message,first_seen,muted_until"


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
        findings().select(FINDING_COLS).eq("severity", FAIL).in_("state", ["open", "regressed"]),
        f"state.eq.regressed,first_seen.gt.{day}"), order=("fingerprint",))
    open_targets = fetch_all(lambda: findings().select("target").in_("state", list(ACTIVE)), order=("fingerprint",))
    return {
        "generated_at": now.isoformat(),
        "targets_ran": len({r["target"] for r in finished}),
        "targets_known": len({r["target"] for r in runs}),
        "errored_targets": sorted({r["target"] for r in finished if r["status"] == "ERROR"}),
        "snoozes_expired": findings().select(FINDING_COLS).in_("state", list(ACTIVE))
                           .gt("muted_until", day).lte("muted_until", iso_z(now)).execute().data or [],
        "new_or_regressed_fail": [f for f in urgent if (parse_ts(f["muted_until"]) or now) <= now],
        "open_by_target": dict(Counter(r["target"] for r in open_targets).most_common()),
        "older_than_14d": findings().select("fingerprint", count="exact").in_("state", list(ACTIVE))
                          .lt("first_seen", fortnight).limit(1).execute().count or 0,
        "snoozes_expiring": findings().select(FINDING_COLS).in_("state", list(ACTIVE))
                            .gt("muted_until", iso_z(now)).lte("muted_until", iso_z(now + timedelta(days=7)))
                            .execute().data or [],
        "undelivered_alerts": db.table("guard_alert").select("target,fingerprints")
                              .eq("delivered", False).gte("sent_at", day).execute().data or [],
        "setting_changes": db.table("guard_setting_audit").select("target,check_name,name,old_value,new_value,actor,at")
                           .gte("at", day).order("at", desc=True).execute().data or [],
        **_notes_section(db, [r for r in recent if r["target"] == LAYER2], day, week),
        "expected_expiring": [f"{e.target}/{e.check} {dict(e.match)} until {e.expires}"
                              for e in expected.expiring(expected.load(db), now.astimezone(WIB).date())],
    }


def _plain(text: str) -> str:
    return " ".join(str(text).translate({ord(c): " " for c in "<>@*_~`|"}).split())


def _layer2(db, runs: list, since: str) -> dict:
    last = runs[-1] if runs else None
    if last is None or last["status"] != PASS:
        return {"ok": False, "error": (last or {}).get("error") or "no run in 24h"}
    notes = fetch_all(lambda: db.table("guard_note").select("id,fingerprint,label,explanation").gte("created_at", since),
                      order=("id",))
    return {"ok": True, "labels": dict(Counter(n["label"] for n in notes)),
            "needs_person": [n for n in notes if n["label"] == "needs_person"][:10]}


def _agreement(db, since: str) -> dict:
    rows = fetch_all(lambda: db.table("guard_note").select("id,label,reviewed_label").gte("reviewed_at", since),
                     order=("id",))
    return {"agreed": sum(r["label"] == r["reviewed_label"] for r in rows), "reviewed": len(rows)}


def _notes_section(db, runs: list, day: str, week: str) -> dict:
    try:
        return {"layer2": _layer2(db, runs, day), "agreement": _agreement(db, week)}
    except Exception as e:
        logger.warning("guard_note unavailable", exc_info=True)
        return {"layer2": {"ok": False, "error": f"notes unavailable: {type(e).__name__}"},
                "agreement": {"agreed": 0, "reviewed": 0}}


def to_text(r: dict) -> str:
    red = r["new_or_regressed_fail"] or r["errored_targets"] or r["snoozes_expired"]
    lines = [f"[Sectors Guard daily] {'RED' if red else 'GREEN'}: guard ran {r['targets_ran']} of {r['targets_known']} targets"]
    lines += [f"Snooze ended: {f['target']} / {f['check_name']}: {f['message'][:160]}" for f in r["snoozes_expired"]]
    if r["errored_targets"]:
        lines.append("Errored: " + ", ".join(r["errored_targets"]))
    lines += [f"FAIL {f['target']} / {f['check_name']}: {f['message'][:160]}" for f in r["new_or_regressed_fail"][:15]]
    if r["undelivered_alerts"]:
        lines.append(f"Alerts held back by the daily cap: {sum(len(a['fingerprints']) for a in r['undelivered_alerts'])} finding(s)")
    lines.append("Open: " + (", ".join(f"{t} {n}" for t, n in list(r["open_by_target"].items())[:10]) or "none"))
    lines.append(f"Open > 14 days: {r['older_than_14d']}; snoozes expiring this week: {len(r['snoozes_expiring'])}")
    lines += [f"Setting {c['target']}/{c['check_name']}.{c['name']}: {c['old_value']} -> {c['new_value']} by {c['actor']}"
              for c in r["setting_changes"]]
    l2, agree = r["layer2"], r["agreement"]
    if l2["ok"]:
        lines.append("Layer 2: " + (", ".join(f"{k} {v}" for k, v in sorted(l2["labels"].items())) or "no notes"))
        lines += [f"  needs a person: {n['fingerprint'][:10]} {_plain(n['explanation'])[:160]}" for n in l2["needs_person"]]
    else:
        lines.append(f"Layer 2 not run: {str(l2['error'])[:200]}")
    if agree["reviewed"]:
        lines.append(f"Layer 2 spot checks this week: {agree['agreed']} of {agree['reviewed']} agreed")
    lines += [f"Never-flag entry expiring: {e}" for e in r["expected_expiring"]]
    return "\n".join(lines)


def send_report(db, now: datetime | None = None) -> dict:
    r = build(db, now)
    return {"delivered": post(to_text(r), r), "report": r}

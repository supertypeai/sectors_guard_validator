from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone

from ..core.fetch import fetch_all, or_filter
from ..core.severity import FAIL
from .alerts import post
from .core import iso_z, parse_ts
from .lifecycle import ACTIVE

FINDING_COLS = "fingerprint,target,check_name,severity,state,message,first_seen,muted_until"


def build(db, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    day, week, fortnight = (iso_z(now - timedelta(days=d)) for d in (1, 7, 14))
    def findings():
        return db.table("guard_finding")

    runs = fetch_all(lambda: db.table("guard_run").select("id,target,status,finished_at").gte("started_at", week),
                     order=("id",))
    finished = [r for r in runs if r["finished_at"] and parse_ts(r["finished_at"]) > now - timedelta(days=1)]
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
    }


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
    return "\n".join(lines)


def send_report(db, now: datetime | None = None) -> dict:
    r = build(db, now)
    return {"delivered": post(to_text(r), r), "report": r}

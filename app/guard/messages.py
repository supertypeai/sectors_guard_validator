from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime
from urllib.parse import quote

from ..config import settings
from ..core.severity import FAIL, INFO, WARN
from .core import WIB
from .registry import source

SHOW = 10
RANK = {FAIL: 3, WARN: 2, INFO: 1}
ALERT, DIGEST, REPORTED, REVIEW, SYSTEM, TEST = "alert", "digest", "reported", "review", "system", "test"


@dataclass
class Message:
    event: str
    title: str
    lines: list = field(default_factory=list)
    severity: str | None = None
    link: str | None = None
    fingerprints: list = field(default_factory=list)
    data: dict = field(default_factory=dict)

    def text(self) -> str:
        return "\n".join([self.title, *self.lines, *([f"Open in Guard: {self.link}"] if self.link else [])])

    def to_json(self) -> dict:
        return asdict(self)

    @classmethod
    def from_json(cls, raw: dict) -> "Message":
        return cls(**{k: raw[k] for k in cls.__dataclass_fields__ if k in raw})


def at_least(severity: str | None, floor: str) -> bool:
    return RANK.get(severity or "", 0) >= RANK[floor]


def url(path: str) -> str:
    return settings.frontend_url.rstrip("/") + path


def _clip(text, n: int = 200, plain: bool = False) -> str:
    text = str(text or "")
    return " ".join((text.translate({ord(c): " " for c in "<>@*~`|"}) if plain else text).split())[:n]


def _top(severities) -> str | None:
    return max(severities, key=lambda s: RANK.get(s, 0), default=None)


def _more(lines: list, total: int) -> list:
    return lines + ([f"... and {total - SHOW} more"] if total > SHOW else [])


def _fix(f: dict, target: str | None = None) -> str:
    where = source(f.get("target") or target or "", f.get("check_name"), f.get("key"))["fix_in"]
    return f" ({where})" if where else ""


def alert(target: str | None, findings: list[dict], owner: str | None = None) -> Message:
    targets = list(dict.fromkeys(f.get("target") or target for f in findings))
    one = targets[0] if len(targets) == 1 else None
    sev = _top(f["severity"] for f in findings)
    regressed = sum(f.get("state") == "regressed" for f in findings)
    title = (f"[Sectors Guard] {len(findings)} new {sev} finding(s) in {one or f'{len(targets)} targets'}"
             + (f", {regressed} regressed" if regressed else "") + (f" (owner: {owner})" if owner else ""))
    lines = [f"- {f['severity']} {'' if one else (f.get('target') or target) + ' / '}{f['check_name']}"
             f"{' (regressed)' if f.get('state') == 'regressed' else ''}: {_clip(f['message'])}{_fix(f, target)}"
             for f in findings[:SHOW]]
    return Message(ALERT, title, _more(lines, len(findings)), sev,
                   url("/findings?view=open" + (f"&target={quote(one)}" if one else "")),
                   [f["fingerprint"] for f in findings],
                   {"target": one, "targets": targets, "owner": owner, "count": len(findings), "regressed": regressed})


def digest(r: dict, floor: str = FAIL) -> Message:
    new = r["new_or_regressed_fail"] + (r.get("new_or_regressed_warn", []) if floor == WARN else [])
    red = bool(r["new_or_regressed_fail"] or r["errored_targets"] or r["snoozes_expired"])
    lines = [f"Covers your tables: {', '.join(r['tables'])}"] if r.get("tables") else []
    lines += [f"Snooze ended: {f['target']} / {f['check_name']}: {_clip(f['message'], 160)}" for f in r["snoozes_expired"]]
    if r["errored_targets"]:
        lines.append("Errored: " + ", ".join(r["errored_targets"]))
    lines += [f"{f['severity']} {f['target']} / {f['check_name']}: {_clip(f['message'], 160)}{_fix(f)}"
              for f in new[:15]]
    if len(new) > 15:
        lines.append(f"... and {len(new) - 15} more new or regressed")
    if r.get("held_alerts"):
        lines.append(f"Alerts held back by the daily cap: {r['held_alerts']}")
    lines.append("Open: " + (", ".join(f"{t} {n}" for t, n in list(r["open_by_target"].items())[:10]) or "none"))
    lines.append(f"Open > 14 days: {r['older_than_14d']}; snoozes expiring this week: {len(r['snoozes_expiring'])}")
    lines += [f"Setting {c['target']}/{c['check_name']}.{c['name']}: {c['old_value']} -> {c['new_value']} by {c['actor']}"
              for c in r["setting_changes"]]
    l2, agree = r["layer2"], r["agreement"]
    if l2["ok"]:
        lines.append("Claude review: " + (", ".join(f"{k} {v}" for k, v in sorted(l2["labels"].items())) or "no notes"))
        lines += [f"  needs a person: {n['fingerprint'][:10]} {_clip(n['explanation'], 160, True)}" for n in l2["needs_person"]]
    else:
        lines.append(f"Claude review not run: {_clip(l2['error'])}")
    if agree["reviewed"]:
        lines.append(f"Claude spot checks this week: {agree['agreed']} of {agree['reviewed']} agreed")
    lines += [f"Never-flag entry expiring: {e}" for e in r["expected_expiring"]]
    title = (f"[Sectors Guard daily] {'RED' if red else 'GREEN'}: guard ran {r['targets_ran']} of "
             f"{r['targets_known']} targets")
    return Message(DIGEST, title, lines, FAIL if red else None, url("/overview"), [f["fingerprint"] for f in new],
                   {"red": red, "new": len(new), "errored": len(r["errored_targets"])})


def reported(f: dict, actor: str, details: str = "") -> Message:
    lines = [f"Target: {f['target']}{_fix(f)}", f"Severity: {f['severity']}", f"Reported by: {actor}"]
    if f.get("key"):
        lines.append("Key: " + ", ".join(f"{k}={v}" for k, v in f["key"].items()))
    if f.get("period"):
        lines.append(f"Period: {f['period']}")
    if details:
        lines.append(f"Details: {_clip(details, 1500, True)}")
    return Message(REPORTED, f"[Sectors Guard] Reported: {_clip(f['message'], 150, True)}", lines, f["severity"],
                   url(f"/findings?source=reported&box=all&fp={f['fingerprint']}"), [f["fingerprint"]],
                   {"target": f["target"], "reporter": actor})


def review(notes: list[dict]) -> Message:
    lines = [f"- {n.get('target', '')} / {n.get('check_name', '')}: {_clip(n['explanation'], 240, True)}" for n in notes[:SHOW]]
    return Message(REVIEW, f"[Sectors Guard] Claude review: {len(notes)} finding(s) need a person",
                   _more(lines, len(notes)), WARN, url("/claude"), [n["fingerprint"] for n in notes],
                   {"count": len(notes)})


def system(text: str) -> Message:
    return Message(SYSTEM, f"[Sectors Guard] {_clip(text, 150)}", [_clip(text, 1000)], FAIL, url("/runs"))


def test(destination: str, actor: str, now: datetime) -> Message:
    when = now.astimezone(WIB).strftime("%d %b %Y %H:%M WIB")
    return Message(TEST, "[Sectors Guard] Test message, please ignore",
                   [f"Sent by {actor} from Guard > Integrations at {when} to check the {destination} connection.",
                    "No action needed."], None, url("/integrations"), [], {"test": True})

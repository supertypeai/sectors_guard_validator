from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

from postgrest.types import ReturnMethod

from ..core.fetch import or_filter
from ..core.severity import FAIL, WARN
from . import delivery, events, layer2_us, messages
from .actions import _chunks
from .core import ERROR, PASS, iso_z
from .registry import TARGETS

logger = logging.getLogger(__name__)
PROMPT = Path(__file__).with_name("layer2_prompt.md")
TARGET = "layer2"
CAP, EVIDENCE_ROWS, PAGE_AFTER, SKIP_HOURS, RENOTE_DAYS, FETCH, EXAMPLES = 40, 8, 3, 20, 7, 500, 5
EVIDENCE_TRIES = 2 * CAP
ACTOR = "claude"
LABELS = ("real_error", "expected", "needs_person")
COLS = "fingerprint,target,check_name,key,period,severity,state,message,first_seen"
RULE_TARGETS = sorted(t.name for t in TARGETS.values() if any(c.loads for c in t.checks))


def _sha(text: str, n: int) -> str:
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:n]


def prompt_version() -> str:
    return _sha(PROMPT.read_text(encoding="utf-8"), 12)


def _rule(target: str, check: str):
    t = TARGETS.get(target)
    return next((c for c in t.checks if c.name == check and c.loads), None) if t else None


def _upper(period) -> str | None:
    p = str(period or "")
    return f"{p}-12-31" if len(p) == 4 and p.isdigit() else (p[:10] if len(p) >= 10 else None)


def _symbol(f: dict):
    sym = (f.get("key") or {}).get("symbol")
    return sym[0] if isinstance(sym, list) and sym else sym


def _evidence(db, f: dict) -> list:
    if layer2_us.applies(f):
        return layer2_us.evidence(db, f)
    try:
        rule, sym = _rule(f["target"], f["check_name"]), _symbol(f)
        if not _eligible(f):
            return []
        spec = next(iter(rule.loads.values()))
        q = db.table(spec.table).select(spec.columns).eq("symbol", sym)
        if spec.date_column:
            if upper := _upper(f.get("period")):
                q = q.lte(spec.date_column, upper)
            q = q.order(spec.date_column, desc=True)
        return q.limit(EVIDENCE_ROWS).execute().data or []
    except Exception:
        logger.warning("evidence for %s unavailable", f.get("fingerprint"), exc_info=True)
        return []


def _can_look(f: dict) -> bool:
    return bool(layer2_us.lookups(f)) if layer2_us.applies(f) else _eligible(f)


def _eligible(f: dict) -> bool:
    return _rule(f["target"], f["check_name"]) is not None and isinstance(_symbol(f), str)


def _group(f: dict) -> tuple:
    if _eligible(f):
        return (f["fingerprint"],)
    pattern = str(f.get("message") or "")
    values = {str(x) for v in (f.get("key") or {}).values() for x in (v if isinstance(v, list) else [v]) if x}
    for v in sorted((v for v in values if len(v) > 1), key=len, reverse=True):
        pattern = pattern.replace(v, "{}")
    return f["target"], f["check_name"], f.get("severity"), f.get("period"), pattern


def _entries(db, rows: list) -> list:
    groups: dict = {}
    for f in rows:
        groups.setdefault(_group(f), []).append(f)
    with_evidence, rest, tries, notes = [], [], 0, layer2_us.RuleNotes(db)
    for members in groups.values():
        look = len(with_evidence) < CAP and tries < EVIDENCE_TRIES and _can_look(members[0])
        tries += look
        evidence = _evidence(db, members[0]) if look else []
        entry = {**members[0], "evidence": evidence, "fingerprints": [m["fingerprint"] for m in members]}
        if about := notes.about(members[0]):
            entry["rule"] = about
        if len(members) > 1:
            entry |= {"count": len(members), "examples": [m.get("key") for m in members[:EXAMPLES]]}
        (with_evidence if evidence else rest).append(entry)
    return (with_evidence + rest)[:CAP]


def recently_passed(db, now: datetime) -> bool:
    rows = (db.table("guard_run").select("id").eq("target", TARGET).eq("status", PASS)
            .gte("started_at", iso_z(now - timedelta(hours=SKIP_HOURS))).limit(1).execute().data)
    return bool(rows)


def _candidates(db, now: datetime) -> list:
    since, rows = iso_z(now - timedelta(days=RENOTE_DAYS)), []
    for rules in (True, False):
        for sev in (FAIL, WARN):
            q = (db.table("guard_finding").select(COLS).eq("severity", sev).in_("state", ["open", "regressed"])
                 .is_("review->>reviewed_label", "null"))
            q = q.in_("target", RULE_TARGETS) if rules else q.not_.in_("target", RULE_TARGETS)
            q = or_filter(or_filter(q, f"muted_until.is.null,muted_until.lt.{iso_z(now)}"),
                          f"review.is.null,review->>at.lt.{since}")
            rows += q.order("first_seen", desc=True).limit(FETCH).execute().data or []
    return rows


def export(db, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    findings = _entries(db, _candidates(db, now))
    return {"prompt_version": prompt_version(), "generated_at": now.isoformat(),
            "input_hash": _sha(json.dumps(findings, sort_keys=True, default=str), 16), "findings": findings}


def _record(db, status: str, error: str | None, notes: int) -> None:
    now = datetime.now(timezone.utc).isoformat()
    db.table("guard_run").insert({"target": TARGET, "started_at": now, "finished_at": now, "status": status,
                                  "rows_scanned": notes, "findings": 0, "error": error},
                                 returning=ReturnMethod.minimal).execute()


def valid_notes(notes, exported: dict, model: str) -> list[dict]:
    known, out = {f["fingerprint"]: f for f in exported["findings"]}, {}
    for n in notes if isinstance(notes, list) else []:
        fp = n.get("fingerprint") if isinstance(n, dict) else None
        if isinstance(fp, str) and fp in known and fp not in out and n.get("label") in LABELS:
            out[fp] = {"fingerprint": fp, "fingerprints": known[fp].get("fingerprints") or [fp], "label": n["label"],
                       "explanation": str(n.get("explanation", ""))[:2000],
                       "evidence": str(n.get("evidence", ""))[:4000], "prompt_version": exported["prompt_version"],
                       "model": model, "input_hash": exported["input_hash"]}
    return list(out.values())


def ingest(db, notes, exported: dict, model: str, now: datetime | None = None) -> int:
    rows = valid_notes(notes, exported, model)
    if exported["findings"] and not rows:
        raise ValueError(f"0 valid notes for {len(exported['findings'])} findings")
    at = (now or datetime.now(timezone.utc)).isoformat()
    by_fp = {f["fingerprint"]: f for f in exported["findings"]}
    for n in rows:
        review = {k: v for k, v in n.items() if k not in ("fingerprint", "fingerprints")} | {"at": at}
        f = by_fp[n["fingerprint"]]
        for chunk in _chunks(n["fingerprints"]):
            db.table("guard_finding").update({"review": review}, returning=ReturnMethod.minimal) \
                .in_("fingerprint", chunk).execute()
        events.record(db, ACTOR, "review", target=f.get("target"), check=f.get("check_name"),
                      fingerprints=n["fingerprints"], summary=f"{n['label']} · {n['explanation'][:200]}",
                      detail=review)
    _record(db, PASS, None, len(rows))
    needs = [{**by_fp[n["fingerprint"]], **n, "fingerprint": fp}
             for n in rows if n["label"] == "needs_person" for fp in n["fingerprints"]]
    if needs:
        delivery.publish(db, messages.review(needs), f"review:{exported['input_hash']}", items=needs,
                         make=messages.review)
    return len(rows)


def fail(db, reason: str) -> None:
    _record(db, ERROR, reason[:1000], 0)
    recent = (db.table("guard_run").select("status").eq("target", TARGET).order("id", desc=True)
              .limit(PAGE_AFTER).execute().data or [])
    if len(recent) == PAGE_AFTER and all(r["status"] == ERROR for r in recent):
        delivery.publish(db, messages.system(f"Claude review failed {PAGE_AFTER} days in a row: {reason[:300]}"),
                         f"layer2-failed:{datetime.now(timezone.utc).date()}")


def label(db, fp: str, actor: str, verdict: str, now: datetime) -> dict:
    rows = db.table("guard_finding").select("target,check_name,review").eq("fingerprint", fp).limit(1).execute().data
    review = rows[0]["review"] if rows else None
    if not review:
        raise LookupError("no Claude note on this finding")
    review = {**review, "reviewed_label": verdict, "reviewed_by": actor, "reviewed_at": now.isoformat()}
    db.table("guard_finding").update({"review": review}, returning=ReturnMethod.minimal).eq("fingerprint", fp).execute()
    events.record(db, actor, "label", target=rows[0].get("target"), check=rows[0].get("check_name"),
                  fingerprints=[fp], summary=f"{verdict} (Claude said {review['label']})",
                  detail={"label": verdict, "claude_label": review["label"]})
    return review

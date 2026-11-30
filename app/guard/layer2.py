from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

from postgrest.types import ReturnMethod

from ..core.fetch import or_filter
from ..core.severity import FAIL, WARN
from . import delivery, messages
from .core import ERROR, PASS, iso_z
from .registry import TARGETS

logger = logging.getLogger(__name__)
PROMPT = Path(__file__).with_name("layer2_prompt.md")
TARGET = "layer2"
CAP, EVIDENCE_ROWS, PAGE_AFTER, SKIP_HOURS, NOTE_CHUNK = 40, 8, 3, 20, 200
CANDIDATES, RENOTE_DAYS, NOTE_ROWS = 1000, 7, 5000
LABELS = ("real_error", "expected", "needs_person")
COLS = "fingerprint,target,check_name,key,period,severity,state,message,first_seen"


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


def _evidence(db, f: dict) -> list:
    try:
        rule, sym = _rule(f["target"], f["check_name"]), (f.get("key") or {}).get("symbol")
        sym = sym[0] if isinstance(sym, list) and sym else sym
        if rule is None or not isinstance(sym, str):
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


def recently_passed(db, now: datetime) -> bool:
    rows = (db.table("guard_run").select("id").eq("target", TARGET).eq("status", PASS)
            .gte("started_at", iso_z(now - timedelta(hours=SKIP_HOURS))).limit(1).execute().data)
    return bool(rows)


def _recently_noted(db, fingerprints: list[str], since: str) -> set:
    out = set()
    for i in range(0, len(fingerprints), NOTE_CHUNK):
        out |= {n["fingerprint"] for n in db.table("guard_note").select("fingerprint")
                .in_("fingerprint", fingerprints[i:i + NOTE_CHUNK]).gte("created_at", since).execute().data or []}
    return out


def export(db, now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    since = iso_z(now - timedelta(days=RENOTE_DAYS))
    rows: list = []
    for sev in (FAIL, WARN):
        if len(rows) < CAP:
            q = or_filter(db.table("guard_finding").select(COLS).eq("severity", sev).in_("state", ["open", "regressed"]),
                          f"muted_until.is.null,muted_until.lt.{iso_z(now)}")
            candidates = q.order("first_seen", desc=True).limit(CANDIDATES).execute().data or []
            noted = _recently_noted(db, [f["fingerprint"] for f in candidates], since)
            rows += [f for f in candidates if f["fingerprint"] not in noted][:CAP - len(rows)]
    findings = [{**f, "evidence": _evidence(db, f)} for f in rows]
    return {"prompt_version": prompt_version(), "generated_at": now.isoformat(),
            "input_hash": _sha(json.dumps(findings, sort_keys=True, default=str), 16), "findings": findings}


def _record(db, status: str, error: str | None, notes: int) -> None:
    now = datetime.now(timezone.utc).isoformat()
    db.table("guard_run").insert({"target": TARGET, "started_at": now, "finished_at": now, "status": status,
                                  "rows_scanned": notes, "findings": 0, "error": error},
                                 returning=ReturnMethod.minimal).execute()


def valid_notes(notes, exported: dict, model: str) -> list[dict]:
    known, out = {f["fingerprint"] for f in exported["findings"]}, {}
    for n in notes if isinstance(notes, list) else []:
        fp = n.get("fingerprint") if isinstance(n, dict) else None
        if isinstance(fp, str) and fp in known and fp not in out and n.get("label") in LABELS:
            out[fp] = {"fingerprint": fp, "label": n["label"], "explanation": str(n.get("explanation", ""))[:2000],
                       "evidence": str(n.get("evidence", ""))[:4000], "prompt_version": exported["prompt_version"],
                       "model": model, "input_hash": exported["input_hash"]}
    return list(out.values())


def ingest(db, notes, exported: dict, model: str) -> int:
    rows = valid_notes(notes, exported, model)
    if exported["findings"] and not rows:
        raise ValueError(f"0 valid notes for {len(exported['findings'])} findings")
    if rows:
        db.table("guard_note").insert(rows, returning=ReturnMethod.minimal).execute()
    _record(db, PASS, None, len(rows))
    by_fp = {f["fingerprint"]: f for f in exported["findings"]}
    needs = [{**by_fp[n["fingerprint"]], **n} for n in rows if n["label"] == "needs_person"]
    if needs:
        delivery.publish(db, messages.review(needs), f"review:{exported['input_hash']}")
    return len(rows)


def fail(db, reason: str) -> None:
    _record(db, ERROR, reason[:1000], 0)
    recent = (db.table("guard_run").select("status").eq("target", TARGET).order("id", desc=True)
              .limit(PAGE_AFTER).execute().data or [])
    if len(recent) == PAGE_AFTER and all(r["status"] == ERROR for r in recent):
        delivery.publish(db, messages.system(f"Claude review failed {PAGE_AFTER} days in a row: {reason[:300]}"),
                         f"layer2-failed:{datetime.now(timezone.utc).date()}")


def latest_notes(db, fingerprints: list[str]) -> dict:
    out: dict = {}
    for i in range(0, len(fingerprints), NOTE_CHUNK):
        rows = (db.table("guard_note").select("id,fingerprint,label,explanation,evidence,reviewed_label,created_at")
                .in_("fingerprint", fingerprints[i:i + NOTE_CHUNK]).order("id", desc=True).limit(NOTE_ROWS)
                .execute().data or [])
        for n in rows:
            out.setdefault(n["fingerprint"], n)
    return out

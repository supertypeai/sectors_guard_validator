from __future__ import annotations

import logging
import re
from datetime import date

from ..core.fetch import or_filter

logger = logging.getLogger(__name__)
ITEMS = ("Insider trading", "Financial statement", "Dividend", "Stock price", "Company profile", "Ownership", "Other")
MARKETS = ("IDX", "US", "SGX")
DEFAULT_ITEM = {
    **dict.fromkeys(("filings", "us_trades"), "Insider trading"),
    **dict.fromkeys(("financials_annual", "financials_quarterly", "financial_sources", "website_financials",
                     "us_financials", "us_segments", "us_debt_maturities"), "Financial statement"),
    **dict.fromkeys(("dividends", "sgx_dividends"), "Dividend"),
    **dict.fromkeys(("tier1_prices", "idx_trading", "stock_page", "sgx_prices", "sgx_stock_page", "us_prices"),
                    "Stock price"),
    **dict.fromkeys(("company_text", "text_quality", "us_companies"), "Company profile"),
    **dict.fromkeys(("us_ownership", "us_holdings"), "Ownership"),
}
TEXT = ("item", "particulars", "pre_value", "post_value")
EDITABLE = (*TEXT, "source", "treatment_date", "public")
MAX = 300
COLS = "id,created_at,created_by,fingerprints,market,item,particulars,pre_value,post_value,source,treatment_date,public"
NUMBER = re.compile(r"^-?\d+(\.\d+)?$")


def market(target: str) -> str:
    return "US" if target.startswith("us_") else "SGX" if target.startswith("sgx_") else "IDX"


def default_item(target: str) -> str:
    return DEFAULT_ITEM.get(target, "Other")


def clean(c: dict, today: date) -> dict:
    out = {k: str(c.get(k) or "").strip() for k in TEXT}
    if out["item"] not in ITEMS:
        raise ValueError(f"item must be one of {list(ITEMS)}")
    for k in TEXT[1:]:
        if not out[k]:
            raise ValueError(f"{k.replace('_', ' ')} is required")
        if len(out[k]) > MAX:
            raise ValueError(f"{k.replace('_', ' ')} is over {MAX} characters")
    source = str(c.get("source") or "").strip() or None
    if source and not re.match(r"^https?://\S+$", source, re.I):
        raise ValueError("source must be an http(s) link")
    when = date.fromisoformat(str(c["treatment_date"])[:10]) if c.get("treatment_date") else today
    if when > today:
        raise ValueError("treatment date can't be in the future")
    if c.get("market") and c["market"] not in MARKETS:
        raise ValueError(f"market must be one of {list(MARKETS)}")
    return {**out, "source": source, "treatment_date": when.isoformat(), "public": c.get("public", True) is not False,
            **({"market": c["market"]} if c.get("market") else {})}


def record(db, actor: str, event_id: int | None, target: str, fingerprints: list[str], c: dict) -> dict:
    row = {"market": market(target), **c, "created_by": actor, "event_id": event_id, "fingerprints": fingerprints}
    return db.table("guard_correction").insert(row).execute().data[0]


def withdraw(db, event_id: int, restored: set) -> None:
    for r in db.table("guard_correction").select("id,fingerprints").eq("event_id", event_id).execute().data or []:
        if set(r["fingerprints"]) <= restored:
            db.table("guard_correction").delete().eq("id", r["id"]).execute()


def for_finding(db, fp: str) -> list[dict]:
    try:
        return db.table("guard_correction").select(COLS).contains("fingerprints", [fp]).order("id", desc=True) \
            .execute().data or []
    except Exception:
        logger.warning("guard_correction read failed", exc_info=True)
        return []


def update(db, cid: int, fields: dict, today: date) -> dict:
    found = db.table("guard_correction").select(COLS).eq("id", cid).limit(1).execute().data
    if not found:
        raise LookupError("correction not found")
    old = found[0]
    new = clean({**old, **{k: v for k, v in fields.items() if k in EDITABLE}}, today)
    changed = {k: v for k, v in new.items() if v != old.get(k)}
    if not changed:
        return old
    saved = db.table("guard_correction").update(changed).eq("id", cid).execute().data
    return (saved or [{**old, **changed}])[0]


def listing(db, mkt: str | None, visibility: str, text: str, limit: int, offset: int) -> dict:
    query = db.table("guard_correction").select(COLS, count="exact")
    if mkt:
        query = query.eq("market", mkt)
    if visibility != "all":
        query = query.eq("public", visibility == "public")
    if text:
        query = or_filter(query, ",".join(f"{c}.ilike.*{text}*" for c in (*TEXT, "created_by")))
    res = query.order("treatment_date", desc=True).order("id", desc=True).range(offset, offset + limit - 1).execute()
    rows = res.data or []
    fps = list({fp for r in rows for fp in r["fingerprints"][:1]})
    found = {f["fingerprint"]: f for f in (db.table("guard_finding").select("fingerprint,target,check_name,message")
                                           .in_("fingerprint", fps).execute().data or [] if fps else [])}
    return {"corrections": [{**r, "finding": found.get(next(iter(r["fingerprints"]), None))} for r in rows],
            "total": res.count or 0}


def pending(db, mkt: str = "IDX") -> list[dict]:
    return db.table("guard_correction").select(COLS).eq("market", mkt).eq("public", True) \
        .order("treatment_date").order("id").execute().data or []


def _num(v: str):
    s = v.replace(",", "")
    if not NUMBER.match(s):
        return v
    return float(s) if "." in s else int(s)


def to_row(c: dict) -> dict:
    return {"TreatmentDate": str(c["treatment_date"])[:10], "Item": c["item"], "Particulars": c["particulars"],
            "Pre-intervention": _num(c["pre_value"]), "Post-intervention": _num(c["post_value"]),
            "Source": c.get("source") or None, "Ref": f"guard:{c['id']}"}


def merge(existing: list[dict], new: list[dict]) -> list[dict]:
    have = {r.get("Ref") for r in existing}
    return existing + sorted((r for r in new if r["Ref"] not in have),
                             key=lambda r: (r["TreatmentDate"], int(r["Ref"].split(":")[1])))

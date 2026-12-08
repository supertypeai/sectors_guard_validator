from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from dataclasses import dataclass

from ...core.severity import INFO, WARN
from ..core import Load, Rule
from .common import hit

ZERO_WIDTH = "​‌‍﻿"
NBSP = " "
DOUBLE_SPACE = re.compile(r"\S {2,}\S")
DEFECTS = (
    ("edge whitespace", lambda s: s != s.strip(" \t\r\n" + NBSP + ZERO_WIDTH)),
    ("tab/newline", lambda s: any(c in s for c in "\t\r\n")),
    ("NBSP", lambda s: NBSP in s),
    ("zero-width char", lambda s: any(c in s for c in ZERO_WIDTH)),
)
# prose, where line breaks and spacing are the author's; the label checks skip these columns and JSON keys
FREE_TEXT = frozenset({"address", "agm_place", "qa", "body", "summary", "remarks_text", "relationship_text",
                       "deemed_interest_text", "evidence", "reason", "context"})
TITLES = frozenset({"title"})
SYMBOL_COLUMNS = ("symbol", "supplier_ticker")
KEY_AS = {"recording_date": "date", "agm_date": "date"}


@dataclass(frozen=True)
class Source:
    table: str
    labels: tuple
    key: tuple = ("symbol",)
    period: str | None = None
    free: tuple = ()
    date_column: str | None = None
    days: int | None = None

    @property
    def load(self) -> Load:
        cols = dict.fromkeys((*self.key, *((self.period,) if self.period else ()), *self.labels))
        return Load(self.table, ",".join(cols), self.date_column, self.days, scoped=False, empty_ok=True)


Y = "financial_year"
MANUAL = ("income_stmt_metrics", "balance_sheet_metrics", "cash_flow_metrics", "sankey_component",
          "industry_breakdown")
SOURCES = (
    Source("idx_manual_input", MANUAL, ("symbol", Y), Y),
    Source("sgx_manual_input", MANUAL, ("symbol", Y), Y),
    Source("idx_cost_of_revenue", ("company_name", "cost_of_revenue_breakdown"), ("symbol", "year"), "year"),
    Source("idx_e020", ("environmental", "social", "governance"), ("symbol", Y), Y, free=("description",)),
    Source("idx_company_customer", ("client_name", "client_ticker"), ("supplier_ticker", Y), Y),
    Source("idx_one_percent_ownership", ("investor_name", "investor_type", "nationality", "domicile",
                                         "investor_classification"), ("symbol", "date"), "date",
           date_column="date", days=120),
    Source("idx_company_profile", ("company_name", "industry", "sub_industry", "listing_board", "shareholders",
                                   "directors", "commissioners", "audit_committees", "alias")),
    Source("idx_institution_transactions", ("top_buyers", "top_sellers"), ("symbol", "date"), "date",
           date_column="date", days=120),
    Source("idx_filings", ("title", "tags", "holder_name", "holder_type", "transaction_type"), ("id",)),
    Source("idx_agm", ("agm_place_desc", "tags"), ("symbol", "recording_date")),
    Source("idx_news", ("title", "tags", "tickers", "sub_sector"), ("id",)),
    Source("sgx_news", ("title", "tags", "symbols", "sub_sector"), ("id",)),
    Source("sgx_companies", ("name", "short_name", "sector", "sub_sector", "management", "shareholders")),
    Source("sgx_analyst_report", ("contributor", "analyst", "title", "rating", "target_basis"), ("symbol", "date")),
    Source("sgx_filings", ("title", "tags", "holder_name", "holder_type", "transaction_type", "filing_type",
                           "notification_type"), ("id",)),
    Source("sgx_agm", ("meeting_type", "agm_place_desc", "tags"), ("symbol", "agm_date")),
    Source("sgx_reit_property", ("property_name", "country", "category", "land_tenure", "status"),
           ("symbol", Y), Y),
    Source("sgx_reit_top_tenant", ("client_name", "industry", "pct_basis"), ("symbol", Y), Y),
    Source("sgx_reit_trade_mix", ("category", "pct_basis"), ("symbol", Y), Y),
    Source("sgx_reit_property_transaction", ("property_name", "counterparty", "transaction_type", "basis"),
           ("symbol", Y), Y),
)
LOADS = {s.table: s.load for s in SOURCES}
TABLES = tuple(LOADS)
PERIODIC = tuple(s.table for s in SOURCES if s.period)


def _parsed(s: str):
    if s.lstrip()[:1] in ("{", "["):
        try:
            v = json.loads(s)
        except ValueError:
            return None
        return v if isinstance(v, (dict, list)) else None
    return None


def strings(value, path: str = "", free: frozenset = FREE_TEXT):
    """(path, text) for every label string in a cell: dict keys and values, through lists and JSON-in-strings."""
    if isinstance(value, str):
        inner = _parsed(value)
        if inner is not None:
            yield from strings(inner, path, free)
        else:
            yield path, value
    elif isinstance(value, dict):
        for k, v in value.items():
            k = str(k)
            if k in free:
                continue
            yield f"{path}{{key}}" if path else "{key}", k
            yield from strings(v, f"{path}.{k}" if path else k, free)
    elif isinstance(value, list):
        for v in value:
            yield from strings(v, f"{path}[]", free)


def norm(s: str) -> str:
    return " ".join(s.translate({ord(c): None for c in ZERO_WIDTH}).split()).casefold()


def _cells(data):
    for src in SOURCES:
        free = FREE_TEXT | set(src.free)
        for r in data.get(src.table) or []:
            for col in src.labels:
                if col not in free and r.get(col) is not None:
                    yield src, r, col, list(strings(r[col], "", frozenset(free)))


def _key(src: Source, r: dict) -> tuple:
    return tuple(("symbol" if c in SYMBOL_COLUMNS else KEY_AS.get(c, c), r.get(c)) for c in src.key)


def _sample(found: list, n: int = 3) -> str:
    return ", ".join(f"{p + '=' if p else ''}{t!r}" for p, t in found[:n])


def _per_cell(data, flag, cols=lambda col: True):
    """One hit per (table, row key, column): the rows sharing a key are pooled so a finding stays one fingerprint."""
    pooled = defaultdict(list)
    for src, r, col, found in _cells(data):
        if cols(col):
            pooled[(src.table, _key(src, r), col)] += [(p, t, kind) for p, t in found for kind in flag(t)]
    for (table, key, col), bad in pooled.items():
        if bad:
            who = " ".join(str(v) for _, v in key)
            yield f"{who} {table}.{col}", bad, hit("", table=table, field=col, **dict(key))


def _defects(t: str) -> list:
    return [name for name, test in DEFECTS if test(t)]


def whitespace(titles: bool):
    """titles=True reads only display titles, where browsers collapse the whitespace; the rest are labels."""
    def find(data, ctx, s):
        for where, bad, h in _per_cell(data, _defects, lambda col: (col in TITLES) == titles):
            values = sorted({(p, t) for p, t, _ in bad})
            kinds = "; ".join(f"{n} {k}" for k, n in Counter(k for *_, k in bad).items())
            yield {**h, "message": f"{where}: {len(values)} values with stray whitespace ({kinds}), "
                                   f"e.g. {_sample(values)}"}
    return find


def double_space(data, ctx, s):
    for where, bad, h in _per_cell(data, lambda t: ["double space"] if DOUBLE_SPACE.search(t) else []):
        values = sorted({(p, t) for p, t, _ in bad})
        yield {**h, "message": f"{where}: {len(values)} values with a double space, e.g. {_sample(values)}"}


def label_drift(data, ctx, s):
    """Same symbol and column, labels equal after trim, casefold and space collapsing but spelled differently in
    different periods; spellings that sit side by side in every period are left to text_whitespace."""
    seen = defaultdict(lambda: defaultdict(set))
    for src, r, col, found in _cells(data):
        if not src.period:
            continue
        sym = next((r.get(c) for c in src.key if c in SYMBOL_COLUMNS), None)
        for _, t in found:
            if n := norm(t):
                seen[(src.table, sym, col, n)][t].add(str(r.get(src.period))[:10])
    for (table, sym, col, n), variants in sorted(seen.items(), key=lambda kv: tuple(map(str, kv[0]))):
        if len(variants) > 1 and len({frozenset(p) for p in variants.values()}) > 1:
            shown = " vs ".join(f"{v!r} ({', '.join(sorted(p))})"
                                for v, p in sorted(variants.items(), key=lambda kv: min(kv[1])))
            yield hit(f"{sym} {table}.{col}: one label spelled {len(variants)} ways across periods: {shown}",
                      table=table, symbol=sym, field=col, metric_key=n)


RULES = (
    Rule("text_whitespace", LOADS, whitespace(titles=False), WARN, tables=TABLES),
    Rule("title_whitespace", LOADS, whitespace(titles=True), INFO, tables=TABLES),
    Rule("text_double_space", LOADS, double_space, INFO, tables=TABLES),
    Rule("label_drift", {t: LOADS[t] for t in PERIODIC}, label_drift, WARN, tables=PERIODIC),
)

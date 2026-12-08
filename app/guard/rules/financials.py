from __future__ import annotations

from statistics import mean, median

from ...core.severity import FAIL, INFO, WARN
from ..core import Load, Rule, Setting
from .common import calc, group, hit, num, rel_diff, tol

COMBINE = {
    "ocf": "net_operating_cash_flow", "capex": "capital_expenditure", "fcf": "free_cash_flow",
    "revenue": "revenue", "earnings": "earnings", "ebt": "earnings_before_tax", "tax": "tax",
    "minorities": "minorities", "assets": "total_assets", "liabilities": "total_liabilities",
    "equity": "total_equity", "debt": "total_debt", "ncf": "net_cash_flow", "cfi": "net_investing_cash_flow",
    "cff": "net_financing_cash_flow", "gross_loan": "gross_loan", "allowance": "allowance_for_loans",
    "net_loan": "net_loan", "deposit": "total_deposit", "ca": "current_account", "sa": "savings_account",
    "td": "time_deposit", "nii": "net_interest_income", "non_ii": "non_interest_income",
    "opex": "operating_expense", "capital": "total_capital", "rwa": "total_risk_weighted_asset",
}
QUARTER = {**{k: v for k, v in COMBINE.items() if k not in ("capital", "rwa")}, "revenue": "total_revenue"}
YAHOO = {
    "ocf": "net_operating_cash_flow", "capex": "capital_expenditure", "fcf": "free_cash_flow",
    "revenue": "total_revenue", "earnings": "net_income", "assets": "total_assets",
    "liabilities": "total_liabilities", "equity": "total_equity", "debt": "total_debt",
}
SHEETS = {
    "ocf": ("cash_flow_metrics", "operating_cash_flow"), "capex": ("cash_flow_metrics", "capital_expenditure"),
    "fcf": ("cash_flow_metrics", "free_cash_flow"), "revenue": ("income_stmt_metrics", "total_revenue"),
    "earnings": ("income_stmt_metrics", "net_income"), "assets": ("balance_sheet_metrics", "total_asset"),
    "liabilities": ("balance_sheet_metrics", "total_liabilities"),
    "equity": ("balance_sheet_metrics", "total_equity"), "debt": ("balance_sheet_metrics", "total_debt"),
}
MANUAL = {k: v for k, v in SHEETS.items() if k != "debt"}
WEBSITE = {
    "ocf": "operating_cash_flow", "capex": "capital_expenditure", "fcf": "free_cash_flow", "revenue": "revenue",
    "earnings": "earnings", "assets": "total_assets", "liabilities": "total_liabilities",
    "equity": "total_equity", "debt": "total_debt",
}
ISLAMIC = frozenset({"BANK.JK", "BRIS.JK", "BSIM.JK", "PNBS.JK", "BTPS.JK"})
BANKS = Load("idx_company_profile", "symbol", filters=(("eq", "sub_sector_id", 19),))
# insurance, financing, holding and investment companies: earnings above revenue is normal for them
NON_OPERATING = Load("idx_company_profile", "symbol", filters=(("in_", "sub_sector_id", (4, 20, 21)),))
# insurance, banks, financing, holding and investment, investment services
FINANCIAL = Load("idx_company_profile", "symbol,sub_sector_id", filters=(("in_", "sub_sector_id", (4, 19, 20, 21, 22)),))
INVESTMENT_SUB_SECTORS = (21, 22)


def _get(row: dict, src):
    return row.get(src) if isinstance(src, str) else (row.get(src[0]) or {}).get(src[1])


def canon(row: dict, mapping: dict, period: str, symbol: str | None = None) -> dict:
    out = {"symbol": symbol or row["symbol"], "period": period, "currency": row.get("currency")}
    out.update({k: num(_get(row, src)) for k, src in mapping.items()})
    return out


def _cols(mapping: dict, *extra: str) -> str:
    return ",".join(["symbol", *extra, *sorted({s if isinstance(s, str) else s[0] for s in mapping.values()})])


def table_source(table: str, mapping: dict, period_col: str = "date", yearly: bool = True, *extra: str):
    cut = 4 if yearly else 10
    return (Load(table, _cols(mapping, period_col, *extra)),
            lambda rows: [canon(r, mapping, str(r[period_col])[:cut]) for r in rows])


COMBINE_ANNUAL = table_source("idx_combine_financials_annual", COMBINE)
COMBINE_QUARTER = table_source("idx_combine_financials_quarterly", QUARTER, "date", False)
YAHOO_ANNUAL = table_source("idx_financials_annual", YAHOO)
SHEETS_ANNUAL = table_source("idx_financial_sheets_annual", SHEETS, "date", True, "currency")
MANUAL_ANNUAL = table_source("idx_manual_input", MANUAL, "financial_year")
WEBSITE_SOURCE = (
    Load("idx_company_report", "symbol,historical_financials"),
    lambda rows: [canon(e, WEBSITE, str(e.get("year")), r["symbol"])
                  for r in rows for e in (r.get("historical_financials") or []) if isinstance(e, dict)],
)


def _tol(rel: float, abs_tol: float) -> dict:
    return {"rel_tol": Setting(rel, 0.0, 1.0), "abs_tol": Setting(abs_tol, 0.0, 1e13)}


def identity(label: str, lhs, rhs, skip_banks: bool = False, skip=frozenset()):
    def find(rows, data, s):
        excluded = set(skip) | ({b["symbol"] for b in data["banks"]} if skip_banks else set())
        for r in rows:
            a, options = lhs(r), rhs(r)
            if a is None or options is None or r["symbol"] in excluded:
                continue
            options = options if isinstance(options, tuple) else (options,)
            if all(abs(a - b) > tol(min(abs(a), abs(b)), s["rel_tol"], s["abs_tol"]) for b in options):
                yield hit(f"{r['symbol']} {r['period']}: {label}: {a:,.0f} vs {options[0]:,.0f}",
                          symbol=r["symbol"], period=r["period"])
    return find


def _year(period) -> int | None:
    return int(period[:4]) if str(period)[:4].isdigit() else None


def recent(spec: tuple, years: int = 2) -> tuple:
    """Run a noisy rule on each company's latest `years` years only, so old history doesn't flood the queue."""
    name, find, sev, settings = spec

    def run(rows, data, s):
        last: dict = {}
        for r in rows:
            if (y := _year(r["period"])) is not None:
                last[r["symbol"]] = max(last.get(r["symbol"], y), y)
        return find([r for r in rows if (y := _year(r["period"])) is not None
                     and y > last[r["symbol"]] - s["years"]], data, s)
    return name, run, sev, {**settings, "years": Setting(years, 1, 30)}


def row_rule(test, message):
    def find(rows, data, s):
        for r in rows:
            if test(r, s):
                yield hit(f"{r['symbol']} {r['period']}: {message(r, s)}", symbol=r["symbol"], period=r["period"])
    return find


def ratio_spec(name: str, label: str, value, lo: float, hi: float) -> tuple:
    def find(rows, data, s):
        banks = {b["symbol"] for b in data["banks"]} - ISLAMIC
        for r in rows:
            v = value(r) if r["symbol"] in banks else None
            if v is not None and not s["min"] <= v <= s["max"]:
                yield hit(f"{r['symbol']} {r['period']}: {label} {v:.3f} outside {s['min']:g}..{s['max']:g}",
                          symbol=r["symbol"], period=r["period"])
    return name, find, INFO, {"min": Setting(lo, -10.0, 10.0), "max": Setting(hi, -10.0, 10.0)}


def extreme_change(pct: float, multiple: float, min_rows: int, years: int = 2) -> tuple:
    def find(rows, data, s):
        for sym, rs in group(rows).items():
            if len(rs) < s["min_rows"]:
                continue
            rs = sorted(rs, key=lambda r: r["period"])
            for f in ("revenue", "earnings", "assets"):
                changes = [(b["period"], (b[f] - a[f]) / abs(a[f]) * 100) for a, b in zip(rs, rs[1:])
                           if a[f] not in (None, 0) and b[f] is not None]
                if not changes:
                    continue
                avg = mean(abs(c) for _, c in changes)
                extreme = [c for _, c in changes if abs(c) > s["pct"] and abs(c) > avg * s["avg_multiple"]]
                if len(extreme) > 1:
                    periods = [p for p, c in changes if abs(c) > s["pct"]]
                    yield hit(f"{sym}: {f} has {len(extreme)} extreme changes (>{s['pct']:g}%) in {periods}; "
                              f"average change {avg:.1f}%", symbol=sym, field=f)
    return find, {"pct": Setting(pct, 10.0, 10000.0), "avg_multiple": Setting(multiple, 1.0, 20.0),
                  "min_rows": Setting(min_rows, 2, 20)}, years


def scale_jump(rows, data, s):
    for sym, rs in group(rows).items():
        rs = sorted(rs, key=lambda r: r["period"])
        for a, b in zip(rs, rs[1:]):
            for f in ("revenue", "assets"):
                x, y = a[f], b[f]
                if x and y and (x > 0) == (y > 0) and max(abs(x / y), abs(y / x)) >= s["ratio"]:
                    yield hit(f"{sym} {b['period']}: {f} moved {y / x:.4g}x from {a['period']}",
                              symbol=sym, period=b["period"], field=f)


def _latest_rows(rows) -> list:
    return [max(rs, key=lambda r: r["period"]) for rs in group(rows).values()]


def empty_latest(rows, data, s):
    for r in _latest_rows(rows):
        if all(r.get(k) is None for k in QUARTER):
            yield hit(f"{r['symbol']} {r['period']}: latest quarter row is empty", symbol=r["symbol"],
                      period=r["period"])


def balance_missing(rows, data, s):
    for r in _latest_rows(rows):
        if (r["revenue"] is not None or r["earnings"] is not None) and all(
                r[k] is None for k in ("assets", "liabilities", "equity")):
            yield hit(f"{r['symbol']} {r['period']}: latest quarter has income data but no balance sheet",
                      symbol=r["symbol"], period=r["period"])


def _deposits(r):
    parts = [v for v in (r["ca"], r["sa"], r["td"]) if v is not None]
    return sum(parts) if parts else None


def _ebt_options(r):
    # sources disagree on the sign of tax and minorities, so accept either
    if None in (r["earnings"], r["tax"]):
        return None
    bases = (r["earnings"] + r["tax"], r["earnings"] - r["tax"])
    if r["minorities"] is None:
        return bases
    return (*bases, *(b + sign * r["minorities"] for b in bases for sign in (1, -1)))


def _div(a, b):
    return a / b if b else None


def _same(field: str):
    return calc(lambda x: x, field)


FCF = ("fcf_identity", identity("FCF vs OCF - |capex|", _same("fcf"),
                                calc(lambda o, c: o - abs(c), "ocf", "capex"), skip_banks=True), FAIL, _tol(0.05, 5e8))
BALANCE = recent(("balance_identity", identity("assets vs liabilities + equity", _same("assets"),
                                               calc(lambda l, e: l + e, "liabilities", "equity"),
                                               skip_banks=True, skip=ISLAMIC), WARN, _tol(0.01, 1e8)))
def _financial(data, sub_sectors=None) -> set:
    return {p["symbol"] for p in data.get("financial", [])
            if sub_sectors is None or p.get("sub_sector_id") in sub_sectors}


def negative_revenue(rows, data, s):
    # holding and investment companies report revenue net of investment losses, so it can be below zero
    skip = _financial(data, INVESTMENT_SUB_SECTORS)
    for r in rows:
        if r["symbol"] not in skip and (r["revenue"] or 0) < 0:
            yield hit(f"{r['symbol']} {r['period']}: revenue {r['revenue']:,.0f}", symbol=r["symbol"],
                      period=r["period"])


def capex_scale(rows, data, s):
    # financials' OCF is mostly loan and deposit flows; elsewhere a tiny capex is only a units slip
    # when it is also far below the company's own capex in other periods
    skip = _financial(data)
    for sym, rs in group(rows).items():
        if sym in skip:
            continue
        for r in rs:
            if None in (r["ocf"], r["capex"]) or r["capex"] == 0 or abs(r["ocf"]) <= s["min_ocf"] \
                    or abs(r["capex"]) >= abs(r["ocf"]) / s["factor"]:
                continue
            others = [abs(o["capex"]) for o in rs if o is not r and o["capex"]]
            if others and median(others) >= abs(r["capex"]) * s["own_factor"]:
                yield hit(f"{sym} {r['period']}: |capex| {abs(r['capex']):,.0f} < |OCF| {abs(r['ocf']):,.0f} / "
                          f"{s['factor']:g} and {median(others) / abs(r['capex']):,.0f}x below its usual "
                          f"{median(others):,.0f}", symbol=sym, period=r["period"])


NEGATIVE_REVENUE = ("negative_revenue", negative_revenue, FAIL, {})
IDENTITIES = [
    ("net_cash_flow_identity", identity("net cash flow vs CFO + CFI + CFF", _same("ncf"),
                                        calc(lambda o, i, f: o + i + f, "ocf", "cfi", "cff")), WARN, _tol(0.05, 1e9)),
    ("ebt_identity", identity("EBT vs earnings + tax (+ minorities)", _same("ebt"), _ebt_options),
     WARN, _tol(0.05, 1e9)),
    ("net_loan_identity", identity("net loan vs gross loan - |allowance|", _same("net_loan"),
                                   calc(lambda g, a: g - abs(a), "gross_loan", "allowance")), WARN, _tol(0.02, 1e9)),
    ("deposit_identity", identity("total deposit vs current + savings + time", _same("deposit"), _deposits),
     WARN, _tol(0.03, 1e9)),
]
NCF_MISSING = ("net_cash_flow_missing",
               row_rule(lambda r, s: r["ncf"] is None and None not in (r["ocf"], r["cfi"], r["cff"]),
                        lambda r, s: "net cash flow missing while CFO, CFI and CFF are set"), INFO, {})
def revenue_above_earnings(rows, data, s):
    skip = {p["symbol"] for p in data.get("non_operating", [])}
    for r in rows:
        # revenue at or below zero is negative_revenue's finding
        if r["symbol"] not in skip and None not in (r["revenue"], r["earnings"]) and 0 < r["revenue"] <= r["earnings"]:
            yield hit(f"{r['symbol']} {r['period']}: revenue {r['revenue']:,.0f} <= earnings {r['earnings']:,.0f}",
                      symbol=r["symbol"], period=r["period"])


REVENUE_ABOVE_EARNINGS = recent(("revenue_above_earnings", revenue_above_earnings, WARN, {}))
RATIOS = [
    # Wholesale-funded and digital banks run well above 1.3 (AMAR 2.36, BMAS 2.15)
    ratio_spec("ldr", "LDR", calc(_div, "gross_loan", "deposit"), 0.3, 2.5),
    ratio_spec("casa", "CASA", calc(lambda c, s_, t: _div(c + s_, c + s_ + t), "ca", "sa", "td"), 0.0, 1.0),
    ratio_spec("car", "CAR", lambda r: _div(r.get("capital"), r.get("rwa")) if r.get("capital") is not None else None,
               0.1, 10.0),
    ratio_spec("nim_proxy", "NIM proxy", calc(_div, "nii", "assets"), -0.02, 0.25),
    ratio_spec("cost_to_income", "cost to income",
               lambda r: _div(r["opex"], (r["nii"] or 0) + (r["non_ii"] or 0)) if r["opex"] is not None else None,
               0.0, 3.0),
    ratio_spec("coverage", "coverage", calc(lambda a, g: _div(abs(a), g), "allowance", "gross_loan"), 0.0, 0.5),
]
SIGN_SCALE = [
    ("capex_scale", capex_scale, FAIL, {"min_ocf": Setting(1e11, 0.0, 1e15), "factor": Setting(1000.0, 10.0, 1e6),
                                        "own_factor": Setting(200.0, 10.0, 1e6)}),
    NEGATIVE_REVENUE,
    ("negative_debt", row_rule(lambda r, s: (r["debt"] or 0) < 0, lambda r, s: f"total debt {r['debt']:,.0f}"),
     FAIL, {}),
    ("negative_capex", row_rule(lambda r, s: (r["capex"] or 0) < 0, lambda r, s: f"capex stored as {r['capex']:,.0f}"),
     WARN, {}),
    ("scale_jump", scale_jump, FAIL, {"ratio": Setting(300.0, 10.0, 1e6)}),
]


def core_specs(change: tuple) -> list:
    return [FCF, BALANCE, REVENUE_ABOVE_EARNINGS, *map(recent, [*IDENTITIES, NCF_MISSING, *RATIOS]),
            recent(("extreme_change", change[0], WARN, change[1]), change[2]), *SIGN_SCALE]


RAW = {"yahoo": YAHOO_ANNUAL, "sheets": SHEETS_ANNUAL, "manual": MANUAL_ANNUAL}
CROSS_FIELDS = ("ocf", "capex", "fcf", "revenue")


def cross_source(mode: str):
    def find(data, ctx, s):
        by: dict = {}
        for name, source in RAW.items():
            for r in rows_of(source, data, ctx, name):
                by.setdefault((r["symbol"], r["period"]), {})[name] = r
        for (sym, period), rows in by.items():
            if rows.get("sheets", {}).get("currency") not in (None, "IDR"):
                continue
            for f in CROSS_FIELDS:
                vals = {n: abs(r[f]) if f == "capex" else r[f] for n, r in rows.items() if r[f]}
                names = sorted(vals)
                for i, a in enumerate(names):
                    for b in names[i + 1:]:
                        x, y = vals[a], vals[b]
                        q = max(abs(x / y), abs(y / x))
                        if s["currency_min"] <= q <= s["currency_max"]:
                            continue
                        scale = s["scale_min"] <= q <= s["scale_max"]
                        if (mode == "scale" and scale) or (mode == "disagree" and not scale
                                                           and rel_diff(x, y) > s["rel_tol"]
                                                           and abs(x - y) > s["abs_tol"]):
                            yield hit(f"{sym} {period}: {f} {a} {x:,.0f} vs {b} {y:,.0f} ({q:,.3g}x)",
                                      symbol=sym, period=period, field=f"{f}:{a}/{b}")
    return find


def rows_of(source: tuple, data: dict, ctx, key: str = "rows") -> list:
    load, to_rows = source
    return ctx.once(("canon", load), lambda: to_rows(data[key]))


def _bind(find, source):
    return lambda data, ctx, s: find(rows_of(source, data, ctx), data, s)


def yahoo_fcf_shown(data, ctx, s):
    # the site takes FCF from manual input or sheets first, so a Yahoo row behind them is never shown
    covered = {(r["symbol"], r["period"]) for n in ("sheets", "manual")
               for r in rows_of(RAW[n], data, ctx, n) if r["fcf"] is not None}
    rows = [r for r in rows_of(YAHOO_ANNUAL, data, ctx, "yahoo") if (r["symbol"], r["period"]) not in covered]
    return FCF[1](rows, data, s)


def build(source: tuple, specs: list, prefix: str = "") -> tuple:
    loads = {"rows": source[0], "banks": BANKS, "non_operating": NON_OPERATING, "financial": FINANCIAL}
    return tuple(Rule(f"{prefix}{name}", loads, _bind(find, source), sev, settings)
                 for name, find, sev, settings in specs)


CROSS_SETTINGS = {"rel_tol": Setting(0.10, 0.0, 1.0), "abs_tol": Setting(5e8, 0.0, 1e13),
                  "scale_min": Setting(300.0, 10.0, 1e6), "scale_max": Setting(3000.0, 10.0, 1e7),
                  "currency_min": Setting(5000.0, 100.0, 1e6), "currency_max": Setting(30000.0, 100.0, 1e7)}
RAW_LOADS = {n: src[0] for n, src in RAW.items()}
RAW_TABLES = tuple(spec.table for spec in RAW_LOADS.values())

ANNUAL_RULES = build(COMBINE_ANNUAL, core_specs(extreme_change(75.0, 2.0, 2, years=3)))
QUARTERLY_RULES = build(COMBINE_QUARTER, core_specs(extreme_change(100.0, 2.5, 4)) + [
    ("empty_latest", empty_latest, FAIL, {}), ("balance_missing", balance_missing, FAIL, {})])
SOURCE_RULES = (
    Rule("yahoo:fcf_identity", {**RAW_LOADS, "banks": BANKS}, yahoo_fcf_shown, WARN, FCF[3]),
    *build(YAHOO_ANNUAL, [BALANCE], "yahoo:"),
    *build(SHEETS_ANNUAL, [FCF, BALANCE], "sheets:"),
    *build(MANUAL_ANNUAL, [FCF, BALANCE], "manual:"),
    Rule("cross_source_scale", RAW_LOADS, cross_source("scale"), FAIL, CROSS_SETTINGS, RAW_TABLES),
    Rule("cross_source_disagree", RAW_LOADS, cross_source("disagree"), INFO,
         {**CROSS_SETTINGS, "rel_tol": Setting(0.5, 0.0, 1.0)}, RAW_TABLES),
)
WEBSITE_RULES = build(WEBSITE_SOURCE, [FCF, BALANCE, NEGATIVE_REVENUE])

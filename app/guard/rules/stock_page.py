from __future__ import annotations

import math
from datetime import timedelta

from ...core.severity import FAIL, INFO, WARN
from ..core import Load, Rule, Setting
from .common import day, group, hit, latest_by, num, rel_diff, tol
from .completeness import DIVIDENDS, MARKET_CAPS, market_caps

REPORT = Load("idx_company_report", "symbol,latest_close_date,last_close_price,market_cap,dividend_ttm,yield_ttm,"
                                    "historical_valuation")
METRICS = Load("idx_calc_metrics_quarterly", "symbol,financials_latest_date,earnings_ttm,revenue_ttm,"
                                             "yoy_quarter_earnings_growth,yoy_quarter_revenue_growth,der_mrq,dar_mrq")
QUARTERS = Load("idx_combine_financials_quarterly", "symbol,date,earnings")
DAILY = Load("idx_daily_data", "symbol,date", "date", days=10, scoped=False)
PEERS = Load("peers_data", "symbol,peers_data")
SGX_REPORT = Load("sgx_company_report", "symbol,last_close_price")
SGX_DAILY = Load("sgx_daily_data", "symbol,date,close", "date", days=10, scoped=False)
BAD = {"Infinity", "-Infinity", "NaN"}


def _behind(rows, src: dict, col: str, label: str):
    for r in rows:
        have, want = r.get(col), src.get(r["symbol"])
        if want and (have is None or str(have)[:10] < str(want)[:10]):
            yield hit(f"{r['symbol']}: {label} at {have}, source at {want}", symbol=r["symbol"])


def quarterly_behind(data, ctx, s):
    yield from _behind(data["metrics"], latest_by(data["quarters"]), "financials_latest_date",
                       "idx_calc_metrics_quarterly.financials_latest_date")


def report_close_behind(data, ctx, s):
    yield from _behind(data["report"], latest_by(data["daily"]), "latest_close_date",
                       "idx_company_report.latest_close_date")


def report_market_cap_missing(data, ctx, s):
    caps = market_caps(data["caps"])
    gone = sorted((r["symbol"] for r in data["report"] if num(r["market_cap"]) is None and r["symbol"] in caps),
                  key=lambda x: -caps[x])
    if gone:
        yield hit(f"idx_company_report.market_cap is NULL for {len(gone)} stocks that have one in idx_daily_data, "
                  f"largest first: {', '.join(gone[:10])}", field="idx_company_report.market_cap")


def peers_mcap(data, ctx, s):
    report = {r["symbol"]: num(r["market_cap"]) for r in data["report"]}
    for r in data["peers"]:
        own = [c for c in ((r.get("peers_data") or {}).get("companies") or [])
               if isinstance(c, dict) and c.get("symbol") == r["symbol"]]
        latest = max(own, key=lambda c: c.get("year") or 0, default={})
        a, b = num(latest.get("market_cap")), report.get(r["symbol"])
        if a and b and rel_diff(a, b) > s["rel_tol"]:
            yield hit(f"{r['symbol']}: peers_data market cap {a:,.0f} vs report {b:,.0f}", symbol=r["symbol"])


def sgx_report_close(data, ctx, s):
    last = {}
    for r in sorted(data["daily"], key=lambda r: str(r["date"])):
        if (c := num(r["close"])) is not None:
            last[r["symbol"]] = c
    for r in data["report"]:
        a, b = num(r["last_close_price"]), last.get(r["symbol"])
        if a and b and rel_diff(a, b) > s["rel_tol"]:
            yield hit(f"{r['symbol']}: sgx_company_report last close {a:g} vs sgx_daily_data {b:g}",
                      symbol=r["symbol"])


def _recent_quarters(data, ctx, n: int) -> dict:
    def make():
        out = {}
        for sym, rs in group(data["quarters"]).items():
            out[sym] = sorted(((d, r) for r in rs if (d := day(r["date"]))), key=lambda x: x[0], reverse=True)
        return out
    return {sym: rs[:n] for sym, rs in ctx.once(("recent_quarters", QUARTERS), make).items()}


def ttm_window(data, ctx, s):
    q = _recent_quarters(data, ctx, 4)
    for r in data["metrics"]:
        if num(r.get("earnings_ttm")) is None:
            continue
        rs = q.get(r["symbol"], [])
        filled = sum(num(x["earnings"]) is not None for _, x in rs)
        span = (rs[0][0] - rs[-1][0]).days if rs else 0
        if filled < 4 or span > s["max_span_days"]:
            yield hit(f"{r['symbol']}: earnings_ttm from {filled} quarters spanning {span} days", symbol=r["symbol"])


def yoy_gap(data, ctx, s):
    q = _recent_quarters(data, ctx, 5)
    for r in data["metrics"]:
        if num(r.get("yoy_quarter_earnings_growth")) is None:
            continue
        rs = q.get(r["symbol"], [])
        gap = (rs[0][0] - rs[-1][0]).days if len(rs) == 5 else None
        if gap is None or gap > s["max_gap_days"]:
            yield hit(f"{r['symbol']}: YoY growth compares quarters {gap} days apart", symbol=r["symbol"])


def valuation_rule(test, label: str):
    def find(data, ctx, s):
        for r in data["report"]:
            years = sorted(str(v.get("year")) for v in r.get("historical_valuation") or []
                           if isinstance(v, dict) and test(v))
            if years:
                yield hit(f"{r['symbol']}: {label} in {', '.join(years)}", symbol=r["symbol"])
    return find


def _peg_on_negative_pe(v) -> bool:
    pe = num(v.get("pe"))
    return v.get("peg") is not None and pe is not None and pe <= 0


def _bad(v) -> bool:
    if isinstance(v, float):
        return not math.isfinite(v)
    if isinstance(v, str):
        return v in BAD
    if isinstance(v, dict):
        return any(map(_bad, v.values()))
    if isinstance(v, list):
        return any(map(_bad, v))
    return False


def non_finite(data, ctx, s):
    for key, rs in data.items():
        for r in rs:
            cols = sorted(k for k, v in r.items() if _bad(v))
            if cols:
                yield hit(f"{r['symbol']}: Infinity or NaN in {cols}", symbol=r["symbol"], field=key)


def exact_zero(data, ctx, s):
    for r in data["metrics"]:
        cols = [c for c in ("der_mrq", "dar_mrq") if r.get(c) == 0]
        if cols:
            yield hit(f"{r['symbol']}: exact zero in {cols} (none, or not reported?)", symbol=r["symbol"])


def dividend_ttm_sum(data, ctx, s):
    divs = group(data["dividends"])
    for r in data["report"]:
        ref = day(r.get("latest_close_date"))
        if ref is None:
            continue
        total = sum(num(d["dividend"]) or 0.0 for d in divs.get(r["symbol"], ())
                    if (when := day(d["date"])) and ref - timedelta(days=365) < when <= ref)
        stored = num(r.get("dividend_ttm"))
        if (stored or 0.0) == 0.0 and total == 0.0:
            continue
        if stored is None or abs(stored - total) > tol(total, s["rel_tol"], 1e-6):
            yield hit(f"{r['symbol']}: dividend_ttm {stored} vs 365-day sum {total:g}", symbol=r["symbol"])


def yield_ttm_basis(data, ctx, s):
    for r in data["report"]:
        y, d, p = num(r.get("yield_ttm")), num(r.get("dividend_ttm")), num(r.get("last_close_price"))
        if None in (y, d) or not p:
            continue
        if abs(y - d / p) > tol(d / p, s["rel_tol"], 1e-6):
            yield hit(f"{r['symbol']}: yield_ttm {y:.4f} vs dividend_ttm / close {d / p:.4f}", symbol=r["symbol"])


def rel(v: float) -> dict:
    return {"rel_tol": Setting(v, 0.0, 1.0)}


RULES = (
    Rule("quarterly_behind", {"metrics": METRICS, "quarters": QUARTERS}, quarterly_behind, FAIL),
    Rule("report_close_behind", {"report": REPORT, "daily": DAILY}, report_close_behind, FAIL),
    Rule("report_market_cap_missing", {"report": REPORT, "caps": MARKET_CAPS}, report_market_cap_missing, WARN),
    Rule("peers_market_cap", {"report": REPORT, "peers": PEERS}, peers_mcap, WARN, rel(0.10)),
    Rule("sgx_report_close", {"report": SGX_REPORT, "daily": SGX_DAILY}, sgx_report_close, WARN, rel(0.005)),
    Rule("ttm_window", {"metrics": METRICS, "quarters": QUARTERS}, ttm_window, WARN,
         {"max_span_days": Setting(280, 200, 400)}),
    Rule("yoy_gap", {"metrics": METRICS, "quarters": QUARTERS}, yoy_gap, WARN,
         {"max_gap_days": Setting(400, 300, 500)}),
    Rule("ev_ebitda_zero", {"report": REPORT},
         valuation_rule(lambda v: v.get("enterprise_to_ebitda") == 0, "EV/EBITDA stored as 0 instead of NULL"), WARN),
    Rule("non_finite", {"report": REPORT, "metrics": METRICS}, non_finite, FAIL),
    Rule("exact_zero", {"metrics": METRICS}, exact_zero, INFO),
    Rule("dividend_ttm_sum", {"report": REPORT, "dividends": DIVIDENDS}, dividend_ttm_sum, FAIL, rel(0.005)),
    Rule("yield_ttm_basis", {"report": REPORT}, yield_ttm_basis, FAIL, rel(0.02)),
    Rule("peg_on_negative_pe", {"report": REPORT}, valuation_rule(_peg_on_negative_pe, "PEG on a negative P/E"),
         WARN),
    Rule("negative_peer_median", {"report": REPORT},
         valuation_rule(lambda v: any((num(v.get(k)) or 0) < 0 for k in ("pe_peer_avg", "pb_peer_avg")),
                        "negative peer P/E or P/B average"), FAIL),
)

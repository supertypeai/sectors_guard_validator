from __future__ import annotations

from datetime import timedelta
from statistics import median

from ...core.severity import FAIL, INFO, WARN
from ..core import Load, Rule, Setting
from .common import day, group, hit, latest_by, num, rel_diff, tol
from .stock_page import non_finite

REPORT = Load("sgx_company_report", "symbol,close,market_cap,last_close_price,beta,beta_r2,beta_as_of,dividend_ttm,"
                                    "forward_dividend,forward_dividend_yield,historical_dividends,pe,pb,ps,pcf,"
                                    "dividend_yield_5y_avg,payout_ratio,gross_margin,operating_margin,"
                                    "net_profit_margin,quick_ratio,current_ratio,debt_to_equity")
DAILY = Load("sgx_daily_data", "symbol,date,close,volume,market_cap", "date", days=90, scoped=False)
PRICES = Load("sgx_daily_data", "symbol,date,close,volume,market_cap", "date", days=45, scoped=False)
BETA = Load("sgx_beta", "symbol,beta_adj")
DIVIDENDS = Load("sgx_dividend", "symbol,date,dividend", "date", days=800, scoped=False)
YAHOO = Load("sgx_companies", "symbol,historical_dividends")
UPCOMING = Load("sgx_upcoming_dividend", "reference,symbol,ex_date,payment_date,dividend_amount", empty_ok=True)


def _report_date(r) -> str | None:
    return max(r.get("close") or {}, default=None)


def refresh_date(report):
    return max((d for r in report if (d := day(r.get("beta_as_of")))), default=None)


def _spread(items: list, s: dict, summary: str):
    if len(items) > s["max_symbols"]:
        yield hit(f"sgx_company_report: {summary} for {len(items)} symbols (e.g. {items[0][1]})", field="sgx_company_report")
        return
    for sym, msg in items:
        yield hit(msg, symbol=sym)


def report_close_behind(data, ctx, s):
    latest = latest_by(data["daily"])
    behind = [(r["symbol"], f"{r['symbol']}: sgx_company_report close at {have}, sgx_daily_data at {want}")
              for r in data["report"]
              if (have := _report_date(r)) and (want := latest.get(r["symbol"])) and have[:10] < str(want)[:10]]
    yield from _spread(behind, s, "the report refreshed before the price load landed")


def market_cap_source(data, ctx, s):
    by, off = group(data["daily"]), []
    for r in data["report"]:
        have, asof = num(r.get("market_cap")), _report_date(r)
        if have is None or asof is None:
            continue
        rows = [x for x in by.get(r["symbol"], ()) if str(x["date"]) <= asof and (num(x["volume"]) or 0) > 0
                and num(x["market_cap"]) is not None]
        if rows and rel_diff(have, want := num(max(rows, key=lambda x: str(x["date"]))["market_cap"])) > s["rel_tol"]:
            off.append((r["symbol"], f"{r['symbol']}: report market cap {have:,.0f} vs sgx_daily_data {want:,.0f} on "
                                     f"the last traded day up to {asof}"))
    yield from _spread(off, s, "market cap does not match sgx_daily_data on the report's close date")


def beta_source(data, ctx, s):
    src = {b["symbol"]: num(b["beta_adj"]) for b in data["beta"]}
    for r in data["report"]:
        have, want = num(r.get("beta")), src.get(r["symbol"])
        if (have is None) != (want is None) or (have is not None and abs(have - want) > 1e-9):
            yield hit(f"{r['symbol']}: report beta {have} vs sgx_beta.beta_adj {want}", symbol=r["symbol"])


def beta_stale(data, ctx, s):
    ref = refresh_date(data["report"])
    if ref is None or (ctx.today - ref).days > s["max_age_days"]:
        yield hit(f"sgx_company_report.beta_as_of is {ref}, more than {s['max_age_days']} days old: sgx_beta or the "
                  f"report refresh stopped", field="sgx_company_report")


def beta_range(data, ctx, s):
    for r in data["report"]:
        b = num(r.get("beta"))
        if b is not None and not s["min"] <= b <= s["max"]:
            yield hit(f"{r['symbol']}: beta {b:.2f} outside [{s['min']}, {s['max']}]", symbol=r["symbol"])


def beta_low_r2(data, ctx, s):
    for r in data["report"]:
        b, r2 = num(r.get("beta")), num(r.get("beta_r2"))
        if b is not None and (r2 is None or r2 < s["min_r2"]):
            yield hit(f"{r['symbol']}: beta {b:.2f} published with r2 {r2} (STI explains almost none of the moves)",
                      symbol=r["symbol"])


def forward_yield_zero(data, ctx, s):
    for r in data["report"]:
        if r.get("forward_dividend") is None and r.get("forward_dividend_yield") == 0:
            yield hit(f"{r['symbol']}: forward_dividend_yield 0 with no forward_dividend (0 instead of NULL)",
                      symbol=r["symbol"])


def implied_shares_shift(data, ctx, s):
    for sym, rs in group(data["prices"]).items():
        shares = [(str(r["date"]), m / c) for r in sorted(rs, key=lambda r: str(r["date"]))
                  if (num(r["volume"]) or 0) > 0 and (c := num(r["close"])) and c >= s["min_close"]
                  and (m := num(r["market_cap"]))]
        if len(shares) < 10:
            continue
        base, now = median(v for _, v in shares[:-3]), median(v for _, v in shares[-3:])
        if not 1 / s["max_ratio"] <= now / base <= s["max_ratio"]:
            yield hit(f"{sym}: market_cap / close moved {now / base:.2f}x to {shares[-1][0]} (currency or scale "
                      f"mix-up between close and market cap?)", symbol=sym, date=shares[-1][0])


def _payments(hd):
    years = hd.values() if isinstance(hd, dict) else hd or []
    for y in years:
        for b in (y.get("breakdown") or []) if isinstance(y, dict) else []:
            if isinstance(b, dict) and (d := day(b.get("date"))):
                yield d, b


def dividend_ttm_sum(data, ctx, s):
    ref = refresh_date(data["report"])
    if ref is None:
        return
    divs = group(data["dividends"])
    for r in data["report"]:
        total = sum(num(d["dividend"]) or 0.0 for d in divs.get(r["symbol"], ())
                    if (when := day(d["date"])) and ref - timedelta(days=365) < when <= ref)
        stored = num(r.get("dividend_ttm"))
        if total and (stored is None or stored < total - tol(total, s["rel_tol"], 1e-6)):
            yield hit(f"{r['symbol']}: dividend_ttm {stored} below the {total:g} in sgx_dividend for the 365 days to "
                      f"{ref}", symbol=r["symbol"])


def official_missing(data, ctx, s):
    official = {sym: [d for x in rs if (d := day(x["date"]))] for sym, rs in group(data["dividends"]).items()}
    since = ctx.today - timedelta(days=s["days"])
    for r in data["yahoo"]:
        have = official.get(r["symbol"], [])
        missing = sorted({d for d, b in _payments(r.get("historical_dividends")) if since < d <= ctx.today
                          and num(b.get("total")) and not any(abs((d - o).days) <= 7 for o in have)})
        if missing:
            last = max(have, default=None)
            yield hit(f"{r['symbol']}: Yahoo has dividends on {', '.join(map(str, missing))} that sgx_dividend lacks "
                      f"(latest official {last or 'none in 2 years'})", symbol=r["symbol"])


def payment_yield_high(data, ctx, s):
    for r in data["report"]:
        high = [f"{d} ({y:.0%})" for d, b in sorted(_payments(r.get("historical_dividends")), key=lambda p: p[0])
                if (y := num(b.get("yield"))) is not None and y > s["max_yield"]]
        if high:
            yield hit(f"{r['symbol']}: single payments above {s['max_yield']:.0%} of the close: {', '.join(high)}",
                      symbol=r["symbol"])


def yield_high(data, ctx, s):
    for r in data["report"]:
        d, p, f = num(r.get("dividend_ttm")), num(r.get("last_close_price")), num(r.get("forward_dividend_yield"))
        parts = [f"{k} {v:.0%}" for k, v in (("TTM yield", d / p if d is not None and p else None),
                                             ("forward yield", f)) if v is not None and v > s["max_yield"]]
        if parts:
            yield hit(f"{r['symbol']}: {', '.join(parts)} above {s['max_yield']:.0%}", symbol=r["symbol"])


def upcoming_stale(data, ctx, s):
    cutoff = ctx.today - timedelta(days=s["grace_days"])
    for r in data["upcoming"]:
        if (ex := day(r.get("ex_date"))) and ex < cutoff:
            yield hit(f"{r['symbol']}: upcoming dividend with ex-date {ex} (paid {r.get('payment_date')}) is still "
                      f"listed", symbol=r["symbol"], date=ex.isoformat())


def upcoming_duplicate(data, ctx, s):
    by = {}
    for r in data["upcoming"]:
        by.setdefault((r["symbol"], r.get("ex_date")), []).append(r["reference"])
    for (sym, ex), refs in by.items():
        if len(refs) > 1:
            yield hit(f"{sym}: {len(refs)} upcoming dividend rows for ex-date {ex} ({', '.join(refs)})",
                      symbol=sym, date=ex)


def age(column: str, label: str):
    def find(data, ctx, s):
        last = max((d for r in data["rows"] if (d := day(r[column]))), default=None)
        if last is None or (ctx.today - last).days > s["max_age_days"]:
            yield hit(f"{label}: latest {column} is {last or 'outside the window'}, more than "
                      f"{s['max_age_days']} days ago", field=label)
    return find


def _age_rule(label: str, table: str, column: str, max_age: int, severity: str, filters: tuple = ()) -> Rule:
    window = max(30, 3 * max_age)
    rows = Load(table, column, column, days=window, scoped=False, filters=filters, empty_ok=True)
    return Rule(f"age:{label}", {"rows": rows}, age(column, label), severity,
                {"max_age_days": Setting(max_age, 1, window)})


def rel(v: float) -> dict:
    return {"rel_tol": Setting(v, 0.0, 1.0)}


PRICE_RULES = (
    Rule("implied_shares_shift", {"prices": PRICES}, implied_shares_shift, WARN,
         {"max_ratio": Setting(1.3, 1.05, 10.0), "min_close": Setting(0.05, 0.0, 10.0)}),
)
REPORT_RULES = (
    Rule("report_close_behind", {"report": REPORT, "daily": DAILY}, report_close_behind, FAIL,
         {"max_symbols": Setting(20, 0, 1000)}),
    Rule("market_cap_source", {"report": REPORT, "daily": DAILY}, market_cap_source, WARN,
         {**rel(0.02), "max_symbols": Setting(20, 0, 1000)}),
    Rule("beta_source", {"report": REPORT, "beta": BETA}, beta_source, FAIL),
    Rule("beta_stale", {"report": REPORT}, beta_stale, FAIL, {"max_age_days": Setting(1, 0, 30)}),
    Rule("beta_range", {"report": REPORT}, beta_range, WARN, {"min": Setting(-1.0, -10.0, 0.0),
                                                             "max": Setting(3.0, 1.0, 10.0)}),
    Rule("beta_low_r2", {"report": REPORT}, beta_low_r2, INFO, {"min_r2": Setting(0.02, 0.0, 1.0)}),
    Rule("non_finite", {"report": REPORT}, non_finite, FAIL),
    Rule("forward_yield_zero", {"report": REPORT}, forward_yield_zero, INFO),
)
DIVIDEND_RULES = (
    Rule("dividend_ttm_sum", {"report": REPORT, "dividends": DIVIDENDS}, dividend_ttm_sum, FAIL, rel(0.005)),
    Rule("official_missing", {"yahoo": YAHOO, "dividends": DIVIDENDS}, official_missing, WARN,
         {"days": Setting(365, 30, 730)}),
    Rule("payment_yield_high", {"report": REPORT}, payment_yield_high, WARN, {"max_yield": Setting(0.5, 0.05, 10.0)}),
    Rule("yield_high", {"report": REPORT}, yield_high, INFO, {"max_yield": Setting(0.3, 0.01, 10.0)}),
    Rule("upcoming_stale", {"upcoming": UPCOMING}, upcoming_stale, WARN, {"grace_days": Setting(3, 0, 60)}),
    Rule("upcoming_duplicate", {"upcoming": UPCOMING}, upcoming_duplicate, WARN),
)
LOAD_RULES = (
    _age_rule("index_daily_data:STI", "index_daily_data", "date", 5, FAIL, (("eq", "index_code", "STI"),)),
    _age_rule("sgx_short_sell", "sgx_short_sell", "date", 5, FAIL),
    _age_rule("sgx_filings", "sgx_filings", "timestamp", 5, FAIL),
    _age_rule("sgx_news", "sgx_news", "timestamp", 2, FAIL),
    _age_rule("sgx_dividend", "sgx_dividend", "updated_on", 8, WARN),
    _age_rule("sgx_upcoming_dividend", "sgx_upcoming_dividend", "updated_on", 4, WARN),
    _age_rule("sgx_financials_annual", "sgx_financials_annual", "updated_on", 35, FAIL),
    _age_rule("sgx_institutional_flow", "sgx_institutional_flow", "date", 21, WARN),
)

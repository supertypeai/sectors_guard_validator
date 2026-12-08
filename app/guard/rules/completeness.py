from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta

from ...core.severity import FAIL, INFO, WARN
from ..core import Load, Rule, Setting
from .common import day, group, hit, num
from .market import SUSPENSIONS

DIVIDENDS = Load("idx_dividend", "symbol,date,dividend,dividend_original,yield")
YTD_CLOSES = Load("idx_daily_data", "symbol,date,close", "date", since_year_start=True)
REPORT = Load("idx_company_report", "symbol,listing_date")
# The newest idx_daily_data row has no market_cap until a day later (BBCA, BBRI), so rank on the latest filled one
CAPS = Load("idx_daily_data", "symbol,date,market_cap", "date", days=10, scoped=False)
QUARTERS = Load("idx_combine_financials_quarterly", "symbol,date")
MONTHLY = (("idx_one_percent_ownership", 1), ("idx_shareholders_composition", 1), ("idx_institution_transactions", 1))


def _dated(rows):
    return [(r, d) for r in rows if (d := day(r["date"]))]


def yearly_yield(data, ctx) -> dict:
    def make():
        closes = defaultdict(list)
        for r in data["closes"]:
            if (c := num(r["close"])) is not None:
                closes[r["symbol"]].append(c)
        out, this = {}, ctx.today.year
        for sym, rs in group(data["dividends"]).items():
            y_sum, d_sum = defaultdict(float), defaultdict(float)
            for r, d in _dated(rs):
                y_sum[d.year] += num(r["yield"]) or 0.0
                d_sum[d.year] += num(r["dividend"]) or 0.0
            if this in d_sum and closes.get(sym) and (avg := sum(closes[sym]) / len(closes[sym])):
                y_sum[this] = d_sum[this] / avg
            out[sym] = dict(sorted(y_sum.items()))
        return out
    return ctx.once(("yearly_yield", DIVIDENDS, YTD_CLOSES), make)


def yield_high(data, ctx, s):
    for sym, series in yearly_yield(data, ctx).items():
        for y, v in series.items():
            if v >= s["max_avg_yield"]:
                yield hit(f"{sym} {y}: yearly yield {v:.2%} >= {s['max_avg_yield']:.0%}", symbol=sym, year=y)


def yield_change(data, ctx, s):
    for sym, series in yearly_yield(data, ctx).items():
        years = list(series)
        for a, b in zip(years, years[1:]):
            if abs(series[b] - series[a]) >= s["max_yield_change"]:
                yield hit(f"{sym} {b}: yearly yield moved {series[b] - series[a]:+.2%} from {a}", symbol=sym, year=b)


def original_min(data, ctx, s):
    for r in data["dividends"]:
        v = num(r["dividend_original"])
        if v is not None and v < 1:
            yield hit(f"{r['symbol']} {r['date']}: dividend_original {v:g} < 1 rupiah", symbol=r["symbol"],
                      date=r["date"])


def prior_year_yield_null(data, ctx, s):
    y = ctx.today.year - 1
    if ctx.today < date(ctx.today.year, 1, 1) + timedelta(days=s["grace_days"]):
        return
    for r, d in _dated(data["dividends"]):
        if d.year == y and r["yield"] is None:
            yield hit(f"{r['symbol']} {r['date']}: {y} yield still null", symbol=r["symbol"], date=r["date"])


def regular_payer_missing(data, ctx, s):
    y = ctx.today.year
    for sym, rs in group(data["dividends"]).items():
        years = defaultdict(list)
        for _, d in _dated(rs):
            years[d.year].append(d)
        if y in years or not all(y - k in years for k in range(1, s["years"] + 1)):
            continue
        first = min(years[y - 1])
        due = date(y, first.month, min(first.day, 28)) + timedelta(days=s["grace_days"])
        if ctx.today > due:
            yield hit(f"{sym}: paid every year {y - s['years']}-{y - 1} (first {first}) but nothing in {y} by {due}",
                      symbol=sym, year=y)


def period_end(d: date, months: int) -> date:
    m = ((d.month - 1) // months + 1) * months
    return date(d.year + (m == 12), m % 12 + 1, 1) - timedelta(days=1)


def expected_period(today: date, due_day: int, months: int) -> date:
    anchor = today.replace(day=1) - timedelta(days=1)
    if today.day < due_day:
        anchor = anchor.replace(day=1) - timedelta(days=1)
    while anchor.month % months:
        anchor = anchor.replace(day=1) - timedelta(days=1)
    return anchor


def _periods(data, ctx, s, months: int) -> tuple[dict, date]:
    want = expected_period(ctx.today, s["due_day"], months)
    by = defaultdict(set)
    for r, d in _dated(data["rows"]):
        if (p := period_end(d, months)) <= want:
            by[p].add(r["symbol"])
    return by, want


def load_due(table: str, months: int):
    def find(data, ctx, s):
        by, want = _periods(data, ctx, s, months)
        if max(by, default=None) != want:
            yield hit(f"{table}: latest period {max(by, default=None)}, expected {want} by day {s['due_day']}",
                      field=table, period=want.isoformat())
    return find


def load_shrink(table: str, months: int):
    def find(data, ctx, s):
        by, _ = _periods(data, ctx, s, months)
        if len(by) < 2:
            return
        prev, cur = sorted(by)[-2:]
        if len(by[cur]) < s["min_ratio"] * len(by[prev]):
            yield hit(f"{table}: {len(by[cur])} symbols for {cur} vs {len(by[prev])} for {prev}",
                      field=table, period=cur.isoformat())
    return find


def market_caps(rows) -> dict:
    """Latest non-NULL market cap per symbol; the newest idx_daily_data row gets its cap a day later."""
    return {r["symbol"]: m for r in sorted(rows, key=lambda r: str(r["date"])) if (m := num(r["market_cap"]))}


def large_missing(table: str, months: int):
    def find(data, ctx, s):
        by, _ = _periods(data, ctx, s, months)
        if not by:
            return
        cur, caps = max(by), market_caps(data["caps"])
        for sym in sorted(caps, key=caps.get, reverse=True)[:s["top_n"]]:
            if sym not in by[cur]:
                yield hit(f"{sym}: top-{s['top_n']} stock has no {table} row for {cur}",
                          symbol=sym, period=cur.isoformat())
    return find


def _load_rules(table: str, months: int) -> list:
    rows, due = Load(table, "symbol,date", "date", days=130 * months, scoped=False), {"due_day": Setting(10, 1, 28)}
    out = [Rule(f"{table}:due", {"rows": rows}, load_due(table, months), FAIL, due),
           Rule(f"{table}:shrink", {"rows": rows}, load_shrink(table, months), FAIL,
                {**due, "min_ratio": Setting(0.9, 0.1, 1.0)})]
    if table == "idx_institution_transactions":
        out.append(Rule(f"{table}:large_missing", {"rows": rows, "caps": CAPS}, large_missing(table, months),
                        WARN, {**due, "top_n": Setting(50, 5, 500)}))
    return out


LOAD_RULES = tuple(r for table, months in MONTHLY for r in _load_rules(table, months))


def quarter_end_after(d: date) -> date:
    return period_end(period_end(d, 3) + timedelta(days=1), 3)


def stale_quarters(data, ctx, s):
    dates = defaultdict(list)
    for r, d in _dated(data["quarters"]):
        dates[r["symbol"]].append(d)
    recent = ctx.today - timedelta(days=365)
    suspended = {x["symbol"] for x in data["suspensions"] if (d := day(x["suspension_date"])) and d >= recent}
    for r in data["report"]:
        sym, listed = r["symbol"], day(r.get("listing_date"))
        if sym in suspended or (listed and (ctx.today - listed).days < s["new_listing_days"]):
            continue
        ds = dates.get(sym)
        if not ds:
            yield hit(f"{sym}: no quarterly financials", symbol=sym)
            continue
        last = max(ds)
        window = [d for d in ds if d >= ctx.today - timedelta(days=730)]
        if len(window) > 1 and all(d.month in (6, 12) for d in window):
            continue
        due = quarter_end_after(last)
        if (ctx.today - due).days > s["days"]:
            yield hit(f"{sym}: latest quarter {last}; {due} still missing after {s['days']} days",
                      symbol=sym, period=due.isoformat())


DIVIDEND_RULES = (
    Rule("yield_high", {"dividends": DIVIDENDS, "closes": YTD_CLOSES}, yield_high, INFO,
         {"max_avg_yield": Setting(0.3, 0.01, 5.0)}),
    Rule("yield_change", {"dividends": DIVIDENDS, "closes": YTD_CLOSES}, yield_change, INFO,
         {"max_yield_change": Setting(0.1, 0.01, 5.0)}),
    Rule("original_min", {"dividends": DIVIDENDS}, original_min, WARN),
    Rule("prior_year_yield_null", {"dividends": DIVIDENDS}, prior_year_yield_null, FAIL,
         {"grace_days": Setting(10, 0, 60)}),
    # Often a genuine no-dividend year, so a lead to check rather than a defect
    Rule("regular_payer_missing", {"dividends": DIVIDENDS}, regular_payer_missing, INFO,
         {"years": Setting(3, 2, 10), "grace_days": Setting(45, 0, 180)}),
)
CADENCE_RULES = (
    Rule("stale_quarters", {"quarters": QUARTERS, "report": REPORT, "suspensions": SUSPENSIONS}, stale_quarters,
         WARN, {"days": Setting(120, 30, 400), "new_listing_days": Setting(180, 0, 720)}),
)

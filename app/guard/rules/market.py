from __future__ import annotations

import math
from bisect import bisect_right
from datetime import timedelta

from ...core.calendar import TradingCalendar
from ...core.severity import FAIL, WARN
from ..core import Load, Rule, Setting
from .common import day, group, hit, num

IDX_DAILY = Load("idx_daily_data", "symbol,date,volume", "date", days=45, sweep_days=400)
SGX_DAILY = Load("sgx_daily_data", "symbol,date,close", "date", days=45, sweep_days=400)
# SGX stores close 0 on no-trade days by design, so only a negative close is wrong
SGX_NEGATIVE = Load("sgx_daily_data", "symbol,date,close", filters=(("lt", "close", 0),), empty_ok=True)
SUSPENSIONS = Load("idx_suspension", "symbol,suspension_date", empty_ok=True)
IDX_CLOSES = Load("idx_daily_data", "symbol,date,close", "date", days=45, sweep_days=400)
SPLITS = Load("sgx_stock_split", "symbol,date", empty_ok=True)
IDX_SPLITS = Load("idx_stock_split", "symbol,date", empty_ok=True)
SGX_LISTING = Load("sgx_companies", "symbol,is_active,is_suspended")
UNIVERSE = Load("idx_company_report", "symbol")
PROFILES = Load("idx_company_profile", "symbol,delisting_date")


def _delisted(data, latest) -> set:
    return {p["symbol"] for p in data.get("profiles", ()) if (d := day(p.get("delisting_date"))) and d <= latest}


def close_positive(data, ctx, s):
    for sym, rs in group(data["prices"]).items():
        dates = sorted(str(r["date"]) for r in rs)
        yield hit(f"{sym}: {len(dates)} negative closes between {dates[0]} and {dates[-1]}", symbol=sym)


def extreme_move(data, ctx, s):
    n, splits = s["lookback_rows"], group(data["splits"])
    for sym, rs in group(data["prices"]).items():
        rs = sorted((r for r in rs if (num(r["close"]) or 0) > 0), key=lambda r: str(r["date"]))
        i = 0
        while i + n < len(rs):
            prev, cur = rs[i], rs[i + n]
            a, b = num(prev["close"]), num(cur["close"])
            ratio = b / a
            if min(a, b) > s["tick_max"] and not s["down_ratio"] < ratio < s["up_ratio"]:
                jump = max(zip(rs[i:i + n], rs[i + 1:i + n + 1]),
                           key=lambda p: abs(math.log(num(p[1]["close"]) / num(p[0]["close"]))))[1]["date"]
                near = [x["date"] for x in splits.get(sym, ())
                        if x["date"] and abs((day(x["date"]) - day(jump)).days) <= 10]
                note = f"; corporate action on {near[0]} may be unadjusted" if near else ""
                yield hit(f"{sym}: close {a:g} on {prev['date']} -> {b:g} on {cur['date']} ({ratio - 1:+.0%}){note}",
                          symbol=sym, date=jump)
                i += n
                continue
            i += 1


def suspended(rows, last, end) -> bool:
    lo = last - timedelta(days=7) if last else None
    return any((d := day(x["suspension_date"])) and d <= end and (lo is None or d >= lo) for x in rows)


def _days(rows) -> list:
    return sorted({d for r in rows if (d := day(r["date"]))})


def _traded(rows) -> list:
    return _days(r for r in rows if (num(r.get("volume", 1)) or 0) > 0)


def _last_before(days: list, d):
    i = bisect_right(days, d)
    return days[i - 1] if i else None


def gaps(market: str):
    def find(data, ctx, s):
        all_days = _days(data["prices"])
        if not all_days:
            return
        cal, first, latest = TradingCalendar.for_market(market), all_days[0], all_days[-1]
        susp, by = group(data.get("suspensions", ())), group(data["prices"])
        inactive = {c["symbol"] for c in data.get("listing", ()) if not c["is_active"]}
        off = inactive | {c["symbol"] for c in data.get("listing", ()) if c["is_suspended"]} \
            | _delisted(data, latest)
        for sym in sorted(set(by) | {u["symbol"] for u in data.get("universe", ())}):
            if sym in inactive:
                continue
            dates, traded = _days(by.get(sym, ())), _traded(by.get(sym, ()))
            if not dates:
                if not suspended(susp.get(sym, ()), None, latest):
                    yield hit(f"{sym}: listed but no {market} prices since {first}", symbol=sym)
                continue
            spans = [(a, b, a.isoformat()) for a, b in zip(dates, dates[1:])]
            if dates[-1] < latest and sym not in off:
                spans.append((dates[-1], latest + timedelta(days=1), None))
            for a, b, period in spans:
                missing = cal.trading_days_between(a, b)
                if missing > s["max_gap_days"] and not suspended(susp.get(sym, ()), _last_before(traded, a), b):
                    yield hit(f"{sym}: no {market} prices for {missing} trading days after {a}",
                              symbol=sym, date=period)
    return find


def untraded(data, ctx, s):
    all_days = _days(data["prices"])
    if not all_days:
        return
    latest, susp, cal = all_days[-1], group(data["suspensions"]), TradingCalendar.for_market("IDX")
    gone = _delisted(data, latest)
    for sym, rs in group(data["prices"]).items():
        if sym in gone:
            continue
        last = (_traded(rs) or [None])[-1]
        if last and cal.trading_days_between(last, latest + timedelta(days=1)) <= s["max_trading_days"]:
            continue
        if suspended(susp.get(sym, ()), last, latest):
            continue
        yield hit(f"{sym}: no trade since {last or 'the start of the window'} (market at {latest}), "
                  f"not in idx_suspension", symbol=sym)


GAP = {"max_gap_days": Setting(5, 1, 60)}
SGX_RULES = (
    Rule("close_positive", {"prices": SGX_NEGATIVE}, close_positive, FAIL),
    Rule("extreme_move", {"prices": SGX_DAILY, "splits": SPLITS}, extreme_move, WARN,
         {"lookback_rows": Setting(5, 1, 20), "up_ratio": Setting(6.0, 1.5, 100.0),
          "down_ratio": Setting(0.17, 0.001, 0.9), "tick_max": Setting(0.005, 0.0, 1.0)}),
    Rule("price_gap", {"prices": SGX_DAILY, "listing": SGX_LISTING}, gaps("SGX"), FAIL, GAP),
)
IDX_RULES = (
    Rule("price_gap", {"prices": IDX_DAILY, "suspensions": SUSPENSIONS, "universe": UNIVERSE, "profiles": PROFILES},
         gaps("IDX"), FAIL, GAP),
    Rule("untraded_not_suspended", {"prices": IDX_DAILY, "suspensions": SUSPENSIONS, "profiles": PROFILES}, untraded, WARN,
         {"max_trading_days": Setting(5, 1, 60)}),
    # IDX caps a day's move at 35%, so a bigger one-day jump is an unadjusted split, bonus or rights issue
    Rule("extreme_move", {"prices": IDX_CLOSES, "splits": IDX_SPLITS}, extreme_move, WARN,
         {"lookback_rows": Setting(1, 1, 20), "up_ratio": Setting(1.6, 1.1, 100.0),
          "down_ratio": Setting(0.6, 0.001, 0.95), "tick_max": Setting(0.0, 0.0, 1000.0)}),
)

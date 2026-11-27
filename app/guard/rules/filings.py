from __future__ import annotations

from ...core.calendar import TradingCalendar
from ...core.severity import FAIL
from ..core import WIB, Load, Rule, Setting, parse_ts
from .common import hit, num

FILINGS = Load("idx_filings", "id,symbol,timestamp,price", "timestamp", days=30, sweep_days=400)
RANGES = Load("idx_daily_data", "symbol,date,low,high,close", "date", days=45, sweep_days=430)


def wib_day(ts):
    t = parse_ts(ts)
    if t is None:
        return None
    return (t.astimezone(WIB) if t.tzinfo else t).date()


def filing_price(data, ctx, s):
    px = {(r["symbol"], str(r["date"])[:10]): r for r in data["prices"]}
    floor, cal, t = RANGES.floor(ctx), TradingCalendar.for_market("IDX"), s["tolerance_pct"] / 100
    loaded = max((d for _, d in px), default="")
    for f in data["filings"]:
        price, when = num(f.get("price")), wib_day(f.get("timestamp"))
        if price is None or when is None or (floor and when < floor) or when.isoformat() > loaded:
            continue
        for sym in f["symbol"] if isinstance(f["symbol"], list) else [f["symbol"]]:
            row, key = px.get((sym, when.isoformat())), dict(id=f["id"], symbol=sym, date=when.isoformat())
            if row is None:
                if cal.is_trading_day(when):
                    yield hit(f"filing {f['id']} {sym} {when}: price {price:,.2f} but no price row that day", **key)
                continue
            close = num(row["close"])
            lo, hi = num(row["low"]) or close, num(row["high"]) or close
            off_range = lo and hi and not lo * (1 - t) <= price <= hi * (1 + t)
            off_close = close and abs(price - close) / close * 100 >= s["max_close_diff_pct"]
            if off_range or off_close:
                yield hit(f"filing {f['id']} {sym} {when}: price {price:,.2f} vs day range {lo or 0:,.0f}-{hi or 0:,.0f}, "
                          f"close {close or 0:,.0f}", **key)


RULES = (Rule("price_in_day_range", {"filings": FILINGS, "prices": RANGES}, filing_price, FAIL,
              {"tolerance_pct": Setting(50.0, 1.0, 100.0), "max_close_diff_pct": Setting(50.0, 1.0, 1000.0)}),)

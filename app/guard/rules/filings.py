from __future__ import annotations

from ...core.calendar import TradingCalendar
from ...core.severity import FAIL
from ..core import WIB, Load, Rule, Setting, parse_ts
from .common import hit, num

FILINGS = Load("idx_filings", "id,symbol,timestamp,price,price_transaction", "timestamp", days=30, sweep_days=400)
RANGES = Load("idx_daily_data", "symbol,date,low,high,close", "date", days=45, sweep_days=430)
SPLITS = Load("idx_stock_split", "symbol,date,split_ratio,applied_on", "date", days=45, sweep_days=430, empty_ok=True)


def wib_day(ts):
    t = parse_ts(ts)
    if t is None:
        return None
    return (t.astimezone(WIB) if t.tzinfo else t).date()


def _trades(f, filed):
    """(day, price) per trade: the trade's own date when the filing lists it, else the filing day."""
    listed = [(day.date(), p) for t in f.get("price_transaction") or []
              if (day := parse_ts(t.get("date"))) and (p := num(t.get("price")))]
    if listed:
        return listed
    price = num(f.get("price"))
    return [(filed, price)] if price else []


def applied_splits(rows):
    """symbol -> [(ex-date, ratio)] for splits already applied to idx_daily_data."""
    out: dict = {}
    for r in rows:
        if r.get("applied_on") and (ratio := num(r.get("split_ratio"))):
            out.setdefault(r["symbol"], []).append((str(r["date"])[:10], ratio))
    return out


def filing_price(data, ctx, s):
    px = {(r["symbol"], str(r["date"])[:10]): r for r in data["prices"]}
    splits = applied_splits(data.get("splits", ()))
    floor, cal, t = RANGES.floor(ctx), TradingCalendar.for_market("IDX"), s["tolerance_pct"] / 100
    loaded = max((d for _, d in px), default="")
    trades = []
    for f in data["filings"]:
        if (filed := wib_day(f.get("timestamp"))) is None:
            continue
        for sym in f["symbol"] if isinstance(f["symbol"], list) else [f["symbol"]]:
            trades += [(f["id"], sym, filed, day, price) for day, price in _trades(f, filed)]
    # both sides of a negotiated trade filing the same price on the same day confirm it, wherever the market was
    sides: dict = {}
    for fid, sym, _, day, price in trades:
        sides.setdefault((sym, day, price), set()).add(fid)
    flagged = set()
    for fid, sym, filed, day, price in trades:
        if (fid, sym) in flagged or (floor and day < floor) or day.isoformat() > loaded \
                or len(sides[(sym, day, price)]) > 1:
            continue
        row, key = px.get((sym, day.isoformat())), {"id": fid, "symbol": sym, "date": filed.isoformat()}
        if row is None:
            if cal.is_trading_day(day):
                flagged.add((fid, sym))
                yield hit(f"filing {fid} {sym} traded {day}: price {price:,.2f} but no price row that day", **key)
            continue
        # daily prices are split-adjusted; the filing keeps the price actually paid
        for ex, ratio in splits.get(sym, ()):
            if day.isoformat() < ex:
                price /= ratio
        close = num(row["close"])
        lo, hi = num(row["low"]) or close, num(row["high"]) or close
        off_range = lo and hi and not lo * (1 - t) <= price <= hi * (1 + t)
        off_close = close and abs(price - close) / close * 100 >= s["max_close_diff_pct"]
        if off_range or off_close:
            flagged.add((fid, sym))
            yield hit(f"filing {fid} {sym} traded {day}: price {price:,.2f} vs day range {lo or 0:,.0f}-{hi or 0:,.0f}, "
                      f"close {close or 0:,.0f}", **key)


RULES = (Rule("price_in_day_range", {"filings": FILINGS, "prices": RANGES, "splits": SPLITS}, filing_price, FAIL,
              {"tolerance_pct": Setting(50.0, 1.0, 100.0), "max_close_diff_pct": Setting(50.0, 1.0, 1000.0)}),)

from __future__ import annotations

import math
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

import httpx

from .core import WIB, Check, Setting
from .rules.common import day, group, hit, num
from .rules.market import IDX_SPLITS, UNIVERSE

CHART = "https://query2.finance.yahoo.com/v8/finance/chart/{}"
WORKERS = 8


def yahoo_splits(client: httpx.Client, symbol: str) -> list[tuple]:
    r = client.get(CHART.format(symbol), params={"range": "5y", "interval": "1mo", "events": "split"})
    if r.status_code == 404:  # Yahoo no longer lists the symbol
        return []
    r.raise_for_status()
    result = (r.json()["chart"]["result"] or [{}])[0]
    return [(datetime.fromtimestamp(e["date"], WIB).date(), e["numerator"] / e["denominator"])
            for e in ((result.get("events") or {}).get("splits") or {}).values() if e.get("denominator")]


def fetch_splits(symbols: list[str]) -> tuple[dict, list[str]]:
    with httpx.Client(timeout=20, headers={"User-Agent": "Mozilla/5.0"}) as client:
        def one(sym):
            try:
                return sym, yahoo_splits(client, sym)
            except (httpx.HTTPError, ValueError, KeyError, TypeError):
                return sym, None
        with ThreadPoolExecutor(WORKERS) as pool:
            got = list(pool.map(one, symbols))
    return {s: ev for s, ev in got if ev}, [s for s, ev in got if ev is None]


def closes_around(db, symbol: str, on) -> tuple:
    rows = (db.table("idx_daily_data").select("date,open,close").eq("symbol", symbol)
            .gte("date", (on - timedelta(days=14)).isoformat()).lte("date", (on + timedelta(days=14)).isoformat())
            .order("date").execute().data or [])
    rows = [r for r in rows if (num(r["close"]) or 0) > 0]
    before = [r for r in rows if day(r["date"]) < on]
    after = [r for r in rows if day(r["date"]) >= on]
    return (before[-1] if before else None), (after[0] if after else None)


class MissingSplit(Check):
    """Yahoo split or bonus events that idx_stock_split lacks while idx_daily_data still shows the jump."""
    name = "missing_split"
    tables = ("idx_stock_split",)
    loads = {"universe": UNIVERSE, "splits": IDX_SPLITS}
    SETTINGS = {"lookback_days": Setting(800, 30, 1825), "date_slack_days": Setting(3, 0, 14),
                "min_change": Setting(0.1, 0.01, 1.0), "max_fetch_failures": Setting(0.1, 0.0, 1.0)}

    def run(self, ctx, db, s):
        symbols = sorted({r["symbol"] for r in ctx.load(db, UNIVERSE)})
        yahoo, failed = fetch_splits(symbols)
        if len(failed) > s["max_fetch_failures"] * len(symbols):
            raise RuntimeError(f"Yahoo split lookup failed for {len(failed)} of {len(symbols)} symbols")
        recorded, floor = group(ctx.load(db, IDX_SPLITS)), ctx.today - timedelta(days=s["lookback_days"])
        found = []
        for sym, events in sorted(yahoo.items()):
            for on, ratio in events:
                if not floor <= on <= ctx.today or abs(math.log(ratio)) < math.log1p(s["min_change"]):
                    continue
                if any((d := day(r["date"])) and abs((d - on).days) <= s["date_slack_days"]
                       for r in recorded.get(sym, ())):
                    continue
                before, after = closes_around(db, sym, on)
                if not (before and after):
                    continue
                prev = num(before["close"])
                # the open shows the jump before the day's trading blurs it; small ratios need it
                field, moved = max(((f, prev / v) for f in ("open", "close") if (v := num(after.get(f)) or 0) > 0),
                                   key=lambda p: math.log(p[1]) / math.log(ratio))
                # Yahoo also books some rights issues as splits; only an unadjusted jump in our prices counts
                if math.log(moved) / math.log(ratio) < 0.5:
                    continue
                found.append(hit(f"{sym}: Yahoo has a {ratio:.4g}-for-1 split on {on} that idx_stock_split lacks; "
                                 f"close {prev:g} on {before['date']} -> {field} {num(after[field]):g} on "
                                 f"{after['date']} ({moved:.3g}x) is unadjusted", symbol=sym, date=on.isoformat()))
        return len(symbols), found

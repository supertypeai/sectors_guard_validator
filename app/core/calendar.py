from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, timedelta
from functools import lru_cache
from pathlib import Path

_HOLIDAYS_FILE = Path(__file__).resolve().parents[2] / "config" / "market_holidays.json"


@dataclass(frozen=True)
class TradingCalendar:
    holidays: frozenset = frozenset()

    def __post_init__(self):
        object.__setattr__(self, "holidays", frozenset(self.holidays))

    def is_trading_day(self, d: date) -> bool:
        return d.weekday() < 5 and d not in self.holidays

    def previous_trading_day(self, d: date) -> date:
        d -= timedelta(days=1)
        while not self.is_trading_day(d):
            d -= timedelta(days=1)
        return d

    def last_trading_day(self, d: date) -> date:
        return d if self.is_trading_day(d) else self.previous_trading_day(d)

    def trading_days_between(self, a: date, b: date) -> int:
        return sum(self.is_trading_day(a + timedelta(days=i)) for i in range(1, (b - a).days))

    def trading_days_back(self, d: date, n: int) -> date:
        for _ in range(n):
            d = self.previous_trading_day(d)
        return d

    @staticmethod
    @lru_cache(maxsize=None)
    def for_market(market: str) -> "TradingCalendar":
        data = json.loads(_HOLIDAYS_FILE.read_text(encoding="utf-8"))
        return TradingCalendar(date.fromisoformat(s) for s in data[market])


def is_stale(latest: date, today: date, cal: TradingCalendar, lag: int = 1) -> bool:
    return latest < cal.trading_days_back(today, lag)

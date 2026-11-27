from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

from ..core.calendar import TradingCalendar
from ..core.severity import FAIL, WARN

WIB = ZoneInfo("Asia/Jakarta")


def parse_ts(value) -> datetime | None:
    return datetime.fromisoformat(str(value).replace("Z", "+00:00")) if value else None


def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class Setting:
    default: object
    min: float | None = None
    max: float | None = None
    choices: tuple = ()

    def coerce(self, value):
        kind = type(self.default)
        if kind is bool:
            return value.strip().lower() in ("1", "true", "yes", "on") if isinstance(value, str) else bool(value)
        v = kind(value)
        if self.choices and v not in self.choices:
            raise ValueError(f"must be one of {list(self.choices)}")
        if (self.min is not None and v < self.min) or (self.max is not None and v > self.max):
            raise ValueError(f"must be between {self.min} and {self.max}")
        return v

    def spec(self) -> dict:
        return {"default": self.default, "type": type(self.default).__name__,
                "min": self.min, "max": self.max, "choices": list(self.choices)}


CHECK_COMMON = {"enabled": Setting(True), "severity": Setting(FAIL, choices=(FAIL, WARN))}


class Check:
    name = "check"
    SETTINGS: dict = {}

    @property
    def settings(self) -> dict:
        return {**CHECK_COMMON, **self.SETTINGS}

    def run(self, ctx: "RunContext", db, s: dict) -> tuple[int, list[dict]]:
        raise NotImplementedError


@dataclass(frozen=True)
class Target:
    name: str
    tier: int
    owner: str
    hours_wib: tuple
    checks: tuple
    description: str = ""


@dataclass(frozen=True)
class RunContext:
    now: datetime

    @property
    def local(self) -> datetime:
        return self.now.astimezone(WIB)

    @property
    def today(self) -> date:
        return self.local.date()

    @staticmethod
    def calendar(market: str) -> TradingCalendar:
        return TradingCalendar.for_market(market)

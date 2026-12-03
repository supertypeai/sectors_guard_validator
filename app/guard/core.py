from __future__ import annotations

import json
import re
import threading
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from ..core.calendar import TradingCalendar
from ..core.fetch import fetch_table
from ..core.severity import FAIL, INFO, WARN

WIB = ZoneInfo("Asia/Jakarta")
PASS, ERROR, NO_DATA, SKIPPED = "PASS", "ERROR", "NO_DATA", "SKIPPED"
EMAIL_RE = re.compile(r"^[^\s@,]+@[^\s@,]+\.[^\s@,]+$")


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
    emails: bool = False
    help: str = ""

    def coerce(self, value):
        kind = type(self.default)
        if self.emails:
            found = list(dict.fromkeys(e.lower() for e in re.split(r"[,;\s]+", str(value or "")) if e))
            if bad := [e for e in found if not EMAIL_RE.match(e)]:
                raise ValueError(f"invalid email: {', '.join(bad)}")
            return ", ".join(found)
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
                "min": self.min, "max": self.max, "choices": list(self.choices), "help": self.help}


class Check:
    name = "check"
    SEVERITY = FAIL
    SETTINGS: dict = {}
    loads: dict = {}

    @property
    def settings(self) -> dict:
        return {"enabled": Setting(True), "severity": Setting(self.SEVERITY, choices=(FAIL, WARN, INFO)),
                **self.SETTINGS}

    @property
    def windowed(self) -> bool:
        return any(spec.days and spec.scoped for spec in self.loads.values())

    @property
    def empty_ok(self) -> bool:
        return bool(self.loads) and all(spec.empty_ok for spec in self.loads.values())

    def run(self, ctx: "RunContext", db, s: dict) -> tuple[int, list[dict]]:
        raise NotImplementedError


@dataclass(frozen=True)
class Load:
    table: str
    columns: str
    date_column: str | None = None
    days: int | None = None
    sweep_days: int | None = None
    since_year_start: bool = False
    scoped: bool = True
    filters: tuple = ()
    empty_ok: bool = False

    def floor(self, ctx: "RunContext") -> date | None:
        if self.since_year_start:
            return date(ctx.today.year, 1, 1)
        days = (self.sweep_days or self.days) if ctx.full else self.days
        return ctx.today - timedelta(days=days) if days else None

    def query(self, db, ctx: "RunContext"):
        q = db.table(self.table).select(self.columns)
        for op, col, val in self.filters:
            q = getattr(q, op)(col, val)
        if self.date_column:
            q = q.lt(self.date_column, (ctx.today + timedelta(days=1)).isoformat())
            if (floor := self.floor(ctx)) is not None:
                q = q.gte(self.date_column, floor.isoformat())
        return q


class Rule(Check):
    def __init__(self, name: str, loads: dict, find, severity: str = WARN, settings: dict | None = None,
                 tables: tuple = ()):
        self.name, self.loads, self.find, self.tables = name, loads, find, tables
        self.SEVERITY, self.SETTINGS = severity, settings or {}

    def run(self, ctx, db, s):
        data = {key: ctx.load(db, spec) for key, spec in self.loads.items()}
        if any(not data[key] and not spec.empty_ok for key, spec in self.loads.items()):
            return 0, []
        return sum(map(len, data.values())), list(self.find(data, ctx, s))


@dataclass(frozen=True)
class Target:
    name: str
    tier: int
    owner: str
    hours_wib: tuple
    checks: tuple
    description: str = ""
    weekdays: tuple = ()
    upstream: tuple = ()

    @property
    def windowed(self) -> bool:
        return any(c.windowed for c in self.checks)


@dataclass(frozen=True)
class Expected:
    target: str
    check: str
    match: tuple
    reason: str
    owner: str
    expires: date

    def covers(self, target: str, check: str, finding: dict, today: date) -> bool:
        return ((self.target, self.check) == (target, check) and today <= self.expires
                and all(json.loads(json.dumps(finding.get(k), default=str)) == v for k, v in self.match))


@dataclass(frozen=True)
class RunContext:
    now: datetime
    full: bool = False
    cache: dict = field(default_factory=dict, compare=False, repr=False)
    lock: threading.Lock = field(default_factory=threading.Lock, compare=False, repr=False)

    @property
    def local(self) -> datetime:
        return self.now.astimezone(WIB)

    @property
    def today(self) -> date:
        return self.local.date()

    @staticmethod
    def calendar(market: str) -> TradingCalendar:
        return TradingCalendar.for_market(market)

    def once(self, key, make):
        with self.lock:
            slot = self.cache.setdefault(key, {"lock": threading.Lock()})
        with slot["lock"]:
            if "value" not in slot and "error" not in slot:
                try:
                    slot["value"] = make()
                except Exception as e:
                    slot["error"] = e
            if "error" in slot:
                raise slot["error"]
            return slot["value"]

    def load(self, db, spec: Load) -> list[dict]:
        return self.once(spec, lambda: fetch_table(lambda: spec.query(db, self), spec.table))

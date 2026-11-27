from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from croniter import croniter

from .core import Check, Setting, parse_ts


def latest(db, table: str, column: str, upto: date) -> date | None:
    rows = (db.table(table).select(column).not_.is_(column, "null").lte(column, upto.isoformat())
            .order(column, desc=True).limit(1).execute().data)
    return date.fromisoformat(str(rows[0][column])[:10]) if rows else None


def _stale(name: str, field: str, message: str) -> dict:
    return {"type": name, "field": field, "message": message}


class Freshness(Check):
    def __init__(self, table: str, column: str = "date", market: str = "IDX", lag_days: int = 0, sla_hour_wib: int = 21):
        self.table, self.column, self.market = table, column, market
        self.name = f"freshness:{table}"
        self.SETTINGS = {"lag_days": Setting(lag_days, 0, 10), "sla_hour_wib": Setting(sla_hour_wib, 0, 23)}

    def run(self, ctx, db, s):
        cal = ctx.calendar(self.market)
        day = ctx.today if ctx.local.hour >= s["sla_hour_wib"] else ctx.today - timedelta(days=1)
        expected = cal.trading_days_back(cal.last_trading_day(day), s["lag_days"])
        got = latest(db, self.table, self.column, ctx.today)
        if got is not None and got >= expected:
            return 1, []
        return 1, [_stale(self.name, f"{self.table}.{self.column}",
                          f"{self.table}.{self.column} latest is {got}, expected {expected}")]


class FreshVsSource(Check):
    def __init__(self, table: str, column: str, source: str, source_column: str = "date",
                 lag_days: int = 0, max_rows_behind: int = 0):
        self.table, self.column, self.source, self.source_column = table, column, source, source_column
        self.name = f"fresh_vs_source:{table}"
        self.SETTINGS = {"lag_days": Setting(lag_days, 0, 120), "max_rows_behind": Setting(max_rows_behind, 0, 100_000)}

    def run(self, ctx, db, s):
        src = latest(db, self.source, self.source_column, ctx.today)
        if src is None:
            raise RuntimeError(f"{self.source}.{self.source_column} has no rows")
        floor = src - timedelta(days=s["lag_days"])
        got = latest(db, self.table, self.column, ctx.today)
        behind = (db.table(self.table).select(self.column, count="exact")
                  .lt(self.column, floor.isoformat()).limit(1).execute().count or 0)
        if got is not None and got >= floor and behind <= s["max_rows_behind"]:
            return 3, []
        return 3, [_stale(self.name, f"{self.table}.{self.column}",
                          f"{self.table}.{self.column} latest {got}, {behind} rows before {floor} "
                          f"(source {self.source} at {src}, allowed {s['max_rows_behind']})")]


CRON_WINDOW_DAYS = 30


class CronHealth(Check):
    name = "pg_cron"
    SETTINGS = {"grace_minutes": Setting(60, 0, 1440)}

    def run(self, ctx, db, s):
        jobs = db.rpc("guard_cron_status", {}).execute().data or []
        if not jobs:
            raise RuntimeError("guard_cron_status returned no jobs")
        grace = timedelta(minutes=s["grace_minutes"])
        window_start = ctx.now - timedelta(days=CRON_WINDOW_DAYS)
        out = []
        for j in jobs:
            if not j.get("active"):
                continue
            label, last = j.get("jobname") or f"job {j['jobid']}", parse_ts(j.get("last_start"))
            if j.get("last_status") == "failed":
                out.append({"type": "cron.failed", "id": j["jobid"],
                            "message": f"{label}: last run failed: {(j.get('last_message') or '')[:200]}"})
            if not croniter.is_valid(j["schedule"]):
                out.append({"type": "cron.unparsed_schedule", "id": j["jobid"],
                            "message": f"{label}: schedule '{j['schedule']}' cannot be checked"})
                continue
            ref = (ctx.now - grace).astimezone(ZoneInfo(j.get("tz") or "GMT"))
            due = croniter(j["schedule"], ref).get_prev(datetime)
            if last is None and due < window_start:
                continue
            if last is None or last < due:
                out.append({"type": "cron.no_recent_run", "id": j["jobid"],
                            "message": f"{label} ({j['schedule']}): last run {last or 'not in the last 30 days'}, "
                                       f"expected by {due + grace}"})
        return len(jobs), out

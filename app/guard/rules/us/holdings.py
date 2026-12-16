from datetime import date

from ....core.fetch import or_filter
from ....core.severity import FAIL, WARN
from ...core import Check, Setting
from ..common import day, hit

# About 400,000 rows a quarter, too many to read on every run. These checks
# ask Supabase for counts instead, which needs no rows sent back
HOLDINGS = "us_institutional_holdings"

FORM_TYPES = ("13F-HR", "13F-HR/A")

# Staging leaves out positions under $1 million (MIN_HOLDING_VALUE)
MIN_HOLDING_VALUE = 1_000_000

FIRST_QUARTER_YEAR = 2013


class PeriodsReader:
    def __init__(self, db) -> None:
        self.db = db

    def __call__(self) -> list[str]:
        """
        The two newest report periods, newest first
        """
        periods = []

        for _attempt in range(2):
            query = self.db.table(HOLDINGS).select("report_period")

            if periods:
                query = query.lt("report_period", periods[-1])

            rows = query.order("report_period", desc=True).limit(1).execute().data

            if not rows:
                break

            periods.append(str(rows[0]["report_period"])[:10])

        return periods


def newest_periods(ctx, db) -> list[str]:
    return ctx.once(("us_holding_periods",), PeriodsReader(db))


def count_in_period(db, period: str) -> int:
    result = (
        db.table(HOLDINGS)
        .select("symbol", count="exact")
        .eq("report_period", period)
        .limit(1)
        .execute()
    )

    return result.count or 0


def quarter_ends(today: date) -> list[str]:
    return [
        f"{year}-{month_day}"
        for year in range(FIRST_QUARTER_YEAR, today.year + 1)
        for month_day in ("03-31", "06-30", "09-30", "12-31")
    ]


class HoldingsCheck(Check):
    table = HOLDINGS
    tables = (HOLDINGS,)


class HoldingsFreshness(HoldingsCheck):
    """
    SEC publishes each quarter's 13F data set two to three months after the
    quarter, so the newest quarter is at most about 200 days old
    """

    name = "freshness"
    SEVERITY = WARN
    SETTINGS = {"max_age_days": Setting(200, 30, 730)}

    def run(self, ctx, db, settings):
        periods = newest_periods(ctx, db)

        if not periods:
            return 0, [hit(f"{HOLDINGS} has no rows", field=HOLDINGS)]

        age = (ctx.today - day(periods[0])).days

        if age <= settings["max_age_days"]:
            return 1, []

        return 1, [
            hit(
                f"{HOLDINGS}: newest quarter {periods[0]} is {age} days old "
                f"(allowed {settings['max_age_days']}): has the holdings run "
                f"read SEC's newest data set?",
                field="report_period",
            )
        ]


class QuarterShrink(HoldingsCheck):
    """
    A quarter has about as many positions as the one before. Far fewer means
    a data set was cut off or symbols were not matched to their CUSIPs
    """

    name = "quarter_shrink"
    SEVERITY = FAIL
    SETTINGS = {"min_ratio": Setting(0.8, 0.1, 1.0)}

    def run(self, ctx, db, settings):
        periods = newest_periods(ctx, db)

        if len(periods) < 2:
            return 0, []

        newest, previous = (
            count_in_period(db, period)
            for period in periods
        )

        if previous and newest / previous >= settings["min_ratio"]:
            return 2, []

        return 2, [
            hit(
                f"{HOLDINGS}: {periods[0]} has {newest:,} positions, {periods[1]} had {previous:,}",
                field="report_period",
                date=periods[0],
            )
        ]


class HoldingRowShape(HoldingsCheck):
    """
    The rules staging holds each row to, counted over the two newest
    quarters, which each run rewrites. Counting the whole table times out
    """

    name = "row_shape"
    SEVERITY = FAIL

    def run(self, ctx, db, settings):
        periods = newest_periods(ctx, db)

        if not periods:
            return 0, []

        since = periods[-1]
        counts = {
            "form_type other than 13F-HR": self.count(db, since, "form_type"),
            "shares empty or not above 0": self.count(db, since, "shares"),
            "value empty or under $1 million": self.count(db, since, "value"),
            "report_period not a quarter end": self.count_off_quarter(db, since, ctx.today),
        }

        return len(counts), [
            hit(
                f"{HOLDINGS}: {count:,} rows with {rule}",
                field=rule,
            )
            for rule, count in counts.items()
            if count
        ]

    def count(self, db, since: str, column: str) -> int:
        query = (
            db.table(HOLDINGS)
            .select("symbol", count="exact")
            .gte("report_period", since)
        )

        if column == "form_type":
            query = query.not_.in_("form_type", list(FORM_TYPES))

        elif column == "value":
            query = or_filter(query, f"value.is.null,value.lt.{MIN_HOLDING_VALUE}")

        else:
            query = or_filter(query, f"{column}.is.null,{column}.lte.0")

        return query.limit(1).execute().count or 0

    def count_off_quarter(self, db, since: str, today: date) -> int:
        query = (
            db.table(HOLDINGS)
            .select("symbol", count="exact")
            .gte("report_period", since)
            .not_.in_("report_period", quarter_ends(today))
        )

        return query.limit(1).execute().count or 0


HOLDING_CHECKS = (
    HoldingsFreshness(),
    QuarterShrink(),
    HoldingRowShape(),
)

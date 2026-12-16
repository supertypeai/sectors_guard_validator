from datetime import timedelta
from operator import itemgetter

from ....core.calendar import TradingCalendar
from ....core.severity import FAIL, WARN
from ...core import Load, Rule, Setting, parse_ts
from ..common import day, group, hit, num
from .shared import MARKET, RunLanded, spread

SERIES = "us_macro_series"

CATALOG = Load("us_macro_series_catalog", "series_id,name,category,frequency")
OBSERVATIONS = Load(
    SERIES,
    "series_id,date,value,prior_date,prior_value,change,yoy_date,yoy_value,yoy_change,"
    "updated_at",
    "date",
    days=400,
    sweep_days=7000,
)

# Yields of every maturity come out together, so a day missing one of them
# breaks the curve the dashboard draws
CURVE_CATEGORY = "treasury_yields"

# A change within this of value minus prior value is the same number
CHANGE_TOLERANCE = 1e-6

# FRED publishes the daily exchange rates (H.10) a week at a time, on Mondays
FX_CATEGORY = "fx"

# The 2025 shutdown left FRED with no October 2025 observation for CPI,
# UNRATE and CIVPART, and none will come
KNOWN_MISSING_DATES = ("2025-10-01",)


def frequencies(catalog: list[dict]) -> dict:
    return {
        row["series_id"]: row.get("frequency")
        for row in catalog
    }


def catalog_complete(data, ctx, settings):
    """
    The macro run pushes every series of the catalog, so fewer series, or
    one with no observations, means a series was dropped or renamed at FRED
    """
    count = len(data["catalog"])

    if count < settings["min_series"]:
        yield hit(
            f"us_macro_series_catalog has {count} series, expected {settings['min_series']}",
            field="us_macro_series_catalog",
        )

    observed = {
        row["series_id"]
        for row in data["observations"]
    }

    for row in sorted(data["catalog"], key=itemgetter("series_id")):
        if row["series_id"] not in observed:
            yield hit(
                f"{row['series_id']} ({row.get('name')}): in the catalog with no observation "
                f"in the window",
                field=row["series_id"],
            )


def series_age(series_dates: list, series: dict, today, settings: dict) -> tuple:
    newest = max(series_dates)
    frequency = series.get("frequency")

    if frequency != "daily":
        return newest, (today - newest).days, settings[f"{frequency}_max_days"]

    calendar = TradingCalendar.for_market(MARKET)
    limit = settings["daily_max_days"]

    if series.get("category") == FX_CATEGORY:
        limit = settings["fx_max_days"]

    return newest, calendar.trading_days_between(newest, today), limit


def freshness(data, ctx, settings):
    """
    Daily series count trading days, the rest calendar days. A series behind
    while the run lands means FRED stopped it or the run drops it
    """
    catalog = {
        row["series_id"]: row
        for row in data["catalog"]
    }

    for series_id, rows in sorted(group(data["observations"], key="series_id").items()):
        series = catalog.get(series_id, {})
        frequency = series.get("frequency")

        if f"{frequency}_max_days" not in settings:
            continue

        series_dates = [
            found
            for row in rows
            if (found := day(row["date"]))
        ]
        newest, age, limit = series_age(series_dates, series, ctx.today, settings)

        if age > limit:
            yield hit(
                f"{series_id}: newest {frequency} observation {newest}, "
                f"{age} days old (allowed {limit})",
                field=series_id,
            )


def broken_math(row: dict) -> list[str]:
    broken = []

    if row.get("prior_date") and str(row["prior_date"]) >= str(row["date"]):
        broken.append(f"prior_date {row['prior_date']} not before the date")

    if row.get("yoy_date") and str(row["yoy_date"]) >= str(row["date"]):
        broken.append(f"yoy_date {row['yoy_date']} not before the date")

    if row.get("change") is not None and row.get("prior_value") is None:
        broken.append("change without a prior value")

    if row.get("yoy_change") is not None and row.get("yoy_value") is None:
        broken.append("year-on-year change without a year-ago value")

    value = num(row.get("value"))
    prior = num(row.get("prior_value"))
    change = num(row.get("change"))

    if None not in (value, prior, change):
        allowed = CHANGE_TOLERANCE * max(1, abs(value))

        if abs(change - (value - prior)) > allowed:
            broken.append(f"change {change:g}, value minus prior is {value - prior:g}")

    return broken


def row_math(data, ctx, settings):
    """
    The prior and year-ago dates come before the observation, and the change
    is the value minus the prior value, as the pipeline works them out
    """
    for row in data["observations"]:
        broken = broken_math(row)

        if broken:
            yield hit(
                f"{row['series_id']} {row['date']}: {', '.join(broken)}",
                field=row["series_id"],
                date=str(row["date"]),
            )


def known_missing(settings: dict) -> list:
    return [
        found
        for value in str(settings.get("known_missing_dates") or "").split(",")
        if (found := day(value.strip()))
    ]


def step(data, ctx, settings):
    """
    A weekly, monthly or quarterly series has an observation every period,
    so a longer gap is a period FRED has and the table lost. A gap around a
    date FRED itself never published is left out
    """
    frequency_by_series = frequencies(data["catalog"])
    never_published = known_missing(settings)

    for series_id, rows in sorted(group(data["observations"], key="series_id").items()):
        limit = settings.get(f"{frequency_by_series.get(series_id)}_max_gap_days")

        if not limit:
            continue

        series_dates = sorted(
            found
            for row in rows
            if (found := day(row["date"]))
        )

        for previous, current in zip(series_dates, series_dates[1:]):
            explained = any(
                previous < missing < current
                for missing in never_published
            )

            if (current - previous).days > limit and not explained:
                yield hit(
                    f"{series_id}: no observation between {previous} and {current}",
                    field=series_id,
                    date=previous.isoformat(),
                )


def curve_complete(data, ctx, settings):
    """
    FRED publishes the spreads (T10Y2Y, T10Y3M) the evening of the day and
    the yields the day after, so the newest day can be partial until the
    next run. A day that stays partial after that is a finding
    """
    curve = {
        row["series_id"]
        for row in data["catalog"]
        if row.get("category") == CURVE_CATEGORY
    }
    series_by_day = {}

    for row in data["observations"]:
        if row["series_id"] in curve:
            series_by_day.setdefault(str(row["date"])[:10], set()).add(row["series_id"])

    settled_days = sorted(series_by_day)[:-1]
    missing = [
        (observed_day, f"{observed_day}: no {', '.join(sorted(absent))}")
        for observed_day in settled_days
        if (absent := curve - series_by_day[observed_day])
    ]

    yield from spread(
        missing,
        settings,
        SERIES,
        "yield curve incomplete",
        noun="days",
        key="date",
    )


def series_landed(data, ctx, settings):
    """
    Each run pushes the last year of every series within minutes, so a
    series last written well before the newest write was left out of the
    run that landed. run_landed reads the newest write only, and misses it
    """
    written = {}

    for row in data["observations"]:
        stamp = parse_ts(row.get("updated_at"))
        series_id = row["series_id"]

        if stamp and (series_id not in written or stamp > written[series_id]):
            written[series_id] = stamp

    if not written:
        return

    newest = max(written.values())
    allowed = timedelta(hours=settings["max_behind_hours"])

    for series_id, stamp in sorted(written.items()):
        if newest - stamp > allowed:
            yield hit(
                f"{series_id}: last written {stamp:%Y-%m-%d %H:%M} UTC, the run of "
                f"{newest:%Y-%m-%d %H:%M} UTC left it out",
                field=series_id,
            )


MACRO_RULES = (
    # Each run pushes the last year again, as FRED revises it. Runs Monday
    # to Friday at 23:00 UTC, an hour before this target. Half a day
    # allows for a queue behind the daily prices run
    RunLanded(SERIES, "macro", max_age_hours=12),
    Rule(
        "series_landed",
        {"observations": OBSERVATIONS},
        series_landed,
        FAIL,
        # A run writes every series within minutes of each other
        {"max_behind_hours": Setting(6, 1, 240)},
        tables=(SERIES,),
    ),
    Rule(
        "catalog_complete",
        {
            "catalog": CATALOG,
            "observations": OBSERVATIONS,
        },
        catalog_complete,
        FAIL,
        {"min_series": Setting(42, 1, 500)},
        tables=("us_macro_series_catalog", SERIES),
    ),
    Rule(
        "freshness",
        {
            "catalog": CATALOG,
            "observations": OBSERVATIONS,
        },
        freshness,
        WARN,
        {
            "daily_max_days": Setting(3, 1, 60),
            "fx_max_days": Setting(8, 1, 60),
            # Continuing claims (CCSA) come out a week after initial claims
            "weekly_max_days": Setting(21, 1, 120),
            # JOLTS and PCE come out about two months after their month
            "monthly_max_days": Setting(100, 1, 365),
            "quarterly_max_days": Setting(200, 1, 730),
        },
        tables=(SERIES,),
    ),
    Rule("row_math", {"observations": OBSERVATIONS}, row_math, FAIL),
    Rule(
        "step",
        {
            "catalog": CATALOG,
            "observations": OBSERVATIONS,
        },
        step,
        WARN,
        {
            "weekly_max_gap_days": Setting(10, 1, 60),
            "monthly_max_gap_days": Setting(31, 1, 120),
            "quarterly_max_gap_days": Setting(92, 1, 365),
            "known_missing_dates": Setting(
                ",".join(KNOWN_MISSING_DATES),
                help="Comma-separated observation dates FRED never published",
            ),
        },
        tables=(SERIES,),
    ),
    Rule(
        "curve_complete",
        {
            "catalog": CATALOG,
            "observations": OBSERVATIONS,
        },
        curve_complete,
        WARN,
        {
            "max_symbols": Setting(
                20,
                1,
                600,
                help="More days than this become one finding",
            ),
        },
        tables=(SERIES,),
    ),
)

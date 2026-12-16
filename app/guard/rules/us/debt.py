from ....core.severity import FAIL, INFO, WARN
from ...core import Load, Rule, Setting
from ..common import hit, num
from .shared import period_key, period_label

DEBT_COLUMNS = (
    "symbol,period_end,fiscal_year,filing_date,long_term_debt,current_portion,"
    "maturities,due_after_year_5,notes,notes_coverage"
)

DEBT_ANNUAL = Load(
    "us_debt_maturities_annual",
    DEBT_COLUMNS,
    "period_end",
    days=800,
    sweep_days=2200,
)
DEBT_QUARTERLY = Load(
    "us_debt_maturities_quarterly",
    f"{DEBT_COLUMNS},fiscal_period",
    "period_end",
    days=400,
    sweep_days=2200,
)
TOTAL_DEBT_ANNUAL = Load(
    "us_financials_annual",
    "symbol,period_end,total_debt:balance_sheet->total_debt",
    "period_end",
    days=800,
    sweep_days=2200,
)
TOTAL_DEBT_QUARTERLY = Load(
    "us_financials_quarterly",
    "symbol,period_end,total_debt:balance_sheet->total_debt",
    "period_end",
    days=400,
    sweep_days=2200,
)

SCHEDULES = {
    "annual": DEBT_ANNUAL,
    "quarterly": DEBT_QUARTERLY,
}
WITH_FINANCIALS = {
    **SCHEDULES,
    "financials_annual": TOTAL_DEBT_ANNUAL,
    "financials_quarterly": TOTAL_DEBT_QUARTERLY,
}

TABLES = ("us_debt_maturities_annual", "us_debt_maturities_quarterly")

# The band notes_coverage must sit in when a row has notes, as staging and
# the table's check constraint hold it
NOTES_COVERAGE_LOW = 0.7
NOTES_COVERAGE_HIGH = 1.1


def schedule_rows(data: dict) -> list[dict]:
    return [
        *data["annual"],
        *data["quarterly"],
    ]


def maturities(row: dict) -> list[dict]:
    return [
        item
        for item in row.get("maturities") or []
        if isinstance(item, dict)
    ]


def broken_shape(row: dict) -> list[str]:
    broken = []

    if row.get("filing_date") and str(row["filing_date"]) < str(row["period_end"]):
        broken.append("filed before its period end")

    if (num(row.get("long_term_debt")) or 0) < 0:
        broken.append("negative long-term debt")

    if any(
        num(item.get("amount")) is None or num(item.get("amount")) < 0
        for item in maturities(row)
    ):
        broken.append("a maturity amount empty or below 0")

    return broken


def row_shape(data, ctx, settings):
    """
    The rules every schedule keeps: filed after its period, no negative debt,
    and every maturity with an amount of 0 or more
    """
    for row in schedule_rows(data):
        broken = broken_shape(row)

        if broken:
            yield hit(
                f"{period_label(row)}: {', '.join(broken)}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def notes_coverage(data, ctx, settings):
    """
    Coverage is the notes' sum over the debt, so it exists exactly when
    there are notes, and far outside 1 means notes were missed or doubled
    """
    for row in schedule_rows(data):
        coverage = num(row.get("notes_coverage"))
        in_band = coverage is not None and NOTES_COVERAGE_LOW <= coverage <= NOTES_COVERAGE_HIGH

        if row.get("notes") and not in_band:
            yield hit(
                f"{period_label(row)}: notes_coverage {coverage} outside "
                f"{NOTES_COVERAGE_LOW} to {NOTES_COVERAGE_HIGH}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )

        elif not row.get("notes") and coverage is not None:
            yield hit(
                f"{period_label(row)}: notes_coverage {coverage} with no notes",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def schedule_vs_debt(data, ctx, settings):
    """
    Long-term debt already holds its current portion, so the schedule,
    which is all of it falling due, cannot be far above it
    """
    for row in schedule_rows(data):
        debt = num(row.get("long_term_debt")) or 0
        scheduled = sum(
            num(item.get("amount")) or 0
            for item in maturities(row)
        )
        scheduled += num(row.get("due_after_year_5")) or 0

        if debt > 0 and scheduled > debt * settings["max_ratio"]:
            yield hit(
                f"{period_label(row)}: maturities sum to {scheduled:,.0f}, "
                f"{scheduled / debt:.1f}x the debt {debt:,.0f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def vs_financials(data, ctx, settings):
    """
    Long-term debt here comes from the same filing as the financials' total
    debt, so far above it one of them was misread
    """
    for kind in ("annual", "quarterly"):
        total_debt = {
            period_key(row): num(row.get("total_debt"))
            for row in data[f"financials_{kind}"]
        }

        for row in data[kind]:
            long_term = num(row.get("long_term_debt"))
            financials = total_debt.get(period_key(row))

            if not long_term or not financials or financials <= 0:
                continue

            if long_term > financials * settings["max_ratio"]:
                yield hit(
                    f"{period_label(row)}: long-term debt {long_term:,.0f} is "
                    f"{long_term / financials:.1f}x the financials' total debt {financials:,.0f}",
                    symbol=row["symbol"],
                    date=str(row["period_end"]),
                )


def has_first_year(row: dict) -> bool:
    """
    A 10-K's first bucket is the year after the one it closes. A 10-Q has
    the rest of the current year, or starts at the current year itself
    """
    year = row.get("fiscal_year") or 0
    first_years = {year, year + 1} if row.get("fiscal_period") else {year + 1}

    return any(
        item.get("remainder_of_year") or item.get("fiscal_year") in first_years
        for item in maturities(row)
    )


def first_year_bucket(data, ctx, settings):
    """
    Filers leave out a year with nothing due (META's 2024 schedule starts
    at 2027), so a missing first year is only wrong when the balance sheet
    shows debt due within the year, which the pipeline puts there itself
    """
    for row in schedule_rows(data):
        current = num(row.get("current_portion")) or 0

        if maturities(row) and current > 0 and not has_first_year(row):
            yield hit(
                f"{period_label(row)}: current portion {current:,.0f} "
                f"but no first-year amount in the schedule",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


DEBT_RULES = (
    Rule("row_shape", SCHEDULES, row_shape, FAIL, tables=TABLES),
    Rule("notes_coverage", SCHEDULES, notes_coverage, FAIL, tables=TABLES),
    Rule(
        "schedule_vs_debt",
        SCHEDULES,
        schedule_vs_debt,
        WARN,
        {"max_ratio": Setting(2.0, 1.0, 100.0)},
        tables=TABLES,
    ),
    Rule(
        "vs_financials",
        WITH_FINANCIALS,
        vs_financials,
        INFO,
        {"max_ratio": Setting(1.5, 1.0, 100.0)},
        tables=TABLES,
    ),
    Rule("first_year_bucket", SCHEDULES, first_year_bucket, INFO, tables=TABLES),
)

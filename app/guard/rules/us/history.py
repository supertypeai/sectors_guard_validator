from datetime import timedelta
from operator import itemgetter

from ...core import Load, Setting
from ..common import day, group, num
from .shared import active_symbols, fiscal_label

import math

INCOME_KEYS = (
    "revenue",
    "cost_of_revenue",
    "gross_profit",
    "operating_income",
    "net_income",
    "net_income_common_stock",
    "pretax_income",
    "income_tax_expense",
    "interest_expense",
    "earnings_per_share",
    "earnings_per_share_diluted",
    "weighted_average_shares",
    "weighted_average_shares_diluted",
)
BALANCE_KEYS = (
    "total_assets",
    "current_assets",
    "non_current_assets",
    "current_liabilities",
    "shareholders_equity",
    "total_debt",
    "accounts_receivable",
    "inventory",
    "preferred_stock",
    "minority_interest",
    "shares_outstanding",
    "cash_and_equivalents",
    "short_term_investments",
)
CASH_FLOW_KEYS = (
    "operating_cash_flow",
    "net_cash_from_investing",
    "net_cash_from_financing",
    "effect_of_exchange_rate_changes",
    "change_in_cash",
    "free_cash_flow",
    "dividends_paid",
    "share_repurchases",
    "share_based_compensation",
    "stock_issued",
    "depreciation_amortization",
)
SECTIONS = {
    "income_statement": INCOME_KEYS,
    "balance_sheet": BALANCE_KEYS,
    "cash_flow": CASH_FLOW_KEYS,
}

# Two period ends this many days apart are a year apart, the window the
# metrics views use, which leaves room for 52 and 53-week years
YEAR_APART = (340, 390)
# The first and the last of four back-to-back quarters
FOUR_QUARTERS_APART = (250, 300)

# A finding older than this is history nobody will act on. Four quarters and
# a filing season, so the last closed year is still reported.
REPORT_DAYS = Setting(
    400,
    30,
    3000,
    help="Only periods that ended within this many days are reported",
)


def history_columns(base: str) -> str:
    keys = [
        f"{key}:{column}->{key}"
        for column, names in SECTIONS.items()
        for key in names
    ]

    return ",".join([base, *keys])


# No window: a company is judged against its whole stored history, and only
# its recent periods are reported
ANNUAL_HISTORY = Load(
    "us_financials_annual",
    history_columns("symbol,period_end,fiscal_year,filing_date"),
)
QUARTERLY_HISTORY = Load(
    "us_financials_quarterly",
    history_columns("symbol,period_end,fiscal_year,filing_date,fiscal_period"),
)


def by_company(rows: list[dict], companies: list[dict]) -> dict:
    """
    Each active company's periods, oldest first. Companies that left the
    indexes keep their old rows, which no run corrects any more
    """
    active = active_symbols(companies)

    return {
        symbol: sorted(periods, key=itemgetter("period_end"))
        for symbol, periods in sorted(group(rows).items())
        if symbol in active
    }


def is_reported(row: dict, ctx, settings: dict) -> bool:
    oldest = ctx.today - timedelta(days=settings["report_days"])

    return day(row["period_end"]) >= oldest


def days_between(earlier: dict, later: dict) -> int:
    return (day(later["period_end"]) - day(earlier["period_end"])).days


def is_within(days: int, allowed: tuple) -> bool:
    lowest, highest = allowed

    return lowest <= days <= highest


def values_of(rows: list[dict], field: str) -> list:
    return [
        num(row.get(field))
        for row in rows
    ]


def dated_path(rows: list[dict], texts: list[str]) -> str:
    """
    Each figure with its own quarter and date, as a row of bare numbers does
    not say which quarter each one belongs to
    """
    return " -> ".join(
        f"{text} ({fiscal_label(row)}, {row['period_end']})"
        for row, text in zip(rows, texts)
    )


def all_positive(values: list) -> bool:
    return all(
        value is not None and value > 0
        for value in values
    )


def times_apart(first: float, second: float) -> float:
    """
    How many times apart two positive values are, whichever is larger, so
    halving and doubling count the same
    """
    return max(first, second) / min(first, second)


def is_spike(
    before: float | None,
    value: float | None,
    after: float | None,
    ratio: float,
    neighbours: float,
) -> bool:
    """
    A value far off both its neighbours while they agree with each other. A
    real change stays, a misread figure comes back the next quarter.
    """
    if not all_positive([before, value, after]):
        return False

    if times_apart(before, after) >= neighbours:
        return False

    return min(times_apart(before, value), times_apart(value, after)) > ratio


def is_seasonal(values: list, index: int) -> bool:
    """
    The same swing in the same quarter a year away is the company's
    calendar, such as a tax preparer's spring
    """
    rising = values[index] > values[index - 1]

    for other in (index - 4, index + 4):
        if not 1 <= other < len(values):
            continue

        previous, there = values[other - 1], values[other]

        if not all_positive([previous, there]):
            continue

        if (there > previous) == rising and times_apart(previous, there) > 1.5:
            return True

    return False


def log_or_none(value: float | None) -> float | None:
    return math.log(value) if value and value > 0 else None

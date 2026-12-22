from ....core.severity import WARN
from ...core import Rule, Setting
from ..common import hit, num
from .financials import EPS_ROUNDING
from .history import (
    ANNUAL_HISTORY,
    FOUR_QUARTERS_APART,
    QUARTERLY_HISTORY,
    REPORT_DAYS,
    by_company,
    days_between,
    is_reported,
    is_within,
    values_of,
)
from .shared import COMPANIES, PERIOD_END_DAYS, period_label, skip_setting, skipped

# A year and its Q4 share one balance sheet
SAME_DATE_FIELDS = (
    "shares_outstanding",
    "shareholders_equity",
    "total_debt",
    "total_assets",
    "accounts_receivable",
)
# Four quarters add up to their year. Profit and cash can land near zero, so
# they are allowed a part of the year's revenue as well.
SUMMED_FIELDS = {
    "revenue": 0.0,
    "net_income": 0.01,
    "operating_income": 0.01,
    "operating_cash_flow": 0.01,
}
CASH_FLOW_PARTS = (
    "operating_cash_flow",
    "net_cash_from_investing",
    "net_cash_from_financing",
)

# Beyond these the older, wider rules (eps_reconcile, shares_vs_weighted)
# report the row, so it is not reported twice
EPS_WIDE = 0.5
SHARES_WIDE = 3.0


def reported_statements(data: dict, ctx, settings: dict):
    skip = skipped(settings)

    for kind in ("annual", "quarterly"):
        for rows in by_company(data[kind], data["companies"]).values():
            for row in rows:
                if row["symbol"] not in skip and is_reported(row, ctx, settings):
                    yield row


def one_per_company(found: list[tuple]):
    """
    A line read wrong is wrong in every period, so a company gets one finding
    with its newest period, which stays the same finding next quarter
    """
    by_symbol: dict = {}

    for row, message in found:
        by_symbol.setdefault(row["symbol"], []).append((row, message))

    for symbol, items in sorted(by_symbol.items()):
        row, message = max(items, key=newest_first)
        others = f" ({len(items)} periods)" if len(items) > 1 else ""

        yield hit(f"{period_label(row)}: {message}{others}", symbol=symbol)


def newest_first(item: tuple) -> str:
    row, message = item

    return row["period_end"]


def field_hit(row: dict, message: str, field: str) -> dict:
    return hit(
        f"{period_label(row)}: {field} is {message}",
        symbol=row["symbol"],
        date=row["period_end"],
        field=field,
    )


def annual_vs_q4(data, ctx, settings):
    """
    The annual row and the Q4 row of one date hold the same balance sheet, so
    two values mean one of them was read from another filing or another line
    """
    quarters = {
        (row["symbol"], row["period_end"]): row
        for row in data["quarterly"]
    }

    for rows in by_company(data["annual"], data["companies"]).values():
        for year in rows:
            quarter = quarters.get((year["symbol"], year["period_end"]))

            if quarter is None or not is_reported(year, ctx, settings):
                continue

            for field in SAME_DATE_FIELDS:
                annual, fourth = num(year.get(field)), num(quarter.get(field))

                if not annual or not fourth:
                    continue

                if abs(annual / fourth - 1) > settings["tolerance"]:
                    yield field_hit(
                        quarter,
                        f"{fourth:,.0f} in the quarterly row and "
                        f"{annual:,.0f} in the annual one",
                        field,
                    )


def quarters_of(year: dict, quarters: list[dict]) -> list[dict]:
    """
    The four back-to-back quarters that end with the year, or none when one
    is missing
    """
    longest = FOUR_QUARTERS_APART[1]
    held = [
        quarter
        for quarter in quarters
        if -PERIOD_END_DAYS <= days_between(quarter, year) < longest
    ]

    if len(held) != 4:
        return []

    if abs(days_between(held[-1], year)) > PERIOD_END_DAYS:
        return []

    return held if is_within(days_between(held[0], held[-1]), FOUR_QUARTERS_APART) else []


def quarters_vs_year(data, ctx, settings):
    """
    Four quarters that do not add up to their year mean one was misread, or
    the year was restated and its quarters were not
    """
    quarters = by_company(data["quarterly"], data["companies"])

    for symbol, years in by_company(data["annual"], data["companies"]).items():
        for year in years:
            revenue = num(year.get("revenue"))

            if not revenue or not is_reported(year, ctx, settings):
                continue

            held = quarters_of(year, quarters.get(symbol, []))

            for field, revenue_part in SUMMED_FIELDS.items():
                whole, parts = num(year.get(field)), values_of(held, field)

                if whole is None or not parts or None in parts:
                    continue

                allowed = max(
                    settings["tolerance"] * abs(whole),
                    revenue_part * abs(revenue),
                )

                if abs(sum(parts) - whole) > allowed:
                    yield field_hit(
                        year,
                        f"{whole:,.0f}, its four quarters add up to {sum(parts):,.0f}",
                        field,
                    )


def assets_vs_parts(data, ctx, settings):
    """
    Current and non-current assets make up total assets, so a gap means one
    of the three was read from another line
    """
    found = []

    for row in reported_statements(data, ctx, settings):
        total = num(row.get("total_assets"))
        parts = values_of([row], "current_assets") + values_of([row], "non_current_assets")

        if not total or None in parts:
            continue

        if abs(sum(parts) - total) > settings["tolerance"] * abs(total):
            message = (
                f"total assets {total:,.0f}, current plus non-current is {sum(parts):,.0f}"
            )
            found.append((row, message))

    yield from one_per_company(found)


def gross_profit_parts(data, ctx, settings):
    """
    Gross profit is revenue less the cost of revenue
    """
    found = []

    for row in reported_statements(data, ctx, settings):
        revenue = num(row.get("revenue"))
        cost = num(row.get("cost_of_revenue"))
        gross_profit = num(row.get("gross_profit"))

        if not revenue or None in (cost, gross_profit):
            continue

        if abs(revenue - cost - gross_profit) > settings["tolerance"] * abs(revenue):
            message = (
                f"gross profit {gross_profit:,.0f}, revenue less its cost is "
                f"{revenue - cost:,.0f}"
            )
            found.append((row, message))

    yield from one_per_company(found)


def cash_flow_adds_up(data, ctx, settings):
    """
    Operating, investing and financing cash flows and the currency effect
    make up the change in cash. The gap is judged against total assets, as
    the change itself can be near zero.
    """
    found = []

    for row in reported_statements(data, ctx, settings):
        assets = num(row.get("total_assets"))
        change = num(row.get("change_in_cash"))
        parts = [
            num(row.get(field))
            for field in CASH_FLOW_PARTS
        ]

        if not assets or change is None or None in parts:
            continue

        total = sum(parts) + (num(row.get("effect_of_exchange_rate_changes")) or 0)

        if abs(total - change) > settings["tolerance"] * abs(assets):
            message = (
                f"change in cash {change:,.0f}, its parts add up to {total:,.0f}"
            )
            found.append((row, message))

    yield from one_per_company(found)


def common_income(row: dict) -> float | None:
    """
    Income left for common shareholders, as the metrics views take it: net
    income where the tagged figure is far from EPS times shares and net
    income is close (LUV 2022)
    """
    common, net_income = num(row.get("net_income_common_stock")), num(row.get("net_income"))

    if common is None or net_income is None:
        return net_income if common is None else common

    implied = (num(row.get("earnings_per_share")) or 0) * (
        num(row.get("weighted_average_shares")) or 0
    )

    if not implied:
        return common

    is_common_off = abs(common - implied) > 0.5 * abs(implied)
    is_net_close = abs(net_income - implied) <= 0.25 * abs(implied)

    return net_income if is_common_off and is_net_close else common


def eps_close(data, ctx, settings):
    """
    EPS times the weighted shares lands within a tenth of income at nearly
    every company, so a wider gap is a wrong share count, EPS or income
    """
    found = []

    for row in reported_statements(data, ctx, settings):
        eps = num(row.get("earnings_per_share"))
        weighted = num(row.get("weighted_average_shares"))
        income = common_income(row)

        if not eps or not weighted or not income:
            continue

        gap = abs(eps * weighted - income)
        # Two cents a share, as a restated share count moves EPS by a cent
        allowed = max(
            settings["tolerance"] * abs(income),
            4 * EPS_ROUNDING * abs(weighted),
        )

        if allowed < gap <= max(EPS_WIDE * abs(income), allowed):
            message = (
                f"EPS {eps:g} x {weighted:,.0f} shares is {eps * weighted / income:.2f}x "
                f"income {income:,.0f}"
            )
            found.append((row, message))

    yield from one_per_company(found)


def shares_near_weighted(data, ctx, settings):
    """
    The count at the period end sits close to the period's average unless
    shares were issued or bought back at scale
    """
    found = []

    for row in reported_statements(data, ctx, settings):
        shares = num(row.get("shares_outstanding"))
        weighted = num(row.get("weighted_average_shares"))

        if not shares or not weighted or min(shares, weighted) <= 0:
            continue

        times = max(shares, weighted) / min(shares, weighted)

        if settings["max_ratio"] < times <= SHARES_WIDE:
            message = (
                f"{shares:,.0f} shares outstanding, {shares / weighted:.2f}x the "
                f"weighted average {weighted:,.0f}"
            )
            found.append((row, message))

    yield from one_per_company(found)


STATEMENTS = {
    "annual": ANNUAL_HISTORY,
    "quarterly": QUARTERLY_HISTORY,
    "companies": COMPANIES,
}
TABLES = ("us_financials_annual", "us_financials_quarterly")


def agreement_rule(name: str, find, **settings) -> Rule:
    return Rule(
        name,
        STATEMENTS,
        find,
        WARN,
        {**settings, "report_days": REPORT_DAYS},
        tables=TABLES,
    )


FINANCIAL_AGREEMENT_RULES = (
    agreement_rule("annual_vs_q4", annual_vs_q4, tolerance=Setting(0.05, 0.0, 1.0)),
    agreement_rule("quarters_vs_year", quarters_vs_year, tolerance=Setting(0.03, 0.0, 1.0)),
    agreement_rule("assets_vs_parts", assets_vs_parts, tolerance=Setting(0.01, 0.0, 1.0)),
    agreement_rule(
        "gross_profit_parts",
        gross_profit_parts,
        tolerance=Setting(0.02, 0.0, 1.0),
        # Altria takes excise taxes off revenue as well as its costs
        skip_symbols=skip_setting(("MO",)),
    ),
    agreement_rule("cash_flow_adds_up", cash_flow_adds_up, tolerance=Setting(0.02, 0.0, 1.0)),
    agreement_rule(
        "eps_close",
        eps_close,
        tolerance=Setting(0.1, 0.01, 0.5),
        # Visa's income is spread over three share classes, its count is Class A's
        skip_symbols=skip_setting(("V",)),
    ),
    agreement_rule(
        "shares_near_weighted",
        shares_near_weighted,
        max_ratio=Setting(1.25, 1.01, 3.0),
    ),
)

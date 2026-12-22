from datetime import timedelta
from operator import itemgetter
from statistics import mean, stdev

from ..common import day, num
from .metric_formulas import (
    UP_C_COMPANIES,
    CompanyPeriods,
    capped,
    common_equity_of,
    growth,
    peg_of,
    ratio,
    rounded,
)

# The formulas of sectors_us_pipeline's sql/us_metrics.sql that rest on the
# daily prices. A change to a formula there has to be made here as well.

# The market cap can be known a few days before the latest close's own
MARKET_CAP_DAYS = 3
YEAR_DAYS = 365
# Older figures no longer value a company
FIGURES_DAYS = 500
CHANGE_DAYS = (7, 14, 30)
# A period is priced at the last close within this many days before its end
PRICE_DAYS = 10
# How long after the period end its own report's share count can arrive
SETTLED_DAYS = 120

UP_C_DAILY_COLUMNS = (
    "pe_ttm",
    "pb_mrq",
    "peg_ratio",
    "enterprise_value",
    "enterprise_to_revenue",
    "enterprise_to_ebitda",
)


def days_before(date_text: str, days: int) -> str:
    return (day(date_text) - timedelta(days=days)).isoformat()


def last_with(prices: list[dict], field: str, until: str, since: str = "") -> dict:
    """
    The newest day in the window that has the field, as a close can come
    without a market cap
    """
    return next(
        (
            row
            for row in reversed(prices)
            if since <= row["date"] <= until and row[field] is not None
        ),
        {},
    )


def month_start_year_ago(date_text: str) -> str:
    latest = day(date_text)

    return latest.replace(year=latest.year - 1, day=1).isoformat()


def difference(value: float | None, prior: float | None) -> float | None:
    return None if value is None or prior is None else value - prior


def risk_of(prices: list[dict], latest: str) -> dict:
    """
    The deepest fall from a running high, and how widely the close spread
    around its average, over the year to the latest close
    """
    year_ago = days_before(latest, YEAR_DAYS)
    closes = [
        num(row["close"])
        for row in prices
        if year_ago < row["date"] <= latest and (num(row["close"]) or 0) > 0
    ]
    high = deepest = 0.0

    for close in closes:
        high = max(high, close)
        deepest = min(deepest, close / high - 1)

    return {
        "max_drawdown": rounded(deepest),
        "rsd_close": rounded(stdev(closes) / mean(closes)) if len(closes) > 1 else None,
    }


def price_columns(prices: list[dict], latest: str) -> dict:
    today = last_with(prices, "close", latest)
    close = num(today.get("close"))
    previous = last_with(prices, "close", days_before(latest, 1))
    year_ago = last_with(prices, "close", days_before(latest, YEAR_DAYS))
    market_cap = num(
        last_with(
            prices,
            "market_cap",
            latest,
            days_before(latest, MARKET_CAP_DAYS),
        ).get("market_cap")
    )
    cap_year_ago = last_with(prices, "market_cap", month_start_year_ago(latest))
    found = {
        "latest_close": close,
        "latest_m1_close": num(previous.get("close")),
        "daily_close_change": growth(close, num(previous.get("close"))),
        "price_change_365_days": growth(close, num(year_ago.get("close"))),
        "market_cap": market_cap,
        "yearly_mcap_chg": growth(market_cap, num(cap_year_ago.get("market_cap"))),
        **risk_of(prices, latest),
    }

    for days in CHANGE_DAYS:
        before = last_with(prices, "close", days_before(latest, days))
        cap_before = num(before.get("market_cap"))

        found[f"price_change_{days}_days"] = growth(close, num(before.get("close")))
        found[f"mcap_change_{days}_days"] = growth(market_cap, cap_before)
        found[f"mcap_delta_{days}_days"] = difference(market_cap, cap_before)

    return found


def newest_figures(periods: list[CompanyPeriods], latest: str) -> tuple | None:
    """
    The newest period filed before the latest close. The year comes before
    its own fourth quarter, which ends on the same day.
    """
    oldest = days_before(latest, FIGURES_DAYS)
    filed = [
        (row["period_end"], company.kind == "annual", index, company)
        for company in periods
        for index, row in enumerate(company.flows)
        if row["period_end"] >= oldest and row["filing_date"] and row["filing_date"] < latest
    ]

    if not filed:
        return None

    _, _, index, company = max(filed, key=itemgetter(0, 1))

    return company, index


def valuation_columns(market_cap: float | None, figures: tuple | None) -> dict:
    columns = dict.fromkeys(
        (
            *UP_C_DAILY_COLUMNS,
            "ps_ttm",
            "pcf_ttm",
            "free_cash_flow_yield",
            "dividend_yield",
        )
    )

    if figures is None:
        return columns

    company, index = figures
    row = company.flows[index]
    year = company.year_flows(index)
    claims = company.net_claims(row)
    dividends = year["dividends_paid"]
    price_to_earnings = ratio(market_cap, year["common_income"])
    value = None

    if market_cap is not None and claims is not None:
        value = round(market_cap + claims, 2)

    positive_value = value if value and value > 0 else None

    return {
        "enterprise_value": value,
        "pe_ttm": capped(price_to_earnings),
        "pb_mrq": capped(ratio(market_cap, common_equity_of(company.sheet(row)))),
        "ps_ttm": capped(ratio(market_cap, year["revenue"])),
        "pcf_ttm": capped(ratio(market_cap, year["operating_cash_flow"])),
        "peg_ratio": capped(peg_of(price_to_earnings, company.year_eps_growth(index))),
        "enterprise_to_revenue": capped(ratio(positive_value, year["revenue"])),
        "enterprise_to_ebitda": capped(ratio(positive_value, year["ebitda"])),
        "free_cash_flow_yield": capped(ratio(year["free_cash_flow"], market_cap)),
        "dividend_yield": capped(
            ratio(None if dividends is None else abs(dividends), market_cap)
        ),
    }


def expected_daily(view: dict, prices: list[dict], periods: list[CompanyPeriods]) -> dict:
    """
    What the daily view should hold as of the close it was refreshed on. A
    view that is behind the newest price is left to the fresh rule.
    """
    latest = view["latest_close_date"]
    found = price_columns(prices, latest)
    found.update(
        valuation_columns(
            found["market_cap"],
            newest_figures(periods, latest),
        )
    )

    if view["symbol"] in UP_C_COMPANIES:
        for field in UP_C_DAILY_COLUMNS:
            del found[field]

    return found


def period_market_cap(period_end: str, sheet: dict, prices: list[dict]) -> float | None:
    """
    The market cap at the last close of the period. When the period's own
    report shows that the share count had already moved by over a tenth, it
    is scaled to that report's count.
    """
    priced = last_with(prices, "close", period_end, days_before(period_end, PRICE_DAYS))
    market_cap = num(priced.get("market_cap"))
    counted = num(priced.get("shares_outstanding"))
    reported = num(sheet.get("shares_outstanding"))

    if market_cap is None or not counted or not reported or reported <= 0:
        return market_cap

    until = days_before(period_end, -SETTLED_DAYS)
    settled = next(
        (
            num(row["shares_outstanding"])
            for row in prices
            if period_end < row["date"] <= until
            and (num(row["shares_outstanding"]) or 0) > 0
            and abs(num(row["shares_outstanding"]) / reported - 1) <= 0.05
        ),
        None,
    )

    if settled and abs(counted / settled - 1) > 0.10:
        return round(market_cap * settled / counted)

    return market_cap

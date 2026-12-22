from operator import itemgetter

from ....core.severity import FAIL, INFO, WARN
from ...core import Load, Rule, Setting
from ..common import group, hit, latest_by, num
from .daily_formulas import PRICE_DAYS, days_before, expected_daily, period_market_cap
from .history import (
    ANNUAL_HISTORY,
    QUARTERLY_HISTORY,
    REPORT_DAYS,
    by_company,
    dated_path,
    is_reported,
    is_seasonal,
    is_spike,
    values_of,
)
from .metric_formulas import CompanyPeriods, has_income
from .prices import RECENT_PRICES
from .shared import COMPANIES, SPREAD, active_symbols, period_label, spread

# Ratios that move slowly, so one that doubles for a single quarter and
# comes back rests on a misread figure
STEADY_RATIOS = (
    "market_cap",
    "enterprise_value",
    "price_to_earnings_ratio",
    "price_to_book_ratio",
    "price_to_sales_ratio",
    "enterprise_value_to_ebitda_ratio",
    "enterprise_value_to_revenue_ratio",
    "return_on_equity",
    "return_on_assets",
    "return_on_invested_capital",
    "asset_turnover",
    "inventory_turnover",
    "receivables_turnover",
    "days_sales_outstanding",
    "operating_cycle",
    "working_capital_turnover",
    "current_ratio",
    "quick_ratio",
    "operating_cash_flow_ratio",
    "debt_to_equity",
    "debt_to_assets",
    "book_value_per_share",
)
# Can be zero or negative, so they are judged in points and not in times
MARGINS = (
    "gross_margin",
    "operating_margin",
    "net_margin",
)
# These swing too much to be judged by their own history, so only the
# recalculation covers them
SWINGING = (
    "earnings_per_share",
    "free_cash_flow_per_share",
    "free_cash_flow_yield",
    "payout_ratio",
    "peg_ratio",
    "interest_coverage",
    "cash_ratio",
    "revenue_growth",
    "earnings_growth",
    "book_value_growth",
    "earnings_per_share_growth",
    "free_cash_flow_growth",
    "operating_income_growth",
    "ebitda_growth",
)
# The daily view's valuation columns beside the quarterly view's
SAME_VALUATION = {
    "pe_ttm": "price_to_earnings_ratio",
    "ps_ttm": "price_to_sales_ratio",
    "pb_mrq": "price_to_book_ratio",
}

METRIC_COLUMNS = ",".join(
    (
        "symbol",
        "period_end",
        "fiscal_year",
        *STEADY_RATIOS,
        *MARGINS,
        *SWINGING,
    )
)

# Every column of the daily view that comes from a price or a statement.
# forward_pe is always empty, as the pipeline has no analyst estimates.
DAILY_COLUMNS = (
    *SAME_VALUATION,
    "pcf_ttm",
    "enterprise_to_revenue",
    "enterprise_to_ebitda",
    "latest_close",
    "latest_m1_close",
    "daily_close_change",
    "price_change_7_days",
    "price_change_14_days",
    "price_change_30_days",
    "price_change_365_days",
    "market_cap",
    "max_drawdown",
    "rsd_close",
    "yearly_mcap_chg",
    "mcap_delta_7_days",
    "mcap_delta_14_days",
    "mcap_delta_30_days",
    "mcap_change_7_days",
    "mcap_change_14_days",
    "mcap_change_30_days",
    "peg_ratio",
    "enterprise_value",
    "free_cash_flow_yield",
    "dividend_yield",
)

DAILY = Load(
    "us_metrics_daily",
    ",".join(
        (
            "symbol",
            "latest_close_date",
            "financials_period_end",
            *DAILY_COLUMNS,
        )
    ),
)
ANNUAL_METRICS = Load("us_metrics_annual", METRIC_COLUMNS)
QUARTERLY_METRICS = Load("us_metrics_quarterly", f"{METRIC_COLUMNS},fiscal_period")

# The yearly market cap change starts at the first of the month a year
# before, up to 396 days back, and that day can be a holiday
YEAR_PRICES = Load(
    "us_daily_data",
    "symbol,date,close,market_cap,shares_outstanding",
    "date",
    days=420,
    scoped=False,
)

VIEWS = {
    "annual_metrics": ANNUAL_METRICS,
    "quarterly_metrics": QUARTERLY_METRICS,
}
FINANCIALS = {
    "annual": ANNUAL_HISTORY,
    "quarterly": QUARTERLY_HISTORY,
}

# The views start here, a year after the financials do
FIRST_PERIOD = "2021-01-01"

# Rounding in the views, and in numbers near zero
RECALCULATED_RELATIVE = 0.001
RECALCULATED_ABSOLUTE = 0.00002


def fresh(data, ctx, settings):
    """
    The views are refreshed after the daily prices land, so a company whose
    metrics rest on an older close than its newest price was not refreshed
    """
    newest_price = latest_by(data["prices"])
    behind = [
        (
            row["symbol"],
            f"{row['symbol']}: daily metrics are as of {row['latest_close_date']}, "
            f"its newest price is {newest_price[row['symbol']]}",
        )
        for row in sorted(data["daily"], key=itemgetter("symbol"))
        if row["symbol"] in newest_price
        and str(row["latest_close_date"]) < str(newest_price[row["symbol"]])
    ]

    yield from spread(behind, settings, "us_metrics_daily", "older than the newest price")


def missing_rows(data, ctx, settings):
    """
    Every active company has a daily row, and every period with an income
    statement has a metrics row. One finding per company.
    """
    active = active_symbols(data["companies"])
    with_daily = {
        row["symbol"]
        for row in data["daily"]
    }
    missing = {
        symbol: ["no daily row"]
        for symbol in active - with_daily
    }

    for kind in FINANCIALS:
        held = {
            (row["symbol"], row["period_end"])
            for row in data[f"{kind}_metrics"]
        }

        for row in data[kind]:
            symbol, period_end = row["symbol"], row["period_end"]

            if symbol not in active or period_end < FIRST_PERIOD or not has_income(row):
                continue

            if (symbol, period_end) not in held:
                missing.setdefault(symbol, []).append(f"no {kind} row for {period_end}")

    messages = [
        (symbol, f"{symbol}: metrics have {', '.join(gaps[:3])} ({len(gaps)} missing)")
        for symbol, gaps in sorted(missing.items())
    ]

    yield from spread(messages, settings, "us_metrics", "rows missing")


def daily_vs_quarterly(data, ctx, settings):
    """
    Both views value the same quarter, so their P/E, P/S and P/B differ only
    by how far the market cap moved since the quarter ended
    """
    newest = {
        symbol: max(rows, key=itemgetter("period_end"))
        for symbol, rows in group(data["quarterly_metrics"]).items()
    }

    for daily in sorted(data["daily"], key=itemgetter("symbol")):
        quarter = newest.get(daily["symbol"])

        if quarter is None or quarter["period_end"] != daily["financials_period_end"]:
            continue

        cap_now, cap_then = num(daily["market_cap"]), num(quarter["market_cap"])

        if not cap_now or not cap_then:
            continue

        for daily_field, quarterly_field in SAME_VALUATION.items():
            now, then = num(daily[daily_field]), num(quarter[quarterly_field])

            if not now or not then:
                continue

            gap = (now / then) / (cap_now / cap_then) - 1

            if abs(gap) > settings["tolerance"]:
                yield hit(
                    f"{daily['symbol']}: {daily_field} is {now:.2f} in the daily view and "
                    f"{then:.2f} at {quarter['period_end']}, {gap:+.0%} apart after the "
                    f"market cap change",
                    symbol=daily["symbol"],
                    field=daily_field,
                )


def metric_rows(data: dict, ctx, settings: dict):
    for kind in FINANCIALS:
        for row in data[f"{kind}_metrics"]:
            if is_reported(row, ctx, settings):
                yield f"us_metrics_{kind}", row


def gross_margin_above_100(data, ctx, settings):
    """
    Gross profit is part of revenue, so a gross margin above 100% has a cost
    of revenue with the wrong sign or a revenue that is too small
    """
    for table, row in metric_rows(data, ctx, settings):
        gross = num(row["gross_margin"])

        if gross is not None and gross > 1.001:
            yield hit(
                f"{period_label(row)}: gross margin is {gross:.1%}",
                symbol=row["symbol"],
                date=row["period_end"],
                table=table,
            )


def operating_above_gross(data, ctx, settings):
    """
    Operating costs come off gross profit, so an operating margin above the
    gross margin is a one-off gain or a gross profit that was misread
    """
    for table, row in metric_rows(data, ctx, settings):
        gross, operating = num(row["gross_margin"]), num(row["operating_margin"])

        if gross is None or operating is None:
            continue

        if operating > gross + settings["margin_points"]:
            yield hit(
                f"{period_label(row)}: operating margin {operating:.1%} is above "
                f"gross margin {gross:.1%}",
                symbol=row["symbol"],
                date=row["period_end"],
                table=table,
            )


def is_margin_spike(
    before: float | None,
    value: float | None,
    after: float | None,
    settings: dict,
) -> bool:
    if None in (before, value, after):
        return False

    if abs(before - after) >= settings["margin_neighbours"]:
        return False

    return min(abs(value - before), abs(value - after)) > settings["margin_points"]


def spikes_at(rows: list[dict], columns: dict, index: int, settings: dict) -> list[str]:
    around = rows[index - 1:index + 2]
    found = []

    for field, values in columns.items():
        before, value, after = values[index - 1:index + 2]

        if field in MARGINS:
            spiked = is_margin_spike(before, value, after, settings)

        else:
            spiked = is_spike(
                before,
                value,
                after,
                settings["ratio"],
                settings["neighbours"],
            ) and not is_seasonal(values, index)

        if spiked:
            texts = [
                f"{ratio:.4g}"
                for ratio in (before, value, after)
            ]

            found.append(f"{field} {dated_path(around, texts)}")

    return found


def ratio_spike(data, ctx, settings):
    """
    A slow ratio that is far off for one quarter and then returns. One
    finding per company and quarter, as one wrong input moves several ratios
    """
    for symbol, rows in by_company(data["quarterly_metrics"], data["companies"]).items():
        columns = {
            field: values_of(rows, field)
            for field in (*STEADY_RATIOS, *MARGINS)
        }

        for index in range(1, len(rows) - 1):
            if not is_reported(rows[index], ctx, settings):
                continue

            found = spikes_at(rows, columns, index, settings)

            if found:
                yield hit(
                    f"{period_label(rows[index])}: {', '.join(found)}",
                    symbol=symbol,
                    date=rows[index]["period_end"],
                )


def is_same(stored: float | None, expected: float | None) -> bool:
    if stored is None or expected is None:
        return stored is expected

    allowed = max(RECALCULATED_ABSOLUTE, RECALCULATED_RELATIVE * abs(expected))

    return abs(stored - expected) <= allowed


def differences(expected: dict, view: dict, label: str) -> list[str]:
    return [
        f"{label} {field} is {view[field]}, recalculated {value}"
        for field, value in expected.items()
        if not is_same(num(view[field]), value)
    ]


def company_periods(data: dict) -> dict:
    """
    Each active company's annual and quarterly periods, ready for the
    formulas
    """
    is_financial = {
        company["symbol"]: company["sector"] == "Financials"
        for company in data["companies"]
    }
    years = by_company(data["annual"], data["companies"])
    found: dict = {}

    for kind in FINANCIALS:
        for symbol, rows in by_company(data[kind], data["companies"]).items():
            found.setdefault(symbol, []).append(
                CompanyPeriods(
                    kind,
                    rows,
                    years.get(symbol, []),
                    is_financial[symbol],
                )
            )

    return found


def prices_by_company(prices: list[dict]) -> dict:
    return {
        symbol: sorted(rows, key=itemgetter("date"))
        for symbol, rows in group(prices).items()
    }


def recalculate(data, ctx, settings):
    """
    Every column is worked out again from the financials by the views' own
    formulas. One finding per company, as a broken formula or a half-done
    refresh hits them all.
    """
    views = {
        (kind, row["symbol"], row["period_end"]): row
        for kind in FINANCIALS
        for row in data[f"{kind}_metrics"]
    }
    prices = prices_by_company(data["prices"])
    first_priced = min(map(itemgetter("date"), data["prices"]))
    messages = []

    for symbol, companies in company_periods(data).items():
        found = []

        for company in companies:
            for index, row in enumerate(company.flows):
                period_end = row["period_end"]
                view = views.get((company.kind, symbol, period_end))

                if view is None:
                    continue

                expected = company.expected(index, view)

                # Older periods were priced before the loaded prices start
                if days_before(period_end, PRICE_DAYS) >= first_priced:
                    expected["market_cap"] = period_market_cap(
                        period_end,
                        company.sheet(row),
                        prices.get(symbol, []),
                    )

                found += differences(expected, view, f"{company.kind} {period_end}")

        if found:
            messages.append(
                (
                    symbol,
                    f"{symbol}: {len(found)} metrics differ from the financials, "
                    f"such as {found[-1]}",
                )
            )

    yield from spread(messages, settings, "us_metrics", "metrics differ from the financials")


def recalculate_daily(data, ctx, settings):
    """
    The daily view's columns are worked out again from a year of prices and
    the newest filed figures
    """
    prices = prices_by_company(data["prices"])
    periods = company_periods(data)
    messages = []

    for view in sorted(data["daily"], key=itemgetter("symbol")):
        symbol = view["symbol"]
        expected = expected_daily(view, prices.get(symbol, []), periods.get(symbol, []))
        found = differences(expected, view, view["latest_close_date"])

        if found:
            messages.append(
                (
                    symbol,
                    f"{symbol}: {len(found)} daily metrics differ from the prices and "
                    f"financials, such as {found[0]}",
                )
            )

    yield from spread(
        messages,
        settings,
        "us_metrics_daily",
        "daily metrics differ from the prices and financials",
    )


METRIC_TABLES = ("us_metrics_annual", "us_metrics_quarterly")

METRIC_RULES = (
    Rule(
        "fresh",
        {"daily": DAILY, "prices": RECENT_PRICES},
        fresh,
        FAIL,
        SPREAD,
    ),
    Rule(
        "missing_rows",
        {**VIEWS, **FINANCIALS, "daily": DAILY, "companies": COMPANIES},
        missing_rows,
        FAIL,
        SPREAD,
        tables=("us_metrics_daily", *METRIC_TABLES),
    ),
    Rule(
        "daily_vs_quarterly",
        {"daily": DAILY, "quarterly_metrics": QUARTERLY_METRICS},
        daily_vs_quarterly,
        WARN,
        {"tolerance": Setting(0.05, 0.0, 1.0)},
        tables=("us_metrics_daily", "us_metrics_quarterly"),
    ),
    Rule(
        "gross_margin_above_100",
        VIEWS,
        gross_margin_above_100,
        WARN,
        {"report_days": REPORT_DAYS},
        tables=METRIC_TABLES,
    ),
    Rule(
        "operating_above_gross",
        VIEWS,
        operating_above_gross,
        INFO,
        {
            "margin_points": Setting(0.02, 0.0, 1.0),
            "report_days": REPORT_DAYS,
        },
        tables=METRIC_TABLES,
    ),
    Rule(
        "ratio_spike",
        {"quarterly_metrics": QUARTERLY_METRICS, "companies": COMPANIES},
        ratio_spike,
        INFO,
        {
            "ratio": Setting(2.0, 1.1, 100.0),
            "neighbours": Setting(1.2, 1.0, 10.0),
            "margin_points": Setting(0.3, 0.01, 10.0),
            "margin_neighbours": Setting(0.05, 0.0, 1.0),
            "report_days": REPORT_DAYS,
        },
    ),
    Rule(
        "recalculate",
        {**VIEWS, **FINANCIALS, "prices": YEAR_PRICES, "companies": COMPANIES},
        recalculate,
        FAIL,
        SPREAD,
        tables=METRIC_TABLES,
    ),
    Rule(
        "recalculate_daily",
        {**FINANCIALS, "daily": DAILY, "prices": YEAR_PRICES, "companies": COMPANIES},
        recalculate_daily,
        FAIL,
        SPREAD,
        tables=("us_metrics_daily",),
    ),
)

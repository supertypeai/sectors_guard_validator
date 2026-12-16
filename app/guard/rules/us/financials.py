from datetime import timedelta
from operator import itemgetter

from ....core.severity import FAIL, INFO, WARN
from ...core import Load, Rule, Setting
from ..common import day, group, hit, num
from .shared import (
    COMPANIES,
    PERIOD_END_DAYS,
    RunLanded,
    active_symbols,
    period_label,
    skip_setting,
    skipped,
)

INCOME_KEYS = (
    "revenue",
    "gross_profit",
    "net_income",
    "net_income_common_stock",
    "earnings_per_share",
    "weighted_average_shares",
)
BALANCE_KEYS = (
    "total_assets",
    "total_liabilities",
    "shareholders_equity",
    "minority_interest",
    "total_debt",
    "short_term_debt",
    "long_term_debt",
    "shares_outstanding",
)
CASH_FLOW_KEYS = (
    "capex",
    "dividends_paid",
    "share_repurchases",
    "free_cash_flow",
    "operating_cash_flow",
)

# Stored as positive amounts paid out, so a negative one has its sign flipped
OUTFLOW_KEYS = (
    "capex",
    "dividends_paid",
    "share_repurchases",
)

QUARTERS = ("Q1", "Q2", "Q3", "Q4")

# Foreign filers send 20-F or 40-F years and only some 6-K quarters
FOREIGN_FILERS = ("ARM", "ASML", "CCEP", "FER", "NBIS", "PDD", "TRI")

# The 27 companies DATA_SCHEMA.md lists as carrying temporary equity
# (redeemable minority interests, convertible preferred) between
# liabilities and equity, which has no column there
TEMPORARY_EQUITY = (
    "ALAB",
    "APO",
    "ARES",
    "BE",
    "BEN",
    "BLK",
    "BX",
    "BXP",
    "COHR",
    "COIN",
    "CRWV",
    "DVA",
    "EXR",
    "HOOD",
    "HSIC",
    "KDP",
    "MAS",
    "MSTR",
    "OTIS",
    "RDDT",
    "RKLB",
    "SPCX",
    "SPGI",
    "TKO",
    "TROW",
    "UDR",
    "VST",
)

# EPS is filed in cents, so it can be half a cent off per share
EPS_ROUNDING = 0.005

# The filings run works Q4 out as the year minus Q1 to Q3 only when Q4
# lands between these multiples of the average earlier quarter
Q4_TO_AVERAGE = (0.25, 4.0)

# Identities are allowed this much, or this many dollars, off
IDENTITY_RELATIVE = 0.01
IDENTITY_ABSOLUTE = 1e6


def json_columns(base: str) -> str:
    """
    Values sit inside JSONB columns, so a load names only the keys a rule
    reads instead of whole statements
    """
    sections = (
        ("income_statement", INCOME_KEYS),
        ("balance_sheet", BALANCE_KEYS),
        ("cash_flow", CASH_FLOW_KEYS),
    )
    keys = [
        f"{key}:{column}->{key}"
        for column, names in sections
        for key in names
    ]

    return ",".join([base, *keys])


ANNUAL = Load(
    "us_financials_annual",
    json_columns("symbol,period_start,period_end,fiscal_year,filing_date"),
    "period_end",
    days=800,
    sweep_days=2200,
)
# The same window as the years, so a year's quarters are read with it
QUARTERLY = Load(
    "us_financials_quarterly",
    json_columns("symbol,period_end,fiscal_year,fiscal_period,filing_date"),
    "period_end",
    days=800,
    sweep_days=2200,
)
ANNUAL_ENDS = Load("us_financials_annual", "symbol,period_end")
QUARTER_ENDS = Load("us_financials_quarterly", "symbol,period_end")

STATEMENTS = {
    "annual": ANNUAL,
    "quarterly": QUARTERLY,
}


def statement_rows(data: dict) -> list[dict]:
    return [
        *data["annual"],
        *data["quarterly"],
    ]


def off_by(value: float, expected: float) -> bool:
    allowed = max(abs(expected) * IDENTITY_RELATIVE, IDENTITY_ABSOLUTE)

    return abs(value - expected) > allowed


def newest_end(rows: list[dict]) -> dict:
    newest = {}

    for row in rows:
        found = day(row["period_end"])

        if found and (row["symbol"] not in newest or found > newest[row["symbol"]]):
            newest[row["symbol"]] = found

    return newest


def stale_reports(data, ctx, settings):
    """
    A company that stopped getting new quarters means the filings run
    misses its 10-Qs. Foreign filers send no quarters, so their newest
    year is checked instead
    """
    newest_quarter = newest_end(data["quarter_ends"])
    newest_year = newest_end(data["annual_ends"])
    years_only = skipped(settings, "annual_only_symbols")

    for symbol in sorted(active_symbols(data["companies"])):
        if symbol in newest_quarter and symbol not in years_only:
            kind, newest = "quarter", newest_quarter[symbol]
            limit = settings["max_quarter_age_days"]

        elif symbol in newest_year:
            kind, newest = "year", newest_year[symbol]
            limit = settings["max_year_age_days"]

        else:
            continue

        age = (ctx.today - newest).days

        if age > limit:
            yield hit(
                f"{symbol}: newest {kind} ends {newest}, {age} days ago (allowed {limit})",
                symbol=symbol,
                date=newest.isoformat(),
            )


def filing_before_period(data, ctx, settings):
    """
    A report is filed after its period ends, so an earlier filing date was
    read from another filing
    """
    for row in statement_rows(data):
        if row.get("filing_date") and str(row["filing_date"]) < str(row["period_end"]):
            yield hit(
                f"{period_label(row)}: filed {row['filing_date']}, before its period ends",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def fiscal_year_label(data, ctx, settings):
    """
    The fiscal year label sits within a year of the period end, so a label
    further off was read for another period
    """
    for row in statement_rows(data):
        period_end = day(row["period_end"])

        if period_end and row.get("fiscal_year") and abs(row["fiscal_year"] - period_end.year) > 1:
            yield hit(
                f"{period_label(row)}: fiscal_year {row['fiscal_year']} is more than a year "
                f"from its period end",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def balance_identity(data, ctx, settings):
    """
    Assets are liabilities plus equity. Minority interest is tried both
    inside and outside equity, as filers report it either way
    """
    skip = skipped(settings)

    for row in statement_rows(data):
        assets = num(row.get("total_assets"))
        liabilities = num(row.get("total_liabilities"))
        equity = num(row.get("shareholders_equity"))

        if row["symbol"] in skip or not assets or liabilities is None or equity is None:
            continue

        minority = num(row.get("minority_interest")) or 0
        gaps = [
            abs(assets - liabilities - equity) / abs(assets),
            abs(assets - liabilities - equity - minority) / abs(assets),
        ]

        if min(gaps) > settings["tolerance"]:
            yield hit(
                f"{period_label(row)}: assets {assets:,.0f} against liabilities plus equity "
                f"{liabilities + equity:,.0f} ({min(gaps):.0%} off)",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def gross_profit_above_revenue(data, ctx, settings):
    """
    Gross profit is revenue less the cost of revenue, so it cannot be above
    revenue
    """
    for row in statement_rows(data):
        revenue = num(row.get("revenue"))
        gross_profit = num(row.get("gross_profit"))

        if revenue and gross_profit and revenue > 0 and gross_profit > revenue * 1.001:
            yield hit(
                f"{period_label(row)}: gross profit {gross_profit:,.0f} "
                f"above revenue {revenue:,.0f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def negative_outflows(data, ctx, settings):
    """
    Capex, dividends and buybacks are stored as positive outflows, so a
    negative one kept the filing's sign
    """
    for row in statement_rows(data):
        negative = [
            key
            for key in OUTFLOW_KEYS
            if (num(row.get(key)) or 0) < 0
        ]

        if negative:
            yield hit(
                f"{period_label(row)}: {', '.join(negative)} below 0, outflows are stored positive",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def fcf_identity(data, ctx, settings):
    """
    Free cash flow is operating cash flow less capex, as the pipeline works it
    out
    """
    for row in statement_rows(data):
        free_cash_flow = num(row.get("free_cash_flow"))
        operating = num(row.get("operating_cash_flow"))
        capex = num(row.get("capex"))

        if None in (free_cash_flow, operating, capex):
            continue

        if off_by(free_cash_flow, operating - capex):
            yield hit(
                f"{period_label(row)}: free cash flow {free_cash_flow:,.0f}, operating cash flow "
                f"minus capex is {operating - capex:,.0f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def debt_parts(data, ctx, settings):
    """
    Total debt is short-term debt plus long-term debt
    """
    for row in statement_rows(data):
        total = num(row.get("total_debt"))
        short_term = num(row.get("short_term_debt"))
        long_term = num(row.get("long_term_debt"))

        if None in (total, short_term, long_term):
            continue

        if off_by(total, short_term + long_term):
            yield hit(
                f"{period_label(row)}: total debt {total:,.0f}, short plus long term debt is "
                f"{short_term + long_term:,.0f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def debt_above_liabilities(data, ctx, settings):
    """
    Debt is part of liabilities, so debt above them means a piece was
    counted twice or a tag was mis-scaled
    """
    for row in statement_rows(data):
        debt = num(row.get("total_debt"))
        liabilities = num(row.get("total_liabilities"))

        if debt and liabilities and liabilities > 0 and debt > liabilities * 1.001:
            yield hit(
                f"{period_label(row)}: total debt {debt:,.0f} "
                f"above total liabilities {liabilities:,.0f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def eps_income(row: dict) -> tuple:
    common = num(row.get("net_income_common_stock"))

    if common:
        return common, "net income to common"

    return num(row.get("net_income")), "net income"


def eps_reconcile(data, ctx, settings):
    """
    EPS times the weighted shares is the income to common. Half a cent per
    share is allowed for EPS rounding, which matters when income is small
    """
    for row in statement_rows(data):
        eps = num(row.get("earnings_per_share"))
        weighted = num(row.get("weighted_average_shares"))
        net_income, label = eps_income(row)

        if not eps or not weighted or not net_income:
            continue

        implied = eps * weighted
        allowed = max(
            settings["tolerance"] * abs(net_income),
            EPS_ROUNDING * abs(weighted),
        )

        if abs(implied - net_income) > allowed:
            yield hit(
                f"{period_label(row)}: EPS {eps:g} x {weighted:,.0f} shares is "
                f"{implied / net_income:.2f}x {label} {net_income:,.0f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def shares_vs_weighted(data, ctx, settings):
    """
    Shares outstanding at the period end sit near the period's weighted
    average, so far apart one was read in the wrong unit or for another class
    """
    for row in statement_rows(data):
        shares = num(row.get("shares_outstanding"))
        weighted = num(row.get("weighted_average_shares"))

        if not shares or not weighted or shares <= 0 or weighted <= 0:
            continue

        ratio = shares / weighted

        if not 1 / settings["max_ratio"] <= ratio <= settings["max_ratio"]:
            yield hit(
                f"{period_label(row)}: {shares:,.0f} shares outstanding, {ratio:.2f}x the "
                f"weighted average {weighted:,.0f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def year_of(q4: dict, years: list[dict]) -> dict | None:
    """
    The year a Q4 closes, matched by its end date, since a company that
    moves its year end has two years with the same fiscal_year label
    """
    q4_end = day(q4["period_end"])

    for year in years:
        year_end = day(year["period_end"])

        if q4_end and year_end and abs((q4_end - year_end).days) <= PERIOD_END_DAYS:
            return year

    return None


def first_quarters(year: dict, quarters: list[dict]) -> list[dict]:
    start, end = day(year.get("period_start")), day(year["period_end"])

    if not start or not end:
        return []

    last_day = end - timedelta(days=PERIOD_END_DAYS)

    return [
        quarter
        for quarter in quarters
        if quarter.get("fiscal_period") in QUARTERS[:3]
        and (quarter_end := day(quarter["period_end"]))
        and start < quarter_end < last_day
    ]


def derived_q4(row: dict, years: list[dict], quarters: list[dict]) -> float | None:
    """
    The Q4 revenue the filings run would work out as the year minus Q1 to
    Q3, or None where it leaves Q4 empty on purpose: a quarter missing, or
    a year restated after a spinoff while its quarters were not
    """
    year = year_of(row, years)

    if year is None:
        return None

    year_revenue = num(year.get("revenue"))
    earlier = first_quarters(year, quarters)
    revenues = [
        num(quarter.get("revenue"))
        for quarter in earlier
    ]

    if year_revenue is None or len(revenues) != 3 or None in revenues:
        return None

    average = sum(revenues) / 3
    q4_revenue = year_revenue - sum(revenues)
    lowest, highest = Q4_TO_AVERAGE

    if average <= 0 or not lowest * average <= q4_revenue <= highest * average:
        return None

    return q4_revenue


def empty_revenue_message(
    previous: dict,
    current: dict,
    years: list[dict],
    quarters: list[dict],
) -> str | None:
    before = f"{previous['period_end']} had {num(previous['revenue']):,.0f}"

    if current.get("fiscal_period") != "Q4":
        return f"{period_label(current)}: revenue empty, {before}"

    q4_revenue = derived_q4(current, years, quarters)

    if q4_revenue is None:
        return None

    return (
        f"{period_label(current)}: revenue empty, though the year minus Q1 to Q3 "
        f"gives {q4_revenue:,.0f} ({before})"
    )


def revenue_missing(data, ctx, settings):
    """
    Revenue that goes empty after a period that had it. An empty Q4 counts
    only where the filings run should have worked it out from the year
    """
    years = group(data["annual"])
    quarters = group(data["quarterly"])

    for key in ("annual", "quarterly"):
        for symbol, rows in sorted(group(data[key]).items()):
            ordered = sorted(rows, key=itemgetter("period_end"))

            for previous, current in zip(ordered, ordered[1:]):
                if not num(previous.get("revenue")) or num(current.get("revenue")) is not None:
                    continue

                message = empty_revenue_message(
                    previous,
                    current,
                    years.get(symbol, []),
                    quarters.get(symbol, []),
                )

                if message:
                    yield hit(
                        message,
                        symbol=symbol,
                        date=str(current["period_end"]),
                    )


def revenue_jump(data, ctx, settings):
    """
    Revenue rarely moves this much in a year, so most jumps are a mis-scaled
    figure, though a merger or a spinoff can do it
    """
    for symbol, rows in sorted(group(data["annual"]).items()):
        ordered = sorted(rows, key=itemgetter("period_end"))

        for previous, current in zip(ordered, ordered[1:]):
            before = num(previous.get("revenue"))
            after = num(current.get("revenue"))

            if not before or not after or before <= 0 or after <= 0:
                continue

            ratio = after / before

            if not 1 / settings["max_ratio"] <= ratio <= settings["max_ratio"]:
                yield hit(
                    f"{period_label(current)}: revenue {after:,.0f} "
                    f"is {ratio:.2f}x the year before",
                    symbol=symbol,
                    date=str(current["period_end"]),
                )


TABLES = ("us_financials_annual", "us_financials_quarterly")

# Every table the filings run writes
FILINGS_TABLES = (
    *TABLES,
    "us_segments_annual",
    "us_segments_quarterly",
    "us_debt_maturities_annual",
    "us_debt_maturities_quarterly",
    "us_buybacks_annual",
    "us_buybacks_quarterly",
)

FINANCIAL_RULES = (
    # The filings run pushes every us_companies row (each company's
    # reporting currency) before its period tables, which take new periods
    # only, so us_companies shows the run even in a week with no new
    # filing. Runs Tuesday and Friday at 02:00 UTC, a day before this target
    RunLanded(
        "us_companies",
        "filings",
        max_age_hours=48,
        tables=FILINGS_TABLES,
    ),
    Rule(
        "stale_reports",
        {
            "companies": COMPANIES,
            "annual_ends": ANNUAL_ENDS,
            "quarter_ends": QUARTER_ENDS,
        },
        stale_reports,
        WARN,
        {
            # A 91-day quarter, the 40 to 60 day 10-Q deadline and some slack
            "max_quarter_age_days": Setting(165, 30, 730),
            "max_year_age_days": Setting(485, 100, 1100),
            "annual_only_symbols": skip_setting(
                FOREIGN_FILERS,
                "Foreign filers, judged on their newest year",
            ),
        },
        tables=TABLES,
    ),
    Rule("filing_before_period", STATEMENTS, filing_before_period, FAIL, tables=TABLES),
    Rule("fiscal_year_label", STATEMENTS, fiscal_year_label, FAIL, tables=TABLES),
    Rule(
        "balance_identity",
        STATEMENTS,
        balance_identity,
        WARN,
        {
            "tolerance": Setting(0.05, 0.0, 1.0),
            "skip_symbols": skip_setting(
                TEMPORARY_EQUITY,
                "Companies with temporary equity between liabilities and equity",
            ),
        },
        tables=TABLES,
    ),
    Rule("gross_profit_above_revenue", STATEMENTS, gross_profit_above_revenue, FAIL, tables=TABLES),
    Rule("negative_outflows", STATEMENTS, negative_outflows, FAIL, tables=TABLES),
    Rule("fcf_identity", STATEMENTS, fcf_identity, WARN, tables=TABLES),
    Rule("debt_parts", STATEMENTS, debt_parts, WARN, tables=TABLES),
    Rule("debt_above_liabilities", STATEMENTS, debt_above_liabilities, WARN, tables=TABLES),
    Rule(
        "eps_reconcile",
        STATEMENTS,
        eps_reconcile,
        WARN,
        # Dividend equivalents (TDG) and redemption adjustments (GNRC)
        # move EPS up to a third away from income to common
        {"tolerance": Setting(0.5, 0.01, 5.0)},
        tables=TABLES,
    ),
    Rule(
        "shares_vs_weighted",
        STATEMENTS,
        shares_vs_weighted,
        WARN,
        {"max_ratio": Setting(3.0, 1.1, 100.0)},
        tables=TABLES,
    ),
    Rule("revenue_missing", STATEMENTS, revenue_missing, WARN, tables=TABLES),
    Rule(
        "revenue_jump",
        {"annual": ANNUAL},
        revenue_jump,
        INFO,
        {"max_ratio": Setting(4.0, 1.1, 100.0)},
    ),
)

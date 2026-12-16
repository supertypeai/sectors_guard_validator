from ....core.severity import FAIL, WARN
from ...core import Load, Rule, Setting
from ..common import group, hit
from .shared import COMPANIES, active_symbols

# Dual share classes file under one SEC CIK
SHARED_CIK_PAIRS = (
    frozenset({"GOOG", "GOOGL"}),
    frozenset({"FOX", "FOXA"}),
    frozenset({"NWS", "NWSA"}),
)

REPORTING_CURRENCIES = ("USD", "EUR", "CNY")

REQUIRED_COMPANY_FIELDS = (
    "cik",
    "name",
    "reporting_currency",
    "sector",
    "fiscal_year_end",
)

ANNUAL_SYMBOLS = Load("us_financials_annual", "symbol")
QUARTERLY_SYMBOLS = Load("us_financials_quarterly", "symbol")


def active_count(data, ctx, settings):
    """
    The list is the S&P 500 and Nasdaq-100, about 518 companies, so far fewer
    active means the companies run set some inactive by mistake
    """
    count = len(active_symbols(data["companies"]))

    if count < settings["min_active"]:
        yield hit(
            f"us_companies has {count} active companies, expected at least "
            f"{settings['min_active']} (S&P 500 and Nasdaq-100)",
            field="us_companies",
        )


def required_fields(data, ctx, settings):
    """
    The other tables and the dashboard need these fields for every active
    company
    """
    for company in data["companies"]:
        if not company.get("is_active"):
            continue

        missing = [
            field
            for field in REQUIRED_COMPANY_FIELDS
            if not company.get(field)
        ]

        if not company.get("indices"):
            missing.append("indices")

        if missing:
            yield hit(
                f"{company['symbol']}: active with no {', '.join(missing)}",
                symbol=company["symbol"],
            )


def reporting_currency(data, ctx, settings):
    """
    Our companies report in USD, and a few foreign filers in EUR or CNY. Any
    other currency is a misread
    """
    for company in data["companies"]:
        currency = company.get("reporting_currency")

        if currency and currency not in REPORTING_CURRENCIES:
            yield hit(
                f"{company['symbol']}: reporting_currency {currency}, "
                f"expected one of {', '.join(REPORTING_CURRENCIES)}",
                symbol=company["symbol"],
            )


def shared_cik(data, ctx, settings):
    """
    Each company has its own SEC CIK, except dual share classes. Other symbols
    sharing one mean a symbol was mapped to the wrong company
    """
    symbols_by_cik = group(
        [
            company
            for company in data["companies"]
            if company.get("is_active") and company.get("cik")
        ],
        key="cik",
    )

    for cik, companies in sorted(symbols_by_cik.items()):
        symbols = frozenset(
            company["symbol"]
            for company in companies
        )

        if len(symbols) > 1 and symbols not in SHARED_CIK_PAIRS:
            yield hit(
                f"CIK {cik} is on {', '.join(sorted(symbols))}, "
                f"which are not a known dual share class",
                symbol=sorted(symbols)[0],
            )


def without_financials(data, ctx, settings):
    """
    Every active company files with SEC, so one with no financials at all was
    missed by the filings run
    """
    reported = {
        row["symbol"]
        for key in ("annual", "quarterly")
        for row in data[key]
    }

    for symbol in sorted(active_symbols(data["companies"]) - reported):
        yield hit(
            f"{symbol}: active with no row in us_financials_annual or us_financials_quarterly",
            symbol=symbol,
        )


COMPANY_RULES = (
    Rule(
        "active_count",
        {"companies": COMPANIES},
        active_count,
        FAIL,
        {"min_active": Setting(480, 1, 600)},
    ),
    Rule("required_fields", {"companies": COMPANIES}, required_fields, FAIL),
    Rule("reporting_currency", {"companies": COMPANIES}, reporting_currency, WARN),
    Rule("shared_cik", {"companies": COMPANIES}, shared_cik, WARN),
    Rule(
        "without_financials",
        {
            "companies": COMPANIES,
            "annual": ANNUAL_SYMBOLS,
            "quarterly": QUARTERLY_SYMBOLS,
        },
        without_financials,
        WARN,
        tables=("us_companies", "us_financials_annual", "us_financials_quarterly"),
    ),
)

from datetime import date, timedelta
from statistics import median

from ...core.calendar import TradingCalendar
from ...core.severity import FAIL, WARN
from ..core import Load, Rule, Setting
from .common import day, group, hit, num

MARKET = "US"

# The daily-prices run lands at 05:30 WIB, so before this hour the guard
# still expects the trading day before
PRICES_DUE_HOUR_WIB = 7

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

COMPANIES = Load(
    "us_companies",
    "symbol,cik,name,reporting_currency,sector,fiscal_year_end,indices,is_active",
)
ANNUAL_SYMBOLS = Load("us_financials_annual", "symbol")
QUARTERLY_SYMBOLS = Load("us_financials_quarterly", "symbol")

RECENT_PRICES = Load(
    "us_daily_data",
    "symbol,date",
    "date",
    days=10,
    scoped=False,
    empty_ok=True,
)
PRICE_WINDOW = Load(
    "us_daily_data",
    "symbol,date,open,high,low,close,market_cap",
    "date",
    days=45,
    sweep_days=400,
)
NON_POSITIVE_CLOSES = Load(
    "us_daily_data",
    "symbol,date,close",
    filters=(("lte", "close", 0),),
    empty_ok=True,
)


def active_symbols(companies: list[dict]) -> set:
    return {
        company["symbol"]
        for company in companies
        if company.get("is_active")
    }


def expected_price_day(ctx) -> date:
    """
    The guard runs on WIB time, a day ahead of New York. The run that lands
    at 05:30 WIB carries the US trading day before, so the day expected is
    the last trading day on or before yesterday, or the day before that
    until the run is due
    """
    calendar = TradingCalendar.for_market(MARKET)
    days_back = 1 if ctx.local.hour >= PRICES_DUE_HOUR_WIB else 2

    return calendar.last_trading_day(ctx.today - timedelta(days=days_back))


def spread(items: list[tuple], settings: dict, summary: str):
    """
    A run that stops halfway misses hundreds of companies at once, which reads
    better as one finding than as hundreds
    """
    if len(items) > settings["max_symbols"]:
        first_symbol, last_symbol = items[0][0], items[-1][0]

        yield hit(
            f"us_daily_data: {summary} for {len(items)} companies "
            f"({first_symbol} to {last_symbol})",
            field="us_daily_data",
        )

        return

    for symbol, message in items:
        yield hit(message, symbol=symbol)


def active_count(data, ctx, settings):
    count = len(active_symbols(data["companies"]))

    if count < settings["min_active"]:
        yield hit(
            f"us_companies has {count} active companies, expected at least "
            f"{settings['min_active']} (S&P 500 and Nasdaq-100)",
            field="us_companies",
        )


def required_fields(data, ctx, settings):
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
    for company in data["companies"]:
        currency = company.get("reporting_currency")

        if currency and currency not in REPORTING_CURRENCIES:
            yield hit(
                f"{company['symbol']}: reporting_currency {currency}, "
                f"expected one of {', '.join(REPORTING_CURRENCIES)}",
                symbol=company["symbol"],
            )


def shared_cik(data, ctx, settings):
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


def freshness(data, ctx, settings):
    expected = expected_price_day(ctx)
    newest = max(
        (
            found
            for row in data["prices"]
            if (found := day(row["date"]))
        ),
        default=None,
    )

    if newest is None or newest < expected:
        yield hit(
            f"us_daily_data newest day is {newest}, expected {expected}: "
            f"sectors_us_pipeline daily-prices did not push",
            field="us_daily_data.date",
        )


def coverage_latest_day(data, ctx, settings):
    expected = expected_price_day(ctx)
    priced = {
        row["symbol"]
        for row in data["prices"]
        if day(row["date"]) == expected
    }

    # A day with no prices at all is the freshness rule's finding
    if not priced:
        return

    missing = [
        (symbol, f"{symbol}: no us_daily_data row for {expected}")
        for symbol in sorted(active_symbols(data["companies"]) - priced)
    ]

    yield from spread(missing, settings, f"no prices on {expected}")


def close_positive(data, ctx, settings):
    for symbol, rows in group(data["prices"]).items():
        dates = sorted(
            str(row["date"])
            for row in rows
        )

        yield hit(
            f"{symbol}: {len(dates)} closes at or below 0 between {dates[0]} and {dates[-1]}",
            symbol=symbol,
        )


def ohlc_range(data, ctx, settings):
    tolerance = settings["tolerance"]

    for row in data["prices"]:
        prices = {
            column: num(row.get(column))
            for column in ("open", "high", "low", "close")
        }

        if None in prices.values():
            continue

        body_low = min(prices["open"], prices["close"])
        body_high = max(prices["open"], prices["close"])

        if prices["low"] > body_low + tolerance or prices["high"] < body_high - tolerance:
            yield hit(
                f"{row['symbol']}: {row['date']} open {prices['open']:g}, close {prices['close']:g} "
                f"outside low {prices['low']:g} to high {prices['high']:g}",
                symbol=row["symbol"],
                date=str(row["date"]),
            )


def price_gap(data, ctx, settings):
    """
    Only days missing between a company's first and last stored day. A company
    behind on the newest day is the coverage rule's finding
    """
    calendar = TradingCalendar.for_market(MARKET)
    active = active_symbols(data["companies"])

    for symbol, rows in sorted(group(data["prices"]).items()):
        if symbol not in active:
            continue

        dates = sorted(
            {
                day(row["date"])
                for row in rows
            }
        )

        for previous, current in zip(dates, dates[1:]):
            missing = calendar.trading_days_between(previous, current)

            if missing > settings["max_gap_days"]:
                yield hit(
                    f"{symbol}: {missing} trading days missing between {previous} and {current}",
                    symbol=symbol,
                    date=previous.isoformat(),
                )


def extreme_move(data, ctx, settings):
    for symbol, rows in sorted(group(data["prices"]).items()):
        ordered = sorted(
            (
                row
                for row in rows
                if (num(row["close"]) or 0) > 0
            ),
            key=lambda row: str(row["date"]),
        )

        for previous, current in zip(ordered, ordered[1:]):
            ratio = num(current["close"]) / num(previous["close"])

            if settings["down_ratio"] < ratio < settings["up_ratio"]:
                continue

            yield hit(
                f"{symbol}: close {num(previous['close']):g} on {previous['date']} -> "
                f"{num(current['close']):g} on {current['date']} ({ratio - 1:+.0%}), "
                f"an unadjusted split or spinoff?",
                symbol=symbol,
                date=str(current["date"]),
            )


def market_cap_missing(data, ctx, settings):
    for symbol, rows in sorted(group(data["prices"]).items()):
        ordered = sorted(rows, key=lambda row: str(row["date"]))

        for previous, current in zip(ordered, ordered[1:]):
            if previous.get("market_cap") is not None and current.get("market_cap") is None:
                yield hit(
                    f"{symbol}: market_cap empty on {current['date']} after "
                    f"{num(previous['market_cap']):,.0f} on {previous['date']}",
                    symbol=symbol,
                    date=str(current["date"]),
                )

                break


def implied_shares(rows: list[dict]) -> list[tuple]:
    ordered = sorted(rows, key=lambda row: str(row["date"]))

    return [
        (str(row["date"]), market_cap / close)
        for row in ordered
        if (close := num(row["close"])) and (market_cap := num(row.get("market_cap")))
    ]


def reverted_on(shares: list[tuple], index: int, base: float, settings: dict) -> str | None:
    following = shares[index + 1:index + 1 + settings["lookback_days"]]

    for shares_day, count in following:
        if abs(count / base - 1) <= settings["revert_tolerance"]:
            return shares_day

    return None


def implied_shares_flip(data, ctx, settings):
    """
    A merger or a spinoff moves the share count behind market cap once and
    for good. A count that jumps and comes back within days is a flip
    between two sources, which made AMD and S&P Global market caps wrong
    """
    lookback = settings["lookback_days"]

    for symbol, rows in sorted(group(data["prices"]).items()):
        shares = implied_shares(rows)

        # Only the latest flip is reported, one finding per company
        for index in range(len(shares) - 1, lookback - 1, -1):
            base = median(
                count
                for shares_day, count in shares[index - lookback:index]
            )
            ratio = shares[index][1] / base

            if 1 / settings["max_ratio"] <= ratio <= settings["max_ratio"]:
                continue

            back = reverted_on(shares, index, base, settings)

            if back is None:
                continue

            yield hit(
                f"{symbol}: market_cap / close moved {ratio:.2f}x on {shares[index][0]} "
                f"and back on {back} (share count flip)",
                symbol=symbol,
                date=shares[index][0],
            )

            break


SPREAD = {
    "max_symbols": Setting(
        20,
        1,
        600,
        help="More companies than this become one finding",
    ),
}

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

PRICE_RULES = (
    Rule("freshness", {"prices": RECENT_PRICES}, freshness, FAIL),
    Rule(
        "coverage_latest_day",
        {"prices": RECENT_PRICES, "companies": COMPANIES},
        coverage_latest_day,
        FAIL,
        SPREAD,
        tables=("us_daily_data",),
    ),
    Rule("close_positive", {"prices": NON_POSITIVE_CLOSES}, close_positive, FAIL),
    Rule(
        "ohlc_range",
        {"prices": PRICE_WINDOW},
        ohlc_range,
        FAIL,
        {"tolerance": Setting(0.0015, 0.0, 1.0)},
    ),
    Rule(
        "price_gap",
        {"prices": PRICE_WINDOW, "companies": COMPANIES},
        price_gap,
        FAIL,
        {"max_gap_days": Setting(0, 0, 60)},
        tables=("us_daily_data",),
    ),
    Rule(
        "extreme_move",
        {"prices": PRICE_WINDOW},
        extreme_move,
        WARN,
        {
            "up_ratio": Setting(1.6, 1.1, 100.0),
            "down_ratio": Setting(0.6, 0.001, 0.95),
        },
    ),
    Rule("market_cap_missing", {"prices": PRICE_WINDOW}, market_cap_missing, WARN),
    Rule(
        "implied_shares_flip",
        {"prices": PRICE_WINDOW},
        implied_shares_flip,
        WARN,
        {
            "lookback_days": Setting(10, 3, 30),
            "max_ratio": Setting(1.4, 1.05, 10.0),
            "revert_tolerance": Setting(0.05, 0.0, 0.5),
        },
    ),
)

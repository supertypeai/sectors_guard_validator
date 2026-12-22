from datetime import date, timedelta
from statistics import median

from ....core.calendar import TradingCalendar
from ....core.severity import FAIL, WARN
from ...core import Load, Rule, Setting
from ..common import day, group, hit, num
from .shared import COMPANIES, MARKET, SPREAD, active_symbols, spread

# The daily-prices run lands at 05:30 WIB, so before this hour the guard
# still expects the trading day before
PRICES_DUE_HOUR_WIB = 7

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


def freshness(data, ctx, settings):
    """
    The daily-prices run pushes the last trading day every weekday, so a
    newest day before the expected one means the run did not push
    """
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
    """
    Every active company has a close on a trading day, so one with no row on
    the expected day was skipped by the run. Many at once collapse into one
    finding
    """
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

    yield from spread(missing, settings, "us_daily_data", f"no prices on {expected}")


def close_positive(data, ctx, settings):
    """
    A stock never closes at or below zero, so such a close is a parse or unit
    error
    """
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
    """
    The open and the close sit between the day's low and high, with a small
    tolerance for rounding
    """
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
                f"{row['symbol']}: {row['date']} open {prices['open']:g}, "
                f"close {prices['close']:g} outside low {prices['low']:g} "
                f"to high {prices['high']:g}",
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
    """
    Big one-day moves happen, but most this size are a split or spinoff the
    closes were not adjusted for
    """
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
    """
    Market cap is the close times the stored share count, so it goes empty
    when the share count went missing
    """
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


def share_count_step(data, ctx, settings):
    """
    The share count behind market cap moves a little with each filing. A
    larger step for good is a merger, or a count read from another class or
    before a split, and every ratio on market cap moves with it. A step that
    comes back is the flip rule's finding.
    """
    oldest = (ctx.today - timedelta(days=settings["report_days"])).isoformat()
    active = active_symbols(data["companies"])

    for symbol, rows in sorted(group(data["prices"]).items()):
        if symbol not in active:
            continue

        shares = implied_shares(rows)

        for (_, before), (shares_day, count) in zip(shares, shares[1:]):
            change = count / before - 1

            if shares_day >= oldest and abs(change) > settings["tolerance"]:
                yield hit(
                    f"{symbol}: market_cap / close moved {change:+.1%} on {shares_day}, "
                    f"from {before:,.0f} to {count:,.0f} shares",
                    symbol=symbol,
                    date=shares_day,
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
    Rule(
        "share_count_step",
        {"prices": PRICE_WINDOW, "companies": COMPANIES},
        share_count_step,
        WARN,
        {
            "tolerance": Setting(0.05, 0.001, 10.0),
            # The weekly sweep reads further back, where a step is history
            "report_days": Setting(45, 1, 400),
        },
        tables=("us_daily_data",),
    ),
)

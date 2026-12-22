from statistics import median

from ....core.severity import INFO, WARN
from ...core import Rule, Setting
from ..common import hit, num
from .history import (
    QUARTERLY_HISTORY,
    REPORT_DAYS,
    YEAR_APART,
    all_positive,
    by_company,
    dated_path,
    days_between,
    is_reported,
    is_seasonal,
    is_spike,
    is_within,
    log_or_none,
    times_apart,
    values_of,
)
from .shared import COMPANIES, period_label

import math

# Balances hold their level, so each is compared with the quarters beside it.
# The number is the smallest move worth a look, as a share of the value.
BALANCES = {
    "shareholders_equity": 0.15,
    "total_debt": 0.20,
    "total_assets": 0.10,
    "accounts_receivable": 0.15,
    "shares_outstanding": 0.05,
}
# Compared with the same quarter a year earlier, so seasons cancel out
SEASONAL_FLOWS = {
    "revenue": 0.10,
}
# Can be negative, so they are judged in points of revenue
SHARES_OF_REVENUE = {
    "net_income": 0.10,
    "operating_income": 0.08,
    "operating_cash_flow": 0.15,
}
SMALLEST_MOVES = {
    **BALANCES,
    **SEASONAL_FLOWS,
    **SHARES_OF_REVENUE,
}

SPIKE_FIELDS = (
    "revenue",
    "total_debt",
    "shareholders_equity",
    "total_assets",
    "accounts_receivable",
    "shares_outstanding",
)
LEVEL_FIELDS = (
    "accounts_receivable",
    "shares_outstanding",
    "revenue",
)
ALWAYS_REPORTED = (
    "net_income",
    "operating_cash_flow",
    "shareholders_equity",
    "total_debt",
    "total_assets",
    "accounts_receivable",
    "shares_outstanding",
)

# Fewer past moves than this do not show what is usual for a company
MIN_MOVES = 8
# Turns the median move into a standard deviation, which one wild quarter
# in the past does not stretch
MEDIAN_TO_DEVIATION = 1.4826
# A company that hardly ever moves would flag every small move, so its usual
# move is never taken as less than this part of the smallest one worth a look
USUAL_MOVE_FLOOR = 0.1

# A balance or revenue this many times off was filed in another unit, which
# moves every figure of the quarter at once
UNIT_ERROR_RATIO = 5

# Total assets moving this much with an input is a merger or a spinoff
MERGER_ASSETS_RATIO = 1.15
# Quarters read as steady before a level shift, and needed after it
STEADY_BEFORE = 4
STEADY_AFTER = 3

# Consecutive quarter ends, with room for a 53-week year
QUARTER_APART = (70, 120)
# Equity near zero makes any move look large, so it counts as at least this
# part of total assets
EQUITY_FLOOR = 0.05


def usual_move(moves: list[tuple], skip: int) -> float | None:
    """
    How far this company normally moves, without the quarter judged and the
    ones beside it, which a wrong figure would move too
    """
    others = [
        abs(move)
        for index, move in moves
        if abs(index - skip) > 1
    ]

    if len(others) < MIN_MOVES:
        return None

    return MEDIAN_TO_DEVIATION * median(others)


def yearly_change(rows: list[dict], index: int, field: str) -> float | None:
    if index < 4 or not is_within(
        days_between(rows[index - 4], rows[index]),
        YEAR_APART,
    ):
        return None

    now = log_or_none(num(rows[index].get(field)))
    before = log_or_none(num(rows[index - 4].get(field)))

    return None if None in (now, before) else now - before


def share_of_revenue(row: dict, field: str) -> float | None:
    value, revenue = num(row.get(field)), num(row.get("revenue"))

    if value is None or not revenue or revenue <= 0:
        return None

    return value / revenue


def comparable(rows: list[dict], field: str) -> list:
    """
    A field on a scale where the same move means the same at any size
    """
    if field in BALANCES:
        return [
            log_or_none(value)
            for value in values_of(rows, field)
        ]

    if field in SEASONAL_FLOWS:
        return [
            yearly_change(rows, index, field)
            for index in range(len(rows))
        ]

    return [
        share_of_revenue(row, field)
        for row in rows
    ]


def moves_from_neighbours(values: list) -> list[tuple]:
    return [
        (index, values[index] - (values[index - 1] + values[index + 1]) / 2)
        for index in range(1, len(values) - 1)
        if None not in values[index - 1:index + 2]
    ]


def sticks_out(values: list, index: int) -> float:
    """
    How far a quarter lies past both quarters beside it. One between them
    does not stick out: a new loan or a merger moves a figure to a level
    where it stays, and that step was judged when it was the newest quarter.
    """
    before, value, after = values[index - 1:index + 2]
    steps = value - before, value - after

    return min(steps, key=abs) if steps[0] * steps[1] > 0 else 0.0


def moves_from_previous(values: list) -> list[tuple]:
    return [
        (index, values[index] - values[index - 1])
        for index in range(1, len(values))
        if None not in values[index - 1:index + 1]
    ]


def times_usual(moves: list[tuple], index: int, move: float, field: str) -> float:
    smallest = SMALLEST_MOVES[field]
    usual = usual_move(moves, index)

    if usual is None or abs(move) < smallest:
        return 0

    return abs(move) / max(usual, smallest * USUAL_MOVE_FLOOR)


def shown(value: float | None) -> str:
    return "empty" if value is None else f"{value:,.0f}"


def shown_path(rows: list[dict], field: str) -> str:
    texts = [
        shown(value)
        for value in values_of(rows, field)
    ]

    return dated_path(rows, texts)


def field_hit(rows: list[dict], index: int, field: str, message: str) -> dict:
    row = rows[index]

    return hit(
        f"{period_label(row)}: {field} {message}",
        symbol=row["symbol"],
        date=row["period_end"],
        field=field,
    )


def is_unit_error(field: str, move: float) -> bool:
    if field in SHARES_OF_REVENUE:
        return False

    return abs(move) > math.log(UNIT_ERROR_RATIO)


def is_real_event(moved: dict, settings: dict) -> bool:
    """
    A misread figure moves alone, while a merger or a write-down moves
    several that were read apart from each other
    """
    has_unit_error = any(
        is_unit_error(field, move)
        for field, (move, times) in moved.items()
    )

    return len(moved) > settings["max_fields"] and not has_unit_error


def limit_hits(rows: list[dict], index: int, moved: dict, settings: dict):
    if is_real_event(moved, settings):
        return

    for field, (move, times) in moved.items():
        path = shown_path(rows[index - 1:index + 2], field)

        yield field_hit(rows, index, field, f"{path}, {times:.0f}x its usual move")


def company_limit(data, ctx, settings):
    """
    Each company sets its own limit: a quarter that sticks out past the
    quarters beside it by far more than this company ever moves. It catches a
    figure that is 20% off at a steady company and lets a wild one swing.
    """
    for rows in by_company(data["quarterly"], data["companies"]).values():
        moved_at: dict = {}

        for field in SMALLEST_MOVES:
            values = comparable(rows, field)
            moves = moves_from_neighbours(values)

            for index, _ in moves:
                move = sticks_out(values, index)
                times = times_usual(moves, index, move, field)

                if times > settings["max_times"] and is_reported(rows[index], ctx, settings):
                    moved_at.setdefault(index, {})[field] = move, times

        for index, moved in sorted(moved_at.items()):
            yield from limit_hits(rows, index, moved, settings)


def company_limit_newest(data, ctx, settings):
    """
    The newest quarter has none after it to compare with, so it is judged on
    its step from the one before, and the next filing settles it
    """
    for rows in by_company(data["quarterly"], data["companies"]).values():
        newest = len(rows) - 1
        moved = {}

        if not is_reported(rows[newest], ctx, settings):
            continue

        for field in SMALLEST_MOVES:
            moves = moves_from_previous(comparable(rows, field))

            if not moves or moves[-1][0] != newest:
                continue

            move = moves[-1][1]
            times = times_usual(moves, newest, move, field)

            if times > settings["max_times"]:
                moved[field] = move, times

        yield from limit_hits(rows, newest, moved, settings)


def input_spike(data, ctx, settings):
    """
    A figure far off both its neighbours, which agree with each other, was
    misread for that quarter, unless it happens every year
    """
    for rows in by_company(data["quarterly"], data["companies"]).values():
        for field in SPIKE_FIELDS:
            values = values_of(rows, field)

            for index in range(1, len(rows) - 1):
                if not is_reported(rows[index], ctx, settings):
                    continue

                before, value, after = values[index - 1:index + 2]

                if is_spike(
                    before,
                    value,
                    after,
                    settings["ratio"],
                    settings["neighbours"],
                ) and not is_seasonal(values, index):
                    yield field_hit(
                        rows,
                        index,
                        field,
                        shown_path(rows[index - 1:index + 2], field),
                    )


def is_level_shift(past: list, following: list, settings: dict) -> bool:
    if not all_positive(past + following):
        return False

    steady = settings["steady_within"]

    if max(past) / min(past) >= steady or max(following) / min(following) >= steady:
        return False

    # The step itself has to be large too, or a slow climb would count
    is_step = times_apart(past[-1], following[0]) > 1.5

    return is_step and times_apart(median(past), median(following)) > settings["ratio"]


def level_shift(data, ctx, settings):
    """
    A steady figure that moves to a new level and stays there, while the
    company's size does not change, started to be read from another line of
    the report
    """
    for rows in by_company(data["quarterly"], data["companies"]).values():
        assets = values_of(rows, "total_assets")

        for index in range(STEADY_BEFORE, len(rows) - STEADY_AFTER + 1):
            around = assets[index - 1:index + 1]

            if not is_reported(rows[index], ctx, settings):
                continue

            if all_positive(around) and times_apart(*around) > MERGER_ASSETS_RATIO:
                continue

            for field in LEVEL_FIELDS:
                values = values_of(rows, field)
                past = values[index - STEADY_BEFORE:index]
                following = values[index:index + STEADY_AFTER]

                if is_level_shift(past, following, settings):
                    yield field_hit(
                        rows,
                        index,
                        field,
                        f"{shown_path(rows[index - 1:index + 1], field)} and stays there",
                    )


def went_missing(values: list, index: int) -> bool:
    """
    Reported four quarters in a row, then empty. Where a quarter follows it
    has to be back there, as a company that stops reporting a line stays
    without it. An empty debt after a zero is still no debt.
    """
    if values[index] is not None or None in values[index - 4:index] or not values[index - 1]:
        return False

    return index + 1 == len(values) or values[index + 1] is not None


def field_missing(data, ctx, settings):
    """
    A figure the company always reports that is empty for one quarter was
    missed. One finding per quarter, as a filing that was not read loses
    several. Revenue has a rule of its own, which knows when a Q4 cannot be
    worked out.
    """
    for rows in by_company(data["quarterly"], data["companies"]).values():
        columns = {
            field: values_of(rows, field)
            for field in ALWAYS_REPORTED
        }

        for index in range(4, len(rows)):
            if not is_reported(rows[index], ctx, settings):
                continue

            missing = [
                f"{field} ({shown(values[index - 1])} the quarter before)"
                for field, values in columns.items()
                if went_missing(values, index)
            ]

            if missing:
                yield hit(
                    f"{period_label(rows[index])}: empty {', '.join(missing)}",
                    symbol=rows[index]["symbol"],
                    date=rows[index]["period_end"],
                )


def expected_equity(row: dict, before: dict) -> float:
    """
    Profit and issued stock go into equity, dividends and buybacks come out
    """
    paid_out = (
        abs(num(row.get("dividends_paid")) or 0)
        + abs(num(row.get("share_repurchases")) or 0)
    )
    issued = (
        (num(row.get("share_based_compensation")) or 0)
        + (num(row.get("stock_issued")) or 0)
    )

    return num(before["shareholders_equity"]) + num(row["net_income"]) - paid_out + issued


def equity_gaps(rows: list[dict]) -> list[tuple]:
    gaps = []

    for index in range(1, len(rows)):
        row, before = rows[index], rows[index - 1]
        equity, opening = values_of([row, before], "shareholders_equity")
        assets = num(row.get("total_assets"))

        if None in (equity, opening, num(row.get("net_income"))) or not assets:
            continue

        if not is_within(days_between(before, row), QUARTER_APART):
            continue

        base = max(abs(opening), EQUITY_FLOOR * assets)
        gaps.append((index, (equity - expected_equity(row, before)) / base))

    return gaps


def equity_roll(data, ctx, settings):
    """
    Equity that moves by far more than profit, dividends, buybacks and new
    shares explain was read with or without a part, such as minority
    interest. A merger paid in shares does it as well.
    """
    least = settings["min_gap"]

    for rows in by_company(data["quarterly"], data["companies"]).values():
        gaps = equity_gaps(rows)

        for index, gap in gaps:
            usual = usual_move(gaps, index)

            if usual is None or abs(gap) <= least:
                continue

            if not is_reported(rows[index], ctx, settings):
                continue

            if abs(gap) / max(usual, least * USUAL_MOVE_FLOOR) > settings["max_times"]:
                expected = expected_equity(rows[index], rows[index - 1])
                equity = num(rows[index]["shareholders_equity"])

                yield field_hit(
                    rows,
                    index,
                    "shareholders_equity",
                    f"is {shown(equity)}, profit, payouts and new shares give {shown(expected)}",
                )


MAX_FIELDS = Setting(
    1,
    1,
    len(SMALLEST_MOVES),
    help="More fields than this moving in one quarter is a merger or a write-down",
)

HISTORY = {
    "quarterly": QUARTERLY_HISTORY,
    "companies": COMPANIES,
}
TABLES = ("us_financials_quarterly",)

FINANCIAL_HISTORY_RULES = (
    Rule(
        "company_limit",
        HISTORY,
        company_limit,
        WARN,
        {
            "max_times": Setting(20.0, 2.0, 1000.0),
            "max_fields": MAX_FIELDS,
            "report_days": REPORT_DAYS,
        },
        tables=TABLES,
    ),
    Rule(
        "company_limit_newest",
        HISTORY,
        company_limit_newest,
        WARN,
        {
            "max_times": Setting(12.0, 2.0, 1000.0),
            "max_fields": MAX_FIELDS,
            "report_days": REPORT_DAYS,
        },
        tables=TABLES,
    ),
    Rule(
        "input_spike",
        HISTORY,
        input_spike,
        WARN,
        {
            "ratio": Setting(2.0, 1.1, 100.0),
            "neighbours": Setting(1.2, 1.0, 10.0),
            "report_days": REPORT_DAYS,
        },
        tables=TABLES,
    ),
    Rule(
        "level_shift",
        HISTORY,
        level_shift,
        INFO,
        {
            "ratio": Setting(1.8, 1.1, 100.0),
            "steady_within": Setting(1.3, 1.0, 10.0),
            "report_days": REPORT_DAYS,
        },
        tables=TABLES,
    ),
    Rule(
        "field_missing",
        HISTORY,
        field_missing,
        WARN,
        {"report_days": REPORT_DAYS},
        tables=TABLES,
    ),
    Rule(
        "equity_roll",
        HISTORY,
        equity_roll,
        INFO,
        {
            "min_gap": Setting(0.15, 0.01, 10.0),
            "max_times": Setting(8.0, 1.0, 1000.0),
            "report_days": REPORT_DAYS,
        },
        tables=TABLES,
    ),
)

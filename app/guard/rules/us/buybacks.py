from datetime import date, timedelta
from operator import itemgetter

from ....core.calendar import TradingCalendar
from ....core.fetch import fetch_table
from ....core.severity import FAIL, INFO, WARN
from ...core import Load, Rule, Setting
from ..common import day, group, hit, num
from .shared import MARKET, PERIOD_END_DAYS, period_key, period_label

BUYBACK_COLUMNS = (
    "symbol,period_start,period_end,fiscal_year,filing_date,shares_purchased,"
    "amount_purchased,average_price,excise_tax,latest_authorized_amount,"
    "latest_authorized_year,remaining_amount"
)

BUYBACKS_ANNUAL = Load(
    "us_buybacks_annual",
    BUYBACK_COLUMNS,
    "period_end",
    days=800,
    sweep_days=2200,
)
BUYBACKS_QUARTERLY = Load(
    "us_buybacks_quarterly",
    f"{BUYBACK_COLUMNS},fiscal_period",
    "period_end",
    days=400,
    sweep_days=2200,
)
REPURCHASES_ANNUAL = Load(
    "us_financials_annual",
    "symbol,period_end,share_repurchases:cash_flow->share_repurchases",
    "period_end",
    days=800,
    sweep_days=2200,
)
REPURCHASES_QUARTERLY = Load(
    "us_financials_quarterly",
    "symbol,period_end,share_repurchases:cash_flow->share_repurchases",
    "period_end",
    days=400,
    sweep_days=2200,
)

BUYBACKS = {
    "annual": BUYBACKS_ANNUAL,
    "quarterly": BUYBACKS_QUARTERLY,
}
WITH_CASH_FLOW = {
    **BUYBACKS,
    "financials_annual": REPURCHASES_ANNUAL,
    "financials_quarterly": REPURCHASES_QUARTERLY,
}

TABLES = ("us_buybacks_annual", "us_buybacks_quarterly")

QUARTERS = ("Q1", "Q2", "Q3", "Q4")

AMOUNT_COLUMNS = (
    "shares_purchased",
    "amount_purchased",
    "average_price",
    "excise_tax",
    "latest_authorized_amount",
    "remaining_amount",
)

# The pipeline keeps an amount at most this many times the cash flow's
# repurchases. Below the cash is kept on purpose: the cash also pays
# shares withheld for taxes and accelerated buybacks paid up front
MAX_TO_CASH_FLOW = {
    "annual": 2.0,
    "quarterly": 4.0,
}

# Closes are read on each period's first and last trading days and on
# every Friday between, one grid for every row so few days are read
GRID_WEEKDAY = 4

# Days asked for in one query, which keeps the list inside the URL
DAYS_PER_QUERY = 100

# Money left under a buyback below this reads as a figure in thousands
MIN_REMAINING_AMOUNT = 1_000_000


def buyback_rows(data: dict) -> list[dict]:
    return [
        *data["annual"],
        *data["quarterly"],
    ]


def trading_day(value) -> str | None:
    found = day(value)

    if found is None:
        return None

    return TradingCalendar.for_market(MARKET).last_trading_day(found).isoformat()


def first_trading_day(found: date) -> date:
    calendar = TradingCalendar.for_market(MARKET)

    while not calendar.is_trading_day(found):
        found += timedelta(days=1)

    return found


def sample_days(row: dict) -> list[str]:
    """
    The closes that bound the price paid without reading every day: the
    period's first and last trading days and each Friday between
    """
    start, end = day(row.get("period_start")), day(row["period_end"])

    if start is None or end is None:
        return []

    calendar = TradingCalendar.for_market(MARKET)
    first, last = first_trading_day(start), calendar.last_trading_day(end)
    friday = first + timedelta(days=(GRID_WEEKDAY - first.weekday()) % 7)
    days = {first, last}

    while friday < last:
        days.add(calendar.last_trading_day(friday))
        friday += timedelta(days=7)

    return sorted(
        found.isoformat()
        for found in days
        if first <= found <= last
    )


class ClosesQuery:
    """
    fetch_table asks for a fresh query for each page, as the client's query
    builder changes in place
    """
    def __init__(self, db, days: tuple) -> None:
        self.db = db
        self.days = days

    def __call__(self):
        return (
            self.db.table("us_daily_data")
            .select("symbol,date,close,market_cap")
            .in_("date", list(self.days))
        )


def read_closes(db, days: tuple) -> dict:
    closes = {}

    for first in range(0, len(days), DAYS_PER_QUERY):
        chunk = days[first:first + DAYS_PER_QUERY]
        rows = fetch_table(ClosesQuery(db, chunk), "us_daily_data")
        closes.update(
            {
                (row["symbol"], str(row["date"])[:10]): row
                for row in rows
            }
        )

    return closes


def period_closes(ctx, db, rows: list[dict]) -> dict:
    """
    The sampled closes of every row, read once per run for every buyback rule
    """
    days = tuple(
        sorted(
            {
                found
                for row in rows
                for found in sample_days(row)
            }
        )
    )

    if not days:
        return {}

    return ctx.once(("us_buyback_closes", days), ClosesReader(db, days))


class ClosesReader:
    def __init__(self, db, days: tuple) -> None:
        self.db = db
        self.days = days

    def __call__(self) -> dict:
        return read_closes(self.db, self.days)


def price_range(closes: dict, row: dict) -> tuple | None:
    """
    The lowest and highest sampled close, or None when the prices do not
    reach back to the period's start (a year begun before 2021)
    """
    days = sample_days(row)

    if not days or (row["symbol"], days[0]) not in closes:
        return None

    prices = [
        close
        for found in days
        if (close := num((closes.get((row["symbol"], found)) or {}).get("close")))
    ]

    if not prices:
        return None

    return min(prices), max(prices)


def market_cap_on_end(closes: dict, row: dict) -> float | None:
    priced = closes.get((row["symbol"], trading_day(row["period_end"])))

    return num((priced or {}).get("market_cap"))


def outside_range(price: float, low: float, high: float, settings: dict) -> bool:
    """
    Closes are adjusted for later spin-offs, which pulls them below what
    was paid (Honeywell's 2021 closes about half its price then), so a
    price above them is allowed much more room than one below
    """
    return price < low / settings["below_ratio"] or price > high * settings["above_ratio"]


class PricedRule(Rule):
    """
    A buyback rule that also reads the close on each period's end. The days
    are known only once the rows are read, so they come after them
    """

    def run(self, ctx, db, settings):
        data = {
            key: ctx.load(db, spec)
            for key, spec in self.loads.items()
        }

        if not any(data.values()):
            return 0, []

        data["closes"] = period_closes(ctx, db, buyback_rows(data))

        return sum(map(len, data.values())), list(self.find(data, ctx, settings))


def broken_shape(row: dict) -> list[str]:
    broken = []

    if row.get("filing_date") and str(row["filing_date"]) < str(row["period_end"]):
        broken.append("filed before its period end")

    if str(row.get("period_start") or "") >= str(row["period_end"]):
        broken.append("period starting on or after its end")

    if any(
        (num(row.get(column)) or 0) < 0
        for column in AMOUNT_COLUMNS
    ):
        broken.append("negative value")

    approved = row.get("latest_authorized_year")

    if approved and approved > int(str(row["period_end"])[:4]):
        broken.append(f"approved in {approved}, after its period end year")

    return broken


def row_shape(data, ctx, settings):
    """
    The rules every buyback row keeps: filed after its period, a period that
    starts before it ends, no negative values and no approval after the period
    """
    for row in buyback_rows(data):
        broken = broken_shape(row)

        if broken:
            yield hit(
                f"{period_label(row)}: {', '.join(broken)}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def year_quarters(year: dict, quarters: list[dict]) -> dict:
    """
    The quarters inside a year by their dates, since a company that moves
    its year end has two years with the same fiscal_year label
    """
    start, end = day(year.get("period_start")), day(year["period_end"])

    if not start or not end:
        return {}

    last_day = end + timedelta(days=PERIOD_END_DAYS)

    return {
        quarter.get("fiscal_period"): quarter
        for quarter in quarters
        if (quarter_end := day(quarter["period_end"]))
        and start < quarter_end <= last_day
    }


def quarters_vs_year(data, ctx, settings):
    """
    The pipeline leaves a derived Q4 empty when the four quarters miss the
    year by more than 3%, so a year off its quarters is two readings apart
    """
    quarters = group(data["quarterly"])

    for year in data["annual"]:
        periods = year_quarters(year, quarters.get(year["symbol"], []))

        if not set(QUARTERS) <= set(periods):
            continue

        for column in ("shares_purchased", "amount_purchased"):
            annual = num(year.get(column))
            parts = [
                num(periods[quarter].get(column))
                for quarter in QUARTERS
            ]

            if not annual or annual <= 0 or None in parts:
                continue

            total = sum(parts)

            if abs(total - annual) / annual > settings["tolerance"]:
                yield hit(
                    f"{period_label(year)}: Q1 to Q4 {column} sum to {total:,.0f}, "
                    f"the year is {annual:,.0f}",
                    symbol=year["symbol"],
                    date=str(year["period_end"]),
                    field=column,
                )


def excise_tax(data, ctx, settings):
    """
    The excise tax is 1% of net repurchases, so one above 5% of the amount
    is a misread figure
    """
    for row in buyback_rows(data):
        tax = num(row.get("excise_tax"))
        amount = num(row.get("amount_purchased"))

        if tax and amount and amount > 0 and tax > amount * settings["max_share"]:
            yield hit(
                f"{period_label(row)}: excise tax {tax:,.0f} on {amount:,.0f} purchased",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def vs_cash_flow(data, ctx, settings):
    """
    The amount is what the company paid for shares, close to the cash flow's
    repurchases, so far above them it was misread. Below them is kept, as
    accelerated buybacks and settlement across quarter ends make it lower
    """
    for kind in ("annual", "quarterly"):
        repurchases = {
            period_key(row): num(row.get("share_repurchases"))
            for row in data[f"financials_{kind}"]
        }

        for row in data[kind]:
            amount = num(row.get("amount_purchased"))
            cash_flow = repurchases.get(period_key(row))

            if not amount or not cash_flow or amount <= 0 or cash_flow <= 0:
                continue

            ratio = amount / cash_flow

            if ratio > MAX_TO_CASH_FLOW[kind]:
                yield hit(
                    f"{period_label(row)}: {amount:,.0f} purchased, {ratio:.2f}x "
                    f"the cash flow's share repurchases {cash_flow:,.0f}",
                    symbol=row["symbol"],
                    date=str(row["period_end"]),
                )


def price_in_range(data, ctx, settings):
    """
    Amount over shares is the average price paid, which sits within the
    period's closes. Far outside them, the shares or the amount were read in
    the wrong unit
    """
    for row in buyback_rows(data):
        shares = num(row.get("shares_purchased"))
        amount = num(row.get("amount_purchased"))
        found = price_range(data["closes"], row)

        if not shares or not amount or not found or shares <= 0 or amount <= 0:
            continue

        low, high = found

        if outside_range(amount / shares, low, high, settings):
            yield hit(
                f"{period_label(row)}: {amount:,.0f} for {shares:,.0f} shares is "
                f"{amount / shares:,.2f} a share, closes ran {low:,.2f} to {high:,.2f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def average_price(data, ctx, settings):
    """
    The average price paid sits within the period's closes, so far outside
    them it was read in the wrong unit or for another class
    """
    for row in buyback_rows(data):
        average = num(row.get("average_price"))
        found = price_range(data["closes"], row)

        if not average or not found or average <= 0:
            continue

        low, high = found

        if outside_range(average, low, high, settings):
            yield hit(
                f"{period_label(row)}: average price {average:,.2f}, "
                f"closes ran {low:,.2f} to {high:,.2f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def remaining_amount(data, ctx, settings):
    """
    The amount left under the buyback is in dollars, so a small figure was
    read in thousands, and one above the market cap was misread
    """
    for row in buyback_rows(data):
        remaining = num(row.get("remaining_amount"))

        if not remaining or remaining <= 0:
            continue

        market_cap = market_cap_on_end(data["closes"], row)

        if remaining < MIN_REMAINING_AMOUNT:
            yield hit(
                f"{period_label(row)}: {remaining:,.0f} left under the buyback, "
                f"a figure in thousands?",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )

        elif market_cap and remaining > market_cap:
            yield hit(
                f"{period_label(row)}: {remaining:,.0f} left under the buyback, "
                f"above the market cap {market_cap:,.0f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def approval_age(data, ctx, settings):
    """
    The newest approval can only stay or move forward, so a year going back
    means an older approval was read as the latest
    """
    for kind in ("annual", "quarterly"):
        for symbol, rows in sorted(group(data[kind]).items()):
            ordered = sorted(rows, key=itemgetter("period_end"))
            newest_row = None

            for row in ordered:
                year = row.get("latest_authorized_year")

                if not year:
                    continue

                if newest_row and year < newest_row["latest_authorized_year"]:
                    yield hit(
                        f"{period_label(row)}: latest approval {year}, "
                        f"{newest_row['period_end']} had {newest_row['latest_authorized_year']}",
                        symbol=symbol,
                        date=str(row["period_end"]),
                    )

                    break

                newest_row = row


def remaining_rises(data, ctx, settings):
    """
    The amount left goes down as shares are bought unless a new approval adds
    to it, so a rise with no new approval read is worth a look. Only each
    company's newest period is compared, the money left the dashboard shows
    """
    for kind in ("annual", "quarterly"):
        for symbol, rows in sorted(group(data[kind]).items()):
            if len(rows) < 2:
                continue

            previous, current = sorted(rows, key=itemgetter("period_end"))[-2:]
            before = num(previous.get("remaining_amount"))
            after = num(current.get("remaining_amount"))
            same_approval = all(
                previous.get(column) == current.get(column)
                for column in ("latest_authorized_year", "latest_authorized_amount")
            )

            if before and after and same_approval and after > before * 1.01:
                yield hit(
                    f"{period_label(current)}: {after:,.0f} left, up from {before:,.0f} "
                    f"with no new approval read",
                    symbol=symbol,
                    date=str(current["period_end"]),
                )


BUYBACK_RULES = (
    Rule("row_shape", BUYBACKS, row_shape, FAIL, tables=TABLES),
    Rule(
        "quarters_vs_year",
        BUYBACKS,
        quarters_vs_year,
        WARN,
        # A few percent off is more often a quarter restated in a later
        # filing than a misread
        {"tolerance": Setting(0.05, 0.0, 1.0)},
        tables=TABLES,
    ),
    Rule(
        "excise_tax",
        BUYBACKS,
        excise_tax,
        FAIL,
        {"max_share": Setting(0.05, 0.0, 1.0)},
        tables=TABLES,
    ),
    Rule("vs_cash_flow", WITH_CASH_FLOW, vs_cash_flow, WARN, tables=TABLES),
    PricedRule(
        "price_in_range",
        BUYBACKS,
        price_in_range,
        FAIL,
        # The pipeline's own band is half the low to twice the high
        {
            "below_ratio": Setting(2.0, 1.01, 100.0),
            "above_ratio": Setting(5.0, 1.01, 100.0),
        },
        tables=TABLES,
    ),
    PricedRule(
        "average_price",
        BUYBACKS,
        average_price,
        WARN,
        # Weekly closes miss the days between, so some room around them
        {
            "below_ratio": Setting(1.25, 1.01, 100.0),
            "above_ratio": Setting(5.0, 1.01, 100.0),
        },
        tables=TABLES,
    ),
    PricedRule("remaining_amount", BUYBACKS, remaining_amount, WARN, tables=TABLES),
    Rule("approval_age", BUYBACKS, approval_age, FAIL, tables=TABLES),
    Rule("remaining_rises", BUYBACKS, remaining_rises, INFO, tables=TABLES),
)

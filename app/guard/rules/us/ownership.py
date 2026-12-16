from operator import itemgetter

from ....core.severity import FAIL, INFO, WARN
from ...core import Load, Rule, Setting
from ..common import day, group, hit, num
from .shared import skip_setting, skipped

import re

FILINGS = "us_substantial_filings"

OWNERSHIP_TYPES = ("activist", "passive")
OWNERSHIP_TAGS = frozenset(
    {
        "investment",
        "divestment",
        "takeover",
        "board-seats",
        "strategic-alternatives",
        "share-transfer",
        "inheritance",
    }
)
RULE_FILED_UNDER = re.compile(r"^Rule 13d-1\([bcd]\)(, Rule 13d-1\([bcd]\))*$")
CUSIP_LENGTH = 9
SHARE_COLUMNS = (
    "shares",
    "sole_voting_power",
    "shared_voting_power",
    "sole_dispositive_power",
    "shared_dispositive_power",
)

FILING_COLUMNS = (
    "symbol,accession_number,holder_cik,holder_name,ownership_type,filing_date,"
    "event_date,cusip,pct_of_class,rule_filed_under,tags,is_latest,"
    + ",".join(SHARE_COLUMNS)
)

ALL_FILINGS = Load(FILINGS, FILING_COLUMNS)
RECENT_FILINGS = Load(
    FILINGS,
    FILING_COLUMNS,
    "filing_date",
    days=30,
    sweep_days=7000,
)

# us_financials counts shares on today's basis, after every later split,
# while a filing counts them as of its date. Only recent filings share the
# basis, so this window stays short in a sweep too
SPLIT_SAFE_FILINGS = Load(
    FILINGS,
    FILING_COLUMNS,
    "filing_date",
    days=30,
)
EMPTY_BODIES = Load(
    FILINGS,
    "symbol,accession_number,filing_date,shares,pct_of_class",
    filters=(("is_", "body", "null"),),
    empty_ok=True,
)
BLANK_BODIES = Load(
    FILINGS,
    "symbol,accession_number,filing_date,shares,pct_of_class",
    filters=(("eq", "body", ""),),
    empty_ok=True,
)

# Filers measuring stakes against different share bases or classes, so
# their latest stakes add up past 100% (DATA_SCHEMA.md)
MIXED_BASES = ("CVNA", "IBKR", "TKO", "TSN")
NEWEST_FILING = Load(
    FILINGS,
    "symbol,filing_date",
    "filing_date",
    days=120,
    scoped=False,
    empty_ok=True,
)
SHARES_OUTSTANDING = Load(
    "us_financials_quarterly",
    "symbol,period_end,shares_outstanding:balance_sheet->shares_outstanding",
)


def holder(row: dict) -> str:
    return row.get("holder_cik") or row.get("holder_name") or "?"


def filing_label(row: dict) -> str:
    return f"{row['symbol']} {row['accession_number']}"


def broken_shape(row: dict) -> list[str]:
    """
    The rules staging and sql/us_substantial_filings.sql hold a row to.
    Supabase has no check constraint on this table, so a row breaking them
    can be pushed
    """
    broken = []

    if row.get("ownership_type") not in OWNERSHIP_TYPES:
        broken.append(f"ownership_type {row.get('ownership_type')}")

    percent = num(row.get("pct_of_class"))

    if percent is not None and not 0 <= percent <= 100:
        broken.append(f"pct_of_class {percent:g}")

    if any(
        (num(row.get(column)) or 0) < 0
        for column in SHARE_COLUMNS
    ):
        broken.append("a negative share count")

    if row.get("event_date") and str(row["event_date"]) > str(row.get("filing_date") or ""):
        broken.append(f"event {row['event_date']} after its filing {row.get('filing_date')}")

    unknown_tags = set(row.get("tags") or []) - OWNERSHIP_TAGS

    if unknown_tags:
        broken.append(f"tags {', '.join(sorted(unknown_tags))}")

    rule = row.get("rule_filed_under")

    if rule and not RULE_FILED_UNDER.match(rule):
        broken.append(f"rule_filed_under {rule}")

    if row.get("cusip") and len(row["cusip"]) != CUSIP_LENGTH:
        broken.append(f"CUSIP {row['cusip']}")

    return broken


def row_shape(data, ctx, settings):
    """
    The rules staging holds a 13D or 13G to: a known ownership type, a percent
    of 100 or less, an event before its filing, known tags, rule and CUSIP
    """
    for row in data["filings"]:
        broken = broken_shape(row)

        if broken:
            yield hit(
                f"{filing_label(row)}: {', '.join(broken)}",
                symbol=row["symbol"],
                id=row["accession_number"],
            )


def one_latest(data, ctx, settings):
    """
    The pipeline links one holder across CIKs and names, and only that
    holder's newest filing is latest. So a CIK never has two latest filings
    on a company, and a company with filings always has a latest one
    """
    latest_by_cik = {}

    for row in data["filings"]:
        if row.get("is_latest"):
            latest_by_cik.setdefault((row["symbol"], holder(row)), []).append(row)

    for (symbol, holder_key), rows in sorted(latest_by_cik.items()):
        if len(rows) > 1:
            yield hit(
                f"{symbol}: {len(rows)} latest filings for holder {holder_key} "
                f"({rows[0].get('holder_name')}), expected 1",
                symbol=symbol,
                field=holder_key,
            )

    with_latest = {
        symbol
        for symbol, _holder_key in latest_by_cik
    }

    with_filings = {
        row["symbol"]
        for row in data["filings"]
    }

    for symbol in sorted(with_filings - with_latest):
        yield hit(
            f"{symbol}: filings but none marked latest",
            symbol=symbol,
        )


def shares_history(rows: list[dict]) -> dict:
    """
    Each company's share counts by period end, oldest first, so a filing is
    compared with the count of its own time and not one after a split
    """
    history = {}

    for row in sorted(rows, key=itemgetter("period_end")):
        shares = num(row.get("shares_outstanding"))

        if shares and shares > 0:
            history.setdefault(row["symbol"], []).append((str(row["period_end"])[:10], shares))

    return history


def shares_on(history: list[tuple], on_day: str) -> float | None:
    found = None

    for period_end, shares in history:
        if period_end > on_day:
            break

        found = shares

    return found


def class_size(data, ctx, settings):
    """
    Shares over percent of class is the size of the class, which sits near
    the company's shares outstanding at the time. Far from it, the shares or
    the percent were read wrong
    """
    history = shares_history(data["outstanding"])

    for row in data["filings"]:
        shares = num(row.get("shares"))
        percent = num(row.get("pct_of_class"))
        as_of = str(row.get("event_date") or row.get("filing_date") or "")[:10]
        company_shares = shares_on(history.get(row["symbol"], []), as_of)

        if not shares or not company_shares:
            continue

        if not percent or percent < settings["min_percent"]:
            continue

        ratio = shares / (percent / 100) / company_shares

        if not 1 / settings["max_ratio"] <= ratio <= settings["max_ratio"]:
            yield hit(
                f"{filing_label(row)}: {shares:,.0f} shares as {percent:g}% is a class of "
                f"{ratio:.1f}x the {company_shares:,.0f} shares outstanding on {as_of}",
                symbol=row["symbol"],
                id=row["accession_number"],
            )


def body_missing(data, ctx, settings):
    """
    A filing that reports no stake has nothing to say, so only one with
    shares or a percent needs a body
    """
    for row in [*data["empty"], *data["blank"]]:
        if num(row.get("shares")) is None and num(row.get("pct_of_class")) is None:
            continue

        yield hit(
            f"{filing_label(row)}: filed {row['filing_date']} with no body text",
            symbol=row["symbol"],
            id=row["accession_number"],
        )


def over_owned(data, ctx, settings):
    """
    The latest stakes of different holders cannot add up past the whole class,
    except where holders count on different class bases
    """
    skip = skipped(settings)

    for symbol, rows in sorted(group(data["filings"]).items()):
        if symbol in skip:
            continue

        total = sum(
            num(row.get("pct_of_class")) or 0
            for row in rows
            if row.get("is_latest")
        )

        if total > settings["max_percent"]:
            yield hit(
                f"{symbol}: latest stakes add up to {total:.1f}% of the class",
                symbol=symbol,
            )


def quiet(data, ctx, settings):
    """
    Our companies get a few 13D or 13G filings a week. None for weeks means
    the ownership run stopped finding them
    """
    newest = max(
        (
            found
            for row in data["newest"]
            if (found := day(row["filing_date"]))
        ),
        default=None,
    )

    if newest is None or (ctx.today - newest).days > settings["max_quiet_days"]:
        yield hit(
            f"{FILINGS}: newest filing {newest}, none in {settings['max_quiet_days']} days",
            field="filing_date",
        )


OWNERSHIP_RULES = (
    Rule("row_shape", {"filings": RECENT_FILINGS}, row_shape, FAIL),
    Rule("one_latest", {"filings": ALL_FILINGS}, one_latest, FAIL),
    Rule(
        "class_size",
        {
            "filings": SPLIT_SAFE_FILINGS,
            "outstanding": SHARES_OUTSTANDING,
        },
        class_size,
        WARN,
        {
            "max_ratio": Setting(10.0, 1.1, 1000.0),
            # Below this the percent is rounded too coarsely to size the class
            "min_percent": Setting(1.0, 0.0, 100.0),
        },
        tables=(FILINGS,),
    ),
    Rule(
        "body_missing",
        {
            "empty": EMPTY_BODIES,
            "blank": BLANK_BODIES,
        },
        body_missing,
        WARN,
    ),
    Rule(
        "over_owned",
        {"filings": ALL_FILINGS},
        over_owned,
        INFO,
        {
            "max_percent": Setting(100.0, 50.0, 1000.0),
            "skip_symbols": skip_setting(
                MIXED_BASES,
                "Companies whose filers measure stakes on different share bases",
            ),
        },
    ),
    Rule(
        "quiet",
        {"newest": NEWEST_FILING},
        quiet,
        INFO,
        {"max_quiet_days": Setting(21, 3, 120)},
    ),
)

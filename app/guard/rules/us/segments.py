from operator import itemgetter

from ....core.severity import FAIL, INFO, WARN
from ...core import Load, Rule, Setting
from ..common import group, hit, num
from .shared import period_key, period_label, skip_setting, skipped

import re


# The JSON of each line: {total, product[], segment[], geography[]}
DIMENSIONS = ("product", "segment", "geography")
METRICS = ("revenue", "operating_income", "depreciation", "assets")

# Product and geography each split the whole revenue, so their lines add
# up to the total. Segment lines can carry eliminations and are left out
SUMMED_DIMENSIONS = ("product", "geography")

# An XBRL member name that was never turned into its label
MEMBER_LABEL = re.compile(r"Member\]?$|\[Member\]")

# Labels compared without case, spaces or punctuation
LABEL_NOISE = re.compile(r"[^a-z0-9]")

SEGMENT_COLUMNS = (
    "revenue:income_statement->revenue,"
    "operating_income:income_statement->operating_income,"
    "depreciation:income_statement->depreciation,"
    "assets:balance_sheet->assets"
)

SEGMENTS_ANNUAL = Load(
    "us_segments_annual",
    f"symbol,period_end,fiscal_year,{SEGMENT_COLUMNS}",
    "period_end",
    days=800,
    sweep_days=2200,
)
SEGMENTS_QUARTERLY = Load(
    "us_segments_quarterly",
    f"symbol,period_end,fiscal_year,fiscal_period,{SEGMENT_COLUMNS}",
    "period_end",
    days=400,
    sweep_days=2200,
)
FINANCIALS_ANNUAL = Load(
    "us_financials_annual",
    "symbol,period_end,fiscal_year,revenue:income_statement->revenue",
    "period_end",
    days=800,
    sweep_days=2200,
)
FINANCIALS_QUARTERLY = Load(
    "us_financials_quarterly",
    "symbol,period_end,fiscal_year,fiscal_period,revenue:income_statement->revenue",
    "period_end",
    days=400,
    sweep_days=2200,
)

SEGMENTS = {
    "annual": SEGMENTS_ANNUAL,
    "quarterly": SEGMENTS_QUARTERLY,
}
WITH_FINANCIALS = {
    **SEGMENTS,
    "financials_annual": FINANCIALS_ANNUAL,
    "financials_quarterly": FINANCIALS_QUARTERLY,
}

TABLES = ("us_segments_annual", "us_segments_quarterly")


def segment_rows(data: dict) -> list[dict]:
    return [
        *data["annual"],
        *data["quarterly"],
    ]


def lines(row: dict, metric: str, dimension: str) -> list[dict]:
    block = row.get(metric) or {}

    return [
        line
        for line in block.get(dimension) or []
        if isinstance(line, dict)
    ]


def paired_financials(data: dict) -> list[tuple]:
    """
    Each segment row with the financials row of its period, None when the
    financials have no such period
    """
    pairs = []

    for kind in ("annual", "quarterly"):
        financials = {
            period_key(row): row
            for row in data[f"financials_{kind}"]
        }

        for row in data[kind]:
            pairs.append((row, financials.get(period_key(row))))

    return pairs


def on_financials(data, ctx, settings):
    """
    Segments are read from the same filing as the financials, so their
    period and fiscal labels should match
    """
    for row, financials in paired_financials(data):
        if financials is None:
            yield hit(
                f"{period_label(row)}: no financials row for this period",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )

            continue

        labels = ("fiscal_year", "fiscal_period")
        differ = [
            label
            for label in labels
            if row.get(label) != financials.get(label)
        ]

        if differ:
            yield hit(
                f"{period_label(row)}: financials label this period "
                f"{financials.get('fiscal_period') or 'FY'} {financials.get('fiscal_year')}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def revenue_vs_financials(data, ctx, settings):
    """
    The segment total is the company's revenue, so it matches the financials.
    The skipped companies report segment revenue on another basis
    """
    skip = skipped(settings)

    for row, financials in paired_financials(data):
        if financials is None or row["symbol"] in skip:
            continue

        total = num((row.get("revenue") or {}).get("total"))
        revenue = num(financials.get("revenue"))

        if not total or not revenue or revenue <= 0:
            continue

        if abs(total - revenue) / revenue > settings["tolerance"]:
            yield hit(
                f"{period_label(row)}: segment revenue total {total:,.0f}, financials revenue "
                f"{revenue:,.0f}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def breakdown_above_total(data, ctx, settings):
    """
    A dimension's lines split the total, so they cannot add up to much more
    than it
    """
    for row in segment_rows(data):
        total = num((row.get("revenue") or {}).get("total"))

        if not total or total <= 0:
            continue

        for dimension in SUMMED_DIMENSIONS:
            values = [
                num(line.get("value")) or 0
                for line in lines(row, "revenue", dimension)
            ]

            if values and sum(values) > total * settings["max_ratio"]:
                yield hit(
                    f"{period_label(row)}: {dimension} revenue lines sum to {sum(values):,.0f}, "
                    f"the total is {total:,.0f}",
                    symbol=row["symbol"],
                    date=str(row["period_end"]),
                )


def member_labels(data, ctx, settings):
    """
    Labels are the filing's own names, so an XBRL member name means the label
    lookup failed
    """
    for row in segment_rows(data):
        found = sorted(
            {
                line.get("label")
                for metric in METRICS
                for dimension in DIMENSIONS
                for line in lines(row, metric, dimension)
                if MEMBER_LABEL.search(str(line.get("label") or ""))
            }
        )

        if found:
            yield hit(
                f"{period_label(row)}: XBRL member names as labels ({', '.join(found[:3])})",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def negative_assets(data, ctx, settings):
    """
    A segment's assets are never negative, so a negative one was misread
    """
    for row in segment_rows(data):
        negative = [
            line.get("label")
            for dimension in DIMENSIONS
            for line in lines(row, "assets", dimension)
            if (num(line.get("value")) or 0) < 0
        ]

        if negative:
            yield hit(
                f"{period_label(row)}: negative assets on {', '.join(map(str, negative[:3]))}",
                symbol=row["symbol"],
                date=str(row["period_end"]),
            )


def spellings(rows: list[dict]) -> dict:
    found = {}

    for row in rows:
        for metric in METRICS:
            for dimension in DIMENSIONS:
                for line in lines(row, metric, dimension):
                    label = str(line.get("label") or "")
                    plain = LABEL_NOISE.sub("", label.lower())

                    if plain:
                        found.setdefault((dimension, plain), set()).add(label)

    return found


def label_drift(data, ctx, settings):
    """
    One line spelled two ways splits its history in two, as the dashboard
    keys a line by its label. Each filing keeps its own wording, so only
    a newest period that spells a line unlike the period before it is new
    """
    for kind in ("annual", "quarterly"):
        for symbol, rows in sorted(group(data[kind]).items()):
            ordered = sorted(rows, key=itemgetter("period_end"))

            if len(ordered) < 2:
                continue

            newest, previous = ordered[-1], spellings(ordered[-2:-1])

            for (dimension, plain), labels in sorted(spellings([newest]).items()):
                before = previous.get((dimension, plain), set())

                if before and not before & labels:
                    yield hit(
                        f"{period_label(newest)}: {dimension} line "
                        f"{' / '.join(sorted(labels))}, the period before "
                        f"{' / '.join(sorted(before))}",
                        symbol=symbol,
                        field=plain,
                    )


def behind_financials(data, ctx, settings):
    """
    Segments come from the same filings as the financials, so segments periods
    behind them mean the run missed some
    """
    for kind in ("annual", "quarterly"):
        newest_segment = {
            symbol: max(
                rows,
                key=itemgetter("period_end"),
            )["period_end"]
            for symbol, rows in group(data[kind]).items()
        }

        for symbol, rows in sorted(group(data[f"financials_{kind}"]).items()):
            if symbol not in newest_segment:
                continue

            newer = [
                row["period_end"]
                for row in rows
                if str(row["period_end"]) > str(newest_segment[symbol])
            ]

            if len(newer) > settings["max_periods"]:
                yield hit(
                    f"{symbol}: newest {kind} segments end {newest_segment[symbol]}, "
                    f"{len(newer)} financials periods after it",
                    symbol=symbol,
                    field=kind,
                )


SEGMENT_RULES = (
    Rule("on_financials", WITH_FINANCIALS, on_financials, FAIL, tables=TABLES),
    Rule(
        "revenue_vs_financials",
        WITH_FINANCIALS,
        revenue_vs_financials,
        WARN,
        {
            "tolerance": Setting(0.02, 0.0, 1.0),
            "skip_symbols": skip_setting(
                # Banks report segment revenue net of interest expense, and
                # APO's segment figures are its own earnings measures
                ("RJF", "FITB", "HBAN", "MTB", "NTRS", "STT", "C", "AMP", "APO", "PM"),
                "Companies whose segment revenue is defined apart from total revenue",
            ),
        },
        tables=TABLES,
    ),
    Rule(
        "breakdown_above_total",
        SEGMENTS,
        breakdown_above_total,
        FAIL,
        {"max_ratio": Setting(1.1, 1.0, 10.0)},
        tables=TABLES,
    ),
    Rule("member_labels", SEGMENTS, member_labels, FAIL, tables=TABLES),
    Rule("negative_assets", SEGMENTS, negative_assets, FAIL, tables=TABLES),
    Rule("label_drift", SEGMENTS, label_drift, INFO, tables=TABLES),
    Rule(
        "behind_financials",
        WITH_FINANCIALS,
        behind_financials,
        INFO,
        {"max_periods": Setting(1, 0, 20)},
        tables=TABLES,
    ),
)

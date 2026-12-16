from __future__ import annotations

from ..core.fetch import ORDER_KEYS
from .registry import TARGETS
from .settings import SettingsStore

import inspect
import logging

logger = logging.getLogger(__name__)

US_PREFIX = "us_"

# The rows one finding gets, shared by the tables its rule reads, with enough
# of each table to see a trend
EVIDENCE_ROWS = 8
MIN_ROWS_PER_TABLE = 4


def applies(finding: dict) -> bool:
    """
    Only US findings get this input. IDX and SGX findings keep layer 2's own
    evidence, untouched
    """
    return str(finding.get("target") or "").startswith(US_PREFIX)


def find_check(target: str, check: str):
    found = TARGETS.get(target)

    if found is None:
        return None

    return next(
        (
            candidate
            for candidate in found.checks
            if candidate.name == check
        ),
        None,
    )


def symbol_of(finding: dict):
    symbol = (finding.get("key") or {}).get("symbol")

    if isinstance(symbol, list):
        return symbol[0] if symbol else None

    return symbol


def upper_bound(period) -> str | None:
    """
    The last day a finding's period covers: a year runs to its 31 December,
    and a date is itself
    """
    text = str(period or "")

    if len(text) == 4 and text.isdigit():
        return f"{text}-12-31"

    if len(text) >= 10:
        return text[:10]

    return None


def sources(rule) -> list[tuple]:
    """
    Every table the rule reads, once each, with all the columns its loads ask
    for. A rule comparing two tables needs both sides, and a rule reading
    annual and quarterly rows needs the kind its finding is about
    """
    found: dict = {}

    for spec in rule.loads.values():
        columns, date_column = found.get(spec.table, ([], None))

        for column in spec.columns.split(","):
            if column.strip() not in columns:
                columns.append(column.strip())

        found[spec.table] = (columns, date_column or spec.date_column)

    return [
        (table, columns, date_column)
        for table, (columns, date_column) in found.items()
    ]


def match(finding: dict, table: str, columns: list) -> tuple | None:
    """
    The column and value that pick the finding's rows out of a table: its
    symbol, or for a table keyed by something else, such as a macro series,
    the finding's field
    """
    symbol = symbol_of(finding)

    if isinstance(symbol, str) and "symbol" in columns:
        return "symbol", symbol

    identity = (ORDER_KEYS.get(table) or ("symbol",))[0]
    field = (finding.get("key") or {}).get("field")

    if identity != "symbol" and isinstance(field, str) and identity in columns:
        return identity, field

    return None


def lookups(finding: dict) -> list[tuple]:
    check = find_check(finding["target"], finding["check_name"])

    if check is None or not check.loads:
        return []

    return [
        (table, columns, date_column, found)
        for table, columns, date_column in sources(check)
        if (found := match(finding, table, columns))
    ]


def evidence(db, finding: dict) -> dict:
    """
    Recent rows of each table the rule reads, on or before the finding's
    period, newest first, keyed by table
    """
    planned = lookups(finding)

    if not planned:
        return {}

    limit = max(EVIDENCE_ROWS // len(planned), MIN_ROWS_PER_TABLE)
    rows_by_table = {}

    for table, columns, date_column, (column, value) in planned:
        try:
            query = db.table(table).select(",".join(columns)).eq(column, value)

            if date_column:
                upper = upper_bound(finding.get("period"))

                if upper:
                    query = query.lte(date_column, upper)

                query = query.order(date_column, desc=True)

            rows = query.limit(limit).execute().data or []

        except Exception:
            logger.warning(
                "evidence for %s from %s unavailable",
                finding.get("fingerprint"),
                table,
                exc_info=True,
            )
            continue

        if rows:
            rows_by_table[table] = rows

    return rows_by_table


class RuleNotes:
    """
    What a US check tests and the thresholds it ran with, so a finding with
    few or no rows still says what was checked. The stored settings are read
    on the first US finding, so an export without one reads nothing more
    """

    def __init__(self, db):
        self.db = db
        self.store = None

    def about(self, finding: dict) -> dict:
        if not applies(finding):
            return {}

        check = find_check(finding["target"], finding["check_name"])

        if check is None:
            return {}

        if self.store is None:
            self.store = SettingsStore.load(self.db)

        resolved = self.store.resolve(finding["target"], check.name, check.settings)
        settings = {
            name: value
            for name, value in resolved.items()
            if name != "enabled"
        }
        about = {"settings": settings}
        description = inspect.getdoc(getattr(check, "find", None) or type(check))

        if description:
            about["description"] = " ".join(description.split())

        return about

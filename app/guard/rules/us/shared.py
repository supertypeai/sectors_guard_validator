from ....core.severity import FAIL
from ...core import Check, Load, Setting, parse_ts
from ..common import hit

MARKET = "US"

# A quarter and its year can end a few days apart (52 and 53-week years)
PERIOD_END_DAYS = 7

COMPANIES = Load(
    "us_companies",
    "symbol,cik,name,reporting_currency,sector,fiscal_year_end,indices,is_active",
)

SPREAD = {
    "max_symbols": Setting(
        20,
        1,
        600,
        help="More companies than this become one finding",
    ),
}


def active_symbols(companies: list[dict]) -> set:
    return {
        company["symbol"]
        for company in companies
        if company.get("is_active")
    }


def skipped(settings: dict, name: str = "skip_symbols") -> set:
    """
    Skip lists are settings, so a known case can be added or dropped from
    the dashboard without a release
    """
    return {
        symbol.strip().upper()
        for symbol in str(settings.get(name) or "").split(",")
        if symbol.strip()
    }


def skip_setting(symbols: tuple = (), description: str = "") -> Setting:
    return Setting(
        ",".join(symbols),
        help=description or "Comma-separated symbols this rule leaves out",
    )


def fiscal_label(row: dict) -> str:
    return f"{row.get('fiscal_period') or 'FY'} {row.get('fiscal_year')}"


def period_label(row: dict) -> str:
    return f"{row['symbol']} {fiscal_label(row)} ({row['period_end']})"


def period_key(row: dict) -> tuple:
    return row["symbol"], str(row["period_end"])[:10]


def spread(
    items: list[tuple],
    settings: dict,
    table: str,
    summary: str,
    noun: str = "companies",
    key: str = "symbol",
):
    """
    A run that stops halfway breaks hundreds of companies at once, which reads
    better as one finding than as hundreds. Each item is (key value, message)
    """
    if len(items) > settings["max_symbols"]:
        first_symbol, last_symbol = items[0][0], items[-1][0]

        yield hit(
            f"{table}: {summary} for {len(items)} {noun} "
            f"({first_symbol} to {last_symbol})",
            field=table,
        )

        return

    for key_value, message in items:
        yield hit(message, **{key: key_value})


class RunLanded(Check):
    """
    A run that rewrites rows of a table stamps their updated_at, so its
    newest value is the last run that landed. Dagu's runs are out of the
    guard's sight, and this is how a stopped run shows
    """

    name = "run_landed"
    SEVERITY = FAIL

    def __init__(self, table: str, job: str, max_age_hours: int, tables: tuple = ()):
        self.table, self.job = table, job
        self.tables = tables or (table,)
        self.SETTINGS = {
            "max_age_hours": Setting(max_age_hours, 1, 240),
        }

    def run(self, ctx, db, settings):
        rows = (
            db.table(self.table)
            .select("updated_at")
            .order("updated_at", desc=True)
            .limit(1)
            .execute()
            .data
        )
        landed = parse_ts(rows[0]["updated_at"]) if rows else None

        if landed is None:
            return 0, [hit(f"{self.table} has no rows", field=self.table)]

        age_hours = (ctx.now - landed).total_seconds() / 3600

        if age_hours <= settings["max_age_hours"]:
            return 1, []

        return 1, [
            hit(
                f"{self.table}: last written {landed:%Y-%m-%d %H:%M} UTC, "
                f"{age_hours:.0f} hours ago (allowed {settings['max_age_hours']}): "
                f"did sectors_us_pipeline {self.job} run?",
                field="updated_at",
            )
        ]

from ...core import Load, Setting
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


def period_label(row: dict) -> str:
    period = row.get("fiscal_period") or "FY"

    return f"{row['symbol']} {period} {row.get('fiscal_year')} ({row['period_end']})"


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

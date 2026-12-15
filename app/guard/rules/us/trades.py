from ....core.severity import FAIL, WARN
from ...core import Load, Rule, Setting
from ..common import day, hit, num

TRADES = "us_politician_trades"

CHAMBERS = ("house", "senate", "executive")
OWNERS = ("self", "spouse", "joint", "dependent child")
TRANSACTION_TYPES = ("buy", "sell", "exchange")
SALE_TYPES = ("full", "partial")

# The STOCK Act's reports start in 2012, so an older trade date is a misread
EARLIEST_TRADE = "2008-01-01"

EXECUTIVE_DOC_PREFIX = "OGE-"

TRADE_COLUMNS = (
    "doc_id,row_index,symbol,chamber,state,owner,transaction_type,sale_type,"
    "transaction_date,filing_date,amount_low,amount_high"
)

RECENT_TRADES = Load(
    TRADES,
    TRADE_COLUMNS,
    "filing_date",
    days=30,
    sweep_days=7000,
)
NEWEST_TRADES = Load(
    TRADES,
    "chamber,filing_date",
    "filing_date",
    days=180,
    scoped=False,
    empty_ok=True,
)
ALL_COMPANIES = Load("us_companies", "symbol")


def trade_label(row: dict) -> str:
    return f"{row['doc_id']} row {row['row_index']} ({row.get('symbol')})"


def sale_type_fits(row: dict) -> bool:
    """
    A sale is full or partial, and an executive sale may say neither, as
    the OGE form has no such column. Buys and exchanges have none
    """
    if row.get("transaction_type") != "sell":
        return row.get("sale_type") is None

    if row.get("sale_type") is None:
        return row.get("chamber") == "executive"

    return row["sale_type"] in SALE_TYPES


def broken_shape(row: dict) -> list[str]:
    """
    The rules staging and sql/us_politician_trades.sql hold a row to.
    Supabase has no check constraint on this table, so a row breaking them
    can be pushed
    """
    broken = []

    for column, allowed in (
        ("chamber", CHAMBERS),
        ("owner", OWNERS),
        ("transaction_type", TRANSACTION_TYPES),
    ):
        if row.get(column) not in allowed:
            broken.append(f"{column} {row.get(column)}")

    if not sale_type_fits(row):
        broken.append(f"sale_type {row.get('sale_type')} on a {row.get('transaction_type')}")

    low, high = num(row.get("amount_low")), num(row.get("amount_high"))

    if low is not None and high is not None and low >= high:
        broken.append(f"amount bracket {low:,.0f} to {high:,.0f}")

    if str(row.get("transaction_date") or "") < EARLIEST_TRADE:
        broken.append(f"traded {row.get('transaction_date')}")

    if row.get("chamber") == "executive":
        if not str(row["doc_id"]).startswith(EXECUTIVE_DOC_PREFIX):
            broken.append(f"executive doc_id without {EXECUTIVE_DOC_PREFIX}")

        if row.get("state"):
            broken.append(f"executive with state {row['state']}")

    return broken


def row_shape(data, ctx, settings):
    """
    The rules staging and the SQL hold a trade to: a known chamber, owner and
    transaction type, a sale type that fits it, a valid amount bracket, a
    trade date from 2008, and executive rows shaped as such
    """
    for row in data["trades"]:
        broken = broken_shape(row)

        if broken:
            yield hit(
                f"{trade_label(row)}: {', '.join(broken)}",
                symbol=row.get("symbol"),
                id=f"{row['doc_id']}/{row['row_index']}",
            )


def filed_before_trade(data, ctx, settings):
    """
    A few reports are notifications filed before the trade itself, so this
    is a warning on new rows only
    """
    for row in data["trades"]:
        traded, filed = day(row.get("transaction_date")), day(row.get("filing_date"))

        if traded and filed and traded > filed:
            yield hit(
                f"{trade_label(row)}: traded {traded}, after its filing {filed}",
                symbol=row.get("symbol"),
                id=f"{row['doc_id']}/{row['row_index']}",
            )


def symbol_known(data, ctx, settings):
    """
    Trades are kept only for our companies, so a symbol outside
    us_companies was matched to the wrong ticker
    """
    known = {
        row["symbol"]
        for row in data["companies"]
    }

    for row in data["trades"]:
        if row.get("symbol") not in known:
            yield hit(
                f"{trade_label(row)}: symbol {row.get('symbol')} is not in us_companies",
                symbol=row.get("symbol"),
                id=f"{row['doc_id']}/{row['row_index']}",
            )


def chamber_fresh(data, ctx, settings):
    """
    House members file within 45 days of a trade and the executive branch
    within 30, so weeks without one new row means a run stopped
    """
    limits = {
        "house": settings["house_max_days"],
        "executive": settings["executive_max_days"],
    }

    for chamber, limit in limits.items():
        newest = max(
            (
                found
                for row in data["newest"]
                if row.get("chamber") == chamber and (found := day(row["filing_date"]))
            ),
            default=None,
        )

        if newest is None or (ctx.today - newest).days > limit:
            yield hit(
                f"{TRADES}: newest {chamber} filing {newest}, none in {limit} days",
                field=chamber,
            )


TRADE_RULES = (
    Rule("row_shape", {"trades": RECENT_TRADES}, row_shape, FAIL),
    Rule("filed_before_trade", {"trades": RECENT_TRADES}, filed_before_trade, WARN),
    Rule(
        "symbol_known",
        {
            "trades": RECENT_TRADES,
            "companies": ALL_COMPANIES,
        },
        symbol_known,
        FAIL,
        tables=(TRADES,),
    ),
    Rule(
        "chamber_fresh",
        {"newest": NEWEST_TRADES},
        chamber_fresh,
        WARN,
        {
            "house_max_days": Setting(14, 1, 120),
            "executive_max_days": Setting(60, 1, 365),
        },
    ),
)

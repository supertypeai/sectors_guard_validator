from calendar import monthrange
from datetime import date, datetime, timedelta, timezone

from ..core.fetch import fetch_table
from ..core.severity import FAIL, WARN, legacy_status, to_legacy
from ..database.connection import get_supabase_client

import json


GUARD_NAME = "sgx_periodic_guard"

PERIODIC_TABLE = "sgx_periodic_financial"
ANNUAL_TABLE = "sgx_financials_annual"
COMPANY_TABLE = "sgx_company_report"
LISTING_TABLE = "sgx_companies"

PERIODIC_COLUMNS = (
    "symbol,date,period,financial_year,"
    "income_statement,balance_sheet,cash_flow,source_url"
)

PERIODS = ["H1", "H2"]

REQUIRED_COLUMNS = ["symbol", "date", "period", "financial_year", "source_url"]

STATEMENT_KEYS = ["income_statement", "balance_sheet", "cash_flow"]

# Lines nearly every filing prints, a null here is a statement the pipeline
# could not read
KEY_FIGURES = [
    ("income_statement", "total_revenue"),
    ("income_statement", "net_income"),
    ("balance_sheet", "total_asset"),
    ("balance_sheet", "total_equity"),
]

# Assets = liabilities + equity holds on every stored row, so a gap is a misread
MAX_BALANCE_GAP = 0.01

# (one part, the other part, their total)
BALANCE_SHEET_PARTS = [
    ("total_current_asset", "total_non_current_asset", "total_asset"),
    (
        "total_current_liabilities",
        "total_non_current_liabilities",
        "total_liabilities",
    ),
]

CASH_FLOW_ACTIVITIES = [
    "operating_cash_flow",
    "investing_cash_flow",
    "financing_cash_flow",
]

# The pipeline stores net_cash_flow as operating + investing + financing, an
# exchange rate line printed inside the net change is taken out
# (exclude_exchange_effect), so the three add up to it on a correct row
MAX_CASH_FLOW_GAP = 0.01

# Same band the pipeline flags: an H1 holding one quarter makes H2 about twice
# H1 or more
MAX_HALF_YEAR_RATIO = 1.8

# The annual table is a reference, not the ground truth. It converts the whole
# year at the year-end rate and defines some lines its own way
MAX_ANNUAL_GAP = 0.05

# annual_mismatch only: year-end FX alone moves a year 5-10%
MAX_ANNUAL_MISMATCH = 0.10

# Its net_income is the owners' share, net_income_after_taxes the total, the
# halves may print either
ANNUAL_FIELDS = {
    "total_revenue": ("total_revenue",),
    "net_income": ("net_income_after_taxes", "net_income"),
}

# Gross vs net and insurance revenue: the annual table's revenue is not the
# filing's for these
ANNUAL_REVENUE_SKIP_SECTORS = {"Financial Services"}

# A unit or currency slip moves a figure 1000x, a real business change rarely 20x
MAX_PERIOD_JUMP = 20

JUMP_FIELDS = [
    ("income_statement", "total_revenue"),
    ("balance_sheet", "total_asset"),
]

TOP_SYMBOLS = 100

# The backfill loaded halves from this period end on; earlier ones were never loaded
HISTORY_START = "2023-06-30"

# A half year is announced within about 3 months of its end, so a top issuer's
# newest half should be no older than this
MAX_LATEST_AGE_DAYS = 300

AMOUNT_UNITS = [
    (1_000_000_000, "B"),
    (1_000_000, "M"),
    (1_000, "K"),
]


def get_first_half_date(second_half_date: str) -> str:
    period_end = date.fromisoformat(second_half_date)
    month = period_end.month - 6
    year = period_end.year

    if month < 1:
        month += 12
        year -= 1

    return date(year, month, monthrange(year, month)[1]).isoformat()


def get_next_half_date(period_end: str) -> str:
    next_end = date.fromisoformat(period_end)
    month = next_end.month + 6
    year = next_end.year

    if month > 12:
        month -= 12
        year += 1

    return date(year, month, monthrange(year, month)[1]).isoformat()


def is_listing_stub(period_end: str, listed: str | None) -> bool:
    # Listed inside the half: it covers only the months since the IPO
    start = date.fromisoformat(get_first_half_date(period_end)) + timedelta(days=1)

    return listed is not None and start.isoformat() < listed <= period_end


def get_other_period(period: str) -> str:
    return "H2" if period == "H1" else "H1"


def get_financial_year(period_end: str, period: str) -> int:
    # Same label as the pipeline: a year closing in January to June is the
    # previous calendar year, and an H1 is labelled by the year end six months later
    year, month = int(period_end[:4]), int(period_end[5:7])

    if period == "H1":
        month += 6

        if month > 12:
            month -= 12
            year += 1

    return year - 1 if month <= 6 else year


def is_month_end(value: str) -> bool:
    period_end = date.fromisoformat(value)

    return period_end.day == monthrange(period_end.year, period_end.month)[1]


def get_figure(row: dict, statement_key: str, field_name: str) -> float | None:
    return (row.get(statement_key) or {}).get(field_name)


def is_statement_empty(row: dict, statement_key: str) -> bool:
    statement = row.get(statement_key) or {}

    return all(value is None for value in statement.values())


def get_gap(value: float, reference: float) -> float:
    return abs(value - reference) / max(abs(reference), 1)


def parse_metrics(metrics) -> dict:
    if isinstance(metrics, str):
        return json.loads(metrics)

    return metrics or {}


def format_amount(value: float) -> str:
    # 344587000 reads as 344.6M
    for size, unit in AMOUNT_UNITS:
        if abs(value) >= size:
            return f"{value / size:,.1f}{unit}"

    return f"{value:,.0f}"


def build_problem(
    symbol: str | None,
    period_end: str | None,
    message: str,
    metric: str | None = None,
    period: str | None = None,
) -> dict:
    # Shown as columns in the UI: symbol, date, period, field, then the message
    return {
        "symbol": symbol,
        "date": period_end,
        "period": period,
        "metric": metric,
        "message": message,
    }


def build_row_problem(row: dict, message: str, metric: str | None = None) -> dict:
    return build_problem(
        row.get("symbol"), row.get("date"), message, metric, row.get("period")
    )


def get_rows_by_key(rows: list[dict]) -> dict[tuple[str, str], dict]:
    return {(row["symbol"], row["date"]): row for row in rows}


def get_rows_by_symbol(rows: list[dict]) -> dict[str, list[dict]]:
    rows_by_symbol = {}

    for row in rows:
        rows_by_symbol.setdefault(row["symbol"], []).append(row)

    for symbol_rows in rows_by_symbol.values():
        symbol_rows.sort(key=lambda row: row["date"])

    return rows_by_symbol


def get_labelled_rows(rows: list[dict]) -> list[dict]:
    # Rows the date-based checks can read, the rest are already reported
    return [
        row
        for row in rows
        if row.get("date") and row.get("period") in PERIODS
    ]


def pair_halves(
    rows: list[dict], rows_by_key: dict[tuple[str, str], dict]
) -> list[tuple[dict, dict]]:
    pairs = []

    for row in rows:
        if row["period"] != "H2":
            continue

        first_half = rows_by_key.get((row["symbol"], get_first_half_date(row["date"])))

        if first_half is not None:
            pairs.append((first_half, row))

    return pairs


def find_duplicate_keys(rows: list[dict]) -> list[dict]:
    counts = {}

    for row in rows:
        key = (row.get("symbol"), row.get("date"))
        counts[key] = counts.get(key, 0) + 1

    return [
        build_problem(symbol, period_end, f"Stored {count} times")
        for (symbol, period_end), count in counts.items()
        if count > 1
    ]


def find_missing_column(rows: list[dict], column: str) -> list[dict]:
    return [
        build_row_problem(row, f"{column} is empty", column)
        for row in rows
        if row.get(column) in (None, "")
    ]


def find_empty_statements(rows: list[dict], statement_key: str) -> list[dict]:
    # Every field null: the statement was not read, or the pipeline blanked an
    # H2 income statement and cash flow computed as full year minus H1 that came
    # out over 10x H1 revenue (blank_derived_statements)
    return [
        build_row_problem(
            row,
            f"Every {statement_key} field is empty",
            statement_key,
        )
        for row in rows
        if is_statement_empty(row, statement_key)
    ]


def find_missing_figure(
    rows: list[dict], statement_key: str, field_name: str
) -> list[dict]:
    # A fully empty statement is already reported once as empty_statement
    return [
        build_row_problem(
            row,
            f"{field_name} is empty",
            field_name,
        )
        for row in rows
        if get_figure(row, statement_key, field_name) is None
        and not is_statement_empty(row, statement_key)
    ]


def find_unknown_periods(rows: list[dict]) -> list[dict]:
    return [
        build_row_problem(
            row,
            f"period is {row.get('period')!r}, expected H1 or H2",
            "period",
        )
        for row in rows
        if row.get("period") not in PERIODS
    ]


def find_non_month_end_dates(rows: list[dict]) -> list[dict]:
    return [
        build_row_problem(row, "Period end is not a month end")
        for row in rows
        if not is_month_end(row["date"])
    ]


def find_wrong_financial_years(rows: list[dict]) -> list[dict]:
    problems = []

    for row in rows:
        expected_year = get_financial_year(row["date"], row["period"])

        if row.get("financial_year") != expected_year:
            problems.append(
                build_row_problem(
                    row,
                    f"{row['period']} stored as FY{row.get('financial_year')}, "
                    f"expected FY{expected_year}",
                    "financial_year",
                )
            )

    return problems


def find_mislabelled_first_halves(
    rows: list[dict], rows_by_key: dict[tuple[str, str], dict]
) -> list[dict]:
    # Six months before an H2 is its H1, a row there labelled otherwise means
    # one of the two has the wrong period
    problems = []

    for first_half, second_half in pair_halves(rows, rows_by_key):
        if first_half.get("period") != "H1":
            problems.append(
                build_row_problem(
                    first_half,
                    f"period is {first_half.get('period')}, expected H1. The next row, "
                    f"{second_half['date']}, is H2",
                    "period",
                )
            )

    return problems


def find_unbalanced_sheets(rows: list[dict]) -> list[dict]:
    problems = []

    for row in rows:
        total_asset = get_figure(row, "balance_sheet", "total_asset")
        total_liabilities = get_figure(row, "balance_sheet", "total_liabilities")
        total_equity = get_figure(row, "balance_sheet", "total_equity")

        if None in (total_asset, total_liabilities, total_equity) or not total_asset:
            continue

        liabilities_and_equity = total_liabilities + total_equity
        gap = get_gap(liabilities_and_equity, total_asset)

        if gap > MAX_BALANCE_GAP:
            problems.append(
                build_row_problem(
                    row,
                    f"total_asset {format_amount(total_asset)}, "
                    f"total_liabilities + total_equity "
                    f"{format_amount(liabilities_and_equity)}, {gap:.0%} off",
                    "total_asset",
                )
            )

    return problems


def find_unbalanced_parts(rows: list[dict]) -> list[dict]:
    problems = []

    for row in rows:
        for part_name, other_part_name, total_name in BALANCE_SHEET_PARTS:
            part = get_figure(row, "balance_sheet", part_name)
            other_part = get_figure(row, "balance_sheet", other_part_name)
            total = get_figure(row, "balance_sheet", total_name)

            if None in (part, other_part, total) or not total:
                continue

            gap = get_gap(part + other_part, total)

            if gap > MAX_BALANCE_GAP:
                problems.append(
                    build_row_problem(
                        row,
                        f"{part_name} + {other_part_name} "
                        f"{format_amount(part + other_part)}, "
                        f"{total_name} {format_amount(total)}, {gap:.0%} off",
                        total_name,
                    )
                )

    return problems


def find_cash_flow_gaps(rows: list[dict]) -> list[dict]:
    problems = []

    for row in rows:
        activities = [
            get_figure(row, "cash_flow", name)
            for name in CASH_FLOW_ACTIVITIES
        ]
        net_cash_flow = get_figure(row, "cash_flow", "net_cash_flow")

        if None in activities or net_cash_flow is None:
            continue

        # Measured against the largest activity, a net close to zero would
        # make any small gap look huge
        largest_activity = max(abs(value) for value in activities)
        gap = abs(sum(activities) - net_cash_flow) / max(largest_activity, 1)

        if gap > MAX_CASH_FLOW_GAP:
            problems.append(
                build_row_problem(
                    row,
                    f"operating + investing + financing cash flow "
                    f"{format_amount(sum(activities))}, net_cash_flow "
                    f"{format_amount(net_cash_flow)}",
                    "net_cash_flow",
                )
            )

    return problems


def find_negative_revenue(rows: list[dict]) -> list[dict]:
    problems = []

    for row in rows:
        revenue = get_figure(row, "income_statement", "total_revenue")

        if revenue is not None and revenue < 0:
            problems.append(
                build_row_problem(
                    row,
                    f"total_revenue {format_amount(revenue)}",
                    "total_revenue",
                )
            )

    return problems


def find_half_year_ratio_outliers(
    pairs: list[tuple[dict, dict]],
    annual_by_key: dict[tuple[str, str], dict] | None = None,
    listed: dict[str, str] | None = None,
) -> list[dict]:
    problems = []

    for first_half, second_half in pairs:
        if is_listing_stub(first_half["date"], (listed or {}).get(first_half["symbol"])):
            continue

        first_revenue = get_figure(first_half, "income_statement", "total_revenue")
        second_revenue = get_figure(second_half, "income_statement", "total_revenue")

        if not first_revenue or not second_revenue:
            continue

        ratio = second_revenue / first_revenue
        annual = (annual_by_key or {}).get((second_half["symbol"], second_half["date"])) or {}
        annual_revenue = annual.get("total_revenue")

        # Seasonal or lumpy revenue is real when the halves add up to the annual figure
        if annual_revenue and get_gap(first_revenue + second_revenue, annual_revenue) <= MAX_ANNUAL_GAP:
            continue

        if not 1 / MAX_HALF_YEAR_RATIO <= ratio <= MAX_HALF_YEAR_RATIO:
            problems.append(
                build_row_problem(
                    second_half,
                    f"H2 revenue {format_amount(second_revenue)} is {ratio:.2f}x the "
                    f"H1 {first_half['date']} revenue {format_amount(first_revenue)}",
                    "total_revenue",
                )
            )

    return problems


def find_annual_mismatches(
    pairs: list[tuple[dict, dict]],
    annual_by_key: dict[tuple[str, str], dict],
    field_name: str,
    annual_field_names: tuple[str, ...],
    skip_symbols: set[str] = frozenset(),
) -> list[dict]:
    problems = []

    for first_half, second_half in pairs:
        annual = annual_by_key.get((second_half["symbol"], second_half["date"]))

        if annual is None or second_half["symbol"] in skip_symbols:
            continue

        first_value = get_figure(first_half, "income_statement", field_name)
        second_value = get_figure(second_half, "income_statement", field_name)
        references = [v for name in annual_field_names if (v := annual.get(name)) is not None]

        if None in (first_value, second_value) or not references:
            continue

        full_year = first_value + second_value
        gap, annual_value = min((get_gap(full_year, v), v) for v in references)

        if gap > MAX_ANNUAL_MISMATCH:
            problems.append(
                build_row_problem(
                    second_half,
                    f"H1 + H2 {format_amount(full_year)}, annual table "
                    f"{format_amount(annual_value)}, {gap:.0%} off",
                    field_name,
                )
            )

    return problems


def find_period_jumps(
    rows_by_symbol: dict[str, list[dict]], statement_key: str, field_name: str
) -> list[dict]:
    problems = []

    for symbol, symbol_rows in rows_by_symbol.items():
        for previous_row, row in zip(symbol_rows, symbol_rows[1:]):
            previous_value = get_figure(previous_row, statement_key, field_name)
            value = get_figure(row, statement_key, field_name)

            # A ratio means nothing across a sign change or a zero
            if not previous_value or not value or previous_value < 0 or value < 0:
                continue

            jump = max(value / previous_value, previous_value / value)

            if jump >= MAX_PERIOD_JUMP:
                problems.append(
                    build_row_problem(
                        row,
                        f"{format_amount(previous_value)} on {previous_row['date']}, "
                        f"{format_amount(value)} on {row['date']}, {jump:.0f}x",
                        field_name,
                    )
                )

    return problems


def get_months_between(start: str, end: str) -> int:
    start_date, end_date = date.fromisoformat(start), date.fromisoformat(end)

    return (end_date.year - start_date.year) * 12 + end_date.month - start_date.month


def find_missing_halves(
    rows_by_symbol: dict[str, list[dict]], listed: dict[str, str] | None = None
) -> list[dict]:
    # Each problem is the half that is NOT in the table, its date and period.
    # Two cases:
    #   - the company's first stored half is an H2, so the H1 of that same year
    #     is missing
    #   - a half missing between two stored halves of the same company
    # A half ending before HISTORY_START was never loaded, and one ending before
    # the listing date was never filed, neither is reported
    problems = []

    for symbol, symbol_rows in rows_by_symbol.items():
        first_row = symbol_rows[0]

        if first_row["period"] == "H2":
            problems.append(
                build_problem(
                    symbol,
                    get_first_half_date(first_row["date"]),
                    f"Not stored. Stored after it: H2 {first_row['date']}",
                    period="H1",
                )
            )

        for previous_row, row in zip(symbol_rows, symbol_rows[1:]):
            # Not a multiple of six months: the company moved its year end
            # (December to March), the halves after it are on new dates
            if get_months_between(previous_row["date"], row["date"]) % 6:
                continue

            period_end = get_next_half_date(previous_row["date"])
            period = get_other_period(previous_row["period"])

            while period_end < row["date"]:
                problems.append(
                    build_problem(
                        symbol,
                        period_end,
                        f"Not stored. Stored before it: {previous_row['period']} "
                        f"{previous_row['date']}, stored after it: {row['period']} "
                        f"{row['date']}",
                        period=period,
                    )
                )

                period_end = get_next_half_date(period_end)
                period = get_other_period(period)

    listed = listed or {}

    return [p for p in problems if p["date"] >= max(HISTORY_START, listed.get(p["symbol"], ""))]


def find_missing_top_symbols(
    top_symbols: list[str], rows_by_symbol: dict[str, list[dict]]
) -> list[dict]:
    return [
        build_problem(
            symbol,
            None,
            "No half year stored",
        )
        for symbol in top_symbols
        if symbol not in rows_by_symbol
    ]


def find_stale_top_symbols(
    top_symbols: list[str], rows_by_symbol: dict[str, list[dict]]
) -> list[dict]:
    problems = []
    today = date.today()

    for symbol in top_symbols:
        if symbol not in rows_by_symbol:
            continue

        latest_row = rows_by_symbol[symbol][-1]
        age_days = (today - date.fromisoformat(latest_row["date"])).days

        if age_days > MAX_LATEST_AGE_DAYS:
            problems.append(
                build_row_problem(
                    latest_row,
                    f"Newest stored half, {age_days} days old",
                )
            )

    return problems


class SgxPeriodicGuardValidator:
    """
    Guard for sgx_periodic_financial, the SGX half-year statements table.

    Reads the whole table once (select only, nothing is written) and runs groups of
    checks over every row. Every problem is one anomaly, with the row's symbol and
    date, so the UI lists them one by one.

    Every problem is flagged, except annual (a warning), and any flagged problem
    marks the run flagged:
        keys     duplicate (symbol, date)
        labels   period not H1/H2, date not a month end, financial_year not matching
                 the date and period, or the row six months before an H2 not an H1
        nulls    symbol, date, period, financial_year or source_url missing, a
                 whole income statement, balance sheet or cash flow empty (not
                 read, or an H2 income statement and cash flow the pipeline
                 blanked: computed as full year minus H1, they came out over 10x
                 H1 revenue), else revenue, net income, total assets or total
                 equity missing
        tallies  total_asset differs from total_liabilities + total_equity by
                 over 1%, current + non-current parts off their total by over 1%,
                 operating + investing + financing off net_cash_flow by over 1%,
                 negative revenue
        halves   h2_vs_h1_revenue: revenue only, H2 revenue below 0.56x or above
                 1.8x the H1 revenue of the same year (a wrong H1 holding one
                 quarter, or a seasonal or acquisition year), not for an H1
                 the company listed during
        annual   H1 + H2 off sgx_financials_annual by over 10%, reference only as
                 that table converts at the year-end rate. Net income may match
                 either the after-tax total or the owners' share, revenue is not
                 compared for Financial Services
        jumps    revenue or total assets 20x or more off the previous half, a unit
                 or currency slip, else a reverse takeover
        coverage half_not_stored: an H1 or H2 that is not in the table, reported
                 with its own date and period. Either the H1 of a company whose
                 first stored half is an H2, or a half missing between two
                 stored halves, unless it ended before the listing date. Also a
                 top 100 issuer by market cap with no row, or no half in the
                 last 300 days
    """

    def __init__(self):
        self.supabase = get_supabase_client()
        self.anomalies = []
        self.rows = None
        self.annual_by_key = None
        self.companies = None

    def fetch_all(self, table: str, columns: str) -> list[dict]:
        return fetch_table(lambda: self.supabase.table(table).select(columns), table)

    def get_periodic_rows(self) -> list[dict]:
        # Every group reads the same rows, fetched once per run
        if self.rows is None:
            self.rows = self.fetch_all(PERIODIC_TABLE, PERIODIC_COLUMNS)

        return self.rows

    def get_annual_by_key(self) -> dict[tuple[str, str], dict]:
        if self.annual_by_key is None:
            self.annual_by_key = {
                (row["symbol"], row["date"]): parse_metrics(row.get("income_stmt_metrics"))
                for row in self.fetch_all(ANNUAL_TABLE, "symbol,date,income_stmt_metrics")
            }

        return self.annual_by_key

    def get_companies(self) -> list[dict]:
        if self.companies is None:
            self.companies = self.fetch_all(LISTING_TABLE, "symbol,sector,public_date")

        return self.companies

    def get_listing_dates(self) -> dict[str, str]:
        return {row["symbol"]: row["public_date"][:10] for row in self.get_companies() if row.get("public_date")}

    def get_top_symbols(self) -> list[str]:
        response = (
            self.supabase.table(COMPANY_TABLE)
            .select("symbol")
            .not_.is_("market_cap", "null")
            .order("market_cap", desc=True)
            .limit(TOP_SYMBOLS)
            .execute()
        )

        return [row["symbol"] for row in response.data or []]

    def report(self, check_type: str, problems: list[dict], severity: str = FAIL) -> None:
        # check_type shows as the title, e.g. annual_mismatch as "Annual Mismatch"
        for problem in problems:
            self.anomalies.append(
                {
                    "type": check_type,
                    "severity": to_legacy(severity),
                    **problem,
                }
            )

    def check_keys(self) -> None:
        rows = self.get_periodic_rows()

        self.report("duplicate_key", find_duplicate_keys(rows))

    def check_nulls(self) -> None:
        rows = self.get_periodic_rows()

        for column in REQUIRED_COLUMNS:
            self.report(
                "missing_required_column", find_missing_column(rows, column)
            )

        for statement_key in STATEMENT_KEYS:
            self.report(
                "empty_statement", find_empty_statements(rows, statement_key)
            )

        for statement_key, field_name in KEY_FIGURES:
            self.report(
                "missing_figure",
                find_missing_figure(rows, statement_key, field_name),
            )

    def check_labels(self) -> None:
        rows = self.get_periodic_rows()
        labelled_rows = get_labelled_rows(rows)
        rows_by_key = get_rows_by_key(labelled_rows)

        self.report("unknown_period", find_unknown_periods(rows))
        self.report(
            "date_not_month_end", find_non_month_end_dates(labelled_rows)
        )
        self.report(
            "wrong_financial_year", find_wrong_financial_years(labelled_rows)
        )
        self.report(
            "mislabelled_first_half",
            find_mislabelled_first_halves(labelled_rows, rows_by_key),
        )

    def check_tallies(self) -> None:
        rows = self.get_periodic_rows()

        self.report("balance_sheet_not_balanced", find_unbalanced_sheets(rows))
        self.report("balance_sheet_parts_off", find_unbalanced_parts(rows))
        self.report("cash_flow_off_net", find_cash_flow_gaps(rows))
        self.report("negative_revenue", find_negative_revenue(rows))

    def check_halves(self) -> None:
        labelled_rows = get_labelled_rows(self.get_periodic_rows())
        rows_by_key = get_rows_by_key(labelled_rows)
        pairs = pair_halves(labelled_rows, rows_by_key)

        self.report(
            "h2_vs_h1_revenue",
            find_half_year_ratio_outliers(pairs, self.get_annual_by_key(), self.get_listing_dates()),
        )

    def check_annual(self) -> None:
        labelled_rows = get_labelled_rows(self.get_periodic_rows())
        pairs = pair_halves(labelled_rows, get_rows_by_key(labelled_rows))
        annual_by_key = self.get_annual_by_key()
        skip_revenue = {
            row["symbol"] for row in self.get_companies() if row.get("sector") in ANNUAL_REVENUE_SKIP_SECTORS
        }

        for field_name, annual_field_names in ANNUAL_FIELDS.items():
            self.report(
                "annual_mismatch",
                find_annual_mismatches(
                    pairs,
                    annual_by_key,
                    field_name,
                    annual_field_names,
                    skip_revenue if field_name == "total_revenue" else frozenset(),
                ),
                WARN,
            )

    def check_jumps(self) -> None:
        labelled_rows = get_labelled_rows(self.get_periodic_rows())
        rows_by_symbol = get_rows_by_symbol(labelled_rows)

        for statement_key, field_name in JUMP_FIELDS:
            self.report(
                "period_jump",
                find_period_jumps(rows_by_symbol, statement_key, field_name),
            )

    def check_coverage(self) -> None:
        labelled_rows = get_labelled_rows(self.get_periodic_rows())
        rows_by_symbol = get_rows_by_symbol(labelled_rows)
        top_symbols = self.get_top_symbols()

        self.report("half_not_stored", find_missing_halves(rows_by_symbol, self.get_listing_dates()))
        self.report(
            "top_symbol_missing",
            find_missing_top_symbols(top_symbols, rows_by_symbol),
        )
        self.report(
            "top_symbol_stale",
            find_stale_top_symbols(top_symbols, rows_by_symbol),
        )

    GROUPS = {
        "keys": check_keys,
        "nulls": check_nulls,
        "labels": check_labels,
        "tallies": check_tallies,
        "halves": check_halves,
        "annual": check_annual,
        "jumps": check_jumps,
        "coverage": check_coverage,
    }

    async def validate(self) -> dict:
        self.anomalies = []
        self.rows = None
        self.annual_by_key = None
        self.companies = None

        for group in self.GROUPS:
            # One broken group is reported and the others still run
            try:
                self.GROUPS[group](self)

            except Exception as error:
                self.report(
                    "check_crashed",
                    [
                        build_problem(
                            None, None, f"{group}: {type(error).__name__}: {error}"
                        )
                    ],
                )

        anomalies = self.anomalies
        severities = [a["severity"] for a in anomalies]

        return {
            "table_name": GUARD_NAME,
            "validation_timestamp": datetime.now(timezone.utc).isoformat(),
            "total_rows": len(self.rows or []),
            "anomalies_count": len(anomalies),
            "anomalies": anomalies,
            "status": legacy_status(severities.count(to_legacy(FAIL)), severities.count(to_legacy(WARN))),
            "validations_performed": list(self.GROUPS),
        }

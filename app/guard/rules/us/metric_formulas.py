from ..common import num
from .history import (
    FOUR_QUARTERS_APART,
    YEAR_APART,
    days_between,
    is_within,
    values_of,
)

# The formulas of sectors_us_pipeline's sql/us_metrics.sql, for the annual and
# quarterly views. The daily view's are in daily_formulas.py. A change to a
# formula there has to be made here as well.

# The view leaves out a ratio beyond this as a tagging error
RATIO_CAP = 10_000
# A share count below this was filed in thousands or millions
MIN_SHARES = 1_000_000
# PEG means nothing on earnings that hardly grow
MIN_PEG_GROWTH = 0.01
# Interest below this share of revenue is lease interest, not a missing loan
MIN_INTEREST_SHARE = 0.001
# A debt figure this many days away shows that the company does borrow
DEBT_NEARBY_DAYS = 400
# The statutory rate, for a year whose own tax rate means nothing
STATUTORY_TAX_RATE = 0.21
MAX_TAX_RATE = 0.5

# These list the founders' shares beside Class A, and the view values them on
# Class A's part of the market cap. That part takes share counts from years
# back, so their columns that rest on it are left out.
UP_C_COMPANIES = ("RKT", "CVNA", "TKO")
UP_C_COLUMNS = (
    "enterprise_value",
    "price_to_earnings_ratio",
    "price_to_book_ratio",
    "enterprise_value_to_ebitda_ratio",
    "enterprise_value_to_revenue_ratio",
)


def rounded(value: float | None) -> float | None:
    return None if value is None else round(value, 6)


def capped(value: float | None) -> float | None:
    return value if value is not None and abs(value) <= RATIO_CAP else None


def ratio(numerator: float | None, denominator: float | None) -> float | None:
    if numerator is None or denominator is None or denominator <= 0:
        return None

    return rounded(numerator / denominator)


def growth(value: float | None, prior: float | None) -> float | None:
    if value is None or prior is None or prior <= 0:
        return None

    return rounded((value - prior) / prior)


def first_known(*values) -> float | None:
    return next(
        (
            value
            for value in values
            if value is not None
        ),
        None,
    )


def nonzero(value: float | None) -> float | None:
    return value or None


def has_income(row: dict) -> bool:
    """
    The view has a row for each period with an income statement
    """
    return any(
        row.get(field) is not None
        for field in (
            "revenue",
            "net_income",
            "pretax_income",
            "operating_income",
            "earnings_per_share",
            "earnings_per_share_diluted",
        )
    )


def has_balance(row: dict) -> bool:
    return any(
        row.get(field) is not None
        for field in (
            "total_assets",
            "shareholders_equity",
            "current_liabilities",
            "cash_and_equivalents",
            "shares_outstanding",
        )
    )


def eps_of(row: dict, shares_outstanding: float | None) -> float | None:
    """
    The reported EPS, else income over the share count, for a Q4 worked out
    as the year minus three quarters
    """
    reported = first_known(
        nonzero(num(row.get("earnings_per_share_diluted"))),
        num(row.get("earnings_per_share")),
    )

    if reported is not None:
        return reported

    shares = first_known(
        nonzero(num(row.get("weighted_average_shares_diluted"))),
        nonzero(num(row.get("weighted_average_shares"))),
        shares_outstanding,
    )
    income = first_known(
        nonzero(num(row.get("net_income_common_stock"))),
        num(row.get("net_income")),
    )

    if not shares or shares <= 0 or income is None:
        return None

    return rounded(income / shares)


def ebit_of(row: dict, is_financial: bool) -> float | None:
    operating = num(row.get("operating_income"))

    if operating is not None:
        return operating

    pretax = num(row.get("pretax_income"))
    interest = num(row.get("interest_expense"))

    # A bank's interest expense is the cost of its deposits, not of financing
    if is_financial or pretax is None or interest is None:
        return None

    return pretax + interest


def ebitda_of(row: dict, is_financial: bool) -> float | None:
    ebit = ebit_of(row, is_financial)
    depreciation = num(row.get("depreciation_amortization"))

    if ebit is None or depreciation is None:
        return None

    return ebit + abs(depreciation)


def common_income_of(row: dict) -> float | None:
    """
    Basic EPS x basic shares is the common income by definition, so a figure
    far from it while net income matches is a typo in the filing
    """
    common = num(row.get("net_income_common_stock"))
    net_income = num(row.get("net_income"))

    if common is None:
        return net_income

    eps = num(row.get("earnings_per_share"))
    shares = num(row.get("weighted_average_shares"))

    if not eps or not shares or net_income is None:
        return common

    by_definition = eps * shares
    is_typo = (
        abs(common - by_definition) > 0.5 * abs(by_definition)
        and abs(net_income - by_definition) <= 0.25 * abs(by_definition)
    )

    return net_income if is_typo else common


def last_four(rows: list[dict], index: int, kind: str) -> list[dict]:
    """
    The rows that make up a year at this one: itself for an annual row, or
    four back-to-back quarters. Empty when one is missing, as the rest would
    span more than a year.
    """
    if kind == "annual":
        return [rows[index]]

    window = rows[max(0, index - 3):index + 1]

    if len(window) < 4 or not is_within(
        days_between(window[0], window[-1]),
        FOUR_QUARTERS_APART,
    ):
        return []

    return window


def year_total(values: list) -> float | None:
    return sum(values) if values and None not in values else None


def year_before(row: dict, rows: list[dict]) -> dict | None:
    """
    The latest period about a year earlier, which growth compares with
    """
    return next(
        (
            other
            for other in reversed(rows)
            if is_within(days_between(other, row), YEAR_APART)
        ),
        None,
    )


def opening_sheet(row: dict, sheets: list[dict]) -> dict:
    """
    The balance sheet closest to a year earlier, looked up apart from the
    income statement as a year can have one without the other
    """
    near = [
        sheet
        for sheet in sheets
        if is_within(days_between(sheet, row), YEAR_APART)
    ]

    return min(
        near,
        key=lambda sheet: (abs(days_between(sheet, row) - 365), sheet["period_end"]),
        default={},
    )


def plausible_shares(row: dict, sheet: dict, year: dict) -> float | None:
    """
    A Q4 has no weighted average of its own, so without a balance sheet
    count it takes its year's
    """
    shares = first_known(
        nonzero(num(sheet.get("shares_outstanding"))),
        nonzero(num(row.get("weighted_average_shares_diluted"))),
        num(row.get("weighted_average_shares")),
        nonzero(num(year.get("weighted_average_shares_diluted"))),
        num(year.get("weighted_average_shares")),
    )

    return shares if shares and shares >= MIN_SHARES else None


def liquid_assets(sheet: dict) -> float | None:
    cash = num(sheet.get("cash_and_equivalents"))

    if cash is None:
        return None

    return cash + (num(sheet.get("short_term_investments")) or 0)


def common_equity_of(sheet: dict) -> float | None:
    equity = num(sheet.get("shareholders_equity"))

    if equity is None:
        return None

    return equity - (num(sheet.get("preferred_stock")) or 0)


def working_capital_of(sheet: dict) -> float | None:
    assets = num(sheet.get("current_assets"))
    liabilities = num(sheet.get("current_liabilities"))

    if assets is None or liabilities is None:
        return None

    return assets - liabilities


def invested_capital_of(sheet: dict, debt: float | None) -> float | None:
    equity = num(sheet.get("shareholders_equity"))

    if debt is None or equity is None:
        return None

    return debt + equity - (num(sheet.get("cash_and_equivalents")) or 0)


def average_balance(closing: float | None, opening: float | None) -> float | None:
    """
    A year's flow is divided by the average of both ends, or by the closing
    one alone when there is no opening one
    """
    if closing is None or closing <= 0:
        return None

    if opening is None:
        return closing

    return (closing + opening) / 2 if opening > 0 else None


def after_tax(year: dict) -> float | None:
    ebit, pretax, tax = year["ebit"], year["pretax_income"], year["income_tax_expense"]

    if ebit is None:
        return None

    rate = STATUTORY_TAX_RATE

    if pretax and pretax > 0 and tax is not None and 0 <= tax / pretax <= MAX_TAX_RATE:
        rate = tax / pretax

    return ebit * (1 - rate)


def peg_of(price_to_earnings: float | None, eps_growth: float | None) -> float | None:
    if price_to_earnings is None or eps_growth is None or eps_growth < MIN_PEG_GROWTH:
        return None

    return rounded(price_to_earnings / (eps_growth * 100))


class CompanyPeriods:
    """
    One company's periods of one kind, with the balance sheets and years its
    formulas look up
    """

    def __init__(self, kind: str, rows: list[dict], years: list[dict], is_financial: bool):
        self.kind = kind
        self.is_financial = is_financial
        self.flows = [
            row
            for row in rows
            if has_income(row)
        ]
        # A quarter without a balance sheet reads the year end's
        self.sheets = {
            row["period_end"]: row
            for row in (*years, *rows)
            if has_balance(row)
        }
        self.years = {
            year["period_end"]: year
            for year in years
        }

    def sheet(self, row: dict) -> dict:
        return self.sheets.get(row["period_end"], {})

    def known_debt(self, sheet: dict, flow: dict) -> float | None:
        """
        An empty debt figure is zero for a company that pays next to no
        interest and reports no debt nearby, and unknown for any other
        """
        if not sheet:
            return None

        debt = num(sheet.get("total_debt"))

        if debt is not None:
            return debt

        interest = abs(num(flow.get("interest_expense")) or 0)
        revenue = num(flow.get("revenue")) or 0

        if interest and not (revenue > 0 and interest <= MIN_INTEREST_SHARE * revenue):
            return None

        has_debt_nearby = any(
            num(other.get("total_debt")) is not None
            for other in self.sheets.values()
            if abs(days_between(other, sheet)) <= DEBT_NEARBY_DAYS
        )

        return None if has_debt_nearby else 0

    def net_claims(self, row: dict) -> float | None:
        """
        What the enterprise value adds to the market cap
        """
        sheet = self.sheet(row)
        debt = self.known_debt(sheet, row)
        liquid = liquid_assets(sheet)

        if debt is None or liquid is None:
            return None

        preferred = num(sheet.get("preferred_stock")) or 0
        minority = num(sheet.get("minority_interest")) or 0

        return debt + preferred + minority - liquid

    def year_flows(self, index: int) -> dict:
        window = last_four(self.flows, index, self.kind)
        totals = {
            field: year_total(values_of(window, field))
            for field in (
                "revenue",
                "cost_of_revenue",
                "net_income",
                "pretax_income",
                "income_tax_expense",
                "operating_cash_flow",
                "free_cash_flow",
                "dividends_paid",
            )
        }
        common = [
            common_income_of(row)
            for row in window
        ]
        ebit = [
            ebit_of(row, self.is_financial)
            for row in window
        ]
        ebitda = [
            ebitda_of(row, self.is_financial)
            for row in window
        ]

        return {
            **totals,
            "common_income": year_total(common),
            "ebit": year_total(ebit),
            "ebitda": year_total(ebitda),
        }

    def eps(self, row: dict) -> float | None:
        return eps_of(row, num(self.sheet(row).get("shares_outstanding")))

    def year_eps(self, index: int) -> float | None:
        window = last_four(self.flows, index, self.kind)
        parts = [
            self.eps(row)
            for row in window
        ]

        return rounded(year_total(parts))

    def growths(self, index: int) -> dict:
        row = self.flows[index]
        prior = year_before(row, self.flows[:index])
        opening = opening_sheet(row, list(self.sheets.values()))
        before = prior or {}
        prior_eps = None

        if prior:
            prior_eps = eps_of(prior, num(opening.get("shares_outstanding")))

        changes = {
            f"{field}_growth": growth(num(row.get(field)), num(before.get(field)))
            for field in ("revenue", "free_cash_flow", "operating_income")
        }

        return {
            **changes,
            "earnings_growth": growth(num(row.get("net_income")), num(before.get("net_income"))),
            "book_value_growth": growth(
                num(self.sheet(row).get("shareholders_equity")),
                num(opening.get("shareholders_equity")),
            ),
            "earnings_per_share_growth": growth(self.eps(row), prior_eps),
            "ebitda_growth": growth(
                ebitda_of(row, self.is_financial),
                ebitda_of(before, self.is_financial),
            ),
        }

    def year_eps_growth(self, index: int) -> float | None:
        prior = year_before(self.flows[index], self.flows[:index])

        if prior is None:
            return None

        return growth(
            self.year_eps(index),
            self.year_eps(self.flows.index(prior)),
        )

    def valuation(self, index: int, view: dict, year: dict) -> dict:
        """
        The market cap comes from the view, and is itself compared with the
        prices for the periods they reach back to
        """
        row = self.flows[index]
        market_cap = num(view.get("market_cap"))
        claims = self.net_claims(row)
        value = None

        if market_cap is not None and claims is not None:
            value = round(market_cap + claims, 2)

        positive_value = value if value and value > 0 else None

        return {
            "enterprise_value": value,
            "price_to_earnings_ratio": capped(ratio(market_cap, year["common_income"])),
            "price_to_book_ratio": capped(ratio(market_cap, common_equity_of(self.sheet(row)))),
            "price_to_sales_ratio": capped(ratio(market_cap, year["revenue"])),
            "enterprise_value_to_ebitda_ratio": capped(ratio(positive_value, year["ebitda"])),
            "enterprise_value_to_revenue_ratio": capped(ratio(positive_value, year["revenue"])),
            "free_cash_flow_yield": capped(ratio(year["free_cash_flow"], market_cap)),
        }

    def returns(self, index: int, year: dict) -> dict:
        """
        A year of profit or sales over the average balance that made it
        """
        row = self.flows[index]
        sheet = self.sheet(row)
        opening = opening_sheet(row, list(self.sheets.values()))
        prior = year_before(row, self.flows[:index]) or {}
        averages = {
            field: average_balance(num(sheet.get(field)), num(opening.get(field)))
            for field in ("total_assets", "inventory", "accounts_receivable")
        }
        common_equity = average_balance(common_equity_of(sheet), common_equity_of(opening))
        working_capital = average_balance(working_capital_of(sheet), working_capital_of(opening))
        invested_capital = average_balance(
            invested_capital_of(sheet, self.known_debt(sheet, row)),
            invested_capital_of(opening, self.known_debt(opening, prior)),
        )
        inventory_turnover = ratio(year["cost_of_revenue"], averages["inventory"])
        receivables_turnover = ratio(year["revenue"], averages["accounts_receivable"])
        days_to_collect = ratio(365, receivables_turnover)
        days_to_sell = ratio(365, inventory_turnover)
        cycle = None

        if days_to_collect is not None and days_to_sell is not None:
            cycle = round(days_to_collect + days_to_sell, 4)

        return {
            "return_on_equity": ratio(year["common_income"], common_equity),
            "return_on_assets": ratio(year["net_income"], averages["total_assets"]),
            "return_on_invested_capital": ratio(after_tax(year), invested_capital),
            "asset_turnover": ratio(year["revenue"], averages["total_assets"]),
            "inventory_turnover": inventory_turnover,
            "receivables_turnover": receivables_turnover,
            "days_sales_outstanding": days_to_collect,
            "operating_cycle": cycle,
            "working_capital_turnover": ratio(year["revenue"], working_capital),
        }

    def balance_ratios(self, row: dict, year: dict) -> dict:
        sheet = self.sheet(row)
        current_liabilities = num(sheet.get("current_liabilities"))
        receivables = num(sheet.get("accounts_receivable"))
        debt = self.known_debt(sheet, row)
        liquid = liquid_assets(sheet)
        quick_assets = None

        if liquid is not None and receivables is not None:
            quick_assets = liquid + receivables

        return {
            "current_ratio": ratio(num(sheet.get("current_assets")), current_liabilities),
            "quick_ratio": ratio(quick_assets, current_liabilities),
            "cash_ratio": ratio(liquid, current_liabilities),
            "operating_cash_flow_ratio": ratio(year["operating_cash_flow"], current_liabilities),
            "debt_to_equity": ratio(debt, num(sheet.get("shareholders_equity"))),
            "debt_to_assets": ratio(debt, num(sheet.get("total_assets"))),
        }

    def profit_ratios(self, index: int, view: dict) -> dict:
        row = self.flows[index]
        revenue = num(row.get("revenue"))
        dividends = num(row.get("dividends_paid"))

        return {
            "gross_margin": ratio(num(row.get("gross_profit")), revenue),
            "operating_margin": ratio(num(row.get("operating_income")), revenue),
            "net_margin": ratio(num(row.get("net_income")), revenue),
            "payout_ratio": ratio(
                None if dividends is None else abs(dividends),
                num(row.get("net_income")),
            ),
            "peg_ratio": peg_of(
                num(view.get("price_to_earnings_ratio")),
                self.year_eps_growth(index),
            ),
            "interest_coverage": ratio(
                ebit_of(row, self.is_financial),
                num(row.get("interest_expense")),
            ),
        }

    def per_share(self, row: dict) -> dict:
        sheet = self.sheet(row)
        year_end = self.years.get(row["period_end"], {}) if self.kind == "quarterly" else {}
        shares = plausible_shares(row, sheet, year_end)

        return {
            "earnings_per_share": self.eps(row),
            "book_value_per_share": ratio(common_equity_of(sheet), shares),
            "free_cash_flow_per_share": ratio(num(row.get("free_cash_flow")), shares),
        }

    def expected(self, index: int, view: dict) -> dict:
        """
        What the view should hold for this period
        """
        row = self.flows[index]
        year = self.year_flows(index)
        bounded = {
            **self.returns(index, year),
            **self.balance_ratios(row, year),
            **self.profit_ratios(index, view),
            **self.growths(index),
        }
        found = {
            **self.valuation(index, view, year),
            **self.per_share(row),
            **{
                field: capped(value)
                for field, value in bounded.items()
            },
        }

        if row["symbol"] in UP_C_COMPANIES:
            for field in UP_C_COLUMNS:
                del found[field]

        return found

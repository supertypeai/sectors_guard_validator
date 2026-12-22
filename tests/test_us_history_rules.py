from datetime import date, datetime, timedelta, timezone

from app.guard.core import RunContext
from app.guard.registry import TARGETS, source
from app.guard.rules import us
from app.guard.rules.us.daily_formulas import period_market_cap
from app.guard.rules.us.metrics import DAILY_COLUMNS, METRIC_COLUMNS

import pytest

TODAY = RunContext(datetime(2026, 12, 15, 1, tzinfo=timezone.utc))
COMPANY = {
    "symbol": "AAA",
    "sector": "Industrials",
    "is_active": True,
}
# Real quarters never grow by exactly the same, so the usual move is not 0
WOBBLE = (1.0, 1.01, 0.99, 1.0, 1.02, 0.98)


def run(name: str, data: dict, **settings) -> list[dict]:
    rules = (
        *us.PRICE_RULES,
        *us.FINANCIAL_HISTORY_RULES,
        *us.FINANCIAL_AGREEMENT_RULES,
        *us.METRIC_RULES,
    )
    rule = next(
        check
        for check in rules
        if check.name == name
    )
    defaults = {
        key: setting.default
        for key, setting in rule.settings.items()
    }

    return list(rule.find({"companies": [COMPANY], **data}, TODAY, {**defaults, **settings}))


def quarter(index: int, **fields) -> dict:
    """
    Quarter 0 to 19, the last one ending 2026-09-30
    """
    size = WOBBLE[index % len(WOBBLE)]
    period_end = date(2026, 9, 30) - timedelta(days=91 * (19 - index))

    return {
        "symbol": "AAA",
        "period_end": period_end.isoformat(),
        "fiscal_year": period_end.year,
        "fiscal_period": f"Q{index % 4 + 1}",
        "revenue": 1000e6 * size,
        "net_income": 100e6,
        "operating_income": 150e6,
        "operating_cash_flow": 160e6,
        "total_assets": 5000e6 * size,
        "shareholders_equity": 2000e6 * size,
        "total_debt": 900e6 * size,
        "accounts_receivable": 400e6 * size,
        "shares_outstanding": 100e6 * size,
        **fields,
    }


def quarters(changed: dict | None = None) -> list[dict]:
    changed = changed or {}

    return [
        quarter(index, **changed.get(index, {}))
        for index in range(20)
    ]


def fields(found: list[dict]) -> list[str]:
    return [
        finding["field"]
        for finding in found
    ]


def dates(found: list[dict]) -> list[str]:
    return [
        finding["date"]
        for finding in found
    ]


HISTORY_RULES = tuple(
    rule.name
    for rule in us.FINANCIAL_HISTORY_RULES
)


@pytest.mark.parametrize("name", HISTORY_RULES)
def test_a_steady_company_has_no_findings(name):
    assert not run(name, {"quarterly": quarters()})


def test_a_quarter_that_sticks_out_is_flagged_once():
    found = run("company_limit", {"quarterly": quarters({18: {"total_assets": 10000e6}})})

    assert fields(found) == ["total_assets"]
    assert found[0]["date"] == quarter(18)["period_end"]


def test_a_figure_that_moves_and_stays_is_not_a_misread_quarter():
    higher = {
        index: {"total_debt": 2700e6}
        for index in (18, 19)
    }

    assert not run("company_limit", {"quarterly": quarters(higher)})


def test_the_newest_quarter_is_judged_on_its_step():
    found = run("company_limit_newest", {"quarterly": quarters({19: {"total_assets": 7500e6}})})

    assert fields(found) == ["total_assets"]


def test_a_merger_moves_several_figures_and_a_unit_error_moves_them_all():
    merger = {"total_assets": 9000e6, "shareholders_equity": 4500e6}
    in_thousands = {"total_assets": 5000e3, "shareholders_equity": 2000e3}

    assert not run("company_limit_newest", {"quarterly": quarters({19: merger})})
    assert run("company_limit_newest", {"quarterly": quarters({19: merger})}, max_fields=2)
    assert fields(run("company_limit_newest", {"quarterly": quarters({19: in_thousands})})) == [
        "shareholders_equity",
        "total_assets",
    ]


def test_old_periods_are_read_but_not_reported():
    old = quarters({8: {"total_assets": 10000e6}})

    assert not run("company_limit", {"quarterly": old})
    assert run("company_limit", {"quarterly": old}, report_days=3000)


def test_inactive_companies_are_left_out():
    data = {
        "quarterly": quarters({18: {"total_assets": 10000e6}}),
        "companies": [{**COMPANY, "is_active": False}],
    }

    assert not run("company_limit", data)


def test_input_spike_leaves_out_a_yearly_season():
    once = {18: {"accounts_receivable": 1000e6}}
    every_year = {
        index: {"accounts_receivable": 1000e6}
        for index in (2, 6, 10, 14, 18)
    }

    assert fields(run("input_spike", {"quarterly": quarters(once)})) == ["accounts_receivable"]
    assert not run("input_spike", {"quarterly": quarters(every_year)})


def test_level_shift_leaves_out_a_merger():
    receivables = {
        index: {"accounts_receivable": 1000e6}
        for index in (17, 18, 19)
    }
    merger = {
        index: {"accounts_receivable": 1000e6, "total_assets": 9000e6}
        for index in (17, 18, 19)
    }

    assert fields(run("level_shift", {"quarterly": quarters(receivables)})) == [
        "accounts_receivable",
    ]
    assert not run("level_shift", {"quarterly": quarters(merger)})


def test_field_missing_is_one_finding_a_quarter():
    empty = {"total_debt": None, "total_assets": None}
    found = run("field_missing", {"quarterly": quarters({19: empty})})

    assert len(found) == 1
    assert "total_debt" in found[0]["message"]
    assert "total_assets" in found[0]["message"]


def test_no_debt_and_a_line_no_longer_reported_are_not_missing():
    paid_off = {
        index: {"total_debt": 0 if index < 19 else None}
        for index in range(15, 20)
    }
    dropped = {
        index: {"accounts_receivable": None}
        for index in (18, 19)
    }

    assert not run("field_missing", {"quarterly": quarters(paid_off)})
    assert not run("field_missing", {"quarterly": quarters(dropped)})


def test_equity_that_nothing_explains_is_flagged():
    found = run("equity_roll", {"quarterly": quarters({19: {"shareholders_equity": 5000e6}})})

    assert fields(found) == ["shareholders_equity"]


def year(**values) -> dict:
    return {
        "symbol": "AAA",
        "period_end": quarter(19)["period_end"],
        "fiscal_year": 2026,
        **values,
    }


def agreement(name: str, annual: list[dict], quarterly: list[dict], **settings) -> list[dict]:
    return run(name, {"annual": annual, "quarterly": quarterly}, **settings)


def test_a_year_and_its_q4_share_one_balance_sheet():
    q4 = quarter(19)["shares_outstanding"]
    same = year(shares_outstanding=q4 * 1.01)
    other = year(shares_outstanding=q4 * 0.85)

    assert not agreement("annual_vs_q4", [same], quarters())
    assert fields(agreement("annual_vs_q4", [other], quarters())) == ["shares_outstanding"]


def test_quarters_add_up_to_their_year():
    revenue = sum(
        row["revenue"]
        for row in quarters()[16:]
    )

    assert not agreement("quarters_vs_year", [year(revenue=revenue)], quarters())
    assert fields(
        agreement("quarters_vs_year", [year(revenue=revenue * 1.2)], quarters())
    ) == ["revenue"]
    # A quarter short, the sum means nothing
    assert not agreement("quarters_vs_year", [year(revenue=revenue)], quarters()[:18])


@pytest.mark.parametrize("name,good,bad", [
    (
        "assets_vs_parts",
        {"total_assets": 100e6, "current_assets": 40e6, "non_current_assets": 60e6},
        {"total_assets": 100e6, "current_assets": 40e6, "non_current_assets": 20e6},
    ),
    (
        "gross_profit_parts",
        {"revenue": 100e6, "cost_of_revenue": 60e6, "gross_profit": 40e6},
        {"revenue": 100e6, "cost_of_revenue": 60e6, "gross_profit": 70e6},
    ),
    (
        "cash_flow_adds_up",
        {
            "total_assets": 100e6,
            "operating_cash_flow": 30e6,
            "net_cash_from_investing": -10e6,
            "net_cash_from_financing": -5e6,
            "effect_of_exchange_rate_changes": 1e6,
            "change_in_cash": 16e6,
        },
        {
            "total_assets": 100e6,
            "operating_cash_flow": 30e6,
            "net_cash_from_investing": -10e6,
            "net_cash_from_financing": -5e6,
            "change_in_cash": 4e6,
        },
    ),
    (
        "eps_close",
        {"earnings_per_share": 2.0, "weighted_average_shares": 50e6, "net_income": 100e6},
        {"earnings_per_share": 2.0, "weighted_average_shares": 65e6, "net_income": 100e6},
    ),
    (
        "shares_near_weighted",
        {"shares_outstanding": 100e6, "weighted_average_shares": 98e6},
        {"shares_outstanding": 150e6, "weighted_average_shares": 98e6},
    ),
])
def test_figures_that_must_agree(name, good, bad):
    assert not agreement(name, [year(**good)], [])
    assert len(agreement(name, [year(**bad)], [])) == 1

    # A line read wrong in every period is one finding, not one per period
    repeated = [
        {**quarter(index), **bad}
        for index in (17, 18, 19)
    ]
    found = agreement(name, [], repeated)

    assert len(found) == 1
    assert "(3 periods)" in found[0]["message"]
    assert "date" not in found[0]


def test_rows_the_wider_rules_report_are_left_to_them():
    doubled = year(earnings_per_share=2.0, weighted_average_shares=100e6, net_income=100e6)
    wrong_unit = year(shares_outstanding=100e6, weighted_average_shares=100e3)

    assert not agreement("eps_close", [doubled], [])
    assert not agreement("shares_near_weighted", [wrong_unit], [])


def metric_row(period_end: str, **values) -> dict:
    columns = METRIC_COLUMNS.split(",")

    return {
        **dict.fromkeys(columns),
        "symbol": "AAA",
        "period_end": period_end,
        "fiscal_year": int(period_end[:4]),
        "fiscal_period": "Q3",
        **values,
    }


def test_fresh_compares_each_company_with_its_own_newest_price():
    prices = [{"symbol": "AAA", "date": "2026-12-14"}]
    behind = [{"symbol": "AAA", "latest_close_date": "2026-12-11"}]
    current = [{"symbol": "AAA", "latest_close_date": "2026-12-14"}]

    assert run("fresh", {"daily": behind, "prices": prices})
    assert not run("fresh", {"daily": current, "prices": prices})


def test_missing_rows_skips_periods_without_an_income_statement():
    held = quarter(18)
    absent = quarter(19)
    empty = {
        "symbol": "AAA",
        "period_end": absent["period_end"],
        "total_assets": 5000e6,
    }
    data = {
        "daily": [{"symbol": "AAA"}],
        "annual": [],
        "annual_metrics": [],
        "quarterly_metrics": [metric_row(held["period_end"])],
    }

    no_quarter = run("missing_rows", {**data, "quarterly": [held, absent]})
    no_daily = run("missing_rows", {**data, "daily": [], "quarterly": [held]})

    assert not run("missing_rows", {**data, "quarterly": [held, empty]})
    assert "no quarterly row" in no_quarter[0]["message"]
    assert "no daily row" in no_daily[0]["message"]


@pytest.mark.parametrize("price_to_earnings,flagged", [
    # Market cap doubled since the quarter ended, and so did the P/E
    (40.0, False),
    (30.0, True),
])
def test_daily_and_quarterly_views_agree_after_the_price_move(price_to_earnings, flagged):
    daily = {
        "symbol": "AAA",
        "financials_period_end": "2026-09-30",
        "market_cap": 200e9,
        "pe_ttm": price_to_earnings,
        "ps_ttm": None,
        "pb_mrq": None,
    }
    quarterly = metric_row("2026-09-30", market_cap=100e9, price_to_earnings_ratio=20.0)

    assert bool(
        run("daily_vs_quarterly", {"daily": [daily], "quarterly_metrics": [quarterly]})
    ) is flagged


def test_margins_that_cannot_be():
    rows = [
        metric_row("2026-06-30", gross_margin=0.4, operating_margin=0.2),
        metric_row("2026-09-30", gross_margin=1.03, operating_margin=1.2),
    ]
    data = {"annual_metrics": [], "quarterly_metrics": rows}

    for name in ("gross_margin_above_100", "operating_above_gross"):
        found = run(name, data)

        assert dates(found) == ["2026-09-30"]


def test_ratio_spike_is_one_finding_a_quarter():
    ends = ("2026-03-31", "2026-06-30", "2026-09-30")
    rows = [
        metric_row(period_end, current_ratio=ratio, quick_ratio=ratio, net_margin=margin)
        for period_end, ratio, margin in zip(ends, (1.0, 3.0, 1.1), (0.1, -0.5, 0.12))
    ]

    for number, row in enumerate(rows, start=1):
        row.update(fiscal_period=f"Q{number}", fiscal_year=2026)

    found = run("ratio_spike", {"quarterly_metrics": rows})

    assert len(found) == 1

    for field in ("current_ratio", "quick_ratio", "net_margin"):
        assert field in found[0]["message"]

    assert (
        "net_margin 0.1 (Q1 2026, 2026-03-31) -> -0.5 (Q2 2026, 2026-06-30) "
        "-> 0.12 (Q3 2026, 2026-09-30)"
        in found[0]["message"]
    )


def full_quarters() -> list[dict]:
    """
    Twenty quarters with every field the formulas below need
    """
    rows = [
        {
            **quarter(index),
            "earnings_per_share": 1.0 + index / 100,
            "free_cash_flow": 80e6 + index * 1e6,
            "dividends_paid": 20e6,
            "interest_expense": 10e6,
            "current_liabilities": 500e6,
            "cash_and_equivalents": 250e6,
        }
        for index in range(20)
    ]

    for row in rows:
        row["filing_date"] = row["period_end"]

    return rows


def test_recalculate_catches_a_changed_value_and_a_lost_one():
    rows = full_quarters()
    newest = rows[-1]
    correct = {
        "market_cap": 10e9,
        "enterprise_value": 10.659e9,
        "price_to_earnings_ratio": 25.0,
        "price_to_book_ratio": round(10_000 / 2020, 6),
        "price_to_sales_ratio": round(10_000 / 4010, 6),
        "enterprise_value_to_revenue_ratio": round(10_659 / 4010, 6),
        "return_on_equity": round(400 / 2010, 6),
        "return_on_assets": round(400 / 5025, 6),
        "return_on_invested_capital": round(600 * 0.79 / 2664.5, 6),
        "asset_turnover": round(4010 / 5025, 6),
        "receivables_turnover": round(4010 / 402, 6),
        "days_sales_outstanding": round(365 * 402 / 4010, 6),
        "quick_ratio": 1.308,
        "operating_cash_flow_ratio": 1.28,
        "debt_to_equity": 0.45,
        "debt_to_assets": 0.18,
        "operating_margin": round(150 / 1010, 6),
        "net_margin": round(100 / 1010, 6),
        "book_value_per_share": 20.0,
        "peg_ratio": round(25 / (4.70 / 4.54 - 1) / 100, 4),
        "earnings_per_share": 1.19,
        "free_cash_flow_per_share": round(99e6 / newest["shares_outstanding"], 6),
        "free_cash_flow_yield": round((96e6 + 97e6 + 98e6 + 99e6) / 10e9, 6),
        "payout_ratio": 0.2,
        "interest_coverage": 15.0,
        "cash_ratio": 0.5,
        "revenue_growth": round(newest["revenue"] / rows[15]["revenue"] - 1, 6),
        "earnings_growth": 0.0,
        "book_value_growth": round(
            newest["shareholders_equity"] / rows[15]["shareholders_equity"] - 1,
            6,
        ),
        "earnings_per_share_growth": round(1.19 / 1.15 - 1, 6),
        "free_cash_flow_growth": round(99 / 95 - 1, 6),
        "operating_income_growth": 0.0,
    }
    prices = [
        priced("2025-10-01", 80.0),
        priced("2026-09-30", 100.0),
    ]
    data = {"annual": [], "annual_metrics": [], "quarterly": rows, "prices": prices}

    view_row = metric_row(newest["period_end"], **correct)

    assert not run("recalculate", {**data, "quarterly_metrics": [view_row]})

    for wrong in (
        {"payout_ratio": 0.22},
        {"revenue_growth": None},
        {"return_on_equity": 0.21},
        {"debt_to_equity": None},
    ):
        found = run("recalculate", {**data, "quarterly_metrics": [{**view_row, **wrong}]})

        assert len(found) == 1
        assert next(iter(wrong)) in found[0]["message"]


def priced(day: str, close: float, shares: float = 100e6) -> dict:
    return {
        "symbol": "AAA",
        "date": day,
        "close": close,
        "market_cap": close * shares,
        "shares_outstanding": shares,
    }


def test_period_market_cap_takes_the_count_its_own_report_settled():
    prices = [
        priced("2026-09-29", 10.0, shares=130e6),
        priced("2026-10-30", 10.0, shares=100e6),
    ]
    reported = {"shares_outstanding": 101e6}
    other_class = {"shares_outstanding": 60e6}

    assert period_market_cap("2026-09-30", reported, prices) == 1000e6
    assert period_market_cap("2026-09-30", other_class, prices) == 1300e6


def daily_view(**values) -> dict:
    return {
        **dict.fromkeys(DAILY_COLUMNS),
        "symbol": "AAA",
        "latest_close_date": "2026-12-14",
        **values,
    }


def test_recalculate_daily_catches_a_wrong_price_change_and_valuation():
    prices = [
        priced("2025-12-01", 50.0),
        priced("2026-12-04", 120.0),
        priced("2026-12-11", 100.0),
        priced("2026-12-14", 110.0),
    ]
    since_december = round(110 / 120 - 1, 6)
    correct = {
        "latest_close": 110.0,
        "latest_m1_close": 100.0,
        "daily_close_change": 0.1,
        "price_change_7_days": since_december,
        "price_change_14_days": 1.2,
        "price_change_30_days": 1.2,
        "price_change_365_days": 1.2,
        "market_cap": 11e9,
        "max_drawdown": round(100 / 120 - 1, 6),
        "rsd_close": round(10 / 110, 6),
        "yearly_mcap_chg": 1.2,
        "mcap_delta_7_days": -1e9,
        "mcap_delta_14_days": 6e9,
        "mcap_delta_30_days": 6e9,
        "mcap_change_7_days": since_december,
        "mcap_change_14_days": 1.2,
        "mcap_change_30_days": 1.2,
        "pe_ttm": 27.5,
        "ps_ttm": round(11_000 / 4010, 6),
        "pb_mrq": round(11_000 / 2020, 6),
        "pcf_ttm": round(11_000 / 640, 6),
        "peg_ratio": round(27.5 / (4.70 / 4.54 - 1) / 100, 4),
        "enterprise_value": 11.659e9,
        "enterprise_to_revenue": round(11_659 / 4010, 6),
        "free_cash_flow_yield": round(390 / 11_000, 6),
        "dividend_yield": round(80 / 11_000, 6),
    }
    rows = full_quarters()
    data = {"annual": [], "quarterly": rows, "prices": prices}

    assert not run("recalculate_daily", {**data, "daily": [daily_view(**correct)]})

    for wrong in ({"price_change_365_days": 1.3}, {"dividend_yield": None}):
        found = run("recalculate_daily", {**data, "daily": [daily_view(**{**correct, **wrong})]})

        assert len(found) == 1
        assert next(iter(wrong)) in found[0]["message"]

    # A report filed on the day of the close counts from the next one
    rows[-1]["filing_date"] = "2026-12-14"

    assert run("recalculate_daily", {**data, "daily": [daily_view(**correct)]})


def test_a_broken_view_is_one_finding():
    companies = [
        {**COMPANY, "symbol": f"S{number:03d}"}
        for number in range(50)
    ]
    found = run(
        "missing_rows",
        {
            "companies": companies,
            "daily": [],
            "annual": [],
            "annual_metrics": [],
            "quarterly": [],
            "quarterly_metrics": [],
        },
    )

    assert len(found) == 1
    assert "50 companies" in found[0]["message"]


def test_share_count_step_reports_recent_steps_only():
    stock = {"symbol": "AAA", "close": 10.0}
    rows = [
        {**stock, "date": "2026-10-01", "market_cap": 800.0},
        {**stock, "date": "2026-10-02", "market_cap": 1000.0},
        {**stock, "date": "2026-12-11", "market_cap": 1010.0},
        {**stock, "date": "2026-12-14", "market_cap": 1300.0},
    ]
    found = run("share_count_step", {"prices": rows})

    assert dates(found) == ["2026-12-14"]


def test_metrics_run_after_their_refresh_and_name_what_feeds_them():
    target = TARGETS["us_metrics"]

    # Refreshed at 07:30 WIB, Tuesday to Saturday
    assert (target.hours_wib, target.weekdays) == ((8,), (1, 2, 3, 4, 5))
    assert "filings" in source("us_metrics", "recalculate")["fix_in"]

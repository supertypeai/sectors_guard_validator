from datetime import date, datetime, timedelta, timezone

from app.guard.core import RunContext
from app.guard.registry import TARGETS
from app.guard.rules import us

import pytest

# Tuesday 2026-12-15 08:00 WIB: Monday 2026-12-14 is the expected US day
TUESDAY_MORNING = RunContext(datetime(2026, 12, 15, 1, tzinfo=timezone.utc))


def defaults(rule) -> dict:
    return {
        name: setting.default
        for name, setting in rule.settings.items()
    }


def run(
    name: str,
    data: dict,
    ctx: RunContext = TUESDAY_MORNING,
    rules: tuple = (*us.PRICE_RULES, *us.COMPANY_RULES),
) -> list[dict]:
    rule = next(
        check
        for check in rules
        if check.name == name
    )

    return list(rule.find(data, ctx, defaults(rule)))


def run_macro(name: str, data: dict) -> list[dict]:
    return run(name, data, rules=us.MACRO_RULES)


def company(symbol: str, **fields) -> dict:
    return {
        "symbol": symbol,
        "cik": f"cik-{symbol}",
        "name": symbol,
        "reporting_currency": "USD",
        "sector": "Industrials",
        "fiscal_year_end": "12-31",
        "indices": ["SP500"],
        "is_active": True,
        **fields,
    }


def price(symbol: str, day: str, close: float = 10.0, **fields) -> dict:
    return {
        "symbol": symbol,
        "date": day,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "market_cap": close * 1_000,
        **fields,
    }


@pytest.mark.parametrize("now_utc,expected", [
    # 08:00 WIB Tuesday: Monday's run has landed
    (datetime(2026, 12, 15, 1, tzinfo=timezone.utc), date(2026, 12, 14)),
    # 06:00 WIB Tuesday: still Friday
    (datetime(2026, 12, 14, 23, tzinfo=timezone.utc), date(2026, 12, 11)),
    # 08:00 WIB Saturday: Friday
    (datetime(2026, 12, 19, 1, tzinfo=timezone.utc), date(2026, 12, 18)),
    # 08:00 WIB Friday 2026-11-27: Thanksgiving Thursday is closed, so Wednesday
    (datetime(2026, 11, 27, 1, tzinfo=timezone.utc), date(2026, 11, 25)),
])
def test_expected_price_day_follows_new_york_and_the_run(now_utc, expected):
    assert us.expected_price_day(RunContext(now_utc)) == expected


def test_freshness_fires_when_the_expected_day_is_missing():
    stale = {"prices": [price("AAA", "2026-12-11")]}
    fresh = {"prices": [price("AAA", "2026-12-14")]}

    assert run("freshness", stale)
    assert not run("freshness", fresh)
    assert run("freshness", {"prices": []})


def test_a_half_finished_push_is_one_finding_and_a_few_gaps_are_one_each():
    companies = [
        company(f"S{number:03d}")
        for number in range(100)
    ]
    half = [
        price(f"S{number:03d}", "2026-12-14")
        for number in range(50)
    ]

    found = run("coverage_latest_day", {"prices": half, "companies": companies})

    assert len(found) == 1
    assert "50 companies (S050 to S099)" in found[0]["message"]

    almost = [
        price(f"S{number:03d}", "2026-12-14")
        for number in range(98)
    ]

    found = run("coverage_latest_day", {"prices": almost, "companies": companies})

    assert [finding["symbol"] for finding in found] == ["S098", "S099"]


def test_inactive_companies_are_not_expected():
    companies = [company("AAA"), company("OLD", is_active=False)]
    prices = [price("AAA", "2026-12-14")]

    assert not run("coverage_latest_day", {"prices": prices, "companies": companies})


def test_ohlc_range_flags_a_close_outside_the_day():
    good = price("AAA", "2026-12-14", 10.0, high=10.5, low=9.5)
    bad = price("AAA", "2026-12-14", 10.0, high=9.8, low=9.5)

    assert not run("ohlc_range", {"prices": [good]})
    assert run("ohlc_range", {"prices": [bad]})


def test_price_gap_skips_weekends_and_holidays_but_not_a_missing_day():
    companies = [company("AAA")]
    # Wednesday, then Friday after Thanksgiving, then Monday
    holiday = [
        price("AAA", "2026-11-25"),
        price("AAA", "2026-11-27"),
        price("AAA", "2026-11-30"),
    ]
    missing = [
        price("AAA", "2026-12-07"),
        price("AAA", "2026-12-09"),
    ]

    assert not run("price_gap", {"prices": holiday, "companies": companies})
    assert run("price_gap", {"prices": missing, "companies": companies})


def test_extreme_move_flags_a_one_day_split_sized_drop():
    prices = [
        price("AAA", "2026-12-10", 100.0),
        price("AAA", "2026-12-11", 50.0),
        price("AAA", "2026-12-14", 52.0),
    ]

    found = run("extreme_move", {"prices": prices})

    assert len(found) == 1 and found[0]["date"] == "2026-12-11"


def test_market_cap_missing_after_a_day_that_had_one():
    prices = [
        price("AAA", "2026-12-10"),
        price("AAA", "2026-12-11", market_cap=None),
    ]

    assert run("market_cap_missing", {"prices": prices})


def test_implied_shares_flip_flags_a_count_that_comes_back_but_not_a_merger():
    start = date(2026, 11, 2)
    steady = [
        price("AAA", (start + timedelta(days=offset)).isoformat(), 10.0)
        for offset in range(12)
    ]
    merger = [
        *steady,
        price("AAA", "2026-11-14", 10.0, market_cap=10.0 * 1_600),
        price("AAA", "2026-11-15", 10.0, market_cap=10.0 * 1_600),
    ]
    flipped = [
        *steady,
        price("AAA", "2026-11-14", 10.0, market_cap=10.0 * 1_600),
        price("AAA", "2026-11-15", 10.0),
    ]

    assert not run("implied_shares_flip", {"prices": steady})
    assert not run("implied_shares_flip", {"prices": merger})

    found = run("implied_shares_flip", {"prices": flipped})

    assert found[0]["date"] == "2026-11-14" and "back on 2026-11-15" in found[0]["message"]


def test_company_rules():
    companies = [
        company("GOOG", cik="1"),
        company("GOOGL", cik="1"),
        company("AAA", cik="2"),
        company("BBB", cik="2"),
        company("CCC", sector=None, indices=[]),
        company("DDD", reporting_currency="GBP"),
    ]

    assert run("active_count", {"companies": companies})

    shared = run("shared_cik", {"companies": companies})

    assert [finding["symbol"] for finding in shared] == ["AAA"]

    missing = run("required_fields", {"companies": companies})

    assert len(missing) == 1 and "sector, indices" in missing[0]["message"]
    assert run("reporting_currency", {"companies": companies})[0]["symbol"] == "DDD"

    found = run(
        "without_financials",
        {
            "companies": companies,
            "annual": [{"symbol": "GOOG"}],
            "quarterly": [{"symbol": "GOOGL"}, {"symbol": "AAA"}],
        },
    )

    assert [finding["symbol"] for finding in found] == ["BBB", "CCC", "DDD"]


def test_us_findings_point_at_the_us_pipeline_on_dagu():
    from app.guard.registry import source

    found = source("us_prices", "coverage_latest_day")

    assert found["fix_in"] == "fix in sectors_us_pipeline/daily-prices (Dagu)"
    assert TARGETS["us_prices"].weekdays == (1, 2, 3, 4, 5)


def series(series_id: str, frequency: str, category: str = "labor") -> dict:
    return {
        "series_id": series_id,
        "name": series_id,
        "category": category,
        "frequency": frequency,
    }


def observation(series_id: str, day: str, value: float = 1.0, **fields) -> dict:
    return {
        "series_id": series_id,
        "date": day,
        "value": value,
        "prior_date": None,
        "prior_value": None,
        "change": None,
        "yoy_date": None,
        "yoy_value": None,
        "yoy_change": None,
        **fields,
    }


def test_series_landed_finds_a_series_the_run_left_out():
    observations = [
        observation("DGS10", "2026-12-14", updated_at="2026-12-15T23:07:00+00:00"),
        observation("DGS30", "2026-12-14", updated_at="2026-12-15T23:06:00+00:00"),
        observation("DFF", "2026-12-10", updated_at="2026-12-11T23:01:00+00:00"),
        observation("DFF", "2026-12-09", updated_at="2026-12-11T23:01:00+00:00"),
    ]
    found = run_macro("series_landed", {"observations": observations})

    assert [finding["field"] for finding in found] == ["DFF"]


def test_catalog_complete_wants_every_series_observed():
    catalog = [
        series("UNRATE", "monthly"),
        series("ICSA", "weekly"),
    ]
    found = run_macro(
        "catalog_complete",
        {
            "catalog": catalog,
            "observations": [observation("UNRATE", "2026-11-01")],
        },
    )

    assert [finding["field"] for finding in found] == ["us_macro_series_catalog", "ICSA"]


def test_macro_freshness_allows_each_frequency_its_own_lag():
    catalog = [
        series("DGS10", "daily", "treasury_yields"),
        series("CCSA", "weekly"),
        series("PCEPI", "monthly"),
        series("GDP", "quarterly", "gdp"),
    ]
    catalog.append(series("DEXUSEU", "daily", "fx"))
    observations = [
        # Thursday: only Friday and Monday trading days between, inside the 3 allowed
        observation("DGS10", "2026-12-10"),
        # A week old: allowed for FX, which FRED publishes weekly
        observation("DEXUSEU", "2026-12-04"),
        # 24 days before Tuesday 2026-12-15, past the 21 allowed
        observation("CCSA", "2026-11-21"),
        # 75 days old, inside the 100 allowed
        observation("PCEPI", "2026-10-01"),
        observation("GDP", "2026-07-01"),
    ]
    found = run_macro(
        "freshness",
        {
            "catalog": catalog,
            "observations": observations,
        },
    )

    assert [finding["field"] for finding in found] == ["CCSA"]


def test_row_math_checks_dates_and_the_change():
    rows = [
        observation(
            "UNRATE",
            "2026-11-01",
            4.4,
            prior_date="2026-10-01",
            prior_value=4.3,
            change=0.1,
        ),
        observation(
            "UNRATE",
            "2026-10-01",
            4.3,
            prior_date="2026-10-01",
            prior_value=4.2,
            change=0.1,
        ),
        observation("CPI", "2026-11-01", 320.0, change=1.0),
        observation(
            "SOFR",
            "2026-12-10",
            4.15,
            prior_date="2026-12-09",
            prior_value=3.91,
            change=0.3,
        ),
    ]
    found = run_macro("row_math", {"observations": rows})
    messages = [
        finding["message"]
        for finding in found
    ]

    assert len(found) == 3
    assert "prior_date 2026-10-01 not before the date" in messages[0]
    assert "change without a prior value" in messages[1]
    assert "value minus prior is 0.24" in messages[2]


def test_step_flags_a_lost_month_but_not_the_shutdown():
    catalog = [series("UNRATE", "monthly")]
    rows = [
        observation("UNRATE", day)
        for day in ("2025-09-01", "2025-11-01", "2025-12-01", "2026-02-01")
    ]
    found = run_macro(
        "step",
        {
            "catalog": catalog,
            "observations": rows,
        },
    )

    assert [finding["date"] for finding in found] == ["2025-12-01"]


def test_curve_complete_waits_a_day_for_the_yields():
    catalog = [
        series("DGS10", "daily", "treasury_yields"),
        series("DGS2", "daily", "treasury_yields"),
        series("T10Y2Y", "daily", "treasury_yields"),
    ]
    rows = [
        observation("DGS10", "2026-12-09"),
        observation("T10Y2Y", "2026-12-09"),
        observation("DGS10", "2026-12-10"),
        observation("DGS2", "2026-12-10"),
        observation("T10Y2Y", "2026-12-10"),
        # Spreads come out the same evening, the yields the day after
        observation("T10Y2Y", "2026-12-11"),
    ]
    found = run_macro(
        "curve_complete",
        {
            "catalog": catalog,
            "observations": rows,
        },
    )

    assert found == [
        {
            "message": "2026-12-09: no DGS2",
            "date": "2026-12-09",
        }
    ]


def test_macro_runs_after_the_dagu_macro_run():
    from app.guard.registry import source

    assert TARGETS["us_macro"].weekdays == (1, 2, 3, 4, 5)
    assert source("us_macro", "row_math")["fix_in"] == "fix in sectors_us_pipeline/macro (Dagu)"


class FakeQuery:
    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows

    def select(self, columns: str) -> "FakeQuery":
        return self

    def order(self, column: str, desc: bool = False) -> "FakeQuery":
        return self

    def limit(self, count: int) -> "FakeQuery":
        return self

    def execute(self) -> "FakeQuery":
        return self

    @property
    def data(self) -> list[dict]:
        return self.rows


class FakeDatabase:
    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows
        self.names = []

    def table(self, name: str) -> FakeQuery:
        self.names.append(name)

        return FakeQuery(self.rows)


@pytest.mark.parametrize("updated_at,flagged", [
    # Monday's 23:00 UTC run, read at 01:00 UTC Tuesday
    ("2026-12-14T23:01:00+00:00", False),
    # Last written Thursday night: the runs since did not land
    ("2026-12-11T23:01:18+00:00", True),
])
def test_run_landed_reads_the_newest_write(updated_at, flagged):
    check = next(
        rule
        for rule in us.MACRO_RULES
        if rule.name == "run_landed"
    )
    database = FakeDatabase([{"updated_at": updated_at}])
    rows_read, found = check.run(TUESDAY_MORNING, database, defaults(check))

    assert rows_read == 1
    assert bool(found) is flagged



# Wednesday 2026-12-16 07:00 WIB, the us_financials target's hour
WEDNESDAY_MORNING = RunContext(datetime(2026, 12, 16, 0, tzinfo=timezone.utc))


@pytest.mark.parametrize("updated_at,flagged", [
    # Tuesday's 02:00 UTC filings run pushed us_companies an hour later
    ("2026-12-15T03:10:00+00:00", False),
    # Last written Friday: Tuesday's run did not land
    ("2026-12-11T06:08:16+00:00", True),
])
def test_filings_run_shows_in_us_companies(updated_at, flagged):
    check = next(
        rule
        for rule in us.FINANCIAL_RULES
        if rule.name == "run_landed"
    )
    database = FakeDatabase([{"updated_at": updated_at}])
    rows_read, found = check.run(WEDNESDAY_MORNING, database, defaults(check))

    assert rows_read == 1
    assert database.names == ["us_companies"]
    assert bool(found) is flagged
    assert "us_buybacks_quarterly" in check.tables

def run_financials(name: str, data: dict, ctx: RunContext = TUESDAY_MORNING) -> list[dict]:
    return run(name, data, ctx, rules=us.FINANCIAL_RULES)


def statement(symbol: str, period_end: str, period: str | None = None, **values) -> dict:
    return {
        "symbol": symbol,
        "period_end": period_end,
        "fiscal_year": int(period_end[:4]),
        "fiscal_period": period,
        "filing_date": "2026-12-01",
        **values,
    }


def flagged(found: list[dict]) -> list[str]:
    return [
        finding["symbol"]
        for finding in found
    ]


def test_stale_reports_judges_foreign_filers_on_their_years():
    companies = [
        company("AAA"),
        company("BBB"),
        company("ASML"),
        company("OLD", is_active=False),
    ]
    found = run_financials(
        "stale_reports",
        {
            "companies": companies,
            "quarter_ends": [
                {"symbol": "AAA", "period_end": "2026-09-30"},
                {"symbol": "BBB", "period_end": "2026-03-31"},
                {"symbol": "ASML", "period_end": "2025-06-30"},
                {"symbol": "OLD", "period_end": "2020-03-31"},
            ],
            "annual_ends": [
                {"symbol": "ASML", "period_end": "2025-12-31"},
            ],
        },
    )

    assert flagged(found) == ["BBB"]


def test_balance_identity_tries_minority_inside_and_outside_equity():
    rows = [
        # Minority interest outside equity closes the gap
        statement(
            "AAA",
            "2025-12-31",
            total_assets=100,
            total_liabilities=60,
            shareholders_equity=30,
            minority_interest=10,
        ),
        statement(
            "BBB",
            "2025-12-31",
            total_assets=100,
            total_liabilities=60,
            shareholders_equity=30,
        ),
        # Temporary equity, on the default skip list
        statement(
            "ARES",
            "2025-12-31",
            total_assets=100,
            total_liabilities=60,
            shareholders_equity=20,
        ),
    ]
    found = run_financials("balance_identity", {"annual": rows, "quarterly": []})

    assert flagged(found) == ["BBB"]


def test_statement_signs_and_identities():
    rows = [
        statement("GP", "2025-12-31", revenue=100, gross_profit=120),
        statement("NEG", "2025-12-31", capex=-5, dividends_paid=3),
        statement("FCF", "2025-12-31", free_cash_flow=50e6, operating_cash_flow=80e6, capex=10e6),
        statement("DEBT", "2025-12-31", total_debt=100e6, short_term_debt=10e6, long_term_debt=50e6,
                  total_liabilities=80e6),
        statement("LATE", "2025-12-31", filing_date="2025-12-30"),
        statement("YEAR", "2025-12-31", fiscal_year=2028),
    ]
    data = {"annual": rows, "quarterly": []}

    assert flagged(run_financials("gross_profit_above_revenue", data)) == ["GP"]
    assert flagged(run_financials("negative_outflows", data)) == ["NEG"]
    assert flagged(run_financials("fcf_identity", data)) == ["FCF"]
    assert flagged(run_financials("debt_parts", data)) == ["DEBT"]
    assert flagged(run_financials("debt_above_liabilities", data)) == ["DEBT"]
    assert flagged(run_financials("filing_before_period", data)) == ["LATE"]
    assert flagged(run_financials("fiscal_year_label", data)) == ["YEAR"]


def test_eps_and_shares_reconcile_with_income():
    rows = [
        statement("OK", "2025-12-31", earnings_per_share=2.0, weighted_average_shares=100e6,
                  net_income=200e6, shares_outstanding=101e6),
        # A reverse split applied to EPS and not to the share count
        statement("SPLIT", "2025-12-31", earnings_per_share=10.0, weighted_average_shares=100e6,
                  net_income=200e6, shares_outstanding=20e6),
        # Two cents a share is 25M, 6M off: within half a cent a share
        statement("CENTS", "2025-12-31", earnings_per_share=0.02, weighted_average_shares=1255e6,
                  net_income=19e6),
        # Income to common is what EPS divides, so a wrong one is flagged
        statement("COMMON", "2025-12-31", earnings_per_share=0.91, weighted_average_shares=593e6,
                  net_income=539e6, net_income_common_stock=-3074e6),
    ]
    data = {"annual": rows, "quarterly": []}

    found = run_financials("eps_reconcile", data)

    assert flagged(found) == ["SPLIT", "COMMON"]
    assert "net income to common" in found[1]["message"]
    assert flagged(run_financials("shares_vs_weighted", data)) == ["SPLIT"]


def quarter_rows(symbol: str, revenues: dict) -> list[dict]:
    months = {
        "Q1": "03-31",
        "Q2": "06-30",
        "Q3": "09-30",
        "Q4": "12-31",
    }

    return [
        statement(symbol, f"2025-{months[quarter]}", quarter, revenue=revenue)
        for quarter, revenue in revenues.items()
    ]


def year_row(symbol: str, start: str, end: str, revenue: float) -> dict:
    return statement(symbol, end, period_start=start, fiscal_year=2025, revenue=revenue)


def test_an_empty_q4_counts_only_where_it_could_be_worked_out():
    annual = [
        year_row("AAA", "2025-01-01", "2025-12-31", 400),
        # Restated after a spinoff: the year minus Q1 to Q3 is below zero
        year_row("BBB", "2025-01-01", "2025-12-31", 200),
        year_row("CCC", "2025-01-01", "2025-12-31", 400),
    ]
    quarterly = [
        *quarter_rows("AAA", {"Q1": 100, "Q2": 100, "Q3": 100, "Q4": None}),
        *quarter_rows("BBB", {"Q1": 100, "Q2": 100, "Q3": 100, "Q4": None}),
        # No Q2, so no Q4 can be worked out
        *quarter_rows("CCC", {"Q1": 100, "Q3": 100, "Q4": None}),
    ]
    found = run_financials("revenue_missing", {"annual": annual, "quarterly": quarterly})

    assert flagged(found) == ["AAA"]
    assert "gives 100" in found[0]["message"]


def test_a_moved_year_end_keeps_each_q4_with_its_own_year():
    # Fiscal 2025 ends in July, then a five-month year to December takes
    # the same label, as FERG did
    annual = [
        year_row("FERG", "2024-08-01", "2025-07-31", 400),
        year_row("FERG", "2025-08-01", "2025-12-31", 170),
    ]
    quarterly = [
        statement("FERG", "2024-10-31", "Q1", fiscal_year=2025, revenue=100),
        statement("FERG", "2025-01-31", "Q2", fiscal_year=2025, revenue=100),
        statement("FERG", "2025-04-30", "Q3", fiscal_year=2025, revenue=100),
        statement("FERG", "2025-07-31", "Q4", fiscal_year=2025, revenue=None),
        statement("FERG", "2025-10-31", "Q1", fiscal_year=2025, revenue=110),
        statement("FERG", "2025-12-31", "Q4", fiscal_year=2025, revenue=None),
    ]

    found = run_financials("revenue_missing", {"annual": annual, "quarterly": quarterly})

    # Only July's Q4 has its three earlier quarters
    assert [finding["date"] for finding in found] == ["2025-07-31"]
    assert "gives 100" in found[0]["message"]


def test_revenue_missing_and_jump_follow_each_company():
    annual = [
        statement("AAA", "2023-12-31", revenue=100),
        statement("AAA", "2024-12-31", revenue=None),
        statement("BBB", "2023-12-31", revenue=100),
        statement("BBB", "2024-12-31", revenue=500),
        statement("CCC", "2023-12-31", revenue=None),
        statement("CCC", "2024-12-31", revenue=None),
    ]
    data = {"annual": annual, "quarterly": []}

    assert flagged(run_financials("revenue_missing", data)) == ["AAA"]
    assert flagged(run_financials("revenue_jump", {"annual": annual})) == ["BBB"]


def test_financials_point_at_the_filings_run():
    from app.guard.registry import source

    assert TARGETS["us_financials"].weekdays == (2, 5)
    fix_in = source("us_financials", "balance_identity")["fix_in"]

    assert fix_in == "fix in sectors_us_pipeline/filings (Dagu)"


def run_segments(name: str, data: dict) -> list[dict]:
    return run(name, data, rules=us.SEGMENT_RULES)


def segment(symbol: str, period_end: str, period: str | None = None, total: float = 100.0,
            **breakdown) -> dict:
    return {
        "symbol": symbol,
        "period_end": period_end,
        "fiscal_year": int(period_end[:4]),
        "fiscal_period": period,
        "revenue": {
            "total": total,
            **breakdown,
        },
        "operating_income": None,
        "depreciation": None,
        "assets": None,
    }


def financials_row(symbol: str, period_end: str, period: str | None = None, revenue: float = 100.0,
                   **fields) -> dict:
    return {
        "symbol": symbol,
        "period_end": period_end,
        "fiscal_year": int(period_end[:4]),
        "fiscal_period": period,
        "revenue": revenue,
        **fields,
    }


def with_financials(annual: list[dict], financials: list[dict]) -> dict:
    return {
        "annual": annual,
        "quarterly": [],
        "financials_annual": financials,
        "financials_quarterly": [],
    }


def test_segments_sit_on_financials_periods_with_their_labels():
    data = with_financials(
        [
            segment("AAA", "2025-12-31"),
            segment("BBB", "2025-12-31"),
            segment("CCC", "2025-12-31"),
        ],
        [
            financials_row("AAA", "2025-12-31"),
            financials_row("BBB", "2025-12-31", fiscal_year=2026),
        ],
    )
    found = run_segments("on_financials", data)

    assert flagged(found) == ["BBB", "CCC"]
    assert "no financials row" in found[1]["message"]


def test_segment_total_matches_revenue_except_known_definitions():
    data = with_financials(
        [
            segment("AAA", "2025-12-31", total=101),
            segment("BBB", "2025-12-31", total=110),
            # Banks define segment revenue apart from total revenue
            segment("FITB", "2025-12-31", total=150),
        ],
        [
            financials_row("AAA", "2025-12-31"),
            financials_row("BBB", "2025-12-31"),
            financials_row("FITB", "2025-12-31"),
        ],
    )

    assert flagged(run_segments("revenue_vs_financials", data)) == ["BBB"]


def test_breakdowns_labels_and_assets():
    rows = [
        segment(
            "SUM",
            "2025-12-31",
            product=[{"label": "A", "value": 80}, {"label": "B", "value": 40}],
        ),
        # Segment lines can carry eliminations, so they may add up past the total
        segment(
            "SEG",
            "2025-12-31",
            segment=[{"label": "A", "value": 80}, {"label": "B", "value": 40}],
        ),
        segment("MEM", "2025-12-31", product=[{"label": "HomeBuildingMember", "value": 100}]),
        {
            **segment("NEG", "2025-12-31"),
            "assets": {"segment": [{"label": "East", "value": -5}]},
        },
    ]
    data = {"annual": rows, "quarterly": []}

    assert flagged(run_segments("breakdown_above_total", data)) == ["SUM"]
    assert flagged(run_segments("member_labels", data)) == ["MEM"]
    assert flagged(run_segments("negative_assets", data)) == ["NEG"]


def product(label: str) -> list[dict]:
    return [{"label": label, "value": 100}]


def test_label_drift_only_reports_the_newest_period():
    rows = [
        segment("AAA", "2023-12-31", product=product("Data Center")),
        # An old spelling change between two earlier years is not new
        segment("AAA", "2024-12-31", product=product("Data center")),
        segment("AAA", "2025-12-31", product=product("Data center")),
        segment("BBB", "2024-12-31", product=product("Kyprolis")),
        segment("BBB", "2025-12-31", product=product("KYPROLIS")),
    ]
    found = run_segments("label_drift", {"annual": rows, "quarterly": []})

    assert flagged(found) == ["BBB"]
    assert found[0]["message"] == (
        "BBB FY 2025 (2025-12-31): product line KYPROLIS, the period before Kyprolis"
    )


def test_behind_financials_counts_periods_after_the_newest_segments():
    data = with_financials(
        [
            segment("AAA", "2023-12-31"),
            segment("BBB", "2024-12-31"),
        ],
        [
            *[
                financials_row("AAA", f"{year}-12-31")
                for year in (2023, 2024, 2025)
            ],
            financials_row("BBB", "2025-12-31"),
            # No segments at all: a single-segment company
            financials_row("CCC", "2025-12-31"),
        ],
    )

    assert flagged(run_segments("behind_financials", data)) == ["AAA"]


def run_debt(name: str, data: dict) -> list[dict]:
    return run(name, data, rules=us.DEBT_RULES)


def schedule(
    symbol: str,
    period_end: str = "2025-12-31",
    period: str | None = None,
    **fields,
) -> dict:
    return {
        "symbol": symbol,
        "period_end": period_end,
        "fiscal_year": int(period_end[:4]),
        "fiscal_period": period,
        "filing_date": "2026-02-15",
        "long_term_debt": 1000.0,
        "current_portion": None,
        "maturities": [],
        "due_after_year_5": None,
        "notes": [],
        "notes_coverage": None,
        **fields,
    }


def buckets(*pairs) -> list[dict]:
    return [
        {"fiscal_year": year, "amount": amount}
        for year, amount in pairs
    ]


def test_debt_rows_have_sound_shape_and_notes():
    rows = [
        schedule("OK", notes=[{"amount": 900}], notes_coverage=0.9),
        schedule("EARLY", filing_date="2025-12-30"),
        schedule("NEG", maturities=buckets((2026, -5))),
        schedule("LOW", notes=[{"amount": 500}], notes_coverage=0.5),
        schedule("ORPHAN", notes_coverage=0.9),
    ]
    data = {"annual": rows, "quarterly": []}

    assert flagged(run_debt("row_shape", data)) == ["EARLY", "NEG"]
    assert flagged(run_debt("notes_coverage", data)) == ["LOW", "ORPHAN"]


def test_schedule_vs_debt_counts_the_current_portion_once():
    rows = [
        # The current portion sits inside long-term debt, so 1,900 is under 2x
        schedule("OK", current_portion=900, maturities=buckets((2026, 900), (2027, 1000))),
        schedule("BIG", maturities=buckets((2026, 2500))),
    ]

    assert flagged(run_debt("schedule_vs_debt", {"annual": rows, "quarterly": []})) == ["BIG"]


def test_debt_against_the_financials_total():
    data = {
        "annual": [
            schedule("AAA"),
            schedule("BBB"),
        ],
        "quarterly": [],
        "financials_annual": [
            {"symbol": "AAA", "period_end": "2025-12-31", "total_debt": 900},
            {"symbol": "BBB", "period_end": "2025-12-31", "total_debt": 100},
        ],
        "financials_quarterly": [],
    }

    assert flagged(run_debt("vs_financials", data)) == ["BBB"]


def test_first_year_bucket_follows_each_report_convention():
    annual = [
        # Nothing due next year: the filer leaves the year out
        schedule("NONE_DUE", maturities=buckets((2027, 500))),
        schedule("MISSED", current_portion=100, maturities=buckets((2027, 500))),
        schedule("ANNUAL", current_portion=100, maturities=buckets((2026, 100), (2027, 500))),
    ]
    quarterly = [
        # A 10-Q without a remainder bucket starts at the current year
        schedule(
            "CURRENT",
            "2025-06-30",
            "Q2",
            current_portion=100,
            maturities=buckets((2025, 100)),
        ),
        schedule(
            "REMAINDER",
            "2025-06-30",
            "Q2",
            current_portion=100,
            maturities=[{"fiscal_year": 2025, "amount": 50, "remainder_of_year": True}],
        ),
    ]
    found = run_debt("first_year_bucket", {"annual": annual, "quarterly": quarterly})

    assert flagged(found) == ["MISSED"]


def run_buybacks(name: str, data: dict) -> list[dict]:
    rule = next(
        check
        for check in us.BUYBACK_RULES
        if check.name == name
    )

    return list(rule.find(data, TUESDAY_MORNING, defaults(rule)))


def buyback(
    symbol: str,
    period_start: str,
    period_end: str,
    period: str | None = None,
    **fields,
) -> dict:
    return {
        "symbol": symbol,
        "period_start": period_start,
        "period_end": period_end,
        "fiscal_year": int(period_end[:4]),
        "fiscal_period": period,
        "filing_date": "2026-02-15",
        "shares_purchased": None,
        "amount_purchased": None,
        "average_price": None,
        "excise_tax": None,
        "latest_authorized_amount": None,
        "latest_authorized_year": None,
        "remaining_amount": None,
        **fields,
    }


def closes_for(symbol: str, row: dict, price: float, market_cap: float | None = None) -> dict:
    from app.guard.rules.us import buybacks

    return {
        (symbol, found): {"close": price, "market_cap": market_cap}
        for found in buybacks.sample_days(row)
    }


def test_sample_days_start_on_the_first_trading_day_and_step_by_friday():
    from app.guard.rules.us import buybacks

    row = buyback("AAA", "2021-01-01", "2021-01-31")

    # New Year's Day is closed, and January 31 2021 is a Sunday
    assert buybacks.sample_days(row) == [
        "2021-01-04",
        "2021-01-08",
        "2021-01-15",
        "2021-01-22",
        "2021-01-29",
    ]


def test_price_in_range_allows_spin_off_adjusted_closes_but_not_units():
    rows = [
        # Half the close: a spin-off can do that, a unit error cannot
        buyback(
            "SPIN",
            "2025-01-01",
            "2025-03-31",
            "Q1",
            amount_purchased=2000,
            shares_purchased=10,
        ),
        buyback("UNIT", "2025-01-01", "2025-03-31", "Q1", amount_purchased=40, shares_purchased=10),
        buyback(
            "BIG",
            "2025-01-01",
            "2025-03-31",
            "Q1",
            amount_purchased=6000,
            shares_purchased=10,
        ),
        # No closes from the period's start: priced against nothing
        buyback("NEW", "2020-10-01", "2025-03-31", amount_purchased=40, shares_purchased=10),
    ]
    closes = {}

    for row in rows[:3]:
        closes.update(closes_for(row["symbol"], row, 100.0))

    closes.update(
        {
            ("NEW", "2025-03-31"): {"close": 100.0},
        }
    )
    data = {"annual": [], "quarterly": rows, "closes": closes}

    assert flagged(run_buybacks("price_in_range", data)) == ["UNIT", "BIG"]


def test_vs_cash_flow_flags_only_an_amount_above_the_cash():
    data = {
        "annual": [
            # Shares withheld for taxes are paid in cash beside the program
            buyback("WITHHELD", "2025-01-01", "2025-12-31", amount_purchased=20),
            buyback("DOUBLE", "2025-01-01", "2025-12-31", amount_purchased=300),
        ],
        "quarterly": [],
        "financials_annual": [
            {"symbol": "WITHHELD", "period_end": "2025-12-31", "share_repurchases": 200},
            {"symbol": "DOUBLE", "period_end": "2025-12-31", "share_repurchases": 100},
        ],
        "financials_quarterly": [],
    }

    assert flagged(run_buybacks("vs_cash_flow", data)) == ["DOUBLE"]


def buyback_quarters(symbol: str, ends: tuple, amounts: tuple) -> list[dict]:
    return [
        buyback(symbol, "2000-01-01", end, quarter, amount_purchased=amount)
        for quarter, end, amount in zip(("Q1", "Q2", "Q3", "Q4"), ends, amounts)
    ]


def test_buyback_quarters_sum_to_their_year_by_dates():
    calendar_ends = ("2025-03-31", "2025-06-30", "2025-09-30", "2025-12-31")
    annual = [
        buyback("OK", "2025-01-01", "2025-12-31", amount_purchased=400),
        buyback("OFF", "2025-01-01", "2025-12-31", amount_purchased=400),
        buyback("MOVED", "2024-08-01", "2025-07-31", amount_purchased=400),
        buyback("MOVED", "2025-08-01", "2025-12-31", amount_purchased=150),
    ]
    quarterly = [
        *buyback_quarters("OK", calendar_ends, (100, 100, 100, 100)),
        *buyback_quarters("OFF", calendar_ends, (100, 100, 100, 200)),
        *buyback_quarters(
            "MOVED",
            ("2024-10-31", "2025-01-31", "2025-04-30", "2025-07-31"),
            (100, 100, 100, 100),
        ),
        buyback("MOVED", "2025-08-01", "2025-10-31", "Q1", amount_purchased=90),
        buyback("MOVED", "2025-11-01", "2025-12-31", "Q4", amount_purchased=60),
    ]
    found = run_buybacks("quarters_vs_year", {"annual": annual, "quarterly": quarterly})

    assert flagged(found) == ["OFF"]


def test_buyback_row_checks():
    rows = [
        buyback("SHAPE", "2025-01-01", "2025-12-31", latest_authorized_year=2026),
        buyback("TAX", "2025-01-01", "2025-12-31", amount_purchased=100, excise_tax=10),
        buyback("THOUSANDS", "2025-01-01", "2025-12-31", remaining_amount=631_782),
        buyback("HUGE", "2025-01-01", "2025-12-31", remaining_amount=5e9),
    ]
    closes = closes_for("HUGE", rows[3], 10.0, market_cap=1e9)
    data = {"annual": rows, "quarterly": [], "closes": closes}

    assert flagged(run_buybacks("row_shape", data)) == ["SHAPE"]
    assert flagged(run_buybacks("excise_tax", data)) == ["TAX"]
    assert flagged(run_buybacks("remaining_amount", data)) == ["THOUSANDS", "HUGE"]


def test_approvals_never_age_and_money_left_needs_one_to_rise():
    rows = [
        buyback(
            "AAA",
            "2024-01-01",
            "2024-03-31",
            "Q1",
            latest_authorized_year=2024,
            remaining_amount=500,
        ),
        buyback(
            "AAA",
            "2024-04-01",
            "2024-06-30",
            "Q2",
            latest_authorized_year=2022,
            remaining_amount=400,
        ),
        buyback(
            "BBB",
            "2024-01-01",
            "2024-03-31",
            "Q1",
            latest_authorized_year=2023,
            remaining_amount=100,
        ),
        buyback(
            "BBB",
            "2024-04-01",
            "2024-06-30",
            "Q2",
            latest_authorized_year=2023,
            remaining_amount=300,
        ),
        # A new approval explains the rise
        buyback(
            "CCC",
            "2024-01-01",
            "2024-03-31",
            "Q1",
            latest_authorized_year=2023,
            remaining_amount=100,
        ),
        buyback(
            "CCC",
            "2024-04-01",
            "2024-06-30",
            "Q2",
            latest_authorized_year=2024,
            remaining_amount=300,
        ),
    ]
    data = {"annual": [], "quarterly": rows}

    assert flagged(run_buybacks("approval_age", data)) == ["AAA"]
    assert flagged(run_buybacks("remaining_rises", data)) == ["BBB"]


def test_an_older_rise_in_money_left_is_history():
    rows = [
        buyback(
            "OLD",
            start,
            end,
            quarter,
            latest_authorized_year=2023,
            remaining_amount=remaining,
        )
        for start, end, quarter, remaining in (
            ("2024-01-01", "2024-03-31", "Q1", 100),
            ("2024-04-01", "2024-06-30", "Q2", 300),
            ("2024-07-01", "2024-09-30", "Q3", 250),
        )
    ]
    data = {"annual": [], "quarterly": rows}

    assert run_buybacks("remaining_rises", data) == []


def test_buyback_quarters_a_few_percent_off_their_year_pass():
    calendar_ends = ("2025-03-31", "2025-06-30", "2025-09-30", "2025-12-31")
    annual = [
        buyback("CLOSE", "2025-01-01", "2025-12-31", amount_purchased=400),
    ]
    quarterly = buyback_quarters("CLOSE", calendar_ends, (100, 100, 100, 116))
    found = run_buybacks("quarters_vs_year", {"annual": annual, "quarterly": quarterly})

    assert found == []


def run_ownership(name: str, data: dict) -> list[dict]:
    return run(name, data, rules=us.OWNERSHIP_RULES)


def filing(symbol: str, accession: str, holder_cik: str = "0000000001", **fields) -> dict:
    return {
        "symbol": symbol,
        "accession_number": accession,
        "holder_cik": holder_cik,
        "holder_name": "Holder",
        "ownership_type": "passive",
        "filing_date": "2026-12-01",
        "event_date": "2026-11-30",
        "cusip": "037833100",
        "pct_of_class": 6.0,
        "rule_filed_under": "Rule 13d-1(b)",
        "tags": [],
        "is_latest": True,
        "shares": 60.0,
        "sole_voting_power": 60.0,
        "shared_voting_power": 0.0,
        "sole_dispositive_power": 60.0,
        "shared_dispositive_power": 0.0,
        **fields,
    }


def test_filing_shape_follows_the_staging_rules():
    rows = [
        filing("OK", "1", rule_filed_under="Rule 13d-1(b), Rule 13d-1(c)", tags=["investment"]),
        filing("TYPE", "2", ownership_type="other"),
        filing("PCT", "3", pct_of_class=120),
        filing("EVENT", "4", event_date="2026-12-02"),
        filing("TAG", "5", tags=["merger"]),
        filing("RULE", "6", rule_filed_under="Rule 13d-1(e)"),
        filing("CUSIP", "7", cusip="587733R102"),
    ]

    assert flagged(run_ownership("row_shape", {"filings": rows})) == [
        "TYPE",
        "PCT",
        "EVENT",
        "TAG",
        "RULE",
        "CUSIP",
    ]


def test_each_holder_has_one_latest_filing():
    rows = [
        filing("AAA", "1"),
        filing("AAA", "2", is_latest=False),
        filing("BBB", "3"),
        filing("BBB", "4"),
        filing("CCC", "5", is_latest=False),
    ]
    found = run_ownership("one_latest", {"filings": rows})

    assert flagged(found) == ["BBB", "CCC"]


def test_class_size_compares_with_the_shares_of_the_time():
    outstanding = [
        {"symbol": "AAA", "period_end": "2026-09-30", "shares_outstanding": 1000},
        {"symbol": "BBB", "period_end": "2026-09-30", "shares_outstanding": 1000},
    ]
    filings = [
        filing("AAA", "1", shares=60, pct_of_class=6.0),
        # 1 share as 10%: a placeholder
        filing("BBB", "2", shares=1, pct_of_class=10.0),
    ]
    found = run_ownership("class_size", {"filings": filings, "outstanding": outstanding})

    assert flagged(found) == ["BBB"]


def test_ownership_body_stakes_and_quiet_spells():
    empty = [
        filing("STAKE", "1"),
        # A filing with no stake has no body by design
        filing("NOSTAKE", "2", shares=None, pct_of_class=None),
    ]
    over = [
        filing("OVER", "1", "1", pct_of_class=60),
        filing("OVER", "2", "2", pct_of_class=50),
        filing("TSN", "3", "1", pct_of_class=60),
        filing("TSN", "4", "2", pct_of_class=50),
    ]

    assert flagged(run_ownership("body_missing", {"empty": empty, "blank": []})) == ["STAKE"]
    assert flagged(run_ownership("over_owned", {"filings": over})) == ["OVER"]
    assert run_ownership("quiet", {"newest": [{"symbol": "AAA", "filing_date": "2026-11-01"}]})
    assert not run_ownership("quiet", {"newest": [{"symbol": "AAA", "filing_date": "2026-12-10"}]})


def run_trades(name: str, data: dict) -> list[dict]:
    return run(name, data, rules=us.TRADE_RULES)


def trade(doc_id: str, **fields) -> dict:
    return {
        "doc_id": doc_id,
        "row_index": 1,
        "symbol": "AAPL",
        "chamber": "house",
        "state": "GA",
        "owner": "self",
        "transaction_type": "buy",
        "sale_type": None,
        "transaction_date": "2026-11-20",
        "filing_date": "2026-12-01",
        "amount_low": 1001,
        "amount_high": 15000,
        **fields,
    }


def test_trade_shape_follows_the_staging_rules():
    rows = [
        trade("OK"),
        trade("OK-SALE", transaction_type="sell", sale_type="partial"),
        # The 278-T does not say whether a sale was full or partial
        trade("OGE-OK", chamber="executive", state=None, transaction_type="sell"),
        trade("CAPS", owner="Spouse"),
        trade("HOUSE-SALE", transaction_type="sell"),
        trade("BUY-SALE", sale_type="full"),
        trade("BRACKET", amount_low=15000, amount_high=1001),
        trade("OLD", transaction_date="2007-12-31"),
        trade("EXEC", chamber="executive", state=None),
        trade("OGE-STATE", chamber="executive"),
    ]
    found = run_trades("row_shape", {"trades": rows})

    assert [finding["id"].split("/")[0] for finding in found] == [
        "CAPS",
        "HOUSE-SALE",
        "BUY-SALE",
        "BRACKET",
        "OLD",
        "EXEC",
        "OGE-STATE",
    ]


def test_trades_are_dated_and_point_at_our_companies():
    rows = [
        trade("OK"),
        trade("LATE", transaction_date="2026-12-02"),
        trade("TICKER", symbol="FB"),
    ]
    data = {"trades": rows, "companies": [{"symbol": "AAPL"}]}

    assert [finding["id"] for finding in run_trades("filed_before_trade", data)] == ["LATE/1"]
    assert [finding["id"] for finding in run_trades("symbol_known", data)] == ["TICKER/1"]


def test_each_chamber_keeps_filing():
    newest = [
        {"chamber": "house", "filing_date": "2026-11-20"},
        {"chamber": "executive", "filing_date": "2026-11-01"},
    ]
    found = run_trades("chamber_fresh", {"newest": newest})

    # 25 days without a House filing, 44 without an executive one
    assert [finding["field"] for finding in found] == ["house"]


class FakeHoldingsQuery:
    """
    Answers the period lookups and exact counts the holdings checks send
    """

    def __init__(self, table: "FakeHoldings") -> None:
        self.table = table
        self.filters = []
        self.negate = False
        self.columns = ""

    def select(self, columns: str, count: str | None = None) -> "FakeHoldingsQuery":
        self.columns = columns

        return self

    @property
    def not_(self) -> "FakeHoldingsQuery":
        self.negate = True

        return self

    def in_(self, column: str, values: list) -> "FakeHoldingsQuery":
        self.filters.append(("not_in" if self.negate else "in", column))
        self.negate = False

        return self

    def or_(self, expression: str) -> "FakeHoldingsQuery":
        self.filters.append(("or", expression))

        return self

    def eq(self, column: str, value) -> "FakeHoldingsQuery":
        self.filters.append(("eq", value))

        return self

    def lt(self, column: str, value) -> "FakeHoldingsQuery":
        self.filters.append(("lt", value))

        return self

    def gte(self, column: str, value) -> "FakeHoldingsQuery":
        return self

    def order(self, column: str, desc: bool = False) -> "FakeHoldingsQuery":
        return self

    def limit(self, count: int) -> "FakeHoldingsQuery":
        return self

    def execute(self) -> "FakeHoldingsQuery":
        return self

    @property
    def data(self) -> list[dict]:
        below = [
            value
            for kind, value in self.filters
            if kind == "lt"
        ]
        periods = [
            period
            for period in self.table.periods
            if not below or period < below[0]
        ]

        return [{"report_period": period} for period in periods[:1]]

    @property
    def count(self) -> int:
        for kind, value in self.filters:
            if kind == "eq":
                return self.table.counts[value]

            if kind == "or":
                return self.table.bad.get(value.split(".")[0], 0)

            if kind == "not_in":
                return self.table.bad.get(value, 0)

        return 0


class FakeHoldings:
    def __init__(self, counts: dict, bad: dict | None = None) -> None:
        self.counts = counts
        self.periods = sorted(counts, reverse=True)
        self.bad = bad or {}

    def table(self, name: str) -> FakeHoldingsQuery:
        return FakeHoldingsQuery(self)


def run_holdings(name: str, db: FakeHoldings, now: str = "2026-12-16T04:30:00+00:00") -> list[dict]:
    from datetime import datetime

    check = next(
        check
        for check in us.HOLDING_CHECKS
        if check.name == name
    )
    ctx = RunContext(now=datetime.fromisoformat(now), full=False)

    return check.run(ctx, db, defaults(check))[1]


def test_holdings_quarters_land_whole_and_fresh():
    healthy = FakeHoldings({"2026-06-30": 406_766, "2026-03-31": 388_936})
    cut_off = FakeHoldings({"2026-06-30": 200_000, "2026-03-31": 388_936})
    stale = FakeHoldings({"2026-03-31": 388_936, "2025-12-31": 387_703})

    assert not run_holdings("freshness", healthy)
    assert not run_holdings("quarter_shrink", healthy)
    assert run_holdings("quarter_shrink", cut_off)
    assert "260 days old" in run_holdings("freshness", stale)[0]["message"]


def test_holding_rows_keep_the_staging_floor():
    db = FakeHoldings(
        {"2026-06-30": 406_766, "2026-03-31": 388_936},
        bad={"value": 3, "report_period": 2},
    )
    found = run_holdings("row_shape", db)

    assert [finding["message"] for finding in found] == [
        "us_institutional_holdings: 3 rows with value empty or under $1 million",
        "us_institutional_holdings: 2 rows with report_period not a quarter end",
    ]

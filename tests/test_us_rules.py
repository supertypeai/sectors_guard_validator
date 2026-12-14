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


def run(name: str, data: dict, ctx: RunContext = TUESDAY_MORNING) -> list[dict]:
    rule = next(
        check
        for check in (*us.PRICE_RULES, *us.COMPANY_RULES)
        if check.name == name
    )

    return list(rule.find(data, ctx, defaults(rule)))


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

from datetime import date

import pytest

from app.core.calendar import TradingCalendar, is_stale

CAL = TradingCalendar({date(2026, 12, 25)})


@pytest.mark.parametrize("today,expected", [
    (date(2026, 11, 29), date(2026, 11, 27)),
    (date(2026, 11, 30), date(2026, 11, 27)),
    (date(2026, 12, 28), date(2026, 12, 24)),
])
def test_previous_trading_day(today, expected):
    assert CAL.previous_trading_day(today) == expected


def test_is_stale_across_holiday_and_lag():
    assert not is_stale(date(2026, 12, 24), date(2026, 12, 28), CAL)
    assert is_stale(date(2026, 11, 24), date(2026, 11, 26), CAL)
    assert not is_stale(date(2026, 11, 24), date(2026, 11, 26), CAL, lag=2)


@pytest.mark.parametrize("market", ["IDX", "SGX"])
def test_holiday_file_covers_this_year(market):
    year = date.today().year
    assert any(d.year == year for d in TradingCalendar.for_market(market).holidays), \
        f"config/market_holidays.json has no {market} holidays for {year}"

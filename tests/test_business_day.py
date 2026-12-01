import pandas as pd
import pytest

from app.validators.idx_financial_validator import IDXFinancialValidator


@pytest.mark.parametrize("today,expected", [
    ("2026-11-29", "2026-11-27"),
    ("2026-11-30", "2026-11-27"),
    ("2026-03-25", "2026-03-17"),
])
def test_prev_business_day_skips_weekends_and_idx_holidays(today, expected):
    assert IDXFinancialValidator._prev_business_day(pd.Timestamp(today)) == pd.Timestamp(expected)

import pandas as pd
import pytest

from app.checks.financial_identities import fcf_identity_violations


def frame(**cols):
    base = {"symbol": ["AAAA.JK"], "date": ["2025-12-31"],
            "free_cash_flow": [70e9], "net_operating_cash_flow": [100e9], "capital_expenditure": [30e9]}
    return pd.DataFrame({**base, **cols})


@pytest.mark.parametrize("capex", [30e9, -30e9])
def test_capex_sign_does_not_matter(capex):
    assert fcf_identity_violations(frame(capital_expenditure=[capex]), banks=set()) == []


def test_violation_reported_unless_bank():
    bad = frame(free_cash_flow=[10e9])
    assert [a["symbol"] for a in fcf_identity_violations(bad, banks=set())] == ["AAAA.JK"]
    assert fcf_identity_violations(bad, banks={"AAAA.JK"}) == []


@pytest.mark.parametrize("col", ["free_cash_flow", "date"])
def test_rows_with_nulls_skipped(col):
    assert fcf_identity_violations(frame(**{col: [None]}), banks=set()) == []

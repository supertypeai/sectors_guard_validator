from datetime import datetime, timezone

import pytest

from app.guard.core import RunContext
from app.guard.rules import financials as fin


def row(period="2024", **kw):
    return {"symbol": "AAAA.JK", "period": period, "currency": None, **{k: None for k in fin.COMBINE}, **kw}


def spec(name):
    specs = {s[0]: s for s in [*fin.core_specs(fin.extreme_change(75.0, 2.0, 2)),
                               ("empty_latest", fin.empty_latest, fin.FAIL, {}),
                               ("balance_missing", fin.balance_missing, fin.FAIL, {})]}
    return specs[name]


def fires(name, rows):
    _, find, _, settings = spec(name)
    return bool(list(find(rows, {"banks": []}, {n: st.default for n, st in settings.items()})))


@pytest.mark.parametrize("name,bad,good", [
    ("fcf_identity", [row(fcf=100e9, ocf=300e9, capex=-150e9)], [row(fcf=150e9, ocf=300e9, capex=-150e9)]),
    ("capex_scale", [row(ocf=500e9, capex=1e6)], [row(ocf=500e9, capex=50e9)]),
    ("negative_revenue", [row(revenue=-1)], [row(revenue=0)]),
    ("negative_debt", [row(debt=-1)], [row(debt=0)]),
    ("scale_jump", [row("2023", revenue=1e9), row("2024", revenue=1e12)],
     [row("2023", revenue=1e9), row("2024", revenue=3e9)]),
    ("empty_latest", [row("2024-03-31", revenue=1), row("2024-06-30")], [row("2024-06-30", revenue=1, assets=1)]),
    ("balance_missing", [row("2024-06-30", revenue=1)], [row("2024-06-30", revenue=1, assets=1)]),
])
def test_fail_rules_fire_on_bad_rows_and_pass_on_good_rows(name, bad, good):
    assert fires(name, bad) and not fires(name, good)


def test_cross_source_scale_compares_raw_sources_and_skips_currency_gaps():
    rule = next(r for r in fin.SOURCE_RULES if r.name == "cross_source_scale")
    s = {n: st.default for n, st in rule.settings.items()}

    def found(yahoo_ocf, sheets_ocf, currency="IDR"):
        data = {"yahoo": [{"symbol": "AAAA.JK", "date": "2024-12-31", "net_operating_cash_flow": yahoo_ocf}],
                "sheets": [{"symbol": "AAAA.JK", "date": "2024-12-31", "currency": currency,
                            "cash_flow_metrics": {"operating_cash_flow": sheets_ocf}}],
                "manual": []}
        return list(rule.find(data, RunContext(datetime(2026, 11, 28, tzinfo=timezone.utc)), s))

    assert found(1e12, 1e9) and not found(1e12, 1.05e12)
    assert not found(1e12, 1e9, "USD") and not found(1.6e13, 1e9)

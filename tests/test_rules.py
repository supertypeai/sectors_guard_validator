import asyncio
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import pytest

from app.guard.core import RunContext
from app.guard.rules import completeness as comp
from app.guard.rules import filings, market, sgx, stock_page, text
from app.guard.rules import financials as fin
from app.validators import sgx_periodic_guard_validator as sgx_periodic
from app.validators.idx_financial_validator import IDXFinancialValidator
from tests.fakes import FakeDB

def found(check, data, ctx=None):
    ctx = ctx or RunContext(datetime(2026, 11, 27, 5, tzinfo=timezone.utc))
    return list(check.find(data, ctx, {n: st.default for n, st in check.settings.items()}))


def rule(rules, name):
    return next(r for r in rules if r.name == name)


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
    ("capex_scale", [row("2023", ocf=500e9, capex=50e9), row(ocf=500e9, capex=50e6)],
     [row("2023", ocf=500e9, capex=40e6), row(ocf=500e9, capex=50e6)]),
    ("negative_revenue", [row(revenue=-1)], [row(revenue=0)]),
    ("negative_debt", [row(debt=-1)], [row(debt=0)]),
    ("scale_jump", [row("2023", revenue=1e9), row("2024", revenue=1e12)],
     [row("2023", revenue=1e9), row("2024", revenue=3e9)]),
    ("empty_latest", [row("2024-03-31", revenue=1), row("2024-06-30")], [row("2024-06-30", revenue=1, assets=1)]),
    ("balance_missing", [row("2024-06-30", revenue=1)], [row("2024-06-30", revenue=1, assets=1)]),
])
def test_fail_rules_fire_on_bad_rows_and_pass_on_good_rows(name, bad, good):
    assert fires(name, bad) and not fires(name, good)


def test_noisy_rules_only_look_at_recent_years_and_skip_companies_they_do_not_fit():
    off = row("2020", assets=100e12, liabilities=50e12, equity=10e12)
    ok = row("2024", assets=60e12, liabilities=50e12, equity=10e12)
    _, find, _, settings = spec("balance_identity")
    s = {n: st.default for n, st in settings.items()}
    assert not list(find([off, ok], {"banks": []}, s))
    assert list(find([off, ok], {"banks": []}, {**s, "years": 10}))
    assert not list(find([{**ok, "assets": 99e12}], {"banks": [{"symbol": "AAAA.JK"}]}, s))
    holding = [row(revenue=1e9, earnings=5e9)]
    assert fires("revenue_above_earnings", holding)
    _, find, _, settings = spec("revenue_above_earnings")
    assert not list(find(holding, {"non_operating": [{"symbol": "AAAA.JK"}]},
                         {n: st.default for n, st in settings.items()}))


@pytest.mark.parametrize("name,r,fire", [
    ("ebt_identity", row(ebt=497e9, earnings=374e9, tax=74e9, minorities=-49e9), False),
    ("ebt_identity", row(ebt=150e9, earnings=100e9, tax=-50e9), False),
    ("ebt_identity", row(ebt=300e9, earnings=100e9, tax=50e9, minorities=10e9), True),
    ("revenue_above_earnings", row(revenue=-5e9, earnings=1e9), False),
    ("revenue_above_earnings", row(revenue=1e9, earnings=5e9), True),
])
def test_ebt_takes_either_sign_and_revenue_above_earnings_leaves_negative_revenue_alone(name, r, fire):
    assert fires(name, [r]) is fire


@pytest.mark.parametrize("name,rows,sub_sector,skipped", [
    ("capex_scale", [row("2023", ocf=500e9, capex=50e9), row(ocf=500e9, capex=50e6)], 19, True),
    ("negative_revenue", [row(revenue=-1)], 21, True),
    ("negative_revenue", [row(revenue=-1)], 22, True),
    ("negative_revenue", [row(revenue=-1)], 20, False),
])
def test_financial_companies_skip_rules_that_do_not_fit_them(name, rows, sub_sector, skipped):
    _, find, _, settings = spec(name)
    data = {"banks": [], "financial": [{"symbol": "AAAA.JK", "sub_sector_id": sub_sector}]}
    assert bool(list(find(rows, data, {n: st.default for n, st in settings.items()}))) is not skipped


def test_cross_source_scale_compares_raw_sources_and_skips_currency_gaps():
    check = rule(fin.SOURCE_RULES, "cross_source_scale")

    def hits(yahoo_ocf, sheets_ocf, currency="IDR"):
        return found(check, {
            "yahoo": [{"symbol": "AAAA.JK", "date": "2024-12-31", "net_operating_cash_flow": yahoo_ocf}],
            "sheets": [{"symbol": "AAAA.JK", "date": "2024-12-31", "currency": currency,
                        "cash_flow_metrics": {"operating_cash_flow": sheets_ocf}}],
            "manual": []})

    assert hits(1e12, 1e9) and not hits(1e12, 1.05e12)
    assert not hits(1e12, 1e9, "USD") and not hits(1.6e13, 1e9)


def test_yahoo_fcf_identity_skips_years_the_site_takes_from_sheets_or_manual_input():
    check = rule(fin.SOURCE_RULES, "yahoo:fcf_identity")
    yahoo = [{"symbol": "AAAA.JK", "date": f"{y}-12-31", "free_cash_flow": 100e9,
              "net_operating_cash_flow": 300e9, "capital_expenditure": -150e9} for y in (2023, 2024, 2025)]
    sheets = [{"symbol": "AAAA.JK", "date": "2024-12-31", "currency": "IDR",
               "cash_flow_metrics": {"free_cash_flow": 150e9}}]
    manual = [{"symbol": "AAAA.JK", "financial_year": 2025, "cash_flow_metrics": {"free_cash_flow": 150e9}}]
    hits = found(check, {"yahoo": yahoo, "sheets": sheets, "manual": manual, "banks": []})
    assert [h["period"] for h in hits] == ["2023"]


def test_idx_extreme_move_flags_a_one_day_jump_beyond_the_price_limit_and_names_the_split():
    check = rule(market.IDX_RULES, "extreme_move")
    closes = [("2026-11-20", 12800), ("2026-11-21", 12900), ("2026-11-24", 615), ("2026-11-25", 640)]
    rows = [{"symbol": "RDTX.JK", "date": d, "close": c} for d, c in closes]
    split = [{"symbol": "RDTX.JK", "date": "2026-11-24"}]
    hits = found(check, {"prices": rows, "splits": split})
    assert [h["date"] for h in hits] == ["2026-11-24"] and "may be unadjusted" in hits[0]["message"]
    daily_limit = [{"symbol": "A.JK", "date": d, "close": c} for d, c in (("2026-11-20", 100), ("2026-11-21", 135))]
    assert not found(check, {"prices": daily_limit, "splits": []})


def prices(sym, start, end, skip=()):
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    return [{"symbol": sym, "date": d.isoformat(), "close": 1.0, "volume": 1} for d in days
            if d.weekday() < 5 and d not in skip]


def test_price_gap_fires_on_a_hole_unless_a_recent_suspension_covers_it():
    hole = {date(2026, 10, 1) + timedelta(days=i) for i in range(11)}
    data = {"prices": prices("AAAA.JK", date(2026, 9, 1), date(2026, 10, 30), hole), "universe": [],
            "suspensions": []}
    check = rule(market.IDX_RULES, "price_gap")
    assert found(check, data)
    assert not found(check, {**data, "suspensions": [{"symbol": "AAAA.JK", "suspension_date": "2026-09-30"}]})
    assert found(check, {**data, "suspensions": [{"symbol": "AAAA.JK", "suspension_date": "2026-09-02"}]})
    assert not found(check, {**data, "prices": prices("AAAA.JK", date(2026, 9, 1), date(2026, 10, 30))})


def test_sgx_trailing_gap_skips_inactive_or_suspended_listings():
    data = {"prices": prices("A.SI", date(2026, 9, 1), date(2026, 10, 1)) + prices("B.SI", date(2026, 9, 1),
                                                                                    date(2026, 10, 30)), "listing": []}
    check = rule(market.SGX_RULES, "price_gap")
    assert [h["symbol"] for h in found(check, data)] == ["A.SI"]
    off = [{"symbol": "A.SI", "is_active": True, "is_suspended": True}]
    assert not found(check, {**data, "listing": off})


def test_sgx_price_gap_skips_inactive_listings_entirely():
    hole = {date(2026, 10, 1) + timedelta(days=i) for i in range(11)}
    data = {"prices": prices("A.SI", date(2026, 9, 1), date(2026, 10, 30), hole), "listing": []}
    check = rule(market.SGX_RULES, "price_gap")
    assert found(check, data)
    assert not found(check, {**data, "listing": [{"symbol": "A.SI", "is_active": False, "is_suspended": False}]})


@pytest.mark.parametrize("ratio_value,fire", [(0.3, False), (2.4, False), (0.2, True), (2.6, True)])
def test_ldr_band_allows_wholesale_funded_banks(ratio_value, fire):
    _, find, _, settings = next(r for r in fin.RATIOS if r[0] == "ldr")
    r = row(gross_loan=ratio_value * 100e9, deposit=100e9)
    hits = list(find([r], {"banks": [{"symbol": "AAAA.JK"}]}, {n: st.default for n, st in settings.items()}))
    assert bool(hits) is fire


def test_idx_trading_rules_skip_delisted_companies():
    data = {"prices": prices("A.JK", date(2026, 9, 1), date(2026, 10, 1)) + prices("B.JK", date(2026, 9, 1),
                                                                                    date(2026, 10, 30)),
            "universe": [], "suspensions": [], "profiles": []}
    data["prices"] = [{**r, "volume": 0} if r["symbol"] == "A.JK" else r for r in data["prices"]]
    for name in ("price_gap", "untraded_not_suspended"):
        check = rule(market.IDX_RULES, name)
        assert [h["symbol"] for h in found(check, data)] == ["A.JK"]
        assert not found(check, {**data, "profiles": [{"symbol": "A.JK", "delisting_date": "2026-10-02"}]})


def test_close_positive_groups_by_symbol():
    rows = [{"symbol": "X.SI", "date": d, "close": -1} for d in ("2026-01-02", "2026-01-05")]
    assert [h["symbol"] for h in found(market.SGX_RULES[0], {"prices": rows})] == ["X.SI"]


def test_prior_year_yield_null_waits_for_grace_and_ignores_current_year():
    check = rule(comp.DIVIDEND_RULES, "prior_year_yield_null")
    rows = [{"symbol": "A.JK", "date": "2025-06-01", "yield": None}, {"symbol": "B.JK", "date": "2026-02-01",
                                                                       "yield": None}]
    at = lambda d: RunContext(datetime(d.year, d.month, d.day, 5, tzinfo=timezone.utc))
    assert [h["symbol"] for h in found(check, {"dividends": rows}, at(date(2027, 1, 15)))] == ["B.JK"]
    assert [h["symbol"] for h in found(check, {"dividends": rows}, at(date(2026, 1, 15)))] == ["A.JK"]
    assert not found(check, {"dividends": rows}, at(date(2026, 1, 5)))


def test_monthly_load_due_and_shrink_ignore_periods_after_the_expected_one():
    due, shrink = comp.LOAD_RULES[:2]
    rows = lambda month, n: [{"symbol": f"S{i}", "date": f"2026-{month:02d}-28"} for i in range(n)]
    assert found(due, {"rows": rows(9, 10)}) and not found(due, {"rows": rows(9, 10) + rows(10, 10)})
    assert found(shrink, {"rows": rows(9, 10) + rows(10, 5)})
    assert not found(shrink, {"rows": rows(9, 10) + rows(10, 10) + rows(11, 1)})


def test_position_vocab_flags_non_standard_titles():
    check = rule(text.RULES, "position_vocab")
    ok = {"symbol": "A.JK", "directors": [{"position": "Director"}], "commissioners": []}
    assert not found(check, {"profiles": [ok]})
    assert found(check, {"profiles": [{**ok, "directors": [{"position": "Direktur"}]}]})


def test_filing_price_uses_wib_day_and_flags_off_range_and_missing_rows():
    check = filings.RULES[0]
    px = [{"symbol": "A.JK", "date": "2026-11-20", "low": 95, "high": 105, "close": 100}]
    f = lambda price, ts="2026-11-19T20:00:00+00:00": {"filings": [{"id": 1, "symbol": ["A.JK"], "timestamp": ts,
                                                                     "price": price}], "prices": px}
    assert not found(check, f(100))
    assert found(check, f(24e9))
    assert found(check, f(100, "2026-11-19T10:00:00+00:00"))
    assert not found(check, f(100, "2026-11-21T10:00:00+00:00"))
    assert not found(check, f(100, "2026-11-24T10:00:00+00:00"))
    px[0].update(close=None, low=None, high=None)
    assert not found(check, f(100))


def test_filing_price_checks_each_trade_on_its_own_day_unless_both_sides_filed_it():
    check = filings.RULES[0]
    px = [{"symbol": "A.JK", "date": d, "low": lo, "high": lo + 10, "close": lo + 5}
          for d, lo in (("2026-11-18", 95), ("2026-11-20", 250))]

    def filing(fid, price, day="2026-11-18"):
        return {"id": fid, "symbol": "A.JK", "timestamp": "2026-11-20T03:00:00+00:00", "price": price,
                "price_transaction": [{"date": day, "price": price}]}

    assert not found(check, {"filings": [filing(1, 100)], "prices": px})
    assert [h["id"] for h in found(check, {"filings": [filing(1, 400), filing(2, 30)], "prices": px})] == [1, 2]
    assert not found(check, {"filings": [filing(1, 400), filing(2, 400)], "prices": px})


def test_filing_price_adjusts_trades_before_an_applied_split():
    check = filings.RULES[0]
    px = [{"symbol": "A.JK", "date": "2026-11-18", "low": 48, "high": 52, "close": 50}]
    data = lambda applied: {"prices": px, "filings": [{"id": 1, "symbol": "A.JK", "timestamp": "2026-11-18T03:00:00",
                                                       "price": 200}],
                            "splits": [{"symbol": "A.JK", "date": "2026-11-19", "split_ratio": 4, "applied_on": applied},
                                       {"symbol": "A.JK", "date": "2026-11-18", "split_ratio": 2, "applied_on": applied}]}
    assert found(check, data(None))
    assert found(check, {**data("2026-11-19"), "splits": data("2026-11-19")["splits"][1:]})
    assert not found(check, data("2026-11-19"))


@pytest.mark.parametrize("latest,missing", [("2026-11-27", False), ("2026-11-26", True)])
def test_sector_reports_on_monday_look_for_friday(monkeypatch, latest, missing):
    import app.validators.idx_financial_validator as mod

    class Monday(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 11, 30, 9, tzinfo=tz)

    monkeypatch.setattr(mod, "datetime", Monday)
    v = IDXFinancialValidator()
    monkeypatch.setattr(v, "_load_idxic_reference", lambda: {"sectors": {"energy"}, "sub_sectors": {"coal"}})
    data = pd.DataFrame([{"sector": "Energy", "sub_sector": "Coal",
                          "mcap_summary": {"monthly_performance": {latest: 1.0}}}])
    anomalies = asyncio.run(v._validate_sector_reports(data))["anomalies"]
    assert any(a["type"] == "missing_recent_data" for a in anomalies) is missing


REPORT = {"symbol": "A.JK", "latest_close_date": "2026-11-26", "last_close_price": 1000, "dividend_ttm": 50,
          "yield_ttm": 0.05, "historical_valuation": [{"year": 2025, "enterprise_to_ebitda": 5, "pe_peer_avg": 10,
                                                       "pb_peer_avg": 1}]}


@pytest.mark.parametrize("name,data,bad", [
    ("quarterly_behind", {"metrics": [{"symbol": "A.JK", "financials_latest_date": "2026-06-30"}],
                          "quarters": [{"symbol": "A.JK", "date": "2026-06-30"}]},
     {"quarters": [{"symbol": "A.JK", "date": "2026-09-30"}]}),
    ("report_close_behind", {"report": [REPORT], "daily": [{"symbol": "A.JK", "date": "2026-11-26"}]},
     {"daily": [{"symbol": "A.JK", "date": "2026-11-27"}]}),
    ("ev_ebitda_zero", {"report": [REPORT]},
     {"report": [{**REPORT, "historical_valuation": [{"year": 2025, "enterprise_to_ebitda": 0}]}]}),
    ("non_finite", {"report": [REPORT], "metrics": [{"symbol": "A.JK", "der_mrq": 1.0}]},
     {"metrics": [{"symbol": "A.JK", "der_mrq": float("inf")}, {"symbol": "B.JK", "dar_mrq": "NaN"}]}),
    ("dividend_ttm_sum", {"report": [REPORT], "dividends": [{"symbol": "A.JK", "date": "2026-05-01", "dividend": 50}]},
     {"dividends": [{"symbol": "A.JK", "date": "2025-05-01", "dividend": 50}]}),
    ("yield_ttm_basis", {"report": [REPORT]}, {"report": [{**REPORT, "yield_ttm": 0.5}]}),
    ("report_market_cap_missing", {"report": [{**REPORT, "market_cap": 5e12}], "caps": [
        {"symbol": "A.JK", "date": "2026-11-26", "market_cap": 5e12},
        {"symbol": "A.JK", "date": "2026-11-27", "market_cap": None}]},
     {"report": [{**REPORT, "market_cap": None}]}),
    ("negative_peer_median", {"report": [REPORT]},
     {"report": [{**REPORT, "historical_valuation": [{"year": 2025, "pe_peer_avg": -3}]}]}),
])
def test_stock_page_fail_rules(name, data, bad):
    check = rule(stock_page.RULES, name)
    assert not found(check, data) and found(check, {**data, **bad})


SGX_REPORT = {"symbol": "A.SI", "close": {"2026-11-25": 1.0, "2026-11-26": 1.0}, "beta": 0.8,
              "beta_as_of": "2026-11-26", "dividend_ttm": 0.1, "pe": 12.0}


@pytest.mark.parametrize("rules,name,data,bad", [
    (sgx.REPORT_RULES, "beta_source", {"report": [SGX_REPORT], "beta": [{"symbol": "A.SI", "beta_adj": 0.8}]},
     {"beta": [{"symbol": "A.SI", "beta_adj": None}]}),
    (sgx.REPORT_RULES, "beta_stale", {"report": [SGX_REPORT]}, {"report": [{**SGX_REPORT, "beta_as_of": "2026-11-24"}]}),
    (sgx.REPORT_RULES, "non_finite", {"report": [SGX_REPORT]}, {"report": [{**SGX_REPORT, "pe": "NaN"}]}),
    (sgx.DIVIDEND_RULES, "dividend_ttm_sum", {"report": [SGX_REPORT], "dividends": [
        {"symbol": "A.SI", "date": "2026-05-01", "dividend": 0.1}, {"symbol": "A.SI", "date": "2026-11-27", "dividend": 1}]},
     {"dividends": [{"symbol": "A.SI", "date": "2026-05-01", "dividend": 0.1},
                    {"symbol": "A.SI", "date": "2026-08-01", "dividend": 0.1}]}),
    (sgx.LOAD_RULES, "age:index_daily_data:STI", {"rows": [{"date": "2026-11-25"}]}, {"rows": [{"date": "2026-11-20"}]}),
    (sgx.LOAD_RULES, "age:sgx_news", {"rows": [{"timestamp": "2026-11-26T10:00:00"}]}, {"rows": []}),
])
def test_sgx_fail_rules(rules, name, data, bad):
    check = rule(rules, name)
    assert not found(check, data) and found(check, {**data, **bad})


def test_large_missing_ranks_on_the_latest_filled_market_cap():
    check = rule(comp.LOAD_RULES, "idx_institution_transactions:large_missing")
    caps = [{"symbol": "BBCA.JK", "date": "2026-11-25", "market_cap": 7e14},
            {"symbol": "BBCA.JK", "date": "2026-11-26", "market_cap": None},
            *({"symbol": f"S{i}.JK", "date": "2026-11-26", "market_cap": 1e9 + i} for i in range(60))]
    hits = found(check, {"rows": [{"symbol": "S0.JK", "date": "2026-10-31"}], "caps": caps})
    assert "BBCA.JK" in [h["symbol"] for h in hits]


def anomalies(method, rows):
    out = asyncio.run(getattr(IDXFinancialValidator(), method)(pd.DataFrame(rows)))
    return [(a["type"], a.get("id")) for a in out["anomalies"]]


def test_sgx_filings_missing_price_needs_a_stated_consideration_and_is_fine_for_others_and_no_price_tags():
    rows = [{"id": i, "source": f"s{i}", "holder_name": "h", "timestamp": "2026-11-01", "interest_breakdown": None,
             "price_per_share": [], "transaction_type": t, "tags": tags, "transaction_value": value}
            for i, (t, tags, value) in enumerate([("others", [], None), (None, ["management-fees"], None),
                                                  ("buy", [], 125000.0), (None, ["married-deal"], None),
                                                  ("sell", [], None)])]
    assert anomalies("_validate_sgx_filings", rows) == [("missing_price_per_share", 2),
                                                        ("missing_price_per_share_invalid_tag", 3)]


def test_high_low_windows_skip_their_first_day_and_all_time():
    today = pd.Timestamp("2026-12-03")
    daily = pd.DataFrame({"date": pd.to_datetime(["2026-09-04", "2026-09-07", "2026-12-02"]),
                          "close": [3940.0, 3930.0, 3000.0]})
    values = {"90d_high": 3930.0, "90d_low": 3000.0, "all_time_high": 1.0}
    assert IDXFinancialValidator._window_issues(values, daily, today, 1e-6) == []
    assert IDXFinancialValidator._window_issues({**values, "90d_high": 3900.0}, daily, today, 1e-6) == [
        "90d_high 3900.0 < daily max 90d 3930.0"]


def test_sgx_h2_vs_h1_skips_seasonal_halves_that_add_up_to_the_annual():
    h1 = {"symbol": "A.SI", "date": "2026-06-30", "period": "H1", "income_statement": {"total_revenue": 100.0}}
    h2 = {"symbol": "A.SI", "date": "2026-12-31", "period": "H2", "income_statement": {"total_revenue": 300.0}}
    assert sgx_periodic.find_half_year_ratio_outliers([(h1, h2)])
    assert not sgx_periodic.find_half_year_ratio_outliers([(h1, h2)], {("A.SI", "2026-12-31"): {"total_revenue": 400.0}})
    assert sgx_periodic.find_half_year_ratio_outliers([(h1, h2)], {("A.SI", "2026-12-31"): {"total_revenue": 900.0}})


def half(period, end, revenue=100.0, net_income=10.0, symbol="A.SI"):
    return {"symbol": symbol, "date": end, "period": period,
            "income_statement": {"total_revenue": revenue, "net_income": net_income}}


def test_sgx_h2_vs_h1_skips_an_h1_the_company_listed_during():
    pair = (half("H1", "2025-09-30", 64.0), half("H2", "2026-03-31", 149.0))
    assert not sgx_periodic.find_half_year_ratio_outliers([pair], listed={"A.SI": "2025-07-14"})
    assert sgx_periodic.find_half_year_ratio_outliers([pair], listed={"A.SI": "2025-04-01"})
    assert sgx_periodic.find_half_year_ratio_outliers([pair], listed={"A.SI": "2025-10-15"})


def test_sgx_annual_mismatch_tolerance_owners_share_and_financial_services():
    pair = (half("H1", "2026-06-30", 100.0, 50.0), half("H2", "2026-12-31", 100.0, 50.0))
    annual = {("A.SI", "2026-12-31"): {"total_revenue": 185.0, "net_income_after_taxes": 130.0, "net_income": 101.0}}

    def mismatches(field, skip=frozenset()):
        return sgx_periodic.find_annual_mismatches([pair], annual, field, sgx_periodic.ANNUAL_FIELDS[field], skip)

    assert not mismatches("total_revenue")
    assert not mismatches("net_income")
    annual[("A.SI", "2026-12-31")].update(total_revenue=150.0, net_income=None)
    assert mismatches("total_revenue")
    assert "annual table 130, 23% off" in mismatches("net_income")[0]["message"]
    assert not mismatches("total_revenue", {"A.SI"})


def test_sgx_half_not_stored_skips_halves_ending_before_listing():
    rows = {"A.SI": [half("H2", "2025-12-31"), half("H2", "2026-12-31")]}
    missing = [p["date"] for p in sgx_periodic.find_missing_halves(rows)]
    assert missing == ["2025-06-30", "2026-06-30"]
    assert [p["date"] for p in sgx_periodic.find_missing_halves(rows, {"A.SI": "2025-09-25"})] == ["2026-06-30"]
    assert [p["date"] for p in sgx_periodic.find_missing_halves(rows, {"B.SI": "2025-09-25"})] == missing


def test_sgx_half_not_stored_skips_halves_before_history_start():
    rows = {"A.SI": [half("H2", "2023-06-30"), half("H2", "2024-06-30")]}
    assert [p["date"] for p in sgx_periodic.find_missing_halves(rows)] == ["2023-12-31"]


def test_sgx_periodic_annual_mismatch_alone_is_a_warning(monkeypatch):
    rows = [{**half("H1", "2026-06-30"), "financial_year": 2026, "source_url": "u",
             "balance_sheet": {"total_asset": 1.0, "total_equity": 1.0}, "cash_flow": {"net_cash_flow": 0.0}},
            {**half("H2", "2026-12-31"), "financial_year": 2026, "source_url": "u",
             "balance_sheet": {"total_asset": 1.0, "total_equity": 1.0}, "cash_flow": {"net_cash_flow": 0.0}}]
    db = FakeDB(rows={"sgx_periodic_financial": rows, "sgx_company_report": [{"symbol": "A.SI"}],
                      "sgx_companies": [{"symbol": "A.SI", "sector": "Industrials", "public_date": "2000-01-03"}],
                      "sgx_financials_annual": [{"symbol": "A.SI", "date": "2026-12-31",
                                                 "income_stmt_metrics": {"total_revenue": 300.0}}]})
    monkeypatch.setattr(sgx_periodic, "get_supabase_client", lambda: db)
    out = asyncio.run(sgx_periodic.SgxPeriodicGuardValidator().validate())
    assert [(a["type"], a["severity"]) for a in out["anomalies"]] == [("annual_mismatch", "warning")]
    assert out["status"] == "warning"
    db.rows["sgx_company_report"].append({"symbol": "B.SI"})
    out = asyncio.run(sgx_periodic.SgxPeriodicGuardValidator().validate())
    assert out["status"] == "flagged"


def test_sgx_official_missing_skips_inactive_symbols():
    check = rule(sgx.DIVIDEND_RULES, "official_missing")
    yahoo = {"symbol": "A.SI", "is_active": True,
             "historical_dividends": {"2026": {"breakdown": [{"date": "2026-08-01", "total": 0.1}]}}}
    assert found(check, {"yahoo": [yahoo], "dividends": []})
    assert not found(check, {"yahoo": [{**yahoo, "is_active": False}], "dividends": []})


def test_high_low_windows_ignore_no_trade_days():
    today = pd.Timestamp("2026-12-03")
    daily = pd.DataFrame({"date": pd.to_datetime(["2026-10-28", "2026-11-02", "2026-12-02"]),
                          "close": [0.0, 5312.0, 5312.0], "volume": [0, 0, 100]})
    values = {"90d_high": 5312.0, "90d_low": 5312.0}
    assert IDXFinancialValidator._window_issues(values, daily, today, 1e-6) == []
    assert IDXFinancialValidator._window_issues(values, daily.assign(volume=0), today, 1e-6) == []


def test_news_allows_one_subsector_per_ticker():
    rows = [{"id": 1, "tickers": ["A.JK", "B.JK"], "sub_sector": ["banks", "coal"]},
            {"id": 2, "tickers": [], "sub_sector": ["banks"]},
            {"id": 3, "tickers": ["A.JK"], "sub_sector": ["banks", "coal"]},
            {"id": 4, "tickers": None, "sub_sector": ["banks", "coal"]}]
    assert anomalies("_validate_news", rows) == [("invalid_subsector_length", 3), ("invalid_subsector_length", 4)]

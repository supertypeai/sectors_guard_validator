import pandas as pd
import pytest

from app.validators.idx_financial_validator import FetchError, IDXFinancialValidator
from tests.fakes import FakeDB


@pytest.fixture
def run(monkeypatch):
    v = IDXFinancialValidator()
    stored = []

    async def fake_persist(results, all_anomalies=None):
        stored.append(dict(results))

    monkeypatch.setattr(v, "_persist", fake_persist)
    monkeypatch.setattr(v, "supabase", FakeDB())
    monkeypatch.setattr(v, "_create_validation_json_file", lambda r: None)

    async def go(table, df=None, exc=None):
        async def fetch(*a, **k):
            if exc:
                raise exc
            return df, None, None
        monkeypatch.setattr(v, "_fetch_table_data_with_filter", fetch)
        return await v.validate_table(table), stored

    return go


@pytest.mark.asyncio
@pytest.mark.parametrize("kwargs,anomaly_type", [
    ({"df": pd.DataFrame()}, "no_data"),
    ({"exc": FetchError("boom")}, "validation_error"),
])
async def test_no_data_and_fetch_errors_are_stored_as_errors(run, kwargs, anomaly_type):
    result, stored = await run("idx_filings", **kwargs)
    assert result["status"] == "error"
    assert stored[-1]["status"] == "error"
    assert stored[-1]["anomalies"][0]["type"] == anomaly_type


@pytest.mark.asyncio
async def test_zero_rows_allowed_for_sparse_tables(run):
    result, _ = await run("idx_upcoming_dividend", df=pd.DataFrame())
    assert result["status"] == "success"


def _filing(i, kind, price=None, amount=None, tags=()):
    return {"id": i, "symbol": "A.SI", "timestamp": "2026-11-01", "source": f"s{i}", "holder_name": f"h{i}",
            "interest_breakdown": {}, "transaction_type": kind, "tags": list(tags),
            "price_per_share": [{"price": price, "amount": amount}] if price or amount else []}


@pytest.mark.asyncio
async def test_sgx_filings_need_a_price_only_when_units_changed_hands_for_consideration():
    rows = [_filing(1, "buy", amount=100), _filing(2, "others"), _filing(3, "others", amount=50, tags=["award"]),
            _filing(4, "others", amount=50, tags=["management-fees"]), _filing(5, "sell", price=1.0, amount=10),
            _filing(6, "others", amount=50)]
    out = (await IDXFinancialValidator()._validate_sgx_filings(pd.DataFrame(rows)))["anomalies"]
    assert sorted((a["type"], a["id"]) for a in out) == [
        ("missing_price_per_share", 1), ("missing_price_per_share_invalid_tag", 4),
        ("missing_price_per_share_invalid_tag", 6)]


@pytest.mark.asyncio
async def test_news_has_no_more_subsectors_than_tickers():
    rows = [{"id": 1, "sub_sector": ["a", "b", "c"], "tickers": ["A.JK", "B.JK", "C.JK"]},
            {"id": 2, "sub_sector": ["a", "b"], "tickers": ["A.JK"]},
            {"id": 3, "sub_sector": ["a"], "tickers": []},
            {"id": 4, "sub_sector": ["a", "b"], "tickers": None}]
    out = (await IDXFinancialValidator()._validate_news(pd.DataFrame(rows)))["anomalies"]
    assert sorted(a["id"] for a in out if a["type"] == "invalid_subsector_length") == [2, 4]

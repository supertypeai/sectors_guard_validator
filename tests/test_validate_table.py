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

    async def go(table, df=None, exc=None, dates=(None, None)):
        async def fetch(*a, **k):
            if exc:
                raise exc
            return df, *dates
        monkeypatch.setattr(v, "_fetch_table_data_with_filter", fetch)
        return await v.validate_table(table), stored

    go.validator = v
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
@pytest.mark.parametrize("table,dates,full", [
    ("idx_news", (None, None), True),
    ("idx_news", ("2026-11-01", None), False),
    ("sgx_company_report", (None, None), False),
])
async def test_only_whole_table_reads_count_as_full_scans(run, monkeypatch, table, dates, full):
    monkeypatch.setitem(run.validator.idx_tables, table, run.validator._validate_news)
    _, stored = await run(table, df=pd.DataFrame([{"id": 1, "tickers": [], "sub_sector": ["banks"]}]), dates=dates)
    assert stored[-1]["full_scan"] is full


@pytest.mark.asyncio
async def test_zero_rows_allowed_for_sparse_tables(run):
    result, _ = await run("idx_upcoming_dividend", df=pd.DataFrame())
    assert result["status"] == "success"

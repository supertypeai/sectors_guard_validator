from __future__ import annotations

import time
from typing import Callable

REQUEST = 10_000
MIN_SERVER_CAP = 1_000

ORDER_KEYS = {
    "idx_combine_financials_annual": ("symbol", "date"),
    "idx_combine_financials_quarterly": ("symbol", "date"),
    "idx_financial_sheets_annual": ("symbol", "date"),
    "idx_financial_sheets_quarterly": ("symbol", "date"),
    "idx_daily_data": ("symbol", "date"),
    "index_daily_data": ("date", "index_code"),
    "idx_dividend": ("symbol", "date"),
    "idx_upcoming_dividend": ("symbol", "payment_date"),
    "idx_all_time_price": ("symbol", "type"),
    "idx_filings": ("id",),
    "idx_stock_split": ("symbol", "date"),
    "idx_agm": ("symbol", "recording_date"),
    "idx_news": ("id",),
    "sgx_company_report": ("symbol",),
    "sgx_manual_input": ("symbol", "financial_year"),
    "idx_company_profile": ("symbol",),
    "sgx_filings": ("id",),
    "sgx_companies": ("symbol",),
    "idx_broker_summary_daily": ("symbol", "date", "broker_code"),
    "sgx_agm": ("symbol", "agm_date", "meeting_type"),
    "sgx_reit_property": ("symbol", "financial_year", "property_name"),
    "sgx_reit_top_tenant": ("symbol", "financial_year", "rank"),
    "sgx_reit_performance": ("symbol", "financial_year"),
    "sgx_reit_property_transaction": ("symbol", "financial_year", "transaction_type", "property_name"),
    "sgx_periodic_financial": ("symbol", "date"),
    "idx_company_report": ("symbol",),
    "idx_calc_metrics_quarterly": ("symbol",),
    "peers_data": ("symbol",),
    "idx_financials_annual": ("symbol", "date"),
    "idx_manual_input": ("symbol", "financial_year"),
    "idx_suspension": ("symbol", "suspension_date"),
    "idx_one_percent_ownership": ("symbol", "date", "investor_name"),
    "idx_shareholders_composition": ("symbol", "date"),
    "idx_institution_transactions": ("symbol", "date"),
    "sgx_daily_data": ("symbol", "date"),
    "sgx_stock_split": ("symbol", "date"),
    "sgx_beta": ("symbol",),
    "sgx_dividend": ("symbol", "date"),
    "sgx_upcoming_dividend": ("reference",),
    "sgx_short_sell": ("name", "date"),
    "sgx_news": ("id",),
    "sgx_financials_annual": ("symbol", "financial_year"),
    "sgx_institutional_flow": ("symbol", "date", "investor_type"),
    "idx_company_customer": ("supplier_ticker", "financial_year", "client_name"),
    "sgx_analyst_report": ("symbol", "date", "contributor", "title"),
    "idx_e020": ("symbol", "financial_year"),
    "idx_cost_of_revenue": ("id",),
    "sgx_reit_trade_mix": ("symbol", "financial_year", "category", "pct_basis", "basis_segment"),
    "us_companies": ("symbol",),
    "us_daily_data": ("symbol", "date"),
    "us_financials_annual": ("symbol", "period_end"),
    "us_financials_quarterly": ("symbol", "period_end"),
    "us_metrics_annual": ("symbol", "period_end"),
    "us_metrics_quarterly": ("symbol", "period_end"),
    "us_metrics_daily": ("symbol",),
    "us_segments_annual": ("symbol", "period_end"),
    "us_segments_quarterly": ("symbol", "period_end"),
    "us_debt_maturities_annual": ("symbol", "period_end"),
    "us_debt_maturities_quarterly": ("symbol", "period_end"),
    "us_buybacks_annual": ("symbol", "period_end"),
    "us_buybacks_quarterly": ("symbol", "period_end"),
    "us_institutional_holdings": ("symbol", "report_period", "holder_cik"),
    "us_substantial_filings": ("symbol", "accession_number"),
    "us_politician_trades": ("doc_id", "row_index"),
    "us_macro_series_catalog": ("series_id",),
    "us_macro_series": ("series_id", "date"),
}


def or_filter(q, expr: str):
    if hasattr(q, "or_"):
        return q.or_(expr)
    q.params = q.params.add("or", f"({expr})")
    return q


def _page(get: Callable[[], list | None], attempts: int = 3) -> list[dict]:
    for i in range(attempts):
        try:
            return get() or []
        except Exception:
            if i == attempts - 1:
                raise
            time.sleep(0.5 * (i + 1))
    return []


def fetch_all(build: Callable[[], object], order: tuple = ()) -> list[dict]:
    if not order:
        return build().execute().data or []
    rows: list[dict] = []
    while True:
        part = _page(lambda: build().order(",".join(order)).range(len(rows), len(rows) + REQUEST).execute().data)
        rows.extend(part)
        if len(part) < MIN_SERVER_CAP:
            return rows


def fetch_table(build: Callable[[], object], table: str) -> list[dict]:
    return fetch_all(build, ORDER_KEYS.get(table, ()))

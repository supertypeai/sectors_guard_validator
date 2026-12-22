from __future__ import annotations

from dataclasses import dataclass

GITHUB, VIEW, FUNCTION, MANUAL = "GitHub Actions", "DB view", "DB function", "manual"
CRON_JOB, DAGU, API, ON_DEMAND = "cron-job.org", "Dagu", "API on Fly", "no schedule found"
BACKEND = "supabase-backend"


@dataclass(frozen=True)
class Writer:
    repo: str
    workflows: tuple = ()
    runs_on: str = GITHUB

    @property
    def blind(self) -> bool:
        return self.runs_on in (CRON_JOB, DAGU, API, ON_DEMAND)

    @property
    def label(self) -> str:
        if self.runs_on == MANUAL:
            return "manual input"
        where = f"{self.repo}/{', '.join(self.workflows)}" if self.workflows else self.repo
        return where if self.runs_on == GITHUB else f"{where} ({self.runs_on})"

    def to_json(self) -> dict:
        return {"repo": self.repo or None, "workflows": list(self.workflows), "runs_on": self.runs_on,
                "label": self.label}


def gh(repo: str, *workflows: str) -> Writer:
    return Writer(repo, workflows)


VIEWED = Writer(BACKEND, runs_on=VIEW)
SG_UPDATER, SGX_SCRAPER, YF = "sectors_sg_my_data_updater", "sgx_buyback_pipeline", "sectors_yf_data_updater"
REITS = Writer("singapore_reits_pipeline", runs_on=ON_DEMAND)
NEWS_API = Writer("sectors_news_endpoint", runs_on=API)
US_PIPELINE = "sectors_us_pipeline"

WRITERS: dict[str, tuple[Writer, ...]] = {
    "idx_daily_data": (Writer("sectors_idx_daily_data", ("daily_data_scraper.yml",), CRON_JOB),),
    "index_daily_data": (gh("sectors_indices_company_list", "main.yml"),),
    "idx_all_time_price": (gh("sectors_idx_high_low_price", "main.yml", "main_batch3.yml"),),
    "idx_stock_split": (gh("sectors_stock_split_checker", "main.yml"),),
    "idx_filings": (gh("sectors_idx_filing_pipeline", "idx_filings_v2.yaml"), NEWS_API),
    "idx_news": (Writer("sectors_news", ("idx-news-pipeline.yaml",), DAGU), NEWS_API),
    "sgx_news": (Writer("sectors_news", ("sgx-news-pipeline.yaml",), DAGU),
                 gh(SGX_SCRAPER, "sgx_filings_scraper.yaml")),
    "idx_agm": (gh("sectors_corporate_actions", "daily_agm_pipeline.yaml"), gh("summarize-agm-result", "ci.yml")),
    "idx_dividend": (gh("sectors_dividend_checker", "main.yml"),),
    "idx_upcoming_dividend": (gh("sectors_dividend_checker", "scrape_upcoming_dividend.yml"),),
    "idx_financials_annual": (gh(YF, "idx_financials_annual.yaml"),),
    "idx_financials_quarterly": (gh(YF, "idx_financials_quarterly.yaml"),),
    "idx_financial_sheets_annual": (gh("idx_sheets_financial_data_extraction",
                                       *(f"batch_{i}.yaml" for i in range(1, 5))),),
    "idx_institution_transactions": (gh("sectors_ms_transactions_updater", "actions.yml"),),
    "idx_company_profile": (gh("sectors_idx_profile_updater", "actions.yaml"),
                            gh("sectors_indices_company_list", "monthly_update_indices.yaml"),
                            gh("sectors_get_closed_ipo", "actions.yaml")),
    "idx_suspension": (gh("sectors_idx_suspension", "idx_suspension_ci.yaml"),),
    "idx_shareholders_composition": (gh("sectors_idx_shareholders_composition", "main.yml"),),
    "idx_one_percent_ownership": (gh("sectors_ksei_ownership", "upsert-one-percent-ownership.yml"),),
    "idx_broker_summary_daily": (Writer("broksum", ("morning-backfill.yml",), CRON_JOB),),
    "sgx_daily_data": (gh(SG_UPDATER, "sgx_daily_data.yaml"),),
    "sgx_companies": (gh(SG_UPDATER, "daily_updater.yaml", "monthly_updater.yaml"),),
    "sgx_dividend": (gh(SG_UPDATER, "sgx_corporate_actions.yml"),),
    "sgx_stock_split": (gh(SG_UPDATER, "sgx_corporate_actions.yml"),),
    "sgx_financials_annual": (gh(SG_UPDATER, "sgx_financials_annual.yml"),),
    "sgx_periodic_financial": (gh(SG_UPDATER, "sgx_periodic_financial_weekly.yml"),),
    "sgx_institutional_flow": (gh(SG_UPDATER, "sgx_institutional_flow_weekly.yml"),),
    "sgx_filings": (gh(SGX_SCRAPER, "sgx_filings_scraper.yaml"),),
    "sgx_agm": (gh(SGX_SCRAPER, "sgx_agm_scraper.yaml"),),
    "sgx_upcoming_dividend": (gh(SGX_SCRAPER, "sgx_upcoming_dividend_scraper.yaml"),),
    "sgx_reit_property_transaction": (gh(SGX_SCRAPER, "sgx_reit_transaction_scraper.yaml"), REITS),
    "sgx_short_sell": (Writer("sectors_sgx_short_sell", ("daily-update.yaml",), DAGU),),
    **{t: (REITS,) for t in ("sgx_reit_performance", "sgx_reit_property", "sgx_reit_top_tenant", "sgx_reit_trade_mix")},
    **{t: (VIEWED,) for t in ("idx_company_report", "sgx_company_report", "idx_calc_metrics_daily",
                              "idx_calc_metrics_quarterly", "idx_combine_financials_annual",
                              "idx_combine_financials_quarterly", "idx_active_company_profile", "idx_sector_reports",
                              "peers_data", "sgx_beta")},
    "us_companies": (Writer(US_PIPELINE, ("companies", "filings"), DAGU),),
    "us_daily_data": (Writer(US_PIPELINE, ("daily-prices",), DAGU),),
    **{t: (Writer(US_PIPELINE, ("filings",), DAGU),) for t in (
        "us_financials_annual", "us_financials_quarterly", "us_segments_annual", "us_segments_quarterly",
        "us_debt_maturities_annual", "us_debt_maturities_quarterly", "us_buybacks_annual", "us_buybacks_quarterly")},
    "us_institutional_holdings": (Writer(US_PIPELINE, ("holdings",), DAGU),),
    "us_substantial_filings": (Writer(US_PIPELINE, ("ownership",), DAGU),),
    "us_politician_trades": (Writer(US_PIPELINE, ("house-trades", "executive-trades"), DAGU),),
    **{t: (Writer(US_PIPELINE, ("macro",), DAGU),) for t in ("us_macro_series_catalog", "us_macro_series")},
    **{
        table: (Writer(US_PIPELINE, runs_on=VIEW),)
        for table in ("us_metrics_annual", "us_metrics_quarterly", "us_metrics_daily")
    },
    "rpc_functions": (Writer(BACKEND, runs_on=FUNCTION),),
    **{t: (Writer("", runs_on=MANUAL),) for t in ("idx_manual_input", "sgx_manual_input")},
}
WRITERS["idx_financial_sheets_quarterly"] = WRITERS["idx_financial_sheets_annual"]

# Views whose wrong numbers usually come from the tables they combine, so findings name those writers too
UPSTREAM = {
    "idx_combine_financials_annual": ("idx_financials_annual", "idx_financial_sheets_annual", "idx_manual_input"),
    "idx_combine_financials_quarterly": ("idx_financials_quarterly", "idx_financial_sheets_quarterly",
                                         "idx_manual_input"),
    "us_metrics_annual": ("us_financials_annual",),
    "us_metrics_quarterly": ("us_financials_quarterly",),
    "us_metrics_daily": ("us_daily_data", "us_financials_quarterly"),
}

ALIASES = {
    "pg_cron": ("rpc_functions",),
    "idx_daily_data_completeness": ("idx_daily_data",),
    "idx_broker_summary_daily_completeness": ("idx_broker_summary_daily",),
    "sgx_agm_guard": ("sgx_agm",),
    "sgx_periodic_guard": ("sgx_periodic_financial",),
    "sgx_reit_guard": ("sgx_reit_performance", "sgx_reit_property", "sgx_reit_top_tenant", "sgx_reit_trade_mix",
                       "sgx_reit_property_transaction"),
}


def _sourced(table: str) -> tuple:
    return (table, *UPSTREAM.get(table, ()))


def writers(tables) -> list[Writer]:
    found = (w for t in tables for a in ALIASES.get(t, (t,)) for u in _sourced(a) for w in WRITERS.get(u, ()))
    return list(dict.fromkeys(found))


def fix_in(found: list[Writer]) -> str | None:
    return "fix in " + " or ".join(w.label for w in found) if found else None


def _written() -> dict[Writer, list[str]]:
    out: dict[Writer, list[str]] = {}
    for t, ws in WRITERS.items():
        for w in ws:
            out.setdefault(w, []).append(t)
    return {w: sorted(ts) for w, ts in out.items()}


WRITTEN = _written()


def tables_of(repo: str, workflow: str) -> list[str]:
    return sorted({t for w, ts in WRITTEN.items() if w.repo == repo and workflow in w.workflows for t in ts})


def blind_spots() -> list[dict]:
    return [{**w.to_json(), "tables": ts} for w, ts in WRITTEN.items() if w.blind]

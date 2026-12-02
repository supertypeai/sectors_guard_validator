"""Where each table Guard checks comes from, so a finding points at the repo or job that wrote the data.

Mapped from the org's repos and supabase-backend migrations. A table with no writer found in code is manual.
"""
from __future__ import annotations

from dataclasses import dataclass

from .github_actions import org
from .registry import TARGETS, tables_for

PIPELINE, DATABASE, MANUAL = "pipeline", "database", "manual"
DB_REPO = "supabase-backend"
GITHUB, CRON_JOB_ORG, DAGU, API, UNSCHEDULED = "github", "cron-job.org", "dagu", "api", "unscheduled"


@dataclass(frozen=True)
class Source:
    kind: str
    writers: tuple = ()
    upstream: tuple = ()
    note: str = ""


def pipeline(*repos, note: str = "") -> Source:
    return Source(PIPELINE, tuple(r if isinstance(r, tuple) else (r, GITHUB) for r in repos), note=note)


def view(*upstream, note: str = "") -> Source:
    return Source(DATABASE, upstream=upstream, note=note)


def manual(note: str) -> Source:
    return Source(MANUAL, note=note)


SG = "sectors_sg_my_data_updater"
SGX_SCRAPER = "sgx_buyback_pipeline"
NEWS_API = ("sectors_news_endpoint", API)
REITS = ("singapore_reits_pipeline", UNSCHEDULED)

TABLES = {
    "idx_daily_data": pipeline(("sectors_idx_daily_data", CRON_JOB_ORG), "sectors_yf_data_updater",
                               "sectors_idx_suspension",
                               note="sectors_yf_data_updater adds the day's row without market_cap; "
                                    "sectors_idx_daily_data fills market_cap a day later"),
    "index_daily_data": pipeline("sectors_indices_company_list", "sectors_idx_suspension"),
    "idx_all_time_price": pipeline("sectors_idx_high_low_price"),
    "idx_stock_split": pipeline("sectors_stock_split_checker",
                                note="Records upcoming splits only: a split first seen after its ex-date is skipped"),
    "idx_filings": pipeline("sectors_idx_filing_pipeline", NEWS_API),
    "idx_news": pipeline("sectors_news", NEWS_API, note="sub_sector lists the subsectors of every ticker mentioned"),
    "idx_agm": pipeline("sectors_corporate_actions", "summarize-agm-result"),
    "idx_dividend": pipeline("sectors_dividend_checker"),
    "idx_upcoming_dividend": pipeline("sectors_dividend_checker"),
    "idx_company_profile": pipeline("sectors_idx_profile_updater", "sectors_indices_company_list",
                                    "sectors_get_closed_ipo"),
    "idx_suspension": pipeline("sectors_idx_suspension"),
    "idx_financials_annual": pipeline("sectors_yf_data_updater"),
    "idx_financials_quarterly": pipeline("sectors_yf_data_updater"),
    "idx_financial_sheets_annual": pipeline("idx_sheets_financial_data_extraction"),
    "idx_financial_sheets_quarterly": pipeline("idx_sheets_financial_data_extraction"),
    "idx_institution_transactions": pipeline("sectors_ms_transactions_updater",
                                             note="Morningstar returns no rows for many stocks; "
                                                  "an upsert error saves to CSV and the run still passes"),
    "idx_one_percent_ownership": pipeline("sectors_ksei_ownership"),
    "idx_shareholders_composition": pipeline("sectors_idx_shareholders_composition"),
    "idx_broker_summary_daily": pipeline(("broksum", UNSCHEDULED)),
    "sgx_daily_data": pipeline(SG),
    "sgx_companies": pipeline(SG),
    "sgx_dividend": pipeline(SG),
    "sgx_financials_annual": pipeline(SG),
    "sgx_periodic_financial": pipeline(SG),
    "sgx_institutional_flow": pipeline(SG),
    "sgx_stock_split": pipeline(SG),
    "sgx_upcoming_dividend": pipeline(SG, SGX_SCRAPER),
    "sgx_filings": pipeline(SGX_SCRAPER, note="price_per_share is a list of {price, amount}; "
                                              "holders whose shares did not move are stored as 'others' with no price"),
    "sgx_agm": pipeline(SGX_SCRAPER),
    "sgx_news": pipeline("sectors_news", SGX_SCRAPER),
    "sgx_short_sell": pipeline(("sectors_sgx_short_sell", DAGU)),
    **{t: pipeline(REITS) for t in ("sgx_reit_performance", "sgx_reit_property", "sgx_reit_top_tenant",
                                    "sgx_reit_trade_mix", "sgx_reit_property_transaction")},
    "idx_combine_financials_annual": view("idx_financials_annual", "idx_financial_sheets_annual", "idx_manual_input"),
    "idx_combine_financials_quarterly": view("idx_financials_quarterly", "idx_financial_sheets_quarterly",
                                             "idx_manual_input"),
    "idx_calc_metrics_quarterly": view("idx_combine_financials_quarterly", "idx_daily_data"),
    "idx_calc_metrics_daily": view("idx_calc_metrics_quarterly", "idx_daily_data"),
    "idx_company_report": view("idx_daily_data", "idx_company_profile", "idx_calc_metrics_daily", "idx_dividend",
                               "idx_combine_financials_quarterly",
                               note="market_cap comes from the newest idx_daily_data row, NULL until it is filled"),
    "idx_sector_reports": view(note="Materialized view refreshed in the database"),
    "sgx_beta": view("sgx_daily_data", "index_daily_data"),
    "sgx_company_report": view("sgx_daily_data", "sgx_companies", "sgx_dividend", "sgx_beta", "sgx_financials_annual",
                               note="Refreshed by pg_cron daily at 21:00 UTC"),
    "idx_manual_input": manual("Entered by hand"),
    "sgx_manual_input": manual("Entered by hand"),
    "peers_data": manual("No writer found in the org's code"),
}

# Guard targets named after a check rather than a table
ALIASES = {
    "idx_daily_data_completeness": ("idx_daily_data",),
    "idx_broker_summary_daily_completeness": ("idx_broker_summary_daily",),
    "sgx_agm_guard": ("sgx_agm",),
    "sgx_periodic_guard": ("sgx_periodic_financial", "sgx_financials_annual"),
    "sgx_reit_guard": ("sgx_reit_performance", "sgx_reit_property", "sgx_reit_top_tenant", "sgx_reit_trade_mix",
                       "sgx_reit_property_transaction"),
}


def _writer(repo: str, trigger: str) -> dict:
    return {"repo": repo, "trigger": trigger, "url": f"https://github.com/{org()}/{repo}"}


def _closure(table: str, seen: tuple = ()) -> list[str]:
    if table in seen:
        return []
    upstream = TABLES[table].upstream if table in TABLES else ()
    return list(dict.fromkeys([table, *(t for u in upstream for t in _closure(u, (*seen, table)))]))


def describe(table: str) -> dict:
    src, chain = TABLES.get(table) or manual("Not mapped yet"), _closure(table)
    found = [TABLES[t] for t in chain if t in TABLES]
    return {"table": table, "kind": src.kind, "note": src.note, "upstream": list(src.upstream),
            "defined_in": _writer(DB_REPO, GITHUB)["url"] if src.kind == DATABASE else None,
            "writers": [_writer(*w) for w in dict.fromkeys(w for s in found for w in s.writers)],
            "manual_inputs": [t for t in chain[1:] if t in TABLES and TABLES[t].kind == MANUAL]}


def tables(target: str, check: str | None = None) -> list[str]:
    return list(dict.fromkeys(t for x in tables_for(target, check) for t in ALIASES.get(x, (x,))))


def for_finding(target: str, check: str | None = None) -> list[dict]:
    return [describe(t) for t in tables(target, check)]


def off_github() -> list[dict]:
    """Writers Guard's GitHub Actions check cannot watch: no GitHub schedule, so a stop shows only as stale data."""
    out: dict = {}
    for table, src in sorted(TABLES.items()):
        for repo, trigger in src.writers:
            if trigger != GITHUB:
                out.setdefault(repo, {**_writer(repo, trigger), "tables": []})["tables"].append(table)
    return sorted(out.values(), key=lambda w: w["repo"])


def catalog() -> dict:
    named = {t: tables(t) for t in (*TARGETS, *ALIASES)}
    return {"org": org(), "tables": [describe(t) for t in sorted(TABLES)], "off_github": off_github(),
            "targets": {t: ts for t, ts in named.items() if ts}}


def _origin(d: dict) -> str:
    if d["kind"] == DATABASE:
        return f"{DB_REPO} view" + (f" over {', '.join(d['upstream'])}" if d["upstream"] else "")
    return ", ".join(w["repo"] for w in d["writers"]) or "manual input"


def summary(target: str, check: str | None = None) -> str:
    return "; ".join(f"{d['table']} <- {_origin(d)}" for d in for_finding(target, check))

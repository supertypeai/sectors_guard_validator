from app.api.routes import GUARD_VALIDATORS
from app.guard import lineage, messages
from app.guard.registry import TARGETS, source
from app.validators.idx_financial_validator import IDXFinancialValidator


def test_every_target_says_where_to_fix_it():
    legacy = {*IDXFinancialValidator().idx_tables, *GUARD_VALIDATORS, "rpc_functions", "idx_daily_data_completeness"}
    checks = [(t.name, c.name) for t in TARGETS.values() for c in t.checks if t.name != "github_actions"]
    missing = [tc for tc in checks + [(t, None) for t in legacy] if not source(*tc)["fix_in"]]
    assert not missing


def test_github_actions_finding_points_at_its_own_workflow_and_alert_says_so():
    f = {"target": "github_actions", "check_name": "github_actions", "severity": "FAIL", "fingerprint": "x",
         "key": {"id": "supertypeai/broksum/daily-scrape.yml"}, "message": "missed"}
    assert source(f["target"], f["check_name"], f["key"])["fix_in"] == "fix in broksum/daily-scrape.yml"
    assert "(fix in broksum/daily-scrape.yml)" in messages.alert(None, [f]).lines[0]


def test_fix_in_names_the_table_a_check_is_about_and_the_sources_behind_a_view():
    assert source("sgx_dividends", "official_missing")["fix_in"] == \
        "fix in sectors_sg_my_data_updater/sgx_corporate_actions.yml"
    combined = {w["repo"] for w in source("financials_quarterly", "balance_missing")["writers"]}
    assert combined == {"supabase-backend", "sectors_yf_data_updater", "idx_sheets_financial_data_extraction", None}


def test_blind_spots_are_the_writers_with_no_github_cron():
    assert {b["repo"] for b in lineage.blind_spots()} == {
        "sectors_idx_daily_data", "broksum", "sectors_news", "sectors_sgx_short_sell", "singapore_reits_pipeline",
        "sectors_news_endpoint", "sectors_us_pipeline"}

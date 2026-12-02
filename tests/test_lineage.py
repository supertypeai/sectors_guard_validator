from app.guard import lineage
from app.guard.views import SOURCES
from app.validators.idx_financial_validator import IDXFinancialValidator


def test_every_table_a_check_reads_has_a_known_source():
    named = {*SOURCES, *IDXFinancialValidator().idx_tables, *lineage.ALIASES}
    unmapped = {t for name in named for t in lineage.tables(name) if t not in lineage.TABLES}
    assert not unmapped
    assert all(u in lineage.TABLES for s in lineage.TABLES.values() for u in s.upstream)


def test_views_resolve_to_the_writers_and_manual_inputs_behind_them():
    combine = lineage.describe("idx_combine_financials_quarterly")
    assert combine["kind"] == lineage.DATABASE and combine["manual_inputs"] == ["idx_manual_input"]
    assert {w["repo"] for w in combine["writers"]} == {"sectors_yf_data_updater",
                                                       "idx_sheets_financial_data_extraction"}
    assert lineage.for_finding("sgx_reit_guard")[0]["table"] == "sgx_reit_performance"
    off = {w["repo"]: w["trigger"] for w in lineage.off_github()}
    assert off["sectors_idx_daily_data"] == lineage.CRON_JOB_ORG and "sectors_yf_data_updater" not in off

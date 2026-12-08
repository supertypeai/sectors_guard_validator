import json
from datetime import datetime, timezone

from app.core.fingerprint import to_finding
from app.guard.core import RunContext
from app.guard.registry import source
from app.guard.rules import text_quality as tq


def run(name, data):
    check = next(r for r in tq.RULES if r.name == name)
    ctx = RunContext(datetime(2026, 12, 7, tzinfo=timezone.utc))
    return list(check.find(data, ctx, {n: st.default for n, st in check.settings.items()}))


def manual(year, food, as_string=False):
    metrics = {"revenue_breakdown": [{"class": "Product/Service Sales", "category": food, "amount": 1}]}
    sankey = {"nodes": [{"id": food}], "links": [{"source": food, "target": "Total Revenue", "value": 1}]}
    if as_string:
        metrics["revenue_breakdown"] = json.dumps(metrics["revenue_breakdown"])
    return {"symbol": "AMRT.JK", "financial_year": year, "income_stmt_metrics": metrics, "sankey_component": sankey}


def test_walker_reads_keys_lists_and_json_inside_strings_but_skips_prose():
    cell = {"revenue_breakdown": json.dumps([{"category": "Food "}]), "Food ": 1, "summary": "prose\nwith  breaks "}
    assert set(tq.strings(cell)) == {("{key}", "revenue_breakdown"), ("revenue_breakdown[]{key}", "category"),
                                     ("revenue_breakdown[].category", "Food "), ("{key}", "Food ")}


def test_whitespace_flags_the_amrt_trailing_space_and_invisible_characters_once_per_cell():
    data = {"idx_manual_input": [manual(2023, "Food"), manual(2024, "Food ", as_string=True)],
            "idx_company_customer": [
                {"supplier_ticker": "AAAA.JK", "financial_year": 2024, "client_name": n, "client_ticker": None}
                for n in ("PT Satu", "PT Dua​", "PT Tiga", "Line\nbreak")]}
    found = run("text_whitespace", data)
    amrt = [f for f in found if f["table"] == "idx_manual_input"]
    assert {(f["financial_year"], f["field"]) for f in amrt} == {(2024, "income_stmt_metrics"),
                                                                (2024, "sankey_component")}
    assert "'Food '" in amrt[0]["message"]
    [customers] = [f for f in found if f["table"] == "idx_company_customer"]
    assert customers["symbol"] == "AAAA.JK" and "3 values" in customers["message"]
    assert len({to_finding("text_quality", {"type": "text_whitespace", **f})["fingerprint"] for f in found}) == 3


def test_double_space_is_inner_only_and_ignores_free_text_columns():
    data = {"sgx_analyst_report": [{"symbol": "AAA.SI", "date": "2026-01-01", "title": t, "analyst": None}
                                   for t in ("Update :  Strong quarter", "Trailing  ", "Fine title")],
            "sgx_filings": [{"id": 1, "title": "ok", "remarks_text": "free  text"}]}
    [f] = run("text_double_space", data)
    assert f["table"] == "sgx_analyst_report" and "1 values" in f["message"] and "Strong" in f["message"]
    assert "sgx_filings" not in json.dumps(run("text_whitespace", data))


def test_title_whitespace_is_reported_by_the_info_rule_not_the_label_rule():
    data = {"sgx_analyst_report": [{"symbol": "AAA.SI", "date": "2026-01-01", "title": "Update ", "analyst": "Ann "}]}
    assert [f["field"] for f in run("text_whitespace", data)] == ["analyst"]
    assert [f["field"] for f in run("title_whitespace", data)] == ["title"]


def test_label_drift_catches_food_vs_food_space_and_case_changes_across_years():
    data = {"idx_manual_input": [manual(2023, "Food"), manual(2024, "Food "), manual(2025, "Food ")]}
    found = run("label_drift", data)
    assert {f["field"] for f in found} == {"income_stmt_metrics", "sankey_component"}
    assert "'Food' (2023) vs 'Food ' (2024, 2025)" in found[0]["message"]
    cased = {"idx_manual_input": [manual(2023, "Non-Taxi"), manual(2024, "Non-taxi"), manual(2025, "Non-taxi")]}
    assert len(run("label_drift", cased)) == 2
    assert not run("label_drift", {"idx_manual_input": [manual(2024, "Food"), manual(2025, "Non-food")]})


def test_every_source_key_reaches_the_fingerprint():
    from app.core.fingerprint import KEY_FIELDS, PERIOD_FIELDS
    for src in tq.SOURCES:
        row = {c: f"v-{c}" for c in src.key}
        assert {k for k, _ in tq._key(src, row)} <= set(KEY_FIELDS) | set(PERIOD_FIELDS), src.table
    agms = {"idx_agm": [{"symbol": "AAAA.JK", "recording_date": d, "tags": ["x "]}
                        for d in ("2025-05-01", "2026-05-01")]}
    found = run("text_whitespace", agms)
    assert len({to_finding("text_quality", {"type": "text_whitespace", **f})["fingerprint"] for f in found}) == 2


def test_label_drift_ignores_variants_that_sit_side_by_side_in_every_period():
    both = [{"symbol": "AAAA.JK", "financial_year": y, "sankey_component": {"nodes": [{"id": "Food"}],
                                                                              "links": [{"source": "Food "}]}}
            for y in (2023, 2024)]
    assert not run("label_drift", {"idx_manual_input": both})
    assert run("text_whitespace", {"idx_manual_input": both})


def test_findings_name_the_writer_of_their_own_table():
    assert source("text_quality", "text_whitespace", {"table": "idx_manual_input"})["fix_in"] == "fix in manual input"

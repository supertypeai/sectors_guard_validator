from app.guard import layer2, layer2_us
from tests.fakes import FakeDB


def queried(db, table: str) -> list:
    return [
        ops
        for name, ops in db.calls
        if name == table
    ]


def arguments(ops: list, operation: str) -> list:
    return [
        args
        for name, args, _ in ops
        if name == operation
    ]


def test_a_quarterly_finding_gets_its_quarters_and_its_years():
    finding = {
        "fingerprint": "f",
        "target": "us_financials",
        "check_name": "eps_reconcile",
        "key": {"symbol": "AMCR"},
        "period": "2026-03-31",
    }
    db = FakeDB(
        rows={
            "us_financials_annual": [{"symbol": "AMCR", "period_end": "2025-06-30"}],
            "us_financials_quarterly": [{"symbol": "AMCR", "period_end": "2026-03-31"}],
        },
    )

    evidence = layer2._evidence(db, finding)

    assert sorted(evidence) == ["us_financials_annual", "us_financials_quarterly"]

    for table in evidence:
        ops = queried(db, table)[0]

        assert ("symbol", "AMCR") in arguments(ops, "eq")
        assert ("period_end", "2026-03-31") in arguments(ops, "lte")
        assert (layer2_us.MIN_ROWS_PER_TABLE,) in arguments(ops, "limit")


def test_a_comparison_gets_both_sides():
    finding = {
        "fingerprint": "f",
        "target": "us_segments",
        "check_name": "revenue_vs_financials",
        "key": {"symbol": "FTV"},
        "period": "2025-12-31",
    }
    tables = (
        "us_segments_annual",
        "us_segments_quarterly",
        "us_financials_annual",
        "us_financials_quarterly",
    )
    db = FakeDB(
        rows={
            table: [{"symbol": "FTV"}]
            for table in tables
        },
    )

    assert sorted(layer2._evidence(db, finding)) == sorted(tables)


def test_a_macro_series_is_found_by_its_field():
    finding = {
        "fingerprint": "f",
        "target": "us_macro",
        "check_name": "freshness",
        "key": {"field": "DGS10"},
        "period": None,
    }
    db = FakeDB(
        rows={
            "us_macro_series_catalog": [{"series_id": "DGS10"}],
            "us_macro_series": [{"series_id": "DGS10", "date": "2026-12-10"}],
        },
    )

    evidence = layer2._evidence(db, finding)

    assert sorted(evidence) == ["us_macro_series", "us_macro_series_catalog"]

    for table in evidence:
        assert ("series_id", "DGS10") in arguments(queried(db, table)[0], "eq")


def test_a_check_without_rows_still_says_what_it_tests():
    finding = {
        "fingerprint": "f",
        "target": "us_holdings",
        "check_name": "quarter_shrink",
        "key": {"field": "us_institutional_holdings"},
        "period": None,
    }
    db = FakeDB(
        rows={
            "guard_setting": [
                {
                    "target": "us_holdings",
                    "check_name": "quarter_shrink",
                    "name": "min_ratio",
                    "value": 0.7,
                },
            ],
        },
    )

    assert layer2._evidence(db, finding) == {}

    about = layer2_us.RuleNotes(db).about(finding)

    assert "positions" in about["description"]
    assert about["settings"]["min_ratio"] == 0.7
    assert "enabled" not in about["settings"]


def test_export_adds_the_rule_to_a_us_entry(monkeypatch):
    finding = {
        "fingerprint": "f",
        "target": "us_macro",
        "check_name": "run_landed",
        "severity": "FAIL",
        "key": {"field": "us_macro_series"},
        "period": None,
        "message": "us_macro_series: last written 74 hours ago",
    }
    monkeypatch.setattr(layer2, "_candidates", lambda db, now: [finding])

    entry = layer2.export(FakeDB())["findings"][0]

    assert entry["evidence"] == []
    assert entry["rule"]["settings"]["max_age_hours"] == 12


def test_idx_and_sgx_input_is_unchanged():
    """
    A non-US rule reading several tables still gets rows from its first table
    only, no rule notes, and no read of the stored settings
    """
    target, check = next(
        (target.name, check.name)
        for target in layer2.TARGETS.values()
        if not target.name.startswith("us_")
        for check in target.checks
        if len({spec.table for spec in check.loads.values()}) > 1
    )
    first_table = next(iter(layer2._rule(target, check).loads.values())).table
    finding = {
        "fingerprint": "f",
        "target": target,
        "check_name": check,
        "severity": "FAIL",
        "key": {"symbol": "BBCA.JK"},
        "period": "2026-12-01",
        "message": "m",
    }
    db = FakeDB(rows={first_table: [{"symbol": "BBCA.JK"}]})

    entry = layer2._entries(db, [finding])[0]

    assert entry["evidence"] == [{"symbol": "BBCA.JK"}]
    assert "rule" not in entry
    assert [name for name, _ in db.calls] == [first_table]

from app.guard import treatment_pr as tp


def test_plan_routes_by_year_and_skips_rows_already_in_the_file():
    old = [{"TreatmentDate": "2026-06-15", "Ref": "guard:1"}]
    rows = [{"TreatmentDate": "2026-12-30", "Ref": "guard:1"}, {"TreatmentDate": "2026-12-31", "Ref": "guard:2"},
            {"TreatmentDate": "2027-01-02", "Ref": "guard:3"}]
    out = tp.plan({2026: old, 2027: None}, rows)
    assert [r["Ref"] for r in out[2026]] == ["guard:1", "guard:2"] and [r["Ref"] for r in out[2027]] == ["guard:3"]
    assert tp.plan({2026: out[2026], 2027: out[2027]}, rows) == {}

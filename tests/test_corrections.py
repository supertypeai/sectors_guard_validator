from datetime import date

import pytest

from app.guard import corrections as c

TODAY = date(2026, 12, 16)
GOOD = {"item": "Insider trading", "particulars": " Duplicated filing ", "pre_value": "2", "post_value": "1"}


def test_clean_validates_and_fills_defaults():
    out = c.clean(GOOD, TODAY)
    assert out["particulars"] == "Duplicated filing" and out["treatment_date"] == "2026-12-16" and out["public"]
    for bad in ({"source": "javascript:alert(1)"}, {"treatment_date": "2026-12-17"}, {"item": "Price"},
                {"post_value": " "}, {"market": "JP"}):
        with pytest.raises(ValueError):
            c.clean({**GOOD, **bad}, TODAY)


def test_to_row_keeps_numbers_numeric_and_text_text():
    row = c.to_row({"id": 9, "treatment_date": "2026-12-16", "item": "Insider trading", "particulars": "p",
                    "pre_value": "2,800,000,000", "post_value": "3 transactions", "source": None})
    assert row["Pre-intervention"] == 2800000000 and row["Post-intervention"] == "3 transactions"
    assert row["Ref"] == "guard:9" and row["Source"] is None


def test_merge_is_idempotent_and_ascending():
    old = [{"TreatmentDate": "2026-06-15", "Item": "x"}]
    new = [{"TreatmentDate": "2026-12-16", "Ref": "guard:2"}, {"TreatmentDate": "2026-12-09", "Ref": "guard:3"}]
    once = c.merge(old, new)
    assert [r.get("Ref") for r in once] == [None, "guard:3", "guard:2"]
    assert c.merge(once, new) == once


def test_market_and_default_item():
    assert (c.market("us_trades"), c.market("sgx_prices"), c.market("filings")) == ("US", "SGX", "IDX")
    assert c.default_item("filings") == "Insider trading" and c.default_item("general") == "Other"

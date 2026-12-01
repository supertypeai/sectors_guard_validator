import pytest

from app.core.severity import FAIL, WARN
from app.validators.group_guard import GroupGuard


class Demo(GroupGuard):
    TABLE_NAME = "demo_guard"

    def fails(self):
        self._add(FAIL, "fails", "c1", "bad")

    def warns(self):
        self._add(WARN, "warns", "c2", "meh")
        self._ok("warns", "c3")

    def crashes(self):
        raise ValueError("boom")

    GROUPS = {"fails": fails, "warns": warns, "crashes": crashes}


@pytest.mark.asyncio
async def test_warn_kept_distinct_from_fail_and_crash_is_a_fail():
    r = await Demo().validate()
    assert [a["severity"] for a in r["anomalies"]] == ["flagged", "warning", "flagged"]
    assert (r["anomalies_count"], r["warnings_count"], r["status"]) == (2, 1, "flagged")


@pytest.mark.asyncio
async def test_warn_only_run_is_warning_not_flagged():
    r = await Demo().validate(only=["warns"])
    assert (r["anomalies_count"], r["status"]) == (0, "warning")

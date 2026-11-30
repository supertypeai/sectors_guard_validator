import re
from pathlib import Path

from app.core.fetch import ORDER_KEYS
from app.guard.expected import exception_id
from app.guard.registry import TARGETS


def test_targets_are_complete_and_loads_are_pageable():
    for t in TARGETS.values():
        assert t.owner and t.tier in (1, 2, 3) and t.hours_wib, t.name
        assert all(0 <= h <= 23 for h in t.hours_wib) and all(0 <= d <= 6 for d in t.weekdays), t.name
        assert set(t.upstream) <= set(TARGETS), t.name
        names = [c.name for c in t.checks]
        assert len(names) == len(set(names)), t.name
        for c in t.checks:
            for spec in c.loads.values():
                assert spec.table in ORDER_KEYS, (t.name, c.name, spec.table)


def test_seeded_exception_points_at_a_real_check_with_a_matching_id():
    sql = Path("migrations/2026-11-30_guard.sql").read_text(encoding="utf-8")
    target, check, exc_id = re.search(r"values \('exception', '(\w+)', '(\w+)', '(\w+)'", sql).groups()
    assert (target, check) in {(t.name, c.name) for t in TARGETS.values() for c in t.checks}
    assert exc_id == exception_id(target, check, {"symbol": "CRAB.JK"})

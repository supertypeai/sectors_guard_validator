from datetime import date

from app.core.fetch import ORDER_KEYS
from app.guard.expected import EXPECTED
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


def test_expected_entries_point_at_real_checks():
    checks = {(t.name, c.name) for t in TARGETS.values() for c in t.checks}
    for e in EXPECTED:
        assert (e.target, e.check) in checks and e.reason and e.owner and isinstance(e.expires, date), e

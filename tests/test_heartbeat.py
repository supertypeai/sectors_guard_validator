from datetime import datetime, timedelta, timezone

import pytest

import app.api.routes as routes
from tests.fakes import FakeDB


@pytest.fixture(autouse=True)
def fresh_cache():
    routes._HEARTBEAT_CACHE.clear()


def _at(hours_ago):
    return (datetime.now(timezone.utc) - timedelta(hours=hours_ago)).isoformat()


@pytest.mark.parametrize("db,code", [
    (FakeDB(rows={"guard_run": [{"finished_at": _at(2)}]}), 200),
    (FakeDB(rows={"guard_run": [{"finished_at": _at(30)}]}), 503),
    (FakeDB(), 503),
    (FakeDB(fail=True), 503),
])
def test_heartbeat(client, monkeypatch, db, code):
    monkeypatch.setattr(routes, "get_supabase_client", lambda: db)
    assert client.get("/api/validation/heartbeat").status_code == code
    assert ("not_", (), {}) in db.calls[0][1]

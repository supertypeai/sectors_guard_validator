import pytest

from app.notifications.validation_email_service import ValidationEmailService
from tests.fakes import FakeDB


@pytest.mark.asyncio
@pytest.mark.parametrize("outcomes,returned,statuses", [
    ([False, False], False, ["failed", "failed"]),
    ([False, True], True, ["failed", "sent"]),
])
async def test_each_attempt_logged_with_real_outcome(monkeypatch, outcomes, returned, statuses):
    svc = ValidationEmailService()
    svc.supabase = FakeDB()
    results = iter(outcomes)

    async def recipients(table):
        return ["a@example.com", "b@example.com"]

    async def send(*a, **k):
        return next(results)

    monkeypatch.setattr(svc, "_get_email_recipients", recipients)
    monkeypatch.setattr(svc, "_cooldown_elapsed", lambda t: True)
    monkeypatch.setattr(svc, "_send_validation_email", send)

    assert await svc.send_validation_alert("t", {"anomalies_count": 1}) is returned
    assert [row["status"] for row in svc.supabase.ops_for("email_logs", "insert")] == statuses

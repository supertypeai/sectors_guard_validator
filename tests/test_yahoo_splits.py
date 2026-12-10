from datetime import date, datetime, timezone

import httpx
import pytest

from app.guard import yahoo_splits as ys
from app.guard.core import RunContext
from tests.fakes import FakeDB

NOW = datetime(2026, 12, 10, 12, tzinfo=timezone.utc)
RISE = [("2026-01-19", 9600, 9700), ("2026-01-20", 7250, 7725), ("2026-01-21", 7700, 7800)]


def run(events, splits=(), prices=RISE, failed=(), monkeypatch=None):
    monkeypatch.setattr(ys, "fetch_splits", lambda symbols: ({"RISE.JK": events}, list(failed)))
    db = FakeDB(rows={"idx_company_report": [{"symbol": "RISE.JK"}, {"symbol": "AAAA.JK"}],
                      "idx_stock_split": [{"symbol": "RISE.JK", "date": d} for d in splits],
                      "idx_daily_data": [{"date": d, "open": o, "close": c} for d, o, c in prices]})
    check = ys.MissingSplit()
    return check.run(RunContext(NOW), db, {n: st.default for n, st in check.settings.items()})[1]


def test_missing_bonus_with_unadjusted_prices_is_flagged_from_the_open(monkeypatch):
    [f] = run([(date(2026, 1, 20), 1.48)], monkeypatch=monkeypatch)
    assert (f["symbol"], f["date"]) == ("RISE.JK", "2026-01-20")
    assert "1.48-for-1" in f["message"] and "open 7250" in f["message"]


@pytest.mark.parametrize("kw", [
    {"splits": ["2026-01-21"]},  # recorded within the date slack
    {"prices": [("2026-01-19", 9600, 9700), ("2026-01-20", 9650, 9600)]},  # prices already adjusted or a rights issue
    {"prices": [("2026-01-19", 9600, 9700)]},  # no trade after the ex-date yet
])
def test_recorded_or_adjusted_events_pass(monkeypatch, kw):
    assert run([(date(2026, 1, 20), 1.48)], monkeypatch=monkeypatch, **kw) == []


@pytest.mark.parametrize("event", [(date(2024, 1, 2), 2.0), (date(2026, 1, 20), 1.05)])
def test_old_or_tiny_events_are_ignored(monkeypatch, event):
    assert run([event], monkeypatch=monkeypatch) == []


def test_reverse_split_needs_a_price_rise(monkeypatch):
    up = [("2026-01-19", 100, 100), ("2026-01-20", 1000, 1000)]
    assert len(run([(date(2026, 1, 20), 0.1)], prices=up, monkeypatch=monkeypatch)) == 1
    assert run([(date(2026, 1, 20), 0.1)], monkeypatch=monkeypatch) == []


def test_too_many_yahoo_failures_fail_the_run(monkeypatch):
    with pytest.raises(RuntimeError, match="failed for 1 of 2"):
        run([], failed=["AAAA.JK"], monkeypatch=monkeypatch)


def test_yahoo_events_parse_to_wib_dates_and_unknown_symbols_are_empty():
    def reply(request):
        if "GONE" in request.url.path:
            return httpx.Response(404, json={"chart": {"result": None}})
        return httpx.Response(200, json={"chart": {"result": [{"events": {"splits": {
            "1": {"date": 1768874400, "numerator": 37.0, "denominator": 25.0}}}}]}})
    client = httpx.Client(transport=httpx.MockTransport(reply))
    assert ys.yahoo_splits(client, "RISE.JK") == [(date(2026, 1, 20), 1.48)]
    assert ys.yahoo_splits(client, "GONE.JK") == []

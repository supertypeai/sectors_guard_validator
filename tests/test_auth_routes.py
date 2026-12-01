import pytest

PROTECTED = [
    ("get", "/api/validation/config/idx_dividend"),
    ("post", "/api/validation/config/idx_dividend"),
    ("get", "/api/validation/tables"),
    ("get", "/api/dashboard/results"),
    ("get", "/api/dashboard/cron-jobs"),
    ("get", "/api/dashboard/table-data/idx_dividend"),
    ("get", "/api/sheet"),
    ("post", "/internal/fetch-sheet"),
    ("get", "/api/guard/manifest"),
    ("post", "/api/guard/tick"),
]


def _call(client, method, path, headers=None):
    if method == "post":
        return client.post(path, json={}, headers=headers or {})
    return client.get(path, headers=headers or {})


@pytest.mark.parametrize("method,path", PROTECTED)
def test_requires_token(client, method, path):
    assert _call(client, method, path).status_code == 401
    assert _call(client, method, path, {"Authorization": "Bearer nope"}).status_code == 403


@pytest.mark.parametrize("method,path", PROTECTED)
def test_closed_when_server_token_unset(client, monkeypatch, method, path):
    monkeypatch.delenv("BACKEND_API_TOKEN")
    assert _call(client, method, path, {"Authorization": "Bearer x"}).status_code == 401


def test_fetch_sheet_ignores_caller_csv_url(client, auth_header, monkeypatch):
    import app.api.sheet_router as sr
    seen = {}

    async def fake_fetch(url, file_path, meta_path, timeout=30):
        seen["url"] = url
        return {"rows": "0"}

    monkeypatch.setattr(sr, "_fetch_and_save", fake_fetch)
    monkeypatch.setattr(sr, "_sheet_modified_today", lambda p: False)
    monkeypatch.setenv("GSHEET_CSV_URL", "https://docs.google.com/configured.csv")
    resp = client.post("/internal/fetch-sheet", headers=auth_header,
                       json={"sheet": "workflows", "csv_url": "http://169.254.169.254/evil"})
    assert resp.status_code == 200
    assert seen["url"] == "https://docs.google.com/configured.csv"

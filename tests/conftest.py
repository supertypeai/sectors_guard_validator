import os

os.environ["SUPABASE_URL"] = "https://example.supabase.co"
os.environ["SUPABASE_KEY"] = "aaa.bbb.ccc"
os.environ["BACKEND_API_TOKEN"] = "test-token"
os.environ["GUARD_STORE_ENABLED"] = "1"
os.environ["ENV_FILE"] = os.devnull

import dotenv  # noqa: E402

dotenv.load_dotenv = lambda *a, **k: False

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402


@pytest.fixture
def client():
    from app.main import app
    return TestClient(app)


@pytest.fixture
def auth_header():
    return {"Authorization": "Bearer test-token"}

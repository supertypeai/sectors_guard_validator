import base64
from datetime import datetime, timedelta, timezone

from app.core.fingerprint import to_finding
from app.guard.core import RunContext
from app.guard.github_actions import GitHub, GitHubActions, assess, crons, ingestion, monitored, next_run

NOW = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)
GRACE = timedelta(hours=2)
FLOW = {"owner": "o", "repo": "r", "file": "daily.yml", "id": 1, "state": "active", "branch": "main",
        "created_at": "2026-01-01T00:00:00Z", "crons": ["0 1 * * *"], "origin": "both"}


def _run(at: str, conclusion: str | None = "success") -> dict:
    return {"status": "completed" if conclusion else "in_progress", "conclusion": conclusion,
            "created_at": at, "html_url": f"https://github.com/o/r/actions/runs/{at}"}


def test_failed_run_is_reported_with_its_link_and_a_later_success_recovers():
    failed = assess(FLOW, [_run("2026-12-01T01:02:00Z", "failure")], NOW, GRACE)
    assert "failure" in failed and "actions/runs/2026-12-01T01:02:00Z" in failed
    assert assess(FLOW, [_run("2026-12-01T01:30:00Z"), _run("2026-12-01T01:02:00Z", "failure")], NOW, GRACE) is None
    for later in (None, "cancelled", "skipped"):
        assert "failure" in assess(FLOW, [_run("2026-12-01T09:00:00Z", later),
                                          _run("2026-12-01T01:02:00Z", "failure")], NOW, GRACE)


def test_missed_schedule_respects_grace_and_new_workflows():
    stale = [_run("2026-11-30T01:01:00Z")]
    assert "no run since scheduled 2026-12-01T01:00:00Z" in assess(FLOW, stale, NOW, GRACE)
    assert assess(FLOW, stale, datetime(2026, 12, 1, 2, 30, tzinfo=timezone.utc), GRACE) is None
    assert assess({**FLOW, "created_at": "2026-12-01T05:00:00Z"}, [], NOW, GRACE) is None
    assert assess({**FLOW, "crons": []}, stale, NOW, GRACE) is None


def test_one_finding_per_workflow_and_sheet_rows_missing_from_the_org():
    flows = monitored([FLOW, {**FLOW, "file": "off.yml", "state": "disabled_manually"}],
                      [{"Owner": "o", "Repo": "r", "Workflow File": "daily.yml"},
                       {"Owner": "o", "Repo": "gone", "Workflow File": "x.yml"}])
    assert sorted((w["file"], w["origin"]) for w in flows) == [("daily.yml", "both"), ("x.yml", "sheet")]
    assert "not found" in assess(flows[1], None, NOW, GRACE)
    failed = {"id": "o/r/daily.yml", "message": assess(FLOW, [_run("2026-12-01T01:02:00Z", "failure")], NOW, GRACE)}
    missed = {"id": "o/r/daily.yml", "message": assess(FLOW, [_run("2026-11-30T01:01:00Z")], NOW, GRACE)}
    assert to_finding("github_actions", failed)["fingerprint"] == to_finding("github_actions", missed)["fingerprint"]


class FakeGitHub(GitHub):
    def __init__(self, responses: dict):
        self.responses, self.calls = responses, 0

    def get(self, path, **params):
        return self.responses.get(path)


def test_sheet_row_missing_from_the_cache_is_looked_up_directly():
    sheet = {"owner": "o", "repo": "r", "file": "new.yml", "state": None, "origin": "sheet", "crons": []}
    gh = FakeGitHub({
        "/repos/o/r": {"name": "r", "default_branch": "main"},
        "/repos/o/r/actions/workflows/new.yml": {"id": 7, "path": ".github/workflows/new.yml", "state": "active",
                                                 "created_at": "2026-01-01T00:00:00Z"},
        "/repos/o/r/contents/.github/workflows/new.yml": {"content": base64.b64encode(b"- cron: '0 1 * * *'").decode()},
    })
    found = gh.lookup(sheet)
    assert (found["id"], found["state"], found["origin"], found["crons"]) == (7, "active", "both", ["0 1 * * *"])
    assert assess(found, [_run("2026-12-01T01:02:00Z")], NOW, GRACE) is None
    archived = FakeGitHub({**gh.responses, "/repos/o/r": {"name": "r", "default_branch": "main", "archived": True}})
    assert "workflow is archived" in assess(archived.lookup(sheet), [], NOW, GRACE)
    assert FakeGitHub({"/repos/o/r": {"name": "r", "default_branch": "main"}}).lookup(sheet) is None
    assert FakeGitHub({}).lookup(sheet) is None


def test_ingestion_is_sheet_rows_or_scheduled_data_repos():
    found = {**FLOW, "origin": "discovered"}
    exclude = "sectors_newsletter_automation, r/other.yml"
    assert ingestion({**FLOW, "crons": []}, exclude)
    assert ingestion({**FLOW, "origin": "sheet", "crons": [], "state": None}, exclude)
    assert not ingestion({**FLOW, "file": "other.yml"}, exclude)
    assert not ingestion({**FLOW, "repo": "sectors_newsletter_automation"}, exclude)
    assert ingestion(found, exclude)
    assert not ingestion({**found, "repo": "sectors_newsletter_automation"}, exclude)
    assert not ingestion({**found, "file": "other.yml"}, exclude)
    assert not ingestion({**found, "crons": []}, exclude)


def test_next_run_is_the_earliest_upcoming_cron_time():
    assert next_run({**FLOW, "crons": ["0 1 * * *", "30 13 * * *"]}, NOW) == "2026-12-01T13:30:00Z"
    assert next_run({**FLOW, "state": "disabled_manually"}, NOW) is None
    assert next_run({**FLOW, "crons": []}, NOW) is None


def test_cron_lines_are_parsed_and_comments_skipped():
    text = ("on:\n  schedule:\n    - cron: '0 1 * * *'  # daily\n"
            "    # - cron: '0 2 * * *'\n    - cron: \"*/30 3 * * 1-5\"\n")
    assert crons(text) == ["0 1 * * *", "*/30 3 * * 1-5"]


def test_without_a_token_the_check_reports_one_config_finding(monkeypatch):
    for var in ("GUARD_GITHUB_TOKEN", "GITHUB_TOKEN"):
        monkeypatch.delenv(var, raising=False)
    check = GitHubActions()
    s = {name: setting.default for name, setting in check.settings.items()}
    assert check.run(RunContext(NOW), None, s) == (
        1, [{"id": "config", "message": "GitHub Actions are not checked: set GUARD_GITHUB_TOKEN"}])

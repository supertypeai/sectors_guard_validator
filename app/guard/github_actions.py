from __future__ import annotations

import base64
import json
import logging
import os
import re
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta

import httpx
from croniter import croniter

from ..api.sheet_router import DATA_DIR, sheet_rows
from .core import Check, Setting, iso_z, parse_ts

logger = logging.getLogger(__name__)
API = "https://api.github.com"
CACHE = DATA_DIR / "github_workflows.json"
REFRESH = timedelta(hours=24)
STATUS = DATA_DIR / "github_actions_status.json"
STALE = timedelta(minutes=90)
REFRESHING = threading.Lock()
NOT_INGESTION = ("sectors_newsletter_automation, sectors_social_media, amt_deployment, sectors_ai_search_test, "
                 "sectors_guard_validator/guard-layer2.yml, sectors_guard_validator/fetch-cron-sheet.yml, "
                 "sectors_guard_validator/treatment-log.yml, "
                 "sectors_guard_validator/check-api.yml, LativOS_pipeline, sectors_chrome_extension, "
                 "run_sectors_watchlist_notification, buyback_notify, "
                 "sectors_workflow_backend/cleanup-wa-images.yaml")
WORKERS = 8
FAILED = {"failure", "timed_out", "startup_failure"}
CRON_LINE = re.compile(r"^[ \t]*-?[ \t]*cron:[ \t]*['\"]?([^'\"#\n]+?)['\"]?[ \t]*(?:#.*)?$", re.MULTILINE)


def token() -> str | None:
    return os.getenv("GUARD_GITHUB_TOKEN") or os.getenv("GITHUB_TOKEN")


def org() -> str:
    return os.getenv("GUARD_GITHUB_ORG", "supertypeai")


def crons(text: str) -> list[str]:
    return [c for c in (m.strip() for m in CRON_LINE.findall(text)) if croniter.is_valid(c)]


class GitHub:
    def __init__(self, tok: str):
        self.client = httpx.Client(base_url=API, timeout=20, headers={
            "Authorization": f"Bearer {tok}", "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28"})
        self.calls = 0

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.client.close()

    def get(self, path: str, **params):
        for last in (False, True):
            self.calls += 1
            try:
                r = self.client.get(path, params=params)
            except httpx.TransportError:
                if last:
                    raise
                continue
            if r.status_code == 404:
                return None
            if last or (r.status_code < 500 and r.status_code != 429):
                r.raise_for_status()
                return r.json()

    def send(self, method: str, path: str, body: dict):
        self.calls += 1
        r = self.client.request(method, path, json=body)
        r.raise_for_status()
        return r.json() if r.content else None

    def discover(self, owner: str) -> list[dict]:
        repos, page = [], 1
        while True:
            batch = self.get(f"/orgs/{owner}/repos", per_page=100, page=page, type="all") or []
            repos += [r for r in batch if not r["archived"]]
            if len(batch) < 100:
                break
            page += 1

        def flows(repo):
            found = (self.get(f"/repos/{owner}/{repo['name']}/actions/workflows", per_page=100) or {})
            return [self.flow(owner, repo, w) for w in found.get("workflows", [])
                    if w["path"].startswith(".github/workflows/")]

        with ThreadPoolExecutor(WORKERS) as pool:
            return [w for ws in pool.map(flows, repos) for w in ws]

    def flow(self, owner: str, repo: dict, w: dict) -> dict:
        text, state = "", "archived" if repo.get("archived") else w["state"]
        if state == "active":
            body = self.get(f"/repos/{owner}/{repo['name']}/contents/{w['path']}", ref=repo["default_branch"])
            text = base64.b64decode(body["content"]).decode("utf-8", "replace") if body else ""
        return {"owner": owner, "repo": repo["name"], "file": w["path"].rsplit("/", 1)[1], "id": w["id"],
                "state": state, "branch": repo["default_branch"], "created_at": w["created_at"],
                "crons": crons(text)}

    def lookup(self, w: dict) -> dict | None:
        repo = self.get(f"/repos/{w['owner']}/{w['repo']}")
        found = repo and self.get(f"/repos/{w['owner']}/{w['repo']}/actions/workflows/{w['file']}")
        return {**self.flow(w["owner"], repo, found), "origin": "both"} if found else None

    def runs(self, w: dict, n: int) -> list[dict] | None:
        body = self.get(f"/repos/{w['owner']}/{w['repo']}/actions/workflows/{w['id']}/runs",
                        per_page=n, branch=w["branch"], exclude_pull_requests="true")
        return None if body is None else body["workflow_runs"]


def discovered(gh: GitHub, now: datetime) -> list[dict]:
    owner = org()
    try:
        cached = json.loads(CACHE.read_text(encoding="utf-8"))
        if cached["org"] == owner and now - parse_ts(cached["at"]) < REFRESH:
            return cached["workflows"]
    except (OSError, ValueError, KeyError, TypeError):
        pass
    flows = gh.discover(owner)
    CACHE.write_text(json.dumps({"org": owner, "at": iso_z(now), "workflows": flows}), encoding="utf-8")
    return flows


def monitored(flows: list[dict], sheet: list[dict]) -> list[dict]:
    listed = {(r.get("Owner", "").strip(), r.get("Repo", "").strip(), r.get("Workflow File", "").strip())
              for r in sheet}
    listed = {k for k in listed if all(k)}
    out = {}
    for w in flows:
        k = (w["owner"], w["repo"], w["file"])
        if k in listed or w["state"] == "active":
            out[k] = {**w, "origin": "both" if k in listed else "discovered"}
    for k in listed - out.keys():
        out[k] = dict(zip(("owner", "repo", "file"), k), state=None, origin="sheet", crons=[])
    return list(out.values())


def ingestion(w: dict, exclude: str) -> bool:
    skip = {x.strip() for x in exclude.split(",") if x.strip()}
    if w["repo"] in skip or f"{w['repo']}/{w['file']}" in skip:
        return False
    return w["origin"] != "discovered" or bool(w.get("crons"))


def settled(runs: list[dict]) -> dict | None:
    return next((r for r in runs if r["conclusion"] == "success" or r["conclusion"] in FAILED), None)


def problems(w: dict, runs: list[dict] | None, now: datetime, grace: timedelta) -> list[list[str]]:
    if w["state"] is None or runs is None:
        return [["not_found", "workflow not found or repo not readable"]]
    if w["state"] == "archived":
        return []
    if w["state"] != "active":
        return [["disabled", f"workflow is {w['state']}"]]
    out = []
    done = settled(runs)
    if done and done["conclusion"] in FAILED:
        out.append(["failed", f"last run {done['conclusion']} at {done['created_at']}: {done['html_url']}"])
    due = max((croniter(c, now - grace).get_prev(datetime) for c in w["crons"]), default=None)
    created = parse_ts(w.get("created_at"))
    last = parse_ts(runs[0]["created_at"]) if runs else None
    if due and (created is None or created < due) and (last is None or last < due):
        out.append(["missed", f"no run since scheduled {iso_z(due)} ({' | '.join(w['crons'])}); "
                              f"last run {iso_z(last) if last else 'none recent'}"])
    return out


def next_run(w: dict, now: datetime) -> str | None:
    if w.get("state") != "active" or not w.get("crons"):
        return None
    return iso_z(min(croniter(c, now).get_next(datetime) for c in w["crons"]))


def key(w: dict) -> str:
    return f"{w['owner']}/{w['repo']}/{w['file']}"


def message(w: dict, found: list) -> str:
    return f"{w['owner']}/{w['repo']} {w['file']} [{w['origin']}]: {'; '.join(text for _, text in found)}"


def assess(w: dict, runs: list[dict] | None, now: datetime, grace: timedelta) -> str | None:
    found = problems(w, runs, now, grace)
    return message(w, found) if found else None


def _brief(run: dict | None) -> dict | None:
    return run and {k: run[k] for k in ("status", "conclusion", "created_at", "html_url", "event")}


def refresh(now: datetime, s: dict) -> dict:
    with REFRESHING, GitHub(token()) as gh:
        flows = [(w["origin"] == "sheet" and gh.lookup(w)) or w
                 for w in monitored(discovered(gh, now), sheet_rows("workflows"))]
        with ThreadPoolExecutor(WORKERS) as pool:
            runs = list(pool.map(lambda w: gh.runs(w, s["lookback_runs"]) if w["state"] == "active" else [], flows))
        logger.info("github_actions: %s workflows, %s API calls", len(flows), gh.calls)
        grace = timedelta(minutes=s["grace_minutes"])
        snap = {"at": iso_z(now), "workflows": [
            {**{k: w.get(k) for k in ("owner", "repo", "file", "origin", "state", "crons")},
             "last_run": _brief(r[0] if r else None), "result": _brief(settled(r or [])),
             "problems": problems(w, r, now, grace)} for w, r in zip(flows, runs)]}
        STATUS.write_text(json.dumps(snap), encoding="utf-8")
    return snap


def snapshot(now: datetime, s: dict) -> dict | None:
    try:
        snap = json.loads(STATUS.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        snap = None
    fresh = snap and now - parse_ts(snap["at"]) < STALE
    if fresh or not token() or REFRESHING.locked():
        return snap
    try:
        return refresh(now, s)
    except Exception:
        logger.warning("github_actions refresh failed", exc_info=True)
        return snap


class GitHubActions(Check):
    name = "github_actions"
    # GitHub starts scheduled runs up to ~24 h late or drops slots
    SETTINGS = {"grace_minutes": Setting(1500, 0, 2880), "lookback_runs": Setting(10, 1, 100),
                "exclude": Setting(NOT_INGESTION),
                "recipients": Setting("", emails=True, help="Send alerts to these emails. Empty = shared list")}

    def run(self, ctx, db, s):
        if not token():
            return 1, [{"id": "config", "message": "GitHub Actions are not checked: set GUARD_GITHUB_TOKEN"}]
        flows = refresh(ctx.now, s)["workflows"]
        return len(flows), [{"id": key(w), "message": message(w, w["problems"])} for w in flows
                            if w["problems"] and ingestion(w, s["exclude"])]

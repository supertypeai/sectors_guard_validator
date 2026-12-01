from __future__ import annotations

import base64
import json
import logging
import os
import re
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

    def discover(self, owner: str) -> list[dict]:
        repos, page = [], 1
        while True:
            batch = self.get(f"/orgs/{owner}/repos", per_page=100, page=page, type="all") or []
            repos += [r for r in batch if not r["archived"]]
            if len(batch) < 100:
                break
            page += 1

        def flows(repo):
            name, out = repo["name"], []
            for w in (self.get(f"/repos/{owner}/{name}/actions/workflows", per_page=100) or {}).get("workflows", []):
                if not w["path"].startswith(".github/workflows/"):
                    continue
                text = ""
                if w["state"] == "active":
                    body = self.get(f"/repos/{owner}/{name}/contents/{w['path']}", ref=repo["default_branch"])
                    text = base64.b64decode(body["content"]).decode("utf-8", "replace") if body else ""
                out.append({"owner": owner, "repo": name, "file": w["path"].rsplit("/", 1)[1], "id": w["id"],
                            "state": w["state"], "branch": repo["default_branch"], "created_at": w["created_at"],
                            "crons": crons(text)})
            return out

        with ThreadPoolExecutor(WORKERS) as pool:
            return [w for ws in pool.map(flows, repos) for w in ws]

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


def assess(w: dict, runs: list[dict] | None, now: datetime, grace: timedelta) -> str | None:
    label = f"{w['owner']}/{w['repo']} {w['file']} [{w['origin']}]"
    if w["state"] is None or runs is None:
        return f"{label}: workflow not found or repo not readable"
    if w["state"] != "active":
        return f"{label}: workflow is {w['state']}"
    problems = []
    done = next((r for r in runs if r["conclusion"] == "success" or r["conclusion"] in FAILED), None)
    if done and done["conclusion"] in FAILED:
        problems.append(f"last run {done['conclusion']} at {done['created_at']}: {done['html_url']}")
    due = max((croniter(c, now - grace).get_prev(datetime) for c in w["crons"]), default=None)
    created = parse_ts(w.get("created_at"))
    last = parse_ts(runs[0]["created_at"]) if runs else None
    if due and (created is None or created < due) and (last is None or last < due):
        problems.append(f"no run since scheduled {iso_z(due)} ({' | '.join(w['crons'])}); "
                        f"last run {iso_z(last) if last else 'none recent'}")
    return f"{label}: {'; '.join(problems)}" if problems else None


class GitHubActions(Check):
    name = "github_actions"
    SETTINGS = {"grace_minutes": Setting(960, 0, 2880), "lookback_runs": Setting(10, 1, 100)}

    def run(self, ctx, db, s):
        tok = token()
        if not tok:
            return 1, [{"id": "config", "message": "GitHub Actions are not checked: set GUARD_GITHUB_TOKEN"}]
        with GitHub(tok) as gh:
            flows = monitored(discovered(gh, ctx.now), sheet_rows("workflows"))
            with ThreadPoolExecutor(WORKERS) as pool:
                runs = list(pool.map(lambda w: gh.runs(w, s["lookback_runs"]) if w["state"] == "active" else [],
                                     flows))
            logger.info("github_actions: %s workflows, %s API calls", len(flows), gh.calls)
        grace = timedelta(minutes=s["grace_minutes"])
        return len(flows), [{"id": f"{w['owner']}/{w['repo']}/{w['file']}", "message": m}
                            for w, r in zip(flows, runs) if (m := assess(w, r, ctx.now, grace))]

from __future__ import annotations

import base64
import json
import os
from collections import Counter
from datetime import date, datetime, timedelta

from . import corrections
from .core import WIB

REPO = os.getenv("TREATMENT_REPO", "onlyphantom/sectors")
BASE = os.getenv("TREATMENT_BASE", "staging")
BRANCH = os.getenv("TREATMENT_BRANCH", "guard/treatment-log")


def token() -> str | None:
    return os.getenv("TREATMENT_GITHUB_TOKEN")


def path(year: int, name: str = "treatments.json") -> str:
    return f"src/app/indonesia/{year}/treatment/{name}"


def plan(files: dict[int, list | None], rows: list[dict]) -> dict[int, list]:
    out = {}
    for year in sorted({int(r["TreatmentDate"][:4]) for r in rows}):
        old = files.get(year) or []
        new = corrections.merge(old, [r for r in rows if int(r["TreatmentDate"][:4]) == year])
        if len(new) != len(old):
            out[year] = new
    return out


def title(today: date) -> str:
    monday = today - timedelta(days=today.weekday())
    return f"Treatment log: week of {monday.day} {monday:%b %Y}"


def _cell(v) -> str:
    return str(v).replace("|", "\\|").replace("\n", " ")


def body(rows: list[dict], missing: list[int]) -> str:
    counts = ", ".join(f"{n} {item.lower()}" for item, n in Counter(r["Item"] for r in rows).most_common())
    lines = [f"Data corrections recorded in Sectors Guard and marked public: {counts}.", "",
             "| Date | Item | Particulars | Before | After |", "|---|---|---|---|---|",
             *(f"| {r['TreatmentDate']} | {r['Item']} | {_cell(r['Particulars'])} | {_cell(r['Pre-intervention'])} "
               f"| {_cell(r['Post-intervention'])} |" for r in rows), ""]
    lines += [f"> **No page for {y} yet:** add `{path(y, 'page.tsx')}` before merging." for y in missing]
    lines += ["This branch is rebuilt from `staging` every week. Change or hide a row in Guard, not here."]
    return "\n".join(lines)


def _read(gh, p: str, ref: str) -> list | None:
    found = gh.get(f"/repos/{REPO}/contents/{p}", ref=ref)
    return json.loads(base64.b64decode(found["content"]).decode("utf-8")) if found else None


def _commit(gh, base_sha: str, changes: dict[int, list], message: str) -> str:
    tree = gh.get(f"/repos/{REPO}/git/commits/{base_sha}")["tree"]["sha"]
    entries = [{"path": path(y), "mode": "100644", "type": "blob",
                "content": json.dumps(data, indent=2, ensure_ascii=False) + "\n"} for y, data in changes.items()]
    new_tree = gh.send("POST", f"/repos/{REPO}/git/trees", {"base_tree": tree, "tree": entries})["sha"]
    return gh.send("POST", f"/repos/{REPO}/git/commits",
                   {"message": message, "tree": new_tree, "parents": [base_sha]})["sha"]


def publish(db, gh, now: datetime, dry_run: bool = False) -> str:
    pending = corrections.pending(db)
    rows = [corrections.to_row(c) for c in pending]
    base_sha = gh.get(f"/repos/{REPO}/git/ref/heads/{BASE}")["object"]["sha"]
    files = {y: _read(gh, path(y), base_sha) for y in sorted({int(r["TreatmentDate"][:4]) for r in rows})}
    have = {r.get("Ref") for data in files.values() for r in data or []}
    fresh = [r for r in rows if r["Ref"] not in have]
    changes = plan(files, fresh)
    missing = [y for y in changes if not gh.get(f"/repos/{REPO}/contents/{path(y, 'page.tsx')}", ref=base_sha)]
    open_prs = gh.get(f"/repos/{REPO}/pulls", head=f"{REPO.split('/')[0]}:{BRANCH}", base=BASE, state="open") or []
    pr = open_prs[0] if open_prs else None
    head, text = title(now.astimezone(WIB).date()), body(fresh, missing)
    if dry_run:
        return f"{head}\n{len(fresh)} new rows in {sorted(changes)}; open PR: {pr and pr['html_url']}\n\n{text}"
    unlink = {"exported_at": None, "exported_ref": None}
    if not changes:
        if pr:
            gh.send("PATCH", f"/repos/{REPO}/pulls/{pr['number']}", {"state": "closed"})
            db.table("guard_correction").update(unlink).eq("exported_ref", pr["html_url"]).execute()
        return "nothing new" + (f"; closed {pr['html_url']}" if pr else "")
    sha = _commit(gh, base_sha, changes, f"{head} ({len(fresh)} rows)")
    if gh.get(f"/repos/{REPO}/git/ref/heads/{BRANCH}"):
        gh.send("PATCH", f"/repos/{REPO}/git/refs/heads/{BRANCH}", {"sha": sha, "force": True})
    else:
        gh.send("POST", f"/repos/{REPO}/git/refs", {"ref": f"refs/heads/{BRANCH}", "sha": sha})
    if pr:
        url = gh.send("PATCH", f"/repos/{REPO}/pulls/{pr['number']}", {"title": head, "body": text})["html_url"]
    else:
        url = gh.send("POST", f"/repos/{REPO}/pulls", {"title": head, "head": BRANCH, "base": BASE, "body": text})[
            "html_url"]
    ids = [int(r["Ref"].split(":")[1]) for r in fresh]
    db.table("guard_correction").update({"exported_at": now.isoformat(), "exported_ref": url}).in_("id", ids).execute()
    db.table("guard_correction").update(unlink).eq("exported_ref", url).not_.in_("id", ids).execute()
    return f"{len(fresh)} new rows in {url}"

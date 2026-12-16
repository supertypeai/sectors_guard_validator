import argparse
import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path

from ..database.connection import get_supabase_client
from . import layer2, treatment_pr
from .github_actions import GitHub
from .registry import TARGETS
from .runner import run_due, run_target


async def run(db, args) -> int:
    now = datetime.fromisoformat(args.at) if args.at else None
    store = not args.dry_run
    if args.due:
        results = await run_due(db, now, store)
    else:
        results = [await run_target(db, TARGETS[name], now, store, full=args.sweep) for name in args.targets]
    for r in results:
        print(json.dumps({k: r[k] for k in ("table_name", "status", "checks", "anomalies")}, default=str, indent=2))
    return 1 if any(r["status"] == "error" for r in results) else 0


def layer2_export(db, args) -> int:
    if not args.force and layer2.recently_passed(db, datetime.now(timezone.utc)):
        print("layer2 already passed in the last 20h; skipping")
        return 0
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(layer2.export(db), default=str, indent=1), encoding="utf-8")
    return 0


def layer2_ingest(db, args) -> int:
    exported = json.loads(Path(args.input).read_text(encoding="utf-8"))
    try:
        notes = json.loads(Path(args.notes).read_text(encoding="utf-8"))
        print(f"stored {layer2.ingest(db, notes, exported, args.model)} notes")
    except (OSError, ValueError) as e:
        print(f"layer2 ingest failed: {e}")
        return 1
    return 0


def layer2_fail(db, args) -> int:
    layer2.fail(db, args.reason)
    return 0


def treatment(db, args) -> int:
    if not treatment_pr.token():
        print("TREATMENT_GITHUB_TOKEN is not set")
        return 1
    with GitHub(treatment_pr.token()) as gh:
        print(treatment_pr.publish(db, gh, datetime.now(timezone.utc), args.dry_run))
    return 0


if __name__ == "__main__":
    p = argparse.ArgumentParser(prog="python -m app.guard")
    sub = p.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run")
    r.add_argument("targets", nargs="*")
    r.add_argument("--due", action="store_true")
    r.add_argument("--at", help="ISO timestamp with offset, to replay a past moment")
    r.add_argument("--dry-run", action="store_true", help="run checks without storing results")
    r.add_argument("--sweep", action="store_true", help="read each target's full sweep window")
    e = sub.add_parser("layer2-export")
    e.add_argument("--out", required=True)
    e.add_argument("--force", action="store_true", help="export even if layer2 passed in the last 20h")
    i = sub.add_parser("layer2-ingest")
    i.add_argument("--input", required=True)
    i.add_argument("--notes", required=True)
    i.add_argument("--model", required=True)
    f = sub.add_parser("layer2-fail")
    f.add_argument("--reason", required=True)
    t = sub.add_parser("treatment-pr")
    t.add_argument("--dry-run", action="store_true", help="print the PR without writing to GitHub or the database")
    args = p.parse_args()
    db = get_supabase_client()
    if args.command == "run":
        unknown = [t for t in args.targets if t not in TARGETS]
        if unknown or not (args.due or args.targets):
            p.error(f"give --due or targets from {list(TARGETS)}; unknown: {unknown}")
        raise SystemExit(asyncio.run(run(db, args)))
    raise SystemExit({"layer2-export": layer2_export, "layer2-ingest": layer2_ingest,
                      "layer2-fail": layer2_fail, "treatment-pr": treatment}[args.command](db, args))

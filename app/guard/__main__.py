import argparse
import asyncio
import json
from datetime import datetime

from ..database.connection import get_supabase_client
from .registry import TARGETS
from .runner import run_due, run_target


async def main(args) -> int:
    db = get_supabase_client()
    now = datetime.fromisoformat(args.at) if args.at else None
    store = not args.dry_run
    if args.due:
        results = await run_due(db, now, store)
    else:
        results = [await run_target(db, TARGETS[name], now, store, full=args.sweep) for name in args.targets]
    for r in results:
        print(json.dumps({k: r[k] for k in ("table_name", "status", "checks", "anomalies")}, default=str, indent=2))
    return 1 if any(r["status"] == "error" for r in results) else 0


if __name__ == "__main__":
    p = argparse.ArgumentParser(prog="python -m app.guard")
    p.add_argument("command", choices=["run"])
    p.add_argument("targets", nargs="*")
    p.add_argument("--due", action="store_true")
    p.add_argument("--at", help="ISO timestamp with offset, to replay a past moment")
    p.add_argument("--dry-run", action="store_true", help="run checks without storing results")
    p.add_argument("--sweep", action="store_true", help="read each target's full sweep window")
    args = p.parse_args()
    unknown = [t for t in args.targets if t not in TARGETS]
    if unknown or not (args.due or args.targets):
        p.error(f"give --due or targets from {list(TARGETS)}; unknown: {unknown}")
    raise SystemExit(asyncio.run(main(args)))

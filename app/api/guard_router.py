from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, BackgroundTasks, HTTPException
from pydantic import BaseModel

from ..database.connection import get_supabase_client
from ..guard.core import WIB
from ..guard.registry import LEGACY_SETTINGS, TARGETS
from ..guard.runner import run_due, run_target
from ..guard.settings import SettingsStore

guard_router = APIRouter()


class RunRequest(BaseModel):
    targets: list[str]


@guard_router.post("/run")
async def run(req: RunRequest):
    unknown = [n for n in req.targets if n not in TARGETS]
    if unknown:
        raise HTTPException(404, f"unknown targets: {unknown}")
    db = get_supabase_client()
    return {"results": [await run_target(db, TARGETS[n]) for n in req.targets]}


async def _tick():
    await run_due(get_supabase_client())


@guard_router.post("/tick", status_code=202)
async def tick(background: BackgroundTasks):
    background.add_task(_tick)
    return {"accepted": True, "hour_wib": datetime.now(timezone.utc).astimezone(WIB).hour}


def _settings_view(store: SettingsStore, target: str, check: str, spec: dict) -> dict:
    values = store.resolve(target, check, spec)
    return {name: {**s.spec(), "value": values[name]} for name, s in spec.items()}


@guard_router.get("/manifest")
def manifest():
    store = SettingsStore.load(get_supabase_client())
    targets = [{"name": t.name, "tier": t.tier, "owner": t.owner, "hours_wib": list(t.hours_wib),
                "description": t.description,
                "checks": [{"name": c.name, "settings": _settings_view(store, t.name, c.name, c.settings)}
                           for c in t.checks]}
               for t in TARGETS.values()]
    legacy = [{"target": t, "check": c, "settings": _settings_view(store, t, c, spec)}
              for (t, c), spec in LEGACY_SETTINGS.items()]
    return {"targets": targets, "legacy": legacy}

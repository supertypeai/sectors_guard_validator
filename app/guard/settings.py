from __future__ import annotations

import logging
from datetime import datetime, timezone

from postgrest.types import ReturnMethod

from ..core.fetch import fetch_all
from .registry import specs

logger = logging.getLogger(__name__)


class SettingsStore:
    def __init__(self, rows=()):
        self.values = {(r["target"], r["check_name"], r["name"]): r["value"] for r in rows}
        self.used: dict = {}

    @classmethod
    def load(cls, db) -> "SettingsStore":
        try:
            return cls(fetch_all(lambda: db.table("guard_setting").select("target,check_name,name,value"),
                                 order=("target", "check_name", "name")))
        except Exception:
            logger.warning("guard_setting unavailable; using defaults", exc_info=True)
            return cls()

    def resolve(self, target: str, check: str, spec: dict) -> dict:
        out = {}
        for name, setting in spec.items():
            raw = self.values.get((target, check, name), setting.default)
            try:
                out[name] = setting.coerce(raw)
            except (TypeError, ValueError):
                logger.warning("bad stored setting %s/%s/%s=%r", target, check, name, raw)
                out[name] = setting.default
        self.used[f"{target}/{check}"] = out
        return out

    def get(self, target: str, check: str) -> dict:
        return self.resolve(target, check, specs()[(target, check)])


def save_setting(db, target: str, check: str, name: str, value, actor: str) -> dict:
    spec = specs().get((target, check), {}).get(name)
    if spec is None:
        raise KeyError(f"{target}/{check}.{name}")
    new = spec.coerce(value)
    key = {"target": target, "check_name": check, "name": name}
    old = db.table("guard_setting").select("value").match(key).limit(1).execute().data
    db.table("guard_setting").upsert({**key, "value": new, "updated_by": actor,
                                      "updated_at": datetime.now(timezone.utc).isoformat()},
                                     on_conflict="target,check_name,name", returning=ReturnMethod.minimal).execute()
    db.table("guard_setting_audit").insert({**key, "old_value": old[0]["value"] if old else None,
                                            "new_value": new, "actor": actor},
                                           returning=ReturnMethod.minimal).execute()
    return {**key, "value": new}

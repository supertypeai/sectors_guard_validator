from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

from ..core.severity import FAIL, WARN, legacy_status, to_legacy
from ..database.connection import get_supabase_client


class GroupGuard:
    """Whole-table guard: runs named check groups, each adding FAIL/WARN findings. Read-only."""

    TABLE_NAME: str
    GROUPS: Dict[str, Callable[["GroupGuard"], None]]

    def __init__(self):
        self.supabase = get_supabase_client()
        self.findings: List[Dict[str, Any]] = []
        self.passes: List[Dict[str, Any]] = []

    def _add(self, severity: str, group: str, check: str, message: str):
        self.findings.append({"severity": severity, "group": group, "check": check, "message": message})

    def _ok(self, group: str, check: str, note: str = ""):
        self.passes.append({"group": group, "check": check, "note": note})

    def _fetch_all(self, table: str, columns: str = "*") -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        offset, page_size = 0, 1000
        while True:
            page = self.supabase.table(table).select(columns).range(offset, offset + page_size - 1).execute().data or []
            rows.extend(page)
            if len(page) < page_size:
                return rows
            offset += page_size

    async def validate(self, only: Optional[List[str]] = None) -> Dict[str, Any]:
        selected = only or list(self.GROUPS)
        now = datetime.now(timezone.utc).isoformat()
        unknown = [g for g in selected if g not in self.GROUPS]
        if unknown:
            return {
                "table_name": self.TABLE_NAME,
                "status": "error",
                "error": f"unknown group(s): {unknown}. Known: {list(self.GROUPS)}",
                "validation_timestamp": now,
            }

        self.findings, self.passes = [], []
        for name in selected:
            try:
                self.GROUPS[name](self)
            except Exception as exc:
                self._add(FAIL, name, "check crashed", f"{type(exc).__name__}: {exc}")

        fails = sum(f["severity"] == FAIL for f in self.findings)
        warns = sum(f["severity"] == WARN for f in self.findings)
        return {
            "table_name": self.TABLE_NAME,
            "validation_timestamp": now,
            "groups_checked": selected,
            "total_rows": len(self.passes) + len(self.findings),
            "anomalies_count": fails,
            "warnings_count": warns,
            "anomalies": [
                {"type": f"{f['group']}.{f['check']}", "message": f["message"], "severity": to_legacy(f["severity"])}
                for f in self.findings
            ],
            "status": legacy_status(fails, warns),
            "validations_performed": selected,
        }

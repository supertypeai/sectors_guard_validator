from __future__ import annotations

FAIL, WARN, INFO = "FAIL", "WARN", "INFO"

_FROM_LEGACY = {"flagged": FAIL, "fail": FAIL, "error": FAIL, "warning": WARN, "warn": WARN}
_TO_LEGACY = {FAIL: "flagged", WARN: "warning", INFO: "info"}
_RUN_STATUS = {"success": "PASS", "flagged": "FAIL", "warning": "WARN", "error": "ERROR"}


def from_legacy(value) -> str:
    return _FROM_LEGACY.get(str(value or "").lower(), INFO)


def to_legacy(sev: str) -> str:
    return _TO_LEGACY.get(sev, "info")


def legacy_status(fails: int, warns: int) -> str:
    return "flagged" if fails else ("warning" if warns else "success")


def run_status(legacy: str) -> str:
    return _RUN_STATUS.get(legacy, "ERROR")

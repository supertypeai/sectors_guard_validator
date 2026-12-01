import json
import pathlib

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
WF = yaml.safe_load((ROOT / ".github/workflows/data-validation.yml").read_text(encoding="utf-8"))
ON = WF.get("on", WF.get(True))
MAPPING = json.loads((ROOT / "config/schedules.json").read_text(encoding="utf-8"))
MAPPED = {t for targets in MAPPING.values() for t in targets.split(",")}


def test_workflow_crons_match_schedule_map():
    assert sorted(s["cron"] for s in ON["schedule"]) == sorted(MAPPING)


def test_dispatch_options_match_schedule_map():
    options = set(ON["workflow_dispatch"]["inputs"]["validation_type"]["options"]) - {"all"}
    assert options == MAPPED


def test_every_target_has_a_route():
    from app.api.routes import GUARD_VALIDATORS
    from app.validators.idx_financial_validator import IDXFinancialValidator
    known = set(IDXFinancialValidator().idx_tables) | set(GUARD_VALIDATORS) | {
        "sgx-reit-guard", "sgx-agm-guard", "rpc-functions"}
    assert MAPPED <= known, MAPPED - known

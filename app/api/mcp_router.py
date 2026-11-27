from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import date
from typing import Callable, Literal

from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ValidationError

from ..config import settings
from ..guard.layer2 import LABELS
from . import guard_router as gr

logger = logging.getLogger(__name__)
mcp_router = APIRouter()

VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
INSTRUCTIONS = (
    "Sectors Guard runs data-quality checks on IDX market data and tracks what they find. "
    "Start with guard_overview, then list_finding_groups to see where findings cluster and list_findings to read them. "
    "Findings are identified by fingerprint. Write tools change shared team state and are logged in Activity under "
    "'<actor> via Claude': pass the name of the person you are acting for, and confirm with them before bulk changes."
)

View = Literal["attention", "open", "acknowledged", "snoozed", "resolved"]
Severity = Literal["FAIL", "WARN", "INFO"]


class NoArgs(BaseModel):
    pass


class FindingScope(BaseModel):
    view: View = Field("attention", description="attention = open/regressed and not snoozed; resolved = last 7 days")
    severity: list[Severity] = []
    target: list[str] = Field([], description="Target names, e.g. idx_daily_data")
    check: str | None = None
    q: str = Field("", description="Matches message text, symbol, or an exact fingerprint")


class Groups(FindingScope):
    by: Literal["check", "target"] = "check"


class Findings(FindingScope):
    sort: Literal["newest", "oldest", "recent"] = "newest"
    limit: int = Field(25, ge=1, le=100)
    offset: int = Field(0, ge=0)


class Fingerprint(BaseModel):
    fingerprint: str


class Runs(BaseModel):
    target: list[str] = []
    status: list[Literal["PASS", "FAIL", "WARN", "ERROR"]] = []
    limit: int = Field(20, ge=1, le=100)
    offset: int = Field(0, ge=0)


class RunId(BaseModel):
    run_id: int


class Checks(BaseModel):
    target: str | None = Field(None, description="One target; omit to list every target and the legacy validators")


class Preview(BaseModel):
    target: str
    check: str
    match: dict = Field(description="Finding key fields to match, e.g. {\"symbol\": \"BBCA.JK\"}")


class ActivityQuery(BaseModel):
    actor: list[str] = []
    action: list[str] = Field([], description="ack, snooze, resolve, reopen, label, setting, run, exception_add, exception_delete")
    target: list[str] = []
    since: str | None = Field(None, description="ISO timestamp, e.g. 2026-11-20T00:00:00+07:00")
    q: str = ""
    limit: int = Field(25, ge=1, le=100)
    offset: int = Field(0, ge=0)


class Write(BaseModel):
    actor: str = Field(min_length=1, description="Name of the person you are acting for")

    @property
    def who(self) -> str:
        return f"{self.actor.strip()} via Claude"


class UpdateFindings(Write):
    action: Literal["ack", "snooze", "resolve", "reopen"]
    fingerprints: list[str] = Field(min_length=1, max_length=500)
    note: str = Field("", description="Optional for ack/resolve; required reason for snooze")
    days: int = Field(7, ge=1, le=30, description="Snooze length")


class AddException(Write):
    target: str
    check: str
    match: dict = Field(description="Finding key fields to match, e.g. {\"symbol\": \"CRAB.JK\"}")
    reason: str
    expires: date = Field(description="End date, within two years")


class ExceptionId(Write):
    exception_id: int


class ChangeSetting(Write):
    target: str
    check: str
    name: str = Field(description="Setting name from list_checks, e.g. enabled, severity, or a threshold")
    value: bool | int | float | str


class LabelNote(Write):
    note_id: int
    label: Literal[LABELS]


def _csv(values: list) -> str | None:
    return ",".join(values) or None


def _checks(a: Checks) -> dict:
    m = gr.manifest()
    if a.target is None:
        return m
    found = [t for t in m["targets"] if t["name"] == a.target]
    if not found:
        raise HTTPException(404, f"unknown target {a.target}")
    return found[0]


@dataclass(frozen=True)
class Tool:
    name: str
    description: str
    model: type[BaseModel]
    run: Callable
    read_only: bool = True
    destructive: bool = False

    def spec(self) -> dict:
        schema = self.model.model_json_schema()
        schema.pop("title", None)
        return {"name": self.name, "description": self.description, "inputSchema": schema,
                "annotations": {"readOnlyHint": self.read_only, "destructiveHint": self.destructive,
                                "idempotentHint": self.read_only, "openWorldHint": False}}


TOOLS = {t.name: t for t in (
    Tool("guard_overview", "Overall status, attention KPIs, per-target last run and open counts, exceptions, "
         "and the next 24 h of scheduled runs.", NoArgs, lambda a: gr.overview()),
    Tool("list_finding_groups", "Findings counted per target/check (or per target) for a view and filters, plus "
         "per-view totals and filter facets. Best first step before reading findings.", Groups,
         lambda a: gr.finding_groups(a.view, _csv(a.severity), _csv(a.target), a.check, a.q, a.by)),
    Tool("list_findings", "Findings with message, key, period, state, timestamps and Claude's latest note. "
         "Paginate with limit/offset; total is returned.", Findings,
         lambda a: gr.findings(a.view, _csv(a.severity), _csv(a.target), a.check, a.q, a.sort, a.limit, a.offset)),
    Tool("get_finding", "One finding with all notes, the runs it was seen in, and its event history.", Fingerprint,
         lambda a: gr.finding(a.fingerprint)),
    Tool("list_runs", "Check runs, newest first.", Runs,
         lambda a: gr.runs(_csv(a.target), _csv(a.status), a.limit, a.offset)),
    Tool("get_run", "One run with per-check status, rows scanned, duration and errors.", RunId,
         lambda a: gr.run_detail(a.run_id)),
    Tool("list_checks", "Targets with schedule, owner, upstream and every check's current settings "
         "(value, default, type, min/max, choices).", Checks, _checks),
    Tool("list_exceptions", "Exceptions (findings marked expected) with the number of open findings each hides.",
         NoArgs, lambda a: gr.exceptions()),
    Tool("preview_exception", "How many open findings an exception with this match would hide.", Preview,
         lambda a: gr.preview_exception(a.target, a.check, json.dumps(a.match))),
    Tool("list_activity", "Audit log of acknowledgements, snoozes, settings changes, exceptions and runs.",
         ActivityQuery,
         lambda a: gr.activity(_csv(a.actor), _csv(a.action), _csv(a.target), a.since, a.q, a.limit, a.offset)),
    Tool("update_findings", "Acknowledge, snooze, resolve or reopen findings by fingerprint.", UpdateFindings,
         lambda a: gr.bulk(gr.Bulk(actor=a.who, action=a.action, fingerprints=a.fingerprints, note=a.note,
                                   days=a.days)), read_only=False),
    Tool("add_exception", "Mark matching findings as expected until a date, so runs stop reporting them.",
         AddException, lambda a: gr.add_exception(gr.ExceptionIn(actor=a.who, target=a.target, check=a.check,
                                                                 match=a.match, reason=a.reason, expires=a.expires)),
         read_only=False),
    Tool("delete_exception", "Delete an exception; its findings are reported again from the next run.", ExceptionId,
         lambda a: gr.delete_exception(a.exception_id, gr.Actor(actor=a.who)), read_only=False, destructive=True),
    Tool("change_setting", "Change one check setting (enable/disable, severity, threshold). Takes effect next run.",
         ChangeSetting, lambda a: gr.put_setting(gr.SettingChange(actor=a.who, target=a.target, check=a.check,
                                                                  name=a.name, value=a.value)),
         read_only=False, destructive=True),
    Tool("label_note", "Record a person's verdict on Claude's note for a finding.", LabelNote,
         lambda a: gr.review_note(a.note_id, gr.Review(actor=a.who, label=a.label)), read_only=False),
)}


def _text(payload, error: bool = False) -> dict:
    text = payload if isinstance(payload, str) else json.dumps(payload, default=str, ensure_ascii=False)
    return {"content": [{"type": "text", "text": text}], "isError": error}


async def _call(params: dict) -> dict:
    tool = TOOLS.get(params.get("name"))
    if tool is None:
        raise LookupError(f"unknown tool {params.get('name')!r}")
    try:
        args = tool.model.model_validate(params.get("arguments") or {})
        return _text(await run_in_threadpool(tool.run, args))
    except ValidationError as e:
        return _text("; ".join(f"{'.'.join(map(str, x['loc'])) or 'arguments'}: {x['msg']}" for x in e.errors()), True)
    except HTTPException as e:
        return _text(e.detail if isinstance(e.detail, str) else json.dumps(e.detail, default=str), True)
    except Exception:
        logger.exception("mcp tool %s failed", tool.name)
        return _text(f"{tool.name} failed on the server", True)


def _initialize(params: dict) -> dict:
    asked = params.get("protocolVersion")
    return {"protocolVersion": asked if asked in VERSIONS else VERSIONS[0],
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "sectors-guard", "title": "Sectors Guard", "version": "1.0.0"},
            "instructions": INSTRUCTIONS}


def _error(id_, code: int, message: str, status: int = 200) -> JSONResponse:
    return JSONResponse({"jsonrpc": "2.0", "id": id_, "error": {"code": code, "message": message}}, status_code=status)


@mcp_router.post("/mcp")
async def mcp(request: Request):
    origin = request.headers.get("origin")
    if origin and origin not in settings.cors_origins:
        return _error(None, -32600, "origin not allowed", 403)
    try:
        msg = await request.json()
    except ValueError:
        return _error(None, -32700, "parse error", 400)
    if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0" or not isinstance(msg.get("method"), str):
        return _error(None, -32600, "expected a single JSON-RPC request", 400)
    if "id" not in msg:
        return Response(status_code=202)
    method, params = msg["method"], msg.get("params") or {}
    if method == "initialize":
        result = _initialize(params)
    elif method == "ping":
        result = {}
    elif method == "tools/list":
        result = {"tools": [t.spec() for t in TOOLS.values()]}
    elif method == "tools/call":
        try:
            result = await _call(params)
        except LookupError as e:
            return _error(msg["id"], -32602, str(e))
    else:
        return _error(msg["id"], -32601, f"method not found: {method}")
    return JSONResponse({"jsonrpc": "2.0", "id": msg["id"], "result": result})


@mcp_router.api_route("/mcp", methods=["GET", "DELETE"])
def mcp_no_stream():
    return Response(status_code=405, headers={"Allow": "POST"})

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
from ..core.fingerprint import KEY_FIELDS
from ..guard import corrections, events, views
from ..guard.actions import GENERAL
from ..guard.layer2 import LABELS
from . import guard_router as gr

logger = logging.getLogger(__name__)
mcp_router = APIRouter()

VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
INSTRUCTIONS = """Sectors Guard runs scheduled data-quality checks on IDX/SGX market data (targets -> checks -> findings) \
and is the team's shared queue for data problems. Treat it as a shared notebook between people and agents.

Orient: whats_changed (pass the next_since you got last time to continue where the previous agent stopped), then \
triage_queue or guard_overview. Read before you act: get_finding shows notes, history, comments and related findings \
for the same symbol; query_source pulls the underlying rows a check read so you can verify a finding.

Act: update_findings / update_findings_matching (ack, snooze with a reason, resolve, reopen). Every write returns an \
event_id; undo_action reverts it if nothing changed since. When the data itself was fixed, resolve with a \
correction (before, after, source) so it reaches the public treatment log; list_corrections shows them. Whenever you or the person you work with notice data that \
looks wrong, offer to file it with report_issue (include the symbol, period and evidence); reports land in the team \
inbox, which you can read and work with the inbox tool. \
Leave context for whoever comes next with add_comment on the finding or target: what you checked, what you concluded, \
what is still open. Writes are shared team state: pass the name of the person you act for as actor, and confirm with \
them before bulk changes, exceptions or settings changes. Running checks is not available here."""

View = Literal["attention", "open", "acknowledged", "snoozed", "resolved"]
Severity = Literal["FAIL", "WARN", "INFO"]
Action = Literal["ack", "snooze", "resolve", "reopen"]
KEY_HINT = f"Finding key fields ({', '.join(KEY_FIELDS)}), e.g. {{\"symbol\": \"BBCA.JK\"}}"


class NoArgs(BaseModel):
    pass


class Scope(BaseModel):
    view: View = Field("attention", description="attention = open/regressed, not snoozed; resolved = last 7 days")
    severity: list[Severity] = []
    target: list[str] = Field([], description="Target names from list_checks, e.g. idx_trading")
    check: str | None = None
    q: str = Field("", description="Matches message text, key symbol, or an exact fingerprint")
    source: Literal["checks", "reported", "all"] = Field(
        "checks", description="checks = findings from checks; reported = issues people filed (also see inbox)")


class Groups(Scope):
    by: Literal["check", "target"] = "check"


class Findings(Scope):
    sort: Literal["newest", "oldest", "recent"] = "newest"
    limit: int = Field(25, ge=1, le=100)
    offset: int = Field(0, ge=0)


class Since(BaseModel):
    since: str | None = Field(None, description="ISO timestamp; use next_since from the previous call to continue")
    hours: int = Field(24, ge=1, le=720, description="Used when since is omitted")


class Inbox(BaseModel):
    box: Literal["new", "in_progress", "snoozed", "done", "all"] = Field(
        "new", description="new = nobody has taken it; in_progress = acknowledged, ack_by is who took it")
    mine: str | None = Field(None, description="A person's name: only issues they reported or took")
    q: str = Field("", description="Matches message, details, target or key")
    limit: int = Field(20, ge=1, le=100)
    offset: int = Field(0, ge=0)


class Triage(BaseModel):
    groups: int = Field(10, ge=1, le=30)
    samples: int = Field(3, ge=1, le=10)
    severity: list[Severity] = []
    target: list[str] = []


class Fingerprint(BaseModel):
    fingerprint: str


class TargetName(BaseModel):
    target: str


class Runs(BaseModel):
    target: list[str] = []
    status: list[Literal["PASS", "FAIL", "WARN", "ERROR"]] = []
    limit: int = Field(20, ge=1, le=100)
    offset: int = Field(0, ge=0)


class RunId(BaseModel):
    run_id: int


class Checks(BaseModel):
    target: str | None = Field(None, description="One target; omit for every target and the legacy validators")


class Preview(BaseModel):
    target: str
    check: str
    match: dict = Field(description=KEY_HINT)


class ActivityQuery(BaseModel):
    actor: list[str] = []
    action: list[str] = Field([], description="ack, snooze, resolve, reopen, undo, label, setting, run, comment, "
                                              "report, exception_add, exception_delete")
    target: list[str] = []
    fingerprint: str | None = None
    via: Literal["mcp", "ui"] | None = Field(None, description="mcp = made through this server")
    since: str | None = Field(None, description="ISO timestamp")
    q: str = ""
    limit: int = Field(25, ge=1, le=100)
    offset: int = Field(0, ge=0)


class Source(BaseModel):
    table: str = Field(description="A table some check reads; see list_checks reads or the error message")
    columns: list[str] = Field([], description="Defaults to the columns the checks read")
    where: dict = Field({}, description="Equality filters, e.g. {\"symbol\": \"BBCA.JK\"}")
    date_column: str | None = None
    date_from: str | None = Field(None, description="Inclusive, YYYY-MM-DD")
    date_to: str | None = Field(None, description="Inclusive, YYYY-MM-DD")
    limit: int = Field(50, ge=1, le=200)


class Write(BaseModel):
    actor: str = Field(min_length=1, description="Name of the person you are acting for")


class Correction(BaseModel):
    item: Literal[corrections.ITEMS]
    particulars: str = Field(min_length=1, max_length=300, description="What was wrong, e.g. 'Transaction duplicated'")
    pre_value: str = Field(min_length=1, max_length=300, description="Value before the fix, as shown publicly")
    post_value: str = Field(min_length=1, max_length=300, description="Value after the fix")
    source: str | None = Field(None, description="http(s) link to the filing or page that shows the right value")
    treatment_date: date | None = Field(None, description="Day the data was fixed; defaults to today")
    public: bool = Field(True, description="Show it on the public treatment log on sectors.app")
    market: Literal[corrections.MARKETS] | None = Field(None, description="Only for 'general' findings")


class UpdateFindings(Write):
    action: Action
    fingerprints: list[str] = Field(min_length=1, max_length=500)
    note: str = Field("", description="Optional for ack/resolve; required reason for snooze")
    days: int = Field(7, ge=1, le=30, description="Snooze length")
    correction: Correction | None = Field(
        None, description="With resolve only, when the data itself was fixed: records it for the public treatment "
                          "log. All fingerprints must be from one check. Never put people's names in it.")


class CorrectionQuery(BaseModel):
    market: Literal[corrections.MARKETS] | None = None
    visibility: Literal["public", "hidden", "all"] = "all"
    q: str = Field("", description="Matches item, particulars, values or who entered it")
    limit: int = Field(25, ge=1, le=100)
    offset: int = Field(0, ge=0)


class CorrectionEdit(BaseModel):
    id: int
    public: bool | None = Field(None, description="false hides it from the public log")
    particulars: str | None = None
    pre_value: str | None = None
    post_value: str | None = None
    source: str | None = None


class UpdateMatching(Write, Scope):
    action: Action
    note: str = ""
    days: int = Field(7, ge=1, le=30)
    expected_count: int | None = Field(None, description="Omit to preview. To apply, pass the count from the preview")


class EventId(Write):
    event_id: int


class Comment(Write):
    text: str = Field(min_length=1, description="What you checked, concluded, or what is still open")
    fingerprint: str | None = Field(None, description="Comment on a finding")
    target: str | None = Field(None, description=f"Or on a target (or '{GENERAL}')")
    check: str | None = None


class Report(Write):
    target: str = Field(description=f"Target the problem belongs to, or '{GENERAL}'")
    message: str = Field(description="One line, like a finding message: what is wrong, where")
    severity: Severity = "WARN"
    key: dict = Field({}, description=KEY_HINT + "; makes repeat reports of the same thing collapse into one")
    period: str | None = Field(None, description="e.g. 2026-11-26 or 2025Q3")
    details: str = Field("", description="Evidence and context for whoever picks this up")


class AddException(Write):
    target: str
    check: str
    match: dict = Field(description=KEY_HINT)
    reason: str
    expires: date = Field(description="End date, within two years")


class ExceptionId(Write):
    exception_id: str


class ChangeSetting(Write):
    target: str
    check: str
    name: str = Field(description="Setting name from list_checks, e.g. enabled, severity, or a threshold")
    value: bool | int | float | str


class LabelNote(Write):
    fingerprint: str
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


def _triage(a: Triage) -> dict:
    g = gr.finding_groups("attention", _csv(a.severity), _csv(a.target), None, "", "check")
    for group in g["groups"][:a.groups]:
        rows = gr.findings("attention", _csv(a.severity), group["target"], group["check_name"], "", "newest",
                           a.samples, 0)["findings"]
        group["samples"] = [{k: f.get(k) for k in ("fingerprint", "severity", "state", "message", "key", "period",
                                                   "first_seen", "review")} for f in rows]
    return {"total": g["total"], "views": g["views"], "groups": g["groups"][:a.groups],
            "more_groups": max(0, len(g["groups"]) - a.groups)}


def _health(a: TargetName) -> dict:
    out = gr.target_health(a.target)
    out["checks"] = _checks(Checks(target=a.target))["checks"]
    return out


def _matching(a: UpdateMatching) -> dict:
    page = gr.findings(a.view, _csv(a.severity), _csv(a.target), a.check, a.q, "newest", 200, 0, a.source)
    fps = [f["fingerprint"] for f in page["findings"]]
    while len(fps) < min(page["total"], 500):
        more = gr.findings(a.view, _csv(a.severity), _csv(a.target), a.check, a.q, "newest", 200, len(fps), a.source)
        if not more["findings"]:
            break
        fps += [f["fingerprint"] for f in more["findings"]]
    total = page["total"]
    if total > 500:
        raise HTTPException(422, f"{total} findings match; narrow the filters to 500 or fewer")
    if a.expected_count != total:
        return {"applied": False, "matching": total, "sample": [{k: f[k] for k in ("fingerprint", "message")}
                                                               for f in page["findings"][:5]],
                "to_apply": f"call again with expected_count={total}"}
    out = gr.bulk(gr.Bulk(actor=a.actor, action=a.action, fingerprints=fps, note=a.note, days=a.days))
    return {"applied": True, "matching": total, **out}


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
    Tool("whats_changed", "Everything that happened since a time: new, regressed and resolved findings grouped by "
         "target/check with samples, runs by status with failures, and the activity log (who did what, via UI or MCP, "
         "including comments and reports). Returns next_since: pass it next time to continue exactly where you left "
         "off. Start every session here.", Since, lambda a: gr.changes(a.since, a.hours)),
    Tool("triage_queue", "What needs attention now, most severe first: attention groups with sample findings, "
         "states and Claude's notes. Use it to decide what to look at.", Triage, _triage),
    Tool("inbox", "The team inbox of reported issues (from report_issue or the app), most recently active first. "
         "Each item has who reported it and whether via Claude, its details, comment count, the last activity and "
         "who took it (ack_by). Take an item with update_findings action=ack (note = what you will do), close it with "
         "action=resolve, and add_comment along the way.", Inbox,
         lambda a: gr.inbox(a.box, a.mine, a.q, a.limit, a.offset)),
    Tool("guard_overview", "Overall status (red/amber/green), attention KPIs, per-target last run and open counts, "
         "exception counts and the next 24 h of scheduled runs.", NoArgs, lambda a: gr.overview()),
    Tool("list_finding_groups", "Finding counts per target/check (or per target) for a view and filters, plus per-view "
         "totals and filter facets.", Groups,
         lambda a: gr.finding_groups(a.view, _csv(a.severity), _csv(a.target), a.check, a.q, a.by, a.source)),
    Tool("list_findings", "Findings with message, key, period, state, timestamps and Claude's latest note. Search a "
         "ticker across every check with q='BBCA'. Paginate with limit/offset.", Findings,
         lambda a: gr.findings(a.view, _csv(a.severity), _csv(a.target), a.check, a.q, a.sort, a.limit, a.offset,
                               a.source)),
    Tool("get_finding", "One finding with Claude's latest note, how many runs saw it, its full event history "
         "(actions, comments, reports, earlier Claude notes) and other active findings for the same symbol.",
         Fingerprint,
         lambda a: gr.finding(a.fingerprint)),
    Tool("target_health", "One target end to end: schedule and next run, last 10 runs, open findings per check, "
         "exceptions, recent activity, and every check's settings and source tables.", TargetName, _health),
    Tool("list_checks", "Targets with schedule, owner, upstream, and each check's settings (value, default, min/max, "
         "choices) and the tables it reads.", Checks, _checks),
    Tool("query_source", "Read rows from a table a check reads (prices, filings, financials...) to verify a "
         "finding against the data. Read-only, newest first, at most 200 rows.", Source,
         lambda a: gr._guarded(views.source_rows, gr.get_supabase_client(), a.table, a.columns, a.where,
                               a.date_column, a.date_from, a.date_to, a.limit)),
    Tool("list_runs", "Check runs, newest first.", Runs,
         lambda a: gr.runs(_csv(a.target), _csv(a.status), a.limit, a.offset)),
    Tool("get_run", "One run with per-check status, rows scanned, duration and errors.", RunId,
         lambda a: gr.run_detail(a.run_id)),
    Tool("list_exceptions", "Exceptions (findings marked expected) with the number of open findings each hides.",
         NoArgs, lambda a: gr.exceptions()),
    Tool("preview_exception", "How many open findings an exception with this match would hide.", Preview,
         lambda a: gr.preview_exception(a.target, a.check, json.dumps(a.match))),
    Tool("list_activity", "Audit log, newest first. Filter by person, action, target, finding, or via='mcp' for "
         "what agents did.", ActivityQuery,
         lambda a: gr.activity(_csv(a.actor), _csv(a.action), _csv(a.target), a.since, a.q, a.via, a.fingerprint,
                               a.limit, a.offset)),
    Tool("update_findings", "Acknowledge, snooze (reason required), resolve or reopen findings by fingerprint. "
         "Findings already in a state the action doesn't apply to are skipped and listed. Returns event_id for "
         "undo_action.", UpdateFindings,
         lambda a: gr.bulk(gr.Bulk(actor=a.actor, action=a.action, fingerprints=a.fingerprints, note=a.note,
                                   days=a.days,
                                   correction=a.correction and a.correction.model_dump(mode="json",
                                                                                       exclude_none=True))),
         read_only=False),
    Tool("list_corrections", "Data corrections recorded when resolving findings, newest first, with the finding "
         "each came from. Public IDX ones go into the weekly treatment-log PR for sectors.app.", CorrectionQuery,
         lambda a: gr.correction_list(a.market, a.visibility, a.q, a.limit, a.offset)),
    Tool("update_correction", "Hide or show a correction on the public treatment log, or fix its text. Hiding one "
         "already merged into the log does not remove it there.", CorrectionEdit,
         lambda a: gr.edit_correction(a.id, a.model_dump(exclude={"id"}, exclude_none=True)), read_only=False),
    Tool("update_findings_matching", "Apply an action to every finding matching filters (max 500). Two steps: call "
         "without expected_count to preview the count and a sample, then call again with expected_count set to "
         "that count to apply.", UpdateMatching, _matching, read_only=False),
    Tool("undo_action", "Revert an ack/snooze/resolve/reopen by its event_id, restoring each finding's previous "
         "state. Findings changed since then are left alone and listed as skipped.", EventId,
         lambda a: gr.undo_event(a.event_id, gr.Actor(actor=a.actor)), read_only=False),
    Tool("add_comment", "Leave context on a finding or target for the next person or agent: what you checked, what "
         "you found, what's left. Shows in the finding's history and in whats_changed.", Comment,
         lambda a: gr.add_comment(gr.CommentIn(actor=a.actor, text=a.text, fingerprint=a.fingerprint,
                                               target=a.target, check=a.check)), read_only=False),
    Tool("report_issue", "File a problem you noticed that no check caught. It lands in the team inbox as an open "
         "finding (check 'reported'), is never auto-resolved, and repeat reports with the same key collapse into "
         "one (extra details become a comment).", Report,
         lambda a: gr.report_issue(gr.ReportIn(actor=a.actor, target=a.target, message=a.message,
                                               severity=a.severity, key=a.key, period=a.period, details=a.details)),
         read_only=False),
    Tool("add_exception", "Mark matching findings as expected until a date, so runs stop reporting them. Preview "
         "first with preview_exception.", AddException,
         lambda a: gr.add_exception(gr.ExceptionIn(actor=a.actor, target=a.target, check=a.check, match=a.match,
                                                   reason=a.reason, expires=a.expires)), read_only=False),
    Tool("delete_exception", "Delete an exception; its findings are reported again from the next run.", ExceptionId,
         lambda a: gr.delete_exception(a.exception_id, gr.Actor(actor=a.actor)), read_only=False, destructive=True),
    Tool("change_setting", "Change one check setting (enabled, severity, threshold). Takes effect next run. Check "
         "list_checks for type and limits first.", ChangeSetting,
         lambda a: gr.put_setting(gr.SettingChange(actor=a.actor, target=a.target, check=a.check, name=a.name,
                                                   value=a.value)), read_only=False, destructive=True),
    Tool("label_note", "Record a person's verdict on Claude's note for a finding (real_error, expected, "
         "needs_person).", LabelNote,
         lambda a: gr.review_note(a.fingerprint, gr.Review(actor=a.actor, label=a.label)), read_only=False),
)}


@dataclass(frozen=True)
class Prompt:
    name: str
    title: str
    description: str
    text: str
    arguments: tuple = ()

    def spec(self) -> dict:
        return {"name": self.name, "title": self.title, "description": self.description,
                "arguments": [{"name": n, "description": d, "required": True} for n, d in self.arguments]}


PROMPTS = {p.name: p for p in (
    Prompt("daily_triage", "Daily triage", "Catch up on what changed and work the attention queue",
           "Run my Sectors Guard triage. 1) whats_changed for the last 24 h and summarise: new and regressed "
           "findings, failed or errored runs, and what people or agents already did. 2) triage_queue. 3) For the top "
           "groups, open a sample with get_finding and verify against the data with query_source where it helps. "
           "4) Propose concrete actions per group (ack, snooze with reason, resolve, exception, setting change, or "
           "report_issue for something no check caught) and wait for my go-ahead before writing anything. 5) After "
           "acting, add_comment on each finding or target you touched so the next person has context."),
    Prompt("investigate_finding", "Investigate a finding", "Dig into one finding and leave a verdict",
           "Investigate Sectors Guard finding {fingerprint}. Use get_finding (history, comments, related findings for "
           "the same symbol), list_checks for that check's settings and source tables, and query_source to look at "
           "the actual rows around the finding's period. Tell me whether it's a real data error, expected, or needs a "
           "person, with evidence. Then add_comment on the finding with what you checked and concluded. Ask me before "
           "changing its state.", (("fingerprint", "Finding fingerprint"),)),
    Prompt("review_target", "Review a target", "Health check of one target",
           "Review Sectors Guard target {target} with target_health: run history and errors, open findings per "
           "check, exceptions (expired or expiring?), and recent activity. Point out noisy checks, stale exceptions "
           "and anything that looks broken, and suggest fixes. Ask before writing.", (("target", "Target name"),)),
    Prompt("tune_noisy_checks", "Tune noisy checks", "Find checks producing noise and propose setting changes",
           "Find the noisiest Sectors Guard checks: list_finding_groups for the open view, then for the largest "
           "groups sample findings and check list_checks settings. Separate real problems from threshold noise and "
           "propose specific change_setting or add_exception changes with the expected effect (use "
           "preview_exception). Don't apply anything until I confirm."),
    Prompt("work_inbox", "Work the inbox", "Go through reported issues and move each one forward",
           "Go through the Sectors Guard inbox. 1) inbox box='new', and inbox box='in_progress' to see what others "
           "already took. 2) For each new item: get_finding for its history and comments, verify against the data "
           "with query_source where a table is involved, and check related findings. 3) Tell me per item: is it real, "
           "already covered by a check, or a duplicate, and what you propose (take it, resolve with a reason, ask the "
           "reporter something). 4) Only after my go-ahead: update_findings ack (to take it) or resolve, and "
           "add_comment with what you found so the reporter sees it."),
    Prompt("handoff", "Write a handoff", "Leave context for the next person or agent",
           "Summarise what we did in Sectors Guard this session (list_activity via='mcp' since we started, plus what "
           "we discussed). For each target or finding still in progress, add_comment with the current status, what "
           "was ruled out and the next step, so whoever picks it up next can continue."),
)}


def _text(payload, error: bool = False) -> dict:
    text = payload if isinstance(payload, str) else json.dumps(payload, default=str, ensure_ascii=False)
    return {"content": [{"type": "text", "text": text}], "isError": error}


def _run(tool: Tool, args: BaseModel):
    with events.via("mcp"):
        return tool.run(args)


async def _call(params: dict) -> dict:
    tool = TOOLS.get(params.get("name"))
    if tool is None:
        raise LookupError(f"unknown tool {params.get('name')!r}")
    try:
        args = tool.model.model_validate(params.get("arguments") or {})
        return _text(await run_in_threadpool(_run, tool, args))
    except ValidationError as e:
        return _text("; ".join(f"{'.'.join(map(str, x['loc'])) or 'arguments'}: {x['msg']}" for x in e.errors()), True)
    except HTTPException as e:
        return _text(e.detail if isinstance(e.detail, str) else json.dumps(e.detail, default=str), True)
    except Exception:
        logger.exception("mcp tool %s failed", tool.name)
        return _text(f"{tool.name} failed on the server", True)


def _prompt(params: dict) -> dict:
    p = PROMPTS.get(params.get("name"))
    if p is None:
        raise LookupError(f"unknown prompt {params.get('name')!r}")
    args = params.get("arguments") or {}
    missing = [n for n, _ in p.arguments if not args.get(n)]
    if missing:
        raise LookupError(f"missing arguments: {missing}")
    return {"description": p.description,
            "messages": [{"role": "user", "content": {"type": "text", "text": p.text.format(**args)}}]}


def _initialize(params: dict) -> dict:
    asked = params.get("protocolVersion")
    return {"protocolVersion": asked if asked in VERSIONS else VERSIONS[0],
            "capabilities": {"tools": {"listChanged": False}, "prompts": {"listChanged": False}},
            "serverInfo": {"name": "sectors-guard", "title": "Sectors Guard", "version": "1.2.0"},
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
    try:
        if method == "initialize":
            result = _initialize(params)
        elif method == "ping":
            result = {}
        elif method == "tools/list":
            result = {"tools": [t.spec() for t in TOOLS.values()]}
        elif method == "tools/call":
            result = await _call(params)
        elif method == "prompts/list":
            result = {"prompts": [p.spec() for p in PROMPTS.values()]}
        elif method == "prompts/get":
            result = _prompt(params)
        else:
            return _error(msg["id"], -32601, f"method not found: {method}")
    except LookupError as e:
        return _error(msg["id"], -32602, str(e))
    return JSONResponse({"jsonrpc": "2.0", "id": msg["id"], "result": result})


@mcp_router.api_route("/mcp", methods=["GET", "DELETE"])
def mcp_no_stream():
    return Response(status_code=405, headers={"Allow": "POST"})


@mcp_router.get("/api/guard/mcp")
def mcp_info():
    return {"tools": [t.spec() for t in TOOLS.values()], "prompts": [p.spec() for p in PROMPTS.values()],
            "instructions": INSTRUCTIONS}

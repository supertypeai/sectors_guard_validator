from __future__ import annotations

import html
import os
import time
from datetime import datetime, timezone

import boto3
import httpx

from .messages import ALERT, DIGEST, REPORTED, REVIEW, SYSTEM, TEST, Message

LEGACY = "legacy"
TIMEOUT = 10
CACHE_SECONDS = 300
VIABLY_API = "https://api.viably.app/v1"


class SendError(Exception):
    def __init__(self, message: str, retry_after: int | None = None, permanent: bool = False):
        super().__init__(message)
        self.retry_after, self.permanent = retry_after, permanent


def _env(name: str) -> str:
    return (os.getenv(name) or "").strip()


def _secret(name: str, env: str, prefix: str = "") -> dict:
    value = _env(env)
    return {"name": name, "env": env, "set": bool(value),
            "masked": (prefix if value.startswith(prefix) else "") + "•" * 8 if value else None}


def _http_error(r: httpx.Response) -> SendError:
    try:
        detail = str(r.json().get("error") or "")[:300]
    except ValueError:
        detail = ""
    retry = r.headers.get("Retry-After")
    return SendError(f"HTTP {r.status_code}" + (f": {detail}" if detail else ""),
                     int(retry) if retry and retry.isdigit() else None,
                     permanent=r.status_code in (400, 401, 403, 404, 405, 422))


def _post(url: str, token: str | None, body: dict) -> dict:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        r = httpx.post(url, json=body, headers=headers, timeout=TIMEOUT)
    except httpx.HTTPError as e:
        raise SendError(f"{type(e).__name__} while connecting") from None
    if r.status_code >= 300:
        raise _http_error(r)
    try:
        return r.json()
    except ValueError:
        return {}


class Destination:
    name = label = ""
    events: tuple = ()
    secrets: tuple = ()

    def missing(self, event: str, cfg: dict) -> str | None:
        return None

    def connection(self, cfg: dict) -> dict:
        return {"connected": self.missing(TEST, cfg) is None, "detail": self.missing(TEST, cfg)}

    def describe(self, cfg: dict) -> dict:
        return {"label": self.label, "offered": list(self.events), "secrets": [_secret(*s) for s in self.secrets],
                "connection": self.connection(cfg),
                "blocked": {e: why for e in self.events if (why := self.missing(e, cfg))}}

    def send(self, msg: Message, cfg: dict, key: str) -> str | None:
        raise NotImplementedError


class Email(Destination):
    name, label = "email", "Email"
    events = (ALERT, DIGEST, REPORTED, REVIEW, SYSTEM, LEGACY)
    secrets = (("AWS access key", "AWS_ACCESS_KEY_ID"), ("AWS secret key", "AWS_SECRET_ACCESS_KEY"))

    @staticmethod
    def recipients(cfg: dict, msg: Message | None = None) -> list[str]:
        if msg and msg.data.get("to"):
            return list(msg.data["to"])
        stored = (cfg.get("target") or {}).get("recipients")
        if stored is not None:
            return list(stored)
        return [e.strip() for e in _env("DEFAULT_EMAIL_RECIPIENTS").split(",") if e.strip()]

    def missing(self, event, cfg):
        if not (_env("AWS_ACCESS_KEY_ID") and _env("AWS_SECRET_ACCESS_KEY")):
            return "AWS SES credentials are not set"
        if not _env("DEFAULT_FROM_EMAIL"):
            return "DEFAULT_FROM_EMAIL is not set"
        if not self.recipients(cfg):
            return "No recipients"
        return None

    def connection(self, cfg):
        return {**super().connection(cfg), "sender": _env("DEFAULT_FROM_EMAIL") or None}

    def describe(self, cfg):
        return {**super().describe(cfg), "target": {**(cfg.get("target") or {}), "recipients": self.recipients(cfg)}}

    @staticmethod
    def html(msg: Message) -> str:
        items = "".join(f"<li style='margin:2px 0'>{html.escape(line.removeprefix('- '))}</li>" for line in msg.lines)
        link = (f"<p><a href='{html.escape(msg.link)}' style='color:#3d5afe'>Open in Guard</a></p>"
                if msg.link else "")
        return (f"<div style='font-family:Arial,sans-serif;font-size:14px;color:#1f1d1a'>"
                f"<p style='font-weight:700'>{html.escape(msg.title)}</p>"
                f"<ul style='padding-left:18px'>{items}</ul>{link}</div>")

    def send(self, msg, cfg, key):
        to = self.recipients(cfg, msg)
        if why := self.missing(msg.event, {**cfg, "target": {"recipients": to}}):
            raise SendError(why, permanent=True)
        try:
            out = boto3.client("ses", region_name=_env("AWS_REGION") or None).send_email(
                Source=_env("DEFAULT_FROM_EMAIL"), Destination={"ToAddresses": to},
                Message={"Subject": {"Data": msg.title[:150]},
                         "Body": {"Text": {"Data": msg.text()}, "Html": {"Data": self.html(msg)}}})
        except Exception as e:
            code = getattr(e, "response", {}).get("Error", {}).get("Code") if hasattr(e, "response") else None
            raise SendError(f"SES {code or type(e).__name__}",
                            permanent=code in ("MessageRejected", "InvalidParameterValue")) from None
        return out.get("MessageId")


class Webhook(Destination):
    name, label = "webhook", "Webhook"
    events = (ALERT, DIGEST, REPORTED, REVIEW, SYSTEM)
    secrets = (("Webhook URL", "ALERT_WEBHOOK_URL"),)

    def missing(self, event, cfg):
        return None if _env("ALERT_WEBHOOK_URL") else "ALERT_WEBHOOK_URL is not set"

    def send(self, msg, cfg, key):
        if why := self.missing(msg.event, cfg):
            raise SendError(why, permanent=True)
        _post(_env("ALERT_WEBHOOK_URL"), None, {"text": msg.text(), "event": msg.event, "severity": msg.severity,
                                                 "link": msg.link, "event_id": key, "report": msg.data})
        return None


_viably_cache: dict = {}


def _viably_get(tool: str) -> dict:
    hit = _viably_cache.get(tool)
    if hit and time.monotonic() - hit[0] < CACHE_SECONDS:
        return hit[1]
    try:
        r = httpx.get(f"{VIABLY_API}/{tool}", headers={"Authorization": f"Bearer {_env('VIABLY_API_KEY')}"},
                      timeout=TIMEOUT)
        out = r.json().get("data", {}) if r.status_code < 300 else {"error": str(_http_error(r))}
    except (httpx.HTTPError, ValueError) as e:
        out = {"error": f"{type(e).__name__} while connecting"}
    _viably_cache[tool] = (time.monotonic(), out)
    return out


class Viably(Destination):
    name, label = "viably", "Viably"
    events = (ALERT, DIGEST, REPORTED, REVIEW, SYSTEM)
    secrets = (("API key", "VIABLY_API_KEY", "vbl_"), ("Relay URL", "VIABLY_RELAY_URL"),
               ("Relay token", "VIABLY_RELAY_TOKEN"))
    RELAY = (ALERT, DIGEST, SYSTEM)
    SCOPE = {REPORTED: "issues:write", REVIEW: "tasks:write"}

    @staticmethod
    def relay_ready() -> bool:
        return bool(_env("VIABLY_RELAY_URL") and _env("VIABLY_RELAY_TOKEN"))

    @staticmethod
    def channel(cfg: dict) -> str | None:
        return (cfg.get("target") or {}).get("channel") or None

    def scopes(self) -> set:
        return set(_viably_get("whoami").get("scopes") or []) if _env("VIABLY_API_KEY") else set()

    def missing(self, event, cfg):
        if event == TEST:
            return None if self.relay_ready() or _env("VIABLY_API_KEY") else "Viably is not configured"
        if event in self.RELAY:
            return None if self.relay_ready() else "Needs a Viably relay endpoint (VIABLY_RELAY_URL and token)"
        if not _env("VIABLY_API_KEY"):
            return "VIABLY_API_KEY is not set"
        if not self.channel(cfg):
            return "Pick a channel"
        scope = self.SCOPE[event]
        return None if scope in self.scopes() else f"Needs write access: the API key lacks {scope}"

    def connection(self, cfg):
        who = _viably_get("whoami") if _env("VIABLY_API_KEY") else {}
        channels = _viably_get("list_channels").get("channels", []) if who and not who.get("error") else []
        scopes = who.get("scopes") or []
        writable = any(s.endswith(":write") for s in scopes)
        if not _env("VIABLY_API_KEY") and not self.relay_ready():
            state, detail = "off", "Viably is not configured"
        elif who.get("error"):
            state, detail = "error", who["error"]
        elif not (writable or self.relay_ready()):
            state, detail = "read_only", "Needs write access: the API key is read-only and no relay is set"
        else:
            state, detail = "ok", None
        return {"connected": state == "ok", "state": state, "detail": detail,
                "workspace": (who.get("workspace") or {}).get("name"), "member": (who.get("member") or {}).get("name"),
                "scopes": scopes, "relay": self.relay_ready(), "channels": channels}

    def _relay(self, msg: Message, cfg: dict, key: str) -> None:
        body = {"type": "devops", "source": "sectors-guard", "event_id": f"sectors-guard:{key}",
                "submitted_at": datetime.now(timezone.utc).isoformat(), "title": msg.title,
                "status": msg.severity or "OK", "event": msg.event, "summary": "\n".join(msg.lines),
                "link": msg.link, **{k: v for k, v in msg.data.items() if v is not None}}
        if channel := self.channel(cfg):
            body["channels"] = [channel]
        _post(_env("VIABLY_RELAY_URL"), _env("VIABLY_RELAY_TOKEN"), body)

    def _rest(self, tool: str, body: dict) -> dict:
        return _post(f"{VIABLY_API}/{tool}", _env("VIABLY_API_KEY"), body).get("data", {})

    def send(self, msg, cfg, key):
        if msg.event in self.RELAY or (msg.event == TEST and self.relay_ready()):
            if not self.relay_ready():
                raise SendError(self.missing(msg.event, cfg), permanent=True)
            self._relay(msg, cfg, key)
            return None
        if not _env("VIABLY_API_KEY"):
            raise SendError("VIABLY_API_KEY is not set", permanent=True)
        if not self.channel(cfg):
            raise SendError("Pick a channel", permanent=True)
        body = {"title": msg.title.removeprefix("[Sectors Guard] ")[:200], "channel": self.channel(cfg),
                "description": "\n".join([*msg.lines, *([msg.link] if msg.link else [])])}
        if msg.event == REVIEW:
            out = self._rest("create_task", {**body, "tags": ["sectors-guard", "claude-review"], "status": "todo"})
            return str((out.get("task") or {}).get("id") or "") or None
        issue = (self._rest("create_issue", body).get("issue") or {}).get("id")
        if msg.event == TEST and issue:
            self._rest("resolve_issue", {"id": issue})
        return str(issue) if issue else None


DESTINATIONS = {d.name: d for d in (Email(), Viably(), Webhook())}

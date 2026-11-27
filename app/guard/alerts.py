from __future__ import annotations

import logging
import os
import time
from datetime import datetime

import boto3
import httpx
from postgrest.types import ReturnMethod

from .core import WIB, iso_z

logger = logging.getLogger(__name__)
DAILY_CAP = 3
SHOW = 10
RETRIES = 3


def post(text: str, report: dict | None = None) -> bool:
    url = os.getenv("ALERT_WEBHOOK_URL")
    if not url:
        logger.warning("ALERT_WEBHOOK_URL not set; trying email")
        return _email(text)
    payload = {"text": text, **({"report": report} if report else {})}
    for attempt in range(RETRIES):
        try:
            httpx.post(url, json=payload, timeout=10).raise_for_status()
            return True
        except httpx.HTTPError:
            logger.warning("alert webhook attempt %d failed", attempt + 1, exc_info=True)
            if attempt < RETRIES - 1:
                time.sleep(2 ** attempt)
    return _email(text)


def _email(text: str) -> bool:
    to = [e.strip() for e in os.getenv("DEFAULT_EMAIL_RECIPIENTS", "").split(",") if e.strip()]
    sender = os.getenv("DEFAULT_FROM_EMAIL")
    if not (to and sender):
        return False
    try:
        boto3.client("ses", region_name=os.getenv("AWS_REGION")).send_email(
            Source=sender, Destination={"ToAddresses": to},
            Message={"Subject": {"Data": text.splitlines()[0][:150]}, "Body": {"Text": {"Data": text}}})
        return True
    except Exception:
        logger.exception("alert email fallback failed")
        return False


def notify(db, target: str, findings: list[dict], owner: str | None = None) -> None:
    if not findings:
        return
    midnight = datetime.now(WIB).replace(hour=0, minute=0, second=0, microsecond=0)
    sent = (db.table("guard_alert").select("id", count="exact").eq("delivered", True)
            .gte("sent_at", iso_z(midnight)).limit(1).execute().count or 0)
    lines = [f"[Sectors Guard] {len(findings)} new FAIL finding(s) in {target}" + (f" (owner: {owner})" if owner else "")]
    lines += [f"- {f['check_name']}: {f['message'][:200]}" for f in findings[:SHOW]]
    if len(findings) > SHOW:
        lines.append(f"... and {len(findings) - SHOW} more")
    delivered = sent < DAILY_CAP and post("\n".join(lines))
    db.table("guard_alert").insert({"target": target, "fingerprints": [f["fingerprint"] for f in findings],
                                    "delivered": delivered}, returning=ReturnMethod.minimal).execute()

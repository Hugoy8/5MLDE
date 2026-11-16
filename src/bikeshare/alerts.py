"""Alertes : journal applicatif, table `alerts` (Grafana) et webhook optionnel (Slack, Discord…)."""

from __future__ import annotations

import logging
import os
from typing import Any

import httpx

from bikeshare import db

LOGGER = logging.getLogger("bikeshare.alerts")


def send_alert(
    source: str, message: str, severity: str = "error", details: dict[str, Any] | None = None
) -> None:
    LOGGER.error("[%s] %s : %s", severity.upper(), source, message)
    db.record(
        db.alerts,
        {"source": source, "severity": severity, "message": message[:2000], "details": details or {}},
    )
    webhook = os.environ.get("ALERT_WEBHOOK_URL")
    if webhook:
        text = f"[bikeshare][{severity}] {source} : {message}"[:1900]
        try:
            # `text` pour Slack, `content` pour Discord.
            httpx.post(webhook, json={"text": text, "content": text}, timeout=5).raise_for_status()
        except httpx.HTTPError as error:
            LOGGER.warning("Webhook d'alerte injoignable : %s", error)

"""Respect Telegram's explicit slow-mode delay without retrying ambiguous sends."""

from __future__ import annotations

import logging
import time
from collections.abc import Sequence
from typing import Any

import httpx

logger = logging.getLogger(__name__)


def sync_bot_commands(
    client: httpx.Client,
    token: str,
    commands: Sequence[dict[str, str]],
) -> bool:
    """Register bot slash commands with Telegram Bot API without exposing the token."""
    try:
        response = client.post(
            f"https://api.telegram.org/bot{token}/setMyCommands",
            json={"commands": list(commands)},
        )
        if response.status_code != 200:
            logger.warning("setMyCommands returned HTTP %s", response.status_code)
            return False
        body = response.json()
        if not isinstance(body, dict) or body.get("ok") is not True:
            logger.warning("setMyCommands returned ok=%r", body.get("ok") if isinstance(body, dict) else None)
            return False
        return True
    except Exception as exc:
        logger.warning("setMyCommands failed: %s", type(exc).__name__)
        return False


def send_command_reply(
    client: httpx.Client, url: str, payload: dict[str, Any],
) -> httpx.Response:
    for attempt in range(3):
        response = client.post(url, json=payload)
        if response.status_code != 429 or attempt == 2:
            return response
        try:
            body = response.json()
        except ValueError:
            return response
        parameters = body.get("parameters") if isinstance(body, dict) else None
        retry_after = parameters.get("retry_after") if isinstance(parameters, dict) else None
        if type(retry_after) is not int or not 1 <= retry_after <= 60:
            return response
        time.sleep(retry_after)
    raise AssertionError("unreachable")

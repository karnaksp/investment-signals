"""Respect Telegram's explicit slow-mode delay without retrying ambiguous sends."""

from __future__ import annotations

import logging
import time
from collections.abc import Sequence
from typing import Any

import httpx

logger = logging.getLogger(__name__)


def _parse_chat_id(chat_id: str | int | None) -> int | None:
    if chat_id is None or isinstance(chat_id, bool):
        return None
    if isinstance(chat_id, int):
        return chat_id
    stripped = str(chat_id).strip()
    if not stripped:
        return None
    try:
        return int(stripped)
    except ValueError:
        return None


def _post_bot_command_api(
    client: httpx.Client,
    token: str,
    method: str,
    payload: dict[str, Any],
) -> bool:
    response = client.post(
        f"https://api.telegram.org/bot{token}/{method}",
        json=payload,
    )
    if response.status_code != 200:
        logger.warning("%s returned HTTP %s", method, response.status_code)
        return False
    body = response.json()
    if not isinstance(body, dict) or body.get("ok") is not True:
        logger.warning("%s returned ok=%r", method, body.get("ok") if isinstance(body, dict) else None)
        return False
    return True


def sync_bot_commands(
    client: httpx.Client,
    token: str,
    commands: Sequence[dict[str, str]],
    *,
    chat_id: str | int | None = None,
) -> bool:
    """Register bot slash commands and clear stale language/chat overrides without exposing the token."""
    parsed_chat_id = _parse_chat_id(chat_id)
    delete_payloads: list[dict[str, Any]] = [
        {"scope": {"type": "default"}, "language_code": "ru"},
        {"scope": {"type": "default"}, "language_code": "en"},
    ]
    if parsed_chat_id is not None:
        delete_payloads.extend(
            [
                {"scope": {"type": "chat", "chat_id": parsed_chat_id}, "language_code": "ru"},
                {"scope": {"type": "chat", "chat_id": parsed_chat_id}, "language_code": "en"},
                {"scope": {"type": "chat_administrators", "chat_id": parsed_chat_id}},
                {"scope": {"type": "chat_administrators", "chat_id": parsed_chat_id}, "language_code": "ru"},
                {"scope": {"type": "chat_administrators", "chat_id": parsed_chat_id}, "language_code": "en"},
            ]
        )

    for del_payload in delete_payloads:
        try:
            _post_bot_command_api(client, token, "deleteMyCommands", del_payload)
        except Exception as exc:
            logger.warning("deleteMyCommands failed: %s", type(exc).__name__)

    try:
        cmd_list = list(commands)
        default_ok = _post_bot_command_api(client, token, "setMyCommands", {"commands": cmd_list})
        chat_ok = True
        if parsed_chat_id is not None:
            chat_ok = _post_bot_command_api(
                client,
                token,
                "setMyCommands",
                {"commands": cmd_list, "scope": {"type": "chat", "chat_id": parsed_chat_id}},
            )
        return default_ok and chat_ok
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

"""Respect Telegram's explicit slow-mode delay without retrying ambiguous sends."""

from __future__ import annotations

import time
from typing import Any

import httpx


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

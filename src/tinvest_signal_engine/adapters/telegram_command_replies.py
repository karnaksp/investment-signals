"""Respect Telegram's explicit slow-mode delay without retrying ambiguous sends."""

from __future__ import annotations

import contextlib
import contextvars
import logging
import re
import time
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.domain.text_utils import truncate_multiline_ellipsis

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence

    import httpx

logger = logging.getLogger(__name__)

OutgoingMessageHook = Any  # Callable[[dict[str, Any]], None]
_OUTGOING_OBSERVER: list[Callable[[dict[str, Any]], None] | None] = [None]
_REPLY_CTX: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "telegram_reply_memory_context",
    default=None,
)


def set_outgoing_message_observer(
    observer: Callable[[dict[str, Any]], None] | None,
) -> None:
    """Register a process-level observer invoked after successful sendMessage/sendPhoto."""
    _OUTGOING_OBSERVER[0] = observer


def set_reply_memory_context(
    *,
    command: str | None = None,
    ticker: str | None = None,
    card_summary: str | None = None,
) -> None:
    """Set the current update's reply metadata (cleared at the start of the next update)."""
    _REPLY_CTX.set(
        {
            "command": command,
            "ticker": ticker,
            "card_summary": card_summary,
        }
        if (command or ticker or card_summary)
        else None
    )


@contextlib.contextmanager
def reply_memory_context(
    *,
    command: str | None = None,
    ticker: str | None = None,
    card_summary: str | None = None,
) -> Iterator[None]:
    """Attach command/ticker/summary metadata for outgoing Telegram replies in this scope."""
    token = _REPLY_CTX.set(
        {
            "command": command,
            "ticker": ticker,
            "card_summary": card_summary,
        }
    )
    try:
        yield
    finally:
        _REPLY_CTX.reset(token)


def _notify_outgoing_observer(
    response: httpx.Response,
    *,
    chat_id: int | str | None,
    reply_to_id: int | str | None,
    text_or_caption: str,
    is_photo: bool,
) -> None:
    observer = _OUTGOING_OBSERVER[0]
    if observer is None or response.status_code != 200 or chat_id is None:
        return
    try:
        body = response.json()
        result = body.get("result") if isinstance(body, dict) else None
        sent_msg_id = result.get("message_id") if isinstance(result, dict) else None
        if not sent_msg_id:
            return
        ctx = _REPLY_CTX.get() or {}
        parsed_reply_id: int | None = None
        if reply_to_id is not None and str(reply_to_id).strip().lstrip("-").isdigit():
            parsed_reply_id = int(str(reply_to_id).strip())
        observer(
            {
                "chat_id": chat_id,
                "message_id": int(sent_msg_id),
                "reply_to_id": parsed_reply_id,
                "text_or_caption": text_or_caption,
                "command": ctx.get("command"),
                "ticker": ctx.get("ticker"),
                "card_summary": ctx.get("card_summary"),
                "is_photo": is_photo,
            }
        )
    except Exception as exc:
        logger.debug("Outgoing message observer failed: %s", type(exc).__name__)

_TG_HTML_TAG_RE = re.compile(
    r"<(/?)(b|strong|i|em|u|ins|s|strike|del|code|pre|a|blockquote|tg-spoiler)(?:\s[^>]*)?>",
    re.IGNORECASE,
)


def _safe_truncate_html(text: str, limit: int) -> str:
    """Truncate Telegram HTML safely without broken tags, broken entities, or unclosed tags."""
    if len(text) <= limit:
        return text
    if limit <= 0:
        return ""
    cut_len = max(0, limit - 3)
    for _ in range(16):
        chunk = text[:cut_len]
        # Prefer trimming at a nearby word boundary only if no tag starts after it
        if len(chunk) > 40:
            ws = max(chunk.rfind("\n", len(chunk) - 40), chunk.rfind(" ", len(chunk) - 40))
            if ws > 0 and "<" not in chunk[ws:]:
                chunk = chunk[:ws]
        # Strip incomplete trailing tag or HTML entity
        chunk = re.sub(r"<[^>]*$", "", chunk)
        chunk = re.sub(r"&[a-zA-Z0-9#]*$", "", chunk)
        chunk = chunk.rstrip()
        stack: list[str] = []
        for match in _TG_HTML_TAG_RE.finditer(chunk):
            is_close = bool(match.group(1))
            tag = match.group(2).lower()
            if not is_close:
                stack.append(tag)
            else:
                for idx in range(len(stack) - 1, -1, -1):
                    if stack[idx] == tag:
                        del stack[idx:]
                        break
        closing = "".join(f"</{tag}>" for tag in reversed(stack))
        ellipsis = "" if chunk.endswith(("...", "…")) else "..."
        candidate = f"{chunk}{ellipsis}{closing}"
        if len(candidate) <= limit:
            return candidate
        overflow = len(candidate) - limit
        cut_len = max(0, cut_len - max(overflow, 1))
        if cut_len == 0:
            return "..."[:limit]
    # Hard fallback preserving limit
    return truncate_multiline_ellipsis(text, limit)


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
    except Exception as exc:
        logger.warning("setMyCommands failed: %s", type(exc).__name__)
        return False
    else:
        return default_ok and chat_ok


def answer_callback_query(
    client: httpx.Client,
    token: str,
    callback_query_id: str,
    *,
    text: str | None = None,
    show_alert: bool = False,
) -> bool:
    """Acknowledge a Telegram inline button press (clears the spinner)."""
    payload: dict[str, Any] = {"callback_query_id": callback_query_id}
    if text:
        payload["text"] = text[:200]
    if show_alert:
        payload["show_alert"] = True
    try:
        resp = client.post(
            f"https://api.telegram.org/bot{token}/answerCallbackQuery",
            json=payload,
        )
    except Exception as exc:
        logger.debug("answerCallbackQuery failed: %s", type(exc).__name__)
        return False
    else:
        return resp.status_code == 200


def edit_message_text(
    client: httpx.Client,
    token: str,
    *,
    chat_id: int | str,
    message_id: int,
    text: str,
    parse_mode: str = "HTML",
    reply_markup: dict[str, Any] | None = None,
) -> bool:
    """Edit an existing Telegram message in-place; treats 'message is not modified' as success."""
    payload: dict[str, Any] = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": (
            _safe_truncate_html(text, 4096)
            if parse_mode.upper() == "HTML"
            else truncate_multiline_ellipsis(text, 4096)
        ),
        "parse_mode": parse_mode,
        "disable_web_page_preview": True,
    }
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    try:
        resp = client.post(
            f"https://api.telegram.org/bot{token}/editMessageText",
            json=payload,
        )
        if resp.status_code == 200:
            return True
        if resp.status_code == 400 and "message is not modified" in (resp.text or "").lower():
            return True
        logger.warning("editMessageText returned HTTP %s", resp.status_code)
    except Exception as exc:
        logger.warning("editMessageText failed: %s", type(exc).__name__)
        return False
    else:
        return False


def send_photo_bytes(
    client: httpx.Client,
    token: str,
    *,
    chat_id: int | str,
    png_bytes: bytes,
    caption: str | None = None,
    parse_mode: str = "HTML",
    reply_to_message_id: int | None = None,
    message_thread_id: int | None = None,
    reply_markup: dict[str, Any] | None = None,
) -> httpx.Response | None:
    """Upload an in-memory PNG image directly to Telegram sendPhoto without temp files."""
    import json as _json

    data: dict[str, Any] = {"chat_id": str(chat_id)}
    if caption:
        data["caption"] = (
            _safe_truncate_html(caption, 1024)
            if parse_mode.upper() == "HTML"
            else truncate_multiline_ellipsis(caption, 1024)
        )
        data["parse_mode"] = parse_mode
    if reply_to_message_id is not None:
        data["reply_to_message_id"] = str(reply_to_message_id)
    if message_thread_id is not None:
        data["message_thread_id"] = str(message_thread_id)
    if reply_markup is not None:
        data["reply_markup"] = _json.dumps(reply_markup, ensure_ascii=False)
    try:
        resp = client.post(
            f"https://api.telegram.org/bot{token}/sendPhoto",
            data=data,
            files={"photo": ("card.png", png_bytes, "image/png")},
        )
        _notify_outgoing_observer(
            resp,
            chat_id=chat_id,
            reply_to_id=reply_to_message_id,
            text_or_caption=caption or "",
            is_photo=True,
        )
    except Exception as exc:
        logger.warning("sendPhoto failed: %s", type(exc).__name__)
        return None
    else:
        return resp


def delete_message(
    client: httpx.Client,
    token: str,
    *,
    chat_id: int | str,
    message_id: int,
) -> bool:
    """Delete a Telegram message (used immediately to scrub user-submitted API tokens)."""
    try:
        resp = client.post(
            f"https://api.telegram.org/bot{token}/deleteMessage",
            json={"chat_id": chat_id, "message_id": message_id},
        )
    except Exception as exc:
        logger.debug("deleteMessage failed: %s", type(exc).__name__)
        return False
    else:
        return resp.status_code == 200


def send_document_file(
    client: httpx.Client,
    token: str,
    *,
    chat_id: int | str,
    file_path: str,
    caption: str | None = None,
    parse_mode: str = "HTML",
    reply_to_message_id: int | None = None,
    message_thread_id: int | None = None,
) -> bool:
    """Upload a local PDF/document file to Telegram via sendDocument."""
    from pathlib import Path

    path = Path(file_path)
    if not path.is_file():
        return False
    data: dict[str, Any] = {"chat_id": str(chat_id)}
    if caption:
        data["caption"] = (
            _safe_truncate_html(caption, 1024)
            if parse_mode.upper() == "HTML"
            else truncate_multiline_ellipsis(caption, 1024)
        )
        data["parse_mode"] = parse_mode
    if reply_to_message_id is not None:
        data["reply_to_message_id"] = str(reply_to_message_id)
    if message_thread_id is not None:
        data["message_thread_id"] = str(message_thread_id)
    try:
        raw_bytes = path.read_bytes()
        resp = client.post(
            f"https://api.telegram.org/bot{token}/sendDocument",
            data=data,
            files={"document": (path.name, raw_bytes, "application/pdf")},
        )
    except Exception as exc:
        logger.warning("sendDocument failed: %s", type(exc).__name__)
        return False
    else:
        return resp.status_code == 200


def send_command_reply(
    client: httpx.Client, url: str, payload: dict[str, Any],
) -> httpx.Response:
    send_payload = payload
    raw_text = payload.get("text")
    if isinstance(raw_text, str) and len(raw_text) > 4096:
        send_payload = dict(payload)
        if str(send_payload.get("parse_mode") or "").upper() == "HTML":
            send_payload["text"] = _safe_truncate_html(raw_text, 4096)
        else:
            send_payload["text"] = truncate_multiline_ellipsis(raw_text, 4096)
    for attempt in range(3):
        response = client.post(url, json=send_payload)
        if response.status_code != 429 or attempt == 2:
            if response.status_code == 200:
                _notify_outgoing_observer(
                    response,
                    chat_id=send_payload.get("chat_id"),
                    reply_to_id=send_payload.get("reply_to_message_id"),
                    text_or_caption=str(raw_text or ""),
                    is_photo=False,
                )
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

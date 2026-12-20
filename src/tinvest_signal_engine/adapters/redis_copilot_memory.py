"""Persistent multi-user Redis-backed dialogue and card memory for Trade Desk Copilot."""

from __future__ import annotations

import contextlib
import html
import json
import logging
import os
import re
import time
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_MEMORY_TTL_SECONDS = 86_400  # 24 hours
DEFAULT_LOCAL_MAX_ENTRIES = 500
_KEY_PREFIX = "copilot:msg"
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_MULTI_SPACE_RE = re.compile(r"[ \t]+")
_MULTI_NEWLINE_RE = re.compile(r"\n{3,}")


def strip_html_for_memory(text: str, *, max_len: int = 1200) -> str:
    """Convert Telegram HTML message/caption text into compact plain text for memory."""
    raw = str(text or "").strip()
    if not raw:
        return ""
    cleaned = _HTML_TAG_RE.sub("", raw)
    cleaned = html.unescape(cleaned)
    cleaned = _MULTI_SPACE_RE.sub(" ", cleaned)
    cleaned = _MULTI_NEWLINE_RE.sub("\n\n", cleaned).strip()
    if max_len > 0 and len(cleaned) > max_len:
        return cleaned[: max_len - 1].rstrip() + "…"
    return cleaned


@dataclass(frozen=True, slots=True)
class StoredChatMessage:
    """Compact stored record of a single Telegram message or bot command card."""

    message_id: int
    chat_id: str
    user_id: int | None
    user_name: str
    is_bot: bool
    reply_to_id: int | None
    command: str | None
    ticker: str | None
    text: str
    card_summary: str | None = None
    ts: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "msg_id": self.message_id,
            "chat_id": self.chat_id,
            "user_id": self.user_id,
            "user_name": self.user_name,
            "is_bot": self.is_bot,
            "reply_to_id": self.reply_to_id,
            "command": self.command,
            "ticker": self.ticker,
            "text": self.text,
            "card_summary": self.card_summary,
            "ts": self.ts,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> StoredChatMessage:
        raw_reply_id = data.get("reply_to_id")
        raw_user_id = data.get("user_id")
        return cls(
            message_id=int(data["msg_id"]),
            chat_id=str(data["chat_id"]),
            user_id=int(raw_user_id) if raw_user_id is not None else None,
            user_name=str(data.get("user_name") or ""),
            is_bot=bool(data.get("is_bot")),
            reply_to_id=int(raw_reply_id) if raw_reply_id is not None else None,
            command=str(data["command"]) if data.get("command") else None,
            ticker=str(data["ticker"]) if data.get("ticker") else None,
            text=str(data.get("text") or ""),
            card_summary=str(data["card_summary"]) if data.get("card_summary") else None,
            ts=float(data.get("ts") or 0.0),
        )


class RedisCopilotMemoryStore:
    """Stores compact per-message dialogue/card metadata in Redis with local LRU fallback."""

    def __init__(
        self,
        redis_client: Any = None,
        *,
        ttl_seconds: int = DEFAULT_MEMORY_TTL_SECONDS,
        local_max_entries: int = DEFAULT_LOCAL_MAX_ENTRIES,
    ) -> None:
        self._redis = redis_client
        self._ttl = int(ttl_seconds)
        self._local_max = int(local_max_entries)
        self._local: OrderedDict[tuple[str, int], StoredChatMessage] = OrderedDict()

    def _redis_key(self, chat_id: str, message_id: int) -> str:
        return f"{_KEY_PREFIX}:{chat_id}:{message_id}"

    def _put_local(self, msg: StoredChatMessage) -> None:
        key = (msg.chat_id, msg.message_id)
        if key in self._local:
            self._local.move_to_end(key)
        self._local[key] = msg
        while len(self._local) > self._local_max:
            self._local.popitem(last=False)

    def record(self, msg: StoredChatMessage) -> None:
        """Persist message record to Redis (24h TTL) and bounded local LRU cache."""
        stamped = (
            msg
            if msg.ts > 0
            else StoredChatMessage(
                message_id=msg.message_id,
                chat_id=msg.chat_id,
                user_id=msg.user_id,
                user_name=msg.user_name,
                is_bot=msg.is_bot,
                reply_to_id=msg.reply_to_id,
                command=msg.command,
                ticker=msg.ticker,
                text=strip_html_for_memory(msg.text, max_len=1400),
                card_summary=(
                    strip_html_for_memory(msg.card_summary, max_len=600)
                    if msg.card_summary
                    else None
                ),
                ts=time.time(),
            )
        )
        self._put_local(stamped)
        if self._redis is None:
            return
        try:
            payload = json.dumps(stamped.to_dict(), ensure_ascii=False)
            self._redis.setex(
                self._redis_key(stamped.chat_id, stamped.message_id),
                self._ttl,
                payload,
            )
        except Exception as exc:
            logger.debug("Redis copilot memory write failed: %s", type(exc).__name__)

    def get(self, chat_id: int | str, message_id: int) -> StoredChatMessage | None:
        """Fetch stored message by (chat_id, message_id) from LRU or Redis."""
        c_id = str(chat_id)
        key = (c_id, int(message_id))
        cached = self._local.get(key)
        if cached is not None:
            self._local.move_to_end(key)
            return cached
        if self._redis is None:
            return None
        try:
            raw = self._redis.get(self._redis_key(c_id, int(message_id)))
            if not raw:
                return None
            raw_str = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            msg = StoredChatMessage.from_dict(json.loads(raw_str))
            self._put_local(msg)
        except Exception as exc:
            logger.debug("Redis copilot memory read failed: %s", type(exc).__name__)
            return None
        else:
            return msg

    def build_reply_chain(
        self,
        chat_id: int | str,
        start_reply_to_id: int | None,
        *,
        max_depth: int = 6,
    ) -> tuple[StoredChatMessage, ...]:
        """Follow explicit reply_to_id links backwards and return messages oldest to newest."""
        if start_reply_to_id is None:
            return ()
        chain: list[StoredChatMessage] = []
        visited: set[int] = set()
        curr_id: int | None = int(start_reply_to_id)
        steps = 0
        while curr_id is not None and steps < max_depth:
            if curr_id in visited:
                break
            visited.add(curr_id)
            rec = self.get(chat_id, curr_id)
            if rec is None:
                break
            chain.append(rec)
            curr_id = rec.reply_to_id
            steps += 1
        chain.reverse()
        return tuple(chain)

    def clear_chat(self, chat_id: int | str) -> None:
        """Delete stored keys for a chat ID (used by sandboxed verification cleanup)."""
        c_id = str(chat_id)
        for key in [k for k in self._local if k[0] == c_id]:
            self._local.pop(key, None)
        if self._redis is None:
            return
        with contextlib.suppress(Exception):
            keys = list(self._redis.scan_iter(match=f"{_KEY_PREFIX}:{c_id}:*", count=100))
            if keys:
                self._redis.delete(*keys)


def connect_copilot_redis(
    *,
    redis_url: str | None = None,
    timeout_seconds: float = 0.5,
) -> Any | None:
    """Connect to Redis honoring REDIS_URL, REDIS_URL_FILE, REDIS_HOST, and REDIS_PORT."""
    url = (redis_url if redis_url is not None else (os.getenv("REDIS_URL") or "")).strip()
    if not url:
        url_file = (os.getenv("REDIS_URL_FILE") or "").strip()
        if url_file:
            try:
                url = Path(url_file).read_text(encoding="utf-8").strip()
            except Exception as exc:
                logger.debug("Failed reading REDIS_URL_FILE: %s", type(exc).__name__)
                url = ""
    try:
        import redis

        if url:
            client = redis.Redis.from_url(
                url,
                socket_timeout=timeout_seconds,
                socket_connect_timeout=timeout_seconds,
                decode_responses=True,
            )
        else:
            host = (os.getenv("REDIS_HOST") or "redis").strip()
            port = int(os.getenv("REDIS_PORT") or "6379")
            client = redis.Redis(
                host=host,
                port=port,
                socket_timeout=timeout_seconds,
                socket_connect_timeout=timeout_seconds,
                decode_responses=True,
            )
        client.ping()
    except Exception as exc:
        logger.debug("Copilot Redis connection unavailable: %s", type(exc).__name__)
        return None
    else:
        return client


def build_default_redis_copilot_memory() -> RedisCopilotMemoryStore:
    """Create a fail-open RedisCopilotMemoryStore using REDIS_URL/REDIS_URL_FILE/REDIS_HOST."""
    return RedisCopilotMemoryStore(connect_copilot_redis(timeout_seconds=0.5))

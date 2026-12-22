"""Bounded Redis store for active tracked Telegram signals (max 50, TTL 4h)."""

from __future__ import annotations

import contextlib
import json
import logging
from typing import Any

from tinvest_signal_engine.domain.signal_lifecycle import (
    SignalFollowupRecord,
    TrackedSignal,
)

logger = logging.getLogger(__name__)

KEY_LIFECYCLE_ACTIVE = "lifecycle:active"
KEY_FOLLOWUPS_INDEX = "lifecycle:followups:v1"
FOLLOWUP_TTL_SECONDS = 86_400  # 24h
MAX_FOLLOWUPS = 120
MAX_TRACKED = 50
LIFECYCLE_TTL_SECONDS = 14_400  # 4h


class RedisSignalLifecycleStore:
    def __init__(self, client: Any) -> None:
        self._client = client

    def save(self, tracked: TrackedSignal) -> None:
        try:
            self._client.hset(
                KEY_LIFECYCLE_ACTIVE,
                tracked.signal_id,
                json.dumps(tracked.to_dict(), ensure_ascii=False),
            )
            self._client.expire(KEY_LIFECYCLE_ACTIVE, LIFECYCLE_TTL_SECONDS)
            all_items = self._client.hkeys(KEY_LIFECYCLE_ACTIVE) or []
            if len(all_items) > MAX_TRACKED:
                items = self.list_active()
                items.sort(key=lambda x: x.opened_at)
                overflow = items[: len(items) - MAX_TRACKED]
                if overflow:
                    self._client.hdel(KEY_LIFECYCLE_ACTIVE, *[o.signal_id for o in overflow])
        except Exception as exc:
            logger.debug("Failed saving lifecycle signal: %s", exc)

    def remove(self, signal_id: str) -> None:
        with contextlib.suppress(Exception):
            self._client.hdel(KEY_LIFECYCLE_ACTIVE, signal_id)

    def list_active(self) -> list[TrackedSignal]:
        try:
            raw = self._client.hgetall(KEY_LIFECYCLE_ACTIVE) or {}
        except Exception:
            return []
        result: list[TrackedSignal] = []
        for val in raw.values():
            try:
                text = val.decode("utf-8") if isinstance(val, (bytes, bytearray)) else str(val)
                result.append(TrackedSignal.from_dict(json.loads(text)))
            except Exception as exc:
                logger.debug("Skipping malformed tracked signal record: %s", exc)
                continue
        return result

    @staticmethod
    def _followup_key(chat_id: str | int, message_id: int) -> str:
        return f"lifecycle:msg:{chat_id}:{int(message_id)}"

    def save_followup(self, record: SignalFollowupRecord) -> None:
        try:
            key = self._followup_key(record.chat_id, record.message_id)
            encoded = json.dumps(record.to_dict(), ensure_ascii=False)
            ttl = 7 * FOLLOWUP_TTL_SECONDS if record.horizon.upper() == "SWING" else FOLLOWUP_TTL_SECONDS
            self._client.set(key, encoded, ex=ttl)
            self._client.hset(KEY_FOLLOWUPS_INDEX, key, encoded)
            self._client.expire(KEY_FOLLOWUPS_INDEX, 7 * FOLLOWUP_TTL_SECONDS)
            all_keys = self._client.hkeys(KEY_FOLLOWUPS_INDEX) or []
            if len(all_keys) > MAX_FOLLOWUPS:
                items = self.list_active_followups()
                items.sort(key=lambda r: r.opened_at)
                overflow = [
                    self._followup_key(r.chat_id, r.message_id)
                    for r in items[: len(items) - MAX_FOLLOWUPS]
                ]
                if overflow:
                    self._client.hdel(KEY_FOLLOWUPS_INDEX, *overflow)
        except Exception as exc:
            logger.debug("Failed saving followup signal: %s", exc)

    def load_followup_by_message(
        self,
        chat_id: str | int,
        message_id: int,
    ) -> SignalFollowupRecord | None:
        try:
            raw = self._client.get(self._followup_key(chat_id, message_id))
            if not raw:
                return None
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            return SignalFollowupRecord.from_dict(json.loads(text))
        except Exception:
            return None

    def remove_followup_from_index(self, chat_id: str | int, message_id: int) -> None:
        with contextlib.suppress(Exception):
            self._client.hdel(KEY_FOLLOWUPS_INDEX, self._followup_key(chat_id, message_id))

    def list_active_followups(self) -> list[SignalFollowupRecord]:
        try:
            raw = self._client.hgetall(KEY_FOLLOWUPS_INDEX) or {}
        except Exception:
            return []
        out: list[SignalFollowupRecord] = []
        for val in raw.values():
            try:
                text = val.decode("utf-8") if isinstance(val, (bytes, bytearray)) else str(val)
                out.append(SignalFollowupRecord.from_dict(json.loads(text)))
            except Exception as exc:
                logger.debug("Ignored recoverable error: %s", type(exc).__name__)
                continue
        return out

"""Bounded Redis store for active tracked Telegram signals (max 50, TTL 4h)."""

from __future__ import annotations

import contextlib
import json
import logging
from typing import Any

from tinvest_signal_engine.domain.signal_lifecycle import TrackedSignal

logger = logging.getLogger(__name__)

KEY_LIFECYCLE_ACTIVE = "lifecycle:active"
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

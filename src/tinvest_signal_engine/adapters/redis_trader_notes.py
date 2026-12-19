"""Bounded Redis store for personal trader notes (/note)."""

from __future__ import annotations

import json
from typing import Any

from tinvest_signal_engine.domain.trader_notes import MAX_NOTES, TraderNote


class RedisTraderNotesStore:
    def __init__(
        self,
        redis_client: Any,
        *,
        key: str = "trader:notes:v1",
        ttl_seconds: int = 90 * 86400,
    ) -> None:
        self._rc = redis_client
        self._key = key
        self._ttl = ttl_seconds

    def load(self) -> tuple[TraderNote, ...]:
        raw = self._rc.get(self._key)
        if not raw:
            return ()
        try:
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            data = json.loads(text)
            if not isinstance(data, list):
                return ()
            out = [TraderNote.from_dict(item) for item in data if isinstance(item, dict)]
            return tuple(out[:MAX_NOTES])
        except Exception:
            return ()

    def save(self, notes: tuple[TraderNote, ...]) -> None:
        payload = [n.to_dict() for n in notes[:MAX_NOTES]]
        self._rc.set(self._key, json.dumps(payload, ensure_ascii=False), ex=self._ttl)

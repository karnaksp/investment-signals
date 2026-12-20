"""Redis + JSON disk mirror adapter for personal closed-trade journal (max 200 entries)."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

from tinvest_signal_engine.adapters.user_scope import (
    resolve_effective_user_id,
    scoped_mirror_path,
)
from tinvest_signal_engine.domain.trade_journal import MAX_JOURNAL_TRADES, ClosedTrade

logger = logging.getLogger(__name__)

REDIS_JOURNAL_KEY = "trader:journal:v1"
DEFAULT_JOURNAL_MIRROR = "/var/lib/investment-signals-pro/config/trade-journal.json"


class RedisTradeJournalStore:
    def __init__(
        self,
        redis_client: Any,
        *,
        user_id: int | str | None = None,
        mirror_path: str | None = None,
    ) -> None:
        self._rc = redis_client
        self._uid = resolve_effective_user_id(user_id)
        self._redis_key = f"trader:journal:u:{self._uid}:v1" if self._uid else REDIS_JOURNAL_KEY
        base_path = Path(mirror_path or os.getenv("TRADE_JOURNAL_PATH") or DEFAULT_JOURNAL_MIRROR)
        self._mirror = scoped_mirror_path(base_path, self._uid)

    def load(self) -> tuple[ClosedTrade, ...]:
        raw = self._rc.get(self._redis_key)
        if raw:
            try:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                items = json.loads(text)
                if isinstance(items, list):
                    return tuple(ClosedTrade.from_dict(x) for x in items if isinstance(x, dict))
            except Exception as exc:
                logger.debug("Failed loading trade journal from Redis: %s", exc)
        if self._mirror.is_file():
            try:
                items = json.loads(self._mirror.read_text(encoding="utf-8"))
                if isinstance(items, list):
                    trades = tuple(ClosedTrade.from_dict(x) for x in items if isinstance(x, dict))
                    self._rc.set(self._redis_key, json.dumps([t.to_dict() for t in trades], ensure_ascii=False))
                    return trades
            except Exception as exc:
                logger.debug("Failed restoring trade journal from mirror %s: %s", self._mirror, exc)
        return ()

    def append(self, trade: ClosedTrade) -> tuple[ClosedTrade, ...]:
        updated = ((*self.load(), trade))[-MAX_JOURNAL_TRADES:]
        payload = json.dumps([t.to_dict() for t in updated], ensure_ascii=False)
        self._rc.set(self._redis_key, payload)
        try:
            self._mirror.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._mirror.with_suffix(".tmp")
            tmp.write_text(payload, encoding="utf-8")
            tmp.replace(self._mirror)
        except Exception as exc:
            logger.debug("Failed persisting trade journal mirror %s: %s", self._mirror, exc)
        return updated

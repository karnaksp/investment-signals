"""Ephemeral Redis storage for Market Regime Snapshot and Global Quotes (strict TTL)."""

from __future__ import annotations

import json
import logging
from typing import Any

from tinvest_signal_engine.application.market_regime import MarketRegimeStorePort
from tinvest_signal_engine.domain.market_regime import (
    CalendarEvent,
    GlobalQuote,
    MarketRegimeSnapshot,
)

logger = logging.getLogger(__name__)

KEY_REGIME_LATEST = "market:regime:latest"
KEY_GLOBAL_QUOTES = "market:global:quotes"


class RedisMarketRegimeStore(MarketRegimeStorePort):
    """Stores compact JSON snapshots in Redis with explicit TTLs (zero bloat)."""

    def __init__(
        self,
        client: Any,
        *,
        regime_ttl_seconds: int = 600,
        quotes_ttl_seconds: int = 300,
    ) -> None:
        self._client = client
        self._regime_ttl = max(60, int(regime_ttl_seconds))
        self._quotes_ttl = max(60, int(quotes_ttl_seconds))

    def save_regime(self, snapshot: MarketRegimeSnapshot) -> None:
        payload = json.dumps(snapshot.to_dict(), ensure_ascii=False)
        self._client.set(KEY_REGIME_LATEST, payload, ex=self._regime_ttl)

    def load_regime(self) -> MarketRegimeSnapshot | None:
        raw = self._client.get(KEY_REGIME_LATEST)
        if not raw:
            return None
        try:
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            return MarketRegimeSnapshot.from_dict(json.loads(text))
        except Exception as exc:
            logger.debug("Failed to decode cached market regime: %s", exc)
            return None

    def save_global_quotes(self, quotes: tuple[GlobalQuote, ...]) -> None:
        payload = json.dumps([q.to_dict() for q in quotes], ensure_ascii=False)
        self._client.set(KEY_GLOBAL_QUOTES, payload, ex=self._quotes_ttl)

    def load_global_quotes(self) -> tuple[GlobalQuote, ...]:
        raw = self._client.get(KEY_GLOBAL_QUOTES)
        if not raw:
            return ()
        try:
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            items = json.loads(text)
            if not isinstance(items, list):
                return ()
            return tuple(GlobalQuote.from_dict(item) for item in items if isinstance(item, dict))
        except Exception as exc:
            logger.debug("Failed to decode cached global quotes: %s", exc)
            return ()

    def load_calendar(self) -> tuple[CalendarEvent, ...]:
        regime = self.load_regime()
        return regime.calendar_events if regime is not None else ()


class InMemoryMarketRegimeStore(MarketRegimeStorePort):
    """Lightweight fallback when Redis is unavailable in local CLI/tests."""

    def __init__(self) -> None:
        self._regime: MarketRegimeSnapshot | None = None
        self._quotes: tuple[GlobalQuote, ...] = ()

    def save_regime(self, snapshot: MarketRegimeSnapshot) -> None:
        self._regime = snapshot

    def load_regime(self) -> MarketRegimeSnapshot | None:
        return self._regime

    def save_global_quotes(self, quotes: tuple[GlobalQuote, ...]) -> None:
        self._quotes = quotes

    def load_global_quotes(self) -> tuple[GlobalQuote, ...]:
        return self._quotes

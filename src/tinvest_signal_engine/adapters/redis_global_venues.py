"""Redis cache store for multi-venue global quotes and cross-venue snapshots."""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.domain.global_venues import (
    CrossVenueSnapshot,
    ExternalVenueQuote,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

KEY_GLOBAL_VENUES = "market:global:venues:v1"
KEY_GLOBAL_VENUE_SNAPSHOT = "market:global:venues:snapshot:v1"
DEFAULT_GLOBAL_VENUES_TTL_SECONDS = 300


class RedisGlobalVenueStore:
    def __init__(self, client: Any, *, ttl_seconds: int = DEFAULT_GLOBAL_VENUES_TTL_SECONDS) -> None:
        self._client = client
        self._ttl = ttl_seconds

    def save_quotes(self, quotes: Sequence[ExternalVenueQuote]) -> None:
        if self._client is None:
            return
        try:
            payload = json.dumps([q.to_dict() for q in quotes], ensure_ascii=False)
            self._client.set(KEY_GLOBAL_VENUES, payload, ex=self._ttl)
        except Exception as exc:
            logger.debug("Failed saving global venue quotes: %s", exc)

    def load_quotes(self) -> tuple[ExternalVenueQuote, ...]:
        if self._client is None:
            return ()
        try:
            raw = self._client.get(KEY_GLOBAL_VENUES)
            if not raw:
                return ()
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            parsed = json.loads(text)
            if not isinstance(parsed, list):
                return ()
            return tuple(ExternalVenueQuote.from_dict(item) for item in parsed if isinstance(item, dict))
        except Exception as exc:
            logger.debug("Failed loading global venue quotes: %s", exc)
            return ()

    def save_snapshot(self, snapshot: CrossVenueSnapshot) -> None:
        if self._client is None:
            return
        try:
            payload = json.dumps(snapshot.to_dict(), ensure_ascii=False)
            self._client.set(KEY_GLOBAL_VENUE_SNAPSHOT, payload, ex=self._ttl)
        except Exception as exc:
            logger.debug("Failed saving global venue snapshot: %s", exc)

    def load_snapshot(self) -> CrossVenueSnapshot | None:
        if self._client is None:
            return None
        try:
            raw = self._client.get(KEY_GLOBAL_VENUE_SNAPSHOT)
            if not raw:
                return None
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            parsed = json.loads(text)
            if not isinstance(parsed, dict):
                return None
            return CrossVenueSnapshot.from_dict(parsed)
        except Exception as exc:
            logger.debug("Failed loading global venue snapshot: %s", exc)
            return None

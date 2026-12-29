"""Redis cache store for the latest multi-exchange commodity trader positioning digest."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import Any

logger = logging.getLogger(__name__)

KEY_COMMODITY_POSITIONS_LATEST = "commodity:positions:latest"
COMMODITY_POSITIONS_TTL_SECONDS = 864_000  # 10 days


class RedisCommodityPositionsStore:
    def __init__(self, client: Any, *, ttl_seconds: int = COMMODITY_POSITIONS_TTL_SECONDS) -> None:
        self._client = client
        self._ttl = ttl_seconds

    def save_payload(self, payload: Mapping[str, Any]) -> None:
        if self._client is None:
            return
        try:
            encoded = json.dumps(dict(payload), ensure_ascii=False)
            self._client.set(KEY_COMMODITY_POSITIONS_LATEST, encoded, ex=self._ttl)
        except Exception as exc:
            logger.debug("Failed saving commodity positions payload: %s", exc)

    def load_payload(self) -> dict[str, Any] | None:
        if self._client is None:
            return None
        try:
            raw = self._client.get(KEY_COMMODITY_POSITIONS_LATEST)
            if not raw:
                return None
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            parsed = json.loads(text)
            return parsed if isinstance(parsed, dict) else None
        except Exception as exc:
            logger.debug("Failed loading commodity positions payload: %s", exc)
            return None

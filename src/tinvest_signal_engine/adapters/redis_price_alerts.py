"""Redis + JSON disk mirror adapter for personal price alerts (bounded to 30 entries)."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

from tinvest_signal_engine.domain.price_alerts import PriceAlert

logger = logging.getLogger(__name__)

REDIS_ALERTS_KEY = "trader:alerts:v1"
DEFAULT_ALERTS_MIRROR = "/var/lib/investment-signals-pro/config/price-alerts.json"


class RedisPriceAlertStore:
    def __init__(self, redis_client: Any, *, mirror_path: str | None = None) -> None:
        self._rc = redis_client
        self._mirror = Path(mirror_path or os.getenv("PRICE_ALERTS_PATH") or DEFAULT_ALERTS_MIRROR)

    def load(self) -> tuple[PriceAlert, ...]:
        raw = self._rc.get(REDIS_ALERTS_KEY)
        if raw:
            try:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                items = json.loads(text)
                if isinstance(items, list):
                    return tuple(PriceAlert.from_dict(x) for x in items if isinstance(x, dict))
            except Exception as exc:
                logger.debug("Failed loading price alerts from Redis: %s", exc)
        if self._mirror.is_file():
            try:
                items = json.loads(self._mirror.read_text(encoding="utf-8"))
                if isinstance(items, list):
                    alerts = tuple(PriceAlert.from_dict(x) for x in items if isinstance(x, dict))
                    self._rc.set(REDIS_ALERTS_KEY, json.dumps([a.to_dict() for a in alerts], ensure_ascii=False))
                    return alerts
            except Exception as exc:
                logger.debug("Failed restoring price alerts from mirror %s: %s", self._mirror, exc)
        return ()

    def save(self, alerts: tuple[PriceAlert, ...]) -> None:
        payload = json.dumps([a.to_dict() for a in alerts], ensure_ascii=False)
        self._rc.set(REDIS_ALERTS_KEY, payload)
        try:
            self._mirror.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._mirror.with_suffix(".tmp")
            tmp.write_text(payload, encoding="utf-8")
            tmp.replace(self._mirror)
        except Exception as exc:
            logger.debug("Failed persisting price alerts mirror %s: %s", self._mirror, exc)

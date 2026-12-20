"""Redis + JSON disk mirror adapter for personal price alerts (bounded to 30 entries)."""

from __future__ import annotations

import contextlib
import json
import logging
import os
from pathlib import Path
from typing import Any

from tinvest_signal_engine.adapters.user_scope import (
    normalize_user_id,
    resolve_effective_user_id,
    scoped_mirror_path,
)
from tinvest_signal_engine.domain.price_alerts import PriceAlert

logger = logging.getLogger(__name__)

REDIS_ALERTS_KEY = "trader:alerts:v1"
REDIS_ALERTS_USERS_KEY = "trader:alerts:users:v1"
DEFAULT_ALERTS_MIRROR = "/var/lib/investment-signals-pro/config/price-alerts.json"


class RedisPriceAlertStore:
    def __init__(
        self,
        redis_client: Any,
        *,
        user_id: int | str | None = None,
        mirror_path: str | None = None,
    ) -> None:
        self._rc = redis_client
        self._uid = resolve_effective_user_id(user_id)
        self._redis_key = f"trader:alerts:u:{self._uid}:v1" if self._uid else REDIS_ALERTS_KEY
        base_path = Path(mirror_path or os.getenv("PRICE_ALERTS_PATH") or DEFAULT_ALERTS_MIRROR)
        self._mirror = scoped_mirror_path(base_path, self._uid)

    def load(self) -> tuple[PriceAlert, ...]:
        raw = self._rc.get(self._redis_key)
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
                    self._rc.set(self._redis_key, json.dumps([a.to_dict() for a in alerts], ensure_ascii=False))
                    return alerts
            except Exception as exc:
                logger.debug("Failed restoring price alerts from mirror %s: %s", self._mirror, exc)
        return ()

    def save(self, alerts: tuple[PriceAlert, ...]) -> None:
        payload = json.dumps([a.to_dict() for a in alerts], ensure_ascii=False)
        self._rc.set(self._redis_key, payload)
        if self._uid:
            with contextlib.suppress(Exception):
                self._rc.sadd(REDIS_ALERTS_USERS_KEY, self._uid)
        try:
            self._mirror.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._mirror.with_suffix(".tmp")
            tmp.write_text(payload, encoding="utf-8")
            tmp.replace(self._mirror)
        except Exception as exc:
            logger.debug("Failed persisting price alerts mirror %s: %s", self._mirror, exc)

    def list_user_scopes(self) -> tuple[str | None, ...]:
        """Return all active alert scopes: legacy None first, then sorted per-user IDs."""
        uids: set[str] = set()
        with contextlib.suppress(Exception):
            members = self._rc.smembers(REDIS_ALERTS_USERS_KEY) or ()
            for raw_uid in members:
                uid_str = (
                    raw_uid.decode("utf-8")
                    if isinstance(raw_uid, (bytes, bytearray))
                    else str(raw_uid)
                )
                norm = normalize_user_id(uid_str)
                if norm:
                    uids.add(norm)
        with contextlib.suppress(Exception):
            for raw_key in self._rc.scan_iter(match="trader:alerts:u:*:v1", count=100):
                key_str = (
                    raw_key.decode("utf-8")
                    if isinstance(raw_key, (bytes, bytearray))
                    else str(raw_key)
                )
                parts = key_str.split(":")
                if len(parts) == 5 and parts[2] == "u" and parts[4] == "v1":
                    norm = normalize_user_id(parts[3])
                    if norm:
                        uids.add(norm)
        return (None, *sorted(uids))

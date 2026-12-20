"""Persistent Redis + JSON mirror store for TraderProfile."""

from __future__ import annotations

import contextlib
import json
import logging
import os
from pathlib import Path
from typing import Any

from tinvest_signal_engine.adapters.user_scope import (
    resolve_effective_user_id,
    scoped_mirror_path,
)
from tinvest_signal_engine.domain.trader_profile import TraderProfile

logger = logging.getLogger(__name__)

KEY_TRADER_PROFILE = "trader:profile:default"
KEY_TRADER_PROFILE_USERS = "trader:profile:users:v1"
DEFAULT_PROFILE_FILE = "/var/lib/investment-signals-pro/config/trader-profile.json"


class RedisTraderProfileStore:
    def __init__(
        self,
        client: Any,
        *,
        user_id: int | str | None = None,
        backup_path: str | None = None,
    ) -> None:
        self._client = client
        self._uid = resolve_effective_user_id(user_id)
        self._redis_key = f"trader:profile:u:{self._uid}" if self._uid else KEY_TRADER_PROFILE
        base_path = Path(
            backup_path or os.getenv("TRADER_PROFILE_PATH") or DEFAULT_PROFILE_FILE
        )
        self._backup_path = scoped_mirror_path(base_path, self._uid)

    def load(self) -> TraderProfile:
        try:
            raw = self._client.get(self._redis_key)
            if raw:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                return TraderProfile.from_dict(json.loads(text))
        except Exception as exc:
            logger.debug("Redis trader profile read failed: %s", exc)
        # Fallback to disk mirror
        try:
            if self._backup_path.is_file():
                profile = TraderProfile.from_dict(
                    json.loads(self._backup_path.read_text(encoding="utf-8"))
                )
                with contextlib.suppress(Exception):
                    self._client.set(
                        self._redis_key,
                        json.dumps(profile.to_dict(), ensure_ascii=False),
                    )
                return profile
        except Exception as exc:
            logger.debug("Disk trader profile read failed: %s", exc)
        return TraderProfile()

    def save(self, profile: TraderProfile) -> None:
        payload = json.dumps(profile.to_dict(), ensure_ascii=False)
        try:
            self._client.set(self._redis_key, payload)
            if self._uid:
                with contextlib.suppress(Exception):
                    self._client.sadd(KEY_TRADER_PROFILE_USERS, self._uid)
        except Exception as exc:
            logger.debug("Redis trader profile save failed: %s", exc)
        try:
            self._backup_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._backup_path.with_suffix(".tmp")
            tmp.write_text(payload, encoding="utf-8")
            tmp.replace(self._backup_path)
        except Exception as exc:
            logger.debug("Disk trader profile mirror skipped: %s", exc)

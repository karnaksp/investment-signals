"""Redis + JSON disk mirror adapter for Paper Trading accounts."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any

from tinvest_signal_engine.domain.paper_trading import PaperAccount

logger = logging.getLogger(__name__)

REDIS_PAPER_KEY = "trader:paper:accounts:v1"
DEFAULT_PAPER_MIRROR = "/var/lib/investment-signals-pro/config/paper-trading.json"


class RedisPaperTradingStore:
    def __init__(self, redis_client: Any, *, mirror_path: str | None = None) -> None:
        self._rc = redis_client
        self._mirror = Path(mirror_path or os.getenv("PAPER_TRADING_PATH") or DEFAULT_PAPER_MIRROR)

    def load_all(self) -> dict[str, PaperAccount]:
        raw = self._rc.get(REDIS_PAPER_KEY)
        if raw:
            try:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                data = json.loads(text)
                if isinstance(data, dict):
                    return {str(k): PaperAccount.from_dict(v) for k, v in data.items() if isinstance(v, dict)}
            except Exception as exc:
                logger.debug("Failed loading paper accounts from Redis: %s", exc)
        if self._mirror.is_file():
            try:
                data = json.loads(self._mirror.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    accs = {str(k): PaperAccount.from_dict(v) for k, v in data.items() if isinstance(v, dict)}
                    self._rc.set(REDIS_PAPER_KEY, json.dumps({k: v.to_dict() for k, v in accs.items()}, ensure_ascii=False))
                    return accs
            except Exception as exc:
                logger.debug("Failed restoring paper accounts from mirror %s: %s", self._mirror, exc)
        return {}

    def get_or_create(self, user_id: str, user_name: str) -> PaperAccount:
        accs = self.load_all()
        if user_id in accs:
            return accs[user_id]
        return PaperAccount(user_id=user_id, user_name=user_name)

    def save(self, account: PaperAccount) -> dict[str, PaperAccount]:
        accs = self.load_all()
        accs[account.user_id] = account
        # Cap to 50 accounts (zero-bloat)
        if len(accs) > 50:
            accs = dict(list(accs.items())[-50:])
        payload = json.dumps({k: v.to_dict() for k, v in accs.items()}, ensure_ascii=False)
        self._rc.set(REDIS_PAPER_KEY, payload)
        try:
            self._mirror.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._mirror.with_suffix(".tmp")
            tmp.write_text(payload, encoding="utf-8")
            tmp.replace(self._mirror)
        except Exception as exc:
            logger.debug("Failed persisting paper accounts mirror %s: %s", self._mirror, exc)
        return accs

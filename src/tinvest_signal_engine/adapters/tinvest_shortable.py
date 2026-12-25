"""T-Invest gRPC adapter and Redis cache for TQBR short availability."""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tinvest_signal_engine.domain.short_availability import ShortabilitySnapshot

logger = logging.getLogger(__name__)

KEY_TINVEST_SHORTABLE_TQBR = "market:tinvest:shortable_tqbr:v1"
SHORTABLE_TTL_SECONDS = 259_200  # 72 hours (survives 3-day weekends)
SHORTABLE_REFRESH_IF_TTL_BELOW = 216_000  # Refresh roughly every 12 hours when checked


def _resolve_tinvest_token(token: str | None = None) -> str:
    if token is not None and token.strip():
        return token.strip()
    token_file = (os.getenv("TINVEST_TOKEN_FILE") or "").strip()
    if token_file:
        path = Path(token_file)
        if path.is_file():
            content = path.read_text(encoding="utf-8").strip()
            if content:
                return content
    return (os.getenv("TINVEST_TOKEN") or "").strip()


def fetch_tinvest_tqbr_shortability(
    token: str | None = None,
    *,
    sandbox: bool = False,
) -> ShortabilitySnapshot | None:
    """Fetch TQBR shares from T-Invest gRPC API and partition by short_enabled_flag."""
    resolved = _resolve_tinvest_token(token)
    if not resolved:
        logger.debug("T-Invest token unavailable; skipping TQBR shortability refresh")
        return None
    try:
        from tinkoff.invest import Client
        from tinkoff.invest.constants import INVEST_GRPC_API_SANDBOX
        from tinkoff.invest.schemas import InstrumentStatus

        target = INVEST_GRPC_API_SANDBOX if sandbox else None
        shortable: set[str] = set()
        unshortable: set[str] = set()
        with Client(resolved, target=target, app_name="investment-signals-shortability") as client:
            resp = client.instruments.shares(
                instrument_status=InstrumentStatus.INSTRUMENT_STATUS_BASE
            )
            for share in resp.instruments:
                if str(share.class_code or "").strip().upper() != "TQBR":
                    continue
                ticker = str(share.ticker or "").strip().upper()
                if not ticker:
                    continue
                if bool(share.short_enabled_flag):
                    shortable.add(ticker)
                else:
                    unshortable.add(ticker)
        unshortable -= shortable
        snapshot = ShortabilitySnapshot(
            shortable_tickers=frozenset(shortable),
            unshortable_tickers=frozenset(unshortable),
        )
        return snapshot if snapshot.is_populated else None
    except Exception as exc:
        logger.warning(
            "Failed to fetch T-Invest TQBR shortability: %s: %s",
            type(exc).__name__,
            exc,
        )
        return None


class RedisTInvestShortableStore:
    """Compact Redis JSON store for TQBR short availability."""

    def __init__(self, rc: Any, *, key: str = KEY_TINVEST_SHORTABLE_TQBR) -> None:
        self._rc = rc
        self._key = key

    def load(self) -> ShortabilitySnapshot | None:
        if self._rc is None:
            return None
        try:
            raw = self._rc.get(self._key)
            if not raw:
                return None
            if isinstance(raw, bytes):
                raw = raw.decode("utf-8")
            data = json.loads(raw)
            if not isinstance(data, dict):
                return None
            shortable = frozenset(
                str(t).strip().upper()
                for t in (data.get("shortable") or ())
                if str(t).strip()
            )
            unshortable = frozenset(
                str(t).strip().upper()
                for t in (data.get("unshortable") or ())
                if str(t).strip()
            )
            snapshot = ShortabilitySnapshot(
                shortable_tickers=shortable,
                unshortable_tickers=unshortable,
            )
            return snapshot if snapshot.is_populated else None
        except Exception as exc:
            logger.debug("Failed to load TQBR shortability from Redis: %s", type(exc).__name__)
            return None

    def save(
        self,
        snapshot: ShortabilitySnapshot,
        *,
        updated_at: datetime | None = None,
    ) -> None:
        if self._rc is None or not snapshot.is_populated:
            return
        ts = (updated_at or datetime.now(tz=UTC)).astimezone(UTC).isoformat()
        payload = json.dumps(
            {
                "shortable": sorted(snapshot.shortable_tickers),
                "unshortable": sorted(snapshot.unshortable_tickers),
                "updated_at": ts,
            },
            ensure_ascii=False,
        )
        self._rc.set(self._key, payload, ex=SHORTABLE_TTL_SECONDS)

    def ttl(self) -> int:
        if self._rc is None:
            return -2
        try:
            return int(self._rc.ttl(self._key))
        except Exception:
            return -2


def ensure_tinvest_shortable_snapshot(
    rc: Any,
    *,
    force_refresh: bool = False,
    fetcher: Callable[[], ShortabilitySnapshot | None] | None = None,
) -> ShortabilitySnapshot | None:
    """Return cached TQBR shortability snapshot, refreshing when missing or aging."""
    store = RedisTInvestShortableStore(rc)
    cached = store.load()
    needs_refresh = force_refresh or cached is None or store.ttl() < SHORTABLE_REFRESH_IF_TTL_BELOW
    if not needs_refresh:
        return cached
    fetch_fn = fetcher if fetcher is not None else fetch_tinvest_tqbr_shortability
    fresh = fetch_fn()
    if fresh is not None and fresh.is_populated:
        store.save(fresh)
        return fresh
    return cached

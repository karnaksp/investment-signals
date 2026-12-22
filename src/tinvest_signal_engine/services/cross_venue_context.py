"""Shared cross-venue context helpers for shadow evaluator and detector-1."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from tinvest_signal_engine.domain.global_venues import (
        BasisHistoryStats,
        ExternalVenueQuote,
    )

logger = logging.getLogger(__name__)

_MAX_QUOTE_AGE_SECONDS = 600.0


@dataclass(frozen=True, slots=True)
class CrossVenueContext:
    """Cached global venue context injected into ``detector-1`` 5m evaluation."""

    quotes: tuple[ExternalVenueQuote, ...]
    basis_stats: dict[str, BasisHistoryStats]
    moex_prices: dict[str, dict[str, float]]
    tier1_news_tickers: frozenset[str] = frozenset()


def collect_active_tier1_news_tickers(
    rc: Any,
    tickers: Sequence[str],
    *,
    max_age_hours: int = 12,
) -> frozenset[str]:
    """Return uppercase tickers with recent Tier-1 / HIGH / CRITICAL news in RedisNewsHubStore."""
    if rc is None or not tickers:
        return frozenset()
    active: set[str] = set()
    try:
        hub = RedisNewsHubStore(rc)
        for tk in tickers:
            arts = hub.get_recent_news(tk, max_age_hours=max_age_hours, limit=2)
            if any(
                getattr(a, "importance", "") in {"HIGH", "CRITICAL"}
                or getattr(a, "tier", 9) == 1
                for a in arts
            ):
                active.add(tk.upper())
    except Exception as exc:
        logger.debug("Tier-1 news ticker lookup skipped: %s", exc)
    return frozenset(active)


def _newest_quote_age_seconds(quotes: Sequence[ExternalVenueQuote], now_utc: datetime) -> float | None:
    newest: datetime | None = None
    for q in quotes:
        if not q.captured_at:
            continue
        try:
            dt = datetime.fromisoformat(q.captured_at)
        except ValueError:
            continue
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        if newest is None or dt > newest:
            newest = dt
    if newest is None:
        return None
    ref = now_utc.replace(tzinfo=UTC) if now_utc.tzinfo is None else now_utc.astimezone(UTC)
    return (ref - newest).total_seconds()


class RedisCrossVenueContextProvider:
    """Fail-open cached Redis provider supplying global venue snapshots to ``detector-1``."""

    def __init__(
        self,
        *,
        cache_seconds: float = 20.0,
        redis_factory: Callable[[], Any] | None = None,
    ) -> None:
        self._cache_seconds = max(0.0, float(cache_seconds))
        self._redis_factory = redis_factory
        self._rc: Any = None
        self._cache: dict[bool, tuple[float, CrossVenueContext | None]] = {}

    def _get_redis(self) -> Any:
        if self._rc is not None:
            return self._rc
        if self._redis_factory is not None:
            self._rc = self._redis_factory()
            return self._rc
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        self._rc = build_redis_client()
        return self._rc

    def __call__(self, now_utc: datetime, *, weekend: bool = False) -> CrossVenueContext | None:
        now_mono = time.monotonic()
        cached = self._cache.get(weekend)
        if cached is not None and (now_mono - cached[0]) < self._cache_seconds:
            return cached[1]
        try:
            rc = self._get_redis()
            if rc is None:
                self._cache[weekend] = (now_mono, None)
                return None
            from tinvest_signal_engine.adapters.redis_global_venues import (
                RedisGlobalVenueStore,
            )

            gv_store = RedisGlobalVenueStore(rc)
            quotes = gv_store.load_quotes()
            if not quotes:
                self._cache[weekend] = (now_mono, None)
                return None
            age = _newest_quote_age_seconds(quotes, now_utc)
            if age is not None and age > _MAX_QUOTE_AGE_SECONDS:
                self._cache[weekend] = (now_mono, None)
                return None
            basis_stats = gv_store.load_basis_stats()
            raw_prices = rc.get("market:moex:prices")
            moex_prices: dict[str, dict[str, float]] = {}
            if raw_prices:
                text = (
                    raw_prices.decode("utf-8")
                    if isinstance(raw_prices, (bytes, bytearray))
                    else str(raw_prices)
                )
                parsed = json.loads(text)
                if isinstance(parsed, dict):
                    moex_prices = parsed
            tier1: frozenset[str] = frozenset()
            if weekend:
                neo_tickers = sorted(
                    {
                        lt
                        for q in quotes
                        if q.asset_group == "us_equity"
                        for lt in q.local_tickers
                        if lt
                    }
                )
                tier1 = collect_active_tier1_news_tickers(rc, neo_tickers)
            ctx = CrossVenueContext(
                quotes=quotes,
                basis_stats=basis_stats,
                moex_prices=moex_prices,
                tier1_news_tickers=tier1,
            )
            self._cache[weekend] = (now_mono, ctx)
        except Exception as exc:
            logger.debug("RedisCrossVenueContextProvider failed (fail-open): %s", exc)
            self._rc = None
            self._cache[weekend] = (now_mono, None)
            return None
        else:
            return ctx

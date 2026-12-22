"""Composition root for refreshing and reading multi-venue global market data."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

from tinvest_signal_engine.adapters.okx_venue_adapter import OkxPublicVenueAdapter
from tinvest_signal_engine.adapters.redis_global_venues import RedisGlobalVenueStore
from tinvest_signal_engine.adapters.tradingview_scanner_adapter import (
    TradingViewScannerAdapter,
)
from tinvest_signal_engine.application.global_venues import RefreshGlobalVenuesUseCase
from tinvest_signal_engine.domain.global_venues import (
    CrossVenueSnapshot,
    ExternalVenueQuote,
    compute_cross_venue_snapshot,
)

logger = logging.getLogger(__name__)
KEY_MOEX_PRICES = "market:moex:prices"


def _load_moex_prices(rc: Any) -> dict[str, dict[str, Any]]:
    if rc is None:
        return {}
    try:
        raw = rc.get(KEY_MOEX_PRICES)
        if not raw:
            return {}
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        parsed = json.loads(text)
        return parsed if isinstance(parsed, dict) else {}
    except Exception as exc:
        logger.debug("Failed loading %s for global venues: %s", KEY_MOEX_PRICES, exc)
        return {}


def refresh_global_venues_once(rc: Any) -> tuple[tuple[ExternalVenueQuote, ...], CrossVenueSnapshot]:
    """Fetch OKX + TradingView batches, persist quotes/snapshot in Redis, and return them."""
    okx = OkxPublicVenueAdapter()
    tv = TradingViewScannerAdapter()
    store = RedisGlobalVenueStore(rc)
    try:
        use_case = RefreshGlobalVenuesUseCase(feeds=(okx, tv), store=store)
        quotes, snapshot = use_case.execute(
            moex_prices=_load_moex_prices(rc),
            updated_at=datetime.now(tz=UTC).isoformat(),
        )
        logger.debug(
            "Global venues refreshed: count=%d venues=%s signals=%d",
            len(quotes),
            snapshot.venue_counts,
            len(snapshot.signals),
        )
        return quotes, snapshot
    finally:
        okx.close()
        tv.close()


def load_global_venues_view(rc: Any) -> tuple[tuple[ExternalVenueQuote, ...], CrossVenueSnapshot]:
    """Load cached global venue quotes/snapshot from Redis, refreshing on demand if empty."""
    store = RedisGlobalVenueStore(rc)
    quotes = store.load_quotes()
    snapshot = store.load_snapshot()
    if not quotes:
        return refresh_global_venues_once(rc)
    if snapshot is None:
        snapshot = compute_cross_venue_snapshot(
            quotes,
            _load_moex_prices(rc),
            updated_at=datetime.now(tz=UTC).isoformat(),
        )
    return quotes, snapshot

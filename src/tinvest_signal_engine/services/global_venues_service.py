"""Composition root for refreshing and reading multi-venue global market data."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

from tinvest_signal_engine.adapters.clickhouse_global_venues import (
    ClickHouseGlobalVenueStore,
)
from tinvest_signal_engine.adapters.okx_venue_adapter import OkxPublicVenueAdapter
from tinvest_signal_engine.adapters.redis_global_venues import RedisGlobalVenueStore
from tinvest_signal_engine.adapters.tradingview_scanner_adapter import (
    TradingViewScannerAdapter,
)
from tinvest_signal_engine.application.global_venues import RefreshGlobalVenuesUseCase
from tinvest_signal_engine.domain.global_venues import (
    BasisHistoryStats,
    CrossVenueSnapshot,
    ExternalVenueQuote,
    compute_cross_venue_snapshot,
    merge_external_venue_quotes,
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


def _resolve_basis_stats(
    store: RedisGlobalVenueStore,
    ch_store: ClickHouseGlobalVenueStore | None,
) -> dict[str, BasisHistoryStats]:
    cached = store.load_basis_stats()
    if cached:
        return cached
    merged: dict[str, BasisHistoryStats] = {}
    if ch_store is not None:
        merged.update(ch_store.query_rolling_basis_stats(lookback_hours=72))
    existing_snap = store.load_snapshot()
    if existing_snap is not None:
        ring_tickers = sorted({c.local_ticker.upper() for c in existing_snap.comparisons if c.local_ticker})
        ring_stats = store.load_ring_basis_stats(ring_tickers)
        for tk, st in ring_stats.items():
            cur = merged.get(tk)
            if cur is None or st.sample_count > cur.sample_count:
                merged[tk] = st
    if merged:
        store.save_basis_stats(merged)
    return merged


def refresh_global_venues_once(
    rc: Any,
    *,
    persist_clickhouse: bool = True,
) -> tuple[tuple[ExternalVenueQuote, ...], CrossVenueSnapshot]:
    """Fetch OKX + TradingView batches, persist in Redis/ClickHouse, and return them."""
    okx = OkxPublicVenueAdapter()
    tv = TradingViewScannerAdapter()
    store = RedisGlobalVenueStore(rc)
    ch_store = ClickHouseGlobalVenueStore() if persist_clickhouse else None
    try:
        basis_stats = _resolve_basis_stats(store, ch_store)
        use_case = RefreshGlobalVenuesUseCase(feeds=(okx, tv), store=store)
        quotes, snapshot = use_case.execute(
            moex_prices=_load_moex_prices(rc),
            basis_stats=basis_stats,
            updated_at=datetime.now(tz=UTC).isoformat(),
        )
        if snapshot.comparisons:
            store.append_basis_samples(snapshot.comparisons)
            if not basis_stats:
                ring_tickers = sorted({c.local_ticker.upper() for c in snapshot.comparisons if c.local_ticker})
                ring_stats = store.load_ring_basis_stats(ring_tickers)
                if ring_stats:
                    store.save_basis_stats(ring_stats)
        if ch_store is not None and quotes:
            inserted = ch_store.insert_snapshot(quotes, snapshot)
            logger.debug("Global venues persisted to ClickHouse: rows=%d", inserted)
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


def refresh_okx_crypto_fast_once(
    rc: Any,
) -> tuple[tuple[ExternalVenueQuote, ...], CrossVenueSnapshot]:
    """Fast 15s OKX top-3 crypto update merged into cached Redis global venues."""
    store = RedisGlobalVenueStore(rc)
    existing = store.load_quotes()
    okx = OkxPublicVenueAdapter(timeout_seconds=4.0)
    try:
        fresh = okx.fetch_fast_crypto_quotes()
    finally:
        okx.close()
    if not fresh:
        snap = store.load_snapshot()
        return existing, snap or compute_cross_venue_snapshot(existing, _load_moex_prices(rc))
    merged = merge_external_venue_quotes(existing, fresh)
    store.save_quotes(merged)
    basis_stats = store.load_basis_stats()
    snapshot = compute_cross_venue_snapshot(
        merged,
        _load_moex_prices(rc),
        basis_stats=basis_stats,
        updated_at=datetime.now(tz=UTC).isoformat(),
    )
    store.save_snapshot(snapshot)
    return merged, snapshot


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

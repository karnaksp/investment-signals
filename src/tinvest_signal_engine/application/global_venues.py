"""Application ports and use case for multi-venue global market data refresh."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Protocol

from tinvest_signal_engine.domain.global_venues import (
    BasisHistoryStats,
    CrossVenueSnapshot,
    ExternalVenueQuote,
    compute_cross_venue_snapshot,
    merge_external_venue_quotes,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

logger = logging.getLogger(__name__)


class GlobalVenueFeedPort(Protocol):
    def fetch_quotes(self) -> tuple[ExternalVenueQuote, ...]: ...


class GlobalVenueStorePort(Protocol):
    def save_quotes(self, quotes: Sequence[ExternalVenueQuote]) -> None: ...
    def load_quotes(self) -> tuple[ExternalVenueQuote, ...]: ...
    def save_snapshot(self, snapshot: CrossVenueSnapshot) -> None: ...
    def load_snapshot(self) -> CrossVenueSnapshot | None: ...


class RefreshGlobalVenuesUseCase:
    """Collect quotes from all external venue feeds, tolerate partial failures, and persist."""

    def __init__(
        self,
        *,
        feeds: Sequence[GlobalVenueFeedPort],
        store: GlobalVenueStorePort,
    ) -> None:
        self._feeds = tuple(feeds)
        self._store = store

    def execute(
        self,
        *,
        moex_prices: Mapping[str, Mapping[str, float]] | None = None,
        basis_stats: Mapping[str, BasisHistoryStats] | None = None,
        updated_at: str = "",
    ) -> tuple[tuple[ExternalVenueQuote, ...], CrossVenueSnapshot]:
        collected: tuple[ExternalVenueQuote, ...] = ()
        for feed in self._feeds:
            try:
                batch = feed.fetch_quotes()
            except Exception as exc:
                logger.warning(
                    "Global venue feed %s failed (non-fatal): %s",
                    type(feed).__name__,
                    exc,
                )
                continue
            if batch:
                collected = merge_external_venue_quotes(collected, batch)

        quotes = collected
        if quotes:
            self._store.save_quotes(quotes)
        else:
            quotes = self._store.load_quotes()

        snapshot = compute_cross_venue_snapshot(
            quotes,
            moex_prices or {},
            basis_stats=basis_stats,
            updated_at=updated_at,
        )
        if quotes:
            self._store.save_snapshot(snapshot)
        return quotes, snapshot

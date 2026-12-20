"""Application use case and ports for Market Regime Engine."""

from __future__ import annotations

from datetime import datetime, UTC
from typing import Protocol, TYPE_CHECKING

from tinvest_signal_engine.domain.market_regime import (
    CalendarEvent,
    GlobalQuote,
    MarketRegimeSnapshot,
    build_market_regime_snapshot,
)

if TYPE_CHECKING:
    from collections.abc import Callable


class GlobalQuoteProviderPort(Protocol):
    """Port for fetching latest global benchmark quotes."""

    def fetch_quotes(self) -> tuple[GlobalQuote, ...]: ...


class MoexCalendarProviderPort(Protocol):
    """Port for fetching upcoming Russian market calendar events."""

    def fetch_events(self, *, at: datetime) -> tuple[CalendarEvent, ...]: ...


class MoexIntradayStatsPort(Protocol):
    """Port for fetching lightweight IMOEX / FX / breadth metrics."""

    def fetch_stats(self, *, at: datetime) -> dict[str, float | None]: ...


class MarketRegimeStorePort(Protocol):
    """Port for bounded ephemeral storage of the latest regime snapshot."""

    def save_regime(self, snapshot: MarketRegimeSnapshot) -> None: ...

    def load_regime(self) -> MarketRegimeSnapshot | None: ...

    def save_global_quotes(self, quotes: tuple[GlobalQuote, ...]) -> None: ...

    def load_global_quotes(self) -> tuple[GlobalQuote, ...]: ...


class MarketRegimeUseCase:
    """Computes and publishes the real-time Russian market regime snapshot."""

    def __init__(
        self,
        *,
        quote_provider: GlobalQuoteProviderPort,
        calendar_provider: MoexCalendarProviderPort,
        intraday_stats: MoexIntradayStatsPort,
        store: MarketRegimeStorePort,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._quotes = quote_provider
        self._calendar = calendar_provider
        self._stats = intraday_stats
        self._store = store
        self._clock = clock or (lambda: datetime.now(tz=UTC))

    def refresh(self) -> MarketRegimeSnapshot:
        now = self._clock()
        quotes = self._quotes.fetch_quotes()
        if quotes:
            self._store.save_global_quotes(quotes)
        else:
            quotes = self._store.load_global_quotes()

        events = self._calendar.fetch_events(at=now)
        stats = self._stats.fetch_stats(at=now)

        impulses: dict[str, float] = {}
        for q in quotes:
            if q.change_pct is not None:
                impulses[q.symbol] = round(q.change_pct, 3)

        today_str = now.date().isoformat()
        has_div = any(
            ev.category == "DIVIDEND" and ev.event_date == today_str
            for ev in events
        )
        snapshot = build_market_regime_snapshot(
            at=now,
            imoex_change_pct=stats.get("imoex_change_pct"),
            rub_change_pct=stats.get("rub_change_pct"),
            breadth_advancing_ratio=stats.get("breadth_advancing_ratio"),
            avg_spread_bps=stats.get("avg_spread_bps"),
            commodity_impulses=impulses,
            calendar_events=events,
            has_dividend_cutoff_today=has_div,
        )
        self._store.save_regime(snapshot)
        return snapshot

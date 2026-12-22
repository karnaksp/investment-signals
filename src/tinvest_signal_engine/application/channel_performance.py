"""Application use case for generating the weekly channel performance dashboard."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.channel_performance import (
    EVALUATION_HORIZONS_SECONDS,
    ChannelPerformanceReport,
    SignalOutcomeObservation,
    build_channel_performance_report,
    compute_best_horizon_outcome,
    resolve_signal_direction,
    simulate_bot_scenario_trade,
)

_MSK = ZoneInfo("Europe/Moscow")


@dataclass(frozen=True, slots=True)
class DeliveredSignalCandidate:
    signal_id: str
    ticker: str
    instrument_id: str
    signal_type: str
    detected_at: datetime
    metric_value: float | None
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class ForwardPriceWindow:
    entry_price: float | None
    horizon_prices: tuple[float, ...]
    horizon_points: tuple[tuple[int, float], ...] = ()
    forward_prices: tuple[float, ...] = ()


class DeliveredSignalSource(Protocol):
    def load_delivered_signals(
        self,
        *,
        since: datetime,
        until: datetime,
    ) -> tuple[DeliveredSignalCandidate, ...]: ...


class ForwardPriceSeriesSource(Protocol):
    def load_price_window(
        self,
        *,
        instrument_id: str,
        signal_at: datetime,
        horizons_seconds: tuple[int, ...],
        payload_price: float | None = None,
    ) -> ForwardPriceWindow: ...


class ChannelPerformancePublisher(Protocol):
    def publish(self, report: ChannelPerformanceReport) -> None: ...


class GenerateChannelPerformanceReport:
    """Evaluate delivered directional signals across available horizons and summarize."""

    def __init__(
        self,
        *,
        signal_source: DeliveredSignalSource,
        price_source: ForwardPriceSeriesSource,
        publisher: ChannelPerformancePublisher | None = None,
        horizons_seconds: tuple[int, ...] = EVALUATION_HORIZONS_SECONDS,
        min_week_signals: int = 5,
    ) -> None:
        self._signal_source = signal_source
        self._price_source = price_source
        self._publisher = publisher
        self._horizons_seconds = horizons_seconds
        self._min_week_signals = max(1, min_week_signals)

    def execute(
        self,
        *,
        as_of: datetime,
        lookback_days: int = 7,
        fallback_days: int = 30,
        send: bool = True,
        type_limit: int = 4,
        since_override: datetime | None = None,
    ) -> ChannelPerformanceReport:
        if as_of.utcoffset() is None:
            raise ValueError("as_of timestamp must be timezone-aware")
        if since_override is not None and since_override.utcoffset() is None:
            raise ValueError("since_override timestamp must be timezone-aware")

        if since_override is not None:
            since = since_override
            observations = self._evaluate_window(since=since, until=as_of)
        else:
            since = as_of - timedelta(days=lookback_days)
            observations = self._evaluate_window(since=since, until=as_of)

            if len(observations) < self._min_week_signals and fallback_days > lookback_days:
                since = as_of - timedelta(days=fallback_days)
                observations = self._evaluate_window(since=since, until=as_of)

        report = build_channel_performance_report(
            observations,
            period_start=since.astimezone(_MSK).date(),
            period_end=as_of.astimezone(_MSK).date(),
            type_limit=type_limit,
        )
        if send and self._publisher is not None and report.total_evaluated > 0:
            self._publisher.publish(report)
        return report

    def _evaluate_window(
        self,
        *,
        since: datetime,
        until: datetime,
    ) -> list[SignalOutcomeObservation]:
        candidates = self._signal_source.load_delivered_signals(since=since, until=until)
        max_horizon_s = max(self._horizons_seconds, default=14400)
        until_day = until.astimezone(_MSK).date()
        observations: list[SignalOutcomeObservation] = []
        for candidate in candidates:
            direction = resolve_signal_direction(
                candidate.signal_type,
                candidate.payload,
                candidate.metric_value,
            )
            if direction is None:
                continue
            payload_price = _extract_payload_price(candidate.payload)
            window = self._price_source.load_price_window(
                instrument_id=candidate.instrument_id,
                signal_at=candidate.detected_at,
                horizons_seconds=self._horizons_seconds,
                payload_price=payload_price,
            )
            if window.entry_price is None:
                continue
            points = (
                window.horizon_points or tuple(zip(self._horizons_seconds, window.horizon_prices, strict=False))
            )
            outcome = compute_best_horizon_outcome(
                direction=direction,
                entry_price=window.entry_price,
                horizon_prices=points,
            )
            if outcome is None:
                continue
            best_pct, best_horizon_seconds = outcome
            target_px, stop_px = _extract_explicit_bot_levels(candidate.payload)
            bot_outcome: str | None = None
            bot_net_return_pct: float | None = None
            if target_px is not None and stop_px is not None and window.forward_prices:
                is_window_closed = (
                    (until - candidate.detected_at).total_seconds() >= max_horizon_s
                    or candidate.detected_at.astimezone(_MSK).date() < until_day
                )
                bot_sim = simulate_bot_scenario_trade(
                    direction=direction,
                    entry_price=window.entry_price,
                    target_price=target_px,
                    stop_price=stop_px,
                    forward_prices=window.forward_prices,
                    is_window_closed=is_window_closed,
                )
                if bot_sim is not None:
                    bot_outcome, bot_net_return_pct = bot_sim
            observations.append(
                SignalOutcomeObservation(
                    signal_id=candidate.signal_id,
                    ticker=candidate.ticker,
                    instrument_id=candidate.instrument_id,
                    signal_type=candidate.signal_type,
                    direction=direction,
                    detected_at=candidate.detected_at,
                    entry_price=window.entry_price,
                    best_return_pct=best_pct,
                    best_horizon_seconds=best_horizon_seconds,
                    bot_outcome=bot_outcome,
                    bot_net_return_pct=bot_net_return_pct,
                )
            )
        return observations


def _extract_explicit_bot_levels(payload: dict[str, Any]) -> tuple[float | None, float | None]:
    raw_tp = payload.get("target_price")
    raw_sl = payload.get("stop_price")
    if not isinstance(raw_sl, (int, float)) or raw_sl <= 0:
        raw_sl = payload.get("invalidation_price")
    tp = float(raw_tp) if isinstance(raw_tp, (int, float)) and raw_tp > 0 else None
    sl = float(raw_sl) if isinstance(raw_sl, (int, float)) and raw_sl > 0 else None
    return tp, sl


def _extract_payload_price(payload: dict[str, Any]) -> float | None:
    for key in ("price", "current_price", "last_price", "entry_price"):
        val = payload.get(key)
        if isinstance(val, (int, float)) and val > 0:
            return float(val)
    return None

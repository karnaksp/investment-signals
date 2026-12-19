"""Domain models and pure calculations for the Telegram channel performance card."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from statistics import median
from typing import Any, Sequence


EVALUATION_HORIZONS_SECONDS: tuple[int, ...] = (
    60,
    300,
    900,
    1800,
    3600,
    7200,
    14400,
)

SIGNAL_TYPE_LABELS_RU: dict[str, str] = {
    "price_jump": "Импульс цены",
    "aggressive_trade_burst": "Крупные сделки",
    "confirmed_impulse_long": "Подтверждённый импульс",
    "confirmed_impulse_short": "Подтверждённый импульс",
    "bull_trap_short": "Ложный пробой вверх",
    "bear_trap_long": "Ложный пробой вниз",
    "absorption_pinbar_long": "Поглощение покупателем",
    "absorption_pinbar_short": "Поглощение продавцом",
    "ib_sweep_long": "Снятие стопов снизу",
    "ib_sweep_short": "Снятие стопов сверху",
    "impulse_shelf_long": "Пробой полки вверх",
    "impulse_shelf_short": "Пробой полки вниз",
    "oi_squeeze_breakout_long": "Шорт-сквиз",
    "oi_squeeze_breakout_short": "Лонг-сквиз",
    "cross_metal_lead_lag_long": "Импульс по металлам",
    "cross_metal_lead_lag_short": "Импульс по металлам",
    "us_judas_long": "Ложный вынос на открытии США",
    "us_judas_short": "Ложный вынос на открытии США",
    "pdl_sweep_long": "Снятие минимума дня",
    "pdh_sweep_short": "Снятие максимума дня",
    "trapped_aggressor_long": "Ловушка продавцов",
    "trapped_aggressor_short": "Ловушка покупателей",
    "fvg_retest_long": "Ре-тест имбаланса",
    "fvg_retest_short": "Ре-тест имбаланса",
    "futures_positioning": "Позиционирование",
}


def display_signal_label(signal_type: str) -> str:
    """Return a trader-friendly Russian label for a directional signal type."""
    if signal_type in SIGNAL_TYPE_LABELS_RU:
        return SIGNAL_TYPE_LABELS_RU[signal_type]
    if signal_type.endswith("_long"):
        return "Сигнал вверх"
    if signal_type.endswith("_short"):
        return "Сигнал вниз"
    return signal_type.replace("_", " ").capitalize()


def resolve_signal_direction(
    signal_type: str,
    payload: dict[str, Any] | None = None,
    metric_value: float | None = None,
) -> str | None:
    """Resolve 'long' or 'short' for directional signals; None for non-directional."""
    if signal_type.endswith("_long"):
        return "long"
    if signal_type.endswith("_short"):
        return "short"
    if payload:
        raw = str(payload.get("direction") or payload.get("side") or "").strip().lower()
        if raw in {"long", "buy", "up", "bull", "bullish"}:
            return "long"
        if raw in {"short", "sell", "down", "bear", "bearish"}:
            return "short"
    if signal_type in {"price_jump", "aggressive_trade_burst", "futures_positioning"}:
        if payload:
            for key in ("signed_return_bps", "price_change_pct", "return_pct", "delta_pct"):
                val = payload.get(key)
                if isinstance(val, (int, float)) and val != 0:
                    return "long" if val > 0 else "short"
        if metric_value is not None and metric_value != 0:
            return "long" if metric_value > 0 else "short"
    return None


def compute_best_horizon_outcome(
    *,
    direction: str,
    entry_price: float,
    horizon_prices: Sequence[tuple[int, float]],
) -> tuple[float, int] | None:
    """Return (max directional return pct, horizon_seconds) across available horizons."""
    if entry_price <= 0 or not horizon_prices:
        return None
    if direction not in {"long", "short"}:
        raise ValueError(f"Unsupported direction: {direction}")
    best: tuple[float, int] | None = None
    for horizon_seconds, price in horizon_prices:
        if price <= 0:
            continue
        pct = (
            (price - entry_price) / entry_price * 100.0
            if direction == "long"
            else (entry_price - price) / entry_price * 100.0
        )
        if best is None or pct > best[0]:
            best = (pct, horizon_seconds)
    return best


def compute_best_horizon_return_pct(
    *,
    direction: str,
    entry_price: float,
    horizon_prices: Sequence[float],
) -> float | None:
    """Return the maximum directional percentage return across available horizons."""
    outcome = compute_best_horizon_outcome(
        direction=direction,
        entry_price=entry_price,
        horizon_prices=tuple((0, price) for price in horizon_prices),
    )
    return outcome[0] if outcome is not None else None


@dataclass(frozen=True, slots=True)
class SignalOutcomeObservation:
    signal_id: str
    ticker: str
    instrument_id: str
    signal_type: str
    direction: str
    detected_at: datetime
    entry_price: float
    best_return_pct: float
    best_horizon_seconds: int = 0


@dataclass(frozen=True, slots=True)
class SignalTypeSummary:
    label: str
    total_count: int
    positive_count: int
    total_return_pct: float
    best_return_pct: float
    best_ticker: str = ""

    @property
    def positive_share_pct(self) -> float:
        return (self.positive_count / self.total_count * 100.0) if self.total_count else 0.0


@dataclass(frozen=True, slots=True)
class HorizonBucketSummary:
    horizon_seconds: int
    label: str
    total_count: int
    positive_count: int
    total_return_pct: float
    avg_return_pct: float


@dataclass(frozen=True, slots=True)
class ChannelPerformanceReport:
    period_start: date
    period_end: date
    total_evaluated: int
    positive_count: int
    negative_count: int
    total_return_pct: float
    avg_positive_return_pct: float
    avg_negative_return_pct: float
    median_realization_minutes: float
    equity_curve: tuple[float, ...]
    by_horizon: tuple[HorizonBucketSummary, ...]
    best_signal: SignalOutcomeObservation | None
    top_signals: tuple[SignalOutcomeObservation, ...]
    by_type: tuple[SignalTypeSummary, ...]

    @property
    def win_rate_pct(self) -> float:
        return (self.positive_count / self.total_evaluated * 100.0) if self.total_evaluated else 0.0


def build_channel_performance_report(
    observations: Sequence[SignalOutcomeObservation],
    *,
    period_start: date,
    period_end: date,
    top_limit: int = 5,
    type_limit: int = 4,
) -> ChannelPerformanceReport:
    """Aggregate evaluated delivered signals into a subscriber-facing summary."""
    total_evaluated = len(observations)
    positives = [obs for obs in observations if obs.best_return_pct > 0]
    negatives = [obs for obs in observations if obs.best_return_pct <= 0]
    positive_count = len(positives)
    negative_count = len(negatives)
    total_return_pct = sum(obs.best_return_pct for obs in observations)
    avg_positive_return_pct = (
        sum(obs.best_return_pct for obs in positives) / positive_count
        if positive_count
        else 0.0
    )
    avg_negative_return_pct = (
        sum(obs.best_return_pct for obs in negatives) / negative_count
        if negative_count
        else 0.0
    )
    realization_minutes = [
        obs.best_horizon_seconds / 60.0
        for obs in observations
        if obs.best_horizon_seconds > 0
    ]
    median_realization_minutes = (
        float(median(realization_minutes)) if realization_minutes else 0.0
    )
    chronological = sorted(observations, key=lambda item: item.detected_at)
    curve: list[float] = [0.0]
    running = 0.0
    for item in chronological:
        running += item.best_return_pct
        curve.append(running)
    ranked = sorted(positives, key=lambda item: item.best_return_pct, reverse=True)
    best_signal = ranked[0] if ranked else None
    top_signals = tuple(ranked[:top_limit])

    grouped: dict[str, list[SignalOutcomeObservation]] = {}
    for obs in observations:
        grouped.setdefault(display_signal_label(obs.signal_type), []).append(obs)

    type_rows: list[SignalTypeSummary] = []
    for label, items in grouped.items():
        pos_items = [x for x in items if x.best_return_pct > 0]
        best_item = max(items, key=lambda x: x.best_return_pct)
        type_rows.append(
            SignalTypeSummary(
                label=label,
                total_count=len(items),
                positive_count=len(pos_items),
                total_return_pct=sum(x.best_return_pct for x in items),
                best_return_pct=best_item.best_return_pct,
                best_ticker=best_item.ticker,
            )
        )
    type_rows.sort(key=lambda row: (row.total_return_pct, row.positive_count, row.total_count), reverse=True)

    horizon_groups: dict[int, list[SignalOutcomeObservation]] = {}
    for obs in observations:
        if obs.best_horizon_seconds > 0:
            horizon_groups.setdefault(obs.best_horizon_seconds, []).append(obs)
    by_horizon: list[HorizonBucketSummary] = []
    for sec in EVALUATION_HORIZONS_SECONDS:
        items = horizon_groups.get(sec, [])
        if not items and not horizon_groups:
            continue
        mins = sec // 60
        lbl = f"{mins}м" if mins < 60 else f"{mins // 60}ч"
        cnt = len(items)
        pos_cnt = sum(1 for x in items if x.best_return_pct > 0)
        tot_ret = sum(x.best_return_pct for x in items)
        by_horizon.append(
            HorizonBucketSummary(
                horizon_seconds=sec,
                label=lbl,
                total_count=cnt,
                positive_count=pos_cnt,
                total_return_pct=tot_ret,
                avg_return_pct=(tot_ret / cnt) if cnt else 0.0,
            )
        )

    return ChannelPerformanceReport(
        period_start=period_start,
        period_end=period_end,
        total_evaluated=total_evaluated,
        positive_count=positive_count,
        negative_count=negative_count,
        total_return_pct=total_return_pct,
        avg_positive_return_pct=avg_positive_return_pct,
        avg_negative_return_pct=avg_negative_return_pct,
        median_realization_minutes=median_realization_minutes,
        equity_curve=tuple(curve),
        by_horizon=tuple(by_horizon),
        best_signal=best_signal,
        top_signals=top_signals,
        by_type=tuple(type_rows[:type_limit]),
    )

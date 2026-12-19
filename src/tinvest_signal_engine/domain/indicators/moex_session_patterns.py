"""Moscow Exchange session-schedule shadow patterns (morning gap, evening dislocation, clearing trap)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time
from typing import Literal
from zoneinfo import ZoneInfo

_MSK = ZoneInfo("Europe/Moscow")

MOEX_SESSION_PATTERN_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "morning_open_gap_play_long",
        "morning_open_gap_play_short",
        "morning_gap_continuation_long",
        "morning_gap_continuation_short",
        "evening_thin_dislocation_long",
        "evening_thin_dislocation_short",
        "clearing_trap_rebound_long",
        "clearing_trap_rebound_short",
        "clearing_momentum_long",
        "clearing_momentum_short",
    }
)


@dataclass(frozen=True, slots=True)
class SessionPatternSignal:
    signal_type: str
    ticker: str
    reference_price: float
    current_price: float
    deviation_bps: float
    reason_ru: str


def detect_morning_open_gap_play(
    *,
    ticker: str,
    at: datetime,
    prev_main_close: float,
    morning_price: float,
    open_price: float,
    min_gap_bps: float = 45.0,
    min_reversal_fraction: float = 0.25,
) -> SessionPatternSignal | None:
    """Detect rejection of thin morning-session drift right after 10:00 MSK main open."""
    local = at.astimezone(_MSK)
    if local.weekday() >= 5 or not (time(10, 0) <= local.time() <= time(10, 35)):
        return None
    if prev_main_close <= 0 or morning_price <= 0 or open_price <= 0:
        return None
    morning_gap = morning_price - prev_main_close
    gap_bps = (morning_gap / prev_main_close) * 10_000.0
    if abs(gap_bps) < min_gap_bps:
        return None
    retrace = morning_price - open_price
    if gap_bps > 0 and retrace >= morning_gap * min_reversal_fraction:
        return SessionPatternSignal(
            signal_type="morning_open_gap_play_short",
            ticker=ticker,
            reference_price=prev_main_close,
            current_price=open_price,
            deviation_bps=round(gap_bps, 2),
            reason_ru="Откат тонкого утреннего роста на открытии основной сессии",
        )
    if gap_bps < 0 and retrace <= morning_gap * min_reversal_fraction:
        return SessionPatternSignal(
            signal_type="morning_open_gap_play_long",
            ticker=ticker,
            reference_price=prev_main_close,
            current_price=open_price,
            deviation_bps=round(gap_bps, 2),
            reason_ru="Выкуп тонкого утреннего пролива на открытии основной сессии",
        )
    return None


def detect_evening_thin_dislocation(
    *,
    ticker: str,
    at: datetime,
    main_session_vwap: float,
    current_price: float,
    has_tier1_news: bool = False,
    min_dislocation_bps: float = 55.0,
) -> SessionPatternSignal | None:
    """Detect news-less evening-session spikes likely to mean-revert toward main VWAP."""
    local = at.astimezone(_MSK)
    if local.weekday() >= 5 or has_tier1_news:
        return None
    if not (time(19, 10) <= local.time() <= time(23, 30)):
        return None
    if main_session_vwap <= 0 or current_price <= 0:
        return None
    dev_bps = ((current_price - main_session_vwap) / main_session_vwap) * 10_000.0
    if abs(dev_bps) < min_dislocation_bps:
        return None
    sig_type: Literal["evening_thin_dislocation_long", "evening_thin_dislocation_short"] = (
        "evening_thin_dislocation_short" if dev_bps > 0 else "evening_thin_dislocation_long"
    )
    return SessionPatternSignal(
        signal_type=sig_type,
        ticker=ticker,
        reference_price=main_session_vwap,
        current_price=current_price,
        deviation_bps=round(dev_bps, 2),
        reason_ru="Выброс на тонкой вечерней сессии без новости против дневного VWAP",
    )


def detect_clearing_trap_rebound(
    *,
    ticker: str,
    at: datetime,
    pre_clearing_price: float,
    sweep_extreme: float,
    rebound_price: float,
    min_sweep_bps: float = 25.0,
) -> SessionPatternSignal | None:
    """Detect liquidity sweep around 14:00 or 18:50 MSK clearing with immediate snapback."""
    local = at.astimezone(_MSK)
    if local.weekday() >= 5:
        return None
    t = local.time()
    in_day_window = time(13, 50) <= t <= time(14, 15)
    in_eve_window = time(18, 40) <= t <= time(19, 15)
    if not (in_day_window or in_eve_window):
        return None
    if pre_clearing_price <= 0 or sweep_extreme <= 0 or rebound_price <= 0:
        return None
    sweep_bps = ((sweep_extreme - pre_clearing_price) / pre_clearing_price) * 10_000.0
    if abs(sweep_bps) < min_sweep_bps:
        return None
    if sweep_bps < 0 and rebound_price >= pre_clearing_price:
        return SessionPatternSignal(
            signal_type="clearing_trap_rebound_long",
            ticker=ticker,
            reference_price=pre_clearing_price,
            current_price=rebound_price,
            deviation_bps=round(sweep_bps, 2),
            reason_ru="Вынос стопов вниз у клиринга с быстрым возвратом",
        )
    if sweep_bps > 0 and rebound_price <= pre_clearing_price:
        return SessionPatternSignal(
            signal_type="clearing_trap_rebound_short",
            ticker=ticker,
            reference_price=pre_clearing_price,
            current_price=rebound_price,
            deviation_bps=round(sweep_bps, 2),
            reason_ru="Вынос стопов вверх у клиринга с быстрым возвратом",
        )
    return None


def detect_clearing_momentum_continuation(
    *,
    ticker: str,
    at: datetime,
    pre_clearing_price: float,
    current_price: float,
    bar_high: float,
    bar_low: float,
    min_move_bps: float = 35.0,
) -> SessionPatternSignal | None:
    """Detect sustained directional impulse around 14:00 or 18:50 MSK clearing."""
    local = at.astimezone(_MSK)
    if local.weekday() >= 5:
        return None
    t = local.time()
    in_day_window = time(13, 55) <= t <= time(14, 20)
    in_eve_window = time(18, 45) <= t <= time(19, 20)
    if not (in_day_window or in_eve_window):
        return None
    if pre_clearing_price <= 0 or current_price <= 0:
        return None
    move_bps = ((current_price - pre_clearing_price) / pre_clearing_price) * 10_000.0
    rng = bar_high - bar_low
    if move_bps >= min_move_bps and (rng <= 0 or (current_price - bar_low) / rng >= 0.55):
        return SessionPatternSignal(
            signal_type="clearing_momentum_long",
            ticker=ticker,
            reference_price=pre_clearing_price,
            current_price=current_price,
            deviation_bps=round(move_bps, 2),
            reason_ru="Импульсное продолжение вверх после клиринга MOEX",
        )
    if move_bps <= -min_move_bps and (rng <= 0 or (bar_high - current_price) / rng >= 0.55):
        return SessionPatternSignal(
            signal_type="clearing_momentum_short",
            ticker=ticker,
            reference_price=pre_clearing_price,
            current_price=current_price,
            deviation_bps=round(move_bps, 2),
            reason_ru="Импульсное продолжение вниз после клиринга MOEX",
        )
    return None


def detect_morning_gap_continuation(
    *,
    ticker: str,
    at: datetime,
    prev_main_close: float,
    morning_price: float,
    open_price: float,
    min_gap_bps: float = 45.0,
) -> SessionPatternSignal | None:
    """Detect morning gap that holds or extends at the 10:00 MSK main open."""
    local = at.astimezone(_MSK)
    if local.weekday() >= 5 or not (time(10, 0) <= local.time() <= time(10, 35)):
        return None
    if prev_main_close <= 0 or morning_price <= 0 or open_price <= 0:
        return None
    gap_bps = ((morning_price - prev_main_close) / prev_main_close) * 10_000.0
    if gap_bps >= min_gap_bps and open_price >= morning_price:
        return SessionPatternSignal(
            signal_type="morning_gap_continuation_long",
            ticker=ticker,
            reference_price=prev_main_close,
            current_price=open_price,
            deviation_bps=round(gap_bps, 2),
            reason_ru="Продолжение утреннего гэпа вверх на открытии MOEX",
        )
    if gap_bps <= -min_gap_bps and open_price <= morning_price:
        return SessionPatternSignal(
            signal_type="morning_gap_continuation_short",
            ticker=ticker,
            reference_price=prev_main_close,
            current_price=open_price,
            deviation_bps=round(gap_bps, 2),
            reason_ru="Продолжение утреннего гэпа вниз на открытии MOEX",
        )
    return None

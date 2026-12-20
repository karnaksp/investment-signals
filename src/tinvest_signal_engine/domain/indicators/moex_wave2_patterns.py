"""Wave 2 empirically validated MOEX shadow patterns (pure stdlib domain module)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time
from zoneinfo import ZoneInfo

_MSK = ZoneInfo("Europe/Moscow")

MOEX_WAVE2_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "prev_day_pump_open_fade_short",
        "prev_day_dump_open_bounce_long",
        "multiday_3d_dump_bounce_long",
        "vwap_trend_pullback_short",
        "oi_short_squeeze_fade_short",
        "orb_breakdown_trend_down_short",
    }
)


@dataclass(frozen=True, slots=True)
class Wave2ShadowSignal:
    """Single detected Wave 2 pattern signal."""

    signal_type: str
    ticker: str
    reference_price: float
    current_price: float
    metric_bps: float
    reason_ru: str


def _msk_time(at: datetime) -> tuple[int, time]:
    local = at.astimezone(_MSK)
    return local.weekday(), local.time()


def detect_prev_day_open_reversion(
    *,
    ticker: str,
    at: datetime,
    is_futures: bool,
    prev_day_return_bps: float,
    current_price: float,
    reference_price: float,
    min_pump_bps: float = 150.0,
    min_dump_bps: float = 100.0,
) -> Wave2ShadowSignal | None:
    """Open fade after strong prior-day pump (eq+fut) or bounce after dump (fut)."""
    wd, t = _msk_time(at)
    if wd >= 5 or not (time(10, 0) <= t <= time(10, 20)):
        return None
    if current_price <= 0 or reference_price <= 0:
        return None
    if prev_day_return_bps >= min_pump_bps:
        return Wave2ShadowSignal(
            signal_type="prev_day_pump_open_fade_short",
            ticker=ticker,
            reference_price=reference_price,
            current_price=current_price,
            metric_bps=round(prev_day_return_bps, 2),
            reason_ru=f"Фиксация на открытии после вчерашнего роста +{prev_day_return_bps / 100.0:.2f}%",
        )
    if is_futures and prev_day_return_bps <= -min_dump_bps:
        return Wave2ShadowSignal(
            signal_type="prev_day_dump_open_bounce_long",
            ticker=ticker,
            reference_price=reference_price,
            current_price=current_price,
            metric_bps=round(prev_day_return_bps, 2),
            reason_ru=f"Отскок фьючерса на открытии после вчерашнего пролива {prev_day_return_bps / 100.0:.2f}%",
        )
    return None


def detect_multiday_dump_bounce(
    *,
    ticker: str,
    at: datetime,
    is_futures: bool,
    cum_3d_return_bps: float,
    current_price: float,
    reference_price: float,
    min_dump_bps: float = 200.0,
) -> Wave2ShadowSignal | None:
    """Intraday bounce in futures after a 3-day cumulative selloff."""
    wd, t = _msk_time(at)
    if wd >= 5 or not is_futures or not (time(10, 0) <= t <= time(10, 20)):
        return None
    if current_price <= 0 or reference_price <= 0:
        return None
    if cum_3d_return_bps <= -min_dump_bps:
        return Wave2ShadowSignal(
            signal_type="multiday_3d_dump_bounce_long",
            ticker=ticker,
            reference_price=reference_price,
            current_price=current_price,
            metric_bps=round(cum_3d_return_bps, 2),
            reason_ru=f"Выкуп перепроданности фьючерса после 3д снижения {cum_3d_return_bps / 100.0:.2f}%",
        )
    return None


def detect_vwap_trend_pullback_short(
    *,
    ticker: str,
    at: datetime,
    is_futures: bool,
    session_vwap: float,
    price_30m_ago: float,
    current_price: float,
    bar_falling: bool,
    min_prior_below_vwap_bps: float = 60.0,
    max_touch_band_bps: float = 15.0,
) -> Wave2ShadowSignal | None:
    """Short pullback to anchored session VWAP inside a bearish futures intraday trend."""
    wd, t = _msk_time(at)
    if wd >= 5 or not is_futures or not (time(11, 0) <= t <= time(17, 30)):
        return None
    if not bar_falling or session_vwap <= 0 or price_30m_ago <= 0 or current_price <= 0:
        return None
    prior_dev_bps = ((price_30m_ago - session_vwap) / session_vwap) * 10_000.0
    cur_dev_bps = ((current_price - session_vwap) / session_vwap) * 10_000.0
    if prior_dev_bps <= -min_prior_below_vwap_bps and abs(cur_dev_bps) <= max_touch_band_bps:
        return Wave2ShadowSignal(
            signal_type="vwap_trend_pullback_short",
            ticker=ticker,
            reference_price=session_vwap,
            current_price=current_price,
            metric_bps=round(prior_dev_bps, 2),
            reason_ru=f"Откат фьючерса к VWAP ({session_vwap:g}) в нисходящем тренде",
        )
    return None


def detect_oi_short_squeeze_fade(
    *,
    ticker: str,
    at: datetime,
    is_futures: bool,
    price_move_30m_bps: float,
    oi_change_30m_pct: float,
    current_price: float,
    reference_price: float,
    min_price_move_bps: float = 40.0,
    max_oi_drop_pct: float = -0.4,
) -> Wave2ShadowSignal | None:
    """Fade rallies driven by short covering (rising price + falling Open Interest)."""
    wd, t = _msk_time(at)
    if wd >= 5 or not is_futures or not (time(10, 0) <= t <= time(18, 30)):
        return None
    if current_price <= 0 or reference_price <= 0:
        return None
    if price_move_30m_bps >= min_price_move_bps and oi_change_30m_pct <= max_oi_drop_pct:
        return Wave2ShadowSignal(
            signal_type="oi_short_squeeze_fade_short",
            ticker=ticker,
            reference_price=reference_price,
            current_price=current_price,
            metric_bps=round(price_move_30m_bps, 2),
            reason_ru=(
                f"Выдыхание шорт-сквиза: цена +{price_move_30m_bps:.0f} б.п., "
                f"ОИ {oi_change_30m_pct:+.2f}% за 30м"
            ),
        )
    return None


def detect_orb_breakdown_trend_down(
    *,
    ticker: str,
    at: datetime,
    is_futures: bool,
    orb_high: float,
    orb_low: float,
    current_price: float,
    bar_red: bool,
    volume_ratio: float,
    market_is_trend_down: bool,
    min_orb_bps: float = 25.0,
    max_orb_bps: float = 250.0,
    min_volume_ratio: float = 1.5,
) -> Wave2ShadowSignal | None:
    """Opening-range breakdown short on TQBR equities strictly in TREND_DOWN regime."""
    wd, t = _msk_time(at)
    if wd >= 5 or is_futures or not market_is_trend_down:
        return None
    if not (time(10, 30) <= t <= time(15, 0)):
        return None
    if not bar_red or orb_high <= orb_low or orb_low <= 0 or current_price <= 0:
        return None
    rng_bps = ((orb_high - orb_low) / orb_low) * 10_000.0
    if not (min_orb_bps <= rng_bps <= max_orb_bps):
        return None
    if volume_ratio < min_volume_ratio or current_price >= orb_low:
        return None
    brk_bps = ((current_price - orb_low) / orb_low) * 10_000.0
    return Wave2ShadowSignal(
        signal_type="orb_breakdown_trend_down_short",
        ticker=ticker,
        reference_price=orb_low,
        current_price=current_price,
        metric_bps=round(brk_bps, 2),
        reason_ru=f"Пробой лоя диапазона открытия ({orb_low:g}) в нисходящем режиме рынка",
    )

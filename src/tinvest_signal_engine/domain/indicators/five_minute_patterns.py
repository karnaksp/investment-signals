"""Pure domain rules for the 5-minute microstructure + price-action pattern suite."""

from __future__ import annotations

import math
from dataclasses import dataclass
from statistics import fmean
from typing import TYPE_CHECKING, Literal
from zoneinfo import ZoneInfo

from .bull_trap import FiveMinuteBar, _candidate_consolidation_lengths
from .wave2_patterns import WAVE2_PATTERN_SIGNAL_TYPES

if TYPE_CHECKING:
    from collections.abc import Sequence

_MOSCOW = ZoneInfo("Europe/Moscow")

FIVE_MINUTE_PATTERN_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "bull_trap_short",
        "bear_trap_long",
        "absorption_pinbar_long",
        "absorption_pinbar_short",
        "ib_sweep_long",
        "ib_sweep_short",
        "impulse_shelf_long",
        "impulse_shelf_short",
        "oi_squeeze_breakout_long",
        "oi_squeeze_breakout_short",
        *WAVE2_PATTERN_SIGNAL_TYPES,
    }
)


def _contiguous_segment(
    bars: Sequence[FiveMinuteBar],
    *,
    max_lookback: int,
    max_gap_seconds: int = 3600,
) -> list[FiveMinuteBar]:
    if not bars:
        return []
    seg: list[FiveMinuteBar] = [bars[-1]]
    idx = len(bars) - 2
    while idx >= 0 and len(seg) < max_lookback:
        gap = (seg[-1].bucket_start - bars[idx].bucket_start).total_seconds()
        if gap <= 0 or gap > max_gap_seconds:
            break
        seg.append(bars[idx])
        idx -= 1
    seg.reverse()
    return seg


def _range_z_score(ranges: Sequence[float], excursion: float, avg_range: float) -> float:
    if not ranges or avg_range <= 0:
        return 3.0
    variance = fmean((r - avg_range) ** 2 for r in ranges)
    std_range = math.sqrt(variance)
    raw_z = (
        (excursion - avg_range) / std_range
        if std_range > avg_range * 0.12
        else (excursion / avg_range) * 1.8
    )
    return min(15.0, max(2.5, raw_z))


# ---------------------------------------------------------------------------
# 1. Bear Trap Long (Spring / Fake Breakdown + Aggressive Market-Buy Reclaim)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BearTrapLongConfig:
    bar_seconds: int = 300
    min_consolidation_bars: int = 12
    max_consolidation_bars: int = 28
    max_breakout_bars: int = 5
    max_session_gap_seconds: int = 3600
    min_bar_trades: int = 20
    min_box_atr_multiple: float = 1.2
    max_box_atr_multiple: float = 5.5
    max_efficiency_ratio: float = 0.36
    max_downward_drift_ratio: float = 0.42
    min_breakdown_bps: float = 6.0
    min_breakdown_atr_multiple: float = 0.25
    max_breakdown_box_multiple: float = 1.6
    min_reentry_box_fraction: float = 0.25
    min_reclaim_rise_bps: float = 18.0
    min_reclaim_atr_multiple: float = 1.8
    max_reclaim_atr_multiple: float = 5.2
    min_trigger_body_atr_multiple: float = 1.15
    max_close_distance_from_high: float = 0.38
    min_reclaim_volume_ratio: float = 1.35
    require_non_negative_delta: bool = True


@dataclass(frozen=True)
class BearTrapLongPattern:
    consolidation_bars: int
    breakout_bars: int
    bar_seconds: int
    range_low: float
    range_high: float
    box_height: float
    box_height_bps: float
    avg_bar_range: float
    box_atr_multiple: float
    efficiency_ratio: float
    spring_low: float
    breakdown_bps: float
    breakdown_atr_multiple: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    reclaim_rise_price: float
    reclaim_rise_bps: float
    reclaim_atr_multiple: float
    reclaim_z_score: float
    trigger_body_atr_multiple: float
    reentry_box_fraction: float
    close_position_in_bar: float
    trigger_volume: float
    avg_consolidation_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    broke_consolidation_high: bool


def detect_bear_trap_long(
    bars: Sequence[FiveMinuteBar],
    config: BearTrapLongConfig | None = None,
) -> BearTrapLongPattern | None:
    """Detect 5m consolidation -> fake downward breakdown (spring) -> sharp bullish reclaim."""
    if config is None:
        config = BearTrapLongConfig()

    min_needed = max(6, config.min_consolidation_bars) + 1
    if len(bars) < min_needed:
        return None

    max_lookback = (
        max(6, config.max_consolidation_bars) + max(1, config.max_breakout_bars) + 2
    )
    seg = _contiguous_segment(
        bars,
        max_lookback=max_lookback,
        max_gap_seconds=config.max_session_gap_seconds,
    )
    if len(seg) < min_needed:
        return None

    trig = seg[-1]
    if trig.trade_count < config.min_bar_trades or trig.close <= trig.open:
        return None
    trig_range = trig.high - trig.low
    if trig_range <= 0 or trig.close <= 0:
        return None

    dist_from_high = (trig.high - trig.close) / trig_range
    if dist_from_high > config.max_close_distance_from_high:
        return None
    if config.require_non_negative_delta and trig.signed_delta_qty < 0.0:
        return None

    candidate_windows = _candidate_consolidation_lengths(
        config.min_consolidation_bars,
        config.max_consolidation_bars,
    )
    max_brk = max(1, int(config.max_breakout_bars))

    for k_brk in range(1, max_brk + 1):
        if len(seg) - k_brk < max(6, config.min_consolidation_bars):
            break
        pre = seg[:-k_brk]
        brk = seg[-k_brk:]

        for w in candidate_windows:
            if len(pre) < w:
                continue
            cons = pre[-w:]
            range_high = max(b.high for b in cons)
            range_low = min(b.low for b in cons)
            box_height = range_high - range_low
            if box_height <= 0 or range_low <= 0:
                continue

            cons_ranges = [max(b.high - b.low, 1e-9) for b in cons]
            avg_bar_range = fmean(cons_ranges)
            box_atr = box_height / avg_bar_range
            if not (config.min_box_atr_multiple <= box_atr <= config.max_box_atr_multiple):
                continue

            path_len = abs(cons[0].close - cons[0].open) + sum(
                abs(cons[m].close - cons[m - 1].close) for m in range(1, len(cons))
            )
            efficiency_ratio = abs(cons[-1].close - cons[0].open) / max(path_len, 1e-9)
            if efficiency_ratio > config.max_efficiency_ratio:
                continue

            mid_idx = len(cons) // 2
            if mid_idx >= 2:
                drift_ratio = (
                    fmean(b.close for b in cons[mid_idx:])
                    - fmean(b.close for b in cons[:mid_idx])
                ) / box_height
                if drift_ratio < -config.max_downward_drift_ratio:
                    continue

            spring_low = min(b.low for b in brk)
            if spring_low <= 0:
                continue
            breakdown_exc = range_low - spring_low
            breakdown_bps = (breakdown_exc / range_low) * 10_000.0
            breakdown_atr = breakdown_exc / avg_bar_range
            if (
                breakdown_bps < config.min_breakdown_bps
                or breakdown_atr < config.min_breakdown_atr_multiple
                or breakdown_exc > config.max_breakdown_box_multiple * box_height
            ):
                continue

            if k_brk > 1 and max(b.high for b in brk[:-1]) > range_high + 0.10 * box_height:
                continue

            if trig.close <= range_low:
                continue
            reentry_fraction = (trig.close - range_low) / box_height
            if reentry_fraction < config.min_reentry_box_fraction:
                continue

            reclaim_rise = trig.close - spring_low
            reclaim_bps = (reclaim_rise / spring_low) * 10_000.0
            reclaim_atr = reclaim_rise / avg_bar_range
            if (
                reclaim_bps < config.min_reclaim_rise_bps
                or reclaim_atr < config.min_reclaim_atr_multiple
                or reclaim_atr > config.max_reclaim_atr_multiple
            ):
                continue

            trigger_body = trig.close - trig.open
            two_bar_body = (
                (trig.close - brk[-2].open)
                if (k_brk >= 2 and brk[-2].close > brk[-2].open)
                else trigger_body
            )
            effective_body_atr = max(trigger_body, 0.75 * two_bar_body) / avg_bar_range
            if effective_body_atr < config.min_trigger_body_atr_multiple:
                continue

            avg_cons_vol = fmean(b.volume for b in cons)
            vol_ratio = (trig.volume / avg_cons_vol) if avg_cons_vol > 0 else 1.0
            if avg_cons_vol > 0 and vol_ratio < config.min_reclaim_volume_ratio:
                continue

            return BearTrapLongPattern(
                consolidation_bars=len(cons),
                breakout_bars=k_brk,
                bar_seconds=config.bar_seconds,
                range_low=range_low,
                range_high=range_high,
                box_height=box_height,
                box_height_bps=(box_height / range_low) * 10_000.0,
                avg_bar_range=avg_bar_range,
                box_atr_multiple=box_atr,
                efficiency_ratio=efficiency_ratio,
                spring_low=spring_low,
                breakdown_bps=breakdown_bps,
                breakdown_atr_multiple=breakdown_atr,
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                reclaim_rise_price=reclaim_rise,
                reclaim_rise_bps=reclaim_bps,
                reclaim_atr_multiple=reclaim_atr,
                reclaim_z_score=_range_z_score(cons_ranges, reclaim_rise, avg_bar_range),
                trigger_body_atr_multiple=effective_body_atr,
                reentry_box_fraction=reentry_fraction,
                close_position_in_bar=(trig.close - trig.low) / trig_range,
                trigger_volume=trig.volume,
                avg_consolidation_volume=avg_cons_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                broke_consolidation_high=trig.close > range_high,
            )

    return None


# ---------------------------------------------------------------------------
# 2. Limit Absorption Pinbar at Session/Swing Extremum (Long & Short)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AbsorptionPinbarConfig:
    bar_seconds: int = 300
    lookback_bars: int = 14
    stretch_bars: int = 9
    max_session_gap_seconds: int = 3600
    min_bar_trades: int = 20
    min_stretch_bps: float = 30.0
    min_range_atr_multiple: float = 1.6
    max_range_atr_multiple: float = 6.0
    min_volume_ratio: float = 2.0
    min_wick_ratio: float = 0.50
    max_opposite_close_fraction: float = 0.35


@dataclass(frozen=True)
class AbsorptionPinbarPattern:
    direction: Literal["long", "short"]
    bar_seconds: int
    lookback_bars: int
    extremum_price: float
    invalidation_price: float
    target_price: float
    stretch_bps: float
    bar_range: float
    bar_range_bps: float
    avg_bar_range: float
    range_atr_multiple: float
    wick_ratio: float
    close_position_in_bar: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    trigger_volume: float
    avg_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    z_score: float


def detect_absorption_pinbar(
    bars: Sequence[FiveMinuteBar],
    config: AbsorptionPinbarConfig | None = None,
) -> AbsorptionPinbarPattern | None:
    """Detect high-volume climax rejection pinbar with orderflow delta reversal."""
    if config is None:
        config = AbsorptionPinbarConfig()

    need = max(8, config.lookback_bars) + 1
    if len(bars) < need:
        return None
    seg = _contiguous_segment(
        bars,
        max_lookback=need + 4,
        max_gap_seconds=config.max_session_gap_seconds,
    )
    if len(seg) < need:
        return None

    trig = seg[-1]
    if trig.trade_count < config.min_bar_trades:
        return None
    trig_range = trig.high - trig.low
    if trig_range <= 0 or trig.low <= 0 or trig.close <= 0:
        return None

    pre = seg[-(config.lookback_bars + 1) : -1]
    pre_ranges = [max(b.high - b.low, 1e-9) for b in pre]
    avg_rng = fmean(pre_ranges)
    range_atr = trig_range / avg_rng
    if not (config.min_range_atr_multiple <= range_atr <= config.max_range_atr_multiple):
        return None

    avg_vol = fmean(b.volume for b in pre)
    vol_ratio = (trig.volume / avg_vol) if avg_vol > 0 else 1.0
    if avg_vol > 0 and vol_ratio < config.min_volume_ratio:
        return None

    stretch_slice = seg[-(min(len(seg) - 1, max(4, config.stretch_bars)) + 1) : -1]
    upper_wick = trig.high - max(trig.open, trig.close)
    lower_wick = min(trig.open, trig.close) - trig.low
    close_pos = (trig.close - trig.low) / trig_range
    bar_range_bps = (trig_range / trig.close) * 10_000.0

    # Upper absorption -> SHORT
    if (
        trig.high >= max(b.high for b in pre)
        and upper_wick / trig_range >= config.min_wick_ratio
        and close_pos <= config.max_opposite_close_fraction
        and trig.signed_delta_qty < 0.0
    ):
        stretch_low = min(b.low for b in stretch_slice)
        stretch_bps = ((trig.high - stretch_low) / trig.high) * 10_000.0
        if stretch_bps >= config.min_stretch_bps:
            target_dist = max(trig_range * 0.75, trig.close * 0.0020)
            return AbsorptionPinbarPattern(
                direction="short",
                bar_seconds=config.bar_seconds,
                lookback_bars=len(pre),
                extremum_price=trig.high,
                invalidation_price=trig.high,
                target_price=trig.close - target_dist,
                stretch_bps=stretch_bps,
                bar_range=trig_range,
                bar_range_bps=bar_range_bps,
                avg_bar_range=avg_rng,
                range_atr_multiple=range_atr,
                wick_ratio=upper_wick / trig_range,
                close_position_in_bar=close_pos,
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, trig_range, avg_rng),
            )

    # Lower absorption -> LONG
    if (
        trig.low <= min(b.low for b in pre)
        and lower_wick / trig_range >= config.min_wick_ratio
        and (1.0 - close_pos) <= config.max_opposite_close_fraction
        and trig.signed_delta_qty > 0.0
    ):
        stretch_high = max(b.high for b in stretch_slice)
        stretch_bps = ((stretch_high - trig.low) / trig.low) * 10_000.0
        if stretch_bps >= config.min_stretch_bps:
            target_dist = max(trig_range * 0.75, trig.close * 0.0020)
            return AbsorptionPinbarPattern(
                direction="long",
                bar_seconds=config.bar_seconds,
                lookback_bars=len(pre),
                extremum_price=trig.low,
                invalidation_price=trig.low,
                target_price=trig.close + target_dist,
                stretch_bps=stretch_bps,
                bar_range=trig_range,
                bar_range_bps=bar_range_bps,
                avg_bar_range=avg_rng,
                range_atr_multiple=range_atr,
                wick_ratio=lower_wick / trig_range,
                close_position_in_bar=close_pos,
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, trig_range, avg_rng),
            )

    return None


# ---------------------------------------------------------------------------
# 3. Initial Balance (10:00–11:00 MSK) Sweep & Rejection Fade (Long & Short)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class InitialBalanceSweepConfig:
    bar_seconds: int = 300
    ib_start_hour_msk: int = 10
    ib_end_hour_msk: int = 11
    active_end_minutes_msk: int = 16 * 60 + 30
    min_ib_bars: int = 8
    min_ib_range_bps: float = 12.0
    min_bar_trades: int = 20
    min_sweep_bps: float = 6.0
    max_sweep_bps: float = 48.0
    min_reentry_ib_fraction: float = 0.15
    min_rejection_atr_multiple: float = 1.5
    min_volume_ratio: float = 1.35
    max_close_fraction: float = 0.35


@dataclass(frozen=True)
class InitialBalanceSweepPattern:
    direction: Literal["long", "short"]
    bar_seconds: int
    ib_low: float
    ib_high: float
    ib_mid: float
    ib_range: float
    ib_range_bps: float
    ib_bars_count: int
    sweep_extreme: float
    sweep_bps: float
    rejection_move_bps: float
    rejection_atr_multiple: float
    reentry_ib_fraction: float
    invalidation_price: float
    target_price: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    trigger_volume: float
    avg_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    z_score: float


def detect_ib_sweep_fade(
    bars: Sequence[FiveMinuteBar],
    config: InitialBalanceSweepConfig | None = None,
) -> InitialBalanceSweepPattern | None:
    """Detect false breakout outside the 10:00-11:00 MSK Initial Balance during 11:00-16:30 MSK."""
    if config is None:
        config = InitialBalanceSweepConfig()

    if len(bars) < max(4, config.min_ib_bars) + 2:
        return None

    bar_list = list(bars)
    trig = bar_list[-1]
    if trig.trade_count < config.min_bar_trades or trig.close <= 0:
        return None
    trig_range = trig.high - trig.low
    if trig_range <= 0:
        return None

    trig_msk = trig.bucket_start.astimezone(_MOSCOW)
    trig_mins = trig_msk.hour * 60 + trig_msk.minute
    ib_start_mins = config.ib_start_hour_msk * 60
    ib_end_mins = config.ib_end_hour_msk * 60
    if not (ib_end_mins <= trig_mins < config.active_end_minutes_msk):
        return None

    session_day = trig_msk.date()
    ib_bars: list[FiveMinuteBar] = []
    post_ib_prior: list[FiveMinuteBar] = []
    for b in bar_list[:-2]:
        b_msk = b.bucket_start.astimezone(_MOSCOW)
        if b_msk.date() != session_day:
            continue
        b_mins = b_msk.hour * 60 + b_msk.minute
        if ib_start_mins <= b_mins < ib_end_mins:
            ib_bars.append(b)
        elif b_mins >= ib_end_mins:
            post_ib_prior.append(b)

    # Also check bar_list[-2] if it belonged to IB (e.g. 10:55 MSK bar when trig is 11:00 MSK)
    prev_bar_msk = bar_list[-2].bucket_start.astimezone(_MOSCOW)
    if prev_bar_msk.date() == session_day:
        prev_mins = prev_bar_msk.hour * 60 + prev_bar_msk.minute
        if ib_start_mins <= prev_mins < ib_end_mins:
            ib_bars.append(bar_list[-2])

    if len(ib_bars) < config.min_ib_bars:
        return None

    ib_high = max(b.high for b in ib_bars)
    ib_low = min(b.low for b in ib_bars)
    ib_range = ib_high - ib_low
    if ib_range <= 0 or ib_low <= 0:
        return None
    ib_range_bps = (ib_range / ib_low) * 10_000.0
    if ib_range_bps < config.min_ib_range_bps:
        return None

    # Ensure price hadn't already broken out into a sustained trend earlier in the day
    if post_ib_prior:
        if max(b.close for b in post_ib_prior) > ib_high + 0.40 * ib_range:
            return None
        if min(b.close for b in post_ib_prior) < ib_low - 0.40 * ib_range:
            return None

    seg = _contiguous_segment(bars, max_lookback=20, max_gap_seconds=3600)
    if len(seg) < 8:
        return None
    pre = seg[-min(len(seg), 13) : -1]
    pre_ranges = [max(b.high - b.low, 1e-9) for b in pre]
    avg_rng = fmean(pre_ranges)
    avg_vol = fmean(b.volume for b in pre)
    vol_ratio = (trig.volume / avg_vol) if avg_vol > 0 else 1.0
    if avg_vol > 0 and vol_ratio < config.min_volume_ratio:
        return None

    sweep_window = seg[-2:] if prev_bar_msk.date() == session_day and (prev_bar_msk.hour * 60 + prev_bar_msk.minute) >= ib_end_mins else [trig]
    ib_mid = (ib_high + ib_low) / 2.0
    close_pos = (trig.close - trig.low) / trig_range

    # IB High Sweep -> SHORT fade
    sweep_hi = max(b.high for b in sweep_window)
    if sweep_hi > ib_high and trig.close < trig.open and trig.signed_delta_qty < 0.0:
        sweep_bps = ((sweep_hi - ib_high) / ib_high) * 10_000.0
        reentry_frac = (ib_high - trig.close) / ib_range
        rej_move = sweep_hi - trig.close
        rej_atr = rej_move / avg_rng
        if (
            config.min_sweep_bps <= sweep_bps <= config.max_sweep_bps
            and reentry_frac >= config.min_reentry_ib_fraction
            and trig.close > ib_low
            and close_pos <= config.max_close_fraction
            and rej_atr >= config.min_rejection_atr_multiple
        ):
            return InitialBalanceSweepPattern(
                direction="short",
                bar_seconds=config.bar_seconds,
                ib_low=ib_low,
                ib_high=ib_high,
                ib_mid=ib_mid,
                ib_range=ib_range,
                ib_range_bps=ib_range_bps,
                ib_bars_count=len(ib_bars),
                sweep_extreme=sweep_hi,
                sweep_bps=sweep_bps,
                rejection_move_bps=(rej_move / sweep_hi) * 10_000.0,
                rejection_atr_multiple=rej_atr,
                reentry_ib_fraction=reentry_frac,
                invalidation_price=sweep_hi,
                target_price=min(ib_mid, trig.close - max(ib_range * 0.35, trig.close * 0.0018)),
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, rej_move, avg_rng),
            )

    # IB Low Sweep -> LONG fade
    sweep_lo = min(b.low for b in sweep_window)
    if 0 < sweep_lo < ib_low and trig.close > trig.open and trig.signed_delta_qty > 0.0:
        sweep_bps = ((ib_low - sweep_lo) / ib_low) * 10_000.0
        reentry_frac = (trig.close - ib_low) / ib_range
        rej_move = trig.close - sweep_lo
        rej_atr = rej_move / avg_rng
        if (
            config.min_sweep_bps <= sweep_bps <= config.max_sweep_bps
            and reentry_frac >= config.min_reentry_ib_fraction
            and trig.close < ib_high
            and (1.0 - close_pos) <= config.max_close_fraction
            and rej_atr >= config.min_rejection_atr_multiple
        ):
            return InitialBalanceSweepPattern(
                direction="long",
                bar_seconds=config.bar_seconds,
                ib_low=ib_low,
                ib_high=ib_high,
                ib_mid=ib_mid,
                ib_range=ib_range,
                ib_range_bps=ib_range_bps,
                ib_bars_count=len(ib_bars),
                sweep_extreme=sweep_lo,
                sweep_bps=sweep_bps,
                rejection_move_bps=(rej_move / sweep_lo) * 10_000.0,
                rejection_atr_multiple=rej_atr,
                reentry_ib_fraction=reentry_frac,
                invalidation_price=sweep_lo,
                target_price=max(ib_mid, trig.close + max(ib_range * 0.35, trig.close * 0.0018)),
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, rej_move, avg_rng),
            )

    return None


# ---------------------------------------------------------------------------
# 4. Impulse -> Low-Volume Shallow Shelf -> Trend Continuation Breakout
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ImpulseShelfConfig:
    bar_seconds: int = 300
    min_shelf_bars: int = 5
    max_shelf_bars: int = 9
    impulse_bars: int = 3
    max_session_gap_seconds: int = 3600
    min_bar_trades: int = 20
    min_impulse_bps: float = 28.0
    min_impulse_volume_ratio: float = 1.45
    max_shelf_to_impulse_volume_ratio: float = 0.90
    max_retracement_fraction: float = 0.42
    max_shelf_height_fraction: float = 0.50
    min_breakout_volume_ratio: float = 1.25
    max_close_fraction: float = 0.30


@dataclass(frozen=True)
class ImpulseShelfPattern:
    direction: Literal["long", "short"]
    bar_seconds: int
    impulse_bars: int
    shelf_bars: int
    impulse_start_price: float
    impulse_end_price: float
    impulse_bps: float
    shelf_low: float
    shelf_high: float
    retracement_fraction: float
    shelf_to_impulse_vol_ratio: float
    breakout_bps: float
    invalidation_price: float
    target_price: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    trigger_volume: float
    shelf_avg_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    z_score: float


def detect_impulse_shelf_continuation(
    bars: Sequence[FiveMinuteBar],
    config: ImpulseShelfConfig | None = None,
) -> ImpulseShelfPattern | None:
    """Detect high-volume impulse -> tight low-volume shelf without pullback -> continuation breakout."""
    if config is None:
        config = ImpulseShelfConfig()

    min_needed = config.min_shelf_bars + config.impulse_bars + 5
    if len(bars) < min_needed:
        return None

    seg = _contiguous_segment(
        bars,
        max_lookback=config.max_shelf_bars + config.impulse_bars + 12,
        max_gap_seconds=config.max_session_gap_seconds,
    )
    if len(seg) < min_needed:
        return None

    trig = seg[-1]
    if trig.trade_count < config.min_bar_trades or trig.close <= 0:
        return None
    trig_range = trig.high - trig.low
    if trig_range <= 0:
        return None
    close_pos = (trig.close - trig.low) / trig_range

    for shelf_len in range(config.min_shelf_bars, config.max_shelf_bars + 1):
        imp_end_idx = -(shelf_len + 1)
        imp_start_idx = -(shelf_len + 1 + config.impulse_bars)
        if abs(imp_start_idx) + 4 > len(seg):
            break
        shelf = seg[imp_end_idx:-1]
        imp = seg[imp_start_idx:imp_end_idx]
        base = seg[:imp_start_idx][-8:]
        if len(base) < 4:
            continue

        base_vol = fmean(b.volume for b in base)
        imp_vol = fmean(b.volume for b in imp)
        shelf_vol = fmean(b.volume for b in shelf)
        if base_vol > 0 and imp_vol < config.min_impulse_volume_ratio * base_vol:
            continue
        if imp_vol > 0 and shelf_vol > config.max_shelf_to_impulse_volume_ratio * imp_vol:
            continue

        shelf_hi = max(b.high for b in shelf)
        shelf_lo = min(b.low for b in shelf)
        shelf_height = shelf_hi - shelf_lo
        if shelf_height <= 0 or imp[0].open <= 0:
            continue

        imp_delta = sum(b.signed_delta_qty for b in imp)
        shelf_ranges = [max(b.high - b.low, 1e-9) for b in shelf]
        avg_shelf_rng = fmean(shelf_ranges)
        vol_ratio = (trig.volume / shelf_vol) if shelf_vol > 0 else 1.0
        if shelf_vol > 0 and vol_ratio < config.min_breakout_volume_ratio:
            continue

        # Bullish continuation
        imp_up = max(b.high for b in imp) - imp[0].open
        imp_up_close = imp[-1].close - imp[0].open
        if (
            imp_up_close > 0
            and (imp_up_close / imp[0].open) * 10_000.0 >= config.min_impulse_bps
            and imp_delta > 0.0
        ):
            retrace_frac = (max(b.high for b in imp) - shelf_lo) / max(imp_up, 1e-9)
            if (
                retrace_frac <= config.max_retracement_fraction
                and shelf_height <= config.max_shelf_height_fraction * imp_up
                and trig.close > shelf_hi
                and trig.close > trig.open
                and trig.signed_delta_qty > 0.0
                and (1.0 - close_pos) <= config.max_close_fraction
            ):
                brk_bps = ((trig.close - shelf_hi) / shelf_hi) * 10_000.0
                return ImpulseShelfPattern(
                    direction="long",
                    bar_seconds=config.bar_seconds,
                    impulse_bars=len(imp),
                    shelf_bars=len(shelf),
                    impulse_start_price=imp[0].open,
                    impulse_end_price=imp[-1].close,
                    impulse_bps=(imp_up_close / imp[0].open) * 10_000.0,
                    shelf_low=shelf_lo,
                    shelf_high=shelf_hi,
                    retracement_fraction=max(0.0, retrace_frac),
                    shelf_to_impulse_vol_ratio=(shelf_vol / imp_vol) if imp_vol > 0 else 1.0,
                    breakout_bps=brk_bps,
                    invalidation_price=shelf_lo,
                    target_price=trig.close + imp_up_close * 0.75,
                    trigger_open=trig.open,
                    trigger_high=trig.high,
                    trigger_low=trig.low,
                    trigger_close=trig.close,
                    trigger_volume=trig.volume,
                    shelf_avg_volume=shelf_vol,
                    volume_ratio=vol_ratio,
                    trigger_notional=trig.notional,
                    trigger_signed_delta_qty=trig.signed_delta_qty,
                    trigger_trade_count=trig.trade_count,
                    z_score=_range_z_score(shelf_ranges, trig_range, avg_shelf_rng),
                )

        # Bearish continuation
        imp_dn = imp[0].open - min(b.low for b in imp)
        imp_dn_close = imp[0].open - imp[-1].close
        if (
            imp_dn_close > 0
            and (imp_dn_close / imp[0].open) * 10_000.0 >= config.min_impulse_bps
            and imp_delta < 0.0
        ):
            retrace_frac = (shelf_hi - min(b.low for b in imp)) / max(imp_dn, 1e-9)
            if (
                retrace_frac <= config.max_retracement_fraction
                and shelf_height <= config.max_shelf_height_fraction * imp_dn
                and trig.close < shelf_lo
                and trig.close < trig.open
                and trig.signed_delta_qty < 0.0
                and close_pos <= config.max_close_fraction
            ):
                brk_bps = ((shelf_lo - trig.close) / shelf_lo) * 10_000.0
                return ImpulseShelfPattern(
                    direction="short",
                    bar_seconds=config.bar_seconds,
                    impulse_bars=len(imp),
                    shelf_bars=len(shelf),
                    impulse_start_price=imp[0].open,
                    impulse_end_price=imp[-1].close,
                    impulse_bps=(imp_dn_close / imp[0].open) * 10_000.0,
                    shelf_low=shelf_lo,
                    shelf_high=shelf_hi,
                    retracement_fraction=max(0.0, retrace_frac),
                    shelf_to_impulse_vol_ratio=(shelf_vol / imp_vol) if imp_vol > 0 else 1.0,
                    breakout_bps=brk_bps,
                    invalidation_price=shelf_hi,
                    target_price=trig.close - imp_dn_close * 0.75,
                    trigger_open=trig.open,
                    trigger_high=trig.high,
                    trigger_low=trig.low,
                    trigger_close=trig.close,
                    trigger_volume=trig.volume,
                    shelf_avg_volume=shelf_vol,
                    volume_ratio=vol_ratio,
                    trigger_notional=trig.notional,
                    trigger_signed_delta_qty=trig.signed_delta_qty,
                    trigger_trade_count=trig.trade_count,
                    z_score=_range_z_score(shelf_ranges, trig_range, avg_shelf_rng),
                )

    return None


# ---------------------------------------------------------------------------
# 5. Volatility Squeeze + Rising Open Interest Breakout (Long & Short)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class OiSqueezeBreakoutConfig:
    bar_seconds: int = 300
    box_bars: int = 18
    squeeze_bars: int = 6
    max_session_gap_seconds: int = 3600
    min_bar_trades: int = 20
    max_atr_compression_ratio: float = 0.78
    max_box_atr_multiple: float = 4.8
    min_volume_ratio: float = 1.75
    min_body_atr_multiple: float = 1.35
    min_abs_delta_share: float = 0.18
    min_breakout_bps: float = 5.0
    max_breakout_bps: float = 50.0
    max_close_fraction: float = 0.25


@dataclass(frozen=True)
class OiSqueezeBreakoutPattern:
    direction: Literal["long", "short"]
    bar_seconds: int
    box_bars: int
    box_low: float
    box_high: float
    box_height_bps: float
    atr_compression_ratio: float
    open_interest_before: float
    open_interest_after: float
    open_interest_delta: float
    breakout_bps: float
    body_atr_multiple: float
    delta_share: float
    invalidation_price: float
    target_price: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    trigger_volume: float
    avg_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    z_score: float


def detect_oi_squeeze_breakout(
    bars: Sequence[FiveMinuteBar],
    config: OiSqueezeBreakoutConfig | None = None,
) -> OiSqueezeBreakoutPattern | None:
    """Detect compressed 5m range breakout backed by rising Open Interest (new positions) + delta."""
    if config is None:
        config = OiSqueezeBreakoutConfig()

    need = max(12, config.box_bars) + 1
    if len(bars) < need:
        return None
    seg = _contiguous_segment(
        bars,
        max_lookback=need + 4,
        max_gap_seconds=config.max_session_gap_seconds,
    )
    if len(seg) < need:
        return None

    trig = seg[-1]
    if trig.trade_count < config.min_bar_trades or trig.close <= 0 or trig.volume <= 0:
        return None
    trig_range = trig.high - trig.low
    if trig_range <= 0:
        return None

    oi_after = trig.open_interest_close
    if oi_after is None or oi_after <= 0:
        return None

    pre = seg[-(config.box_bars + 1) : -1]
    oi_before: float | None = None
    if (
        trig.open_interest_open is not None
        and trig.open_interest_open > 0
        and trig.open_interest_open != oi_after
    ):
        oi_before = trig.open_interest_open
    else:
        for b in reversed(pre[-6:]):
            if b.open_interest_close is not None and b.open_interest_close > 0:
                oi_before = b.open_interest_close
                break
    if oi_before is None or oi_after <= oi_before:
        return None
    oi_delta = oi_after - oi_before

    pre_ranges = [max(b.high - b.low, 1e-9) for b in pre]
    atr_box = fmean(pre_ranges)
    recent_sq = pre[-max(3, config.squeeze_bars) :]
    atr_sq = fmean(max(b.high - b.low, 1e-9) for b in recent_sq)
    comp_ratio = atr_sq / atr_box
    if comp_ratio > config.max_atr_compression_ratio:
        return None

    box_hi = max(b.high for b in pre)
    box_lo = min(b.low for b in pre)
    box_h = box_hi - box_lo
    if box_h <= 0 or box_lo <= 0 or box_h / atr_box > config.max_box_atr_multiple:
        return None

    avg_vol = fmean(b.volume for b in pre)
    vol_ratio = (trig.volume / avg_vol) if avg_vol > 0 else 1.0
    if avg_vol > 0 and vol_ratio < config.min_volume_ratio:
        return None

    delta_share = trig.signed_delta_qty / trig.volume
    close_pos = (trig.close - trig.low) / trig_range
    box_h_bps = (box_h / box_lo) * 10_000.0

    # Upside breakout on new long build
    if (
        trig.close > box_hi
        and trig.close > trig.open
        and (1.0 - close_pos) <= config.max_close_fraction
        and delta_share >= config.min_abs_delta_share
    ):
        body = trig.close - trig.open
        body_atr = body / atr_box
        brk_bps = ((trig.close - box_hi) / box_hi) * 10_000.0
        if (
            body_atr >= config.min_body_atr_multiple
            and config.min_breakout_bps <= brk_bps <= config.max_breakout_bps
        ):
            return OiSqueezeBreakoutPattern(
                direction="long",
                bar_seconds=config.bar_seconds,
                box_bars=len(pre),
                box_low=box_lo,
                box_high=box_hi,
                box_height_bps=box_h_bps,
                atr_compression_ratio=comp_ratio,
                open_interest_before=oi_before,
                open_interest_after=oi_after,
                open_interest_delta=oi_delta,
                breakout_bps=brk_bps,
                body_atr_multiple=body_atr,
                delta_share=delta_share,
                invalidation_price=min(trig.low, box_hi - 0.5 * box_h),
                target_price=trig.close + max(box_h, body * 1.2),
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, body, atr_box),
            )

    # Downside breakdown on new short build
    if (
        trig.close < box_lo
        and trig.close < trig.open
        and close_pos <= config.max_close_fraction
        and delta_share <= -config.min_abs_delta_share
    ):
        body = trig.open - trig.close
        body_atr = body / atr_box
        brk_bps = ((box_lo - trig.close) / box_lo) * 10_000.0
        if (
            body_atr >= config.min_body_atr_multiple
            and config.min_breakout_bps <= brk_bps <= config.max_breakout_bps
        ):
            return OiSqueezeBreakoutPattern(
                direction="short",
                bar_seconds=config.bar_seconds,
                box_bars=len(pre),
                box_low=box_lo,
                box_high=box_hi,
                box_height_bps=box_h_bps,
                atr_compression_ratio=comp_ratio,
                open_interest_before=oi_before,
                open_interest_after=oi_after,
                open_interest_delta=oi_delta,
                breakout_bps=brk_bps,
                body_atr_multiple=body_atr,
                delta_share=delta_share,
                invalidation_price=max(trig.high, box_lo + 0.5 * box_h),
                target_price=trig.close - max(box_h, body * 1.2),
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                trigger_volume=trig.volume,
                avg_volume=avg_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                z_score=_range_z_score(pre_ranges, body, atr_box),
            )

    return None

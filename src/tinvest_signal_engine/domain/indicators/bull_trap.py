"""Pure domain rules for 5-minute consolidation -> fake upward breakout -> sharp bearish dump."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, UTC
from statistics import fmean
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence


@dataclass(frozen=True)
class FiveMinuteBar:
    """Closed fixed-interval OHLCV + signed aggressor delta + OI bar."""

    bucket_start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    notional: float
    signed_delta_qty: float
    trade_count: int
    open_interest_open: float | None = None
    open_interest_close: float | None = None

    @property
    def range(self) -> float:
        return max(0.0, self.high - self.low)

    @property
    def body(self) -> float:
        return self.close - self.open


@dataclass
class ActiveFiveMinuteBar:
    """In-progress fixed-interval bar accumulated from live trades and OI."""

    bucket_start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    notional: float
    signed_delta_qty: float
    trade_count: int
    open_interest_open: float | None = None
    open_interest_close: float | None = None

    def to_closed(self) -> FiveMinuteBar:
        return FiveMinuteBar(
            bucket_start=self.bucket_start,
            open=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            volume=self.volume,
            notional=self.notional,
            signed_delta_qty=self.signed_delta_qty,
            trade_count=self.trade_count,
            open_interest_open=self.open_interest_open,
            open_interest_close=self.open_interest_close,
        )


@dataclass(frozen=True)
class BullTrapShortConfig:
    """Thresholds for the 5-minute bull-trap (upthrust + dump) short setup."""

    bar_seconds: int = 300
    min_consolidation_bars: int = 12
    max_consolidation_bars: int = 28
    max_breakout_bars: int = 5
    max_session_gap_seconds: int = 3600
    min_bar_trades: int = 20
    min_box_atr_multiple: float = 1.2
    max_box_atr_multiple: float = 5.5
    max_efficiency_ratio: float = 0.36
    max_upward_drift_ratio: float = 0.42
    min_breakout_bps: float = 6.0
    min_breakout_atr_multiple: float = 0.25
    max_breakout_box_multiple: float = 1.6
    min_reentry_box_fraction: float = 0.25
    min_flush_drop_bps: float = 18.0
    min_flush_atr_multiple: float = 1.8
    max_flush_atr_multiple: float = 5.2
    min_trigger_body_atr_multiple: float = 1.15
    max_close_position_in_bar: float = 0.38
    min_flush_volume_ratio: float = 1.35
    require_non_positive_delta: bool = True


@dataclass(frozen=True)
class BullTrapShortPattern:
    """Detected consolidation -> fake upward breakout -> bearish rejection dump."""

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
    fakeout_peak: float
    breakout_bps: float
    breakout_atr_multiple: float
    trigger_open: float
    trigger_high: float
    trigger_low: float
    trigger_close: float
    flush_drop_price: float
    flush_drop_bps: float
    flush_atr_multiple: float
    flush_z_score: float
    trigger_body_atr_multiple: float
    reentry_box_fraction: float
    close_position_in_bar: float
    trigger_volume: float
    avg_consolidation_volume: float
    volume_ratio: float
    trigger_notional: float
    trigger_signed_delta_qty: float
    trigger_trade_count: int
    broke_consolidation_low: bool


def align_bar_bucket(ts: datetime, bar_seconds: int = 300) -> datetime:
    """Floor a timestamp to a fixed bar boundary in UTC/original timezone."""

    step = max(60, int(bar_seconds))
    aware = ts if ts.tzinfo is not None else ts.replace(tzinfo=UTC)
    epoch = int(aware.timestamp())
    aligned_epoch = (epoch // step) * step
    tz = ts.tzinfo or UTC
    return datetime.fromtimestamp(aligned_epoch, tz=tz)


def advance_five_minute_bar(
    active: ActiveFiveMinuteBar | None,
    *,
    ts: datetime,
    price: float,
    quantity: float,
    notional: float,
    signed_qty: float,
    bar_seconds: int = 300,
    current_open_interest: float | None = None,
) -> tuple[ActiveFiveMinuteBar | None, FiveMinuteBar | None]:
    """Update the running fixed-interval bar and emit a closed bar on bucket roll."""

    if not math.isfinite(price) or price <= 0 or not math.isfinite(quantity) or quantity <= 0:
        return active, None

    bucket = align_bar_bucket(ts, bar_seconds)
    safe_notional = notional if math.isfinite(notional) and notional >= 0 else 0.0
    safe_signed = signed_qty if math.isfinite(signed_qty) else 0.0
    safe_oi = (
        float(current_open_interest)
        if current_open_interest is not None
        and math.isfinite(current_open_interest)
        and current_open_interest > 0
        else None
    )

    if active is None:
        return (
            ActiveFiveMinuteBar(
                bucket_start=bucket,
                open=price,
                high=price,
                low=price,
                close=price,
                volume=quantity,
                notional=safe_notional,
                signed_delta_qty=safe_signed,
                trade_count=1,
                open_interest_open=safe_oi,
                open_interest_close=safe_oi,
            ),
            None,
        )

    if bucket < active.bucket_start:
        # Ignore out-of-order late ticks from earlier buckets.
        return active, None

    if bucket == active.bucket_start:
        active.high = max(active.high, price)
        active.low = min(active.low, price)
        active.close = price
        active.volume += quantity
        active.notional += safe_notional
        active.signed_delta_qty += safe_signed
        active.trade_count += 1
        if safe_oi is not None:
            if active.open_interest_open is None:
                active.open_interest_open = safe_oi
            active.open_interest_close = safe_oi
        return active, None

    closed = active.to_closed()
    next_active = ActiveFiveMinuteBar(
        bucket_start=bucket,
        open=price,
        high=price,
        low=price,
        close=price,
        volume=quantity,
        notional=safe_notional,
        signed_delta_qty=safe_signed,
        trade_count=1,
        open_interest_open=safe_oi if safe_oi is not None else closed.open_interest_close,
        open_interest_close=safe_oi if safe_oi is not None else closed.open_interest_close,
    )
    return next_active, closed


def _candidate_consolidation_lengths(min_bars: int, max_bars: int) -> tuple[int, ...]:
    lo = max(6, int(min_bars))
    hi = max(lo, int(max_bars))
    anchors = [hi, 28, 22, 18, 16, 14, 12, 10, lo]
    seen: set[int] = set()
    ordered: list[int] = []
    for w in sorted(anchors, reverse=True):
        if lo <= w <= hi and w not in seen:
            seen.add(w)
            ordered.append(w)
    return tuple(ordered)


def detect_bull_trap_short(
    bars: Sequence[FiveMinuteBar],
    config: BullTrapShortConfig | None = None,
) -> BullTrapShortPattern | None:
    """Detect a 5m consolidation -> fake upward breakout -> sharp bearish dump."""
    if config is None:
        config = BullTrapShortConfig()

    min_needed = max(6, config.min_consolidation_bars) + 1
    if len(bars) < min_needed:
        return None

    # Extract contiguous session bars without overnight / multi-hour gaps.
    max_lookback = max(6, config.max_consolidation_bars) + max(1, config.max_breakout_bars) + 2
    seg: list[FiveMinuteBar] = [bars[-1]]
    idx = len(bars) - 2
    while idx >= 0 and len(seg) < max_lookback:
        gap = (seg[-1].bucket_start - bars[idx].bucket_start).total_seconds()
        if gap <= 0 or gap > config.max_session_gap_seconds:
            break
        seg.append(bars[idx])
        idx -= 1
    seg.reverse()

    if len(seg) < min_needed:
        return None

    trig = seg[-1]
    if trig.trade_count < config.min_bar_trades:
        return None
    if trig.close >= trig.open:
        return None
    trig_range = trig.high - trig.low
    if trig_range <= 0 or trig.close <= 0:
        return None

    close_pos = (trig.close - trig.low) / trig_range
    if close_pos > config.max_close_position_in_bar:
        return None

    if config.require_non_positive_delta and trig.signed_delta_qty > 0.0:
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
            if box_height <= 0 or range_low <= 0 or range_high <= 0:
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
                if drift_ratio > config.max_upward_drift_ratio:
                    continue

            fakeout_peak = max(b.high for b in brk)
            breakout_exc = fakeout_peak - range_high
            breakout_bps = (breakout_exc / range_high) * 10_000.0
            breakout_atr = breakout_exc / avg_bar_range
            if (
                breakout_bps < config.min_breakout_bps
                or breakout_atr < config.min_breakout_atr_multiple
                or breakout_exc > config.max_breakout_box_multiple * box_height
            ):
                continue

            if k_brk > 1 and min(b.low for b in brk[:-1]) < range_low - 0.10 * box_height:
                continue

            if trig.close >= range_high:
                continue

            reentry_fraction = (range_high - trig.close) / box_height
            if reentry_fraction < config.min_reentry_box_fraction:
                continue

            flush_drop = fakeout_peak - trig.close
            flush_drop_bps = (flush_drop / fakeout_peak) * 10_000.0
            flush_atr = flush_drop / avg_bar_range
            if (
                flush_drop_bps < config.min_flush_drop_bps
                or flush_atr < config.min_flush_atr_multiple
                or flush_atr > config.max_flush_atr_multiple
            ):
                continue

            trigger_body = trig.open - trig.close
            two_bar_body = (
                (brk[-2].open - trig.close)
                if (k_brk >= 2 and brk[-2].close < brk[-2].open)
                else trigger_body
            )
            effective_body_atr = max(trigger_body, 0.75 * two_bar_body) / avg_bar_range
            if effective_body_atr < config.min_trigger_body_atr_multiple:
                continue

            avg_cons_vol = fmean(b.volume for b in cons)
            vol_ratio = (trig.volume / avg_cons_vol) if avg_cons_vol > 0 else 1.0
            if avg_cons_vol > 0 and vol_ratio < config.min_flush_volume_ratio:
                continue

            variance = fmean((r - avg_bar_range) ** 2 for r in cons_ranges)
            std_range = math.sqrt(variance)
            raw_z = (
                (flush_drop - avg_bar_range) / std_range
                if std_range > avg_bar_range * 0.12
                else flush_atr * 1.8
            )
            flush_z_score = min(15.0, max(2.5, raw_z))
            box_height_bps = (box_height / range_low) * 10_000.0

            return BullTrapShortPattern(
                consolidation_bars=len(cons),
                breakout_bars=k_brk,
                bar_seconds=config.bar_seconds,
                range_low=range_low,
                range_high=range_high,
                box_height=box_height,
                box_height_bps=box_height_bps,
                avg_bar_range=avg_bar_range,
                box_atr_multiple=box_atr,
                efficiency_ratio=efficiency_ratio,
                fakeout_peak=fakeout_peak,
                breakout_bps=breakout_bps,
                breakout_atr_multiple=breakout_atr,
                trigger_open=trig.open,
                trigger_high=trig.high,
                trigger_low=trig.low,
                trigger_close=trig.close,
                flush_drop_price=flush_drop,
                flush_drop_bps=flush_drop_bps,
                flush_atr_multiple=flush_atr,
                flush_z_score=flush_z_score,
                trigger_body_atr_multiple=effective_body_atr,
                reentry_box_fraction=reentry_fraction,
                close_position_in_bar=close_pos,
                trigger_volume=trig.volume,
                avg_consolidation_volume=avg_cons_vol,
                volume_ratio=vol_ratio,
                trigger_notional=trig.notional,
                trigger_signed_delta_qty=trig.signed_delta_qty,
                trigger_trade_count=trig.trade_count,
                broke_consolidation_low=trig.close < range_low,
            )

    return None

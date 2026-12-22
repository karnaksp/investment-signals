"""Pure causal TradingView-inspired quantitative channel, regime, and ML swing indicators.

All series computations are strictly causal (zero look-ahead / non-repainting):
the state at index ``i`` depends exclusively on bars ``0..i``.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from tinvest_signal_engine.domain.signal_horizon import (
    SwingCandidate,
    compute_swing_confluence_score,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime


class BarLike(Protocol):
    """Minimal OHLCV daily bar interface compatible with ``DailyBar``."""

    @property
    def ts(self) -> datetime: ...

    @property
    def open(self) -> float: ...

    @property
    def high(self) -> float: ...

    @property
    def low(self) -> float: ...

    @property
    def close(self) -> float: ...

    @property
    def volume(self) -> float: ...


# ---------------------------------------------------------------------------
# Per-bar state dataclasses
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TrendImpulseState:
    """Trend Impulse Channels (Zeiierman) causal stair-step state."""

    direction: int  # +1 bull | -1 bear
    trend: float
    upper: float
    lower: float
    atr: float
    bars_in_trend: int
    event: str  # flip_long|flip_short|step_long|step_short|retest_long|retest_short|""


@dataclass(frozen=True, slots=True)
class RangeFilterState:
    """DonovanWall Range Filter causal state."""

    filt: float
    smooth_rng: float
    direction: int  # +1 bull | -1 bear
    upward: int
    downward: int


@dataclass(frozen=True, slots=True)
class AvwapState:
    """Causal Anchored VWAP from trailing lookback swing high and swing low."""

    from_high: float
    from_low: float
    pinched: bool


@dataclass(frozen=True, slots=True)
class VolumeProfileState:
    """Causal rolling Volume Profile (POC / VAH / VAL at 70% value area)."""

    poc: float
    vah: float
    val: float


@dataclass(frozen=True, slots=True)
class RegimeState:
    """Choppiness Index + Kaufman Efficiency Ratio + Wilder ADX."""

    chop: float
    er: float
    adx: float
    regime: str  # TRENDING | CHOPPY | NEUTRAL


@dataclass(frozen=True, slots=True)
class SqueezeMomentumState:
    """LazyBear TTM Squeeze Momentum state."""

    squeeze_on: bool
    squeeze_fired: bool
    momentum: float
    momentum_rising: bool


@dataclass(frozen=True, slots=True)
class WaveTrendState:
    """LazyBear WaveTrend Oscillator state."""

    wt1: float
    wt2: float
    cross_up: bool
    cross_down: bool
    oversold: bool
    overbought: bool


@dataclass(frozen=True, slots=True)
class VixFixState:
    """CM Williams VixFix synthetic fear/capitulation indicator."""

    wvf: float
    threshold: float
    panic_spike: bool
    panic_cooling: bool


@dataclass(frozen=True, slots=True)
class LorentzianState:
    """Strictly causal walk-forward Lorentzian kNN classifier vote."""

    score: float  # [-1.0, +1.0]
    bull_votes: int
    bear_votes: int
    n_samples: int


@dataclass(frozen=True, slots=True)
class KernelState:
    """Strictly causal Rational Quadratic Kernel regression estimate."""

    yhat: float
    slope: float
    z_dev: float


@dataclass(frozen=True, slots=True)
class QuantChannelBundle:
    """Precomputed O(N) causal indicator bundle for fast scan & backtest."""

    tic: list[TrendImpulseState]
    rf: list[RangeFilterState]
    avwap: list[AvwapState]
    vp: list[VolumeProfileState]
    regime: list[RegimeState]
    sqz: list[SqueezeMomentumState]
    wt: list[WaveTrendState]
    vixfix: list[VixFixState]
    lor: list[LorentzianState]
    kernel: list[KernelState]
    avg_vol20: list[float]


# ---------------------------------------------------------------------------
# Causal primitive helpers
# ---------------------------------------------------------------------------


def _true_ranges(bars: Sequence[BarLike]) -> list[float]:
    n = len(bars)
    if n == 0:
        return []
    trs = [max(0.0, bars[0].high - bars[0].low)]
    for i in range(1, n):
        cur = bars[i]
        prev_c = bars[i - 1].close
        tr = max(cur.high - cur.low, abs(cur.high - prev_c), abs(cur.low - prev_c))
        trs.append(max(0.0, tr))
    return trs


def _wilder_atr_series(bars: Sequence[BarLike], period: int = 14) -> list[float]:
    trs = _true_ranges(bars)
    n = len(trs)
    if n == 0:
        return []
    out = [0.0] * n
    running = 0.0
    for i in range(n):
        if i < period:
            running += trs[i]
            out[i] = running / (i + 1)
        elif i == period:
            running = sum(trs[1 : period + 1]) / period
            out[i] = running
        else:
            running = (running * (period - 1) + trs[i]) / period
            out[i] = running
    return out


def _ema_series(values: Sequence[float], period: int) -> list[float]:
    n = len(values)
    if n == 0:
        return []
    alpha = 2.0 / (period + 1.0)
    out = [0.0] * n
    ema = values[0]
    out[0] = ema
    for i in range(1, n):
        ema = alpha * values[i] + (1.0 - alpha) * ema
        out[i] = ema
    return out


def _sma_series(values: Sequence[float], period: int) -> list[float]:
    n = len(values)
    if n == 0:
        return []
    out = [0.0] * n
    s = 0.0
    for i in range(n):
        s += values[i]
        if i >= period:
            s -= values[i - period]
        cnt = min(i + 1, period)
        out[i] = s / cnt
    return out


def _rsi_series(closes: Sequence[float], period: int = 14) -> list[float]:
    n = len(closes)
    if n == 0:
        return []
    out = [50.0] * n
    avg_g = 0.0
    avg_l = 0.0
    for i in range(1, n):
        diff = closes[i] - closes[i - 1]
        gain = max(0.0, diff)
        loss = max(0.0, -diff)
        if i <= period:
            avg_g += gain
            avg_l += loss
            if i == period:
                avg_g /= period
                avg_l /= period
                if avg_l <= 1e-12:
                    out[i] = 100.0 if avg_g > 0.0 else 50.0
                else:
                    out[i] = 100.0 - 100.0 / (1.0 + avg_g / avg_l)
        else:
            avg_g = (avg_g * (period - 1) + gain) / period
            avg_l = (avg_l * (period - 1) + loss) / period
            if avg_l <= 1e-12:
                out[i] = 100.0 if avg_g > 0.0 else 50.0
            else:
                out[i] = 100.0 - 100.0 / (1.0 + avg_g / avg_l)
    return out


def _cci_series(bars: Sequence[BarLike], period: int = 20) -> list[float]:
    n = len(bars)
    if n == 0:
        return []
    tp = [(b.high + b.low + b.close) / 3.0 for b in bars]
    sma = _sma_series(tp, period)
    out = [0.0] * n
    for i in range(period - 1, n):
        window = tp[i - period + 1 : i + 1]
        mean = sma[i]
        mad = sum(abs(v - mean) for v in window) / period
        out[i] = (tp[i] - mean) / (0.015 * mad) if mad > 1e-12 else 0.0
    return out


def _avg_prior_volume_series(bars: Sequence[BarLike], window: int = 20) -> list[float]:
    n = len(bars)
    out = [0.0] * n
    for i in range(1, n):
        start = max(0, i - window)
        vols = [bars[j].volume for j in range(start, i) if bars[j].volume > 0.0]
        out[i] = (sum(vols) / len(vols)) if vols else 0.0
    return out


# ---------------------------------------------------------------------------
# 10 causal TradingView / Quantitative indicators
# ---------------------------------------------------------------------------


def compute_trend_impulse_channels_series(
    bars: Sequence[BarLike],
    *,
    flip_mult: float = 2.86,
    max_step_atr: float = -0.034,
    band_mult: float = 2.02,
    hold_bars: int = 0,
    atr_len: int = 14,
) -> list[TrendImpulseState]:
    """Compute causal stair-step Trend Impulse Channels (Zeiierman-style)."""
    n = len(bars)
    if n == 0:
        return []
    atrs = _wilder_atr_series(bars, period=atr_len)
    direction = 1
    trend = bars[0].close
    bars_in_trend = 0
    band0 = band_mult * atrs[0]
    out: list[TrendImpulseState] = [
        TrendImpulseState(
            direction=direction,
            trend=trend,
            upper=trend + band0,
            lower=trend - band0,
            atr=atrs[0],
            bars_in_trend=0,
            event="",
        )
    ]

    for i in range(1, n):
        bar = bars[i]
        atr = atrs[i]
        trigger = flip_mult * atr
        band = band_mult * atr
        bars_in_trend += 1
        event = ""

        flipped = False
        if atr > 0.0 and bars_in_trend >= hold_bars:
            if direction == 1 and bar.close < trend - trigger:
                direction = -1
                trend = bar.close
                bars_in_trend = 0
                event = "flip_short"
                flipped = True
            elif direction == -1 and bar.close > trend + trigger:
                direction = 1
                trend = bar.close
                bars_in_trend = 0
                event = "flip_long"
                flipped = True

        if not flipped and atr > 0.0:
            if direction == 1 and bar.close > trend + band:
                delta = bar.close - (trend + band)
                step = min(delta, max_step_atr * atr) if max_step_atr > 0.0 else max(0.0, delta + max_step_atr * atr)
                if step > 0.0:
                    trend += step
                    event = "step_long"
            elif direction == -1 and bar.close < trend - band:
                delta = (trend - band) - bar.close
                step = min(delta, max_step_atr * atr) if max_step_atr > 0.0 else max(0.0, delta + max_step_atr * atr)
                if step > 0.0:
                    trend -= step
                    event = "step_short"
            elif direction == 1 and bar.low <= trend + 0.35 * atr and bar.close >= trend and bar.close > bar.open:
                event = "retest_long"
            elif direction == -1 and bar.high >= trend - 0.35 * atr and bar.close <= trend and bar.close < bar.open:
                event = "retest_short"

        out.append(
            TrendImpulseState(
                direction=direction,
                trend=trend,
                upper=trend + band,
                lower=trend - band,
                atr=atr,
                bars_in_trend=bars_in_trend,
                event=event,
            )
        )
    return out


def compute_range_filter_series(
    bars: Sequence[BarLike],
    *,
    period: int = 20,
    mult: float = 2.6,
) -> list[RangeFilterState]:
    """Compute causal DonovanWall Range Filter."""
    n = len(bars)
    if n == 0:
        return []
    abs_diffs = [0.0, *(abs(bars[i].close - bars[i - 1].close) for i in range(1, n))]
    avrng = _ema_series(abs_diffs, period)
    wper = max(2, period * 2 - 1)
    smooth = [v * mult for v in _ema_series(avrng, wper)]

    filt = bars[0].close
    upward = 0
    downward = 0
    direction = 1
    out = [RangeFilterState(filt=filt, smooth_rng=smooth[0], direction=direction, upward=0, downward=0)]
    for i in range(1, n):
        px = bars[i].close
        r = smooth[i]
        prev_filt = filt
        if px > prev_filt:
            filt = max(px - r, prev_filt)
        elif (px + r) > prev_filt:
            filt = prev_filt
        else:
            filt = px + r
        if filt > prev_filt:
            upward += 1
            downward = 0
            direction = 1
        elif filt < prev_filt:
            downward += 1
            upward = 0
            direction = -1
        out.append(
            RangeFilterState(
                filt=filt,
                smooth_rng=r,
                direction=direction,
                upward=upward,
                downward=downward,
            )
        )
    return out


def compute_avwap_series(
    bars: Sequence[BarLike],
    *,
    lookback: int = 40,
) -> list[AvwapState]:
    """Compute causal Anchored VWAP from trailing lookback swing high and low."""
    n = len(bars)
    if n == 0:
        return []
    atrs = _wilder_atr_series(bars, period=14)
    out: list[AvwapState] = []
    for i in range(n):
        start = max(0, i - lookback + 1)
        hi_idx = start
        lo_idx = start
        for j in range(start + 1, i + 1):
            if bars[j].high >= bars[hi_idx].high:
                hi_idx = j
            if bars[j].low <= bars[lo_idx].low:
                lo_idx = j

        def _vwap_from(anchor: int, end: int) -> float:
            pv = 0.0
            vv = 0.0
            for k in range(anchor, end + 1):
                b = bars[k]
                vol = b.volume if b.volume > 0.0 else 1.0
                tp = (b.high + b.low + b.close) / 3.0
                pv += tp * vol
                vv += vol
            return (pv / vv) if vv > 0.0 else bars[end].close

        av_hi = _vwap_from(hi_idx, i)
        av_lo = _vwap_from(lo_idx, i)
        atr = atrs[i]
        pinched = atr > 0.0 and abs(av_hi - av_lo) <= 1.2 * atr
        out.append(AvwapState(from_high=av_hi, from_low=av_lo, pinched=pinched))
    return out


def compute_volume_profile_series(
    bars: Sequence[BarLike],
    *,
    window: int = 40,
    bins: int = 24,
) -> list[VolumeProfileState]:
    """Compute causal rolling Volume Profile returning POC, VAH, VAL (70% Value Area)."""
    n = len(bars)
    if n == 0:
        return []
    out: list[VolumeProfileState] = []
    for i in range(n):
        start = max(0, i - window + 1)
        lo_p = min(bars[j].low for j in range(start, i + 1))
        hi_p = max(bars[j].high for j in range(start, i + 1))
        span = hi_p - lo_p
        if span <= 1e-12 or bins <= 2:
            c = bars[i].close
            out.append(VolumeProfileState(poc=c, vah=hi_p, val=lo_p))
            continue
        step = span / bins
        hist = [0.0] * bins
        for j in range(start, i + 1):
            b = bars[j]
            tp = (b.high + b.low + b.close) / 3.0
            idx_bin = int((tp - lo_p) / step)
            if idx_bin >= bins:
                idx_bin = bins - 1
            elif idx_bin < 0:
                idx_bin = 0
            hist[idx_bin] += b.volume if b.volume > 0.0 else 1.0
        poc_idx = 0
        for k in range(1, bins):
            if hist[k] > hist[poc_idx]:
                poc_idx = k
        total_v = sum(hist)
        target_v = 0.70 * total_v
        acc_v = hist[poc_idx]
        left = poc_idx
        right = poc_idx
        while acc_v < target_v and (left > 0 or right < bins - 1):
            left_v = hist[left - 1] if left > 0 else -1.0
            right_v = hist[right + 1] if right < bins - 1 else -1.0
            if right_v >= left_v and right < bins - 1:
                right += 1
                acc_v += hist[right]
            elif left > 0:
                left -= 1
                acc_v += hist[left]
            else:
                break
        poc = lo_p + (poc_idx + 0.5) * step
        val = lo_p + left * step
        vah = lo_p + (right + 1) * step
        out.append(VolumeProfileState(poc=poc, vah=vah, val=val))
    return out


def compute_regime_series(
    bars: Sequence[BarLike],
    *,
    chop_len: int = 14,
    er_len: int = 10,
    adx_len: int = 14,
) -> list[RegimeState]:
    """Compute causal Choppiness Index, Kaufman Efficiency Ratio, and Wilder ADX."""
    n = len(bars)
    if n == 0:
        return []
    trs = _true_ranges(bars)
    plus_dm = [0.0] * n
    minus_dm = [0.0] * n
    for i in range(1, n):
        up = bars[i].high - bars[i - 1].high
        dn = bars[i - 1].low - bars[i].low
        if up > dn and up > 0.0:
            plus_dm[i] = up
        if dn > up and dn > 0.0:
            minus_dm[i] = dn

    sm_tr = 0.0
    sm_pdm = 0.0
    sm_mdm = 0.0
    dx_vals = [0.0] * n
    adx_vals = [0.0] * n
    for i in range(1, n):
        if i <= adx_len:
            sm_tr += trs[i]
            sm_pdm += plus_dm[i]
            sm_mdm += minus_dm[i]
        else:
            sm_tr = sm_tr - (sm_tr / adx_len) + trs[i]
            sm_pdm = sm_pdm - (sm_pdm / adx_len) + plus_dm[i]
            sm_mdm = sm_mdm - (sm_mdm / adx_len) + minus_dm[i]
        if i >= adx_len and sm_tr > 1e-12:
            pdi = 100.0 * sm_pdm / sm_tr
            mdi = 100.0 * sm_mdm / sm_tr
            denom = pdi + mdi
            dx_vals[i] = (100.0 * abs(pdi - mdi) / denom) if denom > 1e-12 else 0.0
            if i == adx_len:
                adx_vals[i] = dx_vals[i]
            else:
                adx_vals[i] = (adx_vals[i - 1] * (adx_len - 1) + dx_vals[i]) / adx_len

    out: list[RegimeState] = []
    log_chop = math.log10(chop_len) if chop_len > 1 else 1.0
    for i in range(n):
        if i >= chop_len:
            sum_tr = sum(trs[i - chop_len + 1 : i + 1])
            hi_w = max(bars[j].high for j in range(i - chop_len + 1, i + 1))
            lo_w = min(bars[j].low for j in range(i - chop_len + 1, i + 1))
            rng = hi_w - lo_w
            chop = (100.0 * math.log10(sum_tr / rng) / log_chop) if (rng > 1e-12 and sum_tr > 1e-12) else 50.0
            chop = max(0.0, min(100.0, chop))
        else:
            chop = 50.0

        if i >= er_len:
            change = abs(bars[i].close - bars[i - er_len].close)
            volat = sum(abs(bars[j].close - bars[j - 1].close) for j in range(i - er_len + 1, i + 1))
            er = (change / volat) if volat > 1e-12 else 0.0
        else:
            er = 0.0

        adx = adx_vals[i]
        if chop < 42.0 or (adx >= 25.0 and er >= 0.35):
            regime = "TRENDING"
        elif chop > 58.0:
            regime = "CHOPPY"
        else:
            regime = "NEUTRAL"
        out.append(RegimeState(chop=chop, er=er, adx=adx, regime=regime))
    return out


def _linreg_last(values: Sequence[float]) -> float:
    m = len(values)
    if m < 2:
        return values[-1] if values else 0.0
    x_mean = (m - 1) / 2.0
    y_mean = sum(values) / m
    num = 0.0
    den = 0.0
    for idx, y in enumerate(values):
        dx = idx - x_mean
        num += dx * (y - y_mean)
        den += dx * dx
    slope = (num / den) if den > 1e-12 else 0.0
    intercept = y_mean - slope * x_mean
    return intercept + slope * (m - 1)


def compute_squeeze_momentum_series(
    bars: Sequence[BarLike],
    *,
    length: int = 20,
    bb_mult: float = 2.0,
    kc_mult: float = 1.5,
) -> list[SqueezeMomentumState]:
    """Compute causal LazyBear TTM Squeeze Momentum."""
    n = len(bars)
    if n == 0:
        return []
    closes = [b.close for b in bars]
    sma_c = _sma_series(closes, length)
    trs = _true_ranges(bars)
    sma_tr = _sma_series(trs, length)

    sqz_flags: list[bool] = [False] * n
    deltas: list[float] = [0.0] * n
    for i in range(n):
        start = max(0, i - length + 1)
        win_c = closes[start : i + 1]
        mean_c = sma_c[i]
        var = sum((x - mean_c) ** 2 for x in win_c) / len(win_c)
        std = math.sqrt(var)
        bb_up = mean_c + bb_mult * std
        bb_lo = mean_c - bb_mult * std
        kc_up = mean_c + kc_mult * sma_tr[i]
        kc_lo = mean_c - kc_mult * sma_tr[i]
        sqz_flags[i] = i >= length - 1 and bb_lo > kc_lo and bb_up < kc_up

        hi_w = max(bars[j].high for j in range(start, i + 1))
        lo_w = min(bars[j].low for j in range(start, i + 1))
        mid = ((hi_w + lo_w) / 2.0 + mean_c) / 2.0
        deltas[i] = closes[i] - mid

    out: list[SqueezeMomentumState] = []
    prev_mom = 0.0
    for i in range(n):
        start = max(0, i - length + 1)
        mom = _linreg_last(deltas[start : i + 1]) if i >= length - 1 else 0.0
        fired = i > 0 and sqz_flags[i - 1] and not sqz_flags[i]
        rising = mom > prev_mom
        prev_mom = mom
        out.append(
            SqueezeMomentumState(
                squeeze_on=sqz_flags[i],
                squeeze_fired=fired,
                momentum=mom,
                momentum_rising=rising,
            )
        )
    return out


def compute_wavetrend_series(
    bars: Sequence[BarLike],
    *,
    ch_len: int = 10,
    avg_len: int = 21,
) -> list[WaveTrendState]:
    """Compute causal LazyBear WaveTrend Oscillator."""
    n = len(bars)
    if n == 0:
        return []
    hlc3 = [(b.high + b.low + b.close) / 3.0 for b in bars]
    esa = _ema_series(hlc3, ch_len)
    abs_dev = [abs(hlc3[i] - esa[i]) for i in range(n)]
    d = _ema_series(abs_dev, ch_len)
    ci = [(hlc3[i] - esa[i]) / (0.015 * d[i]) if d[i] > 1e-12 else 0.0 for i in range(n)]
    wt1 = _ema_series(ci, avg_len)
    wt2 = _sma_series(wt1, 4)

    out: list[WaveTrendState] = []
    for i in range(n):
        cross_up = i > 0 and wt1[i - 1] <= wt2[i - 1] and wt1[i] > wt2[i]
        cross_down = i > 0 and wt1[i - 1] >= wt2[i - 1] and wt1[i] < wt2[i]
        out.append(
            WaveTrendState(
                wt1=wt1[i],
                wt2=wt2[i],
                cross_up=cross_up,
                cross_down=cross_down,
                oversold=wt1[i] <= -35.0,
                overbought=wt1[i] >= 35.0,
            )
        )
    return out


def compute_vixfix_series(
    bars: Sequence[BarLike],
    *,
    pd_len: int = 22,
    bb_len: int = 20,
    mult: float = 2.0,
    lb: int = 50,
) -> list[VixFixState]:
    """Compute causal CM Williams VixFix synthetic capitulation indicator."""
    n = len(bars)
    if n == 0:
        return []
    wvf = [0.0] * n
    for i in range(n):
        start = max(0, i - pd_len + 1)
        hc = max(bars[j].close for j in range(start, i + 1))
        wvf[i] = ((hc - bars[i].low) / hc) * 100.0 if hc > 1e-12 else 0.0

    sma_w = _sma_series(wvf, bb_len)
    thresholds = [0.0] * n
    spikes = [False] * n
    for i in range(n):
        start_b = max(0, i - bb_len + 1)
        win = wvf[start_b : i + 1]
        mean = sma_w[i]
        std = math.sqrt(sum((x - mean) ** 2 for x in win) / len(win))
        upper_band = mean + mult * std
        start_l = max(0, i - lb + 1)
        range_high = max(wvf[j] for j in range(start_l, i + 1)) * 0.85
        thr = min(upper_band, range_high) if range_high > 0.0 else upper_band
        thresholds[i] = thr
        spikes[i] = i >= bb_len and wvf[i] >= thr and wvf[i] >= 4.0

    out: list[VixFixState] = []
    for i in range(n):
        recent_spike = any(spikes[j] for j in range(max(0, i - 3), i))
        cooling = recent_spike and wvf[i] < wvf[i - 1] and bars[i].close > bars[i].open if i > 0 else False
        out.append(
            VixFixState(
                wvf=wvf[i],
                threshold=thresholds[i],
                panic_spike=spikes[i],
                panic_cooling=cooling,
            )
        )
    return out


def compute_lorentzian_series(
    bars: Sequence[BarLike],
    *,
    neighbors: int = 8,
    max_lookback: int = 220,
    step: int = 4,
    horizon: int = 4,
    _wt_pre: Sequence[WaveTrendState] | None = None,
    _reg_pre: Sequence[RegimeState] | None = None,
) -> list[LorentzianState]:
    """Compute strictly causal walk-forward Lorentzian kNN classifier votes.

    Uses ONLY historical feature rows ``j <= i - horizon - 1`` so the label
    ``sign(close[j + horizon] - close[j])`` NEVER touches bar ``>= i``.
    """
    n = len(bars)
    if n == 0:
        return []
    closes = [b.close for b in bars]
    rsi = _rsi_series(closes, period=14)
    cci = _cci_series(bars, period=20)
    wt = _wt_pre if _wt_pre is not None else compute_wavetrend_series(bars)
    reg = _reg_pre if _reg_pre is not None else compute_regime_series(bars)

    # Normalize features onto comparable bounded scales (causal fixed scaling)
    f1 = [rsi[i] / 25.0 for i in range(n)]
    f2 = [max(-4.0, min(4.0, wt[i].wt1 / 25.0)) for i in range(n)]
    f3 = [max(-4.0, min(4.0, cci[i] / 100.0)) for i in range(n)]
    f4 = [reg[i].adx / 25.0 for i in range(n)]

    log = math.log1p
    out: list[LorentzianState] = []
    min_train = 35
    for i in range(n):
        max_j = i - horizon - 1
        if max_j < min_train:
            out.append(LorentzianState(score=0.0, bull_votes=0, bear_votes=0, n_samples=0))
            continue
        min_j = max(25, max_j - max_lookback)
        x1, x2, x3, x4 = f1[i], f2[i], f3[i], f4[i]

        dists: list[tuple[float, int]] = []
        for j in range(min_j, max_j + 1, step):
            d = log(abs(x1 - f1[j])) + log(abs(x2 - f2[j])) + log(abs(x3 - f3[j])) + log(abs(x4 - f4[j]))
            future_ret = closes[j + horizon] - closes[j]
            lbl = 1 if future_ret > 0.0 else (-1 if future_ret < 0.0 else 0)
            if lbl != 0:
                dists.append((d, lbl))

        if len(dists) < neighbors:
            out.append(LorentzianState(score=0.0, bull_votes=0, bear_votes=0, n_samples=len(dists)))
            continue
        dists.sort(key=lambda pair: pair[0])
        top = dists[:neighbors]
        bull = sum(1 for _, lbl in top if lbl > 0)
        bear = sum(1 for _, lbl in top if lbl < 0)
        score = (bull - bear) / neighbors
        out.append(LorentzianState(score=score, bull_votes=bull, bear_votes=bear, n_samples=len(dists)))
    return out


def compute_causal_rq_kernel_series(
    bars: Sequence[BarLike],
    *,
    lookback: int = 16,
    h_param: float = 8.0,
    r_param: float = 8.0,
) -> list[KernelState]:
    """Compute strictly backwards causal Rational Quadratic Kernel regression."""
    n = len(bars)
    if n == 0:
        return []
    weights = [(1.0 + (lag * lag) / (2.0 * r_param * h_param * h_param)) ** (-r_param) for lag in range(lookback)]
    atrs = _wilder_atr_series(bars, period=14)
    out: list[KernelState] = []
    prev_y = bars[0].close
    for i in range(n):
        max_lag = min(lookback, i + 1)
        num = 0.0
        den = 0.0
        for lag in range(max_lag):
            w = weights[lag]
            num += bars[i - lag].close * w
            den += w
        yhat = (num / den) if den > 0.0 else bars[i].close
        slope = yhat - prev_y
        prev_y = yhat
        atr = atrs[i]
        z_dev = ((bars[i].close - yhat) / atr) if atr > 1e-12 else 0.0
        out.append(KernelState(yhat=yhat, slope=slope, z_dev=z_dev))
    return out


def precompute_quant_bundle(
    bars: Sequence[BarLike],
    *,
    flip_mult: float = 2.86,
    max_step_atr: float = -0.034,
    band_mult: float = 2.02,
    hold_bars: int = 0,
) -> QuantChannelBundle:
    """Precompute all 10 causal TradingView/Quant indicator series in one pass."""
    tic = compute_trend_impulse_channels_series(
        bars,
        flip_mult=flip_mult,
        max_step_atr=max_step_atr,
        band_mult=band_mult,
        hold_bars=hold_bars,
    )
    rf = compute_range_filter_series(bars)
    avwap = compute_avwap_series(bars)
    vp = compute_volume_profile_series(bars)
    regime = compute_regime_series(bars)
    sqz = compute_squeeze_momentum_series(bars)
    wt = compute_wavetrend_series(bars)
    vixfix = compute_vixfix_series(bars)
    lor = compute_lorentzian_series(bars, _wt_pre=wt, _reg_pre=regime)
    kernel = compute_causal_rq_kernel_series(bars)
    avg_vol20 = _avg_prior_volume_series(bars, window=20)
    return QuantChannelBundle(
        tic=tic,
        rf=rf,
        avwap=avwap,
        vp=vp,
        regime=regime,
        sqz=sqz,
        wt=wt,
        vixfix=vixfix,
        lor=lor,
        kernel=kernel,
        avg_vol20=avg_vol20,
    )


# ---------------------------------------------------------------------------
# Channel-aware candidate builder & composite multi-layer detectors
# ---------------------------------------------------------------------------


def _default_carry_note(instrument_id: str) -> str:
    iid = (instrument_id or "").upper()
    if "SPBDMFUT" in iid or "PERP" in iid:
        return "Учитывайте фандинг вечного контракта (обычно каждые 8ч)."
    if "SPBFUT" in iid:
        return "Без маржинального процента; следите за базисом к споту и экспирацией."
    return "Для лонга с плечом / шорта учитывайте овернайт-комиссию брокера."


def _build_channel_swing_candidate(
    *,
    ticker: str,
    instrument_id: str,
    signal_type: str,
    direction: str,
    bar: BarLike,
    tic: TrendImpulseState,
    vp: VolumeProfileState,
    holding_window_ru: str,
    reasons: tuple[str, ...],
    has_volume_confirm: bool = False,
    global_parity_aligned: bool = False,
    stop_override: float | None = None,
    stop_atr_mult: float = 1.3,
    tp1_atr_mult: float = 1.25,
    tp2_atr_mult: float = 2.6,
) -> SwingCandidate | None:
    close = bar.close
    atr = tic.atr
    if close <= 0.0 or atr <= 0.0:
        return None
    is_long = direction == "long"
    sign = 1.0 if is_long else -1.0

    # Anchor stop to structural channel level when valid & within sane ATR risk bounds
    if stop_override is not None:
        raw_dist = (close - stop_override) if is_long else (stop_override - close)
        stop_dist = max(close * 0.011, min(atr * 1.9, max(atr * 0.9, raw_dist)))
    else:
        stop_dist = max(close * 0.011, atr * stop_atr_mult)

    tp1_dist = max(close * 0.012, atr * tp1_atr_mult)
    tp2_dist = max(close * 0.020, atr * tp2_atr_mult)

    # Pull TP2 just inside opposite channel band if that still gives >= 1.5 R:R
    chan_target = (tic.upper - close) if is_long else (close - tic.lower)
    if chan_target >= stop_dist * 1.55:
        tp2_dist = max(tp2_dist, min(chan_target, atr * 3.0))

    # Avoid placing TP2 directly behind a thick POC wall if POC gives a clean nearby target
    if is_long and vp.poc > close and (vp.poc - close) >= stop_dist * 1.55 and (vp.poc - close) < tp2_dist:
        tp2_dist = (vp.poc - close) * 0.97
    elif not is_long and vp.poc < close and (close - vp.poc) >= stop_dist * 1.55 and (close - vp.poc) < tp2_dist:
        tp2_dist = (close - vp.poc) * 0.97

    if tp2_dist / stop_dist < 1.5:
        tp2_dist = stop_dist * 1.6
    if tp1_dist >= tp2_dist:
        tp1_dist = tp2_dist * 0.55

    stop_price = close - sign * stop_dist
    tp1_price = close + sign * tp1_dist
    tp2_price = close + sign * tp2_dist
    potential_pct = (tp2_dist / close) * 100.0
    rr = tp2_dist / stop_dist
    if potential_pct < 2.0 or rr < 1.5 or stop_price <= 0.0:
        return None

    zone_half = min(atr * 0.2, close * 0.004)
    score = compute_swing_confluence_score(
        has_structure=True,
        has_volume_confirm=has_volume_confirm,
        positioning_aligned=False,
        global_parity_aligned=global_parity_aligned,
        clean_calendar=True,
    )
    return SwingCandidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type=signal_type,
        direction=direction,
        entry_low=close - zone_half,
        entry_high=close + zone_half,
        entry_mid=close,
        stop_price=stop_price,
        tp1_price=tp1_price,
        tp2_price=tp2_price,
        daily_atr_pct=(atr / close) * 100.0,
        potential_pct=potential_pct,
        risk_reward=rr,
        confluence_score=score,
        confluence_reasons_ru=reasons,
        carry_note_ru=_default_carry_note(instrument_id),
        holding_window_ru=holding_window_ru,
        detected_at=bar.ts,
    )


def evaluate_quant_bundle_at(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BarLike],
    bundle: QuantChannelBundle,
    idx: int,
) -> list[SwingCandidate]:
    """Evaluate all composite multi-layer TradingView/Quant SWING setups at bar ``idx``."""
    if idx < 35 or idx >= len(bars):
        return []
    bar = bars[idx]
    prev = bars[idx - 1]
    tic = bundle.tic[idx]
    rf = bundle.rf[idx]
    av = bundle.avwap[idx]
    vp = bundle.vp[idx]
    reg = bundle.regime[idx]
    sqz = bundle.sqz[idx]
    wt = bundle.wt[idx]
    vf = bundle.vixfix[idx]
    lor = bundle.lor[idx]
    krn = bundle.kernel[idx]
    avg_vol = bundle.avg_vol20[idx]
    vol_ratio = (bar.volume / avg_vol) if avg_vol > 0.0 else 0.0
    atr = tic.atr
    if atr <= 0.0 or bar.close <= 0.0:
        return []

    out: list[SwingCandidate] = []

    def _add(cand: SwingCandidate | None) -> None:
        if cand is not None:
            out.append(cand)

    # 1. Trend Impulse Channel Flip + Range Filter + Regime + Volume
    if tic.event == "flip_long" and rf.direction == 1 and reg.chop < 54.0 and vol_ratio >= 1.1:
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_tic_flip_long",
                direction="long",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Trend Impulse Channel flip вверх (полка {tic.trend:g})",
                    f"Range Filter UP, CHOP={reg.chop:.0f}, объём {vol_ratio:.1f}x",
                ),
                has_volume_confirm=vol_ratio >= 1.25,
                stop_override=tic.trend - 0.35 * atr,
            )
        )
    elif tic.event == "flip_short" and rf.direction == -1 and reg.chop < 54.0 and vol_ratio >= 1.1:
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_tic_flip_short",
                direction="short",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Trend Impulse Channel flip вниз (полка {tic.trend:g})",
                    f"Range Filter DOWN, CHOP={reg.chop:.0f}, объём {vol_ratio:.1f}x",
                ),
                has_volume_confirm=vol_ratio >= 1.25,
                stop_override=tic.trend + 0.35 * atr,
            )
        )

    # 2. Trend Impulse Channel Retest + WaveTrend turn + Range Filter + POC clearance
    if (
        tic.event == "retest_long"
        and rf.direction == 1
        and (wt.cross_up or wt.wt1 > wt.wt2 or wt.oversold)
        and (vp.poc <= bar.close or (vp.poc - bar.close) >= 1.1 * atr)
    ):
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_tic_retest_long",
                direction="long",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="2–6 дн.",
                reasons=(
                    f"Ретест полки TIC {tic.trend:g} (Range Filter UP)",
                    f"WaveTrend {wt.wt1:.0f}, POC {vp.poc:g}",
                ),
                has_volume_confirm=vol_ratio >= 1.15,
                stop_override=tic.trend - 0.85 * atr,
            )
        )
    elif (
        tic.event == "retest_short"
        and rf.direction == -1
        and (wt.cross_down or wt.wt1 < wt.wt2 or wt.overbought)
        and (vp.poc >= bar.close or (bar.close - vp.poc) >= 1.1 * atr)
    ):
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_tic_retest_short",
                direction="short",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="2–6 дн.",
                reasons=(
                    f"Ретест полки TIC {tic.trend:g} (Range Filter DOWN)",
                    f"WaveTrend {wt.wt1:.0f}, POC {vp.poc:g}",
                ),
                has_volume_confirm=vol_ratio >= 1.15,
                stop_override=tic.trend + 0.85 * atr,
            )
        )

    # 3. Trend Impulse Channel Step Momentum + Trending regime + Squeeze/Lorentzian
    if (
        tic.event == "step_long"
        and reg.chop < 48.0
        and vol_ratio >= 1.2
        and (sqz.momentum > 0.0 or lor.score >= 0.25)
    ):
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_tic_step_momentum_long",
                direction="long",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Шаг вверх TIC {tic.trend:g} (CHOP={reg.chop:.0f}, ER={reg.er:.2f})",
                    f"Lorentzian {lor.bull_votes}/{lor.bear_votes}, объём {vol_ratio:.1f}x",
                ),
                has_volume_confirm=True,
                stop_override=tic.trend - 0.5 * atr,
            )
        )
    elif (
        tic.event == "step_short"
        and reg.chop < 48.0
        and vol_ratio >= 1.2
        and (sqz.momentum < 0.0 or lor.score <= -0.25)
    ):
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_tic_step_momentum_short",
                direction="short",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Шаг вниз TIC {tic.trend:g} (CHOP={reg.chop:.0f}, ER={reg.er:.2f})",
                    f"Lorentzian {lor.bear_votes}/{lor.bull_votes}, объём {vol_ratio:.1f}x",
                ),
                has_volume_confirm=True,
                stop_override=tic.trend + 0.5 * atr,
            )
        )

    # 4. AVWAP Pinch / Reclaim Breakout + Range Filter + Volume
    if (
        (av.pinched or (prev.close <= av.from_high and bar.close > av.from_high))
        and bar.close > max(av.from_high, av.from_low)
        and prev.close <= max(av.from_high, av.from_low)
        and rf.direction == 1
        and vol_ratio >= 1.2
    ):
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_avwap_pinch_breakout_long",
                direction="long",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Пробой AVWAP ({av.from_low:g}–{av.from_high:g}) вверх",
                    f"Range Filter UP, объём {vol_ratio:.1f}x",
                ),
                has_volume_confirm=True,
            )
        )
    elif (
        (av.pinched or (prev.close >= av.from_low and bar.close < av.from_low))
        and bar.close < min(av.from_high, av.from_low)
        and prev.close >= min(av.from_high, av.from_low)
        and rf.direction == -1
        and vol_ratio >= 1.2
    ):
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_avwap_pinch_breakout_short",
                direction="short",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Пробой AVWAP ({av.from_low:g}–{av.from_high:g}) вниз",
                    f"Range Filter DOWN, объём {vol_ratio:.1f}x",
                ),
                has_volume_confirm=True,
            )
        )

    # 5. LazyBear Squeeze Fire + TIC direction + Lorentzian agreement
    if sqz.squeeze_fired and tic.direction == 1 and sqz.momentum > 0.0 and sqz.momentum_rising and lor.score >= 0.0:
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_squeeze_fire_composite_long",
                direction="long",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="2–6 дн.",
                reasons=(
                    f"TTM Squeeze Fire вверх (TIC {tic.trend:g})",
                    f"Lorentzian {lor.bull_votes}/{lor.bear_votes}, объём {vol_ratio:.1f}x",
                ),
                has_volume_confirm=vol_ratio >= 1.2,
            )
        )
    elif sqz.squeeze_fired and tic.direction == -1 and sqz.momentum < 0.0 and not sqz.momentum_rising and lor.score <= 0.0:
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_squeeze_fire_composite_short",
                direction="short",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="2–6 дн.",
                reasons=(
                    f"TTM Squeeze Fire вниз (TIC {tic.trend:g})",
                    f"Lorentzian {lor.bear_votes}/{lor.bull_votes}, объём {vol_ratio:.1f}x",
                ),
                has_volume_confirm=vol_ratio >= 1.2,
            )
        )

    # 6. Williams VixFix Capitulation Panic Reclaim (LONG bounce after panic)
    if vf.panic_cooling and (wt.oversold or wt.cross_up) and bar.close > prev.close:
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_vixfix_panic_reclaim_long",
                direction="long",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="2–5 дн.",
                reasons=(
                    f"Разворот после паники VixFix ({vf.wvf:.1f}%)",
                    f"WaveTrend {wt.wt1:.0f}, выкуп выше пред. закрытия",
                ),
                has_volume_confirm=vol_ratio >= 1.2,
                stop_override=min(bar.low, prev.low) - 0.25 * atr,
            )
        )

    # 7. Lorentzian kNN Strong Consensus + TIC + Range Filter + Causal RQ Kernel
    if (
        lor.n_samples >= 20
        and lor.score >= 0.50
        and tic.direction == 1
        and rf.direction == 1
        and krn.slope > 0.0
        and krn.z_dev <= 1.8
    ):
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_lorentzian_channel_long",
                direction="long",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Lorentzian kNN {lor.bull_votes}/{lor.bear_votes} в канале TIC {tic.trend:g}",
                    f"Range Filter UP, RQ Kernel z={krn.z_dev:.1f}",
                ),
                has_volume_confirm=vol_ratio >= 1.15,
            )
        )
    elif (
        lor.n_samples >= 20
        and lor.score <= -0.50
        and tic.direction == -1
        and rf.direction == -1
        and krn.slope < 0.0
        and krn.z_dev >= -1.8
    ):
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_lorentzian_channel_short",
                direction="short",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Lorentzian kNN {lor.bear_votes}/{lor.bull_votes} в канале TIC {tic.trend:g}",
                    f"Range Filter DOWN, RQ Kernel z={krn.z_dev:.1f}",
                ),
                has_volume_confirm=vol_ratio >= 1.15,
            )
        )

    # 8. Volume Profile POC Reclaim / Rejection + TIC direction + Volume
    if (
        prev.close < vp.poc
        and bar.close > vp.poc
        and bar.close > bar.open
        and tic.direction == 1
        and vol_ratio >= 1.2
    ):
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_vp_poc_reclaim_long",
                direction="long",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Возврат выше Volume Profile POC {vp.poc:g}",
                    f"канал TIC {tic.trend:g} (лонг), объём {vol_ratio:.1f}x",
                ),
                has_volume_confirm=True,
                stop_override=vp.poc - 0.8 * atr,
            )
        )
    elif (
        prev.close > vp.poc
        and bar.close < vp.poc
        and bar.close < bar.open
        and tic.direction == -1
        and vol_ratio >= 1.2
    ):
        _add(
            _build_channel_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_vp_poc_rejection_short",
                direction="short",
                bar=bar,
                tic=tic,
                vp=vp,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Уход под Volume Profile POC {vp.poc:g}",
                    f"канал TIC {tic.trend:g} (шорт), объём {vol_ratio:.1f}x",
                ),
                has_volume_confirm=True,
                stop_override=vp.poc + 0.8 * atr,
            )
        )

    return out


def detect_quant_channel_candidates(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BarLike],
    *,
    flip_mult: float = 2.86,
    max_step_atr: float = -0.034,
    band_mult: float = 2.02,
    hold_bars: int = 0,
) -> list[SwingCandidate]:
    """Evaluate all composite TradingView/Quant SWING setups on the latest closed daily bar."""
    if len(bars) < 36:
        return []
    bundle = precompute_quant_bundle(
        bars,
        flip_mult=flip_mult,
        max_step_atr=max_step_atr,
        band_mult=band_mult,
        hold_bars=hold_bars,
    )
    return evaluate_quant_bundle_at(ticker, instrument_id, bars, bundle, len(bars) - 1)

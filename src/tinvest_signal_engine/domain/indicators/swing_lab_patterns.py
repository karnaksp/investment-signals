"""Registry for Swing Pattern Lab discovered multi-day detectors (pure stdlib only).

All detectors added here start in SHADOW automatically via Swing Pattern Lab audit;
they are never part of the static baseline allowlist.
"""

from __future__ import annotations

import bisect
from collections.abc import Callable, Sequence
from datetime import date
import math
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.indicators.swing_patterns import (
    DailyBar,
    build_swing_candidate,
    compute_daily_atr,
)

if TYPE_CHECKING:
    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

# (trade_date_iso, total_oi, retail_long_pct, juridical_net)
FortsPositioningPoint = tuple[str, int, float, int]
SwingLabDetectorFn = Callable[[str, str, Sequence[DailyBar]], "SwingCandidate | None"]
SwingLabBenchmarkDetectorFn = Callable[
    [str, str, Sequence[DailyBar], Sequence[DailyBar]],
    "SwingCandidate | None",
]
SwingLabPositioningDetectorFn = Callable[
    [str, str, Sequence[DailyBar], Sequence[FortsPositioningPoint]],
    "SwingCandidate | None",
]


def _true_range(cur: DailyBar, prev_close: float) -> float:
    return max(
        cur.high - cur.low,
        abs(cur.high - prev_close),
        abs(cur.low - prev_close),
    )


def _bar_close_pos(bar: DailyBar) -> float:
    rng = bar.high - bar.low
    if rng <= 0.0:
        return 0.5
    return (bar.close - bar.low) / rng


def _avg_prior_volume(bars: Sequence[DailyBar], window: int = 20) -> float:
    prior = bars[max(0, len(bars) - window - 1) : -1]
    vols = [b.volume for b in prior if b.volume > 0.0]
    return sum(vols) / len(vols) if vols else 0.0


def _weekday_bars(bars: Sequence[DailyBar]) -> list[DailyBar]:
    return [b for b in bars if b.ts.weekday() < 5]


def _local_pivots(bars: Sequence[DailyBar], *, kind: str) -> list[tuple[int, float]]:
    pivots: list[tuple[int, float]] = []
    for idx in range(2, len(bars) - 2):
        neighbors = (idx - 2, idx - 1, idx + 1, idx + 2)
        if kind == "high":
            val = bars[idx].high
            if all(val >= bars[j].high for j in neighbors) and any(
                val > bars[j].high for j in neighbors
            ):
                pivots.append((idx, val))
        else:
            val = bars[idx].low
            if all(val <= bars[j].low for j in neighbors) and any(
                val < bars[j].low for j in neighbors
            ):
                pivots.append((idx, val))
    return pivots


def _ols_line(points: Sequence[tuple[int, float]]) -> tuple[float, float] | None:
    n = len(points)
    if n < 2:
        return None
    mx = sum(p[0] for p in points) / n
    my = sum(p[1] for p in points) / n
    denom = sum((p[0] - mx) ** 2 for p in points)
    if denom <= 1e-9:
        return None
    slope = sum((p[0] - mx) * (p[1] - my) for p in points) / denom
    return slope, my - slope * mx


def _ols_series_stats(ys: Sequence[float]) -> tuple[float, float, float, float] | None:
    """Return (slope, intercept, r_squared, residual_std) for evenly spaced values ``ys``."""
    n = len(ys)
    if n < 3:
        return None
    mx = (n - 1) / 2.0
    my = sum(ys) / n
    denom = sum((i - mx) ** 2 for i in range(n))
    if denom <= 1e-12:
        return None
    slope = sum((i - mx) * (ys[i] - my) for i in range(n)) / denom
    intercept = my - slope * mx
    ss_res = sum((ys[i] - (intercept + slope * i)) ** 2 for i in range(n))
    ss_tot = sum((y - my) ** 2 for y in ys)
    r2 = (1.0 - ss_res / ss_tot) if ss_tot > 1e-12 else 0.0
    return slope, intercept, r2, math.sqrt(ss_res / n)


def detect_swing_tight_3bar_coil_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect 3-weekday tight-range coil breaking down with expansion thrust and volume.

    Filters out low-liquidity weekend MOEX sessions when measuring the coil and ATR so
    holiday micro-ranges do not distort volatility compression.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 26:
        return None
    coil = wb[-4:-1]
    last = wb[-1]
    prev = wb[-2]
    atr20 = compute_daily_atr(wb[:-1], period=20)
    atr14 = compute_daily_atr(wb, period=14)
    if atr20 <= 0.0 or atr14 <= 0.0:
        return None
    coil_high = max(b.high for b in coil)
    coil_low = min(b.low for b in coil)
    coil_width = coil_high - coil_low
    if coil_width > 1.55 * atr20:
        return None
    tr_last = _true_range(last, prev.close)
    if tr_last < 1.20 * atr14:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.25:
        return None
    if last.close < coil_low and _bar_close_pos(last) <= 0.35:
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_tight_3bar_coil_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Сжатие 3 рабочих дней ({coil_width / atr20:.2f} ATR20)",
                f"импульсный пробой вниз ({tr_last / atr14:.2f} ATR14) под {coil_low:g}",
                f"объём {vol_ratio:.1f}x к норме",
            ),
            has_volume_confirm=True,
        )
    return None


def detect_swing_sym_triangle_breakout_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect causal symmetrical triangle upside breakout using OLS-fitted weekday pivots."""
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 34:
        return None
    window = wb[-29:-1]
    last = wb[-1]
    prev = wb[-2]
    atr14 = compute_daily_atr(wb, period=14)
    if atr14 <= 0.0 or _bar_close_pos(last) < 0.60:
        return None
    highs = _local_pivots(window, kind="high")
    lows = _local_pivots(window, kind="low")
    if len(highs) < 2 or len(lows) < 2:
        return None
    hp = highs[-3:] if len(highs) >= 3 else highs[-2:]
    lp = lows[-3:] if len(lows) >= 3 else lows[-2:]
    if hp[-1][0] - hp[0][0] < 6 or lp[-1][0] - lp[0][0] < 6:
        return None
    oh = _ols_line(hp)
    ol = _ols_line(lp)
    if oh is None or ol is None:
        return None
    slope_h, int_h = oh
    slope_l, int_l = ol
    if not (slope_h < 0.0 and slope_l > 0.0):
        return None
    wn = len(window)
    x0 = max(hp[0][0], lp[0][0])
    x1 = wn - 1
    w0 = (slope_h * x0 + int_h) - (slope_l * x0 + int_l)
    w1 = (slope_h * x1 + int_h) - (slope_l * x1 + int_l)
    if w0 <= 0.0 or w1 <= 0.0 or w1 > 0.70 * w0:
        return None
    if _true_range(last, prev.close) < 1.05 * atr14:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.15:
        return None
    upper_prev = slope_h * x1 + int_h
    upper_last = slope_h * wn + int_h
    if prev.close <= upper_prev and last.close > upper_last:
        conv_pct = (1.0 - (w1 / w0)) * 100.0
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_sym_triangle_breakout_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Симм. треугольник (сужение {conv_pct:.0f}%)",
                f"пробой верхней границы {upper_last:g}",
                f"объём {vol_ratio:.1f}x к норме",
            ),
            has_volume_confirm=True,
        )
    return None


def detect_swing_nr7_context_break_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Toby Crabel NR7 downside break below the 20-day range midpoint with volume."""
    if len(bars) < 25:
        return None
    nr = bars[-2]
    last = bars[-1]
    nr_rng = nr.high - nr.low
    if nr_rng <= 0.0 or any(nr_rng > (b.high - b.low) for b in bars[-8:-2]):
        return None
    avg_vol = _avg_prior_volume(bars, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    mid20 = 0.5 * (max(b.high for b in bars[-21:-1]) + min(b.low for b in bars[-21:-1]))
    if last.close < nr.low and _bar_close_pos(last) <= 0.30 and last.close < mid20:
        atr14 = compute_daily_atr(bars, period=14)
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_nr7_context_break_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.5,
            holding_window_ru="3–6 дн.",
            reasons=(
                f"NR7 ({nr.low:g}–{nr.high:g}) с выходом вниз",
                f"закрытие под серединой 20д диапазона {mid20:g}",
                f"объём {vol_ratio:.1f}x к норме",
            ),
            has_volume_confirm=True,
        )
    return None


def detect_swing_id_nr4_expansion_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Toby Crabel ID/NR4 contraction under ATR(5)/ATR(20)<=0.90 breaking down."""
    if len(bars) < 25:
        return None
    mother = bars[-3]
    inside = bars[-2]
    last = bars[-1]
    if not (inside.high <= mother.high and inside.low >= mother.low):
        return None
    inside_rng = inside.high - inside.low
    if inside_rng <= 0.0 or any(inside_rng > (b.high - b.low) for b in bars[-5:-2]):
        return None
    atr5 = compute_daily_atr(bars[:-1], period=5)
    atr20 = compute_daily_atr(bars[:-1], period=20)
    if atr20 <= 0.0 or (atr5 / atr20) > 0.90:
        return None
    mid20 = 0.5 * (max(b.high for b in bars[-21:-1]) + min(b.low for b in bars[-21:-1]))
    if last.close < inside.low and _bar_close_pos(last) <= 0.35 and last.close < mid20:
        atr14 = compute_daily_atr(bars, period=14)
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_id_nr4_expansion_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.2,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.5,
            holding_window_ru="2–5 дн.",
            reasons=(
                f"ID/NR4 сжатие (ATR5/20={atr5 / atr20:.2f})",
                f"выход под минимум ID/NR4 {inside.low:g}",
                f"контекст ниже 20д середины {mid20:g}",
            ),
        )
    return None


def detect_swing_linreg_chan_rev_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect failed upper-rail (+2σ) poke inside a downward 30-weekday OLS regression channel."""
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 35:
        return None
    last = wb[-1]
    prev = wb[-2]
    atr14 = compute_daily_atr(wb, period=14)
    avg_vol = _avg_prior_volume(wb, window=20)
    if atr14 <= 0.0 or avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.0:
        return None
    ols = _ols_series_stats([b.close for b in wb[-31:-1]])
    if ols is None:
        return None
    slope, intercept, r2, sd = ols
    if not (slope < 0.0 and r2 >= 0.35 and sd > 0.0):
        return None
    mid_proj = intercept + slope * 30.0
    upper_spike = mid_proj + 2.0 * sd
    upper_reclaim = mid_proj + 1.5 * sd
    if (
        (prev.high > upper_spike or last.high > upper_spike)
        and last.close < upper_reclaim
        and _bar_close_pos(last) <= 0.35
    ):
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_linreg_chan_rev_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Нисходящий регрессионный канал 30д (R²={r2:.2f})",
                f"отбой от верхней границы +2σ ({upper_spike:g}) с закрытием ниже {upper_reclaim:g}",
                f"объём {vol_ratio:.1f}x к норме",
            ),
            has_volume_confirm=vol_ratio >= 1.2,
        )
    return None


def detect_swing_clenow_r2_pb_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect inverted Clenow log-regression downtrend (L=40, R²>=0.45) pullback breakdown."""
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 45:
        return None
    last = wb[-1]
    prev = wb[-2]
    atr14 = compute_daily_atr(wb, period=14)
    avg_vol = _avg_prior_volume(wb, window=20)
    if atr14 <= 0.0 or avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.15:
        return None
    ols = _ols_series_stats([math.log(max(1e-9, b.close)) for b in wb[-41:-1]])
    if ols is None:
        return None
    slope, _, r2, _ = ols
    if (
        slope < 0.0
        and r2 >= 0.45
        and prev.close > wb[-4].close
        and last.close < prev.low
        and _bar_close_pos(last) <= 0.40
    ):
        adj_slope_pct = slope * r2 * 252.0 * 100.0
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_clenow_r2_pb_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Clenow R²-канал 40д (R²={r2:.2f}, наклон {adj_slope_pct:.0f}% год.)",
                f"откат вверх исчерпан: закрытие под минимумом {prev.low:g}",
                f"объём {vol_ratio:.1f}x к норме",
            ),
            has_volume_confirm=True,
        )
    return None


def detect_swing_donchian_pb_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect 20-day Donchian breakdown followed by low-volume pullback retest and resumption.

    Uses raw bars intentionally so 24/7 crypto perpetuals (SPBDMFUT) keep weekend structure.
    """
    if len(bars) < 30:
        return None
    last = bars[-1]
    prev = bars[-2]
    atr14 = compute_daily_atr(bars, period=14)
    avg_vol = _avg_prior_volume(bars, window=20)
    if atr14 <= 0.0 or avg_vol <= 0.0:
        return None
    n = len(bars)
    for k in range(2, 7):
        jb = n - 1 - k
        if jb < 21:
            break
        don_low = min(b.low for b in bars[jb - 20 : jb])
        if bars[jb].close >= don_low:
            continue
        pb = bars[jb + 1 : n - 1]
        if (
            pb
            and max(b.high for b in pb) >= don_low - 0.35 * atr14
            and max(b.close for b in pb) <= don_low + 1.2 * atr14
        ):
            pb_vol = sum(b.volume for b in pb) / len(pb)
            if (
                pb_vol < avg_vol * 1.15
                and last.close < prev.low
                and last.close < don_low
                and _bar_close_pos(last) <= 0.40
            ):
                vol_ratio = last.volume / avg_vol
                return build_swing_candidate(
                    ticker=ticker,
                    instrument_id=instrument_id,
                    signal_type="swing_donchian_pb_short",
                    direction="short",
                    last_bar=last,
                    daily_atr=atr14,
                    stop_atr_mult=1.25,
                    tp1_atr_mult=1.2,
                    tp2_atr_mult=2.6,
                    holding_window_ru="3–7 дн.",
                    reasons=(
                        f"Пробой 20д Donchian ({don_low:g}) {k} дн. назад",
                        "ретест снизу на пониженном объёме",
                        f"возобновление снижения под {prev.low:g}",
                    ),
                    has_volume_confirm=vol_ratio >= 1.2,
                )
    return None


def detect_swing_rs_pb_cont_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    benchmark_bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect RS laggard vs benchmark (20w log RS <= -4%) resuming down after a 3-day bounce."""
    if not bars or not benchmark_bars or bars[-1].ts.weekday() >= 5:
        return None
    t_map = {b.ts.date(): b for b in bars if b.ts.weekday() < 5 and b.close > 0.0}
    b_map = {b.ts.date(): b for b in benchmark_bars if b.ts.weekday() < 5 and b.close > 0.0}
    days = sorted(set(t_map) & set(b_map))
    if len(days) < 25 or days[-1] != bars[-1].ts.date():
        return None
    at = [t_map[d] for d in days]
    ab = [b_map[d] for d in days]
    last = at[-1]
    prev = at[-2]
    atr14 = compute_daily_atr(at, period=14)
    avg_vol = _avg_prior_volume(at, window=20)
    if atr14 <= 0.0 or avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.10:
        return None
    d_rs20 = math.log(last.close / ab[-1].close) - math.log(at[-21].close / ab[-21].close)
    if (
        d_rs20 <= -0.04
        and prev.close > at[-5].close
        and last.close < prev.low
        and _bar_close_pos(last) <= 0.35
    ):
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_rs_pb_cont_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.3,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Отставание от IMOEX за 20д ({d_rs20 * 100:.1f}%)",
                f"откат завершён: пробой минимума {prev.low:g}",
                f"объём {vol_ratio:.1f}x к норме",
            ),
            has_volume_confirm=vol_ratio >= 1.2,
            global_parity_aligned=True,
        )
    return None


def detect_swing_pb_below_mid_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect weak bounce failing below the 20-bar range midpoint and breaking the prior low."""
    if len(bars) < 25:
        return None
    last = bars[-1]
    prev = bars[-2]
    atr14 = compute_daily_atr(bars, period=14)
    if atr14 <= 0.0:
        return None
    mid20 = 0.5 * (max(b.high for b in bars[-21:-1]) + min(b.low for b in bars[-21:-1]))
    if (
        last.close < mid20
        and last.close > bars[-6].close
        and last.close < prev.low
        and _bar_close_pos(last) <= 0.35
    ):
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_pb_below_mid_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Отскок 5д сохраняется ниже середины 20д диапазона ({mid20:g})",
                f"слом минимума пред. дня {prev.low:g} с закрытием в нижней трети",
            ),
        )
    return None


def _causal_positioning_context(
    history: Sequence[FortsPositioningPoint],
    bar_date_iso: str,
    *,
    window: int = 60,
    max_staleness_days: int = 10,
) -> tuple[float, float, float, float, float] | None:
    """Compute strictly causal ``t-1`` positioning metrics relative to ``bar_date_iso``.

    Returns ``(retail_long_pct, rl_z, rl_rank, djn_z, d_rl_5)`` or ``None`` when insufficient/stale.
    Skips ``delta_jur_net`` jumps caused by contract-mix shifts (``total_oi`` ratio outside 0.4..2.5).
    """
    if len(history) < window + 1:
        return None
    ordered = sorted(history, key=lambda r: r[0])
    dates = [r[0] for r in ordered]
    pi = bisect.bisect_left(dates, bar_date_iso) - 1
    if pi < window:
        return None
    cur_date, cur_oi, cur_rl, cur_jn = ordered[pi]
    if (date.fromisoformat(bar_date_iso) - date.fromisoformat(cur_date)).days > max_staleness_days:
        return None
    if cur_oi <= 0:
        return None

    djns: list[float] = []
    for idx in range(pi - window, pi + 1):
        if idx > 0:
            _, p_oi, _, p_jn = ordered[idx - 1]
            _, c_oi, _, c_jn = ordered[idx]
            if p_oi > 0 and 0.4 <= (c_oi / p_oi) <= 2.5:
                djns.append(float(c_jn - p_jn))
            else:
                djns.append(0.0)
        else:
            djns.append(0.0)
    prior_rl = [float(r[2]) for r in ordered[pi - window : pi]]
    prior_djn = djns[:-1]
    cur_djn = djns[-1]

    def _z(vals: Sequence[float], x: float) -> float:
        m = sum(vals) / len(vals)
        var = sum((v - m) ** 2 for v in vals) / len(vals)
        sd = math.sqrt(var)
        return ((x - m) / sd) if sd > 1e-9 else 0.0

    rl_z = _z(prior_rl, float(cur_rl))
    djn_z = _z(prior_djn, cur_djn)
    rl_rank = sum(1 for v in prior_rl if v <= float(cur_rl)) / len(prior_rl)
    d_rl_5 = float(cur_rl) - float(ordered[pi - 5][2])
    return float(cur_rl), rl_z, rl_rank, djn_z, d_rl_5


def detect_swing_oi_crowd_z_rev_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Detect weekday breakdown under extreme 60d retail long crowding (strictly causal t-1)."""
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 26:
        return None
    last = wb[-1]
    prev = wb[-2]
    if not (last.close < prev.low and _bar_close_pos(last) <= 0.35):
        return None
    ctx = _causal_positioning_context(positioning_history, last.ts.strftime("%Y-%m-%d"))
    if ctx is None:
        return None
    rl, rl_z, rl_rank, _, _ = ctx
    if rl_z >= 1.5 or rl_rank >= 0.90:
        atr14 = compute_daily_atr(wb, period=14)
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_oi_crowd_z_rev_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Экстремальный перекос физиков в лонг ({rl:.0f}%, Z₆₀ {rl_z:+.2f}, ранг {rl_rank * 100:.0f}%)",
                f"слом минимума пред. дня {prev.low:g} с закрытием в нижней трети",
            ),
            positioning_aligned=True,
        )
    return None


def detect_swing_oi_djur_surge_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Detect breakdown confirmed by sharp juridical net-short flow surge (Z60 <= -1.5, t-1)."""
    if len(bars) < 26 or not positioning_history:
        return None
    last = bars[-1]
    prev = bars[-2]
    if not (last.close < prev.low and _bar_close_pos(last) <= 0.35):
        return None
    ctx = _causal_positioning_context(positioning_history, last.ts.strftime("%Y-%m-%d"))
    if ctx is None:
        return None
    _, _, _, djn_z, _ = ctx
    if djn_z <= -1.5:
        atr14 = compute_daily_atr(bars, period=14)
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_oi_djur_surge_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Резкий приток шортов юрлиц MOEX (Z₆₀ Δюр {djn_z:+.2f})",
                f"пробой минимума пред. дня {prev.low:g} с закрытием в нижней трети",
            ),
            positioning_aligned=True,
        )
    return None


def detect_swing_oi_retail_trap_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Detect trapped retail longs (5d retail% +2pp into falling price) breaking down (t-1)."""
    if len(bars) < 26 or not positioning_history:
        return None
    last = bars[-1]
    prev = bars[-2]
    if not (
        last.close < bars[-6].close
        and last.close < prev.low
        and _bar_close_pos(last) <= 0.40
    ):
        return None
    ctx = _causal_positioning_context(positioning_history, last.ts.strftime("%Y-%m-%d"))
    if ctx is None:
        return None
    rl, _, _, _, d_rl_5 = ctx
    if d_rl_5 >= 2.0:
        atr14 = compute_daily_atr(bars, period=14)
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_oi_retail_trap_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Физики добирают лонг против снижения (Δ5д {d_rl_5:+.1f} п.п., всего {rl:.0f}%)",
                f"слом минимума пред. дня {prev.low:g}",
            ),
            positioning_aligned=True,
        )
    return None


SWING_LAB_SHADOW_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "swing_tight_3bar_coil_short",
        "swing_sym_triangle_breakout_long",
        "swing_nr7_context_break_short",
        "swing_id_nr4_expansion_short",
        "swing_linreg_chan_rev_short",
        "swing_clenow_r2_pb_short",
        "swing_donchian_pb_short",
        "swing_rs_pb_cont_short",
        "swing_pb_below_mid_short",
        "swing_oi_crowd_z_rev_short",
        "swing_oi_djur_surge_short",
        "swing_oi_retail_trap_short",
    }
)

SWING_LAB_DETECTORS: tuple[SwingLabDetectorFn, ...] = (
    detect_swing_tight_3bar_coil_short,
    detect_swing_sym_triangle_breakout_long,
    detect_swing_nr7_context_break_short,
    detect_swing_id_nr4_expansion_short,
    detect_swing_linreg_chan_rev_short,
    detect_swing_clenow_r2_pb_short,
    detect_swing_donchian_pb_short,
    detect_swing_pb_below_mid_short,
)

SWING_LAB_BENCHMARK_DETECTORS: tuple[SwingLabBenchmarkDetectorFn, ...] = (
    detect_swing_rs_pb_cont_short,
)

SWING_LAB_POSITIONING_DETECTORS: tuple[SwingLabPositioningDetectorFn, ...] = (
    detect_swing_oi_crowd_z_rev_short,
    detect_swing_oi_djur_surge_short,
    detect_swing_oi_retail_trap_short,
)


def detect_swing_lab_candidates(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    *,
    benchmark_bars: Sequence[DailyBar] = (),
    positioning_history: Sequence[FortsPositioningPoint] = (),
) -> list[SwingCandidate]:
    """Run all registered Swing Pattern Lab detectors on ``bars``."""
    out: list[SwingCandidate] = []
    for detector in SWING_LAB_DETECTORS:
        cand = detector(ticker, instrument_id, bars)
        if cand is not None:
            out.append(cand)
    if benchmark_bars:
        for bench_detector in SWING_LAB_BENCHMARK_DETECTORS:
            cand = bench_detector(ticker, instrument_id, bars, benchmark_bars)
            if cand is not None:
                out.append(cand)
    if positioning_history:
        for pos_detector in SWING_LAB_POSITIONING_DETECTORS:
            cand = pos_detector(ticker, instrument_id, bars, positioning_history)
            if cand is not None:
                out.append(cand)
    return out

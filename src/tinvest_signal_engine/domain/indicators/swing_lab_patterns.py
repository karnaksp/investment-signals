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
FortsPositioningPoint = (
    tuple[str, int, float, int]
    | tuple[str, int, float, int, int, int]
)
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

    Keeps raw 24/7 bars for crypto perpetuals (BTC/ETH/SOL/XRP/TRX) while filtering
    thin weekend bars on US equity perpetuals (OKX weekend/weekday median vol ~0.15x).
    """
    if not bars:
        return None
    if _is_us_equity_perp(ticker, instrument_id):
        if bars[-1].ts.weekday() >= 5:
            return None
        bars = _weekday_bars(bars)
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
    cur_pt = ordered[pi]
    cur_date, cur_oi, cur_rl = cur_pt[0], cur_pt[1], cur_pt[2]
    if (date.fromisoformat(bar_date_iso) - date.fromisoformat(cur_date)).days > max_staleness_days:
        return None
    if cur_oi <= 0:
        return None

    djns: list[float] = []
    for idx in range(pi - window, pi + 1):
        if idx > 0:
            p_pt, c_pt = ordered[idx - 1], ordered[idx]
            p_oi, p_jn = p_pt[1], p_pt[3]
            c_oi, c_jn = c_pt[1], c_pt[3]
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


def _causal_jur_net_zscore(
    history: Sequence[FortsPositioningPoint],
    bar_date_iso: str,
    *,
    window: int = 60,
    max_staleness_days: int = 10,
) -> float | None:
    """Compute strictly causal ``t-1`` 60d Z-score of MOEX juridical net positioning.

    Skips contract-mix jumps where ``total_oi / prev_total_oi`` falls outside ``0.4..2.5``
    and requires at least ``max(20, int(window * 0.65))`` positive-OI observations.
    """
    if len(history) < window + 1:
        return None
    ordered = sorted(history, key=lambda r: r[0])
    dates = [r[0] for r in ordered]
    pi = bisect.bisect_left(dates, bar_date_iso) - 1
    if pi < window:
        return None
    cur_pt = ordered[pi]
    cur_date, cur_oi, cur_jn = cur_pt[0], cur_pt[1], cur_pt[3]
    prev_oi = ordered[pi - 1][1]
    if (date.fromisoformat(bar_date_iso) - date.fromisoformat(cur_date)).days > max_staleness_days:
        return None
    if cur_oi <= 0 or prev_oi <= 0:
        return None
    oi_ratio = cur_oi / prev_oi
    if oi_ratio < 0.4 or oi_ratio > 2.5:
        return None
    win_vals = [float(r[3]) for r in ordered[pi - window + 1 : pi + 1] if r[1] > 0]
    if len(win_vals) < max(20, int(window * 0.65)):
        return None
    mean_v = sum(win_vals) / len(win_vals)
    sd_v = math.sqrt(sum((v - mean_v) ** 2 for v in win_vals) / len(win_vals))
    if sd_v <= 1e-9:
        return None
    return (float(cur_jn) - mean_v) / sd_v


def detect_swing_oi_jnz_coiled2_s50_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Long an inside-bar mother-high breakout above SMA(50) backed by causal t-1 FUTOI jur-net Z60 >= +1.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero hi(N) Donchian breakout, zero oscillators. Cross-check on ``TQBR`` was
    dragged by structural bear drift (-0.33%, though OOS +0.50% and beat no_futoi -0.65%).

    Iter 57 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=35(o14), tr=+1.60%, oW=78.6%, oo=+0.73%, oP=2.43, all=+1.25%, aW=80.0%, aP=3.45,
      H=(+1.43,+1.09), tCl=+2.60, sh=0.14, T+=13/16, SR=1.55, DD=-4.4%, LOO=[+0.98,+1.47]%,
      n2d=+0.95%, n2m=+0.99%, NO_ENR=+0.84%, NO_MET=+1.44%, NO_NOVDEC [PA]=+1.36%,
      3/3 FULL YEARS >0 (unseen 2024:6/+0.54%, 2025:11/+1.92%, 2026:18/+1.09%), CH 2026-07..12: 3/3 (+1.37%).
    - Plateau: 19/24 [PA] (w=45..90, z=0.8..1.2, cp=0.40..0.70, vr=0.5/0.8, s_w=30..70, rk>=0.90, cd=3/5/7).
    - Horizons: h=3/5/7 [PA] (+1.08/+1.25/+1.24%), h=10 +1.06%.
    - 6/6 controls crushed (no_futoi +0.00%, zero_futoi -0.22%, inv_futoi -0.62%, no_ib -0.01%,
      no_s50 +0.64% [unseen 2024 -0.65%], inv_S -2.10% tCl=-4.54).
    - vs ALL 14 SPBFUT LONGs: ov=54.3% (spear40=34.3%, uq=16/+1.14%), add_dSR=+0.057,
      50/50 SR +0.294 (1.279->1.573), DD +16.7pp (-35.3%->-18.6%).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    inside = wb[-2]
    mother = wb[-3]
    if not (inside.high <= mother.high and inside.low >= mother.low):
        return None
    if last.close <= mother.high:
        return None
    cp = _bar_close_pos(last)
    if cp < 0.58:
        return None
    sma50 = sum(b.close for b in wb[-50:]) / 50.0
    if last.close <= sma50:
        return None
    jn_z = _causal_jur_net_zscore(positioning_history, last.ts.strftime("%Y-%m-%d"), window=60)
    if jn_z is None or jn_z < 1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jnz_coiled2_s50_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Накопление юрлиц MOEX FUTOI (Z₆₀ net={jn_z:+.2f} ≥ +1.00, t-1) выше SMA(50) {sma50:g}",
            f"выход из внутреннего бара над макс. материнской свечи {mother.high:g} (cp={cp:.2f})",
        ),
        positioning_aligned=True,
    )


def _causal_retail_long_zscore(
    history: Sequence[FortsPositioningPoint],
    bar_date_iso: str,
    *,
    window: int = 60,
    max_staleness_days: int = 10,
) -> float | None:
    """Compute strictly causal ``t-1`` 60d Z-score of MOEX retail long percentage.

    Skips contract-mix jumps where ``total_oi / prev_total_oi`` falls outside ``0.4..2.5``
    and requires at least ``max(20, int(window * 0.65))`` positive-OI observations.
    """
    if len(history) < window + 1:
        return None
    ordered = sorted(history, key=lambda r: r[0])
    dates = [r[0] for r in ordered]
    pi = bisect.bisect_left(dates, bar_date_iso) - 1
    if pi < window:
        return None
    cur_pt = ordered[pi]
    cur_date, cur_oi, cur_rl = cur_pt[0], cur_pt[1], cur_pt[2]
    prev_oi = ordered[pi - 1][1]
    if (date.fromisoformat(bar_date_iso) - date.fromisoformat(cur_date)).days > max_staleness_days:
        return None
    if cur_oi <= 0 or prev_oi <= 0:
        return None
    oi_ratio = cur_oi / prev_oi
    if oi_ratio < 0.4 or oi_ratio > 2.5:
        return None
    win_vals = [float(r[2]) for r in ordered[pi - window + 1 : pi + 1] if r[1] > 0]
    if len(win_vals) < max(20, int(window * 0.65)):
        return None
    mean_v = sum(win_vals) / len(win_vals)
    sd_v = math.sqrt(sum((v - mean_v) ** 2 for v in win_vals) / len(win_vals))
    if sd_v <= 1e-9:
        return None
    return (float(cur_rl) - mean_v) / sd_v


def detect_swing_oi_rlz10_bwick10_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red lower-wick 10d-low sweep backed by causal t-1 FUTOI retail-long Z60 >= +1.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators. Cross-check on ``TQBR`` was also ``[PA]``
    (n=31, +0.46%, oP=1.59 vs inv -0.41%), kept ``_SPBFUT``-only for FORTS positioning purity.

    Iter 58 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=51(o21), tr=+1.07%, oW=71.4%, oo=+1.28%, oP=3.20, all=+1.16%, aW=66.7%, aP=2.33,
      H=(+1.14,+1.17), tCl=+2.78, sh=0.14, T+=11/14, SR=1.66, DD=-7.3%, LOO=[+1.01,+1.41]%,
      n2d=+0.85%, n2m=+0.97%, NO_NOVDEC [PA] (45/+1.14%, oP=2.00), NO_ENR=+0.85%, NO_MET=+1.12%,
      NO_FX=+1.04%, NO_EQ=+2.34%, seam=0, 3/3 FULL YEARS >0 (2024:+0.71%, 2025:+1.21%, 2026:+1.32%).
    - Plateau: 23/24 (95.8%) [PA] (z=0.6..1.4, w=30..90, lb=5..20, lw=0.40..0.55, vr=0.5/0.8, rk>=0.80..0.90, cd=3/7).
    - Horizons: 4/4 [PA] (h=3:+0.86%, h=5:+1.16%, h=7:+1.43%, h=10:+1.64%).
    - Controls crushed: zero_rlz -0.31%, inv_rlz oo=+0.15% [--], no_bw -0.11%, inv_L -1.45% tCl=-3.41,
      pure bwick10 fails YFF (-0.05%) and TQBR (+0.09%).
    - vs ALL_SP_S(69): ov=23.5%, ovBW20=23.5%, ovOI=0.0%, uq=39/+1.22%, add_dSR=+0.162, dDD=+6.8pp,
      50/50 dSR=+0.503 / DD=+85.9pp; vs OI_S(3): 50/50 dSR=+0.574 / DD=+72.6pp.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    base_lo = min(b.low for b in wb[-11:-1])
    if last.low >= base_lo or last.close <= base_lo:
        return None
    if last.close >= last.open:
        return None
    lower_wick = (min(last.open, last.close) - last.low) / rng
    if lower_wick < 0.45:
        return None
    rl_z = _causal_retail_long_zscore(positioning_history, last.ts.strftime("%Y-%m-%d"), window=60)
    if rl_z is None or rl_z < 1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_rlz10_bwick10_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перегрев лонгов физиков MOEX FUTOI (Z₆₀={rl_z:+.2f} ≥ +1.00, t-1, будни SPBFUT)",
            f"прокол 10д мин. ({base_lo:g}) с нижней тенью {lower_wick:.0%} ≥ 45% и красным закрытием (шорт)",
        ),
        positioning_aligned=True,
    )


def _causal_jur_long_share_zscore(
    history: Sequence[FortsPositioningPoint],
    bar_date_iso: str,
    *,
    window: int = 60,
    max_staleness_days: int = 10,
) -> float | None:
    """Compute strictly causal ``t-1`` 60d Z-score of MOEX juridical long share ``jl / (jl + js)``.

    Requires 6-tuple points ``(trade_date, total_oi, retail_long_pct, jur_net, jur_long, jur_short)``.
    Skips contract-mix jumps where ``total_oi / prev_total_oi`` falls outside ``0.4..2.5``.
    """
    if len(history) < window + 1:
        return None
    ordered = sorted(history, key=lambda r: r[0])
    dates = [r[0] for r in ordered]
    pi = bisect.bisect_left(dates, bar_date_iso) - 1
    if pi < window:
        return None
    cur_pt = ordered[pi]
    prev_pt = ordered[pi - 1]
    if len(cur_pt) < 6:
        return None
    cur_date, cur_oi, cur_jl, cur_js = cur_pt[0], cur_pt[1], cur_pt[4], cur_pt[5]
    prev_oi = prev_pt[1]
    if (date.fromisoformat(bar_date_iso) - date.fromisoformat(cur_date)).days > max_staleness_days:
        return None
    if cur_oi <= 0 or prev_oi <= 0 or (cur_jl + cur_js) <= 0:
        return None
    oi_ratio = cur_oi / prev_oi
    if oi_ratio < 0.4 or oi_ratio > 2.5:
        return None
    win_vals = [
        float(r[4]) / float(r[4] + r[5])
        for r in ordered[pi - window + 1 : pi + 1]
        if len(r) >= 6 and r[1] > 0 and (r[4] + r[5]) > 0
    ]
    if len(win_vals) < max(20, int(window * 0.65)):
        return None
    cur_share = float(cur_jl) / float(cur_jl + cur_js)
    mean_v = sum(win_vals) / len(win_vals)
    sd_v = math.sqrt(sum((v - mean_v) ** 2 for v in win_vals) / len(win_vals))
    if sd_v <= 1e-9:
        return None
    return (cur_share - mean_v) / sd_v


def detect_swing_oi_jlsz_m10_bwick10_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red lower-wick 10d-low sweep backed by causal t-1 FUTOI jur-long-share Z60 <= -1.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators. Cross-check on ``TQBR`` was also ``[PA]``
    (n=28, +0.86%, oP=7.38, T+=10/13), kept ``_SPBFUT``-only for FORTS positioning purity.

    Iter 59 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=57(o23), tr=+1.42%, oW=82.6%, oo=+1.94%, oP=8.25, all=+1.63%, aW=75.4%, aP=3.62,
      H=(+1.64,+1.62), tCl=+3.95, sh=0.16, T+=15/16, SR=2.36, DD=-8.0%, LOO=[+1.444,+1.759]%,
      n2d=+1.371%, n2m=+1.414%, NO_ND/ENR/MET/FX/EQ all [PA] (NO_EQ +2.38%/oP=21.85), seam=0,
      3/3 FULL YEARS >0 (2024:15/+1.31%, 2025:24/+1.57%, 2026:18/+1.98%).
    - Plateau: 24/24 (100.0%) [PA]; Horizons: 4/4 [PA] monotonic (+1.31->+1.63->+1.86->+2.09%, h=10 T+=16/16).
    - Beats live oi_rlz10_bwick10_short: EXCL_rlz>=1.0 [PA] 20/+1.53% (oW=87.5%, oP=12.19, tCl=+3.05, DD=-4.5%);
      jls_only n=19/+1.69% vs rlz_only n=13/-0.13%.
    - vs OI_S(4): addSR=+0.148, addDD=+13.1pp | 50/50 dSR=+0.686, DD=+68.5pp; ovSP_S=31.6% (uq=39/+1.62%).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    base_lo = min(b.low for b in wb[-11:-1])
    if last.low >= base_lo or last.close <= base_lo:
        return None
    if last.close >= last.open:
        return None
    lower_wick = (min(last.open, last.close) - last.low) / rng
    if lower_wick < 0.45:
        return None
    jls_z = _causal_jur_long_share_zscore(positioning_history, last.ts.strftime("%Y-%m-%d"), window=60)
    if jls_z is None or jls_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jlsz_m10_bwick10_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Снижение доли лонгов юрлиц MOEX FUTOI (Z₆₀={jls_z:+.2f} ≤ −1.00, t-1, будни SPBFUT)",
            f"прокол 10д мин. ({base_lo:g}) с нижней тенью {lower_wick:.0%} ≥ 45% и красным закрытием (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_jlsz_m10_nr7dn_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red NR7 breakdown below prev.low backed by causal t-1 FUTOI jur-long-share Z60 <= -1.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators, zero ``bwick10``. Uses existing 6-tuple
    ``load_daily_history_with_jur_sides()`` history. Cross-check on ``TQBR`` failed
    (n=39, all=-0.33%, oP=1.23), so kept ``_SPBFUT``-only.

    Iter 60 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=41(o17), tr=+1.51%, oW=52.9%, oo=+0.72%, oP=1.52, all=+1.19%, aW=56.1%, aP=2.16,
      H=(+1.64,+0.76), tCl=+2.12, sh=0.17, T+=8/14, m=25, SR=1.22, DD=-10.2%,
      LOO=[+0.50,+1.35]%, n2d=+0.83%, n2m=+0.91%, NO_NOVDEC [PA] (37/+1.10%, oP=1.83),
      NO_ENR/FX/EQ [PA], NO_MET (all=+1.40%, oP=1.28), 3/3 FULL YEARS >0 (2024:+2.14%, 2025:+0.85%, 2026:+0.90%).
    - Plateau: 11/18 [PA] (w=45..90, z=-1.0..-1.4, nr=7/8/10, s50=True, cd=3); Horizons: 3/4 [PA] (h=5/7/10).
    - Controls crushed: jlsz > -1.0 [--] (127/+0.26%, 2025:-0.44%), inv_futoi [--] (36/+0.31%, H1=-0.92%),
      no_nr7 [--] (1307/+0.00%, tCl=-0.13), INV_LONG [--] (41/-1.62%, tCl=-3.16, DD=-66.0%).
    - Orthogonality: 0.0% overlap vs oi_rlz10_bwick10_short, oi_jlsz_m10_bwick10_short, oi_djur_surge_short;
      ov_OI=34.1%, 50/50 vs ALL_SP_S(64): SR -0.283->+0.102 (+0.384), DD -132.1%->-52.6% (+79.5pp).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if rng > min(b.high - b.low for b in wb[-7:]) + 1e-12:
        return None
    if last.close >= last.open or last.close >= prev.low:
        return None
    jls_z = _causal_jur_long_share_zscore(positioning_history, last.ts.strftime("%Y-%m-%d"), window=60)
    if jls_z is None or jls_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jlsz_m10_nr7dn_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Снижение доли лонгов юрлиц MOEX FUTOI (Z₆₀={jls_z:+.2f} ≤ −1.00, t-1, будни SPBFUT)",
            f"NR7 красное закрытие ниже пред. мин. ({prev.low:g}) — сжатие → пробой вниз (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_jnz_m10_ib_red_s50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red inside bar below SMA(50) backed by causal t-1 FUTOI jur-net Z60 <= -1.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero oscillators, zero ``bwick10``, zero ``NR7``; 4-tuple ClickHouse compatible.

    Iter 61 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=140(o56), tr=+0.32%, oW=64.3%, oo=+1.09%, oP=2.21, all=+0.63%, aW=57.1%, aP=1.64,
      H=(+0.64,+0.62), tCl=+1.72, sh=0.15, T+=13/16, m=31, SR=0.99, DD=-35.3%,
      LOO=[+0.53,+0.81]%, n2d=+0.53%, n2m=+0.37%, seam=1, NO_NOVDEC [PA] (116/+0.65%, oP=2.11),
      4/4 [PA] leave-one-sector-out (ENR/MET/FX/EQ), 3/3 FULL YEARS >0 (2024:+0.46%, 2025:+0.15%, 2026:+1.22%).
    - Plateau: 36/36 (100.0%) [PA] (w=45..90, z=-0.8..-1.2, sw=40..60); Horizons: 4/4 [PA] (h=3/5/7/10).
    - Controls crushed: NOT_OI [--] (271/-0.16%, oo=-0.05%), INV_DIR [--] (-1.03%),
      s50_up [--] (62/-0.10%), green_ib_s50 [--] (129/-0.20%), no_ib_s50_red [--] (646/+0.19%),
      TQBR [--] (160/+0.07%).
    - Orthogonality: ovOI=0.0%, ovALL=20.7%, uq=111/140 (+0.92%);
      50/50 ALL_SP_S SR -0.114->+0.291 (+0.405), DD -122.3%->-62.6% (+59.6pp);
      50/50 OI_S SR 0.412->0.757 (+0.346), DD -102.8%->-57.4% (+45.4pp).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high > prev.high or last.low < prev.low:
        return None
    if last.close >= last.open:
        return None
    sma50 = _sma([b.close for b in wb[-50:]])
    if last.close >= sma50:
        return None
    jn_z = _causal_jur_net_zscore(positioning_history, last.ts.strftime("%Y-%m-%d"), window=60)
    if jn_z is None or jn_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jnz_m10_ib_red_s50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Нетто-позиция юрлиц MOEX FUTOI (Z₆₀={jn_z:+.2f} ≤ −1.00, t-1, будни SPBFUT)",
            f"Красный внутренний бар ниже SMA(50) ({sma50:g}) — пауза под давлением юрлиц (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_jnz_m10_dc_pure_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a textbook Dark Cloud Cover backed by causal t-1 FUTOI jur-net Z60 <= -1.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible. Excludes bearish
    engulfing (requires ``prev.open < last.close < (prev.open + prev.close) / 2``).

    Iter 61 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=93(o38), tr=+0.35%, oW=63.2%, oo=+1.42%, oP=2.79, all=+0.78%, aW=55.9%, aP=1.85,
      H=(+0.44,+1.12), tCl=+2.33, T+=10/15, seam=0.
    - Plateau: 31/36 (86.1%) [PA] (w=45..90, z=-0.8..-1.2, mf=0.4..0.6); Horizons: 4/4 [PA] (h=3/5/7/10).
    - Sectors: 3/4 [PA] (NO_ENR/MET/FX; NO_EQ [--] +0.68%).
    - Controls crushed: NOT_OI [--] (221/-0.36%, oo=-0.11%, tCl=-0.84), INV_L [--] (-1.06%, tCl=-3.25),
      TQBR [--] (105/-0.08%), be_only [--] (+0.37%), no_open_gap [--] (+0.32%, oo=+0.04%).
    - Orthogonality: ovOI=1.1%, ovIB=19.4%, ovALL=15.1%, uq=79/93 (+0.81%);
      50/50 ALL_SP_S SR -0.114->+0.381 (+0.496), DD -122.3%->-48.2% (+74.0pp);
      50/50 OI_S SR 0.412->0.845 (+0.434), DD -102.8%->-41.9% (+60.9pp).
    - Caveats: 2025:31/-0.03%; NO_NOVDEC [--] (72/+0.58%, H1=-0.14%).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    if prev.close <= prev.open or last.close >= last.open:
        return None
    if last.open < prev.close:
        return None
    midpoint = (prev.open + prev.close) * 0.5
    if not (prev.open < last.close < midpoint):
        return None
    jn_z = _causal_jur_net_zscore(positioning_history, last.ts.strftime("%Y-%m-%d"), window=60)
    if jn_z is None or jn_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jnz_m10_dc_pure_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Нетто-позиция юрлиц MOEX FUTOI (Z₆₀={jn_z:+.2f} ≤ −1.00, t-1, будни SPBFUT)",
            f"Чистая «Завеса из тёмных облаков»: открытие ≥ {prev.close:g}, закрытие ниже середины ({midpoint:g}) (шорт)",
        ),
        positioning_aligned=True,
    )


# Pure-stdlib L2-regularized Logistic Regression (L2=150) trained strictly on TQBR
# weekday bars prior to 2026-03-19 (8 non-EMA features: high-volume exhaustion bounce
# inside a 20-30d downtrend). Zero-shot transferred unchanged to 24/7 SPBDMFUT crypto perps.
_LR8_BIAS = -0.099414
_LR8_PARAMS: tuple[tuple[str, float, float, float], ...] = (
    ("rsi14_norm", -0.024104, 0.330675, 0.111725),
    ("vol_log_ratio", -0.189046, 0.680017, 0.127266),
    ("ret20_z", 0.013623, 0.605753, -0.121911),
    ("close_pos", 0.467337, 0.282022, 0.063977),
    ("ret1_z", 0.002469, 0.636625, -0.104096),
    ("up_frac5", 0.462311, 0.219981, 0.037373),
    ("gap_z", 0.034890, 0.234117, 0.055375),
    ("ols_signed_r2_30", -0.016051, 0.523749, -0.040018),
)
_LR8_PROB_THRESHOLD = 0.55
_CRYPTO_PERP_PREFIXES = ("BTC", "ETH", "SOL", "XRP", "TRX")


def _is_crypto_perp(ticker: str, instrument_id: str) -> bool:
    """Return True only for true 24/7 crypto perpetuals/futures (BTC/ETH/SOL/XRP/TRX)."""
    _ = instrument_id
    return ticker.upper().startswith(_CRYPTO_PERP_PREFIXES)


def _is_us_equity_perp(ticker: str, instrument_id: str) -> bool:
    """Return True for OKX/SPBDMFUT equity perpetuals whose weekend volume is thin (~0.15x)."""
    tu = ticker.upper()
    iu = instrument_id.upper()
    return (iu.endswith("_SPBDMFUT") or "PERP" in tu) and not tu.startswith(
        _CRYPTO_PERP_PREFIXES
    )


def _compute_rsi_simple(closes: Sequence[float], period: int = 14) -> float:
    if len(closes) < period + 1 or period <= 0:
        return 50.0
    gains = 0.0
    losses = 0.0
    for idx in range(len(closes) - period, len(closes)):
        diff = closes[idx] - closes[idx - 1]
        if diff > 0.0:
            gains += diff
        elif diff < 0.0:
            losses += -diff
    if losses == 0.0:
        return 100.0 if gains > 0.0 else 50.0
    return 100.0 - (100.0 / (1.0 + gains / losses))


def detect_swing_ml_exhaustion_lr_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect high-volume exhaustion bounce short via frozen 8-feature non-EMA L2 LogReg.

    Uses weekday bars on MOEX equities/futures to exclude low-liquidity weekend sessions,
    and raw 24/7 bars on crypto perpetuals (``SPBDMFUT``).
    """
    if not bars:
        return None
    is_crypto = _is_crypto_perp(ticker, instrument_id)
    if not is_crypto and bars[-1].ts.weekday() >= 5:
        return None
    fb = bars if is_crypto else _weekday_bars(bars)
    if len(fb) < 36:
        return None
    last = fb[-1]
    prev = fb[-2]
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0 or last.close <= 0.0 or prev.close <= 0.0 or fb[-21].close <= 0.0:
        return None
    avg_vol = _avg_prior_volume(fb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    closes = [b.close for b in fb[-31:]]
    ols = _ols_series_stats(closes[:-1])
    if ols is None:
        return None
    atr_pct = atr14 / last.close
    features = (
        (_compute_rsi_simple(closes[-16:], 14) - 50.0) / 50.0,
        math.log(max(0.05, vol_ratio)) if last.volume > 0.0 else -3.0,
        (last.close / fb[-21].close - 1.0) / (math.sqrt(20.0) * atr_pct),
        _bar_close_pos(last),
        (last.close / prev.close - 1.0) / atr_pct,
        sum(1 for j in range(-5, 0) if fb[j].close > fb[j - 1].close) / 5.0,
        (last.open - prev.close) / atr14,
        math.copysign(ols[2], ols[0]),
    )
    logit = _LR8_BIAS
    for val, (_, mean, std, weight) in zip(features, _LR8_PARAMS, strict=True):
        z = max(-3.0, min(3.0, (val - mean) / std))
        logit += weight * z
    prob = 1.0 / (1.0 + math.exp(-max(-20.0, min(20.0, logit))))
    if prob < _LR8_PROB_THRESHOLD:
        return None
    ret20_pct = (last.close / fb[-21].close - 1.0) * 100.0
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ml_exhaustion_lr_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–7 дн.",
        reasons=(
            f"ML L2-логит (8 не-EMA фич): p={prob * 100:.1f}% (≥{_LR8_PROB_THRESHOLD * 100:.0f}%)",
            f"отскок/перегрев на объёме {vol_ratio:.1f}x в тренде 20д ({ret20_pct:+.1f}%)",
            f"OLS R²={ols[2]:.2f}, RSI14={_compute_rsi_simple(closes[-16:], 14):.0f}",
        ),
        has_volume_confirm=vol_ratio >= 1.2,
    )


def detect_swing_ml_confluence5_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect zero-fit 4-of-5 non-EMA bearish structural confluence on raw daily bars."""
    if len(bars) < 36:
        return None
    last = bars[-1]
    prev = bars[-2]
    atr14 = compute_daily_atr(bars[-21:], period=14)
    atr5 = compute_daily_atr(bars[-11:-1], period=5)
    atr20 = compute_daily_atr(bars[-26:-1], period=20)
    if atr14 <= 0.0 or atr20 <= 0.0 or last.close <= 0.0 or bars[-6].close <= 0.0:
        return None
    avg_vol = _avg_prior_volume(bars, window=20)
    if avg_vol <= 0.0:
        return None
    prior20 = bars[-21:-1]
    hi20 = max(b.high for b in prior20)
    lo20 = min(b.low for b in prior20)
    if hi20 <= lo20:
        return None
    rpos20 = (last.close - lo20) / (hi20 - lo20)
    ols = _ols_series_stats([b.close for b in bars[-31:-1]])
    ols_sr2 = math.copysign(ols[2], ols[0]) if ols is not None else 0.0
    vol_ratio = last.volume / avg_vol
    atr_ratio = atr5 / atr20
    hits: list[str] = []
    if _bar_close_pos(last) <= 0.35 and last.close < prev.low:
        hits.append(f"слом минимума {prev.low:g}")
    if rpos20 < 0.50:
        hits.append(f"ниже середины 20д ({rpos20 * 100:.0f}%)")
    if atr_ratio <= 0.90 or vol_ratio >= 1.15:
        hits.append(f"сжатие ATR5/20={atr_ratio:.2f}/объём {vol_ratio:.1f}x")
    if ols_sr2 <= -0.25:
        hits.append(f"OLS-тренд вниз (R²={abs(ols_sr2):.2f})")
    if last.close > bars[-6].close:
        hits.append("5д отскок вверх")
    if len(hits) < 4:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ml_confluence5_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–7 дн.",
        reasons=(
            f"ML-скоринг без подгонки: {len(hits)}/5 не-EMA факторов",
            "; ".join(hits[:4]),
        ),
        has_volume_confirm=vol_ratio >= 1.15,
    )


def _avg_prior_spread(bars: Sequence[DailyBar], window: int = 20) -> float:
    prior = bars[max(0, len(bars) - window - 1) : -1]
    spreads = [b.high - b.low for b in prior if b.high >= b.low]
    return sum(spreads) / len(spreads) if spreads else 0.0


def _sma(vals: Sequence[float]) -> float:
    return sum(vals) / len(vals) if vals else 0.0


def _pop_std(vals: Sequence[float]) -> float:
    if len(vals) < 2:
        return 0.0
    mean = _sma(vals)
    return math.sqrt(sum((v - mean) ** 2 for v in vals) / len(vals))


def _wilder_rsi(closes: Sequence[float], period: int) -> float:
    if len(closes) < period + 2 or period <= 0:
        return 50.0
    diffs = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gain = sum(max(0.0, d) for d in diffs[:period]) / period
    loss = sum(max(0.0, -d) for d in diffs[:period]) / period
    for diff in diffs[period:]:
        gain = (gain * (period - 1) + max(0.0, diff)) / period
        loss = (loss * (period - 1) + max(0.0, -diff)) / period
    if loss <= 1e-12:
        return 100.0 if gain > 0.0 else 50.0
    return 100.0 - (100.0 / (1.0 + gain / loss))


def detect_swing_vsa_effort_no_res_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect VSA effort-vs-result supply absorption after a 5-bar bounce.

    High volume (>= 1.5x) compressed into a narrow spread (<= 0.85x avg spread)
    closing in the lower 40% signals hidden institutional supply absorbing demand.
    Uses weekday bars on MOEX equities/futures and raw 24/7 bars on crypto perps.
    """
    if not bars:
        return None
    is_crypto = _is_crypto_perp(ticker, instrument_id)
    if not is_crypto and bars[-1].ts.weekday() >= 5:
        return None
    fb = bars if is_crypto else _weekday_bars(bars)
    if len(fb) < 26:
        return None
    last = fb[-1]
    atr14 = compute_daily_atr(fb[-21:], period=14)
    avg_vol = _avg_prior_volume(fb, window=20)
    avg_spread = _avg_prior_spread(fb, window=20)
    if atr14 <= 0.0 or avg_vol <= 0.0 or avg_spread <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    spread = last.high - last.low
    spread_ratio = spread / avg_spread
    if (
        last.close > fb[-6].close
        and vol_ratio >= 1.50
        and spread_ratio <= 0.85
        and _bar_close_pos(last) <= 0.40
    ):
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_vsa_effort_no_res_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"VSA усилие без результата: объём {vol_ratio:.1f}x при узком спреде {spread_ratio:.2f}x",
                "закрытие в нижних 40% диапазона после 5д отскока (поглощение спроса)",
            ),
            has_volume_confirm=True,
        )
    return None


def detect_swing_connors_rsi3_ob_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Connors-style Wilder RSI(3) >= 85 spike inside a 40-bar downward OLS trend.

    Uses raw 24/7 bars for crypto perps and MOEX futures/equities (preserving prior audit
    behavior), while filtering thin weekend bars on US equity perpetuals (SPBDMFUT).
    """
    if not bars:
        return None
    if _is_us_equity_perp(ticker, instrument_id):
        if bars[-1].ts.weekday() >= 5:
            return None
        bars = _weekday_bars(bars)
    if len(bars) < 46:
        return None
    last = bars[-1]
    atr14 = compute_daily_atr(bars[-21:], period=14)
    if atr14 <= 0.0:
        return None
    ols = _ols_series_stats([b.close for b in bars[-41:-1]])
    if ols is None or ols[0] >= 0.0:
        return None
    rsi3 = _wilder_rsi([b.close for b in bars[-25:]], period=3)
    if rsi3 < 85.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_connors_rsi3_ob_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–7 дн.",
        reasons=(
            f"Перекупленный отскок Connors RSI(3)={rsi3:.1f} (≥85)",
            f"нисходящий OLS-тренд 40д (R²={ols[2]:.2f})",
        ),
    )


def detect_swing_bb_kc_squeeze_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA Bollinger(20, 2σ) vs SMA-Keltner(20, 1.5×ATR20) squeeze fire short."""
    if not bars:
        return None
    is_crypto = _is_crypto_perp(ticker, instrument_id)
    if not is_crypto and bars[-1].ts.weekday() >= 5:
        return None
    fb = bars if is_crypto else _weekday_bars(bars)
    if len(fb) < 40:
        return None
    last = fb[-1]
    atr14 = compute_daily_atr(fb[-21:], period=14)
    avg_vol = _avg_prior_volume(fb, window=20)
    if atr14 <= 0.0 or avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.15 or _bar_close_pos(last) > 0.35:
        return None

    def _in_squeeze(sub: Sequence[DailyBar]) -> bool:
        closes = [b.close for b in sub[-20:]]
        mid = _sma(closes)
        sd = _pop_std(closes)
        atr20 = compute_daily_atr(sub[-25:], period=20)
        return (mid + 2.0 * sd) < (mid + 1.5 * atr20) and (mid - 2.0 * sd) > (mid - 1.5 * atr20)

    prior_sq = sum(1 for k in range(1, 6) if _in_squeeze(fb[:-k]))
    if prior_sq < 4 or _in_squeeze(fb):
        return None

    mid_dc = 0.5 * (max(b.high for b in fb[-20:]) + min(b.low for b in fb[-20:]))
    sma20 = _sma([b.close for b in fb[-20:]])
    mom = last.close - 0.5 * (mid_dc + sma20)
    mid_dc_prev = 0.5 * (max(b.high for b in fb[-21:-1]) + min(b.low for b in fb[-21:-1]))
    sma20_prev = _sma([b.close for b in fb[-21:-1]])
    mom_prev = fb[-2].close - 0.5 * (mid_dc_prev + sma20_prev)
    if mom < 0.0 and mom < mom_prev:
        return build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_bb_kc_squeeze_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Выход из сжатия BB(20,2σ)/SMA-Keltner ({prior_sq}/5 дн. внутри)",
                f"ускорение импульса вниз и объём {vol_ratio:.1f}x к норме",
            ),
            has_volume_confirm=True,
        )
    return None


def _supertrend_direction(
    bars: Sequence[DailyBar],
    *,
    period: int = 10,
    mult: float = 3.0,
) -> int:
    """Return final SuperTrend regime (1=bullish, -1=bearish, 0=insufficient bars)."""
    n = len(bars)
    if n <= period + 1 or period <= 0:
        return 0
    trs = [0.0] * n
    for idx in range(1, n):
        trs[idx] = _true_range(bars[idx], bars[idx - 1].close)
    final_upper = 0.0
    final_lower = 0.0
    direction = 0
    for idx in range(period, n):
        atr = sum(trs[idx - period + 1 : idx + 1]) / period
        hl2 = 0.5 * (bars[idx].high + bars[idx].low)
        basic_upper = hl2 + mult * atr
        basic_lower = hl2 - mult * atr
        if idx == period:
            final_upper = basic_upper
            final_lower = basic_lower
            direction = 1 if bars[idx].close >= hl2 else -1
            continue
        prev_close = bars[idx - 1].close
        final_upper = (
            basic_upper
            if (basic_upper < final_upper or prev_close > final_upper)
            else final_upper
        )
        final_lower = (
            basic_lower
            if (basic_lower > final_lower or prev_close < final_lower)
            else final_lower
        )
        if direction == 1:
            direction = -1 if bars[idx].close < final_lower else 1
        else:
            direction = 1 if bars[idx].close > final_upper else -1
    return direction


def _hurst_rs_scaling(closes: Sequence[float]) -> float:
    """Estimate scaling Hurst exponent via log-diff std slope across lags 2..12."""
    if len(closes) < 40:
        return 0.5
    logs = [math.log(max(1e-9, c)) for c in closes]
    xs: list[float] = []
    ys: list[float] = []
    for lag in (2, 3, 4, 6, 8, 12):
        diffs = [logs[i] - logs[i - lag] for i in range(lag, len(logs))]
        mean_d = sum(diffs) / len(diffs)
        sd = math.sqrt(sum((d - mean_d) ** 2 for d in diffs) / len(diffs))
        if sd > 1e-12:
            xs.append(math.log(lag))
            ys.append(math.log(sd))
    if len(xs) < 4:
        return 0.5
    mx = sum(xs) / len(xs)
    my = sum(ys) / len(ys)
    denom = sum((x - mx) ** 2 for x in xs)
    if denom <= 1e-12:
        return 0.5
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True)) / denom


def detect_swing_supertrend_pb_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect bearish SuperTrend(10, 3xATR) regime pullback breakdown (zero EMA).

    Filters low-liquidity weekend bars on MOEX equities and US equity perpetuals while
    keeping raw 24/7 bars for crypto perpetuals and SPBFUT futures.
    """
    if not bars:
        return None
    use_weekday = (
        instrument_id.upper().endswith("_TQBR")
        or _is_us_equity_perp(ticker, instrument_id)
    )
    if use_weekday:
        if bars[-1].ts.weekday() >= 5:
            return None
        fb = _weekday_bars(bars)
    else:
        fb = bars
    if len(fb) < 40:
        return None
    last = fb[-1]
    prev = fb[-2]
    if not (
        last.close > fb[-6].close
        and last.close < prev.low
        and _bar_close_pos(last) <= 0.35
    ):
        return None
    if _supertrend_direction(fb, period=10, mult=3.0) != -1:
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_supertrend_pb_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–7 дн.",
        reasons=(
            "Медвежий режим SuperTrend(10, 3×ATR) без EMA",
            f"5д отскок исчерпан: закрытие под минимумом {prev.low:g}",
        ),
    )


def detect_swing_hurst_pb_down_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect weak 5-bar bounce breakdown inside a persistent Hurst(64) > 0.52 regime."""
    if not bars:
        return None
    use_weekday = (
        instrument_id.upper().endswith("_TQBR")
        or _is_us_equity_perp(ticker, instrument_id)
    )
    if use_weekday:
        if bars[-1].ts.weekday() >= 5:
            return None
        fb = _weekday_bars(bars)
    else:
        fb = bars
    if len(fb) < 65:
        return None
    last = fb[-1]
    prev = fb[-2]
    mid20 = 0.5 * (max(b.high for b in fb[-21:-1]) + min(b.low for b in fb[-21:-1]))
    if not (
        last.close > fb[-6].close
        and last.close < mid20
        and last.close < prev.low
        and _bar_close_pos(last) <= 0.35
    ):
        return None
    hurst = _hurst_rs_scaling([b.close for b in fb[-65:]])
    if hurst <= 0.52:
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_hurst_pb_down_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–7 дн.",
        reasons=(
            f"Персистентный режим Хёрста H₆₄={hurst:.2f} (>0.52)",
            f"слабый 5д отскок под серединой 20д диапазона ({mid20:g}) со сломом {prev.low:g}",
        ),
    )


def detect_swing_connors_rsi2_90_prevconf_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Connors Wilder RSI(2)[t-1] >= 90 reversal confirmed by prior-low breakdown.

    Requires a downward 40-bar OLS regression slope (no EMA) and uses raw bars to match
    both Yahoo 2y US equity cash sessions and OKX 19-perp SPBDMFUT validation.
    """
    if len(bars) < 46:
        return None
    last = bars[-1]
    prev = bars[-2]
    if not (last.close < prev.low and _bar_close_pos(last) <= 0.45):
        return None
    ols = _ols_series_stats([b.close for b in bars[-41:-1]])
    if ols is None or ols[0] >= 0.0:
        return None
    closes_prev = [b.close for b in bars[-22:-1]]
    rsi2_prev = _wilder_rsi(closes_prev, period=2)
    if rsi2_prev < 90.0:
        return None
    atr14 = compute_daily_atr(bars[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_connors_rsi2_90_prevconf_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–7 дн.",
        reasons=(
            f"Перегрев Connors RSI(2)[t-1]={rsi2_prev:.1f} (≥90) в OLS-тренде 40д (R²={ols[2]:.2f})",
            f"подтверждённый слом минимума пред. дня {prev.low:g}",
        ),
    )


def _obv_series(bars: Sequence[DailyBar], lookback: int = 25) -> list[float]:
    sub = bars[-(lookback + 1) :]
    val = 0.0
    out = [0.0]
    for idx in range(1, len(sub)):
        if sub[idx].close > sub[idx - 1].close:
            val += sub[idx].volume
        elif sub[idx].close < sub[idx - 1].close:
            val -= sub[idx].volume
        out.append(val)
    return out


def _wilder_adx_di(
    bars: Sequence[DailyBar],
    *,
    period: int = 14,
) -> list[tuple[float, float, float]]:
    """Return recent ``(adx, plus_di, minus_di)`` tuples using Wilder smoothing."""
    if len(bars) < period * 2 + 6 or period <= 0:
        return []
    sub = bars[-(period * 3 + 12) :]
    trs: list[float] = []
    pdms: list[float] = []
    mdms: list[float] = []
    for idx in range(1, len(sub)):
        cur = sub[idx]
        prv = sub[idx - 1]
        trs.append(_true_range(cur, prv.close))
        up = cur.high - prv.high
        dn = prv.low - cur.low
        pdms.append(up if (up > dn and up > 0.0) else 0.0)
        mdms.append(dn if (dn > up and dn > 0.0) else 0.0)
    tr_s = sum(trs[:period])
    pdm_s = sum(pdms[:period])
    mdm_s = sum(mdms[:period])
    dxs: list[float] = []
    dis: list[tuple[float, float]] = []
    for idx in range(period, len(trs)):
        tr_s = tr_s - tr_s / period + trs[idx]
        pdm_s = pdm_s - pdm_s / period + pdms[idx]
        mdm_s = mdm_s - mdm_s / period + mdms[idx]
        pdi = (100.0 * pdm_s / tr_s) if tr_s > 1e-12 else 0.0
        mdi = (100.0 * mdm_s / tr_s) if tr_s > 1e-12 else 0.0
        di_sum = pdi + mdi
        dxs.append((100.0 * abs(pdi - mdi) / di_sum) if di_sum > 1e-12 else 0.0)
        dis.append((pdi, mdi))
    if len(dxs) < period + 5:
        return []
    adx = sum(dxs[:period]) / period
    out: list[tuple[float, float, float]] = []
    for idx in range(period, len(dxs)):
        adx = (adx * (period - 1) + dxs[idx]) / period
        out.append((adx, dis[idx][0], dis[idx][1]))
    return out[-10:]


def _bars_for_regime_filter(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> Sequence[DailyBar] | None:
    """Filter weekend sessions on TQBR and US equity perps while keeping crypto/SPBFUT raw."""
    if not bars:
        return None
    use_weekday = (
        instrument_id.upper().endswith("_TQBR")
        or _is_us_equity_perp(ticker, instrument_id)
    )
    if use_weekday:
        if bars[-1].ts.weekday() >= 5:
            return None
        return _weekday_bars(bars)
    return bars


def detect_swing_obv_brk20_mid_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect OBV 20-bar breakdown below the 20-bar range midpoint and prior low (zero EMA)."""
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 26:
        return None
    last = fb[-1]
    prev = fb[-2]
    mid20 = 0.5 * (max(b.high for b in fb[-21:-1]) + min(b.low for b in fb[-21:-1]))
    if not (
        last.close < mid20
        and last.close < prev.low
        and _bar_close_pos(last) <= 0.35
    ):
        return None
    obv = _obv_series(fb, lookback=25)
    if len(obv) < 21 or obv[-1] >= min(obv[-21:-1]):
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_obv_brk20_mid_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            "Пробой 20д минимума OBV (подтверждение оттока объёма)",
            f"закрытие под серединой 20д диапазона ({mid20:g}) и минимумом {prev.low:g}",
        ),
        has_volume_confirm=True,
    )


def detect_swing_adx_comp_diflip_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Wilder ADX(14)<=20 compression releasing via bearish -DI/+DI flip and ADX curl."""
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 42:
        return None
    last = fb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    series = _wilder_adx_di(fb, period=14)
    if len(series) < 6:
        return None
    min_prior_adx = min(x[0] for x in series[-6:-1])
    prev_adx, prev_pdi, prev_mdi = series[-2]
    cur_adx, cur_pdi, cur_mdi = series[-1]
    if not (
        min_prior_adx <= 20.0
        and prev_mdi <= prev_pdi
        and cur_mdi > cur_pdi
        and cur_adx > prev_adx
    ):
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_adx_comp_diflip_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–7 дн.",
        reasons=(
            f"Сжатие ADX(14) (мин. {min_prior_adx:.1f} ≤ 20) с разворотом вверх ({cur_adx:.1f})",
            f"медвежий кросс -DI ({cur_mdi:.1f}) > +DI ({cur_pdi:.1f})",
        ),
    )


def detect_swing_adx_comp_diflip_mid_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Wilder ADX(14)<=22 compression + bearish -DI/+DI flip below 20-bar midpoint."""
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 42:
        return None
    last = fb[-1]
    mid20 = 0.5 * (max(b.high for b in fb[-21:-1]) + min(b.low for b in fb[-21:-1]))
    if last.close >= mid20 or _bar_close_pos(last) > 0.40:
        return None
    series = _wilder_adx_di(fb, period=14)
    if len(series) < 6:
        return None
    min_prior_adx = min(x[0] for x in series[-6:-1])
    _, prev_pdi, prev_mdi = series[-2]
    cur_adx, cur_pdi, cur_mdi = series[-1]
    if not (min_prior_adx <= 22.0 and prev_mdi <= prev_pdi and cur_mdi > cur_pdi):
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_adx_comp_diflip_mid_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–7 дн.",
        reasons=(
            f"Сжатие ADX(14) (мин. {min_prior_adx:.1f} ≤ 22, текущ. {cur_adx:.1f})",
            f"кросс -DI ({cur_mdi:.1f}) > +DI ({cur_pdi:.1f}) под серединой 20д диапазона ({mid20:g})",
        ),
    )


def _mass_index_series(
    bars: Sequence[DailyBar],
    *,
    ema_p: int = 9,
    sum_p: int = 25,
) -> list[float]:
    n = len(bars)
    if n < ema_p * 2 + sum_p:
        return []
    hl = [b.high - b.low for b in bars]
    k = 2.0 / (ema_p + 1.0)
    ema1 = hl[0]
    ema2 = hl[0]
    ratios: list[float] = [1.0]
    for span in hl[1:]:
        ema1 = ema1 + k * (span - ema1)
        ema2 = ema2 + k * (ema1 - ema2)
        ratios.append((ema1 / ema2) if ema2 > 1e-12 else 1.0)
    out = [float(sum_p)] * n
    rs = 0.0
    for idx, val in enumerate(ratios):
        rs += val
        if idx >= sum_p:
            rs -= ratios[idx - sum_p]
        if idx >= sum_p - 1:
            out[idx] = rs
    return out


def _vpt_series(bars: Sequence[DailyBar], lookback: int = 25) -> list[float]:
    sub = bars[-(lookback + 1) :]
    val = 0.0
    out = [0.0]
    for idx in range(1, len(sub)):
        prev_c = sub[idx - 1].close
        if prev_c > 1e-12:
            val += sub[idx].volume * ((sub[idx].close - prev_c) / prev_c)
        out.append(val)
    return out


def _ichimoku_cloud_bottom(bars: Sequence[DailyBar], idx: int) -> float:
    j = idx - 26
    if j < 51:
        return 0.0
    t9 = 0.5 * (max(b.high for b in bars[j - 8 : j + 1]) + min(b.low for b in bars[j - 8 : j + 1]))
    k26 = 0.5 * (
        max(b.high for b in bars[j - 25 : j + 1]) + min(b.low for b in bars[j - 25 : j + 1])
    )
    sa = 0.5 * (t9 + k26)
    sb = 0.5 * (
        max(b.high for b in bars[j - 51 : j + 1]) + min(b.low for b in bars[j - 51 : j + 1])
    )
    return min(sa, sb)


def detect_swing_mass_bulge_efi_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Dorsey Mass Index(9,25) bulge release confirmed by SMA EFI(13) < 0.

    Pure range-ratio volatility expansion (no price-trend EMA) paired with volume-weighted
    negative Elder Force Index over 13 bars and weak close in lower 40% of range.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 48:
        return None
    last = fb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    mass = _mass_index_series(fb, ema_p=9, sum_p=25)
    if len(mass) < 12:
        return None
    peak_mi = max(mass[-11:-1])
    cur_mi = mass[-1]
    if not (peak_mi > 26.5 and cur_mi < 26.0):
        return None
    efi13 = sum((fb[j].close - fb[j - 1].close) * fb[j].volume for j in range(-13, 0)) / 13.0
    if efi13 >= 0.0:
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_mass_bulge_efi_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Mass Index(9,25): выход из всплеска ({peak_mi:.2f} > 26.5 → {cur_mi:.2f} < 26.0)",
            "отрицательный Elder Force Index (SMA13 < 0) и слабое закрытие (≤40% диапазона)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_vpt_brk20_mid_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect VPT 20-bar low breakdown below the 20-bar midpoint and prior low (zero EMA)."""
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 26:
        return None
    last = fb[-1]
    prev = fb[-2]
    mid20 = 0.5 * (max(b.high for b in fb[-21:-1]) + min(b.low for b in fb[-21:-1]))
    if not (last.close < mid20 and last.close < prev.low and _bar_close_pos(last) <= 0.35):
        return None
    vpt = _vpt_series(fb, lookback=25)
    if len(vpt) < 21 or vpt[-1] >= min(vpt[-21:-1]):
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vpt_brk20_mid_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            "Пробой 20д минимума Volume-Price Trend (отток объёма с весом доходности)",
            f"закрытие под серединой 20д диапазона ({mid20:g}) и минимумом {prev.low:g}",
        ),
        has_volume_confirm=True,
    )


def detect_swing_efi13_zero_cross_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect SMA-smoothed Elder Force Index(13) zero-line breakdown with prior-low break."""
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 21:
        return None
    last = fb[-1]
    prev = fb[-2]
    if last.close >= prev.low or _bar_close_pos(last) > 0.40:
        return None
    efi_prev = sum((fb[j].close - fb[j - 1].close) * fb[j].volume for j in range(-14, -1)) / 13.0
    efi_cur = sum((fb[j].close - fb[j - 1].close) * fb[j].volume for j in range(-13, 0)) / 13.0
    if not (efi_prev >= 0.0 and efi_cur < 0.0):
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_efi13_zero_cross_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–7 дн.",
        reasons=(
            "Переход Elder Force Index (SMA13) через 0 вниз",
            f"слом минимума пред. дня {prev.low:g} (закрытие ≤40% диапазона)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_er20_crypto_brk_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Kaufman ER(20)>=0.35 Donchian-20 breakdown on 24/7 crypto perpetuals only.

    Explicitly scoped to ``_is_crypto_perp`` because US equity perpetuals mean-revert
    sharply on 20-day low breakdowns while crypto perpetuals persist.
    """
    if not _is_crypto_perp(ticker, instrument_id) or len(bars) < 26:
        return None
    last = bars[-1]
    lo20 = min(b.low for b in bars[-21:-1])
    if last.close >= lo20 or _bar_close_pos(last) > 0.35:
        return None
    avg_vol = _avg_prior_volume(bars, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.15:
        return None
    path = sum(abs(bars[j].close - bars[j - 1].close) for j in range(-20, 0))
    if path <= 1e-12:
        return None
    er20 = abs(last.close - bars[-21].close) / path
    if er20 < 0.35:
        return None
    atr14 = compute_daily_atr(bars[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_er20_crypto_brk_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Направленный режим Kaufman ER(20)={er20:.2f} (≥0.35, крипто 24/7)",
            f"пробой 20д минимума {lo20:g} на объёме {vol_ratio:.1f}x к норме",
        ),
        has_volume_confirm=True,
    )


def detect_swing_ichi_cloud_brk_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect causal Ichimoku cloud bottom breakdown on 24/7 crypto perpetuals only."""
    if not _is_crypto_perp(ticker, instrument_id) or len(bars) < 81:
        return None
    last = bars[-1]
    prev = bars[-2]
    if _bar_close_pos(last) > 0.35:
        return None
    avg_vol = _avg_prior_volume(bars, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.15:
        return None
    bot_prev = _ichimoku_cloud_bottom(bars, len(bars) - 2)
    bot_cur = _ichimoku_cloud_bottom(bars, len(bars) - 1)
    if bot_prev <= 0.0 or bot_cur <= 0.0:
        return None
    if not (prev.close >= bot_prev and last.close < bot_cur):
        return None
    atr14 = compute_daily_atr(bars[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ichi_cloud_brk_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Пробой нижней границы облака Ишимоку ({bot_cur:g}, крипто 24/7)",
            f"закрытие в нижних 35% диапазона на объёме {vol_ratio:.1f}x к норме",
        ),
        has_volume_confirm=True,
    )


def _vortex_pair(bars: Sequence[DailyBar], end_idx: int, period: int = 14) -> tuple[float, float] | None:
    """Return ``(VI+, VI-)`` ending at ``end_idx`` inclusive using pure stdlib."""
    if end_idx < period:
        return None
    sum_tr = 0.0
    vm_plus = 0.0
    vm_minus = 0.0
    for j in range(end_idx - period + 1, end_idx + 1):
        cur = bars[j]
        prev = bars[j - 1]
        sum_tr += _true_range(cur, prev.close)
        vm_plus += abs(cur.high - prev.low)
        vm_minus += abs(cur.low - prev.high)
    if sum_tr <= 1e-12:
        return None
    return vm_plus / sum_tr, vm_minus / sum_tr


def _chaikin_volatility_series(
    bars: Sequence[DailyBar],
    *,
    ema_period: int = 10,
    roc_period: int = 10,
) -> list[float | None]:
    """Compute Chaikin Volatility (ROC of EMA(H-L)) causally across ``bars``."""
    n = len(bars)
    if n == 0:
        return []
    k = 2.0 / (ema_period + 1.0)
    ema_hl = [bars[0].high - bars[0].low]
    for bar in bars[1:]:
        ema_hl.append(k * (bar.high - bar.low) + (1.0 - k) * ema_hl[-1])
    out: list[float | None] = [None] * n
    warmup = ema_period + roc_period - 1
    for i in range(warmup, n):
        prev_ema = ema_hl[i - roc_period]
        if prev_ema > 1e-12:
            out[i] = (ema_hl[i] - prev_ema) / prev_ema * 100.0
    return out


def _inverse_fisher_rsi_series(
    closes: Sequence[float],
    *,
    rsi_period: int = 5,
    wma_period: int = 9,
) -> list[float | None]:
    """Compute John Ehlers Inverse Fisher Transform of Wilder RSI smoothed by WMA."""
    n = len(closes)
    out: list[float | None] = [None] * n
    if n <= rsi_period + wma_period:
        return out
    gains = [max(0.0, closes[i] - closes[i - 1]) for i in range(1, n)]
    losses = [max(0.0, closes[i - 1] - closes[i]) for i in range(1, n)]
    avg_gain = sum(gains[:rsi_period]) / rsi_period
    avg_loss = sum(losses[:rsi_period]) / rsi_period
    rsis: list[float | None] = [None] * n
    rsis[rsi_period] = 100.0 if avg_loss == 0.0 else 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)
    for i in range(rsi_period + 1, n):
        avg_gain = (avg_gain * (rsi_period - 1) + gains[i - 1]) / rsi_period
        avg_loss = (avg_loss * (rsi_period - 1) + losses[i - 1]) / rsi_period
        rsis[i] = 100.0 if avg_loss == 0.0 else 100.0 - 100.0 / (1.0 + avg_gain / avg_loss)
    w_sum = wma_period * (wma_period + 1) / 2.0
    for i in range(rsi_period + wma_period - 1, n):
        vals = [
            0.1 * (rsis[i - wma_period + 1 + j] - 50.0)
            for j in range(wma_period)
            if rsis[i - wma_period + 1 + j] is not None
        ]
        if len(vals) == wma_period:
            v2 = max(-10.0, min(10.0, sum(vals[j] * (j + 1) for j in range(wma_period)) / w_sum))
            e2 = math.exp(2.0 * v2)
            out[i] = (e2 - 1.0) / (e2 + 1.0)
    return out


def detect_swing_vortex14_brk15_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect fresh Vortex(14) bullish cross breaking the 15-bar high with volume.

    Filters thin weekend sessions on TQBR and US equity perpetuals while keeping
    raw 24/7 bars for crypto perpetuals and SPBFUT.
    """
    if not bars:
        return None
    if _is_us_equity_perp(ticker, instrument_id) or instrument_id.upper().endswith("_TQBR"):
        if bars[-1].ts.weekday() >= 5:
            return None
        bars = _weekday_bars(bars)
    if len(bars) < 22:
        return None
    last = bars[-1]
    if _bar_close_pos(last) < 0.65:
        return None
    avg_vol = _avg_prior_volume(bars, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.15:
        return None
    hi15 = max(b.high for b in bars[-16:-1])
    if last.close <= hi15:
        return None
    n = len(bars)
    v0 = _vortex_pair(bars, n - 1, 14)
    v1 = _vortex_pair(bars, n - 2, 14)
    v2 = _vortex_pair(bars, n - 3, 14)
    if v0 is None or v1 is None or v2 is None:
        return None
    crossed = (v0[0] > v0[1] and v1[0] <= v1[1]) or (v1[0] > v1[1] and v2[0] <= v2[1])
    if not crossed:
        return None
    atr14 = compute_daily_atr(bars[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vortex14_brk15_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Свежий бычий кросс Vortex(14) (VI+ {v0[0]:.2f} > VI- {v0[1]:.2f})",
            f"пробой 15д максимума {hi15:g} на объёме {vol_ratio:.1f}x к норме",
        ),
        has_volume_confirm=True,
    )


def detect_swing_cvi_exp_brk_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Chaikin Volatility(10,10) expansion breakout on 24/7 crypto perpetuals only."""
    if not _is_crypto_perp(ticker, instrument_id) or len(bars) < 35:
        return None
    last = bars[-1]
    if _bar_close_pos(last) < 0.65:
        return None
    avg_vol = _avg_prior_volume(bars, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.15:
        return None
    hi10 = max(b.high for b in bars[-11:-1])
    if last.close <= hi10:
        return None
    cvi = _chaikin_volatility_series(bars, ema_period=10, roc_period=10)
    recent = cvi[-6:]
    if any(x is None for x in recent):
        return None
    prior_vals = [float(x) for x in recent[:-1] if x is not None]
    cur_cvi = float(recent[-1]) if recent[-1] is not None else -999.0
    if min(prior_vals) > -15.0 or cur_cvi <= 0.0:
        return None
    atr14 = compute_daily_atr(bars[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cvi_exp_brk_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Выход Chaikin Vol(10,10) из сжатия ({min(prior_vals):.0f}% → {cur_cvi:+.0f}%, крипто 24/7)",
            f"пробой 10д максимума {hi10:g} на объёме {vol_ratio:.1f}x к норме",
        ),
        has_volume_confirm=True,
    )


def detect_swing_ifish5_os_ols_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Inverse Fisher RSI(5, WMA9) oversold turn-up in OLS(40) uptrend (crypto 24/7)."""
    if not _is_crypto_perp(ticker, instrument_id) or len(bars) < 45:
        return None
    last = bars[-1]
    prev = bars[-2]
    if not (last.close > prev.high and _bar_close_pos(last) >= 0.60):
        return None
    ols = _ols_series_stats([math.log(max(1e-9, b.close)) for b in bars[-41:-1]])
    if ols is None or ols[0] <= 0.0:
        return None
    ifish = _inverse_fisher_rsi_series([b.close for b in bars], rsi_period=5, wma_period=9)
    seq = ifish[-4:]
    if any(x is None for x in seq):
        return None
    prior_vals = [float(x) for x in seq[:-1] if x is not None]
    prev_if = float(seq[-2]) if seq[-2] is not None else 0.0
    cur_if = float(seq[-1]) if seq[-1] is not None else 0.0
    if min(prior_vals) > -0.5 or cur_if <= prev_if:
        return None
    atr14 = compute_daily_atr(bars[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ifish5_os_ols_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Разворот Inverse Fisher RSI(5) вверх из перепроданности ({min(prior_vals):+.2f} → {cur_if:+.2f})",
            f"восходящий OLS(40) тренд и слом макс. {prev.high:g} (крипто 24/7)",
        ),
    )


def _bop_value(bar: DailyBar) -> float:
    """Return Balance of Power ``(close - open) / (high - low)`` in ``[-1, 1]``."""
    rng = bar.high - bar.low
    if rng <= 1e-12:
        return 0.0
    return (bar.close - bar.open) / rng


def _ao_value(bars: Sequence[DailyBar], end_idx: int, fast: int = 5, slow: int = 34) -> float | None:
    """Return Bill Williams Awesome Oscillator ``SMA(fast, HL2) - SMA(slow, HL2)`` at ``end_idx``."""
    if end_idx < slow - 1 or fast <= 0 or slow <= fast:
        return None
    fast_sum = 0.0
    for j in range(end_idx - fast + 1, end_idx + 1):
        fast_sum += 0.5 * (bars[j].high + bars[j].low)
    slow_sum = 0.0
    for j in range(end_idx - slow + 1, end_idx + 1):
        slow_sum += 0.5 * (bars[j].high + bars[j].low)
    return (fast_sum / fast) - (slow_sum / slow)


def _rolling_vwap(bars: Sequence[DailyBar], window: int = 10) -> float | None:
    """Return rolling typical-price VWAP over the trailing ``window`` bars (TWAP fallback if vol=0)."""
    if len(bars) < window or window <= 0:
        return None
    sub = bars[-window:]
    sum_vol = 0.0
    sum_pv = 0.0
    sum_tp = 0.0
    for bar in sub:
        tp = (bar.high + bar.low + bar.close) / 3.0
        sum_tp += tp
        if bar.volume > 0.0:
            sum_vol += bar.volume
            sum_pv += tp * bar.volume
    if sum_vol > 0.0:
        return sum_pv / sum_vol
    return sum_tp / window


def detect_swing_bop_shift_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Balance of Power exhaustion shift short (5d BoP>=+0.15 -> bar BoP<=-0.50, vol>=1.2x).

    Filters low-liquidity weekend bars on TQBR and US equity perpetuals while keeping
    raw 24/7 bars for crypto perpetuals and SPBFUT futures.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 26:
        return None
    last = fb[-1]
    prev = fb[-2]
    if last.close >= prev.low:
        return None
    avg_vol = _avg_prior_volume(fb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    bop5_prev = sum(_bop_value(b) for b in fb[-6:-1]) / 5.0
    bop_cur = _bop_value(last)
    if bop5_prev < 0.15 or bop_cur > -0.50:
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bop_shift_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Резкая смена контроля Balance of Power (5д {bop5_prev:+.2f} → бар {bop_cur:+.2f})",
            f"слом минимума пред. дня {prev.low:g} на объёме {vol_ratio:.1f}x к норме",
        ),
        has_volume_confirm=True,
    )


def detect_swing_ao_saucer_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Bill Williams Awesome Oscillator(5,34) bearish saucer on 24/7 crypto perpetuals only."""
    if not _is_crypto_perp(ticker, instrument_id) or len(bars) < 40:
        return None
    last = bars[-1]
    prev = bars[-2]
    if last.close >= prev.low:
        return None
    n = len(bars)
    a3 = _ao_value(bars, n - 4)
    a2 = _ao_value(bars, n - 3)
    a1 = _ao_value(bars, n - 2)
    a0 = _ao_value(bars, n - 1)
    if a3 is None or a2 is None or a1 is None or a0 is None:
        return None
    if not (a0 < 0.0 and a1 < 0.0 and a2 < 0.0 and a3 < a2 < a1 and a0 < a1):
        return None
    atr14 = compute_daily_atr(bars[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ao_saucer_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            "Медвежье «блюдце» Awesome Oscillator(5,34) ниже нуля (крипто 24/7)",
            f"разворот гистограммы вниз со сломом минимума пред. дня {prev.low:g}",
        ),
    )


def detect_swing_ao_twin_peaks_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Bill Williams Awesome Oscillator(5,34) bearish twin peaks above zero."""
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 60:
        return None
    last = fb[-1]
    prev = fb[-2]
    if last.close >= prev.low:
        return None
    n = len(fb)
    win: list[float] = []
    for offset in range(22, -1, -1):
        val = _ao_value(fb, n - 1 - offset)
        if val is None:
            return None
        win.append(val)
    if min(win) <= 0.0:
        return None
    if not (win[-1] < win[-2] and win[-2] > win[-3] and win[-2] < max(win[:-4])):
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ao_twin_peaks_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            "Медвежьи «двойные пики» Awesome Oscillator(5,34) выше нуля",
            f"второй пик ниже первого, слом минимума пред. дня {prev.low:g}",
        ),
    )


def detect_swing_vwap10_pb_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect pullback cross back below rolling 10-bar VWAP inside a 40-bar downward OLS trend."""
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 46:
        return None
    last = fb[-1]
    prev = fb[-2]
    if last.close >= prev.low or _bar_close_pos(last) > 0.40:
        return None
    ols = _ols_series_stats([math.log(max(1e-9, b.close)) for b in fb[-41:-1]])
    if ols is None or ols[0] >= 0.0:
        return None
    vwap_prev = _rolling_vwap(fb[:-1], window=10)
    vwap_cur = _rolling_vwap(fb, window=10)
    if vwap_prev is None or vwap_cur is None:
        return None
    if not (prev.close >= vwap_prev and last.close < vwap_cur):
        return None
    atr14 = compute_daily_atr(fb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vwap10_pb_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Возврат под 10д VWAP ({vwap_cur:g}) в нисходящем OLS(40) тренде (R²={ols[2]:.2f})",
            f"слом минимума пред. дня {prev.low:g} (закрытие ≤40% диапазона)",
        ),
    )


def _smma_series(vals: Sequence[float], period: int) -> list[float | None]:
    """Compute Smoothed Moving Average (SMMA / Wilder) causally over ``vals``."""
    n = len(vals)
    out: list[float | None] = [None] * n
    if n < period or period <= 0:
        return out
    acc = sum(vals[:period]) / period
    out[period - 1] = acc
    for idx in range(period, n):
        acc = (acc * (period - 1) + vals[idx]) / period
        out[idx] = acc
    return out


def _causal_last_down_fractal(bars: Sequence[DailyBar], end_len: int, *, wing: int = 2) -> float | None:
    """Return the latest causal 5-bar down-fractal low confirmed strictly before ``end_len``."""
    last_low: float | None = None
    for idx in range(2 * wing, end_len):
        center = idx - wing
        lo = bars[center].low
        if all(
            lo < bars[k].low
            for k in range(center - wing, center + wing + 1)
            if k != center
        ):
            last_low = lo
    return last_low


def _ema_series(vals: Sequence[float], period: int) -> list[float]:
    if not vals:
        return []
    k = 2.0 / (period + 1.0)
    out = [vals[0]]
    for val in vals[1:]:
        out.append(k * val + (1.0 - k) * out[-1])
    return out


def _kvo_lines(
    bars: Sequence[DailyBar],
    *,
    fast: int = 34,
    slow: int = 55,
    signal: int = 13,
) -> tuple[list[float], list[float]]:
    """Compute Klinger Volume Oscillator and its signal line over ``bars``."""
    n = len(bars)
    hlc = [b.high + b.low + b.close for b in bars]
    vfs = [0.0] * n
    trend = 1
    cm = 0.0
    prev_dm = bars[0].high - bars[0].low
    for idx in range(1, n):
        t_new = 1 if hlc[idx] > hlc[idx - 1] else -1
        dm = bars[idx].high - bars[idx].low
        if t_new == trend:
            cm += dm
        else:
            cm = prev_dm + dm
            trend = t_new
        prev_dm = dm
        temp = abs(2.0 * (dm / cm - 1.0)) if cm > 1e-12 else 0.0
        vfs[idx] = bars[idx].volume * temp * trend * 100.0
    e_fast = _ema_series(vfs, fast)
    e_slow = _ema_series(vfs, slow)
    kvo = [e_fast[i] - e_slow[i] for i in range(n)]
    return kvo, _ema_series(kvo, signal)


def detect_swing_allig_mouth_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect bearish Bill Williams Alligator widening mouth breaking a causal down-fractal.

    Uses a bounded 120-bar trailing slice so SMMA(13,8,5) matches the live scanner window
    with zero truncation drift. Filters thin weekend bars on TQBR and US equity perpetuals.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 32:
        return None
    sub = fb[-120:]
    n = len(sub)
    last = sub[-1]
    prev = sub[-2]
    if _bar_close_pos(last) > 0.40:
        return None
    hl2 = [0.5 * (b.high + b.low) for b in sub]
    sm_jaw = _smma_series(hl2, 13)
    sm_teeth = _smma_series(hl2, 8)
    sm_lips = _smma_series(hl2, 5)
    jaw_cur = sm_jaw[n - 1 - 8]
    teeth_cur = sm_teeth[n - 1 - 5]
    lips_cur = sm_lips[n - 1 - 3]
    jaw_prev5 = sm_jaw[n - 1 - 5 - 8]
    lips_prev5 = sm_lips[n - 1 - 5 - 3]
    if None in (jaw_cur, teeth_cur, lips_cur, jaw_prev5, lips_prev5):
        return None
    if not (
        lips_cur < teeth_cur < jaw_cur
        and (jaw_cur - lips_cur) > (jaw_prev5 - lips_prev5)
    ):
        return None
    df_cur = _causal_last_down_fractal(sub, n, wing=2)
    df_prev = _causal_last_down_fractal(sub, n - 1, wing=2)
    if df_cur is None or df_prev is None:
        return None
    if not (prev.close >= df_prev and last.close < df_cur):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_allig_mouth_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            "Alligator Williams (13/8/5): раскрытие пасти вниз (Lips < Teeth < Jaw)",
            f"пробой подтверждённого нижнего фрактала {df_cur:g} (закрытие ≤40% диапазона)",
        ),
    )


def detect_swing_kvo_sig_dn_ols_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Klinger Volume Oscillator(34,55,13) bearish signal cross in OLS(40) downtrend.

    Uses a bounded 120-bar trailing slice so KVO EMAs match the live scanner window
    with zero truncation drift. Filters thin weekend bars on TQBR and US equity perpetuals.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 66:
        return None
    sub = fb[-120:]
    last = sub[-1]
    prev = sub[-2]
    if last.close >= prev.low or _bar_close_pos(last) > 0.40:
        return None
    ols = _ols_series_stats([math.log(max(1e-9, b.close)) for b in sub[-41:-1]])
    if ols is None or ols[0] >= 0.0:
        return None
    kvo, sig = _kvo_lines(sub, fast=34, slow=55, signal=13)
    if not (kvo[-1] < sig[-1] and kvo[-2] >= sig[-2]):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_kvo_sig_dn_ols_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Klinger Volume Oscillator(34,55,13): пересечение сигнальной вниз в OLS(40) (R²={ols[2]:.2f})",
            f"слом минимума пред. дня {prev.low:g} (закрытие ≤40% диапазона)",
        ),
        has_volume_confirm=True,
    )


def _wilder_vwrsi(closes: Sequence[float], volumes: Sequence[float], period: int) -> float:
    """Compute volume-weighted Wilder RSI over ``closes`` and ``volumes``."""
    if len(closes) < period + 2 or len(volumes) != len(closes) or period <= 0:
        return 50.0
    vg = 0.0
    vl = 0.0
    for idx in range(1, period + 1):
        diff = closes[idx] - closes[idx - 1]
        weight = max(0.0, volumes[idx])
        if diff > 0.0:
            vg += diff * weight
        else:
            vl -= diff * weight
    avg_gain = vg / period
    avg_loss = vl / period
    for idx in range(period + 1, len(closes)):
        diff = closes[idx] - closes[idx - 1]
        weight = max(0.0, volumes[idx])
        gain = diff * weight if diff > 0.0 else 0.0
        loss = -diff * weight if diff < 0.0 else 0.0
        avg_gain = (avg_gain * (period - 1) + gain) / period
        avg_loss = (avg_loss * (period - 1) + loss) / period
    if avg_gain + avg_loss <= 1e-12:
        return 50.0
    if avg_loss <= 1e-12:
        return 100.0
    return 100.0 - (100.0 / (1.0 + avg_gain / avg_loss))


def detect_swing_vwrsi10_gap_m8_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect volume-weighted RSI(10) lagging price RSI(10) by <= -8 pts on breakdown.

    Uses a bounded 120-bar trailing slice so Wilder RMA(10) matches the live scanner window
    with zero truncation drift. Filters thin weekend bars on TQBR and US equity perpetuals.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 26:
        return None
    sub = fb[-120:]
    last = sub[-1]
    prev = sub[-2]
    if last.close >= prev.low or _bar_close_pos(last) > 0.40:
        return None
    closes = [b.close for b in sub]
    volumes = [b.volume for b in sub]
    rsi10 = _wilder_rsi(closes, 10)
    vwrsi10 = _wilder_vwrsi(closes, volumes, 10)
    gap = vwrsi10 - rsi10
    if gap > -8.0:
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vwrsi10_gap_m8_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Расхождение VW-RSI(10) − RSI(10) = {gap:+.1f} п. (объёмный отток слабее цены)",
            f"слом минимума пред. дня {prev.low:g} (закрытие ≤40% диапазона)",
        ),
        has_volume_confirm=True,
    )


def _tsi_rma_tail(
    closes: Sequence[float],
    *,
    long_period: int = 30,
    short_period: int = 13,
) -> tuple[float, float] | None:
    """Return ``(prev_tsi, cur_tsi)`` of non-EMA Wilder-RMA True Strength Index."""
    n = len(closes)
    if n < long_period + short_period + 3:
        return None
    mom = [0.0] + [closes[i] - closes[i - 1] for i in range(1, n)]
    amom = [abs(x) for x in mom]
    m1 = _smma_series(mom, long_period)
    a1 = _smma_series(amom, long_period)
    start = next((i for i, val in enumerate(m1) if val is not None), n)
    if start >= n:
        return None
    m2 = _smma_series([float(x) for x in m1[start:] if x is not None], short_period)
    a2 = _smma_series([float(x) for x in a1[start:] if x is not None], short_period)
    if len(m2) < 2 or len(a2) < 2:
        return None
    pm2, cm2 = m2[-2], m2[-1]
    pa2, ca2 = a2[-2], a2[-1]
    if None in (pm2, cm2, pa2, ca2) or pa2 <= 1e-12 or ca2 <= 1e-12:
        return None
    return 100.0 * pm2 / pa2, 100.0 * cm2 / ca2


def detect_swing_tsi_rma30_zero_dn_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA TSI(RMA 30,13) zero-line cross down breaking the prior low.

    Uses a bounded 120-bar trailing slice so double Wilder RMA matches the live scanner
    window with zero truncation drift. Filters thin weekend bars on TQBR and US equity perps.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 52:
        return None
    sub = fb[-120:]
    last = sub[-1]
    prev = sub[-2]
    if last.close >= prev.low or _bar_close_pos(last) > 0.40:
        return None
    tsi_pair = _tsi_rma_tail([b.close for b in sub], long_period=30, short_period=13)
    if tsi_pair is None:
        return None
    tsi_prev, tsi_cur = tsi_pair
    if not (tsi_prev >= 0.0 and tsi_cur < 0.0):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_tsi_rma30_zero_dn_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"TSI-RMA(30,13): переход через 0 вниз ({tsi_prev:+.1f} → {tsi_cur:+.1f}, без EMA)",
            f"слом минимума пред. дня {prev.low:g} (закрытие ≤40% диапазона)",
        ),
    )


def _wilder_atr_pair(bars: Sequence[DailyBar], period: int = 14) -> tuple[float, float] | None:
    """Return ``(prev_atr, cur_atr)`` using Wilder smoothing (no EMA)."""
    n = len(bars)
    if n < period + 2 or period <= 0:
        return None
    trs = [bars[0].high - bars[0].low]
    for idx in range(1, n):
        trs.append(_true_range(bars[idx], bars[idx - 1].close))
    atr = sum(trs[1 : period + 1]) / period
    prev_atr = atr
    for idx in range(period + 1, n):
        prev_atr = atr
        atr = (atr * (period - 1) + trs[idx]) / period
    return prev_atr, atr


def detect_swing_starc20_up_brk_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA Wilder-ATR channel breakout (SMA20 + 1.5*ATR14) up on volume.

    Uses a bounded 120-bar trailing slice so Wilder ATR(14) matches the live scanner
    window with zero truncation drift. Filters thin weekend bars on TQBR and US equity perps.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 26:
        return None
    sub = fb[-120:]
    last = sub[-1]
    prev = sub[-2]
    if _bar_close_pos(last) < 0.65:
        return None
    avg_vol = _avg_prior_volume(sub, window=20)
    if avg_vol <= 0.0 or last.volume < 1.15 * avg_vol:
        return None
    atr_pair = _wilder_atr_pair(sub, period=14)
    if atr_pair is None:
        return None
    prev_atr, cur_atr = atr_pair
    if prev_atr <= 0.0 or cur_atr <= 0.0:
        return None
    sma_prev = _sma([b.close for b in sub[-21:-1]])
    sma_cur = _sma([b.close for b in sub[-20:]])
    upper_prev = sma_prev + 1.5 * prev_atr
    upper_cur = sma_cur + 1.5 * cur_atr
    if not (prev.close <= upper_prev and last.close > upper_cur):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_starc20_up_brk_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Wilder-ATR канал (SMA20 + 1.5×ATR14): пробой {upper_cur:g} вверх (без EMA)",
            f"объём {last.volume / avg_vol:.2f}× ср. 20д, закрытие ≥65% диапазона",
        ),
        has_volume_confirm=True,
    )


def _nvi_pvi_series(bars: Sequence[DailyBar]) -> tuple[list[float], list[float]]:
    """Compute Negative and Positive Volume Index series over ``bars`` (multiplicative, scale-invariant)."""
    nvi = [1000.0]
    pvi = [1000.0]
    for idx in range(1, len(bars)):
        prev_close = max(1e-9, bars[idx - 1].close)
        ret = (bars[idx].close - prev_close) / prev_close
        if bars[idx].volume < bars[idx - 1].volume:
            nvi.append(nvi[-1] * (1.0 + ret))
            pvi.append(pvi[-1])
        elif bars[idx].volume > bars[idx - 1].volume:
            pvi.append(pvi[-1] * (1.0 + ret))
            nvi.append(nvi[-1])
        else:
            nvi.append(nvi[-1])
            pvi.append(pvi[-1])
    return nvi, pvi


def detect_swing_nvi_pvi_conf_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect bearish Norman Fosback NVI & PVI dual breakdown below SMA(30).

    Uses a bounded 120-bar trailing slice. Because NVI/PVI are purely multiplicative,
    ``index < SMA(30)`` is mathematically invariant to the starting seed as long as the
    last 31 bars match. Filters thin weekend bars on TQBR and US equity perps.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 55:
        return None
    sub = fb[-120:]
    last = sub[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    nvi, pvi = _nvi_pvi_series(sub)
    nvi_ma = _sma(nvi[-30:])
    nvi_ma_prev = _sma(nvi[-31:-1])
    pvi_ma = _sma(pvi[-30:])
    pvi_ma_prev = _sma(pvi[-31:-1])
    if not (
        nvi[-1] < nvi_ma
        and pvi[-1] < pvi_ma
        and (nvi[-2] >= nvi_ma_prev or pvi[-2] >= pvi_ma_prev)
    ):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_nvi_pvi_conf_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            "NVI и PVI (Fosback): оба индекса ниже SMA(30) — выход умных денег и толпы (без EMA)",
            "закрытие бара в нижних 40% диапазона",
        ),
        has_volume_confirm=True,
    )


def _itrend_series(bars: Sequence[DailyBar], alpha: float = 0.07) -> list[float]:
    """Compute John Ehlers Instantaneous Trendline (2-pole DSP filter, no EMA)."""
    n = len(bars)
    prices = [0.5 * (b.high + b.low) for b in bars]
    it = [0.0] * n
    a2 = alpha * alpha
    one_m_a = 1.0 - alpha
    for idx in range(n):
        if idx < 7:
            it[idx] = (
                prices[idx]
                + 2.0 * prices[max(0, idx - 1)]
                + prices[max(0, idx - 2)]
            ) / 4.0
        else:
            it[idx] = (
                (alpha - a2 / 4.0) * prices[idx]
                + (a2 / 2.0) * prices[idx - 1]
                - (alpha - 3.0 * a2 / 4.0) * prices[idx - 2]
                + 2.0 * one_m_a * it[idx - 1]
                - (one_m_a * one_m_a) * it[idx - 2]
            )
    return it


def _cci_series(bars: Sequence[DailyBar], period: int = 14) -> list[float | None]:
    """Compute Lambert Commodity Channel Index (pure SMA + mean absolute deviation, no EMA)."""
    n = len(bars)
    out: list[float | None] = [None] * n
    if n < period or period <= 0:
        return out
    tps = [(b.high + b.low + b.close) / 3.0 for b in bars]
    for idx in range(period - 1, n):
        seg = tps[idx - period + 1 : idx + 1]
        mean = sum(seg) / period
        mean_dev = sum(abs(x - mean) for x in seg) / period
        out[idx] = ((tps[idx] - mean) / (0.015 * mean_dev)) if mean_dev > 1e-12 else 0.0
    return out


def detect_swing_starc_sqz_up_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect BBW(20) bottom-30% squeeze releasing above Wilder-ATR channel (SMA20 + 1.5*ATR14).

    Uses a bounded 120-bar trailing slice so Wilder ATR(14) and BBW percentile rank match
    the live scanner window with zero drift. Zero EMA. Filters weekends on TQBR and US eq perps.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 65:
        return None
    sub = fb[-120:]
    last = sub[-1]
    if _bar_close_pos(last) < 0.65:
        return None
    avg_vol = _avg_prior_volume(sub, window=20)
    if avg_vol <= 0.0 or last.volume < 1.15 * avg_vol:
        return None
    atr_pair = _wilder_atr_pair(sub, period=14)
    if atr_pair is None:
        return None
    _, cur_atr = atr_pair
    if cur_atr <= 0.0:
        return None
    closes = [b.close for b in sub]
    sma20 = _sma(closes[-20:])
    upper = sma20 + 1.5 * cur_atr
    if last.close <= upper:
        return None
    bbw: list[float] = []
    for idx in range(max(19, len(sub) - 61), len(sub)):
        seg = closes[idx - 19 : idx + 1]
        mean = sum(seg) / 20.0
        if mean <= 0.0:
            bbw.append(0.0)
            continue
        sd = math.sqrt(sum((x - mean) ** 2 for x in seg) / 20.0)
        bbw.append(4.0 * sd / mean)
    if len(bbw) < 43:
        return None
    prior_sorted = sorted(bbw[:-3])
    p30 = prior_sorted[int(0.30 * (len(prior_sorted) - 1))]
    if min(bbw[-3:]) > p30:
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_starc_sqz_up_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            "Сжатие BBW(20) в нижние 30% за 60д перед пробоем (без EMA)",
            f"пробой Wilder-ATR канала ({upper:g}) вверх на объёме {last.volume / avg_vol:.2f}×",
            "закрытие в верхних 35% диапазона",
        ),
        has_volume_confirm=True,
    )


def detect_swing_wcci14_zlr_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect bearish Woodies CCI(14) Zero-Line Reject breakdown (pure SMA/MAD, no EMA).

    Requires 6 consecutive prior bars with CCI(14) < 0, a pullback reaching >= -60 in the
    last 2 bars, a sharp rejection downward (<= -15), and breakdown below prior low.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 25:
        return None
    sub = fb[-120:]
    last = sub[-1]
    prev = sub[-2]
    if not (last.close < prev.low and _bar_close_pos(last) <= 0.40):
        return None
    cci = _cci_series(sub, period=14)
    tail = cci[-8:]
    if any(val is None for val in tail):
        return None
    prior6 = [float(val) for val in tail[1:7] if val is not None]
    cci_m2 = float(tail[5]) if tail[5] is not None else 0.0
    cci_m1 = float(tail[6]) if tail[6] is not None else 0.0
    cci_cur = float(tail[7]) if tail[7] is not None else 0.0
    if not (
        len(prior6) == 6
        and all(val < 0.0 for val in prior6)
        and max(cci_m2, cci_m1) >= -60.0
        and (cci_cur - cci_m1) <= -15.0
    ):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_wcci14_zlr_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Woodies CCI(14) Zero-Line Reject вниз ({cci_m1:+.0f} → {cci_cur:+.0f}, 6 баров < 0, без EMA)",
            f"слом минимума пред. дня {prev.low:g} (закрытие ≤40% диапазона)",
        ),
    )


def detect_swing_itrend_pb_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect bearish pullback rejection under falling Ehlers Instantaneous Trendline (no EMA).

    Uses a bounded 120-bar trailing slice so recursive DSP warmup matches the live scanner.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 30:
        return None
    sub = fb[-120:]
    last = sub[-1]
    prev = sub[-2]
    if not (last.close < prev.low and _bar_close_pos(last) <= 0.40):
        return None
    it = _itrend_series(sub, alpha=0.07)
    if not (it[-1] < it[-6] and prev.close > sub[-5].close and last.close < it[-1]):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_itrend_pb_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ehlers ITrend ({it[-1]:g}) снижается за 5д, откат исчерпан под линией (без EMA)",
            f"слом минимума пред. дня {prev.low:g} (закрытие ≤40% диапазона)",
        ),
    )


def _alma_pair(
    closes: Sequence[float],
    length: int,
    *,
    offset: float = 0.85,
    sigma: float = 6.0,
) -> tuple[float, float] | None:
    """Return ``(prev_alma, cur_alma)`` using Arnaud Legoux Gaussian weights (no EMA)."""
    if len(closes) < length + 1 or length <= 1:
        return None
    m = offset * (length - 1)
    s = length / sigma
    denom = 2.0 * s * s
    weights = [math.exp(-((k - m) ** 2) / denom) for k in range(length)]
    wsum = sum(weights)
    if wsum <= 0.0:
        return None
    prev_seg = closes[-(length + 1) : -1]
    cur_seg = closes[-length:]
    prev_val = sum(w * x for w, x in zip(weights, prev_seg, strict=True)) / wsum
    cur_val = sum(w * x for w, x in zip(weights, cur_seg, strict=True)) / wsum
    return (prev_val, cur_val)


def detect_swing_alma_x10_30_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect bearish Arnaud Legoux MA (10/30, offset=0.85, sigma=6) cross on volume >= 1.30x.

    Pure Gaussian-weighted moving average (zero EMA). Bounded 120-bar trailing slice ensures
    exact live-scanner parity; weekends are filtered on TQBR and US equity perps.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 40:
        return None
    sub = fb[-120:]
    last = sub[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(sub, window=20)
    if avg_vol <= 0.0 or last.volume < 1.30 * avg_vol:
        return None
    closes = [b.close for b in sub]
    fast_pair = _alma_pair(closes, 10, offset=0.85, sigma=6.0)
    slow_pair = _alma_pair(closes, 30, offset=0.85, sigma=6.0)
    if fast_pair is None or slow_pair is None:
        return None
    f_prev, f_cur = fast_pair
    s_prev, s_cur = slow_pair
    if not (f_prev >= s_prev and f_cur < s_cur):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_alma_x10_30_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"ALMA(10) пересекла ALMA(30) вниз (гауссово окно, без EMA: {f_cur:g} < {s_cur:g})",
            f"объём {last.volume / avg_vol:.2f}× к среднему 20д (закрытие ≤40% диапазона)",
        ),
        has_volume_confirm=True,
    )


def _chande_kroll_stop_low_pair(
    bars: Sequence[DailyBar],
    *,
    period: int = 8,
    atr_mult: float = 1.0,
    smooth: int = 7,
) -> tuple[float, float] | None:
    """Return ``(prev_stop_low, cur_stop_low)`` for Chande Kroll Stop (Wilder ATR, zero EMA)."""
    n = len(bars)
    if n < period + smooth + 1 or period <= 1 or smooth < 1:
        return None
    trs = [0.0] * n
    for i in range(1, n):
        trs[i] = _true_range(bars[i], bars[i - 1].close)
    atr = sum(trs[1 : period + 1]) / period
    first_lows: list[float] = []
    for i in range(period, n):
        if i > period:
            atr = (atr * (period - 1) + trs[i]) / period
        ll = min(bars[j].low for j in range(i - period + 1, i + 1))
        first_lows.append(ll + atr_mult * atr)
    if len(first_lows) < smooth + 1:
        return None
    prev_stop = min(first_lows[-(smooth + 1) : -1])
    cur_stop = min(first_lows[-smooth:])
    return (prev_stop, cur_stop)


def detect_swing_cks8_brk_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect close crossing below Chande Kroll Stop(8, 1.0, 7) long-stop with volume >= 1.15x.

    Uses Wilder ATR (zero EMA) and a trailing 120-bar slice for exact live-scanner parity;
    weekends are filtered on TQBR and US equity perps while kept raw on SPBFUT and crypto perps.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 40:
        return None
    sub = fb[-120:]
    last = sub[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(sub, window=20)
    if avg_vol <= 0.0 or last.volume < 1.15 * avg_vol:
        return None
    stop_pair = _chande_kroll_stop_low_pair(sub, period=8, atr_mult=1.0, smooth=7)
    if stop_pair is None:
        return None
    prev_stop, cur_stop = stop_pair
    if not (sub[-2].close >= prev_stop and last.close < cur_stop):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cks8_brk_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Пробой защитного уровня Chande Kroll Stop(8, 1.0, 7) вниз ({cur_stop:g}, Wilder ATR без EMA)",
            f"объём {last.volume / avg_vol:.2f}× к среднему 20д (закрытие ≤40% диапазона)",
        ),
        has_volume_confirm=True,
    )


def _wilder_atr_series(bars: Sequence[DailyBar], period: int) -> list[float | None]:
    """Return Wilder ATR series (pure stdlib, zero EMA)."""
    n = len(bars)
    out: list[float | None] = [None] * n
    if n <= period or period < 1:
        return out
    trs = [0.0] * n
    for i in range(1, n):
        trs[i] = _true_range(bars[i], bars[i - 1].close)
    atr = sum(trs[1 : period + 1]) / period
    out[period] = atr
    for i in range(period + 1, n):
        atr = (atr * (period - 1) + trs[i]) / period
        out[i] = atr
    return out


def detect_swing_svr5_20_lo70_dn_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Schwager Volatility Ratio(5/20) <= 0.70 compression breaking a 10d low down.

    Pure Wilder ATR ratio (zero EMA) on a trailing 120-bar slice for exact live-scanner parity;
    weekends are filtered on TQBR and US equity perps while kept raw on SPBFUT and crypto perps.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 30:
        return None
    sub = fb[-120:]
    last = sub[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    low10 = min(b.low for b in sub[-11:-1])
    if last.close >= low10:
        return None
    atr5 = _wilder_atr_series(sub, 5)
    atr20 = _wilder_atr_series(sub, 20)
    tail_indices = range(len(sub) - 4, len(sub) - 1)
    ratios: list[float] = []
    for k in tail_indices:
        a5 = atr5[k]
        a20 = atr20[k]
        if a5 is None or a20 is None or a20 <= 0.0:
            return None
        ratios.append(a5 / a20)
    min_vr = min(ratios)
    if min_vr > 0.70:
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svr5_20_lo70_dn_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие Schwager Volatility Ratio(5/20) ≤ 0.70 (мин. {min_vr:.2f}, без EMA)",
            f"пробой 10-дневного минимума {low10:g} вниз (закрытие ≤40% диапазона)",
        ),
        has_volume_confirm=False,
    )


def _gann_hilo_dir_pair(bars: Sequence[DailyBar], period: int = 3) -> tuple[int, int] | None:
    """Return ``(prev_dir, cur_dir)`` (+1 bull / -1 bear) for SMA-based Gann HiLo Activator."""
    n = len(bars)
    if n < period + 2 or period < 1:
        return None
    hi_sma: list[float | None] = [None] * n
    lo_sma: list[float | None] = [None] * n
    sum_h = 0.0
    sum_l = 0.0
    for i, bar in enumerate(bars):
        sum_h += bar.high
        sum_l += bar.low
        if i >= period:
            sum_h -= bars[i - period].high
            sum_l -= bars[i - period].low
        if i >= period - 1:
            hi_sma[i] = sum_h / period
            lo_sma[i] = sum_l / period
    cur_dir = 0
    prev_dir = 0
    for i in range(period, n):
        prev_dir = cur_dir
        ph = hi_sma[i - 1]
        pl = lo_sma[i - 1]
        if ph is None or pl is None:
            continue
        c = bars[i].close
        if cur_dir == 0:
            cur_dir = 1 if c >= ph else (-1 if c <= pl else 0)
        elif cur_dir == 1:
            if c < pl:
                cur_dir = -1
        else:
            if c > ph:
                cur_dir = 1
    return (prev_dir, cur_dir)


def detect_swing_gann3_sma50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect bearish Gann HiLo Activator(3) flip below SMA(50) (zero EMA).

    Uses a trailing 120-bar slice for exact live-scanner parity; weekends are filtered
    on TQBR and US equity perps while kept raw on SPBFUT and crypto perps.
    """
    fb = _bars_for_regime_filter(ticker, instrument_id, bars)
    if fb is None or len(fb) < 51:
        return None
    sub = fb[-120:]
    last = sub[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    sma50 = sum(b.close for b in sub[-50:]) / 50.0
    if last.close >= sma50:
        return None
    dir_pair = _gann_hilo_dir_pair(sub, period=3)
    if dir_pair is None or dir_pair != (1, -1):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_gann3_sma50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            "Разворот Gann HiLo Activator(3) вниз (SMA, без EMA)",
            f"цена ниже SMA(50) ({sma50:g}), закрытие ≤40% диапазона",
        ),
        has_volume_confirm=False,
    )


def detect_swing_vcp_adr_crypto_brk_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect 3-step ADR(5 < 10 < 20, ratio <= 0.80) VCP compression breaking a 10d low down.

    Strictly scoped to 24/7 crypto perpetuals/futures (zero EMA, raw bars) on a trailing
    120-bar slice for exact live-scanner parity.
    """
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    if not bars or len(bars) < 22:
        return None
    sub = bars[-120:]
    last = sub[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    low10 = min(b.low for b in sub[-11:-1])
    if last.close >= low10:
        return None
    prior_ranges = [b.high - b.low for b in sub[:-1]]
    adr5 = sum(prior_ranges[-5:]) / 5.0
    adr10 = sum(prior_ranges[-10:]) / 10.0
    adr20 = sum(prior_ranges[-20:]) / 20.0
    if adr20 <= 1e-12 or not (adr5 < adr10 < adr20) or (adr5 / adr20 > 0.80):
        return None
    avg_vol = _avg_prior_volume(sub, window=20)
    if avg_vol <= 0.0 or last.volume < 1.15 * avg_vol:
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vcp_adr_crypto_brk_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"VCP-сжатие ADR(5<10<20, ADR5/ADR20={adr5 / adr20:.2f} ≤ 0.80, без EMA)",
            f"пробой 10-дневного минимума {low10:g} вниз на объёме {last.volume / avg_vol:.2f}× (крипто 24/7)",
        ),
        has_volume_confirm=True,
    )


def _ulcer_index(closes: Sequence[float], period: int = 14) -> float:
    """Compute Peter Martin Ulcer Index over the trailing ``period`` closes (pure stdlib)."""
    if len(closes) < period or period <= 0:
        return 0.0
    win = closes[-period:]
    peak = win[0]
    sq_sum = 0.0
    for c in win:
        if c > peak:
            peak = c
        if peak > 1e-12:
            dd = (c - peak) / peak * 100.0
            sq_sum += dd * dd
    return math.sqrt(sq_sum / period)


def detect_swing_ui14_q3_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Ulcer Index(14) crossing above its 30-day Q3 (75th percentile) below SMA(50).

    Strictly scoped to 24/7 crypto perpetuals/futures (zero EMA, raw bars) on a trailing
    120-bar slice for exact live-scanner parity.
    """
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    if not bars or len(bars) < 52:
        return None
    sub = bars[-120:]
    last = sub[-1]
    prev = sub[-2]
    if _bar_close_pos(last) > 0.40 or last.close >= prev.low:
        return None
    closes = [b.close for b in sub]
    sma50 = _sma(closes[-50:])
    if last.close >= sma50:
        return None
    uis = [_ulcer_index(closes[: len(closes) - k], 14) for k in range(31, -1, -1)]
    hist_now = sorted(uis[-31:-1])
    q3_now = hist_now[min(len(hist_now) - 1, int(0.75 * len(hist_now)))]
    hist_prev = sorted(uis[-32:-2])
    q3_prev = hist_prev[min(len(hist_prev) - 1, int(0.75 * len(hist_prev)))]
    if not (uis[-2] <= q3_prev and uis[-1] > q3_now):
        return None
    atr14 = compute_daily_atr(sub[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ui14_q3_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ulcer Index(14) {uis[-1]:.2f} пробил 30-дневный Q3-уровень ({q3_now:.2f}, без EMA)",
            f"цена ниже SMA(50) ({sma50:g}), пробой мин. пред. дня {prev.low:g}, закрытие ≤40% (крипто 24/7)",
        ),
        has_volume_confirm=False,
    )


def _return_skewness(values: Sequence[float]) -> float:
    """Return population skewness of ``values`` (0.0 when degenerate)."""
    n = len(values)
    if n < 5:
        return 0.0
    mean = sum(values) / n
    var = sum((v - mean) ** 2 for v in values) / n
    if var <= 1e-24:
        return 0.0
    std = math.sqrt(var)
    return sum(((v - mean) / std) ** 3 for v in values) / n


def detect_swing_skew20_neg_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect left-tail negative 20-weekday return skewness (<= -0.70) breakdown below SMA(50).

    Zero EMA, pure statistical asymmetry: filters weekend MOEX micro-sessions inside a trailing
    120-bar raw slice for exact live-scanner parity.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40 or last.close >= prev.low:
        return None
    sma50 = _sma([b.close for b in wb[-50:]])
    if last.close >= sma50:
        return None
    rets = [
        (wb[i].close / wb[i - 1].close - 1.0)
        for i in range(-21, -1)
        if wb[i - 1].close > 0.0
    ]
    if len(rets) < 17:
        return None
    skew20 = _return_skewness(rets)
    if skew20 > -0.70:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_skew20_neg_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Асимметрия доходностей за 20 раб. дн. Skew={skew20:.2f} ≤ −0.70 (левый хвост, без EMA)",
            f"цена ниже SMA(50) ({sma50:g}), пробой мин. пред. дня {prev.low:g}, закрытие ≤40%",
        ),
        has_volume_confirm=False,
    )


def detect_swing_kurt30_hi2_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect excess kurtosis (30 weekday returns >= +2.0) breakdown below SMA(50) (zero EMA).

    Filters low-liquidity weekend sessions internally and uses trailing 120 raw bars
    for exact live-scanner parity.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    closes = [b.close for b in wb]
    cs = closes[-31:]
    rets = [cs[i] / cs[i - 1] - 1.0 for i in range(1, len(cs)) if cs[i - 1] > 0.0]
    if len(rets) < 30:
        return None
    n = len(rets)
    mean = sum(rets) / n
    m2 = sum((r - mean) ** 2 for r in rets) / n
    if m2 <= 1e-12:
        return None
    m4 = sum((r - mean) ** 4 for r in rets) / n
    kurt30 = m4 / (m2 * m2) - 3.0
    if kurt30 < 2.0:
        return None
    sma50 = sum(closes[-50:]) / 50.0
    last = wb[-1]
    prev = wb[-2]
    if not (last.close < sma50 and last.close < prev.low and _bar_close_pos(last) <= 0.40):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_kurt30_hi2_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Эксцесс доходностей за 30 раб. дн. Kurt={kurt30:.2f} ≥ +2.0 (тяжёлые хвосты, без EMA)",
            f"цена ниже SMA(50) ({sma50:g}), пробой мин. пред. дня {prev.low:g}, закрытие ≤40%",
        ),
        has_volume_confirm=False,
    )


def _variance_ratio(closes: Sequence[float], q: int, window: int) -> float | None:
    """Return Lo-MacKinlay Variance Ratio VR(q) over the trailing ``window`` log returns."""
    if len(closes) < window + 1 or window < q + 5:
        return None
    cs = closes[-(window + 1) :]
    if any(c <= 0.0 for c in cs):
        return None
    r1 = [math.log(cs[i] / cs[i - 1]) for i in range(1, len(cs))]
    mu = sum(r1) / len(r1)
    v1 = sum((r - mu) ** 2 for r in r1) / len(r1)
    if v1 <= 1e-12:
        return None
    rq = [math.log(cs[i] / cs[i - q]) for i in range(q, len(cs))]
    return (sum((r - q * mu) ** 2 for r in rq) / (q * len(rq))) / v1


def detect_swing_vr2_10_exp_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Lo-MacKinlay multi-scale variance expansion VR(10,40) > VR(2,40) >= 1.05 below SMA(50).

    Zero EMA, pure econometric variance-scaling persistence: filters low-liquidity weekend
    sessions internally and uses trailing 120 raw bars for exact live-scanner parity.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.close >= prev.low or _bar_close_pos(last) > 0.40:
        return None
    closes = [b.close for b in wb]
    sma50 = sum(closes[-50:]) / 50.0
    if last.close >= sma50:
        return None
    vr2 = _variance_ratio(closes, 2, 40)
    vr10 = _variance_ratio(closes, 10, 40)
    if vr2 is None or vr10 is None or vr10 <= vr2 or vr10 < 1.05:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vr2_10_exp_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность Lo–MacKinlay: VR(10,40)={vr10:.2f} > VR(2,40)={vr2:.2f} и ≥1.05 (без EMA)",
            f"цена ниже SMA(50) ({sma50:g}), пробой мин. пред. дня {prev.low:g}, закрытие ≤40%",
        ),
        has_volume_confirm=False,
    )


def _kaufman_er(closes: Sequence[float], period: int) -> float | None:
    if len(closes) < period + 1 or period <= 0:
        return None
    path = sum(abs(closes[i] - closes[i - 1]) for i in range(len(closes) - period, len(closes)))
    if path <= 1e-12:
        return 0.0
    return abs(closes[-1] - closes[-(period + 1)]) / path


def detect_swing_er28_pb3_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect high Kaufman ER(28) >= 0.35 downtrend 3-day bounce rejection below SMA(50).

    Zero EMA, pure path-efficiency trend continuation: filters low-liquidity weekend
    sessions internally and uses trailing 120 raw bars for exact live-scanner parity.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.close >= prev.low or _bar_close_pos(last) > 0.40:
        return None
    if prev.close <= wb[-4].close:
        return None
    closes = [b.close for b in wb]
    sma50 = sum(closes[-50:]) / 50.0
    if last.close >= sma50:
        return None
    er28 = _kaufman_er(closes, 28)
    if er28 is None or er28 < 0.35:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_er28_pb3_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Эффективность Кауфмана ER(28)={er28:.2f} ≥ 0.35 ниже SMA(50) ({sma50:g}, без EMA)",
            f"отказ 3-дн. отскока, пробой мин. пред. дня {prev.low:g}, закрытие ≤40%",
        ),
        has_volume_confirm=False,
    )


def detect_swing_vsa_hidsup_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect VSA Hidden Supply / Buying Climax short on 24/7 crypto perpetuals.

    Zero EMA, strictly scoped to ``_is_crypto_perp``: below SMA(50), weak close
    (<=35% of range) on >=1.6x 20-day average volume rejecting a 4-day bounce
    (prev.close > close[t-5]). Uses trailing 120 raw bars for live-scanner parity.
    """
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 52:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.35 or prev.close <= wb[-5].close:
        return None
    closes = [b.close for b in wb]
    sma50 = sum(closes[-50:]) / 50.0
    if last.close >= sma50:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 1.6 * avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vsa_hidsup_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"VSA скрытое предложение: объём {vol_ratio:.2f}× SMA₂₀ с закрытием ≤35% (крипто 24/7, без EMA)",
            f"отказ отскока ниже SMA(50) ({sma50:g})",
        ),
        has_volume_confirm=True,
    )


def _parkinson_vol(bars: Sequence[DailyBar], period: int) -> float | None:
    if len(bars) < period or period <= 0:
        return None
    denom = 4.0 * math.log(2.0) * period
    total = 0.0
    for b in bars[-period:]:
        if b.high <= 0.0 or b.low <= 0.0 or b.high < b.low:
            return None
        x = math.log(b.high / b.low)
        total += x * x
    return math.sqrt(total / denom)


def detect_swing_pk5_20_lo75_s50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Parkinson intraday-range compression PK(5)/PK(20) <= 0.75 below SMA(50).

    Zero EMA, pure high-low dispersion estimator: filters low-liquidity weekend
    sessions internally and uses trailing 120 raw bars for exact live-scanner parity.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.close >= prev.low or _bar_close_pos(last) > 0.40:
        return None
    closes = [b.close for b in wb]
    sma50 = sum(closes[-50:]) / 50.0
    if last.close >= sma50:
        return None
    pk5 = _parkinson_vol(wb, 5)
    pk20 = _parkinson_vol(wb, 20)
    if pk5 is None or pk20 is None or pk20 <= 1e-8:
        return None
    pk_ratio = pk5 / pk20
    if pk_ratio > 0.75:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_pk5_20_lo75_s50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие Паркинсона PK(5)/PK(20)={pk_ratio:.2f} ≤ 0.75 ниже SMA(50) ({sma50:g}, без EMA)",
            f"пробой мин. пред. дня {prev.low:g}, закрытие ≤40%",
        ),
        has_volume_confirm=False,
    )


def detect_swing_darvas5_s50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect causal 5-weekday Darvas Box floor breakdown below SMA(50) (zero EMA, zero vol gate).

    The 5-weekday consolidation box ``wb[-6:-1]`` must establish its floor within the first
    two sessions (held >= 4 trading days), span <= 3.0 * ATR(14), and break down with
    ``close < box_low`` and ``close_pos <= 0.40`` beneath ``SMA(50)``. Uses trailing 120 raw
    bars and skips weekend triggers for exact live-scanner parity.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    closes = [b.close for b in wb]
    sma50 = sum(closes[-50:]) / 50.0
    if last.close >= sma50:
        return None
    box = wb[-6:-1]
    box_low = min(b.low for b in box)
    box_high = max(b.high for b in box)
    if box[0].low > box_low and box[1].low > box_low:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    box_width = box_high - box_low
    if box_width > 3.0 * atr14 or last.close >= box_low:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_darvas5_s50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Коробка Дарваса 5 раб. дн. ({box_low:g}–{box_high:g}, {box_width / atr14:.2f} ATR14)",
            f"пол удержан ≥4 дн., пробой вниз ниже SMA(50) ({sma50:g}, без EMA)",
        ),
        has_volume_confirm=False,
    )


def detect_swing_shelf6_dry_s50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect dry-volume 6-weekday flat shelf breakdown below SMA(50) (zero EMA).

    Requires the 6-weekday consolidation box ``wb[-7:-1]`` to stay completely below
    ``SMA(50)`` (``box_high <= sma50``), span ``<= 2.8 * ATR(14)``, and show dry
    participation (mean box volume ``<= 0.90 * avg20_vol``) before breaking down
    ``close < box_low`` with ``close_pos <= 0.40``. Uses trailing 120 raw bars and
    skips weekend triggers for exact live-scanner parity.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    closes = [b.close for b in wb]
    sma50 = sum(closes[-50:]) / 50.0
    if last.close >= sma50:
        return None
    box = wb[-7:-1]
    box_low = min(b.low for b in box)
    box_high = max(b.high for b in box)
    if box_high > sma50 or last.close >= box_low:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    box_width = box_high - box_low
    if box_width > 2.8 * atr14:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    box_vol = sum(b.volume for b in box) / len(box)
    if box_vol > 0.90 * avg_vol:
        return None
    vol_ratio = box_vol / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_shelf6_dry_s50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сухая полка 6 раб. дн. ({box_low:g}–{box_high:g}, {box_width / atr14:.2f} ATR14)",
            f"объём полки {vol_ratio:.2f}× ≤ 0.90× ниже SMA(50) ({sma50:g}, без EMA)",
        ),
        has_volume_confirm=False,
    )


def detect_swing_shelf6_dry_s75_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect dry-volume 6-day flat shelf breakout above SMA(75) on 24/7 crypto perpetuals.

    Zero EMA, strictly scoped to ``_is_crypto_perp``: the 6-day consolidation box
    ``wb[-7:-1]`` sits completely above ``SMA(75)`` (``box_low >= sma75``), spans
    ``<= 2.8 * ATR(14)``, and shows dry participation (mean box volume
    ``<= 0.90 * avg20_vol``) before breaking out ``close > box_high`` with
    ``close_pos >= 0.60``. Uses trailing 120 raw bars for exact live-scanner parity.
    """
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 77:
        return None
    last = wb[-1]
    if _bar_close_pos(last) < 0.60:
        return None
    closes = [b.close for b in wb]
    sma75 = sum(closes[-75:]) / 75.0
    box = wb[-7:-1]
    box_low = min(b.low for b in box)
    box_high = max(b.high for b in box)
    if box_low < sma75 or last.close <= box_high:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    box_width = box_high - box_low
    if box_width > 2.8 * atr14:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    box_vol = sum(b.volume for b in box) / len(box)
    if box_vol > 0.90 * avg_vol:
        return None
    vol_ratio = box_vol / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_shelf6_dry_s75_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сухая полка 6д ({box_low:g}–{box_high:g}, {box_width / atr14:.2f} ATR14)",
            f"объём полки {vol_ratio:.2f}× ≤ 0.90× выше SMA(75) ({sma75:g}, крипто 24/7, без EMA)",
        ),
        has_volume_confirm=False,
    )


def detect_swing_vdu3_dry80_s50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect 3-weekday dry-volume weak bounce breakdown below SMA(50) (zero EMA).

    Requires a 3-weekday bounce ``pb = wb[-4:-1]`` (``pb[-1].close > wb[-5].close``)
    with dry mean volume (``<= 0.80 * avg20_vol``) breaking back below ``wb[-2].low``
    with ``close_pos <= 0.40`` and ``close < SMA(50)``. Uses trailing 120 raw bars
    and skips weekend triggers for exact live-scanner parity.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40 or last.close >= prev.low:
        return None
    closes = [b.close for b in wb]
    sma50 = sum(closes[-50:]) / 50.0
    if last.close >= sma50:
        return None
    pb = wb[-4:-1]
    if pb[-1].close <= wb[-5].close:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    pb_vol = sum(b.volume for b in pb) / len(pb)
    if pb_vol > 0.80 * avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = pb_vol / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vdu3_dry80_s50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сухой 3д микро-отскок (объём {vol_ratio:.2f}× ≤ 0.80×)",
            f"слом минимума пред. дня ниже SMA(50) ({sma50:g}, без EMA)",
        ),
        has_volume_confirm=False,
    )


def detect_swing_clshelf6_dry100_s50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect 6-weekday tight close-body shelf breakdown below SMA(50) (zero EMA).

    Measures consolidation purely via closing prices ``wb[-7:-1]`` (immune to
    intraday wick spikes): ``max(closes) - min(closes) <= 1.50 * ATR(14)``, the
    entire close-body sits at or below ``SMA(50)``, and mean box volume is below
    average (``<= 1.00 * avg20_vol``). Triggers on breakdown below ``min(closes)``
    with ``close_pos <= 0.40``. Uses trailing 120 raw bars and skips weekend
    trigger bars for exact live-scanner parity.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    closes = [b.close for b in wb]
    sma50 = sum(closes[-50:]) / 50.0
    if last.close >= sma50:
        return None
    box = wb[-7:-1]
    box_closes = [b.close for b in box]
    box_low = min(box_closes)
    box_high = max(box_closes)
    if box_high > sma50 or last.close >= box_low:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    box_width = box_high - box_low
    if box_width > 1.50 * atr14:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    box_vol = sum(b.volume for b in box) / len(box)
    if box_vol > avg_vol:
        return None
    vol_ratio = box_vol / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clshelf6_dry100_s50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Узкая полка по закрытиям 6 раб. дн. ({box_low:g}–{box_high:g}, {box_width / atr14:.2f} ATR14)",
            f"объём полки {vol_ratio:.2f}× ≤ 1.00× ниже SMA(50) ({sma50:g}, без EMA)",
        ),
        has_volume_confirm=False,
    )


def _close_body_poc_va(
    bars_slice: Sequence[DailyBar],
    *,
    bins: int = 12,
    va_pct: float = 0.70,
) -> tuple[float, float, float]:
    """Compute volume-weighted close-price histogram (POC, VAL, VAH)."""
    closes = [b.close for b in bars_slice]
    lo = min(closes)
    hi = max(closes)
    if hi <= lo:
        return lo, lo, lo
    step = (hi - lo) / bins
    hist = [0.0] * bins
    for b in bars_slice:
        idx = int((b.close - lo) / step)
        if idx >= bins:
            idx = bins - 1
        hist[idx] += max(b.volume, 1e-9)
    total = sum(hist)
    if total <= 0.0:
        return lo, lo, lo
    poc_idx = max(range(bins), key=lambda k: hist[k])
    left = right = poc_idx
    acc = hist[poc_idx]
    while acc < va_pct * total and (left > 0 or right < bins - 1):
        lv = hist[left - 1] if left > 0 else -1.0
        rv = hist[right + 1] if right < bins - 1 else -1.0
        if lv >= rv:
            left -= 1
            acc += hist[left]
        else:
            right += 1
            acc += hist[right]
    return lo + (poc_idx + 0.5) * step, lo + left * step, lo + (right + 1) * step


def _kendall_tau_time(values: Sequence[float]) -> float:
    """Compute Kendall rank correlation tau between time index and ``values``."""
    n = len(values)
    if n < 2:
        return 0.0
    concordant = 0
    discordant = 0
    for i in range(n):
        yi = values[i]
        for j in range(i + 1, n):
            if values[j] > yi:
                concordant += 1
            elif values[j] < yi:
                discordant += 1
    return (concordant - discordant) / (n * (n - 1) / 2.0)


def detect_swing_cpoc_va20_mig_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect close-body Value Area squeeze breakout with upward POC migration (crypto 24/7).

    Zero EMA, strictly scoped to ``_is_crypto_perp`` on trailing 120 raw bars:
    computes a 12-bin volume-weighted close-price profile over ``wb[-21:-1]`` (70% VA)
    and verifies compressed width (``VAH - VAL <= 2.0 * ATR(14)``), upward POC
    migration versus ``wb[-26:-6]`` (``poc_now > poc_old``), and a fresh close breakout
    above ``VAH`` with ``close_pos >= 0.60``.
    """
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 27:
        return None
    last = wb[-1]
    if _bar_close_pos(last) < 0.60:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    poc_now, val_now, vah_now = _close_body_poc_va(wb[-21:-1], bins=12, va_pct=0.70)
    va_width = vah_now - val_now
    if va_width > 2.0 * atr14:
        return None
    if last.close <= vah_now or wb[-2].close > vah_now:
        return None
    poc_old, _, _ = _close_body_poc_va(wb[-26:-6], bins=12, va_pct=0.70)
    if poc_now <= poc_old:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cpoc_va20_mig_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Close-POC(20) мигрировал вверх ({poc_old:g}→{poc_now:g})",
            f"выход выше сжатой VA(70%) {val_now:g}–{vah_now:g} ({va_width / atr14:.2f} ATR14, крипто 24/7, без EMA)",
        ),
        has_volume_confirm=False,
    )


def detect_swing_kt20_m35_clsh5_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Kendall tau(20) <= -0.35 downtrend with 5-bar close-body shelf breakdown.

    Zero EMA, zero SMA(50), zero volume filter: uses trailing 120 raw bars so
    FORTS futures (``SPBFUT``) preserve exact bar structure while MOEX equities
    with weekend sessions stay safely filtered in shadow audit. Requires a tight
    5-bar close-body box ``wb[-6:-1]`` (``max(close) - min(close) <= 1.50 * ATR(14)``),
    monotonic downtrend ``kendall_tau(closes[-20:]) <= -0.35``, and breakdown close
    below ``min(close)`` with ``close_pos <= 0.40``.
    """
    wb = bars[-120:]
    if len(wb) < 22:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    box = wb[-6:-1]
    box_closes = [b.close for b in box]
    box_low = min(box_closes)
    box_high = max(box_closes)
    if last.close >= box_low:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    box_width = box_high - box_low
    if box_width > 1.50 * atr14:
        return None
    tau = _kendall_tau_time([b.close for b in wb[-20:]])
    if tau > -0.35:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_kt20_m35_clsh5_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ранговый тренд Kendall τ(20)={tau:+.2f} ≤ −0.35",
            f"пробой узкой 5д полки закрытий ({box_low:g}–{box_high:g}, {box_width / atr14:.2f} ATR14, без EMA)",
        ),
        has_volume_confirm=False,
    )


def detect_swing_fib50_fail_d90_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect failed 50% retracement of a 20-weekday down-leg with dry 3-day bounce.

    Zero EMA, zero SMA(50): uses trailing 120 raw bars filtered to weekdays and
    skips weekend trigger bars for exact live-scanner parity. Requires the 20d
    close-high to precede the 20d close-low (prior down-leg), the last 4 closes
    ``wb[-5:-1]`` to stay at or below the 50% midpoint ``lo + 0.50 * (hi - lo)``
    while above ``lo``, mean 3-day volume ``wb[-4:-1] <= 0.90 * avg20_vol``, and
    a breakdown close below ``prev.low`` with ``close_pos <= 0.40``.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 23:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40 or last.close >= prev.low:
        return None
    closes = [b.close for b in wb[-21:-1]]
    hi_idx = max(range(len(closes)), key=lambda k: closes[k])
    lo_idx = min(range(len(closes)), key=lambda k: closes[k])
    if hi_idx >= lo_idx or closes[hi_idx] <= closes[lo_idx]:
        return None
    mid50 = closes[lo_idx] + 0.50 * (closes[hi_idx] - closes[lo_idx])
    if max(closes[-4:]) > mid50 or closes[-1] <= closes[lo_idx]:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    bnc_vol = sum(b.volume for b in wb[-4:-1]) / 3.0
    if bnc_vol > 0.90 * avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_fib50_fail_d90_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Неудачный отскок ≤50% от 20д снижения ({closes[hi_idx]:g}→{closes[lo_idx]:g}, потолок {mid50:g})",
            f"сухой объём отскока {bnc_vol / avg_vol:.2f}× ≤ 0.90×, пробой мин. {prev.low:g} (без EMA)",
        ),
        has_volume_confirm=False,
    )


def detect_swing_cpoc_va20_dn_l8_kt35_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect close-body VA(70%) squeeze breakdown with downward POC migration & Kendall tau(20).

    Zero EMA, zero SMA(50): uses trailing 120 raw bars filtered to weekdays and
    skips weekend trigger bars for exact live-scanner parity. Computes a 12-bin
    volume-weighted close-price histogram over ``wb[-21:-1]`` (70% VA) and
    requires compressed width ``VAH - VAL <= 2.0 * ATR(14)``, downward POC
    migration versus ``wb[-29:-9]`` (``poc_now < poc_old``), monotonic downtrend
    ``kendall_tau(closes[-20:]) <= -0.35``, and fresh close breakdown below
    ``VAL`` with ``close_pos <= 0.40``.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 30:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    poc_now, val_now, vah_now = _close_body_poc_va(wb[-21:-1], bins=12, va_pct=0.70)
    va_width = vah_now - val_now
    if va_width > 2.0 * atr14:
        return None
    if last.close >= val_now or wb[-2].close < val_now:
        return None
    poc_old, _, _ = _close_body_poc_va(wb[-29:-9], bins=12, va_pct=0.70)
    if poc_now >= poc_old:
        return None
    tau = _kendall_tau_time([b.close for b in wb[-20:]])
    if tau > -0.35:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cpoc_va20_dn_l8_kt35_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Close-POC(20) мигрировал вниз vs lag=8 ({poc_old:g}→{poc_now:g}), τ(20)={tau:+.2f} ≤ −0.35",
            f"пробой ниже сжатой VA(70%) {val_now:g}–{vah_now:g} ({va_width / atr14:.2f} ATR14, без EMA)",
        ),
        has_volume_confirm=False,
    )


def _close_pivots(closes: Sequence[float], *, wing: int = 2, kind: str = "low") -> list[tuple[int, float]]:
    out: list[tuple[int, float]] = []
    for idx in range(wing, len(closes) - wing):
        val = closes[idx]
        neighbors = [closes[j] for j in range(idx - wing, idx + wing + 1) if j != idx]
        if kind == "low":
            if all(val <= x for x in neighbors) and any(val < x for x in neighbors):
                out.append((idx, val))
        elif all(val >= x for x in neighbors) and any(val > x for x in neighbors):
            out.append((idx, val))
    return out


def detect_swing_wbot_neck_dry_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect classical W-shaped double bottom on closing prices with dry 2nd bottom volume.

    Zero EMA, zero SMA(50): uses trailing 120 raw bars filtered to weekdays and
    skips weekend trigger bars for exact live-scanner parity. Requires two close
    lows (``wing=2``) inside ``wb[-46:-1]`` separated by 5..30 weekdays within
    ``0.8 * ATR(14)``, intermediate close neckline at least ``1.2 * ATR(14)``
    above the higher bottom, non-expanding 3-bar volume at the 2nd bottom
    (``v2 <= v1``), and fresh close breakout above the neckline with
    ``close_pos >= 0.60``.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 48:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) < 0.60:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    sub = wb[-46:-1]
    cs = [b.close for b in sub]
    bots = _close_pivots(cs, wing=2, kind="low")
    if len(bots) < 2:
        return None
    i2, c2 = bots[-1]
    i1, c1 = bots[-2]
    if not (5 <= i2 - i1 <= 30):
        return None
    if abs(c2 - c1) > 0.8 * atr14:
        return None
    neck = max(cs[i1 + 1 : i2])
    if neck - max(c1, c2) < 1.2 * atr14:
        return None
    if last.close <= neck or prev.close > neck:
        return None
    v1 = sum(sub[j].volume for j in range(max(0, i1 - 1), min(len(sub), i1 + 2))) / 3.0
    v2 = sum(sub[j].volume for j in range(max(0, i2 - 1), min(len(sub), i2 + 2))) / 3.0
    if v1 <= 0.0 or v2 > v1:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_wbot_neck_dry_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"W-дно по закрытиям ({c1:g}/{c2:g}, зазор {i2 - i1} раб. дн.), сухой 2-й тест ({v2 / v1:.2f}× ≤ 1.00×)",
            f"пробой линии шеи {neck:g} вверх (глубина {(neck - max(c1, c2)) / atr14:.2f} ATR14, без EMA)",
        ),
        has_volume_confirm=False,
    )


def detect_swing_hvcoil5_lh_s50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect high-volume 5-weekday distribution close-coil breakdown with lower highs below SMA(50).

    Zero EMA, orthogonal to dry-volume shelves by requiring elevated 5-day mean
    box volume (``> 1.00 * avg20_vol``). Uses trailing 120 raw bars filtered to
    weekdays and skips weekend trigger bars for exact live-scanner parity.
    Requires ``close < SMA(50)``, descending 10-day close highs
    (``max(wb[-11:-6]) < max(wb[-21:-11])``), tight 5-day close range
    ``<= 1.50 * ATR(14)``, and fresh breakdown below ``min(close)`` of the coil
    with ``close_pos <= 0.40``.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    s50 = _sma([b.close for b in wb[-50:]])
    if last.close >= s50:
        return None
    box = wb[-6:-1]
    bcs = [b.close for b in box]
    box_low = min(bcs)
    if last.close >= box_low:
        return None
    if max(b.close for b in wb[-11:-6]) >= max(b.close for b in wb[-21:-11]):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    box_width = max(bcs) - box_low
    if box_width > 1.50 * atr14:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    box_vol = sum(b.volume for b in box) / 5.0
    if box_vol <= avg_vol:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_hvcoil5_lh_s50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Распределительная 5д полка закрытий ({box_low:g}–{max(bcs):g}, {box_width / atr14:.2f} ATR14) на повышенном объёме {box_vol / avg_vol:.2f}× > 1.00×",
            f"ниже SMA(50) {s50:g} с понижающимися 10д хаями (без EMA)",
        ),
        has_volume_confirm=False,
    )


def detect_swing_hv_bnc2_trig120_s50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect high-volume breakdown after a 2-weekday bounce below SMA(50).

    Zero EMA, orthogonal counterweight to dry-bounce ``swing_vdu3_dry80_s50_short``.
    Uses trailing 120 raw bars filtered to weekdays and skips weekend trigger bars
    for exact live-scanner parity. Requires ``close < SMA(50)``, 2-weekday bounce
    (``wb[-2].close > wb[-4].close``), fresh break ``close < prev.low`` with
    ``close_pos <= 0.40``, and elevated breakdown volume ``>= 1.20 * avg20_vol``.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40 or last.close >= prev.low:
        return None
    s50 = _sma([b.close for b in wb[-50:]])
    if last.close >= s50:
        return None
    if prev.close <= wb[-4].close:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_hv_bnc2_trig120_s50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Отказ 2-дневного отскока ({wb[-4].close:g}→{prev.close:g}) ниже SMA(50) {s50:g}",
            f"слом минимума {prev.low:g} на повышенном объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_hv_brk5_v18_s50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect high-volume impulse breakdown below 5-weekday closing low below SMA(50).

    Zero EMA: uses trailing 120 raw bars filtered to weekdays and skips weekend
    trigger bars for exact live-scanner parity. Requires ``close < SMA(50)``,
    ``close < min(close[-6:-1])``, ``close_pos <= 0.35``, and breakdown volume
    surge ``>= 1.80 * avg20_vol``.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.35:
        return None
    s50 = _sma([b.close for b in wb[-50:]])
    if last.close >= s50:
        return None
    low5 = min(b.close for b in wb[-6:-1])
    if last.close >= low5:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_hv_brk5_v18_s50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Импульсный пробой 5д минимума закрытий {low5:g} ниже SMA(50) {s50:g}",
            f"всплеск объёма {vol_ratio:.2f}× ≥ 1.80× и слабое закрытие (без EMA)",
        ),
        has_volume_confirm=True,
    )


def _close_pivots_strict_left(
    closes: Sequence[float],
    *,
    wing: int = 2,
    kind: str = "high",
) -> list[tuple[int, float]]:
    out: list[tuple[int, float]] = []
    n = len(closes)
    for idx in range(wing, n - wing):
        val = closes[idx]
        if kind == "high":
            if all(val > closes[j] for j in range(idx - wing, idx)) and all(
                val >= closes[j] for j in range(idx + 1, idx + wing + 1)
            ):
                out.append((idx, val))
        elif all(val < closes[j] for j in range(idx - wing, idx)) and all(
            val <= closes[j] for j in range(idx + 1, idx + wing + 1)
        ):
            out.append((idx, val))
    return out


def detect_swing_tfp_cl_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Bulkowski Three Falling Peaks on closing prices with high-volume breakdown.

    Zero EMA, zero SMA(50): uses trailing 120 raw bars filtered to weekdays and
    skips weekend trigger bars for exact live-scanner parity. Requires three
    strictly descending closing peaks (``wing=2``) inside ``wb[-50:-1]`` with
    ``i3 - i1 <= 42``, ``len(win) - 1 - i3 <= 12``, adjacent peak gaps ``>= 4``,
    minimum height ``c3 - brk >= 0.8 * ATR(14)``, fresh close breakdown below
    the intervening closing trough ``brk``, ``close_pos <= 0.40``, and volume
    surge ``>= 1.20 * avg20_vol``.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    win = wb[-50:-1]
    closes = [b.close for b in win]
    pivs = _close_pivots_strict_left(closes, wing=2, kind="high")
    if len(pivs) < 3:
        return None
    (i1, c1), (i2, c2), (i3, c3) = pivs[-3], pivs[-2], pivs[-1]
    if i3 - i1 > 42 or (len(win) - 1 - i3) > 12 or (i2 - i1) < 4 or (i3 - i2) < 4:
        return None
    if not (c1 > c2 > c3):
        return None
    brk = min(closes[i1 : i3 + 1])
    if (c3 - brk) < 0.8 * atr14:
        return None
    if not (prev.close >= brk and last.close < brk):
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_tfp_cl_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Три снижающихся пика закрытий ({c1:g} > {c2:g} > {c3:g})",
            f"пробой уровня поддержки {brk:g} на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_dtri_cl_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Bulkowski Descending Triangle on closing prices with high-volume breakdown.

    Zero EMA, zero SMA(50): uses trailing 120 raw bars filtered to weekdays and
    skips weekend trigger bars for exact live-scanner parity. Inside
    ``wb[-46:-1]``, requires two closing highs (``wing=2``, gap ``>= 5``) with
    ``h2.close < h1.close - 0.3 * ATR(14)``, two closing lows (gap ``>= 5``)
    within ``0.8 * ATR(14)``, span ``<= 40``, pattern height
    ``h2.close - sup >= 1.0 * ATR(14)``, fresh close breakdown below support
    ``sup``, ``close_pos <= 0.40``, and volume surge ``>= 1.20 * avg20_vol``.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    win = wb[-46:-1]
    closes = [b.close for b in win]
    hs = _close_pivots_strict_left(closes, wing=2, kind="high")
    ls = _close_pivots_strict_left(closes, wing=2, kind="low")
    if len(hs) < 2 or len(ls) < 2:
        return None
    (h1, hc1), (h2, hc2) = hs[-2], hs[-1]
    (l1, lc1), (l2, lc2) = ls[-2], ls[-1]
    if (h2 - h1) < 5 or (l2 - l1) < 5 or (max(h2, l2) - min(h1, l1)) > 40:
        return None
    if hc2 >= hc1 - 0.3 * atr14:
        return None
    if abs(lc2 - lc1) > 0.8 * atr14:
        return None
    sup = min(lc1, lc2)
    if (hc2 - sup) < 1.0 * atr14:
        return None
    if not (prev.close >= sup and last.close < sup):
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_dtri_cl_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Нисходящий треугольник по закрытиям (LH {hc1:g}→{hc2:g}, поддержка {sup:g})",
            f"пробой поддержки на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_mmd_cl_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Bulkowski Measured Move Down on closing prices with high-volume breakdown.

    Zero EMA, zero SMA(50): uses trailing 120 raw bars filtered to weekdays and
    skips weekend trigger bars for exact live-scanner parity. Inside
    ``wb[-45:-1]``, finds ``A(high) -> B(low) -> C(high)`` closing pivots
    (``wing=2`` strict-left), requiring ``A - B >= 2.0 * ATR(14)``,
    ``C - A <= 38``, ``len(win) - 1 - C <= 12``, corrective retracement
    ``0.25 <= (C - B) / (A - B) <= 0.75``, fresh close breakdown below ``B``,
    ``close_pos <= 0.40``, and volume surge ``>= 1.20 * avg20_vol``.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    win = wb[-45:-1]
    closes = [b.close for b in win]
    hs = _close_pivots_strict_left(closes, wing=2, kind="high")
    ls = _close_pivots_strict_left(closes, wing=2, kind="low")
    if len(hs) < 2 or not ls:
        return None
    c_idx, c_val = hs[-1]
    b_cands = [p for p in ls if p[0] < c_idx - 2]
    if not b_cands:
        return None
    b_idx, b_val = b_cands[-1]
    a_cands = [p for p in hs if p[0] < b_idx - 2]
    if not a_cands:
        return None
    a_idx, a_val = max(a_cands, key=lambda x: x[1])
    leg = a_val - b_val
    if leg < 2.0 * atr14 or (c_idx - a_idx) > 38 or (len(win) - 1 - c_idx) > 12:
        return None
    ret = (c_val - b_val) / leg
    if not (0.25 <= ret <= 0.75):
        return None
    if not (prev.close >= b_val and last.close < b_val):
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_mmd_cl_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Measured Move Down по закрытиям (A={a_val:g}→B={b_val:g}→C={c_val:g}, откат {ret:.0%})",
            f"пробой B на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_obv_div_hv120_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA OBV bullish divergence with high-volume 5d breakout (crypto 24/7 LONG).

    Strictly scoped to ``_is_crypto_perp`` on trailing 120 raw daily bars.
    Inside ``wb[-36:-1]``, finds the last two closing lows (``wing=2``
    strict-left) separated by ``>= 4`` bars with the second low ``<= 10`` bars
    ago, price low ``c2 <= c1 + 0.30 * ATR(14)``, and rising cumulative OBV
    (``obv[i2] > obv[i1]``). Requires fresh 5-bar closing breakout,
    ``close_pos >= 0.60``, and volume surge ``>= 1.20 * avg20_vol``.
    """
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 45:
        return None
    last = wb[-1]
    if _bar_close_pos(last) < 0.60:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    obv = _obv_series(wb, lookback=len(wb) - 1)
    win = wb[-36:-1]
    owin = obv[-36:-1]
    closes = [b.close for b in win]
    ls = _close_pivots_strict_left(closes, wing=2, kind="low")
    if len(ls) < 2:
        return None
    (i1, c1), (i2, c2) = ls[-2], ls[-1]
    if (i2 - i1) < 4 or (len(win) - 1 - i2) > 10:
        return None
    if not (c2 <= c1 + 0.30 * atr14 and owin[i2] > owin[i1]):
        return None
    hi5 = max(b.close for b in wb[-6:-1])
    if not (wb[-2].close <= hi5 and last.close > hi5):
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_obv_div_hv120_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Бычья дивергенция OBV (минимумы закрытий {c1:g}→{c2:g} при росте OBV)",
            f"пробой 5д макс. закрытий {hi5:g} на объёме {vol_ratio:.2f}× ≥ 1.20× (крипто 24/7, без EMA)",
        ),
        has_volume_confirm=True,
    )


def _mfi_series(bars: Sequence[DailyBar], period: int = 14) -> list[float | None]:
    n = len(bars)
    out: list[float | None] = [None] * n
    tp = [(b.high + b.low + b.close) / 3.0 for b in bars]
    pos = [0.0] * n
    neg = [0.0] * n
    for i in range(1, n):
        rmf = tp[i] * bars[i].volume
        if tp[i] > tp[i - 1]:
            pos[i] = rmf
        elif tp[i] < tp[i - 1]:
            neg[i] = rmf
    for i in range(period, n):
        sp_ = sum(pos[i - period + 1 : i + 1])
        sn_ = sum(neg[i - period + 1 : i + 1])
        if sp_ + sn_ <= 0.0:
            out[i] = 50.0
        elif sn_ <= 0.0:
            out[i] = 100.0
        else:
            out[i] = 100.0 - 100.0 / (1.0 + sp_ / sn_)
    return out


def _close_iqr(values: Sequence[float]) -> float:
    s = sorted(values)
    n = len(s)
    if n < 4:
        return 0.0
    return s[(3 * n) // 4] - s[n // 4]


def detect_swing_iqr10_mfi14_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect close-only IQR(10) compression + falling MFI(14)<45 breakdown on HV>=1.20x.

    Zero EMA, zero SMA(50). Uses raw 24/7 trailing 120 bars for ``_is_crypto_perp`` and
    weekday-filtered trailing 120 bars (skipping weekend triggers) for MOEX. Excludes
    ``_is_us_equity_perp`` because 2y US equity tests were negative (-1.07%).
    Requires ``IQR(close[-11:-1]) <= 1.0 * ATR(14)``, ``MFI(14) < 45`` and falling,
    fresh 5-bar closing breakdown, ``close_pos <= 0.40``, and ``volume >= 1.20 * avg20_vol``.
    """
    if _is_us_equity_perp(ticker, instrument_id):
        return None
    if _is_crypto_perp(ticker, instrument_id):
        wb = bars[-120:]
    else:
        if not bars or bars[-1].ts.weekday() >= 5:
            return None
        wb = _weekday_bars(bars[-120:])
    if len(wb) < 40:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    iqr_val = _close_iqr([b.close for b in wb[-11:-1]])
    if iqr_val > 1.0 * atr14:
        return None
    mfi = _mfi_series(wb[-26:], period=14)
    mfi_now = mfi[-1]
    mfi_prev = mfi[-2]
    if mfi_now is None or mfi_prev is None or not (mfi_now < 45.0 and mfi_now < mfi_prev):
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if not (prev.close >= lo5 and last.close < lo5):
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_iqr10_mfi14_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие IQR(10) закрытий ({iqr_val / atr14:.2f} ATR14 ≤ 1.00)",
            f"MFI(14)={mfi_now:.1f} < 45 и снижается ({mfi_prev:.1f}→{mfi_now:.1f})",
            f"пробой 5д мин. {lo5:g} на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_rect_bot_hv120_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Bulkowski close-only Rectangle upside breakout on HV>=1.20x (LONG).

    Zero EMA, zero SMA(50). Uses raw 24/7 trailing 120 bars for ``_is_crypto_perp`` and
    weekday-filtered trailing 120 bars (skipping weekend triggers) for non-crypto classes.
    Inside ``wb[-36:-1]``, requires two strict-left closing pivot highs within
    ``0.8 * ATR(14)`` and two closing pivot lows within ``0.8 * ATR(14)`` (each pair
    ``>= 5`` bars apart), channel height in ``[1.2, 4.5] * ATR(14)``, fresh breakout above
    the upper boundary, ``close_pos >= 0.60``, and ``volume >= 1.20 * avg20_vol``.
    """
    if _is_crypto_perp(ticker, instrument_id):
        wb = bars[-120:]
    else:
        if not bars or bars[-1].ts.weekday() >= 5:
            return None
        wb = _weekday_bars(bars[-120:])
    if len(wb) < 50:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) < 0.60:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    win = wb[-36:-1]
    closes = [b.close for b in win]
    hs = _close_pivots_strict_left(closes, wing=2, kind="high")
    ls = _close_pivots_strict_left(closes, wing=2, kind="low")
    if len(hs) < 2 or len(ls) < 2:
        return None
    h1, h2 = hs[-2][1], hs[-1][1]
    l1, l2 = ls[-2][1], ls[-1][1]
    if abs(h1 - h2) > 0.8 * atr14 or abs(l1 - l2) > 0.8 * atr14:
        return None
    top = max(h1, h2)
    bot = min(l1, l2)
    width = top - bot
    if not (1.2 * atr14 <= width <= 4.5 * atr14):
        return None
    if (hs[-1][0] - hs[-2][0]) < 5 or (ls[-1][0] - ls[-2][0]) < 5:
        return None
    if not (prev.close <= top and last.close > top):
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rect_bot_hv120_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Прямоугольник по закрытиям ({bot:g}–{top:g}, ширина {width / atr14:.2f} ATR14)",
            f"пробой верхней границы на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def _close_mad(values: Sequence[float]) -> float:
    """Return median absolute deviation of ``values`` around their median."""
    n = len(values)
    if n < 2:
        return 0.0
    s = sorted(values)
    mid = n // 2
    med = s[mid] if n % 2 == 1 else 0.5 * (s[mid - 1] + s[mid])
    devs = sorted(abs(v - med) for v in values)
    return devs[mid] if n % 2 == 1 else 0.5 * (devs[mid - 1] + devs[mid])


def _cmf_series(bars: Sequence[DailyBar], period: int = 20) -> list[float | None]:
    """Return rolling Chaikin Money Flow series over ``bars``."""
    n = len(bars)
    out: list[float | None] = [None] * n
    mfv = [0.0] * n
    vols = [max(0.0, b.volume) for b in bars]
    for i, b in enumerate(bars):
        rng = b.high - b.low
        if rng > 0.0:
            mfv[i] = (((b.close - b.low) - (b.high - b.close)) / rng) * vols[i]
    for i in range(period - 1, n):
        sv = sum(vols[i - period + 1 : i + 1])
        out[i] = (sum(mfv[i - period + 1 : i + 1]) / sv) if sv > 0.0 else 0.0
    return out


def detect_swing_mad10_cmf20_m05_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect close-only MAD(10) compression + falling CMF(20)<-0.05 breakdown on HV>=1.20x.

    Zero EMA, zero SMA(50), zero MFI. Uses raw 24/7 trailing 120 bars for
    ``_is_crypto_perp`` and weekday-filtered trailing 120 bars (skipping weekend
    triggers) for MOEX. Excludes ``_is_us_equity_perp`` because 2y US equity
    tests were negative (-1.21%). Requires ``MAD(close[-11:-1]) <= 0.65 * ATR(14)``,
    ``CMF(20) < -0.05`` and falling, fresh 5-bar closing breakdown,
    ``close_pos <= 0.40``, and ``volume >= 1.20 * avg20_vol``.
    """
    if _is_us_equity_perp(ticker, instrument_id):
        return None
    if _is_crypto_perp(ticker, instrument_id):
        wb = bars[-120:]
    else:
        if not bars or bars[-1].ts.weekday() >= 5:
            return None
        wb = _weekday_bars(bars[-120:])
    if len(wb) < 42:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    mad_val = _close_mad([b.close for b in wb[-11:-1]])
    if mad_val > 0.65 * atr14:
        return None
    cmf = _cmf_series(wb[-25:], period=20)
    cmf_now = cmf[-1]
    cmf_prev = cmf[-2]
    if cmf_now is None or cmf_prev is None or not (cmf_now < -0.05 and cmf_now < cmf_prev):
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if not (prev.close >= lo5 and last.close < lo5):
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_mad10_cmf20_m05_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие MAD(10) закрытий ({mad_val / atr14:.2f} ATR14 ≤ 0.65)",
            f"CMF(20)={cmf_now:+.2f} < −0.05 и снижается ({cmf_prev:+.2f}→{cmf_now:+.2f})",
            f"пробой 5д мин. {lo5:g} на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_rect_top_tol06_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Bulkowski tight close-only Rectangle downside breakdown (any volume).

    Zero EMA, zero SMA(50), no breakout volume surge filter (consistent with
    Bulkowski's finding that closing confirmation outside horizontal bounds
    matters more than breakout volume). Uses weekday-filtered trailing 120 bars
    (skipping weekend triggers). Inside ``wb[-36:-1]``, requires two strict-left
    closing pivot highs within ``0.6 * ATR(14)`` and two closing pivot lows
    within ``0.6 * ATR(14)`` (each pair ``>= 5`` bars apart), channel height in
    ``[1.2, 4.5] * ATR(14)``, fresh breakdown below the lower boundary, and
    ``close_pos <= 0.40``.
    """
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 51:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    win = wb[-36:-1]
    closes = [b.close for b in win]
    hs = _close_pivots_strict_left(closes, wing=2, kind="high")
    ls = _close_pivots_strict_left(closes, wing=2, kind="low")
    if len(hs) < 2 or len(ls) < 2:
        return None
    h1, h2 = hs[-2][1], hs[-1][1]
    l1, l2 = ls[-2][1], ls[-1][1]
    if abs(h1 - h2) > 0.6 * atr14 or abs(l1 - l2) > 0.6 * atr14:
        return None
    top = max(h1, h2)
    bot = min(l1, l2)
    width = top - bot
    if not (1.2 * atr14 <= width <= 4.5 * atr14):
        return None
    if (hs[-1][0] - hs[-2][0]) < 5 or (ls[-1][0] - ls[-2][0]) < 5:
        return None
    if not (prev.close >= bot and last.close < bot):
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rect_top_tol06_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Узкий прямоугольник по закрытиям ({bot:g}–{top:g}, допуск 0.6 ATR14)",
            f"пробой нижней границы {bot:g} с закрытием в нижней зоне (без EMA/HV)",
        ),
        has_volume_confirm=False,
    )


def _volume_weighted_roc(bars: Sequence[DailyBar], period: int = 10) -> float | None:
    """Return volume-weighted percentage return over the trailing ``period`` bars."""
    if len(bars) < period + 1:
        return None
    sub = bars[-(period + 1) :]
    num = 0.0
    den = 0.0
    for i in range(1, len(sub)):
        prev_close = sub[i - 1].close
        vol = sub[i].volume
        if prev_close > 0.0 and vol > 0.0:
            num += ((sub[i].close / prev_close) - 1.0) * vol
            den += vol
    if den <= 0.0:
        return 0.0
    return 100.0 * num / den


def detect_swing_mad10_dim_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect close-only MAD(10) compression + Wilder DI->DI+ breakdown on HV>=1.20x (MOEX only).

    Zero EMA, zero SMA(50), zero CMF, zero MFI, zero IQR. Excludes crypto and US equity
    perpetuals because crypto OOS unique trades vs AP_117 were negative (-2.08%) and 2y
    US equities were negative (-1.35%). Uses weekday-filtered trailing 120 bars (skipping
    weekend triggers). Requires ``MAD(close[-11:-1]) <= 0.65 * ATR(14)``, Wilder
    ``DI-(14) > DI+(14)``, fresh 5-bar closing breakdown, ``close_pos <= 0.40``, and
    ``volume >= 1.20 * avg20_vol``.
    """
    if _is_crypto_perp(ticker, instrument_id) or _is_us_equity_perp(ticker, instrument_id):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 50:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    mad_val = _close_mad([b.close for b in wb[-11:-1]])
    if mad_val > 0.65 * atr14:
        return None
    adx_series = _wilder_adx_di(wb[-50:], period=14)
    if not adx_series:
        return None
    _, plus_di, minus_di = adx_series[-1]
    if minus_di <= plus_di:
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if not (prev.close >= lo5 and last.close < lo5):
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_mad10_dim_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие MAD(10) закрытий ({mad_val / atr14:.2f} ATR14 ≤ 0.65)",
            f"Wilder −DI ({minus_di:.1f}) > +DI ({plus_di:.1f})",
            f"пробой 5д мин. {lo5:g} на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_vwroc10_dn_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect volume-weighted ROC(10) cross below -0.3% + 5d close breakdown on HV>=1.20x (TQBR).

    Zero EMA, zero SMA(50), zero MAD, zero IQR, zero CMF/MFI. Restricted to ``TQBR``
    because ``SPBFUT`` (-0.165%), ``OKX_EQ`` (-0.112%), ``YF_EQ`` (-0.845%), and
    ``OKX_3Y`` unique trades (-4.32%) failed validation. Uses weekday-filtered trailing
    120 bars (skipping weekend triggers). Requires fresh cross of ``VW-ROC(10)`` below
    ``-0.3%``, close below the prior 5-bar closing low, ``close_pos <= 0.40``, and
    ``volume >= 1.20 * avg20_vol``.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 40:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vw_prev = _volume_weighted_roc(wb[:-1], period=10)
    vw_now = _volume_weighted_roc(wb, period=10)
    if vw_prev is None or vw_now is None or not (vw_prev >= -0.3 and vw_now < -0.3):
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if last.close >= lo5:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vwroc10_dn_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Объёмный VW-ROC(10) пробил −0.3% вниз ({vw_prev:+.2f}%→{vw_now:+.2f}%)",
            f"пробой 5д мин. закрытий {lo5:g} на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def _aroon_up_dn(bars: Sequence[DailyBar], period: int = 20) -> tuple[float, float] | None:
    """Return ``(aroon_up, aroon_down)`` on ``[0, 100]`` over the trailing ``period + 1`` bars."""
    if len(bars) < period + 1:
        return None
    win = bars[-(period + 1) :]
    hi_idx = max(range(len(win)), key=lambda k: win[k].high)
    lo_idx = min(range(len(win)), key=lambda k: win[k].low)
    scale = 100.0 / float(period)
    return hi_idx * scale, lo_idx * scale


def detect_swing_crr15_comp_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect close-only 5d range compression -> 1.50x expansion breakdown on HV>=1.20x (crypto 24/7).

    Zero EMA, zero SMA(50), zero oscillators. Restricted strictly to ``_is_crypto_perp``
    on raw 24/7 trailing 120 bars because ``TQBR`` outside ``mad10_dim_hv120_short`` was
    flat (n=104, +0.03%), ``SPBFUT`` was flat (+0.003%), and US equity perpetuals failed
    OOS/train validation. Requires prior 5-bar mean ``|close_t - close_{t-1}|`` to be
    ``<= 0.75 * avg20(|dc|)``, current bar ``|dc| >= 1.50 * avg20(|dc|)``, fresh 5-bar
    closing breakdown, ``close_pos <= 0.40``, and ``volume >= 1.20 * avg20_vol``.
    """
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 28:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    rngs = [abs(wb[j].close - wb[j - 1].close) for j in range(-21, -1)]
    avg_r = sum(rngs) / 20.0
    if avg_r <= 0.0:
        return None
    exp_ratio = abs(last.close - prev.close) / avg_r
    if exp_ratio < 1.50:
        return None
    comp_ratio = (sum(rngs[-5:]) / 5.0) / avg_r
    if comp_ratio > 0.75:
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if not (prev.close >= lo5 and last.close < lo5):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_crr15_comp_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Close-only сжатие 5д ({comp_ratio:.2f}× ≤ 0.75× avg20|Δc|)",
            f"расширение {exp_ratio:.2f}× ≥ 1.50× и пробой 5д мин. {lo5:g}",
            f"объём {vol_ratio:.2f}× ≥ 1.20× (крипто 24/7, без EMA/осцилляторов)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_aroon20_dn_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Aroon(20) bearish regime (Dn>=80, Up<=30) + 5d close breakdown on HV>=1.20x (SPBFUT).

    Zero EMA, zero SMA(50), zero MAD/IQR/CMF/MFI. Restricted to ``SPBFUT`` because
    ``TQBR`` overlapped 90% with ``AP_120`` (unique n=80, -1.77%, dSR=-0.026) and
    ``SPBDMFUT`` failed 2024/EQ/YFE validation. Uses weekday-filtered trailing 120 bars
    (skipping weekend triggers). Requires ``AroonDn(20) >= 80``, ``AroonUp(20) <= 30``,
    ``close < lo5``, ``close_pos <= 0.40``, and ``volume >= 1.20 * avg20_vol``.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 28:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if last.close >= lo5:
        return None
    ar = _aroon_up_dn(wb, period=20)
    if ar is None:
        return None
    ar_up, ar_dn = ar
    if not (ar_dn >= 80.0 and ar_up <= 30.0):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_aroon20_dn_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Aroon(20): Down={ar_dn:.0f} ≥ 80, Up={ar_up:.0f} ≤ 30",
            f"пробой 5д мин. закрытий {lo5:g} на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def _chande_cmo_at(closes: Sequence[float], idx: int, period: int = 20) -> float | None:
    """Return unsmoothed Chande Momentum Oscillator CMO(period) at ``idx`` on ``[-100, 100]``."""
    if idx < period:
        return None
    up = 0.0
    dn = 0.0
    for j in range(idx - period + 1, idx + 1):
        delta = closes[j] - closes[j - 1]
        if delta > 0.0:
            up += delta
        elif delta < 0.0:
            dn -= delta
    total = up + dn
    return 100.0 * (up - dn) / total if total > 0.0 else 0.0


def detect_swing_body_comp5_exp15_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect 5d candle body compression -> bearish body expansion >= 1.50x + lo5 break (TQBR).

    Zero EMA, zero SMA(50), zero oscillators. Restricted strictly to ``TQBR`` on
    weekday-filtered trailing 120 bars (skipping weekend triggers) because ``SPBFUT``
    failed OOS/unique checks (uq=7/-2.62%, dSR=-0.033), US equity perpetuals failed
    train/OOS, and crypto overlapped 96.4% with ``swing_crr15_comp_crypto_short``.
    Requires prior 5-bar mean ``|close - open| <= 0.70 * avg20(|close - open|)``,
    current bearish body ``(open - close) >= 1.50 * avg20(|close - open|)``, fresh 5-bar
    closing breakdown, ``close_pos <= 0.40``, and ``volume >= 1.00 * avg20_vol``.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 28:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.00:
        return None
    bodies = [abs(b.close - b.open) for b in wb[-21:-1]]
    avg_body = sum(bodies) / 20.0
    if avg_body <= 0.0:
        return None
    exp_ratio = (last.open - last.close) / avg_body
    if exp_ratio < 1.50:
        return None
    comp_ratio = (sum(bodies[-5:]) / 5.0) / avg_body
    if comp_ratio > 0.70:
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if not (prev.close >= lo5 and last.close < lo5):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_body_comp5_exp15_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие тел свечей 5д ({comp_ratio:.2f}× ≤ 0.70× avg20|C−O|)",
            f"медвежье расширение тела {exp_ratio:.2f}× ≥ 1.50× и пробой 5д мин. {lo5:g}",
            f"объём {vol_ratio:.2f}× ≥ 1.00× (без EMA/SMA50/осцилляторов)",
        ),
        has_volume_confirm=vol_ratio >= 1.20,
    )


def detect_swing_cmo20_xm20_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect unsmoothed Chande CMO(20) cross <= -20 + 5d close breakdown on HV>=1.20x (TQBR).

    Zero EMA, zero SMA(50), zero MAD/IQR/CMF/MFI. Restricted strictly to ``TQBR`` on
    weekday-filtered trailing 120 bars (skipping weekend triggers) because ``SPBFUT``
    failed ex-``mad10_dim`` (-0.08%) and ``dSR`` (-0.008) checks, while crypto and US
    equity perpetuals failed train/OOS gates. Requires ``CMO(20)`` crossing from
    ``> -20`` to ``<= -20``, ``close < lo5``, ``close_pos <= 0.40``, and
    ``volume >= 1.20 * avg20_vol``.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 28:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if last.close >= lo5:
        return None
    closes = [b.close for b in wb]
    cur_cmo = _chande_cmo_at(closes, len(closes) - 1, period=20)
    prv_cmo = _chande_cmo_at(closes, len(closes) - 2, period=20)
    if cur_cmo is None or prv_cmo is None or not (prv_cmo > -20.0 and cur_cmo <= -20.0):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cmo20_xm20_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Chande CMO(20): переход {prv_cmo:.1f} → {cur_cmo:.1f} ≤ −20",
            f"пробой 5д мин. закрытий {lo5:g} на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def _demarker_at(bars: Sequence[DailyBar], idx: int, period: int = 14) -> float | None:
    """Return unsmoothed Tom DeMark DeMarker(period) at ``idx`` on ``[0.0, 1.0]``."""
    if idx < period or period <= 0:
        return None
    demax = 0.0
    demin = 0.0
    for j in range(idx - period + 1, idx + 1):
        dh = bars[j].high - bars[j - 1].high
        dl = bars[j - 1].low - bars[j].low
        if dh > 0.0:
            demax += dh
        if dl > 0.0:
            demin += dl
    total = demax + demin
    return demax / total if total > 0.0 else 0.5


def detect_swing_hi40_vdu5_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect 5d volume dry-up coil breaking above 40d closing high (crypto SPBDMFUT, LONG).

    Zero EMA, zero SMA(50), zero RSI2/IBS mean reversion, zero volume-spike requirement.
    Restricted strictly to 24/7 crypto perpetuals on ``SPBDMFUT`` because ``OKX_EQ``
    (short 2026 history, thin weekend volume) failed (-1.10%), ``TQBR`` had negative
    excess vs ``IMOEX`` (-0.47%), and ``SPBFUT`` failed (n=7, -0.76%). Requires prior
    5-bar mean volume ``<= 0.85 * avg20_vol``, fresh 40-bar closing high breakout
    (``prev.close <= hi40 < last.close``), and ``close_pos >= 0.60`` on trailing 120 bars.
    """
    if not instrument_id.upper().endswith("_SPBDMFUT") or not _is_crypto_perp(
        ticker, instrument_id
    ):
        return None
    wb = bars[-120:]
    if len(wb) < 42:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) < 0.60:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    prior_vdu = (sum(b.volume for b in wb[-6:-1]) / 5.0) / avg_vol
    if prior_vdu > 0.85:
        return None
    hi40 = max(b.close for b in wb[-41:-1])
    if not (prev.close <= hi40 and last.close > hi40):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_hi40_vdu5_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Затухание объёма 5д ({prior_vdu:.2f}× ≤ 0.85× avg20_vol)",
            f"свежий пробой 40д макс. закрытий {hi40:g} (крипто 24/7, без EMA/RSI2)",
        ),
        has_volume_confirm=vol_ratio >= 1.20,
    )


def detect_swing_dem14_x45_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect unsmoothed DeMarker(14) cross <= 0.45 + 5d close breakdown on HV>=1.20x (TQBR).

    Zero EMA, zero SMA(50), zero MAD/IQR/CMF/MFI. Restricted strictly to ``TQBR`` on
    weekday-filtered trailing 120 bars (skipping weekend triggers) because ``SPBFUT``,
    crypto (``YFC5`` -0.05%), and US equity perpetuals failed train/OOS gates. Requires
    ``DeMarker(14)`` crossing from ``> 0.45`` to ``<= 0.45``, ``close < lo5``,
    ``close_pos <= 0.40``, and ``volume >= 1.20 * avg20_vol``.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 28:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if last.close >= lo5:
        return None
    cur_dem = _demarker_at(wb, len(wb) - 1, period=14)
    prv_dem = _demarker_at(wb, len(wb) - 2, period=14)
    if cur_dem is None or prv_dem is None or not (prv_dem > 0.45 and cur_dem <= 0.45):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_dem14_x45_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"DeMarker(14): переход {prv_dem:.2f} → {cur_dem:.2f} ≤ 0.45",
            f"пробой 5д мин. закрытий {lo5:g} на объёме {vol_ratio:.2f}× ≥ 1.20× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def _coppock_tail(
    closes: Sequence[float],
    r1: int = 5,
    r2: int = 10,
    wl: int = 7,
) -> tuple[float, float, float] | None:
    """Return last three WMA-smoothed Coppock Curve values ``(t-2, t-1, t)`` (non-EMA)."""
    if len(closes) < max(r1, r2) + wl + 5 or wl <= 0:
        return None
    denom = wl * (wl + 1) / 2.0
    out: list[float] = []
    for off in (2, 1, 0):
        start = len(closes) - 1 - off - wl + 1
        stop = len(closes) - off
        w_sum = 0.0
        for weight_idx, j in enumerate(range(start, stop), start=1):
            roc1 = (
                100.0 * (closes[j] / closes[j - r1] - 1.0)
                if j >= r1 and closes[j - r1] > 0.0
                else 0.0
            )
            roc2 = (
                100.0 * (closes[j] / closes[j - r2] - 1.0)
                if j >= r2 and closes[j - r2] > 0.0
                else 0.0
            )
            w_sum += weight_idx * (roc1 + roc2)
        out.append(w_sum / denom)
    return out[0], out[1], out[2]


def detect_swing_vdu20_hi40_hv120_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect 20d volume-floor dry-up breaking above 40d closing high on HV>=1.20x (TQBR, LONG).

    Zero EMA, zero SMA(50), zero oscillators. Restricted strictly to ``TQBR`` on
    weekday-filtered trailing 120 bars (skipping weekend triggers) because MOEX
    weekend micro-sessions otherwise create spurious volume floors (106/161 raw
    triggers). Requires ``min(vol[-6:-1]) <= min(vol[-26:-6])``, fresh 40-bar
    closing high breakout (``prev.close <= hi40 < last.close``), ``close_pos >= 0.60``,
    and institutional volume expansion ``volume >= 1.20 * avg20_vol``.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 42:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) < 0.60:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    hi40 = max(b.close for b in wb[-41:-1])
    if not (prev.close <= hi40 and last.close > hi40):
        return None
    min5 = min(b.volume for b in wb[-6:-1])
    min20 = min(b.volume for b in wb[-26:-6])
    if min5 > min20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vdu20_hi40_hv120_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            "Дно объёма за 20 раб. дн. в последних 5 барах (VDU, без EMA)",
            f"свежий пробой 40д макс. закрытий {hi40:g} на объёме {vol_ratio:.2f}× ≥ 1.20×",
        ),
        has_volume_confirm=True,
    )


def detect_swing_copp5_turn_dn_hv120_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect WMA Coppock(5,10,7) rolling down from >0 + 5d close breakdown on HV>=1.20x (TQBR).

    Zero EMA, zero SMA(50). Restricted strictly to ``TQBR`` on weekday-filtered
    trailing 120 bars (skipping weekend triggers) because ``SPBFUT`` had 97% overlap
    (uq=1/-0.47%), crypto failed OOS, and ``OKX_EQ`` lacked sample size (while
    independent 2Y ``YFEQ`` confirmed ``c1 > 0`` at +2.25%, 4/4 horizons). Requires
    ``c2 <= c1``, ``c1 > c0``, ``c1 > 0``, ``close < lo5``, ``close_pos <= 0.40``,
    and ``volume >= 1.20 * avg20_vol``.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 22:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if last.close >= lo5:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.20:
        return None
    ct = _coppock_tail([b.close for b in wb], r1=5, r2=10, wl=7)
    if ct is None:
        return None
    c2, c1, c0 = ct
    if not (c2 <= c1 and c1 > c0 and c1 > 0.0):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_copp5_turn_dn_hv120_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Coppock-WMA(5,10,7): разворот вниз из +{c1:.2f} → {c0:.2f} (без EMA)",
            f"пробой 5д мин. закрытий {lo5:g} на объёме {vol_ratio:.2f}× ≥ 1.20×",
        ),
        has_volume_confirm=True,
    )


def detect_swing_nr4_vdu85_s50_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Toby Crabel NR4 + Volume Dry-Up (<=0.85x) upside breakout above SMA(50) (SPBFUT, LONG).

    Zero EMA, zero oscillators. Restricted strictly to ``SPBFUT`` on weekday-filtered
    trailing 120 bars (skipping weekend triggers). Cross-continent validated on both
    stitched 2Y MOEX FORTS (16 roots x 588d: +0.577%, oPF=2.27, STARC_LONG_BOOK
    dSR=+0.220) and independent 3Y global CME/COMEX/NYMEX/ICE futures (16 roots:
    +1.418%, oPF=4.13, 5/5 nr_w & 6/6 sma plateau, 4/4 horizons), while high-volume
    NR4 churning loses on futures. Requires ``prev`` to be NR4 with
    ``0 < prev.volume <= 0.85 * avg20_vol``, ``last.close > prev.high``,
    ``last.close > SMA(50)``, ``close_pos >= 0.60``, and ``last.volume >= avg20_vol``.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) < 0.60 or last.close <= prev.high:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.00:
        return None
    if prev.volume <= 0.0 or prev.volume > 0.85 * avg_vol:
        return None
    prev_rng = prev.high - prev.low
    if prev_rng > min(b.high - b.low for b in wb[-5:-1]):
        return None
    sma50 = _sma([b.close for b in wb[-50:]])
    if last.close <= sma50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_nr4_vdu85_s50_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"NR4 + сухой объём ({prev.volume / avg_vol:.2f}× ≤ 0.85×) выше SMA(50) (без EMA)",
            f"пробой макс. NR4 ({prev.high:g}) на объёме {vol_ratio:.2f}× ≥ 1.00×",
        ),
        has_volume_confirm=True,
    )


def detect_swing_nr4_churn_s50_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect NR4 + high-volume absorption/churning (>=1.20x) upside breakout above SMA(50) (TQBR, LONG).

    Zero EMA, zero oscillators. Restricted strictly to ``TQBR`` on weekday-filtered
    trailing 120 bars (skipping weekend triggers). Opposite microstructure to futures:
    heavy volume inside a tight NR4 bar in equities reflects institutional limit-bid
    absorption, passing both ``TQ_wd`` (+1.058%, oPF=4.11, ex=+0.55%, ov=0.09,
    dSR=+0.087) and ``TQ_rw`` (+0.698%, ov=0.07, 3/3 full years >0), while low-volume
    NR4 loses on equities. Requires ``prev`` to be NR4 with
    ``prev.volume >= 1.20 * avg20_vol``, ``last.close > prev.high``,
    ``last.close > SMA(50)``, ``close_pos >= 0.60``, and ``last.volume >= avg20_vol``.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) < 0.60 or last.close <= prev.high:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.00:
        return None
    if prev.volume < 1.20 * avg_vol:
        return None
    prev_rng = prev.high - prev.low
    if prev_rng > min(b.high - b.low for b in wb[-5:-1]):
        return None
    sma50 = _sma([b.close for b in wb[-50:]])
    if last.close <= sma50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_nr4_churn_s50_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"NR4 + поглощение объёма ({prev.volume / avg_vol:.2f}× ≥ 1.20×) выше SMA(50) (без EMA)",
            f"пробой макс. NR4 ({prev.high:g}) на объёме {vol_ratio:.2f}× ≥ 1.00×",
        ),
        has_volume_confirm=True,
    )


def detect_swing_htf_p25_f10_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA High-Tight Flag (25d pole >=4.0*ATR, 10d tight flag <=3.0*ATR, <=45% retr) breakout (TQBR & crypto SPBDMFUT, LONG).

    Zero EMA, zero SMA(50), zero oscillators. Restricted strictly to ``TQBR``
    (weekday-filtered trailing 120 bars, skipping weekend triggers) and 24/7
    crypto perpetuals on ``SPBDMFUT`` (``_is_crypto_perp``, raw trailing 120 bars;
    excludes US equity perps where ``OKX_EQ``=-1.775% and excludes ``SPBFUT`` where
    ``YFFUT``=-0.007%). On ``TQ_wd`` passes OOS/WF (+0.475%, oWR=54.4%, oPF=1.67,
    H=(+0.45,+0.50), ex=+1.29%, 3/3 years >0, ov=0.25, uq=168/+0.46%, dSR=+0.017,
    dBSR=+0.104 vs LONG_BOOK(6), 15/18 plateau), passes ``TQ_rw`` (+0.309%), and
    crushes ``no_pole``, ``wide_flag``, and ``deep_retr``. On ``OKX_3Y 1120d``
    passes OOS/WF (+1.932%, oWR=53.3%, oPF=1.30, H=(+2.99,+0.93), 3/3 years >0,
    4/5 coins >0, uq=17/+1.85%, dSR=+0.007 vs AP_32, +0.137 vs CRYPTO_LONG_BOOK(7)),
    passes ``OKX_800d`` (+1.649%, oPF=1.59, -> AUTO_PROMOTED), passes ``YF_C5``
    (+0.969%, oWR=75.0%, oPF=2.01, 4/4 horizons), and crushes ``no_pole`` and
    ``wide_flag`` on both ``OKX_3Y`` and ``YF_C5``.
    """
    iu = instrument_id.upper()
    is_tqbr = iu.endswith("_TQBR")
    is_crypto_dm = iu.endswith("_SPBDMFUT") and _is_crypto_perp(ticker, instrument_id)
    if not (is_tqbr or is_crypto_dm):
        return None
    if not bars:
        return None
    if is_tqbr:
        if bars[-1].ts.weekday() >= 5:
            return None
        wb = _weekday_bars(bars[-120:])
    else:
        wb = list(bars[-120:])
    if len(wb) < 40:
        return None
    i = len(wb) - 1
    last = wb[i]
    if _bar_close_pos(last) < 0.60:
        return None
    flag_closes = [b.close for b in wb[i - 10 : i]]
    if last.close <= max(flag_closes):
        return None
    end_incl = i - 11
    pre_trs = [_true_range(wb[j], wb[j - 1].close) for j in range(end_incl - 13, end_incl + 1)]
    atr_pre = sum(pre_trs) / 14.0
    if atr_pre <= 0.0:
        return None
    pole_lo = min(b.close for b in wb[i - 35 : i - 11])
    pole_hi = max(b.close for b in wb[i - 15 : i - 9])
    gain = pole_hi - pole_lo
    if gain < 4.0 * atr_pre:
        return None
    if (pole_hi - min(flag_closes)) > 0.45 * gain:
        return None
    if (max(flag_closes) - min(flag_closes)) > 3.0 * atr_pre:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_htf_p25_f10_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"High-Tight Flag: флагшток {gain / atr_pre:.1f}×ATR (≥4.0×), флаг 10д ≤3.0×ATR",
            f"откат ≤45% импульса и пробой макс. флага ({max(flag_closes):g}) на объёме {vol_ratio:.2f}×",
        ),
        has_volume_confirm=True,
    )


def detect_swing_ols20_snap_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA OLS(20) log-downtrend (R²>=0.45) rebound (+0.5σ) snap-back breakdown (TQBR, SHORT).

    Zero EMA, zero SMA(50), zero oscillators, zero 5d low breakout. Restricted strictly
    to ``TQBR`` on weekday-filtered trailing 120 bars (skipping weekend triggers).
    Passes ``TQ_wd`` (+1.331%, oWR=70.6%, oPF=2.21, H=(+1.50,+1.16), tCl=+3.26,
    3/3 years >0, uq=36/+1.03%, dSR=+0.018), ``TQ_rw`` (+0.969%, oPF=2.43), ``YFC5``
    (+1.027%), ``YFEQ`` (+2.026%), and ``OKXEQ`` (+5.362%); 32/32 [PA] plateau across
    WD+RW, 4/4 [PA] horizons, low overlap with ``clenow_r2_pb_short`` (21.9%) and
    ``linreg_chan_rev_short`` (17.5%), and crushes ``no_snap``, ``no_ols``, and
    ``inv_L`` controls across all datasets.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if _bar_close_pos(last) > 0.40 or last.close >= prev.low:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    ols = _ols_series_stats([math.log(max(1e-9, b.close)) for b in wb[-21:-1]])
    if ols is None:
        return None
    slope, intercept, r2, res_std = ols
    if not (slope < 0.0 and r2 >= 0.45 and res_std > 0.0):
        return None
    hat_prev = intercept + slope * 19.0
    if math.log(max(1e-9, prev.close)) < hat_prev + 0.5 * res_std:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ols20_snap_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"OLS(20) нисх. тренд (R²={r2:.2f} ≥ 0.45) + отскок ≥ +0.5σ выше линии регрессии",
            f"слом минимума пред. бара ({prev.low:g}) на объёме {vol_ratio:.2f}× ≥ 1.00× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_iw5_brk_s50_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA rolling Inside-Week (5d range inside prior 5d range) breakdown below SMA(50) (TQBR, SHORT).

    Zero EMA, zero oscillators. Restricted strictly to ``TQBR`` on weekday-filtered
    trailing 120 bars (skipping weekend triggers). Passes ``TQ_wd`` (+1.273%,
    oWR=63.0%, oo=+1.17%, oPF=1.64, H=(+1.30,+1.25), tCl=+2.67, ex=+0.35%,
    n2d=+0.86%, n2m=+0.76%, 4/4 full years >0, NO_NOVDEC +1.081%, days=730 +1.020%,
    uq=22/+2.82%, dSR=+0.013, dDD=+0.19pp, exO=197/+1.08%, exM=102/+0.87%),
    passes ``TQ_rw`` (+1.234%, oWR=71.1%, oPF=3.27, ex=+0.52%, dSR=+0.015,
    dDD=+0.20pp), 11/11 [PA] plateau, 4/4 [PA] horizons on WD+RW, and crushes
    ``no_iw`` (oPF=1.18, dSR=-0.070), ``outside_w`` (oPF=1.12), ``inv_L`` (-0.095%),
    and ``vr0`` (dSR=-0.022) controls.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    w0 = wb[-6:-1]
    w1 = wb[-11:-6]
    w0_hi = max(b.high for b in w0)
    w0_lo = min(b.low for b in w0)
    w1_hi = max(b.high for b in w1)
    w1_lo = min(b.low for b in w1)
    if not (w0_hi <= w1_hi and w0_lo >= w1_lo and last.close < w0_lo):
        return None
    sma50 = _sma([b.close for b in wb[-50:]])
    if last.close >= sma50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_iw5_brk_s50_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Rolling Inside-Week (5д диапазон внутри пред. 5д) ниже SMA(50) ({sma50:g})",
            f"пробой минимума внутренней недели ({w0_lo:g}) на объёме {vol_ratio:.2f}× ≥ 1.00× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_mmd_20_10_vdu_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA Measured Move Down (AB 20d >=3.5*ATR, BC 10d 20-62% retr with VDU) breakdown (TQBR, SHORT).

    Zero EMA, zero SMA(50), zero oscillators. Restricted strictly to ``TQBR`` on
    weekday-filtered trailing 120 bars (skipping weekend triggers). Passes ``TQ_wd``
    (+0.95%, oWR=59.0%, oo=+1.00%, oPF=1.85, H=(+0.77,+1.14), tCl=+2.70, ex=+0.38%,
    4/4 full years >0, NO_NOVDEC +0.71%, days=730 +0.83%, ov=0.81, uq=36/+0.64%,
    dSR=+0.026, dDD=+0.00pp, maxOv=0.387, ov vs mmd_cl_hv120=4.6%), passes ``TQ_rw``
    (+0.46%, oPF=1.37, 4/4 years >0, days=730 +0.36%, dSR=+0.034), 22/23 [PA] plateau
    on ``TQ_wd`` (10/23 on ``TQ_rw``), 4/4 [PA] horizons on ``TQ_wd`` (3/4 on ``TQ_rw``),
    and crushes ``no_ab``, ``no_retr``, ``no_vdu``, ``hi_vbc``, and ``inv_L`` controls.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 48:
        return None
    i = len(wb) - 1
    last = wb[i]
    if _bar_close_pos(last) > 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    bc = wb[i - 10 : i]
    ab_end = i - 11
    atr_pre = sum(_true_range(wb[j], wb[j - 1].close) for j in range(ab_end - 13, ab_end + 1)) / 14.0
    if atr_pre <= 0.0:
        return None
    ab = wb[ab_end - 20 : ab_end + 1]
    a_hi = max(b.close for b in ab[:10])
    b_lo = min(b.close for b in ab[-10:])
    leg = a_hi - b_lo
    if leg <= 0.0 or leg < 3.5 * atr_pre:
        return None
    c_hi = max(b.close for b in bc)
    retr = (c_hi - b_lo) / leg
    if not (0.20 <= retr <= 0.62):
        return None
    bc_min = min(b.close for b in bc)
    if last.close >= bc_min:
        return None
    v_bc = sum(b.volume for b in bc) / 10.0
    v_ab = sum(b.volume for b in ab) / len(ab)
    if v_ab <= 0.0 or v_bc > 0.90 * v_ab:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_mmd_20_10_vdu_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Measured Move Down: импульс AB {leg / atr_pre:.1f}×ATR (≥3.5×), откат BC {retr * 100:.0f}% с затуханием объёма",
            f"пробой мин. закрытий отката BC ({bc_min:g}) на объёме {vol_ratio:.2f}× ≥ 1.00× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_kflip40_10_vr08_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA Kendall rank-order regime flip (τ40>=0.30, |τ10_prev|<=0.35 -> τ10_now>=0.40) breakout (SPBFUT, LONG).

    Zero EMA, zero SMA(50), zero oscillators. Restricted strictly to ``SPBFUT`` on
    weekday-filtered trailing 120 bars (skipping weekend triggers). Passes ``SP2Y``
    (16×846d continuous FORTS: +0.77%, oWR=60.0%, oo=+0.94%, oPF=1.89, H=(+0.57,+0.97),
    tCl=+1.96, 4/4 full years >0, NO_NOVDEC +0.51%, SP2Y_NOMET +0.54%, days=730 +0.97%,
    4/4 [PA] horizons, ov vs starc20/starc_sqz/nr4_vdu85 = 11.5%/3.3%/11.5%, LONG_BOOK
    SR +0.152) and independent ``YFFUT`` (16×3Y CME/COMEX/NYMEX/ICE: +0.93%, oWR=55.0%,
    oo=+1.81%, oPF=3.57, H=(+0.29,+1.55), tCl=+1.92, 3/3 years >0, NO_NOVDEC +1.11%,
    LONG_BOOK SR +0.774), with 11 parameter neighbors [PA] simultaneously on both and
    all 5 controls (no_long, inv_long, no_chop, no_flip, inv_S) beaten.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 45:
        return None
    last = wb[-1]
    if _bar_close_pos(last) < 0.60:
        return None
    hi5 = max(b.close for b in wb[-6:-1])
    if last.close <= hi5:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 0.80 * avg_vol:
        return None
    tau40 = _kendall_tau_time([b.close for b in wb[-41:-1]])
    if tau40 < 0.30:
        return None
    tau10_prev = _kendall_tau_time([b.close for b in wb[-11:-1]])
    tau10_now = _kendall_tau_time([b.close for b in wb[-10:]])
    if abs(tau10_prev) > 0.35 or tau10_now < 0.40:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_kflip40_10_vr08_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Kendall τ(40)={tau40:.2f} ≥ 0.30 + выход из паузы τ(10) {tau10_prev:.2f} → {tau10_now:.2f} (≥0.40)",
            f"пробой 5д макс. закрытий ({hi5:g}) на объёме {vol_ratio:.2f}× ≥ 0.80× (без EMA)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_rcr_hl_5_65_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA 5d/5d Range Contraction Ratio (mean(H-L) <= 0.65x prior) breakdown (TQBR, SHORT).

    Born from the Iteration 47 ``spen_20_10_nov_S`` ablation showing pure range
    contraction carries the edge without a pole or SMA(50). Zero EMA, zero SMA(50),
    zero oscillators. Restricted strictly to ``TQBR`` on weekday-filtered trailing
    120 bars (skipping weekend triggers). Passes ``TQ_wd`` (+1.25%, oWR=65.3%,
    oo=+1.55%, oPF=1.72, H=(+1.18,+1.32), tCl=+4.02, ex=+1.01%, 4/4 years >0,
    NO_NOVDEC +1.23%, days=730 +1.14%, ov=0.86, uq=42/+1.01%, dSR=+0.010,
    dDD=+0.43pp), ``TQ_rw`` (+1.09%, oPF=1.85, ex=+0.57%, 4/4 years >0),
    14/14 [PA] plateau, 4/4 [PA] horizons, and crushes ``no_conv``, ``div_120``,
    and ``inv_L`` controls.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    late = wb[-6:-1]
    late_min = min(b.close for b in late)
    if last.close >= late_min:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    early = wb[-11:-6]
    r_early = sum(b.high - b.low for b in early) / 5.0
    if r_early <= 0.0:
        return None
    r_late = sum(b.high - b.low for b in late) / 5.0
    rcr = r_late / r_early
    if rcr > 0.65:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rcr_hl_5_65_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие диапазона RCR(5/5)={rcr:.2f} ≤ 0.65 (сужение волатильности без EMA/SMA50)",
            f"пробой 5д мин. закрытий ({late_min:g}) на объёме {vol_ratio:.2f}× ≥ 1.00×",
        ),
        has_volume_confirm=True,
    )


def detect_swing_kpause20_7_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA Kendall tau(20)<=-0.30 downtrend + 7d pause (|tau7|<=0.35) breakdown (TQBR, SHORT).

    Isolated from the ``CTRL_no_flip`` ablation of ``kflip20_7_vr100_S`` in Iteration 48.
    Zero EMA, zero SMA(50), zero oscillators. Restricted strictly to ``TQBR`` on
    weekday-filtered trailing 120 bars (skipping weekend triggers). Passes ``TQ_wd``
    (+1.38%, oWR=69.2%, oo=+1.75%, oPF=2.87, H=(+1.42,+1.33), tCl=+5.33, ex=+0.28%,
    4/4 years >0, NO_NOVDEC +1.45%, days=730 +1.32%, ov=0.91, uq=34/+0.85%,
    dSR=+0.022, dDD=+0.16pp, ov vs rcr_hl_5_65=0.14), ``TQ_rw`` (+1.17%, oPF=2.41,
    ex=+0.62%, 4/4 years >0), 17/17 [PA] plateau, 4/4 [PA] horizons, and beats
    ``no_long``, ``inv_long``, ``no_chop``, and ``inv_L`` controls.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if last.close >= lo5:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    tau20 = _kendall_tau_time([b.close for b in wb[-21:-1]])
    if tau20 > -0.30:
        return None
    tau7 = _kendall_tau_time([b.close for b in wb[-8:-1]])
    if abs(tau7) > 0.35:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_kpause20_7_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Kendall τ(20)={tau20:.2f} ≤ −0.30 + 7д пауза |τ(7)|={abs(tau7):.2f} ≤ 0.35 (без EMA)",
            f"пробой 5д мин. закрытий ({lo5:g}) на объёме {vol_ratio:.2f}× ≥ 1.00×",
        ),
        has_volume_confirm=True,
    )


def detect_swing_cc_park15_r115_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect crypto 24/7 CC-vol(15) / mean-Parkinson-vol(15) >= 1.15 breakdown below SMA(50) (SHORT).

    Pure stdlib, zero EMA, zero oscillators. Measures when close-to-close return
    dispersion dominates intraday mean high-low Parkinson dispersion over the
    preceding 15 daily bars (trend persistence / overnight drift regime in crypto),
    paired with ``close < SMA(50)``, fresh close below 5-day min close,
    ``close_pos <= 0.40``, and ``volume >= 1.00x avg20``. Strictly scoped to
    ``_SPBDMFUT`` and ``_is_crypto_perp`` on trailing 120 raw 24/7 bars (excludes
    ``OKX_EQ``, ``TQBR``, and ``SPBFUT``). Passes ``OKX_3Y 1120d`` (n=29, +2.99%,
    oWR=66.7%, oo=+1.52%, oPF=2.21, H=(+3.71,+2.31), tCl=+1.70, 5/5 coins >0,
    NO_NOVDEC +3.01%), ``OKX_800d`` (n=26, +3.80%, oPF=1.55), and independent
    ``YF_C5 730d`` (n=47, +1.59%, oWR=68.4%, oo=+2.73%, oPF=3.15, 5/5 coins >0,
    NO_NOVDEC +1.45%); 13/21 [PA] simultaneous plateau (14/21 OKX, 17/21 YFC5),
    6/8 [PA] + 2/8 [P-] horizons (h=3/5/7/10), crushes ``no_rat``, ``inv_rat``,
    and ``inv_L`` controls; 31.0% overlap vs 7 crypto-only SHORTs (uq=20/+2.94%,
    dSR=+0.001).
    """
    if not instrument_id.upper().endswith("_SPBDMFUT"):
        return None
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 52:
        return None
    last = wb[-1]
    if _bar_close_pos(last) > 0.40:
        return None
    lo5 = min(b.close for b in wb[-6:-1])
    if last.close >= lo5:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    sma50 = sum(b.close for b in wb[-51:-1]) / 50.0
    if last.close >= sma50:
        return None
    prior_closes = [b.close for b in wb[-17:-1]]
    if any(c <= 0.0 for c in prior_closes):
        return None
    rets = [math.log(prior_closes[i] / prior_closes[i - 1]) for i in range(1, len(prior_closes))]
    if len(rets) < 13:
        return None
    mu = sum(rets) / len(rets)
    cc_vol = math.sqrt(sum((x - mu) ** 2 for x in rets) / len(rets))
    park_scale = 2.0 * math.sqrt(math.log(2.0))
    park_terms: list[float] = []
    for b in wb[-16:-1]:
        if b.high <= 0.0 or b.low <= 0.0 or b.high < b.low:
            return None
        park_terms.append(math.log(b.high / b.low) / park_scale)
    park_mad = sum(park_terms) / len(park_terms)
    if park_mad <= 1e-8:
        return None
    ratio = cc_vol / park_mad
    if ratio < 1.15:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cc_park15_r115_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"CC-vol(15)/Parkinson-MAD(15)={ratio:.2f} ≥ 1.15 ниже SMA(50) (крипто 24/7, без EMA)",
            f"пробой 5д мин. закрытий ({lo5:g}) на объёме {vol_ratio:.2f}× ≥ 1.00×",
        ),
        has_volume_confirm=True,
    )


def detect_swing_ac1_20_15_h20_s50_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect non-EMA positive lag-1 return autocorrelation AC1(20)>=0.15 breakout above SMA(50) (SPBFUT, LONG).

    Pure stdlib, zero EMA, zero Kendall, zero oscillators. Captures time-series momentum
    persistence (Lo-MacKinlay lag-1 autocorrelation >= 0.15 over the prior 20 weekday
    log-returns) on a fresh 20-weekday close breakout above SMA(50) with ``close_pos >= 0.60``
    and ``volume >= 1.20x avg20``. Strictly scoped to ``_SPBFUT`` on weekday-filtered
    trailing 120 bars (skipping weekend triggers). Passes ``SP2Y`` (16x840d continuous
    MOEX FORTS: n=51, +0.829%, oWR=66.7%, oo=+1.63%, oPF=2.63, H=(+0.56,+1.09),
    tCl=+1.57, 4/4 years >0, NO_NOVDEC +1.04%, SP2Y_NOMET +0.95%, d730 +1.12%,
    soloSR=1.639, soloDD=-7.76%) and independent ``YFFUT`` (16x3Y CME/COMEX/NYMEX/ICE:
    n=40, +1.039%, oWR=62.5%, oo=+2.09%, oPF=3.35, H=(+0.27,+1.81), tCl=+1.27,
    3/3 years >0, NO_NOVDEC +1.32%, soloSR=1.596, soloDD=-9.42%); 8/8 [PA] horizons
    (h=3/5/7/10 on both), 11/23 [PA] simultaneous plateau (16/23 SP2Y, 12/23 YFF),
    crushes ``no_ac``, ``inv_ac``, and ``inv_S`` controls on both (note: ``no_s50``
    also passes at +0.72%/+0.97%), 39.2%/47.5% overlap vs 8 lab SPBFUT LONGs
    (60.8%/52.5% unique; h=7 DD +1.79pp/+0.95pp vs CORE_4, caveat h=5 daily-avg
    union dSR=-0.097/-0.048).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    if _bar_close_pos(last) < 0.60:
        return None
    hi20 = max(b.close for b in wb[-21:-1])
    if last.close <= hi20:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 1.20 * avg_vol:
        return None
    sma50 = sum(b.close for b in wb[-51:-1]) / 50.0
    if last.close <= sma50:
        return None
    sub = wb[-22:-1]
    if any(b.close <= 0.0 for b in sub):
        return None
    rets = [math.log(sub[i].close / sub[i - 1].close) for i in range(1, len(sub))]
    if len(rets) < 6:
        return None
    xs = rets[:-1]
    ys = rets[1:]
    mx = sum(xs) / len(xs)
    my = sum(ys) / len(ys)
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if vx <= 1e-12 or vy <= 1e-12:
        return None
    ac1 = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True)) / math.sqrt(vx * vy)
    if ac1 < 0.15:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ac1_20_15_h20_s50_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Автокорреляция AC1(20)={ac1:+.2f} ≥ +0.15 выше SMA(50) (инерция доходностей, без EMA)",
            f"пробой 20д макс. закрытий ({hi20:g}) на объёме {vol_ratio:.2f}× ≥ 1.20×",
        ),
        has_volume_confirm=True,
    )


def _wald_wolfowitz_runs_z(closes: Sequence[float]) -> float | None:
    """Compute standardized Wald-Wolfowitz runs z-score on non-zero daily close sign changes."""
    if len(closes) < 12:
        return None
    signs = [
        1 if closes[i] > closes[i - 1] else -1
        for i in range(1, len(closes))
        if closes[i] != closes[i - 1]
    ]
    n_pos = sum(1 for s in signs if s == 1)
    n_neg = len(signs) - n_pos
    if n_pos < 3 or n_neg < 3:
        return None
    runs = 1 + sum(1 for i in range(1, len(signs)) if signs[i] != signs[i - 1])
    total = n_pos + n_neg
    mean_runs = 1.0 + (2.0 * n_pos * n_neg) / total
    var_runs = (2.0 * n_pos * n_neg * (2.0 * n_pos * n_neg - total)) / (
        total * total * (total - 1)
    )
    if var_runs <= 1e-12:
        return None
    return (runs - mean_runs) / math.sqrt(var_runs)


def detect_swing_runs25_m08_h15_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Wald-Wolfowitz Runs Test persistence LONG breakout (SPBFUT only, zero EMA/oscillators).

    Detects sign-clustering persistence (``runs_z(25) <= -0.80`` on prior weekday closes)
    above ``SMA(50)`` on a fresh 15-weekday close breakout with ``close_pos >= 0.60`` and
    ``volume >= 1.00x avg20``. Strictly scoped to ``_SPBFUT`` on weekday-filtered trailing
    120 bars (skipping weekend triggers). Passes ``SP2Y`` (16x840d MOEX FORTS: n=64,
    +0.750%, oWR=69.2%, oo=+1.38%, oPF=2.17, H=(+0.20,+1.30), tCl=+1.72, 4/4 years >0,
    NO_NOVDEC +0.67%, soloSR=1.586, soloDD=-14.96%) and independent ``YFFUT`` (16x3Y
    CME/COMEX/NYMEX/ICE: n=60, +0.610%, oWR=58.3%, oo=+0.79%, oPF=1.90, H=(+0.07,+1.15),
    tCl=+1.57, NO_NOVDEC +0.71%, soloSR=1.550, soloDD=-11.07%); 9/9 [PA] SP2Y z-threshold
    sweep (-0.3..-1.2), 6/7 [PA] SP2Y w=24..40 (8/8 positive on both), 4/4 [PA] YFFUT
    lb=10..25 (lb=20 neighbor: SP2Y +0.887%/oPF=2.68, YFF +0.799%/oPF=2.94, 3/3 years >0);
    crushes ``no_runs``, ``z>=0``, ``inv_z>=+0.8``, ``vr=0``, and ``inv_S`` controls on both;
    adds dSR=+0.046/dDD=+1.56pp (SP2Y) and dSR=+0.203 (YFF) vs 9 lab SPBFUT LONGs
    (only 17.2%/18.3% overlap with ``ac1_20_15_h20_s50_long``; dSR=+0.102/+0.277 vs CORE5).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 52:
        return None
    last = wb[-1]
    if _bar_close_pos(last) < 0.60:
        return None
    hi15 = max(b.close for b in wb[-16:-1])
    if last.close <= hi15:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    sma50 = sum(b.close for b in wb[-51:-1]) / 50.0
    if last.close <= sma50:
        return None
    runs_z = _wald_wolfowitz_runs_z([b.close for b in wb[-26:-1]])
    if runs_z is None or runs_z > -0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_runs25_m08_h15_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Тест серий Вальда–Вольфовица Z(25)={runs_z:+.2f} ≤ −0.80 выше SMA(50) (персистентность знаков, без EMA)",
            f"пробой 15д макс. закрытий ({hi15:g}) на объёме {vol_ratio:.2f}× ≥ 1.00×",
        ),
        has_volume_confirm=True,
    )


def detect_swing_ben_prevl_s50_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect crypto 24/7 bullish-trap bearish engulfing below ``prev.low`` & ``SMA(50)`` (SHORT).

    Pure stdlib, zero EMA, zero oscillators, zero arbitrary tolerance, no ``lo5`` requirement.
    Requires preceding bullish bar (``prev.close > prev.open``), current bearish bar
    (``last.close < last.open``) closing strictly below both ``prev.open`` and ``prev.low``,
    ``last.close < SMA(50)`` (prior 50 closes), and ``volume >= 1.00x avg20``. Strictly scoped
    to ``_SPBDMFUT`` and ``_is_crypto_perp`` on trailing 120 raw 24/7 bars (excludes ``OKX_EQ``,
    ``TQBR``, and ``SPBFUT``). Passes ``OKX_3Y 1120d`` (n=92, +1.446%, oWR=56.8%, oo=+1.09%,
    oPF=1.94, H=(+1.47,+1.42), tCl=+2.01, 4/5 coins >0, NO_NOVDEC [PA] 68/+0.802%,
    soloSR=1.731), ``OKX_800d`` (n=74, +1.828%, oWR=63.3%, oo=+1.33%, oPF=2.28, soloSR=2.420),
    and independent ``YF_C5 731d`` (n=55, +2.358%, oWR=72.7%, oo=+2.32%, oPF=4.21, 4/5 coins
    >0, soloSR=3.232); 15/18 [PA] simultaneous plateau (OKX3+YFC5), 7/8 [PA] horizons (h=5/7/10
    monotonic on both), crushes ``no_prev_green``, ``no_s50``, ``vr=0``, ``no_prev_low``, and
    ``inv_L`` controls; adds vs ALL14 SPBDMFUT SHORTs: OKX3 uq=36/+1.30% (dSR=+0.029,
    ov_cc_park15=4.3%), OKX800 uq=28/+1.04% (dSR=+0.025), YFC5 uq=20/+0.90% (dSR=+0.088);
    50/50 daily stream vs C8: +0.063/+0.201/+0.530 SR. Honest note: 75%/85.5% of triggers also
    breach ``lo5``, though the strict non-``lo5`` subset remains positive (+1.06%/+3.29%).
    """
    if not instrument_id.upper().endswith("_SPBDMFUT"):
        return None
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 52:
        return None
    last = wb[-1]
    prev = wb[-2]
    if prev.close <= prev.open or last.close >= last.open:
        return None
    if last.close >= prev.open or last.close >= prev.low:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    sma50 = sum(b.close for b in wb[-51:-1]) / 50.0
    if last.close >= sma50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ben_prevl_s50_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Медвежье поглощение с закрытием ниже пред. минимума ({prev.low:g}) ниже SMA(50) (крипто 24/7, без EMA)",
            f"ловушка бычьей свечи на объёме {vol_ratio:.2f}× ≥ 1.00×",
        ),
        has_volume_confirm=True,
    )


def detect_swing_spring5_hv13_fade_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Fade failed high-volume 5-day Wyckoff spring / dead-cat bounce on crypto 24/7 perps.

    Strictly scoped to ``_SPBDMFUT`` crypto perpetuals (raw 24/7 ``bars[-120:]``). Zero EMA,
    zero SMA(50), zero oscillators, zero ``lo5`` breakdown requirement:
    1) ``last.low < min(prev 5 lows)`` and ``last.close > min(prev 5 closes)`` (sweeps 5d low
       and reclaims closing support, trapping dip buyers);
    2) ``last.close > prev.close`` and ``close_pos >= 0.65`` (strong bounce close);
    3) ``last.volume >= 1.30 * avg_prior_volume(20)`` (high-volume absorption / climax bounce).

    Walk-forward validated (h=5, fee=12 bps, carry=5.5 bps/d):
    - OKX_3Y (1120d, n=73(30)): [PA] tr=+1.64%, oW=53.3%, oo=+1.81%, oP=2.00, all=+1.711%,
      aW=60.27%, H=(+1.790,+1.635), 3/3 yrs >0 (2024:+0.99, 2025:+2.22, 2026:+1.71),
      NO_NOVDEC [PA] (59/+1.61%, oP=2.30).
    - YF_C5 (730d, n=42(17)): [PA] tr=+3.01%, oW=58.8%, oo=+1.09%, oP=1.47, all=+2.236%,
      aW=64.29%, H=(+2.672,+1.800), 2/2 yrs >0 (2025:+1.74, 2026:+2.61),
      NO_NOVDEC [PA] (32/+2.45%, oP=2.49).
    - OKX_800d (n=57): [-A] all=+1.833%, aW=59.65%, oP=1.11 (lb=4 is [PA] on all 3).
    - Cross-market YFFUT (3Y, n=108): [PA] +0.41%, oP=1.33. Excluded: SP2Y (-0.73%),
      YFEQ (-0.51%), TQ_wd (tr=-0.18%).
    - Plateau & orthogonality: 7/7 lb={3..10} [PA] on BOTH OKX3 & YFC5; 4/4 [PA] horizons on
      OKX3 (h=5/7/10 [PA] on YFC5); beats no_spring, vr=0, and inv_L (-2.41%/-2.34%);
      vs C14/ALL65: ov=8.2%/10.5%/7.1% (maxOv<=5.3%), dSR=+0.217/+0.233/+0.322 (C14),
      dSR=+0.199/+0.229/+0.326 (ALL65), DD +22.6/+19.2/+6.1pp (ALL65).
    """
    if not instrument_id.upper().endswith("_SPBDMFUT"):
        return None
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 22:
        return None
    last = wb[-1]
    prev = wb[-2]
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 1.30 * avg_vol:
        return None
    prior5 = wb[-6:-1]
    lo5 = min(b.low for b in prior5)
    lc5 = min(b.close for b in prior5)
    if last.low >= lo5 or last.close <= lc5:
        return None
    if last.close <= prev.close or _bar_close_pos(last) < 0.65:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    cp = _bar_close_pos(last)
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_spring5_hv13_fade_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ложный 5д спринг: снятие мин. ({lo5:g}) с отскоком выше {lc5:g} (крипто 24/7, без EMA)",
            f"кульминационный отскок cp={cp:.2f} ≥ 0.65 на объёме {vol_ratio:.2f}× ≥ 1.30× (фейд в шорт)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_sma20_kiss_hv10_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Fade the first upward kiss of SMA(20) in a bearish SMA(20) < SMA(50) crypto 24/7 regime.

    Strictly scoped to crypto perpetuals on ``_SPBDMFUT`` (raw 24/7 ``bars[-120:]``).
    Zero EMA, zero oscillators, zero ``lo5`` requirement; excluded on ``TQBR`` (-0.37%),
    ``SP2Y`` (-0.67%), ``YFF`` (-0.25%), ``OKX_EQ`` (--), ``YFEQ`` (-1.02%).

    Iter 54 (fee=12 bps, carry=5.5 bps/d, hold=5, cd=5):
    - OKX_3Y (1120d, n=48): [PA] tr=+0.90%, oW=75.0%, oo=+1.98%, oP=2.86, all=+1.35%, aW=62.5%, aP=1.79.
    - OKX_800d (n=41): [PA] tr=+2.62%, oW=76.5%, oo=+1.95%, oP=2.92, all=+2.34%, aW=70.7%, aP=2.93.
    - YF_C5 (730d, n=39): [PA] tr=+2.87%, oW=62.5%, oo=+1.35%, oP=1.89, all=+2.25%, aW=66.7%, aP=2.92.
    - 13/19 BOTH_PA plateau, 8/8 [PA] horizons, ov vs C15=26.8..29.2%, dSR=+0.028/+0.111/+0.102.
    """
    if not instrument_id.upper().endswith("_SPBDMFUT"):
        return None
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    closes = [b.close for b in wb]
    sma20 = _sma(closes[-20:])
    sma20_prev = _sma(closes[-21:-1])
    sma50 = _sma(closes[-50:])
    if sma20 >= sma50:
        return None
    if prev.high >= sma20_prev or last.high < sma20:
        return None
    if last.close <= last.open:
        return None
    cp = _bar_close_pos(last)
    if cp < 0.60:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 1.00 * avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_sma20_kiss_hv10_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Первый тест снизу SMA(20)={sma20:g} < SMA(50)={sma50:g} (крипто 24/7, без EMA)",
            f"зелёный отскок cp={cp:.2f} ≥ 0.60 на объёме {vol_ratio:.2f}× ≥ 1.00× (фейд в шорт)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_sw10_6_hv12_s50_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Fade a high-volume green bounce after a 6-bar sweep of the prior 10-bar low below SMA(50).

    Strictly scoped to crypto perpetuals on ``_SPBDMFUT`` (raw 24/7 ``bars[-120:]``).
    Zero EMA, zero SMA(20), zero oscillators, zero tolerance fudge (``<= base_lo``); excluded on
    ``TQ_wd`` (+0.06% [--]), ``SP2Y`` (-0.53%), ``YFF`` (-0.19%), ``OKX_EQ`` (+0.32% [--]), ``YFEQ`` (-0.01%).

    Iter 54 (fee=12 bps, carry=5.5 bps/d, hold=5, cd=5):
    - OKX_3Y (1120d, n=128): [PA] tr=+1.53%, oW=61.5%, oo=+1.79%, oP=2.21, all=+1.64%, aW=58.6%, aP=1.92.
    - OKX_800d (n=101): [PA] tr=+3.40%, oW=58.5%, oo=+1.06%, oP=1.62, all=+2.45%, aW=63.4%, aP=2.65.
    - YF_C5 (730d, n=74): [PA] tr=+2.63%, oW=53.3%, oo=+1.11%, oP=1.64, all=+2.01%, aW=58.1%, aP=2.16.
    - 10/17 BOTH_PA plateau (tol=1.003 neighbor), 6/8 [PA] horizons (tol=1.0), 68% non-spring5 (+1.72%).
    - 50/50 vs C15: SR 0.872->1.160 / 1.970->2.417 / 1.579->1.913, DD +38.2/+23.1/+23.1pp.
    """
    if not instrument_id.upper().endswith("_SPBDMFUT"):
        return None
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    sma50 = _sma([b.close for b in wb[-50:]])
    if last.close >= sma50:
        return None
    base_lo = min(b.low for b in wb[-16:-6])
    if min(b.low for b in wb[-6:]) > base_lo:
        return None
    if last.close <= prev.close or last.close <= last.open:
        return None
    cp = _bar_close_pos(last)
    if cp < 0.60:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 1.20 * avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_sw10_6_hv12_s50_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Тест/снятие 10д мин. ({base_lo:g}) за 6д ниже SMA(50)={sma50:g} (крипто 24/7, без EMA)",
            f"зелёный отскок cp={cp:.2f} ≥ 0.60 на объёме {vol_ratio:.2f}× ≥ 1.20× (фейд в шорт)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_fib618_30_hv10_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Fade the first kiss from below of the 61.8% Fib retracement of a 30d down-leg in bear regime.

    Strictly scoped to crypto perpetuals on ``_SPBDMFUT`` (raw 24/7 ``bars[-120:]``).
    Zero EMA, zero oscillators, zero ``lo5``; excludes redundant ``close > prev.close``.
    Excluded non-crypto slices (Iter 55, fee=12 bps, carry=5.5 bps/d, hold=5, cd=5):
    ``TQ_wd`` (-0.51%), ``TQ_rw`` (-0.31%), ``SP2Y`` (-0.81%), ``YFF`` (-0.75%),
    ``OKX_EQ`` (-1.42%), ``YFEQ`` (-0.97%).

    Iter 55:
    - OKX_3Y (1120d, n=48): [PA] tr=+0.75%, oW=75.0%, oo=+2.53%, oP=3.49, all=+1.49%, aW=62.5%, aP=1.99, T+=5/5.
    - OKX_800d (n=32): [PA] tr=+2.45%, oW=76.9%, oo=+2.12%, oP=3.29, all=+2.32%, aW=71.9%, aP=3.14.
    - YF_C5 (730d, n=28): [PA] tr=+2.48%, oW=75.0%, oo=+1.95%, oP=2.90, all=+2.25%, aW=71.4%, aP=3.40, T+=5/5.
    - 15/33 BOTH_PA plateau (7/7 cp_min, 0.55/0.60/0.618 ratio), 8/8 [PA] horizons, 6/6 controls crushed.
    - vs C17: ov=29.2%/37.5%/31.0%, uq=34/+2.10% | 20/+3.15% | 20/+2.52%, add_dSR=+0.120/+0.160/+0.202.
    - vs ALL17 SPBDMFUT SHORTs: uq=19/+1.54% | 11/+3.19% | 11/+2.80%, dSR=+0.042/+0.069/+0.110.
    """
    if not instrument_id.upper().endswith("_SPBDMFUT"):
        return None
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    sma20 = _sma([b.close for b in wb[-20:]])
    sma50 = _sma([b.close for b in wb[-50:]])
    if sma20 >= sma50:
        return None
    seg = wb[-31:-1]
    hi_i = max(range(len(seg) - 3), key=lambda k: seg[k].high)
    lo_i = min(range(hi_i + 1, len(seg)), key=lambda k: seg[k].low)
    hh = seg[hi_i].high
    ll = seg[lo_i].low
    if hh <= ll:
        return None
    lvl = ll + 0.618 * (hh - ll)
    if prev.high >= lvl or last.high < lvl:
        return None
    if last.close <= last.open:
        return None
    cp = _bar_close_pos(last)
    if cp < 0.60:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_fib618_30_hv10_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Первый тест снизу 61.8% Fib ({lvl:g}) импульса {hh:g}→{ll:g} при SMA(20)<SMA(50) (крипто 24/7)",
            f"зелёный отскок cp={cp:.2f} ≥ 0.60 на объёме {vol_ratio:.2f}× ≥ 1.00× (фейд сопротивления в шорт)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_bear_wick20_hv10_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a failed bearish sweep of the 20-weekday low with >=50% lower wick and red close.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators. Cross-class checks excluded ``TQ_wd`` (+0.22% [--]),
    ``OKX3`` (+1.03% [--]), ``YFC5`` (+1.41% [P-]), ``YFEQ`` (-2.19% [--]).

    Iter 55 (fee=12 bps, carry=5.5 bps/d, hold=5, cd=5):
    - SP2Y (16 roots, n=68): [PA] tr=+0.15%, oW=67.9%, oo=+0.65%, oP=1.73, all=+0.36%, 3/3 yrs >0, NO_NOVDEC [PA] +0.63%.
    - SP2Y_NOMET (n=54): [PA] all=+0.77%, aW=68.5%, aP=2.11, oP=2.60, tCl=+1.02, T+=10/12.
    - YFF 3Y (16 roots, n=30): [PA] tr=+1.08%, oW=66.7%, oo=+0.59%, oP=2.15, all=+0.88%, aW=70.0%, aP=2.69, 3/3 yrs >0.
    - 10/16 BOTH_PA plateau (lb=20/25/30, lw=0.45/0.50, vr=0..1.2, s50=True), 4/4 controls crushed.
    - vs ALL SPBFUT SHORTs: SP2Y ov=10.3% (uq=61/+0.33%, dSR=+0.042), YFF ov=16.7% (uq=25/+0.67%, dSR=+0.021).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    base_lo = min(b.low for b in wb[-21:-1])
    if last.low >= base_lo or last.close <= base_lo:
        return None
    lower_wick = (min(last.open, last.close) - last.low) / rng
    if lower_wick < 0.50:
        return None
    if last.close >= last.open:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bear_wick20_hv10_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Прокол 20д мин. ({base_lo:g}) с длинной нижней тенью {lower_wick:.0%} ≥ 50% (будни SPBFUT)",
            f"красное закрытие ниже открытия на объёме {vol_ratio:.2f}× ≥ 1.00× (слабость выкупа, шорт)",
        ),
        has_volume_confirm=True,
    )


def _spearman_rank_time(ys: Sequence[float]) -> float:
    """Tie-aware Spearman rank correlation of ``ys`` against time index ``0..n-1``."""
    n = len(ys)
    if n < 5:
        return 0.0
    order = sorted(range(n), key=lambda idx: ys[idx])
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i
        while j + 1 < n and ys[order[j + 1]] == ys[order[i]]:
            j += 1
        avg_r = 0.5 * (i + j)
        for k in range(i, j + 1):
            ranks[order[k]] = avg_r
        i = j + 1
    mx = (n - 1) / 2.0
    num = sum((idx - mx) * (ranks[idx] - mx) for idx in range(n))
    den = sum((idx - mx) ** 2 for idx in range(n))
    return num / den if den > 1e-12 else 0.0


def detect_swing_spear40_coiled2_s50_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long an inside-bar mother-high breakout in a Spearman rho(40) >= +0.40 uptrend above SMA(50).

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero hi(N) Donchian breakout, zero oscillators, zero Kendall/AC1/Runs. Cross-class
    checks excluded ``TQ_wd`` (-0.67%), ``OKX3`` (-0.43%), ``YFC5`` (-0.39%), ``OKX_EQ`` (-1.29%);
    ``YFEQ`` showed +1.98% [PA] (clue for future SPBDMFUT_CRYPTO/EQ split).

    Iter 56 (fee=12 bps, carry=5.5 bps/d, hold=5, cd=5):
    - SP2Y (16 roots, n=71): [PA] tr=+0.53%, oW=69.0%, oo=+1.06%, oP=2.02, all=+0.75%, aW=60.6%, aP=1.73,
      H=(+0.48,+1.00), tCl=+1.25, sh=0.14, 3/3 yrs >0, NO_NOVDEC [PA] +0.67%, SR=1.49, DD=-12.9%.
    - YFF 3Y (16 roots, n=73): [PA] tr=+0.12%, oW=56.7%, oo=+1.57%, oP=3.49, all=+0.71%, aW=57.5%, aP=2.08,
      H=(+0.01,+1.39), tCl=+1.84, sh=0.12, NO_NOVDEC [PA] +0.85%, SR=2.16, DD=-12.9%.
    - Plateau: 5/22 BOTH_PA and 22/22 STRONG_POS (all>+0.25%, oo>+0.30%, oP>=1.30 on both SP2Y+YFF).
    - Controls crushed: no_spear (+0.02%/-0.20%), zero_spear (+0.05%/-0.65%), inv_spear (-0.58%/-1.44%),
      no_ib (+0.19%/-0.06%), inv_S (-1.12%/-1.28%).
    - vs ALL 10 SPBFUT LONGs: SP2Y ov=36.6% (uq=45/+0.73%, add_dSR=+0.015, 50/50 dSR=+0.090 DD=+12.5pp);
      YFF ov=31.5% (uq=50/+0.33%, 50/50 dSR=+0.176 DD=+7.2pp).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    sma50 = sum(b.close for b in wb[-50:]) / 50.0
    if last.close <= sma50:
        return None
    rho40 = _spearman_rank_time([b.close for b in wb[-41:-1]])
    if rho40 < 0.40:
        return None
    mother = wb[-3]
    inside = wb[-2]
    if not (inside.high <= mother.high and inside.low >= mother.low):
        return None
    if last.close <= mother.high:
        return None
    cp = _bar_close_pos(last)
    if cp < 0.60:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 0.80 * avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_spear40_coiled2_s50_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ранговый тренд Спирмена ρ(40)={rho40:+.2f} ≥ +0.40 выше SMA(50) {sma50:g} (будни SPBFUT)",
            f"выход из внутреннего бара над макс. материнской свечи {mother.high:g} (cp={cp:.2f}, объём {vol_ratio:.2f}×)",
        ),
        has_volume_confirm=vol_ratio >= 1.0,
    )


def detect_swing_pb2_hv10_s50_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Fade a high-volume green reclaim after 2 consecutive red bars above SMA(50) on crypto 24/7.

    Strictly scoped to crypto perpetuals on ``_SPBDMFUT`` (raw 24/7 ``bars[-120:]``).
    Zero EMA, zero oscillators, zero ``lo5``. All 5 non-crypto slices excluded in Iter 58:
    ``SP2Y`` (-0.71%), ``YFF`` (-0.63%), ``TQ_wd`` (-0.24%), ``OKX_EQ`` (-0.77%), ``YFEQ`` (-0.40%).

    Iter 58 (fee=12 bps, carry=5.5 bps/d, hold=5, cd=5):
    - OKX_3Y (1120d, n=41): [PA] tr=+0.17%, oW=88.2%, oo=+3.35%, oP=10.09, all=+1.49%, aW=73.2%, aP=2.39,
      H=(+0.45,+2.48), 3/3 yrs >0, NO_NOVDEC [PA] (36/+1.66%, oP=22.48), NO_250302 [PA], T+=4/5 (TRX -1.41%).
    - OKX_800d (n=28): [PA] tr=+0.91%, oW=91.7%, oo=+3.74%, oP=17.56, all=+2.12%, aW=78.6%, aP=4.02, T+=4/5.
    - YF_C5 (731d, n=27): [PA] tr=+1.07%, oW=81.8%, oo=+2.90%, oP=5.41, all=+1.82%, aW=70.4%, aP=3.17, T+=4/5.
    - Plateau: 12/23 ALL3_PA (vr=0.85..1.05, s_w=40..60, cp=0.40..0.70, cd=3); controls crushed (inv_L -1.90%/-2.23%).
    - vs C13: ov=12.2%/14.3%/14.8%, uq=36/+1.12% | 24/+1.66% | 23/+1.24%, add_dSR=+0.063/+0.092/+0.095,
      50/50 dSR=+0.082/+0.163/+0.133, DD=+28.2/+29.5/+27.9pp.
    """
    if not instrument_id.upper().endswith("_SPBDMFUT"):
        return None
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev1 = wb[-2]
    prev2 = wb[-3]
    sma50 = _sma([b.close for b in wb[-50:]])
    if last.close <= sma50:
        return None
    if prev2.close >= prev2.open or prev1.close >= prev1.open:
        return None
    if last.close <= last.open or last.close <= prev1.high:
        return None
    cp = _bar_close_pos(last)
    if cp < 0.60:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_pb2_hv10_s50_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Фейд отскока после 2 красных свечей выше SMA(50) {sma50:g} (крипто 24/7)",
            f"зелёный пробой пред. макс. {prev1.high:g} (cp={cp:.2f} ≥ 0.60, объём {vol_ratio:.2f}× ≥ 1.00×, шорт)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_tax_bwick20_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red lower-wick 20-weekday-low sweep during the MOEX corporate tax window (DOM 18..28).

    Strictly scoped to ``_TQBR`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators. Captures distribution/cash-squeeze pressure
    during Russia's monthly mineral-extraction and corporate-profit tax payment window.

    Iter 59 (TQ_wd 61 shares, fee=12 bps, carry=5.5 bps/d, hold=5, cd=5):
    - [PA] n=161(o65), tr=+0.97%, oW=63.1%, oo=+0.92%, oP=1.74, all=+0.95%, aW=61.5%,
      H=(+0.90,+1.00), tCl=+2.43, sh=0.04, T+=38/58, SR=1.45, DD=-13.5%, LOO=[+0.80,+1.08]%,
      n2d=+0.65%, ex_vs_IMOEX=+0.42%, NO_ND [PA] (139/+0.74%, tCl=+2.29),
      3/3 FULL YEARS >0 (2024:60/+1.28%, 2025:40/+0.50%, 2026:61/+0.91%).
    - Plateau: 17/18 (94.4%) [PA] (16..27..18..31, lb=10..30, lw=0.35..0.55, vr=0.5/0.8, cd=3/7, s50_dn).
    - Horizons: 4/4 [PA] (h=3:+0.68%, h=5:+0.95%, h=7:+0.76%, h=10:+0.81%).
    - Causal & placebo controls crushed: OUT 18..28 TQ_wd [--] +0.14% (tCl=-0.56, DD=-67.6%),
      INV_L -1.42% (tCl=-3.60), PLACEBO YFF 18..28 -0.58% (OUT +0.34% [PA]), OKX3 tr=-1.59%, YFEQ -2.78%.
    - vs TQ_S_ALL(69, 44 573 trades): ov=3.7% (uq=155/+0.91%), addSR=+0.035, 50/50 dSR=+0.442 / DD=+55.6pp.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    dom = last.ts.day
    if dom < 18 or dom > 28:
        return None
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    base_lo = min(b.low for b in wb[-21:-1])
    if last.low >= base_lo or last.close <= base_lo:
        return None
    if last.close >= last.open:
        return None
    lower_wick = (min(last.open, last.close) - last.low) / rng
    if lower_wick < 0.45:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_tax_bwick20_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Налоговый период РФ ({dom}-е число месяца, окно 18–28, будни TQBR)",
            f"прокол 20д мин. ({base_lo:g}) с нижней тенью {lower_wick:.0%} ≥ 45% и красным закрытием (шорт)",
        ),
    )


def detect_swing_bwick20_grn_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a green lower-wick 20-weekday-low sweep (retail hammer trap) on MOEX ``_TQBR``.

    Strictly scoped to ``_TQBR`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators, zero calendar filter. Strictly disjoint
    (0 overlapping trades) from red-close ``swing_tax_bwick20_short``.

    Iter 60 (TQ_wd 61 shares, 3.1y, fee=12 bps, carry=5.5 bps/d, hold=5, cd=5):
    - [PA] n=562(o225), tr=+0.42%, oW=59.6%, oo=+0.86%, oP=1.88, all=+0.59%, aW=58.4%, aP=1.48,
      H=(+0.24,+0.95), tCl=+2.08, sh=0.03, T+=45/61, m=37, SR=1.20, DD=-26.6%,
      LOO=[+0.56,+0.64]%, n2d=+0.52%, n2m=+0.52%, ex_vs_IMOEX=+0.51% (23/37 mo>0),
      4/4 YEARS >0 (2023:+0.99%, 2024:+0.30%, 2025:+0.74%, 2026:+0.70%);
      LIVE_2Y_WIN [PA] n=356(143), +0.72%, oP=1.89, H=(+0.66,+0.77), tCl=+2.32, SR=1.64, DD=-16.3%.
    - Plateau: 15/15 (100.0%) [PA] (lb=10..30, lw=0.35..0.55, vr=0.5..1.2, cd=3/7); Horizons: 3/4 [PA] (h=3/5/10).
    - Controls: INV_LONG [--] -1.20% (tCl=-4.30, DD=-170.4%); raw_no_wd +0.45% (oP=1.51);
      red_only no-tax +0.47% (oP=1.35, ex=+0.29%). Non-TQBR excluded: SP2Y -0.00%, YFF -0.51%,
      YFEQ -2.75%, OKX3 [--] oP=1.14.
    - Orthogonality: 0 overlap vs tax_bwick20_short; ov_TQ_S(68 dets)=6.2% (UQ=527/+0.52%, oP=1.68);
      50/50 vs ALL_TQ_S: SR 1.038->1.326 (+0.288), DD -106.8%->-57.3% (+49.5pp).
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    base_lo = min(b.low for b in wb[-21:-1])
    if last.low >= base_lo or last.close <= base_lo:
        return None
    if last.close <= last.open:
        return None
    lower_wick = (min(last.open, last.close) - last.low) / rng
    if lower_wick < 0.45:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bwick20_grn_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ловушка зелёного молота на 20д мин. ({base_lo:g}, будни TQBR)",
            f"нижняя тень {lower_wick:.0%} ≥ 45% и зелёное закрытие выше проколотого уровня (шорт)",
        ),
    )


def detect_swing_g2_uwick40_vr08_s50_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short an upper-wick >=40% rejection pushing above prev.high after 2 green bars below SMA(50).

    Strictly scoped to crypto perpetuals on ``_SPBDMFUT`` (raw 24/7 ``bars[-120:]``).
    Zero EMA, zero oscillators, zero ``lo5``. All 5 non-crypto slices excluded in Iter 59:
    ``SP2Y`` (-0.22%), ``YFF`` (-0.66%), ``TQ_wd`` (+0.34% [--]), ``OKX_EQ`` (+1.80% [--]), ``YFEQ`` (-0.09%).

    Iter 59 (fee=12 bps, carry=5.5 bps/d, hold=5, cd=5):
    - OKX_3Y (1120d, n=67): [PA] tr=+1.08%, oW=70.4%, oo=+1.08%, oP=1.81, all=+1.08%, aW=61.2%, aP=1.63,
      H=(+1.43,+0.73), tCl=+1.96, T+=4/5 (TRX -0.34%), 3/3 yrs >0 (2024:+0.81%, 2025:+1.17%, 2026:+1.08%),
      SR=1.13, DD=-17.9%, NO_250302 [PA].
    - OKX_800d (n=57): [PA] all=+1.13%, oP=1.76, tCl=+2.06, NO_ND [PA] +1.21%, SR=1.39, DD=-17.9%.
    - YF_C5 (731d, n=53): [PA] all=+0.91%, oP=1.59, tCl=+1.52, T+=5/5, SR=1.07, DD=-21.0%.
    - Plateau: 13/17 ALL3_PA (uw=0.25..0.45, vr=0.6..0.8, sw=35..70, cd=3/7); Horizons: 8/8 [PA].
    - Controls crushed: vr0, no_g2, 1g_only, inv_s50, no_s50, inv_L (-1.68%/-1.49%).
    - vs C14: ov=9.0%/8.8%/5.7% (uq=61/+1.23% | 52/+1.37% | 50/+0.91%), add_dSR=+0.267/+0.387/+0.104,
      50/50 dSR=+0.226/+0.232/+0.108, DD=+37.1/+23.0/+18.2pp.
    """
    if not instrument_id.upper().endswith("_SPBDMFUT"):
        return None
    if not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = bars[-120:]
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev1 = wb[-2]
    prev2 = wb[-3]
    sma50 = _sma([b.close for b in wb[-50:]])
    if last.close >= sma50:
        return None
    if prev2.close <= prev2.open or prev1.close <= prev1.open:
        return None
    if last.high <= prev1.high:
        return None
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    upper_wick = (last.high - max(last.open, last.close)) / rng
    if upper_wick < 0.40:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 0.80 * avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_g2_uwick40_vr08_s50_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Вынос выше пред. макс. ({prev1.high:g}) после 2 зелёных свечей ниже SMA(50) {sma50:g} (крипто 24/7)",
            f"верхняя тень отторжения {upper_wick:.0%} ≥ 40% (объём {vol_ratio:.2f}× ≥ 0.80×, шорт)",
        ),
        has_volume_confirm=vol_ratio >= 1.0,
    )


def detect_swing_grn_lo20_cp60_nolw_hv08_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a non-hammer green reclaim trap at a 20d low (0% overlap vs bwick20_grn_short).

    Strictly scoped to MOEX ``_TQBR`` weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators, zero calendar; complements ``bwick20_grn_short``
    (which captures ``lower_wick >= 0.45``) by isolating strong-body / high-close-position
    green reclaims (``close_pos >= 0.60``, ``lower_wick < 0.45``, ``vol >= 0.80x avg20_vol``).

    Iter 61 (TQ_wd 61 stocks, 3.1y, fee=12 bps, carry=5.5 bps/d, hold=5, cd=5):
    - [PA] n=487(o195), tr=+0.48%, oW=63.1%, oo=+0.87%, oP=1.72, all=+0.64%, aW=61.2%, aP=1.46,
      H=(+0.57,+0.70), tCl=+1.53, ex=+0.44%, sh=0.04, T+=40/61, SR=0.86, DD=-28.2%,
      LOO=[+0.57,+0.68]%, n2d=+0.58%, n2m=+0.27%, NO_NOVDEC [PA] (+0.53%, ex=+0.30%, H1=+0.59),
      LIVE_2Y [PA] (337/+0.60%, oP=1.65, ex=+0.46%), 3/3 full years >0 (24:+1.11, 25:+0.38, 26:+0.87; 23:21/-1.66).
    - Plateau: 40/45 (88.9%) [PA] (lb=10..30, cp=0.55..0.65, vr=0.0..1.0);
      Horizons: 4/4 [PA] monotonic (h=3:+0.44%, h=5:+0.64%, h=7:+0.70%, h=10:+0.77%).
    - Controls: INV_L -1.16% (tCl=-2.57); SP2Y -0.26%, YFF oP=0.99, YFEQ -1.23% (crypto kept excluded:
      ovC=57-68% and YFC5 50/50 SR -0.058).
    - Orthogonality: ovBG=0.0%, ovTX=0.0%, ovALL_TQ_S=7.8%, uq=449/487 (+0.56%);
      50/50 TQ_S SR 0.947->1.177 (+0.230), DD -115.1%->-62.5% (+52.6pp).
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    base_lo = min(b.low for b in wb[-21:-1])
    if not (last.low < base_lo < last.close):
        return None
    if last.close <= last.open:
        return None
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    close_pos = (last.close - last.low) / rng
    lower_wick = (min(last.open, last.close) - last.low) / rng
    if close_pos < 0.60 or lower_wick >= 0.45:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 0.80 * avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    vol_ratio = last.volume / avg_vol
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_grn_lo20_cp60_nolw_hv08_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ловушка зелёного выкупа 20д мин. ({base_lo:g}) без молота (тень {lower_wick:.0%} < 45%, будни TQBR)",
            f"закрытие в верхней зоне ({close_pos:.0%} ≥ 60%, объём {vol_ratio:.2f}× ≥ 0.80×, шорт)",
        ),
        has_volume_confirm=vol_ratio >= 1.0,
    )


def detect_swing_oi_jnz_m10_2red_grn_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a green dead-cat bounce (cp >= 0.50) after 2 red bars backed by FUTOI jur-net Z60 <= -1.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators, zero ``bwick``/``NR7``; 4-tuple ClickHouse compatible.

    Iter 62 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=293(o118), tr=+0.42%, oW=59.3%, oo=+0.65%, oP=1.54, all=+0.51%, aW=58.0%, aP=1.44,
      H=(+0.55,+0.47), tCl=+1.91, sh=0.09, T+=13/16, m=33, SR=2.09, DD=-30.7%,
      LOO=[+0.43,+0.59]%, n2d=+0.42%, n2m=+0.35%, seam=3,
      NO_NOVDEC [PA] (251/+0.76%, oW=62.4%, oo=+0.95%, oP=1.84, tCl=+2.65, SR=3.15, DD=-16.1%),
      3/4 [PA] sectors (NO_ENR +0.58%, NO_FX +0.54%, NO_EQ +0.46%; NO_MET -- +0.44%/oo=+0.18%),
      3/3 FULL YEARS >0 (2024:89/+0.28%, 2025:116/+0.37%, 2026:88/+0.94%).
    - Plateau: 27/48 (56.2%) [PA] (w=45..90, z=-0.8..-1.2, cp=0.0..0.60); cd=3 [PA] (344/+0.47%);
      Horizons: 3/4 [PA] monotonic (h=5:+0.51%, h=7:+0.53%, h=10:+0.57%; h=3:+0.26%).
    - Controls crushed: NOT_OI [--] (731/-0.39%, oo=-0.35%, tCl=-2.34, DD=-160.3%),
      INV_OI [--] (196/-0.31%, oP=0.70, tCl=-1.46), NO_OI [--] (988/-0.10%),
      NO_PAT [--] (2231/-0.16%), INV_LONG [--] (293/-0.98%, tCl=-3.91, T+=2/16, DD=-190.2%),
      1RED_ONLY [--] (447/+0.20%, oo=-0.03%), 3RED_ONLY [PA] (168/+0.65%, aW=61.3%, SR=2.37).
    - Orthogonality: ovOI=0.0% (0/293!), ovALL=3.8% (11/293), uq=282/+0.50%;
      50/50 OI_S SR 0.705->1.242 (+0.537), DD -110.6%->-60.8% (+49.8pp);
      50/50 ALL_SP_S SR -0.088->+0.539 (+0.627), DD -121.9%->-69.8% (+52.1pp).
    - Subsumes watchlist oi_jlsz_m10_bwick10_grn_s50_short (excl 2red -> oo=-0.35%, oP=0.80).
    - TQBR excluded (ex_vs_IMOEX=+0.04..+0.15%, NOT_OI ex=+0.27%).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev1 = wb[-2]
    prev2 = wb[-3]
    if prev2.close >= prev2.open or prev1.close >= prev1.open:
        return None
    if last.close <= last.open:
        return None
    if _bar_close_pos(last) < 0.50:
        return None
    jn_z = _causal_jur_net_zscore(positioning_history, last.ts.strftime("%Y-%m-%d"), window=60)
    if jn_z is None or jn_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jnz_m10_2red_grn_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Юрлица MOEX FUTOI: нетто Z₆₀={jn_z:.2f} ≤ −1.00 (t-1, будни SPBFUT)",
            "фейд зелёного отскока (cp ≥ 50%) после 2 красных свечей (шорт)",
        ),
        positioning_aligned=True,
    )


def _causal_jur_net_and_oi_delta_zscores(
    history: Sequence[FortsPositioningPoint],
    bar_date_iso: str,
    *,
    window: int = 60,
    lag: int = 5,
    max_staleness_days: int = 10,
) -> tuple[float, float] | None:
    """Compute strictly causal ``t-1`` Z-scores of ``lag``-day juridical net & OI changes.

    4-tuple ClickHouse compatible: ``(trade_date, total_oi, retail_long_pct, jur_net, ...)``.
    Applies the ``0.4..2.5`` OI jump guard to both the 1-day ratio at ``t-1`` and every
    ``lag``-day ratio inside the trailing ``window``.
    """
    if len(history) < window + lag + 1:
        return None
    ordered = sorted(history, key=lambda r: r[0])
    dates = [r[0] for r in ordered]
    pi = bisect.bisect_left(dates, bar_date_iso) - 1
    if pi < window + lag:
        return None
    cur_pt = ordered[pi]
    prev_pt = ordered[pi - 1]
    lag_pt = ordered[pi - lag]
    cur_date, cur_oi, cur_jn = cur_pt[0], cur_pt[1], cur_pt[3]
    prev_oi = prev_pt[1]
    lag_oi, lag_jn = lag_pt[1], lag_pt[3]
    if (date.fromisoformat(bar_date_iso) - date.fromisoformat(cur_date)).days > max_staleness_days:
        return None
    if cur_oi <= 0 or prev_oi <= 0 or lag_oi <= 0:
        return None
    r1 = cur_oi / prev_oi
    rl = cur_oi / lag_oi
    if r1 < 0.4 or r1 > 2.5 or rl < 0.4 or rl > 2.5:
        return None
    djn_vals: list[float] = []
    doi_vals: list[float] = []
    for j in range(pi - window + 1, pi + 1):
        p1 = ordered[j]
        p0 = ordered[j - lag]
        if p1[1] <= 0 or p0[1] <= 0:
            continue
        rat = p1[1] / p0[1]
        if rat < 0.4 or rat > 2.5:
            continue
        djn_vals.append(float(p1[3] - p0[3]))
        doi_vals.append(float(p1[1] - p0[1]))
    min_pts = max(20, int(window * 0.6))
    if len(djn_vals) < min_pts or len(doi_vals) < min_pts:
        return None
    m_jn = sum(djn_vals) / len(djn_vals)
    sd_jn = math.sqrt(sum((v - m_jn) ** 2 for v in djn_vals) / len(djn_vals))
    m_oi = sum(doi_vals) / len(doi_vals)
    sd_oi = math.sqrt(sum((v - m_oi) ** 2 for v in doi_vals) / len(doi_vals))
    if sd_jn <= 1e-12 or sd_oi <= 1e-12:
        return None
    return ((float(cur_jn - lag_jn) - m_jn) / sd_jn, (float(cur_oi - lag_oi) - m_oi) / sd_oi)


def detect_swing_oi_jlsz_m10_2red_doji_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a doji stall (|C-O|/(H-L) <= 0.25) after 2 red bars with FUTOI jls Z60 <= -1.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 6-tuple ClickHouse compatible.

    Iter 63 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=141(o57), tr=+0.35%, oW=63.2%, oo=+1.21%, oP=2.16, all=+0.70%, aW=58.2%, aP=1.65,
      H=(+0.41,+0.97), tCl=+2.69, sh=0.11, T+=11/16, m=32, SR=3.85, DD=-13.5%,
      LOO=[+0.39,+0.79]%, n2d=+0.57%, n2m=+0.51%, seam=2, ex=+0.83%,
      NO_NOVDEC [PA] (+0.75%, SR=4.19), 4/4 [PA] sectors, 3/3 years >0 (24:+0.18, 25:+0.21, 26:+1.88).
    - Plateau: 37/48 (77.1%) [PA]; Horizons: 3/4 [PA] (h=5:+0.70, h=7:+0.68, h=10:+0.76); CD=3/7 [PA].
    - Orthogonality: ovOI=35.5%, ov_2red_grn=19.1%, ov_ib_s50=3.5%, ovALL=41.1%, uq=83/+0.45%,
      excl_2rg [PA] (114/+0.61%, tCl=+2.15), 50/50 OI_S SR 1.001->1.616 (+0.615, DD+63.2pp),
      ALL_SP_S SR -0.042->+0.679 (+0.720, DD+66.2pp). Both DOJI_RED (+0.89%) & DOJI_GRN (+0.75%) [PA].
    - Controls crushed: NOT_OI -0.02%, INV_OI +0.08%, NO_OI +0.18%, NO_PAT -0.01%, INV_LONG -1.26% (tCl=-4.91),
      1RED_ONLY +0.25%. TQBR excluded (+0.15%, ex=+0.00%, tCl=-0.78).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev1 = wb[-2]
    prev2 = wb[-3]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if prev2.close >= prev2.open or prev1.close >= prev1.open:
        return None
    if abs(last.close - last.open) / rng > 0.25:
        return None
    jls_z = _causal_jur_long_share_zscore(positioning_history, last.ts.strftime("%Y-%m-%d"), window=60)
    if jls_z is None or jls_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jlsz_m10_2red_doji_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Снижение доли лонгов юрлиц MOEX FUTOI (Z₆₀={jls_z:+.2f} ≤ −1.00, t-1, будни SPBFUT)",
            "пауза-доджи (|тело|/диапазон ≤ 25%) после 2 красных свечей (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_jlsz_m10_2red_ib_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red inside bar after 2 red bars backed by causal t-1 FUTOI jls Z60 <= -1.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 6-tuple ClickHouse compatible.

    Iter 63 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=36(o15), tr=+1.44%, oW=66.7%, oo=+1.19%, oP=2.33, all=+1.34%, aW=72.2%, aP=2.76,
      H=(+1.22,+1.46), tCl=+2.08, sh=0.14, T+=14/15, m=20, SR=5.83, DD=-8.3%,
      LOO=[+1.07,+1.49]%, n2d=+1.01%, n2m=+0.94%, seam=1, ex=+0.51%,
      NO_NOVDEC [PA] (+0.94%), 3/3 sectors >=20 [PA] (NO_ENR +1.13, NO_MET +1.37, NO_FX +1.52 [13/13]),
      3/3 years >0 (24:+0.77, 25:+1.21, 26:+2.03).
    - Plateau: 16/16 (100.0%) [PA]; Horizons: 4/4 [PA] (+0.50/+1.34/+1.18/+1.46%); CD=3/7 [PA].
    - Orthogonality: ov_2red_grn=0.0%, ov_doji=27.0%, ov_ib_s50=35.1%, ovOI=36.1%, ovALL=47.2%, uq=19/+1.24%,
      50/50 OI_S SR +0.270 (DD+56.2pp), ALL_SP_S SR +0.313 (DD+60.2pp).
    - Controls crushed: NOT_OI +0.13% (tr=-0.49%), INV_OI tr=-0.29%, NO_OI tr=-0.06%,
      INV_LONG -2.07% (tCl=-3.45, DD=-61.3%). TQBR excluded (-0.01%, ex=-0.76%).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev1 = wb[-2]
    prev2 = wb[-3]
    if prev2.close >= prev2.open or prev1.close >= prev1.open:
        return None
    if not (last.high <= prev1.high and last.low >= prev1.low and last.close < last.open):
        return None
    jls_z = _causal_jur_long_share_zscore(positioning_history, last.ts.strftime("%Y-%m-%d"), window=60)
    if jls_z is None or jls_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jlsz_m10_2red_ib_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Снижение доли лонгов юрлиц MOEX FUTOI (Z₆₀={jls_z:+.2f} ≤ −1.00, t-1, будни SPBFUT)",
            "красный внутренний бар после 2 красных свечей (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_djnz5_p10_doip_2grn_red_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Long a 1-bar red pullback after 2 green bars backed by 5d FUTOI jur-net + OI inflow.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero Donchian ``hi(N)``; 4-tuple ClickHouse compatible.

    Iter 63 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=57(o23), tr=+0.69%, oW=69.6%, oo=+1.61%, oP=2.39, all=+1.06%, aW=64.9%, aP=1.99,
      H=(+0.74,+1.37), tCl=+2.13, sh=0.14, T+=9/14, m=26, SR=4.60, DD=-11.7%,
      LOO=[+0.70,+1.21]%, n2d=+0.78%, n2m=+0.67%, seam=2, ex=+0.42%,
      NO_NOVDEC [PA] (+0.86%), 4/4 [PA] sectors, 3/3 years >0 (24:+0.70, 25:+1.32, 26:+0.93).
    - Plateau: 37/108 (34.3%) [PA] (w=45..75, lag=3..10, djz=0.7..1.3, doiz=0.0..0.5);
      Horizons: 4/4 [PA] (+0.57/+1.06/+0.95/+0.87%); CD=3/7 [PA].
    - Orthogonality: ov_OI_L=0.0%, ov_ALL_SP_L=0.0%, uq=57/57 (+1.06%),
      50/50 ALL_SP_L SR 2.137->2.613 (+0.476), DD -34.5%->-19.6% (+14.9pp).
    - 8/8 controls crushed: NOT_OI -0.41%, NO_DOIP -0.18%, NO_DJNZ -0.06%, INV_DJNZ -0.58%,
      INV_DOIZ -0.24%, INV_SHORT -1.43% (tCl=-3.26), NO_PAT -0.29%, 1GRN_ONLY -0.82%.
      TQBR excluded (-1.37%, tCl=-2.75, 0/3 yrs >0).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev1 = wb[-2]
    prev2 = wb[-3]
    if prev2.close <= prev2.open or prev1.close <= prev1.open:
        return None
    if last.close >= last.open:
        return None
    deltas = _causal_jur_net_and_oi_delta_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60, lag=5
    )
    if deltas is None:
        return None
    djn_z, doi_z = deltas
    if djn_z < 1.0 or doi_z < 0.5:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_djnz5_p10_doip_2grn_red_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Приток юрлиц MOEX FUTOI за 5д: Δнетто Z₆₀={djn_z:+.2f} ≥ +1.00, ΔOI Z₆₀={doi_z:+.2f} ≥ +0.50 (t-1)",
            "красный откат после 2 зелёных свечей (лонг продолжения)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_fsb_jn7_inside_doji_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short an inside doji after 7d FUTOI fresh short buildup (jur-net drop + OI expansion).

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.

    Iter 64 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=41(o17), tr=+0.89%, oW=70.6%, oo=+1.18%, oP=2.68, all=+1.01%, aW=65.9%, aP=2.14,
      H=(+1.08,+0.94), tCl=+2.13, sh=0.17, T+=11/15, m=21, SR=5.55, DD=-7.3%,
      LOO=[+0.68,+1.30]%, n2d=+0.66%, n2m=+0.64%, seam=0,
      NO_NOVDEC [PA] (+0.77%, tCl=+1.59, SR=4.33), 3/4 [PA] sectors (NO_EQ +1.73%),
      3/3 years >0 (24:+1.57, 25:+0.91, 26:+0.92).
    - Plateau: 67/108 (62.0%) [PA] (w=45..75, lag=3..10, djz=-0.8..-1.2, doiz=0.3..0.7);
      bf<=0.20..0.35 4/4 [PA]; cd=3/5/7 3/3 [PA]; Horizons 4/4 [PA] (+0.60/+1.01/+0.88/+0.98%).
    - Orthogonality: ovOI=24.4%, ovALL=26.8%, uq=30/41 (+1.00%),
      50/50 OI_S SR 1.245->1.509 (+0.264), DD +51.6pp; ALL_SP_S SR 0.022->0.339 (+0.316), DD +66.6pp.
    - Controls crushed: INV_LONG -1.29% (tCl=-2.46), NOT_OI -0.12% (DD=-101.5%), TQBR -0.23%.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if last.high > prev.high or last.low < prev.low:
        return None
    if abs(last.close - last.open) / rng > 0.25:
        return None
    deltas = _causal_jur_net_and_oi_delta_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60, lag=7
    )
    if deltas is None:
        return None
    djn_z, doi_z = deltas
    if djn_z > -1.0 or doi_z < 0.5:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_fsb_jn7_inside_doji_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Набор шортов юрлиц MOEX FUTOI за 7д: Δнетто Z₆₀={djn_z:+.2f} ≤ −1.00, ΔOI Z₆₀={doi_z:+.2f} ≥ +0.50 (t-1)",
            "внутренний доджи (|тело| ≤ 25% диапазона, шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_lliq_jn5_grn_brk_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Long a green break above prev.high after 5d FUTOI long-liquidation exhaustion.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero Donchian ``hi(N)``; 4-tuple ClickHouse compatible.

    Iter 64 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=44(o18), tr=+0.77%, oW=66.7%, oo=+0.76%, oP=1.74, all=+0.76%, aW=65.9%, aP=1.88,
      H=(+0.58,+0.95), tCl=+1.95, sh=0.16, T+=9/13, m=22, SR=4.97, DD=-8.1%,
      LOO=[+0.43,+1.06]%, n2d=+0.42%, n2m=+0.41%, seam=1,
      NO_NOVDEC [PA] (+1.21%, oP=2.98, tCl=+2.62, SR=7.46, DD=-5.4%),
      4/4 [PA] sectors, 3/3 years >0 (24:+1.03, 25:+0.34, 26:+1.21).
    - Monotonic 3x3 grid at (w=60, lag=5): tz=-1.0/-1.2 x toi=-0.3/-0.5/-0.7 -> 6/6 [PA];
      cp>=0.40..0.70 4/4 [PA]; cd=5/7 [PA]; Horizons 4/4 [PA] (+0.64/+0.76/+1.11/+1.38%).
      (Caveat: wider w=45..75 x lag=3..7 grid = 15/81 [PA], cd=3 oP=1.03.)
    - Orthogonality: ovOI=2.3%, ovALL=11.4%, uq=39/44 (+0.57%),
      50/50 OI_L SR 5.291->5.343 (+0.052), DD +7.3pp; ALL_SP_L SR 2.575->2.848 (+0.272), DD +20.9pp.
    - 7/7 controls crushed: INV_SHORT -1.30% (tCl=-2.93), NOT_OI -0.34%, NO_DOI -0.17%,
      NO_DJN -0.33%, INV_DJN -0.04%, INV_DOI -0.17%, NO_PAT +0.05%, TQBR -0.03%.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.close <= last.open or last.close <= prev.high:
        return None
    if _bar_close_pos(last) < 0.60:
        return None
    deltas = _causal_jur_net_and_oi_delta_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60, lag=5
    )
    if deltas is None:
        return None
    djn_z, doi_z = deltas
    if djn_z > -1.0 or doi_z > -0.5:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_lliq_jn5_grn_brk_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Капитуляция лонгов юрлиц MOEX FUTOI за 5д: Δнетто Z₆₀={djn_z:+.2f} ≤ −1.00, ΔOI Z₆₀={doi_z:+.2f} ≤ −0.50 (t-1)",
            "зелёный пробой максимума пред. дня (cp ≥ 60%, лонг разворота)",
        ),
        positioning_aligned=True,
    )


def _causal_retail_and_jur_net_delta_zscores(
    history: Sequence[FortsPositioningPoint],
    bar_date_iso: str,
    *,
    window: int = 60,
    lag: int = 7,
    max_staleness_days: int = 10,
) -> tuple[float, float] | None:
    """Compute strictly causal ``t-1`` Z-scores of ``lag``-day retail_long_pct & jur_net changes.

    4-tuple ClickHouse compatible: ``(trade_date, total_oi, retail_long_pct, jur_net, ...)``.
    Applies the ``0.4..2.5`` OI jump guard to both the 1-day ratio at ``t-1`` and every
    ``lag``-day ratio inside the trailing ``window``.
    """
    if len(history) < window + lag + 1:
        return None
    ordered = sorted(history, key=lambda r: r[0])
    dates = [r[0] for r in ordered]
    pi = bisect.bisect_left(dates, bar_date_iso) - 1
    if pi < window + lag:
        return None
    cur_pt = ordered[pi]
    prev_pt = ordered[pi - 1]
    lag_pt = ordered[pi - lag]
    cur_date, cur_oi, cur_rl, cur_jn = cur_pt[0], cur_pt[1], cur_pt[2], cur_pt[3]
    prev_oi = prev_pt[1]
    lag_oi, lag_rl, lag_jn = lag_pt[1], lag_pt[2], lag_pt[3]
    if (date.fromisoformat(bar_date_iso) - date.fromisoformat(cur_date)).days > max_staleness_days:
        return None
    if cur_oi <= 0 or prev_oi <= 0 or lag_oi <= 0:
        return None
    r1 = cur_oi / prev_oi
    rl = cur_oi / lag_oi
    if r1 < 0.4 or r1 > 2.5 or rl < 0.4 or rl > 2.5:
        return None
    drl_vals: list[float] = []
    djn_vals: list[float] = []
    for j in range(pi - window + 1, pi + 1):
        p1 = ordered[j]
        p0 = ordered[j - lag]
        if p1[1] <= 0 or p0[1] <= 0:
            continue
        rat = p1[1] / p0[1]
        if rat < 0.4 or rat > 2.5:
            continue
        drl_vals.append(float(p1[2] - p0[2]))
        djn_vals.append(float(p1[3] - p0[3]))
    min_pts = max(20, int(window * 0.6))
    if len(drl_vals) < min_pts or len(djn_vals) < min_pts:
        return None
    m_rl = sum(drl_vals) / len(drl_vals)
    sd_rl = math.sqrt(sum((v - m_rl) ** 2 for v in drl_vals) / len(drl_vals))
    m_jn = sum(djn_vals) / len(djn_vals)
    sd_jn = math.sqrt(sum((v - m_jn) ** 2 for v in djn_vals) / len(djn_vals))
    if sd_rl <= 1e-12 or sd_jn <= 1e-12:
        return None
    return ((float(cur_rl - lag_rl) - m_rl) / sd_rl, (float(cur_jn - lag_jn) - m_jn) / sd_jn)


def detect_swing_oi_dspread7_coiled2_doji_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a doji after a prior inside bar on 7d retail-minus-juridical flow divergence.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.

    Iter 65 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=51(o21), tr=+0.71%, oW=66.7%, oo=+1.89%, oP=3.85, all=+1.20%, aW=68.6%, aP=2.35,
      H=(+0.58,+1.79), tCl=+2.18, sh=0.10, T+=10/15, m=26, SR=4.99, DD=-11.3%,
      LOO=[+0.99,+1.40]%, n2d=+0.89%, n2m=+0.68%, seam=1,
      NO_NOVDEC [PA] (+1.41%, oP=5.78, tCl=+2.21, SR=5.41), 3/4 [PA] sectors (NO_EQ +1.09%),
      3/3 years >0 (24:+0.43, 25:+0.58, 26:+2.53).
    - Plateau: bf<=0.20..0.35 4/4 [PA], cd=3/5/7 3/3 [PA], w=60 L=6/7/8 3/3 [PA],
      full grid (w x L x th)=36/90 (40.0%) [PA]; Horizons 3/4 [PA] (h=5/7/10; h=3 +0.80%).
    - Controls crushed: INV_DIR -1.74% (tCl=-3.31), NOT_FLOW -0.16%, INV_FLOW -0.92%,
      NO_IB +0.15%, NO_DOJI +0.16%, NO_PAT -0.16%; spread beats NO_DRLZ (+1.12%) & NO_DJNZ (+0.88%).
      Cross-class TQBR also [PA] (n=35, +0.75%, oP=2.28).
    - Orthogonality: ovOI=13.7%, ovALL=29.4%, uq_vs_OI=42/51 (+0.90%), max_ov=fsb_jn7 (4/51);
      50/50 OI_S SR 1.164->1.500 (+0.335), DD+53.6pp; ALL_SP_S SR 0.158->0.552 (+0.395), DD+65.1pp.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev, mother = wb[-1], wb[-2], wb[-3]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if prev.high > mother.high or prev.low < mother.low:
        return None
    if abs(last.close - last.open) / rng > 0.25:
        return None
    deltas = _causal_retail_and_jur_net_delta_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60, lag=7
    )
    if deltas is None:
        return None
    drl_z, djn_z = deltas
    spread_z = drl_z - djn_z
    if spread_z < 2.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_dspread7_coiled2_doji_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Расхождение потоков MOEX FUTOI за 7д: Δфиз% Z₆₀ − Δюр.нетто Z₆₀ = {spread_z:+.2f} ≥ +2.00 (t-1)",
            "доджи (|тело| ≤ 25%) после внутреннего бара (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_djnz7_inside_red_hi_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red inside bar closing in upper half after 7d FUTOI jur-net outflow.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.

    Iter 65 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=36(o15), tr=+1.64%, oW=80.0%, oo=+1.46%, oP=2.91, all=+1.56%, aW=80.6%,
      H=(+1.42,+1.71), tCl=+3.70, T+=11/13, m=23, SR=10.07, DD=-5.4%, LOO=[+1.30,+1.78]%,
      NO_NOVDEC [PA] (+1.48%, tCl=+3.33, SR=9.34), 3/4 [PA] sectors, 3/4 [PA] horizons,
      3/3 years >0 (24:+2.39, 25:+1.08, 26:+1.46).
    - Plateau: 36/45 (80.0%) [PA] (w=45..75, lag=4..8, th=-0.8..-1.2).
    - Controls crushed: INV_LONG -1.88% (tCl=-4.51, SR=-12.27), NO_OI -0.02%,
      NOT_OI -0.51% (tCl=-1.93), INV_OI -1.24% (oW=18.2%, oP=0.31), TQBR -0.08% tr.
    - Orthogonality: uq_vs_OI=13/36 (+1.43%; ov: jnz_ib_red_s50=16, fsb_jn7=9),
      mutual overlap vs dspread7_coiled2_doji = 1/36;
      50/50 OI_S SR 1.164->1.576 (+0.411), DD -104.7%->-49.0% (+55.7pp).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if last.high > prev.high or last.low < prev.low:
        return None
    if last.close >= last.open:
        return None
    if (last.close - last.low) / rng < 0.45:
        return None
    deltas = _causal_jur_net_and_oi_delta_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60, lag=7
    )
    if deltas is None:
        return None
    djn_z, _ = deltas
    if djn_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_djnz7_inside_red_hi_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Отток юрлиц MOEX FUTOI за 7д: Δнетто Z₆₀={djn_z:+.2f} ≤ −1.00 (t-1)",
            "красный внутренний бар с закрытием в верхней половине (cp ≥ 45%, шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_gap_dn_hv15_grn_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume green gap-down bounce trap on MOEX equities (zero EMA/lo20/calendar).

    Strictly scoped to ``_TQBR`` on weekday bars (``_weekday_bars(bars[-120:])``).

    Iter 66 (TQ_wd 61 stocks, 3.1y, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=129(o52), tr=+1.06%, oW=65.4%, oo=+1.71%, oP=2.22, all=+1.32%, aW=65.1%, aP=1.96,
      ex_vs_IMOEX=+0.68%, H=(+1.41,+1.24), tCl=+3.15, T+=38/55, m=33, SR=5.46, DD=-18.1%,
      LOO=[+1.10,+1.51]%, n2d=+1.04%, 4/4 years >0 (23:+0.45, 24:+1.64, 25:+1.05, 26:+1.44).
    - NOT a dividend-gap artifact: NO_MAYJUL [PA] n=78 +2.03% (oW=81.2%, oP=4.77, ex=+1.21%,
      tCl=+3.26) vs MAYJUL [--] +0.24% (ex=-0.14%); gap in [-6%,-1.5%] gives n=90 +1.49%.
    - NO_NOVDEC [PA] (+0.78%, oP=1.60, tCl=+2.16); LIVE_2Y [PA] (+1.23%, tCl=+2.34);
      BASE_RW [PA] (+1.04%, ex=+0.99%).
    - Plateau: 28/30 (93.3%) [PA] (gap<=-1.0..-2.5% x vr=1.0..2.0);
      Horizons: 4/4 [PA] monotonic (h=3:+1.02, h=5:+1.32, h=7:+1.68, h=10:+1.75%, ex=+0.68..+1.48%).
    - Controls crushed: INV_LONG -1.88% (tCl=-4.45), LOW_VOL +0.69% (ex=-0.91%, tCl=-0.35),
      RED_GAP +0.04%, NO_GAP -0.27%, GAP_UP -0.48%, YFF -1.90% (YFEQ +0.95% split clue).
    - Orthogonality: ov=48.1%, UQ=67/129 [PA] (+1.32%, oW=74.1%, oP=3.56, tCl=+2.71, SR=6.20);
      50/50 TQ_ALL_S SR 1.113->1.650 (+0.538), DD -120.0%->-54.0% (+66.0pp).
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if prev.close <= 0.0:
        return None
    gap_frac = (last.open / prev.close) - 1.0
    if gap_frac > -0.015 or last.close <= last.open:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 1.5 * avg_vol:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_gap_dn_hv15_grn_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ловушка выкупа гэпа вниз {gap_frac * 100.0:.2f}% (зелёная свеча, TQBR)",
            f"повышенный объём {last.volume / avg_vol:.2f}× к среднему 20д (шорт)",
        ),
        has_volume_confirm=True,
    )


def _causal_retail_and_jur_net_level_zscores(
    history: Sequence[FortsPositioningPoint],
    bar_date_iso: str,
    *,
    window: int = 60,
    max_staleness_days: int = 10,
) -> tuple[float, float] | None:
    """Compute strictly causal ``t-1`` Z-scores of ``retail_long_pct`` and ``jur_net`` levels.

    4-tuple ClickHouse compatible: ``(trade_date, total_oi, retail_long_pct, jur_net, ...)``.
    Applies the ``0.4..2.5`` 1-day OI jump guard to ``t-1`` and every sample in ``window``.
    """
    if len(history) < window + 2:
        return None
    ordered = sorted(history, key=lambda r: r[0])
    dates = [r[0] for r in ordered]
    pi = bisect.bisect_left(dates, bar_date_iso) - 1
    if pi < window + 1:
        return None
    cur_pt = ordered[pi]
    prev_pt = ordered[pi - 1]
    cur_date, cur_oi, cur_rl, cur_jn = cur_pt[0], cur_pt[1], cur_pt[2], cur_pt[3]
    prev_oi = prev_pt[1]
    if (date.fromisoformat(bar_date_iso) - date.fromisoformat(cur_date)).days > max_staleness_days:
        return None
    if cur_oi <= 0 or prev_oi <= 0:
        return None
    r1 = cur_oi / prev_oi
    if r1 < 0.4 or r1 > 2.5:
        return None
    rl_vals: list[float] = []
    jn_vals: list[float] = []
    for j in range(pi - window + 1, pi + 1):
        p1 = ordered[j]
        p0 = ordered[j - 1]
        if p1[1] <= 0 or p0[1] <= 0:
            continue
        rat = p1[1] / p0[1]
        if rat < 0.4 or rat > 2.5:
            continue
        rl_vals.append(float(p1[2]))
        jn_vals.append(float(p1[3]))
    min_pts = max(20, int(window * 0.6))
    if len(rl_vals) < min_pts or len(jn_vals) < min_pts:
        return None
    m_rl = sum(rl_vals) / len(rl_vals)
    sd_rl = math.sqrt(sum((v - m_rl) ** 2 for v in rl_vals) / len(rl_vals))
    m_jn = sum(jn_vals) / len(jn_vals)
    sd_jn = math.sqrt(sum((v - m_jn) ** 2 for v in jn_vals) / len(jn_vals))
    if sd_rl <= 1e-12 or sd_jn <= 1e-12:
        return None
    return ((float(cur_rl) - m_rl) / sd_rl, (float(cur_jn) - m_jn) / sd_jn)


def detect_swing_oi_lspread20_vsa_no_dem_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a VSA no-demand green bar when retail-minus-juridical level Z60 spread >= +2.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.

    Iter 66 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=145(o58), tr=+0.51%, oW=65.5%, oo=+0.92%, oP=1.86, all=+0.67%, aW=62.8%, aP=1.68,
      H=(+0.53,+0.81), tCl=+2.51, sh=0.10, T+=10/16, m=33, SR=3.67, DD=-21.2%,
      LOO=[+0.52,+0.77]%, n2d=+0.53%, n2m=+0.52%, seam=3,
      NO_NOVDEC [PA] (+0.64%, oP=1.68, tCl=+2.15, SR=3.46, DD=-15.2%),
      3/4 [PA] sectors (NO_EQ +0.77%), 3/3 years >0 (24:+0.54, 25:+0.43, 26:+0.97).
    - Plateau: 19/27 (70.4%) [PA] (w=45..75, th=1.5..2.5, vr=0.60..0.80);
      Horizons: 4/4 [PA] monotonic (h=3:+0.52, h=5:+0.67, h=7:+0.76, h=10:+0.85%).
    - Controls crushed: INV_LONG -1.15% (tCl=-3.93), NOT_FLOW -0.08%, INV_FLOW -0.32%,
      NO_OI +0.05%, NO_PAT -0.04%, TQBR -0.11%; spread beats NO_RLZ (+0.42%) & NO_JNZ (+0.38% oP=1.26).
    - Orthogonality: ovOI=22.8%, ovALL=25.5%, uqOI=112/145 (+0.69%);
      50/50 OI_S SR 1.489->1.919 (+0.431), DD+40.6pp; ALL_SP_S SR 0.267->0.874 (+0.607), DD+61.0pp.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if last.close <= last.open:
        return None
    if (last.high - last.low) > (prev.high - prev.low):
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume > 0.70 * avg_vol:
        return None
    levels = _causal_retail_and_jur_net_level_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60
    )
    if levels is None:
        return None
    rl_z, jn_z = levels
    spread_z = rl_z - jn_z
    if spread_z < 2.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_lspread20_vsa_no_dem_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос уровней MOEX FUTOI: физ% Z₆₀ − юр.нетто Z₆₀ = {spread_z:+.2f} ≥ +2.00 (t-1)",
            f"VSA нет спроса (зелёная, узкий спред, объём {last.volume / avg_vol:.2f}× ≤ 0.70×, шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_dspread5_uwick10_red_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Long a red upper-wick 10d-high sweep on 5d institutional FUTOI inflow divergence.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.

    Iter 66 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - L=5 [PA] n=34(o14), tr=+1.28%, oW=64.3%, oo=+1.22%, oP=2.44, all=+1.26%, aW=64.7%, aP=2.40,
      H=(+1.51,+1.01), tCl=+2.40, sh=0.15, T+=11/15, m=18, SR=6.74, DD=-8.0%,
      NO_NOVDEC [PA] (+1.86%, n=22), 3/3 years >0 (24:+0.13, 25:+1.47, 26:+1.73).
    - 5/5 consecutive lags L=4..8 all positive & [PA] (L=4:+1.14, L=5:+1.26, L=6:+0.71, L=7:+1.07,
      L=8:+0.85%); Plateau on L=7 grid: 41/45 (91.1%) [PA]; Horizons: 4/4 [PA].
    - Controls crushed (L=7 ref): INV_SHORT -0.99%, NOT_FLOW -0.16%, NO_OI -0.19%, NO_PAT -0.30%,
      TQBR -0.85% (tCl=-1.93); spread beats both NO_DRLZ (+1.02%/oP=1.57) & NO_DJNZ (+1.09%/oP=1.92) on oo/oP.
    - Orthogonality: ovOI_L=11/34 (32.4%), 23/34 unique; on L=7 ovOI=22.9%, 50/50 ALL_SP_L
      SR 3.162->3.230 (+0.067), DD -33.0%->-20.1% (+12.9pp).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close >= last.open:
        return None
    hi10 = max(b.high for b in wb[-11:-1])
    if not (last.high > hi10 > last.close):
        return None
    upper_wick = (last.high - max(last.open, last.close)) / rng
    if upper_wick < 0.45:
        return None
    deltas = _causal_retail_and_jur_net_delta_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60, lag=5
    )
    if deltas is None:
        return None
    drl_z, djn_z = deltas
    spread_z = drl_z - djn_z
    if spread_z > -2.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_dspread5_uwick10_red_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Приток юрлиц MOEX FUTOI за 5д: Δфиз% Z₆₀ − Δюр.нетто Z₆₀ = {spread_z:+.2f} ≤ −2.00 (t-1)",
            f"красный тест 10д макс. ({hi10:g}) с верхней тенью ≥45% (лонг)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_rlz10_nr7_grn_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a green NR7 compression bar when retail long-share Z60 >= +1.00 (causal t-1).

    Simplified by Occam's Razor from ``lspread25_S__nr7_grn`` (NO_JNZ beat base: +0.94% vs +0.89%).
    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.

    Iter 67 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=169(o68), tr=+0.49%, oW=61.8%, oo=+0.93%, oP=1.97, all=+0.66%, aW=60.4%, aP=1.73,
      H=(+0.42,+0.90), tCl=+2.29, sh=0.10, T+=12/16, m=33, SR=3.09, DD=-12.2%,
      LOO=[+0.59,+0.77]%, n2d=+0.55%, NO_NOVDEC [PA] (+0.65%, oP=2.00, tCl=+1.93),
      4/4 [PA] sectors, 3/3 years >0 (24:+0.51, 25:+0.44, 26:+1.08).
    - Plateau: 36/48 (75.0%) [PA] (w=45..90, z=0.8..1.4, nr=5/7/10); Horizons: 4/4 [PA].
    - Controls crushed: INV_LONG -1.25% (tCl=-4.81), NOT_OI -0.34% (tCl=-2.56), INV_OI -0.24%,
      NO_OI -0.11%, NO_NR7 +0.00%, NR7_RED +0.26% (oo=-0.03%); TQBR [PA] +0.52%.
    - Orthogonality: ovOI=43.2%, ovALL=44.4%, UQ_OI=96/169 [PA] (+0.30%, oP=1.55);
      50/50 OI_S SR 1.541->1.889 (+0.347), DD+55.8pp; ALL_SP_S SR 0.388->0.908 (+0.520), DD+62.5pp.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close <= last.open:
        return None
    if not all(rng <= (wb[-1 - k].high - wb[-1 - k].low) for k in range(1, 7)):
        return None
    levels = _causal_retail_and_jur_net_level_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60
    )
    if levels is None:
        return None
    rl_z, _ = levels
    if rl_z < 1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_rlz10_nr7_grn_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос физиков MOEX FUTOI: доля лонгов Z₆₀ = {rl_z:+.2f} ≥ +1.00 (t-1)",
            "зелёная свеча сжатия NR7 (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_lspread20_vsa_no_sup_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a VSA no-supply red bar when retail-minus-juridical level Z60 spread >= +2.0.

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.
    Zero overlap (0/159) with both ``lspread20_vsa_no_dem_short`` and ``rlz10_nr7_grn_short``.

    Iter 67 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=159(o64), tr=+0.29%, oW=67.2%, oo=+1.23%, oP=2.34, all=+0.67%, aW=59.1%, aP=1.67,
      H=(+0.51,+0.83), tCl=+2.36, sh=0.10, T+=13/16, m=33, SR=3.24, DD=-32.2%,
      LOO=[+0.52,+0.82]%, n2d=+0.57%, NO_NOVDEC [PA] (+0.63%, oP=1.98),
      4/4 [PA] sectors, 3/3 years >0 (24:+0.35, 25:+0.07, 26:+1.58).
    - Plateau: 14/15 (93.3%) [PA] (w=45..75, th=1.5..2.5); Horizons: 3/4 [PA] (h=5..10 +0.67..+0.79%).
    - Controls crushed: INV_LONG -1.22% (tCl=-4.24), NOT_OI -0.01%, INV_OI -0.12%, NO_OI +0.08%;
      spread (+0.67%) beats both NO_RLZ (+0.59%) & NO_JNZ (+0.41%); TQBR [PA] +0.61%.
    - Orthogonality: ovOI=42.8%, ovALL=50.9%, UQ_OI=91/159 [PA] (+0.33%, oP=1.59);
      50/50 OI_S SR 1.541->1.909 (+0.367), DD+56.2pp; ALL_SP_S SR 0.388->0.931 (+0.543), DD+52.0pp.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if last.close >= last.open:
        return None
    if (last.high - last.low) > (prev.high - prev.low):
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume > 0.70 * avg_vol:
        return None
    levels = _causal_retail_and_jur_net_level_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60
    )
    if levels is None:
        return None
    rl_z, jn_z = levels
    spread_z = rl_z - jn_z
    if spread_z < 2.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_lspread20_vsa_no_sup_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос уровней MOEX FUTOI: физ% Z₆₀ − юр.нетто Z₆₀ = {spread_z:+.2f} ≥ +2.00 (t-1)",
            f"VSA нет предложения (красная, узкий спред, объём {last.volume / avg_vol:.2f}× ≤ 0.70×, шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_ib_dn_atr_lo_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short an inside-bar breakdown in a low-ATR volatility regime (no EMA/SMA50/gap).

    Strictly scoped to ``_TQBR`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Condition: prior bar is inside its predecessor (``wb[-2]`` inside ``wb[-3]``),
    current bar closes below mother-bar low (``wb[-3].low``), and short-term mean TR
    ``mean(TR[-6:-1]) / mean(TR[-21:-1]) <= 0.80`` (compressed volatility regime).
    74% of triggers are strictly non-``lo20`` (329/445).

    Iter 68 (TQ_wd 61 stocks, 3.1y, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=445, tr=+0.35%, oW=59.6%, oo=+1.13%, oP=1.94, all=+0.66%, ex_vs_IMOEX=+0.32%,
      tCl=+2.66, sh=0.03, d=213, LOO=[+0.57,+0.72]%, n2d=+0.57%, n2m=+0.57%, T+=41/61.
    - NO_NOVDEC [PA] (368/+0.69%, oP=1.85, tCl=+2.52); NO_MAYJUL [PA] (313/+0.47%, ex=+0.39%);
      RW [PA] (589/+0.98%, oP=2.56, tCl=+3.62).
    - Plateau: 24/27 (88.9%) [PA] (s=3/5/7 x l=15/20/30 x r=0.75/0.80/0.85); Horizons: 4/4 [PA].
    - Controls crushed: INV_LONG -1.08% (tCl=-4.67), ATR_HI -0.29% (ex=-0.51%),
      NO_ATR [--] +0.23% (ex=-0.20%), NO_IB ex=+0.07%, IB_UP -0.31%.
    - Orthogonality vs ALL shipped TQBR shorts: UQ_ALL=95/445 [PA] (+0.55%, oW=57.9%, oP=1.68,
      ex=+0.46%, tCl=+1.46); UQ_NO_NOVDEC [PA] (79/+0.51%); 50/50 TQ_ALL_S dSR=+0.022, dDD=+8.5pp.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev, mother = wb[-1], wb[-2], wb[-3]
    if not (prev.high <= mother.high and prev.low >= mother.low):
        return None
    if last.close >= mother.low:
        return None
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    mean_tr_long = sum(trs) / len(trs)
    if mean_tr_long <= 1e-12:
        return None
    atr_ratio = (sum(trs[-5:]) / 5.0) / mean_tr_long
    if atr_ratio > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ib_dn_atr_lo_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатый режим волатильности TR₅/TR₂₀ = {atr_ratio:.2f} ≤ 0.80 (TQBR)",
            f"пробой минимума материнского бара ({mother.low:g}) после внутреннего бара (шорт)",
        ),
    )


def detect_swing_oi_jnz_p10_gd04_recl_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Long a green gap-down reclaim when juridical net Z60 >= +1.00 (causal t-1).

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.

    Iter 68 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=37(o15), tr=+1.01%, oW=73.3%, oo=+1.69%, oP=3.11, all=+1.28%, aW=70.3%, aP=2.41,
      H=(+1.52,+1.06), tCl=+1.88, sh=0.22, T+=10/11, m=14, SR=2.48, DD=-15.6%,
      LOO=[+1.06,+1.52]%, n2d=+0.99%, n2m=+0.76%, NO_NOVDEC [PA] (32/+1.04%, oP=3.56, SR=2.06),
      3/3 years >0 (24:+3.71, 25:+1.12, 26:+0.95).
    - Plateau: 45/48 (93.8%) [PA] (w=45..90, z=0.8..1.2, gap<=-0.3%..-0.6%); cd=3/7 [PA].
    - Controls crushed (8/8): INV_DIR -2.06% (tCl=-2.70), NOT_OI -0.22%, INV_OI +0.30% [--],
      NO_OI +0.14% [--], NO_PAT -0.17%, NO_RECL +0.33% (aP=1.24), GAP_UP -0.13%, NO_GAP -0.11%;
      TQBR -0.05%.
    - Orthogonality: ovOI=0.0% (0/37), ovALL=2.7% (1/37), UQ_OI=37/37 [PA] (+1.28%);
      50/50 OI_L SR 2.403->2.443 (+0.040), ALL_SP_L SR 1.358->1.408 (+0.050).
    - Caveats: SECTORS 2/4 (NO_MET n=18, NO_ENR oo=-0.07%); HORIZONS 2/4 (h=5/10 PA; h=3 +0.26%, h=7 +0.77%/oP=1.20).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if prev.close <= 0.0:
        return None
    gap_frac = (last.open / prev.close) - 1.0
    if gap_frac > -0.004 or last.close <= last.open or last.close <= prev.close:
        return None
    levels = _causal_retail_and_jur_net_level_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60
    )
    if levels is None:
        return None
    _, jn_z = levels
    if jn_z < 1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jnz_p10_gd04_recl_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Поддержка юрлиц MOEX FUTOI: нетто Z₆₀ = {jn_z:+.2f} ≥ +1.00 (t-1)",
            f"выкуп гэпа вниз {gap_frac * 100.0:.2f}% выше пред. закрытия ({prev.close:g}, лонг)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_rlz10_lo20_fail_grn_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a green failed breakdown of the 20d low when retail long-share Z60 >= +1.00 (causal t-1).

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.

    Iter 68 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=82(o33), tr=+0.54%, oW=66.7%, oo=+0.76%, oP=1.69, all=+0.63%, aW=65.9%, aP=1.60,
      H=(+0.40,+0.85), tCl=+1.66, sh=0.13, T+=10/15, m=30, SR=1.37, DD=-15.6%,
      LOO=[+0.36,+0.86]%, n2d=+0.40%, n2m=+0.32%, NO_NOVDEC [PA] (74/+0.87%, oP=2.03, tCl=+2.08),
      3/4 [PA] sectors, 3/3 years >0 (24:+0.12, 25:+0.76, 26:+0.87).
    - Plateau: 42/48 (87.5%) [PA] (w=45..90, z=0.8..1.2, lb=10..30);
      Horizons: 3/4 [PA] monotonic (h=5:+0.63, h=7:+0.79, h=10:+0.93%); cd=3/7 [PA].
    - Controls crushed: INV_DIR -1.41% (tCl=-3.69, T+=1/15), NOT_OI -0.19%, INV_OI -0.65%,
      NO_OI +0.02%, NO_PAT -0.02%; TQBR [PA] +1.14% (oW=64.9%, oP=1.99, T+=12/14).
    - Orthogonality: ovOI=53.7%, UQ_OI=38/82 [PA] (+0.41%, oW=68.8%, oP=1.47, 3/3 yrs >0);
      50/50 OI_S SR 0.755->0.832 (+0.077), DD+12.0pp; ALL_SP_S SR 0.143->0.249 (+0.105), DD+14.9pp.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    if last.close <= last.open:
        return None
    lo20 = min(b.low for b in wb[-21:-1])
    if not (last.low < lo20 < last.close):
        return None
    levels = _causal_retail_and_jur_net_level_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60
    )
    if levels is None:
        return None
    rl_z, _ = levels
    if rl_z < 1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_rlz10_lo20_fail_grn_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос физиков MOEX FUTOI: доля лонгов Z₆₀ = {rl_z:+.2f} ≥ +1.00 (t-1)",
            f"ловушка зелёного выкупа 20д мин. ({lo20:g}, шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_atrl80_bear_eng_hv10_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume bearish engulfing candle inside a compressed ATR regime (no EMA/SMA50).

    Strictly scoped to ``_TQBR`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Condition: prior bar green, current bar red engulfing prior body (``open >= prev.close`` and
    ``close <= prev.open``), ``volume >= 1.0 * avg20_vol``, and compressed volatility regime
    ``mean(TR[-6:-1]) / mean(TR[-21:-1]) <= 0.80``. 81.8% of triggers are strictly non-``lo20``.

    Iter 69 (TQ_wd 61 stocks, 3.1y, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA] n=165(o66), tr=+1.32%, oW=71.2%, oo=+1.60%, oP=3.10, all=+1.44%, aW=70.3%, aP=2.77,
      H=(+1.26,+1.60), ex_vs_IMOEX=+0.37%, tCl=+3.18, T+=40/58, LOO=[+1.31,+1.57]%,
      n2d=+1.35%, n2m=+1.24%, 3/3 full years >0 (24:+1.35, 25:+1.30, 26:+2.10).
    - NO_NOVDEC [PA] (138/+1.57%, ex=+0.32%); NO_MAYJUL [PA] (127/+1.19%, ex=+0.53%);
      L2Y_2412+ [PA] (100/+1.58%, ex=+0.65%); RW->RW [PA] (462/+0.96%, oP=1.91, T+=49/61);
      EXCL_LO20 [PA] (135/+1.50%, ex=+0.51%).
    - Plateau: 80/81 (98.8%) [PA] (s=3/5/7 x l=15/20/30 x r=0.75/0.80/0.85 x v=0.9/1.0/1.1);
      Horizons: 4/4 [PA] (h=3:+1.04, h=5:+1.44, h=7:+1.44, h=10:+1.27%).
    - Controls crushed: INV_LONG -1.97% (tCl=-5.26), ATR_HI -0.34% (ex=-0.22%),
      NO_ATR oo=+0.06% (ex=-0.15%), NO_HV ex=-0.07%, LOW_VOL ex=-0.17%, BULL_ENG -0.51%;
      NO_ENG_RED_HV10 +0.67% vs +1.44% base. SP2Y [--], OKX3 [--].
    - Orthogonality vs ALL shipped TQBR shorts: max_ov=35.8% (ml_confluence5),
      UQ_ALL=29/165 [PA] (oW=91.7%, oo=+2.90%, oP=14.54, all=+1.85%, ex=+0.53%, tCl=+3.33),
      UQ_NND=25/29 [PA] (+1.80%, ex=+0.59%); 50/50 TQ_ALL_S dSR=+0.564, dDD=+53.5pp.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if not (prev.close > prev.open and last.close < last.open):
        return None
    if not (last.open >= prev.close and last.close <= prev.open):
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    mean_tr_long = sum(trs) / len(trs)
    if mean_tr_long <= 1e-12:
        return None
    atr_ratio = (sum(trs[-5:]) / 5.0) / mean_tr_long
    if atr_ratio > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_atrl80_bear_eng_hv10_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатый режим волатильности TR₅/TR₂₀ = {atr_ratio:.2f} ≤ 0.80 (TQBR)",
            f"медвежье поглощение на объёме {last.volume / avg_vol:.2f}× (шорт)",
        ),
    )


def detect_swing_oi_rlz10_tr15_doji_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a high-TR expansion doji when retail long-share Z60 >= +1.00 (causal t-1).

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.

    Iter 69 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=44, tr=+0.68%, oW=66.7%, oo=+1.92%, oP=3.15, all=+1.19%, aW=65.9%, aP=2.13,
      H=(+0.92,+1.46), tCl=+1.51, sh=0.18, 3/3 years >0 (24:+1.23, 25:+0.38, 26:+2.14).
    - NO_NOVDEC [PA|AP] (42/+1.03%, oP=2.14, H=(+0.93,+1.13)).
    - Plateau: 43/108 (39.8%) [PA]; Horizons: 4/4 [PA] (h=3:+1.25, h=5:+1.19, h=7:+1.55, h=10:+1.34%);
      Sectors: 3/4 [PA].
    - Controls crushed: INV_DIR -1.55% (tCl=-3.08), NOT_OI -0.26%, NO_OI +0.03%, TQBR -0.72%.
    - Orthogonality: ovOI=50.0%, UQ_OI=22/44 [PA|AP] (tr=+1.67%, oW=66.7%, oo=+1.69%, oP=3.64,
      all=+1.68%, aW=72.7%, aP=3.28, tCl=+2.52); 50/50 OI_S SR 1.710->1.843 (+0.132), DD+53.0pp.
    - Live SP_FRONT (12 roots incl. GLH7->GOLD): n=4, all=+0.33% (SHADOW until n>=15).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if abs(last.close - last.open) / rng > 0.30:
        return None
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    mean_tr = sum(trs) / len(trs)
    if mean_tr <= 1e-12:
        return None
    tr_ratio = _true_range(last, prev.close) / mean_tr
    if tr_ratio < 1.50:
        return None
    levels = _causal_retail_and_jur_net_level_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60
    )
    if levels is None:
        return None
    rl_z, _ = levels
    if rl_z < 1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_rlz10_tr15_doji_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос физиков MOEX FUTOI: доля лонгов Z₆₀ = {rl_z:+.2f} ≥ +1.00 (t-1)",
            f"доджи на всплеске TR/avg₂₀ = {tr_ratio:.2f}× ≥ 1.50 (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_dspread5_maru_grn_tr12_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Long a green wide-range marubozu on 5d retail-minus-jur flow spread <= -2.00 (causal t-1).

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero oscillators; 4-tuple ClickHouse compatible.

    Iter 69 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=84, tr=+0.16%, oW=64.7%, oo=+0.92%, oP=1.63, all=+0.47%, aW=57.1%, aP=1.33,
      H=(+0.46,+0.48), tCl=+0.95, sh=0.12, 3/3 years >0 (24:+0.03, 25:+0.01, 26:+1.46).
    - NO_NOVDEC [PA|AP] (69/+0.67%, oP=1.84, H=(+0.35,+0.97), tCl=+1.45).
    - Plateau: 34/144 (23.6%) [PA]; Horizons: 3/4 [PA] (h=5:+0.47, h=7:+0.49, h=10:+0.41%);
      Sectors: 3/4 [PA].
    - Controls crushed: INV_DIR -0.93% (tCl=-1.96), NOT_OI +0.01%, NO_OI +0.06%, TQBR -0.34%.
    - Orthogonality: ovOI=6.0%, UQ_OI=79/84 [PA|AP] (tr=+0.39%, oo=+0.52%, oP=1.30, all=+0.44%);
      50/50 OI_L DD -25.4%->-18.1% (+7.3pp; caveat SR 3.745->3.418, -0.326).
    - Live SP_FRONT (12 roots incl. GLH7->GOLD): n=15, all=+0.19%, WR=60.0% (SHADOW; caveat oo=-0.42%).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    rng = last.high - last.low
    if rng <= 0.0 or last.close <= last.open:
        return None
    if (last.close - last.open) / rng < 0.70:
        return None
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    mean_tr = sum(trs) / len(trs)
    if mean_tr <= 1e-12:
        return None
    tr_ratio = _true_range(last, prev.close) / mean_tr
    if tr_ratio < 1.20:
        return None
    deltas = _causal_retail_and_jur_net_delta_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60, lag=5
    )
    if deltas is None:
        return None
    drl_z, djn_z = deltas
    spread = drl_z - djn_z
    if spread > -2.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_dspread5_maru_grn_tr12_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Приток юрлиц MOEX FUTOI за 5д: Δфиз% Z₆₀ − Δюр.нетто Z₆₀ = {spread:+.2f} ≤ −2.00 (t-1)",
            f"зелёный марубозу на расширении TR/avg₂₀ = {tr_ratio:.2f}× ≥ 1.20 (лонг)",
        ),
        positioning_aligned=True,
    )


def detect_swing_atrl80_red_hv15_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume red bar inside a compressed ATR regime (no EMA/SMA50/lo20).

    Scoped to ``_TQBR`` (weekday bars) and ``_SPBDMFUT`` (raw 24/7 bars for crypto perps,
    weekday bars for equity perps). Excludes ``_SPBFUT`` (SP2Y -0.42%).
    Condition: ``mean(TR[-6:-1]) / mean(TR[-21:-1]) <= 0.80``, ``close < open``,
    ``volume >= 1.50 * avg20_vol``.

    Iter 70 (fee=12 bps, carry=5.5 bps/d, hold=5):
    - TQ_wd (61 stocks): [PA|AP] n=358(o144), tr=+1.06%, oW=61.1%, oo=+1.14%, oP=1.78,
      all=+1.09%, aW=62.0%, aP=1.84, ex=+0.86%, tCl=+4.58, sh=0.03, T+=42/61,
      4/4 yrs > +0.70% (23:+1.29, 24:+1.25, 25:+0.70, 26:+1.28),
      LOO=[+0.84,+1.21], n2d=+0.93, n2m=+0.74, NND/NMJ/L2Y/RW->RW/EXCL_LO20 all [PA],
      plateau 27/27 (100.0%), horizons 4/4 monotonic (h=3:+0.96 -> 10:+1.38%),
      5/5 controls crushed (INV_LONG -1.21%, ATR_HI -0.12%, NO_ATR +0.18%,
      LOW_VOL +0.26%, GRN_HV15 -0.49%), UQ_ALL=56/358 [PA|AP] (+0.51%, oo=+0.43%,
      oP=1.35, ex=+0.39%), UQ_NND=51 [PA|AP] (+0.75%), 50/50 TQ_ALL_S dSR=+1.133, dDD=+49.2pp.
    - OKX3 crypto (3Y): [PA|AP] n=40(o16), tr=+1.20%, oW=68.8%, oo=+3.36%, oP=3.51,
      all=+2.06%, aW=65.0%, aP=2.45, H=(+1.00,+3.12), tCl=+1.63, T+=4/5, NND [PA],
      plateau 19/27 (70.4%), horizons 4/4 monotonic, 50/50 dSR=+0.165, dDD=+139.0pp
      (caveat: ov=85.0%, UQ n=6 +2.73%, GRN_HV15 +1.30%).
    - YFEQ US eq (2Y): [PA] n=28(o12), oo=+4.20%, oP=4.71, all=+2.15%, T+=8/13, 4/4 hz,
      5/5 controls crushed (caveat: plateau 9/27, ov=82.1%).
    - OKXEQ equity perps: [AP] n=12, WR=83.3%, all=+5.72%, PF=8.05, H=(+5.28,+6.16), T+=7/9.
    """
    iu = instrument_id.upper()
    if not bars:
        return None
    if iu.endswith("_TQBR"):
        if bars[-1].ts.weekday() >= 5:
            return None
        wb = _weekday_bars(bars[-120:])
        scope_label = "TQBR"
    elif iu.endswith("_SPBDMFUT"):
        if _is_crypto_perp(ticker, instrument_id):
            wb = list(bars[-120:])
            scope_label = "SPBDMFUT crypto"
        else:
            if bars[-1].ts.weekday() >= 5:
                return None
            wb = _weekday_bars(bars[-120:])
            scope_label = "SPBDMFUT eq"
    else:
        return None
    if len(wb) < 55:
        return None
    last = wb[-1]
    if last.close >= last.open:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 1.50 * avg_vol:
        return None
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    mean_tr_long = sum(trs) / len(trs)
    if mean_tr_long <= 1e-12:
        return None
    atr_ratio = (sum(trs[-5:]) / 5.0) / mean_tr_long
    if atr_ratio > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_atrl80_red_hv15_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатый режим волатильности TR₅/TR₂₀ = {atr_ratio:.2f} ≤ 0.80 ({scope_label})",
            f"красная свеча пробоя на объёме {last.volume / avg_vol:.2f}× ≥ 1.50× (шорт)",
        ),
    )


def detect_swing_atrl80_grn_red_hv12_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume red reversal after a green bar inside compressed ATR (no EMA/SMA50).

    Strictly scoped to ``_TQBR`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Occam-simplified from ``meeting_grn_red_hv12`` (dropped redundant ``high > prev.high``).
    Condition: ``mean(TR[-6:-1]) / mean(TR[-21:-1]) <= 0.80``, ``prev.close > prev.open``,
    ``last.close < last.open``, ``last.close < prev.close``, ``volume >= 1.20 * avg20_vol``.

    Iter 70 (TQ_wd 61 stocks, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=255, tr=+1.29%, oW=63.7%, oo=+1.52%, oP=2.63, all=+1.38%, aW=64.7%, aP=2.52,
      H=(+1.25,+1.52), ex=+0.75%, tCl=+4.53, sh=0.04, T+=45/61, LOO=[+1.28,+1.47],
      n2d=+1.23, n2m=+1.05, NND/NMJ/L2Y/RW->RW/EXCL_LO20 all [PA|AP],
      plateau 27/27 (100.0%), horizons 4/4 [PA] (h=3:+1.24 -> 10:+1.44%),
      7/7 controls crushed (INV_LONG -1.74%, ATR_HI -0.26%, NO_ATR +0.16%, NO_HV +0.32%,
      LOW_VOL +0.14%, OPP_R_G -0.29%, NO_PRIOR_GRN [--] oP=1.19).
    - Incremental UQ even AFTER adding ``atrl80_red_hv15``:
      UQ=31 [PA|AP] (+0.42%, oW=69.2%, oo=+0.76%, oP=2.12, ex=+1.05%, tCl=+1.42),
      UQ_NND=23 [PA|AP] (+1.12%, oW=80.0%, oo=+1.08%, oP=3.07, ex=+1.11%, tCl=+1.91);
      50/50 TQ_ALL_S dSR=+0.979, dDD=+49.5pp. Excludes SP2Y (-0.18%) and OKX3 (oo=-0.50%).
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if not (prev.close > prev.open and last.close < last.open and last.close < prev.close):
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 1.20 * avg_vol:
        return None
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    mean_tr_long = sum(trs) / len(trs)
    if mean_tr_long <= 1e-12:
        return None
    atr_ratio = (sum(trs[-5:]) / 5.0) / mean_tr_long
    if atr_ratio > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_atrl80_grn_red_hv12_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатый режим волатильности TR₅/TR₂₀ = {atr_ratio:.2f} ≤ 0.80 (TQBR)",
            f"красный разворот ниже пред. закрытия после зелёной свечи на объёме {last.volume / avg_vol:.2f}× (шорт)",
        ),
    )


def detect_swing_oi_rlz10_gap_up04_hv10_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a high-volume gap-up >= +0.4% when retail long-share Z60 >= +1.00 (causal t-1).

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero candle-color filter; 4-tuple ClickHouse compatible.

    Iter 70 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y: [PA|AP] n=39(o16), tr=+0.70%, oW=75.0%, oo=+1.07%, oP=1.73, all=+0.85%,
      aW=61.5%, aP=1.76, H=(+0.62,+1.07), tCl=+0.92, sh=0.15, T+=10/15,
      3/3 yrs > 0 (24:+0.69, 25:+0.15, 26:+1.22), NND [PA] (36/+0.58%),
      plateau 35/108 (32.4%), horizons 4/4 monotonic (h=3:+0.72 -> 10:+1.11%),
      sectors 3/4 [PA], 6/6 controls crushed (INV_DIR -1.23%, NOT_OI -0.24%,
      INV_OI -0.46%, NO_OI +0.01%, NO_PAT -0.01%, TQBR -0.20%).
    - Ortho: ovOI=46.2%, max single det ov=15.4% (ml_confluence5), UQ_OI=21/39 [AP]
      (+0.69%, aW=61.9%, aP=1.62; caveat oo=+0.11%, dSR_OI=-0.018),
      dDD_OI=+43.4pp, dSR_ALL=+0.150, dDD_ALL=+45.9pp.
    - Live SP_FRONT (12/21 roots): [PA|AP] n=27(o11), tr=+0.38%, oW=81.8%, oo=+1.58%,
      oP=3.20, all=+0.87%, aW=70.4%, aP=1.81, H=(+0.29,+1.41), tCl=+1.03, sh=0.37, mos=4.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if prev.close <= 0.0:
        return None
    gap_pct = (last.open / prev.close - 1.0) * 100.0
    if gap_pct < 0.4:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    levels = _causal_retail_and_jur_net_level_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60
    )
    if levels is None:
        return None
    rl_z, _ = levels
    if rl_z < 1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_rlz10_gap_up04_hv10_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос физиков MOEX FUTOI: доля лонгов Z₆₀ = {rl_z:+.2f} ≥ +1.00 (t-1)",
            f"гэп вверх {gap_pct:+.2f}% на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_prkl80_out_red_hv10_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a volume-confirmed outside red bar inside compressed Parkinson(5/20) volatility.

    Strictly scoped to ``_TQBR`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50); 88.5% non-``lo20``.
    Condition: causal ``sqrt(mean(ln(H/L)^2[-6:-1]) / mean(ln(H/L)^2[-21:-1])) <= 0.80``,
    ``last.high > prev.high``, ``last.low < prev.low``, ``last.close < last.open``,
    ``volume >= 1.00 * avg20_vol``.

    Iter 71 (TQ_wd 61 stocks, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=261 (start=55: 274), tr=+1.22%, oW=59.0%, oo=+1.04%, oP=1.84,
      all=+1.15%, aW=64.0%, aP=2.06, ex=+0.36%, tCl=+2.93, sh=0.034, T+=43/61,
      4/4 yrs > +0.60% (23:+3.91, 24:+1.71, 25:+0.61, 26:+1.35),
      LOO=[+1.03,+1.22], n2d=+1.12, n2m=+1.10, cd=3/5/7 all [PA|AP],
      NND/NMJ/L2Y/EXCL_LO20 all [PA], plateau 27/27 (100.0%),
      horizons 4/4 [PA] (h=3:+0.77 -> 10:+1.37%), 6/6 controls crushed
      (INV_LONG -1.56 ex=-0.77, PRK_HI +0.44 ex=-0.10, NO_PRK +0.61 ex=0.00,
      NO_HV +0.48 ex=+0.03, LOW_VOL +0.14 ex=-0.14, OUT_GRN -0.48).
    - Ortho: OV_ALL=0.843 (max_det=0.36), UQ_ALL=41 [AP] (+0.98%, ex=+0.86%),
      UQ_NND=36/+1.15%, 50/50 TQ_ALL_S dSR=+0.532 (1.196->1.728), dDD=+45.2pp.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if not (last.high > prev.high and last.low < prev.low and last.close < last.open):
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    vals = [
        math.log(wb[j].high / wb[j].low) ** 2
        if wb[j].low > 0.0 and wb[j].high >= wb[j].low
        else 0.0
        for j in range(-21, -1)
    ]
    mean_long = sum(vals) / len(vals)
    if mean_long <= 1e-12:
        return None
    park_ratio = math.sqrt((sum(vals[-5:]) / 5.0) / mean_long)
    if park_ratio > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_prkl80_out_red_hv10_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие волатильности Паркинсона PK₅/PK₂₀ = {park_ratio:.2f} ≤ 0.80 (TQBR)",
            f"медвежий внешний бар (outside red) на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (шорт)",
        ),
    )


def detect_swing_oi_rlz10_gap_up04_dry80_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a low-volume gap-up >= +0.4% when retail long-share Z60 >= +1.00 (causal t-1).

    Exact dry-volume complement (0/41 overlap) to ``swing_oi_rlz10_gap_up04_hv10_short``.
    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50); 4-tuple ClickHouse compatible.

    Iter 71 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y: [PA|AP] n=41(o17), tr=+1.13%, oW=70.6%, oo=+2.45%, oP=3.75, all=+1.67%,
      aW=70.7%, aP=2.70, H=(+1.51,+1.83), tCl=+2.54, sh=0.195, T+=11/14,
      3/3 yrs > +1.07% (24:+1.52, 25:+1.07, 26:+2.11), NND [PA] (37/+1.89%),
      LOO=[+1.31,+2.07], n2d=+1.62, cd=3/5/7 all [PA|AP],
      plateau 81/81 (100.0%), horizons 4/4 [PA] (h=3:+1.30 -> 7:+1.97 -> 10:+1.68%),
      sectors 4/4 [PA], 5/5 controls crushed (INV -1.83%, NOT_OI -0.11%, NO_OI +0.19%,
      NO_PAT -0.01%, TQ +0.20%).
    - Ortho: 0/41 overlap with ``oi_rlz10_gap_up04_hv10_short``, ovOI=0.780 (max_det=0.29),
      UQ_OI n=9 all=+1.64% oo=+4.08% oP=7.58, dSR_OI=+0.279/dDD=+46.7pp,
      dSR_ALL=+0.520/dDD=+56.0pp.
    - Live SP_FRONT (13/19 incl. CRH7): n=12, WR=66.7%, +1.81%, PF=3.16,
      H=(+2.49,+1.13), sh=0.333 (SHADOW until n>=15).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if prev.close <= 0.0:
        return None
    gap_pct = (last.open / prev.close - 1.0) * 100.0
    if gap_pct < 0.4:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume > 0.80 * avg_vol:
        return None
    levels = _causal_retail_and_jur_net_level_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60
    )
    if levels is None:
        return None
    rl_z, _ = levels
    if rl_z < 1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_rlz10_gap_up04_dry80_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос физиков MOEX FUTOI: доля лонгов Z₆₀ = {rl_z:+.2f} ≥ +1.00 (t-1)",
            f"сухой гэп вверх {gap_pct:+.2f}% на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_atrl80_tr13_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a True-Range expansion bar (TR >= 1.30x avg20) out of compressed ATR (TR5/TR20 <= 0.80).

    Strictly scoped to ``_SPBDMFUT`` (crypto uses raw 24/7 bars; equity perps skip weekends).
    Zero EMA, zero SMA(50), zero candle-color or volume filter.

    Iter 71 (fee=12 bps, carry=5.5 bps/d, hold=5):
    - OKX3 (3Y): [PA|AP] n=148(o60), tr=+0.56%, oW=71.7%, oo=+2.04%, oP=3.42,
      all=+1.16%, aW=63.5%, aP=1.82, H=(+0.64,+1.68), tCl=+1.88, sh=0.236, T+=4/5,
      3/3 yrs > 0 (24:+1.14, 25:+0.35, 26:+1.75), cd=3/5/7 all [PA|AP],
      NND [PA|AP] (+0.89%), NO_250302=+1.20%, plateau 21/27 (77.8%),
      horizons 4/4 [PA] (h=3:+0.83 -> 10:+1.35%), OV=0.719 (red_hv15=0.23),
      UQ=41/+0.48%, 50/50 dSR=+0.277, dDD=+121.8pp, 3/3 controls crushed
      (INV_L -1.64%, ATR_HI +0.24%, NO_ATR +0.43%).
    - OKXEQ_wd: [PA] n=39, WR=61.5%, +0.79%, PF=1.47, oP=2.00.
    - Combined SPBDMFUT: [PA|AP] n=187(o75), tr=+0.80%, oW=66.7%, oo=+1.51%,
      oP=2.19, all=+1.08%, aW=63.1%, aP=1.74, H=(+0.68,+1.47), sh=0.187.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT"):
        return None
    if _is_crypto_perp(ticker, instrument_id):
        wb = list(bars[-120:])
        scope_label = "SPBDMFUT crypto"
    else:
        if bars[-1].ts.weekday() >= 5:
            return None
        wb = _weekday_bars(bars[-120:])
        scope_label = "SPBDMFUT eq"
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    mean_tr_long = sum(trs) / len(trs)
    if mean_tr_long <= 1e-12:
        return None
    atr_ratio = (sum(trs[-5:]) / 5.0) / mean_tr_long
    if atr_ratio > 0.80:
        return None
    tr_ratio = _true_range(last, prev.close) / mean_tr_long
    if tr_ratio < 1.30:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_atrl80_tr13_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатый режим волатильности TR₅/TR₂₀ = {atr_ratio:.2f} ≤ 0.80 ({scope_label})",
            f"расширение диапазона TR/TR₂₀ = {tr_ratio:.2f}× ≥ 1.30× (шорт)",
        ),
    )


def detect_swing_ttm15_3grn_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red exhaustion bar after 3 green bars inside a TTM-style volatility squeeze.

    Strictly scoped to ``_SPBDMFUT`` (crypto uses raw 24/7 bars; equity perps skip weekends).
    Zero EMA, zero SMA(50), zero volume filter; near-zero overlap with ``atrl80_tr13`` (4/73)
    and ``atrl80_red_hv15`` (1/73).
    Condition: causal ``2 * std20(close[-21:-1]) < 1.5 * mean(TR[-21:-1])``,
    3 consecutive green bars ``[-4], [-3], [-2]``, followed by red bar ``[-1]``.

    Iter 71 (fee=12 bps, carry=5.5 bps/d, hold=5):
    - OKX3 (3Y): [PA|AP] n=73(o30), tr=+1.53%, oW=66.7%, oo=+1.29%, oP=2.03,
      all=+1.43%, aW=63.0%, aP=1.86, H=(+2.39,+0.50), sh=0.260, T+=5/5,
      3/3 yrs > 0 (24:+2.57, 25:+1.26, 26:+0.41), cd=3/5/7 all [PA|AP],
      NO_250302=+1.43%, plateau 7/9 (77.8%), horizons 4/4 [PA] (h=3:+1.00 -> 10:+1.22%),
      OV=0.397 (max_det=0.16), UQ=44/73 (+1.24%), 50/50 dSR=+0.069, dDD=+117.3pp,
      controls crushed (INV_L -1.74%, NO_TTM +0.43%). (Caveat: NND all=+1.19%, oP=1.02.)
    - OKXEQ_wd: [PA|AP] n=20, WR=65.0%, +2.14%, PF=2.63, oP=6.28, H=(+2.80,+1.49).
    - Combined SPBDMFUT: [PA|AP] n=93(o38), tr=+1.78%, oW=63.2%, oo=+1.31%,
      oP=1.99, all=+1.59%, aW=63.4%, aP=1.99, H=(+1.78,+1.40), sh=0.204.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT"):
        return None
    if _is_crypto_perp(ticker, instrument_id):
        wb = list(bars[-120:])
        scope_label = "SPBDMFUT crypto"
    else:
        if bars[-1].ts.weekday() >= 5:
            return None
        wb = _weekday_bars(bars[-120:])
        scope_label = "SPBDMFUT eq"
    if len(wb) < 55:
        return None
    if not (
        wb[-4].close > wb[-4].open
        and wb[-3].close > wb[-3].open
        and wb[-2].close > wb[-2].open
        and wb[-1].close < wb[-1].open
    ):
        return None
    closes = [wb[j].close for j in range(-21, -1)]
    mean_c = sum(closes) / len(closes)
    std_c = math.sqrt(sum((c - mean_c) ** 2 for c in closes) / len(closes))
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    atr20 = sum(trs) / len(trs)
    if atr20 <= 1e-12 or (2.0 * std_c) >= (1.5 * atr20):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ttm15_3grn_red_crypto_short",
        direction="short",
        last_bar=wb[-1],
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"TTM-сжатие 2σ₂₀/ATR₂₀ = {(2.0 * std_c) / atr20:.2f} < 1.50 ({scope_label})",
            "красное истощение после 3 зелёных свечей подряд (шорт)",
        ),
    )


def detect_swing_prkl80_ttm15_tr13_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red True-Range expansion bar (>= 1.30x) under dual Parkinson + TTM compression.

    Strictly scoped to ``_TQBR`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50), zero volume filter.
    Condition: causal ``sqrt(mean(ln(H/L)^2[-6:-1]) / mean(ln(H/L)^2[-21:-1])) <= 0.80``,
    causal ``2 * std20(close[-21:-1]) < 1.50 * mean(TR[-21:-1])``,
    red bar ``close < open`` with ``TR(last) >= 1.30 * mean(TR[-21:-1])``.

    Iter 72 (TQ_wd 61 stocks, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=201(o81), tr=+0.98%, oW=69.1%, oo=+1.76%, oP=3.21, all=+1.30%,
      aW=66.7%, aP=2.50, H=(+0.88,+1.71), ex=+0.25%, tCl=+3.40, sh=0.045, T+=41/56,
      4/4 yrs > +0.74% (23:+4.39, 24:+1.17, 25:+0.74, 26:+1.77),
      NND/NMJ/L2Y/EXCL_LO20/RW->RW all [PA], plateau 27/27 (100.0%),
      cd=3/5/7 all [PA], horizons 4/4 [PA] (h=3:+0.95 -> 10:+1.34%),
      UQ_ALL=27/201 [PA|AP] (+0.79%, oo=+1.08%, oP=2.74, ex=+0.44%),
      EXCL_atrl80_red_hv15=135 [PA|AP] (+1.33%), EXCL_mad10=130 [PA|AP] (+1.11%),
      50/50 TQ_ALL_S dSR=+0.572, dDD=+53.0pp, 7/7 controls dominated.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if last.close >= last.open:
        return None
    pk_vals = [
        math.log(wb[j].high / wb[j].low) ** 2
        if wb[j].low > 0.0 and wb[j].high >= wb[j].low
        else 0.0
        for j in range(-21, -1)
    ]
    pk_mean_long = sum(pk_vals) / len(pk_vals)
    if pk_mean_long <= 1e-12:
        return None
    park_ratio = math.sqrt((sum(pk_vals[-5:]) / 5.0) / pk_mean_long)
    if park_ratio > 0.80:
        return None
    closes = [wb[j].close for j in range(-21, -1)]
    mean_c = sum(closes) / len(closes)
    std_c = math.sqrt(sum((c - mean_c) ** 2 for c in closes) / len(closes))
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    atr20 = sum(trs) / len(trs)
    if atr20 <= 1e-12 or (2.0 * std_c) >= (1.50 * atr20):
        return None
    tr_ratio = _true_range(last, prev.close) / atr20
    if tr_ratio < 1.30:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_prkl80_ttm15_tr13_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Двойное сжатие PK₅/PK₂₀ = {park_ratio:.2f} ≤ 0.80 и TTM 2σ₂₀/ATR₂₀ = {(2.0 * std_c) / atr20:.2f} < 1.50 (TQBR)",
            f"красный импульс расширения диапазона TR/ATR₂₀ = {tr_ratio:.2f}× ≥ 1.30× (шорт)",
        ),
    )


def detect_swing_oi_djnz5_m10_gap_up04_dry80_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a dry-volume gap-up >= +0.4% when 5d juridical-net flow Z60 <= -1.00 (causal t-1).

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50); 4-tuple ClickHouse compatible. Reuses
    ``_causal_retail_and_jur_net_delta_zscores(window=60, lag=5)``.

    Iter 72 (full 3Y MOEX FUTOI 2024-01..2026-12 + SP2Y 16 roots, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y (exact shipped helper, th=-1.0): [PA|AP] n=23(o10), tr=+1.84%, oW=70.0%, oo=+2.80%,
      oP=3.31, all=+2.26%, aW=69.6%, aP=4.49, H=(+2.15,+2.36), sh=0.130,
      3/3 yrs > +1.84% (24:+1.84, 25:+1.85, 26:+2.80); th=-0.8/-0.9/-1.0 all [PA].
    - Research excl-current audit: n=24, 47/81 (58.0%) [PA], NND [PA|AP],
      cd=3/5/7 [PA], HZ 3/4 [PA], 0/24 overlap vs ``gu04_hv10``, 8/24 vs ``gu04_dry80``,
      50/50 OI_S dSR=+0.153, dDD=+43.9pp, 6/7 controls crushed.
    - Live SP_FRONT (13/19 incl. CRH7, exact helper): n=10, WR=70.0%, +1.88%, PF=6.15,
      H=(+1.82,+1.95), sh=0.300 (SHADOW until n>=15).
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if prev.close <= 0.0:
        return None
    gap_pct = (last.open / prev.close - 1.0) * 100.0
    if gap_pct < 0.4:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume > 0.80 * avg_vol:
        return None
    deltas = _causal_retail_and_jur_net_delta_zscores(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60, lag=5
    )
    if deltas is None:
        return None
    _, djn_z = deltas
    if djn_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_djnz5_m10_gap_up04_dry80_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Отток юрлиц MOEX FUTOI за 5д: Δнетто Z₆₀ = {djn_z:+.2f} ≤ −1.00 (t-1)",
            f"сухой гэп вверх {gap_pct:+.2f}% на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_ttm15_2grn_red_hv12_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a volume-confirmed red reversal after 2 green bars inside a TTM squeeze.

    Strictly scoped to ``_SPBDMFUT`` (crypto uses raw 24/7 bars; equity perps skip weekends).
    Zero EMA, zero SMA(50); excludes ``SPBFUT`` (``SP2Y -0.67%``).
    Condition: causal ``2 * std20(close[-21:-1]) < 1.50 * mean(TR[-21:-1])``,
    2 consecutive green bars ``[-3], [-2]``, red bar ``[-1]``, ``volume >= 1.20 * avg20_vol``.

    Iter 72 (fee=12 bps, carry=5.5 bps/d, hold=5):
    - OKX3 (3Y): [PA|AP] n=32(o13), tr=+1.09%, oW=69.2%, oo=+1.03%, oP=2.23,
      all=+1.07%, aW=62.5%, aP=1.65, H=(+0.54,+1.60), sh=0.281,
      3/3 yrs > +0.49% (24:+0.49, 25:+0.99, 26:+1.46), NND [PA|AP] (+0.89%),
      NO_250302=+1.07%, cd=3/5/7 all [PA], plateau 18/27 (66.7%),
      50/50 dSR=+0.105, dDD=+116.1pp, 5/5 controls dominated (INV_L -1.28%).
    - OKXEQ_wd: [AP] n=16, +1.73%, aP=2.11, oP=2.23; YFEQ_wd: [AP] n=18, +0.75%, oP=2.54.
    - Combined SPBDMFUT: [PA|AP] n=48, tr=+1.40%, oW=60.0%, oo=+1.13%, oP=2.04,
      all=+1.29%, aW=60.4%, aP=1.79, H=(+1.04,+1.54), sh=0.188.
    - EXCL_ttm15_3grn_red: n=18, +0.98%, oo=+1.57%, oP=4.96 (ov=0.438).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT"):
        return None
    if _is_crypto_perp(ticker, instrument_id):
        wb = list(bars[-120:])
        scope_label = "SPBDMFUT crypto"
    else:
        if bars[-1].ts.weekday() >= 5:
            return None
        wb = _weekday_bars(bars[-120:])
        scope_label = "SPBDMFUT eq"
    if len(wb) < 55:
        return None
    if not (
        wb[-3].close > wb[-3].open
        and wb[-2].close > wb[-2].open
        and wb[-1].close < wb[-1].open
    ):
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or wb[-1].volume < 1.20 * avg_vol:
        return None
    closes = [wb[j].close for j in range(-21, -1)]
    mean_c = sum(closes) / len(closes)
    std_c = math.sqrt(sum((c - mean_c) ** 2 for c in closes) / len(closes))
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    atr20 = sum(trs) / len(trs)
    if atr20 <= 1e-12 or (2.0 * std_c) >= (1.50 * atr20):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ttm15_2grn_red_hv12_crypto_short",
        direction="short",
        last_bar=wb[-1],
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"TTM-сжатие 2σ₂₀/ATR₂₀ = {(2.0 * std_c) / atr20:.2f} < 1.50 ({scope_label})",
            f"красный разворот после 2 зелёных свечей на объёме {wb[-1].volume / avg_vol:.2f}× ≥ 1.20× (шорт)",
        ),
    )


def _yang_zhang_variance(bars: Sequence[DailyBar], start: int, end: int) -> float:
    """Compute causal Yang-Zhang OHLC variance over ``bars[start:end]`` (needs ``start >= 1``)."""
    ocs: list[float] = []
    cos: list[float] = []
    rss: list[float] = []
    for idx in range(start, end):
        cur, prev = bars[idx], bars[idx - 1]
        if (
            cur.open > 0.0
            and cur.close > 0.0
            and cur.low > 0.0
            and prev.close > 0.0
            and cur.high >= cur.low
        ):
            ocs.append(math.log(cur.open / prev.close))
            cos.append(math.log(cur.close / cur.open))
            rss.append(
                math.log(cur.high / cur.close) * math.log(cur.high / cur.open)
                + math.log(cur.low / cur.close) * math.log(cur.low / cur.open)
            )
    n = len(ocs)
    if n < 3:
        return 0.0
    mean_o = sum(ocs) / n
    var_o = sum((x - mean_o) ** 2 for x in ocs) / (n - 1)
    mean_c = sum(cos) / n
    var_c = sum((x - mean_c) ** 2 for x in cos) / (n - 1)
    var_rs = sum(rss) / n
    k = 0.34 / (1.34 + (n + 1.0) / max(n - 1.0, 1.0))
    return max(var_o + k * var_c + (1.0 - k) * var_rs, 0.0)


def detect_swing_yzttm15_grn_red_hv10_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a volume-confirmed green->red reversal under dual Yang-Zhang + TTM compression.

    Strictly scoped to ``_TQBR`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50).
    Condition: causal ``sqrt(YZ_var[-6:-1] / YZ_var[-21:-1]) <= 0.80``,
    causal ``2 * std20(close[-21:-1]) < 1.50 * mean(TR[-21:-1])``,
    prev green, last red with ``last.close < prev.close``, and ``volume >= 1.00 * avg20_vol``.

    Iter 73 (TQ_wd 61 stocks, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=147(o59), tr=+0.65%, oW=67.8%, oo=+1.23%, oP=2.79, all=+0.88%,
      aW=61.2%, aP=1.92, H=(+0.66,+1.09), ex=+0.26%, tCl=+2.67, sh=0.061, T+=38/56,
      3/3 full yrs > +0.41% (24:+0.41, 25:+1.49, 26:+0.84),
      NND/NMJ/L2Y/EXCL_LO20/RW->RW all [PA|AP], plateau 27/27 (100.0%),
      cd=3/5/7 all [PA], horizons 4/4 [PA] (h=3:+0.61 -> 10:+0.98%),
      EXCL_atrl80_grn_red_hv12=80 [PA|AP] (+0.70%, oo=+0.86%, oP=2.14, ex=+0.31%),
      EXCL_both=65 [PA|AP] (+0.60%, oo=+0.76%, oP=2.01, ex=+0.27%),
      50/50 TQ_ALL_S dSR=+0.149, dDD=+55.0pp, 8/8 controls dominated.
    """
    if not instrument_id.upper().endswith("_TQBR"):
        return None
    if not bars or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    if not (prev.close > prev.open and last.close < last.open and last.close < prev.close):
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    yz_long = _yang_zhang_variance(wb, len(wb) - 21, len(wb) - 1)
    if yz_long <= 1e-12:
        return None
    yz_short = _yang_zhang_variance(wb, len(wb) - 6, len(wb) - 1)
    yz_ratio = math.sqrt(yz_short / yz_long)
    if yz_ratio > 0.80:
        return None
    closes = [wb[j].close for j in range(-21, -1)]
    mean_c = sum(closes) / len(closes)
    std_c = math.sqrt(sum((c - mean_c) ** 2 for c in closes) / len(closes))
    trs = [_true_range(wb[j], wb[j - 1].close) for j in range(-21, -1)]
    atr20 = sum(trs) / len(trs)
    if atr20 <= 1e-12 or (2.0 * std_c) >= (1.50 * atr20):
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_yzttm15_grn_red_hv10_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Двойное сжатие Yang-Zhang YZ₅/YZ₂₀ = {yz_ratio:.2f} ≤ 0.80 и TTM 2σ₂₀/ATR₂₀ = {(2.0 * std_c) / atr20:.2f} < 1.50 (TQBR)",
            f"красный разворот после зелёной свечи ниже пред. закрытия на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (шорт)",
        ),
        has_volume_confirm=True,
    )


def detect_swing_oi_jnz_m10_dry70_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a dry-volume red bar (vol <= 0.70x avg20) when jur-net Z60 <= -1.00 (causal t-1).

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50); 4-tuple ClickHouse compatible. Reuses ``_causal_jur_net_zscore``.

    Iter 73 (full 3Y MOEX FUTOI + SP2Y & live SP_FRONT 13/19 incl. CRH7, hold=5):
    - SP2Y: [PA|AP] n=211(o85), tr=+0.44%, oW=61.2%, oo=+0.73%, oP=1.68, all=+0.56%,
      aW=57.8%, aP=1.53, H=(+0.57,+0.55), tCl=+2.62, sh=0.128, NND [PA|AP] (+0.66%),
      LOSO 4/4 [PA], cd=3/5/7 [PA], HZ 5/7/10 [PA] (+0.56->+0.71%), plateau 26/27 (96.3%),
      UQ_OI=51 [AP] (+0.68%, aP=1.72, 3/3 yrs > 0), 50/50 OI_S dSR=+0.148, ALL_SP_S dSR=+0.243.
    - Live SP_FRONT 13/19: [PA|AP] n=35(o14), tr=+1.24%, oW=64.3%, oo=+1.29%, oP=2.66,
      all=+1.26%, aW=62.9%, aP=2.64, H=(+1.77,+0.77), tCl=+2.14, sh=0.200.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    if last.close >= last.open:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume > 0.70 * avg_vol:
        return None
    jn_z = _causal_jur_net_zscore(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60
    )
    if jn_z is None or jn_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jnz_m10_dry70_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Медвежий перекос юрлиц MOEX FUTOI: нетто Z₆₀ = {jn_z:+.2f} ≤ −1.00 (t-1)",
            f"сухая красная свеча на объёме {last.volume / avg_vol:.2f}× ≤ 0.70× (нет спроса, шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_oi_jnz_m10_gu04_doji_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a gap-up >= +0.4% doji (|C-O|/(H-L) <= 0.35) when jur-net Z60 <= -1.00 (causal t-1).

    Strictly scoped to MOEX FORTS ``_SPBFUT`` on weekday bars (``_weekday_bars(bars[-120:])``).
    Zero EMA, zero SMA(50); 4-tuple ClickHouse compatible. Reuses ``_causal_jur_net_zscore``.

    Iter 73 (full 3Y MOEX FUTOI + SP2Y & live SP_FRONT 13/19 incl. CRH7, hold=5):
    - SP2Y: [PA|AP] n=45(o18), tr=+1.01%, oW=83.3%, oo=+2.01%, oP=3.18, all=+1.41%,
      aW=68.9%, aP=2.37, H=(+1.02,+1.79), tCl=+1.80, sh=0.178,
      3/3 yrs > +1.25% (24:+1.25, 25:+1.64, 26:+1.41), NND [PA|AP] (+1.49%),
      cd=3/5/7 [PA], HZ 5/7/10 [PA] (+1.41->+1.89%), plateau 79/81 (97.5%),
      EXCL_rlz10_gu04_hv10=31 [PA|AP] (+1.82%, oW=84.6%, oP=3.40),
      UQ_OI=11 (+0.86%), 50/50 OI_S dSR=+0.078, ALL_SP_S dSR=+0.121.
    - Live SP_FRONT 13/19: [PA|AP] n=25(o10), tr=+1.14%, oW=90.0%, oo=+2.87%, oP=5.56,
      all=+1.84%, aW=80.0%, aP=3.45, H=(+1.43,+2.21), tCl=+2.09, sh=0.240.
    """
    if not instrument_id.upper().endswith("_SPBFUT"):
        return None
    if not bars or not positioning_history or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last, prev = wb[-1], wb[-2]
    rng = last.high - last.low
    if prev.close <= 0.0 or rng <= 0.0:
        return None
    gap_pct = (last.open / prev.close - 1.0) * 100.0
    body_frac = abs(last.close - last.open) / rng
    if gap_pct < 0.4 or body_frac > 0.35:
        return None
    jn_z = _causal_jur_net_zscore(
        positioning_history, last.ts.strftime("%Y-%m-%d"), window=60
    )
    if jn_z is None or jn_z > -1.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jnz_m10_gu04_doji_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Медвежий перекос юрлиц MOEX FUTOI: нетто Z₆₀ = {jn_z:+.2f} ≤ −1.00 (t-1)",
            f"доджи (|тело|/диап. = {body_frac:.2f} ≤ 0.35) после гэпа вверх {gap_pct:+.2f}% (истощение, шорт)",
        ),
        positioning_aligned=True,
    )


def detect_swing_gk80_2grn_red_dry80_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry-volume red reversal after 2 green bars under Garman-Klass compression.

    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``);
    excludes equity perps because 2Y ``YFEQ`` is negative (``-1.00%``, n=66) vs
    3Y ``OKX3`` (``+0.79%``, n=108). Zero overlap (``0/108``) with ``ttm15_2grn_red_hv12``.

    Iter 73 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=108(o44), tr=+0.58%, oW=65.9%, oo=+1.10%, oP=1.75, all=+0.79%,
      aW=55.6%, aP=1.40, H=(+0.91,+0.67), sh=0.231, T+=5/5,
      3/3 yrs > +0.28% (24:+0.28, 25:+1.01, 26:+1.05), NND/NO_MAR [PA|AP],
      cd=3/5/7 [PA], HZ 4/4 [PA] (h=3:+1.15 -> 10:+1.07%),
      plateau 9/9 (100.0%) [15/27 on gk x vr x l], 6/6 controls dominated,
      UQ_ALL=51 [PA] (+0.56%, oW=66.7%, oP=1.45),
      EXCL_ml_confluence5=77 [PA|AP] (+1.18%, oP=1.63, T+=5/5),
      50/50 OKX3_S dSR=+0.021, dDD=+87.4pp.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 55:
        return None
    if not (
        wb[-3].close > wb[-3].open
        and wb[-2].close > wb[-2].open
        and wb[-1].close < wb[-1].open
    ):
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or wb[-1].volume > 0.80 * avg_vol:
        return None
    gk_c = 2.0 * math.log(2.0) - 1.0
    gk_vals = [
        max(
            0.5 * (math.log(wb[j].high / wb[j].low) ** 2)
            - gk_c * (math.log(wb[j].close / wb[j].open) ** 2),
            0.0,
        )
        if wb[j].low > 0.0 and wb[j].open > 0.0 and wb[j].close > 0.0 and wb[j].high >= wb[j].low
        else 0.0
        for j in range(-21, -1)
    ]
    gk_long = sum(gk_vals) / len(gk_vals)
    if gk_long <= 1e-12:
        return None
    gk_ratio = math.sqrt((sum(gk_vals[-5:]) / 5.0) / gk_long)
    if gk_ratio > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_gk80_2grn_red_dry80_crypto_short",
        direction="short",
        last_bar=wb[-1],
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие Garman-Klass GK₅/GK₂₀ = {gk_ratio:.2f} ≤ 0.80 (крипто 24/7)",
            f"сухой красный разворот после 2 зелёных свечей (объём {wb[-1].volume / avg_vol:.2f}× ≤ 0.80×, шорт)",
        ),
    )


def _rogers_satchell_var(bar: DailyBar) -> float:
    if bar.open > 0.0 and bar.close > 0.0 and bar.low > 0.0 and bar.high >= bar.low:
        return max(
            math.log(bar.high / bar.close) * math.log(bar.high / bar.open)
            + math.log(bar.low / bar.close) * math.log(bar.low / bar.open),
            0.0,
        )
    return 0.0


def _garman_klass_var(bar: DailyBar) -> float:
    gk_c = 2.0 * math.log(2.0) - 1.0
    if bar.low > 0.0 and bar.open > 0.0 and bar.close > 0.0 and bar.high >= bar.low:
        return max(
            0.5 * (math.log(bar.high / bar.low) ** 2)
            - gk_c * (math.log(bar.close / bar.open) ** 2),
            0.0,
        )
    return 0.0


def detect_swing_vovgk70_ttm15_brk_lo5_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a 5-weekday-low red breakdown under GK Vol-of-Vol + TTM squeeze on ``_TQBR``.

    Zero EMA, zero SMA(50), zero volume filter; strictly scoped to ``_TQBR``
    because cross-markets fail (``OKX3 -0.13%``, ``YFEQ -0.76%``, ``OKXEQ -0.04%``,
    ``SP2Y -0.24%``). Uses weekday bars for signal geometry (skips weekend triggers).

    Iter 74 (TQ_wd 61, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=578, tr=+0.96%, oW=53.4%, oo=+0.54%, oP=1.47, all=+0.79%,
      aW=58.0%, aP=1.72, H=(+1.05,+0.53), ex=+0.35%, tCl=+3.26, sh=0.031,
      T+=43/61, 4/4 yrs > +0.40% (23:+1.12, 24:+0.95, 25:+0.40, 26:+1.02),
      NND/NMJ/L2Y/RW->RW all [PA|AP], CD 3/5/7 [PA], plateau 25/27 (92.6%),
      6/6 controls dominated, UQ_ALL=71 [PA|AP] (+0.63%, oW=58.6%, oP=1.53,
      ex=+0.28%), UQ_NND=58 [PA|AP] (+0.81%, oP=2.06), EXCL_TOP2=342 [PA|AP],
      50/50 TQ_ALL_S dSR=+0.002, dDD=+0.7pp.
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    if last.close >= last.open:
        return None
    low5 = min(b.low for b in wb[-6:-1])
    if last.close >= low5:
        return None
    gk_vols = [math.sqrt(_garman_klass_var(wb[j])) for j in range(-21, -1)]
    gk_std_long = _pop_std(gk_vols)
    if gk_std_long <= 1e-12:
        return None
    vov_ratio = _pop_std(gk_vols[-5:]) / gk_std_long
    if vov_ratio > 0.70:
        return None
    closes20 = [wb[j].close for j in range(-21, -1)]
    trs20 = [
        max(
            wb[j].high - wb[j].low,
            abs(wb[j].high - wb[j - 1].close),
            abs(wb[j].low - wb[j - 1].close),
        )
        for j in range(-21, -1)
    ]
    atr20 = sum(trs20) / len(trs20)
    if atr20 <= 1e-12:
        return None
    ttm_ratio = (2.0 * _pop_std(closes20)) / atr20
    if ttm_ratio >= 1.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vovgk70_ttm15_brk_lo5_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие vol-of-vol Garman-Klass ({vov_ratio:.2f} ≤ 0.70) + TTM ({ttm_ratio:.2f} < 1.50)",
            f"красный пробой 5д минимума ({low5:.2f}, закрытие {last.close:.2f}, шорт)",
        ),
    )


def detect_swing_vovrs70_tr15_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red TR >= 1.50x expansion out of drift-free RS Vol-of-Vol compression.

    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``);
    equity perps fail (``OKXEQ -0.84%`` n=44, ``YFEQ -0.05%`` n=124), reinforcing
    the ``SPBDMFUT_CRYPTO/EQ`` split. Zero EMA, zero SMA(50), zero volume filter.

    Iter 74 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=117, tr=+2.05%, oW=66.0%, oo=+1.54%, oP=1.90, all=+1.85%,
      aW=67.5%, aP=2.20, H=(+2.07,+1.63), tCl=+2.13, sh=0.231, T+=4/5,
      3/3 yrs > +1.53% (24:+1.53, 25:+1.86, 26:+2.19), NND/NO_MAR [PA|AP],
      CD 3/5/7 [PA], HZ 5/7/10 [PA] monotonic (+1.85 -> +2.10 -> +2.13%),
      plateau 25/27 (92.6%), 5/5 controls dominated,
      UQ_ALL=23 [PA|AP] (+1.12%, oW=80.0%, oP=1.43),
      EXCL_TOP2=58 [PA|AP] (+1.73%, T+=5/5),
      50/50 OKX3_S dSR=+0.009, dDD=+4.3pp.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    if last.close >= last.open:
        return None
    trs20 = [
        max(
            wb[j].high - wb[j].low,
            abs(wb[j].high - wb[j - 1].close),
            abs(wb[j].low - wb[j - 1].close),
        )
        for j in range(-21, -1)
    ]
    atr20 = sum(trs20) / len(trs20)
    if atr20 <= 1e-12:
        return None
    tr_last = max(last.high - last.low, abs(last.high - wb[-2].close), abs(last.low - wb[-2].close))
    tr_ratio = tr_last / atr20
    if tr_ratio < 1.50:
        return None
    rs_vols = [math.sqrt(_rogers_satchell_var(wb[j])) for j in range(-21, -1)]
    rs_std_long = _pop_std(rs_vols)
    if rs_std_long <= 1e-12:
        return None
    vov_ratio = _pop_std(rs_vols[-5:]) / rs_std_long
    if vov_ratio > 0.70:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vovrs70_tr15_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие vol-of-vol Rogers-Satchell ({vov_ratio:.2f} ≤ 0.70, крипто 24/7)",
            f"красный импульс расширения TR/TR₂₀ = {tr_ratio:.2f}× ≥ 1.50× (шорт)",
        ),
    )


def detect_swing_rs80_ib_grn_np04_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a green inside bar under drift-free RS compression without prior-bar panic.

    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``);
    equity perps and MOEX fail (``OKXEQ -1.11%`` n=15, ``YFEQ -0.91%`` n=35,
    ``TQBR +0.05%`` n=582, ``SP2Y -0.50%`` n=123), reinforcing Owner #3 split.
    Zero EMA, zero SMA(50), zero volume filter.

    Iter 75 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=69, tr=+0.91%, oW=64.3%, oo=+0.88%, oP=1.68, all=+0.90%,
      aW=63.8%, aP=1.57, H=(+0.91,+0.88), tCl=+1.15, sh=0.261, T+=4/5,
      3/3 yrs > +0.81% (24:+0.81, 25:+0.97, 26:+0.89),
      NND [PA|AP] (60/+0.64%, oP=1.30, H=(+0.33,+0.94)),
      NO_MAR/EX_TOP2 [PA|AP], CD 3/5/7 [PA], HZ 3/5/7 [PA],
      plateau 24/27 (88.9%) 3D & 18/18 (100.0%) 2D (rs<=0.70..0.80 x np),
      6/6 controls dominated (INV_SHORT -1.63%, RS_HI -0.64%, NO_RS -0.43%),
      OVERLAP dir=3/69 (4.3%), any=8/69 (11.6%),
      UQ_DIR=66 [PA|AP] (+0.96%, aW=63.6%, aP=1.62, H=(+0.96,+0.96), T+=5/5),
      50/50 OKX3_L SR 0.669->0.850 (+0.181), DD -51.2%->-34.0% (+17.1pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 55:
        return None
    last = wb[-1]
    prev = wb[-2]
    prev2 = wb[-3]
    if last.close <= last.open:
        return None
    if not (last.high <= prev.high and last.low >= prev.low):
        return None
    if prev2.close <= 0.0 or (prev.close / prev2.close - 1.0) <= -0.04:
        return None
    rs_vars = [_rogers_satchell_var(wb[j]) for j in range(-21, -1)]
    rs_long = sum(rs_vars) / len(rs_vars)
    if rs_long <= 1e-12:
        return None
    rs_ratio = math.sqrt((sum(rs_vars[-5:]) / 5.0) / rs_long)
    if rs_ratio > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rs80_ib_grn_np04_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие Rogers-Satchell RS₅/RS₂₀ = {rs_ratio:.2f} ≤ 0.80 (крипто 24/7)",
            "зелёный внутренний бар без паники накануне (r[t-1] > −4%, лонг)",
        ),
    )


def _causal_doi_pct_zscore(
    history: Sequence[FortsPositioningPoint],
    bar_date_iso: str,
    *,
    window: int = 60,
    lag: int = 6,
    max_staleness_days: int = 10,
) -> float | None:
    """Strictly causal ``t-1`` Z-score of ``lag``-day relative OI change (``oi1/oi0 - 1``).

    4-tuple ClickHouse compatible: ``(trade_date, total_oi, retail_long_pct, jur_net, ...)``.
    Applies ``0.4 <= oi1/oi0 <= 2.5`` roll-jump guard.
    """
    if not history:
        return None
    bar_d = date.fromisoformat(bar_date_iso)
    by_date: dict[str, FortsPositioningPoint] = {}
    for pt in history:
        if pt[0] < bar_date_iso:
            by_date[pt[0]] = pt
    if len(by_date) < window + lag + 2:
        return None
    pts = [by_date[k] for k in sorted(by_date)]
    if (bar_d - date.fromisoformat(pts[-1][0])).days > max_staleness_days:
        return None
    deltas: list[float | None] = []
    for k in range(lag, len(pts)):
        oi0, oi1 = pts[k - lag][1], pts[k][1]
        if oi0 > 0 and oi1 > 0 and 0.4 <= oi1 / oi0 <= 2.5:
            deltas.append(oi1 / oi0 - 1.0)
        else:
            deltas.append(None)
    if not deltas or deltas[-1] is None:
        return None
    tail = [x for x in deltas[-window - 1 : -1] if x is not None]
    if len(tail) < max(20, window // 2):
        return None
    sd = _pop_std(tail)
    if sd <= 1e-9:
        return None
    return (deltas[-1] - (sum(tail) / len(tail))) / sd


def detect_swing_oi_doi6_m05_vovpk75_ib_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red inside bar under 6d OI outflow Z60 <= -0.50 & PK Vol-of-Vol <= 0.75 on ``_SPBFUT``.

    4-tuple ClickHouse compatible (zero EMA, zero SMA(50), zero volume filter).

    Iter 76 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=81, tr=+0.58%, oW=63.6%, oo=+1.58%, oP=2.64, all=+0.99%,
      aW=64.2%, aP=2.03, H=(+0.75,+1.22), tCl=+1.90, T+=13/16, sh=0.099,
      3/3 yrs > +0.13% (24:+1.08, 25:+0.13, 26:+2.00),
      NND [PA|AP] (65/+0.97%, oP=2.70), CD 3/5/7 [PA|AP], HZ 3/5/7/10 [PA|AP],
      LOSO_PA=6/6, plateau 21/27 (77.8%) 3D & 9/9 (100.0%) W x th,
      7/7 controls crushed (INV_LONG -1.40%, NOT_DOI -0.06%, INV_DOI -0.23%, VOV_HI -0.02%),
      ovOI=0.148 (max_det=0.099), UQ_OI=69/81 [PA|AP] (+0.94%, oP=2.85, T+=13/16),
      50/50 OI_S SR 1.471->1.686 (+0.215), DD -71.1%->-46.3% (+24.8pp).
    - Live SP_FRONT 13/19 [AP] n=16, WR=93.8%, +2.93%, PF=26.08, H=(+2.44,+3.41), T+=9/10.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 60:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high <= last.low or prev.high <= prev.low:
        return None
    if last.close >= last.open:
        return None
    if not (last.high <= prev.high and last.low >= prev.low):
        return None
    four_ln2 = 4.0 * math.log(2.0)
    pk_vals = [
        (math.log(wb[j].high / wb[j].low) ** 2 / four_ln2)
        if wb[j].high > wb[j].low > 0.0
        else 0.0
        for j in range(-21, -1)
    ]
    sd_long = _pop_std(pk_vals)
    if sd_long <= 1e-12:
        return None
    vov_pk = _pop_std(pk_vals[-5:]) / sd_long
    if vov_pk > 0.75:
        return None
    doi_z = _causal_doi_pct_zscore(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
        lag=6,
    )
    if doi_z is None or doi_z > -0.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_doi6_m05_vovpk75_ib_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Отток ОИ MOEX FUTOI за 6д (Z₆₀ = {doi_z:+.2f} ≤ −0.50, t−1)",
            f"сжатие vol-of-vol Parkinson ({vov_pk:.2f} ≤ 0.75) + красный внутренний бар (шорт)",
        ),
    )


def detect_swing_uwz90_r3_subavg_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a thin-volume green upper-wick exhaustion spike after a 3-day rally on crypto perps.

    Non-vol-compression, zero EMA, zero SMA(50); strictly scoped to 24/7 crypto perpetuals on
    ``_SPBDMFUT`` (``_is_crypto_perp``) because equity perps and MOEX fail (``OKXEQ_wd`` ``--``,
    ``YFEQ_wd`` ``--``, ``TQBR_wd`` ``-0.26%``, ``SP2Y_wd`` ``-0.16%``), reinforcing Owner #3.

    Iter 77 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=91, tr=+2.10%, oW=75.7%, oo=+1.65%, oP=4.15, all=+1.91%, aW=70.3%, aP=2.86,
      H=(+2.25,+1.59), tCl=+3.66, T+=5/5, sh=0.242, 32 months, 3/3 yrs > +1.69%,
      NND [PA|AP] (66/+1.91%, oP=3.62), NO_MAR [PA|AP] (84/+1.91%, oP=5.62),
      EX_TOP2 [PA|AP] (51/+2.28%, oW=90.5%, oP=9.72), LOO 5/5 [PA],
      CD 3/5/7 [PA], HZ 3/5/7/10 [PA] (+2.13 -> +1.91 -> +2.50 -> +2.71%),
      PLATEAU 36/36 (100.0%) [PA|AP] (w=60,75,90,120 x z=1.25,1.50,1.75 x vr=0.85,1.00,1.15),
      8/8 controls crushed (INV_LONG -2.55% T=0/5, UWZ_LT0 -0.34%, NO_UWZ +0.04%, HV_VOL -1.32%),
      OV dir=0.264 / any=0.275 (max_det=0.088),
      UQ_DIR=67 [PA|AP] (+1.92%, oP=2.80, tCl=+3.08, T+=5/5), UQ_NND=49 [PA|AP] (+1.95%),
      UQ_TOL2=16 [AP] (+2.19%), 50/50 OKX3_S SR -0.102->+0.449 (+0.551), DD +179.9pp.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 91:
        return None
    last = wb[-1]
    if last.high <= last.low or last.close <= last.open:
        return None
    if wb[-4].close <= 0.0 or last.close <= wb[-4].close:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume > avg_vol:
        return None
    uwick_hist = [
        (b.high - max(b.open, b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-91:-1]
    ]
    sd = _pop_std(uwick_hist)
    if sd <= 1e-12:
        return None
    uw_last = (last.high - max(last.open, last.close)) / (last.high - last.low)
    uw_z = (uw_last - (sum(uwick_hist) / len(uwick_hist))) / sd
    if uw_z < 1.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_uwz90_r3_subavg_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Истощение верхней тени (Z₉₀ = {uw_z:+.2f} ≥ +1.50) на зелёной свече после 3д роста (крипто 24/7)",
            f"низкий объём ({last.volume / avg_vol:.2f}× ≤ 1.00× avg20, шорт)",
        ),
    )


def detect_swing_oi_doi6_m05_vovpk75_hammer_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a lower-wick hammer trap under 6d OI outflow Z60 <= -0.50 & PK Vol-of-Vol <= 0.75.

    4-tuple ClickHouse compatible (zero EMA, zero SMA(50), zero volume filter), scoped to ``_SPBFUT``.

    Iter 77 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=135, tr=+0.20%, oW=68.5%, oo=+1.08%, oP=2.11, all=+0.55%, aW=60.7%, aP=1.52,
      H=(+0.23,+0.87), tCl=+2.30, T+=10/16, sh=0.104,
      CD 3/5/7 [PA], HZ 4/4 [PA] monotonic (+0.43 -> +0.55 -> +0.65 -> +0.71%),
      plateau 23/27 (85.2%) 3D & 8/9 (88.9%) W x th,
      6/6 controls crushed (INV_LONG -0.84%, NOT_DOI +0.04%, INV_DOI +0.04%, VOV_HI +0.00%, NO_VOV +0.20%),
      OV_OI=0.230 (vs ib_red=0.081), UQ_OI=104 [PA] (+0.48%, oP=2.12),
      50/50 OI_S SR 1.646->2.080 (+0.433), DD -96.7%->-46.1% (+50.6pp).
    - Live SP_FRONT 14/19 (11 contracts): n=14/15, WR=64.29%, +0.804%, PF=2.32, H=(+1.274,+0.335), sh=0.143.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 60:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lower_wick = (min(last.open, last.close) - last.low) / rng
    body_frac = abs(last.close - last.open) / rng
    if lower_wick < 0.50 or body_frac > 0.35:
        return None
    four_ln2 = 4.0 * math.log(2.0)
    pk_vals = [
        (math.log(wb[j].high / wb[j].low) ** 2 / four_ln2)
        if wb[j].high > wb[j].low > 0.0
        else 0.0
        for j in range(-21, -1)
    ]
    sd_long = _pop_std(pk_vals)
    if sd_long <= 1e-12:
        return None
    vov_pk = _pop_std(pk_vals[-5:]) / sd_long
    if vov_pk > 0.75:
        return None
    doi_z = _causal_doi_pct_zscore(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
        lag=6,
    )
    if doi_z is None or doi_z > -0.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_doi6_m05_vovpk75_hammer_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Отток ОИ MOEX FUTOI за 6д (Z₆₀ = {doi_z:+.2f} ≤ −0.50, t−1)",
            f"сжатие vol-of-vol Parkinson ({vov_pk:.2f} ≤ 0.75) + ловушка молота (тень {lower_wick * 100:.0f}%, шорт)",
        ),
    )


def detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short Dark Cloud Cover under 7d OI outflow Z60 <= -0.60 & GK Vol-of-Vol <= 0.75 on ``_SPBFUT``.

    4-tuple ClickHouse compatible (zero EMA, zero SMA(50), zero volume filter).

    Iter 78 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=84, tr=+0.55%, oW=61.8%, oo=+1.28%, oP=2.16, all=+0.84%, aW=56.0%, aP=1.78,
      H=(+1.14,+0.55), tCl=+2.35, T+=7/14, sh=0.119, SP_NND [PA|AP] (+1.11%, 3/3 yrs > +0.37%),
      CD 3/5/7 [PA|AP], HZ 3/5/7/10 [PA|AP] monotonic (+0.44 -> +0.84 -> +0.94 -> +1.09%),
      LOSO_PA=6/6, plateau 27/36 (75.0%) 3D (35/36 AP) & 9/9 (100.0%) W x th,
      7/7 controls crushed (INV_LONG -1.41%, NOT_DOI +0.07%, INV_DOI +0.13%, VOV_HI -1.13%,
      NO_VOV +0.05%, NO_PAT -0.09%, OPP_PAT +0.23% [--]),
      OV_OI=0.226 (max_det=0.060), UQ_OI=65 [PA|AP] (+0.50%, oP=1.82), UQ_NND=52 [PA|AP] (+0.76%),
      50/50 OI_S SR 0.807->0.858 (+0.051), DD -108.3%->-99.6% (+8.7pp).
    - Live SP_FRONT 13/19 (11 contracts, 18/18 positive stability grid): [AP] n=17, WR=52.9%,
      +0.44%, PF=1.37, H=(+0.12,+0.73), wf_stable=True.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 60:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high <= last.low or prev.high <= prev.low:
        return None
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open > prev.close
        and last.close < (prev.open + prev.close) * 0.5
    ):
        return None
    gk_vals = [_garman_klass_var(wb[j]) for j in range(-20, 0)]
    sd_long = _pop_std(gk_vals)
    if sd_long <= 1e-14:
        return None
    vov_gk = _pop_std(gk_vals[-5:]) / sd_long
    if vov_gk > 0.75:
        return None
    doi_z = _causal_doi_pct_zscore(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
        lag=7,
    )
    if doi_z is None or doi_z > -0.60:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_doi7_m06_vovgk75_dark_cloud_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Отток ОИ MOEX FUTOI за 7д (Z₆₀ = {doi_z:+.2f} ≤ −0.60, t−1)",
            f"сжатие vol-of-vol Garman-Klass ({vov_gk:.2f} ≤ 0.75) + завеса из тёмных облаков (шорт)",
        ),
    )


def detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a green 2-bar ATR-normalized close-to-low absorption spike after a 2-day dip on crypto perps.

    Non-IB, non-lower-wick-Z, non-vol-compression, zero EMA, zero SMA(50); strictly scoped to
    24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``) because equities and MOEX fail
    (``YFEQ_wd -0.03%``, ``TQBR_wd -0.86%``, ``SP2Y_wd -0.47%`` vs ``OKXEQ_wd +1.35%``), reinforcing Owner #3.

    Iter 79 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=36(o15), tr=+3.38%, oW=86.7%, oo=+2.34%, oP=4.71, all=+2.95%, aP=4.24,
      H=(+2.96,+2.94), tCl=+1.82, sh=0.222, mos=15, T+=4/5, 3/3 yrs > +2.84% (24:+2.96, 25:+3.09, 26:+2.84),
      NND [PA|AP] (21/+1.82%, oW=77.8%, oP=2.22, 3/3 yrs > +1.64%), NOMAR identical,
      EX_TOP2 [PA|AP] (21/+1.64%, oW=77.8%, oP=2.12, 3/3 yrs > +0.73%), LOO 5/5 [PA],
      CD 3/5/7 [PA], HZ 3/5/7/10 (+1.91 -> +2.95 -> +2.33 -> +1.84%, h3/5/7 PA, h10 AP),
      PLATEAU 3D (60,90,120)x(0.5,0.75,1.0)x(1.25,1.5,1.75): PA=11/27 (40.7%), AP=18/27 (66.7%),
      7/7 controls crushed (INV_S -4.01% T=0/5, Z_LT0 -0.44%, NO_C2L -0.35%, HV_VOL -1.86%,
      RED_OPP -0.45%, R2_POS -0.34%, NO_VR [P-] +0.77% H2=-0.20%),
      OV dir=0.056 (2/36) / any=0.556 / tol2=0.306,
      UQ_DIR=34 [PA|AP] (+2.57%, oW=85.7%, oP=4.24, 3/3 yrs > +2.29%),
      UQ_TOL2=25 [PA|AP] (+1.09%, oW=90.0%, oP=5.65), UQ_NND=20 [PA|AP] (+1.58%, oP=2.37, 3/3 yrs > +1.07%).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    n = len(wb)
    if n < 106:
        return None
    last = wb[-1]
    if last.close <= last.open or last.close <= 0.0:
        return None
    if wb[-3].close <= 0.0 or last.close >= wb[-3].close:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume > 1.50 * avg_vol:
        return None
    tr_list = [wb[0].high - wb[0].low]
    for i in range(1, n):
        tr_list.append(
            max(
                wb[i].high - wb[i].low,
                abs(wb[i].high - wb[i - 1].close),
                abs(wb[i].low - wb[i - 1].close),
            )
        )
    c2la = [0.0] * n
    for i in range(14, n):
        atr_sma = sum(tr_list[i - 13 : i + 1]) / 14.0
        if atr_sma > 1e-12:
            c2la[i] = (wb[i].close - wb[i].low) / atr_sma
    c2la2 = [(c2la[i] + c2la[i - 1]) * 0.5 for i in range(n)]
    hist = c2la2[-91:-1]
    sd = _pop_std(hist)
    if sd <= 1e-12:
        return None
    z_val = (c2la2[-1] - (sum(hist) / len(hist))) / sd
    if z_val < 0.75:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"2д выкуп от минимумов в ATR (c2la2 Z₉₀ = {z_val:+.2f} ≥ +0.75) после 2д отката (крипто 24/7)",
            f"зелёная свеча без паники объёма ({last.volume / avg_vol:.2f}× ≤ 1.50× avg20, лонг)",
        ),
    )


def detect_swing_bf_comp80_hv10_bear_eng_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a bearish engulfing bar on >=1.0x volume out of 5d/20d candle-body compression on TQBR.

    Zero EMA, zero SMA(50), zero VoV/TTM, zero lo5/lo20; strictly scoped to ``_TQBR`` because
    cross-universes fail raw gate (``OKX3 --``, ``OKXEQ_wd -0.23%``, ``YFEQ_wd --``, ``SP2Y_wd --``).

    Iter 79 (TQ_wd 61, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=152(o61), tr=+1.21%, oW=68.9%, oo=+1.48%, oP=2.59, all=+1.32%, aP=2.40, ex=+0.58%,
      H=(+1.43,+1.21), tCl=+4.04, t3=0.08, 3/3 full yrs > +0.54% (23:-3.12, 24:+2.11, 25:+0.54, 26:+1.56),
      NND [PA|AP] (123/+1.34%, ex=+0.60%), NMJ [PA|AP] (133/+1.13%, ex=+0.68%),
      L2Y [PA|AP] (104/+1.06%, ex=+0.63%), RW->RW [PA|AP] (153/+1.12%, ex=+0.37%),
      EXCL_LO20 [PA|AP] (135/+1.22%, ex=+0.58%), EX_TOP3D [PA|AP] (140/+1.34%, ex=+0.55%),
      EX_TOP2T [PA|AP] (141/+1.44%, ex=+0.56%), CD 3/5/7 [PA],
      HZ 3/5/7/10 [PA] (+0.98/ex+0.23, +1.32/ex+0.58, +1.27/ex+0.52, +1.30/ex+0.56),
      PLATEAU 3D: PA=24/27 (88.9%), AP=27/27 (100.0%), PA&ex>=0.1=18/27,
      6/6 controls crushed (INV_L -1.85% tCl=-5.62, BF_HI ex=-0.16%, NO_BF ex=-0.10%,
      LOW_VOL ex=-0.13%, NO_HV ex=+0.07%, BULL_ENG +0.04% ex=-0.07%),
      OV exact=0.776 / tol2=0.862 (max_det=0.322),
      UQ_ALL=34 [PA|AP] (+0.61%, oW=57.1%, oo=+0.48%, oP=1.30, ex=+0.37%, H=(+1.08,+0.14)).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 25:
        return None
    prev, last = wb[-2], wb[-1]
    if prev.close <= prev.open or last.close >= last.open:
        return None
    if last.open < prev.close or last.close > prev.open:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    bf = [abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0 for b in wb[-20:]]
    b5 = sum(bf[-5:]) / 5.0
    b20 = sum(bf) / 20.0
    if b20 <= 1e-8 or (b5 / b20) > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bf_comp80_hv10_bear_eng_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие тел свечей (bf₅/bf₂₀ = {b5 / b20:.2f} ≤ 0.80) + медвежье поглощение (TQBR)",
            f"объём выше среднего ({last.volume / avg_vol:.2f}× ≥ 1.00× avg20, шорт)",
        ),
    )


def detect_swing_bf_comp80_hv15_hang_man_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume hanging-man trap after a 5-day advance out of 5d/20d body compression on TQBR.

    Second member of the ``bf_comp80`` family (zero EMA, zero SMA(50), zero VoV/TTM, zero lo5/lo20);
    strictly scoped to ``_TQBR`` because cross-universes fail (``SP2Y_wd -1.98%``, ``YFEQ_wd -0.66%``,
    ``OKX3 -0.09%``).

    Iter 80 (TQ_wd 61, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=69(o28), tr=+1.68%, oW=57.1%, oo=+1.19%, oP=1.79, all=+1.48%, aP=2.30, ex=+0.91%,
      H=(+1.21,+1.74), tCl=+2.88, sh=0.072, mos=32, T+=31/43, 4/4 yrs > +1.33% (23:+3.14, 24:+1.33,
      25:+1.63, 26:+1.34), RAW_FUT/NND/EXCL_LO20/EX_TOP3D/EX_TOP2T/NO_MAR_JUL/L2Y/CD357/HZ35710
      ALL [PA|AP] (HZ monotonic +1.31 -> +1.48 -> +2.07 -> +2.10%),
      PLATEAU_3D: PA=13/27 (48.1%), AP=21/27 (77.8%),
      7/7 controls crushed (INV_L -1.96% tCl=-3.74, BF_HI -0.51%, NO_BF -0.01%, LOW_VOL +0.09%,
      NO_HV +0.19%, OPP_SHOOT +0.28%, NO_PAT +0.05%),
      OV exact=0.565 / tol2=0.739 (max_det=0.290),
      UQ_DIR=30 [PA|AP] (+1.90%, oW=75.0%, oo=+1.69%, oP=2.81, aP=3.40, ex=+0.65%, tCl=+2.98, 4/4 yrs > +1.34%),
      UQ_TOL2=18 [AP] (+0.51%), 50/50 TQ_S dSR=+0.011 (0.536->0.547).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf_last = abs(last.close - last.open) / rng
    if lw < 0.50 or bf_last > 0.35:
        return None
    if last.close <= wb[-6].close:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 1.50 * avg_vol:
        return None
    bf = [abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0 for b in wb[-20:]]
    b5 = sum(bf[-5:]) / 5.0
    b20 = sum(bf) / 20.0
    if b20 <= 1e-8 or (b5 / b20) > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bf_comp80_hv15_hang_man_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие тел свечей (bf₅/bf₂₀ = {b5 / b20:.2f} ≤ 0.80) + повешенный после 5д роста (TQBR)",
            f"всплеск объёма ({last.volume / avg_vol:.2f}× ≥ 1.50× avg20, шорт)",
        ),
    )


def detect_swing_oi_doi7_p05_bf80_shoot_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a shooting-star blow-off under 7d OI inflow Z60 >= +0.50 & 5d/20d body compression on ``_SPBFUT``.

    First positive-dOI blow-off SHORT (4-tuple ClickHouse compatible; zero VoV, zero EMA, zero SMA(50),
    zero volume filter).

    Iter 80 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=44(o18), tr=+0.95%, oW=66.7%, oo=+1.73%, oP=2.93, all=+1.27%, aP=2.75,
      H=(+0.87,+1.67), tCl=+2.50, sh=0.159, mos=24, T+=11/16, 3/3 yrs > +0.93% (24:+0.97, 25:+0.93, 26:+1.73),
      SP_NND [PA|AP] (40/+1.23%, tCl=+2.26), CD 3/5/7 [PA|AP],
      HZ 5/7/10 [PA|AP] monotonic (+1.27 -> +1.34 -> +1.36%, tCl=+2.50..+2.77),
      LOSO_PA=6/6, PLATEAU_3D(WxLxTH)=31/36 PA (86.1%) / 36/36 AP (100.0%),
      7/7 controls crushed (INV_LONG -2.01% tCl=-4.69, NOT_DOI -0.36%, INV_DOI -0.84%,
      MOD_HI -0.36%, NO_MOD +0.11%, NO_PAT +0.02%, OPP_HAMMER -0.08%),
      OV_OI=0.182 (max_det=0.045), UQ_OI=36 [PA|AP] (+1.36%, oW=60.0%, oP=2.55, aP=2.92, tCl=+2.35, 3/3 yrs > +0.70%),
      50/50 OI_S SR 0.856->0.880 (+0.024), DD -94.0%->-92.8% (+1.2pp).
    - Live SP_FRONT 14/19 (7 contracts, 5 trades from AP): n=10(o4), oW=75.0%, +0.68%, PF=2.03, H=(+0.89,+0.47).
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars)
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng
    lw = (min(last.open, last.close) - last.low) / rng
    bf_last = abs(last.close - last.open) / rng
    if uw < 0.50 or bf_last > 0.35 or lw > 0.20:
        return None
    bf = [abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0 for b in wb[-20:]]
    b5 = sum(bf[-5:]) / 5.0
    b20 = sum(bf) / 20.0
    if b20 <= 1e-8 or (b5 / b20) > 0.80:
        return None
    doi_z = _causal_doi_pct_zscore(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
        lag=7,
    )
    if doi_z is None or doi_z < 0.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_doi7_p05_bf80_shoot_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Приток ОИ MOEX FUTOI за 7д (Z₆₀ = {doi_z:+.2f} ≥ +0.50, t−1, blow-off)",
            f"сжатие тел свечей (bf₅/bf₂₀ = {b5 / b20:.2f} ≤ 0.80) + падающая звезда (шорт)",
        ),
    )


def detect_swing_clvc80_hv15_hi5_fail_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume failed 5d-high breakout red bar under CLV variance coiling on ``_TQBR``.

    First member of the ``clv_comp`` family (``std(CLV, 5) / std(CLV, 20) <= 0.80``); zero EMA,
    zero SMA(50), zero VoV/TTM, zero body-ratio compression, zero lo5/lo20. Strictly scoped to
    ``_TQBR`` because cross-universes fail (``SP2Y_wd -2.05%``, ``YFEQ_wd -1.45%``, ``OKX3 -0.52%``).

    Iter 81 (TQ_wd 61, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=117(o47), tr=+0.81%, oW=59.6%, oo=+1.20%, oP=2.23, all=+0.97%, aP=1.83, ex=+0.56%,
      H=(+0.45,+1.47), tCl=+3.19, sh=0.051, mos=38, T+=33/50, 4/4 yrs > +0.21% (23:+0.21, 24:+0.96,
      25:+0.39, 26:+1.85), RAW_FUT/NND(+1.33%,ex=+0.73%)/NO_MJ/L2Y/EX_LO20/EX_T3D(+1.12%,ex=+0.67%)/
      EX_T2T/CD357/HZ35710 ALL [PA|AP], PLATEAU_3D=26/27 PA (96.3%) / 24/27 AP (88.9%),
      controls crushed (INV_L -1.39% tCl=-4.76, CC_HI -0.35% ex=-0.54%, LOW_VOL ex=-0.22%),
      OV exact=0.667 / tol2=0.761 (max_det=0.376), UQ_DIR=39 [P-] (+0.54%, oW=68.8%, oo=+1.28%,
      oP=2.44, ex=+0.63%, tCl=+1.62), UQ_TOL2=28 (+0.32%, ex=+0.45%).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    if last.close >= last.open:
        return None
    hi5 = max(b.high for b in wb[-6:-1])
    if not (last.high > hi5 and last.close < hi5):
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < 1.50 * avg_vol:
        return None
    clv_vals = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    sd20 = _pop_std(clv_vals)
    if sd20 <= 1e-8:
        return None
    clv_ratio = _pop_std(clv_vals[-5:]) / sd20
    if clv_ratio > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvc80_hv15_hi5_fail_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие разброса CLV (std₅/std₂₀ = {clv_ratio:.2f} ≤ 0.80) + ложный пробой 5д макс. ({hi5:.2f}, TQBR)",
            f"красное закрытие на объёме ({last.volume / avg_vol:.2f}× ≥ 1.50× avg20, шорт)",
        ),
    )


def detect_swing_clv2_w60_z125_r3p_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red reversal after a 3-day rally with extreme 2-day CLV Z60 >= +1.25 on crypto perps.

    First member of the multi-bar CLV exhaustion family (zero ``uwz``, zero ``c2h``, zero VoV/TTM,
    zero EMA, zero SMA(50)). Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT``
    (``_is_crypto_perp``, ``OKXEQ:0``) because non-crypto fails (``YFEQ_wd -1.29%``, ``TQBR_wd -0.09%``,
    ``SP2Y_wd +0.22%`` vs ``OKXEQ_wd +3.60%``), reinforcing Owner #3.

    Iter 81 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=37(o15), tr=+1.76%, oW=73.3%, oo=+1.91%, oP=2.87, all=+1.82%, aP=2.32,
      H=(+1.20,+2.41), tCl=+1.85, sh=0.351, mos=19, T+=4/5, 3/3 yrs > +0.78% (24:+0.78, 25:+2.04, 26:+2.19),
      NND/NO_MAR/EX_T2D/CD357/HZ35710 ALL [PA|AP], LOO=5/5 PA,
      PLAT(clv2)=21/48 PA (43.8%) / 25/48 AP (52.1%) [clv3=29/48 PA (60.4%), clv1=0/48],
      6/6 controls crushed (INV_L -2.62% T=0/5, Z_LT0 -0.01%, NO_CLV +0.11%, GRN_OPP +0.18%, R3_NEG -2.26%),
      OV dir=0.189 (max_det=0.081), UQ_DIR=30 [PA|AP] (+1.76%, oW=75.0%, oP=2.95, 3/3 yrs > +1.54%),
      UQ_NND=25 [PA|AP] (+1.04%, 3/3 yrs > +0.59%), 50/50 OKX3_S SR 0.917->1.066 (+0.150), DD +6.5pp.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 62:
        return None
    last = wb[-1]
    if last.close >= last.open:
        return None
    if wb[-4].close <= 0.0 or last.close <= wb[-4].close:
        return None
    clv_raw = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-62:]
    ]
    clv2 = [0.5 * (clv_raw[j] + clv_raw[j - 1]) for j in range(1, len(clv_raw))]
    hist = clv2[:-1]
    sd = _pop_std(hist)
    if sd <= 1e-12:
        return None
    z_val = (clv2[-1] - (sum(hist) / len(hist))) / sd
    if z_val < 1.25:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clv2_w60_z125_r3p_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Истощение 2д CLV (Z₆₀ = {z_val:+.2f} ≥ +1.25, крипто 24/7)",
            "красный разворот после 3д роста (шорт)",
        ),
    )


def detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red NR7 candle under 5d OI inflow Z60 >= +0.75 & 5d/20d body compression on ``_SPBFUT``.

    Second member of the ``+dOI x bf_comp80`` blow-off SHORT family (4-tuple ClickHouse compatible;
    zero VoV, zero EMA, zero SMA(50), zero volume filter).

    Iter 81 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=32(o13), tr=+0.44%, oW=92.3%, oo=+3.42%, oP=28.17, all=+1.65%, aW=75.0%, aP=3.64,
      H=(+0.33,+2.97), sh=0.125, mos=18, 3/3 yrs > +0.35% (24:+0.51, 25:+0.35, 26:+3.22),
      SP_NND [PA|AP] (28/+1.25%, oW=91.7%, 3/3 yrs > +0.35%), CD 3/5/7 [PA], HZ 3/5/7/10 [PA],
      LOSO=3/4 PA (-EQ/-FX/-MET [PA]), PLAT_3D=23/27 PA (85.2%) / 22/27 AP (81.5%),
      5/5 controls crushed (INV -1.8%, DOI- -0.4%, BF_HI -, NO_BF -, GRN +0.2%),
      OV_OI=0.438 (max_det=0.188 shoot_short), UQ_OI=18 [-A] (+1.60%, aW=83.3%, aP=4.44, 3/3 yrs > +0.63%),
      50/50 OI_S SR 1.839->1.885 (+0.046), DD -88.3%->-87.6% (+0.7pp).
    - Live SP_FRONT 14/19 (no synthetic SP2Y): n=5/15, WR=60.0%, +1.38%, PF=4.87, H=(+1.92,+1.02).
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    if last.close >= last.open:
        return None
    rng_last = last.high - last.low
    if rng_last > min(b.high - b.low for b in wb[-7:]):
        return None
    bf = [abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0 for b in wb[-20:]]
    b5 = sum(bf[-5:]) / 5.0
    b20 = sum(bf) / 20.0
    if b20 <= 1e-8 or (b5 / b20) > 0.80:
        return None
    doi_z = _causal_doi_pct_zscore(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
        lag=5,
    )
    if doi_z is None or doi_z < 0.75:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_doi5_w60_p075_bf80_nr7_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Приток ОИ MOEX FUTOI за 5д (Z₆₀ = {doi_z:+.2f} ≥ +0.75, t−1, blow-off)",
            f"сжатие тел свечей (bf₅/bf₂₀ = {b5 / b20:.2f} ≤ 0.80) + красная NR7 (шорт)",
        ),
    )


def detect_swing_cb20_85_80_hv10_r2p_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red bar after a 2d rally under dual CLV/body compression and vol >= 1.0x on crypto.

    Pure stdlib double-coiling setup (``std(CLV,5)/std(CLV,20) <= 0.85`` and
    ``mean(bf,5)/mean(bf,20) <= 0.80``, zero EMA/SMA(50)/VoV/TTM). Strictly scoped to 24/7 crypto
    perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``). Cross-universe evidence
    reinforces Owner #3: ``OKXEQ_wd +3.50%`` vs ``YFEQ_wd -1.25%``.

    Iter 82 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=46(o19), tr=+1.41%, oW=78.9%, oo=+2.83%, oP=4.26, all=+2.00%, aP=2.33,
      H=(+1.85,+2.15), tCl=+1.59, sh=0.239, mos=26, T+=5/5, 3/3 yrs > +0.37% (24:+0.37, 25:+2.31, 26:+2.82),
      NND/NO_MAR/EX_T2D(+1.92%,oP=3.13,3/3 yrs>+1.72%)/CD357/HZ5710 ALL [PA|AP], LOO=5/5 PA,
      PLAT_3D=20/27 PA (74.1%) / 19/27 AP (70.4%), 4/4 controls crushed (INV_L -1.97% T=0/5,
      NO_CC oo=-0.32%, NO_BF tr=-0.30%, LOW_V -0.15%), OV dir=0.478 (max_det=0.109),
      UQ_DIR=24 [PA|AP] (+1.16%, oW=70.0%, oo=+2.31%, oP=3.77, T+=4/5, 3/3 yrs > +0.30%),
      UQ_NND=21 [PA|AP] (+1.13%), 50/50 OKX3_S SR 0.147->0.161 (+0.014), DD -217.7%->-213.1% (+4.6pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    if last.close >= last.open:
        return None
    if wb[-4].close <= 0.0 or wb[-2].close <= wb[-4].close:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    win20 = wb[-20:]
    clv_vals = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in win20
    ]
    sd20 = _pop_std(clv_vals)
    if sd20 <= 1e-8:
        return None
    clv_ratio = _pop_std(clv_vals[-5:]) / sd20
    if clv_ratio > 0.85:
        return None
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in win20
    ]
    bf20 = sum(bf_vals) / 20.0
    if bf20 <= 1e-8:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf20
    if bf_ratio > 0.80:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cb20_85_80_hv10_r2p_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Двойное сжатие CLV ({clv_ratio:.2f} ≤ 0.85) и тел ({bf_ratio:.2f} ≤ 0.80, крипто 24/7)",
            f"красная свеча после 2д роста на объёме ({last.volume / avg_vol:.2f}× ≥ 1.00× avg20, шорт)",
        ),
    )


def detect_swing_clvc15_75_dry80_nr7_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry-volume red NR7 bar under tight CLV variance coiling (5/15 <= 0.75) on crypto.

    Pure single-factor CLV compression setup (zero ``bf_comp``, zero EMA/SMA(50)/VoV/TTM) with
    zero mutual overlap (``0/56``) vs ``swing_cb20_85_80_hv10_r2p_red_crypto_short``. Strictly
    scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 82 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=56(o23), tr=+1.65%, oW=60.9%, oo=+0.68%, oP=1.59, all=+1.25%, aP=2.02,
      H=(+0.95,+1.56), tCl=+1.68, sh=0.268, mos=28, T+=4/5, 3/3 yrs > +0.67% (24:+1.54, 25:+1.60, 26:+0.67),
      NO_MAR/EX_T2D(+1.54%,oP=2.59)/CD357 ALL [PA|AP], LOO=5/5 PA,
      PLAT_3D=23/27 PA (85.2%) / 26/27 AP (96.3%), 5/5 controls crushed (INV_L -2.77%,
      CC_HI -0.21%, NO_CC +0.07%, HV_VOL +0.53%, GRN_OPP +0.14%),
      OV dir=0.214 (max_det=0.089), UQ_DIR=44 [PA|AP] (+1.14%, oP=1.71, aP=1.97, T+=4/5, 3/3 yrs>+0.81%),
      UQ_NND=40 [-A] (+0.86%, 3/3 yrs>+0.35%), 50/50 OKX3_S SR 0.147->0.172 (+0.024), DD +8.2pp.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    if last.close >= last.open:
        return None
    rng_last = last.high - last.low
    if rng_last > min(b.high - b.low for b in wb[-7:]):
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume > 0.80 * avg_vol:
        return None
    clv_vals = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-15:]
    ]
    sd15 = _pop_std(clv_vals)
    if sd15 <= 1e-8:
        return None
    clv_ratio = _pop_std(clv_vals[-5:]) / sd15
    if clv_ratio > 0.75:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvc15_75_dry80_nr7_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие разброса CLV (std₅/std₁₅ = {clv_ratio:.2f} ≤ 0.75, крипто 24/7)",
            f"сухая красная NR7 (объём {last.volume / avg_vol:.2f}× ≤ 0.80× avg20, шорт)",
        ),
    )


def detect_swing_oi_doi5_w45_p075_clvc80_maru_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Go long on a green marubozu under 5d OI inflow Z45 >= +0.75 and CLV compression <= 0.80.

    First ``+dOI x clv_comp80`` LONG accumulation setup on ``_SPBFUT`` (4-tuple ClickHouse
    compatible; zero VoV, zero EMA, zero SMA(50)).

    Iter 82 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=59(o24), tr=+0.07%, oW=70.8%, oo=+1.81%, oP=4.10, all=+0.78%, aW=61.0%, aP=1.82,
      H=(+0.41,+1.13), tCl=+1.91, sh=0.153, mos=26, T+=11/15, 3/3 yrs > +0.35% (24:+0.96, 25:+0.35, 26:+1.32),
      SP2Y_NND [PA|AP] (52/+0.86%, oW=71.4%, oP=4.69), LOSO=3/4 PA (-FX/-MET/-ENG [PA]),
      PLAT_3D=15/27 PA (55.6%) / 17/27 AP (63.0%), 5/5 controls crushed (INV_S -1.12% T=2/15,
      DOI_NEG -0.44%, NO_DOI +0.10%, CC_HI -0.58%, OPP_RED -0.60%),
      OV_OI=0.136 (max_det=0.102), UQ_OI=51 [PA|AP] (+0.68%, oW=66.7%, oP=3.23, aP=1.74, 3/3 yrs>+0.22%),
      50/50 OI_L SR 1.415->1.640 (+0.225). CROSS_NO_OI: TQBR -0.53%, OKX3 -0.14%, YFEQ -0.03%.
    - Live SP_FRONT 14/19 (no synthetic SP2Y): n=12/15, WR=75.0%, +0.88%, PF=2.23, H=(+1.50,+0.26).
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng_last = last.high - last.low
    if last.close <= last.open or rng_last <= 0.0:
        return None
    body_frac = (last.close - last.open) / rng_last
    if body_frac < 0.70:
        return None
    clv_vals = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    sd20 = _pop_std(clv_vals)
    if sd20 <= 1e-8:
        return None
    clv_ratio = _pop_std(clv_vals[-5:]) / sd20
    if clv_ratio > 0.80:
        return None
    doi_z = _causal_doi_pct_zscore(
        positioning_history,
        last.ts.date().isoformat(),
        window=45,
        lag=5,
    )
    if doi_z is None or doi_z < 0.75:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_doi5_w45_p075_clvc80_maru_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Приток ОИ MOEX FUTOI за 5д (Z₄₅ = {doi_z:+.2f} ≥ +0.75, t−1, накопление)",
            f"сжатие разброса CLV ({clv_ratio:.2f} ≤ 0.80) + зелёный марубозу (тело {body_frac:.2f} ≥ 0.70, лонг)",
        ),
    )


def detect_swing_ch160_bfc20_85_mstar_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a morning star with VSA churn >= 1.60 and body-fraction compression <= 0.85.

    Ultra-orthogonal rare TQBR LONG setup (``0/22`` exact overlap vs all 130 shipped detectors;
    zero EMA/SMA(50)/VoV/TTM). Weekday-only geometry on ``_TQBR``.

    Iter 83 (TQBR 61 weekday bars, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=22(o9), tr=+1.14%, oW=100.0%, oo=+4.17%, oP=99.00, all=+2.38%, aW=81.8%, aP=4.78,
      ex=+0.57%, H=(+1.73,+3.03), tCl=+2.42, sh=0.091, mos=16, T+=15/18,
      4/4 yrs > +0.62% (23:+2.00, 24:+1.64, 25:+0.62, 26:+5.92),
      RAW_FUT [PA|AP] (+2.20%, oW=88.9%, ex=+0.39%, 4/4 yrs>+0.30%),
      NND/NO_MJ/EX_T3D/EX_T2T all [-A] > +1.83%, CD 3/5/7 [PA], HZ 3/5/7 [PA],
      PLAT_2D(ch x bf)=4/9 PA / 5/9 AP, 6/6 controls crushed (INV -2.83% oW=0%, M1_HI -0.71%,
      NO_M1 -0.44%, M2_HI -1.02%, NO_M2 -0.47%, OPP_T -2.75%),
      OV exact=0.000 / tol2=0.136, UQ_TOL2=19 [-A] (+2.45%, oW=100%, ex=+0.68%, 4/4 yrs>+0.62%),
      50/50 TQ_L SR -0.194->-0.078 (+0.116), DD -98.1%->-88.5% (+9.6pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    b2, b1, last = wb[-3], wb[-2], wb[-1]
    r2 = b2.high - b2.low
    r1 = b1.high - b1.low
    r0 = last.high - last.low
    if r2 <= 0.0 or r1 <= 0.0 or r0 <= 0.0:
        return None
    # Morning star: strong red b2, small body b1, green reclaim past midpoint of b2
    if b2.close >= b2.open or abs(b2.close - b2.open) / r2 < 0.45:
        return None
    if abs(b1.close - b1.open) / r1 > 0.35:
        return None
    if last.close <= last.open or last.close <= 0.5 * (b2.open + b2.close):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    prev_rngs = [b.high - b.low for b in wb[-21:-1] if b.high > b.low]
    if not prev_vols or not prev_rngs:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    avg_rng = sum(prev_rngs) / len(prev_rngs)
    if avg_vol <= 0.0 or avg_rng <= 1e-9 or last.volume <= 0.0:
        return None
    churn = (last.volume / avg_vol) / (r0 / avg_rng)
    if churn < 1.60:
        return None
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    bf20 = sum(bf_vals) / 20.0
    if bf20 <= 1e-9:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf20
    if bf_ratio > 0.85:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ch160_bfc20_85_mstar_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"VSA-поглощение (churn = {churn:.2f} ≥ 1.60) + сжатие тел свечей ({bf_ratio:.2f} ≤ 0.85)",
            "утренняя звезда на дневных буднях (TQBR, ортогональный лонг)",
        ),
    )


def detect_swing_cb15_75_90_hv10_red_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a green reversal after a red bar under dual 15d CLV/body compression on crypto.

    Pure stdlib crypto-only LONG setup (``std(CLV,5)/std(CLV,15) <= 0.75`` and
    ``mean(bf,5)/mean(bf,15) <= 0.90``, vol >= 1.0x avg20; zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).
    Reinforces Owner #3: ``OKXEQ_wd -3.70%`` vs ``YFEQ_wd +0.54%``.

    Iter 83 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=33(o14), tr=+2.13%, oW=71.4%, oo=+1.95%, oP=3.13, all=+2.05%, aW=69.7%, aP=2.66,
      H=(+2.10,+2.01), tCl=+2.15, sh=0.303, mos=20, T+=5/5,
      3/3 yrs > +1.46% (24:+3.49, 25:+1.76, 26:+1.46),
      NND/NO_MAR/EX_T2D/CD357/HZ35710 ALL [PA|AP] (HZ monotonic +1.95->+2.05->+2.50->+2.63%),
      LOO=4/5 PA, PLAT_3D=11/27 PA / 18/27 AP,
      7/7 controls crushed (INV -2.73%, M1_HI -1.00%, NO_M1 -0.17%, M2_HI -0.44%, NO_M2 +0.69%,
      low_v -0.12%, OPP_T oo=-2.09%), OV_DIR=0.152 (max_det=0.061),
      UQ_DIR=28 [PA|AP] (+1.48%, oW=58.3%, oo=+0.52%, oP=1.37, aP=2.02, 3/3 yrs>+0.42%),
      50/50 OKX3_L SR 0.919->0.922 (+0.003), DD -73.5%->-71.7% (+1.8pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 25:
        return None
    prev, last = wb[-2], wb[-1]
    if prev.close >= prev.open or last.close <= last.open or last.close <= prev.close:
        return None
    avg_vol = _avg_prior_volume(wb, window=20)
    if avg_vol <= 0.0 or last.volume < avg_vol:
        return None
    win15 = wb[-15:]
    clv_vals = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in win15
    ]
    sd15 = _pop_std(clv_vals)
    if sd15 <= 1e-9:
        return None
    clv_ratio = _pop_std(clv_vals[-5:]) / sd15
    if clv_ratio > 0.75:
        return None
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in win15
    ]
    bf15 = sum(bf_vals) / 15.0
    if bf15 <= 1e-9:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf15
    if bf_ratio > 0.90:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cb15_75_90_hv10_red_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Двойное сжатие 15д CLV ({clv_ratio:.2f} ≤ 0.75) и тел ({bf_ratio:.2f} ≤ 0.90, крипто 24/7)",
            f"зелёный разворот после красной свечи на объёме ({last.volume / avg_vol:.2f}× ≥ 1.00× avg20, лонг)",
        ),
    )


def detect_swing_cr20_90_70_piercing_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a piercing line under dual 20d CLV/range compression on TQBR.

    Occam simplification of Iter 83 watchlist ``cr20_90_75_vr150__piercing_L`` (drops the
    volume cap). Zero EMA/SMA(50)/VoV/TTM; weekday-only geometry on ``_TQBR``.

    Iter 84 (TQBR 61 weekday bars, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=27(o11), tr=+0.73%, oW=72.7%, oo=+3.30%, oP=5.74, all=+1.77%, aP=3.18,
      ex=+0.94%, H=(+0.39,+3.06), tCl=+2.37, sh=0.111, T+=12/19,
      4/4 yrs > +0.22% (23:+0.53, 24:+0.40, 25:+0.22, 26:+4.62),
      RAW_FUT [PA|AP] (+2.02%, oP=9.68, ex=+1.19%), NO_MJ [P-] (+0.89%, oo=+1.63%, ex=+0.93%),
      EX_T3D [PA|AP] (+1.15%, oP=4.08), EX_T2T [PA|AP] (+1.24%, oP=3.48), CD 3/7 [PA],
      PLAT_3D(w x c x r)=17/27 PA / 19/27 AP,
      6/6 controls crushed (INV -1.87%, CC_HI -2.04%, NO_CC -0.09%, RC_HI -0.46%,
      NO_RC -0.15%, OPP_DC -0.87%),
      OV exact=0.000 (0/27) / tol2=0.074 (2/27), UQ_DIR=27 [PA|AP] (+1.77%, ex=+0.94%),
      50/50 TQ_L SR -0.078->+0.100 (+0.178), DD -88.5%->-40.5% (+48.0pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    prev, last = wb[-2], wb[-1]
    if prev.close >= prev.open or last.close <= last.open:
        return None
    if not (
        last.open < prev.close
        and last.close > 0.5 * (prev.open + prev.close)
        and last.close < prev.open
    ):
        return None
    win20 = wb[-20:]
    clv_vals = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)
        if b.high > b.low
        else 0.0
        for b in win20
    ]
    sd20 = _pop_std(clv_vals)
    if sd20 <= 1e-9:
        return None
    clv_ratio = _pop_std(clv_vals[-5:]) / sd20
    if clv_ratio > 0.90:
        return None
    rng_vals = [b.high - b.low for b in win20]
    mr20 = sum(rng_vals) / 20.0
    if mr20 <= 1e-9:
        return None
    rng_ratio = (sum(rng_vals[-5:]) / 5.0) / mr20
    if rng_ratio > 0.70:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cr20_90_70_piercing_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Двойное сжатие 20д CLV ({clv_ratio:.2f} ≤ 0.90) и диапазона ({rng_ratio:.2f} ≤ 0.70)",
            "просвет в облаках (piercing line) на дневных буднях (TQBR, ортогональный лонг)",
        ),
    )


def detect_swing_ch175_rngc20_85_hang_man_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go short on a hanging man after a 5d rise with VSA churn >= 1.75 and range compression <= 0.85.

    Pure stdlib TQBR SHORT setup from the ``churn x rng_comp20`` family
    (zero EMA/SMA(50)/VoV/TTM). Weekday-only geometry on ``_TQBR``.

    Iter 84 (TQBR 61 weekday bars, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=47(o19), tr=+0.89%, oW=68.4%, oo=+2.01%, oP=3.16, all=+1.34%, aP=2.20,
      ex=+0.49%, H=(+1.16,+1.52), tCl=+2.79, sh=0.085, T+=23/33,
      4/4 yrs > +0.38% (23:+1.03, 24:+1.85, 25:+0.38, 26:+2.50),
      8/8 stress tests [PA] (RAW_FUT/NND/NO_MJ/L2Y/EX_T3D/EX_T2T/CD3/CD7),
      PLAT_2D(ch x rc)=9/9 PA / 9/9 AP,
      5/5 controls crushed (INV -1.42% tCl=-3.11, CH_LO +0.07%, NO_CH +0.11%, RC_HI -0.16%, NO_RC +0.20%),
      OV exact=0.383 (max_det=0.149), UQ_DIR=29 [PA|AP] (+0.54%, oW=58.3%, oo=+0.96%, oP=1.67, ex=+0.14%),
      50/50 TQ_S SR 0.999->1.105 (+0.106), DD -87.1%->-46.5% (+40.6pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    r0 = last.high - last.low
    if r0 <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / r0
    bf = abs(last.close - last.open) / r0
    if lw < 0.50 or bf > 0.35 or last.close <= wb[-7].close:
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    prev_rngs = [b.high - b.low for b in wb[-21:-1] if b.high > b.low]
    if not prev_vols or not prev_rngs:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    avg_rng = sum(prev_rngs) / len(prev_rngs)
    if avg_vol <= 0.0 or avg_rng <= 1e-9 or last.volume <= 0.0:
        return None
    churn = (last.volume / avg_vol) / (r0 / avg_rng)
    if churn < 1.75:
        return None
    rng_vals = [b.high - b.low for b in wb[-20:]]
    mr20 = sum(rng_vals) / 20.0
    if mr20 <= 1e-9:
        return None
    rng_ratio = (sum(rng_vals[-5:]) / 5.0) / mr20
    if rng_ratio > 0.85:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ch175_rngc20_85_hang_man_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"VSA-поглощение (churn = {churn:.2f} ≥ 1.75) + сжатие диапазона ({rng_ratio:.2f} ≤ 0.85)",
            "повешенный после 5д роста на дневных буднях (TQBR, шорт)",
        ),
    )


def detect_swing_br20_90_90_dry80_bear_eng_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go short on a dry-volume bearish engulfing under dual 20d body/range compression on crypto.

    Pure stdlib crypto-only SHORT setup (``mean(bf,5)/mean(bf,20) <= 0.90``,
    ``mean(rng,5)/mean(rng,20) <= 0.90``, vol <= 0.80x avg20; zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 84 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=31(o13), tr=+2.16%, oW=69.2%, oo=+2.16%, oP=4.04, all=+2.16%, aP=2.89,
      H=(+2.20,+2.12), tCl=+2.16, sh=0.258, T+=4/5,
      3/3 yrs > +0.22% (24:+0.54, 25:+4.57, 26:+0.22),
      NND/NO_MAR/EX_T2D/CD3/CD7/HZ35710 ALL [PA] (HZ monotonic +1.54->+2.16->+2.64->+2.68%),
      LOO=5/5 PA, PLAT_3D=22/27 PA / 21/27 AP,
      5/5 controls crushed (INV -2.92% tCl=-3.20, BF_HI +0.15%, RC_HI n=9 oo=-1.74%,
      HV_VOL -0.21%, OPP_T -0.39%),
      OV exact=0.355 (max_det=0.097), UQ_DIR=20 [PA|AP] (+2.49%, oW=75.0%, oo=+2.66%, oP=3.86),
      UQ_NND=20 [PA|AP] (+2.49%),
      50/50 OKX3_S SR 0.452->0.551 (+0.099), DD -165.5%->-81.2% (+84.3pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 25:
        return None
    prev, last = wb[-2], wb[-1]
    r0 = last.high - last.low
    if r0 <= 0.0:
        return None
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open >= prev.close
        and last.close <= prev.open
        and abs(last.close - last.open) / r0 >= 0.40
    ):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    win20 = wb[-20:]
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in win20
    ]
    bf20 = sum(bf_vals) / 20.0
    if bf20 <= 1e-9:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf20
    if bf_ratio > 0.90:
        return None
    rng_vals = [b.high - b.low for b in win20]
    mr20 = sum(rng_vals) / 20.0
    if mr20 <= 1e-9:
        return None
    rng_ratio = (sum(rng_vals[-5:]) / 5.0) / mr20
    if rng_ratio > 0.90:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_br20_90_90_dry80_bear_eng_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Двойное сжатие 20д тел ({bf_ratio:.2f} ≤ 0.90) и диапазона ({rng_ratio:.2f} ≤ 0.90, крипто 24/7)",
            f"сухое медвежье поглощение ({last.volume / avg_vol:.2f}× ≤ 0.80× avg20, шорт)",
        ),
    )


def detect_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a doji after a 3d rally under 7d OI outflow Z60 <= -1.00 and dual CLV/body coiling.

    First ``-dOI x cb20`` SHORT exhaustion setup on ``_SPBFUT`` (4-tuple ClickHouse compatible;
    zero VoV, zero EMA, zero SMA(50)).

    Iter 83 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=41(o17), tr=+0.39%, oW=82.4%, oo=+2.19%, oP=14.29, all=+1.14%, aW=61.0%, aP=2.53,
      H=(+0.15,+2.07), tCl=+2.46, sh=0.146, mos=19, T+=8/13,
      3/3 yrs > +0.78% (24:+0.85, 25:+0.78, 26:+1.91),
      EX_T2T [PA|AP] (30/+1.37%, oP=11.31), NO_MAR [PA|AP] (36/+1.31%, oP=15.80),
      CD 3/5/7 [PA], HZ 5/7/10 [PA], LOSO=2/4 PA (-FX/-MET), PLAT_3D=16/27 PA / 9/27 AP,
      5/5 controls crushed (INV -1.52%, DOI- -0.48%, NO_DOI +0.20%, CC_HI -0.56%, BF_HI -0.83%),
      OV_OI=0.537 (max_det=0.268), UQ_OI=19 [--] (+1.06%, aP=2.29, oW=87.5%, 3/3 yrs>+0.43%),
      50/50 OI_S SR 0.943->1.011 (+0.068), DD -80.0%->-64.1% (+15.9pp).
      CROSS_NO_OI: TQBR -0.08%, OKX3 -0.55%, YFEQ -0.20%.
    - Live SP_FRONT 14/19 (no synthetic SP2Y): n=8/15, oW=100.0%, oo=+2.36%, all=+0.21%, PF=1.21 (SHADOW).
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng_last = last.high - last.low
    if rng_last <= 0.0:
        return None
    body_frac = abs(last.close - last.open) / rng_last
    if body_frac > 0.30 or last.close <= wb[-5].close:
        return None
    win20 = wb[-20:]
    clv_vals = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in win20
    ]
    sd20 = _pop_std(clv_vals)
    if sd20 <= 1e-9:
        return None
    clv_ratio = _pop_std(clv_vals[-5:]) / sd20
    if clv_ratio > 0.85:
        return None
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in win20
    ]
    bf20 = sum(bf_vals) / 20.0
    if bf20 <= 1e-9:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf20
    if bf_ratio > 0.85:
        return None
    doi_z = _causal_doi_pct_zscore(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
        lag=7,
    )
    if doi_z is None or doi_z > -1.00:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_doi7_m100_cb20_85_85_doji_r3p_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Отток ОИ MOEX FUTOI за 7д (Z₆₀ = {doi_z:+.2f} ≤ −1.00, t−1, истощение)",
            f"двойное сжатие CLV ({clv_ratio:.2f} ≤ 0.85) и тел ({bf_ratio:.2f} ≤ 0.85) + доджи после 3д роста (шорт)",
        ),
    )


def detect_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a failed 3d-low breakdown green bar under dual 20d CLV/body compression on crypto.

    Pure stdlib crypto-only LONG setup (``std(CLV,5)/std(CLV,20) <= 0.85``,
    ``mean(bf,5)/mean(bf,20) <= 0.90``, ``vol <= 1.80x avg20``; zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 85 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=30(o12), tr=+1.35%, oW=75.0%, oo=+1.38%, oP=2.74, all=+1.36%, aW=63.3%, aP=2.05,
      H=(+1.92,+0.80), tCl=+1.33, sh=0.280, T+=4/5,
      3/3 yrs > +0.33% (24:+2.83, 25:+0.33, 26:+0.98),
      EX_T2D/NND/NO_MAR/CD3/CD7/HZ3/HZ7/HZ10 ALL [PA], LOO=4/5 PA,
      PLAT_3D=10/27 PA / 12/27 AP,
      5/5 controls crushed (INV_S -2.08%, CC_HI -1.52%, BF_HI -0.50%, HV_VOL -5.73%, NO_VR [PA] +1.13%),
      OV_EX=0.100 (3/30, max_det=0.033), OV_T2=0.367,
      UQ_DIR=27 [PA] (+1.71%, oW=72.7%, oo=+1.50%, oP=2.74), UQ_TOL2=19 [-A] (+1.93%, T+=5/5),
      50/50 OKX3_L SR 0.922->0.998 (+0.076), DD -71.7%->-69.3% (+2.4pp).
      CROSS: OKXEQ -0.38%, YFEQ -0.77%, TQBR -0.81%, SP2Y -0.46%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    if last.high - last.low <= 0.0:
        return None
    lo3 = min(b.low for b in wb[-4:-1])
    if not (last.low < lo3 and last.close > lo3 and last.close > last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 1.80:
        return None
    win20 = wb[-20:]
    clv_vals = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in win20
    ]
    sd20 = _pop_std(clv_vals)
    if sd20 <= 1e-9:
        return None
    clv_ratio = _pop_std(clv_vals[-5:]) / sd20
    if clv_ratio > 0.85:
        return None
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in win20
    ]
    bf20 = sum(bf_vals) / 20.0
    if bf20 <= 1e-9:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf20
    if bf_ratio > 0.90:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Двойное сжатие 20д CLV ({clv_ratio:.2f} ≤ 0.85) и тел ({bf_ratio:.2f} ≤ 0.90, крипто 24/7)",
            f"ложный пробой 3д мин. {lo3:g} зелёной свечой ({last.volume / avg_vol:.2f}× ≤ 1.80× avg20, лонг)",
        ),
    )


def detect_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a doji after a 3d rise under retail-vs-jur level Z60 spread >= +1.50 and body/range coiling.

    Non-dOI 4-tuple ClickHouse-compatible ``_SPBFUT`` SHORT setup (zero dOI, zero VoV, zero EMA/SMA(50)).

    Iter 85 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=60(o24), tr=+0.61%, oW=70.8%, oo=+1.48%, oP=2.65, all=+0.96%, aW=68.3%, aP=2.01,
      H=(+0.51,+1.41), tCl=+1.95, sh=0.153, T+=9/12,
      3/3 yrs > +0.35% (24:+0.35, 25:+0.70, 26:+1.51),
      SP_NND/NO_MAR/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL [PA] (HZ monotonic +0.59->+0.96->+1.00->+1.32%),
      LOSO_PA=4/4 (-ENG/-FX/-MET/-EQ ALL [PA]), PLAT_3D=18/27 PA (66.7%) / 26/27 AP (96.3%),
      5/5 controls crushed (INV_L -1.58% tCl=-3.67, LS_NEG -0.32%, NO_LS +0.18%, BF_HI -0.21%, RC_HI -0.09%),
      OV_OI=0.550 (max_det=0.233), UQ_OI=27 [PA] (+0.34%, oW=54.5%, oo=+0.67%, oP=1.71, aW=59.3%, aP=1.29),
      50/50 OI_S SR 1.011->1.014 (+0.003), DD -64.1%->-68.6% (-4.5pp).
      CROSS_NO_OI: TQBR +0.16%, OKX3 -0.42%, YFEQ -0.31%.
    - Live SP_FRONT 14/19 (no synthetic SP2Y): n=9/15, aW=88.9% (8/9), all=+2.85%, aP=30.94, tCl=+4.61, T+=6/7.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng_last = last.high - last.low
    if rng_last <= 0.0:
        return None
    if abs(last.close - last.open) / rng_last > 0.35 or wb[-2].close <= wb[-5].close:
        return None
    win20 = wb[-20:]
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in win20
    ]
    bf20 = sum(bf_vals) / 20.0
    if bf20 <= 1e-9:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf20
    if bf_ratio > 0.85:
        return None
    rng_vals = [b.high - b.low for b in win20]
    mr20 = sum(rng_vals) / 20.0
    if mr20 <= 1e-9:
        return None
    rng_ratio = (sum(rng_vals[-5:]) / 5.0) / mr20
    if rng_ratio > 0.85:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None:
        return None
    spread = lv[0] - lv[1]
    if spread < 1.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_lspread60_p150_br20_85_85_doji_r3p_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Перегрев толпы MOEX FUTOI (Z₆₀ retail−jur = {spread:+.2f} ≥ +1.50, t−1)",
            f"двойное сжатие тел ({bf_ratio:.2f} ≤ 0.85) и диапазона ({rng_ratio:.2f} ≤ 0.85) + доджи после 3д роста (шорт)",
        ),
    )


def detect_swing_gapc20_80_bf90_hv10_hang_man_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a hanging man after a 5d rise under 20d gap/body compression and >=1.00x volume on TQBR.

    Pure stdlib ``_TQBR`` SHORT setup (zero EMA/SMA(50)/VoV/TTM; weekday geometry only).

    Iter 86 (TQBR 61 weekday bars, fee=12 bps, carry=5.5 bps/d, hold=5):
    - WD [PA|AP] n=96(o39), tr=+1.31%, oW=59.0%, oo=+0.87%, oP=1.59, all=+1.13%, ex=+1.03%, aP=2.00,
      H=(+1.39,+0.88), tCl=+2.57, sh=0.052, T+=32/47, 4/4 yrs > +0.30% (23:+1.36, 24:+1.50, 25:+0.30, 26:+1.70),
      RAW_FUT/NND/NO_MJ/L2Y/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL [PA|AP], EX_T3D [-A] (+0.81%, ex=+0.83%),
      PLAT_3D=26/27 PA (96.3%) / 27/27 AP (100.0%),
      4/4 controls crushed (INV_L -1.52% tCl=-3.52, GP_HI -0.15% ex=-0.53%, BF_HI +0.06% ex=-0.45%, LOW_V -0.18%),
      OV_EX=0.490 (max_det=0.219), UQ_DIR=49 [PA|AP] (+1.32%, oW=70.0%, oo=+0.57%, oP=1.37, aP=2.34, ex=+0.89%),
      50/50 TQ_S SR 0.850->0.968 (+0.118), DD -82.2%->-43.8% (+38.3pp).
      CROSS: SP2Y -1.49%, OKX3 +1.34%, YFEQ -0.82%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and last.close > wb[-6].close):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    gaps = [
        abs(wb[k].open - wb[k - 1].close) / wb[k - 1].close
        for k in range(len(wb) - 20, len(wb))
        if wb[k - 1].close > 0.0
    ]
    if len(gaps) < 20:
        return None
    gap20 = sum(gaps) / 20.0
    if gap20 <= 1e-9:
        return None
    gap_ratio = (sum(gaps[-5:]) / 5.0) / gap20
    if gap_ratio > 0.80:
        return None
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    bf20 = sum(bf_vals) / 20.0
    if bf20 <= 1e-9:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf20
    if bf_ratio > 0.90:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_gapc20_80_bf90_hv10_hang_man_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие утренних гэпов (5/20 = {gap_ratio:.2f} ≤ 0.80) и тел свечей ({bf_ratio:.2f} ≤ 0.90)",
            f"повешенный после 5д роста на объёме ({last.volume / avg_vol:.2f}× ≥ 1.00× avg20, TQBR, шорт)",
        ),
    )


def detect_swing_kul20_m02_hv10_ib_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red inside bar under platykurtic 20d return tails (excess kurt <= -0.20) on crypto.

    Pure stdlib crypto-only SHORT setup (zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 86 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=29(o12), tr=+2.41%, oW=66.7%, oo=+3.49%, oP=3.36, all=+2.86%, aW=69.0%, aP=2.96,
      H=(+3.31,+2.44), tCl=+2.31, sh=0.241, T+=4/5, 3/3 yrs > +0.84% (24:+4.31, 25:+0.84, 26:+3.65),
      NND/NO_MAR/EX_T2D/CD3/CD7/HZ3/HZ7/HZ10 ALL 8/8 [PA|AP], LOO=4/5 PA,
      PLAT_3D=17/27 PA (63.0%) / 19/27 AP (70.4%),
      6/6 controls crushed (INV_L -2.97%, KU_HI -1.53%, NO_KU -0.00%, LOW_V +0.11%, NO_VR [PA] +0.92%, IB_GRN -0.10%),
      OV_EX=0.207 (6/29, max_det=0.138), UQ_DIR=23 [-A] (+2.34%, aW=65.2%, aP=2.39, 3/3 yrs > +0.84%),
      50/50 OKX3_S SR 0.804->0.896 (+0.092), DD -132.5%->-59.5% (+73.1pp).
      CROSS: OKXEQ -1.88%, YFEQ -1.09%, SP2Y -0.78%, TQBR +0.45%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    if not (last.close < last.open and last.high <= prev.high and last.low >= prev.low):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    rets = [
        (wb[k].close / wb[k - 1].close - 1.0) * 100.0
        for k in range(len(wb) - 20, len(wb))
        if wb[k - 1].close > 0.0
    ]
    if len(rets) < 20:
        return None
    mu = sum(rets) / 20.0
    sd = _pop_std(rets)
    if sd <= 1e-9:
        return None
    ex_kurt = (sum((x - mu) ** 4 for x in rets) / 20.0) / (sd ** 4) - 3.0
    if ex_kurt > -0.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_kul20_m02_hv10_ib_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Платикуртические хвосты 20д доходностей (эксцесс = {ex_kurt:+.2f} ≤ −0.20, крипто 24/7)",
            f"красный внутренний бар на объёме ({last.volume / avg_vol:.2f}× ≥ 1.00× avg20, шорт)",
        ),
    )


def detect_swing_oi_jn60_p100_svip20_bull_eng_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Go long on bullish engulfing with signed 5d volume imbalance >= +0.20 and jur_net Z60 >= +1.00.

    Non-dOI 4-tuple ClickHouse-compatible ``_SPBFUT`` LONG setup (zero dOI, zero VoV, zero EMA/SMA(50)).

    Iter 86 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=42(o17), tr=+0.79%, oW=70.6%, oo=+0.88%, oP=1.98, all=+0.83%, aW=69.0%, aP=2.00,
      H=(+0.66,+1.00), tCl=+2.48, sh=0.143, T+=10/14, 3/3 yrs > +0.53% (24:+0.53, 25:+1.63, 26:+0.71),
      SP_NND/NO_MAR/EX_T2T/CD3/CD7/HZ7/HZ10 ALL 7/8 [PA|AP] (HZ3 [-A] +0.55%), LOSO=3/4 PA (-MET),
      PLAT_3D=14/27 PA (51.9%) / 19/27 AP (70.4%),
      5/5 controls crushed (INV_S -1.64% tCl=-4.40, JN_NEG -0.61%, NO_JN -0.31%, SVI_NEG -0.30%, NO_SVI +0.10%),
      OV_OI=0.238 (max_det=0.095), UQ_OI=32 [-A] (+0.53%, oW=61.5%, oo=+0.35%, oP=1.29, aW=62.5%, aP=1.49),
      50/50 OI_L SR 1.445->1.616 (+0.170), DD -32.3%->-14.0% (+18.3pp).
      CROSS_NO_OI: TQBR -0.20%, OKX3 -0.35%, YFEQ -0.60%.
    - Live SP_FRONT 14/19 (no synthetic SP2Y): [PA|AP] n=11/15, oW=80.0%, oo=+1.60%, oP=5.56, all=+0.91%, aP=2.73.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    if not (
        last.close > last.open
        and prev.close < prev.open
        and last.open <= prev.close
        and last.close >= prev.open
    ):
        return None
    sv_num = 0.0
    sv_den = 0.0
    for j in range(len(wb) - 5, len(wb)):
        c_now = wb[j].close
        c_prv = wb[j - 1].close
        sgn = 1.0 if c_now > c_prv else (-1.0 if c_now < c_prv else 0.0)
        sv_num += sgn * wb[j].volume
        sv_den += wb[j].volume
    if sv_den <= 0.0:
        return None
    svi5 = sv_num / sv_den
    if svi5 < 0.20:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None or lv[1] < 1.00:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jn60_p100_svip20_bull_eng_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Накопление юрлиц MOEX FUTOI (Z₆₀ jur_net = {lv[1]:+.2f} ≥ +1.00, t−1)",
            f"перекос объёма вверх за 5д ({svi5:+.2f} ≥ +0.20) + бычье поглощение (SPBFUT, лонг)",
        ),
    )


def detect_swing_svi10_p35_dry85_piercing_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a dry-volume piercing line after 10d positive signed volume imbalance on TQBR.

    Pure stdlib ``_TQBR`` LONG setup (zero EMA/SMA(50)/VoV/TTM; weekday geometry only).

    Iter 87 (TQBR 61 weekday bars, fee=12 bps, carry=5.5 bps/d, hold=5):
    - RAW_FUT [PA|AP] n=54(o22), tr=+1.14%, oW=68.2%, oo=+1.83%, oP=3.71, all=+1.42%, aW=66.7%, aP=2.51,
      ex=+1.15%, H=(+1.24,+1.59), tCl=+2.73, sh=0.074, T+=25/35, 4/4 yrs > +0.36% (23:+0.36, 24:+0.98, 25:+1.29, 26:+2.16),
      WD_FUT/NND/NO_MJ/L2Y/EX_T3D/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 10/10 [PA|AP],
      PLAT_3D=19/27 PA (70.4%) / 25/27 AP (92.6%),
      6/6 controls crushed (INV_S -1.96% tCl=-3.89, SVI_NEG -0.74%, NO_SVI -0.16%, HV_VOL -0.61%, NO_VR [-A] +0.46%, OPP_DC -0.74%),
      OV exact=0.093 (5/54) / tol2=0.278 (15/54),
      UQ_DIR=49 [PA|AP] (+1.16%, oW=65.0%, oo=+1.58%, oP=3.13, aP=2.12, ex=+0.92%, 4/4 yrs > +0.36%),
      UQ_TOL2=39 [PA|AP] (+0.63%, oo=+0.68%, oP=1.69, ex=+0.39%),
      50/50 TQ_L SR -0.461->-0.436 (+0.024).
      CROSS: SP2Y -0.54%, OKX3 +0.44%, YFEQ +3.86%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    if not (
        prev.close < prev.open
        and last.close > last.open
        and last.open < prev.close
        and last.close > 0.5 * (prev.open + prev.close)
        and last.close < prev.open
    ):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    sv_num = 0.0
    sv_den = 0.0
    for j in range(len(wb) - 10, len(wb)):
        c_now = wb[j].close
        c_prv = wb[j - 1].close
        sgn = 1.0 if c_now > c_prv else (-1.0 if c_now < c_prv else 0.0)
        sv_num += sgn * wb[j].volume
        sv_den += wb[j].volume
    if sv_den <= 0.0:
        return None
    svi10 = sv_num / sv_den
    if svi10 < 0.35:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svi10_p35_dry85_piercing_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Накопление по знаковому объёму 10д (SVI₁₀ = {svi10:+.2f} ≥ +0.35)",
            f"сухой откат ({last.volume / avg_vol:.2f}× ≤ 0.85× avg20) + просвет в облаках (TQBR, лонг)",
        ),
    )


def detect_swing_kul20_m04_bf90_dry90_grn_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry green-to-red reversal under platykurtic 20d returns and body compression on crypto.

    Pure stdlib crypto-only SHORT setup (zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 87 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=47(o19), tr=+2.87%, oW=73.7%, oo=+2.31%, oP=3.32, all=+2.64%, aW=76.6%, aP=4.07,
      H=(+2.81,+2.49), tCl=+3.75, sh=0.319, T+=5/5, 3/3 yrs > +1.40% (24:+2.59, 25:+4.25, 26:+1.40),
      NND/NO_MAR/EX_T2D/CD3/CD7/HZ3/HZ7/HZ10 ALL 8/8 [PA|AP], LOO=5/5 PA,
      PLAT_3D=17/27 PA (63.0%) / 19/27 AP (70.4%),
      OV_EX=0.426 (20/47), UQ_DIR=27 [PA|AP] (+2.76%, oW=81.8%, oo=+3.12%, oP=4.01, aP=4.39, tCl=+3.26, T+=5/5, 3/3y>+1.89%),
      50/50 OKX3_S SR 1.925->2.093 (+0.168), DD -119.7%->-114.6% (+5.1pp).
      CROSS: OKXEQ +0.68%, YFEQ -0.35%, TQBR -0.12%, SP2Y -0.14%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    if not (last.close < last.open and prev.close > prev.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.90:
        return None
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    bf20 = sum(bf_vals) / 20.0
    if bf20 <= 1e-9:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf20
    if bf_ratio > 0.90:
        return None
    rets = [
        (wb[k].close / wb[k - 1].close - 1.0) * 100.0
        for k in range(len(wb) - 20, len(wb))
        if wb[k - 1].close > 0.0
    ]
    if len(rets) < 20:
        return None
    mu = sum(rets) / 20.0
    sd = _pop_std(rets)
    if sd <= 1e-9:
        return None
    ex_kurt = (sum((x - mu) ** 4 for x in rets) / 20.0) / (sd ** 4) - 3.0
    if ex_kurt > -0.40:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_kul20_m04_bf90_dry90_grn_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Платикуртические хвосты 20д (эксцесс = {ex_kurt:+.2f} ≤ −0.40) и сжатие тел ({bf_ratio:.2f} ≤ 0.90)",
            f"сухой красный разворот после зелёной ({last.volume / avg_vol:.2f}× ≤ 0.90× avg20, крипто 24/7, шорт)",
        ),
    )


def detect_swing_acp05_20_dry90_maru_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry bearish marubozu under positive 20d return lag-1 autocorrelation (>= +0.05) on crypto.

    Pure stdlib crypto-only SHORT setup (zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 87 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=29(o12), tr=+2.96%, oW=66.7%, oo=+2.19%, oP=2.93, all=+2.64%, aW=69.0%, aP=3.77,
      H=(+2.49,+2.78), tCl=+2.38, sh=0.310, T+=5/5, 3/3 yrs > +1.11% (24:+1.11, 25:+4.59, 26:+2.54),
      NND/NO_MAR/EX_T2D/CD3/CD7/HZ7/HZ10 ALL 7/8 [PA|AP] (HZ3 [--]), LOO=5/5 PA,
      PLAT_3D=18/27 PA (66.7%) / 21/27 AP (77.8%),
      OV_EX=0.241 (7/29; inter=1 vs kul20_m04!),
      UQ_DIR=22 [PA|AP] (+2.96%, oW=77.8%, oo=+3.00%, oP=4.67, aP=4.33, T+=5/5, 3/3y>+1.54%),
      50/50 OKX3_S SR 1.925->2.017 (+0.093), DD -119.7%->-115.9% (+3.8pp).
      CROSS: OKXEQ -0.15%, YFEQ -0.10%, TQBR +0.23%, SP2Y +0.56%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf = abs(last.close - last.open) / rng
    if not (last.close < last.open and bf >= 0.70):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.90:
        return None
    rets = [
        (wb[k].close / wb[k - 1].close - 1.0) * 100.0
        for k in range(len(wb) - 20, len(wb))
        if wb[k - 1].close > 0.0
    ]
    if len(rets) < 20:
        return None
    x0 = rets[:-1]
    x1 = rets[1:]
    m0 = sum(x0) / len(x0)
    m1 = sum(x1) / len(x1)
    s0 = _pop_std(x0)
    s1 = _pop_std(x1)
    if s0 <= 1e-12 or s1 <= 1e-12:
        return None
    ac1 = sum((a - m0) * (b - m1) for a, b in zip(x0, x1)) / (len(x0) * s0 * s1)
    if ac1 < 0.05:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_acp05_20_dry90_maru_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Серийная автокорреляция 20д доходностей (AC₁ = {ac1:+.2f} ≥ +0.05, крипто 24/7)",
            f"сухой красный марубозу (тело {bf:.0%}, объём {last.volume / avg_vol:.2f}× ≤ 0.90× avg20, шорт)",
        ),
    )


def detect_swing_oi_jn60_p075_ud10_ge125_shoot_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a shooting star with 10d up/down volume ratio >= 1.25 and jur_net Z60 >= +0.75 on SPBFUT.

    Non-dOI 4-tuple ClickHouse-compatible ``_SPBFUT`` SHORT setup (zero dOI, zero VoV, zero EMA/SMA(50)).

    Iter 87 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=67(o27), tr=+0.32%, oW=74.1%, oo=+1.13%, oP=2.57, all=+0.65%, aW=65.7%, aP=1.69,
      H=(+0.77,+0.53), tCl=+1.39, sh=0.134, T+=10/14, 3/3 yrs > 0 (24:+0.73, 25:+0.01, 26:+1.37),
      NO_MAR/EX_T2T/CD3/CD7/HZ7/HZ10 ALL [PA|AP] (SP_NND [-A], HZ3 [--]), LOSO=4/4 PA,
      PLAT_3D=12/27 PA / 14/27 AP,
      OV_OI=0.090 (6/67!), UQ_OI=61 [PA|AP] (+0.46%, oW=72.0%, oo=+0.50%, oP=1.49, aP=1.46),
      50/50 OI_S SR 2.202->2.370 (+0.168), DD -72.2%->-63.1% (+9.1pp).
      CROSS_NO_OI: TQBR -0.15%, OKX3 -1.27%, YFEQ -0.59%.
    - Live SP_FRONT 14/19 (no synthetic SP2Y): [P-] n=15/15, oW=66.7%, oo=+1.40%, oP=2.77, all=+0.74%, aP=1.87.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    up_v = 0.0
    dn_v = 0.0
    for j in range(len(wb) - 10, len(wb)):
        if wb[j].close > wb[j - 1].close:
            up_v += wb[j].volume
        elif wb[j].close < wb[j - 1].close:
            dn_v += wb[j].volume
    if dn_v <= 0.0:
        return None
    ud_ratio = up_v / dn_v
    if ud_ratio < 1.25:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None or lv[1] < 0.75:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jn60_p075_ud10_ge125_shoot_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Истощение покупок MOEX FUTOI (Z₆₀ jur_net = {lv[1]:+.2f} ≥ +0.75, t−1)",
            f"перекос объёма рост/падение 10д ({ud_ratio:.2f}× ≥ 1.25×) + падающая звезда (SPBFUT, шорт)",
        ),
    )


def detect_swing_svi20_p45_dry95_cc90_bear_eng_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry bearish engulfing reversal under 20d positive SVI exhaustion and CLV coiling on TQBR.

    Pure stdlib ``_TQBR`` SHORT setup (zero EMA/SMA(50)/VoV/TTM; weekday geometry only).

    Iter 88 (TQBR 61 weekday bars, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=28(o12), tr=+1.41%, oW=75.0%, oo=+3.01%, oP=4.50, all=+2.10%, aW=71.4%, aP=3.81,
      ex=+0.94%, H=(+1.27,+2.92), tCl=+2.27, T+=15/21, 4/4 yrs > +1.04% (23:+4.28, 24:+1.04, 25:+1.05, 26:+2.92),
      NND/NO_MJ/L2Y/EX_T3D/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 10/10 [PA] (RAW_FUT [--] oo=-0.31%),
      PLAT_3D=14/27 PA / 16/27 AP,
      6/6 controls crushed (INV_L -2.62% tCl=-3.39, SVI_NEG ex=-0.10%, NO_SVI ex=-0.34%, HV_VOL NONE,
      NO_CC ex=-0.17%, OPP_BULL [-A] ex=-0.03%),
      OV exact=0.107 (3/28) / tol2=0.357 (10/28),
      UQ_DIR=25 [PA] (+2.20%, oW=70.0%, oo=+3.42%, oP=4.31, ex=+1.14%),
      UQ_TOL2=18 [PA] (+1.43%, ex=+0.88%),
      50/50 TQ_S SR 1.409->1.425 (+0.016), DD -103.8%->-103.6% (+0.2pp).
      CROSS: SP2Y 3/+1.17%, OKX3 2/-4.33%, YFEQ 1/+1.06%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open >= prev.close
        and last.close <= prev.open
    ):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    clv20 = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    s20 = _pop_std(clv20)
    if s20 <= 1e-12:
        return None
    cc_ratio = _pop_std(clv20[-5:]) / s20
    if cc_ratio > 0.90:
        return None
    sv_num = 0.0
    sv_den = 0.0
    for j in range(len(wb) - 20, len(wb)):
        c_now = wb[j].close
        c_prv = wb[j - 1].close
        sgn = 1.0 if c_now > c_prv else (-1.0 if c_now < c_prv else 0.0)
        sv_num += sgn * wb[j].volume
        sv_den += wb[j].volume
    if sv_den <= 0.0:
        return None
    svi20 = sv_num / sv_den
    if svi20 < 0.45:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svi20_p45_dry95_cc90_bear_eng_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Истощение 20д покупок по знаковому объёму (SVI₂₀ = {svi20:+.2f} ≥ +0.45) и сжатие CLV ({cc_ratio:.2f} ≤ 0.90)",
            f"сухое медвежье поглощение ({last.volume / avg_vol:.2f}× ≤ 0.95× avg20, TQBR, шорт)",
        ),
    )


def detect_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a dry doji after a 3d dip under positive 25d CLV skewness and body compression on crypto.

    Pure stdlib crypto-only LONG setup (zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 88 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=33(o14), tr=+3.45%, oW=71.4%, oo=+1.60%, oP=2.78, all=+2.67%, aW=72.7%, aP=3.28,
      H=(+2.62,+2.71), tCl=+2.53, sh=0.333, T+=5/5, 3/3 yrs > +2.06% (24:+3.19, 25:+2.06, 26:+2.71),
      NND/NO_MAR/EX_T2D/CD3/CD7/HZ3/HZ7/HZ10 ALL 8/8 [PA] (NND n=29 +2.23% oW=75.0% oP=3.16),
      LOO_PA=5/5, PLAT_3D=19/27 PA / 18/27 AP,
      7/7 controls crushed (INV_S -4.15% tCl=-3.38 T=0/5, CSK_NEG -2.69%, NO_CSK -0.14%, HV_VOL -1.08%,
      NO_VR [PA] +1.12%, NO_COMP [-A] +1.37%, OPP_R3P -0.68%),
      OV_EX=0.061 (2/33!) / OV_T2=0.394,
      UQ_DIR=31 [PA] (+2.68%), UQ_NND=28 [PA] (+2.55%),
      50/50 OKX3_L SR 2.042->2.310 (+0.268), DD -84.4%->-68.9% (+15.5pp).
      CROSS: OKXEQ -0.36%, YFEQ -1.58%, TQBR -0.49%, SP2Y -0.64%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 30:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf_last = abs(last.close - last.open) / rng
    if bf_last > 0.20 or last.close >= wb[-4].close:
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    bf20 = sum(bf_vals) / 20.0
    if bf20 <= 1e-12:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf20
    if bf_ratio > 0.90:
        return None
    clv25 = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-25:]
    ]
    mu = sum(clv25) / 25.0
    sd = _pop_std(clv25)
    if sd <= 1e-12:
        return None
    csk25 = sum(((x - mu) / sd) ** 3 for x in clv25) / 25.0
    if csk25 < 0.30:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Положительная асимметрия CLV 25д ({csk25:+.2f} ≥ +0.30) и сжатие тел ({bf_ratio:.2f} ≤ 0.90)",
            f"сухой доджи ({bf_last:.0%}, объём {last.volume / avg_vol:.2f}× ≤ 0.85× avg20) после 3д отката (крипто 24/7, лонг)",
        ),
    )


def detect_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry small-body bar after a 3d rally under platykurtic 20d returns (<=0) and CLV coiling on crypto.

    Pure stdlib crypto-only SHORT setup (zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 88 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=53(o22), tr=+0.97%, oW=86.4%, oo=+2.87%, oP=8.22, all=+1.76%, aW=71.7%, aP=2.37,
      H=(+1.31,+2.19), tCl=+2.46, sh=0.302, T+=5/5, 3/3 yrs > +0.65% (24:+0.65, 25:+2.98, 26:+2.06),
      NND/NO_MAR/EX_T2D/CD3/CD7/HZ3/HZ7/HZ10 ALL 8/8 [PA] (NND n=46 +1.86% oW=89.5% oP=12.75),
      LOO_PA=5/5, PLAT_3D=25/27 PA (92.6%) / 25/27 AP (92.6%),
      7/7 controls crushed (INV_L -2.54% tCl=-3.74 T=0/5, KU_HI -0.52%, NO_KU +0.07%, HV_VOL +0.02%,
      NO_VR +0.64%, NO_CC [PA] +0.71%, OPP_R3N -0.73%),
      OV_EX=0.283 (15/53), UQ_DIR=38 [PA] (+1.95%, oW=87.5%, oP=9.66), UQ_NND=34 [PA] (+1.79%),
      50/50 OKX3_S SR 2.150->2.382 (+0.231), DD -114.5%->-104.6% (+9.9pp).
      CROSS: OKXEQ -0.59%, YFEQ -0.21%, TQBR -0.32%, SP2Y +0.01%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf_last = abs(last.close - last.open) / rng
    if bf_last > 0.25 or last.close <= wb[-4].close:
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    clv20 = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    s20 = _pop_std(clv20)
    if s20 <= 1e-12:
        return None
    cc_ratio = _pop_std(clv20[-5:]) / s20
    if cc_ratio > 0.90:
        return None
    rets = [
        (wb[k].close / wb[k - 1].close - 1.0) * 100.0
        for k in range(len(wb) - 20, len(wb))
        if wb[k - 1].close > 0.0
    ]
    if len(rets) < 20:
        return None
    mu = sum(rets) / 20.0
    sd = _pop_std(rets)
    if sd <= 1e-12:
        return None
    ex_kurt = sum(((x - mu) / sd) ** 4 for x in rets) / 20.0 - 3.0
    if ex_kurt > 0.0:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Платикуртические 20д доходности (эксцесс = {ex_kurt:+.2f} ≤ 0.00) и сжатие CLV ({cc_ratio:.2f} ≤ 0.90)",
            f"сухой доджи ({bf_last:.0%}, объём {last.volume / avg_vol:.2f}× ≤ 0.80× avg20) после 3д роста (крипто 24/7, шорт)",
        ),
    )


def detect_swing_acp10_20_rc90_dry90_hang_man_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry hanging-man trap under positive 20d return lag-1 autocorrelation (>= +0.10) on crypto.

    Pure stdlib crypto-only SHORT setup (zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 88 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=25(o10), tr=+2.75%, oW=80.0%, oo=+3.17%, oP=5.74, all=+2.92%, aW=72.0%, aP=4.09,
      H=(+2.32,+3.47), tCl=+2.89, sh=0.280, T+=4/5, 3/3 yrs > +1.44% (24:+1.44, 25:+4.35, 26:+1.86),
      NND/NO_MAR/EX_T2D/CD3/CD7/HZ3/HZ7/HZ10 ALL 8/8 [PA], LOO_PA=3/5,
      PLAT_3D=17/27 PA / 16/27 AP,
      5/5 controls crushed (INV_L -3.36% T=0/5, AC_NEG -0.38%, NO_AC +0.30%, HV_VOL NONE, NO_RC [PA] +1.79%),
      OV_EX=0.200 (5/25), UQ_DIR=20 [PA] (+2.88%), UQ_NND=19 [PA] (+2.77%),
      50/50 OKX3_S SR 2.150->2.303 (+0.153), DD -114.5%->-110.6% (+3.9pp).
      CROSS: OKXEQ -2.15%, YFEQ -1.56%, TQBR +0.14%, SP2Y -0.13%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 26:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf_last = abs(last.close - last.open) / rng
    if lw < 0.50 or bf_last > 0.35 or last.close <= wb[-6].close:
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.90:
        return None
    rngs = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12:
        return None
    rc_ratio = (sum(rngs[-5:]) / 5.0) / r20
    if rc_ratio > 0.90:
        return None
    rets = [
        (wb[k].close / wb[k - 1].close - 1.0) * 100.0
        for k in range(len(wb) - 20, len(wb))
        if wb[k - 1].close > 0.0
    ]
    if len(rets) < 20:
        return None
    x0 = rets[:-1]
    x1 = rets[1:]
    m0 = sum(x0) / len(x0)
    m1 = sum(x1) / len(x1)
    s0 = _pop_std(x0)
    s1 = _pop_std(x1)
    if s0 <= 1e-12 or s1 <= 1e-12:
        return None
    ac1 = sum((a - m0) * (b - m1) for a, b in zip(x0, x1)) / (len(x0) * s0 * s1)
    if ac1 < 0.10:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_acp10_20_rc90_dry90_hang_man_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Автокорреляция 20д доходностей (AC₁ = {ac1:+.2f} ≥ +0.10) и сжатие диапазона ({rc_ratio:.2f} ≤ 0.90)",
            f"сухой повешенный ({last.volume / avg_vol:.2f}× ≤ 0.90× avg20) после 5д роста (крипто 24/7, шорт)",
        ),
    )


def detect_swing_oi_ls60_m150_ud20_ge135_maru_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Go long on a bullish marubozu with 20d up/down volume >= 1.35 and lspread Z60 <= -1.50 on SPBFUT.

    Non-dOI 4-tuple ClickHouse-compatible ``_SPBFUT`` LONG setup (zero dOI, zero VoV, zero EMA/SMA(50)).

    Iter 88 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=91(o37), tr=+0.53%, oW=70.3%, oo=+0.95%, oP=1.91, all=+0.70%, aW=63.7%, aP=1.67,
      H=(+0.43,+0.97), tCl=+1.76, sh=0.154, T+=10/14, 3/3 yrs > +0.23% (24:+0.23, 25:+0.56, 26:+1.24),
      SP_NND/NO_MAR/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 8/8 [PA], LOSO=3/4 PA,
      PLAT_3D=15/27 PA / 12/27 AP,
      6/6 controls crushed (INV_S -1.17% tCl=-3.57, LS_POS -0.24%, NO_LS -0.01%, UD_LO +0.32%,
      NO_UD +0.12%, MAR_RED -0.14%),
      OV_OI=0.407, UQ_OI=54 [PA] (+0.63%, oW=59.1%, oo=+0.47%, oP=1.33, aP=1.60, H=(+0.66,+0.61), T=9/14).
      CROSS_NO_OI: TQBR -0.15%, OKX3 -0.26%, YFEQ -0.10%.
    - Live SP_FRONT 14/19 (12 contracts, no synthetic SP2Y): [PA] n=30(o12), oW=66.7%, oo=+0.92%, oP=2.04,
      all=+0.41%, aW=56.7%, aP=1.42, H=(+0.59,+0.24), T=7/12.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf = abs(last.close - last.open) / rng
    if not (last.close > last.open and bf >= 0.70):
        return None
    up_v = 0.0
    dn_v = 0.0
    for j in range(len(wb) - 20, len(wb)):
        if wb[j].close > wb[j - 1].close:
            up_v += wb[j].volume
        elif wb[j].close < wb[j - 1].close:
            dn_v += wb[j].volume
    if dn_v <= 0.0:
        return None
    ud_ratio = up_v / dn_v
    if ud_ratio < 1.35:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None:
        return None
    lspread60 = lv[0] - lv[1]
    if lspread60 > -1.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_ls60_m150_ud20_ge135_maru_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Накопление юрлиц MOEX FUTOI (Z₆₀ retail−jur = {lspread60:+.2f} ≤ −1.50, t−1)",
            f"баланс объёма рост/падение 20д ({ud_ratio:.2f}× ≥ 1.35×) + зелёный марубозу (SPBFUT, лонг)",
        ),
    )


def detect_swing_clvs10_m20_hv10_cc90_brk5_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a high-volume green 5d breakout after 10d depressed CLV mean and CLV coiling on TQBR.

    Pure stdlib weekday-only ``_TQBR`` LONG setup (zero EMA/SMA(50)/VoV/TTM).

    Iter 89 (TQ_wd 61, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=25(o10), tr=+2.09%, oW=70.0%, oo=+1.67%, oP=3.40, all=+1.93%, aW=68.0%, aP=4.82,
      ex=+1.23%, H=(+2.29,+1.59), tCl=+2.96, T+=15/22, 4/4 yrs > +1.62% (23:+1.62, 24:+2.77, 25:+1.65, 26:+1.67),
      WD_FUT/RAW_BAR/NND/NO_MJ/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 10/10 [PA] (EX_T3D [-A] +1.15%),
      PLAT_3D=10/27 PA / 13/27 AP,
      5/5 controls crushed (INV_S -2.01% tCl=-3.99, CLVS_P -0.49%, NO_CLVS -0.23%, LOW_V NONE, NO_CC +0.23%),
      OV_EX=0.120 (3/25) / tol2=0.200,
      UQ_DIR=22 [PA] (+1.96%, ex=+1.37%), UQ_TOL2=20 [PA] (+1.69%, ex=+1.46%),
      50/50 TQ_L SR -0.541->-0.015 (+0.526), DD -122.8%->-50.0% (+72.9pp).
      CROSS: SP2Y 8/-0.62%, OKX3 0, YFEQ 6/+1.05%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    if last.high - last.low <= 0.0:
        return None
    if last.close <= last.open or last.close <= max(b.high for b in wb[-6:-1]):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    clv20 = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    s20 = _pop_std(clv20)
    if s20 <= 1e-12:
        return None
    cc_ratio = _pop_std(clv20[-5:]) / s20
    if cc_ratio > 0.90:
        return None
    clvs10 = sum(clv20[-10:]) / 10.0
    if clvs10 > -0.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvs10_m20_hv10_cc90_brk5_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Накопление после давления закрытий (mean CLV₁₀ = {clvs10:+.2f} ≤ −0.20) и сжатие CLV ({cc_ratio:.2f} ≤ 0.90)",
            f"зелёный пробой 5д макс. на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× avg20 (TQBR, лонг)",
        ),
    )


def detect_swing_svi25_p30_dry80_gc85_dc_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry dark-cloud-cover reversal under positive SVI(25) and morning-gap compression on TQBR.

    Pure stdlib weekday-only ``_TQBR`` SHORT setup (zero EMA/SMA(50)/VoV/TTM).

    Iter 89 (TQ_wd 61, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=30(o12), tr=+0.85%, oW=75.0%, oo=+1.61%, oP=8.32, all=+1.16%, aW=63.3%, aP=2.61,
      ex=+0.66%, H=(+0.51,+1.80), tCl=+2.00, T+=15/23, 4/4 yrs > +0.76% (23:+5.81, 24:+0.76, 25:+0.88, 26:+1.61),
      WD_FUT/RAW_BAR/NND/NO_MJ/L2Y/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 11/11 [PA] (EX_T3D [--] +0.54%),
      PLAT_3D=10/27 PA / 11/27 AP,
      6/6 controls crushed (INV_L -1.89% tCl=-3.04, SVI_NEG +0.05%, NO_SVI +0.17%, HV_VOL NONE,
      NO_GC +0.13%, PIERCE -0.51%),
      OV_EX=0.000 (0/30!) / tol2=0.500, UQ_DIR=30 [PA] (+1.16%, ex=+0.66%),
      50/50 TQ_S SR 1.407->1.580 (+0.173), DD -102.7%->-50.3% (+52.5pp).
      CROSS: SP2Y 4/+0.73%, OKX3 3/-4.08%, YFEQ 4/-0.27%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 27:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    mid_prev = (prev.open + prev.close) / 2.0
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open > prev.close
        and last.close < mid_prev
        and last.close > prev.open
    ):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    gap_abs20 = [
        abs(wb[k].open - wb[k - 1].close) / wb[k - 1].close if wb[k - 1].close > 0.0 else 0.0
        for k in range(len(wb) - 20, len(wb))
    ]
    g20 = sum(gap_abs20) / 20.0
    if g20 <= 1e-12:
        return None
    gc_ratio = (sum(gap_abs20[-5:]) / 5.0) / g20
    if gc_ratio > 0.85:
        return None
    sv_num = 0.0
    sv_den = 0.0
    for j in range(len(wb) - 25, len(wb)):
        c_now = wb[j].close
        c_prv = wb[j - 1].close
        sgn = 1.0 if c_now > c_prv else (-1.0 if c_now < c_prv else 0.0)
        sv_num += sgn * wb[j].volume
        sv_den += wb[j].volume
    if sv_den <= 0.0:
        return None
    svi25 = sv_num / sv_den
    if svi25 < 0.30:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svi25_p30_dry80_gc85_dc_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Истощение 25д покупок (SVI₂₅ = {svi25:+.2f} ≥ +0.30) и сжатие утренних гэпов ({gc_ratio:.2f} ≤ 0.85)",
            f"сухая завеса тёмных облаков ({last.volume / avg_vol:.2f}× ≤ 0.80× avg20, TQBR, шорт)",
        ),
    )


def detect_swing_acp20_30_doji_r3n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a doji after a 3d dip under strong positive 30d lag-1 return autocorrelation on crypto.

    Pure stdlib crypto-only LONG setup (zero vol/comp filters, zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 89 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=41(o17), tr=+1.53%, oW=76.5%, oo=+2.27%, oP=3.36, all=+1.83%, aW=68.3%, aP=2.53,
      H=(+1.80,+1.87), tCl=+1.93, sh=0.366, T+=4/5, 3/3 yrs > +0.29% (24:+1.64, 25:+0.29, 26:+2.12),
      NND/NO_MAR/EX_T2D/CD3/CD7/HZ3/HZ7/HZ10 ALL 8/8 [PA], LOO_PA=5/5,
      PLAT_3D=16/27 PA / 16/27 AP,
      4/4 controls crushed (INV_S -2.60% tCl=-3.01, AC_NEG -0.04%, NO_AC -0.45%, OPP_R3P -0.54%),
      OV_EX=0.171 (7/41), UQ_DIR=34 [PA] (+1.56%, oW=85.7%, oo=+2.88%, oP=5.04),
      UQ_NND=29 [PA] (+1.19%, oW=75.0%, oo=+2.21%, oP=2.68),
      50/50 OKX3_L SR 2.531->2.849 (+0.318), DD -68.9%->-37.5% (+31.4pp).
      CROSS: OKXEQ -0.48%, YFEQ +0.64%, TQBR -0.74%, SP2Y -1.58%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 31:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf_last = abs(last.close - last.open) / rng
    if bf_last > 0.20 or last.close >= wb[-4].close:
        return None
    rets = [
        (wb[k].close / wb[k - 1].close - 1.0) * 100.0
        for k in range(len(wb) - 30, len(wb))
        if wb[k - 1].close > 0.0
    ]
    if len(rets) < 30:
        return None
    x0 = rets[:-1]
    x1 = rets[1:]
    m0 = sum(x0) / len(x0)
    m1 = sum(x1) / len(x1)
    s0 = _pop_std(x0)
    s1 = _pop_std(x1)
    if s0 <= 1e-12 or s1 <= 1e-12:
        return None
    ac1 = sum((a - m0) * (b - m1) for a, b in zip(x0, x1)) / (len(x0) * s0 * s1)
    if ac1 < 0.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_acp20_30_doji_r3n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сильная автокорреляция 30д доходностей (AC₁ = {ac1:+.2f} ≥ +0.20)",
            f"доджи ({bf_last:.0%}) после 3д отката (крипто 24/7, лонг)",
        ),
    )


def detect_swing_acp15_30_dry95_bf90_red_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a dry green reversal after a red bar under AC1(30) >= +0.15 and body compression on crypto.

    Pure stdlib crypto-only LONG setup (zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 89 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=33(o14), tr=+2.98%, oW=64.3%, oo=+1.29%, oP=2.08, all=+2.27%, aW=66.7%, aP=2.54,
      H=(+3.38,+1.22), tCl=+1.60, sh=0.333, T+=4/5, 3/3 yrs > +0.34% (24:+3.82, 25:+0.34, 26:+1.71),
      NND/NO_MAR/EX_T2D/CD3/CD7/HZ7/HZ10 ALL 7/8 [PA] (HZ3 [--]), LOO_PA=4/5,
      PLAT_3D=14/27 PA / 11/27 AP,
      4/5 controls crushed (INV_S -2.41% tCl=-2.03, AC_NEG -1.00%, NO_AC +0.03%, HV_VOL NONE, NO_BF [PA] +1.54%),
      OV_EX=0.242 (8/33), UQ_DIR=25 [PA] (+2.17%, oW=70.0%, oo=+1.91%, oP=2.69),
      UQ_NND=22 [PA] (+2.40%),
      50/50 OKX3_L SR 2.551->2.909 (+0.358), DD -68.9%->-30.9% (+38.0pp).
      CROSS: OKXEQ -1.12%, YFEQ -0.92%, TQBR -0.36%, SP2Y -0.76%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 31:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    if not (prev.close < prev.open and last.close > last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    bf_vals = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    bf20 = sum(bf_vals) / 20.0
    if bf20 <= 1e-12:
        return None
    bf_ratio = (sum(bf_vals[-5:]) / 5.0) / bf20
    if bf_ratio > 0.90:
        return None
    rets = [
        (wb[k].close / wb[k - 1].close - 1.0) * 100.0
        for k in range(len(wb) - 30, len(wb))
        if wb[k - 1].close > 0.0
    ]
    if len(rets) < 30:
        return None
    x0 = rets[:-1]
    x1 = rets[1:]
    m0 = sum(x0) / len(x0)
    m1 = sum(x1) / len(x1)
    s0 = _pop_std(x0)
    s1 = _pop_std(x1)
    if s0 <= 1e-12 or s1 <= 1e-12:
        return None
    ac1 = sum((a - m0) * (b - m1) for a, b in zip(x0, x1)) / (len(x0) * s0 * s1)
    if ac1 < 0.15:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_acp15_30_dry95_bf90_red_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Автокорреляция 30д доходностей (AC₁ = {ac1:+.2f} ≥ +0.15) и сжатие тел ({bf_ratio:.2f} ≤ 0.90)",
            f"сухой зелёный разворот после красной ({last.volume / avg_vol:.2f}× ≤ 0.95× avg20, крипто 24/7, лонг)",
        ),
    )


def detect_swing_oi_ls60_p100_ud20_ge135_out_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Go long on a bullish outside reversal with 20d up/down volume >= 1.35 and lspread Z60 >= +1.00 on SPBFUT.

    Non-dOI 4-tuple ClickHouse-compatible ``_SPBFUT`` LONG setup (zero dOI, zero VoV, zero EMA/SMA(50)).

    Iter 89 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=42(o17), tr=+0.32%, oW=64.7%, oo=+1.60%, oP=2.81, all=+0.84%, aW=61.9%, aP=1.89,
      H=(+0.22,+1.46), tCl=+1.42, sh=0.143, T+=10/16, 3/3 yrs > +0.49% (24:+0.49, 25:+0.52, 26:+1.37),
      NO_MAR/EX_T2T/CD3/CD7/HZ3/HZ7 ALL 6/8 [PA] (SP_NND [--] oo=+1.95%, HZ10 [P-]), LOSO=4/4 PA,
      PLAT_3D=17/27 PA / 23/27 AP,
      6/6 controls crushed (INV_S -1.04% tCl=-2.08, LS_NEG -0.06%, NO_LS +0.10%, UD_LO -0.67%,
      NO_UD -0.23%, OUT_RED -0.22%),
      OV_OI=0.000 (0/42!), UQ_OI=42 [PA] (+0.84%),
      50/50 OI_L SR 3.125->3.306 (+0.181), DD -35.6%->-17.8% (+17.8pp).
      CROSS_NO_OI: TQBR +0.10%, OKX3 +0.22%, YFEQ +0.73%.
    - Live SP_FRONT 14/19 (no synthetic SP2Y): n=9/15, WR=66.7%, avg=+0.71%, PF=2.46, H=(+1.42,+0.14).
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    if not (last.high > prev.high and last.low < prev.low and last.close > last.open):
        return None
    up_v = 0.0
    dn_v = 0.0
    for j in range(len(wb) - 20, len(wb)):
        if wb[j].close > wb[j - 1].close:
            up_v += wb[j].volume
        elif wb[j].close < wb[j - 1].close:
            dn_v += wb[j].volume
    if dn_v <= 0.0:
        return None
    ud_ratio = up_v / dn_v
    if ud_ratio < 1.35:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None:
        return None
    lspread60 = lv[0] - lv[1]
    if lspread60 < 1.00:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_ls60_p100_ud20_ge135_out_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Перевес покупок и сквиз MOEX FUTOI (Z₆₀ retail−jur = {lspread60:+.2f} ≥ +1.00, t−1)",
            f"баланс объёма рост/падение 20д ({ud_ratio:.2f}× ≥ 1.35×) + зелёный внешний бар (SPBFUT, лонг)",
        ),
    )


def detect_swing_clvs10_m20_dry80_rc90_dc_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry Dark Cloud Cover under depressed 10d CLV mean and 5/20 range compression on TQBR.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 90 (TQBR _TQBR wd, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=66(o27), tr=+1.43%, oW=59.3%, oo=+1.57%, oP=2.55, all=+1.49%, aW=60.6%, aP=2.44,
      ex=+0.67%, H=(+1.86,+1.12), tCl=+2.10, sh+=0.274, T=46/61, 4/4 yrs > +0.35%
      (23:+3.22, 24:+2.15, 25:+0.35, 26:+1.63),
      WD_FUT/NND/NO_MJ/EX_T2T[PA]/CD3/CD7/HZ3/HZ7/HZ10 ALL [PA] (HZ +1.24/+1.49/+1.51/+1.51%),
      PLAT_3D=27/27 PA (100%) / 24/27 AP (88.9%),
      5/5 controls crushed (INV_L -2.12% tCl=-3.09, CLVS_P NONE, NO_CLVS +0.21% ex=-0.24%,
      NO_RC +0.62% ex=+0.41%, PIERCE NONE),
      OV_EX=0.227 (15/66), UQ_DIR=51 [PA|AP] (+1.69%, oo=+2.09%, oP=2.99, ex=+1.02%, 4/4y>+0.88%),
      PORT50 SR 1.279->1.297 (+0.019), DD -103.7%->-103.1% (+0.5pp).
      Caveat: RAW_BAR [--] (oW=45.5%, oo=+0.36%, all=+1.21%, ex=+0.99%) due to weekend bars.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    mid_prev = (prev.open + prev.close) / 2.0
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open > prev.close
        and last.close < mid_prev
        and last.close > prev.open
    ):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    rng20 = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rng20) / 20.0
    if r20 <= 1e-12:
        return None
    rc_ratio = (sum(rng20[-5:]) / 5.0) / r20
    if rc_ratio > 0.90:
        return None
    clv10 = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-10:]
    ]
    clv_mean = sum(clv10) / 10.0
    if clv_mean > -0.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvs10_m20_dry80_rc90_dc_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Слабость закрытий 10д (mean CLV₁₀ = {clv_mean:+.2f} ≤ −0.20) и сжатие диапазона ({rc_ratio:.2f} ≤ 0.90)",
            f"сухая завеса тёмных облаков ({last.volume / avg_vol:.2f}× ≤ 0.80× avg20, TQBR, шорт)",
        ),
    )


def detect_swing_kt15_m50_dry80_cc90_out_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a dry bullish outside reversal under monotonic 15d decline (Kendall tau-b <= -0.50) and CLV coil.

    Pure stdlib ``_TQBR`` LONG setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 90 (TQBR _TQBR wd, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=76(o31), tr=+0.96%, oW=58.1%, oo=+0.76%, oP=1.73, all=+0.88%, aW=57.9%, aP=1.88,
      ex=+0.50%, H=(+0.77,+0.99), tCl=+1.52, sh+=0.087, T=45/61, 4/4 yrs > +0.53%
      (23:+1.63, 24:+0.53, 25:+1.35, 26:+0.81),
      WD_FUT/NND/NO_MJ/L2Y/EX_T2T/CD3/CD7/HZ3/HZ7 ALL 9/9 [PA|AP],
      PLAT_3D=15/27 PA / 14/27 AP,
      4/4 controls crushed (INV_S -1.51% tCl=-2.96, KT_POS +0.27% ex=-0.18%,
      NO_KT +0.21% ex=-0.27%, NO_CC +0.32% ex=+0.01%),
      OV_EX=0.000 (0/76!) / tol2=0.079, UQ_DIR=76 [PA|AP] (+0.88%), UQ_TOL2=70 [PA] (+0.58%, ex=+0.70%),
      PORT50 SR -0.320->-0.254 (+0.066), DD -110.8%->-105.3% (+5.4pp).
      Caveat: RAW_BAR [--] (weekend bars).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    if not (last.high > prev.high and last.low < prev.low and last.close > last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    clv20 = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    s20 = _pop_std(clv20)
    if s20 <= 1e-12:
        return None
    cc_ratio = _pop_std(clv20[-5:]) / s20
    if cc_ratio > 0.90:
        return None
    closes15 = [b.close for b in wb[-15:]]
    conc = 0
    disc = 0
    ties_y = 0
    for a in range(14):
        va = closes15[a]
        for b_idx in range(a + 1, 15):
            vb = closes15[b_idx]
            if vb > va:
                conc += 1
            elif vb < va:
                disc += 1
            else:
                ties_y += 1
    n0 = 15.0 * 14.0 / 2.0
    den = math.sqrt(n0 * max(0.0, n0 - ties_y))
    if den <= 1e-12:
        return None
    tau15 = (conc - disc) / den
    if tau15 > -0.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_kt15_m50_dry80_cc90_out_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Монотонный 15д спад (Kendall τ₁₅ = {tau15:+.2f} ≤ −0.50) и сжатие CLV ({cc_ratio:.2f} ≤ 0.90)",
            f"сухой зелёный внешний бар ({last.volume / avg_vol:.2f}× ≤ 0.80× avg20, TQBR, лонг)",
        ),
    )


def detect_swing_clvs10_m20_rc90_doji25_r3n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Go long on a doji (body <= 25%) after a 3d dip under mean CLV(10) <= -0.20 and range coil on crypto.

    Pure stdlib crypto-only 2-factor LONG setup (zero vol filter, zero EMA/SMA(50)/VoV/TTM).
    Strictly scoped to 24/7 crypto perpetuals on ``_SPBDMFUT`` (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 90 (OKX3 3Y raw 24/7, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=34(o14), tr=+2.68%, oW=64.3%, oo=+1.98%, oP=3.15, all=+2.39%, aW=67.6%, aP=4.38,
      H=(+1.78,+3.00), tCl=+2.47, shc=0.353, sh+=0.418, T=5/5, 3/3 yrs > +1.33%
      (24:+3.89, 25:+1.33, 26:+3.00),
      NND/NO_MAR/EX_T2D/CD3/HZ3/HZ7/HZ10 ALL 7/8 [PA|AP] (CD7 [PA]), LOO_PA=5/5,
      PLAT_3D=13/27 PA / 12/27 AP,
      5/5 controls crushed (INV_S -3.53% tCl=-3.30, CLVS_P NONE, NO_CLVS -0.14%,
      NO_RC +0.99% [25:-0.53%], OPP_R3P NONE),
      OV_EX=0.235 (8/34), UQ_DIR=26 [PA|AP] (+1.79%, oo=+1.63%, oP=2.39, aP=3.36, 3/3y>+1.64%),
      PORT50 SR 1.707->1.759 (+0.052), DD -66.9%->-64.8% (+2.1pp).
      CROSS: OKXEQ +0.14%, YFEQ -0.53%, TQBR -0.75%, SP2Y -0.32%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_SPBDMFUT") or not _is_crypto_perp(ticker, instrument_id):
        return None
    wb = list(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf_last = abs(last.close - last.open) / rng
    if bf_last > 0.25 or last.close >= wb[-4].close:
        return None
    rng20 = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rng20) / 20.0
    if r20 <= 1e-12:
        return None
    rc_ratio = (sum(rng20[-5:]) / 5.0) / r20
    if rc_ratio > 0.90:
        return None
    clv10 = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-10:]
    ]
    clv_mean = sum(clv10) / 10.0
    if clv_mean > -0.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvs10_m20_rc90_doji25_r3n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Истощение продаж 10д (mean CLV₁₀ = {clv_mean:+.2f} ≤ −0.20) и сжатие диапазона ({rc_ratio:.2f} ≤ 0.90)",
            f"доджи ({bf_last:.0%}) после 3д отката (крипто 24/7, лонг)",
        ),
    )


def detect_swing_oi_jn60_p100_ud20_le80_hi5_fail_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a failed 5d high breakout under heavy selling volume (udvr20 <= 0.80) and jur_net Z60 >= +1.00.

    Non-dOI 4-tuple ClickHouse-compatible ``_SPBFUT`` SHORT setup (zero dOI, zero VoV, zero EMA/SMA(50)).

    Iter 90 (SP2Y + FUTOI 3Y DUAL, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=31(o13), tr=+0.85%, oW=69.2%, oo=+1.54%, oP=2.71, all=+1.14%, aW=71.0%, aP=2.08,
      H=(+1.09,+1.19), tCl=+1.00, shc=0.161, sh+=0.178, T=12, 3/3 yrs > +0.53%
      (24:+0.53, 25:+1.10, 26:+1.58),
      NO_MAR/EX_T2T[PA]/CD3/CD7/HZ3/HZ7/HZ10 ALL 7/8 [PA] (SP_NND [--] oP=1.23, all=+0.82%),
      LOSO=3/4 PA, PLAT_3D=15/27 PA / 10/27 AP,
      5/5 controls crushed (INV_L -1.31%, JN_NEG -0.24%, NO_JN -0.40%, UD_HI -0.46%, NO_UD -0.18%),
      OV_OI=0.065 (2/31), UQ_OI=29 [PA|AP] (+1.11%, oo=+1.54%, oP=2.57, aP=1.98),
      PORT50 SR 2.298->2.301 (+0.003), DD -66.3%->-65.0% (+1.3pp).
      CROSS_NO_OI: TQBR +0.11%, OKX3 +0.39%, YFEQ -1.25%.
    - Live SP_FRONT 14/19 (no synthetic SP2Y): [PA|AP] n=10/15, WR=70.0%, avg=+1.25%, PF=3.63,
      H=(+0.57,+1.93), sh+=0.275, 5 contracts (GDH7:2/GLH7:1/GZH7:3/PDH7:2/PTH7:2).
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    if last.high - last.low <= 0.0:
        return None
    hi5 = max(b.high for b in wb[-6:-1])
    if not (last.high > hi5 and last.close < hi5 and last.close < last.open):
        return None
    up_v = 0.0
    dn_v = 0.0
    for j in range(len(wb) - 20, len(wb)):
        if wb[j].close > wb[j - 1].close:
            up_v += wb[j].volume
        elif wb[j].close < wb[j - 1].close:
            dn_v += wb[j].volume
    if dn_v <= 0.0:
        return None
    ud_ratio = up_v / dn_v
    if ud_ratio > 0.80:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None:
        return None
    jnz60 = lv[1]
    if jnz60 < 1.00:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jn60_p100_ud20_le80_hi5_fail_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Перекупленность юрлиц MOEX FUTOI (Z₆₀ jur_net = {jnz60:+.2f} ≥ +1.00, t−1)",
            f"перевес объёма продаж 20д ({ud_ratio:.2f}× ≤ 0.80×) + ложный пробой 5д макс. (SPBFUT, шорт)",
        ),
    )


def detect_swing_svi25_p40_hv09_gc80_hi5_fail_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a failed 5d-high breakout under 25d signed-volume exhaustion and 5/20 gap compression on TQBR.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 91 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=28(o12), tr=+0.61%, oW=83.3%, oo=+1.90%, oP=3.89, all=+1.16%, aW=75.0%, aP=2.62,
      ex=+0.57%, H=(+0.58,+1.73), tCl=+1.86, sh+=0.236, T=24 (23:-3.39, 24:+1.06, 25:+0.40, 26:+2.50),
      RAW_BAR [PA] (n=31, oW=69.2%, oo=+0.39%, oP=1.54, all=+0.37%),
      WD_FUT/NND/NO_MJ/L2Y/EX_T2T/CD3/CD7/HZ3/HZ7 ALL 10/10 [PA|AP],
      PLAT_CD5=12/27 PA / 8/27 AP,
      4/4 controls crushed (INV_L -1.92% tCl=-3.71, SVI_N +0.33%, NO_SVI +0.16% ex=-0.27%, NO_GC +0.20%),
      OV_EX=0.214 (6/28), UQ_DIR=22 [PA|AP] (+0.57%, oW=77.8%, oo=+0.75%, oP=1.85, ex=+0.60%),
      PORT50 SR 1.297->1.305 (+0.007).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 30:
        return None
    last = wb[-1]
    if last.high - last.low <= 0.0:
        return None
    hi5 = max(b.high for b in wb[-6:-1])
    if not (last.high > hi5 and last.close < hi5 and last.close < last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    gaps20 = [
        abs(wb[j].open - wb[j - 1].close) / wb[j - 1].close if wb[j - 1].close > 0.0 else 0.0
        for j in range(len(wb) - 20, len(wb))
    ]
    g20 = sum(gaps20) / 20.0
    if g20 <= 1e-12:
        return None
    gc_ratio = (sum(gaps20[-5:]) / 5.0) / g20
    if gc_ratio > 0.80:
        return None
    sv_sum = 0.0
    vol_sum = 0.0
    for j in range(len(wb) - 25, len(wb)):
        vol_sum += wb[j].volume
        if wb[j].close > wb[j - 1].close:
            sv_sum += wb[j].volume
        elif wb[j].close < wb[j - 1].close:
            sv_sum -= wb[j].volume
    if vol_sum <= 1e-12:
        return None
    svi25 = sv_sum / vol_sum
    if svi25 < 0.40:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svi25_p40_hv09_gc80_hi5_fail_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Истощение 25д покупок (SVI₂₅ = {svi25:+.2f} ≥ +0.40) и сжатие гэпов ({gc_ratio:.2f} ≤ 0.80)",
            f"ложный пробой 5д макс. на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_pf15_ge65_dry80_rc90_hi10_fail_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry failed 10d-high breakout after >=65% up-days over 15d and 5/20 range coil on TQBR.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 91 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=44(o18), tr=+1.83%, oW=61.1%, oo=+1.90%, oP=2.50, all=+1.86%, aW=65.9%, aP=2.80,
      ex=+0.53%, H=(+1.49,+2.23), tCl=+2.48, sh+=0.144, T=31 (23:-2.15, 24:+1.33, 25:+2.48, 26:+1.99),
      WD_FUT/NND/NO_MJ/L2Y/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 11/11 [PA|AP] (HZ +1.61/+1.86/+1.81/+2.31%),
      PLAT_CD5=12/27 PA / 12/27 AP,
      OV_EX=0.159 (7/44), UQ_DIR=37 [PA|AP] (+1.82%, oW=66.7%, oo=+1.74%, oP=2.34, ex=+0.55%),
      PORT50 SR 1.297->1.299 (+0.002), DD -103.1%->-102.0% (+1.1pp).
      Caveat: RAW_BAR [--] (weekend bars).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    if last.high - last.low <= 0.0:
        return None
    hi10 = max(b.high for b in wb[-11:-1])
    if not (last.high > hi10 and last.close < hi10 and last.close < last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    rng20 = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rng20) / 20.0
    if r20 <= 1e-12:
        return None
    rc_ratio = (sum(rng20[-5:]) / 5.0) / r20
    if rc_ratio > 0.90:
        return None
    up_days = sum(1 for j in range(len(wb) - 15, len(wb)) if wb[j].close > wb[j - 1].close)
    up_frac = up_days / 15.0
    if up_frac < 0.65:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_pf15_ge65_dry80_rc90_hi10_fail_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перегрев роста 15д (доля плюсов {up_frac * 100:.0f}% ≥ 65%) и сжатие диапазона ({rc_ratio:.2f} ≤ 0.90)",
            f"сухой ложный пробой 10д макс. ({last.volume / avg_vol:.2f}× ≤ 0.80× avg20, TQBR, шорт)",
        ),
    )


def detect_swing_sr20_p75_hv10_doji25_r3n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a high-volume 3d-pullback doji inside a Spearman rho(20) >= +0.75 crypto uptrend.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 91 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=29(o12), tr=+3.45%, oW=66.7%, oo=+0.84%, oP=2.14, all=+2.37%, aW=72.4%, aP=3.62,
      H=(+3.86,+0.98), tCl=+2.13, shc=0.276, sh+=0.250, T=5 (24:+4.19, 25:+2.14, 26:+0.59),
      NND/NO_MAR/EX_T2D/CD3/CD7/HZ3 ALL [PA|AP], LOO_PA=5/5, PLAT_CD5=13/27 PA / 12/27 AP,
      5/5 controls crushed (INV_S -2.42%, SR_NEG -1.98%, NO_SR -0.66%, DRY -0.98%, OPP_R3P +0.81%),
      OV_EX=0.034 (1/29!), UQ_DIR=28 [PA|AP] (+2.28%),
      PORT50 SR 1.759->1.986 (+0.227).
      CROSS_#3: OKXEQ -1.46%, YFEQ -0.64%, TQBR -0.79%, SP2Y -0.78%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if abs(last.close - last.open) / rng > 0.25 or last.close >= ws[-4].close:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    closes20 = [b.close for b in ws[-20:]]
    w = len(closes20)
    idx = sorted(range(w), key=lambda k: closes20[k])
    ranks = [0.0] * w
    p = 0
    while p < w:
        q = p
        while q + 1 < w and closes20[idx[q + 1]] == closes20[idx[p]]:
            q += 1
        avg_r = 0.5 * (p + q)
        for m in range(p, q + 1):
            ranks[idx[m]] = avg_r
        p = q + 1
    mt = 0.5 * (w - 1)
    num = sum((k - mt) * (ranks[k] - mt) for k in range(w))
    dt = math.sqrt(sum((k - mt) ** 2 for k in range(w)))
    dr = math.sqrt(sum((r - mt) ** 2 for r in ranks))
    if dt * dr <= 1e-12:
        return None
    srho20 = num / (dt * dr)
    if srho20 < 0.75:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_sr20_p75_hv10_doji25_r3n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ранговый тренд вверх 20д (Spearman ρ₂₀ = {srho20:+.2f} ≥ +0.75) и объём {last.volume / avg_vol:.2f}× ≥ 1.00×",
            "доджи ≤25% после 3д отката (крипто 24/7, лонг)",
        ),
    )


def detect_swing_rz20_m10_hang_man_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a hanging-man candle after a 5d rise during a persistent Wald-Wolfowitz runs_z(20) <= -1.00 crypto regime.

    Pure stdlib 2-factor crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, no volume filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 91 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=31(o13), tr=+1.92%, oW=69.2%, oo=+2.61%, oP=5.60, all=+2.21%, aW=58.1%, aP=2.51,
      H=(+0.85,+3.48), tCl=+2.11, shc=0.387, sh+=0.354, T=5 (24:+1.83, 25:+2.58, 26:+2.65),
      RAWCD0/NND/NO_MAR/EX_T2D/CD3/CD7/HZ3/HZ7/HZ10 ALL 9/9 [PA], LOO_PA=4/5, PLAT_CD5=7/9 PA / 7/9 AP,
      3/3 controls crushed (INV_L -2.55%, RZ_POS +0.68%, NO_RZ +0.27%),
      OV_EX=0.290 (9/31), UQ_DIR=22 [PA] (+2.12%, oo=+3.33%, oP=11.81),
      PORT50 SR 2.323->2.417 (+0.095).
      CROSS_#3: OKXEQ -0.09%, YFEQ -0.93%, TQBR -0.58%, SP2Y -0.04%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and last.close > ws[-6].close):
        return None
    signs: list[int] = []
    for j in range(len(ws) - 20, len(ws)):
        if ws[j - 1].close <= 0.0:
            continue
        ret = ws[j].close / ws[j - 1].close - 1.0
        if ret > 0.0:
            signs.append(1)
        elif ret < 0.0:
            signs.append(-1)
    n_s = len(signs)
    if n_s < 8:
        return None
    n_pos = sum(1 for s in signs if s > 0)
    n_neg = n_s - n_pos
    if n_pos == 0 or n_neg == 0:
        return None
    runs = 1 + sum(1 for k in range(1, n_s) if signs[k] != signs[k - 1])
    exp_r = (2.0 * n_pos * n_neg) / n_s + 1.0
    var_r = (2.0 * n_pos * n_neg * (2.0 * n_pos * n_neg - n_s)) / (n_s * n_s * (n_s - 1))
    if var_r <= 1e-12:
        return None
    runs_z20 = (runs - exp_r) / math.sqrt(var_r)
    if runs_z20 > -1.00:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rz20_m10_hang_man_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Серийный трендовый режим 20д (runs_z₂₀ = {runs_z20:+.2f} ≤ −1.00)",
            "повешенный после 5д роста без фильтра объёма (крипто 24/7, шорт)",
        ),
    )


def detect_swing_oi_ls60_m150_svi15_m30_maru_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red marubozu under negative 15d SVI and institutional net-long crowding (retail-jur Z60 <= -1.50).

    Pure stdlib non-``dOI`` ``_SPBFUT`` SHORT setup (4-tuple CH-compatible, zero EMA/SMA(50)/VoV/TTM).

    Iter 91 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=43(o18), tr=+0.62%, oW=72.2%, oo=+1.12%, oP=2.28, all=+0.83%, aW=62.8%, aP=1.72,
      H=(+0.70,+0.95), tCl=+0.94, shc=0.186, sh+=0.181, T=14 (24:-0.66, 25:+1.68, 26:+1.41),
      NO_MAR/EX_T2T/CD3/CD7/HZ3 [PA], LOSO_PA=3/4, PLAT_CD5=8/27 PA / 4/27 AP,
      6/6 controls crushed (INV_L -0.99%, LS_POS +0.01%, NO_LS -0.02%, SVI_POS -0.69%, NO_SVI -0.23%, OPP_GRN NONE),
      OV_OI=0.116 (5/43), UQ_OI=38 [PA|AP] (+0.67%, oW=75.0%, oo=+1.28%, oP=2.90),
      PORT50 SR 2.301->2.393 (+0.091), DD -65.0%->-61.8% (+3.1pp).
    - Live SP_FRONT 14/19 (CD5, no synthetic SP2Y): n=22, WR=68.2%, avg=+0.52%, PF=1.52,
      H=(+0.20,+0.85), shc=0.182, sh+=0.181, 10 contracts.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if not (last.close < last.open and abs(last.close - last.open) / rng >= 0.70):
        return None
    sv_sum = 0.0
    vol_sum = 0.0
    for j in range(len(wb) - 15, len(wb)):
        vol_sum += wb[j].volume
        if wb[j].close > wb[j - 1].close:
            sv_sum += wb[j].volume
        elif wb[j].close < wb[j - 1].close:
            sv_sum -= wb[j].volume
    if vol_sum <= 1e-12:
        return None
    svi15 = sv_sum / vol_sum
    if svi15 > -0.30:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None:
        return None
    lspread60 = lv[0] - lv[1]
    if lspread60 > -1.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_ls60_m150_svi15_m30_maru_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        positioning_aligned=True,
        reasons=(
            f"Перекос MOEX FUTOI (Z₆₀ retail−jur = {lspread60:+.2f} ≤ −1.50, t−1)",
            f"отток знакового объёма 15д (SVI₁₅ = {svi15:+.2f} ≤ −0.30) + красный марубозу (SPBFUT, шорт)",
        ),
    )


def detect_swing_amiz30_ge15_gc80_dc_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a Dark Cloud Cover under a 30d log-Amihud illiquidity spike (z >= +1.50) and 5/20 gap compression on TQBR.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, no volume filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 92 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=30(o12), tr=+1.56%, oW=91.7%, oo=+1.84%, oP=9.00, all=+1.67%, aW=80.0%, aP=5.15,
      ex=+0.39%, H=(+1.26,+2.08), tCl=+2.52, sh+=0.209, T=22 (23:-0.92, 24:+1.59, 25:+2.54, 26:-0.04),
      RAW_BAR [PA|AP] (n=33, oW=71.4%, oo=+1.21%, oP=2.87, all=+0.98%, aW=66.7%, aP=2.25, ex=+1.36%),
      WD_FUT/RAW_BR/NND/NO_MJ/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 11/11 [PA|AP],
      PLAT_CD5=20/27 PA / 20/27 AP,
      4/4 controls crushed (INV_L -2.44% tCl=-4.40, AMI_NEG +0.29% ex=-0.32%, NO_AMI +0.13% ex=-0.37%, NO_GC ex=+0.01%),
      OV_EX=0.200 (6/30), UQ_DIR=24 [PA|AP] (+1.79%, oW=90.0%, oo=+1.85%, oP=7.73, aP=5.12, ex=+0.32%, sh+=0.200),
      PORT50 SR 1.683->1.692 (+0.009), DD -98.7%->-97.8% (+0.9pp).
      Cross-universe: SP2Y n=5 +0.71%.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 35:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0 or prev.high - prev.low <= 0.0:
        return None
    mid_prev = (prev.open + prev.close) / 2.0
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open > prev.close
        and last.close < mid_prev
        and last.close > prev.open
    ):
        return None
    gaps20 = [
        abs(wb[j].open - wb[j - 1].close) / wb[j - 1].close if wb[j - 1].close > 0.0 else 0.0
        for j in range(len(wb) - 20, len(wb))
    ]
    g20 = sum(gaps20) / 20.0
    if g20 <= 1e-12:
        return None
    gc_ratio = (sum(gaps20[-5:]) / 5.0) / g20
    if gc_ratio > 0.80:
        return None
    lami: list[float] = []
    cur_lami: float | None = None
    for j in range(len(wb) - 30, len(wb)):
        p_c = wb[j - 1].close
        c_c = wb[j].close
        dvol = c_c * wb[j].volume
        if p_c > 0.0 and dvol > 0.0:
            val = math.log(1.0 + (abs(c_c / p_c - 1.0) / dvol) * 1e9)
            lami.append(val)
            if j == len(wb) - 1:
                cur_lami = val
    if cur_lami is None or len(lami) < 22:
        return None
    mu = sum(lami) / len(lami)
    sd = _pop_std(lami)
    if sd <= 1e-12:
        return None
    amiz30 = (cur_lami - mu) / sd
    if amiz30 < 1.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_amiz30_ge15_gc80_dc_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Всплеск неликвидности Amihud (log-Z₃₀ = {amiz30:+.2f} ≥ +1.50) и сжатие гэпов ({gc_ratio:.2f} ≤ 0.80)",
            "завеса тёмных облаков без фильтра объёма (TQBR, шорт)",
        ),
    )


def detect_swing_pf20_le30_dry80_rc90_shoot_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry shooting star after <=30% up-days over 20d and 5/20 range compression on TQBR.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 92 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=80(o32), tr=+0.90%, oW=71.9%, oo=+2.43%, oP=3.82, all=+1.51%, aW=68.8%, aP=2.82,
      ex=+0.31%, H=(+1.20,+1.82), tCl=+2.31, sh+=0.152, T=38 (23:+0.07, 24:+1.97, 25:+0.87, 26:+1.81),
      RAW_BAR [PA|AP] (n=75, oW=60.0%, oo=+1.33%, oP=2.11, all=+0.65%, aW=56.0%, aP=1.56, ex=+0.49%),
      WD_FUT/RAW_BR/NND/L2Y/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 10/11 [PA|AP] (NO_MJ [--]),
      PLAT_CD5=22/27 PA / 22/27 AP,
      3/3 controls crushed (INV_L -1.91% tCl=-3.91, PF_HI +0.20%, NO_PF +0.03% ex=-0.40%),
      OV_EX=0.350 (28/80), UQ_DIR=52 [PA|AP] (+1.56%, oW=61.9%, oo=+2.87%, oP=5.30, ex=+0.47%, sh+=0.190),
      TQBR_MUTUAL_OVERLAP=0 vs amiz30 and alt15.
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    rng20 = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rng20) / 20.0
    if r20 <= 1e-12:
        return None
    rc_ratio = (sum(rng20[-5:]) / 5.0) / r20
    if rc_ratio > 0.90:
        return None
    up_frac = sum(1 for j in range(len(wb) - 20, len(wb)) if wb[j].close > wb[j - 1].close) / 20.0
    if up_frac > 0.30:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_pf20_le30_dry80_rc90_shoot_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Слабость роста 20д (доля плюсов {up_frac * 100:.0f}% ≤ 30%) и сжатие диапазона ({rc_ratio:.2f} ≤ 0.90)",
            f"сухая падающая звезда ({last.volume / avg_vol:.2f}× ≤ 0.80× avg20, TQBR, шорт)",
        ),
    )


def detect_swing_alt15_ge65_hv09_cc90_ib_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red inside bar (vol >= 0.90x) during a high sign-alternation (alt15 >= 0.65) CLV-coiled TQBR regime.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 92 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=32(o13), tr=+1.12%, oW=69.2%, oo=+1.30%, oP=2.08, all=+1.19%, aW=68.8%, aP=2.68,
      ex=+0.38%, H=(+1.32,+1.07), tCl=+2.34, sh+=0.145, T=26 (23:-0.53, 24:+2.10, 25:+1.51, 26:+0.66),
      WD_FUT/NND/NO_MJ/L2Y/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 11/11 [PA|AP],
      PLAT_CD5=13/27 PA / 12/27 AP,
      3/3 controls crushed (INV_L -1.91% tCl=-4.05, ALT_LO +0.23% ex=-0.28%, NO_ALT +0.14% ex=-0.45%),
      OV_EX=0.188 (6/32), UQ_DIR=26 [PA|AP] (+0.97%, oW=63.6%, oo=+0.89%, oP=1.62, aP=2.23, sh+=0.193),
      PORT50 SR 1.683->1.688 (+0.005), DD -98.7%->-98.6% (+0.1pp).
      Caveat: RAW_BAR [--] (weekend bars).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0:
        return None
    if not (last.high < prev.high and last.low > prev.low and last.close < last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    clv20 = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in wb[-20:]
    ]
    sd20 = _pop_std(clv20)
    if sd20 <= 1e-12:
        return None
    cc_ratio = _pop_std(clv20[-5:]) / sd20
    if cc_ratio > 0.90:
        return None
    signs: list[int] = []
    for j in range(len(wb) - 15, len(wb)):
        if wb[j].close > wb[j - 1].close:
            signs.append(1)
        elif wb[j].close < wb[j - 1].close:
            signs.append(-1)
    if len(signs) < 8:
        return None
    alt_rate = sum(1 for k in range(1, len(signs)) if signs[k] != signs[k - 1]) / (len(signs) - 1)
    if alt_rate < 0.65:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_alt15_ge65_hv09_cc90_ib_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Пилообразный режим 15д (смена знака {alt_rate * 100:.0f}% ≥ 65%) и сжатие CLV ({cc_ratio:.2f} ≤ 0.90)",
            f"красный внутренний бар на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_sr20_p75_out_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a green outside bar during a Spearman rho(20) >= +0.75 crypto uptrend.

    Pure stdlib 2-factor crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, no vol/comp filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 92 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=37(o15), tr=+2.63%, oW=66.7%, oo=+1.44%, oP=2.41, all=+2.15%, aW=70.3%, aP=2.44,
      H=(+2.56,+1.75), tCl=+2.93, shc=0.270, sh+=0.248, T=5 (24:+2.56, 25:+2.88, 26:+0.93),
      RAWCD0/NND/NO_MAR/EX_T2D/CD3/CD7/HZ3/HZ7/HZ10 ALL 10/10 [PA|AP],
      LOO_PA=5/5, PLAT_CD5=8/9 PA / 7/9 AP,
      3/3 controls crushed (INV_S -1.88% tCl=-3.32, SR_NEG -0.57%, NO_SR -0.18%),
      OV_EX=0.243 (9/37), UQ_DIR=28 [PA|AP] (+1.74%, oW=58.3%, oo=+0.68%, oP=1.54, aP=2.22, sh+=0.376),
      PORT50 SR 2.365->2.514 (+0.148), OKX3_MUTUAL_OVERLAP=0.
      Cross-universe: OKXEQ +0.68% (kept crypto-only until #3 split), YFEQ +0.11%, TQBR +0.33%, SP2Y -0.28%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    prev = ws[-2]
    if last.high - last.low <= 0.0:
        return None
    if not (last.high > prev.high and last.low < prev.low and last.close > last.open):
        return None
    closes20 = [b.close for b in ws[-20:]]
    w = len(closes20)
    idx = sorted(range(w), key=lambda k: closes20[k])
    ranks = [0.0] * w
    p = 0
    while p < w:
        q = p
        while q + 1 < w and closes20[idx[q + 1]] == closes20[idx[p]]:
            q += 1
        avg_r = 0.5 * (p + q)
        for m in range(p, q + 1):
            ranks[idx[m]] = avg_r
        p = q + 1
    mt = 0.5 * (w - 1)
    num = sum((k - mt) * (ranks[k] - mt) for k in range(w))
    dt = math.sqrt(sum((k - mt) ** 2 for k in range(w)))
    dr = math.sqrt(sum((r - mt) ** 2 for r in ranks))
    if dt * dr <= 1e-12:
        return None
    srho20 = num / (dt * dr)
    if srho20 < 0.75:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_sr20_p75_out_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ранговый тренд вверх 20д (Spearman ρ₂₀ = {srho20:+.2f} ≥ +0.75)",
            "зелёный внешний бар без фильтра объёма (крипто 24/7, лонг)",
        ),
    )


def detect_swing_rz25_p12_dry95_doji25_r3n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry 3d-pullback doji during an alternating Wald-Wolfowitz runs_z(25) >= +1.20 crypto regime.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 92 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=34(o14), tr=+1.27%, oW=71.4%, oo=+2.93%, oP=5.59, all=+1.95%, aW=67.6%, aP=2.78,
      H=(+1.11,+2.80), tCl=+2.59, shc=0.324, sh+=0.332, T=5 (24:+0.96, 25:+2.96, 26:+2.50),
      RAWCD0/NND/NO_MAR/EX_T2D/CD3/CD7/HZ3 ALL 8/8 [PA|AP] (HZ7 [PA]),
      LOO_PA=5/5, PLAT_CD5=14/27 PA / 12/27 AP,
      3/3 controls crushed (INV_S -3.25% tCl=-4.58, RZ_NEG -0.37%, NO_RZ -0.38%),
      OV_EX=0.294 (10/34), UQ_DIR=24 [PA|AP] (+1.27%, oW=70.0%, oo=+1.50%, oP=3.16, sh+=0.381),
      PORT50 SR 2.365->2.406 (+0.041), DD -62.9%->-58.4% (+4.5pp), OKX3_MUTUAL_OVERLAP=0.
      CROSS_#3: OKXEQ -2.09%, YFEQ -1.09%, TQBR -0.60%, SP2Y -0.82%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 30:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if abs(last.close - last.open) / rng > 0.25 or last.close >= ws[-4].close:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    signs: list[int] = []
    for j in range(len(ws) - 25, len(ws)):
        if ws[j - 1].close <= 0.0:
            continue
        ret = ws[j].close / ws[j - 1].close - 1.0
        if ret > 0.0:
            signs.append(1)
        elif ret < 0.0:
            signs.append(-1)
    n_s = len(signs)
    if n_s < 8:
        return None
    n_pos = sum(1 for s in signs if s > 0)
    n_neg = n_s - n_pos
    if n_pos == 0 or n_neg == 0:
        return None
    runs = 1 + sum(1 for k in range(1, n_s) if signs[k] != signs[k - 1])
    exp_r = (2.0 * n_pos * n_neg) / n_s + 1.0
    var_r = (2.0 * n_pos * n_neg * (2.0 * n_pos * n_neg - n_s)) / (n_s * n_s * (n_s - 1))
    if var_r <= 1e-12:
        return None
    runs_z25 = (runs - exp_r) / math.sqrt(var_r)
    if runs_z25 < 1.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rz25_p12_dry95_doji25_r3n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Чередующийся режим 25д (runs_z₂₅ = {runs_z25:+.2f} ≥ +1.20) и объём {last.volume / avg_vol:.2f}× ≤ 0.95×",
            "доджи ≤25% после 3д отката (крипто 24/7, лонг)",
        ),
    )


def detect_swing_ami_ge125_dry95_bull_eng_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry bullish engulfing candle during a 5/20 Amihud illiquidity spike (>= 1.25x) in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 92 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=35(o14), tr=+0.83%, oW=92.9%, oo=+2.43%, oP=4.95, all=+1.47%, aW=71.4%, aP=2.33,
      H=(+1.14,+1.78), tCl=+1.90, shc=0.343, sh+=0.336, T=5 (24:+0.68, 25:+1.36, 26:+2.99),
      RAWCD0/NO_MAR/EX_T2D(+1.51%,oP=9.31)/CD3/CD7/HZ7/HZ10 ALL [PA|AP] (NND/HZ3 tr~-0.08%),
      LOO_PA=4/5, PLAT_CD5=5/9 PA / 5/9 AP,
      4/4 controls crushed (INV_S -2.45%, AMI_LO -0.69%, NO_AMI -0.08%, HV_VOL -0.18%),
      OV_EX=0.143 (5/35), UQ_DIR=30 [PA|AP] (+1.02%, oW=91.7%, oo=+2.10%, oP=3.92, sh+=0.334),
      PORT50 SR 2.365->2.457 (+0.092), OKX3_MUTUAL_OVERLAP=0.
      Cross-universe: OKXEQ +1.34% (kept crypto-only until #3 split), YFEQ -1.38%, TQBR -0.62%, SP2Y -0.59%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    prev = ws[-2]
    if last.high - last.low <= 0.0 or prev.high - prev.low <= 0.0:
        return None
    if not (prev.close < prev.open and last.close > last.open and last.open <= prev.close and last.close >= prev.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    ami20: list[float] = []
    ami5: list[float] = []
    for j in range(len(ws) - 20, len(ws)):
        p_c = ws[j - 1].close
        c_c = ws[j].close
        dvol = c_c * ws[j].volume
        if p_c > 0.0 and dvol > 0.0:
            val = abs(c_c / p_c - 1.0) / dvol
            ami20.append(val)
            if j >= len(ws) - 5:
                ami5.append(val)
    if len(ami20) < 12 or len(ami5) < 3:
        return None
    m20 = sum(ami20) / len(ami20)
    if m20 <= 0.0:
        return None
    ami_ratio = (sum(ami5) / len(ami5)) / m20
    if ami_ratio < 1.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ami_ge125_dry95_bull_eng_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Рост неликвидности Amihud (5/20 = {ami_ratio:.2f}× ≥ 1.25×) и объём {last.volume / avg_vol:.2f}× ≤ 0.95×",
            "бычье поглощение (крипто 24/7, лонг)",
        ),
    )


def detect_swing_svi30_p25_hv09_rc90_hang_man_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a hanging-man candle under 30d signed volume imbalance (>= +0.25) and range compression on TQBR.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 93 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=30(o12), tr=+1.82%, oW=83.3%, oo=+2.36%, oP=4.91, all=+2.04%, aW=76.7%, aP=4.48,
      ex=+0.79%, H=(+2.45,+1.63), tCl=+3.75, sh+=0.138, T=22 (23:+2.20, 24:+1.28, 25:+2.41, 26:+2.03),
      AP730 [PA|AP] (n=22, WR=77.3%, +2.27%, PF=4.37, sh+=0.167),
      RAW_BR [PA|AP] (n=51, WR=66.7%, +1.30%, PF=2.54, ex=+0.30%, tCl=+2.46),
      WD_FUT/RAW_BR/NND/NO_MJ/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10/AP730 ALL 12/12 [PA|AP],
      PLAT_CD5=22/27 PA / 22/27 AP,
      3/3 controls crushed (INV_L -2.15%, SVI_N -1.46%, NO_SVI +0.28% ex=-0.20%),
      OV_EX=0.367 (11/30), UQ_DIR=19 [PA|AP] (+0.97%, oW=75.0%, oo=+1.64%, oP=2.80, ex=+0.30%),
      PORT50 SR 1.683->1.693 (+0.009), DD -97.4%->-96.6% (+0.8pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 35:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lower_wick = (min(last.open, last.close) - last.low) / rng
    body_frac = abs(last.close - last.open) / rng
    if not (lower_wick >= 0.50 and body_frac <= 0.35 and last.close > wb[-6].close):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    rng20 = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rng20) / 20.0
    if r20 <= 1e-12:
        return None
    rc_ratio = (sum(rng20[-5:]) / 5.0) / r20
    if rc_ratio > 0.90:
        return None
    sv_sum = 0.0
    vol_sum = 0.0
    for j in range(len(wb) - 30, len(wb)):
        vol = wb[j].volume
        vol_sum += vol
        if wb[j].close > wb[j - 1].close:
            sv_sum += vol
        elif wb[j].close < wb[j - 1].close:
            sv_sum -= vol
    if vol_sum <= 1e-12:
        return None
    svi30 = sv_sum / vol_sum
    if svi30 < 0.25:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svi30_p25_hv09_rc90_hang_man_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Истощение покупок 30д (SVI₃₀ = {svi30:+.2f} ≥ +0.25) и сжатие диапазона (5/20 = {rc_ratio:.2f} ≤ 0.90)",
            f"повешенный после 5д роста на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_amir20_ge120_cc90_piercing_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a Piercing Line under a 5/20 Amihud illiquidity spike (>= 1.20x) and CLV compression on TQBR.

    Pure stdlib ``_TQBR`` LONG setup (weekday geometry, no volume filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 93 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=26(o11), tr=+2.27%, oW=72.7%, oo=+2.05%, oP=5.60, all=+2.18%, aW=76.9%, aP=5.26,
      ex=+0.47%, H=(+2.09,+2.27), tCl=+2.64, sh+=0.189, T=21 (24:+1.89, 25:+2.01, 26:+2.63),
      AP730 [PA|AP] (n=16, WR=81.2%, +2.36%, PF=8.70, sh+=0.310),
      RAW_BR [PA|AP] (n=60, WR=56.7%, +0.61%, PF=1.61, ex=+0.23%, tCl=+1.35),
      PLAT_CD5=21/27 PA / 16/27 AP,
      4/4 controls crushed (INV_S -2.53%, AMI_LO -0.35%, NO_AMI -0.28%, NO_CC -0.05%),
      OV_EX=0.308 (8/26), UQ_DIR=18 [PA|AP] (+1.74%, WR=77.8%, PF=4.79),
      PORT50 SR -0.042->+0.108 (+0.150), DD -87.4%->-79.2% (+8.2pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    prev = wb[-2]
    if last.high - last.low <= 0.0 or prev.high - prev.low <= 0.0:
        return None
    mid_prev = (prev.open + prev.close) / 2.0
    if not (
        prev.close < prev.open
        and last.close > last.open
        and last.open < prev.close
        and last.close > mid_prev
        and last.close < prev.open
    ):
        return None
    clvs: list[float] = []
    for b in wb[-20:]:
        r = b.high - b.low
        clvs.append(((b.close - b.low) - (b.high - b.close)) / r if r > 0.0 else 0.0)
    sd20 = _pop_std(clvs)
    if sd20 <= 1e-12:
        return None
    cc_ratio = _pop_std(clvs[-5:]) / sd20
    if cc_ratio > 0.90:
        return None
    ami20: list[float] = []
    ami5: list[float] = []
    for j in range(len(wb) - 20, len(wb)):
        p_c = wb[j - 1].close
        c_c = wb[j].close
        dvol = c_c * wb[j].volume
        if p_c > 0.0 and dvol > 0.0:
            val = abs(c_c / p_c - 1.0) / dvol
            ami20.append(val)
            if j >= len(wb) - 5:
                ami5.append(val)
    if len(ami20) < 12 or len(ami5) < 3:
        return None
    m20 = sum(ami20) / len(ami20)
    if m20 <= 0.0:
        return None
    ami_ratio = (sum(ami5) / len(ami5)) / m20
    if ami_ratio < 1.20:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_amir20_ge120_cc90_piercing_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Всплеск неликвидности Amihud (5/20 = {ami_ratio:.2f}× ≥ 1.20×) и сжатие CLV (5/20 = {cc_ratio:.2f} ≤ 0.90)",
            "просвет в облаках (TQBR, лонг)",
        ),
    )


def detect_swing_amir20_ge135_hv09_rc90_doji25_r3p_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a 3d-rally doji under a 5/20 Amihud spike (>= 1.35x) and range compression on TQBR.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 93 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=26(o11), tr=+0.36%, oW=90.9%, oo=+4.05%, oP=23.46, all=+1.92%, aW=73.1%, aP=4.05,
      ex=+1.19%, H=(+0.40,+3.44), tCl=+1.89, sh+=0.162, T=20 (24:+1.15, 25:+0.08, 26:+2.49),
      AP730 [PA|AP] (n=24, WR=75.0%, +1.99%, PF=4.44, ex=+1.45%, sh+=0.174),
      RAW_BR [PA|AP] (n=188, WR=59.0%, +0.92%, PF=1.92, tCl=+2.18),
      PLAT_CD5=21/27 PA / 19/27 AP,
      3/3 controls crushed (INV_L -1.99%, AMI_LO -0.14%, NO_AMI -0.07%),
      OV_EX=0.346 (9/26), UQ_DIR=17 [PA|AP] (+2.52%, oW=85.7%, oo=+5.11%, oP=52.59, ex=+0.74%),
      PORT50 SR 1.683->1.686 (+0.003).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if abs(last.close - last.open) / rng > 0.25 or last.close <= wb[-4].close:
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    rng20 = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rng20) / 20.0
    if r20 <= 1e-12:
        return None
    rc_ratio = (sum(rng20[-5:]) / 5.0) / r20
    if rc_ratio > 0.90:
        return None
    ami20: list[float] = []
    ami5: list[float] = []
    for j in range(len(wb) - 20, len(wb)):
        p_c = wb[j - 1].close
        c_c = wb[j].close
        dvol = c_c * wb[j].volume
        if p_c > 0.0 and dvol > 0.0:
            val = abs(c_c / p_c - 1.0) / dvol
            ami20.append(val)
            if j >= len(wb) - 5:
                ami5.append(val)
    if len(ami20) < 12 or len(ami5) < 3:
        return None
    m20 = sum(ami20) / len(ami20)
    if m20 <= 0.0:
        return None
    ami_ratio = (sum(ami5) / len(ami5)) / m20
    if ami_ratio < 1.35:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_amir20_ge135_hv09_rc90_doji25_r3p_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Рост неликвидности Amihud (5/20 = {ami_ratio:.2f}× ≥ 1.35×) и сжатие диапазона (5/20 = {rc_ratio:.2f} ≤ 0.90)",
            f"доджи ≤25% после 3д роста на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_wka15_ge08_dry95_rc90_red_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry red->green reversal with upper-wick asymmetry (mean(uw-lw, 15d) >= +0.08) and range compression.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 93 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=40(o16), tr=+2.45%, oW=62.5%, oo=+1.64%, oP=2.06, all=+2.13%, aW=70.0%, aP=2.66,
      H=(+2.03,+2.22), tCl=+1.79, shc=0.350, sh+=0.289, T=5 (24:+1.35, 25:+3.20, 26:+1.32),
      AP730 [PA|AP] (n=26, WR=73.1%, +2.55%, PF=2.98, sh+=0.358),
      CD0/CD3/CD7/HZ3/HZ7/HZ10/NND/NO_MAR/EX_T2D ALL 10/10 [PA|AP],
      LOO_PA=5/5, PLAT_CD5=13/27 PA / 11/27 AP,
      3/3 controls crushed (INV_S -2.43%, WKA_NEG -2.25%, NO_RC oo=-0.43%),
      OV_EX=0.250 (10/40), UQ_DIR=30 [PA|AP] (+2.06%, oW=66.7%, oo=+1.90%, oP=2.22, sh+=0.350),
      PORT50 SR 2.638->2.718 (+0.080), OKX3_MUTUAL_OVERLAP=0.
      CROSS_#3: OKXEQ -0.36%, YFEQ -1.20%, TQBR -0.14%, SP2Y -0.51%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    prev = ws[-2]
    if last.high - last.low <= 0.0 or prev.high - prev.low <= 0.0:
        return None
    if not (prev.close < prev.open and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    rng20 = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rng20) / 20.0
    if r20 <= 1e-12:
        return None
    rc_ratio = (sum(rng20[-5:]) / 5.0) / r20
    if rc_ratio > 0.90:
        return None
    wka_vals: list[float] = []
    for b in ws[-15:]:
        r = b.high - b.low
        if r > 0.0:
            uw = (b.high - max(b.open, b.close)) / r
            lw = (min(b.open, b.close) - b.low) / r
            wka_vals.append(uw - lw)
        else:
            wka_vals.append(0.0)
    wka15 = sum(wka_vals) / len(wka_vals)
    if wka15 < 0.08:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_wka15_ge08_dry95_rc90_red_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Асимметрия теней 15д (uw−lw = {wka15:+.2f} ≥ +0.08), сжатие диапазона {rc_ratio:.2f} ≤ 0.90",
            f"сухой разворот красная→зелёная ({last.volume / avg_vol:.2f}× ≤ 0.95×, крипто 24/7, лонг)",
        ),
    )


def detect_swing_rz30_p08_dry95_evstar_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry Evening Star during an alternating Wald-Wolfowitz runs_z(30) >= +0.80 crypto regime.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 93 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=23(o10), tr=+1.46%, oW=70.0%, oo=+2.78%, oP=3.28, all=+2.03%, aW=65.2%, aP=2.85,
      H=(+1.48,+2.54), tCl=+2.30, shc=0.304, sh+=0.282, T=5 (24:+1.47, 25:+2.24, 26:+2.41),
      AP730 [PA|AP] (n=15, WR=66.7%, +2.33%, PF=2.98, sh+=0.334),
      CD0/CD3/CD7/HZ3/HZ7/HZ10/NO_MAR/EX_T2D ALL 9/9 [PA|AP],
      LOO_PA=5/5, PLAT_CD5=19/27 PA / 15/27 AP,
      OV_EX=0.348 (8/23), UQ_DIR=15 [PA|AP] (+2.21%, oW=66.7%, oo=+3.52%, oP=3.47, sh+=0.353),
      PORT50 SR 2.748->2.808 (+0.060), DD -114.8%->-105.9% (+8.9pp), OKX3_MUTUAL_OVERLAP=0.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 35:
        return None
    last = ws[-1]
    mid = ws[-2]
    b0 = ws[-3]
    r_mid = mid.high - mid.low
    if last.high - last.low <= 0.0 or r_mid <= 0.0 or b0.high - b0.low <= 0.0:
        return None
    if not (
        b0.close > b0.open
        and abs(mid.close - mid.open) / r_mid <= 0.30
        and last.close < last.open
        and last.close < (b0.open + b0.close) / 2.0
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    signs: list[int] = []
    for j in range(len(ws) - 30, len(ws)):
        if ws[j - 1].close <= 0.0:
            continue
        ret = ws[j].close / ws[j - 1].close - 1.0
        if ret > 0.0:
            signs.append(1)
        elif ret < 0.0:
            signs.append(-1)
    n_s = len(signs)
    if n_s < 8:
        return None
    n_pos = sum(1 for s in signs if s > 0)
    n_neg = n_s - n_pos
    if n_pos == 0 or n_neg == 0:
        return None
    runs = 1 + sum(1 for k in range(1, n_s) if signs[k] != signs[k - 1])
    exp_r = (2.0 * n_pos * n_neg) / n_s + 1.0
    var_r = (2.0 * n_pos * n_neg * (2.0 * n_pos * n_neg - n_s)) / (n_s * n_s * (n_s - 1))
    if var_r <= 1e-12:
        return None
    runs_z30 = (runs - exp_r) / math.sqrt(var_r)
    if runs_z30 < 0.80:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rz30_p08_dry95_evstar_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Чередующийся режим 30д (runs_z₃₀ = {runs_z30:+.2f} ≥ +0.80) и объём {last.volume / avg_vol:.2f}× ≤ 0.95×",
            "вечерняя звезда (крипто 24/7, шорт)",
        ),
    )


def detect_swing_srngi15_m20_dry95_hammer_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry hammer candle under negative 15d signed range imbalance (<= -0.20) in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 93 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=31(o13), tr=+2.31%, oW=61.5%, oo=+1.25%, oP=3.04, all=+1.87%, aW=67.7%, aP=2.45,
      H=(+1.32,+2.38), tCl=+1.55, shc=0.290, sh+=0.341, T=5 (24:+2.18, 25:+1.73, 26:+1.69),
      AP730 [PA|AP] (n=21, WR=66.7%, +1.72%, PF=2.62, sh+=0.293),
      CD0/CD3/CD7/HZ3/HZ7/NND/NO_MAR/EX_T2D ALL [PA|AP] (HZ10 [PA]),
      LOO_PA=5/5, PLAT_CD5=9/27 PA / 9/27 AP,
      3/3 controls crushed (INV_S -2.34%, NO_SRN -0.38%, HV_VOL +0.03%),
      OV_EX=0.032 (1/31), UQ_DIR=30 [PA|AP] (+1.86%, oW=58.3%, oo=+1.24%, oP=2.86, sh+=0.348),
      PORT50 SR 2.638->2.687 (+0.049), OKX3_MUTUAL_OVERLAP=0.
      CROSS_#3: OKXEQ -0.10%, TQBR -0.98%, SP2Y -1.14% (YFEQ +1.69%).
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    uw = (last.high - max(last.open, last.close)) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and uw <= 0.20 and last.close < ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    sr_sum = 0.0
    tot_rng = 0.0
    for j in range(len(ws) - 15, len(ws)):
        r = ws[j].high - ws[j].low
        tot_rng += r
        if ws[j].close > ws[j - 1].close:
            sr_sum += r
        elif ws[j].close < ws[j - 1].close:
            sr_sum -= r
    if tot_rng <= 1e-12:
        return None
    srngi15 = sr_sum / tot_rng
    if srngi15 > -0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_srngi15_m20_dry95_hammer_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес медвежьих диапазонов 15д (srngi₁₅ = {srngi15:+.2f} ≤ −0.20) и объём {last.volume / avg_vol:.2f}× ≤ 0.95×",
            "сухой молот после 5д спада (крипто 24/7, лонг)",
        ),
    )


def _pearson_ret_logvol_corr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return Pearson correlation between 1d % returns and log1p(volume) over ``window`` bars."""
    if len(bars) < window + 1 or window < 8:
        return None
    start = len(bars) - window
    rets: list[float] = []
    lvols: list[float] = []
    for j in range(start, len(bars)):
        prev_c = bars[j - 1].close
        r1 = (bars[j].close / prev_c - 1.0) * 100.0 if prev_c > 0.0 else 0.0
        rets.append(r1)
        lvols.append(math.log1p(max(0.0, bars[j].volume)))
    mx = sum(rets) / window
    my = sum(lvols) / window
    num = 0.0
    dx = 0.0
    dy = 0.0
    for a, b in zip(rets, lvols):
        xa = a - mx
        yb = b - my
        num += xa * yb
        dx += xa * xa
        dy += yb * yb
    denom = math.sqrt(dx * dy)
    if denom <= 1e-12:
        return None
    return num / denom


def detect_swing_rvc15_m45_dry85_rc90_2grn_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry green-green-red reversal under negative 15d return-volume correlation on TQBR.

    Pure stdlib ``_TQBR`` SHORT setup (Campbell-Grossman-Wang 1993 return-volume reversal,
    weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 94 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=73(o30), tr=+1.51%, oW=76.7%, oo=+1.49%, oP=4.28, all=+1.50%, aW=72.6%, aP=3.57,
      ex=+0.45%, H=(+1.46,+1.54), tCl=+4.09, sh+=0.077, T=38 (23:+2.32, 24:+1.63, 25:+1.54, 26:+1.15),
      AP730 [PA|AP] (n=48, WR=70.8%, +1.40%, PF=3.59, ex=+0.60%, tCl=+3.05, sh+=0.089),
      WD_FUT/NND/NO_MJ/EX_T2T/CD3/CD7/HZ3/HZ7 ALL [PA|AP], PLAT_CD5=17/27 PA / 15/27 AP,
      4/4 controls crushed (INV_L -2.07% tCl=-5.49, RVC_POS +0.11%, NO_RVC +0.04%, NO_RC +0.90%),
      OV_EX=0.384 (28/73), UQ_DIR=45 [PA|AP] (+1.23%, oW=77.8%, oo=+1.68%, oP=6.13, 4/4y>+0.73%),
      PORT50 SR 1.696->1.704 (+0.008), DD -96.6%->-96.0% (+0.6pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    b2, b1, last = wb[-3], wb[-2], wb[-1]
    if not (b2.close > b2.open and b1.close > b1.open and last.close < last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    rng20 = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rng20) / 20.0
    if r20 <= 1e-12:
        return None
    rc_ratio = (sum(rng20[-5:]) / 5.0) / r20
    if rc_ratio > 0.90:
        return None
    rvc15 = _pearson_ret_logvol_corr(wb, 15)
    if rvc15 is None or rvc15 > -0.45:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rvc15_m45_dry85_rc90_2grn_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Корреляция доходность–объём 15д (rvc₁₅ = {rvc15:+.2f} ≤ −0.45) и сжатие диапазона (5/20 = {rc_ratio:.2f} ≤ 0.90)",
            f"сухой разворот 2 зелёные→красная на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, шорт)",
        ),
    )


def detect_swing_rvc15_m45_hv09_rc90_2red_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a high-volume red-red-green reversal under negative 15d return-volume correlation on TQBR.

    Pure stdlib ``_TQBR`` LONG setup (zero-overlap capitulation reversal, weekday geometry,
    zero EMA/SMA(50)/VoV/TTM).

    Iter 94 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=30(o12), tr=+1.48%, oW=66.7%, oo=+3.93%, oP=9.48, all=+2.46%, aW=60.0%, aP=4.55,
      ex=+0.52%, H=(+1.92,+3.00), tCl=+2.33, sh+=0.197, T=25 (23:+0.94, 24:+3.54, 25:+0.80, 26:+3.00),
      AP730 [PA|AP] (n=21, WR=57.1%, +2.37%, PF=4.14, ex=+0.46%, sh+=0.284),
      WD_FUT/NND/NO_MJ/EX_T2T/CD3/CD7/HZ3/HZ10 ALL [PA|AP], PLAT_CD5=9/27 PA / 5/27 AP,
      4/4 controls crushed (INV_S -2.58%, RVC_POS +0.34% ex=-0.18%, NO_RVC -0.11%, NO_RC -0.65%),
      OV_EX=0.000 (0/30), UQ_DIR=30 [PA|AP] (+2.46%, oP=9.48),
      PORT50 SR 0.111->0.197 (+0.086), DD -79.2%->-78.1% (+1.2pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    b2, b1, last = wb[-3], wb[-2], wb[-1]
    if not (b2.close < b2.open and b1.close < b1.open and last.close > last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    rng20 = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rng20) / 20.0
    if r20 <= 1e-12:
        return None
    rc_ratio = (sum(rng20[-5:]) / 5.0) / r20
    if rc_ratio > 0.90:
        return None
    rvc15 = _pearson_ret_logvol_corr(wb, 15)
    if rvc15 is None or rvc15 > -0.45:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rvc15_m45_hv09_rc90_2red_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Корреляция доходность–объём 15д (rvc₁₅ = {rvc15:+.2f} ≤ −0.45) и сжатие диапазона (5/20 = {rc_ratio:.2f} ≤ 0.90)",
            f"разворот 2 красные→зелёная на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, лонг)",
        ),
    )


def detect_swing_svi30_p35_bf90_ib_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a green inside bar under 30d positive signed volume imbalance (>= +0.35) and body coil on TQBR.

    Pure stdlib 2-factor ``_TQBR`` LONG setup (no volume filter, weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 94 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=68(o28), tr=+0.99%, oW=60.7%, oo=+1.18%, oP=1.91, all=+1.07%, aW=61.8%, aP=1.89,
      ex=+0.65%, H=(+0.94,+1.20), tCl=+1.91, sh+=0.177, T=35 (24:+0.81, 25:+0.84, 26:+1.30),
      AP730 [PA|AP] (n=52, WR=61.5%, +1.15%, PF=2.03, ex=+0.53%, tCl=+1.73, sh+=0.233),
      WD_FUT/NND/NO_MJ/EX_T2T/CD3/CD7/HZ7/HZ10 ALL [PA|AP], PLAT_CD5=11/27 PA / 6/27 AP,
      4/4 controls crushed (INV_S -1.27%, SVI_N -0.77%, NO_SVI -0.24%, NO_BF +0.18%),
      OV_EX=0.029 (2/68), UQ_DIR=66 [PA|AP] (+1.07%, oP=1.86, ex=+0.65%).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 35:
        return None
    prev, last = wb[-2], wb[-1]
    if not (last.high < prev.high and last.low > prev.low and last.close > last.open):
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in wb[-20:]
    ]
    bf20 = sum(bfs) / 20.0
    if bf20 <= 1e-12:
        return None
    bfc_ratio = (sum(bfs[-5:]) / 5.0) / bf20
    if bfc_ratio > 0.90:
        return None
    sv_sum = 0.0
    vol_sum = 0.0
    for j in range(len(wb) - 30, len(wb)):
        vol = wb[j].volume
        vol_sum += vol
        if wb[j].close > wb[j - 1].close:
            sv_sum += vol
        elif wb[j].close < wb[j - 1].close:
            sv_sum -= vol
    if vol_sum <= 1e-12:
        return None
    svi30 = sv_sum / vol_sum
    if svi30 < 0.35:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svi30_p35_bf90_ib_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Приток покупок 30д (SVI₃₀ = {svi30:+.2f} ≥ +0.35) и сжатие тел (5/20 = {bfc_ratio:.2f} ≤ 0.90)",
            "зелёный внутренний бар без фильтра объёма (TQBR, лонг)",
        ),
    )


def detect_swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry doji after 3d rally under 25d negative wick asymmetry (<= -0.08) and body coil in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 94 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=28(o12), tr=+0.63%, oW=91.7%, oo=+4.20%, oP=20.40, all=+2.16%, aW=67.9%, aP=2.75,
      H=(+1.44,+2.88), tCl=+2.11, shc=0.286, sh+=0.401, T=5 (24:+0.32, 25:+1.81, 26:+4.89),
      AP730 [PA|AP] (n=16, oW=100.0%, +3.54%, PF=5.49, sh+=0.288),
      CD3/CD7/HZ3/HZ7/HZ10/NND/NO_MAR/EX_T2D ALL [PA|AP] (CD0 [PA]), LOO_PA=4/5, PLAT=8/27 PA / 7/27 AP,
      4/4 controls crushed (INV_L -2.97%, WKA_POS NONE, NO_WKA +0.25% [--], NO_BF +0.61%),
      OV_EX=0.393 (11/28), UQ_DIR=17 [PA] (+1.37%, oo=+0.71%, oP=1.39),
      PORT50 SR 2.808->2.835 (+0.027). CROSS_#3: OKXEQ -2.12%, TQBR -0.11%, SP2Y -0.16%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 30:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf = abs(last.close - last.open) / rng
    if not (bf <= 0.25 and last.close > ws[-4].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in ws[-20:]
    ]
    bf20 = sum(bfs) / 20.0
    if bf20 <= 1e-12:
        return None
    bfc_ratio = (sum(bfs[-5:]) / 5.0) / bf20
    if bfc_ratio > 0.90:
        return None
    wka_sum = 0.0
    for b in ws[-25:]:
        r = b.high - b.low
        if r > 0.0:
            uw = (b.high - max(b.open, b.close)) / r
            lw = (min(b.open, b.close) - b.low) / r
            wka_sum += uw - lw
    wka25 = wka_sum / 25.0
    if wka25 > -0.08:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес нижних теней 25д (uw−lw = {wka25:+.2f} ≤ −0.08) и сжатие тел (5/20 = {bfc_ratio:.2f} ≤ 0.90)",
            f"сухой доджи ≤25% после 3д роста на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_srngi15_p15_hv10_maru_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume red marubozu under positive 15d signed range imbalance (>= +0.15) in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 94 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=28(o12), tr=+1.21%, oW=66.7%, oo=+2.48%, oP=9.85, all=+1.75%, aW=67.9%, aP=2.30,
      H=(+0.93,+2.57), tCl=+1.11, shc=0.250, sh+=0.325, T=5 (24:+0.34, 25:+3.22, 26:+1.71),
      AP730 [PA|AP] (n=19, WR=73.7%, +2.42%, PF=7.76, tCl=+2.89, sh+=0.351),
      CD0/CD3/CD7/HZ7/HZ10/NND/NO_MAR/EX_T2D ALL [PA|AP] (HZ3 [PA]),
      LOO_PA=4/5, PLAT_CD5=20/27 PA / 19/27 AP,
      3/3 controls crushed (INV_L -2.36%, SRN_NEG +0.12%, NO_SRN +0.62% [--]),
      OV_EX=0.393 (11/28), UQ_DIR=17 [PA] (+1.06%, oo=+1.53%, oP=4.62),
      PORT50 SR 2.808->2.827 (+0.019). CROSS_#3: OKXEQ -0.51%, YFEQ -2.06%, TQBR -0.75%, SP2Y -0.40%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf = abs(last.close - last.open) / rng
    if not (last.close < last.open and bf >= 0.70):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    sr_sum = 0.0
    tot_rng = 0.0
    for j in range(len(ws) - 15, len(ws)):
        r = ws[j].high - ws[j].low
        tot_rng += r
        if ws[j].close > ws[j - 1].close:
            sr_sum += r
        elif ws[j].close < ws[j - 1].close:
            sr_sum -= r
    if tot_rng <= 1e-12:
        return None
    srngi15 = sr_sum / tot_rng
    if srngi15 < 0.15:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_srngi15_p15_hv10_maru_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес бычьих диапазонов 15д (srngi₁₅ = {srngi15:+.2f} ≥ +0.15)",
            f"красный марубозу (тело {bf:.0%}) на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_wka15_p06_hv09_doji25_r3n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a doji after 3d pullback under 15d positive wick asymmetry (>= +0.06) and vol >= 0.90x in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 94 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=43(o18), tr=+3.25%, oW=61.1%, oo=+1.32%, oP=2.12, all=+2.44%, aW=65.1%, aP=2.79,
      H=(+4.30,+0.67), tCl=+1.98, shc=0.302, sh+=0.328, T=5 (24:+5.76, 25:+0.67, 26:+1.30),
      AP730 [PA|AP] (n=30, WR=60.0%, +1.01%, PF=1.63, sh+=0.395),
      CD0/CD3/CD7/HZ7/HZ10/NND/NO_MAR/EX_T2D ALL [PA|AP] (HZ3 [--]),
      LOO_PA=4/5, PLAT_CD5=19/27 PA / 9/27 AP,
      3/3 controls crushed (INV_S -2.59%, WKA_NEG -1.02%, NO_WKA -0.38%),
      OV_EX=0.349 (15/43), UQ_DIR=28 [PA] (+1.56%, oW=58.3%, oo=+1.08%, oP=1.83).
      CROSS_#3: OKXEQ -1.55%, YFEQ -1.58%, TQBR -0.83%, SP2Y -0.63%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf = abs(last.close - last.open) / rng
    if not (bf <= 0.25 and last.close < ws[-4].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    wka_sum = 0.0
    for b in ws[-15:]:
        r = b.high - b.low
        if r > 0.0:
            uw = (b.high - max(b.open, b.close)) / r
            lw = (min(b.open, b.close) - b.low) / r
            wka_sum += uw - lw
    wka15 = wka_sum / 15.0
    if wka15 < 0.06:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_wka15_p06_hv09_doji25_r3n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес верхних теней 15д (uw−lw = {wka15:+.2f} ≥ +0.06)",
            f"доджи ≤25% после 3д отката на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (крипто 24/7, лонг)",
        ),
    )


def _signed_body_imbalance(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return sum(close - open) / sum(|close - open|) over trailing ``window`` bars."""
    if len(bars) < window:
        return None
    sbd = 0.0
    abd = 0.0
    for b in bars[-window:]:
        diff = b.close - b.open
        sbd += diff
        abd += abs(diff)
    if abd <= 1e-12:
        return None
    return sbd / abd


def _semivariance_imbalance(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return (sum(r+^2) - sum(r-^2)) / (sum(r+^2) + sum(r-^2)) over trailing ``window`` bars."""
    if len(bars) < window + 1:
        return None
    psq = 0.0
    nsq = 0.0
    n = len(bars)
    for j in range(n - window, n):
        prev_c = bars[j - 1].close
        if prev_c <= 0.0:
            continue
        r = (bars[j].close / prev_c - 1.0) * 100.0
        if r > 0.0:
            psq += r * r
        elif r < 0.0:
            nsq += r * r
    denom = psq + nsq
    if denom <= 1e-12:
        return None
    return (psq - nsq) / denom


def _volume_weighted_clv(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return volume-weighted Close Location Value (Chaikin-style) over trailing ``window`` bars."""
    if len(bars) < window:
        return None
    num = 0.0
    vol_sum = 0.0
    for b in bars[-window:]:
        vol_sum += b.volume
        rng = b.high - b.low
        if rng > 0.0:
            clv = ((b.close - b.low) - (b.high - b.close)) / rng
            num += clv * b.volume
    if vol_sum <= 1e-12:
        return None
    return num / vol_sum


def _price_range_efficiency(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return |C_t - C_{t-w}| / sum(H - L) over trailing ``window`` bars."""
    if len(bars) < window + 1:
        return None
    rsum = sum(b.high - b.low for b in bars[-window:])
    if rsum <= 1e-12:
        return None
    return abs(bars[-1].close - bars[-window - 1].close) / rsum


def _clv_logvol_corr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return Pearson correlation between CLV and log1p(volume) over trailing ``window`` bars."""
    if window < 8 or len(bars) < window:
        return None
    tail = bars[-window:]
    xs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in tail
    ]
    ys = [math.log1p(max(0.0, b.volume)) for b in tail]
    mx = sum(xs) / window
    my = sum(ys) / window
    num = 0.0
    dx = 0.0
    dy = 0.0
    for a, b in zip(xs, ys, strict=True):
        xa = a - mx
        yb = b - my
        num += xa * yb
        dx += xa * xa
        dy += yb * yb
    denom = math.sqrt(dx * dy)
    if denom <= 1e-12:
        return None
    return num / denom


def _ulcer_asymmetry(closes: Sequence[float], window: int) -> float | None:
    """Return (UI_up - UI_dn) / (UI_up + UI_dn) over trailing ``window`` closes."""
    if window < 5 or len(closes) < window:
        return None
    cs = closes[-window:]
    if any(x <= 0.0 for x in cs):
        return None
    pk = cs[0]
    tr = cs[0]
    dd_sq = 0.0
    ru_sq = 0.0
    for x in cs:
        if x > pk:
            pk = x
        if x < tr:
            tr = x
        dd = (x - pk) / pk
        ru = (x - tr) / tr
        dd_sq += dd * dd
        ru_sq += ru * ru
    ui_dn = math.sqrt(dd_sq / window)
    ui_up = math.sqrt(ru_sq / window)
    denom = ui_up + ui_dn
    if denom <= 1e-12:
        return None
    return (ui_up - ui_dn) / denom


def _upside_downside_vol_ratio(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return RMS(positive returns) / RMS(negative returns) over trailing ``window`` bars."""
    if len(bars) < window + 1:
        return None
    up_sq = 0.0
    up_n = 0
    dn_sq = 0.0
    dn_n = 0
    n = len(bars)
    for j in range(n - window, n):
        prev_c = bars[j - 1].close
        if prev_c <= 0.0:
            continue
        r = (bars[j].close / prev_c - 1.0) * 100.0
        if r > 0.0:
            up_sq += r * r
            up_n += 1
        elif r < 0.0:
            dn_sq += r * r
            dn_n += 1
    if up_n < 4 or dn_n < 4:
        return None
    dn_rms = math.sqrt(dn_sq / dn_n)
    if dn_rms <= 1e-12:
        return None
    return math.sqrt(up_sq / up_n) / dn_rms


def _logvol_trend_slope(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return Pearson correlation of log1p(volume) with bar index over trailing ``window`` bars."""
    if window < 8 or len(bars) < window:
        return None
    ys = [math.log1p(max(0.0, b.volume)) for b in bars[-window:]]
    mx = (window - 1) / 2.0
    my = sum(ys) / window
    num = 0.0
    dx = 0.0
    dy = 0.0
    for k, y in enumerate(ys):
        xa = k - mx
        yb = y - my
        num += xa * yb
        dx += xa * xa
        dy += yb * yb
    denom = math.sqrt(dx * dy)
    return num / denom if denom > 1e-12 else None


def _clv_rms_asymmetry(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return (RMS(CLV+) - RMS(CLV-)) / (RMS(CLV+) + RMS(CLV-)) over trailing ``window`` bars."""
    if window < 8 or len(bars) < window:
        return None
    up_sq = 0.0
    dn_sq = 0.0
    for b in bars[-window:]:
        rng = b.high - b.low
        if rng <= 0.0:
            continue
        clv = ((b.close - b.low) - (b.high - b.close)) / rng
        if clv > 0.0:
            up_sq += clv * clv
        elif clv < 0.0:
            dn_sq += clv * clv
    up = math.sqrt(up_sq / window)
    dn = math.sqrt(dn_sq / window)
    denom = up + dn
    return (up - dn) / denom if denom > 1e-12 else None


def _volume_cv(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return population coefficient of variation (std/mean) of positive volumes over ``window`` bars."""
    if window < 8 or len(bars) < window:
        return None
    pos = [b.volume for b in bars[-window:] if b.volume > 0.0]
    if len(pos) < max(8, int(window * 0.7)):
        return None
    mu = sum(pos) / len(pos)
    if mu <= 1e-12:
        return None
    return _pop_std(pos) / mu


def _clv_lag1_autocorr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return lag-1 Pearson autocorrelation of CLV over trailing ``window`` bars."""
    if window < 10 or len(bars) < window:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in bars[-window:]
    ]
    xs = clvs[:-1]
    ys = clvs[1:]
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    num = dx = dy = 0.0
    for a, b_val in zip(xs, ys, strict=True):
        xa = a - mx
        yb = b_val - my
        num += xa * yb
        dx += xa * xa
        dy += yb * yb
    denom = math.sqrt(dx * dy)
    return num / denom if denom > 1e-12 else None


def _up_volume_share(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return fraction of trailing ``window`` volume traded on up-close (close > open) bars."""
    if window < 5 or len(bars) < window:
        return None
    tot = 0.0
    up = 0.0
    for b in bars[-window:]:
        if b.volume > 0.0:
            tot += b.volume
            if b.close > b.open:
                up += b.volume
    return (up / tot) if tot > 1e-12 else None


def detect_swing_rvc20_p55_dry80_gc85_ib_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry green inside bar under strong positive 20d return-volume correlation and gap compression.

    Pure stdlib ``_TQBR`` LONG setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 95 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=40(o16), tr=+0.64%, oW=75.0%, oo=+3.86%, oP=20.89, all=+1.93%, aW=70.0%, aP=4.01,
      ex=+1.30%, H=(+0.49,+3.37), tCl=+2.33, sh+=0.349, T=25 (24:+0.13, 25:+1.04, 26:+4.23),
      AP730 [PA|AP] (n=30, WR=70.0%, +2.53%, PF=6.20, ex=+1.86%, tCl=+2.54, sh+=0.367),
      WD_FUT/NND/NO_MJ/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL [PA|AP], PLAT_CD5=15/27 PA / 12/27 AP,
      3/3 controls crushed (INV_S -2.87% tCl=-3.94, RVC_N NONE, NO_RVC -0.02%),
      OV_EX=0.175 (7/40), UQ_DIR=33 [PA|AP] (+1.47%, oW=78.6%, oo=+2.50%, oP=13.01, sh+=0.170),
      PORT50 SR 0.192->0.326 (+0.134), DD -89.4%->-82.3% (+7.1pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    prev, last = wb[-2], wb[-1]
    if not (last.high < prev.high and last.low > prev.low and last.close > last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    n = len(wb)
    gaps: list[float] = []
    for j in range(n - 20, n):
        pc = wb[j - 1].close
        gaps.append(abs(wb[j].open - pc) / pc if pc > 0.0 else 0.0)
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12:
        return None
    gc_ratio = (sum(gaps[-5:]) / 5.0) / g20
    if gc_ratio > 0.85:
        return None
    rvc20 = _pearson_ret_logvol_corr(wb, 20)
    if rvc20 is None or rvc20 < 0.55:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rvc20_p55_dry80_gc85_ib_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Корреляция доходность–объём 20д (rvc₂₀ = {rvc20:+.2f} ≥ +0.55) и сжатие гэпов (5/20 = {gc_ratio:.2f} ≤ 0.85)",
            f"сухой зелёный внутренний бар на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, лонг)",
        ),
    )


def detect_swing_sbim25_p40_cc90_nr7_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a green NR7 bar under 25d positive signed-body imbalance and CLV compression on TQBR.

    Pure stdlib 2-factor ``_TQBR`` LONG setup (no volume filter, weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 95 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=47(o19), tr=+1.28%, oW=73.7%, oo=+2.10%, oP=8.83, all=+1.61%, aW=66.0%, aP=3.67,
      ex=+1.59%, H=(+0.70,+2.48), tCl=+3.36, sh+=0.141, T=29 (24:+1.03, 25:+1.44, 26:+2.20),
      AP730 [PA|AP] (n=33, WR=69.7%, +1.85%, PF=4.31, ex=+1.95%, tCl=+3.06, sh+=0.145),
      WD_FUT/NND/NO_MJ/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL [PA|AP], PLAT_CD5=10/27 PA / 7/27 AP,
      4/4 controls crushed (INV_S -2.10% tCl=-4.80, SB_N -0.45%, NO_SB -0.35%, NO_CC +0.34%),
      OV_EX=0.128 (6/47), UQ_DIR=41 [PA|AP] (+1.34%, oW=76.5%, oo=+2.04%, oP=8.50, ex=+1.15%),
      PORT50 SR 0.192->0.332 (+0.140), DD -89.4%->-70.2% (+19.1pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 26:
        return None
    last = wb[-1]
    if last.close <= last.open:
        return None
    last_rng = last.high - last.low
    prev_rngs = [b.high - b.low for b in wb[-7:-1]]
    if last_rng >= min(prev_rngs):
        return None
    clvs = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if (b.high - b.low) > 0.0 else 0.0
        for b in wb[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12:
        return None
    cc_ratio = _pop_std(clvs[-5:]) / s20
    if cc_ratio > 0.90:
        return None
    sbim25 = _signed_body_imbalance(wb, 25)
    if sbim25 is None or sbim25 < 0.40:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_sbim25_p40_cc90_nr7_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес бычьих тел 25д (sbim₂₅ = {sbim25:+.2f} ≥ +0.40) и сжатие CLV (5/20 = {cc_ratio:.2f} ≤ 0.90)",
            "зелёный NR7-бар (TQBR, лонг)",
        ),
    )


def detect_swing_svim20_m35_dry85_dc_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry dark cloud cover under negative 20d realized semivariance imbalance on TQBR.

    Pure stdlib 2-factor ``_TQBR`` SHORT setup (no compression filter, weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 95 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=143(o58), tr=+0.37%, oW=63.8%, oo=+1.60%, oP=2.92, all=+0.87%, aW=57.3%, aP=1.69,
      ex=+0.38%, H=(+0.53,+1.20), tCl=+2.77, sh+=0.100, T=54 (23:-1.09, 24:+0.94, 25:+0.56, 26:+1.51),
      AP730 [PA|AP] (n=83, WR=57.8%, +1.09%, PF=1.94, tCl=+2.47, sh+=0.164),
      WD_FUT/NND/NO_MJ/EX_T2T/CD3/CD7/HZ7/HZ10 ALL [PA|AP] (HZ3 [PA]), PLAT_CD5=25/27 PA / 18/27 AP,
      3/3 controls crushed (INV_L -1.33% tCl=-3.70, SV_P -0.05%, NO_SV +0.02%),
      OV_EX=0.413 (59/143), UQ_DIR=84 [PA|AP] (+1.13%, oW=64.7%, oo=+1.64%, oP=3.22, ex=+0.70%),
      PORT50 SR 1.704->1.716 (+0.012), DD -96.0%->-95.7% (+0.3pp).
    """
    iu = instrument_id.upper()
    if not bars or not iu.endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    prev, last = wb[-2], wb[-1]
    mid_prev = (prev.open + prev.close) / 2.0
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open > prev.close
        and last.close < mid_prev
        and last.close > prev.open
    ):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    svim20 = _semivariance_imbalance(wb, 20)
    if svim20 is None or svim20 > -0.35:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svim20_m35_dry85_dc_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес нисходящей семидисперсии 20д (svim₂₀ = {svim20:+.2f} ≤ −0.35)",
            f"сухая завеса тёмных облаков на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, шорт)",
        ),
    )


def detect_swing_udvr15_le80_bf90_ib_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red inside bar under downside-dominated 15d volatility ratio (<= 0.80) and body coil in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, no volume filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 95 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=29(o12), tr=+1.48%, oW=83.3%, oo=+5.50%, oP=13.52, all=+3.14%, aW=79.3%, aP=3.99,
      H=(+1.91,+4.29), tCl=+2.40, shc=0.276, sh+=0.358, T=5 (24:+2.08, 25:+0.81, 26:+5.50),
      AP730 [PA|AP] (n=20, WR=75.0%, +3.62%, PF=4.19, sh+=0.458),
      CD0/CD3/CD7/HZ3/HZ7/HZ10/NND/NO_MAR/EX_T2D ALL 10/10 [PA|AP],
      LOO_PA=5/5, PLAT_CD5=19/27 PA / 19/27 AP,
      4/4 controls crushed (INV_L -3.95% tCl=-4.01, UD_HI -1.14%, NO_UD aP=1.26, NO_BF tr=-0.67%),
      OV_EX=0.379 (11/29), PORT50 SR 2.854->2.888 (+0.035), DD -106.0%->-105.5% (+0.5pp).
      CROSS_#3: OKXEQ +0.42%, YFEQ -0.14%, TQBR +0.42%, SP2Y +0.08%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high < prev.high and last.low > prev.low and last.close < last.open):
        return None
    bfs = [
        abs(b.close - b.open) / (b.high - b.low) if (b.high - b.low) > 0.0 else 0.0
        for b in ws[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12:
        return None
    bf_ratio = (sum(bfs[-5:]) / 5.0) / b20
    if bf_ratio > 0.90:
        return None
    udvr15 = _upside_downside_vol_ratio(ws, 15)
    if udvr15 is None or udvr15 > 0.80:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_udvr15_le80_bf90_ib_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Доминирование волатильности падения 15д (UDVR₁₅ = {udvr15:.2f} ≤ 0.80) и сжатие тел (5/20 = {bf_ratio:.2f} ≤ 0.90)",
            "красный внутренний бар (крипто 24/7, шорт)",
        ),
    )


def detect_swing_vwclv15_m10_dry95_bull_eng_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry bullish engulfing under negative 15d volume-weighted CLV (<= -0.10) in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 95 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=25(o10), tr=+2.13%, oW=80.0%, oo=+1.67%, oP=4.09, all=+1.94%, aW=76.0%, aP=4.61,
      H=(+1.85,+2.03), tCl=+2.52, shc=0.280, sh+=0.339, T=5 (24:+0.77, 25:+3.37, 26:+2.03),
      AP730 [PA|AP] (n=18, WR=83.3%, +2.40%, PF=7.51, sh+=0.307),
      CD0/CD3/CD7/HZ3/HZ7/HZ10/NND/NO_MAR/EX_T2D ALL 10/10 [PA|AP],
      LOO_PA=3/5, PLAT_CD5=15/27 PA / 8/27 AP,
      3/3 controls crushed (INV_S -3.34% tCl=-3.87, VC_POS -0.73%, NO_VC -0.08%),
      OV_EX=0.360 (9/25), UQ_DIR=16 [PA|AP] (+1.40%, oW=71.4%, oo=+1.43%, oP=2.85, sh+=0.410),
      PORT50 SR 2.689->2.700 (+0.010), DD -70.6%->-67.8% (+2.8pp).
      CROSS_#3: OKXEQ +0.93%, YFEQ -1.04%, TQBR -0.33%, SP2Y -0.37%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (
        prev.close < prev.open
        and last.close > last.open
        and last.open <= prev.close
        and last.close >= prev.open
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    vwclv15 = _volume_weighted_clv(ws, 15)
    if vwclv15 is None or vwclv15 > -0.10:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vwclv15_m10_dry95_bull_eng_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Накопленный отток по CLV×объём 15д (vwclv₁₅ = {vwclv15:+.2f} ≤ −0.10)",
            f"сухое бычье поглощение на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_oi_ls60_m125_vwclv10_p15_maru_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red marubozu under positive 10d volume-weighted CLV and institutional crowding (retail-jur Z60 <= -1.25).

    Pure stdlib non-``dOI`` ``_SPBFUT`` SHORT setup (4-tuple CH-compatible, zero EMA/SMA(50)/VoV/TTM).

    Iter 95 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=45(o18), tr=+0.75%, oW=61.1%, oo=+1.13%, oP=2.23, all=+0.90%, aW=64.4%, aP=2.12,
      H=(+1.22,+0.60), tCl=+1.97, shc=0.133, sh+=0.247, T=15 (24:+0.49, 25:+0.97, 26:+1.13),
      AP730 [PA|AP] (n=33, WR=63.6%, +1.05%, PF=2.28, sh+=0.293),
      CD3/CD7/HZ7/HZ10/SP_NND/EX_T2T ALL [PA|AP] (HZ3 [--]), LOSO_PA=4/4, PLAT_CD5=12/27 PA / 10/27 AP,
      6/6 controls crushed (INV_L -1.56% tCl=-3.52, LS_POS oo=-0.79% 2026:-2.88%, NO_LS oo=+0.12%,
      VC_NEG -0.09%, NO_VC -0.13%, OPP_GRN -0.70%), symmetry NEG +0.90% vs POS oo=-0.79% / ABS oo=-0.24%,
      OV_OI=0.111 (5/45), UQ_OI=40 [PA|AP] (+0.69%, aW=65.0%, aP=1.81, sh+=0.204),
      PORT50 SR 2.491->2.495 (+0.004), DD -61.2%->-60.8% (+0.4pp).
    - Live SP_FRONT 14/19 (CD5, no synthetic SP2Y): [PA|AP] n=10, WR=70.0%, avg=+0.59%, PF=1.62,
      H=(+0.93,+0.25), shc=0.200, sh+=0.340, 7 contracts.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    if not (last.close < last.open and abs(last.close - last.open) / rng >= 0.70):
        return None
    vwclv10 = _volume_weighted_clv(wb, 10)
    if vwclv10 is None or vwclv10 < 0.15:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None:
        return None
    lspread60 = lv[0] - lv[1]
    if lspread60 > -1.25:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_ls60_m125_vwclv10_p15_maru_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос MOEX FUTOI (Z₆₀ retail−jur = {lspread60:+.2f} ≤ −1.25, t−1) и бычий CLV×объём 10д ({vwclv10:+.2f} ≥ +0.15)",
            "красный марубозу (SPBFUT, шорт)",
        ),
    )


def detect_swing_vwclv25_p15_hv09_cc90_shoot_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume shooting star under positive 25d volume-weighted CLV and CLV compression.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 96 (TQ_wd 61 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=34(o14), tr=+0.89%, oW=71.4%, oo=+2.41%, oP=3.32, all=+1.51%, aW=64.7%, aP=2.37,
      ex=+1.66%, H=(+0.61,+2.41), tCl=+1.99, sh+=0.148, T=25 (23:+2.89, 24:+0.51, 25:+0.78, 26:+3.18),
      AP730 [PA|AP] (n=20, WR=65.0%, +1.98%, PF=2.86, ex=+2.10%, sh+=0.216),
      RAW_BR [PA] (n=44, +0.52%, ex=+0.54%, 4/4y>0),
      WD_FUT/NND/EX_T2T/CD3/CD7/HZ7/HZ10 ALL [PA|AP] (HZ3 [PA]), PLAT=9/27 PA / 4/27 AP,
      3/3 controls crushed (INV_L -1.69%, VC_NEG +0.17%, NO_VC -0.09%),
      OV_EX=0.147 (5/34), UQ_DIR=29 [PA] (+1.21%, ex=+1.61%),
      PORT50 SR 1.716->1.740 (+0.024), DD -95.7%->-95.4% (+0.3pp).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in wb[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    vwclv25 = _volume_weighted_clv(wb, 25)
    if vwclv25 is None or vwclv25 < 0.15:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vwclv25_p15_hv09_cc90_shoot_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перегрев покупок CLV×объём 25д (vwclv₂₅ = {vwclv25:+.2f} ≥ +0.15) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"падающая звезда на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_svim25_p50_hv10_rc90_2red_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a high-volume 2-red-to-green reversal under positive 25d semivariance imbalance and range compression.

    Pure stdlib ``_TQBR`` LONG setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 96 (TQ_wd 61 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=64(o26), tr=+0.56%, oW=69.2%, oo=+0.98%, oP=2.08, all=+0.73%, aW=62.5%, aP=1.63,
      ex=+0.42%, H=(+0.58,+0.87), tCl=+1.01, sh+=0.094, T=37 (24:+0.74, 25:+0.70, 26:+0.75),
      AP730 [PA|AP] (n=38, WR=68.4%, +0.73%, PF=1.65, sh+=0.147),
      WD_FUT/NND/EX_T2T/CD3/CD7/HZ10 [PA|AP] (HZ3/HZ7 [PA]), PLAT=9/27 PA / 6/27 AP,
      3/3 controls crushed (INV_S -1.12%, SV_NEG +0.62% [--], NO_SV -0.12%),
      OV_EX=0.375 (24/64), PORT50 SR 0.467->0.623 (+0.157), DD -63.4%->-58.9% (+4.4pp).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 26:
        return None
    b2, prev, last = wb[-3], wb[-2], wb[-1]
    if not (b2.close < b2.open and prev.close < prev.open and last.close > last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    rngs = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rngs) / len(rngs)
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    svim25 = _semivariance_imbalance(wb, 25)
    if svim25 is None or svim25 < 0.50:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svim25_p50_hv10_rc90_2red_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес восходящей семидисперсии 25д (svim₂₅ = {svim25:+.2f} ≥ +0.50) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"разворот 2 красные→зелёная на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, лонг)",
        ),
    )


def detect_swing_er20_ge45_dry80_cc90_out_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry green outside bar under high 20d Kaufman Efficiency Ratio (>= 0.45) and CLV compression.

    Pure stdlib ``_TQBR`` LONG setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 96 (TQ_wd 61 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=27(o11), tr=+1.79%, oW=63.6%, oo=+1.07%, oP=5.29, all=+1.50%, aW=70.4%, aP=3.32,
      ex=+1.16%, H=(+2.53,+0.54), tCl=+2.15, sh+=0.137, T=21 (23:+0.95, 24:+2.69, 25:+0.88, 26:+1.07),
      AP730 [PA|AP] (n=18, WR=61.1%, +1.00%, PF=2.33, ex=+1.33%, sh+=0.239),
      WD_FUT/NND/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 10/10 [PA|AP], PLAT=11/27 PA / 7/27 AP,
      3/3 controls crushed (INV_S -2.22% tCl=-3.81, ER_LO -0.04%, NO_ER +0.24%),
      OV_EX=0.333 (9/27).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 21:
        return None
    prev, last = wb[-2], wb[-1]
    if not (last.high > prev.high and last.low < prev.low and last.close > last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in wb[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    er20 = _kaufman_er([b.close for b in wb], 20)
    if er20 is None or er20 < 0.45:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_er20_ge45_dry80_cc90_out_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Эффективность тренда Kaufman ER₂₀ = {er20:.2f} ≥ 0.45 и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"сухой зелёный внешний бар на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, лонг)",
        ),
    )


def detect_swing_svim20_p20_dry85_brk5_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry green 5d high breakout under positive 20d semivariance imbalance in crypto perpetuals.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 96 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=43(o18), tr=+0.96%, oW=77.8%, oo=+1.18%, oP=3.23, all=+1.05%, aW=67.4%, aP=1.77,
      H=(+0.99,+1.11), tCl=+1.58, shc=0.372, sh+=0.380, T=5 (24:+0.65, 25:+1.81, 26:+0.86),
      AP730 [PA|AP] (n=23, WR=73.9%, +1.39%, PF=2.94, sh+=0.385),
      CD0/CD3/CD7/HZ3/HZ7/HZ10/NND/NO_MAR/EX_T2D ALL 10/10 [PA|AP],
      LOO_PA=5/5, PLAT=8/27 PA / 5/27 AP,
      3/3 controls crushed (INV_S -1.52%, SV_NEG -1.34%, NO_SV -0.01%),
      OV_EX=0.349 (15/43), UQ_DIR=28 [PA|AP] (+1.19%, aW=71.4%, aP=2.12),
      PORT50 SR 2.700->2.794 (+0.094), DD -67.8%->-60.1% (+7.7pp).
      CROSS_#3: OKXEQ -0.57%, YFEQ +0.40%, TQBR -0.64%, SP2Y -0.39%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 21:
        return None
    last = ws[-1]
    if not (last.close > last.open and last.close > max(b.high for b in ws[-6:-1])):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    svim20 = _semivariance_imbalance(ws, 20)
    if svim20 is None or svim20 < 0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svim20_p20_dry85_brk5_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес восходящей семидисперсии 20д (svim₂₀ = {svim20:+.2f} ≥ +0.20)",
            f"сухой зелёный пробой 5д макс. на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_svim20_p35_dry95_rc90_ib_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry red inside bar under positive 20d semivariance imbalance and range compression in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 96 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=36(o15), tr=+3.54%, oW=60.0%, oo=+1.37%, oP=3.24, all=+2.64%, aW=69.4%, aP=4.24,
      H=(+4.09,+1.18), tCl=+2.84, shc=0.250, sh+=0.262, T=5 (24:+3.78, 25:+1.47, 26:+1.86),
      AP730 [PA|AP] (n=20, WR=60.0%, +1.72%, PF=3.53, sh+=0.405),
      CD0/CD3/CD7/HZ3/HZ7/NND/NO_MAR/EX_T2D ALL 9/10 [PA|AP] (HZ10 oW=46.7% +3.09%),
      LOO_PA=3/5, PLAT=15/27 PA / 15/27 AP,
      4/4 controls crushed (INV_L -3.02%, SV_NEG -0.13%, NO_SV -0.08%, NO_RC +0.56% [PA]),
      OV_EX=0.361 (13/36), PORT50 SR 2.888->2.913 (+0.025), DD -105.5%->-92.0% (+13.5pp).
      CROSS_#3: OKXEQ +0.57%, YFEQ -0.39%, TQBR -0.26%, SP2Y +0.56%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 21:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high < prev.high and last.low > prev.low and last.close < last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    rngs = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rngs) / len(rngs)
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    svim20 = _semivariance_imbalance(ws, 20)
    if svim20 is None or svim20 < 0.35:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svim20_p35_dry95_rc90_ib_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес восходящей семидисперсии 20д (svim₂₀ = {svim20:+.2f} ≥ +0.35) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухой красный внутренний бар на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a failed 5d high breakout under weak 12d vwCLV and institutional crowding (retail-jur Z60 <= -1.00).

    Pure stdlib non-``dOI`` ``_SPBFUT`` SHORT setup (4-tuple CH-compatible, zero EMA/SMA(50)/VoV/TTM).

    Iter 96 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [PA|AP] n=35(o14), tr=+0.52%, oW=71.4%, oo=+1.24%, oP=2.32, all=+0.81%, aW=71.4%, aP=1.82,
      H=(+0.86,+0.75), tCl=+1.21, shc=0.171, sh+=0.153, T=13 (24:+1.96, 25:+0.20, 26:+0.49),
      CD3/CD7/HZ3/HZ7/HZ10/EX_T2T ALL [PA|AP] (SP_NND [--], AP730 [PA] n=24 +0.28%),
      LOSO_PA=3/4, PLAT=9/27 PA / 5/27 AP,
      6/6 controls crushed (INV_L -1.47% tCl=-2.42, LS_POS -0.01%, LS_ABS +0.29% [--], NO_LS -0.13%,
      VC_POS -0.68%, NO_VC -0.35%),
      OV_OI=0.229 (8/35), UQ_OI=27 [PA|AP] (+0.70%, aW=70.4%, aP=1.66, sh+=0.202),
      PORT50 SR 2.495->2.589 (+0.094), DD -60.8%->-59.4% (+1.4pp).
    - Live SP_FRONT 14/19 (CD5, no synthetic SP2Y): [PA|AP] n=8, WR=75.0%, avg=+1.69%, PF=2.97,
      H=(+1.94,+1.44), shc=0.250, sh+=0.455, 6 contracts.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 21:
        return None
    last = wb[-1]
    prev_hi5 = max(b.high for b in wb[-6:-1])
    if not (last.high > prev_hi5 and last.close < prev_hi5 and last.close < last.open):
        return None
    vwclv12 = _volume_weighted_clv(wb, 12)
    if vwclv12 is None or vwclv12 > -0.10:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None:
        return None
    lspread60 = lv[0] - lv[1]
    if lspread60 > -1.00:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос MOEX FUTOI (Z₆₀ retail−jur = {lspread60:+.2f} ≤ −1.00, t−1) и слабый CLV×объём 12д ({vwclv12:+.2f} ≤ −0.10)",
            "ложный пробой 5д макс. (SPBFUT, шорт)",
        ),
    )


def detect_swing_preff15_ge35_bf90_grn_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a green-to-red reversal under high 15d price-range efficiency and body-fraction compression.

    Pure stdlib ``_TQBR`` SHORT setup (2-factor, no volume filter, weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 97 (TQ_wd 61 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=65(o26), tr=+1.14%, oW=65.4%, oo=+1.66%, oP=2.49, all=+1.35%, aW=63.1%, aP=2.02,
      ex=+0.74%, H=(+1.55,+1.15), tCl=+2.19, sh+=0.130, T=36 (23:-3.92, 24:+2.09, 25:+0.90, 26:+1.29),
      AP730 [PA|AP] (n=39, WR=64.1%, +1.22%, PF=1.86, ex=+0.36%, sh+=0.220),
      RAW_BR [PA] (n=79, +0.70%, ex=+1.04%), WD_FUT/NND/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 11/11 [PA|AP],
      PLAT=10/27 PA / 7/27 AP, 3/3 controls crushed (INV_L -1.80% tCl=-2.90, PR_LO -0.04%, NO_PR +0.01%),
      OV_EX=0.385 (25/65), PORT50 SR 1.740->1.754 (+0.014).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 21:
        return None
    prev, last = wb[-2], wb[-1]
    if not (prev.close > prev.open and last.close < last.open):
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in wb[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    preff15 = _price_range_efficiency(wb, 15)
    if preff15 is None or preff15 < 0.35:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_preff15_ge35_bf90_grn_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Эффективность диапазона 15д (preff₁₅ = {preff15:.2f} ≥ 0.35) и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            "разворот зелёная→красная (TQBR, шорт)",
        ),
    )


def detect_swing_cvc25_p25_hv10_cc90_dc_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume dark cloud cover under positive 25d CLV-log(volume) correlation and CLV compression.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 97 (TQ_wd 61 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=26(o11), tr=+1.28%, oW=63.6%, oo=+0.83%, oP=1.61, all=+1.09%, aW=61.5%, aP=1.86,
      ex=+1.10%, H=(+1.37,+0.81), tCl=+1.44, sh+=0.131, T=22 (23:+1.18, 24:+2.25, 25:+0.24, 26:+1.52),
      AP730 [PA|AP] (n=19, WR=57.9%, +0.78%, PF=1.54, ex=+0.68%, sh+=0.192),
      WD_FUT/NND/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL 10/11 [PA|AP], PLAT=11/27 PA / 9/27 AP,
      controls crushed (INV_L -1.24%, CV_NEG NONE, NO_CV +0.12% [--]),
      OV_EX=0.269 (7/26), UQ_DIR=19 [PA|AP] (+0.66%, ex=+1.19%),
      PORT50 SR 1.740->1.765 (+0.025).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    prev, last = wb[-2], wb[-1]
    mid_p = (prev.open + prev.close) / 2.0
    if not (prev.close > prev.open and last.close < last.open and last.open > prev.close and last.close < mid_p and last.close > prev.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in wb[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    cvc25 = _clv_logvol_corr(wb, 25)
    if cvc25 is None or cvc25 < 0.25:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cvc25_p25_hv10_cc90_dc_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Корреляция CLV–log(объём) 25д (cvc₂₅ = {cvc25:+.2f} ≥ +0.25) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"завеса тёмных облаков на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, шорт)",
        ),
    )


def detect_swing_er25_ge40_hv09_bf90_nr7_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red NR7 bar under high 25d Kaufman Efficiency Ratio (>= 0.40) and body-fraction compression.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 97 (TQ_wd 61 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=31(o13), tr=+0.40%, oW=69.2%, oo=+2.26%, oP=3.26, all=+1.18%, aW=61.3%, aP=1.79,
      ex=+0.90%, H=(+0.45,+1.87), tCl=+1.17, sh+=0.132, T=23 (23:+0.40, 24:+0.45, 25:+0.73, 26:+2.55),
      AP730 [PA|AP] (n=16, WR=68.8%, +1.87%, PF=2.85, ex=+1.09%, sh+=0.228),
      WD_FUT/NND/CD3/CD7/HZ3/HZ7/HZ10 ALL 9/11 [PA|AP], PLAT=13/27 PA / 9/27 AP,
      3/3 controls crushed (INV_L -1.59%, ER_LO -0.08%, NO_ER -0.00%),
      OV_EX=0.097 (3/31), UQ_DIR=28 [PA|AP] (+1.92%, oW=75.0%, oP=4.81, ex=+1.49%, 4/4y>+0.73%),
      PORT50 SR 1.740->1.764 (+0.024), DD -95.4%->-95.3% (+0.1pp).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 26:
        return None
    last = wb[-1]
    last_rng = last.high - last.low
    if not (last.close < last.open and last_rng < min(b.high - b.low for b in wb[-7:-1])):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in wb[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    er25 = _kaufman_er([b.close for b in wb], 25)
    if er25 is None or er25 < 0.40:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_er25_ge40_hv09_bf90_nr7_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Эффективность тренда Kaufman ER₂₅ = {er25:.2f} ≥ 0.40 и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            f"красный NR7-бар на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_ulasym20_p45_dry95_hang_man_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry hanging man under positive 20d Ulcer runup-vs-drawdown asymmetry in crypto perpetuals.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (2-factor, raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 97 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=54(o22), tr=+1.58%, oW=68.2%, oo=+1.41%, oP=2.01, all=+1.51%, aW=64.8%, aP=1.92,
      H=(+1.80,+1.23), tCl=+1.80, shc=0.259, sh+=0.280, T=5 (24:+2.05, 25:+0.36, 26:+1.79),
      AP730 [PA|AP] (n=28, WR=64.3%, +1.02%, PF=1.67, sh+=0.388),
      CD0/CD3/CD7/HZ3/HZ7/HZ10/NND/NO_MAR/EX_T2D ALL 11/11 [PA|AP],
      LOO_PA=4/5, PLAT=12/27 PA / 12/27 AP,
      4/4 controls crushed (INV_L -2.20%, UL_NEG -1.39%, NO_UL +0.32% [--], HV -1.39%),
      OV_EX=0.278 (15/54), PORT50 SR 2.913->2.916 (+0.004).
      CROSS_#3: OKXEQ(23):+1.15%, YFEQ(89):-0.47%, TQBR(506):+0.02%, SP2Y(107):-0.02%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 21:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and last.close > ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    ul20 = _ulcer_asymmetry([b.close for b in ws], 20)
    if ul20 is None or ul20 < 0.45:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ulasym20_p45_dry95_hang_man_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Асимметрия Ulcer 20д (ulasym₂₀ = {ul20:+.2f} ≥ +0.45, перегрев роста)",
            f"сухой повешенный после 5д роста на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_svim15_p20_hv09_doji_r2n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a doji after 2d pullback under positive 15d semivariance imbalance and >=0.90x volume in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (2-factor, raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 97 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=82(o33), tr=+2.59%, oW=63.6%, oo=+0.91%, oP=1.72, all=+1.91%, aW=67.1%, aP=2.42,
      H=(+3.15,+0.68), tCl=+2.61, shc=0.244, sh+=0.286, T=5 (24:+3.41, 25:+1.16, 26:+1.11),
      AP730 [PA|AP] (n=54, WR=63.0%, +1.14%, PF=1.87, sh+=0.300),
      CD0/CD3/CD7/HZ3/HZ7/NND/NO_MAR/EX_T2D ALL 9/10 [PA|AP] (HZ10 [--]),
      LOO_PA=5/5, PLAT=8/27 PA / 7/27 AP,
      3/3 controls crushed (INV_S -2.32%, SV_NEG -1.99%, NO_SV -0.53%),
      OV_EX=0.354 (29/82), PORT50 SR 2.794->2.957 (+0.163), DD -60.1%->-60.1% (+0.0pp).
      CROSS_#3: OKXEQ(32):-0.11%, YFEQ(54):-1.14%, TQBR(432):-0.60%, SP2Y(128):-0.74%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 21:
        return None
    last = ws[-1]
    rng = last.high - last.low
    bf = (abs(last.close - last.open) / rng) if rng > 0.0 else 0.0
    if not (bf <= 0.20 and last.close < ws[-3].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    svim15 = _semivariance_imbalance(ws, 15)
    if svim15 is None or svim15 < 0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_svim15_p20_hv09_doji_r2n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес восходящей семидисперсии 15д (svim₁₅ = {svim15:+.2f} ≥ +0.20)",
            f"доджи ≤20% после 2д отката на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_rskew15_p40_hv09_rc90_ib_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red inside bar under positive 15d realized skewness (>= +0.40), range compression, and >=0.90x volume.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 98 (TQ_wd 61 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=40(o16), tr=+1.00%, oW=62.5%, oo=+2.33%, oP=3.25, all=+1.53%, aW=60.0%, aP=2.37,
      ex=+0.79%, H=(+1.07,+1.99), tCl=+2.14, sh+=0.122, T=30 (24:+0.66, 25:+1.01, 26:+2.92),
      AP730 [PA|AP] (n=28, WR=60.7%, +1.90%, PF=2.90, ex=+1.29%, sh+=0.129),
      WD_FUT/NND/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 ALL [PA|AP] + RAW_BR [PA] (n=74, +0.66%),
      PLAT=15/27 PA / 15/27 AP, controls crushed (INV_L -1.67%, RS_NEG NONE, NO_RS +0.68% [--] ex=+0.02%),
      OV_EX=0.400 (16/40), UQ_DIR=24 [PA|AP] (+1.48%, oW=70.0%, oP=2.66, ex=+0.33%, 3/3y>+0.06%),
      PORT50 DD -95.4%->-94.7% (+0.7pp).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 21:
        return None
    prev, last = wb[-2], wb[-1]
    if not (last.high < prev.high and last.low > prev.low and last.close < last.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    rngs = [b.high - b.low for b in wb[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    rets = [
        ((wb[j].close / wb[j - 1].close - 1.0) * 100.0) if wb[j - 1].close > 0.0 else 0.0
        for j in range(len(wb) - 15, len(wb))
    ]
    rskew15 = _return_skewness(rets)
    if rskew15 < 0.40:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rskew15_p40_hv09_rc90_ib_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Положительная асимметрия доходностей 15д (rskew₁₅ = {rskew15:+.2f} ≥ +0.40) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"красный внутренний бар на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_cvc25_p25_dry85_piercing_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry piercing line (<=0.85x volume) under positive 25d CLV-log(volume) correlation.

    Pure stdlib ``_TQBR`` LONG setup (2-factor, weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 98 (TQ_wd 61 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=62(o25), tr=+1.53%, oW=64.0%, oo=+0.84%, oP=1.62, all=+1.25%, aW=71.0%, aP=2.05,
      ex=+0.67%, H=(+1.40,+1.10), tCl=+1.71, sh+=0.109, T=35 (23:-0.38, 24:+0.68, 25:+2.55, 26:+0.99),
      AP730 [PA|AP] (n=41, WR=73.2%, +1.67%, PF=2.51, ex=+0.73%, sh+=0.125),
      RAW_BR [PA|AP] (n=36, +0.90%, ex=+1.26%), WD_FUT/NND/CD3/CD7/HZ7/HZ10 [PA|AP],
      PLAT=12/27 PA / 12/27 AP, controls crushed (INV_S -1.83%, CV_NEG NONE, NO_CV -0.15% [--]),
      OV_EX=0.339 (21/62).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 25:
        return None
    prev, last = wb[-2], wb[-1]
    mid_p = (prev.open + prev.close) / 2.0
    if not (
        prev.close < prev.open
        and last.close > last.open
        and last.open < prev.close
        and last.close > mid_p
        and last.close < prev.open
    ):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    cvc25 = _clv_logvol_corr(wb, 25)
    if cvc25 is None or cvc25 < 0.25:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cvc25_p25_dry85_piercing_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Корреляция CLV–log(объём) 25д (cvc₂₅ = {cvc25:+.2f} ≥ +0.25)",
            f"сухой просвет в облаках на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, лонг)",
        ),
    )


def detect_swing_rskew20_m40_dry80_bf90_bull_eng_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry bullish engulfing under negative 20d realized skewness (<= -0.40) and body compression.

    Pure stdlib ``_TQBR`` LONG setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 98 (TQ_wd 61 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=58(o24), tr=+0.91%, oW=58.3%, oo=+0.51%, oP=1.45, all=+0.74%, aW=62.1%, aP=1.69,
      ex=+0.39%, H=(+1.11,+0.38), tCl=+0.59, sh+=0.122, T=34 (23:+4.29, 24:-0.46, 25:+1.40, 26:+0.58),
      AP730 [PA|AP] (n=40, WR=67.5%, +0.93%, PF=2.05, ex=+0.22%, sh+=0.106),
      NND/CD3/CD7 [PA|AP], EX_T2T/HZ3 [PA], PLAT=12/27 PA / 11/27 AP,
      controls crushed (INV_S -1.50%, RS_POS -0.29%, NO_RS -0.28%),
      OV_EX=0.034 (2/58), UQ_DIR=56 [PA|AP] (+0.71%, oW=60.9%, oP=1.51, ex=+0.54%),
      PORT50 SR 0.619->0.621 (+0.002), DD -57.6%->-55.7% (+1.9pp).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 21:
        return None
    prev, last = wb[-2], wb[-1]
    if not (prev.close < prev.open and last.close > last.open and last.open <= prev.close and last.close >= prev.open):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in wb[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    rets = [
        ((wb[j].close / wb[j - 1].close - 1.0) * 100.0) if wb[j - 1].close > 0.0 else 0.0
        for j in range(len(wb) - 20, len(wb))
    ]
    rskew20 = _return_skewness(rets)
    if rskew20 > -0.40:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rskew20_m40_dry80_bf90_bull_eng_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Отрицательная асимметрия доходностей 20д (rskew₂₀ = {rskew20:+.2f} ≤ −0.40) и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            f"сухое бычье поглощение на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, лонг)",
        ),
    )


def detect_swing_preff12_le12_hv10_gc80_nr7_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume red NR7 bar under low 12d price-range efficiency (<= 0.12) and gap compression.

    Pure stdlib ``_TQBR`` SHORT setup (weekday geometry, zero EMA/SMA(50)/VoV/TTM).

    Iter 98 (TQ_wd 61 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=40(o16), tr=+1.29%, oW=56.2%, oo=+0.53%, oP=1.47, all=+0.99%, aW=65.0%, aP=2.29,
      ex=+0.45%, H=(+1.44,+0.53), tCl=+2.46, sh+=0.113, T=29 (23:+4.91, 24:+1.15, 25:+0.79, 26:+0.67),
      AP730 [PA|AP] (n=25, WR=60.0%, +0.74%, PF=1.76, ex=+0.40%, sh+=0.185),
      NND/EX_T2T/CD3/CD7/HZ3 [PA|AP], PLAT=9/27 PA / 8/27 AP,
      controls crushed (INV_L -1.72%, PR_HI NONE, NO_PR +0.21% [--]),
      OV_EX=0.275 (11/40), UQ_DIR=29 [PA|AP] (+0.92%, ex=+0.76%, 4/4y>+0.42%),
      PORT50 SR 1.800->1.812 (+0.012), DD -95.4%->-95.1% (+0.2pp).
    """
    if not bars or not instrument_id.upper().endswith("_TQBR"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 22:
        return None
    last = wb[-1]
    if not (last.close < last.open and (last.high - last.low) < min(b.high - b.low for b in wb[-7:-1])):
        return None
    prev_vols = [b.volume for b in wb[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    gaps = [
        (abs(wb[j].open - wb[j - 1].close) / wb[j - 1].close) if wb[j - 1].close > 0.0 else 0.0
        for j in range(len(wb) - 20, len(wb))
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.80:
        return None
    preff12 = _price_range_efficiency(wb, 12)
    if preff12 is None or preff12 > 0.12:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_preff12_le12_hv10_gc80_nr7_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Низкая эффективность диапазона 12д (preff₁₂ = {preff12:.2f} ≤ 0.12) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.80)",
            f"красный NR7-бар на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, шорт)",
        ),
    )


def detect_swing_preff12_le20_dry85_cc90_shoot_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry shooting star under low 12d price-range efficiency (<= 0.20) and CLV compression in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 98 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=45(o18), tr=+0.89%, oW=77.8%, oo=+1.85%, oP=4.01, all=+1.27%, aW=64.4%, aP=2.10,
      H=(+0.35,+2.16), tCl=+1.85, shc=0.333, sh+=0.322, T=5 (24:+0.42, 25:+1.60, 26:+1.71),
      AP730 [PA|AP] (n=33, WR=66.7%, +1.16%, PF=1.93, sh+=0.403),
      CD0/CD3/CD7/HZ7/HZ10/NND/NO_MAR [PA|AP], HZ3/EX_T2D [PA],
      LOO_PA=5/5, PLAT=16/27 PA / 10/27 AP,
      controls crushed (INV_L -1.91%, HV -0.24%, NO_PR +0.46% [PA]),
      OV_EX=0.333 (15/45), UQ_DIR=30 [PA|AP] (+1.46%, oP=1.69, aP=2.61, 3/3y>+0.63%),
      PORT50 SR 2.916->2.968 (+0.052), DD -94.8%->-89.4% (+5.5pp).
      CROSS_#3: OKXEQ(28):-0.33%, YFEQ(52):-0.79%, TQBR(490):+0.02%, SP2Y(113):-0.10%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 21:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in ws[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    preff12 = _price_range_efficiency(ws, 12)
    if preff12 is None or preff12 > 0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_preff12_le20_dry85_cc90_shoot_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Низкая эффективность диапазона 12д (preff₁₂ = {preff12:.2f} ≤ 0.20) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"сухая падающая звезда на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_er20_le25_hv10_bf90_hang_man_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume hanging man under low 20d Kaufman ER (<= 0.25) and body compression in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 98 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=26(o11), tr=+1.79%, oW=72.7%, oo=+1.95%, oP=4.48, all=+1.86%, aW=65.4%, aP=2.51,
      H=(+0.67,+3.04), tCl=+1.50, shc=0.308, sh+=0.255, T=5 (24:+0.15, 25:+3.98, 26:+1.57),
      AP730 [PA|AP] (n=16, WR=75.0%, +2.92%, PF=5.32, sh+=0.313),
      CD0/CD3/CD7/NND/NO_MAR [PA|AP], HZ3/HZ7/HZ10/EX_T2D [PA],
      LOO_PA=4/5, PLAT=13/27 PA / 10/27 AP,
      controls crushed (INV_L -1.92%, ER_HI NONE, NO_ER +0.04% [--]),
      OV_EX=0.385 (10/26), UQ_DIR=16 [PA|AP] (+1.96%, oP=4.81, 3/3y>+0.73%),
      PORT50 SR 2.916->2.915 (-0.002), DD -94.8%->-99.3% (-4.5pp).
      CROSS_#3: OKXEQ(8):+4.34%, YFEQ(19):+2.55%, TQBR(143):+0.25%, SP2Y(47):-0.28%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 21:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and last.close > ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in ws[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    er20 = _kaufman_er([b.close for b in ws], 20)
    if er20 is None or er20 > 0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_er20_le25_hv10_bf90_hang_man_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Низкая эффективность Kaufman ER₂₀ = {er20:.2f} ≤ 0.25 и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            f"повешенный после 5д роста на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_ulv20_p22_dry80_rc90_hi5_fail_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry failed 5d high breakout under high 20d upper-vs-lower CLV RMS asymmetry and range compression.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 99 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=32(o13), tr=+0.58%, oW=76.9%, oo=+2.48%, oP=6.86, all=+1.35%, aW=62.5%, aP=2.44,
      ex=+0.93%, H=(+1.03,+1.67), tCl=+1.82, sh+=0.261, T=23 (24:+0.80, 25:+0.60, 26:+4.03),
      AP730 [PA|AP] (n=15, +1.98%, aP=4.65, ex=+2.33%),
      RAW_BR [PA|AP] (n=39, +1.06%, aP=1.98),
      WD_FUT/NND/EX_T2T/CD3/CD7/HZ7 [PA|AP], HZ10 [PA],
      PLAT=13/27 PA / 11/27 AP,
      controls crushed (INV_L -1.58%, ULV_N +0.59% [sh+=0.535], NO_UV +0.21%),
      OV_EX=0.344 (11/32), UQ_DIR=21 [PA|AP] (+1.48%, ex=+1.55%),
      PORT50 SR 1.808->1.813 (+0.005).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    hi5 = max(b.high for b in ws[-6:-1])
    if not (last.high > hi5 and last.close < hi5 and last.close < last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    rngs = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    ulv20 = _clv_rms_asymmetry(ws, 20)
    if ulv20 is None or ulv20 < 0.22:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ulv20_p22_dry80_rc90_hi5_fail_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес верхней CLV-волатильности 20д (ulv₂₀ = {ulv20:+.2f} ≥ +0.22) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухой ложный пробой 5д макс. на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_vslp20_p40_dry85_gc80_maru_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry bullish marubozu after rising 20d log-volume trend and gap compression.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 99 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=31(o13), tr=+0.77%, oW=76.9%, oo=+2.24%, oP=5.64, all=+1.38%, aW=64.5%, aP=2.48,
      ex=+0.65%, H=(+0.17,+2.52), tCl=+1.85, sh+=0.127, T=23 (23:+4.57, 24:-1.21, 25:+2.77, 26:+2.41),
      AP730 [PA|AP] (n=18, aW=83.3%, +2.61%, aP=8.49, ex=+1.48%, tCl=+4.01),
      WD_FUT/NND/CD3/CD7/HZ7/HZ10 [PA|AP], EX_T2T [PA],
      PLAT=18/27 PA / 15/27 AP,
      controls crushed (INV_S -1.56%, VS_N -0.55%, NO_VS -0.31%),
      OV_EX=0.065 (2/31), UQ_DIR=29 [PA] (+1.05%, ex=+0.50%),
      PORT50 SR 0.569->0.663 (+0.095), DD -67.6%->-63.1% (+4.5pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close <= last.open or abs(last.close - last.open) / rng < 0.70:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    n = len(ws)
    gaps = [
        abs(ws[k].open - ws[k - 1].close) / ws[k - 1].close if ws[k - 1].close > 0.0 else 0.0
        for k in range(n - 20, n)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.80:
        return None
    vslp20 = _logvol_trend_slope(ws, 20)
    if vslp20 is None or vslp20 < 0.40:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vslp20_p40_dry85_gc80_maru_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Рост тренда log(объёма) 20д (vslp₂₀ = {vslp20:+.2f} ≥ +0.40) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.80)",
            f"сухой зелёный марубозу на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, лонг)",
        ),
    )


def detect_swing_vslp20_p25_dry85_rc90_bull_eng_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry bullish engulfing candle after rising 20d log-volume trend and range compression.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 99 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=35(o14), tr=+0.98%, oW=64.3%, oo=+1.72%, oP=3.45, all=+1.28%, aW=60.0%, aP=2.15,
      ex=+0.66%, H=(+0.75,+1.78), tCl=+1.48, sh+=0.177, T=28 (23:+1.37, 24:-0.35, 25:+2.30, 26:+2.26),
      AP730 [PA|AP] (n=21, aW=71.4%, +2.28%, aP=5.52, ex=+1.07%, tCl=+2.62),
      WD_FUT/NND/EX_T2T/CD3/CD7/HZ3/HZ10 [PA|AP],
      PLAT=10/27 PA / 9/27 AP,
      controls crushed (INV_S -1.89%, VS_N -0.37%, NO_VS -0.34%),
      OV_EX=0.200 (7/35), UQ_DIR=28 [PA|AP] (+1.22%, ex=+0.42%),
      PORT50 SR 0.569->0.608 (+0.039), DD -67.6%->-65.7% (+1.9pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (
        prev.close < prev.open
        and last.close > last.open
        and last.open <= prev.close
        and last.close >= prev.open
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    rngs = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    vslp20 = _logvol_trend_slope(ws, 20)
    if vslp20 is None or vslp20 < 0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vslp20_p25_dry85_rc90_bull_eng_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Рост тренда log(объёма) 20д (vslp₂₀ = {vslp20:+.2f} ≥ +0.25) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухое бычье поглощение на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, лонг)",
        ),
    )


def detect_swing_rskew15_m40_dry85_cc90_hi5_fail_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry failed 5d high breakout under negative 15d realized skewness and CLV compression.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 99 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=62(o25), tr=+1.01%, oW=60.0%, oo=+1.22%, oP=1.99, all=+1.09%, aW=59.7%, aP=2.05,
      ex=+0.37%, H=(+1.41,+0.78), tCl=+2.31, sh+=0.134, T=39 (24:+1.10, 25:+0.93, 26:+1.29),
      AP730 [PA|AP] (n=42, aW=59.5%, +1.09%, aP=2.05, ex=+0.44%, tCl=+2.10),
      10/11 stress [PA|AP] (WD_FUT/NND/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10/AP730/TQ_RAW),
      PLAT=19/27 PA / 15/27 AP,
      controls crushed (INV_L -1.64%, RS_P -0.26%, NO_RS -0.06%),
      OV_EX=0.306 (19/62), UQ_DIR=43 [PA|AP] (+0.64%, aW=62.8%, aP=1.64),
      PORT50 SR 1.808->1.806 (-0.002), DD -94.4%->-94.0% (+0.4pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    hi5 = max(b.high for b in ws[-6:-1])
    if not (last.high > hi5 and last.close < hi5 and last.close < last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in ws[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    n = len(ws)
    rets = [
        (ws[k].close / ws[k - 1].close - 1.0) * 100.0 if ws[k - 1].close > 0.0 else 0.0
        for k in range(n - 15, n)
    ]
    rskew15 = _return_skewness(rets)
    if rskew15 > -0.40:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rskew15_m40_dry85_cc90_hi5_fail_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Отрицательная асимметрия доходностей 15д (rskew₁₅ = {rskew15:+.2f} ≤ −0.40) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"сухой ложный пробой 5д макс. на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, шорт)",
        ),
    )


def detect_swing_vslp15_m25_hv09_rc90_red_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a red-to-green reversal after declining 15d log-volume trend and range compression in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 99 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=62(o25), tr=+0.78%, oW=60.0%, oo=+1.35%, oP=1.95, all=+1.01%, aW=59.7%, aP=1.72,
      H=(+1.18,+0.83), tCl=+0.77, shc=0.274, sh+=0.338, T=5 (24:+1.87, 25:+0.59, 26:+0.90),
      11/11 stress [PA|AP] (OKX3_CD5/AP730/CD0/CD3/CD7/HZ3/HZ7/HZ10/NND/NO_MAR/EX_T2D),
      LOO_PA=4/5, PLAT=10/27 PA / 9/27 AP,
      controls crushed (INV_S -1.45%, NO_VS -0.40%),
      OV_EX=0.323 (20/62), UQ_DIR=42 [PA|AP] (+1.19%, aW=64.3%, aP=1.77),
      PORT50 SR 2.957->2.789 (-0.169), DD -60.1%->-58.4% (+1.7pp).
      CROSS_#3: OKXEQ(15):+0.29%, YFEQ(54):-0.27%, TQBR(350):-0.12%, SP2Y(116):-0.35%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (prev.close < prev.open and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    rngs = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    vslp15 = _logvol_trend_slope(ws, 15)
    if vslp15 is None or vslp15 > -0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vslp15_m25_hv09_rc90_red_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Затухание тренда log(объёма) 15д (vslp₁₅ = {vslp15:+.2f} ≤ −0.25) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"разворот красная→зелёная на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_ulv15_p12_dry95_bear_eng_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry bearish engulfing candle under positive 15d upper-vs-lower CLV RMS asymmetry in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 99 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=43(o18), tr=+1.09%, oW=72.2%, oo=+1.83%, oP=3.81, all=+1.40%, aW=67.4%, aP=2.10,
      H=(+0.22,+2.52), tCl=+2.08, shc=0.256, sh+=0.264, T=5 (24:+0.73, 25:+2.70, 26:+0.58),
      AP730 [PA|AP] (n=20, aW=75.0%, +2.17%, aP=4.71, tCl=+2.29),
      LOO_PA=5/5, PLAT=20/27 PA / 13/27 AP,
      controls crushed (INV_L -2.47%, ULV_N -1.27%, NO_UV -0.03%),
      OV_EX=0.395 (17/43),
      PORT50 SR 2.961->2.926 (-0.035), DD -95.0%->-98.1% (-3.1pp).
      CROSS_#3: OKXEQ(14):-0.72%, YFEQ(23):-0.50%, TQBR(299):+0.21%, SP2Y(56):+0.09%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open >= prev.close
        and last.close <= prev.open
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    ulv15 = _clv_rms_asymmetry(ws, 15)
    if ulv15 is None or ulv15 < 0.12:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ulv15_p12_dry95_bear_eng_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес верхней CLV-волатильности 15д (ulv₁₅ = {ulv15:+.2f} ≥ +0.12)",
            f"сухое медвежье поглощение на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_vcv15_ge105_dry80_evstar_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry evening star under high 15d volume coefficient of variation (>= 1.05).

    Pure stdlib 2-factor TQBR SHORT setup (erratic spike-driven activity fade; zero compression
    filter, zero EMA/SMA(50)/VoV/TTM, weekday geometry, raw sim).

    Iter 100 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=100(o40), tr=+0.62%, oW=72.5%, oo=+3.30%, oP=6.07, all=+1.69%, aW=68.0%, aP=2.60,
      ex=+0.96%, H=(+0.93,+2.45), tCl=+2.95, sh+=0.143, T=27 (23:+2.53, 24:+0.99, 25:+0.67, 26:+2.77),
      AP730 [PA|AP] (n=81, oW=72.7%, oo=+3.89%, oP=7.13, +1.84%, aP=2.92, ex=+1.34%, tCl=+2.72),
      10/10 stress [PA|AP] (RAW_BR/WD_FUT/AP730/CD3/CD7/HZ3/HZ7/HZ10/NND/EX_T2T),
      PLAT_RAW=27/27 PA / 27/27 AP,
      controls crushed (INV_L -2.06%, VCV_LO +0.12%, NO_VCV +0.37% ex=-0.38%),
      OV_EX=0.410 (41/100), UQ_DIR=59 [PA|AP] (+0.92%, oW=66.7%, oo=+1.98%, oP=3.94, ex=+0.48%),
      PORT50 SR 0.791->0.785 (-0.006), DD -94.1%->-94.0% (+0.1pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    b2, b1, last = ws[-3], ws[-2], ws[-1]
    r1 = b1.high - b1.low
    bf1 = abs(b1.close - b1.open) / r1 if r1 > 0.0 else 0.0
    if not (
        b2.close > b2.open
        and bf1 <= 0.30
        and last.close < last.open
        and last.close < (b2.open + b2.close) / 2.0
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    vcv15 = _volume_cv(ws, 15)
    if vcv15 is None or vcv15 < 1.05:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vcv15_ge105_dry80_evstar_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Высокая дисперсия объёма 15д (CV объёма = {vcv15:.2f} ≥ 1.05)",
            f"сухая вечерняя звезда на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_clvac20_ge15_hv09_rc90_shoot_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a shooting star under positive 20d CLV lag-1 autocorrelation and range compression.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 100 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=25(o10), tr=+1.47%, oW=80.0%, oo=+2.73%, oP=12.20, all=+1.97%, aW=76.0%, aP=4.08,
      ex=+1.29%, H=(+1.24,+2.65), tCl=+2.57, sh+=0.168, T=19 (24:+0.42, 25:+2.17, 26:+2.99),
      AP730 [PA|AP] (n=18, aW=88.9%, +2.58%, aP=20.08, ex=+1.59%, tCl=+3.70),
      10/10 stress [PA|AP] (RAW_BR/WD_FUT/AP730/CD3/CD7/HZ3/HZ7/HZ10/NND/EX_T2T),
      PLAT_RAW=11/27 PA / 10/27 AP,
      controls crushed (INV_L -2.47%, AC_N -0.28%, NO_AC -0.12%),
      OV_EX=0.400 (10/25), UQ_DIR=15 [PA|AP] (+1.45%, oW=83.3%, aP=2.88, ex=+0.67%),
      PORT50 SR 0.791->0.799 (+0.008), DD -94.1%->-93.8% (+0.3pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if rng0 <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng0
    lw = (min(last.open, last.close) - last.low) / rng0
    bf = abs(last.close - last.open) / rng0
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    rngs = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    clvac20 = _clv_lag1_autocorr(ws, 20)
    if clvac20 is None or clvac20 < 0.15:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvac20_ge15_hv09_rc90_shoot_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Автокорреляция CLV(lag 1) 20д (clvac₂₀ = {clvac20:+.2f} ≥ +0.15) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"падающая звезда на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_clvac15_ge30_dry85_bf90_nr7_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry green NR7 bar under strong 15d CLV lag-1 persistence and body compression.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM, 94.4% unique).

    Iter 100 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=54(o22), tr=+1.10%, oW=59.1%, oo=+1.98%, oP=2.75, all=+1.45%, aW=59.3%, aP=2.21,
      ex=+1.90%, H=(+1.02,+1.89), tCl=+1.33, sh+=0.171, T=38 (24:+1.97, 25:+0.09, 26:+1.98),
      AP730 [PA|AP] (n=40, oW=68.8%, oo=+3.05%, oP=4.38, +1.27%, aP=2.13, ex=+2.05%),
      RAW_BR/WD_FUT/AP730/CD3/CD7/NND/EX_T2T [PA|AP], HZ3/HZ7/HZ10 [PA],
      PLAT_RAW=7/27 PA / 3/27 AP,
      controls crushed (INV_S -1.88%, AC_N -0.21%, NO_AC -0.25%),
      OV_EX=0.056 (3/54), UQ_DIR=51 [PA|AP] (+1.69%, aW=60.8%, aP=2.52, ex=+1.95%),
      PORT50 SR 0.367->0.431 (+0.063), DD -61.3%->-61.6% (-0.3pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if last.close <= last.open or rng0 >= min(b.high - b.low for b in ws[-7:-1]):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in ws[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    clvac15 = _clv_lag1_autocorr(ws, 15)
    if clvac15 is None or clvac15 < 0.30:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvac15_ge30_dry85_bf90_nr7_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность CLV(lag 1) 15д (clvac₁₅ = {clvac15:+.2f} ≥ +0.30) и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            f"сухой зелёный NR7-бар на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, лонг)",
        ),
    )


def detect_swing_rskew15_m40_hv10_gc80_shoot_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume shooting star under negative 15d realized skewness and gap compression.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 100 (Iter 99 WL graduated; TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=66(o27), tr=+0.73%, oW=63.0%, oo=+1.10%, oP=2.26, all=+0.88%, aW=63.6%, aP=1.81,
      ex=+0.43%, H=(+0.78,+0.98), tCl=+1.85, sh+=0.137, T=38 (23:+1.02, 24:+0.88, 25:+0.64, 26:+1.04),
      AP730 [PA|AP] (n=45, oW=55.6%, oo=+1.03%, oP=1.90, +0.87%, aP=1.79, ex=+0.55%),
      10/10 stress [PA|AP] (RAW_BR/WD_FUT/AP730/CD3/CD7/HZ3/HZ7/HZ10/NND/EX_T2T),
      PLAT_RAW=15/27 PA / 7/27 AP,
      controls crushed (INV_L -1.42%, RS_P -0.36%, NO_RS -0.17%),
      OV_EX=0.409 (27/66), UQ_DIR=39 [PA|AP] (+0.93%, oW=81.2%, oo=+1.85%, oP=4.66, ex=+0.61%),
      PORT50 SR 0.791->0.800 (+0.009), DD -94.1%->-93.7% (+0.4pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if rng0 <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng0
    lw = (min(last.open, last.close) - last.low) / rng0
    bf = abs(last.close - last.open) / rng0
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    n = len(ws)
    gaps = [
        abs(ws[k].open - ws[k - 1].close) / ws[k - 1].close if ws[k - 1].close > 0.0 else 0.0
        for k in range(n - 20, n)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.80:
        return None
    rets = [
        (ws[k].close / ws[k - 1].close - 1.0) * 100.0 if ws[k - 1].close > 0.0 else 0.0
        for k in range(n - 15, n)
    ]
    rskew15 = _return_skewness(rets)
    if rskew15 > -0.40:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rskew15_m40_hv10_gc80_shoot_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Отрицательная асимметрия доходностей 15д (rskew₁₅ = {rskew15:+.2f} ≤ −0.40) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.80)",
            f"падающая звезда на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, шорт)",
        ),
    )


def detect_swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry doji after a 2d dip under strong 15d up-day volume share and CLV compression in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 100 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=40(o16), tr=+2.88%, oW=62.5%, oo=+1.12%, oP=2.04, all=+2.18%, aW=70.0%, aP=2.44,
      H=(+1.97,+2.38), tCl=+2.46, shc=0.250, sh+=0.406, T=5 (24:+3.52, 25:+1.81, 26:+0.66),
      AP730 [PA|AP] (n=22, aW=63.6%, +1.08%, aP=1.58),
      CD0/CD3/CD7/HZ3/NND/NO_MAR/EX_T2D [PA|AP],
      LOO_PA=5/5, PLAT=15/27 PA / 14/27 AP,
      controls crushed (INV_S -3.02%, UV_LO -0.28%, NO_UV +0.26%),
      OV_EX=0.300 (12/40), UQ_DIR=28 [PA|AP] (+1.02%, aW=64.3%, aP=1.52),
      PORT50 SR 2.789->2.723 (-0.066), DD -58.4%->-58.2% (+0.2pp).
      CROSS_#3: OKXEQ(20):-0.46%, YFEQ(59):+0.14%, TQBR(405):-0.49%, SP2Y(97):-0.95%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    bf = abs(last.close - last.open) / rng0 if rng0 > 0.0 else 0.0
    if not (bf <= 0.20 and last.close < ws[-3].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in ws[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    upvol15 = _up_volume_share(ws, 15)
    if upvol15 is None or upvol15 < 0.55:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Доля объёма на росте 15д (upvol₁₅ = {upvol15:.2f} ≥ 0.55) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"сухой доджи после 2д отката на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_vslp25_m40_dry95_doji_r2n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry doji after a 2d dip under declining 25d log-volume trend in crypto.

    Pure stdlib 2-factor crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``,
    zero compression filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 100 (Iter 99 WL graduated; OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=48(o20), tr=+0.65%, oW=75.0%, oo=+1.86%, oP=3.16, all=+1.15%, aW=64.6%, aP=1.76,
      H=(+0.63,+1.67), tCl=+1.12, shc=0.292, sh+=0.316, T=5 (24:+0.53, 25:+0.72, 26:+2.16),
      AP730 [PA|AP] (n=37, oW=80.0%, oo=+1.66%, oP=2.88, +1.44%, aP=2.19),
      CD0/CD3/CD7/HZ3/NND/NO_MAR/EX_T2D [PA|AP],
      LOO_PA=5/5, PLAT=12/27 PA / 10/27 AP,
      controls crushed (INV_S -1.71%, VS_P -0.83%, NO_VS -0.40%),
      OV_EX=0.312 (15/48), UQ_DIR=33 [PA] (+0.93%, oW=78.6%, oo=+1.94%, oP=4.32),
      PORT50 SR 2.789->2.726 (-0.063), DD -58.4%->-49.1% (+9.3pp).
      CROSS_#3: OKXEQ(23):+2.21% PA, YFEQ(77):-0.73%, TQBR(691):-0.57%, SP2Y(160):-1.16%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    bf = abs(last.close - last.open) / rng0 if rng0 > 0.0 else 0.0
    if not (bf <= 0.20 and last.close < ws[-3].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    vslp25 = _logvol_trend_slope(ws, 25)
    if vslp25 is None or vslp25 > -0.40:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vslp25_m40_dry95_doji_r2n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Затухание тренда log(объёма) 25д (vslp₂₅ = {vslp25:+.2f} ≤ −0.40)",
            f"сухой доджи после 2д отката на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, лонг)",
        ),
    )


def _return_lag1_autocorr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return lag-1 Pearson autocorrelation of signed close-to-close returns over trailing ``window`` bars."""
    if window < 10 or len(bars) < window + 1:
        return None
    tail = bars[-(window + 1) :]
    rets = [
        ((tail[k].close / tail[k - 1].close - 1.0) * 100.0) if tail[k - 1].close > 0.0 else 0.0
        for k in range(1, window + 1)
    ]
    xs = rets[:-1]
    ys = rets[1:]
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    num = dx = dy = 0.0
    for a, b_val in zip(xs, ys, strict=True):
        xa = a - mx
        yb = b_val - my
        num += xa * yb
        dx += xa * xa
        dy += yb * yb
    denom = math.sqrt(dx * dy)
    return num / denom if denom > 1e-12 else None


def _volume_weighted_return_skew(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return volume-weighted skewness of daily returns over positive-volume bars in trailing ``window``."""
    if window < 10 or len(bars) < window + 1:
        return None
    tail = bars[-(window + 1) :]
    pos_pairs = [
        (((tail[k].close / tail[k - 1].close - 1.0) * 100.0) if tail[k - 1].close > 0.0 else 0.0, tail[k].volume)
        for k in range(1, window + 1)
        if tail[k].volume > 0.0
    ]
    if len(pos_pairs) < max(8, int(window * 0.7)):
        return None
    sv = sum(v for _, v in pos_pairs)
    if sv <= 1e-12:
        return None
    mu = sum(r * v for r, v in pos_pairs) / sv
    m2 = sum(v * (r - mu) ** 2 for r, v in pos_pairs) / sv
    if m2 <= 1e-12:
        return None
    sd = math.sqrt(m2)
    return sum(v * ((r - mu) / sd) ** 3 for r, v in pos_pairs) / sv


def detect_swing_clvac25_ge30_rc90_ib_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a green inside bar under strong 25d CLV lag-1 persistence and range compression.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero volume filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 101 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=26(o11), tr=+2.33%, oW=72.7%, oo=+3.78%, oP=4.42, all=+2.94%, aW=73.1%, aP=5.18,
      ex=+1.98%, H=(+2.70,+3.19), tCl=+2.34, sh+=0.280, T=20 (24:+4.68, 25:+0.90, 26:+2.81),
      AP730 [PA|AP] (n=20, oW=75.0%, oo=+4.91%, oP=7.40, +2.42%, aP=3.97, ex=+1.74%),
      11/11 stress [PA|AP] (RAW_BR/WD_FUT/AP730/CD3/CD7/HZ3/HZ7/HZ10/EX_T2T/NND),
      PLAT=5/27 PA / 4/27 AP,
      3/3 controls crushed (INV_S -2.86%, AC_N +0.02%, NO_AC -0.12%),
      OV_EX=0.231 (6/26), UQ_DIR=20 [PA|AP] (+1.88%, aW=65.0%, aP=3.06, ex=+1.33%).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high < prev.high and last.low > prev.low and last.close > last.open):
        return None
    rngs = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    clvac25 = _clv_lag1_autocorr(ws, 25)
    if clvac25 is None or clvac25 < 0.30:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvac25_ge30_rc90_ib_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность CLV(lag 1) 25д (clvac₂₅ = {clvac25:+.2f} ≥ +0.30) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            "зелёный внутренний бар без фильтра объёма (TQBR, лонг)",
        ),
    )


def detect_swing_retac20_le25_dry80_gc85_shoot_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry shooting star under negative 20d return lag-1 autocorrelation and gap compression.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 101 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=109(o44), tr=+0.80%, oW=61.4%, oo=+1.16%, oP=2.95, all=+0.94%, aW=60.6%, aP=2.11,
      ex=+0.54%, H=(+0.88,+1.01), tCl=+2.45, sh+=0.095, T=51 (23:+2.46, 24:-0.09, 25:+1.27, 26:+1.16),
      AP730 [PA|AP] (n=81, aW=63.0%, +1.21%, aP=2.84, ex=+0.96%, tCl=+2.73),
      10/11 stress [PA|AP] (RAW_BR/WD_FUT/AP730/CD3/CD7/HZ7/HZ10/EX_T2T/NND),
      PLAT=17/27 PA / 9/27 AP,
      3/3 controls crushed (INV_L -1.57%, AC_P +0.04%, NO_AC +0.08%),
      OV_EX=0.174 (19/109), UQ_DIR=90 [PA|AP] (+0.76%, aW=57.8%, aP=1.83, ex=+0.44%),
      PORT50 DD -93.2%->-92.5% (+0.7pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if rng0 <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng0
    bf = abs(last.close - last.open) / rng0
    lw = (min(last.open, last.close) - last.low) / rng0
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    n = len(ws)
    gaps = [
        (abs(ws[j].open - ws[j - 1].close) / ws[j - 1].close) if ws[j - 1].close > 0.0 else 0.0
        for j in range(n - 20, n)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.85:
        return None
    retac20 = _return_lag1_autocorr(ws, 20)
    if retac20 is None or retac20 > -0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_retac20_le25_dry80_gc85_shoot_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Возвратность доходностей 20д (ret_ac₂₀ = {retac20:+.2f} ≤ −0.25) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.85)",
            f"сухая падающая звезда на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_vwsk20_p40_dry80_bf90_out_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry green outside bar under positive 20d volume-weighted return skew and body compression.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 101 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=63(o26), tr=+0.93%, oW=65.4%, oo=+1.10%, oP=2.29, all=+1.00%, aW=65.1%, aP=2.18,
      ex=+0.36%, H=(+1.04,+0.96), tCl=+2.01, sh+=0.149, T=39 (23:+4.08, 24:+0.47, 25:+0.96, 26:+1.22),
      AP730 [PA|AP] (n=37, aW=64.9%, +1.08%, aP=2.22),
      WD_FUT/AP730/CD3/CD7/HZ7/HZ10/EX_T2T/NND [PA|AP], HZ3 [PA],
      PLAT=15/27 PA / 10/27 AP,
      3/3 controls crushed (INV_S -1.65%, WS_N +0.70% ex=-0.41%, NO_WS +0.19%),
      OV_EX=0.302 (19/63), UQ_DIR=44 [PA|AP] (+0.83%, aW=61.4%, aP=1.93%),
      PORT50 DD -61.6%->-60.3% (+1.3pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high > prev.high and last.low < prev.low and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if (b.high - b.low) > 0.0 else 0.0
        for b in ws[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    vwsk20 = _volume_weighted_return_skew(ws, 20)
    if vwsk20 is None or vwsk20 < 0.40:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vwsk20_p40_dry80_bf90_out_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Полож. объёмно-взвеш. асимметрия доходностей 20д (vwsk₂₀ = {vwsk20:+.2f} ≥ +0.40) и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            f"сухой зелёный внешний бар на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, лонг)",
        ),
    )


def detect_swing_retac20_ge25_rc90_out_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a green outside bar under positive 20d return lag-1 autocorrelation and range compression.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero volume filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 101 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=35(o14), tr=+1.36%, oW=71.4%, oo=+2.32%, oP=5.05, all=+1.75%, aW=74.3%, aP=3.87,
      ex=+0.28%, H=(+1.26,+2.21), tCl=+2.49, sh+=0.307, T=24 (24:+1.34, 25:+1.17, 26:+2.21),
      AP730 [PA|AP] (n=26, aW=76.9%, +1.89%, aP=4.97, ex=+0.48%, tCl=+2.65),
      10/11 stress [PA|AP] (WD_FUT/AP730/CD3/CD7/HZ3/HZ7/HZ10/EX_T2T/NND),
      PLAT=18/27 PA / 12/27 AP,
      3/3 controls crushed (INV_S -2.46%, AC_N -0.17%, NO_AC +0.03%),
      OV_EX=0.229 (8/35), UQ_DIR=27 [PA] (+1.83%, aW=74.1%, aP=3.82).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high > prev.high and last.low < prev.low and last.close > last.open):
        return None
    rngs = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    retac20 = _return_lag1_autocorr(ws, 20)
    if retac20 is None or retac20 < 0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_retac20_ge25_rc90_out_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность доходностей 20д (ret_ac₂₀ = {retac20:+.2f} ≥ +0.25) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            "зелёный внешний бар без фильтра объёма (TQBR, лонг)",
        ),
    )


def detect_swing_retac20_le25_nr7_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red NR7 candle under negative 20d return lag-1 autocorrelation in crypto.

    Pure stdlib 2-factor crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``,
    zero volume filter, zero compression filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 101 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=54(o22), tr=+1.14%, oW=77.3%, oo=+1.99%, oP=3.48, all=+1.49%, aW=61.1%, aP=2.01,
      H=(+1.45,+1.53), tCl=+1.92, shc=0.315, sh+=0.385, T=5 (24:+1.23, 25:+1.08, 26:+1.99),
      AP730 [PA|AP] (n=41, oW=70.6%, oo=+1.81%, oP=2.74, +1.57%, aP=2.23),
      CD0/CD3/CD7/NO_MAR/EX_T2D/NND [PA|AP], HZ3 [PA],
      LOO=5/5 PA & 5/5 AP, PLAT=8/9 PA / 7/9 AP,
      3/3 controls crushed (INV_L -2.51%, AC_POS -0.80%, NO_AC +0.11%),
      OV_EX=0.407 (22/54), UQ_DIR=32 [PA|AP] (+0.94%, oW=76.9%, oo=+1.87%, oP=2.88).
      CROSS_#3: OKXEQ(55):-0.33%, YFEQ(72):-0.65%, TQBR(624):-0.30%, SP2Y(162):-0.10%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if last.close >= last.open or rng0 >= min(b.high - b.low for b in ws[-7:-1]):
        return None
    retac20 = _return_lag1_autocorr(ws, 20)
    if retac20 is None or retac20 > -0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_retac20_le25_nr7_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Возвратность доходностей 20д (ret_ac₂₀ = {retac20:+.2f} ≤ −0.25)",
            "красный NR7 без фильтра объёма (крипто 24/7, шорт)",
        ),
    )


def detect_swing_retac15_ge10_dry95_mstar_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry morning star under positive 15d return lag-1 autocorrelation in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``,
    zero compression filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 101 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=36(o15), tr=+2.82%, oW=73.3%, oo=+1.48%, oP=2.17, all=+2.26%, aW=72.2%, aP=2.57,
      H=(+2.77,+1.76), tCl=+1.60, shc=0.250, sh+=0.329, T=5 (24:+4.20, 25:+0.02, 26:+1.61),
      AP730 [PA|AP] (n=22, oW=77.8%, oo=+1.14%, oP=1.95, +1.03%, aP=1.58),
      CD0/CD3/CD7/HZ7/HZ10/NO_MAR/EX_T2D/NND [PA|AP],
      LOO=4/5 PA & 4/5 AP, PLAT=9/27 PA / 8/27 AP,
      4/4 controls crushed (INV_S -2.70%, AC_NEG -0.89%, NO_AC -0.25%, HV_VOL -1.35%),
      OV_EX=0.333 (12/36), UQ_DIR=24 [PA|AP] (+1.14%, aW=62.5%, aP=1.60).
      CROSS_#3: OKXEQ(13):-0.63%, YFEQ(36):+0.61%, TQBR(339):-0.49%, SP2Y(58):-0.51%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    b2, b1, last = ws[-3], ws[-2], ws[-1]
    r1 = b1.high - b1.low
    bf1 = abs(b1.close - b1.open) / r1 if r1 > 0.0 else 0.0
    if not (
        b2.close < b2.open
        and bf1 <= 0.30
        and last.close > last.open
        and last.close > (b2.open + b2.close) / 2.0
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    retac15 = _return_lag1_autocorr(ws, 15)
    if retac15 is None or retac15 < 0.10:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_retac15_ge10_dry95_mstar_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность доходностей 15д (ret_ac₁₅ = {retac15:+.2f} ≥ +0.10)",
            f"сухая утренняя звезда на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, лонг)",
        ),
    )


def _mean_signed_return_streak(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return mean signed consecutive return-sign streak length inside trailing ``window`` bars."""
    if window < 10 or len(bars) < window + 1:
        return None
    tail = bars[-(window + 1) :]
    st = 0
    tot = 0
    for k in range(1, window + 1):
        prev_c = tail[k - 1].close
        r = ((tail[k].close / prev_c - 1.0) * 100.0) if prev_c > 0.0 else 0.0
        if r > 0.0:
            st = st + 1 if st > 0 else 1
        elif r < 0.0:
            st = st - 1 if st < 0 else -1
        else:
            st = 0
        tot += st
    return tot / window


def _gkp_intraday_ratio(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return Garman-Klass to Parkinson intraday variance ratio over trailing ``window`` bars."""
    if window < 5 or len(bars) < window:
        return None
    ln2 = math.log(2.0)
    gk_c = 2.0 * ln2 - 1.0
    pk_d = 4.0 * ln2
    min_valid = 4 if window <= 5 else max(8, int(window * 0.7))
    gk_sum = pk_sum = 0.0
    valid = 0
    for b in bars[-window:]:
        if b.high > b.low > 0.0 and b.open > 0.0 and b.close > 0.0:
            hl = math.log(b.high / b.low)
            co = math.log(b.close / b.open)
            gk_sum += max(0.0, 0.5 * hl * hl - gk_c * co * co)
            pk_sum += (hl * hl) / pk_d
            valid += 1
    if valid < min_valid or pk_sum <= 1e-12:
        return None
    return gk_sum / pk_sum


def _volume_lag1_autocorr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return lag-1 Pearson autocorrelation of log1p(volume) over trailing ``window`` bars."""
    if window < 10 or len(bars) < window:
        return None
    lvs = [math.log1p(max(0.0, b.volume)) for b in bars[-window:]]
    xs = lvs[:-1]
    ys = lvs[1:]
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    num = dx = dy = 0.0
    for a, b_val in zip(xs, ys, strict=True):
        xa = a - mx
        yb = b_val - my
        num += xa * yb
        dx += xa * xa
        dy += yb * yb
    denom = math.sqrt(dx * dy)
    return num / denom if denom > 1e-12 else None


def detect_swing_srun20_p110_rc90_nr7_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red NR7 bar after sustained positive 20d return sign-run persistence under range coil.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, zero volume filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 102 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=41(o17), tr=+1.17%, oW=64.7%, oo=+2.45%, oP=5.83, all=+1.70%, aW=65.9%, aP=3.39,
      ex=+0.64%, H=(+0.84,+2.53), tCl=+2.89, shc=0.073, sh+=0.197, T=28 (24:+1.52, 25:+0.75, 26:+2.50),
      AP730 [PA|AP] (n=31, oW=76.9%, oo=+3.51%, oP=17.77, +1.76%, aP=3.60, ex=+0.64%, tCl=+2.45),
      10/11 stress [PA|AP] (CD0/CD3/CD7/HZ3/HZ7/HZ10/WD_FUT/NO_MAR/EX_T2T/NND),
      PLAT=19/27 PA / 14/27 AP,
      3/3 controls crushed (NO_SRUN +0.06% [--], SRUN_NEG +0.20% [--], NO_RC +0.55% [PA] ex=-0.07%),
      OV_EX=0.244 (10/41), UQ_DIR=31 [PA|AP] (+1.52%, oP=5.81, ex=+0.30%, tCl=+1.99).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rngs = [b.high - b.low for b in ws[-20:]]
    if last.close >= last.open or rngs[-1] >= min(rngs[-7:-1]):
        return None
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    srun20 = _mean_signed_return_streak(ws, 20)
    if srun20 is None or srun20 < 1.10:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_srun20_p110_rc90_nr7_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Серийная персистентность роста 20д (srun₂₀ = {srun20:+.2f} ≥ +1.10) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            "красный NR7 без фильтра объёма (TQBR, шорт)",
        ),
    )


def detect_swing_retac15_le25_dry80_gc80_piercing_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry piercing pattern under negative 15d return lag-1 autocorrelation and gap coil.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 102 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=31(o13), tr=+1.20%, oW=76.9%, oo=+1.84%, oP=7.95, all=+1.46%, aW=71.0%, aP=3.83,
      ex=+0.36%, H=(+0.79,+2.10), tCl=+3.22, shc=0.097, sh+=0.175, T=24 (23:+1.66, 24:+0.91, 25:+2.29, 26:+0.72),
      AP730 [PA|AP] (n=21, oW=66.7%, oo=+1.07%, oP=3.81, +1.69%, aP=5.10, ex=+0.41%, tCl=+3.05),
      PLAT=19/27 PA / 18/27 AP,
      3/3 controls crushed (NO_RAC -0.15%, RAC_POS -0.65%, NO_GC -0.02%),
      OV_EX=0.387 (12/31), UQ_DIR=19 [PA|AP] (+1.17%, oP=6.34, tCl=+2.07),
      PORT50 SR 0.433->0.458 (+0.025) DD -68.8%->-68.3% (+0.6pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (
        prev.close < prev.open
        and last.close > last.open
        and last.open < prev.close
        and last.close > (prev.open + prev.close) / 2.0
        and last.close < prev.open
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    n = len(ws)
    gaps = [
        (abs(ws[j].open - ws[j - 1].close) / ws[j - 1].close) if ws[j - 1].close > 0.0 else 0.0
        for j in range(n - 20, n)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.80:
        return None
    retac15 = _return_lag1_autocorr(ws, 15)
    if retac15 is None or retac15 > -0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_retac15_le25_dry80_gc80_piercing_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Возвратность доходностей 15д (ret_ac₁₅ = {retac15:+.2f} ≤ −0.25) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.80)",
            f"сухой просвет в облаках на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, лонг)",
        ),
    )


def detect_swing_gkp20_ge120_dry80_hi5_fail_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry 5d failed-high reversal under high 20d Garman-Klass/Parkinson churn ratio.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, zero compression filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 102 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=25(o10), tr=+1.28%, oW=70.0%, oo=+1.67%, oP=7.09, all=+1.43%, aW=72.0%, aP=3.24,
      ex=+0.88%, H=(+1.58,+1.30), tCl=+1.82, shc=0.160, sh+=0.264, T=17 (24:+3.10, 25:+0.05, 26:+1.53),
      AP730 [PA|AP] (n=19, oW=62.5%, oo=+1.92%, oP=6.60, +0.91%, aP=2.30, ex=+0.58%),
      RAW_BR/WD_FUT/CD0/CD3/CD7/HZ7/NO_MAR/EX_T2T/NND [PA|AP],
      PLAT=11/27 PA / 8/27 AP,
      3/3 controls crushed (NO_GKP -0.05%, GKP_LO -0.25%, NO_VOL +0.12%),
      OV_EX=0.360 (9/25), UQ_DIR=16 [PA] (+1.37%, oW=85.7%, aW=81.2%, ex=+0.46%).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    prev_hi5 = max(b.high for b in ws[-6:-1])
    if not (last.high > prev_hi5 and last.close < prev_hi5 and last.close < last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    gkp20 = _gkp_intraday_ratio(ws, 20)
    if gkp20 is None or gkp20 < 1.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_gkp20_ge120_dry80_hi5_fail_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Шум внутри дня 20д (GK/Parkinson = {gkp20:.2f} ≥ 1.20)",
            f"сухой ложный пробой 5д макс. на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_vac25_ge15_dry105_rc90_piercing_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a piercing pattern under 25d volume lag-1 autocorrelation and range coil in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``,
    zero EMA/SMA(50)/VoV/TTM).

    Iter 102 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=24(o10), tr=+2.19%, oW=80.0%, oo=+3.76%, oP=9.42, all=+2.84%, aW=75.0%, aP=4.10,
      H=(+2.61,+3.08), tCl=+2.68, shc=0.292, sh+=0.309, T=5 (24:+2.13, 25:+3.86, 26:+1.17),
      AP730 [PA|AP] (n=15, oW=83.3%, oo=+3.47%, oP=44.11, +4.14%, aP=8.23),
      11/11 stress [PA|AP], LOO=5/5 PA & 5/5 AP, PLAT=17/27 PA / 17/27 AP,
      OV_EX=0.333 (8/24), UQ_DIR=16 [PA|AP] (+3.05%, oW=85.7%, aW=81.2%, aP=3.94),
      PORT50 SR 2.653->2.733 (+0.080) DD -65.6%->-64.5% (+1.0pp).
      Caveat: NO_VAC n=25 (+2.36%, oP=2.65) vs n=24 (+2.84%, oP=9.42), VAC_NEG=NONE.
      CROSS_#3: OKXEQ(5):-0.73%, YFEQ(16):+1.01%, TQBR(159):-0.34%, SP2Y(46):-0.33%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 30:
        return None
    prev, last = ws[-2], ws[-1]
    if not (
        prev.close < prev.open
        and last.close > last.open
        and last.open < prev.close
        and last.close > (prev.open + prev.close) / 2.0
        and last.close < prev.open
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 1.05:
        return None
    rngs = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    vac25 = _volume_lag1_autocorr(ws, 25)
    if vac25 is None or vac25 < 0.15:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vac25_ge15_dry105_rc90_piercing_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность объёма 25д (vac₂₅ = {vac25:+.2f} ≥ +0.15) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"просвет в облаках на объёме {last.volume / avg_vol:.2f}× ≤ 1.05× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_gkpr20_ge115_hv10_doji_r2p_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume doji after 2d rally under expanding GK/Parkinson churn ratio (5/20) in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``,
    zero compression filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 102 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=31(o13), tr=+2.14%, oW=61.5%, oo=+1.92%, oP=2.65, all=+2.05%, aW=64.5%, aP=3.04,
      H=(+2.05,+2.05), tCl=+2.56, shc=0.323, sh+=0.336, T=5 (24:+4.29, 25:+0.35, 26:+2.02),
      AP730 [PA|AP] (n=24, oW=70.0%, oo=+2.75%, oP=5.10, +1.40%, aP=2.37),
      11/11 stress [PA|AP], LOO=5/5 PA & 5/5 AP,
      3/3 controls crushed (NO_GKPR -0.48%, GKPR_LO -0.68%, NO_VOL +0.59% aP=1.33),
      OV_EX=0.419 (13/31), UQ_DIR=18 [PA|AP] (+2.06%, oW=75.0%, oP=5.19),
      PORT50 DD -99.4%->-94.1% (+5.3pp).
      CROSS_#3: OKXEQ(26):-0.69%, YFEQ(46):+0.67%, TQBR(222):-0.10%, SP2Y(69):-0.34%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if rng0 <= 0.0:
        return None
    bf = abs(last.close - last.open) / rng0
    if not (bf <= 0.20 and last.close > ws[-3].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    g5 = _gkp_intraday_ratio(ws, 5)
    g20 = _gkp_intraday_ratio(ws, 20)
    if g5 is None or g20 is None or g20 <= 1e-12:
        return None
    gkpr20 = g5 / g20
    if gkpr20 < 1.15:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_gkpr20_ge115_hv10_doji_r2p_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Рост внутридневного шума GK/Parkinson (5/20 = {gkpr20:.2f} ≥ 1.15)",
            f"доджи после 2д роста на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (крипто 24/7, шорт)",
        ),
    )


def _price_impact_asymmetry(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return normalized up-vs-down aggregate Amihud impact asymmetry over trailing ``window`` bars."""
    if window < 10 or len(bars) < window:
        return None
    u_r = u_v = d_r = d_v = 0.0
    nu = nd = 0
    for b in bars[-window:]:
        if b.volume <= 0.0 or b.open <= 0.0 or b.close <= 0.0:
            continue
        r_abs = abs(math.log(b.close / b.open))
        if b.close > b.open:
            u_r += r_abs
            u_v += b.volume
            nu += 1
        elif b.close < b.open:
            d_r += r_abs
            d_v += b.volume
            nd += 1
    if nu < 3 or nd < 3 or u_v <= 1e-12 or d_v <= 1e-12:
        return None
    iu = u_r / u_v
    idn = d_r / d_v
    tot = iu + idn
    return (iu - idn) / tot if tot > 1e-12 else None


def _volume_mean_median_ratio(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return mean(volume) / median(volume) burstiness ratio over trailing ``window`` bars."""
    if window < 10 or len(bars) < window:
        return None
    pos = sorted(b.volume for b in bars[-window:] if b.volume > 0.0)
    if len(pos) < max(8, int(window * 0.7)):
        return None
    m = len(pos)
    med = pos[m // 2] if m % 2 == 1 else 0.5 * (pos[m // 2 - 1] + pos[m // 2])
    if med <= 1e-12:
        return None
    return (sum(pos) / m) / med


def _rolling_vwap_dev_zscore(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return z-score of last close relative to trailing ``window`` typical-price VWAP."""
    if window < 10 or len(bars) < window:
        return None
    pairs = [((b.high + b.low + b.close) / 3.0, b.volume) for b in bars[-window:] if b.volume > 0.0]
    if len(pairs) < max(8, int(window * 0.7)):
        return None
    sv = sum(v for _, v in pairs)
    if sv <= 1e-12:
        return None
    vwap = sum(t * v for t, v in pairs) / sv
    var = sum(v * (t - vwap) ** 2 for t, v in pairs) / sv
    if var <= 1e-12:
        return None
    return (bars[-1].close - vwap) / math.sqrt(var)


def detect_swing_gkp15_le94_hv10_cc90_ib_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a high-volume green inside bar under low 15d GK/Parkinson churn and CLV compression.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 103 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=37(o15), tr=+1.25%, oW=80.0%, oo=+3.13%, oP=5.69, all=+2.02%, aW=64.9%, aP=2.80,
      ex=+0.85%, H=(+0.99,+2.99), tCl=+1.92, shc=0.054, sh+=0.163, T=27 (23:+1.07, 24:+1.40, 25:+2.54, 26:+3.46),
      AP730 [PA|AP] (n=16, oW=57.1%, oo=+2.92%, oP=3.04, +2.88%, aP=5.22, ex=+0.81%),
      10/11 stress [PA|AP], PLAT=13/27 PA / 12/27 AP,
      3/3 controls crushed (NO_GKP -0.14%, GKP_HI -0.38%, NO_VOL [PA] ex=-0.02%),
      OV_EX=0.135 (5/37), UQ_DIR=32 [PA|AP] (+1.73%, ex=+0.56%),
      PORT50 SR 0.458->0.466 (+0.007) DD -68.3%->-67.2% (+1.1pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high < prev.high and last.low > prev.low and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    clvs = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    gkp15 = _gkp_intraday_ratio(ws, 15)
    if gkp15 is None or gkp15 > 0.94:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_gkp15_le94_hv10_cc90_ib_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Низкий внутридневной шум 15д (GK/Parkinson = {gkp15:.2f} ≤ 0.94) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"зелёный внутренний бар на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, лонг)",
        ),
    )


def detect_swing_vac15_le30_gc80_ib_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a green inside bar under negative 15d volume lag-1 autocorrelation and gap coil.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, no volume filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 103 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=30(o12), tr=+0.96%, oW=75.0%, oo=+1.45%, oP=2.68, all=+1.16%, aW=66.7%, aP=2.17,
      ex=+0.79%, H=(+0.67,+1.65), tCl=+1.56, shc=0.067, sh+=0.148, T=23 (24:+0.98, 25:+1.26, 26:+1.18),
      AP730 [PA|AP] (n=22, oW=77.8%, oo=+1.45%, oP=2.37, +1.22%, aP=2.23, ex=+0.95%),
      10/11 stress [PA|AP], PLAT=7/27 PA / 6/27 AP,
      3/3 controls crushed (NO_VAC -0.23%, VAC_POS +0.04%, NO_COMP -0.22%),
      OV_EX=0.000 (0/30), UQ_DIR=30 [PA|AP],
      PORT50 SR 0.458->0.492 (+0.033).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high < prev.high and last.low > prev.low and last.close > last.open):
        return None
    n = len(ws)
    gaps = [
        (abs(ws[j].open - ws[j - 1].close) / ws[j - 1].close) if ws[j - 1].close > 0.0 else 0.0
        for j in range(n - 20, n)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.80:
        return None
    vac15 = _volume_lag1_autocorr(ws, 15)
    if vac15 is None or vac15 > -0.30:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vac15_le30_gc80_ib_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Антикорреляция объёма 15д (vac₁₅ = {vac15:+.2f} ≤ −0.30) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.80)",
            "зелёный внутренний бар без фильтра объёма (TQBR, лонг)",
        ),
    )


def detect_swing_srun25_m110_hv09_gc80_brk5_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a 5d-high green breakout after prolonged bearish sign-run streak and gap coil.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 103 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=49(o20), tr=+1.20%, oW=70.0%, oo=+1.96%, oP=2.31, all=+1.51%, aW=65.3%, aP=2.14,
      ex=+0.41%, H=(+1.83,+1.21), tCl=+1.25, shc=0.082, sh+=0.198, T=30 (23:-0.65, 24:+1.28, 25:+1.90, 26:+1.89),
      AP730 [PA|AP] (n=28, oW=66.7%, oo=+2.85%, oP=2.54, +1.90%, aP=2.23, ex=+1.75%),
      9/11 stress [PA|AP], PLAT=23/27 PA / 16/27 AP,
      3/3 controls crushed (NO_SRUN +0.04%, SRUN_POS -0.51%, NO_VOL [PA] ex=-0.11%),
      OV_EX=0.184 (9/49), UQ_DIR=40 [PA|AP] (+1.36%, ex=+0.37%).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 26:
        return None
    last = ws[-1]
    if not (last.close > last.open and last.close > max(b.high for b in ws[-6:-1])):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    n = len(ws)
    gaps = [
        (abs(ws[j].open - ws[j - 1].close) / ws[j - 1].close) if ws[j - 1].close > 0.0 else 0.0
        for j in range(n - 20, n)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.80:
        return None
    srun25 = _mean_signed_return_streak(ws, 25)
    if srun25 is None or srun25 > -1.10:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_srun25_m110_hv09_gc80_brk5_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Серийное истощение снижения 25д (srun₂₅ = {srun25:+.2f} ≤ −1.10) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.80)",
            f"зелёный пробой 5д макс. на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, лонг)",
        ),
    )


def detect_swing_imp20_m30_dry85_gc80_hammer_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry hammer after downside-skewed Amihud price-impact asymmetry and gap coil.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 103 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=29(o12), tr=+1.36%, oW=58.3%, oo=+2.73%, oP=3.33, all=+1.93%, aW=62.1%, aP=2.72,
      ex=+1.34%, H=(+1.13,+2.68), tCl=+1.79, shc=0.103, sh+=0.277, T=22 (23:-3.12, 24:+0.66, 25:+2.33, 26:+2.68),
      AP730 [PA|AP] (n=22, oW=55.6%, oo=+1.05%, oP=1.81, +2.51%, aP=3.77, ex=+1.62%),
      8/11 stress [PA|AP], PLAT=6/27 PA & AP,
      3/3 controls crushed (NO_IMP -0.56%, IMP_POS -0.91%, NO_VOL [--] +0.77%),
      OV_EX=0.000 (0/29), UQ_DIR=29 [PA|AP],
      PORT50 SR 0.458->0.561 (+0.103) DD -68.3%->-54.6% (+13.6pp).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if rng0 <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng0
    uw = (last.high - max(last.open, last.close)) / rng0
    bf = abs(last.close - last.open) / rng0
    if not (lw >= 0.50 and bf <= 0.35 and uw <= 0.20 and last.close < ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    n = len(ws)
    gaps = [
        (abs(ws[j].open - ws[j - 1].close) / ws[j - 1].close) if ws[j - 1].close > 0.0 else 0.0
        for j in range(n - 20, n)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.80:
        return None
    imp20 = _price_impact_asymmetry(ws, 20)
    if imp20 is None or imp20 > -0.30:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_imp20_m30_dry85_gc80_hammer_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес импакта падения 20д (imp_asym₂₀ = {imp20:+.2f} ≤ −0.30) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.80)",
            f"сухой молот после 5д снижения на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, лонг)",
        ),
    )


def detect_swing_imp15_p10_hv10_ib_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a high-volume green inside bar under upside Amihud price-impact asymmetry in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``,
    zero compression filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 103 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=26(o11), tr=+2.95%, oW=72.7%, oo=+1.92%, oP=4.67, all=+2.52%, aW=69.2%, aP=4.03,
      H=(+3.30,+1.74), tCl=+2.13, shc=0.231, sh+=0.298, T=5 (24:+4.32, 25:+1.11, 26:+1.29),
      AP730 [PA|AP] (n=15, oW=66.7%, oo=+2.40%, +1.19%, aP=2.00),
      10/11 stress [PA|AP], LOO=5/5 PA & 5/5 AP, PLAT=7/27 PA / 5/27 AP,
      3/3 controls crushed (NO_IMP -0.55%, IMP_NEG -1.63%, NO_VOL -0.37%),
      OV_EX=0.269 (7/26), UQ_DIR=19 [PA|AP] (+1.89%, aP=2.95),
      PORT50 SR 1.718->1.754 (+0.036) DD 0.0pp.
      CROSS_#3: OKXEQ(21):+0.72%, YFEQ(9):+1.74%, TQBR(101):-0.31%, SP2Y(51):-0.38%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high < prev.high and last.low > prev.low and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    imp15 = _price_impact_asymmetry(ws, 15)
    if imp15 is None or imp15 < 0.10:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_imp15_p10_hv10_ib_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес импакта роста 15д (imp_asym₁₅ = {imp15:+.2f} ≥ +0.10)",
            f"зелёный внутренний бар на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a high-volume green marubozu under smooth volume (mean/median <= 1.05) and CLV coil in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 103 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=42(o17), tr=+1.62%, oW=64.7%, oo=+1.26%, oP=2.22, all=+1.47%, aW=64.3%, aP=1.93,
      H=(+1.41,+1.53), tCl=+1.81, shc=0.333, sh+=0.278, T=5 (24:+1.35, 25:+2.26, 26:+0.49),
      AP730 [PA|AP] (n=25, oW=60.0%, oo=+0.49%, +1.56%, aP=2.36),
      LOO=5/5 PA & 5/5 AP, PLAT=20/27 PA & 20/27 AP, EX_T2D [PA|AP] (+2.04%),
      3/3 controls crushed (NO_VMM +0.28%, VMM_HI -2.48%, NO_VOL +0.44%),
      OV_EX=0.310 (13/42), PORT50 DD -64.5%->-59.8% (+4.8pp).
      CROSS_#3: OKXEQ(41):+0.61%, YFEQ(32):+0.93%, TQBR(98):-0.60%, SP2Y(93):-0.75%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if rng0 <= 0.0 or not (last.close > last.open and abs(last.close - last.open) / rng0 >= 0.70):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    clvs = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    vmm20 = _volume_mean_median_ratio(ws, 20)
    if vmm20 is None or vmm20 > 1.05:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ровный объём 20д (mean/median = {vmm20:.2f} ≤ 1.05) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"зелёный марубозу на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_vwz20_p130_dry95_mstar_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry morning star while close leads rolling 20d typical-price VWAP by >= +1.30 sigma in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``,
    zero compression filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 103 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=30(o12), tr=+2.30%, oW=75.0%, oo=+1.18%, oP=3.05, all=+1.85%, aW=70.0%, aP=3.42,
      H=(+2.67,+1.02), tCl=+1.75, shc=0.433, sh+=0.323, T=5 (24:+4.67, 25:+0.75, 26:+1.25),
      AP730 [PA|AP] (n=23, oW=70.0%, oo=+1.00%, +0.99%, aP=2.08),
      PLAT=10/27 PA & AP, 3/3 controls crushed (NO_VWZ -0.25%, VWZ_NEG=NONE, NO_VOL +0.67%),
      OV_EX=0.300 (9/30), UQ_DIR=21 [PA|AP] (+0.93%, aP=2.17).
      Caveat: LOO=3/5, EX_T2D [PA], PORT50 dSR=-0.012.
      CROSS_#3: OKXEQ(18):+0.22%, YFEQ(37):+0.32%, TQBR(226):-0.50%, SP2Y(73):-0.89%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    b2, b1, last = ws[-3], ws[-2], ws[-1]
    rng1 = b1.high - b1.low
    bf1 = (abs(b1.close - b1.open) / rng1) if rng1 > 0.0 else 0.0
    if not (b2.close < b2.open and bf1 <= 0.30 and last.close > last.open and last.close > (b2.open + b2.close) / 2.0):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    vwz20 = _rolling_vwap_dev_zscore(ws, 20)
    if vwz20 is None or vwz20 < 1.30:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vwz20_p130_dry95_mstar_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Закрытие выше 20д VWAP (z = {vwz20:+.2f} ≥ +1.30σ)",
            f"сухая утренняя звезда на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, лонг)",
        ),
    )


def _pearson_pair_corr(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    """Return Pearson correlation for two equal-length series (minimum 8 points)."""
    n = len(xs)
    if n < 8 or n != len(ys):
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    num = dx = dy = 0.0
    for a, b_val in zip(xs, ys, strict=True):
        xa = a - mx
        yb = b_val - my
        num += xa * yb
        dx += xa * xa
        dy += yb * yb
    denom = math.sqrt(dx * dy)
    return num / denom if denom > 1e-12 else None


def _lo_mackinlay_vr3(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return Lo-MacKinlay variance ratio VR(3) over trailing ``window`` 1-day log returns."""
    if window < 12 or len(bars) < window + 1:
        return None
    seg = bars[-(window + 1) :]
    log_cs = [math.log(b.close) if b.close > 0.0 else 0.0 for b in seg]
    r1 = [log_cs[k] - log_cs[k - 1] for k in range(1, len(log_cs))]
    r3 = [log_cs[k] - log_cs[k - 3] for k in range(3, len(log_cs))]
    m1 = sum(r1) / len(r1)
    v1 = sum((x - m1) ** 2 for x in r1) / len(r1)
    if v1 <= 1e-16:
        return None
    m3 = sum(r3) / len(r3)
    v3 = sum((x - m3) ** 2 for x in r3) / len(r3)
    return v3 / (3.0 * v1)


def _ret_vol_corr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return Pearson correlation between 1-day pct returns and log1p(volume)."""
    if window < 8 or len(bars) < window + 1:
        return None
    n = len(bars)
    rets = [
        ((bars[j].close / bars[j - 1].close - 1.0) * 100.0) if bars[j - 1].close > 0.0 else 0.0
        for j in range(n - window, n)
    ]
    lvs = [math.log1p(max(0.0, bars[j].volume)) for j in range(n - window, n)]
    return _pearson_pair_corr(rets, lvs)


def _vol_range_corr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return Pearson correlation between log1p(volume) and log(high/low)."""
    if window < 8 or len(bars) < window:
        return None
    seg = bars[-window:]
    lvs = [math.log1p(max(0.0, b.volume)) for b in seg]
    hl_logs = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in seg]
    return _pearson_pair_corr(lvs, hl_logs)


def detect_swing_imp25_p15_hv09_nr7_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red NR7 bar on elevated volume under upside Amihud price-impact asymmetry.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, no compression filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 104 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=49(o20), tr=+2.09%, oW=60.0%, oo=+1.35%, oP=2.36, all=+1.79%, aW=67.3%, aP=3.19,
      ex=+1.18%, H=(+1.91,+1.67), tCl=+2.90, shc=0.061, sh+=0.107, T=33 (4/4y>+0.78%),
      AP730 [PA|AP] (n=30, +1.73%, aP=3.41, ex=+0.84%),
      PLAT=9/27 PA & AP, 3/3 controls crushed (NO_IMP +0.16%, IMP_NEG +0.34%, NO_VOL -0.15%),
      OV_EX=0.388 (19/49), UQ_DIR=30 [PA|AP] (+1.62%, ex=+0.71%),
      PORT50 SR 0.807->0.818 (+0.010) DD +0.7pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 26:
        return None
    last = ws[-1]
    rngs = [b.high - b.low for b in ws[-7:]]
    if last.close >= last.open or rngs[-1] >= min(rngs[:-1]):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    imp25 = _price_impact_asymmetry(ws, 25)
    if imp25 is None or imp25 < 0.15:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_imp25_p15_hv09_nr7_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перевес импакта роста 25д (imp_asym₂₅ = {imp25:+.2f} ≥ +0.15)",
            f"красный NR7 на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_vr3_20_ge135_hv09_shoot_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a shooting star when Lo-MacKinlay VR(3, 20) >= 1.35 on >= 0.90x volume.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, no compression filter, zero EMA/SMA(50)/VoV/TTM).

    Iter 104 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=87(o35), tr=+1.75%, oW=71.4%, oo=+0.84%, oP=1.92, all=+1.38%, aW=71.3%, aP=2.58,
      ex=+0.30%, H=(+1.79,+0.99), tCl=+3.25, shc=0.046, sh+=0.069, T=45,
      AP730 [PA|AP] (n=48, +0.83%, aW=70.8%, aP=1.83),
      PLAT=16/27 PA / 11/27 AP, 3/3 controls crushed (NO_VR3 -0.18%, VR3_LO -0.41%, NO_VOL ex=-0.33%),
      OV_EX=0.345 (30/87), UQ_DIR=57 [PA|AP] (+0.98%, ex=+0.28%),
      PORT50 SR 0.807->0.813 (+0.005) DD +0.4pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if rng0 <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng0
    bf = abs(last.close - last.open) / rng0
    lw = (min(last.open, last.close) - last.low) / rng0
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    vr3 = _lo_mackinlay_vr3(ws, 20)
    if vr3 is None or vr3 < 1.35:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vr3_20_ge135_hv09_shoot_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перегретый трендовый режим 20д (Lo-MacKinlay VR(3) = {vr3:.2f} ≥ 1.35)",
            f"падающая звезда на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_vr3_15_ge135_dry80_cc90_shoot_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry shooting star under Lo-MacKinlay VR(3, 15) >= 1.35 and CLV coil.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, zero overlap vs hv09 variant, zero EMA/SMA(50)/VoV/TTM).

    Iter 104 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=54(o22), tr=+0.77%, oW=72.7%, oo=+1.43%, oP=2.66, all=+1.04%, aW=68.5%, aP=2.03,
      ex=+0.34%, H=(+0.85,+1.23), tCl=+1.68, shc=0.074, sh+=0.178, T=34,
      AP730/WD_FUT/NO_MAR/EX_T2T/CD3/CD7/HZ3/HZ7/HZ10 10/11 [PA|AP],
      PLAT=12/27 PA / 9/27 AP, 3/3 controls crushed (NO_VR3 -0.13%, VR3_LO +0.16%, NO_VOL [--]),
      OV_EX=0.167 (9/54), UQ_DIR=45 [PA|AP] (+0.51%, ex=+0.14%).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if rng0 <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng0
    bf = abs(last.close - last.open) / rng0
    lw = (min(last.open, last.close) - last.low) / rng0
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    clvs = [
        ((b.close - b.low) - (b.high - b.close)) / (b.high - b.low) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    vr3 = _lo_mackinlay_vr3(ws, 15)
    if vr3 is None or vr3 < 1.35:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vr3_15_ge135_dry80_cc90_shoot_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перегретый режим 15д (Lo-MacKinlay VR(3) = {vr3:.2f} ≥ 1.35) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"сухая падающая звезда на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_gkpr15_le92_dry80_bf90_grn_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry red reversal bar after green bar under falling GK/Parkinson noise ratio and body coil.

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 104 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=44(o18), tr=+0.90%, oW=66.7%, oo=+2.55%, oP=4.31, all=+1.57%, aW=65.9%, aP=2.73,
      ex=+0.60%, H=(+0.61,+2.53), tCl=+2.21, shc=0.045, sh+=0.101, T=34 (4/4y>+0.26%),
      AP730/WD_FUT/NO_MAR/CD3/CD7/HZ3/HZ7/HZ10 [PA|AP], PLAT=6/27 PA&AP,
      NO_GKPR -0.05%, GKPR_HI -0.14%, OV_EX=0.250 (11/44), UQ_DIR=33 [PA] (+0.64%).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (prev.close > prev.open and last.close < last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    g5 = _gkp_intraday_ratio(ws, 5)
    g15 = _gkp_intraday_ratio(ws, 15)
    if g5 is None or g15 is None or g15 <= 1e-12 or g5 / g15 > 0.92:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_gkpr15_le92_dry80_bf90_grn_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сжатие внутридневного шума GK/Parkinson (5/15 = {g5 / g15:.2f} ≤ 0.92) и тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            f"сухой красный разворот после зелёной на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_vr3_15_le65_hv10_rc90_hammer_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a high-volume hammer under mean-reverting Lo-MacKinlay VR(3, 15) <= 0.65 and range coil.

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, OV_EX=0.000, zero EMA/SMA(50)/VoV/TTM).

    Iter 104 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=33(o14), tr=+1.72%, oW=85.7%, oo=+1.12%, oP=3.19, all=+1.47%, aW=78.8%, aP=3.16,
      ex=+0.73%, H=(+1.66,+1.28), tCl=+2.51, shc=0.091, sh+=0.164, T=23 (4/4y>+1.21%),
      AP730 [PA] (n=17, oW=85.7%, oo=+1.31%, oP=4.97, +1.28%, ex=-0.02%),
      WD_FUT/NO_MAR/EX_T2T/CD3/CD7/HZ7/HZ10 [PA|AP], PLAT=12/27 PA / 9/27 AP,
      3/3 controls crushed (NO_VR3 +0.43%, VR3_HI=NONE, NO_VOL -0.21%),
      OV_EX=0.000 (0/33), UQ_DIR=33 [PA|AP],
      PORT50 SR 0.585->0.623 (+0.038) DD +2.5pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if rng0 <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng0
    bf = abs(last.close - last.open) / rng0
    uw = (last.high - max(last.open, last.close)) / rng0
    if not (lw >= 0.50 and bf <= 0.35 and uw <= 0.20 and last.close < ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    rngs = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    vr3 = _lo_mackinlay_vr3(ws, 15)
    if vr3 is None or vr3 > 0.65:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vr3_15_le65_hv10_rc90_hammer_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Возвратный режим 15д (Lo-MacKinlay VR(3) = {vr3:.2f} ≤ 0.65) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"молот после 5д снижения на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, лонг)",
        ),
    )


def detect_swing_rvc15_le05_dry95_bf90_hang_man_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry hanging man under negative 15d return-volume correlation and body coil in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 104 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=30(o12), tr=+1.07%, oW=58.3%, oo=+1.75%, oP=3.18, all=+1.34%, aW=60.0%, aP=2.21,
      H=(+1.29,+1.39), tCl=+1.94, shc=0.300, sh+=0.394, T=5 (24:+0.89, 25:+1.28, 26:+2.15),
      11/11 [PA|AP] (BASE/AP730/CD3/CD7/HZ3/HZ7/HZ10/NND/NO_MAR/EX_T2D),
      LOO=4/5 PA / 3/5 AP, PLAT=11/27 PA / 7/27 AP,
      NO_RVC +0.12% [--], RVC_POS -1.05% [--], C_NO_VOL [PA|AP] +1.68%,
      OV_EX=0.400 (12/30), PORT50 DD +0.7pp.
      CROSS_#3: OKXEQ(20):-0.22%, YFEQ(38):+1.18%, TQBR(271):-0.28%, SP2Y(98):-0.11%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng0 = last.high - last.low
    if rng0 <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng0
    bf = abs(last.close - last.open) / rng0
    if not (lw >= 0.50 and bf <= 0.35 and last.close > ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    rvc15 = _ret_vol_corr(ws, 15)
    if rvc15 is None or rvc15 > -0.05:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rvc15_le05_dry95_bf90_hang_man_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Дивергенция доходность/объём 15д (rvc₁₅ = {rvc15:+.2f} ≤ −0.05) и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            f"сухой повешенный после 5д роста на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_vrc20_le72_dry95_rc90_red_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry red-to-green reversal under weak 20d volume-range coupling and range coil in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, zero EMA/SMA(50)/VoV/TTM).

    Iter 104 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=43(o18), tr=+1.67%, oW=66.7%, oo=+0.99%, oP=2.04, all=+1.39%, aW=65.1%, aP=2.16,
      H=(+1.67,+1.12), tCl=+1.81, shc=0.326, sh+=0.337, T=5 (24:+0.05, 25:+2.30, 26:+0.99),
      10/11 [PA|AP] (AP730/CD3/CD7/HZ7/HZ10/NND/NO_MAR/EX_T2D),
      LOO=4/5 PA & 4/5 AP, PLAT=9/27 PA / 7/27 AP,
      NO_VRC -0.59%, VRC_HI -1.40%, C_NO_VOL [PA|AP] +0.89%,
      OV_EX=0.419 (18/43), UQ_DIR=25 [PA] (+0.58%), PORT50 DD +2.5pp.
      CROSS_#3: 4/4 negative (OKXEQ(35):-0.94%, YFEQ(148):-1.05%, TQBR(937):-0.52%, SP2Y(327):-0.52%).
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (prev.close < prev.open and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    rngs = [b.high - b.low for b in ws[-20:]]
    r20 = sum(rngs) / 20.0
    if r20 <= 1e-12 or (sum(rngs[-5:]) / 5.0) / r20 > 0.90:
        return None
    vrc20 = _vol_range_corr(ws, 20)
    if vrc20 is None or vrc20 > 0.72:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vrc20_le72_dry95_rc90_red_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Слабая связь объём/диапазон 20д (vrc₂₀ = {vrc20:+.2f} ≤ 0.72) и сжатие диапазона (5/20 = {(sum(rngs[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухой зелёный разворот после красной на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, лонг)",
        ),
    )


def _body_vol_corr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Pearson correlation of ``|log(close/open)|`` and ``log1p(volume)`` over ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    sub = bars[-window:]
    oc_abs = [
        abs(math.log(b.close / b.open)) if b.open > 0.0 and b.close > 0.0 else 0.0
        for b in sub
    ]
    lv = [math.log1p(max(0.0, b.volume)) for b in sub]
    return _pearson_pair_corr(oc_abs, lv)


def _oc_gap_ratio(bars: Sequence[DailyBar], window: int) -> float | None:
    """Mean overnight gap share ``|O-C_prev| / (|O-C_prev| + |C-O|)`` over ``window`` bars."""
    if len(bars) < window + 1 or window < 8:
        return None
    sub = bars[-(window + 1) :]
    vals: list[float] = []
    for k in range(1, len(sub)):
        c_prev = sub[k - 1].close
        if c_prev <= 0.0:
            continue
        ga = abs(sub[k].open - c_prev)
        ba = abs(sub[k].close - sub[k].open)
        if ga + ba > 1e-12:
            vals.append(ga / (ga + ba))
    if len(vals) < max(8, int(window * 0.65)):
        return None
    return sum(vals) / len(vals)


def _range_skewness(bars: Sequence[DailyBar], window: int) -> float | None:
    """Population skewness of normalized daily range ``(high-low)/close`` over ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    xs = [(b.high - b.low) / b.close if b.close > 0.0 else 0.0 for b in bars[-window:]]
    n = len(xs)
    mu = sum(xs) / n
    m2 = sum((x - mu) ** 2 for x in xs) / n
    if m2 <= 1e-18:
        return None
    sd = math.sqrt(m2)
    return sum(((x - mu) / sd) ** 3 for x in xs) / n


def _hl_range_lag1_autocorr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Lag-1 Pearson autocorrelation of ``log(high/low)`` over ``window`` bars."""
    if len(bars) < window or window < 10:
        return None
    hl = [
        math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0
        for b in bars[-window:]
    ]
    return _pearson_pair_corr(hl[:-1], hl[1:])


def _body_range_corr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Pearson correlation of body fill ``|C-O|/(H-L)`` and ``log(H/L)`` over ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    sub = bars[-window:]
    bfs = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in sub
    ]
    hls = [
        math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0
        for b in sub
    ]
    return _pearson_pair_corr(bfs, hls)


def _gap_dir_share(bars: Sequence[DailyBar], window: int) -> float | None:
    """Directional gap imbalance ``sum(gap) / sum(|gap|)`` over ``window`` bars."""
    if len(bars) < window + 1 or window < 8:
        return None
    sub = bars[-(window + 1) :]
    num = 0.0
    den = 0.0
    for k in range(1, len(sub)):
        c_prev = sub[k - 1].close
        if c_prev <= 0.0:
            continue
        g = (sub[k].open - c_prev) / c_prev
        num += g
        den += abs(g)
    if den <= 1e-12:
        return None
    return num / den


def detect_swing_brc15_ge48_hv09_gc85_hang_man_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a hanging man under high 15d body-range correlation and gap coil (TQBR).

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, 4/4 years positive, T=40).

    Iter 106 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=80(o32), tr=+0.38%, oW=68.8%, oo=+1.73%, oP=3.30, all=+0.92%, aW=66.2%, aP=1.95,
      ex=+0.52%, H=(+0.54,+1.31), tCl=+2.16, shc=0.075, sh+=0.107, T=40 (4/4y>+0.52%),
      AP730 [AP] (n=58, oW=62.5%, oo=+1.67%, oP=2.98, +0.99%, aW=65.5%, aP=2.00, ex=+0.42%, tCl=+1.82),
      RAW_BR [AP] (n=79, oW=62.5%, oo=+0.51%, oP=1.40, +0.40%, aW=62.0%, aP=1.31, ex=+0.35%),
      EX_T2T [AP] (n=76, +0.58%, aP=1.57), PLAT=13/27 PA / 13/27 AP, CD3/7=AP/AP, HZ3/7/10=AP/AP/AP,
      4/4 controls crushed (NO_FEAT +0.18%, FEAT_OPP -0.05%, NO_VOL +0.01%, NO_COMP +0.13%),
      OV_EX=33/80 (0.412), UQ_DIR=47 [PA] (oW=63.2%, oo=+0.44%, oP=1.57), PORT50 dDD=+1.4pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and last.close > ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    gaps = [
        (abs(ws[-20 + k].open - ws[-21 + k].close) / ws[-21 + k].close)
        if ws[-21 + k].close > 0.0
        else 0.0
        for k in range(20)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.85:
        return None
    brc15 = _body_range_corr(ws, 15)
    if brc15 is None or brc15 < 0.48:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_brc15_ge48_hv09_gc85_hang_man_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сильная связь тело/диапазон 15д (brc₁₅ = {brc15:+.2f} ≥ +0.48) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.85)",
            f"повешенный после 5д роста на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_gds15_ge68_dry85_bf90_dc_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a low-volume dark cloud cover after persistent 15d gap-up imbalance and body coil (TQBR).

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, 4/4 years positive, T=33).

    Iter 106 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=53(o22), tr=+1.41%, oW=63.6%, oo=+0.62%, oP=1.73, all=+1.08%, aW=60.4%, aP=2.54,
      ex=+0.38%, H=(+1.58,+0.61), tCl=+2.26, shc=0.057, sh+=0.167, T=33 (4/4y>+0.16%),
      RAW_BR [AP] (n=49, oW=65.0%, oo=+0.73%, oP=2.10, +1.04%, aP=2.27, tCl=+2.16),
      EX_T2T [AP] (n=50, +0.63%, aP=1.84), PLAT=16/27 PA / 13/27 AP, CD3/7=AP/AP, HZ3/7/10=AP/AP/AP,
      4/4 controls crushed (NO_FEAT -0.08%, FEAT_OPP -0.59%, NO_VOL +0.45%, NO_COMP -0.08%),
      OV_EX=23/53 (0.434), PORT50 dSR=+0.011 dDD=+0.4pp.
      (Caveat: AP730 60/40 oo=-0.25%, all730=+0.68% aW=62.5% aP=1.93.)
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    mid_prev = (prev.open + prev.close) / 2.0
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open > prev.close
        and last.close < mid_prev
        and last.close > prev.open
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    gds15 = _gap_dir_share(ws, 15)
    if gds15 is None or gds15 < 0.68:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_gds15_ge68_dry85_bf90_dc_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос гэпов вверх 15д (gds₁₅ = {gds15:+.2f} ≥ +0.68) и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            f"сухая завеса тёмных облаков (DC) на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, шорт)",
        ),
    )


def detect_swing_brc15_ge45_hv10_shoot_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume shooting star under high 15d body-range correlation in crypto (2-factor).

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, no coil).

    Iter 106 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=34(o14), tr=+2.41%, oW=57.1%, oo=+0.65%, oP=1.57, all=+1.69%, aW=61.8%, aP=2.55,
      H=(+1.87,+1.50), tCl=+2.01, shc=0.294, sh+=0.325, T=5 (3/3y>+0.83%),
      AP730 [AP] (n=27, oW=63.6%, oo=+0.74%, oP=1.61, +1.69%, aW=66.7%, aP=2.74, tCl=+1.95),
      EX_T2D [AP] (n=31, +1.12%, aP=1.94), LOO=5/5 PA / 5/5 AP, PLAT=8/27 PA / 8/27 AP,
      CD3/7=AP/AP, HZ7/10=AP/AP,
      3/3 controls crushed (NO_FEAT -0.75%, FEAT_OPP -1.79%, NO_VOL +1.06%),
      OV_EX=9/34 (0.265), UQ_DIR=25 (+1.17%, H1=+2.09%, H2=+0.33%).
      CROSS_#3: OKXEQ(28):+0.21%, YFEQ(45):-0.69%, TQBR(181):+0.22%, SP2Y(95):-0.31%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    brc15 = _body_range_corr(ws, 15)
    if brc15 is None or brc15 < 0.45:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_brc15_ge45_hv10_shoot_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сильная связь тело/диапазон 15д (brc₁₅ = {brc15:+.2f} ≥ +0.45)",
            f"падающая звезда на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (крипто 24/7, шорт)",
        ),
    )


def _linear_quantile(sorted_xs: Sequence[float], q: float) -> float:
    """Return linearly interpolated quantile ``q`` in ``[0, 1]`` from sorted values."""
    n = len(sorted_xs)
    if n == 0:
        return 0.0
    pos = q * (n - 1)
    lo = int(pos)
    hi = min(lo + 1, n - 1)
    return sorted_xs[lo] + (sorted_xs[hi] - sorted_xs[lo]) * (pos - lo)


def _range_iqr_ratio(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return ``(Q75 - Q25) / median`` of ``log(H/L)`` over trailing ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    hls = sorted(
        math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0
        for b in bars[-window:]
    )
    med = _linear_quantile(hls, 0.5)
    if med <= 1e-12:
        return None
    return (_linear_quantile(hls, 0.75) - _linear_quantile(hls, 0.25)) / med


def _park_cc_zscore(
    bars: Sequence[DailyBar],
    window: int,
    lookback: int = 60,
) -> float | None:
    """Return causal ``lookback``-bar z-score of Parkinson / close-to-close volatility ratio."""
    n = len(bars)
    if n < max(window + 20, 42) or window < 8:
        return None
    pk_denom = 4.0 * math.log(2.0)
    hl2 = [
        (math.log(b.high / b.low) ** 2) if b.high > b.low > 0.0 else 0.0
        for b in bars
    ]
    lret = [0.0] + [
        math.log(bars[k].close / bars[k - 1].close)
        if bars[k].close > 0.0 and bars[k - 1].close > 0.0
        else 0.0
        for k in range(1, n)
    ]
    start = max(window, n - lookback)
    vals: list[float] = []
    cur: float | None = None
    for j in range(start, n):
        pv = math.sqrt((sum(hl2[j - window + 1 : j + 1]) / window) / pk_denom)
        cv = _pop_std(lret[j - window + 1 : j + 1])
        if cv > 1e-12:
            ratio = pv / cv
            vals.append(ratio)
            if j == n - 1:
                cur = ratio
    if cur is None or len(vals) < 20:
        return None
    sd = _pop_std(vals)
    if sd <= 1e-12:
        return None
    return (cur - sum(vals) / len(vals)) / sd


def _hl_range_lag2_autocorr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return lag-2 Pearson autocorrelation of ``log(H/L)`` over trailing ``window`` bars."""
    if len(bars) < window or window < 10:
        return None
    hls = [
        math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0
        for b in bars[-window:]
    ]
    return _pearson_pair_corr(hls[:-2], hls[2:])


def _signed_body_vol_skew(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return population skewness of ``((C-O)/(H-L)) * (V / mean(V_w))`` over ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    sub = bars[-window:]
    mv = sum(b.volume for b in sub) / window
    if mv <= 0.0:
        return None
    xs = [
        (((b.close - b.open) / (b.high - b.low)) if b.high > b.low else 0.0) * (b.volume / mv)
        for b in sub
    ]
    mu = sum(xs) / len(xs)
    m2 = sum((x - mu) ** 2 for x in xs) / len(xs)
    if m2 <= 1e-18:
        return None
    sd = math.sqrt(m2)
    return sum(((x - mu) / sd) ** 3 for x in xs) / len(xs)


def _vr3_causal_quantile(
    bars: Sequence[DailyBar],
    window: int,
    lookback: int = 60,
) -> float | None:
    """Return causal percentile rank of Lo-MacKinlay VR(3, ``window``) over ``lookback`` bars."""
    n = len(bars)
    if n < max(window + 20, 42) or window < 12:
        return None
    start = max(window, n - lookback)
    vals: list[float] = []
    cur: float | None = None
    for j in range(start, n):
        v3 = _lo_mackinlay_vr3(bars[j - window : j + 1], window)
        if v3 is not None:
            vals.append(v3)
            if j == n - 1:
                cur = v3
    if cur is None or len(vals) < 20:
        return None
    return sum(1 for x in vals if x <= cur) / len(vals)


def _down_range_share(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return share of cumulative ``log(H/L)`` occurring on red candles over ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    sub = bars[-window:]
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in sub]
    den = sum(hls)
    if den <= 1e-12:
        return None
    return sum(hl for b, hl in zip(sub, hls, strict=True) if b.close < b.open) / den


def _signed_body_vol_autocorr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return lag-1 Pearson autocorr of ``((C-O)/(H-L)) * (V / mean(V_w))`` over ``window`` bars."""
    if len(bars) < window or window < 10:
        return None
    sub = bars[-window:]
    mv = sum(b.volume for b in sub) / window
    if mv <= 1e-12:
        return None
    xs = [
        (((b.close - b.open) / (b.high - b.low)) if b.high > b.low else 0.0) * (b.volume / mv)
        for b in sub
    ]
    return _pearson_pair_corr(xs[:-1], xs[1:])


def _abs_body_logvol_autocorr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return lag-1 Pearson autocorr of ``(|C-O|/(H-L)) * log1p(V)`` over ``window`` bars."""
    if len(bars) < window or window < 10:
        return None
    xs = [
        (abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0)
        * (math.log1p(b.volume) if b.volume > 0.0 else 0.0)
        for b in bars[-window:]
    ]
    return _pearson_pair_corr(xs[:-1], xs[1:])


def _ret_iqr_std_ratio(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return ``(Q75 - Q25) / pop_std`` of daily log returns over trailing ``window`` bars."""
    if len(bars) < window + 1 or window < 10:
        return None
    sub = bars[-(window + 1) :]
    rets = [
        math.log(sub[k].close / sub[k - 1].close)
        if sub[k].close > 0.0 and sub[k - 1].close > 0.0
        else 0.0
        for k in range(1, len(sub))
    ]
    sd = _pop_std(rets)
    if sd <= 1e-12:
        return None
    sr = sorted(rets)
    return (_linear_quantile(sr, 0.75) - _linear_quantile(sr, 0.25)) / sd


def _clv_lag2_autocorr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return lag-2 Pearson autocorrelation of daily CLV over trailing ``window`` bars."""
    if len(bars) < window or window < 10:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in bars[-window:]
    ]
    return _pearson_pair_corr(clvs[:-2], clvs[2:])


def _hl_med_mean_ratio(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return ``median / mean`` of ``log(H/L)`` over trailing ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    hls = sorted(
        math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0
        for b in bars[-window:]
    )
    mean_v = sum(hls) / len(hls)
    if mean_v <= 1e-12:
        return None
    return _linear_quantile(hls, 0.5) / mean_v


def _clv_population_skew(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return population skewness of daily CLV over trailing ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    xs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in bars[-window:]
    ]
    mu = sum(xs) / len(xs)
    m2 = sum((x - mu) ** 2 for x in xs) / len(xs)
    if m2 <= 1e-18:
        return None
    sd = math.sqrt(m2)
    return sum(((x - mu) / sd) ** 3 for x in xs) / len(xs)


def _clv_med_mean_diff(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return ``median(CLV) - mean(CLV)`` over trailing ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    xs = sorted(
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in bars[-window:]
    )
    return _linear_quantile(xs, 0.5) - (sum(xs) / len(xs))


def _range_excess_kurtosis(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return excess kurtosis of ``log(H/L)`` over trailing ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    hls = [
        math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0
        for b in bars[-window:]
    ]
    mu = sum(hls) / len(hls)
    m2 = sum((x - mu) ** 2 for x in hls) / len(hls)
    if m2 <= 1e-18:
        return None
    m4 = sum((x - mu) ** 4 for x in hls) / len(hls)
    return (m4 / (m2 * m2)) - 3.0


def _range_cv(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return coefficient of variation ``std / mean`` of ``log(H/L)`` over ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    hls = [
        math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0
        for b in bars[-window:]
    ]
    mean_v = sum(hls) / len(hls)
    if mean_v <= 1e-12:
        return None
    return _pop_std(hls) / mean_v


def _abs_ret_lag2_autocorr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return lag-2 Pearson autocorrelation of ``|log(C_t / C_{t-1})|`` over ``window`` bars."""
    if len(bars) < window + 1 or window < 10:
        return None
    tail = bars[-(window + 1) :]
    arets = [
        abs(math.log(tail[k].close / tail[k - 1].close))
        if tail[k].close > 0.0 and tail[k - 1].close > 0.0
        else 0.0
        for k in range(1, len(tail))
    ]
    return _pearson_pair_corr(arets[:-2], arets[2:])


def _up_down_range_skew(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return ``(mean(hl | C>O) - mean(hl | C<O)) / mean(hl)`` over ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    tail = bars[-window:]
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in tail]
    mhl = sum(hls) / len(hls)
    if mhl <= 1e-12:
        return None
    up_h = [hl for b, hl in zip(tail, hls, strict=True) if b.close > b.open]
    dn_h = [hl for b, hl in zip(tail, hls, strict=True) if b.close < b.open]
    if len(up_h) < 3 or len(dn_h) < 3:
        return None
    return ((sum(up_h) / len(up_h)) - (sum(dn_h) / len(dn_h))) / mhl


def _gap_logvol_corr(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return Pearson correlation between ``|O_t - C_{t-1}| / C_{t-1}`` and ``log1p(V_t)``."""
    if len(bars) < window + 1 or window < 8:
        return None
    tail = bars[-(window + 1) :]
    gaps = [
        abs((tail[k].open - tail[k - 1].close) / tail[k - 1].close)
        if tail[k - 1].close > 0.0
        else 0.0
        for k in range(1, len(tail))
    ]
    lvs = [math.log1p(b.volume) if b.volume > 0.0 else 0.0 for b in tail[1:]]
    return _pearson_pair_corr(gaps, lvs)


def _body_sign_bigram_entropy(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return normalized 4-state bigram Shannon entropy of ``(sign(C-O)_{t-1}, sign(C-O)_t)``."""
    if len(bars) < window or window < 8:
        return None
    tail = bars[-window:]
    signs = [1 if b.close > b.open else 0 for b in tail]
    cnt4 = [0, 0, 0, 0]
    for k in range(1, len(signs)):
        cnt4[(signs[k - 1] << 1) | signs[k]] += 1
    tot = len(signs) - 1
    if tot <= 0:
        return None
    ent = 0.0
    for c_val in cnt4:
        if c_val > 0:
            p = c_val / tot
            ent -= p * math.log(p)
    return ent / math.log(4.0)


def _wick_imbalance_std(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return population std of ``(upper_wick - lower_wick) / (H - L)`` over ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    vals: list[float] = []
    for b in bars[-window:]:
        rng = b.high - b.low
        if rng > 0.0:
            uw = (b.high - max(b.open, b.close)) / rng
            lw = (min(b.open, b.close) - b.low) / rng
            vals.append(uw - lw)
        else:
            vals.append(0.0)
    return _pop_std(vals)


def _hl_iqr_std_ratio(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return ``(Q75 - Q25) / pop_std`` of ``log(H/L)`` over trailing ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in bars[-window:]]
    sd = _pop_std(hls)
    if sd <= 1e-12:
        return None
    shl = sorted(hls)
    return (_linear_quantile(shl, 0.75) - _linear_quantile(shl, 0.25)) / sd


def _lower_wick_skew(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return population skewness of lower wick fraction over trailing ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    lws = [
        (min(b.open, b.close) - b.low) / (b.high - b.low) if b.high > b.low else 0.0
        for b in bars[-window:]
    ]
    mu = sum(lws) / len(lws)
    m2 = sum((x - mu) ** 2 for x in lws) / len(lws)
    if m2 <= 1e-18:
        return None
    sd = math.sqrt(m2)
    return sum(((x - mu) / sd) ** 3 for x in lws) / len(lws)


def _park_gk_diff_ratio(bars: Sequence[DailyBar], window: int) -> float | None:
    """Return ``(sum(Parkinson_var) - sum(GK_var)) / sum(Parkinson_var)`` over ``window`` bars."""
    if len(bars) < window or window < 8:
        return None
    inv_pk = 4.0 * math.log(2.0)
    gk_k = 2.0 * math.log(2.0) - 1.0
    spv = 0.0
    sgk = 0.0
    for b in bars[-window:]:
        hl = math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0
        co = math.log(b.close / b.open) if b.close > 0.0 and b.open > 0.0 else 0.0
        hl2 = hl * hl
        spv += hl2 / inv_pk
        sgk += 0.5 * hl2 - gk_k * co * co
    if spv <= 1e-14:
        return None
    return (spv - sgk) / spv


def _range_coil_5_20(bars: Sequence[DailyBar]) -> float | None:
    if len(bars) < 20:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in bars[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12:
        return None
    return (sum(hls[-5:]) / 5.0) / r20


def _body_coil_5_20(bars: Sequence[DailyBar]) -> float | None:
    if len(bars) < 20:
        return None
    bfs = [abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0 for b in bars[-20:]]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12:
        return None
    return (sum(bfs[-5:]) / 5.0) / b20


def _clv_coil_5_20(bars: Sequence[DailyBar]) -> float | None:
    if len(bars) < 20:
        return None
    cas = [
        abs(((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in bars[-20:]
    ]
    c20 = sum(cas) / 20.0
    if c20 <= 1e-12:
        return None
    return (sum(cas[-5:]) / 5.0) / c20


def _gap_coil_5_20(bars: Sequence[DailyBar]) -> float | None:
    if len(bars) < 21:
        return None
    tail = bars[-21:]
    gas = [
        abs((tail[k].open - tail[k - 1].close) / tail[k - 1].close) if tail[k - 1].close > 0.0 else 0.0
        for k in range(1, 21)
    ]
    g20 = sum(gas) / 20.0
    if g20 <= 1e-12:
        return None
    return (sum(gas[-5:]) / 5.0) / g20


def _vol_ratio_20(bars: Sequence[DailyBar]) -> float | None:
    if len(bars) < 21 or bars[-1].volume <= 0.0:
        return None
    prev_vols = [b.volume for b in bars[-21:-1] if b.volume > 0.0]
    if not prev_vols:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    return bars[-1].volume / avg_vol if avg_vol > 0.0 else None


def detect_swing_clvmm25_lem22_rc90_out_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a green outside bar under negative 25d CLV median-mean skew and range coil (TQBR).

    Pure stdlib TQBR LONG setup (``clv_med_mean`` expansion, no volume filter, weekday geometry).

    Iter 110 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=36(o15), tr=+1.10%, oW=86.7%, oo=+2.85%, oP=4.72, all=+1.83%, aW=69.4%, aP=2.73,
      ex=+1.03%, H=(+1.63,+2.03), tCl=+2.45, shc=0.111, shp=0.142, T=22 (4/4y>+0.98%),
      AP730 [AP] (+2.26%), EX_T2T [AP] (+1.76%), CD3/7=AP/AP, HZ3/7/10=AP/AP/AP,
      PLAT=13/27 (AP=13), OV=0.250, CTRL(NF=+0.13,OPP=+0.03,NC=+0.72).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 26:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high > prev.high and last.low < prev.low and last.close > prev.open):
        return None
    rc = _range_coil_5_20(ws)
    if rc is None or rc > 0.90:
        return None
    fv = _clv_med_mean_diff(ws, 25)
    if fv is None or fv > -0.22:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvmm25_lem22_rc90_out_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Левый сдвиг медианы CLV 25д ({fv:+.2f} ≤ −0.22) и сжатие диапазона (5/20 = {rc:.2f} ≤ 0.90)",
            "зелёный внешний бар (TQBR, лонг)",
        ),
    )


def detect_swing_arac2_15_ge22_hv10_rc90_twzr_bot_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a high-volume tweezer bottom under positive 15d lag-2 |ret| autocorr & range coil (TQBR).

    Pure stdlib TQBR LONG setup (``abs_ret_lag2_autocorr`` family, weekday geometry, raw sim).

    Iter 110 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=49(o20), tr=+1.15%, oW=80.0%, oo=+1.52%, oP=3.68, all=+1.30%, aW=69.4%, aP=2.64,
      ex=+0.35%, H=(+1.15,+1.45), tCl=+2.51, shc=0.061, shp=0.132, T=34,
      AP730 [AP], EX_T2T [AP], CD3/7=AP/AP, HZ3/7=AP/AP, PLAT=16/27 (AP=15),
      4/4 ctrl crushed (NF=+0.00,OPP=-0.20,NV=-0.16,NC=-0.06), OV=0.347, dSR=+0.028 dDD=+0.40pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    prev_rng = prev.high - prev.low
    last_rng = last.high - last.low
    if not (
        prev.close < prev.open
        and last.close > last.open
        and abs(last.low - prev.low) <= 0.15 * max(last_rng, prev_rng, 1e-12)
    ):
        return None
    vr = _vol_ratio_20(ws)
    if vr is None or vr < 1.00:
        return None
    rc = _range_coil_5_20(ws)
    if rc is None or rc > 0.90:
        return None
    fv = _abs_ret_lag2_autocorr(ws, 15)
    if fv is None or fv < 0.22:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_arac2_15_ge22_hv10_rc90_twzr_bot_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Кластеризация волатильности |ret| lag-2 15д ({fv:+.2f} ≥ +0.22) и сжатие диапазона ({rc:.2f} ≤ 0.90)",
            f"пинцет на дне на объёме {vr:.2f}× (TQBR, лонг)",
        ),
    )


def detect_swing_urask20_ge25_dry85_gc80_brk5_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry green 5d breakout under positive 20d up-vs-down range skew & gap coil (TQBR).

    Pure stdlib TQBR LONG setup (new ``up_down_range_skew`` family, weekday geometry, raw sim).

    Iter 110 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=49(o20), tr=+1.12%, oW=65.0%, oo=+1.15%, oP=2.30, all=+1.13%, aW=63.3%, aP=2.30,
      ex=+0.27%, H=(+0.92,+1.34), tCl=+2.08, shc=0.102, shp=0.104, T=32 (3/3y>+0.22%),
      AP730 [AP], EX_T2T [AP], CD3/7=AP/AP, PLAT=23/27 (AP=16), UQ=AP(40,+0.52), OV=0.184.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 26:
        return None
    last = ws[-1]
    if not (last.close > max(b.high for b in ws[-6:-1]) and last.close > last.open):
        return None
    vr = _vol_ratio_20(ws)
    if vr is None or vr > 0.85:
        return None
    gc = _gap_coil_5_20(ws)
    if gc is None or gc > 0.80:
        return None
    fv = _up_down_range_skew(ws, 20)
    if fv is None or fv < 0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_urask20_ge25_dry85_gc80_brk5_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Широкие бычьи диапазоны 20д (up−dn/mean = {fv:+.2f} ≥ +0.25) и сжатие гэпов ({gc:.2f} ≤ 0.80)",
            f"сухой зелёный пробой 5д макс. ({vr:.2f}× ≤ 0.85×, TQBR, лонг)",
        ),
    )


def detect_swing_gvc25_lem20_cc90_mstar_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a morning star under negative 25d gap-volume correlation and CLV coil (TQBR).

    Pure stdlib TQBR LONG setup (new ``gap_logvol_corr`` family, no volume filter, weekday geometry).

    Iter 110 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=27(o11), tr=+1.26%, oW=63.6%, oo=+0.80%, oP=2.29, all=+1.07%, aW=59.3%, aP=2.61,
      ex=+0.51%, H=(+1.89,+0.31), tCl=+1.94, shc=0.074, shp=0.115, T=25 (4/4y>+0.81%),
      AP730 [AP], EX_T2T [AP], CD3/7=AP/AP, 3/3 ctrl<0 (NF=-0.09,OPP=-0.18,NC=-0.21),
      OV=0.148, UQ=AP(23,+0.72).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 26:
        return None
    b2, b1, last = ws[-3], ws[-2], ws[-1]
    r2 = b2.high - b2.low
    r1 = b1.high - b1.low
    bf2 = abs(b2.close - b2.open) / r2 if r2 > 0.0 else 0.0
    bf1 = abs(b1.close - b1.open) / r1 if r1 > 0.0 else 0.0
    if not (
        b2.close < b2.open
        and bf2 >= 0.45
        and bf1 <= 0.35
        and last.close > last.open
        and last.close > (b2.open + b2.close) / 2.0
    ):
        return None
    cc = _clv_coil_5_20(ws)
    if cc is None or cc > 0.90:
        return None
    fv = _gap_logvol_corr(ws, 25)
    if fv is None or fv > -0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_gvc25_lem20_cc90_mstar_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Расхождение ночных гэпов и объёма 25д (corr = {fv:+.2f} ≤ −0.20) и сжатие CLV ({cc:.2f} ≤ 0.90)",
            "утренняя звезда (TQBR, лонг)",
        ),
    )


def detect_swing_bsent20_le78_rc90_maru_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a green marubozu under low 20d bigram body-sign entropy and range coil (TQBR).

    Pure stdlib TQBR LONG setup (new ``body_sign_bigram_entropy`` family, no volume filter).

    Iter 110 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=32(o13), tr=+0.63%, oW=61.5%, oo=+0.83%, oP=2.01, all=+0.71%, aW=59.4%, aP=1.70,
      ex=+0.21%, H=(+0.70,+0.72), shc=0.094, shp=0.136, T=25 (3/3y>+0.22%),
      AP730 [AP], EX_T2T [AP], CD3/7=AP/AP, HZ7/10=AP/AP, PLAT=9/27 (AP=9),
      3/3 ctrl<0 (NF=-0.28,OPP=-0.30,NC=-0.06), OV=0.188, UQ=AP(26,+0.63), dDD=+0.18pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close <= last.open or abs(last.close - last.open) / rng < 0.70:
        return None
    rc = _range_coil_5_20(ws)
    if rc is None or rc > 0.90:
        return None
    fv = _body_sign_bigram_entropy(ws, 20)
    if fv is None or fv > 0.78:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bsent20_le78_rc90_maru_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Упорядоченные серии знаков свечей 20д (H₂ = {fv:.2f} ≤ 0.78) и сжатие диапазона ({rc:.2f} ≤ 0.90)",
            "зелёный марубозу (TQBR, лонг)",
        ),
    )


def detect_swing_urask15_lem25_hv10_dc_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume dark cloud cover under negative 15d up-vs-down range skew (TQBR).

    Pure stdlib 2-factor TQBR SHORT setup (``up_down_range_skew`` family, weekday geometry).

    Iter 110 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=36(o15), tr=+0.32%, oW=66.7%, oo=+1.25%, oP=3.07, all=+0.71%, aW=58.3%, aP=1.90,
      ex=+0.49%, H=(+0.43,+0.98), tCl=+2.31, shc=0.083, shp=0.154, T=27 (3/3y>+0.13%),
      AP730 [AP], EX_T2T [AP], CD3/7=AP/AP, HZ3/7/10=PA/AP/AP, PLAT=9/9 (AP=9),
      UQ=AP(20,+0.76), OV=0.444, dSR=+0.005 dDD=+0.14pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open > prev.close
        and last.close < (prev.open + prev.close) / 2.0
        and last.close > prev.open
    ):
        return None
    vr = _vol_ratio_20(ws)
    if vr is None or vr < 1.00:
        return None
    fv = _up_down_range_skew(ws, 15)
    if fv is None or fv > -0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_urask15_lem25_hv10_dc_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Широкие медвежьи диапазоны 15д (up−dn/mean = {fv:+.2f} ≤ −0.25)",
            f"завеса тёмных облаков на объёме {vr:.2f}× (TQBR, шорт)",
        ),
    )


def detect_swing_wis15_ge38_dc_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dark cloud cover under high 15d wick-imbalance dispersion (TQBR).

    Pure stdlib 2-factor TQBR SHORT setup (new ``wick_imbalance_std`` family, no vol/coil filter).

    Iter 110 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=37(o15), tr=+0.44%, oW=73.3%, oo=+1.66%, oP=4.79, all=+0.93%, aW=59.5%, aP=2.19,
      ex=+0.25%, H=(+0.21,+1.62), tCl=+1.65, shc=0.081, shp=0.154, T=25,
      RAW [AP] (+0.87%), AP730 [AP], EX_T2T [AP], CD3/7=AP/AP, HZ7/10=AP/AP,
      PLAT=5/9 (AP=4), CTRL(NF=-0.14,OPP=-0.17), OV=0.405.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open > prev.close
        and last.close < (prev.open + prev.close) / 2.0
        and last.close > prev.open
    ):
        return None
    fv = _wick_imbalance_std(ws, 15)
    if fv is None or fv < 0.38:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_wis15_ge38_dc_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Высокий разброс дисбаланса теней 15д (σ = {fv:.2f} ≥ 0.38)",
            "завеса тёмных облаков (TQBR, шорт)",
        ),
    )


def detect_swing_wis25_le22_dry85_gc80_hang_man_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry hanging man under low 25d wick-imbalance dispersion and gap coil (TQBR).

    Pure stdlib TQBR SHORT setup (``wick_imbalance_std`` family, weekday geometry, raw sim).

    Iter 110 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=34(o14), tr=+0.47%, oW=64.3%, oo=+0.93%, oP=2.18, all=+0.66%, aW=61.8%, aP=1.65,
      ex=+0.57%, H=(+0.57,+0.75), shc=0.088, shp=0.117, T=25,
      AP730 [AP], EX_T2T [AP], CD3/7=AP/AP, HZ7/10=AP/AP, PLAT=11/27 (AP=9),
      UQ=AP(23,+0.49), OV=0.324, dSR=+0.006 dDD=+0.78pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 26:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and last.close > ws[-6].close):
        return None
    vr = _vol_ratio_20(ws)
    if vr is None or vr > 0.85:
        return None
    gc = _gap_coil_5_20(ws)
    if gc is None or gc > 0.80:
        return None
    fv = _wick_imbalance_std(ws, 25)
    if fv is None or fv > 0.22:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_wis25_le22_dry85_gc80_hang_man_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ровный дисбаланс теней 25д (σ = {fv:.2f} ≤ 0.22) и сжатие гэпов ({gc:.2f} ≤ 0.80)",
            f"сухой повешенный ({vr:.2f}× ≤ 0.85×, TQBR, шорт)",
        ),
    )


def detect_swing_wis15_ge38_dry80_bf90_bear_eng_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry bearish engulfing under high 15d wick-imbalance dispersion & body coil (TQBR).

    Pure stdlib TQBR SHORT setup (``wick_imbalance_std`` family, weekday geometry, raw sim).

    Iter 110 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=32(o13), tr=+0.22%, oW=69.2%, oo=+1.48%, oP=6.07, all=+0.73%, aW=56.2%, aP=1.97,
      ex=+0.49%, H=(+0.24,+1.22), shc=0.094, shp=0.140, T=24,
      AP730 [AP], EX_T2T [AP], CD3/7=AP/AP, UQ=AP(25,+0.75), OV=0.219, dSR=+0.003 dDD=+0.05pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open >= prev.close
        and last.close <= prev.open
    ):
        return None
    vr = _vol_ratio_20(ws)
    if vr is None or vr > 0.80:
        return None
    bc = _body_coil_5_20(ws)
    if bc is None or bc > 0.90:
        return None
    fv = _wick_imbalance_std(ws, 15)
    if fv is None or fv < 0.38:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_wis15_ge38_dry80_bf90_bear_eng_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Высокий разброс дисбаланса теней 15д (σ = {fv:.2f} ≥ 0.38) и сжатие тел ({bc:.2f} ≤ 0.90)",
            f"сухое медвежье поглощение ({vr:.2f}× ≤ 0.80×, TQBR, шорт)",
        ),
    )


def detect_swing_cvc12_lem25_dry105_cc90_ib_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a muted red inside bar under negative 12d CLV-logVol corr & CLV coil (OKX crypto).

    Pure stdlib crypto-perp SHORT setup (``_is_crypto_perp``, ``OKXEQ:0``).

    Iter 110 (OKX3 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=26(o11), tr=+0.75%, oW=63.6%, oo=+2.37%, oP=3.16, all=+1.43%, aW=61.5%, aP=1.88,
      H=(+0.94,+1.93), tCl=+2.05, shc=0.231, shp=0.275, T=5 (3/3y>+0.11%),
      AP730 [AP], EX_T2D [PA], LOO=5/5 (AP=4), CD3/7=AP/AP, HZ7/10=AP/AP,
      PLAT=24/27 (AP=23), OV=0.308, CTRL(NF=+0.15,OPP=-0.21,NC=+0.07).
    """
    if not _is_crypto_perp(ticker, instrument_id) or len(bars) < 25:
        return None
    tail = bars[-120:]
    prev, last = tail[-2], tail[-1]
    if not (last.high <= prev.high and last.low >= prev.low and last.close < last.open):
        return None
    vr = _vol_ratio_20(tail)
    if vr is None or vr > 1.05:
        return None
    cc = _clv_coil_5_20(tail)
    if cc is None or cc > 0.90:
        return None
    fv = _clv_logvol_corr(tail, 12)
    if fv is None or fv > -0.25:
        return None
    atr14 = compute_daily_atr(tail[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_cvc12_lem25_dry105_cc90_ib_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Дивергенция CLV и объёма 12д (corr = {fv:+.2f} ≤ −0.25) и сжатие CLV ({cc:.2f} ≤ 0.90)",
            f"тихий красный IB ({vr:.2f}× ≤ 1.05×, крипто 24/7, шорт)",
        ),
    )


def detect_swing_hiqrs12_ge140_hv09_bear_harami_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a bearish harami under elevated 12d IQR/std of log(H/L) (OKX crypto perps).

    Pure stdlib 2-factor crypto-perp SHORT setup (new ``hl_iqr_std_ratio``, ``OKXEQ:0``).

    Iter 110 (OKX3 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=38(o16), tr=+1.82%, oW=68.8%, oo=+1.47%, oP=2.18, all=+1.67%, aW=63.2%, aP=2.23,
      H=(+1.96,+1.38), tCl=+2.33, shc=0.237, shp=0.414, T=5 (3/3y>+0.36%),
      AP730 [AP], EX_T2D [PA], LOO=5/5 (AP=2), CD3/7=AP/AP, HZ3/7=AP/AP, PLAT=6/9 (AP=6),
      4/4 CROSS#3<0, CTRL(NF=-0.53,OPP=-1.32,NV=+1.21), dSR=+0.042.
    """
    if not _is_crypto_perp(ticker, instrument_id) or len(bars) < 25:
        return None
    tail = bars[-120:]
    prev, last = tail[-2], tail[-1]
    pr = prev.high - prev.low
    lr = last.high - last.low
    pbf = abs(prev.close - prev.open) / pr if pr > 0.0 else 0.0
    lbf = abs(last.close - last.open) / lr if lr > 0.0 else 0.0
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open <= prev.close
        and last.close >= prev.open
        and lbf <= 0.65 * max(pbf, 1e-12)
    ):
        return None
    vr = _vol_ratio_20(tail)
    if vr is None or vr < 0.90:
        return None
    fv = _hl_iqr_std_ratio(tail, 12)
    if fv is None or fv < 1.40:
        return None
    atr14 = compute_daily_atr(tail[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_hiqrs12_ge140_hv09_bear_harami_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Широкое ядро диапазонов 12д (IQR/σ log(H/L) = {fv:.2f} ≥ 1.40)",
            f"медвежье харами на объёме {vr:.2f}× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_lws20_ge90_rc90_doji30_r5n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a doji after 5d decline under positive 20d lower-wick skew & range coil (OKX crypto).

    Pure stdlib crypto-perp LONG setup (new ``lower_wick_skew`` family, no vol filter, ``OKXEQ:0``).

    Iter 110 (OKX3 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=43(o18), tr=+2.61%, oW=66.7%, oo=+1.16%, oP=2.19, all=+2.00%, aW=67.4%, aP=2.48,
      H=(+3.06,+0.99), tCl=+1.52, shc=0.302, shp=0.321, T=5 (3/3y>+0.11%),
      AP730 [AP], EX_T2D [PA], LOO=5/5 (AP=5), CD3/7=AP/AP, HZ3/7/10=AP/AP/AP,
      PLAT=12/27 (AP=8), 4/4 CROSS#3<0, CTRL(NF=+0.26,OPP=+0.01,NC=-0.62).
    """
    if not _is_crypto_perp(ticker, instrument_id) or len(bars) < 25:
        return None
    tail = bars[-120:]
    last = tail[-1]
    rng = last.high - last.low
    bf = abs(last.close - last.open) / rng if rng > 0.0 else 0.0
    if not (bf <= 0.30 and last.close < tail[-6].close):
        return None
    rc = _range_coil_5_20(tail)
    if rc is None or rc > 0.90:
        return None
    fv = _lower_wick_skew(tail, 20)
    if fv is None or fv < 0.90:
        return None
    atr14 = compute_daily_atr(tail[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_lws20_ge90_rc90_doji30_r5n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Правая асимметрия нижних теней 20д (skew = {fv:+.2f} ≥ +0.90) и сжатие диапазона ({rc:.2f} ≤ 0.90)",
            "доджи после 5д падения (крипто 24/7, лонг)",
        ),
    )


def detect_swing_rcv15_le38_rc90_nr7_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a red NR7 under low 15d range CV and range coil (OKX crypto perps).

    Pure stdlib crypto-perp SHORT setup (``range_cv`` low-dispersion branch, ``OKXEQ:0``).

    Iter 110 (OKX3 CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=35(o14), tr=+1.57%, oW=64.3%, oo=+0.78%, oP=1.74, all=+1.25%, aW=62.9%, aP=2.20,
      H=(+1.52,+1.00), tCl=+1.98, shc=0.314, shp=0.374, T=5 (3/3y>+0.67%),
      AP730 [AP], EX_T2D [PA], LOO=5/5 (AP=3), CD3/7=AP/AP, PLAT=10/27 (AP=10),
      OV=0.400, UQ=PA(21,+0.85), dDD=+2.85pp.
    """
    if not _is_crypto_perp(ticker, instrument_id) or len(bars) < 25:
        return None
    tail = bars[-120:]
    last = tail[-1]
    last_rng = last.high - last.low
    if last.close >= last.open or last_rng > min(b.high - b.low for b in tail[-7:]):
        return None
    rc = _range_coil_5_20(tail)
    if rc is None or rc > 0.90:
        return None
    fv = _range_cv(tail, 15)
    if fv is None or fv > 0.38:
        return None
    atr14 = compute_daily_atr(tail[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rcv15_le38_rc90_nr7_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Низкая вариация диапазонов 15д (CV log(H/L) = {fv:.2f} ≤ 0.38) и сжатие диапазона ({rc:.2f} ≤ 0.90)",
            "красный NR7 (крипто 24/7, шорт)",
        ),
    )


def detect_swing_oi_rl60_p075_arac2_25_ge20_doji30_r5p_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a doji after 5d rally under 25d |ret| lag-2 autocorr & elevated retail_long_pct.

    Pure stdlib non-``dOI`` ``_SPBFUT`` SHORT setup (``retail_long_pct Z60 >= +0.75 [t-1]``).

    Iter 110 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [AP]: n=41, oW=76.5%, oo=+1.28%, oP=2.45, all=+0.71%, aW=68.3%, aP=1.81,
      H=(+0.32,+1.08), shc=0.171, shp=0.231, T=13 (3/3y>+0.01%),
      SP730/EX_T2T/HZ7/10=AP, PLAT=25/27 (AP=25), LOSO=5/5 (AP=5),
      CTRL_SP=(-0.06,-0.24,+0.03,-0.06), OV_OI=0.390, UQ_OI=25 (+0.62%), dSR=+0.034 dDD=+1.21pp.
    - SP_FRONT 14/19 [AP]: n=11, oW=100.0%, oo=+2.12%, all=+2.54%, aW=90.9%, aP=130.99, shp=0.264, T=7.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT") or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 26:
        return None
    last = wb[-1]
    rng = last.high - last.low
    bf = abs(last.close - last.open) / rng if rng > 0.0 else 0.0
    if not (bf <= 0.30 and last.close > wb[-6].close):
        return None
    fv = _abs_ret_lag2_autocorr(wb, 25)
    if fv is None or fv < 0.20:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None or lv[0] < 0.75:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_rl60_p075_arac2_25_ge20_doji30_r5p_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос физлиц в лонг MOEX FUTOI (Z₆₀ retail_long_pct = {lv[0]:+.2f} ≥ +0.75, t−1) и кластеризация |ret| lag-2 25д ({fv:+.2f} ≥ +0.20)",
            "доджи после 5д роста (SPBFUT, шорт)",
        ),
    )


def detect_swing_oi_jn60_p125_pgkd25_le05_maru_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red marubozu under low 25d Parkinson-GK diff ratio & elevated jur_net Z60.

    Pure stdlib non-``dOI`` ``_SPBFUT`` SHORT setup (``jur_net Z60 >= +1.25 [t-1]``).

    Iter 110 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [AP]: n=106, oW=60.5%, oo=+0.62%, oP=1.57, all=+0.45%, aW=57.5%, aP=1.44,
      H=(+0.41,+0.48), shc=0.113, shp=0.131, T=16 (3/3y>+0.26%),
      SP730/EX_T2T/HZ10=AP, PLAT=11/27, LOSO=4/5 (AP=4), dSR=+0.034.
    - SP_FRONT 14/19 [AP]: n=21, oW=66.7%, oo=+0.71%, all=+0.46%, aW=61.9%, aP=1.49, shp=0.255, T=10.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT") or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 26:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close >= last.open or abs(last.close - last.open) / rng < 0.70:
        return None
    fv = _park_gk_diff_ratio(wb, 25)
    if fv is None or fv > 0.05:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None or lv[1] < 1.25:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jn60_p125_pgkd25_le05_maru_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Экстремальный нетто-лонг юрлиц MOEX FUTOI (Z₆₀ jur_net = {lv[1]:+.2f} ≥ +1.25, t−1) и доля разброса GK/Parkinson 25д ({fv:+.2f} ≤ 0.05)",
            "красный марубозу пробоя (SPBFUT, шорт)",
        ),
    )


def detect_swing_oi_lsp60_m100_rkurt15_lem55_nr7_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red NR7 under platykurtic 15d range & negative FUTOI level spread (rl60-jn60).

    Pure stdlib non-``dOI`` ``_SPBFUT`` SHORT setup (explicit ``lspread60 = rl60 - jn60 <= -1.00``).

    Iter 110 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [AP]: n=70, oW=64.3%, oo=+0.79%, oP=1.80, all=+0.41%, aW=61.4%, aP=1.40,
      H=(+0.20,+0.62), shc=0.114, shp=0.188, T=16,
      SP730=AP, EX_T2T=PA, HZ3/7/10=AP/AP/PA, OV_OI=0.257, UQ_OI=52 (+0.44%), dSR=+0.045,
      CTRL_SP=(-0.06,-0.19,-0.23,-0.47).
    - SP_FRONT 14/19 [AP]: n=15, oW=66.7%, oo=+1.03%, all=+0.66%, aW=66.7%, aP=1.74, shp=0.339, T=10.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT") or bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 22:
        return None
    last = wb[-1]
    last_rng = last.high - last.low
    if last.close >= last.open or last_rng > min(b.high - b.low for b in wb[-7:]):
        return None
    fv = _range_excess_kurtosis(wb, 15)
    if fv is None or fv > -0.55:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None:
        return None
    lspread = lv[0] - lv[1]
    if lspread > -1.00:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_lsp60_m100_rkurt15_lem55_nr7_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Расхождение MOEX FUTOI (Z₆₀ rl−jn = {lspread:+.2f} ≤ −1.00, t−1) и платикуртический диапазон 15д (эксцесс = {fv:+.2f} ≤ −0.55)",
            "красный NR7 (SPBFUT, шорт)",
        ),
    )


def detect_swing_clvmm20_lem22_dry85_cc90_ib_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry green inside bar under negative 20d CLV median-mean skew & CLV coil (TQBR).

    Pure stdlib TQBR LONG setup (new ``clv_med_mean`` family, weekday geometry, raw sim).

    Iter 109 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=41(o17), tr=+0.97%, oW=52.9%, oo=+0.63%, oP=1.47, all=+0.83%, aW=61.0%, aP=1.68,
      ex=+0.74%, H=(+0.63,+1.02), tCl=+1.17, shc=0.073, shp=0.222, T=34 (4/4y>+0.34%),
      RAW [AP] (+0.39%), AP730 [AP] (n=21,+1.02%), CD3/7=AP/AP, PLAT=4/27 PA / 3/27 AP,
      4/4 controls crushed (NO_F -0.11%, OPP -0.16%, NO_V +0.25%, NO_C +0.53%),
      OV_EX=0.098, UQ_DIR=37 [AP] (+1.08%, oP=2.58, ex=+0.75%), PORT dSR=+0.040 dDD=+6.34pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high <= prev.high and last.low >= prev.low and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    clvs = [
        abs(((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    c20 = sum(clvs) / 20.0
    if c20 <= 1e-12 or (sum(clvs[-5:]) / 5.0) / c20 > 0.90:
        return None
    clvmm = _clv_med_mean_diff(ws, 20)
    if clvmm is None or clvmm > -0.22:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvmm20_lem22_dry85_cc90_ib_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Левый сдвиг медианы CLV 20д (med−mean = {clvmm:+.2f} ≤ −0.22) и сжатие CLV (5/20 = {(sum(clvs[-5:]) / 5.0) / c20:.2f} ≤ 0.90)",
            f"сухой зелёный внутренний бар на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, лонг)",
        ),
    )


def detect_swing_rkurt25_lem80_dry85_rc90_lo5_fail_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry failed 5d low breakdown under platykurtic 25d range & range coil (TQBR).

    Pure stdlib TQBR LONG setup (new ``range_excess_kurtosis`` family, OV_EX=0.061).

    Iter 109 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=33(o14), tr=+0.56%, oW=85.7%, oo=+1.70%, oP=7.04, all=+1.04%, aW=66.7%, aP=2.08,
      ex=+0.31%, H=(+1.53,+0.59), tCl=+1.20, shc=0.061, shp=0.120, T=27 (3/3y>+0.11%),
      AP730 [AP] (n=20,+1.01%), EX_T2T [AP] (+1.16%), CD3/7=AP/AP, HZ7/10=AP/AP,
      PLAT=11/27 PA / 10/27 AP, 4/4 controls crushed (NO_F -0.39%, OPP -0.49%, NO_V -0.09%, NO_C +0.30%),
      OV_EX=0.061, UQ_DIR=31 [AP] (+0.76%, oP=6.82, ex=+0.40%).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 26:
        return None
    last = ws[-1]
    lo5 = min(b.low for b in ws[-6:-1])
    if not (last.low < lo5 and last.close > lo5 and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    rkurt = _range_excess_kurtosis(ws, 25)
    if rkurt is None or rkurt > -0.80:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rkurt25_lem80_dry85_rc90_lo5_fail_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Платикуртический диапазон 25д (эксцесс log(H/L) = {rkurt:+.2f} ≤ −0.80) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухой ложный пробой 5д мин. на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, лонг)",
        ),
    )


def detect_swing_bva15_ge20_cc90_nr7_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a green NR7 bar under positive signed 15d body-vol autocorr & CLV coil (TQBR).

    Pure stdlib TQBR LONG setup (expands ``bva`` outside ``maru_grn_L``, no volume gate).

    Iter 109 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=138(o56), tr=+0.43%, oW=62.5%, oo=+1.56%, oP=2.57, all=+0.89%, aW=58.0%, aP=1.72,
      ex=+0.68%, H=(+0.51,+1.27), tCl=+1.46, shc=0.043, shp=0.102, T=56 (4/4y>+0.01%),
      AP730 [AP] (n=95,+0.91%), EX_T2T [AP] (+0.95%), CD3/7=AP/AP, HZ7/10=PA/PA,
      PLAT=13/27 PA / 13/27 AP, 3/3 controls < 0 (NO_F -0.29%, OPP -0.45%, NO_C -0.18%),
      OV_EX=0.355, UQ_DIR=89 [AP] (+0.43%, oP=1.76, ex=+0.61%).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close <= last.open or rng > min(b.high - b.low for b in ws[-7:]):
        return None
    clvs = [
        abs(((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    c20 = sum(clvs) / 20.0
    if c20 <= 1e-12 or (sum(clvs[-5:]) / 5.0) / c20 > 0.90:
        return None
    bva15 = _signed_body_vol_autocorr(ws, 15)
    if bva15 is None or bva15 < 0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bva15_ge20_cc90_nr7_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность потока тело×объём 15д (bva₁₅ = {bva15:+.2f} ≥ +0.20) и сжатие CLV (5/20 = {(sum(clvs[-5:]) / 5.0) / c20:.2f} ≤ 0.90)",
            "зелёный NR7-бар сжатия (TQBR, лонг)",
        ),
    )


def detect_swing_bva15_ge32_bf90_out_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a green outside bar under strong signed 15d body-vol autocorr & body coil (TQBR).

    Pure stdlib TQBR LONG setup (graduates Iter 108 WL, PLAT 25/27, no volume gate).

    Iter 109 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=40(o16), tr=+1.18%, oW=81.2%, oo=+2.37%, oP=4.36, all=+1.66%, aW=67.5%, aP=2.83,
      ex=+0.53%, H=(+1.22,+2.09), tCl=+2.45, shc=0.100, shp=0.154, T=28 (25:-0.21%),
      AP730 [AP] (n=30,+1.33%), EX_T2T [AP] (+1.59%), CD3/7=AP/AP, HZ3/7=AP/AP,
      PLAT=25/27 PA / 24/27 AP, 3/3 controls crushed (NO_F -0.12%, OPP -0.25%, NO_C +0.86%),
      OV_EX=0.400, UQ_DIR=24 [AP] (+0.63%, oP=1.78, ex=-0.53%), PORT dDD=+1.16pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high > prev.high and last.low < prev.low and last.close > last.open):
        return None
    bfs = [
        abs(b.close - b.open) / (b.high - b.low) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    bva15 = _signed_body_vol_autocorr(ws, 15)
    if bva15 is None or bva15 < 0.32:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bva15_ge32_bf90_out_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Сильная персистентность тело×объём 15д (bva₁₅ = {bva15:+.2f} ≥ +0.32) и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            "зелёный внешний бар (TQBR, лонг)",
        ),
    )


def detect_swing_clvmm25_ge22_dry80_rc90_hang_man_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry hanging man under positive 25d CLV median-mean skew & range coil (TQBR).

    Pure stdlib TQBR SHORT setup (new ``clv_med_mean`` family, 11/11 grand slam).

    Iter 109 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=27(o11), tr=+1.30%, oW=72.7%, oo=+2.68%, oP=5.27, all=+1.86%, aW=74.1%, aP=3.47,
      ex=+0.99%, H=(+1.95,+1.77), tCl=+1.87, shc=0.111, shp=0.144, T=20 (3/3y>+1.19%),
      RAW [AP] (+1.51%), AP730 [AP] (n=21,+1.70%), EX_T2T [AP] (+1.90%), CD3/7=AP/AP,
      HZ3/7/10=AP/AP/AP, PLAT=18/27 PA / 17/27 AP,
      4/4 controls crushed (NO_F +0.01%, OPP -0.06%, NO_V +1.73%, NO_C +1.20%),
      OV_EX=0.222, UQ_DIR=21 [AP] (+1.47%, oP=4.68, ex=+0.79%).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 26:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and last.close > ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    clvmm = _clv_med_mean_diff(ws, 25)
    if clvmm is None or clvmm < 0.22:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvmm25_ge22_dry80_rc90_hang_man_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Правый сдвиг медианы CLV 25д (med−mean = {clvmm:+.2f} ≥ +0.22) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухой повешенный после 5д роста на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_clvmm15_ge22_dry80_rc90_ib_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry red inside bar under positive 15d CLV median-mean skew & range coil (TQBR).

    Pure stdlib TQBR SHORT setup (new ``clv_med_mean`` family, HZ3/7/10 AP, 3/3y positive).

    Iter 109 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=27(o11), tr=+1.32%, oW=72.7%, oo=+3.23%, oP=4.76, all=+2.10%, aW=70.4%, aP=2.91,
      ex=+0.65%, H=(+0.47,+3.61), tCl=+1.76, shc=0.111, shp=0.222, T=19 (3/3y>+1.10%),
      AP730 [AP] (n=22,+2.33%), EX_T2T [AP] (+1.70%), CD3/7=AP/AP, HZ3/7/10=AP/AP/AP,
      PLAT=12/27 PA / 12/27 AP, 4/4 controls crushed (NO_F +0.12%, OPP +0.08%, NO_V +1.50%, NO_C +0.70%),
      OV_EX=0.222, UQ_DIR=21 [AP] (+2.18%, oP=7.52, ex=+0.94%), PORT dSR=+0.004 dDD=+0.24pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high <= prev.high and last.low >= prev.low and last.close < last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    clvmm = _clv_med_mean_diff(ws, 15)
    if clvmm is None or clvmm < 0.22:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clvmm15_ge22_dry80_rc90_ib_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Правый сдвиг медианы CLV 15д (med−mean = {clvmm:+.2f} ≥ +0.22) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухой красный внутренний бар на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_rkurt25_lem80_dry85_rc90_hang_man_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry hanging man under platykurtic 25d range & range coil (TQBR).

    Pure stdlib TQBR SHORT setup (new ``range_excess_kurtosis`` family, PLAT 24/27, RAW [AP]).

    Iter 109 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=63(o26), tr=+1.23%, oW=69.2%, oo=+1.20%, oP=2.22, all=+1.22%, aW=66.7%, aP=2.61,
      ex=+0.46%, H=(+1.64,+0.81), tCl=+2.38, shc=0.048, shp=0.086, T=36 (3/3y>+0.98%),
      RAW [AP] (+0.48%), AP730 [AP] (n=41,+1.24%), EX_T2T [AP] (+1.27%), CD3/7=AP/AP,
      HZ7/10=AP/AP, PLAT=24/27 PA / 23/27 AP,
      4/4 controls crushed (NO_F +0.04%, OPP -0.04%, NO_V +0.89%, NO_C +0.34%),
      OV_EX=0.270, UQ_DIR=46 [AP] (+0.94%, oP=1.42, ex=+0.62%), PORT dDD=+0.10pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 26:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and last.close > ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    rkurt = _range_excess_kurtosis(ws, 25)
    if rkurt is None or rkurt > -0.80:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rkurt25_lem80_dry85_rc90_hang_man_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Платикуртический диапазон 25д (эксцесс log(H/L) = {rkurt:+.2f} ≤ −0.80) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухой повешенный после 5д роста на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, шорт)",
        ),
    )


def detect_swing_drs25_le34_hv09_rc90_doji30_r5p_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume doji after 5d rise under low 25d down-range share & range coil (TQBR).

    Pure stdlib TQBR SHORT setup (expands ``drs`` from LONG into SHORT, RAW [AP], HZ3/7/10 AP).

    Iter 109 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=27(o11), tr=+0.87%, oW=81.8%, oo=+2.56%, oP=6.63, all=+1.56%, aW=74.1%, aP=2.59,
      ex=+0.30%, H=(+0.18,+2.84), tCl=+3.12, shc=0.111, shp=0.155, T=21 (3/3y>+0.06%),
      RAW [AP] (+0.95%), AP730 [AP] (n=20,+2.08%), EX_T2T [AP] (+1.40%), CD3=PA/CD7=AP,
      HZ3/7/10=AP/AP/AP, PLAT=7/27 PA / 5/27 AP,
      4/4 controls crushed (NO_F +0.11%, OPP +0.05%, NO_V +0.14%, NO_C +0.15%),
      OV_EX=0.333, UQ_DIR=18 [AP] (+1.59%, oP=4.64, ex=+0.94%).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 26:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or abs(last.close - last.open) / rng > 0.30 or last.close <= ws[-6].close:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    drs25 = _down_range_share(ws, 25)
    if drs25 is None or drs25 > 0.34:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_drs25_le34_hv09_rc90_doji30_r5p_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос вверх: низкая доля красных диапазонов 25д (drs₂₅ = {drs25:.2f} ≤ 0.34) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"доджи после 5д роста на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, шорт)",
        ),
    )


def detect_swing_bva20_lem32_dry80_cc90_twzr_top_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry tweezer top under negative signed 20d body-vol autocorr & CLV coil (TQBR).

    Pure stdlib TQBR SHORT setup (expands ``bva`` into SHORT, n=91, T=43, shp=0.086).

    Iter 109 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=91(o37), tr=+0.90%, oW=59.5%, oo=+1.12%, oP=2.38, all=+0.99%, aW=60.4%, aP=1.97,
      ex=+0.50%, H=(+0.73,+1.24), tCl=+2.40, shc=0.055, shp=0.086, T=43 (23:-1.42%),
      AP730 [AP] (n=62,+1.03%), EX_T2T [AP] (+1.10%), CD3/7=AP/AP, HZ7/10=AP/AP,
      PLAT=13/27 PA / 9/27 AP, 4/4 controls crushed (NO_F -0.10%, OPP -0.22%, NO_V +0.78%, NO_C +0.23%),
      OV_EX=0.440, UQ_DIR=51 [AP] (+0.90%, oP=1.39, ex=+0.45%).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    span = max(last.high - last.low, prev.high - prev.low, 1e-12)
    if not (prev.close > prev.open and last.close < last.open and abs(last.high - prev.high) <= 0.15 * span):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    clvs = [
        abs(((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    c20 = sum(clvs) / 20.0
    if c20 <= 1e-12 or (sum(clvs[-5:]) / 5.0) / c20 > 0.90:
        return None
    bva20 = _signed_body_vol_autocorr(ws, 20)
    if bva20 is None or bva20 > -0.32:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bva20_lem32_dry80_cc90_twzr_top_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Чередование потока тело×объём 20д (bva₂₀ = {bva20:+.2f} ≤ −0.32) и сжатие CLV (5/20 = {(sum(clvs[-5:]) / 5.0) / c20:.2f} ≤ 0.90)",
            f"сухой пинцет на вершине на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_rcv20_ge55_evstar_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short an evening star under high 20d range coefficient of variation in crypto (2-factor).

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (OKXEQ:0, new ``range_cv`` family).

    Iter 109 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=41(o17), tr=+1.07%, oW=76.5%, oo=+2.22%, oP=2.72, all=+1.55%, aW=68.3%, aP=1.98,
      H=(+1.28,+1.80), tCl=+1.63, shc=0.293, shp=0.363, T=5 (3/3y>+0.91%),
      LOO=5/5 (AP=4), AP730 [AP] (n=29,+1.18%), EX_T2D [AP] (n=36,+1.05%),
      CD3/7=AP/AP, HZ3/7/10=AP/AP/AP, PLAT=3/9 PA / 2/9 AP,
      2/2 controls crushed (NO_F +0.05%, OPP -0.57%),
      OV_EX=0.439, UQ_DIR=23 (--, all=+2.08%, oP=1.27), PORT dSR=+0.005.
      CROSS_#3: OKXEQ(10):+0.71%, YFEQ(8):-0.67%, TQBR(120):+0.58%, SP2Y(26):-0.97%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    b2, b1, last = ws[-3], ws[-2], ws[-1]
    r2, r1 = b2.high - b2.low, b1.high - b1.low
    if r2 <= 0.0 or r1 <= 0.0:
        return None
    if not (
        b2.close > b2.open
        and abs(b2.close - b2.open) / r2 >= 0.45
        and abs(b1.close - b1.open) / r1 <= 0.35
        and last.close < last.open
        and last.close < (b2.open + b2.close) / 2.0
    ):
        return None
    rcv20 = _range_cv(ws, 20)
    if rcv20 is None or rcv20 < 0.55:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rcv20_ge55_evstar_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Высокая вариация диапазонов 20д (CV log(H/L) = {rcv20:.2f} ≥ 0.55)",
            "вечерняя звезда (крипто 24/7, шорт)",
        ),
    )


def detect_swing_hlmm18_ge102_dry95_doji30_r5n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a dry doji after 5d drop under high 18d median/mean range ratio in crypto (2-factor).

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (OKXEQ:0, cross-market ``hlmm``).

    Iter 109 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=33(o14), tr=+1.61%, oW=64.3%, oo=+2.43%, oP=5.04, all=+1.96%, aW=57.6%, aP=2.47,
      H=(+2.33,+1.61), tCl=+1.31, shc=0.273, shp=0.389, T=5 (3/3y>+0.29%),
      LOO=4/5 (AP=2), AP730 [AP] (n=22,+0.71%), CD3/7=AP/AP, HZ3=AP, PLAT=3/9 PA / 2/9 AP,
      3/3 controls crushed (NO_F -0.34%, OPP -0.59%, NO_V +0.73%),
      OV_EX=0.242, UQ_DIR=25 [AP] (+1.46%, oP=3.06).
      CROSS_#3: OKXEQ(10):+1.88%, YFEQ(22):-1.15%, TQBR(239):-0.40%, SP2Y(45):-0.41%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or abs(last.close - last.open) / rng > 0.30 or last.close >= ws[-6].close:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    hlmm18 = _hl_med_mean_ratio(ws, 18)
    if hlmm18 is None or hlmm18 < 1.02:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_hlmm18_ge102_dry95_doji30_r5n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Ровный/левоскошенный диапазон 18д (med/mean log(H/L) = {hlmm18:.2f} ≥ 1.02)",
            f"сухой доджи после 5д падения на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_oi_jn60_m075_hlmm25_le76_grn_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a red reversal bar under heavy-tailed 25d ranges and weak jur_net FUTOI (non-dOI).

    Pure stdlib non-``dOI`` ``_SPBFUT`` SHORT setup (``jur_net Z60 <= -0.75 [t-1]``, dual AP).

    Iter 109 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [AP] n=23(o10), tr=+0.77%, oW=60.0%, oo=+1.39%, oP=3.56, all=+1.04%, aW=56.5%, aP=2.74,
      H=(+1.00,+1.08), shc=0.174, shp=0.268, T=11 (3/3y>+0.38%),
      EX_T2T [AP] (+1.16%), LOSO=3/5 (AP=2), PLAT=10/27 (AP=9), HZ3/7=AP/AP,
      4/4 controls crushed on SP & FR, OV_OI=0.435, UQ_OI=13 (+0.87%), PORT dSR=+0.032 dDD=+1.09pp.
    - SP_FRONT 14/19 [AP]: n=10(o4), oW=100.0%, oo=+3.25%, all=+1.40%, aW=80.0%, aP=3.64, shp=0.434, T=4.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 26:
        return None
    prev, last = wb[-2], wb[-1]
    if not (prev.close > prev.open and last.close < last.open):
        return None
    hlmm25 = _hl_med_mean_ratio(wb, 25)
    if hlmm25 is None or hlmm25 > 0.76:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None or lv[1] > -0.75:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_jn60_m075_hlmm25_le76_grn_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Слабая позиция юрлиц MOEX FUTOI (Z₆₀ jur_net = {lv[1]:+.2f} ≤ −0.75, t−1) и всплески диапазона 25д (med/mean = {hlmm25:.2f} ≤ 0.76)",
            "красный разворот после зелёной свечи (SPBFUT, шорт)",
        ),
    )


def detect_swing_oi_rl60_p125_rkurt12_lem70_maru_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Long a green marubozu under platykurtic 12d ranges and elevated retail_long_pct (non-dOI).

    Pure stdlib non-``dOI`` ``_SPBFUT`` LONG setup (``retail_long_pct Z60 >= +1.25 [t-1]``, dual AP).

    Iter 109 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [AP] n=53(o22), tr=+0.85%, oW=54.5%, oo=+0.86%, oP=2.28, all=+0.85%, aW=52.8%, aP=2.07,
      H=(+0.67,+1.03), shc=0.170, shp=0.359, T=14 (3/3y>+0.66%),
      SP730 [PA] (39/+0.80%), EX_T2T [AP] (+0.61%), LOSO=3/5 (AP=2), PLAT=14/27 (AP=9), HZ7=AP,
      4/4 controls crushed on SP & FR (FR spread 3.35pp), OV_OI=0.132, UQ_OI=46 (+0.69%), PORT dSR=+0.033 dDD=+0.43pp.
    - SP_FRONT 14/19 [AP]: n=10(o4), oW=75.0%, oo=+2.04%, all=+1.85%, aW=80.0%, aP=5.39, shp=0.372, T=6.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 21:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close <= last.open or abs(last.close - last.open) / rng < 0.70:
        return None
    rkurt12 = _range_excess_kurtosis(wb, 12)
    if rkurt12 is None or rkurt12 > -0.70:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None or lv[0] < 1.25:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_rl60_p125_rkurt12_lem70_maru_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Импульс физлиц MOEX FUTOI (Z₆₀ retail_long_pct = {lv[0]:+.2f} ≥ +1.25, t−1) и ровный диапазон 12д (эксцесс = {rkurt12:+.2f} ≤ −0.70)",
            "зелёный марубозу пробоя (SPBFUT, лонг)",
        ),
    )


def detect_swing_oi_rl60_m100_drs25_ge58_shoot_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Short a shooting star under high 25d down-range share and low retail_long_pct (non-dOI).

    Pure stdlib non-``dOI`` ``_SPBFUT`` SHORT setup (``retail_long_pct Z60 <= -1.00 [t-1]``, dual AP).

    Iter 109 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [AP] n=31(o13), tr=+0.13%, oW=84.6%, oo=+3.08%, oP=7.73, all=+1.37%, aW=61.3%, aP=2.33,
      H=(+0.30,+2.37), shc=0.161, shp=0.190, T=13 (3/3y>+0.07%),
      EX_T2T [AP] (+1.77%), LOSO=3/5 (AP=3), PLAT=8/27 (AP=8), HZ7/10=AP/AP,
      4/4 controls crushed on SP & FR, OV_OI=0.290, UQ_OI=22 (+0.11%), PORT dDD=+2.19pp.
    - SP_FRONT 14/19 [AP]: n=10(o4), oW=75.0%, oo=+1.40%, all=+2.26%, aW=90.0%, aP=7.21, shp=0.324, T=6.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 26:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    uw = (last.high - max(last.open, last.close)) / rng
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (uw >= 0.50 and bf <= 0.35 and lw <= 0.20):
        return None
    drs25 = _down_range_share(wb, 25)
    if drs25 is None or drs25 < 0.58:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None or lv[0] > -1.00:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_rl60_m100_drs25_ge58_shoot_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Медвежий сдвиг MOEX FUTOI (Z₆₀ retail_long_pct = {lv[0]:+.2f} ≤ −1.00, t−1) и доля красных диапазонов 25д ({drs25:.2f} ≥ 0.58)",
            "падающая звезда (SPBFUT, шорт)",
        ),
    )


def detect_swing_bva15_ge20_dry80_rc90_maru_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a low-volume green marubozu under positive signed body-vol autocorr & range coil (TQBR).

    Pure stdlib TQBR LONG setup (new signed ``body_vol_autocorr`` family, weekday geometry, raw sim).

    Iter 108 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=74(o30), tr=+0.84%, oW=60.0%, oo=+1.47%, oP=2.73, all=+1.10%, aW=64.9%, aP=2.28,
      ex=+0.55%, H=(+0.99,+1.21), tCl=+1.29, shc=0.054, shp=0.071, T=48 (3/3y>+0.27%),
      AP730 [AP] (+1.37%, oP=3.63, shp=0.088), EX_T2T [AP] (+1.09%),
      CD3/7=AP/AP, HZ3/7=AP/AP, PLAT=11/27 PA / 10/27 AP,
      4/4 controls crushed (NO_F -0.12%, OPP -0.31%, NO_V +0.09%, NO_C +0.35%),
      OV_EX=0.081, UQ_DIR=68 [AP] (+0.89%, oo=+1.12%, ex=+0.43%, shp=0.083), PORT dSR=+0.046.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close <= last.open or abs(last.close - last.open) / rng < 0.70:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    bva15 = _signed_body_vol_autocorr(ws, 15)
    if bva15 is None or bva15 < 0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bva15_ge20_dry80_rc90_maru_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность потока тело×объём 15д (bva₁₅ = {bva15:+.2f} ≥ +0.20) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухой зелёный марубозу на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, лонг)",
        ),
    )


def detect_swing_drs20_le42_hv10_cc90_out_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a high-volume green outside bar under low 20d down-range share & CLV coil (TQBR).

    Pure stdlib TQBR LONG setup (new ``down_range_share`` family, RAW_BR [AP], HZ3/7/10 [AP]).

    Iter 108 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=60(o24), tr=+0.52%, oW=62.5%, oo=+2.09%, oP=2.76, all=+1.15%, aW=58.3%, aP=2.08,
      ex=+0.28%, H=(+0.38,+1.91), tCl=+1.06, shc=0.083, shp=0.124, T=40,
      AP730 [AP] (+1.75%, oP=4.98, shp=0.137), RAW [AP] (+0.84%), EX_T2T [PA] (+0.81%),
      CD3/7=AP/AP, HZ3/7/10=AP/AP/AP, PLAT=15/27 PA / 9/27 AP,
      OV_EX=0.300, UQ_DIR=42 [AP] (+1.76%, oW=70.6%, oo=+3.27%, ex=+0.78%, shp=0.130),
      PORT dSR=+0.065 dDD=-0.71pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high > prev.high and last.low < prev.low and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    clvs = [
        abs(((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    c20 = sum(clvs) / 20.0
    if c20 <= 1e-12 or (sum(clvs[-5:]) / 5.0) / c20 > 0.90:
        return None
    drs20 = _down_range_share(ws, 20)
    if drs20 is None or drs20 > 0.42:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_drs20_le42_hv10_cc90_out_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Низкая доля красных диапазонов 20д (drs₂₀ = {drs20:.2f} ≤ 0.42) и сжатие CLV (5/20 = {(sum(clvs[-5:]) / 5.0) / c20:.2f} ≤ 0.90)",
            f"зелёный внешний бар на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, лонг)",
        ),
    )


def detect_swing_rac2_25_ge25_hv10_rc90_maru_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a high-volume green marubozu under positive lag-2 range autocorr & range coil (TQBR).

    Pure stdlib TQBR LONG setup (expands ``rac2`` outside ``nr7_grn_L``, 4/4y positive, 4/4 ctrl).

    Iter 108 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=89(o36), tr=+0.61%, oW=61.1%, oo=+1.29%, oP=2.34, all=+0.89%, aW=60.7%, aP=1.77,
      ex=+0.76%, H=(+0.65,+1.11), tCl=+1.41, shc=0.045, shp=0.141, T=48 (4/4y>+0.37%),
      AP730 [AP] (+1.19%, oP=3.40, shp=0.138), EX_T2T [AP] (+0.97%), CD3/7=AP/AP,
      PLAT=16/27 PA / 16/27 AP, 4/4 controls crushed (NO_F -0.13%, OPP -0.40%, NO_V -0.07%, NO_C -0.23%),
      OV_EX=0.393, UQ_DIR=54 [AP] (+0.66%, oW=63.6%, oo=+0.71%, shp=0.100).
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 28:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close <= last.open or abs(last.close - last.open) / rng < 0.70:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    rac2 = _hl_range_lag2_autocorr(ws, 25)
    if rac2 is None or rac2 < 0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rac2_25_ge25_hv10_rc90_maru_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность диапазона 25д (lag-2 rac₂ = {rac2:+.2f} ≥ +0.25) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"зелёный марубозу на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, лонг)",
        ),
    )


def detect_swing_riqrr25_ge165_dry85_gc80_doji25_r3p_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a low-volume doji after 3d rise under high 25d ret-IQR/std & gap coil (TQBR).

    Pure stdlib TQBR SHORT setup (new ``ret_iqr_ratio`` family, tCl=+4.21, aP=4.27).

    Iter 108 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=45(o18), tr=+2.40%, oW=72.2%, oo=+0.79%, oP=2.10, all=+1.75%, aW=77.8%, aP=4.27,
      ex=+0.22%, H=(+2.81,+0.74), tCl=+4.21, shc=0.067, shp=0.127, T=28 (3/3y>+1.03%),
      AP730 [AP] (+1.21%, oP=3.24, shp=0.259), EX_T2T [AP] (+1.59%), CD3/7=AP/AP, HZ7/10=AP/AP,
      PLAT=10/27 PA / 10/27 AP, OV_EX=0.156,
      UQ_DIR=38 [AP] (+1.98%, oW=75.0%, oo=+1.12%, shp=0.117), PORT dSR=+0.003 dDD=+0.17pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 28:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or abs(last.close - last.open) / rng > 0.25 or last.close <= ws[-4].close:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    gaps = [
        (abs(ws[-20 + k].open - ws[-21 + k].close) / ws[-21 + k].close)
        if ws[-21 + k].close > 0.0
        else 0.0
        for k in range(20)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.80:
        return None
    riqrr25 = _ret_iqr_std_ratio(ws, 25)
    if riqrr25 is None or riqrr25 < 1.65:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_riqrr25_ge165_dry85_gc80_doji25_r3p_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Широкий IQR/std доходностей 25д (riqrr₂₅ = {riqrr25:.2f} ≥ 1.65) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.80)",
            f"сухой доджи после 3д роста на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, шорт)",
        ),
    )


def detect_swing_clva2_25_lem20_dry85_rc90_hi10_fail_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a low-volume failed 10d high breakout under neg lag-2 CLV autocorr & range coil (TQBR).

    Pure stdlib TQBR SHORT setup (new ``clv_autocorr2`` family, 27/27 AP plateau, HZ3/7/10 AP).

    Iter 108 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=51(o21), tr=+1.69%, oW=66.7%, oo=+1.18%, oP=2.10, all=+1.48%, aW=76.5%, aP=3.07,
      ex=+0.31%, H=(+2.16,+0.83), tCl=+2.43, shc=0.078, shp=0.097, T=32 (3/3y>+0.25%),
      AP730 [AP] (+0.73%, oP=1.97, shp=0.216), EX_T2T [AP] (+1.26%),
      CD3/7=AP/AP, HZ3/7/10=AP/AP/AP, PLAT=27/27 PA / 27/27 AP,
      OV_EX=0.431, UQ_DIR=29 [AP] (+1.33%, oW=66.7%, oo=+0.69%, shp=0.147), PORT dSR=+0.004.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 28:
        return None
    last = ws[-1]
    prev_hi10 = max(b.high for b in ws[-11:-1])
    if not (last.high > prev_hi10 and last.close < prev_hi10 and last.close < last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    clva2 = _clv_lag2_autocorr(ws, 25)
    if clva2 is None or clva2 > -0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clva2_25_lem20_dry85_rc90_hi10_fail_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Чередование CLV 25д (lag-2 clva₂ = {clva2:+.2f} ≤ -0.20) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухой ложный пробой 10д макс. на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, шорт)",
        ),
    )


def detect_swing_hlmm25_le76_dry80_grn_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a low-volume red reversal after green under low 25d range median/mean (TQBR, 2-factor).

    Pure stdlib TQBR SHORT setup (new ``hl_med_mean_ratio`` family, n=210, T=52, HZ3/7/10 AP).

    Iter 108 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=210(o84), tr=+0.51%, oW=59.5%, oo=+1.48%, oP=1.99, all=+0.90%, aW=58.6%, aP=1.65,
      ex=+0.22%, H=(+0.58,+1.21), tCl=+3.09, shc=0.071, shp=0.197, T=52 (4/4y>+0.23%),
      AP730 [AP] (+0.85%, oP=1.79, shp=0.230), EX_T2T [AP] (+0.67%),
      CD3/7=AP/AP, HZ3/7/10=AP/AP/AP, PLAT=21/27 PA / 18/27 AP,
      OV_EX=0.433, UQ_DIR=119 [AP] (+0.49%, oo=+0.99%, shp=0.139), PORT dDD=+0.54pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 28:
        return None
    prev, last = ws[-2], ws[-1]
    if not (prev.close > prev.open and last.close < last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    hlmm25 = _hl_med_mean_ratio(ws, 25)
    if hlmm25 is None or hlmm25 > 0.76:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_hlmm25_le76_dry80_grn_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Хвостовые всплески диапазона 25д (med/mean log(H/L) = {hlmm25:.2f} ≤ 0.76)",
            f"сухой красный разворот после зелёной на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_riqr20_ge95_dry85_rc90_hang_man_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a low-volume hanging man under wide 20d range IQR ratio & range coil (TQBR).

    Pure stdlib TQBR SHORT setup (expands ``riqr`` outside ``nr7_red_S``, RAW [PA], HZ3/7/10 AP).

    Iter 108 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=34(o14), tr=+0.79%, oW=64.3%, oo=+3.93%, oP=4.95, all=+2.08%, aW=61.8%, aP=3.24,
      ex=+0.29%, H=(+0.96,+3.21), tCl=+1.62, shc=0.088, shp=0.249, T=23,
      AP730 [AP] (+2.46%, oP=6.31, shp=0.309), RAW [PA] (+0.51%), EX_T2T [AP] (+1.76%),
      CD3/7=AP/AP, HZ3/7/10=AP/AP/AP, PLAT=13/27 PA / 8/27 AP,
      OV_EX=0.353, UQ_DIR=22 [AP] (+2.89%, oW=77.8%, oo=+6.21%, ex=+1.41%, shp=0.240),
      PORT dSR=+0.023 dDD=-0.14pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and last.close > ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    riqr20 = _range_iqr_ratio(ws, 20)
    if riqr20 is None or riqr20 < 0.95:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_riqr20_ge95_dry85_rc90_hang_man_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Широкий межквартильный разброс диапазонов 20д (riqr₂₀ = {riqr20:.2f} ≥ 0.95) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"сухой повешенный на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, шорт)",
        ),
    )


def detect_swing_bva18_lem25_dry95_maru_red_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a dry red marubozu under negative 18d body×logV autocorr in crypto (2-factor).

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (OKXEQ:0, raw 24/7, tunes Iter 107 WL).

    Iter 108 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=29(o12), tr=+3.06%, oW=83.3%, oo=+3.40%, oP=5.96, all=+3.20%, aW=79.3%, aP=6.20,
      H=(+3.42,+3.00), tCl=+3.89, shc=0.276, shp=0.274, T=5 (3/3y>+2.18%),
      AP730 [AP] (n=20, +2.91%), EX_T2D [PA] (n=13, +3.39%), LOO=5/5 PA / 5/5 AP,
      CD3/7=AP/AP, HZ3/7/10=AP/AP/AP, PLAT=21/27 PA / 20/27 AP,
      OV_EX=0.448, UQ_DIR=16 [AP] (+2.22%, oW=85.7%, oo=+3.15%, shp=0.374).
      CROSS_#3: OKXEQ(30):+0.04%, YFEQ(44):-1.74%, TQBR(604):-0.10%, SP2Y(146):+0.48%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close >= last.open or abs(last.close - last.open) / rng < 0.70:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.95:
        return None
    bva18 = _abs_body_logvol_autocorr(ws, 18)
    if bva18 is None or bva18 > -0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bva18_lem25_dry95_maru_red_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Чередование импульса |тело|×logV 18д (bva₁₈ = {bva18:+.2f} ≤ -0.25)",
            f"сухой красный марубозу на объёме {last.volume / avg_vol:.2f}× ≤ 0.95× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_vr3q25_le25_hv10_cc90_doji30_r5n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a high-volume doji after 5d drop under low 60d pct rank of VR(3,25) & CLV coil (crypto).

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (OKXEQ:0, raw 24/7, expands ``vr3q``).

    Iter 108 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=26(o11), tr=+2.06%, oW=81.8%, oo=+1.93%, oP=2.92, all=+2.00%, aW=73.1%, aP=2.72,
      H=(+2.64,+1.37), tCl=+1.98, shc=0.308, shp=0.271, T=5 (3/3y>+1.22%),
      AP730 [AP] (n=18, +1.95%), EX_T2D [PA] (n=12, +2.82%), LOO=5/5 PA / 5/5 AP,
      CD3/7=AP/AP, HZ3/7/10=AP/AP/AP, PLAT=7/27 PA / 7/27 AP,
      OV_EX=0.269, UQ_DIR=19 [AP] (+1.57%, oW=75.0%, oo=+0.84%, shp=0.375).
      CROSS_#3: OKXEQ(15):+1.83%, YFEQ(30):-1.82%, TQBR(166):-0.58%, SP2Y(64):-0.40%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 46:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or abs(last.close - last.open) / rng > 0.30 or last.close >= ws[-6].close:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    clvs = [
        abs(((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    c20 = sum(clvs) / 20.0
    if c20 <= 1e-12 or (sum(clvs[-5:]) / 5.0) / c20 > 0.90:
        return None
    vr3q25 = _vr3_causal_quantile(ws, 25, lookback=60)
    if vr3q25 is None or vr3q25 > 0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vr3q25_le25_hv10_cc90_doji30_r5n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Низкий 60д перцентиль VR(3,25) ({vr3q25:.2f} ≤ 0.25) и сжатие CLV (5/20 = {(sum(clvs[-5:]) / 5.0) / c20:.2f} ≤ 0.90)",
            f"доджи после 5д падения на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_clva2_12_ge30_hv09_doji30_r5n_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a high-volume doji after 5d drop under positive lag-2 CLV autocorr in crypto (2-factor).

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (OKXEQ:0, raw 24/7, new ``clva2``).

    Iter 108 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=38(o16), tr=+1.66%, oW=75.0%, oo=+0.92%, oP=1.62, all=+1.35%, aW=71.1%, aP=1.89,
      H=(+1.95,+0.75), tCl=+1.73, shc=0.289, shp=0.272, T=5,
      AP730 [AP] (n=23, +1.36%), EX_T2D [AP] (n=18, +1.37%), LOO=4/5 PA / 4/5 AP,
      CD3/7=AP/AP, PLAT=12/27 PA / 10/27 AP,
      3/3 controls crushed (NO_F -0.73%, OPP -0.89%, NO_V +0.15%),
      OV_EX=0.447, UQ_DIR=21 [AP] (+1.16%, oW=66.7%, oo=+0.81%, shp=0.300), PORT dDD=+1.77pp.
      CROSS_#3: OKXEQ(10):+1.23%, YFEQ(50):-0.52%, TQBR(228):-0.63%, SP2Y(87):-0.72%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0 or abs(last.close - last.open) / rng > 0.30 or last.close >= ws[-6].close:
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    clva2 = _clv_lag2_autocorr(ws, 12)
    if clva2 is None or clva2 < 0.30:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_clva2_12_ge30_hv09_doji30_r5n_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность CLV 12д (lag-2 clva₂ = {clva2:+.2f} ≥ +0.30)",
            f"доджи после 5д падения на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_oi_ls60_m075_drs25_ge60_maru_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Long a green marubozu under heavy 25d down-range share and institutional FUTOI crowding (non-dOI).

    Pure stdlib non-``dOI`` ``_SPBFUT`` LONG setup (``lspread60 <= -0.75 [t-1]``, dual AP).

    Iter 108 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [AP] n=31(o13), tr=+1.04%, oW=76.9%, oo=+1.68%, oP=3.66, all=+1.31%, aW=61.3%, aP=2.44,
      H=(+0.51,+2.06), tCl=+1.14, shc=0.226, shp=0.315, T=12 (3/3y>+0.51%),
      SP730 [AP] (+1.88%), LOSO=3/4 AP, PLAT=7/27 PA / 7/27 AP,
      4/4 controls crushed on SP & FR, OV_OI=0.129, UQ_OI=27 [AP] (+1.45%, oo=+2.29%, shp=0.258).
    - SP_FRONT 14/19 [AP]: n=17(o7), oW=71.4%, oo=+1.11%, oP=2.00, all=+0.55%, aW=58.8%, aP=1.50, T=10.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 26:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close <= last.open or abs(last.close - last.open) / rng < 0.70:
        return None
    drs25 = _down_range_share(wb, 25)
    if drs25 is None or drs25 < 0.60:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None:
        return None
    lspread60 = lv[0] - lv[1]
    if lspread60 > -0.75:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_ls60_m075_drs25_ge60_maru_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос MOEX FUTOI (Z₆₀ retail−jur = {lspread60:+.2f} ≤ −0.75, t−1) и доля красного диапазона 25д ({drs25:.2f} ≥ 0.60)",
            "зелёный марубозу выкупа (SPBFUT, лонг)",
        ),
    )


def detect_swing_oi_ls60_m100_clvs12_ge50_maru_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    positioning_history: Sequence[FortsPositioningPoint],
) -> SwingCandidate | None:
    """Long a green marubozu under positive 12d CLV skew and institutional FUTOI crowding (non-dOI).

    Pure stdlib non-``dOI`` ``_SPBFUT`` LONG setup (``lspread60 <= -1.00 [t-1]``, LOSO 4/4 AP).

    Iter 108 (SP2Y + FUTOI 3Y DUAL CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - SP2Y [AP] n=23(o10), tr=+0.96%, oW=70.0%, oo=+2.26%, oP=4.27, all=+1.53%, aW=65.2%, aP=3.67,
      H=(+0.89,+2.11), tCl=+2.75, shc=0.174, shp=0.178, T=13,
      SP730 [AP] (+1.31%), EX_T2T [AP] (+2.65%), LOSO=4/4 AP, PLAT=12/27 AP,
      OV_OI=0.261, UQ_OI=17 [AP] (+1.25%, oo=+1.58%, shp=0.196), PORT dSR=+0.045.
    - SP_FRONT 14/19 [AP]: n=10(o4), oW=75.0%, oo=+1.48%, oP=2.21, all=+2.17%, aW=80.0%, aP=4.73, T=8.
    """
    iu = instrument_id.upper()
    if not bars or not positioning_history or not iu.endswith("_SPBFUT"):
        return None
    if bars[-1].ts.weekday() >= 5:
        return None
    wb = _weekday_bars(bars[-120:])
    if len(wb) < 21:
        return None
    last = wb[-1]
    rng = last.high - last.low
    if rng <= 0.0 or last.close <= last.open or abs(last.close - last.open) / rng < 0.70:
        return None
    clvs12 = _clv_population_skew(wb, 12)
    if clvs12 is None or clvs12 < 0.50:
        return None
    lv = _causal_retail_and_jur_net_level_zscores(
        positioning_history,
        last.ts.date().isoformat(),
        window=60,
    )
    if lv is None:
        return None
    lspread60 = lv[0] - lv[1]
    if lspread60 > -1.00:
        return None
    atr14 = compute_daily_atr(wb[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_oi_ls60_m100_clvs12_ge50_maru_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Перекос MOEX FUTOI (Z₆₀ retail−jur = {lspread60:+.2f} ≤ −1.00, t−1) и правый скос CLV 12д ({clvs12:+.2f} ≥ +0.50)",
            "зелёный марубозу выкупа (SPBFUT, лонг)",
        ),
    )


def detect_swing_brc20_le00_hv10_rc90_doji25_r3p_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume doji after 3d rise under non-positive 20d body-range corr & range coil (TQBR).

    Pure stdlib TQBR SHORT setup (weekday geometry, raw sim, 11/11 grand slam).

    Iter 107 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=52(o21), tr=+1.30%, oW=71.4%, oo=+1.60%, oP=3.98, all=+1.42%, aW=65.4%, aP=3.03,
      ex=+0.34%, H=(+1.38,+1.46), tCl=+3.15, shc=0.115, shp=0.130, T=32 (4/4y>+0.47%),
      AP730 [AP] (n=33, oW=85.7%, oo=+2.87%, oP=44.01, +1.73%, aW=69.7%, aP=4.34, ex=+0.71%, tCl=+3.41),
      RAW_BR [AP] (n=120, +0.66%, aP=1.67), EX_T2T [AP] (n=45, +1.19%, aP=2.71),
      CD0/3/7=AP/AP/AP, HZ3/7/10=AP/AP/AP, PLAT=21/27 PA / 20/27 AP,
      4/4 controls crushed (NO_F +0.10%, OPP -0.09%, NO_V +0.26%, NO_C +0.32%),
      OV_EX=0.442, UQ_DIR=29 [AP] (+2.09%, aW=69.0%, aP=5.37, ex=+0.84%, tCl=+3.87), PORT dSR=+0.005.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf = abs(last.close - last.open) / rng
    if not (bf <= 0.25 and last.close > ws[-4].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    brc20 = _body_range_corr(ws, 20)
    if brc20 is None or brc20 > 0.0:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_brc20_le00_hv10_rc90_doji25_r3p_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Слабая/отриц. связь тело/диапазон 20д (brc₂₀ = {brc20:+.2f} ≤ 0.00) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"доджи после 3д роста на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, шорт)",
        ),
    )


def detect_swing_brc20_lem10_hv09_cc90_2red_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a green reversal after 2 red bars under negative 20d body-range corr & CLV coil (TQBR).

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, 4/4 controls crushed).

    Iter 107 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=37(o15), tr=+1.55%, oW=60.0%, oo=+1.02%, oP=2.54, all=+1.34%, aW=67.6%, aP=2.62,
      ex=+1.00%, H=(+1.64,+1.06), tCl=+2.45, shc=0.108, shp=0.136, T=27,
      AP730 [AP] (n=23, oo=+0.60%, oP=1.69, +1.81%, aW=69.6%, aP=3.88, ex=+1.32%, tCl=+2.50),
      EX_T2T [AP] (n=34, +0.85%, aP=1.95, ex=+0.68%), CD0/3/7=AP/AP/AP, PLAT=9/27 PA / 8/27 AP,
      4/4 controls crushed (NO_F -0.59%, OPP -0.68%, NO_V +0.20%, NO_C +0.10%),
      OV_EX=0.108, UQ_DIR=33 [AP] (+0.86%, aP=1.93, ex=+0.65%), PORT dSR=+0.018.
      (Caveats: RAW_BR --, HZ3/7/10 --.)
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    b2, b1, last = ws[-3], ws[-2], ws[-1]
    if not (b2.close < b2.open and b1.close < b1.open and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    clvs = [
        abs(((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    c20 = sum(clvs) / 20.0
    if c20 <= 1e-12 or (sum(clvs[-5:]) / 5.0) / c20 > 0.90:
        return None
    brc20 = _body_range_corr(ws, 20)
    if brc20 is None or brc20 > -0.10:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_brc20_lem10_hv09_cc90_2red_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Отрицательная связь тело/диапазон 20д (brc₂₀ = {brc20:+.2f} ≤ -0.10) и сжатие CLV (5/20 = {(sum(clvs[-5:]) / 5.0) / c20:.2f} ≤ 0.90)",
            f"зелёный разворот после 2 красных на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (TQBR, лонг)",
        ),
    )


def detect_swing_riqr20_ge90_dry80_gc80_nr7_red_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a low-volume red NR7 under high 20d range IQR ratio and gap coil (TQBR).

    Pure stdlib TQBR SHORT setup (new range_iqr_ratio family, weekday geometry, raw sim).

    Iter 107 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=82(o33), tr=+0.72%, oW=66.7%, oo=+3.20%, oP=3.43, all=+1.72%, aW=65.9%, aP=2.62,
      ex=+1.29%, H=(+0.85,+2.58), tCl=+2.84, shc=0.073, shp=0.198, T=40,
      AP730 [AP] (n=63, oo=+3.44%, oP=3.11, +1.95%, aW=63.5%, aP=2.73, ex=+1.49%),
      EX_T2T [AP] (n=73, +1.11%, aP=1.98, ex=+0.68%), CD0/3/7=AP/AP/AP, HZ3/7/10=AP/AP/AP,
      PLAT=16/27 PA / 15/27 AP, OV_EX=0.390,
      UQ_DIR=50 [AP] (+1.22%, aW=68.0%, aP=1.96, ex=+0.85%, tCl=+2.00), PORT dSR=+0.022 dDD=+0.03pp.
      (Caveat: RAW_BR --.)
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    if last.close >= last.open:
        return None
    last_rng = last.high - last.low
    if last_rng <= 0.0 or last_rng > min(b.high - b.low for b in ws[-7:]):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    gaps = [
        (abs(ws[-20 + k].open - ws[-21 + k].close) / ws[-21 + k].close)
        if ws[-21 + k].close > 0.0
        else 0.0
        for k in range(20)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.80:
        return None
    riqr20 = _range_iqr_ratio(ws, 20)
    if riqr20 is None or riqr20 < 0.90:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_riqr20_ge90_dry80_gc80_nr7_red_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Широкий межквартильный разброс диапазонов 20д (riqr₂₀ = {riqr20:.2f} ≥ 0.90) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.80)",
            f"сухой красный NR7 на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, шорт)",
        ),
    )


def detect_swing_pccz15_lem140_dry85_cc90_nr7_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a low-volume green NR7 under compressed Parkinson/CC vol z-score & CLV coil (TQBR).

    Pure stdlib TQBR LONG setup (new park_cc_z family, weekday geometry, raw sim).

    Iter 107 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=72(o29), tr=+0.78%, oW=65.5%, oo=+2.27%, oP=3.49, all=+1.38%, aW=63.9%, aP=2.55,
      ex=+0.45%, H=(+0.52,+2.24), tCl=+1.94, shc=0.042, shp=0.206, T=44,
      AP730 [AP] (n=50, oW=70.0%, oo=+1.82%, +1.82%, aW=66.0%, aP=3.32, ex=+0.71%),
      EX_T2T [AP] (n=67, +0.79%, aP=1.83), CD0/3/7=AP/AP/AP, HZ3/10=AP/AP,
      PLAT=24/27 PA / 24/27 AP, OV_EX=0.167,
      UQ_DIR=60 [AP] (+0.97%, aP=1.92, ex=+0.29%, tCl=+1.58), PORT dSR=+0.057 dDD=+1.06pp.
      (Caveat: RAW_BR --, 2024 -0.32%.)
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 43:
        return None
    last = ws[-1]
    if last.close <= last.open:
        return None
    last_rng = last.high - last.low
    if last_rng <= 0.0 or last_rng > min(b.high - b.low for b in ws[-7:]):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    clvs = [
        abs(((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    c20 = sum(clvs) / 20.0
    if c20 <= 1e-12 or (sum(clvs[-5:]) / 5.0) / c20 > 0.90:
        return None
    pccz15 = _park_cc_zscore(ws, 15, lookback=60)
    if pccz15 is None or pccz15 > -1.40:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_pccz15_lem140_dry85_cc90_nr7_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Низкое отношение Паркинсон/CC 15д (pccz₁₅ = {pccz15:+.2f} ≤ -1.40σ) и сжатие CLV (5/20 = {(sum(clvs[-5:]) / 5.0) / c20:.2f} ≤ 0.90)",
            f"сухой зелёный NR7 на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, лонг)",
        ),
    )


def detect_swing_rac2_20_lem25_dry85_cc90_nr7_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a low-volume green NR7 under negative lag-2 range autocorr and CLV coil (TQBR).

    Pure stdlib TQBR LONG setup (new range_autocorr2 family, 4/4y positive, OV_EX=0.090).

    Iter 107 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=89(o36), tr=+0.61%, oW=63.9%, oo=+1.04%, oP=3.01, all=+0.78%, aW=61.8%, aP=1.88,
      ex=+0.52%, H=(+0.64,+0.92), tCl=+2.06, shc=0.056, shp=0.076, T=44 (4/4y>+0.32%),
      AP730 [AP] (n=60, oo=+1.08%, oP=2.49, +0.99%, aW=63.3%, aP=2.46, ex=+0.55%, tCl=+2.13),
      EX_T2T [AP] (n=83, +0.57%, aP=1.60, ex=+0.44%), CD0/3/7=AP/AP/AP, HZ7/10=AP/AP,
      PLAT=16/27 PA / 12/27 AP, OV_EX=0.090,
      UQ_DIR=81 [AP] (+0.71%, oo=+1.18%, oP=3.75, aP=1.78, ex=+0.53%), PORT dSR=+0.027 dDD=+0.32pp.
      (Caveat: RAW_BR --.)
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    last = ws[-1]
    if last.close <= last.open:
        return None
    last_rng = last.high - last.low
    if last_rng <= 0.0 or last_rng > min(b.high - b.low for b in ws[-7:]):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    clvs = [
        abs(((b.close - b.low) - (b.high - b.close)) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    c20 = sum(clvs) / 20.0
    if c20 <= 1e-12 or (sum(clvs[-5:]) / 5.0) / c20 > 0.90:
        return None
    rac2 = _hl_range_lag2_autocorr(ws, 20)
    if rac2 is None or rac2 > -0.25:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rac2_20_lem25_dry85_cc90_nr7_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Чередование диапазона 20д (lag-2 rac₂ = {rac2:+.2f} ≤ -0.25) и сжатие CLV (5/20 = {(sum(clvs[-5:]) / 5.0) / c20:.2f} ≤ 0.90)",
            f"сухой зелёный NR7 на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, лонг)",
        ),
    )


def detect_swing_sbvs15_lem60_dry85_bf90_bear_harami_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a low-volume bearish harami under negative 15d signed-body-vol skew & body coil (TQBR).

    Pure stdlib TQBR SHORT setup (new signed_body_vol_skew family, PLAT 24/27 PA&AP, 4/4y positive).

    Iter 107 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=36(o15), tr=+1.27%, oW=73.3%, oo=+2.53%, oP=6.41, all=+1.80%, aW=66.7%, aP=3.24,
      ex=+0.36%, H=(+1.55,+2.04), tCl=+2.59, shc=0.083, shp=0.123, T=27 (4/4y>+0.50%),
      AP730 [AP] (n=25, oW=80.0%, oo=+3.62%, oP=10.36, +1.89%, aW=68.0%, aP=3.87, ex=+0.78%),
      RAW_BR [PA] (n=63, +0.43%), EX_T2T [AP] (n=34, +1.29%, aP=2.51),
      CD0/3/7=AP/AP/AP, HZ3/7/10=AP/AP/AP, PLAT=24/27 PA / 24/27 AP,
      OV_EX=0.389, UQ_DIR=22 [AP] (+1.12%, oP=2.87, aP=2.01), PORT dSR=+0.014.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    pr = prev.high - prev.low
    lr = last.high - last.low
    if pr <= 0.0 or lr <= 0.0:
        return None
    bf_prev = abs(prev.close - prev.open) / pr
    bf_last = abs(last.close - last.open) / lr
    if not (
        prev.close > prev.open
        and last.close < last.open
        and last.open <= prev.close
        and last.close >= prev.open
        and bf_last <= 0.65 * max(bf_prev, 1e-12)
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.85:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    sbvs15 = _signed_body_vol_skew(ws, 15)
    if sbvs15 is None or sbvs15 > -0.60:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_sbvs15_lem60_dry85_bf90_bear_harami_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Левый скос объёмно-взвеш. тела 15д (sbvs₁₅ = {sbvs15:+.2f} ≤ -0.60) и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            f"сухое медвежье харами на объёме {last.volume / avg_vol:.2f}× ≤ 0.85× (TQBR, шорт)",
        ),
    )


def detect_swing_vr3q20_le20_hv10_doji30_r5p_crypto_short(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Short a high-volume doji after 5d rise when 60d causal VR(3,20) rank <= 0.20 (crypto 2-factor).

    Pure stdlib crypto-only ``_is_crypto_perp`` SHORT setup (raw 24/7, ``OKXEQ:0``, no coil).

    Iter 107 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=49(o20), tr=+1.71%, oW=70.0%, oo=+1.23%, oP=2.18, all=+1.52%, aW=57.1%, aP=1.93,
      H=(+1.74,+1.30), tCl=+1.89, shc=0.306, shp=0.360, T=5 (3/3y>+0.40%),
      AP730 [AP] (n=31, oo=+0.35%, oP=1.30, +1.50%, aW=61.3%, aP=2.08),
      LOO=5/5 PA / 4/5 AP, CD3/7=AP/AP, HZ3/7/10=AP/AP/AP, PLAT=8/27 PA / 5/27 AP,
      3/3 controls crushed (NO_F -0.14%, OPP -0.56%, NO_V +0.36%),
      OV_EX=0.388, UQ_DIR=30 [AP] (oW=83.3%, oo=+2.24%, oP=5.43, +0.92%, H=(+0.87,+0.98)).
      CROSS_#3: OKXEQ(26):+0.00%, YFEQ(49):+0.54%, TQBR(380):-0.22%, SP2Y(106):-0.36%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 43:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    bf = abs(last.close - last.open) / rng
    if not (bf <= 0.30 and last.close > ws[-6].close):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    vr3q = _vr3_causal_quantile(ws, 20, lookback=60)
    if vr3q is None or vr3q > 0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_vr3q20_le20_hv10_doji30_r5p_crypto_short",
        direction="short",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Низкий 60д перцентиль VR(3,20) (q = {vr3q:.2f} ≤ 0.20 — возвратный режим)",
            f"доджи после 5д роста на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (крипто 24/7, шорт)",
        ),
    )


def detect_swing_brc25_ge30_hv09_rc90_hammer_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a hammer under positive 25d body-range correlation and range coil in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (11/11 grand slam, ``OKXEQ:0``).

    Iter 107 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=27(o11), tr=+1.01%, oW=72.7%, oo=+2.79%, oP=4.65, all=+1.74%, aW=63.0%, aP=2.18,
      H=(+1.30,+2.14), tCl=+1.52, shc=0.259, shp=0.282, T=5 (3/3y>+0.27%),
      AP730 [AP] (n=20, oo=+2.00%, oP=2.90, +1.45%, aP=2.03), EX_T2D [PA] (n=19, +0.52%),
      LOO=5/5 PA / 5/5 AP, CD0/3/7=AP/AP/AP, HZ3/7/10=AP/AP/AP, PLAT=14/27 PA / 12/27 AP,
      4/4 controls crushed (NO_F -0.56%, OPP -3.25%, NO_V +0.31%, NO_C +0.13%),
      OV_EX=0.296, UQ_DIR=19 [AP] (oo=+1.77%, oP=2.68, +1.07%), PORT dDD=+0.62pp.
      CROSS_#3: OKXEQ(9):+0.10%, YFEQ(30):-0.47%, TQBR(114):-0.35%, SP2Y(56):-0.98%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 30:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    uw = (last.high - max(last.open, last.close)) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and uw <= 0.20):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    hls = [math.log(b.high / b.low) if b.high > b.low > 0.0 else 0.0 for b in ws[-20:]]
    r20 = sum(hls) / 20.0
    if r20 <= 1e-12 or (sum(hls[-5:]) / 5.0) / r20 > 0.90:
        return None
    brc25 = _body_range_corr(ws, 25)
    if brc25 is None or brc25 < 0.30:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_brc25_ge30_hv09_rc90_hammer_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Положит. связь тело/диапазон 25д (brc₂₅ = {brc25:+.2f} ≥ +0.30) и сжатие диапазона (5/20 = {(sum(hls[-5:]) / 5.0) / r20:.2f} ≤ 0.90)",
            f"молот на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_rac2_20_ge30_hv09_hammer_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Long a hammer under persistent lag-2 range autocorrelation in crypto (2-factor).

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, no coil).

    Iter 107 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=25(o10), tr=+3.99%, oW=60.0%, oo=+0.66%, oP=1.53, all=+2.66%, aW=64.0%, aP=3.08,
      H=(+3.69,+1.70), tCl=+2.09, shc=0.320, shp=0.317, T=5,
      AP730 [AP] (n=17, oo=+1.17%, oP=1.79, +1.03%, aP=1.71),
      LOO=4/5 PA / 4/5 AP, PLAT=11/27 PA / 10/27 AP, HZ3=AP (+2.09%),
      NO_F -1.16%, OPP -1.50% (NO_V AP +1.49%),
      OV_EX=0.280, UQ_DIR=18 [AP] (oo=+1.35%, oP=2.18, +2.19%, aP=2.61, tCl=+1.65),
      PORT dSR=+0.067 dDD=+2.81pp.
      CROSS_#3: OKXEQ(10):+0.29%, YFEQ(37):-1.80%, TQBR(200):-0.49%, SP2Y(47):-0.03%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    last = ws[-1]
    rng = last.high - last.low
    if rng <= 0.0:
        return None
    lw = (min(last.open, last.close) - last.low) / rng
    uw = (last.high - max(last.open, last.close)) / rng
    bf = abs(last.close - last.open) / rng
    if not (lw >= 0.50 and bf <= 0.35 and uw <= 0.20):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    rac2 = _hl_range_lag2_autocorr(ws, 20)
    if rac2 is None or rac2 < 0.30:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rac2_20_ge30_hv09_hammer_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность диапазона 20д (lag-2 rac₂ = {rac2:+.2f} ≥ +0.30)",
            f"молот на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_bvc20_le20_hv10_cc90_bull_eng_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a high-volume bullish engulfing under weak 20d body-volume corr and CLV coil (TQBR).

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, zero EMA/SMA(50)/VoV/TTM).

    Iter 105 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=28(o12), tr=+2.30%, oW=66.7%, oo=+1.12%, oP=2.73, all=+1.80%, aW=75.0%, aP=4.06,
      ex=+0.34%, H=(+2.40,+1.19), tCl=+2.80, shc=0.107, sh+=0.245, T=22,
      AP730 [AP] (n=20, oW=87.5%, oo=+1.38%, oP=5.41, +1.86%, aP=4.22, ex=+0.67%),
      EX_T2T [AP] (+1.26%), PLAT=57/81 PA / 56/81 AP, CD3/7=AP/AP, HZ3/7/10=AP/AP/AP,
      4/4 controls crushed (NO_FEAT -0.26%, FEAT_OPP -0.45%, NO_VOL +0.89%, NO_COMP +0.37%),
      OV_EX=2/28 (0.071), UQ_DIR=26 [AP] (+1.81%, aP=3.86), PORT50 dSR=+0.009 dDD=-0.1pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (
        prev.close < prev.open
        and last.close > last.open
        and last.open <= prev.close
        and last.close >= prev.open
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low))
        if b.high > b.low
        else 0.0
        for b in ws[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    bvc20 = _body_vol_corr(ws, 20)
    if bvc20 is None or bvc20 > 0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bvc20_le20_hv10_cc90_bull_eng_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Слабая связь тело/объём 20д (bvc₂₀ = {bvc20:+.2f} ≤ 0.20) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"бычье поглощение на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, лонг)",
        ),
    )


def detect_swing_bvc15_le15_dry80_cc90_bull_eng_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a dry bullish engulfing under weak 15d body-volume corr and CLV coil (TQBR).

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, disjoint from hv10 bvc20).

    Iter 105 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=28(o12), tr=+1.44%, oW=58.3%, oo=+0.79%, oP=2.00, all=+1.16%, aW=64.3%, aP=2.80,
      ex=+1.25%, H=(+1.55,+0.77), tCl=+1.65, shc=0.071, sh+=0.182, T=21,
      AP730 [AP] (n=23, +1.33%, aP=3.33, ex=+1.44%),
      EX_T2T [AP] (+0.71%), PLAT=31/81 PA / 28/81 AP, CD3/7=AP/AP, HZ3=AP,
      4/4 controls crushed (NO_FEAT -0.05%, FEAT_OPP -0.14%, NO_VOL +0.70%, NO_COMP +0.01%),
      OV_EX=4/28 (0.143), UQ_DIR=24 [AP] (+1.24%, aP=2.68, ex=+1.39%), PORT50 dSR=+0.015.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (
        prev.close < prev.open
        and last.close > last.open
        and last.open <= prev.close
        and last.close >= prev.open
    ):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol > 0.80:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low))
        if b.high > b.low
        else 0.0
        for b in ws[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    bvc15 = _body_vol_corr(ws, 15)
    if bvc15 is None or bvc15 > 0.15:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_bvc15_le15_dry80_cc90_bull_eng_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Слабая связь тело/объём 15д (bvc₁₅ = {bvc15:+.2f} ≤ 0.15) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"сухое бычье поглощение на объёме {last.volume / avg_vol:.2f}× ≤ 0.80× (TQBR, лонг)",
        ),
    )


def detect_swing_ocgap15_ge35_hv10_gc85_red_grn_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a high-volume red-to-green reversal under elevated 15d overnight gap share and gap coil (TQBR).

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, WL graduation from Iter 104).

    Iter 105 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=30(o12), tr=+1.23%, oW=83.3%, oo=+1.94%, oP=14.66, all=+1.51%, aW=73.3%, aP=3.40,
      ex=+1.08%, H=(+1.23,+1.80), tCl=+2.70, shc=0.100, sh+=0.135, T=16,
      AP730 [AP] (n=22, oW=77.8%, +1.74%, aW=81.8%, aP=4.39, ex=+1.15%),
      EX_T2T [AP] (+1.16%), PLAT=11/81 PA / 11/81 AP, CD3/7=AP/AP, HZ7/10=AP/AP,
      4/4 controls crushed (NO_FEAT -0.43%, FEAT_OPP -0.47%, NO_VOL -0.48%, NO_COMP -0.36%),
      OV_EX=3/30 (0.100), UQ_DIR=27 [AP] (+1.40%, aP=3.05, ex=+1.19%), PORT50 dSR=+0.015 dDD=+0.2pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (prev.close < prev.open and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    gaps = [
        (abs(ws[-20 + k].open - ws[-21 + k].close) / ws[-21 + k].close)
        if ws[-21 + k].close > 0.0
        else 0.0
        for k in range(20)
    ]
    g20 = sum(gaps) / 20.0
    if g20 <= 1e-12 or (sum(gaps[-5:]) / 5.0) / g20 > 0.85:
        return None
    ocgap = _oc_gap_ratio(ws, 15)
    if ocgap is None or ocgap < 0.35:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_ocgap15_ge35_hv10_gc85_red_grn_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Высокая доля ночных гэпов 15д (oc_gap₁₅ = {ocgap:.2f} ≥ 0.35) и сжатие гэпов (5/20 = {(sum(gaps[-5:]) / 5.0) / g20:.2f} ≤ 0.85)",
            f"зелёный разворот после красной на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, лонг)",
        ),
    )


def detect_swing_rsk15_le20_hv10_cc90_mstar_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a high-volume morning star under low 15d range skewness and CLV coil (TQBR).

    Pure stdlib TQBR LONG setup (weekday geometry, raw sim, 4/4 years positive, T=40).

    Iter 105 (TQBR _TQBR wd CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=63(o26), tr=+1.20%, oW=61.5%, oo=+1.03%, oP=1.75, all=+1.13%, aW=65.1%, aP=2.04,
      ex=+1.13%, H=(+1.15,+1.12), tCl=+1.89, shc=0.063, sh+=0.103, T=40 (4/4y>+0.35%),
      AP730 [AP] (n=52, T=39, +1.28%, aP=2.29, ex=+1.29%, tCl=+1.98),
      EX_T2T [AP] (+0.81%), PLAT=46/81 PA / 34/81 AP, CD3/7=AP/AP, HZ3/7=AP/AP,
      4/4 controls crushed (NO_FEAT -0.29%, FEAT_OPP -0.53%, NO_VOL +0.40%, NO_COMP +0.32%),
      OV_EX=19/63 (0.302), UQ_DIR=44 [AP] (+0.74%, ex=+0.90%), PORT50 dSR=+0.008 dDD=+0.1pp.
    """
    if not bars or bars[-1].ts.weekday() >= 5 or not instrument_id.upper().endswith("_TQBR"):
        return None
    ws = _weekday_bars(bars[-120:])
    if len(ws) < 25:
        return None
    b2, b1, last = ws[-3], ws[-2], ws[-1]
    r1 = b1.high - b1.low
    bf1 = abs(b1.close - b1.open) / r1 if r1 > 0.0 else 0.0
    if not (b2.close < b2.open and bf1 <= 0.30 and last.close > last.open and last.close > (b2.open + b2.close) / 2.0):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 1.00:
        return None
    clvs = [
        (((b.close - b.low) - (b.high - b.close)) / (b.high - b.low))
        if b.high > b.low
        else 0.0
        for b in ws[-20:]
    ]
    s20 = _pop_std(clvs)
    if s20 <= 1e-12 or _pop_std(clvs[-5:]) / s20 > 0.90:
        return None
    rsk15 = _range_skewness(ws, 15)
    if rsk15 is None or rsk15 > 0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rsk15_le20_hv10_cc90_mstar_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Низкая асимметрия диапазонов 15д (rsk₁₅ = {rsk15:+.2f} ≤ +0.20) и сжатие CLV (5/20 = {_pop_std(clvs[-5:]) / s20:.2f} ≤ 0.90)",
            f"утренняя звезда на объёме {last.volume / avg_vol:.2f}× ≥ 1.00× (TQBR, лонг)",
        ),
    )


def detect_swing_hlac15_ge20_hv09_bf90_mstar_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a morning star under persistent 15d log-range autocorrelation and body coil in crypto.

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``).

    Iter 105 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=28(o12), tr=+2.11%, oW=66.7%, oo=+2.22%, oP=2.32, all=+2.16%, aW=67.9%, aP=2.45,
      H=(+2.10,+2.21), tCl=+1.32, shc=0.286, sh+=0.415, T=5 (3/3y>+0.77%),
      AP730 [AP] (n=24, oW=70.0%, oo=+2.47%, oP=2.90, +1.49%, aP=2.00),
      EX_T2D [AP] (+1.24%), LOO=5/5 PA / 3/5 AP, PLAT=43/81 PA / 36/81 AP,
      CD3/7=AP/AP, HZ3/7/10=AP/AP/AP,
      4/4 controls crushed (NO_FEAT +0.01%, FEAT_OPP -1.86%, NO_VOL +1.48%, NO_COMP +0.83%),
      OV_EX=10/28 (0.357), UQ_DIR=18 [PA] (+2.24%, oP=2.09), PORT50 dDD=+0.9pp.
      CROSS_#3: OKXEQ(6):-6.11%, YFEQ(22):+0.99%, TQBR(193):-0.54%, SP2Y(28):-1.33%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    b2, b1, last = ws[-3], ws[-2], ws[-1]
    r1 = b1.high - b1.low
    bf1 = abs(b1.close - b1.open) / r1 if r1 > 0.0 else 0.0
    if not (b2.close < b2.open and bf1 <= 0.30 and last.close > last.open and last.close > (b2.open + b2.close) / 2.0):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    bfs = [
        (abs(b.close - b.open) / (b.high - b.low)) if b.high > b.low else 0.0
        for b in ws[-20:]
    ]
    b20 = sum(bfs) / 20.0
    if b20 <= 1e-12 or (sum(bfs[-5:]) / 5.0) / b20 > 0.90:
        return None
    hlac15 = _hl_range_lag1_autocorr(ws, 15)
    if hlac15 is None or hlac15 < 0.20:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_hlac15_ge20_hv09_bf90_mstar_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Персистентность диапазона 15д (hl_ac₁₅ = {hlac15:+.2f} ≥ +0.20) и сжатие тел (5/20 = {(sum(bfs[-5:]) / 5.0) / b20:.2f} ≤ 0.90)",
            f"утренняя звезда на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (крипто 24/7, лонг)",
        ),
    )


def detect_swing_rsk20_ge180_hv09_ib_grn_crypto_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Buy a green inside bar under high 20d range skewness in crypto (2-factor, no coil).

    Pure stdlib crypto-only ``_is_crypto_perp`` LONG setup (raw 24/7, ``OKXEQ:0``, WL graduation Iter 104).

    Iter 105 (OKX3 3Y raw CD5, fee=12 bps, carry=5.5 bps/d, hold=5):
    - [PA|AP] n=27(o11), tr=+2.85%, oW=63.6%, oo=+1.41%, oP=2.35, all=+2.27%, aW=63.0%, aP=2.35,
      H=(+2.65,+1.91), tCl=+1.59, shc=0.259, sh+=0.392, T=5 (3/3y>+1.26%),
      AP730 [AP] (n=17, +2.86%, oP=5.15, aP=4.42),
      EX_T2D [AP] (+1.18%), LOO=4/5 PA / 3/5 AP, PLAT=13/27 PA / 10/27 AP,
      CD3/7=AP/AP, HZ3/7=AP/AP,
      3/3 controls crushed (NO_FEAT -0.43%, FEAT_OPP -1.15%, NO_VOL +0.50%),
      OV_EX=11/27 (0.407), UQ_DIR=16 [PA] (+0.38%), PORT50 dSR=+0.018 dDD=+0.0pp.
      CROSS_#3: OKXEQ(13):-0.07%, YFEQ(4):+2.56%, TQBR(99):-0.10%, SP2Y(45):-0.82%.
    """
    if not bars or not _is_crypto_perp(ticker, instrument_id):
        return None
    ws = bars[-120:]
    if len(ws) < 25:
        return None
    prev, last = ws[-2], ws[-1]
    if not (last.high < prev.high and last.low > prev.low and last.close > last.open):
        return None
    prev_vols = [b.volume for b in ws[-21:-1] if b.volume > 0.0]
    if not prev_vols or last.volume <= 0.0:
        return None
    avg_vol = sum(prev_vols) / len(prev_vols)
    if avg_vol <= 0.0 or last.volume / avg_vol < 0.90:
        return None
    rsk20 = _range_skewness(ws, 20)
    if rsk20 is None or rsk20 < 1.80:
        return None
    atr14 = compute_daily_atr(ws[-21:], period=14)
    if atr14 is None or atr14 <= 0.0:
        return None
    return build_swing_candidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type="swing_rsk20_ge180_hv09_ib_grn_crypto_long",
        direction="long",
        last_bar=last,
        daily_atr=atr14,
        stop_atr_mult=1.25,
        tp1_atr_mult=1.2,
        tp2_atr_mult=2.6,
        holding_window_ru="3–10 дн.",
        reasons=(
            f"Правый хвост диапазонов 20д (rsk₂₀ = {rsk20:+.2f} ≥ +1.80)",
            f"зелёный внутренний бар (IB) на объёме {last.volume / avg_vol:.2f}× ≥ 0.90× (крипто 24/7, лонг)",
        ),
    )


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
        "swing_ml_exhaustion_lr_short",
        "swing_ml_confluence5_short",
        "swing_vsa_effort_no_res_short",
        "swing_connors_rsi3_ob_short",
        "swing_bb_kc_squeeze_short",
        "swing_supertrend_pb_short",
        "swing_hurst_pb_down_short",
        "swing_connors_rsi2_90_prevconf_short",
        "swing_obv_brk20_mid_short",
        "swing_adx_comp_diflip_short",
        "swing_adx_comp_diflip_mid_short",
        "swing_mass_bulge_efi_short",
        "swing_vpt_brk20_mid_short",
        "swing_efi13_zero_cross_short",
        "swing_er20_crypto_brk_short",
        "swing_ichi_cloud_brk_crypto_short",
        "swing_vortex14_brk15_long",
        "swing_cvi_exp_brk_crypto_long",
        "swing_ifish5_os_ols_crypto_long",
        "swing_bop_shift_short",
        "swing_ao_saucer_crypto_short",
        "swing_ao_twin_peaks_short",
        "swing_vwap10_pb_short",
        "swing_allig_mouth_short",
        "swing_kvo_sig_dn_ols_short",
        "swing_vwrsi10_gap_m8_short",
        "swing_tsi_rma30_zero_dn_short",
        "swing_starc20_up_brk_long",
        "swing_nvi_pvi_conf_short",
        "swing_starc_sqz_up_long",
        "swing_wcci14_zlr_short",
        "swing_itrend_pb_short",
        "swing_alma_x10_30_short",
        "swing_cks8_brk_short",
        "swing_svr5_20_lo70_dn_short",
        "swing_gann3_sma50_short",
        "swing_vcp_adr_crypto_brk_short",
        "swing_ui14_q3_crypto_short",
        "swing_skew20_neg_short",
        "swing_kurt30_hi2_short",
        "swing_vr2_10_exp_short",
        "swing_er28_pb3_short",
        "swing_vsa_hidsup_crypto_short",
        "swing_pk5_20_lo75_s50_short",
        "swing_darvas5_s50_short",
        "swing_shelf6_dry_s50_short",
        "swing_shelf6_dry_s75_crypto_long",
        "swing_vdu3_dry80_s50_short",
        "swing_clshelf6_dry100_s50_short",
        "swing_cpoc_va20_mig_crypto_long",
        "swing_kt20_m35_clsh5_short",
        "swing_fib50_fail_d90_short",
        "swing_cpoc_va20_dn_l8_kt35_short",
        "swing_wbot_neck_dry_long",
        "swing_hvcoil5_lh_s50_short",
        "swing_hv_bnc2_trig120_s50_short",
        "swing_hv_brk5_v18_s50_short",
        "swing_tfp_cl_hv120_short",
        "swing_dtri_cl_hv120_short",
        "swing_mmd_cl_hv120_short",
        "swing_obv_div_hv120_crypto_long",
        "swing_iqr10_mfi14_hv120_short",
        "swing_rect_bot_hv120_long",
        "swing_mad10_cmf20_m05_hv120_short",
        "swing_rect_top_tol06_short",
        "swing_mad10_dim_hv120_short",
        "swing_vwroc10_dn_hv120_short",
        "swing_crr15_comp_crypto_short",
        "swing_aroon20_dn_hv120_short",
        "swing_body_comp5_exp15_short",
        "swing_cmo20_xm20_hv120_short",
        "swing_hi40_vdu5_crypto_long",
        "swing_dem14_x45_hv120_short",
        "swing_vdu20_hi40_hv120_long",
        "swing_copp5_turn_dn_hv120_short",
        "swing_nr4_vdu85_s50_long",
        "swing_nr4_churn_s50_long",
        "swing_htf_p25_f10_long",
        "swing_ols20_snap_short",
        "swing_iw5_brk_s50_short",
        "swing_mmd_20_10_vdu_short",
        "swing_kflip40_10_vr08_long",
        "swing_rcr_hl_5_65_short",
        "swing_kpause20_7_short",
        "swing_cc_park15_r115_crypto_short",
        "swing_ac1_20_15_h20_s50_long",
        "swing_runs25_m08_h15_long",
        "swing_ben_prevl_s50_crypto_short",
        "swing_spring5_hv13_fade_crypto_short",
        "swing_sma20_kiss_hv10_crypto_short",
        "swing_sw10_6_hv12_s50_crypto_short",
        "swing_fib618_30_hv10_crypto_short",
        "swing_bear_wick20_hv10_short",
        "swing_spear40_coiled2_s50_long",
        "swing_oi_jnz_coiled2_s50_long",
        "swing_oi_rlz10_bwick10_short",
        "swing_oi_jlsz_m10_bwick10_short",
        "swing_oi_jlsz_m10_nr7dn_short",
        "swing_oi_jnz_m10_ib_red_s50_short",
        "swing_oi_jnz_m10_dc_pure_short",
        "swing_oi_jnz_m10_2red_grn_short",
        "swing_oi_jlsz_m10_2red_doji_short",
        "swing_oi_jlsz_m10_2red_ib_red_short",
        "swing_oi_djnz5_p10_doip_2grn_red_long",
        "swing_oi_fsb_jn7_inside_doji_short",
        "swing_oi_lliq_jn5_grn_brk_long",
        "swing_oi_dspread7_coiled2_doji_short",
        "swing_oi_djnz7_inside_red_hi_short",
        "swing_gap_dn_hv15_grn_short",
        "swing_oi_lspread20_vsa_no_dem_short",
        "swing_oi_dspread5_uwick10_red_long",
        "swing_oi_rlz10_nr7_grn_short",
        "swing_oi_lspread20_vsa_no_sup_short",
        "swing_ib_dn_atr_lo_short",
        "swing_oi_jnz_p10_gd04_recl_long",
        "swing_oi_rlz10_lo20_fail_grn_short",
        "swing_atrl80_bear_eng_hv10_short",
        "swing_oi_rlz10_tr15_doji_short",
        "swing_oi_dspread5_maru_grn_tr12_long",
        "swing_atrl80_red_hv15_short",
        "swing_atrl80_grn_red_hv12_short",
        "swing_oi_rlz10_gap_up04_hv10_short",
        "swing_prkl80_out_red_hv10_short",
        "swing_oi_rlz10_gap_up04_dry80_short",
        "swing_atrl80_tr13_crypto_short",
        "swing_ttm15_3grn_red_crypto_short",
        "swing_prkl80_ttm15_tr13_red_short",
        "swing_oi_djnz5_m10_gap_up04_dry80_short",
        "swing_ttm15_2grn_red_hv12_crypto_short",
        "swing_yzttm15_grn_red_hv10_short",
        "swing_oi_jnz_m10_dry70_red_short",
        "swing_oi_jnz_m10_gu04_doji_short",
        "swing_gk80_2grn_red_dry80_crypto_short",
        "swing_vovgk70_ttm15_brk_lo5_red_short",
        "swing_vovrs70_tr15_red_crypto_short",
        "swing_rs80_ib_grn_np04_crypto_long",
        "swing_oi_doi6_m05_vovpk75_ib_red_short",
        "swing_uwz90_r3_subavg_crypto_short",
        "swing_oi_doi6_m05_vovpk75_hammer_short",
        "swing_oi_doi7_m06_vovgk75_dark_cloud_short",
        "swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long",
        "swing_bf_comp80_hv10_bear_eng_short",
        "swing_bf_comp80_hv15_hang_man_short",
        "swing_oi_doi7_p05_bf80_shoot_short",
        "swing_clvc80_hv15_hi5_fail_short",
        "swing_clv2_w60_z125_r3p_red_crypto_short",
        "swing_oi_doi5_w60_p075_bf80_nr7_red_short",
        "swing_cb20_85_80_hv10_r2p_red_crypto_short",
        "swing_clvc15_75_dry80_nr7_red_crypto_short",
        "swing_oi_doi5_w45_p075_clvc80_maru_grn_long",
        "swing_ch160_bfc20_85_mstar_long",
        "swing_cb15_75_90_hv10_red_grn_crypto_long",
        "swing_oi_doi7_m100_cb20_85_85_doji_r3p_short",
        "swing_cr20_90_70_piercing_long",
        "swing_ch175_rngc20_85_hang_man_short",
        "swing_br20_90_90_dry80_bear_eng_crypto_short",
        "swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long",
        "swing_oi_lspread60_p150_br20_85_85_doji_r3p_short",
        "swing_gapc20_80_bf90_hv10_hang_man_short",
        "swing_kul20_m02_hv10_ib_red_crypto_short",
        "swing_oi_jn60_p100_svip20_bull_eng_long",
        "swing_svi10_p35_dry85_piercing_long",
        "swing_kul20_m04_bf90_dry90_grn_red_crypto_short",
        "swing_acp05_20_dry90_maru_red_crypto_short",
        "swing_oi_jn60_p075_ud10_ge125_shoot_short",
        "swing_svi20_p45_dry95_cc90_bear_eng_short",
        "swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long",
        "swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short",
        "swing_acp10_20_rc90_dry90_hang_man_crypto_short",
        "swing_oi_ls60_m150_ud20_ge135_maru_grn_long",
        "swing_clvs10_m20_hv10_cc90_brk5_grn_long",
        "swing_svi25_p30_dry80_gc85_dc_short",
        "swing_acp20_30_doji_r3n_crypto_long",
        "swing_acp15_30_dry95_bf90_red_grn_crypto_long",
        "swing_oi_ls60_p100_ud20_ge135_out_grn_long",
        "swing_clvs10_m20_dry80_rc90_dc_short",
        "swing_kt15_m50_dry80_cc90_out_grn_long",
        "swing_clvs10_m20_rc90_doji25_r3n_crypto_long",
        "swing_oi_jn60_p100_ud20_le80_hi5_fail_short",
        "swing_svi25_p40_hv09_gc80_hi5_fail_short",
        "swing_pf15_ge65_dry80_rc90_hi10_fail_short",
        "swing_sr20_p75_hv10_doji25_r3n_crypto_long",
        "swing_rz20_m10_hang_man_crypto_short",
        "swing_oi_ls60_m150_svi15_m30_maru_red_short",
        "swing_oi_ls60_m125_vwclv10_p15_maru_red_short",
        "swing_vwclv25_p15_hv09_cc90_shoot_short",
        "swing_svim25_p50_hv10_rc90_2red_grn_long",
        "swing_er20_ge45_dry80_cc90_out_grn_long",
        "swing_svim20_p20_dry85_brk5_grn_crypto_long",
        "swing_svim20_p35_dry95_rc90_ib_red_crypto_short",
        "swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short",
        "swing_amiz30_ge15_gc80_dc_short",
        "swing_pf20_le30_dry80_rc90_shoot_short",
        "swing_alt15_ge65_hv09_cc90_ib_red_short",
        "swing_sr20_p75_out_grn_crypto_long",
        "swing_rz25_p12_dry95_doji25_r3n_crypto_long",
        "swing_ami_ge125_dry95_bull_eng_crypto_long",
        "swing_svi30_p25_hv09_rc90_hang_man_short",
        "swing_amir20_ge120_cc90_piercing_long",
        "swing_amir20_ge135_hv09_rc90_doji25_r3p_short",
        "swing_wka15_ge08_dry95_rc90_red_grn_crypto_long",
        "swing_rz30_p08_dry95_evstar_crypto_short",
        "swing_srngi15_m20_dry95_hammer_crypto_long",
        "swing_rvc15_m45_dry85_rc90_2grn_red_short",
        "swing_rvc15_m45_hv09_rc90_2red_grn_long",
        "swing_svi30_p35_bf90_ib_grn_long",
        "swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short",
        "swing_srngi15_p15_hv10_maru_red_crypto_short",
        "swing_wka15_p06_hv09_doji25_r3n_crypto_long",
        "swing_rvc20_p55_dry80_gc85_ib_grn_long",
        "swing_sbim25_p40_cc90_nr7_grn_long",
        "swing_svim20_m35_dry85_dc_short",
        "swing_udvr15_le80_bf90_ib_red_crypto_short",
        "swing_vwclv15_m10_dry95_bull_eng_crypto_long",
        "swing_preff15_ge35_bf90_grn_red_short",
        "swing_cvc25_p25_hv10_cc90_dc_short",
        "swing_er25_ge40_hv09_bf90_nr7_red_short",
        "swing_ulasym20_p45_dry95_hang_man_crypto_short",
        "swing_svim15_p20_hv09_doji_r2n_crypto_long",
        "swing_rskew15_p40_hv09_rc90_ib_red_short",
        "swing_cvc25_p25_dry85_piercing_long",
        "swing_rskew20_m40_dry80_bf90_bull_eng_long",
        "swing_preff12_le12_hv10_gc80_nr7_red_short",
        "swing_preff12_le20_dry85_cc90_shoot_crypto_short",
        "swing_er20_le25_hv10_bf90_hang_man_crypto_short",
        "swing_ulv20_p22_dry80_rc90_hi5_fail_short",
        "swing_vslp20_p40_dry85_gc80_maru_grn_long",
        "swing_vslp20_p25_dry85_rc90_bull_eng_long",
        "swing_rskew15_m40_dry85_cc90_hi5_fail_short",
        "swing_vslp15_m25_hv09_rc90_red_grn_crypto_long",
        "swing_ulv15_p12_dry95_bear_eng_crypto_short",
        "swing_vcv15_ge105_dry80_evstar_short",
        "swing_clvac20_ge15_hv09_rc90_shoot_short",
        "swing_clvac15_ge30_dry85_bf90_nr7_grn_long",
        "swing_rskew15_m40_hv10_gc80_shoot_short",
        "swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long",
        "swing_vslp25_m40_dry95_doji_r2n_crypto_long",
        "swing_clvac25_ge30_rc90_ib_grn_long",
        "swing_retac20_le25_dry80_gc85_shoot_short",
        "swing_vwsk20_p40_dry80_bf90_out_grn_long",
        "swing_retac20_ge25_rc90_out_grn_long",
        "swing_retac20_le25_nr7_red_crypto_short",
        "swing_retac15_ge10_dry95_mstar_crypto_long",
        "swing_srun20_p110_rc90_nr7_red_short",
        "swing_retac15_le25_dry80_gc80_piercing_long",
        "swing_gkp20_ge120_dry80_hi5_fail_short",
        "swing_vac25_ge15_dry105_rc90_piercing_crypto_long",
        "swing_gkpr20_ge115_hv10_doji_r2p_crypto_short",
        "swing_gkp15_le94_hv10_cc90_ib_grn_long",
        "swing_vac15_le30_gc80_ib_grn_long",
        "swing_srun25_m110_hv09_gc80_brk5_grn_long",
        "swing_imp20_m30_dry85_gc80_hammer_long",
        "swing_imp15_p10_hv10_ib_grn_crypto_long",
        "swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long",
        "swing_vwz20_p130_dry95_mstar_crypto_long",
        "swing_imp25_p15_hv09_nr7_red_short",
        "swing_vr3_20_ge135_hv09_shoot_short",
        "swing_vr3_15_ge135_dry80_cc90_shoot_short",
        "swing_gkpr15_le92_dry80_bf90_grn_red_short",
        "swing_vr3_15_le65_hv10_rc90_hammer_long",
        "swing_rvc15_le05_dry95_bf90_hang_man_crypto_short",
        "swing_vrc20_le72_dry95_rc90_red_grn_crypto_long",
        "swing_bvc20_le20_hv10_cc90_bull_eng_long",
        "swing_bvc15_le15_dry80_cc90_bull_eng_long",
        "swing_ocgap15_ge35_hv10_gc85_red_grn_long",
        "swing_rsk15_le20_hv10_cc90_mstar_long",
        "swing_hlac15_ge20_hv09_bf90_mstar_crypto_long",
        "swing_rsk20_ge180_hv09_ib_grn_crypto_long",
        "swing_brc15_ge48_hv09_gc85_hang_man_short",
        "swing_gds15_ge68_dry85_bf90_dc_short",
        "swing_brc15_ge45_hv10_shoot_crypto_short",
        "swing_brc20_le00_hv10_rc90_doji25_r3p_short",
        "swing_brc20_lem10_hv09_cc90_2red_grn_long",
        "swing_riqr20_ge90_dry80_gc80_nr7_red_short",
        "swing_pccz15_lem140_dry85_cc90_nr7_grn_long",
        "swing_rac2_20_lem25_dry85_cc90_nr7_grn_long",
        "swing_sbvs15_lem60_dry85_bf90_bear_harami_short",
        "swing_vr3q20_le20_hv10_doji30_r5p_crypto_short",
        "swing_brc25_ge30_hv09_rc90_hammer_crypto_long",
        "swing_rac2_20_ge30_hv09_hammer_crypto_long",
        "swing_bva15_ge20_dry80_rc90_maru_grn_long",
        "swing_drs20_le42_hv10_cc90_out_grn_long",
        "swing_rac2_25_ge25_hv10_rc90_maru_grn_long",
        "swing_riqrr25_ge165_dry85_gc80_doji25_r3p_short",
        "swing_clva2_25_lem20_dry85_rc90_hi10_fail_short",
        "swing_hlmm25_le76_dry80_grn_red_short",
        "swing_riqr20_ge95_dry85_rc90_hang_man_short",
        "swing_bva18_lem25_dry95_maru_red_crypto_short",
        "swing_vr3q25_le25_hv10_cc90_doji30_r5n_crypto_long",
        "swing_clva2_12_ge30_hv09_doji30_r5n_crypto_long",
        "swing_oi_ls60_m075_drs25_ge60_maru_grn_long",
        "swing_oi_ls60_m100_clvs12_ge50_maru_grn_long",
        "swing_clvmm20_lem22_dry85_cc90_ib_grn_long",
        "swing_rkurt25_lem80_dry85_rc90_lo5_fail_grn_long",
        "swing_bva15_ge20_cc90_nr7_grn_long",
        "swing_bva15_ge32_bf90_out_grn_long",
        "swing_clvmm25_ge22_dry80_rc90_hang_man_short",
        "swing_clvmm15_ge22_dry80_rc90_ib_red_short",
        "swing_rkurt25_lem80_dry85_rc90_hang_man_short",
        "swing_drs25_le34_hv09_rc90_doji30_r5p_short",
        "swing_bva20_lem32_dry80_cc90_twzr_top_short",
        "swing_rcv20_ge55_evstar_crypto_short",
        "swing_hlmm18_ge102_dry95_doji30_r5n_crypto_long",
        "swing_oi_jn60_m075_hlmm25_le76_grn_red_short",
        "swing_oi_rl60_p125_rkurt12_lem70_maru_grn_long",
        "swing_oi_rl60_m100_drs25_ge58_shoot_short",
        "swing_clvmm25_lem22_rc90_out_grn_long",
        "swing_arac2_15_ge22_hv10_rc90_twzr_bot_long",
        "swing_urask20_ge25_dry85_gc80_brk5_grn_long",
        "swing_gvc25_lem20_cc90_mstar_long",
        "swing_bsent20_le78_rc90_maru_grn_long",
        "swing_urask15_lem25_hv10_dc_short",
        "swing_wis15_ge38_dc_short",
        "swing_wis25_le22_dry85_gc80_hang_man_short",
        "swing_wis15_ge38_dry80_bf90_bear_eng_short",
        "swing_cvc12_lem25_dry105_cc90_ib_red_crypto_short",
        "swing_hiqrs12_ge140_hv09_bear_harami_crypto_short",
        "swing_lws20_ge90_rc90_doji30_r5n_crypto_long",
        "swing_rcv15_le38_rc90_nr7_red_crypto_short",
        "swing_oi_rl60_p075_arac2_25_ge20_doji30_r5p_short",
        "swing_oi_jn60_p125_pgkd25_le05_maru_red_short",
        "swing_oi_lsp60_m100_rkurt15_lem55_nr7_red_short",
        "swing_pb2_hv10_s50_crypto_short",
        "swing_tax_bwick20_short",
        "swing_bwick20_grn_short",
        "swing_grn_lo20_cp60_nolw_hv08_short",
        "swing_g2_uwick40_vr08_s50_crypto_short",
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
    detect_swing_ml_exhaustion_lr_short,
    detect_swing_ml_confluence5_short,
    detect_swing_vsa_effort_no_res_short,
    detect_swing_connors_rsi3_ob_short,
    detect_swing_bb_kc_squeeze_short,
    detect_swing_supertrend_pb_short,
    detect_swing_hurst_pb_down_short,
    detect_swing_connors_rsi2_90_prevconf_short,
    detect_swing_obv_brk20_mid_short,
    detect_swing_adx_comp_diflip_short,
    detect_swing_adx_comp_diflip_mid_short,
    detect_swing_mass_bulge_efi_short,
    detect_swing_vpt_brk20_mid_short,
    detect_swing_efi13_zero_cross_short,
    detect_swing_er20_crypto_brk_short,
    detect_swing_ichi_cloud_brk_crypto_short,
    detect_swing_vortex14_brk15_long,
    detect_swing_cvi_exp_brk_crypto_long,
    detect_swing_ifish5_os_ols_crypto_long,
    detect_swing_bop_shift_short,
    detect_swing_ao_saucer_crypto_short,
    detect_swing_ao_twin_peaks_short,
    detect_swing_vwap10_pb_short,
    detect_swing_allig_mouth_short,
    detect_swing_kvo_sig_dn_ols_short,
    detect_swing_vwrsi10_gap_m8_short,
    detect_swing_tsi_rma30_zero_dn_short,
    detect_swing_starc20_up_brk_long,
    detect_swing_nvi_pvi_conf_short,
    detect_swing_starc_sqz_up_long,
    detect_swing_wcci14_zlr_short,
    detect_swing_itrend_pb_short,
    detect_swing_alma_x10_30_short,
    detect_swing_cks8_brk_short,
    detect_swing_svr5_20_lo70_dn_short,
    detect_swing_gann3_sma50_short,
    detect_swing_vcp_adr_crypto_brk_short,
    detect_swing_ui14_q3_crypto_short,
    detect_swing_skew20_neg_short,
    detect_swing_kurt30_hi2_short,
    detect_swing_vr2_10_exp_short,
    detect_swing_er28_pb3_short,
    detect_swing_vsa_hidsup_crypto_short,
    detect_swing_pk5_20_lo75_s50_short,
    detect_swing_darvas5_s50_short,
    detect_swing_shelf6_dry_s50_short,
    detect_swing_shelf6_dry_s75_crypto_long,
    detect_swing_vdu3_dry80_s50_short,
    detect_swing_clshelf6_dry100_s50_short,
    detect_swing_cpoc_va20_mig_crypto_long,
    detect_swing_kt20_m35_clsh5_short,
    detect_swing_fib50_fail_d90_short,
    detect_swing_cpoc_va20_dn_l8_kt35_short,
    detect_swing_wbot_neck_dry_long,
    detect_swing_hvcoil5_lh_s50_short,
    detect_swing_hv_bnc2_trig120_s50_short,
    detect_swing_hv_brk5_v18_s50_short,
    detect_swing_tfp_cl_hv120_short,
    detect_swing_dtri_cl_hv120_short,
    detect_swing_mmd_cl_hv120_short,
    detect_swing_obv_div_hv120_crypto_long,
    detect_swing_iqr10_mfi14_hv120_short,
    detect_swing_rect_bot_hv120_long,
    detect_swing_mad10_cmf20_m05_hv120_short,
    detect_swing_rect_top_tol06_short,
    detect_swing_mad10_dim_hv120_short,
    detect_swing_vwroc10_dn_hv120_short,
    detect_swing_crr15_comp_crypto_short,
    detect_swing_aroon20_dn_hv120_short,
    detect_swing_body_comp5_exp15_short,
    detect_swing_cmo20_xm20_hv120_short,
    detect_swing_hi40_vdu5_crypto_long,
    detect_swing_dem14_x45_hv120_short,
    detect_swing_vdu20_hi40_hv120_long,
    detect_swing_copp5_turn_dn_hv120_short,
    detect_swing_nr4_vdu85_s50_long,
    detect_swing_nr4_churn_s50_long,
    detect_swing_htf_p25_f10_long,
    detect_swing_ols20_snap_short,
    detect_swing_iw5_brk_s50_short,
    detect_swing_mmd_20_10_vdu_short,
    detect_swing_kflip40_10_vr08_long,
    detect_swing_rcr_hl_5_65_short,
    detect_swing_kpause20_7_short,
    detect_swing_cc_park15_r115_crypto_short,
    detect_swing_ac1_20_15_h20_s50_long,
    detect_swing_runs25_m08_h15_long,
    detect_swing_ben_prevl_s50_crypto_short,
    detect_swing_spring5_hv13_fade_crypto_short,
    detect_swing_sma20_kiss_hv10_crypto_short,
    detect_swing_sw10_6_hv12_s50_crypto_short,
    detect_swing_fib618_30_hv10_crypto_short,
    detect_swing_bear_wick20_hv10_short,
    detect_swing_spear40_coiled2_s50_long,
    detect_swing_pb2_hv10_s50_crypto_short,
    detect_swing_tax_bwick20_short,
    detect_swing_bwick20_grn_short,
    detect_swing_grn_lo20_cp60_nolw_hv08_short,
    detect_swing_gap_dn_hv15_grn_short,
    detect_swing_ib_dn_atr_lo_short,
    detect_swing_atrl80_bear_eng_hv10_short,
    detect_swing_atrl80_red_hv15_short,
    detect_swing_atrl80_grn_red_hv12_short,
    detect_swing_prkl80_out_red_hv10_short,
    detect_swing_atrl80_tr13_crypto_short,
    detect_swing_ttm15_3grn_red_crypto_short,
    detect_swing_prkl80_ttm15_tr13_red_short,
    detect_swing_ttm15_2grn_red_hv12_crypto_short,
    detect_swing_yzttm15_grn_red_hv10_short,
    detect_swing_gk80_2grn_red_dry80_crypto_short,
    detect_swing_vovgk70_ttm15_brk_lo5_red_short,
    detect_swing_vovrs70_tr15_red_crypto_short,
    detect_swing_rs80_ib_grn_np04_crypto_long,
    detect_swing_uwz90_r3_subavg_crypto_short,
    detect_swing_c2la2_w90_z075_r2n_vr150_grn_crypto_long,
    detect_swing_bf_comp80_hv10_bear_eng_short,
    detect_swing_bf_comp80_hv15_hang_man_short,
    detect_swing_clvc80_hv15_hi5_fail_short,
    detect_swing_clv2_w60_z125_r3p_red_crypto_short,
    detect_swing_cb20_85_80_hv10_r2p_red_crypto_short,
    detect_swing_clvc15_75_dry80_nr7_red_crypto_short,
    detect_swing_ch160_bfc20_85_mstar_long,
    detect_swing_cb15_75_90_hv10_red_grn_crypto_long,
    detect_swing_cr20_90_70_piercing_long,
    detect_swing_ch175_rngc20_85_hang_man_short,
    detect_swing_br20_90_90_dry80_bear_eng_crypto_short,
    detect_swing_cb20_85_90_vr180_lo3_fail_grn_crypto_long,
    detect_swing_gapc20_80_bf90_hv10_hang_man_short,
    detect_swing_kul20_m02_hv10_ib_red_crypto_short,
    detect_swing_svi10_p35_dry85_piercing_long,
    detect_swing_kul20_m04_bf90_dry90_grn_red_crypto_short,
    detect_swing_acp05_20_dry90_maru_red_crypto_short,
    detect_swing_svi20_p45_dry95_cc90_bear_eng_short,
    detect_swing_csk25_p30_dry85_bf90_doji_r3n_crypto_long,
    detect_swing_kul0_20_cc90_dry80_doji25_r3p_crypto_short,
    detect_swing_acp10_20_rc90_dry90_hang_man_crypto_short,
    detect_swing_clvs10_m20_hv10_cc90_brk5_grn_long,
    detect_swing_svi25_p30_dry80_gc85_dc_short,
    detect_swing_acp20_30_doji_r3n_crypto_long,
    detect_swing_acp15_30_dry95_bf90_red_grn_crypto_long,
    detect_swing_clvs10_m20_dry80_rc90_dc_short,
    detect_swing_kt15_m50_dry80_cc90_out_grn_long,
    detect_swing_clvs10_m20_rc90_doji25_r3n_crypto_long,
    detect_swing_svi25_p40_hv09_gc80_hi5_fail_short,
    detect_swing_pf15_ge65_dry80_rc90_hi10_fail_short,
    detect_swing_sr20_p75_hv10_doji25_r3n_crypto_long,
    detect_swing_rz20_m10_hang_man_crypto_short,
    detect_swing_amiz30_ge15_gc80_dc_short,
    detect_swing_pf20_le30_dry80_rc90_shoot_short,
    detect_swing_alt15_ge65_hv09_cc90_ib_red_short,
    detect_swing_sr20_p75_out_grn_crypto_long,
    detect_swing_rz25_p12_dry95_doji25_r3n_crypto_long,
    detect_swing_ami_ge125_dry95_bull_eng_crypto_long,
    detect_swing_svi30_p25_hv09_rc90_hang_man_short,
    detect_swing_amir20_ge120_cc90_piercing_long,
    detect_swing_amir20_ge135_hv09_rc90_doji25_r3p_short,
    detect_swing_wka15_ge08_dry95_rc90_red_grn_crypto_long,
    detect_swing_rz30_p08_dry95_evstar_crypto_short,
    detect_swing_srngi15_m20_dry95_hammer_crypto_long,
    detect_swing_rvc15_m45_dry85_rc90_2grn_red_short,
    detect_swing_rvc15_m45_hv09_rc90_2red_grn_long,
    detect_swing_svi30_p35_bf90_ib_grn_long,
    detect_swing_wka25_m08_dry95_bf90_doji25_r3p_crypto_short,
    detect_swing_srngi15_p15_hv10_maru_red_crypto_short,
    detect_swing_wka15_p06_hv09_doji25_r3n_crypto_long,
    detect_swing_rvc20_p55_dry80_gc85_ib_grn_long,
    detect_swing_sbim25_p40_cc90_nr7_grn_long,
    detect_swing_svim20_m35_dry85_dc_short,
    detect_swing_udvr15_le80_bf90_ib_red_crypto_short,
    detect_swing_vwclv15_m10_dry95_bull_eng_crypto_long,
    detect_swing_vwclv25_p15_hv09_cc90_shoot_short,
    detect_swing_svim25_p50_hv10_rc90_2red_grn_long,
    detect_swing_er20_ge45_dry80_cc90_out_grn_long,
    detect_swing_svim20_p20_dry85_brk5_grn_crypto_long,
    detect_swing_svim20_p35_dry95_rc90_ib_red_crypto_short,
    detect_swing_preff15_ge35_bf90_grn_red_short,
    detect_swing_cvc25_p25_hv10_cc90_dc_short,
    detect_swing_er25_ge40_hv09_bf90_nr7_red_short,
    detect_swing_ulasym20_p45_dry95_hang_man_crypto_short,
    detect_swing_svim15_p20_hv09_doji_r2n_crypto_long,
    detect_swing_rskew15_p40_hv09_rc90_ib_red_short,
    detect_swing_cvc25_p25_dry85_piercing_long,
    detect_swing_rskew20_m40_dry80_bf90_bull_eng_long,
    detect_swing_preff12_le12_hv10_gc80_nr7_red_short,
    detect_swing_preff12_le20_dry85_cc90_shoot_crypto_short,
    detect_swing_er20_le25_hv10_bf90_hang_man_crypto_short,
    detect_swing_ulv20_p22_dry80_rc90_hi5_fail_short,
    detect_swing_vslp20_p40_dry85_gc80_maru_grn_long,
    detect_swing_vslp20_p25_dry85_rc90_bull_eng_long,
    detect_swing_rskew15_m40_dry85_cc90_hi5_fail_short,
    detect_swing_vslp15_m25_hv09_rc90_red_grn_crypto_long,
    detect_swing_ulv15_p12_dry95_bear_eng_crypto_short,
    detect_swing_vcv15_ge105_dry80_evstar_short,
    detect_swing_clvac20_ge15_hv09_rc90_shoot_short,
    detect_swing_clvac15_ge30_dry85_bf90_nr7_grn_long,
    detect_swing_rskew15_m40_hv10_gc80_shoot_short,
    detect_swing_upvol15_ge55_dry95_cc90_doji_r2n_crypto_long,
    detect_swing_vslp25_m40_dry95_doji_r2n_crypto_long,
    detect_swing_clvac25_ge30_rc90_ib_grn_long,
    detect_swing_retac20_le25_dry80_gc85_shoot_short,
    detect_swing_vwsk20_p40_dry80_bf90_out_grn_long,
    detect_swing_retac20_ge25_rc90_out_grn_long,
    detect_swing_retac20_le25_nr7_red_crypto_short,
    detect_swing_retac15_ge10_dry95_mstar_crypto_long,
    detect_swing_srun20_p110_rc90_nr7_red_short,
    detect_swing_retac15_le25_dry80_gc80_piercing_long,
    detect_swing_gkp20_ge120_dry80_hi5_fail_short,
    detect_swing_vac25_ge15_dry105_rc90_piercing_crypto_long,
    detect_swing_gkpr20_ge115_hv10_doji_r2p_crypto_short,
    detect_swing_gkp15_le94_hv10_cc90_ib_grn_long,
    detect_swing_vac15_le30_gc80_ib_grn_long,
    detect_swing_srun25_m110_hv09_gc80_brk5_grn_long,
    detect_swing_imp20_m30_dry85_gc80_hammer_long,
    detect_swing_imp15_p10_hv10_ib_grn_crypto_long,
    detect_swing_vmm20_le105_hv10_cc90_maru_grn_crypto_long,
    detect_swing_vwz20_p130_dry95_mstar_crypto_long,
    detect_swing_imp25_p15_hv09_nr7_red_short,
    detect_swing_vr3_20_ge135_hv09_shoot_short,
    detect_swing_vr3_15_ge135_dry80_cc90_shoot_short,
    detect_swing_gkpr15_le92_dry80_bf90_grn_red_short,
    detect_swing_vr3_15_le65_hv10_rc90_hammer_long,
    detect_swing_rvc15_le05_dry95_bf90_hang_man_crypto_short,
    detect_swing_vrc20_le72_dry95_rc90_red_grn_crypto_long,
    detect_swing_bvc20_le20_hv10_cc90_bull_eng_long,
    detect_swing_bvc15_le15_dry80_cc90_bull_eng_long,
    detect_swing_ocgap15_ge35_hv10_gc85_red_grn_long,
    detect_swing_rsk15_le20_hv10_cc90_mstar_long,
    detect_swing_hlac15_ge20_hv09_bf90_mstar_crypto_long,
    detect_swing_rsk20_ge180_hv09_ib_grn_crypto_long,
    detect_swing_brc15_ge48_hv09_gc85_hang_man_short,
    detect_swing_gds15_ge68_dry85_bf90_dc_short,
    detect_swing_brc15_ge45_hv10_shoot_crypto_short,
    detect_swing_brc20_le00_hv10_rc90_doji25_r3p_short,
    detect_swing_brc20_lem10_hv09_cc90_2red_grn_long,
    detect_swing_riqr20_ge90_dry80_gc80_nr7_red_short,
    detect_swing_pccz15_lem140_dry85_cc90_nr7_grn_long,
    detect_swing_rac2_20_lem25_dry85_cc90_nr7_grn_long,
    detect_swing_sbvs15_lem60_dry85_bf90_bear_harami_short,
    detect_swing_vr3q20_le20_hv10_doji30_r5p_crypto_short,
    detect_swing_brc25_ge30_hv09_rc90_hammer_crypto_long,
    detect_swing_rac2_20_ge30_hv09_hammer_crypto_long,
    detect_swing_bva15_ge20_dry80_rc90_maru_grn_long,
    detect_swing_drs20_le42_hv10_cc90_out_grn_long,
    detect_swing_rac2_25_ge25_hv10_rc90_maru_grn_long,
    detect_swing_riqrr25_ge165_dry85_gc80_doji25_r3p_short,
    detect_swing_clva2_25_lem20_dry85_rc90_hi10_fail_short,
    detect_swing_hlmm25_le76_dry80_grn_red_short,
    detect_swing_riqr20_ge95_dry85_rc90_hang_man_short,
    detect_swing_bva18_lem25_dry95_maru_red_crypto_short,
    detect_swing_vr3q25_le25_hv10_cc90_doji30_r5n_crypto_long,
    detect_swing_clva2_12_ge30_hv09_doji30_r5n_crypto_long,
    detect_swing_clvmm20_lem22_dry85_cc90_ib_grn_long,
    detect_swing_rkurt25_lem80_dry85_rc90_lo5_fail_grn_long,
    detect_swing_bva15_ge20_cc90_nr7_grn_long,
    detect_swing_bva15_ge32_bf90_out_grn_long,
    detect_swing_clvmm25_ge22_dry80_rc90_hang_man_short,
    detect_swing_clvmm15_ge22_dry80_rc90_ib_red_short,
    detect_swing_rkurt25_lem80_dry85_rc90_hang_man_short,
    detect_swing_drs25_le34_hv09_rc90_doji30_r5p_short,
    detect_swing_bva20_lem32_dry80_cc90_twzr_top_short,
    detect_swing_rcv20_ge55_evstar_crypto_short,
    detect_swing_hlmm18_ge102_dry95_doji30_r5n_crypto_long,
    detect_swing_clvmm25_lem22_rc90_out_grn_long,
    detect_swing_arac2_15_ge22_hv10_rc90_twzr_bot_long,
    detect_swing_urask20_ge25_dry85_gc80_brk5_grn_long,
    detect_swing_gvc25_lem20_cc90_mstar_long,
    detect_swing_bsent20_le78_rc90_maru_grn_long,
    detect_swing_urask15_lem25_hv10_dc_short,
    detect_swing_wis15_ge38_dc_short,
    detect_swing_wis25_le22_dry85_gc80_hang_man_short,
    detect_swing_wis15_ge38_dry80_bf90_bear_eng_short,
    detect_swing_cvc12_lem25_dry105_cc90_ib_red_crypto_short,
    detect_swing_hiqrs12_ge140_hv09_bear_harami_crypto_short,
    detect_swing_lws20_ge90_rc90_doji30_r5n_crypto_long,
    detect_swing_rcv15_le38_rc90_nr7_red_crypto_short,
    detect_swing_g2_uwick40_vr08_s50_crypto_short,
)

SWING_LAB_BENCHMARK_DETECTORS: tuple[SwingLabBenchmarkDetectorFn, ...] = (
    detect_swing_rs_pb_cont_short,
)

SWING_LAB_POSITIONING_DETECTORS: tuple[SwingLabPositioningDetectorFn, ...] = (
    detect_swing_oi_crowd_z_rev_short,
    detect_swing_oi_djur_surge_short,
    detect_swing_oi_retail_trap_short,
    detect_swing_oi_jnz_coiled2_s50_long,
    detect_swing_oi_rlz10_bwick10_short,
    detect_swing_oi_jlsz_m10_bwick10_short,
    detect_swing_oi_jlsz_m10_nr7dn_short,
    detect_swing_oi_jnz_m10_ib_red_s50_short,
    detect_swing_oi_jnz_m10_dc_pure_short,
    detect_swing_oi_jnz_m10_2red_grn_short,
    detect_swing_oi_jlsz_m10_2red_doji_short,
    detect_swing_oi_jlsz_m10_2red_ib_red_short,
    detect_swing_oi_djnz5_p10_doip_2grn_red_long,
    detect_swing_oi_fsb_jn7_inside_doji_short,
    detect_swing_oi_lliq_jn5_grn_brk_long,
    detect_swing_oi_dspread7_coiled2_doji_short,
    detect_swing_oi_djnz7_inside_red_hi_short,
    detect_swing_oi_lspread20_vsa_no_dem_short,
    detect_swing_oi_dspread5_uwick10_red_long,
    detect_swing_oi_rlz10_nr7_grn_short,
    detect_swing_oi_lspread20_vsa_no_sup_short,
    detect_swing_oi_jnz_p10_gd04_recl_long,
    detect_swing_oi_rlz10_lo20_fail_grn_short,
    detect_swing_oi_rlz10_tr15_doji_short,
    detect_swing_oi_dspread5_maru_grn_tr12_long,
    detect_swing_oi_rlz10_gap_up04_hv10_short,
    detect_swing_oi_rlz10_gap_up04_dry80_short,
    detect_swing_oi_djnz5_m10_gap_up04_dry80_short,
    detect_swing_oi_jnz_m10_dry70_red_short,
    detect_swing_oi_jnz_m10_gu04_doji_short,
    detect_swing_oi_doi6_m05_vovpk75_ib_red_short,
    detect_swing_oi_doi6_m05_vovpk75_hammer_short,
    detect_swing_oi_doi7_m06_vovgk75_dark_cloud_short,
    detect_swing_oi_doi7_p05_bf80_shoot_short,
    detect_swing_oi_doi5_w60_p075_bf80_nr7_red_short,
    detect_swing_oi_doi5_w45_p075_clvc80_maru_grn_long,
    detect_swing_oi_doi7_m100_cb20_85_85_doji_r3p_short,
    detect_swing_oi_lspread60_p150_br20_85_85_doji_r3p_short,
    detect_swing_oi_jn60_p100_svip20_bull_eng_long,
    detect_swing_oi_jn60_p075_ud10_ge125_shoot_short,
    detect_swing_oi_ls60_m150_ud20_ge135_maru_grn_long,
    detect_swing_oi_ls60_p100_ud20_ge135_out_grn_long,
    detect_swing_oi_jn60_p100_ud20_le80_hi5_fail_short,
    detect_swing_oi_ls60_m150_svi15_m30_maru_red_short,
    detect_swing_oi_ls60_m125_vwclv10_p15_maru_red_short,
    detect_swing_oi_ls60_m100_vwclv12_m10_hi5_fail_short,
    detect_swing_oi_ls60_m075_drs25_ge60_maru_grn_long,
    detect_swing_oi_ls60_m100_clvs12_ge50_maru_grn_long,
    detect_swing_oi_jn60_m075_hlmm25_le76_grn_red_short,
    detect_swing_oi_rl60_p125_rkurt12_lem70_maru_grn_long,
    detect_swing_oi_rl60_m100_drs25_ge58_shoot_short,
    detect_swing_oi_rl60_p075_arac2_25_ge20_doji30_r5p_short,
    detect_swing_oi_jn60_p125_pgkd25_le05_maru_red_short,
    detect_swing_oi_lsp60_m100_rkurt15_lem55_nr7_red_short,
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

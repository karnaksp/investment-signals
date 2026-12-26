"""Pure causal modern non-EMA SWING detectors (1D bars) and zero-look-ahead backtester."""

from __future__ import annotations

import math
from dataclasses import dataclass
from statistics import median
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.signal_horizon import (
    SwingCandidate,
    compute_swing_confluence_score,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import datetime


@dataclass(frozen=True, slots=True)
class DailyBar:
    """Normalized daily OHLCV bar for swing detection and causal backtesting."""

    ts: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass(frozen=True, slots=True)
class SwingBacktestSummary:
    """Aggregated causal backtest outcome for one swing strategy."""

    signal_type: str
    n_trades: int
    win_rate_pct: float
    tp1_hit_rate_pct: float
    avg_net_pct: float
    median_mfe_pct: float
    profit_factor: float
    approved: bool
    wf_h1_avg_pct: float = 0.0
    wf_h2_avg_pct: float = 0.0
    wf_stable: bool = False

    def to_dict(self) -> dict[str, object]:
        return {
            "signal_type": self.signal_type,
            "n_trades": self.n_trades,
            "win_rate_pct": round(self.win_rate_pct, 2),
            "tp1_hit_rate_pct": round(self.tp1_hit_rate_pct, 2),
            "avg_net_pct": round(self.avg_net_pct, 3),
            "median_mfe_pct": round(self.median_mfe_pct, 2),
            "profit_factor": round(self.profit_factor, 2),
            "approved": self.approved,
            "wf_h1_avg_pct": round(self.wf_h1_avg_pct, 3),
            "wf_h2_avg_pct": round(self.wf_h2_avg_pct, 3),
            "wf_stable": self.wf_stable,
        }


def compute_daily_atr(bars: Sequence[DailyBar], period: int = 14) -> float:
    """Return simple average true range over the trailing `period` daily bars."""
    if len(bars) < period + 1 or period <= 0:
        return 0.0
    trs: list[float] = []
    start = max(1, len(bars) - period)
    for idx in range(start, len(bars)):
        cur = bars[idx]
        prev_close = bars[idx - 1].close
        tr = max(
            cur.high - cur.low,
            abs(cur.high - prev_close),
            abs(cur.low - prev_close),
        )
        trs.append(max(0.0, tr))
    return sum(trs) / len(trs) if trs else 0.0


def compute_rsi(closes: Sequence[float], period: int = 14) -> float:
    """Compute trailing RSI(period) on daily closes."""
    if len(closes) < period + 1 or period <= 0:
        return 50.0
    gains = 0.0
    losses = 0.0
    start = len(closes) - period
    for idx in range(start, len(closes)):
        diff = closes[idx] - closes[idx - 1]
        if diff > 0:
            gains += diff
        elif diff < 0:
            losses += -diff
    if losses == 0.0:
        return 100.0 if gains > 0 else 50.0
    rs = (gains / period) / (losses / period)
    return 100.0 - (100.0 / (1.0 + rs))


def compute_log_ratio_zscore(
    target_closes: Sequence[float],
    bench_closes: Sequence[float],
    window: int = 20,
) -> tuple[float, float] | None:
    """Return (current_z, previous_z) of log(target / benchmark) over trailing `window` bars."""
    n = min(len(target_closes), len(bench_closes))
    if n < window + 2 or window < 5:
        return None
    ratios: list[float] = []
    for idx in range(n - window - 1, n):
        t_px = target_closes[idx]
        b_px = bench_closes[idx]
        if t_px <= 0 or b_px <= 0:
            return None
        ratios.append(math.log(t_px / b_px))
    prev_slice = ratios[:-1]
    curr_slice = ratios[1:]

    def _z(series: list[float]) -> float | None:
        mean_v = sum(series) / len(series)
        var = sum((x - mean_v) ** 2 for x in series) / len(series)
        std = math.sqrt(var)
        if std <= 1e-9:
            return None
        return (series[-1] - mean_v) / std

    z_prev = _z(prev_slice)
    z_curr = _z(curr_slice)
    if z_prev is None or z_curr is None:
        return None
    return z_curr, z_prev


def _default_carry_note(instrument_id: str) -> str:
    iid = (instrument_id or "").upper()
    if "SPBDMFUT" in iid or "PERP" in iid:
        return "Учитывайте фандинг вечного контракта (обычно каждые 8ч)."
    if "SPBFUT" in iid:
        return "Без маржинального процента; следите за базисом к споту и экспирацией."
    return "Для лонга с плечом / шорта учитывайте овернайт-комиссию брокера."


def _avg_prior_volume(bars: Sequence[DailyBar], window: int = 20) -> float:
    prior = bars[max(0, len(bars) - window - 1) : -1]
    vols = [b.volume for b in prior if b.volume > 0]
    return sum(vols) / len(vols) if vols else 0.0


def _bar_close_pos(bar: DailyBar) -> float:
    rng = bar.high - bar.low
    if rng <= 0:
        return 0.5
    return (bar.close - bar.low) / rng


def _build_swing_candidate(
    *,
    ticker: str,
    instrument_id: str,
    signal_type: str,
    direction: str,
    last_bar: DailyBar,
    daily_atr: float,
    stop_atr_mult: float,
    tp1_atr_mult: float,
    tp2_atr_mult: float,
    holding_window_ru: str,
    reasons: tuple[str, ...],
    has_volume_confirm: bool = False,
    positioning_aligned: bool = False,
    global_parity_aligned: bool = False,
    clean_calendar: bool = True,
) -> SwingCandidate | None:
    close = last_bar.close
    if close <= 0 or daily_atr <= 0:
        return None
    atr_pct = (daily_atr / close) * 100.0
    sign = 1.0 if direction == "long" else -1.0

    stop_dist = max(close * 0.011, daily_atr * stop_atr_mult)
    tp1_dist = max(close * 0.012, daily_atr * tp1_atr_mult)
    tp2_dist = max(close * 0.020, daily_atr * tp2_atr_mult)
    if tp2_dist / stop_dist < 1.5:
        tp2_dist = stop_dist * 1.6
    if tp1_dist >= tp2_dist:
        tp1_dist = tp2_dist * 0.55

    zone_half = min(daily_atr * 0.2, close * 0.004)
    entry_low = close - zone_half
    entry_high = close + zone_half
    stop_price = close - sign * stop_dist
    tp1_price = close + sign * tp1_dist
    tp2_price = close + sign * tp2_dist
    potential_pct = (tp2_dist / close) * 100.0
    rr = tp2_dist / stop_dist
    if potential_pct < 2.0 or rr < 1.5 or stop_price <= 0:
        return None

    score = compute_swing_confluence_score(
        has_structure=True,
        has_volume_confirm=has_volume_confirm,
        positioning_aligned=positioning_aligned,
        global_parity_aligned=global_parity_aligned,
        clean_calendar=clean_calendar,
    )
    return SwingCandidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type=signal_type,
        direction=direction,
        entry_low=entry_low,
        entry_high=entry_high,
        entry_mid=close,
        stop_price=stop_price,
        tp1_price=tp1_price,
        tp2_price=tp2_price,
        daily_atr_pct=atr_pct,
        potential_pct=potential_pct,
        risk_reward=rr,
        confluence_score=score,
        confluence_reasons_ru=reasons,
        carry_note_ru=_default_carry_note(instrument_id),
        holding_window_ru=holding_window_ru,
        detected_at=last_bar.ts,
    )


build_swing_candidate = _build_swing_candidate


def detect_swing_volatility_squeeze_breakout(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect volatility compression (ATR5/ATR20 <= 0.78) breaking a 15-bar Donchian channel."""
    if len(bars) < 25:
        return None
    last = bars[-1]
    atr5 = compute_daily_atr(bars[:-1], period=5)
    atr20 = compute_daily_atr(bars[:-1], period=20)
    if atr20 <= 0 or (atr5 / atr20) > 0.78:
        return None

    donch_slice = bars[-16:-1]
    donch_high = max(b.high for b in donch_slice)
    donch_low = min(b.low for b in donch_slice)
    avg_vol = _avg_prior_volume(bars, window=20)
    vol_ratio = (last.volume / avg_vol) if avg_vol > 0 else 0.0
    if vol_ratio < 1.4:
        return None

    atr14 = compute_daily_atr(bars, period=14)
    ratio_txt = f"{atr5 / atr20:.2f}"
    if last.close > donch_high and last.close > last.open:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_volatility_squeeze_breakout_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.3,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="2–5 дн.",
            reasons=(
                f"Сжатие ATR(5/20)={ratio_txt}",
                f"пробой 15д максимума {donch_high:g}",
                f"объём {vol_ratio:.1f}x к норме",
            ),
            has_volume_confirm=True,
        )
    if last.close < donch_low and last.close < last.open:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_volatility_squeeze_breakout_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.3,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="2–5 дн.",
            reasons=(
                f"Сжатие ATR(5/20)={ratio_txt}",
                f"пробой 15д минимума {donch_low:g}",
                f"объём {vol_ratio:.1f}x к норме",
            ),
            has_volume_confirm=True,
        )
    return None


def detect_swing_vcp_breakout(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Mark Minervini Volatility Contraction Pattern (VCP) with volume dry-up and breakout."""
    if len(bars) < 28:
        return None
    last = bars[-1]
    avg_vol = _avg_prior_volume(bars, window=20)
    if avg_vol <= 0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.5:
        return None

    if min(bars[-11].close, bars[-6].close, bars[-2].close) <= 0:
        return None
    r_early = (max(b.high for b in bars[-21:-11]) - min(b.low for b in bars[-21:-11])) / bars[-11].close
    r_mid = (max(b.high for b in bars[-11:-6]) - min(b.low for b in bars[-11:-6])) / bars[-6].close
    r_tight = (max(b.high for b in bars[-6:-1]) - min(b.low for b in bars[-6:-1])) / bars[-2].close
    if not (r_tight < r_mid < r_early and r_tight <= 0.08):
        return None

    dry_vol = sum(b.volume for b in bars[-6:-1]) / 5.0
    if dry_vol >= 0.85 * avg_vol:
        return None

    pivot_hi = max(b.high for b in bars[-16:-1])
    pivot_lo = min(b.low for b in bars[-16:-1])
    close_pos = _bar_close_pos(last)
    atr14 = compute_daily_atr(bars, period=14)
    if last.close > pivot_hi and close_pos >= 0.68:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_vcp_breakout_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"VCP: сужение базы {r_early * 100:.1f}%→{r_mid * 100:.1f}%→{r_tight * 100:.1f}%",
                "затухание объёма перед выходом",
                f"пробой {pivot_hi:g} на объёме {vol_ratio:.1f}x",
            ),
            has_volume_confirm=True,
        )
    if last.close < pivot_lo and close_pos <= 0.32:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_vcp_breakout_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"VCP распределение: {r_early * 100:.1f}%→{r_mid * 100:.1f}%→{r_tight * 100:.1f}%",
                "сужение диапазона и уход объёма",
                f"пробой {pivot_lo:g} на объёме {vol_ratio:.1f}x",
            ),
            has_volume_confirm=True,
        )
    return None


def detect_swing_wyckoff_spring_upthrust(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Wyckoff Spring (low sweep + structural reclaim) or Upthrust (high sweep + rejection)."""
    if len(bars) < 24:
        return None
    last = bars[-1]
    prior = bars[-21:-1]
    box_high = max(b.high for b in prior)
    box_low = min(b.low for b in prior)
    avg_vol = _avg_prior_volume(bars, window=20)
    if avg_vol <= 0:
        return None
    vol_ratio = last.volume / avg_vol
    if vol_ratio < 1.4:
        return None
    close_pos = _bar_close_pos(last)
    atr14 = compute_daily_atr(bars, period=14)
    prev3_high = max(b.high for b in bars[-4:-1])
    prev3_low = min(b.low for b in bars[-4:-1])

    if last.low < box_low and last.close > box_low and last.close > prev3_low and close_pos >= 0.65:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_wyckoff_spring_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.2,
            tp1_atr_mult=1.15,
            tp2_atr_mult=2.5,
            holding_window_ru="2–6 дн.",
            reasons=(
                f"Wyckoff Spring под 20д минимум {box_low:g}",
                f"возврат в верхнюю треть свечи на объёме {vol_ratio:.1f}x",
            ),
            has_volume_confirm=True,
        )
    if last.high > box_high and last.close < box_high and last.close < prev3_high and close_pos <= 0.35:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_wyckoff_upthrust_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.2,
            tp1_atr_mult=1.15,
            tp2_atr_mult=2.5,
            holding_window_ru="2–6 дн.",
            reasons=(
                f"Wyckoff Upthrust над 20д максимум {box_high:g}",
                f"возврат в нижнюю треть свечи на объёме {vol_ratio:.1f}x",
            ),
            has_volume_confirm=True,
        )
    return None


def _local_pivots(bars: Sequence[DailyBar], *, kind: str) -> list[tuple[int, float]]:
    pivots: list[tuple[int, float]] = []
    for idx in range(2, len(bars) - 2):
        neighbors = (idx - 2, idx - 1, idx + 1, idx + 2)
        if kind == "high":
            val = bars[idx].high
            if all(val >= bars[j].high for j in neighbors) and any(val > bars[j].high for j in neighbors):
                pivots.append((idx, val))
        else:
            val = bars[idx].low
            if all(val <= bars[j].low for j in neighbors) and any(val < bars[j].low for j in neighbors):
                pivots.append((idx, val))
    return pivots


def detect_swing_double_top_bottom(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect geometric Double Bottom (W) or Double Top (M) neckline breakout on daily bars."""
    if len(bars) < 30:
        return None
    window = bars[-30:-1]
    last = bars[-1]
    prev = bars[-2]
    avg_vol = _avg_prior_volume(bars, window=20)
    vol_ratio = (last.volume / avg_vol) if avg_vol > 0 else 0.0
    if vol_ratio < 1.25:
        return None
    atr14 = compute_daily_atr(bars, period=14)

    # Double Bottom (W)
    lows = _local_pivots(window, kind="low")
    if len(lows) >= 2:
        (i1, l1), (i2, l2) = lows[-2], lows[-1]
        if 5 <= (i2 - i1) <= 22 and l1 > 0 and abs(l2 - l1) / l1 <= 0.02:
            neck = max(b.high for b in window[i1 + 1 : i2])
            depth_pct = ((neck - min(l1, l2)) / min(l1, l2)) * 100.0
            if depth_pct >= 2.5 and prev.close <= neck and last.close > neck:
                return _build_swing_candidate(
                    ticker=ticker,
                    instrument_id=instrument_id,
                    signal_type="swing_double_bottom_breakout_long",
                    direction="long",
                    last_bar=last,
                    daily_atr=atr14,
                    stop_atr_mult=1.3,
                    tp1_atr_mult=1.2,
                    tp2_atr_mult=2.5,
                    holding_window_ru="3–7 дн.",
                    reasons=(
                        f"Двойное дно ({l1:g} / {l2:g}), глубина {depth_pct:.1f}%",
                        f"пробой шеи {neck:g} на объёме {vol_ratio:.1f}x",
                    ),
                    has_volume_confirm=True,
                )

    # Double Top (M)
    highs = _local_pivots(window, kind="high")
    if len(highs) >= 2:
        (i1, h1), (i2, h2) = highs[-2], highs[-1]
        if 5 <= (i2 - i1) <= 22 and h1 > 0 and abs(h2 - h1) / h1 <= 0.02:
            neck = min(b.low for b in window[i1 + 1 : i2])
            depth_pct = ((max(h1, h2) - neck) / max(h1, h2)) * 100.0
            if depth_pct >= 2.5 and prev.close >= neck and last.close < neck:
                return _build_swing_candidate(
                    ticker=ticker,
                    instrument_id=instrument_id,
                    signal_type="swing_double_top_breakdown_short",
                    direction="short",
                    last_bar=last,
                    daily_atr=atr14,
                    stop_atr_mult=1.3,
                    tp1_atr_mult=1.2,
                    tp2_atr_mult=2.5,
                    holding_window_ru="3–7 дн.",
                    reasons=(
                        f"Двойная вершина ({h1:g} / {h2:g}), глубина {depth_pct:.1f}%",
                        f"пробой шеи {neck:g} на объёме {vol_ratio:.1f}x",
                    ),
                    has_volume_confirm=True,
                )
    return None


def detect_swing_triangle_breakout(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Ascending or Descending Triangle breakout across trailing 15–28 daily bars."""
    if len(bars) < 28:
        return None
    window = bars[-26:-1]
    last = bars[-1]
    avg_vol = _avg_prior_volume(bars, window=20)
    vol_ratio = (last.volume / avg_vol) if avg_vol > 0 else 0.0
    if vol_ratio < 1.35:
        return None
    atr14 = compute_daily_atr(bars, period=14)
    highs = _local_pivots(window, kind="high")
    lows = _local_pivots(window, kind="low")

    # Ascending triangle: flat resistance (>=2 touches within 1.2%) + rising swing lows
    if len(highs) >= 2 and len(lows) >= 2:
        top = max(v for _, v in highs)
        flat_highs = [v for _, v in highs if top > 0 and abs(top - v) / top <= 0.012]
        if len(flat_highs) >= 2 and lows[-1][1] > lows[-2][1] * 1.008 and last.close > top and last.close > last.open:
            return _build_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_triangle_breakout_long",
                direction="long",
                last_bar=last,
                daily_atr=atr14,
                stop_atr_mult=1.25,
                tp1_atr_mult=1.2,
                tp2_atr_mult=2.5,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Восходящий треугольник: полка {top:g}, растущие минимумы",
                    f"пробой вверх на объёме {vol_ratio:.1f}x",
                ),
                has_volume_confirm=True,
            )

        bot = min(v for _, v in lows)
        flat_lows = [v for _, v in lows if bot > 0 and abs(v - bot) / bot <= 0.012]
        if len(flat_lows) >= 2 and highs[-1][1] < highs[-2][1] * 0.992 and last.close < bot and last.close < last.open:
            return _build_swing_candidate(
                ticker=ticker,
                instrument_id=instrument_id,
                signal_type="swing_triangle_breakdown_short",
                direction="short",
                last_bar=last,
                daily_atr=atr14,
                stop_atr_mult=1.25,
                tp1_atr_mult=1.2,
                tp2_atr_mult=2.5,
                holding_window_ru="3–7 дн.",
                reasons=(
                    f"Нисходящий треугольник: поддержка {bot:g}, падающие максимумы",
                    f"пробой вниз на объёме {vol_ratio:.1f}x",
                ),
                has_volume_confirm=True,
            )
    return None


def detect_swing_daily_fvg_mss(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect ICT Daily Fair Value Gap (FVG) + Break of Structure (BOS) retest."""
    if len(bars) < 25:
        return None
    last = bars[-1]
    atr14 = compute_daily_atr(bars, period=14)
    if atr14 <= 0:
        return None

    for shift in range(2, 9):
        mid_idx = len(bars) - 1 - shift
        if mid_idx < 11:
            break
        b1 = bars[mid_idx - 1]
        b2 = bars[mid_idx]
        b3 = bars[mid_idx + 1]
        prior_hi = max(b.high for b in bars[mid_idx - 10 : mid_idx])
        prior_lo = min(b.low for b in bars[mid_idx - 10 : mid_idx])

        # Bullish FVG + BOS
        if b3.low > b1.high and b2.close > prior_hi and (b3.low - b1.high) >= 0.25 * atr14:
            gap_lo, gap_hi = b1.high, b3.low
            if last.low <= gap_hi and last.close > gap_lo and last.close > last.open:
                return _build_swing_candidate(
                    ticker=ticker,
                    instrument_id=instrument_id,
                    signal_type="swing_daily_fvg_mss_long",
                    direction="long",
                    last_bar=last,
                    daily_atr=atr14,
                    stop_atr_mult=1.25,
                    tp1_atr_mult=1.2,
                    tp2_atr_mult=2.6,
                    holding_window_ru="2–6 дн.",
                    reasons=(
                        f"Бычий Daily FVG {gap_lo:g}–{gap_hi:g} после BOS {prior_hi:g}",
                        "ретест зоны имбаланса с выкупом",
                    ),
                )

        # Bearish FVG + BOS
        if b3.high < b1.low and b2.close < prior_lo and (b1.low - b3.high) >= 0.25 * atr14:
            gap_lo, gap_hi = b3.high, b1.low
            if last.high >= gap_lo and last.close < gap_hi and last.close < last.open:
                return _build_swing_candidate(
                    ticker=ticker,
                    instrument_id=instrument_id,
                    signal_type="swing_daily_fvg_mss_short",
                    direction="short",
                    last_bar=last,
                    daily_atr=atr14,
                    stop_atr_mult=1.25,
                    tp1_atr_mult=1.2,
                    tp2_atr_mult=2.6,
                    holding_window_ru="2–6 дн.",
                    reasons=(
                        f"Медвежий Daily FVG {gap_lo:g}–{gap_hi:g} после BOS {prior_lo:g}",
                        "ретест зоны имбаланса с продажами",
                    ),
                )
    return None


def detect_swing_failed_break_box(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect 2-bar Turtle Soup / Failed Breakdown or Failed Breakout (trapped breakout traders)."""
    if len(bars) < 24:
        return None
    box = bars[-22:-2]
    prev = bars[-2]
    last = bars[-1]
    box_high = max(b.high for b in box)
    box_low = min(b.low for b in box)
    avg_vol = _avg_prior_volume(bars, window=20)
    vol_ratio = (last.volume / avg_vol) if avg_vol > 0 else 0.0
    if vol_ratio < 1.25:
        return None
    atr14 = compute_daily_atr(bars, period=14)

    if prev.close < box_low and last.close > box_low and last.close > prev.high:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_failed_breakdown_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.15,
            tp2_atr_mult=2.4,
            holding_window_ru="2–5 дн.",
            reasons=(
                f"Ложный пробой 20д дна {box_low:g} (запертые шорты)",
                f"возврат выше макс. пред. дня {prev.high:g} на объёме {vol_ratio:.1f}x",
            ),
            has_volume_confirm=True,
        )
    if prev.close > box_high and last.close < box_high and last.close < prev.low:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_failed_breakout_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.25,
            tp1_atr_mult=1.15,
            tp2_atr_mult=2.4,
            holding_window_ru="2–5 дн.",
            reasons=(
                f"Ложный пробой 20д верха {box_high:g} (запертые лонги)",
                f"возврат ниже мин. пред. дня {prev.low:g} на объёме {vol_ratio:.1f}x",
            ),
            has_volume_confirm=True,
        )
    return None


def detect_swing_nr7_mother_expansion(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect Toby Crabel NR7 Inside-Bar expanding outside its Mother Bar."""
    if len(bars) < 22:
        return None
    mother = bars[-3]
    inside = bars[-2]
    last = bars[-1]
    if not (inside.high <= mother.high and inside.low >= mother.low):
        return None
    inside_rng = inside.high - inside.low
    nr_ranges = [b.high - b.low for b in bars[-9:-2]]
    if inside_rng <= 0 or any(inside_rng > r for r in nr_ranges):
        return None
    avg_vol = _avg_prior_volume(bars, window=20)
    vol_ratio = (last.volume / avg_vol) if avg_vol > 0 else 0.0
    if vol_ratio < 1.3:
        return None
    atr14 = compute_daily_atr(bars, period=14)

    if last.close > mother.high:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_nr7_mother_expansion_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.2,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.5,
            holding_window_ru="2–5 дн.",
            reasons=(
                f"NR7 + внутренний бар внутри диапазона {mother.low:g}–{mother.high:g}",
                f"выход вверх на объёме {vol_ratio:.1f}x",
            ),
            has_volume_confirm=True,
        )
    if last.close < mother.low:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_nr7_mother_expansion_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.2,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.5,
            holding_window_ru="2–5 дн.",
            reasons=(
                f"NR7 + внутренний бар внутри диапазона {mother.low:g}–{mother.high:g}",
                f"выход вниз на объёме {vol_ratio:.1f}x",
            ),
            has_volume_confirm=True,
        )
    return None


def detect_swing_rs_benchmark_breakout(
    ticker: str,
    instrument_id: str,
    target_bars: Sequence[DailyBar],
    bench_bars: Sequence[DailyBar],
    *,
    bench_label: str = "IMOEX",
) -> SwingCandidate | None:
    """Detect Relative-Strength Leader breakout or Laggard breakdown vs IMOEX benchmark."""
    t_map = {b.ts.date(): b for b in target_bars}
    b_map = {b.ts.date(): b for b in bench_bars}
    days = sorted(set(t_map) & set(b_map))
    if len(days) < 22:
        return None
    aligned_t = [t_map[d] for d in days]
    aligned_b = [b_map[d] for d in days]
    rs = [t.close / b.close for t, b in zip(aligned_t, aligned_b, strict=True) if b.close > 0]
    if len(rs) < 22:
        return None
    last = aligned_t[-1]
    prior_15 = aligned_t[-16:-1]
    avg_vol = _avg_prior_volume(aligned_t, window=20)
    vol_ratio = (last.volume / avg_vol) if avg_vol > 0 else 0.0
    if vol_ratio < 1.4:
        return None
    atr14 = compute_daily_atr(aligned_t, period=14)
    prior_rs = rs[-21:-1]

    if rs[-1] > max(prior_rs) and last.close > max(b.high for b in prior_15):
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_rs_leader_breakout_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.3,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Новый 20д максимум относительной силы к {bench_label}",
                f"пробой 15д максимума цены на объёме {vol_ratio:.1f}x",
            ),
            has_volume_confirm=True,
            global_parity_aligned=True,
        )
    if rs[-1] < min(prior_rs) and last.close < min(b.low for b in prior_15):
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_rs_laggard_breakdown_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.3,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Новый 20д минимум относительной силы к {bench_label}",
                f"пробой 15д минимума цены на объёме {vol_ratio:.1f}x",
            ),
            has_volume_confirm=True,
            global_parity_aligned=True,
        )
    return None


def detect_swing_positioning_crowding_reversal(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
    *,
    retail_long_pct: float | None,
    juridical_net_sign: int = 0,
) -> SwingCandidate | None:
    """Detect 5-day price-structure break against extreme FORTS/CoT retail crowding (no EMA)."""
    if retail_long_pct is None or len(bars) < 20:
        return None
    atr14 = compute_daily_atr(bars, period=14)
    last = bars[-1]
    prior5_high = max(b.high for b in bars[-6:-1])
    prior5_low = min(b.low for b in bars[-6:-1])

    if retail_long_pct >= 72.0 and juridical_net_sign <= 0 and last.close < prior5_low:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_positioning_crowding_reversal_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.3,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Перекос физиков в лонг ({retail_long_pct:.0f}%)",
                f"слом 5д минимума {prior5_low:g}",
            ),
            positioning_aligned=True,
        )
    if retail_long_pct <= 28.0 and juridical_net_sign >= 0 and last.close > prior5_high:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_positioning_crowding_reversal_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.3,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.6,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Перекос физиков в шорт ({100.0 - retail_long_pct:.0f}%)",
                f"слом 5д максимума {prior5_high:g}",
            ),
            positioning_aligned=True,
        )
    return None


def detect_swing_relative_value_parity(
    ticker: str,
    instrument_id: str,
    target_bars: Sequence[DailyBar],
    bench_bars: Sequence[DailyBar],
    *,
    pair_label: str,
    window: int = 20,
) -> SwingCandidate | None:
    """Detect multi-day mean-reversion turn when target/benchmark log-ratio |Z| >= 2.0."""
    target_by_day = {b.ts.date(): b for b in target_bars}
    bench_by_day = {b.ts.date(): b for b in bench_bars}
    common_days = sorted(set(target_by_day) & set(bench_by_day))
    if len(common_days) < window + 3:
        return None
    aligned_target = [target_by_day[d] for d in common_days]
    aligned_bench = [bench_by_day[d] for d in common_days]
    z_pair = compute_log_ratio_zscore(
        [b.close for b in aligned_target],
        [b.close for b in aligned_bench],
        window=window,
    )
    if z_pair is None:
        return None
    z_curr, z_prev = z_pair
    atr14 = compute_daily_atr(aligned_target, period=14)
    last = aligned_target[-1]

    if z_prev >= 2.0 and z_curr < z_prev:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_relative_value_parity_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.4,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.5,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Пара {pair_label}: Z={z_curr:.2f} (разворот с {z_prev:.2f})",
                "переоценка относительно бенчмарка",
            ),
            global_parity_aligned=True,
        )
    if z_prev <= -2.0 and z_curr > z_prev:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_relative_value_parity_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.4,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.5,
            holding_window_ru="3–7 дн.",
            reasons=(
                f"Пара {pair_label}: Z={z_curr:.2f} (разворот с {z_prev:.2f})",
                "недооценка относительно бенчмарка",
            ),
            global_parity_aligned=True,
        )
    return None


def _simulate_swing_trade(
    cand: SwingCandidate,
    future_bars: Sequence[DailyBar],
    *,
    fee_bps: float,
    daily_carry_bps: float,
) -> tuple[float, bool, float]:
    """Simulate causal forward bars (conservative tie-break: stop wins if both hit same bar)."""
    is_long = cand.direction == "long"
    entry = cand.entry_mid
    mfe_pct = 0.0
    tp1_hit = False
    days_held = 0

    for idx, bar in enumerate(future_bars, start=1):
        days_held = idx
        fav = ((bar.high - entry) / entry) * 100.0 if is_long else ((entry - bar.low) / entry) * 100.0
        mfe_pct = max(mfe_pct, fav)

        hit_stop = bar.low <= cand.stop_price if is_long else bar.high >= cand.stop_price
        hit_tp1 = bar.high >= cand.tp1_price if is_long else bar.low <= cand.tp1_price
        hit_tp2 = bar.high >= cand.tp2_price if is_long else bar.low <= cand.tp2_price

        if hit_stop:
            if tp1_hit:
                tp1_pct = (abs(cand.tp1_price - entry) / entry) * 100.0
                gross = 0.5 * tp1_pct
            else:
                gross = -(abs(entry - cand.stop_price) / entry) * 100.0
            net = gross - (fee_bps + idx * daily_carry_bps) / 100.0
            return net, tp1_hit, mfe_pct

        if hit_tp1:
            tp1_hit = True
        if hit_tp2:
            tp1_pct = (abs(cand.tp1_price - entry) / entry) * 100.0
            tp2_pct = (abs(cand.tp2_price - entry) / entry) * 100.0
            gross = 0.5 * tp1_pct + 0.5 * tp2_pct
            net = gross - (fee_bps + idx * daily_carry_bps) / 100.0
            return net, True, mfe_pct

    close_exit = future_bars[-1].close
    raw_pct = ((close_exit - entry) / entry) * 100.0 * (1.0 if is_long else -1.0)
    if tp1_hit:
        tp1_pct = (abs(cand.tp1_price - entry) / entry) * 100.0
        gross = 0.5 * tp1_pct + 0.5 * raw_pct
    else:
        gross = raw_pct
    net = gross - (fee_bps + days_held * daily_carry_bps) / 100.0
    return net, tp1_hit, mfe_pct


@dataclass(frozen=True, slots=True)
class SwingBacktestTrade:
    """Single causal simulated swing trade from backtesting."""

    signal_type: str
    ticker: str
    entry_ts: datetime
    net_pct: float
    tp1_hit: bool
    mfe_pct: float


simulate_swing_trade = _simulate_swing_trade


def collect_swing_backtest_trades(
    bars_by_ticker: Mapping[str, Sequence[DailyBar]],
    *,
    pair_benchmarks: Sequence[tuple[str, str, str]] = (),
    benchmark_bars: Sequence[DailyBar] = (),
    positioning_by_ticker: Mapping[str, tuple[float, int]] | None = None,
    fee_bps: float = 12.0,
    daily_carry_bps: float = 5.5,
    holding_days: int = 5,
    cooldown_bars: int = 4,
) -> list[SwingBacktestTrade]:
    """Collect per-trade causal zero-look-ahead backtest records (single source of truth)."""
    from tinvest_signal_engine.domain.indicators.quant_channels import (
        evaluate_quant_bundle_at,
        precompute_quant_bundle,
    )
    from tinvest_signal_engine.domain.indicators.swing_lab_patterns import (
        detect_swing_lab_candidates,
    )

    out_trades: list[SwingBacktestTrade] = []
    last_bar_idx: dict[tuple[str, str], int] = {}

    def _record(cand: SwingCandidate | None, ticker: str, idx: int, full_bars: Sequence[DailyBar]) -> None:
        if cand is None or idx + 1 >= len(full_bars):
            return
        key = (ticker, cand.signal_type)
        if idx - last_bar_idx.get(key, -999) < cooldown_bars:
            return
        future = full_bars[idx + 1 : idx + 1 + holding_days]
        if not future:
            return
        net, tp1_hit, mfe_pct = _simulate_swing_trade(
            cand,
            future,
            fee_bps=fee_bps,
            daily_carry_bps=daily_carry_bps,
        )
        out_trades.append(
            SwingBacktestTrade(
                signal_type=cand.signal_type,
                ticker=ticker,
                entry_ts=full_bars[idx].ts,
                net_pct=net,
                tp1_hit=tp1_hit,
                mfe_pct=mfe_pct,
            )
        )
        last_bar_idx[key] = idx

    single_detectors = (
        detect_swing_volatility_squeeze_breakout,
        detect_swing_vcp_breakout,
        detect_swing_wyckoff_spring_upthrust,
        detect_swing_double_top_bottom,
        detect_swing_triangle_breakout,
        detect_swing_daily_fvg_mss,
        detect_swing_failed_break_box,
        detect_swing_nr7_mother_expansion,
    )
    bench_by_date = {b.ts.date(): b for b in benchmark_bars}
    sorted_bench_days = sorted(bench_by_date)

    for ticker, bars in bars_by_ticker.items():
        if len(bars) < 30:
            continue
        pos_info = positioning_by_ticker.get(ticker) if positioning_by_ticker else None
        q_bundle = precompute_quant_bundle(bars) if len(bars) >= 36 else None
        for idx in range(30, len(bars) - 1):
            window = bars[: idx + 1]
            for det in single_detectors:
                _record(det(ticker, ticker, window), ticker, idx, bars)
            b_win: list[DailyBar] = []
            if sorted_bench_days:
                cutoff = bars[idx].ts.date()
                b_win = [bench_by_date[d] for d in sorted_bench_days if d <= cutoff]
            for lab_cand in detect_swing_lab_candidates(
                ticker, ticker, window, benchmark_bars=b_win
            ):
                _record(lab_cand, ticker, idx, bars)
            if q_bundle is not None and idx >= 35:
                for q_cand in evaluate_quant_bundle_at(ticker, ticker, bars, q_bundle, idx):
                    _record(q_cand, ticker, idx, bars)
            if pos_info is not None:
                _record(
                    detect_swing_positioning_crowding_reversal(
                        ticker,
                        ticker,
                        window,
                        retail_long_pct=pos_info[0],
                        juridical_net_sign=pos_info[1],
                    ),
                    ticker,
                    idx,
                    bars,
                )
            if len(b_win) >= 22:
                _record(
                    detect_swing_rs_benchmark_breakout(ticker, ticker, window, b_win),
                    ticker,
                    idx,
                    bars,
                )

    for target_t, bench_t, label in pair_benchmarks:
        t_bars = bars_by_ticker.get(target_t)
        b_bars = bars_by_ticker.get(bench_t)
        if not t_bars or not b_bars or len(t_bars) < 25 or len(b_bars) < 25:
            continue
        p_bench_by_date = {b.ts.date(): b for b in b_bars}
        p_days = sorted(p_bench_by_date)
        for idx in range(25, len(t_bars) - 1):
            cutoff = t_bars[idx].ts.date()
            b_window = [p_bench_by_date[d] for d in p_days if d <= cutoff]
            if len(b_window) < 25:
                continue
            cand = detect_swing_relative_value_parity(
                target_t,
                target_t,
                t_bars[: idx + 1],
                b_window,
                pair_label=label,
            )
            _record(cand, target_t, idx, t_bars)

    return out_trades


def backtest_swing_bars(
    bars_by_ticker: Mapping[str, Sequence[DailyBar]],
    *,
    pair_benchmarks: Sequence[tuple[str, str, str]] = (),
    benchmark_bars: Sequence[DailyBar] = (),
    positioning_by_ticker: Mapping[str, tuple[float, int]] | None = None,
    fee_bps: float = 12.0,
    daily_carry_bps: float = 5.5,
    holding_days: int = 5,
    cooldown_bars: int = 4,
) -> dict[str, SwingBacktestSummary]:
    """Run causal zero-look-ahead backtest with chronological walk-forward (H1/H2) validation."""
    raw_trades = collect_swing_backtest_trades(
        bars_by_ticker,
        pair_benchmarks=pair_benchmarks,
        benchmark_bars=benchmark_bars,
        positioning_by_ticker=positioning_by_ticker,
        fee_bps=fee_bps,
        daily_carry_bps=daily_carry_bps,
        holding_days=holding_days,
        cooldown_bars=cooldown_bars,
    )
    trades: dict[str, list[tuple[datetime, float, bool, float]]] = {}
    for tr in raw_trades:
        trades.setdefault(tr.signal_type, []).append((tr.entry_ts, tr.net_pct, tr.tp1_hit, tr.mfe_pct))

    summaries: dict[str, SwingBacktestSummary] = {}
    for sig_type, rows in sorted(trades.items()):
        rows.sort(key=lambda r: r[0])
        n = len(rows)
        nets = [r[1] for r in rows]
        wins = [x for x in nets if x > 0]
        losses = [abs(x) for x in nets if x < 0]
        tp1_hits = sum(1 for r in rows if r[2])
        win_rate = (len(wins) / n) * 100.0 if n else 0.0
        tp1_rate = (tp1_hits / n) * 100.0 if n else 0.0
        avg_net = sum(nets) / n if n else 0.0
        med_mfe = float(median([r[3] for r in rows])) if n else 0.0
        pf = (sum(wins) / sum(losses)) if losses and sum(losses) > 0 else (9.99 if wins else 0.0)
        mid = n // 2
        h1_nets = nets[:mid]
        h2_nets = nets[mid:]
        wf_h1 = (sum(h1_nets) / len(h1_nets)) if h1_nets else 0.0
        wf_h2 = (sum(h2_nets) / len(h2_nets)) if h2_nets else 0.0
        wf_stable = len(h1_nets) >= 5 and len(h2_nets) >= 5 and wf_h1 > 0.0 and wf_h2 > 0.0
        approved = n >= 15 and win_rate >= 52.0 and avg_net > 0.25 and pf >= 1.25
        summaries[sig_type] = SwingBacktestSummary(
            signal_type=sig_type,
            n_trades=n,
            win_rate_pct=win_rate,
            tp1_hit_rate_pct=tp1_rate,
            avg_net_pct=avg_net,
            median_mfe_pct=med_mfe,
            profit_factor=pf,
            approved=approved,
            wf_h1_avg_pct=wf_h1,
            wf_h2_avg_pct=wf_h2,
            wf_stable=wf_stable,
        )
    return summaries

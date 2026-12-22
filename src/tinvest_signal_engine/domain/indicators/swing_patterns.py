"""Pure causal multi-day SWING detectors (1D bars) and zero-look-ahead backtester."""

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


def compute_ema(values: Sequence[float], period: int) -> list[float]:
    """Compute causal exponential moving average series."""
    if not values or period <= 0:
        return []
    alpha = 2.0 / (period + 1.0)
    out: list[float] = [float(values[0])]
    for val in values[1:]:
        out.append(alpha * float(val) + (1.0 - alpha) * out[-1])
    return out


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


def _avg_prior_volume(bars: Sequence[DailyBar], window: int = 20) -> float:
    prior = bars[max(0, len(bars) - window - 1) : -1]
    vols = [b.volume for b in prior if b.volume > 0]
    return sum(vols) / len(vols) if vols else 0.0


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
                f"Пробой 15д хай {donch_high:g}",
                f"Объём {vol_ratio:.1f}x к норме",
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
                f"Пробой 15д лоу {donch_low:g}",
                f"Объём {vol_ratio:.1f}x к норме",
            ),
            has_volume_confirm=True,
        )
    return None


def detect_swing_daily_sfp_reversal(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect daily Swing Failure Pattern (15-bar sweep + close back inside + RSI stretch)."""
    if len(bars) < 22:
        return None
    last = bars[-1]
    rng = last.high - last.low
    if rng <= 0:
        return None
    prior = bars[-16:-1]
    prev_high = max(b.high for b in prior)
    prev_low = min(b.low for b in prior)
    closes = [b.close for b in bars]
    rsi = compute_rsi(closes, period=14)
    atr14 = compute_daily_atr(bars, period=14)
    avg_vol = _avg_prior_volume(bars, window=20)
    vol_ok = avg_vol > 0 and last.volume >= 1.1 * avg_vol

    upper_wick = last.high - max(last.open, last.close)
    lower_wick = min(last.open, last.close) - last.low

    if last.high > prev_high and last.close < prev_high and (upper_wick / rng) >= 0.38 and rsi >= 62.0:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_daily_sfp_reversal_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.2,
            tp1_atr_mult=1.1,
            tp2_atr_mult=2.4,
            holding_window_ru="2–5 дн.",
            reasons=(
                f"Снятие 15д хай {prev_high:g} и возврат",
                f"Верхний фитиль {round((upper_wick / rng) * 100)}%",
                f"RSI(14)={rsi:.0f}",
            ),
            has_volume_confirm=vol_ok,
        )
    if last.low < prev_low and last.close > prev_low and (lower_wick / rng) >= 0.38 and rsi <= 38.0:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_daily_sfp_reversal_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.2,
            tp1_atr_mult=1.1,
            tp2_atr_mult=2.4,
            holding_window_ru="2–5 дн.",
            reasons=(
                f"Снятие 15д лоу {prev_low:g} и возврат",
                f"Нижний фитиль {round((lower_wick / rng) * 100)}%",
                f"RSI(14)={rsi:.0f}",
            ),
            has_volume_confirm=vol_ok,
        )
    return None


def detect_swing_pullback_trend_continuation(
    ticker: str,
    instrument_id: str,
    bars: Sequence[DailyBar],
) -> SwingCandidate | None:
    """Detect EMA20/EMA50 trend pullback continuation on daily closes."""
    if len(bars) < 55:
        return None
    closes = [b.close for b in bars]
    ema20 = compute_ema(closes, 20)
    ema50 = compute_ema(closes, 50)
    atr14 = compute_daily_atr(bars, period=14)
    if atr14 <= 0:
        return None
    last = bars[-1]
    prev = bars[-2]
    avg_vol = _avg_prior_volume(bars, window=20)
    vol_ok = avg_vol > 0 and last.volume >= 1.1 * avg_vol
    if not vol_ok:
        return None

    uptrend = ema20[-1] > ema50[-1] and ema20[-1] > ema20[-6]
    downtrend = ema20[-1] < ema50[-1] and ema20[-1] < ema20[-6]
    near_ema20 = any(abs(b.low - ema20[len(bars) - 4 + i]) <= 0.6 * atr14 for i, b in enumerate(bars[-4:-1]))
    near_ema20_short = any(
        abs(b.high - ema20[len(bars) - 4 + i]) <= 0.6 * atr14 for i, b in enumerate(bars[-4:-1])
    )

    if uptrend and near_ema20 and last.close > ema20[-1] and last.close > prev.high and last.close > last.open:
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_pullback_trend_continuation_long",
            direction="long",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.3,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.5,
            holding_window_ru="3–7 дн.",
            reasons=(
                "Тренд EMA20 > EMA50",
                "Ретест EMA20 и закрытие выше пред. хай",
                f"Объём {last.volume / avg_vol:.1f}x к норме",
            ),
            has_volume_confirm=True,
        )
    if (
        downtrend
        and near_ema20_short
        and last.close < ema20[-1]
        and last.close < prev.low
        and last.close < last.open
    ):
        return _build_swing_candidate(
            ticker=ticker,
            instrument_id=instrument_id,
            signal_type="swing_pullback_trend_continuation_short",
            direction="short",
            last_bar=last,
            daily_atr=atr14,
            stop_atr_mult=1.3,
            tp1_atr_mult=1.2,
            tp2_atr_mult=2.5,
            holding_window_ru="3–7 дн.",
            reasons=(
                "Тренд EMA20 < EMA50",
                "Ретест EMA20 и закрытие ниже пред. лоу",
                f"Объём {last.volume / avg_vol:.1f}x к норме",
            ),
            has_volume_confirm=True,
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
    """Detect daily EMA10 break against extreme FORTS/CoT retail crowding."""
    if retail_long_pct is None or len(bars) < 20:
        return None
    closes = [b.close for b in bars]
    ema10 = compute_ema(closes, 10)
    atr14 = compute_daily_atr(bars, period=14)
    last = bars[-1]
    prev = bars[-2]

    if retail_long_pct >= 72.0 and juridical_net_sign <= 0 and prev.close >= ema10[-2] and last.close < ema10[-1]:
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
                "Юрлица не поддерживают лонг",
                "Закрытие ниже EMA10",
            ),
            positioning_aligned=True,
        )
    if retail_long_pct <= 28.0 and juridical_net_sign >= 0 and prev.close <= ema10[-2] and last.close > ema10[-1]:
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
                "Юрлица не поддерживают шорт",
                "Закрытие выше EMA10",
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
                "Переоценка относительно бенчмарка",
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
                "Недооценка относительно бенчмарка",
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
                # Half locked at TP1, half stopped at breakeven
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


def backtest_swing_bars(
    bars_by_ticker: Mapping[str, Sequence[DailyBar]],
    *,
    pair_benchmarks: Sequence[tuple[str, str, str]] = (),
    positioning_by_ticker: Mapping[str, tuple[float, int]] | None = None,
    fee_bps: float = 12.0,
    daily_carry_bps: float = 5.5,
    holding_days: int = 5,
    cooldown_bars: int = 4,
) -> dict[str, SwingBacktestSummary]:
    """Run causal zero-look-ahead swing backtest across all daily bar series."""
    trades: dict[str, list[tuple[float, bool, float]]] = {}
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
        outcome = _simulate_swing_trade(
            cand,
            future,
            fee_bps=fee_bps,
            daily_carry_bps=daily_carry_bps,
        )
        trades.setdefault(cand.signal_type, []).append(outcome)
        last_bar_idx[key] = idx

    for ticker, bars in bars_by_ticker.items():
        if len(bars) < 25:
            continue
        inst_id = ticker
        pos_info = positioning_by_ticker.get(ticker) if positioning_by_ticker else None
        for idx in range(25, len(bars) - 1):
            window = bars[: idx + 1]
            _record(detect_swing_volatility_squeeze_breakout(ticker, inst_id, window), ticker, idx, bars)
            _record(detect_swing_daily_sfp_reversal(ticker, inst_id, window), ticker, idx, bars)
            _record(detect_swing_pullback_trend_continuation(ticker, inst_id, window), ticker, idx, bars)
            if pos_info is not None:
                _record(
                    detect_swing_positioning_crowding_reversal(
                        ticker,
                        inst_id,
                        window,
                        retail_long_pct=pos_info[0],
                        juridical_net_sign=pos_info[1],
                    ),
                    ticker,
                    idx,
                    bars,
                )

    for target_t, bench_t, label in pair_benchmarks:
        t_bars = bars_by_ticker.get(target_t)
        b_bars = bars_by_ticker.get(bench_t)
        if not t_bars or not b_bars or len(t_bars) < 25 or len(b_bars) < 25:
            continue
        bench_by_date = {b.ts.date(): b for b in b_bars}
        for idx in range(25, len(t_bars) - 1):
            cutoff = t_bars[idx].ts.date()
            b_window = [b for d, b in sorted(bench_by_date.items()) if d <= cutoff]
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

    summaries: dict[str, SwingBacktestSummary] = {}
    for sig_type, rows in sorted(trades.items()):
        n = len(rows)
        nets = [r[0] for r in rows]
        wins = [x for x in nets if x > 0]
        losses = [abs(x) for x in nets if x < 0]
        tp1_hits = sum(1 for r in rows if r[1])
        win_rate = (len(wins) / n) * 100.0 if n else 0.0
        tp1_rate = (tp1_hits / n) * 100.0 if n else 0.0
        avg_net = sum(nets) / n if n else 0.0
        med_mfe = float(median([r[2] for r in rows])) if n else 0.0
        pf = (sum(wins) / sum(losses)) if losses and sum(losses) > 0 else (9.99 if wins else 0.0)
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
        )
    return summaries

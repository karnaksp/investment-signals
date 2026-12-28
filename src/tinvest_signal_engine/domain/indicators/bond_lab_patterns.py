"""Pure stdlib Bond Pattern Lab module (LONG-ONLY, medium-term 5-20d MOEX TQOB/TQCB)."""

from __future__ import annotations

from dataclasses import dataclass
import math
import statistics
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime

    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

BOND_LAB_CLASSES: tuple[str, ...] = ("TQOB", "TQCB")
BOND_DEFAULT_FEE_BPS_TQOB = 15.0
BOND_DEFAULT_FEE_BPS_TQCB = 25.0


@dataclass(frozen=True, slots=True)
class BondDailyBar:
    """Normalized daily OHLC + yield/duration bar for MOEX bond swing research."""

    ts: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    value_rub: float = 0.0
    yield_close: float | None = None
    duration_days: float | None = None
    coupon_pct: float | None = None
    days_to_maturity: int | None = None

    def to_daily_bar(self) -> DailyBar:
        from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

        return DailyBar(
            ts=self.ts,
            open=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            volume=self.volume,
        )


class BondLabDetectorFn(Protocol):
    """Callable signature for every Bond Pattern Lab detector."""

    def __call__(
        self,
        ticker: str,
        instrument_id: str,
        bars: Sequence[BondDailyBar],
        *,
        rgbi_bars: Sequence[DailyBar] = (),
        alias: str = "",
        coupon_pct: float | None = None,
        duration_days: float | None = None,
        days_to_maturity: int | None = None,
    ) -> SwingCandidate | None: ...


def simulate_bond_swing_trade(
    cand: SwingCandidate,
    future_bars: Sequence[BondDailyBar],
    *,
    fee_bps: float = BOND_DEFAULT_FEE_BPS_TQOB,
    coupon_pct: float = 0.0,
) -> tuple[float, bool, float]:
    """Simulate a LONG-ONLY spot bond swing trade with coupon accrual and stop-priority tie-break.

    Returns ``(net_return_pct, tp1_hit, mfe_pct)``.
    """
    entry = float(cand.entry_mid or 0.0)
    if entry <= 0.0 or not future_bars:
        return 0.0, False, 0.0
    stop = float(cand.stop_price or 0.0)
    tp1 = float(cand.tp1_price or 0.0)
    tp2 = float(cand.tp2_price or 0.0)

    tp1_hit = False
    mfe_pct = 0.0
    exit_price = float(future_bars[-1].close)
    exit_ts = future_bars[-1].ts

    for bar in future_bars:
        bar_mfe = ((bar.high - entry) / entry) * 100.0
        if bar_mfe > mfe_pct:
            mfe_pct = bar_mfe

        active_stop = entry if tp1_hit else stop
        # Conservative tie-break: stop checked BEFORE targets inside the same daily bar.
        if active_stop > 0.0 and bar.low <= active_stop:
            exit_price = active_stop
            exit_ts = bar.ts
            break
        if tp2 > 0.0 and bar.high >= tp2:
            tp1_hit = True
            exit_price = tp2
            exit_ts = bar.ts
            break
        if not tp1_hit and tp1 > 0.0 and bar.high >= tp1:
            tp1_hit = True

    gross_price_pct = ((exit_price - entry) / entry) * 100.0
    held_days = max(0, (exit_ts.date() - cand.detected_at.date()).days)
    accrued_coupon_pct = (max(0.0, float(coupon_pct)) * held_days) / 365.0
    fee_pct = max(0.0, float(fee_bps)) / 100.0
    net_pct = gross_price_pct + accrued_coupon_pct - fee_pct
    return net_pct, tp1_hit, mfe_pct


_BOND_CORP_SPREAD_SIGNAL = "bond_corp_spread_z30_reclaim_long"
_BOND_CORP_VOLSHOCK_SIGNAL = "bond_corp_volshock_spread_absorb_long"
_RGBI_PROXY_DURATION_YEARS = 4.2
_FORBIDDEN_ALIAS_TOKENS: tuple[str, ...] = ("cny", "usd", "eur", "юан", "дол", "суб")


def _bond_daily_atr_pct(bars: Sequence[BondDailyBar], period: int = 14) -> float:
    start = max(1, len(bars) - period)
    trs: list[float] = []
    for idx in range(start, len(bars)):
        prev_c = bars[idx - 1].close
        bar = bars[idx]
        trs.append(max(bar.high - bar.low, abs(bar.high - prev_c), abs(bar.low - prev_c)))
    close = bars[-1].close
    return (sum(trs) / len(trs)) / close * 100.0 if trs and close > 0.0 else 0.5


def detect_bond_corp_spread_z30_reclaim_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB spread widening (RGBI-adjusted Z30 >= 1.5) with green reclaim.

    Validated in Bond Pattern Lab Iteration 2 (Track 2, 60/40 walk-forward, 2y MOEX ISS,
    fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    OOS n=51, WR=66.7%, avg=+0.464%, PF=3.07 across 10 months (bootstrap p=0.0063 vs ctrl).
    """
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 35 or not rgbi_bars:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon < 5.0:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    dur = last.duration_days if last.duration_days is not None else duration_days
    if dur is None or not (150.0 <= dur <= 950.0):
        return None
    if last.yield_close is None or not (10.0 <= last.yield_close <= 24.0):
        return None
    if last.value_rub < 10_000_000.0:
        return None
    if last.close <= 0.0 or last.close <= last.open:
        return None

    # Guard against offer / coupon-reset discontinuities.
    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    prev5_date = bars[-6].ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(prev5_date)
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    scale = 100.0 / _RGBI_PROXY_DURATION_YEARS
    gp_cur = last.yield_close + scale * math.log(rgbi_cur / 100.0)
    gp_hist: list[float] = []
    for bar in bars[-31:-1]:
        if bar.yield_close is None:
            continue
        rg_c = rgbi_by_date.get(bar.ts.date())
        if rg_c is None:
            continue
        gp_hist.append(bar.yield_close + scale * math.log(rg_c / 100.0))
    if len(gp_hist) < 24:
        return None

    mu = sum(gp_hist) / len(gp_hist)
    variance = sum((x - mu) ** 2 for x in gp_hist) / len(gp_hist)
    sd = math.sqrt(variance)
    if sd < 0.05:
        return None
    z30 = (gp_cur - mu) / sd
    if z30 < 1.5:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if z30 >= 2.0 else 4
    reasons = (
        f"Спред к RGBI (Z30={z30:.2f} ≥ +1.50)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн.",
        f"Зелёное закрытие при стабильном RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=ticker.strip().upper(),
        instrument_id=iid,
        signal_type=_BOND_CORP_SPREAD_SIGNAL,
        direction="long",
        entry_low=round(entry * 0.999, 4),
        entry_high=round(entry * 1.001, 4),
        entry_mid=round(entry, 4),
        stop_price=round(stop, 4),
        tp1_price=round(tp1, 4),
        tp2_price=round(tp2, 4),
        daily_atr_pct=round(atr_pct, 4),
        potential_pct=round(((tp2 - entry) / entry) * 100.0, 4),
        risk_reward=round((tp2 - entry) / max(1e-6, entry - stop), 4),
        confluence_score=score,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_volshock_spread_absorb_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB volume-shock absorption (>=2x 20d median) with RGBI-adjusted Z20 >= 1.0.

    Validated in Bond Pattern Lab Iteration 3 (Track 4, 60/40 walk-forward, 2y MOEX ISS,
    fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    all=76 (TR n=24 avg=+0.181%), OOS n=52, WR=69.2%, avg=+0.476%, PF=3.41 across 10 months
    (p=0.0030 vs same-regime ctrl; 46/52 non-overlapping with Z30 reclaim: +0.485%, PF=3.58).
    """
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 26 or not rgbi_bars:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon < 5.0:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    dur = last.duration_days if last.duration_days is not None else duration_days
    if dur is None or not (150.0 <= dur <= 950.0):
        return None
    if last.yield_close is None or not (10.0 <= last.yield_close <= 24.0):
        return None
    if last.value_rub < 10_000_000.0 or last.close <= 0.0:
        return None

    # Guard against offer / coupon-reset discontinuities.
    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    # Require intraday absorption (lower shadow >= 35% or green close) finishing in upper half.
    bar_rng = last.high - last.low
    if bar_rng <= 1e-6:
        return None
    close_pos = (last.close - last.low) / bar_rng
    lower_wick = (min(last.open, last.close) - last.low) / bar_rng
    is_green = last.close > last.open
    if close_pos < 0.50 or not (lower_wick >= 0.35 or is_green):
        return None

    # Require abnormal turnover >= 2.0x trailing 20-bar median (excluding current bar).
    hist_vals = [b.value_rub for b in bars[-21:-1] if b.value_rub > 0.0]
    if len(hist_vals) < 12:
        return None
    med_val20 = statistics.median(hist_vals)
    if med_val20 <= 0.0:
        return None
    val_ratio = last.value_rub / med_val20
    if val_ratio < 2.0:
        return None

    # Exact date-aligned RGBI 5-bar regime filter and 20-bar spread-proxy Z-score.
    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    scale = 100.0 / _RGBI_PROXY_DURATION_YEARS
    gp_cur = last.yield_close + scale * math.log(rgbi_cur / 100.0)
    gp_hist: list[float] = []
    for bar in bars[-21:-1]:
        if bar.yield_close is None:
            continue
        rg_c = rgbi_by_date.get(bar.ts.date())
        if rg_c is None:
            continue
        gp_hist.append(bar.yield_close + scale * math.log(rg_c / 100.0))
    if len(gp_hist) < 16:
        return None

    mu = sum(gp_hist) / len(gp_hist)
    variance = sum((x - mu) ** 2 for x in gp_hist) / len(gp_hist)
    sd = math.sqrt(variance)
    if sd < 0.05:
        return None
    z20 = (gp_cur - mu) / sd
    if z20 < 1.0:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if (val_ratio >= 2.5 and z20 >= 1.5) else 4
    reasons = (
        f"Всплеск оборота {val_ratio:.2f}× от 20д медианы с выкупом (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Расширение спреда к RGBI (Z20={z20:.2f} ≥ +1.00)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=ticker.strip().upper(),
        instrument_id=iid,
        signal_type=_BOND_CORP_VOLSHOCK_SIGNAL,
        direction="long",
        entry_low=round(entry * 0.999, 4),
        entry_high=round(entry * 1.001, 4),
        entry_mid=round(entry, 4),
        stop_price=round(stop, 4),
        tp1_price=round(tp1, 4),
        tp2_price=round(tp2, 4),
        daily_atr_pct=round(atr_pct, 4),
        potential_pct=round(((tp2 - entry) / entry) * 100.0, 4),
        risk_reward=round((tp2 - entry) / max(1e-6, entry - stop), 4),
        confluence_score=score,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


# Bond Pattern Lab registry (populated by autonomous nightly R&D iterations once OOS-gated).
BOND_LAB_DETECTORS: tuple[BondLabDetectorFn, ...] = (
    detect_bond_corp_spread_z30_reclaim_long,
    detect_bond_corp_volshock_spread_absorb_long,
)
BOND_LAB_SHADOW_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        _BOND_CORP_SPREAD_SIGNAL,
        _BOND_CORP_VOLSHOCK_SIGNAL,
    }
)
BOND_SIGNAL_LABELS_RU: dict[str, str] = {
    _BOND_CORP_SPREAD_SIGNAL: "Расширение спреда корп. облигации к ОФЗ (Z30 ≥ 1.5)",
    _BOND_CORP_VOLSHOCK_SIGNAL: "Объёмный пролив и выкуп корп. облигации (≥2×, Z20 ≥ 1.0)",
}


def detect_bond_lab_candidates(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
) -> tuple[SwingCandidate, ...]:
    """Run all registered Bond Pattern Lab detectors; strictly enforce LONG-ONLY."""
    if not BOND_LAB_DETECTORS or not bars:
        return ()
    seen: set[str] = set()
    out: list[SwingCandidate] = []
    for detector in BOND_LAB_DETECTORS:
        cand = detector(
            ticker,
            instrument_id,
            bars,
            rgbi_bars=rgbi_bars,
            alias=alias,
            coupon_pct=coupon_pct,
            duration_days=duration_days,
            days_to_maturity=days_to_maturity,
        )
        if cand is None:
            continue
        if str(cand.direction or "").strip().lower() != "long":
            continue
        if cand.signal_type in seen:
            continue
        seen.add(cand.signal_type)
        out.append(cand)
    return tuple(out)

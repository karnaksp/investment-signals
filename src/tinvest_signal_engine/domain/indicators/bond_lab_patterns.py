"""Pure stdlib Bond Pattern Lab module (LONG-ONLY, medium-term 5-20d MOEX TQOB/TQCB)."""

from __future__ import annotations

from dataclasses import dataclass
import math
import statistics
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import date, datetime

    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    OfzCurvePoint = tuple[str, float, float]
    OfzCurveByDate = Mapping[date, Sequence[OfzCurvePoint]]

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
        ofz_curve_by_date: OfzCurveByDate | None = None,
        ofz_coupons: Mapping[str, float] | None = None,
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
_BOND_CORP_GSPREAD_Z40_SIGNAL = "bond_corp_gspread_z40_reclaim_long"
_BOND_OFZ_NS_Z30_VOL_SIGNAL = "bond_ofz_ns_z30_vol_reclaim_long"
_BOND_CORP_HPW_NOISE_RELIEF_SIGNAL = "bond_corp_hpw_noise_relief_long"
_BOND_OFZ_EW6_FACTOR_S1100_SIGNAL = "bond_ofz_ew6_factor_s1100_long"
_BOND_CORP_EW5_FACTOR_SIGNAL = "bond_corp_ew5_factor_long"
_BOND_OFZ_HPW_NOISE_RELIEF_S1500_SIGNAL = "bond_ofz_hpw_noise_relief_s1500_long"
_BOND_CORP_GSPREAD_NS4_VOLSHOCK_SIGNAL = "bond_corp_gspread_ns4_volshock_long"
_RGBI_PROXY_DURATION_YEARS = 4.2
_OFZ_NS_TAU_YEARS = 1.8
_FORBIDDEN_ALIAS_TOKENS: tuple[str, ...] = ("cny", "usd", "eur", "юан", "дол", "суб")


def _solve_3x3(a: list[list[float]], b: list[float]) -> tuple[float, float, float] | None:
    """Solve a 3x3 linear system via Gaussian elimination with partial pivoting."""
    m = [row[:] + [rhs] for row, rhs in zip(a, b, strict=True)]
    for col in range(3):
        piv = max(range(col, 3), key=lambda r: abs(m[r][col]))
        if abs(m[piv][col]) < 1e-12:
            return None
        m[col], m[piv] = m[piv], m[col]
        div = m[col][col]
        for j in range(col, 4):
            m[col][j] /= div
        for r in range(3):
            if r == col:
                continue
            fac = m[r][col]
            for j in range(col, 4):
                m[r][j] -= fac * m[col][j]
    return m[0][3], m[1][3], m[2][3]


def _fit_nelson_siegel(
    pts: Sequence[tuple[float, float]],
    *,
    tau_years: float = _OFZ_NS_TAU_YEARS,
) -> tuple[float, float, float] | None:
    """Fit ridge-stabilized Nelson-Siegel yield curve factors (pure stdlib)."""
    if len(pts) < 6:
        return None
    xtx = [[0.0] * 3 for _ in range(3)]
    xty = [0.0, 0.0, 0.0]
    for dur_days, yld in pts:
        t = max(0.05, dur_days / 365.0)
        u = t / tau_years
        e = math.exp(-u)
        f1 = (1.0 - e) / u
        f2 = f1 - e
        x = (1.0, f1, f2)
        for r in range(3):
            xty[r] += x[r] * yld
            for c in range(3):
                xtx[r][c] += x[r] * x[c]
    xtx[1][1] += 1e-4
    xtx[2][2] += 1e-4
    return _solve_3x3(xtx, xty)


def _solve_nxn(a: list[list[float]], b: list[float]) -> list[float] | None:
    """Solve an NxN linear system via Gaussian elimination with partial pivoting."""
    n = len(b)
    m = [row[:] + [rhs] for row, rhs in zip(a, b, strict=True)]
    for col in range(n):
        piv = max(range(col, n), key=lambda r: abs(m[r][col]))
        if abs(m[piv][col]) < 1e-12:
            return None
        m[col], m[piv] = m[piv], m[col]
        div = m[col][col]
        for j in range(col, n + 1):
            m[col][j] /= div
        for r in range(n):
            if r == col:
                continue
            fac = m[r][col]
            for j in range(col, n + 1):
                m[r][j] -= fac * m[col][j]
    return [m[i][n] for i in range(n)]


def _fit_ns_coupon(
    pts: Sequence[tuple[float, float, float]],
    *,
    tau_years: float = _OFZ_NS_TAU_YEARS,
) -> tuple[float, float, float, float] | None:
    """Fit 4-parameter ridge-stabilized Nelson-Siegel + coupon model (pure stdlib).

    ``y = b0 + b1*f1(t) + b2*f2(t) + gamma*coupon_pct``; cuts SU26* curve RMSE from
    ~20.7 bps (3p NS) to ~14.8 bps by removing static coupon clientele distortion.
    """
    if len(pts) < 8:
        return None
    xtx = [[0.0] * 4 for _ in range(4)]
    xty = [0.0, 0.0, 0.0, 0.0]
    for dur_days, yld, cpn in pts:
        t = max(0.05, dur_days / 365.0)
        u = t / tau_years
        e = math.exp(-u)
        f1 = (1.0 - e) / u
        f2 = f1 - e
        x = (1.0, f1, f2, cpn)
        for r in range(4):
            xty[r] += x[r] * yld
            for c in range(4):
                xtx[r][c] += x[r] * x[c]
    xtx[1][1] += 1e-4
    xtx[2][2] += 1e-4
    xtx[3][3] += 1e-4
    sol = _solve_nxn(xtx, xty)
    if sol is None:
        return None
    return sol[0], sol[1], sol[2], sol[3]


def _eval_ns_coupon(
    beta: tuple[float, float, float, float],
    dur_days: float,
    coupon_pct: float,
    *,
    tau_years: float = _OFZ_NS_TAU_YEARS,
) -> float:
    t = max(0.05, dur_days / 365.0)
    u = t / tau_years
    e = math.exp(-u)
    f1 = (1.0 - e) / u
    f2 = f1 - e
    return beta[0] + beta[1] * f1 + beta[2] * f2 + beta[3] * coupon_pct


def _eval_nelson_siegel(
    beta: tuple[float, float, float],
    dur_days: float,
    *,
    tau_years: float = _OFZ_NS_TAU_YEARS,
) -> float:
    t = max(0.05, dur_days / 365.0)
    u = t / tau_years
    e = math.exp(-u)
    f1 = (1.0 - e) / u
    f2 = f1 - e
    return beta[0] + beta[1] * f1 + beta[2] * f2


def _interp_ofz_curve_yield(pts: Sequence[OfzCurvePoint] | None, dur_days: float) -> float | None:
    """Interpolate SU26* sovereign curve yield in log(duration_days)."""
    if not pts or len(pts) < 4 or dur_days <= 0.0:
        return None
    sorted_pts = sorted(pts, key=lambda x: x[1])
    if dur_days < sorted_pts[0][1] - 60.0 or dur_days > sorted_pts[-1][1] + 120.0:
        return None
    if dur_days <= sorted_pts[0][1]:
        return sorted_pts[0][2]
    if dur_days >= sorted_pts[-1][1]:
        return sorted_pts[-1][2]
    log_d = math.log(dur_days)
    for idx in range(len(sorted_pts) - 1):
        _, d0, y0 = sorted_pts[idx]
        _, d1, y1 = sorted_pts[idx + 1]
        if d0 <= dur_days <= d1:
            if abs(d1 - d0) < 1e-6:
                return 0.5 * (y0 + y1)
            w = (log_d - math.log(d0)) / (math.log(d1) - math.log(d0))
            return y0 + w * (y1 - y0)
    return None


def _compute_hpw_noise_bps(
    pts: Sequence[OfzCurvePoint] | None,
    *,
    tau_years: float = _OFZ_NS_TAU_YEARS,
) -> float | None:
    """Hu-Pan-Wang (2013) yield curve pricing noise RMSE in bps."""
    if not pts:
        return None
    ns_pts = [(dur, yld) for _, dur, yld in pts if dur >= 120.0 and 5.0 <= yld <= 30.0]
    beta = _fit_nelson_siegel(ns_pts, tau_years=tau_years)
    if beta is None:
        return None
    errs = [(yld - _eval_nelson_siegel(beta, dur, tau_years=tau_years)) ** 2 for dur, yld in ns_pts]
    return math.sqrt(sum(errs) / len(errs)) * 100.0


def _clamp3(value: float) -> float:
    return max(-3.0, min(3.0, value))


def _causal_hpw_noise_stats(
    ofz_curve_by_date: OfzCurveByDate,
    cur_date: date,
    *,
    tau_years: float = _OFZ_NS_TAU_YEARS,
) -> tuple[float, float, float] | None:
    """Strictly causal Hu-Pan-Wang curve noise stats ``(noise_cur, noise_z30, noise_chg5)``."""
    if cur_date not in ofz_curve_by_date:
        return None
    causal_dates = sorted(d for d in ofz_curve_by_date if d <= cur_date)
    if len(causal_dates) < 31 or causal_dates[-1] != cur_date:
        return None
    if _compute_hpw_noise_bps(ofz_curve_by_date.get(cur_date), tau_years=tau_years) is None:
        return None
    noise_hist: list[float] = []
    for dt in causal_dates[-36:]:
        nb = _compute_hpw_noise_bps(ofz_curve_by_date.get(dt), tau_years=tau_years)
        if nb is not None:
            noise_hist.append(nb)
    if len(noise_hist) < 31:
        return None
    noise_cur = noise_hist[-1]
    noise_prev5 = noise_hist[-6]
    win30 = noise_hist[-31:-1]
    mu = sum(win30) / len(win30)
    sd = math.sqrt(sum((x - mu) ** 2 for x in win30) / len(win30))
    if sd <= 0.2:
        return None
    return noise_cur, (noise_cur - mu) / sd, noise_cur - noise_prev5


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
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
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
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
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


def detect_bond_corp_gspread_z40_reclaim_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB exact SU26* G-spread widening (Z40 >= 1.5) with green reclaim.

    Validated in Bond Pattern Lab Iterations 2 & 4 (Track 2, 60/40 walk-forward, 2y MOEX ISS,
    fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned SU26* curve + RGBI):
    all=48 (TR n=10 avg=+0.193%), OOS n=38, WR=71.1%, avg=+0.570%, PF=4.63 across 10 months
    (disjoint p=0.0017; 16/38 non-overlapping with Z30 reclaim + VolShock: WR=93.8%, +0.777%).
    """
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 42 or not rgbi_bars or not ofz_curve_by_date:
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
    if last.value_rub < 10_000_000.0 or last.close <= 0.0 or last.close <= last.open:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    ofz_cur = _interp_ofz_curve_yield(ofz_curve_by_date.get(cur_date), dur)
    if ofz_cur is None:
        return None
    g_cur = last.yield_close - ofz_cur
    if not (0.5 <= g_cur <= 5.5):
        return None

    g_hist: list[float] = []
    for bar in bars[-41:-1]:
        if bar.yield_close is None or bar.duration_days is None:
            continue
        ofz_y = _interp_ofz_curve_yield(ofz_curve_by_date.get(bar.ts.date()), bar.duration_days)
        if ofz_y is None:
            continue
        g_hist.append(bar.yield_close - ofz_y)
    if len(g_hist) < 32:
        return None

    mu = sum(g_hist) / len(g_hist)
    variance = sum((x - mu) ** 2 for x in g_hist) / len(g_hist)
    sd = math.sqrt(variance)
    if sd < 0.05:
        return None
    z40 = (g_cur - mu) / sd
    if z40 < 1.5:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if z40 >= 2.0 else 4
    reasons = (
        f"Точный G-spread к SU26* ({g_cur * 100:.0f} б.п., Z40={z40:.2f} ≥ +1.50)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн.",
        f"Зелёное закрытие при стабильном RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=ticker.strip().upper(),
        instrument_id=iid,
        signal_type=_BOND_CORP_GSPREAD_Z40_SIGNAL,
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
        holding_window_ru="5–15 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_ofz_ns_z30_vol_reclaim_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
) -> SwingCandidate | None:
    """Detect short/mid SU26* OFZ cheap vs Nelson-Siegel curve (Z30 >= 1.2) on >=1.5x turnover.

    Validated in Bond Pattern Lab Iterations 3 & 4 (Track 3, 60/40 walk-forward, 2y MOEX ISS,
    fee_bps=15.0 + coupon NKD, next-open entry, exact date-aligned SU26* NS curve tau=1.8y):
    all=47 (TR n=19 avg=+0.753%), OOS n=28, WR=82.1%, avg=+0.505%, PF=9.33 across 9 months
    (10/10 plateau over z in [0.9..1.5] x vr in [1.3, 1.5], stress 35bps=+0.305% PF=3.66).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 35 or not rgbi_bars or not ofz_curve_by_date:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon <= 0.0:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    dur = last.duration_days if last.duration_days is not None else duration_days
    if dur is None or not (120.0 <= dur <= 1100.0):
        return None
    if last.yield_close is None or not (5.0 <= last.yield_close <= 30.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    is_green = last.close > last.open
    bar_rng = last.high - last.low
    lower_wick = (min(last.open, last.close) - last.low) / bar_rng if bar_rng > 1e-6 else 0.0
    if not (is_green or lower_wick >= 0.35):
        return None

    hist_vals = [b.value_rub for b in bars[-21:-1] if b.value_rub > 0.0]
    if len(hist_vals) < 12:
        return None
    med_val20 = statistics.median(hist_vals)
    if med_val20 <= 0.0:
        return None
    val_ratio = last.value_rub / med_val20
    if val_ratio < 1.5:
        return None

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    def _ns_residual(bar: BondDailyBar, bar_dur: float) -> float | None:
        if bar.yield_close is None or bar_dur < 100.0:
            return None
        pts = ofz_curve_by_date.get(bar.ts.date())
        if not pts:
            return None
        ns_pts = [(d_val, y_val) for _, d_val, y_val in pts if d_val >= 120.0 and 5.0 <= y_val <= 30.0]
        beta = _fit_nelson_siegel(ns_pts, tau_years=_OFZ_NS_TAU_YEARS)
        if beta is None:
            return None
        return bar.yield_close - _eval_nelson_siegel(beta, bar_dur, tau_years=_OFZ_NS_TAU_YEARS)

    ns_cur = _ns_residual(last, dur)
    if ns_cur is None:
        return None
    ns_hist: list[float] = []
    for bar in bars[-31:-1]:
        if bar.duration_days is None:
            continue
        res = _ns_residual(bar, bar.duration_days)
        if res is not None:
            ns_hist.append(res)
    if len(ns_hist) < 24:
        return None

    mu = sum(ns_hist) / len(ns_hist)
    variance = sum((x - mu) ** 2 for x in ns_hist) / len(ns_hist)
    sd = math.sqrt(variance)
    if sd < 0.02:
        return None
    z30 = (ns_cur - mu) / sd
    if z30 < 1.2:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if (z30 >= 1.5 and val_ratio >= 1.8) else 4
    reasons = (
        f"Дешевизна к кривой Nelson-Siegel SU26* (Z30={z30:.2f} ≥ +1.20, ост. {ns_cur * 100:+.0f} б.п.)",
        f"Оборот {val_ratio:.2f}× от 20д медианы с выкупом, дюрация {dur:.0f} дн.",
        f"Доходность {last.yield_close:.2f}%, RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_NS_Z30_VOL_SIGNAL,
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
        holding_window_ru="5–15 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_hpw_noise_relief_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB rebound as Hu-Pan-Wang (2013) OFZ curve noise relieves from elevated levels.

    Validated in Bond Pattern Lab Iteration 4 (Track 6, 60/40 walk-forward, 2y MOEX ISS,
    fee_bps=25.0 + coupon NKD, next-open entry, strictly trailing SU26* NS noise <= cur_date):
    all=128 (TR n=30 avg=+0.221%), OOS n=98, WR=68.4%, avg=+0.552%, PF=4.55 across 7 months
    (disjoint p=0.0005; 88/98 non-overlapping with Z30+VolShock+GspreadZ40; survives 45bps +0.352%).
    """
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 32 or not rgbi_bars or not ofz_curve_by_date:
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
    if last.value_rub < 10_000_000.0 or last.close <= 0.0 or last.close <= last.open:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    if cur_date not in ofz_curve_by_date:
        return None
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    noise_stats = _causal_hpw_noise_stats(
        ofz_curve_by_date, cur_date, tau_years=_OFZ_NS_TAU_YEARS
    )
    if noise_stats is None:
        return None
    noise_cur, noise_z30, noise_chg5 = noise_stats
    if noise_z30 < 0.0 or noise_chg5 >= 0.0:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if (noise_z30 >= 0.5 and noise_chg5 <= -1.0) else 4
    reasons = (
        f"Снижение шума кривой ОФЗ Hu-Pan-Wang ({noise_cur:.1f} б.п., 5д {noise_chg5:+.1f} б.п., Z30={noise_z30:+.2f})",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн.",
        f"Зелёное закрытие при стабильном RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=ticker.strip().upper(),
        instrument_id=iid,
        signal_type=_BOND_CORP_HPW_NOISE_RELIEF_SIGNAL,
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


def detect_bond_ofz_ew6_factor_s1100_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
) -> SwingCandidate | None:
    """Detect short/mid SU26* OFZ top equal-weight 6-factor composite (zero fitted weights, >= +0.60).

    Validated in Bond Pattern Lab Iteration 5 (Track 7, 1/N fixed-scale domain score,
    60/40 walk-forward, 2y MOEX ISS, fee_bps=15.0 + coupon NKD, next-open entry):
    all=62 (TR n=31 +0.307%), OOS n=31, WR=93.5%, avg=+0.599%, PF=30.93 across 9 months
    (5/5 strict monotonic staircase; 27/31 unique vs NS Z30 vol reclaim: WR=92.6%, +0.579%, p=0.0113).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 35 or not rgbi_bars or not ofz_curve_by_date:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon <= 0.0:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    dur = last.duration_days if last.duration_days is not None else duration_days
    if dur is None or not (120.0 <= dur <= 1100.0):
        return None
    if last.yield_close is None or not (5.0 <= last.yield_close <= 30.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0 or bars[-6].close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    hist_vals = [b.value_rub for b in bars[-21:-1] if b.value_rub > 0.0]
    if len(hist_vals) < 12:
        return None
    med_val20 = statistics.median(hist_vals)
    if med_val20 <= 0.0:
        return None
    val_ratio = last.value_rub / med_val20

    noise_stats = _causal_hpw_noise_stats(
        ofz_curve_by_date, cur_date, tau_years=_OFZ_NS_TAU_YEARS
    )
    if noise_stats is None:
        return None
    noise_cur, noise_z30, noise_chg5 = noise_stats

    def _ns_residual(bar: BondDailyBar, bar_dur: float) -> float | None:
        if bar.yield_close is None or bar_dur < 100.0:
            return None
        pts = ofz_curve_by_date.get(bar.ts.date())
        if not pts:
            return None
        ns_pts = [(d_val, y_val) for _, d_val, y_val in pts if d_val >= 120.0 and 5.0 <= y_val <= 30.0]
        beta = _fit_nelson_siegel(ns_pts, tau_years=_OFZ_NS_TAU_YEARS)
        if beta is None:
            return None
        return bar.yield_close - _eval_nelson_siegel(beta, bar_dur, tau_years=_OFZ_NS_TAU_YEARS)

    ns_cur = _ns_residual(last, dur)
    if ns_cur is None:
        return None
    ns_hist: list[float] = []
    for bar in bars[-31:-1]:
        if bar.duration_days is None:
            continue
        res = _ns_residual(bar, bar.duration_days)
        if res is not None:
            ns_hist.append(res)
    if len(ns_hist) < 24:
        return None
    ns_mu = sum(ns_hist) / len(ns_hist)
    ns_sd = math.sqrt(sum((x - ns_mu) ** 2 for x in ns_hist) / len(ns_hist))
    if ns_sd < 0.02:
        return None
    ns_z30 = (ns_cur - ns_mu) / ns_sd

    bar_rng = last.high - last.low
    close_pos = (last.close - last.low) / bar_rng if bar_rng > 1e-6 else 0.5
    ret5 = ((last.close / bars[-6].close) - 1.0) * 100.0

    ew6 = (
        _clamp3(ns_z30)
        + _clamp3(noise_z30)
        + _clamp3(-noise_chg5 / 2.0)
        + _clamp3(math.log(max(0.2, min(val_ratio, 8.0))) / 0.7)
        + _clamp3((close_pos - 0.5) / 0.35)
        + _clamp3(-ret5 / 0.6)
    ) / 6.0
    if ew6 < 0.6:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if ew6 >= 0.8 else 4
    reasons = (
        f"Равновесный 6-факторный скор SU26* ({ew6:+.2f} ≥ +0.60): деш. NS Z30={ns_z30:+.2f}",
        f"Шум кривой ОФЗ HPW {noise_cur:.1f} б.п. (Z30={noise_z30:+.2f}, Δ5д {noise_chg5:+.1f} б.п.)",
        f"Оборот {val_ratio:.2f}×, откат 5д {ret5:+.2f}%, закр. {close_pos * 100:.0f}%, RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_EW6_FACTOR_S1100_SIGNAL,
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
        holding_window_ru="5–15 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_ew5_factor_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB top equal-weight 5-factor composite (HPW+vol+absorb+pullback, >= +0.60).

    Validated in Bond Pattern Lab Iteration 5 (Track 7, zero fitted weights, 1/N fixed-scale score,
    60/40 walk-forward, 2y MOEX ISS, fee_bps=25.0 + coupon NKD, next-open entry):
    all=157 (TR n=51 +0.286%), OOS n=106, WR=64.2%, avg=+0.416%, PF=2.87 across 9 months
    (6/6 strict monotonic staircase; 74/106 unique vs 4 active TQCB detectors: +0.258%, PF=1.86, p=0.0490).
    """
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 32 or not rgbi_bars or not ofz_curve_by_date:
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
    if last.value_rub < 10_000_000.0 or last.close <= 0.0 or bars[-6].close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    hist_vals = [b.value_rub for b in bars[-21:-1] if b.value_rub > 0.0]
    if len(hist_vals) < 12:
        return None
    med_val20 = statistics.median(hist_vals)
    if med_val20 <= 0.0:
        return None
    val_ratio = last.value_rub / med_val20

    noise_stats = _causal_hpw_noise_stats(
        ofz_curve_by_date, cur_date, tau_years=_OFZ_NS_TAU_YEARS
    )
    if noise_stats is None:
        return None
    noise_cur, noise_z30, noise_chg5 = noise_stats

    bar_rng = last.high - last.low
    close_pos = (last.close - last.low) / bar_rng if bar_rng > 1e-6 else 0.5
    ret5 = ((last.close / bars[-6].close) - 1.0) * 100.0

    ew5 = (
        _clamp3(noise_z30)
        + _clamp3(-noise_chg5 / 2.0)
        + _clamp3(math.log(max(0.2, min(val_ratio, 8.0))) / 0.7)
        + _clamp3((close_pos - 0.5) / 0.35)
        + _clamp3(-ret5 / 0.6)
    ) / 5.0
    if ew5 < 0.6:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if ew5 >= 0.8 else 4
    reasons = (
        f"Равновесный 5-факторный скор TQCB ({ew5:+.2f} ≥ +0.60)",
        f"Шум кривой ОФЗ HPW {noise_cur:.1f} б.п. (Z30={noise_z30:+.2f}, Δ5д {noise_chg5:+.1f} б.п.)",
        f"Оборот {val_ratio:.2f}×, откат 5д {ret5:+.2f}%, закр. {close_pos * 100:.0f}%, RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=ticker.strip().upper(),
        instrument_id=iid,
        signal_type=_BOND_CORP_EW5_FACTOR_SIGNAL,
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


def detect_bond_ofz_hpw_noise_relief_s1500_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
) -> SwingCandidate | None:
    """Detect short/belly SU26* OFZ rebound as Hu-Pan-Wang (2013) curve noise relieves.

    Validated in Bond Pattern Lab Iteration 6 (Track 6 / Track 3, dur 120-1500d, h=20,
    60/40 walk-forward, 2y MOEX ISS, fee_bps=15.0 + coupon NKD, next-open entry,
    strictly causal SU26* NS noise <= cur_date):
    all=73 (TR n=34 +0.585%, WR=64.7%), OOS n=39, WR=84.6%, avg=+0.674%, PF=11.55 across 7 months
    (dur 120-1100: n=26 +0.741% PF=150.34; dur 1100-1500 belly: n=13 +0.541% PF=3.97;
    p_iid=0.0007, p_date_cluster=0.0100; 32/39 unique vs NSV+EW6: +0.681%, PF=10.22;
    survives stress 45bps +0.374%, drop-top2-dates +0.584%, LIVE_TOP40 identical).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 32 or not rgbi_bars or not ofz_curve_by_date:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon <= 0.0:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    dur = last.duration_days if last.duration_days is not None else duration_days
    if dur is None or not (120.0 <= dur <= 1500.0):
        return None
    if last.yield_close is None or not (5.0 <= last.yield_close <= 30.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0 or last.close <= last.open:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    if cur_date not in ofz_curve_by_date:
        return None
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    noise_stats = _causal_hpw_noise_stats(
        ofz_curve_by_date, cur_date, tau_years=_OFZ_NS_TAU_YEARS
    )
    if noise_stats is None:
        return None
    noise_cur, noise_z30, noise_chg5 = noise_stats
    if noise_z30 < 0.0 or noise_chg5 >= 0.0:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if (noise_z30 >= 0.5 and noise_chg5 <= -1.0) else 4
    reasons = (
        f"Разгрузка шума кривой ОФЗ Hu-Pan-Wang ({noise_cur:.1f} б.п., 5д {noise_chg5:+.1f} б.п., Z30={noise_z30:+.2f})",
        f"Короткое/среднее тело SU26*: доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн.",
        f"Зелёное закрытие при стабильном RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_HPW_NOISE_RELIEF_S1500_SIGNAL,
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


def detect_bond_corp_gspread_ns4_volshock_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] = (),
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB volume-shock absorption (>=2x) with 4p NS+Coupon G-spread Z20 >= 1.0.

    Validated in Bond Pattern Lab Iteration 7 (Tracks 2+4, 4-param SU26* NS+Coupon curve
    RMSE 20.69->14.82 bps, 60/40 walk-forward, 2y MOEX ISS, fee_bps=25.0 + coupon NKD):
    all=58 (TR n=16 +0.119%), OOS n=42, WR=66.7%, avg=+0.408%, PF=3.87 across 9 months
    (p_iid=0.0210, p_blk=0.0270; 26/32 plateau; 4/4 tau; LIVE_TOP40 identical;
    corr=+0.43 vs HPW@TQCB, 36/42 non-HPW +0.365%; 17/42 non-VOL WR=76.5% +0.429% PF=3.87).
    """
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 26 or not rgbi_bars or not ofz_curve_by_date or not ofz_coupons:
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

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    bar_rng = last.high - last.low
    if bar_rng <= 1e-6:
        return None
    close_pos = (last.close - last.low) / bar_rng
    lower_wick = (min(last.open, last.close) - last.low) / bar_rng
    is_green = last.close > last.open
    if close_pos < 0.50 or not (lower_wick >= 0.35 or is_green):
        return None

    hist_vals = [b.value_rub for b in bars[-21:-1] if b.value_rub > 0.0]
    if len(hist_vals) < 12:
        return None
    med_val20 = statistics.median(hist_vals)
    if med_val20 <= 0.0:
        return None
    val_ratio = last.value_rub / med_val20
    if val_ratio < 2.0:
        return None

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    def _ns4_gspread(bar: BondDailyBar, bar_dur: float) -> float | None:
        if bar.yield_close is None or bar_dur <= 0.0:
            return None
        pts = ofz_curve_by_date.get(bar.ts.date())
        if not pts:
            return None
        pts4 = [
            (d_val, y_val, float(ofz_coupons[pt_tk]))
            for pt_tk, d_val, y_val in pts
            if d_val >= 120.0 and 5.0 <= y_val <= 30.0 and pt_tk in ofz_coupons
        ]
        beta4 = _fit_ns_coupon(pts4, tau_years=_OFZ_NS_TAU_YEARS)
        if beta4 is None:
            return None
        bar_cpn = bar.coupon_pct if bar.coupon_pct is not None else eff_coupon
        ofz_y = _eval_ns_coupon(beta4, bar_dur, float(bar_cpn), tau_years=_OFZ_NS_TAU_YEARS)
        return bar.yield_close - ofz_y

    g_cur = _ns4_gspread(last, dur)
    if g_cur is None or not (0.5 <= g_cur <= 5.5):
        return None

    g_hist: list[float] = []
    for bar in bars[-21:-1]:
        if bar.duration_days is None:
            continue
        gv = _ns4_gspread(bar, bar.duration_days)
        if gv is not None:
            g_hist.append(gv)
    if len(g_hist) < 16:
        return None

    mu = sum(g_hist) / len(g_hist)
    variance = sum((x - mu) ** 2 for x in g_hist) / len(g_hist)
    sd = math.sqrt(variance)
    if sd < 0.05:
        return None
    z20 = (g_cur - mu) / sd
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
        f"Всплеск оборота {val_ratio:.2f}× с выкупом (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"G-spread к 4p NS+Coupon кривой SU26* ({g_cur * 100:.0f} б.п., Z20={z20:.2f} ≥ +1.00)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=ticker.strip().upper(),
        instrument_id=iid,
        signal_type=_BOND_CORP_GSPREAD_NS4_VOLSHOCK_SIGNAL,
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
    detect_bond_corp_gspread_z40_reclaim_long,
    detect_bond_ofz_ns_z30_vol_reclaim_long,
    detect_bond_corp_hpw_noise_relief_long,
    detect_bond_ofz_ew6_factor_s1100_long,
    detect_bond_corp_ew5_factor_long,
    detect_bond_ofz_hpw_noise_relief_s1500_long,
    detect_bond_corp_gspread_ns4_volshock_long,
)
BOND_LAB_SHADOW_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        _BOND_CORP_SPREAD_SIGNAL,
        _BOND_CORP_VOLSHOCK_SIGNAL,
        _BOND_CORP_GSPREAD_Z40_SIGNAL,
        _BOND_OFZ_NS_Z30_VOL_SIGNAL,
        _BOND_CORP_HPW_NOISE_RELIEF_SIGNAL,
        _BOND_OFZ_EW6_FACTOR_S1100_SIGNAL,
        _BOND_CORP_EW5_FACTOR_SIGNAL,
        _BOND_OFZ_HPW_NOISE_RELIEF_S1500_SIGNAL,
        _BOND_CORP_GSPREAD_NS4_VOLSHOCK_SIGNAL,
    }
)
BOND_SIGNAL_LABELS_RU: dict[str, str] = {
    _BOND_CORP_SPREAD_SIGNAL: "Расширение спреда корп. облигации к ОФЗ (Z30 ≥ 1.5)",
    _BOND_CORP_VOLSHOCK_SIGNAL: "Объёмный пролив и выкуп корп. облигации (≥2×, Z20 ≥ 1.0)",
    _BOND_CORP_GSPREAD_Z40_SIGNAL: "Точный G-spread корп. облигации к кривой SU26* (Z40 ≥ 1.5)",
    _BOND_OFZ_NS_Z30_VOL_SIGNAL: "Дешевизна ОФЗ к кривой Nelson-Siegel на объёме (Z30 ≥ 1.2)",
    _BOND_CORP_HPW_NOISE_RELIEF_SIGNAL: "Разгрузка шума кривой ОФЗ Hu-Pan-Wang (Z30 ≥ 0, Δ5д < 0)",
    _BOND_OFZ_EW6_FACTOR_S1100_SIGNAL: "Равновесный 6-факторный скор коротких/средних ОФЗ SU26* (≥ +0.60)",
    _BOND_CORP_EW5_FACTOR_SIGNAL: "Равновесный 5-факторный скор корп. облигации (HPW+объём+откат, ≥ +0.60)",
    _BOND_OFZ_HPW_NOISE_RELIEF_S1500_SIGNAL: "Разгрузка шума кривой ОФЗ HPW (SU26*, дюрация 120–1500 дн.)",
    _BOND_CORP_GSPREAD_NS4_VOLSHOCK_SIGNAL: "Объёмный выкуп корп. облигации с G-spread 4p NS+Coupon (≥2×, Z20 ≥ 1.0)",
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
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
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
            ofz_curve_by_date=ofz_curve_by_date,
            ofz_coupons=ofz_coupons,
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

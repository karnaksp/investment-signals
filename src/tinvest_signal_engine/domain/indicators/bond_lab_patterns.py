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
    PeerG4ByDate = Mapping[date, Mapping[str, tuple[str, float]]]
    PeerCmom60ByDate = Mapping[date, Mapping[str, tuple[str, float]]]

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
    num_trades: int = 0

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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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
_BOND_CORP_IDIO_G_VOLSHOCK_SIGNAL = "bond_corp_idio_g_volshock_long"
_BOND_OFZ_KINK_Z30_VOL_SIGNAL = "bond_ofz_kink_z30_vol_reclaim_long"
_BOND_CORP_BLOCK_ABSORB_SIGNAL = "bond_corp_block_absorb_long"
_BOND_OFZ_COMP_BLOCK_ABSORB_SIGNAL = "bond_ofz_comp_block_absorb_long"
_BOND_CORP_UPDN_ASYM_ABSORB_SIGNAL = "bond_corp_updn_asym_absorb_long"
_BOND_OFZ_INTRADAY_MINUS_GAP_S1100_SIGNAL = "bond_ofz_intraday_minus_gap_s1100_long"
_BOND_OFZ_TKT_MED_ASYM_S1100_SIGNAL = "bond_ofz_tkt_med_asym_s1100_long"
_BOND_CORP_QUIET_RANGE_ABSORB_SIGNAL = "bond_corp_quiet_range_absorb_long"
_BOND_OFZ_SALIENCE_RGBI_S1100_SIGNAL = "bond_ofz_salience_rgbi_s1100_long"
_BOND_CORP_GSPREAD_AC1_ABSORB_SIGNAL = "bond_corp_gspread_ac1_absorb_long"
_BOND_CORP_LAMBDA_ASYM_ABSORB_SIGNAL = "bond_corp_lambda_asym_absorb_long"
_BOND_OFZ_CGW_VOL_CONT_S1100_SIGNAL = "bond_ofz_cgw_vol_cont_s1100_long"
_BOND_CORP_GSPREAD_WIDEN_VOL_SIGNAL = "bond_corp_gspread_widen_vol_long"
_BOND_OFZ_RET_VOL_CORR_S1100_SIGNAL = "bond_ofz_ret_vol_corr_s1100_long"
_BOND_OFZ_LOW_BETA_RGBI_S1100_SIGNAL = "bond_ofz_low_beta_rgbi_s1100_long"
_BOND_CORP_HY_CMOM60_ABSORB_SIGNAL = "bond_corp_hy_cmom60_absorb_long"
_BOND_CORP_CMOM60_GSPREAD_PULLBACK_SIGNAL = "bond_corp_cmom60_gspread_pullback_long"
_BOND_CORP_GAP_SHARE_SIGNAL = "bond_corp_gap_share_long"
_BOND_OFZ_LSC_DYRES10_S1100_SIGNAL = "bond_ofz_lsc_dyres10_s1100_long"
_BOND_CORP_AR_COMP_ABSORB_SIGNAL = "bond_corp_abdi_ranaldo_comp_absorb_long"
_BOND_CORP_CMF20_EXHAUST_SIGNAL = "bond_corp_cmf20_exhaust_long"
_BOND_CORP_RSJ15_EX_RGBI_SIGNAL = "bond_corp_rsj15_ex_rgbi_long"
_BOND_OFZ_RSJ20_EX_RGBI_S1100_SIGNAL = "bond_ofz_rsj20_ex_rgbi_s1100_long"
_BOND_CORP_EX_UI15_ABSORB_SIGNAL = "bond_corp_ex_ui15_absorb_long"
_BOND_OFZ_COSKEW40_RGBI_S1100_SIGNAL = "bond_ofz_coskew40_rgbi_s1100_long"
_BOND_CORP_DG4_DECEL_ABSORB_SIGNAL = "bond_corp_dg4_decel_absorb_long"
_BOND_CORP_DUR_LAG10_RGBI_ABSORB_SIGNAL = "bond_corp_dur_lag10_rgbi_absorb_long"
_BOND_CORP_EX_SFLOW20_SIGNAL = "bond_corp_ex_sflow20_long"
_BOND_OFZ_CURVE_SKEW_S1100_SIGNAL = "bond_ofz_curve_skew_s1100_long"
_BOND_CORP_HV_DUR_LAG10_ABSORB_SIGNAL = "bond_corp_hv_dur_lag10_absorb_long"
_BOND_OFZ_HV_DUR_LAG10_S1100_SIGNAL = "bond_ofz_hv_dur_lag10_s1100_long"
_BOND_OFZ_EX_UI15_ABSORB_S1100_SIGNAL = "bond_ofz_ex_ui15_absorb_s1100_long"
_BOND_CORP_EW5_ORTH_SIGNAL = "bond_corp_ew5_orth_long"
_BOND_CORP_G4_VR5_ABSORB_SIGNAL = "bond_corp_g4_vr5_absorb_long"
_BOND_CORP_CS_TIGHT_Z5_ABSORB_SIGNAL = "bond_corp_cs_tight_z5_absorb_long"
_BOND_CORP_EG4_VR5_ABSORB_SIGNAL = "bond_corp_eg4_vr5_absorb_long"
_BOND_CORP_ER_BODY20_ABSORB_SIGNAL = "bond_corp_er_body20_absorb_long"
_BOND_OFZ_NS4_CHEAP_ABSORB_S1100_SIGNAL = "bond_ofz_ns4_cheap_absorb_s1100_long"
_BOND_CORP_TKT_DN_ASYM_ABSORB_SIGNAL = "bond_corp_tkt_dn_asym_absorb_long"
_BOND_CORP_VC_BUYFRAC_SHIFT_ABSORB_SIGNAL = "bond_corp_vc_buyfrac_shift_absorb_long"
_BOND_CORP_OFZ_WINGS_BELLY_Z30_ABSORB_SIGNAL = "bond_corp_ofz_wings_belly_z30_absorb_long"
_BOND_CORP_VMT_BF_SHIFT_ABSORB_SIGNAL = "bond_corp_vmt_bf_shift_absorb_long"
_BOND_CORP_OFZ_WVB4_CHG10_ABSORB_SIGNAL = "bond_corp_ofz_wvb4_chg10_absorb_long"
_BOND_CORP_OFZ_CURVE_SKEW_ABSORB_SIGNAL = "bond_corp_ofz_curve_skew_absorb_long"
_BOND_OFZ_DMOD_RET15_RANK_S1100_SIGNAL = "bond_ofz_dmod_ret15_rank_s1100_long"
_BOND_CORP_CMOM60_SKEW_Z30_ABSORB_SIGNAL = "bond_corp_cmom60_skew_z30_absorb_long"
_BOND_CORP_CMOM60_LSKEW_Z20_ABSORB_SIGNAL = "bond_corp_cmom60_lskew_z20_absorb_long"
_BOND_CORP_OFZ_DMOD15_LSCALE_Z20_ABSORB_SIGNAL = "bond_corp_ofz_dmod15_lscale_z20_absorb_long"
_BOND_CORP_OFZ_DMOD15_DW_EW_Z20_ABSORB_SIGNAL = "bond_corp_ofz_dmod15_dw_ew_z20_absorb_long"
_BOND_OFZ_DMOD15_LG_FR_Z40_S1100_SIGNAL = "bond_ofz_dmod15_lg_fr_z40_s1100_long"
_BOND_CORP_SAME_ISSUER_G4_GAP_ABSORB_SIGNAL = "bond_corp_same_issuer_g4_gap_absorb_long"
_BOND_CORP_SAME_ISSUER_CMOM60_DISP_ABSORB_SIGNAL = "bond_corp_same_issuer_cmom60_disp_absorb_long"
_BOND_CORP_TKT_CV20_ABSORB_SIGNAL = "bond_corp_tkt_cv20_absorb_long"
_BOND_CORP_TKT_DN_DISP20_SIGNAL = "bond_corp_tkt_dn_disp20_long"
_BOND_CORP_G4_Z_MAD60_ABSORB_SIGNAL = "bond_corp_g4_z_mad60_absorb_long"
_BOND_CORP_G4_AROON_HI60_ABSORB_SIGNAL = "bond_corp_g4_aroon_hi60_absorb_long"
_BOND_OFZ_NS4_VWAS_DEV20_S1100_SIGNAL = "bond_ofz_ns4_vwas_dev20_s1100_long"
_CS_K = 3.0 - 2.0 * math.sqrt(2.0)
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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


_ISSUER_PREFIX_MAP: tuple[tuple[str, str], ...] = (
    ("ржд", "RZD"),
    ("гтлк", "GTLK"),
    ("сбер", "SBER"),
    ("сбсекр", "SBSEC"),
    ("сбсекьюр", "SBSEC"),
    ("сбавто", "SBSEC"),
    ("атомэн", "ATOM"),
    ("систем", "AFKS"),
    ("селигдар", "SELG"),
    ("тб-", "TBANK_ABS"),
    ("фпк", "FPK"),
    ("россе", "ROSSETI"),
    ("ростел", "RTKM"),
    ("магнит", "MGNT"),
    ("полюс", "PLZL"),
    ("камаз", "KAMAZ"),
    ("позитив", "POSI"),
    ("фосагро", "PHOR"),
    ("почта", "POCHTA"),
    ("стм", "STM"),
    ("втб", "VTB"),
    ("делпорт", "DELO"),
    ("алффб", "ALFA_ABS"),
    ("пкб", "PKB"),
    ("афбанк", "AFBANK"),
    ("а7", "A7"),
    ("самаробл", "SAMARA"),
    ("газпр", "GAZPR"),
    ("совком", "SOVCOM"),
    ("икс5", "X5"),
    ("х5", "X5"),
    ("мтс", "MTS"),
    ("евраз", "EVRAZ"),
    ("нориль", "GMKN"),
    ("норник", "GMKN"),
    ("яндекс", "YDEX"),
    ("русал", "RUAL"),
)


def _bond_issuer_key(alias: str, ticker: str) -> str:
    """Pure-stdlib Russian corporate issuer grouping key for leave-one-issuer-out peer medians."""
    s = (alias or "").lower()
    for tag, grp in _ISSUER_PREFIX_MAP:
        if tag in s:
            return grp
    return (ticker or "").strip().upper()[:8]


def _local_butterfly_kink(pts: Sequence[OfzCurvePoint] | None, ticker: str) -> float | None:
    """Compute tau-free local 3-bond linear butterfly kink in log(duration) for an SU26* bond."""
    if not pts or len(pts) < 3:
        return None
    spts = sorted(
        ((tk, dur, yld) for tk, dur, yld in pts if dur >= 120.0 and 5.0 <= yld <= 30.0),
        key=lambda x: x[1],
    )
    tk_u = ticker.strip().upper()
    for idx in range(1, len(spts) - 1):
        _, dl, yl = spts[idx - 1]
        tk_m, dm, ym = spts[idx]
        _, dr, yr = spts[idx + 1]
        if tk_m.strip().upper() != tk_u:
            continue
        if 80.0 <= (dr - dl) <= 1600.0 and dl < dm < dr:
            w = (math.log(dm) - math.log(dl)) / (math.log(dr) - math.log(dl))
            return ym - (yl + w * (yr - yl))
    return None


def detect_bond_corp_idio_g_volshock_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB peer-relative 4p NS+Coupon G-spread spike (Z30>=1.0) on volume absorb (>=1.8x).

    Validated in Bond Pattern Lab Iteration 8 (Tracks 2+4, Houweling-van Zundert 2017
    leave-one-issuer-out residual spread, min_peers=6, g in [0.5, 5.5], fee_bps=25.0 + NKD, h=20):
    research (no g_own clip) all=92 (TR n=19 +0.231%), OOS n=73, WR=76.7%, avg=+0.508%, PF=3.88
    (p_iid=0.0010, p_blk=0.0020; corr=+0.265 vs HPW@TQCB; PORT9->10 Sh 3.02->3.16, Ca 5.55->5.80);
    prod parity (g_own in [0.5, 5.5]) all=60 (TR n=13 +0.511%, WR=61.5%), OOS n=47, WR=80.8%,
    avg=+0.656%, PF=7.22, 10 months, maxT=0.106, H1=+0.882%/H2=+0.439%, stress 35/45bps=+0.556%/+0.456%,
    drop-top5=+0.499%, 22/47 unique vs all 6 prior TQCB (+0.736%); LIVE TOP40 TQCB: OOS n=10 WR=70.0% +0.676% PF=3.82.
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 26 or not rgbi_bars or not peer_g4_by_date:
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
    if val_ratio < 1.8:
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

    own_iss = _bond_issuer_key(alias, tk)

    def _idio_g(dt: date) -> float | None:
        day_map = peer_g4_by_date.get(dt)
        if not day_map:
            return None
        own_entry = day_map.get(tk)
        if own_entry is None:
            return None
        g_own = float(own_entry[1])
        if not (0.5 <= g_own <= 5.5):
            return None
        others = [
            float(pg)
            for ptk, (piss, pg) in day_map.items()
            if ptk.strip().upper() != tk and piss != own_iss and 0.5 <= float(pg) <= 5.5
        ]
        if len(others) < 6:
            return None
        return g_own - statistics.median(others)

    idio_cur = _idio_g(cur_date)
    if idio_cur is None:
        return None

    idio_hist: list[float] = []
    for bar in bars[-31:-1]:
        val = _idio_g(bar.ts.date())
        if val is not None:
            idio_hist.append(val)
    if len(idio_hist) < 20:
        return None

    mu = sum(idio_hist) / len(idio_hist)
    sd = math.sqrt(sum((x - mu) ** 2 for x in idio_hist) / len(idio_hist))
    if sd < 0.04:
        return None
    z30 = (idio_cur - mu) / sd
    if z30 < 1.0:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if (val_ratio >= 2.2 and z30 >= 1.4) else 4
    reasons = (
        f"Идиосинкразический G-spread vs сверстников ({idio_cur * 100:+.0f} б.п., Z30={z30:.2f} ≥ +1.00)",
        f"Всплеск оборота {val_ratio:.2f}× с выкупом (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_IDIO_G_VOLSHOCK_SIGNAL,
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


def detect_bond_ofz_kink_z30_vol_reclaim_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect tau-free local 3-bond butterfly kink cheapness (Z30>=1.2) on SU26* with >=1.5x turnover.

    Validated in Bond Pattern Lab Iteration 8 (Track 3, dur 120-1500d, h=15, zero curve parameters,
    60/40 walk-forward, 2y MOEX ISS, fee_bps=15.0 + coupon NKD, next-open entry):
    all=53 (TR n=26 +0.331%), OOS n=27, WR=77.8%, avg=+0.438%, PF=4.64 across 10 months
    (20/20 plateau; 5/5 2x2+OPP proof; H1=+0.475%/H2=+0.404%; span 1000..2500 identical;
    16/27 unique vs NSV+EW6+OB8: +0.351% PF=2.72; LIVE_TOP40 identical; days=260 +0.289% PF=3.04;
    dur 1100-1500: n=8 +0.733% PF=30.83 vs ctrl +0.001%).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 26 or not rgbi_bars or not ofz_curve_by_date:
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
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    bar_rng = last.high - last.low
    if bar_rng <= 1e-6:
        return None
    lower_wick = (min(last.open, last.close) - last.low) / bar_rng
    is_green = last.close > last.open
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

    kink_cur = _local_butterfly_kink(ofz_curve_by_date.get(cur_date), tk)
    if kink_cur is None:
        return None

    kink_hist: list[float] = []
    for bar in bars[-31:-1]:
        kv = _local_butterfly_kink(ofz_curve_by_date.get(bar.ts.date()), tk)
        if kv is not None:
            kink_hist.append(kv)
    if len(kink_hist) < 20:
        return None

    mu = sum(kink_hist) / len(kink_hist)
    sd = math.sqrt(sum((x - mu) ** 2 for x in kink_hist) / len(kink_hist))
    if sd < 0.02:
        return None
    z30 = (kink_cur - mu) / sd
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
        f"Локальный излом бабочки SU26* ({kink_cur * 100:+.1f} б.п., Z30={z30:.2f} ≥ +1.20)",
        f"Всплеск оборота {val_ratio:.2f}× с выкупом (ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_KINK_Z30_VOL_SIGNAL,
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


def detect_bond_corp_block_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB institutional block-trade shock absorption (>=2x value & >=2x avg ticket).

    Validated in Bond Pattern Lab Iteration 9 (Track 4 microstructure, Duffie 2010 / Saar 2001,
    NO curve/spread Z-score dependency, lookahead-free ALL66 TQCB including 2026 distressed bonds,
    value_rub >= 40M, yield in [10, 20], h=20, fee_bps=25.0 + coupon NKD, next-open entry):
    all=250 (TR n=68 +0.224%), OOS n=182, WR=68.1%, avg=+0.467%, PF=3.39 across 10 months
    (maxT=0.09, maxI=0.28, t2d=0.05, H1=+0.483%/H2=+0.457%; 16/16 plateau; 6/6 yld_max plateau;
    p_iid=0.0020/p_blk=0.0025 vs disjoint ctrl, p_iid=0.0035/p_blk=0.0040 vs same-VR low-ticket ctrl;
    stress 35/45bps=+0.367%/+0.267%, drop-top5=+0.412%, worst LOO RZD=+0.416%, worst LOMO=+0.400%;
    60/40bt TE=+0.488% PF=3.60, days260=+0.411% PF=2.86, next_close=+0.515%, sec8=+0.403%;
    75/182 unique vs all 7 prior TQCB (+0.342%); improves PORT11->12 eq & invATR Sharpe).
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0 or last.num_trades <= 0:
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
    hist_avg_trades = [
        b.value_rub / b.num_trades
        for b in bars[-21:-1]
        if b.value_rub > 0.0 and b.num_trades > 0
    ]
    if len(hist_vals) < 12 or len(hist_avg_trades) < 12:
        return None
    med_val20 = statistics.median(hist_vals)
    med_avg_trade20 = statistics.median(hist_avg_trades)
    if med_val20 <= 0.0 or med_avg_trade20 <= 0.0:
        return None
    val_ratio = last.value_rub / med_val20
    avg_trade_cur = last.value_rub / last.num_trades
    avg_trade_ratio = avg_trade_cur / med_avg_trade20
    if val_ratio < 2.0 or avg_trade_ratio < 2.0:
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

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if (val_ratio >= 2.5 and avg_trade_ratio >= 2.5) else 4
    reasons = (
        f"Институц. блок-сделки: оборот {val_ratio:.2f}×, ср. чек {avg_trade_ratio:.2f}× ({avg_trade_cur / 1e6:.2f} млн ₽/сд.)",
        f"Поглощение (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%, оборот {last.value_rub / 1e6:.0f} млн ₽)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=ticker.strip().upper(),
        instrument_id=iid,
        signal_type=_BOND_CORP_BLOCK_ABSORB_SIGNAL,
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


def detect_bond_ofz_comp_block_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ quiet range compression (5/20 <= 0.75) with institutional block ticket (>=1.5x).

    Validated in Bond Pattern Lab Iteration 10 (Track 4 microstructure, 2y TQOB SU26* NUMTRADES
    100% coverage, zero curve/spread dependency, dur 120-1500d, val >= 40M, RGBI 5d >= -0.6%,
    h=20, fee_bps=15.0 + coupon NKD, next-open entry):
    all=136 (TR n=81 +0.441%), OOS n=55, WR=83.6%, avg=+0.420%, PF=5.07 across 6 quiet months
    (stays cash during RGBI macro storms 2026-06/07/11/12; 30/30 plateau over comp [0.65..0.85]
    x avg_trade_ratio [1.2..2.0]; 3/3 windows 4/16, 5/20, 7/28; 3/3 horizons h=10/15/20;
    46/55 unique vs all 4 prior TQOB (+0.395% PF=4.24); MTM corr +0.255..+0.447;
    2x2+OPP clean, OPP comp>=1.15=+0.109% PF=1.32; p_iid=0.0360/p_blk=0.0355 vs s1500_abs ctrl;
    days260=+0.329%, next_close=+0.567%, stress 25/35bps=+0.320%/+0.220%, drop-top5=+0.306%,
    drop-top2d=+0.469%, worst LOO SU26207R=+0.356%, worst LOMO=+0.294%;
    both dur buckets positive (<=1100d +0.521%, 1100-1500d +0.214%);
    improves PORT12->13 ALL66 eq Sh 2.30->2.47, invATR Sh 3.58->3.67).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 26 or not rgbi_bars:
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
    if last.value_rub < 40_000_000.0 or last.close <= 0.0 or last.num_trades <= 0:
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

    r5 = [((b.high - b.low) / b.close) for b in bars[-6:-1] if b.close > 0.0]
    r20 = [((b.high - b.low) / b.close) for b in bars[-21:-1] if b.close > 0.0]
    if len(r5) < 5 or len(r20) < 15:
        return None
    avg_r5 = sum(r5) / len(r5)
    avg_r20 = sum(r20) / len(r20)
    rng_comp = avg_r5 / max(1e-6, avg_r20)
    if rng_comp > 0.75:
        return None

    hist_avg_trades = [
        b.value_rub / b.num_trades
        for b in bars[-21:-1]
        if b.value_rub > 0.0 and b.num_trades > 0
    ]
    if len(hist_avg_trades) < 12:
        return None
    med_avg_trade20 = statistics.median(hist_avg_trades)
    if med_avg_trade20 <= 0.0:
        return None
    avg_trade_cur = last.value_rub / last.num_trades
    avg_trade_ratio = avg_trade_cur / med_avg_trade20
    if avg_trade_ratio < 1.5:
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

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if (rng_comp <= 0.70 and avg_trade_ratio >= 1.8) else 4
    reasons = (
        f"Сжатие диапазона ОФЗ: 5д/20д = {rng_comp:.2f}× (≤ 0.75×, тихая консолидация)",
        f"Институц. чек {avg_trade_ratio:.2f}× ({avg_trade_cur / 1e6:.2f} млн ₽/сд.) с выкупом (закр. {close_pos * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_COMP_BLOCK_ABSORB_SIGNAL,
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


def detect_bond_corp_updn_asym_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate bonds with positive upside/downside daily return asymmetry (>=1.3x) on absorption.

    Validated in Bond Pattern Lab Iteration 11 (Track 2/7 downside-risk / return-asymmetry factor,
    Bai-Bali-Wen 2019 / Houweling-van Zundert 2017, zero curve/HPW/NUMTRADES dependency,
    lookahead-free ALL66, dur 150-950d, yld 10-20%, val >= 40M, RGBI 5d >= -0.6%, h=20,
    fee_bps=25.0 + coupon NKD, next-open entry):
    all=274 (TR n=77 +0.684%), OOS n=197, WR=75.1%, avg=+0.478%, PF=4.15 across 10 months
    (H1=+0.339%/H2=+0.543%, 8/10 pos months incl. Dec +0.54%, maxT=0.20, maxI=0.26, t2d=0.06;
    ALL66 no-yield-cap PASS: OOS=225 WR=74.2% +0.438% PF=3.43; 19/20 plateau w15..w30 x 1.1..1.5;
    lagged window excl. cur bar OOS=185 +0.496% PF=4.55; survives 2x2 low-vol confounder check:
    inside vol20<=0.25, r20>=1.3 beats r20<1.3 (+0.625% vs +0.366%, p_iid=0.0010, p_blk=0.0120)
    and stays strong ex-SBER+SBSEC (+0.431%, LV+R20=+0.687%); 124/197 unique vs all 8 prior TQCB
    (+0.535% PF=4.86); MTM corr +0.11..+0.42; stress +10/+20bps=+0.378%/+0.278% PF=3.13/2.35;
    60/40bt TE=+0.661% PF=8.23; days260=+0.471% PF=3.84; dt5=+0.431%; dt2d=+0.505%;
    worst LOO DELO=+0.411%, worst LOMO 2026-10=+0.337%; improves combined PORT13->14 in 6/6 configs
    incl. ALL66_raw eq Sh 2.50->2.87 and ALL66_Y20 invATR Sh 4.02->4.28, DD -0.94%->-0.90%).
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    drets: list[float] = []
    for j in range(len(bars) - 20, len(bars)):
        prev_c = bars[j - 1].close
        cur_c = bars[j].close
        if prev_c > 0.0 and cur_c > 0.0:
            drets.append(((cur_c / prev_c) - 1.0) * 100.0)
    up_rets = [r for r in drets if r > 0.0]
    dn_rets = [-r for r in drets if r < 0.0]
    if len(up_rets) < 4 or len(dn_rets) < 4:
        return None
    mean_dn = sum(dn_rets) / len(dn_rets)
    if mean_dn <= 1e-6:
        return None
    mean_up = sum(up_rets) / len(up_rets)
    updn_ratio = mean_up / mean_dn
    if updn_ratio < 1.3:
        return None
    vol20_pct = statistics.pstdev(drets) if len(drets) >= 15 else 99.0

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if vol20_pct <= 0.25 else 4
    reasons = (
        f"Асимметрия доходностей 20д: рост/падение = {updn_ratio:.2f}× (ср.+{mean_up:.2f}% / -{mean_dn:.2f}%)",
        f"Поглощение (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%, σ20д {vol20_pct:.2f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=ticker.strip().upper(),
        instrument_id=iid,
        signal_type=_BOND_CORP_UPDN_ASYM_ABSORB_SIGNAL,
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


def detect_bond_ofz_intraday_minus_gap_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect short/mid SU26* OFZ with 20-bar intraday-minus-overnight dominance (>= +0.50%).

    Validated in Bond Pattern Lab Iteration 12 (Track 1/4 intraday-vs-overnight tug-of-war,
    Lou-Polk-Skouras 2019, zero curve/HPW/NUMTRADES dependency, SU26*, dur 120-1100d,
    yld 5-30%, val >= 40M, exact date-aligned RGBI 5d >= -0.6%, h=20, fee_bps=15.0 + NKD,
    next-open entry):
    all=276 (TR n=190 +0.379%, WR=58.4%), OOS n=86, WR=90.7%, avg=+0.773%, PF=25.01 across
    8 months (7/8 pos incl. Jun +0.42%, Jul +0.48%, Aug +0.69%, Sep +0.27%, Oct +0.07%;
    zero trades in Dec -1.51%; H1=+0.853%/H2=+0.526%, maxT=0.36, t2d=0.07).
    Passes 60/40bt (n=111 +0.808% PF=32.39, 11 mo), days260 (n=33 +0.467% PF=7.45),
    stress +10/+20bps (+0.673%/+0.573% PF=16.04/10.02), dt5=+0.697%, dt2d=+0.781% (n=80),
    worst LOO SU26242=+0.686%, worst LOMO 2026-03=+0.588%, lagged excl. cur bar (+0.735%
    PF=38.77), ABS variant (+0.794% PF=16.49), plateau 0.4..0.6 (+0.738%..+0.773%).
    58/86 (67.4%) unique vs all 5 prior TQOB (+0.757% PF=18.95); MTM corr -0.00..+0.10 vs
    TQCB and +0.24..+0.54 vs TQOB. Beats d20<0.5 (p_iid=0.0010, p_blk=0.0010) and ret20>=0.5
    (p_iid=0.0010, p_blk=0.0150); note vs s1100 rg20>=0.5 (+0.618%): p_iid=0.0410,
    p_blk=0.1169 (beats s1500 rg20>=0.5 at p_blk=0.0360). Improves unlevered OB PORT5->6
    (eq Sh 2.92->3.16, tot +4.05%->+4.53%; iA Sh 3.42->3.70, DD -0.31%->-0.26%) and
    combined Y20_iA PORT14->15 (Sh 4.49->4.51, DD -0.95%->-0.93%, Ca 5.76->5.85).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 26 or not rgbi_bars:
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

    cum_intra_pct = 0.0
    cum_gap_pct = 0.0
    valid_days = 0
    for j in range(len(bars) - 20, len(bars)):
        prev_c = bars[j - 1].close
        cur_o = bars[j].open
        cur_c = bars[j].close
        if prev_c <= 0.0 or cur_o <= 0.0 or cur_c <= 0.0:
            continue
        cum_gap_pct += ((cur_o / prev_c) - 1.0) * 100.0
        cum_intra_pct += ((cur_c / cur_o) - 1.0) * 100.0
        valid_days += 1
    if valid_days < 16:
        return None
    diff_pct = cum_intra_pct - cum_gap_pct
    if diff_pct < 0.50:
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

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if diff_pct >= 0.80 else 4
    reasons = (
        f"Дневной перевес ОФЗ над гэпами 20д: {diff_pct:+.2f}% (день {cum_intra_pct:+.2f}% vs гэп {cum_gap_pct:+.2f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.)",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_INTRADAY_MINUS_GAP_S1100_SIGNAL,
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


def detect_bond_ofz_tkt_med_asym_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect short/mid SU26* OFZ with robust institutional ticket asymmetry (median up/down >= 1.15x).

    Validated in Bond Pattern Lab Iteration 13 (Track 4 microstructure, VALUE/NUMTRADES,
    zero curve/HPW/absorption dependency, SU26*, dur 120-1100d, yld 5-30%, val >= 40M,
    exact date-aligned RGBI 5d >= -0.6%, h=20, fee_bps=15.0 + NKD, next-open entry):
    all=531 (TR n=277 +0.644%, WR=69.3%), OOS n=254, WR=80.31%, avg=+0.5051%, PF=5.96
    across 10/10 months (maxT=0.157, t2d=0.04, H1=+0.578%/H2=+0.424%).
    Passes 20/20 plateau (win 15..30 x thr 1.05..1.30), 60/40bt (n=213 +0.409% PF=4.39),
    days260 (n=195 +0.350% PF=3.67), stress +10/+20bps (+0.405%/+0.305% PF=4.23/2.92),
    dt5=+0.476%, dt2d=+0.493%, LOO SU26207RMFS9=+0.406%, LOMO 2026-03=+0.420%,
    next_close=+0.560% (PF=7.07), lagged excl. cur bar=+0.526% (PF=6.91).
    Beats OPP <=0.85 (+0.297%: p_iid=0.0005, p_blk=0.0050) and med<1.15 (+0.308%:
    p_iid=0.0020, p_blk=0.0090). Both duration buckets positive (<600d +0.660% PF=25.49,
    600-1100d +0.357% PF=3.06; 1100-1500d fails -0.137%). 145/254 (57.1%) unique vs all
    6 prior TQOB (+0.396% PF=4.09); MTM corr +0.02..+0.22 vs TQCB.
    With score=5 on range compression <=0.75 (n=39 WR=92.3% +0.726% PF=126.29), improves
    unlevered PORT15->16 across Y20_iA (Sh 5.04->5.23, tot +7.19%->+7.65%), MIX_iA
    (Sh 5.17->5.36, tot +7.57%->+7.95%), OB_eq (Sh 3.23->3.45, +4.52%->+5.40%),
    OB_iA (Sh 3.73->3.76, 10/10 mo), and preserves NL4_iA (Sh 5.37->5.37, +7.41%->+7.73%).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 26 or not rgbi_bars:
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

    up_tkts: list[float] = []
    dn_tkts: list[float] = []
    for j in range(len(bars) - 20, len(bars)):
        bar = bars[j]
        prev_c = bars[j - 1].close
        if bar.num_trades <= 0 or bar.value_rub <= 0.0 or prev_c <= 0.0:
            continue
        avg_tkt = bar.value_rub / bar.num_trades
        if bar.close > prev_c:
            up_tkts.append(avg_tkt)
        elif bar.close < prev_c:
            dn_tkts.append(avg_tkt)
    if len(up_tkts) < 5 or len(dn_tkts) < 5:
        return None
    med_up = statistics.median(up_tkts)
    med_dn = statistics.median(dn_tkts)
    if med_dn <= 0.0:
        return None
    tkt_ratio = med_up / med_dn
    if tkt_ratio < 1.15:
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

    rngs20 = [(b.high - b.low) / b.close for b in bars[-21:-1] if b.close > 0.0]
    comp = (
        (sum(rngs20[-5:]) / 5.0) / (sum(rngs20) / 20.0)
        if len(rngs20) == 20 and sum(rngs20) > 1e-8
        else 9.0
    )

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    score = 5 if comp <= 0.75 else 4
    comp_note = f", сжатие 5д/20д {comp:.2f}×" if comp <= 0.75 else ""
    reasons = (
        f"Асимметрия ср. чека ОФЗ 20д (медиана рост/падение): {tkt_ratio:.2f}× ≥ 1.15×",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.){comp_note}",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_TKT_MED_ASYM_S1100_SIGNAL,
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


def detect_bond_corp_quiet_range_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect quiet dealer-pegged IG corporate TQCB (20d mean range <= 0.35%) with absorption.

    Validated in Bond Pattern Lab Iteration 14 (Tracks II/IV/VI microstructure, 60/40
    walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + coupon NKD,
    next-open entry, exact date-aligned RGBI, zero curve/HPW/NUMTRADES dependencies):
    all=126 (TR n=11 +0.972%), OOS n=115, WR=86.09%, avg=+0.649%, PF=13.07 across
    9/10 months (strictly inside vol20<=0.25%: p_blk=0.0275, ex-SBER+SBSEC p_blk=0.0245,
    ALLCAP OOS n=103 WR=91.3% +0.634% PF=18.45, 5/5 plateau 0.25..0.45%, MTM corr
    -0.01..+0.25 vs Z30/G40/HPW/EW5/NS4V/IDIO).
    """
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    hist_rngs = [
        ((b.high - b.low) / b.close) * 100.0
        for b in bars[-21:-1]
        if b.close > 0.0 and b.high >= b.low
    ]
    if len(hist_rngs) < 20:
        return None
    mean_rng20 = sum(hist_rngs) / len(hist_rngs)
    if mean_rng20 > 0.35:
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

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Узкий 20д диапазон корп. облигации (ср. {mean_rng20:.2f}% ≤ 0.35%)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=ticker.strip().upper(),
        instrument_id=iid,
        signal_type=_BOND_CORP_QUIET_RANGE_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _salience_theory_value(
    asset_rets: Sequence[float],
    bench_rets: Sequence[float],
    *,
    delta: float = 0.7,
    theta: float = 0.1,
) -> float | None:
    """Compute Bordalo-Gennaioli-Shleifer (2012) / Chen et al. (2026) Salience Theory value ST.

    Measures covariance between salience-distorted probability weights and asset daily returns
    relative to the benchmark ``bench_rets`` (in percentage points). Negative ST means investors
    overweighted salient relative losses, implying underpricing and subsequent mean-reversion.
    """
    n = len(asset_rets)
    if n < 15 or n != len(bench_rets):
        return None
    scored: list[tuple[float, int, float]] = []
    for k, (ri, rm) in enumerate(zip(asset_rets, bench_rets, strict=True)):
        sal = abs(ri - rm) / (abs(ri) + abs(rm) + theta)
        scored.append((sal, k, ri))
    scored.sort(key=lambda item: (-item[0], item[1]))
    raw_w = [delta ** (rank + 1) for rank in range(n)]
    mean_w = sum(raw_w) / n
    if mean_w <= 0.0:
        return None
    xs = [item[2] for item in scored]
    mean_x = sum(xs) / n
    return sum(((w / mean_w) - 1.0) * (x - mean_x) for w, x in zip(raw_w, xs, strict=True)) / n


def detect_bond_ofz_salience_rgbi_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ bonds with negative 20d Salience Theory value vs RGBI (ST <= -0.04).

    Validated in Bond Pattern Lab Iteration 15 (Chen-Wang-Wei-Wu-Zhang 2026 JEF / BGS 2012,
    60/40 walk-forward on 30 SU26* TQOB, fee_bps=15.0 + coupon NKD, next-open entry, exact
    date-aligned RGBI returns, zero curve/HPW/NUMTRADES/absorption dependencies):
    all=382 (TR n=253 +0.542%), OOS n=129, WR=88.37%, avg=+0.6967%, PF=41.98 across 9 months
    (H1=+0.788%/H2=+0.493%, maxT=0.256, 20/20 win*thr plateau, 9/9 delta*theta plateau,
    p_iid=p_blk=0.0005 vs disjCTRL and OPP>=+0.04, 600-1100d=+0.727% vs +0.009% p_blk=0.0005).
    """
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB"):
        return None
    tk = (ticker or "").strip().upper()
    if not tk.startswith("SU26"):
        return None
    if any(tok in (alias or "").lower() for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if len(bars) < 22 or not rgbi_bars:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    # Build exact date-aligned daily return series for RGBI and bond over trailing 20 bars.
    rgbi_ret_by_date: dict[date, float] = {}
    for k in range(1, len(rgbi_bars)):
        rp = rgbi_bars[k - 1].close
        rc = rgbi_bars[k].close
        if rp > 0.0 and rc > 0.0:
            rgbi_ret_by_date[rgbi_bars[k].ts.date()] = ((rc / rp) - 1.0) * 100.0

    asset_rets: list[float] = []
    bench_rets: list[float] = []
    for j in range(len(bars) - 20, len(bars)):
        bp = bars[j - 1].close
        bc = bars[j].close
        if bp <= 0.0 or bc <= 0.0:
            return None
        rx = rgbi_ret_by_date.get(bars[j].ts.date())
        if rx is None:
            continue
        asset_rets.append(((bc / bp) - 1.0) * 100.0)
        bench_rets.append(rx)
    if len(asset_rets) < 18:
        return None

    st_val = _salience_theory_value(asset_rets, bench_rets, delta=0.7, theta=0.1)
    if st_val is None or st_val > -0.04:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Salience Theory vs RGBI 20д: ST={st_val:+.3f} ≤ -0.04 (переоценка недавних проливов)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.)",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_SALIENCE_RGBI_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _lag1_autocorr(series: Sequence[float]) -> float | None:
    """Compute sample lag-1 autocorrelation using pure stdlib."""
    n = len(series)
    if n < 15:
        return None
    x0 = series[:-1]
    x1 = series[1:]
    m0 = sum(x0) / len(x0)
    m1 = sum(x1) / len(x1)
    v0 = sum((x - m0) ** 2 for x in x0)
    v1 = sum((x - m1) ** 2 for x in x1)
    if v0 <= 1e-10 or v1 <= 1e-10:
        return None
    return sum((a - m0) * (b - m1) for a, b in zip(x0, x1, strict=True)) / math.sqrt(v0 * v1)


def detect_bond_corp_gspread_ac1_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB in a mean-reverting G-spread regime (lagged AC1(Δg4) <= -0.15) with absorption.

    Validated in Bond Pattern Lab Iteration 16 (Track II/VI credit-spread regime switching,
    60/40 walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + coupon NKD,
    next-open entry, exact date-aligned RGBI, reuses peer_g4_by_date with zero scanner edits):
    TR n=71 (+0.200%, PF=1.50), OOS n=195, WR=74.9%, avg=+0.6089%, PF=4.79 across 10/10 months
    (H1=+0.680%/H2=+0.537%, 16/16 plateau w20..40 x thr -0.10..-0.25, p_blk=0.0010 vs disjCTRL,
    p_blk=0.0050 vs OPP>=+0.15, NOABS=+0.504%, ALLCAP=+0.503%, ex-SBER=+0.563%, stress+10/+20bps
    =+0.509%/+0.409%, improves PORT18->19 Y20_iA Sh 5.10->5.26, DD -0.88%->-0.79%, Ca 7.85->8.95).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 23 or not rgbi_bars or not peer_g4_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    # Strictly lagged 4p NS+Coupon G-spread first differences (excludes current bar bars[-1]).
    start = max(1, len(bars) - 31)
    dgs: list[float] = []
    for j in range(start, len(bars) - 1):
        d_cur = peer_g4_by_date.get(bars[j].ts.date(), {}).get(tk)
        d_prv = peer_g4_by_date.get(bars[j - 1].ts.date(), {}).get(tk)
        if d_cur is None or d_prv is None:
            continue
        diff = float(d_cur[1]) - float(d_prv[1])
        if abs(diff) <= 2.0:
            dgs.append(diff)
    if len(dgs) < 20:
        return None
    g4_ac1 = _lag1_autocorr(dgs)
    if g4_ac1 is None or g4_ac1 > -0.15:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Возвратный режим кредитного G-спреда 30д: AC1(Δg4)={g4_ac1:+.2f} ≤ -0.15",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_GSPREAD_AC1_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_lambda_asym_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB with asymmetric Amihud/Kyle price impact (λ_up / λ_dn >= 1.50) and absorption.

    Strictly lagged over trailing 20 daily bars (excludes current bar): buyers lift offers with
    higher price impact per RUB turnover than sellers pushing prices down, signaling institutional
    bid absorption on dips. Zero curve/HPW/NUMTRADES/peer_g4 dependencies.

    Validated in Bond Pattern Lab Iteration 17 (Track IV/II liquidity-impact asymmetry,
    60/40 walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + coupon NKD,
    next-open entry, exact date-aligned RGBI): TR n=60 (+0.672%, PF=3.74), OOS n=164,
    WR=79.9%, avg=+0.6258%, PF=6.65 across 10/10 months (H1=+0.742%/H2=+0.572%,
    20/20 plateau w15..30 x thr 1.25..1.70, p_blk=0.0005 vs disjCTRL, p_blk=0.0115 vs OPP<=0.67,
    ex-SBER=+0.660% PF=5.06 at 1.43, ALLCAP=+0.414% PF=2.76, NOABS=+0.465% PF=3.67,
    stress+10/+20bps=+0.526%/+0.426%, improves PORT19->20 Y20_iA Sh 5.22->5.32,
    NL4_iA Sh 5.09->5.25, CB_iA Sh 4.78->4.90 with confluence_score=5 when vol20<=0.25%).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    # Strictly lagged Amihud/Kyle price-impact asymmetry over trailing 20 bars (excludes current bar).
    pi_up: list[float] = []
    pi_dn: list[float] = []
    for j in range(len(bars) - 21, len(bars) - 1):
        prev_c = bars[j - 1].close
        cur_b = bars[j]
        if prev_c <= 0.0 or cur_b.close <= 0.0 or cur_b.value_rub <= 0.0:
            continue
        dret = ((cur_b.close / prev_c) - 1.0) * 100.0
        lam = abs(dret) / (cur_b.value_rub / 1_000_000.0)
        if dret > 0.0:
            pi_up.append(lam)
        elif dret < 0.0:
            pi_dn.append(lam)
    if len(pi_up) < 5 or len(pi_dn) < 5:
        return None
    med_dn = statistics.median(pi_dn)
    med_up = statistics.median(pi_up)
    if med_dn <= 1e-8:
        return None
    lambda_ratio = med_up / med_dn
    if lambda_ratio < 1.50:
        return None

    # Reuse validated low-volatility regime score boost (vol20 <= 0.25% -> confluence_score=5).
    drets20 = [
        ((bars[j].close / bars[j - 1].close) - 1.0) * 100.0
        for j in range(len(bars) - 20, len(bars))
        if bars[j - 1].close > 0.0 and bars[j].close > 0.0
    ]
    vol20 = statistics.pstdev(drets20) if len(drets20) >= 16 else 99.0
    score = 5 if vol20 <= 0.25 else 4

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Асимметрия импакта цены 20д: λ_up/λ_dn={lambda_ratio:.2f}× ≥ 1.50×",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., σ20д={vol20:.2f}%, RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_LAMBDA_ASYM_ABSORB_SIGNAL,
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


def _pearson_corr(xs: Sequence[float], ys: Sequence[float]) -> float | None:
    """Compute sample Pearson correlation using pure stdlib."""
    n = len(xs)
    if n < 12 or len(ys) != n:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if vx <= 1e-10 or vy <= 1e-10:
        return None
    return sum((a - mx) * (b - my) for a, b in zip(xs, ys, strict=True)) / math.sqrt(vx * vy)


def detect_bond_ofz_cgw_vol_cont_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect short/mid SU26* OFZ in a high-volume continuation regime (CGW corr >= +0.25).

    Campbell-Grossman-Wang (1993) sovereign order-book analog, strictly lagged over trailing
    20 daily bars (excludes current bar): corr(ret_t * log(clamp(val_t / med_val, 0.2, 5.0)),
    ret_{t+1}) >= +0.25. Zero curve/HPW/NUMTRADES/absorption dependencies. Unlike OTC corporate
    bonds (where high-volume shocks mean-revert), liquid SU26* sovereign bonds exhibit strong
    high-volume order-flow continuation.

    Validated in Bond Pattern Lab Iteration 18 (Track I/IV, 60/40 walk-forward on 30 SU26*,
    fee_bps=15.0 + coupon NKD, next-open entry, exact date-aligned RGBI): TR n=86 (+0.429%,
    WR=70.9%, PF=2.76), OOS n=107, WR=90.7%, avg=+0.6167%, PF=41.96 across 9 months
    (H1=+0.762%/H2=+0.457%, 16/16 plateau w15..30 x thr 0.15..0.30, 60/40bt=+0.470% PF=24.84,
    days260=+0.495% PF=27.05, stress+10/+20bps=+0.517%/+0.417%, p_blk=0.0015 vs disjCTRL,
    p_blk=0.0030 vs OPP<=-0.25, beats plain AC1(dret)>=0.15 inside both cells p_blk=0.0225/0.0010,
    all 3 duration buckets <600/600-900/900-1100 > +0.52% WR 88.9-91.7%).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    # Strictly lagged 20-bar Campbell-Grossman-Wang volume-weighted return autocorrelation.
    hist_vals = [b.value_rub for b in bars[-21:-1] if b.value_rub > 0.0]
    if len(hist_vals) < 12:
        return None
    med_val = statistics.median(hist_vals)
    if med_val <= 0.0:
        return None

    xs: list[float] = []
    ys: list[float] = []
    for j in range(len(bars) - 21, len(bars) - 2):
        prev_c = bars[j - 1].close
        cur_b = bars[j]
        nxt_b = bars[j + 1]
        if prev_c <= 0.0 or cur_b.close <= 0.0 or nxt_b.close <= 0.0 or cur_b.value_rub <= 0.0:
            continue
        r_cur = ((cur_b.close / prev_c) - 1.0) * 100.0
        r_nxt = ((nxt_b.close / cur_b.close) - 1.0) * 100.0
        vr = max(0.2, min(5.0, cur_b.value_rub / med_val))
        xs.append(r_cur * math.log(vr))
        ys.append(r_nxt)
    cgw_r = _pearson_corr(xs, ys)
    if cgw_r is None or cgw_r < 0.25:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Высокообъёмное продолжение ОФЗ 20д (CGW): r={cgw_r:+.2f} ≥ +0.25",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.)",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_CGW_VOL_CONT_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_gspread_widen_vol_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB with elevated turnover on credit-spread widening days vs tightening days.

    He-Song (2023) / Goldberg-Nozawa (2021) OTC dealer inventory absorption proxy: strictly
    lagged over the trailing 25 daily bars (excluding current bar bars[-1], |Δg4| <= 2.0,
    min_len=6 per side), median(value_rub on Δg4 > 0) / median(value_rub on Δg4 < 0) >= 1.40x.
    No candle absorption gate required (NOABS); reuses peer_g4_by_date with zero scanner edits.
    Awards confluence_score=5 when trailing 20d return stdev <= 0.25% else 4.

    Validated in Bond Pattern Lab Iteration 19 (Tracks II+IV, 60/40 walk-forward on ALL66 clean
    fixed-coupon RUB TQCB, fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    TR n=42 (+0.425%, WR=64.3%, PF=2.10, m=6), OOS n=150, WR=80.0%, avg=+0.7215%, PF=5.39
    across 10/10 months (H1=+0.938%/H2=+0.620%, 20/20 plateau w15..30 x thr 1.20..1.60,
    60/40bt=+0.862% PF=10.80 m=4, days260=+0.665%, stress+10/+20bps=+0.622%/+0.522%,
    p_blk=0.0005 vs disjCTRL and OPP<=0.71, ALLCAP identical, ex-SBER=+0.720%,
    UNIQ=50/150 +0.359%, 2x2 independent vs val_dn/up p_blk=0.0015/0.0020 and vol20<=0.25
    p_blk=0.0005/0.0005).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 27 or not rgbi_bars or not peer_g4_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    # Strictly lagged 25-bar credit-spread widening vs tightening median turnover ratio.
    vals_widen: list[float] = []
    vals_tight: list[float] = []
    for j in range(len(bars) - 26, len(bars) - 1):
        bj = bars[j]
        if bj.value_rub <= 0.0:
            continue
        d_cur = peer_g4_by_date.get(bj.ts.date(), {}).get(tk)
        d_prv = peer_g4_by_date.get(bars[j - 1].ts.date(), {}).get(tk)
        if d_cur is None or d_prv is None:
            continue
        dg = float(d_cur[1]) - float(d_prv[1])
        if abs(dg) > 2.0:
            continue
        if dg > 0.0:
            vals_widen.append(float(bj.value_rub))
        elif dg < 0.0:
            vals_tight.append(float(bj.value_rub))
    if len(vals_widen) < 6 or len(vals_tight) < 6:
        return None
    med_tight = statistics.median(vals_tight)
    if med_tight <= 1e-6:
        return None
    widen_tight_ratio = statistics.median(vals_widen) / med_tight
    if widen_tight_ratio < 1.40:
        return None

    # Volatility-quality bonus (score=5 when trailing 20d stdev <= 0.25%).
    rets20: list[float] = []
    for j in range(len(bars) - 20, len(bars)):
        prev_c = bars[j - 1].close
        cur_c = bars[j].close
        if prev_c > 0.0 and cur_c > 0.0:
            rets20.append(((cur_c / prev_c) - 1.0) * 100.0)
    vol20 = statistics.pstdev(rets20) if len(rets20) >= 16 else 99.0
    score = 5 if vol20 <= 0.25 else 4

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Поглощение расширения G-спреда 25д: оборот расш./суж.={widen_tight_ratio:.2f}× ≥ 1.40×",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., σ20д={vol20:.2f}%",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_GSPREAD_WIDEN_VOL_SIGNAL,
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


def detect_bond_ofz_ret_vol_corr_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect liquid short/mid-duration SU26* OFZ with positive return-log(turnover) correlation.

    Sovereign order-book participation proxy, strictly lagged over trailing 20 daily bars
    (excludes current bar bars[-1]): corr(dret_t, log(value_rub_t)) >= +0.25. Zero curve,
    HPW, NUMTRADES, or candle-absorption dependencies. Opposite in sign to corporate OTC TQCB
    (where corr(dret, log_val) <= -0.25 dominates).

    Validated in Bond Pattern Lab Iteration 19 (Tracks I+IV, 60/40 walk-forward on 30 SU26*,
    fee_bps=15.0 + coupon NKD, next-open entry, exact date-aligned RGBI): TR n=134 (+0.619%,
    WR=69.4%, PF=4.27), OOS n=89, WR=89.9%, avg=+0.5286%, PF=13.36 across 10/10 months
    (H1=+0.513%/H2=+0.548%, 16/16 plateau w15..30 x thr 0.15..0.30, 60/40bt=+0.542% m=11,
    days260=+0.399%, stress+10/+20bps=+0.429%/+0.329%, p_blk=0.0305 vs disjCTRL, p_blk=0.0005
    vs OPP<=-0.25, UNIQ=11/89 +0.656% PF=131.15, improves all 5/5 unlevered portfolios
    PORT21->22: RAW_eq 5.28->5.32, Y20_iA 5.31->5.35, NL4_iA 5.29->5.37, MIX_iA 4.95->5.00,
    OB_iA 3.83->3.93 Ca 13.37->13.76).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    # Strictly lagged 20-bar Pearson correlation between daily return and log(turnover).
    rs: list[float] = []
    lvs: list[float] = []
    for j in range(len(bars) - 21, len(bars) - 1):
        prev_c = bars[j - 1].close
        cur_b = bars[j]
        if prev_c <= 0.0 or cur_b.close <= 0.0 or cur_b.value_rub <= 0.0:
            continue
        rs.append(((cur_b.close / prev_c) - 1.0) * 100.0)
        lvs.append(math.log(cur_b.value_rub))
    rv_corr = _pearson_corr(rs, lvs)
    if rv_corr is None or rv_corr < 0.25:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Подтверждённое объёмом ралли ОФЗ 20д: corr(ret, log(val))={rv_corr:+.2f} ≥ +0.25",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.)",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_RET_VOL_CORR_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_ofz_low_beta_rgbi_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect defensive low-beta SU26* OFZ (beta_RGBI <= 0.25 over lagged 20 bars, NOABS).

    Inspired by Frazzini & Pedersen (2014) Betting Against Beta and Israel, Palhares &
    Richardson (2018) Defensive Fixed-Income factor. Pure stdlib, zero vol/turnover,
    curve, HPW, or NUMTRADES dependency; exact date-aligned RGBI returns.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date)
    if len(bars) < 23 or not rgbi_bars:
        return None
    tk = ticker.strip().upper()
    iid = instrument_id.strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    # Strictly lagged 20-bar OLS beta to exact date-aligned RGBI daily returns.
    bx: list[float] = []
    by: list[float] = []
    for j in range(len(bars) - 21, len(bars) - 1):
        prev_b = bars[j - 1]
        cur_b = bars[j]
        if prev_b.close <= 0.0 or cur_b.close <= 0.0:
            continue
        r0 = rgbi_by_date.get(prev_b.ts.date())
        r1 = rgbi_by_date.get(cur_b.ts.date())
        if r0 is None or r1 is None or r0 <= 0.0:
            continue
        bx.append(((r1 / r0) - 1.0) * 100.0)
        by.append(((cur_b.close / prev_b.close) - 1.0) * 100.0)
    if len(bx) < 15:
        return None
    mx = sum(bx) / len(bx)
    my = sum(by) / len(by)
    vx = sum((x - mx) ** 2 for x in bx)
    if vx <= 1e-6:
        return None
    beta = sum((x - mx) * (y - my) for x, y in zip(bx, by, strict=True)) / vx
    if beta > 0.25:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Защитная низкая бета ОФЗ к RGBI за 20д: β={beta:.2f} ≤ 0.25",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.)",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_LOW_BETA_RGBI_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def compute_bond_lagged_cmom60(
    bars: Sequence[BondDailyBar],
    rgbi_close_by_date: Mapping[date, float],
    idx: int,
    *,
    window: int = 60,
) -> float | None:
    """Return strictly lagged beta-stripped cumulative return (%) over ``[idx-window .. idx-1]``.

    Regresses daily bond close-to-close returns on exact date-aligned RGBI daily returns
    using OLS (excludes current bar ``bars[idx]`` to avoid lookahead/reversion leakage).
    """
    if idx < window + 2 or idx >= len(bars):
        return None
    xs: list[float] = []
    ys: list[float] = []
    for j in range(idx - window, idx):
        b0 = bars[j - 1]
        b1 = bars[j]
        if b0.close <= 0.0 or b1.close <= 0.0:
            continue
        r0 = rgbi_close_by_date.get(b0.ts.date())
        r1 = rgbi_close_by_date.get(b1.ts.date())
        if r0 is None or r1 is None or r0 <= 0.0:
            continue
        xs.append(((r1 / r0) - 1.0) * 100.0)
        ys.append(((b1.close / b0.close) - 1.0) * 100.0)
    min_n = max(15, int(0.65 * window))
    if len(xs) < min_n:
        return None
    mx = sum(xs) / len(xs)
    my = sum(ys) / len(ys)
    vx = sum((x - mx) ** 2 for x in xs)
    if vx <= 1e-6:
        return None
    beta = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True)) / vx
    return sum(y - beta * x for x, y in zip(xs, ys, strict=True))


def detect_bond_corp_hy_cmom60_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect HY (g4 > 2.0%) corporate credit-momentum leader with intraday absorption.

    Exact replication of Jostova, Nikolova, Philipov & Stahel (2013, RFS): corporate bond
    momentum is concentrated in non-investment-grade / high-yield credit (g4 in (2.0, 5.5]),
    NOT investment-grade. Ranks strictly lagged 60-bar OLS beta-stripped return (excluding
    current bar) leave-one-issuer-out against peer TQCB issues (>= 8 peers, pct_rank >= 0.70),
    combined with intraday absorption (close_pos >= 0.50 and lower_wick >= 0.35 or green bar).
    Pure stdlib; zero vol/turnover, HPW, NUMTRADES, or autocorrelation dependency.
    """
    _ = (ofz_curve_by_date, ofz_coupons)
    if len(bars) < 63 or not rgbi_bars or not peer_g4_by_date or not peer_cmom60_by_date:
        return None
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    # HY credit-spread tier via 4p NS+Coupon G-spread (matches peer_g4_by_date 0.5..5.5).
    g4_entry = peer_g4_by_date.get(cur_date, {}).get(tk)
    if g4_entry is None:
        return None
    g4_val = float(g4_entry[1])
    if not (2.0 < g4_val <= 5.5):
        return None

    # Leave-one-issuer-out cross-sectional rank of strictly lagged 60-bar beta-stripped return.
    cm_day = peer_cmom60_by_date.get(cur_date)
    if not cm_day or tk not in cm_day:
        return None
    self_iss, self_cm = cm_day[tk]
    refs = [float(val) for p_tk, (p_iss, val) in cm_day.items() if p_iss != self_iss]
    if len(refs) < 8:
        return None
    v0 = float(self_cm)
    lt = sum(1 for x in refs if x < v0)
    eq = sum(1 for x in refs if x == v0)
    cmom_rk = (lt + 0.5 * eq) / len(refs)
    if cmom_rk < 0.70:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"HY кредитный моментум 60д (g4={g4_val:.2f}%, ранг {cmom_rk * 100:.0f}% ≥ 70%, cm={v0:+.2f}%)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_HY_CMOM60_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_cmom60_gspread_pullback_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB with positive 60d credit momentum after a lagged 5d G-spread pullback.

    Pure single-bond time-series setup (zero volume/turnover, absorption candle, or peer-rank
    dependencies; reuses ``peer_g4_by_date`` for O(1) 4p NS+Coupon G-spread lookup with zero
    scanner changes): strictly lagged 60-bar OLS RGBI-beta-stripped cumulative return > 0%
    combined with strictly lagged 5-bar G-spread widening ``g4[t-1] - g4[t-6] >= +0.10 pp``
    (``0.5 <= g4 <= 5.5``, ``|Δg4| <= 2.0``).

    Validated in Bond Pattern Lab Iteration 22 (Tracks II+VI credit momentum + pullback,
    60/40 walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + coupon NKD,
    next-open entry, exact date-aligned RGBI): ALL=153, TR n=25 (+0.820%, WR=84.0%, PF=5.80),
    OOS n=128, WR=81.25%, avg=+0.7092%, PF=10.04 across 9/10 positive months
    (H1=+0.749%/H2=+0.612%, bt H1/H2=+0.692%/+0.727%, 25/25 plateau w40..80 x dg 0.00..0.20,
    p_blk=0.0005 vs disjCTRL and cm<=0, p_blk=0.0235 vs cm>0 & dg<=0, 16/16 sub-buckets >0,
    IG=+0.745%/HY=+0.680%, ALLCAP identical, FILT40=+0.599%, stress+10/+20bps=+0.609%/+0.509%,
    UQ=46/128 (+0.703% PF=9.14), max corr +0.29 vs all 25 active detectors).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 63 or not rgbi_bars or not peer_g4_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    # Strictly lagged 5-bar 4p NS+Coupon G-spread widening pullback (excludes current bar bars[-1]).
    g4_lag_entry = peer_g4_by_date.get(prev.ts.date(), {}).get(tk)
    g4_prev6_entry = peer_g4_by_date.get(bars[-7].ts.date(), {}).get(tk)
    if g4_lag_entry is None or g4_prev6_entry is None:
        return None
    g4_lag = float(g4_lag_entry[1])
    g4_prev6 = float(g4_prev6_entry[1])
    if not (0.5 <= g4_lag <= 5.5):
        return None
    dg4_5d = g4_lag - g4_prev6
    if dg4_5d < 0.10 or dg4_5d > 2.0:
        return None

    # Strictly lagged 60-bar OLS RGBI-beta-stripped cumulative return > 0%.
    cmom60 = compute_bond_lagged_cmom60(bars, rgbi_by_date, len(bars) - 1, window=60)
    if cmom60 is None or cmom60 <= 0.0:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Кредитный моментум 60д > 0 (cm60={cmom60:+.2f}%, без беты к RGBI)",
        f"Откат G-спреда за 5д: Δg4={dg4_5d:+.2f} п.п. ≥ +0.10 (лаг, g4={g4_lag:.2f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_CMOM60_GSPREAD_PULLBACK_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _bond_solve_linear(a: list[list[float]], b: list[float]) -> list[float] | None:
    """Solve small linear system ``a @ x = b`` via Gaussian elimination with partial pivoting."""
    n = len(b)
    m = [row[:] + [b[i]] for i, row in enumerate(a)]
    for col in range(n):
        piv = max(range(col, n), key=lambda r: abs(m[r][col]))
        if abs(m[piv][col]) < 1e-12:
            return None
        m[col], m[piv] = m[piv], m[col]
        pv = m[col][col]
        for j in range(col, n + 1):
            m[col][j] /= pv
        for r in range(n):
            if r == col:
                continue
            factor = m[r][col]
            for j in range(col, n + 1):
                m[r][j] -= factor * m[col][j]
    return [m[i][n] for i in range(n)]


def _bond_ols_fit(xs: list[list[float]], ys: list[float], *, ridge: float = 1e-6) -> list[float] | None:
    """Pure stdlib ridge-regularized OLS (intercept unpenalized)."""
    n = len(ys)
    if n == 0 or not xs:
        return None
    k = len(xs[0])
    if n < k + 5:
        return None
    xtx = [[0.0] * k for _ in range(k)]
    xty = [0.0] * k
    for row, y in zip(xs, ys, strict=True):
        for i in range(k):
            xi = row[i]
            xty[i] += xi * y
            for j in range(k):
                xtx[i][j] += xi * row[j]
    for i in range(1, k):
        xtx[i][i] += ridge
    return _bond_solve_linear(xtx, xty)


def detect_bond_corp_gap_share_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB dominated by overnight/opening price discovery vs intraday noise.

    Zero dependencies on volume/turnover, ``NUMTRADES``, curve fits, ``peer_g4``, ``cmom60``,
    or absorption candles. Strictly lagged over ``bars[-21:-1]`` (excluding current bar):
    ``sum(|gap|) / (sum(|gap|) + sum(|intra|)) >= 0.45`` with ``|gap|, |intra| <= 3.0%``
    and ``>= 16`` valid days (in MOEX TQCB this selects institutional low-noise issues:
    avg trade ~126k vs ~62k RUB, ~352 vs ~1090 trades/day).

    Validated in Bond Pattern Lab Iteration 23 (60/40 walk-forward on ALL66 clean fixed-coupon
    RUB TQCB, fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    ALL=104, TR n=17 (+0.504%, WR=64.7%, PF=3.19), OOS n=87, WR=89.66%, avg=+0.8272%, PF=12.27
    across 10/10 positive months (cal H1/H2=+0.962%/+0.753%, bt H1/H2=+0.956%/+0.701%,
    14/14 2x2 confounder cells p_blk=0.0005..0.0125 incl. inside vol20<=0.25 and mr20<=0.35,
    14/16 plateau w15..30 x thr 0.35..0.50, 7/7 monotonic ladder, p_blk=0.0005 vs disjCTRL
    and OPP<=0.25, next_close=+0.897%, xlag=+0.849%, d260=+0.807%, stress+10/+20=+0.727%/+0.627%,
    ALLCAP=+0.771%, FILT40=+0.894%, ex-SBER=+0.816%, ex-FV69=+0.739%, sec8=+0.812%,
    UQ=18 (+0.306% PF=2.01), max corr +0.439, PORT26->27 DD -0.87%->-0.77%, Ca 8.28->9.20).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    # Strictly lagged 20-bar overnight-gap share (bars[-21:-1], excludes current bar bars[-1]).
    abs_gap_sum = 0.0
    abs_intra_sum = 0.0
    valid_days = 0
    end_idx = len(bars) - 1
    for j in range(end_idx - 20, end_idx):
        pc = bars[j - 1].close
        op = bars[j].open
        cl = bars[j].close
        if pc <= 0.0 or op <= 0.0 or cl <= 0.0:
            continue
        gap_pct = (op / pc - 1.0) * 100.0
        intra_pct = (cl / op - 1.0) * 100.0
        if abs(gap_pct) <= 3.0 and abs(intra_pct) <= 3.0:
            abs_gap_sum += abs(gap_pct)
            abs_intra_sum += abs(intra_pct)
            valid_days += 1
    total_abs = abs_gap_sum + abs_intra_sum
    if valid_days < 16 or total_abs <= 1e-6:
        return None
    gap_share = abs_gap_sum / total_abs
    if gap_share < 0.45:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Доля ночных/стартовых гэпов 20д: {gap_share:.2f} ≥ 0.45 ({valid_days} дн., лаг)",
        f"Низкий интрадей-шум относительно открытия (|gap|={abs_gap_sum / valid_days:.3f}%, |intra|={abs_intra_sum / valid_days:.3f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_GAP_SHARE_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_ofz_lsc_dyres10_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ (120-1100d) cheapened vs Level-Slope-Curvature curve factors.

    Litterman-Scheinkman (1991) / Chua-Koh-Ramaswamy (2004) tau-free relative value:
    reuses ``ofz_curve_by_date`` (zero scanner changes) to fit a daily cross-sectional
    quadratic log-duration curve ``y = a + b*x + c*x^2`` (``x = log(dur/365)``, ``>= 10`` pts)
    strictly up to ``bars[-2].ts.date()``, then regresses the bond's lagged daily yield changes
    over ``bars[-36:-1]`` (``min_n=22``, ``|dy|<=1.5``) on ``[1, ΔLevel, ΔSlope, ΔCurvature]``
    and triggers when the cumulative 10-day residual ``sum(res[-10:]) >= +0.15 pp``.

    Validated in Bond Pattern Lab Iteration 23 (60/40 walk-forward on 30 SU26* TQOB,
    fee_bps=15.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    ALL=150, TR n=83 (+0.508%, WR=62.7%, PF=2.48), OOS n=67, WR=88.06%, avg=+0.5882%, PF=10.52
    across 10 months (9/10 pos; cal H1/H2=+0.719%/+0.394%, bt H1/H2=+0.744%/+0.438%,
    60/40bt=60 +0.504% PF=8.31 m=10, d260=43 +0.336% PF=4.49, 15/16 plateau w5..14 x thr 0.08..0.20,
    p_blk=0.0075 vs disjCTRL +0.343%, raw_dy10<0.15: +0.788% PF=41.00 p_blk=0.0005,
    low_beta=0 p_blk=0.0010, salience=1 p_blk=0.0130, stress+10/+20=+0.488%/+0.388%,
    next_close=+0.687%, xlag=+0.578%, h15=+0.426%, all 3 dur buckets >0,
    PORT26->27 Y20_iA Sh 5.17->5.20 Ca 8.28->8.93 DD -0.87%->-0.82%, NL4 5.28->5.35, MIX 4.86->4.94).
    Note: OPP<=-0.15 is also positive (+0.449%, p_blk=0.1154 — symmetric dislocation, cheap tail stronger).
    """
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 25 or not rgbi_bars or not ofz_curve_by_date:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    # Strictly causal LSC curve factors from ofz_curve_by_date up to prev.ts.date() (excl. cur bar).
    end_idx = len(bars) - 1
    start_idx = max(1, end_idx - 35)
    min_needed_date = bars[start_idx].ts.date()
    max_causal_date = prev.ts.date()
    curve_dates = sorted(d for d in ofz_curve_by_date if d <= max_causal_date)
    if len(curve_dates) < 2:
        return None
    # Keep only dates from the immediate predecessor of min_needed_date through max_causal_date.
    cut_pos = 0
    for idx_d, d in enumerate(curve_dates):
        if d >= min_needed_date:
            cut_pos = max(0, idx_d - 1)
            break
    else:
        return None
    x0 = math.log(3.0)
    lsc_coef: dict[date, tuple[float, float, float]] = {}
    for d in curve_dates[cut_pos:]:
        pts = [
            (math.log(pt_dur / 365.0), float(pt_yld))
            for _pt_tk, pt_dur, pt_yld in ofz_curve_by_date[d]
            if 120.0 <= pt_dur <= 2800.0 and 5.0 <= pt_yld <= 30.0
        ]
        if len(pts) < 10:
            continue
        beta = _bond_ols_fit([[1.0, x, x * x] for x, _ in pts], [y for _, y in pts], ridge=1e-6)
        if beta is not None:
            lsc_coef[d] = (
                beta[0] + beta[1] * x0 + beta[2] * x0 * x0,
                beta[1] + 2.0 * beta[2] * x0,
                beta[2],
            )
    lc_dates = sorted(lsc_coef)
    lsc_chg: dict[date, tuple[float, float, float]] = {}
    for k in range(1, len(lc_dates)):
        l0, s0, c0 = lsc_coef[lc_dates[k - 1]]
        l1, s1, c1 = lsc_coef[lc_dates[k]]
        if abs(l1 - l0) <= 1.5 and abs(s1 - s0) <= 2.0 and abs(c1 - c0) <= 2.0:
            lsc_chg[lc_dates[k]] = (l1 - l0, s1 - s0, c1 - c0)

    xs: list[list[float]] = []
    ys: list[float] = []
    for j in range(start_idx, end_idx):
        lsc = lsc_chg.get(bars[j].ts.date())
        y_prev = bars[j - 1].yield_close
        y_cur = bars[j].yield_close
        if lsc is None or y_prev is None or y_cur is None:
            continue
        dyj = float(y_cur) - float(y_prev)
        if abs(dyj) <= 1.5:
            xs.append([1.0, lsc[0], lsc[1], lsc[2]])
            ys.append(dyj)
    if len(xs) < 22:
        return None
    bd = _bond_ols_fit(xs, ys, ridge=1e-4)
    if bd is None:
        return None
    res_d = [
        y - (bd[0] + bd[1] * x[1] + bd[2] * x[2] + bd[3] * x[3])
        for x, y in zip(xs, ys, strict=True)
    ]
    dyres10 = sum(res_d[-10:])
    if dyres10 < 0.15:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Дешевизна ОФЗ к LSC-факторам (уровень/наклон/кривизна) 10д: {dyres10:+.3f} п.п. ≥ +0.15 (лаг)",
        f"Кросс-секционный OLS по кривой SU26* ({len(xs)} дн., без параметра tau)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_LSC_DYRES10_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _abdi_ranaldo_spread_pct(bars_win: Sequence[BondDailyBar]) -> float | None:
    """Abdi-Ranaldo (2017 RFS) low-frequency effective bid-ask spread estimate in percent."""
    if len(bars_win) < 6:
        return None
    s2_sum = 0.0
    count = 0
    for k in range(len(bars_win) - 1):
        b0 = bars_win[k]
        b1 = bars_win[k + 1]
        if b0.high <= 0.0 or b0.low <= 0.0 or b0.close <= 0.0 or b1.high <= 0.0 or b1.low <= 0.0:
            continue
        c0 = math.log(b0.close)
        eta0 = 0.5 * (math.log(b0.high) + math.log(b0.low))
        eta1 = 0.5 * (math.log(b1.high) + math.log(b1.low))
        s2_sum += 4.0 * (c0 - eta0) * (c0 - eta1)
        count += 1
    if count < 4:
        return None
    mean_s2 = s2_sum / count
    return math.sqrt(max(0.0, mean_s2)) * 100.0


def detect_bond_corp_abdi_ranaldo_comp_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect seasoned TQCB corporate bond Abdi-Ranaldo effective spread compression + absorption.

    Abdi & Ranaldo (2017 RFS) microstructure liquidity-recovery setup (pure OHLC stdlib, zero
    dependencies on curve/HPW/NUMTRADES/cmom60/gap_share): compares strictly lagged 5-bar
    ``bars[-7:-1]`` vs 20-bar ``bars[-22:-1]`` effective bid-ask spread (excluding current bar
    ``bars[-1]``) and triggers on ``AR5 / AR20 <= 0.55`` (with ``AR20 > 0.02%``) paired with
    an intraday absorption candle on seasoned bonds (``len(bars) >= 63``, avoiding the 2-3 month
    post-IPO stabilization air-pocket observed in ``i in 42..61``: ``p_blk=0.0005`` vs mature).

    Validated in Bond Pattern Lab Iteration 24 (60/40 walk-forward on ALL66 TQCB,
    fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    ALL=150, TR n=31 (+0.2162%, WR=58.1%, PF=1.49, m=6), OOS n=119, WR=84.03%, avg=+0.6284%,
    PF=6.28 across 10 months (9/10 pos; cal H1/H2=+0.771%/+0.584%, bt H1/H2=+0.735%/+0.524%,
    60/40bt=60 +0.524% PF=4.90, d260=112 +0.626%, stress+10/+20=+0.528%/+0.428% PF=4.91/3.79,
    dt5=+0.562%, dt2d=+0.604%, LOO=RU000A1082Y8 +0.589%, LOMO=2026-07 +0.558%, h15=+0.466%,
    next_close=+0.684% WR=88.1% PF=7.89, FILT40=+0.565%, ALLCAP=+0.504%, ex-SBER+SBSEC=+0.602%,
    sec8=+0.570%, 16/16 plateau w[15..30] x thr[0.50..0.80], p_iid=0.0045/p_blk=0.0100 vs mature
    disjCTRL (+0.364%), p_iid=0.0015/p_blk=0.0065 vs OPP>=1.30 (+0.331%), UQ=22 (+0.315% PF=2.28),
    PORT28->29 Y20 DD -0.79->-0.75% Ca 9.17->9.72 tot +7.89->+7.93%, NL4 Sh 5.24->5.27 Ca 9.35->10.02,
    F40 Sh 4.27->4.35).
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB") or tk.startswith("SU"):
        return None
    if len(bars) < 63 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rng = last.high - last.low
    if rng <= 1e-6:
        return None
    close_pos = (last.close - last.low) / rng
    lower_wick = (min(last.open, last.close) - last.low) / rng
    if not (close_pos >= 0.50 and (lower_wick >= 0.35 or last.close > last.open)):
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    ar20 = _abdi_ranaldo_spread_pct(bars[-22:-1])
    ar5 = _abdi_ranaldo_spread_pct(bars[-7:-1])
    if ar20 is None or ar5 is None or ar20 <= 0.02:
        return None
    ar_ratio = ar5 / ar20
    if ar_ratio > 0.55:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Сжатие спреда Abdi-Ranaldo: AR5/AR20 = {ar_ratio:.2f} ≤ 0.55 (AR5={ar5:.3f}%, AR20={ar20:.3f}%)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_AR_COMP_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )
def _compute_cmf_lagged(bars_win: Sequence[BondDailyBar], *, min_bars: int = 14) -> float | None:
    """Compute value-weighted Chaikin Money Flow (CLV) over a bar window (pure stdlib)."""
    num = 0.0
    den = 0.0
    cnt = 0
    for bar in bars_win:
        rng = bar.high - bar.low
        if rng <= 1e-6 or bar.value_rub <= 0.0:
            continue
        clv = (2.0 * bar.close - bar.high - bar.low) / rng
        num += clv * bar.value_rub
        den += bar.value_rub
        cnt += 1
    if cnt < min_bars or den <= 0.0:
        return None
    return num / den


def detect_bond_corp_cmf20_exhaust_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB selling exhaustion via strictly lagged Chaikin Money Flow (CMF20 <= -0.20).

    Sign-inverted OTC microstructure effect (pure OHLCV stdlib, zero dependencies on curve/HPW/
    NUMTRADES/cmom60/gap_share/AR5_20): sustained value-weighted closes near daily lows
    (``bars[-21:-1]``, excluding current bar ``bars[-1]``, ``CMF20 <= -0.20``) without credit
    break (``yield_close in [10, 20]``, ``RGBI 5d >= -0.6%``) capture institutional block
    distribution exhausting into dealer inventory before mean reversion. On the liquid sovereign
    order book (TQOB 1100-1500d), the sign flips strictly positive (``CMF20 >= +0.20``: +0.636%
    vs ``<= -0.20``: -0.474%).

    Validated in Bond Pattern Lab Iteration 25 (60/40 walk-forward on fresh 2026-12-29 ALL66 TQCB,
    fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    all=93, TR n=20 (+0.226%, m=4), OOS n=73, WR=80.8%, avg=+0.686%, PF=6.87 across 9 months
    (6/9 pos, maxT=0.42, H1/H2=+0.68%/+0.69%, UQ=28 +0.551%, p_iid=0.0005/p_blk=0.0005 vs disjCTRL
    +0.275%, p_iid=0.0030/p_blk=0.0010 vs OPP>=+0.20 +0.350%, passes all 6/6 2x2 confounders at
    p_blk<=0.0110, ALLCAP=+0.577%, FILT40=+0.644%, ex-SBER+SBSEC n=25 +0.734% PF=3.97 mI=0.28,
    next_close=+0.723%, lag_excl_cur=+0.647%, m62=+0.715%, d260=+0.667%, stress+10/+20=+0.586%/
    +0.486%, dt5=+0.589%, dt2d=+0.658%, LOO=ATOM +0.599%, LOMO=2026-10 +0.373%, 11/20 plateau).
    Improves PORT29->30: Y20 Sh 5.13->5.18, DD -0.75->-0.73%, Ca 9.81->10.10, tot +8.03->+8.08%,
    NL4 Ca 10.13->10.40, F40 Sh 4.09->4.13, CB Sh 4.66->4.81 Ca 7.80->8.51.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB") or tk.startswith("SU"):
        return None
    if len(bars) < 43 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    cmf20 = _compute_cmf_lagged(bars[-21:-1], min_bars=14)
    if cmf20 is None or cmf20 > -0.20:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Истощение продаж OTC (Chaikin Money Flow 20д = {cmf20:+.2f} ≤ −0.20)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., оборот {last.value_rub / 1e6:.0f} млн ₽",
        f"Стабильный фон RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_CMF20_EXHAUST_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_rsj_ex_rgbi(
    bars: Sequence[BondDailyBar],
    rgbi_by_date: Mapping[date, float],
    *,
    window: int,
    min_obs: int,
) -> float | None:
    """Compute Bollerslev-Li-Zhao (2020 RFS) Relative Signed Jump RSJ on ex-RGBI returns.

    Returns ``(RV_up - RV_dn) / (RV_up + RV_dn)`` in ``[-1, +1]`` using exact
    date-aligned bond-minus-RGBI daily close-to-close percentage returns over the
    last ``window`` sessions (requiring ``window + 1`` bars).
    """
    if len(bars) < window + 1:
        return None
    start = len(bars) - window
    rv_up = 0.0
    rv_dn = 0.0
    used = 0
    for k in range(start, len(bars)):
        b0 = bars[k - 1]
        b1 = bars[k]
        if b0.close <= 0.0 or b1.close <= 0.0:
            continue
        r0 = rgbi_by_date.get(b0.ts.date())
        r1 = rgbi_by_date.get(b1.ts.date())
        if r0 is None or r1 is None or r0 <= 0.0 or r1 <= 0.0:
            continue
        ex_ret = ((b1.close / b0.close) - 1.0) * 100.0 - ((r1 / r0) - 1.0) * 100.0
        if ex_ret > 0.0:
            rv_up += ex_ret * ex_ret
        elif ex_ret < 0.0:
            rv_dn += ex_ret * ex_ret
        used += 1
    rv = rv_up + rv_dn
    if used < min_obs or rv <= 1e-10:
        return None
    return (rv_up - rv_dn) / rv


def detect_bond_corp_rsj15_ex_rgbi_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB downside-jump mean-reversion via ex-RGBI RSJ15 (<= -0.35).

    Bollerslev-Li-Zhao (2020 RFS) Relative Signed Jump ``(RV_up - RV_dn) / RV`` on
    exact date-aligned bond-minus-RGBI daily returns over 15 sessions (pure stdlib,
    zero dependencies on curve/HPW/NUMTRADES/cmom60/gap_share/AR5_20/CMF20). Requires
    seasoning ``len(bars) >= 63`` to avoid the post-IPO air-pocket (bars 42..61).

    Validated in Bond Pattern Lab Iteration 26 (60/40 walk-forward on ALL66 TQCB,
    fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    all=297, TR n=100 (+0.445%, WR=64.0%, m=4), OOS n=197, WR=79.7%, avg=+0.601%,
    PF=8.46 across 10 months (8/10 pos, maxT=0.14, maxI=0.31, t2d=0.09,
    H1/H2=+0.68%/+0.52%, UQ=56/197 +0.399% PF=4.11, p_iid=p_blk=0.0005 vs CTRL
    +0.276% and OPP>=+0.35 +0.201%, passes 2x2 vs CMF20>-0.20/vol20<=0.25/cm60/gsh/
    mr20/ret20<0 at p_blk<=0.0200, ALLCAP=+0.395%, FILT40=+0.550%, sec8=+0.567%,
    ex-SBER=+0.569%, bt60/40=+0.489% PF=4.98, d260=+0.573%, next_close=+0.655%,
    lag=+0.552%, h15=+0.490%, stress+10/+20=+0.501%/+0.401%, dt5=+0.557%,
    dt2d=+0.651%, LOO=RU000A10AZ60 +0.572%, LOMO=2026-10 +0.535%, max corr=+0.31).
    Combined with bond_ofz_rsj20_ex_rgbi_s1100_long improves PORT30->32:
    Y20 Sh 5.28->5.34, DD -0.73%, Ca 10.30->10.35, tot +8.24->+8.28%,
    NL4 Sh 5.37->5.41, Ca 10.40->10.43, tot +8.32->+8.35%.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB") or tk.startswith("SU"):
        return None
    if len(bars) < 63 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    rsj15 = _compute_rsj_ex_rgbi(bars, rgbi_by_date, window=15, min_obs=12)
    if rsj15 is None or rsj15 > -0.35:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Перепроданность по знаковым скачкам к RGBI (RSJ 15д = {rsj15:+.2f} ≤ −0.35)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., оборот {last.value_rub / 1e6:.0f} млн ₽",
        f"Стабильный фон RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_RSJ15_EX_RGBI_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_ofz_rsj20_ex_rgbi_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ downside-jump mean-reversion via ex-RGBI RSJ20 (<= -0.45, 120-1100d).

    Bollerslev-Li-Zhao (2020 RFS) Relative Signed Jump ``(RV_up - RV_dn) / RV`` on
    exact date-aligned SU26*-minus-RGBI daily returns over 20 sessions (pure stdlib,
    zero dependencies on curve/HPW/NUMTRADES/absorption/vol/cmom60).

    Validated in Bond Pattern Lab Iteration 26 (60/40 walk-forward on 30 SU26* TQOB,
    fee_bps=15.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    all=176, TR n=99 (+0.712%, WR=72.7%, m=9), OOS n=77, WR=90.9%, avg=+0.664%,
    PF=25.23 across 7/7 positive months (maxT=0.25, t2d=0.10, H1/H2=+0.82%/+0.51%,
    UQ=4/77 +0.414%, p_iid=p_blk=0.0010 vs CTRL +0.346%, p_iid=0.0005/p_blk=0.0015
    vs OPP>=+0.45 +0.292%, SAL=0 outside salience_rgbi_s1100: SIG n=33 +0.845% vs
    CTRL n=523 +0.274% p_iid=p_blk=0.0005, bt60/40=+0.621% PF=22.62, d260=+0.543%,
    next_close=+0.730%, lag=+0.676%, h15=+0.460%, stress+10/+20=+0.564%/+0.464%,
    dt5=+0.581%, dt2d=+0.683%, LOO=SU26207RMFS9 +0.517%, LOMO=2026-03 +0.587%,
    max corr=+0.38). Standalone lift: PORT30->31 Y20 Sh 5.28->5.30, F40 4.21->4.27,
    OB12->13 Sh 3.71->3.74 Ca 11.00->11.12. Combined PORT30->32: Y20 Sh 5.28->5.34,
    Ca 10.30->10.35, tot +8.24->+8.28%, NL4 Sh 5.37->5.41.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 43 or not rgbi_bars:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    rsj20 = _compute_rsj_ex_rgbi(bars, rgbi_by_date, window=20, min_obs=14)
    if rsj20 is None or rsj20 > -0.45:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else (coupon_pct or 0.0)
    reasons = (
        f"Перепроданность ОФЗ по знаковым скачкам к RGBI (RSJ 20д = {rsj20:+.2f} ≤ −0.45)",
        f"Дюрация {dur:.0f} дн., доходность {last.yield_close:.2f}%, оборот {last.value_rub / 1e6:.0f} млн ₽",
        f"Стабильный фон RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_RSJ20_EX_RGBI_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_ex_rgbi_ulcer_index(
    bars: Sequence[BondDailyBar],
    rgbi_by_date: Mapping[date, float],
    *,
    window: int = 15,
    min_obs: int = 10,
) -> float | None:
    """Compute Ulcer Index (%) on the cumulative exact date-aligned ex-RGBI path."""
    if len(bars) < window + 1:
        return None
    ex_rets: list[float] = []
    start = len(bars) - window
    for idx in range(start, len(bars)):
        b0, b1 = bars[idx - 1], bars[idx]
        if b0.close <= 0.0 or b1.close <= 0.0:
            continue
        r0 = rgbi_by_date.get(b0.ts.date())
        r1 = rgbi_by_date.get(b1.ts.date())
        if r0 is None or r1 is None or r0 <= 0.0 or r1 <= 0.0:
            continue
        ex_rets.append(((b1.close / b0.close) - 1.0) * 100.0 - ((r1 / r0) - 1.0) * 100.0)
    if len(ex_rets) < min_obs:
        return None
    lvl = 100.0
    peak = 100.0
    sq_sum = 0.0
    count = 1
    for ret in ex_rets:
        lvl *= 1.0 + ret / 100.0
        if lvl > peak:
            peak = lvl
        dd_pct = ((lvl / peak) - 1.0) * 100.0 if peak > 0.0 else 0.0
        sq_sum += dd_pct * dd_pct
        count += 1
    return math.sqrt(sq_sum / count)


def _compute_rgbi_coskewness(
    bars: Sequence[BondDailyBar],
    rgbi_by_date: Mapping[date, float],
    *,
    window: int = 40,
    min_obs: int = 20,
) -> float | None:
    """Compute Harvey-Siddique (2000) systematic coskewness with exact date-aligned RGBI."""
    if len(bars) < window + 1:
        return None
    rb: list[float] = []
    rm: list[float] = []
    start = len(bars) - window
    for idx in range(start, len(bars)):
        b0, b1 = bars[idx - 1], bars[idx]
        if b0.close <= 0.0 or b1.close <= 0.0:
            continue
        r0 = rgbi_by_date.get(b0.ts.date())
        r1 = rgbi_by_date.get(b1.ts.date())
        if r0 is None or r1 is None or r0 <= 0.0 or r1 <= 0.0:
            continue
        rb.append(((b1.close / b0.close) - 1.0) * 100.0)
        rm.append(((r1 / r0) - 1.0) * 100.0)
    n = len(rb)
    if n < min_obs:
        return None
    mb = sum(rb) / n
    mm = sum(rm) / n
    sb = math.sqrt(sum((y - mb) ** 2 for y in rb) / n)
    vm = sum((x - mm) ** 2 for x in rm) / n
    if sb <= 1e-6 or vm <= 1e-6:
        return None
    return sum((y - mb) * ((x - mm) ** 2) for y, x in zip(rb, rm, strict=True)) / (n * sb * vm)


def detect_bond_corp_ex_ui15_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB recovery after sustained ex-RGBI drawdown pain (UI15 >= 0.60%).

    Computes the 15-session Ulcer Index on the cumulative exact date-aligned
    bond-minus-RGBI path (pure stdlib OHLC, zero dependencies on curve/HPW/
    NUMTRADES/cmom60/gap_share/AR5_20/CMF20/RSJ_EX) paired with an intraday
    absorption candle. Requires seasoning ``len(bars) >= 63`` to skip the
    post-IPO air-pocket (bars 42..61).

    Validated in Bond Pattern Lab Iteration 27 (60/40 walk-forward on ALL66 TQCB,
    fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    all=296, TR n=79 (+0.348%, WR=64.6%, m=7), OOS n=217, WR=75.6%, avg=+0.614%,
    PF=5.75 across 9 months (maxT=0.097, maxI=0.203, t2d=0.11, H1/H2=+0.827/+0.403,
    UQ=18/217 WR=94.4% +1.050% PF=63.29, p_blk=0.0005 vs CTRL +0.264%, p_blk=0.0045
    vs OPP<=0.25 +0.282%, 15/15 plateau w=15..30 x thr=0.45..0.65, 9/9 ex-active
    detector tests p_blk<=0.0030, lagged(excl cur)=+0.605% PF=5.86, bt60/40=+0.407%
    PF=3.30, d260=+0.599%, s10/s20=+0.514%/+0.414%, dt5=+0.570%, dt2d=+0.725%,
    LOO_tk=RU000A1082Y8 +0.582%, LOMO=2026-07 +0.524%, max corr=+0.458).
    Combined with bond_ofz_coskew40_rgbi_s1100_long lifts PORT32->34:
    Y20 Sh 5.35->5.41, tot +8.26->+8.60%, PF 3.73->3.84, F40 Sh 4.31->4.84.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB") or tk.startswith("SU"):
        return None
    if len(bars) < 63 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    ui15 = _compute_ex_rgbi_ulcer_index(bars, rgbi_by_date, window=15, min_obs=10)
    if ui15 is None or ui15 < 0.60:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Накопленная просадка к RGBI с выкупом (Ulcer Index 15д = {ui15:.2f}% ≥ 0.60%)",
        f"Поглощение (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%, оборот {last.value_rub / 1e6:.0f} млн ₽)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_EX_UI15_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_ofz_coskew40_rgbi_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ with positive Harvey-Siddique coskewness vs RGBI (40d >= +0.20).

    Systematic coskewness ``E[(r_b - mu_b)(r_m - mu_m)^2] / (std_b * var_m)`` on
    exact date-aligned 40-session returns captures bonds that cushion large RGBI
    swings (pure stdlib, zero dependencies on curve/HPW/NUMTRADES/absorption).

    Validated in Bond Pattern Lab Iteration 27 (60/40 walk-forward on 30 SU26* TQOB,
    fee_bps=15.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    all=300, TR n=109 (+0.577%, WR=62.4%, m=9), OOS n=191, WR=84.8%, avg=+0.518%,
    PF=7.95 across 8/8 positive months (maxT=0.236, t2d=0.06, H1/H2=+0.783/+0.257,
    UQ=27/191 WR=81.5% +0.345% PF=4.45, p_blk=0.0235 vs CTRL +0.329%, p_blk=0.0005
    vs OPP<=-0.20 +0.014%, 15/15 plateau w=30..50 x thr=0.15..0.35, lagged=+0.488%
    PF=6.87, next_close=+0.616% PF=11.64, bt60/40=+0.311% PF=3.68, d260=+0.301%,
    s10/s20=+0.418%/+0.318%, dt5=+0.479%, dt2d=+0.514%, LOO=SU26232RMFS7 +0.481%,
    LOMO=2026-03 +0.351%, <=600d=+0.750%, >600d=+0.434%, max corr=+0.459).
    Standalone lift PORT32->33: Y20 Sh 5.35->5.39, DD -0.73%, Ca 10.32->10.39,
    tot +8.26->+8.32%, NL4 Sh 5.42->5.45, OB Sh 3.74->3.77 Ca 11.12->11.23, F40 4.31->4.32.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 43 or not rgbi_bars:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    coskew40 = _compute_rgbi_coskewness(bars, rgbi_by_date, window=40, min_obs=20)
    if coskew40 is None or coskew40 < 0.20:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else (coupon_pct or 0.0)
    reasons = (
        f"Защитная коасимметрия ОФЗ к крупным колебаниям RGBI (coskew 40д = {coskew40:+.2f} ≥ +0.20)",
        f"Дюрация {dur:.0f} дн., доходность {last.yield_close:.2f}%, оборот {last.value_rub / 1e6:.0f} млн ₽",
        f"Стабильный фон RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_COSKEW40_RGBI_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_dg4_decel_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB credit G-spread widening deceleration (2nd deriv <= -0.20) with absorption.

    Uses strictly causal 4p NS+Coupon G-spread history from ``peer_g4_by_date``
    (zero extra HTTP / zero scanner changes):
    ``acc = (g[-1] - g[-6]) - (g[-6] - g[-11]) <= -0.20`` over the last 11 valid
    readings in ``[0.5, 5.5]`` inside the trailing 26 bars (requiring current date).

    Validated in Bond Pattern Lab Iteration 28 (60/40 walk-forward on ALL66 TQCB,
    fee_bps=25.0 + coupon NKD, next-open entry, m62 seasoning, exact aligned RGBI):
    all=165, TR n=47 (+0.487%, m=7), OOS n=118, WR=78.81%, avg=+0.693%, PF=6.21
    across 10 months (H1/H2=+0.941/+0.453%; NO-m62: all=197, OOS n=144 WR=70.83%
    +0.541% PF=3.99). Beats disjCTRL (+0.296%, p_blk=0.0010), OPP>=+0.20 (+0.382%,
    p_blk=0.0250), and passes 2x2 inside gspread_ac1<=-0.15 (p_blk=0.0130/0.0060),
    rsj15 (0.0020/0.0070), v20 (0.0020/0.0040); 20/20 plateau; 9/10 positive months;
    standalone lift PORT34->35: Sh 5.32->5.34, Ca 9.71->9.72, tot +8.35->+8.41%,
    NL4 5.34->5.36, F40 4.34->4.39.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB") or tk.startswith("SU"):
        return None
    if len(bars) < 63 or not rgbi_bars or not peer_g4_by_date:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon < 5.0:
        return None

    dur = last.duration_days if last.duration_days is not None else duration_days
    if dur is None or not (150.0 <= dur <= 950.0):
        return None
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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
    if close_pos < 0.50 or not (lower_wick >= 0.35 or last.close > last.open):
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    cur_entry = (peer_g4_by_date.get(cur_date) or {}).get(tk)
    if cur_entry is None or not (0.5 <= float(cur_entry[1]) <= 5.5):
        return None
    g_hist: list[float] = []
    for bar in bars[-26:]:
        entry_g = (peer_g4_by_date.get(bar.ts.date()) or {}).get(tk)
        if entry_g is not None and 0.5 <= float(entry_g[1]) <= 5.5:
            g_hist.append(float(entry_g[1]))
    if len(g_hist) < 11:
        return None
    dg_recent = g_hist[-1] - g_hist[-6]
    dg_prior = g_hist[-6] - g_hist[-11]
    dg4_acc = dg_recent - dg_prior
    if dg4_acc > -0.20:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Торможение расширения G-спреда 4p NS+Coupon (Δ²g4 = {dg4_acc:+.2f} п.п. ≤ −0.20)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_DG4_DECEL_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_dur_lag10_rgbi_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB lagging duration-matched RGBI 10-bar move (>= +0.25%) with absorption.

    Pure stdlib OTC repricing-lag detector (zero curve / HPW / peer_g4 / NUMTRADES deps):
    ``(dur / (4.2 * 365)) * rgbi_10d_pct - bond_10d_pct >= 0.25`` on exact date-aligned
    endpoints ``bars[-11].ts.date()`` and ``bars[-1].ts.date()``.

    Validated in Bond Pattern Lab Iteration 28 (60/40 walk-forward on ALL66 TQCB,
    fee_bps=25.0 + coupon NKD, next-open entry, m62 seasoning, exact aligned RGBI):
    all=174, TR n=49 (+0.441%, WR=67.3%, m=7), OOS n=125, WR=69.60%, avg=+0.568%,
    PF=4.06 across 9 months (maxT=0.120, H1/H2=+0.818/+0.432%; NO-m62: all=195,
    OOS n=139 WR=66.91% +0.497% PF=3.27 m=10). Beats disjCTRL (+0.308%, p_blk=0.0065)
    and OPP<=-0.25 (+0.361%, p_iid=0.0300, p_blk=0.0625); 25/25 plateau across
    lag=8..14 x thr=0.15..0.35 (+0.42..+0.67%, PF=2.7..5.0); s10/s20=+0.468/+0.368%,
    dt5=+0.498%, dt2d=+0.565%, exSB=+0.531%, nc=+0.590%, d260=+0.564%, bt=+0.496%;
    standalone lift PORT34->35: Sh 5.32->5.39, Ca 9.71->9.91, tot +8.35->+8.52%,
    PF 3.72->3.84, NL4 5.34->5.40, F40 4.34->4.38. Pair PORT34->36 with dg4_decel:
    Sh 5.32->5.40, Ca 9.71->9.92, tot +8.35->+8.58%, PF 3.72->3.86, NL4 5.41, F40 4.42.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB") or tk.startswith("SU"):
        return None
    if len(bars) < 63 or not rgbi_bars:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon < 5.0:
        return None

    dur = last.duration_days if last.duration_days is not None else duration_days
    if dur is None or not (150.0 <= dur <= 950.0):
        return None
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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
    if close_pos < 0.50 or not (lower_wick >= 0.35 or last.close > last.open):
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    lag_bar = bars[-11]
    if lag_bar.close <= 0.0:
        return None
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    rgbi_prev10 = rgbi_by_date.get(lag_bar.ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev10 is None or rgbi_prev5 <= 0.0 or rgbi_prev10 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    rgbi_ret_10d = ((rgbi_cur - rgbi_prev10) / rgbi_prev10) * 100.0
    bond_ret_10d = ((last.close - lag_bar.close) / lag_bar.close) * 100.0
    expected_10d = (dur / (_RGBI_PROXY_DURATION_YEARS * 365.0)) * rgbi_ret_10d
    dur_lag10 = expected_10d - bond_ret_10d
    if dur_lag10 < 0.25:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Отставание от дюрационно-взвешенного RGBI за 10д ({dur_lag10:+.2f}% ≥ +0.25%)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_DUR_LAG10_RGBI_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_ex_sflow20_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB after persistent lagged 20-bar negative signed log-value flow vs RGBI.

    Pure stdlib OTC flow-exhaustion detector (zero curve / HPW / peer_g4 / NUMTRADES /
    candle-absorption deps): over strictly lagged ``bars[-21:-1]`` (excluding current bar),
    ``sum(sign(r_bond - r_RGBI) * ln(max(1, value_rub/1e6))) / sum(ln(max(1, value_rub/1e6))) <= -0.30``
    on exact date-aligned pairs (``cnt >= 14``).

    Validated in Bond Pattern Lab Iteration 29 (60/40 walk-forward on ALL66 TQCB,
    fee_bps=25.0 + coupon NKD, next-open entry, m62 seasoning, exact aligned RGBI):
    all=73, TR n=38 (+0.349%, m=4), OOS n=35, WR=82.86%, avg=+0.765%, PF=6.09 across
    9 months (8/9 pos, maxT=0.229, H1/H2=+0.729/+0.795%; NO-m62: all=77, OOS n=38
    WR=84.2% +0.788% PF=6.69). Beats disjCTRL (+0.325%, p_iid=0.0020, p_blk=0.0005)
    and OPP>=+0.30 (+0.400%, dSh=-0.35); 16/16 interior plateau w=15..30 x thr=-0.20..-0.35;
    5/5 ex-active p_blk<=0.0280 (ex cmf20 0.0105, rsj15 0.0280, ex_ui15 0.0025,
    updn_asym 0.0010, dur_lag10 0.0020); ultra-low max corr +0.392 (gap_share);
    s10/s20=+0.665/+0.565%, dt5=+0.588%, dt2d=+0.869%, LOO=RU000A105VQ5 (+0.627%),
    LOMO=2026-10 (+0.666%), FILT40=+0.810%, sec8=+0.762%, exSB=+0.757%, nc=+0.880%,
    d260=+0.769%, bt=30 (+0.794% PF=7.3), ALLCAP=+0.543%, h15=+0.580%.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB") or tk.startswith("SU"):
        return None
    if len(bars) < 63 or not rgbi_bars:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon < 5.0:
        return None

    dur = last.duration_days if last.duration_days is not None else duration_days
    if dur is None or not (150.0 <= dur <= 950.0):
        return None
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    sf_num = 0.0
    sf_den = 0.0
    sf_cnt = 0
    for k in range(len(bars) - 21, len(bars) - 1):
        b0 = bars[k - 1]
        b1 = bars[k]
        g0 = rgbi_by_date.get(b0.ts.date())
        g1 = rgbi_by_date.get(b1.ts.date())
        if g0 is None or g1 is None or g0 <= 0.0 or b0.close <= 0.0 or b1.value_rub <= 0.0:
            continue
        ex_r = (b1.close / b0.close - 1.0) - (g1 / g0 - 1.0)
        lw = math.log(max(1.0, b1.value_rub / 1_000_000.0))
        sf_num += (1.0 if ex_r > 0.0 else (-1.0 if ex_r < 0.0 else 0.0)) * lw
        sf_den += lw
        sf_cnt += 1
    if sf_cnt < 14 or sf_den <= 0.0:
        return None
    sflow20 = sf_num / sf_den
    if sflow20 > -0.30:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Истощение знакового потока к RGBI (20д лаг, ln-оборот): {sflow20:+.2f} (≤ −0.30)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., купон {eff_coupon:.2f}%",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_EX_SFLOW20_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_ofz_curve_skew_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ (120-1100d) during left-tail NS3 curve residual skew (mean - median <= -0.05 pp).

    Reuses existing ``ofz_curve_by_date`` (zero extra HTTP / scanner changes): fits causal
    3-parameter Nelson-Siegel (``tau=1.8y``) to SU26* points on exact ``last.ts.date()`` and
    measures ``mean(ytm - NS3) - median(ytm - NS3)``. When squeezed benchmark issues pull the
    curve mean >=5 bps below the median, bulk short/mid SU26* issues revert higher.

    Validated in Bond Pattern Lab Iteration 29 (60/40 walk-forward, fee_bps=15.0 + NKD,
    next-open entry, exact aligned RGBI 5d >= -0.6%, h=20):
    all=126, TR n=72 (+1.499%, m=2), OOS n=54, WR=94.44%, avg=+0.893%, PF=107.45 across
    5/5 pos months (maxT=0.185, H1/H2=+1.097/+0.406%). Beats disjCTRL (+0.338%, pi=pb=0.0005)
    and OPP>=+0.05 (FAIL: n=18 +0.203% m=3); 6/6 monotone plateau thr=-0.030..-0.055
    (+0.572..+0.971%, PF=8.7..107.5, nc=+0.704..+1.086%); 6/7 ex-active p_blk<=0.0045
    (ex HPW_s1500: n=50/54 +0.910% vs +0.309% pb=0.0005); s10/s20=+0.793/+0.693%,
    dt5=+0.813%, dt2d=+0.842%, LOO=SU26212 (+0.854%), LOMO=2026-03 (+0.435%), d260=+0.435%,
    bt=51 (+0.852% PF=96.9), h15=+0.828% PF=50.0, UQ=5/54 (+0.693%).
    """
    _ = (ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 43 or not rgbi_bars or not ofz_curve_by_date:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    pts = ofz_curve_by_date.get(cur_date)
    if not pts:
        return None
    valid_pts = [(float(d_), float(y_)) for _t, d_, y_ in pts if float(d_) >= 120.0 and 5.0 <= float(y_) <= 30.0]
    beta = _fit_nelson_siegel(valid_pts, tau_years=_OFZ_NS_TAU_YEARS)
    if beta is None:
        return None
    resids: list[float] = []
    for d_, y_ in valid_pts:
        hat = _eval_nelson_siegel(beta, d_, tau_years=_OFZ_NS_TAU_YEARS)
        if hat is not None:
            resids.append(y_ - hat)
    if len(resids) < 8:
        return None
    curve_skew = (sum(resids) / len(resids)) - statistics.median(resids)
    if curve_skew > -0.05:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Левосторонняя асимметрия остатков кривой ОФЗ NS3 (mean−median = {curve_skew:+.3f} п.п. ≤ −0.05)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.)",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_CURVE_SKEW_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _rgbi_high_vol_regime(
    rgbi_bars: Sequence[DailyBar],
    cur_date: date,
    *,
    rv_window: int = 10,
    med_window: int = 60,
    min_history: int = 30,
) -> tuple[bool, float, float] | None:
    """Strictly causal high-volatility RGBI regime check (rv10 > median of prior <=60 rv10 values)."""
    if len(rgbi_bars) < rv_window + min_history + 1:
        return None
    # Ensure ascending chronological order and restrict to dates <= cur_date
    ordered = sorted((b for b in rgbi_bars if b.close > 0.0 and b.ts.date() <= cur_date), key=lambda b: b.ts.date())
    if len(ordered) < rv_window + min_history + 1 or ordered[-1].ts.date() != cur_date:
        return None
    rets: list[float] = [
        ((float(ordered[k].close) / float(ordered[k - 1].close)) - 1.0) * 100.0
        for k in range(1, len(ordered))
    ]
    rv_hist: list[float] = []
    # Compute rolling rv_window population std ending at each index in rets
    min_obs = max(6, int(0.8 * rv_window))
    for end_idx in range(rv_window - 1, len(rets)):
        seg = rets[end_idx - rv_window + 1 : end_idx + 1]
        if len(seg) < min_obs:
            continue
        mu = sum(seg) / len(seg)
        rv = math.sqrt(sum((x - mu) ** 2 for x in seg) / len(seg))
        rv_hist.append(rv)
    if len(rv_hist) < min_history + 1:
        return None
    rv_cur = rv_hist[-1]
    prior = rv_hist[-(med_window + 1) : -1]
    med_rv = float(statistics.median(prior))
    if med_rv <= 0.0:
        return None
    return (rv_cur > med_rv, rv_cur, med_rv)


def _lagged_dur_rgbi_gap(
    bars: Sequence[BondDailyBar],
    rgbi_by_date: Mapping[date, float],
    dur_days: float,
    *,
    lag_days: int = 10,
) -> float | None:
    """Strictly lagged duration-matched RGBI repricing gap excluding current bar."""
    end_idx = len(bars) - 2
    beg_idx = end_idx - lag_days
    if beg_idx < 0:
        return None
    b_beg = bars[beg_idx]
    b_end = bars[end_idx]
    if b_beg.close <= 0.0 or b_end.close <= 0.0:
        return None
    g_beg = rgbi_by_date.get(b_beg.ts.date())
    g_end = rgbi_by_date.get(b_end.ts.date())
    if g_beg is None or g_end is None or g_beg <= 0.0:
        return None
    rgbi_ret = ((g_end / g_beg) - 1.0) * 100.0
    bond_ret = ((b_end.close / b_beg.close) - 1.0) * 100.0
    expected = (dur_days / (_RGBI_PROXY_DURATION_YEARS * 365.0)) * rgbi_ret
    return expected - bond_ret


def detect_bond_corp_hv_dur_lag10_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB lagging duration-matched RGBI during high-vol RGBI regimes.

    Pure stdlib non-linear cross-board mechanism (zero curve / HPW / peer_g4 / NUMTRADES deps):
    requires elevated RGBI realized volatility (``rv10 > median60(rv10)``, strictly causal) AND
    strictly lagged 10-bar duration-matched lag ``(dur/(4.2*365))*rgbi_10d - bond_10d >= +0.25%``
    on exact date-aligned endpoints ``bars[-12]..bars[-2]`` plus candle absorption and ``m62``.

    Validated in Bond Pattern Lab Iteration 30 (60/40 walk-forward on ALL66 TQCB,
    fee_bps=25.0 + coupon NKD, next-open entry, m62 seasoning, exact aligned RGBI):
    prod parity all=100, TR n=21 (+0.481%, WR=81.0%, PF=3.22, m=3), OOS n=79, WR=68.35%,
    avg=+0.613%, PF=5.23 across 7 months (maxT=0.152, H1/2=+0.747/+0.404; research without
    bars[-6]/jump guards all=102, OOS=81 WR=70.37% +0.659% PF=5.74 CAL_H1/2=+0.798/+0.542).
    Beats disjCTRL (+0.361%, p_iid=0.0035, p_blk=0.0125), OPP<=-0.25 (+0.101%, PF=1.32,
    p_iid=0.0125, p_blk=0.0385), low-vol twin (+0.354%, p_iid=0.0265), and ex-dur_lag10
    (33/81, +0.579% vs +0.348%, p_blk=0.0235). 16/16 plateau on lag=7..14 x thr=0.15..0.35
    AND 16/16 plateau on med_w=30..60 x rv_ratio=0.9..1.2. Max entry-PnL corr +0.355
    (+0.267 vs dur_lag10). Standalone PORT38->39: Sh 5.30->5.36 (+0.06), Ca 9.68->9.87,
    tot +8.32%->+8.49% (+0.17%), NL4 5.31->5.37, F40 4.32->4.35.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB") or tk.startswith("SU"):
        return None
    if len(bars) < 63 or not rgbi_bars:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon < 5.0:
        return None

    dur = last.duration_days if last.duration_days is not None else duration_days
    if dur is None or not (150.0 <= dur <= 950.0):
        return None
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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
    if close_pos < 0.50 or not (lower_wick >= 0.35 or last.close > last.open):
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    hv_info = _rgbi_high_vol_regime(rgbi_bars, cur_date, rv_window=10, med_window=60, min_history=30)
    if hv_info is None or not hv_info[0]:
        return None
    _, rv_cur, med_rv = hv_info

    lag10 = _lagged_dur_rgbi_gap(bars, rgbi_by_date, dur, lag_days=10)
    if lag10 is None or lag10 < 0.25:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Лаг догона к RGBI 10д (лаг t−12..t−2): {lag10:+.2f}% (≥ +0.25%) при высокой волат. RGBI (rv10 {rv_cur:.2f}% > {med_rv:.2f}%)",
        f"Свеча выкупа (позиция {close_pos:.0%}, нижн. тень {lower_wick:.0%}), дюрация {dur:.0f} дн., yld {last.yield_close:.2f}%",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_HV_DUR_LAG10_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_ofz_hv_dur_lag10_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ (120-1100d) lagging duration-matched RGBI during high-vol RGBI regimes.

    Cross-board twin of ``bond_corp_hv_dur_lag10_absorb_long`` (pure stdlib, zero curve / HPW /
    NUMTRADES / candle-absorption deps): elevated RGBI realized volatility (``rv10 > median60``)
    AND strictly lagged 10-bar duration-matched lag ``>= +0.25%`` on exact date-aligned endpoints
    ``bars[-12]..bars[-2]``.

    Validated in Bond Pattern Lab Iteration 30 (60/40 walk-forward, fee_bps=15.0 + NKD,
    next-open entry, exact aligned RGBI 5d >= -0.6%, h=20):
    prod parity all=108, TR n=74 (+0.715%, WR=70.3%, PF=3.23, m=8), OOS n=34, WR=79.41%,
    avg=+0.652%, PF=9.07 across 5 months (maxT=0.324, H1/2=+0.554/+0.970; research without
    bars[-6]/jump guards all=114, OOS=40 WR=80.00% +0.658% PF=10.16 5/5 pos months).
    Beats disjCTRL (+0.365%, p_iid=0.0115, p_blk=0.0190), OPP<=-0.25 (+0.371%, p_iid=0.0275,
    p_blk=0.0460), and low-vol twin (+0.173%, p_iid=0.0210, p_blk=0.0265). 16/16 plateau on
    lag=7..14 x thr=0.15..0.35 and 14/14 plateau on med_w=30..60 x rv_ratio=0.9..1.2.
    Near-zero correlation vs all 38 active detectors (max entry-PnL corr +0.063!).
    PORT38+ DD -0.79%->-0.74%, Ca 9.68->10.37 (+0.69), tot +8.32%->+8.35%.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 43 or not rgbi_bars:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    hv_info = _rgbi_high_vol_regime(rgbi_bars, cur_date, rv_window=10, med_window=60, min_history=30)
    if hv_info is None or not hv_info[0]:
        return None
    _, rv_cur, med_rv = hv_info

    lag10 = _lagged_dur_rgbi_gap(bars, rgbi_by_date, dur, lag_days=10)
    if lag10 is None or lag10 < 0.25:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Лаг догона ОФЗ SU26* к RGBI 10д (лаг t−12..t−2): {lag10:+.2f}% (≥ +0.25%) при высокой волат. RGBI (rv10 {rv_cur:.2f}% > {med_rv:.2f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.)",
        f"Стабильный RGBI 5д ({rgbi_ret_5d:+.2f}%), оборот {last.value_rub / 1e6:.0f} млн ₽",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_HV_DUR_LAG10_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_ofz_ex_ui15_absorb_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect short/mid-duration OFZ SU26* absorption after lagged ex-RGBI drawdown pain.

    Cross-board twin of ``detect_bond_corp_ex_ui15_absorb_long`` (Iter 27): pure stdlib OHLC,
    reusing ``_compute_ex_rgbi_ulcer_index`` on the strictly lagged slice ``bars[:-1]``
    (excludes current bar ``bars[-1]``, window=15, min_obs=10, ``UI15 >= 0.40%``) paired
    with an intraday absorption candle (``close_pos >= 0.50``, ``lower_wick >= 0.35`` or
    green candle). Zero dependencies on curve fits, HPW, NUMTRADES, or scanner changes.

    Validated in Bond Pattern Lab Iteration 31 (60/40 walk-forward on 30 SU26* TQOB,
    fee_bps=15.0 + coupon NKD, next-open entry, exact date-aligned RGBI, 120-1100d, h=20):
    prod parity (with jump guards): ALL=395, TR n=291 (+0.572%, WR=65.98%, PF=3.47, m=13),
    OOS n=104, WR=93.27%, avg=+0.838%, PF=137.43 across 8 months (mT=0.183,
    H1/H2=+1.041%/+0.473%); research (no jump guards): ALL=415, OOS=121 WR=93.4%
    +0.819% PF=127.43 (7/8 pos mo, BT60/40=+0.954% PF=111.32, nc=+0.898%, d260=+0.641%,
    s10/s20=+0.719%/+0.619%, dt5=+0.768%, dt2d=+0.762%, LOO=SU26232RMFS7 +0.784%,
    LOMO=2026-03 +0.676%, CTRL=+0.197% pi=pb=0.0005, OPP<0.25=+0.151% pi=pb=0.0005,
    25/25 plateau w=10..25 x thr=0.30..0.50, 9/9 2x2 confounder cells pb=0.0005..0.0460,
    7/7 ex-active pi=pb=0.0005, EX-ALL16_TQOB: 9/121 +0.846% vs -0.472% pb=0.0006,
    OB16->17 Sh +0.07 Ca +0.25, F40 +0.07).
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 43 or not rgbi_bars:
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

    bar_rng = last.high - last.low
    if bar_rng <= 1e-6:
        return None
    close_pos = (last.close - last.low) / bar_rng
    lower_wick = (min(last.open, last.close) - last.low) / bar_rng
    is_green = last.close > last.open
    if close_pos < 0.50 or not (lower_wick >= 0.35 or is_green):
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    ui15 = _compute_ex_rgbi_ulcer_index(bars[:-1], rgbi_by_date, window=15, min_obs=10)
    if ui15 is None or ui15 < 0.40:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Накопленная просадка ОФЗ SU26* к RGBI с выкупом (лаг Ulcer Index 15д = {ui15:.2f}% ≥ 0.40%)",
        f"Поглощение (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%, оборот {last.value_rub / 1e6:.0f} млн ₽)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.), RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_EX_UI15_ABSORB_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_ew5_orth_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB setup via frozen 1/N 5-factor orthogonal score (NO noise_rel/curve).

    Track VII (DeMiguel-Garlappi-Uppal 2009): equal-weighted, fixed-scale (zero fitted
    weights) composite over five strictly lagged (``bars[:-1]``, excluding current bar
    ``bars[-1]``) pure-OHLCV+RGBI factors, with zero dependencies on ``ofz_curve_by_date``,
    HPW ``noise_rel``, ``peer_g4``, ``peer_cmom60``, ``NUMTRADES``, or absorption candle:
      1. ``ex_ui15`` (ex-RGBI Ulcer Index 15d stress): ``clamp3((ui15 - 0.40) / 0.30)``
      2. ``rsj15_ex_rgbi`` (negative signed jump 15d): ``clamp3((-rsj15 - 0.15) / 0.30)``
      3. ``cmf20`` (negative Chaikin Money Flow 20d): ``clamp3((-cmf20 - 0.10) / 0.25)``
      4. ``dur_lag10`` (duration-matched 10d RGBI lag): ``clamp3((dlag10 - 0.10) / 0.35)``
      5. ``lambda_asym`` (log Kyle/Amihud λ_up/λ_dn 20d): ``clamp3(log(clamp(λ,0.2,5))/0.50)``
    Triggers when the mean of all five scores is ``>= +0.40`` (``len(bars) >= 63``).

    Validated in Bond Pattern Lab Iteration 32 (60/40 walk-forward on ALL66 TQCB,
    fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned RGBI, yld 10-20%, h=20):
    exact prod parity: ALL=274, TR=95 (+0.483%, WR=68.42%, PF=2.65, m=6), OOS=179
    (WR=73.18%, +0.469%, PF=4.48, m=10, pos=7/10, mT=0.145, mI=0.285, t2d=0.084,
    H1/H2=+0.618%/+0.364%, s10/s20=+0.369%/+0.269%, vs CTRL +0.288% pi=0.0080/pb=0.0395,
    vs <0.0 +0.240% pi=0.0020/pb=0.0070, vs OPP<=-0.40 +0.241% pi=0.0030/pb=0.0190,
    EX-ALL24_TQCB: UQ=8 +0.484% vs 185 -0.069% pi=0.0550/pb=0.0610, LOFO 5/5 PASS
    +0.359%..+0.530% PF=2.75..6.15, drop ui15=+0.477% PF=4.61; PORT41->42 neutral
    Sh=5.20 DD=-0.74% Ca=10.25 tot=+8.25% PF=3.79 NL4=5.21 F40=4.19).
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB") or tk.startswith("SU"):
        return None
    if len(bars) < 63 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.6:
        return None

    lag_bars = bars[:-1]
    ui15 = _compute_ex_rgbi_ulcer_index(lag_bars, rgbi_by_date, window=15, min_obs=10)
    rsj15 = _compute_rsj_ex_rgbi(lag_bars, rgbi_by_date, window=15, min_obs=12)
    cmf20 = _compute_cmf_lagged(lag_bars[-20:], min_bars=14)
    if ui15 is None or rsj15 is None or cmf20 is None:
        return None

    b0 = bars[-12]
    b1 = bars[-2]
    if b0.close <= 0.0 or b1.close <= 0.0:
        return None
    r0 = rgbi_by_date.get(b0.ts.date())
    r1 = rgbi_by_date.get(b1.ts.date())
    if r0 is None or r1 is None or r0 <= 0.0 or r1 <= 0.0:
        return None
    rgbi_10d = ((r1 / r0) - 1.0) * 100.0
    bond_10d = ((b1.close / b0.close) - 1.0) * 100.0
    dur_lag10 = (dur / (4.2 * 365.0)) * rgbi_10d - bond_10d

    pi_up: list[float] = []
    pi_dn: list[float] = []
    for j in range(len(bars) - 21, len(bars) - 1):
        prev_c = bars[j - 1].close
        cur_b = bars[j]
        val_mln = cur_b.value_rub / 1_000_000.0
        if prev_c <= 0.0 or cur_b.close <= 0.0 or val_mln <= 0.1:
            continue
        dret = ((cur_b.close / prev_c) - 1.0) * 100.0
        if abs(dret) <= 1e-4 or abs(dret) > 8.0:
            continue
        lam = abs(dret) / val_mln
        if dret > 0.0:
            pi_up.append(lam)
        else:
            pi_dn.append(lam)
    if len(pi_up) < 5 or len(pi_dn) < 5:
        return None
    med_dn = statistics.median(pi_dn)
    med_up = statistics.median(pi_up)
    if med_dn <= 1e-8:
        return None
    lam_asym = med_up / med_dn

    f_ui = _clamp3((ui15 - 0.40) / 0.30)
    f_rsj = _clamp3((-rsj15 - 0.15) / 0.30)
    f_cmf = _clamp3((-cmf20 - 0.10) / 0.25)
    f_dl = _clamp3((dur_lag10 - 0.10) / 0.35)
    f_lam = _clamp3(math.log(max(0.2, min(5.0, lam_asym))) / 0.50)
    ew5_score = (f_ui + f_rsj + f_cmf + f_dl + f_lam) / 5.0
    if ew5_score < 0.40:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Замороженный 1/N ортогональный скор ({ew5_score:+.2f} ≥ +0.40; без noise_rel и кривой ОФЗ)",
        f"UI15={ui15:.2f}%, RSJ15={rsj15:+.2f}, CMF20={cmf20:+.2f}, lag10={dur_lag10:+.2f}%, λ={lam_asym:.2f}×",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., оборот {last.value_rub / 1e6:.0f} млн ₽, RGBI 5д ({rgbi_ret_5d:+.2f}%)",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_EW5_ORTH_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _lo_mackinlay_variance_ratio(rs: Sequence[float], *, k: int = 5) -> float | None:
    """Pure-stdlib Lo-MacKinlay (1988) overlapping variance ratio VR(k)."""
    n = len(rs)
    if k < 2 or n < max(16, k * 4):
        return None
    mu = sum(rs) / n
    centered = [r - mu for r in rs]
    s1_sq = sum(c * c for c in centered) / (n - 1)
    if s1_sq <= 1e-10:
        return None
    run = sum(centered[:k])
    sum_k_sq = run * run
    for j in range(k, n):
        run += centered[j] - centered[j - k]
        sum_k_sq += run * run
    denom = k * (n - k + 1) * (1.0 - k / n)
    if denom <= 1e-6:
        return None
    return (sum_k_sq / denom) / s1_sq


def detect_bond_corp_g4_vr5_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB in a mean-reverting G-spread regime via Lo-MacKinlay VR(5) <= 0.65.

    Validated in Bond Pattern Lab Iteration 33 (Track II/VI econometrics — Lo & MacKinlay 1988
    overlapping variance ratio on lagged 4p NS+Coupon Δg4 credit spread changes, zero scanner
    edits — reuses ``peer_g4_by_date``; 60/40 walk-forward on ALL66 clean fixed-coupon RUB TQCB,
    fee_bps=25.0 + coupon NKD, next-open entry, exact date-aligned RGBI):
    w65 prod-parity TR n=72 (+0.427%), OOS n=200 (+0.613%, PF=4.98); full-series research
    TR n=71 (+0.454%, WR=69.0%, PF=2.53), OOS n=202 (WR=75.7%, +0.608%, PF=4.82, m=10, mT=0.12,
    H1/H2=+0.608/+0.608%), OPP>=1.00=-0.037% (p_iid=0.0005, p_blk=0.0005), CTR=+0.239%
    (p_iid=0.0005, p_blk=0.0030), 43/45 plateau across w in (30,40,50) x k in (2..6) x thr
    in (0.55,0.65,0.75), 2x2 independent of AC1(Δg4)>-0.15 (+0.642% vs +0.182%, p_blk=0.0090),
    10/11 ex-active p_blk<=0.0140, improves PORT42->43 on all 7 metrics (Sh 5.20->5.23,
    DD -0.74%, Ca 10.25->10.37, tot +8.25%->+8.40%, PF 3.79->3.88, NL4 +0.03, CB +0.11, F40 +0.04).
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 63 or not rgbi_bars or not peer_g4_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    cur_date = last.ts.date()
    rgbi_cur = rgbi_by_date.get(cur_date)
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    # Strictly lagged 4p NS+Coupon G-spread first differences (excludes current bar bars[-1]).
    w_start = max(0, len(bars) - 65)
    dgs: list[float] = []
    prev_g: float | None = None
    for bk in bars[w_start:-1]:
        entry_g = peer_g4_by_date.get(bk.ts.date(), {}).get(tk)
        if entry_g is not None and 0.5 <= float(entry_g[1]) <= 5.5:
            gk = float(entry_g[1])
            if prev_g is not None and abs(gk - prev_g) <= 1.5:
                dgs.append(gk - prev_g)
            prev_g = gk
        else:
            prev_g = None
    vr5 = _lo_mackinlay_variance_ratio(dgs[-40:], k=5)
    if vr5 is None or vr5 > 0.65:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Возвратный режим G-спреда Lo-MacKinlay: VR(5)={vr5:.2f} ≤ 0.65 ({len(dgs[-40:])} Δg4)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_G4_VR5_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _corwin_schultz_pair_spread_pct(h0: float, l0: float, h1: float, l1: float) -> float | None:
    """Pure-stdlib 2-day Corwin-Schultz (2012) implied bid-ask spread in percent (>= 0)."""
    if h0 <= 0.0 or l0 <= 0.0 or h1 <= 0.0 or l1 <= 0.0 or h0 < l0 or h1 < l1:
        return None
    b1 = math.log(h0 / l0)
    b2 = math.log(h1 / l1)
    beta = b1 * b1 + b2 * b2
    gamma = math.log(max(h0, h1) / min(l0, l1)) ** 2
    if beta <= 1e-14 and gamma <= 1e-14:
        return 0.0
    alpha = (math.sqrt(2.0 * beta) - math.sqrt(beta)) / _CS_K - math.sqrt(gamma / _CS_K)
    if alpha <= 0.0:
        return 0.0
    ea = math.exp(min(alpha, 5.0))
    return 2.0 * (ea - 1.0) / (1.0 + ea) * 100.0


def _cs_tightening_z5(hist: Sequence[BondDailyBar]) -> float | None:
    """Strictly lagged standardized 5d vs prior-5d Corwin-Schultz tightening (-Δlog(CS)/(σ·√2))."""
    if len(hist) < 22:
        return None
    csd: list[float | None] = [None]
    for j in range(1, len(hist)):
        pb, b = hist[j - 1], hist[j]
        csd.append(_corwin_schultz_pair_spread_pct(pb.high, pb.low, b.high, b.low))
    cn = [x for x in csd[-5:] if x is not None]
    co = [x for x in csd[-10:-5] if x is not None]
    if len(cn) < 4 or len(co) < 4:
        return None
    mn = max(0.05, sum(cn) / len(cn))
    mo = max(0.05, sum(co) / len(co))
    dcs = -math.log(mn / mo)
    lc = [
        math.log(max(0.05, csd[j]) / max(0.05, csd[j - 1]))
        for j in range(len(csd) - 20, len(csd))
        if j >= 2 and csd[j] is not None and csd[j - 1] is not None
    ]
    if len(lc) < 14:
        return None
    sd = math.sqrt(sum(x * x for x in lc) / len(lc))
    if sd <= 0.05:
        return None
    return dcs / (sd * math.sqrt(2.0))


def _ols_residuals_1f(xs: Sequence[float], ys: Sequence[float]) -> list[float]:
    """Pure-stdlib 1-factor OLS residuals y - (alpha + beta * x)."""
    n = len(xs)
    if n < 16 or len(ys) != n:
        return []
    mx = sum(xs) / n
    my = sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    if sxx <= 1e-10:
        return []
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    beta = sxy / sxx
    alpha = my - beta * mx
    return [y - (alpha + beta * x) for x, y in zip(xs, ys, strict=True)]


def detect_bond_corp_cs_tight_z5_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB with normalized Corwin-Schultz spread tightening + absorption.

    Validated in Bond Pattern Lab Iteration 34 (Track IV microstructure — Corwin & Schultz 2012
    high-low implied bid-ask spread tightening Z-score ``dcs5_z >= +0.50``, strictly lagged
    ``<= bars[-2]``, zero curves / zero ``peer_g4_by_date`` / zero ``NUMTRADES``; 60/40
    walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + coupon NKD, next-open):
    m42 w65 prod-parity ALL=88, TR n=15 (+0.629%, WR=73.3%, PF=4.40, m=5, mT=0.33),
    OOS n=73 (WR=76.7%, +0.536%, PF=4.19, m=10, mT=0.15, H1/H2=+0.615/+0.484%),
    CTR=+0.322% (p_iid=0.0290, p_blk=0.0280), BT60=+0.681% PF=10.60, ALLCAP=+0.459% PF=3.12,
    s10/s20=+0.436%/+0.336%; m62 OOS=61 WR=85.2% +0.670% PF=7.41, OPP p_blk=0.0380,
    CTR p_blk=0.0125, 10/12 ex-active p_blk<=0.05, 16/20 plateau (5/5 at w=5), MTM corr
    0.28..0.37 vs active; improves PORT43->44 (Sh 5.20->5.23, Ca 10.25->10.33, tot +8.31%,
    NL4 +0.03, CB +0.13, F40 +0.03, DD -0.74%).
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 23 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    dcs_z = _cs_tightening_z5(bars[:-1])
    if dcs_z is None or dcs_z < 0.50:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Сужение implied спреда Corwin-Schultz 5д/5д: z={dcs_z:+.2f} ≥ +0.50",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_CS_TIGHT_Z5_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_eg4_vr5_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB with mean-reverting idiosyncratic Δg4 PCA residual (VR(5) <= 0.65).

    Validated in Bond Pattern Lab Iteration 34 (Tracks II/VI — Avellaneda-Lee 1-factor credit
    spread residual ``e_g4 = Δg4_i - (alpha + beta * Δg4_mkt)`` using leave-one-issuer-out
    median ``Δg4_mkt`` from ``peer_g4_by_date``, zero scanner edits, strictly lagged
    ``<= bars[-2]``; 60/40 walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + NKD):
    m42 w65 prod-parity ALL=279, TR n=56 (+0.244%, WR=55.4%, PF=1.70, m=7, mT=0.18),
    OOS n=223 (WR=74.9%, +0.589%, PF=4.39, m=10, mT=0.11, H1/H2=+0.656/+0.522%),
    OPP>=1.00=+0.209% (p_iid=0.0015, p_blk=0.0065), CTR=+0.193% (p_iid=0.0005, p_blk=0.0010),
    BT60=+0.520% PF=3.82, FILT40=+0.548% PF=3.97, ALLCAP=+0.484% PF=3.13, s10/s20=+0.489%/+0.389%;
    m62 27/27 plateau, 11/12 ex-active p_blk<=0.05 (beats g4_vr5_absorb: p_blk=0.0040,
    and 2x2 [vr5_dg4>0.65]: +0.570% vs +0.130% p_blk=0.0130); MTM corr 0.170 vs cs_tight_z5;
    together PORT43->45: Sh 5.20->5.26 (+0.05), Ca 10.25->10.46 (+0.20), tot +8.42% (+0.16),
    PF 3.79->3.89, NL4 +0.05, CB +0.17, F40 +0.03, DD -0.74%.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 25 or not rgbi_bars or not peer_g4_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    # Strictly lagged leave-one-issuer-out 1-factor credit spread residual (excludes bars[-1]).
    own_iss = _bond_issuer_key(alias, tk)
    hist_slice = bars[max(0, len(bars) - 42) : -1]
    xs_m: list[float] = []
    ys_i: list[float] = []
    for j in range(1, len(hist_slice)):
        d_prev = hist_slice[j - 1].ts.date()
        d_cur = hist_slice[j].ts.date()
        if (d_cur - d_prev).days > 5:
            continue
        m_prev = peer_g4_by_date.get(d_prev)
        m_cur = peer_g4_by_date.get(d_cur)
        if not m_prev or not m_cur:
            continue
        e_prev = m_prev.get(tk)
        e_cur = m_cur.get(tk)
        if e_prev is None or e_cur is None:
            continue
        g_prev, g_cur = float(e_prev[1]), float(e_cur[1])
        if not (0.5 <= g_prev <= 5.5 and 0.5 <= g_cur <= 5.5):
            continue
        dg_own = g_cur - g_prev
        if abs(dg_own) > 1.5:
            continue
        peer_dgs: list[float] = []
        for tk_o, (iss_o, g_raw_o) in m_cur.items():
            if iss_o == own_iss:
                continue
            pv_o = m_prev.get(tk_o)
            if pv_o is None:
                continue
            gp_o, gc_o = float(pv_o[1]), float(g_raw_o)
            if 0.5 <= gp_o <= 5.5 and 0.5 <= gc_o <= 5.5:
                dg_o = gc_o - gp_o
                if abs(dg_o) <= 1.5:
                    peer_dgs.append(dg_o)
        if len(peer_dgs) >= 6:
            xs_m.append(statistics.median(peer_dgs))
            ys_i.append(dg_own)

    if len(xs_m) < 22:
        return None
    res = _ols_residuals_1f(xs_m, ys_i)
    vr5 = _lo_mackinlay_variance_ratio(res, k=5) if res else None
    if vr5 is None or vr5 > 0.65:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Возвратный идиосинкразический остаток Δg4 (1f PCA): VR(5)={vr5:.2f} ≤ 0.65 ({len(res)} дн.)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_EG4_VR5_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_signed_body_efficiency(
    bars_slice: Sequence[BondDailyBar],
    *,
    window: int = 20,
) -> float | None:
    """Compute signed candle-body efficiency ``sum(close - open) / sum(high - low)``."""
    if len(bars_slice) < window:
        return None
    s_body = 0.0
    s_rng = 0.0
    valid = 0
    for bar in bars_slice[-window:]:
        rng = bar.high - bar.low
        if rng <= 1e-6 or bar.close <= 0.0:
            continue
        s_body += bar.close - bar.open
        s_rng += rng
        valid += 1
    if valid < max(6, window // 2) or s_rng <= 1e-6:
        return None
    return s_body / s_rng


def detect_bond_corp_er_body20_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB after persistent intraday selling bodies (ER_body20 <= -0.15) with absorption.

    Validated in Bond Pattern Lab Iteration 35 (Track IV pure OHLC candle-body geometry,
    strictly lagged ``bars[-21:-1]``, zero curves / zero ``peer_g4_by_date`` / zero ``NUMTRADES``,
    zero scanner edits; 60/40 walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + NKD,
    next-open entry, exact date-aligned RGBI 5d >= -0.60%):
    m42 prod-parity TR n=36 (+0.271%, WR=52.8%, PF=1.65, m=5, mT=0.36),
    OOS n=165 (WR=66.1%, +0.586%, PF=3.40, m=10, mT=0.11, H1/H2=+0.780/+0.443%),
    CTR=+0.264% (p_iid=0.0005, p_blk=0.0010), OPP>=+0.05=+0.182% (p_iid=0.0270, p_blk=0.0420),
    BT60=+0.553% PF=2.83, nc=+0.763% PF=4.51, F40=+0.615% PF=3.64, ALLCAP=+0.272% PF=1.64,
    s10/s20=+0.486%/+0.386%, LOMO=+0.313%, LOO=+0.492%, 25/25 (100%) plateau (w=10..30 x -0.05..-0.25),
    12/12 ex-active p_blk<=0.05, all 6 2x2 confounder tests (cmf20/rsj15/ret20/vol20/mr20) p_blk<=0.0125,
    max MTM corr +0.47, UQ=14 (+0.34%), CB28->29 +0.02 Sh, F40 +0.04 Sh, tot +8.22% (+0.01%).
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    er_b = _compute_signed_body_efficiency(bars[:-1], window=20)
    if er_b is None or er_b > -0.15:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Устойчивые продажи телом свечей за 20д (ER_body={er_b:+.2f} ≤ −0.15)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_ER_BODY20_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_ofz_ns4_cheap_absorb_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ (120-1100d) trading cheap vs 4p NS+Coupon curve (lagged res >= +0.10 pp) with absorption.

    Reuses existing ``ofz_curve_by_date`` and ``ofz_coupons`` (zero extra HTTP / scanner changes):
    fits causal 4-parameter Nelson-Siegel + coupon model (``tau=1.8y``) on exact ``bars[-2].ts.date()``
    and requires ``prev.yield_close - NS4(prev.duration_days, prev.coupon_pct) >= +0.10 pp`` plus
    current-bar intraday absorption (``close_pos >= 0.50`` and ``lower_wick >= 0.35`` or green candle).

    Validated in Bond Pattern Lab Iteration 36 (Tracks I+III cross-sectional coupon-adjusted cheapness,
    60/40 walk-forward, fee_bps=15.0 + NKD, next-open entry, exact aligned RGBI 5d >= -0.60%, h=20):
    all=198, TR n=89 (+0.718%, WR=68.5%, PF=4.57, m=13, mT=0.31),
    OOS n=109 (WR=89.9%, +0.678%, PF=25.58, m=10, mT=0.46, H1/H2=+0.995/+0.389%).
    Beats CTR (+0.283%, pi=pb=0.0005) and OPP<=-0.10 (+0.211%, pi=pb=0.0005);
    17/17 ex-active p_blk<=0.05; 4/4 2x2 duration & coupon cells PASS (dur<600 pb=0.0060,
    dur 600-1100 pb=0.0390, cpn<8 pb=0.0245, cpn>=8 pb=0.0005);
    20/20 (100%) plateau across tau in {1.2,1.5,1.8,2.2} x thr in {0.06..0.15};
    LIVE TOP40 curve parity OOS n=105 (WR=89.5%, +0.643%, PF=14.91, m=10, mT=0.50);
    BT60=+0.549% PF=16.06, d260=+0.591% PF=18.69, nc=+0.814% WR=95.4% PF=49.15,
    s10/s20=+0.578%/+0.478%, dt5=+0.616%, dt2d=+0.681%, LOO(SU26207)=+0.553%, LOMO=+0.593%,
    UQ=12 (+0.69%), PORT46->47: OB17->18 +0.12 Sh, F40 +0.10 Sh, NL4 +0.04 Sh, Ca +0.06, tot +0.05%.
    """
    _ = (peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 43 or not rgbi_bars or not ofz_curve_by_date or not ofz_coupons:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon <= 0.0:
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

    bar_rng = last.high - last.low
    if bar_rng <= 1e-6:
        return None
    close_pos = (last.close - last.low) / bar_rng
    lower_wick = (min(last.open, last.close) - last.low) / bar_rng
    is_green = last.close > last.open
    if close_pos < 0.50 or not (lower_wick >= 0.35 or is_green):
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    if prev.yield_close is None or prev.duration_days is None:
        return None
    pts = ofz_curve_by_date.get(prev.ts.date())
    if not pts:
        return None
    pts4 = [
        (float(d_val), float(y_val), float(ofz_coupons.get(pt_tk, 0.0) or 0.0))
        for pt_tk, d_val, y_val in pts
        if float(d_val) >= 120.0 and 5.0 <= float(y_val) <= 30.0 and ofz_coupons.get(pt_tk)
    ]
    if len(pts4) < 9:
        return None
    beta4 = _fit_ns_coupon(pts4, tau_years=_OFZ_NS_TAU_YEARS)
    if beta4 is None:
        return None
    prev_cpn = float(prev.coupon_pct if prev.coupon_pct is not None else eff_coupon)
    fit_y = _eval_ns_coupon(beta4, float(prev.duration_days), prev_cpn, tau_years=_OFZ_NS_TAU_YEARS)
    ns4_res = float(prev.yield_close) - fit_y
    if ns4_res < 0.10:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Дешевизна ОФЗ к 4p кривой NS+Coupon (лаг остаток = {ns4_res:+.3f} п.п. ≥ +0.10)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.), RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_NS4_CHEAP_ABSORB_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_lagged_tkt_dn_asym(
    hist_bars: Sequence[BondDailyBar],
    *,
    window: int = 20,
    min_side: int = 5,
) -> float | None:
    """Return median(avg_ticket on up days) / median(avg_ticket on down days) over lagged window."""
    if len(hist_bars) < window + 1:
        return None
    sub = hist_bars[-(window + 1) :]
    up: list[float] = []
    dn: list[float] = []
    for j in range(1, len(sub)):
        bj, bp = sub[j], sub[j - 1]
        if bj.num_trades > 0 and bj.value_rub > 0.0 and bp.close > 0.0:
            avg_t = bj.value_rub / bj.num_trades
            if bj.close > bp.close:
                up.append(avg_t)
            elif bj.close < bp.close:
                dn.append(avg_t)
    if len(up) < min_side or len(dn) < min_side:
        return None
    med_dn = statistics.median(dn)
    if med_dn <= 0.0:
        return None
    return statistics.median(up) / med_dn


def _compute_volume_clock_buyfrac_shift(
    hist_bars: Sequence[BondDailyBar],
    *,
    window: int = 20,
    n_buckets: int = 5,
) -> float | None:
    """Resample trailing bars into equal-ruble volume buckets and return last minus first buy fraction."""
    if len(hist_bars) < window + 1 or n_buckets < 2:
        return None
    win = hist_bars[-(window + 1) :]
    total_v = sum(max(0.0, b.value_rub) for b in win)
    if total_v <= 0.0:
        return None
    bsize = total_v / n_buckets
    b_buy = [0.0] * n_buckets
    b_val = [0.0] * n_buckets
    bi = 0
    rem = bsize
    for idx in range(1, len(win)):
        pb, b = win[idx - 1], win[idx]
        if pb.close <= 0.0 or b.close <= 0.0 or b.value_rub <= 0.0:
            continue
        rng = b.high - b.low
        cp = (
            (b.close - b.low) / rng
            if rng > 1e-6
            else (0.5 if b.close == pb.close else (1.0 if b.close > pb.close else 0.0))
        )
        v_left = b.value_rub
        while v_left > 1e-6 and bi < n_buckets:
            take = min(v_left, rem)
            b_buy[bi] += take * cp
            b_val[bi] += take
            v_left -= take
            rem -= take
            if rem <= 1e-6:
                bi += 1
                rem = bsize
    if b_val[0] < 0.5 * bsize or b_val[-1] < 0.5 * bsize:
        return None
    bf_first = b_buy[0] / b_val[0]
    bf_last = b_buy[-1] / b_val[-1]
    return bf_last - bf_first


def detect_bond_corp_tkt_dn_asym_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB after lagged down-day institutional ticket liquidation (up/dn <= 0.80) with absorption.

    Mirror image of OFZ ``tkt_med_asym``: on OTC corporate bonds, larger median ticket size
    (``VALUE / NUMTRADES``) on down-days than up-days over the lagged 20 sessions (``bars[-22:-1]``)
    marks institutional forced selling / block liquidation absorbed by dealers. Pure stdlib,
    zero curves / zero scanner edits.

    Validated in Bond Pattern Lab Iteration 37 (Track IV NUMTRADES microstructure, 60/40 walk-forward
    on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + NKD, next-open entry, exact aligned
    RGBI 5d >= -0.60%, h=20): TR n=27 (+0.729%, WR=85.2%, PF=4.45, m=4),
    OOS n=124 (WR=79.8%, +0.697%, PF=8.16, m=10/10 all positive incl. 26-06 +0.19% & 26-12 +0.05%,
    mT=0.105, mI=0.202, t2d=0.05, H1/H2=+0.795/+0.637%).
    CTR=+0.271% (pi=pb=0.0010), OPP>=1.20=+0.297% (pi=pb=0.0010), 29/29 ex-active pb<=0.05,
    21/22 2x2 confounders PASS, 20/20 (100%) plateau (w=15..30 x 0.70..0.90),
    BT60=+0.731% PF=9.35, d260=+0.671% PF=7.34, s10/s20=+0.597%/+0.497%, dt5=+0.633%, dt2d=+0.691%,
    NOABS=+0.617% PF=5.41, ALLCAP=+0.668% PF=7.07, FILT40=+0.699%, ex-SBER=+0.686%, maxCorr=+0.49.
    Orthogonal to ``vc_buyfrac_shift_absorb`` (Y/Y=+1.005%, A|B=0/1 pb=0.0010/0.0010).
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    tkt_asym = _compute_lagged_tkt_dn_asym(bars[:-1], window=20, min_side=5)
    if tkt_asym is None or tkt_asym > 0.80:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Поглощение продаж крупными чеками за 20д (чек рост/падение = {tkt_asym:.2f}× ≤ 0.80)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_TKT_DN_ASYM_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_vc_buyfrac_shift_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB with equal-ruble volume-clock buy-fraction shift (>= +0.15) and absorption.

    Resamples trailing lagged 20 sessions (``bars[-22:-1]``) into 5 equal-ruble turnover buckets
    and measures the shift in close-position-weighted buy fraction from the first bucket to the
    last bucket (``bf_last - bf_first >= +0.15``). Pure stdlib, zero curves / zero scanner edits.

    Validated in Bond Pattern Lab Iteration 37 (Track IV equal-ruble volume-clock microstructure,
    60/40 walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + NKD, next-open entry,
    exact aligned RGBI 5d >= -0.60%, h=20): TR n=39 (+0.279%, WR=59.0%, PF=1.81, m=8),
    OOS n=165 (WR=75.8%, +0.604%, PF=5.10, m=10, mT=0.194, mI=0.273, t2d=0.07, H1/H2=+0.708/+0.558%).
    CTR=+0.266% (pi=pb=0.0010), OPP<=-0.15=+0.368% (pi=0.0130, pb=0.0150), 29/29 ex-active pb<=0.05,
    21/22 2x2 confounders PASS, 27/27 (100%) plateau (nb=4..6 x w=15..25 x 0.10..0.20),
    monotone ladder (+0.094 -> +0.231 -> +0.340 -> +0.528 -> +0.680% PF=8.17),
    BT60=+0.638% PF=7.01, d260=+0.557% PF=4.79, s10/s20=+0.504%/+0.404%, dt5=+0.546%, dt2d=+0.651%,
    NOABS=+0.478% PF=3.38, ALLCAP=+0.438% PF=3.02, FILT40=+0.601%, ex-SBER=+0.689%, maxCorr=+0.54.
    Orthogonal to ``tkt_dn_asym_absorb`` (Y/Y=+1.005%, B|A=0/1 pb=0.0010/0.0110).
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    bf_shift = _compute_volume_clock_buyfrac_shift(bars[:-1], window=20, n_buckets=5)
    if bf_shift is None or bf_shift < 0.15:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Сдвиг доли покупок по объёмным часам (5 бакетов, Δ={bf_shift:+.2f} ≥ +0.15)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_VC_BUYFRAC_SHIFT_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_lagged_ofz_wvb_z30(
    ofz_curve_by_date: OfzCurveByDate,
    target_date: date,
    *,
    window: int = 30,
    min_per_bucket: int = 2,
    min_sd: float = 0.02,
) -> float | None:
    """Strictly causal rolling Z-score of SU26* sovereign wings-vs-belly butterfly.

    ``wvb = 0.5 * (median(short 250-650d) + median(long 1900-2800d)) - median(belly 900-1500d)``.
    Positive values indicate cheap wings relative to a rich belly.
    """
    if target_date not in ofz_curve_by_date:
        return None
    causal_dates = sorted(d for d in ofz_curve_by_date if d <= target_date)
    if len(causal_dates) < window + 1 or causal_dates[-1] != target_date:
        return None
    hist: list[tuple[date, float]] = []
    for dt in causal_dates:
        pts = ofz_curve_by_date.get(dt)
        if not pts:
            continue
        ys_sh = [float(y) for _tk, d_val, y in pts if 250.0 <= float(d_val) <= 650.0 and 5.0 <= float(y) <= 30.0]
        ys_be = [float(y) for _tk, d_val, y in pts if 900.0 <= float(d_val) <= 1500.0 and 5.0 <= float(y) <= 30.0]
        ys_lg = [float(y) for _tk, d_val, y in pts if 1900.0 <= float(d_val) <= 2800.0 and 5.0 <= float(y) <= 30.0]
        if len(ys_sh) >= min_per_bucket and len(ys_be) >= min_per_bucket and len(ys_lg) >= min_per_bucket:
            val = 0.5 * (statistics.median(ys_sh) + statistics.median(ys_lg)) - statistics.median(ys_be)
            hist.append((dt, val))
    if len(hist) < window + 1 or hist[-1][0] != target_date:
        return None
    cur = hist[-1][1]
    win = [v for _, v in hist[-(window + 1) : -1]]
    mu = sum(win) / window
    sd = math.sqrt(sum((x - mu) ** 2 for x in win) / window)
    if sd <= min_sd:
        return None
    return (cur - mu) / sd


def _compute_equal_clock_buyfrac_shift(
    hist_bars: Sequence[BondDailyBar],
    *,
    mode: str = "value",
    window: int = 20,
    n_buckets: int = 5,
) -> float | None:
    """Resample trailing bars into equal-ruble or equal-trade-count buckets and return bf_last - bf_first."""
    if len(hist_bars) < window + 1 or n_buckets < 3:
        return None
    win = hist_bars[-(window + 1) :]
    total_w = sum(
        max(0.0, b.value_rub) if mode == "value" else float(max(0, b.num_trades))
        for b in win[1:]
    )
    if total_w <= 0.0:
        return None
    bsize = total_w / n_buckets
    b_buy = [0.0] * n_buckets
    b_w = [0.0] * n_buckets
    bi = 0
    rem = bsize
    for idx in range(1, len(win)):
        pb, b = win[idx - 1], win[idx]
        w = max(0.0, b.value_rub) if mode == "value" else float(max(0, b.num_trades))
        if pb.close <= 0.0 or b.close <= 0.0 or w <= 0.0:
            continue
        rng = b.high - b.low
        cp = (
            (b.close - b.low) / rng
            if rng > 1e-6
            else (0.5 if b.close == pb.close else (1.0 if b.close > pb.close else 0.0))
        )
        w_left = w
        while w_left > 1e-9 and bi < n_buckets:
            take = min(w_left, rem)
            b_buy[bi] += take * cp
            b_w[bi] += take
            w_left -= take
            rem -= take
            if rem <= 1e-9:
                bi += 1
                rem = bsize
    if b_w[0] < 0.4 * bsize or b_w[-1] < 0.4 * bsize:
        return None
    return (b_buy[-1] / b_w[-1]) - (b_buy[0] / b_w[0])


def detect_bond_corp_ofz_wings_belly_z30_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB with intraday absorption when SU26* sovereign butterfly Z30 >= +0.80.

    Reuses live ``ofz_curve_by_date`` (zero scanner edits). Uses strictly lagged ``prev.ts.date()``
    and requires ``>= 2`` SU26* bonds in each duration bucket (short 250-650d, belly 900-1500d,
    long 1900-2800d). Pure stdlib.

    Validated in Bond Pattern Lab Iteration 38 (Track III+II sovereign butterfly -> credit, 60/40
    walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + NKD, next-open entry, exact
    aligned RGBI 5d >= -0.60%, h=20): TR n=34 (+0.921%, PF=8.67; min_b=1 n=56 +0.640%),
    OOS n=147 (WR=81.0%, +0.710%, PF=7.54, m=7/7 all positive, mT=0.15, mI=0.21, t2d=0.14,
    H1/H2=+0.930/+0.282%). CTR=+0.239% & OPP<=-0.8=+0.115% (pi=pb=p_date=0.0005), 31/31 ex-active
    PASS, HPW_rel=False (+0.791% vs +0.192%, pb=0.0010), UQ=12 (+0.787%, PF=4.40), maxCorr=+0.451
    (vs TQOB max +0.252), 16/16 win x thr plateau, 5/5 bucket-edge plateau, BT60=+0.551%,
    d260=+0.667%, nc=+0.709%, s10/s20=+0.610/+0.510%, ALLCAP=+0.569%, F40=+0.610%, exSBER=+0.713%,
    excess vs dur-scaled RGBI +0.843% vs CTR +0.623%. PORT49->50: Sh 5.145->5.201 (+0.056),
    Ca 9.92->10.03 (+0.11), tot +8.17%->+8.37% (+0.20%), NL4 +0.056, F40 +0.073.
    """
    _ = (ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars or not ofz_curve_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    wvb_z = _compute_lagged_ofz_wvb_z30(
        ofz_curve_by_date,
        prev.ts.date(),
        window=30,
        min_per_bucket=2,
        min_sd=0.02,
    )
    if wvb_z is None or wvb_z < 0.80:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Перекос бабочки ОФЗ SU26* крылья−живот (лаг Z30 = {wvb_z:+.2f} ≥ +0.80)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_OFZ_WINGS_BELLY_Z30_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_vmt_bf_shift_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect corporate TQCB where equal-ruble volume-clock buy shift exceeds trade-count clock by >= +0.08.

    Jones-Kaul-Lipson (1994) / Easley-Lopez de Prado-O'Hara (2012): compares the trailing lagged
    20-session (``bars[-22:-1]``) buy-fraction shift in 5 equal-ruble turnover buckets (block-weighted)
    minus 5 equal-``NUMTRADES`` buckets (count-weighted). Positive divergence captures institutional
    accumulation rotating ahead of retail trade-count flow. Pure stdlib, zero scanner edits.

    Validated in Bond Pattern Lab Iteration 38 (Track IV clock divergence, 60/40 walk-forward on
    ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + NKD, next-open entry, exact aligned
    RGBI 5d >= -0.60%, h=20): TR n=31 (+0.635%, WR=67.7%, PF=3.56, m=6),
    OOS n=125 (WR=70.4%, +0.531%, PF=5.16, m=10, 9/10 pos, mT=0.14, mI=0.20, t2d=0.06,
    H1/H2=+0.752/+0.393%). CTR=+0.302% (pi=0.0060, pb=0.0200), OPP<=-0.08=+0.317% (pb=0.0355),
    2x2 [vc_bf<0.15]: +0.593% vs +0.204% (pb=0.0030), 28/31 ex-active PASS, maxCorr=+0.503,
    UQ=5 (+0.505%, PF=2.99), 27/27 (100%) plateau (nb=4..6 x w=15..25 x 0.05..0.11),
    BT60=+0.425%, d260=+0.487%, nc=+0.511%, s10/s20=+0.431/+0.331%, ALLCAP=+0.488%, F40=+0.473%,
    exSBER=+0.503%, excess vs dur-scaled RGBI +0.791% vs CTR +0.645%.
    PORT49->51 (+WVB2+VMT): Sh 5.145->5.213 (+0.068), Ca 9.92->10.05 (+0.13), tot +8.39%, NL4 +0.069, F40 +0.082.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    vc_shift = _compute_equal_clock_buyfrac_shift(bars[:-1], mode="value", window=20, n_buckets=5)
    tc_shift = _compute_equal_clock_buyfrac_shift(bars[:-1], mode="trades", window=20, n_buckets=5)
    if vc_shift is None or tc_shift is None:
        return None
    vmt_shift = vc_shift - tc_shift
    if vmt_shift < 0.08:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Дивергенция часов (оборт − сделки, 5 бакетов Δ = {vmt_shift:+.2f} ≥ +0.08)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_VMT_BF_SHIFT_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_lagged_ofz_wvb4_chg(
    ofz_curve_by_date: OfzCurveByDate,
    ofz_coupons: Mapping[str, float],
    target_date: date,
    *,
    lag: int = 10,
    tau_years: float = _OFZ_NS_TAU_YEARS,
    min_per_bucket: int = 2,
) -> float | None:
    """Strictly causal change in coupon-adjusted NS4 SU26* wings-vs-belly butterfly.

    Fits 4-parameter Nelson-Siegel + coupon slope on each date ``d <= target_date``,
    strips ``beta_coupon * coupon_pct`` from every SU26* yield, and returns
    ``wvb4(target_date) - wvb4(target_date - lag valid observations)``.
    Walks backwards and stops at ``lag + 1`` valid dates for O(lag) live speed.
    """
    if lag < 1 or target_date not in ofz_curve_by_date or not ofz_coupons:
        return None
    causal_dates = sorted(d for d in ofz_curve_by_date if d <= target_date)
    if len(causal_dates) < lag + 1 or causal_dates[-1] != target_date:
        return None

    vals: list[float] = []
    for pos in range(len(causal_dates) - 1, -1, -1):
        dt = causal_dates[pos]
        raw_pts = ofz_curve_by_date.get(dt)
        if not raw_pts:
            if pos == len(causal_dates) - 1:
                return None
            continue
        pts4: list[tuple[float, float, float]] = []
        for tk_c, d_val, y_val in raw_pts:
            cpn_c = ofz_coupons.get(tk_c)
            if cpn_c is None or float(cpn_c) <= 0.0:
                continue
            d_f, y_f = float(d_val), float(y_val)
            if d_f >= 120.0 and 5.0 <= y_f <= 30.0:
                pts4.append((d_f, y_f, float(cpn_c)))
        if len(pts4) < 9:
            if pos == len(causal_dates) - 1:
                return None
            continue
        beta4 = _fit_ns_coupon(pts4, tau_years=tau_years)
        if beta4 is None:
            if pos == len(causal_dates) - 1:
                return None
            continue
        c_slope = beta4[3]
        ys_sh: list[float] = []
        ys_be: list[float] = []
        ys_lg: list[float] = []
        for tk_c, d_val, y_val in raw_pts:
            cpn_c = ofz_coupons.get(tk_c)
            if cpn_c is None or float(cpn_c) <= 0.0:
                continue
            d_f, y_f = float(d_val), float(y_val)
            if not (5.0 <= y_f <= 30.0):
                continue
            y_adj = y_f - c_slope * float(cpn_c)
            if 250.0 <= d_f <= 650.0:
                ys_sh.append(y_adj)
            elif 900.0 <= d_f <= 1500.0:
                ys_be.append(y_adj)
            elif 1900.0 <= d_f <= 2800.0:
                ys_lg.append(y_adj)
        if len(ys_sh) < min_per_bucket or len(ys_be) < min_per_bucket or len(ys_lg) < min_per_bucket:
            if pos == len(causal_dates) - 1:
                return None
            continue
        wvb4 = 0.5 * (statistics.median(ys_sh) + statistics.median(ys_lg)) - statistics.median(ys_be)
        vals.append(wvb4)
        if len(vals) == lag + 1:
            return vals[0] - vals[lag]
    return None


def _compute_ofz_ns3_curve_skew(
    ofz_curve_by_date: OfzCurveByDate,
    target_date: date,
    *,
    tau_years: float = _OFZ_NS_TAU_YEARS,
) -> float | None:
    """Compute ``mean(y - NS3(dur)) - median(y - NS3(dur))`` across SU26* on ``target_date``."""
    pts = ofz_curve_by_date.get(target_date)
    if not pts:
        return None
    valid_pts = [(float(d_), float(y_)) for _t, d_, y_ in pts if float(d_) >= 120.0 and 5.0 <= float(y_) <= 30.0]
    if len(valid_pts) < 8:
        return None
    beta = _fit_nelson_siegel(valid_pts, tau_years=tau_years)
    if beta is None:
        return None
    resids: list[float] = []
    for d_, y_ in valid_pts:
        hat = _eval_nelson_siegel(beta, d_, tau_years=tau_years)
        if hat is not None:
            resids.append(y_ - hat)
    if len(resids) < 8:
        return None
    return (sum(resids) / len(resids)) - statistics.median(resids)


def detect_bond_corp_ofz_wvb4_chg10_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """LONG-ONLY TQCB detector: 10d widening of coupon-adjusted NS4 SU26* wings-vs-belly + absorption.

    Cross-board sovereign curve macro factor stripping coupon-slope bias via 4-parameter
    Nelson-Siegel + coupon regression before measuring ``0.5*(short+long) - belly`` 10-observation
    widening (``>= +0.10 pp``), strictly lagged at ``bars[-2].ts.date()``. Zero scanner edits.

    Validated in Bond Pattern Lab Iteration 39 (60/40 walk-forward on ALL66 clean fixed-coupon
    RUB TQCB, fee_bps=25.0 + NKD, next-open entry, exact aligned RGBI 5d >= -0.60%, h=20):
    TR n=29 (+0.721%, WR=82.8%, PF=4.73, m=3), OOS n=177 (WR=80.8%, +0.664%, PF=5.56, m=8,
    7/8 pos, mT=0.130, mI=0.20, t2d=0.11, H1/H2=+0.878/+0.452%). CTR=+0.226% (pi=pb=p_date=0.0005),
    OPP<=-0.10=+0.405% (pi=0.0050, pb=0.0225, p_date=0.0150), 33/33 ex-active PASS,
    2x2 [wvb_z30<0.8]: +0.588% vs +0.181% (pb=0.0090), 2x2 vs raw wvb_c10: w4&~w +0.554% (WR=80.7%)
    vs ~w4&w +0.366% (WR=67.3%), 25/25 lag x thr plateau, 4/4 tau plateau, 5/5 bucket plateau,
    EX-RGBI +0.838% vs CTR +0.565%, UQ=10 (+1.070%, PF=8.26), BT60=+0.463%, s10/s20=+0.564/+0.464%,
    ALLCAP=+0.557%, F40=+0.574%, exSB=+0.608%, LOO_iss=+0.610%, LOMO=+0.575%,
    20-seed tie-break-free PORT51+: Sh 5.011->5.047 (+0.036, min 4.94 vs 4.86), tot +7.86%->+7.99%.
    """
    _ = (peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars or not ofz_curve_by_date or not ofz_coupons:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    wvb4_chg10 = _compute_lagged_ofz_wvb4_chg(
        ofz_curve_by_date, ofz_coupons, prev.ts.date(), lag=10, tau_years=_OFZ_NS_TAU_YEARS, min_per_bucket=2
    )
    if wvb4_chg10 is None or wvb4_chg10 < 0.10:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Расширение бабочки ОФЗ NS4 (купон-скорр. Δ10д = {wvb4_chg10:+.3f} п.п. ≥ +0.10)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_OFZ_WVB4_CHG10_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_ofz_curve_skew_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """LONG-ONLY TQCB twin of OFZ NS3 curve skewness (left-skewed SU26* residuals <= -0.04 pp) + absorption.

    Strictly lagged at ``bars[-2].ts.date()``: ``mean(y - NS3) - median(y - NS3) <= -0.040 pp``
    signals squeezed super-rich outliers while bulk sovereign issues trade cheap, spilling over into
    high-quality corporate bond rebounds. Reuses live ``ofz_curve_by_date`` with zero scanner edits.

    Validated in Bond Pattern Lab Iteration 39 (60/40 walk-forward on ALL66 clean fixed-coupon
    RUB TQCB, fee_bps=25.0 + NKD, next-open entry, exact aligned RGBI 5d >= -0.60%, h=20):
    TR n=49 (WR=77.6%, +0.720%, PF=5.15, m=5, mT=0.24), OOS n=106 (WR=81.1%, +0.631%, PF=5.34,
    m=6, 6/6 pos, mT=0.151, mI=0.22, t2d=0.19, H1/H2=+0.791/+0.452%).
    CTR=+0.290% (pi=0.0010, pb=0.0105, p_date=0.0015), OPP>=+0.04=-0.096% PF=0.73 (pi=0.0005,
    pb=0.0015, p_date=0.0035; identical RGBI fwd20d: SIG=-0.37% vs OPP=-0.37%!),
    32/33 ex-active PASS, maxCorr=+0.461, 2x2 [wvb_z30<0.8]: +0.573% vs +0.203% (pb=0.0310),
    2x2 [wvb4_c10<0.10]: +0.645% vs +0.177% (pb=0.0070), 4/4 tau plateau (m=6..7, PF=4.56..6.19),
    EX-RGBI +0.781% vs CTR +0.612%, UQ=5 (+0.665%, PF=3.64), BT60=+0.532% (PF=3.82, m=4),
    s10/s20=+0.531/+0.431%, ALLCAP=+0.541%, F40=+0.616%, exSB=+0.661%, LOO_iss=+0.542%, LOMO=+0.569%.
    """
    _ = (ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars or not ofz_curve_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    curve_skew = _compute_ofz_ns3_curve_skew(ofz_curve_by_date, prev.ts.date(), tau_years=_OFZ_NS_TAU_YEARS)
    if curve_skew is None or curve_skew > -0.040:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Перекос остатков кривой ОФЗ NS3 (лаг mean−median = {curve_skew:+.3f} п.п. ≤ −0.04)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_OFZ_CURVE_SKEW_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_ofz_dmod_ret_peer_rank(
    ofz_curve_by_date: OfzCurveByDate,
    target_ticker: str,
    prev_date: date,
    *,
    lag: int = 15,
    min_peers: int = 8,
    min_dur: float = 120.0,
) -> float | None:
    """Compute causal cross-sectional percentile rank of SU26* ``-D_mod * delta_y`` over ``lag`` curve dates."""
    causal_dates = sorted(dt for dt in ofz_curve_by_date if dt <= prev_date)
    if len(causal_dates) <= lag or causal_dates[-1] != prev_date:
        return None
    d_now = causal_dates[-1]
    d_old = causal_dates[-1 - lag]
    m_now = {
        tk_c: (float(d_val), float(y_val))
        for tk_c, d_val, y_val in ofz_curve_by_date.get(d_now, ())
        if float(d_val) >= min_dur and 5.0 <= float(y_val) <= 30.0
    }
    m_old = {
        tk_c: (float(d_val), float(y_val))
        for tk_c, d_val, y_val in ofz_curve_by_date.get(d_old, ())
        if float(d_val) >= min_dur and 5.0 <= float(y_val) <= 30.0
    }
    if target_ticker not in m_now or target_ticker not in m_old:
        return None
    target_val: float | None = None
    peer_vals: list[float] = []
    for tk_c, (d1, y1) in m_now.items():
        old_rec = m_old.get(tk_c)
        if old_rec is None:
            continue
        dy = y1 - old_rec[1]
        if abs(dy) > 4.0:
            continue
        dmod_ret = -(d1 / 365.0) / (1.0 + y1 / 100.0) * dy
        if tk_c == target_ticker:
            target_val = dmod_ret
        else:
            peer_vals.append(dmod_ret)
    if target_val is None or len(peer_vals) < min_peers:
        return None
    lt = sum(1 for x in peer_vals if x < target_val)
    eq = sum(1 for x in peer_vals if x == target_val)
    return (lt + 0.5 * eq) / len(peer_vals)


def detect_bond_ofz_dmod_ret15_rank_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ (120-1100d) in bottom quartile of 15d cross-sectional ``-D_mod * delta_y`` rank.

    Reuses existing ``ofz_curve_by_date`` (zero extra HTTP / scanner changes, zero fitted curve params,
    no candle absorption filter required): compares each SU26* bond's lagged 15-curve-date
    modified-duration-implied clean-price return against all other SU26* peers on the exact same
    ``bars[-2].ts.date()`` and enters LONG when percentile rank ``<= 0.25`` (relative laggard reversal).

    Validated in Bond Pattern Lab Iteration 40 (Tracks I+III cross-sectional peer rank reversal,
    60/40 walk-forward, fee_bps=15.0 + NKD, next-open entry, exact aligned RGBI 5d >= -0.60%, h=20):
    TR=249 (+0.709%, WR=71.9%, PF=4.35, m=13), OOS=139 (WR=87.8%, +0.610%, PF=10.50, m=9, 8/9 pos,
    mT=0.18, H1/H2=+0.66/+0.55). Beats CTR (+0.324%, pi=0.0005, pb=0.0010), p_date=0.0385,
    OPP>=0.75 (+0.355%, pi=0.0005, pb=0.0040); raw dy15 fails (pb=0.559, OPP=0.790).
    18/18 ex-active PASS; 5/5 closest TQOB excluded PASS (pb=0.001..0.019);
    20/20 (100%) plateau across L in {10,15,20,25} x q in {0.15..0.35};
    LIVE_TOP40 curve identical (OOS=139, WR=87.8%, +0.610%, PF=10.50);
    RGBI_fwd20 sig=-0.85% vs opp=-0.47% (EX_RGBI +0.985% vs CTR +0.589%);
    s10/s20=+0.510%/+0.410%, bt60=+0.741% (m=10), d260=+0.482%, nc=+0.681%, h15=+0.492%,
    dt5=+0.570%, dt2d=+0.557%, LOO=SU26232 (+0.563%), LOMO=2026-03 (+0.481%);
    20-seed OB18->OB19: Sh 3.659->3.699 (+0.040).
    """
    _ = (ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 43 or not rgbi_bars or not ofz_curve_by_date:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    peer_rank = _compute_ofz_dmod_ret_peer_rank(ofz_curve_by_date, tk, prev.ts.date(), lag=15, min_peers=8)
    if peer_rank is None or peer_rank > 0.25:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    stop = entry * 0.987
    tp1 = entry * 1.008
    tp2 = entry * 1.016
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    reasons = (
        f"Относительный откат SU26* 15д (−D_mod×Δy, ранг {peer_rank * 100:.0f}% ≤ 25%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
        f"Оборот {last.value_rub / 1_000_000.0:.0f} млн ₽ (≥40 млн ₽)",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_DMOD_RET15_RANK_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_loio_cmom60_skew_zscore(
    peer_cmom60_by_date: PeerCmom60ByDate,
    own_issuer: str,
    prev_date: date,
    *,
    window: int = 30,
    min_peers: int = 8,
    min_obs: int = 25,
    min_sd: float = 0.02,
) -> tuple[float, float] | None:
    """Compute strictly causal LOIO ``mean - median`` skewness Z-score of peer ``cmom60`` on ``prev_date``.

    Returns ``(zscore, cur_skew)`` or ``None`` if history/peers are insufficient.
    """
    causal_dates = sorted(dt for dt in peer_cmom60_by_date if dt <= prev_date)
    if len(causal_dates) <= window or causal_dates[-1] != prev_date:
        return None
    skews: list[float] = []
    for dt in causal_dates[-(window + 1) :]:
        day_map = peer_cmom60_by_date.get(dt)
        if not day_map:
            continue
        peer_vals = [val for iss, val in day_map.values() if iss != own_issuer]
        if len(peer_vals) < min_peers:
            continue
        mean_v = sum(peer_vals) / len(peer_vals)
        med_v = float(statistics.median(peer_vals))
        skews.append(mean_v - med_v)
    if len(skews) < min_obs:
        return None
    prev_skews = skews[:-1]
    cur_skew = skews[-1]
    mu = sum(prev_skews) / len(prev_skews)
    var = sum((x - mu) ** 2 for x in prev_skews) / len(prev_skews)
    sd = math.sqrt(var)
    if sd <= min_sd:
        return None
    return (cur_skew - mu) / sd, cur_skew


def detect_bond_corp_cmom60_skew_z30_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect TQCB absorption when LOIO peer ``cmom60`` cross-sectional skewness spikes (``Z30 >= +0.80``).

    Reuses already-computed ``peer_cmom60_by_date`` (zero extra HTTP / scanner changes): computes the
    strictly lagged (``bars[-2].ts.date()``) leave-one-issuer-out skewness ``mean(cmom60) - median(cmom60)``
    across quality corporate bond peers and its trailing 30-date Z-score (population std over prior dates).
    When credit-momentum dispersion turns sharply right-skewed (leaders breaking out ahead of the median),
    absorbed quality TQCB issues (``yld 10-20%``, ``dur 150-950d``, ``value >= 40M``) catch up over 20d.

    Validated in Bond Pattern Lab Iteration 41 (Tracks II+VII credit-momentum cross-sectional skewness,
    60/40 walk-forward, fee_bps=25.0 + NKD, next-open entry, exact aligned RGBI 5d >= -0.60%, h=20):
    ALL=154, TR=35 (+0.713%, WR=74.3%, PF=3.95, m=5, mT=0.26), OOS=119 (WR=76.47%, +0.645%, PF=5.74,
    m=10/10, mT=0.126, H1/H2=+0.780/+0.513). Prod parity: ALL=153, TR=35 (+0.713%), OOS=118
    (WR=76.27%, +0.627%, PF=5.57, m=10/10, mT=0.119, H1/H2=+0.694%/+0.559%). Beats CTR (+0.278%, pi=0.0010, pb=0.0015, p_date=0.0155)
    and OPP<=-0.8 (+0.412%, pi=0.0190, pb=0.0535; NA pb=0.0480). 35/35 ex-active PASS; 25/25 (100%)
    LOIO plateau W in [20..40] x thr in [0.5..1.2]; robust in both falling/rising RGBI (rg_r20<0:
    +0.644% vs +0.139% pb=0.003; rg_r20>=0: +0.647% EX=+0.931% vs +0.459%). BT60=+0.549% PF=4.69,
    d260=+0.653% PF=5.93, h15=+0.490%, nc=+0.693% WR=78.2%, stress +10/+20=+0.545%/+0.445%,
    dt5=+0.574%, dt2d=+0.622%, ALLCAP=+0.570%, FILT40=+0.641%, exSBER=+0.613%, sec8=+0.616%,
    LOO_tk=RU000A1082Y8 (+0.569%), LOO_iss=STM (+0.569%), LOMO=2026-07 (+0.572%), maxCorr=+0.595.
    20-seed tie-break-free PORT54+ Sh 4.935->5.011 (+0.075), CB35->36 +0.093, F40 +0.064, NL4 +0.100.
    Caveat: OPP coincided with deeper RGBI drawdowns (-1.02% vs -0.24%), so EX_RGBI OPP (+0.828%) > SIG (+0.740%) > CTR (+0.643%).
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars or not peer_cmom60_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    own_issuer = _bond_issuer_key(alias, tk)
    sk_stats = _compute_loio_cmom60_skew_zscore(
        peer_cmom60_by_date,
        own_issuer,
        prev.ts.date(),
        window=30,
        min_peers=8,
        min_obs=25,
        min_sd=0.02,
    )
    if sk_stats is None or sk_stats[0] < 0.80:
        return None
    sk_z, sk_val = sk_stats

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Перекос 60д кредит. моментума LOIO (Z30 = {sk_z:+.2f} ≥ +0.80, skew = {sk_val:+.3f}%)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_CMOM60_SKEW_Z30_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_loio_cmom60_lskew_zscore(
    peer_cmom60_by_date: PeerCmom60ByDate,
    own_issuer: str,
    prev_date: date,
    *,
    window: int = 20,
    min_peers: int = 8,
    min_obs: int = 15,
    min_sd: float = 0.005,
) -> tuple[float, float] | None:
    """Compute strictly causal LOIO L-moment skewness (``L3/L2``) Z-score of peer ``cmom60`` on ``prev_date``.

    Uses unbiased sample probability-weighted moments (Hosking 1990) so skewness is outlier-resistant
    relative to ``mean - median``. Returns ``(zscore, cur_lskew)`` or ``None`` if insufficient data.
    """
    causal_dates = sorted(dt for dt in peer_cmom60_by_date if dt <= prev_date)
    if len(causal_dates) <= window or causal_dates[-1] != prev_date:
        return None
    lskews: list[float] = []
    for dt in causal_dates[-(window + 1) :]:
        day_map = peer_cmom60_by_date.get(dt)
        if not day_map:
            continue
        peer_vals = sorted(val for iss, val in day_map.values() if iss != own_issuer)
        n = len(peer_vals)
        if n < min_peers:
            continue
        b0 = sum(peer_vals) / n
        b1 = sum(j * peer_vals[j] for j in range(n)) / (n * (n - 1))
        b2 = sum(j * (j - 1) * peer_vals[j] for j in range(n)) / (n * (n - 1) * (n - 2))
        l2 = 2.0 * b1 - b0
        if l2 <= 1e-9:
            continue
        l3 = 6.0 * b2 - 6.0 * b1 + b0
        lskews.append(l3 / l2)
    if len(lskews) < min_obs + 1:
        return None
    prev_vals = lskews[:-1]
    cur_val = lskews[-1]
    mu = sum(prev_vals) / len(prev_vals)
    var = sum((x - mu) ** 2 for x in prev_vals) / len(prev_vals)
    sd = math.sqrt(var)
    if sd <= min_sd:
        return None
    return (cur_val - mu) / sd, cur_val


def detect_bond_corp_cmom60_lskew_z20_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect TQCB absorption when LOIO peer ``cmom60`` L-moment skewness spikes (``Z20 >= +1.00``).

    Reuses already-computed ``peer_cmom60_by_date`` (zero extra HTTP / scanner changes): computes the
    strictly lagged (``bars[-2].ts.date()``) leave-one-issuer-out L-moment skewness ``L3/L2``
    across quality corporate bond peers and its trailing 20-date Z-score (population std over prior
    dates). Outlier-resistant L-skew captures genuine right-tail broadening in credit momentum even
    when ``mean - median`` skewness is muted.

    Validated in Bond Pattern Lab Iteration 42 (Tracks II+VII, 60/40 walk-forward, fee_bps=25.0 + NKD,
    next-open entry, exact aligned RGBI 5d >= -0.60%, h=20):
    W=20/min=15/thr=1.00 research: TR=38/5m (+0.62%), OOS=117 (WR=76.9%, +0.711%, PF=6.68, m=9, mT=0.14,
    H1/H2=+0.86/+0.57%); exact prod parity (guards + min_obs+1): ALL=147, TR=38/5m (+0.617%, WR=71.05%,
    PF=3.25), OOS=109 (WR=75.23%, +0.660%, PF=5.91, m=8, mT=0.128, H1/H2=+0.737%/+0.584%, D260=106 +0.664%,
    FILT40=82 +0.649%, EX_SBER=73 +0.632%, SEC8=93 +0.628%, stress+10/+20=+0.560%/+0.460%, dt5=+0.584%,
    dt2d=+0.637%, LOO_tk/iss=+0.576%, LOMO=+0.537%). Beats CTR (+0.265%, pb=0.0010, pd=0.0010) and OPP<=-1.00 (+0.103%, pb=0.0010,
    pd=0.0020); EX_RGBI SIG (+0.807%) > CTR (+0.725%) > OPP (+0.672%). 36/36 ex-active PASS; 25/25
    (100%) plateau W in [20..40] x thr in [0.70..1.30]; 6/6 monotonic ladder; independent of 55th
    cmom60_skew_z30 (2x2 [sk<0.8]: +0.796% vs +0.241%, pb=0.0020). 20-seed tie-break-free PORT55+
    Sh 4.938->4.996 (+0.059), CB +0.122, F40 +0.078, NL4 +0.085, NO39 +0.047, tot +7.76%->+7.94%.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars or not peer_cmom60_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    own_issuer = _bond_issuer_key(alias, tk)
    ls_stats = _compute_loio_cmom60_lskew_zscore(
        peer_cmom60_by_date,
        own_issuer,
        prev.ts.date(),
        window=20,
        min_peers=8,
        min_obs=15,
        min_sd=0.005,
    )
    if ls_stats is None or ls_stats[0] < 1.00:
        return None
    ls_z, ls_val = ls_stats

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Робастный L-перекос 60д кредит. моментума LOIO (Z20 = {ls_z:+.2f} ≥ +1.00, L3/L2 = {ls_val:+.3f})",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_CMOM60_LSKEW_Z20_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_ofz_dmod_lscale_zscore(
    ofz_curve_by_date: OfzCurveByDate,
    prev_date: date,
    *,
    lag: int = 15,
    window: int = 20,
    min_dur: float = 120.0,
    min_peers: int = 8,
    min_obs: int = 15,
    min_sd: float = 1e-4,
) -> tuple[float, float] | None:
    """Compute strictly causal Z-score of cross-sectional L-scale (``L2``) of SU26* ``-D_mod * delta_y``.

    Uses unbiased sample L-scale ``L2 = 2*b1 - b0`` (Hosking 1990) across fixed-coupon ``SU26*``
    issues on ``causal_dates`` ending exactly at ``prev_date``. Returns ``(zscore, cur_l2)`` or
    ``None`` if insufficient history/peers.
    """
    causal_dates = sorted(dt for dt in ofz_curve_by_date if dt <= prev_date)
    if len(causal_dates) <= window + lag or causal_dates[-1] != prev_date:
        return None
    start_k = len(causal_dates) - (window + 1)
    lscales: list[float] = []
    for k in range(start_k, len(causal_dates)):
        d_now = causal_dates[k]
        d_old = causal_dates[k - lag]
        m_now = {
            tk_c: (float(d_val), float(y_val))
            for tk_c, d_val, y_val in ofz_curve_by_date.get(d_now, ())
            if float(d_val) >= min_dur and 5.0 <= float(y_val) <= 30.0
        }
        m_old = {
            tk_c: (float(d_val), float(y_val))
            for tk_c, d_val, y_val in ofz_curve_by_date.get(d_old, ())
            if float(d_val) >= min_dur and 5.0 <= float(y_val) <= 30.0
        }
        dm_vals: list[float] = []
        for tk_c, (d1, y1) in m_now.items():
            old_rec = m_old.get(tk_c)
            if old_rec is None:
                continue
            d0, y0 = old_rec
            dy = y1 - y0
            if abs(dy) > 4.0:
                continue
            d_avg = 0.5 * (d0 + d1) / 365.0
            y_avg = 0.5 * (y0 + y1) / 100.0
            dm_vals.append(-(d_avg / (1.0 + y_avg)) * dy)
        n = len(dm_vals)
        if n < min_peers:
            continue
        dm_vals.sort()
        b0 = sum(dm_vals) / n
        b1 = sum(j * dm_vals[j] for j in range(n)) / (n * (n - 1))
        l2 = 2.0 * b1 - b0
        if l2 <= 1e-10:
            continue
        lscales.append(l2)
    if len(lscales) < min_obs + 1:
        return None
    prev_vals = lscales[:-1]
    cur_val = lscales[-1]
    mu = sum(prev_vals) / len(prev_vals)
    var = sum((x - mu) ** 2 for x in prev_vals) / len(prev_vals)
    sd = math.sqrt(var)
    if sd <= min_sd:
        return None
    return (cur_val - mu) / sd, cur_val


def detect_bond_corp_ofz_dmod15_lscale_z20_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect TQCB absorption when SU26* ``-D_mod * delta_y15`` L-scale (``L2``) compresses (``Z20 <= -1.00``).

    Reuses already-computed ``ofz_curve_by_date`` (zero extra HTTP / scanner changes, zero ``cmom60``
    or ``peer_g4`` dependency): measures cross-sectional dispersion of 15-curve-date
    duration-adjusted OFZ returns via unbiased sample L-scale ``L2 = 2*b1 - b0`` (Hosking 1990)
    strictly lagged at ``bars[-2].ts.date()``. Compression ``Z20 <= -1.00`` signals a balanced,
    low-dislocation sovereign curve where capital rotates back into quality corporate credit.

    Validated in Bond Pattern Lab Iteration 43 (Tracks II+VI cross-sectional L-moments, 60/40
    walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + NKD, next-open entry,
    exact aligned RGBI 5d >= -0.60%, h=20): research TR=44 (+0.471%, WR=65.9%, PF=2.69, m=7,
    mT=0.27), OOS=149 (WR=74.5%, +0.614%, PF=5.09, m=9, mT=0.16, H1/H2=+0.798%/+0.432%);
    exact prod parity (abs(dy)<=4.0 guard): ALL=192, TR=44 (+0.471%, WR=65.91%, PF=2.69),
    OOS=148 (WR=74.32%, +0.578%, PF=4.83, m=9, mT=0.162, H1/H2=+0.691%/+0.466%,
    D260=143 +0.580% PF=4.74, FILT40=122 +0.574%, EX_SBER=96 +0.606%, SEC8=131 +0.569%,
    stress+10/+20=+0.478%/+0.378%, dt5=+0.512%, dt2d=+0.670%, LOO_tk/iss=+0.518%, LOMO=+0.462%).
    Beats CTR (+0.266%, pi=0.0005, pb=0.0025, pd=0.0060) and OPP>=+1.00 (+0.240%, PF=1.77,
    pi=0.0025, pb=0.0150, pd=0.0335); NOABS OOS=268 (WR=73.5%, +0.533%, PF=4.13, pbC=0.0020,
    pbO=0.0060); EX_RGBI SIG (+0.859%) > CTR (+0.702%) > OPP (+0.467%).
    EX_ACTIVE 37/37 (100%), max MTM corr +0.480; 50/60 plateau across L in [10..25] x W in [15..30]
    x thr in [-0.8..-1.2]; monotonic ladder <-1.5: +0.811% PF=9.96. Clean 2x2 across vol20, rg_r20,
    hpw_rel, cm_lskew, g4_lskew. Stress: h15=+0.555%, s10/20=+0.514%/+0.414%, dt5=+0.549%,
    dt2d=+0.710%, d260=145 (+0.611% PF=4.97), ALLCAP=171 (+0.459%), F40=122 (+0.599%),
    exSB=97 (+0.640%), sec8=132 (+0.601%), LOO_tk/iss=+0.556%, LOMO=+0.495%.
    20-seed tie-break-free PORT56+: Sh 4.927->5.037 (+0.110), Ca 8.73->9.08 (+0.35),
    tot +7.74%->+7.96% (+0.22%), CB +0.069, F40 +0.529, NL4 +0.115, NO39 +0.049.
    """
    _ = (ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars or not ofz_curve_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    l2_stats = _compute_ofz_dmod_lscale_zscore(
        ofz_curve_by_date,
        prev.ts.date(),
        lag=15,
        window=20,
        min_dur=120.0,
        min_peers=8,
        min_obs=15,
        min_sd=1e-4,
    )
    if l2_stats is None or l2_stats[0] > -1.00:
        return None
    l2_z, l2_val = l2_stats

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Сжатие L-дисперсии ОФЗ SU26* 15д (−D_mod×Δy, L2 Z20 = {l2_z:+.2f} ≤ −1.00, L2 = {l2_val:.3f})",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_OFZ_DMOD15_LSCALE_Z20_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_ofz_dmod_dw_ew_zscore(
    ofz_curve_by_date: OfzCurveByDate,
    prev_date: date,
    *,
    lag: int = 15,
    window: int = 20,
    min_dur: float = 120.0,
    min_peers: int = 8,
    min_obs: int = 15,
    min_sd: float = 1e-4,
) -> tuple[float, float] | None:
    """Compute strictly causal Z-score of duration-weighted minus equal-weighted SU26* ``-D_mod * dy``.

    Measures whether long-duration fixed-coupon ``SU26*`` issues lead the cross-sectional
    duration-adjusted return over the preceding ``lag`` curve dates, ending strictly at
    ``prev_date`` (zero look-ahead, zero coupon-cutoff parameter, pure stdlib).
    Returns ``(zscore, cur_spread)`` or ``None`` if insufficient history or peers.
    """
    causal_dates = sorted(dt for dt in ofz_curve_by_date if dt <= prev_date)
    if len(causal_dates) <= window + lag or causal_dates[-1] != prev_date:
        return None
    start_k = len(causal_dates) - (window + 1)
    spreads: list[float] = []
    for k in range(start_k, len(causal_dates)):
        d_now = causal_dates[k]
        d_old = causal_dates[k - lag]
        m_now = {
            tk_c: (float(d_val), float(y_val))
            for tk_c, d_val, y_val in ofz_curve_by_date.get(d_now, ())
            if float(d_val) >= min_dur and 5.0 <= float(y_val) <= 30.0
        }
        m_old = {
            tk_c: (float(d_val), float(y_val))
            for tk_c, d_val, y_val in ofz_curve_by_date.get(d_old, ())
            if float(d_val) >= min_dur and 5.0 <= float(y_val) <= 30.0
        }
        dm_pairs: list[tuple[float, float]] = []
        for tk_c, (d1, y1) in m_now.items():
            old_rec = m_old.get(tk_c)
            if old_rec is None:
                continue
            d0, y0 = old_rec
            dy = y1 - y0
            if abs(dy) > 4.0:
                continue
            d_avg = 0.5 * (d0 + d1) / 365.0
            y_avg = 0.5 * (y0 + y1) / 100.0
            dm_pairs.append((d1, -(d_avg / (1.0 + y_avg)) * dy))
        n = len(dm_pairs)
        if n < min_peers:
            continue
        ew = sum(dm for _, dm in dm_pairs) / n
        w_sum = sum(d1 for d1, _ in dm_pairs)
        if w_sum <= 0.0:
            continue
        dw = sum(d1 * dm for d1, dm in dm_pairs) / w_sum
        spreads.append(dw - ew)
    if len(spreads) < min_obs + 1:
        return None
    prev_vals = spreads[:-1]
    cur_val = spreads[-1]
    mu = sum(prev_vals) / len(prev_vals)
    var = sum((x - mu) ** 2 for x in prev_vals) / len(prev_vals)
    sd = math.sqrt(var)
    if sd <= min_sd:
        return None
    return (cur_val - mu) / sd, cur_val


def detect_bond_corp_ofz_dmod15_dw_ew_z20_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect TQCB absorption when long-duration SU26* lead the 15d ``-D_mod * dy`` rally (``Z20 >= +1.00``).

    Reuses already-computed ``ofz_curve_by_date`` (zero extra HTTP / scanner edits, zero
    ``ofz_coupons`` / ``peer_g4`` / ``peer_cmom60`` dependency): computes the duration-weighted
    minus equal-weighted average of 15-curve-date duration-adjusted ``SU26*`` returns strictly
    lagged at ``bars[-2].ts.date()``. A surge ``Z20 >= +1.00`` indicates sovereign term-premium
    easing led by the long end, supporting subsequent recovery in quality corporate credit.

    Validated in Bond Pattern Lab Iteration 44 (Tracks II+VI cross-board duration leadership,
    60/40 walk-forward on ALL66 clean fixed-coupon RUB TQCB, fee_bps=25.0 + NKD, next-open entry,
    exact aligned RGBI 5d >= -0.60%, h=20): research ALL=297, TR=59 (+0.516%, WR=74.6%, PF=3.13,
    m=5, mT=0.20), OOS=238 (WR=74.8%, +0.623%, PF=5.83, m=9, 7/9 pos, mT=0.12,
    H1/H2=+0.641%/+0.605%, BT60=119 +0.605% PF=5.92 m=4); exact prod parity (jump guards):
    ALL=288, TR=59 (+0.516%, WR=74.58%, PF=3.13), OOS=229 (WR=73.80%, +0.594%, PF=5.44, m=9,
    mT=0.114, H1/H2=+0.574%/+0.614%, d260=217 +0.564% PF=5.00, s10/20=+0.494%/+0.394%,
    dt5=+0.550%, dt2d=+0.631%, LOO_iss=RZD +0.531%, LOMO=2026-10 +0.415%). Beats CTR (+0.184%,
    pi=0.0005, pb=0.0010, pd=0.0005) and OPP<=-1.00 (+0.185%, PF=1.61, pi=0.0005, pb=0.0005,
    pd=0.0015); NOABS OOS=377 (+0.528%, PF=4.43, pbC=0.0095, pbO=0.0005). Exact held-window RGBI
    monotonic ladders: EX1 SIG=+1.102% > CTR=+1.025% > OPP=+0.904%; EX_DUR SIG=+0.824% >
    CTR=+0.532% > OPP=+0.476% (pi_CTR=0.0005, pi_OPP=0.0010); rg_held<0 SIG=149 (+0.546%,
    WR=75.8%) vs CTR=300 (+0.040%, pb=0.0020). EX_ACTIVE 38/38 (100%), max MTM corr +0.551,
    58/60 (96.7%) plateau (L=10..25 x W=15..30 x thr=0.7..1.3). Research stress: h15=+0.524%,
    s10/20=+0.523%/+0.423%, dt5=+0.581%, dt2d=+0.662%, d260=226 (+0.596% PF=5.39),
    ALLCAP=262 (+0.512%), F40=198 (+0.575%), exSB=157 (+0.608%), sec8=208 (+0.598%),
    LOO_tk=+0.597%, LOO_iss=+0.568%, LOMO=+0.466%.
    20-seed tie-break-free PORT57+: Sh 4.927->5.026..5.032 (+0.099..+0.106), Ca +0.16..+0.17,
    tot +0.22%, CB +0.140, F40 +0.071..+0.074, NL4 +0.113..+0.120, NO39 +0.061..+0.066.
    """
    _ = (ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars or not ofz_curve_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): b.close for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    dw_stats = _compute_ofz_dmod_dw_ew_zscore(
        ofz_curve_by_date,
        prev.ts.date(),
        lag=15,
        window=20,
        min_dur=120.0,
        min_peers=8,
        min_obs=15,
        min_sd=1e-4,
    )
    if dw_stats is None or dw_stats[0] < 1.00:
        return None
    dw_z, dw_val = dw_stats

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Лидерство длинных ОФЗ SU26* 15д (DW−EW −D_mod×Δy Z20 = {dw_z:+.2f} ≥ +1.00, спред {dw_val:+.3f}%)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_OFZ_DMOD15_DW_EW_Z20_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def _compute_ofz_dmod_lg_fr_zscore(
    ofz_curve_by_date: OfzCurveByDate,
    prev_date: date,
    *,
    lag: int = 15,
    window: int = 40,
    min_dur: float = 120.0,
    front_max_dur: float = 900.0,
    long_min_dur: float = 1800.0,
    min_per_bucket: int = 2,
    min_obs: int = 25,
    min_sd: float = 1e-4,
) -> tuple[float, float] | None:
    """Compute strictly backward-causal Z-score of SU26* long (>1800d) minus front (<900d) ``-D_mod * dy``."""
    causal_dates = sorted(dt for dt in ofz_curve_by_date if dt <= prev_date)
    if len(causal_dates) <= lag or causal_dates[-1] != prev_date:
        return None
    need_end_positions = window + 1
    start_pos = max(lag, len(causal_dates) - need_end_positions)
    spreads: list[float] = []
    for pos in range(start_pos, len(causal_dates)):
        d_now = causal_dates[pos]
        d_old = causal_dates[pos - lag]
        m_now = {
            tk_c: (float(d_val), float(y_val))
            for tk_c, d_val, y_val in ofz_curve_by_date.get(d_now, ())
            if float(d_val) >= min_dur and 5.0 <= float(y_val) <= 30.0
        }
        m_old = {
            tk_c: (float(d_val), float(y_val))
            for tk_c, d_val, y_val in ofz_curve_by_date.get(d_old, ())
            if float(d_val) >= min_dur and 5.0 <= float(y_val) <= 30.0
        }
        front_vals: list[float] = []
        long_vals: list[float] = []
        for tk_c, (d1, y1) in m_now.items():
            old_rec = m_old.get(tk_c)
            if old_rec is None:
                continue
            d0, y0 = old_rec
            dy = y1 - y0
            if abs(dy) > 4.0:
                continue
            d_avg = 0.5 * (d0 + d1) / 365.0
            y_avg = 0.5 * (y0 + y1) / 100.0
            dm = -(d_avg / (1.0 + y_avg)) * dy
            if d1 < front_max_dur:
                front_vals.append(dm)
            elif d1 > long_min_dur:
                long_vals.append(dm)
        if len(front_vals) < min_per_bucket or len(long_vals) < min_per_bucket:
            continue
        spreads.append((sum(long_vals) / len(long_vals)) - (sum(front_vals) / len(front_vals)))
    if len(spreads) < min_obs + 1:
        return None
    prev_vals = spreads[:-1]
    cur_val = spreads[-1]
    mu = sum(prev_vals) / len(prev_vals)
    var = sum((x - mu) ** 2 for x in prev_vals) / len(prev_vals)
    sd = math.sqrt(var)
    if sd <= min_sd:
        return None
    return (cur_val - mu) / sd, cur_val


def detect_bond_ofz_dmod15_lg_fr_z40_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ (120-1100d) LONG when long-end (>1800d) leads front-end (<900d) 15d ``-D_mod * dy`` (``Z40 >= +1.00``).

    Reuses already-computed ``ofz_curve_by_date`` (zero extra HTTP / scanner edits, zero
    ``ofz_coupons`` / ``peer_g4`` / ``peer_cmom60`` dependency, no candle absorption filter
    required): computes ``mean(dm15[dur>1800d]) - mean(dm15[dur<900d])`` strictly lagged at
    ``bars[-2].ts.date()`` and enters LONG when its causal 40-observation Z-score ``>= +1.00``.

    Validated in Bond Pattern Lab Iteration 45 (Tracks I+III sovereign curve duration leadership,
    60/40 walk-forward on clean SU26* TQOB 120-1100d, fee_bps=15.0 + NKD, next-open entry,
    exact aligned RGBI 5d >= -0.60%, h=20): research ALL=300, TR=147 (+0.962%, WR=78.23%, PF=7.01,
    m=9, mT=0.238, H1/H2=+0.815%/+1.107%), OOS=153 (WR=92.16%, +0.658%, PF=26.56, m=7, 7/7 pos,
    mT=0.209, H1/H2=+0.741%/+0.577%); exact prod parity (jump guards): ALL=293, TR=147 (+0.962%,
    WR=78.23%, PF=7.01), OOS=146 (WR=91.78%, +0.670%, PF=25.82, m=7, mT=0.205,
    H1/H2=+0.798%/+0.542%). Beats CTR (+0.303%, pi=0.0005, pb=0.0005, pd=0.0010)
    and OPP<=-1.00 (+0.363%, pi=0.0020, pb=0.0310, pd=0.0180). Exact held-window RGBI ladders:
    EX1 SIG=+1.270% > CTR=+1.091% >> OPP=+0.094%; EX_DUR SIG=+0.909% > CTR=+0.667% >> OPP=+0.298%.
    rg_held<0 SIG=123 (+0.571%) vs CTR=326 (+0.025%); >=0 SIG=30 (+1.014%) vs CTR=206 (+0.741%).
    EX_ACTIVE TQOB 19/19 (100%), max MTM corr +0.669 (dmod_ret15_rank_s1100); 4/4 2x2 vs top-4
    closest TQOB detectors PASS (pi<=0.0075, pb<=0.0125, pd<=0.0140). Plateau 47/48 (97.9%)
    across L[10..25] x W[20..50] x thr[0.7..1.3]. Stress: +10/+20bps=+0.558%/+0.458% (PF=17.27/10.64),
    h15=+0.536% (PF=23.10), d260=+0.658%, BT60/40 TE=120 WR=93.3% +0.609% PF=133.19,
    dt5=+0.622%, dt2d=+0.620%, LOO=SU26232 (+0.618%), LOMO=2026-03 (+0.553%).
    50-seed tie-break-free PORT58+: Sh 4.939->4.960 (+0.020), Ca 8.85->8.86, tot +7.75%->+7.78%,
    OB+ +0.006, NO39 +0.000, F40 +0.001.
    """
    _ = (ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 43 or not rgbi_bars or not ofz_curve_by_date:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    lf_stats = _compute_ofz_dmod_lg_fr_zscore(
        ofz_curve_by_date,
        prev.ts.date(),
        lag=15,
        window=40,
        min_dur=120.0,
        front_max_dur=900.0,
        long_min_dur=1800.0,
        min_per_bucket=2,
        min_obs=25,
        min_sd=1e-4,
    )
    if lf_stats is None or lf_stats[0] < 1.00:
        return None
    lf_z, lf_val = lf_stats

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Лидерство длинного конца ОФЗ SU26* 15д (>1800д − <900д Z40 = {lf_z:+.2f} ≥ +1.00, спред {lf_val:+.3f}%)",
        f"ОФЗ SU26*, дюрация {dur:.0f} дн., доходность {last.yield_close:.2f}%",
        f"Оборот {last.value_rub / 1e6:.0f} млн ₽, RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_DMOD15_LG_FR_Z40_S1100_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_same_issuer_g4_gap_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect TQCB same-issuer relative-value cheapness (``g4_i - mean_sib(g4) >= +0.15 pp``) with absorption.

    Reuses already-computed ``peer_g4_by_date`` (zero extra HTTP / scanner edits) strictly
    lagged at ``bars[-2].ts.date()``. Explicitly excludes fallback ISIN prefix keys
    (``RU000*``, e.g., ``RU000A10``) so only genuine multi-bond issuers/originator programs
    (``RZD``, ``GTLK``, ``SBSEC``, ``SBER``, ``ATOM``, ``AFKS``, ``SELG``, ``TBANK_ABS``) are
    compared, holding credit risk constant while capturing supply/liquidity dislocations.

    Validated in Bond Pattern Lab Iteration 48 (Track II same-issuer relative-value,
    60/40 walk-forward on ALL66 clean fixed-coupon RUB TQCB, exact ``bond_scanner_service.py``
    ``peer_g4_by_date`` parity, fee_bps=25.0 + NKD, next-open entry, exact aligned RGBI 5d >= -0.60%,
    h=20): ALL=162, TR=40/5m (+0.431%, WR=62.5%, PF=2.18), OOS=122/10m (WR=77.05%, +0.733%,
    PF=5.59, mT=0.139, H1/H2=+0.560%/+0.906%, UQ=8 +0.636%). Beats CTR (n=192, +0.159%,
    pi/pb/pd=0.0005/0.0005/0.0005) and OPP<=-0.15 (n=97, -0.047%, pi/pb/pd=0.0005/0.0005/0.0005).
    Exact held-window RGBI monotonic ladders: EX1 +1.318/+0.850/+0.632%; EX_DUR
    +0.904/+0.470/+0.272%; DN-MKT (rg_held<0) 76 (+0.419%) vs 144 (-0.017%).
    Robust across NOABS (OOS=187, WR=68.45%, +0.513%, PF=3.00, pi/pb/pd<=0.0010), ALLCAP
    (OOS=126, +0.685%, PF=4.59), LIVE_FILT40 (OOS=84, +0.627%, PF=4.10, OPP=-0.136%),
    h15 (+0.617%, PF=5.39), 8/8 threshold plateau (0.05..0.50: +0.576%..+0.744%), 4/4 lag
    plateau (lag=0/1/2/5), and 2x2 confounders (dcpn>=0, dpx>=0, px>=100, ddur<=0, dyld<=0,
    own_g4<2.0, ex_RZD +0.615%, ex_GTLK +0.661%, ex_SBER+SBSEC +0.767%, dt2d=+0.709%,
    next_close=+0.614%, d260=+0.711%). LOO_iss=RZD (+0.609%). EX_ACTIVE 37/39 (94.9%),
    CORR vs idio_g_volshock=+0.333 (maxC=+0.594 vs eg4_vr5). 200-seed tie-break-free:
    CB39 +0.046 Sh (+0.18% tot), NL4 +0.006 Sh, NO39 +0.000 Sh, PORT59 -0.012 Sh (+0.03% tot).
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars or not peer_g4_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    pmap = peer_g4_by_date.get(prev.ts.date())
    if not pmap or tk not in pmap:
        return None
    my_iss_raw, my_g4_raw = pmap[tk]
    my_iss = str(my_iss_raw or "").strip().upper()
    my_g4 = float(my_g4_raw)
    if not my_iss or my_iss.startswith("RU000") or not (0.5 <= my_g4 <= 5.5):
        return None

    sibs = [
        float(sg)
        for stk, (siss, sg) in pmap.items()
        if str(stk).strip().upper() != tk
        and str(siss or "").strip().upper() == my_iss
        and 0.5 <= float(sg) <= 5.5
    ]
    if not sibs:
        return None
    sib_mean = sum(sibs) / len(sibs)
    gap = my_g4 - sib_mean
    if gap < 0.15:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Дешевизна внутри эмитента {my_iss}: G4 {my_g4:.2f}% vs ср. {sib_mean:.2f}% ({len(sibs)} вып., спред {gap:+.2f} п.п. ≥ +0.15)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_SAME_ISSUER_G4_GAP_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_same_issuer_cmom60_disp_absorb_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] | None = None,
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect TQCB long on same-issuer 60d beta-stripped credit-momentum dispersion.

    Same-issuer relative dispersion (Iteration 50, Track II+VII, strictly causal lag at
    ``bars[-2].ts.date()``): within real multi-bond issuers (strictly excluding the
    ``RU000*`` fallback ISIN-prefix bucket), a bond whose lagged 60-bar beta-stripped
    ``cmom60`` diverges from its siblings' mean by ``|cm_i - mean_sib(cm)| >= 1.00``
    (either lagging catch-up OR leading informed-flow continuation) with daily absorption
    outperforms stagnant center siblings (``|gap| < 1.00``). Zero ``peer_g4`` dependency,
    zero ``N=2`` z-score degeneracy, zero scanner changes (reuses ``peer_cmom60_by_date``).

    Validated 60/40 walk-forward (2y MOEX ISS through 2026-12-30, fee=25bps + NKD, h=20):
    ALL=107, TR=39/5m (WR=64.1%, +0.481%, PF=2.46, mT=0.487), OOS=68/9m (WR=76.47%,
    +0.743%, PF=5.94, mT=0.162, H1/2=+0.886/+0.600%); both tails positive (gap<=-1.00:
    +0.859% PF=4.70; gap>=+1.00: +0.634% PF=9.59 vs center +0.361% PF=2.61); strictly
    non-degenerate N>=3 (+0.724% vs +0.327%, pb=0.0080). CTR(305, +0.361%)
    pi/pb/pd=0.0005/0.0020/0.0370; OPP(|gap|<0.50, 202, +0.392%)
    pi/pb/pd=0.0035/0.0065/0.0480; EX_DUR=+0.845% vs CTR +0.610%; DN-MKT=+0.407% vs
    +0.236%. BT60=+0.704% PF=5.14, h15=+0.596%, s10/20=+0.643/+0.543%, nc=+0.769%,
    dt5=+0.590%, dt2d=+0.677%, d260=+0.830%, F40=+0.701%, sec8=+0.743%, LOO_iss=SBER
    (+0.702%), LOMO=2026-10 (+0.625%), 9/9 threshold plateau (0.60..1.50), 4/4 lag plateau
    (0/1/2/5). EA=40/40, maxCorr=+0.469, 6/6 2x2 [OFF nearest] pb<=0.0060.
    200-seed tie-break-free: PORT60 +0.066 Sh (+0.18 Ca, +0.12% tot), CB40 +0.036,
    NL4 +0.051, NO39 +0.059, F40 +0.301.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars or not peer_cmom60_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    cmap = peer_cmom60_by_date.get(prev.ts.date())
    if not cmap or tk not in cmap:
        return None
    my_iss_raw, my_cm_raw = cmap[tk]
    my_iss = str(my_iss_raw or "").strip().upper()
    my_cm = float(my_cm_raw)
    if not my_iss or my_iss.startswith("RU000") or not math.isfinite(my_cm):
        return None

    sibs = [
        float(sc)
        for stk, (siss, sc) in cmap.items()
        if str(stk).strip().upper() != tk
        and str(siss or "").strip().upper() == my_iss
        and math.isfinite(float(sc))
    ]
    if not sibs:
        return None
    sib_mean = sum(sibs) / len(sibs)
    gap = my_cm - sib_mean
    if abs(gap) < 1.00:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    side_ru = "отставание" if gap < 0.0 else "лидерство"
    reasons = (
        f"Дисперсия 60д кредит. моментума внутри {my_iss} ({side_ru}): {my_cm:+.2f} vs ср. {sib_mean:+.2f} ({len(sibs)} вып., |Δ|={abs(gap):.2f} ≥ 1.00)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_SAME_ISSUER_CMOM60_DISP_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_tkt_cv20_absorb_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] | None = None,
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect TQCB long on lagged 20-bar ticket-size CV dispersion with absorption.

    Institutional-block / retail odd-lot clientele dispersion (Iteration 51, Track IV
    microstructure, pure stdlib, strictly causal ``bars[-21:-1]``): when the lagged
    coefficient of variation of daily average ticket size ``VALUE / NUMTRADES`` is
    ``CV >= 1.10`` (``>= 12`` valid bars, right-skewed mix of institutional blocks and
    odd-lot flow) accompanied by daily buying absorption (``close_pos >= 0.50``,
    ``lower_wick >= 0.35`` or green close), corporate bonds outperform low-dispersion
    peers across all issuers (including ``RU000*``) with zero curve/peer dependencies.

    Validated 60/40 walk-forward (2y MOEX ISS through 2026-12-30, fee=25bps + NKD, h=20):
    ALL=106, TR=21/4m (WR=61.9%, +0.354%, PF=2.44, mT=0.286), OOS=85/10m (WR=76.47%,
    +0.550%, PF=5.00, mT=0.176, H1/2=+0.496/+0.603%; exact prod parity with jump guards:
    +0.544%, PF=4.95, mT=0.153, wf_h1/h2=+0.514/+0.572%). CTR(578, +0.318%)
    pi/pb/pd=0.0115/0.0155/0.0090; OPP(CV<=0.65, 367, +0.232%)
    pi/pb/pd=0.0040/0.0080/0.0070; NOABS=165 (+0.512%, PF=4.49, pi/pb/pd=0.0010/0.0030/0.0030;
    OFF block_absorb/tkt_dn_asym/vmt_bf_shift/quiet_range all pi<=0.0125, pb<=0.0305, pd<=0.0495);
    2x2 CV>=1.10 x block_absorb (AB): 11=+0.592%, 10=+0.454%, 01=+0.403%, 00=+0.296%;
    scale-free sd(log(tkt))>=0.85 NOABS: +0.498% vs +0.254% (pb=0.0035).
    EX1=+1.295 vs +1.005, EX_DUR=+0.846 vs +0.606, DN-MKT(57)=+0.506% vs +0.169%.
    ALLCAP=+0.518%, F40=+0.443%, exSBER+SBSEC=+0.501%, sec8=+0.526%, h15=+0.367%,
    stress +10/+20bps=+0.450/+0.350%, BT60=+0.603% PF=11.78, d260=+0.479%,
    LOO_tk=RU000A10FV69 (+0.488%), LOO_iss=RU000A10 (+0.500%), LOMO=2026-04 (+0.486%),
    20/20 w x thr plateau (w=15..30, thr=0.9..1.3), 4/4 lag plateau (0/1/2/5),
    13/13 confounder splits positive, EA=41/41.
    200-seed tie-break-free: PORT61 +0.010 Sh (+0.04 Ca), CB41 +0.041, NO39 +0.007.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    tickets = [
        b.value_rub / b.num_trades
        for b in bars[-21:-1]
        if b.num_trades > 0 and b.value_rub > 0.0
    ]
    if len(tickets) < 12:
        return None
    tkt_mean = sum(tickets) / len(tickets)
    if tkt_mean <= 0.0:
        return None
    tkt_var = sum((x - tkt_mean) ** 2 for x in tickets) / len(tickets)
    tkt_cv = math.sqrt(tkt_var) / tkt_mean
    if tkt_cv < 1.10:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Дисперсия среднего чека 20д (лаг, {len(tickets)} баров): CV={tkt_cv:.2f} ≥ 1.10 (присутствие блок-сделок)",
        f"Выкуп внутри дня (закр. {close_pos * 100:.0f}%, ниж. тень {lower_wick * 100:.0f}%)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_TKT_CV20_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_tkt_dn_disp20_long(
    ticker: str,
    instrument_id: str,
    bars: Sequence[BondDailyBar],
    *,
    rgbi_bars: Sequence[DailyBar] | None = None,
    alias: str = "",
    coupon_pct: float | None = None,
    duration_days: float | None = None,
    days_to_maturity: int | None = None,
    ofz_curve_by_date: OfzCurveByDate | None = None,
    ofz_coupons: Mapping[str, float] | None = None,
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect TQCB long on lagged 20-bar down-day log-ticket dispersion (no absorption required).

    Downside clientele heterogeneity (Iteration 53, Track IV microstructure, pure stdlib,
    strictly causal ``bars[-21:-1]``): when the population standard deviation of
    ``log(VALUE / NUMTRADES)`` measured strictly on down sessions (``close < prev_close``,
    ``>= 4`` sessions) is ``>= 0.80`` — reflecting institutional block accumulation colliding
    with retail selling on red days — corporate bonds subsequently outperform across all
    issuers (including ``RU000*``) with zero curve/peer dependencies and without requiring
    an intraday absorption candle.

    Validated 60/40 walk-forward (2y MOEX ISS through 2026-12-30, fee=25bps + NKD, h=20):
    research (len_all>=12) ALL=227, TR=31/6m (WR=61.3%, +0.278%, PF=1.88, mT=0.26),
    OOS=196/10m (WR=75.5%, +0.504%, PF=3.93, mT=0.143, maxI=0.245, top2d=0.051,
    H1/2=+0.402/+0.606%); exact prod parity ALL=232, TR=31/6m (+0.278%, PF=1.88),
    OOS=201/10m (WR=76.12%, +0.514%, PF=3.96, mT=0.139, wf_h1/h2=+0.409/+0.619%).
    CTR(987, +0.256%) pi/pb/pd=0.0005/0.0035/0.0355; OPP(<=0.50, 542, +0.213%)
    pi/pb/pd=0.0005/0.0030/0.0280; EX1=+1.096 vs +1.031; DN-MKT(121)=+0.325% vs +0.090%.
    Killer 2x2 controls: all_sd<0.80 (11=26/+0.891% WR=92.3% vs 01=917/+0.234%, pb=0.0005),
    up_sd<0.80 (pb=0.0190), cv_tkt<1.10 (11=81/+0.609% vs +0.229%, pb=0.0005),
    OFF_62_cv_tkt (11=135/+0.504% vs 01=951/+0.242%, pb=0.0040; 69% disjoint from 62nd).
    20/20 w x thr plateau (w=15..30, thr=0.65..1.00), 4/4 lag plateau (0/1/2/5),
    4/4 liquidity/cap slices (v10 +0.386%, v20 +0.466%, v40 +0.504%, ALLCAP +0.470%),
    AB==1 (+0.542% PF=4.56) & AB==0 (+0.453% PF=3.28), BT60=+0.659% PF=7.75,
    stress +10/+20bps=+0.404/+0.304%, LOO_tk=RU000A105VQ5 (+0.456%), LOMO=2026-10 (+0.368%),
    EA=42/42. Caveats: maxC=+0.738 vs tkt_cv20_absorb_long, OFF_gap_share pb=0.0955,
    UQ=20 (+0.142%). 200-seed tie-break-free: PORT62 +0.004 Sh (Ca -0.02), CB42 +0.014,
    NL4 +0.009, NO39 +0.013, F40 +0.347.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 22 or not rgbi_bars:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
        return None

    if prev.duration_days is not None and abs(dur - prev.duration_days) > 250.0:
        return None
    if prev.yield_close is not None and abs(last.yield_close - prev.yield_close) > 5.0:
        return None

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    dn_log_tickets: list[float] = []
    n_bars = len(bars)
    for idx in range(n_bars - 21, n_bars - 1):
        bar = bars[idx]
        prev_bar = bars[idx - 1]
        if prev_bar.close <= 0.0 or bar.close <= 0.0:
            continue
        if bar.close >= prev_bar.close:
            continue
        if bar.num_trades > 0 and bar.value_rub > 0.0:
            dn_log_tickets.append(math.log(bar.value_rub / bar.num_trades))
    if len(dn_log_tickets) < 4:
        return None
    dn_mu = sum(dn_log_tickets) / len(dn_log_tickets)
    dn_var = sum((x - dn_mu) ** 2 for x in dn_log_tickets) / len(dn_log_tickets)
    dn_sd = math.sqrt(dn_var)
    if dn_sd < 0.80:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Дисперсия чека на днях падения 20д (лаг, {len(dn_log_tickets)} красных баров): SD(ln чек)={dn_sd:.2f} ≥ 0.80",
        "Смешение институциональных блоков и розничных продаж на проливах",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_TKT_DN_DISP20_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_g4_z_mad60_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect TQCB long on MAD-robust 60-bar lagged 4p NS+Coupon G-spread Z-score >= 1.20 with absorption.

    Iteration 54 (Track II credit spread mean-reversion, pure stdlib, zero scanner edits —
    reuses ``peer_g4_by_date``, strictly causal window ``bars[-61:-1]``): computes the robust
    modified Z-score ``(g4_{t-1} - median(g4_{t-60..t-1})) / (1.4826 * MAD)`` requiring
    ``>= 30`` valid lagged observations and ``Z_MAD >= 1.20`` paired with daily absorption
    (``close_pos >= 0.50``, ``lower_wick >= 0.35`` or green bar), ``yld 10-20%``,
    ``dur 150-950d``, ``coupon >= 5%``, ``value_rub >= 40M``, exact date-aligned
    ``RGBI 5d >= -0.60%``, ``h=20``, ``tp1=+0.80% / tp2=+1.60% / sl=-1.30%``, ``fee=25bps + NKD``.

    Validated 60/40 walk-forward (2y MOEX ISS through 2026-12-30): TR=23/5m (WR=69.6%,
    +0.245%, PF=1.66, H1/2=+0.179/+0.276%), OOS=95/10m (WR=72.6%, +0.662%, PF=4.71, mT=0.15,
    iss=12, tk=26, H1/2=+0.583/+0.722%); exact prod parity ALL=118, TR=23/5m (+0.245%,
    PF=1.66, mT=0.261), OOS=95/10m (WR=72.63%, +0.681%, PF=4.98, mT=0.158,
    wf_h1/h2=+0.592/+0.768%). Beats CTR(376, +0.277%) pi/pb/pd=0.0005/0.0025/0.0295
    and OPP(<=-0.50, 181, +0.272%) pi/pb/pd=0.0010/0.0055/0.0170; NOABS (TR=45/+0.363%,
    OOS=145/10m WR=71.7% +0.574% PF=3.76) pi/pb/pd<=0.0075/0.0130. Duration-matched
    EX_DUR=+0.456% vs CTR +0.191% vs OPP +0.180%. Beats all 7 existing G-spread detectors in
    2x2 OFF (gspread_z40 pb=0.0020, ns4_volshock pb=0.0020, idio_g_volshock pb=0.0007,
    eg4_vr5 pb=0.0007, g4_vr5 pb=0.0013, spread_z30 pb=0.0040, same_issuer_g4_gap 10=+0.962%
    pb=0.0440), gzm30<1.20 (pb=0.0007), and vol20>0.25 (pb=0.0013); stronger than ordinary
    z60 (pb=0.0160). 16/16 w x thr plateau (w=40..80, thr=0.8..1.5), 4/4 lags (0/1/2/5),
    v10=+0.399%, v20=+0.452%, ACAP=+0.431%, sec8=+0.673%, exSB=+0.655%, F40t=+0.687%,
    s10/s20=+0.562/+0.462%, BT60=+0.722% PF=6.28, LOO_tk=+0.545%, LOO_iss=+0.564%,
    LOMO=2026-10(+0.348%), UQ=5(+0.851%), EA=43/43. 200-seed tie-break-free:
    PORT63 +0.037 Sh (Ca +0.15, tot +0.14%), CB43 +0.050, NL4 +0.049, NO39 +0.048, F40 +0.121.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 31 or not rgbi_bars or not peer_g4_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    # Strictly lagged 60-bar window bars[-61:-1] (excludes current bar).
    n_bars = len(bars)
    start_idx = max(0, n_bars - 61)
    gs: list[float] = []
    for idx in range(start_idx, n_bars - 1):
        pmap = peer_g4_by_date.get(bars[idx].ts.date())
        if not pmap or tk not in pmap:
            continue
        raw_val = pmap[tk]
        g_val = float(raw_val[1]) if isinstance(raw_val, tuple) else float(raw_val)
        if math.isfinite(g_val):
            gs.append(g_val)
    if len(gs) < 30:
        return None

    g_med = float(statistics.median(gs))
    g_mad = float(statistics.median(abs(v - g_med) for v in gs)) * 1.4826
    if g_mad <= 1e-6:
        return None
    g_cur = gs[-1]
    z_mad = (g_cur - g_med) / g_mad
    if z_mad < 1.20:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Робастный Z_MAD(60) G4-спреда (лаг, {len(gs)} дн.): {z_mad:+.2f} ≥ +1.20 (G4={g_cur:.2f}% vs мед. {g_med:.2f}%)",
        f"Выкуп/поглощение на закрытии (cp={close_pos:.0%}, {'зелёная' if is_green else f'тень {lower_wick:.0%}'})",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_G4_Z_MAD60_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_corp_g4_aroon_hi60_absorb_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect TQCB long on recent 60-bar lagged 4p NS+Coupon G-spread peak (Aroon hi <= 0.30) with absorption.

    Iteration 55 (Track II credit spread mean-reversion, pure stdlib, zero scanner edits —
    reuses ``peer_g4_by_date``, strictly causal window ``bars[-61:-1]``): computes the
    parameter-free, scale-free order-statistic recency of the 60-observation G4 spread peak
    ``aroon_hi = (n - 1 - argmax(g4)) / (n - 1)`` (requiring ``>= 30`` valid lagged
    observations in ``[0.5, 5.5]`` and ``aroon_hi <= 0.30`` — peak within the most recent
    30% of the window, <= 18 bars) paired with daily absorption (``close_pos >= 0.50``,
    ``lower_wick >= 0.35`` or green bar), ``yld 10-20%``, ``dur 150-950d``, ``coupon >= 5%``,
    ``value_rub >= 40M``, exact date-aligned ``RGBI 5d >= -0.60%``, ``h=20``,
    ``tp1=+0.80% / tp2=+1.60% / sl=-1.30%``, ``fee=25bps + NKD``.

    Validated 60/40 walk-forward (2y MOEX ISS through 2026-12-30): TR=42/6m (WR=73.8%,
    +0.619%, PF=3.31, mT=0.24, H1/2=+0.706/+0.532%), OOS=145/10m (WR=75.9%, +0.663%,
    PF=5.72, mT=0.15, H1/2=+0.635/+0.690%, BT60=75/5m +0.683%). Beats CTR(512, +0.259%)
    pi/pb/pd=0.0005/0.0085/0.0005 and OPP(>=0.60, 218, +0.231%) pi/pb/pd=0.0005/0.0040/0.0005.
    EX1=+1.108% vs +1.070%/+1.060%; EX_DUR=+0.820% vs +0.618%/+0.576%; DN-MKT=80(+0.306%) vs
    +0.189%. 18/18 w x thr plateau (w=40..80, thr=0.05..0.30), 4/4 lags (0/1/2/5),
    v10M/v20M/ALLCAP/h15 all positive in TR and OOS (v10M +0.106%/+0.320%, v20M
    +0.320%/+0.429%, ALLCAP +0.560%/+0.509%, h15 +0.361%/+0.586%), dur<=500/+0.500%,
    >500/+0.739%, exSB=+0.668%, sec8=+0.676%, LOO_tk=+0.582%, LOO_iss=+0.560%,
    LOMO=2026-10(+0.443%), dt2d=+0.719%, dt5=+0.605%. Dominates #64 g4_z_mad60
    (11=+0.818%, 10=+0.482%, 01=-0.058%, pd=0.0100) and crushes spread_z30/gspread_z40/hpw/
    eg4_vr5/cmom60_skew/cmom60_lskew in 2x2 OFF (pb=0.0067..0.0260). 200-seed tie-break-free
    ALL 5 portfolios positive: PORT64 +0.053 Sh (Ca +0.17, tot +0.16%), CB44 +0.039,
    NL4 +0.043, NO39 +0.052, F40 +0.039.
    """
    _ = (ofz_curve_by_date, ofz_coupons, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQCB"):
        return None
    if len(bars) < 31 or not rgbi_bars or not peer_g4_by_date:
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
    if last.yield_close is None or not (10.0 <= last.yield_close <= 20.0):
        return None
    if last.value_rub < 40_000_000.0 or last.close <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    # Strictly lagged 60-bar window bars[-61:-1] (excludes current bar).
    n_bars = len(bars)
    start_idx = max(0, n_bars - 61)
    gs: list[float] = []
    for idx in range(start_idx, n_bars - 1):
        pmap = peer_g4_by_date.get(bars[idx].ts.date())
        if not pmap or tk not in pmap:
            continue
        raw_val = pmap[tk]
        g_val = float(raw_val[1]) if isinstance(raw_val, tuple) else float(raw_val)
        if math.isfinite(g_val) and 0.5 <= g_val <= 5.5:
            gs.append(g_val)
    if len(gs) < 30:
        return None

    hi_idx = max(range(len(gs)), key=lambda k: gs[k])
    aroon_hi = (len(gs) - 1 - hi_idx) / (len(gs) - 1)
    if aroon_hi > 0.30:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    bars_since_hi = len(gs) - 1 - hi_idx
    reasons = (
        f"Свежий пик G4-спреда (Aroon60 lag, {len(gs)} дн.): {aroon_hi:.2f} ≤ 0.30 (пик {gs[hi_idx]:.2f}% {bars_since_hi} дн. назад, тек. {gs[-1]:.2f}%)",
        f"Выкуп/поглощение на закрытии (cp={close_pos:.0%}, {'зелёная' if is_green else f'тень {lower_wick:.0%}'})",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн., RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_CORP_G4_AROON_HI60_ABSORB_SIGNAL,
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
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


def detect_bond_ofz_ns4_vwas_dev20_s1100_long(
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
) -> SwingCandidate | None:
    """Detect SU26* OFZ (120-1100d) cheap vs its own 20d volume-weighted NS4 residual (VWAS dev >= +0.10 pp).

    Reuses ``ofz_curve_by_date`` and ``ofz_coupons`` (zero extra HTTP / scanner changes):
    over the strictly causal lagged window ``bars[-21:-1]`` (excluding current bar ``bars[-1]``),
    fits 4-parameter Nelson-Siegel + coupon model (``tau=1.8y``) per date, computes each bar's
    residual ``r_t = yield_close - NS4(dur, cpn)``, and requires
    ``r_{t-1} - (sum(v_t * r_t) / sum(v_t)) >= +0.10 pp`` (at least 10 valid observations,
    no candle absorption filter required).

    Validated in Bond Pattern Lab Iteration 56 (Track III+IV VWAS anchoring,
    60/40 walk-forward, fee_bps=15.0 + NKD, next-open entry, exact aligned RGBI 5d >= -0.60%, h=20):
    prod parity ALL=170, TR=103/13m (WR=68.93%, +0.617%, PF=3.27, mT=0.272),
    OOS=67/10m (WR=88.06%, +0.621%, PF=17.11, mT=0.343, wf_h1=+0.633%, wf_h2=+0.610%);
    research (without jump-guard, i>=62) TR=87/13m (+0.450%, PF=2.40), OOS=71/10m (9/10+, WR=90.1%, +0.658%, PF=19.56).
    25/25 (100%) plateau (w=15..60 x thr=0.04..0.14), 4/4 lags (0/1/2/5), 4/4 tau (1.2..2.2),
    3/3 vol (0/20/40M), 3/3 horizons (h=10/15/20), dmax=1500 (+0.366%/+0.450% PF=6.54);
    beats unweighted EW residual monotonically across 0.04..0.18, beats ANY_5_CURVE_OB
    (OFF pi=0.0460 pd=0.0053) and ANY_20_TQOB (OFF pi=0.0067 pd=0.0007), maxC=+0.167,
    DN-MKT=45(+0.600%) vs 398(+0.114%), dt5=+0.573%, dt2d=+0.644%, d260=+0.635%,
    200-seed ALL 5 portfolios positive (P65=+0.0329 Ca=+0.10, OB20=+0.0749, NL4=+0.0462,
    NO39=+0.0332, F40=+0.0256).
    """
    _ = (peer_g4_by_date, peer_cmom60_by_date)
    tk = (ticker or "").strip().upper()
    iid = (instrument_id or "").strip().upper()
    if not iid.endswith("_TQOB") or not tk.startswith("SU26"):
        return None
    if len(bars) < 43 or not rgbi_bars or not ofz_curve_by_date or not ofz_coupons:
        return None

    alias_l = (alias or "").lower()
    if any(tok in alias_l for tok in _FORBIDDEN_ALIAS_TOKENS):
        return None
    if days_to_maturity is not None and days_to_maturity < 120:
        return None

    last = bars[-1]
    prev = bars[-2]
    eff_coupon = last.coupon_pct if last.coupon_pct is not None else coupon_pct
    if eff_coupon is None or eff_coupon <= 0.0:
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

    rgbi_by_date = {b.ts.date(): float(b.close) for b in rgbi_bars if b.close > 0.0}
    rgbi_cur = rgbi_by_date.get(last.ts.date())
    rgbi_prev5 = rgbi_by_date.get(bars[-6].ts.date())
    if rgbi_cur is None or rgbi_prev5 is None or rgbi_prev5 <= 0.0:
        return None
    rgbi_ret_5d = ((rgbi_cur - rgbi_prev5) / rgbi_prev5) * 100.0
    if rgbi_ret_5d < -0.60:
        return None

    # Strictly causal 20-bar lagged window ending at bars[-2] (excludes current bar bars[-1])
    win_start = len(bars) - 21
    win_end = len(bars) - 1
    weighted_sum = 0.0
    vol_sum = 0.0
    valid_n = 0
    prev_res: float | None = None
    for idx in range(win_start, win_end):
        bar = bars[idx]
        if (
            bar.yield_close is None
            or bar.duration_days is None
            or bar.duration_days <= 0.0
            or bar.value_rub <= 0.0
        ):
            continue
        pts = ofz_curve_by_date.get(bar.ts.date())
        if not pts:
            continue
        pts4 = [
            (float(d_val), float(y_val), float(ofz_coupons.get(pt_tk, 0.0) or 0.0))
            for pt_tk, d_val, y_val in pts
            if float(d_val) >= 120.0 and 5.0 <= float(y_val) <= 30.0 and ofz_coupons.get(pt_tk)
        ]
        if len(pts4) < 8:
            continue
        beta4 = _fit_ns_coupon(pts4, tau_years=_OFZ_NS_TAU_YEARS)
        if beta4 is None:
            continue
        bar_cpn = float(bar.coupon_pct if bar.coupon_pct is not None else eff_coupon)
        fit_y = _eval_ns_coupon(beta4, float(bar.duration_days), bar_cpn, tau_years=_OFZ_NS_TAU_YEARS)
        res = float(bar.yield_close) - fit_y
        weighted_sum += res * float(bar.value_rub)
        vol_sum += float(bar.value_rub)
        valid_n += 1
        if idx == win_end - 1:
            prev_res = res

    if valid_n < 10 or vol_sum <= 0.0 or prev_res is None:
        return None
    vwas = weighted_sum / vol_sum
    vwas_dev = prev_res - vwas
    if vwas_dev < 0.10:
        return None

    from tinvest_signal_engine.domain.signal_horizon import SwingCandidate

    entry = float(last.close)
    atr_pct = _bond_daily_atr_pct(bars, period=14)
    stop = entry * (1.0 - 0.013)
    tp1 = entry * (1.0 + 0.008)
    tp2 = entry * (1.0 + 0.016)
    reasons = (
        f"Отклонение ОФЗ от объёмно-взвеш. 20д остатка NS4 VWAS = {vwas_dev:+.3f} п.п. ≥ +0.10 (лаг, n={valid_n})",
        f"Лаг остаток к 4p кривой NS+Coupon {prev_res:+.3f} п.п. vs VWAS {vwas:+.3f} п.п. (возврат к объёмному якорю)",
        f"Доходность {last.yield_close:.2f}%, дюрация {dur:.0f} дн. (120–1100 дн.), оборот {last.value_rub / 1e6:.1f} млн ₽, RGBI 5д {rgbi_ret_5d:+.2f}%",
    )
    return SwingCandidate(
        ticker=tk,
        instrument_id=iid,
        signal_type=_BOND_OFZ_NS4_VWAS_DEV20_S1100_SIGNAL,
        direction="long",
        entry_low=round(entry * 0.9985, 4),
        entry_high=round(entry * 1.0015, 4),
        entry_mid=round(entry, 4),
        stop_price=round(stop, 4),
        tp1_price=round(tp1, 4),
        tp2_price=round(tp2, 4),
        daily_atr_pct=round(atr_pct, 4),
        potential_pct=round(((tp2 - entry) / entry) * 100.0, 4),
        risk_reward=round((tp2 - entry) / max(1e-6, entry - stop), 4),
        confluence_score=4,
        confluence_reasons_ru=reasons,
        carry_note_ru=f"Без маржинального плеча; купон {eff_coupon:.2f}%/год начисляется ежедневно (НКД).",
        holding_window_ru="5–20 торг. дн.",
        detected_at=last.ts,
    )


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
    detect_bond_corp_idio_g_volshock_long,
    detect_bond_ofz_kink_z30_vol_reclaim_long,
    detect_bond_corp_block_absorb_long,
    detect_bond_ofz_comp_block_absorb_long,
    detect_bond_corp_updn_asym_absorb_long,
    detect_bond_ofz_intraday_minus_gap_s1100_long,
    detect_bond_ofz_tkt_med_asym_s1100_long,
    detect_bond_corp_quiet_range_absorb_long,
    detect_bond_ofz_salience_rgbi_s1100_long,
    detect_bond_corp_gspread_ac1_absorb_long,
    detect_bond_corp_lambda_asym_absorb_long,
    detect_bond_ofz_cgw_vol_cont_s1100_long,
    detect_bond_corp_gspread_widen_vol_long,
    detect_bond_ofz_ret_vol_corr_s1100_long,
    detect_bond_ofz_low_beta_rgbi_s1100_long,
    detect_bond_corp_hy_cmom60_absorb_long,
    detect_bond_corp_cmom60_gspread_pullback_long,
    detect_bond_corp_gap_share_long,
    detect_bond_ofz_lsc_dyres10_s1100_long,
    detect_bond_corp_abdi_ranaldo_comp_absorb_long,
    detect_bond_corp_cmf20_exhaust_long,
    detect_bond_corp_rsj15_ex_rgbi_long,
    detect_bond_ofz_rsj20_ex_rgbi_s1100_long,
    detect_bond_corp_ex_ui15_absorb_long,
    detect_bond_ofz_coskew40_rgbi_s1100_long,
    detect_bond_corp_dg4_decel_absorb_long,
    detect_bond_corp_dur_lag10_rgbi_absorb_long,
    detect_bond_corp_ex_sflow20_long,
    detect_bond_ofz_curve_skew_s1100_long,
    detect_bond_corp_hv_dur_lag10_absorb_long,
    detect_bond_ofz_hv_dur_lag10_s1100_long,
    detect_bond_ofz_ex_ui15_absorb_s1100_long,
    detect_bond_corp_ew5_orth_long,
    detect_bond_corp_g4_vr5_absorb_long,
    detect_bond_corp_cs_tight_z5_absorb_long,
    detect_bond_corp_eg4_vr5_absorb_long,
    detect_bond_corp_er_body20_absorb_long,
    detect_bond_ofz_ns4_cheap_absorb_s1100_long,
    detect_bond_corp_tkt_dn_asym_absorb_long,
    detect_bond_corp_vc_buyfrac_shift_absorb_long,
    detect_bond_corp_ofz_wings_belly_z30_absorb_long,
    detect_bond_corp_vmt_bf_shift_absorb_long,
    detect_bond_corp_ofz_wvb4_chg10_absorb_long,
    detect_bond_corp_ofz_curve_skew_absorb_long,
    detect_bond_ofz_dmod_ret15_rank_s1100_long,
    detect_bond_corp_cmom60_skew_z30_absorb_long,
    detect_bond_corp_cmom60_lskew_z20_absorb_long,
    detect_bond_corp_ofz_dmod15_lscale_z20_absorb_long,
    detect_bond_corp_ofz_dmod15_dw_ew_z20_absorb_long,
    detect_bond_ofz_dmod15_lg_fr_z40_s1100_long,
    detect_bond_corp_same_issuer_g4_gap_absorb_long,
    detect_bond_corp_same_issuer_cmom60_disp_absorb_long,
    detect_bond_corp_tkt_cv20_absorb_long,
    detect_bond_corp_tkt_dn_disp20_long,
    detect_bond_corp_g4_z_mad60_absorb_long,
    detect_bond_corp_g4_aroon_hi60_absorb_long,
    detect_bond_ofz_ns4_vwas_dev20_s1100_long,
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
        _BOND_CORP_IDIO_G_VOLSHOCK_SIGNAL,
        _BOND_OFZ_KINK_Z30_VOL_SIGNAL,
        _BOND_CORP_BLOCK_ABSORB_SIGNAL,
        _BOND_OFZ_COMP_BLOCK_ABSORB_SIGNAL,
        _BOND_CORP_UPDN_ASYM_ABSORB_SIGNAL,
        _BOND_OFZ_INTRADAY_MINUS_GAP_S1100_SIGNAL,
        _BOND_OFZ_TKT_MED_ASYM_S1100_SIGNAL,
        _BOND_CORP_QUIET_RANGE_ABSORB_SIGNAL,
        _BOND_OFZ_SALIENCE_RGBI_S1100_SIGNAL,
        _BOND_CORP_GSPREAD_AC1_ABSORB_SIGNAL,
        _BOND_CORP_LAMBDA_ASYM_ABSORB_SIGNAL,
        _BOND_OFZ_CGW_VOL_CONT_S1100_SIGNAL,
        _BOND_CORP_GSPREAD_WIDEN_VOL_SIGNAL,
        _BOND_OFZ_RET_VOL_CORR_S1100_SIGNAL,
        _BOND_OFZ_LOW_BETA_RGBI_S1100_SIGNAL,
        _BOND_CORP_HY_CMOM60_ABSORB_SIGNAL,
        _BOND_CORP_CMOM60_GSPREAD_PULLBACK_SIGNAL,
        _BOND_CORP_GAP_SHARE_SIGNAL,
        _BOND_OFZ_LSC_DYRES10_S1100_SIGNAL,
        _BOND_CORP_AR_COMP_ABSORB_SIGNAL,
        _BOND_CORP_CMF20_EXHAUST_SIGNAL,
        _BOND_CORP_RSJ15_EX_RGBI_SIGNAL,
        _BOND_OFZ_RSJ20_EX_RGBI_S1100_SIGNAL,
        _BOND_CORP_EX_UI15_ABSORB_SIGNAL,
        _BOND_OFZ_COSKEW40_RGBI_S1100_SIGNAL,
        _BOND_CORP_DG4_DECEL_ABSORB_SIGNAL,
        _BOND_CORP_DUR_LAG10_RGBI_ABSORB_SIGNAL,
        _BOND_CORP_EX_SFLOW20_SIGNAL,
        _BOND_OFZ_CURVE_SKEW_S1100_SIGNAL,
        _BOND_CORP_HV_DUR_LAG10_ABSORB_SIGNAL,
        _BOND_OFZ_HV_DUR_LAG10_S1100_SIGNAL,
        _BOND_OFZ_EX_UI15_ABSORB_S1100_SIGNAL,
        _BOND_CORP_EW5_ORTH_SIGNAL,
        _BOND_CORP_G4_VR5_ABSORB_SIGNAL,
        _BOND_CORP_CS_TIGHT_Z5_ABSORB_SIGNAL,
        _BOND_CORP_EG4_VR5_ABSORB_SIGNAL,
        _BOND_CORP_ER_BODY20_ABSORB_SIGNAL,
        _BOND_OFZ_NS4_CHEAP_ABSORB_S1100_SIGNAL,
        _BOND_CORP_TKT_DN_ASYM_ABSORB_SIGNAL,
        _BOND_CORP_VC_BUYFRAC_SHIFT_ABSORB_SIGNAL,
        _BOND_CORP_OFZ_WINGS_BELLY_Z30_ABSORB_SIGNAL,
        _BOND_CORP_VMT_BF_SHIFT_ABSORB_SIGNAL,
        _BOND_CORP_OFZ_WVB4_CHG10_ABSORB_SIGNAL,
        _BOND_CORP_OFZ_CURVE_SKEW_ABSORB_SIGNAL,
        _BOND_OFZ_DMOD_RET15_RANK_S1100_SIGNAL,
        _BOND_CORP_CMOM60_SKEW_Z30_ABSORB_SIGNAL,
        _BOND_CORP_CMOM60_LSKEW_Z20_ABSORB_SIGNAL,
        _BOND_CORP_OFZ_DMOD15_LSCALE_Z20_ABSORB_SIGNAL,
        _BOND_CORP_OFZ_DMOD15_DW_EW_Z20_ABSORB_SIGNAL,
        _BOND_OFZ_DMOD15_LG_FR_Z40_S1100_SIGNAL,
        _BOND_CORP_SAME_ISSUER_G4_GAP_ABSORB_SIGNAL,
        _BOND_CORP_SAME_ISSUER_CMOM60_DISP_ABSORB_SIGNAL,
        _BOND_CORP_TKT_CV20_ABSORB_SIGNAL,
        _BOND_CORP_TKT_DN_DISP20_SIGNAL,
        _BOND_CORP_G4_Z_MAD60_ABSORB_SIGNAL,
        _BOND_CORP_G4_AROON_HI60_ABSORB_SIGNAL,
        _BOND_OFZ_NS4_VWAS_DEV20_S1100_SIGNAL,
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
    _BOND_CORP_IDIO_G_VOLSHOCK_SIGNAL: "Идиосинкразический G-spread корп. облигации vs сверстников (≥1.8×, Z30 ≥ 1.0)",
    _BOND_OFZ_KINK_Z30_VOL_SIGNAL: "Локальная бабочка ОФЗ SU26* без параметров кривой (≥1.5×, Z30 ≥ 1.2)",
    _BOND_CORP_BLOCK_ABSORB_SIGNAL: "Институциональный блок-поток и выкуп корп. облигации (оборт и чек ≥2×, yld ≤ 20%)",
    _BOND_OFZ_COMP_BLOCK_ABSORB_SIGNAL: "Сжатие диапазона и институциональный блок-поток ОФЗ SU26* (≤0.75×, чек ≥1.5×)",
    _BOND_CORP_UPDN_ASYM_ABSORB_SIGNAL: "Асимметрия дневных доходностей корп. облигации с выкупом (≥1.3×, yld ≤ 20%)",
    _BOND_OFZ_INTRADAY_MINUS_GAP_S1100_SIGNAL: "Дневной перевес ОФЗ SU26* над ночными гэпами за 20д (≥ +0.50%, 120–1100 дн.)",
    _BOND_OFZ_TKT_MED_ASYM_S1100_SIGNAL: "Асимметрия ср. чека ОФЗ SU26* (медиана рост/падение ≥1.15×, 120–1100 дн.)",
    _BOND_CORP_QUIET_RANGE_ABSORB_SIGNAL: "Тихий узкий диапазон корп. облигации с выкупом (20д ≤ 0.35%, yld ≤ 20%)",
    _BOND_OFZ_SALIENCE_RGBI_S1100_SIGNAL: "Salience Theory ОФЗ SU26* vs RGBI (ST20 ≤ -0.04, 120–1100 дн.)",
    _BOND_CORP_GSPREAD_AC1_ABSORB_SIGNAL: "Возвратный режим G-спреда корп. облигации (AC1(Δg4) ≤ -0.15, yld ≤ 20%)",
    _BOND_CORP_LAMBDA_ASYM_ABSORB_SIGNAL: "Асимметрия импакта цены корп. облигации с выкупом (λ_up/λ_dn ≥ 1.50×, yld ≤ 20%)",
    _BOND_OFZ_CGW_VOL_CONT_S1100_SIGNAL: "Высокообъёмное продолжение ОФЗ SU26* (CGW20 ≥ +0.25, 120–1100 дн.)",
    _BOND_CORP_GSPREAD_WIDEN_VOL_SIGNAL: "Поглощение расширения G-спреда корп. облигации (оборот расш./суж. ≥1.40×, yld ≤ 20%)",
    _BOND_OFZ_RET_VOL_CORR_S1100_SIGNAL: "Подтверждённое объёмом ралли ОФЗ SU26* (corr(ret, log(val)) ≥ +0.25, 120–1100 дн.)",
    _BOND_OFZ_LOW_BETA_RGBI_S1100_SIGNAL: "Защитная низкая бета ОФЗ SU26* к RGBI (β20 ≤ 0.25, 120–1100 дн.)",
    _BOND_CORP_HY_CMOM60_ABSORB_SIGNAL: "HY кредитный моментум корп. облигации с выкупом (g4 > 2%, ранг 60д ≥ 70%)",
    _BOND_CORP_CMOM60_GSPREAD_PULLBACK_SIGNAL: "Откат G-спреда корп. облигации при кредитном моментуме 60д > 0 (Δg4_5д ≥ +0.10)",
    _BOND_CORP_GAP_SHARE_SIGNAL: "Доминирование ночных гэпов над интрадей-шумом корп. облигации (20д ≥ 0.45, yld ≤ 20%)",
    _BOND_OFZ_LSC_DYRES10_S1100_SIGNAL: "Дешевизна ОФЗ SU26* к факторам кривой LSC за 10д (остаток ≥ +0.15 п.п., 120–1100 дн.)",
    _BOND_CORP_AR_COMP_ABSORB_SIGNAL: "Сжатие эффективного спреда Abdi-Ranaldo корп. облигации с выкупом (AR5/AR20 ≤ 0.55)",
    _BOND_CORP_CMF20_EXHAUST_SIGNAL: "Истощение продаж OTC корп. облигации (CMF 20д ≤ −0.20, yld ≤ 20%)",
    _BOND_CORP_RSJ15_EX_RGBI_SIGNAL: "Отрицательная асимметрия скачков корп. облигации к RGBI (RSJ 15д ≤ −0.35, yld ≤ 20%)",
    _BOND_OFZ_RSJ20_EX_RGBI_S1100_SIGNAL: "Отрицательная асимметрия скачков ОФЗ SU26* к RGBI (RSJ 20д ≤ −0.45, 120–1100 дн.)",
    _BOND_CORP_EX_UI15_ABSORB_SIGNAL: "Накопленная просадка корп. облигации к RGBI с выкупом (UI 15д ≥ 0.60%, yld ≤ 20%)",
    _BOND_OFZ_COSKEW40_RGBI_S1100_SIGNAL: "Защитная коасимметрия ОФЗ SU26* к RGBI (coskew 40д ≥ +0.20, 120–1100 дн.)",
    _BOND_CORP_DG4_DECEL_ABSORB_SIGNAL: "Торможение расширения G-спреда корп. облигации с выкупом (Δ²g4 ≤ −0.20 п.п., yld ≤ 20%)",
    _BOND_CORP_DUR_LAG10_RGBI_ABSORB_SIGNAL: "Лаг догона корп. облигации к дюрационно-взвешенному RGBI 10д (≥ +0.25%, yld ≤ 20%)",
    _BOND_CORP_EX_SFLOW20_SIGNAL: "Истощение знакового потока корп. облигации к RGBI (20д лаг, ln-оборот ≤ −0.30, yld ≤ 20%)",
    _BOND_OFZ_CURVE_SKEW_S1100_SIGNAL: "Перекос остатков кривой ОФЗ SU26* NS3 (mean−median ≤ −0.05 п.п., 120–1100 дн.)",
    _BOND_CORP_HV_DUR_LAG10_ABSORB_SIGNAL: "Лаг догона корп. облигации к RGBI 10д при высокой волат. RGBI (≥ +0.25%, выкуп)",
    _BOND_OFZ_HV_DUR_LAG10_S1100_SIGNAL: "Лаг догона ОФЗ SU26* к RGBI 10д при высокой волат. RGBI (≥ +0.25%, 120–1100 дн.)",
    _BOND_OFZ_EX_UI15_ABSORB_S1100_SIGNAL: "Накопленная просадка ОФЗ SU26* к RGBI с выкупом (лаг UI 15д ≥ 0.40%, 120–1100 дн.)",
    _BOND_CORP_EW5_ORTH_SIGNAL: "Замороженный 1/N ортогональный скор корп. облигации (без noise_rel, ≥ +0.40, yld ≤ 20%)",
    _BOND_CORP_G4_VR5_ABSORB_SIGNAL: "Возвратный режим G-спреда корп. облигации Lo-MacKinlay (VR(5) ≤ 0.65, выкуп, yld ≤ 20%)",
    _BOND_CORP_CS_TIGHT_Z5_ABSORB_SIGNAL: "Сужение implied спреда Corwin-Schultz корп. облигации (5д/5д z ≥ +0.50, выкуп, yld ≤ 20%)",
    _BOND_CORP_EG4_VR5_ABSORB_SIGNAL: "Возвратный идиосинкразический остаток Δg4 (1f PCA, VR(5) ≤ 0.65, выкуп, yld ≤ 20%)",
    _BOND_CORP_ER_BODY20_ABSORB_SIGNAL: "Истощение продаж телом свечей корп. облигации (ER_body 20д ≤ −0.15, выкуп, yld ≤ 20%)",
    _BOND_OFZ_NS4_CHEAP_ABSORB_S1100_SIGNAL: "Дешевизна ОФЗ SU26* к кривой 4p NS+Coupon с выкупом (лаг ≥ +0.10 п.п., 120–1100 дн.)",
    _BOND_CORP_TKT_DN_ASYM_ABSORB_SIGNAL: "Поглощение продаж крупными чеками корп. облигации (20д рост/падение ≤ 0.80×, yld ≤ 20%)",
    _BOND_CORP_VC_BUYFRAC_SHIFT_ABSORB_SIGNAL: "Сдвиг доли покупок по объёмным часам корп. облигации (5 бакетов ≥ +0.15, выкуп, yld ≤ 20%)",
    _BOND_CORP_OFZ_WINGS_BELLY_Z30_ABSORB_SIGNAL: "Перекос бабочки ОФЗ SU26* крылья−живот на корп. облигации (лаг Z30 ≥ +0.80, выкуп, yld ≤ 20%)",
    _BOND_CORP_VMT_BF_SHIFT_ABSORB_SIGNAL: "Дивергенция часов оборот−сделки корп. облигации (5 бакетов ≥ +0.08, выкуп, yld ≤ 20%)",
    _BOND_CORP_OFZ_WVB4_CHG10_ABSORB_SIGNAL: "Расширение бабочки ОФЗ NS4 (купон-скорр. Δ10д ≥ +0.10 п.п., выкуп, yld ≤ 20%)",
    _BOND_CORP_OFZ_CURVE_SKEW_ABSORB_SIGNAL: "Перекос остатков кривой ОФЗ NS3 на корп. облигации (лаг ≤ −0.04 п.п., выкуп, yld ≤ 20%)",
    _BOND_OFZ_DMOD_RET15_RANK_S1100_SIGNAL: "Относительный откат ОФЗ SU26* 15д (−D_mod×Δy, ранг ≤ 25%, 120–1100 дн.)",
    _BOND_CORP_CMOM60_SKEW_Z30_ABSORB_SIGNAL: "Всплеск правого перекоса 60д кредит. моментума LOIO (Z30 ≥ +0.80, выкуп, yld ≤ 20%)",
    _BOND_CORP_CMOM60_LSKEW_Z20_ABSORB_SIGNAL: "Всплеск L-перекоса 60д кредит. моментума LOIO (L3/L2 Z20 ≥ +1.00, выкуп, yld ≤ 20%)",
    _BOND_CORP_OFZ_DMOD15_LSCALE_Z20_ABSORB_SIGNAL: "Сжатие L-дисперсии ОФЗ SU26* 15д (−D_mod×Δy, L2 Z20 ≤ −1.00, выкуп, yld ≤ 20%)",
    _BOND_CORP_OFZ_DMOD15_DW_EW_Z20_ABSORB_SIGNAL: "Лидерство длинных ОФЗ SU26* 15д (DW−EW −D_mod×Δy Z20 ≥ +1.00, выкуп, yld ≤ 20%)",
    _BOND_OFZ_DMOD15_LG_FR_Z40_S1100_SIGNAL: "Лидерство длинного конца ОФЗ SU26* 15д (>1800д − <900д Z40 ≥ +1.00, 120–1100 дн.)",
    _BOND_CORP_SAME_ISSUER_G4_GAP_ABSORB_SIGNAL: "Дешевизна внутри эмитента (G4 vs ср. выпусков ≥ +0.15 п.п., выкуп, yld ≤ 20%)",
    _BOND_CORP_SAME_ISSUER_CMOM60_DISP_ABSORB_SIGNAL: "Дисперсия 60д кредит. моментума внутри эмитента (|Δ| ≥ 1.00, выкуп, yld ≤ 20%)",
    _BOND_CORP_TKT_CV20_ABSORB_SIGNAL: "Дисперсия среднего чека корп. облигации 20д (CV ≥ 1.10, выкуп, yld ≤ 20%)",
    _BOND_CORP_TKT_DN_DISP20_SIGNAL: "Дисперсия чека на днях падения корп. облигации 20д (SD ln чек ≥ 0.80, yld ≤ 20%)",
    _BOND_CORP_G4_Z_MAD60_ABSORB_SIGNAL: "Робастный Z_MAD(60) G4-спреда корп. облигации с выкупом (≥ +1.20, yld ≤ 20%)",
    _BOND_CORP_G4_AROON_HI60_ABSORB_SIGNAL: "Свежий 60д пик G4-спреда корп. облигации с выкупом (Aroon60 ≤ 0.30, yld ≤ 20%)",
    _BOND_OFZ_NS4_VWAS_DEV20_S1100_SIGNAL: "Дешевизна ОФЗ SU26* к объёмно-взвеш. 20д остатку NS4 (VWAS ≥ +0.10 п.п., 120–1100 дн.)",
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
    peer_g4_by_date: PeerG4ByDate | None = None,
    peer_cmom60_by_date: PeerCmom60ByDate | None = None,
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
            peer_g4_by_date=peer_g4_by_date,
            peer_cmom60_by_date=peer_cmom60_by_date,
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

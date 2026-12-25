"""Pure-stdlib Alpha Pattern Lab detectors and frozen ML inference models (SHADOW-only).

Clean Architecture rule: this module lives under ``domain/`` and MUST import
only Python's standard library and other domain modules. ML weights are trained
offline via ``scripts/alpha_pattern_lab_runner.py`` (strict 60% Train / 40% OOS
Test split) and frozen here as immutable tuples for zero-dependency inference.
"""

from __future__ import annotations

import calendar
import math
import statistics
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from itertools import pairwise
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

# Minimum resolved prospective live shadow events required before phase6_audit
# may allow any Alpha Pattern Lab detector to transition from SHADOW -> AUTO_PROMOTED.
ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS = 5

ALPHA_LAB_SHADOW_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "ml_vwap_regime_rsj_long",
        "ml_vwap_regime_rsj_short",
        "ml_cusum_regime_rsj_long",
        "ml_cusum_regime_rsj_short",
        "ml_zkf_sb_rsj_short",
        "vwap_pm_rsj_pullback_long",
        "vwap_pm_rsj_pullback_short",
        "gap_sbn_fade_long",
        "gap_sbn_fade_short",
        "gap_id_ov10_fade_short",
        "eve_cont_morn_fade_long",
        "eve_cont_morn_fade_short",
        "mx_eve_cont_morn_fade_long",
        "mx_eve_cont_morn_fade_short",
        "mx_ri_fri_1730_mom_long",
        "mx_ri_fri_1730_mom_short",
        "mx_ri_monthend_1700_mom_long",
        "mx_ri_monthend_1700_mom_short",
        "ng_thu_1730_mom_long",
        "ng_thu_1730_mom_short",
        "mx_thu_1630_mom_long",
        "mx_thu_1630_mom_short",
        "cbr_presser_1600_mom_long",
        "cbr_presser_1600_mom_short",
        "cpi_0830et_pre60_fade_long",
        "cpi_0830et_pre60_fade_short",
        "uk_cpi_0700uk_pre30_fade_long",
        "uk_cpi_0700uk_pre30_fade_short",
        "empire_0830et_pre30_fade_long",
        "empire_0830et_pre30_fade_short",
        "nfp_gdsv_1700_mom_long",
        "nfp_gdsv_1700_mom_short",
        "boc_1010et_pre40_fade_long",
        "boc_1010et_pre40_fade_short",
        "eom_2831_0830et_pre60_mom_short",
        "eom_2831_nomet4_0830et_pre30_mom_long",
        "ppi_gdsv_0840et_pre20_fade_long",
        "ppi_gdsv_0840et_pre20_fade_short",
        "us_retail_0850et_pre20_fade_long",
        "us_retail_0850et_pre20_fade_short",
        "eom_2831_mxri_1000et_pre30_mom_short",
        "qexp_wk_1400_mom_long",
        "qexp_wk_1400_mom_short",
        "mexp_tf_mxri_0930et_mom_long",
        "mexp_tf_mxri_0930et_mom_short",
        "mon_gdsv_1030_dip_long",
        "wed_gdsv_1700_rally_fade_short",
        "ecb_accounts_1340cet_pre40_fade_long",
        "ecb_accounts_1340cet_pre40_fade_short",
        "opex_fri_1030_nomet4_fade_long",
        "opex_fri_1030_nomet4_fade_short",
        "bpv_j25_1100_nofx4_fade_long",
        "bpv_j25_1100_nofx4_fade_short",
        "rsj_pos20_gdsv_1600_fade_long",
        "rsj_pos20_gdsv_1600_fade_short",
        "rsj_pos20_sicr_1100_fade_short",
        "rk1_lo35_gdsv_1600_fade_short",
        "rsj5_neg12_nofx4_1100_fade_short",
        "rqa5_pos35_mxri_1600_cont_long",
        "rkshk_hi150_nofx4_1130_fade_short",
        "drsj_pos25_mxri_1600_cont_long",
        "wide7_mxri_1405_cont_long",
        "wide7_mxri_1405_cont_short",
        "wide150_nofx4_1405_cont_short",
        "prev_r_gt150_mxri_1130_fade_long",
        "prev_r_gt150_mxri_1130_fade_short",
        "nr4_mxri_1630_cont_long",
        "nr4_mxri_1630_cont_short",
        "ml_gap_fade_core3_short",
        "bpv_j_lo05_gdsv_1600_fade_short",
        "rk35_rsjneg_mxri_1630_cont_long",
        "w135_rk50_sicr_1630_cont_long",
        "w135_rk50_sicr_1630_cont_short",
        "mon_eq_1500_cont_long",
        "rsj2_neg_mxri_1500_cont_long",
        "rsj2_neg_mxri_1500_cont_short",
        "morn_rv45_mxri_1600_cont_long",
        "morn_rv45_mxri_1600_cont_short",
        "idio_pid150_eq_1500_cont_long",
        "er1d_hi28_nofx4_1630_cont_short",
        "beta_pidiom100_eq_1500_cont_long",
        "er_am12_lo15_gdsv_1600_fade_short",
        "idio_rngcl135_eq_1600_fade_short",
        "mxri_am13_clv80_1600_cont_long",
        "idio_rngcl135_eq_1500_cont_long",
        "idio_rv130_eq_1700_fade_short",
        "rv3_130_nofx4_1430_fade_long",
        "rv3_130_nofx4_1430_fade_short",
        "rv5_120_sicr_1030_fade_short",
        "idio_rvrk80_eq_1600_fade_long",
        "rv3_110_mxri_1230_fade_short",
        "brbm_wed_1620_fade_long",
        "rv3_110_rvacc130_mxri_1130_fade_long",
        "rv3_110_rvacc130_mxri_1130_fade_short",
        "rsjam_n45_all6_1500_fade_short",
        "brbm_rvrk75_1700_fade_long",
        "er_am16_lo15_sicr_1600_cont_short",
        "idio_rvrk80_disp125_eq_1500_cont_long",
        "brbm_exwed_1520_prsj20_cont_short",
        "brbm_exwed_1030et_rsjn40_fade_long",
        "gap_dn50_morn_dn160_eq_1200_fade_long",
        "er_am13_hi75_idio_eq_1300_fade_long",
        "er_am13_hi75_idio_eq_1300_fade_short",
        "rv3_115_eq_1100_fade_long",
        "disp85_eq_1100_fade_short",
        "rv3_115_rsjn20_nofx4_1700_fade_long",
        "rv3_115_rsjn20_nofx4_1700_fade_short",
        "rv5_115_mxri_1700_fade_long",
        "rv5_120_all6_1000_fade_short",
        "disp85_idio120_eq_1400_fade_long",
        "disp85_idio120_eq_1400_fade_short",
        "rvrk70_brbm_1110_fade_short",
        "disp80_gdsv_1400_fade_long",
        "disp80_gdsv_1400_fade_short",
        "er_am11_hi50_sicr_1100_fade_long",
        "er_am11_hi50_sicr_1100_fade_short",
        "rv5_115_sicr_1330_fade_long",
        "pclv80_idio140_eq_1800_fade_short",
        "rvrk70_idio120_eq_1700_fade_short",
        "rsk60_brbm_1600_fade_long",
        "rsk60_brbm_1600_fade_short",
        "rngc45_mxri_1330_fade_long",
        "rngc45_mxri_1330_fade_short",
        "per18_idio120_eq_1600_fade_short",
        "brbm_1800_prng75_mom_long",
        "pclv20_idio150_eq_1700_fade_long",
        "amih130_idio150_eq_1800_fade_long",
        "r3d100_gdsv_1500_mom_long",
        "r3d100_gdsv_1500_mom_short",
        "fxxd100_gdsv_1330_fade_long",
        "fxxd100_gdsv_1330_fade_short",
        "crxd100_brbm_1620_fade_long",
        "crxd100_brbm_1620_fade_short",
        "mxri_1030_pclv20_fade_long",
        "mxri_1030_pclv20_fade_short",
        "mxri_1130_rvrk70_prng120_fade_long",
        "mxri_1130_rvrk70_prng120_fade_short",
        "cr_lag100_mxri_1630_mom_long",
        "br_xd150_sicr_1630_mom_long",
        "br_xd150_sicr_1630_mom_short",
        "pclv75_gapdn40_eq_1200_fade_long",
        "ri_lag150_brbm_1630_fade_long",
        "ri_lag150_brbm_1030_mom_short",
        "prng125_pclv75_eq_1300_fade_long",
        "cr_lag100_brbm_1100_mom_short",
        "r1d100_gapdn40_eq_1500_fade_long",
        "cs_rsj_iqr_lo80_eq_1200_fade_long",
        "cs_rsk_iqr_lo80_eq_1500_fade_long",
        "eq_rsj_iqr_lo80_mxri_1600_cont_long",
        "f_rsj_med_n10_mxri_1130_fade_short",
        "all8_br75_brbm_1530_cont_long",
        "air_lobeta_sysup_eq_1100_fade_short",
        "air_hibeta_sysup_pr1ddn_eq_1500_cont_long",
        "fair6_ew_mxri_1100_resdn80_fade_long",
        "fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short",
        "eq_air_hibeta_sysup_frsjlo10_1600_cont_long",
        "fair6_rvrk70_mxri_1300_resup45_fade_short",
        "fair6_sysup_mxri_1500_resup80_cont_long",
        "eq_air_lobeta_rvrk70_1100_fade_long",
        "fair6_rvr125_nofx4_1500_resup80_cont_long",
        "eq_air_hibeta_sysup_mktrv40_1600_cont_long",
        "eq_air_allb_sysup_mktrv65_1300_fade_short",
        "fair6_mktrvr115_mxri_1100_resdn45to80_fade_long",
        "eq_mktrv40_nofx4_1600_resup45to80_fade_short",
        "eq_prewew50_gdsv_1600_resup45_fade_short",
        "forts_prewew50_sicr_1530_resdn45_cont_short",
        "eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long",
        "fpew50_all6_1030_resup45_fade_short",
        "fpew50_mxri_1400_resdn45_cont_short",
        "fpew50_sysdn_eq_1800_resup100_fade_short",
        "fprsj_lo10_nofx4_1730_resdn80_cont_short",
        "okx_moex_basis_z_mr_long",
        "okx_moex_basis_z_mr_short",
        "okx_moex_fast_basis_rsj_long",
        "okx_moex_fast_basis_rsj_short",
        "okx_moex_basis_jump_mr_long",
        "okx_moex_basis_jump_mr_short",
        "okx_moex_multicoin_basis_mr_long",
        "okx_moex_multicoin_basis_mr_short",
    }
)

# Iteration 4 Track 8 pairs: MOEX perpetual crypto futures vs OKX USDT-SWAP.
ALPHA_LAB_OKX_CRYPTO_PAIRS: tuple[tuple[str, str], ...] = (
    ("BTCUSDF", "BTC-USDT-SWAP"),
    ("ETHUSDF", "ETH-USDT-SWAP"),
    ("SOLUSDF", "SOL-USDT-SWAP"),
)

# Minimum number of 10m bars required so all causal features match training lookbacks.
ALPHA_LAB_MIN_BARS_10M = 43

# Minimum number of 5m trade bars required for Iteration 3 Kalman-residual + flow features.
ALPHA_LAB_MIN_BARS_5M_FLOW = 125

# Core 25 TQBR blue-chips forming the leave-one-out equal-weight market factor.
ALPHA_LAB_CORE_25_TQBR: frozenset[str] = frozenset(
    {
        "AFLT_TQBR", "ALRS_TQBR", "CHMF_TQBR", "FEES_TQBR", "GAZP_TQBR",
        "GMKN_TQBR", "LKOH_TQBR", "MAGN_TQBR", "MGNT_TQBR", "MOEX_TQBR",
        "MTSS_TQBR", "NLMK_TQBR", "NVTK_TQBR", "PLZL_TQBR", "ROSN_TQBR",
        "RUAL_TQBR", "SBERP_TQBR", "SBER_TQBR", "SNGSP_TQBR", "SNGS_TQBR",
        "TATNP_TQBR", "TATN_TQBR", "T_TQBR", "VTBR_TQBR", "YDEX_TQBR",
    }
)

_MOEX_33_TQBR_ROOTS: frozenset[str] = frozenset(
    {
        "ALRS", "CHMF", "GAZP", "GMKN", "LKOH", "MAGN", "MOEX", "NLMK", "NVTK",
        "OZON", "PLZL", "ROSN", "SBER", "SNGS", "TATN", "T", "VTBR", "YDEX",
    }
)

_MOEX_33_FUT_ROOTS: frozenset[str] = frozenset(
    {"BM", "CR", "EU", "GD", "GL", "GZ", "MX", "NG", "PD", "PT", "RI", "SR", "SV", "SI"}
)


def is_alpha_lab_moex33_instrument(instrument_id: str) -> bool:
    """Return True when ``instrument_id`` belongs to the liquid MOEX-33 research pool."""
    u = (instrument_id or "").upper()
    if u in ALPHA_LAB_CORE_25_TQBR:
        return True
    head = u.split("_", maxsplit=1)[0]
    if u.endswith("_TQBR"):
        return head in _MOEX_33_TQBR_ROOTS
    if u.endswith("_SPBFUT") and len(head) >= 4 and head[-1].isdigit():
        return head[:-2] in _MOEX_33_FUT_ROOTS
    return False


@dataclass(frozen=True, slots=True)
class TradeBar5m:
    """Closed 5-minute trade bar aggregated from ``features_trade_bar_5m`` (UTC close)."""

    ts: datetime
    close: float
    sum_qty: float
    sum_pv: float
    n_trades: int
    spread_bps: float | None = None


@dataclass(frozen=True, slots=True)
class AlphaLabCandle:
    """Single closed OHLCV bar (UTC timestamp at bar close)."""

    ts: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    spread_bps: float | None = None
    oi: float | None = None


@dataclass(frozen=True, slots=True)
class AlphaLabDetection:
    """Normalized Shadow Lab trigger emitted by an Alpha Pattern Lab detector."""

    signal_type: str
    ticker: str
    direction: str  # "long" | "short"
    entry_price: float
    target_price: float | None
    stop_price: float | None
    confidence_score: float
    reason_ru: str


@dataclass(frozen=True, slots=True)
class FrozenLogisticModel:
    """Numerically stable pure-stdlib L2-regularized logistic regression inference."""

    feature_names: tuple[str, ...]
    means: tuple[float, ...]
    stds: tuple[float, ...]
    weights: tuple[float, ...]
    intercept: float
    prob_threshold: float

    def predict_proba(self, features: Sequence[float]) -> float:
        """Compute sigmoid(w · clip((x - mean)/std, -5, 5) + b) safely on extreme inputs."""
        if len(features) != len(self.weights):
            raise ValueError("Feature vector length does not match frozen model weights")
        z = self.intercept
        for x_val, mu, sigma, w_val in zip(
            features, self.means, self.stds, self.weights, strict=True
        ):
            if not math.isfinite(x_val):
                return 0.0
            safe_sigma = sigma if sigma > 1e-8 else 1.0
            scaled = (x_val - mu) / safe_sigma
            if scaled > 5.0:
                scaled = 5.0
            elif scaled < -5.0:
                scaled = -5.0
            z += scaled * w_val
        if z > 30.0:
            z = 30.0
        elif z < -30.0:
            z = -30.0
        return 1.0 / (1.0 + math.exp(-z))


# Iteration 1 frozen model #1 (ml_vwap_momentum_long) was RETIRED in Iteration 7:
# ALL-BAR post-trigger CD audit failed on all 3 datasets including original iss112d_m33
# (OOS +9.4 bps REJ) and 10.5m CORE-25 (-6.9 bps ALL, WF 1/5, 3/11 positive months).
# Model weights retained only for offline archival parity tests if needed.
ML_VWAP_MOMENTUM_LONG_MODEL = FrozenLogisticModel(
    feature_names=(
        "vwap_dist_bps",
        "ret_30m_bps",
        "ret_120m_bps",
        "ret_240m_bps",
        "ibs_centered",
        "log_vol_ratio",
        "ker_12",
        "skew_18",
        "rel_range_atr",
    ),
    means=(
        80.475105,
        59.511285,
        102.225984,
        123.668442,
        0.252277,
        0.973664,
        0.435033,
        0.327184,
        1.632808,
    ),
    stds=(
        23.338719,
        48.500622,
        68.619756,
        100.218108,
        0.261675,
        0.629904,
        0.202506,
        0.879791,
        1.232691,
    ),
    weights=(
        0.259378,
        -0.223475,
        0.081146,
        -0.197873,
        -0.028677,
        0.184378,
        -0.000126,
        0.036673,
        -0.047730,
    ),
    intercept=-0.278461,
    prob_threshold=0.52,
)

# Iteration 1 frozen model #2 (ml_meta_vwap_fade_short) was RETIRED in Iteration 4:
# 10.5-month re-audit showed negative net edge on both long datasets
# (ftb131d_moex33: -15.58 bps, n=218, 0/5 pos months; sc204d_presep: -32.75 bps, n=575, 1/8).

# Iteration 3 frozen symmetric model #3 (Track ③+④+⑤: Kalman market-factor residual ×
# trade-count/trade-size z-score × downside semivariance × VWAP breakout, l2=40.0, p>=0.46;
# Trained on MOEX-33 FTB5M 60% split (2026-08-18..2026-11-04): n=63, net=+3.78 bps, WR=52.4%;
# Validated OOS 60/40 (2h embargo): n=53, 120m net=+19.92 bps, WR=54.7%, PF=2.13, D=0.31;
# Real spread (sp_avg): n=41, +18.83 bps net, WR=56.1%, PF=2.01;
# 3-fold expanding purged WF: n=56, +26.47 bps net, WR=55.4%, PF=2.14, D=0.28, 3/3 folds +;
# TQBR +19.9 bps (n=43), SPBFUT +19.8 bps (n=10), leave-one-ticker-out min=+15.70 bps).
# Iteration 3 frozen model (ml_vwap_res_flow_{long,short}) was RETIRED in Iteration 8:
# Live-parity all-bar post-cd and stateless crossing audits failed across every trigger
# (post-cd 3600s: n=313, ALL=+0.3, TR=-4.1, WF3=1/3; VD_CROSS k=1/12: ALL=-1.3/-1.8;
# CUSUM 0.8: ALL=-0.4; refit CUSUM 0.8: WF3=-96.9, 0/3).
ML_VWAP_RES_FLOW_MODEL = FrozenLogisticModel(
    feature_names=(
        "s_vd",
        "nt_z",
        "ats_z",
        "rv_neg_z",
        "s_zkf",
        "s_r30",
        "s_r120",
        "log_vr",
    ),
    means=(
        84.960346,
        0.855823,
        0.604868,
        0.377787,
        1.106172,
        55.335747,
        101.347215,
        0.979043,
    ),
    stds=(
        29.056636,
        1.081986,
        1.083241,
        1.393823,
        1.658654,
        48.064317,
        74.930444,
        0.684367,
    ),
    weights=(
        -0.010528,
        -0.046799,
        -0.039416,
        0.029438,
        -0.166937,
        0.045215,
        0.019662,
        0.120551,
    ),
    intercept=-0.443104,
    prob_threshold=0.46,
)

# Iteration 5 frozen symmetric nonlinear interaction L2 model #4 (Track ①+③+④+⑤:
# compact_regime_no_tod_9f, l2=80.0, p>=0.48, MOEX-33 front-only 5m trade bars;
# Trained strictly on 2026-08-18..2026-11-03T11:10Z: n=54, net=+28.5 bps;
# Validated OOS 60/40 (2h embargo): n=31, 120m net=+25.1 bps, WR=54.8%, PF=2.28, D=0.32;
# Real spread (sp_avg): n=21, +34.3 bps net, WR=52.4%, PF=2.52;
# +5m/+10m delay: +27.9/+32.1 bps; 2x cost: +11.4 bps (PF=1.43);
# 3-fold expanding purged WF: n=36, +30.5 bps net, 3/3 folds +; 5/5 positive months;
# LOTO (17 tickers) min=+9.01 bps; overlap with ml_vwap_res_flow ~23-31%).
# Caveat: 7f OHLCV subset did not generalize blind to Feb-Aug SC204d (-12.9 bps at p>=0.48);
# remains strictly SHADOW-gated until >=5 prospective live observations resolve.
ML_VWAP_REGIME_RSJ_MODEL = FrozenLogisticModel(
    feature_names=(
        "nt_z",
        "ats_z",
        "s_zkf",
        "log_vr",
        "ker_12",
        "rv_comp",
        "s_rsj_12",
        "s_zkf_x_ker_12",
        "log_vr_x_neg_rv_comp",
    ),
    means=(
        1.025368,
        0.798569,
        1.363246,
        1.140255,
        0.436323,
        0.026583,
        0.562432,
        0.74547,
        -0.175874,
    ),
    stds=(
        1.109537,
        1.106448,
        1.777712,
        0.759164,
        0.216788,
        0.414581,
        0.352205,
        1.051321,
        0.578312,
    ),
    weights=(
        -0.068201,
        0.026803,
        -0.027199,
        0.111435,
        0.125464,
        0.0107,
        -0.208193,
        -0.082823,
        -0.106036,
    ),
    intercept=-0.490569,
    prob_threshold=0.48,
)

# Iteration 7 frozen symmetric model #5 (Track ④+⑤: Lopez de Prado day-anchored Symmetric
# CUSUM vol_mult=0.8 + regime/RSJ/Kalman/flow L2 logistic model, reg10_no_tod, l2=150, p>=0.48;
# MOEX-33 front-only 5m trade bars, 100% stateless live==backtest parity, 0/124,403 slice mismatches).
# Trained strictly on 60% purged split: n=30, net=+22.1 bps (WR=53.3%);
# Validated OOS 60/40 (2h embargo): n=21, 120m net=+54.9 bps (WR=85.7%, PF=8.10, D=0.31);
# ALL: n=53 (23d, 27 tk), +38.7 bps (med=+35.8, clip200=+38.7, cluster_t=+2.21);
# 3-fold expanding purged WF: +34.9 bps (3/3 folds +); +5m/+10m: +35.1/+33.1 bps;
# 2x cost: +25.8 bps (OOS +42.2); real sp_avg: +52.6 bps (n=8); LOTO min=+33.5 bps;
# L: n=23 (+40.9) / S: n=30 (+37.0) | TQBR: n=38 (+38.8) / SPBFUT: n=15 (+38.3);
# Overlap: 4% vs vwap_pm_rsj_pullback, 6% vs ml_vwap_regime_rsj.
# Caveat: 8f OHLCV subset (without nt_z/ats_z) did not pass blind WF5 on Feb-Aug SC204d
# (-6.2..-16.9 bps), so model remains strictly SHADOW-gated until >=5 live observations resolve.
ML_CUSUM_REGIME_RSJ_MODEL = FrozenLogisticModel(
    feature_names=(
        "nt_z",
        "ats_z",
        "s_zkf",
        "log_vr",
        "ker_12",
        "rv_comp",
        "s_rsj_12",
        "s_zkf_x_ker12",
        "log_vr_x_neg_rv_comp",
        "s_rsj_24",
    ),
    means=(
        1.35378,
        1.05002,
        1.784545,
        1.381615,
        0.490677,
        0.160463,
        0.649084,
        0.956124,
        -0.3266,
        0.44363,
    ),
    stds=(
        0.998201,
        1.020515,
        1.727143,
        0.780179,
        0.194956,
        0.337214,
        0.271968,
        1.079919,
        0.608387,
        0.30417,
    ),
    weights=(
        0.002564,
        0.056516,
        -0.074821,
        0.014393,
        0.032815,
        0.091037,
        0.045044,
        -0.031045,
        -0.015743,
        -0.113027,
    ),
    intercept=-0.470651,
    prob_threshold=0.475,
)

# Iteration 8 frozen symmetric model #6 (Track ③+④+⑤: non-VWAP, non-CUSUM stateless
# Kalman residual mean-reversion ZKF_CROSS(2.0, k=6) + Bollerslev-Patton-Quaedvlieg (2022)
# realized semibetas (beta_N, beta_P, beta_M+, beta_M-, W=48) + RSJ-24 + flow; l2=250, p>=0.52.
# MOEX-33 front-only 5m trade bars (zero overlap with active families: 0.0% pm_rsj_v3,
# 0.6% ml_vwap_regime_rsj_k12, 0.0% ml_cusum_regime_rsj).
# Trained strictly on 60% purged split (2026-08-18..2026-11-02T12:35Z): n=94, +16.3 bps (WR=70.2%);
# Validated OOS 60/40 (2h embargo): n=62, 120m net=+19.6 bps (WR=58.1%, PF=2.01, D=0.29);
# ALL: n=157 (53d, 43 tk), +17.0 bps (med=+14.6, clip200=+16.2, cluster_t=+2.17);
# WF3: frozen 3/3 (+3.4, +22.4, +16.4), refit 3/3 (+6.2: +0.8, +6.7, +9.1); 5/5 pos months;
# +5m/+10m: +14.2/+15.8 bps (OOS +23.1/+28.6); 2x cost: +4.1 bps (OOS +7.1);
# real sp_avg: +25.7 bps (n=41, WR=65.9%); LOTO min=+13.9 bps (31/43 tickers +);
# L: 109 (+6.2) / S: 48 (+41.5), 9/9 month x side cells +;
# CORE-25: 109 (+10.8) / OTH_TQBR: 1 (+110.3) / SPBFUT: 45 (+27.4).
# Caveats: (1) 8f OHLCV subset did not generalize blind backward to Feb-Aug SC204d
# (-23.4..-33.5 bps; t=0.52 n=17 -25.1 bps); (2) Kalman init drift 35d vs 131d is 0.20%
# (79/39,146 bars, p95=0.094). Remains strictly SHADOW-gated until >=5 live obs resolve.
ML_ZKF_SEMIBETA_MODEL = FrozenLogisticModel(
    feature_names=(
        "nt_z",
        "ats_z",
        "s_zkf",
        "log_vr",
        "rv_comp",
        "s_rsj_24",
        "s_sb_asym_48",
        "s_sb_disc_48",
        "sb_n_z_48",
        "sb_mm_z_48",
    ),
    means=(
        1.123912,
        0.872307,
        -2.725614,
        1.258313,
        0.056728,
        -0.206545,
        0.062214,
        -0.008969,
        0.12828,
        -0.066473,
    ),
    stds=(
        1.079291,
        1.058986,
        0.901697,
        0.765788,
        0.35795,
        0.415574,
        0.418447,
        0.096769,
        1.431636,
        1.566057,
    ),
    weights=(
        -0.009642,
        -0.02094,
        -0.058685,
        -0.011608,
        0.017275,
        0.004032,
        0.059677,
        0.096026,
        0.085182,
        0.001021,
    ),
    intercept=-0.273151,
    prob_threshold=0.52,
)


def _mean(values: Sequence[float]) -> float:
    return (sum(values) / len(values)) if values else 0.0


def _skewness(values: Sequence[float]) -> float:
    n = len(values)
    if n < 6:
        return 0.0
    mu = _mean(values)
    var = sum((v - mu) ** 2 for v in values) / n
    std = math.sqrt(var)
    if std < 1e-9:
        return 0.0
    return sum(((v - mu) / std) ** 3 for v in values) / n


def resample_candles_to_10m(bars: Sequence[AlphaLabCandle]) -> list[AlphaLabCandle]:
    """Aggregate chronologically sorted 5m (or sub-10m) candles into closed 10m bars."""
    if not bars:
        return []
    buckets: dict[datetime, list[AlphaLabCandle]] = {}
    for b in bars:
        if not (
            math.isfinite(b.open)
            and math.isfinite(b.high)
            and math.isfinite(b.low)
            and math.isfinite(b.close)
            and min(b.open, b.high, b.low, b.close) > 0
        ):
            continue
        ts_utc = b.ts
        minute_floor = (ts_utc.minute // 10) * 10
        key = ts_utc.replace(minute=minute_floor, second=0, microsecond=0)
        buckets.setdefault(key, []).append(b)
    out: list[AlphaLabCandle] = []
    for key in sorted(buckets):
        grp = sorted(buckets[key], key=lambda item: item.ts)
        sp_vals = [
            item.spread_bps
            for item in grp
            if item.spread_bps is not None and math.isfinite(item.spread_bps) and item.spread_bps >= 0
        ]
        out.append(
            AlphaLabCandle(
                ts=key + timedelta(minutes=10),
                open=grp[0].open,
                high=max(item.high for item in grp),
                low=min(item.low for item in grp),
                close=grp[-1].close,
                volume=sum(max(item.volume, 0.0) for item in grp),
                spread_bps=_mean(sp_vals) if sp_vals else None,
                oi=grp[-1].oi,
            )
        )
    return out


def _compute_session_vwap(bars_10m: Sequence[AlphaLabCandle], target_msk_day: str) -> float:
    """Compute MOEX main-session VWAP for ``target_msk_day`` using causal closed bars."""
    pv = 0.0
    vv = 0.0
    for b in bars_10m:
        msk = b.ts + timedelta(hours=3)
        if msk.strftime("%Y-%m-%d") != target_msk_day:
            continue
        hm = msk.hour * 60 + msk.minute
        if 10 * 60 <= hm <= 18 * 60 + 45:
            w = max(b.volume, 1.0)
            pv += b.close * w
            vv += w
    return (pv / vv) if vv > 0 else bars_10m[-1].close


def evaluate_alpha_lab_instrument_bars(
    instrument_id: str,
    bars_10m: Sequence[AlphaLabCandle],
    *,
    max_entry_spread_bps: float = 15.0,
) -> list[AlphaLabDetection]:
    """Retired Iteration 1 10m evaluator (kept for backwards compatibility; returns empty list)."""
    _ = (instrument_id, bars_10m, max_entry_spread_bps)
    return []


def _kalman_pair_residuals_py(
    y: Sequence[float],
    x: Sequence[float],
    *,
    q: float = 1e-5,
    r: float = 5e-4,
) -> list[float]:
    """Strictly causal pure-stdlib 2D Kalman filter for log(Y) = beta*log(X) + alpha + eps."""
    n = len(y)
    if n == 0 or n != len(x):
        return []
    b_hat = 1.0
    a_hat = y[0] - x[0]
    p00, p01, p11 = 1.0, 0.0, 1.0
    res: list[float] = []
    for t in range(n):
        xt = x[t]
        p00 += q
        p11 += q
        err = y[t] - (b_hat * xt + a_hat)
        res.append(err)
        # S = H P H^T + r, where H = [xt, 1]
        ph0 = p00 * xt + p01
        ph1 = p01 * xt + p11
        s_val = xt * ph0 + ph1 + r
        if s_val <= 1e-18:
            continue
        k0 = ph0 / s_val
        k1 = ph1 / s_val
        b_hat += k0 * err
        a_hat += k1 * err
        # P <- (I - K H) P (kept symmetric)
        np00 = p00 - k0 * ph0
        np01 = p01 - k0 * ph1
        np11 = p11 - k1 * ph1
        p00, p01, p11 = np00, np01, np11
    return res


def _rolling_z_at(values: Sequence[float], idx: int, window: int) -> float:
    """Strictly causal z-score of ``values[idx]`` relative to ``values[idx - window : idx]``."""
    if idx < window or idx >= len(values) or window <= 1:
        return 0.0
    seg = values[idx - window : idx]
    mu = sum(seg) / window
    var = sum((v - mu) ** 2 for v in seg) / window
    sd = math.sqrt(var)
    if sd <= 1e-9:
        return 0.0
    z = (values[idx] - mu) / sd
    if z > 6.0:
        return 6.0
    if z < -6.0:
        return -6.0
    return z


def _rolling_z_last(values: Sequence[float], window: int) -> float:
    """Strictly causal z-score of ``values[-1]`` relative to the prior ``window`` elements."""
    return _rolling_z_at(values, len(values) - 1, window)


def _compute_bpq_semibetas_series(
    rets: Sequence[float],
    f_mkt: Sequence[float],
    window: int = 48,
) -> tuple[list[float], list[float], list[float], list[float]]:
    """Compute causal BPQ (2022) realized semibeta series (beta_N, beta_M-, asym, disc)."""
    n = len(rets)
    sb_n = [0.5] * n
    sb_mm = [0.0] * n
    sb_asym = [0.0] * n
    sb_disc = [0.0] * n
    if n < window or n != len(f_mkt) or window <= 0:
        return sb_n, sb_mm, sb_asym, sb_disc
    cn_s = cp_s = cmp_s = cmm_s = f2_s = 0.0
    cn_arr = [0.0] * n
    cp_arr = [0.0] * n
    cmp_arr = [0.0] * n
    cmm_arr = [0.0] * n
    f2_arr = [0.0] * n
    for k in range(n):
        rk = rets[k]
        fk = f_mkt[k]
        rf = rk * fk
        f2k = fk * fk
        if rk < 0.0 and fk < 0.0:
            cn_arr[k] = rf
        elif rk > 0.0 and fk > 0.0:
            cp_arr[k] = rf
        elif rk > 0.0 and fk < 0.0:
            cmp_arr[k] = -rf
        elif rk < 0.0 and fk > 0.0:
            cmm_arr[k] = -rf
        f2_arr[k] = f2k
        cn_s += cn_arr[k]
        cp_s += cp_arr[k]
        cmp_s += cmp_arr[k]
        cmm_s += cmm_arr[k]
        f2_s += f2k
        if k >= window:
            j = k - window
            cn_s -= cn_arr[j]
            cp_s -= cp_arr[j]
            cmp_s -= cmp_arr[j]
            cmm_s -= cmm_arr[j]
            f2_s -= f2_arr[j]
        if k >= window - 1 and f2_s > 1e-9:
            bn = min(max(cn_s / f2_s, 0.0), 5.0)
            bp = min(max(cp_s / f2_s, 0.0), 5.0)
            bmp = min(max(cmp_s / f2_s, 0.0), 5.0)
            bmm = min(max(cmm_s / f2_s, 0.0), 5.0)
            sb_n[k] = bn
            sb_mm[k] = bmm
            sb_asym[k] = bn - bp
            sb_disc[k] = bmp - bmm
    return sb_n, sb_mm, sb_asym, sb_disc


def evaluate_vwap_res_flow_universe(
    bars_by_inst: dict[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 3 symmetric ``ml_vwap_res_flow_{long,short}`` across the MOEX-33 pool.

    Uses pure stdlib leave-one-out 24-stock equal-weight market factor + 2D Kalman
    beta residuals + causal trade-count/size/semivariance z-scores on the latest
    closed 5m bar per instrument.
    """
    # Build synchronized LOO market return grid from available CORE_25_TQBR stocks.
    core_present = sorted(inst for inst in ALPHA_LAB_CORE_25_TQBR if inst in bars_by_inst and len(bars_by_inst[inst]) >= 20)
    if len(core_present) < 12:
        return []

    ts_counts: dict[datetime, int] = {}
    for inst in core_present:
        for b in bars_by_inst[inst]:
            if math.isfinite(b.close) and b.close > 0:
                ts_counts[b.ts] = ts_counts.get(b.ts, 0) + 1
    min_peers = max(8, min(18, int(len(core_present) * 0.7)))
    grid = sorted(t for t, c in ts_counts.items() if c >= min_peers)
    if len(grid) < 60:
        return []
    gmap = {t: idx for idx, t in enumerate(grid)}
    n_grid = len(grid)

    tot_r = [0.0] * n_grid
    tot_cnt = [0] * n_grid
    core_ret_by_inst: dict[str, dict[int, float]] = {}

    for inst in core_present:
        prev_lp: float | None = None
        inst_rmap: dict[int, float] = {}
        for b in bars_by_inst[inst]:
            if not (math.isfinite(b.close) and b.close > 0):
                continue
            gi = gmap.get(b.ts)
            if gi is None:
                continue
            lp = math.log(b.close)
            if prev_lp is not None:
                r = lp - prev_lp
                if abs(r) < 0.08 and r != 0.0:
                    inst_rmap[gi] = r
                    tot_r[gi] += r
                    tot_cnt[gi] += 1
            prev_lp = lp
        core_ret_by_inst[inst] = inst_rmap

    detections: list[AlphaLabDetection] = []
    for inst in sorted(bars_by_inst):
        if not is_alpha_lab_moex33_instrument(inst):
            continue
        raw = bars_by_inst[inst]
        if len(raw) < ALPHA_LAB_MIN_BARS_5M_FLOW:
            continue
        bars = [
            b for b in raw
            if math.isfinite(b.close) and b.close > 0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0
        ]
        n = len(bars)
        if n < ALPHA_LAB_MIN_BARS_5M_FLOW:
            continue
        cur = bars[-1]
        if cur.spread_bps is not None and cur.spread_bps > max_entry_spread_bps:
            continue
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        hm_msk = msk.hour * 60 + msk.minute
        if not (10 * 60 + 20 <= hm_msk <= 16 * 60 + 30):
            continue

        day_msk = msk.strftime("%Y-%m-%d")
        cpv = 0.0
        cq = 0.0
        for b in bars:
            b_msk = b.ts + timedelta(hours=3)
            if b_msk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_hm = b_msk.hour * 60 + b_msk.minute
            if 10 * 60 <= b_hm <= 18 * 60 + 45:
                cpv += max(b.sum_pv, 0.0)
                cq += max(b.sum_qty, 0.0)
        vwap = (cpv / cq) if cq > 0 else cur.close
        if vwap <= 0:
            continue
        vd = ((cur.close - vwap) / vwap) * 10_000.0
        if abs(vd) < 60.0:
            continue

        log_c = [math.log(b.close) for b in bars]
        rets = [0.0] * n
        for k in range(1, n):
            r = log_c[k] - log_c[k - 1]
            if r > 0.08:
                r = 0.08
            elif r < -0.08:
                r = -0.08
            rets[k] = r

        # Leave-one-out market factor cumulative log path aligned to instrument bars
        core_rmap = core_ret_by_inst.get(inst)
        mkt_lp: list[float] = []
        cum_m = 0.0
        for b in bars:
            gi = gmap.get(b.ts)
            if gi is not None and tot_cnt[gi] > 0:
                if core_rmap is not None:
                    own_r = core_rmap.get(gi, 0.0)
                    cnt = tot_cnt[gi] - (1 if gi in core_rmap else 0)
                    if cnt > 0:
                        cum_m += (tot_r[gi] - own_r) / cnt
                else:
                    cum_m += tot_r[gi] / tot_cnt[gi]
            mkt_lp.append(cum_m)

        res_kf = _kalman_pair_residuals_py(log_c, mkt_lp, q=1e-5, r=5e-4)
        z_kf = _rolling_z_last(res_kf, 48)

        # Rolling downside semivariance (12 bars = 1h), z-scored over prior 72 bars
        r_neg2 = [r * r if r < 0.0 else 0.0 for r in rets]
        cs_neg = 0.0
        rv_neg_12 = [0.0] * n
        for k in range(n):
            cs_neg += r_neg2[k]
            if k >= 12:
                cs_neg -= r_neg2[k - 12]
                rv_neg_12[k] = math.sqrt(cs_neg) if cs_neg > 0.0 else 0.0
        rv_neg_z = _rolling_z_last(rv_neg_12, 72)

        log_ats = [
            math.log1p(max(b.sum_qty / max(b.n_trades, 1), 0.0)) if b.n_trades > 0 else 0.0
            for b in bars
        ]
        log_nt = [math.log1p(max(b.n_trades, 0)) for b in bars]
        ats_z = _rolling_z_last(log_ats, 72)
        nt_z = _rolling_z_last(log_nt, 72)

        vol_base = _mean([b.sum_qty for b in bars[-37:-1]])
        vol_ratio = (cur.sum_qty / vol_base) if vol_base > 1e-12 else 1.0
        log_vr = math.log1p(max(vol_ratio, 0.0))

        c_30 = bars[-7].close
        c_120 = bars[-25].close
        r30 = ((cur.close - c_30) / c_30) * 10_000.0
        r120 = ((cur.close - c_120) / c_120) * 10_000.0

        is_long = vd >= 60.0
        sgn = 1.0 if is_long else -1.0
        feats = (
            sgn * vd,
            nt_z,
            ats_z,
            rv_neg_z,
            sgn * z_kf,
            sgn * r30,
            sgn * r120,
            log_vr,
        )
        prob = ML_VWAP_RES_FLOW_MODEL.predict_proba(feats)
        if prob >= ML_VWAP_RES_FLOW_MODEL.prob_threshold:
            ticker = inst.upper().split("_", maxsplit=1)[0]
            sig_type = "ml_vwap_res_flow_long" if is_long else "ml_vwap_res_flow_short"
            direction = "long" if is_long else "short"
            tp_mult = 1.006 if is_long else 0.994
            sl_mult = 0.995 if is_long else 1.005
            detections.append(
                AlphaLabDetection(
                    signal_type=sig_type,
                    ticker=ticker,
                    direction=direction,
                    entry_price=cur.close,
                    target_price=round(cur.close * tp_mult, 6),
                    stop_price=round(cur.close * sl_mult, 6),
                    confidence_score=round(prob, 4),
                    reason_ru=(
                        f"ML-модель (p={prob:.2f}): VWAP {vd:+.0f} б.п., "
                        f"Kalman z={z_kf:+.2f}, объём x{vol_ratio:.1f}, "
                        f"nt_z={nt_z:+.1f}, ats_z={ats_z:+.1f}"
                    ),
                )
            )
    return detections


def _compute_rsj_last(rets: Sequence[float], window: int) -> float:
    """Relative Signed Jump Variation (Bollerslev-Li-Zhao 2020) over trailing ``window`` bars."""
    if len(rets) < window or window <= 0:
        return 0.0
    rp = 0.0
    rn = 0.0
    for r in rets[-window:]:
        if r > 0.0:
            rp += r * r
        elif r < 0.0:
            rn += r * r
    tot = rp + rn
    return ((rp - rn) / tot) if tot > 1e-12 else 0.0


def _compute_session_vwap_5m(bars: Sequence[TradeBar5m], day_msk: str) -> float:
    """Compute causal MOEX main-session VWAP for ``day_msk`` from closed 5m trade bars."""
    cpv = 0.0
    cq = 0.0
    for b in bars:
        b_msk = b.ts + timedelta(hours=3)
        if b_msk.strftime("%Y-%m-%d") != day_msk:
            continue
        b_hm = b_msk.hour * 60 + b_msk.minute
        if 10 * 60 <= b_hm <= 18 * 60 + 45:
            cpv += max(b.sum_pv, 0.0)
            cq += max(b.sum_qty, 0.0)
    return (cpv / cq) if cq > 0.0 else bars[-1].close


def _build_loo_market_grid(
    bars_by_inst: dict[str, Sequence[TradeBar5m]],
) -> tuple[dict[datetime, int], list[float], list[int], dict[str, dict[int, float]]] | None:
    """Build synchronized leave-one-out CORE-25 equal-weight market return grid."""
    core_present = sorted(
        inst for inst in ALPHA_LAB_CORE_25_TQBR if inst in bars_by_inst and len(bars_by_inst[inst]) >= 20
    )
    if len(core_present) < 12:
        return None
    ts_counts: dict[datetime, int] = {}
    for inst in core_present:
        for b in bars_by_inst[inst]:
            if math.isfinite(b.close) and b.close > 0:
                ts_counts[b.ts] = ts_counts.get(b.ts, 0) + 1
    min_peers = max(8, min(18, int(len(core_present) * 0.7)))
    grid = sorted(t for t, c in ts_counts.items() if c >= min_peers)
    if len(grid) < 60:
        return None
    gmap = {t: idx for idx, t in enumerate(grid)}
    n_grid = len(grid)
    tot_r = [0.0] * n_grid
    tot_cnt = [0] * n_grid
    core_ret_by_inst: dict[str, dict[int, float]] = {}
    for inst in core_present:
        prev_lp: float | None = None
        inst_rmap: dict[int, float] = {}
        for b in bars_by_inst[inst]:
            if not (math.isfinite(b.close) and b.close > 0):
                continue
            gi = gmap.get(b.ts)
            if gi is None:
                continue
            lp = math.log(b.close)
            if prev_lp is not None:
                r = lp - prev_lp
                if abs(r) < 0.08 and r != 0.0:
                    inst_rmap[gi] = r
                    tot_r[gi] += r
                    tot_cnt[gi] += 1
            prev_lp = lp
        core_ret_by_inst[inst] = inst_rmap
    return gmap, tot_r, tot_cnt, core_ret_by_inst


def _compute_session_vds_today(bars: Sequence[TradeBar5m], day_msk: str) -> list[float]:
    """Return causal main-session VWAP distances (bps) for each bar on ``day_msk``."""
    cpv = 0.0
    cq = 0.0
    vds: list[float] = []
    for b in bars:
        b_msk = b.ts + timedelta(hours=3)
        if b_msk.strftime("%Y-%m-%d") != day_msk:
            continue
        b_hm = b_msk.hour * 60 + b_msk.minute
        if 10 * 60 <= b_hm <= 18 * 60 + 45:
            cpv += max(b.sum_pv, 0.0)
            cq += max(b.sum_qty, 0.0)
            vw = (cpv / cq) if cq > 0.0 else b.close
            vds.append(((b.close - vw) / vw) * 10_000.0 if vw > 0.0 else 0.0)
    return vds


def _is_fresh_vd_crossing(
    vds: Sequence[float],
    threshold_bps: float,
    lookback_bars: int,
) -> bool:
    """Return True iff the latest bar crosses ``|vd| >= threshold_bps`` after ``lookback_bars`` calm bars."""
    if not vds or abs(vds[-1]) < threshold_bps:
        return False
    if lookback_bars <= 0:
        return True
    prev = vds[max(0, len(vds) - 1 - lookback_bars) : -1]
    return all(abs(v) < threshold_bps for v in prev)


def _compute_day_cusum_last(
    bars: Sequence[TradeBar5m],
    rets: Sequence[float],
    *,
    vol_mult: float = 0.8,
    min_rv_bps: float = 30.0,
) -> int:
    """Day-anchored Lopez de Prado Symmetric CUSUM trigger on ``bars[-1]`` (+1/-1/0)."""
    n = len(bars)
    if n < 72 or n != len(rets):
        return 0
    s_pos = 0.0
    s_neg = 0.0
    cur_day = ""
    rv2_sum = 0.0
    last_hit = 0
    for k in range(n):
        r = rets[k]
        rv2_sum += r * r
        if k >= 72:
            pr = rets[k - 72]
            rv2_sum -= pr * pr
            rv2_sum = max(rv2_sum, 0.0)
        day_k = (bars[k].ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        if day_k != cur_day:
            cur_day = day_k
            s_pos = 0.0
            s_neg = 0.0
        rv_bps = math.sqrt(rv2_sum) * 10_000.0 if k >= 71 else 0.0
        thr = vol_mult * max(rv_bps, min_rv_bps)
        r_bps = r * 10_000.0
        s_pos = max(0.0, s_pos + r_bps)
        s_neg = min(0.0, s_neg + r_bps)
        if s_pos >= thr:
            last_hit = 1
            s_pos = 0.0
        elif s_neg <= -thr:
            last_hit = -1
            s_neg = 0.0
        else:
            last_hit = 0
    return last_hit


def evaluate_vwap_pm_rsj_pullback(
    instrument_id: str,
    bars_5m: Sequence[TradeBar5m],
    *,
    min_abs_vd_bps: float = 60.0,
    max_s_rsj_24: float = -0.25,
    max_entry_spread_bps: float = 15.0,
    crossing_lookback_bars: int = 1,
) -> AlphaLabDetection | None:
    """Evaluate zero-parameter US-window crossing pullback rule (Track ①+②+④: Gao 2018 + BLZ 2020 RSJ).

    CORE-25 TQBR only, weekday 15:30–16:30 MSK (+120m finishes by 18:30 MSK, before 18:45 close).
    Upgraded in Iteration 7 to stateless ``VD_CROSS_FRESH(60, k=1)`` crossing trigger
    (``|vd[t]| >= 60`` AND ``|vd[t-1]| < 60`` on same day -> 100% live == backtest parity).
    Verified on 10.5m CORE-25 (2026-02-16..2026-12-24, zero fitted weights, 5/5 |vd|=50..70 PASS):
    - ALL: n=121 (55d, 22 tk), +39.3 bps net (med +31.9, clip200 +35.3, t=+2.11), 8/10 mo +
    - 60/40: TR=+49.6 (n=71, WR=70.4%), OOS=+20.6 (n=48, WR=66.7%, PF=1.72, D=0.19), WF5 4/5
    - L: +32.0 (n=44), S: +43.5 (n=77); h60: +20.6; +5m/+10m: +35.2/+34.5; 2x: +25.3; LOTO +35.5
    - Real spread (Nov19-Dec24): 5/5 wins (100% WR), avg +39.4 bps net; Sep-Dec TTL: +9.5 (S +16.9).
    """
    inst = (instrument_id or "").upper()
    if inst not in ALPHA_LAB_CORE_25_TQBR:
        return None
    bars = [
        b for b in bars_5m
        if math.isfinite(b.close) and b.close > 0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0
    ]
    if len(bars) < 26:
        return None
    cur = bars[-1]
    if cur.spread_bps is not None and (not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps):
        return None
    msk = cur.ts + timedelta(hours=3)
    if msk.weekday() >= 5:
        return None
    hm_msk = msk.hour * 60 + msk.minute
    if not (15 * 60 + 30 <= hm_msk <= 16 * 60 + 30):
        return None

    vds = _compute_session_vds_today(bars, msk.strftime("%Y-%m-%d"))
    if not _is_fresh_vd_crossing(vds, min_abs_vd_bps, crossing_lookback_bars):
        return None
    vd = vds[-1]

    log_c = [math.log(b.close) for b in bars[-25:]]
    rets: list[float] = []
    for k in range(1, len(log_c)):
        r = log_c[k] - log_c[k - 1]
        if r > 0.08:
            r = 0.08
        elif r < -0.08:
            r = -0.08
        rets.append(r)

    rsj_24 = _compute_rsj_last(rets, 24)
    is_long = vd >= min_abs_vd_bps
    sgn = 1.0 if is_long else -1.0
    s_rsj_24 = sgn * rsj_24
    if s_rsj_24 > max_s_rsj_24:
        return None

    ticker = inst.split("_", maxsplit=1)[0]
    conf = round(min(0.95, 0.55 + 0.35 * min(abs(s_rsj_24), 1.0)), 4)
    sig_type = "vwap_pm_rsj_pullback_long" if is_long else "vwap_pm_rsj_pullback_short"
    direction = "long" if is_long else "short"
    tp_mult = 1.006 if is_long else 0.994
    sl_mult = 0.995 if is_long else 1.005
    return AlphaLabDetection(
        signal_type=sig_type,
        ticker=ticker,
        direction=direction,
        entry_price=cur.close,
        target_price=round(cur.close * tp_mult, 6),
        stop_price=round(cur.close * sl_mult, 6),
        confidence_score=conf,
        reason_ru=(
            f"Окно США {msk.strftime('%H:%M')} МСК (Gao+RSJ, пробой VWAP): {vd:+.0f} б.п., "
            f"s_RSJ_24={s_rsj_24:+.2f} (откат против тренда перед закрытием)"
        ),
    )


def evaluate_alpha_lab_iter5_5m_universe(
    bars_by_inst: dict[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    cbr_key_rate_dates: frozenset[str] | None = None,
    cpi_release_dates: frozenset[str] | None = None,
    uk_cpi_release_dates: frozenset[str] | None = None,
    us_empire_release_dates: frozenset[str] | None = None,
    us_nfp_release_dates: frozenset[str] | None = None,
    boc_rate_decision_dates: frozenset[str] | None = None,
    us_ppi_release_dates: frozenset[str] | None = None,
    us_retail_release_dates: frozenset[str] | None = None,
    ecb_accounts_release_dates: frozenset[str] | None = None,
) -> list[AlphaLabDetection]:
    """Evaluate stateless 5m Alpha Lab detectors (incl. CBR, US/UK CPI, Empire, NFP, BoC, PPI, Retail & ECB Accounts)."""
    detections: list[AlphaLabDetection] = []
    # 1. Zero-parameter Track ①+②+④ stateless crossing rule on CORE-25 TQBR (no market grid needed).
    for inst in sorted(bars_by_inst):
        det_pm = evaluate_vwap_pm_rsj_pullback(
            inst, bars_by_inst[inst], max_entry_spread_bps=max_entry_spread_bps
        )
        if det_pm is not None:
            detections.append(det_pm)

    # 1e. Zero-parameter Track ②+⑦ once-per-Thursday 17:30 MSK NG Natural Gas EIA-window 90m momentum drift.
    detections.extend(
        evaluate_ng_thu_1730_mom_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1f. Zero-parameter Track ②+⑦ once-per-Thursday 16:30 MSK MX MOEX Russia Index 60m momentum drift.
    detections.extend(
        evaluate_mx_thu_1630_mom_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1f2. Zero-parameter Track ②+④+⑦ once-per-day 10:10 MSK MX evening continuation vs 09:00–10:00 morning fade.
    detections.extend(
        evaluate_mx_eve_cont_morn_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1f3. Zero-parameter Track ②+⑦ non-CBR Friday 17:00→17:30 MSK MX+RI continuation (0% overlap w/ CBR presser).
    detections.extend(
        evaluate_mx_ri_fri_1730_mom_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1f4. Zero-parameter Track ②+⑦ month-end (last 4 weekdays) 16:00→17:00 MSK MX+RI continuation.
    detections.extend(
        evaluate_mx_ri_monthend_1700_mom_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1g. Zero-parameter Track ②+⑦ CBR key-rate Friday Governor press-conference continuation (15:00→16:00 MSK).
    if cbr_key_rate_dates:
        detections.extend(
            evaluate_cbr_presser_1600_mom_universe(
                bars_by_inst,
                cbr_key_rate_dates=cbr_key_rate_dates,
                max_entry_spread_bps=max_entry_spread_bps,
            )
        )

    # 1h. Zero-parameter Track ②+⑦ US BLS CPI 08:30 ET pre-release 60m drift fade (ALL6 FORTS).
    if cpi_release_dates:
        detections.extend(
            evaluate_cpi_0830et_pre60_fade_universe(
                bars_by_inst,
                cpi_release_dates=cpi_release_dates,
                max_entry_spread_bps=max_entry_spread_bps,
            )
        )

    # 1i. Zero-parameter Track ②+⑦ ONS UK CPI 07:00 London pre-release 30m drift fade (ALL6 FORTS).
    if uk_cpi_release_dates:
        detections.extend(
            evaluate_uk_cpi_0700uk_pre30_fade_universe(
                bars_by_inst,
                uk_cpi_release_dates=uk_cpi_release_dates,
                max_entry_spread_bps=max_entry_spread_bps,
            )
        )

    # 1j. Zero-parameter Track ②+⑦ NY Fed Empire State Mfg 08:30 ET pre-release 30m fade (MX/RI/GD/SV).
    if us_empire_release_dates:
        detections.extend(
            evaluate_empire_0830et_pre30_fade_universe(
                bars_by_inst,
                us_empire_release_dates=us_empire_release_dates,
                uk_cpi_release_dates=uk_cpi_release_dates or frozenset(),
                max_entry_spread_bps=max_entry_spread_bps,
            )
        )

    # 1k. Zero-parameter Track ②+⑦ US BLS NFP 16:00→17:00 MSK post-release drift continuation (GD/SV).
    if us_nfp_release_dates:
        detections.extend(
            evaluate_nfp_gdsv_1700_mom_universe(
                bars_by_inst,
                us_nfp_release_dates=us_nfp_release_dates,
                max_entry_spread_bps=max_entry_spread_bps,
            )
        )

    # 1l. Zero-parameter Track ②+⑦ Bank of Canada 10:10 ET pre-presser 40m fade (ALL6 FORTS).
    if boc_rate_decision_dates:
        detections.extend(
            evaluate_boc_1010et_pre40_fade_universe(
                bars_by_inst,
                boc_rate_decision_dates=boc_rate_decision_dates,
                max_entry_spread_bps=max_entry_spread_bps,
            )
        )

    # 1m. Zero-parameter Track ②+⑦ Month-end DOM 28–31 08:30 ET pre-60m bearish momentum (ALL6 FORTS).
    detections.extend(
        evaluate_eom_2831_0830et_pre60_mom_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1n. Zero-parameter Track ②+⑦ Month-end DOM 28–31 08:30 ET pre-30m bullish momentum (NOMET4: MX/RI/Si/CR).
    detections.extend(
        evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1o. Zero-parameter Track ②+⑦ US BLS PPI 08:40 ET (+10m post-release) 20m spike fade (GD/SV).
    if us_ppi_release_dates:
        detections.extend(
            evaluate_ppi_gdsv_0840et_pre20_fade_universe(
                bars_by_inst,
                us_ppi_release_dates=us_ppi_release_dates,
                max_entry_spread_bps=max_entry_spread_bps,
            )
        )

    # 1p. Zero-parameter Track ②+⑦ US Census Retail Sales 08:50 ET (+20m post-release) impulse fade (ALL6).
    if us_retail_release_dates:
        detections.extend(
            evaluate_us_retail_0850et_pre20_fade_universe(
                bars_by_inst,
                us_retail_release_dates=us_retail_release_dates,
                max_entry_spread_bps=max_entry_spread_bps,
            )
        )

    # 1q. Zero-parameter Track ②+⑦ Month-end DOM 28–31 10:00 ET bearish momentum (MX/RI).
    detections.extend(
        evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1r. Zero-parameter Track ②+⑦ Quarterly FORTS expiration week 14:00 MSK momentum (ALL6).
    detections.extend(
        evaluate_qexp_wk_1400_mom_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1s. Zero-parameter Track ②+⑦ Non-quarterly monthly 3rd Thu/Fri 09:30 ET momentum (MX/RI).
    detections.extend(
        evaluate_mexp_tf_mxri_0930et_mom_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1t. Zero-parameter Track ②+⑦ Monday 10:30 MSK gold/silver morning dip reversal (GD/SV).
    detections.extend(
        evaluate_mon_gdsv_1030_dip_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1u. Zero-parameter Track ②+⑦ Wednesday 17:00 MSK gold/silver rally fade (GD/SV, short-only).
    detections.extend(
        evaluate_wed_gdsv_1700_rally_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1v. Zero-parameter Track ②+⑦ ECB Monetary Policy Accounts 13:40 CET (+10m post-release) fade (NOFX4).
    if ecb_accounts_release_dates:
        detections.extend(
            evaluate_ecb_accounts_1340cet_pre40_fade_universe(
                bars_by_inst,
                ecb_accounts_release_dates=ecb_accounts_release_dates,
                max_entry_spread_bps=max_entry_spread_bps,
            )
        )

    # 1w. Zero-parameter Track ②+⑦ OPEX+1 Friday 10:30 MSK fade (NOMET4: CR/MX/RI/Si).
    detections.extend(
        evaluate_opex_fri_1030_nomet4_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1x. Zero-parameter Track ④ BNS (2004) Bipower Variation Jump Share >= 0.25 11:00 MSK fade (NOFX4).
    detections.extend(
        evaluate_bpv_j25_1100_nofx4_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1y. Zero-parameter Track ④ Patton & Sheppard (2015) RSJ >= +0.20 16:00 MSK fade (GD/SV).
    detections.extend(
        evaluate_rsj_pos20_gdsv_1600_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1z. Zero-parameter Track ④ Patton & Sheppard (2015) RSJ >= +0.20 11:00 MSK fade short (Si/CR).
    detections.extend(
        evaluate_rsj_pos20_sicr_1100_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1aa. Zero-parameter Track ④ Amaya et al. (2015) low Realized Kurtosis RK_1d <= 3.5 16:00 MSK GD/SV fade short.
    detections.extend(
        evaluate_rk1_lo35_gdsv_1600_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ab. Zero-parameter Track ④ 5-day pooled RSJ_5d <= -0.12 11:00 MSK NOFX4 fade short.
    detections.extend(
        evaluate_rsj5_neg12_nofx4_1100_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ac. Zero-parameter Track ④ 5-day Signed Realized Quarticity Asymmetry RQA_5d >= +0.35 16:00 MSK MX/RI cont long.
    detections.extend(
        evaluate_rqa5_pos35_mxri_1600_cont_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ad. Zero-parameter Track ④ Realized Kurtosis Shock RK_1d/mean(RK_5d) >= 1.50 11:30 MSK NOFX4 fade short.
    detections.extend(
        evaluate_rkshk_hi150_nofx4_1130_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ae. Zero-parameter Track ④ Semivariance Regime Shift dRSJ >= +0.25 16:00 MSK MX/RI cont long.
    detections.extend(
        evaluate_drsj_pos25_mxri_1600_cont_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1af. Zero-parameter Track ①+⑦ 7-day widest range (wide7) 14:05 MSK post-clearing MX/RI cont long/short.
    detections.extend(
        evaluate_wide7_mxri_1405_cont_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ag. Zero-parameter Track ①+⑦ expanded morning coil (AM>=1.5x med20) 14:05 MSK NOFX4 cont short.
    detections.extend(
        evaluate_wide150_nofx4_1405_cont_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ah. Zero-parameter Track ①+⑦ expanded prior day (>=1.5x med20) 11:30 MSK MX/RI fade long/short.
    detections.extend(
        evaluate_prev_r_gt150_mxri_1130_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ai. Zero-parameter Track ①+⑦ Crabel NR4 compression 16:30 MSK MX/RI cont long/short.
    detections.extend(
        evaluate_nr4_mxri_1630_cont_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1aj. Track ⑤ CORE-25 10.5m 3-feature L2 meta-labeler for 10:45 MSK gap-up fade short (CAP-3/day).
    detections.extend(
        evaluate_ml_gap_fade_core3_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ak. Zero-parameter Track ①+④ BNS pure-diffusion (J<=0.05) 16:00 MSK GD/SV fade short.
    detections.extend(
        evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1al. Zero-parameter Track ①+④ Amaya RK<=3.5 & Patton-Sheppard RSJ<0 16:30 MSK MX/RI cont long.
    detections.extend(
        evaluate_rk35_rsjneg_mxri_1630_cont_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1am. Zero-parameter Track ①+④ expanded prior day (>=1.35x med20) & Amaya RK>=5.0 16:30 MSK Si/CR cont.
    detections.extend(
        evaluate_w135_rk50_sicr_1630_cont_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1an. Zero-parameter Track ②+⑦ Monday 15:00 MSK CORE-25 equity afternoon momentum long (CAP-3/day).
    detections.extend(
        evaluate_mon_eq_1500_cont_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ao. Zero-parameter Track ①+④ 2-day persistent RSJ<=-0.10 15:00 MSK MX/RI cont.
    detections.extend(
        evaluate_rsj2_neg_mxri_1500_cont_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ap. Zero-parameter Track ①+④ morning RV share >=45% 16:00 MSK MX/RI cont.
    detections.extend(
        evaluate_morn_rv45_mxri_1600_cont_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1aq. Zero-parameter Track ②+③+④ CORE-25 prev_id>=+150 & idio 13->15>=+120 bp 15:00 MSK long.
    detections.extend(
        evaluate_idio_pid150_eq_1500_cont_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ar. Zero-parameter Track ①+④ Kaufman ER_1d>=0.28 16:30 MSK NOFX4 bearish cont short.
    detections.extend(
        evaluate_er1d_hi28_nofx4_1630_cont_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1as. Zero-parameter Track ②+③+④ CORE-25 prev_idio<=-100 & beta-residual 13->15>=+120 bp 15:00 MSK long.
    detections.extend(
        evaluate_beta_pidiom100_eq_1500_cont_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1at. Zero-parameter Track ①+④ morning choppy ER_am(10->12)<=0.15 GD/SV 16:00 MSK fade short.
    detections.extend(
        evaluate_er_am12_lo15_gdsv_1600_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1au. Zero-parameter Track ②+③+④ CORE-25 close-only prev_rng_cl>=1.35 & idio 14->16>=+150 bp fade short.
    detections.extend(
        evaluate_idio_rngcl135_eq_1600_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1av. Zero-parameter Track ①+②+④ causal morning CLV_am(10->13)>=0.80 MX/RI 16:00 MSK cont long.
    detections.extend(
        evaluate_mxri_am13_clv80_1600_cont_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1aw. Zero-parameter Track ①+②+③+④ CORE-25 close-only prev_rng_cl>=1.35 & idio 13->15>=+150 bp cont long.
    detections.extend(
        evaluate_idio_rngcl135_eq_1500_cont_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ax. Zero-parameter Track ①+②+③+④ CORE-25 close-only prev_rv1h_rel>=1.30 & idio 14->17>=+150 bp fade short.
    detections.extend(
        evaluate_idio_rv130_eq_1700_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ay. Zero-parameter Track ①+④+⑦ multi-day RV3/RV20>=1.30 NOFX4 14:30 MSK post-clearing fade (long/short).
    detections.extend(
        evaluate_rv3_130_nofx4_1430_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1az. Zero-parameter Track ①+④+⑦ multi-day RV5/RV20>=1.20 Si/CR 10:30 MSK fade short.
    detections.extend(
        evaluate_rv5_120_sicr_1030_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ba. Zero-parameter Track ①+②+③+④ CORE-25 close-only rv_rank20>=0.80 & idio 13->16<=-150 bp fade long.
    detections.extend(
        evaluate_idio_rvrk80_eq_1600_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bb. Zero-parameter Track ①+③+④+⑦ multi-day RV3/RV20>=1.10 MX/RI 12:30 MSK fade short
    # (with optional zero-drop ALL6 AM dispersion>=1.25x sizing metadata).
    detections.extend(
        evaluate_rv3_110_mxri_1230_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bc. Zero-parameter Track ②+⑦ BR/BM Wednesday 16:20 MSK pre-EIA dip fade long.
    detections.extend(
        evaluate_brbm_wed_1620_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bd. Zero-parameter Track ①+④+⑦ RV3/RV20>=1.10 & intraday RV-accel>=1.30 MX/RI 11:30 MSK fade.
    detections.extend(
        evaluate_rv3_110_rvacc130_mxri_1130_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1be. Zero-parameter Track ①+④+⑦ intraday downside semivariance RSJ_am<=-0.45 ALL6 15:00 MSK fade short.
    detections.extend(
        evaluate_rsjam_n45_all6_1500_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bf. Zero-parameter Track ①+②+⑦ BR/BM RV-rank20>=0.75 17:00 MSK dip fade long.
    detections.extend(
        evaluate_brbm_rvrk75_1700_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bg. Zero-parameter Track ①+④+⑦ choppy-AM ER(10->16)<=0.15 Si/CR 16:00 MSK breakdown cont short.
    detections.extend(
        evaluate_er_am16_lo15_sicr_1600_cont_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bh. Zero-parameter Track ①+②+③+④ close-only rv_rank20>=0.80 & disp>=1.25 CORE-25 15:00 MSK cont long.
    detections.extend(
        evaluate_idio_rvrk80_disp125_eq_1500_cont_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bi. Zero-parameter Track ②+④+⑦ BR/BM EX-WED 15:20 MSK prev_rsj>=+0.20 breakdown cont short.
    detections.extend(
        evaluate_brbm_exwed_1520_prsj20_cont_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bj. Zero-parameter Track ②+④+⑦ BR/BM EX-WED 10:30 ET (DST-aligned) RSJ_am<=-0.40 dip fade long.
    detections.extend(
        evaluate_brbm_exwed_1030et_rsjn40_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bk. Zero-parameter Track ①+②+④ CORE-25 12:00 MSK double down-shock (gap<=-50 & 10->12<=-160) fade long.
    detections.extend(
        evaluate_gap_dn50_morn_dn160_eq_1200_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bl. Zero-parameter Track ①+②+③+④ CORE-25 13:00 MSK high-efficiency ER_am>=0.75 idio fade (both).
    detections.extend(
        evaluate_er_am13_hi75_idio_eq_1300_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bm. Zero-parameter Track ①+②+④ CORE-25 11:00 MSK RV3/RV20>=1.15 sell-off fade long.
    detections.extend(
        evaluate_rv3_115_eq_1100_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bn. Zero-parameter Track ①+②+③ CORE-25 11:00 MSK quiet-dispersion disp_rel<=0.85 fade short.
    detections.extend(
        evaluate_disp85_eq_1100_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bo. Zero-parameter Track ①+②+④+⑦ NOFX4 17:00 MSK (ex-Wed/Fri/ME) RV3/RV20>=1.15 & RSJ_am<=-0.20 fade.
    detections.extend(
        evaluate_rv3_115_rsjn20_nofx4_1700_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bp. Zero-parameter Track ①+②+⑦ MX/RI 17:00 MSK (ex-Wed/Fri/ME) RV5/RV20>=1.15 dip fade long.
    detections.extend(
        evaluate_rv5_115_mxri_1700_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bq. Zero-parameter Track ①+②+⑦ ALL6 10:00 MSK RV5/RV20>=1.20 morning pop fade short.
    detections.extend(
        evaluate_rv5_120_all6_1000_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1br. Zero-parameter Track ①+②+③ CORE-25 14:00 MSK quiet-dispersion disp_rel<=0.85 idio fade.
    detections.extend(
        evaluate_disp85_idio120_eq_1400_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bs. Zero-parameter Track ①+②+⑦ BR/BM EX-WED 11:10 MSK rv_rank20>=0.70 10:30->11:00 fade short.
    detections.extend(
        evaluate_rvrk70_brbm_1110_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bt. Zero-parameter Track ①+②+③+⑦ GD/SV post-clearing 14:05 MSK quiet-dispersion<=0.80 fade.
    detections.extend(
        evaluate_disp80_gdsv_1400_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bu. Zero-parameter Track ①+②+④+⑦ Si/CR 11:00 MSK ER(10->11)>=0.50 fade.
    detections.extend(
        evaluate_er_am11_hi50_sicr_1100_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bv. Zero-parameter Track ①+②+④+⑦ Si/CR 13:30 MSK RV5/RV20>=1.15 dip fade long.
    detections.extend(
        evaluate_rv5_115_sicr_1330_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bw. Zero-parameter Track ①+②+③+④ CORE-25 18:00 MSK prev-day CLV>=0.80 idio rally fade short.
    detections.extend(
        evaluate_pclv80_idio140_eq_1800_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bx. Zero-parameter Track ①+②+③+④ CORE-25 17:00 MSK RV-rank20>=0.70 idio rally fade short.
    detections.extend(
        evaluate_rvrk70_idio120_eq_1700_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1by. Zero-parameter Track ①+②+④+⑦ BR/BM 16:00 MSK counter-skew 1h move fade (long/short).
    detections.extend(
        evaluate_rsk60_brbm_1600_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1bz. Zero-parameter Track ①+②+④+⑦ MX/RI 13:30 MSK compressed-range 2h move fade (long/short).
    detections.extend(
        evaluate_rngc45_mxri_1330_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ca. Zero-parameter Track ①+②+③+④ CORE-25 16:00 MSK prev-day ER<=0.18 idio rally fade short.
    detections.extend(
        evaluate_per18_idio120_eq_1600_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cb. Zero-parameter Track ①+②+④+⑦ BR/BM 18:00 MSK prev-range-cl<=0.75 momentum long.
    detections.extend(
        evaluate_brbm_1800_prng75_mom_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cc. Zero-parameter Track ①+②+③+④ CORE-25 17:00 MSK prev-CLV<=0.20 idio dip fade long.
    detections.extend(
        evaluate_pclv20_idio150_eq_1700_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cd. Zero-parameter Track ①+②+③+④+⑥ CORE-25 18:00 MSK Amihud-rub>=1.30 idio dip fade long.
    detections.extend(
        evaluate_amih130_idio150_eq_1800_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ce. Zero-parameter Track ①+②+④+⑦ GD/SV 15:00 MSK ret_3d>=+100 bps momentum (long/short).
    detections.extend(
        evaluate_r3d100_gdsv_1500_mom_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cf. Zero-parameter Track ①+②+③+④+⑦ GD/SV 13:30 MSK USD-proxy (root-Si) 3-day spread fade.
    detections.extend(
        evaluate_fxxd100_gdsv_1330_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cg. Zero-parameter Track ①+②+③+④+⑦ BR/BM 16:20 MSK USD-proxy (root-CR) 3-day spread fade.
    detections.extend(
        evaluate_crxd100_brbm_1620_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ch. Zero-parameter Track ①+②+④+⑦ MX/RI 10:30 MSK prev_CLV<=0.20 opening-hour fade.
    detections.extend(
        evaluate_mxri_1030_pclv20_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ci. Zero-parameter Track ①+②+④+⑦ MX/RI 11:30 MSK rv_rk20>=0.70 & prev_rng_cl>=1.20 fade.
    detections.extend(
        evaluate_mxri_1130_rvrk70_prng120_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cj. Zero-parameter Track ①+②+③+⑦ MX/RI 16:30 MSK CR-adjusted 5d lag rebound continuation long.
    detections.extend(
        evaluate_cr_lag100_mxri_1630_mom_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ck. Zero-parameter Track ①+②+③+⑦ Si/CR 16:30 MSK BR-adjusted 3d spread momentum.
    detections.extend(
        evaluate_br_xd150_sicr_1630_mom_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cl. Zero-parameter Track ①+②+④ CORE-25 12:00 MSK prev_CLV>=0.75 & gap<=-40 fade long.
    detections.extend(
        evaluate_pclv75_gapdn40_eq_1200_fade_long_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cm. Zero-parameter Track ①+②+③+⑦ BR/BM 16:30 MSK RI-lag 5d fade long (EX-CBR).
    detections.extend(
        evaluate_ri_lag150_brbm_1630_fade_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cn. Zero-parameter Track ①+②+③+⑦ BR/BM 10:30 MSK RI-lag 5d momentum short (EX-CBR).
    detections.extend(
        evaluate_ri_lag150_brbm_1030_mom_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1co. Zero-parameter Track ①+②+④ CORE-25 13:00 MSK prev_rng>=1.25 & prev_CLV>=0.75 fade long (EX-CBR).
    detections.extend(
        evaluate_prng125_pclv75_eq_1300_fade_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cp. Zero-parameter Track ①+②+③+⑦ BR/BM 11:00 MSK CR-lag 3d momentum short (EX-CBR).
    detections.extend(
        evaluate_cr_lag100_brbm_1100_mom_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cq. Zero-parameter Track ①+②+④ CORE-25 15:00 MSK r1d<=-100 & gap<=-40 fade long (EX-CBR).
    detections.extend(
        evaluate_r1d100_gapdn40_eq_1500_fade_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cr. Zero-parameter Track ①+②+④ CORE-25 12:00 MSK CS RSJ IQR<=0.80 fade long (EX-CBR).
    detections.extend(
        evaluate_cs_rsj_iqr_lo80_eq_1200_fade_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cs. Zero-parameter Track ①+②+④ CORE-25 15:00 MSK CS RSK IQR<=0.80 idio fade long (EX-CBR).
    detections.extend(
        evaluate_cs_rsk_iqr_lo80_eq_1500_fade_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1ct. Zero-parameter Track ①+②+③+④+⑦ cross-market CORE-25 CS-RSJ IQR<=0.80 -> MX/RI 16:00 MSK cont long (EX-CBR).
    detections.extend(
        evaluate_eq_rsj_iqr_lo80_mxri_1600_cont_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cu. Zero-parameter Track ①+②+④+⑦ FORTS ALL8 median prior-day RSJ<=-0.10 -> MX/RI 11:30 MSK fade short (EX-CBR).
    detections.extend(
        evaluate_f_rsj_med_n10_mxri_1130_fade_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cv. Zero-parameter Track ⑥+⑦ FORTS ALL8 intraday breadth>=0.75 -> BR/BM 15:30 MSK cont long (EX-CBR).
    detections.extend(
        evaluate_all8_br75_brbm_1530_cont_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cw. Zero-parameter Baldi-Lanfranchi et al. (2026) CORE-25 low-beta AIR 11:00 MSK fade short (EX-CBR).
    detections.extend(
        evaluate_air_lobeta_sysup_eq_1100_fade_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cx. Zero-parameter Baldi-Lanfranchi et al. (2026) CORE-25 high-beta AIR 15:00 MSK cont long (EX-CBR).
    detections.extend(
        evaluate_air_hibeta_sysup_pr1ddn_eq_1500_cont_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cy. Zero-parameter FORTS ALL6 EW-residual MX/RI 11:00 MSK fade long (EX-CBR, no BR/BM dependency).
    detections.extend(
        evaluate_fair6_ew_mxri_1100_resdn80_fade_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1cz. Zero-parameter FORTS ALL6 RSJ<=-0.10 + EW-residual NOFX4 15:30 MSK cont short (EX-CBR, no BR/BM).
    detections.extend(
        evaluate_fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1da. Zero-parameter cross-market FORTS ALL6 RSJ<=-0.10 + CORE-25 high-beta AIR 16:00 MSK cont long.
    detections.extend(
        evaluate_eq_air_hibeta_sysup_frsjlo10_1600_cont_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1db. Zero-parameter FORTS ALL6 RV_rank20>=0.70 + EW-residual MX/RI 13:00 MSK fade short (no BR/BM).
    detections.extend(
        evaluate_fair6_rvrk70_mxri_1300_resup45_fade_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1dc. Zero-parameter FORTS ALL6 EW>15 + EW-residual MX/RI 15:00 MSK cont long (no BR/BM).
    detections.extend(
        evaluate_fair6_sysup_mxri_1500_resup80_cont_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1dd. Zero-parameter CORE-25 low-beta AIR + |r1d|_rank20>=0.70 11:00 MSK fade long (CAP-2/d).
    detections.extend(
        evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1de. Zero-parameter FORTS ALL6 RV-ratio>=1.25 + EW-residual NOFX4 15:00 MSK cont long (no BR/BM).
    detections.extend(
        evaluate_fair6_rvr125_nofx4_1500_resup80_cont_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1df. Zero-parameter CORE-25 high-beta AIR + calm market RV-rank<=0.40 16:00 MSK cont long (CAP-2/d).
    detections.extend(
        evaluate_eq_air_hibeta_sysup_mktrv40_1600_cont_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1dg. Zero-parameter CORE-25 all-beta AIR + high-vol market RV-rank>=0.65 13:00 MSK fade short (CAP-2/d).
    detections.extend(
        evaluate_eq_air_allb_sysup_mktrv65_1300_fade_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1dh. Zero-parameter FORTS ALL6 MKTRVR>=1.15 disjoint MX/RI 11:00 MSK fade long (-80 < RES <= -45, no BR/BM).
    detections.extend(
        evaluate_fair6_mktrvr115_mxri_1100_resdn45to80_fade_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1di. Zero-parameter cross-market CORE-25 mkt_RV<=0.40 -> NOFX4 16:00 MSK disjoint fade short (+45 <= RES < +80).
    detections.extend(
        evaluate_eq_mktrv40_nofx4_1600_resup45to80_fade_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1dj. Zero-parameter cross-market CORE-25 prevEW<=-50 -> GD/SV 16:00 MSK fade short (RES >= +45).
    detections.extend(
        evaluate_eq_prewew50_gdsv_1600_resup45_fade_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1dk. Zero-parameter FORTS prevEW>=+50 -> Si/CR 15:30 MSK cont short (RES <= -45).
    detections.extend(
        evaluate_forts_prewew50_sicr_1530_resdn45_cont_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1dl. Zero-parameter cross-market FORTS MKTRVR>=1.15 -> CORE-25 high-beta 17:00 MSK disjoint fade long (-100 < RES <= -60).
    detections.extend(
        evaluate_eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1dm. Zero-parameter FORTS prevEW<=-50 -> ALL6 10:30 MSK fade short (RES >= +45).
    detections.extend(
        evaluate_fpew50_all6_1030_resup45_fade_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1dn. Zero-parameter FORTS prevEW<=-50 -> MX/RI 14:00 MSK cont short (RES <= -45).
    detections.extend(
        evaluate_fpew50_mxri_1400_resdn45_cont_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1do. Zero-parameter cross-market FORTS prevEW<=-50 -> CORE-25 18:00 MSK EW<=-20 fade short (RES >= +100).
    detections.extend(
        evaluate_fpew50_sysdn_eq_1800_resup100_fade_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 1dp. Zero-parameter FORTS prev RSJ_med<=-0.10 -> NOFX4 17:30 MSK AIR cont short (RES <= -80).
    detections.extend(
        evaluate_fprsj_lo10_nofx4_1730_resdn80_cont_short_universe(
            bars_by_inst,
            cbr_key_rate_dates=cbr_key_rate_dates or frozenset(),
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    # 2. Stateless L2 models on MOEX-33 (require LOO CORE-25 market grid).
    grid_ctx = _build_loo_market_grid(bars_by_inst)
    if grid_ctx is None:
        return detections
    gmap, tot_r, tot_cnt, core_ret_by_inst = grid_ctx

    # 1b. Zero-parameter Track ②+③+④ once-per-day overnight gap fade × prior-day BPQ downside semibeta.
    detections.extend(
        _evaluate_gap_sbn_fade_with_grid(
            bars_by_inst,
            grid_ctx,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )
    # 1c. Zero-parameter Track ②+④ once-per-day 11:30 MSK gap-up fade × 10d LPS Tug-of-War (short-only).
    detections.extend(
        evaluate_gap_id_ov10_fade_short_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )
    # 1d. Zero-parameter Track ②+④ once-per-day 10:10 MSK evening continuation vs thin 07:00–10:00 morning fade.
    detections.extend(
        evaluate_eve_cont_morn_fade_universe(
            bars_by_inst,
            max_entry_spread_bps=max_entry_spread_bps,
        )
    )

    for inst in sorted(bars_by_inst):
        if not is_alpha_lab_moex33_instrument(inst):
            continue
        bars = [
            b for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0
        ]
        n = len(bars)
        if n < ALPHA_LAB_MIN_BARS_5M_FLOW:
            continue
        cur = bars[-1]
        if cur.spread_bps is not None and (not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps):
            continue
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        hm_msk = msk.hour * 60 + msk.minute
        if not (10 * 60 + 20 <= hm_msk <= 16 * 60 + 30):
            continue

        day_msk = msk.strftime("%Y-%m-%d")
        vds = _compute_session_vds_today(bars, day_msk)
        vd = vds[-1] if vds else 0.0
        # Stateless 1h hysteresis crossing gate for ml_vwap_regime_rsj (k=12 -> 100% live==backtest parity).
        vd_cross_k12 = _is_fresh_vd_crossing(vds, 60.0, 12)

        log_c = [math.log(b.close) for b in bars]
        rets = [0.0] * n
        for k in range(1, n):
            r = log_c[k] - log_c[k - 1]
            if r > 0.08:
                r = 0.08
            elif r < -0.08:
                r = -0.08
            rets[k] = r

        cusum_sgn = _compute_day_cusum_last(bars, rets, vol_mult=0.8, min_rv_bps=30.0)

        core_rmap = core_ret_by_inst.get(inst)
        mkt_lp: list[float] = []
        f_mkt = [0.0] * n
        cum_m = 0.0
        for idx, b in enumerate(bars):
            gi = gmap.get(b.ts)
            if gi is not None and tot_cnt[gi] > 0:
                if core_rmap is not None:
                    own_r = core_rmap.get(gi, 0.0)
                    cnt = tot_cnt[gi] - (1 if gi in core_rmap else 0)
                    if cnt > 0:
                        step_r = (tot_r[gi] - own_r) / cnt
                        f_mkt[idx] = step_r
                        cum_m += step_r
                else:
                    step_r = tot_r[gi] / tot_cnt[gi]
                    f_mkt[idx] = step_r
                    cum_m += step_r
            mkt_lp.append(cum_m)

        res_kf = _kalman_pair_residuals_py(log_c, mkt_lp, q=1e-5, r=5e-4)
        z_kf = _rolling_z_last(res_kf, 48)
        zkf_cross = (
            abs(z_kf) >= 2.0
            and n >= 55
            and all(abs(_rolling_z_at(res_kf, n - 1 - j, 48)) < 2.0 for j in range(1, 7))
        )
        if not vd_cross_k12 and cusum_sgn == 0 and not zkf_cross:
            continue

        log_ats = [
            math.log1p(max(b.sum_qty / max(b.n_trades, 1), 0.0)) if b.n_trades > 0 else 0.0
            for b in bars
        ]
        log_nt = [math.log1p(max(b.n_trades, 0)) for b in bars]
        ats_z = _rolling_z_last(log_ats, 72)
        nt_z = _rolling_z_last(log_nt, 72)

        vol_base = _mean([b.sum_qty for b in bars[-37:-1]])
        vol_ratio = (cur.sum_qty / vol_base) if vol_base > 1e-12 else 1.0
        log_vr = math.log1p(min(max(vol_ratio, 0.0), 50.0))

        path12 = sum(abs(bars[k].close - bars[k - 1].close) for k in range(n - 12, n))
        ker_12 = (abs(cur.close - bars[n - 13].close) / path12) if path12 > 1e-12 else 0.0

        rv12 = math.sqrt(sum(r * r for r in rets[-12:]))
        rv72_1h = math.sqrt(sum(r * r for r in rets[-72:])) / math.sqrt(6.0)
        rv_comp = math.log(rv12 / rv72_1h) if (rv12 > 1e-8 and rv72_1h > 1e-8) else 0.0

        rsj_12 = _compute_rsj_last(rets, 12)
        ticker = inst.upper().split("_", maxsplit=1)[0]

        if vd_cross_k12:
            is_long = vd >= 60.0
            sgn = 1.0 if is_long else -1.0
            s_zkf = sgn * z_kf
            s_rsj_12 = sgn * rsj_12
            feats = (
                nt_z,
                ats_z,
                s_zkf,
                log_vr,
                ker_12,
                rv_comp,
                s_rsj_12,
                s_zkf * ker_12,
                log_vr * (-rv_comp),
            )
            prob = ML_VWAP_REGIME_RSJ_MODEL.predict_proba(feats)
            if prob >= ML_VWAP_REGIME_RSJ_MODEL.prob_threshold:
                sig_type = "ml_vwap_regime_rsj_long" if is_long else "ml_vwap_regime_rsj_short"
                direction = "long" if is_long else "short"
                tp_mult = 1.006 if is_long else 0.994
                sl_mult = 0.995 if is_long else 1.005
                detections.append(
                    AlphaLabDetection(
                        signal_type=sig_type,
                        ticker=ticker,
                        direction=direction,
                        entry_price=cur.close,
                        target_price=round(cur.close * tp_mult, 6),
                        stop_price=round(cur.close * sl_mult, 6),
                        confidence_score=round(prob, 4),
                        reason_ru=(
                            f"ML-режим (p={prob:.2f}, пробой VWAP 1ч): {vd:+.0f} б.п., "
                            f"KER={ker_12:.2f}, rv_comp={rv_comp:+.2f}, "
                            f"s_RSJ_12={s_rsj_12:+.2f}, Kalman z={z_kf:+.2f}"
                        ),
                    )
                )

        if cusum_sgn != 0:
            is_long_c = cusum_sgn > 0
            sgn_c = 1.0 if is_long_c else -1.0
            s_zkf_c = sgn_c * z_kf
            s_rsj_12_c = sgn_c * rsj_12
            s_rsj_24_c = sgn_c * _compute_rsj_last(rets, 24)
            feats_c = (
                nt_z,
                ats_z,
                s_zkf_c,
                log_vr,
                ker_12,
                rv_comp,
                s_rsj_12_c,
                s_zkf_c * ker_12,
                log_vr * (-rv_comp),
                s_rsj_24_c,
            )
            prob_c = ML_CUSUM_REGIME_RSJ_MODEL.predict_proba(feats_c)
            if prob_c >= ML_CUSUM_REGIME_RSJ_MODEL.prob_threshold:
                sig_type_c = "ml_cusum_regime_rsj_long" if is_long_c else "ml_cusum_regime_rsj_short"
                direction_c = "long" if is_long_c else "short"
                tp_mult_c = 1.006 if is_long_c else 0.994
                sl_mult_c = 0.995 if is_long_c else 1.005
                detections.append(
                    AlphaLabDetection(
                        signal_type=sig_type_c,
                        ticker=ticker,
                        direction=direction_c,
                        entry_price=cur.close,
                        target_price=round(cur.close * tp_mult_c, 6),
                        stop_price=round(cur.close * sl_mult_c, 6),
                        confidence_score=round(prob_c, 4),
                        reason_ru=(
                            f"ML-CUSUM (p={prob_c:.2f}, m=0.8): rv_comp={rv_comp:+.2f}, "
                            f"s_RSJ_24={s_rsj_24_c:+.2f}, Kalman z={z_kf:+.2f}, ats_z={ats_z:+.1f}"
                        ),
                    )
                )

        # ml_zkf_sb_rsj_long RETIRED in Iteration 11: live VWAP parity showed
        # ALL -20.2..-22.4 bps (n=168..178), OOS -8.6..-17.6, real sp -22.7..-24.8,
        # 6/6 top tickers negative, and blind SC204d -25.1 bps (failed all Iter 10 filters).
        # SHORT retained: live VWAP ALL +29.1..+33.0, OOS +40.4..+54.4, WR 72-79%, PF 3.5-5.9.
        if zkf_cross and z_kf > 0.0:
            sgn_z = -1.0
            sb_n_s, sb_mm_s, sb_asym_s, sb_disc_s = _compute_bpq_semibetas_series(rets, f_mkt, window=48)
            sb_n_z_48 = _rolling_z_last(sb_n_s, 72)
            sb_mm_z_48 = _rolling_z_last(sb_mm_s, 72)
            s_rsj_24_z = sgn_z * _compute_rsj_last(rets, 24)
            s_sb_asym_z = sgn_z * sb_asym_s[-1]
            s_sb_disc_z = sgn_z * sb_disc_s[-1]
            feats_z = (
                nt_z,
                ats_z,
                sgn_z * z_kf,
                log_vr,
                rv_comp,
                s_rsj_24_z,
                s_sb_asym_z,
                s_sb_disc_z,
                sb_n_z_48,
                sb_mm_z_48,
            )
            prob_z = ML_ZKF_SEMIBETA_MODEL.predict_proba(feats_z)
            if prob_z >= ML_ZKF_SEMIBETA_MODEL.prob_threshold:
                detections.append(
                    AlphaLabDetection(
                        signal_type="ml_zkf_sb_rsj_short",
                        ticker=ticker,
                        direction="short",
                        entry_price=cur.close,
                        target_price=round(cur.close * 0.994, 6),
                        stop_price=round(cur.close * 1.005, 6),
                        confidence_score=round(prob_z, 4),
                        reason_ru=(
                            f"ML-Kalman+BPQ (p={prob_z:.2f}, z_kf≥+2.0 k=6): z_kf={z_kf:+.2f}, "
                            f"β_disc={s_sb_disc_z:+.2f}, β_asym={s_sb_asym_z:+.2f}, "
                            f"β_N_z={sb_n_z_48:+.1f}"
                        ),
                    )
                )
    return detections


def _compute_prior_id_ov_mean(
    main_by_day: dict[str, list[tuple[int, int, TradeBar5m]]],
    today_key: str,
    lookback_days: int,
) -> float | None:
    """Return strictly causal trailing ``lookback_days`` mean ``(intraday - overnight)`` in bps."""
    if lookback_days <= 0:
        return None
    prior_all = [dk for dk in sorted(main_by_day) if dk < today_key and len(main_by_day[dk]) >= 2]
    id_ov_vals: list[float] = []
    for p_idx in range(1, len(prior_all)):
        prev_c_d = main_by_day[prior_all[p_idx - 1]][-1][2].close
        cur_d_bars = main_by_day[prior_all[p_idx]]
        op_d = cur_d_bars[0][2].close
        cp_d = cur_d_bars[-1][2].close
        if prev_c_d > 0.0 and op_d > 0.0 and cp_d > 0.0:
            id_d = (cp_d - op_d) / op_d * 10_000.0
            ov_d = (op_d - prev_c_d) / prev_c_d * 10_000.0
            id_ov_vals.append(id_d - ov_d)
    if len(id_ov_vals) < lookback_days:
        return None
    return sum(id_ov_vals[-lookback_days:]) / lookback_days


def _evaluate_gap_sbn_fade_with_grid(
    bars_by_inst: dict[str, Sequence[TradeBar5m]],
    grid_ctx: tuple[dict[datetime, int], list[float], list[int], dict[str, dict[int, float]]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_gap_bps: float = 80.0,
    max_abs_gap_bps: float = 500.0,
    min_prev_sb_n: float = 0.8,
    min_prev_main_bars: int = 40,
    tug_of_war_days: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 9→13 zero-parameter ``gap_sbn_fade_{long,short}`` across CORE-25 TQBR.

    Fires once per day on the first closed 5m bar in 10:45–10:50 MSK (07:45–07:50 UTC) when:
    - overnight close-to-open-bar gap (prev 18:45 MSK main close -> first today 10:00+ MSK close)
      lies in ``[min_abs_gap_bps, max_abs_gap_bps]`` (500 bps cap filters ex-div jumps);
    - previous main session (10:00–18:45 MSK, ``>=40`` bars) realized BPQ (2022) downside
      semibeta ``beta^N`` against the leave-one-out CORE-25 factor is ``>= min_prev_sb_n``;
    - Iteration 13 Lou–Polk–Skouras (2019) Tug-of-War filter: trailing ``tug_of_war_days``
      (default 5) mean ``(intraday - overnight)`` return opposes the overnight gap
      (``id_ov_5 * gap_bps < 0``).
    Validated on 10.5m CORE-25 (SC204d + FTB131d, VWAP+300s):
    - v2 (``id_ov_5 * gap < 0``): n=104 (56d), ALL +34.8 bps (med +37.0, t=+3.03), TR +30.6 (62),
      OOS +40.9 (42, WR 81.0%, PF 4.25, D=0.26), WF5 5/5, 10/11 mo +, d5/d10/d15 +29.4/+27.1/+27.7,
      2x cost +20.8, MIC35d real sp +30.6 (n=8, sp=5.50bp, WR 87.5%), LOTO min +32.0,
      SC +36.8 (47) / FTB +34.1 (55), LONG +39.9 (39) / SHORT +31.7 (65).
    - Removed half (``id_ov_5 * gap >= 0``, n=98): ALL +0.2 bps (t=+0.01, 2x -13.5, SC -3.3).
    """
    gmap, tot_r, tot_cnt, core_ret_by_inst = grid_ctx
    detections: list[AlphaLabDetection] = []
    for inst in sorted(bars_by_inst):
        if inst not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_main_bars + 2:
            continue
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1045 <= cur_hm <= 1050):
            continue
        today_key = msk.strftime("%Y-%m-%d")

        main_by_day: dict[str, list[tuple[int, int, TradeBar5m]]] = {}
        for idx, b in enumerate(bars):
            bm = b.ts + timedelta(hours=3)
            b_hm = bm.hour * 100 + bm.minute
            if 1000 <= b_hm <= 1845:
                dk = bm.strftime("%Y-%m-%d")
                main_by_day.setdefault(dk, []).append((idx, b_hm, b))

        today_main = main_by_day.get(today_key)
        if not today_main or len(today_main) < 2:
            continue
        first_trigger_hm = next((hm for _, hm, _ in today_main if 1045 <= hm <= 1050), None)
        if first_trigger_hm is None or today_main[-1][2].ts != cur.ts:
            continue
        earlier_triggers = sum(1 for _, hm, _ in today_main if 1045 <= hm <= 1050)
        if earlier_triggers != 1:
            continue

        prev_days = [
            dk for dk in sorted(main_by_day) if dk < today_key and len(main_by_day[dk]) >= min_prev_main_bars
        ]
        if not prev_days:
            continue
        prev_main = main_by_day[prev_days[-1]]
        prev_close = prev_main[-1][2].close
        open_close = today_main[0][2].close
        if prev_close <= 0.0 or open_close <= 0.0:
            continue
        gap_bps = ((open_close - prev_close) / prev_close) * 10_000.0
        if not (min_abs_gap_bps <= abs(gap_bps) <= max_abs_gap_bps):
            continue

        # Lou–Polk–Skouras (2019) Tug-of-War: trailing k prior days mean (id_d - ov_d) must oppose gap.
        id_ov_mean: float | None = None
        if tug_of_war_days > 0:
            id_ov_mean = _compute_prior_id_ov_mean(main_by_day, today_key, tug_of_war_days)
            if id_ov_mean is None or id_ov_mean * gap_bps >= 0.0:
                continue

        core_rmap = core_ret_by_inst.get(inst)
        num_n = 0.0
        den_f2 = 0.0
        for idx, _, b in prev_main:
            if idx <= 0:
                continue
            prev_b_close = bars[idx - 1].close
            if prev_b_close <= 0.0:
                continue
            r_i = math.log(b.close / prev_b_close)
            if r_i > 0.08:
                r_i = 0.08
            elif r_i < -0.08:
                r_i = -0.08
            gi = gmap.get(b.ts)
            if gi is None or tot_cnt[gi] <= 0:
                continue
            if core_rmap is not None:
                own_r = core_rmap.get(gi, 0.0)
                cnt = tot_cnt[gi] - (1 if gi in core_rmap else 0)
                if cnt <= 0:
                    continue
                f_i = (tot_r[gi] - own_r) / cnt
            else:
                f_i = tot_r[gi] / tot_cnt[gi]
            den_f2 += f_i * f_i
            if r_i < 0.0 and f_i < 0.0:
                num_n += r_i * f_i
        if den_f2 <= 1e-9:
            continue
        prev_sb_n = min(max(num_n / den_f2, 0.0), 5.0)
        if prev_sb_n < min_prev_sb_n:
            continue

        rsj24: float | None = None
        if len(bars) >= 25:
            tail = bars[-25:]
            rv_pos = 0.0
            rv_neg = 0.0
            for ti in range(1, len(tail)):
                c0 = tail[ti - 1].close
                c1 = tail[ti].close
                if c0 > 0.0 and c1 > 0.0:
                    lr = math.log(c1 / c0)
                    lr2 = lr * lr
                    if lr > 0.0:
                        rv_pos += lr2
                    elif lr < 0.0:
                        rv_neg += lr2
            rv_tot = rv_pos + rv_neg
            if rv_tot > 1e-12:
                rsj24 = (rv_pos - rv_neg) / rv_tot
        if rsj24 is None:
            size_tag = "rsj24=n/a (size=1.0x)"
            size_bonus = 0.0
        elif rsj24 <= 0.0:
            size_tag = f"rsj24={rsj24:+.2f}≤0 (size=1.4x)"
            size_bonus = 0.05
        else:
            size_tag = f"rsj24={rsj24:+.2f}>0 (size=0.6x)"
            size_bonus = 0.0

        is_long = gap_bps < 0.0
        ticker = inst.split("_", maxsplit=1)[0]
        sig_type = "gap_sbn_fade_long" if is_long else "gap_sbn_fade_short"
        direction = "long" if is_long else "short"
        tp_mult = 1.006 if is_long else 0.994
        sl_mult = 0.995 if is_long else 1.005
        conf = round(
            min(
                0.80,
                0.55
                + 0.15 * min(prev_sb_n - min_prev_sb_n, 1.0)
                + 0.05 * min((abs(gap_bps) - min_abs_gap_bps) / (max_abs_gap_bps - min_abs_gap_bps), 1.0)
                + size_bonus,
            ),
            4,
        )
        lps_note = f", LPS id-ov{tug_of_war_days}={id_ov_mean:+.0f} б.п." if id_ov_mean is not None else ""
        detections.append(
            AlphaLabDetection(
                signal_type=sig_type,
                ticker=ticker,
                direction=direction,
                entry_price=cur.close,
                target_price=round(cur.close * tp_mult, 6),
                stop_price=round(cur.close * sl_mult, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Гэп-фейд × BPQ β_N × LPS (10:45 МСК, 0 весов): гэп {gap_bps:+.0f} б.п., "
                    f"предыдущая β_N={prev_sb_n:.2f} (≥{min_prev_sb_n:.1f}){lps_note}, {size_tag}"
                ),
            )
        )
    return detections


def evaluate_gap_sbn_fade_universe(
    bars_by_inst: dict[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
) -> list[AlphaLabDetection]:
    """Standalone wrapper evaluating ``gap_sbn_fade_{long,short}`` with CORE-25 LOO grid."""
    grid_ctx = _build_loo_market_grid(bars_by_inst)
    if grid_ctx is None:
        return []
    return _evaluate_gap_sbn_fade_with_grid(
        bars_by_inst, grid_ctx, max_entry_spread_bps=max_entry_spread_bps
    )


def evaluate_gap_id_ov10_fade_short_universe(
    bars_by_inst: dict[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_gap_bps: float = 80.0,
    max_gap_bps: float = 500.0,
    lookback_days: int = 10,
    max_id_ov_bps: float = -80.0,
    min_prev_main_bars: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 14 zero-parameter ``gap_id_ov10_fade_short`` across CORE-25 TQBR.

    Fires once per day on the first closed 5m bar in 11:30–11:35 MSK (08:30–08:35 UTC) when:
    - overnight gap up (prev 18:45 MSK close -> first today 10:00+ MSK close) lies in
      ``[min_gap_bps, max_gap_bps]`` (500 bps cap filters ex-div/corporate-action jumps);
    - trailing ``lookback_days`` (default 10) Lou–Polk–Skouras (2019) mean ``(intraday - overnight)``
      return is ``<= max_id_ov_bps`` (default ``-80 bps``: overnight rallies systematically fail
      intraday).
    Validated on 10.5m CORE-25 (SC204d + FTB131d, VWAP+300s, zero trainable weights):
    - n=98 (55d), ALL +43.6 bps (t=+2.12), TR +42.1, OOS +45.8 (WR 67.5%, PF 4.38, D=0.22),
      WF5 5/5, 10/10 mo + net AND 10/10 mo + market-adjusted excess (EXC_g +27.0, EXC_n +13.0),
      2x cost +29.6, LOTO min +39.9, d5/d10/d15 +37.2/+28.1/+26.3, MIC35d +15.7 (n=7),
      SC +58.0 (48) / FTB +45.8 (40), TTL >=Sep 1 +45.5 (39, WR 66.7%).
    - 12/12 k in {7,10,15} x thr in {50,65,80,100} PASS; 8/8 slots 11:00–11:45 MSK PASS;
      vs SAME control (id_ov_10 >= +80): -20.6 ALL / -43.5 OOS (WR 21.7%).
    - 78.6% orthogonal to ``gap_sbn_fade`` v2 (21/98 overlap); ``long`` side omitted (OOS -15.0).
    """
    detections: list[AlphaLabDetection] = []
    for inst in sorted(bars_by_inst):
        if inst not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_main_bars + 2:
            continue
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1130 <= cur_hm <= 1135):
            continue
        today_key = msk.strftime("%Y-%m-%d")

        main_by_day: dict[str, list[tuple[int, int, TradeBar5m]]] = {}
        for idx, b in enumerate(bars):
            bm = b.ts + timedelta(hours=3)
            b_hm = bm.hour * 100 + bm.minute
            if 1000 <= b_hm <= 1845:
                dk = bm.strftime("%Y-%m-%d")
                main_by_day.setdefault(dk, []).append((idx, b_hm, b))

        today_main = main_by_day.get(today_key)
        if not today_main or len(today_main) < 2:
            continue
        first_trigger_hm = next((hm for _, hm, _ in today_main if 1130 <= hm <= 1135), None)
        if first_trigger_hm is None or today_main[-1][2].ts != cur.ts:
            continue
        earlier_triggers = sum(1 for _, hm, _ in today_main if 1130 <= hm <= 1135)
        if earlier_triggers != 1:
            continue

        prev_days = [
            dk for dk in sorted(main_by_day) if dk < today_key and len(main_by_day[dk]) >= min_prev_main_bars
        ]
        if not prev_days:
            continue
        prev_close = main_by_day[prev_days[-1]][-1][2].close
        open_close = today_main[0][2].close
        if prev_close <= 0.0 or open_close <= 0.0:
            continue
        gap_bps = ((open_close - prev_close) / prev_close) * 10_000.0
        if not (min_gap_bps <= gap_bps <= max_gap_bps):
            continue

        id_ov_mean = _compute_prior_id_ov_mean(main_by_day, today_key, lookback_days)
        if id_ov_mean is None or id_ov_mean > max_id_ov_bps:
            continue

        prev_main = main_by_day[prev_days[-1]]
        prev_open = prev_main[0][2].close
        prev_id_bps: float | None = None
        if prev_open > 0.0 and math.isfinite(prev_open):
            cand_id = ((prev_close - prev_open) / prev_open) * 10_000.0
            if math.isfinite(cand_id):
                prev_id_bps = cand_id
        if prev_id_bps is None:
            size_tag = "prev_id=n/a (size=1.0x)"
            size_bonus = 0.0
        elif prev_id_bps > 0.0:
            size_tag = f"prev_id={prev_id_bps:+.0f}бп>0 (size=1.4x)"
            size_bonus = 0.05
        else:
            size_tag = f"prev_id={prev_id_bps:+.0f}бп≤0 (size=0.6x)"
            size_bonus = 0.0

        ticker = inst.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.83,
                0.58
                + 0.12 * min((abs(id_ov_mean) - abs(max_id_ov_bps)) / 120.0, 1.0)
                + 0.08 * min((gap_bps - min_gap_bps) / (max_gap_bps - min_gap_bps), 1.0)
                + size_bonus,
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="gap_id_ov10_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.994, 6),
                stop_price=round(cur.close * 1.005, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Гэп-фейд × LPS {lookback_days}д (11:30 МСК, 0 весов): гэп {gap_bps:+.0f} б.п., "
                    f"id-ov{lookback_days}={id_ov_mean:+.0f} б.п. (≤{max_id_ov_bps:.0f}), {size_tag}"
                ),
            )
        )
    return detections


def _eq_prev_rv_rank20_sizing_tag(
    bars: Sequence[TradeBar5m],
    today_key: str,
    *,
    min_rv_rank20: float = 0.50,
    lookback_days: int = 20,
    min_hist_days: int = 8,
) -> tuple[str, float]:
    """Compute zero-drop Iter 58 ``rv_rank20 >= 0.50`` sizing tag for ``eve_cont_morn_fade``.

    Validated on SC204d + FTB131d (n=168, 127/41): base=+53.89 -> w=+62.15 (delta=+8.26,
    OO_delta=+13.68, P_cl=0.9902, WF3=3/3 [6.21, 9.83, 11.13], SC +7.5 / FTB +8.7,
    TTL(24)=+8.7, EX_JUL n=99 delta=+6.14 P_cl=0.9636, plateau 4/5 [0.42..0.69]);
    CH 5m->1h parity: n=1020 corr=+0.6556 Prec=80.4% Rec=81.2% Acc=77.8%. Zero signals dropped.
    """
    prev_day_hours: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= today_key:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= end_m <= 1140:
            prev_day_hours.setdefault(d_iso, {})[end_m // 60] = float(b.close)
    rvs: list[float] = []
    for d_iso in sorted(prev_day_hours)[-lookback_days:]:
        hmap = prev_day_hours[d_iso]
        hcls = [hmap[h] for h in sorted(hmap) if 10 <= h <= 18 and hmap[h] > 0.0]
        if len(hcls) < 6:
            continue
        rv_sq = sum(math.log(hcls[i] / hcls[i - 1]) ** 2 for i in range(1, len(hcls)))
        rvs.append(math.sqrt(rv_sq) * 10_000.0)
    if len(rvs) < min_hist_days:
        return ("rvrk20=n/a (size=1.0x)", 0.0)
    prev_rv = rvs[-1]
    rv_rank20 = sum(1 for x in rvs if x <= prev_rv) / len(rvs)
    if rv_rank20 >= min_rv_rank20:
        return (f"rvrk20={rv_rank20:.2f}≥{min_rv_rank20:.2f} (size=1.4x)", 0.05)
    return (f"rvrk20={rv_rank20:.2f}<{min_rv_rank20:.2f} (size=0.6x)", 0.0)


def _ng_prev_rsj_dir_sizing_tag(
    bars: Sequence[TradeBar5m],
    today_key: str,
    direction_sign: float,
    *,
    max_prev_rsj_dir: float = -0.15,
) -> tuple[str, float]:
    """Compute zero-drop Iter 58 ``prev_rsj_dir <= -0.15`` sizing tag for ``ng_thu_1730_mom``.

    Validated on 3 full years MOEX NG 2024-2026 (n=88, 27/61): base=+53.34 -> w=+78.96
    (delta=+25.62, hi=+141.6 vs lo=+14.3, OO_delta=+31.62, P_cl=0.9994,
    WF3=3/3 [31.81, 17.76, 27.23], 3/3 yrs+ [+34.1/+16.0/+28.7], TTL(10)=+28.7,
    EX_JUL delta=+27.30 P_cl=0.9988, LONG delta=+34.78 / SHORT delta=+16.76,
    plateau 6/7 [-0.30..-0.05]); CH 5m->10m parity: n=62 corr=+0.7244 Prec=78.9% Acc=80.6%.
    Zero signals dropped.
    """
    prev_10m_by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= today_key:
            continue
        hm = bmsk.hour * 100 + bmsk.minute
        if 1530 <= hm <= 2130:
            slot10 = (bmsk.hour * 60 + bmsk.minute) // 10
            prev_10m_by_day.setdefault(d_iso, {})[slot10] = float(b.close)
    prev_days = sorted(d_iso for d_iso, smap in prev_10m_by_day.items() if len(smap) >= 15)
    if not prev_days:
        return ("prev_rsj_dir=n/a (size=1.0x)", 0.0)
    smap = prev_10m_by_day[prev_days[-1]]
    cls = [smap[k] for k in sorted(smap) if smap[k] > 0.0]
    if len(cls) < 13:
        return ("prev_rsj_dir=n/a (size=1.0x)", 0.0)
    rv_pos = 0.0
    rv_neg = 0.0
    n_ret = 0
    for i in range(1, len(cls)):
        lr = math.log(cls[i] / cls[i - 1])
        lr2 = lr * lr
        n_ret += 1
        if lr > 0.0:
            rv_pos += lr2
        elif lr < 0.0:
            rv_neg += lr2
    rv_tot = rv_pos + rv_neg
    if n_ret < 12 or rv_tot <= 1e-12:
        return ("prev_rsj_dir=n/a (size=1.0x)", 0.0)
    prev_rsj_dir = ((rv_pos - rv_neg) / rv_tot) * direction_sign
    if prev_rsj_dir <= max_prev_rsj_dir:
        return (f"prev_rsj_dir={prev_rsj_dir:+.2f}≤{max_prev_rsj_dir:+.2f} (size=1.4x)", 0.05)
    return (f"prev_rsj_dir={prev_rsj_dir:+.2f}>{max_prev_rsj_dir:+.2f} (size=0.6x)", 0.0)


def evaluate_eve_cont_morn_fade_universe(
    bars_by_inst: dict[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_eve_bps: float = 80.0,
    max_eve_bps: float = 500.0,
    min_morn_bps: float = 50.0,
    max_morn_bps: float = 500.0,
    min_eve_bars: int = 10,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 15 zero-parameter ``eve_cont_morn_fade_{long,short}`` across CORE-25 TQBR.

    Uses the unified live ClickHouse ``features_trade_bar_5m`` cutoff (evening bars with
    window-end ``19:00..23:00 MSK``, matching live ``22:55`` bucket-start cutoff).
    Fires once per day on the first closed 5m bar in ``10:10..10:15 MSK`` (``07:10..07:15 UTC``)
    when:
    - previous trading day's evening return ``18:45 MSK -> 23:00 MSK`` has magnitude in
      ``[min_eve_bps, max_eve_bps]`` (with ``>= min_eve_bars`` evening bars);
    - today's thin morning-session return ``07:00..07:30 MSK -> 10:00..10:10 MSK`` opposes the
      evening move (``eve_bps * morn_bps < 0``) with magnitude in ``[min_morn_bps, max_morn_bps]``.
    Direction follows the evening session (reversion of the thin morning overshoot).

    Validated on 10.5m CORE-25 (SC204d + FTB131d, VWAP+300s, unified ``<=23:00 MSK``, 0 weights):
    - n=170 (57d), ALL +53.0 bps (t=+2.34), TR +35.6, OOS +72.6 (WR 70.0%, PF 4.01, D=0.26),
      WF5 5/5, 9/10 mo +, 2x +39.0, LOTO +45.4, EXC_g +29.2, SC +57.0 (145) / FTB +30.0 (25),
      d5/d10/d15 +42.7/+38.9/+43.4, TTL >=Sep 1 (120m) +32.1 (WR 75.0%, n=24).
    - EX-JULY: n=101, ALL +28.9, OOS +48.2 (WR 75.6%, PF 3.99, WF5 5/5, m=8/9, 2x +14.9).
    - 12/12 2D plateau PASS (both FULL & EX-JULY); 7/7 slots 10:00–10:30 MSK PASS;
      LONG +37.3 (OOS +57.2, EX-J +19.2 PASS) & SHORT +73.9 (OOS +108.6, WR 85.3%);
      SAME_CTRL (eve*morn>0): -18.6 ALL / -32.3 OOS (WR 28.6%, WF5 1/5).
    - 94.7% orthogonal to ``gap_sbn_fade`` v2 + ``gap_id_ov10_fade_short`` (9/170 overlap).
    """
    detections: list[AlphaLabDetection] = []
    for inst in sorted(bars_by_inst):
        if inst not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_eve_bars + 4:
            continue
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1010 <= cur_hm <= 1015):
            continue
        today_key = msk.strftime("%Y-%m-%d")

        main_by_day: dict[str, list[TradeBar5m]] = {}
        eve_by_day: dict[str, list[TradeBar5m]] = {}
        morn_open_by_day: dict[str, TradeBar5m] = {}
        main_open_by_day: dict[str, TradeBar5m] = {}
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        all_days: set[str] = set()
        for b in bars:
            bm = b.ts + timedelta(hours=3)
            dk = bm.strftime("%Y-%m-%d")
            b_hm = bm.hour * 100 + bm.minute
            all_days.add(dk)
            if 1000 <= b_hm <= 1845:
                main_by_day.setdefault(dk, []).append(b)
            if 1900 <= b_hm <= 2300:
                eve_by_day.setdefault(dk, []).append(b)
            if 700 <= b_hm <= 730 and dk not in morn_open_by_day:
                morn_open_by_day[dk] = b
            if 1000 <= b_hm <= 1010 and dk not in main_open_by_day:
                main_open_by_day[dk] = b
            if dk == today_key and 1010 <= b_hm <= 1015:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts

        if today_triggers != 1 or first_trigger_ts != cur.ts:
            continue
        prev_days = [dk for dk in sorted(all_days) if dk < today_key]
        if not prev_days:
            continue
        prev_key = prev_days[-1]
        prev_main = main_by_day.get(prev_key)
        prev_eve = eve_by_day.get(prev_key)
        morn_bar = morn_open_by_day.get(today_key)
        open10_bar = main_open_by_day.get(today_key)
        if (
            not prev_main
            or len(prev_main) < 2
            or not prev_eve
            or len(prev_eve) < min_eve_bars
            or morn_bar is None
            or open10_bar is None
        ):
            continue
        prev_main_c = prev_main[-1].close
        prev_eve_c = prev_eve[-1].close
        if prev_main_c <= 0.0 or prev_eve_c <= 0.0 or morn_bar.close <= 0.0 or open10_bar.close <= 0.0:
            continue
        eve_bps = ((prev_eve_c - prev_main_c) / prev_main_c) * 10_000.0
        morn_bps = ((open10_bar.close - morn_bar.close) / morn_bar.close) * 10_000.0
        if not (min_eve_bps <= abs(eve_bps) <= max_eve_bps):
            continue
        if not (min_morn_bps <= abs(morn_bps) <= max_morn_bps):
            continue
        if eve_bps * morn_bps >= 0.0:
            continue

        ticker = inst.split("_", maxsplit=1)[0]
        size_tag, size_bonus = _eq_prev_rv_rank20_sizing_tag(bars, today_key)
        conf = round(
            min(
                0.85,
                0.58
                + 0.12 * min((abs(eve_bps) - min_eve_bps) / (max_eve_bps - min_eve_bps), 1.0)
                + 0.10 * min((abs(morn_bps) - min_morn_bps) / (max_morn_bps - min_morn_bps), 1.0)
                + size_bonus,
            ),
            4,
        )
        if eve_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="eve_cont_morn_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.006, 6),
                    stop_price=round(cur.close * 0.995, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Продолжение вечера против утреннего отката (10:10 МСК, 0 весов): "
                        f"вечер {eve_bps:+.0f} б.п., утро 07–10 {morn_bps:+.0f} б.п., {size_tag}"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="eve_cont_morn_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.994, 6),
                    stop_price=round(cur.close * 1.005, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Продолжение вечера против утреннего отскока (10:10 МСК, 0 весов): "
                        f"вечер {eve_bps:+.0f} б.п., утро 07–10 {morn_bps:+.0f} б.п., {size_tag}"
                    ),
                )
            )
    return detections


_FUTURES_MONTH_CODES = frozenset("FGHJKMNQUVXZ")


def _is_ng_forts_contract(instrument_id: str) -> bool:
    """Return True when ``instrument_id`` is a monthly MOEX NG FORTS futures contract."""
    u = instrument_id.strip().upper()
    return (
        len(u) == 11
        and u.startswith("NG")
        and u.endswith("_SPBFUT")
        and u[2] in _FUTURES_MONTH_CODES
        and u[3].isdigit()
    )


def evaluate_ng_thu_1730_mom_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 50.0,
    max_abs_pre_bps: float = 800.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 18 zero-parameter ``ng_thu_1730_mom_{long,short}`` on front MOEX NG FORTS.

    Captures the Thursday 16:00 -> 17:30 MSK (90m) pre-report/EIA momentum drift on the single
    most-liquid front ``NG*_SPBFUT`` contract (selected strictly causally by prior completed MSK
    trading day's volume, falling back to cumulative prior bars of today if no prior day exists).
    Fires once per Thursday on the first closed 5m bar in ``17:30..17:35 MSK`` (``14:30..14:35 UTC``)
    when ``min_abs_pre_bps <= |r_1600_1730| <= max_abs_pre_bps``.

    Validated over 3 FULL calendar years (2024-01..2026-12, 837 days, 141 Thursdays; 2024–2025 blind,
    real NG spread p50=2.89..3.21 bps -> ShadowCostModel 11.6 bps round-trip + half-spread):
    - 120m: n=90, ALL +55.6 bps (med +62.6, t=+2.85, Bootstrap P(>0)=0.9982, P(>+12)=0.9881),
      TR +60.5 (54), OOS +48.4 (36, WR 63.9%, PF 1.90, D=0.17), WF5 5/5, 25/35 months +,
      2024 +59.2 / 2025 +62.1 / 2026 +45.9 (EDT +57.9 / EST +52.9),
      d+10m +32.7 / d+20m +25.3, EX-JUL +56.2, drop_top3 +40.8, 30 bps cost +37.2 (WF5 5/5).
    - Weekday placebo (exact same rule): Mon +18.3, Tue -0.2, Wed +1.9, Thu +55.6, Fri -13.0;
      IC(r_pre90, r_120m): Thu +0.316 vs Mon/Tue/Wed/Fri -0.043..+0.122.
    - 2026 cross-commodity Thu control: BM -29.2, GD +11.4, SV -5.4, MX +19.2, NG +52.4.
    - 21/21 pre_m x thr 2D plateau cells PASS; smooth clock curve 17:10–17:40 MSK (all WF5 5/5).
    """
    candidates: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        if not _is_ng_forts_contract(inst):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() != 3:  # Thursday only
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1730 <= cur_hm <= 1735):
            continue
        today_key = msk.strftime("%Y-%m-%d")
        candidates.append((inst.strip().upper(), today_key, bars))

    if not candidates:
        return []

    # Causal front-contract selection: max volume on previous completed MSK trading day (up to 5d lookback).
    best_inst: str | None = None
    best_bars: list[TradeBar5m] | None = None
    best_score: tuple[int, float] = (-1, -1.0)
    for inst_u, today_key, bars in candidates:
        vol_by_day: dict[str, float] = {}
        today_prior_vol = 0.0
        cur_ts = bars[-1].ts
        for b in bars:
            bm = b.ts + timedelta(hours=3)
            dk = bm.strftime("%Y-%m-%d")
            if dk < today_key:
                vol_by_day[dk] = vol_by_day.get(dk, 0.0) + b.sum_qty
            elif dk == today_key and b.ts < cur_ts:
                today_prior_vol += b.sum_qty
        prior_days = sorted(dk for dk, v in vol_by_day.items() if v > 0.0)
        score = (1, vol_by_day[prior_days[-1]]) if prior_days else (0, today_prior_vol)
        if score > best_score:
            best_score = score
            best_inst = inst_u
            best_bars = bars

    if best_inst is None or best_bars is None:
        return []

    cur = best_bars[-1]
    if cur.spread_bps is not None and (
        not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
    ):
        return []
    today_key = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")

    today_triggers = 0
    first_trigger_ts: datetime | None = None
    anchor_bar: TradeBar5m | None = None
    for b in best_bars:
        bm = b.ts + timedelta(hours=3)
        if bm.strftime("%Y-%m-%d") != today_key:
            continue
        b_hm = bm.hour * 100 + bm.minute
        if 1550 <= b_hm <= 1600:
            anchor_bar = b
        if 1730 <= b_hm <= 1735:
            today_triggers += 1
            if first_trigger_ts is None:
                first_trigger_ts = b.ts

    if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None:
        return []
    if anchor_bar.close <= 0.0:
        return []

    pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
    if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
        return []

    ticker = best_inst.split("_", maxsplit=1)[0]
    dir_sign = 1.0 if pre_bps > 0.0 else -1.0
    size_tag, size_bonus = _ng_prev_rsj_dir_sizing_tag(best_bars, today_key, dir_sign)
    conf = round(
        min(0.89, 0.58 + 0.24 * min((abs(pre_bps) - min_abs_pre_bps) / 200.0, 1.0) + size_bonus),
        4,
    )
    if pre_bps > 0.0:
        return [
            AlphaLabDetection(
                signal_type="ng_thu_1730_mom_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.010, 6),
                stop_price=round(cur.close * 0.992, 6),
                confidence_score=conf,
                reason_ru=(
                    f"NG четверг 17:30 МСК (EIA/NYMEX, 0 весов): импульс 16:00→17:30 {pre_bps:+.0f} б.п. "
                    f"(повыш. волатильность газа), {size_tag}"
                ),
            )
        ]
    return [
        AlphaLabDetection(
            signal_type="ng_thu_1730_mom_short",
            ticker=ticker,
            direction="short",
            entry_price=cur.close,
            target_price=round(cur.close * 0.990, 6),
            stop_price=round(cur.close * 1.008, 6),
            confidence_score=conf,
            reason_ru=(
                f"NG четверг 17:30 МСК (EIA/NYMEX, 0 весов): импульс 16:00→17:30 {pre_bps:+.0f} б.п. "
                f"(повыш. волатильность газа), {size_tag}"
            ),
        )
    ]


def _is_mx_forts_contract(instrument_id: str) -> bool:
    """Return True when ``instrument_id`` is a quarterly MOEX MX (IMOEX) FORTS futures contract."""
    u = instrument_id.strip().upper()
    return (
        len(u) == 11
        and u.startswith("MX")
        and u.endswith("_SPBFUT")
        and u[2] in _FUTURES_MONTH_CODES
        and u[3].isdigit()
    )


def evaluate_mx_thu_1630_mom_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 30.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 19 zero-parameter ``mx_thu_1630_mom_{long,short}`` on front MOEX MX FORTS.

    Captures the Thursday 15:30 -> 16:30 MSK (60m) pre-US-open momentum drift on the single
    most-liquid front ``MX*_SPBFUT`` contract (selected strictly causally by prior completed MSK
    trading day's volume, falling back to cumulative prior bars of today if no prior day exists).
    Fires once per Thursday on the first closed 5m bar in ``16:30..16:35 MSK`` (``13:30..13:35 UTC``)
    when ``min_abs_pre_bps <= |r_1530_1630| <= max_abs_pre_bps``.

    Validated over 3 FULL calendar years (2024-01..2026-12, 874 days; 2024–2025 blind,
    real CH live spread MXH7 p50=1.12 bps -> ShadowCostModel 10.6 bps round-trip + half-spread):
    - 120m: n=47 (47d), ALL +20.5 bps (med +8.6, t=+2.51, Bootstrap P(>0)=0.9968, P(>+12)=0.8697),
      TR +22.6, OOS +17.5 (WR 57.9%, PF 2.56, D=0.24), WF5 5/5, 2024 +30.5 / 2025 +16.4 / 2026 +15.3,
      EDT +25.6 / EST +3.7, EX-JUL +13.7, d+10m +20.2, drop_top3 +11.7, MaxDD 133.2 bps.
    - 180m: n=46, ALL +31.3 bps (t=+2.90), TR +36.1, OOS +24.5, WF5 5/5, d+10m +26.3.
    - Weekday placebo (exact same rule): Mon -6.7, Tue -10.3, Wed -0.7, Thu +21.1 (IC=+0.333), Fri +0.2.
    - Cross-asset blind validation (2026 CORE-25 EW cash equities): Thu +19.9 bps (IC=+0.458);
      GZ Thu +28 (IC=+0.42), RI Thu +5 (IC=+0.29).
    - LONG ALL +21.9 (OOS +31.6, WR 80.0%) / SHORT ALL +19.2 (OOS +7.5, WF5 5/5); 10/24 2D plateau PASS.
    """
    candidates: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        if not _is_mx_forts_contract(inst):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() != 3:  # Thursday only
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1630 <= cur_hm <= 1635):
            continue
        today_key = msk.strftime("%Y-%m-%d")
        candidates.append((inst.strip().upper(), today_key, bars))

    if not candidates:
        return []

    best_inst: str | None = None
    best_bars: list[TradeBar5m] | None = None
    best_score: tuple[int, float] = (-1, -1.0)
    for inst_u, today_key, bars in candidates:
        vol_by_day: dict[str, float] = {}
        today_prior_vol = 0.0
        cur_ts = bars[-1].ts
        for b in bars:
            bm = b.ts + timedelta(hours=3)
            dk = bm.strftime("%Y-%m-%d")
            if dk < today_key:
                vol_by_day[dk] = vol_by_day.get(dk, 0.0) + b.sum_qty
            elif dk == today_key and b.ts < cur_ts:
                today_prior_vol += b.sum_qty
        prior_days = sorted(dk for dk, v in vol_by_day.items() if v > 0.0)
        score = (1, vol_by_day[prior_days[-1]]) if prior_days else (0, today_prior_vol)
        if score > best_score:
            best_score = score
            best_inst = inst_u
            best_bars = bars

    if best_inst is None or best_bars is None:
        return []

    cur = best_bars[-1]
    if cur.spread_bps is not None and (
        not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
    ):
        return []
    today_key = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")

    today_triggers = 0
    first_trigger_ts: datetime | None = None
    anchor_bar: TradeBar5m | None = None
    for b in best_bars:
        bm = b.ts + timedelta(hours=3)
        if bm.strftime("%Y-%m-%d") != today_key:
            continue
        b_hm = bm.hour * 100 + bm.minute
        if 1520 <= b_hm <= 1530:
            anchor_bar = b
        if 1630 <= b_hm <= 1635:
            today_triggers += 1
            if first_trigger_ts is None:
                first_trigger_ts = b.ts

    if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None:
        return []
    if anchor_bar.close <= 0.0:
        return []

    pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
    if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
        return []

    rv3_ratio = _compute_prev_rv_k_20_ratio(best_bars, today_key, short_days=3, min_hist_days=15)
    if rv3_ratio is None:
        size_tag = "rv3=n/a (size=1.0x)"
        conf_bonus = 0.0
    elif rv3_ratio >= 1.07:
        size_tag = f"rv3={rv3_ratio:.2f}x≥1.07x (size=1.4x)"
        conf_bonus = 0.06
    else:
        size_tag = f"rv3={rv3_ratio:.2f}x<1.07x (size=0.6x)"
        conf_bonus = 0.0

    ticker = best_inst.split("_", maxsplit=1)[0]
    conf = round(
        min(0.90, 0.58 + 0.24 * min((abs(pre_bps) - min_abs_pre_bps) / 150.0, 1.0) + conf_bonus),
        4,
    )
    if pre_bps > 0.0:
        return [
            AlphaLabDetection(
                signal_type="mx_thu_1630_mom_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.006, 6),
                stop_price=round(cur.close * 0.995, 6),
                confidence_score=conf,
                reason_ru=(
                    f"MX четверг 16:30 МСК (0 весов): импульс 15:30→16:30 {pre_bps:+.0f} б.п., "
                    f"{size_tag} (подтвержд. на CORE-25/GZ)"
                ),
            )
        ]
    return [
        AlphaLabDetection(
            signal_type="mx_thu_1630_mom_short",
            ticker=ticker,
            direction="short",
            entry_price=cur.close,
            target_price=round(cur.close * 0.994, 6),
            stop_price=round(cur.close * 1.005, 6),
            confidence_score=conf,
            reason_ru=(
                f"MX четверг 16:30 МСК (0 весов): импульс 15:30→16:30 {pre_bps:+.0f} б.п., "
                f"{size_tag} (подтвержд. на CORE-25/GZ)"
            ),
        )
    ]


def evaluate_mx_eve_cont_morn_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_eve_bps: float = 40.0,
    min_abs_morn_bps: float = 30.0,
    max_abs_move_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 25 zero-parameter ``mx_eve_cont_morn_fade_{long,short}`` on front MX FORTS.

    Captures continuation of the prior evening session (``18:40/18:45 -> 22:55/23:00 MSK``,
    ``40 <= |r_eve| <= 500 bps``) when the thin pre-open morning session (``09:00 -> 10:00 MSK``,
    ``30 <= |r_morn| <= 500 bps``) pushes in the opposite direction (``r_eve * r_morn < 0``).
    Fires once per day on the first closed 5m bar in ``10:10..10:15 MSK`` (``07:10..07:15 UTC``)
    for the single causally selected front ``MX*_SPBFUT`` contract.

    Validated over 3 calendar years (2024–2026, 540 days with exact 09:00/10:00/10:10/12:10 bars,
    real CH live spread MXH7 p50=1.12 bps -> 10.57 bps cost):
    - 120m: n=34 (34d), ALL +20.6 (med +19.0, t=+1.56), TR +25.5, OOS +13.6 (WR 71.4%, PF 1.79,
      D=0.22), WF5 5/5, 2024 +117.2(1) / 2025 +18.4(21) / 2026 +16.4(12), EX-JUL +20.2,
      d+10m +33.7, d+20m +16.3, 2x cost +10.1 (WF5 5/5), MaxDD 131.4 bp,
      LONG +19.0 (OOS +37.2, WR 75.0%) / SHORT +22.4 (OOS +10.8, WF5 4/5).
    - 180m: n=34, ALL +29.9 (t=+2.05, WF5 5/5); 20/20 2D plateau cells ALL > 0 (17/20 WF5 >= 4/5).
    - Controls: SAME -15.1..-35.4 (WF5 0–1/5), PURE_EVE -7.7, PURE_M900 +6.3,
      non-equity OOU Si/CR/GD/SV -14.2..-16.1 (WF5 0–1/5); RI alone 0/20 PASS.
    - 0% intraday overlap with ``mx_thu_1630_mom`` (10:10–12:10 vs 16:30–18:30 MSK).
    """
    candidates: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        if not _is_mx_forts_contract(inst):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 4:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1010 <= cur_hm <= 1015):
            continue
        candidates.append((inst.strip().upper(), msk.strftime("%Y-%m-%d"), bars))

    if not candidates:
        return []

    best_inst: str | None = None
    best_bars: list[TradeBar5m] | None = None
    best_score: tuple[int, float] = (-1, -1.0)
    for inst_u, today_key, bars in candidates:
        vol_by_day: dict[str, float] = {}
        today_prior_vol = 0.0
        cur_ts = bars[-1].ts
        for b in bars:
            bm = b.ts + timedelta(hours=3)
            dk = bm.strftime("%Y-%m-%d")
            if dk < today_key:
                vol_by_day[dk] = vol_by_day.get(dk, 0.0) + b.sum_qty
            elif dk == today_key and b.ts < cur_ts:
                today_prior_vol += b.sum_qty
        prior_days = sorted(dk for dk, v in vol_by_day.items() if v > 0.0)
        score = (1, vol_by_day[prior_days[-1]]) if prior_days else (0, today_prior_vol)
        if score > best_score:
            best_score = score
            best_inst = inst_u
            best_bars = bars

    if best_inst is None or best_bars is None:
        return []

    cur = best_bars[-1]
    if cur.spread_bps is not None and (
        not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
    ):
        return []
    today_date = (cur.ts + timedelta(hours=3)).date()
    today_key = today_date.isoformat()

    prev_days = sorted(
        {
            (b.ts + timedelta(hours=3)).date()
            for b in best_bars
            if (b.ts + timedelta(hours=3)).date() < today_date
        }
    )
    if not prev_days:
        return []
    prev_date = prev_days[-1]
    if (today_date - prev_date).days > 4:
        return []
    prev_key = prev_date.isoformat()

    eve_start: TradeBar5m | None = None
    eve_end: TradeBar5m | None = None
    morn_start: TradeBar5m | None = None
    morn_end_pre: TradeBar5m | None = None
    morn_end_post: TradeBar5m | None = None
    today_triggers = 0
    first_trigger_ts: datetime | None = None
    for b in best_bars:
        bm = b.ts + timedelta(hours=3)
        dk = bm.strftime("%Y-%m-%d")
        hm = bm.hour * 100 + bm.minute
        if dk == prev_key:
            if 1835 <= hm <= 1850:
                eve_start = b
            if 2245 <= hm <= 2300:
                eve_end = b
        elif dk == today_key:
            if 900 <= hm <= 910 and morn_start is None:
                morn_start = b
            if 955 <= hm <= 1000:
                morn_end_pre = b
            elif 1000 < hm <= 1005 and morn_end_post is None:
                morn_end_post = b
            if 1010 <= hm <= 1015:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts

    morn_end = morn_end_pre or morn_end_post
    if (
        today_triggers != 1
        or first_trigger_ts != cur.ts
        or eve_start is None
        or eve_end is None
        or morn_start is None
        or morn_end is None
    ):
        return []
    if min(eve_start.close, eve_end.close, morn_start.close, morn_end.close) <= 0.0:
        return []

    eve_bps = (eve_end.close / eve_start.close - 1.0) * 10_000.0
    morn_bps = (morn_end.close / morn_start.close - 1.0) * 10_000.0
    if not (math.isfinite(eve_bps) and math.isfinite(morn_bps)):
        return []
    if not (min_abs_eve_bps <= abs(eve_bps) <= max_abs_move_bps):
        return []
    if not (min_abs_morn_bps <= abs(morn_bps) <= max_abs_move_bps):
        return []
    if eve_bps * morn_bps >= 0.0:
        return []

    ticker = best_inst.split("_", maxsplit=1)[0]
    strength = min((abs(eve_bps) - min_abs_eve_bps) / 120.0, 1.0)
    conf = round(min(0.86, 0.60 + 0.24 * max(0.0, strength)), 4)
    if eve_bps > 0.0:
        return [
            AlphaLabDetection(
                signal_type="mx_eve_cont_morn_fade_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.006, 6),
                stop_price=round(cur.close * 0.995, 6),
                confidence_score=conf,
                reason_ru=(
                    f"MX 10:10 МСК (0 весов): вечер {eve_bps:+.0f} б.п. против утра 09:00→10:00 "
                    f"{morn_bps:+.0f} б.п. — продолжение вверх"
                ),
            )
        ]
    return [
        AlphaLabDetection(
            signal_type="mx_eve_cont_morn_fade_short",
            ticker=ticker,
            direction="short",
            entry_price=cur.close,
            target_price=round(cur.close * 0.994, 6),
            stop_price=round(cur.close * 1.005, 6),
            confidence_score=conf,
            reason_ru=(
                f"MX 10:10 МСК (0 весов): вечер {eve_bps:+.0f} б.п. против утра 09:00→10:00 "
                f"{morn_bps:+.0f} б.п. — продолжение вниз"
            ),
        )
    ]


def evaluate_mx_ri_fri_1730_mom_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 40.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 26 zero-parameter ``mx_ri_fri_1730_mom_{long,short}`` on front MX/RI FORTS.

    Captures Friday 17:00 -> 17:30 MSK (30m) institutional closing momentum continuation on the
    causal front ``MX*_SPBFUT`` and ``RI*_SPBFUT`` contracts, strictly excluding CBR key-rate
    decision Fridays (``cbr_key_rate_dates``) so overlap with ``cbr_presser_1600_mom`` is 0%.
    Fires once per non-CBR Friday on the first closed 5m bar in ``17:30..17:35 MSK`` when
    ``min_abs_pre_bps <= |r_1700_1730| <= max_abs_pre_bps``.

    Validated over 3 FULL calendar years (2024-01..2026-12; real spreads MXH7 1.12 bp / RIH7 1.22 bp
    -> ShadowCostModel 10.57..10.61 bps round-trip + half-spread):
    - EX-CBR 30m (18:00 MSK, primary gate): n=38 (24d), ALL +17.0 bps (med +14.0, t=+2.40, tcl=+1.85),
      TR +8.3, OOS +28.9 (WR 81.2%, PF 5.71, D=0.39), WF5 4/5, 2024 +1.9 / 2025 +10.7 / 2026 +28.9,
      EDT +21.3 / EST +8.7, EX-JUL +11.1, d+10m +24.0, DAY +15.24 (P(>0)=0.9748);
      MX +16.0 (OOS +31.8 WR 83.3%) / RI +17.5 (OOS +27.1 WR 80.0%); 5/18 plateau PASS (t=30..45).
    - EX-CBR 60m (18:30 MSK): n=38, ALL +24.5, TR +26.1, OOS +22.3 (WR 56.2%, PF 2.34), WF5 4/5,
      2x cost +13.9 (D=0.63 > 0.55 on 60m only).
    - All Fridays 60m (incl. CBR): n=47 (30d), ALL +27.0 (t=+3.06, tcl=+2.21), OOS +29.6 (WR 57.9%,
      PF 3.00, D=0.46), WF5 5/5, 2x +16.4, LODO min +19.8, DAY +23.39 (P(>0)=0.9933).
    - Controls (17:00->17:30->18:30 t=40): Mon-Thu placebo -1.9 (n=158, WF5 2/5), FADE -48.1 (WF5 0/5),
      OOU Si/CR/GD/SV -10.4 (WF5 0/5), US Open 09:30 ET +15.1 (2026 -1.8); independent CORE-10 stocks
      confirm Friday uniqueness (FRI +7.2 OOS +13.7 WF5 4/5 vs Mon-Thu -11.8..+0.1).
    - Honest caveats: small EX-CBR day count (24d), softer LONG (+7.3) vs SHORT (+24.8), EX-CBR 30m 2x
      is +6.4 bp and drop_top2d is +7.7 bp; stays strictly in SHADOW (live guard 0/5).
    """
    by_root: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {"MX": [], "RI": []}
    si_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() < 5 and _is_cbr_forts_root(inst_u, "SI"):
            si_groups.append((inst_u, msk.strftime("%Y-%m-%d"), bars))
            continue
        matched_root = next((rt for rt in ("MX", "RI") if _is_cbr_forts_root(inst_u, rt)), None)
        if matched_root is None:
            continue
        if msk.weekday() != 4:  # Friday only
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1730 <= cur_hm <= 1735):
            continue
        today_key = msk.strftime("%Y-%m-%d")
        if today_key in cbr_key_rate_dates:
            continue
        by_root[matched_root].append((inst_u, today_key, bars))

    si_picked = _select_front_forts_contract(si_groups) if si_groups else None
    si_bars = si_picked[1] if si_picked is not None else None

    detections: list[AlphaLabDetection] = []
    for root in ("MX", "RI"):
        picked = _select_front_forts_contract(by_root[root])
        if picked is None:
            continue
        best_inst, best_bars = picked
        cur = best_bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_key = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")

        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in best_bars:
            bm = b.ts + timedelta(hours=3)
            if bm.strftime("%Y-%m-%d") != today_key:
                continue
            b_hm = bm.hour * 100 + bm.minute
            if 1650 <= b_hm <= 1700:
                anchor_bar = b
            if 1730 <= b_hm <= 1735:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts

        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue

        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue

        ticker = best_inst.split("_", maxsplit=1)[0]
        base_conf = min(0.84, 0.58 + 0.24 * min((abs(pre_bps) - min_abs_pre_bps) / 140.0, 1.0))
        # Iteration 71 zero-drop sizing (repaired 1m n=34, miss_1m=0, no drops):
        # si_xd3_d = sgn(pre) * (ret_3d[root] - ret_3d[Si]) >= +300.0 bps -> size=1.4x (+0.05 conf),
        # else size=0.6x (-0.04 conf), fallback 1.0x when Si history unavailable.
        # h30: 13/21 hi=+45.9 lo=-0.8 d=+9.74 P_cl=0.9996 d10=+6.7 WF3=[5.6,6.2,9.6],
        # plateau 200..400 (+6.54/+9.74/+10.46), caveat: 2024 had only 2 trades (0 hi-trades).
        # CH 5m->10m parity: n=116 corr=+0.9632 Prec=92.3% Rec=92.3% Acc=98.3%.
        si_note = ""
        conf_f = base_conf
        if si_bars is not None:
            r3_root = _compute_causal_ret_3d_bps(best_bars, today_key, min_prev_bars_per_day=12)
            r3_si = _compute_causal_ret_3d_bps(si_bars, today_key, min_prev_bars_per_day=12)
            if r3_root is not None and r3_si is not None:
                sgn = 1.0 if pre_bps > 0.0 else -1.0
                si_xd3_d = sgn * (r3_root - r3_si)
                if math.isfinite(si_xd3_d):
                    if si_xd3_d >= 300.0:
                        conf_f = min(0.95, base_conf + 0.05)
                        si_note = f", si_xd3_d={si_xd3_d:+.0f}бп≥300 (size=1.4x)"
                    else:
                        conf_f = max(0.35, base_conf - 0.04)
                        si_note = f", si_xd3_d={si_xd3_d:+.0f}бп<300 (size=0.6x)"
        conf = round(conf_f, 4)
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="mx_ri_fri_1730_mom_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.005, 6),
                    stop_price=round(cur.close * 0.995, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"{root} пятница 17:30 МСК (0 весов, не-ЦБ): импульс 17:00→17:30 "
                        f"{pre_bps:+.0f} б.п.{si_note} — продолжение к закрытию"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="mx_ri_fri_1730_mom_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.995, 6),
                    stop_price=round(cur.close * 1.005, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"{root} пятница 17:30 МСК (0 весов, не-ЦБ): импульс 17:00→17:30 "
                        f"{pre_bps:+.0f} б.п.{si_note} — продолжение к закрытию"
                    ),
                )
            )
    return detections


def _is_last_k_weekdays_of_month(d: date, k: int = 4) -> bool:
    """Return True when ``d`` falls within the last ``k`` Mon-Fri weekdays of its calendar month."""
    if d.weekday() >= 5:
        return False
    last_dom = calendar.monthrange(d.year, d.month)[1]
    remaining = sum(
        1 for day in range(d.day, last_dom + 1) if date(d.year, d.month, day).weekday() < 5
    )
    return remaining <= k


def evaluate_mx_ri_monthend_1700_mom_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    last_k_weekdays: int = 4,
    min_abs_pre_bps: float = 50.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 27 zero-parameter ``mx_ri_monthend_1700_mom_{long,short}`` on front MX/RI.

    Captures end-of-month institutional rebalancing momentum continuation (``16:00 -> 17:00 MSK``)
    on the causal front ``MX*_SPBFUT`` and ``RI*_SPBFUT`` contracts during the last 4 weekdays
    of each calendar month (zero hardcoded dates, zero trained weights). Fires once per day on
    the first closed 5m bar in ``17:00..17:05 MSK`` when
    ``min_abs_pre_bps <= |r_1600_1700| <= max_abs_pre_bps``.

    Validated over 35 complete calendar months (2024-01..2026-11; real spreads MXH7 1.12 bp /
    RIH7 1.22 bp -> ShadowCostModel 10.57..10.61 bps round-trip + half-spread):
    - 90m (18:30 MSK): n=49 (31d), ALL +23.4 (med +8.8, t=+2.13, tcl=+1.92), TR +18.8, OOS +30.0
      (WR 65.0%, PF 3.06, D=0.33), WF5 4/5, 2024 +18.8 / 2025 +26.7 / 2026 +23.0, EX-JUL +23.9,
      d+10m +32.1, 2x cost +12.8 (OOS +19.4, WF5 4/5 PASS), DAY +25.27 (P>12=0.843),
      drop2d +15.64, drop3d +11.08, LODO_min +20.54; EX-THU +26.8 (t=+2.21, OOS +31.9, P>12=0.911),
      EX-FRI +18.0 (OOS +30.9, WF5 4/5); MX +15.5 / RI +28.8.
    - 100m (18:40 MSK): ALL +24.8 (t=+2.45, tcl=+2.25), OOS +30.3 (WR 60.0%, PF 3.43, D=0.27),
      WF5 4/5, 2024 +23.4 / 2025 +27.0 / 2026 +23.7, P>12=0.904.
    - Native horizons: 60m (18:00) ALL +12.3 (TR +9.7, OOS +16.1, WR 65.0%, PF 1.90, 3/3 yrs +);
      120m (19:00, 2026 only) n=20, ALL +19.9 (WF5 4/5, DAY +22.94).
    - Controls (90m t=50): non-ME MX+RI placebo -11.6 (n=201, t=-2.46, OOS -21.9, WF5 1/5),
      OOU Si/CR/GD/SV -20.3 (WF5 0/5); independent CORE-10 stocks +0.8 vs non-ME -16.9 (WF5 0/5).
    - Honest caveat: SHORT (+45.6, t=+4.21, OOS +63.2, WR 90%, WF5 5/5) is much stronger than
      LONG (+3.7, OOS +13.2, WF5 2/5); stays strictly in SHADOW (live guard 0/5).
    """
    by_root: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {"MX": [], "RI": []}
    for inst in sorted(bars_by_inst):
        matched_root = next((rt for rt in ("MX", "RI") if _is_cbr_forts_root(inst, rt)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if not _is_last_k_weekdays_of_month(msk.date(), k=last_k_weekdays):
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1700 <= cur_hm <= 1705):
            continue
        today_key = msk.strftime("%Y-%m-%d")
        by_root[matched_root].append((inst.strip().upper(), today_key, bars))

    detections: list[AlphaLabDetection] = []
    for root in ("MX", "RI"):
        picked = _select_front_forts_contract(by_root[root])
        if picked is None:
            continue
        best_inst, best_bars = picked
        cur = best_bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_key = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")

        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in best_bars:
            bm = b.ts + timedelta(hours=3)
            if bm.strftime("%Y-%m-%d") != today_key:
                continue
            b_hm = bm.hour * 100 + bm.minute
            if 1550 <= b_hm <= 1600:
                anchor_bar = b
            if 1700 <= b_hm <= 1705:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts

        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue

        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue

        ticker = best_inst.split("_", maxsplit=1)[0]
        conf = round(
            min(0.84, 0.58 + 0.24 * min((abs(pre_bps) - min_abs_pre_bps) / 140.0, 1.0)),
            4,
        )
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="mx_ri_monthend_1700_mom_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.006, 6),
                    stop_price=round(cur.close * 0.995, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"{root} конец месяца 17:00 МСК (0 весов): импульс ребалансировки "
                        f"16:00→17:00 {pre_bps:+.0f} б.п. — продолжение к закрытию"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="mx_ri_monthend_1700_mom_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.994, 6),
                    stop_price=round(cur.close * 1.005, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"{root} конец месяца 17:00 МСК (0 весов): импульс ребалансировки "
                        f"16:00→17:00 {pre_bps:+.0f} б.п. — продолжение к закрытию"
                    ),
                )
            )
    return detections


ALPHA_LAB_CBR_EQ6_TQBR: frozenset[str] = frozenset(
    {"SBER_TQBR", "GAZP_TQBR", "LKOH_TQBR", "VTBR_TQBR"}
)
ALPHA_LAB_CBR_FUT_ROOTS: frozenset[str] = frozenset({"MX", "RI"})


def _is_cbr_forts_root(inst: str, root: str) -> bool:
    u = (inst or "").strip().upper()
    if not u.endswith("_SPBFUT"):
        return False
    head = u.split("_", maxsplit=1)[0]
    return len(head) == len(root) + 2 and head.startswith(root) and head[-2] in "HMUZ" and head[-1].isdigit()


def _select_front_forts_contract(
    candidates: Sequence[tuple[str, str, list[TradeBar5m]]],
) -> tuple[str, list[TradeBar5m]] | None:
    best_inst: str | None = None
    best_bars: list[TradeBar5m] | None = None
    best_score: tuple[int, float] = (-1, -1.0)
    for inst_u, today_key, bars in candidates:
        vol_by_day: dict[str, float] = {}
        today_prior_vol = 0.0
        cur_ts = bars[-1].ts
        for b in bars:
            bm = b.ts + timedelta(hours=3)
            dk = bm.strftime("%Y-%m-%d")
            if dk < today_key:
                vol_by_day[dk] = vol_by_day.get(dk, 0.0) + b.sum_qty
            elif dk == today_key and b.ts < cur_ts:
                today_prior_vol += b.sum_qty
        prior_days = sorted(dk for dk, v in vol_by_day.items() if v > 0.0)
        score = (1, vol_by_day[prior_days[-1]]) if prior_days else (0, today_prior_vol)
        if score > best_score:
            best_score = score
            best_inst = inst_u
            best_bars = bars
    if best_inst is None or best_bars is None:
        return None
    return best_inst, best_bars


def evaluate_cbr_presser_1600_mom_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str],
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 30.0,
    max_abs_pre_bps: float = 1000.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 20 zero-weight ``cbr_presser_1600_mom_{long,short}`` (EQ6).

    Captures the Bank of Russia key-rate Friday Governor press-conference (15:00 MSK)
    continuation drift from ``15:00 -> 16:00 MSK`` into ``16:00 -> 18:00 MSK`` across
    domestic rate-sensitive equity index futures (front ``MX``/``RI``) and blue chips
    (``SBER``, ``GAZP``, ``LKOH``, ``VTBR``). Zero hardcoded dates in ``domain/``.

    Validated across 3 full years (2024–2026, all 24 official cbr.ru dates):
    - EQ6 (c=10.6–14 bp): n=85 (20d), ALL +51.1 (med +47.4, tcl=+3.25), TR +67.3,
      OOS +26.9 (WR 58.8%, PF 3.31, D=0.55), WF5 4/5, 24:+94.7/25:+40.5/26:+30.6,
      day-avg +44.2 (P(>0)=0.9998, P(>+12)=0.9944, drop_top2d=+32.7),
      2x cost +38.3, d+10m +40.2, d+20m +36.7, EX-JUL +45.7, LOTO min=+48.9.
    - Placebos: non-CBR Friday MX+RI -26.8 (WF5 0/5), GD -10.0 (IC=+0.042),
      Si -9.7 (IC=-0.024), CR +7.8 (IC=+0.104).
    """
    if not cbr_key_rate_dates:
        return []

    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    eq_targets: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_CBR_FUT_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        is_eq = inst_u in ALPHA_LAB_CBR_EQ6_TQBR
        if matched_root is None and not is_eq:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() != 4:  # Friday only
            continue
        today_key = msk.strftime("%Y-%m-%d")
        if today_key not in cbr_key_rate_dates:
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1600 <= cur_hm <= 1605):
            continue
        if matched_root is not None:
            fut_groups.setdefault(matched_root, []).append((inst_u, today_key, bars))
        else:
            eq_targets.append((inst_u, today_key, bars))

    selected: list[tuple[str, str, list[TradeBar5m]]] = list(eq_targets)
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is not None:
            p_inst, p_bars = picked
            p_day = (p_bars[-1].ts + timedelta(hours=3)).strftime("%Y-%m-%d")
            selected.append((p_inst, p_day, p_bars))

    detections: list[AlphaLabDetection] = []
    for inst_u, today_key, bars in selected:
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bm = b.ts + timedelta(hours=3)
            if bm.strftime("%Y-%m-%d") != today_key:
                continue
            b_hm = bm.hour * 100 + bm.minute
            if 1450 <= b_hm <= 1500:
                anchor_bar = b
            if 1600 <= b_hm <= 1605:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None:
            continue
        if anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.88, 0.60 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 180.0, 1.0)),
            4,
        )
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="cbr_presser_1600_mom_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Пресс-конференция ЦБ РФ 16:00 МСК (0 весов): "
                        f"импульс 15:00→16:00 {pre_bps:+.0f} б.п., продолжение до 18:00"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="cbr_presser_1600_mom_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Пресс-конференция ЦБ РФ 16:00 МСК (0 весов): "
                        f"импульс 15:00→16:00 {pre_bps:+.0f} б.п., продолжение до 18:00"
                    ),
                )
            )
    return detections


# Iteration 21 Track ②+⑦: liquid MOEX FORTS roots sensitive to US BLS CPI (08:30 ET).
ALPHA_LAB_CPI_FUT_ROOTS: frozenset[str] = frozenset({"GD", "SV", "MX", "RI", "SI", "CR"})


def _is_us_edt_date(day_utc: date) -> bool:
    """Return True when ``day_utc`` falls inside US Daylight Saving Time (no tzdata needed).

    Follows the post-2007 Energy Policy Act rule: 2nd Sunday of March through
    the day before the 1st Sunday of November (transitions at 02:00 ET).
    """
    mar_first_sun = 1 + (6 - date(day_utc.year, 3, 1).weekday()) % 7
    dst_start = date(day_utc.year, 3, mar_first_sun + 7)
    nov_first_sun = 1 + (6 - date(day_utc.year, 11, 1).weekday()) % 7
    dst_end = date(day_utc.year, 11, nov_first_sun)
    return dst_start <= day_utc < dst_end


def evaluate_cpi_0830et_pre60_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cpi_release_dates: frozenset[str],
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 30.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 21 zero-weight ``cpi_0830et_pre60_fade_{long,short}`` (ALL6 FORTS).

    Fades the pre-release 60-minute drift (``07:30 -> 08:30 ET`` = ``14:30->15:30 EDT``
    or ``15:30->16:30 EST`` MSK) at the exact official US BLS CPI release timestamp
    (``08:30 ET``) across front ``GD``, ``SV``, ``MX``, ``RI``, ``Si``, ``CR`` contracts.
    Zero hardcoded dates in ``domain/`` (dates supplied via ``MacroEventCalendar``).

    Validated across 3 full years (2024–2026, official BLS dates incl. 2026-10-14):
    - ALL6 ``p60 t30 h120`` (c=10 bp): n=41 (20d), ALL +31.7 (med +19.4, t=+2.44, tcl=+2.45),
      TR +19.0, OOS +49.7 (WR 64.7%, PF 3.79, D=0.39), WF5 4/5, m=15/20,
      24:+34.6/25:+13.5/26:+40.8, EDT +27.4/EST +40.0, EX-JUL +31.7, 2x(20bp) +21.7,
      d+10m +14.8, d+20m +9.4, LOTO min +23.9, 6/6 roots positive,
      day-avg +30.5 (wr=75.0%, P(>0)=0.9946, P(>+12)=0.9378, drop2d=+20.0).
    - At h=180m: ALL +52.4 (tcl=+3.72), OOS +61.3, WF5 5/5, P(>+12)=0.9993.
    - Release-clock spike (t20): 08:10 +7.3 -> 08:20 +15.5 -> 08:30 +23.8 -> 08:40 -1.4 -> 08:50 -10.3.
    - Placebo non-macro Tue–Thu FADE: -11.8 (WF5 0/5); CPI CONT control: -43.8 (WF5 0/5).
    """
    if not cpi_release_dates:
        return []

    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_CPI_FUT_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        et = cur.ts + timedelta(hours=et_off)
        day_et = et.strftime("%Y-%m-%d")
        if day_et not in cpi_release_dates:
            continue
        cur_et_hm = et.hour * 100 + et.minute
        if not (830 <= cur_et_hm <= 835):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_et, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        day_et = (cur.ts + timedelta(hours=et_off)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            b_et_off = -4 if _is_us_edt_date(b.ts.date()) else -5
            bet = b.ts + timedelta(hours=b_et_off)
            if bet.strftime("%Y-%m-%d") != day_et:
                continue
            b_hm = bet.hour * 100 + bet.minute
            if 720 <= b_hm <= 730:
                anchor_bar = b
            if 830 <= b_hm <= 835:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None:
            continue
        if anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.88, 0.60 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 120.0, 1.0)),
            4,
        )
        # Fade the pre-CPI 60m drift (positive pre_bps -> short, negative pre_bps -> long).
        if pre_bps < 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="cpi_0830et_pre60_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.007, 6),
                    stop_price=round(cur.close * 0.995, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"CPI США 08:30 ET (0 весов, ALL6): предрелизный дрифт 60м "
                        f"{pre_bps:+.0f} б.п. — контртрендовый откат вверх"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="cpi_0830et_pre60_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.993, 6),
                    stop_price=round(cur.close * 1.005, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"CPI США 08:30 ET (0 весов, ALL6): предрелизный дрифт 60м "
                        f"{pre_bps:+.0f} б.п. — контртрендовый откат вниз"
                    ),
                )
            )
    return detections


# Iteration 28 Track ②+⑦: liquid FORTS roots for NY Fed Empire State Mfg & BLS NFP post-drift.
ALPHA_LAB_EMPIRE_FUT_ROOTS: frozenset[str] = frozenset({"GD", "SV", "MX", "RI"})
ALPHA_LAB_NFP_METALS_ROOTS: frozenset[str] = frozenset({"GD", "SV"})


def evaluate_empire_0830et_pre30_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    us_empire_release_dates: frozenset[str],
    uk_cpi_release_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 20.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 28 zero-weight ``empire_0830et_pre30_fade_{long,short}`` (NOFX4 FORTS).

    Fades the pre-release 30-minute drift (``08:00 -> 08:30 ET`` = ``15:00->15:30 EDT`` or
    ``16:00->16:30 EST`` MSK) at the NY Fed Empire State Manufacturing Survey release (``08:30 ET``)
    across causal front ``MX``, ``RI``, ``GD``, and ``SV`` contracts (zero hardcoded dates in
    ``domain/``, supplied via ``MacroEventCalendar``). Skips dates colliding with ONS UK CPI.

    Validated across 3 full years (2024–2026, 36 NY Fed dates, 0 US CPI overlap, ex-UK-CPI):
    - NOFX4 ``p30 t20 h120`` (real spreads 10.14..11.16 bp): n=47 (29d), ALL +22.4 (med +34.5,
      t=+2.59, tcl=+2.02), TR +23.1, OOS +21.2 (WR 68.4%, PF 2.17, D=0.32), WF5 4/5, m=22/29
      (75.9%), 24:+15.7 / 25:+26.9 / 26:+23.7, EDT +23.1 / EST +19.4, EX-JUL +21.1, d+10m +22.8,
      2x cost +11.85 (WF5 4/5), drop2d +14.42, LODO_min +18.86, LOTO_min +18.43,
      DAY +23.54 (P>0=0.980, P>+12=0.844), 4/4 roots positive (MX +37.7, SV +23.5, RI +14.7,
      GD +12.3); pure ex-Philly ex-UK-CPI PASS (+16.2, OOS +16.4, WF5 4/5).
    - Non-macro 08:30 ET placebos: -13.7 / -14.5 / +0.1; CONT control: -35.9 (WF5 0/5).
    """
    if not us_empire_release_dates:
        return []

    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_EMPIRE_FUT_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        et = cur.ts + timedelta(hours=et_off)
        day_et = et.strftime("%Y-%m-%d")
        if day_et not in us_empire_release_dates or day_et in uk_cpi_release_dates:
            continue
        cur_et_hm = et.hour * 100 + et.minute
        if not (830 <= cur_et_hm <= 835):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_et, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        day_et = (cur.ts + timedelta(hours=et_off)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            b_et_off = -4 if _is_us_edt_date(b.ts.date()) else -5
            bet = b.ts + timedelta(hours=b_et_off)
            if bet.strftime("%Y-%m-%d") != day_et:
                continue
            b_hm = bet.hour * 100 + bet.minute
            if 750 <= b_hm <= 800:
                anchor_bar = b
            if 830 <= b_hm <= 835:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.86, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        if pre_bps < 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="empire_0830et_pre30_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.006, 6),
                    stop_price=round(cur.close * 0.995, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Empire State Mfg 08:30 ET (0 весов, NOFX4): предрелизный дрифт 30м "
                        f"{pre_bps:+.0f} б.п. — контртрендовый откат вверх"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="empire_0830et_pre30_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.994, 6),
                    stop_price=round(cur.close * 1.005, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Empire State Mfg 08:30 ET (0 весов, NOFX4): предрелизный дрифт 30м "
                        f"{pre_bps:+.0f} б.п. — контртрендовый откат вниз"
                    ),
                )
            )
    return detections


def evaluate_nfp_gdsv_1700_mom_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    us_nfp_release_dates: frozenset[str],
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 40.0,
    max_abs_pre_bps: float = 600.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 28 zero-weight ``nfp_gdsv_1700_mom_{long,short}`` (GD/SV FORTS).

    Continues the ``16:00 -> 17:00 MSK`` post-release precious-metals drift on official US BLS
    Employment Situation (NFP) release days across causal front ``GD`` and ``SV`` contracts
    (zero hardcoded dates in ``domain/``, supplied via ``MacroEventCalendar``).

    Validated across 3 full years (2024–2026, 35 BLS NFP dates excl. shutdown-delayed 2025-10-03):
    - 90m (18:30 MSK): n=29 (21d), ALL +31.8 (t=+2.05, tcl=+2.40), TR +30.1, OOS +34.0
      (WR 75.0%, PF 2.62, D=0.27), WF5 5/5, 24:+32.9 / 25:+19.8 / 26:+33.9, EDT +30.2 / EST +36.0,
      EX-JUL +45.4, d+10m +40.9, d+20m +28.5, 2x cost +21.3 (WF5 5/5), drop2d +30.9,
      LODO_min +25.4, DAY +46.42 (P>0=0.9926, P>+12=0.9638); 5/5 clock neighbors PASS.
    - Native 60m (18:00 MSK): ALL +22.6 (tcl=+1.75), TR +24.2, OOS +20.4 (WR 66.7%, PF 2.27),
      WF5 5/5, 3/3 yrs +22.1/+29.5/+20.2, DAY +32.76 (P>+12=0.873).
    - Controls: FADE -41.7 (WF5 0/5); non-NFP Fridays +7.6 (d20=-4.2, drop2d=-1.5).
    - Honest caveat: SV drives the 3-yr t40 average (SV +51.4 vs GD -1.2; at t30 GD +5.2 / t50 +21.5;
      TTL Sep–Dec 2026 GD 3/3 positive); strictly SHADOW (live guard 0/5).
    """
    if not us_nfp_release_dates:
        return []

    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_NFP_METALS_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk not in us_nfp_release_dates:
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1700 <= cur_hm <= 1705):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_msk, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bm = b.ts + timedelta(hours=3)
            if bm.strftime("%Y-%m-%d") != day_msk:
                continue
            b_hm = bm.hour * 100 + bm.minute
            if 1550 <= b_hm <= 1600:
                anchor_bar = b
            if 1700 <= b_hm <= 1705:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.86, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 140.0, 1.0)),
            4,
        )
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="nfp_gdsv_1700_mom_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"NFP США {root} 17:00 МСК (0 весов): пост-релизный импульс "
                        f"16:00→17:00 {pre_bps:+.0f} б.п. — продолжение в металлах"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="nfp_gdsv_1700_mom_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"NFP США {root} 17:00 МСК (0 весов): пост-релизный импульс "
                        f"16:00→17:00 {pre_bps:+.0f} б.п. — продолжение в металлах"
                    ),
                )
            )
    return detections


def evaluate_boc_1010et_pre40_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    boc_rate_decision_dates: frozenset[str],
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 40.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 29 zero-weight ``boc_1010et_pre40_fade_{long,short}`` (ALL6 FORTS).

    Fades the ``09:30 -> 10:10 ET`` move (25 min after the ``09:45 ET`` Bank of Canada policy rate
    release and 20 min before the ``10:30 ET`` press conference) across causal front ``GD``, ``SV``,
    ``MX``, ``RI``, ``Si``, and ``CR`` contracts (zero hardcoded dates in ``domain/``, supplied via
    ``MacroEventCalendar``).

    Validated across 3 full years (2024–2026, 24 official ``bankofcanada.ca`` dates, real spreads
    10.06..11.16 bp, 37/40 3D plateau cells positive):
    - Native 120m (12:10 ET): n=30 (16d), ALL +22.6 (med +16.2, t=+2.45, tcl=+1.93), TR +6.6,
      OOS +46.7 (WR 83.3%, PF 8.26, D=0.24), WF5 5/5, m=11/16, EDT +29.5 / EST +14.8,
      2x cost +12.1 (OOS +36.2), d+10m +20.4, drop2d +15.0, LODO_min +18.8, LOTO 5/5+ (EX_SV +9.9),
      EX_ACTIVE +23.4, DAY +25.49 (P>0=0.978, P>+12=0.852), TTL>=Sep2026 +30.9 (n=5, 4/5+).
    - 150m (12:40 ET): ALL +23.4 (t=+2.91, tcl=+2.39, TR +12.9, OOS +39.0, WF5 5/5, 3/3 yrs
      +8.0/+13.4/+44.4, 2x +12.9 WF5 4/5, EX_SV +13.6 WF5 4/5, DAY +28.49 P>+12=0.924).
    - 180m (13:10 ET): ALL +26.4 (t=+3.03, tcl=+2.26, 3/3 yrs +17.8/+11.8/+46.2, DAY +28.45).
    - Placebo non-BoC Wednesdays (n=33): p40 t40 FADE -30.8 (OOS -67.0, WR 26.7%, P>+12=0.037)
      vs BoC +22.6 (+53.4 bp spread); CONT control in BoC days: -43.8 bp.
    - Honest caveats: 16 days, 2024 soft at 120m (-1.4 vs +8.0 at 150m / +17.8 at 180m), SV=14/30;
      strictly SHADOW (live guard 0/5).
    """
    if not boc_rate_decision_dates:
        return []

    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_CPI_FUT_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        et = cur.ts + timedelta(hours=et_off)
        day_et = et.strftime("%Y-%m-%d")
        if day_et not in boc_rate_decision_dates:
            continue
        cur_et_hm = et.hour * 100 + et.minute
        if not (1010 <= cur_et_hm <= 1015):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_et, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        day_et = (cur.ts + timedelta(hours=et_off)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            b_et_off = -4 if _is_us_edt_date(b.ts.date()) else -5
            bet = b.ts + timedelta(hours=b_et_off)
            if bet.strftime("%Y-%m-%d") != day_et:
                continue
            b_hm = bet.hour * 100 + bet.minute
            if 920 <= b_hm <= 930:
                anchor_bar = b
            if 1010 <= b_hm <= 1015:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.86, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        if pre_bps < 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="boc_1010et_pre40_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.006, 6),
                    stop_price=round(cur.close * 0.995, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Ставка Банка Канады 10:10 ET (0 весов, ALL6): импульс 09:30→10:10 ET "
                        f"{pre_bps:+.0f} б.п. — контртрендовый откат вверх перед пресс-конференцией"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="boc_1010et_pre40_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.994, 6),
                    stop_price=round(cur.close * 1.005, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Ставка Банка Канады 10:10 ET (0 весов, ALL6): импульс 09:30→10:10 ET "
                        f"{pre_bps:+.0f} б.п. — контртрендовый откат вниз перед пресс-конференцией"
                    ),
                )
            )
    return detections


def evaluate_eom_2831_0830et_pre60_mom_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 30.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 30 zero-weight ``eom_2831_0830et_pre60_mom_short`` (ALL6 FORTS).

    Follows bearish ``07:30 -> 08:30 ET`` momentum (``-500 <= r_pre60 <= -30 bps``) on calendar
    month-end weekdays ``DOM >= 28`` (100% subset of last 4 business days; zero hardcoded dates,
    pure-stdlib US DST) across causal front ``GD``, ``SV``, ``MX``, ``RI``, ``Si``, and ``CR``
    contracts — consistent with Nathan, Suominen & Tasa (2026) "Dash-for-Cash" liquidity selling.

    Validated on an unbiased 100%-calendar 3-year sample (2024–2026, all 82 trading days with
    DOM 28–31, real spreads 10.06..11.16 bp, 90.3% orthogonal to ``mx_ri_monthend_1700_mom_short``):
    - Native 120m (10:30 ET): n=62 (39d), ALL +46.9 (med +18.5, t=+2.59, tcl=+1.94), TR +65.9,
      OOS +18.8 (WR 60.0%, PF 1.96, D=0.35), m=16/24, 2x +36.1, d+10m +56.9, drop2d +15.0,
      drop3d +11.3, LOTO_min +38.9 (-SV), EX-MXRI4 +55.4, DAY +36.99 (P>0=0.992, P>+12=0.927),
      TTL>=Sep2026 n=7 (+42.7 at 120m / +49.7 at 180m).
    - 180m (11:30 ET): n=62 (39d), ALL +49.2 (t=+3.08, tcl=+2.24), TR +65.0, OOS +25.9
      (WR 60.0%, PF 2.33, D=0.33), WF5 5/5, 3/3 yrs +8.8/+49.5/+65.3, EDT +12.4 / EST +164.6,
      2x +38.4, drop2d +20.5, drop3d +15.6, LOTO_min +37.9 (-SV), DAY +37.52 (P>+12=0.949).
    - Placebo non-EOM DOM 05–20 SHORT: 150m -20.4 (tcl=-2.26, WF5 0/5), 180m -14.0 (WF5 1/5);
      opposite FADE control on DOM 28–31: -47.1 (t=-5.23, WF5 0/5).
    - Honest caveats: 2024 soft at 120m (-13.1 vs +8.8 at 180m), 30m/60m flat (-3.4/-3.8),
      EST >> EDT, Si n=4 (-3.3); strictly SHADOW (live guard 0/5).
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_CPI_FUT_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        et = cur.ts + timedelta(hours=et_off)
        if et.weekday() >= 5 or et.day < 28:
            continue
        cur_et_hm = et.hour * 100 + et.minute
        if not (830 <= cur_et_hm <= 835):
            continue
        day_et = et.strftime("%Y-%m-%d")
        fut_groups.setdefault(matched_root, []).append((inst_u, day_et, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        day_et = (cur.ts + timedelta(hours=et_off)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            b_et_off = -4 if _is_us_edt_date(b.ts.date()) else -5
            bet = b.ts + timedelta(hours=b_et_off)
            if bet.strftime("%Y-%m-%d") != day_et:
                continue
            b_hm = bet.hour * 100 + bet.minute
            if 720 <= b_hm <= 730:
                anchor_bar = b
            if 830 <= b_hm <= 835:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps > -min_abs_pre_bps or pre_bps < -max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.86, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="eom_2831_0830et_pre60_mom_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Конец месяца 28–31, 08:30 ET (0 весов, ALL6, Dash-for-Cash): снижение 07:30→08:30 ET "
                    f"{pre_bps:+.0f} б.п. — продолжение давления продаж"
                ),
            )
        )
    return detections


ALPHA_LAB_NOMET4_FUT_ROOTS: frozenset[str] = frozenset({"MX", "RI", "SI", "CR"})


def evaluate_eom_2831_nomet4_0830et_pre30_mom_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 30.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 31 zero-weight ``eom_2831_nomet4_0830et_pre30_mom_long`` (NOMET4 FORTS).

    Follows bullish ``08:00 -> 08:30 ET`` momentum (``+30 <= r_pre30 <= +500 bps``) on calendar
    month-end weekdays ``DOM >= 28`` (zero hardcoded dates, pure-stdlib US DST) across domestic
    MOEX equity/FX front contracts ``MX``, ``RI``, ``Si``, and ``CR`` (excluding global ``GD/SV``),
    0.0% overlapping with ``eom_2831_0830et_pre60_mom_short``.

    Validated on 3 full years (2024–2026, real spreads 10.06..10.61 bp):
    - NOMET4 native 120m (10:30 ET): n=40 (23d), ALL +43.8 (med +32.2, t=+3.40, tcl=+2.46),
      TR +21.3 (24), OOS +77.5 (16, WR 87.5%, PF 38.44, D=0.31), WF5 5/5, 3/3 yrs +1.3/+62.1/+79.0,
      EDT +35.5/EST +76.8, 4/4 roots+ (CR +82.2, Si +80.0, MX +32.0, RI +30.9), LOTO_min +38.3,
      2x cost +33.3 (OOS +67.0), d+10m +41.8, drop2d +27.0, LODO_min +35.7,
      DAY +38.48 (P>0=0.9972, P>+12=0.9611), TTL>=Sep2026 n=3 (+35.2).
    - Independent 769d blind CORE-10 equity check: n=32, ALL +71.2 (OOS +99.4, WR 76.9%, WF5 4/5)
      vs non-EOM -19.9 (WF5 0/5); DOM 11–15 NOMET4 placebo: -24.5 (t=-2.83, WF5 0/5).
    - Honest caveats: Si/CR stayed below 30 bp in 2026 DOM 28–31; 2024 modest (+1.3);
      strictly SHADOW (live guard 0/5).
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_NOMET4_FUT_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        et = cur.ts + timedelta(hours=et_off)
        if et.weekday() >= 5 or et.day < 28:
            continue
        cur_et_hm = et.hour * 100 + et.minute
        if not (830 <= cur_et_hm <= 835):
            continue
        day_et = et.strftime("%Y-%m-%d")
        fut_groups.setdefault(matched_root, []).append((inst_u, day_et, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        day_et = (cur.ts + timedelta(hours=et_off)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            b_et_off = -4 if _is_us_edt_date(b.ts.date()) else -5
            bet = b.ts + timedelta(hours=b_et_off)
            if bet.strftime("%Y-%m-%d") != day_et:
                continue
            b_hm = bet.hour * 100 + bet.minute
            if 750 <= b_hm <= 800:
                anchor_bar = b
            if 830 <= b_hm <= 835:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_abs_pre_bps or pre_bps > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.88, 0.58 + 0.25 * min((pre_bps - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="eom_2831_nomet4_0830et_pre30_mom_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Конец месяца 28–31, 08:30 ET (0 весов, MX/RI/Si/CR): рост 08:00→08:30 ET "
                    f"{pre_bps:+.0f} б.п. — продолжение ребалансировки (лонг)"
                ),
            )
        )
    return detections


def evaluate_ppi_gdsv_0840et_pre20_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    us_ppi_release_dates: frozenset[str],
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 25.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 31 zero-weight ``ppi_gdsv_0840et_pre20_fade_{long,short}`` (GD/SV).

    Fades the 20-minute ``08:20 -> 08:40 ET`` knee-jerk reaction (entering 10 min after the
    ``08:30 ET`` US BLS Producer Price Index release) on causal front ``GD`` and ``SV`` contracts
    (zero hardcoded dates in ``domain/``, supplied via ``MacroEventCalendar``).

    Validated across 3 full years (2024–2026, 35 official BLS dates, real spreads 10.14..11.16 bp):
    - ALL BLS dates (zero post-hoc exclusion), native 120m (10:40 ET): n=29 (18d), ALL +51.30
      (med +52.5, t=+3.92, tcl=+3.51), TR +37.9 (17), OOS +70.3 (12, WR 75.0%, PF 13.15, D=0.26),
      WF5 5/5, 3/3 yrs +44.7/+22.4/+62.0, EDT +67.1/EST +36.6, L +63.7/S +39.7,
      GD +16.1/SV +72.8, 2x cost +40.5 (OOS +59.6), d+10m +46.9, drop2d +41.4, LODO_min +46.2,
      DAY +50.99 (P>0=0.9998, P>+12=0.9974), TTL>=Sep2026 n=6 (+52.3).
    - EX-Empire/UK-CPI: n=24 (15d), ALL +65.29, OOS +94.4, WR 90.0%, PF 25.00, WF5 5/5, P>+12=1.000.
    - Bell curve: 08:20 +3.0 -> 08:30 +36.4 -> 08:40 +51.3 -> 08:50 +15.9 -> 09:00 -23.8 -> 09:10 -59.5.
    - Placebo (47 non-PPI days, n=70): -40.6 (t=-3.66, WF5 0/5); CONT control: -72.9 (WF5 0/5).
    - Honest caveats: strictly metals (MX/RI/Si/CR negative); SV drives magnitude; SHADOW (0/5).
    """
    if not us_ppi_release_dates:
        return []

    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_NFP_METALS_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        et = cur.ts + timedelta(hours=et_off)
        day_et = et.strftime("%Y-%m-%d")
        if day_et not in us_ppi_release_dates:
            continue
        cur_et_hm = et.hour * 100 + et.minute
        if not (840 <= cur_et_hm <= 845):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_et, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        day_et = (cur.ts + timedelta(hours=et_off)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            b_et_off = -4 if _is_us_edt_date(b.ts.date()) else -5
            bet = b.ts + timedelta(hours=b_et_off)
            if bet.strftime("%Y-%m-%d") != day_et:
                continue
            b_hm = bet.hour * 100 + bet.minute
            if 810 <= b_hm <= 820:
                anchor_bar = b
            if 840 <= b_hm <= 845:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.88, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        if pre_bps <= -min_abs_pre_bps:
            detections.append(
                AlphaLabDetection(
                    signal_type="ppi_gdsv_0840et_pre20_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"PPI США GD/SV 08:40 ET (+10м после релиза, 0 весов): импульс 08:20→08:40 ET "
                        f"{pre_bps:+.0f} б.п. — контртрендовый отскок вверх"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="ppi_gdsv_0840et_pre20_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"PPI США GD/SV 08:40 ET (+10м после релиза, 0 весов): импульс 08:20→08:40 ET "
                        f"{pre_bps:+.0f} б.п. — контртрендовый откат вниз"
                    ),
                )
            )
    return detections


def evaluate_us_retail_0850et_pre20_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    us_retail_release_dates: frozenset[str],
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 25.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 32 zero-weight ``us_retail_0850et_pre20_fade_{long,short}`` (ALL6 FORTS).

    Fades the initial 20-minute ``08:30 -> 08:50 ET`` post-release impulse after the US Census
    Advance Monthly Retail Sales report (``08:30 ET``) on causal front ``GD/SV/MX/RI/Si/CR``
    contracts (zero hardcoded dates in ``domain/``, supplied via ``MacroEventCalendar``).

    Validated across 3 full years (2024–2026, 37 official census.gov dates, real spreads 10.06..11.16 bp):
    - ALL Retail dates, native 120m (10:50 ET): n=38 (24d, d_pos=19/24), ALL +21.00 (t=+2.09, tcl=+2.43),
      TR +19.10 (22), OOS +23.70 (16, WR 56.2%, PF 2.47, D=0.23), WF5 5/5, 3/3 yrs +19.0/+31.4/+15.7,
      EDT +20.5/EST +22.0, L +30.2/S +9.6, 2x +10.3 (OOS +12.9), EXJ +18.1, d+10m +16.0/d+20m +18.9,
      drop2d +15.7/drop3d +12.6, LODO_min +18.1, LOTO_min +9.9, DAY +26.38 (P>0=0.9890, P>+12=0.9094),
      TTL>=Sep2026 n=3 (+73.3, 3/3+).
    - Pure Retail excl. ALL active macro (CPI/PPI/UK CPI/Empire/NFP/BoC): t20 n=28 (15d) ALL +25.5
      OOS +27.8 WF5 5/5 LOTO_min +19.9; t25 n=22 (12d) ALL +22.4 OOS +26.4 WF5 4/5 3/3 yrs+.
    - Placebo non-macro DOM 01–15 at 08:50 ET (n=133, 78d): -14.80 (WF5 1/5, P>0=0.0108).
    - Honest caveats: SV drives largest amplitude (NOSV t25: ALL +9.9, OOS +23.2); strictly SHADOW (0/5).
    """
    if not us_retail_release_dates:
        return []

    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_CPI_FUT_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        et = cur.ts + timedelta(hours=et_off)
        day_et = et.strftime("%Y-%m-%d")
        if day_et not in us_retail_release_dates:
            continue
        cur_et_hm = et.hour * 100 + et.minute
        if not (850 <= cur_et_hm <= 855):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_et, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        day_et = (cur.ts + timedelta(hours=et_off)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            b_et_off = -4 if _is_us_edt_date(b.ts.date()) else -5
            bet = b.ts + timedelta(hours=b_et_off)
            if bet.strftime("%Y-%m-%d") != day_et:
                continue
            b_hm = bet.hour * 100 + bet.minute
            if 820 <= b_hm <= 830:
                anchor_bar = b
            if 850 <= b_hm <= 855:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.88, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        if pre_bps <= -min_abs_pre_bps:
            detections.append(
                AlphaLabDetection(
                    signal_type="us_retail_0850et_pre20_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Retail Sales США 08:50 ET (+20м после релиза, 0 весов): импульс 08:30→08:50 ET "
                        f"{pre_bps:+.0f} б.п. — контртрендовый отскок вверх"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="us_retail_0850et_pre20_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Retail Sales США 08:50 ET (+20м после релиза, 0 весов): импульс 08:30→08:50 ET "
                        f"{pre_bps:+.0f} б.п. — контртрендовый откат вниз"
                    ),
                )
            )
    return detections


def evaluate_eom_2831_mxri_1000et_pre30_mom_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 25.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 32 zero-weight ``eom_2831_mxri_1000et_pre30_mom_short`` (MX/RI FORTS).

    Follows bearish ``09:30 -> 10:00 ET`` momentum (``-500 <= r_pre30 <= -25 bps``) on calendar
    month-end weekdays ``DOM >= 28`` (zero hardcoded dates, pure-stdlib US DST) across causal
    front ``MX`` and ``RI`` contracts (US cash-open +30m institutional rebalancing / Dash-for-Cash).

    Validated across 3 full years (2024–2026, 833d unbiased calendar, real spreads 10.57..10.61 bp):
    - 180m (13:00 ET): n=31 (23d), ALL +31.80 (t=+2.91, tcl=+2.30), TR +31.20, OOS +32.60
      (WR 61.5%, PF 7.75, D=0.23), WF5 4/5, 3/3 yrs +53.8/+26.8/+32.8, EDT +31.9/EST +29.5,
      2x +21.2 (OOS +22.0), EXJ +32.3, d+10m +35.2, drop2d +18.5, LODO_min +24.2,
      LOTO_min +19.0 (MX +51.9, RI +19.0), DAY +29.33 (P>0=0.9952, P>+12=0.9258), TTL +67.3 (1).
    - 120m (12:00 ET, native phase6_audit): n=31, ALL +19.70, OOS +38.10 (WR 84.6%, PF 10.84, D=0.33).
    - Strictly disjoint from active EOM 08:30 ET & ME 17:00 MSK (n=14, 11d): 180m ALL +60.0 WF5 5/5!
    - Non-EOM placebo (n=150, 105d, t30): -18.1 (WF5 1/5, t=-2.97); CORE-10 D28-31 +8.3 vs -10.9 non-EOM.
    - Honest caveats: 60m weak (+3.8); 120m TR +6.4; strictly SHADOW (0/5).
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_CBR_FUT_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        et = cur.ts + timedelta(hours=et_off)
        if et.weekday() >= 5 or et.day < 28:
            continue
        cur_et_hm = et.hour * 100 + et.minute
        if not (1000 <= cur_et_hm <= 1005):
            continue
        day_et = et.strftime("%Y-%m-%d")
        fut_groups.setdefault(matched_root, []).append((inst_u, day_et, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        day_et = (cur.ts + timedelta(hours=et_off)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            b_et_off = -4 if _is_us_edt_date(b.ts.date()) else -5
            bet = b.ts + timedelta(hours=b_et_off)
            if bet.strftime("%Y-%m-%d") != day_et:
                continue
            b_hm = bet.hour * 100 + bet.minute
            if 920 <= b_hm <= 930:
                anchor_bar = b
            if 1000 <= b_hm <= 1005:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps > -min_abs_pre_bps or pre_bps < -max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.88, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="eom_2831_mxri_1000et_pre30_mom_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Конец месяца 28–31, 10:00 ET MX/RI (0 весов): снижение 09:30→10:00 ET "
                    f"{pre_bps:+.0f} б.п. — продолжение ребалансировки (шорт)"
                ),
            )
        )
    return detections


def _third_thursday_of_month(year: int, month: int) -> date:
    first = date(year, month, 1)
    first_thu = first + timedelta(days=(3 - first.weekday()) % 7)
    return first_thu + timedelta(days=14)


def _is_quarterly_exp_week_date(day_local: date) -> bool:
    """Return True for Mon–Fri of the 3rd Thursday week in Mar/Jun/Sep/Dec (MOEX FORTS expiry)."""
    if day_local.month not in (3, 6, 9, 12):
        return False
    third_thu = _third_thursday_of_month(day_local.year, day_local.month)
    return (third_thu - timedelta(days=3)) <= day_local <= (third_thu + timedelta(days=1))


def _is_monthly_nonq_third_thufri_date(day_local: date) -> bool:
    """Return True for the 3rd Thursday or 3rd Friday in non-quarterly months (1,2,4,5,7,8,10,11)."""
    if day_local.month in (3, 6, 9, 12):
        return False
    third_thu = _third_thursday_of_month(day_local.year, day_local.month)
    return day_local == third_thu or day_local == (third_thu + timedelta(days=1))


def _is_opex_friday_date(day_local: date) -> bool:
    """Return True for the Friday immediately following the 3rd Thursday of the month."""
    if day_local.weekday() != 4:
        return False
    return day_local == (_third_thursday_of_month(day_local.year, day_local.month) + timedelta(days=1))


def _compute_10m_prev_rsj_and_rv_ratio(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
) -> tuple[float | None, float | None]:
    """Strictly causal 10m-resampled ``(prev_day_rsj48, rv_now_12 / rv_prev_48)``.

    Uses only bars with ``ts <= cur_ts`` and ``hm_msk <= 22:50``; returns ``(None, None)``
    when fewer than 4 returns exist on the prior trading day or current day so callers
    cleanly fall back to baseline 1.0x confidence with zero signal drops.
    """
    msk_cur = cur_ts + timedelta(hours=3)
    cur_day = msk_cur.strftime("%Y-%m-%d")
    by_day_bucket: dict[str, dict[int, float]] = {}
    for b in bars:
        if b.ts > cur_ts or not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        b_hm = bmsk.hour * 100 + bmsk.minute
        if b_hm > 2250:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        bucket_min = ((bmsk.hour * 60 + bmsk.minute + 9) // 10) * 10
        by_day_bucket.setdefault(d_iso, {})[bucket_min] = float(b.close)
    prev_days = sorted(d for d in by_day_bucket if d < cur_day)
    if not prev_days or cur_day not in by_day_bucket:
        return None, None
    prev_day = prev_days[-1]

    def _log_rets(buckets: dict[int, float], n_bars: int) -> list[float]:
        keys = sorted(buckets)[-(n_bars + 1):]
        out: list[float] = []
        for i in range(1, len(keys)):
            p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
            if p0 > 0.0 and p1 > 0.0:
                r = math.log(p1 / p0)
                if abs(r) < 0.08:
                    out.append(r)
        return out

    prev_rets = _log_rets(by_day_bucket[prev_day], 48)
    now_rets = _log_rets(by_day_bucket[cur_day], 12)
    prev_rsj: float | None = None
    rv_ratio: float | None = None
    if len(prev_rets) >= 4:
        rv_sum = sum(r * r for r in prev_rets)
        if rv_sum > 1e-12:
            up = sum(r * r for r in prev_rets if r > 0.0)
            dn = sum(r * r for r in prev_rets if r < 0.0)
            prev_rsj = (up - dn) / rv_sum
        rv_prev = math.sqrt(rv_sum / len(prev_rets))
        if rv_prev > 1e-8 and len(now_rets) >= 3:
            rv_now = math.sqrt(sum(r * r for r in now_rets) / len(now_rets))
            rv_ratio = rv_now / rv_prev
    return prev_rsj, rv_ratio


def evaluate_qexp_wk_1400_mom_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 30.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 33 zero-weight ``qexp_wk_1400_mom_{long,short}`` (ALL6 FORTS).

    Follows the 20-minute pre-daytime-clearing impulse (``13:40 -> 14:00 MSK``, live entry on
    the ``13:55–14:00 MSK`` bar right before the ``14:00–14:05 MSK`` clearing halt) during MOEX
    quarterly FORTS expiration weeks (Mon–Fri of the 3rd Thursday of Mar/Jun/Sep/Dec). Zero
    hardcoded dates and 0% overlap with all prior 49 Alpha Lab detectors.

    Validated across 3 full years (2024–2026, full 737d ALL6 calendar, real spreads 10.06..11.16 bp):
    - ``p20 t30 h120``: n=32 (16d, d_pos=12/16), ALL +36.78 (med +26.3, t=+2.58, tcl=+2.14),
      TR +35.49 (19), OOS +38.67 (13, WR 69.2%, PF 3.43, D=0.29), WF5 4/5, L +47.3 / S +26.3,
      2x +26.15 (OOS +27.9), d+10m +40.11, drop2d +24.40, drop3d +17.28, DAY +36.21
      (P0=0.9860, P12=0.9303), TTL>=Sep26 +50.7 (n=6).
    - Falsification: non-quarterly 3rd-Thu weeks ``MEXP_WK`` -18.15 (WF5 1/5, P12=0.0070);
      placebo non-QEXP days -4.32 (n=235, WF5 2/5, P12=0.0115); 14/69 strict plateau PASS
      (``p20 t35 h120`` +56.5 3/3 yrs+; ``p30 t40 h120`` +54.4 WF5 5/5 P0=1.000).
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_CPI_FUT_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if not _is_quarterly_exp_week_date(msk.date()):
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1355 <= cur_hm <= 1400):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_hm = bmsk.hour * 100 + bmsk.minute
            if 1330 <= b_hm <= 1340:
                anchor_bar = b
            if 1355 <= b_hm <= 1400:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(0.88, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0))
        # Iteration 35 verified 2x2 zero-drop sizing (rv_ratio <= 1.0 + |r_pre| >= 50bp, 1.6x/1.0x/0.4x):
        # d=0: Δ=+24.07 P=0.995 WF3=3/3 [31.2,23.2,20.4] LODO=+20.73 drop2=+17.01 drop3=+12.50 LOTO=+8.28 3/3 yrs+;
        # d+10m: Δ=+25.04 P=1.000 WF3=3/3 [27.0,27.9,19.3] LODO=+22.14 drop2=+18.76 drop3=+15.93 LOTO=+8.20 3/3 yrs+.
        _, rv_ratio = _compute_10m_prev_rsj_and_rv_ratio(bars, cur.ts)
        size_note = ""
        conf = base_conf
        if rv_ratio is not None and math.isfinite(rv_ratio):
            c_calm = rv_ratio <= 1.0
            c_imp = abs(pre_bps) >= 50.0
            if c_calm and c_imp:
                conf = min(0.95, base_conf + 0.08)
                size_note = f", увер. повыш. 1.6x (RVr={rv_ratio:.2f}, |Δ|={abs(pre_bps):.0f} б.п.)"
            elif (not c_calm) and (not c_imp):
                conf = max(0.35, base_conf - 0.08)
                size_note = f", увер. пониж. 0.4x (RVr={rv_ratio:.2f}, |Δ|={abs(pre_bps):.0f} б.п.)"
        conf = round(conf, 4)
        if pre_bps >= min_abs_pre_bps:
            detections.append(
                AlphaLabDetection(
                    signal_type="qexp_wk_1400_mom_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Неделя кв. экспирации FORTS 14:00 МСК (0 весов): преклиринговый импульс "
                        f"13:40→14:00 МСК {pre_bps:+.0f} б.п.{size_note} — продолжение вверх"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="qexp_wk_1400_mom_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Неделя кв. экспирации FORTS 14:00 МСК (0 весов): преклиринговый импульс "
                        f"13:40→14:00 МСК {pre_bps:+.0f} б.п.{size_note} — продолжение вниз"
                    ),
                )
            )
    return detections


def evaluate_mexp_tf_mxri_0930et_mom_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 25.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 33 zero-weight ``mexp_tf_mxri_0930et_mom_{long,short}`` (MX/RI FORTS).

    Follows ``09:00 -> 09:30 ET`` US cash-open momentum on the 3rd Thursday / 3rd Friday of
    non-quarterly months (Jan/Feb/Apr/May/Jul/Aug/Oct/Nov — US monthly OPEX without quarterly
    MOEX index-futures expiration pinning) across causal front ``MX`` and ``RI`` contracts.
    Zero hardcoded dates, pure-stdlib US DST.

    Validated across 3 full years (2024–2026, 833d MX/RI, real spreads 10.57..10.61 bp):
    - 120m: n=36 (21d, d_pos=15/21), ALL +39.04 (med +39.1, t=+3.70, tcl=+2.66), TR +30.61 (21),
      OOS +50.83 (15, WR 80.0%, PF 10.29, D=0.50), WF5 5/5, 3/3 yrs +24.7/+38.8/+40.8,
      L +35.7 / S +41.7, MX +32.3 / RI +46.6, 2x +28.45, d+10m +38.70, drop2d +22.44,
      drop3d +17.32, DAY +36.69 (P0=1.0000, P12=0.9790), **30/60 3D plateau PASS**.
    - Thu +25.2 (WF5 5/5) & Fri +54.5 (WF5 4/5); NOOV vs MX_THU/FRI active +33.6 (OOS +56.4).
    - Controls: non-OPEX Thu/Fri -5.7 (n=131, WF5 2/5); quarterly expiry Thu/Fri -15.2 (WF5 2/5).
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        et = cur.ts + timedelta(hours=et_off)
        if not _is_monthly_nonq_third_thufri_date(et.date()):
            continue
        cur_et_hm = et.hour * 100 + et.minute
        if not (930 <= cur_et_hm <= 935):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, et.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        et_off = -4 if _is_us_edt_date(cur.ts.date()) else -5
        day_et = (cur.ts + timedelta(hours=et_off)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            b_et_off = -4 if _is_us_edt_date(b.ts.date()) else -5
            bet = b.ts + timedelta(hours=b_et_off)
            if bet.strftime("%Y-%m-%d") != day_et:
                continue
            b_hm = bet.hour * 100 + bet.minute
            if 850 <= b_hm <= 900:
                anchor_bar = b
            if 930 <= b_hm <= 935:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.88, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        if pre_bps >= min_abs_pre_bps:
            detections.append(
                AlphaLabDetection(
                    signal_type="mexp_tf_mxri_0930et_mom_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Не-кв. 3-й чт/пт (OPEX) 09:30 ET MX/RI (0 весов): импульс "
                        f"09:00→09:30 ET {pre_bps:+.0f} б.п. — продолжение вверх"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="mexp_tf_mxri_0930et_mom_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Не-кв. 3-й чт/пт (OPEX) 09:30 ET MX/RI (0 весов): импульс "
                        f"09:00→09:30 ET {pre_bps:+.0f} б.п. — продолжение вниз"
                    ),
                )
            )
    return detections


def evaluate_mon_gdsv_1030_dip_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 30.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 33 zero-weight ``mon_gdsv_1030_dip_long`` (GD/SV FORTS).

    Buys Monday morning sell-offs (``-500 <= r_1000_1030 <= -30 bps``) at ``10:30 MSK`` on causal
    front ``GD`` and ``SV`` contracts (weekend-gap / main-session-open overreaction reversal in
    precious metals). Zero hardcoded dates, 0% overlap with all prior 49 Alpha Lab detectors.

    Validated across 3 full years (2024–2026, full 737d ALL6 calendar, real spreads 10.14..11.16 bp):
    - 180m: n=28 (23d), ALL +42.41, TR +40.40, OOS +45.03 (12, WR 75.0%, PF 2.55, D=0.506),
      WF5 4/5, 3/3 yrs +13.2/+46.1/+52.4, GD +71.6 / SV +32.7, drop2d +16.3, TTL +51.0 (2).
    - 120m: n=28 (23d), ALL +59.12 (t=+3.12, tcl=+2.48), OOS +91.73 (WR 83.3%, PF 15.89, D=0.519),
      GD +90.0 / SV +48.8, drop2d +24.2; monotonic t25 +40.7 -> t30 +59.1 -> t40 +81.5 -> t50 +111.3.
    - Controls: Tue/Wed/Thu placebo -41.8 / -36.8 / -35.8 (WF5 0–1/5); unconditional Mon +6.9.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() != 0:
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1030 <= cur_hm <= 1035):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_hm = bmsk.hour * 100 + bmsk.minute
            if 950 <= b_hm <= 1000:
                anchor_bar = b
            if 1030 <= b_hm <= 1035:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps > -min_abs_pre_bps or pre_bps < -max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(0.88, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0))
        # Iteration 35 verified 2x2 zero-drop sizing (prev_rsj_48 <= 0 + rv_ratio > 1.0, 1.6x/1.0x/0.4x):
        # d=0: Δ=+25.92 P=0.993 WF3=3/3 [13.4,22.7,34.7] LODO=+17.53 drop2=+11.49 drop3=+6.70 LOTO=+11.32 3/3 yrs+;
        # d+10m: Δ=+21.64 P=0.995 WF3=3/3 [14.2,23.7,24.4] LODO=+16.29 drop2=+10.77 drop3=+7.46 LOTO=+8.78 3/3 yrs+.
        prev_rsj, rv_ratio = _compute_10m_prev_rsj_and_rv_ratio(bars, cur.ts)
        size_note = ""
        conf = base_conf
        if prev_rsj is not None and rv_ratio is not None and math.isfinite(prev_rsj) and math.isfinite(rv_ratio):
            c_rsj = prev_rsj <= 0.0
            c_rv = rv_ratio > 1.0
            if c_rsj and c_rv:
                conf = min(0.95, base_conf + 0.08)
                size_note = f", увер. повыш. 1.6x (RSJ48={prev_rsj:+.2f}, RVr={rv_ratio:.2f})"
            elif (not c_rsj) and (not c_rv):
                conf = max(0.35, base_conf - 0.08)
                size_note = f", увер. пониж. 0.4x (RSJ48={prev_rsj:+.2f}, RVr={rv_ratio:.2f})"
        conf = round(conf, 4)
        detections.append(
            AlphaLabDetection(
                signal_type="mon_gdsv_1030_dip_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Понедельник 10:30 МСК GD/SV (0 весов): утренний пролив 10:00→10:30 МСК "
                    f"{pre_bps:+.0f} б.п.{size_note} — выкуп перепроданности (лонг)"
                ),
            )
        )
    return detections


def evaluate_wed_gdsv_1700_rally_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 30.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 34 zero-weight ``wed_gdsv_1700_rally_fade_short`` (GD/SV FORTS).

    Fades Wednesday afternoon rallies (``+30 <= r_1600_1700 <= +500 bps``) at ``17:00 MSK`` on causal
    front ``GD`` and ``SV`` contracts (EU/US metals overlap overshoot fading into clearing). Zero
    hardcoded dates, 0% overlap with prior Alpha Lab detectors.

    Validated across 3 full years (2024–2026, full 737d ALL6 calendar, real spreads 10.14..11.16 bp):
    - 100m (18:40 MSK): n=66 (47d, d+=33/47), ALL +28.00, TR +32.60, OOS +21.40 (WR 74.1%, PF 2.05,
      D_oos=0.204), t=+2.73, tcl=+2.11, WF5 5/5, 3/3 yrs +20.1/+12.0/+42.1, GD +21.1/SV +31.5,
      2x +17.2, d+10m +23.0, d+20m +17.6, drop2d +18.9, drop3d +16.1, LODO +21.9, LOTO +21.1,
      DAY +27.67 (P0=0.990, P12=0.890), TTL>=Sep26 +31.1 (10), EX-MACRO +29.4 (OOS +62.3, WF5 4/5).
    - Native horizons: 60m +17.3 (WF5 5/5), 120m (19:00) +22.1 (OOS +24.3, WR 80.0%, WF5 4/5).
    - Controls: Mon -21.1 / Tue +0.9 / Thu -29.1 / Fri -28.7; OOU NOMET4 -5.6; FADE_L -14.6.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    si_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() < 5 and _is_cbr_forts_root(inst_u, "SI"):
            si_groups.append((inst_u, msk.strftime("%Y-%m-%d"), bars))
            continue
        matched_root = next((r for r in ("GD", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        if msk.weekday() != 2:
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1700 <= cur_hm <= 1705):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    si_picked = _select_front_forts_contract(si_groups) if si_groups else None
    si_bars = si_picked[1] if si_picked is not None else None

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_hm = bmsk.hour * 100 + bmsk.minute
            if 1550 <= b_hm <= 1600:
                anchor_bar = b
            if 1700 <= b_hm <= 1705:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_abs_pre_bps or pre_bps > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(0.88, 0.58 + 0.25 * min((pre_bps - min_abs_pre_bps) / 100.0, 1.0))
        # Iteration 59 zero-drop sizing (100 bp monotone threshold, 0 extra bars, 100% live-CH parity):
        # n=66(18/48) base=+28.02 -> w=+37.19 (Δ=+9.18, hi=+62.5 vs lo=+15.1, P_cl=0.9700,
        # WF3=[+3.82,+9.15,+11.98] 3/3, 3/3 yrs+ [+3.8/+5.4/+10.0], TTL(10)=+8.1,
        # EX-JUL=+10.65 P=0.9787, h120=+12.14 P=0.9937, d+10m=+7.81 P=0.9573,
        # LOTO: GD+0.24/SV+12.16, LODO=(+4.96,+11.29), 0 drops).
        if pre_bps >= 100.0:
            conf_f = min(0.90, base_conf + 0.05)
            size_note = ", size=1.4x (имп.≥100 б.п.)"
        else:
            conf_f = base_conf
            size_note = ", size=0.6x (имп.<100 б.п.)"
        # Iteration 70 orthogonal zero-drop sizing (no drops, corr=-0.135 vs abs_pre_bp):
        # si_xd3 = ret_3d[root] - ret_3d[Si] <= -150.0 bps -> si_size=1.4x (+0.05 conf),
        # else si_size=0.6x (-0.04 conf), fallback 1.0x when Si history unavailable.
        # Real 1m (n=66, h=100m): 26/40 hi=+53.3 lo=+9.5 Δ=+9.15 P_cl=0.9880 (5000 boot)
        # d10=+7.9 h120=+12.1 exM=+14.7 exJ=+6.7 lodo=+6.4 ttl=+11.4(10)
        # WF3=[8.1,5.1,13.4] 3/3 yrs+ (+7.2/+7.4/+11.3), GD+31.3/+17.5 SV+58.6/+3.6;
        # CH 5m->10m parity n=116 corr=+0.8456 Prec=82.6% Rec=86.4% Acc=87.9%.
        si_note = ""
        if si_bars is not None:
            r3_root = _compute_causal_ret_3d_bps(bars, day_msk, min_prev_bars_per_day=12)
            r3_si = _compute_causal_ret_3d_bps(si_bars, day_msk, min_prev_bars_per_day=12)
            if r3_root is not None and r3_si is not None:
                si_xd3 = r3_root - r3_si
                if math.isfinite(si_xd3):
                    if si_xd3 <= -150.0:
                        conf_f = min(0.95, conf_f + 0.05)
                        si_note = f", si_xd3={si_xd3:+.0f}бп≤-150 (si_size=1.4x)"
                    else:
                        conf_f = max(0.45, conf_f - 0.04)
                        si_note = f", si_xd3={si_xd3:+.0f}бп>-150 (si_size=0.6x)"
        conf = round(conf_f, 4)
        detections.append(
            AlphaLabDetection(
                signal_type="wed_gdsv_1700_rally_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Среда 17:00 МСК GD/SV (0 весов): импульс вверх 16:00→17:00 МСК "
                    f"{pre_bps:+.0f} б.п.{size_note}{si_note} — откат перед клирингом (шорт)"
                ),
            )
        )
    return detections


def evaluate_ecb_accounts_1340cet_pre40_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    ecb_accounts_release_dates: frozenset[str],
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 20.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 34 zero-weight ``ecb_accounts_1340cet_pre40_fade_{long,short}`` (NOFX4).

    Fades the 40-minute drift spanning the ECB Monetary Policy Meeting Accounts release
    (``13:00 -> 13:40 CET/CEST`` = ``14:00->14:40 CEST`` or ``15:00->15:40 CET`` MSK, i.e. 10m post
    ``13:30 CET/CEST`` publication) on causal front ``MX/RI/GD/SV`` contracts. Reuses pure-stdlib
    EU/UK DST helper :func:`_is_uk_bst_date`; zero hardcoded dates in ``domain/``.

    Validated across 3 full years (2024–2026, all 25 ecb.europa.eu releases, real spreads 10.14..11.16 bp):
    - 60m native: n=30 (16d), ALL +29.60, TR +30.00, OOS +29.00 (WR 83.3%, PF 5.75, D_oos=0.359),
      t=+3.45, tcl=+3.01, WF5 5/5, 3/3 yrs +29.9/+28.1/+31.3, 4/4 roots +, 2x +18.9, d+10m +22.2,
      drop2d +21.6, drop3d +17.4, LODO +25.4, LOTO +23.1, DAY +31.50 (P0=1.000, P12=0.985),
      TTL>=Sep26 +48.0 (2/2+); EX-ACTIVE (20 clean dates): ALL +32.2, OOS +31.1, WF5 5/5.
    - Controls: non-ECB Thu placebo (p60) -12.5 (OOS -29.5, WF5 1/5); CONT -39.1 (WR 0%, WF5 0/5).
    """
    if not ecb_accounts_release_dates:
        return []
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "SV", "MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        is_cest = _is_uk_bst_date(cur.ts.date())
        cet_dt = cur.ts + timedelta(hours=2 if is_cest else 1)
        day_cet = cet_dt.strftime("%Y-%m-%d")
        if day_cet not in ecb_accounts_release_dates:
            continue
        cet_hm = cet_dt.hour * 100 + cet_dt.minute
        if not (1340 <= cet_hm <= 1345):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_cet, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        is_cest = _is_uk_bst_date(cur.ts.date())
        cet_off = timedelta(hours=2 if is_cest else 1)
        day_cet = (cur.ts + cet_off).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bcet = b.ts + cet_off
            if bcet.strftime("%Y-%m-%d") != day_cet:
                continue
            b_hm = bcet.hour * 100 + bcet.minute
            if 1250 <= b_hm <= 1300:
                anchor_bar = b
            if 1340 <= b_hm <= 1345:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.88, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="ecb_accounts_1340cet_pre40_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Протоколы ЕЦБ 13:40 {'CEST' if is_cest else 'CET'} (0 весов): движение "
                        f"13:00→13:40 {pre_bps:+.0f} б.п. — откат после публикации (шорт)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="ecb_accounts_1340cet_pre40_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Протоколы ЕЦБ 13:40 {'CEST' if is_cest else 'CET'} (0 весов): движение "
                        f"13:00→13:40 {pre_bps:+.0f} б.п. — отскок после публикации (лонг)"
                    ),
                )
            )
    return detections


def evaluate_opex_fri_1030_nomet4_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 30.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 35 zero-weight ``opex_fri_1030_nomet4_fade_{long,short}`` (NOMET4).

    Fades the ``10:00 -> 10:30 MSK`` main-session open impulse (``30 <= |r| <= 500 bps``) on the
    Friday immediately following the monthly 3rd-Thursday options expiration (OPEX+1 Friday,
    dealer hedging/roll-rebalancing unwind across causal front ``MX/RI/Si/CR`` contracts). Zero
    weights, zero hardcoded dates, 0% overlap with CBR/NFP/active macro windows.

    Validated across 3 full years (2024–2026, full 737d ALL6 calendar, real spreads 10.06..10.61 bp):
    - 120m: n=46 (21d), ALL +34.60, TR +30.40, OOS +40.60 (WR 73.7%, PF 7.19, D_oos=0.310),
      t=+3.66, tcl=+2.12, WF5 5/5, 3/3 yrs +35.1/+28.8/+38.8, 4/4 roots balanced
      (CR +35.9, MX +24.4, RI +42.2, Si +33.8), 2x +24.2 (WF5 5/5), d+10m +33.1 (WR 84.2%),
      d+20m +25.3 (WF5 5/5), drop2d +19.7, drop3d +16.1, LODO +25.3, LOTO +31.7,
      DAY +27.28 (P0=0.984, P12=0.894), EX-CBR +36.4 (WF5 5/5), EX-Q +29.1 (WF5 5/5),
      EX-NONQ +42.5 (WF5 4/5), L +38.4 / S +32.2, 20/36 3D plateau PASS.
    - Exact 1-minute MOEX ISS fills (n=46): +0m +33.51 (71.7%), +1m +35.01 (73.9%),
      +2m +33.33 (73.9%), +5m +31.74 (71.7%), +10m +31.99 (73.9%) — zero latency decay.
    - Controls: OPP_CONT -55.5 (WR 10.5%, WF5 0/5); non-OPEX weekdays Mon..Fri -3.6..-11.1 (WF5 0–2/5).
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("CR", "MX", "RI", "SI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if not _is_opex_friday_date(msk.date()):
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1030 <= cur_hm <= 1035):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_hm = bmsk.hour * 100 + bmsk.minute
            if 950 <= b_hm <= 1000:
                anchor_bar = b
            if 1030 <= b_hm <= 1035:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.88, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="opex_fri_1030_nomet4_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Пятница после OPEX (3-го чт) 10:30 МСК MX/RI/Si/CR (0 весов): импульс "
                        f"10:00→10:30 МСК {pre_bps:+.0f} б.п. — откат перебалансировки (шорт)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="opex_fri_1030_nomet4_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Пятница после OPEX (3-го чт) 10:30 МСК MX/RI/Si/CR (0 весов): импульс "
                        f"10:00→10:30 МСК {pre_bps:+.0f} б.п. — отскок перебалансировки (лонг)"
                    ),
                )
            )
    return detections


def _compute_prev_day_bpv_jump_share(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    min_returns: int = 40,
) -> float | None:
    """Compute strictly causal prior-weekday BNS (2004) Bipower Variation jump share.

    Resamples 5m bars (``bucket`` start UTC) to 10m bar-end closes inside ``10:00..18:40 MSK``
    (``end_m = msk_min + 5``, strictly skipping Sat/Sun thin weekend sessions) and returns
    ``max(0.0, RV - BV) / RV`` where ``BV = (pi / 2) * sum(|r_i| * |r_{i-1}|)``.
    Returns ``None`` when the previous weekday has fewer than ``min_returns`` valid 10m returns.
    """
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        if b.ts > cur_ts or not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= cur_day:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        bucket_end_10m = ((end_m + 9) // 10) * 10
        if 600 <= bucket_end_10m <= 1120:
            by_day.setdefault(d_iso, {})[bucket_end_10m] = float(b.close)
    if not by_day:
        return None
    prev_day = max(by_day)
    buckets = by_day[prev_day]
    keys = sorted(buckets)
    rets: list[float] = []
    for i in range(1, len(keys)):
        p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
        if p0 > 0.0 and p1 > 0.0:
            r = math.log(p1 / p0)
            if abs(r) < 0.08:
                rets.append(r)
    if len(rets) < min_returns:
        return None
    rv = sum(r * r for r in rets)
    if rv <= 1e-12:
        return None
    bv = (math.pi / 2.0) * sum(abs(rets[i]) * abs(rets[i - 1]) for i in range(1, len(rets)))
    return max(0.0, rv - bv) / rv


def evaluate_bpv_j25_1100_nofx4_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_jump_share: float = 0.25,
    min_abs_pre_bps: float = 50.0,
    max_abs_pre_bps: float = 500.0,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 36 zero-weight ``bpv_j25_1100_nofx4_fade_{long,short}`` (NOFX4).

    Pure econometric Track ④ detector based on Barndorff-Nielsen & Shephard (2004) Bipower
    Variation jump share (zero ML weights, zero calendar/macro dates, zero weekday filter).
    When the prior weekday regular session (``10:00..18:40 MSK``, 10m closes) was jump-dominated
    (``J_share = max(0, RV - BV) / RV >= 0.25``), fades the fixed ``10:00 -> 11:00 MSK`` first
    cash-equity hour move (``50 <= |r| <= 500 bps``) across causal front ``GD/MX/RI/SV`` contracts.

    Validated across 3 full years (2024–2026, full 737d MOEX ISS 10m, real spreads 10.14..11.16 bp):
    - 120m (11:00->13:00 MSK): n=67 (52d), ALL +19.20, TR +13.62, OOS +27.46 (WR 70.4%, PF 2.64,
      D_cnt=0.111, D_pnl=0.184), t=+2.52, tcl=+2.33, WF5 5/5, 3/3 yrs +22.9/+11.4/+23.1,
      4/4 roots+ (GD +2.9, MX +34.5, RI +19.4, SV +6.4), L +20.9 (48) / S +15.0 (19),
      5/5 weekdays+, CEST +15.2 / CET +15.4 (t40), EX-MACRO +15.32 (WF5 4/5, 3/3 yrs+),
      2x +8.48 (OOS +16.71, WF5 4/5), drop2 +14.28, drop3 +12.30, LODO +16.51, LOTO +13.99,
      DAY +19.44 (wr=65.4%, P0=0.9930, P12=0.8207), TTL>=Sep26 8/8+ avg +60.25.
    - Controls: LOWJ (J < 0.25) n=404 ALL -5.34 (WF5 1/5, 3/3 yrs-); day-bootstrap diff
      Δ=+24.67 bp/day (P=0.9962); CONT placebo -36.7 (WF5 0/5); confounders (prev_RV top15%
      OOS -5.5, |prev_ret| +0.4, |gap| OOS -3.9, max_r_sh +4.7, prev_RSJ -0.8) all fail.
    - Exact 1-minute MOEX ISS fills (n=67, 67/67 lag=0m): +0m +19.39 (64.2%), +1m +17.40 (61.2%),
      +2m +18.05 (56.7%), +5m +15.80, +10m +14.82 (3/3 yrs+ at every delay).
    - Caveat: live ClickHouse ``features_trade_bar_5m`` exposes 5m VWAP (not point-sampled 10m close),
      which mildly attenuates ``J_share`` (corr=0.775, mean 0.139 vs 0.147; kept frozen at 0.25).
      Remains SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "MX", "RI", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_returns + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (660 <= cur_end_m <= 665):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 590 <= b_end_m <= 600:
                anchor_bar = b
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        jump_share = _compute_prev_day_bpv_jump_share(bars, cur.ts, min_returns=min_prev_returns)
        if jump_share is None or jump_share < min_jump_share:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.88, 0.56 + 0.18 * min((jump_share - min_jump_share) / 0.25, 1.0) + 0.10 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)),
            4,
        )
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="bpv_j25_1100_nofx4_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"BPV jump-режим (пред. день J={jump_share:.2f}≥0.25, 0 весов/дат) 11:00 МСК "
                        f"GD/MX/RI/SV: импульс 10:00→11:00 {pre_bps:+.0f} б.п. — возврат (шорт)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="bpv_j25_1100_nofx4_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"BPV jump-режим (пред. день J={jump_share:.2f}≥0.25, 0 весов/дат) 11:00 МСК "
                        f"GD/MX/RI/SV: импульс 10:00→11:00 {pre_bps:+.0f} б.п. — отскок (лонг)"
                    ),
                )
            )
    return detections


def _compute_prev_day_rk(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    min_returns: int = 40,
) -> float | None:
    """Compute strictly causal prior-weekday Amaya et al. (2015) Realized Kurtosis (RK).

    Resamples 5m bars to 10m bar-end closes inside ``10:00..18:40 MSK`` (skipping Sat/Sun
    weekend sessions) and returns ``M * sum(r^4) / RV^2`` (Gaussian benchmark ``~3.0``).
    Returns ``None`` when the previous weekday has fewer than ``min_returns`` valid returns.
    """
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        if b.ts > cur_ts or not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= cur_day:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        bucket_end_10m = ((end_m + 9) // 10) * 10
        if 600 <= bucket_end_10m <= 1120:
            by_day.setdefault(d_iso, {})[bucket_end_10m] = float(b.close)
    if not by_day:
        return None
    prev_day = max(by_day)
    buckets = by_day[prev_day]
    keys = sorted(buckets)
    rets: list[float] = []
    for i in range(1, len(keys)):
        p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
        if p0 > 0.0 and p1 > 0.0:
            r = math.log(p1 / p0)
            if abs(r) < 0.08:
                rets.append(r)
    m = len(rets)
    if m < min_returns:
        return None
    rv = sum(r * r for r in rets)
    if rv <= 1e-12:
        return None
    return m * sum((r * r) * (r * r) for r in rets) / (rv * rv)


def _compute_prev_5d_rsj(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    n_days: int = 5,
    min_returns_per_day: int = 40,
) -> float | None:
    """Compute strictly causal pooled ``n_days`` weekday normalized RSJ ``(RS+ - RS-) / RV``.

    Skips Sat/Sun thin weekend sessions and uses only prior weekdays with at least
    ``min_returns_per_day`` valid 10m returns inside ``10:00..18:40 MSK``.
    """
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        if b.ts > cur_ts or not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= cur_day:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        bucket_end_10m = ((end_m + 9) // 10) * 10
        if 600 <= bucket_end_10m <= 1120:
            by_day.setdefault(d_iso, {})[bucket_end_10m] = float(b.close)
    valid_rets: list[list[float]] = []
    for d_iso in sorted(by_day, reverse=True):
        buckets = by_day[d_iso]
        keys = sorted(buckets)
        rets: list[float] = []
        for i in range(1, len(keys)):
            p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
            if p0 > 0.0 and p1 > 0.0:
                r = math.log(p1 / p0)
                if abs(r) < 0.08:
                    rets.append(r)
        if len(rets) >= min_returns_per_day:
            valid_rets.append(rets)
            if len(valid_rets) >= n_days:
                break
    if len(valid_rets) < n_days:
        return None
    pooled = [r for chunk in valid_rets for r in chunk]
    rv = sum(r * r for r in pooled)
    if rv <= 1e-12:
        return None
    rs_plus = sum(r * r for r in pooled if r > 0.0)
    rs_minus = sum(r * r for r in pooled if r < 0.0)
    return (rs_plus - rs_minus) / rv


def evaluate_rk1_lo35_gdsv_1600_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_prev_rk: float = 3.5,
    min_pre_bps: float = 30.0,
    max_pre_bps: float = 500.0,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ④ Amaya et al. (2015) RK_1d<=3.5 16:00 MSK GD/SV fade short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 72/72 1-minute executions (Iter 38):
    - Prior-weekday regular-session ``10:00..18:40 MSK`` Realized Kurtosis ``RK <= 3.5``
      (smooth/Gaussian low-tail dealer regime, zero weights, zero macro dates).
    - Trigger once per weekday at ``16:00..16:05 MSK`` on causal front ``GD``/``SV`` contract
      after a ``+30 <= 15:00->16:00 <= +500 bps`` rally, fading short over ``120m``
      (``60m/90m/120m`` all ``WF5 5/5`` and ``3/3 yrs+``).
    - 10m OOS (120m): ``n=72 (64d, d+=44/64), ALL +51.79, TR +32.7, OOS +80.1, WR 75.9%, PF 6.05,``
      ``D_cnt=0.069, D_pnl=0.228, t=+4.01, tcl=+3.63, WF5 5/5, 3/3 yrs+ (+30.5/+38.5/+76.6),``
      ``2x +41.00, d+10m +39.19, drop2 +37.76, drop3 +34.48, LODO +42.17, LOTO_min +12.06,``
      ``DAY +47.89 (P0=1.0000, P12=0.9975), TTL>=Sep26 n=11 +63.4, EX-MACRO +49.7 (5/5),``
      ``EX-WED +52.3 (5/5), 5/5 weekdays+, 56/60 3D plateau PASS;``
      ``77.8%`` orthogonal to ``rsj_pos20_gdsv_1600_fade`` (``NOOV n=56 +44.54, OOS +63.8, 5/5``).
    - Real 1m MOEX ISS (72/72): ``+0m +51.51 / +1m +45.79 / +2m +43.12 / +5m +39.04 / +10m +38.83``.
    - Live ClickHouse 5m CLOSE parity (n=96): ``corr=0.9520, agree(<=3.5)=84/96 (87.5%)``.
      Controls: ``RK>3.5 = -1.63 (Δ=+53.42)``, ``CONT_L = -73.38 (0/5)``, ``OOU MXRI = -22.8 (0/5)``.
      Remains SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_returns + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 890 <= b_end_m <= 900:
                anchor_bar = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        prev_rk = _compute_prev_day_rk(bars, cur.ts, min_returns=min_prev_returns)
        if prev_rk is None or prev_rk > max_prev_rk:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.88,
            0.60
            + 0.16 * min((max_prev_rk - prev_rk) / 1.0, 1.0)
            + 0.08 * min((pre_bps - min_pre_bps) / 100.0, 1.0),
        )
        # Iteration 76 zero-drop 2x2 sizing: pre_bps >= 50 bps + root == SV (1.6x/1.0x/0.4x)
        # Exact 67/67 real 1m (miss_1m=0): base=+50.0 -> CUR(pre>=50) +58.0 (+8.04) ->
        # 2x2 +63.7 (d=+13.77, P0=0.9988, WF3=[6.1,36.8,6.4], yrs=+4.3/+22.7/+13.3, d10=+12.5);
        # incremental vs CUR: d=+5.73, P=0.9932; 100% deterministic CH parity.
        is_big_pre = pre_bps >= 50.0
        is_sv = root == "SV"
        score = int(is_big_pre) + int(is_sv)
        if score == 2:
            conf = round(min(0.95, base_conf + 0.12), 4)
            size_note = f", увер. повыш. 1.6x (|Δ|={pre_bps:.0f}≥50 б.п. + SV)"
        elif score == 1:
            conf = round(base_conf, 4)
            size_note = f", увер. норм. 1.0x (|Δ|={pre_bps:.0f} б.п., {root})"
        else:
            conf = round(max(0.32, base_conf - 0.12), 4)
            size_note = f", увер. пониж. 0.4x (|Δ|={pre_bps:.0f}<50 б.п. + GD)"
        detections.append(
            AlphaLabDetection(
                signal_type="rk1_lo35_gdsv_1600_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Низкий RK режим (пред. день RK={prev_rk:.2f}≤3.50, Amaya 2015, 0 весов/дат) "
                    f"16:00 МСК GD/SV: рост 15:00→16:00 {pre_bps:+.0f} б.п.{size_note} — возврат (шорт)"
                ),
            )
        )
    return detections


def _compute_prev_5d_rqa(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    n_days: int = 5,
    min_returns_per_day: int = 40,
) -> float | None:
    """Compute strictly causal pooled ``n_days`` weekday Signed Realized Quarticity Asymmetry.

    Returns ``(sum(r+^4) - sum(r-^4)) / sum(r^4)`` over the prior ``n_days`` valid regular-session
    weekdays ``10:00..18:40 MSK`` (resampled to 10m bar-end closes, Sat/Sun skipped).
    """
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        if b.ts > cur_ts or not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= cur_day:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        bucket_end_10m = ((end_m + 9) // 10) * 10
        if 600 <= bucket_end_10m <= 1120:
            by_day.setdefault(d_iso, {})[bucket_end_10m] = float(b.close)
    valid_rets: list[list[float]] = []
    for d_iso in sorted(by_day, reverse=True):
        buckets = by_day[d_iso]
        keys = sorted(buckets)
        rets: list[float] = []
        for i in range(1, len(keys)):
            p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
            if p0 > 0.0 and p1 > 0.0:
                r = math.log(p1 / p0)
                if abs(r) < 0.08:
                    rets.append(r)
        if len(rets) >= min_returns_per_day:
            valid_rets.append(rets)
            if len(valid_rets) >= n_days:
                break
    if len(valid_rets) < n_days:
        return None
    pooled = [r for chunk in valid_rets for r in chunk]
    up4 = sum((r * r) * (r * r) for r in pooled if r > 0.0)
    dn4 = sum((r * r) * (r * r) for r in pooled if r < 0.0)
    tot4 = up4 + dn4
    if tot4 <= 1e-24:
        return None
    return (up4 - dn4) / tot4


def _compute_prev_rk_shock(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    n_days: int = 5,
    min_returns_per_day: int = 40,
) -> float | None:
    """Compute strictly causal Realized Kurtosis shock ``RK_1d / mean(RK_prev_n_days)``.

    Uses only prior valid regular-session weekdays ``10:00..18:40 MSK`` (10m bar-end closes,
    Sat/Sun skipped). Both ``RK_1d`` and the 5-day baseline include the latest ``n_days``
    completed weekdays (matching Iteration 39 Round 1 definition ``rk1 / mean(rk_prev5)``).
    """
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        if b.ts > cur_ts or not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= cur_day:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        bucket_end_10m = ((end_m + 9) // 10) * 10
        if 600 <= bucket_end_10m <= 1120:
            by_day.setdefault(d_iso, {})[bucket_end_10m] = float(b.close)
    valid_rks: list[float] = []
    for d_iso in sorted(by_day, reverse=True):
        buckets = by_day[d_iso]
        keys = sorted(buckets)
        rets: list[float] = []
        for i in range(1, len(keys)):
            p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
            if p0 > 0.0 and p1 > 0.0:
                r = math.log(p1 / p0)
                if abs(r) < 0.08:
                    rets.append(r)
        m = len(rets)
        if m >= min_returns_per_day:
            rv = sum(r * r for r in rets)
            if rv > 1e-12:
                rk = m * sum((r * r) * (r * r) for r in rets) / (rv * rv)
                valid_rks.append(rk)
                if len(valid_rks) >= n_days:
                    break
    if len(valid_rks) < n_days:
        return None
    mean_rk = sum(valid_rks) / len(valid_rks)
    if mean_rk <= 1e-6:
        return None
    return valid_rks[0] / mean_rk


def evaluate_rqa5_pos35_mxri_1600_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_prev_5d_rqa: float = 0.35,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_returns_per_day: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ④ 5-day RQA>=+0.35 16:00 MSK MX/RI continuation long.

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 31/31 1-minute executions (Iter 39):
    - Prior 5 valid weekdays pooled ``RQA_5d = (sum(r+^4) - sum(r-^4)) / sum(r^4) >= +0.35``.
    - Trigger once per weekday at ``16:00..16:05 MSK`` on causal front ``MX``/``RI`` contract
      after a ``+40 <= 15:00->16:00 <= +500 bps`` rally, continuing long over ``30/60/120m``
      (all 3 native horizons ``WF5=5/5``: ``30m +19.8 / 60m +32.8 / 120m +44.9``!).
    - 10m OOS (120m): ``n=31 (23d, d+=15/23), ALL +44.89, med +36.3, TR +28.0, OOS +68.3,``
      ``WR 76.9%, PF 19.03, D=0.378, t=+3.73, tcl=+2.65, WF5 5/5, 3/3 yrs+ (+38.5/+30.9/+63.8),``
      ``MX +60.7/RI +34.9, 5/5 weekdays+, 2x +34.29, d+10m +31.50, d2 +30.79, d3 +25.96,``
      ``LODO +35.76, LOTO +34.87, DAY +35.76 (P0=0.9987, P12=0.9667), TTL>=Sep26 n=4 +2.51,``
      ``EX-MACRO +47.08, EX-JUL +38.12, EX-THU +52.03, EX-FRI +38.08, EX-EOM28 +47.80,``
      ``14/18 plateau PASS, 0/31 overlap with all active detectors``.
    - Real 1m MOEX ISS (31/31): ``+0m +48.74 / +1m +49.40 / +2m +47.60 / +5m +45.39 / +10m +36.64``.
    - Live CH 5m parity (n=110): ``VWAP corr=0.630 agree=83.6%, CLOSE agree=73.6%``.
      Controls: ``RQA_5d<0.35 = -13.15 (2/5)``, ``FADE = -17.49``, ``OOU = -9.92 (2/5)``.
      Remains SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_returns_per_day * 5 + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 890 <= b_end_m <= 900:
                anchor_bar = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        prev_rqa5 = _compute_prev_5d_rqa(bars, cur.ts, n_days=5, min_returns_per_day=min_returns_per_day)
        if prev_rqa5 is None or prev_rqa5 < min_prev_5d_rqa:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.90,
                0.60
                + 0.16 * min((prev_rqa5 - min_prev_5d_rqa) / 0.45, 1.0)
                + 0.10 * min((pre_bps - min_pre_bps) / 100.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="rqa5_pos35_mxri_1600_cont_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"RQA-5д режим (RQA_5d={prev_rqa5:+.2f}≥+0.35, 0 весов/дат) 16:00 МСК "
                    f"MX/RI: импульс 15:00→16:00 {pre_bps:+.0f} б.п. — продолжение (лонг)"
                ),
            )
        )
    return detections


def evaluate_rkshk_hi150_nofx4_1130_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rk_shock: float = 1.50,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_returns_per_day: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ④ RK-shock >= 1.50 11:30 MSK NOFX4 fade short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 33/33 1-minute executions (Iter 39):
    - Realized Kurtosis shock ``RK_1d / mean(RK_prev5) >= 1.50`` (tail-risk spike reversion;
      0 weights, 0 macro dates).
    - Trigger once per weekday at ``11:30..11:35 MSK`` on causal front ``GD/MX/RI/SV`` contract
      after a ``+40 <= 10:30->11:30 <= +500 bps`` rally, fading short over ``120m``.
    - 10m OOS (120m): ``n=33 (27d, d+=20/27), ALL +27.26, med +26.6, TR +29.7, OOS +23.9,``
      ``WR 64.3%, PF 4.67, D=0.368, t=+3.38, tcl=+2.88, WF5 5/5, m=17/19,``
      ``3/3 yrs+ (+37.2/+16.8/+32.8), 4/4 roots+ (GD +15.9/MX +40.8/RI +28.3/SV +21.8),``
      ``5/5 weekdays+, 2x +16.57, d+10m +19.88, d+20m +20.80, d2 +19.00, d3 +15.48,``
      ``LODO +22.72, LOTO +22.18, DAY +26.01 (P0=0.9990, P12=0.9510), TTL>=Sep26 n=8 +20.98,``
      ``EX-MACRO +26.84 (5/5)``; strict NOOV vs ``bpv_j25`` & ``rsj5_neg12`` ``n=23 +17.71 (5/5)``.
    - Real 1m MOEX ISS (33/33): ``+0m +22.82 / +1m +23.49 / +2m +20.56 / +5m +18.41 / +10m +17.95``.
    - Live CH 5m parity (n=220): ``VWAP agree=85.5%, CLOSE agree=85.0%``.
      Controls: ``RK_shock<1.50 = -6.02 (1/5)``, ``CONT = -1.81``, ``SIDE_L = -19.76``.
      Remains SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "MX", "RI", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_returns_per_day * 5 + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (690 <= cur_end_m <= 695):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 625 <= b_end_m <= 635 and anchor_bar is None:
                anchor_bar = b
            if 690 <= b_end_m <= 695:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        rk_shock = _compute_prev_rk_shock(bars, cur.ts, n_days=5, min_returns_per_day=min_returns_per_day)
        if rk_shock is None or rk_shock < min_rk_shock:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.88,
                0.56
                + 0.16 * min((rk_shock - min_rk_shock) / 1.0, 1.0)
                + 0.10 * min((pre_bps - min_pre_bps) / 100.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="rkshk_hi150_nofx4_1130_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"RK-шок режим (RK_1д/RK_5д={rk_shock:.2f}≥1.50, 0 весов/дат) 11:30 МСК "
                    f"GD/MX/RI/SV: рост 10:30→11:30 {pre_bps:+.0f} б.п. — возврат (шорт)"
                ),
            )
        )
    return detections


def _compute_prev_d_rsj(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    n_days: int = 5,
    min_returns_per_day: int = 40,
) -> float | None:
    """Compute strictly causal Semivariance Regime Shift ``RSJ_1d - mean(RSJ_prev_n_days)``.

    Uses the prior ``n_days`` valid regular-session weekdays ``10:00..18:40 MSK`` (resampled to
    10m bar-end closes, Sat/Sun skipped; ``mean`` includes the most recent prior day, matching
    ``iter39_round1`` / ``iter40_round3`` research parity).
    """
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        if b.ts > cur_ts or not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= cur_day:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        bucket_end_10m = ((end_m + 9) // 10) * 10
        if 600 <= bucket_end_10m <= 1120:
            by_day.setdefault(d_iso, {})[bucket_end_10m] = float(b.close)
    daily_rsj: list[float] = []
    for d_iso in sorted(by_day, reverse=True):
        buckets = by_day[d_iso]
        keys = sorted(buckets)
        rets: list[float] = []
        for i in range(1, len(keys)):
            p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
            if p0 > 0.0 and p1 > 0.0:
                r = math.log(p1 / p0)
                if abs(r) < 0.08:
                    rets.append(r)
        if len(rets) < min_returns_per_day:
            continue
        rv = sum(r * r for r in rets)
        if rv <= 1e-12:
            continue
        up2 = sum(r * r for r in rets if r > 0.0)
        dn2 = sum(r * r for r in rets if r < 0.0)
        daily_rsj.append((up2 - dn2) / rv)
        if len(daily_rsj) >= n_days:
            break
    if len(daily_rsj) < n_days:
        return None
    mean_rsj5 = sum(daily_rsj) / float(n_days)
    return daily_rsj[0] - mean_rsj5


def evaluate_drsj_pos25_mxri_1600_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_d_rsj: float = 0.25,
    min_pre_bps: float = 30.0,
    max_pre_bps: float = 500.0,
    min_returns_per_day: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ④ ``d_rsj >= +0.25`` 16:00 MSK MX/RI continuation long.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 32/32 1m executions, CH 5m parity,
    and blind CORE-10 equities (Iter 40):
    - Prior 5 valid weekdays Semivariance Regime Shift ``RSJ_1d - mean(RSJ_5d) >= +0.25``.
    - Trigger once per weekday at ``16:00..16:05 MSK`` on causal front ``MX``/``RI`` contract
      after a ``+30 <= 15:00->16:00 <= +500 bps`` rally, continuing long (native horizon ``120m``).
    - 10m OOS (120m): ``n=32 (25d, d+=17/25), ALL +31.26, med +37.4, TR +27.1, OOS +37.35,``
      ``WR 69.2%, PF 2.90, D=0.291, t=+2.55, tcl=+2.18, WF5 5/5 [22.8, 33.7, 25.1, 52.3, 24.6],``
      ``3/3 yrs+ (+22.8/+29.1/+37.4), MX +20.1/RI +41.1, 5/5 weekdays+, 2x +20.67, d+10m +22.90,``
      ``drop2 +20.68, drop3 +14.75, LODO +26.17, LOTO_min +20.13, DAY +28.40 (P0=0.986, P12=0.908),``
      ``TTL>=Sep26 n=4 +55.35, EX-MACRO +31.26, EX-THU +36.46, EX-EOM28 +27.46, 5/5 plateau PASS``.
    - 81.3% orthogonal to ``rqa5_pos35_mxri_1600_cont_long`` (6/32 overlap; EX-F1 n=26 +22.40, WF5 5/5).
    - Real 1m MOEX ISS (32/32): ``+0m +28.62 / +1m +26.75 / +2m +26.90 / +5m +28.43 / +10m +23.06``.
    - Live CH 5m parity (n=110): ``VWAP corr=0.765 agree=80.9%, CLOSE corr=0.766 agree=77.3%``.
    - Blind CORE-10 equities (15:10->16:10->18:10): ``+19.27 (n=84) vs -8.30 (n=1039)``.
      Remains SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_returns_per_day * 5 + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 890 <= b_end_m <= 900:
                anchor_bar = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        d_rsj = _compute_prev_d_rsj(bars, cur.ts, n_days=5, min_returns_per_day=min_returns_per_day)
        if d_rsj is None or d_rsj < min_d_rsj:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.90,
                0.60
                + 0.16 * min((d_rsj - min_d_rsj) / 0.40, 1.0)
                + 0.10 * min((pre_bps - min_pre_bps) / 100.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="drsj_pos25_mxri_1600_cont_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Сдвиг RSJ (dRSJ={d_rsj:+.2f}≥+0.25, 0 весов/дат) 16:00 МСК "
                    f"MX/RI: импульс 15:00→16:00 {pre_bps:+.0f} б.п. — продолжение (лонг)"
                ),
            )
        )
    return detections


def _compute_weekday_10m_ranges_bps(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    start_end_m: int,
    stop_end_m: int,
    min_bars_per_day: int,
) -> tuple[list[float], list[float]]:
    """Return ``(prior_weekday_ranges_bps, cur_day_prices)`` using 10m-resampled bar-end closes."""
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day: dict[str, list[float]] = {}
    cur_pxs: list[float] = []
    for b in bars:
        if not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if not (start_end_m <= b_end_m <= stop_end_m) or b_end_m % 10 != 0:
            continue
        d_str = bmsk.strftime("%Y-%m-%d")
        if d_str == cur_day:
            cur_pxs.append(b.close)
        elif d_str < cur_day:
            by_day.setdefault(d_str, []).append(b.close)

    ranges: list[float] = []
    for d_str in sorted(by_day):
        pxs = by_day[d_str]
        if len(pxs) < min_bars_per_day:
            continue
        hi = max(pxs)
        lo = min(pxs)
        if lo <= 0.0:
            continue
        rng = math.log(hi / lo) * 10_000.0
        if 0.0 < rng < 1200.0:
            ranges.append(rng)
    return ranges, cur_pxs


def evaluate_wide7_mxri_1405_cont_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    lookback_days: int = 7,
    min_pre_bps: float = 25.0,
    max_pre_bps: float = 500.0,
    min_bars_per_day: int = 15,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+⑦ ``wide7`` 14:05 MSK post-clearing MX/RI continuation.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 52/52 real 1m post-clearing executions,
    and UTC->MSK ClickHouse 5m->10m parity (Iter 41):
    - Prior weekday regular-session (10:00..18:40 MSK, 10m-resampled) range is the widest
      of the last 7 valid weekdays (``wide7``).
    - Trigger once per weekday at ``14:05..14:10 MSK`` (first post-clearing fill) on causal
      front ``MX``/``RI`` contract after ``25 <= |13:30->14:00 MSK| <= 500 bps``; follow direction.
    - 10m OOS (180m): ``n=52 (44d, d+=27/44), ALL +46.22, med +33.6, TR +44.5, OOS +48.78,``
      ``WR 52.4%, PF 3.08, D=0.224, t=+3.33, tcl=+2.82, WF5 5/5 [24.9, 63.1, 45.3, 52.8, 45.1],``
      ``3/3 yrs+ (+46.0/+55.0/+37.6), MX +51.2/RI +42.3, L +52.4/S +43.0, EDT +34.5/EST +81.4,``
      ``2x +35.62, d+10m +38.28, d+20m +36.00, drop2 +35.20, drop3 +31.32, LODO +40.46,``
      ``LOTO +42.28, DAY +44.06 (P0=0.9993, P12=0.9837), TTL>=Sep26 n=6 +7.06, EX-MACRO +47.31,``
      ``EX-EOM28 +53.43, EX-QEXP +50.07, placebo non-wide7 n=228 -8.86 (+55.1 bp spread)``.
    - Real 1m MOEX ISS post-clearing (52/52): ``14:05 h=180m ALL +42.5, TR +41.5, OOS +43.9,``
      ``WR 57.1%, PF 2.63, D=0.22, WF5 5/5, 3/3 yrs+ (+45.6/+49.0/+33.7), L +55.8/S +35.4;``
      ``h=120m ALL +13.1, TR +16.9, OOS +7.6, WR 57.1%, PF 1.32, WF5 4/5``.
    - Live CH 5m->10m parity: ``VWAP agree=294/318 (92.5%), CLOSE agree=293/318 (92.1%)``.
      Caveat: native peak at ``180m`` (``120m`` 2026 TTL ``-5.0``); SHADOW-only under 0/5 guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_bars_per_day * lookback_days + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (845 <= cur_end_m <= 850):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        pre_close_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 800 <= b_end_m <= 810:
                anchor_bar = b
            if 835 <= b_end_m <= 840:
                pre_close_bar = b
            if 845 <= b_end_m <= 850:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        ref_bar = pre_close_bar if pre_close_bar is not None else cur
        pre_bps = math.log(ref_bar.close / anchor_bar.close) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_pre_bps or abs(pre_bps) > max_pre_bps:
            continue
        ranges, _ = _compute_weekday_10m_ranges_bps(
            bars,
            cur.ts,
            start_end_m=600,
            stop_end_m=1120,
            min_bars_per_day=min_bars_per_day,
        )
        if len(ranges) < lookback_days:
            continue
        last_rng = ranges[-1]
        max_n_rng = max(ranges[-lookback_days:])
        if last_rng < max_n_rng:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(min(0.90, 0.62 + 0.16 * min((abs(pre_bps) - min_pre_bps) / 100.0, 1.0)), 4)
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="wide7_mxri_1405_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Широкий день wide7 (диап. {last_rng:.0f} б.п., макс. 7д, 0 весов/дат) "
                        f"14:05 МСК MX/RI: импульс 13:30→14:00 {pre_bps:+.0f} б.п. — продолжение (лонг)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="wide7_mxri_1405_cont_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Широкий день wide7 (диап. {last_rng:.0f} б.п., макс. 7д, 0 весов/дат) "
                        f"14:05 МСК MX/RI: импульс 13:30→14:00 {pre_bps:+.0f} б.п. — продолжение (шорт)"
                    ),
                )
            )
    return detections


def evaluate_wide150_nofx4_1405_cont_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    lookback_days: int = 20,
    min_prior_days: int = 15,
    min_am_ratio: float = 1.50,
    min_drop_bps: float = 40.0,
    max_drop_bps: float = 500.0,
    min_am_bars: int = 10,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+⑦ expanded morning coil ``wide150`` 14:05 MSK NOFX4 short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 54/54 real 1m post-clearing executions,
    and UTC->MSK ClickHouse 5m->10m parity (Iter 41):
    - Morning session range (``10:00..13:50 MSK``, 10m-resampled) >= ``1.50x`` trailing
      20-weekday median morning range (at least 15 prior valid weekdays).
    - Trigger once per weekday at ``14:05..14:10 MSK`` on causal front ``GD/MX/RI/SV``
      contract after ``-500 <= 13:30->14:00 MSK <= -40 bps`` drop; continue short.
    - 10m OOS (180m): ``n=54 (41d, d+=25/41), ALL +42.05, med +37.5, TR +51.2, OOS +28.67,``
      ``WR 68.2%, PF 1.93, D=0.196, t=+2.87, tcl=+2.65, WF5 5/5 [56.5, 92.9, 4.8, 28.9, 28.4],``
      ``3/3 yrs+ (+77.5/+36.8/+27.1), 4/4 roots+ (GD +19.3/MX +30.5/RI +74.7/SV +27.7),``
      ``EDT +39.8/EST +47.4, 2x +31.33, d+10m +23.79, d+20m +29.94, drop2 +31.45, drop3 +27.49,``
      ``LODO +36.17, LOTO +27.03, DAY +44.10 (P0=0.9967, P12=0.9823), TTL>=Sep26 n=4 +67.92,``
      ``EX-MACRO +36.02, EX-QEXP +42.61, EX-wide7 n=42 +27.17, 7/18 plateau PASS, placebo -5.13``.
    - Native 120m (10m): ``ALL +29.7, TR +42.4, OOS +11.3, WR 63.6%, PF 1.31, WF5 5/5, TTL +73.0``.
    - Real 1m MOEX ISS post-clearing (54/54): ``14:05 h=180m ALL +39.0, TR +55.8, OOS +14.5,``
      ``WR 68.2%, PF 1.41, D=0.19, WF5 5/5, 3/3 yrs+ (+86.8/+35.8/+14.9); h=120m ALL +19.0``.
    - Live CH 5m->10m parity: ``CLOSE agree=222/240 (92.5%, corr=0.903), VWAP agree=221/240 (92.1%, corr=0.912)``.
      Remains SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "MX", "RI", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_am_bars * (min_prior_days + 1) + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (845 <= cur_end_m <= 850):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        pre_close_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 800 <= b_end_m <= 810:
                anchor_bar = b
            if 835 <= b_end_m <= 840:
                pre_close_bar = b
            if 845 <= b_end_m <= 850:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        ref_bar = pre_close_bar if pre_close_bar is not None else cur
        pre_bps = math.log(ref_bar.close / anchor_bar.close) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps > -min_drop_bps or pre_bps < -max_drop_bps:
            continue
        am_ranges, cur_am_pxs = _compute_weekday_10m_ranges_bps(
            bars,
            cur.ts,
            start_end_m=600,
            stop_end_m=830,
            min_bars_per_day=min_am_bars,
        )
        if len(am_ranges) < min_prior_days or len(cur_am_pxs) < min_am_bars:
            continue
        med_am = float(statistics.median(am_ranges[-lookback_days:]))
        cur_lo = min(cur_am_pxs)
        if med_am <= 1.0 or cur_lo <= 0.0:
            continue
        cur_am_rng = math.log(max(cur_am_pxs) / cur_lo) * 10_000.0
        coil_ratio = cur_am_rng / med_am
        if not math.isfinite(coil_ratio) or coil_ratio < min_am_ratio:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.90,
                0.62
                + 0.14 * min((coil_ratio - min_am_ratio) / 0.80, 1.0)
                + 0.10 * min((abs(pre_bps) - min_drop_bps) / 80.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="wide150_nofx4_1405_cont_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Расширенное утро wide150 (AM={coil_ratio:.2f}x≥1.50x мед20, 0 весов/дат) "
                    f"14:05 МСК GD/MX/RI/SV: пробой 13:30→14:00 {pre_bps:+.0f} б.п. — продолжение (шорт)"
                ),
            )
        )
    return detections


def evaluate_prev_r_gt150_mxri_1130_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    lookback_days: int = 20,
    min_prior_days: int = 15,
    min_rng_ratio: float = 1.50,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_bars_per_day: int = 15,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+⑦ expanded-prior-day (``>=1.50x med20``) 11:30 MSK MX/RI fade.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 84/84 real 1m executions, and true UTC->MSK
    ClickHouse 5m parity (Iter 42):
    - Prior weekday regular-session (``10:00..18:40 MSK``, 10m-resampled) log range >= ``1.50x``
      trailing 20-weekday median range (at least 15 prior valid weekdays).
    - Trigger once per weekday at ``11:30..11:35 MSK`` on causal front ``MX``/``RI`` contract
      after ``40 <= |10:30->11:30 MSK| <= 500 bps``; fade overextension (mean reversion).
    - 10m OOS (180m): ``n=84 (61d, d+=37/61), ALL +26.14, TR +29.7, OOS +20.96, WR 61.8%, PF 1.94,``
      ``D=0.141, t=+2.78, tcl=+2.32, WF5 5/5 [13.8, 35.0, 39.3, 5.1, 36.9], 3/3 yrs+ (+21.8/+26.6/+28.6),``
      ``L(40) +17.8/S(44) +33.7, LOTO_min +17.62 (MX +34.3/RI +17.6), 2x +15.55, d+10m +27.52,``
      ``d+20m +25.09, drop2 +17.13, drop3 +13.79, DAY +25.73 (P0=0.9928, P12=0.8972, LODO +22.24),``
      ``TTL>=Sep26 n=7 +12.34, EX-WIDE7 n=36 +31.03, NOOV vs rkshk_1130 n=55 +35.1, 58/60 plateau+,``
      ``OPP -47.3, placebo non-gt150 -9.9 (+36.0 bp spread), OOU -14.6``.
    - Real 1m MOEX ISS (84/84): ``180m +0m:+29.7 -> +1m:+27.6 -> +2m:+24.3 -> +5m:+27.6 -> +10m:+31.8,``
      ``3/3 yrs+ (+28.2/+29.9/+30.5), TR +34.71, OOS +22.35, WR 55.9%, PF 1.99, D=0.142, WF5 5/5,``
      ``2x +19.11, TTL +16.02 (7), L +20.2/S +38.3; 120m +0m:+20.0 -> +10m:+18.1 (L +19.2/S +20.6)``.
    - Live CH 5m UTC->MSK parity: ``ALL6/VWAP 257/276 (93.1%, prec 76.8%, rec 87.8%, corr=0.8838)``,
      ``MX_RI/VWAP 79/92 (85.9%, rec 80.0%, corr=0.7527)``. Remains SHADOW-only (0/5 guard).
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_bars_per_day * min_prior_days + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (690 <= cur_end_m <= 695):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 625 <= b_end_m <= 630:
                anchor_bar = b
            if 690 <= b_end_m <= 695:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = math.log(cur.close / anchor_bar.close) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_pre_bps or abs(pre_bps) > max_pre_bps:
            continue
        ranges, _ = _compute_weekday_10m_ranges_bps(
            bars,
            cur.ts,
            start_end_m=600,
            stop_end_m=1120,
            min_bars_per_day=min_bars_per_day,
        )
        if len(ranges) < min_prior_days:
            continue
        med_rng = float(statistics.median(ranges[-lookback_days:]))
        if med_rng <= 1.0:
            continue
        rng_ratio = ranges[-1] / med_rng
        if not math.isfinite(rng_ratio) or rng_ratio < min_rng_ratio:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.90,
                0.62
                + 0.14 * min((rng_ratio - min_rng_ratio) / 0.80, 1.0)
                + 0.10 * min((abs(pre_bps) - min_pre_bps) / 100.0, 1.0),
            ),
            4,
        )
        if pre_bps < 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="prev_r_gt150_mxri_1130_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Расширенный вчерашний день (диап. {rng_ratio:.2f}x≥1.50x мед20, 0 весов/дат) "
                        f"11:30 МСК MX/RI: снижение 10:30→11:30 {pre_bps:+.0f} б.п. — отскок (лонг)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="prev_r_gt150_mxri_1130_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Расширенный вчерашний день (диап. {rng_ratio:.2f}x≥1.50x мед20, 0 весов/дат) "
                        f"11:30 МСК MX/RI: рост 10:30→11:30 {pre_bps:+.0f} б.п. — откат (шорт)"
                    ),
                )
            )
    return detections


def evaluate_nr4_mxri_1630_cont_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    lookback_days: int = 4,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_bars_per_day: int = 15,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+⑦ Crabel (1990) ``NR4`` 16:30 MSK MX/RI continuation.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 54/54 real 1m executions, and true UTC->MSK
    ClickHouse 5m parity (Iter 42):
    - Prior weekday regular-session (``10:00..18:40 MSK``, 10m-resampled) log range <= min of
      last 4 valid weekdays (``NR4`` compression; 0/54 overlap with ``wide7_mxri_1405_cont_*``).
    - Trigger once per weekday at ``16:30..16:35 MSK`` (fixed MSK; US DST ``09:30 ET`` failed at +6.1)
      on causal front ``MX``/``RI`` contract after ``40 <= |15:30->16:30 MSK| <= 500 bps``; follow direction.
    - 10m OOS (180m): ``n=54 (45d, d+=31/45), ALL +22.86, TR +24.6, OOS +20.41, WR 54.5%, PF 2.47,``
      ``D=0.286, t=+2.80, tcl=+2.85, WF5 5/5 [33.4, 24.7, 16.3, 7.4, 33.4], 3/3 yrs+ (+34.7/+21.2/+20.4),``
      ``EDT +23.0/EST +22.6, 2x +12.27, d+10m +23.67, d+20m +12.82, drop2 +14.72, drop3 +12.17,``
      ``DAY +25.24 (P0=0.9995, P12=0.9383, LODO +20.93), TTL>=Sep26 n=9 +19.42, NOOV_WIN +22.6 (50),``
      ``5/5 weekdays+, OPP -44.1, placebo non-NR4 +1.8, OOU -1.6, BR -11.5``.
    - Real 1m MOEX ISS (54/54): ``180m +0m:+20.9 -> +1m:+20.0 -> +2m:+21.3 -> +5m:+25.1 -> +10m:+22.6,``
      ``3/3 yrs+ (+34.3/+17.1/+20.1), TR +21.42, OOS +20.14, WR 54.5%, PF 2.39, D=0.276, WF5 5/5,``
      ``2x +10.31, TTL +20.72 (9), EDT +21.5/EST +19.5``.
    - Live CH 5m UTC->MSK parity: ``MX_RI/VWAP 102/114 (89.5%, prec 82.1%, rec 76.7%)``,
      ``MX_RI/CLOSE 100/114 (87.7%, prec 78.6%, rec 73.3%)``.
      Caveats: peak at ``180m`` (``120m`` +6.5), ``L +33.5 >> S +2.6``, narrower plateau (25/60+);
      strictly SHADOW-only under 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_bars_per_day * lookback_days + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (990 <= cur_end_m <= 995):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 925 <= b_end_m <= 930:
                anchor_bar = b
            if 990 <= b_end_m <= 995:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = math.log(cur.close / anchor_bar.close) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_pre_bps or abs(pre_bps) > max_pre_bps:
            continue
        ranges, _ = _compute_weekday_10m_ranges_bps(
            bars,
            cur.ts,
            start_end_m=600,
            stop_end_m=1120,
            min_bars_per_day=min_bars_per_day,
        )
        if len(ranges) < lookback_days:
            continue
        last_rng = ranges[-1]
        if last_rng > min(ranges[-lookback_days:]):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(min(0.90, 0.62 + 0.16 * min((abs(pre_bps) - min_pre_bps) / 100.0, 1.0)), 4)
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="nr4_mxri_1630_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Сжатие NR4 (диап. {last_rng:.0f} б.п., мин. 4д, 0 весов/дат) "
                        f"16:30 МСК MX/RI: импульс 15:30→16:30 {pre_bps:+.0f} б.п. — продолжение (лонг)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="nr4_mxri_1630_cont_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Сжатие NR4 (диап. {last_rng:.0f} б.п., мин. 4д, 0 весов/дат) "
                        f"16:30 МСК MX/RI: импульс 15:30→16:30 {pre_bps:+.0f} б.п. — продолжение (шорт)"
                    ),
                )
            )
    return detections


# Iteration 43 frozen Track ⑤ meta-labeler (López de Prado 2018) on CORE-25 10.5m GAP fade.
# Trained strictly on first 60% chronological split (n=1162, lam=150, q=0.85) with zero bias
# features: (prev_rng_ratio, signed_morn_ret_bps, same_dir_breadth).
ML_GAP_FADE_CORE3_MODEL = FrozenLogisticModel(
    feature_names=("prev_rng_rat", "s_morn_ret", "same_dir_breadth"),
    means=(1.264618, -43.617869, 0.758417),
    stds=(0.761755, 75.011381, 0.217470),
    weights=(0.079056, 0.103685, 0.116427),
    intercept=-0.194209,
    prob_threshold=0.484691,
)


def evaluate_ml_gap_fade_core3_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 20.0,
    min_abs_gap_bps: float = 80.0,
    max_abs_gap_bps: float = 500.0,
    min_prev_main_bars: int = 40,
    min_hist_days: int = 5,
    max_signals_per_day: int = 3,
    model: FrozenLogisticModel = ML_GAP_FADE_CORE3_MODEL,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 43 Track ⑤ 3-feature L2 meta-labeler for CORE-25 10:45 MSK gap-up fade short.

    Uses ``ML_GAP_FADE_CORE3_MODEL`` (pure-stdlib L2-IRLS, zero direction weights, ``CAP-3/day``)
    over the ``10:45..10:50 MSK`` CORE-25 ``+80 <= gap_close <= +500 bps`` gap-up fade pool
    (long side withheld before deploy after TTL audit revealed ``2026-09..12 n=27 -32.06 bp, WR 40.7%``
    driven solely by Aug +127.5):
    - Features: (1) ``prev_rng_rat`` = prior weekday log range / 20d median range,
      (2) ``s_morn_ret`` = fade-signed morning return ``-(10:00->10:45 MSK)`` (bps),
      (3) ``same_dir_breadth`` = share of present CORE-25 stocks gapping up together.
    - 10.5m CORE-25 ClickHouse 5m (222 weekdays ``2026-02-16..12-24``, 14 bps TQBR cost, h=120m):
      ``SHORT CAP-3/day: ALL n=90 (40d) +22.74 (WR 65.6%, WF5 4/5); TR (<=Aug14) n=47 +0.15 (WR 51.1%);``
      ``OOS (>=Aug15) n=43 (18d) +47.44 (WR 81.4%, WF5 5/5); TTL (>=Sep01) n=33 (14d) +32.77``
      ``(WR 75.8%, WF5 5/5, 6 straight positive months Jul..Dec 2026: +16.9/+79.5/+43.1/+20.5/+48.0/+27.0)``.
    - Full 2-sided uncapped meta-model diagnostics: ``ALL n=335 +23.94, OOS n=160 +32.97 (PF 2.84),``
      ``blind SC->FTB n=157 +33.99 (PF 2.92), NOOV (excl. GAP_SBN/IDOV10) OOS +24.48 (134),``
      ``12/12 lam x q plateau PASS, OPP -51.94.``
      Caveats: 10.5m window (not 3yr), weak at ``30m/60m``; native ``120m`` SHADOW-only under 0/5 live guard.
    """
    candidates_raw: list[tuple[str, TradeBar5m, float, float, float]] = []
    day_gaps: dict[str, float] = {}
    today_key: str | None = None

    for inst in sorted(bars_by_inst):
        if inst not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_main_bars + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_hm = msk.hour * 100 + msk.minute
        if not (1045 <= cur_hm <= 1050):
            continue
        inst_day = msk.strftime("%Y-%m-%d")
        if today_key is None:
            today_key = inst_day
        elif inst_day != today_key:
            continue

        main_by_day: dict[str, list[tuple[int, TradeBar5m]]] = {}
        for b in bars:
            bm = b.ts + timedelta(hours=3)
            if bm.weekday() >= 5:
                continue
            b_hm = bm.hour * 100 + bm.minute
            if 1000 <= b_hm <= 1845:
                main_by_day.setdefault(bm.strftime("%Y-%m-%d"), []).append((b_hm, b))
        today_main = main_by_day.get(inst_day)
        if not today_main or today_main[-1][1].ts != cur.ts:
            continue
        if sum(1 for hm, _ in today_main if 1045 <= hm <= 1050) != 1:
            continue

        valid_prev_days = [
            dk for dk in sorted(main_by_day) if dk < inst_day and len(main_by_day[dk]) >= min_prev_main_bars
        ]
        if len(valid_prev_days) < min_hist_days:
            continue
        prev_main = main_by_day[valid_prev_days[-1]]
        prev_close = prev_main[-1][1].close
        if prev_close <= 0.0:
            continue
        gap_bps = (cur.close / prev_close - 1.0) * 10_000.0
        if not math.isfinite(gap_bps):
            continue
        day_gaps[inst] = gap_bps

        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        if not (min_abs_gap_bps <= gap_bps <= max_abs_gap_bps):
            continue

        ranges_bps: list[float] = []
        for dk in valid_prev_days[-20:]:
            closes = [b.close for _, b in main_by_day[dk] if b.close > 0.0]
            hi, lo = max(closes), min(closes)
            if hi > 0.0 and lo > 0.0:
                ranges_bps.append(max(10.0, math.log(hi / lo) * 10_000.0))
        if len(ranges_bps) < min_hist_days:
            continue
        med_rng = statistics.median(ranges_bps[:-1]) if len(ranges_bps) >= 6 else statistics.median(ranges_bps)
        prev_rng_rat = ranges_bps[-1] / max(med_rng, 10.0)
        morn_open = today_main[0][1].close
        morn_ret = (cur.close / morn_open - 1.0) * 10_000.0 if morn_open > 0.0 else 0.0
        candidates_raw.append((inst, cur, gap_bps, prev_rng_rat, morn_ret))

    if not candidates_raw or not day_gaps:
        return []

    scored: list[tuple[float, AlphaLabDetection]] = []
    n_gaps = len(day_gaps)
    for inst, cur, gap_bps, prev_rng_rat, morn_ret in candidates_raw:
        same_dir_breadth = sum(1 for g in day_gaps.values() if g > 0.0) / n_gaps
        s_morn_ret = -morn_ret
        prob = model.predict_proba((prev_rng_rat, s_morn_ret, same_dir_breadth))
        if prob < model.prob_threshold:
            continue
        ticker = inst.split("_", maxsplit=1)[0]
        conf = round(min(0.92, max(0.55, prob + 0.12)), 4)
        det = AlphaLabDetection(
            signal_type="ml_gap_fade_core3_short",
            ticker=ticker,
            direction="short",
            entry_price=cur.close,
            target_price=round(cur.close * 0.992, 6),
            stop_price=round(cur.close * 1.006, 6),
            confidence_score=conf,
            reason_ru=(
                f"ML GAP-fade CORE-25 (p={prob:.3f}≥{model.prob_threshold:.3f}, "
                f"гэп {gap_bps:+.0f} б.п., rng={prev_rng_rat:.2f}x, утро {morn_ret:+.0f} б.п., "
                f"ширина {same_dir_breadth:.0%}) — откат (шорт, 120м)"
            ),
        )
        scored.append((prob, det))

    scored.sort(key=lambda item: (-item[0], item[1].ticker))
    return [det for _, det in scored[:max_signals_per_day]]


def evaluate_bpv_j_lo05_gdsv_1600_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_jump_share: float = 0.05,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④ BNS pure-diffusion (J<=0.05) 16:00 MSK GD/SV fade short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 88/88 paginated real 1m executions, and
    UTC->MSK ClickHouse 5m parity (Iter 43):
    - Prior-weekday regular session (``10:00..18:40 MSK``, 10m-resampled) BNS (2004) Bipower
      Variation jump share ``J = max(0, RV - BV) / RV <= 0.05`` (pure continuous diffusion).
    - Trigger once per weekday at ``16:00..16:05 MSK`` on causal front ``GD``/``SV`` contract
      after a ``+40 <= 15:00->16:00 MSK <= +500 bps`` rally; fade short over ``120m``.
    - 10m OOS (120m): ``n=88 (80d, d+=46/80), ALL +31.95, med +29.9, TR +22.6, OOS +45.42,``
      ``WR 69.4%, PF 3.15, D=0.174, t=+2.88, tcl=+2.15, WF5 5/5, 3/3 yrs+ (+27.1/+24.0/+40.7),``
      ``2x +21.08, d+10m +21.68, d+20m +18.94, drop2 +22.92, drop3 +19.88, LODO +27.50,``
      ``LOTO +21.72, DAY +24.83 (P0=0.9893, P12=0.8597), 5/5 weekdays+, GD +21.7/SV +36.0,``
      ``TTL>=Sep26 n=17 +42.4, EX-MAC +31.95, OPP -41.3, PL +2.5, OOU -12.0, 52/60 pos (27/60 PASS).``
    - Paginated real 1m MOEX ISS (88/88): ``120m ALL +28.93, TR +21.8, OOS +39.16, WR 63.9%,``
      ``WF5 5/5, 2x +18.2, TTL +46.0(17), 3/3 yrs+ (+21.4/+26.4/+35.9); delays +0m:+28.93 ->``
      ``+1m:+28.53 -> +2m:+26.25 -> +5m:+23.03 -> +10m:+18.84; 60m ALL +15.80, WF5 4/5.``
    - Strict ``NOOV`` (excl. both ``rk1_lo35_gdsv_1600`` & ``rsj_pos20_gdsv_1600``):
      ``10m n=40 (37d) ALL +20.13, TR +17.1, OOS +24.68, WR 68.8%, PF 2.18, WF5 4/5, 3/3 yrs+;``
      ``paginated 1m h=120m n=40 +14.30``.
    - Live CH 5m UTC->MSK parity (GDSV): ``CLOSE agree=83/118 (70.3%, prec 72.6%, rec 71.4%,``
      ``corr=+0.663)``, ``VWAP agree=73/118 (61.9%, prec 62.2%, rec 73.0%)``.
      Caveat: ``48/88`` overlaps ``rk1_1600``/``rsj_pos20_1600``; SHADOW-only under 0/5 live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_returns + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 890 <= b_end_m <= 900:
                anchor_bar = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = math.log(cur.close / anchor_bar.close) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        jump_share = _compute_prev_day_bpv_jump_share(bars, cur.ts, min_returns=min_prev_returns)
        if jump_share is None or jump_share > max_jump_share:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.90,
            0.62
            + 0.14 * min((max_jump_share - jump_share) / max(max_jump_share, 0.01), 1.0)
            + 0.12 * min((pre_bps - min_pre_bps) / 100.0, 1.0),
        )
        # Iter 74 zero-drop peer-vote consolidation sizing (EX-CBR real 1m n=71, no drops):
        # Peer active (prev_rk<=3.5 OR prev_rsj>=0.20 OR er_am12<=0.15) -> 1.4x (+0.05 conf),
        # else (isolated ONLY bpv_j_lo05, avg=-15.6 bps WR=38.1%) -> 0.6x (-0.04 conf).
        # 50/21 hi=+57.9 lo=-15.6 d=+10.5 bps P=1.0000 WF3=[11.2, 21.0, 1.1];
        # CH 5m->10m parity: union Prec=82.6% Rec=74.0% Acc=70.4% (er_am12 corr=+0.7619 Acc=84.5%).
        prev_rk = _compute_prev_day_rk(bars, cur.ts, min_returns=min_prev_returns)
        prev_rsj = _compute_prev_day_rsj(bars, cur.ts, min_returns=min_prev_returns)
        er_am12 = _compute_er_am12_10m(bars, day_msk)
        vote_flags = [
            prev_rk <= 3.5 if prev_rk is not None else None,
            prev_rsj >= 0.20 if prev_rsj is not None else None,
            er_am12 <= 0.15 if er_am12 is not None else None,
        ]
        avail_flags = [f for f in vote_flags if f is not None]
        size_note = ""
        conf_f = base_conf
        if avail_flags:
            peer_votes = sum(1 for f in avail_flags if f)
            if peer_votes >= 1:
                conf_f = min(0.95, base_conf + 0.05)
                size_note = f", peer_votes={peer_votes}/{len(avail_flags)}≥1 (size=1.4x)"
            else:
                conf_f = max(0.35, base_conf - 0.04)
                size_note = f", peer_votes=0/{len(avail_flags)} (size=0.6x)"
        conf = round(conf_f, 4)
        detections.append(
            AlphaLabDetection(
                signal_type="bpv_j_lo05_gdsv_1600_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Гладкий пред. день BNS J={jump_share:.3f}≤{max_jump_share:.2f} (0 весов/дат) "
                    f"16:00 МСК GD/SV: ралли 15:00→16:00 {pre_bps:+.0f} б.п.{size_note} — откат (шорт, 120м)"
                ),
            )
        )
    return detections


def evaluate_rk35_rsjneg_mxri_1630_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_prev_rk: float = 3.5,
    max_prev_rsj: float = 0.0,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④ RK<=3.5 & RSJ<0 16:30 MSK MX/RI continuation long.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 39/39 paginated real 1m executions, and
    UTC->MSK ClickHouse 5m parity (Iter 44):
    - Prior-weekday regular session (``10:00..18:40 MSK``, 10m-resampled) combines thin-tailed
      Amaya et al. (2015) Realized Kurtosis ``RK <= 3.5`` with negative Patton & Sheppard (2015)
      normalized ``RSJ = (RS+ - RS-) / RV < 0`` (zero weights, zero calendar dates).
    - Trigger once per weekday at ``16:30..16:35 MSK`` on causal front ``MX``/``RI`` contract
      after a ``+40 <= 15:30->16:30 MSK <= +500 bps`` rally; continue long over ``120m``.
    - 10m OOS (120m): ``n=39 (29d, d+=23/29), ALL +44.45, med +41.9, TR +30.49, OOS +64.52,``
      ``WR 87.5%, PF 11.97, D=0.229, t=+3.74, tcl=+2.85, WF5 5/5 [22.8,30.7,37.0,34.9,94.2],``
      ``DAY +43.04 (P0=1.000, P12=0.983), 2x +33.86, d+10m +42.62, d+20m +36.33,``
      ``drop2 +33.15, drop3 +29.18, LODO +38.26, LOTO +32.37 (MX +32.4/RI +55.9),``
      ``3/3 yrs+ (+13.4/+50.7/+57.8), EDT +44.2/EST +45.3, EXJ +47.6, TTL>=Sep26 +36.8(5).``
    - 3D plateau (``rk<=3.2..4.0 x rsj<=-0.10..+0.05 x t=25..50``): ``36/43 PASS, 43/43 ALL+&OOS+!``
      Controls: ``EX-NR4 31/39 (+40.2), EX-THU 32 (+41.9), EX-MAC 30 (+51.7), EX-ME 33 (+40.2),``
      ``NOOV-ALL 17 (+45.1); PL rsj>0 -12.7, rk>3.5 -9.2, SHORT_CONT -5.7, FADE -65.6, OOU +1.7/-18.6.``
    - Paginated real 1m MOEX ISS (39/39): ``120m ALL +45.01, TR +32.02, OOS +63.69, WR 81.2%,``
      ``PF 11.23, D=0.241, WF5 5/5, 3/3 yrs+ (+22.0/+46.1/+59.5), TTL +37.5(5), 2x +34.42;``
      ``delays +0m:+45.01 | +1m:+45.21 | +2m:+46.48 | +5m:+44.57 | +10m:+44.23 | +20m:+39.68;``
      ``cond_agree=33/39 (+42.28); 180m 1m ALL +46.44, WF5 5/5.``
    - Live CH 5m UTC->MSK parity (46 MX/RI days): ``corr(rk)=0.945, corr(rsj)=0.980, corr(rng)=0.991;``
      ``rk<=3.5 & rsj<0: tp=7 fp=1 fn=2 tn=36 (Precision 87.5%, Specificity 97.3%, Acc 93.5%).``
      SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_returns + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (990 <= cur_end_m <= 995):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 920 <= b_end_m <= 930:
                anchor_bar = b
            if 990 <= b_end_m <= 995:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = math.log(cur.close / anchor_bar.close) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        prev_rk = _compute_prev_day_rk(bars, cur.ts, min_returns=min_prev_returns)
        if prev_rk is None or prev_rk > max_prev_rk:
            continue
        prev_rsj = _compute_prev_day_rsj(bars, cur.ts, min_returns=min_prev_returns)
        if prev_rsj is None or prev_rsj >= max_prev_rsj:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.66
                + 0.12 * min((max_prev_rk - prev_rk) / 1.0, 1.0)
                + 0.12 * min(abs(prev_rsj) / 0.40, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="rk35_rsjneg_mxri_1630_cont_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Тонкий медвежий пред. день RK={prev_rk:.2f}≤{max_prev_rk:.1f} и "
                    f"RSJ={prev_rsj:+.2f}<0 (0 весов/дат) 16:30 МСК MX/RI: "
                    f"импульс 15:30→16:30 {pre_bps:+.0f} б.п. — продолжение (лонг, 120м)"
                ),
            )
        )
    return detections


def evaluate_w135_rk50_sicr_1630_cont_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    lookback_days: int = 20,
    min_prior_days: int = 15,
    min_rng_ratio: float = 1.35,
    min_prev_rk: float = 5.0,
    min_pre_bps: float = 25.0,
    max_pre_bps: float = 500.0,
    min_bars_per_day: int = 15,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④ expanded prior day (>=1.35x med20) & RK>=5.0 16:30 MSK Si/CR cont.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 30/30 paginated real 1m executions, and
    UTC->MSK ClickHouse 5m parity on 10:00..18:40 MSK (Iter 45):
    - Prior-weekday regular session (``10:00..18:40 MSK``, 10m-resampled): log range >= ``1.35x``
      trailing 20-weekday median range AND Amaya et al. (2015) Realized Kurtosis ``RK >= 5.0``.
    - Trigger once per weekday at ``16:30..16:35 MSK`` on causal front ``Si``/``CR`` (case-insensitive
      ``SI``/``CR``) after ``25 <= |15:30->16:30 MSK| <= 500 bps``; follow impulse over ``120m``/``180m``.
    - 10m OOS (120m): ``n=30 (21d, d+=14/21), ALL +21.0, TR +15.4, OOS +29.4, WR 83.3%, PF 9.26,``
      ``D=0.26, t=+2.44, WF5 4/5, P12=0.88, 2x +10.7, d+10m +20.65, drop2 +13.22, drop3 +9.2,``
      ``LODO +16.40, LOTO +13.0 (CR +26.3/Si +13.0), 3/3 yrs+ (+64.5/+5.6/+29.4), TTL +17.5(2),``
      ``EX-MAC +22.9, EX-ME +23.2, EX-THU +17.4, EXJ +16.1; h=180m ALL +24.3, OOS +36.7, WR 91.7%, PF 19.43.``
    - 3D plateau: ``h=120m 35/54 PASS (54/54 ALL+&OOS+)``, ``h=180m 37/50 PASS (49/50 ALL+&OOS+)``.
      Controls: ``FADE -41.5/-44.8 (WF5 0/5), rk<5 -3.0, w<1.35 -3.2, OOU MX/RI -6.8, GD/SV -21.2.``
    - Paginated real 1m MOEX ISS (30/30): ``120m ALL +20.3, TR +16.1, OOS +26.6, WR 83.3%, PF 6.29,``
      ``WF5 4/5, P12=0.84, 2x +10.0, LOTO +15.1, TTL +15.8(2); delays +0m:+20.30 | +1m:+20.88 |``
      ``+2m:+20.68 | +5m:+22.01 | +10m:+20.60 | +20m:+17.57; cond_agree 26/30 (+20.96); 180m +24.8.``
    - CH 5m UTC->MSK parity (10:00..18:40 MSK): ``micro_5m 23d CR/Si corr(rk)=0.712/0.771 (vwap 0.831/0.791),``
      ``corr(rng)=0.985/0.962, joint Prec=100% (4/4); trade_bar 56d joint Prec=75.0% (6/8, Acc 97.1%).``
      SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("SI", "CR") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < max(min_bars_per_day * min_prior_days, min_prev_returns) + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (990 <= cur_end_m <= 995):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 920 <= b_end_m <= 930:
                anchor_bar = b
            if 990 <= b_end_m <= 995:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = math.log(cur.close / anchor_bar.close) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_pre_bps or abs(pre_bps) > max_pre_bps:
            continue
        ranges, _ = _compute_weekday_10m_ranges_bps(
            bars,
            cur.ts,
            start_end_m=600,
            stop_end_m=1120,
            min_bars_per_day=min_bars_per_day,
        )
        if len(ranges) < min_prior_days:
            continue
        med_rng = float(statistics.median(ranges[-lookback_days:]))
        if med_rng <= 1.0:
            continue
        rng_ratio = ranges[-1] / med_rng
        if not math.isfinite(rng_ratio) or rng_ratio < min_rng_ratio:
            continue
        prev_rk = _compute_prev_day_rk(bars, cur.ts, min_returns=min_prev_returns)
        if prev_rk is None or prev_rk < min_prev_rk:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.65
                + 0.12 * min((rng_ratio - min_rng_ratio) / 0.80, 1.0)
                + 0.12 * min((prev_rk - min_prev_rk) / 3.0, 1.0),
            ),
            4,
        )
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="w135_rk50_sicr_1630_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.006, 6),
                    stop_price=round(cur.close * 0.995, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Широкий хвостатый пред. день (диап. {rng_ratio:.2f}x≥{min_rng_ratio:.2f}x мед20, "
                        f"RK={prev_rk:.2f}≥{min_prev_rk:.1f}, 0 весов/дат) 16:30 МСК Si/CR: "
                        f"рост 15:30→16:30 {pre_bps:+.0f} б.п. — продолжение (лонг, 120м)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="w135_rk50_sicr_1630_cont_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.994, 6),
                    stop_price=round(cur.close * 1.005, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Широкий хвостатый пред. день (диап. {rng_ratio:.2f}x≥{min_rng_ratio:.2f}x мед20, "
                        f"RK={prev_rk:.2f}≥{min_prev_rk:.1f}, 0 весов/дат) 16:30 МСК Si/CR: "
                        f"снижение 15:30→16:30 {pre_bps:+.0f} б.п. — продолжение (шорт, 120м)"
                    ),
                )
            )
    return detections


def evaluate_mon_eq_1500_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_pre_bps: float = 150.0,
    max_pre_bps: float = 600.0,
    max_per_day: int = 3,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ②+⑦ Monday 15:00 MSK CORE-25 afternoon momentum long (CAP-3/day).

    Validated on FULL 3-year (2024-2026) CORE-20 MOEX ISS 1h (14 bps TQBR cost), 61/61 paginated
    real 1m MOEX ISS executions, and ALL6 futures cross-check (Iter 45):
    - Every Monday (``msk.weekday() == 0``) at ``15:00..15:05 MSK`` on ``ALPHA_LAB_CORE_25_TQBR``
      equities after ``+150 <= 13:00->15:00 MSK <= +600 bps``; continue long over ``120m``/``180m``,
      capped at top ``3`` strongest movers per Monday (zero weights, zero calendar dates).
    - Paginated real 1m MOEX ISS (61/61, ``CAP-3 = 42``):
      ``120m (15->17): n=42 (24d, d+=14/24), ALL +31.8, med +14.4, TR +20.1, OOS +49.1, WR 52.9%,``
      ``PF 3.83, D=0.36, WF5 5/5, P12=0.83, 2x +17.8, d2 +13.3, TTL +66.0(5), 3/3 yrs+ (+8.0/+14.2/+85.3);``
      ``180m (15->18): n=42 (24d), ALL +39.8, TR +9.3, OOS +84.7, WR 58.8%, PF 13.18, WF5 4/5, P12=0.94,``
      ``2x +25.8, TTL +145.2(5); delay decay UNCAP 120m +0m:+43.56 -> +5m:+59.55 -> +20m:+60.62;``
      ``cond_agree 56/61 (h180 +49.19, h120 +44.05).``
    - Controls (1h 2024-2026): ``DOW Mon +52.3 (5/5, P12=0.98) vs Tue -7.4 / Wed +7.3 / Thu +2.8 /``
      ``Fri +56.5 (OOS -2.6, 2026 -4.1); SHORT -27.2; FADE -80.3 (0/5); EX-MAC +51.0; EX-JUL +44.7;``
      ``EX-ME +92.5 (WR 94.1%); 7/7 plateau t=80..200 PASS; FUT MX/RI +56.2 (5/5), GD/SV +166.2 (4/5).``
      SHADOW-only under the 0/5 prospective live guard.
    """
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() != 0:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 770 <= b_end_m <= 780:
                anchor_bar = b
            if 900 <= b_end_m <= 905:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        sizing_tag, sizing_bonus = _eq1500_rvrk_disp_sizing_tag(bars_by_inst, inst_u, day_msk)
        conf = round(
            min(0.94, 0.62 + 0.22 * min((pre_bps - min_pre_bps) / 200.0, 1.0) + sizing_bonus),
            4,
        )
        candidates.append(
            (
                pre_bps,
                AlphaLabDetection(
                    signal_type="mon_eq_1500_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.010, 6),
                    stop_price=round(cur.close * 0.993, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Понедельник 15:00 МСК CORE-25 (0 весов/дат): "
                        f"импульс 13:00→15:00 {pre_bps:+.0f} б.п., {sizing_tag} — продолжение (лонг, 120–180м, CAP-3/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def _compute_prev_two_days_rsj(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    min_returns: int = 40,
) -> tuple[float, float] | None:
    """Compute strictly causal Patton & Sheppard (2015) normalized RSJ for last 2 weekdays.

    Resamples 5m bars (bucket start UTC) to 10m bar-end closes inside ``10:00..18:40 MSK``
    (``end_m = msk_min + 5``, strictly skipping Sat/Sun weekend sessions) and returns
    ``(prev_day_rsj, prev2_day_rsj)``. Returns ``None`` if fewer than 2 valid weekdays exist
    or either day has fewer than ``min_returns`` valid 10m returns.
    """
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        if b.ts > cur_ts or not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= cur_day:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        bucket_end_10m = ((end_m + 9) // 10) * 10
        if 600 <= bucket_end_10m <= 1120:
            by_day.setdefault(d_iso, {})[bucket_end_10m] = float(b.close)
    days = sorted(by_day)
    if len(days) < 2:
        return None
    rsjs: list[float] = []
    for d_iso in (days[-1], days[-2]):
        buckets = by_day[d_iso]
        keys = sorted(buckets)
        rets: list[float] = []
        for i in range(1, len(keys)):
            p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
            if p0 > 0.0 and p1 > 0.0:
                r = math.log(p1 / p0)
                if abs(r) < 0.08:
                    rets.append(r)
        if len(rets) < min_returns:
            return None
        rv = sum(r * r for r in rets)
        if rv <= 1e-12:
            return None
        rs_plus = sum(r * r for r in rets if r > 0.0)
        rs_minus = sum(r * r for r in rets if r < 0.0)
        rsjs.append((rs_plus - rs_minus) / rv)
    return (rsjs[0], rsjs[1])


def _compute_prev_day_morn_rv_share(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    min_returns: int = 40,
    morning_end_m: int = 720,
) -> float | None:
    """Compute prior-weekday morning realized-variance share ``RV(<=12:00 MSK) / RV(10:00..18:40 MSK)``."""
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        if b.ts > cur_ts or not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= cur_day:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        bucket_end_10m = ((end_m + 9) // 10) * 10
        if 600 <= bucket_end_10m <= 1120:
            by_day.setdefault(d_iso, {})[bucket_end_10m] = float(b.close)
    if not by_day:
        return None
    buckets = by_day[max(by_day)]
    keys = sorted(buckets)
    tot_rv = 0.0
    morn_rv = 0.0
    n_rets = 0
    for i in range(1, len(keys)):
        p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
        if p0 > 0.0 and p1 > 0.0:
            r = math.log(p1 / p0)
            if abs(r) < 0.08:
                r2 = r * r
                tot_rv += r2
                if keys[i] <= morning_end_m:
                    morn_rv += r2
                n_rets += 1
    if n_rets < min_returns or tot_rv <= 1e-12:
        return None
    return morn_rv / tot_rv


def evaluate_rsj2_neg_mxri_1500_cont_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_prev_rsj: float = -0.10,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④ 2-day persistent RSJ<=-0.10 15:00 MSK MX/RI cont.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 52/52 paginated real 1m executions, and
    UTC->MSK ClickHouse 5m parity on 10:00..18:40 MSK (Iter 46):
    - Two consecutive prior weekdays (``10:00..18:40 MSK``, 10m-resampled) with Patton &
      Sheppard (2015) normalized ``RSJ <= -0.10``; trigger once per weekday at ``15:00..15:05 MSK``
      on causal front ``MX``/``RI`` after ``40 <= |14:00->15:00 MSK| <= 500 bps``; follow impulse.
    - 10m OOS (120m): ``n=52 (40d, d+=24/40), ALL +35.7, TR +14.1, OOS +67.6, WR 71.4%, PF 7.14,``
      ``D=0.22, t=+2.85, WF5 5/5, P12=0.85, 2x +25.1, d+10m +23.41, drop2 +22.39, drop3 +16.82,``
      ``LODO +28.75, LOTO +25.6 (MX +25.6/RI +43.7), 3/3 yrs+ (+9.9/+17.6/+65.6), TTL +67.5(10),``
      ``EX-MAC +40.1, EX-ME +38.1, EX-THU +45.3, NOOV any_day+mac +45.6 (40, WF5 4/5, P12=0.93).``
    - 2D plateau: ``18/24 PASS (24/24 ALL+&OOS+)``; controls: ``PL 1-day only -28.6 (0/5),``
      ``PL rsj2_pos -21.9 (1/5), OPP FADE -56.9 (0/5), OOU Si/CR -19.3 (0/5), GD/SV -28.9.``
    - Paginated real 1m MOEX ISS (52/52): ``120m ALL +36.9, TR +9.5, OOS +77.3, WR 66.7%, PF 8.39,``
      ``WF5 5/5, P12=0.83, 2x +26.3, TTL +71.2(10); +0m:+36.88 -> +5m:+29.05 -> +20m:+17.32;``
      ``cond_agree 50/52 (+37.1, WR 70.0%, PF 9.82).``
    - CH 5m parity (10:00..18:40 MSK): ``micro_5m corr(rsj1)=+0.952 Prec 85.7% Acc 93.3%;``
      ``trade_bar corr(rsj1)=+0.936 Prec 77.8% Acc 89.6%.`` SHADOW-only (0/5 prospective live guard).
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_returns * 2 + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 830 <= b_end_m <= 845:
                anchor_bar = b
            if 900 <= b_end_m <= 905:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_pre_bps or abs(pre_bps) > max_pre_bps:
            continue
        pair = _compute_prev_two_days_rsj(bars, cur.ts, min_returns=min_prev_returns)
        if pair is None:
            continue
        rsj1, rsj2 = pair
        if rsj1 > max_prev_rsj or rsj2 > max_prev_rsj:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        depth = min((abs(rsj1) + abs(rsj2)) / 2.0 - abs(max_prev_rsj), 0.35)
        conf = round(min(0.92, 0.66 + 0.22 * max(0.0, depth / 0.35)), 4)
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="rsj2_neg_mxri_1500_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Двухдневный негативный RSJ (RSJ-1={rsj1:+.2f}, RSJ-2={rsj2:+.2f} ≤ {max_prev_rsj:+.2f}, "
                        f"0 весов/дат) 15:00 МСК MX/RI: импульс 14:00→15:00 {pre_bps:+.0f} б.п. — продолжение (лонг, 120м)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="rsj2_neg_mxri_1500_cont_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Двухдневный негативный RSJ (RSJ-1={rsj1:+.2f}, RSJ-2={rsj2:+.2f} ≤ {max_prev_rsj:+.2f}, "
                        f"0 весов/дат) 15:00 МСК MX/RI: импульс 14:00→15:00 {pre_bps:+.0f} б.п. — продолжение (шорт, 120м)"
                    ),
                )
            )
    return detections


def evaluate_morn_rv45_mxri_1600_cont_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_morn_rv_share: float = 0.45,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④ morning-RV-share >=45% 16:00 MSK MX/RI cont.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 41/41 paginated real 1m executions, and
    UTC->MSK ClickHouse 5m parity on 10:00..18:40 MSK (Iter 46):
    - Prior-weekday regular session (``10:00..18:40 MSK``, 10m-resampled): morning realized
      variance share ``RV(<=12:00 MSK) / RV(total) >= 0.45`` (early price-discovery resolution).
    - Trigger once per weekday at ``16:00..16:05 MSK`` on causal front ``MX``/``RI`` after
      ``40 <= |15:00->16:00 MSK| <= 500 bps``; follow impulse over ``60m``/``120m``.
    - 10m OOS (120m): ``n=41 (33d, d+=21/33), ALL +34.0, TR +37.7, OOS +28.8, WR 58.8%, PF 2.35,``
      ``D=0.12, t=+3.31, WF5 4/5, P12=0.96, 2x +23.4, d+10m +23.05, drop2 +28.20, drop3 +25.26,``
      ``LODO +31.08, LOTO +27.6 (MX +27.6/RI +37.3), 3/3 yrs+ (+24.8/+44.2/+28.8), TTL +26.5(5),``
      ``EX-MAC +41.0, EX-ME +39.5, EX-THU +43.7, NOOV any_day+mac +37.9 (25, WF5 5/5, P12=0.96).``
    - 2D plateau: ``19/27 PASS (25/27 ALL+&OOS+)``; controls: ``PL morn_sh<0.45 -4.5 (248, P12=0.00),``
      ``OPP FADE -55.2 (0/5), OOU Si/CR -8.0 (2/5).``
    - Paginated real 1m MOEX ISS (41/41): ``120m ALL +33.4, TR +36.0, OOS +29.9, WR 58.8%, PF 2.44,``
      ``WF5 4/5, P12=0.94, 2x +22.8, TTL +31.8(5); +0m:+33.42 -> +5m:+30.27 -> +10m:+24.05 -> +20m:+13.18;``
      ``60m ALL +25.0, WF5 5/5, TTL +39.4(5); cond_agree 38/41 (+30.9).``
    - CH 5m parity (10:00..18:40 MSK): ``micro_5m corr=0.653 Prec 62.5% Acc 84.4%;``
      ``trade_bar corr=0.687 Prec 57.1% Acc 85.7%.`` SHADOW-only (0/5 prospective live guard).
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_returns + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 890 <= b_end_m <= 900:
                anchor_bar = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_pre_bps or abs(pre_bps) > max_pre_bps:
            continue
        morn_sh = _compute_prev_day_morn_rv_share(bars, cur.ts, min_returns=min_prev_returns)
        if morn_sh is None or morn_sh < min_morn_rv_share:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(min(0.92, 0.65 + 0.22 * min((morn_sh - min_morn_rv_share) / 0.25, 1.0)), 4)
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="morn_rv45_mxri_1600_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.007, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Утренняя концентрация RV пред. дня ({morn_sh * 100:.0f}%≥{min_morn_rv_share * 100:.0f}%, "
                        f"0 весов/дат) 16:00 МСК MX/RI: импульс 15:00→16:00 {pre_bps:+.0f} б.п. — продолжение (лонг, 120м)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="morn_rv45_mxri_1600_cont_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.993, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Утренняя концентрация RV пред. дня ({morn_sh * 100:.0f}%≥{min_morn_rv_share * 100:.0f}%, "
                        f"0 весов/дат) 16:00 МСК MX/RI: импульс 15:00→16:00 {pre_bps:+.0f} б.п. — продолжение (шорт, 120м)"
                    ),
                )
            )
    return detections


def evaluate_idio_pid150_eq_1500_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_prev_id_bps: float = 150.0,
    min_idio_pre_bps: float = 120.0,
    max_idio_pre_bps: float = 600.0,
    min_basket_size: int = 12,
    min_prev_bars: int = 30,
    max_per_day: int = 3,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ②+③+④ CORE-25 prev_id>=+150 & idio 13->15>=+120 bp long (CAP-3/day).

    Validated on FULL 3-year (2024-2026) CORE-20 MOEX ISS 1h (14 bps TQBR cost), 31/31 paginated
    real 1m MOEX ISS executions, and blind CH 5m CORE-25 2026 transfer (Iter 46):
    - At ``15:00..15:05 MSK`` on ``ALPHA_LAB_CORE_25_TQBR`` equities, compute causal equal-weight
      basket return ``r_EW`` of ``13:00->15:00 MSK`` across ``>= 12`` valid CORE-25 stocks.
    - Select stocks with prior-weekday regular-session return ``prev_id >= +150 bps`` AND
      idiosyncratic midday strength ``+120 <= (r_i - r_EW) <= +600 bps``; continue long (CAP-3/day).
    - Paginated real 1m MOEX ISS (31/31): ``120m (15->17): n=31 (27d, d+=18/27), ALL +82.7, TR +85.5,``
      ``OOS +78.9, WR 69.2%, PF 3.34, D=0.20, WF5 5/5, P12=0.97, 2x +68.7, d2 +48.3, TTL +90.5(4),``
      ``3/3 yrs+ (+116.4/+62.1/+69.1); delays +0m:+82.7 -> +5m:+85.1 -> +10m:+81.3 -> +20m:+64.0;``
      ``180m (15->18): ALL +82.2, OOS +81.4, WR 76.9%, PF 2.96, WF5 5/5, TTL +133.2(4).``
    - Blind CH 5m CORE-25 2026 (n=16, 13d): ``120m ALL +57.9, TR +63.2, OOS +51.1, WR 57.1%,``
      ``PF 2.28, P12=0.80, 2x +43.9, TTL +60.6(4); 180m ALL +22.4, OOS +30.9, TTL +38.7(4).``
    - Controls: ``2D plateau 11/16 PASS (16/16 +/+), NOOV ex mon_eq (ov=4) +82.5 (WF5 5/5),``
      ``5/5 weekdays+, OPP FADE -109.3 (0/5), PL pid<=-150 -1.6, PL neutral +5.3.``
      SHADOW-only under the 0/5 prospective live guard.
    """
    ready: list[tuple[str, str, TradeBar5m, float, float]] = []
    basket_rets: list[float] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_bars + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        prev_days: dict[str, list[tuple[int, float]]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if 770 <= b_end_m <= 780:
                    anchor_bar = b
                if 900 <= b_end_m <= 905:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk and 600 <= b_end_m <= 1120:
                prev_days.setdefault(d_iso, []).append((b_end_m, float(b.close)))
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        if not prev_days:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        p_bars = sorted(prev_days[max(prev_days)], key=lambda row: row[0])
        if len(p_bars) < min_prev_bars or p_bars[0][1] <= 0.0:
            continue
        prev_id_bps = (p_bars[-1][1] / p_bars[0][1] - 1.0) * 10_000.0
        if not math.isfinite(prev_id_bps) or prev_id_bps < min_prev_id_bps:
            continue
        ready.append((inst_u, day_msk, cur, raw_pre_bps, prev_id_bps))

    if len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, day_msk, cur, raw_pre_bps, prev_id_bps in ready:
        idio_bps = raw_pre_bps - ew_mean
        if not (min_idio_pre_bps <= idio_bps <= max_idio_pre_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        sizing_tag, sizing_bonus = _eq1500_rvrk_disp_sizing_tag(bars_by_inst, inst_u, day_msk)
        conf = round(
            min(
                0.96,
                0.68
                + 0.14 * min((idio_bps - min_idio_pre_bps) / 200.0, 1.0)
                + 0.10 * min((prev_id_bps - min_prev_id_bps) / 200.0, 1.0)
                + sizing_bonus,
            ),
            4,
        )
        candidates.append(
            (
                idio_bps,
                AlphaLabDetection(
                    signal_type="idio_pid150_eq_1500_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Идиосинкратический импульс CORE-25 15:00 МСК (0 весов/дат): "
                        f"пред. день {prev_id_bps:+.0f} б.п., сверх корзины EW {idio_bps:+.0f} б.п. "
                        f"(актив {raw_pre_bps:+.0f}, EW {ew_mean:+.0f}), {sizing_tag} — продолжение (лонг, 120–180м, CAP-3/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_er_am12_lo15_gdsv_1600_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_er_am: float = 0.15,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_am_points: int = 8,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④ morning choppy ER_am(10->12)<=0.15 GD/SV 16:00 MSK fade short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 68/68 paginated real 1m executions, and
    UTC->MSK ClickHouse 5m parity on 10:00..12:00 MSK (Iter 48):
    - Causal same-day morning Kaufman Efficiency Ratio ``ER_am`` on 10m-resampled closes in
      ``10:00..12:00 MSK`` satisfies ``|log(C/O)| / sum|log(P_i/P_{i-1})| <= 0.15``.
    - Trigger once per weekday at ``16:00..16:05 MSK`` on causal front ``GD/SV`` after an upward
      move ``+40 <= 15:00->16:00 MSK <= +500 bps``; fade short over ``120m``.
    - 10m OOS (SHORT, 120m): ``n=68 (57d, d+=35/57), ALL +41.3, TR +47.1, OOS +33.0, WR 60.7%,``
      ``PF 2.46, D=0.19, WF5 5/5, t=+3.06, P12=0.98, 2x +30.4, d3 +24.6, 3/3 yrs+ (+60.6/+16.1/+41.2),``
      ``TTL +71.8(8); 3D plateau 36/48 SHORT PASS (33/48 BOTH PASS, am=12:00 12/12 PASS).``
    - Paginated real 1m MOEX ISS (68/68): ``ALL +36.6, TR +41.5, OOS +29.6, WR 53.6%, PF 2.29,``
      ``D=0.17, WF5 5/5, t=+2.96, P12=0.98, 2x +25.8, d3 +22.0, TTL +77.3(8),``
      ``EX_MAC +38.6 (PF 3.96, WR 58.8%), decay +0m:+36.6 -> +5m:+35.5 -> +20m:+39.8.``
    - CH 5m parity: ``micro_5m mid_avg_px corr=+0.8873 Prec 87.5% Acc 86.8%;``
      ``trade_bar_5m close corr=+0.7334 Prec 77.1% Acc 85.5%; direct CH 131d CH_BOTH n=6 +126.1 (SHORT +140.4).``
    - Caveats: ``SHORT_NO_ACT1600_1m n=25 +16.0/OOS +3.0, GD +3.2 vs SV +52.6`` -> strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_am_points + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        am_10m: dict[int, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 720 and b_end_m % 10 == 0:
                am_10m[b_end_m] = float(b.close)
            if 890 <= b_end_m <= 905:
                anchor_bar = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        if len(am_10m) < min_am_points:
            continue
        am_pxs = [am_10m[k] for k in sorted(am_10m)]
        path_abs = sum(abs(math.log(am_pxs[i] / am_pxs[i - 1])) for i in range(1, len(am_pxs)))
        if path_abs <= 1e-12:
            continue
        er_am = abs(math.log(am_pxs[-1] / am_pxs[0])) / path_abs
        if not math.isfinite(er_am) or er_am > max_er_am:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_pre_bps <= pre_bps <= max_pre_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.90,
            0.66
            + 0.14 * min((max_er_am - er_am) / max(max_er_am, 1e-6), 1.0)
            + 0.10 * min((pre_bps - min_pre_bps) / 160.0, 1.0),
        )
        # Iter 75 zero-drop root-volatility sizing (EX-CBR real 1m n=62, 100% CH parity, no drops):
        # SV (higher volatility / lower cost-to-move ratio) -> 1.4x (+0.05 conf):
        #   n=44 avg=+56.9 med=+64.8 WR=70.5% PF=3.68 t=+3.38 WF5=5/5 3/3 yrs+ (+75.2/+34.2/+56.5)
        # GD -> 0.6x (-0.05 conf):
        #   n=18 avg=+5.0 med=-9.8 WR=44.4% PF=1.19 (2025=-18.6, 2026=+0.4)
        # 44/18 d=+7.33 bps P=0.9978 d10d=+6.8 WF3=[4.0, 9.8, 4.9] yrs={'2024':3.5,'2025':7.9,'2026':8.6}.
        if root == "SV":
            conf = round(min(0.95, base_conf + 0.05), 4)
            size_note = ", корень SV (size=1.4x)"
        else:
            conf = round(max(0.35, base_conf - 0.05), 4)
            size_note = ", корень GD (size=0.6x)"
        detections.append(
            AlphaLabDetection(
                signal_type="er_am12_lo15_gdsv_1600_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Низкий утренний ER Кауфмана 10:00→12:00 ({er_am:.2f} ≤ {max_er_am:.2f}, 0 весов/дат) "
                    f"16:00 МСК GD/SV: импульс 15:00→16:00 {pre_bps:+.0f} б.п.{size_note} — возврат вниз (шорт, 120м)"
                ),
            )
        )
    return detections


def evaluate_idio_rngcl135_eq_1600_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_prev_rng_cl_ratio: float = 1.35,
    min_idio_pre_bps: float = 150.0,
    max_idio_pre_bps: float = 600.0,
    min_basket_size: int = 12,
    min_prev_bars: int = 30,
    rng_lookback_days: int = 20,
    min_hist_days: int = 5,
    max_per_day: int = 1,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ②+③+④ CORE-25 close-only prev_rng_cl>=1.35 & idio 14->16>=+150 bp short.

    Validated on FULL 3-year (2024-2026) CORE-20 MOEX ISS 1h (14 bps TQBR cost), 41/41 paginated
    real 1m MOEX ISS executions, and blind CH 5m CORE-25 2026 TradeBar5m.close-only transfer (Iter 48):
    - Pure ``TradeBar5m.close`` only (0 OLS beta, 0 weights, 0 dates, CAP-1/day by ``r_i - r_EW``).
    - Prior weekday close-range ratio ``prev_rng_cl / median(prev_19d) >= 1.35`` where
      ``day_rng_cl = max(10.0, log(max(close)/min(close)) * 10_000)``.
    - Trigger once per weekday at ``16:00..16:05 MSK`` on ``ALPHA_LAB_CORE_25_TQBR`` when
      idiosyncratic move ``+150 <= (r_i - r_EW(14:00->16:00 MSK)) <= +600 bps``; fade short ``120m``.
    - Paginated real 1m MOEX ISS (SHORT, 41/41): ``ALL +51.7, med +33.4, TR +33.1, OOS +78.0,``
      ``WR 76.5%, PF 4.06, D=0.23, WF5 4/5, tcl=+2.38, P12=0.99, 2x +37.7, d2 +32.3,``
      ``3/3 yrs+ (+14.0/+73.4/+83.4), TTL +51.4(4).``
    - Blind CH 5m CORE-25 2026 close-only: ``SHORT n=20 ALL +53.3, TR +70.2, OOS +28.0, WF5 4/5,``
      ``P12=0.89, 2x +39.3, TTL +51.5(4); BOTH n=28 ALL +53.9, OOS +68.1, WR 66.7%, PF 3.95.``
    - Controls: ``2D plateau 14/20 PASS (1h & CH+); OPP CONT -74.0 (0/5); PL_NARROW<=0.85 -18.1.``
      SHADOW-only under the 0/5 prospective live guard.
    """
    ready: list[tuple[str, TradeBar5m, float, float]] = []
    basket_rets: list[float] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_bars + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        prev_days: dict[str, list[float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if 830 <= b_end_m <= 845:
                    anchor_bar = b
                if 960 <= b_end_m <= 965:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk and 600 <= b_end_m <= 1120:
                prev_days.setdefault(d_iso, []).append(float(b.close))
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        rngs: list[float] = []
        for d_iso in sorted(prev_days)[-rng_lookback_days:]:
            cls = prev_days[d_iso]
            if len(cls) < min_prev_bars:
                continue
            lo_c, hi_c = min(cls), max(cls)
            if lo_c > 0.0 and hi_c >= lo_c:
                rngs.append(max(10.0, math.log(hi_c / lo_c) * 10_000.0))
        if len(rngs) < min_hist_days:
            continue
        base_vals = sorted(rngs[:-1] if len(rngs) >= 6 else rngs)
        mid = len(base_vals) // 2
        med_r = (
            base_vals[mid]
            if len(base_vals) % 2 == 1
            else 0.5 * (base_vals[mid - 1] + base_vals[mid])
        )
        prev_rng_cl = rngs[-1] / max(med_r, 10.0)
        if math.isfinite(prev_rng_cl):
            ready.append((inst_u, cur, raw_pre_bps, prev_rng_cl))

    if len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, raw_pre_bps, prev_rng_cl in ready:
        if prev_rng_cl < min_prev_rng_cl_ratio:
            continue
        idio_pre_bps = raw_pre_bps - ew_mean
        if not (min_idio_pre_bps <= idio_pre_bps <= max_idio_pre_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((idio_pre_bps - min_idio_pre_bps) / 200.0, 1.0)
                + 0.10 * min((prev_rng_cl - min_prev_rng_cl_ratio) / 0.80, 1.0),
            ),
            4,
        )
        candidates.append(
            (
                idio_pre_bps,
                AlphaLabDetection(
                    signal_type="idio_rngcl135_eq_1600_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.988, 6),
                    stop_price=round(cur.close * 1.008, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Расширенный close-диапазон пред. дня ({prev_rng_cl:.2f}x ≥ {min_prev_rng_cl_ratio:.2f}x, "
                        f"0 весов/дат) CORE-25 16:00 МСК: идиосинкрат. вынос 14:00→16:00 {idio_pre_bps:+.0f} б.п. "
                        f"(актив {raw_pre_bps:+.0f}, EW {ew_mean:+.0f}) — возврат вниз (шорт, 120м, CAP-1/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_mxri_am13_clv80_1600_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_clv_am: float = 0.80,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_am_points: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+④ morning CLV_am(10->13)>=0.80 MX/RI 16:00 MSK cont long.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 38/38 paginated real 1m executions, and
    UTC->MSK ClickHouse 5m parity on 10:00..13:00 MSK (Iter 49):
    - Causal same-day morning Close Location Value ``CLV_am`` on 10m-resampled closes in
      ``10:00..13:00 MSK`` satisfies ``(P_last - min) / (max - min) >= 0.80``.
    - Trigger once per weekday at ``16:00..16:05 MSK`` on causal front ``MX/RI`` after an upward
      move ``+40 <= 14:00->16:00 MSK <= +500 bps``; continue long over ``120m``.
    - 10m OOS (LONG, 120m): ``n=38 (32d, d+=24/32), ALL +40.7, TR +25.4, OOS +61.7, WR 87.5%,``
      ``PF 17.22, D=0.17, WF5 5/5, t=+3.18, P12=0.96, 2x +30.1, d3 +23.6, LOTO +39.9,``
      ``MX +39.9(15)/RI +41.2(23), 3/3 yrs+ (+106.9/+21.7/+53.3), TTL +76.5(4);``
      ``EX_MAC +53.1 (5/5, P12=1.00), EX_EOM +43.6 (4/5), EX_JUL +36.8 (4/5); plateau 10/18 PASS.``
    - Paginated real 1m MOEX ISS (38/38): ``ALL +40.5, TR +24.8, OOS +62.2, WR 87.5%, PF 15.03,``
      ``D=0.18, WF5 4/5, t=+2.98, P12=0.95, 2x +29.9, d3 +21.4, TTL +71.2(4/4+),``
      ``cond_agree 35/38 (+34.9, WR 85.7%, WF5 4/5), decay +0m:+40.5 -> +5m:+41.9 -> +20m:+32.7.``
    - CH 5m parity: ``trade_bar_5m.c (n=100) corr=+0.8923 Prec 75.0% Rec 78.9% Acc 91.0%;``
      ``micro_5m.c (n=36) corr=+0.9602 Acc 94.4%; direct CH 131d n=4 (4/4+) avg=+38.8 bp.``
    - Controls: ``OPP_FADE -61.9 (0/5), PL_clv<=0.50 -18.0 (0/5), OOU GDSV -33.0 / SiCR -19.4.``
      SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_am_points + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        am_10m: dict[int, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 780 and b_end_m % 10 == 0:
                am_10m[b_end_m] = float(b.close)
            if 830 <= b_end_m <= 845:
                anchor_bar = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        if len(am_10m) < min_am_points:
            continue
        am_pxs = [am_10m[k] for k in sorted(am_10m)]
        lo_p, hi_p = min(am_pxs), max(am_pxs)
        if hi_p <= lo_p:
            continue
        clv_am = (am_pxs[-1] - lo_p) / (hi_p - lo_p)
        if not math.isfinite(clv_am) or clv_am < min_clv_am:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_pre_bps <= pre_bps <= max_pre_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((clv_am - min_clv_am) / max(1.0 - min_clv_am, 1e-6), 1.0)
                + 0.10 * min((pre_bps - min_pre_bps) / 160.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="mxri_am13_clv80_1600_cont_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Утреннее накопление CLV 10:00→13:00 ({clv_am:.2f} ≥ {min_clv_am:.2f}, 0 весов/дат) "
                    f"16:00 МСК MX/RI: импульс 14:00→16:00 {pre_bps:+.0f} б.п. — продолжение (лонг, 120м)"
                ),
            )
        )
    return detections


def evaluate_idio_rngcl135_eq_1500_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_prev_rng_cl_ratio: float = 1.35,
    min_idio_pre_bps: float = 150.0,
    max_idio_pre_bps: float = 600.0,
    min_basket_size: int = 12,
    min_prev_bars: int = 30,
    rng_lookback_days: int = 20,
    min_hist_days: int = 5,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+③+④ CORE-25 close-only prev_rng_cl>=1.35 & idio 13->15>=+150 bp long.

    Validated on FULL 3-year (2024-2026) CORE-20 MOEX ISS 1h (14 bps TQBR cost), 41/41 paginated
    real 1m MOEX ISS executions, and blind CH 5m CORE-25 2026 TradeBar5m.close-only transfer (Iter 49):
    - Pure ``TradeBar5m.close`` only (0 OLS beta, 0 weights, 0 dates, CAP-2/day by ``r_i - r_EW``).
    - Prior weekday close-range ratio ``prev_rng_cl / median(prev_19d) >= 1.35`` where
      ``day_rng_cl = max(10.0, log(max(close)/min(close)) * 10_000)``.
    - Trigger once per weekday at ``15:00..15:05 MSK`` on ``ALPHA_LAB_CORE_25_TQBR`` when
      idiosyncratic move ``+150 <= (r_i - r_EW(13:00->15:00 MSK)) <= +600 bps``; continue long ``120m``.
    - 1h CORE-20 3yr: ``n=41 (37d, 23/37+), ALL +52.3, TR +26.1, OOS +89.2, WR 64.7%, PF 3.99,``
      ``D=0.15, WF5 4/5, P12=0.95, 2x +38.3, TTL +69.2(4); 2D plateau 12/12 PASS;``
      ``NO_PIDM100 n=30 ALL +67.7 OOS +113.3 WF5 5/5 P12=0.98.``
    - Paginated real 1m MOEX ISS (41/41): ``ALL +50.7, med +36.3, TR +26.2, OOS +85.2, WR 70.6%,``
      ``PF 3.96, D=0.17, WF5 4/5, P12=0.94, 2x +36.7, d2 +33.7, TTL +52.9(4),``
      ``stocks+=12/18 LOTO_min=+38.1, decay +0m:+50.7 -> +5m:+45.1 -> +20m:+19.0.``
    - Blind CH 5m CORE-25 2026 close-only: ``n=18 (16d) ALL +50.7, TR +16.0, OOS +94.1, WR 75.0%,``
      ``PF 11.60, WF5 4/5, P12=0.84, 2x +36.7, TTL +49.0(3); RNG>=1.25 n=21 ALL +54.7 WF5 5/5.``
    - Controls: ``OPP_FADE -80.3 (0/5), SHORT -74.0 (1/5), PL_NARROW<=0.85 +8.7 (2x -5.3).``
      SHADOW-only under the 0/5 prospective live guard.
    """
    ready: list[tuple[str, TradeBar5m, float, float]] = []
    basket_rets: list[float] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_bars + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        prev_days: dict[str, list[float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if 770 <= b_end_m <= 785:
                    anchor_bar = b
                if 900 <= b_end_m <= 905:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk and 600 <= b_end_m <= 1120:
                prev_days.setdefault(d_iso, []).append(float(b.close))
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        rngs: list[float] = []
        for d_iso in sorted(prev_days)[-rng_lookback_days:]:
            cls = prev_days[d_iso]
            if len(cls) < min_prev_bars:
                continue
            lo_c, hi_c = min(cls), max(cls)
            if lo_c > 0.0 and hi_c >= lo_c:
                rngs.append(max(10.0, math.log(hi_c / lo_c) * 10_000.0))
        if len(rngs) < min_hist_days:
            continue
        base_vals = sorted(rngs[:-1] if len(rngs) >= 6 else rngs)
        mid = len(base_vals) // 2
        med_r = (
            base_vals[mid]
            if len(base_vals) % 2 == 1
            else 0.5 * (base_vals[mid - 1] + base_vals[mid])
        )
        prev_rng_cl = rngs[-1] / max(med_r, 10.0)
        if math.isfinite(prev_rng_cl):
            ready.append((inst_u, cur, raw_pre_bps, prev_rng_cl))

    if len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    candidates: list[tuple[float, AlphaLabDetection]] = []
    eq_prev_ew_cache: dict[str, float | None] = {}
    for inst_u, cur, raw_pre_bps, prev_rng_cl in ready:
        if prev_rng_cl < min_prev_rng_cl_ratio:
            continue
        idio_pre_bps = raw_pre_bps - ew_mean
        if not (min_idio_pre_bps <= idio_pre_bps <= max_idio_pre_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        sizing_tag, cur_bonus = _eq1500_rvrk_disp_sizing_tag(bars_by_inst, inst_u, day_msk)
        # Iter 84 orthogonal 2x2 zero-drop sizing: keep LIVE (rvrk>=0.70&disp>=1.15)
        # + EQ_prevEW_1800>=+50 (corr=-0.101, CH 1h MSK A=96.3%, base=+37.13->cur=+49.27->2x2=+62.42,
        # inc=+13.15 P_inc=0.9645 WF3=[14.14,5.06,11.07] 3/3 yrs+ LODO=+10.60 delays=+12.55..+13.00).
        if day_msk not in eq_prev_ew_cache:
            eq_prev_ew_cache[day_msk] = _compute_core25_prev_day_ew_r1d_bps(
                bars_by_inst, day_msk, min_basket_size=min_basket_size
            )
        eq_pew = eq_prev_ew_cache[day_msk]
        cur_ok: bool | None = (
            None
            if "disp=n/a" in sizing_tag or "=n/a" in sizing_tag
            else (cur_bonus > 0.0)
        )
        new_ok: bool | None = (
            None if eq_pew is None or not math.isfinite(eq_pew) else (eq_pew >= 50.0)
        )
        if cur_ok is not None and new_ok is not None:
            if cur_ok and new_ok:
                sizing_bonus = 0.07
                size_note = f"{sizing_tag.replace(' (size=1.4x)', '')} & EQ_prevEW={eq_pew:+.0f}≥+50 (size=1.6x)"
            elif (not cur_ok) and (not new_ok):
                sizing_bonus = -0.05
                size_note = f"{sizing_tag.replace(' (size=0.6x)', '')} & EQ_prevEW={eq_pew:+.0f}<+50 (size=0.4x)"
            else:
                sizing_bonus = 0.0
                pew_lbl = f"{eq_pew:+.0f}≥+50" if new_ok else f"{eq_pew:+.0f}<+50"
                size_note = f"{sizing_tag.split(' (size=', maxsplit=1)[0]} | EQ_prevEW={pew_lbl} (size=1.0x)"
        elif new_ok is not None:
            sizing_bonus = 0.05 if new_ok else -0.04
            size_note = (
                f"EQ_prevEW={eq_pew:+.0f}≥+50 (size=1.4x)"
                if new_ok
                else f"EQ_prevEW={eq_pew:+.0f}<+50 (size=0.6x)"
            )
        else:
            sizing_bonus = cur_bonus
            size_note = sizing_tag
        conf = round(
            max(
                0.35,
                min(
                    0.96,
                    0.68
                    + 0.14 * min((idio_pre_bps - min_idio_pre_bps) / 200.0, 1.0)
                    + 0.10 * min((prev_rng_cl - min_prev_rng_cl_ratio) / 0.80, 1.0)
                    + sizing_bonus,
                ),
            ),
            4,
        )
        candidates.append(
            (
                idio_pre_bps,
                AlphaLabDetection(
                    signal_type="idio_rngcl135_eq_1500_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Расширенный close-диапазон пред. дня ({prev_rng_cl:.2f}x ≥ {min_prev_rng_cl_ratio:.2f}x, "
                        f"0 весов/дат) CORE-25 15:00 МСК: идиосинкрат. импульс 13:00→15:00 {idio_pre_bps:+.0f} б.п. "
                        f"(актив {raw_pre_bps:+.0f}, EW {ew_mean:+.0f}), {size_note} — продолжение (лонг, 120м, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_idio_rv130_eq_1700_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_prev_rv_rel: float = 1.30,
    min_idio_pre_bps: float = 150.0,
    max_idio_pre_bps: float = 600.0,
    min_basket_size: int = 12,
    min_prev_hours: int = 7,
    rv_lookback_days: int = 20,
    min_hist_days: int = 5,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+③+④ CORE-25 close-only prev_rv1h_rel>=1.30 & idio 14->17>=+150 bp fade short.

    Validated on FULL 3-year (2024-2026) CORE-20 MOEX ISS 1h (14 bps TQBR cost), 77/77 paginated
    real 1m MOEX ISS executions, and blind CH 5m CORE-25 2026 TradeBar5m.close-only transfer (Iter 50):
    - Pure ``TradeBar5m.close`` only (0 OLS beta, 0 weights, 0 dates, CAP-2/day by ``r_i - r_EW``).
    - Prior weekday 1h-sampled realized vol ratio ``prev_rv1h_rel / median(prev_19d) >= 1.30``
      using last close per hour ``10..18 MSK`` (days with ``>= 7`` hours).
    - Trigger once per weekday at ``17:00..17:05 MSK`` on ``ALPHA_LAB_CORE_25_TQBR`` when
      idiosyncratic rally ``+150 <= (r_i - r_EW(14:00->17:00 MSK)) <= +600 bps``; fade short
      over ``60m/90m/100m/120m`` (primary ``100m`` -> ``18:40 MSK`` main-session close).
    - 1h CORE-20 3yr (h=100m, c2): ``n=77 (68d, 41/68+), ALL +33.5, med +19.3, TR +29.5, OOS +39.4,``
      ``WR 64.5%, PF 3.22, D=0.20, WF5 4/5, tcl=+2.59, P12=0.94, 2x +19.5, TTL +10.0(4),``
      ``3/3 yrs+ (+8.5/+45.6/+46.7); EX_MAC +35.1, EX_EOM +35.0, EX_JUL +30.5;``
      ``2D plateau 19/20 PASS (rv>=1.15..1.50 x t=120..180).``
    - Paginated real 1m MOEX ISS (77/77): ``h=100m ALL +37.1, TR +25.2, OOS +54.7, WR 67.7%,``
      ``PF 4.15, D=0.23, WF5 4/5, P12=0.94, 2x +23.1, TTL +12.4(4), decay +0m:+37.1->+10m:+36.3;``
      ``h=60m ALL +33.0 (WF5 4/5, P12=0.90), h=90m +39.4 (P12=0.97), h=120m +34.9 (WF5 4/5, P12=0.91);``
      ``stocks+=13/18, LOTO_min=+31.6, 5/5 DOW+, cond_agree 73/77 (+39.1),``
      ``NO_1600_SAME n=50 (+35.7, OOS +49.0, WF5 4/5, P12=0.94).``
    - Blind CH 5m CORE-25 2026 close-only: ``h=100m c2 n=43 (34d) ALL +22.6, med +35.9, TR +24.0,``
      ``OOS +20.6, WR 61.1%, PF 1.63, WF5 5/5, 2x +8.6, TTL +24.5(9);``
      ``CH prev_rv1h_rel vs 1h CORE-20 parity (n=3841): corr=+0.8120, Prec 70.5%, Rec 71.7%, Acc 83.2%.``
    - Controls: ``OPP_CONT -61.5 (0/5), PL_RV_LO85 -0.2 (OOS -17.2), UNCOND_S +6.0 (OOS -3.2).``
      SHADOW-only under the 0/5 prospective live guard.
    """
    ready: list[tuple[str, TradeBar5m, float, float]] = []
    basket_rets: list[float] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_hours + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1020 <= cur_end_m <= 1025):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        prev_day_hours: dict[str, dict[int, float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if 830 <= b_end_m <= 845:
                    anchor_bar = b
                if 1020 <= b_end_m <= 1025:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk and 10 <= bmsk.hour <= 18:
                prev_day_hours.setdefault(d_iso, {})[bmsk.hour] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        rvs: list[float] = []
        for d_iso in sorted(prev_day_hours)[-rv_lookback_days:]:
            hmap = prev_day_hours[d_iso]
            cls = [hmap[h] for h in sorted(hmap)]
            if len(cls) < min_prev_hours:
                continue
            rv_sq = 0.0
            for idx in range(1, len(cls)):
                lr = math.log(cls[idx] / cls[idx - 1])
                rv_sq += lr * lr
            rvs.append(math.sqrt(rv_sq) * 10_000.0)
        if len(rvs) < min_hist_days:
            continue
        base_vals = sorted(rvs[:-1] if len(rvs) >= 6 else rvs)
        mid = len(base_vals) // 2
        med_rv = (
            base_vals[mid]
            if len(base_vals) % 2 == 1
            else 0.5 * (base_vals[mid - 1] + base_vals[mid])
        )
        prev_rv_rel = rvs[-1] / max(med_rv, 5.0)
        if math.isfinite(prev_rv_rel):
            ready.append((inst_u, cur, raw_pre_bps, prev_rv_rel))

    if len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, raw_pre_bps, prev_rv_rel in ready:
        if prev_rv_rel < min_prev_rv_rel:
            continue
        idio_pre_bps = raw_pre_bps - ew_mean
        if not (min_idio_pre_bps <= idio_pre_bps <= max_idio_pre_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((idio_pre_bps - min_idio_pre_bps) / 200.0, 1.0)
                + 0.10 * min((prev_rv_rel - min_prev_rv_rel) / 0.80, 1.0),
            ),
            4,
        )
        candidates.append(
            (
                idio_pre_bps,
                AlphaLabDetection(
                    signal_type="idio_rv130_eq_1700_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.988, 6),
                    stop_price=round(cur.close * 1.008, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Повышенная 1h RV пред. дня ({prev_rv_rel:.2f}x ≥ {min_prev_rv_rel:.2f}x, "
                        f"0 весов/дат) CORE-25 17:00 МСК: идиосинкрат. вынос 14:00→17:00 {idio_pre_bps:+.0f} б.п. "
                        f"(актив {raw_pre_bps:+.0f}, EW {ew_mean:+.0f}) — возврат (шорт, 100м/120м, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def _compute_prev_rv_k_20_ratio(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    short_days: int,
    long_days: int = 20,
    min_hist_days: int = 15,
    min_10m_points: int = 25,
) -> float | None:
    """Compute strictly causal trailing ``mean(RV_short) / mean(RV_long)`` from 10m-sampled closes."""
    by_day_10m: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= day_msk:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= b_end_m <= 1120 and math.isfinite(b.close) and b.close > 0.0:
            by_day_10m.setdefault(d_iso, {})[b_end_m // 10] = float(b.close)
    rvs: list[float] = []
    for d_iso in sorted(by_day_10m):
        pmap = by_day_10m[d_iso]
        if len(pmap) < min_10m_points:
            continue
        pxs = [pmap[k] for k in sorted(pmap)]
        rv_sq = 0.0
        for idx in range(1, len(pxs)):
            lr = math.log(pxs[idx] / pxs[idx - 1])
            rv_sq += lr * lr
        rvs.append(math.sqrt(rv_sq) * 10_000.0)
    if len(rvs) < min_hist_days or len(rvs) < short_days:
        return None
    tail = rvs[-long_days:]
    mean_long = sum(tail) / len(tail)
    mean_short = sum(rvs[-short_days:]) / short_days
    ratio = mean_short / max(mean_long, 5.0)
    return ratio if math.isfinite(ratio) else None


def evaluate_rv3_130_nofx4_1430_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv_ratio: float = 1.30,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_hist_days: int = 15,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④+⑦ multi-day RV3/RV20>=1.30 NOFX4 14:30 MSK fade (long/short).

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 71/75 paginated real 1m executions (Iter 51):
    - Causal front ``MX/RI/GD/SV`` with trailing 10m-close ``mean(RV_3d) / mean(RV_20d) >= 1.30``
      (prior weekdays ``10:00..18:40 MSK``, ``>= 15`` valid days with ``>= 25`` 10m points).
    - Trigger once per weekday at ``14:30..14:35 MSK`` when ``40 <= |13:30->14:30 MSK| <= 500 bps``;
      fade opposite to the pre-window move over ``120m`` (also strong at ``150m``).
    - 10m 737d (BOTH, 120m): ``n=75 (51d, 32/51+), ALL +42.8, TR +24.4, OOS +70.5, WR 66.7%,``
      ``PF 4.98, D=0.16, WF5 5/5, t=+4.06, tcl=+3.01, DAY +37.69 (P0=1.000, P12=0.986),``
      ``2x +32.2, d3 +28.8, LOTO +26.4, 3/3 yrs+ (+8.6/+34.4/+72.3), 4/4 roots+, TTL +63.4(2);``
      ``EX_MAC_EOM n=46 ALL +56.4 WF5 5/5 t=+4.25 P12=0.998 m=11/12; LONG 5/5 (+37.8), SHORT 5/5 (+48.9);``
      ``2D plateau 13/20 PASS; PL_RV3<=1.00 (n=232) -24.3 (t=-4.49, WF5 0/5) = +67.1 bp spread!``
    - Paginated real 1m MOEX ISS (71/75): ``h=120m ALL +43.9, TR +22.3, OOS +75.1, WR 65.5%,``
      ``PF 5.70, D=0.19, WF5 4/5, t=+3.82, P12=0.981, 2x +33.2, TTL +60.7(2);``
      ``SIGAGREE n=60 (+43.8, WF5 5/5), delay+10m (+41.2, PF 6.23), h=150m (+44.7, TTL +75.6(2)).``
    - 1h-RV cross-estimator check: ``n=90 ALL +26.3 OO +49.6 WF5 5/5 3/3 yrs+ 4/4 roots+.``
      SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI", "GD", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (870 <= cur_end_m <= 875):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 800 <= b_end_m <= 815:
                anchor_bar = b
            if 870 <= b_end_m <= 875:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_pre_bps <= abs(pre_bps) <= max_pre_bps):
            continue
        rv_ratio = _compute_prev_rv_k_20_ratio(
            bars,
            day_msk,
            short_days=3,
            min_hist_days=min_hist_days,
        )
        if rv_ratio is None or rv_ratio < min_rv_ratio:
            continue
        is_long = pre_bps < 0.0
        direction = "long" if is_long else "short"
        signal_type = "rv3_130_nofx4_1430_fade_long" if is_long else "rv3_130_nofx4_1430_fade_short"
        target_price = round(cur.close * (1.010 if is_long else 0.990), 6)
        stop_price = round(cur.close * (0.993 if is_long else 1.007), 6)
        conf = round(
            min(
                0.93,
                0.69
                + 0.12 * min((abs(pre_bps) - min_pre_bps) / 100.0, 1.0)
                + 0.10 * min((rv_ratio - min_rv_ratio) / 0.50, 1.0),
            ),
            4,
        )
        ticker = inst_u.split("_", maxsplit=1)[0]
        dir_ru = "лонг" if is_long else "шорт"
        detections.append(
            AlphaLabDetection(
                signal_type=signal_type,
                ticker=ticker,
                direction=direction,
                entry_price=cur.close,
                target_price=target_price,
                stop_price=stop_price,
                confidence_score=conf,
                reason_ru=(
                    f"Повышенная многодневная волатильность RV3/RV20={rv_ratio:.2f}x (≥{min_rv_ratio:.2f}x, "
                    f"0 весов/дат) {root} 14:30 МСК: пост-клиринговый импульс 13:30→14:30 {pre_bps:+.0f} б.п. — "
                    f"возврат ({dir_ru}, 120м/150м)"
                ),
            )
        )
    return detections


def evaluate_rv5_120_sicr_1030_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv_ratio: float = 1.20,
    min_pre_bps: float = 25.0,
    max_pre_bps: float = 500.0,
    min_hist_days: int = 15,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④+⑦ multi-day RV5/RV20>=1.20 Si/CR 10:30 MSK fade short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 58/58 paginated real 1m executions (Iter 51):
    - Causal front ``Si/CR`` with trailing 10m-close ``mean(RV_5d) / mean(RV_20d) >= 1.20``
      (prior weekdays ``10:00..18:40 MSK``, ``>= 15`` valid days with ``>= 25`` 10m points).
    - Trigger once per weekday at ``10:30..10:35 MSK`` when ``+25 <= 10:00->10:30 MSK <= +500 bps``;
      fade short over ``120m`` (also strong at ``90m/150m``).
    - 10m 737d (SHORT, 120m): ``n=58 (35d, 22/35+), ALL +31.2, TR +41.3, OOS +16.9, WR 62.5%,``
      ``PF 2.72, D=0.28, WF5 5/5, t=+3.66, tcl=+2.82, DAY +29.96 (P0=0.999, P12=0.957),``
      ``2x +21.0, d3 +15.6, LOTO +28.6, 3/3 yrs+ (+55.3/+14.3/+25.7), CR +33.2 / Si +28.6;``
      ``EX_MAC_EOM n=34 ALL +41.0 WF5 5/5 P12=0.982; 2D plateau 20/20 ALL+ (10/20 strict PASS).``
    - Paginated real 1m MOEX ISS (58/58): ``h=120m ALL +29.6, TR +37.8, OOS +18.0, WR 54.2%,``
      ``PF 2.74, D=0.28, WF5 5/5, t=+3.62, P12=0.947, 2x +19.4, delay+10m +24.2 (5/5, P12=0.897),``
      ``SIGAGREE n=49 (+30.2, 5/5), h=150m +31.2 (WR 66.7%, 5/5).``
    - Controls: ``PL_RV<=1.00 -3.9, OPP_CONT_S -3.3, LONG_ONLY -17.1 (1/5), OOU_NOFX4 -27.9 (1/5).``
    - 1h-RV cross-estimator check: ``n=76 ALL +23.2 t=+3.11 WF5 5/5 CR +23.2 / Si +23.2.``
      Caveat: ``TTL>=Sep26 = 0`` events (calm FX regime); strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("SI", "CR") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (630 <= cur_end_m <= 635):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 590 <= b_end_m <= 605:
                anchor_bar = b
            if 630 <= b_end_m <= 635:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_pre_bps <= pre_bps <= max_pre_bps):
            continue
        rv_ratio = _compute_prev_rv_k_20_ratio(
            bars,
            day_msk,
            short_days=5,
            min_hist_days=min_hist_days,
        )
        if rv_ratio is None or rv_ratio < min_rv_ratio:
            continue
        rv3_ratio = _compute_prev_rv_k_20_ratio(
            bars,
            day_msk,
            short_days=3,
            min_hist_days=min_hist_days,
        )
        if rv3_ratio is None:
            size_tag = "rv3=n/a (size=1.0x)"
            size_bonus = 0.0
        elif rv3_ratio >= 1.30:
            size_tag = f"rv3={rv3_ratio:.2f}x≥1.30x (size=1.4x)"
            size_bonus = 0.05
        else:
            size_tag = f"rv3={rv3_ratio:.2f}x<1.30x (size=0.6x)"
            size_bonus = 0.0
        conf = round(
            min(
                0.95,
                0.68
                + 0.13 * min((pre_bps - min_pre_bps) / 80.0, 1.0)
                + 0.10 * min((rv_ratio - min_rv_ratio) / 0.50, 1.0)
                + size_bonus,
            ),
            4,
        )
        ticker = inst_u.split("_", maxsplit=1)[0]
        detections.append(
            AlphaLabDetection(
                signal_type="rv5_120_sicr_1030_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Повышенная FX-волатильность RV5/RV20={rv_ratio:.2f}x (≥{min_rv_ratio:.2f}x, "
                    f"0 весов/дат) {root} 10:30 МСК: утренний вынос 10:00→10:30 {pre_bps:+.0f} б.п., "
                    f"{size_tag} — возврат (шорт, 120м)"
                ),
            )
        )
    return detections


def evaluate_idio_rvrk80_eq_1600_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv_rank: float = 0.80,
    min_idio_pre_bps: float = 150.0,
    max_idio_pre_bps: float = 600.0,
    min_basket_size: int = 12,
    min_prev_hours: int = 7,
    rv_lookback_days: int = 20,
    min_hist_days: int = 10,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+③+④ CORE-25 close-only rv_rank20>=0.80 & idio 13->16<=-150 bp fade long.

    Validated on FULL 3-year (2024-2026) CORE-20 MOEX ISS 1h (14 bps TQBR cost), 58/58 paginated
    real 1m MOEX ISS executions, and blind CH 5m CORE-25 2026 TradeBar5m.close-only transfer (Iter 51):
    - Pure ``TradeBar5m.close`` only (0 OLS beta, 0 weights, 0 dates, CAP-2/day by ``r_i - r_EW``).
    - Prior weekday 1h-sampled realized vol percentile rank ``rv_rank20 >= 0.80`` over trailing
      ``20`` weekdays (``>= 7`` hours ``10..18 MSK``; ``>= 10`` valid prior days).
    - Trigger once per weekday at ``16:00..16:05 MSK`` on ``ALPHA_LAB_CORE_25_TQBR`` when
      idiosyncratic selloff ``-600 <= (r_i - r_EW(13:00->16:00 MSK)) <= -150 bps``; fade long
      over ``120m/160m`` (``18:00/18:40 MSK``).
    - 1h CORE-20 3yr (h=160m, c2): ``n=58 (45d, 27/45+), ALL +46.2, TR +41.9, OOS +52.4, WR 58.3%,``
      ``PF 3.22, D=0.36, WF5 5/5, P12=0.89, 2x +32.2, 3/3 yrs+ (+46.5/+18.8/+59.0),``
      ``2D plateau 13/25 PASS (rv_rank 0.70..0.90 x t=125..200).``
    - Paginated real 1m MOEX ISS (58/58): ``h=120m ALL +43.6, TR +47.0, OOS +38.7, WR 54.2%,``
      ``PF 2.17, D=0.30, WF5 4/5, P12=0.88, 2x +29.6, TTL +6.1(2);``
      ``h=160m ALL +47.2, TR +45.0, OOS +50.4, WR 66.7%, PF 3.05, WF5 5/5, 2x +33.2, TTL +17.4(2).``
    - Blind CH 5m CORE-25 2026: ``h=160m n=22 (16d) ALL +53.9, TR +33.9, OOS +82.8, PF 3.29,``
      ``WF5 4/5, P12=0.88, 2x +39.9; parity CH vs 1h (n=3901): corr=+0.9408, Prec 90.2%, Rec 89.9%, Acc 94.7%.``
    - Controls: ``OPP_CONT -83.2 (0/5), PL_RANK<=0.40 -10.4 (OOS -52.7), OPP_SIDE_FADE -7.6 (OOS -9.1).``
      Caveat: shares high-vol regime days with ``idio_rngcl135_eq_1600_fade_short`` (53/58 same sym/day)
      but ``0.0%`` signal overlap (opposite dip->long side); strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, float]] = []
    basket_rets: list[float] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_hours + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        prev_day_hours: dict[str, dict[int, float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if 770 <= b_end_m <= 785:
                    anchor_bar = b
                if 960 <= b_end_m <= 965:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk and 10 <= bmsk.hour <= 18:
                prev_day_hours.setdefault(d_iso, {})[bmsk.hour] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        rvs: list[float] = []
        for d_iso in sorted(prev_day_hours)[-rv_lookback_days:]:
            hmap = prev_day_hours[d_iso]
            cls = [hmap[h] for h in sorted(hmap)]
            if len(cls) < min_prev_hours:
                continue
            rv_sq = 0.0
            for idx in range(1, len(cls)):
                lr = math.log(cls[idx] / cls[idx - 1])
                rv_sq += lr * lr
            rvs.append(math.sqrt(rv_sq) * 10_000.0)
        if len(rvs) < min_hist_days:
            continue
        prev_rv = rvs[-1]
        rv_rank = sum(1 for val in rvs if val <= prev_rv) / len(rvs)
        if math.isfinite(rv_rank):
            ready.append((inst_u, cur, raw_pre_bps, rv_rank))

    if len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    cs_rsj_rat: float | None = None
    cs_rsk_rat: float | None = None
    if ready:
        day_msk_cs = (ready[0][1].ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        cs_rsj_rat = _compute_core25_cs_iqr_ratio(
            bars_by_inst,
            day_msk_cs,
            kind="rsj",
            min_prev_hours=5,
        )
        cs_rsk_rat = _compute_core25_cs_iqr_ratio(
            bars_by_inst,
            day_msk_cs,
            kind="rsk",
            min_prev_hours=5,
        )
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, raw_pre_bps, rv_rank in ready:
        if rv_rank < min_rv_rank:
            continue
        idio_pre_bps = raw_pre_bps - ew_mean
        if not (-max_idio_pre_bps <= idio_pre_bps <= -min_idio_pre_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.93,
            0.68
            + 0.14 * min((abs(idio_pre_bps) - min_idio_pre_bps) / 200.0, 1.0)
            + 0.10 * min((rv_rank - min_rv_rank) / 0.20, 1.0),
        )
        # Iteration 77 zero-drop 2x2 BBK26 sizing: CORE-25 CS-RSJ IQR_rat<=0.80 + CS-RSK IQR_rat<=0.80
        # (1.6x/1.0x/0.4x, fallback to Iter 76 RSJ 1.4x/0.6x if RSK missing, 0 drops).
        # Full 59/59 real 1m (miss_1m=0): base=+43.6 -> CUR(RSJ)=+58.1 -> 2x2=+68.0 (+24.36, P0=0.9870,
        # WF3=[+4.9,+26.7,+45.0], 3/3 yrs+ +12.8/+13.7/+45.0, d10=+19.6); buckets 0.4x(20)=-17.9,
        # 1.0x(6)=+1.8, 1.6x(33)=+88.5; incremental vs CUR d=+9.89 P=0.9918 WF3=[+4.4,+5.4,+21.5]
        # 3/3 yrs+ (+5.4/+0.3/+21.5), d10=+8.7; 5/5 plateau (rsk<=0.70..0.90). CH 5m->1h parity:
        # eq_rsj corr=+0.8158 Acc=78.3%, eq_rsk corr=+0.8291 Acc=81.7%.
        sz_note = ""
        has_rsj = cs_rsj_rat is not None and math.isfinite(cs_rsj_rat)
        has_rsk = cs_rsk_rat is not None and math.isfinite(cs_rsk_rat)
        if has_rsj and has_rsk:
            assert cs_rsj_rat is not None and cs_rsk_rat is not None
            votes = int(cs_rsj_rat <= 0.80) + int(cs_rsk_rat <= 0.80)
            if votes == 2:
                conf = round(min(0.95, base_conf + 0.08), 4)
                sz_note = f", cs_rsj_iqr={cs_rsj_rat:.2f}≤0.80+cs_rsk_iqr={cs_rsk_rat:.2f}≤0.80 (size=1.6x)"
            elif votes == 1:
                conf = round(base_conf, 4)
                sz_note = f", cs_rsj_iqr={cs_rsj_rat:.2f}/cs_rsk_iqr={cs_rsk_rat:.2f} (1/2, size=1.0x)"
            else:
                conf = round(max(0.35, base_conf - 0.07), 4)
                sz_note = f", cs_rsj_iqr={cs_rsj_rat:.2f}>0.80+cs_rsk_iqr={cs_rsk_rat:.2f}>0.80 (size=0.4x)"
        elif has_rsj:
            assert cs_rsj_rat is not None
            if cs_rsj_rat <= 0.80:
                conf = round(min(0.95, base_conf + 0.06), 4)
                sz_note = f", cs_rsj_iqr={cs_rsj_rat:.2f}≤0.80 (size=1.4x)"
            else:
                conf = round(max(0.35, base_conf - 0.05), 4)
                sz_note = f", cs_rsj_iqr={cs_rsj_rat:.2f}>0.80 (size=0.6x)"
        else:
            conf = round(base_conf, 4)
        candidates.append(
            (
                abs(idio_pre_bps),
                AlphaLabDetection(
                    signal_type="idio_rvrk80_eq_1600_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Высокий перцентиль 1h RV пред. дня (rv_rank20={rv_rank:.2f} ≥ {min_rv_rank:.2f}, "
                        f"0 весов/дат) CORE-25 16:00 МСК: идиосинкрат. пролив 13:00→16:00 {idio_pre_bps:+.0f} б.п. "
                        f"(актив {raw_pre_bps:+.0f}, EW {ew_mean:+.0f}){sz_note} — отскок (лонг, 120м/160м, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def _is_monthly_forts_root(inst: str, root: str) -> bool:
    u = (inst or "").strip().upper()
    if not u.endswith("_SPBFUT"):
        return False
    head = u.split("_", maxsplit=1)[0]
    return (
        len(head) == len(root) + 2
        and head.startswith(root)
        and head[-2] in "FGHJKMNQUVXZ"
        and head[-1].isdigit()
    )


def _compute_all6_disp_am_1200_rel(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    day_msk: str,
    *,
    min_roots: int = 4,
    min_hist_days: int = 15,
) -> float | None:
    """Compute strictly causal ALL6 10:00->12:00 MSK cross-sectional dispersion relative to 20d median."""
    root_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched = next(
            (r for r in ("MX", "RI", "GD", "SV", "SI", "CR") if _is_cbr_forts_root(inst_u, r)),
            None,
        )
        if matched is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) >= 2:
            root_groups.setdefault(matched, []).append((inst_u, day_msk, bars))
    if len(root_groups) < min_roots:
        return None
    am_ret_by_day: dict[str, list[float]] = {}
    for root in sorted(root_groups):
        picked = _select_front_forts_contract(root_groups[root])
        if picked is None:
            continue
        _, bars = picked
        by_day_px: dict[str, tuple[float | None, float | None]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            if d_iso > day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            p0, p1 = by_day_px.get(d_iso, (None, None))
            if 595 <= b_end_m <= 615 and p0 is None:
                p0 = float(b.close)
            if 710 <= b_end_m <= 725:
                p1 = float(b.close)
            by_day_px[d_iso] = (p0, p1)
        for d_iso, (p0, p1) in by_day_px.items():
            if p0 and p1 and p0 > 0.0:
                am_ret_by_day.setdefault(d_iso, []).append((p1 / p0 - 1.0) * 10_000.0)
    today_vals = am_ret_by_day.get(day_msk, [])
    if len(today_vals) < min_roots:
        return None
    prior_disps = [
        statistics.pstdev(am_ret_by_day[d_iso])
        for d_iso in sorted(am_ret_by_day)
        if d_iso < day_msk and len(am_ret_by_day[d_iso]) >= min_roots
    ]
    if len(prior_disps) < min_hist_days:
        return None
    med = statistics.median(prior_disps[-20:])
    return statistics.pstdev(today_vals) / max(med, 5.0)


def evaluate_rv3_110_mxri_1230_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv_ratio: float = 1.10,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_hist_days: int = 15,
    high_disp_threshold: float = 1.25,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+③+④+⑦ RV3/RV20>=1.10 MX/RI 12:30 MSK fade short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 81/86 paginated real 1m executions (Iter 52):
    - Causal front ``MX/RI`` with trailing 10m-close ``mean(RV_3d) / mean(RV_20d) >= 1.10``
      (prior weekdays ``10:00..18:40 MSK``, ``>= 15`` valid days).
    - Trigger once per weekday at ``12:30..12:35 MSK`` when ``+40 <= 10:30->12:30 MSK <= +500 bps``;
      fade short over ``120m`` (``14:30 MSK``). Zero-drop sizing metadata: ``1.4x`` when causal
      ALL6 morning dispersion ``disp_am_1200_rel >= 1.25``, ``0.6x`` when ``< 1.25``, ``1.0x`` fallback.
    - 10m 737d: ``n=86 (62d) ALL +31.3 TR +32.6 OOS +29.5 WR 68.6% PF 2.70 D=0.129 WF5 5/5``
      ``t=+4.23 DAY +34.9 (P12=0.994) 2x +20.7 3/3 yrs+ (+30.1/+32.4/+31.1) MX+14.5/RI+41.8;``
      ``EX_MAC_EOM n=58 ALL +35.9 WF5 5/5; 3D plateau 46/60 PASS; PL_RV3<=1.00 -21.3 (0/5) = +52.6 bp spread!``
    - Paginated real 1m MOEX ISS (81/86): ``d+0m ALL +31.8 TR +33.1 OOS +30.0 WR 69.7% PF 2.77``
      ``WF5 5/5 t=+4.16 P12=0.997 2x +21.3 3/3 yrs+ (+33.2/+35.2/+28.5).``
    - With ``disp_am_1200_rel >= 1.25`` (sizing ``1.4x``): ``1m 39/41 ALL +40.8 OOS +44.5 WR 75.0%``
      ``PF 12.46 WF5 5/5 t=+5.91 P12=1.000 TTL +39.4(2/2+), 3D plateau 57/60 PASS, MX+41.6/RI+40.2!``
      SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (750 <= cur_end_m <= 755):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 620 <= b_end_m <= 635:
                anchor_bar = b
            if 750 <= b_end_m <= 755:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_pre_bps <= pre_bps <= max_pre_bps):
            continue
        rv_ratio = _compute_prev_rv_k_20_ratio(
            bars,
            day_msk,
            short_days=3,
            min_hist_days=min_hist_days,
        )
        if rv_ratio is None or rv_ratio < min_rv_ratio:
            continue
        disp_rel = _compute_all6_disp_am_1200_rel(bars_by_inst, day_msk)
        if disp_rel is None:
            size_mult = 1.0
            disp_tag = "disp12=n/a (size=1.0x)"
        elif disp_rel >= high_disp_threshold:
            size_mult = 1.4
            disp_tag = f"disp12={disp_rel:.2f}x≥{high_disp_threshold:.2f}x (size={size_mult:.1f}x)"
        else:
            size_mult = 0.6
            disp_tag = f"disp12={disp_rel:.2f}x<{high_disp_threshold:.2f}x (size={size_mult:.1f}x)"
        conf = round(
            min(
                0.94,
                0.69
                + 0.10 * min((pre_bps - min_pre_bps) / 100.0, 1.0)
                + 0.08 * min((rv_ratio - min_rv_ratio) / 0.50, 1.0)
                + (0.06 if size_mult > 1.0 else 0.0),
            ),
            4,
        )
        ticker = inst_u.split("_", maxsplit=1)[0]
        detections.append(
            AlphaLabDetection(
                signal_type="rv3_110_mxri_1230_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Расширение волатильности RV3/RV20={rv_ratio:.2f}x (≥{min_rv_ratio:.2f}x, "
                    f"0 весов/дат) {root} 12:30 МСК: ралли 10:30→12:30 +{pre_bps:.0f} б.п., {disp_tag} — "
                    f"откат (шорт, 120м/150м)"
                ),
            )
        )
    return detections


def evaluate_brbm_wed_1620_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 800.0,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ②+⑦ BR/BM Wednesday 16:20 MSK pre-EIA dip fade long.

    Validated on full 2023-2026 MOEX ISS 10m (BR 791d / BM 518d, 154/155 Wed 15:20 backfilled)
    and 43/43 paginated real 1m executions (Iter 52):
    - Causal front monthly Brent contract ``BR/BM`` on Wednesday ``16:20..16:25 MSK``
      when ``-800 <= 15:20->16:20 MSK <= -40 bps``; fade long over ``120m`` (``18:20 MSK``) / ``150m``.
    - 10m (BR+BM): ``n=43 (31d) ALL +44.5 TR +53.2 OOS +32.5 WR 77.8% PF 3.57 D=0.153 WF5 4/5``
      ``DAY +44.0 (P0=1.00, P12=0.98) c2x +33.0 TTL +47.6(7) 4/4 yrs+ (+4.1/+37.0/+7.7/+58.0)``
      ``BR +48.4(25)/BM +39.2(18); Mon -20.2/Tue -27.2/Wed +44.5/Thu +4.4/Fri -0.4; CONT_S -67.5 (0/5).``
    - Paginated real 1m (43/43): ``d+0m ALL +34.8 TR +39.1 OOS +28.8 WR 72.2% PF 3.12 WF5 4/5``
      ``4/4 yrs+ (+7.2/+30.7/+6.8/+44.2), d+20m +33.9 (PF 5.98, P12=0.893),``
      ``cond_agree n=33 +43.2 (WF5 5/5, P12=0.980, BM+47.9/BR+40.6), h=150m +43.1 (WR 88.2%, WF5 5/5).``
      SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() != 2:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (980 <= cur_end_m <= 985):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 910 <= b_end_m <= 925:
                anchor_bar = b
            if 980 <= b_end_m <= 985:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_pre_bps <= pre_bps <= -min_pre_bps):
            continue
        conf = round(min(0.92, 0.70 + 0.14 * min((abs(pre_bps) - min_pre_bps) / 120.0, 1.0)), 4)
        ticker = inst_u.split("_", maxsplit=1)[0]
        detections.append(
            AlphaLabDetection(
                signal_type="brbm_wed_1620_fade_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.010, 6),
                stop_price=round(cur.close * 0.992, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Средовой выкуп нефти {root} 16:20 МСК (пред-EIA, 0 весов/дат): "
                    f"снижение 15:20→16:20 {pre_bps:+.0f} б.п. — возврат вверх (лонг, 120м/150м)"
                ),
            )
        )
    return detections


def _compute_intraday_rv_rsj_10m(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    start_end_m: int,
    cutoff_end_m: int,
) -> tuple[float, float] | None:
    """Compute strictly causal 10m-sampled ``(RV_bps, RSJ)`` within ``[start_end_m, cutoff_end_m]`` MSK."""
    pmap: dict[int, float] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.strftime("%Y-%m-%d") != day_msk:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if start_end_m <= b_end_m <= cutoff_end_m and math.isfinite(b.close) and b.close > 0.0:
            pmap[b_end_m // 10] = float(b.close)
    if len(pmap) < 4:
        return None
    pxs = [pmap[k] for k in sorted(pmap)]
    rp = 0.0
    rn = 0.0
    for idx in range(1, len(pxs)):
        lr = math.log(pxs[idx] / pxs[idx - 1])
        if lr > 0.0:
            rp += lr * lr
        elif lr < 0.0:
            rn += lr * lr
    tot = rp + rn
    if tot <= 1e-12:
        return None
    return math.sqrt(tot) * 10_000.0, (rp - rn) / tot


def _compute_prev_rv_rank20_10m(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    long_days: int = 20,
    min_hist_days: int = 15,
    min_10m_points: int = 15,
) -> float | None:
    """Compute strictly causal trailing 20-day percentile rank of prior weekday 10m-close RV."""
    by_day_10m: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= day_msk:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= b_end_m <= 1120 and math.isfinite(b.close) and b.close > 0.0:
            by_day_10m.setdefault(d_iso, {})[b_end_m // 10] = float(b.close)
    rvs: list[float] = []
    for d_iso in sorted(by_day_10m):
        pmap = by_day_10m[d_iso]
        if len(pmap) < min_10m_points:
            continue
        pxs = [pmap[k] for k in sorted(pmap)]
        rv_sq = 0.0
        for idx in range(1, len(pxs)):
            lr = math.log(pxs[idx] / pxs[idx - 1])
            rv_sq += lr * lr
        rvs.append(math.sqrt(rv_sq) * 10_000.0)
    if len(rvs) < min_hist_days:
        return None
    tail = rvs[-long_days:]
    prev_rv = tail[-1]
    return sum(1 for x in tail if x <= prev_rv) / len(tail)


def evaluate_rv3_110_rvacc130_mxri_1130_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv_ratio: float = 1.10,
    min_rv_accel: float = 1.30,
    min_abs_pre_bps: float = 25.0,
    max_abs_pre_bps: float = 500.0,
    min_hist_days: int = 15,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④+⑦ RV3/RV20>=1.10 & intraday RV-accel>=1.30 MX/RI 11:30 MSK fade.

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 51/51 paginated real 1m executions (Iter 53):
    - Causal front ``MX/RI`` with ``RV_3d/RV_20d >= 1.10`` and strictly causal morning acceleration
      ``RV(10:45..11:30 MSK) / RV(10:00..10:45 MSK) >= 1.30`` (10m-close sampled).
    - Trigger once per weekday at ``11:30..11:35 MSK`` when ``25 <= |10:30->11:30 MSK| <= 500 bps``;
      fade over ``120m`` (``13:30``) / ``150m`` (``14:00``).
    - 10m 737d: ``n=51 (43d) ALL +26.9 TR +28.2 OOS +25.1 WR 66.7% PF 2.68 D=0.138 WF5 5/5``
      ``2x +16.3 TTL +24.6(3) 3/3 yrs+; PL_INV -10.8 (0/5), OPP_CONT -48.1 (0/5), NOOV vs 12:30 n=32 +18.1 (5/5).``
    - Paginated real 1m (47/51 cond_ag): ``d+0m ALL +34.6 TR +41.1 OOS +24.9 WR 63.2% PF 2.80``
      ``WF5 5/5 P0=0.997 P12=0.936 2x +24.0 TTL +29.7(3) 3/3 yrs+ (+7.9/+71.9/+25.5) MX+24.7/RI+45.8;``
      ``d+1m +37.0 (5/5), d+10m +29.8 (WR 73.7%), d+20m +27.7 (5/5); h=150m d+10m +36.3 (PF 3.26, 5/5).``
      Caveat: CH 5m->10m ``rv_acc@1130`` corr=+0.56 (Acc 76.8%); strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (690 <= cur_end_m <= 695):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 620 <= b_end_m <= 635:
                anchor_bar = b
            if 690 <= b_end_m <= 695:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        rv_ratio = _compute_prev_rv_k_20_ratio(bars, day_msk, short_days=3, min_hist_days=min_hist_days)
        if rv_ratio is None or rv_ratio < min_rv_ratio:
            continue
        s1 = _compute_intraday_rv_rsj_10m(bars, day_msk, 600, 645)
        s2 = _compute_intraday_rv_rsj_10m(bars, day_msk, 645, 695)
        if s1 is None or s2 is None or s1[0] <= 2.0:
            continue
        rv_acc = s2[0] / s1[0]
        if rv_acc < min_rv_accel:
            continue
        is_long = pre_bps < 0.0
        conf = round(
            min(
                0.93,
                0.68
                + 0.11 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)
                + 0.08 * min((rv_acc - min_rv_accel) / 0.80, 1.0)
                + 0.06 * min((rv_ratio - min_rv_ratio) / 0.50, 1.0),
            ),
            4,
        )
        ticker = inst_u.split("_", maxsplit=1)[0]
        detections.append(
            AlphaLabDetection(
                signal_type=(
                    "rv3_110_rvacc130_mxri_1130_fade_long"
                    if is_long
                    else "rv3_110_rvacc130_mxri_1130_fade_short"
                ),
                ticker=ticker,
                direction="long" if is_long else "short",
                entry_price=cur.close,
                target_price=round(cur.close * (1.008 if is_long else 0.992), 6),
                stop_price=round(cur.close * (0.994 if is_long else 1.006), 6),
                confidence_score=conf,
                reason_ru=(
                    f"Ускорение утренней волатильности {root} 11:30 МСК (0 весов/дат): "
                    f"RV3/RV20={rv_ratio:.2f}x, RV_acc={rv_acc:.2f}x≥{min_rv_accel:.2f}x, "
                    f"ход 10:30→11:30 {pre_bps:+.0f} б.п. — возврат ({'лонг' if is_long else 'шорт'}, 120м/150м)"
                ),
            )
        )
    return detections


def evaluate_rsjam_n45_all6_1500_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_rsj_am: float = -0.45,
    min_pre_bps: float = 25.0,
    max_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④+⑦ intraday RSJ_am<=-0.45 ALL6 15:00 MSK fade short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 35/35 paginated real 1m executions (Iter 53):
    - Causal front ``ALL6 = MX/RI/GD/SV/Si/CR`` with strictly causal 10m-close intraday semivariance
      asymmetry ``RSJ_am(10:00..15:00 MSK) <= -0.45`` (downside-dominated session).
    - Trigger once per weekday at ``15:00..15:05 MSK`` when ``+25 <= 14:00->15:00 MSK <= +500 bps``;
      fade short over ``120m`` (``17:00 MSK``).
    - 10m 737d: ``n=35 (30d) ALL +40.4 TR +51.3 OOS +24.1 WR 64.3% PF 3.72 D=0.294 WF5 5/5``
      ``2x +29.8 TTL +25.2(5) 3/3 yrs+ (+34.8/+41.1/+41.1) 6/6 roots+;``
      ``PL_INV -10.7 (1/5), OPP_CONT -24.6 (0/5), NOOV vs 12:30/14:30 n=28 +22.5 (5/5).``
    - Paginated real 1m (35/35 all_10m): ``ALL +41.6 TR +52.4 OOS +25.5 WR 71.4% PF 3.78 WF5 5/5``
      ``P0=0.981 P12=0.893 2x +31.0 TTL +29.4(5) 3/3 yrs+ 6/6 roots+;``
      ``cond_ag n=28: d+0m +43.9 → d+10m +42.4 (WR 83.3%, PF 12.00) → d+20m +45.7 (WR 91.7%, PF 19.50).``
    - CH 5m->10m parity: ``n=348 corr=+0.8333 Rec=87.2% Acc=91.7%``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI", "GD", "SV", "SI", "CR") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 830 <= b_end_m <= 845:
                anchor_bar = b
            if 900 <= b_end_m <= 905:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_pre_bps <= pre_bps <= max_pre_bps):
            continue
        s_am = _compute_intraday_rv_rsj_10m(bars, day_msk, 600, 905)
        if s_am is None or s_am[1] > max_rsj_am:
            continue
        rsj_am = s_am[1]
        conf = round(
            min(
                0.93,
                0.69
                + 0.12 * min((pre_bps - min_pre_bps) / 80.0, 1.0)
                + 0.10 * min((max_rsj_am - rsj_am) / 0.35, 1.0),
            ),
            4,
        )
        ticker = inst_u.split("_", maxsplit=1)[0]
        detections.append(
            AlphaLabDetection(
                signal_type="rsjam_n45_all6_1500_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Нисходящая асимметрия дня {root} 15:00 МСК (0 весов/дат): "
                    f"RSJ_am={rsj_am:+.2f}≤{max_rsj_am:+.2f}, отскок 14:00→15:00 +{pre_bps:.0f} б.п. — "
                    f"возврат (шорт, 120м)"
                ),
            )
        )
    return detections


def evaluate_brbm_rvrk75_1700_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv_rank: float = 0.75,
    min_pre_bps: float = 60.0,
    max_pre_bps: float = 800.0,
    min_hist_days: int = 15,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+⑦ BR/BM RV-rank20>=0.75 17:00 MSK dip fade long.

    Validated on full 2024-2026 MOEX ISS 10m (BR 791d / BM 518d, +273/273 backfilled BM days)
    and 67/68 paginated real 1m executions (Iter 53):
    - Causal front monthly Brent contract ``BR/BM`` with prior-day 10m-close ``rv_rank20 >= 0.75``
      on any weekday at ``17:00..17:05 MSK`` when ``-800 <= 15:00->17:00 MSK <= -60 bps``;
      fade long over ``90m`` (``18:30 MSK``, pre-clearing) / ``60m`` (``18:00 MSK``).
    - 10m (h=90m): ``n=68 (54d) ALL +34.6 TR +39.9 OOS +27.1 WR 57.1% PF 2.09 D=0.160 WF5 5/5``
      ``t=+2.95 DAY +33.5 (P0=0.990, P12=0.938) 2x +23.1 d2 +27.0 TTL +66.3(14)``
      ``3/3 yrs+ (+21.7/+34.9/+38.2) BM+31.2/BR+36.6 5/5 DOW+ (Mon+32/Tue+57/Wed+29/Thu+19/Fri+49).``
    - Paginated real 1m (56/68 cond_ag): ``h=90m d+0m ALL +35.0 TR +43.5 OOS +22.8 PF 2.01``
      ``WF5 4/5 P0=0.975 P12=0.913 2x +23.5 TTL +68.6(11) 3/3 yrs+ BM+30.2/BR+37.1;``
      ``h=60m d+0m +22.9, d+10m +21.6 (WR 73.9%, PF 2.87, TTL +62.4).``
    - 3D plateau 28/80 PASS; overlap vs ``brbm_wed_1620_fade_long`` = 9/68 (13.2%, EX-WED +36.3 WF5 5/5).
    - CH 5m->10m parity: ``n=32 corr=+0.8154 Rec=83.3% Acc=84.4%``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    ri_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        if _is_cbr_forts_root(inst_u, "RI"):
            ri_groups.append((inst_u, msk.strftime("%Y-%m-%d"), bars))
            continue
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1020 <= cur_end_m <= 1025):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    ri_picked = _select_front_forts_contract(ri_groups) if ri_groups else None
    ri_bars = ri_picked[1] if ri_picked is not None else None

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 890 <= b_end_m <= 905:
                anchor_bar = b
            if 1020 <= b_end_m <= 1025:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_pre_bps <= pre_bps <= -min_pre_bps):
            continue
        rv_rank = _compute_prev_rv_rank20_10m(bars, day_msk, min_hist_days=min_hist_days)
        if rv_rank is None or rv_rank < min_rv_rank:
            continue
        base_conf = min(
            0.93,
            0.69
            + 0.14 * min((abs(pre_bps) - min_pre_bps) / 140.0, 1.0)
            + 0.08 * min((rv_rank - min_rv_rank) / 0.25, 1.0),
        )
        # Iter 74 zero-drop sizing (EX-CBR real 1m h90 n=57, no drops):
        # 5d oil lag vs RI (ret_5d[root]-ret_5d[RI]) <= -150 bps -> 1.4x (+0.05 conf),
        # > -150 bps -> 0.6x (-0.04 conf), fallback 1.0x when RI history unavailable.
        # 33/20 hi=+72.9 lo=-11.7 d=+14.48 P=0.9998 WF3=[23.8,9.9,9.3] TTLd=+9.9(10);
        # flat plateau -100..-250; CH 5m->10m parity n=52 Prec=85.0% Rec=73.9% Acc=82.7%.
        conf_f = base_conf
        size_note = ""
        if ri_bars is not None:
            r5_root = _compute_causal_ret_5d_bps(bars, day_msk, min_prev_bars_per_day=12)
            r5_ri = _compute_causal_ret_5d_bps(ri_bars, day_msk, min_prev_bars_per_day=12)
            if r5_root is not None and r5_ri is not None:
                xd5 = r5_root - r5_ri
                if math.isfinite(xd5):
                    if xd5 <= -150.0:
                        conf_f = min(0.95, base_conf + 0.05)
                        size_note = f", ri_xd5={xd5:+.0f}бп≤-150 (size=1.4x)"
                    else:
                        conf_f = max(0.35, base_conf - 0.04)
                        size_note = f", ri_xd5={xd5:+.0f}бп>-150 (size=0.6x)"
        conf = round(conf_f, 4)
        ticker = inst_u.split("_", maxsplit=1)[0]
        detections.append(
            AlphaLabDetection(
                signal_type="brbm_rvrk75_1700_fade_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.010, 6),
                stop_price=round(cur.close * 0.992, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Выкуп пролива нефти {root} 17:00 МСК (RV-rank20={rv_rank:.2f}≥{min_rv_rank:.2f}"
                    f"{size_note}, 0 весов/дат): падение 15:00→17:00 {pre_bps:+.0f} б.п. — возврат вверх (лонг, 60м/90м)"
                ),
            )
        )
    return detections


def evaluate_er_am16_lo15_sicr_1600_cont_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_er_am16: float = 0.15,
    min_abs_pre_bps: float = 25.0,
    max_abs_pre_bps: float = 500.0,
    min_10m_points: int = 6,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④+⑦ choppy-AM ER(10->16)<=0.15 Si/CR 16:00 MSK cont short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 32/32 paginated real 1m executions, and
    strict UTC->MSK ClickHouse 5m->10m parity (Iter 54):
    - Causal quarterly front ``Si/CR`` on any weekday at ``16:00..16:05 MSK``.
    - Intraday 10m-resampled Kaufman Efficiency Ratio over ``10:00..16:00 MSK`` ``<= 0.15``
      (low-efficiency coiled session) with ``15:30->16:00 MSK`` breakdown in ``[-500, -25] bps``.
    - 10m 737d (120m): ``n=32 (24d) ALL +35.9 TR +19.2 OOS +60.3 WR 76.9% PF 28.74 D=0.32``
      ``WF5 5/5 t=+4.10 c2x=+25.3 d2=+23.4 d3=+19.4 DAY=+29.4 (P0=1.000, P12=0.963)``
      ``3/3 yrs+ (+32.2/+9.6/+66.5) CR+33.7(17)/Si+38.4(15) EX-EOM28 +41.5(27) TTL +44.9(2).``
    - Paginated real 1m MOEX ISS (32/32): ``d+0m ALL +35.5 OOS +59.3 WR 76.9% PF 28.29 WF5 5/5,``
      ``d+1m +35.5 (WR 84.6%), d+2m +37.3 (5/5), d+5m +30.5 (5/5), d+10m +36.1 (4/5), d+20m +32.2.``
    - Controls: ``3D plateau 17/64 PASS; OPP_FADE -14.1 (1/5); PL_ER>=0.25 -5.4 (2/5);``
      ``LONG -7.1 (2/5); OOU MXRI -8.9 (1/5) / GDSV -23.0 (0/5).``
    - CH UTC->MSK 5m->10m parity: ``n=118 corr=+0.7028 Prec=80.4% Rec=77.1% Acc=83.1%.``
      Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("SI", "CR") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_10m_points:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        buckets_10m: dict[int, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 965:
                b10 = ((b_end_m + 9) // 10) * 10
                buckets_10m[b10] = float(b.close)
            if 920 <= b_end_m <= 935:
                anchor_bar = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        if len(buckets_10m) < min_10m_points:
            continue
        pts = [buckets_10m[k] for k in sorted(buckets_10m)]
        path_len = sum(abs(pts[idx] - pts[idx - 1]) for idx in range(1, len(pts)))
        if path_len <= 1e-12:
            continue
        er_am16 = abs(pts[-1] - pts[0]) / path_len
        if not math.isfinite(er_am16) or er_am16 > max_er_am16:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_abs_pre_bps <= pre_bps <= -min_abs_pre_bps):
            continue
        rng_am_bp = ((max(pts) - min(pts)) / pts[0]) * 10_000.0 if pts[0] > 0.0 else 0.0
        if math.isfinite(rng_am_bp) and rng_am_bp >= 85.0:
            size_delta = 0.05
            size_note = f", rng_am={rng_am_bp:.0f}бп≥85 (size=1.4x)"
        else:
            size_delta = 0.0
            size_note = f", rng_am={rng_am_bp:.0f}бп<85 (size=0.6x)"
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 80.0, 1.0)
                + 0.10 * min((max_er_am16 - er_am16) / max(max_er_am16, 0.01), 1.0)
                + size_delta,
            ),
            4,
        )
        ticker = inst_u.split("_", maxsplit=1)[0]
        detections.append(
            AlphaLabDetection(
                signal_type="er_am16_lo15_sicr_1600_cont_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Пробой после сжатия {root} 16:00 МСК (ER 10→16={er_am16:.2f}≤{max_er_am16:.2f}, "
                    f"0 весов/дат): спуск 15:30→16:00 {pre_bps:+.0f} б.п.{size_note} — продолжение вниз (шорт, 120м)"
                ),
            )
        )
    return detections


def _median_value(values: Sequence[float]) -> float:
    """Compute pure-stdlib median for a non-empty float sequence."""
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2 == 1:
        return ordered[mid]
    return 0.5 * (ordered[mid - 1] + ordered[mid])


def _pstdev_value(values: Sequence[float]) -> float:
    """Compute pure-stdlib population standard deviation for a non-empty float sequence."""
    mean_v = sum(values) / len(values)
    var_v = sum((x - mean_v) ** 2 for x in values) / len(values)
    return math.sqrt(max(var_v, 0.0))


def evaluate_idio_rvrk80_disp125_eq_1500_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv_rank20: float = 0.80,
    min_disp_rel: float = 1.25,
    min_idio_pre_bps: float = 100.0,
    max_idio_pre_bps: float = 600.0,
    min_basket_size: int = 12,
    lookback_days: int = 20,
    min_hist_days: int = 8,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+③+④ CORE-25 close-only rv_rank20>=0.80 & disp>=1.25 15:00 MSK long.

    Validated on FULL 3-year (2024-2026) CORE-20 MOEX ISS 1h (14 bps TQBR cost), 69/69 paginated
    real 1m MOEX ISS executions, exact orthogonality against all 4 active 15:00 EQ evaluators, and
    blind CH 5m CORE-25 2026 transfer (Iter 53/54):
    - Pure ``TradeBar5m.close`` only (0 OLS beta, 0 weights, 0 dates, CAP-2/day by ``r_i - r_EW``).
    - Trigger once per weekday at ``15:00..15:05 MSK`` on ``ALPHA_LAB_CORE_25_TQBR`` when:
      1) cross-sectional ``10:00->15:00`` dispersion / median(prior 20d) ``>= 1.25``;
      2) stock trailing 20d hourly-resampled realized vol percentile rank ``rv_rank20 >= 0.80``;
      3) idiosyncratic midday impulse ``+100 <= (r_i - r_EW(13:00->15:00)) <= +600 bps``.
    - Real 1m ALL (69/69, 49d): ``d+0m ALL +35.8 TR +14.0 OOS +67.6 WR 64.3% PF 5.10 WF5 5/5``
      ``2x +21.8 TTL +75.7(5) 3/3 yrs+ (+22.4/+40.9/+47.4); d+1m +36.1 (WR 71.4%, 5/5); d+5m +37.2.``
    - Exact signal orthogonality vs all 4 active 15:00 EQ functions: overlap only ``11/69 (15.9%)``;
      ``STRICT NOOV n=58 (46d) ALL +21.6 TR +15.1 OOS +30.8 WR 58.3% PF 2.60 WF5 4/5 TTL +75.7(5)``
      ``(1m d+1m +20.7 WR 66.7%, d+5m +20.0); OVERLAP n=11 ALL +110.5 (WR 100%).``
    - Blind CH 5m CORE-25 2026: ``n=5 (5d, 0/5 overlap) ALL +24.3 OOS +33.4 WR 100% TTL +24.3(5).``
      Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, float]] = []
    basket_rets: list[float] = []
    disp_rets_by_day: dict[str, list[float]] = {}
    target_day_msk: str | None = None

    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        target_day_msk = day_msk
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_1300: TradeBar5m | None = None
        today_1000: TradeBar5m | None = None
        prev_day_hours: dict[str, dict[int, float]] = {}
        prev_day_1000: dict[str, float] = {}
        prev_day_1500: dict[str, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if today_1000 is None and 600 <= b_end_m <= 615:
                    today_1000 = b
                if 770 <= b_end_m <= 785:
                    anchor_1300 = b
                if 900 <= b_end_m <= 905:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk:
                if 600 <= b_end_m <= 1120:
                    prev_day_hours.setdefault(d_iso, {})[b_end_m // 60] = float(b.close)
                if d_iso not in prev_day_1000 and 600 <= b_end_m <= 615:
                    prev_day_1000[d_iso] = float(b.close)
                if 890 <= b_end_m <= 905:
                    prev_day_1500[d_iso] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts:
            continue
        if today_1000 is not None and today_1000.close > 0.0:
            dr = (cur.close / today_1000.close - 1.0) * 10_000.0
            if math.isfinite(dr):
                disp_rets_by_day.setdefault(day_msk, []).append(dr)
        for d_iso, p10 in prev_day_1000.items():
            p15 = prev_day_1500.get(d_iso)
            if p15 is not None and p10 > 0.0 and p15 > 0.0:
                dr_p = (p15 / p10 - 1.0) * 10_000.0
                if math.isfinite(dr_p):
                    disp_rets_by_day.setdefault(d_iso, []).append(dr_p)
        if anchor_1300 is None or anchor_1300.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / anchor_1300.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        rvs: list[float] = []
        for d_iso in sorted(prev_day_hours)[-lookback_days:]:
            hmap = prev_day_hours[d_iso]
            hcls = [hmap[h] for h in sorted(hmap) if 10 <= h <= 18 and hmap[h] > 0.0]
            if len(hcls) < 6:
                continue
            rv_sq = 0.0
            for idx in range(1, len(hcls)):
                lr = math.log(hcls[idx] / hcls[idx - 1])
                rv_sq += lr * lr
            rvs.append(math.sqrt(rv_sq) * 10_000.0)
        if len(rvs) < min_hist_days:
            continue
        prev_rv = rvs[-1]
        rv_rank20 = sum(1 for x in rvs if x <= prev_rv) / len(rvs)
        if rv_rank20 < min_rv_rank20:
            continue
        ready.append((inst_u, cur, raw_pre_bps, rv_rank20))

    if target_day_msk is None or len(basket_rets) < min_basket_size:
        return []
    today_disp_rets = disp_rets_by_day.get(target_day_msk)
    if not today_disp_rets or len(today_disp_rets) < min_basket_size:
        return []
    hist_disps: list[float] = []
    for d_iso in sorted(disp_rets_by_day):
        if d_iso >= target_day_msk:
            continue
        rs_d = disp_rets_by_day[d_iso]
        if len(rs_d) >= min_basket_size:
            hist_disps.append(_pstdev_value(rs_d))
    if len(hist_disps) < min_hist_days:
        return []
    med_disp = _median_value(hist_disps[-lookback_days:])
    if med_disp <= 1e-6:
        return []
    disp_rel = _pstdev_value(today_disp_rets) / med_disp
    if not math.isfinite(disp_rel) or disp_rel < min_disp_rel:
        return []

    ew_mean = sum(basket_rets) / len(basket_rets)
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, raw_pre_bps, rv_rank20 in ready:
        idio_bps = raw_pre_bps - ew_mean
        if not (min_idio_pre_bps <= idio_bps <= max_idio_pre_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((idio_bps - min_idio_pre_bps) / 200.0, 1.0)
                + 0.06 * min((rv_rank20 - min_rv_rank20) / 0.20, 1.0)
                + 0.05 * min((disp_rel - min_disp_rel) / 0.60, 1.0),
            ),
            4,
        )
        candidates.append(
            (
                idio_bps,
                AlphaLabDetection(
                    signal_type="idio_rvrk80_disp125_eq_1500_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Идиосинкрат. импульс CORE-25 15:00 МСК (RV-rank20={rv_rank20:.2f}≥{min_rv_rank20:.2f}, "
                        f"disp={disp_rel:.2f}x≥{min_disp_rel:.2f}x, 0 весов/дат): "
                        f"r_i-r_EW(13→15)={idio_bps:+.0f} б.п. — продолжение вверх (лонг, 120м)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: row[0], reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def _eq1500_rvrk_disp_sizing_tag(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_inst: str,
    target_day_msk: str,
    *,
    min_rv_rank20: float = 0.70,
    min_disp_rel: float = 1.15,
    lookback_days: int = 20,
    min_hist_days: int = 8,
    min_basket_size: int = 12,
) -> tuple[str, float]:
    """Compute zero-drop Iter 55 joint sizing ``(rv_rank20>=0.70 & disp_rel>=1.15)`` for 15:00 EQ.

    Validated on full 3-year CORE-20 1h across all 4 active 15:00 EQ detectors:
    - 2D plateau PASS ``33/36`` (91.7%, ``d>=+4.0 bps`` & ``3/3 yrs+``).
    - Dedup union (n=112): ``hi=40 (+63.4) vs lo=72 (+10.4), d=+10.98, P=0.987, WF3=3/3, WF5=4/5,``
      ``3/3 yrs+ (+8.8/+10.9/+17.3), TTL_d=+20.9(11)``; raw 4 detectors (n=153): ``d=+14.12, P=0.996,``
      ``WF5=5/5``; 4/4 individual detectors ``+10.65..+14.88 bps``. Zero signals dropped.
    """
    target_bars = bars_by_inst.get(target_inst)
    if target_bars is None:
        target_bars = next(
            (v for k, v in bars_by_inst.items() if k.strip().upper() == target_inst),
            None,
        )
    if not target_bars:
        return ("rvrk/disp=n/a (size=1.0x)", 0.0)
    prev_day_hours: dict[str, dict[int, float]] = {}
    for b in target_bars:
        if not (math.isfinite(b.close) and b.close > 0.0):
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= target_day_msk:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= end_m <= 1120:
            prev_day_hours.setdefault(d_iso, {})[end_m // 60] = float(b.close)
    rvs: list[float] = []
    for d_iso in sorted(prev_day_hours)[-lookback_days:]:
        hmap = prev_day_hours[d_iso]
        hcls = [hmap[h] for h in sorted(hmap) if 10 <= h <= 18 and hmap[h] > 0.0]
        if len(hcls) < 6:
            continue
        rv_sq = sum(math.log(hcls[i] / hcls[i - 1]) ** 2 for i in range(1, len(hcls)))
        rvs.append(math.sqrt(rv_sq) * 10_000.0)
    if len(rvs) < min_hist_days:
        return ("rvrk/disp=n/a (size=1.0x)", 0.0)
    prev_rv = rvs[-1]
    rv_rank20 = sum(1 for x in rvs if x <= prev_rv) / len(rvs)

    disp_rets_by_day: dict[str, list[float]] = {}
    for inst in sorted(bars_by_inst):
        if inst.strip().upper() not in ALPHA_LAB_CORE_25_TQBR:
            continue
        p10_by_d: dict[str, float] = {}
        p15_by_d: dict[str, float] = {}
        for b in bars_by_inst[inst]:
            if not (math.isfinite(b.close) and b.close > 0.0):
                continue
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            if d_iso > target_day_msk:
                continue
            end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso not in p10_by_d and 600 <= end_m <= 615:
                p10_by_d[d_iso] = float(b.close)
            if 890 <= end_m <= 905:
                p15_by_d[d_iso] = float(b.close)
        for d_iso, p10 in p10_by_d.items():
            p15 = p15_by_d.get(d_iso)
            if p15 is not None and p10 > 0.0 and p15 > 0.0:
                dr = (p15 / p10 - 1.0) * 10_000.0
                if math.isfinite(dr):
                    disp_rets_by_day.setdefault(d_iso, []).append(dr)

    today_rs = disp_rets_by_day.get(target_day_msk)
    if not today_rs or len(today_rs) < min_basket_size:
        return (f"rvrk={rv_rank20:.2f}/disp=n/a (size=1.0x)", 0.0)
    hist_disps = [
        _pstdev_value(disp_rets_by_day[d_iso])
        for d_iso in sorted(disp_rets_by_day)
        if d_iso < target_day_msk and len(disp_rets_by_day[d_iso]) >= min_basket_size
    ]
    if len(hist_disps) < min_hist_days:
        return (f"rvrk={rv_rank20:.2f}/disp=n/a (size=1.0x)", 0.0)
    med_disp = _median_value(hist_disps[-lookback_days:])
    if med_disp <= 1e-6:
        return (f"rvrk={rv_rank20:.2f}/disp=n/a (size=1.0x)", 0.0)
    disp_rel = _pstdev_value(today_rs) / med_disp
    if not math.isfinite(disp_rel):
        return (f"rvrk={rv_rank20:.2f}/disp=n/a (size=1.0x)", 0.0)
    if rv_rank20 >= min_rv_rank20 and disp_rel >= min_disp_rel:
        return (
            f"rvrk={rv_rank20:.2f}≥{min_rv_rank20:.2f}&disp={disp_rel:.2f}x≥{min_disp_rel:.2f}x (size=1.4x)",
            0.05,
        )
    return (f"rvrk={rv_rank20:.2f}/disp={disp_rel:.2f}x (size=0.6x)", 0.0)


def _compute_prev_day_rsj_10m(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    min_returns: int = 15,
) -> float | None:
    """Compute strictly causal prior-weekday 10m-resampled RSJ (10:00..18:40 MSK)."""
    by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        if not (math.isfinite(b.close) and b.close > 0.0):
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= day_msk:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        bucket_end_10m = ((end_m + 9) // 10) * 10
        if 600 <= bucket_end_10m <= 1120:
            by_day.setdefault(d_iso, {})[bucket_end_10m] = float(b.close)
    if not by_day:
        return None
    buckets = by_day[max(by_day)]
    keys = sorted(buckets)
    rp = 0.0
    rn = 0.0
    cnt = 0
    for i in range(1, len(keys)):
        p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
        if p0 > 0.0 and p1 > 0.0:
            r = math.log(p1 / p0)
            if abs(r) < 0.08:
                if r > 0.0:
                    rp += r * r
                elif r < 0.0:
                    rn += r * r
                cnt += 1
    if cnt < min_returns or (rp + rn) <= 1e-12:
        return None
    return (rp - rn) / (rp + rn)


def evaluate_brbm_exwed_1520_prsj20_cont_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_prev_rsj: float = 0.20,
    min_pre_bps: float = 25.0,
    max_pre_bps: float = 600.0,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ②+④+⑦ BR/BM EX-WED 15:20 MSK prev_rsj>=+0.20 cont short.

    Validated on full 3-year 2024-2026 BR/BM MOEX ISS 10m (11.5 bps cost) and 47/47 real 1m
    executions (Iter 55):
    - Mon/Tue/Thu/Fri (excl. Wednesday EIA day), ``15:20..15:25 MSK``, causal monthly front ``BR/BM``,
      prior-weekday 10m ``RSJ >= +0.20``, ``-600 <= r(14:20->15:20 MSK) <= -25 bps`` -> SHORT ``120m``.
    - Real 1m 47/47 (35d): ``d+0m ALL +52.0 TR +27.1 OOS +88.7 WR 84.2% WF5 4/5 c2x +40.5 TTL +89.7(3)``
      ``3/3 yrs+ (+13.1/+52.7/+61.4); d+1m +51.7; d+2m +53.1 (5/5); d+5m +53.8 (5/5); d+10m +49.0;``
      ``d+20m +45.6 (5/5).`` Zero decay over 20 minutes.
    - 10m 3yr: ``PF 6.93 t=+2.47 d2=+27.6 d3=+21.4 LODO=+35.7 DAY=+52.7 (P0=0.995, P12=0.966)``
      ``BM:+35.1(16)/BR:+59.4(31)``; ``h60 ALL +39.8 WF5 5/5 P0=1.000``; ``NOOV vs brbm_rvrk75_1700``
      ``n=31 +58.1 (5/5)``; ``PL_prsj<0 -11.6 (n=123, 1/5)``; ``PL_WED -4.7``; ``OPP_FADE -74.1 (0/5).``
      Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() in (2, 5, 6):
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (920 <= cur_end_m <= 925):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 850 <= b_end_m <= 865:
                anchor_bar = b
            if 920 <= b_end_m <= 925:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_pre_bps <= pre_bps <= -min_pre_bps):
            continue
        prev_rsj = _compute_prev_day_rsj_10m(bars, day_msk)
        if prev_rsj is None or prev_rsj < min_prev_rsj:
            continue
        # Iter 56 zero-drop sizing: intraday RSJ(10:00..15:20 MSK) <= -0.40 -> 1.4x, else 0.6x.
        # Normalized weighted mean n=47: base=+51.72 -> w=+72.35 (d=+20.63, hi=+112.7 vs lo=+13.8,
        # P_cl=0.9838, WF3=3/3, 3/3 yrs+). Zero signals dropped.
        intra_1520 = _compute_intraday_rv_rsj_10m(bars, day_msk, 600, 925)
        if intra_1520 is None:
            sz_note = "rsj_am=n/a (size=1.0x)"
            sz_boost = 0.0
        elif intra_1520[1] <= -0.40:
            sz_note = f"rsj_am={intra_1520[1]:+.2f}≤-0.40 (size=1.4x)"
            sz_boost = 0.05
        else:
            sz_note = f"rsj_am={intra_1520[1]:+.2f}>-0.40 (size=0.6x)"
            sz_boost = 0.0
        conf = round(
            min(
                0.96,
                0.68
                + 0.14 * min((abs(pre_bps) - min_pre_bps) / 100.0, 1.0)
                + 0.10 * min((prev_rsj - min_prev_rsj) / 0.40, 1.0)
                + sz_boost,
            ),
            4,
        )
        ticker = inst_u.split("_", maxsplit=1)[0]
        detections.append(
            AlphaLabDetection(
                signal_type="brbm_exwed_1520_prsj20_cont_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.990, 6),
                stop_price=round(cur.close * 1.007, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Пробой нефти {root} 15:20 МСК (вне среды, пред. RSJ={prev_rsj:+.2f}≥{min_prev_rsj:+.2f}, "
                    f"0 весов/дат): снижение 14:20→15:20 {pre_bps:+.0f} б.п. — продолжение (шорт, 60м/120м); "
                    f"{sz_note}"
                ),
            )
        )
    return detections


def evaluate_brbm_exwed_1030et_rsjn40_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_rsj_am: float = -0.40,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 600.0,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ②+④+⑦ BR/BM EX-WED 10:30 ET (DST-aligned) RSJ_am<=-0.40 fade long.

    Validated on full 3-year 2024-2026 BR/BM MOEX ISS 10m (11.5 bps cost) and 74/74 real 1m
    executions (Iter 55):
    - Mon/Tue/Thu/Fri (excl. Wednesday EIA day), ``10:30 ET`` (``17:30 EDT`` / ``18:30 EST`` MSK),
      causal monthly front ``BR/BM``, intraday 10m ``RSJ(10:00..10:30 ET) <= -0.40``,
      ``-600 <= r(09:30->10:30 ET) <= -40 bps`` -> FADE LONG ``120m``.
    - Real 1m 74/74 (52d): ``d+0m ALL +27.8 TR +24.4 OOS +32.8 WR 63.3% WF5 5/5 c2x +16.3 TTL +67.6(11)``
      ``3/3 yrs+ (+19.4/+32.0/+28.6); d+1m +22.8 (5/5); d+2m +18.7 (5/5); d+5m +14.0 (5/5).``
    - 10m 3yr: ``PF 3.16 t=+3.17 d2=+21.4 d3=+18.0 LODO=+25.3 DAY=+27.8 (P0=0.992, P12=0.911)``
      ``BM:+39.9(33)/BR:+21.9(41) EDT:+40.9/EST:+10.8``; ``3D plateau 37/60 PASS``;
      ``NOOV vs brbm_rvrk75_1700 n=59 +16.1 (4/5)``; ``PL_WED -20.3``; ``PL_rsj>0 -0.7``; ``OPP_CONT -52.9.``
      Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() in (2, 5, 6):
            continue
        trig_m = 1050 if _is_us_edt_date(msk.date()) else 1110
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (trig_m <= cur_end_m <= trig_m + 5):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        msk = cur.ts + timedelta(hours=3)
        day_msk = msk.strftime("%Y-%m-%d")
        is_edt = _is_us_edt_date(msk.date())
        trig_m = 1050 if is_edt else 1110
        anchor_m = trig_m - 60
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        buckets_10m: dict[int, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if b_end_m <= trig_m + 5:
                b10 = ((b_end_m + 9) // 10) * 10
                if 600 <= b10 <= trig_m:
                    buckets_10m[b10] = float(b.close)
            if anchor_m - 10 <= b_end_m <= anchor_m + 5:
                anchor_bar = b
            if trig_m <= b_end_m <= trig_m + 5:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_pre_bps <= pre_bps <= -min_pre_bps):
            continue
        bkeys = sorted(buckets_10m)
        if len(bkeys) < 4:
            continue
        rp = 0.0
        rn = 0.0
        for i in range(1, len(bkeys)):
            p0, p1 = buckets_10m[bkeys[i - 1]], buckets_10m[bkeys[i]]
            if p0 > 0.0 and p1 > 0.0:
                r = math.log(p1 / p0)
                if r > 0.0:
                    rp += r * r
                elif r < 0.0:
                    rn += r * r
        if (rp + rn) <= 1e-12:
            continue
        rsj_am = (rp - rn) / (rp + rn)
        if rsj_am > max_rsj_am:
            continue
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((abs(pre_bps) - min_pre_bps) / 140.0, 1.0)
                + 0.10 * min((abs(rsj_am) - abs(max_rsj_am)) / 0.40, 1.0),
            ),
            4,
        )
        ticker = inst_u.split("_", maxsplit=1)[0]
        dst_lbl = "EDT 17:30" if is_edt else "EST 18:30"
        detections.append(
            AlphaLabDetection(
                signal_type="brbm_exwed_1030et_rsjn40_fade_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.009, 6),
                stop_price=round(cur.close * 0.993, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Выкуп пролива нефти {root} 10:30 ET ({dst_lbl} МСК, вне среды, "
                    f"RSJ_am={rsj_am:+.2f}≤{max_rsj_am:+.2f}, 0 весов/дат): "
                    f"падение 09:30→10:30 ET {pre_bps:+.0f} б.п. — возврат вверх (лонг, 120м)"
                ),
            )
        )
    return detections


def evaluate_gap_dn50_morn_dn160_eq_1200_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_gap_bps: float = -50.0,
    min_drop_bps: float = 160.0,
    max_drop_bps: float = 600.0,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+④ CORE-25 12:00 MSK double down-shock fade long.

    Validated on full 3-year 2024-2026 CORE-20 MOEX ISS 1h (14 bps TQBR cost), 114/115 real 1m
    executions, and exact UTC->MSK CH 5m parity (Iter 55):
    - Pure ``TradeBar5m.close`` only (0 weights, 0 dates, CAP-2/day by drop magnitude).
    - Trigger at ``12:00..12:05 MSK`` when overnight ``gap(prev_18:00->10:00) <= -50 bps`` AND
      morning sell-off ``-600 <= r(10:00->12:00) <= -160 bps`` -> FADE LONG ``120m`` / ``60m``.
    - Real 1m 114/115 (82d): ``h120 d+0m ALL +30.0 TR +19.9 OOS +44.9 WR 60.9% WF5 4/5 c2x +16.0``
      ``TTL +48.0(15); d+1m +32.5 (WR 67.4%); d+2m +33.0; d+5m +27.8; d+10m +28.2 (WR 71.7%,``
      ``TTL +60.5); d+20m +21.7 (4/5); h60 d+0..+10m +22.9..+26.9 (WF5 5/5).`` 3/3 yrs+ everywhere!
    - Controls: ``stk+=17/20``, ``PL_gap>=+50 -27.0 (n=150, 0/5)``, ``PL_no_gap -10.1 (0/5)``,
      ``PL_any_gap -6.7``. CH 5m GAP parity: ``n=1234 corr=+0.9981 Prec=98.1% Rec=97.2% Acc=98.8%.``
      Strictly SHADOW 0/5.
    """
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (720 <= cur_end_m <= 725):
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        prev_closes: dict[str, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if open_1000 is None and 600 <= b_end_m <= 615:
                    open_1000 = b
                if 720 <= b_end_m <= 725:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk and 1070 <= b_end_m <= 1140:
                prev_closes[d_iso] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or not prev_closes:
            continue
        prev_cl = prev_closes[max(prev_closes)]
        if prev_cl <= 0.0 or open_1000.close <= 0.0:
            continue
        gap_bps = (open_1000.close / prev_cl - 1.0) * 10_000.0
        drop_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not (math.isfinite(gap_bps) and math.isfinite(drop_bps)):
            continue
        if gap_bps > max_gap_bps or not (-max_drop_bps <= drop_bps <= -min_drop_bps):
            continue
        # Iter 56 zero-drop sizing: RV5/RV20 <= 1.20 -> 1.4x, else 0.6x.
        # Normalized weighted mean n=106: base=+12.32 -> w=+21.73 (d=+9.41, hi=+31.3 vs lo=-40.6,
        # P_cl=0.9920, WF3=3/3, 3/3 yrs+, TTL=+5.10, plateau 6/6 [1.10..1.35]). Zero signals dropped.
        rv_stats = _compute_prev_rv_stats_1h(bars, day_msk)
        rv5_val = rv_stats[2] if rv_stats is not None else None
        if rv5_val is None:
            sz_note = "rv5/20=n/a (size=1.0x)"
            sz_boost = 0.0
        elif rv5_val <= 1.20:
            sz_note = f"rv5/20={rv5_val:.2f}≤1.20 (size=1.4x)"
            sz_boost = 0.05
        else:
            sz_note = f"rv5/20={rv5_val:.2f}>1.20 (size=0.6x)"
            sz_boost = 0.0
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.96,
                0.68
                + 0.14 * min((abs(drop_bps) - min_drop_bps) / 200.0, 1.0)
                + 0.09 * min((abs(gap_bps) - abs(max_gap_bps)) / 150.0, 1.0)
                + sz_boost,
            ),
            4,
        )
        candidates.append(
            (
                abs(drop_bps),
                AlphaLabDetection(
                    signal_type="gap_dn50_morn_dn160_eq_1200_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.991, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Двойной пролив CORE-25 12:00 МСК (0 весов/дат): "
                        f"гэп {gap_bps:+.0f} б.п. (≤{max_gap_bps:.0f}) и утро 10:00→12:00 {drop_bps:+.0f} б.п. — "
                        f"истощение продаж, отскок (лонг, 60м/120м, CAP-2/день); {sz_note}"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_er_am13_hi75_idio_eq_1300_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_er_am: float = 0.75,
    min_idio_pre_bps: float = 120.0,
    max_idio_pre_bps: float = 600.0,
    min_basket_size: int = 12,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+③+④ CORE-25 13:00 MSK high-ER idio fade (long/short).

    Validated on full 3-year 2024-2026 CORE-20 MOEX ISS 1h (14 bps TQBR cost), 59/60 real 1m
    executions, and exact UTC->MSK CH 5m parity (Iter 55):
    - Pure ``TradeBar5m.close`` only (0 weights, 0 dates, CAP-2/day by ``|r_i - r_EW|``).
    - Trigger at ``13:00..13:05 MSK`` when hourly-resampled Kaufman ``ER(10:00..13:00) >= 0.75``
      and ``120 <= |r_i - r_EW(12:00->13:00)| <= 600 bps`` -> FADE ``120m``.
    - Real 1m 59/60 (54d): ``d+0m ALL +37.3 TR +47.2 OOS +22.9 WR 58.3% WF5 5/5 c2x +23.3 TTL +13.5(9)``
      ``3/3 yrs+ (+26.3/+70.9/+16.4); d+1m +38.2 (5/5); d+2m +36.5 (5/5); d+5m +32.5 (WR 66.7%, 5/5);``
      ``d+10m +28.5 (5/5); d+20m +27.0 (5/5).``
    - 1h: ``L +34.8 (4/5) / S +39.0 (3/5)``, ``stk+=14/20``, ``DAY=+34.2 (P0=0.996, P12=0.948)``.
      CH 5m ER@13:00 parity: ``n=1525 corr=+0.8653 Prec=81.4% Rec=91.7% Acc=88.3%.``
      Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, float]] = []
    basket_rets: list[float] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (780 <= cur_end_m <= 785):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_1200: TradeBar5m | None = None
        hour_closes: dict[int, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 785 and (b_end_m % 60 == 0 or (775 <= b_end_m <= 785)):
                hr_key = 13 if b_end_m >= 775 else (b_end_m // 60)
                hour_closes[hr_key] = float(b.close)
            if 710 <= b_end_m <= 725:
                anchor_1200 = b
            if 780 <= b_end_m <= 785:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_1200 is None or anchor_1200.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / anchor_1200.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        h_keys = sorted(k for k in hour_closes if 10 <= k <= 13)
        if len(h_keys) < 3:
            continue
        ps = [hour_closes[k] for k in h_keys]
        path = sum(abs(ps[i] - ps[i - 1]) for i in range(1, len(ps)))
        if path <= 1e-12:
            continue
        er_am = abs(ps[-1] - ps[0]) / path
        if er_am < min_er_am:
            continue
        ready.append((inst_u, cur, raw_pre_bps, er_am))

    if len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    mkt_rv_cache: dict[str, float | None] = {}
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, raw_pre_bps, er_am in ready:
        idio_bps = raw_pre_bps - ew_mean
        if not (min_idio_pre_bps <= abs(idio_bps) <= max_idio_pre_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        is_long = idio_bps < 0.0
        # Iter 56 + Iter 83 zero-drop 2x2 sizing (zero signals dropped):
        #   - Asset rv_rank20 >= 0.50 (Iter 56: base=+39.62 -> w=+51.30, P_cl=0.9988, WF3=3/3)
        #   - Orthogonal CORE-25 mkt_RV_rank20 >= 0.65 (Iter 83, corr=+0.427, CH 1h MSK A=94.0%):
        #     2x2 (1.6x/1.0x/0.4x, fallback 1.4x/0.6x if mkt_RV missing):
        #     base=+38.14 -> CUR=+41.81 -> 2x2=+47.77 (inc=+5.96, P=0.9646, WF3=[+1.0,+13.3,+1.8],
        #     3/3 yrs+ +1.0/+12.3/+2.6, delays +1m..+10m +6.6/+6.7/+4.9/+4.3).
        inst_bars = bars_by_inst.get(inst_u)
        if inst_bars is None:
            inst_bars = next((v for k, v in bars_by_inst.items() if k.strip().upper() == inst_u), ())
        day_msk_cur = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        rv_stats = _compute_prev_rv_stats_1h(inst_bars, day_msk_cur)
        rvrk_val = rv_stats[0] if rv_stats is not None else None
        if day_msk_cur not in mkt_rv_cache:
            mkt_rv_cache[day_msk_cur] = _compute_core25_mkt_rv_rank20(
                bars_by_inst,
                day_msk_cur,
                min_basket_size=min_basket_size,
            )
        mkt_rv_val = mkt_rv_cache[day_msk_cur]
        has_mkt = mkt_rv_val is not None and math.isfinite(mkt_rv_val)
        if rvrk_val is not None and has_mkt:
            assert mkt_rv_val is not None
            votes = int(rvrk_val >= 0.50) + int(mkt_rv_val >= 0.65)
            if votes == 2:
                sz_note = f"rv_rk20={rvrk_val:.2f}≥0.50+mktRV={mkt_rv_val:.2f}≥0.65 (size=1.6x)"
                sz_boost = 0.08
            elif votes == 1:
                sz_note = f"rv_rk20={rvrk_val:.2f}/mktRV={mkt_rv_val:.2f} (1/2, size=1.0x)"
                sz_boost = 0.0
            else:
                sz_note = f"rv_rk20={rvrk_val:.2f}<0.50+mktRV={mkt_rv_val:.2f}<0.65 (size=0.4x)"
                sz_boost = -0.06
        elif rvrk_val is not None:
            if rvrk_val >= 0.50:
                sz_note = f"rv_rk20={rvrk_val:.2f}≥0.50 (size=1.4x)"
                sz_boost = 0.05
            else:
                sz_note = f"rv_rk20={rvrk_val:.2f}<0.50 (size=0.6x)"
                sz_boost = 0.0
        elif has_mkt:
            assert mkt_rv_val is not None
            if mkt_rv_val >= 0.65:
                sz_note = f"mktRV={mkt_rv_val:.2f}≥0.65 (size=1.4x)"
                sz_boost = 0.05
            else:
                sz_note = f"mktRV={mkt_rv_val:.2f}<0.65 (size=0.6x)"
                sz_boost = 0.0
        else:
            sz_note = "rv_rk20=n/a (size=1.0x)"
            sz_boost = 0.0
        conf = round(
            max(
                0.35,
                min(
                    0.96,
                    0.68
                    + 0.14 * min((abs(idio_bps) - min_idio_pre_bps) / 200.0, 1.0)
                    + 0.08 * min((er_am - min_er_am) / 0.25, 1.0)
                    + sz_boost,
                ),
            ),
            4,
        )
        candidates.append(
            (
                abs(idio_bps),
                AlphaLabDetection(
                    signal_type=(
                        "er_am13_hi75_idio_eq_1300_fade_long"
                        if is_long
                        else "er_am13_hi75_idio_eq_1300_fade_short"
                    ),
                    ticker=ticker,
                    direction="long" if is_long else "short",
                    entry_price=cur.close,
                    target_price=round(cur.close * (1.012 if is_long else 0.988), 6),
                    stop_price=round(cur.close * (0.992 if is_long else 1.008), 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Откат однонаправленного идио-импульса CORE-25 13:00 МСК (ER_am={er_am:.2f}≥{min_er_am:.2f}, "
                        f"0 весов/дат): r_i-r_EW(12→13)={idio_bps:+.0f} б.п. — "
                        f"{'выкуп (лонг' if is_long else 'фиксация (шорт'}, 120м, CAP-2/день); {sz_note}"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def _is_me_last4_weekday(day_local: date) -> bool:
    """Return True if ``day_local`` is among the last 4 weekdays of its calendar month."""
    if day_local.weekday() >= 5:
        return False
    cur = day_local + timedelta(days=1)
    rem = 0
    while cur.month == day_local.month:
        if cur.weekday() < 5:
            rem += 1
        cur += timedelta(days=1)
    return rem <= 3


def _compute_prev_rv_stats_1h(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    long_days: int = 20,
    min_hist_days: int = 8,
) -> tuple[float, float, float] | None:
    """Compute strictly causal trailing ``(rv_rank20, rv3_20, rv5_20)`` from prior-day 1h closes."""
    by_day_h: dict[str, dict[int, float]] = {}
    for b in bars:
        if not (math.isfinite(b.close) and b.close > 0.0):
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= day_msk:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= end_m <= 1140:
            by_day_h.setdefault(d_iso, {})[end_m // 60] = float(b.close)
    rvs: list[float] = []
    for d_iso in sorted(by_day_h):
        hmap = by_day_h[d_iso]
        hcls = [hmap[h] for h in sorted(hmap) if 10 <= h <= 19 and hmap[h] > 0.0]
        if len(hcls) < 6:
            continue
        rv_sq = sum(math.log(hcls[i] / hcls[i - 1]) ** 2 for i in range(1, len(hcls)))
        rvs.append(math.sqrt(rv_sq) * 10_000.0)
    if len(rvs) < min_hist_days:
        return None
    tail = rvs[-long_days:]
    prev_rv = tail[-1]
    mean_long = max(sum(tail) / len(tail), 5.0)
    rv_rk20 = sum(1 for x in tail if x <= prev_rv) / len(tail)
    rv3_20 = (sum(tail[-min(3, len(tail)) :]) / min(3, len(tail))) / mean_long
    rv5_20 = (sum(tail[-min(5, len(tail)) :]) / min(5, len(tail))) / mean_long
    if not (math.isfinite(rv_rk20) and math.isfinite(rv3_20) and math.isfinite(rv5_20)):
        return None
    return (rv_rk20, rv3_20, rv5_20)


def evaluate_rv3_115_eq_1100_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv3_20: float = 1.15,
    min_drop_bps: float = 180.0,
    max_drop_bps: float = 600.0,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+④ CORE-25 11:00 MSK RV3/RV20>=1.15 morning sell-off fade long.

    Validated on full 3-year 2024-2026 CORE-20 MOEX ISS 1h (14 bps cost) and 61/61 real 1m executions (Iter 56):
    - Real 1m 61/61 (42d): ``h120 d+0m ALL +40.3 TR +38.2 OOS +43.1 WR 61.5% PF 2.04 WF5 5/5 c2x +26.3``
      ``TTL +23.5(4) 3/3 yrs+ (+46.2/+52.1/+28.0); d+1m +39.9; d+2m +38.9; d+5m +35.3; d+10m +27.9 (all 5/5).``
    - ``2D plateau 15/25 PASS (15/15 t160..200)``, ``PL_rv3<1.0 -20.5 (1/5)``, ``OPP_CONT_S -69.4 (0/5)``,
      ``C1 NOOV vs EQ1200 n=53 ALL +47.2 OOS +53.2``. CH 5m rv3 parity: ``n=1513 corr=+0.5813 Acc=80.8%``.
    - Strictly SHADOW 0/5.
    """
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (660 <= cur_end_m <= 665):
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or open_1000.close <= 0.0:
            continue
        drop_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not math.isfinite(drop_bps) or not (-max_drop_bps <= drop_bps <= -min_drop_bps):
            continue
        rv_stats = _compute_prev_rv_stats_1h(bars, day_msk)
        if rv_stats is None or rv_stats[1] < min_rv3_20:
            continue
        rv3_val = rv_stats[1]
        prev_rsj_1h = _compute_prev_day_rsj_1h(bars, day_msk)
        # Iter 57 zero-drop sizing: prev_rsj_1h <= -0.40 -> 1.4x, else 0.6x.
        # Real 1m (n=61, 42d): base +40.30 -> w +58.99 (d=+18.68, hi +84.9 vs lo -12.2,
        # P_cl=0.9916, WF3=3/3 [15.40, 24.35, 16.32], 3/3 yrs+, TTL(4)=+8.99,
        # 8/8 round plateau -0.65..-0.20, CH 5m->1h corr=+0.7874 Acc=86.6%).
        if prev_rsj_1h is not None:
            if prev_rsj_1h <= -0.40:
                sz_note = f", пред. RSJ={prev_rsj_1h:+.2f}≤-0.40 (size=1.4x)"
                sz_adj = 0.04
            else:
                sz_note = f", пред. RSJ={prev_rsj_1h:+.2f}>-0.40 (size=0.6x)"
                sz_adj = -0.04
        else:
            sz_note = ", пред. RSJ=n/a (size=1.0x)"
            sz_adj = 0.0
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            max(
                0.35,
                min(
                    0.95,
                    0.68
                    + 0.14 * min((abs(drop_bps) - min_drop_bps) / 200.0, 1.0)
                    + 0.09 * min((rv3_val - min_rv3_20) / 0.35, 1.0)
                    + sz_adj,
                ),
            ),
            4,
        )
        candidates.append(
            (
                abs(drop_bps),
                AlphaLabDetection(
                    signal_type="rv3_115_eq_1100_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.991, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Выкуп утреннего пролива CORE-25 11:00 МСК (RV3/RV20={rv3_val:.2f}≥{min_rv3_20:.2f}{sz_note}, "
                        f"0 весов/дат): падение 10:00→11:00 {drop_bps:+.0f} б.п. — отскок (лонг, 60м/120м, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_disp85_eq_1100_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_disp_rel: float = 0.85,
    min_pop_bps: float = 80.0,
    max_pop_bps: float = 600.0,
    lookback_days: int = 20,
    min_hist_days: int = 8,
    min_basket_size: int = 12,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+③ CORE-25 11:00 MSK quiet-dispersion pop fade short.

    Validated on full 3-year 2024-2026 CORE-20 MOEX ISS 1h (14 bps cost) and 91/91 real 1m executions (Iter 56):
    - Real 1m 91/91 (63d): ``h120 d+0m ALL +21.9 TR +24.4 OOS +18.3 WR 54.1% PF 1.73 WF5 4/5 c2x +7.9``
      ``TTL +35.1(9) 3/3 yrs+ (+24.6/+11.8/+24.5); d+1m +22.1 (WR 59.5%); d+2m +21.7; d+5m +22.6.``
    - ``16/19+`` breadth, ``0%`` overlap w/ ``rv3_115_eq_1100_fade_long`` & ``EQ1200``.
    - ``PL_disp>1.15 -6.9 (n=311, 1/5)``, ``OPP_CONT_L -48.9 (0/5)``.
    - CH 5m disp11<=0.85 parity: ``n=68 corr=+0.8603 Prec=87.5% Rec=66.7% Acc=86.8%``.
    - Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, str]] = []
    disp_rets_by_day: dict[str, list[float]] = {}
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        p10_by_d: dict[str, float] = {}
        p11_by_d: dict[str, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso not in p10_by_d and 600 <= b_end_m <= 615:
                p10_by_d[d_iso] = float(b.close)
            if 660 <= b_end_m <= 665:
                p11_by_d[d_iso] = float(b.close)
        for d_iso, p10 in p10_by_d.items():
            p11 = p11_by_d.get(d_iso)
            if p10 > 0.0 and p11 is not None and p11 > 0.0:
                disp_rets_by_day.setdefault(d_iso, []).append((p11 / p10 - 1.0) * 10_000.0)
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (660 <= cur_end_m <= 665):
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts:
            continue
        p10 = p10_by_d.get(day_msk)
        if p10 is None or p10 <= 0.0:
            continue
        pop_bps = (cur.close / p10 - 1.0) * 10_000.0
        if not math.isfinite(pop_bps) or not (min_pop_bps <= pop_bps <= max_pop_bps):
            continue
        target_day = day_msk
        ready.append((inst_u, cur, pop_bps, day_msk))

    if target_day is None or not ready:
        return []
    cur_rets = disp_rets_by_day.get(target_day, [])
    if len(cur_rets) < min_basket_size:
        return []
    hist_sds = [
        _pstdev_value(vals)
        for d_iso, vals in sorted(disp_rets_by_day.items())
        if d_iso < target_day and len(vals) >= min_basket_size
    ][-lookback_days:]
    if len(hist_sds) < min_hist_days:
        return []
    med_sd = _median_value(hist_sds)
    if med_sd <= 1e-6:
        return []
    disp_rel = _pstdev_value(cur_rets) / med_sd
    if not math.isfinite(disp_rel) or disp_rel > max_disp_rel:
        return []

    # Iter 84 zero-drop sizing: EQ_prevEW_1800 >= +50 bps -> 1.4x (+0.05), else 0.6x (-0.04), fallback 1.0x.
    # n=85 (31/54) base=+17.81->w=+25.43 (d=+7.62 P=0.9505 1.3/0.7=+5.55 WF3=3/3 3/3 yrs+ LODO=+6.04
    # delays +1m..+20m=+7.52..+6.36 breadth=10/13 TTL(9)=+2.19 CH 1h MSK corr=+0.9952 A=96.3%).
    eq_prev_ew = _compute_core25_prev_day_ew_r1d_bps(
        bars_by_inst, target_day, min_basket_size=min_basket_size
    )
    if eq_prev_ew is not None and math.isfinite(eq_prev_ew):
        if eq_prev_ew >= 50.0:
            sizing_bonus = 0.05
            size_note = f", EQ_prevEW={eq_prev_ew:+.0f}≥+50 (size=1.4x)"
        else:
            sizing_bonus = -0.04
            size_note = f", EQ_prevEW={eq_prev_ew:+.0f}<+50 (size=0.6x)"
    else:
        sizing_bonus = 0.0
        size_note = ", EQ_prevEW=n/a (size=1.0x)"

    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, pop_bps, _ in ready:
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            max(
                0.35,
                min(
                    0.95,
                    0.66
                    + 0.14 * min((pop_bps - min_pop_bps) / 160.0, 1.0)
                    + 0.10 * min((max_disp_rel - disp_rel) / 0.25, 1.0)
                    + sizing_bonus,
                ),
            ),
            4,
        )
        candidates.append(
            (
                pop_bps,
                AlphaLabDetection(
                    signal_type="disp85_eq_1100_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.990, 6),
                    stop_price=round(cur.close * 1.008, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Фиксация утреннего перелёта CORE-25 11:00 МСК в тихой дисперсии "
                        f"(disp_rel={disp_rel:.2f}≤{max_disp_rel:.2f}, 0 весов/дат{size_note}): "
                        f"рост 10:00→11:00 {pop_bps:+.0f} б.п. — откат (шорт, 120м, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_rv3_115_rsjn20_nofx4_1700_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv3_20: float = 1.15,
    max_rsj_am: float = -0.20,
    min_abs_pre_bps: float = 35.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+④+⑦ NOFX4 17:00 MSK (Mon/Tue/Thu, ex-ME) fade.

    Validated on full 3-year 2024-2026 ALL6 10m (10.6 bps cost) and 35/35 real 1m executions (Iter 56):
    - Real 1m 35/35 (28d): ``h60 d+0m ALL +36.3 TR +29.8 OOS +45.0 WR 66.7% PF 4.21 WF5 5/5 c2x +25.7``
      ``3/3 yrs+ (+28.6/+7.4/+54.2); d+1m +33.0 (5/5); d+2m +34.7 (5/5); d+5m +32.9 (5/5); d+10m +23.8 (4/5).``
    - ``4/4`` roots positive (``GD+13.6/MX+5.6/RI+21.8/SV+68.1``), ``PL_rv3<1.0 -18.0 (n=152, 0/5)``,
      ``OPP_CONT -54.4 (0/5)``, ``NOOV vs C5 n=27 ALL +39.3 OOS +76.0``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "SV", "MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() not in (0, 1, 3) or _is_me_last4_weekday(msk.date()):
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1020 <= cur_end_m <= 1025):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 980 <= b_end_m <= 995:
                anchor_bar = b
            if 1020 <= b_end_m <= 1025:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        rv3_val = _compute_prev_rv_k_20_ratio(bars, day_msk, short_days=3)
        if rv3_val is None or rv3_val < min_rv3_20:
            continue
        intra = _compute_intraday_rv_rsj_10m(bars, day_msk, 600, 1025)
        if intra is None or intra[1] > max_rsj_am:
            continue
        rsj_am = intra[1]
        is_long = pre_bps < 0.0
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)
                + 0.09 * min((rv3_val - min_rv3_20) / 0.35, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type=(
                    "rv3_115_rsjn20_nofx4_1700_fade_long"
                    if is_long
                    else "rv3_115_rsjn20_nofx4_1700_fade_short"
                ),
                ticker=ticker,
                direction="long" if is_long else "short",
                entry_price=cur.close,
                target_price=round(cur.close * (1.008 if is_long else 0.992), 6),
                stop_price=round(cur.close * (0.994 if is_long else 1.006), 6),
                confidence_score=conf,
                reason_ru=(
                    f"Откат {root} 17:00 МСК (Пн/Вт/Чт вне ME, RV3/RV20={rv3_val:.2f}≥{min_rv3_20:.2f}, "
                    f"RSJ_am={rsj_am:+.2f}≤{max_rsj_am:+.2f}, 0 весов/дат): "
                    f"ход 16:30→17:00 {pre_bps:+.0f} б.п. — возврат ({'лонг' if is_long else 'шорт'}, 60м)"
                ),
            )
        )
    return detections


def evaluate_rv5_115_mxri_1700_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv5_20: float = 1.15,
    min_drop_bps: float = 25.0,
    max_drop_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+⑦ MX/RI 17:00 MSK (Mon/Tue/Thu, ex-ME) RV5>=1.15 dip fade long.

    Validated on full 3-year 2024-2026 ALL6 10m (10.6 bps cost) and 36/36 real 1m executions (Iter 56):
    - Real 1m 36/36 (24d): ``h60 d+0m ALL +51.9 TR +30.0 OOS +79.3 WR 68.8% PF 9.62 WF5 5/5 c2x +41.3``
      ``3/3 yrs+ (+4.3/+52.3/+62.2); d+1m +49.9 (5/5); d+2m +48.9 (WR 75%, 5/5); d+5m +46.7; d+10m +35.5.``
    - ``3/3 DOW+ (Mon+59.2/Tue+66.0/Thu+30.0)``, ``OOU_GDSV -6.5``, ``OOU_SiCR -20.0``, ``PL_rv5<1.0 -5.4``,
      ``OPP_CONT -63.7 (0/5)``, ``10/20`` plateau PASS, ``NOOV vs C4 n=28 ALL +59.2 OOS +83.3``.
    - Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() not in (0, 1, 3) or _is_me_last4_weekday(msk.date()):
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1020 <= cur_end_m <= 1025):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 950 <= b_end_m <= 965:
                anchor_bar = b
            if 1020 <= b_end_m <= 1025:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_drop_bps <= pre_bps <= -min_drop_bps):
            continue
        rv5_val = _compute_prev_rv_k_20_ratio(bars, day_msk, short_days=5)
        if rv5_val is None or rv5_val < min_rv5_20:
            continue
        # Iteration 61 zero-drop sizing: prior-day 10m realized skewness (prev_rsk >= -0.30 -> 1.4x vs 0.6x).
        # 1m n=31 (20/11): base=+45.49 -> w=+56.89 (+11.40, hi=+70.1/lo=+0.7, P_cl=0.9644, WF3=3/3,
        # yrs=3/3, TTL(3)=+5.6, d10=+5.74, LOTO MX+10.15/RI+12.83); 4/4 valid plateau PASS (-0.4..0.0);
        # CH 5m->10m parity: n=111 corr=+0.8448 Acc=87.4% Prec=89.8% Rec=86.9%.
        prev_10m_by_d: dict[str, dict[int, float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            bd = bmsk.strftime("%Y-%m-%d")
            if bd >= day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 1125:
                prev_10m_by_d.setdefault(bd, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
        prev_rsk: float | None = None
        if prev_10m_by_d:
            last_bd = max(prev_10m_by_d)
            p_pts = [prev_10m_by_d[last_bd][k] for k in sorted(prev_10m_by_d[last_bd]) if prev_10m_by_d[last_bd][k] > 0.0]
            if len(p_pts) >= 20:
                p_lrs = [math.log(p_pts[i] / p_pts[i - 1]) for i in range(1, len(p_pts))]
                p_rv = sum(x * x for x in p_lrs)
                if p_rv > 1e-12:
                    prev_rsk = (math.sqrt(len(p_lrs)) * sum(x * x * x for x in p_lrs)) / (p_rv ** 1.5)
        if prev_rsk is None or not math.isfinite(prev_rsk):
            rsk_delta = 0.0
            rsk_note = ""
        elif prev_rsk >= -0.30:
            rsk_delta = 0.05
            rsk_note = f", prev_rsk={prev_rsk:+.2f}≥-0.30 (size=1.4x)"
        else:
            rsk_delta = 0.0
            rsk_note = f", prev_rsk={prev_rsk:+.2f}<-0.30 (size=0.6x)"
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.95,
                0.63
                + 0.14 * min((abs(pre_bps) - min_drop_bps) / 100.0, 1.0)
                + 0.10 * min((rv5_val - min_rv5_20) / 0.35, 1.0)
                + rsk_delta,
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="rv5_115_mxri_1700_fade_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Выкуп пролива индекса {root} 17:00 МСК (Пн/Вт/Чт вне ME, RV5/RV20={rv5_val:.2f}≥{min_rv5_20:.2f}, "
                    f"0 весов/дат): снижение 16:00→17:00 {pre_bps:+.0f} б.п.{rsk_note} — отскок (лонг, 60м)"
                ),
            )
        )
    return detections


def evaluate_rv5_120_all6_1000_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv5_20: float = 1.20,
    min_pop_bps: float = 25.0,
    max_pop_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+⑦ ALL6 10:00 MSK RV5/RV20>=1.20 morning pop fade short.

    Promoted from Iter 55 watchlist after full 3-year 65/65 real 1m MOEX ISS verification (Iter 56):
    - Real 1m 65/65 (47d): ``h120 d+0m ALL +28.0 TR +35.5 OOS +16.8 WR 57.7% PF 2.53 WF5 5/5 c2x +17.4``
      ``TTL +22.8(5) 3/3 yrs+ (+8.2/+40.3/+17.8); d+1m +22.1; d+2m +22.2; d+5m +21.9; d+20m +20.0.``
    - ``6/6`` roots positive (``CR+44.1/GD+36.0/MX+39.7/RI+39.9/SV+1.3/Si+35.2``), ``PL_rv5<1.0 -14.5 (0/5)``,
      ``OPP_CONT_L -52.7 (0/5)``, ``8/8`` plateau cells ``rv5>=1.20..1.25`` PASS.
    - CH 5m parity: ``corr=+0.7992 Acc=92.3%``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "SV", "MX", "RI", "Si", "CR") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (600 <= cur_end_m <= 605):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 560 <= b_end_m <= 575:
                anchor_bar = b
            if 600 <= b_end_m <= 605:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_pop_bps <= pre_bps <= max_pop_bps):
            continue
        rv5_val = _compute_prev_rv_k_20_ratio(bars, day_msk, short_days=5)
        if rv5_val is None or rv5_val < min_rv5_20:
            continue
        # Iter 57 zero-drop sizing: RV5/RV20 >= 1.35 -> 1.4x, else 0.6x.
        # Real 1m (n=65, 47d): base +28.01 -> w +38.80 (d=+10.79, hi +56.9 vs lo +4.7,
        # P_cl=0.9866, WF3=3/3 [10.26, 6.43, 13.08], 3/3 yrs+, TTL(5)=+12.83,
        # 6/6 plateau 1.32..1.50, CH 5m->10m corr=+0.6085 Acc=96.3%).
        if rv5_val >= 1.35:
            sz_note = ", усил. RV5≥1.35 (size=1.4x)"
            sz_adj = 0.04
        else:
            sz_note = ", баз. RV5<1.35 (size=0.6x)"
            sz_adj = -0.04
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            max(
                0.35,
                min(
                    0.95,
                    0.68
                    + 0.14 * min((pre_bps - min_pop_bps) / 100.0, 1.0)
                    + 0.10 * min((rv5_val - min_rv5_20) / 0.35, 1.0)
                    + sz_adj,
                ),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="rv5_120_all6_1000_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Фиксация утреннего роста {root} 10:00 МСК (RV5/RV20={rv5_val:.2f}≥{min_rv5_20:.2f}{sz_note}, "
                    f"0 весов/дат): импульс 09:30→10:00 {pre_bps:+.0f} б.п. — откат (шорт, 120м)"
                ),
            )
        )
    return detections


def _compute_prev_day_rsj_1h(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    min_hours: int = 6,
) -> float | None:
    """Compute strictly causal prior-weekday realized semivariance skewness (RSJ) from 1h closes."""
    by_day_h: dict[str, dict[int, float]] = {}
    for b in bars:
        if not (math.isfinite(b.close) and b.close > 0.0):
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= day_msk:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= end_m <= 1140:
            by_day_h.setdefault(d_iso, {})[end_m // 60] = float(b.close)
    for d_iso in sorted(by_day_h, reverse=True):
        hmap = by_day_h[d_iso]
        hcls = [hmap[h] for h in sorted(hmap) if 10 <= h <= 19 and hmap[h] > 0.0]
        if len(hcls) < min_hours:
            continue
        rp = 0.0
        rn = 0.0
        for idx in range(1, len(hcls)):
            lr = math.log(hcls[idx] / hcls[idx - 1])
            if lr > 0.0:
                rp += lr * lr
            elif lr < 0.0:
                rn += lr * lr
        denom = rp + rn
        if denom <= 1e-12:
            return None
        val = (rp - rn) / denom
        return val if math.isfinite(val) else None
    return None


def evaluate_disp85_idio120_eq_1400_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_disp_rel: float = 0.85,
    min_abs_idio_bps: float = 120.0,
    max_abs_idio_bps: float = 600.0,
    lookback_days: int = 20,
    min_hist_days: int = 8,
    min_basket_size: int = 12,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+③ CORE-25 14:00 MSK quiet-dispersion idio fade.

    Validated on full 3-year 2024-2026 CORE-20 MOEX ISS 1h (14 bps cost) and 37/37 real 1m executions (Iter 57):
    - Real 1m 37/37 (32d, d+=25/32): ``h120 d+0m ALL +27.01 TR +24.44 OOS +30.38 WR 87.5% PF 5.73``
      ``D=0.27 t=+2.36 t_cl=+1.98 WF5 4/5 c2x +13.0 exJ +23.5 d2 +16.7 d3 +13.2 LOTO_min +22.1``
      ``DAY +21.55 (P0=0.9725, P12=0.8220) 3/3 yrs+ (+39.2/+8.2/+30.4) 12/16+ stk TTL(6)=+18.3``.
    - ``d+1m +28.0; d+2m +27.6; d+5m +27.7; d+10m +32.3; d+20m +22.6`` (all ``WF5 4/5``);
      ``LONG n=16 ALL +29.0 (WR 100%, 5/5) / SHORT n=21 ALL +25.5 (WR 77.8%, 5/5)``.
    - Bell curve peak at ``14:00 MSK``: ``12:00 -23.8 -> 13:00 +5.3 -> 14:00 +28.4 -> 15:00 +4.3 -> 16:00 +3.5``;
      ``PL_disp>1.15 -8.1 (n=197, 1/5)``, ``OPP_CONT -56.4 (0/5)``.
    - CH 5m->1h ``disp14<=0.85`` parity: ``n=38 corr=+0.8863 Prec=75.0% Rec=81.8% Acc=86.8%``.
    - Strictly SHADOW 0/5.
    """
    day_msk: str | None = None
    ready_cur: list[tuple[str, TradeBar5m, float, float, float | None]] = []
    hist_by_day: dict[str, list[float]] = {}

    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (840 <= cur_end_m <= 845):
            continue
        cur_d = msk.strftime("%Y-%m-%d")
        if day_msk is None:
            day_msk = cur_d
        elif cur_d != day_msk:
            continue

        by_d_h: dict[str, dict[int, float]] = {}
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        anchor_1200: TradeBar5m | None = None
        today_hr_closes: dict[int, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            bd = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if bd < cur_d:
                if 600 <= b_end_m <= 615 and 10 not in by_d_h.get(bd, {}):
                    by_d_h.setdefault(bd, {})[10] = float(b.close)
                elif 830 <= b_end_m <= 845:
                    by_d_h.setdefault(bd, {})[14] = float(b.close)
                continue
            if bd != cur_d:
                continue
            for hr in (10, 11, 12, 13, 14):
                if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                    today_hr_closes[hr] = float(b.close)
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 710 <= b_end_m <= 725:
                anchor_1200 = b
            if 840 <= b_end_m <= 845:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts

        for bd, hmap in by_d_h.items():
            if 10 in hmap and 14 in hmap and hmap[10] > 0.0:
                hist_by_day.setdefault(bd, []).append((hmap[14] / hmap[10] - 1.0) * 10_000.0)

        if (
            today_triggers != 1
            or first_trigger_ts != cur.ts
            or open_1000 is None
            or open_1000.close <= 0.0
            or anchor_1200 is None
            or anchor_1200.close <= 0.0
        ):
            continue
        r10_14 = (cur.close / open_1000.close - 1.0) * 10_000.0
        r12_14 = (cur.close / anchor_1200.close - 1.0) * 10_000.0
        if not (math.isfinite(r10_14) and math.isfinite(r12_14)):
            continue
        er_am14: float | None = None
        er_pts = [today_hr_closes[hr] for hr in (10, 11, 12, 13, 14) if hr in today_hr_closes]
        if len(er_pts) >= 4:
            er_path = sum(abs(er_pts[i] - er_pts[i - 1]) for i in range(1, len(er_pts)))
            if er_path > 1e-12:
                er_am14 = abs(er_pts[-1] - er_pts[0]) / er_path
        ready_cur.append((inst_u, cur, r10_14, r12_14, er_am14))

    if day_msk is None or len(ready_cur) < min_basket_size:
        return []

    def _pstdev(vals: Sequence[float]) -> float:
        mu = sum(vals) / len(vals)
        return math.sqrt(sum((v - mu) ** 2 for v in vals) / len(vals))

    hist_sds: list[float] = []
    for bd in sorted(hist_by_day):
        vals = hist_by_day[bd]
        if len(vals) >= min_basket_size:
            hist_sds.append(_pstdev(vals))
    if len(hist_sds) < min_hist_days:
        return []
    tail_sds = sorted(hist_sds[-lookback_days:])
    mid = len(tail_sds) // 2
    med_sd = (
        tail_sds[mid]
        if len(tail_sds) % 2 == 1
        else 0.5 * (tail_sds[mid - 1] + tail_sds[mid])
    )
    if med_sd <= 1e-6:
        return []
    cur_sd = _pstdev([row[2] for row in ready_cur])
    disp_rel = cur_sd / med_sd
    if not math.isfinite(disp_rel) or disp_rel > max_disp_rel:
        return []

    ew_r12_14 = sum(row[3] for row in ready_cur) / len(ready_cur)
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, _r10_14, r12_14, er_am14 in ready_cur:
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        idio_bps = r12_14 - ew_r12_14
        abs_idio = abs(idio_bps)
        if not math.isfinite(idio_bps) or not (min_abs_idio_bps <= abs_idio <= max_abs_idio_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        if er_am14 is None or not math.isfinite(er_am14):
            er_delta = 0.0
            er_note = ""
        elif er_am14 <= 0.25:
            er_delta = 0.05
            er_note = f", ER14={er_am14:.2f}≤0.25 (size=1.4x)"
        else:
            er_delta = 0.0
            er_note = f", ER14={er_am14:.2f}>0.25 (size=0.6x)"
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((abs_idio - min_abs_idio_bps) / 180.0, 1.0)
                + 0.09 * min((max_disp_rel - disp_rel) / 0.25, 1.0)
                + er_delta,
            ),
            4,
        )
        if idio_bps < 0.0:
            candidates.append(
                (
                    abs_idio,
                    AlphaLabDetection(
                        signal_type="disp85_idio120_eq_1400_fade_long",
                        ticker=ticker,
                        direction="long",
                        entry_price=cur.close,
                        target_price=round(cur.close * 1.010, 6),
                        stop_price=round(cur.close * 0.992, 6),
                        confidence_score=conf,
                        reason_ru=(
                            f"Откат идио-пролива CORE-25 14:00 МСК в тихой дисперсии "
                            f"(disp_rel={disp_rel:.2f}≤{max_disp_rel:.2f}, idio={idio_bps:+.0f} б.п., "
                            f"EW={ew_r12_14:+.0f} б.п.{er_note}, 0 весов/дат) — возврат вверх (лонг, 120м, CAP-2/день)"
                        ),
                    ),
                )
            )
        else:
            candidates.append(
                (
                    abs_idio,
                    AlphaLabDetection(
                        signal_type="disp85_idio120_eq_1400_fade_short",
                        ticker=ticker,
                        direction="short",
                        entry_price=cur.close,
                        target_price=round(cur.close * 0.990, 6),
                        stop_price=round(cur.close * 1.008, 6),
                        confidence_score=conf,
                        reason_ru=(
                            f"Откат идио-роста CORE-25 14:00 МСК в тихой дисперсии "
                            f"(disp_rel={disp_rel:.2f}≤{max_disp_rel:.2f}, idio={idio_bps:+.0f} б.п., "
                            f"EW={ew_r12_14:+.0f} б.п.{er_note}, 0 весов/дат) — возврат вниз (шорт, 120м, CAP-2/день)"
                        ),
                    ),
                )
            )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_rvrk70_brbm_1110_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv_rank20: float = 0.70,
    min_pre_bps: float = 25.0,
    max_pre_bps: float = 600.0,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+⑦ BR/BM EX-WED 11:10 MSK rv_rank20>=0.70 pop fade short.

    Validated strictly on real 1m MOEX ISS 2024-2026 (pre-return AND execution selected on 1m, 11.5 bps cost, Iter 57):
    - Strict 1m 64/64 (41d, Mon/Tue/Thu/Fri excl. Wed EIA day): ``10:30->11:00 >= +25..+600 bps``,
      entry ``11:10..11:15 MSK``, hold ``120m`` (``13:10 MSK``).
    - ``d+0m ALL +29.02 TR +12.49 OOS +48.96 WR 75.9% PF 4.28 D=0.26 t=+2.60 WF5 5/5 c2x +17.5``
      ``exJ +20.7 d2 +16.1 d3 +11.1 LOTO_min +25.3 DAY +21.84 (P0=0.950) BM +25.3 / BR +32.1``
      ``4/4 DOW+ (Mon+44.1/Tue+12.9/Thu+28.6/Fri+21.9) TTL(12)=+14.3``.
    - ``d+1m +31.8 (5/5); d+2m +31.3 (5/5); d+5m +29.3 (TTL +30.7); d+10m +28.7; d+20m +30.0 (TTL +40.6)``.
    - Strict 1m 2D plateau ``12/16 PASS`` (``12/12`` across ``thr 20..30, rvrk 0.65..0.80``);
      ``PL_WED -119.6 (n=4, 0/5)``, ``PL_LO rvrk<0.40 -9.7 (1/5)``, ``OPP_CONT_L -52.0 (0/5)``.
    - CH 5m->10m ``rv_rank20>=0.70`` parity: ``n=49 corr=+0.6419 Rec=76.9% Acc=79.6%``.
    - Caveat: ``2025 (n=16) = -12.5 bps`` vs ``2024 +27.8 / 2026 +46.8``; strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() in (2, 5, 6):
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (670 <= cur_end_m <= 675):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1030: TradeBar5m | None = None
        bar_1100: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 620 <= b_end_m <= 635:
                bar_1030 = b
            if 650 <= b_end_m <= 665:
                bar_1100 = b
            if 670 <= b_end_m <= 675:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if (
            today_triggers != 1
            or first_trigger_ts != cur.ts
            or bar_1030 is None
            or bar_1030.close <= 0.0
            or bar_1100 is None
            or bar_1100.close <= 0.0
        ):
            continue
        pre_bps = (bar_1100.close / bar_1030.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_pre_bps <= pre_bps <= max_pre_bps):
            continue
        rv_rank = _compute_prev_rv_rank20_10m(bars, day_msk)
        if rv_rank is None or rv_rank < min_rv_rank20:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((pre_bps - min_pre_bps) / 100.0, 1.0)
                + 0.10 * min((rv_rank - min_rv_rank20) / 0.30, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="rvrk70_brbm_1110_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Откат нефти {root} 11:10 МСК (вне среды, RV-rank20={rv_rank:.2f}≥{min_rv_rank20:.2f}, "
                    f"0 весов/дат): рост 10:30→11:00 {pre_bps:+.0f} б.п. — возврат вниз (шорт, 120м)"
                ),
            )
        )
    return detections


def evaluate_disp80_gdsv_1400_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_disp_rel: float = 0.80,
    min_abs_pre_bps: float = 25.0,
    max_abs_pre_bps: float = 500.0,
    min_all6_basket: int = 4,
    min_hist_days: int = 8,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 59 zero-parameter clearing-safe GD/SV 14:05 MSK quiet-dispersion fade.

    Fades the ``13:30->14:00 MSK`` pre-clearing move (``25 <= |r| <= 500 bps``) on causal front
    ``GD/SV`` contracts on the first post-clearing 5m bar in ``14:05..14:10 MSK`` when ``ALL6``
    cross-asset dispersion ``std(r_10:00->14:00) / median_20d <= 0.80`` (quiet regime, excluding
    quarterly expiration weeks so 0% overlap with ``qexp_wk_1400_mom``). Zero weights, zero dates.

    Validated on FULL 737d MOEX ISS (2024-2026), real 1m (miss_1m=0), clearing-safe 14:05 entry:
    - 120m (14:05->16:05 MSK, 10.65 bp cost): ``n=58 (48d) ALL +26.18 TR +14.72 OOS +42.41``
      ``WR 66.7% PF 4.75 D=0.22 t=+2.06 WF5 4/5 c2x=+15.5 3/3 yrs+ (+7.5/+10.6/+34.7)``
      ``GD +26.8(13) / SV +26.0(45) EXJ +21.9 EXMAC +21.9(43) EX_JAN26 +29.77 (P0=0.9640)``
      ``drop2d +12.8 drop3d +9.6 LODO_min +17.6 DAY +19.34 (P0=0.9282, P12=0.7068) TTL(11) +34.4``
      ``d+1..20m: +25.6/+21.7/+22.1/+19.5/+11.0.``
    - Controls: ``CONT_B -46.93 (PF 0.05, 1/5), PL_disp>=1.00 -11.75 (TTL -45.0),``
      ``OOU_MXRI -10.68, OOU_SiCR -17.36; disp<=0.75..0.90 4/4 PASS (+18.3..+25.1).``
    - CH 5m UTC->MSK parity: ``disp<=0.80 corr=+0.9184 Acc=90.3% Rec=100.0%; ret signed_corr=+0.8476.``
    - Honest caveat: LONG branch TR=-12.29 (EXMAC=-1.2) vs SHORT +42.93; kept symmetric BOTH.
      Strictly SHADOW 0/5.
    """
    all6_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "SV", "MX", "RI", "SI", "CR") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 3:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5 or _is_quarterly_exp_week_date(msk.date()):
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (850 <= cur_end_m <= 855):
            continue
        all6_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    front_all6: dict[str, tuple[str, list[TradeBar5m]]] = {}
    for root, grp in sorted(all6_groups.items()):
        picked = _select_front_forts_contract(grp)
        if picked is not None:
            front_all6[root] = picked

    if len(front_all6) < min_all6_basket:
        return []
    if "GD" not in front_all6 and "SV" not in front_all6:
        return []

    day_msk: str | None = None
    hist_by_day: dict[str, list[float]] = {}
    cur_r10_14: list[float] = []
    ready_metals: list[tuple[str, str, TradeBar5m, float, float | None]] = []

    for root in ("GD", "SV", "MX", "RI", "SI", "CR"):
        if root not in front_all6:
            continue
        inst_u, bars = front_all6[root]
        cur = bars[-1]
        cur_d = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        if day_msk is None:
            day_msk = cur_d
        elif cur_d != day_msk:
            continue

        by_d_h: dict[str, dict[int, float]] = {}
        by_d_10m: dict[str, dict[int, float]] = {}
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        anchor_1330: TradeBar5m | None = None
        end_1400: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            bd = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if bd < cur_d:
                if 600 <= b_end_m <= 615 and 10 not in by_d_h.get(bd, {}):
                    by_d_h.setdefault(bd, {})[10] = float(b.close)
                elif 830 <= b_end_m <= 845:
                    by_d_h.setdefault(bd, {})[14] = float(b.close)
                if root in ("GD", "SV") and 600 <= b_end_m <= 1125:
                    by_d_10m.setdefault(bd, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
                continue
            if bd != cur_d:
                continue
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 800 <= b_end_m <= 815:
                anchor_1330 = b
            if 830 <= b_end_m <= 845:
                end_1400 = b
            if 850 <= b_end_m <= 855:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts

        for bd, hmap in by_d_h.items():
            if 10 in hmap and 14 in hmap and hmap[10] > 0.0:
                hist_by_day.setdefault(bd, []).append((hmap[14] / hmap[10] - 1.0) * 10_000.0)

        if open_1000 is not None and end_1400 is not None and open_1000.close > 0.0:
            r10_14 = (end_1400.close / open_1000.close - 1.0) * 10_000.0
            if math.isfinite(r10_14):
                cur_r10_14.append(r10_14)

        if root not in ("GD", "SV"):
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        if (
            today_triggers != 1
            or first_trigger_ts != cur.ts
            or anchor_1330 is None
            or end_1400 is None
            or anchor_1330.close <= 0.0
        ):
            continue
        pre_bps = (end_1400.close / anchor_1330.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        prev_rng_cl: float | None = None
        rng_hist: list[float] = []
        for bd in sorted(by_d_10m):
            pts_d = [by_d_10m[bd][k] for k in sorted(by_d_10m[bd]) if by_d_10m[bd][k] > 0.0]
            if len(pts_d) >= 25:
                rng_hist.append(max(10.0, math.log(max(pts_d) / min(pts_d)) * 10_000.0))
        if len(rng_hist) >= 20:
            med_rng = _median_value(rng_hist[-20:-1])
            prev_rng_cl = rng_hist[-1] / max(med_rng, 10.0)
        ready_metals.append((root, inst_u, cur, pre_bps, prev_rng_cl))

    if day_msk is None or len(cur_r10_14) < min_all6_basket or not ready_metals:
        return []

    def _pstdev(vals: Sequence[float]) -> float:
        mu = sum(vals) / len(vals)
        return math.sqrt(sum((v - mu) ** 2 for v in vals) / len(vals))

    hist_sds = [
        _pstdev(hist_by_day[bd])
        for bd in sorted(hist_by_day)
        if len(hist_by_day[bd]) >= min_all6_basket
    ]
    if len(hist_sds) < min_hist_days:
        return []
    med20 = _median_value(hist_sds[-20:])
    cur_sd = _pstdev(cur_r10_14)
    disp_rel = cur_sd / max(med20, 1e-6)
    if not math.isfinite(disp_rel) or disp_rel > max_disp_rel:
        return []

    detections: list[AlphaLabDetection] = []
    for root, inst_u, cur, pre_bps, prev_rng_cl in ready_metals:
        ticker = inst_u.split("_", maxsplit=1)[0]
        if prev_rng_cl is None or not math.isfinite(prev_rng_cl):
            prng_delta = 0.0
            prng_note = ""
        elif prev_rng_cl >= 1.55:
            prng_delta = 0.05
            prng_note = f", prev_rng_cl={prev_rng_cl:.2f}≥1.55 (size=1.4x)"
        else:
            prng_delta = 0.0
            prng_note = f", prev_rng_cl={prev_rng_cl:.2f}<1.55 (size=0.6x)"
        conf = round(
            min(
                0.92,
                0.66
                + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 80.0, 1.0)
                + 0.10 * min((max_disp_rel - disp_rel) / max(max_disp_rel, 0.01), 1.0)
                + prng_delta,
            ),
            4,
        )
        if pre_bps < 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="disp80_gdsv_1400_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Откат металла {root} 14:05 МСК (после клиринга, тихая ALL6-дисперсия "
                        f"disp_rel={disp_rel:.2f}≤{max_disp_rel:.2f}{prng_note}, 0 весов/дат): "
                        f"13:30→14:00 {pre_bps:+.0f} б.п. — возврат вверх (лонг, 120м)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="disp80_gdsv_1400_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Откат металла {root} 14:05 МСК (после клиринга, тихая ALL6-дисперсия "
                        f"disp_rel={disp_rel:.2f}≤{max_disp_rel:.2f}{prng_note}, 0 весов/дат): "
                        f"13:30→14:00 {pre_bps:+.0f} б.п. — возврат вниз (шорт, 120м)"
                    ),
                )
            )
    return detections


def evaluate_er_am11_hi50_sicr_1100_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_er_am11: float = 0.50,
    min_abs_pre_bps: float = 45.0,
    max_abs_pre_bps: float = 500.0,
    min_10m_points: int = 4,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 59 zero-parameter Track ①+②+④+⑦ Si/CR 11:00 MSK ER(10->11)>=0.50 fade.

    First empty-slot ``Si/CR 11:00 MSK`` detector: fades extended directional morning moves
    (``10:30->11:00 MSK`` in ``[45, 500] bps`` when 10m-resampled Kaufman Efficiency Ratio over
    ``10:00..11:00 MSK`` is ``>= 0.50``) on causal quarterly front ``Si/CR`` contracts. Zero
    weights, zero hardcoded dates, 0% overlap with ``er_am16_lo15_sicr_1600_cont_short``.

    Validated on FULL 737d MOEX ISS (2024-2026) and real 1m (MISS_SICR_ER50_T45=0):
    - 120m (11:00->13:00 MSK, 10.1 bp cost): ``n=48 (31d) ALL +18.74 TR +20.70 OOS +16.00``
      ``WR 75.0% PF 5.69 D=0.36 t=+3.38 WF5 5/5 c2x=+8.6 3/3 yrs+ (+5.7/+22.7/+17.2)``
      ``CR +14.7(20) / Si +21.7(28) EXJ +18.8 EXMAC +19.6(37) drop2d +11.4 drop3d +8.6``
      ``LODO_min +15.2 LOTO_min +14.7 DAY +15.29 (P0=0.9952, P12=0.6950) TTL(2) +2.0``
      ``d+1..20m: +20.0/+18.5/+15.0/+9.8/+3.9; ENT_1105 +14.99 (WF5 5/5, P0=0.9886).``
    - Controls: ``OPP_CONT -39.14 (t=-7.06, WF5 0/5), PL_er<=0.30 -59.14 (WF5 1/5),``
      ``OOU_MXRI +2.82, OOU_GDSV -13.51; 9/9 2D plateau +, 7/7 ER plateau 0.35..0.65 PASS.``
    - CH 5m->10m parity: ``n=102 corr=+0.6818 Acc=76.5% (er>=0.45: Acc=83.3%).``
    - Honest caveat: SHORT +26.19 (OOS +19.25, WF5 5/5) >> LONG +2.35 (TR -10.20, OOS +21.18);
      kept symmetric BOTH without post-hoc selection. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("SI", "CR") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_10m_points:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (660 <= cur_end_m <= 665):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        buckets_10m: dict[int, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 665:
                b10 = ((b_end_m + 9) // 10) * 10
                buckets_10m[b10] = float(b.close)
            if 620 <= b_end_m <= 635:
                anchor_bar = b
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        if len(buckets_10m) < min_10m_points:
            continue
        pts = [buckets_10m[k] for k in sorted(buckets_10m)]
        path_len = sum(abs(pts[idx] - pts[idx - 1]) for idx in range(1, len(pts)))
        if path_len <= 1e-12:
            continue
        er_am11 = abs(pts[-1] - pts[0]) / path_len
        if not math.isfinite(er_am11) or er_am11 < min_er_am11:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        if er_am11 <= 0.80:
            er_delta = 0.06
            er_note = ", ER≤0.80 (size=1.4x)"
        else:
            er_delta = 0.0
            er_note = ", ER>0.80 (size=0.6x)"
        conf = round(
            min(
                0.92,
                0.66
                + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 80.0, 1.0)
                + 0.04 * min((er_am11 - min_er_am11) / max(1.0 - min_er_am11, 0.01), 1.0)
                + er_delta,
            ),
            4,
        )
        ticker = inst_u.split("_", maxsplit=1)[0]
        if pre_bps < 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="er_am11_hi50_sicr_1100_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.006, 6),
                    stop_price=round(cur.close * 0.995, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Откат утреннего тренда {root} 11:00 МСК (ER 10→11={er_am11:.2f}≥{min_er_am11:.2f}"
                        f"{er_note}, 0 весов/дат): спуск 10:30→11:00 {pre_bps:+.0f} б.п. — возврат вверх (лонг, 120м)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="er_am11_hi50_sicr_1100_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.994, 6),
                    stop_price=round(cur.close * 1.005, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Откат утреннего тренда {root} 11:00 МСК (ER 10→11={er_am11:.2f}≥{min_er_am11:.2f}"
                        f"{er_note}, 0 весов/дат): рост 10:30→11:00 {pre_bps:+.0f} б.п. — возврат вниз (шорт, 120м)"
                    ),
                )
            )
    return detections


def evaluate_rv5_115_sicr_1330_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv5_20: float = 1.15,
    min_abs_pre_bps: float = 35.0,
    max_abs_pre_bps: float = 500.0,
    min_hist_days: int = 20,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 60 zero-parameter Si/CR 13:30 MSK RV5/RV20>=1.15 dip fade long.

    Empty-slot ``Si/CR 13:30 MSK`` detector: buys extended 2-hour intraday dips
    (``11:30->13:30 MSK`` in ``[-500, -35] bps``) on causal quarterly front ``Si/CR`` when
    5-day vs 20-day realized volatility ratio ``RV5/RV20 >= 1.15``. Zero weights, zero dates.

    Validated on FULL 737d MOEX ISS (2024-2026) and strict real 1m (miss_1m=0, Iter 60):
    - 120m (13:30->15:30 MSK, 10.1 bp cost): ``n=45 (26d, d+=18/26) ALL +24.60 TR +28.24``
      ``OOS +19.14 WR 61.1% PF 5.27 D=0.32 t=+3.37 WF5 5/5 c2x=+14.5``
      ``3/3 yrs+ (+73.7/+10.5/+17.3) CR +23.3(25) / Si +26.2(20) EXJ +23.7 EXMAC +28.1(29)``
      ``dr2 +13.0 dr3 +10.1 lodo_min +16.0 DAY +22.16 (P0=0.9988, P12=0.8752) TTL(4) -14.8``
      ``d+1..20m: +24.49/+23.25/+23.92/+22.83/+14.12; ENT1335 +23.92 (5/5, t=+3.52).``
    - Controls: ``OPP_CONT -45.10, PL_rv5<1.00 -7.27, OOU_MXRI -10.34, OOU_GDSV -24.08,``
      ``SHORT -11.72 (2/5), 16/16 2D plateau +, EX_1100 n=38 +17.60 (5/5, t=+3.95).``
    - CH 5m->10m parity: ``n=80 corr=+0.7924 Acc=97.5%.``
    - Honest caveat: small recent Sep-Dec 2026 slice TTL(4)=-14.8 bp. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("SI", "CR") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (810 <= cur_end_m <= 815):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        cur_d = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        by_d_10m: dict[str, dict[int, float]] = {}
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_1130: TradeBar5m | None = None
        p_1000: float | None = None
        p_1140: float | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            bd = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if bd < cur_d:
                if 600 <= b_end_m <= 1125:
                    by_d_10m.setdefault(bd, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
                continue
            if bd != cur_d:
                continue
            if p_1000 is None and 600 <= b_end_m <= 615:
                p_1000 = float(b.close)
            if 690 <= b_end_m <= 705:
                p_1140 = float(b.close)
            if 680 <= b_end_m <= 695:
                anchor_1130 = b
            if 810 <= b_end_m <= 815:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_1130 is None or anchor_1130.close <= 0.0:
            continue
        rv_hist: list[float] = []
        for bd in sorted(by_d_10m):
            pts = [by_d_10m[bd][k] for k in sorted(by_d_10m[bd]) if by_d_10m[bd][k] > 0.0]
            if len(pts) >= 25:
                lrs = [math.log(pts[i] / pts[i - 1]) for i in range(1, len(pts))]
                rv_hist.append(math.sqrt(sum(x * x for x in lrs)) * 10_000.0)
        if len(rv_hist) < min_hist_days:
            continue
        m20 = sum(rv_hist[-20:]) / 20.0
        m5 = sum(rv_hist[-5:]) / 5.0
        rv5_20 = m5 / max(m20, 5.0)
        if not math.isfinite(rv5_20) or rv5_20 < min_rv5_20:
            continue
        pre_bps = (cur.close / anchor_1130.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_abs_pre_bps <= pre_bps <= -min_abs_pre_bps):
            continue
        # Iteration 61 zero-drop sizing: morning move r(10:00->11:40) <= 0.0 bp -> 1.4x vs 0.6x.
        # 1m n=45 (20/25): base=+24.60 -> w=+32.42 (+7.82, hi=+45.6/lo=+7.8, P_cl=0.9888, WF3=3/3,
        # yrs=3/3, d10=+4.72); 7/7 threshold plateau (-20..+20 bp) & 4/4 clock plateau (11:30..12:00);
        # CH 5m->10m parity: n=98 corr=+0.9878 Acc=93.9% Prec=94.4% Rec=94.4%.
        if p_1000 is not None and p_1140 is not None and p_1000 > 0.0:
            r_10_1140 = (p_1140 / p_1000 - 1.0) * 10_000.0
            if r_10_1140 <= 0.0:
                morn_delta = 0.05
                morn_note = f", r10→11:40={r_10_1140:+.0f}≤0 (size=1.4x)"
            else:
                morn_delta = 0.0
                morn_note = f", r10→11:40={r_10_1140:+.0f}>0 (size=0.6x)"
        else:
            morn_delta = 0.0
            morn_note = ""
        conf = round(
            min(
                0.95,
                0.61
                + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 80.0, 1.0)
                + 0.10 * min((rv5_20 - min_rv5_20) / 0.35, 1.0)
                + morn_delta,
            ),
            4,
        )
        ticker = inst_u.split("_", maxsplit=1)[0]
        detections.append(
            AlphaLabDetection(
                signal_type="rv5_115_sicr_1330_fade_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.006, 6),
                stop_price=round(cur.close * 0.995, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Выкуп пролива {root} 13:30 МСК (RV5/RV20={rv5_20:.2f}≥{min_rv5_20:.2f}, "
                    f"0 весов/дат): 11:30→13:30 {pre_bps:+.0f} б.п.{morn_note} — возврат вверх (лонг, 120м)"
                ),
            )
        )
    return detections


def evaluate_pclv80_idio140_eq_1800_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_prev_clv: float = 0.80,
    min_idio_bps: float = 140.0,
    max_idio_bps: float = 600.0,
    min_basket_size: int = 12,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 60 zero-parameter CORE-25 18:00 MSK prev-day CLV>=0.80 idio fade short.

    Fades overextended afternoon idiosyncratic rallies (``r_i - r_EW(14:00->18:00)`` in
    ``[+140, +600] bps``) at ``18:00..18:05 MSK`` when the stock closed in the top 20% of its
    prior session's hourly-close range (``prev_clv_c >= 0.80``). Hold ``120m -> 20:00 MSK``
    (compounding pre-close profit taking + early evening reversion under one round-trip cost).

    Validated on FULL 759d CORE-20 1h close r[4] + real 1m MOEX ISS (miss_1m=0, Iter 60):
    - 120m (18:00->20:00 MSK, 14 bp cost): ``n=127 (102d, d+=64/102) ALL +16.44 TR +13.44``
      ``OOS +20.91 WR 72.5% PF 2.48 D=0.10 t=+3.27 tcl=+2.59 WF5 5/5 c2x=+2.4``
      ``3/3 yrs+ (+11.6/+10.8/+22.6) stk+=14/19 DAY +14.74 (P0=0.9958, P12=0.6918)``
      ``dr2 +13.5 dr3 +12.2 lodo_min +14.7 EXJ +13.0 EXMAC +18.9(101) TTL(19) +26.0``
      ``d+5m +12.94 (5/5), d+10m +12.25 (5/5), d+20m +8.34 (4/5); prev_clv_hl WF5 5/5 +18.89.``
    - Controls: ``30/30 2D plateau +, PL_clv<=0.50 -4.74 (2/5), PL_no_clv +1.30 (3/5),``
      ``LONG -6.24 (1/5), overlap vs disp85_eq_1400 = 1/127 (0.8%).``
    - Iter 62 zero-drop sizing: ``rng_comp_18 <= 1.05 -> 1.4x (+0.05 conf), else 0.6x (-0.04 conf)``:
      ``n=127(33/94) base=+16.44 -> w=+23.16 (d=+6.72, hi=+42.5/lo=+7.3, P_cl=0.9994, WF3=3/3,``
      ``3/3 yrs+, TTL=+4.37, d10=+5.86, 5/6 strict plateau [0.95..1.25], CH Acc=88.3% corr=+0.8817).``
    - CH 5m->1h parity: ``n=1245 corr=+0.9417 Prec=90.2% Rec=88.1% Acc=93.2%.``
    - Honest caveat: 2x cost (28 bp) = +2.4 bp; requires main-to-evening 18:00->20:00 hold.
      Strictly SHADOW 0/5.
    """
    day_msk: str | None = None
    ready_cur: list[tuple[str, TradeBar5m, float, float | None, float | None]] = []

    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 8:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1080 <= cur_end_m <= 1085):
            continue
        cur_d = msk.strftime("%Y-%m-%d")
        if day_msk is None:
            day_msk = cur_d
        elif cur_d != day_msk:
            continue

        prev_hrs: dict[str, dict[int, float]] = {}
        cur_hrs: dict[int, float] = {}
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_1400: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            bd = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if bd < cur_d:
                for hr in range(10, 19):
                    if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                        prev_hrs.setdefault(bd, {})[hr] = float(b.close)
                continue
            if bd != cur_d:
                continue
            for hr in range(10, 19):
                if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                    cur_hrs[hr] = float(b.close)
            if 830 <= b_end_m <= 845:
                anchor_1400 = b
            if 1080 <= b_end_m <= 1085:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts

        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_1400 is None or anchor_1400.close <= 0.0:
            continue
        r14_18 = (cur.close / anchor_1400.close - 1.0) * 10_000.0
        if not math.isfinite(r14_18):
            continue
        prev_clv: float | None = None
        rng_comp_18: float | None = None
        if prev_hrs:
            last_bd = max(prev_hrs)
            pts = [prev_hrs[last_bd][hr] for hr in sorted(prev_hrs[last_bd])]
            if len(pts) >= 6:
                hi, lo = max(pts), min(pts)
                if hi - lo > 1e-12:
                    prev_clv = (pts[-1] - lo) / (hi - lo)
                if hi > lo > 0.0 and len(cur_hrs) >= 4:
                    prev_rng = math.log(hi / lo)
                    cpts = [cur_hrs[hr] for hr in sorted(cur_hrs)]
                    chi, clo = max(cpts), min(cpts)
                    if prev_rng > 1e-12 and chi >= clo > 0.0:
                        rng_comp_18 = math.log(chi / clo) / prev_rng
        ready_cur.append((inst_u, cur, r14_18, prev_clv, rng_comp_18))

    if day_msk is None or len(ready_cur) < min_basket_size:
        return []
    ew_r14_18 = sum(row[2] for row in ready_cur) / len(ready_cur)
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, r14_18, prev_clv, rng_comp_18 in ready_cur:
        if prev_clv is None or not math.isfinite(prev_clv) or prev_clv < min_prev_clv:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        idio_bps = r14_18 - ew_r14_18
        if not math.isfinite(idio_bps) or not (min_idio_bps <= idio_bps <= max_idio_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        if rng_comp_18 is not None and math.isfinite(rng_comp_18):
            if rng_comp_18 <= 1.05:
                size_tag = f", rng_comp={rng_comp_18:.2f}≤1.05 (size=1.4x)"
                conf_delta = 0.05
            else:
                size_tag = f", rng_comp={rng_comp_18:.2f}>1.05 (size=0.6x)"
                conf_delta = -0.04
        else:
            size_tag = ""
            conf_delta = 0.0
        conf = round(
            max(
                0.55,
                min(
                    0.92,
                    0.64
                    + 0.14 * min((idio_bps - min_idio_bps) / 160.0, 1.0)
                    + 0.10 * min((prev_clv - min_prev_clv) / max(1.0 - min_prev_clv, 0.01), 1.0)
                    + conf_delta,
                ),
            ),
            4,
        )
        candidates.append(
            (
                idio_bps,
                AlphaLabDetection(
                    signal_type="pclv80_idio140_eq_1800_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.990, 6),
                    stop_price=round(cur.close * 1.008, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Откат идио-ралли CORE-25 18:00 МСК после сильного закрытия пред. сессии "
                        f"(prev_CLV={prev_clv:.2f}≥{min_prev_clv:.2f}, idio={idio_bps:+.0f} б.п., "
                        f"EW={ew_r14_18:+.0f} б.п.{size_tag}, 0 весов/дат) — возврат вниз (шорт, 120м до 20:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_rvrk70_idio120_eq_1700_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv_rank20: float = 0.70,
    min_idio_bps: float = 120.0,
    max_idio_bps: float = 600.0,
    min_basket_size: int = 12,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+③+④ CORE-25 17:00 MSK RV-rank20>=0.70 idio rally fade short.

    Validated on full 3-year 2024-2026 CORE-20 1h + real 1m MOEX ISS (miss_1m=0, 14 bps cost, Iter 61):
    - Real 1m main-session ``h100 (17:00->18:40 MSK)``: ``n=173 (141d), ALL +21.42 med +11.5 TR +12.42``
      ``OOS +34.66 WR 65.7% PF 2.81 t=+2.71 WF5 5/5 D=0.17 c2x +7.4 EXJ +17.6 dr2 +14.7 dr3 +12.6``
      ``lodo +17.9 loto +16.3 DAY +15.35 (P0=0.9704) 3/3 yrs+ (+4.1/+20.3/+34.7) TTL(15) +5.1 13/18+.``
    - Session split: ``leg_1840_1905 -1.59``, ``leg_1905_2000 +0.15`` -> edge accrues in main session
      and persists on ``h120`` (1m ``n=79 +24.76 WF5 5/5``; 1h ``n=173 +19.40 OOS +24.99 WF5 4/5``) and
      ``h180`` (``+18.69 TTL +14.7``); ``d+1..10m: +21.12/+20.66/+20.69/+20.38``.
    - Controls: ``OPP_CONT -47.40 (t=-6.25, WF5 0/5, 0/18+)``, ``PL_rvrk<=0.40 -15.51 (WF5 1/5, TTL -50.3)``,
      ``NO_RVRK_ALL +3.62 (OOS -1.94)``, ``LONG +3.14 (OOS -0.06)``, ``20/60`` 3D plateau PASS,
      ``83.2%`` orthogonal vs ``pclv80_idio140_eq_1800_fade_short`` (``NOOV n=144 +23.13 WF5 5/5 P0=0.9908``).
    - Iter 62 zero-drop sizing: ``disp17 >= 1.50 -> 1.4x (+0.05 conf), else 0.6x (-0.04 conf)``:
      ``n=173(56/117) base=+21.42 -> w=+33.61 (d=+12.19, hi=+61.8/lo=+2.1, P_cl=0.9986, WF3=3/3,``
      ``3/3 yrs+, TTL=+4.81, d10=+11.54, h120 d=+10.00 P=0.963 WF3=3/3, 5/6 strict plateau [1.2..1.7],``
      ``CH Acc=92.9% corr=+0.7518).``
    - CH 5m->1h parity: ``n=1054 corr=+0.7959 Acc=81.6% Prec=72.1% Rec=76.8%``.
    - Caveat: ``h60`` too early (``+6.95``), ``c2x=+7.4`` on ``h100``. Strictly SHADOW 0/5.
    """
    ready_cur: list[tuple[str, TradeBar5m, float, float | None]] = []
    hist_r10_17_by_day: dict[str, list[float]] = {}
    cur_r10_17_list: list[float] = []
    day_msk: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1020 <= cur_end_m <= 1025):
            continue
        cur_d = msk.strftime("%Y-%m-%d")
        if day_msk is None:
            day_msk = cur_d
        elif cur_d != day_msk:
            continue

        prev_hrs: dict[str, dict[int, float]] = {}
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_1000: TradeBar5m | None = None
        anchor_1400: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            bd = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if bd < cur_d:
                for hr in range(10, 19):
                    if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                        prev_hrs.setdefault(bd, {})[hr] = float(b.close)
                continue
            if bd != cur_d:
                continue
            if 590 <= b_end_m <= 615:
                anchor_1000 = b
            if 830 <= b_end_m <= 845:
                anchor_1400 = b
            if 1020 <= b_end_m <= 1025:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts

        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_1400 is None or anchor_1400.close <= 0.0:
            continue
        r14_17 = (cur.close / anchor_1400.close - 1.0) * 10_000.0
        if not math.isfinite(r14_17):
            continue
        if anchor_1000 is not None and anchor_1000.close > 0.0:
            r10_17 = (cur.close / anchor_1000.close - 1.0) * 10_000.0
            if math.isfinite(r10_17):
                cur_r10_17_list.append(r10_17)
        rv_hist: list[float] = []
        for bd in sorted(prev_hrs):
            hm = prev_hrs[bd]
            if 10 in hm and 17 in hm and hm[10] > 0.0:
                hist_r10_17_by_day.setdefault(bd, []).append((hm[17] / hm[10] - 1.0) * 10_000.0)
            pts = [hm[hr] for hr in sorted(hm) if hm[hr] > 0.0]
            if len(pts) >= 6:
                lrs = [math.log(pts[i] / pts[i - 1]) for i in range(1, len(pts))]
                rv_hist.append(sum(x * x for x in lrs))
        rv_rk20: float | None = None
        if len(rv_hist) >= 20:
            last_rv = rv_hist[-1]
            rv_rk20 = sum(1 for v in rv_hist[-20:] if v <= last_rv) / 20.0
        ready_cur.append((inst_u, cur, r14_17, rv_rk20))

    if day_msk is None or len(ready_cur) < min_basket_size:
        return []
    disp17: float | None = None
    if len(cur_r10_17_list) >= min_basket_size:
        prior_sds = [
            statistics.pstdev(hist_r10_17_by_day[bd])
            for bd in sorted(hist_r10_17_by_day)
            if len(hist_r10_17_by_day[bd]) >= min_basket_size
        ]
        if len(prior_sds) >= 20:
            med_sd = statistics.median(prior_sds[-20:])
            if med_sd > 1e-12:
                disp17 = statistics.pstdev(cur_r10_17_list) / med_sd
    ew_r14_17 = sum(row[2] for row in ready_cur) / len(ready_cur)
    if disp17 is not None and math.isfinite(disp17):
        if disp17 >= 1.50:
            disp_tag = f", disp17={disp17:.2f}≥1.50 (size=1.4x)"
            conf_delta = 0.05
        else:
            disp_tag = f", disp17={disp17:.2f}<1.50 (size=0.6x)"
            conf_delta = -0.04
    else:
        disp_tag = ""
        conf_delta = 0.0
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, r14_17, rv_rk20 in ready_cur:
        if rv_rk20 is None or not math.isfinite(rv_rk20) or rv_rk20 < min_rv_rank20:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        idio_bps = r14_17 - ew_r14_17
        if not math.isfinite(idio_bps) or not (min_idio_bps <= idio_bps <= max_idio_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            max(
                0.55,
                min(
                    0.92,
                    0.64
                    + 0.14 * min((idio_bps - min_idio_bps) / 160.0, 1.0)
                    + 0.10 * min((rv_rk20 - min_rv_rank20) / max(1.0 - min_rv_rank20, 0.01), 1.0)
                    + conf_delta,
                ),
            ),
            4,
        )
        candidates.append(
            (
                idio_bps,
                AlphaLabDetection(
                    signal_type="rvrk70_idio120_eq_1700_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.990, 6),
                    stop_price=round(cur.close * 1.008, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Откат идио-ралли CORE-25 17:00 МСК при повышенной волатильности "
                        f"(RV-rank20={rv_rk20:.2f}≥{min_rv_rank20:.2f}, idio={idio_bps:+.0f} б.п., "
                        f"EW={ew_r14_17:+.0f} б.п.{disp_tag}, 0 весов/дат) — возврат вниз (шорт, 100–120м, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_rsk60_brbm_1600_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 35.0,
    max_abs_pre_bps: float = 500.0,
    min_signed_rsk: float = 0.60,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+④+⑦ BR/BM 16:00 MSK counter-skew 1h move fade.

    Fades a 1h move ``15:00->16:00 MSK`` in ``[35, 500] bps`` when it runs opposite to the
    day's realized skewness ``rsk_am(10:00->16:00 MSK, 10m resampled)`` (``rsk_am * sgn <= -0.60``).
    Hold ``120m -> 18:00 MSK`` (zero clearing).

    Validated on full 2024-2026 BR/BM real 1m MOEX ISS (11.5 bps cost, Iter 62):
    - ``n=47 (36d) ALL +29.73 med +33.8 TR +28.34 OOS +31.77 WR 68.4% PF 2.67 t=+2.53 WF5 5/5``
      ``D=0.21 c2x +18.2 EXJ +29.2 dr2 +21.3 dr3 +16.3 lodo +25.4 loto +28.0``
      ``DAY +32.49 (P0=0.9942, P12=0.9340) 3/3 yrs+ (+11.6/+34.2/+33.2) TTL(6) +11.4``
      ``BM +28.03(20) / BR +30.99(27) EX_MAC +22.25(38); L +67.4(12, 4/5) / S +16.8(35, 5/5).``
    - Delays: ``d+1..20m: +18.9/+19.9/+14.0/+20.8/+15.4``.
    - Overlap vs 15:20 ``3/47 (6.4%)``, vs Wed 16:20 ``0/47 (0.0%)`` -> ``NOOV n=44 +30.74``
      ``OOS +34.29 WR 72.2% WF5 5/5 P0=0.9970 P12=0.9616 3/3 yrs+ (+23.0/+34.2/+31.5).``
    - Placebo ``rsk_d >= +0.40``: ``-20.75 (t=-2.38, WF5 1/5, P0=0.0262)`` (+50.5 bp spread).
    - CH 5m->10m parity: ``n=61 corr=+0.8001 (>=0.60 Acc=85.2%, <=-0.60 Acc=80.3%).``
    - Caveat: ``h60`` flat (+2.1 bp), requires 120m hold. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 5:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1500: TradeBar5m | None = None
        b10: dict[int, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 965:
                b10[((b_end_m + 9) // 10) * 10] = float(b.close)
            if 890 <= b_end_m <= 905:
                bar_1500 = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1500 is None or bar_1500.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1500.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        pts = [b10[k] for k in sorted(b10) if b10[k] > 0.0]
        if len(pts) < 4:
            continue
        lrs = [math.log(pts[i] / pts[i - 1]) for i in range(1, len(pts))]
        rv = sum(x * x for x in lrs)
        if rv <= 1e-12:
            continue
        rsk_am = (math.sqrt(len(lrs)) * sum(x * x * x for x in lrs)) / (rv**1.5)
        sgn = 1.0 if pre_bps > 0.0 else -1.0
        if not math.isfinite(rsk_am) or rsk_am * sgn > -min_signed_rsk:
            continue
        is_long = pre_bps < 0.0
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.66
            + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)
            + 0.10 * min((abs(rsk_am) - min_signed_rsk) / 1.0, 1.0),
        )
        # Iter 66 zero-drop sizing: pullback_d (10:00->16:00 10m) <= 0.50 -> 1.4x (+0.05), else 0.6x (-0.04).
        # 29/18 Δ=+10.74 P_cl=0.9976 d10=+13.94 EXJ=+10.87 EXM=+9.64 LODO=+8.97 TTL=+3.6(6)
        # WF3=[3.12,20.29,10.5] 3/3 yrs+ corr=+0.069 4/4 plateau 0.30..0.60; CH n=61 corr=+0.8211 Acc=86.9%/88.5%.
        hi_p, lo_p = max(pts), min(pts)
        if hi_p > lo_p:
            pullback_d = ((hi_p - pts[-1]) if sgn > 0.0 else (pts[-1] - lo_p)) / (hi_p - lo_p)
            if pullback_d <= 0.50:
                conf = round(min(0.95, base_conf + 0.05), 4)
                size_tag = f", pullback_d={pullback_d:.2f}≤0.50 (size=1.4x)"
            else:
                conf = round(max(0.30, base_conf - 0.04), 4)
                size_tag = f", pullback_d={pullback_d:.2f}>0.50 (size=0.6x)"
        else:
            conf = round(base_conf, 4)
            size_tag = ""
        detections.append(
            AlphaLabDetection(
                signal_type="rsk60_brbm_1600_fade_long" if is_long else "rsk60_brbm_1600_fade_short",
                ticker=ticker,
                direction="long" if is_long else "short",
                entry_price=cur.close,
                target_price=round(cur.close * (1.008 if is_long else 0.992), 6),
                stop_price=round(cur.close * (0.994 if is_long else 1.006), 6),
                confidence_score=conf,
                reason_ru=(
                    f"Откат нефти {root} 16:00 МСК против дневной асимметрии "
                    f"(rsk_am={rsk_am:+.2f}, 15→16={pre_bps:+.0f} б.п., rsk×sgn≤-{min_signed_rsk:.2f}"
                    f"{size_tag}, 0 весов/дат) — возврат {'вверх (лонг' if is_long else 'вниз (шорт'}, 120м до 18:00)"
                ),
            )
        )
    return detections


def evaluate_rngc45_mxri_1330_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 50.0,
    max_abs_pre_bps: float = 500.0,
    max_rng_comp: float = 0.45,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+④+⑦ MX/RI 13:30 MSK compressed-range 2h move fade.

    Fades a 2h move ``11:30->13:30 MSK`` in ``[50, 500] bps`` when today's morning log-range
    (``10:00..13:30``, 10m resampled) is still <= 45% of the prior session's full main-session
    log-range (``10:00..18:40``, 10m resampled). Hold ``120m -> 15:30 MSK``.

    Validated on full 3-year 2024-2026 MX/RI real 1m MOEX ISS (0 unfetched keys, 10.6 bps cost, Iter 62):
    - ``n=59 (46d) ALL +26.20 med +14.6 TR +16.68 OOS +40.07 WR 66.7% PF 6.89 t=+3.35 WF5 5/5``
      ``D=0.41 c2x +15.6 EXJ +28.0 dr2 +15.8 dr3 +13.5 lodo +19.0 loto +17.7``
      ``DAY +24.08 (P0=0.9990, P12=0.9348) 3/3 yrs+ (+13.2/+34.8/+21.8) TTL(6) +44.6``
      ``MX +17.74(22) / RI +31.23(37) EX_MAC +14.90(42).``
    - Clearing split (gross): ``13:30->14:00=+16.61``, ``14:05->15:30=+20.55`` (n=59).
    - Delays: ``d+1..20m: +22.1/+21.3/+21.9/+13.1/+9.3``.
    - Plateau: ``rc 0.35..0.60`` 6/6 ALL+; ``thr 35..60`` 4/4 ALL+ (WF5 4-5/5, 3/3 yrs+).
    - Overlap vs ``rv3_110_mxri_1230_fade_short``: ``13/59 (22.0%)`` -> ``NOOV n=46 +28.30``
      ``OOS +32.58 WR 63.2% WF5 5/5 P0=0.9988 P12=0.9474 3/3 yrs+ (+23.2/+38.2/+16.5).``
    - Placebo ``rngc>=0.80``: ``-9.42 (WF5 3/5, P0=0.1918)``; ``OOU_GDSV -3.98``, ``OOU_SiCR -21.72``.
    - Iter 63 zero-drop sizing: ``rsj_am_dir = sgn(r_11:30->13:30) * RSJ_10m(10:00..13:30) >= 0.25``
      -> ``1.4x`` (``+0.05`` conf), else ``0.6x`` (``-0.04`` conf): ``n=59 (21/38) base=+26.20 -> w=+38.05``
      ``(Δ=+11.86, P_cl=0.9990, hi=+63.0/lo=+5.8, WF3=[3.08, 17.79, 9.99], 3/3 yrs+ [+3.3/+16.2/+9.3],``
      ``d10Δ=+12.23, TTL=+4.4(6), MX:+74.2/RI:+47.7, 6/6 plateau 0.15..0.45, CH corr=+0.8371 Acc=91.2%/80.7%).``
    - CH 5m->10m parity: ``n=105 corr=+0.8478 Prec=80.6% Rec=89.3% Acc=91.4%.``
    - Caveat: ``NOOV D=0.57``, ``LONG`` 10m 2026 soft (-13.2); kept symmetric BOTH. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (810 <= cur_end_m <= 815):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1130: TradeBar5m | None = None
        b10_am: dict[int, float] = {}
        prev_b10_by_day: dict[str, dict[int, float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            bd = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if bd < day_msk:
                if 600 <= b_end_m <= 1125:
                    prev_b10_by_day.setdefault(bd, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
                continue
            if bd != day_msk:
                continue
            if 600 <= b_end_m <= 815:
                b10_am[((b_end_m + 9) // 10) * 10] = float(b.close)
            if 680 <= b_end_m <= 695:
                bar_1130 = b
            if 810 <= b_end_m <= 815:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1130 is None or bar_1130.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1130.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        pts_am = [b10_am[k] for k in sorted(b10_am) if b10_am[k] > 0.0]
        if len(pts_am) < 4 or not prev_b10_by_day:
            continue
        last_prev = max(prev_b10_by_day)
        pts_prev = [prev_b10_by_day[last_prev][k] for k in sorted(prev_b10_by_day[last_prev]) if prev_b10_by_day[last_prev][k] > 0.0]
        if len(pts_prev) < 20:
            continue
        hi_p, lo_p = max(pts_prev), min(pts_prev)
        hi_a, lo_a = max(pts_am), min(pts_am)
        if not (hi_p > lo_p > 0.0 and hi_a >= lo_a > 0.0):
            continue
        prev_rng = math.log(hi_p / lo_p)
        if prev_rng <= 1e-12:
            continue
        rng_comp = math.log(hi_a / lo_a) / prev_rng
        if not math.isfinite(rng_comp) or rng_comp > max_rng_comp:
            continue
        is_long = pre_bps < 0.0
        sgn_pre = 1.0 if pre_bps > 0.0 else -1.0
        rsj_tag = ""
        conf_delta = 0.0
        if len(pts_am) >= 4:
            lrs_am = [math.log(pts_am[i] / pts_am[i - 1]) for i in range(1, len(pts_am))]
            rv_am = sum(x * x for x in lrs_am)
            if rv_am > 1e-12:
                rpos_am = sum(x * x for x in lrs_am if x > 0.0)
                rneg_am = sum(x * x for x in lrs_am if x < 0.0)
                rsj_am_dir = sgn_pre * ((rpos_am - rneg_am) / rv_am)
                if math.isfinite(rsj_am_dir):
                    if rsj_am_dir >= 0.25:
                        rsj_tag = f", rsj_d={rsj_am_dir:+.2f}≥0.25 (size=1.4x)"
                        conf_delta = 0.05
                    else:
                        rsj_tag = f", rsj_d={rsj_am_dir:+.2f}<0.25 (size=0.6x)"
                        conf_delta = -0.04
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            max(
                0.55,
                min(
                    0.92,
                    0.64
                    + 0.12 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)
                    + 0.10 * min((max_rng_comp - rng_comp) / max_rng_comp, 1.0)
                    + conf_delta,
                ),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="rngc45_mxri_1330_fade_long" if is_long else "rngc45_mxri_1330_fade_short",
                ticker=ticker,
                direction="long" if is_long else "short",
                entry_price=cur.close,
                target_price=round(cur.close * (1.008 if is_long else 0.992), 6),
                stop_price=round(cur.close * (0.994 if is_long else 1.006), 6),
                confidence_score=conf,
                reason_ru=(
                    f"Откат {root} 13:30 МСК при сжатом диапазоне "
                    f"(rng_comp={rng_comp:.2f}≤{max_rng_comp:.2f}, 11:30→13:30={pre_bps:+.0f} б.п."
                    f"{rsj_tag}, 0 весов/дат) — возврат {'вверх (лонг' if is_long else 'вниз (шорт'}, 120м до 15:30)"
                ),
            )
        )
    return detections


def evaluate_per18_idio120_eq_1600_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_prev_er: float = 0.18,
    min_idio_bps: float = 120.0,
    max_idio_bps: float = 600.0,
    min_basket_size: int = 12,
    min_prev_hours: int = 6,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+②+③+④ CORE-25 16:00 MSK prev-day ER<=0.18 idio rally fade short.

    Pure ``TradeBar5m.close`` only (0 weights, 0 OLS beta, 0 dates, CAP-2/day by ``r_i - r_EW``).
    When the prior weekday's hourly Kaufman Efficiency Ratio (``10:00..18:00 MSK``) is <= 0.18
    (choppy prior session) and an equity posts an afternoon idiosyncratic surge
    ``+120 <= r_i - r_EW(14:00->16:00 MSK) <= +600 bps``, fades SHORT over ``120m`` (``-> 18:00 MSK``).

    Validated on FULL 3-year (2024-2026) CORE-20 MOEX ISS 1h & strict real 1m (miss_1m=0, Iter 63):
    - Real 1m (``n=62, 57d, 14 bps cost``): ``ALL +27.90 med +17.3 TR +20.15 OOS +39.37 WR 56.0% PF 2.66``
      ``t=+2.35 WF5 5/5 D=0.23 c2x +13.9 EXJ +24.0 dr2 +18.1 dr3 +14.7 lodo +22.3 loto +23.4``
      ``DAY +28.03 (P0=0.9884, P12=0.8974) 3/3 yrs+ (+9.5/+26.9/+38.5) TTL(13) +29.8``
      ``breadth=12/17 EX_MAC +19.58(47).``
    - 1h (``n=62, 57d``): ``ALL +29.96 TR +23.12 OOS +40.08 WF5 5/5 3/3 yrs+ (+12.9/+29.0/+39.8) TTL(13) +25.2.``
    - Delays (1m): ``d+1..20m: +26.9/+27.6/+29.7/+27.8/+24.9``.
    - Plateau (10/10 ALL+ & 3/3 yrs+): ``per<=0.14..0.25`` (all ``WF5=5/5``) x ``thr 90..160``.
    - Orthogonal vs ``idio_rngcl135_eq_1600_fade_short``: ``11/62 (17.7%)`` overlap -> ``NOOV n=51 (46d)``
      ``ALL +23.94 OOS +38.33 WR 57.1% PF 2.72 WF5 5/5 P0=0.9532 TTL(10) +20.3``.
    - Orthogonal vs ``disp85_idio120_eq_1400``: ``1/62 (1.6%)`` overlap -> ``ALL +29.06 WF5 5/5 P0=0.9912``.
    - Controls: ``PL per>=0.35 -16.8 (WF5=1/5)``, ``PL no_per -4.7 (WF5=2/5)``, ``CTRL LONG -15.9 (OOS -96.0)``.
    - Iter 64 zero-drop sizing: ``er_am_16(10:00..16:00 1h) <= 0.50 -> 1.4x (+0.05 conf), else 0.6x (-0.04 conf)``:
      ``n=62(28/34) base=+27.90 -> w=+47.41 (d=+19.51, hi=+79.8/lo=-14.9, P_cl=1.0000,``
      ``WF3=[+19.71,+11.19,+28.72] 3/3, 3/3 yrs+ [+18.3/+16.3/+23.3], d10=+12.96, EXJ=+19.19,``
      ``EXM=+24.89, LODO_min=+17.38, TTL=+117.9(5/8), 7/7 plateau [0.40..0.80],``
      ``corr(er_am, prev_er)=-0.030, CH n=1259 corr=+0.8301 Prec=92.5% Rec=86.1% Acc=87.5%).``
    - CH 5m->1h parity: ``n=1228 corr=+0.8926 Prec=79.8% Rec=76.3% Acc=89.5%.``
      Strictly SHADOW 0/5 under the live prospective guard.
    """
    ready_cur: list[tuple[str, TradeBar5m, float, float | None, float | None]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_hours + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1400: TradeBar5m | None = None
        prev_hrs_by_day: dict[str, dict[int, float]] = {}
        cur_hrs: dict[int, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                for hr in range(10, 17):
                    if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                        cur_hrs[hr] = float(b.close)
                if 830 <= b_end_m <= 845:
                    bar_1400 = b
                if 960 <= b_end_m <= 965:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk:
                for hr in range(10, 19):
                    if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                        prev_hrs_by_day.setdefault(d_iso, {})[hr] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1400 is None or bar_1400.close <= 0.0:
            continue
        r14_16 = (cur.close / bar_1400.close - 1.0) * 10_000.0
        if not math.isfinite(r14_16):
            continue
        prev_er: float | None = None
        if prev_hrs_by_day:
            last_prev = max(prev_hrs_by_day)
            hmap = prev_hrs_by_day[last_prev]
            pts = [hmap[hr] for hr in sorted(hmap) if 10 <= hr <= 18 and hmap[hr] > 0.0]
            if len(pts) >= min_prev_hours:
                path_abs = sum(abs(pts[i] - pts[i - 1]) for i in range(1, len(pts)))
                if path_abs > 1e-12:
                    prev_er = abs(pts[-1] - pts[0]) / path_abs
        er_am_16: float | None = None
        cpts = [cur_hrs[hr] for hr in sorted(cur_hrs) if 10 <= hr <= 16 and cur_hrs[hr] > 0.0]
        if len(cpts) >= 4:
            cpath = sum(abs(cpts[i] - cpts[i - 1]) for i in range(1, len(cpts)))
            if cpath > 1e-12:
                er_am_16 = abs(cpts[-1] - cpts[0]) / cpath
        ready_cur.append((inst_u, cur, r14_16, prev_er, er_am_16))

    if len(ready_cur) < min_basket_size:
        return []
    ew_r14_16 = sum(row[2] for row in ready_cur) / len(ready_cur)
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, r14_16, prev_er, er_am_16 in ready_cur:
        if prev_er is None or not math.isfinite(prev_er) or prev_er > max_prev_er:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        idio_bps = r14_16 - ew_r14_16
        if not math.isfinite(idio_bps) or not (min_idio_bps <= idio_bps <= max_idio_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        if er_am_16 is not None and math.isfinite(er_am_16):
            if er_am_16 <= 0.50:
                size_tag = f", er_am={er_am_16:.2f}≤0.50 (size=1.4x)"
                conf_delta = 0.05
            else:
                size_tag = f", er_am={er_am_16:.2f}>0.50 (size=0.6x)"
                conf_delta = -0.04
        else:
            size_tag = ""
            conf_delta = 0.0
        conf = round(
            max(
                0.55,
                min(
                    0.92,
                    0.66
                    + 0.14 * min((idio_bps - min_idio_bps) / 160.0, 1.0)
                    + 0.10 * min((max_prev_er - prev_er) / max(max_prev_er, 0.01), 1.0)
                    + conf_delta,
                ),
            ),
            4,
        )
        candidates.append(
            (
                idio_bps,
                AlphaLabDetection(
                    signal_type="per18_idio120_eq_1600_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.990, 6),
                    stop_price=round(cur.close * 1.008, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Откат идио-ралли CORE-25 16:00 МСК после бокового пред. дня "
                        f"(prev_ER={prev_er:.2f}≤{max_prev_er:.2f}, idio={idio_bps:+.0f} б.п., "
                        f"EW={ew_r14_16:+.0f} б.п.{size_tag}, 0 весов/дат) — возврат вниз (шорт, 120м до 18:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_brbm_1800_prng75_mom_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_pre_bps: float = 45.0,
    max_pre_bps: float = 500.0,
    max_prev_rng_cl: float = 0.75,
    min_hist_days: int = 20,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 64 zero-parameter Track ①+②+④+⑦ BR/BM 18:00 MSK quiet-prev-day momentum long.

    Buys front-month ``BR*_SPBFUT`` / ``BM*_SPBFUT`` at ``18:00..18:05 MSK`` when the
    ``16:00->18:00 MSK`` move is ``[+45, +500] bps`` and the prior weekday's intraday log range
    (``10:00..18:40 MSK``, 10m resampled) is compressed vs its trailing 20-day median
    (``prev_rng_cl <= 0.75``). Zero clearing exposure through ``18:40 MSK``.

    Validated on FULL 2024-2026 BR/BM real 1m MOEX ISS (11.5 bps cost, Iter 64):
    - ``h=30m (18:00->18:30, native phase6_audit)``: ``n=66 (48d) ALL +13.06 TR +12.89 OOS +13.30``
      ``WR 66.7% PF 2.21 t=+2.63 WF5 5/5 D=0.23 P0=0.9706 TTL(14) +11.4 BM +14.2/BR +12.3.``
    - ``h=40m (18:00->18:40, pre-clearing)``: ``n=66 (48d) ALL +21.49 med +16.2 TR +20.67 OOS +22.68``
      ``WR 63.0% PF 4.66 t=+4.18 WF5 5/5 D=0.20 c2x +10.0 EXJ +22.7 dr2 +15.8 dr3 +14.2``
      ``lodo +18.0 loto +21.1 DAY +18.52 (P0=0.9982, P12=0.8366) 3/3 yrs+ (+10.1/+16.0/+28.9)``
      ``TTL(14) +25.9 BM +21.1(27)/BR +21.7(39) EX_MAC +19.54(54); d+1..20m +22.4/+22.2/+21.5/+17.2/+14.0.``
    - ``h=120m (18:00->20:00)``: ``n=66 (48d) ALL +18.01 TR +20.50 OOS +14.41 WR 66.7% PF 1.38 WF5 4/5``
      ``D=0.16 3/3 yrs+`` (note: ``19:05->20:00=-5.67, TTL(14)=-9.0``).
    - Controls: ``NOOV vs rsk60_brbm_1600`` ``62/66 (93.9%)`` ``ALL +20.54 OOS +19.34 WF5 5/5 P0=0.9992``;
      bell ``15:00 -17.9 -> 16:00 +0.8 -> 17:00 -12.0 -> 18:00 +17.6 (5/5)``;
      ``PL prng>=1.10 -18.0 (0/5)``, ``MIRROR DN -7.9 (1/5)``, ``OOU MXRI/GDSV/SiCR -10.4..-15.1``;
      all 5 weekdays positive.
    - CH 5m->10m parity: ``n=22 corr=+0.6578 Prec=85.7% Rec=85.7% Acc=90.9%.``
    - Iter 65 zero-drop sizing: ``ret_3d_bp (close[d-1]/close[d-3]-1) <= 75.0 bps -> 1.4x (+0.05 conf),``
      ``else 0.6x (-0.04 conf)`` (fresh multi-day base, ``corr=+0.102`` vs ``prev_rng_cl``):
      ``h30 n=66(34/32) base=+13.06 -> w=+17.44 (d=+4.38, hi=+23.8/lo=+1.6, P_cl=0.9742, WF3=3/3,``
      ``3/3 yrs+ [+4.5/+5.4/+3.7], d10=+2.69, EXJ=+5.28, EXM=+5.03, LODO=+3.48, TTL=+41.3(7/7), rt=2/2;``
      ``5/5 plateau 0..100 bps); h40 base=+21.49 -> w=+24.62 (d=+3.12, P_cl=0.9152, WF3=3/3,``
      ``3/3 yrs+ [+1.7/+1.7/+5.3], TTL=+18.9(7/7), rt=2/2);``
      ``CH 5m parity: n=56 corr=+0.7152 Prec=97.0% Rec=86.5% Acc=89.3%.``
      Strictly SHADOW 0/5 under the live prospective guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 6:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1080 <= cur_end_m <= 1085):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1600: TradeBar5m | None = None
        prev_b10_by_day: dict[str, dict[int, float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if 950 <= b_end_m <= 965:
                    bar_1600 = b
                if 1080 <= b_end_m <= 1085:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk and 600 <= b_end_m <= 1125:
                prev_b10_by_day.setdefault(d_iso, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1600 is None or bar_1600.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1600.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_pre_bps <= pre_bps <= max_pre_bps):
            continue
        rng_hist: list[float] = []
        close_hist: list[float] = []
        for d_iso in sorted(prev_b10_by_day):
            d_map = prev_b10_by_day[d_iso]
            pts = [v for v in d_map.values() if v > 0.0]
            if len(pts) < 12:
                continue
            hi, lo = max(pts), min(pts)
            if hi > lo > 0.0:
                rng_hist.append(math.log(hi / lo))
            close_hist.append(d_map[max(d_map)])
        if len(rng_hist) < min_hist_days:
            continue
        med_rng = statistics.median(rng_hist[-min_hist_days:])
        if med_rng <= 1e-12:
            continue
        prev_rng_cl = rng_hist[-1] / med_rng
        if not math.isfinite(prev_rng_cl) or prev_rng_cl > max_prev_rng_cl:
            continue
        ret_3d_bp: float | None = None
        if len(close_hist) >= 3 and close_hist[-3] > 0.0:
            r3_val = (close_hist[-1] / close_hist[-3] - 1.0) * 10_000.0
            if math.isfinite(r3_val):
                ret_3d_bp = r3_val
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.66
            + 0.14 * min((pre_bps - min_pre_bps) / 100.0, 1.0)
            + 0.10 * min((max_prev_rng_cl - prev_rng_cl) / max(max_prev_rng_cl, 0.01), 1.0),
        )
        if ret_3d_bp is not None:
            if ret_3d_bp <= 75.0:
                conf = round(min(0.95, base_conf + 0.05), 4)
                size_tag = f", ret_3d={ret_3d_bp:+.0f}бп≤75 (size=1.4x)"
            else:
                conf = round(max(0.30, base_conf - 0.04), 4)
                size_tag = f", ret_3d={ret_3d_bp:+.0f}бп>75 (size=0.6x)"
        else:
            conf = round(base_conf, 4)
            size_tag = ""
        detections.append(
            AlphaLabDetection(
                signal_type="brbm_1800_prng75_mom_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.006, 6),
                stop_price=round(cur.close * 0.995, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Импульс нефти {root} 18:00 МСК после узкого пред. дня "
                    f"(prev_rng_cl={prev_rng_cl:.2f}≤{max_prev_rng_cl:.2f}, 16→18={pre_bps:+.0f} б.п."
                    f"{size_tag}, 0 весов/дат) — продолжение вверх (лонг, 30–40м до 18:30/18:40 без клиринга)"
                ),
            )
        )
    return detections


def evaluate_pclv20_idio150_eq_1700_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_prev_clv: float = 0.20,
    min_abs_idio_bps: float = 150.0,
    max_abs_idio_bps: float = 600.0,
    min_basket_size: int = 12,
    min_prev_hours: int = 6,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 64 zero-parameter Track ①+②+③+④ CORE-25 17:00 MSK prev-CLV<=0.20 idio dip fade long.

    Mirrors ``pclv80_idio140_eq_1800_fade_short`` on the long side: buys the top-2 idiosyncratic
    laggards (``-600 <= r_i - r_EW(12:00->17:00 MSK) <= -150 bps``) at ``17:00..17:05 MSK`` when
    the stock closed in the bottom 20% of its prior session's hourly-close range (``prev_clv <= 0.20``).

    Validated on FULL 2024-2026 CORE-20 MOEX ISS 1h & strict real 1m (miss_1m=0, Iter 64):
    - Real 1m ``h=180m (17:00->20:00, 14 bps cost)``: ``n=145 (118d) ALL +23.05 med +10.3 TR +15.66``
      ``OOS +34.12 WR 55.2% PF 2.67 t=+2.87 WF5 4/5 D=0.24 c2x +9.0 EXJ +14.4 dr2 +15.0 dr3 +13.3``
      ``lodo +18.0 loto +19.6 DAY +21.21 (P0=0.9984, P12=0.8814) 3/3 yrs+ (+14.1/+19.6/+30.8)``
      ``TTL(16) +12.0 breadth=16/19+ EX_MAC +25.26(116); d+1..20m +23.5/+22.2/+19.4/+18.1/+16.7.``
    - Session split (gross, n=145): ``17:00->18:40=+17.61 | 18:40->19:05=+7.09 | 19:05->20:00=+12.42``.
    - Native ``h=120m (19:00)``: ``n=68 ALL +19.29 OOS +51.83 WR 67.9%`` (caveat: ``TR=-3.50``);
      ``h=100m (18:40)``: ``+3.61``.
    - Controls: ``lk=1200 pclv<=0.15..0.30`` ``4/4 ALL+ & 3/3 yrs+`` (``WF5=4..5/5``), ``t=100..200``
      ``6/6 ALL+ & 3/3 yrs+``; ``PL pclv>=0.50 -18.98 (WF5=0/5)``, ``PL pclv>=0.80 -24.77 (0/5)``
      (``+42.0 bp`` spread); all 5 weekdays positive; ``98.6%`` orthogonal vs all 4 active EQ
      detectors (``rvrk70_1700=0, pclv80_1800=0, per18_1600=0, disp85_1400=2``).
    - CH 5m->1h parity: ``n=1228 corr=+0.9425 Acc=92.6%.``
    - Iter 65 zero-drop sizing: ``rsk_am_17 (10:00..17:00 1h realized skew) >= -1.60 -> 1.4x (+0.05 conf),``
      ``else 0.6x (-0.04 conf)`` (orthogonal ``corr=-0.065`` vs ``prev_clv``, gold-standard CH parity):
      ``h180 n=148(107/41) base=+24.08 -> w=+29.32 (d=+5.24, hi=+34.8/lo=-3.8, P_cl=0.9896, WF3=3/3,``
      ``3/3 yrs+ [+3.4/+2.7/+9.3], d10=+4.63, EXJ=+4.80, EXM=+7.39, LODO=+3.96, TTL=+17.5(8/9), rt=12/16);``
      ``h120 n=70(47/23) base=+19.80 -> w=+28.26 (d=+8.46, P_cl=0.9960, WF3=3/3, TTL=+30.4(8/9), rt=9/9);``
      ``CH 5m->1h parity: n=1276 corr=+0.9435 Prec=95.8% Rec=96.1% Acc=92.9%.``
      Strictly SHADOW 0/5 under the live prospective guard.
    """
    ready_cur: list[tuple[str, TradeBar5m, float, float | None, float | None]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_hours + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1020 <= cur_end_m <= 1025):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1200: TradeBar5m | None = None
        prev_hrs_by_day: dict[str, dict[int, float]] = {}
        cur_hrs: dict[int, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                for hr in range(10, 18):
                    if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                        cur_hrs[hr] = float(b.close)
                if 710 <= b_end_m <= 725:
                    bar_1200 = b
                if 1020 <= b_end_m <= 1025:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk:
                for hr in range(10, 19):
                    if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                        prev_hrs_by_day.setdefault(d_iso, {})[hr] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1200 is None or bar_1200.close <= 0.0:
            continue
        r12_17 = (cur.close / bar_1200.close - 1.0) * 10_000.0
        if not math.isfinite(r12_17):
            continue
        prev_clv: float | None = None
        if prev_hrs_by_day:
            last_prev = max(prev_hrs_by_day)
            pts = [prev_hrs_by_day[last_prev][hr] for hr in sorted(prev_hrs_by_day[last_prev]) if 10 <= hr <= 18]
            if len(pts) >= min_prev_hours:
                hi, lo = max(pts), min(pts)
                if hi - lo > 1e-12:
                    prev_clv = (pts[-1] - lo) / (hi - lo)
        rsk_am_17: float | None = None
        cpts = [cur_hrs[hr] for hr in sorted(cur_hrs) if 10 <= hr <= 17 and cur_hrs[hr] > 0.0]
        if len(cpts) >= 4:
            lrs = [math.log(cpts[i] / cpts[i - 1]) for i in range(1, len(cpts))]
            rv = sum(x * x for x in lrs)
            if rv > 1e-12:
                r3 = sum(x * x * x for x in lrs)
                rsk_val = (math.sqrt(len(lrs)) * r3) / (rv ** 1.5)
                if math.isfinite(rsk_val):
                    rsk_am_17 = rsk_val
        ready_cur.append((inst_u, cur, r12_17, prev_clv, rsk_am_17))

    if len(ready_cur) < min_basket_size:
        return []
    ew_r12_17 = sum(row[2] for row in ready_cur) / len(ready_cur)
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, r12_17, prev_clv, rsk_am_17 in ready_cur:
        if prev_clv is None or not math.isfinite(prev_clv) or prev_clv > max_prev_clv:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        idio_bps = r12_17 - ew_r12_17
        if not math.isfinite(idio_bps) or not (-max_abs_idio_bps <= idio_bps <= -min_abs_idio_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.66
            + 0.14 * min((abs(idio_bps) - min_abs_idio_bps) / 160.0, 1.0)
            + 0.10 * min((max_prev_clv - prev_clv) / max(max_prev_clv, 0.01), 1.0),
        )
        if rsk_am_17 is not None:
            if rsk_am_17 >= -1.60:
                conf = round(min(0.95, base_conf + 0.05), 4)
                size_tag = f", rsk_am={rsk_am_17:+.2f}≥-1.60 (size=1.4x)"
            else:
                conf = round(max(0.30, base_conf - 0.04), 4)
                size_tag = f", rsk_am={rsk_am_17:+.2f}<-1.60 (size=0.6x)"
        else:
            conf = round(base_conf, 4)
            size_tag = ""
        candidates.append(
            (
                abs(idio_bps),
                AlphaLabDetection(
                    signal_type="pclv20_idio150_eq_1700_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.010, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Выкуп идио-пролива CORE-25 17:00 МСК после слабого закрытия пред. сессии "
                        f"(prev_CLV={prev_clv:.2f}≤{max_prev_clv:.2f}, idio={idio_bps:+.0f} б.п., "
                        f"EW={ew_r12_17:+.0f} б.п.{size_tag}, 0 весов/дат) — возврат вверх (лонг, 120–180м до 19:00/20:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_amih130_idio150_eq_1800_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_amihud_ratio: float = 1.30,
    min_abs_idio_bps: float = 150.0,
    max_abs_idio_bps: float = 600.0,
    min_basket_size: int = 12,
    min_hist_days: int = 20,
    min_prev_hours: int = 6,
    min_cur_hours: int = 7,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 65 zero-parameter Track ①+②+③+④+⑥ CORE-25 18:00 MSK Amihud illiquidity dip fade long.

    Buys the top-2 idiosyncratic laggards (``-600 <= r_i - r_EW(16:00->18:00 MSK) <= -150 bps``)
    at ``18:00..18:05 MSK`` when the stock's split-invariant intraday ruble Amihud (2002)
    illiquidity ratio ``(|log(c_18/c_10)| / sum_pv_10_18) / med20_prev`` is elevated (``>= 1.30x``),
    capturing price-concession reversal into the evening session. Requires ``>= 7`` distinct
    hourly buckets today to prevent partial-outage false spikes.

    Validated on FULL 2024-2026 CORE-20 MOEX ISS 1h & strict real 1m (miss_1m=0, Iter 65):
    - Real 1m ``h=120m (18:00->20:00, 14 bps cost)``: ``n=56 (50d) ALL +28.21 med +33.8 TR +25.39``
      ``OOS +32.27 WR 73.9% PF 2.07 t=+1.77 WF5 4/5 D=0.16 c2x +14.2 EXJ +32.7 dr2 +20.7 dr3 +17.0``
      ``lodo +24.2 loto +20.4 DAY +22.97 (P0=0.9016, P12=0.7500) 3/3 yrs+ (+19.0/+33.5/+31.6)``
      ``TTL(3) +33.4 breadth=13/16+ EX_MAC +35.65(39, WF5=5/5); d+1..20m +27.5/+22.9/+27.0/+25.8.``
    - Session split (gross): ``18:00->18:40=+12.9 | 18:40->19:05=+13.4 | 19:05->20:00=+15.8``.
    - Orthogonal vs ALL 5 active EQ detectors (``pclv20_1700=15, disp85_1400=0, per18_1600=0,``
      ``rvrk70_1700=0, pclv80_1800=0``): ``NOOV n=41 ALL +36.36 TR +21.03 OOS +58.00 WR 76.5% WF5 5/5``.
    - Controls: ``6/6`` strict 1m plateau ``1.10..1.60`` (``+21.9..+35.4, WF5=4/5, 3/3 yrs+``);
      ``PL amih_qty<=0.70 -28.52 (OOS -71.66, WR 0.0%, WF5=1/5)``; ``NO_AMIH +8.02 (OOS +3.99)``;
      ``MIRROR S +10.44 (OOS +5.73)``; bell ``16:00 -14.2 -> 17:00 -5.3 -> 18:00 +26.6 (4/5)``.
    - CH 5m->1h parity: ``n=1037 corr=+0.6533 (winsor[0,5]=+0.7674) Prec=72.9% Rec=87.5% Acc=83.0%.``
      Strictly SHADOW 0/5 under the live prospective guard.
    """
    ready_cur: list[tuple[str, TradeBar5m, float, float | None, float | None]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_cur_hours + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1080 <= cur_end_m <= 1085):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1600: TradeBar5m | None = None
        cur_hrs: dict[int, float] = {}
        cur_pv = 0.0
        prev_hrs_by_day: dict[str, dict[int, float]] = {}
        prev_pv_by_day: dict[str, float] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            pv_b = b.sum_pv if (math.isfinite(b.sum_pv) and b.sum_pv > 0.0) else (b.close * b.sum_qty)
            if d_iso == day_msk:
                if 600 <= b_end_m <= 1085 and pv_b > 0.0:
                    cur_pv += float(pv_b)
                    cur_hrs[min(18, max(10, (b_end_m + 59) // 60))] = float(b.close)
                if 950 <= b_end_m <= 965:
                    bar_1600 = b
                if 1080 <= b_end_m <= 1085:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk and 600 <= b_end_m <= 1085 and pv_b > 0.0:
                prev_pv_by_day[d_iso] = prev_pv_by_day.get(d_iso, 0.0) + float(pv_b)
                prev_hrs_by_day.setdefault(d_iso, {})[min(18, max(10, (b_end_m + 59) // 60))] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1600 is None or bar_1600.close <= 0.0:
            continue
        r16_18 = (cur.close / bar_1600.close - 1.0) * 10_000.0
        if not math.isfinite(r16_18):
            continue
        r10_16: float | None = None
        if cur_hrs:
            c10 = cur_hrs[min(cur_hrs)]
            if c10 > 0.0:
                r1016_val = (bar_1600.close / c10 - 1.0) * 10_000.0
                if math.isfinite(r1016_val):
                    r10_16 = r1016_val
        amih_ratio: float | None = None
        if len(cur_hrs) >= min_cur_hours and cur_pv > 0.0:
            am_hist: list[float] = []
            for d_iso in sorted(prev_hrs_by_day):
                d_hrs = prev_hrs_by_day[d_iso]
                d_pv = prev_pv_by_day.get(d_iso, 0.0)
                if len(d_hrs) >= min_prev_hours and d_pv > 0.0:
                    hs_d = sorted(d_hrs)
                    c0_d, c1_d = d_hrs[hs_d[0]], d_hrs[hs_d[-1]]
                    if c0_d > 0.0 and c1_d > 0.0:
                        am_hist.append(abs(math.log(c1_d / c0_d)) / d_pv)
            if len(am_hist) >= min_hist_days:
                med_am = statistics.median(am_hist[-min_hist_days:])
                c0_cur = cur_hrs[min(cur_hrs)]
                if med_am > 1e-24 and c0_cur > 0.0 and cur.close > 0.0:
                    val = (abs(math.log(cur.close / c0_cur)) / cur_pv) / med_am
                    if math.isfinite(val):
                        amih_ratio = val
        ready_cur.append((inst_u, cur, r16_18, amih_ratio, r10_16))

    if len(ready_cur) < min_basket_size:
        return []
    ew_r16_18 = sum(row[2] for row in ready_cur) / len(ready_cur)
    r10_16_vals = [row[4] for row in ready_cur if row[4] is not None]
    ew_r10_16 = (sum(r10_16_vals) / len(r10_16_vals)) if len(r10_16_vals) >= min_basket_size else None
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, r16_18, amih_ratio, r10_16 in ready_cur:
        if amih_ratio is None or not math.isfinite(amih_ratio) or amih_ratio < min_amihud_ratio:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        idio_bps = r16_18 - ew_r16_18
        if not math.isfinite(idio_bps) or not (-max_abs_idio_bps <= idio_bps <= -min_abs_idio_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.66
            + 0.14 * min((abs(idio_bps) - min_abs_idio_bps) / 160.0, 1.0)
            + 0.10 * min((amih_ratio - min_amihud_ratio) / 1.0, 1.0),
        )
        # Iter 66 zero-drop sizing: idio_10_16 = r_i(10->16) - EW(10->16) <= +25.0 bps -> 1.4x (+0.05), else 0.6x (-0.04).
        # 42/14 Δ=+11.42 P_cl=0.9788 d10=+9.24 EXJ=+7.25 EXM=+9.43 LODO=+6.38 TTL=+11.2(3)
        # WF3=[17.55,2.96,15.28] 3/3 yrs+ corr=+0.093 7/7 plateau; CH n=1071 corr=+0.9809 Prec=96.0% Rec=95.9% Acc=94.9%.
        if r10_16 is not None and ew_r10_16 is not None:
            idio_10_16 = r10_16 - ew_r10_16
            if idio_10_16 <= 25.0:
                conf = round(min(0.95, base_conf + 0.05), 4)
                size_tag = f", idio10→16={idio_10_16:+.0f}бп≤25 (size=1.4x)"
            else:
                conf = round(max(0.30, base_conf - 0.04), 4)
                size_tag = f", idio10→16={idio_10_16:+.0f}бп>25 (size=0.6x)"
        else:
            conf = round(base_conf, 4)
            size_tag = ""
        candidates.append(
            (
                abs(idio_bps),
                AlphaLabDetection(
                    signal_type="amih130_idio150_eq_1800_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.010, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Выкуп идио-пролива CORE-25 18:00 МСК на низкой ликвидности "
                        f"(Amihud_rub={amih_ratio:.2f}x≥{min_amihud_ratio:.2f}x, idio={idio_bps:+.0f} б.п., "
                        f"EW={ew_r16_18:+.0f} б.п.{size_tag}, 0 весов/дат) — возврат вверх (лонг, 120м до 20:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_r3d100_gdsv_1500_mom_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_ret_3d_bps: float = 100.0,
    min_abs_pre_bps: float = 40.0,
    max_abs_pre_bps: float = 500.0,
    min_prev_bars_per_day: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 66 zero-parameter Track ①+②+④+⑦ GD/SV 15:00 MSK 3-day rally momentum.

    Follows a 30m move ``14:30->15:00 MSK`` in ``[40, 500] bps`` (``CONT``) on causal front
    ``GD`` / ``SV`` contracts when the prior 3-session return ``(close[d-1]/close[d-3]-1)*1e4``
    is ``>= +100.0 bps``. Hold ``120m -> 17:00 MSK`` (zero clearing).

    Validated on FULL 2024-2026 MOEX ISS 10m & strict real 1m (miss_1m=0, 10.6 bps cost, Iter 66):
    - ``n=49 (44d) ALL +45.40 med +29.3 TR +30.36 OOS +67.21 WR 75.0% PF 4.05 t=+2.63 WF5 5/5``
      ``D=0.27 c2x +34.8 EXJ +47.1 dr2 +27.4 dr3 +18.7 lodo +36.5 loto +44.0``
      ``DAY +37.62 (P0=0.9924, P12=0.9440) 3/3 yrs+ (+12.9/+35.2/+61.3) TTL(7) +63.5 (6/7+)``
      ``GD +52.4(8)/SV +44.0(41) EX_MAC +45.48(43, WF5=5/5); L +71.41(22) / S +24.20(27, OOS +71.32).``
    - Delays ``d+0..20m``: ``+45.4/+49.4/+55.9/+61.5/+60.3 (ALL 5/5!)``; 5/5 days of week positive.
    - Controls: ``7/7`` r3d plateau ``0..+200 (+40.7..+50.3, WF5 4..5/5, 3/3 yrs+)``;
      ``PL r3d<=0 -33.6 (2/5)``, ``PL r3d<=-100 -38.2 (0/5, +83.6 bp spread)``, ``FADE -67.4 (0/5)``,
      ``UNCOND +3.2 (3/5)``, ``OOU MX/RI -27.4``, ``OOU Si/CR -28.3``;
      bell ``14:40 -21.8 -> 14:50 +33.0 -> 15:00 +45.4 -> 15:10 +42.1 -> 15:20 +25.1 -> 15:40 -26.9``.
    - Overlap: ``0/49`` vs ``disp80_gdsv_1400_fade``, ``4/49 (8.2%)`` vs ``wed_gdsv_1700_rally_fade_short``.
    - CH 5m->10m parity: ``n=114 corr=+0.9317 Prec=80.0% Rec=71.4% Acc=88.6%.`` Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1430: TradeBar5m | None = None
        prev_b10_by_day: dict[str, dict[int, float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if 860 <= b_end_m <= 875:
                    bar_1430 = b
                if 900 <= b_end_m <= 905:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk and 600 <= b_end_m <= 1125:
                prev_b10_by_day.setdefault(d_iso, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1430 is None or bar_1430.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1430.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        close_hist: list[float] = []
        rng_hist: list[float] = []
        for d_iso in sorted(prev_b10_by_day):
            d_map = prev_b10_by_day[d_iso]
            pts = [v for v in d_map.values() if v > 0.0]
            if len(pts) < min_prev_bars_per_day:
                continue
            close_hist.append(d_map[max(d_map)])
            rng_hist.append(math.log(max(pts) / min(pts)) * 10_000.0)
        if len(close_hist) < 3 or close_hist[-3] <= 0.0:
            continue
        ret_3d_bp = (close_hist[-1] / close_hist[-3] - 1.0) * 10_000.0
        if not math.isfinite(ret_3d_bp) or ret_3d_bp < min_ret_3d_bps:
            continue
        is_long = pre_bps > 0.0
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.66
            + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)
            + 0.10 * min((ret_3d_bp - min_ret_3d_bps) / 200.0, 1.0),
        )
        # Iter 67 zero-drop sizing: prev_rng_cl (prev day log range / 20d median) >= 1.00 -> 1.4x (+0.05), else 0.6x (-0.04).
        # 26/22 Δ=+20.46 P_cl=0.9976 (5000 boot) hi=+95.6/lo=-10.8 d10=+19.13 EXJ=+20.46 EXM=+21.27
        # LODO_min=+17.91 TTL=+10.8(4/3) WF3=[21.56,26.95,5.33] 3/3 yrs+ corr_r3d=+0.1276 7/7 plateau 0.75..1.10;
        # GD +104.4(5) vs -34.3(3), SV +93.5(21) vs -7.1(19); CH n=82 corr=+0.9393 Prec=95.5% Rec=91.3% Acc=92.7%.
        size_tag = ""
        conf = round(base_conf, 4)
        if len(rng_hist) >= 20:
            med_rng = statistics.median(rng_hist[-20:])
            if med_rng > 0.0:
                prev_rng_cl = rng_hist[-1] / med_rng
                if math.isfinite(prev_rng_cl):
                    if prev_rng_cl >= 1.00:
                        conf = round(min(0.95, base_conf + 0.05), 4)
                        size_tag = f", prev_rng_cl={prev_rng_cl:.2f}≥1.00 (size=1.4x)"
                    else:
                        conf = round(max(0.30, base_conf - 0.04), 4)
                        size_tag = f", prev_rng_cl={prev_rng_cl:.2f}<1.00 (size=0.6x)"
        detections.append(
            AlphaLabDetection(
                signal_type="r3d100_gdsv_1500_mom_long" if is_long else "r3d100_gdsv_1500_mom_short",
                ticker=ticker,
                direction="long" if is_long else "short",
                entry_price=cur.close,
                target_price=round(cur.close * (1.009 if is_long else 0.991), 6),
                stop_price=round(cur.close * (0.994 if is_long else 1.006), 6),
                confidence_score=conf,
                reason_ru=(
                    f"Импульс металла {root} 15:00 МСК в 3-дневном ралли "
                    f"(ret_3d={ret_3d_bp:+.0f} б.п.≥{min_ret_3d_bps:.0f}, 14:30→15:00={pre_bps:+.0f} б.п."
                    f"{size_tag}, 0 весов/дат) — продолжение {'вверх (лонг' if is_long else 'вниз (шорт'}, 120м до 17:00)"
                ),
            )
        )
    return detections


def _compute_causal_ret_3d_bps(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    min_prev_bars_per_day: int = 12,
) -> float | None:
    """Compute causal 3-session return ``(close[d-1]/close[d-3]-1)*1e4`` prior to ``day_msk``."""
    prev_b10_by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if d_iso < day_msk and 600 <= b_end_m <= 1125 and math.isfinite(b.close) and b.close > 0.0:
            prev_b10_by_day.setdefault(d_iso, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
    close_hist: list[float] = []
    for d_iso in sorted(prev_b10_by_day):
        d_map = prev_b10_by_day[d_iso]
        pts = [v for v in d_map.values() if v > 0.0]
        if len(pts) < min_prev_bars_per_day:
            continue
        close_hist.append(d_map[max(d_map)])
    if len(close_hist) < 3 or close_hist[-3] <= 0.0:
        return None
    val = (close_hist[-1] / close_hist[-3] - 1.0) * 10_000.0
    return val if math.isfinite(val) else None


def evaluate_fxxd100_gdsv_1330_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_signed_fx_xd3_bps: float = 100.0,
    min_abs_pre_bps: float = 45.0,
    max_abs_pre_bps: float = 500.0,
    min_prev_bars_per_day: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 67 zero-parameter Track ①+②+③+④+⑦ GD/SV 13:30 MSK USD-proxy spread fade.

    Fades a 30m move ``13:00->13:30 MSK`` in ``[45, 500] bps`` on causal front ``GD``/``SV``
    contracts when the directional 3-session spread against front ``Si`` (USD/RUB),
    ``sgn(r_13_1330) * (ret_3d_bp[root] - ret_3d_bp[Si]) >= +100.0 bps`` (synthetic USD metal
    stretched in the same direction as the intraday spike). Hold ``120m -> 15:30 MSK``.

    Validated on FULL 2024-2026 MOEX ISS 10m & strict real 1m (miss_1m=0, 10.6 bps cost, Iter 67):
    - ``n=33 (31d) ALL +28.12 med +19.1 TR +27.18 OOS +29.39 WR 57.1% PF 2.33 t=+1.44 WF5 5/5``
      ``D=0.38 c2x +17.5 EXJ +29.7 DAY +30.48 (P0=0.9608, P12=0.8512) 3/3 yrs+ (+22.2/+44.1/+21.0)``
      ``EX_MAC +50.41(25, WF5=4/5) EX_JAN26 +33.2(28, WF5=5/5) TTL(3) +10.1.``
    - Delays ``d+1..20m``: ``+25.3/+28.2/+27.7/+35.4 (ALL 5/5)``; bell ``13:00..13:50`` ``6/6+ (+23..+55)``.
    - Controls: ``CONT -50.1 (0/5)``, ``OWN r3d_d>=100 (no Si) +16.6 (2024 -51.4)``,
      ``ALT FX=CR +17.6 (2024 -63.8)``, ``fx_xd3_lag<=-100 +5.4 (3/5)``, ``UNCOND +7.6 (3/5)``,
      ``OOU MX/RI +8.6 (2/5)``, ``Si/CR -5.8 (3/5)``; ``xd 75..150`` ``4/4 WF5=5/5``.
    - Overlap: ``8/33 (24.2%)`` vs ``disp80_gdsv_1400`` (``NOOV n=25 +41.2 OOS +26.8 WR 60% 5/5``),
      ``3/33 (9.1%)`` vs ``r3d100_gdsv_1500_mom``, ``0/33`` vs ``wed_gdsv_1700``.
    - CH 5m->10m parity: ``n=116 corr=+0.9742 (>=+100 Acc=95.7%, <=-100 Acc=97.4%)``.
      Caveat: ``GD n=6 (-12.1)`` vs ``SV n=27 (+37.1)``, ``SHORT n=18 (+0.7)`` vs ``LONG n=15 (+61.0)``.
      Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    all_metal_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    si_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        if _is_cbr_forts_root(inst_u, "SI"):
            si_groups.append((inst_u, msk.strftime("%Y-%m-%d"), bars))
            continue
        matched_root = next((r for r in ("GD", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        all_metal_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (810 <= cur_end_m <= 815):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    if not fut_groups or not si_groups:
        return []
    si_picked = _select_front_forts_contract(si_groups)
    if si_picked is None:
        return []
    _, si_bars = si_picked

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1000: TradeBar5m | None = None
        bar_1300: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            if d_iso != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if bar_1000 is None and 600 <= b_end_m <= 615:
                bar_1000 = b
            if 770 <= b_end_m <= 785:
                bar_1300 = b
            if 810 <= b_end_m <= 815:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1300 is None or bar_1300.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1300.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        ret_3d_root = _compute_causal_ret_3d_bps(bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        ret_3d_si = _compute_causal_ret_3d_bps(si_bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        if ret_3d_root is None or ret_3d_si is None:
            continue
        fx_xd3 = ret_3d_root - ret_3d_si
        sgn = 1.0 if pre_bps > 0.0 else -1.0
        signed_xd3 = sgn * fx_xd3
        if not math.isfinite(signed_xd3) or signed_xd3 < min_signed_fx_xd3_bps:
            continue
        is_long = pre_bps < 0.0
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.66
            + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)
            + 0.10 * min((signed_xd3 - min_signed_fx_xd3_bps) / 200.0, 1.0),
        )
        # Iter 68 zero-drop sizing: morning peer divergence sgn*(r_10_1330[root]-r_10_1330[peer]) >= +25 bp
        # -> 1.4x (+0.05 conf), else 0.6x (-0.04 conf). 18/14 base=+28.08->w=+43.60 Δ=+15.52 P_cl=0.9998
        # WF3=[6.31,17.31,21.01] 3/3 yrs+ corr=+0.017 d10=+16.4 exJ26=+14.5 exM=+15.2 lodo=+13.1 ttl=+28.1(3)
        # 4/4 plateau 0..30; CH n=76 corr=+0.9882 Prec=100.0% Rec=88.2% Acc=97.4%.
        conf = round(base_conf, 4)
        size_tag = ""
        peer_root = "SV" if root == "GD" else "GD"
        peer_cands = all_metal_groups.get(peer_root)
        if peer_cands and bar_1000 is not None and bar_1000.close > 0.0:
            peer_picked = _select_front_forts_contract(peer_cands)
            if peer_picked is not None:
                _, peer_bars = peer_picked
                p_1000: TradeBar5m | None = None
                p_1330: TradeBar5m | None = None
                for pb in peer_bars:
                    pmsk = pb.ts + timedelta(hours=3)
                    if pmsk.weekday() >= 5 or pmsk.strftime("%Y-%m-%d") != day_msk:
                        continue
                    pb_end_m = pmsk.hour * 60 + pmsk.minute + 5
                    if p_1000 is None and 600 <= pb_end_m <= 615:
                        p_1000 = pb
                    if 805 <= pb_end_m <= 815:
                        p_1330 = pb
                if p_1000 is not None and p_1330 is not None and p_1000.close > 0.0 and p_1330.close > 0.0:
                    r_am_root = (cur.close / bar_1000.close - 1.0) * 10_000.0
                    r_am_peer = (p_1330.close / p_1000.close - 1.0) * 10_000.0
                    peer_am_d = sgn * (r_am_root - r_am_peer)
                    if math.isfinite(peer_am_d):
                        if peer_am_d >= 25.0:
                            conf = round(min(0.95, base_conf + 0.05), 4)
                            size_tag = f", peer_am_d={peer_am_d:+.0f}≥25 (size=1.4x)"
                        else:
                            conf = round(max(0.30, base_conf - 0.04), 4)
                            size_tag = f", peer_am_d={peer_am_d:+.0f}<25 (size=0.6x)"
        detections.append(
            AlphaLabDetection(
                signal_type="fxxd100_gdsv_1330_fade_long" if is_long else "fxxd100_gdsv_1330_fade_short",
                ticker=ticker,
                direction="long" if is_long else "short",
                entry_price=cur.close,
                target_price=round(cur.close * (1.008 if is_long else 0.992), 6),
                stop_price=round(cur.close * (0.994 if is_long else 1.006), 6),
                confidence_score=conf,
                reason_ru=(
                    f"Возврат {root} 13:30 МСК после перегрева USD-спреда к Si "
                    f"(r3d_diff={fx_xd3:+.0f} б.п., 13:00→13:30={pre_bps:+.0f} б.п., "
                    f"sgn×xd≥{min_signed_fx_xd3_bps:.0f}{size_tag}, 0 весов/дат) — "
                    f"возврат {'вверх (лонг' if is_long else 'вниз (шорт'}, 120м до 15:30)"
                ),
            )
        )
    return detections


def evaluate_crxd100_brbm_1620_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_signed_cr_xd3_bps: float = 100.0,
    min_abs_pre_bps: float = 50.0,
    max_abs_pre_bps: float = 500.0,
    min_prev_bars_per_day: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 68 zero-parameter Track ①+②+③+④+⑦ BR/BM 16:20 MSK USD-proxy spread fade.

    Fades a 30m move ``15:50->16:20 MSK`` in ``[50, 500] bps`` on causal monthly front ``BR``/``BM``
    contracts when the directional 3-session spread against front ``CR`` (CNY/RUB),
    ``sgn(r_1550_1620) * (ret_3d_bp[root] - ret_3d_bp[CR]) >= +100.0 bps``. Hold ``120m -> 18:20 MSK``.

    Validated on 3-yr real MOEX ISS 1m bars (``miss_1m=2``, 11.5 bps cost):
    - ``n=83 (62d) ALL=+28.53 med=+23.5 TR=+27.81 OOS=+29.57 WR=61.8% PF=1.76 t=+2.26 WF5=5/5 D=0.16
      c2x=+17.0 EXJ=+30.9 dr2=+19.6 dr3=+15.3 lodo=+24.0 loto=+28.3 DAY=+28.21 (P0=0.9696, P12=0.8574)
      3/3 yrs+ (+30.0/+3.9/+39.6) TTL(8)=+56.9 BM:+28.3(35)/BR:+28.7(48) EX_MAC=+29.42(62, 5/5)``.
    - Controls: ``OWN r3d`` (no CR) +12.6 (2/5), ``lag<=0`` -13.4 (0/5), ``lag<=-100`` -18.2 (0/5),
      ``UNCOND`` +1.8, ``CONT`` -51.2 (0/5), ``OOU MX/RI`` -8.1 (1/5); ``Si_xd3`` also +23.39 (4/5).
    - Overlaps: ``wed_1620`` 7/83 (8.4%, NOOV +29.7 5/5), ``rsk60_1600`` 6/83 (7.2%, NOOV +27.0 5/5).
    - CH 5m->10m parity: ``n=55 corr=+0.7404 (>=+100 Acc=90.9%, <=-100 Acc=87.3%)``.
    - Iteration 69 zero-drop sizing (no drops): ``rv_rk20 >= 0.70 -> size=1.4x (+0.05 conf),
      else 0.6x (-0.04 conf), fallback 1.0x`` (``38/45 hi=+58.5 lo=+3.2 Δ=+11.35 P_cl=0.9802``,
      ``corr=+0.24 d10=+10.8 exM=+11.5 exJ=+11.2 lodo=+9.1 ttl=+9.8(8) WF3=[1.3,16.5,11.0] 3/3 yrs+``,
      ``BR/BM/L/S`` all agree, ``0.50..0.80`` plateau; CH 5m->10m parity ``n=20 corr=+0.7553 Acc=100.0%``).
    - Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    cr_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        if _is_cbr_forts_root(inst_u, "CR"):
            cr_groups.append((inst_u, msk.strftime("%Y-%m-%d"), bars))
            continue
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (980 <= cur_end_m <= 985):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    if not fut_groups or not cr_groups:
        return []
    cr_picked = _select_front_forts_contract(cr_groups)
    if cr_picked is None:
        return []
    _, cr_bars = cr_picked

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1550: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 940 <= b_end_m <= 955:
                bar_1550 = b
            if 980 <= b_end_m <= 985:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1550 is None or bar_1550.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1550.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        ret_3d_root = _compute_causal_ret_3d_bps(bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        ret_3d_cr = _compute_causal_ret_3d_bps(cr_bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        if ret_3d_root is None or ret_3d_cr is None:
            continue
        cr_xd3 = ret_3d_root - ret_3d_cr
        sgn = 1.0 if pre_bps > 0.0 else -1.0
        signed_xd3 = sgn * cr_xd3
        if not math.isfinite(signed_xd3) or signed_xd3 < min_signed_cr_xd3_bps:
            continue
        is_long = pre_bps < 0.0
        ticker = inst_u.split("_", maxsplit=1)[0]
        rv_rk20 = _compute_prev_rv_rank20_10m(bars, day_msk)
        if rv_rk20 is None or not math.isfinite(rv_rk20):
            size_tag = "rv_rk20=n/a (size=1.0x)"
            size_adj = 0.0
        elif rv_rk20 >= 0.70:
            size_tag = f"rv_rk20={rv_rk20:.2f}≥0.70 (size=1.4x)"
            size_adj = 0.05
        else:
            size_tag = f"rv_rk20={rv_rk20:.2f}<0.70 (size=0.6x)"
            size_adj = -0.04
        conf = round(
            max(
                0.50,
                min(
                    0.95,
                    0.66
                    + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)
                    + 0.10 * min((signed_xd3 - min_signed_cr_xd3_bps) / 200.0, 1.0)
                    + size_adj,
                ),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="crxd100_brbm_1620_fade_long" if is_long else "crxd100_brbm_1620_fade_short",
                ticker=ticker,
                direction="long" if is_long else "short",
                entry_price=cur.close,
                target_price=round(cur.close * (1.009 if is_long else 0.991), 6),
                stop_price=round(cur.close * (0.994 if is_long else 1.006), 6),
                confidence_score=conf,
                reason_ru=(
                    f"Возврат нефти {root} 16:20 МСК после перегрева USD-спреда к CR "
                    f"(r3d_diff={cr_xd3:+.0f} б.п., 15:50→16:20={pre_bps:+.0f} б.п., "
                    f"sgn×xd≥{min_signed_cr_xd3_bps:.0f}, {size_tag}, 0 весов/дат) — "
                    f"возврат {'вверх (лонг' if is_long else 'вниз (шорт'}, 120м до 18:20)"
                ),
            )
        )
    return detections


def evaluate_mxri_1030_pclv20_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_prev_clv: float = 0.20,
    min_abs_pre_bps: float = 45.0,
    max_abs_pre_bps: float = 500.0,
    min_prev_bars_per_day: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 68 zero-parameter Track ①+②+④+⑦ MX/RI 10:30 MSK prev_CLV<=0.20 fade.

    Fades an opening-hour move ``09:30->10:30 MSK`` in ``[45, 500] bps`` on causal quarterly front
    ``MX``/``RI`` contracts when the prior weekday closed in the bottom 20% of its 10:00..18:40 MSK
    10m-bucketed range (``prev_CLV <= 0.20``). Hold ``60m -> 11:30 MSK``.

    Validated on 3-yr real MOEX ISS 1m bars (``miss_1m=0``, 10.6 bps cost):
    - ``n=89 (68d) ALL=+16.62 med=+11.7 TR=+12.70 OOS=+22.39 WR=63.9% PF=2.43 t=+2.58 WF5=5/5 D=0.20
      c2x=+6.0 EXJ=+22.4 dr2=+11.6 dr3=+9.2 lodo=+13.9 loto=+12.8 DAY=+14.25 (P0=0.9820, P12=0.6236)
      3/3 yrs+ (+20.8/+13.2/+19.2) MX:+22.2(36)/RI:+12.8(53) EX_MAC=+15.24(73, 4/5) 5/5 DOW+``.
    - Controls: ``UNCOND`` +0.3 (1/5), ``PL pclv>=0.50`` -11.1 (1/5), ``PL pclv>=0.80`` -4.6 (2/5),
      ``CONT`` -38.8 (0/5); ``pclv 0.10..0.40`` 6/6+, ``t 25..60`` 7/7+.
    - CH 5m->10m parity: ``n=120 corr=+0.9160 Prec=94.1% Rec=91.4% Acc=95.8%``.
    - Iteration 69 zero-drop sizing (no drops): ``share_930 = r(09:30->10:00) / r(09:30->10:30) >= 0.25
      -> size=1.4x (+0.05 conf), else 0.6x (-0.04 conf), fallback 1.0x``
      (``40/49 hi=+35.5 lo=+1.2 Δ=+7.09 P_cl=0.9954 corr=+0.08 d10=+4.7 h120=+4.7 exM=+7.8
      lodo=+6.0 ttl=+8.8(11) WF3=[5.7,1.0,11.7] 3/3 yrs+``, ``MX/RI/L/S`` all agree, ``0.20..0.35`` plateau;
      CH 5m->10m parity ``n=44 corr=+0.9773 MAE=0.10 Prec=87.5% Rec=95.5% Acc=90.9%``).
    - Caveat: ``TTL(11)=-4.8``, ``c2x=+6.0``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 16:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (630 <= cur_end_m <= 635):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_0930: TradeBar5m | None = None
        bar_1000: TradeBar5m | None = None
        prev_b10_by_day: dict[str, dict[int, float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso < day_msk and 600 <= b_end_m <= 1125:
                prev_b10_by_day.setdefault(d_iso, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
            elif d_iso == day_msk:
                if 560 <= b_end_m <= 575:
                    bar_0930 = b
                if 590 <= b_end_m <= 605:
                    bar_1000 = b
                if 630 <= b_end_m <= 635:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_0930 is None or bar_0930.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_0930.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        valid_prev_days = [
            d_iso for d_iso in sorted(prev_b10_by_day) if len(prev_b10_by_day[d_iso]) >= min_prev_bars_per_day
        ]
        if not valid_prev_days:
            continue
        last_map = prev_b10_by_day[valid_prev_days[-1]]
        cs = [last_map[h] for h in sorted(last_map) if last_map[h] > 0.0]
        if len(cs) < min_prev_bars_per_day:
            continue
        hi, lo = max(cs), min(cs)
        if hi <= lo:
            continue
        prev_clv = (cs[-1] - lo) / (hi - lo)
        if not math.isfinite(prev_clv) or prev_clv > max_prev_clv:
            continue
        is_long = pre_bps < 0.0
        ticker = inst_u.split("_", maxsplit=1)[0]
        share_930: float | None = None
        if bar_1000 is not None and bar_1000.close > 0.0 and abs(pre_bps) > 1e-6:
            r930_1000_bps = (bar_1000.close / bar_0930.close - 1.0) * 10_000.0
            raw_share = r930_1000_bps / pre_bps
            if math.isfinite(raw_share):
                share_930 = raw_share
        if share_930 is None:
            size_tag = "share_930=n/a (size=1.0x)"
            size_adj = 0.0
        elif share_930 >= 0.25:
            size_tag = f"share_930={share_930:.2f}≥0.25 (size=1.4x)"
            size_adj = 0.05
        else:
            size_tag = f"share_930={share_930:.2f}<0.25 (size=0.6x)"
            size_adj = -0.04
        conf = round(
            max(
                0.50,
                min(
                    0.95,
                    0.64
                    + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)
                    + 0.10 * min((max_prev_clv - prev_clv) / 0.20, 1.0)
                    + size_adj,
                ),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="mxri_1030_pclv20_fade_long" if is_long else "mxri_1030_pclv20_fade_short",
                ticker=ticker,
                direction="long" if is_long else "short",
                entry_price=cur.close,
                target_price=round(cur.close * (1.006 if is_long else 0.994), 6),
                stop_price=round(cur.close * (0.9955 if is_long else 1.0045), 6),
                confidence_score=conf,
                reason_ru=(
                    f"Возврат {root} 10:30 МСК после слабого закрытия пред. дня "
                    f"(prev_CLV={prev_clv:.2f}≤{max_prev_clv:.2f}, 09:30→10:30={pre_bps:+.0f} б.п., "
                    f"{size_tag}, 0 весов/дат) — возврат {'вверх (лонг' if is_long else 'вниз (шорт'}, 60м до 11:30)"
                ),
            )
        )
    return detections


def _compute_prev_rng_cl_10m(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    long_days: int = 20,
    min_hist_days: int = 15,
    min_10m_points: int = 15,
) -> float | None:
    """Compute strictly causal prior-day log range divided by trailing 20d median (10m closes)."""
    by_day_10m: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= day_msk:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= b_end_m <= 1120 and math.isfinite(b.close) and b.close > 0.0:
            by_day_10m.setdefault(d_iso, {})[b_end_m // 10] = float(b.close)
    rngs: list[float] = []
    for d_iso in sorted(by_day_10m):
        pmap = by_day_10m[d_iso]
        if len(pmap) < min_10m_points:
            continue
        pxs = [pmap[k] for k in sorted(pmap)]
        hi, lo = max(pxs), min(pxs)
        if hi > 0.0 and lo > 0.0:
            rngs.append(math.log(hi / lo) * 10_000.0)
    if len(rngs) < min_hist_days:
        return None
    med = statistics.median(rngs[-long_days:])
    if med <= 1e-12:
        return None
    val = rngs[-1] / med
    return val if math.isfinite(val) else None


def _compute_causal_ret_5d_bps(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    min_prev_bars_per_day: int = 12,
) -> float | None:
    """Compute strictly causal 4-session-back daily return (``close[-1]/close[-5]-1``, bps)."""
    prev_b10_by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if d_iso < day_msk and 600 <= b_end_m <= 1125 and math.isfinite(b.close) and b.close > 0.0:
            prev_b10_by_day.setdefault(d_iso, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
    close_hist: list[float] = []
    for d_iso in sorted(prev_b10_by_day):
        d_map = prev_b10_by_day[d_iso]
        if len(d_map) < min_prev_bars_per_day:
            continue
        close_hist.append(d_map[max(d_map)])
    if len(close_hist) < 5 or close_hist[-5] <= 0.0:
        return None
    val = (close_hist[-1] / close_hist[-5] - 1.0) * 10_000.0
    return val if math.isfinite(val) else None


def evaluate_mxri_1130_rvrk70_prng120_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_rv_rank20: float = 0.70,
    min_prev_rng_cl: float = 1.20,
    min_abs_pre_bps: float = 45.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 70 zero-parameter Track ①+②+④+⑦ MX/RI 11:30 MSK vol/range-expansion fade.

    Fades a 30m move ``11:00->11:30 MSK`` in ``[45, 500] bps`` on causal quarterly front
    ``MX``/``RI`` contracts when the prior weekday sits in the top 30% of trailing 20d realized
    volatility (``rv_rk20 >= 0.70``) AND expanded its log range vs 20d median
    (``prev_rng_cl >= 1.20``). Hold ``120m -> 13:30 MSK`` (also strong at ``180m``).

    Validated on 3-yr real MOEX ISS 1m bars (``miss_1m=0``, 10.6 bps cost, Iter 70):
    - ``n=63 (42d) ALL=+35.3 med=+33.2 TR=+31.6 OOS=+40.5 WR=65.4% PF=3.89 t=+3.24 WF5=4/5 D=0.17``
      ``3/3 yrs+ (+8.1/+62.9/+36.0) DAY=+35.7 (P0=0.9996, P12=0.9754) EXM=+39.0(49) EXJ26=+37.2``
      ``dr2=+22.6 dr3=+18.0 TTL=+23.8(4) MX:+45.0(28)/RI:+27.6(35) L:+40.0(28)/S:+31.6(35)``
      ``2x=+24.7 (OOS +29.9) d+10m=+34.3 d+20m=+36.2 (5/5) h180=+39.7 (5/5) EX-THU=+20.9 (P0=0.9838)``.
    - ``30/30 (100%)`` 2D plateau (``rvrk 0.60..0.80 x prng 0.90..1.40``); ``5/5 DOW+``.
    - Controls: ``CONT`` -56.5 (1/5), ``UNCOND`` +6.0, ``LOW_RV<=0.50`` -33.8 (1/5),
      ``PL prng<1.00`` -29.6 (1/5); overlaps: ``4/63`` vs ``bpv_j25_1100``, ``8/63`` vs ``mx1030``.
    - CH 5m->10m parity: ``prng>=1.20 Acc=86.6% (corr=+0.7291)``, ``rv_rk20>=0.70 Acc=80.5%
      (corr=+0.6771)``, ``COMBO Acc=79.3% (Prec=50.0%, Rec=64.7%)``. Caveat: moderate combo
      precision on 5m VWAP. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    si_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        if _is_cbr_forts_root(inst_u, "SI"):
            si_groups.append((inst_u, msk.strftime("%Y-%m-%d"), bars))
            continue
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (690 <= cur_end_m <= 695):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    si_picked = _select_front_forts_contract(si_groups) if si_groups else None
    si_bars = si_picked[1] if si_picked is not None else None

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1100: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 650 <= b_end_m <= 665:
                bar_1100 = b
            if 690 <= b_end_m <= 695:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1100 is None or bar_1100.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1100.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        rv_rk20 = _compute_prev_rv_rank20_10m(bars, day_msk)
        prev_rng_cl = _compute_prev_rng_cl_10m(bars, day_msk)
        if rv_rk20 is None or prev_rng_cl is None:
            continue
        if rv_rk20 < min_rv_rank20 or prev_rng_cl < min_prev_rng_cl:
            continue
        is_long = pre_bps < 0.0
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.66
            + 0.14 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)
            + 0.10 * min((prev_rng_cl - min_prev_rng_cl) / 0.80, 1.0),
        )
        # Iteration 71 zero-drop sizing (no drops, corr=+0.01 vs rv_rk20 / -0.12 vs prng):
        # si_xd3_d = sgn(pre) * (ret_3d[root] - ret_3d[Si]) <= +250.0 bps -> size=1.4x (+0.05 conf),
        # else size=0.6x (-0.04 conf), fallback 1.0x when Si history unavailable.
        # Real 1m (n=63, h=120m): 48/15 hi=+46.8 lo=-1.5 d=+5.79 P_cl=0.9684 d10=+4.3 ttl=+12.3(4)
        # WF3=[1.6,7.7,7.9] 3/3 yrs+ (+5.1/+9.3/+4.3); CH 5m->10m parity n=116 corr=+0.9632
        # Prec=99.0% Rec=99.0% Acc=98.3%.
        si_note = ""
        conf_f = base_conf
        if si_bars is not None:
            r3_root = _compute_causal_ret_3d_bps(bars, day_msk, min_prev_bars_per_day=12)
            r3_si = _compute_causal_ret_3d_bps(si_bars, day_msk, min_prev_bars_per_day=12)
            if r3_root is not None and r3_si is not None:
                sgn = 1.0 if pre_bps > 0.0 else -1.0
                si_xd3_d = sgn * (r3_root - r3_si)
                if math.isfinite(si_xd3_d):
                    if si_xd3_d <= 250.0:
                        conf_f = min(0.95, base_conf + 0.05)
                        si_note = f", si_xd3_d={si_xd3_d:+.0f}бп≤250 (size=1.4x)"
                    else:
                        conf_f = max(0.35, base_conf - 0.04)
                        si_note = f", si_xd3_d={si_xd3_d:+.0f}бп>250 (size=0.6x)"
        conf = round(conf_f, 4)
        detections.append(
            AlphaLabDetection(
                signal_type="mxri_1130_rvrk70_prng120_fade_long" if is_long else "mxri_1130_rvrk70_prng120_fade_short",
                ticker=ticker,
                direction="long" if is_long else "short",
                entry_price=cur.close,
                target_price=round(cur.close * (1.008 if is_long else 0.992), 6),
                stop_price=round(cur.close * (0.9945 if is_long else 1.0055), 6),
                confidence_score=conf,
                reason_ru=(
                    f"Возврат {root} 11:30 МСК после расширения волатильности и диапазона пред. дня "
                    f"(rv_rk20={rv_rk20:.2f}≥{min_rv_rank20:.2f}, prev_rng_cl={prev_rng_cl:.2f}≥{min_prev_rng_cl:.2f}, "
                    f"11:00→11:30={pre_bps:+.0f} б.п.{si_note}, 0 весов/дат) — возврат "
                    f"{'вверх (лонг' if is_long else 'вниз (шорт'}, 120м до 13:30)"
                ),
            )
        )
    return detections


def evaluate_cr_lag100_mxri_1630_mom_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_cr_r5d_diff_bps: float = -100.0,
    min_pre_bps: float = 45.0,
    max_pre_bps: float = 500.0,
    min_prev_bars_per_day: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 70 zero-parameter Track ①+②+③+⑦ MX/RI 16:30 MSK CR-lag rebound long.

    Follows an upward 60m breakout ``15:30->16:30 MSK`` in ``[+45, +500] bps`` on causal quarterly
    front ``MX``/``RI`` contracts when the root lagged front ``CR`` (CNY/RUB) over the prior 4
    completed sessions (``ret_5d_bp[root] - ret_5d_bp[CR] <= -100.0 bps``). Hold ``120m -> 18:30 MSK``.

    Validated on 3-yr real MOEX ISS 1m bars (``miss_1m=0``, 10.6 bps cost, Iter 70):
    - ``n=61 (40d) ALL=+23.1 med=+19.9 TR=+18.3 OOS=+30.0 WR=60.0% PF=3.29 t=+2.38 WF5=4/5 D=0.21``
      ``3/3 yrs+ (+57.5/+32.5/+9.7) DAY=+28.7 (P0=0.9914, P12=0.9190) EXM=+23.8(53) EXJ26=+23.1``
      ``dr2=+15.4 dr3=+12.1 TTL=+31.7(11, 10/11+) MX:+16.2(28)/RI:+29.0(33) 2x=+12.5 (OOS +19.4)``
      ``d+10m=+26.5 (P0=0.9974) d+20m=+28.2 (P0=0.9994) h180=+26.6 EX-THU=+20.9 (OOS +32.7, 3/3 yrs+)``.
    - Controls: ``PL xd>=+100`` -13.6 (2/5), ``PL FADE`` -44.3 (1/5), ``MIRROR SHORT`` -27.5 (0/5),
      ``UNCOND`` +15.1 (OOS +6.1); overlap vs ``mx_thu_1630`` 5/61 (8.2%).
    - CH 5m->10m parity: ``n=112 corr=+0.9057 Prec=89.8% Rec=89.8% Acc=91.1%``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    cr_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        if _is_cbr_forts_root(inst_u, "CR"):
            cr_groups.append((inst_u, msk.strftime("%Y-%m-%d"), bars))
            continue
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (990 <= cur_end_m <= 995):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    if not fut_groups or not cr_groups:
        return []
    cr_picked = _select_front_forts_contract(cr_groups)
    if cr_picked is None:
        return []
    _, cr_bars = cr_picked

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1530: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 920 <= b_end_m <= 935:
                bar_1530 = b
            if 990 <= b_end_m <= 995:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1530 is None or bar_1530.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1530.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_pre_bps <= pre_bps <= max_pre_bps):
            continue
        r5_root = _compute_causal_ret_5d_bps(bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        r5_cr = _compute_causal_ret_5d_bps(cr_bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        if r5_root is None or r5_cr is None:
            continue
        cr_r5d_diff = r5_root - r5_cr
        if not math.isfinite(cr_r5d_diff) or cr_r5d_diff > max_cr_r5d_diff_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.90,
            0.65
            + 0.14 * min((pre_bps - min_pre_bps) / 100.0, 1.0)
            + 0.10 * min((max_cr_r5d_diff_bps - cr_r5d_diff) / 200.0, 1.0),
        )
        # Iteration 71 zero-drop sizing (no drops, corr=+0.43 vs cr_xd5_d):
        # ret_3d_z20 >= -1.75 -> size=1.4x (+0.05 conf), else size=0.6x (-0.04 conf),
        # fallback 1.0x when <20 prior daily returns. Avoids falling-knife capitulation.
        # Real 1m (n=61, h=120m): 51/10 hi=+31.9 lo=-21.6 d=+4.62 P_cl=0.9912 d10=+3.5
        # ttl=+0.9(11) WF3=[2.5,10.6,0.4] 3/3 yrs+ (+2.7/+2.9/+6.0), MX+17.4/+9.0 RI+44.8/-41.9.
        # CH 5m->10m parity: n=80 corr=+0.8598 Prec=96.2% Rec=100.0% Acc=96.2%.
        z_note = ""
        conf_f = base_conf
        r3_z20 = _compute_causal_ret_3d_z20(bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        if r3_z20 is not None and math.isfinite(r3_z20):
            if r3_z20 >= -1.75:
                conf_f = min(0.95, base_conf + 0.05)
                z_note = f", r3z={r3_z20:+.2f}≥-1.75 (size=1.4x)"
            else:
                conf_f = max(0.35, base_conf - 0.04)
                z_note = f", r3z={r3_z20:+.2f}<-1.75 (size=0.6x)"
        conf = round(conf_f, 4)
        detections.append(
            AlphaLabDetection(
                signal_type="cr_lag100_mxri_1630_mom_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.007, 6),
                stop_price=round(cur.close * 0.995, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Отскок {root} 16:30 МСК после отставания от CR за 5д "
                    f"(r5d_diff={cr_r5d_diff:+.0f} б.п.≤{max_cr_r5d_diff_bps:.0f}, "
                    f"15:30→16:30={pre_bps:+.0f} б.п.{z_note}, 0 весов/дат) — продолжение вверх (лонг, 120м до 18:30)"
                ),
            )
        )
    return detections


def _compute_causal_ret_3d_z20(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    min_prev_bars_per_day: int = 12,
    lookback_rets: int = 20,
) -> float | None:
    """Compute strictly causal 2-session close-to-close return z-score vs trailing 20 daily returns."""
    prev_b10_by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if d_iso < day_msk and 600 <= b_end_m <= 1125 and math.isfinite(b.close) and b.close > 0.0:
            prev_b10_by_day.setdefault(d_iso, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
    closes: list[float] = []
    rets: list[float] = []
    for d_iso in sorted(prev_b10_by_day):
        d_map = prev_b10_by_day[d_iso]
        if len(d_map) < min_prev_bars_per_day:
            continue
        ce = d_map.get(1840) or d_map.get(1830) or d_map[max(d_map)]
        if ce > 0.0:
            if closes and closes[-1] > 0.0:
                rets.append((ce / closes[-1] - 1.0) * 10_000.0)
            closes.append(ce)
    if len(rets) < lookback_rets or len(closes) < 3 or closes[-3] <= 0.0:
        return None
    sd = statistics.pstdev(rets[-lookback_rets:])
    if sd <= 1e-9:
        return None
    val = ((closes[-1] / closes[-3] - 1.0) * 10_000.0) / (sd * math.sqrt(2.0))
    return val if math.isfinite(val) else None


def evaluate_br_xd150_sicr_1630_mom_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_signed_br_xd3_bps: float = 150.0,
    min_abs_pre_bps: float = 45.0,
    max_abs_pre_bps: float = 500.0,
    min_prev_bars_per_day: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 71 zero-parameter Track ①+②+③+⑦ Si/CR 16:30 MSK BR-adjusted 3d momentum.

    Follows a 60m move ``15:30->16:30 MSK`` in ``[45, 500] bps`` on causal quarterly front ``Si``/``CR``
    when the directional 3-session spread against front Brent ``BR`` satisfies
    ``sgn(r_1530_1630) * (ret_3d_bp[root] - ret_3d_bp[BR]) >= +150.0 bps``. Hold ``120m -> 18:30 MSK``.

    Validated on 3-yr real MOEX ISS 1m bars (``miss_1m=0``, 10.3 bps cost, Iter 71):
    - ``n=32 (20d) ALL=+34.0 med=+50.0 TR=+25.3 OOS=+46.7 WR=84.6% PF=9.70 t=+3.63 WF5=4/5 D=0.29``
      ``3/3 yrs+ (+4.9/+28.5/+51.3) DAY=+29.2 (P0=0.9906, P12=0.9142) EXM=+39.2(19) EXJ26=+34.0``
      ``EX-THU=+39.0 (WR=90.9%, PF=11.98) dr2=+25.0 dr3=+21.0 c2x=+23.8 TTL=+4.3(3)``
      ``CR:+33.9(15)/Si:+34.1(17) LONG:+13.0(10)/SHORT:+43.5(22) 5/5 DOW+``.
    - Delays: ``d+1m=+34.1 | d+5m=+37.7 (5/5) | d+10m=+41.4 (5/5, PF=12.54) | d+20m=+35.2 (5/5)``.
    - ``h180=+43.9 (5/5, P0=0.9960, P12=0.9600)``; ``7/7`` monotonic ``xd 50..200`` plateau; bell ``16:10..16:50``.
    - Controls: ``PL FADE`` -54.4 (WR 7.7%, PF 0.04, 0/5), ``PL xd<=0`` -16.0, ``PL UNCOND`` +3.7,
      ``OOU MX/RI`` +11.2 (2025 -14.6), ``OOU GD/SV`` -12.2.
    - Exact overlap vs ``w135_rk50_sicr_1630_cont``: ``6/32 (18.8%)`` -> ``NOOV n=26 +25.03 (OOS +41.10, 4/5)``.
    - CH 5m->10m parity: ``n=32 corr=+0.9207 (>=+150 Acc=93.8%, <=-150 Acc=90.6%)``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    br_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        if _is_monthly_forts_root(inst_u, "BR"):
            br_groups.append((inst_u, msk.strftime("%Y-%m-%d"), bars))
            continue
        matched_root = next((r for r in ("SI", "CR") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (990 <= cur_end_m <= 995):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    if not fut_groups or not br_groups:
        return []
    br_picked = _select_front_forts_contract(br_groups)
    if br_picked is None:
        return []
    _, br_bars = br_picked

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1530: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 920 <= b_end_m <= 935:
                bar_1530 = b
            if 990 <= b_end_m <= 995:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1530 is None or bar_1530.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1530.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (min_abs_pre_bps <= abs(pre_bps) <= max_abs_pre_bps):
            continue
        r3_root = _compute_causal_ret_3d_bps(bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        r3_br = _compute_causal_ret_3d_bps(br_bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        if r3_root is None or r3_br is None:
            continue
        sgn = 1.0 if pre_bps > 0.0 else -1.0
        br_xd3 = r3_root - r3_br
        signed_br_xd3 = sgn * br_xd3
        if not math.isfinite(signed_br_xd3) or signed_br_xd3 < min_signed_br_xd3_bps:
            continue
        is_long = pre_bps > 0.0
        disp_root = "Si" if root == "SI" else root
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.67
            + 0.13 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0)
            + 0.10 * min((signed_br_xd3 - min_signed_br_xd3_bps) / 200.0, 1.0),
        )
        # Iteration 72 zero-drop sizing (1m n=32, miss_1m=0, no drops, corr=-0.12 vs br_xd3_d):
        # rv3_20 >= 1.00 -> size=1.4x (+0.05 conf), else size=0.6x (-0.04 conf), fallback 1.0x.
        # h120: 21/11 hi=+53.3 lo=-2.8 d=+8.99 P_cl=0.9934 d10=+7.9 exM=+10.0 net60=+4.5
        # net180=+8.7 WF3=[11.5,6.5,8.2] 3/3 yrs+ (+11.6/+7.5/+5.8), CR/Si/L/S 4/4 agree.
        # CH 5m->10m parity: n=82 corr=+0.8975 Prec=82.1% Rec=88.5% Acc=90.2%.
        rv3_note = ""
        conf_f = base_conf
        rv3_20 = _compute_prev_rv_k_20_ratio(
            bars, day_msk, short_days=3, long_days=20, min_hist_days=15, min_10m_points=15
        )
        if rv3_20 is not None and math.isfinite(rv3_20):
            if rv3_20 >= 1.00:
                conf_f = min(0.95, base_conf + 0.05)
                rv3_note = f", rv3_20={rv3_20:.2f}≥1.00 (size=1.4x)"
            else:
                conf_f = max(0.35, base_conf - 0.04)
                rv3_note = f", rv3_20={rv3_20:.2f}<1.00 (size=0.6x)"
        conf = round(conf_f, 4)
        detections.append(
            AlphaLabDetection(
                signal_type="br_xd150_sicr_1630_mom_long" if is_long else "br_xd150_sicr_1630_mom_short",
                ticker=ticker,
                direction="long" if is_long else "short",
                entry_price=cur.close,
                target_price=round(cur.close * (1.007 if is_long else 0.993), 6),
                stop_price=round(cur.close * (0.995 if is_long else 1.005), 6),
                confidence_score=conf,
                reason_ru=(
                    f"Импульс {disp_root} 16:30 МСК по 3д USD/CNY-спреду к BR "
                    f"(r3d_diff={br_xd3:+.0f} б.п., 15:30→16:30={pre_bps:+.0f} б.п., "
                    f"sgn×xd≥{min_signed_br_xd3_bps:.0f}{rv3_note}, 0 весов/дат) — продолжение "
                    f"{'вверх (лонг' if is_long else 'вниз (шорт'}, 120м до 18:30)"
                ),
            )
        )
    return detections


def evaluate_pclv75_gapdn40_eq_1200_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_prev_clv: float = 0.75,
    max_gap_bps: float = -40.0,
    min_drop_bps: float = 100.0,
    max_drop_bps: float = 600.0,
    min_prev_hours: int = 5,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 71 zero-parameter Track ①+②+④ CORE-25 12:00 MSK prev_CLV>=0.75 & gap<=-40 fade long.

    Buys top-``max_per_day`` CORE-25 equities at ``12:00..12:05 MSK`` when prior-day regular-session
    close sat in the top 25% of its hourly-close range (``prev_clv >= 0.75``), overnight gap fell
    ``<= -40 bps``, and morning move ``10:00->12:00 MSK`` dropped in ``[-600, -100] bps``. Hold ``120m -> 14:00``.

    Validated on full 2024-2026 CORE-20 MOEX ISS 1h & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost):
    - ``n=99 (62d) ALL=+33.83 med=+27.1 TR=+37.32 OOS=+28.69 WR=62.5% PF=2.71 t=+4.20 WF5=5/5 D=0.32``
      ``c2x=+19.8 EXJ=+22.4 dr2=+21.3 dr3=+17.5 lodo=+26.7 loto=+27.5 DAY=+29.45 (P0=0.9998, P12=0.9726)``
      ``3/3 yrs+ (+40.0/+36.1/+28.7) TTL=+9.4(14) (h180=+19.5, d+10m=+23.2) breadth=13/20+``.
    - ``EX-NOV19=+33.83``, ``EX-APR09=+33.83``, ``EX-DEC15=+33.68 (OOS +22.21, 4/5, P0=0.9990)``,
      ``EX-MAC=+25.97 (4/5, P0=0.9962)``, ``CAP-2/d=+33.93 (5/5, D=0.29, P12=0.9820)``.
    - ``25/25 (100%)`` 2D plateau (``pclv 0.65..0.85 x gap -60..-20``); ``NOOV`` vs ``gap_dn50_morn_dn160``
      (``28/99``): ``n=71 (50d) ALL=+26.43 OOS=+28.64 PF=2.67 WF5=4/5 P0=0.9910 3/3 yrs+``.
    - Controls: ``PL pclv<=0.25`` +6.27 (2/5, c2x=-7.7, TTL=-30.8), ``PL gap>=+40&rm>=+100 S`` -17.09 (1/5).
    - CH 5m parity: ``gap_bp<=-40 n=1511 corr=+0.8400 Acc=87.2%``; ``prev_clv>=0.75 n=1750 corr=+0.6920 Acc=80.7%``.
      Strictly SHADOW 0/5.
    """
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_hours + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (720 <= cur_end_m <= 725):
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        prev_hrs_by_day: dict[str, dict[int, float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if open_1000 is None and 600 <= b_end_m <= 615:
                    open_1000 = b
                if 720 <= b_end_m <= 725:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk:
                for hr in range(10, 19):
                    if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                        prev_hrs_by_day.setdefault(d_iso, {})[hr] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or not prev_hrs_by_day:
            continue
        last_prev = max(prev_hrs_by_day)
        pts = [prev_hrs_by_day[last_prev][hr] for hr in sorted(prev_hrs_by_day[last_prev]) if 10 <= hr <= 18]
        if len(pts) < min_prev_hours:
            continue
        hi, lo = max(pts), min(pts)
        if hi - lo <= 1e-12:
            continue
        prev_clv = (pts[-1] - lo) / (hi - lo)
        prev_cl = pts[-1]
        if not math.isfinite(prev_clv) or prev_clv < min_prev_clv or prev_cl <= 0.0 or open_1000.close <= 0.0:
            continue
        gap_bps = (open_1000.close / prev_cl - 1.0) * 10_000.0
        drop_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not (math.isfinite(gap_bps) and math.isfinite(drop_bps)):
            continue
        if gap_bps > max_gap_bps or not (-max_drop_bps <= drop_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.66
            + 0.14 * min((abs(drop_bps) - min_drop_bps) / 160.0, 1.0)
            + 0.10 * min((prev_clv - min_prev_clv) / 0.25, 1.0),
        )
        # Iteration 72 zero-drop sizing (1m n=99 ALL / n=74 CAP2-CLEAN, miss_1m=0, no drops):
        # prev_r_day >= +150.0 bps -> size=1.4x (+0.05 conf), else size=0.6x (-0.04 conf).
        # ALL: 49/50 hi=+55.4 lo=+12.7 d=+8.56 P_cl=0.9996 corr=+0.01 WF3=[14.4,5.8,8.8] 3/3 yrs+.
        # CAP2-CLEAN: 37/37 hi=+45.8 lo=+10.3 d=+7.09 P_cl=0.9880 WF3=[8.0,3.7,12.5] 3/3 yrs+.
        # CH 5m parity: n=1560 corr=+0.9312 Prec=85.8% Rec=79.4% Acc=95.1%.
        pr_note = ""
        conf_f = base_conf
        if pts[0] > 0.0:
            prev_r_day_bps = (pts[-1] / pts[0] - 1.0) * 10_000.0
            if math.isfinite(prev_r_day_bps):
                if prev_r_day_bps >= 150.0:
                    conf_f = min(0.95, base_conf + 0.05)
                    pr_note = f", prev_r_day={prev_r_day_bps:+.0f}бп≥150 (size=1.4x)"
                else:
                    conf_f = max(0.35, base_conf - 0.04)
                    pr_note = f", prev_r_day={prev_r_day_bps:+.0f}бп<150 (size=0.6x)"
        conf = round(conf_f, 4)
        candidates.append(
            (
                abs(drop_bps),
                AlphaLabDetection(
                    signal_type="pclv75_gapdn40_eq_1200_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Выкуп CORE-25 12:00 МСК после сильного закрытия пред. дня "
                        f"(prev_CLV={prev_clv:.2f}≥{min_prev_clv:.2f}, гэп={gap_bps:+.0f}бп≤{max_gap_bps:.0f}, "
                        f"10:00→12:00={drop_bps:+.0f}бп{pr_note}, 0 весов/дат) — отскок вверх (лонг, 120м до 14:00)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda item: (-item[0], item[1].ticker))
    return [det for _, det in candidates[:max_per_day]]


def _compute_causal_ret_1d_bps(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    min_prev_bars_per_day: int = 12,
) -> float | None:
    """Compute strictly causal 1-session close-to-close return (``close[-1]/close[-2]-1``, bps)."""
    prev_b10_by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if d_iso < day_msk and 600 <= b_end_m <= 1125 and math.isfinite(b.close) and b.close > 0.0:
            prev_b10_by_day.setdefault(d_iso, {})[((b_end_m + 9) // 10) * 10] = float(b.close)
    close_hist: list[float] = []
    for d_iso in sorted(prev_b10_by_day):
        d_map = prev_b10_by_day[d_iso]
        if len(d_map) < min_prev_bars_per_day:
            continue
        close_hist.append(d_map[max(d_map)])
    if len(close_hist) < 2 or close_hist[-2] <= 0.0:
        return None
    val = (close_hist[-1] / close_hist[-2] - 1.0) * 10_000.0
    return val if math.isfinite(val) else None


def evaluate_ri_lag150_brbm_1630_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_ri_r5d_diff_bps: float = -150.0,
    min_drop_bps: float = 45.0,
    max_drop_bps: float = 500.0,
    min_prev_bars_per_day: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 72 zero-parameter Track ①+②+③+⑦ BR/BM 16:30 MSK RI-lag 5d fade long.

    Buys causal monthly front ``BR``/``BM`` at ``16:30..16:35 MSK`` on non-CBR weekdays when
    ``16:00->16:30 MSK`` fell in ``[-500, -45] bps`` and the 5-day return spread against causal
    quarterly front ``RI`` satisfies ``ret_5d[root] - ret_5d[RI] <= -150.0 bps``. Hold ``120m -> 18:30``.

    Validated on 3-yr real MOEX ISS 1m bars (``11.5 bps`` cost, EX-CBR, Iter 72):
    - ``n=35 (27d, miss=4) ALL=+44.04 med=+49.9 TR=+51.95 OOS=+32.17 WR=85.7% PF=4.23 t=+3.78``
      ``WF5=5/5 D=0.22 c2x=+32.5 EXJ=+46.5 EXM=+42.9(5/5) EXTHU=+41.4(5/5) dr2=+35.0 dr3=+32.0``
      ``lodo=+38.0 loto=+31.9 DAY=+41.23 (P0=0.9976, P12=0.9790) 3/3 yrs+ (+25.8/+12.7/+56.2)``
      ``TTL=+28.4(10) BM:+31.9(14)/BR:+52.1(21)``.
    - Delays all ``5/5``: ``d+5m=+41.3 | d+10m=+41.4 | d+20m=+41.0``. Bell ``5/5+``; ``7/7 xd`` plateau.
    - Buckets: ``xd<=-150: +44.0(35)`` vs ``-150<xd<=0: +20.9(5)`` vs ``xd>0: +21.7(22)``.
    - Confirmed by ``MX`` peer (``ALL=+40.4 WF5=5/5 TTL=+33.8(11)``).
    - Exact NOOV vs ``crxd100_1620_L`` (10/35): ``n=25 ALL=+38.38 WF5=5/5 TTL=+26.5(8)``;
      vs ``rsk60_1600_L`` (3/35): ``n=32 ALL=+49.40 WF5=5/5``.
    - CH 5m->10m parity: ``n=52 corr=+0.6635 Prec=85.0% Rec=73.9% Acc=82.7%``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    ri_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        if _is_cbr_forts_root(inst_u, "RI"):
            ri_groups.append((inst_u, day_msk, bars))
            continue
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (990 <= cur_end_m <= 995):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_msk, bars))

    if not fut_groups or not ri_groups:
        return []
    ri_picked = _select_front_forts_contract(ri_groups)
    if ri_picked is None:
        return []
    _, ri_bars = ri_picked

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1600: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 950 <= b_end_m <= 965:
                bar_1600 = b
            if 990 <= b_end_m <= 995:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1600 is None or bar_1600.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1600.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_drop_bps <= pre_bps <= -min_drop_bps):
            continue
        r5_root = _compute_causal_ret_5d_bps(bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        r5_ri = _compute_causal_ret_5d_bps(ri_bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        if r5_root is None or r5_ri is None:
            continue
        xd5 = r5_root - r5_ri
        if not math.isfinite(xd5) or xd5 > max_ri_r5d_diff_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.67
                + 0.13 * min((abs(pre_bps) - min_drop_bps) / 100.0, 1.0)
                + 0.10 * min((max_ri_r5d_diff_bps - xd5) / 200.0, 1.0),
            ),
            4,
        )
        # Iter 73 zero-drop CH-parity sizing: prior-day close-to-close selloff r1d <= -50 bps -> 1.4x,
        # > -50 bps -> 0.6x, fallback 1.0x when <2 prior days (20/15, Δ=+15.24, P=0.9976, WF3=3/3,
        # 3/3 yrs+, d10=+19.1, TTL=+7.8(10), CH n=59 corr=+0.6926 Acc=84.7%).
        r1_root = _compute_causal_ret_1d_bps(bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        size_note = ""
        if r1_root is not None:
            if r1_root <= -50.0:
                conf = round(min(0.95, conf + 0.05), 4)
                size_note = f", r1d={r1_root:+.0f}бп≤-50 (size=1.4x)"
            else:
                conf = round(max(0.55, conf - 0.04), 4)
                size_note = f", r1d={r1_root:+.0f}бп>-50 (size=0.6x)"
        detections.append(
            AlphaLabDetection(
                signal_type="ri_lag150_brbm_1630_fade_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Выкуп {root} 16:30 МСК после 5д отставания от RI "
                    f"(r5d_diff={xd5:+.0f}бп≤{max_ri_r5d_diff_bps:.0f}, "
                    f"16:00→16:30={pre_bps:+.0f}бп, не-ЦБ, 0 весов/дат{size_note}) — отскок вверх (лонг, 120м до 18:30)"
                ),
            )
        )
    return detections


def evaluate_ri_lag150_brbm_1030_mom_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_ri_r5d_diff_bps: float = -150.0,
    min_drop_bps: float = 35.0,
    max_drop_bps: float = 500.0,
    min_prev_bars_per_day: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 72 zero-parameter Track ①+②+③+⑦ BR/BM 10:30 MSK RI-lag 5d momentum short.

    Shorts causal monthly front ``BR``/``BM`` at ``10:30..10:35 MSK`` on non-CBR weekdays when
    ``10:00->10:30 MSK`` fell in ``[-500, -35] bps`` and the 5-day return spread against causal
    quarterly front ``RI`` satisfies ``ret_5d[root] - ret_5d[RI] <= -150.0 bps``. Hold ``120m -> 12:30``.

    Validated on 3-yr real MOEX ISS 1m bars (``11.5 bps`` cost, EX-CBR, Iter 72):
    - ``n=31 (26d, miss=8) ALL=+54.4 med=+36.8 TR=+63.2 OOS=+42.2 WR=61.5% PF=3.02 t=+2.99``
      ``WF5=5/5 D=0.22 3/3 yrs+ (+36.6/+41.0/+63.3) DAY=+54.0 (P0=0.9972, P12=0.9860)``
      ``EXM=+58.9(5/5) EXTHU=+58.6(5/5) ALTH(60m)=+24.2(5/5) dr2=+35.2 dr3=+30.2``
      ``TTL=+34.6(9) BM:+46.8(15)/BR:+61.5(16)``.
    - Controls: ``OPPXD=-10.4 (1/5, +64.8 bp spread!)``, ``FLIP=-77.4 (0/5)``, ``UNCND=+28.1``.
    - Bell ``5/5+`` (``10:10..10:50: +21.0/+37.2/+37.9/+20.3/+12.3``).
    - Exact NOOV vs ``rvrk70_brbm_1110_fade_short`` (1/31): ``n=30 ALL=+57.13 OOS=+37.96 WF5=5/5``
      ``P0=0.9996 P12=0.9910 TTL=+34.6(9)``.
    - CH 5m->10m parity: ``n=52 corr=+0.6635 Prec=85.0% Rec=73.9% Acc=82.7%``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    ri_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    gd_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        if _is_cbr_forts_root(inst_u, "RI"):
            ri_groups.append((inst_u, day_msk, bars))
            continue
        if _is_cbr_forts_root(inst_u, "GD"):
            gd_groups.append((inst_u, day_msk, bars))
            continue
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (630 <= cur_end_m <= 635):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_msk, bars))

    if not fut_groups or not ri_groups:
        return []
    ri_picked = _select_front_forts_contract(ri_groups)
    if ri_picked is None:
        return []
    _, ri_bars = ri_picked
    gd_picked = _select_front_forts_contract(gd_groups) if gd_groups else None
    gd_bars = gd_picked[1] if gd_picked is not None else None

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1000: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 590 <= b_end_m <= 605:
                bar_1000 = b
            if 630 <= b_end_m <= 635:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1000 is None or bar_1000.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1000.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_drop_bps <= pre_bps <= -min_drop_bps):
            continue
        r5_root = _compute_causal_ret_5d_bps(bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        r5_ri = _compute_causal_ret_5d_bps(ri_bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        if r5_root is None or r5_ri is None:
            continue
        xd5 = r5_root - r5_ri
        if not math.isfinite(xd5) or xd5 > max_ri_r5d_diff_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.67
                + 0.13 * min((abs(pre_bps) - min_drop_bps) / 100.0, 1.0)
                + 0.10 * min((max_ri_r5d_diff_bps - xd5) / 200.0, 1.0),
            ),
            4,
        )
        # Iter 73 zero-drop CH-parity sizing: gold 5d outperformance vs oil (r5d[GD]-r5d[root]) >= 450 bps
        # -> 1.4x, < 450 bps -> 0.6x, fallback 1.0x when GD history unavailable (21/10, Δ=+17.06, P=0.9862,
        # flat plateau 350..550, WF3=3/3, 3/3 yrs+, d10=+17.5, TTL=+24.7(9), CH n=52 corr=+0.7623 Acc=84.6%).
        size_note = ""
        if gd_bars is not None:
            r5_gd = _compute_causal_ret_5d_bps(gd_bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
            if r5_gd is not None and math.isfinite(r5_gd):
                gd_xd5 = r5_gd - r5_root
                if gd_xd5 >= 450.0:
                    conf = round(min(0.95, conf + 0.05), 4)
                    size_note = f", gd_xd5={gd_xd5:+.0f}бп≥450 (size=1.4x)"
                else:
                    conf = round(max(0.55, conf - 0.04), 4)
                    size_note = f", gd_xd5={gd_xd5:+.0f}бп<450 (size=0.6x)"
        detections.append(
            AlphaLabDetection(
                signal_type="ri_lag150_brbm_1030_mom_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Импульс вниз {root} 10:30 МСК при 5д отставании от RI "
                    f"(r5d_diff={xd5:+.0f}бп≤{max_ri_r5d_diff_bps:.0f}, "
                    f"10:00→10:30={pre_bps:+.0f}бп, не-ЦБ, 0 весов/дат{size_note}) — продолжение вниз (шорт, 120м до 12:30)"
                ),
            )
        )
    return detections


def evaluate_prng125_pclv75_eq_1300_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_prev_rng_cl: float = 1.25,
    min_prev_clv: float = 0.75,
    min_drop_bps: float = 100.0,
    max_drop_bps: float = 600.0,
    min_prev_hours: int = 5,
    min_hist_days: int = 15,
    min_10m_points: int = 10,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 72 zero-parameter Track ①+②+④ CORE-25 13:00 MSK range/CLV fade long.

    Buys top-``max_per_day`` CORE-25 equities at ``13:00..13:05 MSK`` on non-CBR weekdays when
    prior-day range expanded (``prev_rng_cl >= 1.25`` vs trailing 20d median), prior close sat in
    the top 25% of its hourly range (``prev_clv >= 0.75``), and ``12:00->13:00 MSK`` fell in
    ``[-600, -100] bps``. Hold ``120m -> 15:00 MSK``.

    Iter 73 parity fix: anchor aligned to ``bar_1200`` (``12:00->13:00 MSK``, matching the exact
    validated ``b12->b13`` 1m backtest ``n=40 ALL=+36.90`` vs drifted ``11:00->13:00`` ``n=58 +18.59``),
    plus zero-drop sizing on causal 3-day close-to-close return ``ret_3d <= 0.0 bps`` (``1.4x``/``0.6x``,
    fallback ``1.0x``; ``14/26 hi=+103.5 lo=+1.1 Δ=+14.21 P=0.9960 d10=+18.6 WF3=3/3 3/3 yrs+``,
    CH ``n=1500 corr=+0.9725 Prec=95.3% Rec=94.9% Acc=94.9%``).

    Validated on full 2024-2026 CORE-20 MOEX ISS 1h & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost):
    - ``CAP-2/d EX-EQ``: ``n=40 (27d) ALL=+36.90 med=+27.1 TR=+43.54 OOS=+26.96 WR=62.5% PF=2.96``
      ``t=+3.11 WF5=5/5 D=0.28 c2x=+22.9 EXJ=+32.1 dr2=+25.6 dr3=+19.4 lodo=+31.5 loto=+32.3``
      ``DAY=+28.07 (P0=0.9726, P12=0.8768) 3/3 yrs+ (+37.7/+27.3/+48.0)``.
    - Uncapped ``EX-EQ``: ``n=58 ALL=+50.29 OOS=+61.49 WR=75.0% PF=7.72 WF5=5/5``; ``EX-JUL21 n=50``
      ``ALL=+39.08 D=0.26 WF5=5/5``. Disjoint ``prng`` ablation: ``<1.00 OOS=-8.5``, ``1.00..1.25``
      ``OOS=-50.1``, ``>=1.25 OOS=+61.5``; ``PL pclv<=0.25`` -5.58 (2/5, DAY=-29.82).
    - ``20/20`` 2D plateau PASS; ``5/5`` 1m bell (``12:40..13:20: +14.3/+13.9/+39.8/+39.0/+23.0``).
    - Overlap vs ``pclv75_gapdn40_eq_1200_fade_long``: ``1/58 (1.7%)``.
    - CH 5m parity: ``prev_rng_cl>=1.25 n=1180 corr=+0.8958 Acc=90.1%``; ``prev_clv>=0.75``
      ``n=1560 corr=+0.8166 Acc=85.8%``. Caveat: small ``TTL=-1.9(3)``. Strictly SHADOW 0/5.
    """
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_hours + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (780 <= cur_end_m <= 785):
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1200: TradeBar5m | None = None
        prev_hrs_by_day: dict[str, dict[int, float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if 710 <= b_end_m <= 725:
                    bar_1200 = b
                if 780 <= b_end_m <= 785:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk:
                for hr in range(10, 19):
                    if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                        prev_hrs_by_day.setdefault(d_iso, {})[hr] = float(b.close)
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1200 is None or not prev_hrs_by_day:
            continue
        last_prev = max(prev_hrs_by_day)
        pts = [prev_hrs_by_day[last_prev][hr] for hr in sorted(prev_hrs_by_day[last_prev]) if 10 <= hr <= 18]
        if len(pts) < min_prev_hours:
            continue
        hi, lo = max(pts), min(pts)
        if hi - lo <= 1e-12 or bar_1200.close <= 0.0:
            continue
        prev_clv = (pts[-1] - lo) / (hi - lo)
        if not math.isfinite(prev_clv) or prev_clv < min_prev_clv:
            continue
        prev_rng_cl = _compute_prev_rng_cl_10m(
            bars,
            day_msk,
            long_days=20,
            min_hist_days=min_hist_days,
            min_10m_points=min_10m_points,
        )
        if prev_rng_cl is None or prev_rng_cl < min_prev_rng_cl:
            continue
        drop_bps = (cur.close / bar_1200.close - 1.0) * 10_000.0
        if not math.isfinite(drop_bps) or not (-max_drop_bps <= drop_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.66
                + 0.14 * min((abs(drop_bps) - min_drop_bps) / 160.0, 1.0)
                + 0.10 * min((prev_rng_cl - min_prev_rng_cl) / 0.80, 1.0),
            ),
            4,
        )
        valid_closes: list[float] = []
        for d_iso in sorted(prev_hrs_by_day):
            d_pts = [prev_hrs_by_day[d_iso][hr] for hr in sorted(prev_hrs_by_day[d_iso]) if 10 <= hr <= 18]
            if len(d_pts) >= min_prev_hours and d_pts[-1] > 0.0:
                valid_closes.append(d_pts[-1])
        ret_3d_bps: float | None = None
        if len(valid_closes) >= 4 and valid_closes[-4] > 0.0:
            val_r3d = (valid_closes[-1] / valid_closes[-4] - 1.0) * 10_000.0
            if math.isfinite(val_r3d):
                ret_3d_bps = val_r3d
        size_note = ""
        if ret_3d_bps is not None:
            if ret_3d_bps <= 0.0:
                conf = round(min(0.95, conf + 0.05), 4)
                size_note = f", r3d={ret_3d_bps:+.0f}бп≤0 (size=1.4x)"
            else:
                conf = round(max(0.55, conf - 0.04), 4)
                size_note = f", r3d={ret_3d_bps:+.0f}бп>0 (size=0.6x)"
        candidates.append(
            (
                abs(drop_bps),
                AlphaLabDetection(
                    signal_type="prng125_pclv75_eq_1300_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Выкуп CORE-25 13:00 МСК после широкого сильного пред. дня "
                        f"(prev_rng={prev_rng_cl:.2f}≥{min_prev_rng_cl:.2f}, "
                        f"prev_CLV={prev_clv:.2f}≥{min_prev_clv:.2f}, "
                        f"12:00→13:00={drop_bps:+.0f}бп, не-ЦБ, 0 весов/дат{size_note}) — отскок вверх (лонг, 120м до 15:00)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda item: (-item[0], item[1].ticker))
    return [det for _, det in candidates[:max_per_day]]


def _compute_er_am12_10m(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    min_points: int = 6,
) -> float | None:
    """Compute causal morning Kaufman Efficiency Ratio on 10m closes ``10:00..12:00 MSK``."""
    am_10m: dict[int, float] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != day_msk:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= b_end_m <= 720 and math.isfinite(b.close) and b.close > 0.0:
            am_10m[((b_end_m + 9) // 10) * 10] = float(b.close)
    if len(am_10m) < min_points:
        return None
    pxs = [am_10m[k] for k in sorted(am_10m)]
    denom = sum(abs(pxs[i] - pxs[i - 1]) for i in range(1, len(pxs)))
    if denom <= 1e-12:
        return None
    val = abs(pxs[-1] - pxs[0]) / denom
    return val if math.isfinite(val) else None


def evaluate_cr_lag100_brbm_1100_mom_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_cr_r3d_diff_bps: float = -100.0,
    min_drop_bps: float = 40.0,
    max_drop_bps: float = 500.0,
    min_prev_bars_per_day: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 74 zero-parameter Track ①+②+③+⑦ BR/BM 11:00 MSK CR-lag 3d momentum short.

    Shorts causal monthly front ``BR``/``BM`` at ``11:00..11:05 MSK`` on non-CBR weekdays when
    ``10:30->11:00 MSK`` fell in ``[-500, -40] bps`` and the 3-session return spread against
    causal quarterly front ``CR`` (CNY/RUB) satisfies ``ret_3d[root] - ret_3d[CR] <= -100.0 bps``.
    Hold ``120m -> 13:00 MSK`` (zero clearing exposure).

    Validated on 3-yr real MOEX ISS 1m bars (``11.5 bps`` cost, EX-CBR, Iter 74):
    - ``n=30 (25d, miss_1m=4) ALL=+62.62 med=+60.2 TR=+69.37 OOS=+52.49 WR=83.3% PF=8.73 t=+4.05``
      ``WF5=5/5 D=0.23 2x=+51.1 DAY=+58.07 (P0=1.0000, P12=0.9990) dr2=+44.6 dr3=+35.8``
      ``EXM=+60.7 EX-THU=+64.4 TTL=+59.5(5) BM:+36.9(10)/BR:+75.5(20) 3/3 yrs+ (+46.4/+60.9/+66.6)``.
    - ``h60:+42.6(5/5) | h90:+45.4(4/5) | h120:+62.6(5/5)``; ``d+10m=+30.3(4/5), d+20m=+45.8(5/5)``.
    - Controls: ``OPPXD=+2.2(19,2/5)``, ``FLIP=-85.6``, ``UNCOND=+33.0(60)``; ``6/6 xd`` plateau
      (``0..250: +55.0..+70.8``), ``4/4 pre_bps`` plateau (``-30..-50``, all ``5/5``), ``5/5`` bell.
    - ``0/30`` overlap vs ``rvrk70_brbm_1110_fade_short``; ``NOOV +51.1..+73.5 (5/5)`` vs all others.
    - CH 5m->10m parity: ``n=56 corr=+0.7469 Prec=77.3% Rec=85.0% Acc=85.7%``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    cr_groups: list[tuple[str, str, list[TradeBar5m]]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 25:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        if _is_cbr_forts_root(inst_u, "CR"):
            cr_groups.append((inst_u, day_msk, bars))
            continue
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (660 <= cur_end_m <= 665):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_msk, bars))

    if not fut_groups or not cr_groups:
        return []
    cr_picked = _select_front_forts_contract(cr_groups)
    if cr_picked is None:
        return []
    _, cr_bars = cr_picked

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1030: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 620 <= b_end_m <= 635:
                bar_1030 = b
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1030 is None or bar_1030.close <= 0.0:
            continue
        pre_bps = (cur.close / bar_1030.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_drop_bps <= pre_bps <= -min_drop_bps):
            continue
        r3_root = _compute_causal_ret_3d_bps(bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        r3_cr = _compute_causal_ret_3d_bps(cr_bars, day_msk, min_prev_bars_per_day=min_prev_bars_per_day)
        if r3_root is None or r3_cr is None:
            continue
        xd3 = r3_root - r3_cr
        if not math.isfinite(xd3) or xd3 > max_cr_r3d_diff_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.90,
            0.68
            + 0.14 * min((abs(pre_bps) - min_drop_bps) / 100.0, 1.0)
            + 0.08 * min((max_cr_r3d_diff_bps - xd3) / 200.0, 1.0),
        )
        # Iteration 78 zero-drop sizing: ALL6 breadth_down >= 0.60 (up_frac <= 0.40 at 11:00 MSK)
        # 1m (n=22, miss=3): base=+47.0 -> w=+61.5 (d=+14.50, P=0.9922, WF3=[+20.5,+5.9,+14.0],
        # yrs={25:+13.7,26:+12.1}, d10d=+12.8, ttl(4)=+21.0, hi(11)=+90.4 vs lo(10)=+13.6);
        # 4/4 plateau (0.50..0.80); CH 5m->10m parity: n=43 corr=+0.9236 P=94.4% R=85.0% A=90.7%.
        br6_up = _compute_all6_intraday_breadth(bars_by_inst, day_msk, 660, min_roots=5)
        if br6_up is None:
            conf = round(base_conf, 4)
            size_note = ""
        elif br6_up <= 0.40:
            conf = round(min(0.95, base_conf + 0.05), 4)
            size_note = f", увер. повыш. 1.4x (ALL6 вниз={1.0 - br6_up:.0%}≥60%)"
        else:
            conf = round(max(0.35, base_conf - 0.05), 4)
            size_note = f", увер. пониж. 0.6x (ALL6 вниз={1.0 - br6_up:.0%}<60%)"
        detections.append(
            AlphaLabDetection(
                signal_type="cr_lag100_brbm_1100_mom_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Импульс вниз {root} 11:00 МСК при 3д отставании от CR "
                    f"(r3d_diff={xd3:+.0f}бп≤{max_cr_r3d_diff_bps:.0f}, "
                    f"10:30→11:00={pre_bps:+.0f}бп{size_note}, не-ЦБ, 0 весов/дат) — продолжение вниз (шорт, 120м до 13:00)"
                ),
            )
        )
    return detections


def evaluate_r1d100_gapdn40_eq_1500_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_prev_r1d_bps: float = -100.0,
    max_gap_bps: float = -40.0,
    min_drop_bps: float = 120.0,
    max_drop_bps: float = 600.0,
    min_prev_hours: int = 5,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 74 zero-parameter Track ①+②+④ CORE-25 15:00 MSK selloff dip fade long.

    Buys top-``max_per_day`` CORE-25 equities at ``15:00..15:05 MSK`` on non-CBR weekdays when
    the prior session closed down ``prev_r1d_cc <= -100.0 bps``, today gapped down
    ``gap <= -40.0 bps``, and ``13:00->15:00 MSK`` fell in ``[-600, -120] bps``.
    Hold ``180m -> 18:00 MSK`` (zero clearing exposure).

    Validated on full 2024-2026 CORE-20 1h & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost, Iter 74):
    - ``CAP-2/d EX-EQ``: ``n=65 (43d) ALL=+63.17 med=+26.4 TR=+81.58 OOS=+35.55 WR=57.7% PF=2.09``
      ``t=+3.14 WF5=5/5 D=0.37 2x=+49.2 DAY=+57.91 (P0=0.9977, P12=0.9870) dr2=+38.2 dr3=+27.1``
      ``EXM=+85.4 breadth=12/17 TTL=+126.1(4) 3/3 yrs+ (+112.9/+26.6/+24.8)``.
    - ``EX-2024-06-20``: ``n=63 ALL=+48.9 OOS=+35.6 WF5=4/5``; ``d+10m=+56.1(5/5) | d+20m=+50.6(5/5)``.
    - Plateau ``r1d -50..-150``: ``+61.8(5/5) / +63.2(5/5) / +58.3(4/5)``. Sharp ``15:00`` bell
      (``14:00=-29.8, 16:00=-12.1``). Controls: ``OPP_R1D OOS=-13.5``, ``UNCOND OOS=-1.1``.
    - Orthogonal: ``1/65 (1.5%)`` vs ``EQ1200``, ``0/65 (0.0%)`` vs ``EQ1300``, ``0%`` vs ``beta_1500``.
    - CH 5m parity: ``r1d<=-100 corr=+0.8584 Acc=91.5%``, ``gap<=-40 corr=+0.8908 Acc=94.6%``.
      Strictly SHADOW 0/5.
    """
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_hours + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        bar_1300: TradeBar5m | None = None
        prev_hrs_by_day: dict[str, dict[int, float]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if open_1000 is None and 600 <= b_end_m <= 615:
                    open_1000 = b
                if 770 <= b_end_m <= 785:
                    bar_1300 = b
                if 900 <= b_end_m <= 905:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk:
                for hr in range(10, 19):
                    if hr * 60 - 10 <= b_end_m <= hr * 60 + 5:
                        prev_hrs_by_day.setdefault(d_iso, {})[hr] = float(b.close)
        if (
            today_triggers != 1
            or first_trigger_ts != cur.ts
            or open_1000 is None
            or bar_1300 is None
            or open_1000.close <= 0.0
            or bar_1300.close <= 0.0
        ):
            continue
        valid_closes: list[float] = []
        for d_iso in sorted(prev_hrs_by_day):
            pts = [prev_hrs_by_day[d_iso][hr] for hr in sorted(prev_hrs_by_day[d_iso]) if 10 <= hr <= 18]
            if len(pts) >= min_prev_hours and pts[-1] > 0.0:
                valid_closes.append(pts[-1])
        if len(valid_closes) < 2 or valid_closes[-2] <= 0.0:
            continue
        prev_r1d_bps = (valid_closes[-1] / valid_closes[-2] - 1.0) * 10_000.0
        gap_bps = (open_1000.close / valid_closes[-1] - 1.0) * 10_000.0
        drop_bps = (cur.close / bar_1300.close - 1.0) * 10_000.0
        if not (math.isfinite(prev_r1d_bps) and math.isfinite(gap_bps) and math.isfinite(drop_bps)):
            continue
        if prev_r1d_bps > max_prev_r1d_bps or gap_bps > max_gap_bps:
            continue
        if not (-max_drop_bps <= drop_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.67
                + 0.13 * min((abs(drop_bps) - min_drop_bps) / 160.0, 1.0)
                + 0.10 * min((max_prev_r1d_bps - prev_r1d_bps) / 200.0, 1.0),
            ),
            4,
        )
        candidates.append(
            (
                abs(drop_bps),
                AlphaLabDetection(
                    signal_type="r1d100_gapdn40_eq_1500_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Выкуп CORE-25 15:00 МСК после слабого пред. дня и гэпа вниз "
                        f"(r1d={prev_r1d_bps:+.0f}бп≤{max_prev_r1d_bps:.0f}, гэп={gap_bps:+.0f}бп≤{max_gap_bps:.0f}, "
                        f"13:00→15:00={drop_bps:+.0f}бп, не-ЦБ, 0 весов/дат) — отскок вверх (лонг, 180м до 18:00)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda item: (-item[0], item[1].ticker))
    return [det for _, det in candidates[:max_per_day]]


def _compute_core25_cs_iqr_ratio(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    day_msk: str,
    *,
    kind: str,
    lookback_days: int = 20,
    min_hist_days: int = 15,
    min_syms: int = 12,
    min_prev_hours: int = 5,
) -> float | None:
    """Compute causal CORE-25 cross-sectional IQR ratio of prior-day RSK or RSJ vs trailing median.

    Follows Babiak, Barunik & Kurka (2026) "Skewness Dispersion and Stock Market Returns":
    for each prior weekday ``d_iso < day_msk``, takes each CORE-25 stock's previous valid
    weekday hourly-close realized skewness (``kind="rsk"``) or realized semivariance asymmetry
    (``kind="rsj"``) over ``10:00..18:00 MSK``, computes ``IQR = q75 - q25`` across at least
    ``min_syms`` tickers, and divides today's causal IQR by the median of the preceding
    ``lookback_days`` IQRs (requiring at least ``min_hist_days`` observations).
    Uses pure Python stdlib only and matches the 35-day live evaluator window even around holidays.
    """
    all_days: set[str] = set()
    hrs_by_sym_day: dict[str, dict[str, dict[int, float]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        day_map: dict[str, dict[int, float]] = {}
        for b in bars_by_inst[inst]:
            if not (math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0):
                continue
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            if d_iso >= day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if not (601 <= b_end_m <= 1085):
                continue
            hr_bucket = ((b_end_m + 59) // 60) * 60
            if 660 <= hr_bucket <= 1080:
                day_map.setdefault(d_iso, {})[hr_bucket] = float(b.close)
                all_days.add(d_iso)
        if day_map:
            hrs_by_sym_day[inst_u] = day_map

    sorted_days = sorted(all_days)
    if not sorted_days:
        return None

    def _stat_from_closes(closes: list[float]) -> float | None:
        if len(closes) < min_prev_hours:
            return None
        lrs = [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes))]
        rv = sum(x * x for x in lrs)
        if rv <= 1e-12:
            return None
        if kind == "rsk":
            return (math.sqrt(len(lrs)) * sum(x * x * x for x in lrs)) / (rv ** 1.5)
        if kind == "rsj":
            return (sum(x * x for x in lrs if x > 0.0) - sum(x * x for x in lrs if x < 0.0)) / rv
        raise ValueError(f"Unsupported CS dispersion kind: {kind!r}")

    vals_by_day: dict[str, list[float]] = {d_iso: [] for d_iso in sorted_days}
    cur_vals: list[float] = []
    for day_map in hrs_by_sym_day.values():
        last_val: float | None = None
        for d_iso in sorted_days:
            if last_val is not None:
                vals_by_day[d_iso].append(last_val)
            hm = day_map.get(d_iso)
            if hm:
                closes = [hm[k] for k in sorted(hm) if 660 <= k <= 1080 and hm[k] > 0.0]
                v = _stat_from_closes(closes)
                if v is not None and math.isfinite(v):
                    last_val = v
        if last_val is not None:
            cur_vals.append(last_val)

    if len(cur_vals) < min_syms:
        return None
    cur_vals.sort()
    cur_iqr = cur_vals[int(0.75 * len(cur_vals))] - cur_vals[int(0.25 * len(cur_vals))]
    iqr_hist: list[float] = []
    for d_iso in sorted_days:
        arr = vals_by_day[d_iso]
        if len(arr) >= min_syms:
            arr.sort()
            iqr_hist.append(arr[int(0.75 * len(arr))] - arr[int(0.25 * len(arr))])
    if len(iqr_hist) < min_hist_days:
        return None
    tail = sorted(iqr_hist[-lookback_days:])
    n_t = len(tail)
    med = tail[n_t // 2] if n_t % 2 == 1 else 0.5 * (tail[n_t // 2 - 1] + tail[n_t // 2])
    if med <= 1e-9 or not math.isfinite(med):
        return None
    ratio = cur_iqr / med
    return ratio if math.isfinite(ratio) else None


def evaluate_cs_rsj_iqr_lo80_eq_1200_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_cs_rsj_iqr_ratio: float = 0.80,
    min_drop_bps: float = 120.0,
    max_drop_bps: float = 600.0,
    min_prev_hours: int = 5,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 75 zero-parameter Track ①+②+④ CORE-25 12:00 MSK CS-RSJ-dispersion dip fade long.

    Triggers at ``12:00..12:05 MSK`` on non-CBR weekdays (empty slot!) when the causal CORE-25
    cross-sectional IQR ratio of prior-day realized semivariance asymmetry (``RSJ``) is
    compressed (``cs_rsj_iqr_rat <= 0.80`` vs trailing 20-day median), and buys top-``max_per_day``
    CORE-25 selloffs with ``10:00->12:00 MSK`` in ``[-600, -120] bps`` (hold ``180m -> 15:00 MSK``).

    Validated on full 2024-2026 CORE-20 1h & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost, Iter 75):
    - ``CAP-2/d EX-EQ (h180)``: ``n=189 (116d) ALL=+21.7 med=+27.2 TR=+14.8 OOS=+31.9 WR=64.5%``
      ``PF=2.13 t=+2.29 WF5=5/5 D=0.14 dr2=+14.8 dr3=+12.7 EXM=+22.5 d10=+17.8 br=15/18``
      ``DAY=+23.6 (P0=0.978, P12=0.845) TTL=+42.6(14) 3/3 yrs+ (+13.7/+27.4/+26.6)``.
    - Native ``h120``: ``ALL=+17.8 TR=+14.5 OOS=+22.6 WR=57.9% PF=1.72 WF5=5/5 TTL=+45.5(14)``;
      ``h60``: ``ALL=+15.8 OOS=+16.6 WF5=5/5``.
    - ``20/20`` 2D plateau green; sharp ``12:00`` bell (``11:00=-1.5, 13:00=-19.0``).
      Controls: ``OPP(>=1.20)=-15.7 (0/5)``, ``MID=-6.1``, ``UNCOND=+0.3``, ``FLIP=-49.7 (0/5)``.
    - Strict ``NOOV`` (excl. EQ12/13/15/gd50): ``n=133 ALL=+19.9 TR=+15.4 OOS=+26.4 WF5=4/5 3/3 yrs+``.
    - CH 5m->1h parity (60d): ``corr=+0.8158 TP=18 FP=7 FN=6 TN=29 Prec=72.0% Rec=75.0% Acc=78.3%``.
      Caveat: ``2x cost (28 bp) = +7.7 (OOS +17.9)`` -> strictly SHADOW 0/5.
    """
    day_msk: str | None = None
    raw_candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_hours + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        d_cur = msk.strftime("%Y-%m-%d")
        if d_cur in cbr_key_rate_dates:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (720 <= cur_end_m <= 725):
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != d_cur:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 720 <= b_end_m <= 725:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or open_1000.close <= 0.0:
            continue
        drop_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not math.isfinite(drop_bps) or not (-max_drop_bps <= drop_bps <= -min_drop_bps):
            continue
        day_msk = d_cur
        raw_candidates.append(
            (
                abs(drop_bps),
                AlphaLabDetection(
                    signal_type="cs_rsj_iqr_lo80_eq_1200_fade_long",
                    ticker=inst_u.split("_", maxsplit=1)[0],
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=0.0,
                    reason_ru=f"{drop_bps:+.0f}",
                ),
            )
        )
    if not raw_candidates or day_msk is None:
        return []
    cs_ratio = _compute_core25_cs_iqr_ratio(
        bars_by_inst,
        day_msk,
        kind="rsj",
        min_prev_hours=min_prev_hours,
    )
    if cs_ratio is None or cs_ratio > max_cs_rsj_iqr_ratio:
        return []
    final_dets: list[tuple[float, AlphaLabDetection]] = []
    for abs_drop, det in raw_candidates:
        conf = round(
            min(
                0.90,
                0.62
                + 0.14 * min((max_cs_rsj_iqr_ratio - cs_ratio) / max(max_cs_rsj_iqr_ratio, 1e-6), 1.0)
                + 0.12 * min((abs_drop - min_drop_bps) / 180.0, 1.0),
            ),
            4,
        )
        final_dets.append(
            (
                abs_drop,
                AlphaLabDetection(
                    signal_type=det.signal_type,
                    ticker=det.ticker,
                    direction=det.direction,
                    entry_price=det.entry_price,
                    target_price=det.target_price,
                    stop_price=det.stop_price,
                    confidence_score=conf,
                    reason_ru=(
                        f"Сжатая кросс-секционная дисперсия RSJ (CORE-25 IQR_rat={cs_ratio:.2f}≤{max_cs_rsj_iqr_ratio:.2f}, "
                        f"12:00 МСК, 10:00→12:00={det.reason_ru}бп, не-ЦБ, 0 весов/дат) — выкуп (лонг, 180м до 15:00)"
                    ),
                ),
            )
        )
    final_dets.sort(key=lambda item: (-item[0], item[1].ticker))
    return [det for _, det in final_dets[:max_per_day]]


def evaluate_cs_rsk_iqr_lo80_eq_1500_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_cs_rsk_iqr_ratio: float = 0.80,
    min_idio_drop_bps: float = 120.0,
    max_idio_drop_bps: float = 600.0,
    min_ew_syms: int = 12,
    min_prev_hours: int = 5,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 75 zero-parameter Track ①+②+④ Babiak-Barunik-Kurka (2026) 15:00 MSK fade long.

    Triggers at ``15:00..15:05 MSK`` on non-CBR weekdays when the causal CORE-25 cross-sectional
    IQR ratio of prior-day realized skewness (``RSK``) is compressed (``cs_rsk_iqr_rat <= 0.80``
    vs trailing 20-day median), and buys top-``max_per_day`` idiosyncratic selloffs with
    ``idio(13:00->15:00 MSK)`` vs CORE-25 equal-weight mean in ``[-600, -120] bps``
    (hold ``180m -> 18:00 MSK``, zero clearing exposure).

    Validated on full 2024-2026 CORE-20 1h & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost, Iter 75):
    - ``CAP-2/d EX-EQ (h180)``: ``n=47 (34d) ALL=+89.6 med=+71.7 TR=+129.3 OOS=+31.1 WR=63.2%``
      ``PF=2.45 t=+4.10 WF5=4/5 D=0.30 2x=+75.6 dr2=+56.7 dr3=+46.1 EXM=+107.7 d10=+66.4 br=13/16``
      ``DAY=+68.3 (P0=1.000, P12=0.996) TTL=+75.5(2) 3/3 yrs+ (+137.8/+67.9/+49.6)``.
    - Native ``h120``: ``ALL=+66.2 OOS=+18.4 WR=68.4% WF5=5/5 DAY=+55.7 (P0=1.000)``;
      ``h60``: ``ALL=+31.5 OOS=+11.3 WF5=5/5``.
    - ``EX-top1(2024-06-20)``: ``ALL=+70.8 OOS=+27.9 WF5=4/5 3/3 yrs+``; ``LODO_min=+70.76``.
    - ``16/16`` plateau cells green (``cv<=0.70..0.85``); ``OPP(>=1.20)=+1.9 (1/5)``,
      ``MID=-25.6 (2/5)``, ``UNCOND OOS=-24.4``, ``FLIP=-117.6 (0/5)``.
    - Strict ``NOOV`` (excl. EQ12/13/15/gd50): ``n=34 ALL=+64.8 TR=+84.1 OOS=+37.3 WF5=5/5 3/3 yrs+``.
    - CH 5m->1h parity (60d): ``corr=+0.8291 TP=18 FP=8 FN=3 TN=31 Prec=69.2% Rec=85.7% Acc=81.7%``.
      Strictly SHADOW 0/5.
    """
    day_msk: str | None = None
    ew_rets: list[float] = []
    stock_moves: list[tuple[str, float, TradeBar5m]] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_hours + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        d_cur = msk.strftime("%Y-%m-%d")
        if d_cur in cbr_key_rate_dates:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1300: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != d_cur:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 770 <= b_end_m <= 785:
                bar_1300 = b
            if 900 <= b_end_m <= 905:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1300 is None or bar_1300.close <= 0.0:
            continue
        mv_bps = (cur.close / bar_1300.close - 1.0) * 10_000.0
        if not math.isfinite(mv_bps):
            continue
        day_msk = d_cur
        ew_rets.append(mv_bps)
        stock_moves.append((inst_u, mv_bps, cur))

    if day_msk is None or len(ew_rets) < min_ew_syms:
        return []
    ew_mean = sum(ew_rets) / len(ew_rets)
    elig: list[tuple[float, str, float, TradeBar5m]] = []
    for inst_u, mv_bps, cur in stock_moves:
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        idio_bps = mv_bps - ew_mean
        if -max_idio_drop_bps <= idio_bps <= -min_idio_drop_bps:
            elig.append((abs(idio_bps), inst_u, idio_bps, cur))
    if not elig:
        return []
    cs_ratio = _compute_core25_cs_iqr_ratio(
        bars_by_inst,
        day_msk,
        kind="rsk",
        min_prev_hours=min_prev_hours,
    )
    if cs_ratio is None or cs_ratio > max_cs_rsk_iqr_ratio:
        return []
    elig.sort(key=lambda item: (-item[0], item[1]))
    dets: list[AlphaLabDetection] = []
    for abs_idio, inst_u, idio_bps, cur in elig[:max_per_day]:
        conf = round(
            min(
                0.94,
                0.68
                + 0.14 * min((max_cs_rsk_iqr_ratio - cs_ratio) / max(max_cs_rsk_iqr_ratio, 1e-6), 1.0)
                + 0.10 * min((abs_idio - min_idio_drop_bps) / 180.0, 1.0),
            ),
            4,
        )
        dets.append(
            AlphaLabDetection(
                signal_type="cs_rsk_iqr_lo80_eq_1500_fade_long",
                ticker=inst_u.split("_", maxsplit=1)[0],
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.012, 6),
                stop_price=round(cur.close * 0.992, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Сжатая дисперсия асимметрии RSK (Babiak–Baruník–Kurka 2026, CORE-25 IQR_rat={cs_ratio:.2f}≤{max_cs_rsk_iqr_ratio:.2f}, "
                    f"15:00 МСК, idio 13:00→15:00={idio_bps:+.0f}бп, не-ЦБ, 0 весов/дат) — выкуп (лонг, 180м до 18:00)"
                ),
            )
        )
    return dets


def evaluate_eq_rsj_iqr_lo80_mxri_1600_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_cs_rsj_iqr_ratio: float = 0.80,
    min_pre_bps: float = 30.0,
    max_pre_bps: float = 500.0,
    min_prev_hours: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 76 cross-market BBK26 CORE-25 CS-RSJ IQR<=0.80 -> MX/RI 16:00 MSK cont long.

    Triggers once per non-CBR weekday at ``16:00..16:05 MSK`` on causal front ``MX``/``RI`` when
    prior-day ``CORE-25`` cross-sectional IQR ratio of hourly-close ``RSJ`` is compressed
    (``<= 0.80`` vs trailing 20d median, ``min_hist_days=15`` inside 35d live window) and
    ``15:00->16:00 MSK`` rallied in ``[+30, +500] bps`` (``CONT->LONG``, hold ``120m -> 18:00``).

    Validated on full 2024-2026 MOEX ISS 10m & 100% real 1m (``miss_1m=0``, 10.57..10.61 bp cost):
    - ``n=69 (47d) ALL=+25.4 med=+29.4 TR=+21.3 OOS=+31.5 WR=82.1% PF=4.28 t=+3.02 WF5=4/5 D=0.20``
      ``dr2=+20.0 dr3=+17.2 EXM=+13.3 P0=0.979 P12=0.792 TTL=+36.9(13) 3/3 yrs+ (+65.0/+18.3/+20.4)``
      ``MX=+20.8(32)/RI=+29.4(37) LODO_min=+22.8 LOTO={MX:29.4,RI:20.8} 2x=+14.8 d10=+17.1 d20=+24.9(4/5)``.
    - ``EX_THU n=61 +33.6 (WF5=5/5, WR 88.0%, PF 8.89)``; ``h160 +37.0 (5/5)``;
      ``15/15`` 2D plateau green; ``NOOV(52/69)=+23.6 OOS=+33.6 WR=81.0% PF=4.44 WF5=4/5 3/3 yrs+``.
    - Controls: ``OPP=-16.3, MID=-15.4, UNCOND=+5.1, FLIP=-50.0 (0/5)``;
      OOU: ``GDSV=-55.0 (0/5), SiCR=-8.2, BRBM=+0.8``.
    - CH 5m->1h parity (60d): ``corr=+0.8158 Prec=72.0% Rec=75.0% Acc=78.3%``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        d_cur = msk.strftime("%Y-%m-%d")
        if d_cur in cbr_key_rate_dates:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, d_cur, bars))

    if not fut_groups:
        return []

    cs_cache: dict[str, float | None] = {}
    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 890 <= b_end_m <= 900:
                anchor_bar = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        if day_msk not in cs_cache:
            cs_cache[day_msk] = _compute_core25_cs_iqr_ratio(
                bars_by_inst,
                day_msk,
                kind="rsj",
                min_prev_hours=min_prev_hours,
            )
        cs_ratio = cs_cache[day_msk]
        if cs_ratio is None or cs_ratio > max_cs_rsj_iqr_ratio:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.90,
                0.62
                + 0.14 * min((max_cs_rsj_iqr_ratio - cs_ratio) / max(max_cs_rsj_iqr_ratio, 1e-6), 1.0)
                + 0.12 * min((pre_bps - min_pre_bps) / 120.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="eq_rsj_iqr_lo80_mxri_1600_cont_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Сжатая дисперсия CORE-25 RSJ (BBK26 IQR_rat={cs_ratio:.2f}≤{max_cs_rsj_iqr_ratio:.2f}, "
                    f"16:00 МСК, {root} 15:00→16:00={pre_bps:+.0f}бп, не-ЦБ, 0 весов/дат) — импульс (лонг, 120м до 18:00)"
                ),
            )
        )
    return detections


def _compute_all8_prev_day_rsj_median(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    cur_ts: datetime,
    *,
    min_roots: int = 6,
    min_returns: int = 40,
) -> float | None:
    """Compute strictly causal median prior-weekday 10m RSJ across FORTS ALL8 roots."""
    groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next(
            (r for r in ("GD", "SV", "MX", "RI", "SI", "CR") if _is_cbr_forts_root(inst_u, r)),
            None,
        )
        if matched_root is None:
            matched_root = next(
                (r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)),
                None,
            )
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if b.ts <= cur_ts
            and math.isfinite(b.close)
            and b.close > 0.0
            and math.isfinite(b.sum_qty)
            and b.sum_qty >= 0.0
        ]
        if len(bars) < min_returns + 2:
            continue
        d_last = (bars[-1].ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        groups.setdefault(matched_root, []).append((inst_u, d_last, bars))

    rsjs: list[float] = []
    for root in sorted(groups):
        picked = _select_front_forts_contract(groups[root])
        if picked is None:
            continue
        _, bars = picked
        val = _compute_prev_day_rsj(bars, cur_ts, min_returns=min_returns)
        if val is not None and math.isfinite(val):
            rsjs.append(val)
    if len(rsjs) < min_roots:
        return None
    med = float(statistics.median(rsjs))
    return med if math.isfinite(med) else None


def _compute_all6_prev_day_rsj_median(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    cur_ts: datetime,
    *,
    min_roots: int = 5,
    min_returns: int = 40,
) -> float | None:
    """Compute causal median prior-weekday 10m RSJ across FORTS ALL6 (GD/SV/MX/RI/Si/CR).

    Unlike ALL8, ALL6 excludes monthly energy roots BR/BM (BR absent in CH after 2026-11-19;
    BM absent on some days), yielding CH 5m->10m parity corr=+0.8978, P=90.5%, Acc=89.3%.
    """
    groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next(
            (r for r in ("GD", "SV", "MX", "RI", "SI", "CR") if _is_cbr_forts_root(inst_u, r)),
            None,
        )
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if b.ts <= cur_ts
            and math.isfinite(b.close)
            and b.close > 0.0
            and math.isfinite(b.sum_qty)
            and b.sum_qty >= 0.0
        ]
        if len(bars) < min_returns + 2:
            continue
        d_last = (bars[-1].ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        groups.setdefault(matched_root, []).append((inst_u, d_last, bars))

    rsjs: list[float] = []
    for root in sorted(groups):
        picked = _select_front_forts_contract(groups[root])
        if picked is None:
            continue
        _, bars = picked
        val = _compute_prev_day_rsj(bars, cur_ts, min_returns=min_returns)
        if val is not None and math.isfinite(val):
            rsjs.append(val)
    if len(rsjs) < min_roots:
        return None
    med = float(statistics.median(rsjs))
    return med if math.isfinite(med) else None


def _compute_all6_intraday_breadth(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    day_msk: str,
    cur_end_m: int,
    *,
    min_roots: int = 5,
) -> float | None:
    """Compute causal fraction of FORTS ALL6 (GD/SV/MX/RI/Si/CR) fronts up 10:00->cur_end_m MSK.

    CH 5m->10m parity at 11:00 MSK (<=0.40, i.e. breadth_down>=0.60): corr=+0.9236, P=94.4%, A=90.7%.
    """
    groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next(
            (r for r in ("GD", "SV", "MX", "RI", "SI", "CR") if _is_cbr_forts_root(inst_u, r)),
            None,
        )
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        d_last = (bars[-1].ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        groups.setdefault(matched_root, []).append((inst_u, d_last, bars))

    ups = 0
    tot = 0
    for root in sorted(groups):
        picked = _select_front_forts_contract(groups[root])
        if picked is None:
            continue
        _, bars = picked
        b10: TradeBar5m | None = None
        be: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            em = bmsk.hour * 60 + bmsk.minute + 5
            if 595 <= em <= 605:
                b10 = b
            if cur_end_m - 5 <= em <= cur_end_m + 5:
                be = b
        if b10 is not None and be is not None and b10.close > 0.0:
            tot += 1
            if be.close > b10.close:
                ups += 1
    if tot < min_roots:
        return None
    return ups / tot


def evaluate_f_rsj_med_n10_mxri_1130_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_all8_rsj_median: float = -0.10,
    min_pre_bps: float = 30.0,
    max_pre_bps: float = 500.0,
    min_roots: int = 6,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 76 zero-parameter FORTS ALL8 median RSJ<=-0.10 -> MX/RI 11:30 MSK fade short.

    Triggers once per non-CBR weekday at ``11:30..11:35 MSK`` on causal front ``MX``/``RI`` when
    the prior-weekday median 10m ``RSJ`` across at least ``min_roots`` of FORTS ``ALL8``
    (``GD/SV/MX/RI/Si/CR/BR/BM``) is ``<= -0.10`` and ``11:00->11:30 MSK`` rallied in
    ``[+30, +500] bps`` (``FADE->SHORT``, hold ``120m -> 13:30 MSK``, avoiding 14:00 clearing).

    Validated on full 2024-2026 MOEX ISS 10m & 100% real 1m (``miss_1m=0``, 10.57..10.61 bp cost):
    - ``n=48 (37d) ALL=+29.3 med=+16.4 TR=+23.8 OOS=+36.9 WR=70.0% PF=3.29 t=+2.35 WF5=4/5 D=0.29``
      ``dr2=+15.9 dr3=+9.4 EXM=+37.1 P0=0.931 P12=0.727 TTL=+70.6(6) 3/3 yrs+ (+42.0/+12.0/+36.9)``
      ``MX=+40.2(17)/RI=+23.3(31) LODO_min=+22.0 LOTO={MX:23.3,RI:40.2} 2x=+18.7(4/5) d10=+22.0(4/5) d20=+20.8(4/5)``.
    - ``15/15`` plateau green (``thr -0.15..-0.05 x p 20..40``); sharp ``11:30`` bell
      (``11:00=+2.8, 12:00=-12.2``); ``EX_THU=+19.7(4/5)``; ``NOOV_1130=+23.3(OOS+31.3, TTL+71.6)``.
    - Controls: ``OPP=-5.1, MID=-10.4, UNCOND=+9.0, FLIP=-62.0 (0/5), DN_FADE=-6.8``;
      OOU: ``GDSV OOS=-0.1, SiCR=-33.0, BRBM=-2.5``.
    - CH 5m->10m parity (60d): ``corr=+0.7272 Prec=72.7% Rec=69.6% Acc=78.3%``. Strictly SHADOW 0/5.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        d_cur = msk.strftime("%Y-%m-%d")
        if d_cur in cbr_key_rate_dates:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (690 <= cur_end_m <= 695):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, d_cur, bars))

    if not fut_groups:
        return []

    med_cache: dict[str, float | None] = {}
    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 650 <= b_end_m <= 660:
                anchor_bar = b
            if 690 <= b_end_m <= 695:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        if day_msk not in med_cache:
            med_cache[day_msk] = _compute_all8_prev_day_rsj_median(
                bars_by_inst,
                cur.ts,
                min_roots=min_roots,
                min_returns=min_prev_returns,
            )
        rsj_med = med_cache[day_msk]
        if rsj_med is None or rsj_med > max_all8_rsj_median:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.90,
                0.62
                + 0.14 * min((max_all8_rsj_median - rsj_med) / 0.25, 1.0)
                + 0.12 * min((pre_bps - min_pre_bps) / 120.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="f_rsj_med_n10_mxri_1130_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Отриц. медиана RSJ FORTS ALL8 (пред. день med={rsj_med:+.2f}≤{max_all8_rsj_median:+.2f}, "
                    f"11:30 МСК, {root} 11:00→11:30={pre_bps:+.0f}бп, не-ЦБ, 0 весов/дат) — возврат (шорт, 120м до 13:30)"
                ),
            )
        )
    return detections


def _compute_all8_intraday_breadth(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    cur_ts: datetime,
    *,
    min_roots: int = 6,
) -> float | None:
    """Compute strictly causal intraday up-breadth (10:00->15:30 MSK) across FORTS ALL8 roots."""
    cur_msk = cur_ts + timedelta(hours=3)
    day_msk = cur_msk.strftime("%Y-%m-%d")
    groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next(
            (r for r in ("GD", "SV", "MX", "RI", "SI", "CR") if _is_cbr_forts_root(inst_u, r)),
            None,
        )
        if matched_root is None:
            matched_root = next(
                (r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)),
                None,
            )
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if b.ts <= cur_ts
            and math.isfinite(b.close)
            and b.close > 0.0
            and math.isfinite(b.sum_qty)
            and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        d_last = (bars[-1].ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        if d_last != day_msk:
            continue
        groups.setdefault(matched_root, []).append((inst_u, d_last, bars))

    ups = 0
    tot = 0
    for root in sorted(groups):
        picked = _select_front_forts_contract(groups[root])
        if picked is None:
            continue
        _, bars = picked
        b_open: TradeBar5m | None = None
        b_now: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if b_open is None and 600 <= b_end_m <= 615:
                b_open = b
            if 925 <= b_end_m <= 935:
                b_now = b
        if b_open is None or b_now is None or b_open.close <= 0.0:
            continue
        tot += 1
        if b_now.close > b_open.close:
            ups += 1
    if tot < min_roots:
        return None
    return ups / tot


def evaluate_all8_br75_brbm_1530_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_breadth: float = 0.75,
    min_pre_bps: float = 30.0,
    max_pre_bps: float = 500.0,
    min_roots: int = 6,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 77 zero-parameter FORTS ALL8 breadth>=0.75 -> BR/BM 15:30 MSK cont long.

    Triggers once per non-CBR weekday at ``15:30..15:35 MSK`` on causal monthly front ``BR/BM``
    when at least ``min_roots`` of FORTS ``ALL8`` (``GD/SV/MX/RI/Si/CR/BR/BM``) show ``>=75%``
    positive intraday breadth (``10:00->15:30 MSK``) and ``BR/BM 14:00->15:30 MSK`` rallied
    in ``[+30, +500] bps``. Hold ``120m -> 17:30 MSK``. Zero weights, zero hardcoded dates.

    Validated on full 2024-2026 MOEX ISS 10m & real 1m (11.5 bp cost):
    - Real 1m (n=32, 20d): ``ALL=+39.3 med=+37.1 TR=+34.0 OOS=+47.0 WR=69.2% PF=6.69 t=+3.04``
      ``WF5=4/5 D=0.39 dr2=+25.1 dr3=+18.7 EXM=+27.0 P0=0.995 P12=0.971 2x=+27.8 (OOS +35.5, 4/5)``
      ``d+1/+2/+5/+10/+20m=+42.0/+46.0/+46.3/+46.4/+29.6 DAY=+44.7 LODO_min=+31.5``
      ``3/3 yrs+ (+17.0/+34.2/+43.2) BM:+33.4(13)/BR:+43.3(19)``; TTL>=2026-09-02 (incl. BRF7/BMF7/BMV6):
      ``5/5 (100% WR, +29.5 bps)``.
    - ``NOOV_LONG`` vs active BR/BM LONGs (3/46=6.5% overlap): ``n=29 (19d) ALL=+32.8 TR=+31.8 OOS=+34.1``
      ``WR=66.7% PF=4.80 t=+2.42 WF5=4/5 3/3 yrs+``; ``EX_WED=+36.0``; ``EX_THU=+36.4 (5/5)``.
    - ``12/12`` plateau cells positive; sharp bell ``15:30`` (``15:00=-6.5, 16:00=-8.2``);
      controls ``OPP TR=-25.0, FLIP_S=-54.0 (0/5), DN_CONT=-10.7, OOU GDSV=-17.9 / SiCR=-10.9``.
    - CH 5m->10m parity (n=39): ``corr=+0.9145 Prec=100.0% Rec=66.7% Acc=97.4%``. Strictly SHADOW 0/5.
    """
    groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("BR", "BM") if _is_monthly_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 8:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (930 <= cur_end_m <= 935):
            continue
        groups.setdefault(matched_root, []).append((inst_u, day_msk, bars))

    if not groups:
        return []
    breadth_cache: dict[str, float | None] = {}
    detections: list[AlphaLabDetection] = []
    for root in sorted(groups):
        picked = _select_front_forts_contract(groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5 or bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 835 <= b_end_m <= 845:
                anchor_bar = b
            if 930 <= b_end_m <= 935:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        if day_msk not in breadth_cache:
            breadth_cache[day_msk] = _compute_all8_intraday_breadth(
                bars_by_inst,
                cur.ts,
                min_roots=min_roots,
            )
        breadth = breadth_cache[day_msk]
        if breadth is None or breadth < min_breadth:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.90,
                0.64
                + 0.12 * min((breadth - min_breadth) / 0.25, 1.0)
                + 0.12 * min((pre_bps - min_pre_bps) / 120.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="all8_br75_brbm_1530_cont_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Широта FORTS ALL8 ≥{min_breadth:.0%} (10:00→15:30={breadth:.0%}, "
                    f"{root} 14:00→15:30={pre_bps:+.0f}бп, не-ЦБ, 0 весов/дат) — импульс (лонг, 120м до 17:30)"
                ),
            )
        )
    return detections


def _compute_core25_causal_betas(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
    *,
    lookback_days: int = 20,
    min_hist_days: int = 15,
    min_basket_size: int = 12,
) -> dict[str, float]:
    """Compute strictly causal trailing daily OLS betas vs EW CORE-25 prior to ``target_day``."""
    daily_rets_by_day: dict[str, dict[str, float]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        o10_by_d: dict[str, float] = {}
        c18_by_d: dict[str, float] = {}
        for b in bars_by_inst[inst]:
            if not (math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0):
                continue
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            if d_iso >= target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso not in o10_by_d and 600 <= b_end_m <= 615:
                o10_by_d[d_iso] = float(b.close)
            if 1065 <= b_end_m <= 1085:
                c18_by_d[d_iso] = float(b.close)
        for d_iso, o10 in o10_by_d.items():
            c18 = c18_by_d.get(d_iso)
            if c18 is not None and o10 > 0.0:
                ret_bps = (c18 / o10 - 1.0) * 10_000.0
                if math.isfinite(ret_bps):
                    daily_rets_by_day.setdefault(d_iso, {})[inst_u] = ret_bps

    hist_m: list[float] = []
    hist_s: dict[str, list[tuple[float, float]]] = {}
    for d_iso in sorted(daily_rets_by_day):
        rmap = daily_rets_by_day[d_iso]
        if len(rmap) < min_basket_size:
            continue
        ew_d = sum(rmap.values()) / len(rmap)
        hist_m.append(ew_d)
        for inst_u, rv in rmap.items():
            hist_s.setdefault(inst_u, []).append((ew_d, rv))

    if len(hist_m) < min_hist_days:
        return {}
    betas: dict[str, float] = {}
    for inst_u, pairs in hist_s.items():
        if len(pairs) < min_hist_days:
            continue
        win = pairs[-lookback_days:]
        m_vals = [x[0] for x in win]
        s_vals = [x[1] for x in win]
        mm = sum(m_vals) / len(m_vals)
        ms = sum(s_vals) / len(s_vals)
        var_m = sum((x - mm) ** 2 for x in m_vals)
        if var_m <= 1e-6:
            continue
        cov = sum((x - mm) * (y - ms) for x, y in zip(m_vals, s_vals, strict=True))
        beta = max(0.2, min(2.5, cov / var_m))
        if math.isfinite(beta):
            betas[inst_u] = beta
    return betas


def evaluate_air_lobeta_sysup_eq_1100_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_beta: float = 0.85,
    min_ew_bps: float = 20.0,
    min_res_bps: float = 100.0,
    max_res_bps: float = 600.0,
    min_basket_size: int = 12,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 77 Baldi-Lanfranchi et al. (2026) low-beta AIR CORE-25 11:00 MSK fade short.

    Decomposes ``10:00->11:00 MSK`` returns into systematic (``beta * EW``) and idiosyncratic
    residual (``RES = r_i - beta * EW``) using strictly causal trailing 20d OLS beta
    (``min_hist_days=15`` inside 35d live window). On systematic up mornings (``EW > +20 bps``),
    fades over-extended low-beta (``beta <= 0.85``) defensive spikes (``RES in [+100, +600] bps``),
    ``CAP-2/d``, non-CBR weekdays. Hold ``120m -> 13:00 MSK``. Zero weights, zero hardcoded dates.

    Validated on full 2024-2026 CORE-20 & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost):
    - Real 1m (n=59, 50d): ``ALL=+20.2 med=+23.2 TR=+8.3 OOS=+37.5 WR=66.7% PF=4.71 t=+2.14``
      ``WF5=4/5 D=0.17 dr2=+12.1 dr3=+9.7 EXM=+26.8 P0=0.980 P12=0.808 TTL=+31.4(4)``
      ``3/3 yrs+ (+9.8/+21.8/+46.8) DAY=+20.6 LODO_min=+15.3 breadth=13/16``;
      ``d+1m=+18.5, d+5m=+23.2, d+10m=+27.5 (t=+3.02, P0=0.994)``.
    - ``18/18`` plateau cells positive; controls ``HIGH_B>=1.15=-12.0 (2/5), EW<=-20=-25.4 (2/5),``
      ``|EW|<=20=-21.1 (1/5), DN_FADE TR=-26.1, FLIP_L=-46.8 (0/5, t=-4.86)``.
    - Orthogonal to ``disp85_eq_1100_fade_short``: ``3/59 (5.1%)`` overlap;
      ``NOOV n=56 ALL=+18.5 OOS=+34.3 WR=73.9% PF=3.11 WF5=4/5 3/3 yrs+``.
    - CH 5m->1h parity: ``beta<=0.85 corr=+0.9367 Acc=91.2%; EW>=+20 corr=+0.9563 Acc=93.1%;``
      ``RES>=+100 corr=+0.8983 Acc=99.2%``. (Caveat: 2x cost=+6.2.) Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, str]] = []
    basket_rets: list[float] = []
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (660 <= cur_end_m <= 665):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or open_1000.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        ready.append((inst_u, cur, raw_pre_bps, day_msk))
        target_day = day_msk

    if target_day is None or len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    if ew_mean <= min_ew_bps:
        return []
    betas = _compute_core25_causal_betas(
        bars_by_inst,
        target_day,
        min_basket_size=min_basket_size,
    )
    if not betas:
        return []

    candidates: list[tuple[float, AlphaLabDetection]] = []
    # Iteration 82 zero-drop cross-market sizing (CH 5m->10m MSK n=41 corr=+0.9983 P=100% A=100%):
    # FORTS ALL6 prior-day EW (10:00->18:40) <= -50 bps -> size=1.4x (+0.05 conf), else 0.6x (-0.04 conf), fallback 1.0x.
    # Real 1m (n=59): base=+20.2 -> w=+29.0 (d=+8.82 P=0.9760 WF3=3/3 yrs=3/3 d10d=+10.1 lodo=+6.18);
    # non-None n=53 d=+11.08 P=0.9926; +1..+10m delays all PASS; day-level hi(13d)=+63.7 vs lo(32d)=+12.4.
    forts_prev_ew = _compute_all6_prev_day_ew_r1d_bps(bars_by_inst, target_day)
    for inst_u, cur, raw_pre_bps, d_iso in ready:
        if d_iso != target_day:
            continue
        beta = betas.get(inst_u)
        if beta is None or beta > max_beta:
            continue
        res_bps = raw_pre_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps <= max_res_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.90,
            0.62
            + 0.14 * min((res_bps - min_res_bps) / 180.0, 1.0)
            + 0.10 * min((max_beta - beta) / 0.40, 1.0),
        )
        if forts_prev_ew is None:
            conf = round(base_conf, 4)
            size_note = ""
        elif forts_prev_ew <= -50.0:
            conf = round(min(0.95, base_conf + 0.05), 4)
            size_note = f", FORTS_prevEW={forts_prev_ew:+.0f}бп≤-50 (size=1.4x)"
        else:
            conf = round(max(0.35, base_conf - 0.04), 4)
            size_note = f", FORTS_prevEW={forts_prev_ew:+.0f}бп>-50 (size=0.6x)"
        candidates.append(
            (
                abs(res_bps),
                AlphaLabDetection(
                    signal_type="air_lobeta_sysup_eq_1100_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.990, 6),
                    stop_price=round(cur.close * 1.008, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"AIR (Baldi-Lanfranchi et al. 2026) CORE-25 11:00 МСК: низкая бета={beta:.2f}≤{max_beta:.2f} "
                        f"при росте EW={ew_mean:+.0f}бп>{min_ew_bps:.0f}, остаток RES={res_bps:+.0f}бп "
                        f"(актив {raw_pre_bps:+.0f}бп{size_note}, не-ЦБ, 0 весов/дат) — возврат (шорт, 120м до 13:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def _compute_core25_prev_day_r1d_bps(
    bars: Sequence[TradeBar5m],
    target_day: str,
    *,
    min_bars: int = 6,
) -> float | None:
    """Compute causal prior-weekday regular-session (10:00->18:00 MSK) return in bps."""
    by_day: dict[str, list[tuple[int, float]]] = {}
    for b in bars:
        if not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= target_day:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= b_end_m <= 1085:
            by_day.setdefault(d_iso, []).append((b_end_m, float(b.close)))
    if not by_day:
        return None
    prev_day = max(by_day)
    pts = sorted(by_day[prev_day])
    if len(pts) < min_bars or pts[0][1] <= 0.0:
        return None
    ret_bps = (pts[-1][1] / pts[0][1] - 1.0) * 10_000.0
    return ret_bps if math.isfinite(ret_bps) else None


def evaluate_air_hibeta_sysup_pr1ddn_eq_1500_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_beta: float = 1.15,
    min_ew_bps: float = 20.0,
    min_res_bps: float = 100.0,
    max_res_bps: float = 600.0,
    max_prev_r1d_bps: float = -50.0,
    min_basket_size: int = 12,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 78 Baldi-Lanfranchi et al. (2026) high-beta AIR CORE-25 15:00 MSK cont long.

    Decomposes ``10:00->15:00 MSK`` returns into systematic (``beta * EW``) and residual
    (``RES = r_i - beta * EW``) via strictly causal trailing 20d OLS beta (``min_hist_days=15``
    inside 35d live window). On systematic up sessions (``EW >= +20 bps``), buys high-beta
    (``beta >= 1.15``) stocks rebounding after a red prior weekday (``prev_r1d <= -50 bps``) with
    ``RES in [+100, +600] bps``, ``CAP-2/d``, non-CBR weekdays. Hold ``180m -> 18:00 MSK``
    (native ``120m -> 17:00 MSK`` also positive). Zero weights, zero hardcoded dates.

    Validated on full 2024-2026 CORE-20 & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost):
    - Real 1m ``180m`` (n=62, 50d): ``ALL=+28.9 med=+15.5 TR=+28.7 OOS=+29.3 WR=60.0% PF=2.59``
      ``t=+2.23 WF5=5/5 D=0.20 dr2=+21.0 dr3=+17.5 EXM=+34.1 P0=0.985 P12=0.910 TTL(8)=+24.4``
      ``3/3 yrs+ (+20.1/+30.6/+32.5) 2x=+14.9(OOS=+15.3,WF5=4/5) lodo=+25.0 loto=+23.9 breadth=11/16``.
      Delays ``+1m:+29.0/+2m:+30.0/+5m:+26.0/+10m:+27.2/+20m:+24.1``. Native ``120m``: ``+17.0 (WF5=5/5)``.
    - ``16/16`` plateau positive (``b>=1.05..1.20 x pr1d<=-25..-100``). Controls:
      ``OPP_SYS=-57.9 (0/5, WR=14.3%), FLIP=-56.9 (0/5), OPP_PR1D=-1.8 (TTL=-173.9), DN_RES=-4.2 (2/5)``.
    - Orthogonal: ``2/62 (3.2%)`` vs ``beta_pidiom100`` (``NOOV n=60 +28.8 WF5=5/5``),
      ``0/62`` vs ``r1d100_gapdn40`` & ``cs_rsk_1500``, ``NOOV`` vs union of 4 active 15:00 longs
      ``n=54 +31.1 (WF5=5/5)``.
    - CH 5m->1h parity: ``beta>=1.15 corr=+0.9367 A=91.6%; prev_r1d<=-50 corr=+0.8030 A=84.9%;``
      ``EW>=+20 corr=+0.9863 A=92.6%; RES>=+100 corr=+0.9672 A=97.7%``. Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, str, list[TradeBar5m]]] = []
    basket_rets: list[float] = []
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 900 <= b_end_m <= 905:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or open_1000.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        ready.append((inst_u, cur, raw_pre_bps, day_msk, bars))
        target_day = day_msk

    if target_day is None or len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    if ew_mean < min_ew_bps:
        return []
    betas = _compute_core25_causal_betas(
        bars_by_inst,
        target_day,
        min_basket_size=min_basket_size,
    )
    if not betas:
        return []

    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, raw_pre_bps, d_iso, bars in ready:
        if d_iso != target_day:
            continue
        beta = betas.get(inst_u)
        if beta is None or beta < min_beta:
            continue
        res_bps = raw_pre_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps <= max_res_bps):
            continue
        prev_r1d = _compute_core25_prev_day_r1d_bps(bars, target_day)
        if prev_r1d is None or prev_r1d > max_prev_r1d_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.66
                + 0.14 * min((res_bps - min_res_bps) / 180.0, 1.0)
                + 0.10 * min((beta - min_beta) / 0.50, 1.0),
            ),
            4,
        )
        candidates.append(
            (
                abs(res_bps),
                AlphaLabDetection(
                    signal_type="air_hibeta_sysup_pr1ddn_eq_1500_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.991, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"AIR (Baldi-Lanfranchi et al. 2026) CORE-25 15:00 МСК: высокая бета={beta:.2f}≥{min_beta:.2f} "
                        f"при росте EW={ew_mean:+.0f}бп≥+{min_ew_bps:.0f} после красного пред. дня ({prev_r1d:+.0f}бп≤{max_prev_r1d_bps:.0f}), "
                        f"остаток RES={res_bps:+.0f}бп (актив {raw_pre_bps:+.0f}бп, не-ЦБ, 0 весов/дат) — продолжение (лонг, 180м до 18:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


_ALL6_ROOTS: tuple[str, ...] = ("GD", "SV", "MX", "RI", "SI", "CR")


def _compute_all6_causal_betas(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
    *,
    lookback_days: int = 20,
    min_hist_days: int = 15,
    min_roots: int = 5,
) -> dict[str, float]:
    """Compute strictly causal trailing 20d OLS betas vs EW FORTS ALL6 prior to ``target_day``."""
    groups_by_day_root: dict[tuple[str, str], list[tuple[str, float, float]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in _ALL6_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        o10_by_d: dict[str, float] = {}
        c18_by_d: dict[str, float] = {}
        qty_by_d: dict[str, float] = {}
        for b in bars_by_inst[inst]:
            if not (math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0):
                continue
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            if d_iso >= target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso not in o10_by_d and 600 <= b_end_m <= 615:
                o10_by_d[d_iso] = float(b.close)
            if 1110 <= b_end_m <= 1125:
                c18_by_d[d_iso] = float(b.close)
            qty_by_d[d_iso] = qty_by_d.get(d_iso, 0.0) + float(b.sum_qty)
        for d_iso, o10 in o10_by_d.items():
            c18 = c18_by_d.get(d_iso)
            if c18 is not None and o10 > 0.0:
                ret_bps = (c18 / o10 - 1.0) * 10_000.0
                if math.isfinite(ret_bps):
                    groups_by_day_root.setdefault((d_iso, matched_root), []).append(
                        (inst_u, qty_by_d.get(d_iso, 0.0), ret_bps)
                    )

    daily_rets_by_day: dict[str, dict[str, float]] = {}
    for (d_iso, root), cands in groups_by_day_root.items():
        cands.sort(key=lambda item: (item[1], item[0]), reverse=True)
        daily_rets_by_day.setdefault(d_iso, {})[root] = cands[0][2]

    hist_s: dict[str, list[tuple[float, float]]] = {}
    for d_iso in sorted(daily_rets_by_day):
        rmap = daily_rets_by_day[d_iso]
        if len(rmap) < min_roots:
            continue
        ew_d = sum(rmap.values()) / len(rmap)
        for root, rv in rmap.items():
            hist_s.setdefault(root, []).append((ew_d, rv))

    betas: dict[str, float] = {}
    for root, pairs in hist_s.items():
        if len(pairs) < min_hist_days:
            continue
        win = pairs[-lookback_days:]
        m_vals = [x[0] for x in win]
        s_vals = [x[1] for x in win]
        mm = sum(m_vals) / len(m_vals)
        ms = sum(s_vals) / len(s_vals)
        var_m = sum((x - mm) ** 2 for x in m_vals)
        if var_m <= 1e-6:
            continue
        cov = sum((x - mm) * (y - ms) for x, y in zip(m_vals, s_vals, strict=True))
        beta = max(-1.5, min(2.5, cov / var_m))
        if math.isfinite(beta):
            betas[root] = beta
    return betas


def _collect_all6_window_rets(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    day_msk: str,
    anchor_min_end: int,
    anchor_max_end: int,
    cur_min_end: int,
    cur_max_end: int,
    anchor_pick_first: bool,
) -> dict[str, tuple[str, list[TradeBar5m], float]]:
    """Collect causal front-contract returns for FORTS ALL6 over a single MSK window."""
    groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in _ALL6_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5 or msk.strftime("%Y-%m-%d") != day_msk:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (cur_min_end <= cur_end_m <= cur_max_end):
            continue
        groups.setdefault(matched_root, []).append((inst_u, day_msk, bars))

    out: dict[str, tuple[str, list[TradeBar5m], float]] = {}
    for root in sorted(groups):
        picked = _select_front_forts_contract(groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if anchor_min_end <= b_end_m <= anchor_max_end:
                anchor_bar = b
                if anchor_pick_first:
                    break
        if anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        ret_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if math.isfinite(ret_bps):
            out[root] = (inst_u, bars, ret_bps)
    return out


def evaluate_fair6_ew_mxri_1100_resdn80_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_drop_bps: float = 80.0,
    max_drop_bps: float = 500.0,
    min_roots: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 79 zero-parameter FORTS ALL6 EW-residual MX/RI 11:00 MSK fade long.

    Decomposes ``10:00->11:00 MSK`` returns into systematic (``beta * EW_ALL6``) and residual
    (``RES = r_i - beta * EW_ALL6``) via strictly causal trailing 20d OLS beta (``min_hist_days=15``,
    clipped ``[-1.5, 2.5]``). Zero BR/BM dependency. Buys causal front ``MX``/``RI`` on non-CBR
    weekdays when ``RES in [-500, -80] bps`` (``FADE->LONG``, hold ``120m -> 13:00 MSK``).

    Validated on full 2024-2026 MOEX ISS 10m & 100% real 1m (``miss_1m=0``, 10.57..10.61 bp cost):
    - ``n=53 (48d) ALL=+35.12 med=+26.1 TR=+37.3 OOS=+32.0 WR=63.6% PF=2.43 t=+2.98 WF5=5/5 D=0.21``
      ``exm=+40.7 DAY=+37.68 P0=0.9990 P12=0.9828 dr2=+27.3 dr3=+23.5 lodo=+31.0 loto=+16.5``
      ``2x=+24.5(OOS=+21.4,4/5) 3/3 yrs+ (+25.2/+38.6/+34.9) ttl=6:+27.8(66.7%) MX:+16.5(6)/RI:+37.5(47)``.
    - ``PURE_RES (RES<=-80 & r>-80): n=13 ALL=+57.4 (5/5, TTL=+62.9)`` vs ``RAW r<=-80: +6.4 (2/5, TTL=-18.8)``.
    - Delays ``+1m:+35.4/+2m:+34.0/+5m:+31.7/+10m:+22.7/+20m:+14.2``; ``5/5`` thr plateau; bell ``7/7+``.
    - ``NOOV`` vs active MX/RI morning (``5/53=9.4%``): ``n=48 ALL=+34.98 OOS=+37.0 WF5=5/5 ttl=6:+27.8``.
    - CH 5m->10m parity: ``beta_ew corr=+0.9592 A=97.4%; RES<=-80 corr=+0.9449 Prec=100% A=96.2%``.
    Strictly SHADOW 0/5.
    """
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if not any(_is_cbr_forts_root(inst_u, r) for r in ("MX", "RI")):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        msk = bars[-1].ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if 660 <= cur_end_m <= 665:
            d_iso = msk.strftime("%Y-%m-%d")
            if d_iso not in cbr_key_rate_dates:
                target_day = d_iso
                break
    if target_day is None:
        return []

    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=600,
        anchor_max_end=615,
        cur_min_end=660,
        cur_max_end=665,
        anchor_pick_first=True,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in ("MX", "RI"):
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts:
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (-max_drop_bps <= res_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(0.92, 0.67 + 0.16 * min((abs(res_bps) - min_drop_bps) / 140.0, 1.0))
        # Iteration 85 zero-drop sizing: precious-metals (GD/SV) prior-day 20d RV ratio <= 0.85
        # -> 1.4x (+0.05 conf), else 0.6x (-0.04 conf), fallback 1.0x.
        # Real 1m (n=53, 10/43): base=+35.1 -> w=+47.2 (d=+12.11 P=0.9886 WF3=[14.14,3.82,17.17]
        # yrs=3/3 {24:+26.9,25:+4.7,26:+14.7} LODO=+8.90 ttl(6)=+11.4 delays +1..+20m=+9.8..+12.8);
        # CH matched-day sqrt-RV parity: n=46 corr=+0.9023 P=83.3% R=83.3% A=91.3%.
        rvr_met = _compute_forts_class_prev_rv_ratio20(bars_by_inst, target_day, roots=("GD", "SV"))
        if rvr_met is None:
            conf = round(base_conf, 4)
            size_note = ""
        elif rvr_met <= 0.85:
            conf = round(min(0.96, base_conf + 0.05), 4)
            size_note = f", RVR_MET={rvr_met:.2f}≤0.85 (size=1.4x)"
        else:
            conf = round(max(0.35, base_conf - 0.04), 4)
            size_note = f", RVR_MET={rvr_met:.2f}>0.85 (size=0.6x)"
        detections.append(
            AlphaLabDetection(
                signal_type="fair6_ew_mxri_1100_resdn80_fade_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"FORTS ALL6 AIR (Baldi-Lanfranchi et al. 2026) {root} 11:00 МСК: "
                    f"остаток RES={res_bps:+.0f}бп≤-{min_drop_bps:.0f} (актив {raw_ret_bps:+.0f}бп, "
                    f"бета={beta:.2f}, EW_ALL6={ew_mean:+.0f}бп{size_note}, без BR/BM, не-ЦБ, 0 весов) — выкуп (лонг, 120м до 13:00)"
                ),
            )
        )
    return detections


def evaluate_fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_all6_rsj_median: float = -0.10,
    min_drop_bps: float = 80.0,
    max_drop_bps: float = 500.0,
    min_roots: int = 5,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 79 zero-parameter FORTS ALL6 RSJ<=-0.10 + EW-residual NOFX4 15:30 MSK cont short.

    On non-CBR weekdays when prior-day FORTS ``ALL6`` median 10m ``RSJ <= -0.10`` (zero BR/BM
    dependency), shorts causal front ``MX/RI/GD/SV`` at ``15:30..15:35 MSK`` when the
    ``13:30->15:30 MSK`` EW-ALL6 beta-adjusted residual ``RES in [-500, -80] bps``. Hold ``120m -> 17:30``.

    Validated on full 2024-2026 MOEX ISS 10m & 100% real 1m (``miss_1m=0``, 10.14..11.16 bp cost):
    - ``n=31 (25d) ALL=+35.67 med=+36.6 TR=+45.5 OOS=+22.1 WR=76.9% PF=2.75 t=+2.31 WF5=5/5 D=0.27``
      ``exm=+30.5 DAY=+28.24 P0=0.9590 P12=0.8470 dr2=+21.7 dr3=+17.1 lodo=+26.8 loto=+27.8``
      ``2x=+24.9(OOS=+11.4,5/5) 3/3 yrs+ (+56.4/+50.0/+18.6) ttl=3:+43.2(100%) MX:+31.4/RI:+45.2/SV:+25.8``.
    - Delays ``+1m:+35.6/+2m:+31.1/+5m:+35.9/+10m:+35.1/+20m:+33.2``; ``5/5`` monotonic thr plateau.
    - Controls: ``NO_RSJ=+11.3(OOS=-2.7), OPP_RSJ=-13.9(1/5), RAW=+23.6(TTL=-29.8), FLIP=-57.3(0/5)``.
    - Overlap: ``0/31`` vs active 16:00 GD/SV SHORTs, ``3/31`` vs mxri_1330_S+mx_thu_1630_S.
    - CH 5m->10m parity: ``RES<=-80 n=92 corr=+0.9515 A=98.9%; ALL6 RSJ corr=+0.8978 A=89.3%``.
    Strictly SHADOW 0/5.
    """
    target_day: str | None = None
    ref_ts: datetime | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if not any(_is_cbr_forts_root(inst_u, r) for r in ("MX", "RI", "GD", "SV")):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        msk = bars[-1].ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if 930 <= cur_end_m <= 935:
            d_iso = msk.strftime("%Y-%m-%d")
            if d_iso not in cbr_key_rate_dates:
                target_day = d_iso
                ref_ts = bars[-1].ts
                break
    if target_day is None or ref_ts is None:
        return []

    rsj_med6 = _compute_all6_prev_day_rsj_median(
        bars_by_inst,
        ref_ts,
        min_roots=min_roots,
        min_returns=min_prev_returns,
    )
    if rsj_med6 is None or rsj_med6 > max_all6_rsj_median:
        return []

    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=800,
        anchor_max_end=815,
        cur_min_end=930,
        cur_max_end=935,
        anchor_pick_first=False,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in ("GD", "MX", "RI", "SV"):
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 930 <= b_end_m <= 935:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts:
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (-max_drop_bps <= res_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.67
                + 0.14 * min((abs(res_bps) - min_drop_bps) / 140.0, 1.0)
                + 0.08 * min((max_all6_rsj_median - rsj_med6) / 0.25, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="fair6_ew_rsjlo10_nofx4_1530_resdn80_cont_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"FORTS ALL6 RSJ={rsj_med6:+.2f}≤{max_all6_rsj_median:+.2f} + AIR {root} 15:30 МСК: "
                    f"остаток 13:30→15:30 RES={res_bps:+.0f}бп≤-{min_drop_bps:.0f} (актив {raw_ret_bps:+.0f}бп, "
                    f"бета={beta:.2f}, EW_ALL6={ew_mean:+.0f}бп, без BR/BM, не-ЦБ, 0 весов) — продолжение (шорт, 120м до 17:30)"
                ),
            )
        )
    return detections


def evaluate_eq_air_hibeta_sysup_frsjlo10_1600_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_all6_rsj_median: float = -0.10,
    min_beta: float = 1.15,
    min_ew_bps: float = 20.0,
    min_res_bps: float = 100.0,
    max_res_bps: float = 600.0,
    min_basket_size: int = 12,
    min_roots: int = 5,
    min_prev_returns: int = 40,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 79 cross-market FORTS ALL6 RSJ<=-0.10 + CORE-25 high-beta AIR 16:00 MSK cont long.

    Combines prior-day FORTS ``ALL6`` median 10m ``RSJ <= -0.10`` (zero BR/BM dependency) with
    Baldi-Lanfranchi et al. (2026) ``CORE-25`` high-beta (``beta_20d >= 1.15``) residual
    continuation over ``10:00->16:00 MSK`` when ``EW >= +20 bps`` and ``RES in [+100, +600] bps``.
    ``CAP-2/d``, non-CBR weekdays, hold ``120m -> 18:00 MSK``. Zero weights, zero hardcoded dates.

    Validated on full 2024-2026 CORE-20 & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost):
    - ``n=57 (44d) ALL=+34.66 med=+19.9 TR=+32.4 OOS=+38.0 WR=73.9% PF=4.56 t=+3.93 WF5=5/5 D=0.21``
      ``exm=+36.8 DAY=+39.07 P0=0.9998 P12=0.9972 dr2=+27.9 dr3=+25.6 lodo=+31.1 loto=+28.8``
      ``2x=+20.7(OOS=+24.0,5/5) 3/3 yrs+ (+23.8/+51.9/+31.2) ttl=7:+26.7(71.4%) breadth=14/16 syms+``.
    - Delays ``+1m:+33.8/+2m:+33.3/+5m:+30.0/+10m:+23.7/+20m:+20.5``; ``12/12`` b×res & ``5/5`` rsj plateaus.
    - Controls: ``OPP_RSJ=+7.3(TR=-4.2), RAW=+18.9(OOS=+11.5), LOW_B=-14.9(2/5), OPP_SYS=-19.0(0/5),``
      ``DN_CONT=-20.5(1/5), FLIP=-62.7(0/5), EX_THU=+33.7(5/5)``; FR6 bootstrap vs unconditioned ``P=0.9567``.
    - ``NOOV`` vs ``air_hibeta_1500`` (``ov=20/57``): ``n=37 ALL=+21.51 OOS=+27.9 WF5=4/5 ttl=4:+33.6``.
    - CH 5m->1h parity: ``beta>=1.15 corr=+0.9344 A=91.5%; EW>=+20 corr=+0.9904 A=92.6%;``
      ``RES>=+100 corr=+0.9700 A=96.7%; ALL6 RSJ corr=+0.8978 A=89.3%``. Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, str]] = []
    basket_rets: list[float] = []
    target_day: str | None = None
    ref_ts: datetime | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or open_1000.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        ready.append((inst_u, cur, raw_pre_bps, day_msk))
        target_day = day_msk
        ref_ts = cur.ts

    if target_day is None or ref_ts is None or len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    if ew_mean < min_ew_bps:
        return []
    rsj_med6 = _compute_all6_prev_day_rsj_median(
        bars_by_inst,
        ref_ts,
        min_roots=min_roots,
        min_returns=min_prev_returns,
    )
    if rsj_med6 is None or rsj_med6 > max_all6_rsj_median:
        return []
    betas = _compute_core25_causal_betas(
        bars_by_inst,
        target_day,
        min_basket_size=min_basket_size,
    )
    if not betas:
        return []

    candidates: list[tuple[float, AlphaLabDetection]] = []
    # Iteration 82 zero-drop regime sizing (CH 1h MSK n=82 corr=+0.9952 P=92.6% R=100% A=97.6%):
    # CORE-25 prior-day EW (10:00->18:00) <= -50 bps -> size=1.4x (+0.05 conf), else 0.6x (-0.04 conf), fallback 1.0x.
    # Real 1m (n=57): base=+34.7 -> w=+41.7 (d=+7.00 P=0.9930 WF3=3/3 yrs=3/3 d10d=+4.1 ttl(7)=+8.3 lodo=+6.07);
    # 7/7 threshold plateau (-80..0); +1m/+2m delays PASS; day-level hi(28d)=+57.3 (WR=82.1%) vs lo(16d)=+7.2.
    eq_prev_ew = _compute_core25_prev_day_ew_r1d_bps(bars_by_inst, target_day, min_basket_size=min_basket_size)
    for inst_u, cur, raw_pre_bps, d_iso in ready:
        if d_iso != target_day:
            continue
        beta = betas.get(inst_u)
        if beta is None or beta < min_beta:
            continue
        res_bps = raw_pre_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps <= max_res_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.93,
            0.68
            + 0.14 * min((res_bps - min_res_bps) / 180.0, 1.0)
            + 0.10 * min((beta - min_beta) / 0.50, 1.0),
        )
        if eq_prev_ew is None:
            conf = round(base_conf, 4)
            size_note = ""
        elif eq_prev_ew <= -50.0:
            conf = round(min(0.96, base_conf + 0.05), 4)
            size_note = f", EQ_prevEW={eq_prev_ew:+.0f}бп≤-50 (size=1.4x)"
        else:
            conf = round(max(0.35, base_conf - 0.04), 4)
            size_note = f", EQ_prevEW={eq_prev_ew:+.0f}бп>-50 (size=0.6x)"
        candidates.append(
            (
                abs(res_bps),
                AlphaLabDetection(
                    signal_type="eq_air_hibeta_sysup_frsjlo10_1600_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.991, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Кросс-рынок FORTS ALL6 RSJ={rsj_med6:+.2f}≤{max_all6_rsj_median:+.2f} + AIR CORE-25 16:00 МСК: "
                        f"высокая бета={beta:.2f}≥{min_beta:.2f}, EW={ew_mean:+.0f}бп≥+{min_ew_bps:.0f}, "
                        f"RES={res_bps:+.0f}бп (актив {raw_pre_bps:+.0f}бп{size_note}, без BR/BM, не-ЦБ, 0 весов) — продолжение (лонг, 120м до 18:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def _compute_prev_abs_r1d_rank20(
    bars: Sequence[TradeBar5m],
    target_day: str,
    *,
    long_days: int = 20,
    min_hist_days: int = 15,
) -> float | None:
    """Compute strictly causal trailing 20d percentile rank of prior weekday |10:00->18:00 return|."""
    o10_by_d: dict[str, float] = {}
    c18_by_d: dict[str, float] = {}
    for b in bars:
        if not (math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0):
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= target_day:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if d_iso not in o10_by_d and 600 <= b_end_m <= 615:
            o10_by_d[d_iso] = float(b.close)
        if 1065 <= b_end_m <= 1085:
            c18_by_d[d_iso] = float(b.close)
    abs_rets: list[float] = []
    for d_iso in sorted(o10_by_d):
        o10 = o10_by_d[d_iso]
        c18 = c18_by_d.get(d_iso)
        if c18 is not None and o10 > 0.0:
            rv = abs((c18 / o10 - 1.0) * 10_000.0)
            if math.isfinite(rv):
                abs_rets.append(rv)
    if len(abs_rets) < min_hist_days:
        return None
    tail = abs_rets[-long_days:]
    prev_val = tail[-1]
    return sum(1 for x in tail if x <= prev_val) / len(tail)


def evaluate_fair6_rvrk70_mxri_1300_resup45_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_rv_rank20: float = 0.70,
    min_res_bps: float = 45.0,
    max_res_bps: float = 500.0,
    min_roots: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 80 zero-parameter FORTS ALL6 high-RV EW-residual MX/RI 13:00 MSK fade short.

    Decomposes ``11:00->13:00 MSK`` returns into systematic (``beta * EW_ALL6``) and residual
    (``RES = r_i - beta * EW_ALL6``) via strictly causal trailing 20d OLS beta (``min_hist_days=15``,
    clipped ``[-1.5, 2.5]``). Zero BR/BM dependency. In high-volatility regimes (prior weekday
    ``rv_rank20 >= 0.70``), fades causal front ``MX``/``RI`` upside residuals ``RES in [+45, +500] bps``
    on non-CBR weekdays (``FADE->SHORT``, hold ``120m -> 15:00 MSK``).

    Validated on full 2024-2026 MOEX ISS & 100% real 1m (``miss_1m=0``, 10.57..10.61 bp cost):
    - ``n=64 (48d) ALL=+27.1 med=+24.1 TR=+27.7 OOS=+26.2 WR=76.9% PF=6.48 t=+4.20 WF5=5/5 D=0.29``
      ``exm=+26.0 DAY=+26.09 P0=1.0000 P12=0.9722 dr2=+22.1 dr3=+19.5 lodo=+24.3 loto=+27.1``
      ``2x=+16.5(OOS=+15.6,4/5) 3/3 yrs+ (+30.4/+27.2/+25.5) ttl=4:+1.7(50%) MX:+27.1(21)/RI:+27.1(43)``.
    - ``20/20`` 2D plateau cells positive (``+18.2..+32.8``); bell ``7/7+``; delays ``+1m:+24.4..+20m:+15.2``.
    - Controls: ``NO_RV=+6.1(OOS -1.4), OPP_RV=-16.4(0/5), MID_RV=-0.6, OPP_DIR=-10.1, FLIP=-48.3(0/5),``
      ``EX_THU=+26.2(5/5), OOU_GDSV=-10.9, OOU_SiCR=-24.3``.
    - CH 5m->10m parity: ``RES>=+45 corr=+0.9909 P=100% A=100%; beta>=1.0 corr=+0.9731 A=93.2%;``
      ``matched RV_rank20>=0.70 corr=+0.8808 P=90.9% A=89.1%``. Strictly SHADOW 0/5.
    """
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if not any(_is_cbr_forts_root(inst_u, r) for r in ("MX", "RI")):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        msk = bars[-1].ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if 780 <= cur_end_m <= 785:
            d_iso = msk.strftime("%Y-%m-%d")
            if d_iso not in cbr_key_rate_dates:
                target_day = d_iso
                break
    if target_day is None:
        return []

    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=660,
        anchor_max_end=675,
        cur_min_end=780,
        cur_max_end=785,
        anchor_pick_first=True,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in ("MX", "RI"):
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 780 <= b_end_m <= 785:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts:
            continue
        rv_rk20 = _compute_prev_rv_rank20_10m(bars, target_day)
        if rv_rk20 is None or rv_rk20 < min_rv_rank20:
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps <= max_res_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.67
                + 0.14 * min((res_bps - min_res_bps) / 140.0, 1.0)
                + 0.08 * min((rv_rk20 - min_rv_rank20) / 0.30, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="fair6_rvrk70_mxri_1300_resup45_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"FORTS ALL6 AIR 13:00 МСК (без BR/BM, не-ЦБ, 0 весов): RV_rank20={rv_rk20:.2f}≥{min_rv_rank20:.2f}, "
                    f"остаток 11:00→13:00 RES={res_bps:+.0f}бп (актив {raw_ret_bps:+.0f}бп, бета={beta:.2f}, EW={ew_mean:+.0f}бп) — возврат (шорт, 120м до 15:00)"
                ),
            )
        )
    return detections


def evaluate_fair6_sysup_mxri_1500_resup80_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_ew_bps: float = 15.0,
    min_res_bps: float = 80.0,
    max_res_bps: float = 500.0,
    min_roots: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 80 zero-parameter FORTS ALL6 systematic-up EW-residual MX/RI 15:00 MSK cont long.

    Decomposes ``10:00->15:00 MSK`` returns into systematic (``beta * EW_ALL6``) and residual
    (``RES = r_i - beta * EW_ALL6``) via strictly causal trailing 20d OLS beta (``min_hist_days=15``,
    clipped ``[-1.5, 2.5]``). Zero BR/BM dependency. On systematic-up sessions (``EW_ALL6 > +15 bps``),
    follows causal front ``MX``/``RI`` upside residuals ``RES in [+80, +500] bps`` on non-CBR weekdays
    (``CONT->LONG``, hold ``120m -> 17:00 MSK``).

    Validated on full 2024-2026 MOEX ISS & real 1m (``miss_1m=1 [2025-06-13 RIM5]``, 10.57..10.61 bp cost):
    - ``n=40 (30d) ALL=+28.28 med=+25.9 TR=+17.6 OOS=+44.3 WR=68.8% PF=7.35 t=+2.71 WF5=4/5(full 5/5)``
      ``D=0.26 exm=+23.4 DAY=+24.26 P0=0.9805 P12=0.8505 dr2=+17.1 dr3=+12.2 lodo=+21.8 loto=+28.3``
      ``2x=+17.7(OOS=+33.7,4/5) 3/3 yrs+ (+13.4/+14.6/+37.6) ttl=9:+39.8(66.7%) MX:+28.3(10)/RI:+28.3(30)``.
    - Delays ``+1m:+29.7/+2m:+33.0/+5m:+35.2/+10m:+36.8/+20m:+34.5``; ``20/20`` plateau; bell ``15:00..15:30 4/4+``.
    - Controls: ``NO_SYS=+11.5(TR -4.5), OPP_SYS=-2.2(2/5), RAW=+14.6, OPP_DIR=-6.3, FLIP=-49.2(0/5, TTL -61.0),``
      ``EX_THU=+27.4(4/5)``.
    - CH 5m->10m parity: ``EW>15 corr=+0.9957 P=100% A=100%; RES>=+80 corr=+0.9886 P=100% A=100%;``
      ``beta>=1.0 corr=+0.9731 A=93.2%``. Strictly SHADOW 0/5.
    """
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if not any(_is_cbr_forts_root(inst_u, r) for r in ("MX", "RI")):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        msk = bars[-1].ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if 900 <= cur_end_m <= 905:
            d_iso = msk.strftime("%Y-%m-%d")
            if d_iso not in cbr_key_rate_dates:
                target_day = d_iso
                break
    if target_day is None:
        return []

    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=600,
        anchor_max_end=615,
        cur_min_end=900,
        cur_max_end=905,
        anchor_pick_first=True,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    if ew_mean <= min_ew_bps:
        return []
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in ("MX", "RI"):
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 900 <= b_end_m <= 905:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts:
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps <= max_res_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.67
            + 0.14 * min((res_bps - min_res_bps) / 140.0, 1.0)
            + 0.08 * min((ew_mean - min_ew_bps) / 40.0, 1.0),
        )
        # Iteration 85 zero-drop sizing: FX (Si/CR) prior-weekday regular-session return >= +40 bps
        # -> 1.4x (+0.05 conf), else 0.6x (-0.04 conf), fallback 1.0x.
        # Real 1m (n=40, 14/26): base=+28.3 -> w=+40.5 (d=+12.21 P=0.9936 WF3=[19.66,11.41,5.56]
        # yrs=3/3 {24:+10.5,25:+18.5,26:+8.4} LODO=+9.09 ttl(9)=+5.9 delays +1..+20m=+11.6..+13.8);
        # CH matched-day parity: n=43 corr=+0.9961 P=100.0% R=100.0% A=100.0%.
        fx_prev_r1d = _compute_forts_class_prev_day_r1d_bps(bars_by_inst, target_day, roots=("SI", "CR"))
        if fx_prev_r1d is None:
            conf = round(base_conf, 4)
            size_note = ""
        elif fx_prev_r1d >= 40.0:
            conf = round(min(0.96, base_conf + 0.05), 4)
            size_note = f", FX_prev={fx_prev_r1d:+.0f}бп≥+40 (size=1.4x)"
        else:
            conf = round(max(0.35, base_conf - 0.04), 4)
            size_note = f", FX_prev={fx_prev_r1d:+.0f}бп<+40 (size=0.6x)"
        detections.append(
            AlphaLabDetection(
                signal_type="fair6_sysup_mxri_1500_resup80_cont_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"FORTS ALL6 AIR 15:00 МСК (без BR/BM, не-ЦБ, 0 весов): EW={ew_mean:+.0f}бп>+{min_ew_bps:.0f}, "
                    f"остаток 10:00→15:00 RES={res_bps:+.0f}бп (актив {raw_ret_bps:+.0f}бп, бета={beta:.2f}{size_note}) — продолжение (лонг, 120м до 17:00)"
                ),
            )
        )
    return detections


def evaluate_eq_air_lobeta_rvrk70_1100_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_beta: float = 0.85,
    min_rv_rank20: float = 0.70,
    min_drop_bps: float = 100.0,
    max_drop_bps: float = 600.0,
    min_basket_size: int = 12,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 80 zero-parameter CORE-25 low-beta AIR + high-RV 11:00 MSK fade long.

    Decomposes ``10:00->11:00 MSK`` returns into systematic (``beta * EW``) and idiosyncratic
    residual (``RES = r_i - beta * EW``) using strictly causal trailing 20d OLS beta
    (``min_hist_days=15`` inside 35d window). In high-volatility regimes (prior weekday trailing 20d
    percentile rank of ``|10:00->18:00 return| >= 0.70``), buys low-beta (``beta <= 0.85``) defensive
    names with downside residuals ``RES in [-600, -100] bps`` (``CAP-2/d``, non-CBR weekdays,
    hold ``120m -> 13:00 MSK``). Zero weights, zero BR/BM dependency.

    Validated on full 2024-2026 CORE-20 & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost):
    - ``n=59 (49d) ALL=+33.66 med=+8.4 TR=+36.1 OOS=+30.2 WR=58.3% PF=1.83 t=+2.16 WF5=5/5 D=0.21``
      ``exm=+35.8 DAY=+37.07 P0=0.9890 P12=0.9427 dr2=+18.8 dr3=+14.3 lodo=+24.3 loto=+28.9``
      ``2x=+19.7(OOS=+16.2,WF5=5/5) 3/3 yrs+ (+36.0/+35.3/+26.0) ttl=3:-3.6(66.7%) breadth=14/19``.
    - Delays ``+1m:+31.1/+2m:+29.4/+5m:+31.5/+10m:+32.0/+20m:+22.6``; ``15/15`` plateau; ``11:00 +33.7 -> 12:00 +15.3``.
    - Controls: ``NO_RV=+13.7(OOS +1.9), OPP_RV=-20.0(0/5), HIGH_B=-4.2(OOS -29.4), ALL_B=+6.5,``
      ``RAW=+10.2, OPP_DIR=+5.9, FLIP=-61.7(0/5)``; ``NO_GAP80 n=30 +37.0(OOS +34.0, 4/5)``.
    - CH 5m->1h parity: ``beta<=0.85 corr=+0.9308 A=90.1%; rv_rank20>=0.70 corr=+0.8352 P=86.7% A=88.5%;``
      ``RES<=-100 corr=+0.8975 A=99.3%``. Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, Sequence[TradeBar5m], TradeBar5m, float, str]] = []
    basket_rets: list[float] = []
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (660 <= cur_end_m <= 665):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or open_1000.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        ready.append((inst_u, bars, cur, raw_pre_bps, day_msk))
        target_day = day_msk

    if target_day is None or len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    betas = _compute_core25_causal_betas(
        bars_by_inst,
        target_day,
        min_basket_size=min_basket_size,
    )
    if not betas:
        return []

    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, bars, cur, raw_pre_bps, d_iso in ready:
        if d_iso != target_day:
            continue
        beta = betas.get(inst_u)
        if beta is None or beta > max_beta:
            continue
        rv_rk20 = _compute_prev_abs_r1d_rank20(bars, target_day)
        if rv_rk20 is None or rv_rk20 < min_rv_rank20:
            continue
        res_bps = raw_pre_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (-max_drop_bps <= res_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.66
            + 0.14 * min((abs(res_bps) - min_drop_bps) / 180.0, 1.0)
            + 0.09 * min((rv_rk20 - min_rv_rank20) / 0.30, 1.0),
        )
        # Iteration 82 + 85 orthogonal 2x2 zero-drop cross-market sizing:
        #   Tag A (Iter 82): CORE-25 mkt_RV_rank20 >= 0.65 (CH 1h MSK n=67 corr=+0.9851 A=94.0%)
        #   Tag B (Iter 85): EF_beta_gap = EQ_prevEW - beta_ef*FORTS_prevEW <= -40 bps
        #     (CH matched-day n=28 corr=+0.9652 P=85.7% R=85.7% A=92.9%, corr(A,B)=+0.456).
        #   2x2: both True -> 1.6x (+0.06), both False -> 0.4x (-0.06), mixed -> 1.0x (0.00);
        #   single-tag fallback -> 1.4x/0.6x (+0.05/-0.04); both None -> 1.0x.
        # Real 1m (n=59): base=+33.66 -> live_A=+47.11 -> 2x2=+56.91 (inc=+9.80 P_inc=0.9895
        #   WF3_inc=[+3.60,+20.84,+7.61] yrs_inc={24:+11.32,25:+7.60,26:+7.97} LODO_inc=+8.06
        #   delays +1..+10m=+9.13..+10.03; TT(17):+85.4 vs FF(24):-9.1).
        mkt_rv_rk = _compute_core25_mkt_rv_rank20(bars_by_inst, target_day, min_basket_size=min_basket_size)
        ef_bgap = _compute_ef_beta_gap_prev_day_bps(bars_by_inst, target_day, min_basket_size=min_basket_size)
        cond_a = None if mkt_rv_rk is None else (mkt_rv_rk >= 0.65)
        cond_b = None if ef_bgap is None else (ef_bgap <= -40.0)
        if cond_a is not None and cond_b is not None:
            if cond_a and cond_b:
                conf = round(min(0.96, base_conf + 0.06), 4)
                sz_lbl = "size=1.6x"
            elif (not cond_a) and (not cond_b):
                conf = round(max(0.35, base_conf - 0.06), 4)
                sz_lbl = "size=0.4x"
            else:
                conf = round(base_conf, 4)
                sz_lbl = "size=1.0x"
            size_note = (
                f", mkt_RV={mkt_rv_rk:.2f}{'≥' if cond_a else '<'}0.65"
                f"&EF_bgap={ef_bgap:+.0f}{'≤' if cond_b else '>'}-40 ({sz_lbl})"
            )
        elif cond_a is not None:
            if cond_a:
                conf = round(min(0.96, base_conf + 0.05), 4)
                size_note = f", mkt_RV={mkt_rv_rk:.2f}≥0.65 (size=1.4x)"
            else:
                conf = round(max(0.35, base_conf - 0.04), 4)
                size_note = f", mkt_RV={mkt_rv_rk:.2f}<0.65 (size=0.6x)"
        elif cond_b is not None:
            if cond_b:
                conf = round(min(0.96, base_conf + 0.05), 4)
                size_note = f", EF_bgap={ef_bgap:+.0f}≤-40 (size=1.4x)"
            else:
                conf = round(max(0.35, base_conf - 0.04), 4)
                size_note = f", EF_bgap={ef_bgap:+.0f}>-40 (size=0.6x)"
        else:
            conf = round(base_conf, 4)
            size_note = ""
        candidates.append(
            (
                abs(res_bps),
                AlphaLabDetection(
                    signal_type="eq_air_lobeta_rvrk70_1100_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.010, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"AIR CORE-25 11:00 МСК (Baldi-Lanfranchi 2026 + RV_rank, не-ЦБ, 0 весов): "
                        f"низкая бета={beta:.2f}≤{max_beta:.2f}, |r1d|_rank20={rv_rk20:.2f}≥{min_rv_rank20:.2f}, "
                        f"RES={res_bps:+.0f}бп (EW={ew_mean:+.0f}бп, актив {raw_pre_bps:+.0f}бп{size_note}) — выкуп (лонг, 120м до 13:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def _compute_prev_rv_ratio20_10m(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    *,
    long_days: int = 20,
    min_hist_days: int = 15,
    min_10m_points: int = 15,
) -> float | None:
    """Compute strictly causal ratio of prior weekday 10m-close RV to its trailing 20d median."""
    by_day_10m: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= day_msk:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= b_end_m <= 1120 and math.isfinite(b.close) and b.close > 0.0:
            by_day_10m.setdefault(d_iso, {})[b_end_m // 10] = float(b.close)
    rvs: list[float] = []
    for d_iso in sorted(by_day_10m):
        pmap = by_day_10m[d_iso]
        if len(pmap) < min_10m_points:
            continue
        pxs = [pmap[k] for k in sorted(pmap)]
        rv_sq = 0.0
        for idx in range(1, len(pxs)):
            lr = math.log(pxs[idx] / pxs[idx - 1])
            rv_sq += lr * lr
        rvs.append(math.sqrt(rv_sq) * 10_000.0)
    if len(rvs) < min_hist_days:
        return None
    tail = sorted(rvs[-long_days:])
    mid = len(tail) // 2
    med = tail[mid] if len(tail) % 2 == 1 else 0.5 * (tail[mid - 1] + tail[mid])
    if med <= 1e-9:
        return None
    return rvs[-1] / med


def _compute_core25_mkt_rv_rank20(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
    *,
    min_basket_size: int = 12,
    long_days: int = 20,
    min_hist_days: int = 15,
) -> float | None:
    """Compute strictly causal cross-sectional mean of CORE-25 trailing 20d |r1d| percentile ranks."""
    ranks: list[float] = []
    for inst in sorted(bars_by_inst):
        if inst.strip().upper() not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if not bars:
            continue
        rk = _compute_prev_abs_r1d_rank20(
            bars,
            target_day,
            long_days=long_days,
            min_hist_days=min_hist_days,
        )
        if rk is not None and math.isfinite(rk):
            ranks.append(rk)
    if len(ranks) < min_basket_size:
        return None
    return sum(ranks) / len(ranks)


def evaluate_fair6_rvr125_nofx4_1500_resup80_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_rv_ratio: float = 1.25,
    min_res_bps: float = 80.0,
    max_res_bps: float = 500.0,
    min_roots: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 81 zero-parameter FORTS ALL6 RV-expansion EW-residual NOFX4 15:00 MSK cont long.

    Decomposes ``10:00->15:00 MSK`` returns into systematic (``beta * EW_ALL6``) and residual
    (``RES = r_i - beta * EW_ALL6``) via strictly causal trailing 20d OLS beta (``min_hist_days=15``,
    clipped ``[-1.5, 2.5]``). Zero BR/BM dependency. In volatility-expansion regimes (prior weekday
    ``prev_RV10m / med20_prev >= 1.25``), follows causal front ``NOFX4`` (``MX``/``RI``/``GD``/``SV``)
    upside residuals ``RES in [+80, +500] bps`` on non-CBR weekdays (``CONT->LONG``, hold ``180m -> 18:00 MSK``;
    native ``120m -> 17:00 MSK`` also strongly positive).

    Validated on full 2024-2026 MOEX ISS & real 1m (``miss_1m=1 [2025-09-29 RIZ5]``, 10.57..11.16 bp cost):
    - ``h=180m: n=53 (47d) ALL=+44.6 med=+31.7 TR=+25.3 OOS=+71.8 WR=77.3% PF=4.49 t=+3.36 WF5=5/5 D=0.25``
      ``exm=+50.0 DAY=+39.37 P0=0.9990 P12=0.9785 dr2=+30.8 dr3=+27.2 lodo=+36.6 loto=+38.8``
      ``2x=+33.9(OOS=+61.1,5/5) 3/3 yrs+ (+14.7/+27.3/+69.2) ttl=4:+124.9(100%) EX_GD=+52.8(5/5)``.
    - ``h=120m: n=53 (47d) ALL=+34.4 TR=+21.3 OOS=+52.7 WR=68.2% PF=3.55 t=+2.96 WF5=5/5 D=0.18 ttl=4:+95.1``.
    - Delays ``+1m:+44.4/+2m:+44.9/+5m:+46.0/+10m:+48.0/+20m:+48.3``; ``11/16`` plateau (16/16 positive);
      bell ``14:30 +27.9 -> 14:50 +42.9 -> 15:00 +44.6 -> 15:10 +32.9 -> 15:30 +25.0 -> 16:00 +16.0``.
    - Controls: ``OPP_RVR=-11.1(1/5), MID_RVR=-10.8(1/5), NO_RVR=+6.1(2/5), FLIP=-66.1(0/5),``
      ``DN_CONT=+5.7(3/5), OOU_SiCR=+1.7(2/5), EX_THU=+48.3``.
    - ``NOOV`` vs ``union(fair6_sysup_mxri_1500 | r3d100_gdsv_1500)`` (``16/53=30.2%``):
      ``n=37 (35d) ALL=+41.7 TR=+11.6 OOS=+85.8 WR=73.3% PF=6.45 t=+2.83 WF5=4/5 D=0.33 ttl=3:+136.0``.
    - CH 5m->10m parity: ``matched rv_ratio>=1.25 n=270 corr=+0.9437 P=89.1% R=86.0% A=94.8%;``
      ``RES>=+80 corr=+0.9886 A=100%``. Strictly SHADOW 0/5.
    """
    target_day: str | None = None
    nofx4 = ("MX", "RI", "GD", "SV")
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if not any(_is_cbr_forts_root(inst_u, r) for r in nofx4):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        msk = bars[-1].ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if 900 <= cur_end_m <= 905:
            d_iso = msk.strftime("%Y-%m-%d")
            if d_iso not in cbr_key_rate_dates:
                target_day = d_iso
                break
    if target_day is None:
        return []

    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=600,
        anchor_max_end=615,
        cur_min_end=900,
        cur_max_end=905,
        anchor_pick_first=True,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in nofx4:
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 900 <= b_end_m <= 905:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts:
            continue
        rv_ratio = _compute_prev_rv_ratio20_10m(bars, target_day)
        if rv_ratio is None or rv_ratio < min_rv_ratio:
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps <= max_res_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.67
                + 0.14 * min((res_bps - min_res_bps) / 140.0, 1.0)
                + 0.08 * min((rv_ratio - min_rv_ratio) / 0.50, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="fair6_rvr125_nofx4_1500_resup80_cont_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.010, 6),
                stop_price=round(cur.close * 0.993, 6),
                confidence_score=conf,
                reason_ru=(
                    f"FORTS ALL6 AIR 15:00 МСК (без BR/BM, не-ЦБ, 0 весов): RV_ratio20={rv_ratio:.2f}≥{min_rv_ratio:.2f}, "
                    f"остаток 10:00→15:00 RES={res_bps:+.0f}бп (актив {raw_ret_bps:+.0f}бп, бета={beta:.2f}, EW={ew_mean:+.0f}бп) — импульс (лонг, 180м до 18:00 / 120м до 17:00)"
                ),
            )
        )
    return detections


def evaluate_eq_air_hibeta_sysup_mktrv40_1600_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_beta: float = 1.15,
    max_mkt_rv_rank20: float = 0.40,
    min_ew_bps: float = 20.0,
    min_res_bps: float = 100.0,
    max_res_bps: float = 600.0,
    min_basket_size: int = 12,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 81 zero-parameter CORE-25 high-beta AIR + calm market RV regime 16:00 MSK cont long.

    In calm market-wide volatility regimes (cross-sectional mean of CORE-25 trailing 20d ``|r1d|``
    percentile ranks ``<= 0.40``), buys high-beta (``beta >= 1.15``) leaders with ``10:00->16:00 MSK``
    residuals ``RES in [+100, +600] bps`` on systematic-up sessions (``EW > +20 bps``, non-CBR weekdays,
    ``CAP-2/d``, hold ``120m -> 18:00 MSK``). Zero weights, zero BR/BM dependency.

    Validated on full 2024-2026 CORE-20 & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost):
    - ``n=49 (34d) ALL=+36.4 med=+30.4 TR=+15.8 OOS=+66.2 WR=75.0% PF=8.95 t=+2.84 WF5=4/5 D=0.34``
      ``exm=+38.3 DAY=+33.98 P0=0.9985 P12=0.9792 dr2=+23.9 dr3=+20.9 lodo=+27.5 loto=+29.1``
      ``2x=+22.4(OOS=+52.2,4/5) 3/3 yrs+ (+25.1/+11.4/+58.3) ttl=11:+82.5(72.7%) breadth=12/15``.
    - Outlier-proof: ``EX-2026-11-05 n=47 ALL=+27.5 OOS=+40.9 t=+3.18 D=0.20 ttl=9:+46.5``;
      ``EX-ALRS n=44 ALL=+29.1 OOS=+40.8 t=+3.21 D=0.21 ttl=8:+50.5``.
    - ``14/16`` 2D plateau PASS; delays ``+1m:+37.9/+2m:+36.9/+5m:+34.5/+10m:+21.2/+20m:+13.9``.
    - Controls: ``OPP_MKT=+15.8(1.19), MID_MKT=+11.0(3/5), LOW_B=-30.9(1/5), OPP_SYS=-2.2(2/5), FLIP=-64.4(0/5)``.
    - ``NOOV`` vs ``union(air_hb_1500 | eq_air_hb_frsjlo10_1600)`` (``15/49=30.6%``):
      ``n=34 (24d) ALL=+41.9 TR=+27.2 OOS=+62.9 WR=64.3% PF=5.53 t=+2.45 WF5=4/5 D=0.47 ttl=7:+113.7``.
    - CH 5m->1h parity: ``mkt_rvrk<=0.40 corr=+0.8806 A=88.0%; beta>=1.15 corr=+0.9308 A=91.2%;``
      ``EW_1600>+20 corr=+0.9904 A=92.6%; RES_1600>=+100 corr=+0.9664 A=96.2%``. Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, str]] = []
    basket_rets: list[float] = []
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or open_1000.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        ready.append((inst_u, cur, raw_pre_bps, day_msk))
        target_day = day_msk

    if target_day is None or len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    if ew_mean <= min_ew_bps:
        return []
    mkt_rv_rk = _compute_core25_mkt_rv_rank20(
        bars_by_inst,
        target_day,
        min_basket_size=min_basket_size,
    )
    if mkt_rv_rk is None or mkt_rv_rk > max_mkt_rv_rank20:
        return []
    betas = _compute_core25_causal_betas(
        bars_by_inst,
        target_day,
        min_basket_size=min_basket_size,
    )
    if not betas:
        return []

    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, raw_pre_bps, d_iso in ready:
        if d_iso != target_day:
            continue
        beta = betas.get(inst_u)
        if beta is None or beta < min_beta:
            continue
        res_bps = raw_pre_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps <= max_res_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((res_bps - min_res_bps) / 180.0, 1.0)
                + 0.08 * min((max_mkt_rv_rank20 - mkt_rv_rk) / 0.25, 1.0),
            ),
            4,
        )
        candidates.append(
            (
                abs(res_bps),
                AlphaLabDetection(
                    signal_type="eq_air_hibeta_sysup_mktrv40_1600_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.991, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"AIR CORE-25 16:00 МСК (спокойный рынок mkt_RV_rank20={mkt_rv_rk:.2f}≤{max_mkt_rv_rank20:.2f}, не-ЦБ, 0 весов): "
                        f"высокая бета={beta:.2f}≥{min_beta:.2f}, EW={ew_mean:+.0f}бп>+{min_ew_bps:.0f}, "
                        f"RES={res_bps:+.0f}бп (актив {raw_pre_bps:+.0f}бп) — импульс (лонг, 120м до 18:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_eq_air_allb_sysup_mktrv65_1300_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_mkt_rv_rank20: float = 0.65,
    min_ew_bps: float = 20.0,
    min_res_bps: float = 100.0,
    max_res_bps: float = 600.0,
    min_basket_size: int = 12,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 81 zero-parameter CORE-25 high-vol market AIR 13:00 MSK fade short.

    Mirror volatility regime to ``eq_air_hibeta_sysup_mktrv40_1600_cont_long``: in high market-wide
    volatility regimes (cross-sectional mean of CORE-25 trailing 20d ``|r1d|`` percentile ranks ``>= 0.65``),
    fades ``10:00->13:00 MSK`` upside residuals ``RES in [+100, +600] bps`` across all betas on
    systematic-up sessions (``EW > +20 bps``, non-CBR weekdays, ``CAP-2/d``, hold ``180m -> 16:00 MSK``;
    native ``120m -> 15:00 MSK`` also positive). Zero weights, zero BR/BM dependency.

    Validated on full 2024-2026 CORE-20 & 100% real 1m TQBR (``miss_1m=0``, 14 bps cost):
    - ``h=180m: n=79 (44d) ALL=+28.01 med=+33.7 TR=+19.4 OOS=+40.6 WR=78.1% PF=4.35 t=+3.20 WF5=4/5 D=0.18``
      ``exm=+26.8 DAY=+25.35 P0=0.9942 P12=0.8998 dr2=+21.1 dr3=+18.0 lodo=+24.5 loto=+22.5``
      ``2x=+14.0(OOS=+26.6,4/5) 3/3 yrs+ (+39.4/+5.2/+39.0) ttl=6:+75.5(100%) breadth=13/18``.
    - ``h=120m: n=79 (44d) ALL=+24.06 TR=+9.4 OOS=+45.6 WR=84.4% PF=5.87 t=+2.57 WF5=4/5 ttl=6:+95.5(100%)``.
    - ``14/16`` 2D plateau PASS; sharp bell ``12:00 +3.3 -> 13:00 +28.0 -> 14:00 -2.8 -> 15:00 -25.4``;
      delays ``+1m:+25.6/+2m:+24.5/+5m:+19.1/+10m:+17.7/+20m:+12.9``.
    - Controls: ``OPP_MKT=-30.0(2/5), MID_MKT=-17.6(1/5), NO_MKT=-1.3(2/5), FLIP=-56.0(0/5), EX_THU=+32.3(5/5)``.
    - ``NOOV`` vs ``er_am13_hi75_idio_eq_1300_fade_short`` (``41/79=51.9%``):
      ``n=38 (28d) ALL=+37.2 TR=+20.5 OOS=+60.2 WR=93.8% PF=136.50 t=+3.23 WF5=4/5 D=0.28 ttl=4:+77.4``.
    - CH 5m->1h parity: ``mkt_rvrk>=0.65 corr=+0.8806 P=85.7% A=86.7%; EW_1300>+20 corr=+0.9794 A=96.5%;``
      ``RES_1300>=+100 corr=+0.9513 A=97.5%``. Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, str]] = []
    basket_rets: list[float] = []
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (780 <= cur_end_m <= 785):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 780 <= b_end_m <= 785:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or open_1000.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        ready.append((inst_u, cur, raw_pre_bps, day_msk))
        target_day = day_msk

    if target_day is None or len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    if ew_mean <= min_ew_bps:
        return []
    mkt_rv_rk = _compute_core25_mkt_rv_rank20(
        bars_by_inst,
        target_day,
        min_basket_size=min_basket_size,
    )
    if mkt_rv_rk is None or mkt_rv_rk < min_mkt_rv_rank20:
        return []
    betas = _compute_core25_causal_betas(
        bars_by_inst,
        target_day,
        min_basket_size=min_basket_size,
    )
    if not betas:
        return []

    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, raw_pre_bps, d_iso in ready:
        if d_iso != target_day:
            continue
        beta = betas.get(inst_u)
        if beta is None:
            continue
        res_bps = raw_pre_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps <= max_res_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.67
                + 0.14 * min((res_bps - min_res_bps) / 180.0, 1.0)
                + 0.08 * min((mkt_rv_rk - min_mkt_rv_rank20) / 0.30, 1.0),
            ),
            4,
        )
        candidates.append(
            (
                abs(res_bps),
                AlphaLabDetection(
                    signal_type="eq_air_allb_sysup_mktrv65_1300_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.990, 6),
                    stop_price=round(cur.close * 1.008, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"AIR CORE-25 13:00 МСК (волатильный рынок mkt_RV_rank20={mkt_rv_rk:.2f}≥{min_mkt_rv_rank20:.2f}, не-ЦБ, 0 весов): "
                        f"EW={ew_mean:+.0f}бп>+{min_ew_bps:.0f}, бета={beta:.2f}, "
                        f"RES={res_bps:+.0f}бп (актив {raw_pre_bps:+.0f}бп) — возврат (шорт, 180м до 16:00 / 120м до 15:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def _select_front_all6_bars(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
) -> dict[str, list[TradeBar5m]]:
    """Select the most active contract per FORTS ALL6 root up to ``target_day`` (strictly causal)."""
    by_root: dict[str, list[tuple[float, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched = next((r for r in ("CR", "GD", "MX", "RI", "SV", "SI") if _is_cbr_forts_root(inst_u, r)), None)
        if matched is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if not bars:
            continue
        prior_qty = sum(
            float(b.sum_qty)
            for b in bars
            if (b.ts + timedelta(hours=3)).strftime("%Y-%m-%d") < target_day
        )
        if prior_qty <= 0.0:
            prior_qty = float(len(bars))
        by_root.setdefault(matched, []).append((prior_qty, inst_u, bars))
    return {
        root: max(cands, key=lambda item: (item[0], item[1]))[2]
        for root, cands in by_root.items()
    }


def _compute_all6_prev_mkt_rv_ratio20(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
    *,
    min_roots: int = 5,
    long_days: int = 20,
    min_hist_days: int = 15,
) -> float | None:
    """Compute strictly causal cross-sectional median of FORTS ALL6 trailing 20d RV ratios."""
    fronts = _select_front_all6_bars(bars_by_inst, target_day)
    ratios: list[float] = []
    for bars in fronts.values():
        rvr = _compute_prev_rv_ratio20_10m(
            bars,
            target_day,
            long_days=long_days,
            min_hist_days=min_hist_days,
        )
        if rvr is not None and math.isfinite(rvr):
            ratios.append(rvr)
    if len(ratios) < min_roots:
        return None
    ratios.sort()
    mid = len(ratios) // 2
    return ratios[mid] if len(ratios) % 2 == 1 else 0.5 * (ratios[mid - 1] + ratios[mid])


def _compute_all6_prev_day_ew_r1d_bps(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
    *,
    min_roots: int = 5,
    min_bars: int = 6,
) -> float | None:
    """Compute strictly causal equal-weight prior-weekday regular-session (10:00->18:40 MSK) return for ALL6."""
    fronts = _select_front_all6_bars(bars_by_inst, target_day)
    rets: list[float] = []
    for bars in fronts.values():
        by_day: dict[str, list[tuple[int, float]]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            if d_iso >= target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 1125 and math.isfinite(b.close) and b.close > 0.0:
                by_day.setdefault(d_iso, []).append((b_end_m, float(b.close)))
        if not by_day:
            continue
        prev_day = max(by_day)
        pts = sorted(by_day[prev_day])
        if len(pts) < min_bars or pts[0][1] <= 0.0:
            continue
        ret_bps = (pts[-1][1] / pts[0][1] - 1.0) * 10_000.0
        if math.isfinite(ret_bps):
            rets.append(ret_bps)
    if len(rets) < min_roots:
        return None
    return sum(rets) / len(rets)


def _compute_core25_prev_day_ew_r1d_bps(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
    *,
    min_basket_size: int = 12,
    min_bars: int = 6,
) -> float | None:
    """Compute strictly causal equal-weight prior-weekday regular-session (10:00->18:00 MSK) return for CORE-25."""
    rets: list[float] = []
    for inst in sorted(bars_by_inst):
        if inst.strip().upper() not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if not bars:
            continue
        r1d = _compute_core25_prev_day_r1d_bps(bars, target_day, min_bars=min_bars)
        if r1d is not None and math.isfinite(r1d):
            rets.append(r1d)
    if len(rets) < min_basket_size:
        return None
    return sum(rets) / len(rets)


def _compute_forts_class_prev_day_r1d_bps(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
    *,
    roots: tuple[str, ...],
    min_bars: int = 6,
) -> float | None:
    """Compute strictly causal mean prior-weekday regular-session (10:00->18:40 MSK) return for a FORTS class."""
    fronts = _select_front_all6_bars(bars_by_inst, target_day)
    rets: list[float] = []
    for raw_root in roots:
        bars = fronts.get(raw_root.strip().upper())
        if not bars:
            return None
        by_day: dict[str, list[tuple[int, float]]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            if d_iso >= target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 1125 and math.isfinite(b.close) and b.close > 0.0:
                by_day.setdefault(d_iso, []).append((b_end_m, float(b.close)))
        if not by_day:
            return None
        prev_day = max(by_day)
        pts = sorted(by_day[prev_day])
        if len(pts) < min_bars or pts[0][1] <= 0.0:
            return None
        ret_bps = (pts[-1][1] / pts[0][1] - 1.0) * 10_000.0
        if not math.isfinite(ret_bps):
            return None
        rets.append(ret_bps)
    return sum(rets) / len(rets) if len(rets) == len(roots) else None


def _compute_forts_class_prev_rv_ratio20(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
    *,
    roots: tuple[str, ...],
    long_days: int = 20,
    min_hist_days: int = 15,
) -> float | None:
    """Compute strictly causal mean prior-weekday 20d RV ratio for a FORTS asset class."""
    fronts = _select_front_all6_bars(bars_by_inst, target_day)
    ratios: list[float] = []
    for raw_root in roots:
        bars = fronts.get(raw_root.strip().upper())
        if not bars:
            return None
        rvr = _compute_prev_rv_ratio20_10m(
            bars,
            target_day,
            long_days=long_days,
            min_hist_days=min_hist_days,
        )
        if rvr is None or not math.isfinite(rvr):
            return None
        ratios.append(rvr)
    return sum(ratios) / len(ratios) if len(ratios) == len(roots) else None


def _compute_ef_gap_prev_day_bps(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
    *,
    min_basket_size: int = 12,
    min_forts_roots: int = 5,
    min_bars: int = 6,
) -> float | None:
    """Compute strictly causal cross-market close spread ``EQ_prevEW - FORTS_prevEW`` in bps."""
    eq_ew = _compute_core25_prev_day_ew_r1d_bps(
        bars_by_inst,
        target_day,
        min_basket_size=min_basket_size,
        min_bars=min_bars,
    )
    forts_ew = _compute_all6_prev_day_ew_r1d_bps(
        bars_by_inst,
        target_day,
        min_roots=min_forts_roots,
        min_bars=min_bars,
    )
    if eq_ew is None or forts_ew is None:
        return None
    val = eq_ew - forts_ew
    return val if math.isfinite(val) else None


def _compute_ef_beta_gap_prev_day_bps(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    target_day: str,
    *,
    long_days: int = 20,
    min_hist_days: int = 15,
    min_basket_size: int = 12,
    min_forts_roots: int = 5,
    min_bars: int = 6,
) -> float | None:
    """Compute strictly causal rolling 20d OLS residual ``EQ_prevEW - (mean_e + beta_ef*(FORTS_prevEW - mean_f))``."""
    fronts = _select_front_all6_bars(bars_by_inst, target_day)
    forts_by_day: dict[str, list[float]] = {}
    for bars in fronts.values():
        per_day: dict[str, list[tuple[int, float]]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            if d_iso >= target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 1125 and math.isfinite(b.close) and b.close > 0.0:
                per_day.setdefault(d_iso, []).append((b_end_m, float(b.close)))
        for d_iso, pts in per_day.items():
            pts_s = sorted(pts)
            if len(pts_s) >= min_bars and pts_s[0][1] > 0.0:
                r_bps = (pts_s[-1][1] / pts_s[0][1] - 1.0) * 10_000.0
                if math.isfinite(r_bps):
                    forts_by_day.setdefault(d_iso, []).append(r_bps)
    forts_ew = {
        d_iso: sum(vals) / len(vals)
        for d_iso, vals in forts_by_day.items()
        if len(vals) >= min_forts_roots
    }
    if not forts_ew:
        return None

    eq_by_day: dict[str, list[float]] = {}
    for inst in sorted(bars_by_inst):
        if inst.strip().upper() not in ALPHA_LAB_CORE_25_TQBR:
            continue
        per_day_e: dict[str, list[tuple[int, float]]] = {}
        for b in bars_by_inst[inst]:
            if not (math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0):
                continue
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            if d_iso >= target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 600 <= b_end_m <= 1085:
                per_day_e.setdefault(d_iso, []).append((b_end_m, float(b.close)))
        for d_iso, pts in per_day_e.items():
            pts_s = sorted(pts)
            if len(pts_s) >= min_bars and pts_s[0][1] > 0.0:
                r_bps = (pts_s[-1][1] / pts_s[0][1] - 1.0) * 10_000.0
                if math.isfinite(r_bps):
                    eq_by_day.setdefault(d_iso, []).append(r_bps)
    eq_ew = {
        d_iso: sum(vals) / len(vals)
        for d_iso, vals in eq_by_day.items()
        if len(vals) >= min_basket_size
    }
    common_days = sorted(set(forts_ew) & set(eq_ew))
    if len(common_days) < min_hist_days + 1:
        return None
    latest_day = common_days[-1]
    hist = [(forts_ew[d_iso], eq_ew[d_iso]) for d_iso in common_days[:-1]][-long_days:]
    mf = sum(x[0] for x in hist) / len(hist)
    me = sum(x[1] for x in hist) / len(hist)
    vf = sum((x[0] - mf) ** 2 for x in hist)
    beta_ef = sum((x[0] - mf) * (x[1] - me) for x in hist) / vf if vf > 1e-6 else 0.0
    resid = eq_ew[latest_day] - (me + beta_ef * (forts_ew[latest_day] - mf))
    return resid if math.isfinite(resid) else None


def evaluate_fair6_mktrvr115_mxri_1100_resdn45to80_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_mkt_rv_ratio: float = 1.15,
    min_drop_bps: float = 45.0,
    max_drop_bps_exclusive: float = 80.0,
    min_roots: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 82 disjoint FORTS ALL6 market RV-expansion MX/RI 11:00 MSK fade long.

    Strictly disjoint complement (``-80 < RES <= -45 bps``, 0.0% overlap) to
    ``fair6_ew_mxri_1100_resdn80_fade_long`` (``RES <= -80 bps``). In FORTS ALL6 market-wide
    volatility-expansion regimes (median prior-weekday 10m RV ratio vs 20d median ``>= 1.15``),
    buys causal front ``MX``/``RI`` on non-CBR weekdays when ``10:00->11:00 MSK`` residual
    ``RES = r_i - beta * EW_ALL6`` satisfies ``-80 < RES <= -45 bps`` (``FADE->LONG``,
    hold ``120m -> 13:00 MSK``). Zero weights, zero BR/BM dependency.

    Validated on full 2024-2026 MOEX ISS & 100% real 1m (``miss_1m=0``, 10.57..10.61 bp cost):
    - Disjoint ``-80 < RES <= -45``: ``n=32 (30d, d+=20/30) ALL=+37.61 med=+17.8 TR=+18.9 OOS=+64.9``
      ``WR=69.2% PF=7.26 t=+2.91 WF5=5/5 D=0.29 exm=+48.6 DAY=+32.57 P0=0.9948 P12=0.9485``
      ``dr2=+24.7 dr3=+20.2 lodo=+30.7 loto=+18.9 2x=+27.0(OOS=+54.3, WF5=5/5)``
      ``3/3 yrs+ (+24.8/+24.8/+54.1) ttl=3:+8.9(66.7%) MX:+64.9(13)/RI:+18.9(19)``.
    - Full ``RES <= -45`` (diagnostic): ``n=53 (42d) ALL=+45.58 OOS=+61.8 WR=72.7% PF=7.33 t=+4.32 WF5=5/5 2x=+35.0(5/5) ttl=7:+29.8``.
    - Delays ``+1m:+36.7/+2m:+36.2/+5m:+36.4/+10m:+27.7/+20m:+23.4``; ``7/7`` plateau cells positive;
      controls ``EX_THU=+39.0, OPP_MKT(<=0.85)=+0.1(OOS -20.4), MID_MKT=-10.5(OOS -23.5), FLIP=-58.8(0/5)``.
    - CH 5m->10m MSK parity: ``MKTRVR>=1.15 n=40 corr=+0.9449 P=92.9% R=81.2% A=90.0%``. Strictly SHADOW 0/5.
    """
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if not any(_is_cbr_forts_root(inst_u, r) for r in ("MX", "RI")):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        msk = bars[-1].ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if 660 <= cur_end_m <= 665:
            d_iso = msk.strftime("%Y-%m-%d")
            if d_iso not in cbr_key_rate_dates:
                target_day = d_iso
                break
    if target_day is None:
        return []

    mkt_rvr = _compute_all6_prev_mkt_rv_ratio20(bars_by_inst, target_day, min_roots=min_roots)
    if mkt_rvr is None or mkt_rvr < min_mkt_rv_ratio:
        return []

    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=600,
        anchor_max_end=615,
        cur_min_end=660,
        cur_max_end=665,
        anchor_pick_first=True,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in ("MX", "RI"):
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != target_day:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts:
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (-max_drop_bps_exclusive < res_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.92,
            0.67
            + 0.14 * min((abs(res_bps) - min_drop_bps) / 35.0, 1.0)
            + 0.08 * min((mkt_rvr - min_mkt_rv_ratio) / 0.40, 1.0),
        )
        # Iteration 85 zero-drop sizing: cross-market EF_gap = EQ_prevEW - FORTS_prevEW <= -40 bps
        # -> 1.4x (+0.05 conf), else 0.6x (-0.04 conf), fallback 1.0x. Beats E_prevEW<=-50 cleanly!
        # Full 1m (miss_1m=0, n=34, 14/20): base=+35.31 -> w=+51.04 (d=+15.73 P=0.9983
        # WF3=[8.11,17.25,12.65] yrs=3/3 {24:+12.1,25:+10.7,26:+19.7} LODO=+13.59
        # delays +1..+20m=+13.77..+15.61, 3/3 plateau -40..-20);
        # CH matched-day parity: n=43 corr=+0.9935 P=91.7% R=91.7% A=95.3%.
        ef_gap = _compute_ef_gap_prev_day_bps(bars_by_inst, target_day)
        if ef_gap is None:
            conf = round(base_conf, 4)
            size_note = ""
        elif ef_gap <= -40.0:
            conf = round(min(0.96, base_conf + 0.05), 4)
            size_note = f", EF_gap={ef_gap:+.0f}бп≤-40 (size=1.4x)"
        else:
            conf = round(max(0.35, base_conf - 0.04), 4)
            size_note = f", EF_gap={ef_gap:+.0f}бп>-40 (size=0.6x)"
        detections.append(
            AlphaLabDetection(
                signal_type="fair6_mktrvr115_mxri_1100_resdn45to80_fade_long",
                ticker=ticker,
                direction="long",
                entry_price=cur.close,
                target_price=round(cur.close * 1.008, 6),
                stop_price=round(cur.close * 0.994, 6),
                confidence_score=conf,
                reason_ru=(
                    f"FORTS ALL6 MKTRVR={mkt_rvr:.2f}≥{min_mkt_rv_ratio:.2f} + AIR {root} 11:00 МСК (0% overlap): "
                    f"остаток RES={res_bps:+.0f}бп∈(-{max_drop_bps_exclusive:.0f},-{min_drop_bps:.0f}] "
                    f"(актив {raw_ret_bps:+.0f}бп, бета={beta:.2f}, EW_ALL6={ew_mean:+.0f}бп{size_note}, без BR/BM, не-ЦБ, 0 весов) — выкуп (лонг, 120м до 13:00)"
                ),
            )
        )
    return detections


def _find_forts_trigger_day_msk(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    roots: tuple[str, ...],
    cur_min_end: int,
    cur_max_end: int,
    cbr_key_rate_dates: frozenset[str],
) -> str | None:
    """Locate the non-CBR weekday MSK date if any target FORTS root closes inside the trigger slot."""
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if not any(_is_cbr_forts_root(inst_u, r) for r in roots):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        msk = bars[-1].ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if cur_min_end <= cur_end_m <= cur_max_end:
            d_iso = msk.strftime("%Y-%m-%d")
            if d_iso not in cbr_key_rate_dates:
                return d_iso
    return None


def _is_single_shot_forts_trigger(
    bars: Sequence[TradeBar5m],
    day_msk: str,
    cur_min_end: int,
    cur_max_end: int,
) -> bool:
    """Return True iff the last bar is the sole bar inside the MSK trigger slot today."""
    cur = bars[-1]
    today_triggers = 0
    first_trigger_ts: datetime | None = None
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.strftime("%Y-%m-%d") != day_msk:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if cur_min_end <= b_end_m <= cur_max_end:
            today_triggers += 1
            if first_trigger_ts is None:
                first_trigger_ts = b.ts
    return today_triggers == 1 and first_trigger_ts == cur.ts


def evaluate_eq_mktrv40_nofx4_1600_resup45to80_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_eq_mkt_rv_rank20: float = 0.40,
    min_res_bps: float = 45.0,
    max_res_bps_exclusive: float = 80.0,
    min_roots: int = 5,
    min_eq_basket_size: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 83 cross-market calm-equity NOFX4 16:00 MSK disjoint fade short.

    When CORE-25 prior-weekday market volatility rank ``mkt_RV_rank20 <= 0.40`` (calm equities),
    fades causal front ``NOFX4 = GD/SV/MX/RI`` contracts at ``16:00..16:05 MSK`` when the
    ``14:00->16:00 MSK`` beta-adjusted residual vs ``EW_ALL6`` satisfies ``+45 <= RES < +80 bps``
    (strictly disjoint from the ``>= +80 bps`` tail; ``FADE->SHORT``, hold ``160m -> 18:40 MSK``).

    Validated on 3-yr MOEX ISS 2024-2026 & real 1m (10.14..11.16 bp cost, 0 weights, 0 BR/BM):
    - Real 1m (``n=44, 41d, miss_1m=9; +10m fb n=53 ALL=+44.5 OOS=+73.5 WF5=4/5 TTL=11:+81.9``):
      ``ALL=+52.61 med=+28.7 TR=+55.5 OOS=+48.4 WR=72.2% PF=2.91 t=+2.49 WF5=5/5 D=0.33``
      ``exm=+58.5 DAY=+48.12 (P0=0.9935, P12=0.9645) dr2=+29.7 dr3=+22.9 lodo=+38.5 loto=+39.9``
      ``2x=+41.8 (4/5) 3/3 yrs+ (+67.5/+7.3/+80.5) TTL=8:+101.6 (75.0%) 4/4 корня+``.
    - Delays ``+1m:+53.2..+20m:+45.3``; ``EX-2026-01-29=+38.5, EX-SV=+41.6``; ``10m-1m corr=+0.9921``.
    - Controls: ``TAIL>=80=+5.6(OOS -70.0), OPP_MKT=-21.3, MID_MKT=-25.3, NO_MKT=-1.1, FLIP=-74.2(0/5),``
      ``OPP_DIR=-25.5, OOU_SiCR=-40.3, EX_THU=+49.7(TTL +102.9)``; ``5/5`` plateau.
    - ``0.0%`` overlap vs ``eq_prewew50_gdsv_1600``; ``NOOV`` vs ``(rsj20|er12|C2) n=28 ALL=+42.5 OOS=+62.5 4/5``.
    - CH 5m->10m/1h MSK parity: ``EQ_mkt_rvrk<=0.40 corr=+0.9851 A=97.0%; RES>=+45 A=97.7%; RES<+80 A=98.8%``.
    Strictly SHADOW 0/5.
    """
    target_day = _find_forts_trigger_day_msk(
        bars_by_inst,
        roots=("GD", "SV", "MX", "RI"),
        cur_min_end=960,
        cur_max_end=965,
        cbr_key_rate_dates=cbr_key_rate_dates,
    )
    if target_day is None:
        return []
    eq_mkt_rvrk = _compute_core25_mkt_rv_rank20(
        bars_by_inst,
        target_day,
        min_basket_size=min_eq_basket_size,
    )
    if eq_mkt_rvrk is None or eq_mkt_rvrk > max_eq_mkt_rv_rank20:
        return []
    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=830,
        anchor_max_end=845,
        cur_min_end=960,
        cur_max_end=965,
        anchor_pick_first=False,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in ("GD", "SV", "MX", "RI"):
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        if not _is_single_shot_forts_trigger(bars, target_day, 960, 965):
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps < max_res_bps_exclusive):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((res_bps - min_res_bps) / 35.0, 1.0)
                + 0.08 * min((max_eq_mkt_rv_rank20 - eq_mkt_rvrk) / 0.20, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="eq_mktrv40_nofx4_1600_resup45to80_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.991, 6),
                stop_price=round(cur.close * 1.007, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Спокойный рынок акций EQ_mktRV={eq_mkt_rvrk:.2f}≤{max_eq_mkt_rv_rank20:.2f} + AIR {root} 16:00 МСК (0% overlap с ≥+80): "
                    f"остаток 14→16 RES={res_bps:+.0f}бп∈[+{min_res_bps:.0f},+{max_res_bps_exclusive:.0f}) "
                    f"(актив {raw_ret_bps:+.0f}бп, бета={beta:.2f}, EW_ALL6={ew_mean:+.0f}бп, без BR/BM, не-ЦБ, 0 весов) — фиксация (шорт, 160м до 18:40)"
                ),
            )
        )
    return detections


def evaluate_eq_prewew50_gdsv_1600_resup45_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_eq_prev_ew_bps: float = -50.0,
    min_res_bps: float = 45.0,
    max_res_bps: float = 500.0,
    min_roots: int = 5,
    min_eq_basket_size: int = 12,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 83 cross-market down-equity-prevday GD/SV 16:00 MSK fade short.

    When CORE-25 equal-weight prior-weekday return (10:00->18:00 MSK) is ``<= -50 bps``,
    fades causal front ``GD``/``SV`` contracts at ``16:00..16:05 MSK`` when the ``10:00->16:00 MSK``
    beta-adjusted residual vs ``EW_ALL6`` lies in ``[+45, +500] bps`` (``FADE->SHORT``,
    hold ``160m -> 18:40 MSK``; native ``120m`` also positive).

    Validated on 3-yr MOEX ISS 2024-2026 & real 1m (10.14..11.16 bp cost, 0 weights, 0 BR/BM):
    - Real 1m (``n=82, 65d, miss_1m=15; +10m fb n=97 ALL=+23.4 OOS=+31.5 WF5=4/5 TTL=16:+36.2``):
      ``ALL=+30.12 med=+20.7 TR=+28.0 OOS=+33.2 WR=63.6% PF=3.25 t=+2.72 WF5=4/5 D=0.15``
      ``exm=+29.6 DAY=+33.52 (P0=0.9960, P12=0.9507) dr2=+21.5 dr3=+18.3 lodo=+25.6 loto=+11.4``
      ``2x=+19.4 (4/5) 3/3 yrs+ (+32.5/+31.7/+28.6) TTL=15:+30.3 (66.7%) GD:+11.4(33)/SV:+42.8(49)``.
    - Delays ``+1m:+29.2..+20m:+27.3``; ``EX-2024-05-31=+25.6, EX-SV=+11.4``; ``10m-1m corr=+0.9819``.
    - Controls: ``OPP_COND(>=+50)=-20.4, MID=+5.8, NO_COND=+8.2, FLIP=-51.6(0/5), OPP_DIR=-16.7,``
      ``OOU_MXRI=-37.3, OOU_SiCR=-21.2, EX_THU=+22.5(5/5)``. ``0.0%`` overlap vs C1;
      ``NOOV`` vs ``(rsj20|er12) n=36 ALL=+31.7 OOS=+34.9 WR=66.7% WF5=4/5``.
    - CH 5m->10m/1h MSK parity: ``EQ_prevEW_1800<=-50 corr=+0.9952 A=97.6%; GD/SV 10->16 RES>=+45 corr=+0.9976 A=100.0%``.
    Strictly SHADOW 0/5.
    """
    target_day = _find_forts_trigger_day_msk(
        bars_by_inst,
        roots=("GD", "SV"),
        cur_min_end=960,
        cur_max_end=965,
        cbr_key_rate_dates=cbr_key_rate_dates,
    )
    if target_day is None:
        return []
    eq_prev_ew = _compute_core25_prev_day_ew_r1d_bps(
        bars_by_inst,
        target_day,
        min_basket_size=min_eq_basket_size,
    )
    if eq_prev_ew is None or eq_prev_ew > max_eq_prev_ew_bps:
        return []
    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=600,
        anchor_max_end=615,
        cur_min_end=960,
        cur_max_end=965,
        anchor_pick_first=True,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in ("GD", "SV"):
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        if not _is_single_shot_forts_trigger(bars, target_day, 960, 965):
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps <= max_res_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.67
                + 0.14 * min((res_bps - min_res_bps) / 100.0, 1.0)
                + 0.08 * min((max_eq_prev_ew_bps - eq_prev_ew) / 100.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="eq_prewew50_gdsv_1600_resup45_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.991, 6),
                stop_price=round(cur.close * 1.007, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Снижение акций пред. дня EQ_prevEW={eq_prev_ew:+.0f}бп≤{max_eq_prev_ew_bps:.0f} + AIR {root} 16:00 МСК: "
                    f"остаток 10→16 RES={res_bps:+.0f}бп∈[+{min_res_bps:.0f},+{max_res_bps:.0f}] "
                    f"(актив {raw_ret_bps:+.0f}бп, бета={beta:.2f}, EW_ALL6={ew_mean:+.0f}бп, без BR/BM, не-ЦБ, 0 весов) — фиксация (шорт, 160м до 18:40)"
                ),
            )
        )
    return detections


def evaluate_forts_prewew50_sicr_1530_resdn45_cont_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_forts_prev_ew_bps: float = 50.0,
    min_drop_bps: float = 45.0,
    max_drop_bps: float = 500.0,
    min_roots: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 83 FORTS prev_EW_ALL6>=+50 Si/CR 15:30 MSK continuation short.

    When prior-weekday FORTS ALL6 equal-weight return (10:00->18:40 MSK) is ``>= +50 bps``,
    continues short on causal front ``Si``/``CR`` contracts at ``15:30..15:35 MSK`` when the
    ``10:00->15:30 MSK`` beta-adjusted residual vs ``EW_ALL6`` lies in ``[-500, -45] bps``
    (``CONT->SHORT``, hold ``180m -> 18:30 MSK``; native ``120m`` also passes).

    Validated on 3-yr MOEX ISS 2024-2026 & real 1m (10.06..10.12 bp cost, 0 weights, 0 BR/BM):
    - Real 1m (``n=29, 19d, miss_1m=10; +10m fb n=39 ALL=+21.7 OOS=+18.1 WF5=5/5 TTL=5:+8.2``):
      ``h=180m ALL=+33.56 med=+39.8 TR=+31.9 OOS=+35.9 WR=83.3% PF=9.85 t=+4.30 WF5=5/5 D=0.28``
      ``exm=+29.5 DAY=+27.15 (P0=0.9980, P12=0.9530) dr2=+26.0 dr3=+22.5 lodo=+29.0 loto=+23.6``
      ``2x=+23.4 (4/5) 3/3 yrs+ (+41.3/+17.5/+35.9) TTL=2:+67.0 (100%) CR:+49.8(11)/Si:+23.6(18)``.
    - Native ``h=120m``: ``ALL=+20.7 TR=+16.8 OOS=+26.2 WR=66.7% PF=6.19 t=+3.10 WF5=5/5 TTL=2:+40.3``.
    - Delays ``+1m:+32.2..+20m:+24.0``; ``EX-2024-06-18=+29.0, EX-CR=+23.6``; ``10m-1m corr=+0.9871``.
    - Controls: ``OPP_COND(<=-50)=-10.3, MID=+14.9, NO_COND=+10.1, FLIP=-53.9(0/5), OPP_DIR=-1.3,``
      ``OOU_MXRI=-2.5, EX_THU=+36.2(5/5)``; ``5/5`` plateau; ``13.8%`` ov vs ``er_am16_lo15_sicr_1600``.
    - CH 5m->10m MSK parity: ``FORTS_EW_ALL6>=+50 corr=+0.9983 P=100% A=100.0%; Si/CR 10->15:30 RES<=-45 corr=+0.9950 A=96.2%``.
    Strictly SHADOW 0/5.
    """
    target_day = _find_forts_trigger_day_msk(
        bars_by_inst,
        roots=("SI", "CR"),
        cur_min_end=930,
        cur_max_end=935,
        cbr_key_rate_dates=cbr_key_rate_dates,
    )
    if target_day is None:
        return []
    forts_prev_ew = _compute_all6_prev_day_ew_r1d_bps(bars_by_inst, target_day, min_roots=min_roots)
    if forts_prev_ew is None or forts_prev_ew < min_forts_prev_ew_bps:
        return []
    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=600,
        anchor_max_end=615,
        cur_min_end=930,
        cur_max_end=935,
        anchor_pick_first=True,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in ("SI", "CR"):
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        if not _is_single_shot_forts_trigger(bars, target_day, 930, 935):
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (-max_drop_bps <= res_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((abs(res_bps) - min_drop_bps) / 80.0, 1.0)
                + 0.08 * min((forts_prev_ew - min_forts_prev_ew_bps) / 80.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="forts_prewew50_sicr_1530_resdn45_cont_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.993, 6),
                stop_price=round(cur.close * 1.005, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Рост FORTS ALL6 пред. дня EW={forts_prev_ew:+.0f}бп≥+{min_forts_prev_ew_bps:.0f} + AIR {root} 15:30 МСК: "
                    f"остаток 10→15:30 RES={res_bps:+.0f}бп∈[-{max_drop_bps:.0f},-{min_drop_bps:.0f}] "
                    f"(актив {raw_ret_bps:+.0f}бп, бета={beta:.2f}, EW_ALL6={ew_mean:+.0f}бп, без BR/BM, не-ЦБ, 0 весов) — продолжение (шорт, 120м/180м до 18:30)"
                ),
            )
        )
    return detections


def evaluate_eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    min_forts_mkt_rv_ratio: float = 1.15,
    min_beta: float = 1.15,
    min_ew_bps: float = 20.0,
    min_drop_bps: float = 60.0,
    max_drop_bps_exclusive: float = 100.0,
    min_basket_size: int = 12,
    min_forts_roots: int = 5,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 83 cross-market FORTS MKTRVR>=1.15 CORE-25 high-beta 17:00 MSK disjoint fade long.

    In FORTS ALL6 market volatility-expansion regimes (median prior-weekday 10m RV ratio ``>= 1.15``),
    when CORE-25 equal-weight return ``10:00->17:00 MSK`` is ``>= +20 bps``, buys high-beta
    (``beta_20d >= 1.15``) equities whose residual lies in the disjoint band ``-100 < RES <= -60 bps``
    (``0.0%`` overlap vs ``pclv20_idio150_eq_1700_fade_long``; ``FADE->LONG``, hold ``100m -> 18:40 MSK``,
    ``CAP-2/d``).

    Validated on 3-yr MOEX ISS 2024-2026 & 100% real 1m (``miss_1m=0``, 14 bp cost, 0 weights, 0 BR/BM):
    - ``h=100m (18:40)``: ``n=40 (29d) ALL=+55.95 med=+22.0 TR=+52.1 OOS=+61.8 WR=68.8% PF=8.08 t=+3.00``
      ``WF5=4/5 D=0.34 exm=+66.2 DAY=+36.85 (P0=0.9902, P12=0.9183) dr2=+28.3 dr3=+19.0 lodo=+36.9 loto=+43.6``
      ``2x=+41.9 (4/5) 3/3 yrs+ (+7.9/+97.7/+74.6) TTL=6:+57.3 (83.3%) breadth=10/15``.
    - Native ``h=60m (18:00)``: ``ALL=+27.1 TR=+18.1 OOS=+40.5 WR=75.0% PF=12.27 t=+2.42 WF5=5/5 TTL=6:+32.9``.
    - Delays ``+1m:+57.3..+20m:+53.8``; ``EX-2025-07-14=+36.9, EX-GAZP=+43.6``; ``5/5`` plateau.
    - Controls: ``TAIL<=-100=-17.5(WR 20%), MID_MKT=-82.2(WR 0%), OPP_SYS=-21.2, FLIP=-84.0(0/5), EX_THU=+54.0``.
    - CH 5m->10m/1h MSK parity: ``MKTRVR>=1.15 A=90.0%; EW_1700>=+20 corr=+0.9949 A=97.5%;``
      ``RES_1700<=-60 corr=+0.9846 A=96.3%; RES_1700<=-100 A=97.4%``. Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, str]] = []
    basket_rets: list[float] = []
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1020 <= cur_end_m <= 1025):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        if day_msk in cbr_key_rate_dates:
            continue
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        open_1000: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if open_1000 is None and 600 <= b_end_m <= 615:
                open_1000 = b
            if 1020 <= b_end_m <= 1025:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or open_1000 is None or open_1000.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / open_1000.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        ready.append((inst_u, cur, raw_pre_bps, day_msk))
        target_day = day_msk

    if target_day is None or len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    if ew_mean < min_ew_bps:
        return []
    forts_mkt_rvr = _compute_all6_prev_mkt_rv_ratio20(
        bars_by_inst,
        target_day,
        min_roots=min_forts_roots,
    )
    if forts_mkt_rvr is None or forts_mkt_rvr < min_forts_mkt_rv_ratio:
        return []
    betas = _compute_core25_causal_betas(
        bars_by_inst,
        target_day,
        min_basket_size=min_basket_size,
    )
    if not betas:
        return []

    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, raw_pre_bps, d_iso in ready:
        if d_iso != target_day:
            continue
        beta = betas.get(inst_u)
        if beta is None or beta < min_beta:
            continue
        res_bps = raw_pre_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (-max_drop_bps_exclusive < res_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.94,
                0.69
                + 0.14 * min((abs(res_bps) - min_drop_bps) / 40.0, 1.0)
                + 0.08 * min((forts_mkt_rvr - min_forts_mkt_rv_ratio) / 0.40, 1.0),
            ),
            4,
        )
        candidates.append(
            (
                abs(res_bps),
                AlphaLabDetection(
                    signal_type="eq_air_hibeta_fmktrvr115_sysup_1700_resdn60to100_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Кросс-рыночный FORTS MKTRVR={forts_mkt_rvr:.2f}≥{min_forts_mkt_rv_ratio:.2f} + CORE-25 17:00 МСК "
                        f"(бета={beta:.2f}≥{min_beta:.2f}, EW={ew_mean:+.0f}бп≥+{min_ew_bps:.0f}, 0% overlap с ≤-100): "
                        f"остаток 10→17 RES={res_bps:+.0f}бп∈(-{max_drop_bps_exclusive:.0f},-{min_drop_bps:.0f}] "
                        f"(актив {raw_pre_bps:+.0f}бп, не-ЦБ, 0 весов) — выкуп (лонг, 60м/100м до 18:40, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_fpew50_all6_1030_resup45_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_forts_prev_ew_bps: float = -50.0,
    min_res_bps: float = 45.0,
    max_res_bps_exclusive: float = 500.0,
    min_roots: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 84 empty-slot FORTS prevEW<=-50 ALL6 10:30 MSK AIR fade short.

    When prior-weekday regular-session equal-weight return across FORTS ALL6
    (``GD/SV/MX/RI/Si/CR``, 10:00->18:40 MSK) is ``<= -50 bps``, fades causal front ALL6
    contracts at ``10:30..10:35 MSK`` when the ``10:00->10:30 MSK`` beta-adjusted residual
    ``RES = r_i - beta * EW_ALL6`` satisfies ``+45 <= RES < +500 bps`` (``FADE->SHORT``,
    hold ``120m -> 12:30 MSK``). Zero weights, zero BR/BM dependency.

    Validated on full 2024-2026 MOEX ISS & 100% real 1m (``miss_1m=0``, 10.06..11.16 bp cost):
    - ``n=71 (53d) ALL=+20.1 med=+8.6 TR=+13.6 OOS=+29.5 WR=62.1% PF=3.84 t=+2.51 WF5=4/5 D=0.22``
      ``exm=+27.8 DAY=+21.60 (P0=0.9935, P12=0.8645) dr2=+11.7 dr3=+8.4 lodo=+15.1 loto=+13.5``
      ``2x=+9.6 (OOS=+19.0) 3/3 yrs+ (+20.9/+6.3/+29.5) TTL=5:+24.90 (WR=100.0%)``.
    - ``4/5`` active roots positive (``CR+25.5, SV+52.4, Si+11.7, RI+11.5, MX-12.8``);
      delays ``+1m..+20m=+19.1..+21.8``; ``19/20`` 2D plateau PASS; ``5/5`` bell ``10:20..11:00+``;
      ``EX top day=+15.1 (4/5)``; ``NOOV`` vs ``rv5_120_sicr_1030|mxri_1030_pclv20 n=41 +19.7 OOS=+36.2 (4/5)``.
    - Controls: ``OPP(>=+50)=-11.9, MID=-0.3, NO_COND=+4.5, FLIP=-41.2(0/5), EX_THU=+17.9``.
    - CH 5m->10m MSK parity: ``FORTS_EW_ALL6<=-50 corr=+0.9983 A=100.0%; 10:00->10:30 RES>=+45 corr=+0.9750 A=98.2%``.
    Strictly SHADOW 0/5.
    """
    all6 = ("GD", "SV", "MX", "RI", "SI", "CR")
    target_day = _find_forts_trigger_day_msk(
        bars_by_inst,
        roots=all6,
        cur_min_end=630,
        cur_max_end=635,
        cbr_key_rate_dates=cbr_key_rate_dates,
    )
    if target_day is None:
        return []
    forts_prev_ew = _compute_all6_prev_day_ew_r1d_bps(bars_by_inst, target_day, min_roots=min_roots)
    if forts_prev_ew is None or forts_prev_ew > max_forts_prev_ew_bps:
        return []
    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=600,
        anchor_max_end=615,
        cur_min_end=630,
        cur_max_end=635,
        anchor_pick_first=True,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in all6:
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        if not _is_single_shot_forts_trigger(bars, target_day, 630, 635):
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps < max_res_bps_exclusive):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.67
                + 0.14 * min((res_bps - min_res_bps) / 60.0, 1.0)
                + 0.08 * min((max_forts_prev_ew_bps - forts_prev_ew) / 80.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="fpew50_all6_1030_resup45_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Снижение FORTS ALL6 пред. дня EW={forts_prev_ew:+.0f}бп≤{max_forts_prev_ew_bps:.0f} + AIR {root} 10:30 МСК: "
                    f"остаток 10:00→10:30 RES={res_bps:+.0f}бп≥+{min_res_bps:.0f} "
                    f"(актив {raw_ret_bps:+.0f}бп, бета={beta:.2f}, EW_ALL6={ew_mean:+.0f}бп, без BR/BM, не-ЦБ, 0 весов) — откат (шорт, 120м до 12:30)"
                ),
            )
        )
    return detections


def evaluate_fpew50_mxri_1400_resdn45_cont_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_forts_prev_ew_bps: float = -50.0,
    min_drop_bps: float = 45.0,
    max_drop_bps_exclusive: float = 500.0,
    min_roots: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 84 empty-slot FORTS prevEW<=-50 MX/RI 14:00 MSK AIR cont short.

    When prior-weekday regular-session equal-weight return across FORTS ALL6 is ``<= -50 bps``,
    follows causal front ``MX``/``RI`` at ``13:55..14:00 MSK`` (pre-clearing close) when the
    ``12:00->14:00 MSK`` beta-adjusted residual satisfies ``-500 < RES <= -45 bps``
    (``CONT->SHORT``, hold ``120m -> 16:00 MSK``). Zero weights, zero BR/BM dependency.

    Validated on full 2024-2026 MOEX ISS & 100% real 1m (``miss_1m=0``, 10.57..10.61 bp cost):
    - ``n=51 (39d) ALL=+21.82 med=+15.8 TR=+19.6 OOS=+25.0 WR=76.2% PF=3.70 t=+2.83 WF5=5/5 D=0.35``
      ``exm=+24.3 DAY=+15.94 (P0=0.9865) dr2=+11.0 dr3=+9.2 lodo=+15.7 loto=+21.7``
      ``2x=+11.2 (OOS=+14.4) 3/3 yrs+ (+26.4/+6.9/+24.9) MX+21.7(16)/RI+21.9(35)``.
    - Post-clearing ``14:05->16:05``: ``ALL=+16.33 OOS=+26.4 WR=76.2% PF=5.74 WF5=4/5``;
      ``TTL(10)=-0.9 (60%)`` at ``120m``, ``+18.6 (70%)`` at ``180m``.
    - ``15/20`` 2D plateau PASS; delays ``+1m..+20m=+22.4..+23.4``; sharp bell peak at ``14:00``;
      ``NOOV`` vs ``wide7|wide150`` ``45/51 (88.2% orth) ALL=+15.8 OOS=+20.9 WF5=4/5``.
    - Controls: ``OPP(>=+50)=-71.4(1/5), MID=-10.9(1/5), NO_COND=-5.6(1/5), FLIP=-43.0(0/5), EX_THU=+24.1``.
    - CH 5m->10m MSK parity: ``FORTS_EW_ALL6<=-50 corr=+0.9983 A=100.0%; MX/RI 12->14 RES<=-45 corr=+0.9874 A=96.2%``.
    Strictly SHADOW 0/5.
    """
    target_day = _find_forts_trigger_day_msk(
        bars_by_inst,
        roots=("MX", "RI"),
        cur_min_end=835,
        cur_max_end=840,
        cbr_key_rate_dates=cbr_key_rate_dates,
    )
    if target_day is None:
        return []
    forts_prev_ew = _compute_all6_prev_day_ew_r1d_bps(bars_by_inst, target_day, min_roots=min_roots)
    if forts_prev_ew is None or forts_prev_ew > max_forts_prev_ew_bps:
        return []
    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=710,
        anchor_max_end=725,
        cur_min_end=835,
        cur_max_end=840,
        anchor_pick_first=False,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in ("MX", "RI"):
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        if not _is_single_shot_forts_trigger(bars, target_day, 835, 840):
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (-max_drop_bps_exclusive < res_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.93,
            0.68
            + 0.14 * min((abs(res_bps) - min_drop_bps) / 60.0, 1.0)
            + 0.08 * min((max_forts_prev_ew_bps - forts_prev_ew) / 80.0, 1.0),
        )
        # Iteration 85 zero-drop sizing: equity-index futures (MX/RI) prior-day 20d RV ratio >= 1.15
        # -> 1.4x (+0.05 conf), else 0.6x (-0.04 conf), fallback 1.0x.
        # Real 1m (n=51, 21/30): base=+21.82 -> w=+29.24 (d=+7.42 P=0.9678 WF3=[5.17,4.35,12.32]
        # yrs=3/3 {24:+4.5,25:+5.4,26:+8.6} LODO=+4.57 ttl(10)=+10.9 delays +1..+20m=+4.4..+8.0,
        # 3/3 plateau 1.05..1.20); CH matched-day sqrt-RV parity: n=47 corr=+0.6879 P=76.5% R=81.2% A=85.1%.
        rvr_eq = _compute_forts_class_prev_rv_ratio20(bars_by_inst, target_day, roots=("MX", "RI"))
        if rvr_eq is None:
            conf = round(base_conf, 4)
            size_note = ""
        elif rvr_eq >= 1.15:
            conf = round(min(0.96, base_conf + 0.05), 4)
            size_note = f", RVR_EQ={rvr_eq:.2f}≥1.15 (size=1.4x)"
        else:
            conf = round(max(0.35, base_conf - 0.04), 4)
            size_note = f", RVR_EQ={rvr_eq:.2f}<1.15 (size=0.6x)"
        detections.append(
            AlphaLabDetection(
                signal_type="fpew50_mxri_1400_resdn45_cont_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Снижение FORTS ALL6 пред. дня EW={forts_prev_ew:+.0f}бп≤{max_forts_prev_ew_bps:.0f} + AIR {root} 14:00 МСК: "
                    f"остаток 12:00→14:00 RES={res_bps:+.0f}бп≤-{min_drop_bps:.0f} "
                    f"(актив {raw_ret_bps:+.0f}бп, бета={beta:.2f}, EW_ALL6={ew_mean:+.0f}бп{size_note}, без BR/BM, не-ЦБ, 0 весов) — продолжение (шорт, 120м до 16:00)"
                ),
            )
        )
    return detections


def evaluate_fpew50_sysdn_eq_1800_resup100_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_forts_prev_ew_bps: float = -50.0,
    max_ew_bps: float = -20.0,
    min_res_bps: float = 100.0,
    max_res_bps_exclusive: float = 600.0,
    min_basket_size: int = 12,
    min_forts_roots: int = 5,
    max_per_day: int = 2,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 84 cross-market FORTS prevEW<=-50 -> CORE-25 18:00 MSK fade short.

    When prior-weekday regular-session equal-weight return across FORTS ALL6 is ``<= -50 bps``
    and CORE-25 fell over ``15:00->18:00 MSK`` (``EW <= -20 bps``), fades the top-2 positive
    beta-adjusted residual outliers (``+100 <= RES < +600 bps``, ``FADE->SHORT``, hold
    ``120m -> 20:00 MSK``, ``CAP-2/day``). Zero weights, zero BR/BM dependency.

    Validated on full 2024-2026 CORE-20/25 MOEX ISS & 100% real 1m (``miss_1m=0``, 14 bp cost):
    - ``n=66 (44d) ALL=+23.15 med=+5.3 TR=+15.9 OOS=+33.6 WR=55.6% PF=3.99 t=+2.83 WF5=5/5 D=0.32``
      ``exm=+17.1 DAY=+21.57 (P0=0.9900, P12=0.8522) dr2=+15.2 dr3=+12.4 lodo=+17.8 loto=+17.4``
      ``2x=+9.1 (OOS=+19.6) 3/3 yrs+ (+21.5/+12.9/+27.7) breadth=11/17`` (caveat: ``TTL=6:-9.2``).
    - Gross session split: ``18:00->18:40=+10.1 | 18:40->19:05=+6.4 | 19:05->20:00=+20.6``;
      delays ``+1m..+20m=+24.1..+19.4``; ``14/18`` 2D plateau PASS; ``EX top day=+17.8 (4/5)``.
    - ``NOOV`` vs ``pclv80_idio140_1800``: ``60/66 (90.9% orth) ALL=+23.3 OOS=+30.2 WF5=5/5``.
    - Controls: ``OPP=+4.3(OOS -24.2), MID=-8.6(OOS -35.0), OPP_SYS=-18.3, FLIP=-51.1(0/5), EX_THU=+22.3``.
    - CH 5m->10m/1h MSK parity: ``FORTS_EW_ALL6<=-50 corr=+0.9983 A=100.0%; EQ 15->18 EW<=-20 A=98.8%; RES>=+100 A=99.2%``.
    Strictly SHADOW 0/5.
    """
    ready: list[tuple[str, TradeBar5m, float, str]] = []
    basket_rets: list[float] = []
    target_day: str | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        d_iso = msk.strftime("%Y-%m-%d")
        if d_iso in cbr_key_rate_dates:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (1080 <= cur_end_m <= 1085):
            continue
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        bar_1500: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != d_iso:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 890 <= b_end_m <= 905:
                bar_1500 = b
            if 1080 <= b_end_m <= 1085:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or bar_1500 is None or bar_1500.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / bar_1500.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        target_day = d_iso
        ready.append((inst_u, cur, raw_pre_bps, d_iso))

    if target_day is None or len(basket_rets) < min_basket_size:
        return []
    ew_mean = sum(basket_rets) / len(basket_rets)
    if ew_mean > max_ew_bps:
        return []
    forts_prev_ew = _compute_all6_prev_day_ew_r1d_bps(
        bars_by_inst, target_day, min_roots=min_forts_roots
    )
    if forts_prev_ew is None or forts_prev_ew > max_forts_prev_ew_bps:
        return []
    betas = _compute_core25_causal_betas(
        bars_by_inst, target_day, min_basket_size=min_basket_size
    )
    if not betas:
        return []

    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, cur, raw_pre_bps, d_iso in ready:
        if d_iso != target_day:
            continue
        beta = betas.get(inst_u)
        if beta is None:
            continue
        res_bps = raw_pre_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (min_res_bps <= res_bps < max_res_bps_exclusive):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.94,
                0.68
                + 0.14 * min((res_bps - min_res_bps) / 100.0, 1.0)
                + 0.08 * min((max_forts_prev_ew_bps - forts_prev_ew) / 80.0, 1.0),
            ),
            4,
        )
        candidates.append(
            (
                res_bps,
                AlphaLabDetection(
                    signal_type="fpew50_sysdn_eq_1800_resup100_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.990, 6),
                    stop_price=round(cur.close * 1.008, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Кросс-рыночный FORTS ALL6 пред. дня EW={forts_prev_ew:+.0f}бп≤{max_forts_prev_ew_bps:.0f} + CORE-25 18:00 МСК "
                        f"(EW={ew_mean:+.0f}бп≤{max_ew_bps:.0f}): остаток 15→18 RES={res_bps:+.0f}бп≥+{min_res_bps:.0f} "
                        f"(актив {raw_pre_bps:+.0f}бп, бета={beta:.2f}, без BR/BM, не-ЦБ, 0 весов) — откат (шорт, 120м до 20:00, CAP-2/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda row: (row[0], row[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_fprsj_lo10_nofx4_1730_resdn80_cont_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    cbr_key_rate_dates: frozenset[str] = frozenset(),
    max_entry_spread_bps: float = 15.0,
    max_forts_prev_rsj_med: float = -0.10,
    min_drop_bps: float = 80.0,
    max_drop_bps_exclusive: float = 500.0,
    min_roots: int = 5,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 85 empty-slot FORTS prev RSJ_med<=-0.10 NOFX4 17:30 MSK AIR cont short.

    When prior-weekday cross-sectional median realized semivariance jump ratio (RSJ, BLZ 2020)
    across FORTS ALL6 is ``<= -0.10``, follows causal front ``NOFX4`` (``GD/MX/RI/SV``) at
    ``17:25..17:30 MSK`` when the ``15:30->17:30 MSK`` beta-adjusted residual satisfies
    ``-500 < RES <= -80 bps`` (``CONT->SHORT``, primary ``h=70m -> 18:40 MSK``, also strong on
    ``h=60m/120m``). Zero weights, zero BR/BM dependency.

    Validated on full 2024-2026 MOEX ISS & 100% real 1m (``miss_1m=0/51``, 10.14..11.16 bp cost):
    - ``h=70m (18:40 MSK): n=51 (40d, d+=23/40) ALL=+26.97 med=+8.5 TR=+27.7 OOS=+25.9``
      ``WR=61.9% PF=2.37 t=+2.78 WF5=5/5 D=0.39 2x=+16.2(OOS=+15.1) DAY=+23.57 (P0=0.9864, P12=0.8542)``
      ``dr2=+19.4 dr3=+15.8 lodo=+23.3 loto=+23.5 exm=+34.8 exThu=+22.6 3/3 yrs+ (+8.8/+31.2/+28.5)``
      ``ttl=9:+2.9(56%) GD+26.2(4)/MX+21.0(10)/RI+34.5(16)/SV+24.2(21)``.
    - ``h=120m (19:30 MSK): n=51 ALL=+26.63 TR=+23.5 OOS=+31.2 WR=57.1% PF=2.17 t=+2.02 WF5=4/5 2x=+15.8 3/3 yrs+``
      ``(+18.4/+27.7/+28.2); NOOV vs fair6_ew_rsjlo10_nofx4_1530 n=42 ALL=+23.44 OOS=+37.7 WF5=4/5 3/3 yrs+``.
    - ``h=60m (18:30 MSK): n=51 ALL=+20.04 TR=+14.6 OOS=+27.8 WR=57.1% PF=2.86 t=+2.06 WF5=4/5 ttl=9:+4.1``.
    - Delays ``+1m..+20m`` (``h=70m``): ``+19.5..+30.1``; ``20/20`` 2D plateau positive (``19/20 WF5>=4/5``);
      bell ``17:00..17:50 6/6+``; controls ``OPP(RSJ>=+0.10)=-6.7(2/5), NO_COND=+4.5(2x -6.3),``
      ``FLIP=-52.4(0/5), OPP_DIR=-8.9(1/5), OOU_SiCR=+7.9(WR 33%)``.
    - CH matched-day parity: ``F_prev_rsj_med<=-0.10 n=61 corr=+0.7823 P=94.7% R=69.2% A=85.2%;``
      ``NOFX4 15:30->17:30 RES<=-80 n=188 corr=+0.9786 P=100.0% R=82.4% A=98.4%``.
    Strictly SHADOW 0/5.
    """
    target_day: str | None = None
    ref_ts: datetime | None = None
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if not any(_is_cbr_forts_root(inst_u, r) for r in ("GD", "MX", "RI", "SV")):
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        msk = bars[-1].ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if 1045 <= cur_end_m <= 1050:
            d_iso = msk.strftime("%Y-%m-%d")
            if d_iso not in cbr_key_rate_dates:
                target_day = d_iso
                ref_ts = bars[-1].ts
                break
    if target_day is None or ref_ts is None:
        return []
    prev_rsj_med = _compute_all6_prev_day_rsj_median(bars_by_inst, ref_ts, min_roots=min_roots)
    if prev_rsj_med is None or prev_rsj_med > max_forts_prev_rsj_med:
        return []
    win_rets = _collect_all6_window_rets(
        bars_by_inst,
        day_msk=target_day,
        anchor_min_end=920,
        anchor_max_end=935,
        cur_min_end=1045,
        cur_max_end=1050,
        anchor_pick_first=False,
    )
    if len(win_rets) < min_roots:
        return []
    ew_mean = sum(item[2] for item in win_rets.values()) / len(win_rets)
    betas = _compute_all6_causal_betas(bars_by_inst, target_day, min_roots=min_roots)
    if not betas:
        return []

    detections: list[AlphaLabDetection] = []
    for root in ("GD", "MX", "RI", "SV"):
        rec = win_rets.get(root)
        beta = betas.get(root)
        if rec is None or beta is None:
            continue
        inst_u, bars, raw_ret_bps = rec
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        if not _is_single_shot_forts_trigger(bars, target_day, 1045, 1050):
            continue
        res_bps = raw_ret_bps - beta * ew_mean
        if not math.isfinite(res_bps) or not (-max_drop_bps_exclusive < res_bps <= -min_drop_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.93,
                0.68
                + 0.14 * min((abs(res_bps) - min_drop_bps) / 80.0, 1.0)
                + 0.08 * min((max_forts_prev_rsj_med - prev_rsj_med) / 0.25, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="fprsj_lo10_nofx4_1730_resdn80_cont_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Отрицательная асимметрия FORTS ALL6 пред. дня RSJ_med={prev_rsj_med:+.2f}≤{max_forts_prev_rsj_med:+.2f} "
                    f"+ AIR {root} 17:30 МСК: остаток 15:30→17:30 RES={res_bps:+.0f}бп≤-{min_drop_bps:.0f} "
                    f"(актив {raw_ret_bps:+.0f}бп, бета={beta:.2f}, EW_ALL6={ew_mean:+.0f}бп, без BR/BM, не-ЦБ, 0 весов) — продолжение (шорт, 70м до 18:40 / 120м до 19:30)"
                ),
            )
        )
    return detections


def _compute_prev_day_er_1d(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    min_returns: int = 35,
) -> float | None:
    """Compute Kaufman (1995) Efficiency Ratio on the prior weekday (10:00..18:40 MSK, 10m-resampled)."""
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day_10m: dict[str, dict[int, float]] = {}
    for b in bars:
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= cur_day:
            continue
        b_end_m = bmsk.hour * 60 + bmsk.minute + 5
        if 600 <= b_end_m <= 1120 and math.isfinite(b.close) and b.close > 0.0:
            by_day_10m.setdefault(d_iso, {})[b_end_m // 10] = float(b.close)
    if not by_day_10m:
        return None
    prev_day = max(by_day_10m)
    buckets = by_day_10m[prev_day]
    pxs = [buckets[k] for k in sorted(buckets)]
    if len(pxs) < min_returns or pxs[0] <= 0.0 or pxs[-1] <= 0.0:
        return None
    path_abs = sum(abs(math.log(pxs[i] / pxs[i - 1])) for i in range(1, len(pxs)))
    if path_abs <= 1e-12:
        return None
    er = abs(math.log(pxs[-1] / pxs[0])) / path_abs
    return er if math.isfinite(er) else None


def evaluate_er1d_hi28_nofx4_1630_cont_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_er_1d: float = 0.28,
    min_abs_pre_bps: float = 40.0,
    max_abs_pre_bps: float = 500.0,
    min_prev_returns: int = 35,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ①+④ Kaufman ER_1d>=0.28 16:30 MSK NOFX4 bearish cont short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026), 47/47 paginated real 1m executions, and
    UTC->MSK ClickHouse 5m parity on 10:00..18:40 MSK (Iter 47):
    - Prior weekday (``10:00..18:40 MSK``, 10m-resampled) with Kaufman Efficiency Ratio
      ``ER_1d = |log(C/O)| / sum|log(P_i/P_{i-1})| >= 0.28`` (clean directional session).
    - Trigger once per weekday at ``16:30..16:35 MSK`` on causal front ``MX/RI/GD/SV`` after
      ``-500 <= 15:30->16:30 MSK <= -40 bps``; follow bearish impulse over ``120m``.
    - 10m OOS (120m): ``n=47 (40d, d+=24/40), ALL +28.2, TR +29.4, OOS +26.4, WR 63.2%, PF 2.54,``
      ``D=0.15, WF5 5/5, t=+2.33, P12=0.84, 2x +17.5, d+10m +23.8, d3 +18.4, LOTO +21.6,``
      ``4/4 roots+ (MX +16.8/RI +15.8/GD +61.3/SV +45.5), 5/5 DOW+, 3/3 yrs+ (+15.8/+43.0/+26.4),``
      ``TTL +37.3(6), EX-ME +27.2, EX-THU +27.7 (WF5 5/5), NOOV n=25 +18.4 (OOS +34.7, WR 70%, WF5 4/5).``
    - Controls: ``OPP FADE -49.6 (0/5), PL_OPP_REG(ER<=0.12) -5.5 (1/5), OOU Si/CR -8.5 (2/5).``
    - Paginated real 1m MOEX ISS (47/47): ``ALL +28.1, TR +30.3, OOS +24.9, WR 63.2%, PF 2.25,``
      ``WF5 5/5, P12=0.81, 2x +17.4, TTL +42.3(6); cond_agree 41/47 (+27.6, OOS +27.9);``
      ``decay +0m:+28.1 -> +5m:+23.9 -> +10m:+22.0 -> +20m:+11.9.``
    - CH 5m parity: ``trade_bar_5m (n=191) corr=+0.9326, Prec 73.0%, Rec 90.0%, Acc 93.2%.``
      SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("MX", "RI", "GD", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_returns + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (990 <= cur_end_m <= 995):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 920 <= b_end_m <= 935:
                anchor_bar = b
            if 990 <= b_end_m <= 995:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or not (-max_abs_pre_bps <= pre_bps <= -min_abs_pre_bps):
            continue
        er_1d = _compute_prev_day_er_1d(bars, cur.ts, min_returns=min_prev_returns)
        if er_1d is None or er_1d < min_er_1d:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.92,
                0.66
                + 0.14 * min((er_1d - min_er_1d) / 0.25, 1.0)
                + 0.10 * min((abs(pre_bps) - min_abs_pre_bps) / 160.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="er1d_hi28_nofx4_1630_cont_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"Высокий ER Кауфмана пред. дня ({er_1d:.2f} ≥ {min_er_1d:.2f}, 0 весов/дат) "
                    f"16:30 МСК NOFX4: пробой 15:30→16:30 {pre_bps:+.0f} б.п. — продолжение (шорт, 120м)"
                ),
            )
        )
    return detections


def evaluate_beta_pidiom100_eq_1500_cont_long_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_prev_idio_bps: float = -100.0,
    min_res_pre_bps: float = 120.0,
    max_res_pre_bps: float = 600.0,
    min_basket_size: int = 12,
    min_prev_bars: int = 30,
    beta_lookback_days: int = 20,
    min_beta_days: int = 10,
    max_per_day: int = 3,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ②+③+④ CORE-25 prev_idio<=-100 & beta-res 13->15>=+120 bp long.

    Validated on FULL 3-year (2024-2026) CORE-20 MOEX ISS 1h (14 bps TQBR cost), 48/48 paginated
    real 1m MOEX ISS executions, and blind CH 5m CORE-25 2026 TradeBar5m.close-only transfer (Iter 47):
    - At ``15:00..15:05 MSK`` on ``ALPHA_LAB_CORE_25_TQBR``, compute causal equal-weight basket
      return ``r_EW`` of ``13:00->15:00 MSK`` and causal 20-day rolling OLS beta ``beta_i`` of
      prior-weekday regular-session returns vs daily ``EW`` (clamped ``[0.2, 2.0]``, fallback ``1.0``).
    - Select stocks with prior-weekday idiosyncratic dip ``prev_id_i - prev_EW <= -100 bps`` AND
      beta-adjusted midday rebound ``+120 <= (r_i - beta_i * r_EW) <= +600 bps`` (CAP-3/day).
    - 1h 3-yr (n=48, 44d, d+=29/44): ``ALL +55.0, TR +32.7, OOS +86.2, WR 65.0%, PF 4.64, WF5 5/5,``
      ``P12=0.99, 2x +41.0, EX-MAC +80.2 (5/5), EX-JUL +54.0, EX-ME +47.5, 13/17 stocks+, TTL +155.3(4).``
    - Paginated real 1m MOEX ISS (48/48): ``ALL +51.4, TR +29.0, OOS +82.9, WR 65.0%, PF 4.38,``
      ``WF5 5/5, P12=0.98, 2x +37.4, d2 +34.0, TTL +131.5(4), 3/3 yrs+ (+22.0/+45.2/+94.4);``
      ``NOOV ex mon_eq & idio_pid150 (ov=7, n=41): ALL +47.9, OOS +85.0, WR 70.6%, WF5 5/5, TTL +67.2(3).``
    - Blind CH 5m CORE-25 2026 (TradeBar5m.close-only, n=19, 17d): ``ALL +60.5, TR +47.1, OOS +78.8,``
      ``WR 62.5%, PF 4.34, WF5 4/5, P12=0.96, 2x +46.5, TTL +57.5(5).``
    - Controls: ``2D plateau 13/19 PASS (19/19 +/+), OPP FADE -83.0 (0/5), PL_OPP_REG FAIL (TR -22.3, WF5 3/5).``
      SHADOW-only under the 0/5 prospective live guard.
    """
    daily_rets_by_inst: dict[str, dict[str, float]] = {}
    ew_by_day_acc: dict[str, list[float]] = {}
    ready: list[tuple[str, str, TradeBar5m, float, str]] = []
    basket_rets: list[float] = []
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        if inst_u not in ALPHA_LAB_CORE_25_TQBR:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_bars + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (900 <= cur_end_m <= 905):
            continue
        day_msk = msk.strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        prev_days: dict[str, list[tuple[int, float]]] = {}
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.weekday() >= 5:
                continue
            d_iso = bmsk.strftime("%Y-%m-%d")
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if d_iso == day_msk:
                if 770 <= b_end_m <= 780:
                    anchor_bar = b
                if 900 <= b_end_m <= 905:
                    today_triggers += 1
                    if first_trigger_ts is None:
                        first_trigger_ts = b.ts
            elif d_iso < day_msk and 600 <= b_end_m <= 1120:
                prev_days.setdefault(d_iso, []).append((b_end_m, float(b.close)))
        if not prev_days:
            continue
        inst_daily: dict[str, float] = {}
        for d_iso, rows in prev_days.items():
            if len(rows) < min_prev_bars:
                continue
            rows.sort(key=lambda r: r[0])
            if rows[0][1] > 0.0:
                dret = (rows[-1][1] / rows[0][1] - 1.0) * 10_000.0
                if math.isfinite(dret):
                    inst_daily[d_iso] = dret
                    ew_by_day_acc.setdefault(d_iso, []).append(dret)
        daily_rets_by_inst[inst_u] = inst_daily
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        raw_pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(raw_pre_bps):
            continue
        basket_rets.append(raw_pre_bps)
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        prev_day = max(inst_daily) if inst_daily else None
        if prev_day is None:
            continue
        ready.append((inst_u, day_msk, cur, raw_pre_bps, prev_day))

    if len(basket_rets) < min_basket_size:
        return []
    ew_daily = {
        d_iso: sum(vals) / len(vals)
        for d_iso, vals in ew_by_day_acc.items()
        if len(vals) >= min_basket_size
    }
    ew_mean = sum(basket_rets) / len(basket_rets)
    candidates: list[tuple[float, AlphaLabDetection]] = []
    for inst_u, _day_msk, cur, raw_pre_bps, prev_day in ready:
        inst_daily = daily_rets_by_inst[inst_u]
        prev_ew = ew_daily.get(prev_day)
        if prev_ew is None:
            continue
        prev_idio_bps = inst_daily[prev_day] - prev_ew
        if not math.isfinite(prev_idio_bps) or prev_idio_bps > max_prev_idio_bps:
            continue
        common_days = sorted(d_iso for d_iso in inst_daily if d_iso in ew_daily)[-beta_lookback_days:]
        beta = 1.0
        if len(common_days) >= min_beta_days:
            ys = [inst_daily[d_iso] for d_iso in common_days]
            xs = [ew_daily[d_iso] for d_iso in common_days]
            mx = sum(xs) / len(xs)
            my = sum(ys) / len(ys)
            vxx = sum((x - mx) ** 2 for x in xs)
            if vxx > 1e-6:
                b_raw = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True)) / vxx
                if math.isfinite(b_raw):
                    beta = max(0.2, min(2.0, b_raw))
        res_pre_bps = raw_pre_bps - beta * ew_mean
        if not (min_res_pre_bps <= res_pre_bps <= max_res_pre_bps):
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        sizing_tag, sizing_bonus = _eq1500_rvrk_disp_sizing_tag(bars_by_inst, inst_u, day_msk)
        conf = round(
            min(
                0.96,
                0.68
                + 0.14 * min((res_pre_bps - min_res_pre_bps) / 200.0, 1.0)
                + 0.10 * min((abs(prev_idio_bps) - abs(max_prev_idio_bps)) / 200.0, 1.0)
                + sizing_bonus,
            ),
            4,
        )
        candidates.append(
            (
                res_pre_bps,
                AlphaLabDetection(
                    signal_type="beta_pidiom100_eq_1500_cont_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.012, 6),
                    stop_price=round(cur.close * 0.992, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"Бета-резидуальный отскок CORE-25 15:00 МСК (0 весов/дат, β={beta:.2f}): "
                        f"пред. идиосинкрат. {prev_idio_bps:+.0f} б.п., резидуал 13:00→15:00 {res_pre_bps:+.0f} б.п. "
                        f"(актив {raw_pre_bps:+.0f}, EW {ew_mean:+.0f}), {sizing_tag} — продолжение (лонг, 120м, CAP-3/день)"
                    ),
                ),
            )
        )
    candidates.sort(key=lambda pair: (pair[0], pair[1].ticker), reverse=True)
    return [det for _, det in candidates[:max_per_day]]


def evaluate_rsj5_neg12_nofx4_1100_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    max_prev_5d_rsj: float = -0.12,
    min_pre_bps: float = 40.0,
    max_pre_bps: float = 500.0,
    min_returns_per_day: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ④ 5-day pooled RSJ<=-0.12 11:00 MSK NOFX4 fade short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 71/71 1-minute executions (Iter 38):
    - Prior 5 valid weekdays pooled ``10:00..18:40 MSK`` ``RSJ_5d = (RS+ - RS-) / RV <= -0.12``
      (persistent weekly bad-volatility regime, Amaya et al. 2015 / BLZ 2020; zero weights/dates).
    - Trigger once per weekday at ``11:00..11:05 MSK`` on causal front ``GD/MX/RI/SV`` contract
      after a ``+40 <= 10:00->11:00 <= +500 bps`` morning rally, fading short over ``120m``.
    - 10m OOS (120m): ``n=71 (59d, d+=32/59), ALL +23.45, TR +21.5, OOS +26.2, WR 58.6%, PF 3.20,``
      ``D_cnt=0.069, D_pnl=0.186, t=+2.47, tcl=+2.22, WF5 4/5, 3/3 yrs+ (+7.2/+6.8/+36.2),``
      ``4/4 roots+ (GD +22.3/MX +38.2/RI +16.9/SV +21.2), 5/5 weekdays+, EDT +24.9/EST +20.9,``
      ``2x +12.71 (OOS +15.4), d+10m +20.56, drop2 +13.96, drop3 +10.87, LODO +18.43,``
      ``LOTO_min +19.51, DAY +23.44 (P0=0.9915, P12=0.8632), TTL>=Sep26 n=11 +17.1;``
      ``88.7%`` orthogonal to ``bpv_j25_1100_nofx4_fade`` (``NOOV n=63 +23.56, OOS +22.8, 4/5``).
    - Real 1m MOEX ISS (71/71): ``+0m +23.05 / +1m +21.80 / +2m +21.62 / +5m +23.93 / +10m +20.07``.
    - Live ClickHouse 5m parity (n=224): ``CLOSE corr=0.9665 (90.6%), VWAP corr=0.9389 (87.5%)``.
      Controls: ``RSJ_5d>-0.12 = -8.16 (Δ=+31.61)``, ``CONT_L = -44.92 (0/5)``.
      Remains SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "MX", "RI", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_returns_per_day * 5 + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (660 <= cur_end_m <= 665):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 595 <= b_end_m <= 605 and anchor_bar is None:
                anchor_bar = b
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        prev_rsj5 = _compute_prev_5d_rsj(bars, cur.ts, n_days=5, min_returns_per_day=min_returns_per_day)
        if prev_rsj5 is None or prev_rsj5 > max_prev_5d_rsj:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(
                0.88,
                0.56
                + 0.18 * min((max_prev_5d_rsj - prev_rsj5) / 0.25, 1.0)
                + 0.10 * min((pre_bps - min_pre_bps) / 100.0, 1.0),
            ),
            4,
        )
        detections.append(
            AlphaLabDetection(
                signal_type="rsj5_neg12_nofx4_1100_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.992, 6),
                stop_price=round(cur.close * 1.006, 6),
                confidence_score=conf,
                reason_ru=(
                    f"RSJ-5д режим (RSJ_5d={prev_rsj5:+.2f}≤-0.12, 0 весов/дат) 11:00 МСК "
                    f"GD/MX/RI/SV: рост 10:00→11:00 {pre_bps:+.0f} б.п. — возврат (шорт)"
                ),
            )
        )
    return detections


def _compute_prev_day_rsj(
    bars: Sequence[TradeBar5m],
    cur_ts: datetime,
    *,
    min_returns: int = 40,
) -> float | None:
    """Compute strictly causal prior-weekday Patton & Sheppard (2015) normalized RSJ.

    Resamples 5m bars (``bucket`` start UTC) to 10m bar-end closes inside ``10:00..18:40 MSK``
    (``end_m = msk_min + 5``, strictly skipping Sat/Sun thin weekend sessions) and returns
    ``(RS+ - RS-) / RV``. Returns ``None`` when the previous weekday has fewer than
    ``min_returns`` valid 10m returns.
    """
    cur_day = (cur_ts + timedelta(hours=3)).strftime("%Y-%m-%d")
    by_day: dict[str, dict[int, float]] = {}
    for b in bars:
        if b.ts > cur_ts or not math.isfinite(b.close) or b.close <= 0.0:
            continue
        bmsk = b.ts + timedelta(hours=3)
        if bmsk.weekday() >= 5:
            continue
        d_iso = bmsk.strftime("%Y-%m-%d")
        if d_iso >= cur_day:
            continue
        end_m = bmsk.hour * 60 + bmsk.minute + 5
        bucket_end_10m = ((end_m + 9) // 10) * 10
        if 600 <= bucket_end_10m <= 1120:
            by_day.setdefault(d_iso, {})[bucket_end_10m] = float(b.close)
    if not by_day:
        return None
    prev_day = max(by_day)
    buckets = by_day[prev_day]
    keys = sorted(buckets)
    rets: list[float] = []
    for i in range(1, len(keys)):
        p0, p1 = buckets[keys[i - 1]], buckets[keys[i]]
        if p0 > 0.0 and p1 > 0.0:
            r = math.log(p1 / p0)
            if abs(r) < 0.08:
                rets.append(r)
    if len(rets) < min_returns:
        return None
    rv = sum(r * r for r in rets)
    if rv <= 1e-12:
        return None
    rs_plus = sum(r * r for r in rets if r > 0.0)
    rs_minus = sum(r * r for r in rets if r < 0.0)
    return (rs_plus - rs_minus) / rv


def evaluate_rsj_pos20_gdsv_1600_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_prev_rsj: float = 0.20,
    min_abs_pre_bps: float = 30.0,
    max_abs_pre_bps: float = 500.0,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ④ Patton & Sheppard (2015) RSJ>=+0.20 16:00 MSK GD/SV fade.

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 135/135 1-minute executions (Iter 37):
    - Prior-weekday regular-session ``10:00..18:40 MSK`` ``RSJ = (RS+ - RS-) / RV >= +0.20``
      (positive realized semivariance asymmetry / "good volatility" regime).
    - Trigger once per weekday at ``16:00..16:05 MSK`` on causal front ``GD``/``SV`` contract
      after a ``30 <= |15:00->16:00| <= 500 bps`` move, fading over ``120m``.
    - 10m OOS: ``n=135 (109d), ALL +23.99, TR +23.10, OOS +25.34, WR 64.8%, PF 2.23, WF5 4/5``,
      ``3/3 yrs+ (+22.9/+33.1/+17.6)``, ``GD +12.0 / SV +30.6``, ``L +13.1 / S +34.4``,
      ``5/5 weekdays+``, ``EDT +23.6 / EST +25.7``, ``2x +13.20``, ``DAY +23.85 (P0=0.9942)``,
      ``EX-MACRO +21.33``, ``93.3%`` orthogonal to ``bpv_j25_1100_nofx4_fade``,
      ``37/100`` strict plateau PASS. Confounder test: ``prev_ret>0 & RSJ<0.20 = -4.8 bp``,
      ``RSJ<=-0.20 = -5.3 bp``, ``pure continuous (J<0.15) = +29.1 bp (WF5 5/5)``.
    - Real 1m MOEX ISS (135/135): ``+0m +24.03 / +1m +23.35 / +2m +22.90 / +5m +17.76 / +10m +17.39``
      (3/3 yrs+ and both GD/SV positive at every lag).
    - Live ClickHouse 5m VWAP parity (211 days): ``corr=0.9402, agree=204/211 (96.7%)``.
      Remains SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("GD", "SV") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_returns + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (960 <= cur_end_m <= 965):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 890 <= b_end_m <= 900:
                anchor_bar = b
            if 960 <= b_end_m <= 965:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        prev_rsj = _compute_prev_day_rsj(bars, cur.ts, min_returns=min_prev_returns)
        if prev_rsj is None or prev_rsj < min_prev_rsj:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.88,
            0.56
            + 0.18 * min((prev_rsj - min_prev_rsj) / 0.35, 1.0)
            + 0.10 * min((abs(pre_bps) - min_abs_pre_bps) / 100.0, 1.0),
        )
        # Iteration 39 zero-drop sizing: prev_rk <= 3.5 (1.4x vs 0.6x)
        # 737d: hi(38)=+46.1 vs lo(97)=+15.3, Δ=+6.04, d10Δ=+8.17, P=0.957, WF3=3/3,
        # 3/3 yrs+, LODO=+4.8, d2=+4.0, d3=+5.0, LOTO=+3.5; 1m 38/38 vs 97/97 +44.9..+45.5 vs +13.8..+4.9.
        prev_rk = _compute_prev_day_rk(bars, cur.ts, min_returns=min_prev_returns)
        if prev_rk is not None:
            if prev_rk <= 3.5:
                conf = round(min(0.95, base_conf + 0.08), 4)
                rk_note = f", увер. повыш. 1.4x (RK={prev_rk:.2f}≤3.5)"
            else:
                conf = round(max(0.35, base_conf - 0.08), 4)
                rk_note = f", увер. пониж. 0.6x (RK={prev_rk:.2f}>3.5)"
        else:
            conf = round(base_conf, 4)
            rk_note = ""
        if pre_bps > 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="rsj_pos20_gdsv_1600_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.992, 6),
                    stop_price=round(cur.close * 1.006, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"RSJ+ режим (пред. день RSJ={prev_rsj:+.2f}≥+0.20, 0 весов/дат) 16:00 МСК "
                        f"GD/SV: импульс 15:00→16:00 {pre_bps:+.0f} б.п.{rk_note} — возврат (шорт)"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="rsj_pos20_gdsv_1600_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.008, 6),
                    stop_price=round(cur.close * 0.994, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"RSJ+ режим (пред. день RSJ={prev_rsj:+.2f}≥+0.20, 0 весов/дат) 16:00 МСК "
                        f"GD/SV: импульс 15:00→16:00 {pre_bps:+.0f} б.п.{rk_note} — отскок (лонг)"
                    ),
                )
            )
    return detections


def evaluate_rsj_pos20_sicr_1100_fade_short_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
    min_prev_rsj: float = 0.20,
    min_pre_bps: float = 30.0,
    max_pre_bps: float = 500.0,
    min_prev_returns: int = 40,
) -> list[AlphaLabDetection]:
    """Evaluate zero-parameter Track ④ Patton & Sheppard (2015) RSJ>=+0.20 11:00 MSK Si/CR fade short.

    Validated on FULL 737d MOEX ISS 10m (2024-2026) and 51/51 1-minute executions (Iter 37):
    - Prior-weekday regular-session ``10:00..18:40 MSK`` ``RSJ = (RS+ - RS-) / RV >= +0.20``.
    - Trigger once per weekday at ``11:00..11:05 MSK`` on causal front ``Si``/``CR`` contract
      after a ``30 <= 10:00->11:00 <= 500 bps`` rally, fading SHORT over ``120m``.
    - 10m OOS: ``n=51 (34d), ALL +16.10, TR +9.92, OOS +24.93, WR 76.2%, PF 5.10, WF5 5/5``,
      ``t=+3.30, tcl=+2.49, 3/3 yrs+ (+15.4/+10.9/+23.9)``, ``Si +19.2 / CR +13.3`` (both 4/5),
      ``EDT +14.3 / EST +17.8``, ``EX-MACRO +19.39 (OOS +27.01)``, ``drop2 +12.16``,
      ``LODO +14.14, LOTO +13.33, DAY +16.04 (P0=0.9940)``, ``P(H>C)=0.9957`` vs ``RSJ<0.20 -3.37``,
      ``100%`` orthogonal FX (``0/51`` overlap with ``bpv_j25_1100_nofx4_fade``), ``37/100`` plateau PASS.
    - Real 1m MOEX ISS (51/51): ``+0m +15.78 / +1m +17.34 / +2m +17.13 / +5m +13.03 / +10m +8.60``
      (3/3 yrs+ and both Si/CR positive at every lag).
    - Caveats: quiet FX regime gave ``n=0`` in Sep-Dec 2026, ``2x +5.86``, ``P12=0.7355``;
      remains SHADOW-only under the 0/5 prospective live guard.
    """
    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ("SI", "CR") if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < min_prev_returns + 2:
            continue
        cur = bars[-1]
        msk = cur.ts + timedelta(hours=3)
        if msk.weekday() >= 5:
            continue
        cur_end_m = msk.hour * 60 + msk.minute + 5
        if not (660 <= cur_end_m <= 665):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, msk.strftime("%Y-%m-%d"), bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        day_msk = (cur.ts + timedelta(hours=3)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            bmsk = b.ts + timedelta(hours=3)
            if bmsk.strftime("%Y-%m-%d") != day_msk:
                continue
            b_end_m = bmsk.hour * 60 + bmsk.minute + 5
            if 590 <= b_end_m <= 600:
                anchor_bar = b
            if 660 <= b_end_m <= 665:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None or anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or pre_bps < min_pre_bps or pre_bps > max_pre_bps:
            continue
        prev_rsj = _compute_prev_day_rsj(bars, cur.ts, min_returns=min_prev_returns)
        if prev_rsj is None or prev_rsj < min_prev_rsj:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        base_conf = min(
            0.88,
            0.56
            + 0.18 * min((prev_rsj - min_prev_rsj) / 0.35, 1.0)
            + 0.10 * min((pre_bps - min_pre_bps) / 100.0, 1.0),
        )
        # Iteration 40 + Iteration 78 zero-drop 2x2 sizing:
        # |pre_bps| >= 50 bps + FORTS ALL6 median prior-day RSJ <= -0.10 (1.6x/1.0x/0.4x; fallback to Iter 40).
        # Real 1m (miss_1m=0, n=61): base=+14.5 -> CUR=+17.9 (+3.35) -> 2x2=+21.0
        # (+3.16 vs CUR, +6.51 vs base, P=0.9998, WF3=[+2.7,+2.9,+2.9], 3/3 yrs+ [+3.2/+2.1/+3.4],
        # d10d=+1.7, bk={0.4:(26,+2.5), 1.0:(27,+17.5), 1.6:(8,+43.6)});
        # CH 5m->10m parity ALL6 f_rsj_med<=-0.10: n=56 corr=+0.8978 P=90.5% R=82.6% A=89.3%.
        f_rsj6 = _compute_all6_prev_day_rsj_median(bars_by_inst, cur.ts, min_roots=5, min_returns=min_prev_returns)
        if f_rsj6 is None:
            if pre_bps >= 50.0:
                conf = round(min(0.95, base_conf + 0.08), 4)
                size_note = f", увер. повыш. 1.4x (|Δ|={pre_bps:.0f}≥50 б.п.)"
            else:
                conf = round(max(0.35, base_conf - 0.08), 4)
                size_note = f", увер. пониж. 0.6x (|Δ|={pre_bps:.0f}<50 б.п.)"
        else:
            votes = int(pre_bps >= 50.0) + int(f_rsj6 <= -0.10)
            if votes == 2:
                conf = round(min(0.95, base_conf + 0.10), 4)
                size_note = f", увер. повыш. 1.6x (|Δ|={pre_bps:.0f}≥50 и ALL6_RSJ={f_rsj6:+.2f}≤-0.10)"
            elif votes == 1:
                conf = round(base_conf, 4)
                size_note = f", увер. база 1.0x (|Δ|={pre_bps:.0f}, ALL6_RSJ={f_rsj6:+.2f})"
            else:
                conf = round(max(0.35, base_conf - 0.10), 4)
                size_note = f", увер. пониж. 0.4x (|Δ|={pre_bps:.0f}<50 и ALL6_RSJ={f_rsj6:+.2f}>-0.10)"
        detections.append(
            AlphaLabDetection(
                signal_type="rsj_pos20_sicr_1100_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.994, 6),
                stop_price=round(cur.close * 1.005, 6),
                confidence_score=conf,
                reason_ru=(
                    f"RSJ+ режим (пред. день RSJ={prev_rsj:+.2f}≥+0.20, 0 весов/дат) 11:00 МСК "
                    f"Si/CR: рост 10:00→11:00 {pre_bps:+.0f} б.п.{size_note} — возврат (шорт)"
                ),
            )
        )
    return detections


def _is_uk_bst_date(day_utc: date) -> bool:
    """Return True when ``day_utc`` falls inside UK British Summer Time (no tzdata needed).

    Follows the EU/UK rule: last Sunday of March through the day before the last Sunday of October.
    """
    mar_last_sun = 31 - (date(day_utc.year, 3, 31).weekday() + 1) % 7
    oct_last_sun = 31 - (date(day_utc.year, 10, 31).weekday() + 1) % 7
    return date(day_utc.year, 3, mar_last_sun) <= day_utc < date(day_utc.year, 10, oct_last_sun)


def evaluate_uk_cpi_0700uk_pre30_fade_universe(
    bars_by_inst: Mapping[str, Sequence[TradeBar5m]],
    *,
    uk_cpi_release_dates: frozenset[str],
    max_entry_spread_bps: float = 15.0,
    min_abs_pre_bps: float = 15.0,
    max_abs_pre_bps: float = 500.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 23 zero-weight ``uk_cpi_0700uk_pre30_fade_{long,short}`` (ALL6 FORTS).

    Fades the pre-release 30-minute drift (``06:30 -> 07:00 UK`` = ``08:30->09:00 BST`` or
    ``09:30->10:00 GMT`` MSK) at the exact ONS UK CPI release timestamp (``07:00 London``)
    across front ``GD``, ``SV``, ``MX``, ``RI``, ``Si``, ``CR`` contracts. Zero hardcoded dates
    in ``domain/`` (dates supplied via ``MacroEventCalendar``).

    Validated across 3 full years (2024–2026, 36 exact ``ons.gov.uk`` dates):
    - ALL6 ``p30 t15 h120`` (real spreads 10.06..11.16 bp): n=32 (13d), ALL +22.4 (med +33.8,
      t=+2.74, tcl=+1.85), TR +21.6, OOS +23.6 (WR 69.2%, PF 4.31, D=0.48), WF5 5/5, m=10/13,
      24:+36.4/25:+11.3/26:+26.9, BST +25.7/GMT +20.4, EX-JUL +17.7, d+10m +11.7,
      2x_cost (~21 bp) +11.8/OOS +13.0 PASS, LOTO min +15.5, LODO min +17.7, drop2d +13.4,
      day-avg +21.28 (wr=76.9%, P(>0)=0.9614, P(>+12)=0.8066), blind 2024–2025 +16.7 (WR 64.3%).
    - Release-clock spike (t20): 06:40 -11.6 -> 06:50 +25.0 -> 07:00 +31.6 -> 07:10 +5.9 -> 07:20 -20.0.
    - True placebo (40 random non-CPI Wednesdays at 07:00 UK): -22.5 (t=-2.17, OOS -24.9, WR 21.4%, PF 0.12).
    """
    if not uk_cpi_release_dates:
        return []

    fut_groups: dict[str, list[tuple[str, str, list[TradeBar5m]]]] = {}
    for inst in sorted(bars_by_inst):
        inst_u = inst.strip().upper()
        matched_root = next((r for r in ALPHA_LAB_CPI_FUT_ROOTS if _is_cbr_forts_root(inst_u, r)), None)
        if matched_root is None:
            continue
        bars = [
            b
            for b in bars_by_inst[inst]
            if math.isfinite(b.close) and b.close > 0.0 and math.isfinite(b.sum_qty) and b.sum_qty >= 0.0
        ]
        if len(bars) < 2:
            continue
        cur = bars[-1]
        uk_off = 1 if _is_uk_bst_date(cur.ts.date()) else 0
        uk = cur.ts + timedelta(hours=uk_off)
        day_uk = uk.strftime("%Y-%m-%d")
        if day_uk not in uk_cpi_release_dates:
            continue
        cur_uk_hm = uk.hour * 100 + uk.minute
        if not (700 <= cur_uk_hm <= 705):
            continue
        fut_groups.setdefault(matched_root, []).append((inst_u, day_uk, bars))

    detections: list[AlphaLabDetection] = []
    for root in sorted(fut_groups):
        picked = _select_front_forts_contract(fut_groups[root])
        if picked is None:
            continue
        inst_u, bars = picked
        cur = bars[-1]
        if cur.spread_bps is not None and (
            not math.isfinite(cur.spread_bps) or cur.spread_bps > max_entry_spread_bps
        ):
            continue
        uk_off = 1 if _is_uk_bst_date(cur.ts.date()) else 0
        day_uk = (cur.ts + timedelta(hours=uk_off)).strftime("%Y-%m-%d")
        today_triggers = 0
        first_trigger_ts: datetime | None = None
        anchor_bar: TradeBar5m | None = None
        for b in bars:
            b_uk_off = 1 if _is_uk_bst_date(b.ts.date()) else 0
            buk = b.ts + timedelta(hours=b_uk_off)
            if buk.strftime("%Y-%m-%d") != day_uk:
                continue
            b_hm = buk.hour * 100 + buk.minute
            if 620 <= b_hm <= 630:
                anchor_bar = b
            if 700 <= b_hm <= 705:
                today_triggers += 1
                if first_trigger_ts is None:
                    first_trigger_ts = b.ts
        if today_triggers != 1 or first_trigger_ts != cur.ts or anchor_bar is None:
            continue
        if anchor_bar.close <= 0.0:
            continue
        pre_bps = (cur.close / anchor_bar.close - 1.0) * 10_000.0
        if not math.isfinite(pre_bps) or abs(pre_bps) < min_abs_pre_bps or abs(pre_bps) > max_abs_pre_bps:
            continue
        ticker = inst_u.split("_", maxsplit=1)[0]
        conf = round(
            min(0.86, 0.58 + 0.25 * min((abs(pre_bps) - min_abs_pre_bps) / 80.0, 1.0)),
            4,
        )
        # Fade the pre-UK-CPI 30m drift (positive pre_bps -> short, negative pre_bps -> long).
        if pre_bps < 0.0:
            detections.append(
                AlphaLabDetection(
                    signal_type="uk_cpi_0700uk_pre30_fade_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.006, 6),
                    stop_price=round(cur.close * 0.995, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"CPI Великобритании 07:00 UK (0 весов, ALL6): предрелизный дрифт 30м "
                        f"{pre_bps:+.0f} б.п. — контртрендовый откат вверх"
                    ),
                )
            )
        else:
            detections.append(
                AlphaLabDetection(
                    signal_type="uk_cpi_0700uk_pre30_fade_short",
                    ticker=ticker,
                    direction="short",
                    entry_price=cur.close,
                    target_price=round(cur.close * 0.994, 6),
                    stop_price=round(cur.close * 1.005, 6),
                    confidence_score=conf,
                    reason_ru=(
                        f"CPI Великобритании 07:00 UK (0 весов, ALL6): предрелизный дрифт 30м "
                        f"{pre_bps:+.0f} б.п. — контртрендовый откат вниз"
                    ),
                )
            )
    return detections


@dataclass(frozen=True, slots=True)
class OkxMoexFastBasisState:
    """Fast 12h (72 × 10m) OKX↔MOEX basis baseline paired with trailing 2h MOEX RSJ_12."""

    local_ticker: str
    mean_bps: float
    std_bps: float
    sample_count: int
    moex_rsj_12: float | None = None
    prev_basis_bps: float | None = None
    prev_basis_ts: int | None = None


def compute_moex_10m_rsj_last(
    bucket_prices_10m: Sequence[tuple[int, float]],
    *,
    window: int = 12,
    bucket_step_seconds: int = 600,
) -> float | None:
    """Compute causal MOEX 10m Relative Signed Jump (RSJ) over the last ``window`` returns.

    Matches ``iter15_round3_verify.py``: only consecutive 10m buckets spaced exactly
    ``bucket_step_seconds`` apart contribute non-zero log returns.
    """
    ordered = sorted(
        (int(ts), float(px))
        for ts, px in bucket_prices_10m
        if math.isfinite(px) and float(px) > 0.0
    )
    if len(ordered) < window + 1:
        return None
    tail = ordered[-(window + 1) :]
    rets: list[float] = []
    for (t0, p0), (t1, p1) in pairwise(tail):
        if t1 - t0 == bucket_step_seconds and p0 > 0.0 and p1 > 0.0:
            rets.append(math.log(p1 / p0))
        else:
            rets.append(0.0)
    rv = sum(r * r for r in rets)
    if rv <= 1e-10:
        return None
    rv_pos = sum(r * r for r in rets if r > 0.0)
    rv_neg = sum(r * r for r in rets if r < 0.0)
    return round((rv_pos - rv_neg) / rv, 6)


def compute_okx_moex_fast_basis_state(
    local_ticker: str,
    basis_samples_bps: Sequence[float],
    moex_bucket_prices_10m: Sequence[tuple[int, float]],
    *,
    max_abs_bps: float = 500.0,
    window: int = 72,
    min_samples: int = 48,
    rsj_window: int = 12,
) -> OkxMoexFastBasisState | None:
    """Compute 12h (72 × 10m) OKX↔MOEX basis baseline + trailing 2h MOEX RSJ_12."""
    bl = compute_okx_moex_basis_baseline(
        local_ticker,
        basis_samples_bps,
        max_abs_bps=max_abs_bps,
        window=window,
        min_samples=min_samples,
    )
    if bl is None:
        return None
    rsj_val = compute_moex_10m_rsj_last(moex_bucket_prices_10m, window=rsj_window)
    return OkxMoexFastBasisState(
        local_ticker=bl.local_ticker,
        mean_bps=bl.mean_bps,
        std_bps=bl.std_bps,
        sample_count=bl.sample_count,
        moex_rsj_12=rsj_val,
    )


def evaluate_okx_moex_fast_basis_rsj(
    *,
    local_ticker: str,
    moex_price: float,
    okx_price: float,
    state: OkxMoexFastBasisState | None,
    now_utc: datetime,
    spread_bps: float | None = None,
    okx_ret_1h_bps: float | None = None,
    okx_oi_usd_chg_4h_pct: float | None = None,
    min_abs_z: float = 2.5,
    min_abs_dev_bps: float = 18.0,
    max_abs_bps: float = 500.0,
    max_entry_spread_bps: float = 10.0,
    max_abs_okx_ret_1h_bps: float = 120.0,
) -> AlphaLabDetection | None:
    """Evaluate Iteration 15 fast 12h OKX↔MOEX basis Z-score MR gated by MOEX ``s_RSJ_12 <= 0``.

    Zero extra ClickHouse queries (reuses the same 10m OKX-aligned history with 72-bucket window
    and trailing 2h MOEX 10m RSJ). Validated on 94d 10m MOEX ISS vs OKX USDT-SWAP (+1s aligned,
    2h cooldown, weekday 07:10–23:30 MSK, ``|OKX Δ1h| <= 120 bp``, 24/24 plateau cells PASS):
    - 30m:  n=87, ALL +36.1 (t=+4.85), OOS +35.4 (WR 77.1%, PF 6.37, WF3 3/3, 4/4 mo,
            2x +26.1, LOTO +18.7, NOOV±2h +34.5 n=33; BTC +5.0, ETH +22.2, SOL +98.4).
    - 60m:  n=89, ALL +28.7 (t=+2.63), OOS +37.2 (WR 73.0%, PF 3.06, WF3 3/3, 4/4 mo,
            2x +18.7, LOTO +23.4, NOOV±2h +27.1 n=34).
    - 120m: n=84, ALL +45.3 (t=+3.16), OOS +36.7 (WR 61.8%, PF 2.14, WF3 3/3, 3/4 mo,
            2x +35.3, LOTO +23.1, NOOV±2h +51.8 n=20).
    - Both sides PASS (30m LONG +40.7 / OOS +48.8, SHORT +30.7 / OOS +19.6).
    """
    if state is None or not math.isfinite(state.std_bps) or state.std_bps < 1e-6:
        return None
    if state.moex_rsj_12 is None or not math.isfinite(state.moex_rsj_12):
        return None
    if not (
        math.isfinite(moex_price)
        and math.isfinite(okx_price)
        and moex_price > 0.0
        and okx_price > 0.0
    ):
        return None
    if spread_bps is not None and (not math.isfinite(spread_bps) or spread_bps > max_entry_spread_bps):
        return None
    if okx_ret_1h_bps is not None and (
        not math.isfinite(okx_ret_1h_bps) or abs(okx_ret_1h_bps) > max_abs_okx_ret_1h_bps
    ):
        return None

    msk = now_utc + timedelta(hours=3)
    if msk.weekday() >= 5:
        return None
    hm_msk = msk.hour * 60 + msk.minute
    if not (7 * 60 + 10 <= hm_msk <= 22 * 60 + 55):
        return None

    basis_bps = math.log(moex_price / okx_price) * 10_000.0
    if not math.isfinite(basis_bps) or abs(basis_bps) > max_abs_bps:
        return None
    dev_bps = basis_bps - state.mean_bps
    z_val = dev_bps / state.std_bps
    if abs(z_val) < min_abs_z or abs(dev_bps) < min_abs_dev_bps:
        return None
    direction_sign = 1.0 if z_val <= -min_abs_z else -1.0
    # Bollerslev-Li-Zhao (2020) exhaustion gate: signed RSJ_12 must be <= 0.
    if direction_sign * state.moex_rsj_12 > 0.0:
        return None

    calm_note = (
        f", OKX Δ1ч={okx_ret_1h_bps:+.0f} б.п."
        if okx_ret_1h_bps is not None
        else ""
    )
    sizing_note = ""
    conf_adj = 0.0
    if okx_ret_1h_bps is not None:
        or1h_ok = direction_sign * okx_ret_1h_bps > 0.0
        # Iter 23 verified 2x2 (OKX Δ1ч + OKX OI USD 4ч <= 0 deleveraging unwind):
        # 115d (corr=+0.61..+0.77 with OKX oiUsd): 30m Δ=+7.2 (P=0.993, WF3 3/3, m=4/4),
        # 60m Δ=+8.9 (P=0.975, WF3 3/3, m=4/4), 120m Δ=+13.0 (P=0.980, WF3 3/3, hi=+116.4 vs lo=+8.3).
        # Direct 30d OKX: 30m +6.4 (WF3 3/3), 60m +10.4 (P=0.913), 120m +15.7 (P=0.986, WF3 3/3, m=2/2).
        if okx_oi_usd_chg_4h_pct is not None and math.isfinite(okx_oi_usd_chg_4h_pct):
            oi_ok = float(okx_oi_usd_chg_4h_pct) <= 0.0
            if or1h_ok and oi_ok:
                sizing_note = f", увер. повыш. 1.6x (OKX Δ1ч+OI4ч={okx_oi_usd_chg_4h_pct:+.1f}%)"
                conf_adj = 0.12
            elif (not or1h_ok) and (not oi_ok):
                sizing_note = f", увер. пониж. 0.4x (OKX Δ1ч+OI4ч={okx_oi_usd_chg_4h_pct:+.1f}%)"
                conf_adj = -0.12
            else:
                sizing_note = f", увер. норм. 1.0x (OKX Δ1ч/OI4ч={okx_oi_usd_chg_4h_pct:+.1f}%)"
                conf_adj = 0.0
        # Iter 21 s_or1h fallback sizing (0 extra SQL, h=120m n=88: +45.7->+55.8, Δ=+10.1, P=0.9786).
        elif or1h_ok:
            sizing_note = ", увер. повыш. 1.4x (OKX Δ1ч)"
            conf_adj = 0.06
        else:
            sizing_note = ", увер. пониж. 0.6x (OKX Δ1ч)"
            conf_adj = -0.06
    ticker = local_ticker.strip().upper().split("_", maxsplit=1)[0]
    conf = round(max(0.50, min(0.96, 0.55 + 0.09 * min(abs(z_val), 4.5) + conf_adj)), 4)
    if direction_sign > 0.0:
        return AlphaLabDetection(
            signal_type="okx_moex_fast_basis_rsj_long",
            ticker=ticker,
            direction="long",
            entry_price=moex_price,
            target_price=round(moex_price * 1.004, 6),
            stop_price=round(moex_price * 0.995, 6),
            confidence_score=conf,
            reason_ru=(
                f"OKX↔MOEX быстрый базис 12ч {basis_bps:+.0f} б.п. (норма {state.mean_bps:+.0f}±{state.std_bps:.0f}, "
                f"Z={z_val:+.2f}, RSJ12={state.moex_rsj_12:+.2f}{calm_note}{sizing_note}) — дисконт, возврат вверх"
            ),
        )
    return AlphaLabDetection(
        signal_type="okx_moex_fast_basis_rsj_short",
        ticker=ticker,
        direction="short",
        entry_price=moex_price,
        target_price=round(moex_price * 0.996, 6),
        stop_price=round(moex_price * 1.005, 6),
        confidence_score=conf,
        reason_ru=(
            f"OKX↔MOEX быстрый базис 12ч {basis_bps:+.0f} б.п. (норма {state.mean_bps:+.0f}±{state.std_bps:.0f}, "
            f"Z={z_val:+.2f}, RSJ12={state.moex_rsj_12:+.2f}{calm_note}{sizing_note}) — премия, возврат вниз"
        ),
    )


@dataclass(frozen=True, slots=True)
class OkxMoexBasisBaseline:
    """Rolling 24h (144 × 10m bucket) OKX↔MOEX log-basis mean/std baseline."""

    local_ticker: str
    mean_bps: float
    std_bps: float
    sample_count: int
    okx_rsj_48: float | None = None
    okx_tbr_60m: float | None = None


def compute_okx_rsj_48(
    okx_price_points_10m: Sequence[tuple[int, float]],
    *,
    window: int = 48,
    step_seconds: int = 600,
    min_returns: int = 12,
) -> float | None:
    """Compute causal trailing OKX 10m Relative Signed Jump (``RSJ_48``, BLZ 2020).

    Uses only consecutive 10m buckets (``t - prev_t == step_seconds``). Returns
    ``None`` when fewer than ``min_returns`` contiguous log returns are available.
    """
    pts = sorted(
        (int(ts), float(px))
        for ts, px in okx_price_points_10m
        if math.isfinite(px) and float(px) > 0.0
    )
    rets: list[float] = []
    for (t0, p0), (t1, p1) in pairwise(pts):
        if t1 - t0 == step_seconds and p0 > 0.0 and p1 > 0.0:
            r = math.log(p1 / p0)
            if math.isfinite(r):
                rets.append(r)
    if len(rets) < min_returns:
        return None
    seg = rets[-window:] if window > 0 else rets
    pos = sum(r * r for r in seg if r > 0.0)
    neg = sum(r * r for r in seg if r < 0.0)
    tot = pos + neg
    if tot <= 1e-12:
        return 0.0
    return round((pos - neg) / tot, 6)


def compute_okx_moex_basis_baseline(
    local_ticker: str,
    basis_samples_bps: Sequence[float],
    *,
    max_abs_bps: float = 500.0,
    window: int = 144,
    min_samples: int = 48,
) -> OkxMoexBasisBaseline | None:
    """Compute causal rolling mean/std of OKX↔MOEX basis in bps, filtering extreme outliers."""
    clean = [
        float(v)
        for v in basis_samples_bps
        if math.isfinite(v) and abs(float(v)) <= max_abs_bps
    ]
    if len(clean) < min_samples:
        return None
    seg = clean[-window:] if window > 0 else clean
    n = len(seg)
    if n < min_samples:
        return None
    mu = sum(seg) / n
    var = sum((v - mu) ** 2 for v in seg) / n
    sd = math.sqrt(var)
    if not math.isfinite(sd) or sd < 1e-6:
        return None
    return OkxMoexBasisBaseline(
        local_ticker=local_ticker.strip().upper(),
        mean_bps=round(mu, 4),
        std_bps=round(sd, 4),
        sample_count=n,
    )


def evaluate_okx_moex_basis_z_reversion(
    *,
    local_ticker: str,
    moex_price: float,
    okx_price: float,
    baseline: OkxMoexBasisBaseline | None,
    now_utc: datetime,
    spread_bps: float | None = None,
    okx_ret_1h_bps: float | None = None,
    min_abs_z: float = 2.5,
    min_abs_dev_bps: float = 18.0,
    max_abs_bps: float = 500.0,
    max_entry_spread_bps: float = 10.0,
    max_abs_okx_ret_1h_bps: float = 120.0,
) -> AlphaLabDetection | None:
    """Evaluate Track 8 OKX↔MOEX crypto basis Z-score mean-reversion (SHADOW-only).

    Verified on 94d 10m MOEX ISS vs OKX USDT-SWAP (``BTCUSDF``, ``ETHUSDF``, ``SOLUSDF``;
    +1s aligned, lag-0 corr 0.70–0.91, 2h cooldown, weekday 07:10–23:30 MSK,
    ``min_abs_dev_bps=18.0``, Iteration 12 calm guard ``|okx_ret_1h_bps| <= 120.0``):
    - Removed shock trades (``|okx_ret_1h_bps| > 120``, n=27): ALL -3.4, OOS -26.5 bps (WF3 1/3).
    - Long  (``z <= -2.5``): n=69, ALL +43.1, OOS +49.1 bps (WR 57.1%, PF 2.26, WF3 3/3, 4/4 mo).
    - Short (``z >= +2.5``): n=74, ALL +42.0, OOS +37.8 bps (WR 63.3%, PF 3.07, WF3 3/3, 4/4 mo).
    - Combined: n=143, ALL +42.5 (t=+4.25), OOS +31.3 bps (WR 56.9%, PF 2.01, D=0.23, 2x +32.5).
    """
    if baseline is None or not math.isfinite(baseline.std_bps) or baseline.std_bps < 1e-6:
        return None
    if not (
        math.isfinite(moex_price)
        and math.isfinite(okx_price)
        and moex_price > 0.0
        and okx_price > 0.0
    ):
        return None
    if spread_bps is not None and (not math.isfinite(spread_bps) or spread_bps > max_entry_spread_bps):
        return None
    if okx_ret_1h_bps is not None and (
        not math.isfinite(okx_ret_1h_bps) or abs(okx_ret_1h_bps) > max_abs_okx_ret_1h_bps
    ):
        return None

    msk = now_utc + timedelta(hours=3)
    if msk.weekday() >= 5:
        return None
    hm_msk = msk.hour * 60 + msk.minute
    if not (7 * 60 + 10 <= hm_msk <= 22 * 60 + 55):
        return None

    basis_bps = math.log(moex_price / okx_price) * 10_000.0
    if not math.isfinite(basis_bps) or abs(basis_bps) > max_abs_bps:
        return None
    dev_bps = basis_bps - baseline.mean_bps
    z_val = dev_bps / baseline.std_bps
    if abs(z_val) < min_abs_z or abs(dev_bps) < min_abs_dev_bps:
        return None

    calm_note = (
        f", OKX Δ1ч={okx_ret_1h_bps:+.0f} б.п."
        if okx_ret_1h_bps is not None
        else ""
    )
    dir_sign = 1.0 if z_val <= -min_abs_z else -1.0
    # Iteration 17 + 20 verified zero-weight confidence/sizing annotation:
    # 2x2 (OKX RSJ_48 <= 0) x (rolling 60m taker buy ratio aligned >= 0): 1.6x/1.0x/0.4x
    # (120m: n=130, BEST +94.4 WR 91.9% vs WRST +10.4; +40.2->+54.8 Δ=+14.5 P=0.9984,
    #  WF3 3/3, 3/3 coins, 2/2 sides, noSOL P=0.987, EX-DEC P=0.994;
    #  60m: +22.9->+32.5 P=0.9986; 30m: +27.4->+35.0 P=0.9966).
    # Falls back cleanly to Iteration 17 RSJ_48 1.4x/0.6x if okx_tbr_60m is unavailable.
    rsj_note = ""
    conf = min(0.95, 0.50 + 0.10 * min(abs(z_val), 4.5))
    has_rsj = baseline.okx_rsj_48 is not None and math.isfinite(baseline.okx_rsj_48)
    has_tbr = baseline.okx_tbr_60m is not None and math.isfinite(baseline.okx_tbr_60m)
    if has_rsj and has_tbr:
        rsj_val = float(baseline.okx_rsj_48)  # type: ignore[arg-type]
        tbr_val = float(baseline.okx_tbr_60m)  # type: ignore[arg-type]
        r_ok = dir_sign * rsj_val <= 0.0
        t_ok = dir_sign * (tbr_val - 0.5) >= 0.0
        if r_ok and t_ok:
            rsj_note = f", увер. повыш. 1.6x (RSJ48={rsj_val:+.2f}, TBR60={tbr_val * 100:.1f}%)"
            conf = min(0.98, conf + 0.12)
        elif (not r_ok) and (not t_ok):
            rsj_note = f", увер. пониж. 0.4x (RSJ48={rsj_val:+.2f}, TBR60={tbr_val * 100:.1f}%)"
            conf = max(0.30, conf - 0.12)
        else:
            rsj_note = f", увер. норм. 1.0x (RSJ48={rsj_val:+.2f}, TBR60={tbr_val * 100:.1f}%)"
    elif has_rsj:
        rsj_val = float(baseline.okx_rsj_48)  # type: ignore[arg-type]
        s_orsj = dir_sign * rsj_val
        if s_orsj <= 0.0:
            rsj_note = f", увер. повыш. 1.4x (RSJ48={rsj_val:+.2f})"
            conf = min(0.97, conf + 0.08)
        else:
            rsj_note = f", увер. пониж. 0.6x (RSJ48={rsj_val:+.2f})"
            conf = max(0.35, conf - 0.08)
    elif has_tbr:
        tbr_val = float(baseline.okx_tbr_60m)  # type: ignore[arg-type]
        if dir_sign * (tbr_val - 0.5) >= 0.0:
            rsj_note = f", увер. повыш. 1.4x (TBR60={tbr_val * 100:.1f}%)"
            conf = min(0.97, conf + 0.08)
        else:
            rsj_note = f", увер. пониж. 0.6x (TBR60={tbr_val * 100:.1f}%)"
            conf = max(0.35, conf - 0.08)
    conf = round(conf, 4)
    ticker = local_ticker.strip().upper().split("_", maxsplit=1)[0]
    if z_val <= -min_abs_z:
        return AlphaLabDetection(
            signal_type="okx_moex_basis_z_mr_long",
            ticker=ticker,
            direction="long",
            entry_price=moex_price,
            target_price=round(moex_price * 1.005, 6),
            stop_price=round(moex_price * 0.994, 6),
            confidence_score=conf,
            reason_ru=(
                f"OKX↔MOEX базис {basis_bps:+.0f} б.п. (норма 24ч {baseline.mean_bps:+.0f}±{baseline.std_bps:.0f}, "
                f"Z={z_val:+.2f}, откл. {dev_bps:+.0f} б.п.{calm_note}{rsj_note}) — дисконт, возврат вверх"
            ),
        )
    return AlphaLabDetection(
        signal_type="okx_moex_basis_z_mr_short",
        ticker=ticker,
        direction="short",
        entry_price=moex_price,
        target_price=round(moex_price * 0.995, 6),
        stop_price=round(moex_price * 1.006, 6),
        confidence_score=conf,
        reason_ru=(
            f"OKX↔MOEX базис {basis_bps:+.0f} б.п. (норма 24ч {baseline.mean_bps:+.0f}±{baseline.std_bps:.0f}, "
            f"Z={z_val:+.2f}, откл. {dev_bps:+.0f} б.п.{calm_note}{rsj_note}) — премия, возврат вниз"
        ),
    )


def evaluate_okx_moex_basis_jump_mr(
    *,
    local_ticker: str,
    moex_price: float,
    okx_price: float,
    baseline: OkxMoexBasisBaseline | None,
    prev_basis_bps: float | None,
    prev_basis_ts: int | None,
    now_utc: datetime,
    spread_bps: float | None = None,
    okx_ret_1h_bps: float | None = None,
    okx_lsr_chg_4h_pct: float | None = None,
    okx_oi_usd_chg_4h_pct: float | None = None,
    min_abs_jump_bps: float = 25.0,
    max_abs_jump_bps: float = 300.0,
    max_abs_bps: float = 500.0,
    max_entry_spread_bps: float = 10.0,
    max_abs_okx_ret_1h_bps: float = 120.0,
    bucket_step_seconds: int = 600,
) -> AlphaLabDetection | None:
    """Evaluate Iteration 16 zero-weight ``okx_moex_basis_jump_mr_{long,short}`` (SHADOW-only).

    Fades abrupt 10-minute cross-venue basis jumps away from the 24h causal mean ``mu_144``
    during calm OKX regimes (Kitron & Wengrowicz 2026 short-horizon shock reversion, no Z-score,
    0 extra ClickHouse queries). Requires ``prev_basis_ts`` to equal the immediately preceding
    completed 10m bucket (strict gap guard).

    Validated on 94d 10m MOEX ISS vs OKX USDT-SWAP (+1s aligned, 2h cooldown, 07:10–23:30 MSK):
    - 60m BOTH: n=255, ALL +22.5 (t=+4.10), TR +22.6, OOS +22.5 (WR 64.7%, PF 2.03, D=0.19),
      WF3 3/3 [23.7, 11.8, 26.6], 4/4 mo +, 2x +12.5, LOTO(noSOL) +15.9,
      pure basis convergence BC +24.7 (every month +13.8..+26.0) vs OKX beta EB +7.8.
    - 30m BOTH: n=243, ALL +14.8 (t=+2.83), OOS +18.7 (WR 59.2%, PF 2.01, WF3 3/3, 4/4 mo,
      OOS LONG +19.0 / SHORT +18.4, BC +23.1).
    - 120m BOTH: n=238, ALL +13.8, OOS +21.4 (WR 56.2%, PF 1.65, BC +21.0).
    - Strict NOOV±2h vs UNION(PRIOR144, FAST72): 58.4% orthogonal (n=149),
      ALL +16.5, OOS +16.4 (WR 56.7%, PF 1.75, WF3 3/3, BC +21.5).
    - 11/24 strict 2D plateau cells PASS* (WF3=3/3 & BC>=18 bps); d+10m=-13.9 bps -> 15s cycle.
    """
    if baseline is None or not math.isfinite(baseline.mean_bps):
        return None
    if prev_basis_bps is None or prev_basis_ts is None or not math.isfinite(prev_basis_bps):
        return None
    if not (
        math.isfinite(moex_price)
        and math.isfinite(okx_price)
        and moex_price > 0.0
        and okx_price > 0.0
    ):
        return None
    if spread_bps is not None and (not math.isfinite(spread_bps) or spread_bps > max_entry_spread_bps):
        return None
    if okx_ret_1h_bps is None or not math.isfinite(okx_ret_1h_bps) or abs(okx_ret_1h_bps) > max_abs_okx_ret_1h_bps:
        return None

    cur_bucket_ts = (int(now_utc.timestamp()) // bucket_step_seconds) * bucket_step_seconds
    if cur_bucket_ts - int(prev_basis_ts) != bucket_step_seconds:
        return None

    msk = now_utc + timedelta(hours=3)
    if msk.weekday() >= 5:
        return None
    hm_msk = msk.hour * 60 + msk.minute
    if not (7 * 60 + 10 <= hm_msk <= 22 * 60 + 55):
        return None

    basis_bps = math.log(moex_price / okx_price) * 10_000.0
    if not math.isfinite(basis_bps) or abs(basis_bps) > max_abs_bps:
        return None
    jump_bps = basis_bps - float(prev_basis_bps)
    if abs(jump_bps) < min_abs_jump_bps or abs(jump_bps) > max_abs_jump_bps:
        return None
    dev_bps = basis_bps - baseline.mean_bps
    # Require the 10m shock to push the basis AWAY from the 24h mean.
    if not ((jump_bps > 0.0 and dev_bps > 0.0) or (jump_bps < 0.0 and dev_bps < 0.0)):
        return None

    ticker = local_ticker.strip().upper().split("_", maxsplit=1)[0]
    dir_sign = 1.0 if jump_bps < 0.0 else -1.0
    # Iteration 19 verified zero-weight confidence/sizing annotation from OKX Δ1ч alignment
    # (s_or1h = dir_sign * okx_ret_1h_bps >= 0: exact live-parity 60m n=244 +21.8->+25.7,
    # Δ=+3.9, P=0.9515, SR 0.246->0.282, WF3Δ=[+5.8,+3.0,+3.1] 3/3, 3/3 coins, 2/2 sides).
    # Iteration 22 verified orthogonal 2nd axis: OKX/Binance global L/S account ratio 4h log-change
    # (s_lsr_c4h = dir_sign * okx_lsr_chg_4h_pct <= 0 — contrarian uncrowded positioning!):
    # 115d Binance 5m metrics (corr=+0.86..+0.94 with OKX rubik 5m, 86.8% trigger sign agree on 30d):
    # - 2x2 (1.6x/1.0x/0.4x) vs uniform (60m n=261): +21.7->+28.3 (Δ=+6.6, P=0.998, BCΔ=+1.8 P=0.958,
    #   WF3=[+10.0,+4.9,+4.7] 3/3, 4/4 mo, 3/3 coins, 2/2 sides, d10=+7.9/-18.7;
    #   BOTH_HI=+44.7 WR=74.6%, MID=+21.1, BOTH_LO=+2.3).
    # - Strictly incremental over active s_or1h: 60m +3.17 (P=0.968, WF3=[+4.3,+2.1,+3.1] 3/3,
    #   4/4 mo, 3/3 coins), 30m +1.80 (P=0.902, WF3 3/3), 120m +3.49 (P=0.939, WF3 3/3).
    base_conf = min(0.88, 0.56 + 0.004 * min(abs(jump_bps) - min_abs_jump_bps, 80.0))
    or1h_ok = dir_sign * okx_ret_1h_bps >= 0.0
    has_lsr = okx_lsr_chg_4h_pct is not None and math.isfinite(okx_lsr_chg_4h_pct)
    has_oi = okx_oi_usd_chg_4h_pct is not None and math.isfinite(okx_oi_usd_chg_4h_pct)
    if has_lsr and has_oi:
        # Iter 23 verified 3-way (OKX Δ1ч + LSR4ч + OI USD 4ч <= 0 deleveraging unwind):
        # 115d: 30m Δ=+4.4 (P=0.999, WF3 3/3), 60m Δ=+5.5 (P=0.998, BCΔ=+1.6 P=0.974, WF3 3/3),
        # 120m Δ=+6.1 (P=0.991, c=3/3, s=2/2). Direct 30d OKX beats 2x2 on 3/3 horizons
        # (30m P=0.910 WF3 3/3, 60m WF3 3/3, 120m P=0.969 WF3 3/3 m=2/2 s=2/2).
        lsr_val = float(okx_lsr_chg_4h_pct)  # type: ignore[arg-type]
        oi_val = float(okx_oi_usd_chg_4h_pct)  # type: ignore[arg-type]
        score = int(or1h_ok) + int(dir_sign * lsr_val <= 0.0) + int(oi_val <= 0.0)
        mult_map = {3: ("1.6x", "повыш.", 0.14), 2: ("1.2x", "ум. повыш.", 0.06), 1: ("0.8x", "ум. пониж.", -0.06), 0: ("0.4x", "пониж.", -0.14)}
        mult_lbl, adj_lbl, delta_c = mult_map[score]
        conf = round(max(0.28, min(0.95, base_conf + delta_c)), 4)
        or1h_note = f", увер. {adj_lbl} {mult_lbl} (OKX Δ1ч+LSR4ч={lsr_val:+.1f}%+OI4ч={oi_val:+.1f}%)"
    elif has_lsr:
        lsr_val = float(okx_lsr_chg_4h_pct)  # type: ignore[arg-type]
        lsr_ok = dir_sign * lsr_val <= 0.0
        if or1h_ok and lsr_ok:
            conf = round(min(0.95, base_conf + 0.14), 4)
            or1h_note = f", увер. повыш. 1.6x (OKX Δ1ч+LSR4ч={lsr_val:+.1f}%)"
        elif (not or1h_ok) and (not lsr_ok):
            conf = round(max(0.28, base_conf - 0.14), 4)
            or1h_note = f", увер. пониж. 0.4x (OKX Δ1ч+LSR4ч={lsr_val:+.1f}%)"
        else:
            conf = round(base_conf, 4)
            or1h_note = f", увер. норм. 1.0x (OKX Δ1ч/LSR4ч={lsr_val:+.1f}%)"
    elif or1h_ok:
        conf = round(min(0.95, base_conf + 0.08), 4)
        or1h_note = ", увер. повыш. 1.4x (OKX Δ1ч сонаправл.)"
    else:
        conf = round(max(0.35, base_conf - 0.08), 4)
        or1h_note = ", увер. пониж. 0.6x (OKX Δ1ч против)"
    if jump_bps < 0.0:
        return AlphaLabDetection(
            signal_type="okx_moex_basis_jump_mr_long",
            ticker=ticker,
            direction="long",
            entry_price=moex_price,
            target_price=round(moex_price * 1.004, 6),
            stop_price=round(moex_price * 0.995, 6),
            confidence_score=conf,
            reason_ru=(
                f"OKX↔MOEX скачок базиса 10м {jump_bps:+.0f} б.п. (базис {basis_bps:+.0f}, "
                f"норма 24ч {baseline.mean_bps:+.0f}, OKX Δ1ч={okx_ret_1h_bps:+.0f} б.п.{or1h_note}) — вынос вниз, возврат вверх"
            ),
        )
    return AlphaLabDetection(
        signal_type="okx_moex_basis_jump_mr_short",
        ticker=ticker,
        direction="short",
        entry_price=moex_price,
        target_price=round(moex_price * 0.996, 6),
        stop_price=round(moex_price * 1.005, 6),
        confidence_score=conf,
        reason_ru=(
            f"OKX↔MOEX скачок базиса 10м {jump_bps:+.0f} б.п. (базис {basis_bps:+.0f}, "
            f"норма 24ч {baseline.mean_bps:+.0f}, OKX Δ1ч={okx_ret_1h_bps:+.0f} б.п.{or1h_note}) — вынос вверх, возврат вниз"
        ),
    )


def evaluate_okx_moex_multicoin_basis_mr(
    *,
    local_ticker: str,
    moex_price: float,
    okx_price: float,
    baseline: OkxMoexBasisBaseline | None,
    peer_z_scores: Mapping[str, float],
    now_utc: datetime,
    spread_bps: float | None = None,
    okx_ret_1h_bps: float | None = None,
    okx_oi_usd_chg_4h_pct: float | None = None,
    min_abs_z: float = 1.8,
    min_abs_dev_bps: float = 12.0,
    min_peer_z: float = 1.5,
    prior_core_min_z: float = 2.5,
    prior_core_min_dev_bps: float = 18.0,
    max_abs_bps: float = 500.0,
    max_entry_spread_bps: float = 10.0,
    max_abs_okx_ret_1h_bps: float = 120.0,
) -> AlphaLabDetection | None:
    """Evaluate Iteration 17 zero-weight ``okx_moex_multicoin_basis_mr_{long,short}`` (SHADOW-only).

    Detects systemic MOEX crypto-venue dislocations where at least two of
    ``{BTCUSDF, ETHUSDF, SOLUSDF}`` stretch in the same direction relative to OKX
    (``|z_self| >= 1.8``, ``|dev_self| >= 12 bps``, peer ``same-dir z >= 1.5``) while
    strictly excluding the ``PRIOR144`` core band (``|z| >= 2.5 and |dev| >= 18 bps``).

    Validated on 94d 10m MOEX ISS vs OKX USDT-SWAP (+1s aligned, 2h cooldown, 07:10–23:30 MSK):
    - 120m (excl. PRIOR144): n=77, ALL +31.0 (t=+2.94), TR +35.5, OOS +27.3 (WR 58.1%, PF 2.18,
      D=0.21, WF3 3/3, 2x +21.0, d+10m +9.0), pure BC +24.0 across 3/3 active months (10..12)
      and both sides (L BC +25.5, S BC +22.8), noSOL +25.6 (OOS +23.9), BTC +30.3 / ETH +22.1 / SOL +60.5.
    - Mechanism control (same band, single-coin ``z_other < 1.2``): ALL +12.4, TR -6.4, WF3 2/3.
    - 2D plateau (z_self 1.6..2.2 x z_other 1.2..2.0, 120m): 15/16 PASS with WF3=3/3.
    """
    if baseline is None or not math.isfinite(baseline.std_bps) or baseline.std_bps < 1e-6:
        return None
    if not (
        math.isfinite(moex_price)
        and math.isfinite(okx_price)
        and moex_price > 0.0
        and okx_price > 0.0
    ):
        return None
    if spread_bps is not None and (not math.isfinite(spread_bps) or spread_bps > max_entry_spread_bps):
        return None
    if okx_ret_1h_bps is None or not math.isfinite(okx_ret_1h_bps) or abs(okx_ret_1h_bps) > max_abs_okx_ret_1h_bps:
        return None

    msk = now_utc + timedelta(hours=3)
    if msk.weekday() >= 5:
        return None
    hm_msk = msk.hour * 60 + msk.minute
    if not (7 * 60 + 10 <= hm_msk <= 22 * 60 + 55):
        return None

    basis_bps = math.log(moex_price / okx_price) * 10_000.0
    if not math.isfinite(basis_bps) or abs(basis_bps) > max_abs_bps:
        return None
    dev_bps = basis_bps - baseline.mean_bps
    z_val = dev_bps / baseline.std_bps
    if abs(z_val) < min_abs_z or abs(dev_bps) < min_abs_dev_bps:
        return None
    # Disjoint from active PRIOR144 core signal region.
    if abs(z_val) >= prior_core_min_z and abs(dev_bps) >= prior_core_min_dev_bps:
        return None

    ticker = local_ticker.strip().upper().split("_", maxsplit=1)[0]
    dir_sign = 1.0 if z_val < 0.0 else -1.0
    matching_peers = [
        (peer_tk.strip().upper(), float(pz))
        for peer_tk, pz in sorted(peer_z_scores.items())
        if peer_tk.strip().upper() != ticker
        and math.isfinite(pz)
        and (-dir_sign * float(pz)) >= min_peer_z
    ]
    if not matching_peers:
        return None

    peer_tk, peer_z = max(matching_peers, key=lambda kv: abs(kv[1]))
    base_conf = min(0.90, 0.54 + 0.08 * min(abs(peer_z) - min_peer_z + abs(z_val) - min_abs_z, 3.5))
    # Iteration 24 verified universal deleveraging regime (OI USD 4h <= 0, 1.4x/0.6x):
    # - 115d Binance (corr=+0.61..+0.77 w/ OKX): 60m n=67 +34.1 vs -6.4 (Δ=+7.8, P=0.984,
    #   WF3=[3.5,7.2,12.5] 3/3, m=3/4, c=3/3, s=2/2, d10=+5.3/-32.1); 30m Δ=+5.1 (P=0.957,
    #   m=3/3, c=3/3, s=2/2); 120m Δ=+4.9 (P=0.846); broad lag plateau 2h..8h (+4.2..+7.8).
    # - Note: works mainly via EBΔ (+7.4 @ 60m) filtering crowded squeezes (LONG -32.4 -> +13.8).
    if okx_oi_usd_chg_4h_pct is not None and math.isfinite(okx_oi_usd_chg_4h_pct):
        oi_val = float(okx_oi_usd_chg_4h_pct)
        if oi_val <= 0.0:
            conf = round(min(0.95, base_conf + 0.08), 4)
            oi_note = f", увер. повыш. 1.4x (OI4ч={oi_val:+.1f}%)"
        else:
            conf = round(max(0.35, base_conf - 0.08), 4)
            oi_note = f", увер. пониж. 0.6x (OI4ч={oi_val:+.1f}%)"
    else:
        conf = round(base_conf, 4)
        oi_note = ""
    if dir_sign > 0.0:
        return AlphaLabDetection(
            signal_type="okx_moex_multicoin_basis_mr_long",
            ticker=ticker,
            direction="long",
            entry_price=moex_price,
            target_price=round(moex_price * 1.005, 6),
            stop_price=round(moex_price * 0.994, 6),
            confidence_score=conf,
            reason_ru=(
                f"OKX↔MOEX синхронный дисконт {basis_bps:+.0f} б.п. (Z={z_val:+.2f}, откл. {dev_bps:+.0f} б.п., "
                f"пара {peer_tk} Z={peer_z:+.2f}, OKX Δ1ч={okx_ret_1h_bps:+.0f} б.п.{oi_note}) — системный возврат вверх"
            ),
        )
    return AlphaLabDetection(
        signal_type="okx_moex_multicoin_basis_mr_short",
        ticker=ticker,
        direction="short",
        entry_price=moex_price,
        target_price=round(moex_price * 0.995, 6),
        stop_price=round(moex_price * 1.006, 6),
        confidence_score=conf,
        reason_ru=(
            f"OKX↔MOEX синхронная премия {basis_bps:+.0f} б.п. (Z={z_val:+.2f}, откл. {dev_bps:+.0f} б.п., "
            f"пара {peer_tk} Z={peer_z:+.2f}, OKX Δ1ч={okx_ret_1h_bps:+.0f} б.п.{oi_note}) — системный возврат вниз"
        ),
    )

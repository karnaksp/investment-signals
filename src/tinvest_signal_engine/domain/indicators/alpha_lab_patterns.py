"""Pure-stdlib Alpha Pattern Lab detectors and frozen ML inference models (SHADOW-only).

Clean Architecture rule: this module lives under ``domain/`` and MUST import
only Python's standard library and other domain modules. ML weights are trained
offline via ``scripts/alpha_pattern_lab_runner.py`` (strict 60% Train / 40% OOS
Test split) and frozen here as immutable tuples for zero-dependency inference.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

# Minimum resolved prospective live shadow events required before phase6_audit
# may allow any Alpha Pattern Lab detector to transition from SHADOW -> AUTO_PROMOTED.
ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS = 5

ALPHA_LAB_SHADOW_SIGNAL_TYPES: frozenset[str] = frozenset(
    {
        "ml_vwap_momentum_long",
        "ml_vwap_res_flow_long",
        "ml_vwap_res_flow_short",
        "ml_vwap_regime_rsj_long",
        "ml_vwap_regime_rsj_short",
        "vwap_pm_rsj_pullback_long",
        "vwap_pm_rsj_pullback_short",
        "okx_moex_basis_z_mr_long",
        "okx_moex_basis_z_mr_short",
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


# Iteration 1 frozen model #1 (trained strictly on 2026-09-03..2026-11-09, IMOEX +12.83%;
# validated OOS on 2026-11-09..2026-12-24, IMOEX -11.44%: n=83, 120m net=+21.11 bps,
# WR=61.4% (63.3% at p>=0.52), PF=1.94..2.05, positive in 4/4 calendar months across 26 tickers).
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
    """Evaluate validated Alpha Pattern Lab detectors on the latest closed 10m bar (zero lookahead)."""
    if not instrument_id or len(bars_10m) < ALPHA_LAB_MIN_BARS_10M:
        return []
    cur = bars_10m[-1]
    if not (
        math.isfinite(cur.open)
        and math.isfinite(cur.high)
        and math.isfinite(cur.low)
        and math.isfinite(cur.close)
        and min(cur.open, cur.high, cur.low, cur.close) > 0
    ):
        return []
    if cur.spread_bps is not None and cur.spread_bps > max_entry_spread_bps:
        return []

    msk = cur.ts + timedelta(hours=3)
    if msk.weekday() >= 5:
        return []
    hm_msk = msk.hour * 60 + msk.minute
    if not (10 * 60 <= hm_msk <= 18 * 60 + 10):
        return []

    closes = [b.close for b in bars_10m]
    if any(not math.isfinite(c) or c <= 0 for c in closes[-25:]):
        return []

    i = len(bars_10m) - 1
    vwap = _compute_session_vwap(bars_10m, msk.strftime("%Y-%m-%d"))
    if vwap <= 0:
        return []
    vd = ((cur.close - vwap) / vwap) * 10_000.0
    if vd < 60.0:
        return []

    # True range & volume baselines strictly over prior 18 closed bars (indices i-18..i-1)
    trs: list[float] = []
    rets: list[float] = []
    vols: list[float] = []
    for k in range(i - 18, i):
        bk = bars_10m[k]
        prev_c = bars_10m[k - 1].close
        hi = max(bk.high, bk.open, bk.close)
        lo = min(bk.low, bk.open, bk.close)
        trs.append(max(hi - lo, abs(hi - prev_c), abs(lo - prev_c)))
        rets.append(((bk.close - prev_c) / prev_c) if prev_c > 0 else 0.0)
        vols.append(max(bk.volume, 0.0))

    atr_18 = _mean(trs)
    vol_base = _mean(vols)
    vol_ratio = (max(cur.volume, 0.0) / vol_base) if vol_base > 1e-12 else 1.0
    hi_cur = max(cur.high, cur.open, cur.close)
    lo_cur = min(cur.low, cur.open, cur.close)
    rng = hi_cur - lo_cur
    ibs = ((cur.close - lo_cur) / rng) if rng > 1e-12 else 0.5
    rel_rng = (rng / atr_18) if atr_18 > 1e-12 else 1.0

    r3 = ((cur.close - closes[i - 3]) / closes[i - 3]) * 10_000.0
    r12 = ((cur.close - closes[i - 12]) / closes[i - 12]) * 10_000.0
    r24 = ((cur.close - closes[i - 24]) / closes[i - 24]) * 10_000.0

    abs_path = sum(abs(closes[k] - closes[k - 1]) for k in range(i - 11, i + 1))
    ker_12 = (abs(cur.close - closes[i - 12]) / abs_path) if abs_path > 1e-12 else 0.0
    sk_18 = _skewness(rets)
    log_vr = math.log1p(max(vol_ratio, 0.0))
    clamped_rel_rng = min(rel_rng, 5.0)

    ticker = instrument_id.upper().split("_", maxsplit=1)[0]
    detections: list[AlphaLabDetection] = []

    # 1. ML Meta-Model #1: Institutional VWAP Accumulation Pause (Long, 10:10-16:30 MSK)
    if 10 * 60 + 10 <= hm_msk <= 16 * 60 + 30:
        feats_long = (
            vd,
            r3,
            r12,
            r24,
            ibs - 0.5,
            log_vr,
            ker_12,
            sk_18,
            clamped_rel_rng,
        )
        prob_long = ML_VWAP_MOMENTUM_LONG_MODEL.predict_proba(feats_long)
        if prob_long >= ML_VWAP_MOMENTUM_LONG_MODEL.prob_threshold:
            detections.append(
                AlphaLabDetection(
                    signal_type="ml_vwap_momentum_long",
                    ticker=ticker,
                    direction="long",
                    entry_price=cur.close,
                    target_price=round(cur.close * 1.006, 6),
                    stop_price=round(cur.close * 0.995, 6),
                    confidence_score=round(prob_long, 4),
                    reason_ru=(
                        f"ML-модель (p={prob_long:.2f}): удержание +{vd:.0f} б.п. над VWAP "
                        f"на объёме x{vol_ratio:.1f} и паузе 30м ({r3:+.0f} б.п.)"
                    ),
                )
            )

    # Note: ml_meta_vwap_fade_short was retired in Iteration 4 after 10.5m negative re-audit.
    return detections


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


def _rolling_z_last(values: Sequence[float], window: int) -> float:
    """Strictly causal z-score of ``values[-1]`` relative to the prior ``window`` elements."""
    n = len(values)
    if n <= window or window <= 1:
        return 0.0
    seg = values[n - 1 - window : n - 1]
    mu = sum(seg) / window
    var = sum((v - mu) ** 2 for v in seg) / window
    sd = math.sqrt(var)
    if sd <= 1e-9:
        return 0.0
    z = (values[-1] - mu) / sd
    if z > 6.0:
        return 6.0
    if z < -6.0:
        return -6.0
    return z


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


def evaluate_vwap_pm_rsj_pullback(
    instrument_id: str,
    bars_5m: Sequence[TradeBar5m],
    *,
    min_abs_vd_bps: float = 60.0,
    max_s_rsj_24: float = -0.25,
    max_entry_spread_bps: float = 15.0,
) -> AlphaLabDetection | None:
    """Evaluate zero-parameter US-window pullback rule (Track ①+②+④: Gao 2018 + BLZ 2020 RSJ).

    CORE-25 TQBR only, weekday 15:30–16:30 MSK (+120m finishes by 18:30 MSK, before 18:45 close).
    Upgraded in Iteration 6 after live-parity post-trigger cooldown audit exposed a pre-RSJ
    cooldown mismatch in Iteration 5's ``15:00–16:30, |vd|>=45`` rule (15:00–15:29 lost -27.4 bps).
    Verified on 10.5m CORE-25 (2026-02-16..2026-12-24, zero fitted weights, true post-trigger CD):
    - ALL: n=197 (83 days), +25.6 bps net (median +20.8, clip200 +24.7), 8/11 positive months
    - 60/40: TR=+23.9 (n=118), OOS=+26.7 (n=78, WR=61.5%, PF=1.94, D=0.33), WF5 5/5 folds +
    - +5m/+10m delay: +35.5/+28.6 bps OOS; 2x cost (28 bps): +12.7 bps OOS; LOTO min=+21.7 bps
    - Real spread (Nov19-Dec24): 9/11 wins (81.8% WR), avg +16.5 bps net.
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

    vwap = _compute_session_vwap_5m(bars, msk.strftime("%Y-%m-%d"))
    if vwap <= 0.0:
        return None
    vd = ((cur.close - vwap) / vwap) * 10_000.0
    if abs(vd) < min_abs_vd_bps:
        return None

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
            f"Окно США {msk.strftime('%H:%M')} МСК (Gao+RSJ): VWAP {vd:+.0f} б.п., "
            f"s_RSJ_24={s_rsj_24:+.2f} (откат против тренда перед закрытием)"
        ),
    )


def evaluate_alpha_lab_iter5_5m_universe(
    bars_by_inst: dict[str, Sequence[TradeBar5m]],
    *,
    max_entry_spread_bps: float = 15.0,
) -> list[AlphaLabDetection]:
    """Evaluate Iteration 5 5m detectors (``vwap_pm_rsj_pullback`` + ``ml_vwap_regime_rsj``)."""
    detections: list[AlphaLabDetection] = []
    # 1. Zero-parameter Track ①+②+④ rule on CORE-25 TQBR (no market grid needed).
    for inst in sorted(bars_by_inst):
        det_pm = evaluate_vwap_pm_rsj_pullback(
            inst, bars_by_inst[inst], max_entry_spread_bps=max_entry_spread_bps
        )
        if det_pm is not None:
            detections.append(det_pm)

    # 2. Nonlinear interaction L2 model on MOEX-33 (requires LOO CORE-25 market grid).
    grid_ctx = _build_loo_market_grid(bars_by_inst)
    if grid_ctx is None:
        return detections
    gmap, tot_r, tot_cnt, core_ret_by_inst = grid_ctx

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

        vwap = _compute_session_vwap_5m(bars, msk.strftime("%Y-%m-%d"))
        if vwap <= 0.0:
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
            ticker = inst.upper().split("_", maxsplit=1)[0]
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
                        f"ML-режим (p={prob:.2f}): VWAP {vd:+.0f} б.п., KER={ker_12:.2f}, "
                        f"rv_comp={rv_comp:+.2f}, s_RSJ_12={s_rsj_12:+.2f}, Kalman z={z_kf:+.2f}"
                    ),
                )
            )
    return detections


@dataclass(frozen=True, slots=True)
class OkxMoexBasisBaseline:
    """Rolling 24h (144 × 10m bucket) OKX↔MOEX log-basis mean/std baseline."""

    local_ticker: str
    mean_bps: float
    std_bps: float
    sample_count: int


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
    min_abs_z: float = 2.5,
    min_abs_dev_bps: float = 18.0,
    max_abs_bps: float = 500.0,
    max_entry_spread_bps: float = 10.0,
) -> AlphaLabDetection | None:
    """Evaluate Iteration 4 Track 8 OKX↔MOEX crypto basis Z-score mean-reversion (SHADOW-only).

    Verified on 94d 10m MOEX ISS vs OKX USDT-SWAP (``BTCUSDF``, ``ETHUSDF``, ``SOLUSDF``;
    lag-0 corr 0.70–0.91, 2h cooldown, weekday 07:10–23:30 MSK, ``min_abs_dev_bps=18.0``):
    - Long  (``z <= -2.5``): 60m OOS +33.5 bps (WR 63.6%, PF 2.52), 120m OOS +48.3 bps (WF3 3/3 +).
    - Short (``z >= +2.5``): 60m OOS +26.0 bps (WR 68.4%, PF 2.28), 120m OOS +29.5 bps (WF3 3/3 +).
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

    msk = now_utc + timedelta(hours=3)
    if msk.weekday() >= 5:
        return None
    hm_msk = msk.hour * 60 + msk.minute
    if not (7 * 60 + 10 <= hm_msk <= 23 * 60 + 30):
        return None

    basis_bps = math.log(moex_price / okx_price) * 10_000.0
    if not math.isfinite(basis_bps) or abs(basis_bps) > max_abs_bps:
        return None
    dev_bps = basis_bps - baseline.mean_bps
    z_val = dev_bps / baseline.std_bps
    if abs(z_val) < min_abs_z or abs(dev_bps) < min_abs_dev_bps:
        return None

    ticker = local_ticker.strip().upper().split("_", maxsplit=1)[0]
    conf = round(min(0.95, 0.50 + 0.10 * min(abs(z_val), 4.5)), 4)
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
                f"Z={z_val:+.2f}, откл. {dev_bps:+.0f} б.п.) — дисконт, возврат вверх"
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
            f"Z={z_val:+.2f}, откл. {dev_bps:+.0f} б.п.) — премия, возврат вниз"
        ),
    )

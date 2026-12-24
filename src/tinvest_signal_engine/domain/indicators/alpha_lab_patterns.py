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
        "ml_meta_vwap_fade_short",
    }
)

# Minimum number of 10m bars required so all causal features match training lookbacks.
ALPHA_LAB_MIN_BARS_10M = 43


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

# Iteration 1 frozen model #2 (complementary short exhaustion model, l2=12, p>=0.50;
# Train IMOEX +12.83%: n=23, 120m net=+2.59 bps, PF=1.09, days=16;
# OOS IMOEX -11.44%: n=13, 30m +1.45 bps (WR 53.8%), 60m +13.00 bps (WR 61.5%, PF 2.64),
# 120m +14.94 bps (WR 76.9%, PF 1.72, DAY 0.32)).
ML_META_VWAP_FADE_SHORT_MODEL = FrozenLogisticModel(
    feature_names=(
        "signed_vwap_dist_bps",
        "signed_ret_30m_bps",
        "signed_ret_120m_bps",
        "signed_ibs_centered",
        "log_vol_ratio",
        "ker_12",
        "signed_skew_18",
        "rel_range_atr",
    ),
    means=(
        -85.543003,
        -47.867895,
        -95.274287,
        0.222448,
        0.911756,
        0.424611,
        -0.342852,
        1.478236,
    ),
    stds=(
        30.197874,
        46.848724,
        68.723132,
        0.280167,
        0.611691,
        0.207677,
        0.832918,
        1.153508,
    ),
    weights=(
        -0.029647,
        -0.146128,
        0.106284,
        -0.034046,
        -0.119624,
        0.013094,
        -0.015169,
        -0.024557,
    ),
    intercept=-0.300507,
    prob_threshold=0.50,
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

    # 2. ML Meta-Model #2: Exhausted Low-Volume Rally Fade (Short, 10:00-18:10 MSK)
    # Matches trainer sign convention (sign = -1.0) in scripts/alpha_pattern_lab_runner.py.
    feats_short = (
        -vd,
        -r3,
        -r12,
        -(0.5 - ibs),
        log_vr,
        ker_12,
        -sk_18,
        clamped_rel_rng,
    )
    prob_short = ML_META_VWAP_FADE_SHORT_MODEL.predict_proba(feats_short)
    if prob_short >= ML_META_VWAP_FADE_SHORT_MODEL.prob_threshold:
        detections.append(
            AlphaLabDetection(
                signal_type="ml_meta_vwap_fade_short",
                ticker=ticker,
                direction="short",
                entry_price=cur.close,
                target_price=round(cur.close * 0.994, 6),
                stop_price=round(cur.close * 1.005, 6),
                confidence_score=round(prob_short, 4),
                reason_ru=(
                    f"ML-модель (p={prob_short:.2f}): выдыхание роста +{vd:.0f} б.п. над VWAP "
                    f"(объём x{vol_ratio:.1f}, 30м {r3:+.0f} / 2ч {r12:+.0f} б.п.)"
                ),
            )
        )

    return detections

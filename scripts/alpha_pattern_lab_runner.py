"""Reusable walk-forward historical backtest & ML trainer for Alpha Pattern Lab.

Operates on cached MOEX ISS 10m (112d+) and ClickHouse 5m (35d+) OHLCV bars stored
outside git in ``~/.gemini/config/sidecars/alpha-pattern-lab/cache/``.
"""

from __future__ import annotations

import argparse
import gzip
import json
import math
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np

from tinvest_signal_engine.domain.shadow_evaluation import ShadowCostModel

DEFAULT_CACHE_DIR = Path("/Users/d.irinyakov/.gemini/config/sidecars/alpha-pattern-lab/cache")
DEFAULT_LEDGER_DIR = Path("/Users/d.irinyakov/.gemini/config/sidecars/alpha-pattern-lab")
COST_MODEL = ShadowCostModel()

# Hard OOS promotion gates (matches alpha_research_ledger.md)
GATE_MIN_N_TEST = 12
GATE_MIN_N_TOTAL = 25
GATE_MIN_ACTIVE_DAYS = 8
GATE_MIN_OOS_NET_AVG_BPS = 12.0
GATE_MIN_OOS_WIN_RATE_PCT = 52.0
GATE_MIN_OOS_PF = 1.30
GATE_MAX_SINGLE_DAY_SHARE = 0.55
GATE_MAX_ENTRY_SPREAD_BPS = 15.0


@dataclass(frozen=True, slots=True)
class Bar:
    ts: datetime
    ts_str: str
    day_msk: str
    hm_msk: int
    weekday_msk: int
    o: float
    h: float
    low: float
    c: float
    v: float
    spread_bps: float | None = None


@dataclass(frozen=True, slots=True)
class CandidateEvent:
    signal_type: str
    instrument_id: str
    ts: datetime
    day_msk: str
    is_long: bool
    is_futures: bool
    entry_price: float
    spread_bps: float | None
    ret_by_h: dict[int, float]  # horizon_minutes -> gross directional return bps
    features: tuple[float, ...] = ()


@dataclass(frozen=True, slots=True)
class FoldStats:
    n: int
    active_days: int
    gross_avg_bps: float
    net_avg_bps: float
    avg_cost_bps: float
    net_win_rate_pct: float
    profit_factor: float
    max_single_day_share: float
    sharpe_per_trade: float


@dataclass(frozen=True, slots=True)
class HypothesisReport:
    signal_type: str
    track: str
    dataset: str
    horizon_minutes: int
    train: FoldStats
    test: FoldStats
    passed_gate: bool
    reject_reasons: list[str]
    model_params: dict[str, Any] | None = None


def _parse_bars(raw_bars: list[list[Any]], *, source_is_msk: bool = False, bar_minutes: int = 5) -> list[Bar]:
    parsed: list[Bar] = []
    for row in raw_bars:
        ts_raw = str(row[0]).replace(" ", "T")
        dt = datetime.fromisoformat(ts_raw)
        if dt.tzinfo is None:
            if source_is_msk:
                # MOEX ISS begin timestamps are naive Europe/Moscow local time (UTC+3).
                dt = dt - timedelta(hours=3)
            dt = dt.replace(tzinfo=UTC)
        else:
            dt = dt.astimezone(UTC)
        # Shift bar begin -> bar close for strict causal availability.
        dt = dt + timedelta(minutes=bar_minutes)
        o_px, h_px, l_px, c_px, vol = (
            float(row[1]),
            float(row[2]),
            float(row[3]),
            float(row[4]),
            float(row[5]),
        )
        if min(o_px, h_px, l_px, c_px) <= 0:
            continue
        sp = float(row[6]) if len(row) > 6 and row[6] is not None else None
        if sp is not None and (math.isnan(sp) or sp < 0):
            sp = None
        msk = dt + timedelta(hours=3)
        parsed.append(
            Bar(
                ts=dt,
                ts_str=dt.strftime("%Y-%m-%d %H:%M:%S"),
                day_msk=msk.strftime("%Y-%m-%d"),
                hm_msk=msk.hour * 60 + msk.minute,
                weekday_msk=msk.weekday(),
                o=o_px,
                h=max(h_px, o_px, c_px),
                low=min(l_px, o_px, c_px),
                c=c_px,
                v=max(vol, 0.0),
                spread_bps=sp,
            )
        )
    parsed.sort(key=lambda b: b.ts)
    return parsed


def load_dataset(path: Path) -> tuple[dict[str, list[Bar]], int]:
    """Load gzipped bar cache and return (bars_by_inst, bar_minutes)."""
    with gzip.open(path, "rb") as fh:
        data = json.loads(fh.read())
    src = str(data.get("source") or "")
    bar_minutes = 10 if "10m" in src else 5
    source_is_msk = "moex_iss" in src
    out: dict[str, list[Bar]] = {}
    for inst, rows in (data.get("bars") or {}).items():
        if inst == "IMOEX_SNDX":
            continue
        bars = _parse_bars(rows, source_is_msk=source_is_msk, bar_minutes=bar_minutes)
        if len(bars) >= 120:
            out[str(inst).upper()] = bars
    return out, bar_minutes


def _cost_bps(ev: CandidateEvent) -> float:
    return COST_MODEL.round_trip_cost_bps(
        is_futures=ev.is_futures,
        observed_spread_bps=ev.spread_bps,
    )


def _compute_stats(events: list[CandidateEvent], horizon: int) -> FoldStats:
    vals = [
        (ev.ret_by_h[horizon], _cost_bps(ev), ev.day_msk)
        for ev in events
        if horizon in ev.ret_by_h
    ]
    n = len(vals)
    if n == 0:
        return FoldStats(0, 0, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.0)
    gross = np.array([v[0] for v in vals], dtype=np.float64)
    costs = np.array([v[1] for v in vals], dtype=np.float64)
    net = gross - costs
    wins = float(np.sum(net > 0))
    pos_sum = float(np.sum(net[net > 0]))
    neg_sum = float(np.abs(np.sum(net[net < 0])))
    pf = (pos_sum / neg_sum) if neg_sum > 1e-9 else (9.99 if pos_sum > 0 else 0.0)
    pnl_day: dict[str, float] = defaultdict(float)
    for (_, _, d), nv in zip(vals, net.tolist(), strict=False):
        pnl_day[d] += nv
    total_pos_day = sum(v for v in pnl_day.values() if v > 0)
    max_pos_day = max((v for v in pnl_day.values() if v > 0), default=0.0)
    max_share = (max_pos_day / total_pos_day) if total_pos_day > 0 else 1.0
    std = float(np.std(net, ddof=1)) if n > 1 else 0.0
    sharpe = float(np.mean(net) / std) if std > 1e-9 else 0.0
    return FoldStats(
        n=n,
        active_days=len(pnl_day),
        gross_avg_bps=round(float(np.mean(gross)), 2),
        net_avg_bps=round(float(np.mean(net)), 2),
        avg_cost_bps=round(float(np.mean(costs)), 2),
        net_win_rate_pct=round((wins / n) * 100.0, 1),
        profit_factor=round(min(pf, 9.99), 2),
        max_single_day_share=round(max_share, 2),
        sharpe_per_trade=round(sharpe, 3),
    )


def _check_gate(train: FoldStats, test: FoldStats) -> tuple[bool, list[str]]:
    reasons: list[str] = []
    if test.n < GATE_MIN_N_TEST:
        reasons.append(f"n_test={test.n}<{GATE_MIN_N_TEST}")
    if train.n + test.n < GATE_MIN_N_TOTAL:
        reasons.append(f"n_total={train.n + test.n}<{GATE_MIN_N_TOTAL}")
    if train.active_days + test.active_days < GATE_MIN_ACTIVE_DAYS:
        reasons.append(f"days={train.active_days + test.active_days}<{GATE_MIN_ACTIVE_DAYS}")
    if train.net_avg_bps <= 0.0:
        reasons.append(f"train_net={train.net_avg_bps:+.1f}<=0")
    if test.net_avg_bps < GATE_MIN_OOS_NET_AVG_BPS:
        reasons.append(f"oos_net={test.net_avg_bps:+.1f}<{GATE_MIN_OOS_NET_AVG_BPS:.1f}")
    if test.net_win_rate_pct < GATE_MIN_OOS_WIN_RATE_PCT:
        reasons.append(f"oos_wr={test.net_win_rate_pct:.1f}%<{GATE_MIN_OOS_WIN_RATE_PCT:.1f}%")
    if test.profit_factor < GATE_MIN_OOS_PF:
        reasons.append(f"oos_pf={test.profit_factor:.2f}<{GATE_MIN_OOS_PF:.2f}")
    if test.active_days >= 4 and test.max_single_day_share > GATE_MAX_SINGLE_DAY_SHARE:
        reasons.append(f"oos_day_share={test.max_single_day_share:.2f}>{GATE_MAX_SINGLE_DAY_SHARE:.2f}")
    return (len(reasons) == 0), reasons


def _fit_l2_logistic(
    x_raw: np.ndarray,
    y: np.ndarray,
    *,
    l2_reg: float = 5.0,
    max_iter: int = 25,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, float]:
    """Fit standardized L2-regularized logistic regression via IRLS (Newton-Raphson)."""
    means = np.mean(x_raw, axis=0)
    stds = np.std(x_raw, axis=0)
    stds = np.where(stds < 1e-8, 1.0, stds)
    x = np.clip((x_raw - means) / stds, -5.0, 5.0)
    n, d = x.shape
    w = np.zeros(d, dtype=np.float64)
    p_base = float(np.clip(np.mean(y), 0.05, 0.95))
    b = math.log(p_base / (1.0 - p_base))
    reg_mat = np.eye(d + 1, dtype=np.float64) * l2_reg
    reg_mat[d, d] = 1e-6  # do not shrink intercept

    xb = np.column_stack([x, np.ones(n, dtype=np.float64)])
    theta = np.concatenate([w, np.array([b])])
    for _ in range(max_iter):
        z = np.clip(xb @ theta, -30.0, 30.0)
        p = 1.0 / (1.0 + np.exp(-z))
        grad = xb.T @ (p - y) + reg_mat @ theta
        weights = np.clip(p * (1.0 - p), 1e-6, 0.25)
        hess = (xb * weights[:, None]).T @ xb + reg_mat
        try:
            step = np.linalg.solve(hess, grad)
        except np.linalg.LinAlgError:
            break
        theta -= step
        if float(np.max(np.abs(step))) < 1e-6:
            break
    return means, stds, theta[:d], float(theta[d])


def _predict_l2_logistic(
    x_raw: np.ndarray,
    means: np.ndarray,
    stds: np.ndarray,
    weights: np.ndarray,
    intercept: float,
) -> np.ndarray:
    x = np.clip((x_raw - means) / stds, -5.0, 5.0)
    z = np.clip(x @ weights + intercept, -30.0, 30.0)
    return 1.0 / (1.0 + np.exp(-z))


def _ret_map(bars: list[Bar], idx: int, *, is_long: bool, bar_minutes: int) -> dict[int, float]:
    out: dict[int, float] = {}
    ep = bars[idx].c
    sign = 1.0 if is_long else -1.0
    for h_min in (30, 60, 120):
        step = max(1, h_min // bar_minutes)
        j = idx + step
        if j < len(bars) and bars[j].day_msk == bars[idx].day_msk:
            out[h_min] = ((bars[j].c - ep) / ep) * 10_000.0 * sign
    return out


def _skewness(vals: np.ndarray) -> float:
    if len(vals) < 6:
        return 0.0
    m = float(np.mean(vals))
    s = float(np.std(vals))
    if s < 1e-9:
        return 0.0
    return float(np.mean(((vals - m) / s) ** 3))


def extract_iteration1_events(
    bars_by_inst: dict[str, list[Bar]],
    bar_minutes: int,
) -> tuple[dict[str, list[CandidateEvent]], list[CandidateEvent]]:
    """Extract causal candidate events for Iteration 1 (Tracks ①, ②, ④) + ML pool (Track ⑤)."""
    events: dict[str, list[CandidateEvent]] = defaultdict(list)
    ml_pool: list[CandidateEvent] = []
    lb_30m = max(1, 30 // bar_minutes)
    lb_60m = max(1, 60 // bar_minutes)
    lb_120m = max(1, 120 // bar_minutes)
    cooldown_bars = max(4, 60 // bar_minutes)

    for inst, bars in bars_by_inst.items():
        if inst.endswith("_SPBDMFUT"):
            continue  # handled separately if present with main session filters
        is_fut = inst.endswith("_SPBFUT")
        n = len(bars)
        closes = np.array([b.c for b in bars], dtype=np.float64)
        highs = np.array([b.h for b in bars], dtype=np.float64)
        lows = np.array([b.low for b in bars], dtype=np.float64)
        opens = np.array([b.o for b in bars], dtype=np.float64)
        vols = np.array([b.v for b in bars], dtype=np.float64)
        ranges = highs - lows
        prev_c = np.roll(closes, 1)
        prev_c[0] = opens[0]
        tr = np.maximum(ranges, np.maximum(np.abs(highs - prev_c), np.abs(lows - prev_c)))
        rets = np.where(prev_c > 0, (closes - prev_c) / prev_c, 0.0)

        # Daily session anchors
        cur_day = ""
        cum_pv = 0.0
        cum_v = 0.0
        open_10_px = 0.0
        open_1030_px = 0.0
        prev_main_close = 0.0
        last_main_c = 0.0
        last_fired: dict[str, int] = defaultdict(lambda: -1000)

        for i in range(max(24, lb_120m + 4), n - lb_120m):
            b = bars[i]
            if b.weekday_msk >= 5:
                continue
            if b.day_msk != cur_day:
                if last_main_c > 0:
                    prev_main_close = last_main_c
                cur_day = b.day_msk
                cum_pv = 0.0
                cum_v = 0.0
                open_10_px = 0.0
                open_1030_px = 0.0
            if 10 * 60 <= b.hm_msk <= 18 * 60 + 45:
                w = max(b.v, 1.0)
                cum_pv += b.c * w
                cum_v += w
                last_main_c = b.c
                if open_10_px <= 0 and b.hm_msk <= 10 * 60 + 15:
                    open_10_px = b.o
                if open_1030_px <= 0 and 10 * 60 + 25 <= b.hm_msk <= 10 * 60 + 40:
                    open_1030_px = b.c

            # Main MOEX session liquidity filter
            if not (10 * 60 <= b.hm_msk <= 18 * 60 + 10):
                continue
            if b.spread_bps is not None and b.spread_bps > GATE_MAX_ENTRY_SPREAD_BPS:
                continue

            vwap = (cum_pv / cum_v) if cum_v > 0 else b.c
            vwap_dist_bps = ((b.c - vwap) / vwap) * 10_000.0 if vwap > 0 else 0.0
            rng = ranges[i]
            ibs = ((b.c - b.low) / rng) if rng > 1e-12 else 0.5
            atr_18 = float(np.mean(tr[i - 18 : i]))
            rel_rng = (rng / atr_18) if atr_18 > 1e-12 else 1.0
            vol_base = float(np.mean(vols[i - 18 : i]))
            vol_ratio = (b.v / vol_base) if vol_base > 1e-12 else 1.0
            ret_3b_bps = ((b.c - closes[i - lb_30m]) / closes[i - lb_30m]) * 10_000.0
            ret_12b_bps = ((b.c - closes[i - lb_120m]) / closes[i - lb_120m]) * 10_000.0
            abs_path = float(np.sum(np.abs(np.diff(closes[i - 12 : i + 1]))))
            ker_12 = (abs(b.c - closes[i - 12]) / abs_path) if abs_path > 1e-12 else 0.0
            skew_18 = _skewness(rets[i - 18 : i])

            def _emit(
                st: str,
                *,
                is_long: bool,
                _idx: int = i,
                _bar: Bar = b,
                _bars: list[Bar] = bars,
                _inst: str = inst,
                _is_fut: bool = is_fut,
                _lf: dict[str, int] = last_fired,
            ) -> None:
                if _idx - _lf[st] < cooldown_bars:
                    return
                rmap = _ret_map(_bars, _idx, is_long=is_long, bar_minutes=bar_minutes)
                if not rmap:
                    return
                _lf[st] = _idx
                events[st].append(
                    CandidateEvent(
                        signal_type=st,
                        instrument_id=_inst,
                        ts=_bar.ts,
                        day_msk=_bar.day_msk,
                        is_long=is_long,
                        is_futures=_is_fut,
                        entry_price=_bar.c,
                        spread_bps=_bar.spread_bps,
                        ret_by_h=rmap,
                    )
                )

            # 1. Gao et al. (2018) intraday momentum (first half-hour predicts late session)
            if (
                17 * 60 <= b.hm_msk <= 17 * 60 + 20
                and prev_main_close > 0
                and open_1030_px > 0
                and b.day_msk not in {ev.day_msk for ev in events["gao_intraday_momentum_long"][-3:] if ev.instrument_id == inst}
            ):
                r_open_bps = ((open_1030_px - prev_main_close) / prev_main_close) * 10_000.0
                if abs(r_open_bps) >= 60.0:
                    st_g = "gao_intraday_momentum_long" if r_open_bps > 0 else "gao_intraday_momentum_short"
                    _emit(st_g, is_long=r_open_bps > 0)

            # 2. IBS Climax Exhaustion (volume climax + stretched vs VWAP + extreme close)
            if vol_ratio >= 2.0 and rel_rng >= 1.4:
                if ibs <= 0.12 and vwap_dist_bps <= -75.0:
                    _emit("ibs_climax_exhaustion_long", is_long=True)
                elif ibs >= 0.88 and vwap_dist_bps >= 75.0:
                    _emit("ibs_climax_exhaustion_short", is_long=False)

            # 3. Kaufman ER Compression Breakout (low chop prior + vol contraction -> surge breakout)
            atr_6 = float(np.mean(tr[i - 7 : i - 1]))
            prior_abs_path = float(np.sum(np.abs(np.diff(closes[i - 13 : i]))))
            prior_ker = (abs(closes[i - 1] - closes[i - 13]) / prior_abs_path) if prior_abs_path > 1e-12 else 0.0
            if prior_ker <= 0.25 and atr_18 > 0 and (atr_6 / atr_18) <= 0.80 and vol_ratio >= 1.6:
                p_hi = float(np.max(highs[i - 13 : i]))
                p_lo = float(np.min(lows[i - 13 : i]))
                if b.c > p_hi and ibs >= 0.70:
                    _emit("ker_compression_breakout_long", is_long=True)
                elif b.c < p_lo and ibs <= 0.30:
                    _emit("ker_compression_breakout_short", is_long=False)

            # 4. Realized Skewness Exhaustion Reversal
            if skew_18 <= -1.2 and ibs >= 0.65 and b.c > b.o and vwap_dist_bps <= -45.0:
                _emit("realized_skew_reversal_long", is_long=True)
            elif skew_18 >= 1.2 and ibs <= 0.35 and b.c < b.o and vwap_dist_bps >= 45.0:
                _emit("realized_skew_reversal_short", is_long=False)

            # 5. NR7 Intraday Expansion Breakout aligned with VWAP
            prev_ranges = ranges[i - 7 : i]
            if prev_ranges[-1] <= float(np.min(prev_ranges)) and prev_ranges[-1] > 0:
                nr_hi = float(highs[i - 1])
                nr_lo = float(lows[i - 1])
                if b.c > nr_hi and b.c > vwap and ibs >= 0.65 and vol_ratio >= 1.3:
                    _emit("nr7_expansion_breakout_long", is_long=True)
                elif b.c < nr_lo and b.c < vwap and ibs <= 0.35 and vol_ratio >= 1.3:
                    _emit("nr7_expansion_breakout_short", is_long=False)

            # 6. Midday / Afternoon Extension Reversion pool for ML Meta-Model (Track ⑤)
            if abs(vwap_dist_bps) >= 60.0 and i - last_fired["ml_pool"] >= lb_60m:
                is_fade_long = vwap_dist_bps < 0.0
                rmap = _ret_map(bars, i, is_long=is_fade_long, bar_minutes=bar_minutes)
                if 60 in rmap:
                    last_fired["ml_pool"] = i
                    sign = 1.0 if is_fade_long else -1.0
                    feats = (
                        vwap_dist_bps * sign,
                        ret_3b_bps * sign,
                        ret_12b_bps * sign,
                        (0.5 - ibs) * sign,
                        math.log1p(max(vol_ratio, 0.0)),
                        ker_12,
                        skew_18 * sign,
                        min(rel_rng, 5.0),
                    )
                    ml_pool.append(
                        CandidateEvent(
                            signal_type="ml_meta_vwap_fade_long" if is_fade_long else "ml_meta_vwap_fade_short",
                            instrument_id=inst,
                            ts=b.ts,
                            day_msk=b.day_msk,
                            is_long=is_fade_long,
                            is_futures=is_fut,
                            entry_price=b.c,
                            spread_bps=b.spread_bps,
                            ret_by_h=rmap,
                            features=feats,
                        )
                    )

            # 7. Institutional VWAP Accumulation Pause pool for ML Momentum Long (Track ⑤)
            lb_240m = max(1, 240 // bar_minutes)
            if (
                i >= lb_240m
                and 10 * 60 + 10 <= b.hm_msk <= 16 * 60 + 30
                and vwap_dist_bps >= 60.0
                and i - last_fired["ml_mom_long"] >= lb_60m
            ):
                rmap_mom = _ret_map(bars, i, is_long=True, bar_minutes=bar_minutes)
                if 120 in rmap_mom:
                    last_fired["ml_mom_long"] = i
                    ret_24b_bps = ((b.c - closes[i - lb_240m]) / closes[i - lb_240m]) * 10_000.0
                    feats_mom = (
                        vwap_dist_bps,
                        ret_3b_bps,
                        ret_12b_bps,
                        ret_24b_bps,
                        ibs - 0.5,
                        math.log1p(max(vol_ratio, 0.0)),
                        ker_12,
                        skew_18,
                        min(rel_rng, 5.0),
                    )
                    ml_pool.append(
                        CandidateEvent(
                            signal_type="ml_vwap_momentum_long",
                            instrument_id=inst,
                            ts=b.ts,
                            day_msk=b.day_msk,
                            is_long=True,
                            is_futures=is_fut,
                            entry_price=b.c,
                            spread_bps=b.spread_bps,
                            ret_by_h=rmap_mom,
                            features=feats_mom,
                        )
                    )

    return events, ml_pool


def evaluate_suite(cache_path: Path, dataset_name: str) -> list[HypothesisReport]:
    bars_by_inst, bar_minutes = load_dataset(cache_path)
    all_ts = sorted({b.ts for bars in bars_by_inst.values() for b in bars})
    if not all_ts:
        return []
    split_ts = all_ts[int(len(all_ts) * 0.60)]
    events, ml_pool = extract_iteration1_events(bars_by_inst, bar_minutes)

    track_map = {
        "gao_intraday_momentum": "②",
        "ibs_climax_exhaustion": "④",
        "ker_compression_breakout": "①",
        "realized_skew_reversal": "④",
        "nr7_expansion_breakout": "①",
    }

    reports: list[HypothesisReport] = []
    # Group side-specific + combined
    groups: dict[str, list[CandidateEvent]] = {}
    for st, evs in sorted(events.items()):
        groups[st] = evs
        base = st.rsplit("_", 1)[0]
        groups.setdefault(f"{base}__ALL", []).extend(evs)

    for st, evs in sorted(groups.items()):
        if st.endswith("__ALL"):
            continue
        base = st.rsplit("_", 1)[0]
        track = track_map.get(base, "①")
        tr_evs = [e for e in evs if e.ts < split_ts]
        te_evs = [e for e in evs if e.ts >= split_ts]
        # Pick best horizon strictly on TRAIN fold (no peeking on Test!)
        best_h = max(
            (30, 60, 120),
            key=lambda h: _compute_stats(tr_evs, h).net_avg_bps if _compute_stats(tr_evs, h).n >= 10 else -1e9,
        )
        tr_stats = _compute_stats(tr_evs, best_h)
        te_stats = _compute_stats(te_evs, best_h)
        passed, reasons = _check_gate(tr_stats, te_stats)
        reports.append(
            HypothesisReport(
                signal_type=st,
                track=track,
                dataset=dataset_name,
                horizon_minutes=best_h,
                train=tr_stats,
                test=te_stats,
                passed_gate=passed,
                reject_reasons=reasons,
            )
        )

    # Track ⑤: Walk-forward L2 Logistic Regression meta-model on VWAP extension fades
    if len(ml_pool) >= 60:
        for side_label, is_long_side in (("ml_meta_vwap_fade_long", True), ("ml_meta_vwap_fade_short", False)):
            side_evs = [e for e in ml_pool if e.signal_type == side_label and e.is_long == is_long_side]
            tr_pool = [e for e in side_evs if e.ts < split_ts]
            te_pool = [e for e in side_evs if e.ts >= split_ts]
            if len(tr_pool) < 40 or len(te_pool) < 20:
                continue
            horizon = 120 if any(120 in e.ret_by_h for e in tr_pool) else 60
            tr_h = [e for e in tr_pool if horizon in e.ret_by_h]
            te_h = [e for e in te_pool if horizon in e.ret_by_h]
            if len(tr_h) < 40 or len(te_h) < 20:
                continue
            x_tr = np.array([e.features for e in tr_h], dtype=np.float64)
            y_tr = np.array([1.0 if (e.ret_by_h[horizon] - _cost_bps(e)) > 0 else 0.0 for e in tr_h], dtype=np.float64)
            x_te = np.array([e.features for e in te_h], dtype=np.float64)
            means, stds, weights, intercept = _fit_l2_logistic(x_tr, y_tr, l2_reg=12.0)
            p_tr = _predict_l2_logistic(x_tr, means, stds, weights, intercept)
            p_te = _predict_l2_logistic(x_te, means, stds, weights, intercept)
            # Pick threshold strictly on train fold (highest net_avg with n>=20)
            best_thr = 0.55
            best_score = -1e9
            for thr in (0.45, 0.50, 0.55, 0.60, 0.65):
                sel_tr = [e for e, pv in zip(tr_h, p_tr.tolist(), strict=False) if pv >= thr]
                st_tr = _compute_stats(sel_tr, horizon)
                if st_tr.n >= 20 and st_tr.net_avg_bps > best_score:
                    best_score = st_tr.net_avg_bps
                    best_thr = thr
            sel_tr = [e for e, pv in zip(tr_h, p_tr.tolist(), strict=False) if pv >= best_thr]
            sel_te = [e for e, pv in zip(te_h, p_te.tolist(), strict=False) if pv >= best_thr]
            tr_stats = _compute_stats(sel_tr, horizon)
            te_stats = _compute_stats(sel_te, horizon)
            passed, reasons = _check_gate(tr_stats, te_stats)
            reports.append(
                HypothesisReport(
                    signal_type=side_label,
                    track="⑤",
                    dataset=dataset_name,
                    horizon_minutes=horizon,
                    train=tr_stats,
                    test=te_stats,
                    passed_gate=passed,
                    reject_reasons=reasons,
                    model_params={
                        "feature_names": [
                            "signed_vwap_dist_bps",
                            "signed_ret_30m_bps",
                            "signed_ret_120m_bps",
                            "signed_ibs_centered",
                            "log_vol_ratio",
                            "ker_12",
                            "signed_skew_18",
                            "rel_range_atr",
                        ],
                        "means": [round(float(v), 6) for v in means],
                        "stds": [round(float(v), 6) for v in stds],
                        "weights": [round(float(v), 6) for v in weights],
                        "intercept": round(float(intercept), 6),
                        "prob_threshold": best_thr,
                        "train_n": len(tr_h),
                    },
                )
            )
    return reports


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Alpha Pattern Lab walk-forward evaluator.")
    parser.add_argument(
        "--cache",
        default=str(DEFAULT_CACHE_DIR / "moex_iss_10m_112d.json.gz"),
        help="Path to gzipped historical bar cache.",
    )
    parser.add_argument("--name", default="moex_iss_10m_112d", help="Dataset label.")
    parser.add_argument("--json-out", default="", help="Optional output JSON report path.")
    args = parser.parse_args(argv)

    reports = evaluate_suite(Path(args.cache), args.name)
    payload = [asdict(r) for r in reports]
    if args.json_out:
        Path(args.json_out).write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print(f"=== Alpha Pattern Lab · {args.name} (60% Train / 40% OOS Test) ===")
    print(f"{'SIGNAL':34s} {'T':2s} {'H':>4s} | {'TR n':>4s} {'TR net':>7s} {'TR WR':>6s} | {'TE n':>4s} {'TE net':>7s} {'TE WR':>6s} {'TE PF':>5s} {'DAY':>4s} | VERDICT")
    for r in sorted(reports, key=lambda x: (not x.passed_gate, -x.test.net_avg_bps)):
        verdict = "PASS->SHADOW" if r.passed_gate else f"REJECT ({'; '.join(r.reject_reasons[:3])})"
        print(
            f"{r.signal_type:34s} {r.track:2s} {r.horizon_minutes:>3d}m | "
            f"{r.train.n:>4d} {r.train.net_avg_bps:>+6.1f}  {r.train.net_win_rate_pct:>5.1f}% | "
            f"{r.test.n:>4d} {r.test.net_avg_bps:>+6.1f}  {r.test.net_win_rate_pct:>5.1f}% {r.test.profit_factor:>5.2f} {r.test.max_single_day_share:>4.2f} | {verdict}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

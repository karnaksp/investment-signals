"""Phase 6 continuous self-evaluation: Shadow Lab audit, 14d pattern stats, and watchdog."""

from __future__ import annotations

import bisect
import contextlib
import json
import logging
import os
import re
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import median
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.adapters.news_hub import KEY_CLUSTERS_ZSET, RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.config import load_secret
from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
    ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS,
    ALPHA_LAB_SHADOW_SIGNAL_TYPES,
)
from tinvest_signal_engine.domain.indicators.cross_venue_arbitrage import (
    ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES,
)
from tinvest_signal_engine.domain.indicators.moex_relative_value import (
    DUAL_CLASS_PAIRS,
    ENERGY_FX_EXPORTER_PAIRS,
    GOLD_MINER_CATCHUP_PAIRS,
    SECTOR_LEADER_PAIRS,
    detect_dual_class_spread_dislocation,
    detect_energy_fx_exporter_catchup,
    detect_gold_miner_catchup,
    detect_sector_leader_follower_lag,
)
from tinvest_signal_engine.domain.indicators.moex_session_patterns import (
    detect_clearing_momentum_continuation,
    detect_clearing_trap_rebound,
    detect_evening_thin_dislocation,
    detect_morning_gap_continuation,
    detect_morning_open_gap_play,
)
from tinvest_signal_engine.domain.indicators.moex_wave2_patterns import (
    detect_multiday_dump_bounce,
    detect_oi_short_squeeze_fade,
    detect_orb_breakdown_trend_down,
    detect_prev_day_open_reversion,
    detect_vwap_trend_pullback_short,
)
from tinvest_signal_engine.domain.pattern_adaptation import (
    evaluate_pattern_dampening,
    is_directional_pattern_type,
    normalize_market_regime_bucket,
)
from tinvest_signal_engine.domain.shadow_calibration import (
    CLEARING_CAL,
    ENERGY_FX_CATCHUP_CAL,
    EVENING_DISLOCATION_CAL,
    FUTURES_BULL_TRAP_CAL,
    GOLD_MINER_CATCHUP_CAL,
    MORNING_GAP_CAL,
    MULTIDAY_DUMP_BOUNCE_CAL,
    OI_SQUEEZE_FADE_CAL,
    ORB_TREND_DOWN_CAL,
    PREV_DAY_OPEN_REV_CAL,
    SECTOR_LEAD_LAG_CAL,
    SHADOW_AUDIT_WINDOW_DAYS,
    TQBR_TRAP_CAL,
    VWAP_PULLBACK_SHORT_CAL,
    is_main_session_msk,
)
from tinvest_signal_engine.domain.shadow_evaluation import (
    ShadowCostModel,
    ShadowObservation,
    build_shadow_policy_state,
    classify_bar_regime,
    select_best_horizon_verdict,
    simulate_shadow_bar_path_bps,
)
from tinvest_signal_engine.services.market_pulse import build_redis_client

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

logger = logging.getLogger(__name__)

SHADOW_POLICY_STATE_PATH = Path(
    "/var/lib/investment-signals-pro/runtime-health/shadow-policy-state.json"
)
TOP10_TQBR_SHADOW: tuple[str, ...] = (
    "SBER_TQBR", "GAZP_TQBR", "LKOH_TQBR", "T_TQBR", "YDEX_TQBR",
    "PLZL_TQBR", "GMKN_TQBR", "ROSN_TQBR", "NVTK_TQBR", "VTBR_TQBR",
)
PERP_TO_SPOT_PAIRS: tuple[tuple[str, str], ...] = (
    ("USDRUBF_TQBR", "SIH7_SPBFUT"),
    ("CNYRUBF_TQBR", "CRH7_SPBFUT"),
    ("IMOEXF_TQBR", "MXH7_SPBFUT"),
    ("GLDRUBF_TQBR", "GDH7_SPBFUT"),
)


_SAFE_CH_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _safe_ch_db(name: str) -> str:
    """Validate ClickHouse database identifier before SQL interpolation."""
    if not _SAFE_CH_IDENT_RE.fullmatch(name):
        raise ValueError(f"Invalid ClickHouse database identifier: {name!r}")
    return name


def _safe_instrument_literal(inst: str) -> str:
    """Strip unsafe characters from an instrument_id SQL literal."""
    return re.sub(r"[^A-Za-z0-9._-]", "", str(inst or ""))


def _clickhouse_config() -> tuple[str, str, str, str]:
    ch_url = (os.getenv("CLICKHOUSE_HTTP_URL") or "http://clickhouse:8123").strip()
    ch_db = (os.getenv("CLICKHOUSE_DATABASE") or os.getenv("CLICKHOUSE_DB") or "signal_engine").strip()
    ch_user = (os.getenv("CLICKHOUSE_USERNAME") or os.getenv("CLICKHOUSE_USER") or "investment_signals").strip()
    ch_pass = (
        os.getenv("CLICKHOUSE_PASSWORD")
        or load_secret("CLICKHOUSE_PASSWORD", service_name="channel_performance")
        or ""
    ).strip()
    return ch_url, ch_db, ch_user, ch_pass


CH_QUERY_TIMEOUT_SECONDS = 30.0
CH_AUDIT_QUERY_TIMEOUT_SECONDS = 180.0


def _ch_query(sql: str, *, timeout: float = CH_QUERY_TIMEOUT_SECONDS) -> list[dict[str, Any]]:
    ch_url, ch_db, ch_user, ch_pass = _clickhouse_config()
    resp = httpx.post(
        ch_url.rstrip("/"),
        params={"database": ch_db},
        content=f"{sql} FORMAT JSONEachRow".encode(),
        auth=(ch_user, ch_pass),
        timeout=timeout,
        trust_env=False,
    )
    resp.raise_for_status()
    return [json.loads(line) for line in resp.text.splitlines() if line.strip()]


def _classify_bar_regime(dt_utc: datetime, prev_bars: list[dict[str, Any]]) -> str:
    """Classify 5m bar context into TREND | RANGE | THIN_SESSION | WEEKEND."""
    return classify_bar_regime(dt_utc, [float(b["c"] or 0.0) for b in prev_bars])


def merge_backtest_observations(
    rows: Sequence[Mapping[str, Any]],
    obs_by_horizon: Mapping[int, dict[str, list[ShadowObservation]]],
) -> int:
    """Merge persisted ClickHouse backtest observations into the 30/60/120 audit buckets."""
    merged = 0
    for row in rows:
        st = str(row.get("signal_type") or "")
        tk = str(row.get("ticker") or "")
        obs_at = str(row.get("observed_at") or "")
        if not st or not tk or len(obs_at) < 10:
            continue
        h_min = int(row.get("horizon_minutes") or 30)
        bucket = obs_by_horizon.get(h_min)
        if bucket is None:
            continue
        bucket.setdefault(st, []).append(
            ShadowObservation(
                signal_type=st,
                ticker=tk,
                day_utc=obs_at[:10],
                regime=str(row.get("regime") or "RANGE"),
                gross_return_bps=float(row.get("gross_return_bps") or 0.0),
                cost_bps=float(row.get("cost_bps") or 0.0),
                horizon_minutes=h_min,
            )
        )
        merged += 1
    return merged


def _persist_shadow_policy_state(policy: dict[str, object], rc: Any) -> None:
    if rc is not None:
        rc.set("shadow:policy:state", json.dumps(policy, ensure_ascii=False), ex=172_800)
    try:
        SHADOW_POLICY_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp = SHADOW_POLICY_STATE_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(policy, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(SHADOW_POLICY_STATE_PATH)
    except OSError as exc:
        logger.debug("Could not persist shadow policy file: %s", exc)


def run_shadow_promotion_audit(
    *,
    days: int = SHADOW_AUDIT_WINDOW_DAYS,
    persist: bool = True,
) -> dict[str, object]:
    """Evaluate shadow Russian-market patterns net of MOEX fees & real half-spreads."""
    _, ch_db, _, _ = _clickhouse_config()
    ch_db = _safe_ch_db(ch_db)
    cost_model = ShadowCostModel()
    since = (datetime.now(tz=UTC) - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    sql = f"""
    SELECT
        instrument_id,
        toStartOfFiveMinute(event_at) AS bar_at,
        argMin(px, event_at) AS o,
        max(px) AS h,
        min(px) AS l,
        argMax(px, event_at) AS c,
        avgIf(spread_bps, spread_bps >= 0 AND spread_bps <= 200) AS avg_spread_bps,
        count() AS v
    FROM (
        SELECT
            instrument_id,
            event_at,
            if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
               (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
               if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))) AS px,
            if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
               ((toFloat64(ask_price) - toFloat64(bid_price)) / ((toFloat64(bid_price) + toFloat64(ask_price)) / 2.0)) * 10000.0,
               -1.0) AS spread_bps
        FROM {ch_db}.market_reference_ticks
        WHERE event_at >= toDateTime('{since}')
    )
    WHERE px > 0
    GROUP BY instrument_id, bar_at
    ORDER BY instrument_id, bar_at
    """
    rows = _ch_query(sql, timeout=CH_AUDIT_QUERY_TIMEOUT_SECONDS)
    by_inst: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_inst_time: dict[str, dict[str, float]] = defaultdict(dict)
    by_inst_vol: dict[str, dict[str, float]] = defaultdict(dict)
    by_inst_spread: dict[str, dict[str, float]] = defaultdict(dict)
    # Real daily session anchors (MSK date key)
    prev_main_close: dict[str, dict[str, float]] = defaultdict(dict)
    morning_hi: dict[str, dict[str, float]] = defaultdict(dict)
    morning_lo: dict[str, dict[str, float]] = defaultdict(dict)
    main_vwap: dict[str, dict[str, float]] = defaultdict(dict)
    for row in rows:
        inst = str(row["instrument_id"]).upper()
        by_inst[inst].append(row)
        t_str = str(row["bar_at"])
        by_inst_time[inst][t_str] = float(row["c"])
        by_inst_vol[inst][t_str] = float(row["v"])
        sp = row.get("avg_spread_bps")
        if sp is not None:
            try:
                sp_f = float(sp)
                if sp_f >= 0:
                    by_inst_spread[inst][t_str] = sp_f
            except (TypeError, ValueError):
                pass
    del rows

    for inst, bars in by_inst.items():
        last_main_c: float | None = None
        cur_day: str | None = None
        s_px = 0.0
        s_w = 0.0
        for b in bars:
            dt = datetime.fromisoformat(str(b["bar_at"]).replace(" ", "T")).replace(tzinfo=UTC)
            msk = dt + timedelta(hours=3)
            d = msk.strftime("%Y-%m-%d")
            hm = msk.hour * 60 + msk.minute
            if d != cur_day:
                if cur_day is not None and s_w > 0:
                    main_vwap[inst][cur_day] = s_px / s_w
                cur_day = d
                if last_main_c is not None:
                    prev_main_close[inst][d] = last_main_c
                s_px = 0.0
                s_w = 0.0
            if msk.weekday() < 5 and 7 * 60 <= hm < 10 * 60:
                hi_val = float(b["h"])
                lo_val = float(b["l"])
                morning_hi[inst][d] = max(morning_hi[inst].get(d, 0.0), hi_val)
                if lo_val > 0:
                    morning_lo[inst][d] = min(morning_lo[inst].get(d, 1e18), lo_val)
            if msk.weekday() < 5 and 10 * 60 <= hm <= 18 * 60 + 45:
                w = max(float(b["v"]), 1.0)
                c_val = float(b["c"])
                s_px += c_val * w
                s_w += w
                last_main_c = c_val
        if cur_day is not None and s_w > 0:
            main_vwap[inst][cur_day] = s_px / s_w

    obs_by_type_30m: dict[str, list[ShadowObservation]] = defaultdict(list)
    obs_by_type_60m: dict[str, list[ShadowObservation]] = defaultdict(list)
    obs_by_type_120m: dict[str, list[ShadowObservation]] = defaultdict(list)
    default_max_entry_spread_bps = 15.0

    def _add_obs(
        sig_type: str,
        inst: str,
        dt: datetime,
        gross_bps: float,
        spread_bps: float | None,
        prev_bars: list[dict[str, Any]],
        *,
        horizon_minutes: int = 30,
        max_entry_spread_bps: float = default_max_entry_spread_bps,
    ) -> None:
        if spread_bps is not None and spread_bps > max_entry_spread_bps:
            return
        is_fut = inst.upper().endswith("_SPBFUT")
        cost = cost_model.round_trip_cost_bps(is_futures=is_fut, observed_spread_bps=spread_bps)
        if horizon_minutes == 120:
            bucket = obs_by_type_120m
        elif horizon_minutes == 60:
            bucket = obs_by_type_60m
        else:
            bucket = obs_by_type_30m
        bucket[sig_type].append(
            ShadowObservation(
                signal_type=sig_type,
                ticker=inst.split("_", maxsplit=1)[0],
                day_utc=dt.strftime("%Y-%m-%d"),
                regime=_classify_bar_regime(dt, prev_bars),
                gross_return_bps=gross_bps,
                cost_bps=cost,
                horizon_minutes=horizon_minutes,
            )
        )

    def _add_multi_horizon(
        sig_type: str,
        inst: str,
        dt: datetime,
        price: float,
        bars: list[dict[str, Any]],
        idx: int,
        sp_bps: float | None,
        prev_slice: list[dict[str, Any]],
        *,
        is_long: bool,
        max_entry_spread_bps: float,
        target_price: float | None = None,
        stop_price: float | None = None,
    ) -> None:
        for h_bars, h_min in ((6, 30), (12, 60), (24, 120)):
            if idx + h_bars >= len(bars):
                continue
            fwd_bars = [
                (float(b["h"]), float(b["l"]), float(b["c"]))
                for b in bars[idx + 1 : idx + h_bars + 1]
                if float(b["c"]) > 0
            ]
            if not fwd_bars:
                continue
            signed = simulate_shadow_bar_path_bps(
                entry_price=price,
                is_long=is_long,
                forward_bars=fwd_bars,
                target_price=target_price,
                stop_price=stop_price,
            )
            _add_obs(
                sig_type,
                inst,
                dt,
                signed,
                sp_bps,
                prev_slice,
                horizon_minutes=h_min,
                max_entry_spread_bps=max_entry_spread_bps,
            )

    # 1. MOEX session patterns using real prev_main_close, morning_hi/lo, main_vwap & dedup
    for inst, bars in by_inst.items():
        if len(bars) < 20:
            continue
        is_eq = inst.endswith("_TQBR")
        fired_morning_rev: set[str] = set()
        fired_morning_cont: set[str] = set()
        fired_evening: set[str] = set()
        fired_clearing_trap: set[tuple[str, str]] = set()
        fired_clearing_mom: set[tuple[str, str]] = set()
        for i in range(12, len(bars) - 6):
            cur = bars[i]
            price = float(cur["c"])
            if price <= 0:
                continue
            dt = datetime.fromisoformat(str(cur["bar_at"]).replace(" ", "T")).replace(tzinfo=UTC)
            msk = dt + timedelta(hours=3)
            if msk.weekday() >= 5:
                continue
            msk_day = msk.strftime("%Y-%m-%d")
            hm = msk.hour * 60 + msk.minute
            sp_bps = by_inst_spread.get(inst, {}).get(str(cur["bar_at"]))
            prev_slice = bars[i - 6 : i]

            # Morning open gap patterns (1 entry/instrument/morning, real prev_main_close)
            if 10 * 60 <= hm <= 10 * 60 + 35:
                pmc = prev_main_close.get(inst, {}).get(msk_day)
                if pmc and pmc > 0:
                    m_hi = morning_hi.get(inst, {}).get(msk_day, 0.0)
                    m_lo = morning_lo.get(inst, {}).get(msk_day, 0.0)
                    if m_lo > 1e17:
                        m_lo = 0.0
                    # Check both upward (morning_hi) and downward (morning_lo) gaps cleanly
                    m_anchors = [x for x in (m_hi, m_lo) if x > 0]
                    if m_anchors and msk_day not in fired_morning_rev:
                        for m_px in m_anchors:
                            sig = detect_morning_open_gap_play(
                                ticker=inst,
                                at=dt,
                                prev_main_close=pmc,
                                morning_price=m_px,
                                open_price=price,
                                min_gap_bps=MORNING_GAP_CAL.min_gap_bps,
                                min_reversal_fraction=MORNING_GAP_CAL.min_reversal_fraction,
                            )
                            if sig is not None:
                                fired_morning_rev.add(msk_day)
                                _add_multi_horizon(
                                    sig.signal_type, inst, dt, price, bars, i, sp_bps, prev_slice,
                                    is_long=sig.signal_type.endswith("_long"),
                                    max_entry_spread_bps=MORNING_GAP_CAL.max_entry_spread_bps,
                                )
                                break
                    if m_anchors and msk_day not in fired_morning_cont:
                        for m_px in m_anchors:
                            sig = detect_morning_gap_continuation(
                                ticker=inst,
                                at=dt,
                                prev_main_close=pmc,
                                morning_price=m_px,
                                open_price=price,
                                min_gap_bps=MORNING_GAP_CAL.min_gap_bps,
                            )
                            if sig is not None:
                                fired_morning_cont.add(msk_day)
                                _add_multi_horizon(
                                    sig.signal_type, inst, dt, price, bars, i, sp_bps, prev_slice,
                                    is_long=sig.signal_type.endswith("_long"),
                                    max_entry_spread_bps=MORNING_GAP_CAL.max_entry_spread_bps,
                                )
                                break

            # Evening thin dislocation (equities only, real main VWAP, 1 entry/evening)
            if (
                (not EVENING_DISLOCATION_CAL.equities_only or is_eq)
                and msk_day not in fired_evening
                and 19 * 60 + 10 <= hm <= 23 * 60
            ):
                vwap = main_vwap.get(inst, {}).get(msk_day)
                if vwap and vwap > 0:
                    sig = detect_evening_thin_dislocation(
                        ticker=inst,
                        at=dt,
                        main_session_vwap=vwap,
                        current_price=price,
                        min_dislocation_bps=EVENING_DISLOCATION_CAL.min_dislocation_bps,
                    )
                    if sig is not None:
                        fired_evening.add(msk_day)
                        _add_multi_horizon(
                            sig.signal_type, inst, dt, price, bars, i, sp_bps, prev_slice,
                            is_long=sig.signal_type.endswith("_long"),
                            max_entry_spread_bps=EVENING_DISLOCATION_CAL.max_entry_spread_bps,
                            target_price=getattr(sig, "target_price", None),
                            stop_price=getattr(sig, "invalidation_price", None),
                        )

            # Clearing patterns (1 entry/instrument/clearing window)
            clr_win = "day" if (13 * 60 + 50 <= hm <= 14 * 60 + 20) else ("eve" if (18 * 60 + 40 <= hm <= 19 * 60 + 20) else None)
            if clr_win is not None:
                clr_key = (msk_day, clr_win)
                pre_px = float(bars[i - 3]["c"])
                if clr_key not in fired_clearing_trap:
                    sw_ext = float(cur["l"]) if price >= pre_px else float(cur["h"])
                    sig = detect_clearing_trap_rebound(
                        ticker=inst,
                        at=dt,
                        pre_clearing_price=pre_px,
                        sweep_extreme=sw_ext,
                        rebound_price=price,
                        min_sweep_bps=CLEARING_CAL.min_sweep_bps,
                    )
                    if sig is not None:
                        fired_clearing_trap.add(clr_key)
                        _add_multi_horizon(
                            sig.signal_type, inst, dt, price, bars, i, sp_bps, prev_slice,
                            is_long=sig.signal_type.endswith("_long"),
                            max_entry_spread_bps=CLEARING_CAL.max_entry_spread_bps,
                        )
                if clr_key not in fired_clearing_mom:
                    sig = detect_clearing_momentum_continuation(
                        ticker=inst,
                        at=dt,
                        pre_clearing_price=pre_px,
                        current_price=price,
                        bar_high=float(cur["h"]),
                        bar_low=float(cur["l"]),
                        min_move_bps=CLEARING_CAL.min_move_bps,
                    )
                    if sig is not None:
                        fired_clearing_mom.add(clr_key)
                        _add_multi_horizon(
                            sig.signal_type, inst, dt, price, bars, i, sp_bps, prev_slice,
                            is_long=sig.signal_type.endswith("_long"),
                            max_entry_spread_bps=CLEARING_CAL.max_entry_spread_bps,
                        )

    # 2. Dual-class ordinary/preferred spread dislocations (2 legs -> double cost)
    for common, pref in DUAL_CLASS_PAIRS:
        c_key = f"{common}_TQBR"
        p_key = f"{pref}_TQBR"
        c_map = by_inst_time.get(c_key) or {}
        p_map = by_inst_time.get(p_key) or {}
        times = sorted(set(c_map) & set(p_map))
        ratios = [c_map[t] / p_map[t] for t in times if p_map[t] > 0]
        if len(ratios) < 40:
            continue
        last_fired_idx = -10
        for idx in range(30, len(times) - 6):
            if idx - last_fired_idx < 12:
                continue
            sig = detect_dual_class_spread_dislocation(
                common_ticker=common,
                pref_ticker=pref,
                common_price=c_map[times[idx]],
                pref_price=p_map[times[idx]],
                ratio_history=ratios[max(0, idx - 60) : idx],
                z_threshold=2.1,
            )
            if sig is None:
                continue
            r_now = ratios[idx]
            if r_now <= 0:
                continue
            sp_c = by_inst_spread.get(c_key, {}).get(times[idx])
            sp_p = by_inst_spread.get(p_key, {}).get(times[idx])
            if (sp_c is not None and sp_c > 15.0) or (sp_p is not None and sp_p > 15.0):
                continue
            last_fired_idx = idx
            dt = datetime.fromisoformat(times[idx].replace(" ", "T")).replace(tzinfo=UTC)
            avg_sp = (sp_c or 4.0) + (sp_p or 4.0)
            cost = cost_model.round_trip_cost_bps(is_futures=False, observed_spread_bps=avg_sp) * 1.5
            for h_bars, h_min in ((6, 30), (12, 60), (24, 120)):
                if idx + h_bars >= len(times):
                    continue
                spread_ret_bps = ((ratios[idx + h_bars] - r_now) / r_now) * 10_000.0
                signed = -spread_ret_bps if sig.signal_type.endswith("_pref") else spread_ret_bps
                bucket = obs_by_type_120m if h_min == 120 else (obs_by_type_60m if h_min == 60 else obs_by_type_30m)
                bucket[sig.signal_type].append(
                    ShadowObservation(
                        signal_type=sig.signal_type,
                        ticker=f"{common}/{pref}",
                        day_utc=dt.strftime("%Y-%m-%d"),
                        regime=_classify_bar_regime(dt, []),
                        gross_return_bps=signed,
                        cost_bps=round(cost, 2),
                        horizon_minutes=h_min,
                    )
                )

    # 3. Sector leader-follower & calibrated gold-miner / energy-FX exporter catch-up
    for pairs, detector_fn, cal in (
        (SECTOR_LEADER_PAIRS, detect_sector_leader_follower_lag, SECTOR_LEAD_LAG_CAL),
        (GOLD_MINER_CATCHUP_PAIRS, detect_gold_miner_catchup, GOLD_MINER_CATCHUP_CAL),
        (ENERGY_FX_EXPORTER_PAIRS, detect_energy_fx_exporter_catchup, ENERGY_FX_CATCHUP_CAL),
    ):
        lb = cal.lookback_bars_5m
        cd = cal.cooldown_bars_5m
        for leader_key, follower_key in pairs:
            l_map = by_inst_time.get(leader_key) or {}
            f_map = by_inst_time.get(follower_key) or {}
            lv_map = by_inst_vol.get(leader_key) or {}
            times = sorted(set(l_map) & set(f_map))
            if len(times) < max(24, lb + 12):
                continue
            last_fired = -100
            for idx in range(max(12, lb), len(times) - 6):
                if idx - last_fired < cd:
                    continue
                t_prev, t_now = times[idx - lb], times[idx]
                dt = datetime.fromisoformat(t_now.replace(" ", "T")).replace(tzinfo=UTC)
                if cal.main_session_only and not is_main_session_msk(dt):
                    continue
                sp_f = by_inst_spread.get(follower_key, {}).get(t_now)
                if sp_f is not None and sp_f > cal.max_entry_spread_bps:
                    continue
                lp0, lp1 = l_map[t_prev], l_map[t_now]
                fp0, fp1 = f_map[t_prev], f_map[t_now]
                if lp0 <= 0 or fp0 <= 0 or fp1 <= 0:
                    continue
                l_move_bps = ((lp1 - lp0) / lp0) * 10_000.0
                f_move_bps = ((fp1 - fp0) / fp0) * 10_000.0
                prev_vols = [lv_map.get(times[j], 0.0) for j in range(idx - 12, idx)]
                avg_vol = sum(prev_vols) / len(prev_vols) if prev_vols else 0.0
                vol_ratio = (lv_map.get(t_now, 0.0) / avg_vol) if avg_vol > 0 else 1.0
                sig = detector_fn(
                    leader_ticker=leader_key,
                    follower_ticker=follower_key,
                    leader_move_bps=l_move_bps,
                    follower_move_bps=f_move_bps,
                    leader_volume_ratio=vol_ratio,
                    min_leader_move_bps=cal.min_leader_move_bps,
                    min_volume_ratio=cal.min_volume_ratio,
                    min_lag_bps=cal.min_lag_bps,
                )
                if sig is None:
                    continue
                last_fired = idx
                is_long = sig.signal_type.endswith("_long")
                for h_bars, h_min in ((6, 30), (12, 60), (24, 120)):
                    if idx + h_bars >= len(times):
                        continue
                    fp_fwd = f_map[times[idx + h_bars]]
                    if fp_fwd <= 0:
                        continue
                    f_ret = ((fp_fwd - fp1) / fp1) * 10_000.0
                    signed = f_ret if is_long else -f_ret
                    _add_obs(
                        sig.signal_type,
                        follower_key,
                        dt,
                        signed,
                        sp_f,
                        [],
                        horizon_minutes=h_min,
                        max_entry_spread_bps=cal.max_entry_spread_bps,
                    )

    # 4. Perpetual futures basis extremes (if data exists in ClickHouse)
    for perp_key, fut_key in PERP_TO_SPOT_PAIRS:
        p_map = by_inst_time.get(perp_key) or {}
        f_map = by_inst_time.get(fut_key) or {}
        times = sorted(set(p_map) & set(f_map))
        if len(times) < 40:
            continue
        basis_series = [((p_map[t] - f_map[t]) / f_map[t]) * 10_000.0 for t in times if f_map[t] > 0]
        last_idx = -10
        for idx in range(30, len(times) - 6):
            if idx - last_idx < 12:
                continue
            window = basis_series[idx - 30 : idx]
            mean_b = sum(window) / len(window)
            var_b = sum((x - mean_b) ** 2 for x in window) / len(window)
            std_b = var_b ** 0.5
            if std_b < 5.0:
                continue
            z_b = (basis_series[idx] - mean_b) / std_b
            if abs(z_b) < 2.5:
                continue
            last_idx = idx
            p_ret = ((p_map[times[idx + 6]] - p_map[times[idx]]) / p_map[times[idx]]) * 10_000.0
            sig_t = "perpetual_basis_extreme_short" if z_b > 0 else "perpetual_basis_extreme_long"
            signed = -p_ret if z_b > 0 else p_ret
            dt = datetime.fromisoformat(times[idx].replace(" ", "T")).replace(tzinfo=UTC)
            _add_obs(sig_t, perp_key, dt, signed, by_inst_spread.get(perp_key, {}).get(times[idx]), [])

    # 5. Calibrated 5m liquidity-trap detectors: top-10 TQBR equities & liquid SPBFUT futures
    trap_configs = [
        (inst_key, "tqbr", TQBR_TRAP_CAL)
        for inst_key in TOP10_TQBR_SHADOW
    ] + [
        (inst_key, "futures", FUTURES_BULL_TRAP_CAL)
        for inst_key in sorted(by_inst)
        if inst_key.endswith("_SPBFUT")
    ]
    for inst_key, prefix, t_cal in trap_configs:
        bars = by_inst.get(inst_key) or []
        lb = t_cal.lookback_bars
        cd = t_cal.cooldown_bars_5m
        if len(bars) < lb + 18:
            continue
        last_idx = -100
        for i in range(lb, len(bars) - 6):
            if i - last_idx < cd:
                continue
            cur = bars[i]
            dt = datetime.fromisoformat(str(cur["bar_at"]).replace(" ", "T")).replace(tzinfo=UTC)
            if t_cal.main_session_only and not is_main_session_msk(dt):
                continue
            sp_bps = by_inst_spread.get(inst_key, {}).get(str(cur["bar_at"]))
            if sp_bps is not None and sp_bps > t_cal.max_entry_spread_bps:
                continue
            prev_bars = bars[i - lb : i]
            avg_v = sum(float(b["v"]) for b in prev_bars) / lb
            if avg_v <= 0 or float(cur["v"]) / avg_v < t_cal.min_volume_ratio:
                continue
            o_px, h_px, l_px, c_px = float(cur["o"]), float(cur["h"]), float(cur["l"]), float(cur["c"])
            if min(o_px, h_px, l_px, c_px) <= 0:
                continue
            if ((h_px - l_px) / c_px) * 10_000.0 < t_cal.min_bar_range_bps:
                continue
            prev_hi = max(float(b["h"]) for b in prev_bars)
            prev_lo = min(float(b["l"]) for b in prev_bars)
            if h_px > prev_hi and c_px < prev_hi and (h_px - max(o_px, c_px)) > abs(c_px - o_px):
                last_idx = i
                _add_multi_horizon(
                    f"{prefix}_bull_trap_short", inst_key, dt, c_px, bars, i, sp_bps, prev_bars,
                    is_long=False, max_entry_spread_bps=t_cal.max_entry_spread_bps,
                )
            elif l_px < prev_lo and c_px > prev_lo and (min(o_px, c_px) - l_px) > abs(c_px - o_px):
                last_idx = i
                _add_multi_horizon(
                    f"{prefix}_bear_trap_long", inst_key, dt, c_px, bars, i, sp_bps, prev_bars,
                    is_long=True, max_entry_spread_bps=t_cal.max_entry_spread_bps,
                )

    # 6. Historical live shadow events (ClickHouse primary, Redis fallback only on error)
    from tinvest_signal_engine.adapters.clickhouse_shadow_store import (
        ClickHouseShadowStore,
    )

    rc = build_redis_client()
    shadow_store = ClickHouseShadowStore()
    live_events: list[dict[str, Any]] = []
    try:
        live_events = shadow_store.load_live_events(days=days, signal_types=None)
    except Exception as exc:
        logger.debug("ClickHouse shadow_live_events load failed, falling back to Redis: %s", exc)
        if rc is not None:
            try:
                raw_events = rc.lrange("shadow:live:events", 0, 499) or []
                for raw_ev in raw_events:
                    ev = json.loads(
                        raw_ev.decode("utf-8") if isinstance(raw_ev, (bytes, bytearray)) else str(raw_ev)
                    )
                    if isinstance(ev, dict):
                        live_events.append(ev)
            except Exception as r_exc:
                logger.debug("Skipping Redis shadow:live:events fallback: %s", r_exc)

    sorted_keys: dict[str, list[str]] = {
        inst: sorted(c_map) for inst, c_map in by_inst_time.items()
    }
    seen_live_events: set[tuple[str, str, str]] = set()
    prospective_live_counts: dict[str, int] = defaultdict(int)
    for ev in live_events:
        try:
            st = str(ev.get("signal_type") or "")
            if not (
                st.startswith("global_commodity_lead")
                or st in ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES
                or st in ALPHA_LAB_SHADOW_SIGNAL_TYPES
            ):
                continue
            tk = str(ev.get("ticker") or "").upper()
            ep = float(ev.get("entry_price") or 0.0)
            at_raw = str(ev.get("at") or "")
            if ep <= 0 or not at_raw:
                continue
            dt = datetime.fromisoformat(at_raw.replace(" ", "T"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            inst_match = next((k for k in sorted_keys if k.startswith(f"{tk}_")), None)
            if not inst_match:
                continue
            dedupe_key = (st, inst_match, dt.strftime("%Y-%m-%d %H:%M"))
            if dedupe_key in seen_live_events:
                continue
            seen_live_events.add(dedupe_key)
            keys = sorted_keys[inst_match]
            c_map = by_inst_time[inst_match]
            is_long = st.endswith("_long")
            resolved_any = False
            for h_min in (30, 60, 120):
                t_fwd = dt + timedelta(minutes=h_min)
                t_fwd_str = t_fwd.strftime("%Y-%m-%d %H:%M:%S")
                t_max_str = (t_fwd + timedelta(minutes=15)).strftime("%Y-%m-%d %H:%M:%S")
                idx_fwd = bisect.bisect_left(keys, t_fwd_str)
                if idx_fwd >= len(keys) or keys[idx_fwd] > t_max_str:
                    continue
                fwd_px = c_map[keys[idx_fwd]]
                if fwd_px <= 0:
                    continue
                raw_ret = ((fwd_px - ep) / ep) * 10_000.0
                signed = raw_ret if is_long else -raw_ret
                _add_obs(st, inst_match, dt, signed, None, [], horizon_minutes=h_min)
                resolved_any = True
            if resolved_any:
                prospective_live_counts[st] += 1
        except Exception as exc:
            logger.debug("Skipping malformed live shadow event: %s", exc)

    # 6b. Merge persisted historical cross-venue and Alpha Lab backtest observations
    bt_types = ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES | ALPHA_LAB_SHADOW_SIGNAL_TYPES
    bt_rows = shadow_store.load_observations(
        days=max(days, 120),
        signal_types=bt_types,
    )
    backtest_observations_merged = merge_backtest_observations(
        bt_rows,
        {30: obs_by_type_30m, 60: obs_by_type_60m, 120: obs_by_type_120m},
    )

    # 7. Wave 2 patterns (open reversion, 3d dump bounce, VWAP pullback, regime ORB, OI squeeze fade)
    mx_open_by_day: dict[str, float] = {}
    mx_px_at: dict[str, float] = {}
    for mx_key in ("MXH7_SPBFUT", "MXZ6_SPBFUT"):
        for b in by_inst.get(mx_key) or ():
            dt_m = datetime.fromisoformat(str(b["bar_at"]).replace(" ", "T")).replace(tzinfo=UTC)
            msk_m = dt_m + timedelta(hours=3)
            if msk_m.weekday() >= 5:
                continue
            d_m = msk_m.strftime("%Y-%m-%d")
            hm_m = msk_m.hour * 60 + msk_m.minute
            px_m = float(b["c"])
            if px_m <= 0:
                continue
            t_m = str(b["bar_at"])
            if t_m not in mx_px_at:
                mx_px_at[t_m] = px_m
            if 10 * 60 <= hm_m <= 10 * 60 + 15 and d_m not in mx_open_by_day:
                mx_open_by_day[d_m] = px_m

    for inst, bars in by_inst.items():
        if len(bars) < 30:
            continue
        is_fut = inst.endswith("_SPBFUT")
        day_open: dict[str, float] = {}
        day_close: dict[str, float] = {}
        orb_hi: dict[str, float] = {}
        orb_lo: dict[str, float] = {}
        orb_vs: dict[str, list[float]] = defaultdict(list)
        trading_days: list[str] = []
        seen_days: set[str] = set()
        for b in bars:
            dt_b = datetime.fromisoformat(str(b["bar_at"]).replace(" ", "T")).replace(tzinfo=UTC)
            msk_b = dt_b + timedelta(hours=3)
            if msk_b.weekday() >= 5:
                continue
            d_b = msk_b.strftime("%Y-%m-%d")
            hm_b = msk_b.hour * 60 + msk_b.minute
            if d_b not in seen_days:
                seen_days.add(d_b)
                trading_days.append(d_b)
            c_b = float(b["c"])
            if 10 * 60 <= hm_b <= 10 * 60 + 15 and d_b not in day_open and c_b > 0:
                day_open[d_b] = c_b
            if 10 * 60 <= hm_b <= 18 * 60 + 45 and c_b > 0:
                day_close[d_b] = c_b
            if 10 * 60 <= hm_b < 10 * 60 + 30:
                orb_hi[d_b] = max(orb_hi.get(d_b, 0.0), float(b["h"]))
                lo_b = float(b["l"])
                if lo_b > 0:
                    orb_lo[d_b] = min(orb_lo.get(d_b, 1e18), lo_b)
                orb_vs[d_b].append(float(b["v"]))

        day_idx_map = {d_val: pos for pos, d_val in enumerate(trading_days)}
        fired_w2: set[tuple[str, str]] = set()
        cur_vwap_day = ""
        cum_pv = 0.0
        cum_v = 0.0

        for i in range(6, len(bars) - 6):
            cur = bars[i]
            px = float(cur["c"])
            if px <= 0:
                continue
            t_str = str(cur["bar_at"])
            dt = datetime.fromisoformat(t_str.replace(" ", "T")).replace(tzinfo=UTC)
            msk = dt + timedelta(hours=3)
            if msk.weekday() >= 5:
                continue
            d_str = msk.strftime("%Y-%m-%d")
            hm = msk.hour * 60 + msk.minute
            if d_str != cur_vwap_day:
                cur_vwap_day = d_str
                cum_pv = 0.0
                cum_v = 0.0
            if hm >= 10 * 60:
                w_v = max(float(cur["v"]), 1.0)
                cum_pv += px * w_v
                cum_v += w_v
            sp_bps = by_inst_spread.get(inst, {}).get(t_str)
            d_pos = day_idx_map.get(d_str, -1)

            # 7a & 7b. Open reversion + 3d dump bounce (10:00-10:20 MSK)
            if 10 * 60 <= hm <= 10 * 60 + 20 and d_pos >= 1:
                p_d = trading_days[d_pos - 1]
                p_o = day_open.get(p_d, 0.0)
                p_c = day_close.get(p_d, 0.0)
                if p_o > 0 and p_c > 0:
                    prev_ret_bps = ((p_c - p_o) / p_o) * 10_000.0
                    sig_rev = detect_prev_day_open_reversion(
                        ticker=inst,
                        at=dt,
                        is_futures=is_fut,
                        prev_day_return_bps=prev_ret_bps,
                        current_price=px,
                        reference_price=p_c,
                        min_pump_bps=PREV_DAY_OPEN_REV_CAL.min_pump_bps,
                        min_dump_bps=PREV_DAY_OPEN_REV_CAL.min_dump_bps,
                    )
                    if sig_rev is not None and (sig_rev.signal_type, d_str) not in fired_w2:
                        fired_w2.add((sig_rev.signal_type, d_str))
                        _add_multi_horizon(
                            sig_rev.signal_type, inst, dt, px, bars, i, sp_bps, [],
                            is_long=sig_rev.signal_type.endswith("_long"),
                            max_entry_spread_bps=PREV_DAY_OPEN_REV_CAL.max_entry_spread_bps,
                        )
                if is_fut and d_pos >= 3 and ("multiday_3d_dump_bounce_long", d_str) not in fired_w2:
                    c_old = day_close.get(trading_days[d_pos - 3], 0.0)
                    if c_old > 0 and p_c > 0:
                        cum3 = ((p_c - c_old) / c_old) * 10_000.0
                        sig_3d = detect_multiday_dump_bounce(
                            ticker=inst,
                            at=dt,
                            is_futures=True,
                            cum_3d_return_bps=cum3,
                            current_price=px,
                            reference_price=p_c,
                            min_dump_bps=MULTIDAY_DUMP_BOUNCE_CAL.min_dump_bps,
                        )
                        if sig_3d is not None:
                            fired_w2.add(("multiday_3d_dump_bounce_long", d_str))
                            _add_multi_horizon(
                                sig_3d.signal_type, inst, dt, px, bars, i, sp_bps, [],
                                is_long=True,
                                max_entry_spread_bps=MULTIDAY_DUMP_BOUNCE_CAL.max_entry_spread_bps,
                            )

            # 7c. Futures anchored session VWAP trend pullback short (11:00-17:30 MSK)
            if (
                is_fut
                and cum_v > 0
                and 11 * 60 <= hm <= 17 * 60 + 30
                and ("vwap_trend_pullback_short", d_str) not in fired_w2
            ):
                vwap_now = cum_pv / cum_v
                px_30m = float(bars[i - 6]["c"])
                sig_vp = detect_vwap_trend_pullback_short(
                    ticker=inst,
                    at=dt,
                    is_futures=True,
                    session_vwap=vwap_now,
                    price_30m_ago=px_30m,
                    current_price=px,
                    bar_falling=(px < float(bars[i - 1]["c"])),
                    min_prior_below_vwap_bps=VWAP_PULLBACK_SHORT_CAL.min_prior_below_vwap_bps,
                    max_touch_band_bps=VWAP_PULLBACK_SHORT_CAL.max_touch_band_bps,
                )
                if sig_vp is not None:
                    fired_w2.add(("vwap_trend_pullback_short", d_str))
                    _add_multi_horizon(
                        sig_vp.signal_type, inst, dt, px, bars, i, sp_bps, [],
                        is_long=False,
                        max_entry_spread_bps=VWAP_PULLBACK_SHORT_CAL.max_entry_spread_bps,
                    )

            # 7d. Regime-conditional TQBR ORB breakdown short (10:30-15:00 MSK)
            if (
                not is_fut
                and 10 * 60 + 30 <= hm <= 15 * 60
                and ("orb_breakdown_trend_down_short", d_str) not in fired_w2
            ):
                mx_o = mx_open_by_day.get(d_str, 0.0)
                mx_c = mx_px_at.get(t_str, 0.0)
                is_td = bool(
                    mx_o > 0
                    and mx_c > 0
                    and ((mx_c - mx_o) / mx_o) * 10_000.0 <= ORB_TREND_DOWN_CAL.market_trend_down_bps
                )
                if is_td:
                    o_hi = orb_hi.get(d_str, 0.0)
                    o_lo = orb_lo.get(d_str, 0.0)
                    if o_lo > 1e17:
                        o_lo = 0.0
                    ovs = orb_vs.get(d_str) or []
                    avg_ov = (sum(ovs) / len(ovs)) if ovs else 0.0
                    vr = (float(cur["v"]) / avg_ov) if avg_ov > 0 else 0.0
                    sig_orb = detect_orb_breakdown_trend_down(
                        ticker=inst,
                        at=dt,
                        is_futures=False,
                        orb_high=o_hi,
                        orb_low=o_lo,
                        current_price=px,
                        bar_red=(px < float(cur["o"])),
                        volume_ratio=vr,
                        market_is_trend_down=True,
                        min_orb_bps=ORB_TREND_DOWN_CAL.min_orb_bps,
                        max_orb_bps=ORB_TREND_DOWN_CAL.max_orb_bps,
                        min_volume_ratio=ORB_TREND_DOWN_CAL.min_volume_ratio,
                    )
                    if sig_orb is not None:
                        fired_w2.add(("orb_breakdown_trend_down_short", d_str))
                        _add_multi_horizon(
                            sig_orb.signal_type, inst, dt, px, bars, i, sp_bps, [],
                            is_long=False,
                            max_entry_spread_bps=ORB_TREND_DOWN_CAL.max_entry_spread_bps,
                        )

    # 7e. Futures OI short-squeeze fade from live market_raw_events stream
    try:
        oi_sql = f"""
        SELECT
            instrument_id,
            toUnixTimestamp(toStartOfFiveMinute(source_time)) AS ts,
            argMaxIf(JSONExtractFloat(payload_json, 'open_interest'), source_time, event_type = 'open_interest') AS oi,
            argMaxIf(
                JSONExtractFloat(payload_json, 'price', 'units') + JSONExtractFloat(payload_json, 'price', 'nano') / 1e9,
                source_time, event_type = 'trade'
            ) AS px
        FROM {ch_db}.market_raw_events
        WHERE event_type IN ('open_interest', 'trade')
          AND endsWith(instrument_id, '_SPBFUT')
          AND source_time >= toDateTime('{since}')
        GROUP BY instrument_id, ts
        HAVING px > 0
        ORDER BY instrument_id, ts
        """
        oi_rows = _ch_query(oi_sql, timeout=CH_AUDIT_QUERY_TIMEOUT_SECONDS)
        oi_by_inst: dict[str, list[tuple[int, float, float]]] = defaultdict(list)
        last_oi_val: dict[str, float] = {}
        for r in oi_rows:
            ik = str(r["instrument_id"]).upper()
            oi_v = float(r.get("oi") or 0.0)
            if oi_v > 0:
                last_oi_val[ik] = oi_v
            else:
                oi_v = last_oi_val.get(ik, 0.0)
            oi_by_inst[ik].append((int(r["ts"]), float(r["px"]), oi_v))
        cd_oi = OI_SQUEEZE_FADE_CAL.cooldown_bars_5m
        for ik, series in oi_by_inst.items():
            last_f = -100
            for idx in range(6, len(series) - 6):
                if idx - last_f < cd_oi:
                    continue
                ts0, px0, oi0 = series[idx - 6]
                ts1, px1, oi1 = series[idx]
                if ts1 - ts0 > 2400 or min(px0, px1, oi0, oi1) <= 0:
                    continue
                dt_oi = datetime.fromtimestamp(ts1, tz=UTC)
                px_mv = ((px1 - px0) / px0) * 10_000.0
                oi_chg = ((oi1 - oi0) / oi0) * 100.0
                sig_oi = detect_oi_short_squeeze_fade(
                    ticker=ik,
                    at=dt_oi,
                    is_futures=True,
                    price_move_30m_bps=px_mv,
                    oi_change_30m_pct=oi_chg,
                    current_price=px1,
                    reference_price=px0,
                    min_price_move_bps=OI_SQUEEZE_FADE_CAL.min_price_move_bps,
                    max_oi_drop_pct=OI_SQUEEZE_FADE_CAL.max_oi_drop_pct,
                )
                if sig_oi is None:
                    continue
                last_f = idx
                t_key = dt_oi.strftime("%Y-%m-%d %H:%M:%S")
                sp_oi = by_inst_spread.get(ik, {}).get(t_key)
                for h_bars, h_min in ((6, 30), (12, 60), (24, 120)):
                    if idx + h_bars >= len(series):
                        continue
                    px_f = series[idx + h_bars][1]
                    if px_f <= 0:
                        continue
                    signed_oi = -((px_f - px1) / px1) * 10_000.0
                    _add_obs(
                        sig_oi.signal_type,
                        ik,
                        dt_oi,
                        signed_oi,
                        sp_oi,
                        [],
                        horizon_minutes=h_min,
                        max_entry_spread_bps=OI_SQUEEZE_FADE_CAL.max_entry_spread_bps,
                    )
    except Exception as exc:
        logger.debug("Skipping OI short-squeeze fade audit: %s", exc)

    all_sig_types = sorted(set(obs_by_type_30m) | set(obs_by_type_60m) | set(obs_by_type_120m))
    raw_verdicts = [
        select_best_horizon_verdict(
            sig_type,
            obs_by_type_30m.get(sig_type) or (),
            obs_by_type_60m.get(sig_type) or (),
            obs_by_type_120m.get(sig_type) or (),
        )
        for sig_type in all_sig_types
    ]
    from dataclasses import replace as _dc_replace

    verdicts = []
    for raw_v in raw_verdicts:
        verdict = raw_v
        if verdict.signal_type in ALPHA_LAB_SHADOW_SIGNAL_TYPES and verdict.gate_status == "AUTO_PROMOTED":
            live_n = prospective_live_counts.get(verdict.signal_type, 0)
            if live_n < ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS:
                verdict = _dc_replace(
                    verdict,
                    gate_status="SHADOW",
                    reason_ru=(
                        f"Shadow-проверка в онлайне (live {live_n}/{ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS}; "
                        f"история net {verdict.net_avg_bps:+.1f} б.п., n={verdict.n})"
                    ),
                )
        verdicts.append(verdict)
    audited_at = datetime.now(tz=UTC).isoformat()
    policy = build_shadow_policy_state(verdicts, audited_at=audited_at)
    report: dict[str, object] = {
        "audited_at": audited_at,
        "window_days": days,
        "source": "market_reference_ticks",
        "backtest_observations_merged": backtest_observations_merged,
        "cost_model": {
            "futures_round_trip_bps": cost_model.futures_round_trip_bps,
            "equity_round_trip_bps": cost_model.equity_round_trip_bps,
            "default_half_spread_bps": cost_model.default_half_spread_bps,
        },
        "instruments_scanned": len(by_inst),
        "auto_promoted_count": len(policy["auto_promoted"]),  # type: ignore[arg-type]
        "disabled_count": len(policy["disabled"]),  # type: ignore[arg-type]
        "detectors": [v.to_dict() for v in verdicts],
    }
    if persist:
        if rc is not None:
            rc.set("shadow:audit:latest", json.dumps(report, ensure_ascii=False), ex=172_800)
        _persist_shadow_policy_state(policy, rc)
    logger.info(
        "Shadow promotion audit done: %s detectors (promoted=%s disabled=%s) across %s instruments",
        len(verdicts),
        len(policy["auto_promoted"]),  # type: ignore[arg-type]
        len(policy["disabled"]),  # type: ignore[arg-type]
        len(by_inst),
    )
    return report


def run_autonomous_shadow_lifecycle_cycle(
    *,
    days: int = SHADOW_AUDIT_WINDOW_DAYS,
    live_stats_days: int = 14,
    send_notifications: bool = True,
    rc: Any | None = None,
    ch_store: Any | None = None,
    audit_fn: Any | None = None,
    stats_fn: Any | None = None,
    notify_fn: Any | None = None,
) -> dict[str, object]:
    """Run full autonomous Shadow Lab ↔ LIVE rotation, live-drift guard, and Telegram alert."""
    from tinvest_signal_engine.adapters.redis_shadow_lifecycle import (
        ClickHouseShadowLifecycleStore,
        RedisShadowLifecycleStore,
    )
    from tinvest_signal_engine.domain.detector_overrides_control import (
        merge_manual_overrides,
    )
    from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
        LiveSignalPerformance,
        evaluate_autonomous_shadow_cycle,
        format_shadow_rotation_alert_html,
    )
    from tinvest_signal_engine.domain.shadow_evaluation import ShadowDetectorVerdict
    from tinvest_signal_engine.services.shadow_evaluator import _load_manual_overrides
    from tinvest_signal_engine.signal_locale import signal_type_ru

    redis_client = rc if rc is not None else build_redis_client()
    lc_store = RedisShadowLifecycleStore(redis_client)
    ch = ch_store if ch_store is not None else ClickHouseShadowLifecycleStore()

    recalibrations = lc_store.load_recalibrations()
    prev_modes = lc_store.load_prev_effective_modes()
    shadow_ov = _load_manual_overrides(redis_client, "shadow:manual:overrides") if redis_client is not None else {}
    live_ov = _load_manual_overrides(redis_client, "detector:manual:overrides") if redis_client is not None else {}
    manual_overrides = merge_manual_overrides(shadow_ov, live_ov)

    # 1. Refresh live delivered signal performance respecting recalibration watermarks
    live_perf: dict[str, LiveSignalPerformance] = {}
    try:
        raw_stats = (
            stats_fn(days=live_stats_days, recalibrations=recalibrations)
            if stats_fn is not None
            else refresh_pattern_confidence_stats(days=live_stats_days, recalibrations=recalibrations)
        )
        for st_key, row in (raw_stats or {}).items():
            if not isinstance(row, dict):
                continue
            recal = recalibrations.get(st_key)
            live_perf[st_key] = LiveSignalPerformance(
                signal_type=st_key,
                n=int(row.get("n") or 0),
                win_rate_pct=float(row.get("win_rate_pct") or 0.0),
                avg_bps=float(row.get("avg_bps") or 0.0),
                since_iso=recal.recalibrated_at.isoformat() if recal is not None else "",
            )
    except Exception as exc:
        logger.warning("Autonomous cycle live stats refresh failed (non-fatal): %s", exc)

    # 2. Run rolling Shadow Lab audit (without overwriting policy before drift checks)
    report = audit_fn(days=days, persist=False) if audit_fn is not None else run_shadow_promotion_audit(days=days, persist=False)
    verdicts: list[ShadowDetectorVerdict] = []
    for d in report.get("detectors") or ():  # type: ignore[union-attr]
        if not isinstance(d, dict):
            continue
        verdicts.append(
            ShadowDetectorVerdict(
                signal_type=str(d.get("signal_type") or ""),
                n=int(d.get("n") or 0),
                active_days=int(d.get("active_days") or 0),
                gross_avg_bps=float(d.get("gross_avg_bps") or 0.0),
                net_avg_bps=float(d.get("net_avg_bps") or d.get("avg_return_bps") or 0.0),
                avg_cost_bps=float(d.get("avg_cost_bps") or 0.0),
                gross_win_rate_pct=float(d.get("gross_win_rate_pct") or 0.0),
                net_win_rate_pct=float(d.get("net_win_rate_pct") or d.get("positive_rate_pct") or 0.0),
                max_single_day_share=float(d.get("max_single_day_share") or 0.0),
                gate_status=str(d.get("gate_status") or "SHADOW"),
                reason_ru=str(d.get("reason_ru") or ""),
                horizon_minutes=int(d.get("horizon_minutes") or 30),
            )
        )
    raw_policy = build_shadow_policy_state(verdicts, audited_at=str(report.get("audited_at") or datetime.now(tz=UTC).isoformat()))

    # 3. Evaluate autonomous rotation + live-drift circuit breakers
    now_utc = datetime.now(tz=UTC)
    decision = evaluate_autonomous_shadow_cycle(
        prev_effective_modes=prev_modes,
        new_policy=raw_policy,
        verdicts=verdicts,
        manual_overrides=manual_overrides,
        live_perf_by_type=live_perf,
        recalibrations=recalibrations,
        now=now_utc,
    )

    # 4. Apply manual LIVE demotions, persist updated policy, audit report, and history
    demoted_manual: list[str] = []
    for st in decision.manual_overrides_to_clear:
        if lc_store.demote_manual_live_override(st):
            demoted_manual.append(st)

    augmented_report = {
        **report,
        "auto_promoted_count": len(decision.updated_policy.get("auto_promoted") or ()),  # type: ignore[arg-type]
        "disabled_count": len(decision.updated_policy.get("disabled") or ()),  # type: ignore[arg-type]
        "auto_demoted_from_live": list(decision.updated_policy.get("auto_demoted_from_live") or ()),  # type: ignore[arg-type]
        "transitions": [t.to_dict() for t in decision.transitions],
        "recalibrations_count": len(recalibrations),
        "is_bootstrap": decision.is_bootstrap,
    }
    if redis_client is not None:
        redis_client.set("shadow:audit:latest", json.dumps(augmented_report, ensure_ascii=False), ex=172_800)
    _persist_shadow_policy_state(decision.updated_policy, redis_client)
    lc_store.save_effective_modes(decision.effective_modes)
    if decision.transitions:
        lc_store.append_transitions(decision.transitions)
        with contextlib.suppress(Exception):
            ch.insert_transitions(decision.transitions)

    # 5. Send concise Telegram rotation alert ONLY when actionable transitions occurred
    notification_sent = False
    if send_notifications and decision.transitions:
        audited_msk = (now_utc + timedelta(hours=3)).strftime("%d.%m %H:%M МСК")
        alert_html = format_shadow_rotation_alert_html(
            decision.transitions,
            effective_modes=decision.effective_modes,
            audited_at_msk=audited_msk,
            label_fn=signal_type_ru,
        )
        if alert_html:
            if notify_fn is not None:
                notification_sent = bool(notify_fn(alert_html))
            else:
                notification_sent = _send_shadow_rotation_telegram(alert_html)

    return {
        "evaluated": len(verdicts),
        "live_stats_count": len(live_perf),
        "auto_promoted": len(decision.updated_policy.get("auto_promoted") or ()),  # type: ignore[arg-type]
        "disabled": len(decision.updated_policy.get("disabled") or ()),  # type: ignore[arg-type]
        "demoted_manual_live": demoted_manual,
        "transitions_count": len(decision.transitions),
        "notification_sent": notification_sent,
        "is_bootstrap": decision.is_bootstrap,
    }


def _send_shadow_rotation_telegram(html_text: str) -> bool:
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
    from tinvest_signal_engine.services.shadow_evaluator import (
        _resolve_breaking_news_telegram_target,
    )

    token, chat_id, thread_id = _resolve_breaking_news_telegram_target()
    if not token or not chat_id:
        logger.info("Shadow rotation alert skipped: Telegram target not configured")
        return False
    payload: dict[str, Any] = {
        "chat_id": chat_id,
        "text": html_text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
        "disable_notification": True,
    }
    if thread_id is not None:
        payload["message_thread_id"] = thread_id
    client = telegram_http_client()
    try:
        resp = client.post(f"https://api.telegram.org/bot{token}/sendMessage", json=payload)
        if resp.status_code == 200:
            return True
        logger.warning("Shadow rotation Telegram HTTP %s", resp.status_code)
    except Exception as exc:
        logger.warning("Shadow rotation Telegram send failed: %s", exc)
    finally:
        client.close()
    return False


KEY_PATTERNS_STATS_META = "patterns:stats:meta:v1"


def _opt_float_stat(val: object) -> float | None:
    try:
        out = float(val)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return out


def _infer_stat_direction(signal_type: str, payload: Mapping[str, Any]) -> int:
    """Infer +1 / -1 direction for tick-based win-rate evaluation, or 0 if symmetric."""
    from tinvest_signal_engine.domain.recent_signals_view import infer_signal_direction

    exp_dir = str(payload.get("direction") or payload.get("trade_direction") or "")
    obi_val = _opt_float_stat(payload.get("obi_delta"))
    if obi_val is None:
        obi_val = _opt_float_stat(payload.get("obi"))
    inferred = infer_signal_direction(
        signal_type,
        explicit_direction=exp_dir,
        delta_obi=obi_val,
    )
    if inferred == "long":
        return 1
    if inferred == "short":
        return -1

    llm_meta = payload.get("llm_analysis")
    if isinstance(llm_meta, dict):
        bias = str(llm_meta.get("trade_bias") or "").strip().upper()
        if bias == "LONG":
            return 1
        if bias == "SHORT":
            return -1

    for key in ("price_change_bps", "price_change_pct", "signed_delta_qty"):
        num = _opt_float_stat(payload.get(key))
        if num is not None and num != 0.0:
            return 1 if num > 0.0 else -1
    return 0


def refresh_pattern_confidence_stats(
    *,
    days: int = 14,
    recalibrations: Mapping[str, Any] | None = None,
) -> dict[str, dict[str, float | int]]:
    """Compute rolling hit-rate across delivered patterns, anomalies, outcomes, and Shadow Lab."""
    from psycopg import connect
    from psycopg.rows import dict_row

    from tinvest_signal_engine.config import RuntimeSettings

    settings = RuntimeSettings.from_env(service_name="channel_performance")
    since = datetime.now(tz=UTC) - timedelta(days=days)
    outcome_rows: list[dict[str, Any]] = []
    conn = connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_database,
        user=settings.postgres_username,
        password=settings.postgres_password,
        autocommit=True,
    )
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT ms.signal_type, ms.instrument_id, COALESCE(ms.source_event_at, ms.detected_at) AS at, ms.payload_json
                FROM market_signals ms
                JOIN delivery_outbox d
                  ON d.signal_id = ms.signal_id
                 AND d.status = 'delivered'
                WHERE ms.detected_at >= %s
                  AND ms.signal_type NOT LIKE 'market_session_%%'
                  AND ms.signal_type <> 'daily_futures_position_report'
                GROUP BY ms.signal_id, ms.signal_type, ms.instrument_id, ms.source_event_at, ms.detected_at, ms.payload_json
                ORDER BY ms.detected_at DESC
                LIMIT 800
                """,
                (since,),
            )
            sigs = cur.fetchall()
            try:
                cur.execute(
                    """
                    SELECT ms.signal_type,
                           count(DISTINCT ms.signal_id) AS n,
                           round(100.0 * sum(CASE WHEN sub.best_val > 0 THEN 1 ELSE 0 END) / count(*), 1) AS wr,
                           round(avg(sub.best_val), 2) AS avg_val
                    FROM market_signals ms
                    JOIN delivery_outbox d ON d.signal_id = ms.signal_id AND d.status = 'delivered'
                    JOIN (
                        SELECT signal_id, max(metric_value) AS best_val
                        FROM signal_outcomes
                        WHERE status = 'ready'
                          AND metric_name IN ('cost_adjusted_signed_return', 'spread_degradation_recovery')
                          AND metric_value IS NOT NULL
                        GROUP BY signal_id
                    ) sub ON sub.signal_id = ms.signal_id
                    WHERE ms.detected_at >= now() - INTERVAL '30 days'
                    GROUP BY ms.signal_type
                    """
                )
                outcome_rows = cur.fetchall() or []
            except Exception as exc:
                logger.debug("Skipping Postgres signal_outcomes backfill: %s", exc)
    finally:
        conn.close()

    _, ch_db, _, _ = _clickhouse_config()
    by_type_hits: dict[str, list[bool]] = defaultdict(list)
    by_type_mins: dict[str, list[float]] = defaultdict(list)
    by_type_rets: dict[str, list[float]] = defaultdict(list)
    by_type_reg_hits: dict[tuple[str, str], list[bool]] = defaultdict(list)
    by_type_reg_mins: dict[tuple[str, str], list[float]] = defaultdict(list)
    by_type_reg_rets: dict[tuple[str, str], list[float]] = defaultdict(list)
    fee_bps = 8.0

    for s in sigs[:500]:
        st = str(s["signal_type"])
        payload = s["payload_json"] or {}
        if isinstance(payload, str):
            payload = json.loads(payload)
        direction = _infer_stat_direction(st, payload if isinstance(payload, dict) else {})
        if direction == 0:
            continue
        inst = str(s["instrument_id"])
        at = s["at"]
        if at.tzinfo is None:
            at = at.replace(tzinfo=UTC)
        if recalibrations and st in recalibrations:
            recal_obj = recalibrations[st]
            recal_at = getattr(recal_obj, "recalibrated_at", None)
            if recal_at is not None:
                recal_utc = recal_at.replace(tzinfo=UTC) if recal_at.tzinfo is None else recal_at.astimezone(UTC)
                if at < recal_utc:
                    continue
        reg_bucket = str(payload.get("market_regime_bucket") or "").upper()
        if reg_bucket not in {"TREND", "RANGE", "THIN_SESSION", "WEEKEND"}:
            msk = at + timedelta(hours=3)
            reg_bucket = normalize_market_regime_bucket(
                session_phase="WEEKEND_THIN" if msk.weekday() >= 5 else ("EVENING" if msk.hour >= 19 or msk.hour < 10 else "MAIN"),
            )
        safe_inst = _safe_instrument_literal(inst)
        if not safe_inst:
            continue
        ch_db = _safe_ch_db(ch_db)
        t0 = at.strftime("%Y-%m-%d %H:%M:%S")
        t1 = (at + timedelta(seconds=14400)).strftime("%Y-%m-%d %H:%M:%S")
        try:
            pts = _ch_query(
                f"""
                SELECT
                    intDiv(toUnixTimestamp(event_at) - toUnixTimestamp(toDateTime('{t0}')), 60) * 60 AS dt_s,
                    argMax(
                        if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                           (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
                           if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))),
                        event_at
                    ) AS px
                FROM {ch_db}.market_reference_ticks
                WHERE instrument_id = '{safe_inst}'
                  AND event_at >= toDateTime('{t0}')
                  AND event_at <= toDateTime('{t1}')
                GROUP BY dt_s
                ORDER BY dt_s
                LIMIT 250
                """
            )
        except Exception as exc:
            logger.debug("Skipping ClickHouse price lookup during phase6 audit: %s", exc)
            continue
        valid = [(int(p["dt_s"]), float(p["px"])) for p in pts if float(p["px"]) > 0]
        if len(valid) < 2:
            continue
        anchor = valid[0][1]
        # Evaluate honest fixed +15m net of fee/spread (fall back to +5m only on early session close)
        eval_pt = next(((dt_s, px) for dt_s, px in valid if dt_s >= 900), None)
        eval_min = 15.0
        if eval_pt is None:
            eval_pt = next(((dt_s, px) for dt_s, px in valid if dt_s >= 300), None)
            eval_min = 5.0
        if eval_pt is None:
            continue
        raw_ret_bps = ((eval_pt[1] - anchor) / anchor) * 10_000.0 * direction
        net_bps = raw_ret_bps - fee_bps
        is_win = net_bps > 0.0
        by_type_hits[st].append(is_win)
        by_type_rets[st].append(net_bps)
        by_type_reg_hits[(st, reg_bucket)].append(is_win)
        by_type_reg_rets[(st, reg_bucket)].append(net_bps)
        if is_win:
            by_type_mins[st].append(eval_min)
            by_type_reg_mins[(st, reg_bucket)].append(eval_min)

    stats: dict[str, dict[str, float | int]] = {}
    regime_stats: dict[str, dict[str, dict[str, float | int | bool | str]]] = {}
    for st, hits in by_type_hits.items():
        n = len(hits)
        wins = sum(1 for h in hits if h)
        wr = round((wins / n) * 100.0, 1) if n else 0.0
        med_m = round(float(median(by_type_mins[st])), 0) if by_type_mins[st] else 0.0
        avg_bps = (sum(by_type_rets[st]) / n) if n else 0.0
        stats[st] = {
            "n": n,
            "win_rate_pct": wr,
            "median_minutes": med_m,
            "avg_bps": round(avg_bps, 2),
        }
        all_obj = evaluate_pattern_dampening(
            signal_type=st,
            regime="ALL",
            n=n,
            win_rate_pct=wr,
            net_avg_bps=avg_bps,
            median_minutes=med_m,
        )
        all_dict = all_obj.to_dict()
        if not is_directional_pattern_type(st):
            all_dict["dampened"] = False
            all_dict["notional_multiplier"] = 1.0
        regime_stats[st] = {"ALL": all_dict}

    for (st, reg_b), hits in by_type_reg_hits.items():
        n = len(hits)
        wins = sum(1 for h in hits if h)
        wr = round((wins / n) * 100.0, 1) if n else 0.0
        med_m = round(float(median(by_type_reg_mins[(st, reg_b)])), 0) if by_type_reg_mins[(st, reg_b)] else 0.0
        avg_bps = (sum(by_type_reg_rets[(st, reg_b)]) / n) if n else 0.0
        reg_obj = evaluate_pattern_dampening(
            signal_type=st,
            regime=reg_b,
            n=n,
            win_rate_pct=wr,
            net_avg_bps=avg_bps,
            median_minutes=med_m,
        )
        reg_dict = reg_obj.to_dict()
        if not is_directional_pattern_type(st):
            reg_dict["dampened"] = False
            reg_dict["notional_multiplier"] = 1.0
        regime_stats.setdefault(st, {})[reg_b] = reg_dict

    # Supplement missing/sparse types from durable Postgres signal_outcomes (30d)
    for row in outcome_rows:
        st = str(row.get("signal_type") or "").strip()
        if not st or (recalibrations and st in recalibrations):
            continue
        existing = stats.get(st)
        if existing and int(existing.get("n") or 0) >= 5:
            continue
        out_n = int(row.get("n") or 0)
        if out_n < 1:
            continue
        out_wr = float(row.get("wr") or 0.0)
        out_avg = float(row.get("avg_val") or 0.0)
        stats[st] = {
            "n": out_n,
            "win_rate_pct": round(out_wr, 1),
            "median_minutes": 15.0,
            "avg_bps": round(out_avg, 2),
        }

    rc = build_redis_client()
    # Supplement newly promoted or sparse Alpha/Shadow Lab detectors from shadow:audit:latest
    if rc is not None:
        try:
            raw_sh = rc.get("shadow:audit:latest")
            if raw_sh:
                sh_text = raw_sh.decode("utf-8") if isinstance(raw_sh, (bytes, bytearray)) else str(raw_sh)
                sh_obj = json.loads(sh_text)
                for det in (sh_obj.get("detectors") or []) if isinstance(sh_obj, dict) else ():
                    if not isinstance(det, dict):
                        continue
                    det_st = str(det.get("signal_type") or "").strip()
                    if not det_st:
                        continue
                    existing = stats.get(det_st)
                    if existing and int(existing.get("n") or 0) >= 3:
                        continue
                    det_n = int(det.get("n") or 0)
                    if det_n < 1:
                        continue
                    raw_wr = det.get("net_win_rate_pct")
                    if raw_wr is None:
                        raw_wr = det.get("positive_rate_pct")
                    det_wr = float(raw_wr or 0.0)
                    det_net_bps = float(det.get("net_avg_bps") or det.get("avg_return_bps") or 0.0)
                    stats[det_st] = {
                        "n": det_n,
                        "win_rate_pct": round(det_wr, 1),
                        "median_minutes": float(det.get("horizon_minutes") or 30),
                        "avg_bps": round(det_net_bps, 2),
                        "source": "shadow_lab",
                    }
        except Exception as exc:
            logger.debug("Skipping shadow:audit:latest win-rate backfill: %s", exc)

    if rc is not None and stats:
        ttl_seconds = 345_600  # 4 days so weekend cards never lose the win-rate caption
        rc.set("patterns:stats:14d", json.dumps(stats, ensure_ascii=False), ex=ttl_seconds)
        rc.set("patterns:stats:regime:v1", json.dumps(regime_stats, ensure_ascii=False), ex=ttl_seconds)
        rc.set(
            KEY_PATTERNS_STATS_META,
            json.dumps({"updated_at": datetime.now(tz=UTC).timestamp(), "types_count": len(stats)}, ensure_ascii=False),
            ex=ttl_seconds,
        )
    logger.info("Refreshed pattern confidence stats: %s types", len(stats))
    return stats


def run_stack_health_watchdog() -> dict[str, object]:
    """Lightweight health check logging Redis regime freshness, feeds, and LLM spend."""
    rc = build_redis_client()
    if rc is None:
        logger.warning("Stack watchdog: Redis unavailable")
        return {"redis": "unavailable"}
    regime = RedisMarketRegimeStore(rc).load_regime()
    budget = RedisLlmBudgetStore(rc).snapshot()
    news_hub = RedisNewsHubStore(rc)
    feeds = news_hub.load_feed_health()
    clusters = int(rc.zcard(KEY_CLUSTERS_ZSET) or 0)
    snapshot: dict[str, object] = {
        "checked_at": datetime.now(tz=UTC).isoformat(),
        "redis": "ok",
        "regime_fresh": regime is not None,
        "news_clusters": clusters,
        "feeds_ok": sum(1 for v in feeds.values() if v.startswith("ok")),
        "feeds_total": len(feeds),
        "llm_used": budget.total_used,
        "llm_limit": budget.daily_limit,
        "stats_cache_30d_ttl": int(rc.ttl("stats:channel_perf:obs:30d")),
        "shadow_audit_fresh": bool(rc.exists("shadow:audit:latest")),
    }
    rc.set("stack:watchdog:latest", json.dumps(snapshot, ensure_ascii=False), ex=7200)
    logger.info("Stack watchdog: %s", json.dumps(snapshot, ensure_ascii=False))
    return snapshot

"""Phase 6 continuous self-evaluation: Shadow Lab audit, 14d pattern stats, and watchdog."""

from __future__ import annotations

import json
import logging
import os
import re
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import median
from typing import Any

import httpx

from tinvest_signal_engine.adapters.news_hub import KEY_CLUSTERS_ZSET, RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.config import load_secret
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
from tinvest_signal_engine.domain.pattern_adaptation import (
    evaluate_pattern_dampening,
    normalize_market_regime_bucket,
)
from tinvest_signal_engine.domain.shadow_evaluation import (
    ShadowCostModel,
    ShadowObservation,
    build_shadow_policy_state,
    evaluate_shadow_detector,
)
from tinvest_signal_engine.services.market_pulse import build_redis_client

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


def _ch_query(sql: str) -> list[dict[str, Any]]:
    ch_url, ch_db, ch_user, ch_pass = _clickhouse_config()
    resp = httpx.post(
        ch_url.rstrip("/"),
        params={"database": ch_db},
        content=f"{sql} FORMAT JSONEachRow".encode(),
        auth=(ch_user, ch_pass),
        timeout=30.0,
        trust_env=False,
    )
    resp.raise_for_status()
    return [json.loads(line) for line in resp.text.splitlines() if line.strip()]


def _classify_bar_regime(dt_utc: datetime, prev_bars: list[dict[str, Any]]) -> str:
    """Classify 5m bar context into TREND | RANGE | THIN_SESSION | WEEKEND."""
    msk = dt_utc + timedelta(hours=3)
    if msk.weekday() >= 5:
        return "WEEKEND"
    hm = msk.hour * 60 + msk.minute
    if hm < 10 * 60 or hm >= 19 * 60:
        return "THIN_SESSION"
    if len(prev_bars) >= 6:
        p0 = float(prev_bars[0]["c"] or 0.0)
        p1 = float(prev_bars[-1]["c"] or 0.0)
        if p0 > 0 and abs((p1 - p0) / p0) >= 0.004:
            return "TREND"
    return "RANGE"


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


def run_shadow_promotion_audit(*, days: int = 14) -> dict[str, object]:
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
    rows = _ch_query(sql)
    by_inst: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_inst_time: dict[str, dict[str, float]] = defaultdict(dict)
    by_inst_vol: dict[str, dict[str, float]] = defaultdict(dict)
    by_inst_spread: dict[str, dict[str, float]] = defaultdict(dict)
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
                if sp_f >= 0 and sp_f == sp_f:
                    by_inst_spread[inst][t_str] = sp_f
            except (TypeError, ValueError):
                pass

    obs_by_type_30m: dict[str, list[ShadowObservation]] = defaultdict(list)
    obs_by_type_60m: dict[str, list[ShadowObservation]] = defaultdict(list)
    max_entry_spread_bps = 20.0

    def _add_obs(
        sig_type: str,
        inst: str,
        dt: datetime,
        gross_bps: float,
        spread_bps: float | None,
        prev_bars: list[dict[str, Any]],
        *,
        horizon_minutes: int = 30,
    ) -> None:
        if spread_bps is not None and spread_bps > max_entry_spread_bps:
            return
        is_fut = inst.upper().endswith("_SPBFUT")
        cost = cost_model.round_trip_cost_bps(is_futures=is_fut, observed_spread_bps=spread_bps)
        bucket = obs_by_type_60m if horizon_minutes == 60 else obs_by_type_30m
        bucket[sig_type].append(
            ShadowObservation(
                signal_type=sig_type,
                ticker=inst.split("_")[0],
                day_utc=dt.strftime("%Y-%m-%d"),
                regime=_classify_bar_regime(dt, prev_bars),
                gross_return_bps=gross_bps,
                cost_bps=cost,
                horizon_minutes=horizon_minutes,
            )
        )

    # 1. MOEX session patterns across all active instruments
    for inst, bars in by_inst.items():
        if len(bars) < 20:
            continue
        for i in range(12, len(bars) - 6):
            cur = bars[i]
            fwd = bars[i + 6]  # +30m
            price = float(cur["c"])
            fwd_price = float(fwd["c"])
            if price <= 0 or fwd_price <= 0:
                continue
            dt = datetime.fromisoformat(str(cur["bar_at"]).replace(" ", "T")).replace(tzinfo=UTC)
            raw_ret_bps = ((fwd_price - price) / price) * 10_000.0
            sp_bps = by_inst_spread.get(inst, {}).get(str(cur["bar_at"]))
            prev_slice = bars[i - 6 : i]
            for sig in (
                detect_morning_open_gap_play(
                    ticker=inst,
                    at=dt,
                    prev_main_close=float(bars[i - 6]["c"]),
                    morning_price=float(bars[i - 1]["h"]),
                    open_price=price,
                ),
                detect_evening_thin_dislocation(
                    ticker=inst,
                    at=dt,
                    main_session_vwap=sum(float(b["c"]) for b in bars[i - 12 : i]) / 12.0,
                    current_price=price,
                ),
                detect_clearing_trap_rebound(
                    ticker=inst,
                    at=dt,
                    pre_clearing_price=float(bars[i - 3]["c"]),
                    sweep_extreme=float(cur["l"]) if price >= float(bars[i - 3]["c"]) else float(cur["h"]),
                    rebound_price=price,
                ),
                detect_clearing_momentum_continuation(
                    ticker=inst,
                    at=dt,
                    pre_clearing_price=float(bars[i - 3]["c"]),
                    current_price=price,
                    bar_high=float(cur["h"]),
                    bar_low=float(cur["l"]),
                ),
                detect_morning_gap_continuation(
                    ticker=inst,
                    at=dt,
                    prev_main_close=float(bars[i - 6]["c"]),
                    morning_price=float(bars[i - 1]["h"]),
                    open_price=price,
                ),
            ):
                if sig is None:
                    continue
                signed = raw_ret_bps if sig.signal_type.endswith("_long") else -raw_ret_bps
                _add_obs(sig.signal_type, inst, dt, signed, sp_bps, prev_slice, horizon_minutes=30)
                if i + 12 < len(bars):
                    fwd60_px = float(bars[i + 12]["c"])
                    if fwd60_px > 0:
                        raw_60 = ((fwd60_px - price) / price) * 10_000.0
                        signed_60 = raw_60 if sig.signal_type.endswith("_long") else -raw_60
                        _add_obs(sig.signal_type, inst, dt, signed_60, sp_bps, prev_slice, horizon_minutes=60)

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
            if idx - last_fired_idx < 6:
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
            r_fwd = ratios[idx + 6]
            if r_now <= 0:
                continue
            last_fired_idx = idx
            spread_ret_bps = ((r_fwd - r_now) / r_now) * 10_000.0
            signed = -spread_ret_bps if sig.signal_type.endswith("_pref") else spread_ret_bps
            dt = datetime.fromisoformat(times[idx].replace(" ", "T")).replace(tzinfo=UTC)
            sp_c = by_inst_spread.get(c_key, {}).get(times[idx])
            sp_p = by_inst_spread.get(p_key, {}).get(times[idx])
            if (sp_c is not None and sp_c > max_entry_spread_bps) or (sp_p is not None and sp_p > max_entry_spread_bps):
                continue
            avg_sp = ((sp_c or 4.0) + (sp_p or 4.0))
            cost = cost_model.round_trip_cost_bps(is_futures=False, observed_spread_bps=avg_sp) * 1.5
            obs_by_type_30m[sig.signal_type].append(
                ShadowObservation(
                    signal_type=sig.signal_type,
                    ticker=f"{common}/{pref}",
                    day_utc=dt.strftime("%Y-%m-%d"),
                    regime=_classify_bar_regime(dt, []),
                    gross_return_bps=signed,
                    cost_bps=round(cost, 2),
                    horizon_minutes=30,
                )
            )
            if idx + 12 < len(times):
                r_fwd60 = ratios[idx + 12]
                sr60 = ((r_fwd60 - r_now) / r_now) * 10_000.0
                signed_60 = -sr60 if sig.signal_type.endswith("_pref") else sr60
                obs_by_type_60m[sig.signal_type].append(
                    ShadowObservation(
                        signal_type=sig.signal_type,
                        ticker=f"{common}/{pref}",
                        day_utc=dt.strftime("%Y-%m-%d"),
                        regime=_classify_bar_regime(dt, []),
                        gross_return_bps=signed_60,
                        cost_bps=round(cost, 2),
                        horizon_minutes=60,
                    )
                )

    # 3. Sector leader-follower & split gold-miner / energy-FX exporter catch-up
    for pairs, detector_fn in (
        (SECTOR_LEADER_PAIRS, detect_sector_leader_follower_lag),
        (GOLD_MINER_CATCHUP_PAIRS, detect_gold_miner_catchup),
        (ENERGY_FX_EXPORTER_PAIRS, detect_energy_fx_exporter_catchup),
    ):
        for leader_key, follower_key in pairs:
            l_map = by_inst_time.get(leader_key) or {}
            f_map = by_inst_time.get(follower_key) or {}
            lv_map = by_inst_vol.get(leader_key) or {}
            times = sorted(set(l_map) & set(f_map))
            if len(times) < 24:
                continue
            for idx in range(12, len(times) - 6):
                t_prev, t_now, t_fwd = times[idx - 6], times[idx], times[idx + 6]
                lp0, lp1 = l_map[t_prev], l_map[t_now]
                fp0, fp1, fp_fwd = f_map[t_prev], f_map[t_now], f_map[t_fwd]
                if lp0 <= 0 or fp0 <= 0 or fp1 <= 0 or fp_fwd <= 0:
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
                )
                if sig is None:
                    continue
                f_ret_bps = ((fp_fwd - fp1) / fp1) * 10_000.0
                signed = f_ret_bps if sig.signal_type.endswith("_long") else -f_ret_bps
                dt = datetime.fromisoformat(t_now.replace(" ", "T")).replace(tzinfo=UTC)
                sp_f = by_inst_spread.get(follower_key, {}).get(t_now)
                _add_obs(sig.signal_type, follower_key, dt, signed, sp_f, [], horizon_minutes=30)
                if idx + 12 < len(times):
                    fp_fwd60 = f_map[times[idx + 12]]
                    if fp_fwd60 > 0:
                        f_ret60 = ((fp_fwd60 - fp1) / fp1) * 10_000.0
                        signed_60 = f_ret60 if sig.signal_type.endswith("_long") else -f_ret60
                        _add_obs(sig.signal_type, follower_key, dt, signed_60, sp_f, [], horizon_minutes=60)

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
            if idx - last_idx < 6:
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

    # 5. Wave 1/2 5m momentum-trap shadow on top-10 liquid TQBR equities
    for eq_key in TOP10_TQBR_SHADOW:
        bars = by_inst.get(eq_key) or []
        if len(bars) < 30:
            continue
        last_idx = -6
        for i in range(12, len(bars) - 6):
            if i - last_idx < 6:
                continue
            prev_bars = bars[i - 12 : i]
            cur = bars[i]
            prev_hi = max(float(b["h"]) for b in prev_bars)
            prev_lo = min(float(b["l"]) for b in prev_bars)
            o_px, h_px, l_px, c_px = float(cur["o"]), float(cur["h"]), float(cur["l"]), float(cur["c"])
            fwd_px = float(bars[i + 6]["c"])
            if min(o_px, h_px, l_px, c_px, fwd_px) <= 0:
                continue
            dt = datetime.fromisoformat(str(cur["bar_at"]).replace(" ", "T")).replace(tzinfo=UTC)
            raw_ret = ((fwd_px - c_px) / c_px) * 10_000.0
            sp_bps = by_inst_spread.get(eq_key, {}).get(str(cur["bar_at"]))
            if h_px > prev_hi and c_px < prev_hi and (h_px - max(o_px, c_px)) > abs(c_px - o_px):
                last_idx = i
                _add_obs("tqbr_bull_trap_short", eq_key, dt, -raw_ret, sp_bps, prev_bars, horizon_minutes=30)
                if i + 12 < len(bars) and float(bars[i + 12]["c"]) > 0:
                    r60 = ((float(bars[i + 12]["c"]) - c_px) / c_px) * 10_000.0
                    _add_obs("tqbr_bull_trap_short", eq_key, dt, -r60, sp_bps, prev_bars, horizon_minutes=60)
            elif l_px < prev_lo and c_px > prev_lo and (min(o_px, c_px) - l_px) > abs(c_px - o_px):
                last_idx = i
                _add_obs("tqbr_bear_trap_long", eq_key, dt, raw_ret, sp_bps, prev_bars, horizon_minutes=30)
                if i + 12 < len(bars) and float(bars[i + 12]["c"]) > 0:
                    r60 = ((float(bars[i + 12]["c"]) - c_px) / c_px) * 10_000.0
                    _add_obs("tqbr_bear_trap_long", eq_key, dt, r60, sp_bps, prev_bars, horizon_minutes=60)

    # 6. Historical live shadow events (global_commodity_lead_moex_lag etc.)
    rc = build_redis_client()
    if rc is not None:
        try:
            raw_events = rc.lrange("shadow:live:events", 0, 200) or []
            for raw_ev in raw_events:
                ev = json.loads(raw_ev.decode("utf-8") if isinstance(raw_ev, (bytes, bytearray)) else str(raw_ev))
                st = str(ev.get("signal_type") or "")
                if not st.startswith("global_commodity_lead"):
                    continue
                tk = str(ev.get("ticker") or "").upper()
                ep = float(ev.get("entry_price") or 0.0)
                at_raw = str(ev.get("at") or "")
                if ep <= 0 or not at_raw:
                    continue
                dt = datetime.fromisoformat(at_raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=UTC)
                inst_match = next((k for k in by_inst_time if k.startswith(f"{tk}_")), None)
                if not inst_match:
                    continue
                t_fwd_str = (dt + timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S")
                c_map = by_inst_time[inst_match]
                fwd_ts = next((t for t in sorted(c_map) if t >= t_fwd_str), None)
                if not fwd_ts:
                    continue
                raw_ret = ((c_map[fwd_ts] - ep) / ep) * 10_000.0
                signed = raw_ret if st.endswith("_long") else -raw_ret
                _add_obs(st, inst_match, dt, signed, None, [])
        except Exception as exc:
            logger.debug("Skipping shadow:live:events audit merge: %s", exc)

    from dataclasses import replace as _dc_replace

    all_sig_types = sorted(set(obs_by_type_30m) | set(obs_by_type_60m))
    verdicts = []
    for sig_type in all_sig_types:
        v30 = evaluate_shadow_detector(sig_type, obs_by_type_30m.get(sig_type) or ())
        obs60 = obs_by_type_60m.get(sig_type) or ()
        if obs60:
            v60 = evaluate_shadow_detector(sig_type, obs60)
            # Pick better whole-detector horizon (no per-trade peeking)
            if v60.n >= 20 and v60.net_avg_bps > v30.net_avg_bps:
                chosen = _dc_replace(
                    v60,
                    horizon_minutes=60,
                    net_avg_30m_bps=v30.net_avg_bps if v30.n else None,
                    net_avg_60m_bps=v60.net_avg_bps,
                )
            else:
                chosen = _dc_replace(
                    v30,
                    horizon_minutes=30,
                    net_avg_30m_bps=v30.net_avg_bps,
                    net_avg_60m_bps=v60.net_avg_bps,
                )
        else:
            chosen = _dc_replace(v30, horizon_minutes=30, net_avg_30m_bps=v30.net_avg_bps)
        verdicts.append(chosen)
    audited_at = datetime.now(tz=UTC).isoformat()
    policy = build_shadow_policy_state(verdicts, audited_at=audited_at)
    report: dict[str, object] = {
        "audited_at": audited_at,
        "window_days": days,
        "source": "market_reference_ticks",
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


def refresh_pattern_confidence_stats(*, days: int = 14) -> dict[str, dict[str, float | int]]:
    """Compute 14d rolling hit-rate & median minutes-to-peak per delivered signal_type."""
    from psycopg import connect
    from psycopg.rows import dict_row

    from tinvest_signal_engine.config import RuntimeSettings

    settings = RuntimeSettings.from_env(service_name="channel_performance")
    since = datetime.now(tz=UTC) - timedelta(days=days)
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
                LIMIT 500
                """,
                (since,),
            )
            sigs = cur.fetchall()
    finally:
        conn.close()

    if not sigs:
        return {}

    _, ch_db, _, _ = _clickhouse_config()
    by_type_hits: dict[str, list[bool]] = defaultdict(list)
    by_type_mins: dict[str, list[float]] = defaultdict(list)
    by_type_rets: dict[str, list[float]] = defaultdict(list)
    by_type_reg_hits: dict[tuple[str, str], list[bool]] = defaultdict(list)
    by_type_reg_mins: dict[tuple[str, str], list[float]] = defaultdict(list)
    by_type_reg_rets: dict[tuple[str, str], list[float]] = defaultdict(list)
    horizons_sec = (300, 900, 1800, 3600, 14400)

    for s in sigs[:180]:
        st = str(s["signal_type"])
        inst = str(s["instrument_id"])
        at = s["at"]
        if at.tzinfo is None:
            at = at.replace(tzinfo=UTC)
        payload = s["payload_json"] or {}
        if isinstance(payload, str):
            payload = json.loads(payload)
        reg_bucket = str(payload.get("market_regime_bucket") or "").upper()
        if reg_bucket not in {"TREND", "RANGE", "THIN_SESSION", "WEEKEND"}:
            msk = at + timedelta(hours=3)
            reg_bucket = normalize_market_regime_bucket(
                session_phase="WEEKEND_THIN" if msk.weekday() >= 5 else ("EVENING" if msk.hour >= 19 or msk.hour < 10 else "MAIN"),
            )
        direction = 1 if st.endswith("_long") else (-1 if st.endswith("_short") else 0)
        if direction == 0:
            d_raw = str(payload.get("direction") or "").lower()
            direction = 1 if d_raw in {"up", "long", "buy", "вверх"} else (-1 if d_raw in {"down", "short", "sell", "вниз"} else 0)
        if direction == 0:
            continue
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
                    toUnixTimestamp(event_at) - toUnixTimestamp(toDateTime('{t0}')) AS dt_s,
                    if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
                       (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
                       if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))) AS px
                FROM {ch_db}.market_reference_ticks
                WHERE instrument_id = '{safe_inst}'
                  AND event_at >= toDateTime('{t0}')
                  AND event_at <= toDateTime('{t1}')
                ORDER BY event_at
                LIMIT 500
                """
            )
        except Exception as exc:
            logger.debug("Skipping ClickHouse price lookup during phase6 audit: %s", exc)
            continue
        valid = [(int(p["dt_s"]), float(p["px"])) for p in pts if float(p["px"]) > 0]
        if len(valid) < 2:
            continue
        anchor = valid[0][1]
        best_ret = -1e9
        best_min = 0.0
        for h in horizons_sec:
            cand = next((px for dt_s, px in valid if dt_s >= h), None)
            if cand is None:
                continue
            ret = ((cand - anchor) / anchor) * 100.0 * direction
            if ret > best_ret:
                best_ret = ret
                best_min = h / 60.0
        if best_ret > -1e8:
            ret_bps = best_ret * 100.0
            is_win = best_ret > 0
            by_type_hits[st].append(is_win)
            by_type_rets[st].append(ret_bps)
            by_type_reg_hits[(st, reg_bucket)].append(is_win)
            by_type_reg_rets[(st, reg_bucket)].append(ret_bps)
            if is_win:
                by_type_mins[st].append(best_min)
                by_type_reg_mins[(st, reg_bucket)].append(best_min)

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
        regime_stats[st] = {"ALL": all_obj.to_dict()}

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
        regime_stats.setdefault(st, {})[reg_b] = reg_obj.to_dict()

    rc = build_redis_client()
    if rc is not None and stats:
        rc.set("patterns:stats:14d", json.dumps(stats, ensure_ascii=False), ex=129_600)
        rc.set("patterns:stats:regime:v1", json.dumps(regime_stats, ensure_ascii=False), ex=129_600)
    logger.info("Refreshed 14d pattern confidence stats: %s types", len(stats))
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

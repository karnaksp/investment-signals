"""Phase 6 continuous self-evaluation: Shadow Lab audit, 14d pattern stats, and watchdog."""

from __future__ import annotations

import json
import logging
import os
import re
from collections import defaultdict
from datetime import UTC, datetime, timedelta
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
from tinvest_signal_engine.services.market_pulse import build_redis_client

logger = logging.getLogger(__name__)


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


def run_shadow_promotion_audit(*, days: int = 14) -> dict[str, object]:
    """Evaluate shadow Russian-market patterns on live market_reference_ticks 5m bars."""
    _, ch_db, _, _ = _clickhouse_config()
    ch_db = _safe_ch_db(ch_db)
    since = (datetime.now(tz=UTC) - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    sql = f"""
    SELECT
        instrument_id,
        toStartOfFiveMinute(event_at) AS bar_at,
        argMin(px, event_at) AS o,
        max(px) AS h,
        min(px) AS l,
        argMax(px, event_at) AS c,
        count() AS v
    FROM (
        SELECT
            instrument_id,
            event_at,
            if(has_valid_book = 1 AND bid_price > 0 AND ask_price > bid_price,
               (toFloat64(bid_price) + toFloat64(ask_price)) / 2.0,
               if(last_price > 0, toFloat64(last_price), toFloat64(trade_price))) AS px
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
    for row in rows:
        inst = str(row["instrument_id"]).upper()
        by_inst[inst].append(row)
        t_str = str(row["bar_at"])
        by_inst_time[inst][t_str] = float(row["c"])
        by_inst_vol[inst][t_str] = float(row["v"])

    stats: dict[str, list[float]] = defaultdict(list)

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
                stats[sig.signal_type].append(signed)

    # 2. Dual-class ordinary/preferred spread dislocations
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
            # If long pref (ratio expected to drop) profit = -(r_fwd - r_now)/r_now
            spread_ret_bps = ((r_fwd - r_now) / r_now) * 10_000.0
            signed = -spread_ret_bps if sig.signal_type.endswith("_pref") else spread_ret_bps
            stats[sig.signal_type].append(signed)

    # 3. Sector leader-follower & 4. Split gold-miner vs energy/FX-exporter catch-up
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
                stats[sig.signal_type].append(signed)

    detectors = []
    for sig_type, rets in sorted(stats.items()):
        n = len(rets)
        pos = sum(1 for r in rets if r > 0)
        avg = sum(rets) / n if n else 0.0
        detectors.append(
            {
                "signal_type": sig_type,
                "n": n,
                "positive_rate_pct": round((pos / n) * 100.0, 1) if n else 0.0,
                "avg_return_bps": round(avg, 2),
                "gate_status": "CANDIDATE" if (n >= 20 and avg > 5.0) else "SHADOW",
            }
        )
    report: dict[str, object] = {
        "audited_at": datetime.now(tz=UTC).isoformat(),
        "window_days": days,
        "source": "market_reference_ticks",
        "instruments_scanned": len(by_inst),
        "detectors": detectors,
    }
    rc = build_redis_client()
    if rc is not None:
        rc.set("shadow:audit:latest", json.dumps(report, ensure_ascii=False), ex=172_800)
    logger.info("Shadow promotion audit done: %s detectors evaluated across %s instruments", len(detectors), len(by_inst))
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
    horizons_sec = (300, 900, 1800, 3600, 14400)

    for s in sigs[:120]:
        st = str(s["signal_type"])
        inst = str(s["instrument_id"])
        at = s["at"]
        if at.tzinfo is None:
            at = at.replace(tzinfo=UTC)
        payload = s["payload_json"] or {}
        if isinstance(payload, str):
            payload = json.loads(payload)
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
            by_type_hits[st].append(best_ret > 0)
            if best_ret > 0:
                by_type_mins[st].append(best_min)

    stats: dict[str, dict[str, float | int]] = {}
    for st, hits in by_type_hits.items():
        n = len(hits)
        wins = sum(1 for h in hits if h)
        stats[st] = {
            "n": n,
            "win_rate_pct": round((wins / n) * 100.0, 1) if n else 0.0,
            "median_minutes": round(float(median(by_type_mins[st])), 0) if by_type_mins[st] else 0.0,
        }
    rc = build_redis_client()
    if rc is not None and stats:
        rc.set("patterns:stats:14d", json.dumps(stats, ensure_ascii=False), ex=129_600)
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

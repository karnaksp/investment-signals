"""Phase 6 continuous self-evaluation: Shadow Lab audit and stack health watchdog."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import logging
import os

import httpx

from tinvest_signal_engine.adapters.news_hub import KEY_CLUSTERS_ZSET, RedisNewsHubStore
from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.config import load_secret
from tinvest_signal_engine.domain.indicators.moex_session_patterns import (
    detect_clearing_trap_rebound,
    detect_evening_thin_dislocation,
    detect_morning_open_gap_play,
)
from tinvest_signal_engine.services.market_pulse import build_redis_client

logger = logging.getLogger(__name__)


def run_shadow_promotion_audit(*, days: int = 14) -> dict[str, object]:
    """Evaluate shadow Russian-market patterns on ClickHouse 1m candles and cache report in Redis."""
    ch_url = (os.getenv("CLICKHOUSE_HTTP_URL") or "http://clickhouse:8123").strip()
    ch_db = (os.getenv("CLICKHOUSE_DATABASE") or os.getenv("CLICKHOUSE_DB") or "signal_engine").strip()
    ch_user = (os.getenv("CLICKHOUSE_USERNAME") or os.getenv("CLICKHOUSE_USER") or "investment_signals").strip()
    ch_pass = (os.getenv("CLICKHOUSE_PASSWORD") or load_secret("CLICKHOUSE_PASSWORD", service_name="channel_performance") or "").strip()

    since = (datetime.now(tz=timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    sql = f"""
    SELECT
        instrument_id,
        toStartOfFiveMinute(candle_at) AS bar_at,
        argMin(open_price, candle_at) AS o,
        max(high_price) AS h,
        min(low_price) AS l,
        argMax(close_price, candle_at) AS c,
        sum(volume) AS v
    FROM {ch_db}.scientific_candles_1m
    WHERE candle_at >= toDateTime('{since}')
    GROUP BY instrument_id, bar_at
    ORDER BY instrument_id, bar_at
    FORMAT JSONEachRow
    """
    resp = httpx.post(
        ch_url.rstrip("/"),
        params={"database": ch_db},
        content=sql.encode("utf-8"),
        auth=(ch_user, ch_pass),
        timeout=25.0,
        trust_env=False,
    )
    resp.raise_for_status()
    by_inst: dict[str, list[dict]] = defaultdict(list)
    for line in resp.text.splitlines():
        if line.strip():
            row = json.loads(line)
            by_inst[str(row["instrument_id"])].append(row)

    stats: dict[str, list[float]] = defaultdict(list)
    for inst, bars in by_inst.items():
        if len(bars) < 20:
            continue
        for i in range(12, len(bars) - 6):
            cur = bars[i]
            fwd = bars[i + 6]
            price = float(cur["c"])
            fwd_price = float(fwd["c"])
            if price <= 0 or fwd_price <= 0:
                continue
            dt = datetime.fromisoformat(str(cur["bar_at"]).replace(" ", "T")).replace(tzinfo=timezone.utc)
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
            ):
                if sig is None:
                    continue
                signed = raw_ret_bps if sig.signal_type.endswith("_long") else -raw_ret_bps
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
        "audited_at": datetime.now(tz=timezone.utc).isoformat(),
        "window_days": days,
        "detectors": detectors,
    }
    rc = build_redis_client()
    if rc is not None:
        rc.set("shadow:audit:latest", json.dumps(report, ensure_ascii=False), ex=172_800)
    logger.info("Shadow promotion audit done: %s detectors evaluated", len(detectors))
    return report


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
        "redis": "ok",
        "regime_fresh": regime is not None,
        "news_clusters": clusters,
        "feeds_ok": sum(1 for v in feeds.values() if v.startswith("ok")),
        "feeds_total": len(feeds),
        "llm_used": budget.total_used,
        "llm_limit": budget.daily_limit,
    }
    rc.set("stack:watchdog:latest", json.dumps(snapshot, ensure_ascii=False), ex=7200)
    logger.info("Stack watchdog: %s", json.dumps(snapshot, ensure_ascii=False))
    return snapshot

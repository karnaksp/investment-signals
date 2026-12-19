"""Offline ClickHouse replay summary for Phase 4 shadow Russian-market detectors."""

from __future__ import annotations

import json
import os
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx


def _query_clickhouse(base_url: str, db: str, user: str, password: str, sql: str) -> list[dict]:
    resp = httpx.post(
        base_url.rstrip("/"),
        params={"database": db},
        content=f"{sql} FORMAT JSONEachRow".encode("utf-8"),
        auth=(user, password),
        timeout=20.0,
        trust_env=False,
    )
    resp.raise_for_status()
    return [json.loads(line) for line in resp.text.splitlines() if line.strip()]


def main() -> int:
    from tinvest_signal_engine.domain.indicators.moex_session_patterns import (
        detect_clearing_trap_rebound,
        detect_evening_thin_dislocation,
        detect_morning_open_gap_play,
    )

    base_url = os.getenv("CLICKHOUSE_HTTP_URL", "http://clickhouse:8123")
    db = os.getenv("CLICKHOUSE_DATABASE", "signal_engine")
    user = os.getenv("CLICKHOUSE_USERNAME", "investment_signals")
    password = os.getenv("CLICKHOUSE_PASSWORD", "")
    if not password and os.getenv("CLICKHOUSE_PASSWORD_FILE"):
        password = Path(os.environ["CLICKHOUSE_PASSWORD_FILE"]).read_text().strip()

    days = int(os.getenv("SHADOW_BACKTEST_DAYS", "14"))
    since = (datetime.now(tz=timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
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
        FROM {db}.market_reference_ticks
        WHERE event_at >= toDateTime('{since}')
    )
    WHERE px > 0
    GROUP BY instrument_id, bar_at
    ORDER BY instrument_id, bar_at
    """
    rows = _query_clickhouse(base_url, db, user, password, sql)
    by_inst: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        by_inst[str(r["instrument_id"])].append(r)

    stats: dict[str, list[float]] = defaultdict(list)
    for inst, bars in by_inst.items():
        if len(bars) < 20:
            continue
        for i in range(12, len(bars) - 6):
            cur = bars[i]
            prev = bars[i - 1]
            fwd = bars[i + 6]  # +30m
            price = float(cur["c"])
            fwd_price = float(fwd["c"])
            prev_close = float(prev["c"])
            if price <= 0 or fwd_price <= 0 or prev_close <= 0:
                continue
            dt = datetime.fromisoformat(str(cur["bar_at"]).replace(" ", "T")).replace(tzinfo=timezone.utc)
            raw_ret_bps = ((fwd_price - price) / price) * 10_000.0
            # Evaluate session patterns against 30m forward return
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

    summary = []
    for sig_type, returns in sorted(stats.items()):
        n = len(returns)
        pos = sum(1 for r in returns if r > 0)
        avg = sum(returns) / n if n else 0.0
        summary.append({
            "signal_type": sig_type,
            "n": n,
            "positive_rate_pct": round((pos / n) * 100.0, 1) if n else 0.0,
            "avg_return_bps": round(avg, 2),
            "gate_status": "CANDIDATE" if (n >= 20 and avg > 5.0) else "SHADOW",
        })
    print(json.dumps({"window_days": days, "detectors": summary}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

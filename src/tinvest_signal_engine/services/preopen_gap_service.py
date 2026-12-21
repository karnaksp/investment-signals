"""Service computing & caching Pre-Open MOEX gap-fill probabilities and 09:45 MSK briefing."""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime, timedelta
from typing import Any

from tinvest_signal_engine.adapters.global_quotes import YahooGlobalQuotesAdapter
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.domain.market_regime import is_moex_holiday
from tinvest_signal_engine.domain.preopen_gap_predictor import (
    build_preopen_gap_forecasts,
    format_preopen_gaps_html,
)

logger = logging.getLogger(__name__)
KEY_GAP_HIST = "preopen:gap:hist:v1"


def _load_or_refresh_hist_gap_stats(rc: Any) -> dict[str, dict[str, float]]:
    if rc is not None:
        try:
            raw = rc.get(KEY_GAP_HIST)
            if raw:
                txt = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                parsed = json.loads(txt)
                if isinstance(parsed, dict) and parsed:
                    return parsed
        except Exception as exc:
            logger.debug("Ignored recoverable error: %s", type(exc).__name__)

    stats: dict[str, dict[str, float]] = {}
    try:
        from tinvest_signal_engine.services.phase6_audit import (
            _ch_query,
            _clickhouse_config,
            _safe_ch_db,
        )

        _, ch_db, _, _ = _clickhouse_config()
        ch_db = _safe_ch_db(ch_db)
        sql = f"""
        WITH daily AS (
            SELECT
                splitByChar('_', instrument_id)[1] AS tkr,
                toDate(event_at + toIntervalHour(3)) AS d,
                argMin(px, event_at) AS open_px,
                argMax(px, event_at) AS close_px,
                argMaxIf(px, event_at, event_at <= toDateTime(toDate(event_at + toIntervalHour(3))) + toIntervalHour(8)) AS px_1h
            FROM (
                SELECT
                    instrument_id,
                    event_at,
                    if(last_price > 0, toFloat64(last_price), toFloat64(trade_price)) AS px
                FROM {ch_db}.market_reference_ticks
                WHERE event_at >= now() - INTERVAL 30 DAY
                  AND last_price > 0
            )
            GROUP BY tkr, d
        ),
        paired AS (
            SELECT
                tkr,
                d,
                open_px,
                px_1h,
                lagInFrame(close_px, 1) OVER (PARTITION BY tkr ORDER BY d) AS prev_close
            FROM daily
        )
        SELECT
            tkr,
            count() AS n,
            round(countIf((open_px - prev_close) * (px_1h - open_px) < 0) * 100.0 / count(), 1) AS fill_rate_pct,
            round(countIf((open_px - prev_close) * (px_1h - open_px) > 0) * 100.0 / count(), 1) AS trend_rate_pct
        FROM paired
        WHERE prev_close > 0 AND px_1h > 0
          AND abs(open_px - prev_close) / prev_close >= 0.007
        GROUP BY tkr
        HAVING n >= 3
        FORMAT JSONEachRow
        """
        rows = _ch_query(sql)
        for row in rows:
            tkr = str(row.get("tkr") or "").upper()
            if tkr:
                stats[tkr] = {
                    "n": float(row.get("n") or 0),
                    "fill_rate_pct": float(row.get("fill_rate_pct") or 0),
                    "trend_rate_pct": float(row.get("trend_rate_pct") or 0),
                }
        if rc is not None and stats:
            rc.set(KEY_GAP_HIST, json.dumps(stats, ensure_ascii=False), ex=86_400)
    except Exception as exc:
        logger.debug("Gap history ClickHouse query skipped: %s", exc)
    return stats


def render_preopen_gaps_html(rc: Any) -> str:
    msk_now = datetime.now(tz=UTC) + timedelta(hours=3)
    quotes = ()
    if rc is not None:
        quotes = RedisMarketRegimeStore(rc).load_global_quotes()
    if not quotes:
        adapter = YahooGlobalQuotesAdapter()
        try:
            quotes = adapter.fetch_quotes()
        finally:
            adapter.close()
    hist = _load_or_refresh_hist_gap_stats(rc)
    forecasts = build_preopen_gap_forecasts(quotes, hist_gap_stats=hist, min_move_pct=0.6, always_show_top=True)
    return format_preopen_gaps_html(forecasts, trading_date_str=msk_now.date().isoformat())


def run_preopen_gap_briefing(*, send: bool = False) -> str | None:
    from tinvest_signal_engine.adapters.delivery_senders import telegram_http_client
    from tinvest_signal_engine.config import load_secret
    from tinvest_signal_engine.services.market_pulse import build_redis_client

    msk_now = datetime.now(tz=UTC) + timedelta(hours=3)
    if send and is_moex_holiday(msk_now.date()):
        return None
    rc = build_redis_client()
    quotes = RedisMarketRegimeStore(rc).load_global_quotes() if rc is not None else ()
    if not quotes:
        adapter = YahooGlobalQuotesAdapter()
        try:
            quotes = adapter.fetch_quotes()
        finally:
            adapter.close()
    hist = _load_or_refresh_hist_gap_stats(rc)
    forecasts = build_preopen_gap_forecasts(quotes, hist_gap_stats=hist, min_move_pct=0.8, always_show_top=False)
    if not forecasts:
        return None
    text_html = format_preopen_gaps_html(forecasts, trading_date_str=msk_now.date().isoformat())
    if send:
        token = (os.getenv("TELEGRAM_BOT_TOKEN") or load_secret("TELEGRAM_BOT_TOKEN", service_name="delivery_worker") or "").strip()
        chat_id = (os.getenv("TELEGRAM_CHAT_ID") or load_secret("TELEGRAM_CHAT_ID", service_name="delivery_worker") or "").strip()
        thread_raw = (os.getenv("TELEGRAM_MESSAGE_THREAD_ID") or load_secret("TELEGRAM_MESSAGE_THREAD_ID", service_name="delivery_worker") or "").strip()
        if token and chat_id:
            payload: dict[str, Any] = {
                "chat_id": chat_id,
                "text": text_html,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }
            if thread_raw:
                payload["message_thread_id"] = int(thread_raw)
            client = telegram_http_client()
            try:
                client.post(f"https://api.telegram.org/bot{token}/sendMessage", json=payload)
            finally:
                client.close()
    return text_html

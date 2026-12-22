"""Service computing & caching Pre-Open MOEX gap-fill probabilities and 06:45 MSK briefing."""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime, timedelta
from typing import Any

from tinvest_signal_engine.adapters.global_quotes import YahooGlobalQuotesAdapter
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.domain.market_regime import GlobalQuote, is_moex_holiday
from tinvest_signal_engine.domain.preopen_gap_predictor import (
    aggregate_hist_gap_stats,
    build_preopen_gap_forecasts,
    format_preopen_gaps_html,
)

logger = logging.getLogger(__name__)
KEY_GAP_HIST = "preopen:gap:hist:v2"


def _build_hist_gap_sql(ch_db: str) -> str:
    """Build ClickHouse SQL (without trailing FORMAT) for 90-day MOEX morning gap outcomes."""
    return f"""
        WITH bars AS (
            SELECT
                splitByChar('_', instrument_id)[1] AS raw_tkr,
                splitByChar('_', instrument_id)[2] AS cls,
                toDate(bucket + toIntervalHour(3)) AS d,
                bucket,
                sum_pv / sum_qty AS px
            FROM {ch_db}.features_trade_bar_1m
            WHERE bucket >= now() - INTERVAL 90 DAY
              AND sum_qty > 0
              AND sum_pv > 0
              AND toDayOfWeek(bucket + toIntervalHour(3)) <= 5
        ),
        daily_bounds AS (
            SELECT
                raw_tkr,
                cls,
                d,
                min(bucket) AS open_at,
                argMin(px, bucket) AS open_px,
                argMax(px, bucket) AS close_px
            FROM bars
            GROUP BY raw_tkr, cls, d
        ),
        daily_with_1h AS (
            SELECT
                b.raw_tkr AS raw_tkr,
                b.cls AS cls,
                b.d AS d,
                any(db.open_at) AS open_at,
                any(db.open_px) AS open_px,
                any(db.close_px) AS close_px,
                argMaxIf(b.px, b.bucket, b.bucket <= db.open_at + toIntervalMinute(60)) AS px_1h
            FROM bars AS b
            INNER JOIN daily_bounds AS db
                ON b.raw_tkr = db.raw_tkr AND b.cls = db.cls AND b.d = db.d
            GROUP BY b.raw_tkr, b.cls, b.d
        ),
        paired AS (
            SELECT
                raw_tkr,
                cls,
                d,
                open_at,
                open_px,
                px_1h,
                lagInFrame(close_px, 1) OVER (PARTITION BY raw_tkr, cls ORDER BY d) AS prev_close,
                dateDiff('day', lagInFrame(d, 1) OVER (PARTITION BY raw_tkr, cls ORDER BY d), d) AS day_gap
            FROM daily_with_1h
        )
        SELECT
            if(
                cls = 'SPBFUT',
                multiIf(
                    startsWith(raw_tkr, 'BM') OR startsWith(raw_tkr, 'BR'), 'BR',
                    startsWith(raw_tkr, 'IB') OR startsWith(raw_tkr, 'BT'), 'BTC',
                    substring(raw_tkr, 1, 2)
                ),
                raw_tkr
            ) AS tkr,
            count() AS n,
            round(countIf((open_px - prev_close) * (px_1h - open_px) < 0) * 100.0 / count(), 1) AS fill_rate_pct,
            round(countIf((open_px - prev_close) * (px_1h - open_px) > 0) * 100.0 / count(), 1) AS trend_rate_pct
        FROM paired
        WHERE prev_close > 0
          AND px_1h > 0
          AND toHour(open_at + toIntervalHour(3)) <= 9
          AND day_gap BETWEEN 1 AND 5
          AND abs(open_px - prev_close) / prev_close >= 0.005
        GROUP BY tkr
        HAVING n >= 1
    """


def _load_or_refresh_hist_gap_stats(rc: Any) -> dict[str, dict[str, float]]:
    if rc is not None:
        try:
            raw = rc.get(KEY_GAP_HIST)
            if raw:
                txt = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                parsed = json.loads(txt)
                if isinstance(parsed, dict) and parsed:
                    return aggregate_hist_gap_stats(parsed)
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
        rows = _ch_query(_build_hist_gap_sql(ch_db))
        raw_stats: dict[str, dict[str, float]] = {}
        for row in rows:
            tkr = str(row.get("tkr") or "").upper()
            if tkr:
                raw_stats[tkr] = {
                    "n": float(row.get("n") or 0),
                    "fill_rate_pct": float(row.get("fill_rate_pct") or 0),
                    "trend_rate_pct": float(row.get("trend_rate_pct") or 0),
                }
        stats = aggregate_hist_gap_stats(raw_stats)
        if rc is not None and stats:
            rc.set(KEY_GAP_HIST, json.dumps(stats, ensure_ascii=False), ex=86_400)
    except Exception as exc:
        logger.debug("Gap history ClickHouse query skipped: %s", exc)
    return stats


def _quotes_are_fresh(quotes: tuple[GlobalQuote, ...], *, max_age_minutes: int) -> bool:
    if not quotes:
        return False
    now_utc = datetime.now(tz=UTC)
    timestamps = [
        q.captured_at.replace(tzinfo=UTC) if q.captured_at.tzinfo is None else q.captured_at.astimezone(UTC)
        for q in quotes
        if q.captured_at is not None
    ]
    if not timestamps:
        return False
    return (now_utc - max(timestamps)).total_seconds() <= max_age_minutes * 60


def _load_fresh_global_quotes(rc: Any, *, max_age_minutes: int = 20) -> tuple[GlobalQuote, ...]:
    cached: tuple[GlobalQuote, ...] = ()
    if rc is not None:
        cached = tuple(RedisMarketRegimeStore(rc).load_global_quotes())
    if _quotes_are_fresh(cached, max_age_minutes=max_age_minutes):
        return cached
    adapter = YahooGlobalQuotesAdapter()
    try:
        fresh = tuple(adapter.fetch_quotes())
    except Exception as exc:
        logger.debug("Yahoo global quotes refresh skipped: %s", exc)
        fresh = ()
    finally:
        adapter.close()
    return fresh or cached


def render_preopen_gaps_html(rc: Any) -> str:
    msk_now = datetime.now(tz=UTC) + timedelta(hours=3)
    quotes = _load_fresh_global_quotes(rc, max_age_minutes=20)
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
    quotes = _load_fresh_global_quotes(rc, max_age_minutes=20)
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

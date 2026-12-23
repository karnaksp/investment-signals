"""Service computing & caching Pre-Open MOEX gap-fill probabilities and 06:45 MSK briefing."""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.adapters.global_quotes import YahooGlobalQuotesAdapter
from tinvest_signal_engine.adapters.redis_market_regime import RedisMarketRegimeStore
from tinvest_signal_engine.domain.market_regime import GlobalQuote, is_moex_holiday
from tinvest_signal_engine.domain.preopen_gap_predictor import (
    PREOPEN_GAP_BACKFILL_INSTRUMENTS,
    aggregate_hist_gap_stats,
    build_preopen_gap_forecasts,
    canonical_gap_root,
    format_preopen_gaps_html,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)
KEY_GAP_HIST = "preopen:gap:hist:v3"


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
            multiIf(
                cls = 'SPBDMFUT'
                    OR endsWith(upper(raw_tkr), 'PERPA')
                    OR endsWith(upper(raw_tkr), 'USDF')
                    OR upper(raw_tkr) IN ('SP500F', 'QQQF'),
                upper(raw_tkr),
                cls = 'SPBFUT',
                multiIf(
                    startsWith(raw_tkr, 'BM') OR startsWith(raw_tkr, 'BR'), 'BR',
                    startsWith(raw_tkr, 'IB') OR startsWith(raw_tkr, 'BT'), 'BTCUSDF',
                    substring(raw_tkr, 1, 2)
                ),
                upper(raw_tkr)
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


def _compute_gap_stats_from_hourly_bars(
    bars: Sequence[tuple[datetime, float, float]],
) -> dict[str, float] | None:
    """Compute morning-open gap fill/trend rates from ``(dt_utc, open_px, close_px)`` hourly bars."""
    by_day: dict[date, list[tuple[datetime, float, float]]] = {}
    for dt_raw, open_px, close_px in bars:
        if open_px <= 0 or close_px <= 0:
            continue
        dt_utc = dt_raw.replace(tzinfo=UTC) if dt_raw.tzinfo is None else dt_raw.astimezone(UTC)
        dt_msk = dt_utc + timedelta(hours=3)
        if dt_msk.weekday() >= 5:
            continue
        by_day.setdefault(dt_msk.date(), []).append((dt_utc, open_px, close_px))

    if len(by_day) < 2:
        return None

    days_sorted = sorted(by_day)
    daily_rows: list[tuple[date, datetime, float, float, float]] = []
    for d in days_sorted:
        day_bars = sorted(by_day[d], key=lambda item: item[0])
        open_at, open_px, _ = day_bars[0]
        close_px = day_bars[-1][2]
        cutoff = open_at + timedelta(minutes=60)
        within_1h = [item for item in day_bars if item[0] <= cutoff]
        px_1h = within_1h[-1][2] if within_1h else day_bars[0][2]
        daily_rows.append((d, open_at, open_px, close_px, px_1h))

    n = 0
    fills = 0
    trends = 0
    for idx in range(1, len(daily_rows)):
        prev_d, _, _, prev_close, _ = daily_rows[idx - 1]
        cur_d, open_at, open_px, _, px_1h = daily_rows[idx]
        day_gap = (cur_d - prev_d).days
        open_hr_msk = (open_at + timedelta(hours=3)).hour
        if open_hr_msk > 9 or not (1 <= day_gap <= 5):
            continue
        if prev_close <= 0 or px_1h <= 0:
            continue
        gap = open_px - prev_close
        if abs(gap) / prev_close < 0.005:
            continue
        n += 1
        outcome = gap * (px_1h - open_px)
        if outcome < 0:
            fills += 1
        elif outcome > 0:
            trends += 1

    if n == 0:
        return None
    return {
        "n": float(n),
        "fill_rate_pct": round(fills * 100.0 / n, 1),
        "trend_rate_pct": round(trends * 100.0 / n, 1),
    }


def _quotation_to_float(raw: Any) -> float:
    try:
        return float(raw.units) + float(raw.nano) / 1_000_000_000.0
    except (AttributeError, TypeError, ValueError):
        return 0.0


def _backfill_missing_gap_stats_from_tinvest(
    stats: dict[str, dict[str, float]],
) -> dict[str, dict[str, float]]:
    """Backfill 30-day hourly T-Invest candle gap stats for Neo/perpetual tickers with n < 5."""
    missing = [
        (ticker, class_code)
        for ticker, class_code in PREOPEN_GAP_BACKFILL_INSTRUMENTS
        if float((stats.get(canonical_gap_root(ticker)) or {}).get("n") or 0.0) < 5.0
    ]
    if not missing:
        return stats

    from tinvest_signal_engine.config import load_secret

    token = (
        os.getenv("TINVEST_TOKEN")
        or load_secret("TINVEST_TOKEN", service_name="dagster")
        or ""
    ).strip()
    if not token:
        return stats

    try:
        from tinkoff.invest import CandleInterval, Client, InstrumentIdType

        now_utc = datetime.now(tz=UTC)
        from_utc = now_utc - timedelta(days=30)
        with Client(token) as client:
            for ticker, class_code in missing:
                root = canonical_gap_root(ticker)
                try:
                    inst = client.instruments.future_by(
                        id_type=InstrumentIdType.INSTRUMENT_ID_TYPE_TICKER,
                        class_code=class_code,
                        id=ticker,
                    ).instrument
                    candles = client.market_data.get_candles(
                        instrument_id=inst.uid,
                        from_=from_utc,
                        to=now_utc,
                        interval=CandleInterval.CANDLE_INTERVAL_HOUR,
                    ).candles
                    bars = [
                        (c.time, _quotation_to_float(c.open), _quotation_to_float(c.close))
                        for c in candles
                    ]
                    computed = _compute_gap_stats_from_hourly_bars(bars)
                    if computed is not None and computed["n"] > float((stats.get(root) or {}).get("n") or 0.0):
                        stats[root] = computed
                except Exception as exc:
                    logger.debug("T-Invest gap backfill skipped for %s/%s: %s", ticker, class_code, exc)
    except Exception as exc:
        logger.debug("T-Invest gap backfill client unavailable: %s", exc)
    return stats


def _load_or_refresh_hist_gap_stats(rc: Any, *, allow_tinvest_backfill: bool = True) -> dict[str, dict[str, float]]:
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
    except Exception as exc:
        logger.debug("Gap history ClickHouse query skipped: %s", exc)

    if allow_tinvest_backfill:
        stats = _backfill_missing_gap_stats_from_tinvest(stats)

    if rc is not None and stats:
        try:
            rc.set(KEY_GAP_HIST, json.dumps(stats, ensure_ascii=False), ex=86_400)
        except Exception as exc:
            logger.debug("Ignored Redis cache set error: %s", type(exc).__name__)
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
                from tinvest_signal_engine.adapters.redis_audience_analytics import (
                    track_published_topic_post,
                )

                track_published_topic_post(
                    thread_id=int(thread_raw) if thread_raw else None,
                    category="briefing",
                    label="Предиктор утренних гэпов",
                )
            finally:
                client.close()
    return text_html

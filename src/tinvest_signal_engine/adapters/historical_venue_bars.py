"""Historical 5-minute bar loaders for T-Invest, Yahoo Finance, and OKX public REST."""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import httpx

from tinvest_signal_engine.application.cross_venue_backtest import (
    HistoricalBar,
    classify_us_equity_session,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

_YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
_OKX_HISTORY_CANDLES_URL = "https://www.okx.com/api/v5/market/history-candles"


def _quotation_to_float(raw: object) -> float:
    if raw is None:
        return 0.0
    units = float(getattr(raw, "units", 0) or 0)
    nano = float(getattr(raw, "nano", 0) or 0)
    return units + nano / 1_000_000_000.0


def load_tinvest_5m_bars(
    specs: Sequence[tuple[str, str, str]],
    *,
    start_utc: datetime,
    end_utc: datetime,
    token: str,
) -> dict[str, list[HistoricalBar]]:
    """Fetch 5m historical candles from T-Invest gRPC in 7-day chunks (1-day fallback)."""
    if not token or not specs:
        return {}
    from tinkoff.invest import CandleInterval, Client, InstrumentIdType

    results: dict[str, list[HistoricalBar]] = {}
    with Client(token) as client:
        for ticker, class_code, kind in specs:
            key = f"{ticker.upper()}_{class_code.upper()}"
            try:
                if kind == "share":
                    inst = client.instruments.share_by(
                        id_type=InstrumentIdType.INSTRUMENT_ID_TYPE_TICKER,
                        class_code=class_code,
                        id=ticker,
                    ).instrument
                else:
                    inst = client.instruments.future_by(
                        id_type=InstrumentIdType.INSTRUMENT_ID_TYPE_TICKER,
                        class_code=class_code,
                        id=ticker,
                    ).instrument
                uid = inst.uid
            except Exception as exc:
                logger.warning("T-Invest lookup failed for %s: %s", key, exc)
                continue

            bars_by_ts: dict[datetime, HistoricalBar] = {}
            chunk_start = start_utc
            while chunk_start < end_utc:
                chunk_end = min(chunk_start + timedelta(days=7), end_utc)
                try:
                    candles = client.market_data.get_candles(
                        instrument_id=uid,
                        from_=chunk_start,
                        to=chunk_end,
                        interval=CandleInterval.CANDLE_INTERVAL_5_MIN,
                    ).candles
                    for c in candles:
                        c_time = c.time.replace(tzinfo=UTC) if c.time.tzinfo is None else c.time.astimezone(UTC)
                        close_px = _quotation_to_float(c.close)
                        if close_px > 0:
                            avail = c_time + timedelta(minutes=5)
                            bars_by_ts[avail] = HistoricalBar(available_at=avail, close=close_px)
                    time.sleep(0.2)
                except Exception as exc:
                    logger.debug("7d chunk failed for %s (%s), retrying 1d chunks", key, exc)
                    day_cur = chunk_start
                    while day_cur < chunk_end:
                        day_next = min(day_cur + timedelta(days=1), chunk_end)
                        try:
                            candles = client.market_data.get_candles(
                                instrument_id=uid,
                                from_=day_cur,
                                to=day_next,
                                interval=CandleInterval.CANDLE_INTERVAL_5_MIN,
                            ).candles
                            for c in candles:
                                c_time = c.time.replace(tzinfo=UTC) if c.time.tzinfo is None else c.time.astimezone(UTC)
                                close_px = _quotation_to_float(c.close)
                                if close_px > 0:
                                    avail = c_time + timedelta(minutes=5)
                                    bars_by_ts[avail] = HistoricalBar(available_at=avail, close=close_px)
                        except Exception as day_exc:
                            logger.debug("1d chunk skipped for %s %s: %s", key, day_cur.date(), day_exc)
                        time.sleep(0.2)
                        day_cur = day_next
                chunk_start = chunk_end

            if bars_by_ts:
                results[key] = sorted(bars_by_ts.values(), key=lambda b: b.available_at)
    return results


def load_yahoo_5m_bars(
    symbols: Sequence[str],
    *,
    include_prepost: bool = True,
    us_equity_symbols: frozenset[str] = frozenset(),
    range_str: str = "60d",
) -> dict[str, list[HistoricalBar]]:
    """Fetch 5m historical candles from Yahoo Finance chart API."""
    results: dict[str, list[HistoricalBar]] = {}
    with httpx.Client(
        timeout=20.0,
        headers={"User-Agent": "Mozilla/5.0"},
        trust_env=False,
    ) as client:
        for sym in symbols:
            try:
                resp = client.get(
                    _YAHOO_CHART_URL.format(symbol=sym),
                    params={
                        "interval": "5m",
                        "range": range_str,
                        "includePrePost": "true" if include_prepost else "false",
                    },
                )
                if resp.status_code != 200:
                    logger.warning("Yahoo %s HTTP %s", sym, resp.status_code)
                    continue
                payload = resp.json()
                chart_res = ((payload.get("chart") or {}).get("result") or [None])[0]
                if not isinstance(chart_res, dict):
                    continue
                timestamps = chart_res.get("timestamp") or []
                quotes = ((chart_res.get("indicators") or {}).get("quote") or [{}])[0]
                closes = quotes.get("close") or []
                is_us = sym in us_equity_symbols
                bars_by_ts: dict[datetime, HistoricalBar] = {}
                for ts_raw, cl_raw in zip(timestamps, closes, strict=False):
                    if cl_raw is None or float(cl_raw) <= 0:
                        continue
                    bar_start = datetime.fromtimestamp(int(ts_raw), tz=UTC)
                    avail = bar_start + timedelta(minutes=5)
                    sess = classify_us_equity_session(bar_start) if is_us else ""
                    bars_by_ts[avail] = HistoricalBar(available_at=avail, close=float(cl_raw), session=sess)
                if bars_by_ts:
                    results[sym] = sorted(bars_by_ts.values(), key=lambda b: b.available_at)
            except Exception as exc:
                logger.warning("Yahoo load failed for %s: %s", sym, exc)
            time.sleep(0.15)
    return results


def load_okx_5m_bars(
    inst_ids: Sequence[str],
    *,
    start_utc: datetime,
    max_pages: int = 200,
) -> dict[str, list[HistoricalBar]]:
    """Paginate OKX public ``/market/history-candles`` 5m bars backwards until ``start_utc``."""
    target_ms = int(start_utc.timestamp() * 1000)
    results: dict[str, list[HistoricalBar]] = {}
    with httpx.Client(
        timeout=15.0,
        headers={"User-Agent": "Mozilla/5.0"},
        trust_env=False,
    ) as client:
        for inst_id in inst_ids:
            bars_by_ts: dict[datetime, HistoricalBar] = {}
            after_ms: str | None = None
            for _ in range(max_pages):
                params: dict[str, str | int] = {"instId": inst_id, "bar": "5m", "limit": 100}
                if after_ms is not None:
                    params["after"] = after_ms
                try:
                    resp = client.get(_OKX_HISTORY_CANDLES_URL, params=params)
                    if resp.status_code != 200:
                        break
                    data = resp.json().get("data") or []
                    if not data:
                        break
                    oldest_ms = None
                    for row in data:
                        if len(row) < 5:
                            continue
                        ts_ms = int(row[0])
                        close_px = float(row[4])
                        oldest_ms = ts_ms if oldest_ms is None else min(oldest_ms, ts_ms)
                        if close_px > 0:
                            avail = datetime.fromtimestamp(ts_ms / 1000.0, tz=UTC) + timedelta(minutes=5)
                            bars_by_ts[avail] = HistoricalBar(available_at=avail, close=close_px)
                    if oldest_ms is None or oldest_ms <= target_ms:
                        break
                    after_ms = str(oldest_ms)
                    time.sleep(0.12)
                except Exception as exc:
                    logger.warning("OKX history fetch error for %s: %s", inst_id, exc)
                    break
            if bars_by_ts:
                results[inst_id] = sorted(bars_by_ts.values(), key=lambda b: b.available_at)
    return results

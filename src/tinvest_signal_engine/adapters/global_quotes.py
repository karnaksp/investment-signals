"""Lightweight global benchmark quote adapter (Yahoo Finance public chart API)."""

from __future__ import annotations

import contextlib
import logging
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import httpx

from tinvest_signal_engine.application.market_regime import GlobalQuoteProviderPort
from tinvest_signal_engine.domain.market_regime import (
    GlobalQuote,
    is_global_quote_market_closed,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

DEFAULT_GLOBAL_SYMBOLS: tuple[tuple[str, str, str], ...] = (
    ("GC=F", "Золото (COMEX)", "USD"),
    ("SI=F", "Серебро (COMEX)", "USD"),
    ("PL=F", "Платина (NYMEX)", "USD"),
    ("PA=F", "Палладий (NYMEX)", "USD"),
    ("HG=F", "Медь (COMEX)", "USD"),
    ("BZ=F", "Brent (ICE)", "USD"),
    ("NG=F", "Газ Henry Hub", "USD"),
    ("ES=F", "S&P 500 fut", "USD"),
    ("NQ=F", "Nasdaq 100 fut", "USD"),
    ("BTC-USD", "Bitcoin (USD)", "USD"),
    ("ETH-USD", "Ethereum (USD)", "USD"),
    ("SOL-USD", "Solana (USD)", "USD"),
    ("XRP-USD", "Ripple (USD)", "USD"),
    ("TRX-USD", "Tron (USD)", "USD"),
    ("NVDA", "NVIDIA (US)", "USD"),
    ("TSLA", "Tesla (US)", "USD"),
    ("AMD", "AMD (US)", "USD"),
    ("AAPL", "Apple (US)", "USD"),
    ("AMZN", "Amazon (US)", "USD"),
    ("GOOGL", "Alphabet (US)", "USD"),
    ("MSTR", "Strategy (US)", "USD"),
    ("COIN", "Coinbase (US)", "USD"),
    ("INTC", "Intel (US)", "USD"),
    ("MU", "Micron (US)", "USD"),
    ("NBIS", "Nebius (US)", "USD"),
    ("HOOD", "Robinhood (US)", "USD"),
    ("NFLX", "Netflix (US)", "USD"),
    ("^HSI", "Hang Seng", "HKD"),
    ("^N225", "Nikkei 225", "JPY"),
    ("CNY=X", "USD/CNY", "CNY"),
    ("CNYRUB=X", "CNY/RUB", "RUB"),
)


class YahooGlobalQuotesAdapter(GlobalQuoteProviderPort):
    """Fetches global commodities, FX, and indices with per-symbol circuit breaker."""

    def __init__(
        self,
        *,
        symbols: Sequence[tuple[str, str, str]] = DEFAULT_GLOBAL_SYMBOLS,
        timeout_seconds: float = 5.0,
        failure_backoff_seconds: float = 180.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._symbols = tuple(symbols)
        self._timeout = timeout_seconds
        self._backoff = failure_backoff_seconds
        self._client = client or httpx.Client(
            timeout=timeout_seconds,
            headers={"User-Agent": "Mozilla/5.0"},
            follow_redirects=True,
            trust_env=False,
        )
        self._skip_until: dict[str, float] = {}
        self._failures: dict[str, int] = {}

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def fetch_quotes(self) -> tuple[GlobalQuote, ...]:
        now = datetime.now(tz=UTC)
        now_mono = time.monotonic()
        results: list[GlobalQuote] = []
        for symbol, label_ru, currency in self._symbols:
            if now_mono < self._skip_until.get(symbol, 0.0):
                continue
            quote = self._fetch_one(symbol, label_ru, currency, now)
            if quote is not None:
                self._failures.pop(symbol, None)
                self._skip_until.pop(symbol, None)
                results.append(quote)
            else:
                fails = self._failures.get(symbol, 0) + 1
                self._failures[symbol] = fails
                delay = min(900.0, self._backoff * (2 ** min(fails - 1, 3)))
                self._skip_until[symbol] = now_mono + delay
        return tuple(results)

    def _fetch_one(
        self, symbol: str, label_ru: str, currency: str, now: datetime
    ) -> GlobalQuote | None:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?interval=1d&range=5d"
        try:
            resp = self._client.get(url)
            if resp.status_code != 200:
                logger.debug("Global quote %s HTTP %s", symbol, resp.status_code)
                return None
            payload = resp.json()
            chart_result = (payload.get("chart") or {}).get("result") or []
            if not chart_result:
                return None
            meta = chart_result[0].get("meta") or {}
            import math

            price = meta.get("regularMarketPrice")
            if price is None:
                return None
            price_f = float(price)
            if not math.isfinite(price_f) or price_f <= 0:
                return None
            prev = meta.get("chartPreviousClose") or meta.get("previousClose")
            # Prefer last non-null prior close from daily closes series when available
            closes = (
                ((chart_result[0].get("indicators") or {}).get("quote") or [{}])[0]
                .get("close")
                or []
            )
            valid_closes = [
                float(c)
                for c in closes
                if c is not None and not isinstance(c, bool) and math.isfinite(float(c)) and float(c) > 0
            ]
            prev_f = (
                float(prev)
                if prev is not None and not isinstance(prev, bool) and math.isfinite(float(prev)) and float(prev) > 0
                else None
            )
            ref_close = (
                valid_closes[-2]
                if len(valid_closes) >= 2
                else prev_f
            )
            rt_raw = meta.get("regularMarketTime")
            market_time: datetime | None = None
            if rt_raw is not None and not isinstance(rt_raw, bool):
                rt_val = float(rt_raw)
                if math.isfinite(rt_val) and rt_val > 0:
                    market_time = datetime.fromtimestamp(int(rt_val), tz=UTC)
            exch_tz = str(meta.get("exchangeTimezoneName") or "").strip() or None
            market_closed = is_global_quote_market_closed(
                symbol, market_time, now, exchange_tz=exch_tz
            )
            change_pct = (
                None
                if market_closed
                else (
                    ((price_f - ref_close) / ref_close) * 100.0
                    if ref_close and ref_close > 0
                    else None
                )
            )
            return GlobalQuote(
                symbol=symbol,
                label_ru=label_ru,
                price=price_f,
                change_pct=change_pct,
                currency=currency,
                source="yahoo",
                captured_at=now,
                market_time=market_time,
                market_closed=market_closed,
            )
        except Exception as exc:
            logger.debug("Global quote fetch failed for %s: %s", symbol, exc)
            return None

    def fetch_intraday_15m_series(
        self,
        symbols: Sequence[str],
        *,
        range_str: str = "5d",
    ) -> dict[str, tuple[tuple[datetime, float], ...]]:
        """Fetch intraday 15m close series (including pre/post) for overnight delta calculation."""
        import math

        out: dict[str, tuple[tuple[datetime, float], ...]] = {}
        for symbol in symbols:
            url = (
                f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
                f"?interval=15m&range={range_str}&includePrePost=true"
            )
            try:
                resp = self._client.get(url)
                if resp.status_code != 200:
                    continue
                payload = resp.json()
                chart_result = (payload.get("chart") or {}).get("result") or []
                if not chart_result:
                    continue
                ts_list = chart_result[0].get("timestamp") or []
                closes = (
                    ((chart_result[0].get("indicators") or {}).get("quote") or [{}])[0]
                    .get("close")
                    or []
                )
                pts: list[tuple[datetime, float]] = []
                for ts_raw, cl_raw in zip(ts_list, closes, strict=False):
                    if cl_raw is None or isinstance(cl_raw, bool):
                        continue
                    px = float(cl_raw)
                    if not math.isfinite(px) or px <= 0:
                        continue
                    pts.append((datetime.fromtimestamp(int(ts_raw), tz=UTC), px))
                if pts:
                    out[symbol] = tuple(pts)
            except Exception as exc:
                logger.debug("Yahoo 15m series fetch failed for %s: %s", symbol, exc)
        return out

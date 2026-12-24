"""Yahoo Finance intraday commodity bars adapter with short Redis caching."""

from __future__ import annotations

import json
import logging
import math
from typing import Any

import httpx

logger = logging.getLogger(__name__)

_YAHOO_TF_SPECS: dict[str, tuple[str, str, int]] = {
    "1d": ("5m", "2d", 5),
    "3d": ("15m", "5d", 15),
    "7d": ("30m", "10d", 30),
}
_CACHE_TTL_SECONDS = 120


def _parse_yahoo_chart_bars(payload: dict[str, Any] | None) -> list[tuple[int, float, float, float, float, float]]:
    if not isinstance(payload, dict):
        return []
    chart = payload.get("chart")
    if not isinstance(chart, dict):
        return []
    results = chart.get("result")
    if not isinstance(results, list) or not results:
        return []
    first = results[0]
    if not isinstance(first, dict):
        return []
    timestamps = first.get("timestamp")
    indicators = first.get("indicators")
    if not isinstance(timestamps, list) or not isinstance(indicators, dict):
        return []
    quotes = indicators.get("quote")
    if not isinstance(quotes, list) or not quotes or not isinstance(quotes[0], dict):
        return []
    q0 = quotes[0]
    opens = q0.get("open") or []
    highs = q0.get("high") or []
    lows = q0.get("low") or []
    closes = q0.get("close") or []
    volumes = q0.get("volume") or []

    bars: list[tuple[int, float, float, float, float, float]] = []
    for idx, ts_raw in enumerate(timestamps):
        if ts_raw is None:
            continue
        c_raw = closes[idx] if idx < len(closes) else None
        if c_raw is None:
            continue
        try:
            ts_sec = int(ts_raw)
            c = float(c_raw)
            o_raw = opens[idx] if idx < len(opens) else None
            h_raw = highs[idx] if idx < len(highs) else None
            l_raw = lows[idx] if idx < len(lows) else None
            v_raw = volumes[idx] if idx < len(volumes) else None
            o = float(o_raw) if o_raw is not None else c
            h = float(h_raw) if h_raw is not None else max(o, c)
            lo = float(l_raw) if l_raw is not None else min(o, c)
            v = float(v_raw) if v_raw is not None else 0.0
        except (TypeError, ValueError):
            continue
        if ts_sec <= 0 or c <= 0 or not all(math.isfinite(x) for x in (o, h, lo, c, v)):
            continue
        bars.append((ts_sec, o if o > 0 else c, max(h, o, c), min(lo if lo > 0 else min(o, c), o, c), c, max(0.0, v)))
    return bars


def fetch_yahoo_commodity_bars(
    yahoo_symbol: str,
    *,
    timeframe: str = "1d",
    rc: Any = None,
    timeout_seconds: float = 6.0,
    client: httpx.Client | None = None,
) -> tuple[list[tuple[int, float, float, float, float, float]], int]:
    """Fetch historical commodity OHLCV bars from Yahoo Finance with 120s Redis cache."""
    tf = (timeframe or "1d").strip().lower()
    interval, rng, base_bm = _YAHOO_TF_SPECS.get(tf, _YAHOO_TF_SPECS["1d"])
    sym = (yahoo_symbol or "").strip()
    if not sym:
        return [], base_bm

    cache_key = f"chart:global_yh:v1:{sym}:{tf}"
    if rc is not None:
        try:
            raw = rc.get(cache_key)
            if raw:
                txt = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                parsed = json.loads(txt)
                if isinstance(parsed, list) and parsed:
                    cached_bars = [
                        (int(b[0]), float(b[1]), float(b[2]), float(b[3]), float(b[4]), float(b[5]))
                        for b in parsed
                        if isinstance(b, list) and len(b) >= 6
                    ]
                    if cached_bars:
                        return cached_bars, base_bm
        except Exception as exc:
            logger.debug("Yahoo bars Redis cache read skipped for %s: %s", sym, type(exc).__name__)

    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
    owns_client = client is None
    http = client or httpx.Client(
        timeout=timeout_seconds,
        headers={"User-Agent": "Mozilla/5.0"},
        trust_env=False,
    )
    try:
        resp = http.get(url, params={"interval": interval, "range": rng})
        if resp.status_code != 200:
            logger.debug("Yahoo commodity bars %s HTTP %s", sym, resp.status_code)
            return [], base_bm
        bars = _parse_yahoo_chart_bars(resp.json())
    except Exception as exc:
        logger.debug("Yahoo commodity bars %s failed: %s", sym, exc)
        return [], base_bm
    finally:
        if owns_client:
            http.close()

    if bars and rc is not None:
        try:
            rc.set(cache_key, json.dumps(bars, separators=(",", ":")), ex=_CACHE_TTL_SECONDS)
        except Exception as exc:
            logger.debug("Yahoo bars Redis cache write skipped for %s: %s", sym, type(exc).__name__)
    return bars, base_bm

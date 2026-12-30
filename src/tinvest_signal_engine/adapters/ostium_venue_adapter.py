"""Ostium public WebSocket snapshot adapter for sub-second EU/Asia indices and spot benchmarks."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from datetime import UTC, datetime
from typing import Any

from tinvest_signal_engine.domain.global_venues import (
    ExternalOrderbookSummary,
    ExternalVenueQuote,
)

logger = logging.getLogger(__name__)

OSTIUM_PRICES_WS_URL = "wss://builder.ostium.io/v1/prices/stream"

# Only unique non-duplicate Europe/Asia indices & spot benchmarks.
OSTIUM_TARGET_FEEDS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "DAX/EUR": ("index", "DAX 40 реалтайм (Ostium)", ()),
    "NIK/JPY": ("index", "Nikkei 225 реалтайм (Ostium)", ()),
    "HSI/HKD": ("index", "Hang Seng реалтайм (Ostium)", ()),
    "FTSE/GBP": ("index", "FTSE 100 реалтайм (Ostium)", ()),
    "BRENT/USD": ("energy", "Brent спот реалтайм (Ostium)", ("BR", "LKOH", "ROSN")),
    "HG/USD": ("metals", "Медь спот реалтайм (Ostium)", ("CE", "GMKN")),
}


def _opt_float(raw: object) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


def parse_ostium_tick_item(
    item: dict[str, Any],
    *,
    captured_at: str = "",
) -> ExternalVenueQuote | None:
    """Parse one Ostium WebSocket price item into an ``ExternalVenueQuote``."""
    base = str(item.get("from") or "").strip().upper()
    quote = str(item.get("to") or "").strip().upper()
    if not base or not quote:
        return None
    sym = f"{base}/{quote}"
    meta = OSTIUM_TARGET_FEEDS.get(sym)
    if meta is None:
        return None
    asset_group, label_ru, local_tickers = meta
    mid = _opt_float(item.get("mid"))
    bid = _opt_float(item.get("bid"))
    ask = _opt_float(item.get("ask"))
    price = mid if (mid is not None and mid > 0) else (
        ((bid + ask) * 0.5) if (bid and ask and bid > 0 and ask > 0) else None
    )
    if price is None or price <= 0:
        return None

    orderbook: ExternalOrderbookSummary | None = None
    if bid is not None and ask is not None and bid > 0 and ask >= bid:
        spread_bps = ((ask - bid) / price) * 10_000.0
        orderbook = ExternalOrderbookSummary(
            bid_price=bid,
            ask_price=ask,
            spread_bps=round(spread_bps, 2),
            bid_notional_top5=0.0,
            ask_notional_top5=0.0,
            obi_top5=0.0,
            bid_notional_top20=0.0,
            ask_notional_top20=0.0,
            obi_top20=0.0,
        )

    is_open = bool(item.get("isMarketOpen"))
    ts_raw = _opt_float(item.get("timestampSeconds")) or _opt_float(item.get("timestamp"))
    ts_iso = captured_at or datetime.now(tz=UTC).isoformat()
    if ts_raw is not None and ts_raw > 0:
        ts_sec = ts_raw / 1000.0 if ts_raw > 1e11 else ts_raw
        try:
            ts_iso = datetime.fromtimestamp(ts_sec, tz=UTC).isoformat()
        except (OSError, OverflowError, ValueError):
            pass

    return ExternalVenueQuote(
        venue="OSTIUM",
        symbol=sym,
        asset_group=asset_group,
        local_tickers=local_tickers,
        label_ru=label_ru,
        price=price,
        orderbook=orderbook,
        update_mode="open" if is_open else "closed",
        captured_at=ts_iso,
    )


def parse_ostium_message(
    raw_message: str | bytes,
    *,
    captured_at: str = "",
) -> list[ExternalVenueQuote]:
    """Parse one raw JSON WebSocket frame from Ostium into target quotes."""
    try:
        payload = json.loads(raw_message)
    except (TypeError, ValueError):
        return []
    rows: list[Any]
    if isinstance(payload, list):
        rows = payload
    elif isinstance(payload, dict):
        data = payload.get("data")
        if isinstance(data, list):
            rows = data
        elif isinstance(data, dict):
            rows = [data]
        else:
            rows = [payload]
    else:
        return []

    parsed: list[ExternalVenueQuote] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        quote = parse_ostium_tick_item(row, captured_at=captured_at)
        if quote is not None:
            parsed.append(quote)
    return parsed


class OstiumVenueAdapter:
    """Bounded WebSocket snapshot reader for Ostium EU/Asia indices and spot benchmarks."""

    def __init__(
        self,
        *,
        ws_url: str = OSTIUM_PRICES_WS_URL,
        timeout_seconds: float = 4.5,
    ) -> None:
        self._ws_url = ws_url
        self._timeout_seconds = timeout_seconds

    def close(self) -> None:
        return None

    async def _collect_async(self) -> tuple[ExternalVenueQuote, ...]:
        try:
            import websockets
        except ImportError:
            logger.debug("websockets package unavailable; skipping Ostium feed")
            return ()

        collected: dict[str, ExternalVenueQuote] = {}
        target_count = len(OSTIUM_TARGET_FEEDS)
        deadline = time.monotonic() + self._timeout_seconds
        now_iso = datetime.now(tz=UTC).isoformat()

        async with websockets.connect(
            self._ws_url,
            open_timeout=min(self._timeout_seconds, 4.0),
            close_timeout=1.0,
        ) as ws:
            while len(collected) < target_count:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
                except TimeoutError:
                    break
                for quote in parse_ostium_message(raw, captured_at=now_iso):
                    collected[quote.symbol] = quote
        return tuple(collected.values())

    def fetch_quotes(self) -> tuple[ExternalVenueQuote, ...]:
        try:
            return asyncio.run(self._collect_async())
        except Exception as exc:
            logger.debug("Ostium WS snapshot error: %s", exc)
            return ()

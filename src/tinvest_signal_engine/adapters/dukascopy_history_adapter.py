"""Dukascopy public ``.bi5`` historical tick archive adapter (for backtests / Labs only)."""

from __future__ import annotations

import contextlib
import logging
import lzma
import struct
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import httpx

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

DUKASCOPY_DATAFEED_BASE_URL = "https://datafeed.dukascopy.com/datafeed"
_TICK_STRUCT = struct.Struct(">IIIff")  # ms_offset, ask_int, bid_int, ask_vol, bid_vol

# symbol -> price divisor (raw uint32 / scale = price)
DUKASCOPY_SYMBOLS: dict[str, float] = {
    "XAUUSD": 1000.0,
    "XAGUSD": 1000.0,
    "BRENTCMDUSD": 1000.0,
    "LIGHTCMDUSD": 1000.0,
    "GASCMDUSD": 1000.0,
    "COPPERCMDUSD": 1000.0,
    "DEUIDXEUR": 1000.0,
    "JPNIDXJPY": 1000.0,
    "USA500IDXUSD": 1000.0,
    "USATECHIDXUSD": 1000.0,
}


@dataclass(frozen=True, slots=True)
class DukascopyTick:
    timestamp: datetime
    bid: float
    ask: float
    bid_volume: float
    ask_volume: float

    @property
    def mid(self) -> float:
        return (self.bid + self.ask) * 0.5


@dataclass(frozen=True, slots=True)
class DukascopyMinuteBar:
    bucket_start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    tick_count: int


def build_bi5_url(
    symbol: str,
    hour_utc: datetime,
    *,
    base_url: str = DUKASCOPY_DATAFEED_BASE_URL,
) -> str:
    """Build Dukascopy ``.bi5`` URL (note: month is 0-indexed in Dukascopy archive)."""
    dt = hour_utc.astimezone(UTC) if hour_utc.tzinfo is not None else hour_utc.replace(tzinfo=UTC)
    month_zero_indexed = dt.month - 1
    return (
        f"{base_url.rstrip('/')}/{symbol.upper()}/"
        f"{dt.year:04d}/{month_zero_indexed:02d}/{dt.day:02d}/{dt.hour:02d}h_ticks.bi5"
    )


def decode_bi5_ticks(
    raw_bytes: bytes,
    hour_start_utc: datetime,
    price_scale: float = 1000.0,
) -> tuple[DukascopyTick, ...]:
    """Decompress LZMA ``.bi5`` payload into immutable ``DukascopyTick`` records."""
    if not raw_bytes:
        return ()
    if price_scale <= 0:
        raise ValueError("price_scale must be positive")
    base_dt = (
        hour_start_utc.astimezone(UTC)
        if hour_start_utc.tzinfo is not None
        else hour_start_utc.replace(tzinfo=UTC)
    )
    base_dt = base_dt.replace(minute=0, second=0, microsecond=0)
    decompressed = lzma.decompress(raw_bytes)
    if not decompressed:
        return ()

    stride = _TICK_STRUCT.size
    usable = (len(decompressed) // stride) * stride
    ticks: list[DukascopyTick] = []
    for ms_offset, ask_raw, bid_raw, ask_vol, bid_vol in _TICK_STRUCT.iter_unpack(
        decompressed[:usable]
    ):
        ticks.append(
            DukascopyTick(
                timestamp=base_dt + timedelta(milliseconds=int(ms_offset)),
                bid=bid_raw / price_scale,
                ask=ask_raw / price_scale,
                bid_volume=float(bid_vol),
                ask_volume=float(ask_vol),
            )
        )
    return tuple(ticks)


def aggregate_ticks_to_1m_bars(ticks: Sequence[DukascopyTick]) -> tuple[DukascopyMinuteBar, ...]:
    """Aggregate tick records into UTC 1-minute OHLCV mid-price bars."""
    if not ticks:
        return ()
    ordered = sorted(ticks, key=lambda t: t.timestamp)
    bars: list[DukascopyMinuteBar] = []
    cur_bucket: datetime | None = None
    op = hi = lo = cl = vol = 0.0
    cnt = 0

    for tick in ordered:
        bucket = tick.timestamp.replace(second=0, microsecond=0)
        mid = tick.mid
        tvol = max(tick.bid_volume, 0.0) + max(tick.ask_volume, 0.0)
        if cur_bucket is None or bucket != cur_bucket:
            if cur_bucket is not None:
                bars.append(
                    DukascopyMinuteBar(
                        bucket_start=cur_bucket,
                        open=op,
                        high=hi,
                        low=lo,
                        close=cl,
                        volume=round(vol, 6),
                        tick_count=cnt,
                    )
                )
            cur_bucket = bucket
            op = hi = lo = cl = mid
            vol = tvol
            cnt = 1
        else:
            if mid > hi:
                hi = mid
            if mid < lo:
                lo = mid
            cl = mid
            vol += tvol
            cnt += 1

    if cur_bucket is not None:
        bars.append(
            DukascopyMinuteBar(
                bucket_start=cur_bucket,
                open=op,
                high=hi,
                low=lo,
                close=cl,
                volume=round(vol, 6),
                tick_count=cnt,
            )
        )
    return tuple(bars)


class DukascopyHistoryAdapter:
    """On-demand historical tick fetcher for Alpha/Swing Lab backtests (not used in live loop)."""

    def __init__(
        self,
        *,
        base_url: str = DUKASCOPY_DATAFEED_BASE_URL,
        timeout_seconds: float = 15.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._base_url = base_url
        self._client = client or httpx.Client(
            timeout=timeout_seconds,
            headers={"User-Agent": "Mozilla/5.0"},
            trust_env=False,
        )

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def fetch_hour_ticks(
        self,
        symbol: str,
        hour_utc: datetime,
        *,
        price_scale: float | None = None,
    ) -> tuple[DukascopyTick, ...]:
        sym = symbol.strip().upper()
        scale = price_scale if price_scale is not None else DUKASCOPY_SYMBOLS.get(sym, 1000.0)
        url = build_bi5_url(sym, hour_utc, base_url=self._base_url)
        try:
            resp = self._client.get(url)
            if resp.status_code == 404 or not resp.content:
                return ()
            if resp.status_code != 200:
                logger.debug("Dukascopy %s HTTP %s", sym, resp.status_code)
                return ()
            return decode_bi5_ticks(resp.content, hour_utc, price_scale=scale)
        except Exception as exc:
            logger.debug("Dukascopy %s error: %s", sym, exc)
            return ()

    def fetch_hour_1m_bars(
        self,
        symbol: str,
        hour_utc: datetime,
        *,
        price_scale: float | None = None,
    ) -> tuple[DukascopyMinuteBar, ...]:
        return aggregate_ticks_to_1m_bars(
            self.fetch_hour_ticks(symbol, hour_utc, price_scale=price_scale)
        )

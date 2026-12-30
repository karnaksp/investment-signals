"""Finnhub Free WebSocket adapter for official US cash-equity real-time trades."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
from collections import deque
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tinvest_signal_engine.domain.global_venues import (
    ExternalTapeSummary,
    ExternalVenueQuote,
)

logger = logging.getLogger(__name__)

FINNHUB_WS_URL = "wss://ws.finnhub.io"
DEFAULT_FINNHUB_KEY_FILE = (
    "/var/lib/investment-signals-pro/signalctl/runtime-secrets/delivery-worker/finnhub-api-key"
)

# ticker -> (label_ru, local_tickers)
FINNHUB_US_SYMBOLS: dict[str, tuple[str, tuple[str, ...]]] = {
    "NVDA": ("NVIDIA (Finnhub US)", ("NVDAperpA",)),
    "TSLA": ("Tesla (Finnhub US)", ("TSLAperpA",)),
    "AMD": ("AMD (Finnhub US)", ("AMDperpA",)),
    "AAPL": ("Apple (Finnhub US)", ("AAPLperpA",)),
    "AMZN": ("Amazon (Finnhub US)", ("AMZNperpA",)),
    "GOOGL": ("Alphabet (Finnhub US)", ("GOOGLperpA",)),
    "MSTR": ("Strategy (Finnhub US)", ("MSTRperpA",)),
    "COIN": ("Coinbase (Finnhub US)", ("COINperpA",)),
    "INTC": ("Intel (Finnhub US)", ("INTCperpA",)),
    "MU": ("Micron (Finnhub US)", ("MUperpA",)),
    "NBIS": ("Nebius (Finnhub US)", ("NBISperpA",)),
    "HOOD": ("Robinhood (Finnhub US)", ("HOODperpA",)),
    "NFLX": ("Netflix (Finnhub US)", ("NFLXperpA",)),
    "SPY": ("SPY ETF (Finnhub US)", ("SP500F",)),
    "QQQ": ("QQQ ETF (Finnhub US)", ("QQQF",)),
}


def load_finnhub_api_key(key_file: str | Path | None = None) -> str:
    """Resolve Finnhub API key from env or secret file without logging its value."""
    env_key = os.getenv("FINNHUB_API_KEY", "").strip()
    if env_key:
        return env_key
    target = Path(key_file or os.getenv("FINNHUB_API_KEY_FILE") or DEFAULT_FINNHUB_KEY_FILE)
    try:
        if target.is_file():
            return target.read_text(encoding="utf-8").strip()
    except OSError:
        return ""
    return ""


class FinnhubVenueAdapter:
    """Background daemon streaming official Finnhub US equity trades into a 60s tape buffer."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        key_file: str | Path | None = None,
        ws_url: str = FINNHUB_WS_URL,
        window_seconds: float = 60.0,
        max_trades_per_symbol: int = 500,
    ) -> None:
        self._api_key = api_key.strip() if api_key is not None else load_finnhub_api_key(key_file)
        self._ws_url = ws_url
        self._window_seconds = max(10.0, window_seconds)
        self._max_trades = max(50, max_trades_per_symbol)
        self._lock = threading.Lock()
        # symbol -> deque[(ts_epoch, price, volume, is_buy_tick)]
        self._trades: dict[str, deque[tuple[float, float, float, bool]]] = {}
        self._last_price: dict[str, tuple[float, float]] = {}
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def is_configured(self) -> bool:
        return bool(self._api_key)

    def start(self) -> None:
        if not self.is_configured():
            return
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            thread = threading.Thread(
                target=self._run_thread,
                name="finnhub-ws-feed",
                daemon=True,
            )
            self._thread = thread
            thread.start()

    def close(self) -> None:
        self._stop.set()

    def record_trade_event(self, payload: dict[str, Any]) -> int:
        """Ingest one Finnhub ``{"type": "trade", "data": [...]}`` message."""
        if payload.get("type") != "trade":
            return 0
        rows = payload.get("data")
        if not isinstance(rows, list):
            return 0
        ingested = 0
        with self._lock:
            for row in rows:
                if not isinstance(row, dict):
                    continue
                sym = str(row.get("s") or "").strip().upper()
                if sym not in FINNHUB_US_SYMBOLS:
                    continue
                try:
                    px = float(row.get("p"))  # type: ignore[arg-type]
                    vol = float(row.get("v") or 0.0)
                    ts_ms = float(row.get("t") or 0.0)
                except (TypeError, ValueError):
                    continue
                if px <= 0 or vol < 0:
                    continue
                ts_sec = ts_ms / 1000.0 if ts_ms > 1e11 else (ts_ms if ts_ms > 0 else time.time())
                prev = self._last_price.get(sym)
                is_buy = True if prev is None else (px >= prev[0])
                self._last_price[sym] = (px, ts_sec)
                buf = self._trades.get(sym)
                if buf is None:
                    buf = deque(maxlen=self._max_trades)
                    self._trades[sym] = buf
                buf.append((ts_sec, px, vol, is_buy))
                ingested += 1
        return ingested

    def _run_thread(self) -> None:
        try:
            asyncio.run(self._ws_loop())
        except Exception as exc:
            logger.debug("Finnhub WS thread exited: %s", exc)

    async def _ws_loop(self) -> None:
        try:
            import websockets
        except ImportError:
            logger.debug("websockets package unavailable; Finnhub WS disabled")
            return

        backoff = 2.0
        url = f"{self._ws_url}?token={self._api_key}"
        while not self._stop.is_set():
            try:
                async with websockets.connect(url, open_timeout=10.0, ping_interval=25.0) as ws:
                    for sym in FINNHUB_US_SYMBOLS:
                        await ws.send(json.dumps({"type": "subscribe", "symbol": sym}))
                    backoff = 2.0
                    while not self._stop.is_set():
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                        except TimeoutError:
                            continue
                        try:
                            msg = json.loads(raw)
                        except (TypeError, ValueError):
                            continue
                        if isinstance(msg, dict):
                            self.record_trade_event(msg)
            except Exception as exc:
                logger.debug("Finnhub WS reconnect in %.1fs: %s", backoff, exc)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 60.0)

    def fetch_quotes(self, *, now_epoch: float | None = None) -> tuple[ExternalVenueQuote, ...]:
        if not self.is_configured():
            return ()
        self.start()
        now_ts = time.time() if now_epoch is None else now_epoch
        cutoff = now_ts - self._window_seconds
        max_stale_ts = now_ts - 600.0
        results: list[ExternalVenueQuote] = []

        with self._lock:
            for sym, (label_ru, local_tickers) in FINNHUB_US_SYMBOLS.items():
                last_info = self._last_price.get(sym)
                if last_info is None:
                    continue
                last_px, last_ts = last_info
                if last_px <= 0 or last_ts < max_stale_ts:
                    continue
                buf = self._trades.get(sym)
                tape: ExternalTapeSummary | None = None
                if buf:
                    while buf and buf[0][0] < cutoff:
                        buf.popleft()
                    buy_n = 0.0
                    sell_n = 0.0
                    largest = 0.0
                    count = 0
                    for _t_ts, t_px, t_vol, is_buy in buf:
                        notional = t_px * t_vol
                        if is_buy:
                            buy_n += notional
                        else:
                            sell_n += notional
                        if notional > largest:
                            largest = notional
                        count += 1
                    if count > 0:
                        total = buy_n + sell_n
                        buy_ratio = (buy_n / total) * 100.0 if total > 0 else 50.0
                        win = max(0.0, buf[-1][0] - buf[0][0]) if len(buf) >= 2 else 0.0
                        tape = ExternalTapeSummary(
                            trades_count=count,
                            buy_notional=round(buy_n, 2),
                            sell_notional=round(sell_n, 2),
                            net_delta_notional=round(buy_n - sell_n, 2),
                            buy_ratio_pct=round(buy_ratio, 1),
                            largest_trade_notional=round(largest, 2),
                            window_seconds=round(win, 1),
                        )
                captured_iso = datetime.fromtimestamp(last_ts, tz=UTC).isoformat()
                results.append(
                    ExternalVenueQuote(
                        venue="FINNHUB",
                        symbol=sym,
                        asset_group="us_equity",
                        local_tickers=local_tickers,
                        label_ru=label_ru,
                        price=last_px,
                        tape=tape,
                        update_mode="live_ws",
                        captured_at=captured_iso,
                    )
                )
        return tuple(results)

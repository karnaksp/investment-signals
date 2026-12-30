"""OKX public REST v5 adapter for L2 orderbooks, trade tape, 1m candles, funding, OI, and XAUT gold."""

from __future__ import annotations

import contextlib
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import httpx

from tinvest_signal_engine.domain.global_venues import (
    ExternalOrderbookSummary,
    ExternalTapeSummary,
    ExternalVenueQuote,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

OKX_BASE_URL = "https://www.okx.com/api/v5"

OKX_TRACKED_INSTRUMENTS: tuple[tuple[str, str, str, tuple[str, ...], bool], ...] = (
    # First 3 MUST stay BTC/ETH/SOL so OKX_FAST_CRYPTO_INSTRUMENTS has len == 3.
    ("BTC-USDT-SWAP", "crypto", "BTC (OKX)", ("BTCUSDperpA", "BTCUSDF"), True),
    ("ETH-USDT-SWAP", "crypto", "ETH (OKX)", ("ETHUSDperpA", "ETHUSDF"), True),
    ("SOL-USDT-SWAP", "crypto", "SOL (OKX)", ("SOLUSDperpA", "SOLUSDF"), True),
    ("XRP-USDT-SWAP", "crypto", "XRP (OKX)", ("XRPUSDperpA",), True),
    ("TRX-USDT-SWAP", "crypto", "TRX (OKX)", ("TRXUSDperpA",), True),
    # 24/7 Commodity & Metal perpetuals
    ("XAU-USDT-SWAP", "metals", "Золото perp 24/7 (OKX)", ("GD", "PLZL"), True),
    ("XAG-USDT-SWAP", "metals", "Серебро perp 24/7 (OKX)", ("SV",), True),
    ("XAUT-USDT", "metals", "Золото XAUT 24/7 (OKX)", ("GD", "PLZL"), False),
    ("CL-USDT-SWAP", "energy", "Нефть WTI perp 24/7 (OKX)", ("BR", "CL", "LKOH", "ROSN"), True),
    ("NG-USDT-SWAP", "energy", "Газ Henry Hub perp 24/7 (OKX)", ("NG", "NVTK"), True),
    ("XPT-USDT-SWAP", "metals", "Платина perp 24/7 (OKX)", ("PT",), True),
    ("XPD-USDT-SWAP", "metals", "Палладий perp 24/7 (OKX)", ("PD", "GMKN"), True),
    ("XCU-USDT-SWAP", "metals", "Медь perp 24/7 (OKX)", ("CE", "GMKN"), True),
    # 24/7 US Equities & ETFs (note: SPX-USDT-SWAP is a meme token, intentionally excluded)
    ("NVDA-USDT-SWAP", "us_equity", "NVIDIA perp 24/7 (OKX)", ("NVDAperpA",), True),
    ("MU-USDT-SWAP", "us_equity", "Micron perp 24/7 (OKX)", ("MUperpA",), True),
    ("MSTR-USDT-SWAP", "us_equity", "Strategy perp 24/7 (OKX)", ("MSTRperpA",), True),
    ("QQQ-USDT-SWAP", "us_equity", "QQQ ETF perp 24/7 (OKX)", ("QQQF",), True),
    ("GOOGL-USDT-SWAP", "us_equity", "Alphabet perp 24/7 (OKX)", ("GOOGLperpA",), True),
    ("TSLA-USDT-SWAP", "us_equity", "Tesla perp 24/7 (OKX)", ("TSLAperpA",), True),
    ("INTC-USDT-SWAP", "us_equity", "Intel perp 24/7 (OKX)", ("INTCperpA",), True),
    ("AMD-USDT-SWAP", "us_equity", "AMD perp 24/7 (OKX)", ("AMDperpA",), True),
    ("AAPL-USDT-SWAP", "us_equity", "Apple perp 24/7 (OKX)", ("AAPLperpA",), True),
    ("SPY-USDT-SWAP", "us_equity", "SPY ETF perp 24/7 (OKX)", ("SP500F",), True),
    ("COIN-USDT-SWAP", "us_equity", "Coinbase perp 24/7 (OKX)", ("COINperpA",), True),
    ("HOOD-USDT-SWAP", "us_equity", "Robinhood perp 24/7 (OKX)", ("HOODperpA",), True),
    ("AMZN-USDT-SWAP", "us_equity", "Amazon perp 24/7 (OKX)", ("AMZNperpA",), True),
    ("NFLX-USDT-SWAP", "us_equity", "Netflix perp 24/7 (OKX)", ("NFLXperpA",), True),
)

OKX_DEEP_FLOW_INSTRUMENTS: frozenset[str] = frozenset(
    {
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
        "SOL-USDT-SWAP",
        "XRP-USDT-SWAP",
        "TRX-USDT-SWAP",
        "XAU-USDT-SWAP",
        "XAG-USDT-SWAP",
        "XAUT-USDT",
        "CL-USDT-SWAP",
        "NG-USDT-SWAP",
        "XPT-USDT-SWAP",
        "NVDA-USDT-SWAP",
        "MSTR-USDT-SWAP",
        "QQQ-USDT-SWAP",
    }
)

OKX_FAST_CRYPTO_INSTRUMENTS: tuple[tuple[str, str, str, tuple[str, ...], bool], ...] = OKX_TRACKED_INSTRUMENTS[:3]


def _safe_float(raw: object, default: float = 0.0) -> float:
    import math

    if isinstance(raw, bool):
        return default
    try:
        val = float(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default
    return val if math.isfinite(val) else default


def _parse_okx_orderbook(book_data: dict[str, Any] | None) -> ExternalOrderbookSummary | None:
    """Parse OKX ``/market/books`` entry into top-5 / top-20 orderbook imbalance summary."""
    if not isinstance(book_data, dict):
        return None
    bids_raw = book_data.get("bids") or []
    asks_raw = book_data.get("asks") or []
    if not bids_raw or not asks_raw:
        return None

    bids = [(_safe_float(row[0]), _safe_float(row[1])) for row in bids_raw[:20] if len(row) >= 2]
    asks = [(_safe_float(row[0]), _safe_float(row[1])) for row in asks_raw[:20] if len(row) >= 2]
    bids = [(p, q) for p, q in bids if p > 0 and q >= 0]
    asks = [(p, q) for p, q in asks if p > 0 and q >= 0]
    if not bids or not asks:
        return None

    best_bid = bids[0][0]
    best_ask = asks[0][0]
    mid = (best_bid + best_ask) * 0.5
    spread_bps = ((best_ask - best_bid) / mid) * 10_000.0 if mid > 0 else 0.0

    bid_n5 = sum(p * q for p, q in bids[:5])
    ask_n5 = sum(p * q for p, q in asks[:5])
    tot5 = bid_n5 + ask_n5
    obi5 = ((bid_n5 - ask_n5) / tot5) if tot5 > 0 else 0.0

    bid_n20 = sum(p * q for p, q in bids[:20])
    ask_n20 = sum(p * q for p, q in asks[:20])
    tot20 = bid_n20 + ask_n20
    obi20 = ((bid_n20 - ask_n20) / tot20) if tot20 > 0 else 0.0

    return ExternalOrderbookSummary(
        bid_price=best_bid,
        ask_price=best_ask,
        spread_bps=round(spread_bps, 2),
        bid_notional_top5=round(bid_n5, 2),
        ask_notional_top5=round(ask_n5, 2),
        obi_top5=round(obi5, 4),
        bid_notional_top20=round(bid_n20, 2),
        ask_notional_top20=round(ask_n20, 2),
        obi_top20=round(obi20, 4),
    )


def _parse_okx_tape(trades_raw: Sequence[dict[str, Any]] | None) -> ExternalTapeSummary | None:
    """Parse OKX ``/market/trades`` rows into aggressive buy/sell flow summary."""
    if not trades_raw:
        return None
    buy_n = 0.0
    sell_n = 0.0
    largest = 0.0
    ts_list: list[int] = []
    count = 0
    for row in trades_raw:
        if not isinstance(row, dict):
            continue
        px = _safe_float(row.get("px"))
        sz = _safe_float(row.get("sz"))
        if px <= 0 or sz <= 0:
            continue
        notional = px * sz
        side = str(row.get("side") or "").lower()
        if side == "buy":
            buy_n += notional
        elif side == "sell":
            sell_n += notional
        else:
            continue
        count += 1
        largest = max(largest, notional)
        ts_raw = _safe_float(row.get("ts"))
        ts_val = int(ts_raw) if ts_raw > 0 else 0
        if ts_val > 0:
            ts_list.append(ts_val)

    if count == 0:
        return None
    total = buy_n + sell_n
    buy_ratio = (buy_n / total) * 100.0 if total > 0 else 50.0
    window_sec = ((max(ts_list) - min(ts_list)) / 1000.0) if len(ts_list) >= 2 else 0.0
    return ExternalTapeSummary(
        trades_count=count,
        buy_notional=round(buy_n, 2),
        sell_notional=round(sell_n, 2),
        net_delta_notional=round(buy_n - sell_n, 2),
        buy_ratio_pct=round(buy_ratio, 1),
        largest_trade_notional=round(largest, 2),
        window_seconds=round(window_sec, 1),
    )


def _parse_okx_candle_momentum(
    candles_raw: Sequence[Sequence[Any]] | None,
) -> tuple[float | None, float | None]:
    """Parse newest-first OKX 1m candles into ``(change_1m_pct, change_5m_pct)``."""
    if not candles_raw:
        return None, None
    closes: list[float] = []
    for row in candles_raw:
        if len(row) >= 5:
            c = _safe_float(row[4])
            if c > 0:
                closes.append(c)
    if not closes:
        return None, None
    cur = closes[0]
    chg1 = ((cur - closes[1]) / closes[1]) * 100.0 if len(closes) >= 2 and closes[1] > 0 else None
    ref5 = closes[5] if len(closes) >= 6 else (closes[-1] if len(closes) >= 3 else 0.0)
    chg5 = ((cur - ref5) / ref5) * 100.0 if ref5 > 0 else None
    return (
        round(chg1, 3) if chg1 is not None else None,
        round(chg5, 3) if chg5 is not None else None,
    )


class OkxPublicVenueAdapter:
    """Fetches public OKX v5 orderbooks, trade tape, 1m momentum, funding, OI, and XAUT gold."""

    def __init__(
        self,
        *,
        base_url: str = OKX_BASE_URL,
        timeout_seconds: float = 6.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._client = client or httpx.Client(
            timeout=timeout_seconds,
            headers={"User-Agent": "Mozilla/5.0"},
            trust_env=False,
        )

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def _get_data(self, path: str, params: dict[str, str | int] | None = None) -> list[dict[str, Any]]:
        try:
            resp = self._client.get(f"{self._base_url}{path}", params=params)
            if resp.status_code != 200:
                logger.debug("OKX %s HTTP %s", path, resp.status_code)
                return []
            payload = resp.json()
            if str(payload.get("code")) != "0":
                logger.debug("OKX %s code=%s msg=%s", path, payload.get("code"), payload.get("msg"))
                return []
            data = payload.get("data")
            return data if isinstance(data, list) else []
        except Exception as exc:
            logger.debug("OKX %s error: %s", path, exc)
            return []

    def _fetch_deep_flow(
        self,
        inst_id: str,
        *,
        is_swap: bool,
    ) -> tuple[
        ExternalOrderbookSummary | None,
        ExternalTapeSummary | None,
        float | None,
        float | None,
        float | None,
    ]:
        book_rows = self._get_data("/market/books", {"instId": inst_id, "sz": 20})
        orderbook = _parse_okx_orderbook(book_rows[0] if book_rows else None)

        trade_rows = self._get_data("/market/trades", {"instId": inst_id, "limit": 100})
        tape = _parse_okx_tape(trade_rows)

        candles_rows = self._get_data(
            "/market/candles", {"instId": inst_id, "bar": "1m", "limit": 6}
        )
        chg1, chg5 = _parse_okx_candle_momentum(candles_rows)  # type: ignore[arg-type]

        funding_bps: float | None = None
        if is_swap:
            fr_rows = self._get_data("/public/funding-rate", {"instId": inst_id})
            if fr_rows and fr_rows[0].get("fundingRate") is not None:
                funding_bps = round(
                    _safe_float(fr_rows[0].get("fundingRate")) * 10_000.0, 3
                )
        return orderbook, tape, chg1, chg5, funding_bps

    def fetch_quotes(self) -> tuple[ExternalVenueQuote, ...]:
        now_iso = datetime.now(tz=UTC).isoformat()
        swap_tickers = {
            str(item.get("instId") or ""): item
            for item in self._get_data("/market/tickers", {"instType": "SWAP"})
            if isinstance(item, dict)
        }
        oi_by_inst = {
            str(item.get("instId") or ""): item
            for item in self._get_data("/public/open-interest", {"instType": "SWAP"})
            if isinstance(item, dict)
        }

        candidates: list[tuple[str, str, str, tuple[str, ...], bool, dict[str, Any]]] = []
        for inst_id, asset_group, label_ru, local_tickers, is_swap in OKX_TRACKED_INSTRUMENTS:
            tk = swap_tickers.get(inst_id)
            if tk is None and not is_swap:
                spot_rows = self._get_data("/market/ticker", {"instId": inst_id})
                tk = spot_rows[0] if spot_rows else {}
            if not tk:
                continue
            if _safe_float(tk.get("last")) <= 0:
                continue
            candidates.append((inst_id, asset_group, label_ru, local_tickers, is_swap, tk))

        deep_map: dict[
            str,
            tuple[
                ExternalOrderbookSummary | None,
                ExternalTapeSummary | None,
                float | None,
                float | None,
                float | None,
            ],
        ] = {}
        deep_targets = [
            (inst_id, is_swap)
            for inst_id, _ag, _lbl, _lt, is_swap, _tk in candidates
            if inst_id in OKX_DEEP_FLOW_INSTRUMENTS
        ]
        if deep_targets:
            with ThreadPoolExecutor(max_workers=min(6, len(deep_targets))) as pool:
                futs = {
                    inst_id: pool.submit(self._fetch_deep_flow, inst_id, is_swap=is_swap)
                    for inst_id, is_swap in deep_targets
                }
                for inst_id, fut in futs.items():
                    with contextlib.suppress(Exception):
                        deep_map[inst_id] = fut.result()

        results: list[ExternalVenueQuote] = []
        for inst_id, asset_group, label_ru, local_tickers, is_swap, tk in candidates:
            last = _safe_float(tk.get("last"))
            open24 = _safe_float(tk.get("open24h"))
            change_pct = round(((last - open24) / open24) * 100.0, 2) if open24 > 0 else None
            vol_24h = _safe_float(tk.get("volCcy24h")) or None

            oi_usd: float | None = None
            if is_swap:
                oi_row = oi_by_inst.get(inst_id)
                if oi_row is None:
                    oi_rows = self._get_data(
                        "/public/open-interest",
                        {"instType": "SWAP", "instId": inst_id},
                    )
                    oi_row = oi_rows[0] if oi_rows else None
                if oi_row and oi_row.get("oiUsd") is not None:
                    oi_val = _safe_float(oi_row.get("oiUsd"))
                    oi_usd = round(oi_val, 0) if oi_val > 0 else None

            orderbook, tape, chg1, chg5, funding_bps = deep_map.get(
                inst_id, (None, None, None, None, None)
            )
            results.append(
                ExternalVenueQuote(
                    venue="OKX",
                    symbol=inst_id,
                    asset_group=asset_group,
                    local_tickers=local_tickers,
                    label_ru=label_ru,
                    price=last,
                    change_pct=change_pct,
                    change_1m_pct=chg1,
                    change_5m_pct=chg5,
                    volume_24h=vol_24h,
                    funding_rate_bps=funding_bps,
                    open_interest_usd=oi_usd,
                    orderbook=orderbook,
                    tape=tape,
                    captured_at=now_iso,
                )
            )
        return tuple(results)

    def fetch_fast_crypto_quotes(self) -> tuple[ExternalVenueQuote, ...]:
        """Lightweight fast-loop fetch for top 3 crypto pairs (tickers + L2 books + tape only)."""
        now_iso = datetime.now(tz=UTC).isoformat()
        swap_tickers = {
            str(item.get("instId") or ""): item
            for item in self._get_data("/market/tickers", {"instType": "SWAP"})
            if isinstance(item, dict)
        }
        results: list[ExternalVenueQuote] = []
        for inst_id, asset_group, label_ru, local_tickers, _is_swap in OKX_FAST_CRYPTO_INSTRUMENTS:
            tk = swap_tickers.get(inst_id)
            if not tk:
                continue
            last = _safe_float(tk.get("last"))
            if last <= 0:
                continue
            open24 = _safe_float(tk.get("open24h"))
            change_pct = round(((last - open24) / open24) * 100.0, 2) if open24 > 0 else None
            vol_24h = _safe_float(tk.get("volCcy24h")) or None

            book_rows = self._get_data("/market/books", {"instId": inst_id, "sz": 20})
            orderbook = _parse_okx_orderbook(book_rows[0] if book_rows else None)

            trade_rows = self._get_data("/market/trades", {"instId": inst_id, "limit": 100})
            tape = _parse_okx_tape(trade_rows)

            results.append(
                ExternalVenueQuote(
                    venue="OKX",
                    symbol=inst_id,
                    asset_group=asset_group,
                    local_tickers=local_tickers,
                    label_ru=label_ru,
                    price=last,
                    change_pct=change_pct,
                    volume_24h=vol_24h,
                    orderbook=orderbook,
                    tape=tape,
                    captured_at=now_iso,
                )
            )
        return tuple(results)

"""Hyperliquid HIP-3 (trade.xyz) adapter for 24/7 on-chain commodity, index, and equity perps."""

from __future__ import annotations

import contextlib
import logging
import math
from datetime import UTC, datetime
from typing import Any

import httpx

from tinvest_signal_engine.domain.global_venues import (
    ExternalOrderbookSummary,
    ExternalVenueQuote,
)

logger = logging.getLogger(__name__)

HYPERLIQUID_INFO_URL = "https://api.hyperliquid.xyz/info"

HYPERLIQUID_XYZ_META: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "xyz:BRENTOIL": ("energy", "Нефть Brent perp 24/7 (Hyperliquid)", ("BR", "LKOH", "ROSN")),
    "xyz:CL": ("energy", "Нефть WTI perp 24/7 (Hyperliquid)", ("BR", "CL", "LKOH", "ROSN")),
    "xyz:NATGAS": ("energy", "Газ Henry Hub perp 24/7 (Hyperliquid)", ("NG", "NVTK")),
    "xyz:GOLD": ("metals", "Золото perp 24/7 (Hyperliquid)", ("GD", "PLZL")),
    "xyz:SILVER": ("metals", "Серебро perp 24/7 (Hyperliquid)", ("SV",)),
    "xyz:PLATINUM": ("metals", "Платина perp 24/7 (Hyperliquid)", ("PT",)),
    "xyz:PALLADIUM": ("metals", "Палладий perp 24/7 (Hyperliquid)", ("PD", "GMKN")),
    "xyz:COPPER": ("metals", "Медь perp 24/7 (Hyperliquid)", ("CE", "GMKN")),
    "xyz:SP500": ("index", "S&P 500 perp 24/7 (Hyperliquid)", ("SP500F",)),
    "xyz:XYZ100": ("index", "Nasdaq 100 perp 24/7 (Hyperliquid)", ("QQQF",)),
    "xyz:JP225": ("index", "Nikkei 225 perp 24/7 (Hyperliquid)", ()),
    "xyz:NBIS": ("us_equity", "Nebius perp 24/7 (Hyperliquid)", ("NBISperpA",)),
    "xyz:EUR": ("index", "EUR/USD perp 24/7 (Hyperliquid)", ("EU",)),
    "xyz:JPY": ("index", "USD/JPY perp 24/7 (Hyperliquid)", ()),
}

# Fetch L2 books only for unique high-impact instruments without OKX L2 depth.
HYPERLIQUID_L2_COINS: tuple[str, ...] = (
    "xyz:BRENTOIL",
    "xyz:SP500",
    "xyz:XYZ100",
    "xyz:NBIS",
)


def _opt_float(raw: object) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


def parse_hyperliquid_l2_book(payload: dict[str, Any] | None) -> ExternalOrderbookSummary | None:
    """Parse Hyperliquid ``l2Book`` response into top-5 / top-20 OBI summary."""
    if not isinstance(payload, dict):
        return None
    levels = payload.get("levels")
    if not isinstance(levels, list) or len(levels) < 2:
        return None
    bids_raw = levels[0] if isinstance(levels[0], list) else []
    asks_raw = levels[1] if isinstance(levels[1], list) else []
    if not bids_raw or not asks_raw:
        return None

    def _extract(rows: list[Any]) -> list[tuple[float, float]]:
        out: list[tuple[float, float]] = []
        for row in rows[:20]:
            if not isinstance(row, dict):
                continue
            px = _opt_float(row.get("px"))
            sz = _opt_float(row.get("sz"))
            if px is not None and sz is not None and px > 0 and sz >= 0:
                out.append((px, sz))
        return out

    bids = _extract(bids_raw)
    asks = _extract(asks_raw)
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


def parse_hyperliquid_meta_and_ctxs(
    payload: Any,
    *,
    orderbooks: dict[str, ExternalOrderbookSummary] | None = None,
    captured_at: str = "",
) -> tuple[ExternalVenueQuote, ...]:
    """Parse Hyperliquid ``metaAndAssetCtxs`` response into normalized quotes."""
    if not isinstance(payload, list) or len(payload) < 2:
        return ()
    meta, ctxs = payload[0], payload[1]
    if not isinstance(meta, dict) or not isinstance(ctxs, list):
        return ()
    universe = meta.get("universe")
    if not isinstance(universe, list):
        return ()

    books = orderbooks or {}
    now_iso = captured_at or datetime.now(tz=UTC).isoformat()
    results: list[ExternalVenueQuote] = []

    for asset, ctx in zip(universe, ctxs, strict=False):
        if not isinstance(asset, dict) or not isinstance(ctx, dict):
            continue
        coin = str(asset.get("name") or "")
        info = HYPERLIQUID_XYZ_META.get(coin)
        if info is None:
            continue
        asset_group, label_ru, local_tickers = info
        mark_px = _opt_float(ctx.get("markPx")) or _opt_float(ctx.get("midPx"))
        if mark_px is None or mark_px <= 0:
            continue
        prev_px = _opt_float(ctx.get("prevDayPx"))
        change_pct = (
            round(((mark_px - prev_px) / prev_px) * 100.0, 2)
            if prev_px is not None and prev_px > 0
            else None
        )
        day_vol = _opt_float(ctx.get("dayNtlVlm"))
        oi_contracts = _opt_float(ctx.get("openInterest"))
        oi_usd = (
            round(oi_contracts * mark_px, 0)
            if oi_contracts is not None and oi_contracts > 0
            else None
        )
        funding_raw = _opt_float(ctx.get("funding"))
        funding_bps = round(funding_raw * 10_000.0, 3) if funding_raw is not None else None

        results.append(
            ExternalVenueQuote(
                venue="HYPERLIQUID",
                symbol=coin,
                asset_group=asset_group,
                local_tickers=local_tickers,
                label_ru=label_ru,
                price=mark_px,
                change_pct=change_pct,
                volume_24h=round(day_vol, 2) if (day_vol is not None and day_vol > 0) else None,
                funding_rate_bps=funding_bps,
                open_interest_usd=oi_usd,
                open_interest_contracts=(
                    round(oi_contracts, 4) if (oi_contracts is not None and oi_contracts > 0) else None
                ),
                orderbook=books.get(coin),
                update_mode="live_24x7",
                captured_at=now_iso,
            )
        )
    return tuple(results)


class HyperliquidVenueAdapter:
    """Fetches 24/7 Hyperliquid HIP-3 ``trade.xyz`` commodity, index, and NBIS perps."""

    def __init__(
        self,
        *,
        info_url: str = HYPERLIQUID_INFO_URL,
        timeout_seconds: float = 6.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._info_url = info_url
        self._client = client or httpx.Client(
            timeout=timeout_seconds,
            headers={"User-Agent": "Mozilla/5.0"},
            trust_env=False,
        )

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def _post_info(self, body: dict[str, Any]) -> Any:
        try:
            resp = self._client.post(self._info_url, json=body)
            if resp.status_code != 200:
                logger.debug("Hyperliquid HTTP %s for %s", resp.status_code, body.get("type"))
                return None
            return resp.json()
        except Exception as exc:
            logger.debug("Hyperliquid %s error: %s", body.get("type"), exc)
            return None

    def fetch_quotes(self) -> tuple[ExternalVenueQuote, ...]:
        payload = self._post_info({"type": "metaAndAssetCtxs", "dex": "xyz"})
        if payload is None:
            return ()

        orderbooks: dict[str, ExternalOrderbookSummary] = {}
        for coin in HYPERLIQUID_L2_COINS:
            book_payload = self._post_info({"type": "l2Book", "coin": coin})
            parsed_book = parse_hyperliquid_l2_book(
                book_payload if isinstance(book_payload, dict) else None
            )
            if parsed_book is not None:
                orderbooks[coin] = parsed_book

        return parse_hyperliquid_meta_and_ctxs(
            payload,
            orderbooks=orderbooks,
            captured_at=datetime.now(tz=UTC).isoformat(),
        )

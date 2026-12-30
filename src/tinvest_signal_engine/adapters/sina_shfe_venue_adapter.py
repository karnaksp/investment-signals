"""Sina Futures adapter for ~1s live China SHFE/INE quotes with intraday OI and bid/ask."""

from __future__ import annotations

import contextlib
import logging
import math
import os
import re
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import httpx

from tinvest_signal_engine.domain.global_venues import (
    ExternalOrderbookSummary,
    ExternalVenueQuote,
)

logger = logging.getLogger(__name__)

SINA_FUTURES_URL = "https://hq.sinajs.cn/list="
SINA_REFERER = "https://finance.sina.com.cn"
_SH_TZ = ZoneInfo("Asia/Shanghai")
_LINE_RE = re.compile(r'var\s+hq_str_(nf_[A-Za-z0-9]+)\s*=\s*"([^"]*)";')

# code -> (venue, canonical_symbol, asset_group, label_ru, local_tickers)
SINA_SHFE_META: dict[str, tuple[str, str, str, str, tuple[str, ...]]] = {
    "nf_AU0": ("SHFE", "SHFE:AU1!", "metals", "Золото Китай (SHFE)", ("GD", "PLZL")),
    "nf_AG0": ("SHFE", "SHFE:AG1!", "metals", "Серебро Китай (SHFE)", ("SV",)),
    "nf_CU0": ("SHFE", "SHFE:CU1!", "metals", "Медь Китай (SHFE)", ("CE", "GMKN")),
    "nf_NI0": ("SHFE", "SHFE:NI1!", "metals", "Никель Китай (SHFE)", ("GMKN",)),
    "nf_AL0": ("SHFE", "SHFE:AL1!", "metals", "Алюминий Китай (SHFE)", ("RUAL",)),
    "nf_SC0": ("INE", "INE:SC1!", "energy", "Нефть Китай (INE)", ("BR", "CL", "LKOH", "ROSN")),
}


def _opt_float(raw: str) -> float | None:
    text = raw.strip()
    if not text:
        return None
    try:
        val = float(text)
    except ValueError:
        return None
    return val if math.isfinite(val) else None


def _parse_shanghai_timestamp(hhmmss: str, yyyymmdd: str, fallback_iso: str) -> str:
    t = hhmmss.strip()
    d = yyyymmdd.strip()
    if len(t) == 6 and len(d) == 10 and t.isdigit():
        try:
            dt = datetime.strptime(f"{d} {t}", "%Y-%m-%d %H%M%S").replace(tzinfo=_SH_TZ)
            return dt.astimezone(UTC).isoformat()
        except ValueError:
            pass
    return fallback_iso


def parse_sina_shfe_response(
    text: str,
    *,
    captured_at: str = "",
) -> tuple[ExternalVenueQuote, ...]:
    """Parse Sina ``hq.sinajs.cn/list=nf_*`` GBK-decoded payload into quotes."""
    if not text:
        return ()
    fallback_iso = captured_at or datetime.now(tz=UTC).isoformat()
    results: list[ExternalVenueQuote] = []

    for match in _LINE_RE.finditer(text):
        code, body = match.group(1), match.group(2)
        meta = SINA_SHFE_META.get(code)
        if meta is None or not body:
            continue
        fields = body.split(",")
        if len(fields) < 18:
            continue
        venue, canonical_symbol, asset_group, label_ru, local_tickers = meta
        last = _opt_float(fields[8])
        if last is None or last <= 0:
            continue

        bid1 = _opt_float(fields[6])
        ask1 = _opt_float(fields[7])
        prev_settle = _opt_float(fields[10])
        bid1_vol = _opt_float(fields[11]) or 0.0
        ask1_vol = _opt_float(fields[12]) or 0.0
        oi = _opt_float(fields[13])
        vol = _opt_float(fields[14])

        change_pct = (
            round(((last - prev_settle) / prev_settle) * 100.0, 2)
            if prev_settle is not None and prev_settle > 0
            else None
        )

        orderbook: ExternalOrderbookSummary | None = None
        if bid1 is not None and ask1 is not None and bid1 > 0 and ask1 >= bid1:
            bids_l5: list[tuple[float, float]] = [(bid1, max(bid1_vol, 0.0))]
            asks_l5: list[tuple[float, float]] = [(ask1, max(ask1_vol, 0.0))]
            if len(fields) >= 44:
                for idx in range(28, 36, 2):
                    bp, bv = _opt_float(fields[idx]), _opt_float(fields[idx + 1])
                    if bp is not None and bv is not None and bp > 0 and bv >= 0:
                        bids_l5.append((bp, bv))
                for idx in range(36, 44, 2):
                    ap, av = _opt_float(fields[idx]), _opt_float(fields[idx + 1])
                    if ap is not None and av is not None and ap > 0 and av >= 0:
                        asks_l5.append((ap, av))
            mid = (bid1 + ask1) * 0.5
            spread_bps = ((ask1 - bid1) / mid) * 10_000.0 if mid > 0 else 0.0
            bid_n = sum(p * v for p, v in bids_l5[:5])
            ask_n = sum(p * v for p, v in asks_l5[:5])
            tot = bid_n + ask_n
            obi = ((bid_n - ask_n) / tot) if tot > 0 else 0.0
            orderbook = ExternalOrderbookSummary(
                bid_price=bid1,
                ask_price=ask1,
                spread_bps=round(spread_bps, 2),
                bid_notional_top5=round(bid_n, 2),
                ask_notional_top5=round(ask_n, 2),
                obi_top5=round(obi, 4),
                bid_notional_top20=round(bid_n, 2),
                ask_notional_top20=round(ask_n, 2),
                obi_top20=round(obi, 4),
            )

        vwap = _opt_float(fields[27]) if len(fields) > 27 else None
        ts_iso = _parse_shanghai_timestamp(fields[1], fields[17], fallback_iso)
        results.append(
            ExternalVenueQuote(
                venue=venue,
                symbol=canonical_symbol,
                asset_group=asset_group,
                local_tickers=local_tickers,
                label_ru=label_ru,
                price=last,
                official_close=prev_settle if (prev_settle is not None and prev_settle > 0) else None,
                vwap=vwap if (vwap is not None and vwap > 0) else None,
                change_pct=change_pct,
                volume_24h=vol if (vol is not None and vol > 0) else None,
                open_interest_contracts=oi if (oi is not None and oi > 0) else None,
                orderbook=orderbook,
                update_mode="live_1s",
                captured_at=ts_iso,
            )
        )
    return tuple(results)


def _resolve_sina_proxy_url(explicit_proxy: str | None = None) -> str | None:
    """Resolve optional HTTPS proxy without ever logging its URL or credentials."""
    if explicit_proxy is not None:
        cleaned = explicit_proxy.strip()
        return cleaned or None
    for env_name in ("SINA_SHFE_HTTPS_PROXY", "TELEGRAM_HTTPS_PROXY", "HTTPS_PROXY"):
        val = os.getenv(env_name, "").strip()
        if val:
            return val
    return None


class SinaShfeVenueAdapter:
    """Single batched GET fetching live 1s SHFE/INE quotes with intraday OI."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 8.0,
        proxy_url: str | None = None,
        client: httpx.Client | None = None,
    ) -> None:
        if client is not None:
            self._client = client
        else:
            resolved_proxy = _resolve_sina_proxy_url(proxy_url)
            client_kwargs: dict[str, object] = {
                "timeout": timeout_seconds,
                "headers": {"User-Agent": "Mozilla/5.0", "Referer": SINA_REFERER},
                "trust_env": False,
            }
            if resolved_proxy:
                client_kwargs["proxy"] = resolved_proxy
            self._client = httpx.Client(**client_kwargs)  # type: ignore[arg-type]

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def fetch_quotes(self) -> tuple[ExternalVenueQuote, ...]:
        symbols = ",".join(SINA_SHFE_META.keys())
        try:
            resp = self._client.get(
                f"{SINA_FUTURES_URL}{symbols}",
                headers={"Referer": SINA_REFERER, "User-Agent": "Mozilla/5.0"},
            )
            if resp.status_code != 200:
                logger.debug("Sina SHFE HTTP %s", resp.status_code)
                return ()
            text = resp.content.decode("gbk", errors="replace")
        except Exception as exc:
            logger.debug("Sina SHFE fetch error: %s", exc)
            return ()
        return parse_sina_shfe_response(text, captured_at=datetime.now(tz=UTC).isoformat())

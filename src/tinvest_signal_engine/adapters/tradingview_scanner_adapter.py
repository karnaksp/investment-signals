"""TradingView Scanner adapter (2 batched POST calls covering COMEX/SHFE/EU/Asia/Crypto/US)."""

from __future__ import annotations

import contextlib
import logging
from datetime import UTC, datetime
from typing import Any

import httpx

from tinvest_signal_engine.domain.global_venues import ExternalVenueQuote

logger = logging.getLogger(__name__)

TV_GLOBAL_SCAN_URL = "https://scanner.tradingview.com/global/scan"
TV_AMERICA_SCAN_URL = "https://scanner.tradingview.com/america/scan"

TV_GLOBAL_META: dict[str, tuple[str, str, str, tuple[str, ...]]] = {
    # 0-delay real-time global spot feeds (prioritized ahead of 10m-delayed COMEX/NYMEX)
    "OANDA:XAUUSD": ("OANDA", "metals", "Золото спот (OANDA)", ("GD", "PLZL")),
    "OANDA:XAGUSD": ("OANDA", "metals", "Серебро спот (OANDA)", ("SV",)),
    "TVC:PLATINUM": ("TVC", "metals", "Платина спот (TVC)", ("PT",)),
    "TVC:PALLADIUM": ("TVC", "metals", "Палладий спот (TVC)", ("PD", "GMKN")),
    "OANDA:XCUUSD": ("OANDA", "metals", "Медь спот (OANDA)", ("CE", "GMKN")),
    "TVC:UKOIL": ("ICE", "energy", "Brent (ICE)", ("BR", "LKOH", "ROSN")),
    "OANDA:NATGASUSD": ("OANDA", "energy", "Газ спот (OANDA)", ("NG", "NVTK")),
    # Reference futures: Asia (China SHFE / Japan TOCOM & OSE), Europe (ICE/LME), US (COMEX/NYMEX/CME)
    "COMEX:GC1!": ("COMEX", "metals", "Золото (COMEX)", ("GD", "PLZL")),
    "COMEX:SI1!": ("COMEX", "metals", "Серебро (COMEX)", ("SV",)),
    "NYMEX:PL1!": ("NYMEX", "metals", "Платина (NYMEX)", ("PT",)),
    "NYMEX:PA1!": ("NYMEX", "metals", "Палладий (NYMEX)", ("PD", "GMKN")),
    "COMEX:HG1!": ("COMEX", "metals", "Медь (COMEX)", ("CE", "GMKN")),
    "NYMEX:NG1!": ("NYMEX", "energy", "Газ Henry Hub (NYMEX)", ("NG", "NVTK")),
    "NYMEX:CL1!": ("NYMEX", "energy", "Нефть WTI (NYMEX)", ("BR", "CL", "LKOH", "ROSN")),
    "ICEEUR:BRN1!": ("ICEEUR", "energy", "Brent фьючерс (ICE Europe)", ("BR", "LKOH", "ROSN")),
    "ICEUS:DX1!": ("ICEUS", "index", "Индекс доллара DXY (ICE)", ()),
    "LME:CA1!": ("LME", "metals", "Медь (LME)", ("CE", "GMKN")),
    "LME:NI1!": ("LME", "metals", "Никель (LME)", ("GMKN",)),
    "SHFE:AU1!": ("SHFE", "metals", "Золото Китай (SHFE)", ("GD", "PLZL")),
    "SHFE:AG1!": ("SHFE", "metals", "Серебро Китай (SHFE)", ("SV",)),
    "SHFE:CU1!": ("SHFE", "metals", "Медь Китай (SHFE)", ("CE", "GMKN")),
    "SHFE:NI1!": ("SHFE", "metals", "Никель Китай (SHFE)", ("GMKN",)),
    "SHFE:AL1!": ("SHFE", "metals", "Алюминий Китай (SHFE)", ("RUAL",)),
    "TOCOM:TGD1!": ("TOCOM", "metals", "Золото Япония (TOCOM)", ("GD", "PLZL")),
    "TOCOM:TPL1!": ("TOCOM", "metals", "Платина Япония (TOCOM)", ("PT",)),
    "TOCOM:TCL1!": ("TOCOM", "energy", "Нефть Dubai Япония (TOCOM)", ("BR", "LKOH", "ROSN")),
    "OSE:NK2251!": ("OSE", "index", "Nikkei 225 fut (OSE)", ()),
    "CME_MINI:ES1!": ("CME", "index", "S&P 500 fut (CME)", ("SP500F",)),
    "CME_MINI:NQ1!": ("CME", "index", "Nasdaq 100 fut (CME)", ("QQQF",)),
    "XETR:DAX": ("XETR", "index", "DAX 40 (EU)", ()),
    "TVC:NI225": ("TSE", "index", "Nikkei 225 (JP)", ()),
    "TVC:HSI": ("HKEX", "index", "Hang Seng (HK)", ()),
    "BINANCE:BTCUSDT.P": ("BINANCE_TV", "crypto", "BTC perp (Binance/TV)", ("BTCUSDperpA", "BTCUSDF")),
    "BINANCE:ETHUSDT.P": ("BINANCE_TV", "crypto", "ETH perp (Binance/TV)", ("ETHUSDperpA", "ETHUSDF")),
    "BINANCE:SOLUSDT.P": ("BINANCE_TV", "crypto", "SOL perp (Binance/TV)", ("SOLUSDperpA", "SOLUSDF")),
    "BINANCE:XRPUSDT.P": ("BINANCE_TV", "crypto", "XRP perp (Binance/TV)", ("XRPUSDperpA",)),
    "BINANCE:TRXUSDT.P": ("BINANCE_TV", "crypto", "TRX perp (Binance/TV)", ("TRXUSDperpA",)),
    "OKX:BTCUSDT.P": ("OKX_TV", "crypto", "BTC perp (OKX/TV)", ("BTCUSDperpA", "BTCUSDF")),
}

TV_AMERICA_META: dict[str, tuple[str, str, str, tuple[str, ...]]] = {
    "NASDAQ:NVDA": ("NASDAQ", "us_equity", "NVIDIA (US)", ("NVDAperpA",)),
    "NASDAQ:TSLA": ("NASDAQ", "us_equity", "Tesla (US)", ("TSLAperpA",)),
    "NASDAQ:AMD": ("NASDAQ", "us_equity", "AMD (US)", ("AMDperpA",)),
    "NASDAQ:AAPL": ("NASDAQ", "us_equity", "Apple (US)", ("AAPLperpA",)),
    "NASDAQ:AMZN": ("NASDAQ", "us_equity", "Amazon (US)", ("AMZNperpA",)),
    "NASDAQ:GOOGL": ("NASDAQ", "us_equity", "Alphabet (US)", ("GOOGLperpA",)),
    "NASDAQ:MSTR": ("NASDAQ", "us_equity", "Strategy (US)", ("MSTRperpA",)),
    "NASDAQ:COIN": ("NASDAQ", "us_equity", "Coinbase (US)", ("COINperpA",)),
    "NASDAQ:INTC": ("NASDAQ", "us_equity", "Intel (US)", ("INTCperpA",)),
    "NASDAQ:MU": ("NASDAQ", "us_equity", "Micron (US)", ("MUperpA",)),
    "NASDAQ:NBIS": ("NASDAQ", "us_equity", "Nebius (US)", ("NBISperpA",)),
    "NASDAQ:HOOD": ("NASDAQ", "us_equity", "Robinhood (US)", ("HOODperpA",)),
    "NASDAQ:NFLX": ("NASDAQ", "us_equity", "Netflix (US)", ("NFLXperpA",)),
    "AMEX:SPY": ("AMEX", "us_equity", "SPY ETF (US)", ("SP500F",)),
    "NASDAQ:QQQ": ("NASDAQ", "us_equity", "QQQ ETF (US)", ("QQQF",)),
}

TV_GLOBAL_COLUMNS: tuple[str, ...] = (
    "close",
    "change",
    "volume",
    "VWAP",
    "RSI",
    "change|1",
    "change|5",
    "open_interest",
    "relative_volume_10d_calc",
)

TV_AMERICA_COLUMNS: tuple[str, ...] = (
    "close",
    "change",
    "premarket_close",
    "postmarket_close",
    "volume",
    "VWAP",
    "RSI",
    "change|1",
    "change|5",
    "premarket_time",
    "postmarket_time",
    "time",
    "premarket_volume",
    "premarket_change",
    "update_mode",
)


def _opt_num(raw: object) -> float | None:
    import math

    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return val if math.isfinite(val) else None


def _opt_epoch_iso(raw: object) -> str:
    ts = _opt_num(raw)
    if ts is None or ts <= 0:
        return ""
    try:
        return datetime.fromtimestamp(int(ts), tz=UTC).isoformat()
    except (OSError, OverflowError, ValueError):
        return ""


def _parse_tv_scan_rows(
    payload: dict[str, Any] | None,
    *,
    meta_map: dict[str, tuple[str, str, str, tuple[str, ...]]],
    include_ext_hours: bool,
    captured_at: str,
) -> list[ExternalVenueQuote]:
    """Parse TradingView scanner JSON response into normalized ``ExternalVenueQuote`` items."""
    if not isinstance(payload, dict):
        return []
    rows = payload.get("data")
    if not isinstance(rows, list):
        return []

    parsed: list[ExternalVenueQuote] = []
    for item in rows:
        if not isinstance(item, dict):
            continue
        symbol = str(item.get("s") or "")
        meta = meta_map.get(symbol)
        vals = item.get("d")
        if meta is None or not isinstance(vals, list):
            continue
        venue, asset_group, label_ru, local_tickers = meta
        close_px = _opt_num(vals[0] if len(vals) > 0 else None)
        if close_px is None or close_px <= 0:
            continue

        if include_ext_hours:
            change_pct = _opt_num(vals[1] if len(vals) > 1 else None)
            pre_px = _opt_num(vals[2] if len(vals) > 2 else None)
            post_px = _opt_num(vals[3] if len(vals) > 3 else None)
            volume = _opt_num(vals[4] if len(vals) > 4 else None)
            vwap = _opt_num(vals[5] if len(vals) > 5 else None)
            rsi = _opt_num(vals[6] if len(vals) > 6 else None)
            chg1 = _opt_num(vals[7] if len(vals) > 7 else None)
            chg5 = _opt_num(vals[8] if len(vals) > 8 else None)
            pre_time = _opt_epoch_iso(vals[9] if len(vals) > 9 else None)
            post_time = _opt_epoch_iso(vals[10] if len(vals) > 10 else None)
            reg_time = _opt_epoch_iso(vals[11] if len(vals) > 11 else None)
            pre_vol = _opt_num(vals[12] if len(vals) > 12 else None)
            pre_chg = _opt_num(vals[13] if len(vals) > 13 else None)
            raw_mode = vals[14] if len(vals) > 14 else None
            update_mode = raw_mode.strip() if isinstance(raw_mode, str) else ""
            official_close = close_px
            live_px = post_px if (post_px and post_px > 0) else (pre_px if (pre_px and pre_px > 0) else close_px)
        else:
            change_pct = _opt_num(vals[1] if len(vals) > 1 else None)
            volume = _opt_num(vals[2] if len(vals) > 2 else None)
            vwap = _opt_num(vals[3] if len(vals) > 3 else None)
            rsi = _opt_num(vals[4] if len(vals) > 4 else None)
            chg1 = _opt_num(vals[5] if len(vals) > 5 else None)
            chg5 = _opt_num(vals[6] if len(vals) > 6 else None)
            pre_px = None
            post_px = None
            pre_time = ""
            post_time = ""
            reg_time = ""
            pre_vol = None
            pre_chg = None
            update_mode = ""
            oi_contracts = _opt_num(vals[7] if len(vals) > 7 else None)
            rel_vol = _opt_num(vals[8] if len(vals) > 8 else None)
            official_close = close_px
            live_px = close_px

        if include_ext_hours:
            oi_contracts = None
            rel_vol = None

        parsed.append(
            ExternalVenueQuote(
                venue=venue,
                symbol=symbol,
                asset_group=asset_group,
                local_tickers=local_tickers,
                label_ru=label_ru,
                price=live_px,
                official_close=official_close,
                premarket_price=pre_px if (pre_px and pre_px > 0) else None,
                postmarket_price=post_px if (post_px and post_px > 0) else None,
                vwap=vwap if (vwap and vwap > 0) else None,
                rsi_14=round(rsi, 1) if rsi is not None else None,
                change_pct=round(change_pct, 2) if change_pct is not None else None,
                change_1m_pct=round(chg1, 3) if chg1 is not None else None,
                change_5m_pct=round(chg5, 3) if chg5 is not None else None,
                volume_24h=volume if (volume and volume > 0) else None,
                captured_at=captured_at,
                premarket_time=pre_time,
                postmarket_time=post_time,
                regular_time=reg_time,
                premarket_volume=pre_vol if (pre_vol is not None and pre_vol >= 0) else None,
                premarket_change_pct=round(pre_chg, 3) if pre_chg is not None else None,
                update_mode=update_mode,
                open_interest_contracts=(
                    oi_contracts if (oi_contracts is not None and oi_contracts > 0) else None
                ),
                relative_volume_10d=(
                    round(rel_vol, 2) if (rel_vol is not None and rel_vol > 0) else None
                ),
            )
        )
    return parsed


class TradingViewScannerAdapter:
    """Batch-fetches global futures, SHFE China, EU/Asia, crypto perps, and US stocks via TV."""

    def __init__(
        self,
        *,
        timeout_seconds: float = 8.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._client = client or httpx.Client(
            timeout=timeout_seconds,
            headers={"User-Agent": "Mozilla/5.0"},
            trust_env=False,
        )

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def _scan_batch(
        self,
        url: str,
        *,
        meta_map: dict[str, tuple[str, str, str, tuple[str, ...]]],
        columns: tuple[str, ...],
        include_ext_hours: bool,
        captured_at: str,
    ) -> list[ExternalVenueQuote]:
        body = {
            "symbols": {"tickers": list(meta_map)},
            "columns": list(columns),
        }
        try:
            resp = self._client.post(url, json=body)
            if resp.status_code != 200:
                logger.debug("TradingView scan %s HTTP %s", url, resp.status_code)
                return []
            return _parse_tv_scan_rows(
                resp.json(),
                meta_map=meta_map,
                include_ext_hours=include_ext_hours,
                captured_at=captured_at,
            )
        except Exception as exc:
            logger.debug("TradingView scan %s error: %s", url, exc)
            return []

    def fetch_quotes(self) -> tuple[ExternalVenueQuote, ...]:
        now_iso = datetime.now(tz=UTC).isoformat()
        results = self._scan_batch(
            TV_GLOBAL_SCAN_URL,
            meta_map=TV_GLOBAL_META,
            columns=TV_GLOBAL_COLUMNS,
            include_ext_hours=False,
            captured_at=now_iso,
        )
        results.extend(
            self._scan_batch(
                TV_AMERICA_SCAN_URL,
                meta_map=TV_AMERICA_META,
                columns=TV_AMERICA_COLUMNS,
                include_ext_hours=True,
                captured_at=now_iso,
            )
        )
        return tuple(results)

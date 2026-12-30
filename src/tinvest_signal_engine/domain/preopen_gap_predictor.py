"""Pure domain Pre-Open Gap Predictor mapping overnight global moves to MOEX tickers."""

from __future__ import annotations

import html
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.number_format import signed_float

if TYPE_CHECKING:
    from collections.abc import Sequence

    from tinvest_signal_engine.domain.market_regime import GlobalQuote


_GLOBAL_TO_MOEX_MAP: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("GC=F", "Золото (COMEX)", ("GD", "PLZL", "UGLD")),
    ("SI=F", "Серебро (COMEX)", ("SV",)),
    ("BZ=F", "Brent (ICE)", ("BR", "LKOH", "ROSN")),
    ("NG=F", "Газ Henry Hub", ("NG", "NVTK")),
    ("CNYRUB=X", "CNY/RUB", ("CR",)),
    ("BTC-USD", "Bitcoin (USD)", ("BTCUSDperpA", "BTCUSDF")),
    ("ETH-USD", "Ethereum (USD)", ("ETHUSDperpA", "ETHUSDF")),
    ("SOL-USD", "Solana (USD)", ("SOLUSDperpA", "SOLUSDF")),
    ("XRP-USD", "Ripple (USD)", ("XRPUSDperpA",)),
    ("TRX-USD", "Tron (USD)", ("TRXUSDperpA",)),
    ("ES=F", "S&P 500 fut", ("SP500F",)),
    ("NQ=F", "Nasdaq 100 fut", ("QQQF",)),
    ("NVDA", "NVIDIA (US)", ("NVDAperpA",)),
    ("TSLA", "Tesla (US)", ("TSLAperpA",)),
    ("AMD", "AMD (US)", ("AMDperpA",)),
    ("AAPL", "Apple (US)", ("AAPLperpA",)),
    ("AMZN", "Amazon (US)", ("AMZNperpA",)),
    ("GOOGL", "Alphabet (US)", ("GOOGLperpA",)),
    ("MSTR", "Strategy (US)", ("MSTRperpA",)),
    ("COIN", "Coinbase (US)", ("COINperpA",)),
    ("INTC", "Intel (US)", ("INTCperpA",)),
    ("MU", "Micron (US)", ("MUperpA",)),
    ("NBIS", "Nebius (US)", ("NBISperpA",)),
    ("HOOD", "Robinhood (US)", ("HOODperpA",)),
    ("NFLX", "Netflix (US)", ("NFLXperpA",)),
)

PREOPEN_GAP_BACKFILL_INSTRUMENTS: tuple[tuple[str, str], ...] = (
    ("BTCUSDperpA", "SPBDMFUT"),
    ("BTCUSDF", "SPBFUT"),
    ("ETHUSDperpA", "SPBDMFUT"),
    ("ETHUSDF", "SPBFUT"),
    ("SOLUSDperpA", "SPBDMFUT"),
    ("SOLUSDF", "SPBFUT"),
    ("XRPUSDperpA", "SPBDMFUT"),
    ("TRXUSDperpA", "SPBDMFUT"),
    ("SP500F", "SPBFUT"),
    ("QQQF", "SPBFUT"),
    ("NVDAperpA", "SPBDMFUT"),
    ("TSLAperpA", "SPBDMFUT"),
    ("AMDperpA", "SPBDMFUT"),
    ("AAPLperpA", "SPBDMFUT"),
    ("AMZNperpA", "SPBDMFUT"),
    ("GOOGLperpA", "SPBDMFUT"),
    ("MSTRperpA", "SPBDMFUT"),
    ("COINperpA", "SPBDMFUT"),
    ("INTCperpA", "SPBDMFUT"),
    ("MUperpA", "SPBDMFUT"),
    ("NBISperpA", "SPBDMFUT"),
    ("HOODperpA", "SPBDMFUT"),
    ("NFLXperpA", "SPBDMFUT"),
)

_EXACT_PERP_ROOTS: frozenset[str] = frozenset({"SP500F", "QQQF"})

_FUTURES_ROOT_PREFIXES: tuple[tuple[tuple[str, ...], str], ...] = (
    (("BM", "BR"), "BR"),
    (("NG",), "NG"),
    (("GD",), "GD"),
    (("SV",), "SV"),
    (("CR",), "CR"),
    (("IB", "BT"), "BTCUSDF"),
)


def canonical_gap_root(ticker: str) -> str:
    """Normalize MOEX futures contract codes and aliases to predictor root tickers."""
    t = (ticker or "").strip().upper()
    if not t:
        return ""
    if t.endswith(("PERPA", "USDF")) or t in _EXACT_PERP_ROOTS:
        return t
    if t == "BTC":
        return "BTCUSDF"
    for prefixes, root in _FUTURES_ROOT_PREFIXES:
        if t in prefixes:
            return root
        if len(t) >= 4 and t[:2] in prefixes and t[2] in "FGHJKMNQUVXZ":
            return root
    return t


def aggregate_hist_gap_stats(
    raw_stats: Mapping[str, Mapping[str, float]] | None,
) -> dict[str, dict[str, float]]:
    """Collapse per-contract gap stats into canonical roots using sample-weighted averages."""
    if not raw_stats:
        return {}
    buckets: dict[str, list[float]] = {}
    for raw_tkr, rec in raw_stats.items():
        if not isinstance(rec, Mapping):
            continue
        root = canonical_gap_root(str(raw_tkr))
        if not root:
            continue
        n = float(rec.get("n") or 0.0)
        if not math.isfinite(n) or n <= 0:
            continue
        fill_pct = float(rec.get("fill_rate_pct") or 0.0)
        trend_pct = float(rec.get("trend_rate_pct") or 0.0)
        if not (math.isfinite(fill_pct) and math.isfinite(trend_pct)):
            continue
        acc = buckets.get(root)
        if acc is None:
            buckets[root] = [n, fill_pct * n, trend_pct * n]
        else:
            acc[0] += n
            acc[1] += fill_pct * n
            acc[2] += trend_pct * n
    return {
        root: {
            "n": float(round(acc[0])),
            "fill_rate_pct": round(acc[1] / acc[0], 1),
            "trend_rate_pct": round(acc[2] / acc[0], 1),
        }
        for root, acc in buckets.items()
        if acc[0] > 0
    }


_COMMODITY_USD_ROOTS: frozenset[str] = frozenset({"NG", "BR", "GD", "SV"})
_INDEX_ROOTS: frozenset[str] = frozenset({"SP500F", "QQQF"})
_EQUITY_PROXY_BETAS: dict[str, float] = {
    "NVTK": 0.10,
    "LKOH": 0.32,
    "ROSN": 0.33,
    "PLZL": 0.60,
    "UGLD": 0.55,
}
_EQUITY_PROXY_MAX_ABS_PCT = 4.5
_OVERNIGHT_TAPE_SPEC: tuple[tuple[str, str], ...] = (
    ("NG=F", "Газ HH"),
    ("BZ=F", "Brent"),
    ("SI=F", "Серебро"),
    ("GC=F", "Золото"),
    ("NVDA", "NVDA"),
    ("BTC-USD", "BTC"),
    ("SOL-USD", "SOL"),
    ("ES=F", "S&P 500"),
    ("CNYRUB=X", "CNY/RUB"),
)
_DRIVER_SHORT_LABELS: dict[str, str] = {
    "Золото (COMEX)": "Золото",
    "Серебро (COMEX)": "Серебро",
    "Brent (ICE)": "Brent",
    "Газ Henry Hub": "Газ HH",
    "CNY/RUB": "CNY/RUB",
    "Bitcoin (USD)": "BTC",
    "Ethereum (USD)": "ETH",
    "Solana (USD)": "SOL",
    "Ripple (USD)": "XRP",
    "Tron (USD)": "TRX",
    "S&P 500 fut": "S&P 500",
    "Nasdaq 100 fut": "Nasdaq",
    "NVIDIA (US)": "NVDA",
    "Tesla (US)": "TSLA",
    "AMD (US)": "AMD",
    "Apple (US)": "AAPL",
    "Amazon (US)": "AMZN",
    "Alphabet (US)": "GOOGL",
    "Strategy (US)": "MSTR",
    "Coinbase (US)": "COIN",
    "Intel (US)": "INTC",
    "Micron (US)": "MU",
    "Nebius (US)": "NBIS",
    "Robinhood (US)": "HOOD",
    "Netflix (US)": "NFLX",
}
_CRYPTO_DRIVERS: frozenset[str] = frozenset(
    {"Bitcoin (USD)", "Ethereum (USD)", "Solana (USD)", "Ripple (USD)", "Tron (USD)"}
)
_RU_MONTHS_SHORT: tuple[str, ...] = (
    "",
    "янв",
    "фев",
    "мар",
    "апр",
    "май",
    "июн",
    "июл",
    "авг",
    "сен",
    "окт",
    "ноя",
    "дек",
)


@dataclass(frozen=True, slots=True)
class MoexCloseRef:
    ticker: str
    prev_close: float
    class_code: str = ""
    last_tick_at: datetime | None = None


def compute_overnight_spot_move_pct(
    series: Sequence[tuple[datetime, float]],
    *,
    anchor_utc: datetime,
    eval_utc: datetime,
    max_anchor_lookback_hours: float = 24.0,
) -> tuple[float | None, float | None]:
    """Compute spot % move strictly between MOEX's last tick and ``eval_utc``.

    Returns ``(move_pct, latest_spot_price)``.
    - If no valid spot point exists within ``max_anchor_lookback_hours`` before
      ``anchor_utc + 5m``, returns ``(None, None)``.
    - If the external market had NO trades after ``anchor_utc`` (e.g. holiday),
      returns ``(0.0, anchor_px)`` instead of reusing stale prior-day moves.
    """
    if not series:
        return None, None
    anc = anchor_utc.replace(tzinfo=UTC) if anchor_utc.tzinfo is None else anchor_utc.astimezone(UTC)
    ev = eval_utc.replace(tzinfo=UTC) if eval_utc.tzinfo is None else eval_utc.astimezone(UTC)
    lo_bound = anc - timedelta(hours=max(1.0, float(max_anchor_lookback_hours)))
    hi_anchor = anc + timedelta(minutes=5)

    clean: list[tuple[datetime, float]] = []
    for ts_raw, px_raw in series:
        try:
            px = float(px_raw)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(px) or px <= 0:
            continue
        ts_utc = ts_raw.replace(tzinfo=UTC) if ts_raw.tzinfo is None else ts_raw.astimezone(UTC)
        clean.append((ts_utc, px))
    if not clean:
        return None, None
    clean.sort(key=lambda item: item[0])

    anchor_pts = [pt for pt in clean if lo_bound <= pt[0] <= hi_anchor]
    if not anchor_pts:
        return None, None
    anchor_px = anchor_pts[-1][1]
    if anchor_px <= 0:
        return None, None

    after_pts = [pt for pt in clean if anc < pt[0] <= ev]
    if not after_pts:
        return 0.0, anchor_px
    last_px = after_pts[-1][1]
    pct = ((last_px - anchor_px) / anchor_px) * 100.0
    if not math.isfinite(pct):
        return None, None
    return round(pct, 2), last_px


@dataclass(frozen=True, slots=True)
class OvernightTapeItem:
    label: str
    change_pct: float


@dataclass(frozen=True, slots=True)
class PreopenGapForecast:
    ticker: str
    driver_label: str
    global_move_pct: float
    expected_direction: str  # "UP" | "DOWN"
    hist_samples: int
    hist_fill_rate_pct: float
    hist_trend_rate_pct: float
    verdict_ru: str
    display_ticker: str = ""
    prev_close: float | None = None
    est_open: float | None = None
    expected_gap_pct: float | None = None
    price_unit: str = ""
    pricing_mode: str = "driver"  # "parity_spot" | "parity_move" | "equity_proxy" | "driver"
    category: str = "commodity"  # "commodity" | "equity" | "us_crypto"


def _effective_gap_pct(forecast: PreopenGapForecast) -> float:
    return (
        float(forecast.expected_gap_pct)
        if forecast.expected_gap_pct is not None
        else float(forecast.global_move_pct)
    )


def format_gap_price(price: float, unit: str = "") -> str:
    """Compact locale-clean price formatter matching Variant D typography."""
    if not math.isfinite(price) or price <= 0:
        return "—"
    abs_p = abs(price)
    if abs_p >= 1000:
        txt = f"{price:,.0f}".replace(",", " ")
    elif abs_p >= 200:
        txt = f"{price:.1f}"
    elif abs_p >= 1:
        txt = f"{price:.2f}"
    else:
        txt = f"{price:.4f}"
    return f"{txt} {unit}".strip() if unit else txt


def format_trading_date_ru(trading_date_str: str) -> str:
    """Format YYYY-MM-DD as '24 дек 2026', falling back to raw string."""
    parts = (trading_date_str or "").strip().split("-")
    if len(parts) == 3:
        try:
            year = int(parts[0])
            month = int(parts[1])
            day = int(parts[2])
        except ValueError:
            return trading_date_str
        if 1 <= month <= 12 and 1 <= day <= 31:
            return f"{day} {_RU_MONTHS_SHORT[month]} {year}"
    return trading_date_str


def build_overnight_tape(
    global_quotes: Sequence[GlobalQuote],
    *,
    limit: int = 7,
    overnight_moves_by_symbol: Mapping[str, float] | None = None,
    forecasts: Sequence[PreopenGapForecast] | None = None,
) -> tuple[OvernightTapeItem, ...]:
    """Select compact overnight global driver pills for the top strip of the /gaps card.

    When ``forecasts`` is provided, pills mirror strictly the drivers shown in the card
    wings (deduplicated, strongest move first) so nothing appears orphaned in the header.
    """
    cap = max(1, int(limit))
    if forecasts is not None:
        up_rows, dn_rows = select_preopen_card_rows(forecasts, max_per_wing=9)
        ranked = sorted(
            (*up_rows, *dn_rows),
            key=lambda f: abs(float(f.global_move_pct)),
            reverse=True,
        )
        items: list[OvernightTapeItem] = []
        seen_labels: set[str] = set()
        for f in ranked:
            mv = float(f.global_move_pct)
            if not math.isfinite(mv) or abs(mv) < 0.05:
                continue
            pill_lbl = _DRIVER_SHORT_LABELS.get(f.driver_label, f.driver_label)
            if pill_lbl in seen_labels:
                continue
            seen_labels.add(pill_lbl)
            items.append(OvernightTapeItem(label=pill_lbl, change_pct=round(mv, 2)))
            if len(items) >= cap:
                break
        return tuple(items)

    by_sym = {q.symbol: q for q in global_quotes if q.change_pct is not None}
    items = []
    for sym, label in _OVERNIGHT_TAPE_SPEC:
        mv: float | None = None
        if overnight_moves_by_symbol is not None:
            raw_mv = overnight_moves_by_symbol.get(sym)
            if raw_mv is not None:
                mv = float(raw_mv)
        if mv is None:
            q = by_sym.get(sym)
            if q is None or q.change_pct is None:
                continue
            if overnight_moves_by_symbol is not None:
                continue
            mv = float(q.change_pct)
        if not math.isfinite(mv) or abs(mv) < 0.05:
            continue
        items.append(OvernightTapeItem(label=label, change_pct=round(mv, 2)))
        if len(items) >= cap:
            break
    return tuple(items)


def build_preopen_gap_forecasts(
    global_quotes: Sequence[GlobalQuote],
    *,
    hist_gap_stats: Mapping[str, Mapping[str, float]] | None = None,
    moex_closes: Mapping[str, MoexCloseRef] | None = None,
    overnight_moves: Mapping[str, float] | None = None,
    min_move_pct: float = 0.6,
    always_show_top: bool = True,
) -> tuple[PreopenGapForecast, ...]:
    """Map overnight global commodity/FX/crypto/US shifts to expected MOEX morning-open gaps."""
    by_sym = {q.symbol: q for q in global_quotes if q.change_pct is not None}
    stats = aggregate_hist_gap_stats(hist_gap_stats)
    candidates: list[PreopenGapForecast] = []

    for sym, label, tickers in _GLOBAL_TO_MOEX_MAP:
        q = by_sym.get(sym)
        if q is None and (overnight_moves is None or sym not in overnight_moves):
            continue
        base_mv: float | None = float(q.change_pct) if (q is not None and q.change_pct is not None) else None
        for t in tickers:
            t_upper = t.upper()
            root = canonical_gap_root(t)
            use_overnight_delta = False
            mv: float | None = None
            if overnight_moves is not None:
                if t_upper in overnight_moves:
                    mv = float(overnight_moves[t_upper])
                    use_overnight_delta = True
                elif root in overnight_moves:
                    mv = float(overnight_moves[root])
                    use_overnight_delta = True
                elif sym in overnight_moves:
                    mv = float(overnight_moves[sym])
                    use_overnight_delta = True
            if mv is None:
                if overnight_moves is not None:
                    # When overnight spot mode is active, do NOT fall back to stale 24h Yahoo change_pct.
                    continue
                mv = base_mv
            if mv is None or not math.isfinite(mv):
                continue
            if abs(mv) < min_move_pct and not always_show_top:
                continue
            if mv == 0.0:
                continue
            st = stats.get(root) or stats.get(t_upper) or {}
            n = int(st.get("n") or 0)
            fill_pct = float(st.get("fill_rate_pct") or 0.0)
            trend_pct = float(st.get("trend_rate_pct") or 0.0)
            if n >= 5:
                if fill_pct >= 58.0:
                    verdict = "Чаще закрывают (fade)"
                elif trend_pct >= 58.0:
                    verdict = "Чаще уходит в тренд"
                else:
                    verdict = "Смешанно (50/50)"
            elif n >= 1:
                verdict = "Мало истории (наблюдайте первые 15 мин)"
            else:
                verdict = "Нет истории на MOEX (ориентир по фону)"

            expected_dir = "UP" if mv > 0 else "DOWN"
            display_tkr = t
            prev_close: float | None = None
            est_open: float | None = None
            expected_gap_pct: float | None = None
            price_unit = ""
            pricing_mode = "driver"
            category = "commodity"

            if t_upper in _EQUITY_PROXY_BETAS:
                category = "equity"
                pricing_mode = "equity_proxy"
                price_unit = "₽"
            elif t_upper.endswith(("PERPA", "USDF")):
                category = "us_crypto"
                pricing_mode = "parity_move" if use_overnight_delta else "parity_spot"
                price_unit = "$"
            elif t_upper in _INDEX_ROOTS:
                category = "us_crypto"
                pricing_mode = "parity_move"
            elif t_upper in _COMMODITY_USD_ROOTS:
                category = "commodity"
                pricing_mode = "parity_move"
                price_unit = "$"
            elif t_upper == "CR":
                category = "commodity"
                pricing_mode = "parity_move"
                price_unit = "₽"

            if moex_closes is not None:
                ref = moex_closes.get(root) or moex_closes.get(t_upper)
                if ref is not None and ref.ticker:
                    display_tkr = ref.ticker
                has_ref_px = ref is not None and math.isfinite(ref.prev_close) and ref.prev_close > 0
                if pricing_mode == "equity_proxy":
                    beta = _EQUITY_PROXY_BETAS[t_upper]
                    eff_gap = max(-_EQUITY_PROXY_MAX_ABS_PCT, min(_EQUITY_PROXY_MAX_ABS_PCT, mv * beta))
                    expected_gap_pct = round(eff_gap, 2)
                    expected_dir = "UP" if eff_gap >= 0 else "DOWN"
                    if has_ref_px and ref is not None:
                        prev_close = float(ref.prev_close)
                        est_open = prev_close * (1.0 + eff_gap / 100.0)
                elif pricing_mode == "parity_spot" and q is not None:
                    spot_px = float(q.price) if q.price is not None else 0.0
                    valid_spot = (
                        has_ref_px
                        and ref is not None
                        and math.isfinite(spot_px)
                        and spot_px > 0
                        and 0.5 <= (spot_px / ref.prev_close) <= 2.0
                    )
                    if valid_spot and ref is not None:
                        prev_close = float(ref.prev_close)
                        est_open = spot_px
                        expected_gap_pct = round((est_open - prev_close) / prev_close * 100.0, 2)
                        expected_dir = "UP" if expected_gap_pct >= 0 else "DOWN"
                    elif has_ref_px and ref is not None:
                        prev_close = float(ref.prev_close)
                        est_open = prev_close * (1.0 + mv / 100.0)
                        expected_gap_pct = round(mv, 2)
                elif has_ref_px and ref is not None:
                    prev_close = float(ref.prev_close)
                    est_open = prev_close * (1.0 + mv / 100.0)
                    expected_gap_pct = round(mv, 2)

            candidates.append(
                PreopenGapForecast(
                    ticker=t,
                    driver_label=label,
                    global_move_pct=round(mv, 2),
                    expected_direction=expected_dir,
                    hist_samples=n,
                    hist_fill_rate_pct=round(fill_pct, 1),
                    hist_trend_rate_pct=round(trend_pct, 1),
                    verdict_ru=verdict,
                    display_ticker=display_tkr,
                    prev_close=prev_close,
                    est_open=est_open,
                    expected_gap_pct=expected_gap_pct,
                    price_unit=price_unit,
                    pricing_mode=pricing_mode,
                    category=category,
                )
            )

    if moex_closes is None:
        strong = [c for c in candidates if abs(c.global_move_pct) >= min_move_pct]
        chosen = strong or (candidates if always_show_top else [])
        chosen.sort(key=lambda c: abs(c.global_move_pct), reverse=True)
    else:
        strong = [
            c
            for c in candidates
            if abs(_effective_gap_pct(c)) >= min_move_pct or abs(c.global_move_pct) >= min_move_pct
        ]
        chosen = strong or (candidates if always_show_top else [])
        chosen.sort(key=lambda c: abs(_effective_gap_pct(c)), reverse=True)
    return tuple(chosen[:15])


def select_preopen_card_rows(
    forecasts: Sequence[PreopenGapForecast],
    *,
    max_per_wing: int = 9,
) -> tuple[tuple[PreopenGapForecast, ...], tuple[PreopenGapForecast, ...]]:
    """Deduplicate crypto vehicle pairs and split forecasts into UP/DOWN wings."""
    deduped: list[PreopenGapForecast] = []
    seen_crypto_drivers: set[str] = set()
    for f in forecasts:
        if f.driver_label in _CRYPTO_DRIVERS:
            if f.driver_label in seen_crypto_drivers:
                continue
            seen_crypto_drivers.add(f.driver_label)
        deduped.append(f)

    cap = max(1, int(max_per_wing))
    up_rows = sorted(
        (f for f in deduped if f.expected_direction == "UP"),
        key=lambda f: abs(_effective_gap_pct(f)),
        reverse=True,
    )[:cap]
    dn_rows = sorted(
        (f for f in deduped if f.expected_direction != "UP"),
        key=lambda f: abs(_effective_gap_pct(f)),
        reverse=True,
    )[:cap]
    return tuple(up_rows), tuple(dn_rows)


def format_preopen_gaps_caption(
    forecasts: Sequence[PreopenGapForecast],
    *,
    trading_date_str: str,
) -> str:
    """Compact Telegram HTML caption (<=350 chars) accompanying the /gaps Variant B PNG card."""
    title = f"<b>🌅 Утренние гэпы MOEX · {html.escape(format_trading_date_ru(trading_date_str))}</b>"
    if not forecasts:
        return f"{title}\nСпокойное открытие без сильных сдвигов глобального фона."
    up_rows, dn_rows = select_preopen_card_rows(forecasts, max_per_wing=12)
    lines = [
        title,
        f"Вверх: <b>{len(up_rows)}</b> · Вниз: <b>{len(dn_rows)}</b> · К открытию 07:00 МСК",
    ]
    top_pool = sorted((*up_rows, *dn_rows), key=lambda f: abs(_effective_gap_pct(f)), reverse=True)
    if top_pool:
        top = top_pool[0]
        eff = _effective_gap_pct(top)
        prefix = "~" if top.pricing_mode == "equity_proxy" else ""
        tkr = html.escape(top.display_ticker or top.ticker)
        px_part = ""
        if top.prev_close is not None and top.est_open is not None:
            open_prefix = "~" if top.pricing_mode == "equity_proxy" else ""
            px_part = (
                f" ({format_gap_price(top.prev_close)} → "
                f"{open_prefix}{format_gap_price(top.est_open, top.price_unit)})"
            )
        lines.append(f"Макс. импульс: <b>{tkr} {prefix}{signed_float(eff, 1)}%</b>{html.escape(px_part)}")
    return "\n".join(lines)[:350]


DEFAULT_MORNING_PLAN_TICKERS: tuple[str, ...] = ("GDH7", "CRH7", "MXH7", "SiH7")
_NON_TRADABLE_PLAN_TICKERS: frozenset[str] = frozenset(
    {"SESSIONS", "SESSION", "MARKET", "ALL", "DAILY", "REPORT", "TOP", "NONE", "NULL"}
)
_PLAN_TICKER_RE = re.compile(r"^[A-Za-z][A-Za-z0-9._-]{0,15}$")
_TIMEFRAME_TOKEN_RE = re.compile(r"^\d+(?:[SMHDWY]|MIN)$", re.IGNORECASE)


def select_morning_plan_tickers(
    *,
    dynamic_tickers: Sequence[str] = (),
    fallback_tickers: Sequence[str] = DEFAULT_MORNING_PLAN_TICKERS,
    limit: int = 4,
) -> tuple[str, ...]:
    """Pick up to ``limit`` unique tradable tickers, preferring dynamic leaders over fallbacks."""
    cap = max(1, int(limit))
    chosen: list[str] = []
    seen_upper: set[str] = set()
    for pool in (dynamic_tickers, fallback_tickers):
        for raw in pool:
            clean = str(raw or "").strip().split("_", 1)[0]
            if not clean or _TIMEFRAME_TOKEN_RE.match(clean) or not _PLAN_TICKER_RE.match(clean):
                continue
            upper = clean.upper()
            if upper in _NON_TRADABLE_PLAN_TICKERS or upper in seen_upper:
                continue
            seen_upper.add(upper)
            chosen.append(clean)
            if len(chosen) >= cap:
                return tuple(chosen)
    return tuple(chosen)


def format_morning_plan_html(
    *,
    trading_date_str: str,
    tickers: Sequence[str],
    forecasts: Sequence[PreopenGapForecast] = (),
) -> str:
    """Render zero-token Russian HTML template for the 09:45 MSK MOEX main-session plan."""
    ticker_line = ", ".join(f"<code>{html.escape(t)}</code>" for t in tickers)
    lines = [
        f"<b>📋 План дня · {html.escape(trading_date_str)}</b>",
        "<i>Перед открытием основной сессии MOEX (09:45 МСК):</i>",
        "",
    ]
    if forecasts:
        lines.append("<b>Ориентиры по ночному фону:</b>")
        for f in forecasts[:4]:
            arrow = "🟢 ↑" if f.expected_direction == "UP" else "🔴 ↓"
            lines.append(
                f"{arrow} <b>{html.escape(f.ticker)}</b> · {html.escape(f.driver_label)} "
                f"<b>{signed_float(f.global_move_pct, 2)}%</b>"
            )
        lines.append("")
    if ticker_line:
        lines.append(f"<b>Фокус сессии:</b> {ticker_line}")
    lines.extend(
        [
            "• Нажмите на тикер ниже — мгновенный график и уровни.",
            "• Настройте <code>/watch</code> и <code>/risk</code> кнопкой ниже, чтобы видеть личный контекст на сигналах.",
        ]
    )
    return "\n".join(lines)


def format_preopen_gaps_html(
    forecasts: Sequence[PreopenGapForecast],
    *,
    trading_date_str: str,
) -> str:
    """Render concise Russian Telegram HTML report for /gaps and 06:45 MSK briefing."""
    if not forecasts:
        return (
            f"<b>🌅 Предиктор утренних гэпов · {html.escape(trading_date_str)} (/gaps)</b>\n"
            "• Глобальное сырьё, крипто и США за ночь без сильных сдвигов — спокойное открытие MOEX."
        )
    lines = [
        f"<b>🌅 Предиктор утренних гэпов · {html.escape(trading_date_str)} (/gaps)</b>",
        "<i>Перед открытием утренней сессии MOEX (07:00 МСК) · ночной фон (сырьё / крипто / США) и отработка 1-го часа гэпа:</i>",
        "",
    ]
    for f in forecasts:
        arrow = "🟢 ↑" if f.expected_direction == "UP" else "🔴 ↓"
        if f.hist_samples >= 5:
            detail = (
                f"{html.escape(f.verdict_ru)} · "
                f"закрытие {f.hist_fill_rate_pct:.0f}% / тренд {f.hist_trend_rate_pct:.0f}% (n={f.hist_samples})"
            )
        elif f.hist_samples >= 1:
            detail = f"{html.escape(f.verdict_ru)} · n={f.hist_samples}"
        else:
            detail = html.escape(f.verdict_ru)
        lines.append(
            f"{arrow} <b>{html.escape(f.ticker)}</b> · {html.escape(f.driver_label)} "
            f"<b>{signed_float(f.global_move_pct, 2)}%</b>\n"
            f"  <i>{detail}</i>"
        )
    return "\n".join(lines)

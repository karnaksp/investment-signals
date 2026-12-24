"""Pure domain model for global commodity real-time spot parity & MOEX bar splicing.

Supports MOEX commodity futures roots (``GD``, ``SV``, ``PT``, ``PD``, ``BR``, ``NG``)
using 0-delay global spot quotes (OANDA / TVC) as the leading venue, translating global
bars into MOEX futures price units via the live rolling premium (``MOEX - Global``).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.chart_models import (
    IntradayPoint,
    scale_chart_points_for_timeframe,
)
from tinvest_signal_engine.domain.number_format import signed_float

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from tinvest_signal_engine.domain.global_venues import (
        BasisHistoryStats,
        ExternalVenueQuote,
    )

OhlcVolBar = tuple[int, float, float, float, float, float]

_MOEX_FUT_MONTH_CODES: frozenset[str] = frozenset("FGHJKMNQUVXZ")

_COMMODITY_ALIASES: dict[str, str] = {
    "GOLD": "GD",
    "GD": "GD",
    "XAU": "GD",
    "XAUUSD": "GD",
    "SILVER": "SV",
    "SV": "SV",
    "SILV": "SV",
    "XAG": "SV",
    "XAGUSD": "SV",
    "PLAT": "PT",
    "PLATINUM": "PT",
    "PT": "PT",
    "XPT": "PT",
    "XPTUSD": "PT",
    "PALLADIUM": "PD",
    "PD": "PD",
    "XPD": "PD",
    "XPDUSD": "PD",
    "BR": "BR",
    "BM": "BR",
    "BRENT": "BR",
    "UKOIL": "BR",
    "NG": "NG",
    "NATGAS": "NG",
    "NR": "NG",
}


@dataclass(frozen=True, slots=True)
class GlobalCommoditySpec:
    root: str
    label_ru: str
    spot_venue: str
    spot_symbol: str
    fallback_ch_sources: tuple[tuple[str, str], ...]
    yahoo_symbol: str


GLOBAL_COMMODITY_SPECS: dict[str, GlobalCommoditySpec] = {
    "GD": GlobalCommoditySpec(
        root="GD",
        label_ru="Золото",
        spot_venue="OANDA",
        spot_symbol="OANDA:XAUUSD",
        fallback_ch_sources=(
            ("OANDA", "OANDA:XAUUSD"),
            ("OKX", "XAUT-USDT"),
            ("COMEX", "COMEX:GC1!"),
        ),
        yahoo_symbol="GC=F",
    ),
    "SV": GlobalCommoditySpec(
        root="SV",
        label_ru="Серебро",
        spot_venue="OANDA",
        spot_symbol="OANDA:XAGUSD",
        fallback_ch_sources=(
            ("OANDA", "OANDA:XAGUSD"),
            ("COMEX", "COMEX:SI1!"),
        ),
        yahoo_symbol="SI=F",
    ),
    "PT": GlobalCommoditySpec(
        root="PT",
        label_ru="Платина",
        spot_venue="TVC",
        spot_symbol="TVC:PLATINUM",
        fallback_ch_sources=(
            ("TVC", "TVC:PLATINUM"),
            ("NYMEX", "NYMEX:PL1!"),
        ),
        yahoo_symbol="PL=F",
    ),
    "PD": GlobalCommoditySpec(
        root="PD",
        label_ru="Палладий",
        spot_venue="TVC",
        spot_symbol="TVC:PALLADIUM",
        fallback_ch_sources=(
            ("TVC", "TVC:PALLADIUM"),
            ("NYMEX", "NYMEX:PA1!"),
        ),
        yahoo_symbol="PA=F",
    ),
    "BR": GlobalCommoditySpec(
        root="BR",
        label_ru="Нефть Brent",
        spot_venue="ICE",
        spot_symbol="TVC:UKOIL",
        fallback_ch_sources=(("ICE", "TVC:UKOIL"),),
        yahoo_symbol="BZ=F",
    ),
    "NG": GlobalCommoditySpec(
        root="NG",
        label_ru="Природный газ",
        spot_venue="OANDA",
        spot_symbol="OANDA:NATGASUSD",
        fallback_ch_sources=(
            ("OANDA", "OANDA:NATGASUSD"),
            ("NYMEX", "NYMEX:NG1!"),
        ),
        yahoo_symbol="NG=F",
    ),
}


@dataclass(frozen=True, slots=True)
class GlobalParitySnapshot:
    root: str
    local_ticker: str
    spot_venue: str
    spot_symbol: str
    spot_price: float
    local_price: float
    parity_factor: float
    premium_abs: float
    premium_bps: float
    median_premium_bps: float | None = None
    basis_zscore: float | None = None
    spot_vwap: float | None = None
    spot_vwap_moex_eq: float | None = None
    spot_change_pct: float | None = None
    spot_change_1m_pct: float | None = None
    spot_change_5m_pct: float | None = None
    spot_rsi_14: float | None = None
    spot_volume_24h: float | None = None
    captured_at: str = ""


def resolve_global_commodity_spec(ticker: str) -> GlobalCommoditySpec | None:
    """Resolve MOEX commodity root/contract code or alias to a ``GlobalCommoditySpec``."""
    clean = (ticker or "").strip().upper().split("_", maxsplit=1)[0].strip()
    if not clean:
        return None
    if clean in _COMMODITY_ALIASES:
        return GLOBAL_COMMODITY_SPECS[_COMMODITY_ALIASES[clean]]
    if len(clean) == 4 and clean[2] in _MOEX_FUT_MONTH_CODES and clean[3].isdigit():
        root_alias = _COMMODITY_ALIASES.get(clean[:2])
        if root_alias is not None:
            return GLOBAL_COMMODITY_SPECS[root_alias]
    return None


def has_global_commodity_mode(ticker: str) -> bool:
    """Return True when the instrument supports the Global Spot -> MOEX chart toggle."""
    return resolve_global_commodity_spec(ticker) is not None


def _fmt_spot_px(value: float) -> str:
    if abs(value) >= 1000:
        return f"{value:,.1f}".replace(",", " ")
    if abs(value) >= 10:
        return f"{value:.2f}"
    if abs(value) >= 1:
        return f"{value:.3f}"
    return f"{value:.4f}"


def _fmt_prem_abs(value: float, ref_price: float) -> str:
    if abs(ref_price) >= 100:
        return signed_float(value, 1)
    if abs(ref_price) >= 10:
        return signed_float(value, 2)
    return signed_float(value, 3)


def _is_comparable_scale(local_price: float, spot_price: float) -> bool:
    if local_price <= 0 or spot_price <= 0:
        return False
    ratio = local_price / spot_price
    return 0.5 <= ratio <= 2.0


def compute_global_parity_snapshot(
    ticker: str,
    quotes: Sequence[ExternalVenueQuote],
    *,
    local_price: float,
    basis_stats: Mapping[str, BasisHistoryStats] | None = None,
) -> GlobalParitySnapshot | None:
    """Match a MOEX commodity ticker to the best global spot quote and compute parity/premium."""
    spec = resolve_global_commodity_spec(ticker)
    if spec is None or local_price <= 0 or not quotes:
        return None
    clean_local = (ticker or "").strip().upper().split("_", maxsplit=1)[0].strip()

    by_symbol: dict[str, ExternalVenueQuote] = {}
    for q in quotes:
        if q.price > 0 and math.isfinite(q.price):
            by_symbol[q.symbol] = q

    selected: ExternalVenueQuote | None = by_symbol.get(spec.spot_symbol)
    if selected is None or not _is_comparable_scale(local_price, selected.price):
        selected = None
        for _, sym in spec.fallback_ch_sources:
            cand = by_symbol.get(sym)
            if cand is not None and _is_comparable_scale(local_price, cand.price):
                selected = cand
                break
    if selected is None:
        return None

    spot_px = float(selected.price)
    factor = local_price / spot_px
    prem_abs = local_price - spot_px
    prem_bps = (factor - 1.0) * 10_000.0

    med_bps: float | None = None
    z_score: float | None = None
    if basis_stats:
        st = basis_stats.get(clean_local) or basis_stats.get(spec.root)
        if st is not None and st.sample_count >= 5:
            med_bps = st.median_bps
            spread = max(st.mad_bps * 1.4826, st.std_bps, 2.0)
            if spread > 0:
                z_score = round((prem_bps - st.median_bps) / spread, 2)

    spot_vwap = selected.vwap if (selected.vwap is not None and selected.vwap > 0) else None
    vwap_eq = (spot_vwap * factor) if spot_vwap is not None else None

    return GlobalParitySnapshot(
        root=spec.root,
        local_ticker=clean_local or spec.root,
        spot_venue=selected.venue,
        spot_symbol=selected.symbol,
        spot_price=spot_px,
        local_price=float(local_price),
        parity_factor=factor,
        premium_abs=prem_abs,
        premium_bps=round(prem_bps, 1),
        median_premium_bps=med_bps,
        basis_zscore=z_score,
        spot_vwap=spot_vwap,
        spot_vwap_moex_eq=vwap_eq,
        spot_change_pct=selected.change_pct,
        spot_change_1m_pct=selected.change_1m_pct,
        spot_change_5m_pct=selected.change_5m_pct,
        spot_rsi_14=selected.rsi_14,
        spot_volume_24h=selected.volume_24h,
        captured_at=selected.captured_at,
    )


def format_global_parity_short_ru(parity: GlobalParitySnapshot) -> str:
    """Compact Russian parity summary for chart subtitle / Telegram caption."""
    word = "Премия" if parity.premium_bps >= 0 else "Дисконт"
    bps_txt = "0 б.п." if abs(parity.premium_bps) < 0.5 else f"{signed_float(parity.premium_bps, 0)} б.п."
    abs_txt = _fmt_prem_abs(parity.premium_abs, parity.local_price)
    return f"Спот {_fmt_spot_px(parity.spot_price)} ({parity.spot_venue}) · {word} {abs_txt} ({bps_txt})"


def _normalize_bars(bars: Sequence[OhlcVolBar]) -> list[OhlcVolBar]:
    by_ts: dict[int, OhlcVolBar] = {}
    for row in bars:
        if len(row) < 5:
            continue
        ts = int(row[0])
        o, h, lo, c = float(row[1]), float(row[2]), float(row[3]), float(row[4])
        v = float(row[5]) if len(row) >= 6 else 0.0
        if ts <= 0 or c <= 0 or not all(math.isfinite(x) for x in (o, h, lo, c, v)):
            continue
        if o <= 0:
            o = c
        hi = max(h if h > 0 else max(o, c), o, c)
        low = min(lo if lo > 0 else min(o, c), o, c)
        by_ts[ts] = (ts, o, hi, low, c, max(0.0, v))
    return [by_ts[k] for k in sorted(by_ts)]


def _parse_iso_to_epoch(iso_ts: str | None) -> int | None:
    if not iso_ts:
        return None
    try:
        dt = datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return int(dt.timestamp())
    except ValueError:
        return None


def splice_and_translate_global_bars(
    yahoo_bars: Sequence[OhlcVolBar],
    live_bars: Sequence[OhlcVolBar],
    *,
    live_quote_price: float | None = None,
    live_quote_ts_sec: int | None = None,
    live_quote_captured_at: str | None = None,
    parity_factor: float = 1.0,
    timeframe: str = "1d",
    base_bucket_minutes: int = 5,
) -> tuple[tuple[IntradayPoint, ...], int, str]:
    """Splice historical Yahoo bars with live ClickHouse/TV spot bars and translate to MOEX scale.

    Returns ``(scaled_points, effective_bucket_minutes, timeframe_badge)``.
    Buy/sell volumes stay strictly 0.0 because public spot feeds do not carry exchange-signed tape.
    """
    yh = _normalize_bars(yahoo_bars)
    lv = _normalize_bars(live_bars)
    bm = max(1, int(base_bucket_minutes))
    bucket_sec = bm * 60

    q_px = float(live_quote_price) if (live_quote_price is not None and live_quote_price > 0 and math.isfinite(live_quote_price)) else None
    q_ts = live_quote_ts_sec if (live_quote_ts_sec is not None and live_quote_ts_sec > 0) else _parse_iso_to_epoch(live_quote_captured_at)

    # Align Yahoo futures scale to live spot at the splice boundary so no artificial step appears
    if yh and (lv or q_px is not None):
        ref_yh = yh[-1][4]
        if lv:
            last_yh_ts = yh[-1][0]
            # Prefer live bar closest in time to Yahoo's tail (within 2h), else earliest live bar
            overlap_bar = min(lv, key=lambda b: abs(b[0] - last_yh_ts))
            ref_lv = overlap_bar[4] if abs(overlap_bar[0] - last_yh_ts) <= 7200 else lv[0][4]
        else:
            ref_lv = q_px if q_px is not None else ref_yh
        if ref_yh > 0 and ref_lv > 0:
            raw_scale = ref_lv / ref_yh
            scale = max(0.95, min(1.05, raw_scale))
            if abs(scale - 1.0) > 1e-6:
                yh = [
                    (ts, o * scale, h * scale, lo * scale, c * scale, v)
                    for ts, o, h, lo, c, v in yh
                ]

    merged: list[OhlcVolBar] = list(yh)
    last_ts = merged[-1][0] if merged else 0
    for bar in lv:
        if bar[0] > last_ts:
            merged.append(bar)
            last_ts = bar[0]

    # Patch or append the 0-delay live spot tick
    if q_px is not None:
        if q_ts is None:
            q_ts = (last_ts + bucket_sec) if last_ts > 0 else int(datetime.now(tz=UTC).timestamp())
        snapped_ts = (q_ts // bucket_sec) * bucket_sec
        if not merged:
            merged.append((snapped_ts, q_px, q_px, q_px, q_px, 0.0))
        elif snapped_ts <= merged[-1][0]:
            ts_l, o_l, h_l, l_l, _, v_l = merged[-1]
            merged[-1] = (ts_l, o_l, max(h_l, q_px), min(l_l, q_px), q_px, v_l)
        else:
            prev_c = merged[-1][4]
            merged.append((snapped_ts, prev_c, max(prev_c, q_px), min(prev_c, q_px), q_px, 0.0))

    factor = float(parity_factor) if (parity_factor > 0 and math.isfinite(parity_factor)) else 1.0
    raw_points: list[IntradayPoint] = []
    for ts_sec, o, h, lo, c, v in merged:
        dt_msk = datetime.fromtimestamp(ts_sec, tz=UTC) + timedelta(hours=3)
        o_m, h_m, l_m, c_m = o * factor, h * factor, lo * factor, c * factor
        tp = (h_m + l_m + c_m) / 3.0
        raw_points.append(
            IntradayPoint(
                label=dt_msk.strftime("%H:%M"),
                price=c_m,
                vwap=tp,
                high=h_m,
                low=l_m,
                open_price=o_m,
                activity=int(round(max(0.0, v))),
                date_label=dt_msk.strftime("%d.%m"),
                buy_volume=0.0,
                sell_volume=0.0,
                open_interest=None,
            )
        )

    scaled_pts, eff_bm, tf_badge = scale_chart_points_for_timeframe(
        raw_points,
        timeframe=timeframe,
        base_bucket_minutes=bm,
    )

    # Recompute cumulative VWAP anchored to the visible window
    cum_pv = 0.0
    cum_w = 0.0
    final_pts: list[IntradayPoint] = []
    for p in scaled_pts:
        w = float(p.activity) if p.activity > 0 else 1.0
        typ = (p.high + p.low + p.price) / 3.0 if (p.high > 0 and p.low > 0) else p.price
        cum_pv += typ * w
        cum_w += w
        final_pts.append(
            IntradayPoint(
                label=p.label,
                price=p.price,
                vwap=(cum_pv / cum_w) if cum_w > 0 else p.price,
                high=p.high,
                low=p.low,
                open_price=p.open_price,
                activity=p.activity,
                date_label=p.date_label,
                buy_volume=0.0,
                sell_volume=0.0,
                open_interest=None,
            )
        )
    return tuple(final_pts), eff_bm, tf_badge
